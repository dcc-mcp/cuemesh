//! Isolated router, disk-backed store, scheduler claims and real stdio peers.
use super::*;
use axum::body::Body;
use cuemesh_manifest::ManifestSet;
use cuemesh_persist::SqliteStore;
use tower::ServiceExt;

#[path = "steer/tests/dispatch.rs"]
mod dispatch;
#[path = "dispatcher_tests.rs"]
mod dispatcher_tests;
#[path = "steer/tests/permissions.rs"]
mod permissions;
#[path = "steer/tests/runtime.rs"]
mod runtime;

#[path = "run_control/integration_tests.rs"]
mod control_integration;
#[path = "run_control/tests.rs"]
mod run_control_tests;

struct Fixture {
    state: AppState,
    app: Router,
}

impl Fixture {
    async fn open(dir: &std::path::Path) -> Self {
        Self::with_automation(dir, true).await
    }

    async fn with_automation(dir: &std::path::Path, automation: bool) -> Self {
        let peer = dir.join("steer_fixture.cjs");
        std::fs::write(&peer, include_str!("steer_fixture.cjs")).unwrap();
        let manifest = format!(
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata:
  name: steer-test
agents:
  - id: codex
    type: generic
    entrypoints:
      acp:
        command: ["node", {peer}]
        protocol: codex-app-server
        automation_tools: {automation}
    capabilities:
      sessions: supported
      acp: supported
  - id: claude
    type: claude
    entrypoints:
      acp:
        command: ["node", {peer}]
        protocol: claude-cli
    capabilities:
      sessions: supported
      acp: supported
  - id: acp
    type: generic
    entrypoints:
      acp:
        command: ["unused"]
    capabilities:
      sessions: supported
      acp: supported
  - id: model
    type: model-api
    provider: fixture
    model: fake
    entrypoints:
      model:
        base_url: https://fixture.invalid
        token_env: STEER_FIXTURE_KEY
        protocol: chat
    capabilities:
      sessions: supported
channels:
  - id: bridge
    type: bridge
    route:
      default_agent: acp
"#,
            peer = json!(peer)
        );
        let manifests = dir.join("manifests");
        std::fs::create_dir_all(&manifests).unwrap();
        std::fs::write(manifests.join("team.cuemesh.yaml"), manifest).unwrap();
        let set = ManifestSet::load(&manifests).unwrap();
        let store = Arc::new(SqliteStore::open(&dir.join("steer.db")).unwrap());
        store.migrate().await.unwrap();
        let state = AppState::new(Directory::new(set), store, "local", "127.0.0.1:7474", None)
            .unwrap()
            .with_accounts_directory(dir.join("accounts"))
            .with_personal_directory(dir.join("personal"))
            .with_manifest_directory(manifests)
            .with_runtimes_directory(dir.join("runtimes"));
        Self {
            app: router(state.clone()),
            state,
        }
    }
    async fn request(&self, path: &str, body: Value) -> (StatusCode, Value) {
        let req = Request::builder()
            .method(if body.is_null() { "GET" } else { "POST" })
            .uri(format!("/api/v1/{path}"))
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap();
        let response = self.app.clone().oneshot(req).await.unwrap();
        let status = response.status();
        let data = axum::body::to_bytes(response.into_body(), 1024 * 1024)
            .await
            .unwrap();
        (
            status,
            serde_json::from_slice(&data).unwrap_or_else(|_| json!(String::from_utf8_lossy(&data))),
        )
    }
    async fn api(&self, path: &str, body: Value) -> Value {
        let (status, result) = self.request(path, body).await;
        assert!(status.is_success(), "{path} {status} {result}");
        result
    }
    async fn run(&self, agent: &str, note: &str) -> String {
        self.api(
            &format!("personal/{agent}/runs"),
            json!({"content":note,"lane":"worker"}),
        )
        .await["id"]
            .as_str()
            .unwrap()
            .to_owned()
    }
    async fn claim(&self) -> TaskRecord {
        self.state
            .store
            .claim_next_task(&now(), &timestamp_after_seconds(120), "test")
            .await
            .unwrap()
            .unwrap()
    }
    async fn finish(&self, mut task: TaskRecord) {
        task.status = "completed".into();
        task.updated_at = now();
        task.completed_at = Some(now());
        assert!(self
            .state
            .store
            .finish_claimed_task(&task, None, None)
            .await
            .unwrap());
    }
    async fn input(&self, id: &str, note: &str) -> Value {
        self.api(
            &format!("runs/{id}/inputs"),
            json!({"content":note,"idempotency_key":note}),
        )
        .await
    }
    async fn wait_event(&self, run: &TaskRecord, name: &str) {
        wait_for_runtime_event(&self.state, run, name).await;
    }
}

/// Synchronize stdio fixtures on the exact turn's published event, so process
/// startup is never mistaken for a running turn or a pending approval.
pub(super) async fn wait_for_runtime_event(
    state: &AppState,
    run: &TaskRecord,
    name: &str,
) -> Value {
    timeout(Duration::from_secs(12), async {
        loop {
            let task = state.store.get_task(&run.id).await.unwrap();
            let events = state
                .store
                .list_events(run.session_id.as_ref().unwrap(), -1)
                .await
                .unwrap();
            if let Some(event) = events
                .into_iter()
                .find(|e| e.event_type == name && e.data["run_id"] == run.id)
            {
                break event.data;
            }
            if let Some(task) = task {
                assert_eq!(task.status, "running", "run ended before {name}");
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("missing {name} for {}", run.id))
}

#[tokio::test]
async fn confirmed_rejections_keep_only_public_diagnostics_across_reopen() {
    for scenario in ["initial-rejection", "terminal-rejection"] {
        let dir = tempfile::tempdir().unwrap();
        let f = Fixture::open(dir.path()).await;
        let session = f.api("sessions", json!({"agent_id":"codex"})).await;
        let sid = session["id"].as_str().unwrap();
        let queued = f
            .api(&format!("sessions/{sid}/runs"), json!({"content":scenario}))
            .await;
        let run = f.claim().await;
        assert_eq!(queued["id"], run.id);
        let path = format!("runs/{}", run.id);
        timeout(Duration::from_secs(15), execute_task(&f.state, run))
            .await
            .unwrap();
        let first = f.api(&path, Value::Null).await;
        assert_eq!(first["status"], "failed");
        assert_eq!(first["error"], "invalid_request_error");
        assert_eq!(first["needs_reconciliation"], false);
        let wire = context_budget::get_session_wire_log(sid);
        drop(f);
        let reopened = Fixture::open(dir.path()).await;
        let restored = reopened.api(&path, Value::Null).await;
        assert_eq!(restored["error"], first["error"]);
        let events = reopened
            .state
            .store
            .event_page(sid, None, -1)
            .await
            .unwrap();
        for kind in ["prompt.provider_failed", "prompt.failed"] {
            let records: Vec<_> = events
                .iter()
                .filter(|event| event.event_type == kind)
                .collect();
            assert_eq!(records.len(), 1);
            assert_eq!(records[0].data["error"], first["error"]);
        }
        let public = json!([first, restored, events, wire]).to_string();
        for marker in ["sample.scene", "private-input", "untrusted-detail"] {
            assert!(!public.contains(marker));
        }
    }
}

#[tokio::test]
async fn dispatcher_is_separate_and_parent_cancellation_stops_only_linked_work() {
    let dir = tempfile::tempdir().unwrap();
    let f = Fixture::open(dir.path()).await;
    let worker = f.run("acp", "background").await;
    let active = f.claim().await;
    let path = format!("personal/acp/runs/{worker}/steer");
    let dispatch = f.api(&path, json!({"note":"progress?"})).await;
    assert_eq!(dispatch["outcome"], "dispatcher_turn");
    let dispatcher = f.claim().await;
    assert_ne!(dispatcher.thread_id, active.thread_id);
    assert!(dispatcher.prompt.contains(&worker));
    let child = f
        .api(
            "personal/acp/runs",
            json!({"lane":"worker","content":"independent","parent_run_id":dispatcher.id}),
        )
        .await;
    let child = child["id"].as_str().unwrap();
    assert_eq!(
        f.state
            .store
            .run_parent(child)
            .await
            .unwrap()
            .unwrap()
            .on_parent_cancel,
        "abandon"
    );
    f.api(&format!("runs/{}/cancel", dispatcher.id), json!({}))
        .await;
    assert_eq!(
        f.state.store.get_task(child).await.unwrap().unwrap().status,
        "queued"
    );
    assert_eq!(
        f.request(
            &format!("personal/claude/runs/{worker}/steer"),
            json!({"mode":"stop"})
        )
        .await
        .0,
        StatusCode::NOT_FOUND
    );
    let forward = f
        .api(
            &path,
            json!({"mode":"forward","note":"adjust","idempotency_key":"k"}),
        )
        .await;
    assert_eq!(forward["outcome"], "queued");
    assert_eq!(
        f.state
            .store
            .get_task(&worker)
            .await
            .unwrap()
            .unwrap()
            .status,
        "running"
    );
    let restart = f
        .api(&path, json!({"mode":"preempt","note":"restart"}))
        .await;
    assert_eq!(restart["cancelled_previous"], true);
    assert_eq!(
        f.state
            .store
            .get_task(&worker)
            .await
            .unwrap()
            .unwrap()
            .status,
        "cancel_requested"
    );
    assert_eq!(
        f.state.store.get_task(child).await.unwrap().unwrap().status,
        "queued"
    );
}

#[tokio::test]
async fn queued_inputs_are_fifo_after_reopen_and_idempotent_on_terminal_runs() {
    for agent in ["acp", "model"] {
        let dir = tempfile::tempdir().unwrap();
        let f = Fixture::open(dir.path()).await;
        let id = f.run(agent, "original").await;
        let run = f.claim().await;
        assert_eq!(
            f.api(&format!("runs/{id}"), Value::Null).await["steer"],
            "none"
        );
        let decision = f
            .api(
                &format!("sessions/personal_{agent}/admit"),
                json!({"message":{"engine_can_steer":true}}),
            )
            .await;
        assert_eq!(decision["decision"]["action"], "queue");
        let receipt = f.input(&id, "first").await;
        assert_eq!(receipt["outcome"], "queued");
        assert_eq!(f.input(&id, "first").await["input_id"], receipt["input_id"]);
        assert_eq!(f.input(&id, "second").await["outcome"], "queued");
        assert_eq!(
            f.request(
                &format!("runs/{id}/inputs"),
                json!({"content":"wrong","idempotency_key":"first"})
            )
            .await
            .0,
            StatusCode::CONFLICT
        );
        let lane = run.thread_id.clone();
        f.finish(run).await;
        drop(f);
        let f = Fixture::open(dir.path()).await;
        for note in ["first", "second"] {
            let task = f.claim().await;
            assert_eq!(task.prompt, note);
            assert_eq!(task.thread_id, lane);
            f.finish(task).await;
        }
        assert_eq!(f.input(&id, "first").await["input_id"], receipt["input_id"]);
        assert_eq!(f.input(&id, "late").await["outcome"], "refused");
        assert_eq!(f.state.store.list_tasks().await.unwrap().len(), 3);
    }
}

#[tokio::test]
async fn claude_withdraws_unconfirmed_reply_before_singular_uuid_ack() {
    let dir = tempfile::tempdir().unwrap();
    let f = Fixture::open(dir.path()).await;
    std::fs::write(
        dir.path().join("steer_fixture.cjs"),
        r#"
const send = value => console.log(JSON.stringify(value))
const text = text => send({type:'assistant',message:{content:[{type:'text',text}]}})
require('node:readline').createInterface({input:process.stdin}).on('line', line => {
  const msg = JSON.parse(line)
  if (!msg.uuid) return text('earlier token=')
  send({type:'result',result:'earlier'})
  text('adjusted')
  send({type:'result',result:'adjusted',user_message_uuid:msg.uuid})
})
"#,
    )
    .unwrap();
    let id = f.run("claude", "original").await;
    let run = f.claim().await;
    let state = f.state.clone();
    let task = run.clone();
    let exec = tokio::spawn(async move { execute_task(&state, task).await });
    f.wait_event(&run, "prompt.delta").await;
    f.input(&id, "adjust").await;
    timeout(Duration::from_secs(12), exec)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(f.input(&id, "adjust").await["outcome"], "steered");
    let final_run = f.api(&format!("runs/{id}"), Value::Null).await;
    assert_eq!(final_run["output"], "adjusted");
    let events = f
        .state
        .store
        .list_events(run.session_id.as_ref().unwrap(), -1)
        .await
        .unwrap();
    let replies: Vec<_> = events
        .iter()
        .filter(|e| e.data["run_id"] == id)
        .filter(|e| {
            matches!(
                e.event_type.as_str(),
                "prompt.delta" | "prompt.reply.promote_to_thought"
            )
        })
        .collect();
    assert_eq!(replies.len(), 3, "{replies:?}");
    assert_eq!(replies[0].event_type, "prompt.delta");
    assert_eq!(replies[1].event_type, "prompt.reply.promote_to_thought");
    // The previous trailing credential marker must not mask the new reply.
    assert_eq!(replies[2].data["delta"], "adjusted");
}

#[tokio::test]
async fn stdio_peers_steer_only_after_tool_completion_and_reject_to_same_lane() {
    for (agent, scenario, capability) in [
        ("codex", "accept-fixture", "native"),
        ("codex", "reject-fixture", "native"),
        ("claude", "accept-fixture", "next_step"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        // Exercise child admission with a stable process contract. The
        // turn-scoped automation variant is exercised in runtime.rs.
        let f = Fixture::with_automation(dir.path(), scenario != "reject-fixture").await;
        let id = f.run(agent, scenario).await;
        let run = f.claim().await;
        assert_eq!(
            f.api(&format!("runs/{id}"), Value::Null).await["steer"],
            capability
        );
        let state = f.state.clone();
        let task = run.clone();
        let exec = tokio::spawn(async move { execute_task(&state, task).await });
        f.wait_event(&run, "prompt.tool.started").await;
        let receipt = f.input(&id, "adjust").await;
        timeout(Duration::from_secs(12), exec)
            .await
            .unwrap()
            .unwrap();
        let final_run = f.api(&format!("runs/{id}"), Value::Null).await;
        assert_eq!(
            final_run["output"], "adjusted",
            "{agent} {scenario} {final_run}"
        );
        let replay = f.input(&id, "adjust").await;
        assert_eq!(replay["input_id"], receipt["input_id"]);
        if scenario == "reject-fixture" {
            assert_eq!(replay["outcome"], "queued");
            let next = f.claim().await;
            assert_eq!(next.prompt, "adjust");
            assert_eq!(next.thread_id, run.thread_id);
        } else {
            assert_eq!(replay["outcome"], "steered");
            assert_eq!(
                f.state
                    .store
                    .list_messages(run.session_id.as_ref().unwrap())
                    .await
                    .unwrap()
                    .iter()
                    .filter(|m| m.content == "adjust")
                    .count(),
                1
            );
        }
        f.state.codex_warm.close_all().await;
    }
}

#[tokio::test]
async fn dispatcher_messages_survive_restart_in_order_and_stop_is_scoped() {
    let dir = tempfile::tempdir().unwrap();
    let f = Fixture::open(dir.path()).await;
    let worker = f.run("acp", "background").await;
    let active = f.claim().await;
    let path = format!("personal/acp/runs/{worker}/steer");
    f.api(&path, json!({"note":"progress?"})).await;
    let dispatcher = f.claim().await;
    for note in ["one", "two"] {
        let receipt = f.api(&path, json!({"note":note})).await;
        assert_eq!(receipt["outcome"], "queued");
        assert_eq!(receipt["id"], dispatcher.id);
    }
    f.finish(dispatcher.clone()).await;
    drop(f);
    let f = Fixture::open(dir.path()).await;
    for note in ["one", "two"] {
        let followup = f.claim().await;
        assert!(followup.prompt.ends_with(note));
        assert_eq!(followup.thread_id, dispatcher.thread_id);
        f.finish(followup).await;
    }
    let child = f.run("acp", "linked").await;
    f.state
        .store
        .link_run(&child, &active.id, cuemesh_persist::REQUEST_CANCEL, &now())
        .await
        .unwrap();
    let unrelated = f.run("acp", "unrelated").await;
    assert_eq!(
        f.api(&path, json!({"mode":"stop"})).await["outcome"],
        "stopped_run"
    );
    assert_eq!(
        f.state
            .store
            .get_task(&child)
            .await
            .unwrap()
            .unwrap()
            .status,
        "cancelled"
    );
    assert_eq!(
        f.state
            .store
            .get_task(&unrelated)
            .await
            .unwrap()
            .unwrap()
            .status,
        "queued"
    );
}

#[tokio::test]
async fn dispatcher_steers_its_own_live_turn_instead_of_the_worker() {
    let dir = tempfile::tempdir().unwrap();
    let f = Fixture::open(dir.path()).await;
    let worker = f.run("codex", "worker").await;
    let background = f.claim().await;
    let path = format!("personal/codex/runs/{worker}/steer");
    f.api(&path, json!({"note":"progress?"})).await;
    let dispatcher = f.claim().await;
    let state = f.state.clone();
    let task = dispatcher.clone();
    let exec = tokio::spawn(async move { execute_task(&state, task).await });
    f.wait_event(&dispatcher, "prompt.tool.started").await;
    let receipt = f.api(&path, json!({"note":"adjust"})).await;
    timeout(Duration::from_secs(12), exec)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(receipt["id"], dispatcher.id);
    assert!(matches!(
        receipt["outcome"].as_str(),
        Some("steered_dispatcher" | "queued")
    ));
    assert_eq!(
        f.state
            .store
            .get_task(&background.id)
            .await
            .unwrap()
            .unwrap()
            .status,
        "running"
    );
    assert_eq!(
        run_output(&f.state, &dispatcher).await.unwrap().as_deref(),
        Some("adjusted")
    );
    assert_eq!(f.state.store.list_tasks().await.unwrap().len(), 2);
    f.state.codex_warm.close_all().await;
}

#[tokio::test]
async fn reconciliation_fences_both_inputs_and_dispatcher_admission() {
    let dir = tempfile::tempdir().unwrap();
    let f = Fixture::open(dir.path()).await;
    let id = f.run("acp", "background").await;
    let _worker = f.claim().await;
    let uncertain = f.run("acp", "uncertain").await;
    let mut task = f.claim().await;
    assert_eq!(task.id, uncertain);
    task.status = "failed".into();
    task.last_error = Some(cuemesh_core::RECONCILIATION_REQUIRED_ERROR.into());
    task.updated_at = now();
    task.completed_at = Some(now());
    f.state
        .store
        .finish_claimed_task(&task, None, None)
        .await
        .unwrap();
    let refused = f.input(&id, "follow up").await;
    assert_eq!(refused["outcome"], "refused");
    assert_eq!(refused["reason"], "needs_reconciliation");
    let path = format!("personal/acp/runs/{id}/steer");
    assert_eq!(
        f.request(&path, json!({"note":"progress?"})).await.0,
        StatusCode::CONFLICT
    );
    assert_eq!(f.state.store.list_tasks().await.unwrap().len(), 2);
}

#[tokio::test]
async fn ambiguous_write_is_never_replayed_but_later_inputs_recover() {
    let dir = tempfile::tempdir().unwrap();
    let f = Fixture::open(dir.path()).await;
    let id = f.run("codex", "original").await;
    let mut run = f.claim().await;
    let session = run.session_id.as_deref().unwrap();
    let first = f.input(&id, "in flight").await;
    let reserved = f.state.store.reserve_input(&run).await.unwrap().unwrap();
    assert_eq!(first["input_id"], reserved.id);
    f.input(&id, "untouched").await;
    run.status = "failed".into();
    run.last_error = Some(cuemesh_core::RECONCILIATION_REQUIRED_ERROR.into());
    run.updated_at = now();
    run.completed_at = Some(now());
    assert!(f
        .state
        .store
        .finish_claimed_task(&run, None, None)
        .await
        .unwrap());
    assert_eq!(
        f.input(&id, "in flight").await["reason"],
        "provider_outcome_unconfirmed"
    );
    assert!(f
        .state
        .store
        .claim_next_task(&now(), &timestamp_after_seconds(120), "test")
        .await
        .unwrap()
        .is_none());
    f.state
        .store
        .acknowledge_uncertain(session, &id, "verified fixture")
        .await
        .unwrap();
    let next = f.claim().await;
    assert_eq!(next.prompt, "untouched");
    f.finish(next).await;
    assert_eq!(f.state.store.list_tasks().await.unwrap().len(), 2);
}

#[tokio::test]
async fn native_session_approval_survives_a_second_turn_but_not_a_policy_save() {
    exercise_session_approval(
        "session-scope-probe",
        "native_thread",
        false,
        &[
            (true, "", Some("acceptForSession"), "granted"),
            (false, "", None, "reused"),
            (true, "", Some("decline"), "declined"),
        ],
    )
    .await;
}

#[tokio::test]
async fn local_session_approval_only_reuses_an_exact_command_from_the_owner_card() {
    let grant = Some(run_approvals::SESSION_COMMAND_OPTION);
    exercise_session_approval(
        "command-memory-probe",
        "cuemesh_command",
        false,
        &[
            (true, "", grant, "accept"),
            (false, "", None, "accept"),
            (false, "alternate", Some("decline"), "decline"),
            (false, "", grant, "accept"),
            (false, "directory", Some("decline"), "decline"),
            (false, "", grant, "accept"),
            (true, "", Some("decline"), "decline"),
            (false, "", Some("accept"), "accept"),
            (false, "", Some("decline"), "decline"),
        ],
    )
    .await;
}

#[tokio::test]
async fn desktop_personal_session_approval_reaches_the_native_command() {
    exercise_session_approval(
        "command-memory-probe",
        "cuemesh_command",
        true,
        &[
            (
                true,
                "",
                Some(run_approvals::SESSION_COMMAND_OPTION),
                "accept",
            ),
            (false, "", None, "accept"),
            (false, "alternate", Some("decline"), "decline"),
        ],
    )
    .await;
}

async fn exercise_session_approval(
    probe: &str,
    scope: &str,
    desktop: bool,
    cases: &[(bool, &str, Option<&str>, &str)],
) {
    let dir = tempfile::tempdir().unwrap();
    let f = Fixture::open(dir.path()).await;
    let session = if desktop {
        json!({"id":personal::ensure_personal_session(&f.state, "codex").await.unwrap().id})
    } else {
        f.api("sessions", json!({"agent_id":"codex"})).await
    };
    let sid = session["id"].as_str().unwrap();
    let base = format!("sessions/{sid}");
    let save = || async {
        let policy = format!("{base}/policy");
        let current = f.api(&policy, Value::Null).await;
        let req = Request::builder()
            .method("PUT")
            .uri(format!("/api/v1/{policy}"))
            .header("content-type", "application/json")
            .body(Body::from(
                json!({"expected_revision":current["revision"],"permission_mode":"approval"})
                    .to_string(),
            ))
            .unwrap();
        assert_eq!(
            f.app.clone().oneshot(req).await.unwrap().status(),
            StatusCode::OK
        );
    };
    for &(reset, variant, decision, expected) in cases {
        if reset {
            save().await;
        }
        let content = format!("{probe} {variant}");
        let queued = if desktop {
            f.api(
                "personal/codex/runs",
                json!({"content":content,"source":"desktop","lane":"auto",
                "context":{"kind":"other","app":"desktop","origin_source":"desktop","attrs":{}}}),
            )
            .await
        } else {
            f.api(&format!("{base}/runs"), json!({"content":content}))
                .await
        };
        let task = f.claim().await;
        assert_eq!(queued["id"], task.id);
        assert!(run_approvals::interactive::interactive_chat(&task));
        if desktop {
            for variant in [
                "worker", "voice", "schedule", "parent", "foreign", "override", "later",
            ] {
                let mut other = task.clone();
                match variant {
                    "worker" => other.thread_id = Some(format!("{sid}:lane:worker_1")),
                    "voice" => other.context.as_mut().unwrap()["kind"] = json!("voice"),
                    "schedule" => other.source = "schedule".into(),
                    "parent" => {
                        other.context.as_mut().unwrap()["attrs"]["parent_run_id"] = json!("parent")
                    }
                    "foreign" => other.context.as_mut().unwrap()["origin_source"] = json!("relay"),
                    "override" => {
                        other.options_json = Some(json!({"permission_mode":"plan"}).to_string())
                    }
                    _ => other.run_after = timestamp_after_seconds(60),
                }
                assert!(
                    !run_approvals::interactive::interactive_chat(&other),
                    "{variant}"
                );
            }
        }
        let state = f.state.clone();
        let run = task.clone();
        let exec = tokio::spawn(async move { execute_task(&state, run).await });
        if let Some(option) = decision {
            let event = wait_for_runtime_event(&f.state, &task, "prompt.approval.requested").await;
            let snapshot = f.api(&format!("{base}/approvals"), Value::Null).await;
            let card = &snapshot["approvals"][0];
            assert_eq!(card["command_execution"]["session_scope"], scope);
            assert_eq!(card["approval_id"], event["approval_id"]);
            let callback = card["approval_id"].as_str().unwrap();
            let path = format!("runs/{}/approvals/{callback}", task.id);
            if option == "acceptForSession" || option == run_approvals::SESSION_COMMAND_OPTION {
                for invalid in [
                    json!({"option_id":option}),
                    json!({"session_id":"wrong","option_id":option}),
                ] {
                    assert_eq!(f.request(&path, invalid).await.0, StatusCode::CONFLICT);
                }
                let control = format!("runs/{}/control", task.id);
                let mut attempt = json!({"kind":"approval_decision","source":"http","idempotency_key":"wrong-route",
                    "payload":{"approval_id":callback,"option_id":option}});
                assert_eq!(
                    f.request(&control, attempt.clone()).await.0,
                    StatusCode::CONFLICT
                );
                attempt["payload"]["card_session"] = json!(sid);
                assert!(!f.request(&control, attempt).await.0.is_success());
            }
            let receipt = f
                .api(&path, json!({"session_id":sid,"option_id":option}))
                .await;
            assert_eq!(receipt["control"]["outcome"], "resolved");
            assert_eq!(receipt["session_id"], sid);
            assert_eq!(receipt["option_id"], option);
            assert_eq!(receipt["run_id"], task.id);
            assert_eq!(receipt["approval_id"], callback);
        }
        timeout(Duration::from_secs(12), exec)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            run_output(&f.state, &task).await.unwrap().as_deref(),
            Some(expected)
        );
        let events = f.state.store.list_events(sid, -1).await.unwrap();
        let reused = events
            .iter()
            .filter(|e| e.event_type == "prompt.approval.reused" && e.data["run_id"] == task.id)
            .count();
        assert_eq!(
            reused,
            usize::from(scope == "cuemesh_command" && decision.is_none())
        );
        assert_eq!(
            events
                .iter()
                .filter(
                    |e| e.event_type == "prompt.approval.requested" && e.data["run_id"] == task.id
                )
                .count(),
            usize::from(decision.is_some())
        );
    }
    f.state.codex_warm.close_all().await;
}

#[tokio::test]
async fn approval_requires_its_own_route() {
    let dir = tempfile::tempdir().unwrap();
    let f = Fixture::open(dir.path()).await;
    let id = f.run("codex", "approval-fixture").await;
    let run = f.claim().await;
    let state = f.state.clone();
    let task = run.clone();
    let exec = tokio::spawn(async move { execute_task(&state, task).await });
    f.wait_event(&run, "prompt.approval.requested").await;
    let receipt = f.input(&id, "accept").await;
    assert_eq!(receipt["reason"], "pending_approval");
    let approvals = f
        .api("sessions/personal_codex/approvals", Value::Null)
        .await;
    let approval = approvals["approvals"][0]["approval_id"].as_str().unwrap();
    // This fixture deliberately omits item identity. Only rejection is valid.
    assert_eq!(
        approvals["approvals"][0]["options"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(approvals["approvals"][0]["options"][0]["id"], "decline");
    let refused = f
        .request(
            &format!("runs/{id}/approvals/{approval}"),
            json!({"session_id":"personal_codex","option_id":"accept"}),
        )
        .await;
    assert_eq!(refused.0, StatusCode::BAD_REQUEST);
    f.api(
        &format!("runs/{id}/approvals/{approval}"),
        json!({"option_id":"decline"}),
    )
    .await;
    timeout(Duration::from_secs(12), exec)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(f.claim().await.prompt, "accept");
    f.state.codex_warm.close_all().await;
}

#[tokio::test]
async fn masked_inputs_still_detect_key_reuse_across_restart() {
    let dir = tempfile::tempdir().unwrap();
    let f = Fixture::open(dir.path()).await;
    let id = f.run("acp", "background").await;
    let path = format!("runs/{id}/inputs");
    let body = |value: &str| json!({"content":format!("token={value}"),"idempotency_key":"same"});
    let first = f.api(&path, body("alpha")).await;
    drop(f);
    let f = Fixture::open(dir.path()).await;
    let second = f.api(&path, body("alpha")).await;
    assert_eq!(first["input_id"], second["input_id"]);
    assert_eq!(
        f.request(&path, body("bravo")).await.0,
        StatusCode::CONFLICT
    );
    f.finish(f.claim().await).await;
    assert_eq!(f.claim().await.prompt, "token=[REDACTED]");
}
