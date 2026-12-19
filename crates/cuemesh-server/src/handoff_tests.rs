use super::*;
use axum::body::Body;
use axum::http::Request;
use cuemesh_core::ApprovalRecord;
use cuemesh_manifest::ManifestSet;
use cuemesh_persist::SqliteStore;
use tempfile::TempDir;
use tower::ServiceExt;

async fn fixture() -> TempDir {
    let dir = tempfile::tempdir().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    async fn chat(Json(body): Json<Value>) -> Json<Value> {
        let messages = body["messages"].as_array().unwrap();
        let prompt = messages.last().unwrap()["content"].to_string();
        let text = if prompt.contains("emit_plan") {
            r#"```cuemesh-subagents
{"children":[{"agent_id":"local","label":"test","task":"echo_plan"}]}
```"#
        } else if prompt.contains("echo_plan") {
            "emit_plan"
        } else if prompt.contains("delegated work report") {
            "Parent summary"
        } else {
            "Worker found 42"
        };
        Json(json!({"model":"fixture","choices":[{"message":{"role":"assistant","content":text}}]}))
    }
    let mock = Router::new().route("/v1/chat/completions", post(chat));
    tokio::spawn(async move { axum::serve(listener, mock).await.unwrap() });
    std::fs::write(
        dir.path().join("team.cuemesh.yaml"),
        format!(
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata:
  name: handoff-test
agents:
  - id: local
    type: model-api
    provider: fixture
    model: fixture
    entrypoints:
      acp:
        delegation_parent: true
        delegation_target: true
      model:
        base_url: http://{address}/v1
        protocol: chat
        stream: false
        allow_private_base_url: true
    capabilities:
      sessions: supported
  - id: worker
    type: model-api
    provider: fixture
    model: fixture
    entrypoints:
      model:
        base_url: http://{address}/v1
        protocol: chat
        stream: false
        allow_private_base_url: true
    capabilities:
      sessions: supported
"#
        ),
    )
    .unwrap();
    dir
}

async fn open(dir: &TempDir) -> AppState {
    let db = Arc::new(SqliteStore::open(&dir.path().join("test.db")).unwrap());
    db.migrate().await.unwrap();
    let set = ManifestSet::load(dir.path()).unwrap();
    AppState::new(Directory::new(set), db, "local", "127.0.0.1:0", None).unwrap()
}

async fn api(state: &AppState, path: &str, body: Option<Value>) -> Value {
    request_json(state, path, body, StatusCode::OK).await
}

async fn request_json(
    state: &AppState,
    path: &str,
    body: Option<Value>,
    expected: StatusCode,
) -> Value {
    let request = Request::builder().uri(format!("/api/v1/{path}"));
    let request = match body {
        Some(body) => request
            .method("POST")
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap(),
        None => request.body(Body::empty()).unwrap(),
    };
    let res = router(state.clone()).oneshot(request).await.unwrap();
    let status = res.status();
    let bytes = axum::body::to_bytes(res.into_body(), 1024 * 1024)
        .await
        .unwrap();
    assert!(
        status == expected || (expected == StatusCode::OK && status.is_success()),
        "{path} {status} {}",
        String::from_utf8_lossy(&bytes)
    );
    serde_json::from_slice(&bytes).unwrap()
}

async fn assign(state: &AppState, parent: &str, key: &str) -> Value {
    api(
        state,
        &format!("sessions/{parent}/subagents/assign"),
        Some(json!({
            "key":key,"recipient":{"agent_id":"local","label":key,"task":"Count the samples"}
        })),
    )
    .await["children"][0]
        .clone()
}

async fn claim(state: &AppState) -> TaskRecord {
    state
        .store
        .claim_next_task(&now(), &timestamp_after_seconds(120), "fixture")
        .await
        .unwrap()
        .unwrap()
}

async fn finish(state: &AppState, mut task: TaskRecord, status: &str) {
    task.status = status.into();
    task.updated_at = now();
    task.completed_at = Some(task.updated_at.clone());
    assert!(state
        .store
        .finish_claimed_task(&task, None, None)
        .await
        .unwrap());
    assert!(!state
        .store
        .finish_claimed_task(&task, None, None)
        .await
        .unwrap());
}

async fn reports(state: &AppState) -> Vec<TaskRecord> {
    state
        .store
        .list_tasks()
        .await
        .unwrap()
        .into_iter()
        .filter(|t| t.source == WAKE_SOURCE)
        .collect()
}

#[tokio::test]
async fn http_assign_scheduler_executes_one_parent_summary_and_keeps_result_contract() {
    let dir = fixture().await;
    let state = open(&dir).await;
    let parent = open_session_for_agent(&state, "local").await.unwrap().id;
    let child = assign(&state, &parent, "count").await;
    assert_eq!(
        assign(&state, &parent, "count").await["run_id"],
        child["run_id"]
    );
    let (stop, rx) = tokio::sync::watch::channel(false);
    let scheduler = scheduler::start(&state, rx);
    let report = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if let Some(task) = reports(&state).await.pop() {
                if conversations::terminal(&task.status) {
                    break task;
                }
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .expect("scheduler did not deliver a report");
    stop.send(true).unwrap();
    scheduler.shutdown().await;
    assert_eq!(report.status, "completed", "{:?}", report.last_error);
    assert_eq!(report.session_id.as_deref(), Some(parent.as_str()));
    assert_eq!(
        conversations::run_output(&state, &report)
            .await
            .unwrap()
            .as_deref(),
        Some("Parent summary")
    );
    let list = api(&state, &format!("sessions/{parent}/handoffs"), None).await;
    assert_eq!(list["handoffs"].as_array().unwrap().len(), 1);
    let id = list["handoffs"][0]["handoff_id"].as_str().unwrap();
    let item = api(&state, &format!("handoffs/{id}"), None).await;
    assert_eq!(item["target_run_id"], child["run_id"]);
    assert_eq!(item["wake_run_id"], report.id);
    let statuses: Vec<_> = item["audit"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| &row["status"])
        .collect();
    assert_eq!(json!(statuses), json!(["queued", "running", "completed"]));
    assert!(report.prompt.contains(id) && report.prompt.contains("Worker found 42"));
    let events = state.store.list_events(&parent, -1).await.unwrap();
    let results: Vec<_> = events
        .iter()
        .filter(|e| e.event_type == "subagent.result")
        .collect();
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].data["message_id"], item["result_ref"]);
    assert!(report.prompt.contains(item["result_ref"].as_str().unwrap()));
    assert_eq!(
        api(&state, &format!("sessions/{parent}/subagents"), None).await["children"][0]["status"],
        "completed"
    );
    dispatch_pending(&state).await.unwrap();
    assert_eq!(reports(&state).await.len(), 1);
    println!(
        "{} -> {} -> {}: Parent summary",
        child["run_id"], id, report.id
    );
}

#[tokio::test]
async fn busy_then_approval_then_restart_coalesces_failure_and_cancellation_once() {
    let dir = fixture().await;
    let state = open(&dir).await;
    let parent = open_session_for_agent(&state, "local").await.unwrap();
    conversations::enqueue_prompt(&state, &parent, "Busy", "web", None)
        .await
        .unwrap();
    let busy = claim(&state).await;
    let failed = assign(&state, &parent.id, "failure").await;
    let running = claim(&state).await;
    assert_eq!(failed["run_id"], running.id);
    finish(&state, running, "failed").await;
    let cancelled = assign(&state, &parent.id, "cancel").await;
    let path = format!(
        "sessions/{}/subagents/{}/cancel",
        parent.id,
        cancelled["session_id"].as_str().unwrap()
    );
    for _ in 0..2 {
        api(&state, &path, Some(json!({}))).await;
    }
    dispatch_pending(&state).await.unwrap();
    assert!(reports(&state).await.is_empty());
    finish(&state, busy, "completed").await;
    let mut approval = ApprovalRecord {
        id: "approval".into(),
        session_id: Some(parent.id.clone()),
        run_id: None,
        status: "pending".into(),
        summary: "Review".into(),
        created_at: now(),
        decided_at: None,
        decided_by: None,
    };
    state.store.upsert_approval(&approval).await.unwrap();
    drop(state);
    let state = open(&dir).await;
    dispatch_pending(&state).await.unwrap();
    assert!(reports(&state).await.is_empty());
    assert_eq!(
        state
            .store
            .get_approval("approval")
            .await
            .unwrap()
            .unwrap()
            .status,
        "pending"
    );
    approval.status = "denied".into();
    assert!(state
        .store
        .decide_pending_approval(&approval)
        .await
        .unwrap());
    let peer = open(&dir).await;
    let (left, right) = tokio::join!(dispatch_pending(&state), dispatch_pending(&peer));
    left.unwrap();
    right.unwrap();
    let report = claim(&state).await;
    assert_eq!(report.source, WAKE_SOURCE);
    let rows = state.store.handoffs(&parent.id).await.unwrap();
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().any(|r| r.status == "failed"));
    assert!(rows.iter().any(|r| r.status == "cancelled"));
    for row in rows {
        assert_eq!(row.wake_run_id.as_deref(), Some(report.id.as_str()));
        assert!(report.prompt.contains(&row.handoff_id) && report.prompt.contains(&row.status));
        let events = state
            .store
            .list_events(&row.target_session_id, -1)
            .await
            .unwrap();
        assert!(events
            .iter()
            .any(|e| Some(&e.id) == row.result_ref.as_ref()));
    }
    conversations::execute_task(&state, report).await;
    drop(peer);
    drop(state);
    let state = open(&dir).await;
    dispatch_pending(&state).await.unwrap();
    assert_eq!(reports(&state).await.len(), 1);
    assert_eq!(
        assign(&state, &parent.id, "failure").await["run_id"],
        failed["run_id"]
    );
    assert_eq!(state.store.handoffs(&parent.id).await.unwrap().len(), 2);
}

#[tokio::test]
async fn input_request_is_not_progress_or_a_decision_and_completion_has_its_own_revision() {
    let dir = fixture().await;
    let state = open(&dir).await;
    let parent = open_session_for_agent(&state, "local").await.unwrap().id;
    assign(&state, &parent, "question").await;
    let task = claim(&state).await;
    let session = task.session_id.as_deref().unwrap();
    for kind in [
        "prompt.delta",
        "prompt.approval.requested",
        "prompt.approval.resolved",
    ] {
        let ev = event(
            session,
            kind,
            json!({"run_id":task.id,"approval_id":"question"}),
        );
        assert!(state.store.append_prompt_delta(&task, &ev).await.unwrap());
        dispatch_pending(&state).await.unwrap();
        if kind == "prompt.delta" {
            assert!(reports(&state).await.is_empty());
        } else if kind == "prompt.approval.requested" {
            let report = claim(&state).await;
            assert!(report.prompt.contains("needs_input") && report.prompt.contains(&ev.id));
            finish(&state, report, "completed").await;
            dispatch_pending(&state).await.unwrap();
            assert_eq!(reports(&state).await.len(), 1);
            assert_eq!(
                state
                    .store
                    .get_task(&task.id)
                    .await
                    .unwrap()
                    .unwrap()
                    .status,
                "running"
            );
        }
    }
    finish(&state, task, "completed").await;
    dispatch_pending(&state).await.unwrap();
    assert_eq!(reports(&state).await.len(), 2);
    assert!(claim(&state).await.prompt.contains("completed"));
}

#[tokio::test]
async fn plan_records_source_run_and_a_wake_echoing_a_plan_cannot_recurse() {
    let dir = fixture().await;
    let state = open(&dir).await;
    let parent = open_session_for_agent(&state, "local").await.unwrap();
    let source = conversations::enqueue_prompt(&state, &parent, "emit_plan", "web", None)
        .await
        .unwrap();
    conversations::execute_task(&state, claim(&state).await).await;
    let rows = state.store.handoffs(&parent.id).await.unwrap();
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    assert_eq!(row.source_run_id.as_deref(), Some(source.id.as_str()));
    assert_eq!(row.root_id, row.handoff_id);
    let child = claim(&state).await;
    assert_eq!(child.id, row.target_run_id);
    conversations::execute_task(&state, child).await;
    dispatch_pending(&state).await.unwrap();
    let report = claim(&state).await;
    assert_eq!(report.source, WAKE_SOURCE);
    conversations::execute_task(&state, report.clone()).await;
    let output = conversations::run_output(&state, &report)
        .await
        .unwrap()
        .unwrap();
    assert!(output.contains("cuemesh-subagents"), "{output}");
    dispatch_pending(&state).await.unwrap();
    assert_eq!(state.store.handoffs(&parent.id).await.unwrap().len(), 1);
    assert_eq!(state.store.list_tasks().await.unwrap().len(), 3);
}

#[tokio::test]
async fn nested_dcc_handoff_retains_instance_and_lineage_after_cascade_cancel() {
    let dir = fixture().await;
    let state = open(&dir).await;
    let parent = open_session_for_agent(&state, "local").await.unwrap().id;
    let context = json!({
        "kind": "dcc", "app": "maya", "attrs": {"gateway_session": "instance-test"}
    });
    let run = api(
        &state,
        &format!("sessions/{parent}/runs"),
        Some(json!({"content":"inspect", "context":context})),
    )
    .await;
    let child = api(
        &state,
        &format!("sessions/{parent}/subagents/assign"),
        Some(json!({
            "key":"inspect","parent_run_id":run["id"],"dcc_source_run_id":run["id"],
            "recipient":{"agent_id":"local","label":"inspect","task":"inspect"}
        })),
    )
    .await["children"][0]
        .clone();
    let session = child["session_id"].as_str().unwrap();
    api(
        &state,
        &format!("sessions/{session}/subagents/assign"),
        Some(json!({
            "key":"inspect","parent_run_id":child["run_id"],
            "recipient":{"agent_id":"worker","label":"inspect","task":"inspect"}
        })),
    )
    .await;
    conversations::request_cancel(&state, run["id"].as_str().unwrap())
        .await
        .unwrap();
    let root = state.store.handoffs(&parent).await.unwrap().pop().unwrap();
    assert_eq!(root.status, "cancelled");
    assert_eq!(root.target_dcc_instance.as_deref(), Some("instance-test"));
    let nested = state
        .store
        .handoffs(session)
        .await
        .unwrap()
        .into_iter()
        .find(|h| h.depth == 1)
        .unwrap();
    assert_eq!(
        nested.parent_handoff_id.as_deref(),
        Some(root.handoff_id.as_str())
    );
    assert_eq!(nested.root_id, root.handoff_id);
    assert_eq!(nested.status, "cancelled");
}

#[tokio::test]
async fn missing_owner_and_ancestor_are_reported_once_to_main_after_approval() {
    let dir = fixture().await;
    let state = open(&dir).await;
    let main = open_session_for_agent(&state, "local").await.unwrap().id;
    let child = assign(&state, &main, "first").await;
    let source = child["session_id"].as_str().unwrap();
    let path = format!("sessions/{source}/subagents/assign");
    let mut approval = ApprovalRecord {
        id: "hold".into(),
        session_id: Some(main.clone()),
        run_id: None,
        status: "pending".into(),
        summary: "review".into(),
        created_at: now(),
        decided_at: None,
        decided_by: None,
    };
    state.store.upsert_approval(&approval).await.unwrap();
    for (reason, recipient) in [
        (
            "missing_owner",
            json!({"label":"test","task":"do not start"}),
        ),
        (
            "ancestor",
            json!({"label":"test","task":"do not start","agent_id":"local"}),
        ),
    ] {
        let input = json!({"key":reason,"recipient":recipient});
        let one = request_json(&state, &path, Some(input.clone()), StatusCode::CONFLICT).await;
        let replay = request_json(&state, &path, Some(input), StatusCode::CONFLICT).await;
        assert_eq!(one, replay);
        assert_eq!(one["code"], "handoff_returned");
        assert_eq!(one["return_reason"], reason);
        let id = one["handoff_id"].as_str().unwrap();
        let record = api(&state, &format!("handoffs/{id}"), None).await;
        assert_eq!(record["returned_to"], main);
        assert_eq!(record["audit"][0]["return_reason"], reason);
        assert!(record.get("target_run_id").is_none());
    }
    assert_eq!(state.store.list_messages(&main).await.unwrap().len(), 2);
    assert_eq!(state.store.list_tasks().await.unwrap().len(), 1);
    dispatch_pending(&state).await.unwrap();
    assert!(reports(&state).await.is_empty());
    drop(state);
    let state = open(&dir).await;
    approval.status = "denied".into();
    assert!(state
        .store
        .decide_pending_approval(&approval)
        .await
        .unwrap());
    dispatch_pending(&state).await.unwrap();
    dispatch_pending(&state).await.unwrap();
    let turns = reports(&state).await;
    assert_eq!(turns.len(), 1);
    assert_eq!(turns[0].session_id.as_deref(), Some(main.as_str()));
    assert!(turns[0].prompt.contains("missing_owner") && turns[0].prompt.contains("ancestor"));
}

#[tokio::test]
async fn replay_after_followup_keeps_the_original_cancel_target_across_restart() {
    let dir = fixture().await;
    let state = open(&dir).await;
    let parent = open_session_for_agent(&state, "local").await.unwrap().id;
    let child = assign(&state, &parent, "stable").await;
    let session = child["session_id"].as_str().unwrap();
    let original = claim(&state).await;
    let next = api(
        &state,
        &format!("sessions/{parent}/subagents/{session}/messages"),
        Some(json!({"message":"next request"})),
    )
    .await;
    assert_ne!(next["run_id"], original.id);
    drop(state);

    let state = open(&dir).await;
    let replay = assign(&state, &parent, "stable").await;
    assert_eq!(replay["run_id"], original.id);
    let named = subagents::spawn_named_subagent(
        &state,
        subagents::SpawnNamedSubagentRequest {
            parent_session_id: Some(parent.clone()),
            key: Some("stable".into()),
            agent_id: "local".into(),
            label: "stable".into(),
            task: "Count the samples".into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(named["subagent"]["run_id"], original.id);
    let list = api(&state, &format!("sessions/{parent}/subagents"), None).await;
    assert_eq!(list["children"][0]["run_id"], next["run_id"]);
    assert_eq!(state.store.handoffs(&parent).await.unwrap().len(), 2);
    let stop = replay["run_id"].as_str().unwrap();
    let cancelled = api(&state, &format!("runs/{stop}/cancel"), Some(json!({}))).await;
    assert_eq!(cancelled["status"], "cancel_requested");
    let followup = next["run_id"].as_str().unwrap();
    assert_eq!(
        state
            .store
            .get_task(followup)
            .await
            .unwrap()
            .unwrap()
            .status,
        "queued"
    );
}

#[tokio::test]
async fn legacy_assignment_replay_requires_a_matching_receipt_and_identity() {
    let dir = fixture().await;
    let state = open(&dir).await;
    let parent = open_session_for_agent(&state, "local").await.unwrap().id;
    let child = assign(&state, &parent, "stable").await;
    let session = child["session_id"].as_str().unwrap();
    let key = format!("session:{parent}:subagents");
    let (revision, mut snapshot) = state.store.settings(&key).await.unwrap();
    let record = snapshot["children"][0].as_object_mut().unwrap();
    assert_eq!(record.remove("assigned_run_id").unwrap(), child["run_id"]);
    state
        .store
        .replace_settings(&key, revision, snapshot)
        .await
        .unwrap();
    assert_eq!(
        assign(&state, &parent, "stable").await["run_id"],
        child["run_id"]
    );

    let next = api(
        &state,
        &format!("sessions/{parent}/subagents/{session}/messages"),
        Some(json!({"message":"second turn"})),
    )
    .await;
    assert_ne!(next["run_id"], child["run_id"]);
    assert_eq!(
        assign(&state, &parent, "stable").await["run_id"],
        child["run_id"]
    );

    // A key left in an old index without a corresponding handoff cannot
    // safely identify a target. Never substitute the more recent run.
    let (revision, mut snapshot) = state.store.settings(&key).await.unwrap();
    snapshot["children"][0]["assign_key"] = json!("legacy");
    state
        .store
        .replace_settings(&key, revision, snapshot)
        .await
        .unwrap();
    request_json(
        &state,
        &format!("sessions/{parent}/subagents/assign"),
        Some(json!({"key":"legacy","recipient":{"agent_id":"local","label":"stable","task":"Count the samples"}})),
        StatusCode::CONFLICT,
    )
    .await;
    assert_eq!(state.store.handoffs(&parent).await.unwrap().len(), 2);
}

#[tokio::test]
async fn followup_limit_preserves_the_last_dispatched_run_and_root() {
    let dir = fixture().await;
    let state = open(&dir).await;
    let main = open_session_for_agent(&state, "local").await.unwrap().id;
    let child = assign(&state, &main, "first").await;
    let target = child["session_id"].as_str().unwrap();
    let path = format!("sessions/{main}/subagents/{target}/messages");
    let body = Some(json!({"message":"follow up"}));
    api(&state, &path, body.clone()).await;
    let last = api(&state, &path, body.clone()).await;
    let refusal = request_json(&state, &path, body, StatusCode::CONFLICT).await;
    assert_eq!(refusal["return_reason"], "round_trip_limit");
    let rows = state.store.handoffs(&main).await.unwrap();
    assert_eq!(rows.len(), 4);
    assert!(rows
        .iter()
        .all(|row| row.depth == 0 && row.root_id == rows[0].root_id));
    assert_eq!(state.store.list_tasks().await.unwrap().len(), 3);
    let children = api(&state, &format!("sessions/{main}/subagents"), None).await;
    assert_eq!(children["children"][0]["run_id"], last["run_id"]);
}

#[tokio::test]
async fn missing_owner_on_named_spawn_never_silently_routes() {
    let dir = fixture().await;
    let state = open(&dir).await;
    let main = open_session_for_agent(&state, "local").await.unwrap().id;
    let request = subagents::SpawnNamedSubagentRequest {
        parent_session_id: Some(main.clone()),
        label: "test".into(),
        task: "test".into(),
        ..Default::default()
    };
    let err = subagents::spawn_named_subagent(&state, request)
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        ServerError::Persist(PersistError::HandoffReturned {
            reason: cuemesh_persist::ReturnReason::MissingOwner,
            ..
        })
    ));
    assert!(state.store.list_tasks().await.unwrap().is_empty());
    assert_eq!(state.store.list_messages(&main).await.unwrap().len(), 1);
}

#[tokio::test]
async fn nested_failure_goes_to_main_and_preserves_child_event_reference() {
    let dir = fixture().await;
    let state = open(&dir).await;
    let main = open_session_for_agent(&state, "local").await.unwrap().id;
    let child = assign(&state, &main, "first").await;
    let source = child["session_id"].as_str().unwrap();
    let _busy_child = claim(&state).await;
    api(
        &state,
        &format!("sessions/{source}/subagents/assign"),
        Some(json!({
            "key":"nested","recipient":{"agent_id":"worker","label":"worker","task":"inspect"}
        })),
    )
    .await;
    let nested = claim(&state).await;
    let id = format!("handoff_{}", nested.id);
    finish(&state, nested, "failed").await;
    let item = api(&state, &format!("handoffs/{id}"), None).await;
    assert_eq!(item["returned_to"], main);
    assert_eq!(item["source_session_id"], source);
    assert_eq!(item["return_reason"], "child_failed");
    assert_eq!(item["audit"][2]["return_reason"], "child_failed");
    let notes = state.store.list_messages(&main).await.unwrap();
    assert_eq!(notes.len(), 1);
    assert!(notes[0].content.contains("delegated task failed"));
    dispatch_pending(&state).await.unwrap();
    let report = claim(&state).await;
    assert_eq!(report.session_id.as_deref(), Some(main.as_str()));
    assert!(
        report.prompt.contains("child_failed")
            && report.prompt.contains(item["result_ref"].as_str().unwrap())
    );
}

#[tokio::test]
async fn resolved_question_releases_other_queued_results_before_claim() {
    let dir = fixture().await;
    let state = open(&dir).await;
    let parent = open_session_for_agent(&state, "local").await.unwrap().id;
    assign(&state, &parent, "result").await;
    finish(&state, claim(&state).await, "completed").await;
    assign(&state, &parent, "question").await;
    let child = claim(&state).await;
    for kind in ["prompt.approval.requested", "prompt.approval.resolved"] {
        let ev = event(
            child.session_id.as_deref().unwrap(),
            kind,
            json!({"run_id":child.id,"approval_id":"q","outcome":"expired"}),
        );
        assert!(state.store.append_prompt_delta(&child, &ev).await.unwrap());
        dispatch_pending(&state).await.unwrap();
    }
    let report = claim(&state).await;
    assert_eq!(report.source, WAKE_SOURCE);
    assert!(!report.prompt.contains("needs_input"));
    assert!(report.prompt.contains("completed"));
    assert_eq!(
        reports(&state)
            .await
            .iter()
            .filter(|t| t.status == "cancelled")
            .count(),
        1
    );
}

#[tokio::test]
async fn cancelled_correction_unblocks_next_and_reports_adjusted_result() {
    let dir = fixture().await;
    let state = open(&dir).await;
    let parent = open_session_for_agent(&state, "local").await.unwrap().id;
    assign(&state, &parent, "adjust").await;
    let task = claim(&state).await;
    for key in ["first", "second"] {
        let receipt = steer::submit(&state, &task, key, key).await.unwrap();
        assert_eq!(receipt["outcome"], "queued");
    }
    finish(&state, task, "completed").await;
    let first = claim(&state).await;
    assert_eq!(first.prompt, "first");
    state.store.cancel_task(&first.id, &now()).await.unwrap();
    finish(&state, first, "cancelled").await;
    let second = claim(&state).await;
    assert_eq!(second.prompt, "second");
    let id = second.id.clone();
    conversations::execute_task(&state, second).await;
    dispatch_pending(&state).await.unwrap();
    let report = claim(&state).await;
    assert!(
        report.prompt.contains(&id) && report.prompt.contains("Worker found 42"),
        "{}",
        report.prompt
    );
    finish(&state, report, "completed").await;
    dispatch_pending(&state).await.unwrap();
    assert_eq!(reports(&state).await.len(), 1);
}
