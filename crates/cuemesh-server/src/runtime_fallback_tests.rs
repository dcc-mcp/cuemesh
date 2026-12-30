use super::*;
use axum::body::Body;
use axum::http::Request;
use cuemesh_manifest::ManifestSet;
use cuemesh_persist::SqliteStore;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tower::ServiceExt;

async fn state(dir: &std::path::Path) -> AppState {
    let db = Arc::new(SqliteStore::open(&dir.join("test.db")).unwrap());
    db.migrate().await.unwrap();
    let set = ManifestSet::load(dir).unwrap();
    AppState::new(Directory::new(set), db, "local", "127.0.0.1:0", None)
        .unwrap()
        .with_personal_directory(dir.join("personal"))
}

async fn request_json(
    state: &AppState,
    method: &str,
    path: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder()
        .method(method)
        .uri(format!("/api/v1/{path}"));
    let body = match body {
        Some(payload) => {
            builder = builder.header("content-type", "application/json");
            Body::from(payload.to_string())
        }
        None => Body::empty(),
    };
    let response = router(state.clone())
        .oneshot(builder.body(body).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .unwrap();
    let parsed = serde_json::from_slice(&bytes).unwrap_or_else(|_| json!({}));
    (status, parsed)
}

async fn post(state: &AppState, path: &str, body: Value) -> (StatusCode, Value) {
    request_json(state, "POST", path, Some(body)).await
}

async fn get(state: &AppState, path: &str) -> (StatusCode, Value) {
    request_json(state, "GET", path, None).await
}

fn fixture_dir(agents: &str) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("team.cuemesh.yaml"),
        format!(
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata: {{name: fallback-test}}
agents:
{agents}
"#
        ),
    )
    .unwrap();
    dir
}

fn acp_agent(id: &str) -> String {
    format!(
        r#"  - id: {id}
    type: generic
    entrypoints:
      acp:
        command: ["placeholder-missing-binary-{id}"]
        protocol: cli
        delegation_parent: true
        delegation_target: true
"#
    )
}

fn model_api_agent(id: &str, base_url: &str) -> String {
    format!(
        r#"  - id: {id}
    type: model-api
    provider: openai
    model: test-model
    entrypoints:
      model:
        base_url: "{base_url}"
        protocol: chat
        stream: false
        allow_private_base_url: true
"#
    )
}

fn mcp_only_agent(id: &str) -> String {
    format!(
        r#"  - id: {id}
    type: dcc-mcp
    entrypoints:
      mcp:
        endpoint: "http://127.0.0.1:9/mcp"
"#
    )
}

async fn claimed(state: &AppState) -> TaskRecord {
    state
        .store
        .claim_next_task(&now(), &timestamp_after_seconds(120), "fixture")
        .await
        .unwrap()
        .unwrap()
}

/// Spawn a minimal one-or-many-shot local loopback HTTP server returning a
/// scripted status and body (or closing mid-stream after headers), counting hits.
async fn spawn_http_stub(
    status_line: &'static str,
    body: Option<&'static str>,
) -> (String, Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let hits = Arc::new(AtomicUsize::new(0));
    let hits_bg = Arc::clone(&hits);
    let handle = tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            hits_bg.fetch_add(1, Ordering::SeqCst);
            let mut buf = vec![0u8; 8192];
            let _ = socket.read(&mut buf).await;
            match body {
                Some(payload) => {
                    let reply = format!(
                        "HTTP/1.1 {status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}",
                        payload.len()
                    );
                    let _ = socket.write_all(reply.as_bytes()).await;
                }
                None => {
                    // Accepted HTTP 200 chunked SSE stream, then dropped mid-chunk
                    // so outcome is genuinely unconfirmed after `prompt.started`.
                    let partial = format!(
                        "HTTP/1.1 {status_line}\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n40\r\ndata:"
                    );
                    let _ = socket.write_all(partial.as_bytes()).await;
                }
            }
            let _ = socket.shutdown().await;
        }
    });
    (format!("http://{addr}/v1"), hits, handle)
}

#[tokio::test]
async fn fallback_policy_is_validated_and_stored_across_runs_schedules_and_delegations() {
    let dir = fixture_dir(&format!(
        "{}{}{}{}",
        acp_agent("primary"),
        acp_agent("backup-a"),
        acp_agent("backup-b"),
        mcp_only_agent("maya-mcp")
    ));
    let state = state(dir.path()).await;
    let session = open_session_for_agent(&state, "primary").await.unwrap();

    // Unknown, duplicate, and non-promptable MCP-only agents are rejected.
    for invalid in [
        json!(["unknown-runtime"]),
        json!(["backup-a", "backup-a"]),
        json!(["maya-mcp"]),
    ] {
        let (status, _) = post(
            &state,
            &format!("sessions/{}/runs", session.id),
            json!({
                "content": "scheduled work",
                "runtime_fallback": invalid
            }),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }

    // Both object and array forms normalize out self-references and preserve order.
    let (status, run) = post(
        &state,
        &format!("sessions/{}/runs", session.id),
        json!({
            "content": "scheduled work",
            "runtime_fallback": {"runtimes": ["primary", "backup-a", "backup-b"]}
        }),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{run}");
    assert_eq!(
        run["runtime_fallback"]["runtimes"],
        json!(["backup-a", "backup-b"])
    );

    // Agent prompt schedule validates, persists, preserves on update, and propagates to runs.
    let (status, saved_sched) = post(
        &state,
        "personal/primary/schedules",
        json!({
            "name": "nightly",
            "schedule_expr": "0 3 * * *",
            "prompt": "run nightly check",
            "runtime_fallback": ["backup-a", "backup-b"]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{saved_sched}");
    assert_eq!(
        saved_sched["schedules"][0]["runtime_fallback"],
        json!(["backup-a", "backup-b"])
    );
    let sched_id = saved_sched["schedules"][0]["id"]
        .as_str()
        .unwrap()
        .to_owned();

    // Update without `runtime_fallback` preserves existing fallback list.
    let (status, preserved) = post(
        &state,
        "personal/primary/schedules",
        json!({
            "id": sched_id,
            "name": "nightly",
            "schedule_expr": "15 3 * * *",
            "prompt": "run nightly check"
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        preserved["schedules"][0]["runtime_fallback"],
        json!(["backup-a", "backup-b"])
    );

    let (status, triggered) = post(
        &state,
        &format!("personal/primary/schedules/{sched_id}/run"),
        json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{triggered}");
    let sched_run_id = triggered["run_id"].as_str().unwrap();
    let (_, sched_run) = get(&state, &format!("runs/{sched_run_id}")).await;
    assert_eq!(
        sched_run["runtime_fallback"]["runtimes"],
        json!(["backup-a", "backup-b"])
    );

    // Managed subagent delegation accepts an explicit fallback list and normalizes
    // self-references against the delegated target runtime.
    let (status, delegated) = post(
        &state,
        &format!("sessions/{}/subagents/assign", session.id),
        json!({
            "key": "sub-1",
            "recipient": {
                "agent_id": "backup-a",
                "label": "WorkerA",
                "task": "audit scene",
                "runtime_fallback": ["backup-a", "backup-b"]
            }
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{delegated}");
    let child_run_id = delegated["children"][0]["run_id"].as_str().unwrap();
    let (_, child_run) = get(&state, &format!("runs/{child_run_id}")).await;
    assert_eq!(
        child_run["runtime_fallback"]["runtimes"],
        json!(["backup-b"])
    );

    // Super-Agent delegation also propagates declared fallback order to admitted runs.
    let (status, super_run) = post(
        &state,
        "super/runs",
        json!({
            "goal": "summarize status",
            "mode": "fast",
            "agent_id": "primary",
            "wait": false,
            "runtime_fallback": ["backup-a", "backup-b"]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{super_run}");
    let root_run_id = super_run["super_run"]["root_run_id"]
        .as_str()
        .or_else(|| super_run["root_run_id"].as_str())
        .unwrap();
    let (_, admitted_super) = get(&state, &format!("runs/{root_run_id}")).await;
    assert_eq!(
        admitted_super["runtime_fallback"]["runtimes"],
        json!(["backup-a", "backup-b"])
    );
}

#[tokio::test]
async fn multi_hop_fallback_classifies_offline_login_quota_and_completes_preserving_original_runtime(
) {
    let (login_url, login_hits, login_srv) = spawn_http_stub(
        "401 Unauthorized",
        Some(r#"{"error":{"message":"invalid api key","type":"authentication_error"}}"#),
    )
    .await;
    let (quota_url, quota_hits, quota_srv) = spawn_http_stub(
        "429 Too Many Requests",
        Some(r#"{"error":{"message":"quota exhausted","code":"insufficient_quota"}}"#),
    )
    .await;
    let (turn_fail_url, turn_fail_hits, turn_fail_srv) = spawn_http_stub(
        "404 Not Found",
        Some(r#"{"error":{"message":"model missing"}}"#),
    )
    .await;
    let (healthy_url, healthy_hits, healthy_srv) = spawn_http_stub(
        "200 OK",
        Some(
            r#"{"id":"chatcmpl-1","model":"test-model","choices":[{"index":0,"message":{"role":"assistant","content":"Completed on healthy backup"},"finish_reason":"stop"}],"usage":{"prompt_tokens":8,"completion_tokens":4,"total_tokens":12}}"#,
        ),
    )
    .await;

    let dir = fixture_dir(&format!(
        "{}{}{}{}{}",
        acp_agent("offline-primary"),
        model_api_agent("login-backup", &login_url),
        model_api_agent("quota-backup", &quota_url),
        model_api_agent("turnfail-backup", &turn_fail_url),
        model_api_agent("healthy-backup", &healthy_url),
    ));
    let state = state(dir.path()).await;
    let session = open_session_for_agent(&state, "offline-primary")
        .await
        .unwrap();

    let (status, created) = post(
        &state,
        &format!("sessions/{}/runs", session.id),
        json!({
            "content": "scheduled report",
            "runtime_fallback": [
                "login-backup",
                "quota-backup",
                "turnfail-backup",
                "healthy-backup"
            ]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let run_id = created["id"].as_str().unwrap().to_owned();

    // Hop 1: offline-primary fails before dispatch -> classified as "offline".
    let attempt1 = claimed(&state).await;
    assert_eq!(attempt1.agent_id, "offline-primary");
    conversations::execute_task(&state, attempt1).await;
    let after1 = state.store.get_task(&run_id).await.unwrap().unwrap();
    assert_eq!(after1.status, "queued");
    assert_eq!(after1.agent_id, "login-backup");
    assert_eq!(
        after1.context.as_ref().unwrap()["original_runtime"],
        "offline-primary"
    );
    assert_eq!(
        after1.context.as_ref().unwrap()["fallback_runtime"],
        "login-backup"
    );
    assert_eq!(
        after1.context.as_ref().unwrap()["runtime_fallback_reason"],
        "offline"
    );

    // Hop 2: login-backup returns HTTP 401 -> classified as "login_required".
    let attempt2 = claimed(&state).await;
    assert_eq!(attempt2.agent_id, "login-backup");
    conversations::execute_task(&state, attempt2).await;
    let after2 = state.store.get_task(&run_id).await.unwrap().unwrap();
    assert_eq!(after2.status, "queued");
    assert_eq!(after2.agent_id, "quota-backup");
    assert_eq!(
        after2.context.as_ref().unwrap()["original_runtime"],
        "offline-primary"
    );
    assert_eq!(
        after2.context.as_ref().unwrap()["fallback_runtime"],
        "quota-backup"
    );
    assert_eq!(
        after2.context.as_ref().unwrap()["runtime_fallback_reason"],
        "login_required"
    );

    // Hop 3: quota-backup returns HTTP 429 -> classified as "quota_exhausted".
    let attempt3 = claimed(&state).await;
    assert_eq!(attempt3.agent_id, "quota-backup");
    conversations::execute_task(&state, attempt3).await;
    let after3 = state.store.get_task(&run_id).await.unwrap().unwrap();
    assert_eq!(after3.status, "queued");
    assert_eq!(after3.agent_id, "turnfail-backup");
    assert_eq!(
        after3.context.as_ref().unwrap()["original_runtime"],
        "offline-primary"
    );
    assert_eq!(
        after3.context.as_ref().unwrap()["fallback_runtime"],
        "turnfail-backup"
    );
    assert_eq!(
        after3.context.as_ref().unwrap()["runtime_fallback_reason"],
        "quota_exhausted"
    );

    // Hop 4: turnfail-backup returns HTTP 404 before dispatch -> classified as "turn_failed".
    let attempt4 = claimed(&state).await;
    assert_eq!(attempt4.agent_id, "turnfail-backup");
    conversations::execute_task(&state, attempt4).await;
    let after4 = state.store.get_task(&run_id).await.unwrap().unwrap();
    assert_eq!(after4.status, "queued");
    assert_eq!(after4.agent_id, "healthy-backup");
    assert_eq!(
        after4.context.as_ref().unwrap()["original_runtime"],
        "offline-primary"
    );
    assert_eq!(
        after4.context.as_ref().unwrap()["fallback_runtime"],
        "healthy-backup"
    );
    assert_eq!(
        after4.context.as_ref().unwrap()["runtime_fallback_reason"],
        "turn_failed"
    );

    // Hop 5: healthy-backup succeeds and preserves original_runtime + fallback_runtime + reason.
    let attempt5 = claimed(&state).await;
    assert_eq!(attempt5.agent_id, "healthy-backup");
    conversations::execute_task(&state, attempt5).await;

    let (status, final_run) = get(&state, &format!("runs/{run_id}")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(final_run["status"], "completed");
    assert_eq!(final_run["agent_id"], "healthy-backup");
    let attempts = final_run["deployment_attempts"].as_array().unwrap();
    assert_eq!(attempts.len(), 5);
    for (i, id) in [
        "offline-primary",
        "login-backup",
        "quota-backup",
        "turnfail-backup",
        "healthy-backup",
    ]
    .iter()
    .enumerate()
    {
        assert_eq!(attempts[i]["runtime"], *id);
        assert_eq!(
            attempts[i]["deployment_contract"]["accessible_resources"]["runtimes"],
            json!({(*id): "allow"})
        );
    }
    assert_eq!(
        attempts[0]["deployment_contract"],
        created["deployment_contract"]
    );
    assert_eq!(
        attempts[4]["deployment_contract"],
        final_run["deployment_contract"]
    );
    assert_eq!(final_run["original_runtime"], "offline-primary");
    assert_eq!(final_run["fallback_runtime"], "healthy-backup");
    assert_eq!(final_run["runtime_fallback_reason"], "turn_failed");
    assert_eq!(login_hits.load(Ordering::SeqCst), 1);
    assert!(quota_hits.load(Ordering::SeqCst) >= 1);
    assert_eq!(turn_fail_hits.load(Ordering::SeqCst), 1);
    assert_eq!(healthy_hits.load(Ordering::SeqCst), 1);

    login_srv.abort();
    quota_srv.abort();
    turn_fail_srv.abort();
    healthy_srv.abort();
}

#[tokio::test]
async fn uncertain_mid_stream_drop_is_parked_for_reconciliation_and_never_replayed() {
    let (dropping_url, dropping_hits, dropping_srv) = spawn_http_stub("200 OK", None).await;
    let (backup_url, backup_hits, backup_srv) = spawn_http_stub(
        "200 OK",
        Some(
            r#"{"id":"chatcmpl-2","model":"test-model","choices":[{"index":0,"message":{"role":"assistant","content":"Should never run"},"finish_reason":"stop"}]}"#,
        ),
    )
    .await;

    let mut primary_yaml = model_api_agent("primary", &dropping_url);
    primary_yaml = primary_yaml.replace("stream: false", "stream: true");
    let dir = fixture_dir(&format!(
        "{}{}",
        primary_yaml,
        model_api_agent("backup", &backup_url)
    ));
    let state = state(dir.path()).await;
    let session = open_session_for_agent(&state, "primary").await.unwrap();

    let (status, created) = post(
        &state,
        &format!("sessions/{}/runs", session.id),
        json!({
            "content": "mutate external system",
            "runtime_fallback": ["backup"]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let run_id = created["id"].as_str().unwrap().to_owned();

    let task = claimed(&state).await;
    conversations::execute_task(&state, task).await;

    let (_, parked) = get(&state, &format!("runs/{run_id}")).await;
    assert_eq!(parked["status"], "failed");
    assert_eq!(parked["agent_id"], "primary");
    assert_eq!(parked["needs_reconciliation"], true);
    assert_eq!(parked["original_runtime"], "primary");
    assert_eq!(parked["runtime_fallback_reason"], "turn_failed");
    assert_eq!(
        parked["runtime_fallback_status"],
        "parked_for_reconciliation"
    );
    assert_eq!(dropping_hits.load(Ordering::SeqCst), 1);
    assert_eq!(
        backup_hits.load(Ordering::SeqCst),
        0,
        "backup runtime must never be invoked when primary outcome is unknown"
    );
    assert!(state
        .store
        .claim_next_task(&now(), &timestamp_after_seconds(120), "fixture")
        .await
        .unwrap()
        .is_none());

    // Session is fenced until operator acknowledges reconciliation, and can be
    // reconciled through the standard reconciliation endpoint.
    let (fenced_status, _) = post(
        &state,
        &format!("sessions/{}/runs", session.id),
        json!({"content": "follow-up before reconciliation"}),
    )
    .await;
    assert_eq!(fenced_status, StatusCode::CONFLICT);

    let (rec_status, _) = post(
        &state,
        &format!("sessions/{}/reconcile", session.id),
        json!({"note": "Verified external state was untouched before continuing."}),
    )
    .await;
    assert_eq!(rec_status, StatusCode::OK);
    let (resumed_status, _) = post(
        &state,
        &format!("sessions/{}/runs", session.id),
        json!({"content": "follow-up after reconciliation"}),
    )
    .await;
    assert_eq!(resumed_status, StatusCode::CONFLICT);

    // Task-backed runs cannot be covered by a blanket session acknowledgement.
    // Only a private desktop can review exactly the displayed run here.
    let route = format!("sessions/{}/reconcile", session.id);
    let review = json!({"run_id":run_id, "note":"Checked the interrupted operation."});
    let mut desktop = state.clone();
    desktop.token = None;
    desktop.mode = "local".into();
    desktop.bind = "127.0.0.1:7474".into();
    desktop.owner_pid = None;
    assert_eq!(
        post(&desktop, &route, review.clone()).await.0,
        StatusCode::FORBIDDEN
    );
    desktop.owner_pid = Some(std::process::id());
    desktop.bind = "0.0.0.0:7474".into();
    assert_eq!(
        post(&desktop, &route, review.clone()).await.0,
        StatusCode::FORBIDDEN
    );
    desktop.bind = "127.0.0.1:7474".into();
    assert_eq!(
        post(&desktop, &route, json!({"run_id":"other"})).await.0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        state.store.session_resume(&session.id).await.unwrap()["needs_reconciliation"],
        true
    );
    let (status, receipt) = post(&desktop, &route, review).await;
    assert_eq!(status, StatusCode::OK, "{receipt}");
    assert_eq!(receipt["run_id"], run_id);
    assert_eq!(receipt["acknowledged_runs"], 1);
    assert_eq!(
        state.store.session_resume(&session.id).await.unwrap()["needs_reconciliation"],
        false
    );
    let (status, _) = post(
        &state,
        &format!("sessions/{}/runs", session.id),
        json!({"content":"new message after explicit review"}),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(dropping_hits.load(Ordering::SeqCst), 1);
    assert_eq!(backup_hits.load(Ordering::SeqCst), 0);

    dropping_srv.abort();
    backup_srv.abort();
}

#[tokio::test]
async fn provider_failure_after_tool_activity_parks_instead_of_replaying_on_backup() {
    let dir = fixture_dir(&format!("{}{}", acp_agent("primary"), acp_agent("backup")));
    let state = state(dir.path()).await;
    let session = open_session_for_agent(&state, "primary").await.unwrap();
    let (status, created) = post(
        &state,
        &format!("sessions/{}/runs", session.id),
        json!({
            "content": "apply external scene edit",
            "runtime_fallback": ["backup"]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let run_id = created["id"].as_str().unwrap().to_owned();

    let mut task = claimed(&state).await;
    let mut user = conversations::message_record(&session.id, "user", &task.prompt);
    user.id = format!("msg_{}_user", task.id);
    assert!(state
        .store
        .start_prompt_attempt(&task, &user)
        .await
        .unwrap());
    // Simulate a tool call that ran before the provider failed the turn.
    assert!(state
        .store
        .append_prompt_delta(
            &task,
            &event(
                &session.id,
                "prompt.tool.started",
                json!({"run_id": task.id, "attempt": task.attempts, "tool_id": "t1", "name": "edit_scene"}),
            ),
        )
        .await
        .unwrap());
    assert!(state
        .store
        .append_prompt_delta(
            &task,
            &event(
                &session.id,
                "prompt.provider_failed",
                json!({
                    "run_id": task.id,
                    "attempt": task.attempts,
                    "provider": "codex-app-server",
                    "status": "failed",
                    "error": "Usage limit reached mid-turn",
                    "codex_error_info": "UsageLimitExceeded"
                }),
            ),
        )
        .await
        .unwrap());

    let decision = conversations::fallback_decision(
        &state,
        &task,
        &ServerError::ProviderTurnFailed("Usage limit reached mid-turn".into()),
    )
    .await
    .unwrap();
    assert_eq!(
        decision,
        Some(runtime_fallback::Decision::Park(
            runtime_fallback::UnavailabilityReason::QuotaExhausted
        ))
    );

    task.updated_at = now();
    conversations::park_for_reconciliation(
        &state,
        &mut task,
        runtime_fallback::UnavailabilityReason::QuotaExhausted,
    )
    .await;

    let (_, parked) = get(&state, &format!("runs/{run_id}")).await;
    assert_eq!(parked["status"], "failed");
    assert_eq!(parked["agent_id"], "primary");
    assert_eq!(parked["needs_reconciliation"], true);
    assert_eq!(parked["runtime_fallback_reason"], "quota_exhausted");
    assert_eq!(
        parked["runtime_fallback_status"],
        "parked_for_reconciliation"
    );
    assert!(state
        .store
        .claim_next_task(&now(), &timestamp_after_seconds(120), "fixture")
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn cancelled_run_never_triggers_runtime_fallback() {
    let dir = fixture_dir(&format!("{}{}", acp_agent("primary"), acp_agent("backup")));
    let state = state(dir.path()).await;
    let session = open_session_for_agent(&state, "primary").await.unwrap();
    let (status, created) = post(
        &state,
        &format!("sessions/{}/runs", session.id),
        json!({
            "content": "cancellable work",
            "runtime_fallback": ["backup"]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let run_id = created["id"].as_str().unwrap().to_owned();

    let task = claimed(&state).await;
    let (cancel_status, _) = post(&state, &format!("runs/{run_id}/cancel"), json!({})).await;
    assert_eq!(cancel_status, StatusCode::OK);

    conversations::execute_task(&state, task).await;
    let (_, settled) = get(&state, &format!("runs/{run_id}")).await;
    assert_eq!(settled["status"], "cancelled");
    assert_eq!(settled["agent_id"], "primary");
    assert!(settled.get("fallback_runtime").is_none());
}

#[tokio::test]
async fn rate_limit_hold_bypasses_with_healthy_fallback_and_ignores_stale_snapshot() {
    let dir = fixture_dir(&format!(
        "{}{}{}",
        acp_agent("primary"),
        acp_agent("stale_backup"),
        acp_agent("exhausted_backup")
    ));
    let now_ms = chrono::Utc::now().timestamp_millis();
    let future_reset = now_ms + 300_000;
    let stale_ts = now_ms - 3_600_000;
    std::fs::write(
        dir.path().join("rate-limits.json"),
        json!({
            "agents": {
                "primary": {
                    "limits": [{ "label": "primary", "usedPercent": 100.0, "resetsAt": future_reset }],
                    "updatedAt": now_ms
                },
                "stale_backup": {
                    "limits": [{ "label": "primary", "usedPercent": 100.0, "resetsAt": null }],
                    "updatedAt": stale_ts
                },
                "exhausted_backup": {
                    "limits": [{ "label": "primary", "usedPercent": 100.0, "resetsAt": future_reset }],
                    "updatedAt": now_ms
                }
            }
        })
        .to_string(),
    )
    .unwrap();
    let db = Arc::new(SqliteStore::open(&dir.path().join("test.db")).unwrap());
    db.migrate().await.unwrap();
    let set = ManifestSet::load(dir.path()).unwrap();
    let state = AppState::new(Directory::new(set), db, "local", "127.0.0.1:0", None)
        .unwrap()
        .with_manifest_directory(dir.path().to_path_buf())
        .with_personal_directory(dir.path().join("personal"));
    assert!(context_budget::is_agent_quota_exhausted(&state, "primary"));
    assert!(
        !context_budget::is_agent_quota_exhausted(&state, "stale_backup"),
        "stale exhausted snapshot without resets_at must not permanently disqualify fallback"
    );
    assert!(context_budget::is_agent_quota_exhausted(
        &state,
        "exhausted_backup"
    ));

    let session = open_session_for_agent(&state, "primary").await.unwrap();
    let (_, with_healthy_fallback) = post(
        &state,
        &format!("sessions/{}/runs", session.id),
        json!({ "content": "can fallback", "runtime_fallback": ["stale_backup"] }),
    )
    .await;
    let healthy_id = with_healthy_fallback["id"].as_str().unwrap().to_owned();

    let (_, no_fallback) = post(
        &state,
        &format!("sessions/{}/runs", session.id),
        json!({ "content": "must hold" }),
    )
    .await;
    let plain_id = no_fallback["id"].as_str().unwrap().to_owned();

    let (_, all_exhausted) = post(
        &state,
        &format!("sessions/{}/runs", session.id),
        json!({ "content": "all exhausted", "runtime_fallback": ["exhausted_backup"] }),
    )
    .await;
    let exhausted_id = all_exhausted["id"].as_str().unwrap().to_owned();

    rate_limit_hold::hold_due(&state, &now()).await;

    let healthy_task = state.store.get_task(&healthy_id).await.unwrap().unwrap();
    assert!(
        healthy_task
            .context
            .as_ref()
            .and_then(|c| c.get(rate_limit_hold::CONTEXT_KEY))
            .is_none(),
        "run with usable fallback must bypass rate-limit hold"
    );
    let plain_task = state.store.get_task(&plain_id).await.unwrap().unwrap();
    assert!(
        plain_task
            .context
            .as_ref()
            .and_then(|c| c.get(rate_limit_hold::CONTEXT_KEY))
            .is_some(),
        "run without fallback must still be held"
    );
    let exhausted_task = state.store.get_task(&exhausted_id).await.unwrap().unwrap();
    assert!(
        exhausted_task
            .context
            .as_ref()
            .and_then(|c| c.get(rate_limit_hold::CONTEXT_KEY))
            .is_some(),
        "run whose fallbacks are all freshly exhausted must still be held"
    );
}

#[tokio::test]
async fn runtime_session_disconnects_previous_agent_and_resets_prompted_on_switch() {
    let dir = tempfile::tempdir().unwrap();
    let script = dir.path().join("fake-acp.js");
    std::fs::write(
        &script,
        r#"
const readline = require('readline');
const agent = process.argv[2] || 'unknown';
const rl = readline.createInterface({ input: process.stdin });
rl.on('line', (line) => {
  if (!line.trim()) return;
  const msg = JSON.parse(line);
  if (msg.method === 'initialize') {
    process.stdout.write(JSON.stringify({ jsonrpc: '2.0', id: msg.id, result: { protocolVersion: 1, agentCapabilities: {} } }) + '\n');
  } else if (msg.method === 'session/new') {
    process.stdout.write(JSON.stringify({ jsonrpc: '2.0', id: msg.id, result: { sessionId: `sess-${agent}` } }) + '\n');
  }
});
"#,
    )
    .unwrap();
    let script_json = serde_json::to_string(&script.to_string_lossy().to_string()).unwrap();
    std::fs::write(
        dir.path().join("team.cuemesh.yaml"),
        format!(
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata: {{name: session-switch-test}}
agents:
  - id: primary
    type: generic
    entrypoints:
      acp:
        command: ["node", {script_json}, "primary"]
        protocol: cli
  - id: backup
    type: generic
    entrypoints:
      acp:
        command: ["node", {script_json}, "backup"]
        protocol: cli
"#
        ),
    )
    .unwrap();

    let state = state(dir.path()).await;
    let directory = custom_agents::directory(&state).await.unwrap();
    let primary = directory.agent("primary").unwrap();
    let backup = directory.agent("backup").unwrap();
    let primary_entry = primary.entrypoints.get("acp").unwrap();
    let backup_entry = backup.entrypoints.get("acp").unwrap();

    let handle = state.runtime_sessions.get("ses_switch").await;
    let mut rt = handle.session.lock().await;

    let up1 = rt
        .connect(&state, primary, "ses_switch", primary_entry)
        .await
        .unwrap();
    assert_eq!(up1, "sess-primary");
    rt.prompt_succeeded();
    assert!(!rt.first_prompt());
    assert_eq!(state.acp_sessions.lock().await.len(), 1);

    // Switch to backup: must close primary's session and reset prompted so history replays.
    let up2 = rt
        .connect(&state, backup, "ses_switch", backup_entry)
        .await
        .unwrap();
    assert_eq!(up2, "sess-backup");
    assert!(rt.first_prompt());
    {
        let map = state.acp_sessions.lock().await;
        assert_eq!(map.len(), 1);
        assert!(map.contains_key(&acp_session_key(
            "backup",
            "sess-backup",
            Some("ses_switch")
        )));
    }
    rt.prompt_succeeded();
    assert!(!rt.first_prompt());

    // Switch back to primary: must close backup's session (no leak) and reset prompted.
    let up3 = rt
        .connect(&state, primary, "ses_switch", primary_entry)
        .await
        .unwrap();
    assert_eq!(up3, "sess-primary");
    assert!(rt.first_prompt());
    {
        let map = state.acp_sessions.lock().await;
        assert_eq!(map.len(), 1);
        assert!(map.contains_key(&acp_session_key(
            "primary",
            "sess-primary",
            Some("ses_switch")
        )));
    }

    rt.disconnect(&state, "backup", "ses_switch").await;
    assert!(state.acp_sessions.lock().await.is_empty());
}

#[tokio::test]
async fn dispatched_invalid_request_and_dcc_mcp_tool_park_for_reconciliation() {
    assert_eq!(
        runtime_fallback::classify_failure(
            &ServerError::InvalidRequest("ACP process closed stdout before responding".into()),
            true,
            false,
            None,
            false,
            None,
        ),
        Some(runtime_fallback::UnavailabilityReason::TurnFailed)
    );
    assert_eq!(
        runtime_fallback::classify_failure(
            &ServerError::InvalidRequest("ACP endpoint returned 429: rate limited".into()),
            false,
            false,
            None,
            false,
            None,
        ),
        Some(runtime_fallback::UnavailabilityReason::QuotaExhausted)
    );
    assert_eq!(
        runtime_fallback::classify_failure(
            &ServerError::InvalidRequest("ACP endpoint returned 401: unauthorized".into()),
            false,
            false,
            None,
            false,
            None,
        ),
        Some(runtime_fallback::UnavailabilityReason::LoginRequired)
    );

    let dir = fixture_dir(&format!("{}{}", acp_agent("primary"), acp_agent("backup")));
    let state = state(dir.path()).await;
    let session = open_session_for_agent(&state, "primary").await.unwrap();
    let (_, created) = post(
        &state,
        &format!("sessions/{}/runs", session.id),
        json!({ "content": "stdout drop", "runtime_fallback": ["backup"] }),
    )
    .await;
    let run_id = created["id"].as_str().unwrap().to_owned();
    let mut task = claimed(&state).await;
    let mut user = conversations::message_record(&session.id, "user", &task.prompt);
    user.id = format!("msg_{}_user", task.id);
    assert!(state
        .store
        .start_prompt_attempt(&task, &user)
        .await
        .unwrap());

    let decision = conversations::fallback_decision(
        &state,
        &task,
        &ServerError::InvalidRequest("ACP process closed stdout before responding".into()),
    )
    .await
    .unwrap();
    assert_eq!(
        decision,
        Some(runtime_fallback::Decision::Park(
            runtime_fallback::UnavailabilityReason::TurnFailed
        ))
    );
    task.updated_at = now();
    conversations::park_for_reconciliation(
        &state,
        &mut task,
        runtime_fallback::UnavailabilityReason::TurnFailed,
    )
    .await;
    let (_, parked) = get(&state, &format!("runs/{run_id}")).await;
    assert_eq!(parked["needs_reconciliation"], true);
    assert_eq!(
        parked["runtime_fallback_status"],
        "parked_for_reconciliation"
    );
    assert_eq!(parked["runtime_fallback_reason"], "turn_failed");

    // dcc.mcp.tool side effect must also prevent clean replay onto backup.
    let session2 = open_session_for_agent(&state, "primary").await.unwrap();
    let (_, created2) = post(
        &state,
        &format!("sessions/{}/runs", session2.id),
        json!({ "content": "dcc call", "runtime_fallback": ["backup"] }),
    )
    .await;
    let run2_id = created2["id"].as_str().unwrap().to_owned();
    let task2 = claimed(&state).await;
    let mut user2 = conversations::message_record(&session2.id, "user", &task2.prompt);
    user2.id = format!("msg_{}_user", task2.id);
    assert!(state
        .store
        .start_prompt_attempt(&task2, &user2)
        .await
        .unwrap());
    assert!(state
        .store
        .append_prompt_delta(
            &task2,
            &event(
                &session2.id,
                "dcc.mcp.tool",
                json!({"run_id": run2_id, "tool": "create_box", "success": true}),
            ),
        )
        .await
        .unwrap());
    assert!(state
        .store
        .append_prompt_delta(
            &task2,
            &event(
                &session2.id,
                "prompt.provider_failed",
                json!({"run_id": run2_id, "attempt": task2.attempts, "error": "boom"}),
            ),
        )
        .await
        .unwrap());
    assert_eq!(
        conversations::fallback_decision(
            &state,
            &task2,
            &ServerError::ProviderTurnFailed("boom".into()),
        )
        .await
        .unwrap(),
        Some(runtime_fallback::Decision::Park(
            runtime_fallback::UnavailabilityReason::TurnFailed
        ))
    );
}

#[tokio::test]
async fn requeue_rejection_never_pollutes_fallback_runtime_or_parks_cancelled_task() {
    let dir = fixture_dir(&format!("{}{}", acp_agent("primary"), acp_agent("backup")));
    let state = state(dir.path()).await;

    // 1. Concurrent cancel: dispatch_fallback settles as cancelled with clean context.
    let s1 = open_session_for_agent(&state, "primary").await.unwrap();
    let (_, c1) = post(
        &state,
        &format!("sessions/{}/runs", s1.id),
        json!({ "content": "cancel race", "runtime_fallback": ["backup"] }),
    )
    .await;
    let r1 = c1["id"].as_str().unwrap().to_owned();
    let mut t1 = claimed(&state).await;
    let (cs, _) = post(&state, &format!("runs/{r1}/cancel"), json!({})).await;
    assert_eq!(cs, StatusCode::OK);
    t1.updated_at = now();
    conversations::dispatch_fallback(
        &state,
        &mut t1,
        "backup",
        runtime_fallback::UnavailabilityReason::Offline,
    )
    .await;
    let (_, s1_run) = get(&state, &format!("runs/{r1}")).await;
    assert_eq!(s1_run["status"], "cancelled");
    assert!(s1_run.get("fallback_runtime").is_none());
    assert!(s1_run.get("runtime_fallback_status").is_none());

    // 2. Side-effect rejection from store: parks with original context (no fallback_runtime).
    let s2 = open_session_for_agent(&state, "primary").await.unwrap();
    let (_, c2) = post(
        &state,
        &format!("sessions/{}/runs", s2.id),
        json!({ "content": "side effect race", "runtime_fallback": ["backup"] }),
    )
    .await;
    let r2 = c2["id"].as_str().unwrap().to_owned();
    let mut t2 = claimed(&state).await;
    let mut u2 = conversations::message_record(&s2.id, "user", &t2.prompt);
    u2.id = format!("msg_{}_user", t2.id);
    assert!(state.store.start_prompt_attempt(&t2, &u2).await.unwrap());
    assert!(state
        .store
        .append_prompt_delta(
            &t2,
            &event(
                &s2.id,
                "dcc.mcp.tool",
                json!({"run_id": r2, "tool": "save_scene", "success": true}),
            ),
        )
        .await
        .unwrap());
    t2.updated_at = now();
    conversations::dispatch_fallback(
        &state,
        &mut t2,
        "backup",
        runtime_fallback::UnavailabilityReason::TurnFailed,
    )
    .await;
    let (_, s2_run) = get(&state, &format!("runs/{r2}")).await;
    assert_eq!(s2_run["status"], "failed");
    assert_eq!(s2_run["needs_reconciliation"], true);
    assert_eq!(
        s2_run["runtime_fallback_status"],
        "parked_for_reconciliation"
    );
    assert!(
        s2_run.get("fallback_runtime").is_none(),
        "rejected requeue must never claim a switch to fallback_runtime"
    );
}

#[tokio::test]
async fn disabled_fallback_does_not_block_healthy_primary_schedule() {
    let dir = fixture_dir(&format!(
        "{}{}{}",
        acp_agent("primary"),
        acp_agent("backup"),
        r#"  - id: disabled_backup
    enabled: false
    type: generic
    entrypoints:
      acp:
        command: ["placeholder-missing-binary-disabled"]
        protocol: cli
"#
    ));
    let state = state(dir.path()).await;
    let directory = custom_agents::directory(&state).await.unwrap();
    let filtered = runtime_fallback::filter_promptable(
        directory.team(),
        "primary",
        &[
            "primary".into(),
            "disabled_backup".into(),
            "deleted_backup".into(),
            "backup".into(),
        ],
    )
    .unwrap();
    assert_eq!(filtered.runtimes, vec!["backup"]);

    // Save a schedule with a healthy backup, then persist a disabled backup ID
    // (simulating disabling a runtime after schedule creation) and trigger now.
    let (save_status, saved) = post(
        &state,
        "personal/primary/schedules",
        json!({
            "id": "sched_disabled_fb",
            "name": "daily",
            "schedule_expr": "0 9 * * *",
            "prompt": "check",
            "runtime_fallback": ["backup"]
        }),
    )
    .await;
    assert_eq!(save_status, StatusCode::OK);
    assert_eq!(saved["schedules"][0]["runtime_fallback"], json!(["backup"]));

    let root = personal::workspace_root(&state, "primary");
    let mut schedules = personal::workspace::load_schedules(&root);
    schedules[0].runtime_fallback = Some(vec!["disabled_backup".into(), "backup".into()]);
    personal::workspace::save_schedules(&root, &schedules).unwrap();

    let (run_status, triggered) = post(
        &state,
        "personal/primary/schedules/sched_disabled_fb/run",
        json!({}),
    )
    .await;
    assert_eq!(run_status, StatusCode::OK);
    let run_id = triggered["run_id"].as_str().unwrap();
    let (_, run) = get(&state, &format!("runs/{run_id}")).await;
    assert_eq!(run["runtime_fallback"], json!({"runtimes": ["backup"]}));
}

#[tokio::test]
async fn undispatched_worktree_or_corrupt_registry_or_side_effect_parks() {
    let dir = fixture_dir(&format!("{}{}", acp_agent("primary"), acp_agent("backup")));
    let state = state(dir.path()).await;
    let session = open_session_for_agent(&state, "primary").await.unwrap();

    // Case 1: undispatched task owning a worktree must park instead of falling back.
    let (_, c1) = post(
        &state,
        &format!("sessions/{}/runs", session.id),
        json!({ "content": "wt before dispatch", "runtime_fallback": ["backup"] }),
    )
    .await;
    let r1 = c1["id"].as_str().unwrap().to_owned();
    let t1 = claimed(&state).await;
    state
        .store
        .replace_settings(
            "task_worktrees",
            0,
            json!({ "wt-1": { "task_id": r1, "checkout": "c", "worktree": "w", "delivery": "commit" } }),
        )
        .await
        .unwrap();
    assert_eq!(
        conversations::fallback_decision(
            &state,
            &t1,
            &ServerError::InvalidRequest("ACP command failed to start: missing".into()),
        )
        .await
        .unwrap(),
        Some(runtime_fallback::Decision::Park(
            runtime_fallback::UnavailabilityReason::Offline
        ))
    );

    // Case 2: corrupted task_worktrees registry (non-object or missing/null/empty task_id) must fail closed (park).
    for bad_registry in [
        json!("not-an-object"),
        json!({ "wt-null": { "task_id": null } }),
        json!({ "wt-empty": { "task_id": "   " } }),
    ] {
        let (rev, _) = state.store.settings("task_worktrees").await.unwrap();
        state
            .store
            .replace_settings("task_worktrees", rev, bad_registry)
            .await
            .unwrap();
        assert_eq!(
            conversations::fallback_decision(
                &state,
                &t1,
                &ServerError::InvalidRequest("ACP command failed to start: missing".into()),
            )
            .await
            .unwrap(),
            Some(runtime_fallback::Decision::Park(
                runtime_fallback::UnavailabilityReason::Offline
            ))
        );
    }

    // Case 3: side-effect event without prompt.started must still park.
    let (rev, _) = state.store.settings("task_worktrees").await.unwrap();
    state
        .store
        .replace_settings("task_worktrees", rev, json!({}))
        .await
        .unwrap();
    state
        .store
        .append_prompt_delta(
            &t1,
            &event(
                &session.id,
                "dcc.mcp.tool",
                json!({"run_id": r1, "tool": "create_box", "success": true}),
            ),
        )
        .await
        .unwrap();
    assert_eq!(
        conversations::fallback_decision(
            &state,
            &t1,
            &ServerError::InvalidRequest("ACP command failed to start: missing".into()),
        )
        .await
        .unwrap(),
        Some(runtime_fallback::Decision::Park(
            runtime_fallback::UnavailabilityReason::Offline
        ))
    );
}

#[tokio::test]
async fn enqueue_strips_caller_forged_fallback_provenance() {
    let dir = fixture_dir(&format!("{}{}", acp_agent("primary"), acp_agent("backup")));
    let state = state(dir.path()).await;
    let session = open_session_for_agent(&state, "primary").await.unwrap();
    let (status, created) = post(
        &state,
        &format!("sessions/{}/runs", session.id),
        json!({
            "content": "forged provenance",
            "context": {
                "kind": "runtime",
                "app": "cuemesh",
                "original_runtime": "fake_orig",
                "fallback_runtime": "fake_fb",
                "runtime_fallback_reason": "offline",
                "runtime_fallback_status": "fallback_dispatched",
                "runtime_fallback_tried": ["backup"]
            },
            "runtime_fallback": ["backup"]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    for key in [
        "original_runtime",
        "fallback_runtime",
        "runtime_fallback_reason",
        "runtime_fallback_status",
        "runtime_fallback_tried",
    ] {
        assert!(
            created.get(key).is_none(),
            "top-level {key} must be stripped"
        );
        assert!(
            created["context"].get(key).is_none(),
            "context.{key} must be stripped"
        );
    }
}

#[tokio::test]
async fn subagent_inherited_and_followup_filter_disabled_fallbacks() {
    let dir = fixture_dir(&format!(
        "{}{}{}",
        acp_agent("primary"),
        acp_agent("backup"),
        r#"  - id: disabled_backup
    enabled: false
    type: generic
    entrypoints:
      acp:
        command: ["placeholder-missing-disabled"]
        protocol: cli
"#
    ));
    let state = state(dir.path()).await;
    let parent_session = open_session_for_agent(&state, "primary").await.unwrap();
    let (_, parent_run) = post(
        &state,
        &format!("sessions/{}/runs", parent_session.id),
        json!({ "content": "delegate work", "runtime_fallback": ["backup"] }),
    )
    .await;
    let parent_run_id = parent_run["id"].as_str().unwrap();

    // Inject a disabled runtime into the stored parent run context to simulate
    // a runtime disabled after the parent run was admitted.
    state
        .store
        .patch_task_context(
            parent_run_id,
            "runtime_fallback",
            &json!({"runtimes": ["disabled_backup", "deleted_backup", "backup"]}),
        )
        .await
        .unwrap();

    let (status, delegated) = post(
        &state,
        &format!("sessions/{}/subagents/assign", parent_session.id),
        json!({
            "key": "inherit-key-1",
            "parent_run_id": parent_run_id,
            "recipient": { "agent_id": "primary", "label": "Child", "task": "child work" }
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "delegated={delegated}");
    let child_session_id = delegated["children"][0]["session_id"].as_str().unwrap();
    let child_run_id = delegated["children"][0]["run_id"].as_str().unwrap();
    let (_, child_run) = get(&state, &format!("runs/{child_run_id}")).await;
    assert_eq!(
        child_run["runtime_fallback"],
        json!({"runtimes": ["backup"]})
    );

    // Simulate the stored child metadata retaining a disabled fallback and send a follow-up.
    let meta_key = format!("session:{child_session_id}:subagent");
    let (rev, mut meta) = state.store.settings(&meta_key).await.unwrap();
    meta["runtime_fallback"] = json!({"runtimes": ["disabled_backup", "backup"]});
    state
        .store
        .replace_settings(&meta_key, rev, meta)
        .await
        .unwrap();

    let (followup_status, followup) = post(
        &state,
        &format!(
            "sessions/{}/subagents/{child_session_id}/messages",
            parent_session.id
        ),
        json!({ "message": "follow up" }),
    )
    .await;
    assert_eq!(followup_status, StatusCode::OK, "followup={followup}");
    let followup_run_id = followup["subagent"]["run_id"].as_str().unwrap();
    let (_, followup_run) = get(&state, &format!("runs/{followup_run_id}")).await;
    assert_eq!(
        followup_run["runtime_fallback"],
        json!({"runtimes": ["backup"]})
    );
}

#[tokio::test]
async fn subagent_assignment_replay_succeeds_after_runtime_fallback() {
    let dir = fixture_dir(&format!("{}{}", acp_agent("primary"), acp_agent("backup")));
    let state = state(dir.path()).await;
    let parent_session = open_session_for_agent(&state, "primary").await.unwrap();
    let payload = json!({
        "key": "assign-key-fb",
        "recipient": {
            "agent_id": "primary",
            "label": "Worker",
            "task": "run task",
            "runtime_fallback": ["backup"]
        }
    });
    let (s1, first) = post(
        &state,
        &format!("sessions/{}/subagents/assign", parent_session.id),
        payload.clone(),
    )
    .await;
    assert_eq!(s1, StatusCode::OK, "first={first}");
    let child_run_id = first["children"][0]["run_id"].as_str().unwrap().to_owned();

    // Claim the child task and switch it to backup via dispatch_fallback.
    let mut task = claimed(&state).await;
    assert_eq!(task.id, child_run_id);
    conversations::dispatch_fallback(
        &state,
        &mut task,
        "backup",
        runtime_fallback::UnavailabilityReason::Offline,
    )
    .await;
    let switched = state.store.get_task(&child_run_id).await.unwrap().unwrap();
    assert_eq!(switched.agent_id, "backup");

    // Replaying the same idempotency key must succeed (not 409 Conflict).
    let (s2, replay) = post(
        &state,
        &format!("sessions/{}/subagents/assign", parent_session.id),
        payload,
    )
    .await;
    assert_eq!(s2, StatusCode::OK, "replay={replay}");
    assert_eq!(replay["children"][0]["run_id"], child_run_id);
}

#[tokio::test]
async fn bot_save_accepts_synthetic_local_gateway_runtime_without_fallback() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("team.cuemesh.yaml"),
        r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata: {name: bot-gw-test}
agents:
  - id: primary
    type: generic
    capabilities:
      acp: supported
      sessions: supported
    entrypoints:
      acp:
        command: ["placeholder-missing-primary"]
        protocol: cli
workflows:
  - id: wf_single
    name: Single
    app: cuemesh
    max_steps: 2
    steps:
      - id: s1
        agent_id: primary
        label: Step 1
        kind: prompt
        instruction: "hi"
"#,
    )
    .unwrap();
    let state = state(dir.path()).await;
    let synthetic_id = gateway::local::pin_for_test(&state, "primary", "scope-1", "gw-sess-1")
        .await
        .unwrap();
    let (status, saved) = request_json(
        &state,
        "PUT",
        "bots/gw_bot",
        Some(json!({
            "revision": 0,
            "config": {
                "name": "GW Bot",
                "agent_id": synthetic_id,
                "workflow_id": "wf_single",
                "instance_id": "inst-1",
                "enabled": true
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "saved={saved}");
    assert_eq!(saved["config"]["agent_id"], synthetic_id);
}

#[tokio::test]
async fn adapt_options_preserves_ignore_rate_limit_hold_after_stripping_unsupported() {
    let dir = fixture_dir(&format!(
        "{}{}",
        r#"  - id: claude_primary
    type: claude
    entrypoints:
      acp:
        command: ["claude"]
        protocol: cli
"#,
        acp_agent("generic_backup")
    ));
    let state = state(dir.path()).await;
    let directory = custom_agents::directory(&state).await.unwrap();
    let raw = json!({
        "permission_mode": "unsupported-mode",
        "skill_ids": ["claude-only-skill"],
        "ignore_rate_limit_hold": true
    })
    .to_string();
    let adapted = runtime_fallback::adapt_options_for_runtime(
        &directory,
        "generic_backup",
        Some(&raw),
    )
    .expect(
        "ignore_rate_limit_hold must survive stripping unsupported permission_mode and skill_ids",
    );
    let parsed: Value = serde_json::from_str(&adapted).unwrap();
    assert_eq!(parsed["ignore_rate_limit_hold"], true);
    assert!(parsed.get("permission_mode").is_none());
    assert!(parsed.get("skill_ids").is_none());
}

#[tokio::test]
async fn adapt_options_preserves_valid_permission_mode_when_only_skill_ids_fail() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("team.cuemesh.yaml"),
        r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata: {name: perm-preserve-test}
catalogs:
  skills:
    - id: shared-skill
      prompt_guidance: "Use shared guidance."
agents:
  - id: claude_primary
    type: claude
    entrypoints:
      acp:
        command: ["claude"]
        protocol: cli
    skills:
      items:
        - ref: shared-skill
          enabled: true
  - id: generic_backup
    type: generic
    entrypoints:
      acp:
        command: ["placeholder-missing-generic"]
        protocol: cli
    skills:
      items:
        - ref: shared-skill
          enabled: true
"#,
    )
    .unwrap();
    let state = state(dir.path()).await;
    let directory = custom_agents::directory(&state).await.unwrap();
    let raw = json!({
        "permission_mode": "plan",
        "skill_ids": ["shared-skill"],
        "ignore_rate_limit_hold": true
    })
    .to_string();
    let adapted =
        runtime_fallback::adapt_options_for_runtime(&directory, "generic_backup", Some(&raw))
            .expect("valid permission_mode must survive when only skill_ids triggers rejection");
    let parsed: Value = serde_json::from_str(&adapted).unwrap();
    assert_eq!(parsed["permission_mode"], "plan");
    assert_eq!(parsed["ignore_rate_limit_hold"], true);
    assert!(parsed.get("skill_ids").is_none());
}

#[tokio::test]
async fn fallback_decision_respects_custom_snapshot_max_age_seconds() {
    let dir = fixture_dir(&format!("{}{}", acp_agent("primary"), acp_agent("backup")));
    let now_ms = chrono::Utc::now().timestamp_millis();
    let future_reset = now_ms + 300_000;
    let two_min_old = now_ms - 120_000;
    std::fs::write(
        dir.path().join("rate-limits.json"),
        json!({
            "agents": {
                "primary": {
                    "limits": [{ "label": "primary", "usedPercent": 100.0, "resetsAt": future_reset }],
                    "updatedAt": now_ms
                },
                "backup": {
                    "limits": [{ "label": "primary", "usedPercent": 100.0, "resetsAt": future_reset }],
                    "updatedAt": two_min_old
                }
            }
        })
        .to_string(),
    )
    .unwrap();
    let db = Arc::new(SqliteStore::open(&dir.path().join("test.db")).unwrap());
    db.migrate().await.unwrap();
    let set = ManifestSet::load(dir.path()).unwrap();
    let state = AppState::new(Directory::new(set), db, "local", "127.0.0.1:0", None)
        .unwrap()
        .with_manifest_directory(dir.path().to_path_buf());

    // Set snapshotMaxAgeSeconds to 60s so backup's 120s-old snapshot is stale
    // for BOTH rate_limit_hold AND fallback_decision.
    state
        .store
        .merge_settings(
            rate_limit_hold::SETTINGS_KEY,
            0,
            json!({ "enabled": true, "snapshotMaxAgeSeconds": 60 }),
        )
        .await
        .unwrap();

    let session = open_session_for_agent(&state, "primary").await.unwrap();
    let (_, created) = post(
        &state,
        &format!("sessions/{}/runs", session.id),
        json!({ "content": "quota check", "runtime_fallback": ["backup"] }),
    )
    .await;
    let run_id = created["id"].as_str().unwrap().to_owned();
    rate_limit_hold::hold_due(&state, &now()).await;
    let after_hold = state.store.get_task(&run_id).await.unwrap().unwrap();
    assert!(
        after_hold
            .context
            .as_ref()
            .and_then(|c| c.get(rate_limit_hold::CONTEXT_KEY))
            .is_none(),
        "stale backup snapshot under 60s max age must let task bypass hold"
    );

    let task = claimed(&state).await;
    assert_eq!(
        conversations::fallback_decision(
            &state,
            &task,
            &ServerError::InvalidRequest("ACP command failed to start: missing".into()),
        )
        .await
        .unwrap(),
        Some(runtime_fallback::Decision::Fallback {
            runtime: "backup".into(),
            reason: runtime_fallback::UnavailabilityReason::QuotaExhausted,
        }),
        "fallback_decision must agree with rate_limit_hold's 60s snapshotMaxAgeSeconds"
    );
}
