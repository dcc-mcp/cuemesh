//! Phase 1 local two-client contract fixture for the personal assistant
//! policy and multi-surface service contract (`docs/personal-service-contract.md`).
//!
//! Covers through the real `cuemesh-server` HTTP API against a disposable
//! SQLite store and a synthetic loopback model endpoint (no real credentials,
//! no personal data, no paid models, no Node.js):
//! 1. Unauthorized and invalid/revoked bearer tokens are rejected with 401.
//! 2. Client A initiates a personal run with `Idempotency-Key` and `user_task`,
//!    receives `user_task_id` and `run_id`, then disconnects (drops client).
//! 3. Client B reads back the same `user_task_id` and receipt, verifies
//!    duplicate `Idempotency-Key` delivery does not enqueue an extra run, and
//!    resumes the same `user_task_id`.
//! 4. A paused/disabled personal schedule (`enabled: false`) does not dispatch
//!    runs.
//! 5. A `notification: "silent"` personal run completes in history without
//!    adding an inbox item.
//! 6. Personal memory writes preserve `source_event_id` provenance, support
//!    correction via `supersedes`, and support deletion via `forget`.

use axum::http::StatusCode;
use cuemesh_core::Directory;
use cuemesh_manifest::ManifestSet;
use cuemesh_persist::{SqliteStore, Store};
use cuemesh_server::{serve_until, AppState};
use serde_json::{json, Value};
use std::fs;
use std::sync::Arc;
use tempfile::TempDir;
use tokio::sync::oneshot;

const OWNER_TOKEN: &str = "fixture-owner-token-contract-phase1";
const AGENT_ID: &str = "assistant-fixture";

const TEAM_YAML: &str = r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata:
  name: personal-contract-fixture
agents:
  - id: assistant-fixture
    type: model-api
    provider: fixture
    model: fixture
    entrypoints:
      model:
        base_url: PLACEHOLDER
        protocol: chat
        stream: false
        allow_private_base_url: true
    capabilities:
      sessions: supported
"#;

async fn start_fixture() -> (AppState, TempDir, oneshot::Sender<()>, String) {
    let dir = tempfile::tempdir().expect("fixture tempdir");
    let mock_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("mock model listener");
    let mock_addr = mock_listener.local_addr().unwrap();
    let mock_router = axum::Router::new().route(
        "/v1/chat/completions",
        axum::routing::post(|axum::Json(body): axum::Json<Value>| async move {
            let prompt = body["messages"]
                .as_array()
                .and_then(|messages| messages.last())
                .and_then(|message| message["content"].as_str())
                .unwrap_or_default();
            let text = if prompt.contains("silent check") {
                "silent fixture ok"
            } else if prompt.contains("follow-up") {
                "resumed fixture reply"
            } else {
                "initial fixture reply"
            };
            axum::Json(json!({
                "model": "fixture",
                "choices": [{"message": {"role": "assistant", "content": text}}]
            }))
        }),
    );
    tokio::spawn(async move {
        axum::serve(mock_listener, mock_router).await.unwrap();
    });

    let manifest_dir = dir.path().join("manifests");
    fs::create_dir_all(&manifest_dir).unwrap();
    fs::write(
        manifest_dir.join("team.cuemesh.yaml"),
        TEAM_YAML.replace("PLACEHOLDER", &format!("http://{mock_addr}/v1")),
    )
    .unwrap();

    let store = Arc::new(SqliteStore::open(&dir.path().join("cuemesh.db")).unwrap());
    store.migrate().await.unwrap();

    let state = AppState::new(
        Directory::new(ManifestSet::load(&manifest_dir).unwrap()),
        store,
        "local",
        "127.0.0.1:0",
        Some(OWNER_TOKEN.to_string()),
    )
    .unwrap()
    .with_manifest_directory(manifest_dir)
    .with_accounts_directory(dir.path().join("accounts"))
    .with_personal_directory(dir.path().join("personal"));

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("service listener");
    let address = listener.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel();
    let service_state = state.clone();
    tokio::spawn(async move {
        let _ = serve_until(listener, service_state, async move {
            let _ = stopped.await;
        })
        .await;
    });
    (state, dir, stop, format!("http://{address}"))
}

async fn send(
    client: &reqwest::Client,
    method: reqwest::Method,
    url: &str,
    token: Option<&str>,
    body: Option<Value>,
    idempotency_key: Option<&str>,
) -> (StatusCode, Value) {
    let mut req = client.request(method, url);
    if let Some(tok) = token {
        req = req.header("Authorization", format!("Bearer {tok}"));
    }
    if let Some(key) = idempotency_key {
        req = req.header("Idempotency-Key", key);
    }
    if let Some(payload) = body {
        req = req.json(&payload);
    }
    let resp = req.send().await.expect("HTTP request");
    let status = StatusCode::from_u16(resp.status().as_u16()).unwrap();
    let value = resp.json::<Value>().await.unwrap_or(Value::Null);
    (status, value)
}

async fn wait_for_run(client: &reqwest::Client, base: &str, run_id: &str) -> Value {
    for _ in 0..200 {
        let (status, run) = send(
            client,
            reqwest::Method::GET,
            &format!("{base}/api/v1/runs/{run_id}"),
            Some(OWNER_TOKEN),
            None,
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "failed to read run {run_id}: {run}");
        if matches!(
            run["status"].as_str(),
            Some("completed" | "failed" | "cancelled")
        ) {
            assert_eq!(run["status"], "completed", "fixture run failed: {run}");
            return run;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    panic!("run {run_id} did not finish");
}

#[tokio::test]
async fn two_client_personal_service_contract_fixture() {
    let (_state, _dir, stop, base) = start_fixture().await;

    // ---------------------------------------------------------------------
    // 1. Unauthorized & revoked/invalid token rejection
    // ---------------------------------------------------------------------
    let unauthorized_client = reqwest::Client::new();
    let (status, _) = send(
        &unauthorized_client,
        reqwest::Method::GET,
        &format!("{base}/api/v1/personal/{AGENT_ID}/memory"),
        None,
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let (status, _) = send(
        &unauthorized_client,
        reqwest::Method::POST,
        &format!("{base}/api/v1/personal/{AGENT_ID}/runs"),
        Some("revoked-or-invalid-token"),
        Some(json!({ "content": "should be blocked" })),
        Some("blocked-key-1"),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    // ---------------------------------------------------------------------
    // 2. Client A initiates a personal run, receives receipt, disconnects
    // ---------------------------------------------------------------------
    let client_a = reqwest::Client::new();
    let (status, first_receipt) = send(
        &client_a,
        reqwest::Method::POST,
        &format!("{base}/api/v1/personal/{AGENT_ID}/runs"),
        Some(OWNER_TOKEN),
        Some(json!({
            "content": "initial contract task",
            "source": "desktop",
            "user_task": {
                "intent": "new",
                "alias": "A",
                "summary": "Contract handoff task"
            }
        })),
        Some("contract-idem-key-1"),
    )
    .await;
    assert!(
        status == StatusCode::ACCEPTED || status == StatusCode::OK,
        "unexpected submit status {status}: {first_receipt}"
    );
    let run_id = first_receipt["id"]
        .as_str()
        .or_else(|| first_receipt["run_id"].as_str())
        .expect("run id in receipt")
        .to_string();
    let user_task_id = first_receipt["user_task_id"]
        .as_str()
        .expect("user_task_id in receipt")
        .to_string();

    // Simulate Client A disconnecting before reading completion.
    drop(client_a);

    // ---------------------------------------------------------------------
    // 3. Client B reads back the same user_task_id & receipt, deduplicates
    //    duplicate delivery, and resumes the same user_task_id
    // ---------------------------------------------------------------------
    let client_b = reqwest::Client::new();
    let completed = wait_for_run(&client_b, &base, &run_id).await;
    assert_eq!(completed["status"], "completed");

    let (status, task_detail) = send(
        &client_b,
        reqwest::Method::GET,
        &format!("{base}/api/v1/user-tasks/{user_task_id}"),
        Some(OWNER_TOKEN),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "read user task: {task_detail}");
    assert_eq!(task_detail["task"]["id"], user_task_id);

    // Duplicate delivery with the same Idempotency-Key returns the original receipt
    // and must not create a second run.
    let (status, dup_receipt) = send(
        &client_b,
        reqwest::Method::POST,
        &format!("{base}/api/v1/personal/{AGENT_ID}/runs"),
        Some(OWNER_TOKEN),
        Some(json!({
            "content": "initial contract task",
            "source": "desktop",
            "user_task": {
                "intent": "new",
                "alias": "A",
                "summary": "Contract handoff task"
            }
        })),
        Some("contract-idem-key-1"),
    )
    .await;
    assert!(
        status == StatusCode::ACCEPTED || status == StatusCode::OK,
        "unexpected duplicate status {status}: {dup_receipt}"
    );
    let dup_run_id = dup_receipt["id"]
        .as_str()
        .or_else(|| dup_receipt["run_id"].as_str())
        .expect("run id in duplicate receipt");
    assert_eq!(dup_run_id, run_id, "duplicate key must not spawn extra run");
    assert_eq!(dup_receipt["user_task_id"], user_task_id);

    // Attempting `intent: "resume"` on an already-completed task is rejected
    // with 409 Conflict; explicit `intent: "reopen"` is required.
    let (status, resume_conflict) = send(
        &client_b,
        reqwest::Method::POST,
        &format!("{base}/api/v1/personal/{AGENT_ID}/runs"),
        Some(OWNER_TOKEN),
        Some(json!({
            "content": "follow-up on completed task",
            "source": "desktop",
            "user_task": {
                "intent": "resume",
                "target_id": user_task_id,
                "summary": "Should require reopen"
            }
        })),
        Some("contract-idem-key-resume-conflict"),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::CONFLICT,
        "resume on completed task must conflict: {resume_conflict}"
    );

    // Client B explicitly reopens the same completed user_task_id with a fresh
    // Idempotency-Key.
    let (status, resume_receipt) = send(
        &client_b,
        reqwest::Method::POST,
        &format!("{base}/api/v1/personal/{AGENT_ID}/runs"),
        Some(OWNER_TOKEN),
        Some(json!({
            "content": "follow-up on contract task",
            "source": "desktop",
            "user_task": {
                "intent": "reopen",
                "target_id": user_task_id,
                "summary": "Follow-up from client B"
            }
        })),
        Some("contract-idem-key-2"),
    )
    .await;
    assert!(
        status == StatusCode::ACCEPTED || status == StatusCode::OK,
        "unexpected resume status {status}: {resume_receipt}"
    );
    let resume_run_id = resume_receipt["id"]
        .as_str()
        .or_else(|| resume_receipt["run_id"].as_str())
        .expect("run id in resume receipt")
        .to_string();
    assert_ne!(resume_run_id, run_id);
    assert_eq!(resume_receipt["user_task_id"], user_task_id);
    wait_for_run(&client_b, &base, &resume_run_id).await;

    // ---------------------------------------------------------------------
    // 4. Paused / disabled schedule does not dispatch
    // ---------------------------------------------------------------------
    let (status, sched_resp) = send(
        &client_b,
        reqwest::Method::POST,
        &format!("{base}/api/v1/personal/{AGENT_ID}/schedules"),
        Some(OWNER_TOKEN),
        Some(json!({
            "id": "paused-check",
            "name": "Paused Contract Schedule",
            "schedule_expr": "* * * * *",
            "prompt": "must not run while paused",
            "enabled": false
        })),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "save paused schedule: {sched_resp}");

    // Give the background scheduler loop a moment to run and confirm no task
    // was dispatched for the disabled schedule.
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    let (status, sched_list) = send(
        &client_b,
        reqwest::Method::GET,
        &format!("{base}/api/v1/personal/{AGENT_ID}/schedules"),
        Some(OWNER_TOKEN),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "list schedules: {sched_list}");
    let paused = sched_list["schedules"]
        .as_array()
        .expect("schedules array")
        .iter()
        .find(|item| item["id"] == "paused-check")
        .expect("paused schedule present");
    assert_eq!(paused["enabled"], false);
    assert!(
        paused["last_run_id"].is_null(),
        "paused schedule must not dispatch: {paused}"
    );

    // ---------------------------------------------------------------------
    // 5. Silent notification policy keeps inbox untouched on success
    // ---------------------------------------------------------------------
    let (status, inbox_before) = send(
        &client_b,
        reqwest::Method::GET,
        &format!("{base}/api/v1/inbox"),
        Some(OWNER_TOKEN),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "inbox before: {inbox_before}");
    let before_count = inbox_before["items"].as_array().map_or(0, Vec::len);

    let (status, silent_receipt) = send(
        &client_b,
        reqwest::Method::POST,
        &format!("{base}/api/v1/personal/{AGENT_ID}/runs"),
        Some(OWNER_TOKEN),
        Some(json!({
            "content": "silent check",
            "source": "desktop",
            "notification": "silent"
        })),
        Some("contract-silent-key-1"),
    )
    .await;
    assert!(
        status == StatusCode::ACCEPTED || status == StatusCode::OK,
        "unexpected silent status {status}: {silent_receipt}"
    );
    let silent_run_id = silent_receipt["id"]
        .as_str()
        .or_else(|| silent_receipt["run_id"].as_str())
        .expect("silent run id")
        .to_string();
    let silent_done = wait_for_run(&client_b, &base, &silent_run_id).await;
    assert_eq!(silent_done["status"], "completed");

    let (status, inbox_after) = send(
        &client_b,
        reqwest::Method::GET,
        &format!("{base}/api/v1/inbox"),
        Some(OWNER_TOKEN),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "inbox after: {inbox_after}");
    let after_count = inbox_after["items"].as_array().map_or(0, Vec::len);
    assert_eq!(
        after_count, before_count,
        "silent successful run must not add inbox items"
    );

    // ---------------------------------------------------------------------
    // 6. Memory write provenance, correction (supersedes), and deletion
    // ---------------------------------------------------------------------
    let (status, remember_resp) = send(
        &client_b,
        reqwest::Method::POST,
        &format!("{base}/api/v1/personal/{AGENT_ID}/memory/update"),
        Some(OWNER_TOKEN),
        Some(json!({
            "action": "remember",
            "content": "preferred format is brief summary",
            "source_event_id": "evt_client_a_001"
        })),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "remember: {remember_resp}");
    assert_eq!(remember_resp["source_event_id"], "evt_client_a_001");

    let (status, mem_file) = send(
        &client_b,
        reqwest::Method::GET,
        &format!("{base}/api/v1/personal/{AGENT_ID}/memory/file?path=MEMORY.md"),
        Some(OWNER_TOKEN),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "read MEMORY.md: {mem_file}");
    let text = mem_file["text"].as_str().unwrap_or_default();
    assert!(text.contains("preferred format is brief summary"));
    assert!(text.contains("ref:evt_client_a_001"));

    // Correction supersedes the previous fact and records new provenance.
    let (status, supersede_resp) = send(
        &client_b,
        reqwest::Method::POST,
        &format!("{base}/api/v1/personal/{AGENT_ID}/memory/update"),
        Some(OWNER_TOKEN),
        Some(json!({
            "action": "remember",
            "content": "preferred format is detailed checklist",
            "source_event_id": "evt_client_b_002",
            "supersedes": "brief summary"
        })),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "supersede: {supersede_resp}");
    assert!(
        supersede_resp["invalidated"].as_u64().unwrap_or(0) >= 1,
        "supersedes must invalidate prior entry: {supersede_resp}"
    );

    // Deletion removes the corrected fact cleanly.
    let (status, forget_resp) = send(
        &client_b,
        reqwest::Method::POST,
        &format!("{base}/api/v1/personal/{AGENT_ID}/memory/update"),
        Some(OWNER_TOKEN),
        Some(json!({
            "action": "forget",
            "content": "detailed checklist"
        })),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "forget: {forget_resp}");
    assert!(
        forget_resp["removed"].as_u64().unwrap_or(0) >= 1,
        "forget must remove matching entry: {forget_resp}"
    );

    let (status, mem_after) = send(
        &client_b,
        reqwest::Method::GET,
        &format!("{base}/api/v1/personal/{AGENT_ID}/memory/file?path=MEMORY.md"),
        Some(OWNER_TOKEN),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let final_text = mem_after["text"].as_str().unwrap_or_default();
    assert!(!final_text.contains("brief summary"));
    assert!(!final_text.contains("detailed checklist"));

    let _ = stop.send(());
}
