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
    let before_count = inbox_before["items"]
        .as_array()
        .expect("inbox before items array")
        .len();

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
    let after_count = inbox_after["items"]
        .as_array()
        .expect("inbox after items array")
        .len();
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

async fn provision_account(client: &reqwest::Client, base: &str, id: &str, label: &str) -> String {
    let (status, body) = send(
        client,
        reqwest::Method::POST,
        &format!("{base}/api/v1/accounts"),
        Some(OWNER_TOKEN),
        Some(json!({ "id": id, "label": label })),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "provision {id}: {body}");
    body["token"]
        .as_str()
        .expect("account bearer token")
        .to_string()
}

async fn wait_for_run_as(client: &reqwest::Client, base: &str, token: &str, run_id: &str) -> Value {
    for _ in 0..200 {
        let (status, run) = send(
            client,
            reqwest::Method::GET,
            &format!("{base}/api/v1/runs/{run_id}"),
            Some(token),
            None,
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "read run {run_id}: {run}");
        if matches!(
            run["status"].as_str(),
            Some("completed" | "failed" | "cancelled")
        ) {
            assert_eq!(run["status"], "completed", "run failed: {run}");
            return run;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    panic!("run {run_id} did not finish");
}

#[tokio::test]
async fn multi_account_personal_service_isolation_matrix() {
    let (_state, _dir, stop, base) = start_fixture().await;
    let owner_client = reqwest::Client::new();

    // Provision two independent disposable accounts (no admin role granted).
    let alice_token = provision_account(&owner_client, &base, "acct-alice", "Alice").await;
    let bob_token = provision_account(&owner_client, &base, "acct-bob", "Bob").await;

    let alice_a = reqwest::Client::new();
    let alice_b = reqwest::Client::new();
    let bob_client = reqwest::Client::new();

    // Both accounts resolve their own principal via /accounts/me.
    for (client, tok, expected_id) in [
        (&alice_a, alice_token.as_str(), "acct-alice"),
        (&bob_client, bob_token.as_str(), "acct-bob"),
    ] {
        let (status, me) = send(
            client,
            reqwest::Method::GET,
            &format!("{base}/api/v1/accounts/me"),
            Some(tok),
            None,
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "me {expected_id}: {me}");
        assert_eq!(me["account_id"], expected_id);
        assert_eq!(me["subject_id"], format!("account:{expected_id}"));
        assert_eq!(me["roles"], json!(["account-user"]));
        assert_eq!(me["scopes"], json!(["account:read", "account:write"]));
    }

    // ---------------------------------------------------------------------
    // 1. Account administration & owner-only personal surfaces stay denied
    // ---------------------------------------------------------------------
    for (method, path, body) in [
        (reqwest::Method::GET, "/api/v1/accounts", None),
        (
            reqwest::Method::POST,
            "/api/v1/accounts",
            Some(json!({ "id": "acct-eve" })),
        ),
        (reqwest::Method::DELETE, "/api/v1/accounts/acct-bob", None),
    ] {
        let (status, resp) = send(
            &alice_a,
            method,
            &format!("{base}{path}"),
            Some(&alice_token),
            body,
            None,
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{path} must be 403: {resp}");
    }

    for path in [
        format!("/api/v1/personal/{AGENT_ID}/watchers"),
        format!("/api/v1/personal/{AGENT_ID}/github/status"),
        format!("/api/v1/personal/{AGENT_ID}/wechat/installations"),
        format!("/api/v1/personal/{AGENT_ID}/wecom/installations"),
        format!("/api/v1/personal/{AGENT_ID}/projects"),
    ] {
        let (status, resp) = send(
            &alice_a,
            reqwest::Method::GET,
            &format!("{base}{path}"),
            Some(&alice_token),
            None,
            None,
        )
        .await;
        assert_eq!(
            status,
            StatusCode::UNAUTHORIZED,
            "owner-only {path} must reject account token: {resp}"
        );
    }

    // ---------------------------------------------------------------------
    // 2. Per-account schedules: revision guards across two clients in A
    // ---------------------------------------------------------------------
    let (status, saved_a1) = send(
        &alice_a,
        reqwest::Method::POST,
        &format!("{base}/api/v1/personal/{AGENT_ID}/schedules"),
        Some(&alice_token),
        Some(json!({
            "id": "sched-alice-1",
            "expected_revision": 0,
            "name": "Alice daily digest",
            "schedule_expr": "0 9 * * *",
            "prompt": "alice digest v1",
            "enabled": true
        })),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "alice create sched: {saved_a1}");
    assert_eq!(saved_a1["schedules"][0]["revision"], 1);

    // Client B in Alice's account updates rev 1 -> 2.
    let (status, saved_a2) = send(
        &alice_b,
        reqwest::Method::POST,
        &format!("{base}/api/v1/personal/{AGENT_ID}/schedules"),
        Some(&alice_token),
        Some(json!({
            "id": "sched-alice-1",
            "expected_revision": 1,
            "name": "Alice daily digest",
            "schedule_expr": "0 10 * * *",
            "prompt": "alice digest v2",
            "enabled": false
        })),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "alice update sched: {saved_a2}");
    assert_eq!(saved_a2["schedules"][0]["revision"], 2);
    assert_eq!(saved_a2["schedules"][0]["enabled"], false);

    // Client A holding stale revision 1 is rejected with 409 Conflict.
    let (status, stale_update) = send(
        &alice_a,
        reqwest::Method::POST,
        &format!("{base}/api/v1/personal/{AGENT_ID}/schedules"),
        Some(&alice_token),
        Some(json!({
            "id": "sched-alice-1",
            "expected_revision": 1,
            "name": "Alice stale overwrite",
            "schedule_expr": "0 11 * * *",
            "prompt": "stale",
            "enabled": true
        })),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "stale update: {stale_update}");
    assert_eq!(stale_update["revision"], 2);

    let (status, stale_run) = send(
        &alice_a,
        reqwest::Method::POST,
        &format!("{base}/api/v1/personal/{AGENT_ID}/schedules/sched-alice-1/run"),
        Some(&alice_token),
        Some(json!({ "expected_revision": 1 })),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "stale run: {stale_run}");
    assert_eq!(stale_run["revision"], 2);

    // Bob creates a distinct schedule; neither account sees the other's.
    let (status, saved_b1) = send(
        &bob_client,
        reqwest::Method::POST,
        &format!("{base}/api/v1/personal/{AGENT_ID}/schedules"),
        Some(&bob_token),
        Some(json!({
            "id": "sched-bob-1",
            "expected_revision": 0,
            "name": "Bob private check",
            "schedule_expr": "30 8 * * *",
            "prompt": "bob private",
            "enabled": true
        })),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "bob create sched: {saved_b1}");

    let (status, bob_list) = send(
        &bob_client,
        reqwest::Method::GET,
        &format!("{base}/api/v1/personal/{AGENT_ID}/schedules"),
        Some(&bob_token),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let bob_sched_ids: Vec<&str> = bob_list["schedules"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|s| s["id"].as_str())
        .collect();
    assert_eq!(bob_sched_ids, vec!["sched-bob-1"]);

    // Cross-account manual trigger fails with 404 in both directions.
    let (status, cross_run_ba) = send(
        &bob_client,
        reqwest::Method::POST,
        &format!("{base}/api/v1/personal/{AGENT_ID}/schedules/sched-alice-1/run"),
        Some(&bob_token),
        Some(json!({ "expected_revision": 2 })),
        None,
    )
    .await;
    assert_eq!(
        status,
        StatusCode::NOT_FOUND,
        "bob must not run alice's schedule: {cross_run_ba}"
    );
    let (status, cross_run_ab) = send(
        &alice_a,
        reqwest::Method::POST,
        &format!("{base}/api/v1/personal/{AGENT_ID}/schedules/sched-bob-1/run"),
        Some(&alice_token),
        Some(json!({ "expected_revision": 1 })),
        None,
    )
    .await;
    assert_eq!(
        status,
        StatusCode::NOT_FOUND,
        "alice must not run bob's schedule: {cross_run_ab}"
    );

    // ---------------------------------------------------------------------
    // 3. Goals (autonomy tasks) & proactive notification isolation
    // ---------------------------------------------------------------------
    let (status, goal_a) = send(
        &alice_a,
        reqwest::Method::POST,
        &format!("{base}/api/v1/personal/{AGENT_ID}/autonomy/tasks"),
        Some(&alice_token),
        Some(json!({
            "id": "goal-alice-1",
            "title": "Alice secret goal",
            "goal": "Prepare Alice notes"
        })),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "alice goal: {goal_a}");

    let (status, goals_b) = send(
        &bob_client,
        reqwest::Method::GET,
        &format!("{base}/api/v1/personal/{AGENT_ID}/autonomy/tasks"),
        Some(&bob_token),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        goals_b["tasks"].as_array().unwrap().is_empty(),
        "bob must not see alice's autonomy tasks: {goals_b}"
    );

    let (status, proactive_a) = send(
        &alice_a,
        reqwest::Method::PUT,
        &format!("{base}/api/v1/personal/{AGENT_ID}/proactive"),
        Some(&alice_token),
        Some(json!({ "enabled": true, "quiet_start_hour": 22, "quiet_end_hour": 7 })),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "alice proactive: {proactive_a}");

    let (status, proactive_b) = send(
        &bob_client,
        reqwest::Method::GET,
        &format!("{base}/api/v1/personal/{AGENT_ID}/proactive"),
        Some(&bob_token),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_ne!(
        proactive_b["proactive"]["quiet_start_hour"],
        json!(22),
        "bob must not inherit alice's proactive quiet hours: {proactive_b}"
    );

    // ---------------------------------------------------------------------
    // 4. Personal runs, idempotency, receipts & quiet notifications
    // ---------------------------------------------------------------------
    let (status, alice_run) = send(
        &alice_a,
        reqwest::Method::POST,
        &format!("{base}/api/v1/personal/{AGENT_ID}/runs"),
        Some(&alice_token),
        Some(json!({
            "content": "silent check for alice",
            "notification": "silent",
            "source": "desktop",
            "user_task": {
                "intent": "new",
                "alias": "ALICE-1",
                "summary": "Alice private run"
            }
        })),
        Some("alice-idem-1"),
    )
    .await;
    assert!(
        status == StatusCode::ACCEPTED || status == StatusCode::OK,
        "alice run submit {status}: {alice_run}"
    );
    let alice_run_id = alice_run["id"]
        .as_str()
        .or_else(|| alice_run["run_id"].as_str())
        .expect("alice run id")
        .to_string();
    let alice_task_id = alice_run["user_task_id"]
        .as_str()
        .expect("alice user_task_id")
        .to_string();

    // Idempotency replay from second client in Alice's account collapses to one run.
    let (status, alice_replay) = send(
        &alice_b,
        reqwest::Method::POST,
        &format!("{base}/api/v1/personal/{AGENT_ID}/runs"),
        Some(&alice_token),
        Some(json!({
            "content": "silent check for alice",
            "notification": "silent",
            "source": "desktop",
            "user_task": {
                "intent": "new",
                "alias": "ALICE-1",
                "summary": "Alice private run"
            }
        })),
        Some("alice-idem-1"),
    )
    .await;
    assert!(
        status == StatusCode::ACCEPTED || status == StatusCode::OK,
        "alice replay {status}: {alice_replay}"
    );
    let replay_run_id = alice_replay["id"]
        .as_str()
        .or_else(|| alice_replay["run_id"].as_str())
        .expect("replayed run id");
    assert_eq!(replay_run_id, alice_run_id);

    let done_a = wait_for_run_as(&alice_b, &base, &alice_token, &alice_run_id).await;
    assert_eq!(done_a["status"], "completed");

    // Silent notification does not add an inbox item for Alice.
    let (status, alice_inbox) = send(
        &alice_b,
        reqwest::Method::GET,
        &format!("{base}/api/v1/inbox"),
        Some(&alice_token),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        alice_inbox["items"]
            .as_array()
            .expect("alice inbox items array")
            .len(),
        0,
        "silent run must keep alice inbox empty: {alice_inbox}"
    );

    // Bob cannot read Alice's historical run receipt or user_task_id.
    let (status, _) = send(
        &bob_client,
        reqwest::Method::GET,
        &format!("{base}/api/v1/runs/{alice_run_id}"),
        Some(&bob_token),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    let (status, _) = send(
        &bob_client,
        reqwest::Method::GET,
        &format!("{base}/api/v1/user-tasks/{alice_task_id}"),
        Some(&bob_token),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // ---------------------------------------------------------------------
    // 5. Revoked credential is rejected with 401
    // ---------------------------------------------------------------------
    let (status, _) = send(
        &owner_client,
        reqwest::Method::DELETE,
        &format!("{base}/api/v1/accounts/acct-bob"),
        Some(OWNER_TOKEN),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let (status, _) = send(
        &bob_client,
        reqwest::Method::GET,
        &format!("{base}/api/v1/personal/{AGENT_ID}/schedules"),
        Some(&bob_token),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let _ = stop.send(());
}
