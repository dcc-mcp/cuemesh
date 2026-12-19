//! Cross-thread regression coverage through the real session, queue, scheduler,
//! event cursor and persistence paths. The fixture never contacts an upstream
//! account or sends a user message.

use axum::http::StatusCode;
use cuemesh_core::Directory;
use cuemesh_manifest::ManifestSet;
use cuemesh_persist::{SqliteStore, Store};
use cuemesh_server::{AppState, serve_until};
use serde_json::{Value, json};
use std::fs;
use std::sync::Arc;
use tempfile::TempDir;
use tokio::sync::oneshot;

const TEAM_YAML: &str = r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata:
  name: cross-thread-sync-test
agents:
  - id: dcc-buddy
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
  - id: auroraview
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
  - id: cursor
    type: generic
    entrypoints:
      acp:
        command: ["cursor-agent"]
        protocol: cursor
    capabilities:
      sessions: supported
      acp: supported
"#;

async fn fixture() -> (AppState, TempDir, oneshot::Sender<()>, String) {
    let dir = tempfile::tempdir().expect("fixture directory");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("fixture listener");
    let address = listener.local_addr().unwrap();
    let fixture_router = axum::Router::new().route(
        "/v1/chat/completions",
        axum::routing::post(|axum::Json(body): axum::Json<Value>| async move {
            let prompt = body["messages"]
                .as_array()
                .and_then(|messages| messages.last())
                .and_then(|message| message["content"].as_str())
                .unwrap_or_default();
            let text = if prompt.contains("delegated work report") {
                "A received B result"
            } else if prompt.contains("first progress") {
                "B progress: first progress"
            } else if prompt.contains("second intent") {
                "B result: second intent"
            } else {
                "B fixture result"
            };
            axum::Json(json!({
                "model": "fixture",
                "choices": [{"message": {"role": "assistant", "content": text}}]
            }))
        }),
    );
    tokio::spawn(async move {
        axum::serve(listener, fixture_router).await.unwrap();
    });

    let manifest_dir = dir.path().join("manifests");
    fs::create_dir_all(&manifest_dir).unwrap();
    fs::write(
        manifest_dir.join("team.cuemesh.yaml"),
        TEAM_YAML.replace("PLACEHOLDER", &format!("http://{address}/v1")),
    )
    .unwrap();
    let store = Arc::new(SqliteStore::open(&dir.path().join("cuemesh.db")).unwrap());
    store.migrate().await.unwrap();
    let state = AppState::new(
        Directory::new(ManifestSet::load(&manifest_dir).unwrap()),
        store,
        "local",
        "127.0.0.1:0",
        None,
    )
    .unwrap()
    .with_manifest_directory(manifest_dir)
    .with_accounts_directory(dir.path().join("accounts"));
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

async fn request(
    client: &reqwest::Client,
    method: reqwest::Method,
    url: &str,
    body: Option<Value>,
    idempotency_key: Option<&str>,
) -> (StatusCode, Value) {
    let mut request = client.request(method, url);
    if let Some(key) = idempotency_key {
        request = request.header("Idempotency-Key", key);
    }
    if let Some(body) = body {
        request = request.json(&body);
    }
    let response = request.send().await.expect("HTTP request");
    let status = StatusCode::from_u16(response.status().as_u16()).unwrap();
    let value = response.json::<Value>().await.unwrap_or(Value::Null);
    (status, value)
}

async fn wait_for_run(client: &reqwest::Client, base: &str, run_id: &str) -> Value {
    for _ in 0..200 {
        let response = client
            .get(format!("{base}/api/v1/runs/{run_id}"))
            .send()
            .await
            .unwrap();
        let run = response.json::<Value>().await.unwrap();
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

async fn wait_for_message(client: &reqwest::Client, base: &str, session_id: &str, needle: &str) {
    for _ in 0..200 {
        let response = client
            .get(format!("{base}/api/v1/sessions/{session_id}/messages"))
            .send()
            .await
            .unwrap();
        let history = response.json::<Value>().await.unwrap();
        if history.to_string().contains(needle) {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    panic!("session {session_id} did not receive {needle}");
}

#[tokio::test]
async fn existing_thread_reference_and_append_round_trip_keep_identity_and_project_scope() {
    let (state, dir, stop, base) = fixture().await;
    let client = reqwest::Client::new();
    let project = dir.path().join("AuroraView");
    fs::create_dir_all(&project).unwrap();
    let project_text = project.to_string_lossy().to_string();

    let (status, a) = request(
        &client,
        reqwest::Method::POST,
        &format!("{base}/api/v1/sessions"),
        Some(json!({"agent_id":"dcc-buddy", "title":"DCC Buddy main"})),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let a_id = a["id"].as_str().unwrap().to_owned();
    let (status, b) = request(
        &client,
        reqwest::Method::POST,
        &format!("{base}/api/v1/sessions"),
        Some(json!({
            "agent_id":"auroraview",
            "title":"AuroraView original",
            "project_dir":project_text,
            "worktree_path":project_text,
            "git_branch":"feature/auroraview"
        })),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let b_id = b["id"].as_str().unwrap().to_owned();

    // Seed the existing B transcript. The reference is read-only and exact.
    let (status, _) = request(
        &client,
        reqwest::Method::POST,
        &format!("{base}/api/v1/sessions/{b_id}/messages"),
        Some(json!({"role":"assistant", "content":"Existing AuroraView context"})),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let (status, found) = request(
        &client,
        reqwest::Method::GET,
        &format!("{base}/api/v1/sessions/search?q=AuroraView"),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let match_row = found["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["session_id"] == b_id)
        .expect("existing B discoverable");
    assert_eq!(match_row["project_dir"], project_text);

    let (status, history) = request(
        &client,
        reqwest::Method::GET,
        &format!("{base}/api/v1/sessions/{b_id}/messages"),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(history.to_string().contains("Existing AuroraView context"));

    // B continues through the ordinary run queue. A can observe the durable B
    // result via the B session feed without changing A's transcript.
    let (status, first) = request(
        &client,
        reqwest::Method::POST,
        &format!("{base}/api/v1/sessions/{b_id}/runs"),
        Some(json!({"content":"first progress"})),
        Some("a-b-first"),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let first_run = first["id"].as_str().unwrap().to_owned();
    wait_for_run(&client, &base, &first_run).await;

    let (status, second) = request(
        &client,
        reqwest::Method::POST,
        &format!("{base}/api/v1/sessions/{b_id}/runs"),
        Some(json!({"content":"second intent"})),
        Some("a-b-second"),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let second_run = second["id"].as_str().unwrap().to_owned();
    let (status, replay) = request(
        &client,
        reqwest::Method::POST,
        &format!("{base}/api/v1/sessions/{b_id}/runs"),
        Some(json!({"content":"second intent"})),
        Some("a-b-second"),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(replay["id"], second_run);
    wait_for_run(&client, &base, &second_run).await;

    let (status, b_after) = request(
        &client,
        reqwest::Method::GET,
        &format!("{base}/api/v1/sessions/{b_id}"),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(b_after["project_dir"], project_text);
    assert_eq!(b_after["worktree_path"], project_text);
    assert_eq!(b_after["git_branch"], "feature/auroraview");

    let (status, a_after) = request(
        &client,
        reqwest::Method::GET,
        &format!("{base}/api/v1/sessions/{a_id}/messages"),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(!a_after.to_string().contains("second intent"));

    // Cursor-based reconnect returns only events after the saved cursor, and a
    // second poll from the new cursor is empty.
    let (status, page) = request(
        &client,
        reqwest::Method::GET,
        &format!("{base}/api/v1/sessions/{b_id}/events.json?after=-1"),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let cursor = page["next_after"].as_i64().unwrap();
    assert!(
        page["events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|event| { event["data"]["run_id"] == second_run })
    );
    let (status, replay_page) = request(
        &client,
        reqwest::Method::GET,
        &format!("{base}/api/v1/sessions/{b_id}/events.json?after={cursor}"),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(replay_page["events"].as_array().unwrap().is_empty());

    // The store agrees with the HTTP identity checks. This guards against a
    // response projection accidentally drifting away from persisted ownership.
    let saved_b = state.store.get_session(&b_id).await.unwrap().unwrap();
    assert_eq!(saved_b.agent_id, "auroraview");
    let tasks = state.store.list_tasks().await.unwrap();
    assert!(
        tasks
            .iter()
            .filter(|task| task.session_id.as_deref() == Some(&b_id))
            .count()
            >= 2
    );

    let _ = stop.send(());
}

#[tokio::test]
async fn managed_child_result_returns_to_parent_without_reopening_or_looping() {
    let (_state, dir, stop, base) = fixture().await;
    let client = reqwest::Client::new();
    let (status, parent) = request(
        &client,
        reqwest::Method::POST,
        &format!("{base}/api/v1/sessions"),
        Some(json!({"agent_id":"dcc-buddy", "title":"DCC Buddy main"})),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let parent_id = parent["id"].as_str().unwrap().to_owned();

    let (status, assigned) = request(
        &client,
        reqwest::Method::POST,
        &format!("{base}/api/v1/sessions/{parent_id}/subagents/assign"),
        Some(json!({
            "key":"aurora-handoff-v1",
            "recipient":{
                "agent_id":"auroraview",
                "label":"AuroraView",
                "task":"handoff result"
            }
        })),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let child = &assigned["children"][0];
    let child_id = child["session_id"].as_str().unwrap().to_owned();
    let child_run = child["run_id"].as_str().unwrap().to_owned();
    wait_for_run(&client, &base, &child_run).await;
    wait_for_message(&client, &base, &parent_id, "A received B result").await;

    let (status, handoffs) = request(
        &client,
        reqwest::Method::GET,
        &format!("{base}/api/v1/sessions/{parent_id}/handoffs"),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(handoffs["handoffs"].as_array().unwrap().len(), 1);
    assert_eq!(handoffs["handoffs"][0]["source_session_id"], parent_id);
    assert_eq!(handoffs["handoffs"][0]["target_session_id"], child_id);

    let parent_messages = request(
        &client,
        reqwest::Method::GET,
        &format!("{base}/api/v1/sessions/{parent_id}/messages"),
        None,
        None,
    )
    .await
    .1;
    assert_eq!(parent_messages["messages"].as_array().unwrap().len(), 2);
    assert!(!parent_messages.to_string().contains("cuemesh-subagents"));

    let _ = stop.send(());
    drop(dir);
}

#[tokio::test]
async fn cursor_is_runtime_only_and_owner_boundary_hides_existing_thread() {
    let (_state, dir, stop, base) = fixture().await;
    let client = reqwest::Client::new();
    let (status, integrations) = request(
        &client,
        reqwest::Method::GET,
        &format!("{base}/api/v1/integrations"),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        integrations["integrations"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["id"] == "cursor")
    );

    let (status, session) = request(
        &client,
        reqwest::Method::POST,
        &format!("{base}/api/v1/sessions"),
        Some(json!({"agent_id":"auroraview", "title":"private AuroraView"})),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let session_id = session["id"].as_str().unwrap().to_owned();

    let (status, created) = request(
        &client,
        reqwest::Method::POST,
        &format!("{base}/api/v1/accounts"),
        Some(json!({"id":"isolated"})),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let isolated_token = created["token"].as_str().unwrap();
    let response = client
        .get(format!("{base}/api/v1/sessions/{session_id}/messages"))
        .bearer_auth(isolated_token)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::NOT_FOUND);

    let response = client
        .delete(format!("{base}/api/v1/sessions/{session_id}"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    let response = client
        .get(format!("{base}/api/v1/sessions/{session_id}/messages"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::NOT_FOUND);

    let _ = stop.send(());
    drop(dir);
}
