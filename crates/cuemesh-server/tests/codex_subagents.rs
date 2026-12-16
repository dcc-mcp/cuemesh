//! Integration tests for Codex-style named subagents (`cuemesh_subagent` MCP tool
//! & `/api/v1/sessions/{id}/subagents/*`), per-subagent model/effort overrides,
//! live `model_verified` receipt verification, interactive follow-ups, and
//! `surface_bridge::open_session_tab` right split-pane dispatching.

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use cuemesh_core::{Directory, EventRecord};
use cuemesh_manifest::profile::resolve_profile;
use cuemesh_manifest::ManifestSet;
use cuemesh_persist::{now, SqliteStore, Store};
use cuemesh_server::{router, AppState};
use serde_json::{json, Value};
use std::fs;
use std::sync::Arc;
use tempfile::tempdir;
use tower::ServiceExt;

const TEAM_YAML: &str = r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata:
  name: codex-subagents-test
agents:
  - id: codex-main
    type: generic
    role: coordinator
    tags: [coding, vision]
    entrypoints:
      acp:
        command: ["codex", "app-server"]
        protocol: codex-app-server
    capabilities:
      sessions: supported
      acp: supported
"#;

async fn build_app() -> (axum::Router, Arc<SqliteStore>, tempfile::TempDir) {
    let dir = tempdir().expect("tempdir");
    let manifest_dir = dir.path().join("manifests");
    let runtimes_dir = dir.path().join("runtimes");
    fs::create_dir_all(&manifest_dir).unwrap();
    fs::write(manifest_dir.join("team.cuemesh.yaml"), TEAM_YAML).unwrap();

    let set = ManifestSet::load(&manifest_dir).expect("load manifests");
    let resolved = resolve_profile("superagent", &set.team.plugins, &[], &[]).expect("profile");
    let db_path = dir.path().join("cuemesh.db");
    let store = Arc::new(SqliteStore::open(&db_path).expect("open sqlite"));
    store.migrate().await.expect("migrate");

    let state = AppState::new(
        Directory::new(set),
        store.clone(),
        "local",
        "127.0.0.1:4318",
        None,
    )
    .expect("state")
    .with_resolved_profile(resolved)
    .with_manifest_directory(manifest_dir)
    .with_runtimes_directory(runtimes_dir);

    (router(state), store, dir)
}

async fn send_json(
    app: &axum::Router,
    method: Method,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder().method(method).uri(uri);
    let req = if let Some(b) = body {
        builder = builder.header("content-type", "application/json");
        builder.body(Body::from(b.to_string())).unwrap()
    } else {
        builder.body(Body::empty()).unwrap()
    };
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
        .await
        .unwrap();
    let val = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, val)
}

async fn call_mcp_tool(app: &axum::Router, name: &str, arguments: Value) -> Value {
    let (status, resp) = send_json(
        app,
        Method::POST,
        "/mcp",
        Some(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": { "name": name, "arguments": arguments }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "mcp call failed: {resp}");
    assert_eq!(
        resp["result"]["isError"].as_bool().unwrap_or(false),
        false,
        "mcp tool error: {resp}"
    );
    let text = resp["result"]["content"][0]["text"]
        .as_str()
        .expect("mcp text content");
    serde_json::from_str(text).expect("mcp json payload")
}

#[tokio::test]
async fn named_subagent_supports_custom_runtime_model_verification_followup_and_split_pane() {
    let (app, store, _dir) = build_app().await;

    // 1. Verify `cuemesh_subagent` is exposed in `--profile superagent`.
    let (status, tools_resp) = send_json(
        &app,
        Method::POST,
        "/mcp",
        Some(json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {} })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let tool_names: Vec<&str> = tools_resp["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|t| t["name"].as_str())
        .collect();
    assert!(
        tool_names.contains(&"cuemesh_subagent"),
        "expected cuemesh_subagent in {tool_names:?}"
    );

    // 2. Register a custom local Codex runtime + a custom Model API runtime.
    let (status, _) = send_json(
        &app,
        Method::POST,
        "/api/v1/custom-runtimes",
        Some(json!({
            "id": "custom-codex-worker",
            "name": "Custom Codex Worker",
            "kind": "codex-app-server",
            "direction": "bidirectional",
            "config": {
                "binary_path": "codex",
                "default_model": "gpt-6.1-terra"
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);

    let (status, _) = send_json(
        &app,
        Method::POST,
        "/api/v1/custom-runtimes",
        Some(json!({
            "id": "custom-model-worker",
            "name": "Custom Model Worker",
            "kind": "model-api",
            "direction": "outbound",
            "config": {
                "base_url": "https://api.example.internal/v1",
                "models": ["fast-reasoner", "vision-pro"],
                "secret_ref": "env:CUSTOM_MODEL_KEY"
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);

    // 3. Spawn named subagent `Laplace` on the custom Codex runtime with explicit model/effort
    //    and `open_in_pane: true` via `cuemesh_subagent`.
    let spawned = call_mcp_tool(
        &app,
        "cuemesh_subagent",
        json!({
            "action": "spawn",
            "label": "Laplace",
            "role": "vision-tester",
            "agent_id": "custom-codex-worker",
            "task": "Verify interactive viewport click sequence with visual inspection.",
            "model": "gpt-6.1-terra",
            "effort": "high",
            "strict_model": true,
            "open_in_pane": true,
            "idempotency_key": "laplace-v1"
        }),
    )
    .await;
    let parent_session_id = spawned["parent_session_id"]
        .as_str()
        .expect("parent_session_id")
        .to_owned();
    let laplace_session_id = spawned["subagent"]["session_id"]
        .as_str()
        .expect("child session_id")
        .to_owned();
    let laplace_run_id = spawned["subagent"]["run_id"]
        .as_str()
        .expect("child run_id")
        .to_owned();
    assert_eq!(spawned["subagent"]["label"], json!("Laplace"));
    assert_eq!(spawned["subagent"]["role"], json!("vision-tester"));
    assert_eq!(spawned["subagent"]["requested_model"], json!("gpt-6.1-terra"));
    assert_eq!(spawned["subagent"]["requested_effort"], json!("high"));
    assert_eq!(spawned["subagent"]["strict_model"], json!(true));
    assert!(spawned["subagent"]["model_verified"].is_null());

    // 4. Verify `surface_bridge` recorded the `open_session_tab` right split-pane dispatch.
    let (status, disp_check) = send_json(
        &app,
        Method::POST,
        "/api/v1/client/actions",
        Some(json!({
            "action": "open_session_tab",
            "params": {
                "session_id": laplace_session_id,
                "label": "Laplace",
                "model": "gpt-6.1-terra",
                "pane": "right"
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(disp_check["event"]["action"], json!("open_session_tab"));
    assert_eq!(disp_check["event"]["params"]["pane"], json!("right"));
    // Sequence must be >= 2 because `open_in_pane: true` already dispatched seq=1.
    assert!(
        disp_check["event"]["seq"].as_u64().unwrap() >= 2,
        "expected open_in_pane to emit seq=1 before manual action: {disp_check}"
    );

    // 5. Simulate Codex emitting `prompt.options.accepted` with provider-prefixed matching model.
    store
        .append_event(&EventRecord {
            id: "evt_laplace_accepted".into(),
            seq: 0,
            session_id: laplace_session_id.clone(),
            event_type: "prompt.options.accepted".into(),
            data: json!({
                "run_id": laplace_run_id,
                "model": "openai/gpt-6.1-terra",
                "effort": "high",
                "provider": "codex-app-server"
            }),
            created_at: now(),
        })
        .await
        .unwrap();

    let (status, inspected) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/sessions/{parent_session_id}/subagents/{laplace_session_id}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        inspected["subagent"]["actual_model"],
        json!("openai/gpt-6.1-terra")
    );
    assert_eq!(inspected["subagent"]["model_verified"], json!(true));

    // 6. Spawn a second named subagent `Maxwell` on the same parent targeting `custom-model-worker`
    //    and simulate a model mismatch receipt -> `model_verified: false`.
    let maxwell = call_mcp_tool(
        &app,
        "cuemesh_subagent",
        json!({
            "action": "spawn",
            "parent_session_id": parent_session_id,
            "label": "Maxwell",
            "role": "reviewer",
            "agent_id": "custom-model-worker",
            "task": "Audit model verification receipt.",
            "model": "vision-pro",
            "effort": "medium"
        }),
    )
    .await;
    let maxwell_session_id = maxwell["subagent"]["session_id"].as_str().unwrap().to_owned();
    let maxwell_run_id = maxwell["subagent"]["run_id"].as_str().unwrap().to_owned();

    store
        .append_event(&EventRecord {
            id: "evt_maxwell_accepted".into(),
            seq: 0,
            session_id: maxwell_session_id.clone(),
            event_type: "prompt.options.accepted".into(),
            data: json!({
                "run_id": maxwell_run_id,
                "model": "fast-reasoner",
                "effort": "medium"
            }),
            created_at: now(),
        })
        .await
        .unwrap();

    let listed = call_mcp_tool(
        &app,
        "cuemesh_subagent",
        json!({
            "action": "list",
            "parent_session_id": parent_session_id
        }),
    )
    .await;
    let children = listed["children"].as_array().expect("children list");
    assert_eq!(children.len(), 2);
    let maxwell_row = children.iter().find(|c| c["label"] == "Maxwell").unwrap();
    assert_eq!(maxwell_row["model_verified"], json!(false));
    assert_eq!(maxwell_row["requested_model"], json!("vision-pro"));
    assert_eq!(maxwell_row["actual_model"], json!("fast-reasoner"));

    // 7. Interactive follow-up to `Laplace` updates active run_id and preserves requested model.
    let (status, followup) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/sessions/{parent_session_id}/subagents/{laplace_session_id}/messages"),
        Some(json!({ "message": "Please also capture the final bounding box coordinates." })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let next_run_id = followup["run_id"].as_str().expect("next run_id");
    assert_ne!(next_run_id, laplace_run_id);
    assert_eq!(followup["subagent"]["requested_model"], json!("gpt-6.1-terra"));

    // 8. Cancel just `Laplace` without affecting `Maxwell`.
    let cancelled = call_mcp_tool(
        &app,
        "cuemesh_subagent",
        json!({
            "action": "cancel",
            "child_session_id": laplace_session_id
        }),
    )
    .await;
    assert_eq!(cancelled["label"], json!("Laplace"));
    assert_eq!(cancelled["cancelled"], json!(true));
}
