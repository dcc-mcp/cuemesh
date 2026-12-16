//! Integration tests for CueMesh's private local Custom Runtime Registry
//! (`/api/v1/custom-runtimes/*`, YAML persistence, hot projection into discovery/agents/runtimes,
//! live protocol probing, and non-destructive bidirectional handshake apply).

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use axum::routing::get;
use axum::Json;
use cuemesh_core::Directory;
use cuemesh_manifest::ManifestSet;
use cuemesh_persist::{SqliteStore, Store};
use cuemesh_server::{router, AppState};
use serde_json::{json, Value};
use std::fs;
use std::sync::Arc;
use tempfile::tempdir;
use tokio::net::TcpListener;
use tower::ServiceExt;

const BASE_TEAM_YAML: &str = r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata:
  name: custom-runtimes-test
agents:
  - id: generalist
    type: claude
    role: general-coder
    tags: [coding]
    entrypoints:
      acp:
        command: ["claude"]
    capabilities:
      sessions: supported
      acp: supported
"#;

async fn build_test_app() -> (axum::Router, tempfile::TempDir, std::path::PathBuf) {
    let dir = tempdir().expect("tempdir");
    let manifest_dir = dir.path().join("manifests");
    let runtimes_dir = dir.path().join("runtimes");
    fs::create_dir_all(&manifest_dir).unwrap();
    fs::write(manifest_dir.join("team.cuemesh.yaml"), BASE_TEAM_YAML).unwrap();

    let set = ManifestSet::load(&manifest_dir).expect("load manifests");
    let db_path = dir.path().join("cuemesh.db");
    let store = Arc::new(SqliteStore::open(&db_path).expect("open sqlite"));
    store.migrate().await.expect("migrate");

    let state = AppState::new(Directory::new(set), store, "local", "127.0.0.1:4318", None)
        .expect("state")
        .with_manifest_directory(manifest_dir)
        .with_runtimes_directory(runtimes_dir.clone());

    (router(state), dir, runtimes_dir)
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

#[tokio::test]
async fn custom_runtimes_crud_yaml_persistence_secret_guard_and_redacted_export() {
    let (app, _dir, runtimes_dir) = build_test_app().await;

    // 1. Plaintext credentials must be rejected before writing anything to disk.
    let (status, _) = send_json(
        &app,
        Method::POST,
        "/api/v1/custom-runtimes",
        Some(json!({
            "id": "bad-gateway",
            "name": "Bad Gateway",
            "kind": "model-api",
            "config": {
                "base_url": "https://api.example.internal/v1",
                "model": "fast-1",
                "api_key": "sk-plaintext-forbidden"
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(!runtimes_dir.join("bad-gateway.yaml").exists());

    // 2. Valid codex-app-server runtime persists cleanly to YAML and projects into discovery.
    let (status, created) = send_json(
        &app,
        Method::POST,
        "/api/v1/custom-runtimes",
        Some(json!({
            "id": "local-codex-box",
            "name": "Local Codex Box",
            "kind": "codex-app-server",
            "direction": "bidirectional",
            "role": "vision-worker",
            "capability_tags": ["vision", "coding"],
            "cua_fallback": {
                "app_exe": "C:\\Users\\alice\\Apps\\Host.exe",
                "title_hint": "Host"
            },
            "config": {
                "binary_path": "C:\\Users\\alice\\engine\\codex.exe",
                "codex_home": "C:\\Users\\alice\\.host\\engine",
                "default_model": "gpt-6.1-terra",
                "watch_config_toml": true
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(created["projected_agent"], json!(true));
    assert!(runtimes_dir.join("local-codex-box.yaml").is_file());

    // 3. Hot projection: `/api/v1/agents`, `/api/v1/runtimes`, and `/api/v1/super/discover` immediately include it.
    let (status, agents_resp) = send_json(&app, Method::GET, "/api/v1/agents", None).await;
    assert_eq!(status, StatusCode::OK);
    let agents = agents_resp["agents"].as_array().expect("agents array");
    assert!(agents.iter().any(|a| a["id"] == "local-codex-box"));

    let (status, rt_diag) = send_json(&app, Method::GET, "/api/v1/runtimes", None).await;
    assert_eq!(status, StatusCode::OK);
    assert!(rt_diag["runtimes"]
        .as_array()
        .expect("runtimes diag array")
        .iter()
        .any(|r| r["agent_id"] == "local-codex-box"));

    let (status, discover) = send_json(&app, Method::GET, "/api/v1/super/discover", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(discover["custom_runtimes"]["count"], json!(1));
    assert!(discover["agents"]
        .as_array()
        .unwrap()
        .iter()
        .any(|a| a["id"] == "local-codex-box"));

    // 4. Redacted export strips OS user home prefix cleanly.
    let (status, exported) = send_json(
        &app,
        Method::GET,
        "/api/v1/custom-runtimes/local-codex-box/export",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        exported["spec"]["config"]["binary_path"],
        json!(r"<USER_HOME>\engine\codex.exe")
    );
    assert_eq!(
        exported["spec"]["cua_fallback"]["app_exe"],
        json!(r"<USER_HOME>\Apps\Host.exe")
    );
    assert!(exported["yaml"].as_str().unwrap().contains("<USER_HOME>"));

    // 5. Disabling via PATCH immediately removes it from `/api/v1/agents` while retaining YAML.
    let (status, patched) = send_json(
        &app,
        Method::PATCH,
        "/api/v1/custom-runtimes/local-codex-box",
        Some(json!({ "enabled": false })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(patched["projected_agent"], json!(false));

    let (status, agents_after) = send_json(&app, Method::GET, "/api/v1/agents", None).await;
    assert_eq!(status, StatusCode::OK);
    assert!(!agents_after["agents"]
        .as_array()
        .unwrap()
        .iter()
        .any(|a| a["id"] == "local-codex-box"));

    // 6. DELETE removes YAML file and entry.
    let (status, deleted) = send_json(
        &app,
        Method::DELETE,
        "/api/v1/custom-runtimes/local-codex-box",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(deleted["deleted"], json!(true));
    assert!(!runtimes_dir.join("local-codex-box.yaml").exists());
}

#[tokio::test]
async fn live_probe_detects_dynamic_codex_proxy_port_and_work_trackers() {
    let (app, dir, _runtimes_dir) = build_test_app().await;

    // Spin up a local listener simulating a desktop host's ephemeral local model proxy.
    let proxy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_addr = proxy_listener.local_addr().unwrap();

    let codex_home = dir.path().join("fake-codex-home");
    fs::create_dir_all(&codex_home).unwrap();
    let fake_bin = dir.path().join("codex-mock.exe");
    fs::write(&fake_bin, b"mock").unwrap();
    fs::write(
        codex_home.join("config.toml"),
        format!(
            "model_provider = \"ephemeral_proxy\"\nmodel = \"gpt-6.1-terra\"\n[model_providers.ephemeral_proxy]\nbase_url = \"http://{}/api/proxy\"\nwire_api = \"responses\"\n",
            proxy_addr
        ),
    )
    .unwrap();

    let (status, _) = send_json(
        &app,
        Method::POST,
        "/api/v1/custom-runtimes",
        Some(json!({
            "id": "ephemeral-codex",
            "name": "Ephemeral Codex",
            "kind": "codex-app-server",
            "config": {
                "binary_path": fake_bin.to_string_lossy(),
                "codex_home": codex_home.to_string_lossy(),
                "watch_config_toml": true
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);

    // While local proxy listener is open -> online + detected_endpoint + detected_models.
    let (status, probe_on) = send_json(
        &app,
        Method::POST,
        "/api/v1/custom-runtimes/ephemeral-codex/probe",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(probe_on["health"]["status"], json!("online"));
    assert_eq!(
        probe_on["health"]["detected_endpoint"],
        json!(format!("http://{}/api/proxy", proxy_addr))
    );
    assert_eq!(
        probe_on["health"]["detected_models"],
        json!(["gpt-6.1-terra"])
    );

    // Drop the local proxy listener -> degraded (binary exists, local proxy port closed).
    drop(proxy_listener);
    let (status, probe_off) = send_json(
        &app,
        Method::POST,
        "/api/v1/custom-runtimes/ephemeral-codex/probe",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(probe_off["health"]["status"], json!("degraded"));
    assert_eq!(
        probe_off["health"]["details"]["endpoint_reachable"],
        json!(false)
    );

    // Spin up a mock HTTP server implementing both DCC-MCP Gateway `/v1/instances` and Kitsu `/api/status`.
    let mock_router = axum::Router::new()
        .route(
            "/v1/instances",
            get(|| async {
                Json(json!({
                    "instances": [
                        { "instance_id": "fpt-1", "dcc_type": "fpt", "status": "online" }
                    ]
                }))
            }),
        )
        .route(
            "/api/status",
            get(|| async { Json(json!({ "status": "ok" })) }),
        );
    let mock_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock_addr = mock_listener.local_addr().unwrap();
    let mock_handle = tokio::spawn(async move {
        let _ = axum::serve(mock_listener, mock_router).await;
    });

    // Register & probe `dcc-mcp-fpt` WorkTracker.
    let (status, _) = send_json(
        &app,
        Method::POST,
        "/api/v1/custom-runtimes",
        Some(json!({
            "id": "studio-fpt",
            "name": "Studio FPT",
            "kind": "work-tracker",
            "config": {
                "driver": "dcc-mcp-fpt",
                "gateway_url": format!("http://{}", mock_addr)
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);

    let (status, fpt_probe) = send_json(
        &app,
        Method::POST,
        "/api/v1/custom-runtimes/studio-fpt/probe",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(fpt_probe["health"]["status"], json!("online"));
    assert_eq!(
        fpt_probe["health"]["details"]["fpt_instance_registered"],
        json!(true)
    );

    // Register & probe `kitsu` WorkTracker.
    let (status, _) = send_json(
        &app,
        Method::POST,
        "/api/v1/custom-runtimes",
        Some(json!({
            "id": "studio-kitsu",
            "name": "Studio Kitsu",
            "kind": "work-tracker",
            "config": {
                "driver": "kitsu",
                "base_url": format!("http://{}", mock_addr)
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);

    let (status, kitsu_probe) = send_json(
        &app,
        Method::POST,
        "/api/v1/custom-runtimes/studio-kitsu/probe",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(kitsu_probe["health"]["status"], json!("online"));
    assert_eq!(kitsu_probe["health"]["details"]["http_status"], json!(200));

    mock_handle.abort();
}

#[tokio::test]
async fn bidirectional_handshake_previews_and_applies_non_destructively_with_backup() {
    let (app, dir, _runtimes_dir) = build_test_app().await;

    let (status, _) = send_json(
        &app,
        Method::POST,
        "/api/v1/custom-runtimes",
        Some(json!({
            "id": "partner-client",
            "name": "Partner Client",
            "kind": "codex-app-server",
            "config": {
                "binary_path": "codex"
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);

    // 1. Preview defaults to codex_toml without touching any file.
    let (status, preview) = send_json(
        &app,
        Method::POST,
        "/api/v1/custom-runtimes/partner-client/handshake",
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(preview["format"], json!("codex_toml"));
    assert_eq!(preview["applied"], json!(false));
    assert!(preview["snippet"]
        .as_str()
        .unwrap()
        .contains("X-CueMesh-Caller\" = \"partner-client\""));

    // 2. Apply to an existing `extensions.toml` preserves existing sections and writes a backup.
    let ext_toml = dir.path().join("extensions.toml");
    fs::write(
        &ext_toml,
        "[mcp_servers.existing]\nurl = \"http://127.0.0.1:9999/mcp\"\n",
    )
    .unwrap();
    let (status, applied_toml) = send_json(
        &app,
        Method::POST,
        "/api/v1/custom-runtimes/partner-client/handshake",
        Some(json!({
            "format": "codex_toml",
            "apply": true,
            "target_path": ext_toml.to_string_lossy()
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(applied_toml["applied"], json!(true));
    let bak_toml = applied_toml["backup_path"].as_str().expect("backup path");
    assert!(std::path::Path::new(bak_toml).is_file());
    let updated_toml = fs::read_to_string(&ext_toml).unwrap();
    assert!(updated_toml.contains("[mcp_servers.existing]"));
    assert!(updated_toml.contains("[mcp_servers.cuemesh]"));
    assert!(updated_toml.contains("http://127.0.0.1:4318/mcp"));

    // 3. Apply `mcp_json` merges into existing `mcp.json` without clobbering other servers.
    let mcp_json = dir.path().join("mcp.json");
    fs::write(
        &mcp_json,
        json!({ "mcpServers": { "other": { "url": "http://localhost:8888/mcp" } } }).to_string(),
    )
    .unwrap();
    let (status, applied_json) = send_json(
        &app,
        Method::POST,
        "/api/v1/custom-runtimes/partner-client/handshake",
        Some(json!({
            "format": "mcp_json",
            "apply": true,
            "target_path": mcp_json.to_string_lossy()
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(applied_json["applied"], json!(true));
    let merged: Value = serde_json::from_str(&fs::read_to_string(&mcp_json).unwrap()).unwrap();
    assert_eq!(
        merged["mcpServers"]["other"]["url"],
        json!("http://localhost:8888/mcp")
    );
    assert_eq!(
        merged["mcpServers"]["cuemesh"]["url"],
        json!("http://127.0.0.1:4318/mcp")
    );
    assert_eq!(
        merged["mcpServers"]["cuemesh"]["headers"]["X-CueMesh-Caller"],
        json!("partner-client")
    );

    // 4. Rejects path traversal in `target_path`.
    let (status, _) = send_json(
        &app,
        Method::POST,
        "/api/v1/custom-runtimes/partner-client/handshake",
        Some(json!({
            "format": "mcp_json",
            "apply": true,
            "target_path": "../escape.json"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}
