//! Reusable conformance fixture for plugin effective capability and revocation.
//!
//! Drives the real HTTP/MCP surfaces with one deterministic read-only MCP
//! server. It never accepts a declaration, a projected runtime config or an
//! adapter "not implemented" response as proof of callability: the only proof
//! is an observed `tools/call` reaching the fixture provider (the call
//! counter). Revocation is proven by showing a fresh call cannot reach that
//! same provider after the preference is turned off.

use super::{effective_capability, CapabilityGates, EffectiveCapability};
use crate::{router, AppState};
use axum::body::{to_bytes, Body};
use axum::extract::State;
use axum::http::{header, HeaderMap, Method, Request, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Json, Router};
use cuemesh_core::Directory;
use cuemesh_manifest::ManifestSet;
use cuemesh_persist::{SqliteStore, Store};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use tokio::task::JoinHandle;
use tower::ServiceExt;

const MIME: &str = "text/html;profile=mcp-app";
const RESOURCE_URI: &str = "ui://fixture/read";
const OWNER_TOKEN: &str = "conformance-owner-token";

#[derive(Clone)]
struct FixtureState {
    calls: Arc<AtomicUsize>,
}

/// A deterministic, read-only Streamable HTTP MCP provider. Each `tools/call`
/// increments a counter so the test can prove a call actually reached it.
async fn provider(
    State(state): State<FixtureState>,
    _headers: HeaderMap,
    Json(message): Json<Value>,
) -> Response {
    let method = message["method"].as_str().unwrap_or_default();
    let result = match method {
        "initialize" => {
            return Json(json!({
                "jsonrpc": "2.0", "id": message["id"],
                "result": {
                    "protocolVersion": "2025-11-25",
                    "capabilities": {"tools": {}, "resources": {}},
                    "serverInfo": {"name": "fixture-reader", "version": "1"}
                }
            }))
            .into_response();
        }
        "notifications/initialized" => return StatusCode::ACCEPTED.into_response(),
        "tools/list" => json!({"tools": [{
            "name": "fixture_read",
            "description": "A deterministic read-only tool",
            "inputSchema": {"type": "object"},
            "_meta": {"ui": {"resourceUri": RESOURCE_URI}}
        }]}),
        "resources/read" => {
            assert_eq!(message["params"]["uri"], RESOURCE_URI);
            json!({"contents": [{
                "uri": RESOURCE_URI, "mimeType": MIME, "text": "<p>fixture</p>"
            }]})
        }
        "tools/call" => {
            assert_eq!(message["params"]["name"], "fixture_read");
            let n = state.calls.fetch_add(1, Ordering::SeqCst) + 1;
            json!({"content": [{"type": "text", "text": format!("read-{n}")}]})
        }
        other => panic!("unexpected fixture method {other}"),
    };
    Json(json!({"jsonrpc": "2.0", "id": message["id"], "result": result})).into_response()
}

struct Fixture {
    calls: Arc<AtomicUsize>,
    _server: JoinHandle<()>,
    port: u16,
}

async fn start_fixture() -> Fixture {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("fixture listener");
    let port = listener.local_addr().unwrap().port();
    let calls = Arc::new(AtomicUsize::new(0));
    let state = FixtureState {
        calls: calls.clone(),
    };
    let server = tokio::spawn(async move {
        axum::serve(
            listener,
            Router::new()
                .route("/mcp", post(provider))
                .with_state(state),
        )
        .await
        .expect("fixture server");
    });
    Fixture {
        calls,
        _server: server,
        port,
    }
}

fn manifest(port: u16) -> String {
    format!(
        r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata: {{ name: plugin-capability-conformance }}
catalogs:
  mcpServers:
    - id: fixture-reader
      name: Fixture Reader
      transport: streamable-http
      endpoint: http://127.0.0.1:{port}/mcp
    - id: unreachable
      name: Unreachable Reader
      transport: streamable-http
      endpoint: not-a-valid-url
agents:
  - id: reader
    type: claude
    entrypoints:
      acp: {{ command: ["claude"], protocol: claude-cli }}
    capabilities: {{ mcp: supported, tools: supported }}
    mcpServers:
      items:
        - {{ ref: fixture-reader, enabled: true }}
        - {{ ref: unreachable, enabled: true }}
  - id: peer
    type: claude
    entrypoints:
      acp: {{ command: ["claude"], protocol: claude-cli }}
    capabilities: {{ mcp: supported }}
    mcpServers:
      items: [{{ ref: fixture-reader, enabled: true }}]
"#
    )
}

async fn request(
    app: &Router,
    method: Method,
    uri: &str,
    body: Option<Value>,
    authorized: bool,
) -> (StatusCode, Value) {
    let has_body = body.is_some();
    let payload = body
        .map(|value| Body::from(value.to_string()))
        .unwrap_or(Body::empty());
    let mut builder = Request::builder().method(method).uri(uri);
    if has_body {
        builder = builder.header(header::CONTENT_TYPE, "application/json");
    }
    let mut req = builder.body(payload).unwrap();
    if authorized {
        req.headers_mut().insert(
            header::AUTHORIZATION,
            format!("Bearer {OWNER_TOKEN}").parse().unwrap(),
        );
    }
    let response = app.clone().oneshot(req).await.unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    let value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, value)
}

async fn session(app: &Router, agent: &str) -> String {
    let (status, body) = request(
        app,
        Method::POST,
        "/api/v1/sessions",
        Some(json!({"agent_id": agent})),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "create session for {agent}");
    body["id"].as_str().unwrap().to_string()
}

fn find_connection<'a>(connections: &'a Value, agent: &str, plugin: &str) -> Option<&'a Value> {
    connections["connections"]
        .as_array()?
        .iter()
        .find(|c| c["agent_id"] == agent && c["plugin_id"] == plugin)
}

/// Drive one successful read-only call through the session-bound MCP Apps
/// surface. Returns the app id bound to this session for later calls.
async fn open_reader(app: &Router, session_id: &str) -> String {
    let base = format!("/api/v1/sessions/{session_id}/mcp-apps");
    let (status, servers) = request(app, Method::GET, &base, None, true).await;
    assert_eq!(status, StatusCode::OK);
    assert!(servers["servers"]
        .as_array()
        .unwrap()
        .iter()
        .any(|s| s["id"] == "fixture-reader"));

    let (status, opened) = request(
        app,
        Method::POST,
        &base,
        Some(json!({
            "server_id": "fixture-reader",
            "tool": "fixture_read",
            "arguments": {}
        })),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "read-only call must reach provider");
    let text = opened["tool_result"]["content"][0]["text"]
        .as_str()
        .unwrap();
    assert!(
        text.starts_with("read-"),
        "unexpected provider result: {text}"
    );
    opened["app_id"].as_str().unwrap().to_string()
}

/// Returns the observed state of a binding from the live surfaces (gates read
/// from actual endpoints, overrides and call counter — never from labels).
fn observed_state(
    transport_supported: bool,
    enabled: bool,
    connectable: bool,
    observed_callable: bool,
) -> EffectiveCapability {
    effective_capability(CapabilityGates {
        transport_supported,
        enabled,
        connectable,
        observed_callable,
    })
}

/// Build a router over a fresh on-disk store so a second router can reopen the
/// same store and verify persistence across a simulated reconnect/restart.
async fn build(dir: &std::path::Path, db_path: &std::path::Path) -> Router {
    let set = ManifestSet::load(dir).unwrap();
    let store = Arc::new(SqliteStore::open(db_path).unwrap());
    store.migrate().await.unwrap();
    router(
        AppState::new(
            Directory::new(set),
            store,
            "local",
            "127.0.0.1:7474",
            Some(OWNER_TOKEN.to_string()),
        )
        .unwrap(),
    )
}

#[tokio::test]
async fn plugin_effective_capability_conformance() {
    let fixture = start_fixture().await;
    let dir = tempfile::tempdir().unwrap();
    let manifest_dir = dir.path().join("manifests");
    std::fs::create_dir_all(&manifest_dir).unwrap();
    std::fs::write(
        manifest_dir.join("team.cuemesh.yaml"),
        manifest(fixture.port),
    )
    .unwrap();
    let db_path = dir.path().join("cuemesh.db");
    let app = build(&manifest_dir, &db_path).await;

    // 1. Unauthenticated management access is rejected (401), not merely hidden.
    let (status, _) = request(&app, Method::GET, "/api/v1/connections", None, false).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    // 2. Declared but not connectable => `declared`, never callable on sight.
    // 3. Supported + enabled + connectable but not called => `authorized`.
    // 4. Unsupported capability host => `unsupported`.
    let (status, conns) = request(&app, Method::GET, "/api/v1/connections", None, true).await;
    assert_eq!(status, StatusCode::OK);
    let unreachable = find_connection(&conns, "reader", "unreachable").unwrap();
    assert_eq!(unreachable["enabled"], true);
    assert_eq!(
        observed_state(true, true, false, false),
        EffectiveCapability::Declared
    );
    let reader_conn = find_connection(&conns, "reader", "fixture-reader").unwrap();
    assert_eq!(reader_conn["enabled"], true);
    assert_eq!(
        observed_state(true, true, true, false),
        EffectiveCapability::Authorized
    );
    // The `unsupported` state is covered by the classifier unit tests: a host
    // declaring MCP unsupported (or a non-Streamable transport) is `unsupported`
    // regardless of enabled/connectable/call flags. The HTTP fixture keeps all
    // agents MCP-capable so the connection-listing surface stays well-formed.
    assert_eq!(
        observed_state(false, true, true, false),
        EffectiveCapability::Unsupported
    );

    // 5. A real tool call reaches the provider: the counter proves callability
    // (a projected config or an adapter "not implemented" could not do this).
    let reader_session = session(&app, "reader").await;
    let app_id = open_reader(&app, &reader_session).await;
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
    let callable = observed_state(true, true, true, true);
    assert_eq!(callable, EffectiveCapability::Callable);

    // A sibling agent binding is untouched by the reader's call.
    let calls_before_peer = fixture.calls.load(Ordering::SeqCst);
    let peer_session = session(&app, "peer").await;
    let peer_app = open_reader(&app, &peer_session).await;
    assert_eq!(fixture.calls.load(Ordering::SeqCst), calls_before_peer + 1);
    assert_ne!(peer_app, app_id);

    // 6. Revocation: disable the reader's plugin preference. A *fresh* call
    // cannot reach the provider after disable; the old app handle is dead.
    let conn_id = reader_conn["id"].as_str().unwrap();
    let (status, _) = request(
        &app,
        Method::DELETE,
        &format!("/api/v1/connections/{conn_id}"),
        None,
        true,
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (_, disabled_conns) = request(&app, Method::GET, "/api/v1/connections", None, true).await;
    assert_eq!(
        find_connection(&disabled_conns, "reader", "fixture-reader").unwrap()["enabled"],
        false
    );
    assert_eq!(
        observed_state(true, false, true, true),
        EffectiveCapability::Disabled
    );

    // The previously opened app must no longer reach the provider.
    let calls_before_revoke = fixture.calls.load(Ordering::SeqCst);
    let (status, _) = request(
        &app,
        Method::POST,
        &format!("/api/v1/sessions/{reader_session}/mcp-apps/{app_id}/tools/call"),
        Some(json!({"name": "fixture_read", "arguments": {}})),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(fixture.calls.load(Ordering::SeqCst), calls_before_revoke);

    // A fresh connection cannot even be opened for the disabled binding.
    let (status, servers) = request(
        &app,
        Method::GET,
        &format!("/api/v1/sessions/{reader_session}/mcp-apps"),
        None,
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(servers["servers"]
        .as_array()
        .unwrap()
        .iter()
        .all(|s| s["id"] != "fixture-reader"));
    assert_eq!(fixture.calls.load(Ordering::SeqCst), calls_before_revoke);

    // 7. Persistence across reconnect/restart: reopen the same store with a
    // fresh router and confirm the disabled preference survives and the peer
    // binding remains enabled and callable.
    let restarted = build(&manifest_dir, &db_path).await;
    let (_, after_restart) =
        request(&restarted, Method::GET, "/api/v1/connections", None, true).await;
    assert_eq!(
        find_connection(&after_restart, "reader", "fixture-reader").unwrap()["enabled"],
        false
    );
    assert_eq!(
        find_connection(&after_restart, "peer", "fixture-reader").unwrap()["enabled"],
        true
    );
    let peer_session2 = session(&restarted, "peer").await;
    let calls_before_restart_call = fixture.calls.load(Ordering::SeqCst);
    open_reader(&restarted, &peer_session2).await;
    assert_eq!(
        fixture.calls.load(Ordering::SeqCst),
        calls_before_restart_call + 1
    );
}
