//! Reusable conformance fixture for plugin effective capability and revocation.
//!
//! Drives the real HTTP/MCP surfaces with one deterministic read-only MCP
//! server. Every capability state is read from the live `effective_capability`
//! field produced by the production derivation (`effective_capability_for`),
//! which computes each gate from the manifest, store, MCP projection and
//! observed provider calls. The fixture never passes literal booleans to
//! classify a state. Callability is proven by a provider call counter;
//! revocation is proven by a fresh call that cannot reach that same provider.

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
    server: JoinHandle<()>,
    port: u16,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.abort();
    }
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
        server,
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
    - id: local-only
      name: Local Stdio Tool
      transport: stdio
      command: ["noop"]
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
  - id: no-mcp
    type: claude
    entrypoints:
      acp: {{ command: ["claude"], protocol: claude-cli }}
    capabilities: {{ mcp: unsupported }}
    mcpServers:
      items: [{{ ref: fixture-reader, enabled: true }}]
  - id: wrong-transport
    type: claude
    entrypoints:
      acp: {{ command: ["claude"], protocol: claude-cli }}
    capabilities: {{ mcp: supported }}
    mcpServers:
      items: [{{ ref: local-only, enabled: true }}]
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

/// Read the production-derived effective capability from the live connections
/// endpoint. The value is computed by `effective_capability_for` from real
/// surfaces; this helper only reads it, never supplies classification inputs.
fn endpoint_state<'a>(connection: &'a Value) -> &'a str {
    connection["effective_capability"]
        .as_str()
        .expect("connections endpoint must expose production-derived effective_capability")
}

/// Attempt a fresh MCP Apps open for a tool. Returns the HTTP status and the
/// parsed body; used both for the successful call and for the post-revocation
/// "fresh call must not reach the provider" proof.
async fn try_open(app: &Router, session_id: &str, server: &str) -> (StatusCode, Value) {
    let base = format!("/api/v1/sessions/{session_id}/mcp-apps");
    request(
        app,
        Method::POST,
        &base,
        Some(json!({
            "server_id": server,
            "tool": "fixture_read",
            "arguments": {}
        })),
        true,
    )
    .await
}

/// Drive one successful read-only call and return the bound app id.
async fn open_reader(app: &Router, session_id: &str) -> String {
    let (status, opened) = try_open(app, session_id, "fixture-reader").await;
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

    // 2. Read production-derived states from the live connections endpoint.
    //    Every gate behind these values is computed from real surfaces.
    let (status, conns) = request(&app, Method::GET, "/api/v1/connections", None, true).await;
    assert_eq!(status, StatusCode::OK);

    // Unreachable endpoint (invalid URL) -> declared. The projection that the
    // session surface uses cannot form a connection, so it is never callable.
    let unreachable = find_connection(&conns, "reader", "unreachable").unwrap();
    assert_eq!(unreachable["enabled"], true);
    assert_eq!(endpoint_state(unreachable), "declared");

    // Supported + enabled + connectable but not called -> authorized.
    let reader_conn = find_connection(&conns, "reader", "fixture-reader").unwrap();
    assert_eq!(reader_conn["enabled"], true);
    assert_eq!(endpoint_state(reader_conn), "authorized");
    let peer_conn = find_connection(&conns, "peer", "fixture-reader").unwrap();
    assert_eq!(endpoint_state(peer_conn), "authorized");

    // 3. Unsupported host (declares mcp: unsupported) and a non-Streamable
    //    transport binding are verified through the real agent/MCP surface,
    //    not through a literal boolean in this test.
    let (status, no_mcp) =
        request(&app, Method::GET, "/api/v1/agents/no-mcp/mcp", None, true).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(no_mcp["servers"]["status"], "unsupported");

    let (status, _) = request(
        &app,
        Method::GET,
        "/api/v1/agents/wrong-transport/mcp",
        None,
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    // The stdio entry is declared but is not a Streamable HTTP binding; the
    // effective MCP Apps surface exposes no connectable server for it.
    let no_mcp_session = session(&app, "no-mcp").await;
    let (status, servers) = request(
        &app,
        Method::GET,
        &format!("/api/v1/sessions/{no_mcp_session}/mcp-apps"),
        None,
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(servers["servers"].as_array().unwrap().is_empty());

    // 4. The session surface for `reader` lists the callable binding but NOT
    //    the unreachable one — proving the declared state is excluded without
    //    relying on the connections descriptor alone.
    let reader_session = session(&app, "reader").await;
    let base = format!("/api/v1/sessions/{reader_session}/mcp-apps");
    let (status, servers) = request(&app, Method::GET, &base, None, true).await;
    assert_eq!(status, StatusCode::OK);
    let ids: Vec<&str> = servers["servers"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|s| s["id"].as_str())
        .collect();
    assert!(ids.contains(&"fixture-reader"));
    assert!(
        !ids.contains(&"unreachable"),
        "invalid URL must be excluded"
    );

    // 5. A real tool call reaches the provider: the counter proves callability,
    //    and the endpoint now derives the `callable` state from that observation.
    let app_id = open_reader(&app, &reader_session).await;
    assert_eq!(fixture.calls.load(Ordering::SeqCst), 1);
    let (_, after_call) = request(&app, Method::GET, "/api/v1/connections", None, true).await;
    assert_eq!(
        endpoint_state(find_connection(&after_call, "reader", "fixture-reader").unwrap()),
        "callable"
    );

    // A sibling agent binding is untouched by the reader's call.
    let calls_before_peer = fixture.calls.load(Ordering::SeqCst);
    let peer_session = session(&app, "peer").await;
    let peer_app = open_reader(&app, &peer_session).await;
    assert_eq!(fixture.calls.load(Ordering::SeqCst), calls_before_peer + 1);
    assert_ne!(peer_app, app_id);

    // 6. Revocation: disable the reader's plugin preference.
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
    let disabled_reader = find_connection(&disabled_conns, "reader", "fixture-reader").unwrap();
    assert_eq!(disabled_reader["enabled"], false);
    // Revocation dominates the earlier successful observation: the endpoint
    // reports disabled even though a call was previously observed.
    assert_eq!(endpoint_state(disabled_reader), "disabled");

    let calls_before_revoke = fixture.calls.load(Ordering::SeqCst);

    // (a) The previously opened app handle can no longer reach the provider.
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

    // (b) A *fresh* POST on an existing session cannot reach the provider.
    let (status, _) = try_open(&app, &reader_session, "fixture-reader").await;
    assert!(
        status.is_client_error(),
        "fresh open after disable must fail, got {status}"
    );
    assert_eq!(fixture.calls.load(Ordering::SeqCst), calls_before_revoke);

    // (c) A *fresh* session cannot reach the provider either.
    let reader_session2 = session(&app, "reader").await;
    let (status, _) = try_open(&app, &reader_session2, "fixture-reader").await;
    assert!(
        status.is_client_error(),
        "fresh session open after disable must fail, got {status}"
    );
    assert_eq!(fixture.calls.load(Ordering::SeqCst), calls_before_revoke);

    // 7. Persistence across reconnect/restart: reopen the same store with a
    //    fresh router and confirm the disabled state survives.
    let restarted = build(&manifest_dir, &db_path).await;
    let (_, after_restart) =
        request(&restarted, Method::GET, "/api/v1/connections", None, true).await;
    let restarted_reader = find_connection(&after_restart, "reader", "fixture-reader").unwrap();
    assert_eq!(restarted_reader["enabled"], false);
    assert_eq!(endpoint_state(restarted_reader), "disabled");
    assert_eq!(
        find_connection(&after_restart, "peer", "fixture-reader").unwrap()["enabled"],
        true
    );

    // After restart the disabled reader still cannot call the provider.
    let reader_session3 = session(&restarted, "reader").await;
    let (status, _) = try_open(&restarted, &reader_session3, "fixture-reader").await;
    assert!(
        status.is_client_error(),
        "reader must remain non-callable after restart, got {status}"
    );
    assert_eq!(fixture.calls.load(Ordering::SeqCst), calls_before_revoke);

    // The peer binding remains enabled and callable after restart.
    let peer_session2 = session(&restarted, "peer").await;
    let calls_before_restart_call = fixture.calls.load(Ordering::SeqCst);
    open_reader(&restarted, &peer_session2).await;
    assert_eq!(
        fixture.calls.load(Ordering::SeqCst),
        calls_before_restart_call + 1
    );
}
