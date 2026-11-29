use super::*;
use axum::body::{to_bytes, Body};
use cuemesh_manifest::ManifestSet;
use cuemesh_persist::SqliteStore;
use tower::ServiceExt;

const URI: &str = "ui://fixture/widget";

async fn fixture(headers: HeaderMap, Json(message): Json<Value>) -> Response {
    let method = message["method"].as_str().unwrap_or_default();
    if method != "initialize" {
        assert_eq!(headers["Mcp-Session-Id"], "fixture-mcp");
        assert_eq!(headers["MCP-Protocol-Version"], VERSION);
    }
    let result = match method {
        "initialize" => {
            assert_eq!(
                message.pointer(
                    "/params/capabilities/extensions/io.modelcontextprotocol~1ui/mimeTypes/0"
                ),
                Some(&json!(MIME))
            );
            return ([("Mcp-Session-Id", "fixture-mcp")], Json(json!({
                "jsonrpc": "2.0", "id": message["id"],
                "result": {"protocolVersion": VERSION, "capabilities":{"tools":{},"resources":{}}, "serverInfo":{"name":"fixture","version":"1"}}
            }))).into_response();
        }
        "notifications/initialized" => return StatusCode::ACCEPTED.into_response(),
        "tools/list" => json!({"tools": [
            {"name":"open","inputSchema":{"type":"object"},"_meta":{"ui":{"resourceUri":URI}}},
            {"name":"refresh","inputSchema":{"type":"object"},"_meta":{"ui":{"visibility":["app"]}}},
            {"name":"model_only","inputSchema":{"type":"object"},"_meta":{"ui":{"visibility":["model"]}}}
        ]}),
        "resources/read" => {
            assert_eq!(message["params"]["uri"], URI);
            json!({"contents":[
                {"uri":"ui://fixture/unrelated","mimeType":MIME,"text":"unrelated"},
                {"uri":URI,"mimeType":MIME,"text":"<p>Scope test</p>","_meta":{"ui":{"csp":{"connectDomains":["https://example.com"]}}}}
            ]})
        }
        "tools/call" => {
            let name = message["params"]["name"].as_str().unwrap();
            assert!(matches!(name, "open" | "refresh"));
            json!({"content":[{"type":"text","text":name}]})
        }
        _ => panic!("unexpected fixture method {method}"),
    };
    let envelope = json!({"jsonrpc":"2.0","id":message["id"],"result":result});
    if method == "tools/list" {
        return (
            [(header::CONTENT_TYPE, "text/event-stream")],
            format!(": keepalive\r\n\r\ndata: {envelope}\r\n\r\n"),
        )
            .into_response();
    }
    Json(envelope).into_response()
}

async fn api(
    router: &Router,
    method: &str,
    path: &str,
    body: Value,
    origin: Option<&str>,
) -> (StatusCode, Value) {
    let mut request = Request::builder()
        .method(method)
        .uri(path)
        .header(header::CONTENT_TYPE, "application/json");
    if let Some(origin) = origin {
        request = request.header(header::ORIGIN, origin);
    }
    let response = router
        .clone()
        .oneshot(request.body(Body::from(body.to_string())).unwrap())
        .await
        .unwrap();
    let status = response.status();
    if status.is_success() && path.contains("/mcp-apps") {
        assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
    }
    let bytes = to_bytes(response.into_body(), MAX_REPLY).await.unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

#[tokio::test]
async fn launches_and_calls_only_from_the_bound_session_and_server() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let remote = tokio::spawn(async move {
        axum::serve(listener, Router::new().route("/mcp", post(fixture)))
            .await
            .unwrap();
    });
    let directory = tempfile::tempdir().unwrap();
    std::fs::write(
        directory.path().join("test.cuemesh.yaml"),
        format!(
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata: {{name: apps-test}}
catalogs:
  mcpServers:
    - id: fixture
      transport: streamable-http
      endpoint: http://127.0.0.1:{port}/mcp
agents:
  - id: qa
    type: generic
    mcpServers:
      items: [{{ref: fixture}}]
"#
        ),
    )
    .unwrap();
    let store = Arc::new(SqliteStore::open_memory().unwrap());
    store.migrate().await.unwrap();
    let router = router(
        AppState::new(
            Directory::new(ManifestSet::load(directory.path()).unwrap()),
            store.clone(),
            "local",
            "127.0.0.1:7474",
            None,
        )
        .unwrap(),
    );

    let (_, first) = api(
        &router,
        "POST",
        "/api/v1/sessions",
        json!({"agent_id":"qa"}),
        None,
    )
    .await;
    let (_, other) = api(
        &router,
        "POST",
        "/api/v1/sessions",
        json!({"agent_id":"qa"}),
        None,
    )
    .await;
    let first = format!(
        "/api/v1/sessions/{}/mcp-apps",
        first["id"].as_str().unwrap()
    );
    let other = format!(
        "/api/v1/sessions/{}/mcp-apps",
        other["id"].as_str().unwrap()
    );
    assert_eq!(
        api(
            &router,
            "GET",
            &first,
            Value::Null,
            Some("https://example.com")
        )
        .await
        .0,
        StatusCode::FORBIDDEN
    );
    let (_, servers) = api(&router, "GET", &first, Value::Null, None).await;
    assert_eq!(servers["servers"][0]["id"], "fixture");
    let (_, apps) = api(
        &router,
        "GET",
        &format!("{first}/servers/fixture"),
        Value::Null,
        None,
    )
    .await;
    assert_eq!(apps["apps"].as_array().unwrap().len(), 1);
    assert_eq!(apps["apps"][0]["resource_uri"], URI);

    let (status, opened) = api(
        &router,
        "POST",
        &first,
        json!({"server_id":"fixture","tool":"open","arguments":{}}),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let app = opened["app_id"].as_str().unwrap();
    assert_eq!(opened["tool_result"]["content"][0]["text"], "open");
    assert_eq!(
        api(
            &router,
            "GET",
            &format!("{other}/{app}/resource"),
            Value::Null,
            None
        )
        .await
        .0,
        StatusCode::NOT_FOUND
    );
    let (_, resource) = api(
        &router,
        "GET",
        &format!("{first}/{app}/resource"),
        Value::Null,
        None,
    )
    .await;
    assert_eq!(
        resource,
        json!({"contents":[{"uri":URI,"mimeType":MIME,"text":"<p>Scope test</p>"}]})
    );
    let call = format!("{first}/{app}/tools/call");
    assert_eq!(
        api(&router, "POST", &call, json!({"name":"model_only"}), None)
            .await
            .0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        api(&router, "POST", &call, json!({"name":"refresh"}), None)
            .await
            .1["content"][0]["text"],
        "refresh"
    );
    store
        .set_plugin_enabled("qa", "fixture", false)
        .await
        .unwrap();
    assert_eq!(
        api(&router, "POST", &call, json!({"name":"refresh"}), None)
            .await
            .0,
        StatusCode::NOT_FOUND
    );
    remote.abort();
}

#[test]
fn consumes_only_complete_matching_sse_events() {
    let mut events = SseEvents::default();
    let data = b"data: {\"jsonrpc\":\"2.0\",\"id\":\"other\",\"result\":{}}\r\n\r\ndata: {\"jsonrpc\":\"2.0\",\"id\":\"target\",\"result\":{\"ok\":true}}\r\n\r\n";
    for count in 1..data.len() {
        assert!(events.result(&data[..count], "target").is_none());
    }
    assert_eq!(
        events.result(data, "target").unwrap().unwrap(),
        json!({"ok":true})
    );
}
