use super::*;
use crate::{context_recall::tests::state, router};
use axum::{
    body::{to_bytes, Body},
    routing::post,
    Json, Router,
};
use http::{Request as Http, StatusCode};
use tower::ServiceExt;

async fn post_json(app: &Router, path: &str, value: Value) -> (StatusCode, Value) {
    let response = app
        .clone()
        .oneshot(
            Http::post(path)
                .header("authorization", "Bearer owner-fixture")
                .header("content-type", "application/json")
                .body(Body::from(value.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let body = to_bytes(response.into_body(), 100_000).await.unwrap();
    (status, serde_json::from_slice(&body).unwrap_or(Value::Null))
}

#[tokio::test]
async fn personal_http_mcp_and_context_share_sources() {
    let temp = tempfile::tempdir().unwrap();
    let state = state().await.with_personal_directory(temp.path().into());
    let app = router(state.clone());
    let path = "/api/v1/personal/maya/memory/records";
    let write = json!({"op":"write","source":"event-1","text":"warm lighting"});
    let (status, receipt) = post_json(&app, path, write.clone()).await;
    assert_eq!(status, StatusCode::OK, "{receipt}");
    assert_eq!(post_json(&app, path, write.clone()).await.1, receipt);
    let id = &receipt["source"];
    let call = json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"memory_records","arguments":{"agent_id":"maya","op":"read","source":id}}});
    let (status, mcp) = post_json(&app, "/mcp", call).await;
    assert_eq!(status, StatusCode::OK);
    assert!(mcp.to_string().contains("warm lighting"), "{mcp}");
    assert_eq!(
        post_json(&app, path, json!({"op":"search","query":"lighting"}))
            .await
            .1["hits"][0]["source"],
        *id
    );
    assert_eq!(
        post_json(&app, path, json!({"op":"forget","source":id}))
            .await
            .0,
        StatusCode::OK
    );
    assert_eq!(post_json(&app, path, write).await.0, StatusCode::CONFLICT);
    assert!(ScopedMemory::agent(&state, "maya")
        .read(id.as_str().unwrap())
        .await
        .unwrap()
        .is_none());
    assert!(execute(
        &state,
        None,
        &http::HeaderMap::new(),
        "maya",
        Request::Read { source: "1".into() }
    )
    .await
    .is_err());
}

#[tokio::test]
async fn private_scopes_race_restart_and_tombstone() {
    let dir = tempfile::tempdir().unwrap();
    let first = state().await.with_personal_directory(dir.path().into());
    let a = ScopedMemory::super_agent(&first, "group-A");
    let b = ScopedMemory::super_agent(&first, "private-A");
    let (one, two) = tokio::join!(a.write("event", "apple"), a.write("event", "apple"));
    one.unwrap();
    two.unwrap();
    assert_eq!(a.search("", 5).await.unwrap().len(), 1);
    assert!(b.read("event").await.unwrap().is_none());
    assert!(a.write("event", "changed").await.is_err());
    let second = state().await.with_personal_directory(dir.path().into());
    let restarted = ScopedMemory::super_agent(&second, "group-A");
    assert_eq!(
        restarted.read("event").await.unwrap().unwrap().text,
        "apple"
    );
    restarted.forget("event").await.unwrap();
    assert!(a.write("event", "apple").await.is_err());
    assert!(a.search("", 5).await.unwrap().is_empty());
    b.forget("late").await.unwrap();
    assert!(b.write("late", "apple").await.is_err());
}

#[tokio::test]
async fn bridge_verifies_scope_content_egress_and_revocation() {
    use std::sync::{Arc, Mutex};
    let dir = tempfile::tempdir().unwrap();
    let state = state().await.with_personal_directory(dir.path().into());
    state
        .account_secrets
        .write()
        .unwrap()
        .insert("BRIDGE_TEST".into(), "fixture".into());
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = socket.local_addr().unwrap().port();
    let path = dir.path().join(".memory-bindings.json");
    let mut config = json!([{"kind":"agent","scope":"maya","port":port,"instance":"fake","token_env":"BRIDGE_TEST",
        "capabilities":["write","read","forget","search"],"allow":["write","read","search","forget"],"allow_egress":false}]);
    let configure = |v: &Value| std::fs::write(&path, serde_json::to_vec(v).unwrap()).unwrap();
    configure(&config);
    assert!(ScopedMemory::agent(&state, "maya")
        .write("key", "apple")
        .await
        .is_err());
    config[0]["allow_egress"] = json!(true);
    configure(&config);
    let stored = Arc::new(Mutex::new(Value::Null));
    let server=Router::new().route("/v1/memory",post(move|headers:http::HeaderMap,Json(v):Json<Value>|{
        let stored=stored.clone();
        async move{
            assert_eq!(headers["authorization"],"Bearer fixture");
            let mut saved=stored.lock().unwrap();
            let hits=match v["op"].as_str().unwrap(){
                "write"=>{assert!(saved.is_null());*saved=v["args"].clone();json!([])},
                "forget"=>return Err(StatusCode::BAD_GATEWAY),
                "read"=>json!([*saved]),
                _=>json!([{"id":"unrelated","text":"private"},{"id":saved["id"],"text":"forgery"},*saved])
            };
            Ok(Json(json!({"scope":v["scope"],"instance":v["instance"],"ok":true,"hits":hits})))
        }
    }));
    let task = tokio::spawn(async move { axum::serve(socket, server).await.unwrap() });
    let provider = ScopedMemory::agent(&state, "maya");
    let id = provider.retain("key", "apple").await.unwrap();
    assert_eq!(provider.retain("key", "apple").await.unwrap(), id);
    let hits = provider.search("apple", 8).await.unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].source, id);
    assert_eq!(provider.read(&id).await.unwrap().unwrap().text, "apple");
    let app = router(state.clone());
    let response = app
        .oneshot(
            Http::get("/api/v1/contexts/search?scope=memory&clientId=maya&q=apple")
                .header("authorization", "Bearer owner-fixture")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let body = to_bytes(response.into_body(), 100_000).await.unwrap();
    let result: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(result["items"][0]["reference"]["recordId"], id, "{result}");
    assert!(provider.forget(&id).await.is_err());
    assert!(provider.search("apple", 8).await.unwrap().is_empty());
    assert!(provider.read(&id).await.unwrap().is_none());
    assert!(provider.retain("key", "apple").await.is_err());
    config[0]["allow"] = json!(["read"]);
    configure(&config);
    assert!(matches!(
        ScopedMemory::agent(&state, "maya")
            .search("private", 5)
            .await,
        Err(ServerError::Forbidden)
    ));
    configure(&json!([]));
    assert!(ScopedMemory::agent(&state, "maya")
        .retain("key", "apple")
        .await
        .is_err());
    task.abort();
}
