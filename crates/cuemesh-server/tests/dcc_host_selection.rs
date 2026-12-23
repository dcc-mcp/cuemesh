//! Exact local host selection, independent of the user's real DCC registry.
use axum::body::{to_bytes, Body};
use axum::http::{Request, StatusCode};
use axum::routing::get;
use axum::{Json, Router};
use cuemesh_core::Directory;
use cuemesh_manifest::{ManifestSet, TeamManifest};
use cuemesh_persist::{SqliteStore, Store};
use cuemesh_server::{router, AppState};
use serde_json::{json, Value};
use std::sync::Arc;
use tokio::net::TcpListener;
use tower::ServiceExt;

async fn capture(app: &Router, query: &str) -> (StatusCode, Value) {
    let request = Request::get(format!("/api/v1/dcc/context?{query}"))
        .body(Body::empty())
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 8192).await.unwrap();
    (status, serde_json::from_slice(&bytes).unwrap())
}

#[tokio::test]
async fn houdini_context_requires_one_live_local_host_pid() {
    let rows = [
        ("active", "houdini", "127.0.0.1", 17, false),
        ("expired", "houdini", "127.0.0.1", 17, true),
        ("remote", "houdini", "remote.invalid", 17, false),
        ("other", "blender", "127.0.0.1", 17, false),
        ("first", "houdini", "127.0.0.1", 19, false),
        ("second", "houdini", "127.0.0.1", 19, false),
    ];
    let gateway = Router::new().route(
        "/v1/instances",
        get(move || async move {
            let instances = rows.map(|(id, app, host, pid, stale)| {
                json!({
                    "instance_id":id, "dcc_type":app, "host":host, "host_pid":pid, "pid":998,
                    "status":"available", "stale":stale, "documents":["fixture.hip"]
                })
            });
            Json(json!({"instances":instances}))
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move { axum::serve(listener, gateway).await.unwrap() });
    let directory = Directory::new(ManifestSet {
        team: TeamManifest::default(),
        files: vec![],
    });
    let store = Arc::new(SqliteStore::open_memory().unwrap());
    store.migrate().await.unwrap();
    let state = AppState::new(directory, store, "local", "127.0.0.1:0", None)
        .unwrap()
        .with_dcc_mcp_url(url)
        .unwrap();
    let app = router(state);
    let (status, context) = capture(&app, "app=houdini&pid=17").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(context["app"], "houdini");
    assert_eq!(context["attrs"]["pid"], 17);
    assert_eq!(context["attrs"]["gateway_session"], "active");
    assert_eq!(context["attrs"]["dcc_lock"], "active");
    for (query, expected) in [
        ("app=houdini&pid=19", StatusCode::BAD_REQUEST),
        ("app=houdini&pid=0", StatusCode::BAD_REQUEST),
        ("app=houdini&pid=998", StatusCode::NOT_FOUND),
        ("app=maya&pid=17", StatusCode::NOT_FOUND),
        (
            "app=houdini&pid=17&instance_id=active",
            StatusCode::BAD_REQUEST,
        ),
    ] {
        assert_eq!(capture(&app, query).await.0, expected, "{query}");
    }
    task.abort();
}
