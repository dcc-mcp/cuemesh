use super::*;
use axum::{
    body::Body,
    http::HeaderMap,
    response::{IntoResponse, Response},
    routing::get,
};
use cuemesh_persist::{SqliteStore, Store};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

const INSTALL: &str = "mpi_dummy_loopback_fixture";
const OWNER: &str = "owner-dummy-loopback-only";
const ID: &str = "5c1c8300-afa5-49ef-b2c3-341b9edb8d20";
const WORKSPACE: &str = "f7fbd644-9793-4337-a8bc-785aaa4765ce";

#[test]
fn validate_host_bindings_and_issue_references() {
    for origin in [
        "http://multica.example.org",
        "http://localhost",
        "https://u:p@multica.example.org",
        "https://multica.example.org/v2",
        "https://multica.example.org/?q",
        "https://multica.example.org/#token",
        "file:///secret",
    ] {
        assert!(parse_registry(
            &json!([{"id":"multica-ops", "origin":origin,"workspace_id":WORKSPACE}]).to_string()
        )
        .is_err());
    }
    let row = json!({"id":"multica-ops", "origin":"http://[::1]:8080","workspace_id":WORKSPACE});
    assert!(parse_registry(&json!([row, row]).to_string()).is_err());
    assert!(parse_registry(&json!([row]).to_string())
        .unwrap()
        .contains_key("multica-ops"));
    for id in [
        "other",
        "multica-",
        "multica-OPS",
        "multica-ops_1",
        "multica--ops",
    ] {
        assert!(parse_registry(
            &json!([{"id":id,"origin":"https://example.org","workspace_id":WORKSPACE}]).to_string()
        )
        .is_err());
    }
    for issue in [
        "..",
        "MUL-1/other",
        "MUL-1?x",
        "MUL-0",
        "https://example.org",
        "%2F",
    ] {
        assert!(!issue_ref(issue));
    }
    assert!(issue_ref(ID) && issue_ref("MUL-1"));
}

async fn mock(app: Router) -> (Url, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = Url::parse(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
    let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (origin, task)
}

fn binding(url: &Url) -> Binding {
    Binding {
        origin: url.clone(),
        workspace_id: WORKSPACE.parse().unwrap(),
    }
}

fn summary(title: &str, revision: i64) -> Value {
    json!({"id":ID, "workspace_id":WORKSPACE, "identifier":"MUL-1", "title":title,
        "revision":revision, "status":"open", "description":INSTALL, "metadata":{"private":OWNER}})
}

#[tokio::test]
async fn read_only_wire_contract_persists_replay_and_changed_revisions() {
    let requests = Arc::new(AtomicUsize::new(0));
    let calls = requests.clone();
    let (url, task) = mock(Router::new().route(
        "/v1/issues/{issue}",
        get(move |Path(issue): Path<String>, headers: HeaderMap| {
            let n = calls.fetch_add(1, Ordering::SeqCst);
            async move {
                assert!(issue == ID || issue == "MUL-1");
                assert_eq!(headers["authorization"], format!("Bearer {INSTALL}"));
                assert!(!headers.contains_key("x-cuemesh-token"));
                Json(summary(
                    if n < 3 { "Issue one" } else { "Renamed" },
                    if n < 2 { 1 } else { 2 },
                ))
            }
        }),
    ))
    .await;
    let store = SqliteStore::open_memory().unwrap();
    store.migrate().await.unwrap();
    let mut sequences = vec![];
    for issue_ref in ["MUL-1", ID, "MUL-1", ID] {
        let entry = fetch(
            &store,
            "multica-test",
            binding(&url),
            issue_ref,
            INSTALL,
            OWNER,
        )
        .await
        .unwrap();
        assert_eq!(entry.entry.source, "multica.multica-test");
        let serialized = serde_json::to_string(&entry).unwrap();
        assert!(!serialized.contains(INSTALL) && !serialized.contains(OWNER));
        assert!(entry.entry.event_key.contains(WORKSPACE) && entry.entry.event_key.contains(ID));
        sequences.push(entry.seq);
    }
    assert_eq!(requests.load(Ordering::SeqCst), 4);
    assert_eq!(sequences[0], sequences[1]);
    assert!(sequences[1] < sequences[2] && sequences[2] < sequences[3]);
    assert_eq!(
        store.list_feed(None, None, 10).await.unwrap().items.len(),
        3
    );
    task.abort();
}

#[tokio::test]
async fn reject_redirects_secrets_bad_identity_and_oversize_bodies() {
    let visits = Arc::new(AtomicUsize::new(0));
    let counter = visits.clone();
    let redirected = move || async move {
        counter.fetch_add(1, Ordering::SeqCst);
        "unexpected follow"
    };
    let handler = |Path(issue): Path<String>| async move {
        match issue.as_str() {
            "MUL-2" => (
                StatusCode::TEMPORARY_REDIRECT,
                [("location", "/other")],
                OWNER,
            )
                .into_response(),
            "MUL-3" => (StatusCode::FORBIDDEN, INSTALL).into_response(),
            "MUL-4" => {
                let chunk = Ok::<_, std::convert::Infallible>(vec![b'x'; MAX_RESPONSE + 1]);
                Response::new(Body::from_stream(futures_util::stream::iter([chunk])))
            }
            "MUL-5" => Json(summary("Wrong identity", 1)).into_response(),
            "MUL-6" => {
                let mut issue = summary("Foreign issue", 1);
                issue["workspace_id"] = json!("46bb1ebc-359c-4cb7-8be1-dd00da44f6f8");
                issue["identifier"] = json!("MUL-6");
                Json(issue).into_response()
            }
            "MUL-1" => Json(summary(INSTALL, 1)).into_response(),
            _ => StatusCode::NOT_FOUND.into_response(),
        }
    };
    let (url, task) = mock(
        Router::new()
            .route("/v1/issues/{issue}", get(handler))
            .route("/other", get(redirected)),
    )
    .await;
    let store = SqliteStore::open_memory().unwrap();
    store.migrate().await.unwrap();
    for reference in ["MUL-1", "MUL-2", "MUL-3", "MUL-4", "MUL-5", "MUL-6"] {
        let err = fetch(
            &store,
            "multica-test",
            binding(&url),
            reference,
            INSTALL,
            OWNER,
        )
        .await
        .unwrap_err();
        let message = err.to_string();
        assert!(matches!(err, ServerError::BadGateway(_)));
        assert!(![INSTALL, OWNER, url.as_str()]
            .iter()
            .any(|s| message.contains(s)));
    }
    assert_eq!(visits.load(Ordering::SeqCst), 0);
    assert!(store
        .list_feed(None, None, 10)
        .await
        .unwrap()
        .items
        .is_empty());
    task.abort();
}

// Use the real owner middleware and service router without ever configuring an
// installation. Even a trusted local bind may not spend a remote credential.
#[tokio::test]
async fn import_requires_owner_and_does_not_accept_connection_options() {
    use crate::router;
    use axum::http::Request;
    use cuemesh_core::Directory;
    use cuemesh_manifest::ManifestSet;
    use tower::ServiceExt;
    let manifests = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/cuemesh");
    let store = Arc::new(SqliteStore::open_memory().unwrap());
    store.migrate().await.unwrap();
    let state = |token: Option<&str>| {
        AppState::new(
            Directory::new(ManifestSet::load(&manifests).unwrap()),
            store.clone(),
            "local",
            "127.0.0.1:7474",
            token.map(str::to_owned),
        )
        .unwrap()
    };
    let route = "/api/v1/integrations/multica-test/issues/MUL-1/import";
    for (configured, auth, query, body, expected) in [
        (false, None, "", "", StatusCode::UNAUTHORIZED),
        (true, None, "", "", StatusCode::UNAUTHORIZED),
        (true, Some("wrong"), "", "", StatusCode::UNAUTHORIZED),
        (
            true,
            Some(OWNER),
            "?url=http://example.org",
            "",
            StatusCode::BAD_REQUEST,
        ),
        (true, Some(OWNER), "", "{}", StatusCode::PAYLOAD_TOO_LARGE),
    ] {
        let app = router(state(configured.then_some(OWNER)));
        let mut request = Request::post(format!("{route}{query}"));
        if let Some(auth) = auth {
            request = request.header("authorization", format!("Bearer {auth}"));
        }
        let response = app
            .oneshot(request.body(Body::from(body)).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), expected);
    }
    assert!(store
        .list_feed(None, None, 10)
        .await
        .unwrap()
        .items
        .is_empty());
}
