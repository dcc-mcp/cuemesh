use super::*;
use crate::router;
use axum::body::{to_bytes, Body};
use axum::http::{header, Request, StatusCode};
use axum::Router;
use cuemesh_core::Directory;
use cuemesh_manifest::{ManifestSet, TeamManifest};
use cuemesh_persist::{SqliteStore, Store};
use futures_util::StreamExt;
use serde_json::{json, Value};
use tower::ServiceExt;

const ACTIONS: &str = "/api/v1/client/actions";
const RESULT: &str = "/api/v1/client/actions/result";
const STATE: &str = "/api/v1/client/state";

struct Fixture {
    app: Router,
    bridge: SurfaceBridgeRegistry,
    _home: tempfile::TempDir,
}

struct Window {
    stream: axum::body::BodyDataStream,
    header: Option<HeaderValue>,
}

impl Window {
    async fn next(&mut self) -> Value {
        let data = tokio::time::timeout(Duration::from_secs(2), self.stream.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let frame = std::str::from_utf8(&data).unwrap();
        let data = frame
            .lines()
            .find_map(|line| line.strip_prefix("data:"))
            .unwrap();
        serde_json::from_str(data.trim()).unwrap()
    }
}

impl Fixture {
    async fn new() -> Self {
        let dir = Directory::new(ManifestSet {
            team: TeamManifest::default(),
            files: Vec::new(),
        });
        let store = Arc::new(SqliteStore::open_memory().unwrap());
        store.migrate().await.unwrap();
        let home = tempfile::tempdir().unwrap();
        let state = crate::AppState::new(
            dir,
            store,
            "local",
            "127.0.0.1:0",
            Some("local-fixture".into()),
        )
        .unwrap()
        .with_personal_directory(home.path().join("personal"))
        .with_accounts_directory(home.path().join("accounts"));
        Self {
            bridge: state.surface_bridge.clone(),
            app: router(state),
            _home: home,
        }
    }

    async fn call(
        &self,
        path: &str,
        key: Option<&HeaderValue>,
        body: Option<Value>,
    ) -> axum::response::Response {
        let mut req = Request::builder()
            .uri(path)
            .header(header::AUTHORIZATION, "Bearer local-fixture");
        if let Some(value) = key {
            req = req.header(CONNECTION_HEADER, value);
        }
        let body = match body {
            Some(data) => {
                req = req
                    .method("POST")
                    .header(header::CONTENT_TYPE, "application/json");
                Body::from(serde_json::to_vec(&data).unwrap())
            }
            None => Body::empty(),
        };
        self.app
            .clone()
            .oneshot(req.body(body).unwrap())
            .await
            .unwrap()
    }

    async fn open(&self, query: &str) -> Window {
        let response = self
            .call(&format!("{ACTIONS}/stream?{query}"), None, None)
            .await;
        assert_eq!(response.status(), StatusCode::OK);
        let header = response.headers().get(CONNECTION_HEADER).cloned();
        if query.contains("clientId") {
            assert!(header.is_some());
            assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
        } else {
            assert!(header.is_none());
        }
        Window {
            stream: response.into_body().into_data_stream(),
            header,
        }
    }

    async fn publish(&self, window: &Window, id: &str, session: &str) -> StatusCode {
        let body = json!({
            "clientId":id, "activeAgentId":"lead", "activeSessionId":session,
            "supportedActions":["query_library", "get_appearance"]
        });
        self.call(STATE, window.header.as_ref(), Some(body))
            .await
            .status()
    }

    fn request(&self) -> tokio::task::JoinHandle<Result<SurfaceActionResult, ServerError>> {
        let bridge = self.bridge.clone();
        tokio::spawn(async move {
            bridge
                .dispatch_to_desktop(
                    "lead",
                    "run-1",
                    "session-a",
                    "query_library",
                    json!({"query":"private-output"}),
                )
                .await
        })
    }
}

fn reply(event: &Value) -> Value {
    json!({"actionId":event["id"], "seq":event["seq"], "action":event["action"],
        "ok":true, "result":{"items":[{"id":"private-result"}]}})
}

#[tokio::test]
async fn dispatch_and_receipt_are_confined_to_one_authenticated_stream() {
    let f = Fixture::new().await;
    let mut a = f.open("clientId=a").await;
    let mut b = f.open("clientId=b").await;
    let mut legacy = f.open("after=0").await;
    assert_eq!(f.publish(&a, "a", "session-a").await, StatusCode::OK);
    assert_eq!(f.publish(&b, "b", "session-b").await, StatusCode::OK);
    assert_eq!(
        f.publish(&legacy, "a", "session-a").await,
        StatusCode::FORBIDDEN
    );
    assert_eq!(f.publish(&b, "a", "session-a").await, StatusCode::FORBIDDEN);
    assert!(f.bridge.has_targeted_clients());
    assert_eq!(
        f.bridge
            .targeted_snapshot("lead", Some("session-a"))
            .unwrap()
            .client_id,
        "a"
    );
    assert!(f
        .bridge
        .targeted_snapshot("sibling", Some("session-a"))
        .is_none());

    // Give the replay cursor a nonzero position before the private dispatch.
    let ordinary = json!({"action":"get_appearance","params":{}});
    assert_eq!(
        f.call(ACTIONS, None, Some(ordinary.clone())).await.status(),
        StatusCode::OK
    );
    for window in [&mut a, &mut b, &mut legacy] {
        assert_eq!(window.next().await["seq"], 1);
    }
    let waiter = f.request();
    let request = a.next().await;
    assert_eq!(request["targetClientId"], "a");
    assert_eq!(request["agentId"], "lead");
    assert_eq!(request["runId"], "run-1");
    assert_eq!(request["sessionId"], "session-a");
    assert_eq!(request["params"]["query"], "private-output");
    let mut result = reply(&request);
    for wrong in [None, b.header.as_ref()] {
        assert_eq!(
            f.call(RESULT, wrong, Some(result.clone())).await.status(),
            StatusCode::FORBIDDEN
        );
    }
    result["seq"] = json!(99);
    assert_eq!(
        f.call(RESULT, a.header.as_ref(), Some(result))
            .await
            .status(),
        StatusCode::BAD_REQUEST
    );
    let response = f
        .call(RESULT, a.header.as_ref(), Some(reply(&request)))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let ack = to_bytes(response.into_body(), 512).await.unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&ack).unwrap(),
        json!({"ok":true})
    );
    let receipt = waiter.await.unwrap().unwrap();
    assert_eq!(receipt.result.unwrap()["items"][0]["id"], "private-result");
    assert_eq!(
        f.call(RESULT, a.header.as_ref(), Some(reply(&request)))
            .await
            .status(),
        StatusCode::FORBIDDEN
    );
    let read = format!("{ACTIONS}/{}/result", receipt.action_id);
    assert_eq!(
        f.call(&read, None, None).await.status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        f.call(ACTIONS, None, Some(ordinary)).await.status(),
        StatusCode::OK
    );
    let mut replay = f.open("after=1").await;
    for window in [&mut a, &mut b, &mut legacy, &mut replay] {
        let next = window.next().await;
        assert_eq!(next["seq"], 3);
        assert_eq!(next["action"], "get_appearance");
    }
    assert_eq!(f.bridge.history_snapshot().await.len(), 2);
}

#[tokio::test]
async fn stale_competing_and_unsupported_requests_fail_without_broadcast_fallback() {
    let f = Fixture::new().await;
    assert!(f.request().await.unwrap().is_err());
    let mut a = f.open("clientId=a").await;
    assert!(f.request().await.unwrap().is_err());
    assert_eq!(f.publish(&a, "a", "session-a").await, StatusCode::OK);
    let duplicate = f
        .call(&format!("{ACTIONS}/stream?clientId=a"), None, None)
        .await;
    assert_eq!(duplicate.status(), StatusCode::CONFLICT);
    let b = f.open("clientId=b").await;
    assert_eq!(f.publish(&b, "b", "session-a").await, StatusCode::OK);
    assert!(matches!(
        f.request().await.unwrap(),
        Err(ServerError::Conflict(_))
    ));
    assert_eq!(f.publish(&b, "b", "session-b").await, StatusCode::OK);
    assert!(f
        .bridge
        .dispatch_to_desktop("lead", "run", "session-a", "manage_sidebar", json!({}))
        .await
        .is_err());
    let forged = json!({"action":"query_library","agentId":"lead","runId":"run","sessionId":"session-a","targetClientId":"a","params":{}});
    assert_eq!(
        f.call(ACTIONS, None, Some(forged)).await.status(),
        StatusCode::BAD_REQUEST
    );

    let first = f.request();
    let request = a.next().await;
    assert_eq!(f.publish(&a, "a", "other").await, StatusCode::OK);
    assert!(first.await.unwrap().is_err());
    assert_eq!(
        f.call(RESULT, a.header.as_ref(), Some(reply(&request)))
            .await
            .status(),
        StatusCode::FORBIDDEN
    );

    assert_eq!(f.publish(&a, "a", "session-a").await, StatusCode::OK);
    let second = f.request();
    let request = a.next().await;
    let old_key = a.header.clone();
    drop(a);
    let result = tokio::time::timeout(Duration::from_secs(1), second)
        .await
        .unwrap()
        .unwrap();
    assert!(result.is_err());
    assert!(f.bridge.snapshot().await.is_none());
    let replacement = f.open("clientId=a&after=1").await;
    assert!(f
        .bridge
        .targeted_snapshot("lead", Some("session-a"))
        .is_none());
    assert_ne!(old_key, replacement.header);
    for key in [old_key.as_ref(), replacement.header.as_ref()] {
        assert_eq!(
            f.call(RESULT, key, Some(reply(&request))).await.status(),
            StatusCode::FORBIDDEN
        );
    }
    assert!(f.bridge.history_snapshot().await.is_empty());
}

#[tokio::test]
async fn queued_request_cannot_jump_to_another_window_of_the_same_session() {
    let f = Fixture::new().await;
    let a = f.open("clientId=a").await;
    let mut b = f.open("clientId=b").await;
    assert_eq!(f.publish(&a, "a", "session-a").await, StatusCode::OK);
    {
        let gate = f.bridge.history.lock().await;
        let next = f.publish(&b, "b", "session-a");
        let request = f.bridge.dispatch_to_desktop(
            "lead",
            "previous",
            "session-a",
            "query_library",
            json!({"query":"previous-window"}),
        );
        tokio::pin!(next, request);
        assert!(futures_util::poll!(&mut next).is_pending());
        assert!(futures_util::poll!(&mut request).is_pending());
        drop(a);
        tokio::time::timeout(Duration::from_secs(1), async {
            while f
                .bridge
                .targeted_snapshot("lead", Some("session-a"))
                .is_some()
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        drop(gate);
        assert_eq!(next.await, StatusCode::OK);
        let outcome = tokio::time::timeout(Duration::from_secs(1), request)
            .await
            .unwrap();
        assert!(outcome.is_err());
    }
    let fresh = f.request();
    let event = b.next().await;
    assert_eq!(event["runId"], "run-1");
    assert_eq!(
        f.call(RESULT, b.header.as_ref(), Some(reply(&event)))
            .await
            .status(),
        StatusCode::OK
    );
    assert!(fresh.await.unwrap().unwrap().ok);
}

#[tokio::test(start_paused = true)]
async fn a_cancelled_or_timed_out_caller_withdraws_its_receipt_slot() {
    let f = Fixture::new().await;
    let mut client = f.open("clientId=a").await;
    assert_eq!(f.publish(&client, "a", "session-a").await, StatusCode::OK);
    for cancelled in [true, false] {
        let waiter = f.request();
        let request = client.next().await;
        if cancelled {
            waiter.abort();
            assert!(waiter.await.unwrap_err().is_cancelled());
        } else {
            tokio::time::advance(RESPONSE_DEADLINE).await;
            assert!(waiter.await.unwrap().is_err());
        }
        assert_eq!(
            f.call(RESULT, client.header.as_ref(), Some(reply(&request)))
                .await
                .status(),
            StatusCode::FORBIDDEN
        );
        let clients = f.bridge.clients.0.lock().unwrap();
        assert!(clients.values().all(|client| client.pending.is_empty()));
    }
}
