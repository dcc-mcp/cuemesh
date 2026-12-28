//! Run the real live-call router against an in-memory task store and a loopback registry.
use super::*;
use axum::routing::get;
use std::sync::atomic::{AtomicU32, Ordering};

mod launch;
mod lifecycle;

const BOUND: &str = "/api/v1/live/dcc-sessions";

pub(super) struct Transcripts {
    pub(super) inner: Arc<StubBackend>,
    pub(super) input: Mutex<Option<mpsc::UnboundedReceiver<String>>>,
}

impl LiveCallBackend for Transcripts {
    fn negotiate<'a>(
        &'a self,
        req: NegotiateRequest,
    ) -> Pin<Box<dyn Future<Output = Result<NegotiatedUpstream, LiveCallError>> + Send + 'a>> {
        Box::pin(async move {
            let mut ready = self.inner.negotiate(req).await?;
            ready.server_utterances = self.input.lock().await.take();
            Ok(ready)
        })
    }
}

pub(super) async fn request(
    state: &AppState,
    method: &str,
    path: &str,
    data: Value,
) -> (StatusCode, Value) {
    let response = router(state.clone())
        .oneshot(
            Request::builder()
                .method(method)
                .uri(path)
                .header("content-type", "application/json")
                .body(Body::from(data.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 65536)
        .await
        .unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

async fn registry(state: &mut AppState) -> (Arc<AtomicU32>, tokio::task::JoinHandle<()>) {
    let pid = Arc::new(AtomicU32::new(712));
    let service = pid.clone();
    let app = axum::Router::new().route(
        "/v1/instances",
        get(move || {
            let current = service.load(Ordering::SeqCst);
            async move {
                Json(json!({"instances": [{
                    "instance_id": "first", "instance_short": "left", "host_pid": 610,
                    "host":"127.0.0.1", "dcc_type":"blender", "stale":false, "status":"available"
                }, {
                    "instance_id": "second", "instance_short": "right", "host_pid": current,
                    "host":"127.0.0.1", "dcc_type":"blender", "stale":false, "status":"available"
                }]}))
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    state.dcc_mcp_adapter = Arc::new(DccMcpAdapter::new(&url).unwrap());
    let worker = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (pid, worker)
}

fn offer(session: &str) -> Value {
    json!({
        "sdp":"v=0\r\n", "agentId":"voxy", "sessionId":session,
        "permissionMode":"read-only",
        "dccTarget":{"app":"blender","instanceId":"second","pid":712}
    })
}

#[tokio::test]
async fn a_bound_offer_requires_the_exact_host_before_replacing_a_call() {
    let (backend, _, stopped) = StubBackend::ok("v=0\r\n");
    let mut state = test_state(backend).await;
    let (_pid, worker) = registry(&mut state).await;
    let room = open_session_for_agent(&state, "voxy").await.unwrap().id;
    let (status, started) = request(&state, "POST", BOUND, offer(&room)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(started["dccTarget"], offer(&room)["dccTarget"]);
    let mut replacement = offer(&room);
    replacement["replaceExisting"] = json!(true);
    for invalid in [
        Value::Null,
        json!({"app":"blender","instanceId":"second","pid":0}),
        json!({"app":"maya","instanceId":"second","pid":712}),
        json!({"app":"blender","instanceId":"second","pid":610}),
        json!({"app":"blender","instanceId":"missing","pid":712}),
        json!({"app":"blender","instanceId":"second","pid":712,"url":"untrusted"}),
    ] {
        replacement["dccTarget"] = invalid;
        let (status, _) = request(&state, "POST", BOUND, replacement.clone()).await;
        assert!(status.is_client_error());
        assert!(!stopped.load(Ordering::SeqCst));
    }
    replacement.as_object_mut().unwrap().remove("dccTarget");
    assert!(request(&state, "POST", BOUND, replacement)
        .await
        .0
        .is_client_error());
    let path = format!(
        "/api/v1/live/sessions/{}",
        started["callId"].as_str().unwrap()
    );
    let (status, current) = request(&state, "GET", &path, Value::Null).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(current["dccTarget"], started["dccTarget"]);
    assert_eq!(current["sessionId"], room);
    assert!(state.store.list_tasks().await.unwrap().is_empty());
    request(&state, "DELETE", &path, Value::Null).await;
    assert!(stopped.load(Ordering::SeqCst));
    worker.abort();
}

#[tokio::test]
async fn both_transcript_sources_keep_the_pin_and_refuse_a_replacement() {
    let (inner, _, _) = StubBackend::ok("v=0\r\n");
    let (tx, rx) = mpsc::unbounded_channel();
    let mut state = test_state(Arc::new(Transcripts {
        inner,
        input: Mutex::new(Some(rx)),
    }))
    .await;
    let (pid, worker) = registry(&mut state).await;
    let room = open_session_for_agent(&state, "voxy").await.unwrap().id;
    let (status, call) = request(&state, "POST", BOUND, offer(&room)).await;
    assert_eq!(status, StatusCode::OK);
    let id = call["callId"].as_str().unwrap();
    let path = format!("/api/v1/live/sessions/{id}");
    let input = format!("{path}/utterances");
    let first = json!({"text":"read the scene","utteranceId":"one","final":true});
    let (status, original) = request(&state, "POST", &input, first.clone()).await;
    assert_eq!(status, StatusCode::ACCEPTED);
    tx.send("read the selection".into()).unwrap();
    let tasks = tokio::time::timeout(std::time::Duration::from_secs(4), async {
        loop {
            let tasks = state.store.list_tasks().await.unwrap();
            if tasks.len() >= 2 {
                break tasks;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(tasks.len(), 2);
    for task in tasks {
        let ctx = task.context.unwrap();
        assert_eq!(task.session_id.as_deref(), Some(room.as_str()));
        assert_eq!(task.source, "live");
        assert_eq!(ctx["kind"], "dcc");
        assert_eq!(ctx["app"], "blender");
        assert_eq!(ctx["attrs"]["gateway_session"], "second");
        assert_eq!(ctx["attrs"]["dcc_lock"], "second");
        assert_eq!(ctx["attrs"]["pid"], 712);
        assert_eq!(ctx["attrs"]["input_modality"], "voice_live_call");
        assert_eq!(ctx["attrs"]["call_id"], id);
    }
    pid.store(713, Ordering::SeqCst);
    let (_, duplicate) = request(&state, "POST", &input, first).await;
    assert_eq!(duplicate["runId"], original["runId"]);
    let (status, refusal) = request(
        &state,
        "POST",
        &input,
        json!({"text":"new scene","utteranceId":"two"}),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(refusal["code"], "dcc_target_changed");
    tx.send("not for the replacement".into()).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(4), async {
        loop {
            let (_, current) = request(&state, "GET", &path, Value::Null).await;
            if current["recentEvents"].as_array().unwrap().iter().any(|e| {
                e["event"] == "live.transcript.rejected"
                    && e["data"]["code"] == "dcc_target_changed"
                    && e["data"]["source"] == "server"
            }) {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(state.store.list_tasks().await.unwrap().len(), 2);
    let (status, stop) = request(&state, "POST", &format!("{path}/interrupt"), json!({})).await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(stop["interrupted"], true);
    request(&state, "DELETE", &path, Value::Null).await;
    worker.abort();
}
