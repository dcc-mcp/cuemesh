//! Exercise the shipping HTTP adapter, not a replacement LiveCallBackend.
//! This peer controls signaling and acknowledgements. It never captures,
//! encodes, transmits or decodes media.
use super::*;
use axum::extract::State;
use axum::http::HeaderMap;
use std::net::SocketAddr;
use tokio::sync::Notify;

#[derive(Clone, Copy)]
enum Behavior {
    Accept,
    Stall(&'static str),
    HoldOffer,
    WrongMapping,
    Redirect,
    TooLarge,
    ProviderError,
}

#[derive(Clone)]
struct Peer {
    behavior: Behavior,
    observed: mpsc::UnboundedSender<(String, String)>,
    release: Arc<Notify>,
}

async fn exchange(
    State(peer): State<Peer>,
    Path(resource): Path<String>,
    Query(query): Query<HashMap<String, String>>,
    headers: HeaderMap,
    body: String,
) -> Response {
    let valid = headers.get("content-type").and_then(|v| v.to_str().ok())
        == Some("application/sdp")
        && !headers.contains_key("authorization")
        && !headers.contains_key("cookie")
        && query == HashMap::from([("model".into(), "controlled-v1".into())])
        && body == OFFER_SDP_H264;
    let observation = if valid {
        "offer"
    } else {
        "unexpected signaling data"
    };
    let _ = peer.observed.send((resource, observation.into()));
    let sdp = match peer.behavior {
        Behavior::HoldOffer => {
            peer.release.notified().await;
            ANSWER_SDP_H264_RECV.to_owned()
        }
        Behavior::WrongMapping => ANSWER_SDP_H264_RECV.replace("96", "115"),
        Behavior::Redirect => {
            return (
                StatusCode::TEMPORARY_REDIRECT,
                [("Location", "/v1/webrtc/calls/unexpected")],
            )
                .into_response()
        }
        Behavior::ProviderError => {
            return (StatusCode::BAD_REQUEST, "a=ice-pwd:synthetic-peer-error").into_response()
        }
        Behavior::TooLarge => format!("{ANSWER_SDP_H264_RECV}a={}", "x".repeat(65_536)),
        Behavior::Accept | Behavior::Stall(_) => ANSWER_SDP_H264_RECV.to_owned(),
    };
    (
        StatusCode::CREATED,
        [("Content-Type", "application/sdp")],
        sdp,
    )
        .into_response()
}

async fn change(
    State(peer): State<Peer>,
    Path(resource): Path<String>,
    Json(body): Json<Value>,
) -> StatusCode {
    let action = if body == json!({"video":"pause"}) {
        "pause"
    } else if body == json!({"video":"stop"}) {
        "stop"
    } else {
        "unexpected video command"
    };
    let _ = peer.observed.send((resource, action.into()));
    if matches!(peer.behavior, Behavior::Stall(blocked) if blocked == action) {
        peer.release.notified().await;
    }
    StatusCode::NO_CONTENT
}

async fn hangup(State(peer): State<Peer>, Path(resource): Path<String>) -> StatusCode {
    let _ = peer.observed.send((resource, "hangup".into()));
    StatusCode::NO_CONTENT
}

struct Listener {
    address: SocketAddr,
    observed: mpsc::UnboundedReceiver<(String, String)>,
    release: Arc<Notify>,
    server: tokio::task::JoinHandle<()>,
}

impl Drop for Listener {
    fn drop(&mut self) {
        self.release.notify_waiters();
        self.server.abort();
    }
}

impl Listener {
    async fn start(behavior: Behavior) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let release = Arc::new(Notify::new());
        let (tx, observed) = mpsc::unbounded_channel();
        let app = Router::new()
            .route(
                "/v1/webrtc/calls/{resource}",
                axum::routing::put(exchange).patch(change).delete(hangup),
            )
            .with_state(Peer {
                behavior,
                observed: tx,
                release: release.clone(),
            });
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Self {
            address,
            observed,
            release,
            server,
        }
    }

    async fn expect(&mut self, action: &str) -> String {
        let (resource, actual) = timeout(Duration::from_secs(4), self.observed.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(actual, action);
        assert!(Uuid::parse_str(&resource).is_ok());
        resource
    }

    async fn state(&self) -> AppState {
        test_state(Arc::new(DefaultLiveCallBackend::default()))
            .await
            .with_verified_local_webrtc(self.address, "controlled-v1", limits())
            .unwrap()
    }
}

fn limits() -> video::LiveVideoLimits {
    load_caps_profile("local_webrtc_h264").unwrap().capabilities[0]
        .limits
        .clone()
        .unwrap()
}

fn offer() -> Value {
    let requests: Value = serde_json::from_str(REQ_FIXTURE).unwrap();
    requests["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|case| case["id"] == "local_webrtc_h264_offer")
        .unwrap()["request"]
        .clone()
}

fn command(action: &str) -> Value {
    json!({"liveVideo":{"version":1, "action":action, "shareId":"share_win_01", "generation":1}})
}

#[tokio::test]
async fn explicit_loopback_peer_negotiates_both_routes_and_acknowledges_stop() {
    let mut peer = Listener::start(Behavior::Accept).await;
    let mut state = peer.state().await;
    let registry = start_dcc_registry(&mut state).await;
    let app = router(state.clone());
    let (_, config, _) = send_json(&app, "GET", "/api/v1/live/config", None).await;
    let caps = config["liveVideoV1"]["capabilities"].as_array().unwrap();
    let verified: Vec<_> = caps.iter().filter(|c| c["verified"] == true).collect();
    assert_eq!(verified.len(), 1);
    let registered = load_caps_profile("local_webrtc_h264").unwrap();
    assert_eq!(*verified[0], json!(registered.capabilities[0]));
    let answers: Value = serde_json::from_str(ANS_FIXTURE).unwrap();
    let profile = &answers["answers"]["local_webrtc_h264"];
    assert_eq!(profile["sdp"], ANSWER_SDP_H264_RECV);
    for route in ["/api/v1/live/sessions", "/api/v1/live/dcc-sessions"] {
        let mut request = offer();
        if route.ends_with("/dcc-sessions") {
            request["dccTarget"] = json!({"app":"blender","instanceId":"second","pid":712});
        }
        let (status, answer, raw) = send_json(&app, "POST", route, Some(request)).await;
        assert_eq!(status, StatusCode::OK);
        let resource = peer.expect("offer").await;
        assert!(!raw.contains(&resource));
        assert_eq!(answer["sdp"], ANSWER_SDP_H264_RECV);
        assert_eq!(answer["provider"], "local-webrtc");
        assert_eq!(answer["liveVideo"]["limits"], verified[0]["limits"]);
        assert_eq!(answer["liveVideo"]["callId"], answer["callId"]);
        let mut expected = profile["clientReceipt"].clone();
        for dynamic in ["callId", "negotiatedAtMs", "expiresAtMs"] {
            expected[dynamic] = answer["liveVideo"][dynamic].clone();
        }
        assert_eq!(answer["liveVideo"], expected);
        let path = format!(
            "/api/v1/live/sessions/{}",
            answer["callId"].as_str().unwrap()
        );
        let (_, view, raw) = send_json(&app, "GET", &path, None).await;
        assert!(!raw.contains(&resource) && !raw.contains("m=video"));
        let event = &view["recentEvents"][1];
        assert_eq!(event["event"], "live.video.negotiated");
        assert_eq!(event["data"]["sessionId"], answer["sessionId"]);
        assert_eq!(event["data"]["voiceModel"], answer["voiceModel"]);
        assert!(event["data"]["signalingDurationMs"].is_u64());
        for action in ["pause", "stop"] {
            let (status, result, _) = send_json(&app, "PATCH", &path, Some(command(action))).await;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(result["liveVideo"]["ackMode"], "peer_ack");
            assert_eq!(peer.expect(action).await, resource);
        }
        let (_, duplicate, _) = send_json(&app, "PATCH", &path, Some(command("stop"))).await;
        assert_eq!(duplicate["liveVideo"]["duplicate"], true);
        assert_eq!(
            send_json(&app, "DELETE", &path, None).await.0,
            StatusCode::OK
        );
        assert_eq!(peer.expect("hangup").await, resource);
    }
    assert!(state.store.list_tasks().await.unwrap().is_empty());
    registry.abort();
}

#[tokio::test]
async fn a_cancelled_pause_still_publishes_the_transition_once() {
    let mut peer = Listener::start(Behavior::Stall("pause")).await;
    let state = peer.state().await;
    let app = router(state.clone());
    let (_, answer, _) = send_json(&app, "POST", "/api/v1/live/sessions", Some(offer())).await;
    let resource = peer.expect("offer").await;
    let id = answer["callId"].as_str().unwrap();
    let path = format!("/api/v1/live/sessions/{id}");
    let call = state.live_calls.calls.lock().await[id].clone();
    let mut events = call.events_tx.subscribe();
    let patch = {
        let app = app.clone();
        let path = path.clone();
        tokio::spawn(async move { send_json(&app, "PATCH", &path, Some(command("pause"))).await })
    };
    assert_eq!(peer.expect("pause").await, resource);
    patch.abort();
    let _ = patch.await;
    peer.release.notify_one();
    let paused = timeout(Duration::from_secs(3), events.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(paused.event, "live.video.paused");
    let (_, duplicate, _) = send_json(&app, "PATCH", &path, Some(command("pause"))).await;
    assert_eq!(duplicate["liveVideo"]["duplicate"], true);
    assert!(events.try_recv().is_err());
    assert_eq!(
        send_json(&app, "DELETE", &path, None).await.0,
        StatusCode::OK
    );
    assert_eq!(peer.expect("stop").await, resource);
    assert_eq!(peer.expect("hangup").await, resource);
}

#[tokio::test]
async fn congested_peer_cannot_delay_local_fencing_or_reorder_hangup() {
    let mut peer = Listener::start(Behavior::Stall("stop")).await;
    let state = peer.state().await;
    let app = router(state.clone());
    let (_, answer, _) = send_json(&app, "POST", "/api/v1/live/sessions", Some(offer())).await;
    let resource = peer.expect("offer").await;
    let id = answer["callId"].as_str().unwrap();
    let path = format!("/api/v1/live/sessions/{id}");
    let call = state.live_calls.calls.lock().await[id].clone();
    let mut events = call.events_tx.subscribe();
    let patch = {
        let app = app.clone();
        let path = path.clone();
        tokio::spawn(async move { send_json(&app, "PATCH", &path, Some(command("revoke"))).await })
    };
    assert_eq!(peer.expect("stop").await, resource);
    // The peer has read the request but has no permit to return a response.
    let (_, view, _) = send_json(&app, "GET", &path, None).await;
    assert_eq!(view["liveVideo"]["state"], "stopped");
    let (_, duplicate, _) = send_json(&app, "PATCH", &path, Some(command("stop"))).await;
    assert_eq!(duplicate["liveVideo"]["ignored"], true);
    // A client going away mid-stop must not swallow the SSE acknowledgement.
    patch.abort();
    let _ = patch.await;
    let (status, _, _) = timeout(
        Duration::from_secs(4),
        send_json(&app, "DELETE", &path, None),
    )
    .await
    .unwrap();
    assert_eq!(status, StatusCode::OK);
    assert_eq!(peer.expect("hangup").await, resource);
    let stopped = events.try_recv().unwrap();
    assert_eq!(stopped.event, "live.video.stopped");
    assert_eq!(stopped.data["ackMode"], "local_fenced");
    assert_eq!(stopped.data["reason"], "revoked");
    assert_eq!(stopped.data["generationInvalidated"], true);
    let closed = events.try_recv().unwrap();
    assert_eq!(closed.event, "live.closed");
    assert_eq!(closed.seq, stopped.seq + 1);
    assert!(events.try_recv().is_err());
    assert!(state.store.list_tasks().await.unwrap().is_empty());
}

#[tokio::test]
async fn rejected_or_invalid_signaling_releases_the_peer_and_redacts_errors() {
    for behavior in [
        Behavior::WrongMapping,
        Behavior::TooLarge,
        Behavior::Redirect,
        Behavior::ProviderError,
    ] {
        let mut peer = Listener::start(behavior).await;
        let state = peer.state().await;
        let app = router(state.clone());
        let (status, body, raw) =
            send_json(&app, "POST", "/api/v1/live/sessions", Some(offer())).await;
        let resource = peer.expect("offer").await;
        assert_eq!(peer.expect("hangup").await, resource);
        if matches!(behavior, Behavior::WrongMapping) {
            assert_eq!(status, StatusCode::CONFLICT);
            assert_eq!(body["code"], "live_video_codec_mismatch");
        } else {
            assert_eq!(status, StatusCode::BAD_GATEWAY);
            assert_eq!(body["code"], "upstream_error");
        }
        assert!(body.get("liveVideo").is_none());
        for marker in ["ice-pwd", "synthetic-peer-error", "m=video", &resource] {
            assert!(!raw.contains(marker));
        }
        assert!(state.live_calls.active_session_ids().await.is_empty());
    }
}

#[tokio::test]
async fn a_second_handshake_cannot_reuse_an_inflight_session_binding() {
    let mut peer = Listener::start(Behavior::HoldOffer).await;
    let state = peer.state().await;
    let session = open_session_for_agent(&state, "voxy").await.unwrap();
    let app = router(state.clone());
    let mut request = offer();
    request["sessionId"] = json!(session.id);
    let first = {
        let app = app.clone();
        let request = request.clone();
        tokio::spawn(async move {
            send_json(&app, "POST", "/api/v1/live/sessions", Some(request)).await
        })
    };
    let resource = peer.expect("offer").await;
    request["replaceExisting"] = json!(true);
    let (status, body, _) =
        send_json(&app, "POST", "/api/v1/live/sessions", Some(request.clone())).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["code"], "call_in_progress");
    peer.release.notify_one();
    let (status, answer, _) = first.await.unwrap();
    assert_eq!(status, StatusCode::OK);
    let (_, body, _) = send_json(&app, "POST", "/api/v1/live/sessions", Some(request)).await;
    assert_eq!(body["code"], "live_video_binding_expired");
    let path = format!(
        "/api/v1/live/sessions/{}",
        answer["callId"].as_str().unwrap()
    );
    assert_eq!(
        send_json(&app, "DELETE", &path, None).await.0,
        StatusCode::OK
    );
    assert_eq!(peer.expect("stop").await, resource);
    assert_eq!(peer.expect("hangup").await, resource);
}

#[tokio::test]
async fn the_share_deadline_also_bounds_inflight_signaling() {
    let mut peer = Listener::start(Behavior::HoldOffer).await;
    let state = peer.state().await;
    let app = router(state.clone());
    let mut request = offer();
    request["liveVideo"]["expiresAtMs"] = json!(Utc::now().timestamp_millis() + 5_000);
    let pending = tokio::spawn(async move {
        send_json(&app, "POST", "/api/v1/live/sessions", Some(request)).await
    });
    let resource = peer.expect("offer").await;
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(6)).await;
    tokio::time::resume();
    let (status, response, _) = pending.await.unwrap();
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(response["code"], "live_video_binding_expired");
    assert_eq!(peer.expect("hangup").await, resource);
    assert!(state.live_calls.active_session_ids().await.is_empty());
}

#[tokio::test]
async fn no_untrusted_endpoint_or_implicit_provider_selection() {
    let state = test_state(Arc::new(DefaultLiveCallBackend::default())).await;
    assert!(state
        .with_verified_local_webrtc("192.0.2.1:1".parse().unwrap(), "local", limits())
        .is_err());
    let mut peer = Listener::start(Behavior::Accept).await;
    let app = router(peer.state().await);
    for (field, value, code) in [
        ("provider", "auto", "live_video_provider_required"),
        ("provider", "openai", "live_video_unsupported"),
        ("voiceModel", "other", "live_video_unsupported"),
    ] {
        let mut request = offer();
        request[field] = json!(value);
        let (status, body, _) =
            send_json(&app, "POST", "/api/v1/live/sessions", Some(request)).await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(body["code"], code);
    }
    assert!(peer.observed.try_recv().is_err());
}
