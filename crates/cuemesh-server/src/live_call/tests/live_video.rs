//! Fixture-driven contract tests and controlled-peer tests for `liveVideoV1`.
use super::*;

mod guards;
mod lifecycle;
mod native;
use axum::routing::get;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

const CAPS_FIXTURE: &str =
    include_str!("../../../../../tests/fixtures/live_video_v1/capabilities.json");
const REQ_FIXTURE: &str = include_str!("../../../../../tests/fixtures/live_video_v1/request.json");
const ANS_FIXTURE: &str = include_str!("../../../../../tests/fixtures/live_video_v1/answer.json");
const REJ_FIXTURE: &str =
    include_str!("../../../../../tests/fixtures/live_video_v1/rejection.json");
const STOP_FIXTURE: &str = include_str!("../../../../../tests/fixtures/live_video_v1/stop.json");

const OFFER_SDP_H264: &str = "v=0\r\no=- 1 1 IN IP4 127.0.0.1\r\ns=-\r\nt=0 0\r\nm=audio 9 UDP/TLS/RTP/SAVPF 111\r\na=rtpmap:111 opus/48000/2\r\na=sendrecv\r\nm=video 9 UDP/TLS/RTP/SAVPF 96\r\na=rtpmap:96 H264/90000\r\na=sendonly\r\n";
const ANSWER_SDP_H264_RECV: &str = "v=0\r\no=- 2 2 IN IP4 127.0.0.1\r\ns=-\r\nt=0 0\r\nm=audio 9 UDP/TLS/RTP/SAVPF 111\r\na=rtpmap:111 opus/48000/2\r\na=sendrecv\r\nm=video 9 UDP/TLS/RTP/SAVPF 96\r\na=rtpmap:96 H264/90000\r\na=recvonly\r\n";

struct ControlledPeerHandle {
    stopped: Arc<AtomicBool>,
    video_stop_calls: Arc<AtomicUsize>,
    video_pause_calls: Arc<AtomicUsize>,
    congest_stop_gate: Option<Arc<tokio::sync::Notify>>,
    last_stop_reason: Arc<Mutex<Option<String>>>,
}

impl LiveUpstreamHandle for ControlledPeerHandle {
    fn append_speech(&self, _text: String) -> Pin<Box<dyn Future<Output = bool> + Send + '_>> {
        Box::pin(async { false })
    }

    fn pause_video(
        &self,
        _share_id: String,
        _generation: u64,
    ) -> Pin<Box<dyn Future<Output = bool> + Send + '_>> {
        self.video_pause_calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { true })
    }

    fn stop_video(
        &self,
        _share_id: String,
        _generation: u64,
        reason: String,
    ) -> Pin<Box<dyn Future<Output = bool> + Send + '_>> {
        let calls = self.video_stop_calls.clone();
        let last_reason = self.last_stop_reason.clone();
        let gate = self.congest_stop_gate.clone();
        Box::pin(async move {
            calls.fetch_add(1, Ordering::SeqCst);
            *last_reason.lock().await = Some(reason);
            if let Some(notify) = gate {
                // Simulate a congested peer channel that does not ack within timeout.
                notify.notified().await;
                return false;
            }
            true
        })
    }

    fn stop(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        self.stopped.store(true, Ordering::SeqCst);
        Box::pin(async {})
    }
}

struct ControlledPeerBackend {
    caps: Option<video::LiveVideoConfigV1>,
    answer_provider: String,
    answer_sdp: String,
    echo: Option<fn(&video::LiveVideoNegotiation) -> video::LiveVideoAccepted>,
    captured_requests: Arc<Mutex<Vec<NegotiateRequest>>>,
    stopped: Arc<AtomicBool>,
    video_stop_calls: Arc<AtomicUsize>,
    video_pause_calls: Arc<AtomicUsize>,
    last_stop_reason: Arc<Mutex<Option<String>>>,
    congest_stop_gate: Option<Arc<tokio::sync::Notify>>,
    server_utterances: Mutex<Option<mpsc::UnboundedReceiver<String>>>,
    server_video_events: Mutex<Option<mpsc::UnboundedReceiver<video::LiveVideoPeerEvent>>>,
}

impl ControlledPeerBackend {
    fn new(
        caps: Option<video::LiveVideoConfigV1>,
        answer_provider: &str,
        answer_sdp: &str,
    ) -> Arc<Self> {
        Arc::new(Self::fixture(caps, answer_provider, answer_sdp))
    }

    fn h264() -> Self {
        Self::fixture(
            load_caps_profile("webrtc_h264_verified"),
            "openai",
            ANSWER_SDP_H264_RECV,
        )
    }

    fn fixture(
        caps: Option<video::LiveVideoConfigV1>,
        answer_provider: &str,
        answer_sdp: &str,
    ) -> Self {
        Self {
            caps,
            answer_provider: answer_provider.to_owned(),
            answer_sdp: answer_sdp.to_owned(),
            echo: None,
            captured_requests: Arc::new(Mutex::new(Vec::new())),
            stopped: Arc::new(AtomicBool::new(false)),
            video_stop_calls: Arc::new(AtomicUsize::new(0)),
            video_pause_calls: Arc::new(AtomicUsize::new(0)),
            last_stop_reason: Arc::new(Mutex::new(None)),
            congest_stop_gate: None,
            server_utterances: Mutex::new(None),
            server_video_events: Mutex::new(None),
        }
    }

    fn with_congested_stop(mut self, gate: Arc<tokio::sync::Notify>) -> Self {
        self.congest_stop_gate = Some(gate);
        self
    }

    fn with_video_events(mut self, rx: mpsc::UnboundedReceiver<video::LiveVideoPeerEvent>) -> Self {
        self.server_video_events = Mutex::new(Some(rx));
        self
    }

    fn with_utterances(mut self, rx: mpsc::UnboundedReceiver<String>) -> Self {
        self.server_utterances = Mutex::new(Some(rx));
        self
    }
}

impl LiveCallBackend for ControlledPeerBackend {
    fn live_video_capabilities(&self) -> Option<video::LiveVideoConfigV1> {
        self.caps.clone()
    }

    fn negotiate<'a>(
        &'a self,
        req: NegotiateRequest,
    ) -> Pin<Box<dyn Future<Output = Result<NegotiatedUpstream, LiveCallError>> + Send + 'a>> {
        Box::pin(async move {
            let voice = req.voice.clone();
            let live_video = self
                .echo
                .zip(req.live_video.as_ref())
                .map(|(echo, req)| echo(req));
            self.captured_requests.lock().await.push(req);
            Ok(NegotiatedUpstream {
                provider: self.answer_provider.clone(),
                answer_sdp: self.answer_sdp.clone(),
                voice,
                handle: Arc::new(ControlledPeerHandle {
                    stopped: self.stopped.clone(),
                    video_stop_calls: self.video_stop_calls.clone(),
                    video_pause_calls: self.video_pause_calls.clone(),
                    congest_stop_gate: self.congest_stop_gate.clone(),
                    last_stop_reason: self.last_stop_reason.clone(),
                }),
                server_utterances: self.server_utterances.lock().await.take(),
                live_video,
                server_video_events: self.server_video_events.lock().await.take(),
            })
        })
    }
}

fn load_caps_profile(profile: &str) -> Option<video::LiveVideoConfigV1> {
    let doc: Value = serde_json::from_str(CAPS_FIXTURE).expect("capabilities fixture json");
    if profile == "legacy_omitted" {
        return None;
    }
    let val = doc["capabilities"][profile].clone();
    assert!(!val.is_null(), "missing capability profile: {profile}");
    Some(serde_json::from_value(val).expect("parse LiveVideoConfigV1 fixture"))
}

async fn send_json(
    app: &Router,
    method: &str,
    path: &str,
    body: Option<Value>,
) -> (StatusCode, Value, String) {
    let mut builder = Request::builder().method(method).uri(path);
    let payload = match body {
        Some(v) => {
            builder = builder.header("content-type", "application/json");
            Body::from(v.to_string())
        }
        None => Body::empty(),
    };
    let resp = app
        .clone()
        .oneshot(builder.body(payload).unwrap())
        .await
        .unwrap();
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), 1024 * 64)
        .await
        .unwrap();
    let raw = String::from_utf8_lossy(&bytes).into_owned();
    let parsed = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, parsed, raw)
}

async fn start_dcc_registry(state: &mut AppState) -> tokio::task::JoinHandle<()> {
    let app = axum::Router::new().route(
        "/v1/instances",
        get(|| async {
            Json(json!({
                "instances": [{
                    "instance_id": "second",
                    "instance_short": "right",
                    "host_pid": 712,
                    "host": "127.0.0.1",
                    "dcc_type": "blender",
                    "stale": false,
                    "status": "available"
                }]
            }))
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    state.dcc_mcp_adapter = Arc::new(DccMcpAdapter::new(&url).unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() })
}

#[tokio::test]
async fn live_config_exposes_honest_unverified_capabilities_and_blocks_patch_spoofing() {
    let state = test_state(Arc::new(DefaultLiveCallBackend::default())).await;
    let app = router(state);

    let (status, body, _) = send_json(&app, "GET", "/api/v1/live/config", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body["liveVideoV1"],
        json!(load_caps_profile("stock_unverified").unwrap())
    );
    let caps = body["liveVideoV1"]["capabilities"].as_array().unwrap();
    assert!(!caps.is_empty());
    for entry in caps {
        assert_eq!(entry["mode"], "none");
        assert_eq!(entry["verified"], false);
        assert!(entry["verifiedCodecs"].as_array().unwrap().is_empty());
    }

    // Attempt to spoof verified webrtc_video via PATCH /api/v1/live/config.
    let (patch_status, _, _) = send_json(
        &app,
        "PATCH",
        "/api/v1/live/config",
        Some(json!({
            "liveVideoV1": {
                "version": 1,
                "capabilities": [{
                    "provider": "codex",
                    "voiceModel": "*",
                    "transport": "webrtc",
                    "mode": "webrtc_video",
                    "verified": true,
                    "verifiedCodecs": ["H264"]
                }]
            }
        })),
    )
    .await;
    assert_eq!(patch_status, StatusCode::OK);

    let (_, after, _) = send_json(&app, "GET", "/api/v1/live/config", None).await;
    for entry in after["liveVideoV1"]["capabilities"].as_array().unwrap() {
        assert_eq!(entry["mode"], "none");
        assert_eq!(entry["verified"], false);
    }

    // A legacy backend returning None omits `liveVideoV1` entirely.
    let (stub, _, _) = StubBackend::ok("v=0\r\n");
    let legacy_app = router(test_state(stub).await);
    let (_, legacy_cfg, _) = send_json(&legacy_app, "GET", "/api/v1/live/config", None).await;
    assert!(legacy_cfg.get("liveVideoV1").is_none());
}

#[tokio::test]
async fn fixtures_request_and_answer_negotiation_matrix_passes() {
    let req_doc: Value = serde_json::from_str(REQ_FIXTURE).unwrap();
    let ans_doc: Value = serde_json::from_str(ANS_FIXTURE).unwrap();

    for case in req_doc["cases"].as_array().unwrap() {
        let id = case["id"].as_str().unwrap();
        let profile = case["capabilityProfile"].as_str().unwrap();
        let route = case["route"].as_str().unwrap();
        let caps = load_caps_profile(profile);

        let ans = &ans_doc["answers"][case["answerProfile"].as_str().unwrap()];
        let mut backend = ControlledPeerBackend::fixture(
            caps,
            ans["provider"].as_str().unwrap(),
            ans["sdp"].as_str().unwrap(),
        );
        if ans["frameInputConfirmed"] == true {
            backend.echo = Some(guards::frame_ack);
        }
        let peer = Arc::new(backend);
        let mut state = test_state(peer.clone()).await;
        let dcc_worker = if route == "/api/v1/live/dcc-sessions" {
            Some(start_dcc_registry(&mut state).await)
        } else {
            None
        };
        let app = router(state);

        let (status, body, _) = send_json(&app, "POST", route, Some(case["request"].clone())).await;
        assert_eq!(
            status.as_u16(),
            case["expectStatus"].as_u64().unwrap() as u16,
            "fixture case {id}: unexpected status, body={body}"
        );

        if case
            .get("expectLiveVideoAbsent")
            .and_then(Value::as_bool)
            .unwrap_or(false)
        {
            assert!(
                body.get("liveVideo").is_none(),
                "fixture case {id}: legacy call must omit liveVideo"
            );
        } else {
            let expected = &case["expectLiveVideo"];
            let actual = &body["liveVideo"];
            assert_eq!(
                actual["callId"], body["callId"],
                "fixture case {id}: callId must be echoed inside liveVideo"
            );
            for (k, v) in expected.as_object().unwrap() {
                assert_eq!(
                    &actual[k], v,
                    "fixture case {id}: field '{k}' mismatch in {actual}"
                );
            }
            if expected["state"] == "active" {
                let limits = &actual["limits"];
                assert!(
                    limits.is_object(),
                    "fixture case {id}: active share needs limits"
                );
                let duration = actual["expiresAtMs"].as_i64().unwrap()
                    - actual["negotiatedAtMs"].as_i64().unwrap();
                assert!(
                    duration > 0
                        && duration <= limits["maxShareDurationSec"].as_i64().unwrap() * 1000
                );
            }
        }

        // Verify provider never received handles/secrets and execution model stays separate.
        let captured = peer.captured_requests.lock().await;
        assert_eq!(captured.len(), 1, "fixture case {id}");
        let diagnostic = format!("{:?}", captured[0]);
        assert!(!diagnostic.contains("v=0") && !diagnostic.contains("system_prompt"));
        if id == "webrtc_video_h264_offer" {
            assert_eq!(captured[0].voice_model.as_deref(), Some("gpt-live-1.2"));
            assert_eq!(body["model"], "gpt-5.4");
            let lv = captured[0].live_video.as_ref().unwrap();
            assert_eq!(lv.share_id, "share_win_01");
            assert_eq!(lv.generation, 1);
            assert_eq!(lv.codec, "H264");
        }

        if let Some(worker) = dcc_worker {
            worker.abort();
        }
    }
}

#[tokio::test]
async fn fixtures_rejection_matrix_enforces_typed_errors_and_redaction() {
    let rej_doc: Value = serde_json::from_str(REJ_FIXTURE).unwrap();
    let ans_doc: Value = serde_json::from_str(ANS_FIXTURE).unwrap();

    for case in rej_doc["cases"].as_array().unwrap() {
        let id = case["id"].as_str().unwrap();
        let caps = load_caps_profile(case["capabilityProfile"].as_str().unwrap());
        let ans_profile = case["answerProfile"].as_str().unwrap();
        let ans = &ans_doc["answers"][ans_profile];
        let peer = ControlledPeerBackend::new(
            caps,
            ans["provider"].as_str().unwrap(),
            ans["sdp"].as_str().unwrap(),
        );
        let route = case["route"].as_str().unwrap_or("/api/v1/live/sessions");
        let mut state = test_state(peer.clone()).await;
        let registry = if route == "/api/v1/live/dcc-sessions" {
            Some(start_dcc_registry(&mut state).await)
        } else {
            None
        };
        let app = router(state.clone());
        let (status, body, raw) =
            send_json(&app, "POST", route, Some(case["request"].clone())).await;
        if let Some(worker) = registry {
            worker.abort();
        }
        if let Some(expected) = case["expectProviderCalled"].as_bool() {
            assert_eq!(
                peer.captured_requests.lock().await.len(),
                usize::from(expected)
            );
        }
        assert_eq!(
            status.as_u16(),
            case["expectStatus"].as_u64().unwrap() as u16,
            "rejection case {id}: expected status mismatch, body={raw}"
        );
        assert_eq!(
            body["code"].as_str(),
            case["expectCode"].as_str(),
            "rejection case {id}: expected code mismatch, body={raw}"
        );
        assert!(
            body.get("liveVideo").is_none(),
            "rejection case {id}: must not return video-ready"
        );
        assert!(
            state.live_calls.active_session_ids().await.is_empty(),
            "rejection case {id}: failed call must not remain registered"
        );
        if let Some(secrets) = case.get("mustNotEcho").and_then(Value::as_array) {
            for needle in secrets {
                let s = needle.as_str().unwrap();
                assert!(
                    !raw.contains(s),
                    "rejection case {id}: response leaked '{s}': {raw}"
                );
            }
        }
        // If negotiate() was invoked and rejected post-negotiate, handle must be stopped.
        if !peer.captured_requests.lock().await.is_empty() {
            assert!(
                peer.stopped.load(Ordering::SeqCst),
                "rejection case {id}: leaked upstream handle after rejection"
            );
        }
    }
}

#[test]
fn shared_video_profiles_are_versioned_and_exercised() {
    let fixtures = [
        CAPS_FIXTURE,
        REQ_FIXTURE,
        ANS_FIXTURE,
        REJ_FIXTURE,
        STOP_FIXTURE,
    ]
    .map(|raw| serde_json::from_str::<Value>(raw).unwrap());
    for fixture in &fixtures {
        assert_eq!(fixture["schemaVersion"], video::LIVE_VIDEO_VERSION);
    }
    let [caps, requests, answers, rejections, _] = &fixtures;
    let mut unused = answers["answers"]
        .as_object()
        .unwrap()
        .keys()
        .collect::<std::collections::BTreeSet<_>>();
    for case in requests["cases"]
        .as_array()
        .unwrap()
        .iter()
        .chain(rejections["cases"].as_array().unwrap())
    {
        let profile = case["capabilityProfile"].as_str().unwrap();
        let answer = case["answerProfile"].as_str().unwrap();
        assert!(caps["capabilities"][profile].is_object());
        assert!(answers["answers"][answer].is_object());
        unused.retain(|name| name.as_str() != answer);
    }
    assert!(unused.is_empty(), "untested signaling profiles: {unused:?}");
}

#[tokio::test]
async fn fixtures_stop_controls_cover_pause_stop_duplicate_revoke_expire_disconnect_and_mismatch() {
    let stop_doc: Value = serde_json::from_str(STOP_FIXTURE).unwrap();
    let cases = stop_doc["cases"].as_array().unwrap();

    for case in cases {
        let id = case["id"].as_str().unwrap();
        let mut backend = ControlledPeerBackend::h264();
        if case["holdPeerAck"] == true {
            backend = backend.with_congested_stop(Arc::new(tokio::sync::Notify::new()));
        }
        let peer = Arc::new(backend);
        let state = test_state(peer.clone()).await;
        let app = router(state);

        let (status, created, _) = send_json(
            &app,
            "POST",
            "/api/v1/live/sessions",
            Some(json!({
                "sdp": OFFER_SDP_H264,
                "provider": "openai",
                "voiceModel": "gpt-live-1.2",
                "liveVideo": {
                    "version": 1,
                    "mode": "webrtc_video",
                    "codec": "H264",
                    "shareId": "share_win_01",
                    "generation": 1
                }
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "setup failed for {id}");
        let call_id = created["callId"].as_str().unwrap();
        let path = format!("/api/v1/live/sessions/{call_id}");

        if id == "duplicate_stop_idempotent" {
            let (s1, _, _) = send_json(&app, "PATCH", &path, Some(case["patch"].clone())).await;
            assert_eq!(s1, StatusCode::OK);
            assert_eq!(peer.video_stop_calls.load(Ordering::SeqCst), 1);
        }

        let (pstatus, pbody, _) =
            send_json(&app, "PATCH", &path, Some(case["patch"].clone())).await;
        assert_eq!(
            pstatus.as_u16(),
            case["expectStatus"].as_u64().unwrap() as u16,
            "stop case {id}: body={pbody}"
        );
        if let Some(code) = case.get("expectCode").and_then(Value::as_str) {
            assert_eq!(pbody["code"], code, "stop case {id}");
        } else {
            let lv = &pbody["liveVideo"];
            assert_eq!(lv["state"], case["expectState"], "stop case {id}");
            assert_eq!(lv["duplicate"], case["expectDuplicate"], "stop case {id}");
            assert_eq!(lv["acknowledged"], true, "stop case {id}");
            assert_eq!(lv["ackMode"], case["expectAckMode"], "stop case {id}");
            if let Some(ignored) = case.get("expectIgnored") {
                assert_eq!(&lv["ignored"], ignored, "stop case {id}");
            }
            if let Some(inv) = case.get("expectGenerationInvalidated") {
                assert_eq!(&lv["generationInvalidated"], inv, "stop case {id}");
            }
            if id == "duplicate_stop_idempotent" {
                assert_eq!(
                    peer.video_stop_calls.load(Ordering::SeqCst),
                    1,
                    "duplicate stop must not re-invoke upstream stop_video"
                );
            }
            if let Some(expected_event) = case.get("expectEvent").and_then(Value::as_str) {
                let (_, session_view, _) = send_json(&app, "GET", &path, None).await;
                let events = session_view["recentEvents"].as_array().unwrap();
                assert!(
                    events.iter().any(|e| e["event"] == expected_event),
                    "stop case {id}: missing event {expected_event} in {events:?}"
                );
            }
        }
    }
}

#[tokio::test]
async fn congested_stop_fences_locally_and_ignores_late_peer_events() {
    let stop_gate = Arc::new(tokio::sync::Notify::new());
    let (ev_tx, ev_rx) = mpsc::unbounded_channel();
    let peer = Arc::new(
        ControlledPeerBackend::h264()
            .with_congested_stop(stop_gate.clone())
            .with_video_events(ev_rx),
    );
    let state = test_state(peer.clone()).await;
    let app = router(state.clone());
    let session = open_session_for_agent(&state, "voxy").await.unwrap();

    let (status, created, _) = send_json(
        &app,
        "POST",
        "/api/v1/live/sessions",
        Some(json!({
            "sdp": OFFER_SDP_H264,
            "sessionId": session.id,
            "provider": "openai",
            "voiceModel": "gpt-live-1.2",
            "liveVideo": {
                "version": 1,
                "mode": "webrtc_video",
                "codec": "H264",
                "shareId": "share_congest_01",
                "generation": 1
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let call_id = created["callId"].as_str().unwrap().to_owned();
    let path = format!("/api/v1/live/sessions/{call_id}");

    // Stop completes promptly despite congested upstream channel.
    let start = std::time::Instant::now();
    let (stop_status, stop_body, _) = send_json(
        &app,
        "PATCH",
        &path,
        Some(json!({
            "liveVideo": {
                "version": 1,
                "action": "stop",
                "shareId": "share_congest_01",
                "generation": 1,
                "reason": "user_stop"
            }
        })),
    )
    .await;
    let elapsed = start.elapsed();
    assert_eq!(stop_status, StatusCode::OK);
    assert!(
        elapsed < Duration::from_secs(3),
        "congested stop stalled for {elapsed:?}"
    );
    assert_eq!(stop_body["liveVideo"]["ackMode"], "local_fenced");
    assert_eq!(stop_body["liveVideo"]["generationInvalidated"], true);

    // The monitor retires the peer stream as soon as the binding is fenced.
    timeout(Duration::from_secs(1), ev_tx.closed())
        .await
        .unwrap();
    assert!(ev_tx
        .send(video::LiveVideoPeerEvent {
            share_id: "share_congest_01".into(),
            generation: 1,
            event: "frame_ready".into(),
            state: Some("active".into()),
            reason: None,
        })
        .is_err());

    let (_, session_view, _) = send_json(&app, "GET", &path, None).await;
    let events = session_view["recentEvents"].as_array().unwrap();
    assert_eq!(
        events
            .iter()
            .filter(|e| e["event"] == "live.video.stopped")
            .count(),
        1
    );
    assert!(!events.iter().any(|e| e["event"] == "live.video.state"));

    // Unblock the congested task so test teardown is clean.
    stop_gate.notify_waiters();

    // Attempting to reconnect/replace with the closed (shareId, generation) fails
    // BEFORE closing the still-active audio call.
    let (reuse_status, reuse_body, _) = send_json(
        &app,
        "POST",
        "/api/v1/live/sessions",
        Some(json!({
            "sdp": OFFER_SDP_H264,
            "sessionId": session.id,
            "replaceExisting": true,
            "provider": "openai",
            "voiceModel": "gpt-live-1.2",
            "liveVideo": {
                "version": 1,
                "mode": "webrtc_video",
                "codec": "H264",
                "shareId": "share_congest_01",
                "generation": 1
            }
        })),
    )
    .await;
    assert_eq!(reuse_status, StatusCode::CONFLICT);
    assert_eq!(reuse_body["code"], "live_video_binding_expired");
    assert!(!peer.stopped.load(Ordering::SeqCst));

    // Reconnecting with a fresh generation on the same shareId succeeds.
    let (fresh_status, fresh_body, _) = send_json(
        &app,
        "POST",
        "/api/v1/live/sessions",
        Some(json!({
            "sdp": OFFER_SDP_H264,
            "sessionId": session.id,
            "replaceExisting": true,
            "provider": "openai",
            "voiceModel": "gpt-live-1.2",
            "liveVideo": {
                "version": 1,
                "mode": "webrtc_video",
                "codec": "H264",
                "shareId": "share_congest_01",
                "generation": 2
            }
        })),
    )
    .await;
    assert_eq!(fresh_status, StatusCode::OK);
    assert_eq!(fresh_body["liveVideo"]["generation"], 2);
    assert_eq!(fresh_body["liveVideo"]["state"], "active");
}

#[tokio::test]
async fn video_share_does_not_regress_jpeg_upload_transcripts_sse_interrupt_or_hangup() {
    let (utt_tx, utt_rx) = mpsc::unbounded_channel();
    let peer = Arc::new(ControlledPeerBackend::h264().with_utterances(utt_rx));
    let state = test_state(peer.clone()).await;
    let app = router(state.clone());
    let session = open_session_for_agent(&state, "voxy").await.unwrap();

    // 1. Existing JPEG upload still works and does NOT imply live video on codex.
    let minimal_jpeg_b64 = "/9j/2wBDAAgGBgcGBQgHBwcJCQgKDBQNDAsLDBkSEw8UHRofHh0aHBwgJC4nICIsIxwcKDcpLDAxNDQ0Hyc5PTgyPC4zNDL/wAALCAABAAEBAREA/8QAFAABAAAAAAAAAAAAAAAAAAAACf/EABQQAQAAAAAAAAAAAAAAAAAAAAD/2gAIAQEAAD8AVN//2Q==";
    let (img_status, img_body, _) = send_json(
        &app,
        "POST",
        &format!("/api/v1/sessions/{}/images", session.id),
        Some(json!({
            "name": "ref.jpg",
            "mime_type": "image/jpeg",
            "data": minimal_jpeg_b64
        })),
    )
    .await;
    assert_eq!(img_status, StatusCode::CREATED);
    assert_eq!(img_body["mime_type"], "image/jpeg");

    let (_, cfg, _) = send_json(&app, "GET", "/api/v1/live/config", None).await;
    let codex_cap = cfg["liveVideoV1"]["capabilities"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["provider"] == "codex")
        .unwrap();
    assert_eq!(codex_cap["mode"], "none");

    // 2. Start video call and exercise client + server transcript handoff.
    let (status, created, _) = send_json(
        &app,
        "POST",
        "/api/v1/live/sessions",
        Some(json!({
            "sdp": OFFER_SDP_H264,
            "sessionId": session.id,
            "provider": "openai",
            "voiceModel": "gpt-live-1.2",
            "liveVideo": {
                "version": 1,
                "mode": "webrtc_video",
                "codec": "H264",
                "shareId": "share_reg_01",
                "generation": 1
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let call_id = created["callId"].as_str().unwrap().to_owned();
    let path = format!("/api/v1/live/sessions/{call_id}");

    let (u1_status, u1, _) = send_json(
        &app,
        "POST",
        &format!("{path}/utterances"),
        Some(json!({
            "text": "Describe the viewport",
            "utteranceId": "utt_reg_1",
            "final": true
        })),
    )
    .await;
    assert_eq!(u1_status, StatusCode::ACCEPTED);
    let run_id = u1["runId"].as_str().unwrap().to_owned();

    // Retrying the client request and receiving the same final transcript
    // from the peer must not enqueue two more turns.
    let (_, retry, _) = send_json(
        &app,
        "POST",
        &format!("{path}/utterances"),
        Some(json!({"text":"Describe the viewport","utteranceId":"utt_reg_1","final":true})),
    )
    .await;
    assert_eq!(retry["runId"], run_id);
    utt_tx.send("Describe the viewport".into()).unwrap();
    utt_tx.send("Count selected meshes".into()).unwrap();
    let call = state.live_calls.calls.lock().await[&call_id].clone();
    timeout(Duration::from_secs(4), async {
        loop {
            if call
                .queued_runs
                .lock()
                .await
                .iter()
                .any(|run| run.prompt_preview == "Count selected meshes")
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    // 3. Interrupt cancels the active run while keeping the video share alive.
    let (int_status, int_body, _) =
        send_json(&app, "POST", &format!("{path}/interrupt"), None).await;
    assert_eq!(int_status, StatusCode::ACCEPTED);
    assert_eq!(int_body["interrupted"], true);
    assert_eq!(int_body["runId"], run_id);

    let (_, view_after_interrupt, _) = send_json(&app, "GET", &path, None).await;
    assert_eq!(view_after_interrupt["liveVideo"]["state"], "active");

    // 4. Share stop closes video WITHOUT cancelling the second queued task or hanging up audio.
    let (stop_status, stop_body, _) = send_json(
        &app,
        "PATCH",
        &path,
        Some(json!({
            "liveVideo": {
                "version": 1,
                "action": "stop",
                "shareId": "share_reg_01",
                "generation": 1
            }
        })),
    )
    .await;
    assert_eq!(stop_status, StatusCode::OK);
    assert_eq!(stop_body["liveVideo"]["state"], "stopped");
    let tasks = state.store.list_tasks().await.unwrap();
    assert_eq!(tasks.len(), 2);
    for task in &tasks {
        let context = task.context.as_ref().unwrap();
        assert_eq!(context["attrs"]["call_id"], call_id);
        let raw = context.to_string();
        assert!(
            !raw.contains("share_reg_01") && !raw.contains("m=video") && !raw.contains("liveVideo")
        );
    }
    let second_task = tasks.iter().find(|t| t.id != run_id).unwrap();
    assert_eq!(second_task.status, "queued");
    assert!(!peer.stopped.load(Ordering::SeqCst));

    // 5. SSE replay retains monotonic events without leaking raw SDP or handles.
    let sse_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(format!("{path}/events?after=0"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(sse_resp.status(), StatusCode::OK);

    // 6. DELETE hang-up closes the call and preserves the queued durable task.
    let (del_status, del_body, _) = send_json(&app, "DELETE", &path, None).await;
    assert_eq!(del_status, StatusCode::OK);
    assert_eq!(del_body["closed"], true);
    assert!(peer.stopped.load(Ordering::SeqCst));
    assert_eq!(
        state
            .store
            .get_task(&second_task.id)
            .await
            .unwrap()
            .unwrap()
            .status,
        "queued"
    );

    let sse_bytes = tokio::time::timeout(
        Duration::from_secs(3),
        axum::body::to_bytes(sse_resp.into_body(), 1024 * 64),
    )
    .await
    .unwrap()
    .unwrap();
    let sse_raw = String::from_utf8_lossy(&sse_bytes);
    let ids: Vec<u64> = sse_raw
        .lines()
        .filter_map(|line| line.strip_prefix("id: "))
        .map(|id| id.parse().unwrap())
        .collect();
    assert!(!ids.is_empty() && ids.windows(2).all(|pair| pair[1] == pair[0] + 1));
    assert_eq!(sse_raw.matches("event: live.transcript.done").count(), 2);
    for name in [
        "live.video.negotiated",
        "live.interrupted",
        "live.video.stopped",
        "live.closed",
    ] {
        assert_eq!(sse_raw.matches(&format!("event: {name}")).count(), 1);
    }
    assert!(!sse_raw.contains("v=0"));
    assert!(!sse_raw.contains("ice-pwd"));
    assert!(!sse_raw.contains("windowHandle"));
    assert!(!sse_raw.contains("grantSecret"));
}

#[tokio::test]
async fn sdp_video_parser_keeps_audio_direction_isolated_from_video() {
    let mut offer = guards::video_offer();
    // The audio direction does not override the default sendrecv on video.
    let sdp = OFFER_SDP_H264
        .replace("a=sendrecv", "a=recvonly")
        .replace("a=sendonly", "a=rtpmap:98 VP8/90000");
    offer["sdp"] = json!(sdp);
    let peer = Arc::new(ControlledPeerBackend::h264());
    let app = router(test_state(peer.clone()).await);
    let (status, _, _) =
        send_json(&app, "POST", "/api/v1/live/sessions", Some(offer.clone())).await;
    assert_eq!(status, StatusCode::OK);
    // An unlisted payload cannot establish codec support.
    offer["sdp"] = json!(sdp
        .replace("H264/90000", "VP8/90000")
        .replace("98 VP8", "98 H264"));
    let (_, err, _) = send_json(&app, "POST", "/api/v1/live/sessions", Some(offer.clone())).await;
    assert_eq!(err["code"], "live_video_codec_mismatch");
    offer["sdp"] = json!(sdp.replace("t=0 0", "t=0 0\r\na=inactive"));
    let (_, err, _) = send_json(&app, "POST", "/api/v1/live/sessions", Some(offer)).await;
    assert_eq!(err["code"], "live_video_inactive");
    assert_eq!(peer.captured_requests.lock().await.len(), 1);
}

#[tokio::test]
async fn concurrent_double_stop_returns_idempotent_duplicate_response() {
    let stop_gate = Arc::new(tokio::sync::Notify::new());
    let peer = Arc::new(ControlledPeerBackend::h264().with_congested_stop(stop_gate.clone()));
    let state = test_state(peer.clone()).await;
    let app = router(state.clone());

    let (status, created, _) = send_json(
        &app,
        "POST",
        "/api/v1/live/sessions",
        Some(json!({
            "sdp": OFFER_SDP_H264,
            "provider": "openai",
            "voiceModel": "gpt-live-1.2",
            "liveVideo": {
                "version": 1,
                "mode": "webrtc_video",
                "codec": "H264",
                "shareId": "share_race_stop",
                "generation": 1
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let call_id = created["callId"].as_str().unwrap().to_owned();
    let path = format!("/api/v1/live/sessions/{call_id}");
    let stop_patch = json!({
        "liveVideo": {
            "version": 1,
            "action": "stop",
            "shareId": "share_race_stop",
            "generation": 1,
            "reason": "user_stop"
        }
    });

    let app1 = app.clone();
    let app2 = app.clone();
    let path1 = path.clone();
    let path2 = path.clone();
    let patch1 = stop_patch.clone();
    let patch2 = stop_patch.clone();
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let b1 = barrier.clone();
    let b2 = barrier.clone();

    let (r1, r2) = tokio::join!(
        async move {
            b1.wait().await;
            send_json(&app1, "PATCH", &path1, Some(patch1)).await
        },
        async move {
            b2.wait().await;
            send_json(&app2, "PATCH", &path2, Some(patch2)).await
        }
    );
    stop_gate.notify_waiters();

    assert_eq!(r1.0, StatusCode::OK);
    assert_eq!(r2.0, StatusCode::OK);
    let lv1 = &r1.1["liveVideo"];
    let lv2 = &r2.1["liveVideo"];
    assert!(
        lv1.is_object(),
        "first stop response missing liveVideo: {}",
        r1.1
    );
    assert!(
        lv2.is_object(),
        "second stop response missing liveVideo: {}",
        r2.1
    );

    let duplicates = [lv1["duplicate"].as_bool(), lv2["duplicate"].as_bool()];
    assert!(
        duplicates == [Some(false), Some(true)] || duplicates == [Some(true), Some(false)],
        "expected exactly one non-duplicate and one duplicate stop: {lv1} vs {lv2}"
    );
    let dup = if lv1["duplicate"] == true { lv1 } else { lv2 };
    assert_eq!(dup["ignored"], true);
    assert_eq!(dup["generationInvalidated"], true);
    assert_eq!(dup["state"], "stopped");
    assert_eq!(peer.video_stop_calls.load(Ordering::SeqCst), 1);

    let (_, view, _) = send_json(&app, "GET", &path, None).await;
    assert_eq!(view["liveVideo"]["state"], "stopped");
    let stopped_events = view["recentEvents"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["event"] == "live.video.stopped")
        .count();
    assert_eq!(stopped_events, 1);
}

#[tokio::test]
async fn concurrent_pause_and_stop_or_revoke_never_resurrects_binding() {
    for action in ["stop", "revoke"] {
        for iter in 0..16 {
            let (ev_tx, ev_rx) = mpsc::unbounded_channel();
            let peer = Arc::new(ControlledPeerBackend::h264().with_video_events(ev_rx));
            let state = test_state(peer).await;
            let app = router(state.clone());
            let share_id = format!("share_race_{action}_{iter}");

            let (status, created, _) = send_json(
                &app,
                "POST",
                "/api/v1/live/sessions",
                Some(json!({
                    "sdp": OFFER_SDP_H264,
                    "provider": "openai",
                    "voiceModel": "gpt-live-1.2",
                    "liveVideo": {
                        "version": 1,
                        "mode": "webrtc_video",
                        "codec": "H264",
                        "shareId": share_id,
                        "generation": 1
                    }
                })),
            )
            .await;
            assert_eq!(status, StatusCode::OK);
            let call_id = created["callId"].as_str().unwrap().to_owned();
            let path = format!("/api/v1/live/sessions/{call_id}");

            let pause_patch = json!({
                "liveVideo": {
                    "version": 1,
                    "action": "pause",
                    "shareId": share_id,
                    "generation": 1
                }
            });
            let stop_patch = json!({
                "liveVideo": {
                    "version": 1,
                    "action": action,
                    "shareId": share_id,
                    "generation": 1
                }
            });

            let app1 = app.clone();
            let app2 = app.clone();
            let path1 = path.clone();
            let path2 = path.clone();
            let barrier = Arc::new(tokio::sync::Barrier::new(2));
            let b1 = barrier.clone();
            let b2 = barrier.clone();
            let tx_peer = ev_tx.clone();
            let peer_share = share_id.clone();

            let (pause_res, stop_res) = tokio::join!(
                async move {
                    b1.wait().await;
                    let _ = tx_peer.send(video::LiveVideoPeerEvent {
                        share_id: peer_share,
                        generation: 1,
                        event: "paused".into(),
                        state: Some("paused".into()),
                        reason: Some("peer_paused".into()),
                    });
                    send_json(&app1, "PATCH", &path1, Some(pause_patch)).await
                },
                async move {
                    b2.wait().await;
                    send_json(&app2, "PATCH", &path2, Some(stop_patch)).await
                }
            );
            // Monitor teardown is the barrier for any queued peer event.
            timeout(Duration::from_secs(2), ev_tx.closed())
                .await
                .unwrap();

            assert_eq!(
                stop_res.0,
                StatusCode::OK,
                "{action} iter {iter}: {}",
                stop_res.1
            );
            assert!(
                pause_res.0 == StatusCode::OK
                    || (pause_res.0 == StatusCode::CONFLICT
                        && pause_res.1["code"] == "live_video_binding_expired"),
                "{action} iter {iter}: unexpected pause status {} body {}",
                pause_res.0,
                pause_res.1
            );

            let call = state
                .live_calls
                .calls
                .lock()
                .await
                .get(&call_id)
                .cloned()
                .unwrap();
            {
                let tracker = call.video.lock().await;
                assert!(
                    tracker.current_active_or_paused().is_none(),
                    "{action} iter {iter}: closed binding was resurrected"
                );
                assert_eq!(
                    tracker.snapshot().unwrap().state,
                    video::LiveVideoShareState::Stopped,
                    "{action} iter {iter}: final state must remain stopped"
                );
                assert!(tracker.is_closed(&share_id, 1));
            }

            // Send a late peer paused event after closure and verify it is ignored.
            assert!(ev_tx
                .send(video::LiveVideoPeerEvent {
                    share_id: share_id.clone(),
                    generation: 1,
                    event: "paused".into(),
                    state: Some("paused".into()),
                    reason: Some("late_peer_paused".into()),
                })
                .is_err());

            let (_, view, _) = send_json(&app, "GET", &path, None).await;
            assert_eq!(view["liveVideo"]["state"], "stopped");
            let events = view["recentEvents"].as_array().unwrap();
            let stopped_pos = events
                .iter()
                .position(|e| e["event"] == "live.video.stopped")
                .expect("stopped event emitted");
            assert!(
                !events[stopped_pos + 1..]
                    .iter()
                    .any(|e| e["event"] == "live.video.paused"),
                "{action} iter {iter}: live.video.paused emitted after live.video.stopped: {events:?}"
            );
        }
    }
}

#[test]
fn resolve_capability_matches_multiple_entries_for_same_provider_and_voice_model() {
    let limits = video::LiveVideoLimits {
        max_width: 1280,
        max_height: 720,
        max_fps: 15,
        max_bitrate_kbps: 1500,
        max_frame_bytes: 512_000,
        max_share_duration_sec: 1800,
    };
    let cfg = video::LiveVideoConfigV1 {
        version: video::LIVE_VIDEO_VERSION,
        capabilities: vec![
            video::LiveVideoCapabilityEntry {
                provider: "openai".into(),
                voice_model: "gpt-live-1.2".into(),
                transport: "webrtc".into(),
                mode: video::LiveVideoMode::None,
                verified: false,
                verified_codecs: Vec::new(),
                limits: None,
                unavailable_reasons: vec!["legacy_entry".into()],
            },
            video::LiveVideoCapabilityEntry {
                provider: "openai".into(),
                voice_model: "gpt-live-1.2".into(),
                transport: "webrtc".into(),
                mode: video::LiveVideoMode::WebrtcVideo,
                verified: true,
                verified_codecs: vec!["H264".into()],
                limits: Some(limits.clone()),
                unavailable_reasons: Vec::new(),
            },
            video::LiveVideoCapabilityEntry {
                provider: "openai".into(),
                voice_model: "gpt-live-1.2".into(),
                transport: "webrtc".into(),
                mode: video::LiveVideoMode::WebrtcVideo,
                verified: true,
                verified_codecs: vec!["VP8".into()],
                limits: Some(limits.clone()),
                unavailable_reasons: Vec::new(),
            },
            video::LiveVideoCapabilityEntry {
                provider: "openai".into(),
                voice_model: "gpt-live-1.2".into(),
                transport: "websocket".into(),
                mode: video::LiveVideoMode::ImageFrames,
                verified: true,
                verified_codecs: vec!["image/jpeg".into()],
                limits: Some(limits.clone()),
                unavailable_reasons: Vec::new(),
            },
            // Exact model disable entry must still shadow wildcard verified entry.
            video::LiveVideoCapabilityEntry {
                provider: "gemini".into(),
                voice_model: "gemini-audio-only".into(),
                transport: "websocket".into(),
                mode: video::LiveVideoMode::None,
                verified: false,
                verified_codecs: Vec::new(),
                limits: None,
                unavailable_reasons: vec!["model_audio_only".into()],
            },
            video::LiveVideoCapabilityEntry {
                provider: "gemini".into(),
                voice_model: "*".into(),
                transport: "websocket".into(),
                mode: video::LiveVideoMode::ImageFrames,
                verified: true,
                verified_codecs: vec!["image/jpeg".into()],
                limits: Some(limits),
                unavailable_reasons: Vec::new(),
            },
        ],
    };

    let webrtc_h264 = video::resolve_capability(
        Some(&cfg),
        "openai",
        Some("gpt-live-1.2"),
        video::LiveVideoMode::WebrtcVideo,
        "H264",
    )
    .expect("select H264 webrtc_video entry");
    assert_eq!(webrtc_h264.transport, "webrtc");
    assert_eq!(webrtc_h264.verified_codecs, vec!["H264"]);

    let webrtc_vp8 = video::resolve_capability(
        Some(&cfg),
        "openai",
        Some("gpt-live-1.2"),
        video::LiveVideoMode::WebrtcVideo,
        "VP8",
    )
    .expect("select VP8 webrtc_video entry");
    assert_eq!(webrtc_vp8.verified_codecs, vec!["VP8"]);

    let img = video::resolve_capability(
        Some(&cfg),
        "openai",
        Some("gpt-live-1.2"),
        video::LiveVideoMode::ImageFrames,
        "image/jpeg",
    )
    .expect("select image_frames websocket entry");
    assert_eq!(img.transport, "websocket");

    let shadowed = video::resolve_capability(
        Some(&cfg),
        "gemini",
        Some("gemini-audio-only"),
        video::LiveVideoMode::ImageFrames,
        "image/jpeg",
    )
    .expect_err("exact voiceModel none entry must shadow wildcard");
    assert_eq!(shadowed.code(), "live_video_unsupported");
    assert!(
        matches!(&shadowed, LiveCallError::LiveVideoUnsupported(msg) if msg.contains("model_audio_only")),
        "unexpected error: {shadowed:?}"
    );
}

#[test]
fn parse_video_control_request_rejects_non_string_reason() {
    for bad_reason in [json!(123), json!(true), json!(["stop"]), json!({"k": "v"})] {
        let err = video::parse_video_control_request(&json!({
            "version": 1,
            "action": "stop",
            "shareId": "share_win_01",
            "generation": 1,
            "reason": bad_reason,
        }))
        .expect_err("non-string reason must be rejected");
        assert_eq!(err.code(), "live_video_invalid_request");
    }

    let null_reason = video::parse_video_control_request(&json!({
        "version": 1,
        "action": "stop",
        "shareId": "share_win_01",
        "generation": 1,
        "reason": Value::Null,
    }))
    .expect("null reason falls back to default");
    assert_eq!(null_reason.reason.as_deref(), Some("user_stop"));
}
