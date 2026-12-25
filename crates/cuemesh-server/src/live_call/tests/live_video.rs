//! Fixture-driven contract tests and controlled-peer tests for `liveVideoV1`.
use super::*;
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
    fn append_speech(&self, _text: String) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(async {})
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
        Arc::new(Self {
            caps,
            answer_provider: answer_provider.to_owned(),
            answer_sdp: answer_sdp.to_owned(),
            captured_requests: Arc::new(Mutex::new(Vec::new())),
            stopped: Arc::new(AtomicBool::new(false)),
            video_stop_calls: Arc::new(AtomicUsize::new(0)),
            video_pause_calls: Arc::new(AtomicUsize::new(0)),
            last_stop_reason: Arc::new(Mutex::new(None)),
            congest_stop_gate: None,
            server_utterances: Mutex::new(None),
            server_video_events: Mutex::new(None),
        })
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
                live_video: None,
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
    let state = test_state(Arc::new(DefaultLiveCallBackend)).await;
    let app = router(state);

    let (status, body, _) = send_json(&app, "GET", "/api/v1/live/config", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["liveVideoV1"]["version"], 1);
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

        let answer_sdp = if profile == "image_frames_only_verified" {
            ans_doc["answers"]["image_frames_audio_only_sdp"]["sdp"]
                .as_str()
                .unwrap()
        } else {
            ans_doc["answers"]["webrtc_video_h264_recvonly"]["sdp"]
                .as_str()
                .unwrap()
        };
        let peer = ControlledPeerBackend::new(caps, "openai", answer_sdp);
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
                assert!(
                    actual["limits"].is_object(),
                    "fixture case {id}: active share needs limits"
                );
            }
        }

        // Verify provider never received handles/secrets and execution model stays separate.
        let captured = peer.captured_requests.lock().await;
        assert_eq!(captured.len(), 1, "fixture case {id}");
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
        let state = test_state(peer.clone()).await;
        let app = router(state.clone());

        let (status, body, raw) = send_json(
            &app,
            "POST",
            "/api/v1/live/sessions",
            Some(case["request"].clone()),
        )
        .await;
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

#[tokio::test]
async fn fixtures_stop_controls_cover_pause_stop_duplicate_revoke_expire_disconnect_and_mismatch() {
    let stop_doc: Value = serde_json::from_str(STOP_FIXTURE).unwrap();
    let cases = stop_doc["cases"].as_array().unwrap();

    for case in cases {
        let id = case["id"].as_str().unwrap();
        let peer = ControlledPeerBackend::new(
            load_caps_profile("webrtc_h264_verified"),
            "openai",
            ANSWER_SDP_H264_RECV,
        );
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
    let base = ControlledPeerBackend::new(
        load_caps_profile("webrtc_h264_verified"),
        "openai",
        ANSWER_SDP_H264_RECV,
    );
    let peer = Arc::new(
        ControlledPeerBackend {
            caps: base.caps.clone(),
            answer_provider: base.answer_provider.clone(),
            answer_sdp: base.answer_sdp.clone(),
            captured_requests: base.captured_requests.clone(),
            stopped: base.stopped.clone(),
            video_stop_calls: base.video_stop_calls.clone(),
            video_pause_calls: base.video_pause_calls.clone(),
            last_stop_reason: base.last_stop_reason.clone(),
            congest_stop_gate: None,
            server_utterances: Mutex::new(None),
            server_video_events: Mutex::new(None),
        }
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

    // Late peer event on the closed binding is silently ignored.
    ev_tx
        .send(video::LiveVideoPeerEvent {
            share_id: "share_congest_01".into(),
            generation: 1,
            event: "frame_ready".into(),
            state: Some("active".into()),
            reason: None,
        })
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;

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
    let peer = Arc::new(
        ControlledPeerBackend {
            caps: load_caps_profile("webrtc_h264_verified"),
            answer_provider: "openai".into(),
            answer_sdp: ANSWER_SDP_H264_RECV.into(),
            captured_requests: Arc::new(Mutex::new(Vec::new())),
            stopped: Arc::new(AtomicBool::new(false)),
            video_stop_calls: Arc::new(AtomicUsize::new(0)),
            video_pause_calls: Arc::new(AtomicUsize::new(0)),
            last_stop_reason: Arc::new(Mutex::new(None)),
            congest_stop_gate: None,
            server_utterances: Mutex::new(None),
            server_video_events: Mutex::new(None),
        }
        .with_utterances(utt_rx),
    );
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

    // Server transcript pump also dispatches cleanly while video share is active.
    utt_tx.send("Count selected meshes".into()).unwrap();
    tokio::time::timeout(Duration::from_secs(4), async {
        loop {
            if state.store.list_tasks().await.unwrap().len() >= 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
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
    assert!(sse_raw.contains("event: live.video.negotiated"));
    assert!(sse_raw.contains("event: live.interrupted"));
    assert!(sse_raw.contains("event: live.video.stopped"));
    assert!(sse_raw.contains("event: live.closed"));
    assert!(!sse_raw.contains("v=0"));
    assert!(!sse_raw.contains("ice-pwd"));
    assert!(!sse_raw.contains("windowHandle"));
    assert!(!sse_raw.contains("grantSecret"));
}

#[test]
fn sdp_video_parser_keeps_audio_direction_isolated_from_video() {
    let sdp = "v=0\r\no=- 1 1 IN IP4 127.0.0.1\r\ns=-\r\nt=0 0\r\nm=audio 9 UDP/TLS/RTP/SAVPF 111\r\na=rtpmap:111 opus/48000/2\r\na=recvonly\r\nm=video 9 UDP/TLS/RTP/SAVPF 96\r\na=rtpmap:96 H264/90000\r\na=rtpmap:98 VP8/90000\r\n";
    let sec = video::parse_sdp_video_section(sdp).expect("video section present");
    assert_eq!(sec.port, 9);
    // Audio's `a=recvonly` must not leak into video; RFC 4566 default is sendrecv.
    assert_eq!(sec.direction, video::VideoDirection::SendRecv);
    // Payload type 98 is not listed on the m=video line, so only H264 is accepted.
    assert_eq!(sec.codecs, vec!["H264".to_string()]);

    let session_inactive = "v=0\r\no=- 1 1 IN IP4 127.0.0.1\r\ns=-\r\nt=0 0\r\na=inactive\r\nm=video 9 UDP/TLS/RTP/SAVPF 96\r\na=rtpmap:96 H264/90000\r\n";
    let err = video::validate_answer_sdp_for_video(session_inactive, "H264")
        .expect_err("session-level inactive must reject video");
    assert_eq!(err.code(), "live_video_inactive");
}
