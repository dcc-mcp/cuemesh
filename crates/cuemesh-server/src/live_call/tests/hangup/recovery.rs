//! Router regressions for lost voice offers and upstream termination.
use super::*;

const START: &str = "/api/v1/live/sessions";

fn proof() -> String {
    format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple())
}

fn offer(session: &str, key: &str) -> Value {
    json!({"sessionId":session,"agentId":"voxy","sdp":"v=0\r\n","startProof":key})
}

async fn post(app: &Router, body: Value) -> (StatusCode, Value) {
    json_request(app, "POST", START, Some(body), &[]).await
}

async fn read(app: &Router, id: &str) -> (StatusCode, Value) {
    json_request(app, "GET", &format!("{START}/{id}"), None, &[]).await
}

#[tokio::test]
async fn lost_offer_recovers_once_without_replaying_the_old_answer() {
    let (backend, _, _) = StubBackend::ok("v=0\r\ns=first-answer\r\n");
    let state = test_state(backend.clone()).await;
    let session = open_session_for_agent(&state, "voxy").await.unwrap().id;
    let app = router(state.clone());
    let first = proof();
    let (status, admitted) = post(&app, offer(&session, &first)).await;
    assert_eq!(status, StatusCode::OK);
    let id = admitted["callId"].as_str().unwrap();
    let (_, events) = open_sse(&app, &format!("{START}/{id}/events"), &[]).await;
    // Only the fixture sees the first receipt. The retry knows no call ID.
    *backend.result.lock().await = Some(Ok("v=0\r\ns=fresh-answer\r\n".into()));
    let next = proof();
    let mut retry = offer(&session, &next);
    retry["sdp"] = json!("v=0\r\ns=new-offer\r\n");
    retry["previousStartProof"] = json!(first);
    let (status, fresh) = post(&app, retry.clone()).await;
    assert_eq!(status, StatusCode::OK);
    assert_ne!(fresh["callId"], id);
    assert_eq!(fresh["sessionId"], session);
    assert_eq!(fresh["reconnected"], true);
    assert_eq!(fresh["sdp"], "v=0\r\ns=fresh-answer\r\n");
    assert_eq!(read(&app, id).await.0, StatusCode::NOT_FOUND);
    let frames = collect_sse(events).await;
    assert_eq!(frames.last().unwrap().data["reason"], "replaced");
    let (status, conflict) = post(&app, retry).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(conflict["code"], "call_in_progress");
    let (status, view) = read(&app, fresh["callId"].as_str().unwrap()).await;
    assert_eq!(status, StatusCode::OK);
    let (_, list) = json_request(&app, "GET", START, None, &[]).await;
    assert_eq!(list["sessions"].as_array().unwrap().len(), 1);
    for key in [&first, &next] {
        for payload in [&admitted, &fresh, &conflict, &view, &list] {
            assert!(!payload.to_string().contains(key));
        }
        assert!(!frames.iter().any(|f| f.data.to_string().contains(key)));
    }
    assert!(!conflict.to_string().contains("answer"));
    state.live_calls.stop_all().await;
}

#[tokio::test]
async fn legacy_and_unrelated_offers_cannot_evict_a_protected_call() {
    let (backend, _, stopped) = StubBackend::ok("v=0\r\n");
    let state = test_state(backend).await;
    let session = open_session_for_agent(&state, "voxy").await.unwrap().id;
    let app = router(state.clone());
    let key = proof();
    let (_, admitted) = post(&app, offer(&session, &key)).await;
    let id = admitted["callId"].as_str().unwrap();
    let mut other = offer(&session, &proof());
    other["previousStartProof"] = json!(proof());
    for input in [
        json!({"sdp":"v=0","sessionId":session}),
        offer(&session, &key),
        other,
        json!({"sdp":"v=0","sessionId":session,"replaceExisting":true}),
    ] {
        let (status, err) = post(&app, input).await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(err["code"], "call_in_progress");
        assert!(!err.to_string().contains(&key));
        assert!(!stopped.load(std::sync::atomic::Ordering::SeqCst));
    }
    assert_eq!(read(&app, id).await.0, StatusCode::OK);
    state.live_calls.stop_all().await;
}

#[tokio::test]
async fn invalid_proofs_are_rejected_before_any_negotiation() {
    let (backend, _, _) = StubBackend::ok("v=0\r\n");
    let state = test_state(backend).await;
    let room = open_session_for_agent(&state, "voxy").await.unwrap().id;
    let app = router(state.clone());
    let secret = proof();
    for input in [
        offer(&room, "short"),
        offer(&room, &"z".repeat(64)),
        offer(&room, &"A".repeat(64)),
        json!({"sdp":"v=0","startProof":secret}),
        json!({"sdp":"v=0","sessionId":room,"previousStartProof":secret}),
        json!({"sdp":"v=0","sessionId":room,"startProof":secret,"previousStartProof":secret}),
        json!({"sdp":"v=0","sessionId":room,"startProof":secret,"replaceExisting":true}),
    ] {
        let (status, err) = post(&app, input).await;
        assert!(status.is_client_error());
        assert!(!err.to_string().contains(&secret));
    }
    assert!(state.live_calls.active_session_ids().await.is_empty());
}

#[tokio::test]
async fn presentation_is_scoped_to_the_original_principal_session_and_agent() {
    let (backend, _, stopped) = StubBackend::ok("v=0\r\n");
    let state = test_state(backend).await;
    let a = open_session_for_agent(&state, "voxy").await.unwrap().id;
    let b = open_session_for_agent(&state, "voxy").await.unwrap().id;
    let app = router(state.clone());
    let key = proof();
    let (_, first) = post(&app, offer(&a, &key)).await;
    let (_, second) = post(&app, offer(&b, &proof())).await;
    let mut recovery = offer(&a, &proof());
    recovery["previousStartProof"] = json!(key);
    assert!(state.allows_anonymous_owner());
    let relay = router(state.relay_ingress());
    assert_eq!(
        post(&relay, recovery.clone()).await.0,
        StatusCode::UNAUTHORIZED
    );
    for field in ["subject", "tenant", "workspace"] {
        let mut principal = cuemesh_core::platform::Principal::local_owner();
        let value = match field {
            "subject" => &mut principal.subject_id,
            "tenant" => &mut principal.tenant_id,
            _ => &mut principal.workspace_id,
        };
        *value = "different-caller".into();
        let err = create_session(
            accounts::ScopedState(state.clone()),
            axum::Extension(principal),
            Json(serde_json::from_value(recovery.clone()).unwrap()),
        )
        .await
        .unwrap_err();
        assert_eq!(err.code(), "call_in_progress");
    }
    recovery["sessionId"] = json!(b);
    assert_eq!(post(&app, recovery.clone()).await.0, StatusCode::CONFLICT);
    recovery["sessionId"] = json!(a);
    recovery["agentId"] = json!("other");
    assert_eq!(post(&app, recovery).await.0, StatusCode::CONFLICT);
    assert!(!stopped.load(std::sync::atomic::Ordering::SeqCst));
    for receipt in [first, second] {
        assert_eq!(
            read(&app, receipt["callId"].as_str().unwrap()).await.0,
            StatusCode::OK
        );
    }
    state.live_calls.stop_all().await;
}

#[tokio::test]
async fn proof_cannot_claim_a_legacy_call_and_absent_call_allows_normal_dial() {
    let (backend, _, stopped) = StubBackend::ok("v=0\r\n");
    let state = test_state(backend).await;
    let (room, id, _) = open_call(&state).await;
    let app = router(state.clone());
    let mut retry = offer(&room, &proof());
    retry["previousStartProof"] = json!(proof());
    assert_eq!(post(&app, retry.clone()).await.0, StatusCode::CONFLICT);
    assert!(!stopped.load(std::sync::atomic::Ordering::SeqCst));
    assert_eq!(
        json_request(&app, "DELETE", &format!("{START}/{id}"), None, &[])
            .await
            .0,
        StatusCode::OK
    );
    let (status, fresh) = post(&app, retry).await;
    assert_eq!(status, StatusCode::OK);
    assert_ne!(fresh["callId"], id);
    state.live_calls.stop_all().await;
}

/// Replace only process I/O. The normal reader, event route and registry run unchanged.
struct VoicePipe {
    inner: Arc<StubBackend>,
    input: Mutex<Option<tokio::io::DuplexStream>>,
}

impl LiveCallBackend for VoicePipe {
    fn negotiate<'a>(
        &'a self,
        req: NegotiateRequest,
    ) -> Pin<Box<dyn Future<Output = Result<NegotiatedUpstream, LiveCallError>> + Send + 'a>> {
        Box::pin(async move {
            let mut result = self.inner.negotiate(req.clone()).await?;
            if let Some(pipe) = self.input.lock().await.take() {
                let (messages, _) = DefaultLiveCallBackend::read_codex_events(
                    BufReader::new(pipe),
                    &req,
                    "qa-thread",
                );
                result.server_utterances = Some(messages);
            }
            Ok(result)
        })
    }
}

async fn pipe_state() -> (
    AppState,
    tokio::io::DuplexStream,
    Arc<std::sync::atomic::AtomicBool>,
) {
    let (inner, _, stopped) = StubBackend::ok("v=0\r\n");
    let (tx, rx) = tokio::io::duplex(4096);
    let state = test_state(Arc::new(VoicePipe {
        inner,
        input: Mutex::new(Some(rx)),
    }))
    .await;
    (state, tx, stopped)
}

async fn expire(pipe: &mut tokio::io::DuplexStream, thread: &str, reason: &str) {
    let frame =
        json!({"method":"thread/realtime/closed","params":{"threadId":thread,"reason":reason}});
    pipe.write_all(format!("{frame}\n").as_bytes())
        .await
        .unwrap();
}

#[tokio::test]
async fn provider_expiry_and_eof_retire_one_exact_call_and_allow_one_redial() {
    for (reason, expected) in [
        (Some("session_expired"), "session_expired"),
        (Some("untrusted provider detail"), "provider_closed"),
        (None, "provider_disconnected"),
    ] {
        let (state, mut pipe, stopped) = pipe_state().await;
        let (room, id, old) = open_call(&state).await;
        let app = router(state.clone());
        let (status, stream) = open_sse(&app, &format!("{START}/{id}/events"), &[]).await;
        assert_eq!(status, StatusCode::OK);
        expire(&mut pipe, "other-thread", "session_expired").await;
        if let Some(raw) = reason {
            expire(&mut pipe, "qa-thread", raw).await;
        } else {
            pipe.shutdown().await.unwrap();
        }
        let frames = collect_sse(stream).await;
        assert_eq!(frames.first().unwrap().event, "live.connected");
        assert_eq!(
            frames.iter().filter(|f| f.event == "live.closed").count(),
            1
        );
        let end = frames.last().unwrap();
        assert_eq!(end.event, "live.closed");
        assert_eq!(end.data["reason"], expected);
        assert_eq!(end.data["callId"], id);
        assert_eq!(end.data["sessionId"], room);
        assert!(!end.data.to_string().contains("untrusted"));
        assert!(stopped.load(std::sync::atomic::Ordering::SeqCst));
        assert!(old.closed.load(std::sync::atomic::Ordering::SeqCst));
        assert_eq!(read(&app, &id).await.0, StatusCode::NOT_FOUND);
        let (status, next) = post(&app, offer(&room, &proof())).await;
        assert_eq!(status, StatusCode::OK);
        assert_ne!(next["callId"], id);
        assert_eq!(next["sessionId"], room);
        assert_eq!(next["reconnected"], true);
        state.live_calls.stop_all().await;
    }
}

#[tokio::test]
async fn late_provider_close_cannot_retire_a_successor_or_duplicate_terminal_events() {
    let (state, mut pipe, _) = pipe_state().await;
    let room = open_session_for_agent(&state, "voxy").await.unwrap().id;
    let app = router(state.clone());
    let key = proof();
    let (_, first) = post(&app, offer(&room, &key)).await;
    let old_id = first["callId"].as_str().unwrap();
    let old = state.live_calls.calls.lock().await[old_id].clone();
    let mut retry = offer(&room, &proof());
    retry["previousStartProof"] = json!(key);
    let (status, next) = post(&app, retry).await;
    assert_eq!(status, StatusCode::OK);
    expire(&mut pipe, "qa-thread", "session_expired").await;
    // The reader drops its pipe only after delivering the late notification.
    let mut byte = [0u8; 1];
    assert_eq!(
        timeout(
            Duration::from_secs(2),
            tokio::io::AsyncReadExt::read(&mut pipe, &mut byte)
        )
        .await
        .unwrap()
        .unwrap(),
        0
    );
    let current = next["callId"].as_str().unwrap();
    assert_eq!(read(&app, current).await.0, StatusCode::OK);
    assert_eq!(state.live_calls.by_session.lock().await[&room], current);
    let history = old.history.lock().await;
    assert_eq!(
        history
            .1
            .iter()
            .filter(|f| f.event == "live.closed")
            .count(),
        1
    );
    assert_eq!(history.1.last().unwrap().data["reason"], "replaced");
    drop(history);
    state.live_calls.stop_all().await;
}

#[tokio::test]
async fn lost_http_answer_and_overlapping_retries_admit_one_fresh_call() {
    let (backend, _, _) = StubBackend::ok("v=0\r\n");
    let state = test_state(backend).await;
    let session = open_session_for_agent(&state, "voxy").await.unwrap().id;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}{START}", listener.local_addr().unwrap());
    let server = axum::serve(listener, router(state.clone()));
    let exercise = async {
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap();
        let first = proof();
        let response = client
            .post(&url)
            .json(&offer(&session, &first))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        // Drop the original answer without ever deserializing its body.
        drop(response);
        let id = state.live_calls.by_session.lock().await[&session].clone();
        let old = state.live_calls.calls.lock().await[&id].clone();
        let gate = old.admission.lock().await;
        let final_cleanup = old.video.lock().await;
        let mut retry = offer(&session, &proof());
        retry["previousStartProof"] = json!(first);
        let request = client.post(&url).json(&retry).send();
        tokio::pin!(request);
        let wait = async {
            while !old.closed.load(std::sync::atomic::Ordering::SeqCst) {
                tokio::task::yield_now().await;
            }
        };
        tokio::select! {
            _ = &mut request => panic!("retirement bypassed the in-flight admission fence"),
            _ = wait => {}
        }
        let raced = client.post(&url).json(&retry).send().await.unwrap();
        assert_eq!(raced.status(), StatusCode::CONFLICT);
        drop(gate);
        while state
            .live_calls
            .by_session
            .lock()
            .await
            .contains_key(&session)
        {
            tokio::task::yield_now().await;
        }
        // The old ID is gone, but the claimant still owns the negotiation.
        let duplicate = client.post(&url).json(&retry).send().await.unwrap();
        assert_eq!(duplicate.status(), StatusCode::CONFLICT);
        drop(final_cleanup);
        let accepted = request.await.unwrap();
        assert_eq!(accepted.status(), StatusCode::OK);
        let fresh = accepted.json::<Value>().await.unwrap();
        assert_ne!(fresh["callId"], id);
        assert_eq!(fresh["sessionId"], session);
        // Losing an event connection does not transfer ownership or end a call.
        let events = client
            .get(format!(
                "{url}/{}/events",
                fresh["callId"].as_str().unwrap()
            ))
            .send()
            .await
            .unwrap();
        assert_eq!(events.status(), StatusCode::OK);
        drop(events);
        let replay = client.post(&url).json(&retry).send().await.unwrap();
        assert_eq!(replay.status(), StatusCode::CONFLICT);
        let list = client
            .get(&url)
            .send()
            .await
            .unwrap()
            .json::<Value>()
            .await
            .unwrap();
        assert_eq!(list["sessions"].as_array().unwrap().len(), 1);
        assert_eq!(list["sessions"][0]["callId"], fresh["callId"]);
        state.live_calls.stop_all().await;
    };
    tokio::select! {
        _ = async { server.await.unwrap() } => panic!("loopback server stopped early"),
        result = timeout(Duration::from_secs(10), exercise) => result.unwrap(),
    }
}

#[tokio::test]
async fn slow_recovery_is_bounded_and_retirement_survives_the_request() {
    let (backend, _, stopped) = StubBackend::ok("v=0\r\n");
    let state = test_state(backend).await;
    let session = open_session_for_agent(&state, "voxy").await.unwrap().id;
    let app = router(state.clone());
    let key = proof();
    let (_, receipt) = post(&app, offer(&session, &key)).await;
    let old = state.live_calls.calls.lock().await[receipt["callId"].as_str().unwrap()].clone();
    let mut events = old.events_tx.subscribe();
    let gate = old.admission.lock().await;
    let mut retry = offer(&session, &proof());
    retry["previousStartProof"] = json!(key);
    let request = post(&app, retry.clone());
    tokio::pin!(request);
    let fence = async {
        while !old.closed.load(std::sync::atomic::Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
    };
    tokio::select! {
        _ = &mut request => panic!("unfenced cleanup"),
        result = timeout(Duration::from_secs(2), fence) => result.unwrap()
    }
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(4)).await;
    assert_eq!(request.await.0, StatusCode::SERVICE_UNAVAILABLE);
    tokio::time::resume();
    assert!(!stopped.load(std::sync::atomic::Ordering::SeqCst));
    drop(gate);
    let end = timeout(Duration::from_secs(2), events.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(end.event, "live.closed");
    assert!(stopped.load(std::sync::atomic::Ordering::SeqCst));
    assert_eq!(post(&app, retry).await.0, StatusCode::OK);
    state.live_calls.stop_all().await;
}
