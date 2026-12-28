//! A selected process can be replaced without changing its public tuple.
use super::*;
use axum::routing::post;
use std::sync::Mutex as StdMutex;

struct Gateway {
    row: Arc<StdMutex<Value>>,
    probes: Arc<AtomicU32>,
    worker: tokio::task::JoinHandle<()>,
}

impl Drop for Gateway {
    fn drop(&mut self) {
        self.worker.abort();
    }
}

impl Gateway {
    async fn attach(state: &mut AppState, replace_during_offer: bool) -> Self {
        let row = Arc::new(StdMutex::new(json!({
            "instance_id":"second", "instance_short":"right", "host_pid":712,
            "host":"127.0.0.1", "dcc_type":"blender", "status":"available", "stale":false,
            "launch_id":"first-launch", "started_at":12, "port":321,
            "mcp_url":"http://127.0.0.1:321/private-route"
        })));
        let probes = Arc::new(AtomicU32::new(0));
        let reads = Arc::new(AtomicU32::new(0));
        let (registration, calls) = (row.clone(), probes.clone());
        let app = axum::Router::new()
            .route(
                "/v1/instances",
                get(move || {
                    let mut current = registration.lock().unwrap().clone();
                    if replace_during_offer && reads.fetch_add(1, Ordering::SeqCst) > 0 {
                        current["launch_id"] = json!("during-signaling");
                    }
                    async move { Json(json!({"instances":[current]})) }
                }),
            )
            .route(
                "/v1/call",
                post(move || {
                    calls.fetch_add(1, Ordering::SeqCst);
                    // Even an unexpected inspection must stop before a provider.
                    async { (StatusCode::FORBIDDEN, Json(json!({"error":"blocked"}))) }
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        state.dcc_mcp_adapter = Arc::new(
            DccMcpAdapter::new(format!("http://{}", listener.local_addr().unwrap())).unwrap(),
        );
        let worker = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Self {
            row,
            probes,
            worker,
        }
    }
}

async fn start(state: &AppState, session: &str) -> String {
    let offer = offer(session);
    let (status, started) = request(state, "POST", BOUND, offer.clone()).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(started["dccTarget"], offer["dccTarget"]);
    let path = format!(
        "/api/v1/live/sessions/{}",
        started["callId"].as_str().unwrap()
    );
    let (_, current) = request(state, "GET", &path, Value::Null).await;
    assert_eq!(current["dccTarget"], offer["dccTarget"]);
    for value in [started, current] {
        for field in ["first-launch", "private-route", "launchFingerprint"] {
            assert!(!value.to_string().contains(field));
        }
    }
    path
}

async fn say(state: &AppState, path: &str, key: &str) -> (StatusCode, Value) {
    request(
        state,
        "POST",
        &format!("{path}/utterances"),
        json!({"text":format!("inspect the selection {key}"),"utteranceId":key,"final":true}),
    )
    .await
}

#[tokio::test]
async fn a_lost_start_response_cannot_rebind_a_recycled_process() {
    let (backend, _, stopped) = StubBackend::ok("v=0\r\n");
    let mut state = test_state(backend).await;
    let gateway = Gateway::attach(&mut state, false).await;
    let session = open_session_for_agent(&state, "voxy").await.unwrap().id;
    let proof = || format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());
    let mut first = offer(&session);
    first["startProof"] = json!(proof());
    let (code, old) = request(&state, "POST", BOUND, first.clone()).await;
    assert_eq!(code, StatusCode::OK);
    gateway.row.lock().unwrap()["launch_id"] = json!("second-launch");
    let mut retry = offer(&session);
    retry["startProof"] = json!(proof());
    retry["previousStartProof"] = first["startProof"].clone();
    let (code, _) = request(&state, "POST", BOUND, retry.clone()).await;
    assert_eq!(code, StatusCode::CONFLICT);
    assert!(!stopped.load(Ordering::SeqCst));

    gateway.row.lock().unwrap()["launch_id"] = json!("first-launch");
    let (code, recovered) = request(&state, "POST", BOUND, retry).await;
    assert_eq!(code, StatusCode::OK);
    assert_ne!(recovered["callId"], old["callId"]);
    assert_eq!(recovered["dccTarget"], old["dccTarget"]);
    state.live_calls.stop_all().await;
}

#[tokio::test]
async fn replacement_during_signaling_stops_the_negotiated_peer() {
    let (backend, _, stopped) = StubBackend::ok("v=0\r\n");
    let mut state = test_state(backend).await;
    let _gateway = Gateway::attach(&mut state, true).await;
    let session = open_session_for_agent(&state, "voxy").await.unwrap().id;
    let (status, error) = request(&state, "POST", BOUND, offer(&session)).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(error["code"], "dcc_target_changed");
    assert!(stopped.load(Ordering::SeqCst));
    assert!(state.live_calls.active_session_ids().await.is_empty());
}

#[tokio::test]
async fn call_pins_launch_and_route_without_publishing_or_reusing_them() {
    let (backend, _, _) = StubBackend::ok("v=0\r\n");
    let mut state = test_state(backend).await;
    let gateway = Gateway::attach(&mut state, false).await;
    let session = open_session_for_agent(&state, "voxy").await.unwrap().id;
    let mut forged = offer(&session);
    forged["dccTarget"]["launchFingerprint"] = json!("caller-chosen");
    assert!(request(&state, "POST", BOUND, forged)
        .await
        .0
        .is_client_error());

    let path = start(&state, &session).await;
    gateway.row.lock().unwrap()["scene"] = json!("another scene");
    assert_eq!(say(&state, &path, "first").await.0, StatusCode::ACCEPTED);
    let original = gateway.row.lock().unwrap().clone();
    for (key, value) in [
        ("launch_id", json!("second-launch")),
        ("launch_id", Value::Null),
        ("started_at", json!(13)),
        ("port", json!(322)),
        ("mcp_url", json!("http://127.0.0.1:321/other")),
    ] {
        let mut row = original.clone();
        row[key] = value;
        *gateway.row.lock().unwrap() = row;
        let (status, error) = say(&state, &path, key).await;
        assert_eq!(status, StatusCode::CONFLICT, "{key}");
        assert_eq!(error["code"], "dcc_target_changed");
    }
    let tasks = state.store.list_tasks().await.unwrap();
    assert_eq!(tasks.len(), 1);
    let context = tasks[0].context.as_ref().unwrap().to_string();
    assert!(!context.contains("first-launch") && !context.contains("private-route"));
    assert_eq!(
        request(&state, "DELETE", &path, Value::Null).await.0,
        StatusCode::OK
    );
    gateway.row.lock().unwrap()["launch_id"] = json!("second-launch");
    let fresh = start(&state, &session).await;
    assert_eq!(say(&state, &fresh, "fresh").await.0, StatusCode::ACCEPTED);
    request(&state, "DELETE", &fresh, Value::Null).await;
}

#[tokio::test]
async fn queued_run_cannot_borrow_another_launch_or_call_at_inspection() {
    let (backend, _, _) = StubBackend::ok("v=0\r\n");
    let mut state = test_state(backend).await;
    let gateway = Gateway::attach(&mut state, false).await;
    let session = open_session_for_agent(&state, "voxy").await.unwrap().id;
    let path = start(&state, &session).await;
    let (status, _) = say(&state, &path, "queued").await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let mut task = state
        .store
        .claim_next_task(&now(), &timestamp_after_seconds(120), "qa")
        .await
        .unwrap()
        .unwrap();
    let user = conversations::message_record(&session, "user", &task.prompt);
    let inspect = async |task: &TaskRecord| {
        crate::prompt_acp_session(
            &state,
            task,
            &session,
            &user,
            &mut images::publication::Turn::default(),
        )
        .await
        .is_err()
    };
    gateway.row.lock().unwrap()["launch_id"] = json!("second-launch");
    assert!(inspect(&task).await);
    assert_eq!(gateway.probes.load(Ordering::SeqCst), 0);

    request(&state, "DELETE", &path, Value::Null).await;
    let fresh = start(&state, &session).await;
    task.context.as_mut().unwrap()["attrs"]["call_id"] = json!(fresh.rsplit('/').next().unwrap());
    assert!(inspect(&task).await);
    assert_eq!(gateway.probes.load(Ordering::SeqCst), 0);
    request(&state, "DELETE", &fresh, Value::Null).await;
}
