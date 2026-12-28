//! Regression contract for live-call hang-up (`DELETE /api/v1/live/sessions/{call_id}`),
//! durable task persistence, cursor-based event replay, idempotent admission retries,
//! and explicit cancellation separation.
use super::*;
mod buddy_actions;
mod recovery;
mod requests;
mod stack;

#[derive(Debug, PartialEq)]
struct SseFrame {
    id: Option<String>,
    event: String,
    data: Value,
}

fn parse_sse_frames(raw: &str) -> Vec<SseFrame> {
    let normalized = raw.replace("\r\n", "\n");
    let mut frames = Vec::new();
    for block in normalized.split("\n\n") {
        let mut id = None;
        let mut event = None;
        let mut data_lines = Vec::new();
        for line in block.lines() {
            if line.is_empty() || line.starts_with(':') {
                continue;
            }
            if let Some(value) = line.strip_prefix("id:") {
                id = Some(value.trim_start().to_owned());
            } else if let Some(value) = line.strip_prefix("event:") {
                event = Some(value.trim_start().to_owned());
            } else if let Some(value) = line.strip_prefix("data:") {
                data_lines.push(value.trim_start());
            }
        }
        if let Some(event) = event {
            let joined = data_lines.join("\n");
            let data = serde_json::from_str(&joined).unwrap_or(Value::Null);
            frames.push(SseFrame { id, event, data });
        }
    }
    frames
}

async fn json_request(
    app: &Router,
    method: &str,
    path: &str,
    body: Option<Value>,
    headers: &[(&str, &str)],
) -> (StatusCode, Value) {
    let mut builder = Request::builder().method(method).uri(path);
    for (name, value) in headers {
        builder = builder.header(*name, *value);
    }
    let payload = match body {
        Some(value) => {
            builder = builder.header("content-type", "application/json");
            Body::from(value.to_string())
        }
        None => Body::empty(),
    };
    let response = app
        .clone()
        .oneshot(builder.body(payload).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 64)
        .await
        .unwrap();
    let data = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap_or(Value::Null)
    };
    (status, data)
}

async fn open_sse(app: &Router, path: &str, headers: &[(&str, &str)]) -> (StatusCode, Body) {
    let mut builder = Request::builder().method("GET").uri(path);
    for (name, value) in headers {
        builder = builder.header(*name, *value);
    }
    let response = app
        .clone()
        .oneshot(builder.body(Body::empty()).unwrap())
        .await
        .unwrap();
    (response.status(), response.into_body())
}

async fn collect_sse(body: Body) -> Vec<SseFrame> {
    let bytes = tokio::time::timeout(
        Duration::from_secs(3),
        axum::body::to_bytes(body, 1024 * 64),
    )
    .await
    .expect("SSE stream should terminate after terminal event")
    .unwrap();
    parse_sse_frames(&String::from_utf8_lossy(&bytes))
}

async fn read_sse(
    app: &Router,
    path: &str,
    headers: &[(&str, &str)],
) -> (StatusCode, Vec<SseFrame>) {
    let (status, body) = open_sse(app, path, headers).await;
    (status, collect_sse(body).await)
}

async fn open_call(state: &AppState) -> (String, String, Arc<ActiveCall>) {
    let session = open_session_for_agent(state, "voxy").await.unwrap();
    let app = router(state.clone());
    let (status, created) = json_request(
        &app,
        "POST",
        "/api/v1/live/sessions",
        Some(json!({
            "sdp": "v=0\r\no=- 1 1 IN IP4 127.0.0.1\r\n",
            "sessionId": session.id,
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let call_id = created["callId"].as_str().unwrap().to_owned();
    let call = state.live_calls.calls.lock().await[&call_id].clone();
    (session.id, call_id, call)
}

async fn admit_voice_turn(app: &Router, call_id: &str, utterance_id: &str, text: &str) -> String {
    let (status, body) = json_request(
        app,
        "POST",
        &format!("/api/v1/live/sessions/{call_id}/utterances"),
        Some(json!({
            "text": text,
            "utteranceId": utterance_id,
            "final": true,
        })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    body["runId"].as_str().unwrap().to_owned()
}

async fn claim_and_start(state: &AppState, session_id: &str, run_id: &str) -> TaskRecord {
    let task = state
        .store
        .claim_next_task(&now(), &timestamp_after_seconds(120), "test-worker")
        .await
        .unwrap()
        .expect("task should be claimable");
    assert_eq!(task.id, run_id);
    let mut user = conversations::message_record(session_id, "user", &task.prompt);
    user.id = format!("msg_{}_user", task.id);
    assert!(state
        .store
        .start_prompt_attempt(&task, &user)
        .await
        .unwrap());
    task
}

async fn finish_completed(state: &AppState, mut task: TaskRecord) {
    task.status = "completed".into();
    task.updated_at = now();
    task.completed_at = Some(now());
    assert!(state
        .store
        .finish_claimed_task(&task, None, None)
        .await
        .unwrap());
}

fn event_types(events: &[Value]) -> Vec<&str> {
    events
        .iter()
        .filter_map(|e| e["event_type"].as_str())
        .collect()
}

#[tokio::test]
async fn hangup_emits_closed_once_and_preserves_persisted_task_states() {
    for target_state in ["queued", "running", "completed"] {
        let (backend, _spoken, stopped) = StubBackend::ok("v=0\r\n");
        let state = test_state(backend).await;
        let app = router(state.clone());
        let (session_id, call_id, call) = open_call(&state).await;

        // Open the SSE subscription before admitting or hanging up so it is guaranteed
        // registered inside `live_call::events` before `DELETE` removes the call.
        let (sse_status, sse_body) = open_sse(
            &app,
            &format!("/api/v1/live/sessions/{call_id}/events?after=0"),
            &[],
        )
        .await;
        assert_eq!(sse_status, StatusCode::OK);
        let live_sse = tokio::spawn(collect_sse(sse_body));

        let run_id = admit_voice_turn(&app, &call_id, "utt_hangup", "Inspect scene").await;
        assert!(
            state
                .live_calls
                .owns_utterance_run(&session_id, &run_id)
                .await
        );
        assert!(
            !state
                .live_calls
                .owns_utterance_run(&session_id, "forged")
                .await
        );

        let claimed = match target_state {
            "queued" => None,
            "running" => Some(claim_and_start(&state, &session_id, &run_id).await),
            "completed" => {
                let task = claim_and_start(&state, &session_id, &run_id).await;
                finish_completed(&state, task).await;
                None
            }
            _ => unreachable!(),
        };

        let (del_status, del_body) = json_request(
            &app,
            "DELETE",
            &format!("/api/v1/live/sessions/{call_id}"),
            None,
            &[],
        )
        .await;
        assert_eq!(del_status, StatusCode::OK);
        assert_eq!(del_body["closed"], true);
        assert_eq!(del_body["callId"], call_id);
        assert!(
            !state
                .live_calls
                .owns_utterance_run(&session_id, &run_id)
                .await
        );
        assert!(stopped.load(std::sync::atomic::Ordering::SeqCst));

        // live.closed is emitted exactly once with reason=client_hangup and ends the SSE stream.
        let sse_frames = live_sse.await.unwrap();
        let closed_frames: Vec<&SseFrame> = sse_frames
            .iter()
            .filter(|f| f.event == "live.closed")
            .collect();
        assert_eq!(
            closed_frames.len(),
            1,
            "state={target_state}: expected exactly one live.closed frame"
        );
        assert_eq!(closed_frames[0].data["callId"], call_id);
        assert_eq!(closed_frames[0].data["reason"], "client_hangup");

        // Duplicate emit and duplicate DELETE cannot produce a second live.closed.
        let _ = call
            .emit(
                "live.closed",
                json!({ "callId": call_id, "reason": "client_hangup" }),
            )
            .await;
        let (dup_status, _) = json_request(
            &app,
            "DELETE",
            &format!("/api/v1/live/sessions/{call_id}"),
            None,
            &[],
        )
        .await;
        assert_eq!(dup_status, StatusCode::NOT_FOUND);
        {
            let history = call.history.lock().await;
            let closed: Vec<&LiveEvent> = history
                .1
                .iter()
                .filter(|e| e.event == "live.closed")
                .collect();
            assert_eq!(closed.len(), 1);
            assert_eq!(closed[0].data["reason"], "client_hangup");
        }

        // Durable task remains in its persisted state and is not cancelled by hang-up.
        let (task_status, task_body) =
            json_request(&app, "GET", &format!("/api/v1/tasks/{run_id}"), None, &[]).await;
        assert_eq!(task_status, StatusCode::OK);
        assert_eq!(task_body["status"], target_state);

        let (ev_status, ev_body) = json_request(
            &app,
            "GET",
            &format!("/api/v1/sessions/{session_id}/events.json?after=-1"),
            None,
            &[],
        )
        .await;
        assert_eq!(ev_status, StatusCode::OK);
        let events = ev_body["events"].as_array().unwrap();
        assert!(
            !event_types(events).contains(&"prompt.cancelled"),
            "state={target_state}: hang-up must not emit prompt.cancelled"
        );
        assert!(
            !event_types(events).contains(&"prompt.cancel_requested"),
            "state={target_state}: hang-up must not emit prompt.cancel_requested"
        );

        // A queued or running task continues independently after transport teardown.
        match target_state {
            "queued" => {
                let task = claim_and_start(&state, &session_id, &run_id).await;
                finish_completed(&state, task).await;
                assert_eq!(
                    state.store.get_task(&run_id).await.unwrap().unwrap().status,
                    "completed"
                );
            }
            "running" => {
                finish_completed(&state, claimed.unwrap()).await;
                assert_eq!(
                    state.store.get_task(&run_id).await.unwrap().unwrap().status,
                    "completed"
                );
            }
            _ => {}
        }
    }
}

#[tokio::test]
async fn reconnecting_sidebar_replays_from_cursor_without_duplicate_admission() {
    let (backend, _spoken, stopped) = StubBackend::ok("v=0\r\n");
    let state = test_state(backend).await;
    let app = router(state.clone());
    let (session_id, call_id, call) = open_call(&state).await;

    let run_id = admit_voice_turn(&app, &call_id, "utt_replay", "Check lighting").await;

    // Initial sidebar sync reads the durable event log and saves its cursor.
    let (status, initial) = json_request(
        &app,
        "GET",
        &format!("/api/v1/sessions/{session_id}/events.json?after=-1"),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let initial_events = initial["events"].as_array().unwrap();
    assert_eq!(
        event_types(initial_events),
        vec!["session.created", "prompt.queued"]
    );
    assert_eq!(initial_events[1]["data"]["run_id"], run_id);
    let cursor = initial["next_after"].as_i64().unwrap();

    // Hang up the live call while the durable run is still queued.
    let (del_status, _) = json_request(
        &app,
        "DELETE",
        &format!("/api/v1/live/sessions/{call_id}"),
        None,
        &[],
    )
    .await;
    assert_eq!(del_status, StatusCode::OK);
    assert!(stopped.load(std::sync::atomic::Ordering::SeqCst));
    {
        let history = call.history.lock().await;
        assert_eq!(
            history
                .1
                .iter()
                .filter(|e| e.event == "live.closed" && e.data["reason"] == "client_hangup")
                .count(),
            1
        );
    }

    // Worker executes and completes the run after hang-up.
    let task = claim_and_start(&state, &session_id, &run_id).await;
    finish_completed(&state, task).await;

    // Reconnecting sidebar resumes strictly after its saved cursor.
    let (status, replayed) = json_request(
        &app,
        "GET",
        &format!("/api/v1/sessions/{session_id}/events.json?after={cursor}"),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let replayed_events = replayed["events"].as_array().unwrap();
    assert_eq!(
        event_types(replayed_events),
        vec!["message.created", "prompt.started", "prompt.completed"]
    );
    let mut prev = cursor;
    for ev in replayed_events {
        let seq = ev["seq"].as_i64().unwrap();
        assert!(seq > prev);
        prev = seq;
        assert_eq!(ev["data"]["run_id"], run_id);
    }

    // Run SSE replay using Last-Event-ID also resumes from the same cursor and closes cleanly.
    let cursor_header = cursor.to_string();
    let (sse_status, frames) = read_sse(
        &app,
        &format!("/api/v1/runs/{run_id}/events"),
        &[("last-event-id", &cursor_header)],
    )
    .await;
    assert_eq!(sse_status, StatusCode::OK);
    let (control_frames, data_frames): (Vec<_>, Vec<_>) =
        frames.iter().partition(|f| f.event == "live.config");
    assert_eq!(control_frames.len(), 1);
    let frame_events: Vec<&str> = data_frames.iter().map(|f| f.event.as_str()).collect();
    assert_eq!(
        frame_events,
        vec!["message.created", "prompt.started", "prompt.completed"]
    );
    let mut prev_id = cursor;
    for frame in &data_frames {
        let seq: i64 = frame.id.as_deref().unwrap().parse().unwrap();
        assert!(seq > prev_id);
        prev_id = seq;
        assert_eq!(frame.data["run_id"], run_id);
    }

    // No duplicate task was admitted across hang-up and reconnect.
    assert_eq!(state.store.list_tasks().await.unwrap().len(), 1);
}

#[tokio::test]
async fn idempotent_retry_returns_original_run_without_duplicating() {
    let (backend, _spoken, stopped) = StubBackend::ok("v=0\r\n");
    let state = test_state(backend).await;
    let app = router(state.clone());
    let (session_id, call_id, _call) = open_call(&state).await;

    // 1. Retrying the same live utteranceId on the open call returns the original runId.
    let voice_run_id = admit_voice_turn(&app, &call_id, "utt_idem_1", "Rename mesh").await;
    let voice_retry_id = admit_voice_turn(&app, &call_id, "utt_idem_1", "Rename mesh").await;
    assert_eq!(voice_retry_id, voice_run_id);

    // 2. Durable session run admitted with Idempotency-Key survives hang-up and replays identically.
    let run_payload = json!({ "content": "Save incremental version" });
    let (s1, r1) = json_request(
        &app,
        "POST",
        &format!("/api/v1/sessions/{session_id}/runs"),
        Some(run_payload.clone()),
        &[("idempotency-key", "idem_hangup_1")],
    )
    .await;
    assert_eq!(s1, StatusCode::ACCEPTED);
    let durable_run_id = r1["id"].as_str().unwrap().to_owned();

    // Hang up the live call.
    let (del_status, _) = json_request(
        &app,
        "DELETE",
        &format!("/api/v1/live/sessions/{call_id}"),
        None,
        &[],
    )
    .await;
    assert_eq!(del_status, StatusCode::OK);
    assert!(stopped.load(std::sync::atomic::Ordering::SeqCst));

    // Retrying the closed call's utterance endpoint is rejected without creating a run.
    let (closed_status, _) = json_request(
        &app,
        "POST",
        &format!("/api/v1/live/sessions/{call_id}/utterances"),
        Some(json!({
            "text": "Rename mesh",
            "utteranceId": "utt_idem_1",
            "final": true,
        })),
        &[],
    )
    .await;
    assert_eq!(closed_status, StatusCode::NOT_FOUND);

    // Retrying the durable admission key after hang-up returns the original run and state.
    let (s2, r2) = json_request(
        &app,
        "POST",
        &format!("/api/v1/sessions/{session_id}/runs"),
        Some(run_payload),
        &[("idempotency-key", "idem_hangup_1")],
    )
    .await;
    assert_eq!(s2, StatusCode::ACCEPTED);
    assert_eq!(r2["id"], durable_run_id);
    assert_eq!(r2["status"], "queued");

    let tasks = state.store.list_tasks().await.unwrap();
    assert_eq!(tasks.len(), 2);

    let (ev_status, ev_body) = json_request(
        &app,
        "GET",
        &format!("/api/v1/sessions/{session_id}/events.json?after=-1"),
        None,
        &[],
    )
    .await;
    assert_eq!(ev_status, StatusCode::OK);
    let queued: Vec<&Value> = ev_body["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["event_type"] == "prompt.queued")
        .collect();
    assert_eq!(queued.len(), 2);
}

#[tokio::test]
async fn explicit_cancel_is_distinct_from_hangup() {
    for endpoint in ["tasks", "runs"] {
        for running in [false, true] {
            let (backend, _spoken, stopped) = StubBackend::ok("v=0\r\n");
            let state = test_state(backend).await;
            let app = router(state.clone());
            let (session_id, call_id, call) = open_call(&state).await;

            let run_id = admit_voice_turn(&app, &call_id, "utt_cancel", "Export scene").await;
            if running {
                let _ = claim_and_start(&state, &session_id, &run_id).await;
            }

            // Hang up first and confirm transport closure does not cancel the run.
            let (del_status, _) = json_request(
                &app,
                "DELETE",
                &format!("/api/v1/live/sessions/{call_id}"),
                None,
                &[],
            )
            .await;
            assert_eq!(del_status, StatusCode::OK);
            assert!(stopped.load(std::sync::atomic::Ordering::SeqCst));

            let expected_after_hangup = if running { "running" } else { "queued" };
            assert_eq!(
                state.store.get_task(&run_id).await.unwrap().unwrap().status,
                expected_after_hangup
            );
            let (status, before_cancel) = json_request(
                &app,
                "GET",
                &format!("/api/v1/sessions/{session_id}/events.json?after=-1"),
                None,
                &[],
            )
            .await;
            assert_eq!(status, StatusCode::OK);
            assert!(!event_types(before_cancel["events"].as_array().unwrap())
                .contains(&"prompt.control"));
            let hangup_cursor = before_cancel["next_after"].as_i64().unwrap();

            // Explicit cancel endpoint transitions the persisted task/run and appends its event.
            let cancel_path = format!("/api/v1/{endpoint}/{run_id}/cancel");
            let (cancel_status, cancel_body) = json_request(
                &app,
                "POST",
                &cancel_path,
                None,
                &[("Idempotency-Key", "cancel-once")],
            )
            .await;
            assert_eq!(cancel_status, StatusCode::OK);
            let (expected_status, expected_event) = if running {
                ("cancel_requested", "prompt.cancel_requested")
            } else {
                ("cancelled", "prompt.cancelled")
            };
            assert_eq!(cancel_body["status"], expected_status);
            assert_eq!(
                state.store.get_task(&run_id).await.unwrap().unwrap().status,
                expected_status
            );

            let (status, after_cancel) = json_request(
                &app,
                "GET",
                &format!("/api/v1/sessions/{session_id}/events.json?after={hangup_cursor}"),
                None,
                &[],
            )
            .await;
            assert_eq!(status, StatusCode::OK);
            let events = after_cancel["events"].as_array().unwrap();
            assert_eq!(event_types(events), vec!["prompt.control", expected_event]);
            assert_eq!(events[0]["data"]["kind"], "cancel");
            assert_eq!(events[0]["data"]["run_id"], run_id);
            assert_eq!(events[0]["data"]["actor"], "local-owner");
            assert_eq!(events[0]["data"]["outcome"], expected_status);
            let (status, replay) = json_request(
                &app,
                "POST",
                &format!("/api/v1/runs/{run_id}/control"),
                Some(json!({"kind":"cancel","idempotency_key":"cancel-once"})),
                &[],
            )
            .await;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(replay, events[0]["data"]);
            assert_eq!(
                state.store.event_cursor(&session_id).await.unwrap(),
                after_cancel["next_after"]
            );

            // Hang-up event remained a single client_hangup record with no cancellation reason.
            let history = call.history.lock().await;
            let closed: Vec<&LiveEvent> = history
                .1
                .iter()
                .filter(|e| e.event == "live.closed")
                .collect();
            assert_eq!(closed.len(), 1);
            assert_eq!(closed[0].data["reason"], "client_hangup");
        }
    }
}
