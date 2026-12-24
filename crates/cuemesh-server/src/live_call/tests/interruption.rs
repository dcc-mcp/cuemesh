use super::*;

async fn call_fixture(state: &AppState) -> Arc<ActiveCall> {
    let session = open_session_for_agent(state, "voxy").await.unwrap();
    let Json(created) = create_session(
        accounts::ScopedState(state.clone()),
        axum::Extension(cuemesh_core::platform::Principal::local_owner()),
        Json(
            serde_json::from_value(json!({
                "sdp": "v=0\r\no=- 1 1 IN IP4 127.0.0.1\r\n",
                "sessionId": session.id,
            }))
            .unwrap(),
        ),
    )
    .await
    .unwrap();
    state.live_calls.calls.lock().await[created["callId"].as_str().unwrap()].clone()
}

async fn enqueue(state: &AppState, call: &Arc<ActiveCall>, id: &str) -> ActiveLiveRun {
    let at = now();
    let task: TaskRecord = serde_json::from_value(json!({
        "id": id, "session_id": call.session_id, "agent_id": "voxy",
        "kind": "prompt", "source": "live", "prompt": "test prompt",
        "status": "queued", "attempts": 0, "max_attempts": 1,
        "run_after": at, "created_at": at, "updated_at": at,
    }))
    .unwrap();
    state.store.enqueue_task(&task, None).await.unwrap();
    ActiveLiveRun {
        run_id: id.into(),
        prompt_preview: "test prompt".into(),
        started_at_ms: Utc::now().timestamp_millis(),
        last_tool: None,
        latest_update: None,
        tool_count: 0,
    }
}

async fn complete(state: &AppState, status: &str) {
    let mut task = state
        .store
        .claim_next_task(&now(), &timestamp_after_seconds(120), "test")
        .await
        .unwrap()
        .unwrap();
    task.status = status.into();
    task.updated_at = now();
    task.completed_at = Some(now());
    assert!(state
        .store
        .finish_claimed_task(&task, None, None)
        .await
        .unwrap());
}

#[tokio::test]
async fn completion_during_interrupt_preserves_success_and_failure() {
    for status in ["completed", "failed"] {
        let (backend, spoken, _) = StubBackend::ok("v=0\r\n");
        let state = test_state(backend).await;
        let call = call_fixture(&state).await;
        let run = enqueue(&state, &call, "racing").await;
        *call.active_run.lock().await = Some(run);
        let entered = Arc::new(tokio::sync::Notify::new());
        let resume = Arc::new(tokio::sync::Notify::new());
        *call.before_cancel.lock().await = Some((entered.clone(), resume.clone()));
        let interrupted = tokio::spawn({
            let state = state.clone();
            let call = call.clone();
            async move { interrupt_active_run(&state, &call, "client_interrupt").await }
        });
        entered.notified().await;
        complete(&state, status).await;
        if status == "completed" {
            finalize_live_run_success(
                &state,
                &call,
                "racing",
                Utc::now().timestamp_millis(),
                "Answer",
            )
            .await;
        } else {
            finalize_live_run_failure(&call, "racing", "Expected failure").await;
        }
        resume.notify_one();
        assert!(interrupted.await.unwrap().unwrap().is_none());
        let history = call.history.lock().await;
        assert_eq!(
            history
                .1
                .iter()
                .filter(|e| e.event == "live.reply.done")
                .count(),
            1
        );
        assert!(!history.1.iter().any(|e| e.event == "live.interrupted"));
        assert_eq!(spoken.lock().await.len(), 1);
    }
}

#[tokio::test]
async fn stale_active_run_is_skipped_by_http_and_voice_interrupts() {
    for voice in [false, true] {
        let (backend, _, _) = StubBackend::ok("v=0\r\n");
        let state = test_state(backend).await;
        let call = call_fixture(&state).await;
        let stale = enqueue(&state, &call, "stale").await;
        complete(&state, "completed").await;
        let queued = enqueue(&state, &call, "queued").await;
        *call.active_run.lock().await = Some(stale);
        call.queued_runs.lock().await.push_back(queued);
        let path = format!(
            "/api/v1/live/sessions/{}/{}",
            call.call_id,
            if voice { "utterances" } else { "interrupt" }
        );
        let request = Request::builder()
            .method("POST")
            .uri(path)
            .header("content-type", "application/json")
            .body(if voice {
                Body::from(json!({"text":"stop", "utteranceId":"stop-1", "final":true}).to_string())
            } else {
                Body::empty()
            })
            .unwrap();
        let response = router(state.clone()).oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::ACCEPTED);
        let data: Value = serde_json::from_slice(
            &axum::body::to_bytes(response.into_body(), 65536)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(
            data[if voice { "cancelledRunId" } else { "runId" }],
            "queued"
        );
        assert_eq!(
            state
                .store
                .get_task("queued")
                .await
                .unwrap()
                .unwrap()
                .status,
            "cancelled"
        );
        assert_eq!(state.store.list_tasks().await.unwrap().len(), 2);
    }
}

#[tokio::test]
async fn concurrent_interrupts_and_follower_announce_once() {
    let (backend, spoken, _) = StubBackend::ok("v=0\r\n");
    let state = test_state(backend).await;
    let call = call_fixture(&state).await;
    *call.active_run.lock().await = Some(enqueue(&state, &call, "queued").await);
    let (a, b) = tokio::join!(
        interrupt_active_run(&state, &call, "client_interrupt"),
        interrupt_active_run(&state, &call, "voice_stop"),
    );
    assert_eq!(
        usize::from(a.unwrap().is_some()) + usize::from(b.unwrap().is_some()),
        1
    );
    finalize_live_run_cancelled(&call, "queued").await;
    let history = call.history.lock().await;
    for name in ["live.interrupted", "live.reply.done"] {
        assert_eq!(history.1.iter().filter(|e| e.event == name).count(), 1);
    }
    assert_eq!(spoken.lock().await.len(), 1);
}

#[tokio::test]
async fn completion_before_cancel_continues_to_next_queued_run() {
    let (backend, _, _) = StubBackend::ok("v=0\r\n");
    let state = test_state(backend).await;
    let call = call_fixture(&state).await;
    *call.active_run.lock().await = Some(enqueue(&state, &call, "first").await);
    let entered = Arc::new(tokio::sync::Notify::new());
    let resume = Arc::new(tokio::sync::Notify::new());
    *call.before_cancel.lock().await = Some((entered.clone(), resume.clone()));
    let interrupted = tokio::spawn({
        let state = state.clone();
        let call = call.clone();
        async move { interrupt_active_run(&state, &call, "client_interrupt").await }
    });
    entered.notified().await;
    complete(&state, "completed").await;
    call.queued_runs
        .lock()
        .await
        .push_back(enqueue(&state, &call, "next").await);
    resume.notify_one();
    assert_eq!(interrupted.await.unwrap().unwrap().unwrap().run_id, "next");
    assert!(!call.finalized_runs.lock().await.contains("first"));
}

#[tokio::test]
async fn foreign_account_cannot_interrupt_submit_or_hang_up() {
    let (backend, _, stopped) = StubBackend::ok("v=0\r\n");
    let dir = tempfile::tempdir().unwrap();
    let root = test_state(backend)
        .await
        .with_accounts_directory(dir.path().to_owned());
    let (_, token) = root
        .accounts
        .create_account("other", None, BTreeMap::new(), false)
        .unwrap();
    let call = call_fixture(&root).await;
    let app = router(root.clone());
    for (method, suffix) in [
        ("POST", "/interrupt"),
        ("POST", "/utterances"),
        ("DELETE", ""),
    ] {
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri(format!("/api/v1/live/sessions/{}{suffix}", call.call_id))
                    .header("authorization", format!("Bearer {token}"))
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({"text":"stop", "utteranceId":"foreign"}).to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }
    assert!(!stopped.load(std::sync::atomic::Ordering::SeqCst));
    assert!(root.store.list_tasks().await.unwrap().is_empty());
    assert!(root
        .live_calls
        .calls
        .lock()
        .await
        .contains_key(&call.call_id));
}

#[tokio::test]
async fn revoked_and_shutdown_accounts_stop_live_calls() {
    for revoke in [true, false] {
        let (backend, _, stopped) = StubBackend::ok("v=0\r\n");
        let dir = tempfile::tempdir().unwrap();
        let root = test_state(backend.clone())
            .await
            .with_accounts_directory(dir.path().to_owned());
        root.accounts
            .create_account("voice-user", None, BTreeMap::new(), false)
            .unwrap();
        let scoped = root.for_account_id("voice-user").await.unwrap();
        // Move a negotiated fixture transport into the isolated account registry.
        let call = call_fixture(&root).await;
        root.live_calls.calls.lock().await.remove(&call.call_id);
        scoped
            .live_calls
            .calls
            .lock()
            .await
            .insert(call.call_id.clone(), call.clone());
        if revoke {
            root.accounts
                .revoke_account("voice-user", false)
                .await
                .unwrap();
        } else {
            root.accounts.stop_all_live_calls().await;
        }
        assert!(stopped.load(std::sync::atomic::Ordering::SeqCst));
        assert!(call.closed.load(std::sync::atomic::Ordering::SeqCst));
        assert!(scoped.live_calls.is_shutting_down());
    }
}
