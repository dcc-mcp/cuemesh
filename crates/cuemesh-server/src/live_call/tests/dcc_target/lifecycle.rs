//! Delayed admission and pending approvals in a shared conversation.
use super::*;

mod approvals;

struct Guard(Arc<AtomicU32>, tokio::task::JoinHandle<()>);
impl Drop for Guard {
    fn drop(&mut self) {
        self.1.abort();
    }
}

async fn fixture() -> (AppState, Arc<ActiveCall>, Arc<Transcripts>, Guard) {
    let accounts_dir = tempfile::tempdir().expect("accounts tempdir");
    fixture_with_accounts_dir(accounts_dir.path().to_path_buf()).await
}

async fn fixture_with_accounts_dir(
    accounts_dir: std::path::PathBuf,
) -> (AppState, Arc<ActiveCall>, Arc<Transcripts>, Guard) {
    let (inner, _, _) = StubBackend::ok("v=0\r\n");
    let backend = Arc::new(Transcripts {
        inner,
        input: Mutex::new(None),
    });
    let mut state = test_state_with_accounts_dir(backend.clone(), accounts_dir).await;
    let (pid, worker) = registry(&mut state).await;
    let room = open_session_for_agent(&state, "voxy").await.unwrap().id;
    let (status, data) = request(&state, "POST", BOUND, offer(&room)).await;
    assert_eq!(status, StatusCode::OK);
    let call = state.live_calls.calls.lock().await[data["callId"].as_str().unwrap()].clone();
    (state, call, backend, Guard(pid, worker))
}

async fn say(
    state: &AppState,
    call: &ActiveCall,
    id: &str,
    text: &str,
) -> Result<(StatusCode, Json<Value>), LiveCallError> {
    post_utterance(
        accounts::ScopedState(state.clone()),
        axum::Extension(cuemesh_core::platform::Principal::local_owner()),
        Path(call.call_id.clone()),
        Json(serde_json::from_value(json!({"text":text, "utteranceId":id})).unwrap()),
    )
    .await
}

// Keep the request future on this task so a worker cannot clear it on a 250 ms tick.
async fn pending(
    state: &AppState,
    call: &ActiveCall,
) -> (
    String,
    String,
    impl Future<Output = Result<Option<Value>, ServerError>>,
) {
    pending_options(
        state,
        call,
        json!([
            {"optionId":"accept","name":"Allow once","kind":"allow_once"},
            {"optionId":"decline","name":"Decline","kind":"reject_once"}
        ]),
    )
    .await
}

async fn pending_options(
    state: &AppState,
    call: &ActiveCall,
    options: Value,
) -> (
    String,
    String,
    impl Future<Output = Result<Option<Value>, ServerError>>,
) {
    let params = json!({
        "toolCall": {
            "title": "Read scene",
            "kind": "read"
        },
        "options": options
    });
    pending_with_params(state, call, params).await
}

async fn pending_with_params(
    state: &AppState,
    call: &ActiveCall,
    params: Value,
) -> (
    String,
    String,
    impl Future<Output = Result<Option<Value>, ServerError>>,
) {
    let (_, Json(turn)) = say(state, call, "first", "inspect the scene")
        .await
        .unwrap();
    let task = state
        .store
        .claim_next_task(&now(), &timestamp_after_seconds(120), "fixture")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(task.id, turn["runId"].as_str().unwrap());
    let run_id = task.id.clone();
    let owner = state.clone();
    let mut waiting = Box::pin(async move {
        let privacy = stream_privacy::Stream::new(&owner);
        run_approvals::request_acp_permission(
            DeltaSink {
                store: owner.store.as_ref(),
                task: &task,
                approvals: &owner.pending_run_approvals,
                media: None,
                privacy: &privacy,
                receipts: None,
            },
            &params,
            None,
        )
        .await
    });
    let registered = async {
        loop {
            if let Some(p) = state
                .pending_run_approvals
                .peek_for_call(&call.session_id, Some(&call.call_id))
                .await
            {
                return p;
            }
            tokio::task::yield_now().await;
        }
    };
    let approval = tokio::select! {
        biased;
        _ = &mut waiting => panic!("permission should still be pending"),
        p = tokio::time::timeout(std::time::Duration::from_secs(2), registered) => p.unwrap(),
    };
    assert_eq!(approval.run_id, run_id);
    (run_id, approval.approval_id, waiting)
}

#[tokio::test]
async fn hangup_or_replacement_during_turn_preparation_does_not_enqueue() {
    for change in ["hangup", "replace", "pid"] {
        let (state, call, _, guard_registry) = fixture().await;
        let mut events = call.events_tx.subscribe();
        let guard = call.execution.lock().await;
        let mut input = Box::pin(say(&state, &call, "delayed", "inspect geometry"));
        // Poll only until the final transcript has passed the first pin check.
        tokio::select! {
            biased;
            _ = &mut input => panic!("preparation guard was bypassed"),
            ev = tokio::time::timeout(std::time::Duration::from_secs(2), events.recv()) => {
                assert_eq!(ev.unwrap().unwrap().event, "live.transcript.done");
            }
        }
        match change {
            "hangup" => {
                let _ = delete_session(
                    accounts::ScopedState(state.clone()),
                    Path(call.call_id.clone()),
                )
                .await
                .unwrap();
            }
            "replace" => {
                let mut next = offer(&call.session_id);
                next["replaceExisting"] = json!(true);
                assert_eq!(request(&state, "POST", BOUND, next).await.0, StatusCode::OK);
            }
            _ => guard_registry.0.store(713, Ordering::SeqCst),
        }
        drop(guard);
        let error = input
            .await
            .expect_err("input became stale before admission");
        assert_eq!(
            error.code(),
            if change == "pid" {
                "dcc_target_changed"
            } else {
                "not_found"
            }
        );
        assert!(state.store.list_tasks().await.unwrap().is_empty());
        assert!(call.utterances.lock().await.is_empty());
    }
}

#[tokio::test]
async fn either_stop_path_releases_a_pending_run_even_with_a_stale_pin() {
    for voice in [true, false] {
        let (state, call, _, guard_registry) = fixture().await;
        let (run, _, waiting) = pending(&state, &call).await;
        guard_registry.0.store(713, Ordering::SeqCst);
        let (_, Json(result)) = if voice {
            say(&state, &call, "stop-now", "stop").await.unwrap()
        } else {
            interrupt(
                accounts::ScopedState(state.clone()),
                axum::Extension(cuemesh_core::platform::Principal::local_owner()),
                HeaderMap::new(),
                Path(call.call_id.clone()),
            )
            .await
            .unwrap()
        };
        assert_eq!(result["interrupted"], true);
        assert_eq!(
            state.store.get_task(&run).await.unwrap().unwrap().status,
            "cancel_requested"
        );
        assert!(state
            .pending_run_approvals
            .for_session(&call.session_id)
            .await
            .is_empty());
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(2), waiting)
                .await
                .unwrap()
                .is_err()
        );
    }
}

#[tokio::test]
async fn run_approval_checks_the_current_pid_before_allowing() {
    let (state, call, _, guard_registry) = fixture().await;
    let (run, approval, waiting) = pending(&state, &call).await;
    guard_registry.0.store(713, Ordering::SeqCst);
    let path = format!("/api/v1/runs/{run}/approvals/{approval}");
    let (status, refused) = request(&state, "POST", &path, json!({"option_id":"accept"})).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(refused["code"], "dcc_target_changed");
    assert!(refused["error"].is_string());
    assert!(state
        .pending_run_approvals
        .resolve_pending_with_decision(
            &state,
            &run,
            &approval,
            None,
            Some("allow"),
            "mcp",
            "local-owner",
        )
        .await
        .is_err());
    // Rejecting the request is still safe after the process has gone away.
    let (_, Json(decision)) = say(&state, &call, "reject", "no").await.unwrap();
    assert_eq!(decision["decision"], "denied");
    assert_eq!(waiting.await.unwrap().unwrap()["optionId"], "decline");
    assert!(!call
        .history
        .lock()
        .await
        .1
        .iter()
        .any(|e| { e.event == "live.approval.audit" && e.data["decision"] == "approved" }));
}

#[tokio::test]
async fn one_current_approval_cannot_be_consumed_twice() {
    let (state, call, _, _guard) = fixture().await;
    let (run, approval, waiting) = pending(&state, &call).await;
    let path = format!("/api/v1/runs/{run}/approvals/{approval}");
    let (a, b) = tokio::join!(
        request(&state, "POST", &path, json!({"option_id":"accept"})),
        request(&state, "POST", &path, json!({"option_id":"accept"})),
    );
    let mut statuses = [a.0, b.0];
    statuses.sort();
    assert_eq!(statuses, [StatusCode::OK, StatusCode::NOT_FOUND]);
    assert_eq!(waiting.await.unwrap().unwrap()["optionId"], "accept");
    assert!(state
        .pending_run_approvals
        .for_session(&call.session_id)
        .await
        .is_empty());
}

#[tokio::test]
async fn plain_replacement_cannot_deny_the_previous_pinned_approval() {
    let (state, call, _, _guard) = fixture().await;
    let (_, _, _waiting) = pending(&state, &call).await;
    let plain = json!({"sdp":"v=0\r\n","sessionId":call.session_id,"replaceExisting":true});
    let (status, data) = request(&state, "POST", "/api/v1/live/sessions", plain).await;
    assert_eq!(status, StatusCode::OK);
    assert!(data.get("dccTarget").is_none());
    let other = state.live_calls.calls.lock().await[data["callId"].as_str().unwrap()].clone();
    if let Ok((_, Json(answer))) = say(&state, &other, "other", "no").await {
        assert_ne!(answer["approvalResolved"], true);
    }
    assert!(!other
        .history
        .lock()
        .await
        .1
        .iter()
        .any(|e| e.event == "live.approval.audit"));
}

#[tokio::test]
async fn a_replacement_can_submit_a_new_turn_without_deciding_the_old_approval() {
    let (state, first, _, _guard) = fixture().await;
    let (_, _, waiting) = pending(&state, &first).await;
    let mut next = offer(&first.session_id);
    next["replaceExisting"] = json!(true);
    let (status, data) = request(&state, "POST", BOUND, next).await;
    assert_eq!(status, StatusCode::OK);
    let second = state.live_calls.calls.lock().await[data["callId"].as_str().unwrap()].clone();
    let (_, Json(answer)) = say(&state, &second, "new", "read the lights")
        .await
        .unwrap();
    assert!(answer["runId"].is_string());
    assert!(state
        .pending_run_approvals
        .for_session(&second.session_id)
        .await
        .is_empty());
    assert!(
        tokio::time::timeout(std::time::Duration::from_secs(1), waiting)
            .await
            .unwrap()
            .is_err()
    );
    assert_eq!(state.store.list_tasks().await.unwrap().len(), 2);
}

#[tokio::test]
async fn a_rejected_automatic_input_does_not_suppress_a_valid_retry() {
    let (state, first, backend, _guard) = fixture().await;
    let (run, approval, waiting) = pending(&state, &first).await;
    // Hanging up leaves committed work in the original conversation.
    let _ = delete_session(
        accounts::ScopedState(state.clone()),
        Path(first.call_id.clone()),
    )
    .await
    .unwrap();
    let (tx, rx) = mpsc::unbounded_channel();
    *backend.input.lock().await = Some(rx);
    let next = offer(&first.session_id);
    let (status, data) = request(&state, "POST", BOUND, next).await;
    assert_eq!(status, StatusCode::OK);
    let second = state.live_calls.calls.lock().await[data["callId"].as_str().unwrap()].clone();
    let mut events = second.events_tx.subscribe();
    tx.send("no".into()).unwrap();
    let rejection = tokio::time::timeout(std::time::Duration::from_secs(2), async {
        loop {
            let event = events.recv().await.unwrap();
            if event.event == "live.transcript.rejected" {
                return event.data;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(rejection["source"], "server");
    assert_eq!(rejection["code"], "invalid_request");
    assert!(rejection.get("text").is_none());
    assert!(rejection.get("error").is_none());
    assert_eq!(state.store.list_tasks().await.unwrap().len(), 1);
    let path = format!("/api/v1/runs/{run}/approvals/{approval}");
    let (status, _) = request(&state, "POST", &path, json!({"option_id":"decline"})).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(waiting.await.unwrap().unwrap()["optionId"], "decline");
    let (_, Json(retry)) = say(&state, &second, "retry", "no").await.unwrap();
    assert_eq!(retry["reason"], "no_pending_approval");
    assert!(retry.get("runId").is_none());
    assert_eq!(state.store.list_tasks().await.unwrap().len(), 1);
    let (_, Json(request)) = say(&state, &second, "new", "read the current scene")
        .await
        .unwrap();
    assert!(request["runId"].is_string());
    assert_eq!(state.store.list_tasks().await.unwrap().len(), 2);
}

#[tokio::test]
async fn replay_and_partial_transcripts_still_work_without_a_live_host() {
    let (state, call, _, guard_registry) = fixture().await;
    let (_, Json(original)) = say(&state, &call, "once", "read names").await.unwrap();
    guard_registry.0.store(713, Ordering::SeqCst);
    let (_, Json(replay)) = say(&state, &call, "once", "read names").await.unwrap();
    assert_eq!(replay["runId"], original["runId"]);
    let partial = json!({"utteranceId":"part","text":"interim","final":false});
    let path = format!("/api/v1/live/sessions/{}/utterances", call.call_id);
    let (status, result) = request(&state, "POST", &path, partial).await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(result["buffered"], true);
    assert_eq!(state.store.list_tasks().await.unwrap().len(), 1);
}

#[tokio::test]
async fn start_proof_requires_the_original_live_dcc_binding() {
    let (backend, _, stopped) = StubBackend::ok("v=0\r\n");
    let mut state = test_state(backend).await;
    let (pid, worker) = registry(&mut state).await;
    let guard = Guard(pid, worker);
    let session = open_session_for_agent(&state, "voxy").await.unwrap().id;
    let secret = || format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());
    let mut initial = offer(&session);
    initial["startProof"] = json!(secret());
    let (status, original) = request(&state, "POST", BOUND, initial.clone()).await;
    assert_eq!(status, StatusCode::OK);
    let mut retry = offer(&session);
    retry["previousStartProof"] = initial["startProof"].clone();
    retry["startProof"] = json!(secret());
    let mut plain = retry.clone();
    plain.as_object_mut().unwrap().remove("dccTarget");
    assert_eq!(
        request(&state, "POST", "/api/v1/live/sessions", plain)
            .await
            .0,
        StatusCode::CONFLICT
    );
    let mut changed = retry.clone();
    changed["dccTarget"] = json!({"app":"blender","instanceId":"first","pid":610});
    assert_eq!(
        request(&state, "POST", BOUND, changed.clone()).await.0,
        StatusCode::CONFLICT
    );
    guard.0.store(713, Ordering::SeqCst);
    changed["dccTarget"] = json!({"app":"blender","instanceId":"second","pid":713});
    assert_eq!(
        request(&state, "POST", BOUND, changed).await.0,
        StatusCode::CONFLICT
    );
    assert!(!stopped.load(Ordering::SeqCst));
    guard.0.store(712, Ordering::SeqCst);
    let (status, fresh) = request(&state, "POST", BOUND, retry).await;
    assert_eq!(status, StatusCode::OK);
    assert_ne!(fresh["callId"], original["callId"]);
    assert_eq!(fresh["dccTarget"], original["dccTarget"]);
    state.live_calls.stop_all().await;
}
