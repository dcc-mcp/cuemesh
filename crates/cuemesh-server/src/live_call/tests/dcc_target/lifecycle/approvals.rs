//! Voice option fallback and approval preparation races.
use super::*;

#[tokio::test]
async fn denial_uses_the_decline_option_even_when_the_allow_label_mentions_rejection() {
    let (state, call, _, registry) = fixture().await;
    let (_, _, waiting) = pending_options(
        &state,
        &call,
        json!([
            {"optionId":"accept","kind":"allow_once","name":"Allow previously rejected command"},
            {"optionId":"decline","kind":"reject_once","name":"Decline"}
        ]),
    )
    .await;
    registry.0.store(713, Ordering::SeqCst);
    let (_, Json(answer)) = say(&state, &call, "reject", "no").await.unwrap();
    assert_eq!(answer["decision"], "denied");
    assert_eq!(waiting.await.unwrap().unwrap()["optionId"], "decline");
}

#[tokio::test]
async fn barge_in_cancellation_records_owner_in_audit() {
    let (state, call, _, _guard) = fixture().await;
    enable_voice(&state).await;
    let (_, _, waiting) = pending(&state, &call).await;
    let _ = say(&state, &call, "barge_in_1", "show me the scene")
        .await
        .unwrap();
    assert!(waiting.await.is_err());
    let events = state.store.list_events(&call.session_id, -1).await.unwrap();
    let audit = events
        .iter()
        .find(|e| {
            e.event_type == "live.approval.audit" && e.data["decision"] == "cancelled_by_barge_in"
        })
        .expect("barge-in audit event");
    assert_eq!(
        audit.data["decided_by"],
        cuemesh_core::platform::Principal::local_owner().subject_id
    );
}

#[tokio::test]
async fn a_conflicting_fallback_cancels_instead_of_choosing_an_option() {
    let (state, call, _, _guard) = fixture().await;
    let (_, _, waiting) = pending_options(
        &state,
        &call,
        json!([{"optionId":"accept","kind":"custom","name":"Reject"}]),
    )
    .await;
    let (_, Json(answer)) = say(&state, &call, "reject", "no").await.unwrap();
    assert_eq!(answer["decision"], "denied");
    assert!(waiting.await.is_err());
}

async fn enable_voice(state: &AppState) {
    let (revision, _) = state.store.settings(LIVE_CONFIG_SCOPE).await.unwrap();
    state
        .store
        .merge_settings(
            LIVE_CONFIG_SCOPE,
            revision,
            json!({"approval":{"mode":"voice","voice_max_risk":"read"}}),
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn voice_approval_decisions_require_an_owner_principal() {
    let accounts_dir = tempfile::tempdir().expect("accounts tempdir");
    let (state, call, _, _guard) =
        fixture_with_accounts_dir(accounts_dir.path().to_path_buf()).await;
    let (_, agent_token) = state
        .accounts
        .create_account(
            "voice-agent",
            None,
            std::collections::BTreeMap::new(),
            false,
        )
        .unwrap();
    enable_voice(&state).await;
    let (_, _, waiting) = pending_options(
        &state,
        &call,
        json!([{"optionId":"yes","name":"Yes"},{"optionId":"no","name":"No"}]),
    )
    .await;
    let peek = state
        .pending_run_approvals
        .peek_for_call(&call.session_id, Some(&call.call_id))
        .await
        .unwrap();
    let agent_principal = state.accounts.authenticate_token(&agent_token).unwrap();

    for (id, text) in [("voice_agent_allow", "yes"), ("voice_agent_deny", "no")] {
        let err = post_utterance(
            accounts::ScopedState(state.clone()),
            axum::Extension(agent_principal.clone()),
            axum::extract::Path(call.call_id.clone()),
            Json(serde_json::from_value(json!({"text":text, "utteranceId":id})).unwrap()),
        )
        .await
        .unwrap_err();
        assert_eq!(err.status(), StatusCode::FORBIDDEN);
        assert_eq!(err.code(), "forbidden");
    }
    assert_eq!(
        state
            .pending_run_approvals
            .peek_for_call(&call.session_id, Some(&call.call_id))
            .await
            .unwrap()
            .approval_id,
        peek.approval_id
    );
    drop(waiting);
}

#[tokio::test]
async fn server_transcription_pump_cannot_approve_without_the_callers_principal() {
    let (inner, _, _) = StubBackend::ok("v=0\r\n");
    let (tx, rx) = mpsc::unbounded_channel();
    accounts::set_test_live_call_backend(Arc::new(Transcripts {
        inner,
        input: Mutex::new(Some(rx)),
    }));
    let accounts_dir = tempfile::tempdir().expect("accounts tempdir");
    let mut state = test_state_with_accounts_dir(
        StubBackend::ok("v=0\r\n").0,
        accounts_dir.path().to_path_buf(),
    )
    .await;
    let (_pid, worker) = registry(&mut state).await;
    let (_, account_token) = state
        .accounts
        .create_account(
            "voice-agent",
            None,
            std::collections::BTreeMap::new(),
            false,
        )
        .unwrap();
    assert!(!state
        .accounts
        .authenticate_token(&account_token)
        .unwrap()
        .has_role("owner"));
    let app = router(state.clone());

    let created = async {
        app.clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/live/dcc-sessions")
                    .header("content-type", "application/json")
                    .header("authorization", format!("Bearer {account_token}"))
                    .body(Body::from(
                        json!({
                            "sdp": "v=0\r\n",
                            "permissionMode": "read-only",
                            "dccTarget": {"app":"blender","instanceId":"second","pid":712}
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap()
    }
    .await;
    let created_status = created.status();
    let created_body: Value = serde_json::from_slice(
        &axum::body::to_bytes(created.into_body(), 65536)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(created_status, StatusCode::OK);
    let call_id = created_body["callId"].as_str().unwrap().to_owned();
    let session_id = created_body["sessionId"].as_str().unwrap().to_owned();

    let scoped = state.for_account_id("voice-agent").await.unwrap();
    let call = scoped.live_calls.calls.lock().await[&call_id].clone();
    let mut events = call.events_tx.subscribe();
    let mut rx = scoped
        .pending_run_approvals
        .register_test_approval_for_call(
            "run_server_utterance",
            "appr_server_utterance",
            Some(&session_id),
            Some(&call_id),
        )
        .await;
    let at = now();
    let task: cuemesh_core::TaskRecord = serde_json::from_value(json!({
        "id": "run_server_utterance", "session_id": session_id, "agent_id": "voxy",
        "kind": "dcc", "source": "live", "prompt": "export scene",
        "context": {"kind":"dcc", "app":"blender", "attrs":{
            "call_id": call_id, "gateway_session": "second", "pid": 712}},
        "status": "running", "attempts": 0, "max_attempts": 1,
        "run_after": at, "created_at": at, "updated_at": at,
    }))
    .unwrap();
    scoped.store.enqueue_task(&task, None).await.unwrap();

    enable_voice(&scoped).await;
    tx.send("yes".into()).unwrap();
    let observed = tokio::time::timeout(std::time::Duration::from_secs(4), async {
        loop {
            match events.recv().await {
                Ok(event)
                    if event.event == "live.transcript.rejected"
                        && event.data["source"] == "server" =>
                {
                    break event;
                }
                Ok(_) => continue,
                Err(_) => panic!("event channel closed"),
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(observed.data["code"], "forbidden");
    assert!(observed.data["utteranceId"]
        .as_str()
        .is_some_and(|id| id.starts_with("srv_")));
    assert!(rx.try_recv().is_err(), "approval must remain pending");
    assert!(scoped
        .pending_run_approvals
        .peek_for_call(&session_id, Some(&call_id))
        .await
        .is_some());
    worker.abort();
}

#[tokio::test]
async fn unknown_options_require_a_card_and_voice_denial_cancels() {
    for negative in ["no", "abort"] {
        let (state, call, _, _guard) = fixture().await;
        enable_voice(&state).await;
        let (_, _, waiting) = pending_options(
            &state,
            &call,
            json!([
                {"optionId":"yes","name":"Yes"},
                {"optionId":negative,"name":negative}
            ]),
        )
        .await;
        let peek = state
            .pending_run_approvals
            .peek_for_call(&call.session_id, Some(&call.call_id))
            .await
            .unwrap();
        assert!(peek.allow_option_id.is_none());
        assert!(peek.deny_option_id.is_none());
        let (_, Json(answer)) = say(&state, &call, "approve", "yes").await.unwrap();
        assert_eq!(answer["requiresUi"], true);
        assert_eq!(answer["approvalResolved"], false);
        assert_eq!(
            state
                .pending_run_approvals
                .for_session(&call.session_id)
                .await
                .len(),
            1
        );
        let (_, Json(answer)) = say(&state, &call, "deny", "no").await.unwrap();
        assert_eq!(answer["decision"], "denied");
        assert!(waiting.await.is_err());
        assert!(state
            .pending_run_approvals
            .for_session(&call.session_id)
            .await
            .is_empty());
    }
}

#[tokio::test]
async fn preview_and_resolution_agree_on_labels_and_uppercase_kinds() {
    for kind in [None, Some("ALLOW_ONCE")] {
        let (state, call, _, _guard) = fixture().await;
        enable_voice(&state).await;
        let (_, _, waiting) = pending_options(&state, &call, json!([
            {"optionId":"other","name":"Reject","kind":"REJECT_ONCE"},
            {"optionId":"chosen","name":if kind.is_none() {"Approve"} else {"Proceed"},"kind":kind}
        ])).await;
        let peek = state
            .pending_run_approvals
            .peek_for_call(&call.session_id, Some(&call.call_id))
            .await
            .unwrap();
        assert_eq!(peek.allow_option_id.as_deref(), Some("chosen"));
        assert_eq!(peek.deny_option_id.as_deref(), Some("other"));
        let (_, Json(answer)) = say(&state, &call, "approve", "yes").await.unwrap();
        assert_eq!(answer["decision"], "approved");
        assert_eq!(waiting.await.unwrap().unwrap()["optionId"], "chosen");
    }
}

#[tokio::test]
async fn pid_change_after_initial_verification_returns_conflict() {
    let (state, call, _, registry) = fixture().await;
    let (_, _, _waiting) = pending(&state, &call).await;
    let peek = state
        .pending_run_approvals
        .peek_for_call(&call.session_id, Some(&call.call_id))
        .await
        .unwrap();
    call.dcc_target
        .as_ref()
        .unwrap()
        .verify(&state)
        .await
        .unwrap();
    registry.0.store(713, Ordering::SeqCst);
    let error = call
        .decide(&state, &peek, "accept", "allow", "local-owner")
        .await
        .unwrap_err();
    assert_eq!(error.status(), StatusCode::CONFLICT);
    assert_eq!(error.code(), "dcc_target_changed");
    assert_eq!(
        state
            .pending_run_approvals
            .for_session(&call.session_id)
            .await
            .len(),
        1
    );
}

#[tokio::test]
async fn slow_gateway_does_not_block_stop_or_hangup() {
    for action in ["interrupt", "voice-stop", "hangup", "shutdown"] {
        let (mut state, call, _, _registry) = fixture().await;
        let (_, _, _waiting) = pending(&state, &call).await;
        let peek = state
            .pending_run_approvals
            .peek_for_call(&call.session_id, Some(&call.call_id))
            .await
            .unwrap();
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let (seen, resume) = (entered.clone(), release.clone());
        let app = axum::Router::new().route(
            "/v1/instances",
            get(move || {
                let (seen, resume) = (seen.clone(), resume.clone());
                async move {
                    seen.notify_one();
                    resume.notified().await;
                    Json(json!({"instances":[{"instance_id":"second","host_pid":712,
                    "host":"127.0.0.1","dcc_type":"blender","stale":false,"status":"available"}]}))
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        state.dcc_mcp_adapter = Arc::new(
            DccMcpAdapter::new(&format!("http://{}", listener.local_addr().unwrap())).unwrap(),
        );
        let worker = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let _worker_guard = Guard(Arc::new(AtomicU32::new(0)), worker);
        let mut decision = Box::pin(call.decide(&state, &peek, "accept", "allow", "local-owner"));
        tokio::select! {
            biased;
            _ = &mut decision => panic!("gateway should be waiting"),
            ready = tokio::time::timeout(std::time::Duration::from_secs(2), entered.notified()) => {
                ready.expect("approval must reach the gateway");
            }
        }
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            match action {
                "interrupt" => {
                    let _ = interrupt(
                        accounts::ScopedState(state.clone()),
                        Path(call.call_id.clone()),
                    )
                    .await
                    .unwrap();
                }
                "voice-stop" => {
                    let _ = say(&state, &call, "stop", "stop").await.unwrap();
                }
                "hangup" => {
                    let _ = delete_session(
                        accounts::ScopedState(state.clone()),
                        Path(call.call_id.clone()),
                    )
                    .await
                    .unwrap();
                }
                _ => state.live_calls.stop_all().await,
            }
        })
        .await
        .expect("stop must not wait for gateway I/O");
        release.notify_one();
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(2), decision)
                .await
                .unwrap()
                .is_err()
        );
        assert!(!call
            .history
            .lock()
            .await
            .1
            .iter()
            .any(|e| e.event == "live.approval.audit" && e.data["decision"] == "approved"));
    }
}
