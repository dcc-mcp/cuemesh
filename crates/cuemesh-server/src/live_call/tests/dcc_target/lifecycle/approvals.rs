//! Voice option fallback and approval preparation races.
use super::*;

#[tokio::test]
async fn spoken_decision_waits_for_one_card_and_cannot_be_replayed_on_another() {
    let (state, call, _, _guard) = fixture().await;
    enable_voice(&state).await;
    let (run, approval, waiting) = pending(&state, &call).await;
    let mut second = state
        .pending_run_approvals
        .register_test_approval_for_call(
            "run_other",
            "second",
            Some(&call.session_id),
            Some(&call.call_id),
        )
        .await;
    for (key, answer) in [("ambiguous-allow", "yes"), ("ambiguous-deny", "no")] {
        let (_, Json(result)) = say(&state, &call, key, answer).await.unwrap();
        assert_eq!(result["approvalResolved"], false);
        assert_eq!(result["requiresUi"], true);
        assert_eq!(result["reason"], "ambiguous_approval");
        assert_eq!(
            state
                .pending_run_approvals
                .for_session(&call.session_id)
                .await
                .len(),
            2
        );
        assert!(matches!(
            second.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ));
    }
    let path = format!("/api/v1/live/sessions/{}/runs/{run}/control", call.call_id);
    let (status, _) = request(
        &state,
        "POST",
        &path,
        json!({
            "kind":"approval_decision", "idempotency_key":"choose-exact",
            "payload":{"approval_id":approval, "decision":"allow"}
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(waiting.await.unwrap().unwrap()["optionId"], "accept");
    let (_, Json(replay)) = say(&state, &call, "ambiguous-deny", "no").await.unwrap();
    assert_eq!(replay["reason"], "ambiguous_approval");
    assert!(matches!(
        second.try_recv(),
        Err(tokio::sync::oneshot::error::TryRecvError::Empty)
    ));
}

#[tokio::test]
async fn voice_never_promotes_a_one_time_reply_to_a_persistent_decision() {
    let (state, call, _, _guard) = fixture().await;
    enable_voice(&state).await;
    let (run, approval, waiting) = pending_options(
        &state,
        &call,
        json!([
            {"optionId":"always","name":"Always allow","kind":"allow_always"},
            {"optionId":"accept","name":"Allow once","kind":"allow_once"},
            {"optionId":"reject","name":"Decline","kind":"reject_once"}
        ]),
    )
    .await;
    announce_one(&state, &call, &approval).await;
    let (_, Json(answer)) = say(&state, &call, "approve-once", "yes").await.unwrap();
    assert_eq!(answer["runId"], run);
    assert_eq!(answer["sessionId"], call.session_id);
    assert_eq!(answer["approvalId"], approval);
    assert_eq!(waiting.await.unwrap().unwrap()["optionId"], "accept");
}

#[tokio::test]
async fn session_only_options_stay_pending_for_manual_review() {
    let (state, call, _, _guard) = fixture().await;
    enable_voice(&state).await;
    let (_, _, _waiting) = pending_options(
        &state,
        &call,
        json!([
            {"optionId":"acceptForSession","name":"Allow for session","kind":"allow_always"},
            {"optionId":"decline","name":"Decline","kind":"reject_once"}
        ]),
    )
    .await;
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
}

async fn announce_one(state: &AppState, call: &ActiveCall, id: &str) {
    let card = state
        .pending_run_approvals
        .voice_candidate(&call.session_id, Some(&call.call_id), None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(card.approval_id, id);
    call.announced_approvals
        .lock()
        .await
        .insert((card.run_id, card.approval_id), card.registration);
}

#[tokio::test]
async fn approval_answer_cannot_authorize_another_registration_or_a_later_card() {
    let (state, call, _, _guard) = fixture().await;
    enable_voice(&state).await;
    let (_, Json(unmatched)) = say(&state, &call, "before-card", "yes").await.unwrap();
    assert_eq!(unmatched["approvalResolved"], false);
    let (run, id, waiting) = pending(&state, &call).await;
    let key = (run.clone(), id.clone());
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(3);
    while !call.announced_approvals.lock().await.contains_key(&key) {
        assert!(tokio::time::Instant::now() < deadline);
        tokio::task::yield_now().await;
    }
    let (_, Json(replayed)) = say(&state, &call, "before-card", "yes").await.unwrap();
    assert_eq!(replayed, unmatched);
    call.announced_approvals
        .lock()
        .await
        .insert(key, Uuid::new_v4());
    let (_, Json(stale)) = say(&state, &call, "other-registration", "yes")
        .await
        .unwrap();
    assert_eq!(stale["requiresUi"], true);
    assert_eq!(stale["approvalResolved"], false);
    let (_, Json(stale_denial)) = say(&state, &call, "other-denial", "no").await.unwrap();
    assert_eq!(stale_denial["requiresUi"], true);
    assert_eq!(stale_denial["approvalResolved"], false);
    announce_one(&state, &call, &id).await;
    let (_, Json(replay)) = say(&state, &call, "other-registration", "yes")
        .await
        .unwrap();
    assert_eq!(replay, stale);
    let (_, Json(replay_denial)) = say(&state, &call, "other-denial", "no").await.unwrap();
    assert_eq!(replay_denial, stale_denial);
    let (_, Json(answer)) = say(&state, &call, "now", "no").await.unwrap();
    assert_eq!(answer["decision"], "denied");
    assert_eq!(answer["runId"], run);
    assert_eq!(answer["approvalId"], id);
    assert_eq!(answer["callId"], call.call_id);
    assert_eq!(answer["sessionId"], call.session_id);
    assert_eq!(waiting.await.unwrap().unwrap()["optionId"], "decline");
}

#[tokio::test]
async fn concurrent_registration_fences_a_prepared_spoken_choice() {
    let (state, call, _, _guard) = fixture().await;
    let (run, id, waiting) = pending(&state, &call).await;
    let pending = &state.pending_run_approvals;
    let prepared = pending
        .prepare_decision(
            &state,
            &run,
            &id,
            Some("decline"),
            Some("deny"),
            "voice",
            "local-owner",
        )
        .await
        .unwrap()
        .unwrap()
        .spoken();
    let other = pending
        .register_test_approval_for_call(
            "second",
            "new",
            Some(&call.session_id),
            Some(&call.call_id),
        )
        .await;
    assert!(pending.commit_decision(&state, prepared).await.is_err());
    assert_eq!(pending.for_session(&call.session_id).await.len(), 2);
    drop(other);
    let (_, Json(denied)) = say(&state, &call, "only-current", "no").await.unwrap();
    assert_eq!(denied["approvalId"], id);
    assert_eq!(waiting.await.unwrap().unwrap()["optionId"], "decline");
}

#[tokio::test]
async fn explicit_voice_controls_are_bound_to_the_call_and_use_its_risk_policy() {
    let (state, call, _, _registry) = fixture().await;
    let (run, approval, waiting) = pending(&state, &call).await;
    let path = format!("/api/v1/live/sessions/{}/runs/{run}/control", call.call_id);
    let decision = json!({"kind":"approval_decision","idempotency_key":"confirm-1",
        "payload":{"approval_id":approval,"decision":"allow"}});
    let foreign = path.replace(&call.call_id, "unknown-call");
    assert_eq!(
        request(&state, "POST", &foreign, decision.clone()).await.0,
        StatusCode::NOT_FOUND
    );
    let (rev, _) = state.store.settings(LIVE_CONFIG_SCOPE).await.unwrap();
    state
        .store
        .merge_settings(LIVE_CONFIG_SCOPE, rev, json!({"approval":{"mode":"ui"}}))
        .await
        .unwrap();
    assert_eq!(
        request(&state, "POST", &path, decision.clone()).await.0,
        StatusCode::FORBIDDEN
    );
    enable_voice(&state).await;
    let (code, receipt) = request(&state, "POST", &path, decision.clone()).await;
    assert_eq!(code, StatusCode::OK, "{receipt}");
    assert_eq!(receipt["source"], "voice");
    assert_eq!(receipt["actor"], "local-owner");
    assert_eq!(waiting.await.unwrap().unwrap()["optionId"], "accept");
    assert_eq!(request(&state, "POST", &path, decision).await.1, receipt);
    let page = state.store.control_page(&run, 0, 10).await.unwrap();
    assert_eq!(page["events"], json!([receipt]));
}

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
async fn spoken_approval_replay_is_not_a_new_model_selection_or_a_task() {
    let (state, call, _, _registry) = fixture().await;
    let (run, _, waiting) = pending(&state, &call).await;
    let revision = call.execution.lock().await.revision;
    let (_, Json(first)) = say(&state, &call, "deny-1", "no").await.unwrap();
    assert_eq!(first["decision"], "denied");
    assert_eq!(waiting.await.unwrap().unwrap()["optionId"], "decline");
    let (_, Json(replay)) = say(&state, &call, "deny-1", "no").await.unwrap();
    assert_eq!(replay, first);
    assert_eq!(call.execution.lock().await.revision, revision);
    let (_, snapshot) = request(
        &state,
        "GET",
        &format!("/api/v1/live/sessions/{}", call.call_id),
        json!({}),
    )
    .await;
    assert_eq!(snapshot["utterances"]["first"], run);
    assert!(snapshot["utterances"].get("deny-1").is_none());
    assert_eq!(
        state.store.control_page(&run, 0, 10).await.unwrap()["events"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    let mut viewer = cuemesh_core::platform::Principal::local_owner();
    viewer.roles.clear();
    let err = post_utterance(
        accounts::ScopedState(state.clone()),
        axum::Extension(viewer),
        Path(call.call_id.clone()),
        Json(serde_json::from_value(json!({"utteranceId":"deny-1","text":"no"})).unwrap()),
    )
    .await
    .unwrap_err();
    assert_eq!(err.status(), StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn ordinary_utterance_does_not_decide_or_withdraw_a_pending_card() {
    let (state, call, _, _guard) = fixture().await;
    enable_voice(&state).await;
    let (run, approval, waiting) = pending(&state, &call).await;
    let (_, Json(next)) = say(&state, &call, "barge_in_1", "show me the scene")
        .await
        .unwrap();
    assert_ne!(next["runId"], run);
    let cards = state
        .pending_run_approvals
        .for_session(&call.session_id)
        .await;
    assert!(cards.iter().any(|c| c.approval_id == approval));
    assert_eq!(
        state.store.control_page(&run, 0, 5).await.unwrap()["events"],
        json!([])
    );
    drop(waiting);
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
        let (_, approval_id, waiting) = pending_options(&state, &call, json!([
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
        announce_one(&state, &call, &approval_id).await;
        let (_, Json(answer)) = say(&state, &call, "approve", "yes").await.unwrap();
        assert_eq!(answer["decision"], "approved");
        assert_eq!(waiting.await.unwrap().unwrap()["optionId"], "chosen");
    }
}

#[tokio::test]
async fn spoken_approval_requires_card_announcement_before_resolving() {
    let (state, call, _, _guard) = fixture().await;
    enable_voice(&state).await;
    let (run, approval_id, waiting) = pending(&state, &call).await;
    let key = (run, approval_id.clone());
    // Wait for the background event follower to announce this card once so it
    // cannot race the unannounced check below.
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
    while !call.announced_approvals.lock().await.contains_key(&key) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "follower did not announce approval card {approval_id}"
        );
        tokio::task::yield_now().await;
    }
    call.announced_approvals.lock().await.remove(&key);

    let (_, Json(blocked)) = say(&state, &call, "premature-yes", "yes").await.unwrap();
    assert_eq!(
        blocked["requiresUi"], true,
        "unexpected response: {blocked}"
    );
    assert_eq!(
        blocked["approvalResolved"], false,
        "unexpected response: {blocked}"
    );
    assert_eq!(
        state
            .pending_run_approvals
            .for_session(&call.session_id)
            .await
            .len(),
        1
    );

    announce_one(&state, &call, &approval_id).await;
    let (_, Json(approved)) = say(&state, &call, "confirmed-yes", "yes").await.unwrap();
    assert_eq!(approved["decision"], "approved");
    assert_eq!(waiting.await.unwrap().unwrap()["optionId"], "accept");
}

#[tokio::test]
async fn voice_approval_requires_verified_read_only_scope_and_blocks_mixed_or_unknown() {
    let cases = [
        (
            "mixed_egress_untyped",
            json!({
                "title": "Read and transmit private records",
                "detail": "Send records to a remote recipient",
                "options": [
                    {"optionId": "accept", "name": "Allow once", "kind": "allow_once"},
                    {"optionId": "decline", "name": "Decline", "kind": "reject_once"}
                ]
            }),
            false,
        ),
        (
            "mixed_egress_even_with_read_kind",
            json!({
                "toolCall": {
                    "title": "Read and transmit private records",
                    "description": "Send records to a remote recipient",
                    "kind": "read"
                },
                "options": [
                    {"optionId": "accept", "name": "Allow once", "kind": "allow_once"},
                    {"optionId": "decline", "name": "Decline", "kind": "reject_once"}
                ]
            }),
            false,
        ),
        (
            "unknown_untyped",
            json!({
                "title": "Clear session?",
                "detail": "View messages before continuing; all messages will be lost.",
                "options": [
                    {"optionId": "accept", "name": "Allow once", "kind": "allow_once"},
                    {"optionId": "decline", "name": "Decline", "kind": "reject_once"}
                ]
            }),
            false,
        ),
        (
            "verified_read_only",
            json!({
                "toolCall": {
                    "title": "Inspect scene hierarchy",
                    "kind": "read"
                },
                "options": [
                    {"optionId": "accept", "name": "Allow once", "kind": "allow_once"},
                    {"optionId": "decline", "name": "Decline", "kind": "reject_once"}
                ]
            }),
            true,
        ),
    ];

    for (name, params, expect_approved) in cases {
        let (state, call, _, _guard) = fixture().await;
        enable_voice(&state).await;
        let (_, approval_id, waiting) = pending_with_params(&state, &call, params).await;
        // Ensure card is announced so this test isolates the capability-scope gate.
        announce_one(&state, &call, &approval_id).await;
        let (_, Json(answer)) = say(&state, &call, name, "yes").await.unwrap();
        if expect_approved {
            assert_eq!(answer["decision"], "approved", "case {name}: {answer}");
            assert_eq!(waiting.await.unwrap().unwrap()["optionId"], "accept");
        } else {
            assert_eq!(answer["requiresUi"], true, "case {name}: {answer}");
            assert_eq!(answer["approvalResolved"], false, "case {name}: {answer}");
            assert_eq!(
                state
                    .pending_run_approvals
                    .for_session(&call.session_id)
                    .await
                    .len(),
                1,
                "case {name} must stay pending for UI confirmation"
            );
            drop(waiting);
        }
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
                        axum::Extension(cuemesh_core::platform::Principal::local_owner()),
                        HeaderMap::new(),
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
