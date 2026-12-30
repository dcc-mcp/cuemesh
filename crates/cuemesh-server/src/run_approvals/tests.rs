use super::*;
use cuemesh_persist::SqliteStore;
use tokio::sync::oneshot::error::TryRecvError;

#[test]
fn spoken_prompt_and_resolution_share_the_same_option_semantics() {
    for (kind, id, label, expected) in [
        ("REJECT_ONCE", "accept", "Approve", false),
        ("allow_once", "decline", "Reject", true),
        ("allow_always", "allow_always", "Allow always", false),
        ("acceptForSession", "session", "Allow for session", false),
        ("custom", "unapproved", "Not allowed", false),
        ("custom", "accept", "Deny", false),
        ("custom", "custom", "Approve", true),
    ] {
        let request = json!({"options":[{"kind":kind,"id":id,"label":label}]});
        assert_eq!(has_allow_option(&request), expected, "{request}");
    }
}

#[tokio::test]
async fn peek_skips_broad_allow_options_and_requires_ui_when_only_always_exists() {
    let approvals = PendingRunApprovals::default();
    let (tx1, _rx1) = tokio::sync::oneshot::channel();
    let slot1 = ApprovalSlot::new(("run_always_first".into(), "appr_1".into()));
    approvals.0.lock().await.insert(
        slot1.key.clone(),
        PendingApprovalEntry {
            slot: slot1,
            session_id: "ses_scope".into(),
            attempt: 1,
            bound_call: None,
            title: "Read file".into(),
            detail: "Inspect config".into(),
            verified_read_only: true,
            approval_kind: None,
            command_execution: None,
            expires_at: timestamp_after_seconds(120),
            expires_at_unix: Utc::now().timestamp() + 120,
            options: vec![
                ApprovalOptionView {
                    id: "always".into(),
                    label: "Allow always".into(),
                    kind: Some("allow_always".into()),
                    accepts_text: false,
                },
                ApprovalOptionView {
                    id: "once".into(),
                    label: "Allow once".into(),
                    kind: Some("allow_once".into()),
                    accepts_text: false,
                },
            ],
            value_option_ids: std::collections::HashSet::new(),
            text_option_ids: std::collections::HashSet::new(),
            sender: tx1,
        },
    );
    let peek = approvals.peek_for_call("ses_scope", None).await.unwrap();
    assert_eq!(peek.allow_option_id.as_deref(), Some("once"));

    let approvals_only_broad = PendingRunApprovals::default();
    let (tx2, _rx2) = tokio::sync::oneshot::channel();
    let slot2 = ApprovalSlot::new(("run_always_only".into(), "appr_2".into()));
    approvals_only_broad.0.lock().await.insert(
        slot2.key.clone(),
        PendingApprovalEntry {
            slot: slot2,
            session_id: "ses_scope".into(),
            attempt: 1,
            bound_call: None,
            title: "Read file".into(),
            detail: "Inspect config".into(),
            verified_read_only: true,
            approval_kind: None,
            command_execution: None,
            expires_at: timestamp_after_seconds(120),
            expires_at_unix: Utc::now().timestamp() + 120,
            options: vec![ApprovalOptionView {
                id: "always".into(),
                label: "Allow always".into(),
                kind: Some("allow_always".into()),
                accepts_text: false,
            }],
            value_option_ids: std::collections::HashSet::new(),
            text_option_ids: std::collections::HashSet::new(),
            sender: tx2,
        },
    );
    let peek_broad = approvals_only_broad
        .peek_for_call("ses_scope", None)
        .await
        .unwrap();
    assert!(peek_broad.allow_option_id.is_none());
}

async fn register(
    approvals: &PendingRunApprovals,
) -> tokio::sync::oneshot::Receiver<ApprovalReply> {
    let (tx, rx) = tokio::sync::oneshot::channel();
    let options = vec![
        ApprovalOptionView {
            id: "accept".into(),
            label: "Allow once".into(),
            kind: Some("allow_once".into()),
            accepts_text: false,
        },
        ApprovalOptionView {
            id: "decline".into(),
            label: "Decline".into(),
            kind: Some("reject_once".into()),
            accepts_text: false,
        },
    ];
    let slot = ApprovalSlot::new(("run_1".into(), "appr_1".into()));
    approvals.0.lock().await.insert(
        slot.key.clone(),
        PendingApprovalEntry {
            slot,
            session_id: "ses_1".into(),
            attempt: 1,
            bound_call: None,
            title: "Run command: ls".into(),
            detail: "Inspect workspace".into(),
            verified_read_only: false,
            approval_kind: None,
            command_execution: None,
            expires_at: timestamp_after_seconds(120),
            expires_at_unix: Utc::now().timestamp() + 120,
            options,
            value_option_ids: std::collections::HashSet::new(),
            text_option_ids: std::collections::HashSet::new(),
            sender: tx,
        },
    );
    rx
}

#[tokio::test]
async fn pending_approvals_expose_full_card_metadata_and_codex_option_ids() {
    let approvals = PendingRunApprovals::default();
    let _rx = register(&approvals).await;
    let list = approvals.for_session("ses_1").await;
    assert_eq!(list.len(), 1);
    assert_eq!(list[0].title, "Run command: ls");
    assert_eq!(list[0].detail, "Inspect workspace");
    assert_eq!(list[0].options.len(), 2);
    assert_eq!(list[0].options[0].id, "accept");

    let peek = approvals
        .peek_for_call("ses_1", None)
        .await
        .expect("pending");
    assert_eq!(peek.allow_option_id.as_deref(), Some("accept"));
    assert_eq!(peek.deny_option_id.as_deref(), Some("decline"));
}

async fn approval_state(store: SqliteStore) -> AppState {
    let store = Arc::new(store);
    store.migrate().await.unwrap();
    store
        .upsert_session(&SessionRecord {
            id: "ses_1".into(),
            agent_id: "agent".into(),
            status: "open".into(),
            created_at: now(),
            updated_at: now(),
            closed_at: None,
        })
        .await
        .unwrap();
    let task = serde_json::from_value(json!({
        "id": "run_1", "session_id": "ses_1", "agent_id": "agent",
        "kind": "prompt", "source": "test", "prompt": "test", "status": "running",
        "attempts": 1, "max_attempts": 2, "lease_owner": "worker",
        "lease_until": timestamp_after_seconds(120), "run_after": now(),
        "created_at": now(), "updated_at": now()
    }))
    .unwrap();
    store.upsert_task(&task).await.unwrap();
    let directory = Directory::new(cuemesh_manifest::ManifestSet {
        team: Default::default(),
        files: vec![],
    });
    AppState::new(directory, store, "local", "127.0.0.1:0", None).unwrap()
}

async fn prepare_decline(state: &AppState) -> PreparedApproval {
    state
        .pending_run_approvals
        .prepare_decision(
            state,
            "run_1",
            "appr_1",
            None,
            Some("deny"),
            "test",
            "local-owner",
        )
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn failed_resolution_write_preserves_the_waiter_for_exactly_one_retry() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("approvals.db");
    let state = approval_state(SqliteStore::open(&path).unwrap()).await;
    let approvals = &state.pending_run_approvals;
    let mut receiver = register(approvals).await;
    let db = rusqlite::Connection::open(&path).unwrap();
    db.execute_batch(
        "CREATE TRIGGER fail_resolution BEFORE INSERT ON events
         WHEN NEW.event_type = 'prompt.approval.resolved'
         BEGIN SELECT RAISE(ABORT, 'injected resolution failure'); END;",
    )
    .unwrap();
    let error = approvals
        .commit_decision(&state, prepare_decline(&state).await)
        .await
        .unwrap_err();
    assert!(matches!(error, ServerError::Persist(_)));
    assert!(error.to_string().contains("injected resolution failure"));
    assert_eq!(receiver.try_recv(), Err(TryRecvError::Empty));
    assert_eq!(approvals.for_session("ses_1").await.len(), 1);
    assert!(state
        .store
        .list_events("ses_1", -1)
        .await
        .unwrap()
        .is_empty());

    db.execute_batch("DROP TRIGGER fail_resolution").unwrap();
    let first = prepare_decline(&state).await;
    let second = prepare_decline(&state).await;
    let (left, right) = tokio::join!(
        approvals.commit_decision(&state, first),
        approvals.commit_decision(&state, second),
    );
    assert!(matches!(
        (left, right),
        (Ok(_), Err(ServerError::NotFound(_))) | (Err(ServerError::NotFound(_)), Ok(_))
    ));
    assert_eq!(receiver.await.unwrap().option_id, "decline");
    assert!(approvals.for_session("ses_1").await.is_empty());
    let events = state.store.list_events("ses_1", -1).await.unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[1].event_type, "prompt.control");
    assert_eq!(events[1].data["outcome"], "resolved");
    assert_eq!(events[0].event_type, "prompt.approval.resolved");
    assert_eq!(events[0].data["option_id"], "decline");
}

#[tokio::test]
async fn stopped_attempt_is_terminal_even_if_the_selection_was_prepared() {
    let state = approval_state(SqliteStore::open_memory().unwrap()).await;
    let approvals = &state.pending_run_approvals;
    let mut receiver = register(approvals).await;
    let prepared = prepare_decline(&state).await;
    state.store.cancel_task("run_1", &now()).await.unwrap();
    assert!(matches!(
        approvals.commit_decision(&state, prepared).await,
        Err(ServerError::NotFound(_))
    ));
    assert_eq!(receiver.try_recv(), Err(TryRecvError::Closed));
    assert!(approvals.for_session("ses_1").await.is_empty());
}

#[tokio::test]
async fn stale_selection_and_cleanup_leave_a_same_key_replacement_intact() {
    let state = approval_state(SqliteStore::open_memory().unwrap()).await;
    let approvals = &state.pending_run_approvals;
    let mut original = register(approvals).await;
    let stale = prepare_decline(&state).await;
    let cleanup = CleanupGuard {
        map: approvals.clone(),
        slot: stale.slot.clone(),
    };
    let replacement = register(approvals).await;
    assert_eq!(original.try_recv(), Err(TryRecvError::Closed));
    drop(cleanup);
    assert!(matches!(
        approvals.commit_decision(&state, stale).await,
        Err(ServerError::NotFound(_))
    ));
    assert!(state
        .store
        .list_events("ses_1", -1)
        .await
        .unwrap()
        .is_empty());
    approvals
        .commit_decision(&state, prepare_decline(&state).await)
        .await
        .unwrap();
    assert_eq!(replacement.await.unwrap().option_id, "decline");
}

#[tokio::test]
async fn another_call_does_not_mask_or_cancel_the_current_call() {
    let approvals = PendingRunApprovals::default();
    let mut old = register(&approvals).await;
    {
        let mut entries = approvals.0.lock().await;
        let mut previous = entries.remove(&("run_1".into(), "appr_1".into())).unwrap();
        previous.bound_call = Some("previous".into());
        previous.expires_at_unix -= 30;
        previous.slot = ApprovalSlot::new(("old".into(), "prior".into()));
        entries.insert(previous.slot.key.clone(), previous);
    }
    let mut current = register(&approvals).await;
    let card = approvals.peek_for_call("ses_1", None).await.unwrap();
    assert_eq!(card.run_id, "run_1");
    approvals.cancel_for_call("ses_1", "previous").await;
    assert_eq!(old.try_recv(), Err(TryRecvError::Closed));
    assert_eq!(current.try_recv(), Err(TryRecvError::Empty));
}

#[tokio::test]
async fn in_flight_decision_cannot_revive_a_cancelled_expired_or_replaced_request() {
    let state = approval_state(SqliteStore::open_memory().unwrap()).await;
    let approvals = &state.pending_run_approvals;
    for action in ["run", "session", "expire", "replace"] {
        for stored in [true, false] {
            let mut receiver = register(approvals).await;
            let prepared = prepare_decline(&state).await;
            let (send, wait) = tokio::sync::oneshot::channel();
            let mut saving =
                Box::pin(approvals.persist_decision(&prepared, async { wait.await.unwrap() }));
            assert!(futures_util::poll!(&mut saving).is_pending());
            assert!(approvals.0.try_lock().is_ok(), "map locked during write");
            let duplicate = approvals.persist_decision(&prepared, async {
                panic!("a concurrent decision reached the store")
            });
            assert!(matches!(duplicate.await, Err(ServerError::NotFound(_))));
            let replacement = match action {
                "session" => {
                    assert_eq!(approvals.cancel_for_session("ses_1").await, 1);
                    None
                }
                "run" => {
                    assert_eq!(approvals.cancel_for_run("run_1").await, 1);
                    None
                }
                "expire" => {
                    let mut pending = approvals.0.lock().await;
                    pending.get_mut(&prepared.slot.key).unwrap().expires_at_unix = 0;
                    None
                }
                _ => Some(register(approvals).await),
            };
            let result = if stored {
                Ok(true)
            } else {
                Err(PersistError::LockPoisoned)
            };
            send.send(result).unwrap();
            let result = saving.await;
            if stored {
                assert!(matches!(result, Err(ServerError::NotFound(_))));
            } else {
                assert!(matches!(result, Err(ServerError::Persist(_))));
            }
            assert_eq!(
                approvals.for_session("ses_1").await.len(),
                usize::from(replacement.is_some())
            );
            if let Some(mut new_receiver) = replacement {
                assert_eq!(new_receiver.try_recv(), Err(TryRecvError::Empty));
            }
            approvals.cancel_for_run("run_1").await;
            assert_eq!(receiver.try_recv(), Err(TryRecvError::Closed));
        }
    }
}

#[tokio::test]
async fn dropping_the_write_future_releases_only_its_reservation() {
    let state = approval_state(SqliteStore::open_memory().unwrap()).await;
    let approvals = &state.pending_run_approvals;
    let receiver = register(approvals).await;
    let prepared = prepare_decline(&state).await;
    let mut saving = Box::pin(approvals.persist_decision(&prepared, std::future::pending()));
    assert!(futures_util::poll!(&mut saving).is_pending());
    drop(saving);
    approvals.commit_decision(&state, prepared).await.unwrap();
    assert_eq!(receiver.await.unwrap().option_id, "decline");
}

#[test]
fn plans_pi_extension_ui_dialogs_and_skips_fire_and_forget_notifications() {
    for method in [
        "notify",
        "setStatus",
        "setWidget",
        "setTitle",
        "set_editor_text",
    ] {
        assert!(
            plan_pi_ui_dialog(&json!({
                "type": "extension_ui_request",
                "id": "ui-1",
                "method": method,
                "message": "Heads up"
            }))
            .is_none(),
            "{method} is fire-and-forget and must not open a pending dialog"
        );
    }

    let select_plan = plan_pi_ui_dialog(&json!({
        "type": "extension_ui_request",
        "id": "ui-2",
        "method": "select",
        "title": "Allow dangerous command?",
        "options": ["Allow", "Block"]
    }))
    .expect("select dialog plan");
    assert_eq!(select_plan.options.len(), 3);
    assert_eq!(select_plan.options[0].id, "option_0");
    assert_eq!(select_plan.options[0].label, "Allow");
    assert!(select_plan.options[0].kind.is_none());
    assert_eq!(select_plan.options[1].id, "option_1");
    assert_eq!(select_plan.options[1].label, "Block");
    assert!(select_plan.options[1].kind.is_none());
    assert_eq!(select_plan.options[2].id, "cancel");
    assert_eq!(
        select_plan.replies["option_0"].clone().into_wire("ui-2"),
        json!({"type": "extension_ui_response", "id": "ui-2", "value": "Allow"})
    );
    assert_eq!(
        select_plan.replies["cancel"].clone().into_wire("ui-2"),
        json!({"type": "extension_ui_response", "id": "ui-2", "cancelled": true})
    );
    assert!(select_plan.value_option_ids.contains("option_0"));
    assert!(select_plan.value_option_ids.contains("option_1"));
    assert!(!select_plan.value_option_ids.contains("cancel"));

    let confirm_plan = plan_pi_ui_dialog(&json!({
        "type": "extension_ui_request",
        "id": "ui-3",
        "method": "confirm",
        "title": "Clear session?",
        "message": "All messages will be lost."
    }))
    .expect("confirm dialog plan");
    assert_eq!(
        confirm_plan.replies["confirm"].clone().into_wire("ui-3"),
        json!({"type": "extension_ui_response", "id": "ui-3", "confirmed": true})
    );
    assert_eq!(
        confirm_plan.replies["deny"].clone().into_wire("ui-3"),
        json!({"type": "extension_ui_response", "id": "ui-3", "confirmed": false})
    );
    assert_eq!(
        confirm_plan.replies["cancel"].clone().into_wire("ui-3"),
        json!({"type": "extension_ui_response", "id": "ui-3", "cancelled": true})
    );

    let editor_plan = plan_pi_ui_dialog(&json!({
        "type": "extension_ui_request",
        "id": "ui-4",
        "method": "editor",
        "title": "Edit",
        "prefill": "hello"
    }))
    .expect("editor dialog plan");
    assert_eq!(
        editor_plan.replies["accept_prefill"]
            .clone()
            .into_wire("ui-4"),
        json!({"type": "extension_ui_response", "id": "ui-4", "value": "hello"})
    );
    assert!(editor_plan.text_option_ids.contains("submit_text"));
    assert!(editor_plan
        .options
        .iter()
        .any(|o| o.id == "submit_text" && o.accepts_text));

    let input_plan = plan_pi_ui_dialog(&json!({
        "type": "extension_ui_request",
        "id": "ui-5",
        "method": "input",
        "title": "Enter value"
    }))
    .expect("input dialog plan");
    assert!(input_plan.text_option_ids.contains("submit_text"));
    assert_eq!(
        input_plan.replies["cancel"].clone().into_wire("ui-5"),
        json!({"type": "extension_ui_response", "id": "ui-5", "cancelled": true})
    );
}

#[tokio::test]
async fn pi_select_redacts_secrets_uses_opaque_ids_blocks_deny_bypass_and_binds_call() {
    let state = approval_state(SqliteStore::open_memory().unwrap()).await;
    let secret = "sk-proj-1234567890abcdefghijklmnop";
    let secret_kv = format!("api_key={secret}");
    let task: TaskRecord = serde_json::from_value(json!({
        "id": "run_pi_sec", "session_id": "ses_1", "agent_id": "agent",
        "kind": "prompt", "source": "live", "prompt": "test", "status": "running",
        "context": { "kind": "dcc", "attrs": { "call_id": "call_live_42" } },
        "attempts": 1, "max_attempts": 1, "lease_owner": "worker",
        "lease_until": timestamp_after_seconds(120), "run_after": now(),
        "created_at": now(), "updated_at": now()
    }))
    .unwrap();
    state.store.upsert_task(&task).await.unwrap();
    let privacy = stream_privacy::Stream::new(&state);
    let sink = DeltaSink {
        store: state.store.as_ref(),
        task: &task,
        approvals: &state.pending_run_approvals,
        media: None,
        privacy: &privacy,
        receipts: None,
    };
    let params = json!({
        "type": "extension_ui_request",
        "id": "ui-sec-1",
        "method": "select",
        "timeout": 5000,
        "title": format!("Pick key {secret_kv}"),
        "message": format!("Detail {secret_kv}"),
        "options": [
            { "value": secret, "label": "deny", "kind": "reject_once" },
            { "value": "safe", "label": format!("Use {secret_kv}") }
        ]
    });

    let state_clone = state.clone();
    let handle = tokio::spawn(async move {
        let mut saw_card = false;
        for _ in 0..100 {
            let cards = state_clone.pending_run_approvals.for_session("ses_1").await;
            if let Some(card) = cards.iter().find(|c| c.run_id == "run_pi_sec") {
                saw_card = true;
                assert!(!card.title.contains(secret));
                assert!(!card.detail.contains(secret));
                assert_eq!(card.options[0].id, "option_0");
                assert!(card.options[0].kind.is_none());
                assert!(!card.options[1].label.contains(secret));
                // Verify bound_call is preserved for Live Call voice resolution.
                let peek = state_clone
                    .pending_run_approvals
                    .peek_for_call("ses_1", Some("call_live_42"))
                    .await
                    .expect("bound card");
                assert_eq!(peek.bound_call.as_deref(), Some("call_live_42"));
                // The spoofed "deny" / "reject_once" select option must not be classified as deny.
                assert_eq!(peek.deny_option_id.as_deref(), Some("cancel"));
                assert!(peek.allow_option_id.is_none());
                // Passing text value to a select option must be rejected.
                let text_err = state_clone
                    .pending_run_approvals
                    .resolve_pending_with_value(
                        &state_clone,
                        "run_pi_sec",
                        &card.approval_id,
                        Some("option_0"),
                        None,
                        Some("injected"),
                        "http",
                        "owner",
                    )
                    .await;
                assert!(matches!(text_err, Err(ServerError::InvalidRequest(_))));
                // Passing decision="deny" for option_0 must be rejected.
                let deny_err = state_clone
                    .pending_run_approvals
                    .resolve_pending_with_decision(
                        &state_clone,
                        "run_pi_sec",
                        &card.approval_id,
                        Some("option_0"),
                        Some("deny"),
                        "http",
                        "owner",
                    )
                    .await;
                assert!(matches!(deny_err, Err(ServerError::InvalidRequest(_))));
                // Resolving option_0 delivers the original raw value on the wire only.
                state_clone
                    .pending_run_approvals
                    .resolve_pending_with_decision(
                        &state_clone,
                        "run_pi_sec",
                        &card.approval_id,
                        Some("option_0"),
                        None,
                        "http",
                        "owner",
                    )
                    .await
                    .unwrap()
                    .unwrap();
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        assert!(saw_card, "pi select approval card never appeared");
    });

    let reply = request_pi_ui_request(sink, &params).await.unwrap().unwrap();
    handle.await.unwrap();
    assert_eq!(
        reply,
        json!({"type": "extension_ui_response", "id": "ui-sec-1", "value": secret})
    );
    // Stored events must never contain the raw secret.
    let events = state.store.list_events("ses_1", -1).await.unwrap();
    let serialized = serde_json::to_string(&events).unwrap();
    assert!(
        !serialized.contains(secret),
        "secret leaked into events: {serialized}"
    );
}

#[tokio::test]
async fn pi_input_and_editor_accept_explicit_text_without_persisting_value() {
    let state = approval_state(SqliteStore::open_memory().unwrap()).await;
    let secret_text = "sk-user-entered-1234567890abcdef";
    let task: TaskRecord = serde_json::from_value(json!({
        "id": "run_pi_input", "session_id": "ses_1", "agent_id": "agent",
        "kind": "prompt", "source": "web", "prompt": "test", "status": "running",
        "attempts": 1, "max_attempts": 1, "lease_owner": "worker",
        "lease_until": timestamp_after_seconds(120), "run_after": now(),
        "created_at": now(), "updated_at": now()
    }))
    .unwrap();
    state.store.upsert_task(&task).await.unwrap();
    let privacy = stream_privacy::Stream::new(&state);
    let sink = DeltaSink {
        store: state.store.as_ref(),
        task: &task,
        approvals: &state.pending_run_approvals,
        media: None,
        privacy: &privacy,
        receipts: None,
    };
    let params = json!({
        "type": "extension_ui_request",
        "id": "ui-input-1",
        "method": "input",
        "timeout": 5000,
        "title": "Enter API token"
    });
    let state_clone = state.clone();
    let handle = tokio::spawn(async move {
        for _ in 0..100 {
            let cards = state_clone.pending_run_approvals.for_session("ses_1").await;
            if let Some(card) = cards.iter().find(|c| c.run_id == "run_pi_input") {
                // Omitting value for submit_text must be rejected.
                let missing = state_clone
                    .pending_run_approvals
                    .resolve_pending_with_value(
                        &state_clone,
                        "run_pi_input",
                        &card.approval_id,
                        Some("submit_text"),
                        None,
                        None,
                        "http",
                        "owner",
                    )
                    .await;
                assert!(matches!(missing, Err(ServerError::InvalidRequest(_))));
                state_clone
                    .pending_run_approvals
                    .resolve_pending_with_value(
                        &state_clone,
                        "run_pi_input",
                        &card.approval_id,
                        Some("submit_text"),
                        None,
                        Some(secret_text),
                        "http",
                        "owner",
                    )
                    .await
                    .unwrap()
                    .unwrap();
                return;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        panic!("pi input approval card never appeared");
    });

    let reply = request_pi_ui_request(sink, &params).await.unwrap().unwrap();
    handle.await.unwrap();
    assert_eq!(
        reply,
        json!({"type": "extension_ui_response", "id": "ui-input-1", "value": secret_text})
    );
    let events = state.store.list_events("ses_1", -1).await.unwrap();
    let serialized = serde_json::to_string(&events).unwrap();
    assert!(
        !serialized.contains(secret_text),
        "entered text leaked into events: {serialized}"
    );
}

#[tokio::test]
async fn command_execution_approval_preserves_identity_across_summary_inspect_and_resolved_events()
{
    let state = approval_state(SqliteStore::open_memory().unwrap()).await;
    let task: TaskRecord = serde_json::from_value(json!({
        "id": "run_cmd_id", "session_id": "ses_1", "agent_id": "agent",
        "kind": "prompt", "source": "web", "prompt": "test", "status": "running",
        "attempts": 1, "max_attempts": 1, "lease_owner": "worker",
        "lease_until": timestamp_after_seconds(120), "run_after": now(),
        "created_at": now(), "updated_at": now()
    }))
    .unwrap();
    state.store.upsert_task(&task).await.unwrap();
    let privacy = stream_privacy::Stream::new(&state);
    let sink = DeltaSink {
        store: state.store.as_ref(),
        task: &task,
        approvals: &state.pending_run_approvals,
        media: None,
        privacy: &privacy,
        receipts: None,
    };
    let secret = "secret-value-1234567890abcdef";
    let params = json!({
        "title": "Run command: echo ok",
        "detail": "Inspect repo",
        "approval_kind": "command_execution",
        "command_execution": {
            "thread_id": "thr_cmd_1",
            "turn_id": "turn_cmd_1",
            "item_id": "item_cmd_1",
            "approval_id": "appr_native_retry_7",
            "kind": "command",
            "environment_id": "env_local",
            "command": format!("echo api_key={secret}"),
            "cwd": "/workspace",
            "reason": "Inspect workspace",
            "identity_source": "correlated_item"
        },
        "options": [
            { "optionId": "accept", "name": "Allow once", "kind": "allow_once" },
            { "optionId": "decline", "name": "Decline", "kind": "reject_once" }
        ]
    });

    let state_clone = state.clone();
    let handle = tokio::spawn(async move {
        for _ in 0..100 {
            let cards = state_clone.pending_run_approvals.for_session("ses_1").await;
            if let Some(card) = cards.iter().find(|c| c.run_id == "run_cmd_id") {
                assert_eq!(card.approval_kind.as_deref(), Some("command_execution"));
                let ce = card.command_execution.as_ref().expect("summary identity");
                assert_eq!(ce["thread_id"], "thr_cmd_1");
                assert_eq!(ce["turn_id"], "turn_cmd_1");
                assert_eq!(ce["item_id"], "item_cmd_1");
                assert_eq!(ce["approval_id"], "appr_native_retry_7");
                assert_eq!(ce["environment_id"], "env_local");
                assert_eq!(ce["identity_source"], "correlated_item");
                assert!(!ce["command"].as_str().unwrap().contains(secret));

                let peek = state_clone
                    .pending_run_approvals
                    .peek_for_call("ses_1", None)
                    .await
                    .expect("inspect pending card");
                assert_eq!(peek.approval_kind.as_deref(), Some("command_execution"));
                assert_eq!(
                    peek.command_execution.as_ref().unwrap()["item_id"],
                    "item_cmd_1"
                );

                state_clone
                    .pending_run_approvals
                    .resolve_pending_with_decision(
                        &state_clone,
                        "run_cmd_id",
                        &card.approval_id,
                        Some("accept"),
                        Some("allow"),
                        "http",
                        "owner",
                    )
                    .await
                    .unwrap()
                    .unwrap();
                return;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        panic!("command execution approval card never appeared");
    });

    let outcome = request_acp_permission(sink, &params, None)
        .await
        .unwrap()
        .unwrap();
    handle.await.unwrap();
    assert_eq!(outcome["optionId"], "accept");

    let events = state.store.list_events("ses_1", -1).await.unwrap();
    let requested = events
        .iter()
        .find(|e| e.event_type == "prompt.approval.requested")
        .expect("requested event");
    let resolved = events
        .iter()
        .find(|e| e.event_type == "prompt.approval.resolved")
        .expect("resolved event");
    for ev in [requested, resolved] {
        assert_eq!(ev.data["approval_kind"], "command_execution");
        let ce = &ev.data["command_execution"];
        assert_eq!(ce["thread_id"], "thr_cmd_1");
        assert_eq!(ce["turn_id"], "turn_cmd_1");
        assert_eq!(ce["item_id"], "item_cmd_1");
        assert_eq!(ce["approval_id"], "appr_native_retry_7");
        assert_eq!(ce["environment_id"], "env_local");
        assert_eq!(ce["identity_source"], "correlated_item");
        assert!(!ce["command"].as_str().unwrap().contains(secret));
    }
}

#[test]
fn sanitize_command_execution_allowlists_known_string_fields_and_redacts_quoted_secrets() {
    let input = json!({
        "command_execution": {
            "thread_id": "thr_1",
            "turn_id": "turn_1",
            "item_id": "item_1",
            "approval_id": null,
            "kind": "command",
            "environment_id": "env_1",
            "command": r#"curl api_key="alpha beta \"gamma\"" token='one two three' --ok"#,
            "cwd": r#"/work/dir password="my secret pass""#,
            "reason": "Run with API_KEY='spaced secret' && continue",
            "identity_source": "correlated_item",
            "extra_secret": "must-be-dropped",
            "nested": { "token": "must-be-dropped" },
            "args": ["must-be-dropped"]
        }
    });
    let sanitized = sanitize_command_execution(&input).expect("sanitized object");
    let obj = sanitized.as_object().expect("object");
    assert_eq!(obj.len(), 10);
    for dropped in ["extra_secret", "nested", "args"] {
        assert!(!obj.contains_key(dropped), "should drop {dropped}");
    }
    assert_eq!(obj["approval_id"], Value::Null);
    assert_eq!(
        obj["command"],
        "curl api_key=[REDACTED] token=[REDACTED] --ok"
    );
    assert_eq!(obj["cwd"], "/work/dir password=[REDACTED]");
    assert_eq!(obj["reason"], "Run with API_KEY=[REDACTED] && continue");

    // Non-string/non-null values on known keys are also dropped.
    let typed = json!({
        "command_execution": {
            "thread_id": "thr_1",
            "command": { "raw": "hidden" },
            "reason": ["hidden"],
            "environment_id": 42
        }
    });
    let sanitized_typed = sanitize_command_execution(&typed).unwrap();
    let typed_obj = sanitized_typed.as_object().unwrap();
    assert_eq!(typed_obj.len(), 1);
    assert_eq!(typed_obj["thread_id"], "thr_1");
}

#[test]
fn redact_secrets_masks_quoted_and_unquoted_values_safely() {
    assert_eq!(
        redact_secrets(r#"api_key="foo bar baz" token='x y z' plain=ok"#),
        "api_key=[REDACTED] token=[REDACTED] plain=ok"
    );
    assert_eq!(
        redact_secrets(r#"password="a\"b c" next=visible"#),
        "password=[REDACTED] next=visible"
    );
    assert_eq!(
        redact_secrets("token=\"unterminated secret value"),
        "token=[REDACTED]"
    );
    // Multi-byte UTF-8 after backslash inside quotes must not panic.
    assert_eq!(
        redact_secrets("password=\"a\\中 b\" ok"),
        "password=[REDACTED] ok"
    );
}
