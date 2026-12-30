use super::*;

async fn set_mode(f: &Fixture, session: &str, choice: &str) -> (StatusCode, Value) {
    let path = format!("sessions/{session}/policy");
    let before = f.api(&path, Value::Null).await;
    let request=Request::builder().method("PUT").uri(format!("/api/v1/{path}")).header("content-type","application/json")
        .body(Body::from(json!({"session_id":session,"expected_revision":before["revision"],"permission_mode":choice}).to_string())).unwrap();
    let reply = f.app.clone().oneshot(request).await.unwrap();
    let status = reply.status();
    let bytes = axum::body::to_bytes(reply.into_body(), 256 * 1024)
        .await
        .unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

#[tokio::test]
async fn local_acp_modes_and_command_memory_follow_the_owning_native_session() {
    for (provider, edit) in [
        ("antigravity-acp", "accept-edits"),
        ("workbuddy-code", "acceptEdits"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let peer = dir.path().join("worker.cjs");
        std::fs::write(&peer, include_str!("permission_peer.cjs")).unwrap();
        let manifest = dir.path().join("manifests");
        std::fs::create_dir_all(&manifest).unwrap();
        std::fs::write(manifest.join("agent.cuemesh.json"),json!({
            "apiVersion":"cuemesh.dev/v1","kind":"Team","metadata":{"name":"session-permissions"},
            "agents":[{"id":"local","type":"generic","entrypoints":{"acp":{
                "protocol":provider,"command":["node",peer,provider],"cwd":dir.path(),"automation_tools":false
            }},"capabilities":{"sessions":"supported","acp":"supported"}}]
        }).to_string()).unwrap();
        let store = Arc::new(SqliteStore::open(&dir.path().join("acp.db")).unwrap());
        store.migrate().await.unwrap();
        let state = AppState::new(
            Directory::new(ManifestSet::load(&manifest).unwrap()),
            store,
            "local",
            "127.0.0.1:7474",
            None,
        )
        .unwrap()
        .with_manifest_directory(manifest)
        .with_accounts_directory(dir.path().join("accounts"))
        .with_personal_directory(dir.path().join("personal"))
        .with_runtimes_directory(dir.path().join("runtimes"));
        // A standalone caller need not PUT a policy before the very first
        // one-time decision. The peer must actually receive its approval.
        let standalone = Fixture {
            app: router(state.clone()),
            state: state.clone(),
        };
        let fresh = standalone
            .api("sessions", json!({"agent_id":"local"}))
            .await;
        let sid = fresh["id"].as_str().unwrap();
        let submitted = standalone
            .api(
                &format!("sessions/{sid}/runs"),
                json!({"content":"Read once"}),
            )
            .await;
        let task = standalone.claim().await;
        assert_eq!(task.id, submitted["id"]);
        let run = task.clone();
        let worker = state.clone();
        let handle = tokio::spawn(async move { execute_task(&worker, run).await });
        let request = wait_for_runtime_event(&state, &task, "prompt.approval.requested").await;
        let id = request["approval_id"].as_str().unwrap();
        let reply = standalone
            .api(
                &format!("runs/{}/approvals/{id}", task.id),
                json!({"session_id":sid,"option_id":"once"}),
            )
            .await;
        assert_eq!(reply["status"], "resolved");
        timeout(Duration::from_secs(15), handle)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            run_output(&state, &task).await.unwrap().as_deref(),
            Some("once")
        );
        state
            .runtime_sessions
            .get(sid)
            .await
            .session
            .lock()
            .await
            .disconnect(&state, "local", sid)
            .await;

        let (state, _host) = state.with_desktop_foreground_policy(&[]).unwrap();
        let f = Fixture {
            app: router(state.clone()),
            state,
        };
        let row = f.api("sessions", json!({"agent_id":"local"})).await;
        let id = row["id"].as_str().unwrap();
        assert_eq!(
            set_mode(&f, id, "fullAccess").await.0,
            StatusCode::FORBIDDEN
        );
        let (status, settings) = set_mode(&f, id, "workspace-write").await;
        assert_eq!(status, StatusCode::OK, "{settings}");
        assert_eq!(settings["configured"]["permission_mode"], edit);
        let path = format!("sessions/{id}");
        for i in 0..7 {
            if i == 1 || i == 3 {
                assert_eq!(set_mode(&f, id, "approval").await.0, StatusCode::OK);
            }
            // A completion-time change correctly parks the dispatched run
            // for reconciliation. It must be the final turn in this session.
            if i == 6 {
                assert_eq!(set_mode(&f, id, "plan").await.0, StatusCode::OK);
            }
            if i == 4 {
                assert_eq!(set_mode(&f, id, "workspace-write").await.0, StatusCode::OK);
            }
            let body = match i {
                6 => json!({"content":"completion-drift"}),
                4 => json!({"content":"One turn only", "options":{"permission_mode":"plan"}}),
                _ => json!({"content":"Check local command"}),
            };
            let queued = f.api(&format!("{path}/runs"), body).await;
            let task = f.claim().await;
            assert_eq!(task.id, queued["id"]);
            let run = task.clone();
            let state = f.state.clone();
            let handle = tokio::spawn(async move { execute_task(&state, run).await });
            if i == 1 || i == 3 {
                let request =
                    wait_for_runtime_event(&f.state, &task, "prompt.approval.requested").await;
                assert_eq!(
                    request["command_execution"]["session_scope"], "cuemesh_command",
                    "{request}"
                );
                let callback = request["approval_id"].as_str().unwrap();
                let decision = if i == 1 {
                    run_approvals::SESSION_COMMAND_OPTION
                } else {
                    "decline"
                };
                let reply = f
                    .api(
                        &format!("runs/{}/approvals/{callback}", task.id),
                        json!({"session_id":id,"option_id":decision}),
                    )
                    .await;
                assert_eq!(reply["session_id"], id);
                assert_eq!(reply["status"], "resolved");
            }
            timeout(Duration::from_secs(15), handle)
                .await
                .unwrap()
                .unwrap();
            let view = f.api(&format!("{path}/policy"), Value::Null).await;
            let result = f.state.store.get_task(&task.id).await.unwrap().unwrap();
            if i == 6 {
                assert_ne!(result.status, "completed");
                assert_eq!(view["sync_state"], "rejected");
                assert_eq!(view["proven_callable"], false);
            } else {
                assert_eq!(result.status, "completed", "{:?}", result.last_error);
                assert_eq!(
                    run_output(&f.state, &task).await.unwrap().as_deref(),
                    Some(match i {
                        0 | 5 => edit,
                        4 => "plan",
                        3 => "deny",
                        _ => "once",
                    })
                );
                assert_eq!(view["provider"], provider);
                assert_eq!(
                    view["effective"]["permission_mode"],
                    match i {
                        0 | 5 => edit,
                        4 => "plan",
                        _ => "default",
                    }
                );
                if i == 4 {
                    assert_eq!(view["configured"]["permission_mode"], edit);
                    assert!(f
                        .state
                        .runtime_sessions
                        .get(id)
                        .await
                        .session
                        .lock()
                        .await
                        .first_prompt());
                }
                assert_eq!(view["proven_callable"], true);
                let events = f.state.store.list_events(id, -1).await.unwrap();
                assert_eq!(
                    events
                        .iter()
                        .filter(|e| e.data["run_id"] == task.id
                            && e.event_type == "prompt.approval.reused")
                        .count(),
                    usize::from(i == 2)
                );
            }
        }
        f.state
            .runtime_sessions
            .get(id)
            .await
            .session
            .lock()
            .await
            .disconnect(&f.state, "local", id)
            .await;
    }
}
