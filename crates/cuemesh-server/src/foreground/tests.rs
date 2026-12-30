//! No scheduler, sockets, credentials, home directories or provider executables.
//! Exercise the real router, admission store and final pre-write guard.
use super::*;
use axum::body::{to_bytes, Body};
use cuemesh_manifest::ManifestSet;
use cuemesh_persist::SqliteStore;
use tower::ServiceExt;

const AGENT: &str = "synthetic-native";
const ID: &str = "ses_synthetic";
const POLICY: &str = "/api/v1/sessions/ses_synthetic/policy";
const RUNS: &str = "/api/v1/sessions/ses_synthetic/runs";

struct Fixture {
    state: AppState,
    host: DesktopForeground,
    current: Arc<AtomicBool>,
}

fn request(method: &str, path: &str, body: Value) -> Request<Body> {
    Request::builder()
        .method(method)
        .uri(path)
        .header("content-type", "application/json")
        .header("idempotency-key", "manual-1")
        .body(Body::from(body.to_string()))
        .unwrap()
}

fn direct() -> Value {
    json!({
        "content":"synthetic prompt",
        "context":{"kind":"other","app":"dcc-buddy","attrs":{"input_modality":"text"}},
        "options":{},
        "full_access":{"session_id":ID, "agent_id":AGENT, "account_id":"default",
            "provider":CODEX, "expected_revision":1}
    })
}

async fn send(state: &AppState, req: Request<Body>) -> (StatusCode, Value) {
    let response = router(state.clone()).oneshot(req).await.unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

impl Fixture {
    async fn new() -> Self {
        let set = ManifestSet {
            team: serde_json::from_value(json!({
                "apiVersion":"cuemesh.dev/v1", "kind":"Team","metadata":{"name":"synthetic"},
                "agents":[
                    {"id":AGENT, "type":"generic","entrypoints":{"acp":{
                        "command":["nonexistent-test-only"],"protocol":CODEX}}},
                    {"id":"other", "type":"generic","entrypoints":{"acp":{
                        "command":["nonexistent-test-only"],"protocol":"claude-cli"}}}
                ]
            }))
            .unwrap(),
            files: Vec::new(),
        };
        let store = Arc::new(SqliteStore::open_memory().unwrap());
        store.migrate().await.unwrap();
        let (state, host) = AppState::new(
            Directory::new(set),
            store.clone(),
            "local",
            "127.0.0.1:0",
            None,
        )
        .unwrap()
        .with_owner_pid(Some(std::process::id()))
        .with_desktop_foreground_policy(&[AGENT, "other"])
        .unwrap();
        for (id, agent) in [
            (ID, AGENT),
            ("second", AGENT),
            ("personal_synthetic-native", AGENT),
            ("unsupported", "other"),
        ] {
            let mut session = new_session(agent);
            session.id = id.into();
            store.upsert_session(&session).await.unwrap();
        }
        Self {
            state,
            host,
            current: Arc::new(AtomicBool::new(true)),
        }
    }

    fn private(&self, method: &str, path: &str, body: Value) -> Request<Body> {
        let mut req = request(method, path, body);
        let current = self.current.clone();
        self.host.bind(&mut req, move |scope, action| {
            current.load(Ordering::Acquire)
                && scope.account_id == accounts::DEFAULT_ACCOUNT_ID
                && match action {
                    DesktopPolicyAction::Inspect => true,
                    DesktopPolicyAction::Configure => {
                        scope.session_id == ID && scope.expected_revision == 0
                    }
                    DesktopPolicyAction::Submit { key, content } => {
                        key == "manual-1" && content == "synthetic prompt"
                    }
                    DesktopPolicyAction::Dispatch { key, run_id } => {
                        key == "manual-1" && !run_id.is_empty()
                    }
                }
        });
        req
    }

    async fn configured() -> Self {
        let f = Self::new().await;
        let (status, initial) = send(&f.state, f.private("GET", POLICY, Value::Null)).await;
        assert_eq!(status, StatusCode::OK, "{initial}");
        assert_eq!(initial["capabilities"]["full_access_per_run"], true);
        let (status, receipt) = send(
            &f.state,
            f.private(
                "PUT",
                POLICY,
                json!({"expected_revision":0,"permission_mode":FULL}),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{receipt}");
        assert_eq!(receipt["capabilities"]["full_access_per_run"], true);
        assert_eq!(receipt["revision"], 1);
        let (_, fresh) = send(&f.state, f.private("GET", POLICY, Value::Null)).await;
        assert_eq!(fresh["capabilities"]["full_access_per_run"], true);
        assert_eq!(
            fresh["configured"],
            json!({"permission_mode":FULL,"sandbox":FULL,"approval_policy":"never"})
        );
        f
    }

    async fn claim(&self) -> TaskRecord {
        self.state
            .store
            .claim_next_task(
                &now(),
                &timestamp_after_seconds(120),
                &self.state.instance_id,
            )
            .await
            .unwrap()
            .unwrap()
    }

    async fn plan(&self) -> EffectivePolicyPlan {
        let entry = &self.state.directory.agent(AGENT).unwrap().entrypoints["acp"];
        runtime_policy::resolve_codex_turn_policy(
            self.state.store.as_ref(),
            ID,
            &self.state.account_id,
            entry,
            None,
            false,
        )
        .await
        .unwrap()
    }
}

#[tokio::test]
async fn bounded_compatibility_and_no_implicit_or_public_opt_in() {
    let f = Fixture::new().await;
    let mut standalone = f.state.clone().with_owner_pid(None);
    standalone.desktop_foreground = None;
    for state in [&standalone, &f.state] {
        let (status, view) = send(state, request("GET", POLICY, Value::Null)).await;
        assert_eq!(status, StatusCode::OK);
        assert_ne!(view["capabilities"]["full_access_per_run"], true);
        assert!(!send(state, request("POST", RUNS, direct()))
            .await
            .0
            .is_success());
    }
    let bounded = json!({"expected_revision":0,"permission_mode":"read-only"});
    assert_eq!(
        send(&f.state, request("PUT", POLICY, bounded)).await.0,
        StatusCode::OK
    );
    assert!(!send(&f.state, f.private("POST", RUNS, direct()))
        .await
        .0
        .is_success());
    for invalid in [
        f.private("POST", RUNS, json!({"content":"missing scope"})),
        request(
            "POST",
            RUNS,
            json!({"content":"wider","options":{"permission_mode":"workspace-write"}}),
        ),
    ] {
        assert!(!send(&f.state, invalid).await.0.is_success());
    }
    let (status, run) = send(
        &f.state,
        request(
            "POST",
            RUNS,
            json!({"content":"bounded","options":{"permission_mode":"plan"}}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{run}");
    assert!(run.get("full_access").is_none());
    let task = f.claim().await;
    assert!(claim(&f.state, &task).await.unwrap().is_none());
    worker(&f.state, &task).await.unwrap();
    assert_eq!(task.source, "web");
    assert_eq!(
        f.plan().await.expected_sandbox.as_deref(),
        Some("read-only")
    );
}

#[tokio::test]
async fn claude_requires_an_explicit_native_registration_and_one_matching_direct_turn() {
    let base = Fixture::new().await;
    let program = std::env::current_exe().unwrap();
    let (state, host) = base
        .state
        .with_desktop_foreground_providers(&[("other", CLAUDE, &program)])
        .unwrap();
    let f = Fixture {
        state,
        host,
        current: base.current,
    };
    let policy = "/api/v1/sessions/unsupported/policy";
    let runs = "/api/v1/sessions/unsupported/runs";
    let (_, public) = send(&f.state, request("GET", policy, Value::Null)).await;
    assert_ne!(public["capabilities"]["full_access_per_run"], true);
    let (_, private) = send(&f.state, f.private("GET", policy, Value::Null)).await;
    assert_eq!(private["capabilities"]["full_access_per_run"], true);
    let update = json!({"expected_revision":0,"permission_mode":CLAUDE_FULL});
    assert!(!send(&f.state, request("PUT", policy, update.clone()))
        .await
        .0
        .is_success());
    for mode in ["auto", FULL] {
        let invalid = f.private(
            "PUT",
            policy,
            json!({"expected_revision":0,"permission_mode":mode}),
        );
        assert!(!send(&f.state, invalid).await.0.is_success());
    }
    let mut put = request("PUT", policy, update);
    f.host.bind(&mut put, |scope, action| {
        scope.provider == CLAUDE
            && scope.agent_id == "other"
            && scope.session_id == "unsupported"
            && scope.expected_revision == 0
            && matches!(action, DesktopPolicyAction::Configure)
    });
    let (status, configured) = send(&f.state, put).await;
    assert_eq!(status, StatusCode::OK, "{configured}");
    assert_eq!(
        configured["configured"],
        json!({"permission_mode":CLAUDE_FULL})
    );
    assert_eq!(configured["execution_class"], "elevated_bypass");
    assert!(!send(
        &f.state,
        request("POST", runs, json!({"content":"ordinary"}))
    )
    .await
    .0
    .is_success());

    let mut input = direct();
    input["full_access"]["agent_id"] = json!("other");
    input["full_access"]["session_id"] = json!("unsupported");
    assert!(!send(&f.state, f.private("POST", runs, input.clone()))
        .await
        .0
        .is_success());
    input["full_access"]["provider"] = json!(CLAUDE);
    let call = send(&f.state, f.private("POST", runs, input.clone()));
    tokio::pin!(call);
    tokio::select! {
        result = &mut call => panic!("unexpected early receipt {result:?}"),
        _ = f.state.scheduler_notify.notified() => {}
    }
    let task = f.claim().await;
    let _claim = claim(&f.state, &task).await.unwrap().unwrap();
    let entry = &f.state.directory.agent("other").unwrap().entrypoints["acp"];
    assert_eq!(
        launch_entry(&f.state, Some(&task), entry)
            .unwrap()
            .command
            .as_ref()
            .unwrap(),
        &[program.to_str().unwrap()]
    );
    assert_ne!(
        launch_entry(&f.state, None, entry)
            .unwrap()
            .command
            .as_ref()
            .unwrap(),
        &[program.to_str().unwrap()]
    );
    assert!(claude_plan(&f.state, &task, true, false).await.is_err());
    let plan = claude_plan(&f.state, &task, false, false).await.unwrap();
    assert_eq!(plan.expected_claude_mode.as_deref(), Some(CLAUDE_FULL));
    assert!(codex(&f.state, &task, &plan, true).await.is_err());
    claude_plan(&f.state, &task, false, true).await.unwrap();
    assert!(claude_plan(&f.state, &task, false, true).await.is_err());
    let (status, receipt) = call.await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(receipt["full_access"], input["full_access"]);
}

#[tokio::test]
async fn authorized_direct_receipt_requires_a_live_single_worker_and_matching_native_plan() {
    let f = Fixture::configured().await;
    let call = send(&f.state, f.private("POST", RUNS, direct()));
    tokio::pin!(call);
    tokio::select! {
        result = &mut call => panic!("premature acceptance or error {result:?}"),
        _ = f.state.scheduler_notify.notified() => {}
    }
    let task = f.claim().await;
    assert_eq!(task.source, SOURCE);
    assert!(!json!(&task).to_string().contains("full_access"));
    let scoped = deployment::for_attempt(&f.state, &task).await.unwrap();
    let _claim = claim(&scoped, &task).await.unwrap().unwrap();
    worker(&scoped, &task).await.unwrap();
    let plan = f.plan().await;
    codex(&scoped, &task, &plan, false).await.unwrap();
    codex(&scoped, &task, &plan, true).await.unwrap();
    assert!(codex(&scoped, &task, &plan, true).await.is_err());
    let (status, receipt) = call.await;
    assert_eq!(status, StatusCode::ACCEPTED, "{receipt}");
    assert_eq!(receipt["id"], task.id);
    assert_eq!(receipt["status"], "running");
    assert_eq!(receipt["attempts"], 1);
    assert_eq!(receipt["session_id"], ID);
    assert_eq!(receipt["agent_id"], AGENT);
    assert_eq!(receipt["full_access"], direct()["full_access"]);
    assert!(!send(&f.state, f.private("POST", RUNS, direct()))
        .await
        .0
        .is_success());
    assert_eq!(f.state.store.list_tasks().await.unwrap().len(), 1);
}

#[tokio::test]
async fn wrong_authority_scope_bypass_and_indirect_inputs_are_never_admitted() {
    let f = Fixture::configured().await;
    assert!(!send(&f.state, request("POST", RUNS, direct()))
        .await
        .0
        .is_success());
    for (key, value) in [
        ("account_id", json!("another")),
        ("agent_id", json!("other")),
        ("session_id", json!("second")),
        ("provider", json!("claude-cli")),
        ("provider", json!("generic-acp")),
        ("expected_revision", json!(0)),
        ("expected_revision", json!(2)),
        ("expected_revision", json!("1")),
        ("expected_revision", json!(-1)),
        ("approved", json!(true)),
    ] {
        let mut body = direct();
        body["full_access"][key] = value;
        assert!(
            !send(&f.state, f.private("POST", RUNS, body))
                .await
                .0
                .is_success(),
            "{key}"
        );
    }
    for (key, value) in [
        ("run_after", json!(now())),
        ("user_task", json!({})),
        ("notification", json!({})),
        ("runtime_fallback", json!({})),
        ("goal", json!({})),
        ("parent_run_id", json!("delegated")),
        ("source", json!("live")),
        ("lane", json!("parallel")),
        ("auto_run", json!(true)),
        ("context", json!({"kind":"voice","app":"dcc-buddy"})),
        (
            "context",
            json!({"kind":"other","app":"dcc-buddy","attrs":{"input_modality":"voice_dictation"}}),
        ),
        (
            "context",
            json!({"kind":"other","app":"dcc-buddy","attrs":{"input_modality":"text","speech":{}}}),
        ),
        ("options", json!({"permission_mode":"auto"})),
        ("options", json!({"permission_mode":null})),
        ("options", json!({"execution":{}})),
        ("options", json!({"persistent":true})),
        ("options", json!({"skill_ids":["x"]})),
        ("options", json!({"ignore_rate_limit_hold":true})),
        ("options", json!({"approval_policy":"never"})),
        ("full_access", Value::Null),
        ("content", json!("replaced prompt")),
    ] {
        let mut body = direct();
        body[key] = value;
        assert!(
            !send(&f.state, f.private("POST", RUNS, body))
                .await
                .0
                .is_success(),
            "{key}"
        );
    }
    let mut missing_key = f.private("POST", RUNS, direct());
    missing_key.headers_mut().remove("idempotency-key");
    assert!(!send(&f.state, missing_key).await.0.is_success());
    for path in [
        "/api/v1/personal/synthetic-native/runs",
        "/api/v1/sessions/personal_synthetic-native/runs",
    ] {
        assert!(!send(&f.state, f.private("POST", path, direct()))
            .await
            .0
            .is_success());
    }
    assert!(f.state.store.list_tasks().await.unwrap().is_empty());
}

#[tokio::test]
async fn restart_scope_loss_revocation_and_task_mutation_stop_native_delivery() {
    let f = Fixture::configured().await;
    let call = send(&f.state, f.private("POST", RUNS, direct()));
    tokio::pin!(call);
    tokio::select! {
        result = &mut call => panic!("unexpected early result {result:?}"),
        _ = f.state.scheduler_notify.notified() => {}
    }
    let task = f.claim().await;
    let (restarted, _) = f
        .state
        .clone()
        .with_desktop_foreground_policy(&[AGENT])
        .unwrap();
    assert!(claim(&restarted, &task).await.is_err());
    for mutation in 0..8 {
        let mut changed = task.clone();
        match mutation {
            0 => changed.agent_id = "other".into(),
            1 => changed.session_id = Some("second".into()),
            2 => changed.thread_id = Some("parallel".into()),
            3 => changed.attempts += 1,
            4 => changed.lease_generation += 1,
            5 => changed.lease_owner = Some("another".into()),
            6 => changed.prompt = "delegated".into(),
            _ => changed.options_json = Some(json!({"permission_mode":"auto"}).to_string()),
        }
        assert!(claim(&f.state, &changed).await.is_err());
    }
    let _claim = claim(&f.state, &task).await.unwrap().unwrap();
    assert!(claim(&f.state, &task).await.is_err());
    let plan = f.plan().await;
    let mut stale = plan.clone();
    stale.revision = Some(2);
    assert!(codex(&f.state, &task, &stale, true).await.is_err());
    let mut resume = plan.clone();
    resume.is_resume = true;
    assert!(codex(&f.state, &task, &resume, true).await.is_err());
    f.current.store(false, Ordering::Release);
    assert!(codex(&f.state, &task, &plan, true).await.is_err());
    f.current.store(true, Ordering::Release);
    let revoke = request(
        "POST",
        &format!("{POLICY}/revoke"),
        json!({"expected_revision":1}),
    );
    assert_eq!(send(&f.state, revoke).await.0, StatusCode::OK);
    assert!(codex(&f.state, &task, &plan, true).await.is_err());
    assert!(worker(&f.state, &task).await.is_err());
}

#[tokio::test]
async fn saved_policy_never_authorizes_legacy_voice_background_or_pending_after_disconnect() {
    let f = Fixture::configured().await;
    let session = ensure_session(&f.state, ID).await.unwrap();
    let mut restarted = f.state.clone().with_owner_pid(None);
    restarted.desktop_foreground = None;
    for state in [&f.state, &restarted] {
        for source in [
            "web",
            "live",
            "im",
            "schedule",
            "automation",
            "studio",
            "personal",
            "subagent",
            SOURCE,
        ] {
            assert!(
                enqueue_prompt(state, &session, "unconfirmed", source, None)
                    .await
                    .is_err(),
                "{source}"
            );
        }
        let (_, view) = send(state, request("GET", POLICY, Value::Null)).await;
        assert_ne!(view["capabilities"]["full_access_per_run"], true);
        assert!(
            !send(state, request("POST", RUNS, json!({"content":"ordinary"})))
                .await
                .0
                .is_success()
        );
    }
    assert!(f.state.store.list_tasks().await.unwrap().is_empty());
    {
        let call = send(&f.state, f.private("POST", RUNS, direct()));
        tokio::pin!(call);
        tokio::select! {
            result = &mut call => panic!("unexpected early result {result:?}"),
            _ = f.state.scheduler_notify.notified() => {}
        }
    }
    let task = f.claim().await;
    assert!(claim(&f.state, &task).await.is_err());
    let mut old = task.clone();
    old.source = "web".into();
    assert!(worker(&f.state, &old).await.is_err());
    assert!(worker(&restarted, &old).await.is_err());
    let reduce = request(
        "PUT",
        POLICY,
        json!({"expected_revision":1,"permission_mode":"read-only"}),
    );
    assert_eq!(send(&f.state, reduce).await.0, StatusCode::OK);
    assert!(claim(&f.state, &task).await.is_err());
}

#[tokio::test]
async fn only_paired_production_owner_can_inspect_or_configure_exact_supported_policy() {
    let f = Fixture::new().await;
    let (foreign, _) = f
        .state
        .clone()
        .with_desktop_foreground_policy(&[AGENT])
        .unwrap();
    let (no_agents, _) = f.state.clone().with_desktop_foreground_policy(&[]).unwrap();
    for state in [foreign, no_agents, f.state.clone().with_owner_pid(None)] {
        let (_, view) = send(&state, f.private("GET", POLICY, Value::Null)).await;
        assert_ne!(view["capabilities"]["full_access_per_run"], true);
    }
    for id in ["unsupported", "personal_synthetic-native"] {
        let (_, view) = send(
            &f.state,
            f.private("GET", &format!("/api/v1/sessions/{id}/policy"), Value::Null),
        )
        .await;
        assert_ne!(view["capabilities"]["full_access_per_run"], true);
    }
    for mode in ["auto", "bypassPermissions", FULL] {
        let put = request(
            "PUT",
            POLICY,
            json!({"expected_revision":0,"permission_mode":mode}),
        );
        assert!(!send(&f.state, put).await.0.is_success());
        let post = request(
            "POST",
            RUNS,
            json!({"content":"ordinary","options":{"permission_mode":mode}}),
        );
        assert!(!send(&f.state, post).await.0.is_success());
    }
    for body in [
        json!({"expected_revision":0,"permission_mode":"auto"}),
        json!({"expected_revision":0,"permission_mode":"bypassPermissions"}),
        json!({"expected_revision":0,"permission_mode":FULL,"sandbox":FULL}),
        json!({"expected_revision":0,"sandbox":"dangerFullAccess"}),
        json!({"expected_revision":0,"approval_policy":"never"}),
        json!({"expected_revision":0,"permission_mode":"read-only","approval_policy":"never"}),
    ] {
        assert!(!send(&f.state, f.private("PUT", POLICY, body))
            .await
            .0
            .is_success());
    }
    f.current.store(false, Ordering::Release);
    let (_, view) = send(&f.state, f.private("GET", POLICY, Value::Null)).await;
    assert_ne!(view["capabilities"]["full_access_per_run"], true);
    assert_eq!(view["revision"], 0);
    assert!(!send(
        &f.state,
        f.private(
            "PUT",
            POLICY,
            json!({"expected_revision":0,"permission_mode":FULL})
        )
    )
    .await
    .0
    .is_success());
}

#[tokio::test]
async fn late_claim_and_reset_with_unchanged_policy_cannot_resurrect_consent() {
    for late in [true, false] {
        let f = Fixture::configured().await;
        let call = send(&f.state, f.private("POST", RUNS, direct()));
        tokio::pin!(call);
        tokio::select! {
            result = &mut call => panic!("unexpected early result {result:?}"),
            _ = f.state.scheduler_notify.notified() => {}
        }
        let task = f.claim().await;
        if late {
            tokio::time::pause();
            tokio::time::advance(CLAIM_WINDOW + Duration::from_millis(1)).await;
            assert!(claim(&f.state, &task).await.is_err());
            assert!(!call.await.0.is_success());
            tokio::time::resume();
        } else {
            let lease = claim(&f.state, &task).await.unwrap().unwrap();
            let plan = f.plan().await;
            assert!(check_parent(&f.state, Some(&task.id), None).await.is_err());
            let session = ensure_session(&f.state, ID).await.unwrap();
            assert!(coding_run::inherit(&f.state, &task, &session)
                .await
                .is_err());
            codex_app_server::clear_external_thread_binding(f.state.store.as_ref(), ID)
                .await
                .unwrap();
            assert_eq!(f.plan().await.revision, plan.revision);
            assert!(codex(&f.state, &task, &plan, true).await.is_err());
            drop(lease);
            assert!(!call.await.0.is_success());
        }
    }
}

#[tokio::test]
async fn bearer_relay_device_and_changed_owner_cannot_supply_a_private_proof() {
    use cuemesh_core::platform::AuthMethod;
    let f = Fixture::new().await;
    let owner = Principal::local_owner();
    let expected = scope(&ensure_session(&f.state, ID).await.unwrap(), &f.state, 0);
    for mutation in 0..10 {
        let mut actor = owner.clone();
        let mut state = f.state.clone();
        match mutation {
            0 => actor.auth_method = AuthMethod::StaticToken,
            1 => actor.subject_id = "account:other".into(),
            2 => actor.roles.clear(),
            3 => actor.scopes.clear(),
            4 => actor.tenant_id = "other".into(),
            5 => state.ingress = Ingress::Relay,
            6 => state.device = Some("synthetic-device".into()),
            7 => state.mode = "remote".into(),
            8 => state.bind = "0.0.0.0:0".into(),
            _ => state.instance_id = "replaced".into(),
        }
        let req = f.private("GET", POLICY, Value::Null);
        let proof = req.extensions().get::<Proof>().unwrap();
        assert!(proof
            .check(&state, &actor, &expected, DesktopPolicyAction::Inspect)
            .await
            .is_err());
    }
    let req = f.private("GET", POLICY, Value::Null);
    let proof = req.extensions().get::<Proof>().unwrap();
    proof
        .check(&f.state, &owner, &expected, DesktopPolicyAction::Inspect)
        .await
        .unwrap();
    assert!(proof
        .check(&f.state, &owner, &expected, DesktopPolicyAction::Inspect)
        .await
        .is_err());
}

#[tokio::test]
async fn unmarked_auto_and_incomplete_native_legacy_records_never_expand() {
    let f = Fixture::configured().await;
    let key = runtime_policy::policy_key(ID);
    let (rev, mut saved) = f.state.store.settings(&key).await.unwrap();
    saved["policy"]
        .as_object_mut()
        .unwrap()
        .remove("foreground_agent_id");
    saved["policy"]["desired"]["permission_mode"] = json!("auto");
    f.state
        .store
        .replace_settings(&key, rev, saved)
        .await
        .unwrap();
    // deployment::contract_for also considers an out-of-process desktop
    // owner desktop-owned. Old rows do not yet have our deny-only marker.
    let other_pid = if std::process::id() == 42 { 43 } else { 42 };
    let mut sidecar = f.state.clone().with_owner_pid(Some(other_pid));
    sidecar.desktop_foreground = None;
    let (status, _) = send(
        &sidecar,
        request("POST", RUNS, json!({"content":"sidecar"})),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    let (_, view) = send(&sidecar, f.private("GET", POLICY, Value::Null)).await;
    assert_ne!(view["capabilities"]["full_access_per_run"], true);
    for malformed in [false, true] {
        if malformed {
            let (rev, mut saved) = f.state.store.settings(&key).await.unwrap();
            saved["policy"]["desired"]["permission_mode"] = json!(FULL);
            saved["policy"]["configured"]["approval_policy"] = Value::Null;
            f.state
                .store
                .replace_settings(&key, rev, saved)
                .await
                .unwrap();
        }
        let (_, view) = send(&f.state, f.private("GET", POLICY, Value::Null)).await;
        assert_ne!(view["capabilities"]["full_access_per_run"], true);
        assert!(!send(&f.state, f.private("POST", RUNS, direct()))
            .await
            .0
            .is_success());
        assert!(
            !send(&f.state, request("POST", RUNS, json!({"content":"legacy"})))
                .await
                .0
                .is_success()
        );
        assert!(f.state.store.list_tasks().await.unwrap().is_empty());
    }
}

#[test]
fn incomplete_or_busy_snapshot_cannot_prove_foreground() {
    let scope: DesktopPolicyScope =
        serde_json::from_value(direct()["full_access"].clone()).unwrap();
    let good = json!({
        "session":{"id":ID,"agent_id":AGENT,"status":"open"},
        "active_tasks":[], "pending_approval_ids":[], "unresolved_run_ids":[],
        "truncated":{"active_tasks":false,"pending_approval_ids":false,"unresolved_run_ids":false},
        "needs_reconciliation":false
    });
    assert!(idle(&good, &scope, None));
    for field in ["active_tasks", "pending_approval_ids", "unresolved_run_ids"] {
        let mut snapshot = good.clone();
        snapshot[field] = json!(["busy"]);
        assert!(!idle(&snapshot, &scope, None));
        snapshot[field] = Value::Null;
        assert!(!idle(&snapshot, &scope, None));
        snapshot[field] = json!([]);
        snapshot["truncated"][field] = json!(true);
        assert!(!idle(&snapshot, &scope, None));
    }
    let mut snapshot = good;
    snapshot["needs_reconciliation"] = json!(true);
    assert!(!idle(&snapshot, &scope, None));
}

#[test]
fn bounded_accepts_normalized_aliases_and_rejects_never() {
    for (sandbox, approval) in [
        ("readOnly", "onRequest"),
        ("workspaceWrite", "onFailure"),
        ("read-only", "untrusted"),
    ] {
        assert!(bounded(&NormalizedPolicy {
            permission_mode: Some("read-only".into()),
            sandbox: Some(sandbox.into()),
            approval_policy: Some(approval.into()),
            ..Default::default()
        }));
    }
    assert!(!bounded(&NormalizedPolicy {
        permission_mode: Some("read-only".into()),
        approval_policy: Some("never".into()),
        ..Default::default()
    }));
    assert!(!bounded(&NormalizedPolicy {
        sandbox: Some("dangerFullAccess".into()),
        ..Default::default()
    }));
}

#[tokio::test]
async fn failed_full_access_allows_reconfirmation_but_blocks_submit() {
    let f = Fixture::configured().await;
    let key = runtime_policy::policy_key(ID);
    let (rev, mut saved) = f.state.store.settings(&key).await.unwrap();
    saved["policy"]["last_error"] = json!("transient failure");
    f.state
        .store
        .replace_settings(&key, rev, saved)
        .await
        .unwrap();
    assert!(!send(&f.state, f.private("POST", RUNS, direct()))
        .await
        .0
        .is_success());
    let mut reconfirm = request(
        "PUT",
        POLICY,
        json!({"expected_revision":1,"permission_mode":FULL}),
    );
    f.host.bind(&mut reconfirm, |scope, action| {
        scope.account_id == accounts::DEFAULT_ACCOUNT_ID
            && scope.session_id == ID
            && scope.expected_revision == 1
            && matches!(action, DesktopPolicyAction::Configure)
    });
    assert_eq!(send(&f.state, reconfirm).await.0, StatusCode::OK);
    let (_, record) = runtime_policy::load_record(f.state.store.as_ref(), ID)
        .await
        .unwrap();
    let record = record.unwrap();
    assert_eq!(record.revision, 2);
    assert!(record.last_error.is_none());
}

#[tokio::test]
async fn worker_allows_cross_provider_fallback_only_when_marked() {
    let f = Fixture::new().await;
    let bounded = json!({"expected_revision":0,"permission_mode":"read-only"});
    assert_eq!(
        send(&f.state, request("PUT", POLICY, bounded)).await.0,
        StatusCode::OK
    );

    let mut task = TaskRecord {
        id: "task_fallback_worker".into(),
        session_id: Some(ID.into()),
        agent_id: "other".into(),
        kind: "prompt".into(),
        source: "api".into(),
        thread_id: None,
        worker_id: Some(f.state.instance_id.clone()),
        execution_dir: None,
        deployment_admission: None,
        prompt: "synthetic fallback".into(),
        options_json: None,
        context: None,
        status: "running".into(),
        attempts: 1,
        max_attempts: 1,
        run_after: now(),
        lease_until: Some(timestamp_after_seconds(120)),
        lease_owner: Some(f.state.instance_id.clone()),
        lease_generation: 1,
        waiting_reason: None,
        last_error: None,
        created_at: now(),
        updated_at: now(),
        completed_at: None,
    };

    // Without fallback_runtime marker, cross-provider execution is denied.
    assert!(worker(&f.state, &task).await.is_err());

    // Mismatched fallback_runtime marker is also denied.
    task.context = Some(json!({"fallback_runtime": AGENT}));
    assert!(worker(&f.state, &task).await.is_err());

    // A marker alone cannot authorize switching a session's provider.
    task.context = Some(json!({"fallback_runtime": "other"}));
    assert!(worker(&f.state, &task).await.is_err());
    task.context = Some(
        json!({"runtime_fallback":{"runtimes":["other"]}, "original_runtime": AGENT,
        "fallback_runtime": "other","runtime_fallback_status":"fallback_dispatched",
        "runtime_fallback_tried":[AGENT]}),
    );
    assert!(worker(&f.state, &task).await.is_ok());
    let mut record = runtime_policy::load_record(f.state.store.as_ref(), ID)
        .await
        .unwrap()
        .1
        .unwrap();
    for target in [
        PolicyProvider::WorkbuddyCode,
        PolicyProvider::AntigravityAcp,
    ] {
        assert!(supports_fallback(&record, target, None));
        assert!(supports_fallback(&record, target, Some("plan")));
        assert!(!supports_fallback(&record, target, Some("auto")));
        assert!(!supports_fallback(&record, target, Some("workspace-write")));
    }
    record.configured.as_mut().unwrap().sandbox = Some("workspace-write".into());
    assert!(!supports_fallback(
        &record,
        PolicyProvider::WorkbuddyCode,
        None
    ));
}

#[test]
fn managed_acp_checks_the_dialect_and_the_ceiling_on_every_turn() {
    for (provider, edit, other) in [
        (
            PolicyProvider::AntigravityAcp,
            "accept-edits",
            "acceptEdits",
        ),
        (PolicyProvider::WorkbuddyCode, "acceptEdits", "accept-edits"),
    ] {
        let base = NormalizedPolicy {
            permission_mode: Some(edit.into()),
            ..Default::default()
        };
        for mode in [edit, "workspace-write", "read-only", "plan"] {
            assert!(check_override(provider, &base, mode).is_ok());
        }
        for mode in [other, "default", "auto", "fullAccess", "bypassPermissions"] {
            assert!(check_override(provider, &base, mode).is_err());
        }
    }
}

#[tokio::test]
async fn fallback_uses_the_run_receipt_without_replacing_the_session_owner() {
    use run_approvals::interactive::Binding;
    let f = Fixture::new().await;
    let primary = PolicyProvider::AntigravityAcp;
    let target = PolicyProvider::WorkbuddyCode;
    let plan = NormalizedPolicy {
        permission_mode: Some("plan".into()),
        ..Default::default()
    };
    let initial = runtime_policy::record_native_readback(
        f.state.store.as_ref(),
        ID,
        &f.state.account_id,
        primary,
        None,
        Some("original"),
        plan.clone(),
        true,
        true,
    )
    .await
    .unwrap()
    .unwrap();
    let fallback = runtime_policy::record_native_readback(
        f.state.store.as_ref(),
        ID,
        &f.state.account_id,
        target,
        Some(initial.revision),
        Some("retry"),
        plan,
        false,
        false,
    )
    .await
    .unwrap()
    .unwrap();
    let binding = Binding::new(
        &f.state.account_id,
        primary,
        target,
        fallback.revision,
        "plan",
    );
    assert!(binding.matches(&fallback, ID, "retry"));
    assert!(!binding.matches(&fallback, ID, "original"));
    assert!(!binding.matches(&fallback, "different", "retry"));
    let mut stale = fallback.clone();
    stale.provider = target;
    assert!(!binding.matches(&stale, ID, "retry"));
    let mut stale = fallback.clone();
    stale.last_receipt.as_mut().unwrap().provider = primary.as_str().into();
    assert!(!binding.matches(&stale, ID, "retry"));
    let codex = runtime_policy::record_native_readback(
        f.state.store.as_ref(),
        ID,
        &f.state.account_id,
        PolicyProvider::CodexAppServer,
        Some(fallback.revision),
        Some("next"),
        NormalizedPolicy {
            sandbox: Some("read-only".into()),
            approval_policy: Some("on-request".into()),
            permission_mode: Some("read-only".into()),
            ..Default::default()
        },
        true,
        false,
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(codex.provider, primary);
    assert!(bounded_record(&codex));
    assert!(supports_fallback(&codex, target, None));
    assert!(!binding.matches(&codex, ID, "retry"));
    let mut invalid = codex.clone();
    invalid.last_receipt.as_mut().unwrap().revision -= 1;
    assert!(!bounded_record(&invalid));
    let mut invalid = codex;
    invalid.effective.as_mut().unwrap().sandbox = Some("danger-full-access".into());
    assert!(!bounded_record(&invalid));
}

#[tokio::test]
async fn cross_provider_fallback_readback_and_failure_preserve_primary_provider() {
    let f = Fixture::new().await;
    let bounded = json!({"expected_revision":0,"permission_mode":"read-only"});
    assert_eq!(
        send(&f.state, request("PUT", POLICY, bounded)).await.0,
        StatusCode::OK
    );
    let (_, initial) = runtime_policy::load_record(f.state.store.as_ref(), ID)
        .await
        .unwrap();
    let initial = initial.unwrap();
    assert_eq!(initial.provider, PolicyProvider::CodexAppServer);

    // 1. Successful Claude fallback readback must not overwrite primary Codex provider.
    let after_ok = runtime_policy::record_native_readback(
        f.state.store.as_ref(),
        ID,
        accounts::DEFAULT_ACCOUNT_ID,
        PolicyProvider::ClaudeCli,
        Some(initial.revision),
        Some("run_fb_ok"),
        NormalizedPolicy {
            permission_mode: Some("plan".into()),
            ..Default::default()
        },
        true,
        false,
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(after_ok.provider, PolicyProvider::CodexAppServer);
    assert_eq!(
        after_ok.last_receipt.as_ref().unwrap().provider,
        PolicyProvider::ClaudeCli.as_str()
    );
    let primary_agent = f.state.directory.agent(AGENT).unwrap();
    assert!(ordinary(&f.state, ID, primary_agent, None, false)
        .await
        .is_ok());

    // 2. Failed Claude fallback readback must also preserve primary Codex provider and bounded policy.
    runtime_policy::record_policy_failure(
        f.state.store.as_ref(),
        ID,
        accounts::DEFAULT_ACCOUNT_ID,
        PolicyProvider::ClaudeCli,
        Some(after_ok.revision),
        Some("run_fb_fail"),
        runtime_policy::PolicySyncState::Rejected,
        "fallback failed",
        Some(NormalizedPolicy {
            permission_mode: Some("plan".into()),
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    let (_, after_fail) = runtime_policy::load_record(f.state.store.as_ref(), ID)
        .await
        .unwrap();
    let after_fail = after_fail.unwrap();
    assert_eq!(after_fail.provider, PolicyProvider::CodexAppServer);
    assert_eq!(
        after_fail.configured.as_ref().unwrap().sandbox.as_deref(),
        Some("read-only")
    );
    assert!(ordinary(&f.state, ID, primary_agent, None, false)
        .await
        .is_ok());
}

async fn prepared_voice(f: &Fixture, sandbox: &str) -> TaskRecord {
    let session = ensure_session(&f.state, ID).await.unwrap();
    let request = conversations::TurnRequest {
        content: "Check the session permission receipt",
        context: Some(json!({"kind":"voice","app":"live_voice","attrs":{
            "call_id":"live-test","input_modality":"voice_live_call"
        }})),
        options: run_options::RunOptions {
            permission_mode: Some(sandbox.into()),
            ..Default::default()
        },
        source: "live",
        key: Some("voice-input"),
        thread_id: None,
        max_attempts: 1,
        run_after: None,
        runtime_fallback: None,
    };
    conversations::prepare_turn(
        &f.state,
        &session,
        request,
        &cuemesh_persist::Admission::default(),
    )
    .await
    .unwrap()
    .task
}

async fn plan_for_task(
    f: &Fixture,
    task: &TaskRecord,
    resume: bool,
) -> Result<EffectivePolicyPlan, ServerError> {
    let entry = &f.state.directory.agent(AGENT).unwrap().entrypoints["acp"];
    let options = task
        .options_json
        .as_deref()
        .map(serde_json::from_str)
        .transpose()
        .unwrap();
    runtime_policy::resolve_codex_dispatch_policy(
        f.state.store.as_ref(),
        ID,
        &f.state.account_id,
        entry,
        options.as_ref(),
        resume,
        Some(task),
    )
    .await
}

#[tokio::test]
async fn live_matching_session_inherits_bounded_approval_but_not_a_wider_grant() {
    for sandbox in ["read-only", "workspace-write"] {
        let f = Fixture::new().await;
        let (status, saved) = send(
            &f.state,
            request(
                "PUT",
                POLICY,
                json!({
                    "expected_revision":0, "sandbox": sandbox, "approval_policy":"never"
                }),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{saved}");
        let mut task = prepared_voice(&f, sandbox).await;
        for resume in [false, true] {
            let plan = plan_for_task(&f, &task, resume).await.unwrap();
            assert_eq!(plan.expected_sandbox.as_deref(), Some(sandbox));
            assert_eq!(plan.expected_approval_policy.as_deref(), Some("never"));
            assert_eq!(plan.revision, saved["revision"].as_u64());
            runtime_policy::validate_plan_for_dispatch(
                f.state.store.as_ref(),
                &task,
                &f.state.account_id,
                &plan,
            )
            .await
            .unwrap();
        }
        task.source = "session".into();
        let other = plan_for_task(&f, &task, false).await.unwrap();
        assert_eq!(
            other.expected_approval_policy.as_deref(),
            Some("on-request")
        );
        task.source = "live".into();
        let voice = plan_for_task(&f, &task, false).await.unwrap();
        let (status, updated) = send(&f.state, request("PUT", POLICY, json!({
            "expected_revision":saved["revision"], "sandbox":sandbox, "approval_policy":"on-request"
        }))).await;
        assert_eq!(status, StatusCode::OK, "{updated}");
        assert!(runtime_policy::validate_plan_for_dispatch(
            f.state.store.as_ref(),
            &task,
            &f.state.account_id,
            &voice
        )
        .await
        .is_err());
        assert_eq!(
            plan_for_task(&f, &task, false)
                .await
                .unwrap()
                .expected_approval_policy
                .as_deref(),
            Some("on-request")
        );
        let (status, revoked) = send(
            &f.state,
            request(
                "POST",
                "/api/v1/sessions/ses_synthetic/policy/revoke",
                json!({"expected_revision":updated["revision"],"reason":"End test grant"}),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{revoked}");
        assert!(plan_for_task(&f, &task, false).await.is_err());
    }
}

#[tokio::test]
async fn live_approval_requires_matching_scope_origin_and_readback() {
    let f = Fixture::new().await;
    let (status, grant) = send(
        &f.state,
        request(
            "PUT",
            POLICY,
            json!({
                "expected_revision":0, "sandbox":"workspace-write", "approval_policy":"never"
            }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let task = prepared_voice(&f, "workspace-write").await;
    let mut no_context = task.clone();
    no_context.context = None;
    let mut no_call = task.clone();
    no_call.context.as_mut().unwrap()["attrs"]["call_id"] = Value::Null;
    let mut other_session = task.clone();
    other_session.session_id = Some("second".into());
    let mut ask = task.clone();
    ask.options_json = Some(json!({"permission_mode":"approval"}).to_string());
    let narrow = prepared_voice(&f, "read-only").await;
    for ordinary in [&no_context, &no_call, &other_session, &ask, &narrow] {
        let plan = plan_for_task(&f, ordinary, false).await.unwrap();
        assert_eq!(plan.expected_approval_policy.as_deref(), Some("on-request"));
    }
    let mut foreign = task.clone();
    foreign.agent_id = "other".into();
    assert!(matches!(
        plan_for_task(&f, &foreign, false).await,
        Err(ServerError::Forbidden)
    ));

    let mut revision = grant["revision"].as_u64();
    for (sandbox, expected) in [("workspace-write", "never"), ("read-only", "on-request")] {
        let record = runtime_policy::record_native_readback(
            f.state.store.as_ref(),
            ID,
            &f.state.account_id,
            PolicyProvider::CodexAppServer,
            revision,
            Some("run_permission_receipt"),
            NormalizedPolicy {
                sandbox: Some(sandbox.into()),
                approval_policy: Some("never".into()),
                ..Default::default()
            },
            true,
            false,
        )
        .await
        .unwrap()
        .unwrap();
        revision = Some(record.revision);
        let plan = plan_for_task(&f, &task, false).await.unwrap();
        assert_eq!(plan.expected_approval_policy.as_deref(), Some(expected));
        assert_eq!(plan.revision, revision);
    }
}

#[tokio::test]
async fn scoped_non_interactive_is_distinct_from_elevated_bypass_and_provider_gated() {
    let f = Fixture::new().await;

    // 1. Capabilities expose scoped non-interactive only for Codex app-server.
    let (status, codex_view) = send(&f.state, request("GET", POLICY, Value::Null)).await;
    assert_eq!(status, StatusCode::OK, "{codex_view}");
    assert_eq!(
        codex_view["capabilities"]["can_apply_scoped_non_interactive"],
        true
    );
    assert_eq!(
        codex_view["capabilities"]["supported_scoped_non_interactive_sandboxes"],
        json!(["read-only", "workspace-write"])
    );

    let (status, claude_view) = send(
        &f.state,
        request("GET", "/api/v1/sessions/unsupported/policy", Value::Null),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{claude_view}");
    assert_eq!(
        claude_view["capabilities"]["can_apply_scoped_non_interactive"],
        false
    );
    assert_eq!(
        claude_view["capabilities"]["supported_scoped_non_interactive_sandboxes"],
        json!([])
    );

    // 2. Explicit bounded sandbox + approval_policy=never is accepted without elevated proof.
    let (status, updated) = send(
        &f.state,
        request(
            "PUT",
            POLICY,
            json!({
                "expected_revision": 0,
                "sandbox": "workspace-write",
                "approval_policy": "never"
            }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{updated}");
    assert_eq!(updated["execution_class"], "scoped_non_interactive");
    assert_eq!(updated["configured"]["sandbox"], "workspace-write");
    assert_eq!(updated["configured"]["approval_policy"], "never");

    // 3. Narrowing override is permitted; widening or elevated override is rejected.
    assert!(ordinary(
        &f.state,
        ID,
        f.state.directory.agent(AGENT).unwrap(),
        Some(r#"{"permission_mode":"read-only"}"#),
        false,
    )
    .await
    .is_ok());
    assert!(ordinary(
        &f.state,
        ID,
        f.state.directory.agent(AGENT).unwrap(),
        Some(r#"{"permission_mode":"danger-full-access"}"#),
        false,
    )
    .await
    .is_err());

    // 4. Classification distinguishes scoped_non_interactive from elevated_bypass.
    let scoped_ro = NormalizedPolicy {
        sandbox: Some("read-only".into()),
        approval_policy: Some("never".into()),
        ..Default::default()
    };
    assert!(is_scoped_non_interactive(&scoped_ro));
    assert!(bounded(&scoped_ro));
    assert_eq!(
        runtime_policy::classify_policy(PolicyProvider::CodexAppServer, &scoped_ro),
        "scoped_non_interactive"
    );

    for elevated in [
        NormalizedPolicy {
            approval_policy: Some("never".into()),
            ..Default::default()
        },
        NormalizedPolicy {
            permission_mode: Some("read-only".into()),
            approval_policy: Some("never".into()),
            ..Default::default()
        },
        NormalizedPolicy {
            sandbox: Some("danger-full-access".into()),
            approval_policy: Some("never".into()),
            ..Default::default()
        },
        NormalizedPolicy {
            permission_mode: Some("auto".into()),
            sandbox: Some("workspace-write".into()),
            approval_policy: Some("never".into()),
            ..Default::default()
        },
    ] {
        assert!(!is_scoped_non_interactive(&elevated), "{elevated:?}");
        assert!(!bounded(&elevated), "{elevated:?}");
        assert_eq!(
            runtime_policy::classify_policy(PolicyProvider::CodexAppServer, &elevated),
            "elevated_bypass",
            "{elevated:?}"
        );
    }

    // 5. Claude provider refuses Codex-only sandbox/approval_policy knobs.
    let (status, rejected) = send(
        &f.state,
        request(
            "PUT",
            "/api/v1/sessions/unsupported/policy",
            json!({
                "expected_revision": 0,
                "sandbox": "workspace-write",
                "approval_policy": "never"
            }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{rejected}");
}
