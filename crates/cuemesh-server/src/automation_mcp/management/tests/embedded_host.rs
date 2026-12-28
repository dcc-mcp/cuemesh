//! Native-only private router plus the ordinary public router on one store.
//! Tests claim real queued tasks but never start listeners or runtimes.
use super::*;

const ME: &str = "/api/v1/accounts/me";
const RUN: &str = "/api/v1/personal/buddy/runs";
const SESSION: &str = "/api/v1/sessions/personal_buddy/runs";

async fn host() -> (Fixture, DesktopManagement) {
    let mut f = Fixture::new().await;
    f.state.token = None;
    let (state, handle) = f
        .state
        .with_owner_pid(Some(std::process::id()))
        .with_desktop_management(&["buddy"])
        .unwrap();
    f.state = state;
    f.app = router(f.state.clone());
    (f, handle)
}

fn get(path: &str) -> Request<Body> {
    Request::get(path).body(Body::empty()).unwrap()
}

fn post(path: &str, body: Value) -> Request<Body> {
    Request::post(path)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body.to_string()))
        .unwrap()
}

async fn send(handle: &DesktopManagement, request: Request<Body>, expected: StatusCode) -> Value {
    let response = handle.request(request).await.unwrap();
    assert_eq!(response.status(), expected);
    assert!(!response.headers().contains_key(header::SET_COOKIE));
    assert!(!response.headers().contains_key(header::AUTHORIZATION));
    let bytes = to_bytes(response.into_body(), 512 * 1024).await.unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

async fn forbidden(handle: &DesktopManagement, request: Request<Body>) {
    assert!(matches!(
        handle.request(request).await,
        Err(ServerError::Forbidden)
    ));
}

#[tokio::test]
async fn local_boot_requires_the_host_and_exact_native_leads() {
    let f = Fixture::new().await;
    let mut local = f.state.clone().with_owner_pid(Some(std::process::id()));
    assert!(local.clone().with_desktop_management(&["buddy"]).is_err());
    local.token = None;
    for state in [
        local.clone().with_owner_pid(None),
        local.clone().with_owner_pid(Some(0)),
        local.relay_ingress(),
    ] {
        assert!(state.with_desktop_management(&["buddy"]).is_err());
    }
    let mut lan = local.clone();
    lan.bind = "0.0.0.0:7474".into();
    assert!(lan.with_desktop_management(&[]).is_err());
    let mut remote = local.clone();
    remote.mode = "remote".into();
    assert!(remote.with_desktop_management(&[]).is_err());
    let mut paired = local.clone();
    paired.device = Some("mobile".into());
    assert!(paired.with_desktop_management(&[]).is_err());
    local
        .accounts
        .create_account("guest", None, Default::default(), false)
        .unwrap();
    let guest = local.for_account_id("guest").await.unwrap();
    assert!(guest.with_desktop_management(&[]).is_err());
    for id in ["worker", "unknown", "bud.dy", "../buddy"] {
        assert!(local.clone().with_desktop_management(&[id]).is_err());
    }
    let (state, handle) = local.with_desktop_management(&[]).unwrap();
    assert!(state.with_desktop_management(&[]).is_err());
    forbidden(&handle, get(PROJECTS)).await;
    forbidden(&handle, post(RUN, json!({"content":"not registered"}))).await;
    send(&handle, get(ME), StatusCode::OK).await;
}

#[tokio::test]
async fn owner_is_private_while_loopback_still_works_without_a_credential() {
    let (f, handle) = host().await;
    assert!(f.state.token.is_none() && f.state.allows_anonymous_owner());
    let public = request(&f.app, ME, None, Value::Null, StatusCode::OK).await;
    assert_eq!(public["auth_method"], "loopback");
    let private = send(&handle, get(ME), StatusCode::OK).await;
    assert_eq!(private["auth_method"], "static_token");
    assert_eq!(private["account_id"], public["account_id"]);
    for body in [Value::Null, json!({"name":"Rejected"})] {
        request(&f.app, PROJECTS, None, body, StatusCode::FORBIDDEN).await;
    }
    let forged = f
        .app
        .clone()
        .oneshot(
            Request::post(PROJECTS)
                .header("user-agent", "DCC Buddy")
                .header("x-desktop-owner", "true")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"name":"Forged"}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(forged.status(), StatusCode::FORBIDDEN);
    let project = send(
        &handle,
        post(PROJECTS, json!({"name":"Lighting"})),
        StatusCode::CREATED,
    )
    .await;
    let page = send(
        &handle,
        get(&format!("{PROJECTS}?limit=1&offset=0")),
        StatusCode::OK,
    )
    .await;
    assert_eq!(page["projects"], json!([project["project"]]));
    assert_eq!(
        request(&f.app, ME, None, Value::Null, StatusCode::OK).await,
        public
    );
    let capabilities = request(
        &f.app,
        "/api/v1/contexts/search?q=lighting",
        None,
        Value::Null,
        StatusCode::FORBIDDEN,
    )
    .await;
    assert!(capabilities.get("results").is_none());
}

#[tokio::test]
async fn private_admission_survives_public_worker_handoff_and_revokes_live_tools() {
    for path in [RUN, SESSION] {
        let (f, handle) = host().await;
        personal::ensure_personal_session(&f.state, "buddy")
            .await
            .unwrap();
        let mut submit = post(
            path,
            json!({"content":"Create a Bot","options":{"permission_mode":"workspace-write"}}),
        );
        submit
            .headers_mut()
            .insert("idempotency-key", "one-direct-turn".parse().unwrap());
        send(&handle, submit, StatusCode::ACCEPTED).await;
        let scope = f.claim().await;
        assert!(scope.state.token.is_none());
        let runtimes = call(&scope, "list_bot_runtimes", json!({}), false).await;
        assert!(runtimes["runtimes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r["template_id"] == "worker"));
        let saved = call(
            &scope,
            "create_bot",
            json!({"name":"Layout","template_id":"worker"}),
            false,
        )
        .await;
        assert_eq!(saved["template_id"], "worker");
        let project = call(&scope, "create_project", json!({"name":"Shot"}), false).await;
        let page = send(&handle, get(PROJECTS), StatusCode::OK).await;
        assert_eq!(page["projects"][0]["id"], project["project"]["id"]);
        handle.revoke();
        handle.revoke();
        forbidden(&handle, get(ME)).await;
        call(&scope, "list_bot_runtimes", json!({}), true).await;
        call(
            &scope,
            "create_bot",
            json!({"name":"Denied","template_id":"worker"}),
            true,
        )
        .await;
        assert_eq!(f.state.store.settings("custom-agents").await.unwrap().0, 1);
        assert_eq!(f.state.store.list_tasks().await.unwrap().len(), 1);
    }
}

#[tokio::test]
async fn public_desktop_labels_never_mint_a_management_grant() {
    let (f, _handle) = host().await;
    request(
        &f.app,
        RUN,
        None,
        json!({"content":"Ordinary loopback turn","source":"desktop","lane":"serial",
        "context":{"kind":"other","app":"desktop","attrs":{"role":"lead","owner":true}}}),
        StatusCode::ACCEPTED,
    )
    .await;
    let scope = f.claim().await;
    call(&scope, "list_bot_runtimes", json!({}), true).await;
    call(
        &scope,
        "create_bot",
        json!({"name":"Denied","template_id":"worker"}),
        true,
    )
    .await;
    assert_eq!(f.state.store.settings("custom-agents").await.unwrap().0, 0);
}

#[tokio::test]
async fn private_dispatch_rejects_confused_deputies_credentials_and_unrelated_routes() {
    let (f, handle) = host().await;
    for path in [
        "https://external.invalid/api/v1/accounts/me",
        "http://127.0.0.1:7474/api/v1/accounts/me",
        "/api/v1/accounts/me?token=ignored",
        "/api/v1/accounts",
        "/api/v1/agents",
        "/api/v1/library/outputs",
        "/api/v1/contexts/search?q=test",
        "/api/v1/web-auth",
        "/api/v1/personal/worker/projects",
        "/api/v1/personal/buddy/projects?access_token=ignored",
        "/api/v1/library/items?%74oken=ignored",
        "/api/v1/library/items?limit=1&limit=2",
        "/api/v1/library/items/a_fake%2F..",
        "/api/v1/library/items/../accounts",
        "/api/v1/personal/buddy%2Fother/projects",
        "/api/v1/personal/buddy/projects/",
    ] {
        forbidden(&handle, get(path)).await;
    }
    for header in [
        "authorization",
        "x-cuemesh-token",
        "x-api-key",
        "cookie",
        "origin",
        "user-agent",
        "x-forwarded-for",
        "host",
    ] {
        let mut req = get(ME);
        req.headers_mut()
            .insert(header, "untrusted".parse().unwrap());
        forbidden(&handle, req).await;
    }
    for path in [
        "/api/v1/agents",
        "/api/v1/accounts/me",
        "/api/v1/sessions/other/runs",
        "/api/v1/personal/worker/runs",
        "/api/v1/sessions/personal_buddy/policy",
        "/api/v1/library/items/a_fake",
        "/api/v1/tasks",
        "/api/v1/personal/buddy/runs?token=ignored",
    ] {
        forbidden(&handle, post(path, json!({"content":"Denied"}))).await;
    }
    for extra in [
        json!({"agent_id":"worker"}),
        json!({"source":"wechat"}),
        json!({"lane":"worker"}),
        json!({"parent_run_id":"other"}),
        json!({"full_access":{}}),
        json!({"run_after":"later"}),
        json!({"runtime_fallback":["worker"]}),
        json!({"options":{"execution":{}}}),
        json!({"options":{"permission_mode":"danger-full-access"}}),
        json!({"context":{"kind":"other","app":"desktop","attrs":{"owner":true}}}),
    ] {
        let mut body = extra;
        body["content"] = json!("Rejected");
        forbidden(&handle, post(RUN, body)).await;
    }
    assert!(f.state.store.list_tasks().await.unwrap().is_empty());
    assert!(f.state.store.list_sessions().await.unwrap().is_empty());
}

#[tokio::test]
async fn revoke_cancels_a_waiting_project_write_and_drop_fences_pending_runs() {
    let (early, handle) = host().await;
    serve_until_ready(std::future::pending(), early.state, async {}, |_, _| Ok(()))
        .await
        .unwrap();
    forbidden(&handle, get(ME)).await;

    let (f, handle) = host().await;
    let held = projects_lock().lock().await;
    let pending = handle.request(post(PROJECTS, json!({"name":"Never"})));
    tokio::pin!(pending);
    assert!(futures_util::poll!(&mut pending).is_pending());
    handle.revoke();
    drop(held);
    assert!(matches!(pending.await, Err(ServerError::Forbidden)));
    assert!(!workspace_root(&f.state, "buddy").exists());

    let (second, live) = host().await;
    send(
        &live,
        post(RUN, json!({"content":"Before shutdown"})),
        StatusCode::ACCEPTED,
    )
    .await;
    drop(live);
    let task = second
        .state
        .store
        .claim_next_task(&now(), &timestamp_after_seconds(120), "fixture")
        .await
        .unwrap()
        .unwrap();
    assert!(deployment::for_attempt(&second.state, &task).await.is_err());
}
