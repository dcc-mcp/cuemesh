use super::*;
use axum::body::{to_bytes, Body};
use cuemesh_manifest::ManifestSet;
use cuemesh_persist::SqliteStore;
use tower::ServiceExt;
mod evolution;
mod semantic;

const TOKEN: &str = "owner-fixture";
const SEARCH: &str = "/api/v1/contexts/search?q=lighting";
const RECORD: &str = "/api/v1/contexts/maya/s1/records/m1?seq=0";

pub(crate) async fn state() -> AppState {
    let store = Arc::new(SqliteStore::open_memory().unwrap());
    store.migrate().await.unwrap();
    let directory = Directory::new(ManifestSet {
        team: Default::default(),
        files: vec![],
    });
    AppState::new(directory, store, "local", "127.0.0.1:0", Some(TOKEN.into())).unwrap()
}

pub(crate) async fn session(state: &AppState, id: &str, agent: &str) {
    state
        .store
        .upsert_session(&SessionRecord {
            id: id.into(),
            agent_id: agent.into(),
            status: "open".into(),
            created_at: now(),
            updated_at: now(),
            closed_at: None,
        })
        .await
        .unwrap();
}

pub(crate) async fn message(state: &AppState, session: &str, id: &str, role: &str, text: &str) {
    state
        .store
        .append_message(&MessageRecord {
            id: id.into(),
            session_id: session.into(),
            role: role.into(),
            content: text.into(),
            seq: 0,
            created_at: now(),
            context: Some(
                json!({"attrs":{"password":"never_expose_context", "clientId":"forged"}}),
            ),
        })
        .await
        .unwrap();
}

pub(crate) fn task(id: &str, session: &str, agent: &str) -> TaskRecord {
    serde_json::from_value(json!({
        "id":id,"session_id":session,"thread_id":session,"agent_id":agent,"source":"web",
        "kind":"prompt","prompt":"lighting handoff token=not_public","status":"completed",
        "options_json":"private_options","last_error":"private_error","attempts":1,"max_attempts":2,
        "execution_dir":"private_directory","run_after":now(),"created_at":now(),"updated_at":now()
    }))
    .unwrap()
}

async fn get(app: &Router, path: &str, token: Option<&str>, status: StatusCode) -> Value {
    let mut req = Request::get(path);
    if let Some(token) = token {
        req = req.header(header::AUTHORIZATION, format!("Bearer {token}"));
    }
    let resp = app
        .clone()
        .oneshot(req.body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), status, "{path}");
    if status.is_success() {
        assert_eq!(resp.headers()[header::CACHE_CONTROL], "private, no-store");
    }
    let bytes = to_bytes(resp.into_body(), 512 * 1024).await.unwrap();
    serde_json::from_slice(&bytes).unwrap_or(Value::Null)
}

async fn ok(app: &Router, path: &str) -> Value {
    get(app, path, Some(TOKEN), StatusCode::OK).await
}

pub(crate) async fn standalone_history(
    state: &AppState,
    sid: &str,
    agent: &str,
    suffix: &str,
    label: &str,
) {
    let mut t = task(&format!("job{suffix}"), sid, agent);
    t.prompt = format!("{label}task token=private_prompt");
    state.store.upsert_task(&t).await.unwrap();
    state
        .store
        .upsert_run(&RunRecord {
            id: format!("tool{suffix}"),
            session_id: Some(sid.into()),
            agent_id: agent.into(),
            kind: "mcp-tool".into(),
            status: "succeeded".into(),
            tool: Some(format!("{label}tool")),
            server_id: Some("private_server".into()),
            skill_id: None,
            created_at: now(),
            updated_at: now(),
            finished_at: Some(now()),
        })
        .await
        .unwrap();
    state
        .store
        .append_event(&event(
            sid,
            "prompt.tool.completed",
            json!({
                "run_id": t.id, "tool_name": format!("{label}receipt"), "status":"done",
                "args":"private_args", "title":"private_title", "result":"private_result"
            }),
        ))
        .await
        .unwrap();
}

#[tokio::test]
async fn client_and_visibility_are_applied_before_ranking_all_sources() {
    let state = state().await;
    session(&state, "target", "maya").await;
    message(
        &state,
        "target",
        "targetmsg",
        "user",
        "a long historical target scopingmessage",
    )
    .await;
    standalone_history(&state, "target", "maya", "target", "scoping").await;

    // More newer hits than the old Store's 200 row ceiling. Even a page
    // of one must find the older visible hit without needing its contextId.
    for i in 0..210 {
        let id = format!("different{i}");
        session(&state, &id, "other").await;
        message(&state, &id, &id, "user", "scopingmessage").await;
        standalone_history(&state, &id, "other", &id, "scoping").await;
    }
    session(&state, "hidden", "maya").await;
    message(&state, "hidden", "h", "user", "scopingmessage").await;
    standalone_history(&state, "hidden", "maya", "hidden", "scoping").await;
    state
        .store
        .merge_settings(
            SESSION_THREADS_SETTINGS_KEY,
            0,
            json!({"hidden":{"archived":true}}),
        )
        .await
        .unwrap();
    let app = router(state);
    for (term, source, kind, record) in [
        ("message", "messages", "message", "targetmsg"),
        ("task", "tasks", "run", "jobtarget"),
        ("receipt", "events", "receipt", "jobtarget"),
        ("tool", "runs", "receipt", "tooltarget"),
    ] {
        let uri = format!("/api/v1/contexts/search?q=scoping{term}&clientId=maya&limit=1");
        let found = ok(&app, &uri).await;
        assert_eq!(found["count"], 1, "{term}: {found}");
        let hit = &found["items"][0];
        assert_eq!(hit["source"], source);
        assert_eq!(
            hit["reference"],
            json!({
                "clientId":"maya","contextId":"target","recordId":record,"kind":kind
            })
        );
        assert!(!hit.to_string().contains("private_"));
        assert!(hit.get("content").is_none());
        let path = format!("/api/v1/contexts/maya/target/records/{record}?kind={kind}");
        let detail = ok(&app, &path).await;
        assert_eq!(detail["reference"], hit["reference"]);
        assert!(!detail.to_string().contains("private_"));
    }
}

#[tokio::test]
async fn real_account_tokens_scope_colliding_history_and_fail_after_revocation() {
    let dir = tempfile::tempdir().unwrap();
    let mut root = state().await;
    root.accounts = Arc::new(accounts::AccountRegistry::new(
        Some(dir.path().to_owned()),
        Uuid::new_v4(),
    ));
    let (_, token) = root
        .accounts
        .create_account("studio", None, Default::default(), false)
        .unwrap();
    let isolated = root.for_account_id("studio").await.unwrap();
    for (scope, label) in [(&root, "owner"), (&isolated, "studio")] {
        session(scope, "s1", "maya").await;
        message(scope, "s1", "m1", "user", &format!("{label}message")).await;
        standalone_history(scope, "s1", "maya", "1", label).await;
    }
    let app = router(root.clone());
    for (auth, other, label) in [
        (TOKEN, token.as_str(), "owner"),
        (token.as_str(), TOKEN, "studio"),
    ] {
        for (term, path) in [
            ("message", "m1"),
            ("task", "job1?kind=run"),
            ("receipt", "job1?kind=receipt"),
            ("tool", "tool1?kind=receipt"),
        ] {
            let uri = format!("/api/v1/contexts/search?q={label}{term}&clientId=maya&contextId=s1");
            let result = get(&app, &uri, Some(auth), StatusCode::OK).await;
            assert_eq!(result["count"], 1, "{uri}");
            assert_eq!(
                get(&app, &uri, Some(other), StatusCode::OK).await["count"],
                0
            );
            let detail = get(
                &app,
                &format!("/api/v1/contexts/maya/s1/records/{path}"),
                Some(auth),
                StatusCode::OK,
            )
            .await;
            assert!(detail.to_string().contains(&format!("{label}{term}")));
        }
    }
    root.accounts.revoke_account("studio", false).await.unwrap();
    get(&app, SEARCH, Some(&token), StatusCode::UNAUTHORIZED).await;
    get(&app, RECORD, Some(&token), StatusCode::UNAUTHORIZED).await;
}

#[tokio::test]
async fn terminal_receipts_survive_long_delta_streams_and_exclude_untrusted_fields() {
    let state = state().await;
    session(&state, "s1", "maya").await;
    for _ in 0..140 {
        state
            .store
            .append_event(&event(
                "s1",
                "prompt.delta",
                json!({
                    "run_id":"job1","delta":"internalsensitive"
                }),
            ))
            .await
            .unwrap();
    }
    standalone_history(&state, "s1", "maya", "1", "late").await;
    state
        .store
        .append_event(&event(
            "s1",
            "prompt.tool.failed",
            json!({
                "run_id":"job1", "tool_name":"latereceipt","status":"failed"
            }),
        ))
        .await
        .unwrap();
    state
        .store
        .append_event(&event(
            "s1",
            "prompt.tool.completed",
            json!({
                "run_id":"nonexistent", "tool_name":"orphanreceipt","status":"done"
            }),
        ))
        .await
        .unwrap();
    state
        .store
        .append_event(&event(
            "s1",
            "prompt.tool.completed",
            json!({
                "run_id":"job1","tool_name":{"args":"nestedsecret"},"status":["nestedsecret"]
            }),
        ))
        .await
        .unwrap();
    let app = router(state.clone());
    let search = "/api/v1/contexts/search?q=latereceipt";
    assert_eq!(ok(&app, search).await["count"], 1);
    let read = "/api/v1/contexts/maya/s1/records/job1?kind=receipt";
    let detail = ok(&app, read).await;
    assert_eq!(detail["receipts"][0]["eventSeq"], 140);
    assert_eq!(detail["receipts"][1]["status"], "failed");
    assert_eq!(detail["receipts"].as_array().unwrap().len(), 2);
    for term in [
        "private_args",
        "private_result",
        "private_title",
        "private_server",
        "internalsensitive",
        "orphanreceipt",
        "nestedsecret",
    ] {
        let uri = format!("/api/v1/contexts/search?q={term}");
        assert_eq!(ok(&app, &uri).await["count"], 0, "{term}");
    }
    state
        .store
        .merge_settings(
            SESSION_THREADS_SETTINGS_KEY,
            0,
            json!({"s1":{"deleted":true}}),
        )
        .await
        .unwrap();
    assert_eq!(ok(&app, search).await["count"], 0);
    get(&app, read, Some(TOKEN), StatusCode::NOT_FOUND).await;
}

#[tokio::test]
async fn existing_history_is_searchable_and_exact_reads_are_bounded() {
    let state = state().await;
    session(&state, "s1", "maya").await;
    session(&state, "s2", "blender").await;
    message(&state, "s1", "m0", "user", "earlier text").await;
    let text = format!("lighting token=not_public 渲染主镜头 {}", "木".repeat(5000));
    message(&state, "s1", "m1", "assistant", &text).await;
    message(&state, "s2", "m2", "user", "lighting elsewhere").await;
    let app = router(state);
    let result = ok(&app, &format!("{SEARCH}&clientId=maya&limit=1")).await;
    assert_eq!(result["count"], 1);
    let item = &result["items"][0];
    assert_eq!(
        item["reference"],
        json!({
            "clientId":"maya","contextId":"s1","recordId":"m1","kind":"message"
        })
    );
    assert_eq!(item["seq"], 1);
    assert_eq!(item["source"], "messages");
    assert!(item["summary"].as_str().unwrap().chars().count() <= SUMMARY_CHARS);
    assert!(item.get("content").is_none());
    assert!(!result.to_string().contains("not_public"));
    assert!(!result.to_string().contains("never_expose_context"));
    let detail = ok(
        &app,
        "/api/v1/contexts/maya/s1/records/m1?seq=1&kind=message",
    )
    .await;
    assert_eq!(detail["reference"], item["reference"]);
    assert_eq!(
        detail,
        ok(&app, "/api/v1/contexts/maya/s1/records/m1").await
    );
    assert_eq!(
        detail,
        ok(&app, "/api/v1/contexts/maya/s1/records/m1?kind=message").await
    );
    assert_eq!(detail["seq"], 1);
    assert_eq!(detail["truncated"], true);
    assert_eq!(
        detail["content"].as_str().unwrap().chars().count(),
        CONTENT_CHARS
    );
    assert!(!detail.to_string().contains("not_public"));
    assert!(!detail.to_string().contains("never_expose_context"));
    let cjk = ok(
        &app,
        "/api/v1/contexts/search?q=%E6%B8%B2%E6%9F%93&contextId=s1",
    )
    .await;
    assert_eq!(cjk["items"][0]["reference"], item["reference"]);
    assert_eq!(ok(&app, SEARCH).await["count"], 2);
    for uri in [
        RECORD,
        "/api/v1/contexts/maya/s1/records/m1?seq=2",
        "/api/v1/contexts/blender/s1/records/m1?seq=1",
        "/api/v1/contexts/blender/s2/records/m1?seq=0",
        "/api/v1/contexts/search?q=lighting&contextId=s1&clientId=blender",
    ] {
        get(&app, uri, Some(TOKEN), StatusCode::NOT_FOUND).await;
    }
}

#[tokio::test]
async fn imported_credentials_are_not_exposed_by_fts_or_detail() {
    let state = state().await;
    session(&state, "s1", "maya").await;
    for (id, text) in [
        ("m1", "lighting Authorization: Bearer sensitiveValue"),
        ("m2", r#"lighting {"token":"sensitiveValue"}"#),
        ("m3", "lighting cm_acct_user_sensitiveValue"),
        ("m4", "lighting password=sensitiveValue"),
    ] {
        message(&state, "s1", id, "user", text).await;
    }
    let app = router(state);
    for q in ["lighting", "password", "token", "sensitiveValue"] {
        let hits = ok(&app, &format!("/api/v1/contexts/search?q={q}")).await;
        assert!(!hits.to_string().contains("sensitiveValue"));
    }
    for seq in 0..4 {
        let path = format!("/api/v1/contexts/maya/s1/records/m{}?seq={seq}", seq + 1);
        assert!(!ok(&app, &path).await.to_string().contains("sensitiveValue"));
    }
}

#[tokio::test]
async fn rejects_missing_authority_and_non_search_parameters() {
    let mut state = state().await;
    let app = router(state.clone());
    for uri in [SEARCH, RECORD] {
        get(&app, uri, None, StatusCode::UNAUTHORIZED).await;
        get(&app, uri, Some("wrong"), StatusCode::UNAUTHORIZED).await;
    }
    session(&state, "s1", "maya").await;
    for uri in [
        "/api/v1/contexts/search?q=%20",
        "/api/v1/contexts/search?q=lighting&sql=select",
        "/api/v1/contexts/search?q=lighting&includeArchived=true",
        "/api/v1/contexts/search?q=lighting&agent_id=other",
        "/api/v1/contexts/search?q=lighting&clientId=",
        "/api/v1/contexts/maya/s1/records/m1?seq=-1",
        "/api/v1/contexts/maya/s1/records/m1?seq=0&kind=run",
        "/api/v1/contexts/maya/s1/records/m1?kind=unsupported",
    ] {
        get(&app, uri, Some(TOKEN), StatusCode::BAD_REQUEST).await;
    }
    let bare = Router::new()
        .route(
            "/api/v1/contexts/search",
            axum::routing::get(search_handler),
        )
        .with_state(state.clone());
    get(&bare, SEARCH, Some(TOKEN), StatusCode::UNAUTHORIZED).await;
    state.token = None;
    get(&router(state), SEARCH, None, StatusCode::FORBIDDEN).await;
}

#[tokio::test]
async fn archived_deleted_hidden_and_non_dialogue_entries_never_resolve() {
    let state = state().await;
    session(&state, "s1", "maya").await;
    message(&state, "s1", "m1", "user", "lighting").await;
    message(&state, "s1", "system", "system", "lighting internal").await;
    message(
        &state,
        "s1",
        "compact_cp_1",
        "assistant",
        "lighting compressed",
    )
    .await;
    let app = router(state.clone());
    assert_eq!(ok(&app, SEARCH).await["count"], 1);
    for (id, seq) in [("system", 1), ("compact_cp_1", 2)] {
        let uri = format!("/api/v1/contexts/maya/s1/records/{id}?seq={seq}");
        get(&app, &uri, Some(TOKEN), StatusCode::NOT_FOUND).await;
    }
    for flag in ["archived", "deleted", "private", "hidden"] {
        let (rev, _) = load_session_threads_meta(&state).await.unwrap();
        let flags = json!({"archived":flag=="archived","deleted":flag=="deleted",
            "private":flag=="private","hidden":flag=="hidden"});
        state
            .store
            .merge_settings(SESSION_THREADS_SETTINGS_KEY, rev, json!({"s1":flags}))
            .await
            .unwrap();
        assert_eq!(ok(&app, SEARCH).await["count"], 0);
        get(&app, RECORD, Some(TOKEN), StatusCode::NOT_FOUND).await;
    }
}

#[tokio::test]
async fn scoped_account_with_colliding_ids_cannot_read_the_root_store() {
    let root = state().await;
    session(&root, "s1", "maya").await;
    message(&root, "s1", "m1", "user", "lighting private_root").await;
    let mut account = root.clone();
    let store = Arc::new(SqliteStore::open_memory().unwrap());
    store.migrate().await.unwrap();
    account.scope = accounts::AccountScope::new_root(store, Uuid::new_v4(), "team");
    session(&account, "s1", "maya").await;
    message(&account, "s1", "m1", "user", "lighting team_only").await;
    let mut p = Principal {
        tenant_id: "team".into(),
        roles: vec!["account-user".into()],
        subject_id: "account:team".into(),
        auth_method: AuthMethod::StaticToken,
        scopes: vec!["account:read".into()],
        ..Principal::local_owner()
    };
    let scoped = |p: Principal| {
        Router::new()
            .route(
                "/api/v1/contexts/search",
                axum::routing::get(search_handler),
            )
            .route(
                "/api/v1/contexts/{client_id}/{context_id}/records/{record_id}",
                axum::routing::get(read_handler),
            )
            .layer(Extension(accounts::ScopedAppState(account.clone())))
            .layer(Extension(p))
            .with_state(root.clone())
    };
    for uri in [SEARCH, RECORD] {
        let result = get(&scoped(p.clone()), uri, None, StatusCode::OK)
            .await
            .to_string();
        assert!(result.contains("team_only"));
        assert!(!result.contains("private_root"));
    }
    p.tenant_id = "another".into();
    get(&scoped(p.clone()), RECORD, None, StatusCode::FORBIDDEN).await;
    p.tenant_id = "team".into();
    p.scopes.clear();
    get(&scoped(p), SEARCH, None, StatusCode::FORBIDDEN).await;
}

#[tokio::test]
async fn exact_task_id_without_messages_resolves_only_in_its_visible_session() {
    let state = state().await;
    session(&state, "s1", "maya").await;
    state
        .store
        .upsert_task(&task("run_history", "s1", "maya"))
        .await
        .unwrap();
    let app = router(state.clone());
    let url = "/api/v1/contexts/search?q=run_history";
    let hit = ok(&app, url).await;
    assert_eq!(
        hit["items"][0]["reference"],
        json!({
            "clientId":"maya","contextId":"s1","recordId":"run_history","kind":"run"
        })
    );
    assert!(!hit.to_string().contains("handoff"));
    assert_eq!(ok(&app, &format!("{url}&clientId=other")).await["count"], 0);
    state
        .store
        .merge_settings(
            SESSION_THREADS_SETTINGS_KEY,
            0,
            json!({"s1":{"archived":true}}),
        )
        .await
        .unwrap();
    assert_eq!(ok(&app, url).await["count"], 0);
    get(
        &app,
        "/api/v1/contexts/maya/s1/records/run_history",
        Some(TOKEN),
        StatusCode::NOT_FOUND,
    )
    .await;
}

#[tokio::test]
async fn plan_detail_requires_studio_provenance_and_excludes_instance_payloads() {
    let state = state().await;
    session(&state, "s1", "maya").await;
    state
        .store
        .upsert_task(&task("propose", "s1", "maya"))
        .await
        .unwrap();
    let body = json!({"summary":"lighting cube","steps":[
        {"action":"create","name":"Test","shape":"cube","location":[0,0,1],"size":1}
    ]});
    let text = format!("Proposed\n\x60\x60\x60dcc-plan\n{body}\n\x60\x60\x60");
    for id in ["msg_propose_assistant", "unverified"] {
        state.store.append_message(&MessageRecord {
            id:id.into(), session_id:"s1".into(), role:"assistant".into(), seq:0,
            created_at:now(), content:text.clone(),
            context:Some(json!({"kind":"dcc","app":"maya","attrs":{"gateway_session":"private_instance"}}))
        }).await.unwrap();
    }
    state
        .store
        .merge_settings(
            "dcc-plan:msg_propose_assistant",
            0,
            json!({
                "status":"completed","completed_steps":1,"instance_id":"private_instance",
                "receipts":[{"message":"private_result"}]
            }),
        )
        .await
        .unwrap();
    let app = router(state);
    let path = "/api/v1/contexts/maya/s1/records/msg_propose_assistant?seq=0";
    let detail = ok(&app, &format!("{path}&kind=plan")).await;
    assert_eq!(
        detail,
        ok(
            &app,
            "/api/v1/contexts/maya/s1/records/msg_propose_assistant?kind=plan"
        )
        .await
    );
    get(
        &app,
        "/api/v1/contexts/maya/s1/records/msg_propose_assistant?kind=plan&seq=1",
        Some(TOKEN),
        StatusCode::NOT_FOUND,
    )
    .await;
    assert_eq!(detail["reference"]["kind"], "plan");
    assert_eq!(
        detail["plan"],
        json!({"status":"completed","completedSteps":1})
    );
    let original = ok(&app, path).await;
    assert_eq!(detail["plan"], original["plan"]);
    assert_eq!(detail["reference"], original["planReference"]);
    assert!(!detail.to_string().contains("private_"));
    get(
        &app,
        "/api/v1/contexts/maya/s1/records/unverified?seq=1&kind=plan",
        Some(TOKEN),
        StatusCode::NOT_FOUND,
    )
    .await;
}

#[tokio::test]
async fn search_caps_large_requests_and_returns_only_visible_candidates() {
    let state = state().await;
    session(&state, "s1", "maya").await;
    for id in 0..60 {
        message(&state, "s1", &format!("m{id}"), "user", "lighting").await;
    }
    let app = router(state);
    let result = ok(&app, &format!("{SEARCH}&limit=10000")).await;
    assert_eq!(result["count"], MAX_HITS);
    assert_eq!(result["items"].as_array().unwrap().len(), MAX_HITS);
    let long = "a".repeat(257);
    get(
        &app,
        &format!("/api/v1/contexts/search?q={long}"),
        Some(TOKEN),
        StatusCode::BAD_REQUEST,
    )
    .await;
}

#[tokio::test]
async fn linked_runs_and_receipts_use_verified_ownership_and_project_safe_fields_only() {
    let state = state().await;
    session(&state, "s1", "maya").await;
    session(&state, "s2", "other").await;
    for t in [
        task("child", "s1", "maya"),
        task("parent", "s2", "other"),
        task("wrong", "s1", "other"),
    ] {
        state.store.upsert_task(&t).await.unwrap();
    }
    state
        .store
        .link_run("child", "parent", cuemesh_persist::REQUEST_CANCEL, &now())
        .await
        .unwrap();
    for id in ["child", "unrelated"] {
        state
            .store
            .append_event(&event(
                "s1",
                "prompt.tool.completed",
                json!({
                    "run_id":id,"tool_name":"render","status":"done","title":"private_title",
                    "args":"private_args","result":"private_result"
                }),
            ))
            .await
            .unwrap();
    }
    message(
        &state,
        "s1",
        "msg_child_assistant",
        "assistant",
        "lighting plan",
    )
    .await;
    message(&state, "s1", "msg_wrong_user", "user", "lighting test").await;
    state
        .store
        .upsert_run(&RunRecord {
            id: "tool".into(),
            agent_id: "maya".into(),
            session_id: Some("s1".into()),
            kind: "mcp-tool".into(),
            status: "succeeded".into(),
            skill_id: None,
            server_id: Some("private_server".into()),
            tool: Some("inspect".into()),
            created_at: now(),
            updated_at: now(),
            finished_at: Some(now()),
        })
        .await
        .unwrap();
    let app = router(state.clone());
    let results = ok(&app, SEARCH).await;
    let items = results["items"].as_array().unwrap();
    let hit = items
        .iter()
        .find(|i| i["reference"]["recordId"] == "msg_child_assistant")
        .unwrap();
    assert_eq!(
        items
            .iter()
            .filter(|i| i.get("runReference").is_some())
            .count(),
        1
    );
    let run_path = "/api/v1/contexts/maya/s1/records/child";
    let run = ok(&app, run_path).await;
    assert_eq!(run["reference"], hit["runReference"]);
    assert_eq!(
        run["parentReference"],
        json!({
            "clientId":"other","contextId":"s2","recordId":"parent","kind":"run"
        })
    );
    assert_eq!(run["receipts"].as_array().unwrap().len(), 1);
    assert_eq!(run["receipts"][0]["tool"], "render");
    assert_eq!(run["receipts"][0]["eventSeq"], 0);
    assert!(!run.to_string().contains("private_"));
    assert!(!run.to_string().contains("not_public"));
    let receipt = ok(&app, &format!("{run_path}?kind=receipt")).await;
    assert_eq!(receipt["receipts"], run["receipts"]);
    assert_eq!(receipt["reference"], run["receiptReference"]);
    assert!(receipt.get("content").is_none());
    let tool = ok(&app, "/api/v1/contexts/maya/s1/records/tool?kind=receipt").await;
    assert_eq!(tool["tool"], "inspect");
    assert!(!tool.to_string().contains("private_server"));
    for id in ["parent", "wrong"] {
        get(
            &app,
            &format!("/api/v1/contexts/maya/s1/records/{id}"),
            Some(TOKEN),
            StatusCode::NOT_FOUND,
        )
        .await;
    }
    state
        .store
        .merge_settings(
            SESSION_THREADS_SETTINGS_KEY,
            0,
            json!({"s2":{"deleted":true}}),
        )
        .await
        .unwrap();
    assert!(ok(&app, run_path).await.get("parentReference").is_none());
}
