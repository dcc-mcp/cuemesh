use super::*;

const BASE: &str = "/api/v1/contexts/maya/evolution";
const SEARCH_AUTO: &str = "/api/v1/contexts/search?clientId=maya&retrieval=auto&q=blackout";

#[tokio::test]
async fn recommendations_learn_only_from_confirmed_runs_and_check_the_live_catalog() {
    let mut state = state().await;
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("team.cuemesh.yaml"),
        r#"
apiVersion: cuemesh.dev/v1
kind: Team
catalogs:
  skills:
    - id: uv-check
      prompt_guidance: PRIVATE_SKILL_TEXT
agents:
  - id: maya
    type: claude
    skills:
      items: [{ ref: uv-check }]
    entrypoints:
      acp:
        command: [claude]
        protocol: claude-cli
    capabilities:
      sessions: supported
      acp: supported
      skills: supported
"#,
    )
    .unwrap();
    state.directory = Arc::new(Directory::new(ManifestSet::load(dir.path()).unwrap()));
    let mut rows = Vec::new();
    for (i, prompt) in [
        "check seams on a chair with list_scene_objects",
        "fix seams in the ship using list_scene_objects",
        "review seams by hand on mesh_01",
    ]
    .iter()
    .enumerate()
    {
        let sid = format!("s{i}");
        let id = format!("run_{i}");
        session(&state, &sid, "maya").await;
        let mut run = task(&id, &sid, "maya");
        run.prompt = prompt.to_string();
        run.options_json = Some(json!({"skill_ids":["uv-check"]}).to_string());
        state.store.upsert_task(&run).await.unwrap();
        rows.push(json!({"q":prompt,"target":{"kind":"run","clientId":"maya","contextId":sid,"recordId":id}}));
    }
    let final_case = rows.pop().unwrap();
    session(&state, "negative", "maya").await;
    let mut control = task("run_control", "negative", "maya");
    control.options_json = None;
    control.prompt = "plain text".into();
    state.store.upsert_task(&control).await.unwrap();
    rows.push(json!({"q":"plain text","target":{"kind":"run","clientId":"maya","contextId":"negative","recordId":"run_control"}}));
    let body = json!({"training":rows,"holdout":[final_case]});
    let app = router(state.clone());
    let mut forged = body.clone();
    // Keep the same natural language but change the tool name. Evidence
    // verification must compare the entire original prompt.
    forged["training"][0]["q"] = json!("check seams on a chair with different_tool");
    post_json(
        &app,
        TOKEN,
        "evaluate?scope=skills",
        forged,
        None,
        StatusCode::BAD_REQUEST,
    )
    .await;
    control.status = "failed".into();
    state.store.upsert_task(&control).await.unwrap();
    post_json(
        &app,
        TOKEN,
        "evaluate?scope=skills",
        body.clone(),
        None,
        StatusCode::BAD_REQUEST,
    )
    .await;
    control.status = "completed".into();
    state.store.upsert_task(&control).await.unwrap();
    let preview = post_json(
        &app,
        TOKEN,
        "evaluate?scope=skills",
        body.clone(),
        None,
        StatusCode::OK,
    )
    .await;
    assert_eq!(preview["report"]["decision"], "improved");
    assert!(!preview.to_string().contains("PRIVATE_SKILL_TEXT"));
    let approval = json!({"digest":preview["digest"],"experiment":body});
    post_json(
        &app,
        TOKEN,
        "promote?scope=skills",
        approval,
        Some(0),
        StatusCode::OK,
    )
    .await;
    let query = json!({"q":"inspect seams on crate_01"});
    let direct = super::super::evolution::suggestion(&state, "maya", "inspect seams on the crate")
        .await
        .unwrap();
    assert_eq!(direct.skill_id.as_deref(), Some("uv-check"));
    assert_eq!(direct.revision, 1);
    for prompt in [
        "get_seams_info",
        "/work/seams/scene.blend",
        "seams123",
        "seams@studio.io",
    ] {
        let result = super::super::evolution::suggestion(&state, "maya", prompt)
            .await
            .unwrap();
        assert!(result.skill_id.is_none(), "{prompt}");
    }
    let abstain = post_json(
        &app,
        TOKEN,
        "suggest?scope=skills",
        json!({"q":"plain text"}),
        None,
        StatusCode::OK,
    )
    .await;
    assert_eq!(abstain["skillId"], Value::Null);
    let advice = post_json(
        &app,
        TOKEN,
        "suggest?scope=skills",
        query.clone(),
        None,
        StatusCode::OK,
    )
    .await;
    assert_eq!(advice["skillId"], "uv-check");
    assert!(!advice.to_string().contains("PRIVATE_SKILL_TEXT"));
    assert_eq!(ok(&app, BASE).await["revision"], 0);
    let mut changed = state.directory.set().clone();
    changed.team.agents[0].skills.items[0].enabled = Some(false);
    state.directory = Arc::new(Directory::new(changed));
    let app = router(state);
    let advice = post_json(
        &app,
        TOKEN,
        "suggest?scope=skills",
        query,
        None,
        StatusCode::OK,
    )
    .await;
    assert!(advice["skillId"].is_null());
    post_json(
        &app,
        TOKEN,
        "evaluate?scope=skills",
        body,
        None,
        StatusCode::BAD_REQUEST,
    )
    .await;
}

#[tokio::test]
async fn competing_corrections_for_one_trigger_are_scored_and_diagnosed() {
    let state = state().await;
    let mut data = fixture(&state).await;
    data.as_object_mut().unwrap().remove("edits");
    let target = data["training"][0]["target"].clone();
    data["training"] = json!([
        {"q":"blackout entry","target":target,"correction":"black frame"},
        {"q":"check blackout","target":target,"correction":"black frame"},
        {"q":"blackout take","target":target,"correction":"blank picture"},
        {"q":"search blackout","target":target,"correction":"blank picture"}
    ]);
    let app = router(state);
    let review = post_json(&app, TOKEN, "evaluate", data, None, StatusCode::OK).await;
    assert_eq!(review["report"]["decision"], "improved");
    assert_eq!(
        review["report"]["candidate"][0]["alternative"],
        "black frame"
    );
    let proposals = review["report"]["proposals"].as_array().unwrap();
    assert_eq!(proposals.len(), 2);
    assert!(proposals
        .iter()
        .any(|p| p["status"] == "noGain" && p["edit"]["alternative"] == "blank picture"));
}

#[tokio::test]
async fn repeated_corrected_queries_generate_rules_without_copying_messages() {
    let state = state().await;
    let mut experiment = fixture(&state).await;
    experiment.as_object_mut().unwrap().remove("edits");
    let row = &mut experiment["training"][0];
    row["q"] = json!("请查黑帧");
    row["correction"] = json!("black frame");
    let mut second = row.clone();
    second["q"] = json!("黑帧回执");
    experiment["training"].as_array_mut().unwrap().push(second);
    experiment["holdout"][0]["q"] = json!("上次黑帧问题");
    let app = router(state);
    let review = post_json(
        &app,
        TOKEN,
        "evaluate",
        experiment.clone(),
        None,
        StatusCode::OK,
    )
    .await;
    assert_eq!(review["report"]["decision"], "improved", "{review}");
    assert_eq!(review["report"]["candidate"][0]["trigger"], "黑帧");
    assert_eq!(
        review["report"]["candidate"][0]["alternative"],
        "black frame"
    );
    assert_eq!(review["report"]["evidence"][0]["before"], "miss");
    assert!(!review.to_string().contains("in the plate"));
    assert!(!review.to_string().contains("上次黑帧问题"));
    experiment["holdout"][0]["correction"] = json!("not allowed");
    post_json(
        &app,
        TOKEN,
        "evaluate",
        experiment,
        None,
        StatusCode::BAD_REQUEST,
    )
    .await;
}

async fn post_json(
    app: &Router,
    token: &str,
    action: &str,
    payload: Value,
    revision: Option<i64>,
    expected: StatusCode,
) -> Value {
    let response = send(app, token, action, payload, revision).await;
    let status = response.status();
    if status.is_success() {
        assert_eq!(
            response.headers()[header::CACHE_CONTROL],
            "private, no-store"
        );
    }
    let bytes = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    assert_eq!(
        status,
        expected,
        "{action}: {}",
        String::from_utf8_lossy(&bytes)
    );
    serde_json::from_slice(&bytes).unwrap_or(Value::Null)
}

async fn send(
    app: &Router,
    token: &str,
    action: &str,
    payload: Value,
    revision: Option<i64>,
) -> Response {
    let mut req = Request::post(format!("{BASE}/{action}"))
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::AUTHORIZATION, format!("Bearer {token}"));
    if let Some(value) = revision {
        req = req.header(header::IF_MATCH, format!("\"{value}\""));
    }
    app.clone()
        .oneshot(req.body(Body::from(payload.to_string())).unwrap())
        .await
        .unwrap()
}

async fn competing_writers(first: Arc<dyn Store>, second: Arc<dyn Store>) {
    let service = |store| {
        AppState::new(
            Directory::new(ManifestSet {
                team: Default::default(),
                files: vec![],
            }),
            store,
            "local",
            "127.0.0.1:0",
            Some(TOKEN.into()),
        )
        .unwrap()
    };
    let leader = service(first);
    let experiment = fixture(&leader).await;
    let a = router(leader);
    let b = router(service(second));
    let review = post_json(
        &a,
        TOKEN,
        "evaluate",
        experiment.clone(),
        None,
        StatusCode::OK,
    )
    .await;
    let approval = json!({"experiment":experiment,"digest":review["digest"]});
    let (left, right) = tokio::join!(
        send(&a, TOKEN, "promote", approval.clone(), Some(0)),
        send(&b, TOKEN, "promote", approval, Some(0))
    );
    let mut status = [left.status().as_u16(), right.status().as_u16()];
    status.sort();
    assert_eq!(status, [200, 412]);
    assert_eq!(ok(&b, BASE).await["revision"], 1);
    assert_eq!(ok(&a, SEARCH_AUTO).await["count"], 2);
    post_json(
        &b,
        TOKEN,
        "rollback",
        json!({"revision":0}),
        Some(1),
        StatusCode::OK,
    )
    .await;
    assert_eq!(ok(&a, SEARCH_AUTO).await["count"], 0);
}

#[tokio::test]
async fn independent_sqlite_writers_cannot_commit_the_same_approval() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("recall.db");
    let a = Arc::new(SqliteStore::open(&path).unwrap());
    a.migrate().await.unwrap();
    let b = Arc::new(SqliteStore::open(&path).unwrap());
    b.migrate().await.unwrap();
    competing_writers(a, b).await;
}

#[tokio::test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
async fn independent_postgres_writers_cannot_commit_the_same_approval() {
    use cuemesh_persist::PostgresStore;
    let dsn = std::env::var("CUEMESH_TEST_POSTGRES_DSN").unwrap();
    let a = Arc::new(PostgresStore::open_with_pool_size(&dsn, 1).await.unwrap());
    a.migrate().await.unwrap();
    let b = Arc::new(PostgresStore::open_with_pool_size(&dsn, 1).await.unwrap());
    b.migrate().await.unwrap();
    competing_writers(a, b).await;
}

async fn fixture(state: &AppState) -> Value {
    session(state, "s1", "maya").await;
    session(state, "s2", "maya").await;
    message(state, "s1", "m1", "user", "A black frame in the plate").await;
    message(
        state,
        "s2",
        "m2",
        "assistant",
        "Review the black frame on the last shot",
    )
    .await;
    json!({
        "edits":[{"op":"add","id":"dark","trigger":"blackout","alternative":"black frame"}],
        "training":[{"q":"blackout", "target":{"clientId":"maya","contextId":"s1","recordId":"m1","kind":"message"}}],
        "holdout":[{"q":"diagnose blackout", "target":{"clientId":"maya","contextId":"s2","recordId":"m2","kind":"message"}}]
    })
}

#[tokio::test]
async fn changed_evidence_rejects_an_old_review_even_when_the_score_is_equal() {
    let state = state().await;
    let mut experiment = fixture(&state).await;
    let mut job = task("run_fixture", "s1", "maya");
    job.prompt = "Find the black frame from the archived render".into();
    state.store.upsert_task(&job).await.unwrap();
    experiment["training"][0]["target"]["kind"] = json!("run");
    experiment["training"][0]["target"]["recordId"] = json!("run_fixture");
    let app = router(state.clone());
    let review = post_json(
        &app,
        TOKEN,
        "evaluate",
        experiment.clone(),
        None,
        StatusCode::OK,
    )
    .await;
    assert_eq!(review["report"]["decision"], "improved");
    job.prompt = "Find the black frame from the revised render".into();
    state.store.upsert_task(&job).await.unwrap();
    let fresh = post_json(
        &app,
        TOKEN,
        "evaluate",
        experiment.clone(),
        None,
        StatusCode::OK,
    )
    .await;
    assert_eq!(fresh["report"], review["report"]);
    assert_ne!(fresh["digest"], review["digest"]);
    post_json(
        &app,
        TOKEN,
        "promote",
        json!({"experiment":experiment,"digest":review["digest"]}),
        Some(0),
        StatusCode::CONFLICT,
    )
    .await;
    assert_eq!(ok(&app, BASE).await["revision"], 0);
}

#[tokio::test]
async fn evaluated_edits_require_explicit_activation_and_can_be_rolled_back() {
    let state = state().await;
    let experiment = fixture(&state).await;
    let app = router(state.clone());
    assert_eq!(ok(&app, BASE).await["revision"], 0);
    let preview = post_json(
        &app,
        TOKEN,
        "evaluate",
        experiment.clone(),
        None,
        StatusCode::OK,
    )
    .await;
    assert_eq!(preview["report"]["decision"], "improved", "{preview}");
    assert_eq!(preview["report"]["training"]["before"]["top5"], 0);
    assert_eq!(preview["report"]["training"]["after"]["top5"], 1);
    assert!(!preview.to_string().contains("in the plate"));
    assert_eq!(ok(&app, SEARCH_AUTO).await["count"], 0);
    let approve = json!({"experiment":experiment,"digest":preview["digest"]});
    let version = post_json(
        &app,
        TOKEN,
        "promote",
        approve.clone(),
        Some(0),
        StatusCode::OK,
    )
    .await;
    assert_eq!(version["revision"], 1);
    let active = ok(&app, BASE).await;
    assert_eq!(active["playbook"], preview["report"]["candidate"]);
    assert!(!active.to_string().contains("diagnose blackout"));
    let live = ok(&app, SEARCH_AUTO).await;
    assert_eq!(live["count"], 2);
    assert_eq!(live["retrieval"]["used"], "playbook");
    assert_eq!(live["retrieval"]["revision"], 1);
    assert_eq!(
        ok(&app, &SEARCH_AUTO.replace("auto", "text")).await["count"],
        0
    );
    post_json(
        &app,
        TOKEN,
        "promote",
        approve,
        Some(0),
        StatusCode::PRECONDITION_FAILED,
    )
    .await;
    let reset = post_json(
        &app,
        TOKEN,
        "rollback",
        json!({"revision":0}),
        Some(1),
        StatusCode::OK,
    )
    .await;
    assert_eq!(reset["revision"], 2);
    assert_eq!(ok(&app, SEARCH_AUTO).await["count"], 0);
    post_json(
        &app,
        TOKEN,
        "rollback",
        json!({"revision":1}),
        Some(2),
        StatusCode::OK,
    )
    .await;
    assert_eq!(ok(&app, SEARCH_AUTO).await["count"], 2);
}

#[tokio::test]
async fn suboptimal_or_forged_reviews_are_not_committed() {
    let state = state().await;
    let mut experiment = fixture(&state).await;
    let app = router(state.clone());
    let good = post_json(
        &app,
        TOKEN,
        "evaluate",
        experiment.clone(),
        None,
        StatusCode::OK,
    )
    .await;
    let approve = json!({"experiment":experiment,"digest":good["digest"]});
    post_json(
        &app,
        TOKEN,
        "promote",
        approve.clone(),
        None,
        StatusCode::PRECONDITION_REQUIRED,
    )
    .await;
    let mut forged = approve.clone();
    forged["digest"] = json!("bad");
    post_json(
        &app,
        TOKEN,
        "promote",
        forged,
        Some(0),
        StatusCode::CONFLICT,
    )
    .await;
    experiment["holdout"][0]["q"] = json!("blackout review");
    let veto = post_json(
        &app,
        TOKEN,
        "evaluate",
        experiment.clone(),
        None,
        StatusCode::OK,
    )
    .await;
    assert_eq!(veto["report"]["decision"], "holdoutRejected");
    assert_eq!(veto["report"]["holdout"]["regressions"], 1);
    let rejected = json!({"experiment":experiment,"digest":veto["digest"]});
    post_json(
        &app,
        TOKEN,
        "promote",
        rejected,
        Some(0),
        StatusCode::CONFLICT,
    )
    .await;
    state
        .store
        .merge_settings(
            SESSION_THREADS_SETTINGS_KEY,
            0,
            json!({"s2":{"archived":true}}),
        )
        .await
        .unwrap();
    post_json(
        &app,
        TOKEN,
        "promote",
        approve,
        Some(0),
        StatusCode::NOT_FOUND,
    )
    .await;
    assert_eq!(ok(&app, BASE).await["revision"], 0);
}

#[tokio::test]
async fn policy_and_evidence_do_not_cross_accounts_clients_or_scopes() {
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
    let experiment = fixture(&isolated).await;
    let app = router(root.clone());
    get(&app, BASE, None, StatusCode::UNAUTHORIZED).await;
    post_json(
        &app,
        TOKEN,
        "evaluate",
        experiment.clone(),
        None,
        StatusCode::NOT_FOUND,
    )
    .await;
    fixture(&root).await;
    let preview = post_json(
        &app,
        &token,
        "evaluate",
        experiment.clone(),
        None,
        StatusCode::OK,
    )
    .await;
    let approve = json!({"experiment":experiment,"digest":preview["digest"]});
    post_json(
        &app,
        TOKEN,
        "promote",
        approve.clone(),
        Some(0),
        StatusCode::CONFLICT,
    )
    .await;
    post_json(&app, &token, "promote", approve, Some(0), StatusCode::OK).await;
    assert_eq!(
        get(&app, SEARCH_AUTO, Some(&token), StatusCode::OK).await["count"],
        2
    );
    assert_eq!(ok(&app, SEARCH_AUTO).await["count"], 0);
    assert_eq!(ok(&app, BASE).await["revision"], 0);
    for path in [
        format!("{BASE}?scope=memory"),
        BASE.replace("maya", "other"),
    ] {
        assert_eq!(
            get(&app, &path, Some(&token), StatusCode::OK).await["revision"],
            0
        );
    }
    let no_client = SEARCH_AUTO.replace("clientId=maya&", "");
    assert_eq!(
        get(&app, &no_client, Some(&token), StatusCode::OK).await["count"],
        0
    );
    let scoped = format!("{SEARCH_AUTO}&contextId=s2");
    let result = get(&app, &scoped, Some(&token), StatusCode::OK).await;
    assert_eq!(result["count"], 1);
    assert_eq!(result["items"][0]["reference"]["recordId"], "m2");
    root.accounts.revoke_account("studio", false).await.unwrap();
    get(&app, BASE, Some(&token), StatusCode::UNAUTHORIZED).await;
}

#[tokio::test]
async fn forgetting_removes_results_and_invalidates_an_outstanding_memory_review() {
    let state = state().await;
    let mut labels = Vec::new();
    let mut ids = Vec::new();
    for (query, key) in [("matte", "a"), ("clean matte", "b")] {
        let id = super::semantic::retain(&state, "maya", key, "A green spill to fix").await;
        ids.push(id);
        labels.push(
            json!({"q":query,"target":{"clientId":"maya","contextId":"memory",
            "kind":"memory","recordId":id.to_string()}}),
        );
    }
    let body = json!({"training":[labels[0]],"holdout":[labels[1]],
        "edits":[{"op":"add","id":"color","trigger":"matte","alternative":"green spill"}]});
    let app = router(state.clone());
    let review = post_json(
        &app,
        TOKEN,
        "evaluate?scope=memory",
        body.clone(),
        None,
        StatusCode::OK,
    )
    .await;
    let approval = json!({"experiment":body,"digest":review["digest"]});
    post_json(
        &app,
        TOKEN,
        "promote?scope=memory",
        approval,
        Some(0),
        StatusCode::OK,
    )
    .await;
    let path = "/api/v1/contexts/search?q=matte&clientId=maya&scope=memory&retrieval=auto";
    assert_eq!(ok(&app, path).await["count"], 2);
    assert_eq!(ok(&app, BASE).await["revision"], 0);
    let mut next = body.clone();
    next["training"][0]["q"] = json!("chroma");
    next["holdout"][0]["q"] = json!("clean chroma");
    next["edits"][0]["trigger"] = json!("chroma");
    next["edits"][0]["id"] = json!("cleanup");
    let review = post_json(
        &app,
        TOKEN,
        "evaluate?scope=memory",
        next.clone(),
        None,
        StatusCode::OK,
    )
    .await;
    assert_eq!(review["report"]["decision"], "improved");
    for id in ids {
        assert!(state.store.remove_memory("maya", id).await.unwrap());
    }
    assert_eq!(ok(&app, path).await["count"], 0);
    post_json(
        &app,
        TOKEN,
        "promote?scope=memory",
        json!({"experiment":next,"digest":review["digest"]}),
        Some(1),
        StatusCode::NOT_FOUND,
    )
    .await;
    assert_eq!(
        ok(&app, &format!("{BASE}?scope=memory")).await["revision"],
        1
    );
}

#[tokio::test]
async fn replay_uses_visible_run_and_tool_receipts_without_dispatching_anything() {
    crate::local_recall::LIVE_MODEL
        .scope((), receipt_replay())
        .await;
}

async fn receipt_replay() {
    let state = state().await;
    session(&state, "s1", "maya").await;
    session(&state, "s2", "maya").await;
    standalone_history(&state, "s1", "maya", "one", "verify").await;
    standalone_history(&state, "s2", "maya", "two", "verify").await;
    let app = router(state.clone());
    let body = json!({"training":[{"q":"check tools","contextId":"s1","target":{
        "kind":"receipt","clientId":"maya","contextId":"s1","recordId":"toolone"}}],
        "holdout":[{"q":"check tools again","contextId":"s2","target":{
        "kind":"receipt","clientId":"maya","contextId":"s2","recordId":"tooltwo"}}],
        "edits":[{"op":"add","id":"verify","trigger":"check tools","alternative":"verifytool"}]});
    let review = post_json(&app, TOKEN, "evaluate", body.clone(), None, StatusCode::OK).await;
    assert_eq!(review["report"]["decision"], "improved", "{review}");
    post_json(
        &app,
        TOKEN,
        "promote",
        json!({"experiment":body,"digest":review["digest"]}),
        Some(0),
        StatusCode::OK,
    )
    .await;
    let page = ok(
        &app,
        "/api/v1/contexts/search?q=check%20tools&clientId=maya&contextId=s1&retrieval=auto",
    )
    .await;
    assert_eq!(page["items"][0]["reference"]["recordId"], "toolone");
    assert_eq!(state.store.list_runs().await.unwrap().len(), 2);
    assert_eq!(state.store.list_tasks().await.unwrap().len(), 2);
    assert!(!review.to_string().contains("private_"));
}

#[tokio::test]
async fn rollback_keeps_a_bounded_log_and_rejects_stale_writers() {
    let state = state().await;
    let body = fixture(&state).await;
    let app = router(state);
    let review = post_json(&app, TOKEN, "evaluate", body.clone(), None, StatusCode::OK).await;
    post_json(
        &app,
        TOKEN,
        "promote",
        json!({"digest":review["digest"],"experiment":body}),
        Some(0),
        StatusCode::OK,
    )
    .await;
    for current in 1..=9 {
        let target = if current % 2 == 1 { 0 } else { current - 1 };
        post_json(
            &app,
            TOKEN,
            "rollback",
            json!({"revision":target}),
            Some(current),
            StatusCode::OK,
        )
        .await;
    }
    let last = ok(&app, BASE).await;
    assert_eq!(last["versions"].as_array().unwrap().len(), 8);
    assert_eq!(last["revision"], 10);
    post_json(
        &app,
        TOKEN,
        "rollback",
        json!({"revision":1}),
        Some(10),
        StatusCode::NOT_FOUND,
    )
    .await;
    post_json(
        &app,
        TOKEN,
        "rollback",
        json!({"revision":0}),
        Some(4),
        StatusCode::PRECONDITION_FAILED,
    )
    .await;
    assert_eq!(ok(&app, BASE).await, last);
}

#[tokio::test]
async fn bounded_experiments_refuse_missing_scope_duplicate_labels_and_secrets() {
    let state = state().await;
    let root = fixture(&state).await;
    let app = router(state.clone());
    for (pointer, value) in [
        ("/training/0/q", json!("Bearer never-expose")),
        ("/training/0/q", json!("a".repeat(257))),
        ("/training/0/target/clientId", json!("other")),
        ("/training/0/target", root["holdout"][0]["target"].clone()),
        ("/training/0/q", root["holdout"][0]["q"].clone()),
        ("/edits/0/alternative", json!("cm_acct_example_key")),
        ("/edits/0/alternative", json!("task_123")),
        ("/edits/0/alternative", json!("render --output")),
    ] {
        let mut bad = root.clone();
        *bad.pointer_mut(pointer).unwrap() = value;
        let result = post_json(&app, TOKEN, "evaluate", bad, None, StatusCode::BAD_REQUEST).await;
        assert!(!result.to_string().contains("never-expose"));
    }
    let mut limited = root.clone();
    limited["budget"] = json!({"maxEvaluations":2});
    post_json(
        &app,
        TOKEN,
        "evaluate",
        limited,
        None,
        StatusCode::BAD_REQUEST,
    )
    .await;
    let _guard = state.recall_experiment.lock().await;
    post_json(&app, TOKEN, "evaluate", root, None, StatusCode::CONFLICT).await;
    assert_eq!(ok(&app, BASE).await["revision"], 0);
    let mut anonymous = state.clone();
    anonymous.token = None;
    get(&router(anonymous), BASE, None, StatusCode::FORBIDDEN).await;
}
