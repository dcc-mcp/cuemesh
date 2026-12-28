//! Real prompt claims and completion receipts. Never invoke a provider.
use super::*;
use cuemesh_core::{platform::Principal, TaskRecord};
use cuemesh_persist::{artifact_catalog::library::registration::OUTPUTS_KEY, quota::Subject};

const RUN: &str = "run_result";

async fn claim(
    db: &SqliteStore,
    principal: &Principal,
    run: &str,
    session: &str,
    project: Option<&str>,
) -> TaskRecord {
    let input: TaskRecord = serde_json::from_value(json!({
        "id":run,"session_id":session,"thread_id":session,"agent_id":"artist","source":"web",
        "kind":"prompt","prompt":"private-prompt","status":"queued","attempts":0,"max_attempts":1,
        "execution_dir":project,"run_after":OLD,"created_at":OLD,"updated_at":OLD,
        "context":{"private":"private-context"}
    }))
    .unwrap();
    Subject::authenticated(principal)
        .unwrap()
        .scope(db.upsert_task(&input))
        .await
        .unwrap();
    let task = db
        .claim_next_task(
            "2025-01-01T00:00:00Z",
            "2027-01-01T00:00:00Z",
            "test-worker",
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(task.id, run);
    task
}

async fn finish(db: &SqliteStore, mut task: TaskRecord, role: &str, at: &str) {
    let message = MessageRecord {
        id: format!("msg_{}_assistant", task.id),
        role: role.into(),
        session_id: task.session_id.clone().unwrap(),
        seq: 0,
        created_at: at.into(),
        content: "private-reply /artifacts/never-claimed.png".into(),
        context: Some(json!({"thought":"private-thought"})),
    };
    task.status = "completed".into();
    task.updated_at = at.into();
    task.completed_at = Some(at.into());
    assert!(db
        .finish_claimed_task(&task, Some(&message), None)
        .await
        .unwrap());
}

async fn ready(f: &Fixture, run: &str, project: Option<&str>, at: &str) {
    let task = claim(&f.db, &Principal::local_owner(), run, "chat", project).await;
    finish(&f.db, task, "assistant", at).await;
}

fn payload(run: &str, files: Value) -> Value {
    json!({"session_id":"chat", "agent_id":"artist","run_id":run,"outputs":files})
}

fn still() -> Value {
    payload(RUN, json!([{"path":"/artifacts/frame.png","kind":"image"}]))
}

async fn post(f: &Fixture, input: Value, expected: StatusCode) -> Value {
    request(
        &f.app,
        Method::POST,
        ITEMS,
        Some(OWNER),
        Some(input),
        expected,
    )
    .await
}

#[tokio::test]
async fn repeated_and_back_to_back_batches_preserve_manual_records_and_turn_provenance() {
    let f = Fixture::new().await;
    f.session("chat", "artist", OLD).await;
    ready(&f, RUN, None, "2025-01-02T00:00:00Z").await;
    let manual = f
        .output(
            "chat",
            json!({"path":"/artifacts/manual.pdf","title":"Reviewed title",
         "metadata":{"label":"reviewed"},"size_bytes":29}),
        )
        .await;
    let input = payload(
        RUN,
        json!([
            {"path":"/artifacts/frame.png","kind":"image"},
            {"path":"/artifacts/manual.pdf","kind":"document"},
            {"path":"/artifacts/frame.png","kind":"image"}
        ]),
    );
    let response = post(&f, input.clone(), StatusCode::OK).await;
    assert_eq!(
        response,
        json!({"session_id":"chat","run_id":RUN,"registered":3,"skipped":0})
    );
    let (revision, first) = f.db.settings(OUTPUTS_KEY).await.unwrap();
    let page = f.get(&format!("{ITEMS}?kind=image")).await;
    let item = &page["items"][0];
    assert_eq!(item["title"], "frame.png");
    assert_eq!(item["message_id"], "msg_run_result_assistant");
    assert_eq!(item["turn_index"], 0);
    assert_eq!(item["created_at"], "2025-01-02T00:00:00Z");
    assert_eq!(post(&f, input.clone(), StatusCode::OK).await, response);
    assert_eq!(
        f.db.settings(OUTPUTS_KEY).await.unwrap(),
        (revision, first.clone())
    );
    assert_eq!(first["items"].as_array().unwrap().len(), 2);
    assert_eq!(first["items"][1], manual);
    assert!(!first.to_string().contains("private-"));
    assert!(!first.to_string().contains("never-claimed"));
    let again = f.get(&locator(item)).await;
    assert_eq!(&again["item"], item);
    ready(&f, "run_second", None, "2025-01-03T00:00:00Z").await;
    let second = payload(
        "run_second",
        json!([{"path":"/artifacts/frame.png","kind":"image"},
        {"path":"/artifacts/shot.mp4","kind":"video"}]),
    );
    assert_eq!(
        post(&f, second.clone(), StatusCode::OK).await["registered"],
        2
    );
    let after = f.db.settings(OUTPUTS_KEY).await.unwrap();
    assert_eq!(post(&f, second, StatusCode::OK).await["registered"], 2);
    assert_eq!(post(&f, input, StatusCode::OK).await, response);
    assert_eq!(f.db.settings(OUTPUTS_KEY).await.unwrap(), after);
    let page = f.get(&format!("{ITEMS}?kind=image")).await;
    assert_eq!(page["count"], 1);
    assert_eq!(page["items"][0]["message_id"], "msg_run_second_assistant");
    assert_ne!(page["items"][0]["id"], item["id"]);
    assert_eq!(f.get(ITEMS).await["count"], 3);
}

#[tokio::test]
async fn explicit_null_ownership_hints_in_manual_records_are_skipped_not_accepted() {
    let f = Fixture::new().await;
    let project = f.dir.path().join("project");
    fs::create_dir(&project).unwrap();
    let project_str = fs::canonicalize(&project)
        .unwrap()
        .to_string_lossy()
        .trim_start_matches(r"\\?\")
        .to_owned();
    f.session("chat", "artist", OLD).await;
    f.meta(json!({"chat":{"project_dir": project_str}})).await;
    ready(&f, RUN, Some(&project_str), "2025-01-02T00:00:00Z").await;
    let null_account = f
        .output(
            "chat",
            json!({"path":"/artifacts/null-account.pdf","title":"Null account",
                "metadata":{"account_id":null}}),
        )
        .await;
    let null_project = f
        .output(
            "chat",
            json!({"path":"/artifacts/null-project.pdf","title":"Null project",
                "metadata":{"project_id":null}}),
        )
        .await;
    let mut input = payload(
        RUN,
        json!([
            {"path":"/artifacts/null-account.pdf","kind":"document"},
            {"path":"/artifacts/null-project.pdf","kind":"document"},
            {"path":"/artifacts/fresh.png","kind":"image"}
        ]),
    );
    input["project"] = json!(project_str);
    let response = post(&f, input, StatusCode::OK).await;
    assert_eq!(
        response,
        json!({"session_id":"chat","run_id":RUN,"registered":1,"skipped":2})
    );
    let (_, stored) = f.db.settings(OUTPUTS_KEY).await.unwrap();
    let items = stored["items"].as_array().unwrap();
    assert_eq!(items.len(), 3);
    assert!(items.contains(&null_account));
    assert!(items.contains(&null_project));
    assert_eq!(f.get(ITEMS).await["count"], 1);
}

#[tokio::test]
async fn bound_files_and_published_heads_need_exact_project_agent_and_run() {
    let f = Fixture::new().await;
    f.session("chat", "artist", OLD).await;
    let project = |name: &str| {
        let dir = f.dir.path().join(name);
        fs::create_dir(&dir).unwrap();
        fs::canonicalize(dir)
            .unwrap()
            .to_string_lossy()
            .trim_start_matches(r"\\?\")
            .to_owned()
    };
    let root = project("root");
    let worktree = project("working");
    f.meta(json!({"chat":{"project_dir":root, "worktree_path":worktree}}))
        .await;
    ready(&f, RUN, Some(&worktree), "2025-02-01T00:00:00Z").await;
    let mut data = payload(
        RUN,
        json!([
            {"path":"images/final.png","kind":"image"},
            {"path":"documents/summary.md","kind":"document"},
            {"path":"source/task.rs","kind":"code"},
            {"path":"delivery.zip","kind":"archive"},
            {"path":"/artifacts/shot.jpg","kind":"image"}
        ]),
    );
    post(&f, data.clone(), StatusCode::NOT_FOUND).await;
    data["project"] = json!(root);
    post(&f, data.clone(), StatusCode::NOT_FOUND).await;
    assert_eq!(f.db.settings(OUTPUTS_KEY).await.unwrap().0, 0);
    data["project"] = json!(worktree);
    assert_eq!(
        post(&f, data.clone(), StatusCode::OK).await["registered"],
        5
    );
    let page = f.get(&format!("{ITEMS}?q=final")).await;
    let item = &page["items"][0];
    assert_eq!(item["project"], worktree);
    assert_eq!(item["path"], "images/final.png");
    assert!(!f
        .db
        .settings(OUTPUTS_KEY)
        .await
        .unwrap()
        .1
        .to_string()
        .contains(&worktree));
    let project_id = &item["project_id"];
    for (id, author, job, binding) in [
        ("owned", "artist", RUN, project_id.clone()),
        ("foreign", "other", RUN, project_id.clone()),
        ("unbound", "artist", RUN, Value::Null),
        ("otherjob", "artist", "other", project_id.clone()),
    ] {
        f.publish(json!({"id":id,"title":"Space","author_agent":author,"job_id":job,"project_id":binding})).await;
    }
    data["outputs"] = json!([
        {"path":"artifact://owned","kind":"space"},
        {"path":"artifact://foreign","kind":"space"},
        {"path":"artifact://unbound","kind":"space"},
        {"path":"artifact://otherjob","kind":"space"},
        {"path":"artifact://absent","kind":"space"},
        {"path":"artifact://owned","kind":"image"},
        {"path":Path::new(&worktree).join("absolute.png"),"kind":"image"}
    ]);
    let response = post(&f, data.clone(), StatusCode::OK).await;
    assert_eq!(response["registered"], 1);
    assert_eq!(response["skipped"], 6);
    let spaces = f.get(&format!("{ITEMS}?session_id=chat&kind=space")).await;
    assert_eq!(spaces["count"], 1);
    assert_eq!(spaces["items"][0]["artifact_id"], "owned");
    let space_handle = locator(&spaces["items"][0]);
    f.publish(json!({"id":"owned","version":1,"job_id":"other"}))
        .await;
    f.missing(&space_handle).await;
    f.meta(json!({"chat":{"worktree_path":root}})).await;
    post(&f, data.clone(), StatusCode::NOT_FOUND).await;
    data["project"] = json!(root);
    post(&f, data, StatusCode::NOT_FOUND).await;
    f.missing(&locator(item)).await;
}

#[tokio::test]
async fn forged_stale_and_incomplete_turns_never_write_ownership() {
    let f = Fixture::new().await;
    for id in ["chat", "other"] {
        f.session(id, "artist", OLD).await;
    }
    request(
        &f.app,
        Method::POST,
        ITEMS,
        None,
        Some(still()),
        StatusCode::UNAUTHORIZED,
    )
    .await;
    let anonymous = Fixture::open(f.dir.path(), f.db.clone(), None);
    request(
        &anonymous,
        Method::POST,
        ITEMS,
        None,
        Some(still()),
        StatusCode::FORBIDDEN,
    )
    .await;
    post(&f, still(), StatusCode::NOT_FOUND).await;
    let mut other = Principal::local_owner();
    other.subject_id = "different-member".into();
    let task = claim(&f.db, &other, "foreign", "chat", None).await;
    finish(&f.db, task, "assistant", "2025-02-02T00:00:00Z").await;
    let mut input = still();
    input["run_id"] = json!("foreign");
    post(&f, input.clone(), StatusCode::NOT_FOUND).await;
    let task = claim(
        &f.db,
        &Principal::local_owner(),
        "other_session",
        "other",
        None,
    )
    .await;
    finish(&f.db, task, "assistant", "2025-02-03T00:00:00Z").await;
    input["run_id"] = json!("other_session");
    post(&f, input.clone(), StatusCode::NOT_FOUND).await;
    let task = claim(&f.db, &Principal::local_owner(), "wrong_role", "chat", None).await;
    finish(&f.db, task, "user", "2025-02-04T00:00:00Z").await;
    input["run_id"] = json!("wrong_role");
    post(&f, input.clone(), StatusCode::CONFLICT).await;
    let mut task = claim(&f.db, &Principal::local_owner(), "failed", "chat", None).await;
    task.status = "failed".into();
    task.completed_at = Some(task.updated_at.clone());
    assert!(f.db.finish_claimed_task(&task, None, None).await.unwrap());
    input["run_id"] = json!("failed");
    post(&f, input, StatusCode::CONFLICT).await;
    let task = claim(&f.db, &Principal::local_owner(), RUN, "chat", None).await;
    post(&f, still(), StatusCode::CONFLICT).await;
    finish(&f.db, task, "assistant", "2025-02-05T00:00:00Z").await;
    for (field, value) in [
        ("project", "/unbound"),
        ("agent_id", "other"),
        ("session_id", "other"),
    ] {
        let mut changed = still();
        changed[field] = json!(value);
        post(&f, changed, StatusCode::NOT_FOUND).await;
    }
    f.meta(json!({"chat":{"deleted":true}})).await;
    post(&f, still(), StatusCode::NOT_FOUND).await;
    f.meta(json!({"chat":{"deleted":false}})).await;
    f.db.merge_settings(
        "session_policy:chat",
        0,
        json!({"policy":{
            "revision":1,"account_id":"default","session_id":"chat","provider":"claude-cli",
            "sync_state":"revoked","proven_callable":false,"revoked":true,"updated_at":OLD
        }}),
    )
    .await
    .unwrap();
    post(&f, still(), StatusCode::NOT_FOUND).await;
    assert_eq!(f.db.settings(OUTPUTS_KEY).await.unwrap().0, 0);
}

#[tokio::test]
async fn strict_documents_and_unsafe_output_claims_have_no_fallback() {
    let f = Fixture::new().await;
    f.session("chat", "artist", OLD).await;
    ready(&f, RUN, None, "2025-02-01T00:00:00Z").await;
    let sample = json!({"kind":"image","path":"/artifacts/final.png"});
    let mut documents = vec![
        payload(RUN, json!([])),
        payload(RUN, json!(vec![sample.clone(); 65])),
        payload(RUN, json!([["/artifacts/final.png", "image"]])),
        payload(RUN, json!([{"kind":"unknown","path":"private-payload"}])),
        payload(
            RUN,
            json!([{"kind":"image","path":"private-payload","title":"extra"}]),
        ),
        payload(
            RUN,
            json!([{"kind":"image","path":"private-payload","id":"server-issued"}]),
        ),
        json!(["chat", "artist", RUN, null, [sample.clone()]]),
    ];
    for field in [
        "account_id",
        "project_id",
        "metadata",
        "message_id",
        "preview_url",
        "id",
        "title",
    ] {
        let mut input = still();
        input[field] = json!("private-payload");
        documents.push(input);
    }
    let mut null = still();
    null["project"] = Value::Null;
    documents.push(null);
    for doc in documents {
        let rejected = post(&f, doc, StatusCode::BAD_REQUEST).await;
        assert!(!rejected.to_string().contains("private-payload"));
    }
    let duplicate = r#"{"agent_id":"artist","session_id":"chat","run_id":"x","run_id":"run_result","outputs":[{"path":"/artifacts/a.png","kind":"image"}]}"#;
    let req = Request::post(ITEMS)
        .header(header::AUTHORIZATION, format!("Bearer {OWNER}"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(duplicate))
        .unwrap();
    assert_eq!(
        f.app.clone().oneshot(req).await.unwrap().status(),
        StatusCode::BAD_REQUEST
    );
    request(
        &f.app,
        Method::POST,
        &format!("{ITEMS}?session_id=chat"),
        Some(OWNER),
        Some(still()),
        StatusCode::BAD_REQUEST,
    )
    .await;
    let huge = payload(RUN, json!([{"kind":"image","path":"x".repeat(65536)}]));
    post(&f, huge, StatusCode::PAYLOAD_TOO_LARGE).await;
    let bad = [
        "https://invalid.example/frame.png",
        "file:///tmp/frame.png",
        "data:image/png;base64,AAAA",
        "/tmp/frame.png",
        r"C:\outside.png",
        "//external/frame.png",
        "../escape.png",
        "/artifacts/../frame.png",
        "/artifacts/%2e%2e/frame.png",
        "/artifacts/dir//image.png",
        "/artifacts/final.png?token=secret",
        "/artifacts/.git/image.png",
        "/artifacts/log.json",
        "artifact://other",
        "/api/v1/files/stream?path=x",
        "/a/a/",
        "projectless.jpg",
        "/artifacts/credentials.png",
        "/artifacts/a\\b.png",
        "/artifacts/a.png#private",
    ];
    let outputs: Vec<_> = bad
        .iter()
        .map(|p| json!({"path":p,"kind":"image"}))
        .collect();
    let result = post(&f, payload(RUN, json!(outputs)), StatusCode::OK).await;
    assert_eq!(result["registered"], 0);
    assert_eq!(result["skipped"], bad.len());
    assert_eq!(f.db.settings(OUTPUTS_KEY).await.unwrap().0, 0);
    let result = post(&f, payload(RUN, json!(vec![sample; 64])), StatusCode::OK).await;
    assert_eq!(result["registered"], 64);
    assert_eq!(f.get(ITEMS).await["count"], 1);
}

#[tokio::test]
async fn scoped_account_does_not_inherit_an_owner_run_and_retries_do_not_duplicate() {
    use cuemesh_core::platform::{AuthMethod, DEFAULT_WORKSPACE_ID};

    let f = Fixture::new().await;
    f.session("chat", "artist", OLD).await;
    ready(&f, RUN, None, "2025-01-02T00:00:00Z").await;
    let account = request(
        &f.app,
        Method::POST,
        "/api/v1/accounts",
        Some(OWNER),
        Some(json!({"id":"blue"})),
        StatusCode::CREATED,
    )
    .await;
    let token = account["token"].as_str().unwrap();
    let submit = || {
        request(
            &f.app,
            Method::POST,
            ITEMS,
            Some(token),
            Some(still()),
            StatusCode::OK,
        )
    };
    request(
        &f.app,
        Method::POST,
        ITEMS,
        Some(token),
        Some(still()),
        StatusCode::NOT_FOUND,
    )
    .await;
    let db = SqliteStore::open(&f.dir.path().join("accounts/blue/cuemesh.db")).unwrap();
    db.upsert_session(&f.db.get_session("chat").await.unwrap().unwrap())
        .await
        .unwrap();
    request(
        &f.app,
        Method::POST,
        ITEMS,
        Some(token),
        Some(still()),
        StatusCode::NOT_FOUND,
    )
    .await;
    let principal = Principal {
        subject_id: "account:blue".into(),
        tenant_id: "blue".into(),
        workspace_id: DEFAULT_WORKSPACE_ID.into(),
        auth_method: AuthMethod::StaticToken,
        roles: vec!["account-user".into()],
        scopes: vec!["account:read".into(), "account:write".into()],
    };
    let task = claim(&db, &principal, RUN, "chat", None).await;
    finish(&db, task, "assistant", "2025-01-02T00:00:00Z").await;
    let (a, b) = tokio::join!(submit(), submit());
    assert_eq!(a, b);
    assert_eq!(a["registered"], 1);
    let (revision, registry) = db.settings(OUTPUTS_KEY).await.unwrap();
    assert_eq!(revision, 1);
    assert_eq!(registry["items"].as_array().unwrap().len(), 1);
    assert_eq!(f.db.settings(OUTPUTS_KEY).await.unwrap().0, 0);
    let page = get(&f.app, ITEMS, token, StatusCode::OK).await;
    assert_eq!(page["count"], 1);
    f.missing(&locator(&page["items"][0])).await;
    request(
        &f.app,
        Method::DELETE,
        "/api/v1/accounts/blue",
        Some(OWNER),
        None,
        StatusCode::OK,
    )
    .await;
    request(
        &f.app,
        Method::POST,
        ITEMS,
        Some(token),
        Some(still()),
        StatusCode::UNAUTHORIZED,
    )
    .await;
    assert_eq!(db.settings(OUTPUTS_KEY).await.unwrap().0, 1);
}

#[tokio::test]
async fn full_and_damaged_registries_cannot_be_replaced_by_an_opt_in_batch() {
    let f = Fixture::new().await;
    f.session("chat", "artist", OLD).await;
    ready(&f, RUN, None, "2025-03-01T00:00:00Z").await;
    let row = f
        .output(
            "chat",
            json!({"path":"/artifacts/manual.png","title":"Approved"}),
        )
        .await;
    let (revision, _) = f.db.settings(OUTPUTS_KEY).await.unwrap();
    let (revision, snapshot) =
        f.db.replace_settings(OUTPUTS_KEY, revision, json!({"items":vec![row;800]}))
            .await
            .unwrap();
    let result = post(&f, still(), StatusCode::OK).await;
    assert_eq!(result["registered"], 0);
    assert_eq!(result["skipped"], 1);
    assert_eq!(
        f.db.settings(OUTPUTS_KEY).await.unwrap(),
        (revision, snapshot)
    );
    let damaged =
        f.db.replace_settings(OUTPUTS_KEY, revision, json!({"items":"invalid"}))
            .await
            .unwrap();
    post(&f, still(), StatusCode::CONFLICT).await;
    assert_eq!(f.db.settings(OUTPUTS_KEY).await.unwrap(), damaged);
}

#[tokio::test]
async fn lost_completion_evidence_invalidates_both_replay_and_reread() {
    let f = Fixture::new().await;
    f.session("chat", "artist", OLD).await;
    ready(&f, RUN, None, "2025-01-02T00:00:00Z").await;
    let accepted = post(&f, still(), StatusCode::OK).await;
    assert_eq!(accepted["registered"], 1);
    let id = locator(&f.get(ITEMS).await["items"][0]);
    let before = f.db.settings(OUTPUTS_KEY).await.unwrap();
    let db = rusqlite::Connection::open(f.dir.path().join("state.db")).unwrap();
    assert_eq!(
        db.execute(
            "UPDATE events SET data_json='{}' WHERE id='evt_msg_run_result_assistant'",
            []
        )
        .unwrap(),
        1
    );
    drop(db);
    post(&f, still(), StatusCode::CONFLICT).await;
    f.missing(&id).await;
    assert_eq!(f.get(ITEMS).await["count"], 0);
    assert_eq!(before, f.db.settings(OUTPUTS_KEY).await.unwrap());
}

#[tokio::test]
async fn archive_between_preflight_and_the_write_reservation_is_not_ignored() {
    use cuemesh_persist::artifact_catalog::library::registration::{
        Batch, Publication, PublicationStore,
    };
    let f = Fixture::new().await;
    f.session("chat", "artist", OLD).await;
    ready(&f, RUN, None, "2025-01-02T00:00:00Z").await;
    let batch = Batch {
        account: "default".into(),
        session: "chat".into(),
        agent: "artist".into(),
        run: RUN.into(),
        project: None,
        project_id: None,
        threads_revision: f.db.settings("session_threads").await.unwrap().0,
        policy_revision: 0,
        outputs: vec![Publication {
            id: "out_fixture".into(),
            path: "/artifacts/new.png".into(),
            title: "new.png".into(),
            kind: cuemesh_core::library::OutputAssetKind::Image,
        }],
    };
    f.meta(json!({"chat":{"archived":true}})).await;
    let actor = Subject::authenticated(&Principal::local_owner()).unwrap();
    let result = actor.scope(f.db.register_publications(batch)).await;
    assert!(matches!(
        result,
        Err(cuemesh_persist::PersistError::StaleRevision)
    ));
    assert_eq!(f.db.settings(OUTPUTS_KEY).await.unwrap().0, 0);
}

#[tokio::test]
async fn legacy_project_separators_do_not_create_duplicates_or_displace_manual_titles() {
    let f = Fixture::new().await;
    f.session("chat", "artist", OLD).await;
    let project = fs::canonicalize(f.dir.path())
        .unwrap()
        .to_string_lossy()
        .trim_start_matches(r"\\?\")
        .to_owned();
    f.meta(json!({"chat":{"project_dir":project}})).await;
    ready(&f, RUN, Some(&project), "2025-01-02T00:00:00Z").await;
    f.output(
        "chat",
        json!({"path":r"renders\hero.png","title":"Approved hero"}),
    )
    .await;
    f.output(
        "chat",
        json!({"path":format!("{}/reports/summary.pdf",project.replace('\\',"/")),
        "title":"Reviewed report"}),
    )
    .await;
    let before = f.db.settings(OUTPUTS_KEY).await.unwrap();
    let mut input = payload(
        RUN,
        json!([
            {"path":"renders/hero.png","kind":"image"},
            {"path":"reports/summary.pdf","kind":"document"}
        ]),
    );
    input["project"] = json!(project);
    let response = post(&f, input, StatusCode::OK).await;
    assert_eq!(response["registered"], 2);
    assert_eq!(response["skipped"], 0);
    assert_eq!(f.db.settings(OUTPUTS_KEY).await.unwrap(), before);
    assert_eq!(
        f.get(&format!("{ITEMS}?kind=image")).await["items"][0]["title"],
        "Approved hero"
    );
    assert_eq!(
        f.get(&format!("{ITEMS}?kind=document")).await["items"][0]["title"],
        "Reviewed report"
    );
}
