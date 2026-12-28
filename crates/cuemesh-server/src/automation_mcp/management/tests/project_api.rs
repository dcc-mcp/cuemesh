use super::*;
use std::path::Path as FsPath;

#[tokio::test]
async fn desktop_and_agent_publish_one_identity_without_selecting_or_launching() {
    let f = Fixture::new().await;
    let initial = f.http(PROJECTS, Value::Null, StatusCode::OK).await;
    assert_eq!(
        initial,
        json!({"projects":[],"can_create":true,"next_offset":null})
    );
    let desktop = f
        .http(PROJECTS, json!({"name":" Lighting "}), StatusCode::CREATED)
        .await;
    let project = &desktop["project"];
    let path = FsPath::new(project["path"].as_str().unwrap());
    let workspace = workspace_root(&f.state, "buddy");
    assert!(path.is_absolute());
    assert_eq!(
        path.canonicalize().unwrap(),
        workspace.join("projects/lighting").canonicalize().unwrap()
    );
    assert_eq!(fs::read_dir(path).unwrap().count(), 0);
    assert_eq!(project["id"], local_project_id(path.to_str().unwrap()));
    assert_eq!(project["title"], "Lighting");
    assert!(chrono::DateTime::parse_from_rfc3339(project["created_at"].as_str().unwrap()).is_ok());
    assert_eq!(desktop["created"], true);
    assert_eq!(desktop["reused"], false);
    assert!(f.state.store.list_sessions().await.unwrap().is_empty());
    let scope = f.lead().await;
    let list = call(&scope, "list_projects", json!({}), false).await;
    assert_eq!(list["projects"][0]["id"], project["id"]);
    assert_eq!(list["projects"][0]["created_at"], project["created_at"]);
    assert!(list["activeProjectId"].is_null());
    let retry = call(&scope, "create_project", json!({"name":"Lighting"}), false).await;
    assert_eq!(retry["reused"], true);
    assert_eq!(retry["project"]["path"], project["path"]);
    let agent = call(&scope, "create_project", json!({"name":"Layout"}), false).await;
    let again = f
        .http(PROJECTS, json!({"name":"Layout"}), StatusCode::OK)
        .await;
    assert_eq!(again["project"]["id"], agent["project"]["id"]);
    assert_eq!(
        again["project"]["created_at"],
        agent["project"]["created_at"]
    );
    assert_eq!(again["created"], false);
    assert_eq!(again["reused"], true);
    let first = f
        .http(&format!("{PROJECTS}?limit=1"), Value::Null, StatusCode::OK)
        .await;
    assert_eq!(first["projects"], json!([project]));
    assert_eq!(first["next_offset"], 1);
    let next = f
        .http(
            &format!("{PROJECTS}?limit=1&offset=1"),
            Value::Null,
            StatusCode::OK,
        )
        .await;
    assert_eq!(next["projects"], json!([again["project"]]));
    assert!(next["next_offset"].is_null());
    let page = call(
        &scope,
        "list_projects",
        json!({"limit":1,"offset":1}),
        false,
    )
    .await;
    assert_eq!(page["projects"][0]["id"], agent["project"]["id"]);
    assert_eq!(page["projects"].as_array().unwrap().len(), 1);
    call(&scope, "select_project", json!({"id":project["id"]}), false).await;
    assert_eq!(
        active_project_dir_for_agent(&f.state, "buddy")
            .await
            .unwrap()
            .as_deref(),
        path.to_str()
    );
    assert_eq!(f.state.store.list_tasks().await.unwrap().len(), 1);
}

#[tokio::test]
async fn exact_collision_and_concurrent_retry_never_overwrite_or_attach() {
    let f = Fixture::new().await;
    let scope = f.lead().await;
    let (response, agent) = tokio::join!(
        request_post(&f.app, json!({"name":"My App"})),
        call(&scope, "create_project", json!({"name":"My App"}), false)
    );
    assert_eq!(response.1["project"]["id"], agent["project"]["id"]);
    assert_ne!(response.1["created"], agent["created"]);
    assert_eq!(
        response.0 == StatusCode::CREATED,
        response.1["created"] == true
    );
    f.http(PROJECTS, json!({"name":"My-App"}), StatusCode::CONFLICT)
        .await;
    let root = workspace_root(&f.state, "buddy");
    let occupied = root.join("projects/occupied");
    fs::create_dir(&occupied).unwrap();
    fs::write(occupied.join("keep"), "untouched").unwrap();
    f.http(PROJECTS, json!({"name":"Occupied"}), StatusCode::CONFLICT)
        .await;
    assert_eq!(
        fs::read_to_string(occupied.join("keep")).unwrap(),
        "untouched"
    );
    assert_eq!(load_projects_store(&root).unwrap().projects.len(), 1);
    let registry = projects_store_path(&root);
    fs::write(&registry, "{broken").unwrap();
    f.http(
        PROJECTS,
        json!({"name":"Rejected"}),
        StatusCode::BAD_REQUEST,
    )
    .await;
    assert_eq!(fs::read_to_string(registry).unwrap(), "{broken");
    assert!(!root.join("projects/rejected").exists());
}

async fn request_post(app: &Router, input: Value) -> (StatusCode, Value) {
    let response = app
        .clone()
        .oneshot(
            Request::post(PROJECTS)
                .header("x-cuemesh-token", OWNER)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(input.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    assert!(matches!(status, StatusCode::OK | StatusCode::CREATED));
    (
        status,
        serde_json::from_slice(&to_bytes(response.into_body(), 4096).await.unwrap()).unwrap(),
    )
}

#[tokio::test]
async fn private_routes_reject_nonowners_remote_and_other_actors() {
    let f = Fixture::new().await;
    let (_, account) = f
        .state
        .accounts
        .create_account("team", None, Default::default(), false)
        .unwrap();
    let browser = cookie(&f.app).await;
    let mut remote = f.state.clone();
    remote.mode = "remote".into();
    let mut anonymous = f.state.clone();
    anonymous.token = None;
    for body in [Value::Null, json!({"name":"Denied"})] {
        for credential in [None, Some("wrong"), Some(account.as_str())] {
            request(
                &f.app,
                PROJECTS,
                credential,
                body.clone(),
                StatusCode::UNAUTHORIZED,
            )
            .await;
        }
        request(
            &f.app,
            PROJECTS,
            Some(&browser),
            body.clone(),
            StatusCode::FORBIDDEN,
        )
        .await;
        request(
            &router(anonymous.clone()),
            PROJECTS,
            None,
            body.clone(),
            StatusCode::FORBIDDEN,
        )
        .await;
        for state in [remote.clone(), f.state.relay_ingress()] {
            request(
                &router(state),
                PROJECTS,
                Some(OWNER),
                body.clone(),
                StatusCode::FORBIDDEN,
            )
            .await;
        }
        for agent in ["unknown", "worker", "bud.dy", "off"] {
            f.http(
                &format!("/api/v1/personal/{agent}/projects"),
                body.clone(),
                StatusCode::FORBIDDEN,
            )
            .await;
        }
    }
    assert!(!workspace_root(&f.state, "buddy").exists());
}

#[tokio::test]
async fn strict_requests_and_live_resource_limits_fail_before_writing() {
    let f = Fixture::new().await;
    for extra in [
        "root",
        "path",
        "agent_id",
        "select",
        "on_collision",
        "workspace",
    ] {
        f.http(
            PROJECTS,
            json!({"name":"Bad",(extra):f.root.path()}),
            StatusCode::UNPROCESSABLE_ENTITY,
        )
        .await;
    }
    for name in [
        " ".to_owned(),
        "../x".into(),
        "a\nb".into(),
        "a".repeat(129),
    ] {
        f.http(PROJECTS, json!({"name":name}), StatusCode::BAD_REQUEST)
            .await;
    }
    for query in ["limit=0", "limit=101", "offset=-1", "agent_id=other"] {
        f.http(
            &format!("{PROJECTS}?{query}"),
            Value::Null,
            StatusCode::BAD_REQUEST,
        )
        .await;
    }
    f.policy(json!({"mcp_servers":{"cuemesh_automation":"read_only"}}));
    let list = f.http(PROJECTS, Value::Null, StatusCode::OK).await;
    assert_eq!(list["can_create"], false);
    f.http(PROJECTS, json!({"name":"Denied"}), StatusCode::FORBIDDEN)
        .await;
    f.policy(json!({"runtimes":{"buddy":"disabled"}}));
    f.http(PROJECTS, Value::Null, StatusCode::FORBIDDEN).await;
    assert!(!workspace_root(&f.state, "buddy").exists());
}

#[tokio::test]
async fn old_entries_have_no_invented_timestamp_and_stale_paths_are_private() {
    let f = Fixture::new().await;
    let root = workspace_root(&f.state, "buddy");
    fs::create_dir_all(root.join("existing")).unwrap();
    let path = canonical_path_string(&root.join("existing"));
    let id = local_project_id(&path);
    fs::write(projects_store_path(&root), json!({"projects":[
        {"id":id,"name":"Old","kind":"local_workspace","path":path,"source":"attached"},
        {"id":"proj-wrong","name":"Invalid","kind":"local_workspace","path":path,"source":"attached"}
    ]}).to_string()).unwrap();
    let page = f.http(PROJECTS, Value::Null, StatusCode::OK).await;
    assert_eq!(
        page["projects"],
        json!([{"id":id,"title":"Old","path":path,"created_at":null}])
    );
    fs::remove_dir(root.join("existing")).unwrap();
    assert_eq!(
        f.http(PROJECTS, Value::Null, StatusCode::OK).await["projects"],
        json!([])
    );
}

#[tokio::test]
async fn isolated_owner_uses_execution_workspace_and_filters_foreign_registrations() {
    let f = Fixture::new().await;
    f.http(PROJECTS, json!({"name":"Before"}), StatusCode::CREATED)
        .await;
    let isolated = f
        .state
        .clone()
        .with_isolation_root(f.root.path().join("isolation"))
        .unwrap();
    let app = router(isolated.clone());
    let before = request(&app, PROJECTS, Some(OWNER), Value::Null, StatusCode::OK).await;
    assert_eq!(before["projects"], json!([]));
    let result = request(
        &app,
        PROJECTS,
        Some(OWNER),
        json!({"name":"Isolated"}),
        StatusCode::CREATED,
    )
    .await;
    let home = isolated.runtime_home().unwrap().unwrap();
    let project = FsPath::new(result["project"]["path"].as_str().unwrap());
    assert_eq!(
        project.canonicalize().unwrap(),
        home.workspace
            .join("projects/isolated")
            .canonicalize()
            .unwrap()
    );
    let registry = load_projects_store(&workspace_root(&isolated, "buddy")).unwrap();
    assert_eq!(registry.projects.len(), 2);
    assert!(!projects_store_path(&workspace_root(&isolated, "worker")).exists());
}

#[tokio::test]
async fn lock_wait_rechecks_the_live_write_grant() {
    let f = Fixture::new().await;
    let lock = projects_lock().lock().await;
    let pending = f.http(PROJECTS, json!({"name":"Denied"}), StatusCode::FORBIDDEN);
    tokio::pin!(pending);
    assert!(futures_util::poll!(&mut pending).is_pending());
    f.policy(json!({"mcp_servers":{"cuemesh_automation":"read_only"}}));
    drop(lock);
    pending.await;
    assert!(!workspace_root(&f.state, "buddy").exists());
}
