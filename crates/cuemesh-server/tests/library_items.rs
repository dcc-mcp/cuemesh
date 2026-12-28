//! Offline Library contract. Use the real auth middleware, SQLite stores,
//! registration route and workspace catalog, with no running runtime or host.
use axum::{
    body::{to_bytes, Body},
    http::{header, Method, Request, StatusCode},
    Router,
};
use cuemesh_core::{Directory, MessageRecord, SessionRecord};
use cuemesh_manifest::ManifestSet;
use cuemesh_persist::{SqliteStore, Store};
use cuemesh_server::{router, AppState};
use serde_json::{json, Value};
use std::{collections::HashSet, fs, path::Path, sync::Arc};
use tempfile::TempDir;
use tower::ServiceExt;

#[path = "library_items/registration.rs"]
mod registration;

const OWNER: &str = "fixture-owner-credential";
const ITEMS: &str = "/api/v1/library/items";
const OLD: &str = "2023-12-01T00:00:00Z";

struct Fixture {
    app: Router,
    db: Arc<SqliteStore>,
    dir: TempDir,
}

impl Fixture {
    async fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(SqliteStore::open(&dir.path().join("state.db")).unwrap());
        db.migrate().await.unwrap();
        let app = Self::open(dir.path(), db.clone(), Some(OWNER));
        Self { app, db, dir }
    }

    fn open(root: &Path, db: Arc<SqliteStore>, token: Option<&str>) -> Router {
        let set = ManifestSet {
            team: Default::default(),
            files: vec![],
        };
        let state = AppState::new(
            Directory::new(set),
            db,
            "local",
            "127.0.0.1:0",
            token.map(str::to_owned),
        )
        .unwrap()
        .with_personal_directory(root.join("personal"))
        .with_artifact_directory(root.join("artifacts"))
        .with_accounts_directory(root.join("accounts"))
        .with_runtimes_directory(root.join("runtimes"));
        router(state)
    }

    async fn session(&self, id: &str, agent: &str, timestamp: &str) {
        self.db
            .upsert_session(&SessionRecord {
                id: id.into(),
                agent_id: agent.into(),
                status: "open".into(),
                created_at: timestamp.into(),
                updated_at: timestamp.into(),
                closed_at: None,
            })
            .await
            .unwrap();
    }

    async fn output(&self, session: &str, data: Value) -> Value {
        let path = format!("/api/v1/sessions/{session}/outputs");
        request(
            &self.app,
            Method::POST,
            &path,
            Some(OWNER),
            Some(data),
            StatusCode::CREATED,
        )
        .await["output"]
            .clone()
    }

    async fn publish(&self, data: Value) -> Value {
        publish(&self.app, OWNER, data).await
    }

    async fn get(&self, path: &str) -> Value {
        get(&self.app, path, OWNER, StatusCode::OK).await
    }

    async fn missing(&self, path: &str) {
        let body = get(&self.app, path, OWNER, StatusCode::NOT_FOUND).await;
        assert_eq!(body, json!({"error":"resource not found: library item"}));
    }

    async fn meta(&self, patch: Value) {
        let (rev, _) = self.db.settings("session_threads").await.unwrap();
        self.db
            .merge_settings("session_threads", rev, patch)
            .await
            .unwrap();
    }
}

async fn request(
    app: &Router,
    method: Method,
    path: &str,
    auth: Option<&str>,
    data: Option<Value>,
    expected: StatusCode,
) -> Value {
    let mut request = Request::builder().method(method).uri(path);
    if let Some(token) = auth {
        request = request.header(header::AUTHORIZATION, format!("Bearer {token}"));
    }
    let body = match data {
        Some(data) => {
            request = request.header(header::CONTENT_TYPE, "application/json");
            Body::from(data.to_string())
        }
        None => Body::empty(),
    };
    let response = app
        .clone()
        .oneshot(request.body(body).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), expected, "{path}");
    if expected.is_success() && path.starts_with(ITEMS) {
        assert_eq!(
            response.headers()[header::CACHE_CONTROL],
            "private, no-store"
        );
    }
    let bytes = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    serde_json::from_slice(&bytes).unwrap_or(Value::Null)
}

async fn get(app: &Router, path: &str, token: &str, status: StatusCode) -> Value {
    request(app, Method::GET, path, Some(token), None, status).await
}

async fn publish(app: &Router, token: &str, mut data: Value) -> Value {
    data["html"] = json!("<html>private-html</html>");
    request(
        app,
        Method::POST,
        "/api/v1/artifacts",
        Some(token),
        Some(data),
        StatusCode::CREATED,
    )
    .await
}

fn locator(item: &Value) -> String {
    format!("{ITEMS}/{}", item["id"].as_str().unwrap())
}

#[tokio::test]
async fn credentials_isolate_colliding_ids_and_revocation_invalidates_old_handles() {
    let f = Fixture::new().await;
    request(
        &f.app,
        Method::GET,
        ITEMS,
        None,
        None,
        StatusCode::UNAUTHORIZED,
    )
    .await;
    let anonymous = Fixture::open(f.dir.path(), f.db.clone(), None);
    request(
        &anonymous,
        Method::GET,
        ITEMS,
        None,
        None,
        StatusCode::FORBIDDEN,
    )
    .await;
    for bad in [
        "account_id=other",
        "limit=101",
        "limit=0",
        "offset=-1",
        "kind=unknown",
        "session_id=",
        "session_id=a&session_id=b",
        "access_token=private-value",
    ] {
        let response = get(
            &f.app,
            &format!("{ITEMS}?{bad}"),
            OWNER,
            StatusCode::BAD_REQUEST,
        )
        .await;
        assert!(!response.to_string().contains("private-value"));
    }
    let account = request(
        &f.app,
        Method::POST,
        "/api/v1/accounts",
        Some(OWNER),
        Some(json!({"id":"studio"})),
        StatusCode::CREATED,
    )
    .await;
    let token = account["token"].as_str().unwrap();
    let mut locators = Vec::new();
    for (auth, title) in [(OWNER, "Owner report"), (token, "Studio report")] {
        publish(&f.app, auth, json!({"id":"same","title":title})).await;
        let page = get(&f.app, ITEMS, auth, StatusCode::OK).await;
        assert_eq!(page["count"], 1);
        assert_eq!(page["items"][0]["title"], title);
        assert_eq!(
            page["items"][0]["account_id"],
            if auth == OWNER { "default" } else { "studio" }
        );
        locators.push(locator(&page["items"][0]));
    }
    assert_ne!(locators[0], locators[1]);
    f.missing(&locators[1]).await;
    get(&f.app, &locators[0], token, StatusCode::NOT_FOUND).await;
    f.missing(&format!("{ITEMS}/same")).await;
    request(
        &f.app,
        Method::DELETE,
        "/api/v1/accounts/studio",
        Some(OWNER),
        None,
        StatusCode::OK,
    )
    .await;
    get(&f.app, &locators[1], token, StatusCode::UNAUTHORIZED).await;
    assert_eq!(f.get(&locators[0]).await["item"]["title"], "Owner report");
}

#[tokio::test]
async fn old_registrations_reopen_after_restart_without_exposing_message_or_output_payloads() {
    let f = Fixture::new().await;
    f.session("old", "artist", OLD).await;
    for (id, role) in [("input", "user"), ("answer", "assistant")] {
        f.db.append_message(&MessageRecord {
            id: id.into(),
            session_id: "old".into(),
            role: role.into(),
            seq: 0,
            content:
                "private-message /artifacts/unregistered.png https://invalid.example/other.jpg"
                    .into(),
            created_at: OLD.into(),
            context: Some(json!({"thought":"private-reasoning"})),
        })
        .await
        .unwrap();
    }
    let registered = f.output("old", json!({
        "title":"Éclair Turntable", "path":"/artifacts/render.mp4", "message_id":"answer",
        "parent_session_id":"forged-parent","agent_id":"artist","size_bytes":42,
        "preview_url":"https://invalid.example/?token=private-preview","snippet":"private-snippet",
        "session_title":"private-session", "metadata":{"prompt":"private-prompt","artifact_id":"foreign"}
    })).await;
    for n in 0..45 {
        f.session(&format!("new{n}"), "artist", "2026-01-01T00:00:00Z")
            .await;
    }
    let list = f
        .get(&format!(
            "{ITEMS}?q=%C3%A9cLaiR&kind=video&agent_id=artist&session_id=old"
        ))
        .await;
    assert_eq!(list["count"], 1);
    let item = &list["items"][0];
    assert_eq!(item["source"], "output");
    assert_eq!(item["message_id"], "answer");
    assert_eq!(item["turn_index"], 1);
    assert_eq!(item["size_bytes"], 42);
    assert_eq!(item["path"], "/artifacts/render.mp4");
    assert_ne!(item["id"], registered["id"]);
    for denied in [
        "private-",
        "unregistered",
        "forged-parent",
        "foreign",
        "invalid.example",
        "snippet",
        "metadata",
    ] {
        assert!(!list.to_string().contains(denied));
    }
    let path = locator(item);
    let db = Arc::new(SqliteStore::open(&f.dir.path().join("state.db")).unwrap());
    let restarted = Fixture::open(f.dir.path(), db, Some(OWNER));
    assert_eq!(
        get(&restarted, &path, OWNER, StatusCode::OK).await["item"],
        *item
    );
    for filter in [
        "q=private",
        "q=unregistered",
        "kind=image",
        "session_id=new1",
        "agent_id=other",
    ] {
        assert_eq!(f.get(&format!("{ITEMS}?{filter}")).await["count"], 0);
        f.missing(&format!("{path}?{filter}")).await;
    }
    f.meta(json!({"old":{"hidden":true}})).await;
    f.missing(&path).await;
    assert_eq!(f.get(ITEMS).await["count"], 0);
    f.meta(json!({"old":{"hidden":false}})).await;
    f.db.merge_settings(
        "session_policy:old",
        0,
        json!({"policy":{
            "revision":1,"account_id":"default","session_id":"old","provider":"generic-acp",
            "sync_state":"revoked","proven_callable":false,"revoked":true,"updated_at":OLD
        }}),
    )
    .await
    .unwrap();
    f.missing(&path).await;
    assert_eq!(f.get(ITEMS).await["count"], 0);
}

#[tokio::test]
async fn exact_project_worktree_and_session_grants_precede_search_and_deduplication() {
    let f = Fixture::new().await;
    let path = |name: &str| {
        let dir = f.dir.path().join(name);
        fs::create_dir(&dir).unwrap();
        fs::canonicalize(dir)
            .unwrap()
            .to_string_lossy()
            .trim_start_matches(r"\\?\")
            .to_owned()
    };
    let base = path("base");
    let worktree = path("worktree");
    let other = path("worktree-other");
    for session in ["first", "second", "hidden"] {
        f.session(session, "artist", OLD).await;
    }
    f.meta(json!({
        "first":{"project_dir":base,"worktree_path":worktree},
        "second":{"project_dir":other},
        "hidden":{"project_dir":worktree,"private":true}
    }))
    .await;
    let absolute = |dir: &str| Path::new(dir).join("renders").join("HERO.zip");
    f.output("first", json!({"title":"Hero", "path":absolute(&worktree)}))
        .await;
    f.output("second", json!({"title":"Second", "path":absolute(&other)}))
        .await;
    f.output(
        "hidden",
        json!({"title":"Invisible", "path":absolute(&worktree)}),
    )
    .await;
    f.output(
        "first",
        json!({"title":"Cross-root", "path":absolute(&other)}),
    )
    .await;
    let filter = |dir: &str| {
        let mut url = reqwest::Url::parse("http://localhost/").unwrap();
        url.query_pairs_mut().append_pair("project", dir);
        url.query().unwrap().to_owned()
    };
    let first = f
        .get(&format!("{ITEMS}?{}&kind=archive", filter(&worktree)))
        .await;
    assert_eq!(first["count"], 1);
    let item = &first["items"][0];
    assert_eq!(item["session_id"], "first");
    assert_eq!(item["project"], worktree);
    assert_eq!(item["path"], "renders/HERO.zip");
    let project = item["project_id"].as_str().unwrap();
    let handle = locator(item);
    assert_eq!(
        f.get(&format!("{ITEMS}?{}", filter(&base))).await["count"],
        0
    );
    assert_eq!(
        f.get(&format!("{ITEMS}?{}", filter(&other))).await["count"],
        1
    );
    f.missing(&format!("{handle}?{}", filter(&other))).await;
    f.missing(&format!("{handle}?session_id=second")).await;
    f.output(
        "first",
        json!({"title":"Hero", "path":"renders/HERO.zip","metadata":{"project_id":project}}),
    )
    .await;
    assert_eq!(f.get(&format!("{ITEMS}?kind=archive")).await["count"], 2);
    f.publish(
        json!({"id":"verified","project_id":project,"author_agent":"artist","title":"Review"}),
    )
    .await;
    f.publish(json!({"id":"unbound","project_id":"proj-0000000000000000","author_agent":"artist"}))
        .await;
    f.publish(json!({"id":"wrongagent","project_id":project,"author_agent":"other"}))
        .await;
    let query = format!("{ITEMS}?kind=space&project_id={project}");
    let spaces = f.get(&query).await;
    assert_eq!(spaces["count"], 1);
    assert_eq!(spaces["items"][0]["artifact_id"], "verified");
    assert!(spaces["items"][0].get("session_id").is_none());
    assert_eq!(
        f.get(&format!("{query}&session_id=first")).await["count"],
        0
    );
    assert_eq!(
        f.get(&format!("{ITEMS}?project_id=proj-0000000000000000"))
            .await["count"],
        0
    );
    let project_handle = locator(&spaces["items"][0]);
    f.meta(json!({"first":{"worktree_path":base}})).await;
    f.missing(&project_handle).await;
    f.missing(&handle).await;
    assert_eq!(f.get(&query).await["count"], 0);
    assert_eq!(
        f.get(&format!("{ITEMS}?q=Hero&session_id=first")).await["count"],
        0
    );
}

#[tokio::test]
async fn paths_secrets_private_records_and_forged_ownership_never_enter_the_index() {
    let f = Fixture::new().await;
    f.session("public", "artist", OLD).await;
    for session in ["deleted", "hidden", "private", "archived", "wrong-account"] {
        f.session(session, "artist", OLD).await;
        f.output(
            session,
            json!({"title":"Blocked","path":"/artifacts/blocked.png"}),
        )
        .await;
    }
    f.meta(
        json!({"deleted":{"deleted":true},"hidden":{"hidden":"no"},"private":{"private":true},
        "archived":{"archived":true},"wrong-account":{"account_id":"foreign"}}),
    )
    .await;
    let aiza_path = format!("/artifacts/{}{}.png", "AIza", "0".repeat(16));
    let akia_path = format!("/artifacts/{}{}_final.png", "AKIA", "0".repeat(16));
    for path in [
        "../private.pdf",
        "file:///tmp/private.png",
        "https://invalid.example/a.pdf",
        "//invalid.example/a.pdf",
        "/artifacts/../file.pdf",
        "/artifacts/private%2fpath.zip",
        "/artifacts/.env.txt",
        "/artifacts/CON.png",
        "/artifacts/clip.mp4?token=private",
        "/artifacts/clip.mp4#private",
        "/artifacts/credentials.json",
        "/artifacts/a.exe",
        "/artifacts/dir\\unsafe.png",
        "/artifacts/gho_example.png",
        "/artifacts/ghu_example.png",
        "/artifacts/ghs_example.png",
        "/artifacts/xoxp-example.png",
        "/artifacts/xoxa-example.png",
        aiza_path.as_str(),
        akia_path.as_str(),
        "C:\\tmp\\bad.jpg",
        "/a/unknown/",
        "local.pdf",
    ] {
        f.output("public", json!({"title":"Blocked", "path":path}))
            .await;
    }
    f.output(
        "public",
        json!({"title":"Slovakia","path":"/artifacts/slovakia.png"}),
    )
    .await;
    f.output(
        "public",
        json!({"title":"Aizawa","path":"/artifacts/Aizawa.png"}),
    )
    .await;
    f.output(
        "public",
        json!({"title":"Blocked","path":"/artifacts/agent.pdf","agent_id":"other"}),
    )
    .await;
    f.output(
        "missing",
        json!({"title":"Blocked","path":"/artifacts/missing.pdf"}),
    )
    .await;
    f.output("public", json!({"title":"token=private","path":"/artifacts/final.pdf",
        "agent_id":"artist","message_id":"unverified","preview_url":"https://invalid.example/preview"})).await;
    f.publish(
        json!({"id":"safe","title":OWNER,"description":"private","job_id":"public",
        "capabilities":{"private":{}}}),
    )
    .await;
    let page = f.get(ITEMS).await;
    assert_eq!(page["count"], 4);
    let titles: Vec<&str> = page["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|i| i["title"].as_str().unwrap())
        .collect();
    assert!(titles.contains(&"Slovakia"));
    assert!(titles.contains(&"Aizawa"));
    assert!(titles.contains(&"final.pdf"));
    assert!(titles.contains(&"Interactive Artifact"));
    assert!(page["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|i| i["title"] == "final.pdf")
        .unwrap()
        .get("message_id")
        .is_none());
    assert!(page["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|i| i["title"] == "Interactive Artifact")
        .unwrap()
        .get("session_id")
        .is_none());
    for marker in [
        "Blocked",
        "private",
        OWNER,
        "invalid.example",
        "unverified",
        "capabilities",
        "description",
    ] {
        assert!(!page.to_string().contains(marker));
    }
    assert_eq!(f.get(&format!("{ITEMS}?q=private")).await["count"], 0);
}

#[tokio::test]
async fn registered_space_aliases_have_one_head_and_use_existing_management_routes() {
    let f = Fixture::new().await;
    f.session("s", "artist", OLD).await;
    f.publish(json!({"id":"review","title":"First version","author_agent":"artist"}))
        .await;
    for alias in [
        "/a/review/",
        "artifact://review",
        "/api/v1/artifacts/review",
    ] {
        f.output("s", json!({"path":alias,"title":"Alias","kind":"space"}))
            .await;
    }
    f.output("s", json!({"title":"Script","path":"/artifacts/scale.py"}))
        .await;
    let first = f.get(&format!("{ITEMS}?limit=1")).await;
    assert_eq!(first["items"][0]["kind"], "code");
    assert_eq!(first["has_more"], true);
    let second = f
        .get(&format!("{ITEMS}?limit=1&offset={}", first["next_offset"]))
        .await;
    assert_eq!(second["has_more"], false);
    assert_eq!(second["next_offset"], Value::Null);
    let item = &second["items"][0];
    assert_eq!(item["source"], "artifact");
    assert_eq!(item["session_id"], "s");
    assert_eq!(item["version"], 1);
    let handle = locator(item);
    f.publish(json!({"id":"review","title":"Revised version","version":1}))
        .await;
    let reopened = f.get(&format!("{handle}?agent_id=artist")).await;
    assert_eq!(reopened["item"]["version"], 2);
    assert_eq!(reopened["item"]["title"], "Revised version");
    f.missing(&format!("{handle}?session_id=unknown")).await;
    assert_eq!(
        f.get(&format!("{ITEMS}?kind=space&session_id=s")).await["count"],
        1
    );
    f.meta(json!({"s":{"archived":true}})).await;
    f.missing(&handle).await;
    assert_eq!(f.get(&format!("{ITEMS}?session_id=s")).await["count"], 0);
    f.meta(json!({"s":{"archived":false}})).await;
    request(
        &f.app,
        Method::DELETE,
        "/api/v1/artifacts/review",
        Some(OWNER),
        None,
        StatusCode::OK,
    )
    .await;
    f.missing(&handle).await;
    assert_eq!(f.get(&format!("{ITEMS}?kind=space")).await["count"], 0);
}

#[tokio::test]
async fn catalog_search_and_direct_read_cross_legacy_and_discovery_windows() {
    let f = Fixture::new().await;
    f.publish(json!({"id":"oldest","title":"Needle","author_agent":"artist"}))
        .await;
    let handle = locator(&f.get(ITEMS).await["items"][0]);
    // One real publication, then a deterministic tie-heavy fixture without
    // hundreds of blob uploads. Each version row is copied from the real head.
    let db = rusqlite::Connection::open(f.dir.path().join("artifacts/artifacts.sqlite3")).unwrap();
    db.execute_batch(
        "BEGIN;
         UPDATE artifacts SET updated_at='2020-01-01T00:00:00Z' WHERE id='oldest';
         WITH RECURSIVE ids(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM ids WHERE n<520)
         INSERT INTO artifacts(id,head_version,title,author_agent,created_at,updated_at)
         SELECT 'card_'||n,1,'Card','artist','2025-01-01T00:00:00Z','2025-01-01T00:00:00Z' FROM ids;
         INSERT INTO artifact_versions(id,version,title,capabilities_json,files_json,created_at)
         SELECT a.id,1,a.title,v.capabilities_json,v.files_json,a.created_at
           FROM artifacts a JOIN artifact_versions v ON v.id='oldest' WHERE a.id!='oldest';
         COMMIT;",
    )
    .unwrap();
    drop(db);
    let first = f.get(&format!("{ITEMS}?q=NEEDLE")).await;
    assert_eq!(first["count"], 0);
    assert_eq!(first["has_more"], true);
    let second = f
        .get(&format!("{ITEMS}?q=needle&offset={}", first["next_offset"]))
        .await;
    assert_eq!(second["count"], 1);
    assert_eq!(second["has_more"], false);
    assert_eq!(locator(&second["items"][0]), handle);
    assert_eq!(f.get(&handle).await["item"], second["items"][0]);
    let mut ids = HashSet::new();
    let mut offset = 0;
    loop {
        let page = f
            .get(&format!("{ITEMS}?kind=space&limit=73&offset={offset}"))
            .await;
        assert_eq!(page["partial"], false);
        assert_eq!(page["truncated"], false);
        for item in page["items"].as_array().unwrap() {
            assert!(ids.insert(locator(item)));
        }
        let Some(next) = page["next_offset"].as_u64() else {
            break;
        };
        assert!(next > offset && next <= 521);
        offset = next;
    }
    assert_eq!(ids.len(), 521);
}

#[tokio::test]
async fn malformed_and_retention_limited_sources_are_explicit_without_losing_good_rows() {
    let f = Fixture::new().await;
    f.session("s", "artist", OLD).await;
    let row = f
        .output("s", json!({"title":"Final","path":"/artifacts/final.png"}))
        .await;
    let mut rows = vec![row; 799];
    rows.push(json!({"snippet":"private"}));
    let key = "library:v1:outputs";
    let (rev, _) = f.db.settings(key).await.unwrap();
    let (rev, _) =
        f.db.replace_settings(key, rev, json!({"items":rows}))
            .await
            .unwrap();
    let page = f.get(ITEMS).await;
    assert_eq!(page["count"], 1);
    assert_eq!(page["partial"], true);
    assert_eq!(page["truncated"], true);
    assert_eq!(page["has_more"], false);
    f.publish(json!({"id":"kept"})).await;
    f.db.replace_settings(key, rev, json!(["not an output registry"]))
        .await
        .unwrap();
    let page = f.get(ITEMS).await;
    assert_eq!(page["partial"], true);
    assert_eq!(page["count"], 1);
    assert_eq!(page["items"][0]["artifact_id"], "kept");
    get(
        &f.app,
        &format!("{ITEMS}/o_{}", "0".repeat(64)),
        OWNER,
        StatusCode::SERVICE_UNAVAILABLE,
    )
    .await;
}

#[tokio::test]
async fn identical_registration_records_are_isolated_and_tool_archives_are_never_sources() {
    use cuemesh_server::artifacts::{store::ArtifactStore, types::PublishArtifactRequest};

    let f = Fixture::new().await;
    f.session("shared", "artist", OLD).await;
    let row = f
        .output(
            "shared",
            json!({"title":"Brief","path":"/artifacts/brief.pdf"}),
        )
        .await;
    let logs = ArtifactStore::open(f.dir.path().join("artifacts/tool-outputs")).unwrap();
    logs.publish(
        PublishArtifactRequest {
            id: Some("hidden_log".into()),
            title: Some("private-tool".into()),
            html: Some("<p>private-tool</p>".into()),
            ..Default::default()
        },
        "http://localhost",
    )
    .unwrap();
    let owner = f.get(ITEMS).await;
    assert_eq!(owner["count"], 1);
    let account = request(
        &f.app,
        Method::POST,
        "/api/v1/accounts",
        Some(OWNER),
        Some(json!({"id":"tenant"})),
        StatusCode::CREATED,
    )
    .await;
    let token = account["token"].as_str().unwrap();
    assert_eq!(get(&f.app, ITEMS, token, StatusCode::OK).await["count"], 0);
    let isolated = SqliteStore::open(&f.dir.path().join("accounts/tenant/cuemesh.db")).unwrap();
    let session = f.db.get_session("shared").await.unwrap().unwrap();
    isolated.upsert_session(&session).await.unwrap();
    isolated
        .merge_settings("library:v1:outputs", 0, json!({"items":[row]}))
        .await
        .unwrap();
    let tenant = get(&f.app, ITEMS, token, StatusCode::OK).await;
    assert_eq!(tenant["count"], 1);
    assert_eq!(tenant["items"][0]["account_id"], "tenant");
    let owner_handle = locator(&owner["items"][0]);
    let tenant_handle = locator(&tenant["items"][0]);
    assert_ne!(owner_handle, tenant_handle);
    f.missing(&tenant_handle).await;
    get(&f.app, &owner_handle, token, StatusCode::NOT_FOUND).await;
    assert_eq!(f.get(&format!("{ITEMS}?q=private-tool")).await["count"], 0);
}

#[tokio::test]
async fn parent_and_message_hints_need_verified_links_and_cannot_expand_a_thread_filter() {
    let f = Fixture::new().await;
    for (id, agent) in [("parent", "lead"), ("child", "artist")] {
        f.session(id, agent, OLD).await;
    }
    f.db.append_message(&MessageRecord {
        id: "private_input".into(),
        session_id: "child".into(),
        role: "user".into(),
        content: "private instruction".into(),
        context: None,
        seq: 0,
        created_at: OLD.into(),
    })
    .await
    .unwrap();
    f.output(
        "child",
        json!({"title":"Still","path":"/artifacts/final.jpg",
        "parent_session_id":"parent","message_id":"private_input","turn_index":0}),
    )
    .await;
    let before = f.get(ITEMS).await;
    let item = &before["items"][0];
    assert!(item.get("parent_session_id").is_none());
    assert!(item.get("message_id").is_none());
    assert!(item.get("turn_index").is_none());
    f.db.merge_settings(
        "session:child:subagent",
        0,
        json!({"parent_session_id":"parent","proposal_id":"task"}),
    )
    .await
    .unwrap();
    f.db.merge_settings(
        "session:parent:subagents",
        0,
        json!({"children":[
            {"session_id":"child","agent_id":"artist","proposal_id":"task"}
        ]}),
    )
    .await
    .unwrap();
    let handle = locator(item);
    assert_eq!(f.get(&handle).await["item"]["parent_session_id"], "parent");
    assert_eq!(
        f.get(&format!("{ITEMS}?session_id=parent")).await["count"],
        0
    );
    f.missing(&format!("{handle}?agent_id=lead")).await;
    f.meta(json!({"parent":{"deleted":true}})).await;
    assert!(f.get(&handle).await["item"]
        .get("parent_session_id")
        .is_none());
}
