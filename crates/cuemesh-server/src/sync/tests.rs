use super::config::{HubTarget, NodeToken, SyncRuntime};
use super::*;
use axum::body::{to_bytes, Body};
use cuemesh_manifest::ManifestSet;
use cuemesh_persist::SqliteStore;
use sha2::Digest;
use std::ffi::OsString;
use tempfile::TempDir;
use tower::ServiceExt;

const HUB_OWNER: &str = "hub-owner-token";
const NODE_OWNER: &str = "node-owner-token";
const NODE_TOKEN: &str = "cm_node_Q2xS9fd8a6b3e1c47f0a9d2b5c8e7f6a1b4c3d";
const RELAY: &str = "cm_sub_q6cN21b4ee17b1ccd2c861b8dc6e9764e";
const STATUS: &str = "/api/v1/sync/status";
const HELLO: &str = "/api/v1/sync/hub/hello";
const PUSH: &str = "/api/v1/sync/hub/push";
const CHANGES: &str = "/api/v1/sync/hub/changes";

fn os(value: &str) -> Option<OsString> {
    Some(value.into())
}

struct Instance {
    _dir: TempDir,
    state: AppState,
    app: Router,
}

async fn instance(token: Option<&str>, sync: SyncRuntime) -> Instance {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("team.cuemesh.yaml"),
        "apiVersion: cuemesh.dev/v1\nkind: Team\nmetadata: { name: local }\nagents: [{ id: leader, type: generic, entrypoints: { acp: { command: [unused-test-fixture] } } }]\n",
    )
    .unwrap();
    let store = Arc::new(SqliteStore::open_memory().unwrap());
    store.migrate().await.unwrap();
    let mut state = AppState::new(
        Directory::new(ManifestSet::load(dir.path()).unwrap()),
        store,
        "local",
        "127.0.0.1:7474",
        token.map(str::to_owned),
    )
    .unwrap();
    state.sync = sync;
    Instance {
        _dir: dir,
        app: router(state.clone()),
        state,
    }
}

fn hub_runtime(nodes_file: &std::path::Path) -> SyncRuntime {
    SyncRuntime::from_values(Some(nodes_file.into()), None, None, None, None).unwrap()
}

fn node_runtime(addr: SocketAddr) -> SyncRuntime {
    SyncRuntime::from_values(
        None,
        os(&format!("http://{addr}")),
        os(NODE_TOKEN),
        os("100"),
        os("200"),
    )
    .unwrap()
}

fn grant(path: &std::path::Path, node_id: &str) {
    let digest = hex::encode(Sha256::digest(NODE_TOKEN.as_bytes()));
    std::fs::write(
        path,
        json!([{ "node_id": node_id, "token_sha256": digest }]).to_string(),
    )
    .unwrap();
}

async fn call(
    app: &Router,
    method: &str,
    uri: &str,
    headers: &[(&str, &str)],
    doc: Option<&Value>,
) -> (StatusCode, Value) {
    let mut req = Request::builder()
        .uri(uri)
        .method(method)
        .header(header::HOST, "localhost");
    for (name, value) in headers {
        req = req.header(*name, *value);
    }
    let body = match doc {
        Some(doc) => {
            req = req.header(header::CONTENT_TYPE, "application/json");
            Body::from(doc.to_string())
        }
        None => Body::empty(),
    };
    let response = app.clone().oneshot(req.body(body).unwrap()).await.unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 4 << 20).await.unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

fn bearer(token: &str) -> String {
    format!("Bearer {token}")
}

async fn ok(app: &Router, method: &str, uri: &str, token: &str, doc: Option<&Value>) -> Value {
    let auth = bearer(token);
    let (status, body) = call(app, method, uri, &[("authorization", auth.as_str())], doc).await;
    assert!(status.is_success(), "{method} {uri}: {status}: {body}");
    body
}

async fn status(node: &Instance) -> Value {
    ok(&node.app, "GET", STATUS, NODE_OWNER, None).await
}

async fn feed(app: &Router, token: &str, key: &str, title: &str) {
    ok(
        app,
        "POST",
        "/api/v1/feed",
        token,
        Some(&json!({"source":"news","event_key":key,"kind":"note","title":title,"body":"b"})),
    )
    .await;
}

async fn feed_titles(app: &Router, token: &str) -> Vec<String> {
    ok(app, "GET", "/api/v1/feed?limit=100", token, None).await["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["title"].as_str().unwrap_or_default().to_owned())
        .collect()
}

struct Deadline(tokio::time::Instant);

impl Deadline {
    fn new() -> Self {
        Self(tokio::time::Instant::now() + Duration::from_secs(20))
    }
    async fn tick(&self, what: &str) {
        assert!(tokio::time::Instant::now() < self.0, "timed out: {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Wait until pre-existing data has been enqueued, so live writes in a test
/// are captured exactly once.
async fn backfilled(store: &Arc<dyn Store>) {
    let wait = Deadline::new();
    while !store.sync_status().await.unwrap().backfill_done {
        wait.tick("backfill").await;
    }
}

async fn serve_hub(addr: SocketAddr, hub: &Instance) -> tokio::task::JoinHandle<()> {
    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    let app = hub.app.clone();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    })
}

async fn free_addr() -> SocketAddr {
    let probe = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    probe.local_addr().unwrap()
}

#[test]
fn configuration_selects_one_role_and_validates_the_hub_origin() {
    let off = SyncRuntime::from_values(None, None, None, None, None).unwrap();
    assert!(matches!(off.role, config::Role::Off));
    let both = SyncRuntime::from_values(
        os("nodes.json"),
        os("https://hub.example"),
        os(NODE_TOKEN),
        None,
        None,
    );
    assert!(both.is_err());
    assert!(SyncRuntime::from_values(os("n"), None, os(NODE_TOKEN), None, None).is_err());
    assert!(SyncRuntime::from_values(None, os("https://hub.example"), None, None, None).is_err());
    assert!(SyncRuntime::from_values(None, None, os(NODE_TOKEN), None, None).is_err());
    let error = SyncRuntime::from_values(
        None,
        os("https://hub.example"),
        os("cm_node_short"),
        None,
        None,
    )
    .err()
    .unwrap();
    assert!(!error.contains("cm_node_short"));
    assert!(
        SyncRuntime::from_values(None, os("https://h.example"), os(NODE_TOKEN), os("5"), None)
            .is_err()
    );

    for good in [
        ("https://hub.example", "https://hub.example"),
        ("https://hub.example:8443/", "https://hub.example:8443"),
        ("http://127.0.0.1:7474", "http://127.0.0.1:7474"),
        ("http://[::1]:7474/", "http://[::1]:7474"),
    ] {
        assert_eq!(
            HubTarget::parse(good.0).unwrap().origin(),
            good.1,
            "{}",
            good.0
        );
    }
    for bad in [
        "http://hub.example",
        "http://localhost:7474",
        "http://10.0.0.1:7474",
        "ftp://hub.example",
        "https://user:pw@hub.example",
        "https://hub.example/api",
        "https://hub.example/?x=1",
        "https://hub.example/#f",
        "not a url",
    ] {
        assert!(HubTarget::parse(bad).is_err(), "{bad}");
    }
    let token = NodeToken::parse(NODE_TOKEN).unwrap();
    assert!(!format!("{token:?}").contains("Q2xS"));
}

#[tokio::test]
async fn owner_tokens_cannot_use_the_reserved_node_prefix() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("team.cuemesh.yaml"),
        "apiVersion: cuemesh.dev/v1\nkind: Team\nmetadata: { name: local }\nagents: [{ id: leader, type: generic, entrypoints: { acp: { command: [unused-test-fixture] } } }]\n",
    )
    .unwrap();
    let store = Arc::new(SqliteStore::open_memory().unwrap());
    assert!(AppState::new(
        Directory::new(ManifestSet::load(dir.path()).unwrap()),
        store,
        "local",
        "127.0.0.1:7474",
        Some(NODE_TOKEN.into()),
    )
    .is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn node_credentials_reach_only_hub_routes() {
    let files = tempfile::tempdir().unwrap();
    let nodes = files.path().join("nodes.json");
    let node_id = Uuid::new_v4().to_string();
    grant(&nodes, &node_id);
    let hub = instance(Some(HUB_OWNER), hub_runtime(&nodes)).await;
    sync::start(&hub.state).await.unwrap();
    let node_auth = bearer(NODE_TOKEN);

    let (code, hello) = call(
        &hub.app,
        "GET",
        HELLO,
        &[("authorization", node_auth.as_str())],
        None,
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{hello}");
    assert_eq!(hello["node_id"], node_id.as_str());
    let lineage = hub.state.store.sync_identity().await.unwrap().node_id;
    assert_eq!(hello["hub_lineage"], lineage.as_str());

    // A node credential never reaches owner, collaboration, relay or work routes.
    for (method, uri) in [
        ("GET", STATUS),
        ("GET", "/api/v1/sync/conflicts?open=true"),
        ("GET", "/api/v1/feed"),
        ("GET", "/api/v1/sessions"),
        ("GET", "/api/v1/subscriptions"),
        ("GET", "/api/v1/subscriptions/picks/consumers/bot/events"),
        ("GET", "/api/v1/runtime"),
        ("GET", "/"),
    ] {
        let (code, _) = call(
            &hub.app,
            method,
            uri,
            &[("authorization", node_auth.as_str())],
            None,
        )
        .await;
        assert_eq!(code, StatusCode::UNAUTHORIZED, "{uri}");
        let (code, _) = call(
            &hub.app,
            method,
            uri,
            &[("x-cuemesh-token", NODE_TOKEN)],
            None,
        )
        .await;
        assert_eq!(code, StatusCode::UNAUTHORIZED, "{uri} via x-cuemesh-token");
        // Even alongside a valid owner credential.
        let owner = bearer(HUB_OWNER);
        let (code, _) = call(
            &hub.app,
            method,
            uri,
            &[
                ("authorization", owner.as_str()),
                ("x-cuemesh-token", NODE_TOKEN),
            ],
            None,
        )
        .await;
        assert_eq!(code, StatusCode::UNAUTHORIZED, "{uri} with owner");
    }

    // Owner, relay, malformed and channel-confused credentials grant no hub access.
    let owner = bearer(HUB_OWNER);
    let relay = bearer(RELAY);
    let unknown = bearer("cm_node_unknownunknownunknownunknownunknown");
    for headers in [
        vec![],
        vec![("authorization", owner.as_str())],
        vec![("authorization", relay.as_str())],
        vec![("authorization", unknown.as_str())],
        vec![("x-cuemesh-token", NODE_TOKEN)],
        vec![
            ("authorization", node_auth.as_str()),
            ("x-cuemesh-token", NODE_TOKEN),
        ],
        vec![
            ("authorization", node_auth.as_str()),
            ("authorization", node_auth.as_str()),
        ],
    ] {
        for uri in [HELLO, CHANGES] {
            let (code, _) = call(&hub.app, "GET", uri, &headers, None).await;
            assert_eq!(code, StatusCode::UNAUTHORIZED, "{uri} {headers:?}");
        }
    }

    // Duplicate digests or a malformed document fail closed.
    let digest = hex::encode(Sha256::digest(NODE_TOKEN.as_bytes()));
    for doc in [
        json!([{"node_id":node_id,"token_sha256":digest},{"node_id":Uuid::new_v4().to_string(),"token_sha256":digest}]).to_string(),
        json!([{"node_id":node_id,"token_sha256":digest.to_uppercase()}]).to_string(),
        json!([{"node_id":"not-a-uuid","token_sha256":digest}]).to_string(),
        json!([{"node_id":node_id,"token_sha256":digest,"extra":1}]).to_string(),
        "{".into(),
    ] {
        std::fs::write(&nodes, doc).unwrap();
        let (code, _) = call(&hub.app, "GET", HELLO, &[("authorization", node_auth.as_str())], None).await;
        assert_eq!(code, StatusCode::UNAUTHORIZED);
    }
    // Replacing the file revokes; restoring it re-grants.
    std::fs::write(&nodes, "[]").unwrap();
    let (code, _) = call(
        &hub.app,
        "GET",
        HELLO,
        &[("authorization", node_auth.as_str())],
        None,
    )
    .await;
    assert_eq!(code, StatusCode::UNAUTHORIZED);
    grant(&nodes, &node_id);
    let (code, _) = call(
        &hub.app,
        "GET",
        HELLO,
        &[("authorization", node_auth.as_str())],
        None,
    )
    .await;
    assert_eq!(code, StatusCode::OK);

    // Push limits.
    let many: Vec<Value> = (1..=101)
        .map(|seq| json!({"origin_seq":seq,"kind":"feed.append","key":"k","payload":{}}))
        .collect();
    let (code, _) = call(
        &hub.app,
        "POST",
        PUSH,
        &[("authorization", node_auth.as_str())],
        Some(&json!({"records":many})),
    )
    .await;
    assert_eq!(code, StatusCode::BAD_REQUEST);
    let unordered = json!({"records":[
        {"origin_seq":2,"kind":"feed.append","key":"k","payload":{}},
        {"origin_seq":2,"kind":"feed.append","key":"k","payload":{}}]});
    let (code, _) = call(
        &hub.app,
        "POST",
        PUSH,
        &[("authorization", node_auth.as_str())],
        Some(&unordered),
    )
    .await;
    assert_eq!(code, StatusCode::BAD_REQUEST);
    let huge = json!({"records":[{"origin_seq":1,"kind":"feed.append","key":"k","payload":{"x":"a".repeat(1100 * 1024)}}]});
    let (code, _) = call(
        &hub.app,
        "POST",
        PUSH,
        &[("authorization", node_auth.as_str())],
        Some(&huge),
    )
    .await;
    assert_eq!(code, StatusCode::PAYLOAD_TOO_LARGE);

    // Not a hub: the hub routes do not exist for any credential.
    let plain = instance(None, SyncRuntime::off()).await;
    let (code, _) = call(
        &plain.app,
        "GET",
        HELLO,
        &[("authorization", node_auth.as_str())],
        None,
    )
    .await;
    assert_eq!(code, StatusCode::NOT_FOUND);
    // A tokenless loopback instance still never treats a node token as anonymous.
    let (code, _) = call(
        &plain.app,
        "GET",
        "/api/v1/sessions",
        &[("authorization", node_auth.as_str())],
        None,
    )
    .await;
    assert_eq!(code, StatusCode::UNAUTHORIZED);
    let (code, _) = call(&plain.app, "GET", "/api/v1/sessions", &[], None).await;
    assert_eq!(code, StatusCode::OK);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hub_push_replays_stored_results_and_detects_lineage_mismatch() {
    let files = tempfile::tempdir().unwrap();
    let nodes = files.path().join("nodes.json");
    // A node-role store that never runs a loop, used only to capture records.
    let source = instance(Some(NODE_OWNER), node_runtime(free_addr().await)).await;
    let (role, origin) = source.state.sync.store_role();
    source
        .state
        .store
        .set_sync_role(role, origin)
        .await
        .unwrap();
    let node_id = source.state.store.sync_identity().await.unwrap().node_id;
    grant(&nodes, &node_id);
    feed(&source.app, NODE_OWNER, "r1", "first").await;
    feed(&source.app, NODE_OWNER, "r2", "second").await;
    let records = source.state.store.outbox_batch(0, 100).await.unwrap();
    assert!(records.len() >= 2, "{records:?}");

    let hub = instance(Some(HUB_OWNER), hub_runtime(&nodes)).await;
    sync::start(&hub.state).await.unwrap();
    // Let the hub's backfill finish before pushing. Otherwise its feed stage
    // can log the pushed entries a second time with no origin node, which the
    // changes endpoint cannot suppress as an echo and makes this assertion
    // flaky on faster/slower runners.
    backfilled(&hub.state.store).await;
    let auth = bearer(NODE_TOKEN);
    let body = json!({ "records": records });
    let (code, first) = call(
        &hub.app,
        "POST",
        PUSH,
        &[("authorization", auth.as_str())],
        Some(&body),
    )
    .await;
    assert_eq!(code, StatusCode::OK, "{first}");
    assert_eq!(first["acked_through"], records.last().unwrap().origin_seq);
    let (code, again) = call(
        &hub.app,
        "POST",
        PUSH,
        &[("authorization", auth.as_str())],
        Some(&body),
    )
    .await;
    assert_eq!(code, StatusCode::OK);
    assert_eq!(again, first, "replay returns the stored original results");
    assert!(feed_titles(&hub.app, HUB_OWNER)
        .await
        .contains(&"first".to_owned()));

    // A pushed record is not echoed back to its origin node.
    let (_, page) = call(
        &hub.app,
        "GET",
        &format!("{CHANGES}?after=0&limit=100"),
        &[("authorization", auth.as_str())],
        None,
    )
    .await;
    assert!(page["changes"].as_array().unwrap().is_empty(), "{page}");

    // Same origin_seq, different content: a node restored from an old backup.
    let mut forged = records[0].clone();
    forged.payload = json!({"different": true});
    let (code, body) = call(
        &hub.app,
        "POST",
        PUSH,
        &[("authorization", auth.as_str())],
        Some(&json!({"records":[forged]})),
    )
    .await;
    assert_eq!(code, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"], "node_lineage_mismatch");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn offline_node_keeps_writing_then_drains_pulls_and_respects_session_homes() {
    let files = tempfile::tempdir().unwrap();
    let nodes = files.path().join("nodes.json");
    let addr = free_addr().await;
    let hub = instance(Some(HUB_OWNER), hub_runtime(&nodes)).await;
    sync::start(&hub.state).await.unwrap();
    backfilled(&hub.state.store).await;
    let node = instance(Some(NODE_OWNER), node_runtime(addr)).await;
    let node_id = node.state.store.sync_identity().await.unwrap().node_id;
    grant(&nodes, &node_id);
    sync::start(&node.state).await.unwrap();
    backfilled(&node.state.store).await;

    // Hub offline: local writes still commit and the outbox grows.
    let session = ok(
        &node.app,
        "POST",
        "/api/v1/sessions",
        NODE_OWNER,
        Some(&json!({"agent_id":"leader"})),
    )
    .await;
    let sid = session["id"].as_str().unwrap().to_owned();
    ok(
        &node.app,
        "POST",
        &format!("/api/v1/sessions/{sid}/messages"),
        NODE_OWNER,
        Some(&json!({"content":"offline hello"})),
    )
    .await;
    feed(&node.app, NODE_OWNER, "n1", "from node").await;
    let wait = Deadline::new();
    loop {
        let s = status(&node).await;
        if s["last_error_code"] == "hub_unreachable" {
            assert!(s["pending"].as_i64().unwrap() > 0, "{s}");
            assert_eq!(s["role"], "node");
            assert_eq!(s["node_id"], node_id.as_str());
            assert_eq!(s["hub_origin"], format!("http://{addr}"));
            break;
        }
        wait.tick("hub_unreachable").await;
    }
    let (code, _) = call(
        &hub.app,
        "GET",
        &format!("/api/v1/sessions/{sid}"),
        &[("authorization", bearer(HUB_OWNER).as_str())],
        None,
    )
    .await;
    assert_eq!(code, StatusCode::NOT_FOUND);

    // Hub returns: the outbox drains and a hub-native entry is pulled.
    feed(&hub.app, HUB_OWNER, "h1", "from hub").await;
    let _server = serve_hub(addr, &hub).await;
    let wait = Deadline::new();
    loop {
        let s = status(&node).await;
        if s["pending"] == 0
            && s["last_error_code"].is_null()
            && s["last_success_at"].is_string()
            && feed_titles(&node.app, NODE_OWNER)
                .await
                .contains(&"from hub".to_owned())
        {
            assert_eq!(
                s["hub_lineage"],
                hub.state
                    .store
                    .sync_identity()
                    .await
                    .unwrap()
                    .node_id
                    .as_str()
            );
            break;
        }
        wait.tick("drain").await;
    }
    assert!(feed_titles(&hub.app, HUB_OWNER)
        .await
        .contains(&"from node".to_owned()));
    let messages = ok(
        &hub.app,
        "GET",
        &format!("/api/v1/sessions/{sid}/messages"),
        HUB_OWNER,
        None,
    )
    .await;
    assert!(messages.to_string().contains("offline hello"), "{messages}");

    // The hub archives the node session but never runs or extends it.
    let owner = bearer(HUB_OWNER);
    for (uri, doc) in [
        (
            format!("/api/v1/sessions/{sid}/messages"),
            json!({"content":"from hub"}),
        ),
        (
            format!("/api/v1/sessions/{sid}/runs"),
            json!({"content":"run here"}),
        ),
        (
            "/api/v1/tasks".to_owned(),
            json!({"agent_id":"leader","session_id":sid,"prompt":"run here"}),
        ),
    ] {
        let (code, body) = call(
            &hub.app,
            "POST",
            &uri,
            &[("authorization", owner.as_str())],
            Some(&doc),
        )
        .await;
        assert_eq!(code, StatusCode::CONFLICT, "{uri}: {body}");
        assert_eq!(body["error"], "session_homed_elsewhere");
    }
    // The node itself keeps working on its own session.
    ok(
        &node.app,
        "POST",
        &format!("/api/v1/sessions/{sid}/messages"),
        NODE_OWNER,
        Some(&json!({"content":"still mine"})),
    )
    .await;

    // Revocation: replacing the grant stops the node; restoring resumes it.
    std::fs::write(&nodes, "[]").unwrap();
    let wait = Deadline::new();
    while status(&node).await["last_error_code"] != "unauthorized" {
        wait.tick("unauthorized").await;
    }
    feed(&node.app, NODE_OWNER, "n2", "while revoked").await;
    grant(&nodes, &node_id);
    let wait = Deadline::new();
    while !feed_titles(&hub.app, HUB_OWNER)
        .await
        .contains(&"while revoked".to_owned())
    {
        wait.tick("resume after re-grant").await;
    }
    let wait = Deadline::new();
    while !status(&node).await["last_error_code"].is_null() {
        wait.tick("recovered").await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn conflicting_feed_entries_surface_and_are_acknowledged() {
    let files = tempfile::tempdir().unwrap();
    let nodes = files.path().join("nodes.json");
    let addr = free_addr().await;
    let hub = instance(Some(HUB_OWNER), hub_runtime(&nodes)).await;
    sync::start(&hub.state).await.unwrap();
    backfilled(&hub.state.store).await;
    let node = instance(Some(NODE_OWNER), node_runtime(addr)).await;
    let node_id = node.state.store.sync_identity().await.unwrap().node_id;
    grant(&nodes, &node_id);
    sync::start(&node.state).await.unwrap();
    backfilled(&node.state.store).await;
    feed(&node.app, NODE_OWNER, "same", "node version").await;
    feed(&hub.app, HUB_OWNER, "same", "hub version").await;
    let _server = serve_hub(addr, &hub).await;

    let wait = Deadline::new();
    loop {
        let s = status(&node).await;
        // Both directions done: the push result and the pulled hub entry.
        if s["pending"] == 0
            && s["pull_after"].as_i64().unwrap_or(0) > 0
            && s["open_conflicts"].as_i64().unwrap_or(0) > 0
        {
            break;
        }
        wait.tick("conflict").await;
    }
    let auth = bearer(NODE_OWNER);
    let (code, open) = call(
        &node.app,
        "GET",
        "/api/v1/sync/conflicts?open=true",
        &[("authorization", auth.as_str())],
        None,
    )
    .await;
    assert_eq!(code, StatusCode::OK);
    let open = open.as_array().unwrap().clone();
    assert!(!open.is_empty());
    for conflict in &open {
        let id = conflict["id"].as_i64().unwrap();
        let uri = format!("/api/v1/sync/conflicts/{id}");
        let (code, body) = call(
            &node.app,
            "POST",
            &uri,
            &[("authorization", auth.as_str())],
            Some(&json!({"resolution":"bogus"})),
        )
        .await;
        assert_eq!(code, StatusCode::BAD_REQUEST, "{body}");
        let resolved = ok(
            &node.app,
            "POST",
            &uri,
            NODE_OWNER,
            Some(&json!({"resolution":"acknowledge"})),
        )
        .await;
        assert!(resolved["resolved_at"].is_string(), "{resolved}");
        let (code, _) = call(
            &node.app,
            "POST",
            &uri,
            &[("authorization", auth.as_str())],
            Some(&json!({"resolution":"acknowledge"})),
        )
        .await;
        assert_eq!(code, StatusCode::CONFLICT);
    }
    let (_, remaining) = call(
        &node.app,
        "GET",
        "/api/v1/sync/conflicts?open=true",
        &[("authorization", auth.as_str())],
        None,
    )
    .await;
    assert_eq!(remaining, json!([]));
    assert_eq!(status(&node).await["open_conflicts"], 0);
    // Immutable entries are never rewritten on either side.
    assert!(feed_titles(&node.app, NODE_OWNER)
        .await
        .contains(&"node version".to_owned()));
    assert!(feed_titles(&hub.app, HUB_OWNER)
        .await
        .contains(&"hub version".to_owned()));

    // Owner routes require the owner and never cache.
    let response = node
        .app
        .clone()
        .oneshot(
            Request::builder()
                .uri(STATUS)
                .header(header::HOST, "localhost")
                .header(header::AUTHORIZATION, bearer(NODE_OWNER))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
    let (code, _) = call(&node.app, "GET", STATUS, &[], None).await;
    assert_eq!(code, StatusCode::UNAUTHORIZED);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn node_stops_when_the_grant_names_another_node() {
    let files = tempfile::tempdir().unwrap();
    let nodes = files.path().join("nodes.json");
    let addr = free_addr().await;
    let hub = instance(Some(HUB_OWNER), hub_runtime(&nodes)).await;
    sync::start(&hub.state).await.unwrap();
    let _server = serve_hub(addr, &hub).await;
    let node = instance(Some(NODE_OWNER), node_runtime(addr)).await;
    grant(&nodes, &Uuid::new_v4().to_string());
    sync::start(&node.state).await.unwrap();
    let wait = Deadline::new();
    while status(&node).await["last_error_code"] != "node_mismatch" {
        wait.tick("node_mismatch").await;
    }
    // Terminal: even a corrected grant is not picked up without a restart.
    grant(
        &nodes,
        &node.state.store.sync_identity().await.unwrap().node_id,
    );
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(status(&node).await["last_error_code"], "node_mismatch");
}
