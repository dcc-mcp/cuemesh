use super::*;
use axum::body::{to_bytes, Body};
use cuemesh_manifest::ManifestSet;
use cuemesh_persist::SqliteStore;
use sha2::Digest;
use std::fs;
use tempfile::TempDir;
use tower::ServiceExt;

const OWNER: &str = "test-owner";
const RELAY: &str = "cm_sub_q6cN21b4ee17b1ccd2c861b8dc6e9764e";
const DEF: &str = "/api/v1/subscriptions/picks";
const CON: &str = "/api/v1/subscriptions/picks/consumers/bot";

struct Fixture {
    dir: TempDir,
    app: Router,
}
impl Fixture {
    async fn new(token: Option<&str>) -> Self {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("team.cuemesh.yaml"),"apiVersion: cuemesh.dev/v1\nkind: Team\nmetadata: { name: local }\nagents: [{ id: leader, type: generic, entrypoints: { acp: { command: [unused-test-fixture] } } }]\n").unwrap();
        let store = Arc::new(SqliteStore::open_memory().unwrap());
        store.migrate().await.unwrap();
        let mut state = AppState::new(
            Directory::new(ManifestSet::load(dir.path()).unwrap()),
            store,
            "local",
            "127.0.0.1:7474",
            token.map(str::to_string),
        )
        .unwrap();
        state.subscription_grants_file = Some(dir.path().join("grants.json"));
        Self {
            dir,
            app: router(state),
        }
    }
    fn grant(&self, rev: i64) {
        fs::write(self.dir.path().join("grants.json"),json!([{"subscription_id":"picks","revision":rev,"consumer":"bot","token_sha256":hex::encode(Sha256::digest(RELAY.as_bytes()))}]).to_string()).unwrap();
    }
    async fn request(
        &self,
        method: &str,
        path: &str,
        token: Option<&str>,
        doc: Option<Value>,
        headers: &[(&str, &str)],
    ) -> Response {
        let mut req = Request::builder()
            .method(method)
            .uri(path)
            .header(header::HOST, "localhost");
        if let Some(token) = token {
            req = req.header(header::AUTHORIZATION, format!("Bearer {token}"))
        }
        for (k, v) in headers {
            req = req.header(*k, *v)
        }
        let body = match doc {
            None => Body::empty(),
            Some(d) => {
                req = req.header(header::CONTENT_TYPE, "application/json");
                Body::from(d.to_string())
            }
        };
        self.app
            .clone()
            .oneshot(req.body(body).unwrap())
            .await
            .unwrap()
    }
    async fn ok(&self, m: &str, p: &str, t: &str, b: Option<Value>) -> Value {
        let r = self.request(m, p, Some(t), b, &[]).await;
        let s = r.status();
        let bytes = to_bytes(r.into_body(), 1 << 20).await.unwrap();
        assert!(
            s.is_success(),
            "{m} {p}: {s}: {}",
            String::from_utf8_lossy(&bytes)
        );
        serde_json::from_slice(&bytes).unwrap()
    }
    async fn init(&self) -> i64 {
        self.ok("PUT",DEF,OWNER,Some(json!({"filter":{"sources":["news"],"styles":["brief"]},"view":"digest","label":"Briefings"}))).await["revision"].as_i64().unwrap()
    }
    async fn feed(&self, source: &str, key: &str, style: &str) -> i64 {
        self.ok(
            "POST",
            "/api/v1/feed",
            OWNER,
            Some(
                json!({"source":source,"event_key":key,"kind":"notice","style":style,"title":key}),
            ),
        )
        .await["seq"]
            .as_i64()
            .unwrap()
    }
}

#[tokio::test]
async fn lists_newest_history_but_only_offers_filtered_events_in_ascending_order() {
    let f = Fixture::new(Some(OWNER)).await;
    let rev = f.init().await;
    let first = f.feed("news", "first", "brief").await;
    f.feed("news", "wrong-style", "full").await;
    let hidden = f.feed("other", "hidden", "brief").await;
    let second = f.feed("news", "second", "brief").await;
    let list = f.ok("GET", "/api/v1/subscriptions", OWNER, None).await;
    assert_eq!(list["items"][0]["id"], "picks");
    assert_eq!(f.ok("GET", DEF, OWNER, None).await["view"], "digest");
    let newest = f
        .ok("GET", &format!("{DEF}/history?limit=1"), OWNER, None)
        .await;
    assert_eq!(newest["items"][0]["seq"], second);
    assert_eq!(newest["has_more"], true);
    let before = newest["cursor"].as_str().unwrap();
    let old = f
        .ok(
            "GET",
            &format!("{DEF}/history?before={before}"),
            OWNER,
            None,
        )
        .await;
    assert_eq!(old["items"].as_array().unwrap().len(), 1);
    assert_eq!(old["items"][0]["seq"], first);
    f.grant(rev);
    let result = f
        .ok("GET", &format!("{CON}/events?limit=1"), RELAY, None)
        .await;
    assert_eq!(result["items"][0]["seq"], first);
    let checkpoint = format!("{CON}/checkpoint");
    assert_eq!(f.ok("GET", &checkpoint, RELAY, None).await["seq"], 0);
    assert_eq!(
        f.ok("GET", &format!("{CON}/events?limit=1"), RELAY, None)
            .await,
        result
    );
    for unoffered in [second, hidden] {
        assert!(!f
            .request(
                "PUT",
                &checkpoint,
                Some(RELAY),
                Some(json!({"seq":unoffered,"revision":rev})),
                &[]
            )
            .await
            .status()
            .is_success());
    }
    assert_eq!(
        f.ok(
            "PUT",
            &checkpoint,
            RELAY,
            Some(json!({"revision":rev,"seq":first}))
        )
        .await["seq"],
        first
    );
    let next = f
        .ok("GET", &format!("{CON}/events?limit=2"), RELAY, None)
        .await;
    assert_eq!(next["items"][0]["seq"], second);
    assert_eq!(
        f.ok(
            "PUT",
            &checkpoint,
            RELAY,
            Some(json!({"revision":rev,"seq":first}))
        )
        .await["seq"],
        first
    );
    assert!(!f
        .request(
            "PUT",
            &checkpoint,
            Some(RELAY),
            Some(json!({"seq":hidden,"revision":rev})),
            &[]
        )
        .await
        .status()
        .is_success());
}

#[tokio::test]
async fn scope_and_owner_exclude_each_other_and_respect_origin() {
    let f = Fixture::new(Some(OWNER)).await;
    let rev = f.init().await;
    f.grant(rev);
    let supplied = [None, Some("cm_device_unrelated"), Some("bad")];
    for token in supplied {
        for path in [DEF, &format!("{CON}/events"), &format!("{CON}/stream")] {
            assert_eq!(f.request("GET", path, token, None, &[]).await.status(), 401);
        }
    }
    // A known grant is still not an owner (or a bootstrap permission).
    for (m, p) in [
        ("GET", "/api/v1/runtime"),
        ("GET", DEF),
        ("GET", "/api/v1/subscriptions"),
        ("GET", "/api/v1/feed"),
        ("GET", "/api/v1/work/me"),
        ("GET", &format!("{DEF}/history")),
        ("POST", &format!("{CON}/bootstrap")),
        ("PUT", DEF),
    ] {
        assert_eq!(
            f.request(m, p, Some(RELAY), None, &[]).await.status(),
            401,
            "{p}"
        );
    }
    for path in [
        "/api/v1/subscriptions/picks/consumers/else/events",
        "/api/v1/subscriptions/foreign/consumers/bot/stream",
    ] {
        assert_eq!(
            f.request("GET", path, Some(RELAY), None, &[])
                .await
                .status(),
            403
        );
    }
    let p = format!("{CON}/events");
    assert_eq!(
        f.request(
            "GET",
            &p,
            Some(RELAY),
            None,
            &[("origin", "https://not-trusted.invalid")]
        )
        .await
        .status(),
        403
    );
    assert_eq!(
        f.request("GET", &p, Some(RELAY), None, &[("x-cuemesh-token", OWNER)])
            .await
            .status(),
        401
    );
    let local = Fixture::new(None).await;
    local.grant(rev);
    for path in ["/api/v1/runtime", "/api/v1/work/me", "/api/v1/feed", &p] {
        assert_eq!(
            local
                .request("GET", path, Some(RELAY), None, &[])
                .await
                .status(),
            401,
            "{path}"
        );
    }
    assert_eq!(
        local.request("GET", DEF, None, None, &[]).await.status(),
        401
    );
    assert_eq!(
        local
            .request("GET", "/api/v1/runtime", None, None, &[])
            .await
            .status(),
        200
    );
}

#[tokio::test]
async fn bootstrap_is_explicit_and_stale_cursors_cannot_follow_new_filter() {
    let f = Fixture::new(Some(OWNER)).await;
    let rev = f.init().await;
    let first = f.feed("news", "first", "brief").await;
    let second = f.feed("news", "second", "brief").await;
    let bp = format!("{CON}/bootstrap");
    let body = json!({"revision":rev,"limit":1});
    let snap = f.ok("POST", &bp, OWNER, Some(body.clone())).await;
    assert_eq!(snap["items"][0]["seq"], second);
    assert_eq!(snap["high_water"], second);
    assert_eq!(
        f.ok("GET", &format!("{CON}/checkpoint"), OWNER, None).await["seq"],
        second
    );
    assert_eq!(
        f.request("POST", &bp, Some(OWNER), Some(body), &[])
            .await
            .status(),
        409
    );
    let third = f.feed("news", "third", "brief").await;
    assert_eq!(
        f.ok("GET", &format!("{CON}/events"), OWNER, None).await["items"][0]["seq"],
        third
    );
    assert_eq!(
        f.request("PUT", DEF, Some(OWNER), Some(json!({})), &[])
            .await
            .status(),
        409
    );
    let revision = f
        .ok(
            "PUT",
            DEF,
            OWNER,
            Some(json!({"expected_revision":rev,"view":"compact"})),
        )
        .await["revision"]
        .as_i64()
        .unwrap();
    assert!(revision > rev);
    for path in [
        format!("{DEF}/history?before={rev}:{second}"),
        format!("{CON}/events?after={rev}:{first}"),
        format!("{CON}/stream?after={rev}:{first}"),
        format!("{CON}/checkpoint?revision={rev}"),
    ] {
        assert_eq!(
            f.request("GET", &path, Some(OWNER), None, &[])
                .await
                .status(),
            409,
            "{path}"
        );
    }
    assert_eq!(
        f.request(
            "PUT",
            &format!("{CON}/checkpoint"),
            Some(OWNER),
            Some(json!({"revision":rev,"seq":first})),
            &[]
        )
        .await
        .status(),
        409
    );
    f.grant(rev);
    assert_eq!(
        f.request("GET", &format!("{CON}/events"), Some(RELAY), None, &[])
            .await
            .status(),
        409
    );
    assert_eq!(
        f.request(
            "DELETE",
            &format!("{DEF}?revision={rev}"),
            Some(OWNER),
            None,
            &[]
        )
        .await
        .status(),
        409
    );
    assert_eq!(
        f.request(
            "DELETE",
            &format!("{DEF}?revision={revision}"),
            Some(OWNER),
            None,
            &[]
        )
        .await
        .status(),
        204
    );
    assert_eq!(
        f.request("GET", DEF, Some(OWNER), None, &[]).await.status(),
        404
    );
    assert!(f.init().await > revision);
    assert_eq!(
        f.request("GET", &format!("{CON}/events"), Some(RELAY), None, &[])
            .await
            .status(),
        409
    );
}

#[tokio::test]
async fn sse_resumes_from_last_event_id_and_stops_after_grant_revocation() {
    let f = Fixture::new(Some(OWNER)).await;
    let rev = f.init().await;
    f.grant(rev);
    let first = f.feed("news", "first", "brief").await;
    f.feed("other", "hidden", "brief").await;
    let second = f.feed("news", "second", "brief").await;
    let url = format!("{CON}/stream?after={rev}:0");
    let r = f.request("GET", &url, Some(RELAY), None, &[]).await;
    assert_eq!(r.status(), 200);
    assert_eq!(r.headers()[header::CONTENT_TYPE], "text/event-stream");
    let mut s = r.into_body().into_data_stream();
    let bytes = timeout(Duration::from_secs(2), s.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let text = String::from_utf8_lossy(&bytes);
    assert!(
        text.contains(&format!("id: {rev}:{first}"))
            && text.contains("event: feed")
            && text.contains("\"title\":\"first\""),
        "{text}"
    );
    drop(s);
    let r = f
        .request(
            "GET",
            &url,
            Some(RELAY),
            None,
            &[("last-event-id", &format!("{rev}:{first}"))],
        )
        .await;
    let mut s = r.into_body().into_data_stream();
    let bytes = timeout(Duration::from_secs(2), s.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let text = String::from_utf8_lossy(&bytes);
    assert!(text.contains(&format!("id: {rev}:{second}")) && !text.contains("hidden"));
    assert_eq!(
        f.ok("GET", &format!("{CON}/checkpoint"), RELAY, None).await["seq"],
        0
    );
    // Leave a prefetched row in a second connection. Explicitly removing the
    // grant closes both the idle stream and this preflight response, no payload.
    let pending = f
        .request("GET", &url, Some(RELAY), None, &[])
        .await
        .into_body();
    fs::write(f.dir.path().join("grants.json"), "[]").unwrap();
    assert!(timeout(Duration::from_secs(2), s.next())
        .await
        .unwrap()
        .is_none());
    assert!(
        timeout(Duration::from_secs(2), pending.into_data_stream().next())
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        f.request("GET", &url, Some(RELAY), None, &[])
            .await
            .status(),
        401
    );
    assert_eq!(
        f.request(
            "GET",
            &url,
            Some(OWNER),
            None,
            &[("last-event-id", "wrong")]
        )
        .await
        .status(),
        400
    );
    assert_eq!(
        f.request(
            "GET",
            &url,
            Some(OWNER),
            None,
            &[("last-event-id", &format!("{}:0", rev + 1))]
        )
        .await
        .status(),
        409
    );
    assert!(!f
        .request(
            "GET",
            &url,
            Some(OWNER),
            None,
            &[("last-event-id", &format!("{rev}:{}", second + 100))]
        )
        .await
        .status()
        .is_success());
    let pending = f
        .request("GET", &url, Some(OWNER), None, &[])
        .await
        .into_body();
    let inactive = f
        .ok(
            "PUT",
            DEF,
            OWNER,
            Some(json!({"expected_revision":rev,"active":false})),
        )
        .await;
    assert_eq!(inactive["active"], false);
    assert!(
        timeout(Duration::from_secs(2), pending.into_data_stream().next())
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        f.request("GET", &format!("{CON}/stream"), Some(OWNER), None, &[])
            .await
            .status(),
        409
    );
}

#[tokio::test]
async fn same_origin_browser_session_can_watch_but_malformed_grant_file_fails_closed() {
    let f = Fixture::new(Some(OWNER)).await;
    let rev = f.init().await;
    let login = f
        .request(
            "POST",
            "/api/v1/web-auth",
            Some(OWNER),
            None,
            &[("sec-fetch-site", "same-origin")],
        )
        .await;
    assert_eq!(login.status(), 204);
    let cookie = login.headers()[header::SET_COOKIE]
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap();
    let url = format!("{CON}/stream");
    for (site, expected) in [("same-origin", 200), ("cross-site", 401)] {
        assert_eq!(
            f.request(
                "GET",
                &url,
                None,
                None,
                &[("sec-fetch-site", site), ("cookie", cookie)]
            )
            .await
            .status(),
            expected
        );
    }
    assert_eq!(
        f.request(
            "GET",
            &url,
            Some(RELAY),
            None,
            &[("sec-fetch-site", "same-origin"), ("cookie", cookie)]
        )
        .await
        .status(),
        401
    );
    let doc = json!({"subscription_id":"picks","revision":rev,"consumer":"bot","token_sha256":hex::encode(Sha256::digest(RELAY.as_bytes()))});
    for contents in ["not json".to_owned(),json!([doc,doc]).to_string(),json!([{ "subscription_id":"picks", "revision":rev, "consumer":"bot", "token_sha256":RELAY }]).to_string(),"x".repeat(64*1024+1)] {
        fs::write(f.dir.path().join("grants.json"),contents).unwrap();
        let r=f.request("GET",&url,Some(RELAY),None,&[]).await;
        assert_eq!(r.status(),401);
        let b=to_bytes(r.into_body(),2048).await.unwrap();
        assert!(!String::from_utf8_lossy(&b).contains(RELAY));
    }
}

#[tokio::test]
async fn streams_are_capped_and_disconnect_releases_slot_without_polling() {
    let f = Fixture::new(Some(OWNER)).await;
    f.init().await;
    let url = format!("{CON}/stream");
    let mut held = Vec::new();
    for _ in 0..MAX_STREAMS {
        let r = f.request("GET", &url, Some(OWNER), None, &[]).await;
        assert_eq!(r.status(), 200);
        held.push(r);
    }
    assert_eq!(
        f.request("GET", &url, Some(OWNER), None, &[])
            .await
            .status(),
        429
    );
    drop(held.pop());
    assert_eq!(
        f.request("GET", &url, Some(OWNER), None, &[])
            .await
            .status(),
        200
    );
}

#[tokio::test]
async fn only_successful_private_read_models_may_be_cached() {
    let f = Fixture::new(Some(OWNER)).await;
    let created = f
        .request("PUT", DEF, Some(OWNER), Some(json!({})), &[])
        .await;
    assert_eq!(created.headers()[header::CACHE_CONTROL], "no-store");
    for path in [
        "/api/v1/subscriptions",
        DEF,
        &format!("{DEF}/history"),
        &format!("{CON}/events"),
    ] {
        let r = f.request("GET", path, Some(OWNER), None, &[]).await;
        assert_eq!(r.status(), 200);
        assert_eq!(r.headers()[header::CACHE_CONTROL], "private, no-cache");
        let vary = r
            .headers()
            .get_all(header::VARY)
            .iter()
            .filter_map(|v| v.to_str().ok())
            .collect::<Vec<_>>()
            .join(",")
            .to_lowercase();
        for name in ["authorization", "cookie", "x-cuemesh-token"] {
            assert!(vary.split(',').any(|s| s.trim() == name));
        }
        let unauthorized = f.request("GET", path, None, None, &[]).await;
        assert_eq!(unauthorized.headers()[header::CACHE_CONTROL], "no-store");
    }
    for suffix in ["stream", "checkpoint"] {
        let r = f
            .request("GET", &format!("{CON}/{suffix}"), Some(OWNER), None, &[])
            .await;
        assert_eq!(r.headers()[header::CACHE_CONTROL], "no-store");
    }
}
