use super::*;
use axum::body::{to_bytes, Body};
use cuemesh_core::Directory;
use cuemesh_manifest::ManifestSet;
use cuemesh_persist::{RelationalStore, Store};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use tower::ServiceExt;

const EXAMPLE: &str = include_str!("../../../../examples/gateway/routes.json");
fn key(i: usize) -> String {
    format!("cmgw_{i:032}")
}
fn example() -> Value {
    serde_json::from_str(EXAMPLE).unwrap()
}

#[test]
fn configuration_fails_closed() {
    let ok = |v: Value| serde_json::from_value::<Registry>(v).is_ok_and(|r| r.validate());
    assert!(ok(example()));
    for (pointer, value) in [
        ("/connections/1/origin", json!("http://remote.test")),
        ("/connections/1/origin", json!("https://host/a")),
        ("/connections/1/version", json!("v2")),
        ("/connections/1/id", json!("multica-cloud")),
        ("/apps/0/bindings/1/alias", json!("production")),
        ("/apps/1/key_sha256", json!("0".repeat(64))),
        ("/apps/1/bindings/0/capabilities/0", json!("work.delete")),
    ] {
        let mut v = example();
        *v.pointer_mut(pointer).unwrap() = value;
        assert!(!ok(v), "{pointer}");
    }
}

struct Fixture {
    dir: tempfile::TempDir,
    state: AppState,
    config: Value,
    writes: Arc<AtomicUsize>,
}
impl Fixture {
    fn save(&self) {
        std::fs::write(self.dir.path().join("routes.json"), self.config.to_string()).unwrap()
    }
    async fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let manifests =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/cuemesh");
        let store = Arc::new(RelationalStore::open_memory().unwrap());
        store.migrate().await.unwrap();
        let mut state = AppState::new(
            Directory::new(ManifestSet::load(&manifests).unwrap()),
            store,
            "local",
            "127.0.0.1:7474",
            Some("listener-only".into()),
        )
        .unwrap();
        state.gateway.path = Some(dir.path().join("routes.json"));
        let mut config = example();
        for i in 0..2 {
            config["apps"][i]["key_sha256"] = json!(hash(key(i)))
        }
        let writes = Arc::new(AtomicUsize::new(0));
        for (i, c) in config["connections"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .enumerate()
        {
            if c["protocol"] == "local" {
                continue;
            }
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            c["origin"] = json!(format!("http://{}", listener.local_addr().unwrap()));
            let secret = format!("upstream-fixture-{i}");
            state.account_secrets.write().unwrap().insert(
                c["secret_ref"].as_str().unwrap()[4..].into(),
                secret.clone(),
            );
            let target = c["target"].clone();
            let writes = writes.clone();
            let app=Router::new().fallback(move |uri:axum::http::Uri,h:HeaderMap,body:Bytes|{
                let secret=secret.clone();
                let target=target.clone();
                let writes=writes.clone();
                async move{
                    let path=uri.path();
                    if path=="/v1/messages"{assert_eq!(h["x-api-key"],secret)}
                    else{assert_eq!(h["authorization"],format!("Bearer {secret}"))}
                    assert!(!h.contains_key("x-cuemesh-session"));
                    let v:Value=serde_json::from_slice(&body).unwrap_or_default();
                    let out=match path{
                        "/v1/models"=>json!({"object":"list","data":[{"id":"gpt-4.1"},{"id":"other-private"}]}),
                        "/v1/issues/ART-1"=>json!({"id":"ab000000-0000-4000-8000-000000000001","workspace_id":target,"identifier":"ART-1","title":format!("deployment-{i}"),"status":"done"}),
                        "/v1/issues/ART-2"=>json!({"workspace_id":"wrong"}),
                        "/v1/issues/ab000000-0000-4000-8000-000000000001/comments"=>{
                            writes.fetch_add(1,Ordering::SeqCst);json!({"id":"c"})
                        }
                        "/api/v1/entity/tasks"=>{
                            assert!(uri.query().unwrap().contains("filter%5Bproject.id%5D=42"));
                            json!({"data":[{"id":9,"attributes":{"content":"Shot","sg_status_list":"ip"},"relationships":{"project":{"data":{"id":42}}}}]})
                        }
                        "/v1/invoke"=>json!({"version":1,"result":{"op":v["capability"],"text":v["input"]["text"]}}),
                        "/v1/messages"|"/v1/chat/completions"|"/v1/responses"=>{
                            assert_ne!(v["model"],"writer");
                            json!({"id":"response","model":v["model"],"usage":{"input_tokens":3,"output_tokens":4},"choices":[{"message":{"content":"OK"}}]})
                        }
                        _=>return StatusCode::NOT_FOUND.into_response()
                    };
                    Json(out).into_response()
                }
            });
            tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        }
        let f = Self {
            dir,
            state,
            config,
            writes,
        };
        f.save();
        f
    }
    async fn call(
        &self,
        app: usize,
        path: &str,
        body: Value,
        extra: &[(&str, &str)],
    ) -> (u16, Value) {
        let mut req = http::Request::builder()
            .uri(path)
            .method(if body.is_null() { "GET" } else { "POST" })
            .header("host", "127.0.0.1")
            .header("content-type", "application/json");
        req = if path == "/v1/messages" {
            req.header("x-api-key", key(app))
        } else {
            req.header("authorization", format!("Bearer {}", key(app)))
        };
        for (k, v) in extra {
            req = req.header(*k, *v)
        }
        let resp = crate::router(self.state.clone())
            .oneshot(
                req.body(if body.is_null() {
                    Body::empty()
                } else {
                    Body::from(body.to_string())
                })
                .unwrap(),
            )
            .await
            .unwrap();
        let status = resp.status().as_u16();
        let bytes = to_bytes(resp.into_body(), 100000).await.unwrap();
        assert!(!String::from_utf8_lossy(&bytes).contains("upstream-fixture"));
        (status, serde_json::from_slice(&bytes).unwrap_or_default())
    }
}

#[tokio::test]
async fn bindings_isolate_native_and_unified_calls_and_pin_on_reload() {
    let mut f = Fixture::new().await;
    let path = "/v1/services/issues/work.get";
    let sid = &[("x-cuemesh-session", "current")];
    for i in 0..2 {
        let (status, v) = f.call(i, path, json!({"id":"ART-1"}), sid).await;
        assert_eq!(status, 200, "{v}");
        assert_eq!(v["title"], format!("deployment-{}", i + 1));
        assert_eq!(
            f.call(i, "/native/issues/v1/issues/ART-1", Value::Null, sid)
                .await
                .1["title"],
            v["title"]
        );
    }
    assert_eq!(
        f.call(
            1,
            "/native/production/api/v1/entity/tasks",
            Value::Null,
            &[]
        )
        .await
        .0,
        404
    );
    assert_eq!(
        f.call(
            0,
            "/native/production/api/v1/entity/tasks",
            Value::Null,
            &[]
        )
        .await
        .1["data"][0]["id"],
        9
    );
    assert_eq!(
        f.call(
            0,
            "/v1/services/production/work.get",
            json!({"id":"9"}),
            &[]
        )
        .await
        .1["title"],
        "Shot"
    );
    assert_eq!(f.call(0, path, json!({"id":"ART-2"}), &[]).await.0, 502);
    assert_eq!(f.call(0, path, json!({"id":"../evil"}), &[]).await.0, 400);
    assert_eq!(
        f.call(0, "/native/issues/v1/issues/ART-1?url=x", Value::Null, &[])
            .await
            .0,
        400
    );
    assert_eq!(
        f.call(0, "/v1/services/issues/work.list", json!({}), &[])
            .await
            .0,
        501
    );
    assert_eq!(
        f.call(1, "/v1/services/issues/work.comment", json!({}), &[])
            .await
            .0,
        403
    );
    assert_eq!(f.call(2, path, json!({}), &[]).await.0, 401);
    f.state
        .account_secrets
        .write()
        .unwrap()
        .remove("MULTICA_INTERNAL_TOKEN");
    assert_eq!(f.call(0, path, json!({"id":"ART-1"}), &[]).await.0, 503);
    f.config["apps"][0]["bindings"][1]["connection"] = json!("multica-cloud");
    f.save();
    assert_eq!(f.call(0, path, json!({"id":"ART-1"}), sid).await.0, 409);
    assert_eq!(
        f.call(0, path, json!({"id":"ART-1"}), &[]).await.1["title"],
        "deployment-2"
    );
    f.config["apps"].as_array_mut().unwrap().remove(0);
    f.save();
    assert_eq!(f.call(0, path, json!({}), sid).await.0, 401);
}

#[tokio::test]
async fn protected_management_and_nested_provider_objects_fail_before_metering() {
    let mut f = Fixture::new().await;
    f.state.token = None;
    let response = crate::router(f.state.clone())
        .oneshot(
            http::Request::builder()
                .uri("/api/v1/usage")
                .header("host", "127.0.0.1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    f.config["apps"][1]["bindings"]
        .as_array_mut()
        .unwrap()
        .push(json!({"alias":"writer","connection":"openai-studio","capabilities":["responses"]}));
    f.save();
    for app in 0..2 {
        let body = json!({"model":"writer","input":[{"role":"user","content":[
            {"type":"input_file","file_id":"other-workspace"}
        ]}]});
        assert_eq!(
            f.call(
                app,
                "/v1/responses",
                body,
                &[("x-cuemesh-session", "first")]
            )
            .await
            .0,
            400
        );
    }
    assert!(f.state.store.list_usage().await.unwrap().is_empty());
    f.config["connections"][3]["model"] = json!("rebound");
    f.save();
    let (status, _) = f
        .call(
            0,
            "/v1/responses",
            json!({"model":"writer","input":"hi"}),
            &[("x-cuemesh-session", "first")],
        )
        .await;
    assert_eq!(status, 200);
}

#[tokio::test]
async fn concurrent_owner_decisions_have_one_winner() {
    let f = Fixture::new().await;
    let (_, pending) = f
        .call(
            0,
            "/v1/services/issues/work.comment",
            json!({"connection":"multica-lan","id":"ART-1","content":"hello"}),
            &[("idempotency-key", "approval-race")],
        )
        .await;
    let mut allow = f
        .state
        .store
        .get_approval(pending["approval_id"].as_str().unwrap())
        .await
        .unwrap()
        .unwrap();
    let mut deny = allow.clone();
    allow.status = "allow".into();
    deny.status = "deny".into();
    let (a, b) = tokio::join!(
        f.state.store.decide_pending_approval(&allow),
        f.state.store.decide_pending_approval(&deny)
    );
    assert_ne!(a.unwrap(), b.unwrap());
}

#[tokio::test]
async fn app_usage_exposes_only_the_current_granted_route() {
    let f = Fixture::new().await;
    let route = "/v1/services/issues/work.get";
    let usage = "/v1/services/issues/work.get/usage";
    let lan = &[("x-cuemesh-connection", "multica-lan")];
    let cloud = &[("x-cuemesh-connection", "multica-cloud")];
    assert_eq!(f.call(0, route, json!({"id":"ART-1"}), lan).await.0, 200);
    let (status, value) = f.call(0, usage, Value::Null, lan).await;
    assert_eq!(status, 200);
    assert_eq!(value["summary"]["requests"], 1);
    assert!(value.get("records").is_none());
    assert_eq!(
        f.call(1, usage, Value::Null, cloud).await.1["summary"]["requests"],
        0
    );
    assert_eq!(f.call(1, usage, Value::Null, lan).await.0, 409);
    assert_eq!(f.call(0, usage, Value::Null, &[]).await.0, 400);
    assert_eq!(
        f.call(0, &format!("{usage}?app=cloud"), Value::Null, lan)
            .await
            .0,
        400
    );
    assert_eq!(f.state.store.list_usage().await.unwrap().len(), 1);
}

#[tokio::test]
async fn desktop_search_is_scoped_redacted_and_explicitly_pinned() {
    let mut f = Fixture::new().await;
    let mut config: Value =
        serde_json::from_str(include_str!("../../../../examples/gateway/desktop.json")).unwrap();
    assert!(serde_json::from_value::<Registry>(config.clone())
        .unwrap()
        .validate());
    config["apps"][0]["key_sha256"] = json!(hash(key(0)));
    for (dest, src) in [(0, 3), (1, 1), (2, 2)] {
        config["connections"][dest]["origin"] = f.config["connections"][src]["origin"].clone();
        config["connections"][dest]["secret_ref"] =
            f.config["connections"][src]["secret_ref"].clone();
    }
    f.config = config;
    f.save();
    let list = f.call(0, "/v1/services?q=MultiCA", Value::Null, &[]).await;
    assert_eq!(list.0, 200);
    assert_eq!(list.1["data"].as_array().unwrap().len(), 2);
    assert!(!list.1.to_string().contains("127.0.0.1"));
    assert!(!list.1.to_string().contains("secret"));
    for (q, alias) in [
        ("monica", "issues"),
        ("code", "github"),
        ("models.list", "magpie"),
    ] {
        let (_, v) = f
            .call(0, &format!("/v1/services?q={q}"), Value::Null, &[])
            .await;
        assert_eq!(v["data"][0]["alias"], alias);
        assert_eq!(v["gateway_version"], 1);
        if alias != "github" {
            assert_eq!(v["data"][0]["status"], "configured");
        }
    }
    let (_, v) = f.call(0, "/v1/services?q=unknown", Value::Null, &[]).await;
    assert_eq!(v["data"], json!([]));
    let (_, v) = f
        .call(0, "/v1/services/magpie/models.list", json!({}), &[])
        .await;
    assert_eq!(v, json!({"data":[{"id":"magpie","object":"model"}]}));
    let h = &[("x-cuemesh-connection", "multica-lan")];
    assert_eq!(
        f.call(
            0,
            "/v1/services/cloud-issues/work.get",
            json!({"id":"ART-1"}),
            h
        )
        .await
        .0,
        409
    );
    assert_eq!(
        f.call(0, "/v1/services/issues/work.get", json!({"id":"ART-1"}), h)
            .await
            .1["title"],
        "deployment-1"
    );
    f.state
        .account_secrets
        .write()
        .unwrap()
        .remove("MULTICA_INTERNAL_TOKEN");
    assert_eq!(
        f.call(0, "/v1/services?q=monica", Value::Null, &[]).await.1["data"][0]["status"],
        "authorization_required"
    );
    f.config["apps"][0]["bindings"]
        .as_array_mut()
        .unwrap()
        .remove(1);
    f.save();
    assert_eq!(
        f.call(0, "/v1/services/issues/work.get", json!({"id":"ART-1"}), h)
            .await
            .0,
        404
    );
}

#[tokio::test]
async fn live_extension_and_native_models() {
    let mut f = Fixture::new().await;
    let path = "/v1/services/sample/studio.new_read";
    assert_eq!(f.call(0, path, json!({}), &[]).await.0, 501);
    f.config["connections"][5]["operations"] = json!(["studio.new_read"]);
    f.config["apps"][0]["bindings"][4]["capabilities"] = json!(["studio.new_read"]);
    f.save();
    assert_eq!(
        f.call(0, path, json!({"text":"hi"}), &[]).await.1,
        json!({"op":"studio.new_read","text":"hi"})
    );
    assert_eq!(
        f.call(0, "/v1/models", Value::Null, &[]).await.1["data"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        f.call(1, "/v1/models", Value::Null, &[]).await.1["data"],
        json!([])
    );
    for (path, model) in [
        ("/v1/chat/completions", "writer"),
        ("/v1/responses", "writer"),
        ("/v1/messages", "assistant"),
    ] {
        let (code, v) = f
            .call(
                0,
                path,
                json!({"model":model,"messages":[],"input":"hi"}),
                &[],
            )
            .await;
        assert_eq!(code, 200, "{v}");
        assert_eq!(v["model"], model);
    }
    assert_eq!(
        f.call(0, "/v1/services/catalog/external.providers", json!({}), &[])
            .await
            .0,
        200
    );
}

#[tokio::test]
async fn plugin_write_needs_both_approval_and_connection_lock() {
    let mut f = Fixture::new().await;
    f.config["connections"][5]["writes"] = json!(["studio.reserve"]);
    f.config["apps"][0]["bindings"][4]["capabilities"] = json!(["studio.reserve"]);
    f.save();
    let path = "/v1/services/sample/studio.reserve";
    let body = json!({"text":"shot"});
    let h = [
        ("idempotency-key", "key"),
        ("x-cuemesh-connection", "sample"),
    ];
    assert_eq!(f.call(0, path, body.clone(), &h[..1]).await.0, 409);
    let (status, v) = f.call(0, path, body.clone(), &h).await;
    assert_eq!(status, 202);
    let id = v["approval_id"].as_str().unwrap();
    let mut rec = f.state.store.get_approval(id).await.unwrap().unwrap();
    rec.status = "allow".into();
    f.state.store.upsert_approval(&rec).await.unwrap();
    let auth = [h[0], h[1], ("x-cuemesh-approval", id)];
    let origin = f.config["connections"][5]["origin"].take();
    f.config["connections"][5]["origin"] = json!("http://127.0.0.1:9");
    f.save();
    assert_eq!(f.call(0, path, body.clone(), &auth).await.0, 403);
    f.config["connections"][5]["origin"] = origin;
    f.save();
    assert_eq!(f.call(0, path, body.clone(), &auth).await.0, 200);
    assert_eq!(f.call(0, path, body, &auth).await.0, 409);
}

#[tokio::test]
async fn concurrent_comment_replays_are_claimed_once() {
    let f = Fixture::new().await;
    let path = "/v1/services/issues/work.comment";
    let body = json!({"connection":"multica-lan","id":"ART-1","content":"hello"});
    let (status, v) = f
        .call(0, path, body.clone(), &[("idempotency-key", "unique")])
        .await;
    assert_eq!(status, 202, "{v}");
    let aid = v["approval_id"].as_str().unwrap();
    let mut record = f.state.store.get_approval(aid).await.unwrap().unwrap();
    record.status = "allow".into();
    f.state.store.upsert_approval(&record).await.unwrap();
    let h = &[("idempotency-key", "unique"), ("x-cuemesh-approval", aid)];
    let mut tampered = body.clone();
    tampered["content"] = json!("changed");
    assert_eq!(f.call(0, path, tampered, h).await.0, 403);
    let (a, b) = tokio::join!(
        f.call(0, path, body.clone(), h),
        f.call(0, path, body.clone(), h)
    );
    assert!(
        matches!(
            (a.0, b.0),
            (200, 409) | (409, 200) | (200, 403) | (403, 200)
        ),
        "{a:?} {b:?}"
    );
    assert_eq!(f.writes.load(Ordering::SeqCst), 1);
    assert_eq!(f.call(0, path, body, h).await.0, 409);
}
