use super::*;
use axum::body::{to_bytes, Body};
use cuemesh_manifest::ManifestSet;
use cuemesh_persist::SqliteStore;
use tower::ServiceExt;

const FEED: &str = "/api/v1/feed";
const MEMORY: &str = "/api/v1/agents/leader/memory";
const HOT: &str = "/api/v1/agents/leader/memory/hot";
const OWNER: &str = "instance-owner-test";

async fn app(token: Option<&str>) -> Router {
    router(state(token).await)
}

async fn state(token: Option<&str>) -> AppState {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("team.cuemesh.yaml"),
        "apiVersion: cuemesh.dev/v1\nkind: Team\nmetadata: { name: local }\nagents: [{ id: leader, type: generic, entrypoints: { acp: { command: [unused-test-fixture] } } }]\n",
    )
    .unwrap();
    let directory = Directory::new(ManifestSet::load(dir.path()).unwrap());
    let store = Arc::new(SqliteStore::open_memory().unwrap());
    store.migrate().await.unwrap();
    AppState::new(
        directory,
        store,
        "local",
        "127.0.0.1:7474",
        token.map(str::to_owned),
    )
    .unwrap()
}

async fn call(
    app: &Router,
    method: &str,
    uri: &str,
    token: Option<&str>,
    doc: Option<&Value>,
    tag: Option<&str>,
) -> Response {
    let mut req = Request::builder()
        .uri(uri)
        .method(method)
        .header(header::HOST, "localhost");
    if let Some(token) = token {
        req = req.header(header::AUTHORIZATION, format!("Bearer {token}"));
    }
    if let Some(tag) = tag {
        req = req.header(header::IF_NONE_MATCH, tag);
    }
    let body = match doc {
        Some(doc) => {
            req = req.header(header::CONTENT_TYPE, "application/json");
            Body::from(doc.to_string())
        }
        None => Body::empty(),
    };
    app.clone().oneshot(req.body(body).unwrap()).await.unwrap()
}

async fn json_body(response: Response) -> Value {
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    assert!(
        status.is_success(),
        "{status}: {}",
        String::from_utf8_lossy(&bytes)
    );
    serde_json::from_slice(&bytes).unwrap()
}

async fn post_doc(app: &Router, uri: &str, doc: &Value) -> Value {
    json_body(call(app, "POST", uri, Some(OWNER), Some(doc), None).await).await
}

#[tokio::test]
async fn requires_owner_before_body_or_conditional_read() {
    let protected = app(Some(OWNER)).await;
    for (method, path) in [
        ("GET", FEED),
        ("GET", "/api/v1/sessions/example/resume"),
        ("POST", "/api/v1/sessions/example/reconciliations/run"),
        ("GET", "/api/v1/sessions/example/reconciliations/run"),
        ("POST", FEED),
        ("POST", MEMORY),
        ("GET", HOT),
        ("DELETE", "/api/v1/agents/a/memory/1"),
    ] {
        for token in [None, Some("cm_device_wrong")] {
            assert_eq!(
                call(&protected, method, path, token, None, Some("*"))
                    .await
                    .status(),
                StatusCode::UNAUTHORIZED
            );
        }
    }
    assert_eq!(
        call(&protected, "GET", FEED, Some(OWNER), None, None)
            .await
            .status(),
        StatusCode::OK
    );

    let login = protected
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v1/web-auth")
                .header("sec-fetch-site", "same-origin")
                .header("x-cuemesh-token", OWNER)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(login.status(), StatusCode::NO_CONTENT);
    let cookie = login.headers()[header::SET_COOKIE]
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap();
    for (site, expected) in [
        ("same-origin", StatusCode::OK),
        ("cross-site", StatusCode::UNAUTHORIZED),
    ] {
        let request = Request::builder()
            .uri(HOT)
            .header("sec-fetch-site", site)
            .header(header::COOKIE, cookie)
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            protected.clone().oneshot(request).await.unwrap().status(),
            expected
        );
    }
    // Local anonymous owner access remains usable, but *presenting* a scoped
    // workspace credential must not turn a paired client into an instance owner.
    let local = app(None).await;
    assert_eq!(
        call(&local, "GET", FEED, None, None, None).await.status(),
        StatusCode::OK
    );
    json_body(
        call(
            &local,
            "PUT",
            "/api/v1/workspaces/demo",
            None,
            Some(&json!({"name":"Demo"})),
            None,
        )
        .await,
    )
    .await;
    let invite = json_body(
        call(
            &local,
            "POST",
            "/api/v1/workspaces/demo/grants",
            None,
            Some(&json!({"label":"Phone","role":"operator","kind":"device"})),
            None,
        )
        .await,
    )
    .await;
    let paired = json_body(
        call(
            &local,
            "POST",
            "/api/v1/work/pair",
            None,
            Some(&json!({"code":invite["code"]})),
            None,
        )
        .await,
    )
    .await;
    let grant = paired["token"].as_str().unwrap();
    assert_eq!(
        call(&local, "GET", "/api/v1/work/me", Some(grant), None, None)
            .await
            .status(),
        StatusCode::OK
    );
    for path in [FEED, HOT] {
        assert_eq!(
            call(&local, "GET", path, Some(grant), None, Some("*"))
                .await
                .status(),
            StatusCode::UNAUTHORIZED
        );
    }
}

#[tokio::test]
async fn resume_is_a_read_only_uncached_snapshot() {
    let app = app(Some(OWNER)).await;
    let owner = Some(OWNER);
    assert_eq!(
        call(
            &app,
            "GET",
            "/api/v1/sessions/missing/resume",
            owner,
            None,
            None
        )
        .await
        .status(),
        StatusCode::NOT_FOUND
    );
    let forged_origin = json!({"agent_id":"leader", "prompt":"test", "source":"web"});
    assert_eq!(
        call(
            &app,
            "POST",
            "/api/v1/tasks",
            owner,
            Some(&forged_origin),
            None
        )
        .await
        .status(),
        StatusCode::BAD_REQUEST
    );
    let session = post_doc(&app, "/api/v1/sessions", &json!({"agent_id":"leader"})).await;
    let id = session["id"].as_str().unwrap();
    let base = format!("/api/v1/sessions/{id}");
    post_doc(
        &app,
        &format!("{base}/messages"),
        &json!({"role":"user","content":"Carry this turn forward"}),
    )
    .await;
    let path = format!("{base}/resume");
    let response = call(&app, "GET", &path, owner, None, None).await;
    assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
    let snapshot = json_body(response).await;
    assert_eq!(snapshot["session"]["id"], id);
    assert_eq!(
        snapshot["messages"][0]["excerpt"],
        "Carry this turn forward"
    );
    assert_eq!(snapshot["partial_output_included"], false);
    assert_eq!(
        json_body(call(&app, "GET", &path, owner, None, None).await).await,
        snapshot
    );
}

#[tokio::test]
async fn paginates_feed_and_rejects_key_reuse_or_invalid_input() {
    let app = app(Some(OWNER)).await;
    let mut entry = json!({"agent_id":"leader", "source":"fixture", "event_key":"a", "kind":"notice", "title":"Ready"});
    let first = post_doc(&app, FEED, &entry).await;
    assert_eq!(first["body"], "");
    assert_eq!(first, post_doc(&app, FEED, &entry).await);
    entry["title"] = json!("changed");
    assert_eq!(
        call(&app, "POST", FEED, Some(OWNER), Some(&entry), None)
            .await
            .status(),
        StatusCode::CONFLICT
    );
    entry["event_key"] = json!("b");
    let second = post_doc(&app, FEED, &entry).await;
    entry["agent_id"] = json!(null);
    post_doc(&app, FEED, &entry).await;
    let page = json_body(
        call(
            &app,
            "GET",
            "/api/v1/feed?agent_id=leader&limit=1",
            Some(OWNER),
            None,
            None,
        )
        .await,
    )
    .await;
    assert_eq!(page["items"], json!([second]));
    let next = page["next_before"].as_i64().unwrap();
    let page = json_body(
        call(
            &app,
            "GET",
            &format!("{FEED}?agent_id=leader&limit=1&before={next}"),
            Some(OWNER),
            None,
            None,
        )
        .await,
    )
    .await;
    assert_eq!(page, json!({"items":[first], "next_before":null}));
    for query in [
        "limit=0",
        "limit=101",
        "before=-1",
        "limit=abc",
        "role=owner",
        "agent_id=%20bad",
    ] {
        assert_eq!(
            call(
                &app,
                "GET",
                &format!("{FEED}?{query}"),
                Some(OWNER),
                None,
                None
            )
            .await
            .status(),
            StatusCode::BAD_REQUEST
        );
    }
    for reserved in ["cuemesh.run", "multica.feed"] {
        entry["source"] = json!(reserved);
        assert_eq!(
            call(&app, "POST", FEED, Some(OWNER), Some(&entry), None)
                .await
                .status(),
            StatusCode::BAD_REQUEST
        );
    }
    entry["source"] = json!("fixture");
    entry["body"] = json!("#".repeat(4097));
    assert_eq!(
        call(&app, "POST", FEED, Some(OWNER), Some(&entry), None)
            .await
            .status(),
        StatusCode::BAD_REQUEST
    );
    entry["body"] = json!("#".repeat(40 * 1024));
    assert_eq!(
        call(&app, "POST", FEED, Some(OWNER), Some(&entry), None)
            .await
            .status(),
        StatusCode::PAYLOAD_TOO_LARGE
    );
    entry["body"] = json!("");
    entry["access_token"] = json!("unsupported");
    assert_eq!(
        call(&app, "POST", FEED, Some(OWNER), Some(&entry), None)
            .await
            .status(),
        StatusCode::UNPROCESSABLE_ENTITY
    );
}

#[tokio::test]
async fn invalidates_only_appropriate_hot_responses_and_forgets_in_scope() {
    let primary = app(Some(OWNER)).await;
    let owner = Some(OWNER);
    let note = json!({"source":"owner","event_key":"a","content":"One"});
    let first = post_doc(&primary, MEMORY, &note).await;
    assert_eq!(first, post_doc(&primary, MEMORY, &note).await);
    let mut changed = note.clone();
    changed["content"] = json!("new");
    assert_eq!(
        call(&primary, "POST", MEMORY, owner, Some(&changed), None)
            .await
            .status(),
        StatusCode::CONFLICT
    );
    let important = json!({"source":"owner","event_key":"b","content":"Two","priority":100});
    let second = post_doc(&primary, MEMORY, &important).await;
    let other = "/api/v1/agents/other/memory";
    post_doc(&primary, other, &note).await;
    post_doc(&primary, other, &important).await;
    let limit_1 = format!("{HOT}?limit=1");
    let page = call(&primary, "GET", &limit_1, owner, None, None).await;
    let tag = page.headers()[header::ETAG].to_str().unwrap().to_owned();
    assert_eq!(page.headers()[header::CACHE_CONTROL], "private, no-cache");
    assert_eq!(json_body(page).await["items"], json!([second]));
    let matched = call(
        &primary,
        "GET",
        &limit_1,
        owner,
        None,
        Some(&format!("\"old\", W/{tag}")),
    )
    .await;
    assert_eq!(matched.status(), StatusCode::NOT_MODIFIED);
    assert_eq!(matched.headers()[header::ETAG], tag);
    assert_eq!(
        matched.headers()[header::CACHE_CONTROL],
        "private, no-cache"
    );
    assert!(to_bytes(matched.into_body(), 1).await.unwrap().is_empty());
    assert_eq!(
        call(&primary, "GET", HOT, owner, None, Some(&tag))
            .await
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        call(
            &primary,
            "GET",
            &format!("{other}/hot?limit=1"),
            owner,
            None,
            Some(&tag)
        )
        .await
        .status(),
        StatusCode::OK
    );
    for path in [
        format!("{HOT}?limit=33"),
        format!("{HOT}?limit=0"),
        format!("{HOT}?agent_id=other"),
    ] {
        assert_eq!(
            call(&primary, "GET", &path, owner, None, Some("*"))
                .await
                .status(),
            StatusCode::BAD_REQUEST
        );
    }
    let forget = format!("{MEMORY}/{}", second["id"]);
    assert_eq!(
        call(
            &primary,
            "DELETE",
            &format!("{other}/{}", second["id"]),
            owner,
            None,
            None
        )
        .await
        .status(),
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        call(&primary, "GET", &limit_1, owner, None, Some(&tag))
            .await
            .status(),
        StatusCode::NOT_MODIFIED
    );
    for _ in 0..2 {
        assert_eq!(
            call(&primary, "DELETE", &forget, owner, None, None)
                .await
                .status(),
            StatusCode::NO_CONTENT
        );
    }
    let refreshed = call(&primary, "GET", &limit_1, owner, None, Some(&tag)).await;
    assert_ne!(refreshed.headers()[header::ETAG], tag);
    assert_eq!(json_body(refreshed).await["items"], json!([first]));
    assert_eq!(
        call(&primary, "POST", MEMORY, owner, Some(&important), None)
            .await
            .status(),
        StatusCode::CONFLICT
    );
    let independent = app(Some(OWNER)).await;
    post_doc(&independent, MEMORY, &note).await;
    post_doc(&independent, MEMORY, &important).await;
    assert_eq!(
        call(&independent, "GET", &limit_1, owner, None, Some(&tag))
            .await
            .status(),
        StatusCode::OK
    );
}

#[tokio::test]
async fn operator_acknowledgement_is_scoped_idempotent_and_never_replays_work() {
    let state = state(Some(OWNER)).await;
    let store = state.store.clone();
    let protected = router(state);
    let body = json!({"resolution":"verified_safe_to_continue", "note":"Verified receipt; token=sensitive"});
    let local = app(None).await;
    let missing = "/api/v1/sessions/missing/reconciliations/missing";
    assert_eq!(
        call(&local, "GET", missing, None, None, None)
            .await
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        call(&local, "POST", missing, None, Some(&body), None)
            .await
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        call(&protected, "POST", missing, Some(OWNER), Some(&body), None)
            .await
            .status(),
        StatusCode::NOT_FOUND
    );
    let session = post_doc(
        &protected,
        "/api/v1/sessions",
        &json!({"agent_id":"leader"}),
    )
    .await;
    let id = session["id"].as_str().unwrap();
    let task = post_doc(
        &protected,
        "/api/v1/tasks",
        &json!({"agent_id":"leader", "session_id":id, "prompt":"inspect fixture"}),
    )
    .await;
    let run = task["id"].as_str().unwrap();
    let path = format!("/api/v1/sessions/{id}/reconciliations/{run}");
    let post = |doc: Value| {
        let (app, path) = (&protected, &path);
        async move { call(app, "POST", path, Some(OWNER), Some(&doc), None).await }
    };
    assert_eq!(post(body.clone()).await.status(), StatusCode::CONFLICT);
    let mut uncertain = store.get_task(run).await.unwrap().unwrap();
    uncertain.status = "failed".into();
    uncertain.last_error = Some(cuemesh_core::RECONCILIATION_REQUIRED_ERROR.into());
    uncertain.completed_at = Some(now());
    store.upsert_task(&uncertain).await.unwrap();
    assert_eq!(
        call(
            &protected,
            "POST",
            &format!("/api/v1/sessions/elsewhere/reconciliations/{run}"),
            Some(OWNER),
            Some(&body),
            None
        )
        .await
        .status(),
        StatusCode::NOT_FOUND
    );
    for bad_note in [" ".into(), "bad\0note".into(), "é".repeat(513)] {
        assert_eq!(
            post(json!({"resolution":"verified_safe_to_continue", "note":bad_note}))
                .await
                .status(),
            StatusCode::BAD_REQUEST
        );
    }
    for bad in [
        json!({"resolution":"retry", "note":"do not"}),
        json!({"resolution":"verified_safe_to_continue", "note":"ok", "launch":true}),
    ] {
        assert_eq!(post(bad).await.status(), StatusCode::UNPROCESSABLE_ENTITY);
    }
    assert_eq!(
        call(&protected, "GET", &path, Some(OWNER), None, None)
            .await
            .status(),
        StatusCode::NOT_FOUND
    );
    let first = post(body.clone()).await;
    assert_eq!(first.headers()[header::CACHE_CONTROL], "no-store");
    let receipt = json_body(first).await;
    assert_eq!(receipt["note"], "Verified receipt; token=[REDACTED]");
    let recovered = call(&protected, "GET", &path, Some(OWNER), None, None).await;
    assert_eq!(recovered.headers()[header::CACHE_CONTROL], "no-store");
    assert_eq!(json_body(recovered).await, receipt);
    assert_eq!(
        call(
            &protected,
            "GET",
            &format!("/api/v1/sessions/elsewhere/reconciliations/{run}"),
            Some(OWNER),
            None,
            None
        )
        .await
        .status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(receipt, json_body(post(body).await).await);
    assert_eq!(
        post(json!({"resolution":"verified_safe_to_continue", "note":"different"}))
            .await
            .status(),
        StatusCode::CONFLICT
    );
    let snap = store.session_resume(id).await.unwrap();
    assert_eq!(snap["needs_reconciliation"], false);
    assert_eq!(
        snap["recent_terminal_tasks"][0]["reconciliation_acknowledged"],
        true
    );
    assert!(snap["active_tasks"].as_array().unwrap().is_empty());
    assert_eq!(store.get_task(run).await.unwrap().unwrap().status, "failed");
}
