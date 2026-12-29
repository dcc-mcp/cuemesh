use super::*;
use crate::{context_recall::tests::state, router};
use axum::{
    body::{to_bytes, Body},
    http::{header, Request, StatusCode},
    Router,
};
use tower::ServiceExt;

const URL: &str = "/api/v1/settings/preferences";
const OWNER: &str = "owner-fixture";

fn pin() -> Value {
    json!({"skillId":"scene-inspect","agentId":"lead-agent","host":"custom-host",
        "phase":"custom-stage","group":"quick-bar"})
}

fn home() -> Value {
    json!({"skillPhase":"custom-stage","skillPins":[pin()]})
}

#[tokio::test]
async fn tenant_tokens_select_independent_pins_and_revisions() {
    let temp = tempfile::tempdir().unwrap();
    let state = state()
        .await
        .with_accounts_directory(temp.path().join("accounts"));
    let app = router(state);
    let mut tokens = Vec::new();
    for id in ["alpha", "beta"] {
        let req = Request::post("/api/v1/accounts")
            .header(header::AUTHORIZATION, format!("Bearer {OWNER}"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(json!({"id":id}).to_string()))
            .unwrap();
        let result = app.clone().oneshot(req).await.unwrap();
        assert_eq!(result.status(), StatusCode::CREATED);
        let payload: Value =
            serde_json::from_slice(&to_bytes(result.into_body(), 65536).await.unwrap()).unwrap();
        tokens.push(payload["token"].as_str().unwrap().to_owned());
    }
    let (tag_a, _) = save(&app, &tokens[0], "\"0\"", json!({"assistant_home":home()})).await;
    for token in [tokens[1].as_str(), OWNER] {
        let (status, tag, value) = call(&app, token, None, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(tag.as_deref(), Some("\"0\""));
        assert_eq!(value.get("assistant_home"), Some(&Value::Null));
    }
    let (tag_b, _) = save(
        &app,
        &tokens[1],
        "\"0\"",
        json!({"assistant_home":{"skillPhase":"stage-b"}}),
    )
    .await;
    assert_eq!(tag_a, tag_b);
    assert_eq!(
        call(&app, &tokens[0], None, None).await.2["assistant_home"],
        home()
    );
    assert_eq!(
        call(&app, &tokens[1], None, None).await.2["assistant_home"],
        json!({"skillPhase":"stage-b","skillPins":[]})
    );
}

async fn call(
    app: &Router,
    token: &str,
    tag: Option<&str>,
    patch: Option<Value>,
) -> (StatusCode, Option<String>, Value) {
    let mut req = Request::builder()
        .method(if patch.is_some() { "PATCH" } else { "GET" })
        .uri(URL)
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .header(header::CONTENT_TYPE, "application/json");
    if let Some(tag) = tag {
        req = req.header(header::IF_MATCH, tag);
    }
    let body = patch.map_or_else(Body::empty, |v| Body::from(v.to_string()));
    let response = app.clone().oneshot(req.body(body).unwrap()).await.unwrap();
    let status = response.status();
    let etag = response
        .headers()
        .get(header::ETAG)
        .map(|s| s.to_str().unwrap().to_owned());
    let bytes = to_bytes(response.into_body(), 65536).await.unwrap();
    (
        status,
        etag,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

async fn save(app: &Router, token: &str, tag: &str, patch: Value) -> (String, Value) {
    let (status, next, body) = call(app, token, Some(tag), Some(patch)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    (next.unwrap(), body)
}

#[tokio::test]
async fn old_schema_round_trip_preserves_other_preferences_and_unknown_stored_fields() {
    let state = state().await;
    let old = json!({"theme":"dark","locale":"zh-CN","default_agent_id":"existing",
        "scheduler_concurrency":{"alpha":2,"beta":3},"legacy_field":{"version":1}});
    state
        .store
        .merge_settings("preferences", 0, old.clone())
        .await
        .unwrap();
    let app = router(state.clone());
    let (status, tag, initial) = call(&app, OWNER, None, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(tag.as_deref(), Some("\"1\""));
    assert_eq!(initial.get("assistant_home"), Some(&Value::Null));
    assert!(initial.get("legacy_field").is_none());

    let (tag, reply) = save(&app, OWNER, &tag.unwrap(), json!({"assistant_home":home()})).await;
    assert_eq!(tag, "\"2\"");
    assert_eq!(reply["assistant_home"], home());
    let (revision, stored) = state.store.settings("preferences").await.unwrap();
    assert_eq!(revision, 2);
    let mut expected = old;
    expected["assistant_home"] = home();
    assert_eq!(stored, expected);
    assert_eq!(
        call(&router(state.clone()), OWNER, None, None).await.2,
        reply
    );

    let (tag, reply) = save(
        &app,
        OWNER,
        &tag,
        json!({"theme":"light","scheduler_concurrency":{"beta":null}}),
    )
    .await;
    assert_eq!(reply["assistant_home"], home());
    assert_eq!(reply["scheduler_concurrency"], json!({"alpha":2}));
    let (tag, reply) = save(
        &app,
        OWNER,
        &tag,
        json!({"assistant_home":{"skillPhase":"review_stage"},"locale":"en-US"}),
    )
    .await;
    assert_eq!(
        reply["assistant_home"],
        json!({"skillPhase":"review_stage","skillPins":[pin()]})
    );
    assert_eq!(reply["locale"], "en-US");
    let (tag, reply) = save(
        &app,
        OWNER,
        &tag,
        json!({"assistant_home":{"skillPins":[]}}),
    )
    .await;
    assert_eq!(
        reply["assistant_home"],
        json!({"skillPhase":"review_stage","skillPins":[]})
    );
    let (_, reply) = save(&app, OWNER, &tag, json!({"assistant_home":null})).await;
    assert_eq!(reply.get("assistant_home"), Some(&Value::Null));
    assert_eq!(reply["default_agent_id"], "existing");
    assert_eq!(reply["theme"], "light");
    assert_eq!(
        state.store.settings("preferences").await.unwrap().1["legacy_field"]["version"],
        1
    );
}

#[tokio::test]
async fn revision_required_and_concurrent_writers_cannot_lose_an_update() {
    let app = router(state().await);
    let body = json!({"assistant_home":home()});
    assert_eq!(
        call(&app, "foreign", None, None).await.0,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        call(&app, OWNER, None, Some(body.clone())).await.0,
        StatusCode::PRECONDITION_REQUIRED
    );
    assert_eq!(
        call(&app, OWNER, Some("0"), Some(body.clone())).await.0,
        StatusCode::BAD_REQUEST
    );
    let (one, two) = tokio::join!(
        call(&app, OWNER, Some("\"0\""), Some(body)),
        call(
            &app,
            OWNER,
            Some("\"0\""),
            Some(json!({"assistant_home":{"skillPhase":"stage-b"}}))
        )
    );
    let (winner, loser) = if one.0 == StatusCode::OK {
        (one, two)
    } else {
        (two, one)
    };
    assert_eq!(winner.0, StatusCode::OK);
    assert_eq!(winner.1.as_deref(), Some("\"1\""));
    assert_eq!(loser.0, StatusCode::PRECONDITION_FAILED);
    assert_eq!(call(&app, OWNER, None, None).await, winner);
    let clear = json!({"assistant_home":null});
    assert_eq!(
        call(&app, OWNER, Some("\"0\""), Some(clear)).await.0,
        StatusCode::PRECONDITION_FAILED
    );
    assert_eq!(call(&app, OWNER, None, None).await, winner);
}

#[tokio::test]
async fn rejects_unbounded_and_non_identifier_data_without_echo_or_partial_write() {
    let state = state().await;
    let app = router(state.clone());
    let mut bad = vec![
        json!({}),
        json!(true),
        json!([]),
        json!("not-a-home"),
        json!({"skillPhase":"Upper"}),
        json!({"skillPhase":"bad/stage"}),
        json!({"skillPhase":"-leading"}),
        json!({"skillPins":null}),
        json!({"skillPins":{}}),
        json!({"skillPins":[pin(),null]}),
        json!({"skillPins":[{}]}),
        json!({"skillPins":vec![pin();PIN_LIMIT+1]}),
        json!({"skillPhase":"stage-a","prompt":"never-echo"}),
        json!({"skill_pins":[]}),
        json!({"skillPhase":"stage-a","model":"never-echo"}),
    ];
    for (key, val) in [
        ("skillId", json!("")),
        ("skillId", json!("Upper")),
        ("skillId", json!("a--b")),
        ("skillId", json!("-abc")),
        ("skillId", json!("abc-")),
        ("skillId", json!("a".repeat(65))),
        ("skillId", json!("$script")),
        ("skillId", json!("../file")),
        ("skillId", json!("a\nb")),
        ("agentId", json!("a".repeat(97))),
        ("agentId", json!("a..b")),
        ("agentId", json!("_a")),
        ("agentId", json!("C:\\file")),
        ("agentId", json!("write code")),
        ("agentId", json!(7)),
        ("host", json!("*")),
        ("host", json!("UpperHost")),
        ("host", json!("host/path")),
        ("host", json!("-bad")),
        ("host", json!("_bad")),
        ("host", json!("a".repeat(65))),
        ("group", json!("Bad Group")),
        ("group", json!("a.b")),
        ("phase", json!("Upper")),
        ("phase", json!("a/b")),
        ("phase", json!(null)),
        ("prompt", json!("never-echo")),
        ("path", json!("/tmp/never-echo")),
        ("permissions", json!(true)),
        ("model", json!("never-echo")),
        ("script", json!("never-echo")),
        ("tools", json!([])),
    ] {
        let mut row = pin();
        row[key] = val;
        bad.push(json!({"skillPins":[pin(),row]}));
    }
    for home in bad {
        let (status, _, error) = call(
            &app,
            OWNER,
            Some("\"0\""),
            Some(json!({"theme":"dark","assistant_home":home})),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{home}");
        assert!(!error.to_string().contains("never-echo"));
    }
    assert_eq!(
        state.store.settings("preferences").await.unwrap(),
        (0, json!({}))
    );
}

#[tokio::test]
async fn custom_hosts_stages_groups_and_nullable_phase_work_without_product_defaults() {
    let app = router(state().await);
    let mut boundary = pin();
    boundary["skillId"] = json!("a".repeat(64));
    boundary["agentId"] = json!(format!("A._:-{}", "0".repeat(91)));
    boundary["host"] = json!("acme_workstation-2");
    boundary["phase"] = json!("custom_phase");
    let mut second_group = boundary.clone();
    second_group["group"] = json!("drawer_items");
    let (tag, reply) = save(
        &app,
        OWNER,
        "\"0\"",
        json!({"assistant_home":{"skillPins":[boundary,second_group,boundary]}}),
    )
    .await;
    // Unset phase remains null rather than injecting a product-specific default.
    assert_eq!(
        reply["assistant_home"],
        json!({"skillPhase":null,"skillPins":[boundary,second_group]})
    );
    let pins: Vec<_> = (0..PIN_LIMIT)
        .map(|i| {
            let mut row = pin();
            row["phase"] = json!(format!("stage-{i}"));
            row["host"] = json!(format!("host_{i}"));
            row["group"] = json!(format!("group-{i}"));
            row["skillId"] = json!(format!("item-{i}"));
            row
        })
        .collect();
    let (tag, reply) = save(
        &app,
        OWNER,
        &tag,
        json!({"assistant_home":{"skillPhase":"stage-0","skillPins":pins}}),
    )
    .await;
    assert_eq!(reply["assistant_home"]["skillPins"], json!(pins));
    let (_, cleared_phase) = save(
        &app,
        OWNER,
        &tag,
        json!({"assistant_home":{"skillPhase":null}}),
    )
    .await;
    assert_eq!(cleared_phase["assistant_home"]["skillPhase"], Value::Null);
    assert_eq!(cleared_phase["assistant_home"]["skillPins"], json!(pins));
}

#[tokio::test]
async fn invalid_history_is_invisible_and_can_be_replaced_without_resurrecting_raw_fields() {
    let state = state().await;
    let app = router(state.clone());
    let mut damaged = home();
    damaged["script"] = json!("never-echo");
    let original = json!({"assistant_home":damaged,"theme":"dark","legacy":123});
    state
        .store
        .merge_settings("preferences", 0, original.clone())
        .await
        .unwrap();
    let (_, _, read) = call(&app, OWNER, None, None).await;
    assert_eq!(read.get("assistant_home"), Some(&Value::Null));
    assert_eq!(
        state.store.settings("preferences").await.unwrap(),
        (1, original)
    );
    let (tag, changed) = save(&app, OWNER, "\"1\"", json!({"locale":"zh-CN"})).await;
    assert_eq!(changed.get("assistant_home"), Some(&Value::Null));
    let (_, fixed) = save(
        &app,
        OWNER,
        &tag,
        json!({"assistant_home":{"skillPhase":"stage-b"}}),
    )
    .await;
    assert_eq!(
        fixed["assistant_home"],
        json!({"skillPhase":"stage-b","skillPins":[]})
    );
    let (_, stored) = state.store.settings("preferences").await.unwrap();
    assert_eq!(stored["legacy"], 123);
    assert_eq!(stored["assistant_home"], fixed["assistant_home"]);
    assert!(!stored.to_string().contains("never-echo"));
    for bad in [
        json!({"skillPhase":"stage-b"}),
        json!({"skillPhase":123,"skillPins":[]}),
        json!({"skillPhase":"stage-b","skillPins":[pin(),{"prompt":"never-echo"}]}),
        json!({"skillPhase":"stage-b","skillPins":vec![pin();33]}),
    ] {
        assert!(project(&bad).is_none());
    }
}
