use super::*;
use crate::{gateway::usage::AttemptMeta, AppState};
use axum::{
    body::{to_bytes, Body, Bytes},
    routing::post,
    Router,
};
use cuemesh_core::Directory;
use cuemesh_manifest::ManifestSet;
use cuemesh_persist::{RelationalStore, Store};
use futures_util::StreamExt;
use std::{sync::Arc, time::Duration};
use tokio::time::timeout;

async fn state() -> AppState {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("cuemesh.yaml"),
        "apiVersion: cuemesh.dev/v1\nkind: Team\nmetadata: { name: native-test }\nagents: []\n",
    )
    .unwrap();
    let directory = Directory::new(ManifestSet::load(dir.path()).unwrap());
    let store = Arc::new(RelationalStore::open_memory().unwrap());
    store.migrate().await.unwrap();
    AppState::new(directory, store, "local", "127.0.0.1:0", None).unwrap()
}

fn attempt(state: &AppState) -> Attempt {
    Attempt::start(
        state,
        AttemptMeta {
            app: "sample".into(),
            route: "assistant".into(),
            service: "mock".into(),
            model: "upstream-model".into(),
            source: "native".into(),
            agent_id: "sample".into(),
            ..Default::default()
        },
    )
    .unwrap()
}

async fn mock(api: Api, app: Router) -> Route {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/pinned", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let (protocol, capability) = match api {
        Api::Chat => ("openai", "chat.completions"),
        Api::Responses => ("openai", "responses"),
        Api::Messages => ("anthropic", "messages"),
    };
    Route {
        url,
        client: reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap(),
        protocol: protocol.into(),
        capability: capability.into(),
        alias: "assistant".into(),
        model: "upstream-model".into(),
        secret: "fixture-upstream-key".into(),
    }
}

async fn text(response: Response) -> String {
    let body = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    String::from_utf8(body.to_vec()).unwrap()
}

#[tokio::test]
async fn native_json_keeps_tool_contracts_and_only_sends_connection_auth() {
    let state = state().await;
    for api in [Api::Chat, Api::Responses, Api::Messages] {
        let (payload, result) = match api {
            Api::Chat => (
                json!({"messages":[{"role":"user","content":"status"}],"tools":[{"type":"function","function":{"name":"status"}}]}),
                json!({"choices":[{"message":{"tool_calls":[{"id":"call","type":"function","function":{"name":"status","arguments":"{}"}}]}}],"usage":{"prompt_tokens":7,"completion_tokens":2}}),
            ),
            Api::Responses => (
                json!({"input":"status","tools":[{"type":"function","name":"status","parameters":{"type":"object"}}]}),
                json!({"output":[{"type":"function_call","call_id":"call","name":"status","arguments":"{}"}],"usage":{"input_tokens":7,"output_tokens":2,"cost_micros":42}}),
            ),
            Api::Messages => (
                json!({"max_tokens":40,"messages":[{"role":"user","content":"status"}],"tools":[{"name":"status","input_schema":{"type":"object"}}]}),
                json!({"content":[{"type":"tool_use","id":"call","name":"status","input":{}}],"usage":{"input_tokens":7,"output_tokens":2,"cost_micros":42}}),
            ),
        };
        let mut request = payload.clone();
        request["model"] = json!("assistant");
        let mut upstream = payload;
        upstream["model"] = json!("upstream-model");
        if api == Api::Responses {
            upstream["store"] = json!(false);
        }
        let length = upstream.to_string().len();
        let mut expected = result.clone();
        expected["model"] = json!("assistant");
        let app = Router::new().route(
            "/pinned",
            post(
                move |headers: HeaderMap, Json(body): Json<Value>| async move {
                    assert_eq!(body, upstream);
                    for name in [
                        "cookie",
                        "openai-organization",
                        "x-forwarded-for",
                        "x-target-url",
                    ] {
                        assert!(!headers.contains_key(name));
                    }
                    if api == Api::Messages {
                        assert_eq!(headers["x-api-key"], "fixture-upstream-key");
                        assert_eq!(headers["anthropic-version"], "2023-06-01");
                        assert!(!headers.contains_key(header::AUTHORIZATION));
                    } else {
                        assert_eq!(
                            headers[header::AUTHORIZATION],
                            "Bearer fixture-upstream-key"
                        );
                        assert!(!headers.contains_key("x-api-key"));
                    }
                    let mut response = result;
                    response["model"] = json!("upstream-model");
                    ([(header::SET_COOKIE, "private")], Json(response))
                },
            ),
        );
        let route = mock(api, app).await;
        let mut headers = HeaderMap::new();
        for name in [
            "authorization",
            "cookie",
            "x-api-key",
            "openai-organization",
            "x-forwarded-for",
            "x-target-url",
        ] {
            headers.insert(name, HeaderValue::from_static("client-only"));
        }
        let guard = attempt(&state);
        let id = guard.id().to_owned();
        let response = forward(route, headers, request, guard).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert!(!response.headers().contains_key(header::SET_COOKIE));
        assert_eq!(
            serde_json::from_str::<Value>(&text(response).await).unwrap(),
            expected
        );
        let record = state
            .store
            .list_usage()
            .await
            .unwrap()
            .into_iter()
            .find(|r| r.id == id)
            .unwrap();
        assert_eq!((record.input_tokens, record.output_tokens), (7, 2));
        if api != Api::Chat {
            assert_eq!(record.cost_micros, 42);
        }
        assert_eq!(record.input_bytes, length as i64);
        assert!(record.output_bytes > 0);
    }
}

async fn stream_response(state: &AppState, api: Api, frames: &'static str) -> Response {
    let app = Router::new().route(
        "/pinned",
        post(move |Json(body): Json<Value>| async move {
            assert_eq!(body["stream"], true);
            if api == Api::Chat {
                assert_eq!(body["stream_options"]["include_usage"], true);
            }
            (
                [(header::CONTENT_TYPE, "text/event-stream; charset=utf-8")],
                frames,
            )
        }),
    );
    forward(
        mock(api, app).await,
        HeaderMap::new(),
        json!({"model":"assistant","stream":true}),
        attempt(state),
    )
    .await
}

#[tokio::test]
async fn streaming_native_tools_terminal_frames_and_cumulative_usage() {
    let state = state().await;
    let cases = [
        (Api::Messages,concat!(
            "event: message_start\r\ndata: {\"type\":\"message_start\",\r\ndata: \"message\":{\"model\":\"upstream-model\",\"usage\":{\"input_tokens\":3,\"cache_read_input_tokens\":2,\"cache_creation_input_tokens\":2}}}\r\n\r\n",
            "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{}\"}}\n\n",
            "data: {\"type\":\"message_delta\",\"usage\":{\"output_tokens\":1}}\n\n",
            "data: {\"type\":\"message_delta\",\"usage\":{\"output_tokens\":2}}\n\n",
            "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"
        ),"input_json_delta","message_stop"),
        (Api::Responses,concat!(
            "event: response.function_call_arguments.delta\ndata: {\"type\":\"response.function_call_arguments.delta\",\"delta\":\"{}\"}\n\n",
            "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"model\":\"upstream-model\",\"usage\":{\"input_tokens\":7,\"output_tokens\":2}}}\n\n"
        ),"function_call_arguments.delta","response.completed"),
        (Api::Chat,concat!(
            "data: {\"model\":\"upstream-model\",\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0}]}}]}\n\n",
            "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":7,\"completion_tokens\":2}}\n\n",
            "data: [DONE]\n\n"
        ),"tool_calls","[DONE]"),
    ];
    for (api, frames, tool, terminal) in cases {
        let response = stream_response(&state, api, frames).await;
        assert_eq!(response.status(), StatusCode::OK);
        let body = text(response).await;
        assert!(body.contains(tool) && body.contains(terminal));
        assert!(body.contains("assistant") && !body.contains("upstream-model"));
        assert!(!body.contains("error"));
    }
    let usage = state.store.list_usage().await.unwrap();
    assert_eq!(usage.len(), 3);
    for record in usage {
        assert_eq!((record.input_tokens, record.output_tokens), (7, 2));
        assert!(cases
            .iter()
            .any(|(_, frames, _, _)| frames.len() == record.output_bytes as usize));
    }
}

async fn outcomes(state: &AppState) -> Vec<String> {
    state
        .store
        .usage_page(cuemesh_core::usage::UsageFilter {
            limit: 20,
            ..Default::default()
        })
        .await
        .unwrap()
        .records
        .into_iter()
        .map(|entry| entry.details.outcome)
        .collect()
}

#[tokio::test]
async fn downstream_drop_cancels_live_upstream_and_preserves_partial_usage() {
    let state = state().await;
    let (tx, rx) = tokio::sync::mpsc::channel::<Result<Bytes, std::convert::Infallible>>(1);
    tx.send(Ok(Bytes::from_static(
        b"data: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":13}}}\n\n",
    )))
    .await
    .unwrap();
    let rx = Arc::new(tokio::sync::Mutex::new(Some(rx)));
    let app = Router::new().route(
        "/pinned",
        post(move || async move {
            let stream =
                tokio_stream::wrappers::ReceiverStream::new(rx.lock().await.take().unwrap());
            (
                [(header::CONTENT_TYPE, "text/event-stream")],
                Body::from_stream(stream),
            )
        }),
    );
    let route = mock(Api::Messages, app).await;
    let response = forward(
        route,
        HeaderMap::new(),
        json!({"model":"assistant","stream":true}),
        attempt(&state),
    )
    .await;
    let mut body = response.into_body().into_data_stream();
    let first = timeout(Duration::from_secs(2), body.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(std::str::from_utf8(&first)
        .unwrap()
        .contains("message_start"));
    assert!(outcomes(&state).await.is_empty());
    drop(body);
    timeout(Duration::from_secs(2), tx.closed()).await.unwrap();
    timeout(Duration::from_secs(2), async {
        while outcomes(&state).await.is_empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(outcomes(&state).await, ["cancelled"]);
    assert_eq!(state.store.list_usage().await.unwrap()[0].input_tokens, 13);
}

#[tokio::test]
async fn redacts_http_errors_bad_success_responses_and_stream_failures() {
    let state = state().await;
    for (status, expected) in [
        (StatusCode::TOO_MANY_REQUESTS, StatusCode::TOO_MANY_REQUESTS),
        (StatusCode::OK, StatusCode::BAD_GATEWAY),
        (StatusCode::TEMPORARY_REDIRECT, StatusCode::BAD_GATEWAY),
    ] {
        let app = Router::new().route(
            "/pinned",
            post(move || async move {
                (
                    status,
                    [(header::LOCATION, "/private")],
                    Json(json!({"diagnostic":"do not echo fixture-upstream-key"})),
                )
            }),
        );
        let response = forward(
            mock(Api::Messages, app).await,
            HeaderMap::new(),
            json!({"model":"assistant"}),
            attempt(&state),
        )
        .await;
        assert_eq!(response.status(), expected);
        assert!(!response.headers().contains_key(header::LOCATION));
        let data = text(response).await;
        assert!(!data.contains("fixture-upstream-key"));
        assert_eq!(
            serde_json::from_str::<Value>(&data).unwrap()["type"],
            "error"
        );
    }
    for (api,frames) in [
        (Api::Chat,"data: {\"choices\":[]}\n\n"),
        (Api::Messages,"event: error\ndata: {\"type\":\"error\",\"error\":{\"message\":\"private\"}}\n\n"),
        (Api::Responses,"event: response.failed\ndata: {\"type\":\"response.failed\",\"response\":{\"error\":{\"message\":\"private\"}}}\n\n"),
        (Api::Chat,"data: private\n\n"),
    ] {
        let body = text(stream_response(&state,api,frames).await).await;
        assert!(body.contains("error"));
        assert!(!body.contains("private") && !body.contains("[DONE]"));
    }
    assert_eq!(outcomes(&state).await, ["error"; 7]);
}

#[tokio::test]
async fn timeout_and_large_nonstream_responses_fail_closed() {
    let state = state().await;
    let app = Router::new().route(
        "/pinned",
        post(|| async { std::future::pending::<()>().await }),
    );
    let mut route = mock(Api::Chat, app).await;
    route.client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_millis(80))
        .build()
        .unwrap();
    let response = forward(
        route,
        HeaderMap::new(),
        json!({"model":"assistant"}),
        attempt(&state),
    )
    .await;
    assert_eq!(response.status(), StatusCode::GATEWAY_TIMEOUT);
    let large = Router::new().route(
        "/pinned",
        post(|| async { Json(json!({"choices":["x".repeat(MAX_JSON)]})) }),
    );
    let response = forward(
        mock(Api::Chat, large).await,
        HeaderMap::new(),
        json!({"model":"assistant"}),
        attempt(&state),
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    assert_eq!(outcomes(&state).await, ["error"; 2]);
}

#[tokio::test]
async fn refuses_hosted_execution_and_shared_state_before_dispatch() {
    let route = mock(Api::Responses, Router::new()).await;
    for mut request in [
        json!({"model":"assistant","background":true}),
        json!({"model":"assistant","store":true}),
        json!({"model":"assistant","previous_response_id":"other"}),
        json!({"model":"assistant","input":[{"type":"item_reference","id":"other"}]}),
        json!({"model":"assistant","tools":[{"type":"mcp"}]}),
        json!({"model":"other"}),
    ] {
        assert_eq!(
            Api::Responses.prepare(&mut request, &route),
            Err(StatusCode::BAD_REQUEST)
        );
    }
}

// Exercise the published bindings through the real server router. Only the
// origins, credentials and vendor model placeholders are replaced.
#[tokio::test]
async fn documented_config_serves_both_clients_concurrently() {
    use axum::http::Request;
    use tower::ServiceExt;

    let mut state = state().await;
    let fixture = Router::new()
        .route(
            "/v1/chat/completions",
            post(|Json(v): Json<Value>| async move {
                assert_eq!(v["model"], "chatter");
                Json(json!({"model":"chatter","choices":[]}))
            }),
        )
        .route(
            "/v1/responses",
            post(|Json(v): Json<Value>| async move {
                assert_eq!(v["model"], "chatter");
                Json(json!({"model":"chatter","output":[]}))
            }),
        )
        .route(
            "/v1/messages",
            post(|Json(v): Json<Value>| async move {
                assert_eq!(v["model"], "critic");
                Json(json!({"model":"critic","content":[]}))
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, fixture).await.unwrap() });

    let token = format!("cmgw_{}", uuid::Uuid::new_v4().simple());
    let guide = include_str!("../../../../../docs/model-gateway.md");
    let config = guide
        .split("```json")
        .nth(1)
        .unwrap()
        .split("```")
        .next()
        .unwrap()
        .replace("<application-key-sha256>", &crate::gateway::hash(&token))
        .replace("<openai-model>", "chatter")
        .replace("<anthropic-model>", "critic");
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("gateway.json");
    let mut config: Value = serde_json::from_str(&config).unwrap();
    for connection in config["connections"].as_array_mut().unwrap() {
        connection["origin"] = json!(origin);
    }
    std::fs::write(&file, config.to_string()).unwrap();
    state.gateway.path = Some(file);
    for name in ["EXAMPLE_OPENAI_KEY", "EXAMPLE_ANTHROPIC_KEY"] {
        state
            .scope
            .account_secrets
            .write()
            .unwrap()
            .insert(name.into(), "fixture-upstream-key".into());
    }
    let app = crate::router(state.clone());
    let listed = app
        .clone()
        .oneshot(
            Request::get("/v1/models")
                .header(header::AUTHORIZATION, format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(listed.status(), StatusCode::OK);
    let models: Value = serde_json::from_str(&text(listed).await).unwrap();
    assert_eq!(models["data"].as_array().unwrap().len(), 2);

    let requests = [
        ("/v1/chat/completions", "writer", "choices"),
        ("/v1/responses", "writer", "output"),
        ("/v1/messages", "reviewer", "content"),
    ]
    .into_iter()
    .map(|(path, alias, key)| {
        let mut request = Request::post(path).header(header::CONTENT_TYPE, "application/json");
        request = if alias == "reviewer" {
            request.header("x-api-key", &token)
        } else {
            request.header(header::AUTHORIZATION, format!("Bearer {token}"))
        };
        let response = app.clone().oneshot(
            request
                .body(Body::from(json!({"model":alias}).to_string()))
                .unwrap(),
        );
        async move {
            let response = response.await.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let received: Value = serde_json::from_str(&text(response).await).unwrap();
            assert_eq!(received["model"], alias);
            assert!(received[key].is_array());
        }
    });
    futures_util::future::join_all(requests).await;
    assert_eq!(outcomes(&state).await, ["success"; 3]);
}
