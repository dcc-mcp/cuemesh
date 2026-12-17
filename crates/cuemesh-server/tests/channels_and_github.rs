//! End-to-end integration tests for CueMesh Personal Agent Channels & GitHub Integration:
//! 1. Enterprise WeChat (`WeCom`): default `"cuemesh"` source ID, real `/ai/qc/generate` +
//!    `/ai/qc/query_result`, encrypted vault storage, WebSocket `aibot_subscribe` probe (pass & fail),
//!    and hot-started live WS connector (`ws_connected: true`).
//! 2. Personal WeChat (`Tencent iLink`): native Rust QR pairing (`get_bot_qrcode`), PIN verification
//!    (`/verify`), confirmed token vault encryption, and background `msg/notifystart` + `getupdates`
//!    live polling (`connected: true`).
//! 3. Unified GitHub Integration: PAT verification against `/user`, native GraphQL PR sync using
//!    default `involves:@me` (zero hardcoded orgs!), real PR Review & Merge REST calls, 1-click
//!    GitHub App Manifest (`prepare` -> `launch` -> `callback` conversions), and OAuth Device Flow.

use axum::body::Body;
use axum::extract::Query;
use axum::http::{Method, Request, StatusCode};
use axum::routing::{get, post, put};
use axum::Json;
use cuemesh_core::Directory;
use cuemesh_manifest::profile::resolve_profile;
use cuemesh_manifest::ManifestSet;
use cuemesh_persist::{SqliteStore, Store};
use cuemesh_server::{router, AppState};
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::fs;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::tempdir;
use tokio::net::TcpListener;
use tokio_tungstenite::accept_async;
use tokio_tungstenite::tungstenite::Message;
use tower::ServiceExt;

const TEAM_YAML: &str = r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata:
  name: channels-github-test
agents:
  - id: voxy-lead
    type: claude
    role: lead
    tags: [personal]
    entrypoints:
      acp:
        command: ["claude"]
        protocol: claude-cli
    capabilities:
      sessions: supported
      acp: supported
"#;

async fn build_app() -> (axum::Router, tempfile::TempDir) {
    let dir = tempdir().expect("tempdir");
    let manifest_dir = dir.path().join("manifests");
    let runtimes_dir = dir.path().join("runtimes");
    fs::create_dir_all(&manifest_dir).unwrap();
    fs::write(manifest_dir.join("team.cuemesh.yaml"), TEAM_YAML).unwrap();

    let set = ManifestSet::load(&manifest_dir).expect("load manifests");
    let resolved = resolve_profile("superagent", &set.team.plugins, &[], &[]).expect("profile");
    let db_path = dir.path().join("cuemesh.db");
    let store = Arc::new(SqliteStore::open(&db_path).expect("open sqlite"));
    store.migrate().await.expect("migrate");

    // Pin personal integration writes to this test's own state so concurrent
    // tests cannot overwrite each other's fixture credentials through the
    // process-wide CUEMESH_PERSONAL_DIR environment variable.
    let state = AppState::new(Directory::new(set), store, "local", "127.0.0.1:4318", None)
        .expect("state")
        .with_resolved_profile(resolved)
        .with_manifest_directory(manifest_dir)
        .with_runtimes_directory(runtimes_dir)
        .with_personal_directory(dir.path().join("personal_test"));

    (router(state), dir)
}

async fn send_json(
    app: &axum::Router,
    method: Method,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder().method(method).uri(uri);
    let req = if let Some(b) = body {
        builder = builder.header("content-type", "application/json");
        builder.body(Body::from(b.to_string())).unwrap()
    } else {
        builder.body(Body::empty()).unwrap()
    };
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
        .await
        .unwrap();
    let val = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, val)
}

async fn send_raw(app: &axum::Router, method: Method, uri: &str) -> (StatusCode, String) {
    let req = Request::builder()
        .method(method)
        .uri(uri)
        .body(Body::empty())
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
        .await
        .unwrap();
    (status, String::from_utf8_lossy(&bytes).into_owned())
}

#[tokio::test]
async fn wecom_wechat_and_github_end_to_end_flows() {
    let (app, _dir) = build_app().await;

    // =========================================================================
    // 1. Enterprise WeChat (WeCom): Official QR Scan + WS Probe + Hot WS Connect
    // =========================================================================
    let wecom_ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let wecom_ws_addr = wecom_ws_listener.local_addr().unwrap();
    let ws_task = tokio::spawn(async move {
        while let Ok((stream, _)) = wecom_ws_listener.accept().await {
            tokio::spawn(async move {
                let Ok(mut ws) = accept_async(stream).await else {
                    return;
                };
                while let Some(Ok(msg)) = ws.next().await {
                    if let Message::Text(txt) = msg {
                        let Ok(frame) = serde_json::from_str::<Value>(txt.as_ref()) else {
                            continue;
                        };
                        if frame.get("cmd").and_then(Value::as_str) == Some("aibot_subscribe") {
                            let req_id = frame
                                .pointer("/headers/req_id")
                                .and_then(Value::as_str)
                                .unwrap_or("");
                            let secret = frame
                                .pointer("/body/secret")
                                .and_then(Value::as_str)
                                .unwrap_or("");
                            let reply = if secret == "valid-wecom-secret-1234" {
                                json!({
                                    "headers": { "req_id": req_id },
                                    "errcode": 0,
                                    "errmsg": "ok"
                                })
                            } else {
                                json!({
                                    "headers": { "req_id": req_id },
                                    "errcode": 40013,
                                    "errmsg": "invalid secret"
                                })
                            };
                            let _ = ws.send(Message::Text(reply.to_string().into())).await;
                        }
                    }
                }
            });
        }
    });

    let wecom_http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let wecom_http_addr = wecom_http_listener.local_addr().unwrap();
    let seen_source = Arc::new(Mutex::new(String::new()));
    let seen_source_c = seen_source.clone();
    let wecom_mock = axum::Router::new()
        .route(
            "/ai/qc/generate",
            get(move |Query(q): Query<HashMap<String, String>>| {
                let seen_source_c = seen_source_c.clone();
                async move {
                    *seen_source_c.lock().unwrap() = q.get("source").cloned().unwrap_or_default();
                    Json(json!({
                        "data": {
                            "scode": "sc_mock_001",
                            "auth_url": "https://work.weixin.qq.com/ai/qc/c?s=sc_mock_001"
                        }
                    }))
                }
            }),
        )
        .route(
            "/ai/qc/query_result",
            get(|| async {
                Json(json!({
                    "data": {
                        "status": "success",
                        "bot_info": {
                            "botid": "aibot_scanned_01",
                            "secret": "valid-wecom-secret-1234"
                        }
                    }
                }))
            }),
        );
    let wecom_http_task = tokio::spawn(async move {
        let _ = axum::serve(wecom_http_listener, wecom_mock).await;
    });

    unsafe {
        std::env::remove_var("CUEMESH_WECOM_SOURCE_ID");
        std::env::remove_var("MULTICA_WECOM_SOURCE_ID");
        std::env::set_var(
            "CUEMESH_WECOM_BASE_URL",
            format!("http://{wecom_http_addr}"),
        );
        std::env::set_var("CUEMESH_WECOM_WS_URL", format!("ws://{wecom_ws_addr}"));
    }

    // Begin scan with NO env var configured -> must default to `"cuemesh"` and yield official QR!
    let (st, begin) = send_json(
        &app,
        Method::POST,
        "/api/v1/personal/voxy-lead/wecom/install/begin",
        Some(json!({})),
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED);
    assert_eq!(begin["provider_mode"], "official_wecom_qc");
    assert_eq!(begin["active_source_id"], "cuemesh");
    assert_eq!(
        begin["qr_code_url"],
        "https://work.weixin.qq.com/ai/qc/c?s=sc_mock_001"
    );
    assert_eq!(*seen_source.lock().unwrap(), "cuemesh");

    // Poll scan status -> completes binding, encrypts secret, and hot-starts WS connector!
    let sid = begin["session_id"].as_str().unwrap();
    let (st, polled) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/personal/voxy-lead/wecom/install/{sid}"),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(polled["status"], "success");
    let inst_id = polled["installation_id"].as_str().unwrap().to_string();

    // Wait briefly for the hot-started WS connector to subscribe and turn green.
    let mut ws_connected = false;
    let mut last_first = Value::Null;
    for _ in 0..20 {
        let (_, listed) = send_json(
            &app,
            Method::GET,
            "/api/v1/personal/voxy-lead/wecom/installations",
            None,
        )
        .await;
        let first = listed["installations"][0].clone();
        last_first = first.clone();
        assert!(first.get("encrypted_secret").is_none());
        if first["ws_connected"] == true {
            ws_connected = true;
            assert_eq!(first["ws_state"], "connected");
            assert_eq!(first["secret_reversible"], true);
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        ws_connected,
        "hot-started personal WeCom WS connector must reach connected state; got: {last_first}"
    );

    // Live credential probe: valid passes, invalid fails!
    let (st, probe_ok) = send_json(
        &app,
        Method::POST,
        "/api/v1/personal/voxy-lead/wecom/probe",
        Some(json!({ "bot_id": "aibot_1", "secret": "valid-wecom-secret-1234" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(probe_ok["ok"], true);

    let (st, probe_bad) = send_json(
        &app,
        Method::POST,
        "/api/v1/personal/voxy-lead/wecom/probe",
        Some(json!({ "bot_id": "aibot_1", "secret": "wrong-secret" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(probe_bad["ok"], false);
    assert_eq!(probe_bad["errcode"], 40013);

    // Delete installation cleans up connector cleanly.
    let (st, del) = send_json(
        &app,
        Method::DELETE,
        &format!("/api/v1/personal/voxy-lead/wecom/installations/{inst_id}"),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(del["ok"], true);

    // =========================================================================
    // 2. Personal WeChat (Tencent iLink): Native QR + PIN Verify + Live Poller
    // =========================================================================
    let ilink_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ilink_addr = ilink_listener.local_addr().unwrap();
    let ilink_base = format!("http://{ilink_addr}");
    let ilink_base_c = ilink_base.clone();
    let ilink_mock = axum::Router::new()
        .route(
            "/ilink/bot/get_bot_qrcode",
            post(|| async {
                Json(json!({
                    "ret": 0,
                    "qrcode": "wxqr_abc",
                    "qrcode_img_content": "https://weixin.qq.com/x/mock-ilink-qr"
                }))
            }),
        )
        .route(
            "/ilink/bot/get_qrcode_status",
            get(move |Query(q): Query<HashMap<String, String>>| {
                let ilink_base_c = ilink_base_c.clone();
                async move {
                    if q.get("verify_code").map(String::as_str) == Some("884422") {
                        Json(json!({
                            "ret": 0,
                            "status": "confirmed",
                            "ilink_bot_id": "ilink_bot_99",
                            "ilink_user_id": "owner_wx_777",
                            "bot_token": "ilink_tok_secret_xyz",
                            "baseurl": ilink_base_c
                        }))
                    } else {
                        Json(json!({
                            "ret": 0,
                            "status": "need_verifycode"
                        }))
                    }
                }
            }),
        )
        .route(
            "/ilink/bot/msg/notifystart",
            post(|| async { Json(json!({ "ret": 0 })) }),
        )
        .route(
            "/ilink/bot/getupdates",
            post(|| async {
                tokio::time::sleep(Duration::from_millis(200)).await;
                Json(json!({ "ret": 0, "msgs": [], "get_updates_buf": "cur_1" }))
            }),
        );
    let ilink_task = tokio::spawn(async move {
        let _ = axum::serve(ilink_listener, ilink_mock).await;
    });

    unsafe {
        std::env::set_var("CUEMESH_WECHAT_ILINK_BASE_URL", &ilink_base);
    }

    let (st, wx_begin) = send_json(
        &app,
        Method::POST,
        "/api/v1/personal/voxy-lead/wechat/install/begin",
        Some(json!({ "bot_name": "个人微信测试" })),
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED);
    assert_eq!(wx_begin["status"], "pending");
    assert_eq!(
        wx_begin["qr_code_url"],
        "https://weixin.qq.com/x/mock-ilink-qr"
    );

    let wx_sid = wx_begin["session_id"].as_str().unwrap();
    let (st, wx_poll) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/personal/voxy-lead/wechat/install/{wx_sid}"),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(wx_poll["status"], "needs_verify_code");

    let (st, wx_verified) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/personal/voxy-lead/wechat/install/{wx_sid}/verify"),
        Some(json!({ "verify_code": "884422" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(wx_verified["status"], "success");
    let wx_inst_id = wx_verified["installation_id"].as_str().unwrap().to_string();

    let mut wx_connected = false;
    for _ in 0..20 {
        let (_, listed) = send_json(
            &app,
            Method::GET,
            "/api/v1/personal/voxy-lead/wechat/installations",
            None,
        )
        .await;
        let first = &listed["installations"][0];
        assert!(first.get("encrypted_token").is_none());
        if first["connected"] == true {
            wx_connected = true;
            assert_eq!(first["runtime_state"], "connected");
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        wx_connected,
        "personal WeChat iLink connector must connect after pairing"
    );

    let (st, _) = send_json(
        &app,
        Method::DELETE,
        &format!("/api/v1/personal/voxy-lead/wechat/installations/{wx_inst_id}"),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // =========================================================================
    // 3. Unified GitHub Auth + GraphQL PR Sync + Review/Merge + App Manifest + Device Flow
    // =========================================================================
    let gh_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gh_addr = gh_listener.local_addr().unwrap();
    let gh_base = format!("http://{gh_addr}");
    let last_open_q = Arc::new(Mutex::new(String::new()));
    let last_open_q_c = last_open_q.clone();

    let gh_mock = axum::Router::new()
        .route(
            "/user",
            get(|| async {
                Json(json!({
                    "login": "octo-artist",
                    "name": "Octo Artist",
                    "avatar_url": "https://avatars.githubusercontent.com/u/1"
                }))
            }),
        )
        .route(
            "/graphql",
            post(move |Json(body): Json<Value>| {
                let last_open_q_c = last_open_q_c.clone();
                async move {
                    *last_open_q_c.lock().unwrap() = body
                        .pointer("/variables/openQ")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string();
                    Json(json!({
                        "data": {
                            "viewer": { "login": "octo-artist" },
                            "openPrs": {
                                "nodes": [{
                                    "number": 42,
                                    "title": "feat: native GitHub onboarding",
                                    "body": "Works for any GitHub user!",
                                    "url": "https://github.com/my-studio/rig-tools/pull/42",
                                    "state": "OPEN",
                                    "isDraft": false,
                                    "mergeable": "MERGEABLE",
                                    "headRefName": "feat/github",
                                    "baseRefName": "main",
                                    "updatedAt": "2026-12-17T12:00:00Z",
                                    "additions": 120,
                                    "deletions": 14,
                                    "changedFiles": 3,
                                    "author": { "login": "octo-artist" },
                                    "repository": { "nameWithOwner": "my-studio/rig-tools" },
                                    "latestReviews": { "nodes": [] },
                                    "reviewRequests": { "nodes": [] },
                                    "files": { "nodes": [] },
                                    "reviewThreads": { "pageInfo": { "hasNextPage": false }, "nodes": [] },
                                    "commits": {
                                        "nodes": [{
                                            "commit": {
                                                "statusCheckRollup": {
                                                    "state": "SUCCESS",
                                                    "contexts": {
                                                        "pageInfo": { "hasNextPage": false },
                                                        "nodes": [{ "name": "ci", "status": "COMPLETED", "conclusion": "SUCCESS" }]
                                                    }
                                                }
                                            }
                                        }]
                                    }
                                }]
                            },
                            "mergedPrs": { "nodes": [] }
                        }
                    }))
                }
            }),
        )
        .route(
            "/repos/my-studio/rig-tools/pulls/42/reviews",
            post(|| async { Json(json!({ "id": 1001, "state": "APPROVED" })) }),
        )
        .route(
            "/repos/my-studio/rig-tools/pulls/42/merge",
            put(|| async { Json(json!({ "merged": true, "sha": "abc123" })) }),
        )
        .route(
            "/app-manifests/code_xyz/conversions",
            post(|| async {
                Json(json!({
                    "id": 98765,
                    "slug": "dcc-buddy-studio",
                    "name": "DCC Buddy Studio",
                    "client_id": "Iv1.testclientid123",
                    "client_secret": "cs_secret_999",
                    "html_url": "https://github.com/apps/dcc-buddy-studio"
                }))
            }),
        )
        .route(
            "/login/device/code",
            post(|| async {
                Json(json!({
                    "device_code": "dev_code_555",
                    "user_code": "ABCD-1234",
                    "verification_uri": "https://github.com/login/device",
                    "expires_in": 900,
                    "interval": 5
                }))
            }),
        )
        .route(
            "/login/oauth/access_token",
            post(|| async {
                Json(json!({
                    "access_token": "ghu_device_flow_token_777",
                    "token_type": "bearer",
                    "scope": "repo read:org"
                }))
            }),
        );
    let gh_task = tokio::spawn(async move {
        let _ = axum::serve(gh_listener, gh_mock).await;
    });

    unsafe {
        std::env::set_var("CUEMESH_GITHUB_API_BASE", &gh_base);
        std::env::set_var("CUEMESH_GITHUB_WEB_BASE", &gh_base);
    }

    // Save PAT -> live verified against `/user` & encrypted in vault
    let (st, gh_cfg) = send_json(
        &app,
        Method::PUT,
        "/api/v1/personal/voxy-lead/github/config",
        Some(json!({ "pat_token": "ghp_test_token_1234567890" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(gh_cfg["connected"], true);
    assert_eq!(gh_cfg["auth_source"], "pat");
    assert_eq!(gh_cfg["login"], "octo-artist");
    assert_eq!(gh_cfg["pr_scope"], "my_prs");

    // Fetch PRs natively via GraphQL -> default query MUST use `involves:@me`!
    let (st, prs) = send_json(
        &app,
        Method::GET,
        "/api/v1/personal/voxy-lead/github/prs?force=true",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(prs["connected"], true);
    assert_eq!(prs["items"].as_array().unwrap().len(), 1);
    assert_eq!(prs["items"][0]["id"], "my-studio/rig-tools#42");
    assert_eq!(prs["items"][0]["state"], "open_ready");
    assert!(
        last_open_q.lock().unwrap().contains("involves:@me"),
        "default PR query must scope to involves:@me, not hardcoded orgs"
    );

    // Real PR Review & Merge
    let (st, rev) = send_json(
        &app,
        Method::POST,
        "/api/v1/personal/voxy-lead/github/prs/review",
        Some(json!({
            "repo": "my-studio/rig-tools",
            "number": 42,
            "event": "APPROVE",
            "body": "LGTM!"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(rev["ok"], true);

    let (st, merged) = send_json(
        &app,
        Method::POST,
        "/api/v1/personal/voxy-lead/github/prs/merge",
        Some(json!({
            "repo": "my-studio/rig-tools",
            "number": 42,
            "merge_method": "squash"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(merged["ok"], true);

    // 1-Click GitHub App Manifest via CueMesh: prepare -> launch -> callback -> saves client_id!
    let (st, prep) = send_json(
        &app,
        Method::POST,
        "/api/v1/personal/voxy-lead/github/app-manifest/prepare",
        Some(json!({ "app_name": "DCC Buddy Studio" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let m_state = prep["state"].as_str().unwrap();

    let (st, launch_html) = send_raw(
        &app,
        Method::GET,
        &format!("/api/v1/personal/voxy-lead/github/app-manifest/launch?state={m_state}"),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(launch_html.contains("gh-manifest-form"));

    let (st, cb_html) = send_raw(
        &app,
        Method::GET,
        &format!(
            "/api/v1/personal/voxy-lead/github/app-manifest/callback?code=code_xyz&state={m_state}"
        ),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(cb_html.contains("Iv1.testclientid123"));

    // Device Flow now works automatically using the saved manifest client_id!
    let (st, dev_begin) = send_json(
        &app,
        Method::POST,
        "/api/v1/personal/voxy-lead/github/device/begin",
        Some(json!({})),
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED);
    assert_eq!(dev_begin["user_code"], "ABCD-1234");
    let dev_sid = dev_begin["session_id"].as_str().unwrap();

    let (st, dev_poll) = send_json(
        &app,
        Method::GET,
        &format!("/api/v1/personal/voxy-lead/github/device/{dev_sid}"),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(dev_poll["status"], "success");
    assert_eq!(dev_poll["login"], "octo-artist");

    // Clean up background tasks & env vars
    ws_task.abort();
    wecom_http_task.abort();
    ilink_task.abort();
    gh_task.abort();
    unsafe {
        std::env::remove_var("CUEMESH_WECOM_BASE_URL");
        std::env::remove_var("CUEMESH_WECOM_WS_URL");
        std::env::remove_var("CUEMESH_WECHAT_ILINK_BASE_URL");
        std::env::remove_var("CUEMESH_GITHUB_API_BASE");
        std::env::remove_var("CUEMESH_GITHUB_WEB_BASE");
    }
}

/// Instance-wide personal routes must reject isolated account tokens (the
/// Critical authorization finding). The GitHub App browser-handoff routes are
/// exempt because they are authorized by the signed state nonce.
#[tokio::test]
async fn personal_routes_reject_isolated_account_tokens() {
    let (app, _dir) = build_app().await;

    // Create a non-owner account as the anonymous local owner.
    let create_req = Request::builder()
        .method(Method::POST)
        .uri("/api/v1/accounts")
        .header("content-type", "application/json")
        .body(Body::from(r#"{"id":"alice"}"#))
        .unwrap();
    let create_resp = app.clone().oneshot(create_req).await.unwrap();
    assert_eq!(create_resp.status(), StatusCode::CREATED);
    let create_bytes = axum::body::to_bytes(create_resp.into_body(), 1024 * 1024)
        .await
        .unwrap();
    let created: Value = serde_json::from_slice(&create_bytes).unwrap();
    let alice_token = created["token"].as_str().unwrap();

    // An account token must not reach the instance-wide GitHub config route.
    let req = Request::builder()
        .method(Method::GET)
        .uri("/api/v1/personal/voxy-lead/github/status")
        .header("authorization", format!("Bearer {alice_token}"))
        .body(Body::empty())
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
}
