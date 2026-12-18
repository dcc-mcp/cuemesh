//! Read-only WeCom channel projection and fresh heartbeat verification against a
//! loopback WeCom stand-in. Only the existing long-connection subscription is used.

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use cuemesh_core::Directory;
use cuemesh_manifest::profile::resolve_profile;
use cuemesh_manifest::ManifestSet;
use cuemesh_persist::{SqliteStore, Store};
use cuemesh_server::{router, AppState};
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::collections::HashSet;
use std::fs;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::tempdir;
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::Message;
use tower::ServiceExt;
use uuid::Uuid;

const TEAM_YAML: &str = r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata:
  name: wecom-verification-test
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

const BOT_ID: &str = "aibot_verify_fixture";
const BOT_SECRET: &str = "wecom-verify-fixture-secret-123456";

async fn build_app() -> (axum::Router, tempfile::TempDir, PathBuf) {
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
    let personal_dir = dir.path().join("personal_test");

    let state = AppState::new(Directory::new(set), store, "local", "127.0.0.1:4318", None)
        .expect("state")
        .with_resolved_profile(resolved)
        .with_manifest_directory(manifest_dir)
        .with_runtimes_directory(runtimes_dir)
        .with_personal_directory(personal_dir.clone());

    (router(state), dir, personal_dir)
}

async fn send_json(
    app: &axum::Router,
    method: Method,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    send_json_as(app, method, uri, body, None).await
}

async fn send_json_as(
    app: &axum::Router,
    method: Method,
    uri: &str,
    body: Option<Value>,
    bearer: Option<&str>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(token) = bearer {
        builder = builder.header("authorization", format!("Bearer {token}"));
    }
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

#[derive(Clone)]
enum PingBehavior {
    Ack,
    Reject,
    WrongCmd,
    ReplayOld,
    Hold,
    Close,
}

#[derive(Clone)]
struct MockWecom {
    connections: Arc<AtomicUsize>,
    subscribes: Arc<Mutex<Vec<Value>>>,
    pings: Arc<Mutex<Vec<String>>>,
    other_frames: Arc<Mutex<Vec<Value>>>,
    last_ack: Arc<Mutex<Option<String>>>,
    behavior: Arc<Mutex<PingBehavior>>,
}

impl MockWecom {
    fn new() -> Self {
        Self {
            connections: Arc::new(AtomicUsize::new(0)),
            subscribes: Arc::new(Mutex::new(Vec::new())),
            pings: Arc::new(Mutex::new(Vec::new())),
            other_frames: Arc::new(Mutex::new(Vec::new())),
            last_ack: Arc::new(Mutex::new(None)),
            behavior: Arc::new(Mutex::new(PingBehavior::Ack)),
        }
    }

    fn set_behavior(&self, behavior: PingBehavior) {
        *self.behavior.lock().unwrap() = behavior;
    }

    fn subscribe_count(&self, bot_id: &str) -> usize {
        self.subscribes
            .lock()
            .unwrap()
            .iter()
            .filter(|frame| frame.pointer("/body/bot_id").and_then(Value::as_str) == Some(bot_id))
            .count()
    }

    fn ping_count(&self) -> usize {
        self.pings.lock().unwrap().len()
    }
}

async fn start_mock(mock: MockWecom) -> (SocketAddr, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let mock = mock.clone();
            tokio::spawn(async move {
                handle_socket(stream, mock).await;
            });
        }
    });
    (addr, task)
}

async fn send_text<S>(writer: &mut S, value: &Value) -> bool
where
    S: futures_util::Sink<Message> + Unpin,
{
    writer
        .send(Message::Text(value.to_string().into()))
        .await
        .is_ok()
}

async fn handle_socket(stream: TcpStream, mock: MockWecom) {
    let Ok(ws) = tokio_tungstenite::accept_async(stream).await else {
        return;
    };
    mock.connections.fetch_add(1, Ordering::SeqCst);
    let (mut writer, mut reader) = ws.split();
    while let Some(Ok(message)) = reader.next().await {
        match message {
            Message::Text(text) => {
                let Ok(frame) = serde_json::from_str::<Value>(text.as_ref()) else {
                    continue;
                };
                let cmd = frame.get("cmd").and_then(Value::as_str).unwrap_or("");
                let req_id = frame
                    .pointer("/headers/req_id")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                match cmd {
                    "aibot_subscribe" => {
                        mock.subscribes.lock().unwrap().push(frame);
                        let reply = json!({
                            "headers": {"req_id": req_id},
                            "errcode": 0,
                            "errmsg": "ok"
                        });
                        if !send_text(&mut writer, &reply).await {
                            break;
                        }
                    }
                    "ping" => {
                        mock.pings.lock().unwrap().push(req_id.clone());
                        let behavior = mock.behavior.lock().unwrap().clone();
                        match behavior {
                            PingBehavior::Ack => {
                                *mock.last_ack.lock().unwrap() = Some(req_id.clone());
                                let reply = json!({
                                    "headers": {"req_id": req_id},
                                    "errcode": 0,
                                    "errmsg": "ok"
                                });
                                if !send_text(&mut writer, &reply).await {
                                    break;
                                }
                            }
                            PingBehavior::Reject => {
                                let reply = json!({
                                    "headers": {"req_id": req_id},
                                    "errcode": 40001,
                                    "errmsg": "rejected"
                                });
                                if !send_text(&mut writer, &reply).await {
                                    break;
                                }
                            }
                            PingBehavior::WrongCmd => {
                                let reply = json!({
                                    "headers": {"req_id": req_id},
                                    "errcode": 0,
                                    "cmd": "aibot_msg_callback"
                                });
                                if !send_text(&mut writer, &reply).await {
                                    break;
                                }
                            }
                            PingBehavior::ReplayOld => {
                                let old = mock
                                    .last_ack
                                    .lock()
                                    .unwrap()
                                    .clone()
                                    .unwrap_or_else(|| "stale-request".into());
                                let reply = json!({
                                    "headers": {"req_id": old},
                                    "errcode": 0,
                                    "errmsg": "ok"
                                });
                                if !send_text(&mut writer, &reply).await {
                                    break;
                                }
                            }
                            PingBehavior::Hold => {}
                            PingBehavior::Close => {
                                let _ = writer.send(Message::Close(None)).await;
                                break;
                            }
                        }
                    }
                    _ => {
                        mock.other_frames.lock().unwrap().push(frame);
                    }
                }
            }
            Message::Ping(payload) => {
                if writer.send(Message::Pong(payload)).await.is_err() {
                    break;
                }
            }
            Message::Close(_) => break,
            _ => {}
        }
    }
}

fn assert_exact_keys(value: &Value, expected: &[&str]) {
    let obj = value
        .as_object()
        .unwrap_or_else(|| panic!("expected object: {value}"));
    let actual: HashSet<&str> = obj.keys().map(String::as_str).collect();
    let expected: HashSet<&str> = expected.iter().copied().collect();
    assert_eq!(actual, expected, "unexpected response shape: {value}");
}

fn assert_no_sensitive_fields(text: &str) {
    for forbidden in [
        BOT_ID,
        BOT_SECRET,
        "aibot_other_fixture",
        "fixture-webhook-key",
        "bot_id",
        "secret",
        "webhook",
        "encrypted_secret",
        "secret_masked",
        "errmsg",
        "errcode",
    ] {
        assert!(!text.contains(forbidden), "leaked {forbidden:?} in {text}");
    }
}

async fn wait_for<F>(what: &str, mut ready: F)
where
    F: FnMut() -> bool,
{
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !ready() {
        if tokio::time::Instant::now() >= deadline {
            panic!("timed out waiting for {what}");
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn wait_connected(app: &axum::Router, install_id: &str, expected: bool) -> Value {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let (status, body) = send_json(
            app,
            Method::GET,
            "/api/v1/personal/voxy-lead/wecom/channels",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let found = body["channels"]
            .as_array()
            .unwrap()
            .iter()
            .find(|channel| channel["id"] == install_id)
            .is_some_and(|channel| channel["connected"] == expected);
        if found {
            return body;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("channel {install_id} did not reach connected={expected}: {body}");
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn verify(
    app: &axum::Router,
    agent_id: &str,
    install_id: &str,
    request_id: &str,
) -> (StatusCode, Value) {
    send_json(
        app,
        Method::POST,
        &format!("/api/v1/personal/{agent_id}/wecom/channels/{install_id}/verify"),
        Some(json!({"request_id": request_id})),
    )
    .await
}

fn other_agent_fixture(personal_dir: &std::path::Path) {
    let dir = personal_dir.join("other-agent");
    fs::create_dir_all(&dir).unwrap();
    let installations = json!([
        {
            "id": "wcinst_other_longconn",
            "agent_id": "other-agent",
            "bot_id": "aibot_other_fixture",
            "bot_name": "Other Longconn",
            "mode": "aibot_longconn",
            "secret_configured": true,
            "status": "active",
            "source_origin": "test",
            "created_at": "2026-01-01T00:00:00Z",
            "updated_at": "2026-01-01T00:00:00Z"
        },
        {
            "id": "wcinst_other_webhook",
            "agent_id": "other-agent",
            "bot_id": "webhook_other_fixture",
            "bot_name": "Other Webhook",
            "mode": "group_webhook",
            "webhook_url": "https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=fixture-webhook-key",
            "secret_configured": false,
            "status": "active",
            "source_origin": "test",
            "created_at": "2026-01-01T00:00:00Z",
            "updated_at": "2026-01-01T00:00:00Z"
        }
    ]);
    fs::write(
        dir.join("wecom_installations.json"),
        serde_json::to_string_pretty(&installations).unwrap(),
    )
    .unwrap();
}

#[tokio::test]
async fn wecom_channels_and_verification_use_only_the_existing_connection() {
    let mock = MockWecom::new();
    let (addr, mock_task) = start_mock(mock.clone()).await;
    unsafe {
        std::env::set_var("CUEMESH_WECOM_WS_URL", format!("ws://{addr}"));
    }
    let (app, _dir, personal_dir) = build_app().await;
    other_agent_fixture(&personal_dir);

    let (status, registered) = send_json(
        &app,
        Method::POST,
        "/api/v1/personal/voxy-lead/wecom/byo",
        Some(json!({
            "bot_id": BOT_ID,
            "secret": BOT_SECRET,
            "bot_name": "Fixture Bot",
            "mode": "aibot_longconn"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "register: {registered}");
    let install_id = registered["installation"]["id"]
        .as_str()
        .unwrap()
        .to_string();

    // The projection lists only this agent's persistent long-connection installation
    // and carries no credentials or webhook data.
    let channels = wait_connected(&app, &install_id, true).await;
    assert_exact_keys(&channels, &["channels"]);
    let list = channels["channels"].as_array().unwrap();
    assert_eq!(
        list.len(),
        1,
        "only voxy-lead's installation is listed: {channels}"
    );
    assert_exact_keys(&list[0], &["id", "agent_id", "bot_name", "connected"]);
    assert_eq!(list[0]["id"], json!(install_id));
    assert_eq!(list[0]["agent_id"], json!("voxy-lead"));
    assert_eq!(list[0]["bot_name"], json!("Fixture Bot"));
    assert_eq!(list[0]["connected"], json!(true));
    assert_no_sensitive_fields(&channels.to_string());

    let (status, other) = send_json(
        &app,
        Method::GET,
        "/api/v1/personal/other-agent/wecom/channels",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let other_list = other["channels"].as_array().unwrap();
    assert_eq!(
        other_list.len(),
        1,
        "webhook bindings are not long-connection channels: {other}"
    );
    assert_eq!(other_list[0]["id"], json!("wcinst_other_longconn"));
    assert_eq!(other_list[0]["agent_id"], json!("other-agent"));
    assert_eq!(other_list[0]["connected"], json!(false));
    assert_exact_keys(&other_list[0], &["id", "agent_id", "bot_name", "connected"]);
    assert_no_sensitive_fields(&other.to_string());

    assert_eq!(mock.connections.load(Ordering::SeqCst), 1);
    assert_eq!(mock.subscribe_count(BOT_ID), 1);
    assert_eq!(mock.ping_count(), 0);
    assert!(mock.other_frames.lock().unwrap().is_empty());

    // A fresh ping acknowledgement on the subscribed connection proves liveness.
    let request_id = Uuid::new_v4().to_string();
    let (status, result) = verify(&app, "voxy-lead", &install_id, &request_id).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        result,
        json!({
            "request_id": request_id,
            "agent_id": "voxy-lead",
            "installation_id": install_id,
            "connected": true,
            "ok": true
        })
    );
    assert_exact_keys(
        &result,
        &[
            "request_id",
            "agent_id",
            "installation_id",
            "connected",
            "ok",
        ],
    );
    assert_no_sensitive_fields(&result.to_string());
    assert_eq!(mock.ping_count(), 1);
    assert_ne!(
        mock.pings.lock().unwrap()[0],
        request_id,
        "the server must generate its own ping request id"
    );
    assert_eq!(mock.connections.load(Ordering::SeqCst), 1);
    assert_eq!(mock.subscribe_count(BOT_ID), 1);
    assert!(
        mock.other_frames.lock().unwrap().is_empty(),
        "no bot message frames are sent"
    );

    // An error reply is not proof of a live connection.
    mock.set_behavior(PingBehavior::Reject);
    let (status, result) =
        verify(&app, "voxy-lead", &install_id, &Uuid::new_v4().to_string()).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(result["ok"], json!(false));
    assert_eq!(result["connected"], json!(true));
    assert_eq!(mock.ping_count(), 2);

    // A success carrying a non-ping command is not accepted either.
    mock.set_behavior(PingBehavior::WrongCmd);
    let (status, result) =
        verify(&app, "voxy-lead", &install_id, &Uuid::new_v4().to_string()).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(result["ok"], json!(false));
    assert_eq!(mock.ping_count(), 3);

    // An old acknowledgement replayed for a new request cannot satisfy it.
    mock.set_behavior(PingBehavior::ReplayOld);
    let (status, result) =
        verify(&app, "voxy-lead", &install_id, &Uuid::new_v4().to_string()).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(result["ok"], json!(false));
    assert_eq!(result["connected"], json!(true));
    assert_eq!(mock.ping_count(), 4);

    // The same connection still verifies once fresh acknowledgements resume.
    mock.set_behavior(PingBehavior::Ack);
    let (status, result) =
        verify(&app, "voxy-lead", &install_id, &Uuid::new_v4().to_string()).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(result["ok"], json!(true));
    assert_eq!(mock.ping_count(), 5);
    assert_eq!(mock.connections.load(Ordering::SeqCst), 1);
    assert_eq!(mock.subscribe_count(BOT_ID), 1);

    // A connection switch while verification is waiting must fail closed and
    // must not send a heartbeat on the replacement connection.
    mock.set_behavior(PingBehavior::Hold);
    let held_request = Uuid::new_v4().to_string();
    let app_clone = app.clone();
    let held_uri = format!("/api/v1/personal/voxy-lead/wecom/channels/{install_id}/verify");
    let held_body = json!({"request_id": held_request});
    let pending = tokio::spawn(async move {
        send_json(&app_clone, Method::POST, &held_uri, Some(held_body)).await
    });
    wait_for("verification ping on the original connection", || {
        mock.ping_count() == 6
    })
    .await;
    let (status, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/v1/personal/voxy-lead/wecom/installations/{install_id}/reconnect"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, result) = pending.await.unwrap();
    assert_eq!(status, StatusCode::OK);
    assert_eq!(result["request_id"], json!(held_request));
    assert_eq!(result["ok"], json!(false));
    wait_connected(&app, &install_id, true).await;
    wait_for("reconnect subscription", || {
        mock.subscribe_count(BOT_ID) == 2
    })
    .await;
    assert_eq!(
        mock.ping_count(),
        6,
        "verification must not ping the replacement connection"
    );

    // The replacement connection verifies with its own fresh acknowledgement.
    mock.set_behavior(PingBehavior::Ack);
    let (status, result) =
        verify(&app, "voxy-lead", &install_id, &Uuid::new_v4().to_string()).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(result["ok"], json!(true));
    assert_eq!(mock.ping_count(), 7);
    assert_eq!(mock.connections.load(Ordering::SeqCst), 2);
    assert_eq!(mock.subscribe_count(BOT_ID), 2);
    assert!(mock.other_frames.lock().unwrap().is_empty());

    // A connection dropped while verification waits fails closed; the connector
    // reconnects on its own without any extra subscription from the verifier.
    mock.set_behavior(PingBehavior::Close);
    let (status, result) =
        verify(&app, "voxy-lead", &install_id, &Uuid::new_v4().to_string()).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(result["ok"], json!(false));
    assert_eq!(mock.ping_count(), 8);
    wait_connected(&app, &install_id, true).await;
    wait_for("connector reconnect after close", || {
        mock.subscribe_count(BOT_ID) == 3
    })
    .await;
    assert_eq!(mock.connections.load(Ordering::SeqCst), 3);
    assert_eq!(
        mock.ping_count(),
        8,
        "the replacement connection must not inherit the dropped verification"
    );
    mock.set_behavior(PingBehavior::Ack);
    let (status, result) =
        verify(&app, "voxy-lead", &install_id, &Uuid::new_v4().to_string()).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(result["ok"], json!(true));
    assert_eq!(mock.ping_count(), 9);
    assert_eq!(mock.connections.load(Ordering::SeqCst), 3);
    assert_eq!(mock.subscribe_count(BOT_ID), 3);

    // No live connector for the other agent's persisted installation: fail closed.
    let other_request = Uuid::new_v4().to_string();
    let (status, result) =
        verify(&app, "other-agent", "wcinst_other_longconn", &other_request).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        result,
        json!({
            "request_id": other_request,
            "agent_id": "other-agent",
            "installation_id": "wcinst_other_longconn",
            "connected": false,
            "ok": false
        })
    );
    assert_no_sensitive_fields(&result.to_string());

    // Webhook bindings are not long-connection channels.
    let (status, result) = verify(
        &app,
        "other-agent",
        "wcinst_other_webhook",
        &Uuid::new_v4().to_string(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(result["ok"], json!(false));
    assert_eq!(result["connected"], json!(false));

    // Another agent's installation cannot be addressed through this agent's route.
    let (status, _) = verify(
        &app,
        "voxy-lead",
        "wcinst_other_longconn",
        &Uuid::new_v4().to_string(),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = verify(&app, "voxy-lead", &install_id, "not-a-uuid").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = verify(
        &app,
        "voxy-lead",
        "wcinst_missing",
        &Uuid::new_v4().to_string(),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(mock.ping_count(), 9);
    assert_eq!(mock.subscribe_count(BOT_ID), 3);
    assert_eq!(mock.connections.load(Ordering::SeqCst), 3);
    assert!(mock.other_frames.lock().unwrap().is_empty());

    let (status, _) = send_json(
        &app,
        Method::DELETE,
        &format!("/api/v1/personal/voxy-lead/wecom/installations/{install_id}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    mock_task.abort();
    unsafe {
        std::env::remove_var("CUEMESH_WECOM_WS_URL");
    }
}

#[tokio::test]
async fn wecom_channel_routes_keep_instance_owner_authorization() {
    let (app, _dir, _personal_dir) = build_app().await;
    let (status, created) = send_json(
        &app,
        Method::POST,
        "/api/v1/accounts",
        Some(json!({"id": "alice"})),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let token = created["token"].as_str().unwrap().to_string();

    let (status, _) = send_json_as(
        &app,
        Method::GET,
        "/api/v1/personal/voxy-lead/wecom/channels",
        None,
        Some(&token),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let (status, _) = send_json_as(
        &app,
        Method::POST,
        "/api/v1/personal/voxy-lead/wecom/channels/wcinst_x/verify",
        Some(json!({"request_id": Uuid::new_v4().to_string()})),
        Some(&token),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}
