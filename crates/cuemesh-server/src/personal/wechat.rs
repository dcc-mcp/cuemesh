//! Native Rust Personal WeChat (`iLink`) QR Pairing & Long-Polling Bridge for CueMesh Personal Agent.
//!
//! Mirrors the official Tencent iLink protocol implemented in `python/cuemesh/_ilink.py` and
//! `python/cuemesh/wechat.py`, hosted directly inside `cuemesh-server` so Desktop/Web clients can
//! pair personal WeChat via in-app QR scan with zero external Python CLI processes:
//! 1. `POST /api/v1/personal/{id}/wechat/install/begin` -> `get_bot_qrcode?bot_type=3`
//! 2. `GET  /api/v1/personal/{id}/wechat/install/{session_id}` -> `get_qrcode_status` (wait/scanned/redirect/verify/confirmed)
//! 3. `POST /api/v1/personal/{id}/wechat/install/{session_id}/verify` -> submit numeric pairing PIN when required
//! 4. Background owner-only long-polling loop (`msg/notifystart` -> `getupdates` -> Personal Agent lane -> `sendmessage`)
//!    with encrypted at-rest `bot_token` (`personal::vault`).

mod pairing;

use super::lanes::ensure_personal_session;
use super::reply::{stopped, ReplyLease, ReplyWindow, Shutdown};
use super::vault::{decrypt_secret, encrypt_secret, mask_secret, url_encode_component};
use super::workspace::{
    append_trace_event, atomic_write_raw, ensure_workspace_dirs, personal_base_dir, workspace_root,
};
use crate::{await_output, enqueue_prompt, now, AppState, ServerError};
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::Json;
use base64::{engine::general_purpose::STANDARD as B64, Engine as _};
pub use pairing::WechatInstallation;
use pairing::{BindingMismatch, ConfirmationFailure, WechatScanSession};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::fs;
use std::path::Path as FsPath;
use std::sync::{Mutex, OnceLock};
use std::time::Duration;
use uuid::Uuid;

const ILINK_DEFAULT_BASE: &str = "https://ilinkai.weixin.qq.com";
const ILINK_CHANNEL_VERSION: &str = "3.0.0";
const ILINK_CLIENT_VERSION: &str = "196608"; // 3 << 16
const WECHAT_QR_TTL_SECONDS: i64 = 300;
const MAX_INBOUND_BYTES: usize = 256 * 1024;

#[derive(Debug, Clone, Serialize)]
pub struct WechatRuntimeStatus {
    pub connected: bool,
    /// `"connected" | "connecting" | "reconnecting" | "auth_expired" | "disconnected"`
    pub state: String,
    pub last_connected_at: Option<String>,
    pub last_error: Option<String>,
    pub messages_received: u64,
    pub messages_replied: u64,
}

impl Default for WechatRuntimeStatus {
    fn default() -> Self {
        Self {
            connected: false,
            state: "disconnected".to_string(),
            last_connected_at: None,
            last_error: None,
            messages_received: 0,
            messages_replied: 0,
        }
    }
}

pub(super) struct LiveWechatEntry {
    handle: tokio::task::JoinHandle<()>,
    status: WechatRuntimeStatus,
    /// Signals the poller and all reply tasks it spawned to stop. Dropping a
    /// connector (delete / re-pair / shutdown) cancels pending replies so they
    /// cannot send with a stale token or recipient.
    shutdown_tx: tokio::sync::watch::Sender<bool>,
}

impl LiveWechatEntry {
    pub(super) fn stop(&self) {
        self.shutdown_tx.send_replace(true);
        self.handle.abort();
    }
}

static WECHAT_SCAN_SESSIONS: OnceLock<Mutex<HashMap<String, WechatScanSession>>> = OnceLock::new();
/// Serializes installation-list read-modify-write cycles so a stale cursor
/// write cannot resurrect an installation deleted concurrently.
static INSTALLATIONS_WRITE_LOCK: OnceLock<Mutex<()>> = OnceLock::new();

fn scan_sessions() -> &'static Mutex<HashMap<String, WechatScanSession>> {
    WECHAT_SCAN_SESSIONS.get_or_init(|| Mutex::new(HashMap::new()))
}

fn installations_write_lock() -> Result<std::sync::MutexGuard<'static, ()>, ServerError> {
    INSTALLATIONS_WRITE_LOCK
        .get_or_init(|| Mutex::new(()))
        .lock()
        .map_err(|_| ServerError::InvalidRequest("wechat write lock poisoned".into()))
}

/// Build a status response from a session value without taking any lock.
///
/// Callers that already hold the `scan_sessions` mutex must use this helper
/// instead of `poll_result_from_session`, which re-locks the same
/// non-reentrant mutex and would deadlock.
fn wechat_session_status_json(snap: &WechatScanSession) -> Json<serde_json::Value> {
    let active = snap.can_poll();
    Json(json!({
        "status": snap.status,
        "qr_code_url": if active { Some(snap.qr_code_url.clone()) } else { None },
        "expires_in_seconds": if active { Some((snap.expires_epoch - current_epoch_secs()).max(0)) } else { None },
        "poll_interval_seconds": 2,
        "installation_id": snap.installation_id,
        "error_reason": snap.error_reason,
        "error_detail": snap.error_detail,
    }))
}

/// Build a status response from the current persisted session (used when a
/// concurrent caller already completed a pairing).
fn poll_result_from_session(session_id: &str) -> Result<Json<serde_json::Value>, ServerError> {
    let mut map = scan_sessions()
        .lock()
        .map_err(|_| ServerError::InvalidRequest("wechat session lock poisoned".into()))?;
    let session = map
        .get_mut(session_id)
        .ok_or_else(|| ServerError::NotFound(session_id.to_string()))?;
    session.expire_if_due(current_epoch_secs());
    Ok(wechat_session_status_json(session))
}

/// Validate and apply the receipt under the same lock.
fn update_session_if_current(
    session_id: &str,
    snapshot_generation: u64,
    apply: impl FnOnce(&mut WechatScanSession),
) -> bool {
    let Ok(mut map) = scan_sessions().lock() else {
        return false;
    };
    let Some(sess) = map.get_mut(session_id) else {
        return false;
    };
    sess.apply_poll(snapshot_generation, current_epoch_secs(), apply)
}

fn confirmation_failed(session_id: &str, err: ServerError) -> Result<Json<Value>, ServerError> {
    let mut map = scan_sessions()
        .lock()
        .map_err(|_| ServerError::InvalidRequest("wechat session lock poisoned".into()))?;
    let Some(session) = map.get_mut(session_id).filter(|s| s.status == "confirming") else {
        return Err(err);
    };
    let failure = match &err {
        ServerError::Conflict(_) => ConfirmationFailure::IdentityMismatch,
        _ => ConfirmationFailure::Retryable,
    };
    session.fail_confirmation(failure);
    match failure {
        ConfirmationFailure::IdentityMismatch => Ok(wechat_session_status_json(session)),
        ConfirmationFailure::Retryable => Err(err),
    }
}

type LiveRegistry = super::connectors::Registry<LiveWechatEntry>;

fn runtime_key(agent_id: &str, install_id: &str) -> String {
    format!("{agent_id}:{install_id}")
}

fn current_epoch_secs() -> i64 {
    chrono::Utc::now().timestamp()
}

/// Validates that an iLink endpoint points strictly to `https://*.weixin.qq.com` (default port 443),
/// or to a loopback `http://127.0.0.1` / `http://localhost` mock when explicitly configured via
/// `CUEMESH_WECHAT_ILINK_BASE_URL` for tests.
pub(crate) fn trusted_ilink_base(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim().trim_end_matches('/');
    let parsed =
        reqwest::Url::parse(trimmed).map_err(|_| "Invalid iLink service endpoint".to_string())?;
    if !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.query().is_some()
        || parsed.fragment().is_some()
        || !matches!(parsed.path(), "" | "/")
    {
        return Err("Untrusted iLink service endpoint".to_string());
    }
    let host = parsed
        .host_str()
        .ok_or_else(|| "Invalid iLink service host".to_string())?;

    // Allow loopback HTTP strictly when matching an explicit test override env var.
    if let Ok(test_base) = std::env::var("CUEMESH_WECHAT_ILINK_BASE_URL") {
        let test_trimmed = test_base.trim().trim_end_matches('/');
        if !test_trimmed.is_empty()
            && trimmed.eq_ignore_ascii_case(test_trimmed)
            && matches!(host, "127.0.0.1" | "localhost" | "::1")
            && matches!(parsed.scheme(), "http" | "https")
        {
            return Ok(trimmed.to_string());
        }
    }

    if parsed.scheme() != "https"
        || !host.ends_with(".weixin.qq.com")
        || !matches!(parsed.port(), None | Some(443))
    {
        return Err("Untrusted iLink service endpoint".to_string());
    }
    Ok(format!("https://{host}"))
}

fn ilink_initial_base() -> Result<String, String> {
    if let Ok(env_base) = std::env::var("CUEMESH_WECHAT_ILINK_BASE_URL") {
        let trimmed = env_base.trim();
        if !trimmed.is_empty() {
            return trusted_ilink_base(trimmed);
        }
    }
    Ok(ILINK_DEFAULT_BASE.to_string())
}

fn random_wechat_uin_header() -> String {
    let bytes = Uuid::new_v4().into_bytes();
    let num = u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
    B64.encode(num.to_string())
}

#[derive(Debug)]
struct ILinkErr {
    message: String,
    expired: bool,
    #[allow(dead_code)]
    retryable: bool,
}

fn authorization_rejected(status: u16, authenticated: bool) -> bool {
    status == 401 || (authenticated && status == 403)
}

fn ilink_error_code(value: &Value, authenticated: bool) -> Option<i64> {
    let errcode = value.get("errcode").and_then(Value::as_i64);
    // A generic nonzero ret must not mask explicit authorization expiry.
    if authenticated && errcode == Some(-14) {
        return errcode;
    }
    value
        .get("ret")
        .and_then(Value::as_i64)
        .filter(|code| *code != 0)
        .or_else(|| errcode.filter(|code| *code != 0))
}

async fn ilink_request(
    base_url: &str,
    token: Option<&str>,
    endpoint: &str,
    body: Option<Value>,
    query: &[(&str, &str)],
    timeout_secs: u64,
) -> Result<Value, ILinkErr> {
    let safe_base = trusted_ilink_base(base_url).map_err(|message| ILinkErr {
        message,
        expired: false,
        retryable: false,
    })?;
    let mut url = format!("{safe_base}/ilink/bot/{endpoint}");
    if !query.is_empty() {
        let qs = query
            .iter()
            .map(|(k, v)| format!("{}={}", url_encode_component(k), url_encode_component(v)))
            .collect::<Vec<_>>()
            .join("&");
        url.push('?');
        url.push_str(&qs);
    }

    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(timeout_secs))
        .build()
        .map_err(|e| ILinkErr {
            message: format!("iLink HTTP client error: {e}"),
            expired: false,
            retryable: true,
        })?;

    let mut req = if body.is_some() {
        client.post(&url)
    } else {
        client.get(&url)
    };
    req = req
        .header("iLink-App-Id", "bot")
        .header("iLink-App-ClientVersion", ILINK_CLIENT_VERSION);
    if let Some(tok) = token.filter(|t| !t.trim().is_empty()) {
        req = req.header("Authorization", format!("Bearer {}", tok.trim()));
    }
    if let Some(payload) = body {
        req = req
            .header("Content-Type", "application/json")
            .header("AuthorizationType", "ilink_bot_token")
            .header("X-WECHAT-UIN", random_wechat_uin_header())
            .json(&payload);
    }

    let resp = req.send().await.map_err(|e| ILinkErr {
        message: format!("iLink {endpoint} request failed: {e}"),
        expired: false,
        retryable: true,
    })?;
    let status = resp.status();
    if !status.is_success() {
        return Err(ILinkErr {
            message: format!("iLink {endpoint} returned HTTP {status}"),
            expired: authorization_rejected(status.as_u16(), token.is_some()),
            retryable: status.is_server_error() || status.as_u16() == 429,
        });
    }
    let val: Value = resp.json().await.map_err(|_| ILinkErr {
        message: format!("iLink {endpoint} returned an invalid response"),
        expired: false,
        retryable: false,
    })?;
    if !val.is_object() {
        return Err(ILinkErr {
            message: format!("iLink {endpoint} returned non-object JSON"),
            expired: false,
            retryable: false,
        });
    }
    if let Some(code) = ilink_error_code(&val, token.is_some()) {
        return Err(ILinkErr {
            message: format!("iLink {endpoint} returned error {code}"),
            expired: code == -14,
            retryable: false,
        });
    }
    Ok(val)
}

async fn ilink_post_with_base_info(
    base_url: &str,
    token: &str,
    endpoint: &str,
    mut payload: Value,
    timeout_secs: u64,
) -> Result<Value, ILinkErr> {
    if let Some(obj) = payload.as_object_mut() {
        obj.insert(
            "base_info".to_string(),
            json!({ "channel_version": ILINK_CHANNEL_VERSION }),
        );
    }
    ilink_request(
        base_url,
        Some(token),
        endpoint,
        Some(payload),
        &[],
        timeout_secs,
    )
    .await
}

fn load_installations(root: &FsPath) -> Result<Vec<WechatInstallation>, ServerError> {
    super::installation_store::load(&root.join("wechat_installations.json"))
        .map_err(|_| ServerError::InvalidRequest("Cannot read WeChat installations".into()))
}

fn save_installations(root: &FsPath, items: &[WechatInstallation]) -> Result<(), ServerError> {
    let p = root.join("wechat_installations.json");
    let body = serde_json::to_string_pretty(items)?;
    atomic_write_raw(&p, &body)
}

fn update_cursor_on_disk(
    root: &FsPath,
    base_dir: &FsPath,
    install_id: &str,
    token: &str,
    new_cursor: &str,
    shutdown: &Shutdown,
) {
    if new_cursor.is_empty() {
        return;
    }
    // Hold the write lock across the whole read-modify-write so a concurrent
    // delete cannot be undone by this cursor update.
    let Ok(_guard) = installations_write_lock() else {
        return;
    };
    // Reconnect can replace the poller without rotating its token while
    // this writer waits for the installation lock.
    if stopped(shutdown) {
        return;
    }
    let Ok(mut items) = load_installations(root) else {
        return;
    };
    let mut changed = false;
    for item in &mut items {
        if item.id != install_id || item.cursor == new_cursor {
            continue;
        }
        // A re-binding can reuse the same installation id with a new token.
        // An in-flight poller holding the old token must not advance the cursor
        // of the newly bound installation, or messages would be skipped.
        let current_token = decrypt_secret(base_dir, &item.encrypted_token);
        if current_token.as_deref().map(str::trim) != Some(token.trim()) {
            continue;
        }
        item.cursor = new_cursor.to_string();
        item.updated_at = now();
        changed = true;
    }
    if changed {
        let _ = save_installations(root, &items);
    }
}

fn with_current_entry(
    registry: &LiveRegistry,
    key: &str,
    shutdown: &Shutdown,
    update: impl FnOnce(&mut LiveWechatEntry),
) {
    registry.with(|reg| {
        // Check under the same lock used to replace an installation. A key
        // can be reused while the previous HTTP request is completing.
        if stopped(shutdown) {
            return;
        }
        if let Some(entry) = reg.get_mut(key) {
            update(entry);
        }
    });
}

fn update_live_status(
    registry: &LiveRegistry,
    key: &str,
    shutdown: &Shutdown,
    update: impl FnOnce(&mut WechatRuntimeStatus),
) {
    with_current_entry(registry, key, shutdown, |entry| update(&mut entry.status));
}

fn expire_authorization(entry: &mut LiveWechatEntry) {
    entry.stop();
    entry.status.connected = false;
    entry.status.state = "auth_expired".to_string();
    entry.status.last_error = Some("微信授权已过期，请在桌面端重新扫码绑定。".to_string());
}

fn confirms_ilink_reply(receipt: &Value, client_id: &str, owner_id: &str) -> bool {
    let valid_id = match receipt.get("message_id") {
        Some(Value::String(id)) => !id.trim().is_empty(),
        Some(value) => value.as_u64().is_some_and(|id| id > 0),
        None => false,
    };
    valid_id
        && ["ret", "errcode"].iter().all(|&key| {
            receipt
                .get(key)
                .is_none_or(|value| value.as_i64() == Some(0))
        })
        && receipt
            .get("client_id")
            .is_none_or(|value| value.as_str() == Some(client_id))
        && receipt
            .get("to_user_id")
            .is_none_or(|value| value.as_str() == Some(owner_id))
}

fn record_reply(
    registry: &LiveRegistry,
    key: &str,
    lease: &ReplyLease,
    result: Result<bool, ILinkErr>,
) {
    with_current_entry(registry, key, &lease.shutdown, |entry| {
        if !lease.active() {
            return;
        }
        match result {
            Ok(true) => entry.status.messages_replied += 1,
            Err(err) if err.expired => expire_authorization(entry),
            Ok(false) | Err(_) => {}
        }
    });
}

fn enrich_installation_json(
    registry: &LiveRegistry,
    agent_id: &str,
    inst: &WechatInstallation,
) -> Value {
    let key = runtime_key(agent_id, &inst.id);
    let rt = registry
        .with(|reg| reg.get(&key).map(|e| e.status.clone()))
        .flatten()
        .unwrap_or_default();
    let mut val = serde_json::to_value(inst).unwrap_or_else(|_| json!({}));
    if let Some(obj) = val.as_object_mut() {
        obj.remove("encrypted_token");
        obj.insert("connected".to_string(), json!(rt.connected));
        obj.insert("runtime_state".to_string(), json!(rt.state));
        obj.insert("last_connected_at".to_string(), json!(rt.last_connected_at));
        obj.insert("last_error".to_string(), json!(rt.last_error));
        obj.insert("messages_received".to_string(), json!(rt.messages_received));
        obj.insert("messages_replied".to_string(), json!(rt.messages_replied));
    }
    val
}

/// Starts background iLink pollers for all persisted active Personal WeChat pairings on server boot.
pub(crate) fn start_personal_wechat_connectors(state: &AppState) {
    let base = personal_base_dir(state);
    let Ok(entries) = fs::read_dir(&base) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if !path.is_dir() {
            continue;
        }
        let Some(agent_id) = path.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        for inst in load_installations(&path).unwrap_or_default() {
            if inst.status == "active" {
                spawn_wechat_connector(state, agent_id, &inst);
            }
        }
    }
}

fn stop_wechat_connector(registry: &LiveRegistry, agent_id: &str, install_id: &str) {
    let key = runtime_key(agent_id, install_id);
    registry.with(|reg| {
        if let Some(prev) = reg.remove(&key) {
            // Cancel the poller and every reply task it spawned before aborting.
            prev.stop();
        }
    });
}

fn spawn_wechat_connector(state: &AppState, agent_id: &str, inst: &WechatInstallation) {
    if inst.status != "active" {
        stop_wechat_connector(&state.personal_connectors.wechat, agent_id, &inst.id);
        return;
    }
    let base_dir = personal_base_dir(state);
    let Some(token) = decrypt_secret(&base_dir, &inst.encrypted_token) else {
        stop_wechat_connector(&state.personal_connectors.wechat, agent_id, &inst.id);
        return;
    };
    if token.trim().is_empty() {
        stop_wechat_connector(&state.personal_connectors.wechat, agent_id, &inst.id);
        return;
    }

    let key = runtime_key(agent_id, &inst.id);
    // Hold the registry lock across `tokio::spawn` + `insert` to prevent fast-connect status races.
    state.personal_connectors.wechat.with(|reg| {
        if let Some(prev) = reg.remove(&key) {
            prev.stop();
        }

        let state_clone = state.clone();
        let agent_id_owned = agent_id.to_string();
        let inst_clone = inst.clone();
        let key_clone = key.clone();
        let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);

        let handle = tokio::spawn(async move {
            run_personal_wechat_connector(
                state_clone,
                key_clone,
                agent_id_owned,
                inst_clone,
                token,
                shutdown_rx,
            )
            .await;
        });

        reg.insert(
            key,
            LiveWechatEntry {
                handle,
                status: WechatRuntimeStatus {
                    connected: false,
                    state: "connecting".to_string(),
                    ..Default::default()
                },
                shutdown_tx,
            },
        );
    });
}

fn extract_owner_text_messages(
    page: &Value,
    owner_id: &str,
) -> Vec<(String, Option<String>, String)> {
    let mut out = Vec::new();
    let Some(msgs) = page.get("msgs").and_then(Value::as_array) else {
        return out;
    };
    for msg in msgs {
        // Strict owner-only private chat gate (identical to python/cuemesh/wechat.py).
        if msg.get("message_type").and_then(Value::as_i64) != Some(1) {
            continue;
        }
        if msg
            .get("group_id")
            .and_then(Value::as_str)
            .is_some_and(|g| !g.trim().is_empty())
        {
            continue;
        }
        if msg.get("from_user_id").and_then(Value::as_str) != Some(owner_id) {
            continue;
        }
        let msg_id = msg
            .get("message_id")
            .or_else(|| msg.get("client_id"))
            .or_else(|| msg.get("seq"))
            .and_then(|v| {
                v.as_str()
                    .map(ToOwned::to_owned)
                    .or_else(|| v.as_i64().map(|n| n.to_string()))
            });
        let Some(event_id) = msg_id.filter(|s| !s.trim().is_empty()) else {
            continue;
        };
        let mut parts = Vec::new();
        if let Some(items) = msg.get("item_list").and_then(Value::as_array) {
            for item in items {
                if item.get("type").and_then(Value::as_i64) == Some(1) {
                    if let Some(t) = item
                        .pointer("/text_item/text")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    {
                        parts.push(t.to_string());
                    }
                }
            }
        }
        let content = parts.join("\n");
        if content.is_empty() || content.len() > MAX_INBOUND_BYTES {
            continue;
        }
        let context_token = msg
            .get("context_token")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned);
        out.push((event_id, context_token, content));
    }
    out
}

async fn run_personal_wechat_connector(
    state: AppState,
    key: String,
    agent_id: String,
    inst: WechatInstallation,
    token: String,
    shutdown_rx: Shutdown,
) {
    let root = workspace_root(&state, &agent_id);
    let base_dir = personal_base_dir(&state);
    let mut cursor = inst.cursor.clone();
    let mut backoff = Duration::from_secs(2);
    let mut started = false;
    let mut replies = ReplyWindow::new();

    loop {
        if stopped(&shutdown_rx) {
            return;
        }
        if !started {
            match ilink_post_with_base_info(
                &inst.base_url,
                &token,
                "msg/notifystart",
                json!({}),
                15,
            )
            .await
            {
                Ok(_) => {
                    started = true;
                    backoff = Duration::from_secs(2);
                    update_live_status(
                        &state.personal_connectors.wechat,
                        &key,
                        &shutdown_rx,
                        |s| {
                            s.connected = true;
                            s.state = "connected".to_string();
                            s.last_connected_at = Some(now());
                            s.last_error = None;
                        },
                    );
                }
                Err(err) if err.expired => {
                    with_current_entry(
                        &state.personal_connectors.wechat,
                        &key,
                        &shutdown_rx,
                        expire_authorization,
                    );
                    return;
                }
                Err(err) => {
                    update_live_status(
                        &state.personal_connectors.wechat,
                        &key,
                        &shutdown_rx,
                        |s| {
                            s.connected = false;
                            s.state = "reconnecting".to_string();
                            s.last_error = Some(err.message);
                        },
                    );
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_secs(30));
                    continue;
                }
            }
        }

        let page_res = ilink_post_with_base_info(
            &inst.base_url,
            &token,
            "getupdates",
            json!({ "get_updates_buf": cursor }),
            45,
        )
        .await;

        match page_res {
            Ok(page) => {
                backoff = Duration::from_secs(2);
                update_live_status(&state.personal_connectors.wechat, &key, &shutdown_rx, |s| {
                    s.connected = true;
                    s.state = "connected".to_string();
                    s.last_error = None;
                });
                let next_cursor = page
                    .get("get_updates_buf")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .map(ToOwned::to_owned);

                let messages = extract_owner_text_messages(&page, &inst.owner_id);
                // Only advance the cursor when every accepted message has been
                // durably recorded; otherwise we would skip work on restart.
                let mut cursor_advance_blocked = false;
                for (event_id, context_token, content) in messages {
                    if stopped(&shutdown_rx) {
                        return;
                    }
                    let dedup_channel = format!("personal_wechat:{agent_id}:{}", inst.id);
                    let Ok(is_new) = state
                        .store
                        .remember_channel_event(&dedup_channel, &event_id)
                        .await
                    else {
                        cursor_advance_blocked = true;
                        continue;
                    };
                    if !is_new {
                        continue;
                    }
                    update_live_status(
                        &state.personal_connectors.wechat,
                        &key,
                        &shutdown_rx,
                        |s| s.messages_received += 1,
                    );

                    let connectors = state.personal_connectors.clone();
                    let state_c = state.clone();
                    let agent_c = agent_id.clone();
                    let base_url_c = inst.base_url.clone();
                    let owner_c = inst.owner_id.clone();
                    let expected_owner = owner_c.clone();
                    let client_id = format!("cuemesh-{}", Uuid::new_v4().simple());
                    let expected_client = client_id.clone();
                    let inst_id_c = inst.id.clone();
                    let token_c = token.clone();
                    let key_c = key.clone();
                    let lease = replies.lease(&shutdown_rx);

                    // The inbox has consumed this event ID. Finish admission before
                    // the next poll can retire the current reply window.
                    let session = ensure_personal_session(&state_c, &agent_c).await;
                    if !lease.active() {
                        return;
                    }
                    let admitted = match session {
                        Ok(session) => {
                            let req_key = format!("personal-wechat:{inst_id_c}:{event_id}");
                            enqueue_prompt(&state_c, &session, &content, "wechat", Some(&req_key))
                                .await
                                .map_err(|_| "CueMesh 执行请求失败，请在桌面端查看。")
                        }
                        Err(_) => Err("CueMesh 个人智能体尚未就绪，请在桌面端检查。"),
                    };
                    let pending = async move {
                        let reply_text = match admitted {
                            Ok(task) => await_output(&state_c, &task)
                                .await
                                .ok()
                                .flatten()
                                .filter(|s| !s.trim().is_empty())
                                .unwrap_or_else(|| "CueMesh agent 未返回文本结果".to_string()),
                            Err(message) => message.to_string(),
                        };

                        let mut msg_obj = json!({
                            "from_user_id": "",
                            "to_user_id": owner_c,
                            "client_id": client_id,
                            "message_type": 2,
                            "message_state": 2,
                            "item_list": [{ "type": 1, "text_item": { "text": reply_text } }],
                        });
                        if let Some(ctx_tok) = context_token {
                            msg_obj["context_token"] = json!(ctx_tok);
                        }
                        msg_obj
                    };
                    tokio::spawn(async move {
                        let result = lease
                            .deliver(pending, |msg| {
                                ilink_post_with_base_info(
                                    &base_url_c,
                                    &token_c,
                                    "sendmessage",
                                    json!({ "msg": msg }),
                                    15,
                                )
                            })
                            .await;
                        if let Some(result) = result {
                            let confirmed = result.map(|receipt| {
                                confirms_ilink_reply(&receipt, &expected_client, &expected_owner)
                            });
                            record_reply(&connectors.wechat, &key_c, &lease, confirmed);
                        }
                    });
                }
                if let Some(next_cursor) = next_cursor {
                    if !cursor_advance_blocked && !stopped(&shutdown_rx) {
                        cursor = next_cursor.clone();
                        update_cursor_on_disk(
                            &root,
                            &base_dir,
                            &inst.id,
                            &token,
                            &cursor,
                            &shutdown_rx,
                        );
                    }
                }
            }
            Err(err) if err.expired => {
                with_current_entry(
                    &state.personal_connectors.wechat,
                    &key,
                    &shutdown_rx,
                    expire_authorization,
                );
                return;
            }
            Err(err) => {
                // Invalidate the old poll's replies before reconnect backoff.
                replies = ReplyWindow::new();
                started = false;
                update_live_status(&state.personal_connectors.wechat, &key, &shutdown_rx, |s| {
                    s.connected = false;
                    s.state = "reconnecting".to_string();
                    s.last_error = Some(err.message);
                });
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_secs(30));
            }
        }
    }
}

pub(crate) async fn list_wechat_installations(
    State(state): State<AppState>,
    Path(agent_id): Path<String>,
) -> Result<Json<Value>, ServerError> {
    let root = workspace_root(&state, &agent_id);
    ensure_workspace_dirs(&root)?;
    let installations = load_installations(&root).unwrap_or_default();
    let enriched: Vec<Value> = installations
        .iter()
        .map(|inst| enrich_installation_json(&state.personal_connectors.wechat, &agent_id, inst))
        .collect();
    Ok(Json(json!({
        "installations": enriched,
        "scan_install_supported": true,
        "protocol": "tencent_ilink",
    })))
}

#[derive(Deserialize, Default)]
pub(crate) struct BeginWechatScanRequest {
    pub bot_name: Option<String>,
}

pub(crate) async fn begin_wechat_scan_install(
    State(state): State<AppState>,
    Path(agent_id): Path<String>,
    body: Option<Json<BeginWechatScanRequest>>,
) -> Result<(StatusCode, Json<Value>), ServerError> {
    let root = workspace_root(&state, &agent_id);
    ensure_workspace_dirs(&root)?;
    let req = body.map(|b| b.0).unwrap_or_default();
    let bot_name = req
        .bot_name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("个人微信智能助手 (iLink)")
        .to_string();

    let session_id = format!("wxis_{}", Uuid::new_v4().simple());
    let now_ep = current_epoch_secs();
    let exp_ep = now_ep + WECHAT_QR_TTL_SECONDS;

    let base_url = match ilink_initial_base() {
        Ok(b) => b,
        Err(msg) => {
            return Ok((
                StatusCode::ACCEPTED,
                Json(json!({
                    "session_id": session_id,
                    "status": "error",
                    "error_reason": "invalid_endpoint",
                    "error_detail": msg,
                })),
            ));
        }
    };

    let qr_res = ilink_request(
        &base_url,
        None,
        "get_bot_qrcode",
        Some(json!({ "local_token_list": [] })),
        &[("bot_type", "3")],
        12,
    )
    .await;

    let (qr_id, qr_content, initial_status, err_reason, err_detail) = match qr_res {
        Ok(val) => {
            let qid = val
                .get("qrcode")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            let qimg = val
                .get("qrcode_img_content")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            if !qid.is_empty() && !qimg.is_empty() {
                (qid, qimg, "pending".to_string(), None, None)
            } else {
                (
                    String::new(),
                    String::new(),
                    "error".to_string(),
                    Some("generate_failed".to_string()),
                    Some("iLink did not return a pairing QR code".to_string()),
                )
            }
        }
        Err(err) => (
            String::new(),
            String::new(),
            "error".to_string(),
            Some("generate_failed".to_string()),
            Some(err.message),
        ),
    };

    let sess = WechatScanSession {
        session_id: session_id.clone(),
        agent_id: agent_id.clone(),
        bot_name,
        base_url,
        qr_id,
        qr_code_url: qr_content.clone(),
        pending_verify_code: None,
        status: initial_status.clone(),
        created_epoch: now_ep,
        expires_epoch: exp_ep,
        installation_id: None,
        error_reason: err_reason.clone(),
        error_detail: err_detail.clone(),
        generation: 0,
    };

    {
        let mut map = scan_sessions().lock().unwrap();
        map.retain(|_, v| now_ep - v.created_epoch < 600);
        map.insert(session_id.clone(), sess);
    }

    append_trace_event(
        &root,
        "wechat",
        "wechat.ilink.scan.begin",
        &format!("Started personal WeChat iLink QR session {session_id}"),
        json!({ "session_id": session_id, "status": initial_status }),
    );

    Ok((
        StatusCode::ACCEPTED,
        Json(json!({
            "session_id": session_id,
            "status": initial_status,
            "qr_code_url": if initial_status == "pending" { Some(qr_content) } else { None },
            "expires_in_seconds": WECHAT_QR_TTL_SECONDS,
            "poll_interval_seconds": 2,
            "error_reason": err_reason,
            "error_detail": err_detail,
        })),
    ))
}

async fn poll_and_advance_wechat_session(
    state: &AppState,
    agent_id: &str,
    session_id: &str,
) -> Result<Json<Value>, ServerError> {
    let snapshot = {
        let mut map = scan_sessions().lock().unwrap();
        let Some(sess) = map.get_mut(session_id) else {
            return Err(ServerError::NotFound(session_id.to_string()));
        };
        if sess.agent_id != agent_id {
            return Err(ServerError::NotFound(session_id.to_string()));
        }
        sess.expire_if_due(current_epoch_secs());
        sess.clone()
    };

    if snapshot.can_poll() && !snapshot.qr_id.is_empty() {
        let mut query: Vec<(&str, &str)> = vec![("qrcode", snapshot.qr_id.as_str())];
        if let Some(ref vc) = snapshot.pending_verify_code {
            query.push(("verify_code", vc.as_str()));
        }

        if let Ok(resp) = ilink_request(
            &snapshot.base_url,
            None,
            "get_qrcode_status",
            None,
            &query,
            8,
        )
        .await
        {
            let phase = resp.get("status").and_then(Value::as_str).unwrap_or("");
            match phase {
                "confirmed" => {
                    let bot_id = resp
                        .get("ilink_bot_id")
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    let owner_id = resp
                        .get("ilink_user_id")
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    let bot_token = resp
                        .get("bot_token")
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    let raw_base = resp
                        .get("baseurl")
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                        .unwrap_or(snapshot.base_url.as_str());
                    let verified_base =
                        trusted_ilink_base(raw_base).unwrap_or_else(|_| snapshot.base_url.clone());

                    if !bot_id.trim().is_empty()
                        && !owner_id.trim().is_empty()
                        && !bot_token.trim().is_empty()
                    {
                        // Serialize the claim, save and connector swap with delete/reconnect.
                        // No network I/O runs under this lock.
                        let _guard = installations_write_lock()?;
                        if !update_session_if_current(
                            session_id,
                            snapshot.generation,
                            WechatScanSession::claim_confirmation,
                        ) {
                            return poll_result_from_session(session_id);
                        }
                        let inst = match finalize_wechat_installation(
                            state,
                            agent_id,
                            bot_id,
                            &snapshot.bot_name,
                            owner_id,
                            &verified_base,
                            bot_token,
                        ) {
                            Ok(inst) => inst,
                            Err(err) => return confirmation_failed(session_id, err),
                        };
                        spawn_wechat_connector(state, agent_id, &inst);

                        {
                            let mut map = scan_sessions().lock().unwrap();
                            if let Some(s) = map.get_mut(session_id) {
                                s.status = "success".to_string();
                                s.pending_verify_code = None;
                                s.installation_id = Some(inst.id.clone());
                                s.generation = s.generation.saturating_add(1);
                            }
                        }
                        return Ok(Json(json!({
                            "status": "success",
                            "installation_id": inst.id,
                            "installation": enrich_installation_json(&state.personal_connectors.wechat, agent_id, &inst),
                            "poll_interval_seconds": 2,
                        })));
                    }
                }
                "scaned_but_redirect" => {
                    if let Some(host) = resp.get("redirect_host").and_then(Value::as_str) {
                        if let Ok(next_base) = trusted_ilink_base(&format!("https://{host}")) {
                            update_session_if_current(session_id, snapshot.generation, |s| {
                                s.redirect(next_base);
                            });
                        }
                    }
                }
                "need_verifycode" | "confirmed_but_need_verifycode" => {
                    update_session_if_current(session_id, snapshot.generation, |s| {
                        s.status = "needs_verify_code".to_string();
                        s.pending_verify_code = None;
                    });
                }
                "scaned" => {
                    update_session_if_current(session_id, snapshot.generation, |s| {
                        s.status = "scanned".to_string();
                        s.pending_verify_code = None;
                    });
                }
                "wait" => {
                    update_session_if_current(session_id, snapshot.generation, |s| {
                        s.pending_verify_code = None;
                    });
                }
                "expired" | "verify_code_blocked" | "binded_redirect" => {
                    let detail = match phase {
                        "expired" => "微信配对二维码已过期，请刷新重试。",
                        "verify_code_blocked" => "验证码尝试次数过多，请稍后刷新二维码重试。",
                        "binded_redirect" => "该微信账号已存在有效绑定。",
                        _ => "微信扫码状态异常。",
                    };
                    update_session_if_current(session_id, snapshot.generation, |s| {
                        s.status = "error".to_string();
                        s.error_reason = Some(phase.to_string());
                        s.error_detail = Some(detail.to_string());
                    });
                }
                _ => {}
            }
        }
    }

    poll_result_from_session(session_id)
}

pub(crate) async fn get_wechat_scan_status(
    State(state): State<AppState>,
    Path((agent_id, session_id)): Path<(String, String)>,
) -> Result<Json<Value>, ServerError> {
    poll_and_advance_wechat_session(&state, &agent_id, &session_id).await
}

#[derive(Deserialize)]
pub(crate) struct VerifyWechatPinRequest {
    pub verify_code: String,
}

pub(crate) async fn verify_wechat_scan_pin(
    State(state): State<AppState>,
    Path((agent_id, session_id)): Path<(String, String)>,
    Json(req): Json<VerifyWechatPinRequest>,
) -> Result<Json<Value>, ServerError> {
    let code = req.verify_code.trim();
    if code.is_empty() || !code.chars().all(|c| c.is_ascii_digit()) {
        return Err(ServerError::InvalidRequest(
            "请输入微信手机端显示的纯数字配对验证码".into(),
        ));
    }
    {
        let mut map = scan_sessions().lock().unwrap();
        let Some(sess) = map.get_mut(&session_id) else {
            return Err(ServerError::NotFound(session_id));
        };
        if sess.agent_id != agent_id {
            return Err(ServerError::NotFound(session_id));
        }
        sess.expire_if_due(current_epoch_secs());
        if !sess.can_poll() {
            // Build the response from the session we already hold. Calling
            // `poll_result_from_session` here would re-lock the non-reentrant
            // `scan_sessions` mutex and deadlock every WeChat pairing request.
            return Ok(wechat_session_status_json(sess));
        }
        // Bump the generation when a PIN is submitted so any in-flight poll
        // that snapshotted the older view is rejected by
        // `update_session_if_current` and cannot clear the freshly stored PIN.
        sess.submit_pin(code);
    }
    poll_and_advance_wechat_session(&state, &agent_id, &session_id).await
}

pub(crate) async fn reconnect_wechat_installation(
    State(state): State<AppState>,
    Path((agent_id, install_id)): Path<(String, String)>,
) -> Result<Json<Value>, ServerError> {
    let _guard = installations_write_lock()?;
    let root = workspace_root(&state, &agent_id);
    let items = load_installations(&root)?;
    let Some(inst) = items
        .into_iter()
        .find(|i| i.id == install_id && i.agent_id == agent_id)
    else {
        return Err(ServerError::NotFound(install_id));
    };
    spawn_wechat_connector(&state, &agent_id, &inst);
    Ok(Json(json!({
        "ok": true,
        "installation": enrich_installation_json(&state.personal_connectors.wechat, &agent_id, &inst),
    })))
}

pub(crate) async fn delete_wechat_installation(
    State(state): State<AppState>,
    Path((agent_id, install_id)): Path<(String, String)>,
) -> Result<Json<Value>, ServerError> {
    let _guard = installations_write_lock()?;
    let root = workspace_root(&state, &agent_id);
    let mut items = load_installations(&root)?;
    items.retain(|i| i.id != install_id || i.agent_id != agent_id);
    save_installations(&root, &items)?;
    stop_wechat_connector(&state.personal_connectors.wechat, &agent_id, &install_id);
    append_trace_event(
        &root,
        "wechat",
        "wechat.installation.removed",
        &format!("Removed personal WeChat iLink installation {install_id}"),
        json!({ "installation_id": install_id }),
    );
    let enriched: Vec<Value> = items
        .iter()
        .map(|inst| enrich_installation_json(&state.personal_connectors.wechat, &agent_id, inst))
        .collect();
    Ok(Json(json!({ "ok": true, "installations": enriched })))
}

/// The caller holds the installation lock until the connector has been replaced.
fn finalize_wechat_installation(
    state: &AppState,
    agent_id: &str,
    bot_id: &str,
    bot_name: &str,
    owner_id: &str,
    base_url: &str,
    token: &str,
) -> Result<WechatInstallation, ServerError> {
    let root = workspace_root(state, agent_id);
    ensure_workspace_dirs(&root)?;
    let base_dir = personal_base_dir(state);
    let mut items = load_installations(&root)?;
    let existing = WechatInstallation::for_renewal(&mut items, agent_id, bot_id, owner_id)
        .map_err(|BindingMismatch| {
            ServerError::Conflict("WeChat pairing identity mismatch".into())
        })?;
    let ts = now();
    let encrypted = encrypt_secret(&base_dir, token)
        .map_err(|e| ServerError::InvalidRequest(format!("wechat vault error: {e}")))?;

    let inst = if let Some(existing) = existing {
        if !bot_name.trim().is_empty() {
            existing.bot_name = bot_name.trim().to_string();
        }
        existing.owner_id_masked = mask_secret(owner_id);
        existing.base_url = base_url.to_string();
        existing.encrypted_token = encrypted;
        existing.token_masked = mask_secret(token);
        existing.status = "active".to_string();
        existing.updated_at = ts;
        existing.clone()
    } else {
        let created = WechatInstallation {
            id: format!("wxinst_{}", &Uuid::new_v4().simple().to_string()[..12]),
            agent_id: agent_id.to_string(),
            bot_id: bot_id.to_string(),
            bot_name: bot_name.to_string(),
            owner_id: owner_id.to_string(),
            owner_id_masked: mask_secret(owner_id),
            base_url: base_url.to_string(),
            encrypted_token: encrypted,
            token_masked: mask_secret(token),
            cursor: String::new(),
            status: "active".to_string(),
            created_at: ts.clone(),
            updated_at: ts,
        };
        items.insert(0, created.clone());
        created
    };

    save_installations(&root, &items)?;
    append_trace_event(
        &root,
        "wechat",
        "wechat.ilink.bound",
        &format!(
            "Paired personal WeChat iLink bot '{}' ({bot_id})",
            inst.bot_name
        ),
        json!({ "installation_id": inst.id, "bot_id": inst.bot_id }),
    );
    Ok(inst)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn authenticated_ilink_denials_are_terminal_but_transient_errors_are_not() {
        for code in [401, 403] {
            assert!(authorization_rejected(code, true));
        }
        for code in [429, 500, 503] {
            assert!(!authorization_rejected(code, true));
        }
        assert!(!authorization_rejected(403, false));
        let rejected = json!({"ret": -1, "errcode": -14});
        assert_eq!(ilink_error_code(&rejected, true), Some(-14));
        assert_eq!(ilink_error_code(&rejected, false), Some(-1));
        assert_eq!(
            ilink_error_code(&json!({"ret": 0, "errcode": 0}), true),
            None
        );
    }

    #[tokio::test]
    async fn rejected_send_revokes_other_replies_and_cannot_stop_a_replacement() {
        use std::cell::Cell;
        use std::future::{pending, ready};
        use std::task::Poll;

        // Inert handles only. No AppState, task submission, store or HTTP client.
        let registry = LiveRegistry::default();
        let key = runtime_key("synthetic-revocation", "same-installation");
        let install = || {
            let (shutdown_tx, shutdown) = tokio::sync::watch::channel(false);
            registry.with(|rows| {
                rows.insert(
                    key.clone(),
                    LiveWechatEntry {
                        handle: tokio::spawn(pending()),
                        status: WechatRuntimeStatus::default(),
                        shutdown_tx,
                    },
                )
            });
            shutdown
        };
        let denial = || ILinkErr {
            message: "denied".into(),
            expired: true,
            retryable: false,
        };
        let old = install();
        let window = ReplyWindow::new();
        let lease = window.lease(&old);
        let (release, output) = tokio::sync::oneshot::channel::<Value>();
        let calls = Cell::new(0);
        let mut waiting = Box::pin(lease.deliver(output, |_| {
            calls.set(calls.get() + 1);
            ready(())
        }));
        assert!(futures_util::poll!(&mut waiting).is_pending());
        record_reply(&registry, &key, &lease, Err(denial()));
        let expired = registry.with(|rows| rows.remove(&key).unwrap()).unwrap();
        assert_eq!(expired.status.state, "auth_expired");
        assert!(stopped(&old));
        release.send(json!({"text":"late"})).unwrap();
        assert_eq!(futures_util::poll!(&mut waiting), Poll::Ready(None));
        assert_eq!(calls.get(), 0);

        let replacement = install();
        record_reply(&registry, &key, &lease, Ok(true));
        record_reply(&registry, &key, &lease, Err(denial()));
        update_live_status(&registry, &key, &old, |status| status.connected = true);
        let current = registry.with(|rows| rows.remove(&key).unwrap()).unwrap();
        assert!(!stopped(&replacement));
        assert_eq!(current.status.messages_replied, 0);
        assert!(!current.status.connected);
        current.stop();
    }

    #[test]
    fn only_a_confirmed_ilink_reply_counts() {
        let confirmed = |receipt: Value| confirms_ilink_reply(&receipt, "attempt", "owner");
        for invalid in [
            json!({}),
            json!({"message_id":"  "}),
            json!({"message_id":true}),
            json!({"message_id":0}),
            json!({"message_id":-1}),
            json!({"message_id":1,"ret":"invalid"}),
            json!({"message_id":1,"client_id":"previous"}),
            json!({"message_id":1,"to_user_id":"another"}),
        ] {
            assert!(!confirmed(invalid));
        }
        assert!(confirmed(json!({"message_id":"receipt"})));
        assert!(confirmed(
            json!({"message_id":1,"client_id":"attempt","to_user_id":"owner"})
        ));
    }

    #[tokio::test]
    async fn shutting_down_one_service_cancels_its_reply_but_keeps_the_peer_connected() {
        let (_first_home, first) = crate::personal::tests::pairing_test_state().await;
        let (_other_home, other) = crate::personal::tests::pairing_test_state().await;
        let draining = first.clone();
        let attach = |state: &AppState| {
            let (shutdown_tx, shutdown) = tokio::sync::watch::channel(false);
            state.personal_connectors.wechat.with(|rows| {
                rows.insert(
                    runtime_key("lead", "sample"),
                    LiveWechatEntry {
                        handle: tokio::spawn(std::future::pending()),
                        status: WechatRuntimeStatus::default(),
                        shutdown_tx,
                    },
                );
                shutdown
            })
        };
        let old = attach(&first).unwrap();
        let peer = attach(&other).unwrap();
        let connection = ReplyWindow::new();
        let lease = connection.lease(&old);
        let mut pending = Box::pin(lease.deliver(std::future::pending::<()>(), std::future::ready));
        assert!(futures_util::poll!(&mut pending).is_pending());
        first.personal_connectors.shutdown();
        assert!(matches!(
            futures_util::poll!(&mut pending),
            std::task::Poll::Ready(None)
        ));
        assert!(attach(&draining).is_none());
        assert!(!stopped(&peer));
        other.personal_connectors.shutdown();
        assert!(stopped(&peer));
    }

    #[tokio::test]
    async fn failed_deletion_keeps_wechat_connector_running() {
        let (_tmp, state) = crate::personal::tests::pairing_test_state().await;
        let root = workspace_root(&state, "lead");
        ensure_workspace_dirs(&root).unwrap();
        fs::write(root.join("wechat_installations.json"), "[").unwrap();
        let id = Uuid::new_v4().to_string();
        let key = runtime_key("lead", &id);
        let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
        let registry = &state.personal_connectors.wechat;
        registry.with(|rows| {
            rows.insert(
                key.clone(),
                LiveWechatEntry {
                    handle: tokio::spawn(std::future::pending()),
                    status: WechatRuntimeStatus::default(),
                    shutdown_tx,
                },
            )
        });
        let result =
            delete_wechat_installation(State(state.clone()), Path(("lead".into(), id))).await;
        let entry = registry.with(|rows| rows.remove(&key).unwrap()).unwrap();
        assert!(result.is_err());
        assert!(!entry.handle.is_finished());
        assert!(!*shutdown_rx.borrow());
        assert_eq!(
            fs::read_to_string(root.join("wechat_installations.json")).unwrap(),
            "["
        );
        entry.handle.abort();
    }

    #[test]
    fn trusted_ilink_base_enforces_weixin_domain() {
        assert_eq!(
            trusted_ilink_base("https://ilinkai.weixin.qq.com/").unwrap(),
            "https://ilinkai.weixin.qq.com"
        );
        assert!(trusted_ilink_base("http://ilinkai.weixin.qq.com").is_err());
        assert!(trusted_ilink_base("https://ilinkai.weixin.qq.com.evil.com").is_err());
        assert!(trusted_ilink_base("https://evil.com@ilinkai.weixin.qq.com").is_err());
        assert!(trusted_ilink_base("https://ilinkai.weixin.qq.com:8443").is_err());
    }

    /// The expired-PIN branch of `verify_wechat_scan_pin` used to call
    /// `poll_result_from_session` while still holding the `scan_sessions`
    /// mutex; because that helper re-locks the same non-reentrant mutex, any
    /// expired PIN request deadlocked the whole WeChat pairing flow. Keep a
    /// regression that returns promptly with the terminal `error` status.
    #[tokio::test]
    async fn expired_pin_verification_does_not_deadlock_and_marks_session_expired() {
        use cuemesh_core::Directory;
        use cuemesh_manifest::ManifestSet;
        use cuemesh_persist::{SqliteStore, Store};
        use std::sync::Arc;

        let tmp = tempfile::tempdir().unwrap();
        let manifest_dir = tmp.path().join("manifests");
        std::fs::create_dir_all(&manifest_dir).unwrap();
        std::fs::write(
            manifest_dir.join("team.cuemesh.yaml"),
            r#"apiVersion: cuemesh.dev/v1
kind: Team
metadata:
  name: wechat-deadlock-test
agents:
  - id: lead
    type: generic
    entrypoints:
      acp:
        command: ["echo", "ok"]
"#,
        )
        .unwrap();
        let directory = Directory::new(ManifestSet::load(&manifest_dir).unwrap());
        let store = Arc::new(SqliteStore::open_memory().unwrap());
        store.migrate().await.unwrap();
        let state = crate::AppState::new(directory, store, "local", "127.0.0.1:7474", None)
            .unwrap()
            .with_personal_directory(tmp.path().join("personal"));

        let session_id = "sess_expired_pin_deadlock";
        let agent_id = "lead";
        {
            let mut map = scan_sessions().lock().unwrap();
            map.insert(
                session_id.to_string(),
                WechatScanSession {
                    session_id: session_id.to_string(),
                    agent_id: agent_id.to_string(),
                    bot_name: "bot".to_string(),
                    base_url: ILINK_DEFAULT_BASE.to_string(),
                    qr_id: "qr".to_string(),
                    qr_code_url: "https://example.invalid/qr".to_string(),
                    pending_verify_code: None,
                    status: "needs_verify_code".to_string(),
                    created_epoch: current_epoch_secs() - 1000,
                    expires_epoch: current_epoch_secs() - 1,
                    installation_id: None,
                    error_reason: None,
                    error_detail: None,
                    generation: 0,
                },
            );
        }

        let result = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            verify_wechat_scan_pin(
                State(state),
                Path((agent_id.to_string(), session_id.to_string())),
                Json(VerifyWechatPinRequest {
                    verify_code: "123456".to_string(),
                }),
            ),
        )
        .await
        .expect("expired PIN verification must not deadlock");

        let body = result.expect("handler must return a JSON body").0;
        assert_eq!(body["status"], "error");
        assert_eq!(body["error_reason"], "expired");

        // The terminal transition bumped the generation, so a late confirmation
        // poll cannot revive the expired pairing.
        let sess = scan_sessions()
            .lock()
            .unwrap()
            .get(session_id)
            .unwrap()
            .clone();
        assert_eq!(sess.status, "error");
        assert_eq!(sess.generation, 1);
    }

    #[test]
    fn extract_owner_text_messages_blocks_groups_and_non_owners() {
        let page = json!({
            "msgs": [
                {
                    "message_type": 1,
                    "from_user_id": "owner_1",
                    "message_id": "m1",
                    "context_token": "ctx1",
                    "item_list": [{ "type": 1, "text_item": { "text": "hello buddy" } }]
                },
                {
                    "message_type": 1,
                    "group_id": "grp_99",
                    "from_user_id": "owner_1",
                    "message_id": "m2",
                    "item_list": [{ "type": 1, "text_item": { "text": "group noise" } }]
                },
                {
                    "message_type": 1,
                    "from_user_id": "stranger_2",
                    "message_id": "m3",
                    "item_list": [{ "type": 1, "text_item": { "text": "spoof" } }]
                }
            ]
        });
        let extracted = extract_owner_text_messages(&page, "owner_1");
        assert_eq!(extracted.len(), 1);
        assert_eq!(extracted[0].0, "m1");
        assert_eq!(extracted[0].1.as_deref(), Some("ctx1"));
        assert_eq!(extracted[0].2, "hello buddy");
    }
}
