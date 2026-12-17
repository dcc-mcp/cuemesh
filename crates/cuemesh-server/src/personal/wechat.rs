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

use super::lanes::ensure_personal_session;
use super::vault::{decrypt_secret, encrypt_secret, mask_secret, url_encode_component};
use super::workspace::{
    append_trace_event, ensure_workspace_dirs, personal_base_dir, workspace_root,
};
use crate::{await_output, enqueue_prompt, now, AppState, ServerError};
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::Json;
use base64::{engine::general_purpose::STANDARD as B64, Engine as _};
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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WechatInstallation {
    pub id: String,
    pub agent_id: String,
    pub bot_id: String,
    pub bot_name: String,
    pub owner_id: String,
    pub owner_id_masked: String,
    pub base_url: String,
    /// Reversible encrypted iLink `bot_token` — persisted on disk, explicitly stripped from
    /// all HTTP JSON responses in `enrich_installation_json`!
    #[serde(default)]
    pub encrypted_token: String,
    #[serde(default)]
    pub token_masked: String,
    #[serde(default)]
    pub cursor: String,
    pub status: String,
    pub created_at: String,
    pub updated_at: String,
}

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

#[derive(Debug, Clone)]
struct WechatScanSession {
    #[allow(dead_code)]
    session_id: String,
    agent_id: String,
    bot_name: String,
    base_url: String,
    qr_id: String,
    qr_code_url: String,
    pending_verify_code: Option<String>,
    /// `"pending" | "scanned" | "needs_verify_code" | "success" | "error"`
    status: String,
    created_epoch: i64,
    expires_epoch: i64,
    installation_id: Option<String>,
    error_reason: Option<String>,
    error_detail: Option<String>,
    /// Incremented on every terminal transition so a stale poll or a duplicate
    /// confirmation cannot overwrite a completed pairing.
    generation: u64,
}

struct LiveWechatEntry {
    handle: tokio::task::JoinHandle<()>,
    status: WechatRuntimeStatus,
    /// Signals the poller and all reply tasks it spawned to stop. Dropping a
    /// connector (delete / re-pair / shutdown) cancels pending replies so they
    /// cannot send with a stale token or recipient.
    shutdown_tx: tokio::sync::watch::Sender<bool>,
}

static WECHAT_SCAN_SESSIONS: OnceLock<Mutex<HashMap<String, WechatScanSession>>> = OnceLock::new();
static PERSONAL_WECHAT_LIVE: OnceLock<Mutex<HashMap<String, LiveWechatEntry>>> = OnceLock::new();
/// Serializes installation-list read-modify-write cycles so a stale cursor
/// write cannot resurrect an installation deleted concurrently.
static INSTALLATIONS_WRITE_LOCK: OnceLock<Mutex<()>> = OnceLock::new();

fn scan_sessions() -> &'static Mutex<HashMap<String, WechatScanSession>> {
    WECHAT_SCAN_SESSIONS.get_or_init(|| Mutex::new(HashMap::new()))
}

fn installations_write_lock() -> &'static Mutex<()> {
    INSTALLATIONS_WRITE_LOCK.get_or_init(|| Mutex::new(()))
}

/// Build a status response from a session value without taking any lock.
///
/// Callers that already hold the `scan_sessions` mutex must use this helper
/// instead of `poll_result_from_session`, which re-locks the same
/// non-reentrant mutex and would deadlock.
fn wechat_session_status_json(snap: &WechatScanSession) -> Json<serde_json::Value> {
    let active = matches!(
        snap.status.as_str(),
        "pending" | "scanned" | "needs_verify_code" | "confirming"
    );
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
    let snap = {
        scan_sessions()
            .lock()
            .map_err(|_| ServerError::InvalidRequest("wechat session lock poisoned".into()))?
            .get(session_id)
            .cloned()
            .ok_or_else(|| ServerError::NotFound(session_id.to_string()))?
    };
    Ok(wechat_session_status_json(&snap))
}

/// Apply a session update only if no terminal transition happened since the
/// snapshot was taken. Bumps `generation` when the update makes the session
/// terminal so concurrent/older replies are rejected.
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
    if sess.generation != snapshot_generation {
        return false;
    }
    apply(sess);
    if !matches!(
        sess.status.as_str(),
        "pending" | "scanned" | "needs_verify_code" | "confirming"
    ) {
        sess.generation = sess.generation.saturating_add(1);
    }
    true
}

fn live_registry() -> &'static Mutex<HashMap<String, LiveWechatEntry>> {
    PERSONAL_WECHAT_LIVE.get_or_init(|| Mutex::new(HashMap::new()))
}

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
            expired: status.as_u16() == 401,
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
    for key in ["ret", "errcode"] {
        if let Some(code) = val.get(key).and_then(Value::as_i64) {
            if code != 0 {
                return Err(ILinkErr {
                    message: format!("iLink {endpoint} returned error {code}"),
                    expired: code == -14,
                    retryable: false,
                });
            }
        }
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

fn load_installations(root: &FsPath) -> Vec<WechatInstallation> {
    let p = root.join("wechat_installations.json");
    fs::read_to_string(p)
        .ok()
        .and_then(|s| serde_json::from_str::<Vec<WechatInstallation>>(&s).ok())
        .unwrap_or_default()
}

fn save_installations(root: &FsPath, items: &[WechatInstallation]) -> Result<(), ServerError> {
    let p = root.join("wechat_installations.json");
    if let Some(parent) = p.parent() {
        let _ = fs::create_dir_all(parent);
    }
    let body = serde_json::to_string_pretty(items)?;
    fs::write(&p, body).map_err(|e| ServerError::InvalidRequest(format!("wechat save failed: {e}")))
}

fn update_cursor_on_disk(
    root: &FsPath,
    base_dir: &FsPath,
    install_id: &str,
    token: &str,
    new_cursor: &str,
) {
    if new_cursor.is_empty() {
        return;
    }
    // Hold the write lock across the whole read-modify-write so a concurrent
    // delete cannot be undone by this cursor update.
    let Ok(_guard) = installations_write_lock().lock() else {
        return;
    };
    let mut items = load_installations(root);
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

fn update_live_status(key: &str, update: impl FnOnce(&mut WechatRuntimeStatus)) {
    if let Ok(mut reg) = live_registry().lock() {
        if let Some(entry) = reg.get_mut(key) {
            update(&mut entry.status);
        }
    }
}

fn enrich_installation_json(agent_id: &str, inst: &WechatInstallation) -> Value {
    let key = runtime_key(agent_id, &inst.id);
    let rt = live_registry()
        .lock()
        .ok()
        .and_then(|reg| reg.get(&key).map(|e| e.status.clone()))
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
        for inst in load_installations(&path) {
            if inst.status == "active" {
                spawn_wechat_connector(state, agent_id, &inst);
            }
        }
    }
}

/// Aborts all live Personal WeChat iLink pollers during graceful shutdown.
pub(crate) fn stop_all_personal_wechat_connectors() {
    if let Ok(mut reg) = live_registry().lock() {
        for (_, entry) in reg.drain() {
            entry.handle.abort();
        }
    }
}

fn stop_wechat_connector(agent_id: &str, install_id: &str) {
    let key = runtime_key(agent_id, install_id);
    if let Ok(mut reg) = live_registry().lock() {
        if let Some(prev) = reg.remove(&key) {
            // Cancel the poller and every reply task it spawned before aborting.
            let _ = prev.shutdown_tx.send(true);
            prev.handle.abort();
        }
    }
}

fn spawn_wechat_connector(state: &AppState, agent_id: &str, inst: &WechatInstallation) {
    if inst.status != "active" {
        stop_wechat_connector(agent_id, &inst.id);
        return;
    }
    let base_dir = personal_base_dir(state);
    let Some(token) = decrypt_secret(&base_dir, &inst.encrypted_token) else {
        stop_wechat_connector(agent_id, &inst.id);
        return;
    };
    if token.trim().is_empty() {
        stop_wechat_connector(agent_id, &inst.id);
        return;
    }

    let key = runtime_key(agent_id, &inst.id);
    // Hold the registry lock across `tokio::spawn` + `insert` to prevent fast-connect status races.
    if let Ok(mut reg) = live_registry().lock() {
        if let Some(prev) = reg.remove(&key) {
            let _ = prev.shutdown_tx.send(true);
            prev.handle.abort();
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
    }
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
    shutdown_rx: tokio::sync::watch::Receiver<bool>,
) {
    let root = workspace_root(&state, &agent_id);
    let base_dir = personal_base_dir(&state);
    let mut cursor = inst.cursor.clone();
    let mut backoff = Duration::from_secs(2);
    let mut started = false;

    loop {
        if *shutdown_rx.borrow() {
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
                    update_live_status(&key, |s| {
                        s.connected = true;
                        s.state = "connected".to_string();
                        s.last_connected_at = Some(now());
                        s.last_error = None;
                    });
                }
                Err(err) if err.expired => {
                    update_live_status(&key, |s| {
                        s.connected = false;
                        s.state = "auth_expired".to_string();
                        s.last_error = Some("微信授权已过期，请在桌面端重新扫码绑定。".to_string());
                    });
                    return;
                }
                Err(err) => {
                    update_live_status(&key, |s| {
                        s.connected = false;
                        s.state = "reconnecting".to_string();
                        s.last_error = Some(err.message);
                    });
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
                update_live_status(&key, |s| {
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
                    update_live_status(&key, |s| s.messages_received += 1);

                    let state_c = state.clone();
                    let agent_c = agent_id.clone();
                    let base_url_c = inst.base_url.clone();
                    let owner_c = inst.owner_id.clone();
                    let inst_id_c = inst.id.clone();
                    let token_c = token.clone();
                    let key_c = key.clone();
                    let reply_shutdown = shutdown_rx.clone();

                    tokio::spawn(async move {
                        // Do not start work for an installation that was stopped
                        // while the page was being processed.
                        if *reply_shutdown.borrow() {
                            return;
                        }
                        let reply_text = match ensure_personal_session(&state_c, &agent_c).await {
                            Ok(session) => {
                                let req_key = format!("personal-wechat:{inst_id_c}:{event_id}");
                                match enqueue_prompt(
                                    &state_c,
                                    &session,
                                    &content,
                                    "wechat",
                                    Some(&req_key),
                                )
                                .await
                                {
                                    Ok(task) => await_output(&state_c, &task)
                                        .await
                                        .ok()
                                        .flatten()
                                        .filter(|s| !s.trim().is_empty())
                                        .unwrap_or_else(|| {
                                            "CueMesh agent 未返回文本结果".to_string()
                                        }),
                                    Err(_) => "CueMesh 执行请求失败，请在桌面端查看。".to_string(),
                                }
                            }
                            Err(_) => "CueMesh 个人智能体尚未就绪，请在桌面端检查。".to_string(),
                        };

                        let mut msg_obj = json!({
                            "from_user_id": "",
                            "to_user_id": owner_c,
                            "client_id": format!("cuemesh-{}", Uuid::new_v4().simple()),
                            "message_type": 2,
                            "message_state": 2,
                            "item_list": [{ "type": 1, "text_item": { "text": reply_text } }],
                        });
                        if *reply_shutdown.borrow() {
                            return;
                        }
                        if let Some(ctx_tok) = context_token {
                            msg_obj["context_token"] = json!(ctx_tok);
                        }
                        if ilink_post_with_base_info(
                            &base_url_c,
                            &token_c,
                            "sendmessage",
                            json!({ "msg": msg_obj }),
                            15,
                        )
                        .await
                        .is_ok()
                        {
                            update_live_status(&key_c, |s| s.messages_replied += 1);
                        }
                    });
                }
                if let Some(next_cursor) = next_cursor {
                    if !cursor_advance_blocked && !*shutdown_rx.borrow() {
                        cursor = next_cursor.clone();
                        update_cursor_on_disk(&root, &base_dir, &inst.id, &token, &cursor);
                    }
                }
            }
            Err(err) if err.expired => {
                update_live_status(&key, |s| {
                    s.connected = false;
                    s.state = "auth_expired".to_string();
                    s.last_error = Some("微信授权已过期，请在桌面端重新扫码绑定。".to_string());
                });
                return;
            }
            Err(err) => {
                started = false;
                update_live_status(&key, |s| {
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
    let installations = load_installations(&root);
    let enriched: Vec<Value> = installations
        .iter()
        .map(|inst| enrich_installation_json(&agent_id, inst))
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
    let now_ep = current_epoch_secs();
    let snapshot = {
        let mut map = scan_sessions().lock().unwrap();
        let Some(sess) = map.get_mut(session_id) else {
            return Err(ServerError::NotFound(session_id.to_string()));
        };
        if sess.agent_id != agent_id {
            return Err(ServerError::NotFound(session_id.to_string()));
        }
        if matches!(
            sess.status.as_str(),
            "pending" | "scanned" | "needs_verify_code" | "confirming"
        ) && now_ep >= sess.expires_epoch
        {
            sess.status = "error".to_string();
            sess.error_reason = Some("expired".to_string());
            sess.error_detail = Some("微信扫码二维码已过期，请刷新重试。".to_string());
            // Bump the generation on expiry so an in-flight poll that captured
            // the older generation cannot apply a late `confirmed` result and
            // overwrite the expired terminal state with an installation.
            sess.generation = sess.generation.saturating_add(1);
        }
        sess.clone()
    };

    if matches!(
        snapshot.status.as_str(),
        "pending" | "scanned" | "needs_verify_code"
    ) && !snapshot.qr_id.is_empty()
    {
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

                    if !bot_id.is_empty() && !owner_id.is_empty() && !bot_token.is_empty() {
                        // Single-flight: only one caller may claim this session
                        // for finalization; a stale poll from an earlier GET
                        // must not persist a second installation.
                        if !update_session_if_current(session_id, snapshot.generation, |s| {
                            s.status = "confirming".to_string();
                        }) {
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
                            Err(err) => {
                                // A transient save failure must not strand the
                                // session in `confirming` forever. Return it to
                                // a retryable state so the next poll can finish
                                // the pairing once storage recovers.
                                let mut map = scan_sessions().lock().unwrap();
                                if let Some(s) = map.get_mut(session_id) {
                                    if s.status == "confirming" {
                                        s.status = "needs_verify_code".to_string();
                                        s.pending_verify_code = None;
                                    }
                                }
                                return Err(err);
                            }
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
                            "installation": enrich_installation_json(agent_id, &inst),
                            "poll_interval_seconds": 2,
                        })));
                    }
                }
                "scaned_but_redirect" => {
                    if let Some(host) = resp.get("redirect_host").and_then(Value::as_str) {
                        if let Ok(next_base) = trusted_ilink_base(&format!("https://{host}")) {
                            update_session_if_current(session_id, snapshot.generation, |s| {
                                s.base_url = next_base;
                                s.status = "scanned".to_string();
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

    let updated = {
        let map = scan_sessions().lock().unwrap();
        map.get(session_id)
            .cloned()
            .ok_or_else(|| ServerError::NotFound(session_id.to_string()))?
    };
    let remaining = (updated.expires_epoch - now_ep).max(0);
    let active = matches!(
        updated.status.as_str(),
        "pending" | "scanned" | "needs_verify_code" | "confirming"
    );
    Ok(Json(json!({
        "status": updated.status,
        "qr_code_url": if active { Some(updated.qr_code_url) } else { None },
        "expires_in_seconds": if active { Some(remaining) } else { None },
        "poll_interval_seconds": 2,
        "installation_id": updated.installation_id,
        "error_reason": updated.error_reason,
        "error_detail": updated.error_detail,
    })))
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
    let now_ep = current_epoch_secs();
    {
        let mut map = scan_sessions().lock().unwrap();
        let Some(sess) = map.get_mut(&session_id) else {
            return Err(ServerError::NotFound(session_id));
        };
        if sess.agent_id != agent_id {
            return Err(ServerError::NotFound(session_id));
        }
        // A confirmation arriving after the QR TTL has elapsed must not revive
        // an expired pairing; force the session into its terminal state first.
        if now_ep >= sess.expires_epoch {
            if matches!(
                sess.status.as_str(),
                "pending" | "scanned" | "needs_verify_code" | "confirming"
            ) {
                sess.status = "error".to_string();
                sess.error_reason = Some("expired".to_string());
                sess.error_detail = Some("微信扫码二维码已过期，请刷新重试。".to_string());
                sess.generation = sess.generation.saturating_add(1);
            }
            // Build the response from the session we already hold. Calling
            // `poll_result_from_session` here would re-lock the non-reentrant
            // `scan_sessions` mutex and deadlock every WeChat pairing request.
            return Ok(wechat_session_status_json(sess));
        }
        // Bump the generation when a PIN is submitted so any in-flight poll
        // that snapshotted the older view is rejected by
        // `update_session_if_current` and cannot clear the freshly stored PIN.
        sess.pending_verify_code = Some(code.to_string());
        sess.generation = sess.generation.saturating_add(1);
    }
    poll_and_advance_wechat_session(&state, &agent_id, &session_id).await
}

pub(crate) async fn reconnect_wechat_installation(
    State(state): State<AppState>,
    Path((agent_id, install_id)): Path<(String, String)>,
) -> Result<Json<Value>, ServerError> {
    let root = workspace_root(&state, &agent_id);
    let items = load_installations(&root);
    let Some(inst) = items.into_iter().find(|i| i.id == install_id) else {
        return Err(ServerError::NotFound(install_id));
    };
    spawn_wechat_connector(&state, &agent_id, &inst);
    Ok(Json(json!({
        "ok": true,
        "installation": enrich_installation_json(&agent_id, &inst),
    })))
}

pub(crate) async fn delete_wechat_installation(
    State(state): State<AppState>,
    Path((agent_id, install_id)): Path<(String, String)>,
) -> Result<Json<Value>, ServerError> {
    stop_wechat_connector(&agent_id, &install_id);
    let root = workspace_root(&state, &agent_id);
    let _guard = installations_write_lock()
        .lock()
        .map_err(|_| ServerError::InvalidRequest("wechat write lock poisoned".into()))?;
    let mut items = load_installations(&root);
    items.retain(|i| i.id != install_id);
    save_installations(&root, &items)?;
    append_trace_event(
        &root,
        "wechat",
        "wechat.installation.removed",
        &format!("Removed personal WeChat iLink installation {install_id}"),
        json!({ "installation_id": install_id }),
    );
    let enriched: Vec<Value> = items
        .iter()
        .map(|inst| enrich_installation_json(&agent_id, inst))
        .collect();
    Ok(Json(json!({ "ok": true, "installations": enriched })))
}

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
    let _guard = installations_write_lock()
        .lock()
        .map_err(|_| ServerError::InvalidRequest("wechat write lock poisoned".into()))?;
    let mut items = load_installations(&root);
    let ts = now();
    let encrypted = encrypt_secret(&base_dir, token)
        .map_err(|e| ServerError::InvalidRequest(format!("wechat vault error: {e}")))?;

    let inst = if let Some(existing) = items.iter_mut().find(|i| i.bot_id == bot_id) {
        if !bot_name.trim().is_empty() {
            existing.bot_name = bot_name.trim().to_string();
        }
        existing.owner_id = owner_id.to_string();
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
