//! Multica-aligned Enterprise WeChat (`WeCom`) Integration Module:
//! 1. Scan-Code Smart Bot Install (`work.weixin.qq.com/ai/qc/{generate,query_result}` with default
//!    source ID `"cuemesh"`, overridable via `CUEMESH_WECOM_SOURCE_ID` / UI config).
//! 2. Connect Existing Smart Bot (`BYO` long-connection `bot_id` + `secret` + optional live
//!    WebSocket handshake probe, or Group Webhook).
//! 3. Encrypted At-Rest Secret Storage (`personal::vault` AES-256-CBC + HMAC-SHA256) and
//!    Live Hot-Reloading WebSocket Connectors (`wss://openws.work.weixin.qq.com`) that route
//!    inbound `aibot_msg_callback` frames directly into the bound Personal Agent's lane.
//! 4. Auto-Discovery & 1-Click Reuse of existing WeCom installations across CueMesh / WorkBuddy.

use super::lanes::ensure_personal_session;
use super::vault::{decrypt_secret, encrypt_secret, mask_secret, url_encode_component};
use super::workspace::{
    append_trace_event, ensure_workspace_dirs, personal_base_dir, workspace_root,
};
use crate::{await_output, enqueue_prompt, now, AppState, ServerError};
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::Json;
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::fs;
use std::path::Path as FsPath;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot};
use tokio::time::timeout;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;
use uuid::Uuid;

const WECOM_DEFAULT_BASE_URL: &str = "https://work.weixin.qq.com";
const WECOM_DEFAULT_WS_URL: &str = "wss://openws.work.weixin.qq.com";
pub const DEFAULT_WECOM_SOURCE_ID: &str = "cuemesh";
const WECOM_QR_TTL_SECONDS: i64 = 300;
const WECOM_PROBE_TIMEOUT: Duration = Duration::from_secs(6);
const WECOM_VERIFY_TIMEOUT: Duration = Duration::from_secs(3);
const MAX_PENDING_VERIFICATIONS: usize = 16;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WecomInstallation {
    pub id: String,
    pub agent_id: String,
    pub bot_id: String,
    pub bot_name: String,
    /// `"aibot_longconn"` (Scan/BYO Smart Bot), `"group_webhook"`, or `"reused_existing"`
    pub mode: String,
    #[serde(default)]
    pub webhook_url: Option<String>,
    /// Legacy one-way SHA-256 fingerprint (pre-v0.12). Kept only for reading older JSON files.
    #[serde(default)]
    pub sealed_secret: String,
    /// Reversible authenticated ciphertext (`vault::encrypt_secret`) — persisted on disk,
    /// explicitly stripped from all HTTP JSON responses in `enrich_installation_json`!
    #[serde(default)]
    pub encrypted_secret: String,
    #[serde(default)]
    pub secret_masked: String,
    pub secret_configured: bool,
    pub status: String,
    pub source_origin: String,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct WecomRuntimeStatus {
    pub ws_connected: bool,
    /// `"connected" | "connecting" | "reconnecting" | "auth_failed" | "needs_secret" | "webhook_only" | "disconnected"`
    pub ws_state: String,
    pub last_connected_at: Option<String>,
    pub last_error: Option<String>,
    pub messages_received: u64,
    pub messages_replied: u64,
}

impl Default for WecomRuntimeStatus {
    fn default() -> Self {
        Self {
            ws_connected: false,
            ws_state: "disconnected".to_string(),
            last_connected_at: None,
            last_error: None,
            messages_received: 0,
            messages_replied: 0,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DiscoveredWecomCandidate {
    pub candidate_id: String,
    pub bot_id: String,
    pub bot_name: String,
    pub mode: String,
    pub origin: String,
    #[serde(default)]
    pub webhook_url: Option<String>,
    pub already_bound_to: Option<String>,
}

#[derive(Debug, Clone)]
struct WecomScanSession {
    session_id: String,
    agent_id: String,
    provider_mode: String,
    scode: Option<String>,
    source_id: Option<String>,
    qr_code_url: String,
    status: String,
    created_epoch: i64,
    expires_epoch: i64,
    installation_id: Option<String>,
    error_reason: Option<String>,
    error_detail: Option<String>,
}

struct LiveWecomEntry {
    handle: tokio::task::JoinHandle<()>,
    status: WecomRuntimeStatus,
    generation: u64,
    connection: u64,
    probes: mpsc::UnboundedSender<ProbeRequest>,
}

struct ProbeRequest {
    connection: u64,
    reply: oneshot::Sender<bool>,
}

static WECOM_SCAN_SESSIONS: OnceLock<Mutex<HashMap<String, WecomScanSession>>> = OnceLock::new();
static PERSONAL_WECOM_LIVE: OnceLock<Mutex<HashMap<String, LiveWecomEntry>>> = OnceLock::new();
static LIVE_GENERATION: AtomicU64 = AtomicU64::new(1);
/// Serializes installation lifecycle mutations (persist + connector reconcile
/// and delete + connector stop) so a registration cannot start a connector for
/// an installation deleted concurrently, and vice versa.
static WECOM_LIFECYCLE_LOCK: OnceLock<Mutex<()>> = OnceLock::new();

fn lifecycle_lock() -> &'static Mutex<()> {
    WECOM_LIFECYCLE_LOCK.get_or_init(|| Mutex::new(()))
}

fn scan_sessions() -> &'static Mutex<HashMap<String, WecomScanSession>> {
    WECOM_SCAN_SESSIONS.get_or_init(|| Mutex::new(HashMap::new()))
}

fn live_registry() -> &'static Mutex<HashMap<String, LiveWecomEntry>> {
    PERSONAL_WECOM_LIVE.get_or_init(|| Mutex::new(HashMap::new()))
}

fn runtime_key(agent_id: &str, install_id: &str) -> String {
    format!("{agent_id}:{install_id}")
}

fn next_generation() -> u64 {
    LIVE_GENERATION.fetch_add(1, Ordering::Relaxed)
}

fn current_epoch_secs() -> i64 {
    chrono::Utc::now().timestamp()
}

fn wecom_ws_url() -> String {
    let raw = std::env::var("CUEMESH_WECOM_WS_URL")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| WECOM_DEFAULT_WS_URL.to_string());
    if !wecom_ws_url_is_safe(&raw) {
        return WECOM_DEFAULT_WS_URL.to_string();
    }
    raw
}

/// The Bot Secret must never travel over plaintext to a non-loopback host.
/// Only an explicit loopback endpoint may use `ws://`; everything else needs
/// `wss://`.
fn wecom_ws_url_is_safe(raw: &str) -> bool {
    let Ok(url) = reqwest::Url::parse(raw) else {
        return false;
    };
    if !matches!(url.scheme(), "ws" | "wss") {
        return false;
    }
    if url.scheme() == "wss" {
        return true;
    }
    match url.host_str() {
        Some("localhost") | Some("127.0.0.1") | Some("[::1]") => true,
        Some(host) => host
            .parse::<std::net::IpAddr>()
            .map(|ip| ip.is_loopback())
            .unwrap_or(false),
        None => false,
    }
}

fn wecom_qc_base_url() -> String {
    std::env::var("CUEMESH_WECOM_BASE_URL")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| WECOM_DEFAULT_BASE_URL.to_string())
}

fn load_installations(root: &FsPath) -> Vec<WecomInstallation> {
    let p = root.join("wecom_installations.json");
    fs::read_to_string(p)
        .ok()
        .and_then(|s| serde_json::from_str::<Vec<WecomInstallation>>(&s).ok())
        .unwrap_or_default()
}

fn save_installations(root: &FsPath, items: &[WecomInstallation]) -> Result<(), ServerError> {
    let p = root.join("wecom_installations.json");
    if let Some(parent) = p.parent() {
        let _ = fs::create_dir_all(parent);
    }
    let body = serde_json::to_string_pretty(items)?;
    fs::write(&p, body).map_err(|e| ServerError::InvalidRequest(format!("wecom save failed: {e}")))
}

fn is_disabled_sentinel(raw: &str) -> bool {
    matches!(
        raw.trim().to_ascii_lowercase().as_str(),
        "off" | "none" | "disabled"
    )
}

/// Resolves the effective WeCom `/ai/qc/generate` partner source ID.
///
/// Priority:
/// 1. `CUEMESH_WECOM_SOURCE_ID` / `MULTICA_WECOM_SOURCE_ID` env var (`"off"` explicitly disables)
/// 2. Persisted `<personal_base>/_wecom_provider_config.json` `source_id`
/// 3. Built-in default [`DEFAULT_WECOM_SOURCE_ID`] (`"cuemesh"`), so QR scan works out of the box.
pub(crate) fn configured_wecom_source_id(root: &FsPath) -> Option<String> {
    if let Ok(v) = std::env::var("CUEMESH_WECOM_SOURCE_ID")
        .or_else(|_| std::env::var("MULTICA_WECOM_SOURCE_ID"))
    {
        let trimmed = v.trim();
        if !trimmed.is_empty() {
            return if is_disabled_sentinel(trimmed) {
                None
            } else {
                Some(trimmed.to_string())
            };
        }
    }
    let cfg_path = root
        .parent()
        .unwrap_or(root)
        .join("_wecom_provider_config.json");
    if let Some(saved) = fs::read_to_string(cfg_path)
        .ok()
        .and_then(|s| serde_json::from_str::<Value>(&s).ok())
        .and_then(|v| {
            v.get("source_id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToOwned::to_owned)
        })
    {
        return if is_disabled_sentinel(&saved) {
            None
        } else {
            Some(saved)
        };
    }
    Some(DEFAULT_WECOM_SOURCE_ID.to_string())
}

fn update_live_entry(key: &str, update: impl FnOnce(&mut LiveWecomEntry)) {
    if let Ok(mut reg) = live_registry().lock() {
        if let Some(entry) = reg.get_mut(key) {
            update(entry);
        }
    }
}

fn update_live_status(key: &str, update: impl FnOnce(&mut WecomRuntimeStatus)) {
    update_live_entry(key, |entry| update(&mut entry.status));
}

fn snapshot_live_status(
    base_dir: &FsPath,
    agent_id: &str,
    inst: &WecomInstallation,
) -> (WecomRuntimeStatus, bool) {
    let secret_reversible = decrypt_secret(base_dir, &inst.encrypted_secret).is_some();
    if inst.mode == "group_webhook" {
        return (
            WecomRuntimeStatus {
                ws_connected: false,
                ws_state: "webhook_only".to_string(),
                ..Default::default()
            },
            secret_reversible,
        );
    }
    if !secret_reversible {
        return (
            WecomRuntimeStatus {
                ws_connected: false,
                ws_state: "needs_secret".to_string(),
                last_error: Some(
                    "Legacy one-way secret detected; re-enter Bot Secret once to activate live WebSocket."
                        .to_string(),
                ),
                ..Default::default()
            },
            false,
        );
    }
    let key = runtime_key(agent_id, &inst.id);
    let status = live_registry()
        .lock()
        .ok()
        .and_then(|reg| reg.get(&key).map(|e| e.status.clone()))
        .unwrap_or_default();
    (status, true)
}

fn enrich_installation_json(
    base_dir: &FsPath,
    agent_id: &str,
    inst: &WecomInstallation,
) -> Value {
    let (rt, reversible) = snapshot_live_status(base_dir, agent_id, inst);
    let mut val = serde_json::to_value(inst).unwrap_or_else(|_| json!({}));
    if let Some(obj) = val.as_object_mut() {
        obj.remove("encrypted_secret");
        obj.remove("sealed_secret");
        obj.insert("secret_reversible".to_string(), json!(reversible));
        obj.insert("ws_connected".to_string(), json!(rt.ws_connected));
        obj.insert("ws_state".to_string(), json!(rt.ws_state));
        obj.insert("last_connected_at".to_string(), json!(rt.last_connected_at));
        obj.insert("last_error".to_string(), json!(rt.last_error));
        obj.insert("messages_received".to_string(), json!(rt.messages_received));
        obj.insert("messages_replied".to_string(), json!(rt.messages_replied));
    }
    val
}

/// Starts live WebSocket connectors for all persisted active Personal WeCom installations at server boot.
pub(crate) fn start_personal_wecom_connectors(state: &AppState) {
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
            if inst.status == "active" && inst.mode != "group_webhook" {
                spawn_installation_connector(state, agent_id, &inst);
            }
        }
    }
}

/// Aborts all live Personal WeCom WebSocket tasks during graceful shutdown.
pub(crate) fn stop_all_personal_wecom_connectors() {
    if let Ok(mut reg) = live_registry().lock() {
        for (_, entry) in reg.drain() {
            entry.handle.abort();
        }
    }
}

fn stop_installation_connector(agent_id: &str, install_id: &str) {
    let key = runtime_key(agent_id, install_id);
    if let Ok(mut reg) = live_registry().lock() {
        if let Some(prev) = reg.remove(&key) {
            prev.handle.abort();
        }
    }
}

fn spawn_installation_connector(state: &AppState, agent_id: &str, inst: &WecomInstallation) {
    if inst.mode == "group_webhook" || inst.status != "active" {
        stop_installation_connector(agent_id, &inst.id);
        return;
    }
    let base_dir = personal_base_dir(state);
    let Some(secret) = decrypt_secret(&base_dir, &inst.encrypted_secret) else {
        stop_installation_connector(agent_id, &inst.id);
        return;
    };
    if inst.bot_id.trim().is_empty() || secret.trim().is_empty() {
        stop_installation_connector(agent_id, &inst.id);
        return;
    }

    let key = runtime_key(agent_id, &inst.id);
    // Hold the registry lock across `tokio::spawn` + `insert` so the spawned task can never
    // run `update_live_status` before its entry exists in the map.
    if let Ok(mut reg) = live_registry().lock() {
        if let Some(prev) = reg.remove(&key) {
            prev.handle.abort();
        }

        let state_clone = state.clone();
        let agent_id_owned = agent_id.to_string();
        let install_id_owned = inst.id.clone();
        let bot_id_owned = inst.bot_id.clone();
        let key_clone = key.clone();
        let (probes, probe_rx) = mpsc::unbounded_channel();

        let handle = tokio::spawn(async move {
            run_personal_wecom_connector(
                state_clone,
                key_clone,
                agent_id_owned,
                install_id_owned,
                bot_id_owned,
                secret,
                probe_rx,
            )
            .await;
        });

        reg.insert(
            key,
            LiveWecomEntry {
                handle,
                status: WecomRuntimeStatus {
                    ws_connected: false,
                    ws_state: "connecting".to_string(),
                    ..Default::default()
                },
                generation: next_generation(),
                connection: 0,
                probes,
            },
        );
    }
}

fn wecom_stream_response_frame(
    request_id: &str,
    stream_id: &str,
    content: &str,
    finish: bool,
) -> Value {
    json!({
        "cmd": "aibot_respond_msg",
        "headers": { "req_id": request_id },
        "body": {
            "msgtype": "stream",
            "stream": { "id": stream_id, "finish": finish, "content": content }
        }
    })
}

fn extract_wecom_callback_text(body: &Value) -> Option<String> {
    body.pointer("/text/content")
        .or_else(|| body.pointer("/mixed/msg_item/0/text/content"))
        .or_else(|| body.pointer("/voice/content"))
        .or_else(|| body.get("content"))
        .or_else(|| body.get("text"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
}

async fn send_ws_json<S>(writer: &mut S, frame: &Value) -> Result<(), ()>
where
    S: futures_util::Sink<Message> + Unpin,
{
    writer
        .send(Message::Text(frame.to_string().into()))
        .await
        .map_err(|_| ())
}

fn ping_acknowledged(frame: &Value) -> bool {
    if frame.get("errcode").and_then(Value::as_i64) != Some(0) {
        return false;
    }
    matches!(
        frame.get("cmd").and_then(Value::as_str),
        None | Some("ping")
    )
}

#[derive(Debug, Clone, Serialize)]
pub struct WecomProbeResult {
    pub ok: bool,
    pub errcode: Option<i64>,
    pub errmsg: Option<String>,
    pub ws_url: String,
    pub latency_ms: u64,
}

/// Performs a bounded live WebSocket `aibot_subscribe` handshake against WeCom to validate
/// `bot_id` + `secret` before committing a BYO installation.
pub(crate) async fn probe_wecom_credentials(bot_id: &str, secret: &str) -> WecomProbeResult {
    let ws_url = wecom_ws_url();
    let started = Instant::now();
    let result = timeout(WECOM_PROBE_TIMEOUT, async {
        let (mut socket, _) = connect_async(&ws_url)
            .await
            .map_err(|e| format!("WebSocket connect failed: {e}"))?;
        let req_id = Uuid::new_v4().simple().to_string();
        let subscribe = json!({
            "cmd": "aibot_subscribe",
            "headers": { "req_id": req_id },
            "body": { "bot_id": bot_id.trim(), "secret": secret.trim() }
        });
        socket
            .send(Message::Text(subscribe.to_string().into()))
            .await
            .map_err(|e| format!("WebSocket send failed: {e}"))?;

        while let Some(next_msg) = socket.next().await {
            match next_msg {
                Ok(Message::Text(text)) => {
                    let Ok(frame) = serde_json::from_str::<Value>(text.as_ref()) else {
                        continue;
                    };
                    if frame.pointer("/headers/req_id").and_then(Value::as_str)
                        == Some(req_id.as_str())
                    {
                        let errcode = frame.get("errcode").and_then(Value::as_i64);
                        let errmsg = frame
                            .get("errmsg")
                            .and_then(Value::as_str)
                            .map(ToOwned::to_owned);
                        let _ = socket.close(None).await;
                        return Ok((errcode, errmsg));
                    }
                }
                Ok(Message::Close(_)) => {
                    return Err("WeCom closed WebSocket before subscribe ack".to_string());
                }
                Err(e) => {
                    return Err(format!("WebSocket read error: {e}"));
                }
                _ => {}
            }
        }
        Err("WeCom WebSocket ended before subscribe ack".to_string())
    })
    .await;

    let latency_ms = started.elapsed().as_millis() as u64;
    match result {
        Ok(Ok((errcode, errmsg))) => {
            let ok = errcode == Some(0);
            WecomProbeResult {
                ok,
                errcode,
                errmsg: if ok {
                    None
                } else {
                    Some(
                        errmsg.unwrap_or_else(|| {
                            format!("WeCom rejected credentials (errcode={errcode:?})")
                        }),
                    )
                },
                ws_url,
                latency_ms,
            }
        }
        Ok(Err(msg)) => WecomProbeResult {
            ok: false,
            errcode: None,
            errmsg: Some(msg),
            ws_url,
            latency_ms,
        },
        Err(_) => WecomProbeResult {
            ok: false,
            errcode: None,
            errmsg: Some(format!(
                "WeCom WebSocket handshake timed out after {}s",
                WECOM_PROBE_TIMEOUT.as_secs()
            )),
            ws_url,
            latency_ms,
        },
    }
}

async fn run_personal_wecom_connector(
    state: AppState,
    key: String,
    agent_id: String,
    install_id: String,
    bot_id: String,
    secret: String,
    mut probe_rx: mpsc::UnboundedReceiver<ProbeRequest>,
) {
    let ws_url = wecom_ws_url();
    let mut retry_delay = Duration::from_secs(2);

    loop {
        update_live_entry(&key, |entry| {
            entry.connection = 0;
            entry.status.ws_connected = false;
            if entry.status.ws_state != "reconnecting" {
                entry.status.ws_state = "connecting".to_string();
            }
        });

        let connection = connect_async(&ws_url).await;
        let Ok((socket, _)) = connection else {
            let err_str = connection
                .err()
                .map(|e| format!("WS connect failed: {e}"))
                .unwrap_or_else(|| "WS connect failed".to_string());
            update_live_status(&key, |s| {
                s.ws_connected = false;
                s.ws_state = "reconnecting".to_string();
                s.last_error = Some(err_str);
            });
            tokio::time::sleep(retry_delay).await;
            retry_delay = (retry_delay * 2).min(Duration::from_secs(60));
            continue;
        };

        let (mut writer, mut reader) = socket.split();
        let sub_req_id = Uuid::new_v4().simple().to_string();
        let subscribe = json!({
            "cmd": "aibot_subscribe",
            "headers": { "req_id": sub_req_id },
            "body": { "bot_id": bot_id, "secret": secret }
        });

        let ack = timeout(Duration::from_secs(10), async {
            send_ws_json(&mut writer, &subscribe).await.ok()?;
            while let Some(Ok(message)) = reader.next().await {
                match message {
                    Message::Text(text) => {
                        let Ok(frame) = serde_json::from_str::<Value>(text.as_ref()) else {
                            continue;
                        };
                        if frame.pointer("/headers/req_id").and_then(Value::as_str)
                            == Some(sub_req_id.as_str())
                        {
                            let errcode = frame.get("errcode").and_then(Value::as_i64).unwrap_or(-1);
                            let errmsg = frame
                                .get("errmsg")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_string();
                            return Some((errcode, errmsg));
                        }
                    }
                    Message::Ping(payload) => writer.send(Message::Pong(payload)).await.ok()?,
                    Message::Close(_) => break,
                    _ => {}
                }
            }
            None
        })
        .await;

        let connection = match ack {
            Ok(Some((0, _))) => {
                retry_delay = Duration::from_secs(2);
                let connection = next_generation();
                update_live_entry(&key, |entry| {
                    entry.connection = connection;
                    entry.status.ws_connected = true;
                    entry.status.ws_state = "connected".to_string();
                    entry.status.last_connected_at = Some(now());
                    entry.status.last_error = None;
                });
                connection
            }
            Ok(Some((code, msg))) => {
                update_live_status(&key, |s| {
                    s.ws_connected = false;
                    s.ws_state = "auth_failed".to_string();
                    s.last_error = Some(if msg.is_empty() {
                        format!("aibot_subscribe rejected (errcode={code})")
                    } else {
                        format!("aibot_subscribe rejected (errcode={code}): {msg}")
                    });
                });
                // Back off longer on explicit credential errors so we do not hammer WeCom.
                tokio::time::sleep(Duration::from_secs(30)).await;
                continue;
            }
            _ => {
                update_live_status(&key, |s| {
                    s.ws_connected = false;
                    s.ws_state = "reconnecting".to_string();
                    s.last_error = Some("aibot_subscribe timed out or dropped".to_string());
                });
                tokio::time::sleep(retry_delay).await;
                retry_delay = (retry_delay * 2).min(Duration::from_secs(60));
                continue;
            }
        };

        let (outbound_tx, mut outbound_rx) = mpsc::unbounded_channel::<Value>();
        let mut pending: HashMap<String, oneshot::Sender<bool>> = HashMap::new();
        let mut heartbeat = tokio::time::interval(Duration::from_secs(30));
        heartbeat.tick().await;

        loop {
            tokio::select! {
                _ = heartbeat.tick() => {
                    if send_ws_json(&mut writer, &json!({
                        "cmd": "ping",
                        "headers": { "req_id": Uuid::new_v4().simple().to_string() }
                    })).await.is_err() {
                        break;
                    }
                }
                Some(frame) = outbound_rx.recv() => {
                    if send_ws_json(&mut writer, &frame).await.is_err() {
                        break;
                    }
                }
                probe = probe_rx.recv() => {
                    let Some(probe) = probe else { return; };
                    pending.retain(|_, reply| !reply.is_closed());
                    if probe.connection != connection || pending.len() >= MAX_PENDING_VERIFICATIONS {
                        let _ = probe.reply.send(false);
                        continue;
                    }
                    let req_id = Uuid::new_v4().simple().to_string();
                    if send_ws_json(&mut writer, &json!({
                        "cmd": "ping",
                        "headers": { "req_id": req_id }
                    })).await.is_err() {
                        let _ = probe.reply.send(false);
                        break;
                    }
                    pending.insert(req_id, probe.reply);
                }
                incoming = reader.next() => {
                    let Some(Ok(message)) = incoming else { break; };
                    match message {
                        Message::Text(text) => {
                            if let Ok(frame) = serde_json::from_str::<Value>(text.as_ref()) {
                                let reply = frame
                                    .pointer("/headers/req_id")
                                    .and_then(Value::as_str)
                                    .and_then(|req_id| pending.remove(req_id));
                                if let Some(reply) = reply {
                                    let _ = reply.send(ping_acknowledged(&frame));
                                } else {
                                    handle_personal_wecom_frame(
                                        &state,
                                        &key,
                                        &agent_id,
                                        &install_id,
                                        &outbound_tx,
                                        frame,
                                    ).await;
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
        }

        pending.clear();
        update_live_entry(&key, |entry| {
            entry.connection = 0;
            entry.status.ws_connected = false;
            entry.status.ws_state = "reconnecting".to_string();
            entry.status.last_error =
                Some("WebSocket connection closed; reconnecting...".to_string());
        });
        tokio::time::sleep(retry_delay).await;
        retry_delay = (retry_delay * 2).min(Duration::from_secs(60));
    }
}

async fn handle_personal_wecom_frame(
    state: &AppState,
    key: &str,
    agent_id: &str,
    install_id: &str,
    sender: &mpsc::UnboundedSender<Value>,
    frame: Value,
) {
    if frame.get("errcode").and_then(Value::as_i64).is_some() {
        return;
    }
    if frame.get("cmd").and_then(Value::as_str) != Some("aibot_msg_callback") {
        return;
    }
    let Some(body) = frame.get("body") else {
        return;
    };
    let Some(event_id) = body.get("msgid").and_then(Value::as_str) else {
        return;
    };
    let Some(request_id) = frame
        .pointer("/headers/req_id")
        .and_then(Value::as_str)
    else {
        return;
    };

    let channel_dedup_key = format!("personal_wecom:{agent_id}:{install_id}");
    let Ok(is_new) = state
        .store
        .remember_channel_event(&channel_dedup_key, event_id)
        .await
    else {
        return;
    };
    if !is_new {
        return;
    }

    let Some(text) = extract_wecom_callback_text(body) else {
        return;
    };

    update_live_status(key, |s| s.messages_received += 1);

    let Ok(session) = ensure_personal_session(state, agent_id).await else {
        let _ = sender.send(wecom_stream_response_frame(
            request_id,
            &Uuid::new_v4().simple().to_string(),
            "CueMesh 个人智能体尚未就绪，请在桌面端检查配置。",
            true,
        ));
        return;
    };

    let stream_id = Uuid::new_v4().simple().to_string();
    let _ = sender.send(wecom_stream_response_frame(
        request_id,
        &stream_id,
        "正在处理，请稍候…",
        false,
    ));

    let state_clone = state.clone();
    let sender_clone = sender.clone();
    let req_id_owned = request_id.to_string();
    let key_owned = key.to_string();
    let dedup_key = format!("personal-wecom:{install_id}:{event_id}");

    tokio::spawn(async move {
        let output = match enqueue_prompt(&state_clone, &session, &text, "wecom", Some(&dedup_key))
            .await
        {
            Ok(task) => await_output(&state_clone, &task).await.ok().flatten(),
            Err(_) => None,
        }
        .unwrap_or_else(|| "CueMesh agent 未返回结果".to_string());

        if sender_clone
            .send(wecom_stream_response_frame(
                &req_id_owned,
                &stream_id,
                &output,
                true,
            ))
            .is_ok()
        {
            update_live_status(&key_owned, |s| s.messages_replied += 1);
        }
    });
}

fn discover_existing_candidates(
    state: &AppState,
    current_agent_id: &str,
) -> Vec<DiscoveredWecomCandidate> {
    let mut out: Vec<DiscoveredWecomCandidate> = Vec::new();
    let base = personal_base_dir(state);

    // 1. Scan other agents' saved WeCom installations in CueMesh personal workspace
    if let Ok(entries) = fs::read_dir(&base) {
        for entry in entries.flatten() {
            let p = entry.path();
            if !p.is_dir() {
                continue;
            }
            let owner = p
                .file_name()
                .and_then(|s| s.to_str())
                .unwrap_or_default()
                .to_string();
            for inst in load_installations(&p) {
                if inst.status == "active" {
                    out.push(DiscoveredWecomCandidate {
                        candidate_id: format!("cuemesh:{}", inst.id),
                        bot_id: inst.bot_id.clone(),
                        bot_name: inst.bot_name.clone(),
                        mode: inst.mode.clone(),
                        origin: format!("CueMesh 已配置通道 ({owner})"),
                        webhook_url: inst.webhook_url.clone(),
                        already_bound_to: Some(inst.agent_id),
                    });
                }
            }
        }
    }

    // 2. Scan user's `~/.workbuddy/channels.json` if present (read-only discovery)
    if let Ok(home) = std::env::var("USERPROFILE").or_else(|_| std::env::var("HOME")) {
        let wb_cfg = std::path::PathBuf::from(&home)
            .join(".workbuddy")
            .join("channels.json");
        if let Ok(raw) = fs::read_to_string(&wb_cfg) {
            if let Ok(val) = serde_json::from_str::<Value>(&raw) {
                if let Some(arr) = val.as_array() {
                    for (idx, item) in arr.iter().enumerate() {
                        let pf = item
                            .get("platform")
                            .or_else(|| item.get("type"))
                            .and_then(Value::as_str)
                            .unwrap_or("");
                        if pf.eq_ignore_ascii_case("wecom") || pf.eq_ignore_ascii_case("wxwork") {
                            let bid = item
                                .get("bot_id")
                                .or_else(|| item.get("app_id"))
                                .and_then(Value::as_str)
                                .unwrap_or("wecom_workbuddy")
                                .to_string();
                            let bname = item
                                .get("bot_name")
                                .or_else(|| item.get("name"))
                                .and_then(Value::as_str)
                                .unwrap_or("WorkBuddy 企微助手")
                                .to_string();
                            out.push(DiscoveredWecomCandidate {
                                candidate_id: format!("workbuddy:{idx}:{bid}"),
                                bot_id: bid,
                                bot_name: bname,
                                mode: "aibot_longconn".to_string(),
                                origin: "~/.workbuddy/channels.json".to_string(),
                                webhook_url: item
                                    .get("webhook_url")
                                    .and_then(Value::as_str)
                                    .map(ToOwned::to_owned),
                                already_bound_to: None,
                            });
                        }
                    }
                }
            }
        }
    }

    let mut seen = std::collections::HashSet::new();
    out.retain(|c| {
        let key = format!(
            "{}:{}",
            c.bot_id,
            c.already_bound_to.as_deref().unwrap_or("")
        );
        if c.already_bound_to.as_deref() == Some(current_agent_id) {
            return false;
        }
        seen.insert(key)
    });
    out
}

pub(crate) async fn list_wecom_installations(
    State(state): State<AppState>,
    Path(agent_id): Path<String>,
) -> Result<Json<Value>, ServerError> {
    let root = workspace_root(&state, &agent_id);
    ensure_workspace_dirs(&root)?;
    let base_dir = personal_base_dir(&state);
    let installations = load_installations(&root);
    let enriched: Vec<Value> = installations
        .iter()
        .map(|inst| enrich_installation_json(&base_dir, &agent_id, inst))
        .collect();
    let source_id = configured_wecom_source_id(&root);
    let discovered = discover_existing_candidates(&state, &agent_id);
    Ok(Json(json!({
        "installations": enriched,
        "discovered_existing": discovered,
        "configured": true,
        "install_supported": true,
        "scan_install_supported": source_id.is_some(),
        "official_qc_source_configured": source_id.is_some(),
        "active_source_id": source_id,
    })))
}

fn is_live_connected(agent_id: &str, inst: &WecomInstallation) -> bool {
    if inst.agent_id != agent_id || inst.mode == "group_webhook" || inst.status != "active" {
        return false;
    }
    let key = runtime_key(agent_id, &inst.id);
    live_registry()
        .lock()
        .ok()
        .and_then(|reg| {
            reg.get(&key).map(|entry| {
                entry.status.ws_connected && entry.connection != 0 && !entry.handle.is_finished()
            })
        })
        .unwrap_or(false)
}

fn live_probe_target(key: &str) -> Option<(u64, u64, mpsc::UnboundedSender<ProbeRequest>)> {
    let reg = live_registry().lock().ok()?;
    let entry = reg.get(key)?;
    (entry.status.ws_connected && entry.connection != 0 && !entry.handle.is_finished())
        .then(|| (entry.generation, entry.connection, entry.probes.clone()))
}

fn same_live_connection(key: &str, generation: u64, connection: u64) -> bool {
    live_registry()
        .lock()
        .ok()
        .and_then(|reg| {
            reg.get(key).map(|entry| {
                entry.generation == generation
                    && entry.connection == connection
                    && entry.status.ws_connected
                    && !entry.handle.is_finished()
            })
        })
        .unwrap_or(false)
}

pub(crate) async fn list_wecom_channels(
    State(state): State<AppState>,
    Path(agent_id): Path<String>,
) -> Result<Json<Value>, ServerError> {
    let installations = load_installations(&workspace_root(&state, &agent_id));
    let channels: Vec<Value> = installations
        .into_iter()
        .filter(|inst| inst.agent_id == agent_id && inst.mode != "group_webhook")
        .map(|inst| {
            let connected = is_live_connected(&agent_id, &inst);
            json!({
                "id": inst.id,
                "agent_id": inst.agent_id,
                "bot_name": inst.bot_name,
                "connected": connected,
            })
        })
        .collect();
    Ok(Json(json!({ "channels": channels })))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct VerifyWecomChannelRequest {
    pub request_id: String,
}

pub(crate) async fn verify_wecom_channel(
    State(state): State<AppState>,
    Path((agent_id, install_id)): Path<(String, String)>,
    Json(req): Json<VerifyWecomChannelRequest>,
) -> Result<Json<Value>, ServerError> {
    let request_id = req.request_id.trim().to_string();
    if request_id.is_empty() || request_id.len() > 64 || Uuid::parse_str(&request_id).is_err() {
        return Err(ServerError::InvalidRequest(
            "request_id must be a UUID".into(),
        ));
    }
    let installations = load_installations(&workspace_root(&state, &agent_id));
    let Some(inst) = installations
        .into_iter()
        .find(|inst| inst.id == install_id && inst.agent_id == agent_id)
    else {
        return Err(ServerError::NotFound(install_id));
    };

    let key = runtime_key(&agent_id, &install_id);
    let mut verified = false;
    if inst.mode != "group_webhook" && inst.status == "active" {
        if let Some((generation, connection, probes)) = live_probe_target(&key) {
            let (reply, rx) = oneshot::channel();
            if probes.send(ProbeRequest { connection, reply }).is_ok()
                && matches!(timeout(WECOM_VERIFY_TIMEOUT, rx).await, Ok(Ok(true)))
            {
                verified = same_live_connection(&key, generation, connection);
            }
        }
    }
    let connected = is_live_connected(&agent_id, &inst);
    Ok(Json(json!({
        "request_id": request_id,
        "agent_id": agent_id,
        "installation_id": install_id,
        "connected": connected,
        "ok": verified && connected,
    })))
}

#[derive(Deserialize, Default)]
pub(crate) struct BeginWecomScanRequest {
    pub source_id: Option<String>,
    pub bot_name: Option<String>,
}

pub(crate) async fn begin_wecom_scan_install(
    State(state): State<AppState>,
    Path(agent_id): Path<String>,
    body: Option<Json<BeginWecomScanRequest>>,
) -> Result<(StatusCode, Json<Value>), ServerError> {
    let root = workspace_root(&state, &agent_id);
    ensure_workspace_dirs(&root)?;
    let req = body.map(|b| b.0).unwrap_or_default();

    if let Some(ref sid) = req
        .source_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let cfg_path = root
            .parent()
            .unwrap_or(&root)
            .join("_wecom_provider_config.json");
        let _ = fs::write(
            &cfg_path,
            serde_json::to_string_pretty(&json!({ "source_id": sid }))?,
        );
    }

    let session_id = format!("wcs_{}", Uuid::new_v4().simple());
    let now_ep = current_epoch_secs();
    let exp_ep = now_ep + WECOM_QR_TTL_SECONDS;
    let effective_source = configured_wecom_source_id(&root);
    let official_qc_configured = effective_source.is_some();

    let mut scode_opt: Option<String> = None;
    let mut provider_mode = "local_companion_qr".to_string();
    let mut qr_url = String::new();
    let mut generate_error: Option<String> = None;
    let mut error_detail: Option<String> = None;

    if let Some(ref src_id) = effective_source {
        let base_url = wecom_qc_base_url();
        let gen_url = format!(
            "{}/ai/qc/generate?source={}",
            base_url.trim_end_matches('/'),
            url_encode_component(src_id)
        );
        match reqwest::Client::builder()
            .timeout(Duration::from_secs(8))
            .build()
        {
            Ok(client) => match client
                .get(&gen_url)
                .header("Accept", "application/json")
                .send()
                .await
            {
                Ok(resp) => {
                    let status = resp.status();
                    if !status.is_success() {
                        generate_error = Some("generate_failed".to_string());
                        error_detail = Some(format!("WeCom /ai/qc/generate returned HTTP {status}"));
                    } else if let Ok(val) = resp.json::<Value>().await {
                        let data = val.get("data").unwrap_or(&val);
                        if let (Some(sc), Some(au)) = (
                            data.get("scode").and_then(Value::as_str),
                            data.get("auth_url").and_then(Value::as_str),
                        ) {
                            if !sc.is_empty() && !au.is_empty() {
                                scode_opt = Some(sc.to_string());
                                qr_url = au.to_string();
                                provider_mode = "official_wecom_qc".to_string();
                            } else {
                                generate_error = Some("generate_failed".to_string());
                                error_detail = Some(
                                    "WeCom /ai/qc/generate returned empty scode/auth_url"
                                        .to_string(),
                                );
                            }
                        } else {
                            generate_error = Some("generate_failed".to_string());
                            let upstream_msg = val
                                .get("errmsg")
                                .or_else(|| val.get("message"))
                                .and_then(Value::as_str)
                                .unwrap_or("missing scode/auth_url in response");
                            error_detail = Some(format!("WeCom generate failed: {upstream_msg}"));
                        }
                    } else {
                        generate_error = Some("generate_failed".to_string());
                        error_detail =
                            Some("WeCom /ai/qc/generate returned invalid JSON".to_string());
                    }
                }
                Err(e) => {
                    generate_error = Some("generate_failed".to_string());
                    error_detail = Some(format!("Unable to reach work.weixin.qq.com: {e}"));
                }
            },
            Err(e) => {
                generate_error = Some("generate_failed".to_string());
                error_detail = Some(format!("HTTP client initialization failed: {e}"));
            }
        }
    }

    let initial_status = if generate_error.is_some() {
        "error".to_string()
    } else {
        "pending".to_string()
    };

    let sess = WecomScanSession {
        session_id: session_id.clone(),
        agent_id: agent_id.clone(),
        provider_mode: provider_mode.clone(),
        scode: scode_opt,
        source_id: effective_source.clone(),
        qr_code_url: qr_url.clone(),
        status: initial_status.clone(),
        created_epoch: now_ep,
        expires_epoch: exp_ep,
        installation_id: None,
        error_reason: generate_error.clone(),
        error_detail: error_detail.clone(),
    };

    {
        let mut map = scan_sessions().lock().unwrap();
        map.retain(|_, v| now_ep - v.created_epoch < 600);
        map.insert(session_id.clone(), sess);
    }

    append_trace_event(
        &root,
        "wecom",
        "wecom.scan.begin",
        &format!("Started WeCom QR scan binding session {session_id} ({provider_mode})"),
        json!({
            "session_id": session_id,
            "provider_mode": provider_mode,
            "official_qc_source_configured": official_qc_configured,
            "active_source_id": effective_source,
            "bot_name_hint": req.bot_name,
        }),
    );

    Ok((
        StatusCode::ACCEPTED,
        Json(json!({
            "session_id": session_id,
            "status": initial_status,
            "provider_mode": provider_mode,
            "official_qc_source_configured": official_qc_configured,
            "active_source_id": effective_source,
            "qr_code_url": if initial_status == "pending" && !qr_url.is_empty() { Some(qr_url) } else { None },
            "expires_in_seconds": WECOM_QR_TTL_SECONDS,
            "poll_interval_seconds": 2,
            "error_reason": generate_error,
            "error_detail": error_detail,
        })),
    ))
}

pub(crate) async fn get_wecom_scan_status(
    State(state): State<AppState>,
    Path((agent_id, session_id)): Path<(String, String)>,
) -> Result<Json<Value>, ServerError> {
    let now_ep = current_epoch_secs();
    let snapshot = {
        let mut map = scan_sessions().lock().unwrap();
        let Some(sess) = map.get_mut(&session_id) else {
            return Err(ServerError::NotFound(session_id));
        };
        if sess.agent_id != agent_id || sess.session_id != session_id {
            return Err(ServerError::NotFound(session_id));
        }
        if sess.status == "pending" && now_ep >= sess.expires_epoch {
            sess.status = "error".to_string();
            sess.error_reason = Some("expired".to_string());
        }
        sess.clone()
    };

    // Poll official WeCom `/ai/qc/query_result` without ever logging `scode`!
    if snapshot.status == "pending" {
        if let (Some(ref scode), Some(ref src_id)) = (&snapshot.scode, &snapshot.source_id) {
            let base_url = wecom_qc_base_url();
            let q_url = format!(
                "{}/ai/qc/query_result?scode={}&source={}",
                base_url.trim_end_matches('/'),
                url_encode_component(scode),
                url_encode_component(src_id)
            );
            if let Ok(client) = reqwest::Client::builder()
                .timeout(Duration::from_secs(6))
                .build()
            {
                if let Ok(resp) = client
                    .get(&q_url)
                    .header("Accept", "application/json")
                    .send()
                    .await
                {
                    if let Ok(val) = resp.json::<Value>().await {
                        let data = val.get("data").unwrap_or(&val);
                        if data.get("status").and_then(Value::as_str) == Some("success") {
                            if let Some(bot_info) = data.get("bot_info") {
                                let bot_id = bot_info
                                    .get("botid")
                                    .and_then(Value::as_str)
                                    .unwrap_or_default();
                                let secret = bot_info
                                    .get("secret")
                                    .and_then(Value::as_str)
                                    .unwrap_or_default();
                                if !bot_id.is_empty() && !secret.is_empty() {
                                    // Hold the lifecycle lock across persist +
                                    // connector start so a concurrent delete
                                    // cannot leave a connector for a removed bot.
                                    let Ok(_lifecycle) = lifecycle_lock().lock() else {
                                        return Err(ServerError::InvalidRequest(
                                            "wecom lifecycle lock poisoned".into(),
                                        ));
                                    };
                                    let inst = finalize_wecom_installation(
                                        &state,
                                        &agent_id,
                                        bot_id,
                                        "企微扫码智能机器人",
                                        secret,
                                        None,
                                        "aibot_longconn",
                                        "wecom_qr_scan",
                                    )?;
                                    // Immediately hot-start the live WebSocket connector!
                                    spawn_installation_connector(&state, &agent_id, &inst);

                                    let mut map = scan_sessions().lock().unwrap();
                                    if let Some(s) = map.get_mut(&session_id) {
                                        s.status = "success".to_string();
                                        s.scode = None;
                                        s.installation_id = Some(inst.id.clone());
                                    }
                                    let base_dir = personal_base_dir(&state);
                                    return Ok(Json(json!({
                                        "status": "success",
                                        "poll_interval_seconds": 2,
                                        "installation_id": inst.id,
                                        "installation": enrich_installation_json(&base_dir, &agent_id, &inst),
                                    })));
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    let remaining = (snapshot.expires_epoch - now_ep).max(0);
    let is_official = snapshot.provider_mode == "official_wecom_qc";
    Ok(Json(json!({
        "status": snapshot.status,
        "provider_mode": snapshot.provider_mode,
        "official_qc_source_configured": is_official,
        "qr_code_url": if snapshot.status == "pending" && is_official && !snapshot.qr_code_url.is_empty() {
            Some(snapshot.qr_code_url)
        } else {
            None
        },
        "expires_in_seconds": if snapshot.status == "pending" { Some(remaining) } else { None },
        "poll_interval_seconds": 2,
        "installation_id": snapshot.installation_id,
        "error_reason": snapshot.error_reason,
        "error_detail": snapshot.error_detail,
    })))
}

#[derive(Deserialize, Default)]
pub(crate) struct ConfirmWecomScanRequest {
    pub bot_id: Option<String>,
    pub bot_name: Option<String>,
    pub secret: Option<String>,
}

/// Completes a local/companion QR scan confirmation callback (retained for automated tests/dev).
pub(crate) async fn confirm_wecom_scan_session(
    State(state): State<AppState>,
    Path((agent_id, session_id)): Path<(String, String)>,
    body: Option<Json<ConfirmWecomScanRequest>>,
) -> Result<Json<Value>, ServerError> {
    let req = body.map(|b| b.0).unwrap_or_default();
    {
        let map = scan_sessions().lock().unwrap();
        let Some(sess) = map.get(&session_id) else {
            return Err(ServerError::NotFound(session_id));
        };
        if sess.agent_id != agent_id {
            return Err(ServerError::NotFound(session_id));
        }
        if sess.status != "pending" {
            return Err(ServerError::InvalidRequest(format!(
                "scan session is in terminal state '{}'",
                sess.status
            )));
        }
    }

    let bot_id = req
        .bot_id
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| format!("aibot_{}", &Uuid::new_v4().simple().to_string()[..10]));
    let bot_name = req
        .bot_name
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "企微智能机器人 (扫码绑定)".to_string());
    let secret = req
        .secret
        .unwrap_or_else(|| format!("sec_{}", Uuid::new_v4().simple()));

    let Ok(_lifecycle) = lifecycle_lock().lock() else {
        return Err(ServerError::InvalidRequest(
            "wecom lifecycle lock poisoned".into(),
        ));
    };
    let inst = finalize_wecom_installation(
        &state,
        &agent_id,
        &bot_id,
        &bot_name,
        &secret,
        None,
        "aibot_longconn",
        "wecom_qr_scan",
    )?;

    {
        let mut map = scan_sessions().lock().unwrap();
        if let Some(s) = map.get_mut(&session_id) {
            s.status = "success".to_string();
            s.scode = None;
            s.installation_id = Some(inst.id.clone());
        }
    }

    let base_dir = personal_base_dir(&state);
    Ok(Json(json!({
        "ok": true,
        "status": "success",
        "installation_id": inst.id,
        "installation": enrich_installation_json(&base_dir, &agent_id, &inst),
    })))
}

#[derive(Deserialize)]
pub(crate) struct ProbeWecomRequest {
    pub bot_id: String,
    pub secret: String,
}

pub(crate) async fn probe_wecom_byo(
    Path(_agent_id): Path<String>,
    Json(req): Json<ProbeWecomRequest>,
) -> Result<Json<Value>, ServerError> {
    if req.bot_id.trim().is_empty() || req.secret.trim().is_empty() {
        return Err(ServerError::InvalidRequest(
            "WeCom probe requires both bot_id and secret".into(),
        ));
    }
    let res = probe_wecom_credentials(&req.bot_id, &req.secret).await;
    Ok(Json(serde_json::to_value(res)?))
}

#[derive(Deserialize)]
pub(crate) struct RegisterWecomByoRequest {
    #[serde(default)]
    pub bot_id: String,
    #[serde(default)]
    pub secret: String,
    pub bot_name: Option<String>,
    pub webhook_url: Option<String>,
    pub mode: Option<String>,
    pub existing_candidate_id: Option<String>,
    /// When `true`, probes WeCom WebSocket `aibot_subscribe` before persisting credentials.
    #[serde(default)]
    pub verify: bool,
}

pub(crate) async fn register_wecom_byo(
    State(state): State<AppState>,
    Path(agent_id): Path<String>,
    Json(req): Json<RegisterWecomByoRequest>,
) -> Result<Json<Value>, ServerError> {
    let mode = req
        .mode
        .as_deref()
        .unwrap_or_else(|| {
            if req.existing_candidate_id.is_some() {
                "reused_existing"
            } else if req
                .webhook_url
                .as_deref()
                .is_some_and(|u| !u.trim().is_empty())
                && req.bot_id.trim().is_empty()
            {
                "group_webhook"
            } else {
                "aibot_longconn"
            }
        })
        .to_string();

    if mode == "aibot_longconn" && (req.bot_id.trim().is_empty() || req.secret.trim().is_empty()) {
        return Err(ServerError::InvalidRequest(
            "WeCom Smart Bot binding requires both bot_id and secret".into(),
        ));
    }
    if mode == "group_webhook"
        && req
            .webhook_url
            .as_deref()
            .is_none_or(|u| !u.trim().starts_with("http"))
    {
        return Err(ServerError::InvalidRequest(
            "WeCom Group Webhook binding requires a valid https://qyapi.weixin.qq.com/... webhook_url"
                .into(),
        ));
    }

    let mut probe_result: Option<WecomProbeResult> = None;
    if req.verify && mode == "aibot_longconn" {
        let probe = probe_wecom_credentials(&req.bot_id, &req.secret).await;
        if !probe.ok {
            return Err(ServerError::InvalidRequest(
                probe
                    .errmsg
                    .unwrap_or_else(|| "WeCom credentials verification failed".to_string()),
            ));
        }
        probe_result = Some(probe);
    }

    let resolved_bot_id = if !req.bot_id.trim().is_empty() {
        req.bot_id.trim().to_string()
    } else if let Some(ref wh) = req.webhook_url {
        wh.split("key=")
            .nth(1)
            .map(|k| format!("webhook_{}", &k[..k.len().min(10)]))
            .unwrap_or_else(|| format!("webhook_{}", &Uuid::new_v4().simple().to_string()[..8]))
    } else {
        format!("wecom_{}", &Uuid::new_v4().simple().to_string()[..8])
    };

    let resolved_name = req
        .bot_name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("企业微信智能助手")
        .to_string();

    let origin = req
        .existing_candidate_id
        .unwrap_or_else(|| "byo_credentials".to_string());

    // Hold the lifecycle lock across the persist + connector reconcile so a
    // concurrent delete cannot slip between them and leave a connector running
    // for an installation that no longer exists.
    let Ok(_guard) = lifecycle_lock().lock() else {
        return Err(ServerError::InvalidRequest(
            "wecom lifecycle lock poisoned".into(),
        ));
    };
    let inst = finalize_wecom_installation(
        &state,
        &agent_id,
        &resolved_bot_id,
        &resolved_name,
        &req.secret,
        req.webhook_url,
        &mode,
        &origin,
    )?;

    // Reconcile the live connector on every upsert. For webhook mode the
    // connector branch stops any previous WebSocket task, so re-registering a
    // long-connection bot as webhook cannot leave a stale wss:// connection
    // routing messages while the API reports webhook-only.
    spawn_installation_connector(&state, &agent_id, &inst);

    let base_dir = personal_base_dir(&state);
    Ok(Json(json!({
        "ok": true,
        "installation": enrich_installation_json(&base_dir, &agent_id, &inst),
        "probe": probe_result,
    })))
}

pub(crate) async fn reconnect_wecom_installation(
    State(state): State<AppState>,
    Path((agent_id, install_id)): Path<(String, String)>,
) -> Result<Json<Value>, ServerError> {
    let Ok(_guard) = lifecycle_lock().lock() else {
        return Err(ServerError::InvalidRequest(
            "wecom lifecycle lock poisoned".into(),
        ));
    };
    let root = workspace_root(&state, &agent_id);
    let items = load_installations(&root);
    let Some(inst) = items.into_iter().find(|i| i.id == install_id) else {
        return Err(ServerError::NotFound(install_id));
    };
    let base_dir = personal_base_dir(&state);
    if inst.mode == "group_webhook" {
        return Err(ServerError::InvalidRequest(
            "Group webhook bindings do not use persistent WebSockets".into(),
        ));
    }
    if decrypt_secret(&base_dir, &inst.encrypted_secret).is_none() {
        return Err(ServerError::InvalidRequest(
            "Stored secret cannot be decrypted (legacy binding); re-save Bot Secret first".into(),
        ));
    }
    spawn_installation_connector(&state, &agent_id, &inst);
    Ok(Json(json!({
        "ok": true,
        "installation": enrich_installation_json(&base_dir, &agent_id, &inst),
    })))
}

pub(crate) async fn delete_wecom_installation(
    State(state): State<AppState>,
    Path((agent_id, install_id)): Path<(String, String)>,
) -> Result<Json<Value>, ServerError> {
    // Hold the lifecycle lock across connector removal and persistence so a
    // concurrent registration cannot start a connector for this installation
    // after it has been deleted.
    let Ok(_guard) = lifecycle_lock().lock() else {
        return Err(ServerError::InvalidRequest(
            "wecom lifecycle lock poisoned".into(),
        ));
    };
    stop_installation_connector(&agent_id, &install_id);
    let root = workspace_root(&state, &agent_id);
    let mut items = load_installations(&root);
    items.retain(|i| i.id != install_id);
    save_installations(&root, &items)?;
    append_trace_event(
        &root,
        "wecom",
        "wecom.installation.removed",
        &format!("Removed WeCom installation {install_id}"),
        json!({ "installation_id": install_id }),
    );
    let base_dir = personal_base_dir(&state);
    let enriched: Vec<Value> = items
        .iter()
        .map(|inst| enrich_installation_json(&base_dir, &agent_id, inst))
        .collect();
    Ok(Json(json!({ "ok": true, "installations": enriched })))
}

#[allow(clippy::too_many_arguments)]
fn finalize_wecom_installation(
    state: &AppState,
    agent_id: &str,
    bot_id: &str,
    bot_name: &str,
    secret: &str,
    webhook_url: Option<String>,
    mode: &str,
    source_origin: &str,
) -> Result<WecomInstallation, ServerError> {
    let root = workspace_root(state, agent_id);
    ensure_workspace_dirs(&root)?;
    let base_dir = personal_base_dir(state);
    let mut items = load_installations(&root);
    let ts = now();
    let encrypted = encrypt_secret(&base_dir, secret)
        .map_err(|e| ServerError::InvalidRequest(format!("wecom vault error: {e}")))?;
    let masked = mask_secret(secret);

    let inst = if let Some(existing) = items.iter_mut().find(|i| i.bot_id == bot_id) {
        if !bot_name.trim().is_empty() {
            existing.bot_name = bot_name.trim().to_string();
        }
        existing.mode = mode.to_string();
        if webhook_url.is_some() {
            existing.webhook_url = webhook_url;
        }
        if !encrypted.is_empty() {
            existing.encrypted_secret = encrypted;
            existing.sealed_secret.clear();
            existing.secret_masked = masked;
            existing.secret_configured = true;
        }
        existing.status = "active".to_string();
        existing.source_origin = source_origin.to_string();
        existing.updated_at = ts;
        existing.clone()
    } else {
        let created = WecomInstallation {
            id: format!("wcinst_{}", &Uuid::new_v4().simple().to_string()[..12]),
            agent_id: agent_id.to_string(),
            bot_id: bot_id.to_string(),
            bot_name: bot_name.to_string(),
            mode: mode.to_string(),
            webhook_url,
            secret_configured: !encrypted.is_empty(),
            sealed_secret: String::new(),
            encrypted_secret: encrypted,
            secret_masked: masked,
            status: "active".to_string(),
            source_origin: source_origin.to_string(),
            created_at: ts.clone(),
            updated_at: ts,
        };
        items.insert(0, created.clone());
        created
    };

    save_installations(&root, &items)?;
    append_trace_event(
        &root,
        "wecom",
        "wecom.installation.bound",
        &format!(
            "Bound WeCom bot '{}' ({bot_id}, mode={mode})",
            inst.bot_name
        ),
        json!({
            "installation_id": inst.id,
            "bot_id": inst.bot_id,
            "mode": inst.mode,
            "origin": inst.source_origin,
        }),
    );
    Ok(inst)
}

#[cfg(test)]
mod verification_tests {
    use super::ping_acknowledged;
    use serde_json::json;

    #[test]
    fn ping_acknowledgement_requires_a_successful_ping_reply() {
        assert!(ping_acknowledged(
            &json!({"headers": {"req_id": "r"}, "errcode": 0})
        ));
        assert!(ping_acknowledged(
            &json!({"headers": {"req_id": "r"}, "errcode": 0, "cmd": "ping"})
        ));
        assert!(!ping_acknowledged(
            &json!({"headers": {"req_id": "r"}, "errcode": 1})
        ));
        assert!(!ping_acknowledged(&json!({"headers": {"req_id": "r"}})));
        assert!(!ping_acknowledged(
            &json!({"headers": {"req_id": "r"}, "errcode": 0, "cmd": "aibot_msg_callback"})
        ));
    }
}
