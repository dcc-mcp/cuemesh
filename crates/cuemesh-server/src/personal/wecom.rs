//! Multica-aligned Enterprise WeChat (`WeCom`) Integration Module:
//! 1. Scan-Code Smart Bot Install (`work.weixin.qq.com/ai/qc/{generate,query_result}` + self-hosted QR pairing relay)
//! 2. Connect Existing Smart Bot (`BYO` long-connection `bot_id` + `secret` + `bot_name`, or Group Webhook)
//! 3. Auto-Discovery & 1-Click Reuse of existing WeCom installations across CueMesh / WorkBuddy / local configs.

use super::workspace::{
    append_trace_event, ensure_workspace_dirs, personal_base_dir, workspace_root,
};
use crate::{now, AppState, ServerError, Sha256};
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::Json;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::Digest;
use std::collections::HashMap;
use std::fs;
use std::path::Path as FsPath;
use std::sync::{Mutex, OnceLock};
use uuid::Uuid;

const WECOM_DEFAULT_BASE_URL: &str = "https://work.weixin.qq.com";
const WECOM_QR_TTL_SECONDS: i64 = 300;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WecomInstallation {
    pub id: String,
    pub agent_id: String,
    pub bot_id: String,
    pub bot_name: String,
    /// `"aibot_longconn"` (Multica BYO / Scan Smart Bot), `"group_webhook"`, or `"reused_existing"`
    pub mode: String,
    #[serde(default)]
    pub webhook_url: Option<String>,
    /// Sealed fingerprint only — plaintext `secret` is never returned to the client!
    #[serde(default, skip_serializing)]
    pub sealed_secret: String,
    pub secret_configured: bool,
    pub status: String,
    pub source_origin: String,
    pub created_at: String,
    pub updated_at: String,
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
}

static WECOM_SCAN_SESSIONS: OnceLock<Mutex<HashMap<String, WecomScanSession>>> = OnceLock::new();

fn scan_sessions() -> &'static Mutex<HashMap<String, WecomScanSession>> {
    WECOM_SCAN_SESSIONS.get_or_init(|| Mutex::new(HashMap::new()))
}

fn current_epoch_secs() -> i64 {
    chrono::Utc::now().timestamp()
}

fn seal_secret_local(secret: &str) -> String {
    if secret.trim().is_empty() {
        return String::new();
    }
    let key = std::env::var("CUEMESH_WECOM_SECRET_KEY")
        .unwrap_or_else(|_| "cuemesh-local-wecom-vault-v1".to_string());
    let mut h = Sha256::new();
    h.update(key.as_bytes());
    h.update(b":");
    h.update(secret.trim().as_bytes());
    format!("sealed_sha256:{}", hex::encode(h.finalize()))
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

fn configured_wecom_source_id(root: &FsPath) -> Option<String> {
    if let Ok(v) = std::env::var("CUEMESH_WECOM_SOURCE_ID")
        .or_else(|_| std::env::var("MULTICA_WECOM_SOURCE_ID"))
    {
        if !v.trim().is_empty() {
            return Some(v.trim().to_string());
        }
    }
    let cfg_path = root
        .parent()
        .unwrap_or(root)
        .join("_wecom_provider_config.json");
    fs::read_to_string(cfg_path)
        .ok()
        .and_then(|s| serde_json::from_str::<Value>(&s).ok())
        .and_then(|v| {
            v.get("source_id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToOwned::to_owned)
        })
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

    // 2. Scan user's `~/.workbuddy` or `~/.dcc-mcp` channel configs if present (read-only discovery!)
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

    // De-duplicate by bot_id while prioritizing unbound or other-agent entries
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
    let installations = load_installations(&root);
    let source_id = configured_wecom_source_id(&root);
    let discovered = discover_existing_candidates(&state, &agent_id);
    Ok(Json(json!({
        "installations": installations,
        "discovered_existing": discovered,
        "configured": true,
        "install_supported": true,
        "scan_install_supported": true,
        "official_qc_source_configured": source_id.is_some(),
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
    let mut qr_url = format!(
        "https://open.work.weixin.qq.com/wwopen/aibot/bind?agent={}&session={}",
        agent_id, session_id
    );
    let mut generate_error: Option<String> = None;

    if let Some(ref src_id) = effective_source {
        let base_url = std::env::var("CUEMESH_WECOM_BASE_URL")
            .unwrap_or_else(|_| WECOM_DEFAULT_BASE_URL.to_string());
        let gen_url = format!(
            "{}/ai/qc/generate?source={}",
            base_url.trim_end_matches('/'),
            src_id
        );
        if let Ok(client) = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(6))
            .build()
        {
            match client
                .get(&gen_url)
                .header("Accept", "application/json")
                .send()
                .await
            {
                Ok(resp) => {
                    if let Ok(val) = resp.json::<Value>().await {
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
                            }
                        } else {
                            generate_error = Some("generate_failed".to_string());
                        }
                    } else {
                        generate_error = Some("generate_failed".to_string());
                    }
                }
                Err(_) => {
                    generate_error = Some("generate_failed".to_string());
                }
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
        source_id: effective_source,
        qr_code_url: qr_url.clone(),
        status: initial_status.clone(),
        created_epoch: now_ep,
        expires_epoch: exp_ep,
        installation_id: None,
        error_reason: generate_error.clone(),
    };

    {
        let mut map = scan_sessions().lock().unwrap();
        // Prune expired sessions older than 10 minutes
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
            "qr_code_url": if initial_status == "pending" && official_qc_configured { Some(qr_url) } else { None },
            "expires_in_seconds": WECOM_QR_TTL_SECONDS,
            "poll_interval_seconds": 2,
            "error_reason": generate_error,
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

    // If backed by official WeCom `/ai/qc/query_result`, poll upstream without ever logging `scode`!
    if snapshot.status == "pending" {
        if let (Some(ref scode), Some(ref src_id)) = (&snapshot.scode, &snapshot.source_id) {
            let base_url = std::env::var("CUEMESH_WECOM_BASE_URL")
                .unwrap_or_else(|_| WECOM_DEFAULT_BASE_URL.to_string());
            let q_url = format!(
                "{}/ai/qc/query_result?scode={}&source={}",
                base_url.trim_end_matches('/'),
                scode,
                src_id
            );
            if let Ok(client) = reqwest::Client::builder()
                .timeout(std::time::Duration::from_secs(5))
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
                                    let mut map = scan_sessions().lock().unwrap();
                                    if let Some(s) = map.get_mut(&session_id) {
                                        s.status = "success".to_string();
                                        s.scode = None; // scrub bearer credential immediately
                                        s.installation_id = Some(inst.id.clone());
                                    }
                                    return Ok(Json(json!({
                                        "status": "success",
                                        "poll_interval_seconds": 2,
                                        "installation_id": inst.id,
                                        "installation": inst,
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
        "qr_code_url": if snapshot.status == "pending" && is_official { Some(snapshot.qr_code_url) } else { None },
        "expires_in_seconds": if snapshot.status == "pending" { Some(remaining) } else { None },
        "poll_interval_seconds": 2,
        "installation_id": snapshot.installation_id,
        "error_reason": snapshot.error_reason,
    })))
}

#[derive(Deserialize, Default)]
pub(crate) struct ConfirmWecomScanRequest {
    pub bot_id: Option<String>,
    pub bot_name: Option<String>,
    pub secret: Option<String>,
}

/// Completes a local/companion QR scan confirmation callback when the user authorizes on mobile/companion.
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

    Ok(Json(json!({
        "ok": true,
        "status": "success",
        "installation_id": inst.id,
        "installation": inst,
    })))
}

#[derive(Deserialize)]
pub(crate) struct RegisterWecomByoRequest {
    /// Smart Bot `bot_id` (aibotid) or existing bot identifier
    #[serde(default)]
    pub bot_id: String,
    /// Long-connection `secret` (sealed on write, never echoed)
    #[serde(default)]
    pub secret: String,
    pub bot_name: Option<String>,
    /// Optional Group Robot Webhook URL when binding an existing WeCom group webhook bot
    pub webhook_url: Option<String>,
    /// `"aibot_longconn"` (default) | `"group_webhook"` | `"reused_existing"`
    pub mode: Option<String>,
    pub existing_candidate_id: Option<String>,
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

    Ok(Json(json!({
        "ok": true,
        "installation": inst,
    })))
}

pub(crate) async fn delete_wecom_installation(
    State(state): State<AppState>,
    Path((agent_id, install_id)): Path<(String, String)>,
) -> Result<Json<Value>, ServerError> {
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
    Ok(Json(json!({ "ok": true, "installations": items })))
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
    let mut items = load_installations(&root);
    let ts = now();
    let sealed = seal_secret_local(secret);

    let inst = if let Some(existing) = items.iter_mut().find(|i| i.bot_id == bot_id) {
        if !bot_name.trim().is_empty() {
            existing.bot_name = bot_name.trim().to_string();
        }
        existing.mode = mode.to_string();
        if webhook_url.is_some() {
            existing.webhook_url = webhook_url;
        }
        if !sealed.is_empty() {
            existing.sealed_secret = sealed;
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
            secret_configured: !sealed.is_empty(),
            sealed_secret: sealed,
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
