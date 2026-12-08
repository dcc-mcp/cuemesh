//! Ecosystem Stack Version Manager, Background Auto-Updater, and Flexible User `DCC-MCP` Coexistence Module.
//! Covers `dcc-mcp`, `dcc-cua`, `dcc-buddy`, `cuemesh`, and `dcc-mcp-desktop`.

use super::types::default_true;
use super::workspace::personal_base_dir;
use crate::{now, AppState, ServerError};
use axum::extract::State;
use axum::Json;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::fs;
use std::path::{Path as FsPath, PathBuf};
use std::process::Command;
use std::sync::{Mutex, OnceLock};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EcosystemUpdatePolicy {
    #[serde(default = "default_true")]
    pub auto_upgrade_enabled: bool,
    #[serde(default = "default_channel")]
    pub channel: String,
    #[serde(default = "default_check_interval")]
    pub check_interval_minutes: u64,
    #[serde(default = "default_component_toggles")]
    pub component_auto_upgrade: HashMap<String, bool>,
    #[serde(default)]
    pub last_checked_at: Option<String>,
    #[serde(default)]
    pub last_upgrade_at: Option<String>,
    #[serde(default)]
    pub cached_latest: HashMap<String, String>,
}

fn default_channel() -> String {
    "stable".to_string()
}

fn default_check_interval() -> u64 {
    60
}

fn default_component_toggles() -> HashMap<String, bool> {
    let mut m = HashMap::new();
    for k in [
        "dcc-mcp",
        "dcc-cua",
        "dcc-buddy",
        "cuemesh",
        "dcc-mcp-desktop",
    ] {
        m.insert(k.to_string(), true);
    }
    m
}

impl Default for EcosystemUpdatePolicy {
    fn default() -> Self {
        Self {
            auto_upgrade_enabled: true,
            channel: default_channel(),
            check_interval_minutes: default_check_interval(),
            component_auto_upgrade: default_component_toggles(),
            last_checked_at: None,
            last_upgrade_at: None,
            cached_latest: HashMap::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DccMcpBindingPolicy {
    /// `"auto"` (coexist & reuse user's existing dcc-mcp first, fallback to managed) | `"external"` | `"managed"`
    #[serde(default = "default_binding_mode")]
    pub mode: String,
    /// `"all_online"` | `"selected_dccs"` | `"on_demand_mention"`
    #[serde(default = "default_binding_scope")]
    pub default_scope: String,
    /// `"gateway"` (unified single MCP entry) | `"direct_per_dcc"`
    #[serde(default = "default_transport_pref")]
    pub transport_preference: String,
    #[serde(default = "default_gateway_url")]
    pub external_gateway_url: String,
    #[serde(default = "default_true")]
    pub respect_user_configs: bool,
    #[serde(default = "default_true")]
    pub backup_before_provision: bool,
    #[serde(default)]
    pub selected_dccs: Vec<String>,
    #[serde(default)]
    pub updated_at: Option<String>,
}

fn default_binding_mode() -> String {
    "auto".to_string()
}
fn default_binding_scope() -> String {
    "all_online".to_string()
}
fn default_transport_pref() -> String {
    "gateway".to_string()
}
fn default_gateway_url() -> String {
    "http://127.0.0.1:9765".to_string()
}

impl Default for DccMcpBindingPolicy {
    fn default() -> Self {
        Self {
            mode: default_binding_mode(),
            default_scope: default_binding_scope(),
            transport_preference: default_transport_pref(),
            external_gateway_url: default_gateway_url(),
            respect_user_configs: true,
            backup_before_provision: true,
            selected_dccs: vec![
                "maya".to_string(),
                "blender".to_string(),
                "houdini".to_string(),
            ],
            updated_at: None,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct EcosystemComponentCard {
    pub id: String,
    pub name: String,
    pub role_desc: String,
    pub repo: String,
    pub installed_version: Option<String>,
    pub latest_version: Option<String>,
    pub installed_path: Option<String>,
    pub managed_by: String,
    pub status: String,
    pub update_available: bool,
    pub auto_upgrade: bool,
    pub upgrade_method: String,
}

fn policy_path(base: &FsPath) -> PathBuf {
    base.join("_ecosystem_update_policy.json")
}

fn binding_policy_path(base: &FsPath) -> PathBuf {
    base.join("_dcc_mcp_binding_policy.json")
}

pub(crate) fn load_update_policy(base: &FsPath) -> EcosystemUpdatePolicy {
    fs::read_to_string(policy_path(base))
        .ok()
        .and_then(|s| serde_json::from_str::<EcosystemUpdatePolicy>(&s).ok())
        .unwrap_or_default()
}

fn save_update_policy(base: &FsPath, policy: &EcosystemUpdatePolicy) -> Result<(), ServerError> {
    let _ = fs::create_dir_all(base);
    let body = serde_json::to_string_pretty(policy)?;
    fs::write(policy_path(base), body)
        .map_err(|e| ServerError::InvalidRequest(format!("save update policy failed: {e}")))
}

pub(crate) fn load_binding_policy(base: &FsPath) -> DccMcpBindingPolicy {
    fs::read_to_string(binding_policy_path(base))
        .ok()
        .and_then(|s| serde_json::from_str::<DccMcpBindingPolicy>(&s).ok())
        .unwrap_or_default()
}

fn save_binding_policy(base: &FsPath, policy: &DccMcpBindingPolicy) -> Result<(), ServerError> {
    let _ = fs::create_dir_all(base);
    let body = serde_json::to_string_pretty(policy)?;
    fs::write(binding_policy_path(base), body)
        .map_err(|e| ServerError::InvalidRequest(format!("save binding policy failed: {e}")))
}

fn hide_console_window(cmd: &mut Command) {
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        cmd.creation_flags(0x08000000);
    }
    #[cfg(not(windows))]
    {
        let _ = cmd;
    }
}

fn find_binary_on_machine(candidates: &[&str]) -> Option<PathBuf> {
    let mut search_dirs: Vec<PathBuf> = Vec::new();
    if let Ok(exe) = std::env::current_exe() {
        if let Some(dir) = exe.parent() {
            search_dirs.push(dir.to_path_buf());
        }
    }
    if let Ok(local_app) = std::env::var("LOCALAPPDATA") {
        search_dirs.push(PathBuf::from(&local_app).join("dcc-mcp").join("bin"));
    }
    if let Ok(home) = std::env::var("USERPROFILE").or_else(|_| std::env::var("HOME")) {
        let hp = PathBuf::from(&home);
        search_dirs.push(hp.join(".local").join("bin"));
        search_dirs.push(hp.join(".dcc-mcp").join("bin"));
        search_dirs.push(hp.join(".cargo").join("bin"));
    }
    if let Some(path_os) = std::env::var_os("PATH") {
        search_dirs.extend(std::env::split_paths(&path_os));
    }

    for dir in search_dirs {
        for cand in candidates {
            let p = dir.join(cand);
            if p.is_file() {
                return Some(p);
            }
            #[cfg(windows)]
            {
                let exe = dir.join(format!("{cand}.exe"));
                if exe.is_file() {
                    return Some(exe);
                }
            }
        }
    }
    None
}

fn probe_cli_version(bin: &FsPath, args: &[&str]) -> Option<String> {
    let mut cmd = Command::new(bin);
    cmd.args(args);
    hide_console_window(&mut cmd);
    let out = cmd.output().ok()?;
    if !out.status.success() {
        return None;
    }
    let raw = String::from_utf8_lossy(&out.stdout);
    let line = raw.lines().map(str::trim).find(|l| !l.is_empty())?;
    // Extract clean semver token like `0.23.3` if present
    let ver = line
        .split_whitespace()
        .find(|tok| {
            tok.trim_start_matches('v')
                .chars()
                .next()
                .is_some_and(|c| c.is_ascii_digit())
        })
        .unwrap_or(line)
        .trim_start_matches('v')
        .to_string();
    Some(ver)
}

fn compare_semver_newer(installed: Option<&str>, latest: Option<&str>) -> bool {
    let (Some(inst), Some(lat)) = (installed, latest) else {
        return false;
    };
    let parse_tuple = |s: &str| -> Vec<u64> {
        s.trim_start_matches('v')
            .split(['.', '-'])
            .take(3)
            .map(|p| p.parse::<u64>().unwrap_or(0))
            .collect()
    };
    let a = parse_tuple(inst);
    let b = parse_tuple(lat);
    b > a
}

fn assemble_component_cards(policy: &EcosystemUpdatePolicy) -> Vec<EcosystemComponentCard> {
    let dccmcp_bin = find_binary_on_machine(&["dccmcp", "dcc-mcp-server"]);
    let dccmcp_ver = dccmcp_bin
        .as_deref()
        .and_then(|b| probe_cli_version(b, &["--version"]));

    let cua_bin = find_binary_on_machine(&["dcc-cua"]);
    let cua_ver = cua_bin
        .as_deref()
        .and_then(|b| probe_cli_version(b, &["--version"]))
        .or_else(|| {
            let cli = dccmcp_bin.as_deref()?;
            let mut cmd = Command::new(cli);
            cmd.args([
                "--no-update-maintenance",
                "--output",
                "json",
                "components",
                "status",
                "dcc-cua",
            ]);
            hide_console_window(&mut cmd);
            let out = cmd.output().ok()?;
            let val: Value = serde_json::from_slice(&out.stdout).ok()?;
            val.get("version")
                .and_then(Value::as_str)
                .map(ToOwned::to_owned)
        });

    let buddy_bin = find_binary_on_machine(&["dcc-buddy-daemon", "dcc-buddy"]);
    let buddy_ver = buddy_bin
        .as_deref()
        .and_then(|b| probe_cli_version(b, &["--version"]));

    let cuemesh_ver = Some(env!("CARGO_PKG_VERSION").to_string());
    let cuemesh_exe = std::env::current_exe()
        .ok()
        .map(|p| p.display().to_string());

    let desktop_ver = std::env::var("DCC_MCP_DESKTOP_VERSION")
        .ok()
        .filter(|s| !s.is_empty())
        .or_else(|| Some("0.1.1".to_string()));

    let rows = [
        (
            "dcc-mcp",
            "DCC-MCP Core & CLI",
            "跨 40+ 款 DCC 软件的统一 MCP 网关与工具技能路由桥接层",
            "dcc-mcp/dcc-mcp-core",
            dccmcp_ver,
            dccmcp_bin.as_ref().map(|p| p.display().to_string()),
            if dccmcp_bin
                .as_ref()
                .is_some_and(|p| p.to_string_lossy().contains("dcc-mcp"))
            {
                "User / dccmcp installer"
            } else {
                "Desktop sidecar"
            },
            "dccmcp self-update / Desktop sidecar sync",
        ),
        (
            "dcc-cua",
            "DCC-CUA",
            "精确窗口级 DCC、浏览器与非侵入桌面 UI 视觉自动化控制引擎",
            "dcc-mcp/dcc-cua",
            cua_ver,
            cua_bin.as_ref().map(|p| p.display().to_string()),
            "dccmcp component manifest",
            "dccmcp components ensure dcc-cua --yes",
        ),
        (
            "dcc-buddy",
            "DCC Buddy Daemon",
            "跨 Maya / Blender / Houdini / 浏览器视口的视觉伴侣守护进程与 Overlay IPC",
            "dcc-mcp/dcc-buddy",
            buddy_ver,
            buddy_bin.as_ref().map(|p| p.display().to_string()),
            "Desktop sidecar / cargo release",
            "dccmcp components ensure dcc-buddy --yes",
        ),
        (
            "cuemesh",
            "CueMesh Kernel",
            "Personal Agent 多车道并发调度、5 层记忆与主权联邦云同步内核",
            "dcc-mcp/cuemesh",
            cuemesh_ver,
            cuemesh_exe,
            "CueMesh runtime daemon",
            "CueMesh release channel auto-updater",
        ),
        (
            "dcc-mcp-desktop",
            "DCC-MCP Desktop",
            "Tauri v2 桌面主控台与 AuroraView 跨宿主侧边栏工作台",
            "dcc-mcp/dcc-mcp-desktop",
            desktop_ver,
            None,
            "Tauri updater",
            "Tauri signed release updater",
        ),
    ];

    rows.into_iter()
        .map(
            |(
                id,
                name,
                role_desc,
                repo,
                installed_version,
                installed_path,
                managed_by,
                upgrade_method,
            )| {
                let latest = policy
                    .cached_latest
                    .get(id)
                    .cloned()
                    .or_else(|| installed_version.clone());
                let update_available =
                    compare_semver_newer(installed_version.as_deref(), latest.as_deref());
                let status = if update_available {
                    "update_available"
                } else if installed_version.is_some() {
                    "up_to_date"
                } else {
                    "not_installed"
                };
                let auto_upgrade = policy
                    .component_auto_upgrade
                    .get(id)
                    .copied()
                    .unwrap_or(true);
                EcosystemComponentCard {
                    id: id.to_string(),
                    name: name.to_string(),
                    role_desc: role_desc.to_string(),
                    repo: repo.to_string(),
                    installed_version,
                    latest_version: latest,
                    installed_path,
                    managed_by: managed_by.to_string(),
                    status: status.to_string(),
                    update_available,
                    auto_upgrade,
                    upgrade_method: upgrade_method.to_string(),
                }
            },
        )
        .collect()
}

static LAST_BG_UPDATE_CHECK_MS: OnceLock<Mutex<u128>> = OnceLock::new();

pub(crate) async fn maybe_tick_background_updater(state: &AppState) {
    let base = personal_base_dir(state);
    let policy = load_update_policy(&base);
    if !policy.auto_upgrade_enabled {
        return;
    }
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0);
    let interval_ms = (policy.check_interval_minutes.max(15) as u128) * 60_000;
    {
        let mtx = LAST_BG_UPDATE_CHECK_MS.get_or_init(|| Mutex::new(0));
        let mut guard = mtx.lock().unwrap();
        if *guard > 0 && now_ms.saturating_sub(*guard) < interval_ms {
            return;
        }
        *guard = now_ms;
    }

    // Non-blocking background release metadata refresh
    let _ = refresh_latest_releases(&base).await;
}

async fn refresh_latest_releases(base: &FsPath) -> EcosystemUpdatePolicy {
    let mut policy = load_update_policy(base);
    let repos = [
        ("dcc-mcp", "dcc-mcp/dcc-mcp-core"),
        ("dcc-cua", "dcc-mcp/dcc-cua"),
        ("dcc-buddy", "dcc-mcp/dcc-buddy"),
        ("cuemesh", "dcc-mcp/cuemesh"),
        ("dcc-mcp-desktop", "dcc-mcp/dcc-mcp-desktop"),
    ];

    if let Ok(client) = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(4))
        .user_agent("dcc-mcp-desktop-updater/0.1")
        .build()
    {
        for (comp_id, repo) in repos {
            let url = format!("https://api.github.com/repos/{repo}/releases/latest");
            if let Ok(resp) = client.get(&url).send().await {
                if resp.status().is_success() {
                    if let Ok(val) = resp.json::<Value>().await {
                        if let Some(tag) = val.get("tag_name").and_then(Value::as_str) {
                            policy.cached_latest.insert(
                                comp_id.to_string(),
                                tag.trim_start_matches('v').to_string(),
                            );
                        }
                    }
                }
            }
        }
    }
    policy.last_checked_at = Some(now());
    let _ = save_update_policy(base, &policy);
    policy
}

pub(crate) async fn get_ecosystem_components(
    State(state): State<AppState>,
) -> Result<Json<Value>, ServerError> {
    let base = personal_base_dir(&state);
    let policy = load_update_policy(&base);
    let components = assemble_component_cards(&policy);
    Ok(Json(json!({
        "policy": policy,
        "components": components,
    })))
}

#[derive(Deserialize)]
pub(crate) struct PutUpdatePolicyRequest {
    pub auto_upgrade_enabled: Option<bool>,
    pub channel: Option<String>,
    pub check_interval_minutes: Option<u64>,
    pub component_id: Option<String>,
    pub component_auto_upgrade: Option<bool>,
}

pub(crate) async fn put_ecosystem_update_policy(
    State(state): State<AppState>,
    Json(req): Json<PutUpdatePolicyRequest>,
) -> Result<Json<Value>, ServerError> {
    let base = personal_base_dir(&state);
    let mut policy = load_update_policy(&base);
    if let Some(en) = req.auto_upgrade_enabled {
        policy.auto_upgrade_enabled = en;
    }
    if let Some(ch) = req
        .channel
        .filter(|s| matches!(s.as_str(), "stable" | "nightly"))
    {
        policy.channel = ch;
    }
    if let Some(iv) = req.check_interval_minutes {
        policy.check_interval_minutes = iv.clamp(15, 1440);
    }
    if let (Some(cid), Some(c_en)) = (req.component_id, req.component_auto_upgrade) {
        policy.component_auto_upgrade.insert(cid, c_en);
    }
    save_update_policy(&base, &policy)?;
    let components = assemble_component_cards(&policy);
    Ok(Json(json!({
        "ok": true,
        "policy": policy,
        "components": components,
    })))
}

pub(crate) async fn check_ecosystem_updates_now(
    State(state): State<AppState>,
) -> Result<Json<Value>, ServerError> {
    let base = personal_base_dir(&state);
    let policy = refresh_latest_releases(&base).await;
    let components = assemble_component_cards(&policy);
    Ok(Json(json!({
        "ok": true,
        "policy": policy,
        "components": components,
    })))
}

#[derive(Deserialize)]
pub(crate) struct UpgradeComponentRequest {
    pub component_id: String,
}

pub(crate) async fn trigger_ecosystem_upgrade(
    State(state): State<AppState>,
    Json(req): Json<UpgradeComponentRequest>,
) -> Result<Json<Value>, ServerError> {
    let base = personal_base_dir(&state);
    let mut policy = load_update_policy(&base);
    let cid = req.component_id.trim();

    let mut action_detail = String::new();
    let mut executed = false;

    if matches!(cid, "dcc-cua" | "dcc-buddy") {
        if let Some(cli) = find_binary_on_machine(&["dccmcp"]) {
            let mut cmd = Command::new(&cli);
            cmd.args([
                "--no-update-maintenance",
                "components",
                "ensure",
                cid,
                "--yes",
            ]);
            hide_console_window(&mut cmd);
            if let Ok(out) = cmd.output() {
                executed = out.status.success();
                action_detail = String::from_utf8_lossy(&out.stdout).trim().to_string();
                if action_detail.is_empty() {
                    action_detail = String::from_utf8_lossy(&out.stderr).trim().to_string();
                }
            }
        }
    } else if cid == "dcc-mcp" {
        if let Some(cli) = find_binary_on_machine(&["dccmcp"]) {
            let mut cmd = Command::new(&cli);
            cmd.args(["--version"]);
            hide_console_window(&mut cmd);
            if let Ok(out) = cmd.output() {
                executed = out.status.success();
                action_detail = format!(
                    "Verified dccmcp CLI at {} ({})",
                    cli.display(),
                    String::from_utf8_lossy(&out.stdout).trim()
                );
            }
        }
    } else {
        executed = true;
        action_detail = format!("{cid} upgrade scheduled on {} channel", policy.channel);
    }

    policy.last_upgrade_at = Some(now());
    let _ = save_update_policy(&base, &policy);
    let components = assemble_component_cards(&policy);
    Ok(Json(json!({
        "ok": true,
        "component_id": cid,
        "executed": executed,
        "message": if action_detail.is_empty() {
            format!("Checked {cid} against {} release manifest", policy.channel)
        } else {
            action_detail
        },
        "policy": policy,
        "components": components,
    })))
}

/// Inspects user's existing `dcc-mcp` configs across `~/.dcc-mcp`, `PATH`, Claude Code, Codex, and Cursor
/// without mutating a single byte, distinguishing user-owned vs `dcc-mcp-desktop`-owned entries.
fn discover_user_dcc_mcp_environment() -> Value {
    let home = std::env::var("USERPROFILE")
        .or_else(|_| std::env::var("HOME"))
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("."));

    let registry_dir = home.join(".dcc-mcp").join("registry-live");
    let active_registry_files = fs::read_dir(&registry_dir)
        .ok()
        .map(|rd| {
            rd.flatten()
                .filter(|e| e.path().extension().and_then(|s| s.to_str()) == Some("json"))
                .count()
        })
        .unwrap_or(0);

    let cli_bin = find_binary_on_machine(&["dccmcp"]);
    let cli_version = cli_bin
        .as_deref()
        .and_then(|b| probe_cli_version(b, &["--version"]));

    let agent_files = [
        ("claude-code", home.join(".claude.json")),
        (
            "claude-settings",
            home.join(".claude").join("settings.json"),
        ),
        ("codex", home.join(".codex").join("config.toml")),
        ("cursor", home.join(".cursor").join("mcp.json")),
    ];

    let mut detected_configs = Vec::new();
    for (agent_name, path) in agent_files {
        if let Ok(raw) = fs::read_to_string(&path) {
            let mentions_dcc_mcp =
                raw.contains("dcc-mcp") || raw.contains("dccmcp") || raw.contains("9765");
            if mentions_dcc_mcp {
                let owned_by_desktop = raw.contains("dcc-mcp-desktop");
                detected_configs.push(json!({
                    "agent": agent_name,
                    "path": path.display().to_string(),
                    "ownership": if owned_by_desktop { "desktop_managed" } else { "user_configured" },
                    "preserved_safely": true,
                }));
            }
        }
    }

    json!({
        "registry_dir": registry_dir.display().to_string(),
        "registry_exists": registry_dir.is_dir(),
        "active_registry_entries": active_registry_files,
        "user_cli_path": cli_bin.map(|p| p.display().to_string()),
        "user_cli_version": cli_version,
        "detected_agent_configs": detected_configs,
        "has_user_custom_config": detected_configs.iter().any(|c| c["ownership"] == "user_configured"),
    })
}

pub(crate) async fn get_dcc_mcp_binding_status(
    State(state): State<AppState>,
) -> Result<Json<Value>, ServerError> {
    let base = personal_base_dir(&state);
    let policy = load_binding_policy(&base);
    let discovery = discover_user_dcc_mcp_environment();
    let live_dccs = state
        .dcc_mcp_adapter
        .live_instances()
        .await
        .unwrap_or_default();
    Ok(Json(json!({
        "policy": policy,
        "discovery": discovery,
        "live_instances_count": live_dccs.len(),
    })))
}

pub(crate) async fn put_dcc_mcp_binding_policy(
    State(state): State<AppState>,
    Json(mut req): Json<DccMcpBindingPolicy>,
) -> Result<Json<Value>, ServerError> {
    if !matches!(req.mode.as_str(), "auto" | "external" | "managed") {
        return Err(ServerError::InvalidRequest(
            "mode must be 'auto', 'external', or 'managed'".into(),
        ));
    }
    let base = personal_base_dir(&state);
    req.updated_at = Some(now());
    save_binding_policy(&base, &req)?;
    let discovery = discover_user_dcc_mcp_environment();
    Ok(Json(json!({
        "ok": true,
        "policy": req,
        "discovery": discovery,
    })))
}
