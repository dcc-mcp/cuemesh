//! Ecosystem Stack Version Manager, Background Auto-Updater, and Flexible User `DCC-MCP` Coexistence Module.
//! Covers `dcc-mcp`, `dcc-cua`, `agent-buddy`, `cuemesh`, and `dcc-mcp-desktop`.

use super::types::default_true;
use super::workspace::{atomic_write_raw, personal_base_dir};
use crate::{now, AppState, ServerError};
use axum::extract::State;
use axum::{Extension, Json};
use cuemesh_core::platform::Principal;
use futures_util::future::join_all;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, File};
use std::io::{self, Read};
use std::path::{Path as FsPath, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const CANONICAL_COMPONENTS: [(&str, &str); 5] = [
    ("dcc-mcp", "dcc-mcp/dcc-mcp-cli"),
    ("dcc-cua", "dcc-mcp/dcc-cua"),
    ("agent-buddy", "dcc-mcp/agent-buddy"),
    ("cuemesh", "dcc-mcp/cuemesh"),
    ("dcc-mcp-desktop", "dcc-mcp/dcc-mcp-desktop"),
];

const DCCMCP_BIN_CANDIDATES: &[&str] = &["dccmcp", "dcc-mcp-cli"];
const DCCMCP_FALLBACK_CANDIDATES: &[&str] = &["dcc-mcp-server"];
const DCC_CUA_BIN_CANDIDATES: &[&str] = &["dcc-cua"];
const AGENT_BUDDY_BIN_CANDIDATES: &[&str] = &[
    "agent-buddy-daemon",
    "dcc-buddy-daemon",
    "agent-buddy",
    "dcc-buddy",
];

const MAX_RELEASE_ARCHIVE_BYTES: usize = 256 * 1024 * 1024;
const MAX_CHECKSUM_FILE_BYTES: usize = 16 * 1024;
const RELEASE_CHECK_TIMEOUT_SECS: u64 = 8;
const RELEASE_DOWNLOAD_TIMEOUT_SECS: u64 = 120;
const CLI_PROBE_TIMEOUT: Duration = Duration::from_secs(5);
const CLI_UPGRADE_TIMEOUT: Duration = Duration::from_secs(120);
const ECOSYSTEM_CACHE_SCHEMA_VERSION: u32 = 1;

static POLICY_WRITE_LOCK: OnceLock<Mutex<()>> = OnceLock::new();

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
    #[serde(default)]
    pub cache_schema_version: u32,
}

fn default_channel() -> String {
    "stable".to_string()
}

fn default_check_interval() -> u64 {
    60
}

fn default_component_toggles() -> HashMap<String, bool> {
    let mut m = HashMap::new();
    for (k, _) in CANONICAL_COMPONENTS {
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
            cache_schema_version: ECOSYSTEM_CACHE_SCHEMA_VERSION,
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

#[derive(Debug, Clone, PartialEq, Eq)]
enum PrereleaseIdent {
    Numeric(u64),
    AlphaNumeric(String),
}

impl Ord for PrereleaseIdent {
    fn cmp(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Self::Numeric(a), Self::Numeric(b)) => a.cmp(b),
            (Self::Numeric(_), Self::AlphaNumeric(_)) => Ordering::Less,
            (Self::AlphaNumeric(_), Self::Numeric(_)) => Ordering::Greater,
            (Self::AlphaNumeric(a), Self::AlphaNumeric(b)) => a.cmp(b),
        }
    }
}

impl PartialOrd for PrereleaseIdent {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// Full SemVer 2.0.0 version (ignoring build metadata for precedence).
#[derive(Debug, Clone, PartialEq, Eq)]
struct SemVer {
    major: u64,
    minor: u64,
    patch: u64,
    prerelease: Vec<PrereleaseIdent>,
    raw_without_v: String,
}

impl SemVer {
    fn parse(raw: &str) -> Option<Self> {
        let trimmed = raw.trim();
        let without_v = trimmed
            .strip_prefix('v')
            .or_else(|| trimmed.strip_prefix('V'))
            .unwrap_or(trimmed);
        if without_v.is_empty() {
            return None;
        }
        // Build metadata (`+...`) is valid syntax but does not affect precedence.
        // SemVer 2.0.0 requires every dot-separated build identifier to be non-empty.
        let without_build = match without_v.split_once('+') {
            Some((before, build)) => {
                if build.is_empty()
                    || build.split('.').any(|ident| {
                        ident.is_empty()
                            || !ident
                                .bytes()
                                .all(|b| b.is_ascii_alphanumeric() || b == b'-')
                    })
                {
                    return None;
                }
                before
            }
            None => without_v,
        };
        let (core, pre_part) = match without_build.split_once('-') {
            Some((core, pre)) => (core, Some(pre)),
            None => (without_build, None),
        };

        let parse_semver_u64 = |part: &str| -> Option<u64> {
            if part.is_empty()
                || !part.bytes().all(|b| b.is_ascii_digit())
                || (part.len() > 1 && part.starts_with('0'))
            {
                return None;
            }
            part.parse::<u64>().ok()
        };

        let mut core_parts = core.split('.');
        let major = parse_semver_u64(core_parts.next()?)?;
        let minor = parse_semver_u64(core_parts.next()?)?;
        let patch = parse_semver_u64(core_parts.next()?)?;
        if core_parts.next().is_some() {
            return None;
        }

        let mut prerelease = Vec::new();
        if let Some(pre) = pre_part {
            if pre.is_empty() {
                return None;
            }
            for ident in pre.split('.') {
                if ident.is_empty()
                    || !ident
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'-')
                {
                    return None;
                }
                if ident.bytes().all(|b| b.is_ascii_digit()) {
                    let num = parse_semver_u64(ident)?;
                    prerelease.push(PrereleaseIdent::Numeric(num));
                } else {
                    prerelease.push(PrereleaseIdent::AlphaNumeric(ident.to_string()));
                }
            }
        }

        Some(Self {
            major,
            minor,
            patch,
            prerelease,
            raw_without_v: without_v.to_string(),
        })
    }

    fn is_prerelease(&self) -> bool {
        !self.prerelease.is_empty()
    }

    fn normalized(&self) -> String {
        self.raw_without_v.clone()
    }
}

impl Ord for SemVer {
    fn cmp(&self, other: &Self) -> Ordering {
        (self.major, self.minor, self.patch)
            .cmp(&(other.major, other.minor, other.patch))
            .then_with(
                || match (self.prerelease.is_empty(), other.prerelease.is_empty()) {
                    (true, true) => Ordering::Equal,
                    // Stable release has higher precedence than prerelease of same core.
                    (true, false) => Ordering::Greater,
                    (false, true) => Ordering::Less,
                    (false, false) => {
                        for (a, b) in self.prerelease.iter().zip(other.prerelease.iter()) {
                            let ord = a.cmp(b);
                            if ord != Ordering::Equal {
                                return ord;
                            }
                        }
                        self.prerelease.len().cmp(&other.prerelease.len())
                    }
                },
            )
    }
}

impl PartialOrd for SemVer {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// Normalizes ecosystem component aliases to their canonical component ID.
pub(crate) fn normalize_component_id(raw: &str) -> String {
    match raw.trim().to_ascii_lowercase().as_str() {
        "dcc-mcp" | "cli" | "dccmcp" | "dcc-mcp-cli" => "dcc-mcp".to_string(),
        "agent-buddy" | "dcc-buddy" | "agent-buddy-daemon" | "dcc-buddy-daemon" => {
            "agent-buddy".to_string()
        }
        "dcc-cua" => "dcc-cua".to_string(),
        "cuemesh" => "cuemesh".to_string(),
        "dcc-mcp-desktop" | "desktop" => "dcc-mcp-desktop".to_string(),
        other => other.to_string(),
    }
}

fn repo_for_component(canonical_id: &str) -> Option<&'static str> {
    CANONICAL_COMPONENTS
        .iter()
        .find(|(id, _)| *id == canonical_id)
        .map(|(_, repo)| *repo)
}

fn component_alias_precedence(canonical_id: &str) -> &'static [&'static str] {
    match canonical_id {
        "agent-buddy" => &[
            "agent-buddy",
            "dcc-buddy",
            "agent-buddy-daemon",
            "dcc-buddy-daemon",
        ],
        "dcc-mcp" => &["dcc-mcp", "dcc-mcp-cli", "dccmcp", "cli"],
        "dcc-cua" => &["dcc-cua"],
        "cuemesh" => &["cuemesh"],
        "dcc-mcp-desktop" => &["dcc-mcp-desktop", "desktop"],
        _ => &[],
    }
}

fn normalize_policy_keys(policy: &mut EcosystemUpdatePolicy) {
    let old_toggles_lower: BTreeMap<String, bool> =
        std::mem::take(&mut policy.component_auto_upgrade)
            .into_iter()
            .map(|(k, v)| (k.trim().to_ascii_lowercase(), v))
            .collect();
    let mut normalized_toggles = HashMap::new();
    for (canonical_id, _) in CANONICAL_COMPONENTS {
        let picked = component_alias_precedence(canonical_id)
            .iter()
            .find_map(|alias| old_toggles_lower.get(*alias).copied())
            .unwrap_or(true);
        normalized_toggles.insert(canonical_id.to_string(), picked);
    }
    for (k, v) in old_toggles_lower {
        let canon = normalize_component_id(&k);
        if !canon.is_empty() && repo_for_component(&canon).is_none() {
            normalized_toggles.entry(canon).or_insert(v);
        }
    }
    policy.component_auto_upgrade = normalized_toggles;

    // Invalidate pre-schema-v1 cached release versions (e.g. stale `dcc-mcp` entries
    // previously fetched from `dcc-mcp/dcc-mcp-core` instead of `dcc-mcp/dcc-mcp-cli`).
    if policy.cache_schema_version < ECOSYSTEM_CACHE_SCHEMA_VERSION {
        policy.cached_latest.clear();
        policy.last_checked_at = None;
        policy.cache_schema_version = ECOSYSTEM_CACHE_SCHEMA_VERSION;
    } else {
        let old_cached_lower: BTreeMap<String, String> = std::mem::take(&mut policy.cached_latest)
            .into_iter()
            .map(|(k, v)| (k.trim().to_ascii_lowercase(), v))
            .collect();
        let mut normalized_cached = HashMap::new();
        for (canonical_id, _) in CANONICAL_COMPONENTS {
            if let Some(val) = component_alias_precedence(canonical_id)
                .iter()
                .find_map(|alias| old_cached_lower.get(*alias).cloned())
            {
                normalized_cached.insert(canonical_id.to_string(), val);
            }
        }
        policy.cached_latest = normalized_cached;
    }
}

fn policy_path(base: &FsPath) -> PathBuf {
    base.join("_ecosystem_update_policy.json")
}

fn binding_policy_path(base: &FsPath) -> PathBuf {
    base.join("_dcc_mcp_binding_policy.json")
}

pub(crate) fn load_update_policy(base: &FsPath) -> EcosystemUpdatePolicy {
    let mut policy = fs::read_to_string(policy_path(base))
        .ok()
        .and_then(|s| serde_json::from_str::<EcosystemUpdatePolicy>(&s).ok())
        .unwrap_or_default();
    normalize_policy_keys(&mut policy);
    policy
}

fn save_update_policy(base: &FsPath, policy: &EcosystemUpdatePolicy) -> Result<(), ServerError> {
    let body = serde_json::to_string_pretty(policy)?;
    atomic_write_raw(&policy_path(base), &body)
        .map_err(|e| ServerError::InvalidRequest(format!("save update policy failed: {e}")))
}

fn update_policy_locked<F>(base: &FsPath, mutate: F) -> Result<EcosystemUpdatePolicy, ServerError>
where
    F: FnOnce(&mut EcosystemUpdatePolicy),
{
    let mtx = POLICY_WRITE_LOCK.get_or_init(|| Mutex::new(()));
    let _guard = mtx
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let mut policy = load_update_policy(base);
    mutate(&mut policy);
    normalize_policy_keys(&mut policy);
    save_update_policy(base, &policy)?;
    Ok(policy)
}

fn commit_upgrade_policy_update(
    base: &FsPath,
    initial_channel: &str,
    executed: bool,
    refreshed_latest: Option<(&str, &str)>,
) -> EcosystemUpdatePolicy {
    update_policy_locked(base, |policy| {
        if let Some((comp_id, latest_ver)) = refreshed_latest {
            if policy.channel == initial_channel {
                policy
                    .cached_latest
                    .insert(comp_id.to_string(), latest_ver.to_string());
            }
        }
        if executed {
            policy.last_upgrade_at = Some(now());
        }
    })
    .unwrap_or_else(|_| load_update_policy(base))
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

/// Runs a subprocess with a bounded wall-clock timeout, draining stdout/stderr
/// concurrently to avoid pipe deadlocks and killing + reaping the child on timeout.
fn run_command_with_timeout(cmd: &mut Command, timeout: Duration) -> Result<Output, String> {
    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    hide_console_window(cmd);

    let mut child = cmd
        .spawn()
        .map_err(|e| format!("failed to spawn process: {e}"))?;

    let stdout_pipe = child.stdout.take();
    let stderr_pipe = child.stderr.take();

    let stdout_thread = std::thread::spawn(move || {
        let mut buf = Vec::new();
        if let Some(mut pipe) = stdout_pipe {
            let _ = pipe.read_to_end(&mut buf);
        }
        buf
    });
    let stderr_thread = std::thread::spawn(move || {
        let mut buf = Vec::new();
        if let Some(mut pipe) = stderr_pipe {
            let _ = pipe.read_to_end(&mut buf);
        }
        buf
    });

    let deadline = Instant::now() + timeout;
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                let stdout = stdout_thread.join().unwrap_or_default();
                let stderr = stderr_thread.join().unwrap_or_default();
                return Ok(Output {
                    status,
                    stdout,
                    stderr,
                });
            }
            Ok(None) => {
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    let _ = stdout_thread.join();
                    let _ = stderr_thread.join();
                    return Err(format!("command timed out after {}ms", timeout.as_millis()));
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(e) => {
                let _ = child.kill();
                let _ = child.wait();
                let _ = stdout_thread.join();
                let _ = stderr_thread.join();
                return Err(format!("failed waiting on child process: {e}"));
            }
        }
    }
}

fn user_dcc_mcp_bin_dirs() -> Vec<PathBuf> {
    let mut dirs = Vec::new();
    if let Ok(local_app) = std::env::var("LOCALAPPDATA") {
        if !local_app.trim().is_empty() {
            dirs.push(PathBuf::from(&local_app).join("dcc-mcp").join("bin"));
        }
    }
    if let Ok(home) = std::env::var("USERPROFILE").or_else(|_| std::env::var("HOME")) {
        if !home.trim().is_empty() {
            dirs.push(PathBuf::from(&home).join(".dcc-mcp").join("bin"));
        }
    }
    dedup_paths(dirs)
}

fn binary_search_dirs() -> Vec<PathBuf> {
    let mut search_dirs: Vec<PathBuf> = user_dcc_mcp_bin_dirs();
    if let Ok(exe) = std::env::current_exe() {
        if let Some(dir) = exe.parent() {
            search_dirs.push(dir.to_path_buf());
        }
    }
    if let Ok(home) = std::env::var("USERPROFILE").or_else(|_| std::env::var("HOME")) {
        if !home.trim().is_empty() {
            let hp = PathBuf::from(&home);
            search_dirs.push(hp.join(".local").join("bin"));
            search_dirs.push(hp.join(".cargo").join("bin"));
        }
    }
    if let Some(path_os) = std::env::var_os("PATH") {
        search_dirs.extend(std::env::split_paths(&path_os));
    }
    dedup_paths(search_dirs)
}

fn dedup_paths(paths: Vec<PathBuf>) -> Vec<PathBuf> {
    let mut seen: HashSet<String> = HashSet::new();
    let mut out = Vec::new();
    for p in paths {
        if p.as_os_str().is_empty() {
            continue;
        }
        let key = if cfg!(windows) {
            p.to_string_lossy().to_ascii_lowercase()
        } else {
            p.to_string_lossy().into_owned()
        };
        if seen.insert(key) {
            out.push(p);
        }
    }
    out
}

fn find_all_binaries_in_dirs(dirs: &[PathBuf], candidates: &[&str]) -> Vec<PathBuf> {
    let mut found = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    let mut push_if_file = |p: PathBuf| {
        if !p.is_file() {
            return;
        }
        let canonical = fs::canonicalize(&p).unwrap_or_else(|_| p.clone());
        let key = if cfg!(windows) {
            canonical.to_string_lossy().to_ascii_lowercase()
        } else {
            canonical.to_string_lossy().into_owned()
        };
        if seen.insert(key) {
            found.push(p);
        }
    };

    for dir in dirs {
        for cand in candidates {
            #[cfg(windows)]
            {
                push_if_file(dir.join(format!("{cand}.exe")));
                push_if_file(dir.join(cand));
            }
            #[cfg(not(windows))]
            {
                push_if_file(dir.join(cand));
            }
        }
    }
    found
}

fn extract_semver_from_output(raw: &str) -> Option<String> {
    for line in raw.lines().map(str::trim).filter(|l| !l.is_empty()) {
        for tok in line.split_whitespace() {
            let cleaned =
                tok.trim_matches(|c: char| matches!(c, ',' | ';' | ')' | '(' | '"' | '\''));
            if let Some(sv) = SemVer::parse(cleaned) {
                return Some(sv.normalized());
            }
        }
    }
    None
}

fn probe_cli_version(bin: &FsPath, args: &[&str]) -> Option<String> {
    let mut cmd = Command::new(bin);
    cmd.args(args);
    let out = run_command_with_timeout(&mut cmd, CLI_PROBE_TIMEOUT).ok()?;
    if !out.status.success() {
        return None;
    }
    let stdout = String::from_utf8_lossy(&out.stdout);
    extract_semver_from_output(&stdout).or_else(|| {
        let stderr = String::from_utf8_lossy(&out.stderr);
        extract_semver_from_output(&stderr)
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ProbedBinary {
    path: Option<PathBuf>,
    version: Option<String>,
}

fn select_highest_semver_candidate(candidates: Vec<(PathBuf, Option<String>)>) -> ProbedBinary {
    let mut best: Option<(PathBuf, Option<String>, Option<SemVer>)> = None;
    for (path, version) in candidates {
        let parsed = version.as_deref().and_then(SemVer::parse);
        let replace = match (&best, &parsed) {
            (None, _) => true,
            (Some((_, _, None)), Some(_)) => true,
            (Some((_, _, Some(cur))), Some(cand)) => cand > cur,
            // Equal SemVer or unparseable candidate preserves search-dir priority.
            _ => false,
        };
        if replace {
            best = Some((path, version, parsed));
        }
    }
    match best {
        Some((path, version, _)) => ProbedBinary {
            path: Some(path),
            version,
        },
        None => ProbedBinary {
            path: None,
            version: None,
        },
    }
}

fn find_highest_semver_binary(
    dirs: &[PathBuf],
    candidates: &[&str],
    version_args: &[&str],
) -> ProbedBinary {
    let paths = find_all_binaries_in_dirs(dirs, candidates);
    let probed: Vec<(PathBuf, Option<String>)> = paths
        .into_iter()
        .map(|p| {
            let ver = probe_cli_version(&p, version_args);
            (p, ver)
        })
        .collect();
    select_highest_semver_candidate(probed)
}

fn find_preferred_dccmcp_binary() -> Option<PathBuf> {
    let user_bin = find_highest_semver_binary(
        &user_dcc_mcp_bin_dirs(),
        DCCMCP_BIN_CANDIDATES,
        &["--version"],
    );
    if let Some(path) = user_bin.path {
        return Some(path);
    }
    find_highest_semver_binary(&binary_search_dirs(), DCCMCP_BIN_CANDIDATES, &["--version"]).path
}

fn parse_json_output(bytes: &[u8]) -> Option<Value> {
    if let Ok(val) = serde_json::from_slice::<Value>(bytes) {
        return Some(val);
    }
    let text = String::from_utf8_lossy(bytes);
    text.lines()
        .rev()
        .find_map(|line| serde_json::from_str::<Value>(line.trim()).ok())
}

fn probe_dccmcp_component_status(dccmcp_bin: &FsPath, component: &str) -> ProbedBinary {
    let mut cmd = Command::new(dccmcp_bin);
    cmd.args([
        "--no-update-maintenance",
        "--output",
        "json",
        "components",
        "status",
        component,
    ]);
    let Ok(out) = run_command_with_timeout(&mut cmd, CLI_PROBE_TIMEOUT) else {
        return ProbedBinary {
            path: None,
            version: None,
        };
    };
    if !out.status.success() {
        return ProbedBinary {
            path: None,
            version: None,
        };
    }
    let Some(val) = parse_json_output(&out.stdout) else {
        return ProbedBinary {
            path: None,
            version: None,
        };
    };
    let version = val
        .get("version")
        .and_then(Value::as_str)
        .and_then(|v| SemVer::parse(v).map(|sv| sv.normalized()));
    let path = val
        .get("path")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .map(PathBuf::from);
    ProbedBinary { path, version }
}

fn pick_higher_probed(primary: ProbedBinary, fallback: ProbedBinary) -> ProbedBinary {
    match (&primary.version, &fallback.version) {
        (Some(p), Some(f)) => {
            if compare_semver_newer(Some(p), Some(f)) {
                fallback
            } else {
                primary
            }
        }
        (Some(_), None) => primary,
        (None, Some(_)) => fallback,
        (None, None) => {
            if primary.path.is_some() {
                primary
            } else {
                fallback
            }
        }
    }
}

fn probe_dcc_mcp_binary(dirs: &[PathBuf]) -> ProbedBinary {
    let primary = find_highest_semver_binary(dirs, DCCMCP_BIN_CANDIDATES, &["--version"]);
    if primary.version.is_some() || primary.path.is_some() {
        return primary;
    }
    find_highest_semver_binary(dirs, DCCMCP_FALLBACK_CANDIDATES, &["--version"])
}

fn probe_dcc_cua_binary(dirs: &[PathBuf], dccmcp_bin: Option<&FsPath>) -> ProbedBinary {
    let direct = find_highest_semver_binary(dirs, DCC_CUA_BIN_CANDIDATES, &["--version"]);
    if direct.version.is_some() {
        return direct;
    }
    let via_cli = dccmcp_bin
        .map(|cli| probe_dccmcp_component_status(cli, "dcc-cua"))
        .unwrap_or(ProbedBinary {
            path: None,
            version: None,
        });
    pick_higher_probed(direct, via_cli)
}

fn probe_agent_buddy_binary(dirs: &[PathBuf], dccmcp_bin: Option<&FsPath>) -> ProbedBinary {
    let direct = find_highest_semver_binary(dirs, AGENT_BUDDY_BIN_CANDIDATES, &["--version"]);
    if direct.version.is_some() {
        return direct;
    }
    let via_cli = dccmcp_bin
        .map(|cli| probe_dccmcp_component_status(cli, "dcc-buddy"))
        .unwrap_or(ProbedBinary {
            path: None,
            version: None,
        });
    pick_higher_probed(direct, via_cli)
}

fn compare_semver_newer(installed: Option<&str>, latest: Option<&str>) -> bool {
    let (Some(inst), Some(lat)) = (installed, latest) else {
        return false;
    };
    let (Some(a), Some(b)) = (SemVer::parse(inst), SemVer::parse(lat)) else {
        return false;
    };
    b > a
}

#[derive(Debug, Clone)]
struct ProbedComponents {
    dcc_mcp: ProbedBinary,
    dcc_cua: ProbedBinary,
    agent_buddy: ProbedBinary,
    cuemesh_version: Option<String>,
    cuemesh_path: Option<String>,
    desktop_version: Option<String>,
}

fn probe_machine_components() -> ProbedComponents {
    let dirs = binary_search_dirs();
    let dcc_mcp = probe_dcc_mcp_binary(&dirs);
    let dccmcp_cli_for_status = dcc_mcp.path.as_deref();
    let dcc_cua = probe_dcc_cua_binary(&dirs, dccmcp_cli_for_status);
    let agent_buddy = probe_agent_buddy_binary(&dirs, dccmcp_cli_for_status);

    let cuemesh_version = Some(env!("CARGO_PKG_VERSION").to_string());
    let cuemesh_path = std::env::current_exe()
        .ok()
        .map(|p| p.display().to_string());

    let desktop_version = std::env::var("DCC_MCP_DESKTOP_VERSION")
        .ok()
        .map(|s| s.trim().trim_start_matches('v').to_string())
        .filter(|s| !s.is_empty());

    ProbedComponents {
        dcc_mcp,
        dcc_cua,
        agent_buddy,
        cuemesh_version,
        cuemesh_path,
        desktop_version,
    }
}

fn build_component_cards(
    policy: &EcosystemUpdatePolicy,
    probed: ProbedComponents,
) -> Vec<EcosystemComponentCard> {
    let dccmcp_managed_by = if probed.dcc_mcp.path.as_ref().is_some_and(|p| {
        let s = p.to_string_lossy().to_ascii_lowercase();
        s.contains("dcc-mcp")
    }) {
        "User / dccmcp installer"
    } else {
        "Desktop sidecar"
    };

    let rows = [
        (
            "dcc-mcp",
            "DCC-MCP Core & CLI",
            "跨 40+ 款 DCC 软件的统一 MCP 网关与工具技能路由桥接层",
            "dcc-mcp/dcc-mcp-cli",
            probed.dcc_mcp.version,
            probed.dcc_mcp.path.map(|p| p.display().to_string()),
            dccmcp_managed_by,
            "dccmcp update apply --yes",
        ),
        (
            "dcc-cua",
            "DCC-CUA",
            "精确窗口级 DCC、浏览器与非侵入桌面 UI 视觉自动化控制引擎",
            "dcc-mcp/dcc-cua",
            probed.dcc_cua.version,
            probed.dcc_cua.path.map(|p| p.display().to_string()),
            "dccmcp component manifest",
            "dccmcp components ensure dcc-cua --yes",
        ),
        (
            "agent-buddy",
            "DCC Buddy Daemon",
            "跨 Maya / Blender / Houdini / 浏览器视口的视觉伴侣守护进程与 Overlay IPC",
            "dcc-mcp/agent-buddy",
            probed.agent_buddy.version,
            probed.agent_buddy.path.map(|p| p.display().to_string()),
            "dccmcp component manifest",
            "dccmcp components ensure dcc-buddy --yes",
        ),
        (
            "cuemesh",
            "CueMesh Kernel",
            "Personal Agent 多车道并发调度、5 层记忆与主权联邦云同步内核",
            "dcc-mcp/cuemesh",
            probed.cuemesh_version,
            probed.cuemesh_path,
            "CueMesh runtime daemon",
            "CueMesh release archive self-updater",
        ),
        (
            "dcc-mcp-desktop",
            "DCC-MCP Desktop",
            "Tauri v2 桌面主控台与 AuroraView 跨宿主侧边栏工作台",
            "dcc-mcp/dcc-mcp-desktop",
            probed.desktop_version,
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
                // Never fabricate latest_version from installed_version when unchecked,
                // and never claim up_to_date if either version is not parseable SemVer.
                let latest = policy.cached_latest.get(id).cloned();
                let installed_sv = installed_version.as_deref().and_then(SemVer::parse);
                let latest_sv = latest.as_deref().and_then(SemVer::parse);
                let (update_available, comparable) = match (&installed_sv, &latest_sv) {
                    (Some(inst), Some(lat)) => (lat > inst, true),
                    _ => (false, false),
                };
                let status = if installed_version.is_none() {
                    "not_installed"
                } else if update_available {
                    "update_available"
                } else if comparable {
                    "up_to_date"
                } else {
                    "installed"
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

fn assemble_component_cards(policy: &EcosystemUpdatePolicy) -> Vec<EcosystemComponentCard> {
    build_component_cards(policy, probe_machine_components())
}

async fn assemble_component_cards_async(
    policy: EcosystemUpdatePolicy,
) -> Vec<EcosystemComponentCard> {
    tokio::task::spawn_blocking(move || assemble_component_cards(&policy))
        .await
        .unwrap_or_default()
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ResolvedRelease {
    tag: String,
    version: String,
}

fn parse_github_release_redirect(
    repo: &str,
    location: &str,
    allow_prerelease: bool,
) -> Option<ResolvedRelease> {
    let trimmed = location.trim();
    if trimmed.is_empty() || trimmed.starts_with("//") {
        return None;
    }

    // Strip query string and fragment before inspecting path.
    let without_frag = trimmed.split('#').next().unwrap_or(trimmed);
    let path_str = without_frag.split('?').next().unwrap_or(without_frag);

    let rel_path = if let Some(rest) = path_str.strip_prefix("https://") {
        let (host, after_host) = rest.split_once('/')?;
        if !host.eq_ignore_ascii_case("github.com") {
            return None;
        }
        format!("/{after_host}")
    } else if path_str.starts_with("http://") || path_str.contains("://") {
        // Reject non-HTTPS or other schemes.
        return None;
    } else if path_str.starts_with('/') {
        path_str.to_string()
    } else {
        return None;
    };

    let expected_prefix = format!("/{}/releases/tag/", repo.trim_matches('/'));
    if rel_path.len() <= expected_prefix.len() {
        return None;
    }
    let (prefix_part, tag_part) = rel_path.split_at(expected_prefix.len());
    if !prefix_part.eq_ignore_ascii_case(&expected_prefix) {
        return None;
    }

    let tag = tag_part.trim_end_matches('/');
    if tag.is_empty() || tag.contains('/') || tag.contains('\\') || tag.contains("..") {
        return None;
    }

    let sv = SemVer::parse(tag)?;
    if !allow_prerelease && sv.is_prerelease() {
        return None;
    }

    Some(ResolvedRelease {
        tag: tag.to_string(),
        version: sv.normalized(),
    })
}

fn select_nightly_release_from_json(val: &Value) -> Option<ResolvedRelease> {
    let items = val.as_array()?;
    let mut best: Option<(
        Option<chrono::DateTime<chrono::FixedOffset>>,
        usize,
        ResolvedRelease,
    )> = None;

    for (idx, item) in items.iter().enumerate() {
        if item.get("draft").and_then(Value::as_bool).unwrap_or(false) {
            continue;
        }
        let Some(tag) = item
            .get("tag_name")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            continue;
        };
        let ts = item
            .get("published_at")
            .and_then(Value::as_str)
            .or_else(|| item.get("created_at").and_then(Value::as_str))
            .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok());
        let version = SemVer::parse(tag)
            .map(|sv| sv.normalized())
            .unwrap_or_else(|| tag.trim_start_matches(['v', 'V']).to_string());
        let candidate = ResolvedRelease {
            tag: tag.to_string(),
            version,
        };
        let replace = match &best {
            None => true,
            Some((cur_ts, cur_idx, _)) => match (ts, *cur_ts) {
                (Some(a), Some(b)) => a > b || (a == b && idx < *cur_idx),
                (Some(_), None) => true,
                (None, Some(_)) => false,
                (None, None) => idx < *cur_idx,
            },
        };
        if replace {
            best = Some((ts, idx, candidate));
        }
    }

    best.map(|(_, _, rel)| rel)
}

fn github_auth_token() -> Option<String> {
    std::env::var("GITHUB_TOKEN")
        .ok()
        .or_else(|| std::env::var("GH_TOKEN").ok())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn ecosystem_user_agent() -> String {
    format!("cuemesh-ecosystem-updater/{}", env!("CARGO_PKG_VERSION"))
}

fn build_no_redirect_client() -> Result<reqwest::Client, String> {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(RELEASE_CHECK_TIMEOUT_SECS))
        .user_agent(ecosystem_user_agent())
        .build()
        .map_err(|e| format!("failed to build HTTP client: {e}"))
}

fn build_api_client(timeout_secs: u64) -> Result<reqwest::Client, String> {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(timeout_secs))
        .user_agent(ecosystem_user_agent())
        .build()
        .map_err(|e| format!("failed to build HTTP client: {e}"))
}

async fn fetch_latest_release_for_repo(
    no_redirect_client: &reqwest::Client,
    api_client: &reqwest::Client,
    repo: &str,
    channel: &str,
    token: Option<&str>,
) -> Result<ResolvedRelease, String> {
    if channel == "nightly" {
        let url = format!("https://api.github.com/repos/{repo}/releases?per_page=10");
        let mut req = api_client
            .get(&url)
            .header(reqwest::header::ACCEPT, "application/vnd.github+json");
        if let Some(tok) = token {
            req = req.bearer_auth(tok);
        }
        let resp = req
            .send()
            .await
            .map_err(|e| format!("{repo}: nightly API request failed: {e}"))?;
        let status = resp.status();
        if !status.is_success() {
            return Err(format!("{repo}: nightly API returned HTTP {status}"));
        }
        let val: Value = resp
            .json()
            .await
            .map_err(|e| format!("{repo}: invalid nightly API JSON: {e}"))?;
        return select_nightly_release_from_json(&val)
            .ok_or_else(|| format!("{repo}: no published non-draft release found"));
    }

    // Stable channel: prefer zero-rate-limit HEAD redirect on github.com/{repo}/releases/latest.
    let latest_url = format!("https://github.com/{repo}/releases/latest");
    let head_err = match no_redirect_client.head(&latest_url).send().await {
        Ok(resp) if resp.status().is_redirection() => {
            if let Some(location) = resp
                .headers()
                .get(reqwest::header::LOCATION)
                .and_then(|h| h.to_str().ok())
            {
                if let Some(rel) = parse_github_release_redirect(repo, location, false) {
                    return Ok(rel);
                }
                format!("redirect location '{location}' did not resolve to a stable SemVer tag")
            } else {
                "redirect response missing Location header".to_string()
            }
        }
        Ok(resp) => format!("HEAD /releases/latest returned HTTP {}", resp.status()),
        Err(e) => format!("HEAD /releases/latest request failed: {e}"),
    };

    // Fallback to GitHub Releases API for stable channel.
    let api_url = format!("https://api.github.com/repos/{repo}/releases/latest");
    let mut req = api_client
        .get(&api_url)
        .header(reqwest::header::ACCEPT, "application/vnd.github+json");
    if let Some(tok) = token {
        req = req.bearer_auth(tok);
    }
    let resp = req
        .send()
        .await
        .map_err(|e| format!("{repo}: {head_err}; API fallback failed: {e}"))?;
    let status = resp.status();
    if !status.is_success() {
        return Err(format!(
            "{repo}: {head_err}; API fallback returned HTTP {status}"
        ));
    }
    let val: Value = resp
        .json()
        .await
        .map_err(|e| format!("{repo}: invalid API JSON: {e}"))?;
    if val.get("draft").and_then(Value::as_bool).unwrap_or(false)
        || val
            .get("prerelease")
            .and_then(Value::as_bool)
            .unwrap_or(false)
    {
        return Err(format!(
            "{repo}: latest release from API is draft or prerelease"
        ));
    }
    let tag = val
        .get("tag_name")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| format!("{repo}: API release payload missing tag_name"))?;
    let sv =
        SemVer::parse(tag).ok_or_else(|| format!("{repo}: API tag '{tag}' is not valid SemVer"))?;
    if sv.is_prerelease() {
        return Err(format!(
            "{repo}: API tag '{tag}' is a prerelease on stable channel"
        ));
    }
    Ok(ResolvedRelease {
        tag: tag.to_string(),
        version: sv.normalized(),
    })
}

static LAST_BG_UPDATE_CHECK_MS: OnceLock<Mutex<u128>> = OnceLock::new();

pub(crate) async fn maybe_tick_background_updater(state: &AppState) {
    let base = personal_base_dir(state);
    let policy = load_update_policy(&base);
    if !policy.auto_upgrade_enabled {
        return;
    }
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0);
    let interval_ms = (policy.check_interval_minutes.max(15) as u128) * 60_000;
    {
        let mtx = LAST_BG_UPDATE_CHECK_MS.get_or_init(|| Mutex::new(0));
        let mut guard = mtx
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if *guard > 0 && now_ms.saturating_sub(*guard) < interval_ms {
            return;
        }
        *guard = now_ms;
    }

    // Non-blocking background release metadata refresh
    let _ = refresh_latest_releases(&base).await;
}

async fn refresh_latest_releases(
    base: &FsPath,
) -> (EcosystemUpdatePolicy, BTreeMap<String, String>) {
    let snapshot = load_update_policy(base);
    let mut check_errors: BTreeMap<String, String> = BTreeMap::new();

    let no_redirect_client = match build_no_redirect_client() {
        Ok(c) => c,
        Err(e) => {
            for (comp_id, _) in CANONICAL_COMPONENTS {
                check_errors.insert(comp_id.to_string(), e.clone());
            }
            return (snapshot, check_errors);
        }
    };
    let api_client = match build_api_client(RELEASE_CHECK_TIMEOUT_SECS) {
        Ok(c) => c,
        Err(e) => {
            for (comp_id, _) in CANONICAL_COMPONENTS {
                check_errors.insert(comp_id.to_string(), e.clone());
            }
            return (snapshot, check_errors);
        }
    };

    let checked_channel = snapshot.channel.clone();
    let token = github_auth_token();

    let checks = CANONICAL_COMPONENTS.iter().map(|(comp_id, repo)| {
        let no_redirect = &no_redirect_client;
        let api = &api_client;
        let ch = checked_channel.as_str();
        let tok = token.as_deref();
        async move {
            let res = fetch_latest_release_for_repo(no_redirect, api, repo, ch, tok).await;
            (*comp_id, res)
        }
    });

    let mut fetched_versions: Vec<(String, String)> = Vec::new();
    for (comp_id, res) in join_all(checks).await {
        match res {
            Ok(rel) => {
                fetched_versions.push((comp_id.to_string(), rel.version));
            }
            Err(err) => {
                check_errors.insert(comp_id.to_string(), err);
            }
        }
    }

    let policy = update_policy_locked(base, |policy| {
        // Only apply fetched versions if the user did not switch release channels in flight.
        if policy.channel == checked_channel {
            for (comp_id, ver) in fetched_versions {
                policy.cached_latest.insert(comp_id, ver);
            }
            policy.last_checked_at = Some(now());
        }
    })
    .unwrap_or_else(|_| load_update_policy(base));
    (policy, check_errors)
}

async fn fetch_single_component_release(
    canonical_id: &str,
    channel: &str,
) -> Result<ResolvedRelease, String> {
    let repo = repo_for_component(canonical_id)
        .ok_or_else(|| format!("unknown component '{canonical_id}'"))?;
    let no_redirect = build_no_redirect_client()?;
    let api = build_api_client(RELEASE_CHECK_TIMEOUT_SECS)?;
    let token = github_auth_token();
    fetch_latest_release_for_repo(&no_redirect, &api, repo, channel, token.as_deref()).await
}

pub(crate) async fn get_ecosystem_components(
    State(state): State<AppState>,
) -> Result<Json<Value>, ServerError> {
    let base = personal_base_dir(&state);
    let policy = load_update_policy(&base);
    let components = assemble_component_cards_async(policy.clone()).await;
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
    Extension(principal): Extension<Principal>,
    Json(req): Json<PutUpdatePolicyRequest>,
) -> Result<Json<Value>, ServerError> {
    crate::accounts::require_owner(&principal)?;
    let base = personal_base_dir(&state);
    let policy = update_policy_locked(&base, |policy| {
        if let Some(en) = req.auto_upgrade_enabled {
            policy.auto_upgrade_enabled = en;
        }
        if let Some(ch) = req
            .channel
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| matches!(s.as_str(), "stable" | "nightly"))
        {
            if policy.channel != ch {
                policy.channel = ch;
                policy.cached_latest.clear();
                policy.last_checked_at = None;
            }
        }
        if let Some(iv) = req.check_interval_minutes {
            policy.check_interval_minutes = iv.clamp(15, 1440);
        }
        if let (Some(cid), Some(c_en)) = (req.component_id, req.component_auto_upgrade) {
            let canonical = normalize_component_id(&cid);
            if !canonical.is_empty() {
                policy.component_auto_upgrade.insert(canonical, c_en);
            }
        }
    })?;
    let components = assemble_component_cards_async(policy.clone()).await;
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
    let (policy, check_errors) = refresh_latest_releases(&base).await;
    let components = assemble_component_cards_async(policy.clone()).await;
    Ok(Json(json!({
        "ok": check_errors.is_empty(),
        "check_errors": check_errors,
        "policy": policy,
        "components": components,
    })))
}

#[derive(Deserialize)]
pub(crate) struct UpgradeComponentRequest {
    pub component_id: String,
}

#[derive(Debug, Clone)]
struct UpgradeOutcome {
    executed: bool,
    upgraded: bool,
    previous_version: Option<String>,
    installed_version: Option<String>,
    latest_version: Option<String>,
    restart_required: bool,
    error: Option<String>,
    message: String,
}

struct CmdRun {
    success: bool,
    stdout: Vec<u8>,
    stderr: Vec<u8>,
    spawn_error: Option<String>,
}

fn run_cli_command(bin: &FsPath, args: &[&str]) -> CmdRun {
    let mut cmd = Command::new(bin);
    cmd.args(args);
    match run_command_with_timeout(&mut cmd, CLI_UPGRADE_TIMEOUT) {
        Ok(out) => CmdRun {
            success: out.status.success(),
            stdout: out.stdout,
            stderr: out.stderr,
            spawn_error: None,
        },
        Err(e) => CmdRun {
            success: false,
            stdout: Vec::new(),
            stderr: Vec::new(),
            spawn_error: Some(format!("failed to execute {}: {e}", bin.display())),
        },
    }
}

fn truncate_summary(raw: &str, max_chars: usize) -> String {
    let compact = raw.trim();
    if compact.chars().count() <= max_chars {
        compact.to_string()
    } else {
        let mut s: String = compact.chars().take(max_chars).collect();
        s.push_str("...");
        s
    }
}

fn summarize_cmd_run(run: &CmdRun) -> String {
    if let Some(err) = &run.spawn_error {
        return err.clone();
    }
    if let Some(val) = parse_json_output(&run.stdout) {
        if let Some(msg) = val
            .get("message")
            .or_else(|| val.get("error"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return truncate_summary(msg, 400);
        }
        if let Some(status) = val.get("status").and_then(Value::as_str) {
            if let Some(ver) = val
                .get("version")
                .or_else(|| val.get("target_version"))
                .and_then(Value::as_str)
            {
                return format!("{status} (v{})", ver.trim_start_matches('v'));
            }
            return status.to_string();
        }
    }
    let out = String::from_utf8_lossy(&run.stdout).trim().to_string();
    if !out.is_empty() {
        return truncate_summary(&out, 400);
    }
    let err = String::from_utf8_lossy(&run.stderr).trim().to_string();
    truncate_summary(&err, 400)
}

fn cmd_json_indicates_staged(run: &CmdRun) -> bool {
    let Some(val) = parse_json_output(&run.stdout) else {
        return false;
    };
    if val.get("staged").and_then(Value::as_bool).unwrap_or(false)
        || val
            .get("restart_required")
            .and_then(Value::as_bool)
            .unwrap_or(false)
    {
        return true;
    }
    matches!(
        val.get("status")
            .or_else(|| val.get("action"))
            .and_then(Value::as_str)
            .map(|s| s.to_ascii_lowercase())
            .as_deref(),
        Some("staged" | "staged_for_next_launch")
    )
}

fn version_upgraded(prev: Option<&str>, next: Option<&str>) -> bool {
    match (prev, next) {
        (None, Some(_)) => true,
        (Some(_), Some(_)) => compare_semver_newer(prev, next),
        _ => false,
    }
}

fn upgrade_dcc_cua_blocking(latest_version: Option<String>) -> UpgradeOutcome {
    let dirs = binary_search_dirs();
    let dccmcp_bin = find_preferred_dccmcp_binary();
    let previous = probe_dcc_cua_binary(&dirs, dccmcp_bin.as_deref()).version;

    let mut notes = Vec::new();
    let mut step1_ok = false;

    if let Some(cli) = dccmcp_bin.as_deref() {
        let run = run_cli_command(
            cli,
            &[
                "--no-update-maintenance",
                "--output",
                "json",
                "components",
                "ensure",
                "dcc-cua",
                "--yes",
            ],
        );
        step1_ok = run.success;
        let detail = summarize_cmd_run(&run);
        if !detail.is_empty() {
            notes.push(format!("dccmcp ensure: {detail}"));
        }
    } else {
        notes.push("dccmcp binary not found; trying direct dcc-cua updater".to_string());
    }

    let dirs_after_step1 = binary_search_dirs();
    let after_step1 = probe_dcc_cua_binary(&dirs_after_step1, dccmcp_bin.as_deref());
    let needs_fallback = !step1_ok
        || after_step1.version.is_none()
        || compare_semver_newer(after_step1.version.as_deref(), latest_version.as_deref());

    let mut step2_ok = false;
    let mut step2_attempted = false;
    if needs_fallback {
        let cua_bin = after_step1.path.clone().or_else(|| {
            find_highest_semver_binary(&dirs_after_step1, DCC_CUA_BIN_CANDIDATES, &["--version"])
                .path
        });
        if let Some(bin) = cua_bin.as_deref() {
            step2_attempted = true;
            let run = run_cli_command(bin, &["update", "apply"]);
            if run.success {
                step2_ok = true;
                let detail = summarize_cmd_run(&run);
                if !detail.is_empty() {
                    notes.push(format!("dcc-cua update apply: {detail}"));
                }
            } else {
                let first_detail = summarize_cmd_run(&run);
                let run_flag = run_cli_command(bin, &["update", "--apply"]);
                step2_ok = run_flag.success;
                let detail = summarize_cmd_run(&run_flag);
                if step2_ok {
                    if !detail.is_empty() {
                        notes.push(format!("dcc-cua update --apply: {detail}"));
                    }
                } else {
                    notes.push(format!(
                        "dcc-cua direct update failed: {}",
                        if !detail.is_empty() {
                            detail
                        } else {
                            first_detail
                        }
                    ));
                }
            }
        } else {
            notes.push("dcc-cua binary not found for direct fallback update".to_string());
        }
    }

    let dirs_final = binary_search_dirs();
    let final_probe = probe_dcc_cua_binary(&dirs_final, dccmcp_bin.as_deref());
    let installed = final_probe.version;
    let upgraded = version_upgraded(previous.as_deref(), installed.as_deref());
    let still_outdated = compare_semver_newer(installed.as_deref(), latest_version.as_deref());

    let executed = if upgraded {
        true
    } else if step2_attempted {
        step2_ok || (step1_ok && !still_outdated && installed.is_some())
    } else {
        step1_ok && installed.is_some() && !still_outdated
    };

    let summary = notes.join("; ");
    let (error, message) = if executed {
        let msg = if upgraded {
            format!(
                "Upgraded dcc-cua from {} to v{}",
                previous
                    .as_deref()
                    .map(|v| format!("v{v}"))
                    .unwrap_or_else(|| "not installed".to_string()),
                installed.as_deref().unwrap_or("unknown")
            )
        } else if let Some(ver) = installed.as_deref() {
            format!("dcc-cua is up to date (v{ver})")
        } else {
            summary
        };
        (None, msg)
    } else {
        let err = if !summary.is_empty() {
            summary
        } else {
            "Failed to upgrade dcc-cua: neither dccmcp nor dcc-cua updater succeeded".to_string()
        };
        (Some(err.clone()), err)
    };

    UpgradeOutcome {
        executed,
        upgraded,
        previous_version: previous,
        installed_version: installed,
        latest_version,
        restart_required: false,
        error,
        message,
    }
}

fn upgrade_agent_buddy_blocking(latest_version: Option<String>) -> UpgradeOutcome {
    let dirs = binary_search_dirs();
    let dccmcp_bin = find_preferred_dccmcp_binary();
    let previous = probe_agent_buddy_binary(&dirs, dccmcp_bin.as_deref()).version;

    let mut notes = Vec::new();
    let mut step1_ok = false;

    if let Some(cli) = dccmcp_bin.as_deref() {
        // Official v0.3.5+ canonical dccmcp component name is `dcc-buddy`.
        let run = run_cli_command(
            cli,
            &[
                "--no-update-maintenance",
                "--output",
                "json",
                "components",
                "ensure",
                "dcc-buddy",
                "--yes",
            ],
        );
        step1_ok = run.success;
        let detail = summarize_cmd_run(&run);
        if !detail.is_empty() {
            notes.push(format!("dccmcp ensure dcc-buddy: {detail}"));
        }
    } else {
        notes.push("dccmcp binary not found; trying direct agent-buddy-daemon updater".to_string());
    }

    let dirs_after_step1 = binary_search_dirs();
    let after_step1 = probe_agent_buddy_binary(&dirs_after_step1, dccmcp_bin.as_deref());
    let needs_fallback = !step1_ok
        || after_step1.version.is_none()
        || compare_semver_newer(after_step1.version.as_deref(), latest_version.as_deref());

    let mut step2_ok = false;
    let mut step2_attempted = false;
    if needs_fallback {
        let buddy_bin = after_step1.path.clone().or_else(|| {
            find_highest_semver_binary(
                &dirs_after_step1,
                AGENT_BUDDY_BIN_CANDIDATES,
                &["--version"],
            )
            .path
        });
        if let Some(bin) = buddy_bin.as_deref() {
            step2_attempted = true;
            let run = run_cli_command(bin, &["update", "apply", "--json"]);
            step2_ok = run.success;
            let detail = summarize_cmd_run(&run);
            if !detail.is_empty() {
                notes.push(format!("agent-buddy-daemon update apply: {detail}"));
            } else if !step2_ok {
                notes.push("agent-buddy-daemon update apply exited with an error".to_string());
            }
        } else {
            notes
                .push("agent-buddy-daemon binary not found for direct fallback update".to_string());
        }
    }

    let dirs_final = binary_search_dirs();
    let final_probe = probe_agent_buddy_binary(&dirs_final, dccmcp_bin.as_deref());
    let installed = final_probe.version;
    let upgraded = version_upgraded(previous.as_deref(), installed.as_deref());
    let still_outdated = compare_semver_newer(installed.as_deref(), latest_version.as_deref());

    let executed = if upgraded {
        true
    } else if step2_attempted {
        step2_ok || (step1_ok && !still_outdated && installed.is_some())
    } else {
        step1_ok && installed.is_some() && !still_outdated
    };

    let summary = notes.join("; ");
    let (error, message) = if executed {
        let msg = if upgraded {
            format!(
                "Upgraded agent-buddy from {} to v{}",
                previous
                    .as_deref()
                    .map(|v| format!("v{v}"))
                    .unwrap_or_else(|| "not installed".to_string()),
                installed.as_deref().unwrap_or("unknown")
            )
        } else if let Some(ver) = installed.as_deref() {
            format!("agent-buddy is up to date (v{ver})")
        } else {
            summary
        };
        (None, msg)
    } else {
        let err = if !summary.is_empty() {
            summary
        } else {
            "Failed to upgrade agent-buddy: neither dccmcp nor agent-buddy-daemon updater succeeded"
                .to_string()
        };
        (Some(err.clone()), err)
    };

    UpgradeOutcome {
        executed,
        upgraded,
        previous_version: previous,
        installed_version: installed,
        latest_version,
        restart_required: upgraded,
        error,
        message,
    }
}

fn upgrade_dcc_mcp_blocking(latest_version: Option<String>) -> UpgradeOutcome {
    let dirs = binary_search_dirs();
    let previous = probe_dcc_mcp_binary(&dirs).version;
    let Some(cli) = find_preferred_dccmcp_binary() else {
        let err = "dccmcp binary not found in user dcc-mcp bin directory or PATH".to_string();
        return UpgradeOutcome {
            executed: false,
            upgraded: false,
            previous_version: previous.clone(),
            installed_version: previous,
            latest_version,
            restart_required: false,
            error: Some(err.clone()),
            message: err,
        };
    };

    let run = run_cli_command(
        &cli,
        &[
            "--no-update-maintenance",
            "--output",
            "json",
            "update",
            "apply",
            "--yes",
        ],
    );
    let staged = cmd_json_indicates_staged(&run);
    let detail = summarize_cmd_run(&run);

    let dirs_after = binary_search_dirs();
    let installed = probe_dcc_mcp_binary(&dirs_after).version;
    let upgraded =
        version_upgraded(previous.as_deref(), installed.as_deref()) || (run.success && staged);

    if !run.success {
        let err = if detail.is_empty() {
            format!("dccmcp update apply failed for {}", cli.display())
        } else {
            format!("dccmcp update apply failed: {detail}")
        };
        return UpgradeOutcome {
            executed: false,
            upgraded: false,
            previous_version: previous,
            installed_version: installed,
            latest_version,
            restart_required: false,
            error: Some(err.clone()),
            message: err,
        };
    }

    let message = if upgraded && staged && installed == previous {
        format!(
            "Staged dccmcp update for next launch{}",
            if detail.is_empty() {
                String::new()
            } else {
                format!(" ({detail})")
            }
        )
    } else if upgraded {
        format!(
            "Upgraded dcc-mcp from {} to v{}",
            previous
                .as_deref()
                .map(|v| format!("v{v}"))
                .unwrap_or_else(|| "not installed".to_string()),
            installed.as_deref().unwrap_or("unknown")
        )
    } else if let Some(ver) = installed.as_deref() {
        format!("dcc-mcp is up to date (v{ver})")
    } else if !detail.is_empty() {
        detail
    } else {
        "dccmcp update apply completed".to_string()
    };

    UpgradeOutcome {
        executed: true,
        upgraded,
        previous_version: previous,
        installed_version: installed,
        latest_version,
        restart_required: staged,
        error: None,
        message,
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum CuemeshUpgradeTarget {
    StandaloneCurrent(PathBuf),
    StandaloneUserBin(PathBuf),
}

impl CuemeshUpgradeTarget {
    fn path(&self) -> &FsPath {
        match self {
            Self::StandaloneCurrent(p) | Self::StandaloneUserBin(p) => p.as_path(),
        }
    }
}

fn is_standalone_cuemesh_exe(exe: &FsPath) -> bool {
    exe.file_stem()
        .and_then(|s| s.to_str())
        .is_some_and(|stem| stem.eq_ignore_ascii_case("cuemesh"))
}

fn resolve_cuemesh_upgrade_target(
    current_exe: Option<&FsPath>,
    user_bin_dirs: &[PathBuf],
) -> Result<CuemeshUpgradeTarget, String> {
    if let Some(exe) = current_exe {
        if is_standalone_cuemesh_exe(exe) {
            return Ok(CuemeshUpgradeTarget::StandaloneCurrent(exe.to_path_buf()));
        }
    }
    let standalone_in_user_bin = find_all_binaries_in_dirs(user_bin_dirs, &["cuemesh"]);
    if let Some(path) = standalone_in_user_bin.into_iter().next() {
        return Ok(CuemeshUpgradeTarget::StandaloneUserBin(path));
    }
    let host_label = current_exe
        .and_then(|p| p.file_name())
        .and_then(|s| s.to_str())
        .unwrap_or("host process");
    Err(format!(
        "CueMesh is running embedded inside '{host_label}'; self-swap cannot replace the host executable, and no standalone cuemesh binary was found in the user dcc-mcp bin directory. Update via the host application updater or install a standalone cuemesh binary."
    ))
}

fn cuemesh_platform_archive_name(tag: &str) -> Result<String, String> {
    if tag.is_empty() || tag.contains('/') || tag.contains('\\') || tag.contains("..") {
        return Err(format!("invalid cuemesh release tag '{tag}'"));
    }
    let suffix = if cfg!(all(target_os = "windows", target_arch = "x86_64")) {
        "windows-x86_64.zip"
    } else if cfg!(all(target_os = "macos", target_arch = "aarch64")) {
        "macos-aarch64.tar.gz"
    } else if cfg!(all(target_os = "linux", target_arch = "x86_64")) {
        "linux-x86_64.tar.gz"
    } else {
        return Err(format!(
            "no official cuemesh release archive is published for {}-{}",
            std::env::consts::OS,
            std::env::consts::ARCH
        ));
    };
    Ok(format!("cuemesh-{tag}-{suffix}"))
}

fn valid_sha256_hex(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit())
}

fn parse_sha256_file(content: &str, expected_filename: &str) -> Result<String, String> {
    let line = content
        .lines()
        .map(str::trim)
        .find(|l| !l.is_empty())
        .ok_or_else(|| "empty .sha256 checksum file".to_string())?;
    let mut parts = line.split_whitespace();
    let digest = parts
        .next()
        .ok_or_else(|| "missing digest in .sha256 checksum file".to_string())?;
    if !valid_sha256_hex(digest) {
        return Err(format!(
            "invalid SHA-256 digest in .sha256 file: '{digest}'"
        ));
    }
    if let Some(file_tok) = parts.next() {
        let normalized_name = file_tok.trim_start_matches('*');
        if normalized_name != expected_filename {
            return Err(format!(
                ".sha256 filename mismatch: expected '{expected_filename}', found '{normalized_name}'"
            ));
        }
    }
    Ok(digest.to_ascii_lowercase())
}

fn sha256_bytes(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hex::encode(hasher.finalize())
}

fn sha256_file(path: &FsPath) -> io::Result<String> {
    let mut file = File::open(path)?;
    let mut hasher = Sha256::new();
    io::copy(&mut file, &mut hasher)?;
    Ok(hex::encode(hasher.finalize()))
}

fn extract_cuemesh_archive(archive: &FsPath, dest_dir: &FsPath) -> Result<PathBuf, String> {
    fs::create_dir_all(dest_dir)
        .map_err(|e| format!("failed to create extraction directory: {e}"))?;
    let is_zip = archive
        .extension()
        .and_then(|s| s.to_str())
        .is_some_and(|ext| ext.eq_ignore_ascii_case("zip"));

    if is_zip {
        let mut tar_cmd = Command::new("tar");
        tar_cmd.arg("-xf").arg(archive).arg("-C").arg(dest_dir);
        let tar_ok = run_command_with_timeout(&mut tar_cmd, CLI_UPGRADE_TIMEOUT)
            .map(|o| o.status.success())
            .unwrap_or(false);

        if !tar_ok {
            #[cfg(windows)]
            {
                let mut ps = Command::new("powershell.exe");
                ps.args([
                    "-NoLogo",
                    "-NoProfile",
                    "-NonInteractive",
                    "-ExecutionPolicy",
                    "Bypass",
                    "-Command",
                    "Expand-Archive -LiteralPath $env:CUEMESH_ARCHIVE -DestinationPath $env:CUEMESH_DEST -Force",
                ])
                .env("CUEMESH_ARCHIVE", archive)
                .env("CUEMESH_DEST", dest_dir);
                let out = run_command_with_timeout(&mut ps, CLI_UPGRADE_TIMEOUT)
                    .map_err(|e| format!("failed to unpack zip archive: {e}"))?;
                if !out.status.success() {
                    let stderr = String::from_utf8_lossy(&out.stderr);
                    return Err(format!(
                        "failed to unpack zip archive: {}",
                        truncate_summary(&stderr, 300)
                    ));
                }
            }
            #[cfg(not(windows))]
            {
                let mut unzip = Command::new("unzip");
                unzip
                    .arg("-q")
                    .arg("-o")
                    .arg(archive)
                    .arg("-d")
                    .arg(dest_dir);
                let out = run_command_with_timeout(&mut unzip, CLI_UPGRADE_TIMEOUT)
                    .map_err(|e| format!("failed to unpack zip archive: {e}"))?;
                if !out.status.success() {
                    let stderr = String::from_utf8_lossy(&out.stderr);
                    return Err(format!(
                        "failed to unpack zip archive: {}",
                        truncate_summary(&stderr, 300)
                    ));
                }
            }
        }
    } else {
        let mut tar_cmd = Command::new("tar");
        tar_cmd.arg("-xzf").arg(archive).arg("-C").arg(dest_dir);
        let out = run_command_with_timeout(&mut tar_cmd, CLI_UPGRADE_TIMEOUT)
            .map_err(|e| format!("failed to unpack tar.gz archive: {e}"))?;
        if !out.status.success() {
            let stderr = String::from_utf8_lossy(&out.stderr);
            return Err(format!(
                "failed to unpack tar.gz archive: {}",
                truncate_summary(&stderr, 300)
            ));
        }
    }

    let bin_name = if cfg!(windows) {
        "cuemesh.exe"
    } else {
        "cuemesh"
    };
    let extracted_bin = dest_dir.join(bin_name);
    let meta = fs::symlink_metadata(&extracted_bin).map_err(|e| {
        format!(
            "release archive did not contain expected binary '{}': {e}",
            bin_name
        )
    })?;
    if !meta.file_type().is_file() {
        return Err(format!(
            "extracted '{}' is not a regular file (symlinks are rejected)",
            bin_name
        ));
    }

    // If the archive includes release.json, verify the extracted binary digest against it too.
    let manifest_path = dest_dir.join("release.json");
    if let Ok(manifest_meta) = fs::symlink_metadata(&manifest_path) {
        if manifest_meta.file_type().is_file() {
            if let Ok(raw) = fs::read(&manifest_path) {
                if let Ok(val) = serde_json::from_slice::<Value>(&raw) {
                    if let Some(expected_bin_sha) = val.get("sha256").and_then(Value::as_str) {
                        if !valid_sha256_hex(expected_bin_sha) {
                            return Err(
                                "release.json contains an invalid sha256 digest".to_string()
                            );
                        }
                        let actual_bin_sha = sha256_file(&extracted_bin)
                            .map_err(|e| format!("failed to hash extracted binary: {e}"))?;
                        if !actual_bin_sha.eq_ignore_ascii_case(expected_bin_sha) {
                            return Err(format!(
                                "extracted binary SHA-256 mismatch against release.json: expected {}, got {}",
                                expected_bin_sha.to_ascii_lowercase(),
                                actual_bin_sha
                            ));
                        }
                    }
                }
            }
        }
    }

    Ok(extracted_bin)
}

fn atomic_swap_binary(
    source_bin: &FsPath,
    target_path: &FsPath,
    expected_sha256: &str,
    probe_version: bool,
) -> Result<Option<String>, String> {
    if !valid_sha256_hex(expected_sha256) {
        return Err("invalid expected SHA-256 digest for atomic swap".to_string());
    }
    let parent = target_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .ok_or_else(|| {
            format!(
                "target path '{}' has no parent directory",
                target_path.display()
            )
        })?;
    fs::create_dir_all(parent).map_err(|e| {
        format!(
            "failed to ensure target directory '{}': {e}",
            parent.display()
        )
    })?;

    let mut staged = tempfile::Builder::new()
        .prefix(".cuemesh-upgrade-")
        .suffix(std::env::consts::EXE_SUFFIX)
        .tempfile_in(parent)
        .map_err(|e| {
            format!(
                "failed to create staged file in '{}': {e}",
                parent.display()
            )
        })?;

    {
        let mut src =
            File::open(source_bin).map_err(|e| format!("failed to open extracted binary: {e}"))?;
        io::copy(&mut src, &mut staged)
            .map_err(|e| format!("failed to stage extracted binary: {e}"))?;
        staged
            .as_file()
            .sync_all()
            .map_err(|e| format!("failed to sync staged binary: {e}"))?;
    }

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        staged
            .as_file()
            .set_permissions(fs::Permissions::from_mode(0o755))
            .map_err(|e| format!("failed to set executable permissions: {e}"))?;
    }

    let (_, staged_path) = staged
        .keep()
        .map_err(|e| format!("failed to persist staged binary: {}", e.error))?;

    let verify_and_swap = || -> Result<Option<String>, String> {
        let actual_sha =
            sha256_file(&staged_path).map_err(|e| format!("failed to hash staged binary: {e}"))?;
        if !actual_sha.eq_ignore_ascii_case(expected_sha256) {
            return Err(format!(
                "staged binary SHA-256 mismatch: expected {}, got {}",
                expected_sha256.to_ascii_lowercase(),
                actual_sha
            ));
        }

        let verified_ver = if probe_version {
            let ver = probe_cli_version(&staged_path, &["--version"]).ok_or_else(|| {
                "staged cuemesh binary failed `--version` smoke check; aborting swap".to_string()
            })?;
            Some(ver)
        } else {
            None
        };

        #[cfg(unix)]
        {
            // POSIX rename(2) atomically replaces target_path in a single syscall with zero gap,
            // even while an older instance of the binary is currently running.
            fs::rename(&staged_path, target_path).map_err(|err| {
                format!(
                    "failed to atomically replace '{}': {err}",
                    target_path.display()
                )
            })?;
        }

        #[cfg(windows)]
        {
            // Windows does not permit replacing a running `.exe` in place, but allows renaming it
            // aside on the same volume before moving the verified staged binary into position.
            let mut backup_path = PathBuf::from(format!("{}.old", target_path.display()));
            if backup_path.exists() && fs::remove_file(&backup_path).is_err() {
                let ts = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map(|d| d.as_millis())
                    .unwrap_or(0);
                backup_path = PathBuf::from(format!(
                    "{}.old.{}.{}",
                    target_path.display(),
                    std::process::id(),
                    ts
                ));
            }

            let backed_up = if target_path.exists() {
                fs::rename(target_path, &backup_path).map_err(|e| {
                    format!(
                        "failed to move active binary '{}' aside to '{}': {e}",
                        target_path.display(),
                        backup_path.display()
                    )
                })?;
                true
            } else {
                false
            };

            if let Err(err) = fs::rename(&staged_path, target_path) {
                if backed_up {
                    let _ = fs::rename(&backup_path, target_path);
                }
                return Err(format!(
                    "failed to swap staged binary into '{}': {err}",
                    target_path.display()
                ));
            }

            if backed_up {
                // On Windows a running binary renamed to `.old` stays locked until exit; ignore cleanup error.
                let _ = fs::remove_file(&backup_path);
            }
        }

        Ok(verified_ver)
    };

    let result = verify_and_swap();
    if result.is_err() {
        let _ = fs::remove_file(&staged_path);
    }
    result
}

async fn read_response_capped(
    mut resp: reqwest::Response,
    max_bytes: usize,
    label: &str,
) -> Result<Vec<u8>, String> {
    if let Some(len) = resp.content_length() {
        if len > max_bytes as u64 {
            return Err(format!(
                "{label} exceeds safety size limit ({len} bytes > {max_bytes} bytes)"
            ));
        }
    }
    let mut buf = Vec::new();
    while let Some(chunk) = resp
        .chunk()
        .await
        .map_err(|e| format!("failed to read {label} stream: {e}"))?
    {
        if buf.len().saturating_add(chunk.len()) > max_bytes {
            return Err(format!(
                "{label} exceeds safety size limit ({max_bytes} bytes)"
            ));
        }
        buf.extend_from_slice(&chunk);
    }
    Ok(buf)
}

async fn upgrade_cuemesh(
    channel: &str,
    cached_latest: Option<String>,
) -> (UpgradeOutcome, Option<String>) {
    let current_exe = std::env::current_exe().ok();
    let user_bins = user_dcc_mcp_bin_dirs();
    let target = match resolve_cuemesh_upgrade_target(current_exe.as_deref(), &user_bins) {
        Ok(t) => t,
        Err(err) => {
            return (
                UpgradeOutcome {
                    executed: false,
                    upgraded: false,
                    previous_version: Some(env!("CARGO_PKG_VERSION").to_string()),
                    installed_version: Some(env!("CARGO_PKG_VERSION").to_string()),
                    latest_version: cached_latest,
                    restart_required: false,
                    error: Some(err.clone()),
                    message: err,
                },
                None,
            );
        }
    };

    let target_for_probe = target.clone();
    let previous = tokio::task::spawn_blocking(move || match &target_for_probe {
        CuemeshUpgradeTarget::StandaloneCurrent(_) => Some(env!("CARGO_PKG_VERSION").to_string()),
        CuemeshUpgradeTarget::StandaloneUserBin(path) => probe_cli_version(path, &["--version"])
            .or_else(|| Some(env!("CARGO_PKG_VERSION").to_string())),
    })
    .await
    .ok()
    .flatten();

    let rel = match fetch_single_component_release("cuemesh", channel).await {
        Ok(r) => r,
        Err(err) => {
            return (
                UpgradeOutcome {
                    executed: false,
                    upgraded: false,
                    previous_version: previous.clone(),
                    installed_version: previous,
                    latest_version: cached_latest,
                    restart_required: false,
                    error: Some(err.clone()),
                    message: err,
                },
                None,
            );
        }
    };
    let refreshed_ver = Some(rel.version.clone());

    if !compare_semver_newer(previous.as_deref(), Some(&rel.version)) {
        let current_ver = previous.clone().unwrap_or_else(|| rel.version.clone());
        return (
            UpgradeOutcome {
                executed: true,
                upgraded: false,
                previous_version: previous.clone(),
                installed_version: previous,
                latest_version: Some(rel.version),
                restart_required: false,
                error: None,
                message: format!("cuemesh is already up to date (v{current_ver})"),
            },
            refreshed_ver,
        );
    }

    let asset_name = match cuemesh_platform_archive_name(&rel.tag) {
        Ok(name) => name,
        Err(err) => {
            return (
                UpgradeOutcome {
                    executed: false,
                    upgraded: false,
                    previous_version: previous.clone(),
                    installed_version: previous,
                    latest_version: Some(rel.version),
                    restart_required: false,
                    error: Some(err.clone()),
                    message: err,
                },
                refreshed_ver,
            );
        }
    };

    let archive_url = format!(
        "https://github.com/dcc-mcp/cuemesh/releases/download/{}/{}",
        rel.tag, asset_name
    );
    let sha_url = format!("{archive_url}.sha256");

    let client = match build_api_client(RELEASE_DOWNLOAD_TIMEOUT_SECS) {
        Ok(c) => c,
        Err(err) => {
            return (
                UpgradeOutcome {
                    executed: false,
                    upgraded: false,
                    previous_version: previous.clone(),
                    installed_version: previous,
                    latest_version: Some(rel.version),
                    restart_required: false,
                    error: Some(err.clone()),
                    message: err,
                },
                refreshed_ver,
            );
        }
    };

    let token = github_auth_token();
    let download_result: Result<(String, Vec<u8>), String> = async {
        let mut sha_req = client.get(&sha_url);
        if let Some(tok) = token.as_deref() {
            sha_req = sha_req.bearer_auth(tok);
        }
        let sha_resp = sha_req
            .send()
            .await
            .map_err(|e| format!("failed to download cuemesh checksum '{sha_url}': {e}"))?;
        if !sha_resp.status().is_success() {
            return Err(format!(
                "cuemesh checksum download failed with HTTP {} ({sha_url})",
                sha_resp.status()
            ));
        }
        let sha_bytes =
            read_response_capped(sha_resp, MAX_CHECKSUM_FILE_BYTES, "cuemesh checksum file")
                .await?;
        let sha_text = String::from_utf8(sha_bytes)
            .map_err(|e| format!("cuemesh checksum response is not valid UTF-8: {e}"))?;
        let expected_sha = parse_sha256_file(&sha_text, &asset_name)?;

        let mut arc_req = client.get(&archive_url);
        if let Some(tok) = token.as_deref() {
            arc_req = arc_req.bearer_auth(tok);
        }
        let arc_resp = arc_req
            .send()
            .await
            .map_err(|e| format!("failed to download cuemesh release archive '{archive_url}': {e}"))?;
        if !arc_resp.status().is_success() {
            return Err(format!(
                "cuemesh release archive download failed with HTTP {} ({archive_url})",
                arc_resp.status()
            ));
        }
        let bytes = read_response_capped(
            arc_resp,
            MAX_RELEASE_ARCHIVE_BYTES,
            "cuemesh release archive",
        )
        .await?;
        let actual_sha = sha256_bytes(&bytes);
        if !actual_sha.eq_ignore_ascii_case(&expected_sha) {
            return Err(format!(
                "cuemesh archive SHA-256 mismatch for '{asset_name}': expected {expected_sha}, got {actual_sha}"
            ));
        }
        Ok((expected_sha, bytes))
    }
    .await;

    let (_verified_archive_sha, archive_bytes) = match download_result {
        Ok(ok) => ok,
        Err(err) => {
            return (
                UpgradeOutcome {
                    executed: false,
                    upgraded: false,
                    previous_version: previous.clone(),
                    installed_version: previous,
                    latest_version: Some(rel.version),
                    restart_required: false,
                    error: Some(err.clone()),
                    message: err,
                },
                refreshed_ver,
            );
        }
    };

    let target_path = target.path().to_path_buf();
    let asset_name_owned = asset_name.clone();
    let swap_result = tokio::task::spawn_blocking(move || -> Result<Option<String>, String> {
        let tmp = tempfile::Builder::new()
            .prefix("cuemesh-release-")
            .tempdir()
            .map_err(|e| format!("failed to create temporary directory: {e}"))?;
        let archive_path = tmp.path().join(&asset_name_owned);
        fs::write(&archive_path, &archive_bytes)
            .map_err(|e| format!("failed to write downloaded archive: {e}"))?;
        let extract_dir = tmp.path().join("extracted");
        let extracted_bin = extract_cuemesh_archive(&archive_path, &extract_dir)?;
        let bin_sha = sha256_file(&extracted_bin)
            .map_err(|e| format!("failed to hash extracted binary: {e}"))?;
        atomic_swap_binary(&extracted_bin, &target_path, &bin_sha, true)
    })
    .await
    .map_err(|e| format!("cuemesh upgrade task failed: {e}"))
    .and_then(|res| res);

    let outcome = match swap_result {
        Ok(swapped_ver) => {
            let new_ver = swapped_ver.or_else(|| Some(rel.version.clone()));
            let restart_note = match target {
                CuemeshUpgradeTarget::StandaloneCurrent(_) => {
                    "Restart CueMesh to run the updated binary."
                }
                CuemeshUpgradeTarget::StandaloneUserBin(_) => {
                    "Standalone cuemesh binary upgraded; restart any running cuemesh daemon to pick it up."
                }
            };
            UpgradeOutcome {
                executed: true,
                upgraded: true,
                previous_version: previous.clone(),
                installed_version: new_ver.clone(),
                latest_version: Some(rel.version),
                restart_required: true,
                error: None,
                message: format!(
                    "Upgraded cuemesh at {} from {} to v{}. {}",
                    target.path().display(),
                    previous
                        .as_deref()
                        .map(|v| format!("v{v}"))
                        .unwrap_or_else(|| "unknown".to_string()),
                    new_ver.as_deref().unwrap_or("unknown"),
                    restart_note
                ),
            }
        }
        Err(err) => UpgradeOutcome {
            executed: false,
            upgraded: false,
            previous_version: previous.clone(),
            installed_version: previous,
            latest_version: Some(rel.version),
            restart_required: false,
            error: Some(err.clone()),
            message: err,
        },
    };
    (outcome, refreshed_ver)
}

pub(crate) async fn trigger_ecosystem_upgrade(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    Json(req): Json<UpgradeComponentRequest>,
) -> Result<Json<Value>, ServerError> {
    crate::accounts::require_owner(&principal)?;
    let base = personal_base_dir(&state);
    let initial_policy = load_update_policy(&base);
    let initial_channel = initial_policy.channel.clone();
    let canonical_id = normalize_component_id(&req.component_id);

    // Ensure latest_version is populated when possible for CLI-driven upgrades so
    // fallback checks can tell whether `dccmcp components ensure` left an older version.
    let mut refreshed_latest: Option<String> = None;
    let mut cached_latest = initial_policy.cached_latest.get(&canonical_id).cloned();
    if matches!(canonical_id.as_str(), "dcc-cua" | "agent-buddy" | "dcc-mcp")
        && cached_latest.is_none()
    {
        if let Ok(rel) = fetch_single_component_release(&canonical_id, &initial_channel).await {
            cached_latest = Some(rel.version.clone());
            refreshed_latest = Some(rel.version);
        }
    }

    let latest_for_task = cached_latest.clone();
    let outcome = match canonical_id.as_str() {
        "dcc-cua" => tokio::task::spawn_blocking(move || upgrade_dcc_cua_blocking(latest_for_task))
            .await
            .unwrap_or_else(|e| UpgradeOutcome {
                executed: false,
                upgraded: false,
                previous_version: None,
                installed_version: None,
                latest_version: cached_latest.clone(),
                restart_required: false,
                error: Some(format!("dcc-cua upgrade task panicked: {e}")),
                message: format!("dcc-cua upgrade task panicked: {e}"),
            }),
        "agent-buddy" => {
            tokio::task::spawn_blocking(move || upgrade_agent_buddy_blocking(latest_for_task))
                .await
                .unwrap_or_else(|e| UpgradeOutcome {
                    executed: false,
                    upgraded: false,
                    previous_version: None,
                    installed_version: None,
                    latest_version: cached_latest.clone(),
                    restart_required: false,
                    error: Some(format!("agent-buddy upgrade task panicked: {e}")),
                    message: format!("agent-buddy upgrade task panicked: {e}"),
                })
        }
        "dcc-mcp" => tokio::task::spawn_blocking(move || upgrade_dcc_mcp_blocking(latest_for_task))
            .await
            .unwrap_or_else(|e| UpgradeOutcome {
                executed: false,
                upgraded: false,
                previous_version: None,
                installed_version: None,
                latest_version: cached_latest.clone(),
                restart_required: false,
                error: Some(format!("dcc-mcp upgrade task panicked: {e}")),
                message: format!("dcc-mcp upgrade task panicked: {e}"),
            }),
        "cuemesh" => {
            let (out, new_latest) = upgrade_cuemesh(&initial_channel, cached_latest.clone()).await;
            if let Some(ver) = new_latest {
                refreshed_latest = Some(ver);
            }
            out
        }
        "dcc-mcp-desktop" => {
            let desktop_ver = std::env::var("DCC_MCP_DESKTOP_VERSION")
                .ok()
                .map(|s| s.trim().trim_start_matches('v').to_string())
                .filter(|s| !s.is_empty());
            let msg = "Desktop app upgrades are managed by the Tauri desktop updater and cannot be triggered from the CueMesh ecosystem endpoint.".to_string();
            UpgradeOutcome {
                executed: false,
                upgraded: false,
                previous_version: desktop_ver.clone(),
                installed_version: desktop_ver,
                latest_version: cached_latest,
                restart_required: false,
                error: Some(msg.clone()),
                message: msg,
            }
        }
        _ => {
            let msg = format!("Unknown ecosystem component: '{canonical_id}'");
            UpgradeOutcome {
                executed: false,
                upgraded: false,
                previous_version: None,
                installed_version: None,
                latest_version: None,
                restart_required: false,
                error: Some(msg.clone()),
                message: msg,
            }
        }
    };

    let policy = commit_upgrade_policy_update(
        &base,
        &initial_channel,
        outcome.executed,
        refreshed_latest
            .as_deref()
            .map(|ver| (canonical_id.as_str(), ver)),
    );
    let components = assemble_component_cards_async(policy.clone()).await;

    Ok(Json(json!({
        "ok": outcome.executed,
        "component_id": canonical_id,
        "executed": outcome.executed,
        "upgraded": outcome.upgraded,
        "previous_version": outcome.previous_version,
        "installed_version": outcome.installed_version,
        "latest_version": outcome.latest_version,
        "restart_required": outcome.restart_required,
        "error": outcome.error,
        "message": outcome.message,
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

    let cli_probe =
        find_highest_semver_binary(&binary_search_dirs(), DCCMCP_BIN_CANDIDATES, &["--version"]);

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
        "user_cli_path": cli_probe.path.map(|p| p.display().to_string()),
        "user_cli_version": cli_probe.version,
        "detected_agent_configs": detected_configs,
        "has_user_custom_config": detected_configs.iter().any(|c| c["ownership"] == "user_configured"),
    })
}

pub(crate) async fn get_dcc_mcp_binding_status(
    State(state): State<AppState>,
) -> Result<Json<Value>, ServerError> {
    let base = personal_base_dir(&state);
    let policy = load_binding_policy(&base);
    let discovery = tokio::task::spawn_blocking(discover_user_dcc_mcp_environment)
        .await
        .unwrap_or_else(|_| json!({}));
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
    let discovery = tokio::task::spawn_blocking(discover_user_dcc_mcp_environment)
        .await
        .unwrap_or_else(|_| json!({}));
    Ok(Json(json!({
        "ok": true,
        "policy": req,
        "discovery": discovery,
    })))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use tower::ServiceExt;

    #[test]
    fn normalizes_component_aliases() {
        assert_eq!(normalize_component_id("agent-buddy"), "agent-buddy");
        assert_eq!(normalize_component_id("dcc-buddy"), "agent-buddy");
        assert_eq!(normalize_component_id("agent-buddy-daemon"), "agent-buddy");
        assert_eq!(normalize_component_id("dcc-buddy-daemon"), "agent-buddy");
        assert_eq!(normalize_component_id("  DCC-BUDDY  "), "agent-buddy");

        assert_eq!(normalize_component_id("dcc-mcp"), "dcc-mcp");
        assert_eq!(normalize_component_id("cli"), "dcc-mcp");
        assert_eq!(normalize_component_id("dccmcp"), "dcc-mcp");
        assert_eq!(normalize_component_id("dcc-mcp-cli"), "dcc-mcp");

        assert_eq!(normalize_component_id("dcc-cua"), "dcc-cua");
        assert_eq!(normalize_component_id("cuemesh"), "cuemesh");
        assert_eq!(normalize_component_id("desktop"), "dcc-mcp-desktop");
        assert_eq!(normalize_component_id("dcc-mcp-desktop"), "dcc-mcp-desktop");
        assert_eq!(normalize_component_id("unknown-tool"), "unknown-tool");
    }

    #[test]
    fn legacy_policy_keys_migrate_deterministically_and_invalidate_v0_cache() {
        let tmp = tempfile::tempdir().unwrap();
        // Legacy v0 policy (no cache_schema_version) with conflicting legacy toggles and stale dcc-mcp-core cache
        let legacy_v0 = json!({
            "auto_upgrade_enabled": true,
            "channel": "stable",
            "check_interval_minutes": 60,
            "last_checked_at": "2026-12-01T00:00:00Z",
            "component_auto_upgrade": {
                "dcc-buddy-daemon": true,
                "agent-buddy-daemon": true,
                "dcc-buddy": false,
                "dccmcp": false
            },
            "cached_latest": {
                "dcc-mcp": "0.14.0",
                "dcc-buddy": "0.3.7"
            }
        });
        fs::write(
            policy_path(tmp.path()),
            serde_json::to_string_pretty(&legacy_v0).unwrap(),
        )
        .unwrap();

        let policy = load_update_policy(tmp.path());
        // Deterministic alias precedence: `dcc-buddy` beats `agent-buddy-daemon` and `dcc-buddy-daemon`
        assert_eq!(
            policy.component_auto_upgrade.get("agent-buddy"),
            Some(&false)
        );
        assert!(!policy.component_auto_upgrade.contains_key("dcc-buddy"));
        assert!(!policy
            .component_auto_upgrade
            .contains_key("dcc-buddy-daemon"));
        assert!(!policy
            .component_auto_upgrade
            .contains_key("agent-buddy-daemon"));
        assert_eq!(policy.component_auto_upgrade.get("dcc-mcp"), Some(&false));

        // Pre-v1 cache entries (including stale dcc-mcp from dcc-mcp-core) must be invalidated
        assert_eq!(policy.cache_schema_version, ECOSYSTEM_CACHE_SCHEMA_VERSION);
        assert!(policy.cached_latest.is_empty());
        assert!(policy.last_checked_at.is_none());

        // v1 policy preserves cached_latest and canonical key overrides legacy alias
        let v1 = json!({
            "auto_upgrade_enabled": true,
            "channel": "stable",
            "check_interval_minutes": 60,
            "cache_schema_version": ECOSYSTEM_CACHE_SCHEMA_VERSION,
            "component_auto_upgrade": {
                "agent-buddy": true,
                "dcc-buddy": false
            },
            "cached_latest": {
                "dcc-buddy": "0.3.7",
                "dcc-mcp": "0.23.4"
            }
        });
        fs::write(
            policy_path(tmp.path()),
            serde_json::to_string_pretty(&v1).unwrap(),
        )
        .unwrap();
        let policy_v1 = load_update_policy(tmp.path());
        assert_eq!(
            policy_v1.component_auto_upgrade.get("agent-buddy"),
            Some(&true)
        );
        assert_eq!(
            policy_v1
                .cached_latest
                .get("agent-buddy")
                .map(String::as_str),
            Some("0.3.7")
        );
        assert_eq!(
            policy_v1.cached_latest.get("dcc-mcp").map(String::as_str),
            Some("0.23.4")
        );
        assert!(!policy_v1.cached_latest.contains_key("dcc-buddy"));
    }

    #[test]
    fn semver_2_0_0_ordering_handles_prereleases_and_multidigit_numbers() {
        assert!(compare_semver_newer(Some("0.9.0"), Some("0.10.0")));
        assert!(!compare_semver_newer(Some("0.10.0"), Some("0.9.0")));
        assert!(compare_semver_newer(Some("0.4.0-rc.1"), Some("0.4.0")));
        assert!(!compare_semver_newer(Some("0.4.0"), Some("0.4.0-rc.1")));
        assert!(compare_semver_newer(
            Some("0.4.0-rc.2"),
            Some("0.4.0-rc.10")
        ));
        assert!(compare_semver_newer(
            Some("0.4.0-alpha"),
            Some("0.4.0-alpha.1")
        ));
        assert!(compare_semver_newer(
            Some("0.4.0-alpha.1"),
            Some("0.4.0-beta")
        ));
        assert!(compare_semver_newer(Some("0.4.0-1"), Some("0.4.0-alpha")));
        assert!(compare_semver_newer(Some("v0.23.4"), Some("v0.23.10")));
        assert!(!compare_semver_newer(
            Some("0.4.0+build.1"),
            Some("0.4.0+build.2")
        ));
        assert!(!compare_semver_newer(Some("0.4.0"), Some("0.4.0")));
        assert!(!compare_semver_newer(Some("0.4.0"), Some("not-a-version")));
        assert!(!compare_semver_newer(None, Some("0.4.0")));
        assert!(!compare_semver_newer(Some("0.4.0"), None));

        // Strict SemVer 2.0.0 rejections: leading zeros and empty build identifiers
        for invalid in [
            "01.2.3",
            "1.02.3",
            "1.2.03",
            "1.2.3-01",
            "1.2.3-rc.01",
            "1.2.3+build.",
            "1.2.3+.build",
            "1.2.3+a..b",
            "1.2.3+",
        ] {
            assert!(
                SemVer::parse(invalid).is_none(),
                "expected invalid SemVer '{invalid}' to be rejected"
            );
        }
        // Valid edge cases: zero identifiers, alphanumeric prerelease with leading zero, dotted build
        for valid in [
            "0.0.0",
            "1.2.3-0",
            "1.2.3-rc.0",
            "1.2.3-01a",
            "1.2.3+build.01",
        ] {
            assert!(
                SemVer::parse(valid).is_some(),
                "expected valid SemVer '{valid}' to parse"
            );
        }
    }

    #[test]
    fn parses_valid_and_rejects_invalid_github_redirect_locations() {
        // Valid absolute GitHub URL
        assert_eq!(
            parse_github_release_redirect(
                "dcc-mcp/agent-buddy",
                "https://github.com/dcc-mcp/agent-buddy/releases/tag/v0.3.7",
                false
            ),
            Some(ResolvedRelease {
                tag: "v0.3.7".to_string(),
                version: "0.3.7".to_string(),
            })
        );

        // Valid relative path
        assert_eq!(
            parse_github_release_redirect(
                "dcc-mcp/agent-buddy",
                "/dcc-mcp/agent-buddy/releases/tag/v0.3.7",
                false
            ),
            Some(ResolvedRelease {
                tag: "v0.3.7".to_string(),
                version: "0.3.7".to_string(),
            })
        );

        // Case-insensitive host/repo match with query string
        assert_eq!(
            parse_github_release_redirect(
                "dcc-mcp/agent-buddy",
                "https://GITHUB.COM/DCC-MCP/Agent-Buddy/releases/tag/0.4.0?ref=latest",
                false
            ),
            Some(ResolvedRelease {
                tag: "0.4.0".to_string(),
                version: "0.4.0".to_string(),
            })
        );

        // Rejects prerelease on stable channel, allows when allow_prerelease=true
        assert_eq!(
            parse_github_release_redirect(
                "dcc-mcp/agent-buddy",
                "https://github.com/dcc-mcp/agent-buddy/releases/tag/v0.4.0-rc.1",
                false
            ),
            None
        );
        assert_eq!(
            parse_github_release_redirect(
                "dcc-mcp/agent-buddy",
                "https://github.com/dcc-mcp/agent-buddy/releases/tag/v0.4.0-rc.1",
                true
            ),
            Some(ResolvedRelease {
                tag: "v0.4.0-rc.1".to_string(),
                version: "0.4.0-rc.1".to_string(),
            })
        );

        // Rejects foreign host, wrong repo, insecure HTTP, protocol-relative, and non-tag URLs
        for bad in [
            "http://github.com/dcc-mcp/agent-buddy/releases/tag/v0.3.7",
            "https://evil.com/dcc-mcp/agent-buddy/releases/tag/v0.3.7",
            "https://github.com.evil.com/dcc-mcp/agent-buddy/releases/tag/v0.3.7",
            "//github.com/dcc-mcp/agent-buddy/releases/tag/v0.3.7",
            "https://github.com/other-org/agent-buddy/releases/tag/v0.3.7",
            "https://github.com/dcc-mcp/agent-buddy/releases",
            "/dcc-mcp/agent-buddy/releases/tag/v0.3.7/extra",
            "/dcc-mcp/agent-buddy/releases/tag/nightly",
        ] {
            assert_eq!(
                parse_github_release_redirect("dcc-mcp/agent-buddy", bad, false),
                None,
                "expected redirect '{bad}' to be rejected"
            );
        }
    }

    #[test]
    fn nightly_selector_skips_drafts_and_picks_newest_by_timestamp_or_api_order() {
        // Picks newest non-draft by published_at (even if an older release has a higher SemVer)
        let by_timestamp = json!([
            {
                "tag_name": "v9.9.9-draft.1",
                "draft": true,
                "prerelease": true,
                "published_at": "2026-12-16T00:00:00Z"
            },
            {
                "tag_name": "v0.9.0",
                "draft": false,
                "prerelease": false,
                "published_at": "2026-12-14T10:00:00Z"
            },
            {
                "tag_name": "nightly",
                "draft": false,
                "prerelease": true,
                "published_at": "2026-12-15T12:00:00Z"
            }
        ]);
        assert_eq!(
            select_nightly_release_from_json(&by_timestamp),
            Some(ResolvedRelease {
                tag: "nightly".to_string(),
                version: "nightly".to_string(),
            })
        );

        // Falls back to created_at when published_at is absent, and API order when timestamps absent
        let api_order = json!([
            { "tag_name": "v9.9.9-draft.1", "draft": true },
            { "tag_name": "v0.9.1-nightly.2", "draft": false },
            { "tag_name": "v1.0.0", "draft": false }
        ]);
        assert_eq!(
            select_nightly_release_from_json(&api_order),
            Some(ResolvedRelease {
                tag: "v0.9.1-nightly.2".to_string(),
                version: "0.9.1-nightly.2".to_string(),
            })
        );

        let all_drafts = json!([{ "tag_name": "v1.0.0", "draft": true, "prerelease": false }]);
        assert_eq!(select_nightly_release_from_json(&all_drafts), None);
    }

    #[test]
    fn assemble_component_cards_does_not_fabricate_latest_version_or_stale_desktop_version() {
        let policy = EcosystemUpdatePolicy::default();
        let probed = ProbedComponents {
            dcc_mcp: ProbedBinary {
                path: Some(PathBuf::from("/local/dcc-mcp/bin/dccmcp")),
                version: Some("0.23.4".to_string()),
            },
            dcc_cua: ProbedBinary {
                path: Some(PathBuf::from("/local/dcc-mcp/bin/dcc-cua")),
                version: Some("1.28.0".to_string()),
            },
            agent_buddy: ProbedBinary {
                path: Some(PathBuf::from("/local/dcc-mcp/bin/agent-buddy-daemon")),
                version: Some("0.3.0".to_string()),
            },
            cuemesh_version: Some("0.9.0".to_string()),
            cuemesh_path: Some("/usr/local/bin/cuemesh".to_string()),
            desktop_version: None,
        };

        let cards = build_component_cards(&policy, probed.clone());
        let by_id: HashMap<&str, &EcosystemComponentCard> =
            cards.iter().map(|c| (c.id.as_str(), c)).collect();

        // Canonical IDs and GitHub repos
        assert_eq!(by_id["dcc-mcp"].repo, "dcc-mcp/dcc-mcp-cli");
        assert_eq!(by_id["dcc-cua"].repo, "dcc-mcp/dcc-cua");
        assert_eq!(by_id["agent-buddy"].repo, "dcc-mcp/agent-buddy");
        assert_eq!(by_id["cuemesh"].repo, "dcc-mcp/cuemesh");
        assert_eq!(by_id["dcc-mcp-desktop"].repo, "dcc-mcp/dcc-mcp-desktop");
        assert!(!by_id.contains_key("dcc-buddy"));

        // Before update check, latest_version MUST stay None (never fabricated = installed_version)
        for id in ["dcc-mcp", "dcc-cua", "agent-buddy", "cuemesh"] {
            assert_eq!(
                by_id[id].latest_version, None,
                "{id} must not fabricate latest_version before check"
            );
            assert_eq!(by_id[id].status, "installed");
            assert!(!by_id[id].update_available);
        }

        // Desktop version must stay None when env var is unset (never hardcoded "0.1.1")
        assert_eq!(by_id["dcc-mcp-desktop"].installed_version, None);
        assert_eq!(by_id["dcc-mcp-desktop"].latest_version, None);
        assert_eq!(by_id["dcc-mcp-desktop"].status, "not_installed");

        // After check populates cached_latest, statuses accurately reflect update_available vs up_to_date,
        // while non-SemVer tags (e.g. `nightly`) must NOT claim `up_to_date`.
        let mut checked_policy = policy;
        checked_policy
            .cached_latest
            .insert("dcc-mcp".to_string(), "0.23.4".to_string());
        checked_policy
            .cached_latest
            .insert("agent-buddy".to_string(), "0.3.7".to_string());
        checked_policy
            .cached_latest
            .insert("cuemesh".to_string(), "nightly".to_string());
        let cards_after = build_component_cards(&checked_policy, probed);
        let after_by_id: HashMap<&str, &EcosystemComponentCard> =
            cards_after.iter().map(|c| (c.id.as_str(), c)).collect();

        assert_eq!(
            after_by_id["dcc-mcp"].latest_version.as_deref(),
            Some("0.23.4")
        );
        assert_eq!(after_by_id["dcc-mcp"].status, "up_to_date");
        assert!(!after_by_id["dcc-mcp"].update_available);

        assert_eq!(
            after_by_id["agent-buddy"].latest_version.as_deref(),
            Some("0.3.7")
        );
        assert_eq!(after_by_id["agent-buddy"].status, "update_available");
        assert!(after_by_id["agent-buddy"].update_available);

        assert_eq!(
            after_by_id["cuemesh"].latest_version.as_deref(),
            Some("nightly")
        );
        assert_eq!(after_by_id["cuemesh"].status, "installed");
        assert!(!after_by_id["cuemesh"].update_available);
    }

    #[test]
    fn bounded_subprocess_timeout_kills_and_reaps_hung_process() {
        let mut cmd = if cfg!(windows) {
            let mut c = Command::new("ping");
            c.args(["-n", "30", "127.0.0.1"]);
            c
        } else {
            let mut c = Command::new("sleep");
            c.arg("30");
            c
        };
        let started = Instant::now();
        let err = run_command_with_timeout(&mut cmd, Duration::from_millis(250)).unwrap_err();
        assert!(
            err.contains("timed out"),
            "expected timeout error, got: {err}"
        );
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "hung subprocess was not terminated promptly: {:?}",
            started.elapsed()
        );
    }

    #[test]
    fn concurrent_policy_edits_are_preserved_when_upgrade_commits() {
        let tmp = tempfile::tempdir().unwrap();
        let base = tmp.path();

        // Initial policy on stable channel
        update_policy_locked(base, |p| {
            p.auto_upgrade_enabled = true;
            p.channel = "stable".to_string();
        })
        .unwrap();

        // Simulate concurrent user edit while upgrade is in flight (disable auto_upgrade, switch to nightly)
        update_policy_locked(base, |p| {
            p.auto_upgrade_enabled = false;
            p.channel = "nightly".to_string();
            p.component_auto_upgrade
                .insert("dcc-cua".to_string(), false);
        })
        .unwrap();

        // Upgrade that started on "stable" finishes and commits
        let committed =
            commit_upgrade_policy_update(base, "stable", true, Some(("dcc-cua", "1.29.0")));
        assert!(!committed.auto_upgrade_enabled);
        assert_eq!(committed.channel, "nightly");
        assert_eq!(
            committed.component_auto_upgrade.get("dcc-cua"),
            Some(&false)
        );
        assert!(committed.last_upgrade_at.is_some());
        // Channel changed while upgrade was in flight, so stable cached_latest must NOT pollute nightly
        assert!(!committed.cached_latest.contains_key("dcc-cua"));

        // When channel matches, cached_latest IS written without clobbering concurrent toggles
        let committed2 = commit_upgrade_policy_update(
            base,
            "nightly",
            true,
            Some(("dcc-cua", "1.30.0-nightly.1")),
        );
        assert!(!committed2.auto_upgrade_enabled);
        assert_eq!(
            committed2.cached_latest.get("dcc-cua").map(String::as_str),
            Some("1.30.0-nightly.1")
        );
    }

    #[test]
    fn highest_semver_candidate_selection_beats_first_on_disk() {
        let picked = select_highest_semver_candidate(vec![
            (
                PathBuf::from("/bundled/agent-buddy-daemon"),
                Some("0.3.0".to_string()),
            ),
            (
                PathBuf::from("/user/dcc-mcp/bin/agent-buddy-daemon"),
                Some("0.3.10".to_string()),
            ),
            (
                PathBuf::from("/cargo/bin/dcc-buddy-daemon"),
                Some("0.3.7".to_string()),
            ),
        ]);
        assert_eq!(
            picked,
            ProbedBinary {
                path: Some(PathBuf::from("/user/dcc-mcp/bin/agent-buddy-daemon")),
                version: Some("0.3.10".to_string()),
            }
        );

        // Equal SemVer preserves earlier directory priority
        let tie = select_highest_semver_candidate(vec![
            (
                PathBuf::from("/user/dcc-mcp/bin/dcc-cua"),
                Some("1.29.0".to_string()),
            ),
            (
                PathBuf::from("/bundled/dcc-cua"),
                Some("1.29.0".to_string()),
            ),
        ]);
        assert_eq!(tie.path, Some(PathBuf::from("/user/dcc-mcp/bin/dcc-cua")));
    }

    #[test]
    fn resolves_cuemesh_upgrade_target_honestly_for_standalone_vs_embedded() {
        let tmp = tempfile::tempdir().unwrap();
        let user_bin = tmp.path().join("bin");
        fs::create_dir_all(&user_bin).unwrap();

        // Embedded host (e.g. dcc-mcp-desktop.exe) with no standalone cuemesh binary fails honestly
        let desktop_exe = tmp.path().join("dcc-mcp-desktop.exe");
        let err =
            resolve_cuemesh_upgrade_target(Some(&desktop_exe), std::slice::from_ref(&user_bin))
                .unwrap_err();
        assert!(err.contains("dcc-mcp-desktop.exe"));
        assert!(err.contains("self-swap"));

        // Standalone cuemesh current_exe selects itself
        let standalone_exe = tmp.path().join(if cfg!(windows) {
            "cuemesh.exe"
        } else {
            "cuemesh"
        });
        assert_eq!(
            resolve_cuemesh_upgrade_target(Some(&standalone_exe), std::slice::from_ref(&user_bin)),
            Ok(CuemeshUpgradeTarget::StandaloneCurrent(standalone_exe))
        );

        // Embedded host WITH standalone cuemesh in user bin selects the user bin binary
        let user_cuemesh = user_bin.join(if cfg!(windows) {
            "cuemesh.exe"
        } else {
            "cuemesh"
        });
        fs::write(&user_cuemesh, b"stub").unwrap();
        assert_eq!(
            resolve_cuemesh_upgrade_target(Some(&desktop_exe), std::slice::from_ref(&user_bin)),
            Ok(CuemeshUpgradeTarget::StandaloneUserBin(user_cuemesh))
        );
    }

    #[test]
    fn sha256_file_parsing_and_atomic_swap_verify_integrity() {
        let digest = sha256_bytes(b"cuemesh-archive-payload");
        let valid_text = format!("{digest}  cuemesh-v0.9.0-windows-x86_64.zip\n");
        assert_eq!(
            parse_sha256_file(&valid_text, "cuemesh-v0.9.0-windows-x86_64.zip").unwrap(),
            digest
        );
        assert!(parse_sha256_file(&valid_text, "other.zip").is_err());
        assert!(parse_sha256_file(
            "short  cuemesh-v0.9.0-windows-x86_64.zip",
            "cuemesh-v0.9.0-windows-x86_64.zip"
        )
        .is_err());

        let tmp = tempfile::tempdir().unwrap();
        let active = tmp.path().join("cuemesh.bin");
        let source = tmp.path().join("new-cuemesh.bin");
        fs::write(&active, b"old-version").unwrap();
        fs::write(&source, b"new-version").unwrap();

        // Mismatched digest leaves active file untouched
        let wrong_digest = sha256_bytes(b"something-else");
        assert!(atomic_swap_binary(&source, &active, &wrong_digest, false).is_err());
        assert_eq!(fs::read(&active).unwrap(), b"old-version");

        // Matching digest swaps atomically
        let right_digest = sha256_bytes(b"new-version");
        atomic_swap_binary(&source, &active, &right_digest, false).unwrap();
        assert_eq!(fs::read(&active).unwrap(), b"new-version");
    }

    async fn test_router(dir: &FsPath) -> axum::Router {
        use cuemesh_core::Directory;
        use cuemesh_manifest::ManifestSet;
        use cuemesh_persist::{SqliteStore, Store};
        use std::sync::Arc;

        fs::write(
            dir.join("cuemesh.yaml"),
            r#"apiVersion: cuemesh.dev/v1
kind: Team
metadata:
  name: ecosystem-test
agents:
  - id: lead
    type: generic
    entrypoints:
      acp:
        command: ["echo", "ok"]
"#,
        )
        .unwrap();
        let directory = Directory::new(ManifestSet::load(dir).unwrap());
        let store = Arc::new(SqliteStore::open_memory().unwrap());
        store.migrate().await.unwrap();
        let mut state = crate::AppState::new(directory, store, "local", "127.0.0.1:7474", None)
            .unwrap()
            .with_accounts_directory(dir.join("accounts"));
        Arc::get_mut(&mut state.scope)
            .expect("unique AccountScope in test")
            .personal_dir_override = Some(dir.join("personal"));
        crate::router(state)
    }

    #[tokio::test]
    async fn non_owner_account_token_is_rejected_for_upgrade_and_policy_mutations() {
        let tmp = tempfile::tempdir().unwrap();
        let app = test_router(tmp.path()).await;

        // Create a non-owner account (`account-user` role) as local owner
        let create_req = Request::builder()
            .method("POST")
            .uri("/api/v1/accounts")
            .header("content-type", "application/json")
            .body(Body::from(r#"{"id":"alice"}"#))
            .unwrap();
        let create_resp = app.clone().oneshot(create_req).await.unwrap();
        assert_eq!(create_resp.status(), StatusCode::CREATED);
        let create_body = axum::body::to_bytes(create_resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let alice: Value = serde_json::from_slice(&create_body).unwrap();
        let alice_token = alice["token"].as_str().unwrap();

        // Non-owner cannot trigger upgrades
        let upgrade_req = Request::builder()
            .method("POST")
            .uri("/api/v1/ecosystem/upgrade")
            .header("content-type", "application/json")
            .header("authorization", format!("Bearer {alice_token}"))
            .body(Body::from(r#"{"component_id":"dcc-mcp-desktop"}"#))
            .unwrap();
        let upgrade_resp = app.clone().oneshot(upgrade_req).await.unwrap();
        assert_eq!(upgrade_resp.status(), StatusCode::FORBIDDEN);

        // Non-owner cannot mutate ecosystem update policy
        let policy_req = Request::builder()
            .method("PUT")
            .uri("/api/v1/ecosystem/update-policy")
            .header("content-type", "application/json")
            .header("authorization", format!("Bearer {alice_token}"))
            .body(Body::from(r#"{"auto_upgrade_enabled":false}"#))
            .unwrap();
        let policy_resp = app.clone().oneshot(policy_req).await.unwrap();
        assert_eq!(policy_resp.status(), StatusCode::FORBIDDEN);

        // Local loopback owner still succeeds per server auth contract
        let owner_req = Request::builder()
            .method("PUT")
            .uri("/api/v1/ecosystem/update-policy")
            .header("content-type", "application/json")
            .body(Body::from(r#"{"auto_upgrade_enabled":false}"#))
            .unwrap();
        let owner_resp = app.oneshot(owner_req).await.unwrap();
        assert_eq!(owner_resp.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn upgrade_endpoint_returns_honest_failure_for_desktop_and_unknown_components() {
        let tmp = tempfile::tempdir().unwrap();
        let app = test_router(tmp.path()).await;

        // dcc-mcp-desktop must NOT fake ok:true / "upgrade scheduled"
        let req = Request::builder()
            .method("POST")
            .uri("/api/v1/ecosystem/upgrade")
            .header("content-type", "application/json")
            .body(Body::from(r#"{"component_id":"dcc-mcp-desktop"}"#))
            .unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let val: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(val["ok"], json!(false));
        assert_eq!(val["executed"], json!(false));
        assert_eq!(val["upgraded"], json!(false));
        assert_eq!(val["component_id"], json!("dcc-mcp-desktop"));
        assert_eq!(val["restart_required"], json!(false));
        assert!(val["error"].as_str().is_some_and(|s| s.contains("Tauri")));
        assert!(
            !val["message"]
                .as_str()
                .unwrap_or("")
                .contains("upgrade scheduled"),
            "must never return fake 'upgrade scheduled'"
        );

        // Unknown component must fail honestly
        let req2 = Request::builder()
            .method("POST")
            .uri("/api/v1/ecosystem/upgrade")
            .header("content-type", "application/json")
            .body(Body::from(r#"{"component_id":"nonexistent-widget"}"#))
            .unwrap();
        let resp2 = app.clone().oneshot(req2).await.unwrap();
        assert_eq!(resp2.status(), StatusCode::OK);
        let body2 = axum::body::to_bytes(resp2.into_body(), usize::MAX)
            .await
            .unwrap();
        let val2: Value = serde_json::from_slice(&body2).unwrap();
        assert_eq!(val2["ok"], json!(false));
        assert_eq!(val2["executed"], json!(false));
        assert_eq!(val2["upgraded"], json!(false));
        assert!(val2["error"].as_str().is_some());
        assert!(!val2["message"]
            .as_str()
            .unwrap_or("")
            .contains("upgrade scheduled"));

        // PUT /api/v1/ecosystem/update-policy normalizes legacy aliases to canonical IDs
        for (alias, canonical) in [
            ("dcc-buddy", "agent-buddy"),
            ("agent-buddy-daemon", "agent-buddy"),
            ("dccmcp", "dcc-mcp"),
        ] {
            let put_req = Request::builder()
                .method("PUT")
                .uri("/api/v1/ecosystem/update-policy")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "component_id": alias,
                        "component_auto_upgrade": false
                    })
                    .to_string(),
                ))
                .unwrap();
            let put_resp = app.clone().oneshot(put_req).await.unwrap();
            assert_eq!(put_resp.status(), StatusCode::OK);
            let put_body = axum::body::to_bytes(put_resp.into_body(), usize::MAX)
                .await
                .unwrap();
            let put_val: Value = serde_json::from_slice(&put_body).unwrap();
            assert_eq!(
                put_val["policy"]["component_auto_upgrade"][canonical],
                json!(false)
            );
            assert!(put_val["policy"]["component_auto_upgrade"]
                .get(alias)
                .is_none());
        }

        // GET /api/v1/ecosystem/components returns canonical IDs/repos and no fabricated latest_version
        let get_req = Request::builder()
            .method("GET")
            .uri("/api/v1/ecosystem/components")
            .body(Body::empty())
            .unwrap();
        let get_resp = app.oneshot(get_req).await.unwrap();
        assert_eq!(get_resp.status(), StatusCode::OK);
        let get_body = axum::body::to_bytes(get_resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let get_val: Value = serde_json::from_slice(&get_body).unwrap();
        let comps = get_val["components"].as_array().unwrap();
        assert_eq!(comps.len(), 5);
        for comp in comps {
            assert!(
                comp["latest_version"].is_null(),
                "unchecked component {} must have null latest_version",
                comp["id"]
            );
        }
        assert!(comps
            .iter()
            .any(|c| c["id"] == "agent-buddy" && c["repo"] == "dcc-mcp/agent-buddy"));
        assert!(comps
            .iter()
            .any(|c| c["id"] == "dcc-mcp" && c["repo"] == "dcc-mcp/dcc-mcp-cli"));
    }
}
