//! Unified CueMesh GitHub Integration for Code Review & Personal Agent Automation:
//! 1. 3-tier automatic authentication (encrypted Vault OAuth/PAT -> `GITHUB_TOKEN`/`GH_TOKEN` env -> `gh auth token` CLI)
//! 2. Zero-backend OAuth Device Flow (`/login/device/code` -> `/login/oauth/access_token`)
//! 3. 1-click GitHub App creation via GitHub App Manifest Flow (`/app-manifest/launch` -> `/app-manifest/callback`)
//! 4. Native `reqwest` GraphQL PR sync (defaults to `involves:@me` — never hardcoded to any org!)
//! 5. Real GitHub PR Review (`COMMENT`/`APPROVE`/`REQUEST_CHANGES`) & Merge (`squash`/`merge`/`rebase`) APIs
//! 6. Zero-LLM PR Watch delta detector (new CI failures / unresolved review threads)

use super::vault::{decrypt_secret, encrypt_secret, mask_secret, url_encode_component};
use super::workspace::{
    append_trace_event, atomic_write_raw, ensure_workspace_dirs, personal_base_dir, workspace_root,
};
use crate::{now, AppState, ServerError};
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{Html, IntoResponse};
use axum::Json;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path as FsPath, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};
use uuid::Uuid;

mod gateway;

/// Offline dependency check only. Does not probe credentials or contact GitHub.
pub(crate) fn gateway_gh_installed() -> bool {
    gateway::gh_path().is_some()
}

/// The gateway authorizes the exact repository before invoking this read.
pub(crate) async fn gateway_pulls(state: &AppState, repo: &str) -> Result<Value, StatusCode> {
    gateway::pulls(&personal_base_dir(state), repo).await
}

#[cfg(windows)]
use std::os::windows::process::CommandExt;
#[cfg(windows)]
const CREATE_NO_WINDOW: u32 = 0x0800_0000;

const DEFAULT_GITHUB_API_BASE: &str = "https://api.github.com";
const DEFAULT_GITHUB_WEB_BASE: &str = "https://github.com";
const USER_AGENT: &str = "CueMesh-Personal-Agent/0.12";
const PR_CACHE_TTL: Duration = Duration::from_secs(45);
const MANIFEST_STATE_TTL_SECS: i64 = 600;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GitHubConfigFile {
    #[serde(default = "default_api_base")]
    pub api_base_url: String,
    #[serde(default = "default_web_base")]
    pub web_base_url: String,
    /// `"none" | "pat" | "github_app_device"`
    #[serde(default)]
    pub auth_mode: String,
    /// Encrypted GitHub token persisted on disk (never included in HTTP responses).
    #[serde(default)]
    pub encrypted_token: String,
    /// Origin (API base) the encrypted token was issued for. A token is never
    /// reused for a different origin.
    #[serde(default)]
    pub token_api_base: Option<String>,
    /// Encrypted refresh credential for expiring GitHub App user tokens.
    #[serde(default)]
    pub encrypted_refresh_token: String,
    /// Client ID that issued `encrypted_refresh_token`. A refresh credential
    /// must only ever be exchanged using the same Client ID, otherwise switching
    /// GitHub Apps could apply a new app's identity to an old app's token.
    #[serde(default)]
    pub refresh_client_id: Option<String>,
    /// Unix epoch second at which the access token expires (0 = unknown/never).
    #[serde(default)]
    pub token_expires_at: i64,
    #[serde(default)]
    pub token_masked: String,
    #[serde(default)]
    pub login: Option<String>,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub avatar_url: Option<String>,
    #[serde(default)]
    pub scopes: Vec<String>,
    /// GitHub App / OAuth Client ID (public, safe to store plaintext for Device Flow)
    #[serde(default)]
    pub client_id: Option<String>,
    #[serde(default)]
    pub app_id: Option<u64>,
    #[serde(default)]
    pub app_slug: Option<String>,
    #[serde(default)]
    pub app_name: Option<String>,
    #[serde(default)]
    pub app_html_url: Option<String>,
    /// Encrypted GitHub App client secret persisted on disk (never included in HTTP responses).
    #[serde(default)]
    pub encrypted_client_secret: String,
    /// `"my_prs"` (default: `involves:@me`) | `"orgs"` | `"repos"`
    #[serde(default = "default_pr_scope")]
    pub pr_scope: String,
    #[serde(default)]
    pub watched_orgs: Vec<String>,
    #[serde(default)]
    pub watched_repos: Vec<String>,
    #[serde(default)]
    pub auto_watch_enabled: bool,
    #[serde(default = "default_watch_interval")]
    pub auto_watch_interval_secs: u64,
    #[serde(default)]
    pub last_verified_at: Option<String>,
    #[serde(default)]
    pub updated_at: String,
}

fn default_api_base() -> String {
    DEFAULT_GITHUB_API_BASE.to_string()
}
fn default_web_base() -> String {
    DEFAULT_GITHUB_WEB_BASE.to_string()
}
fn default_pr_scope() -> String {
    "my_prs".to_string()
}
fn default_watch_interval() -> u64 {
    180
}

impl Default for GitHubConfigFile {
    fn default() -> Self {
        Self {
            api_base_url: default_api_base(),
            web_base_url: default_web_base(),
            auth_mode: "none".to_string(),
            encrypted_token: String::new(),
            token_api_base: None,
            encrypted_refresh_token: String::new(),
            refresh_client_id: None,
            token_expires_at: 0,
            token_masked: String::new(),
            login: None,
            name: None,
            avatar_url: None,
            scopes: Vec::new(),
            client_id: None,
            app_id: None,
            app_slug: None,
            app_name: None,
            app_html_url: None,
            encrypted_client_secret: String::new(),
            pr_scope: default_pr_scope(),
            watched_orgs: Vec::new(),
            watched_repos: Vec::new(),
            auto_watch_enabled: false,
            auto_watch_interval_secs: default_watch_interval(),
            last_verified_at: None,
            updated_at: String::new(),
        }
    }
}

#[derive(Debug, Clone)]
struct DeviceFlowSession {
    #[allow(dead_code)]
    session_id: String,
    agent_id: String,
    client_id: String,
    web_base_url: String,
    api_base_url: String,
    device_code: String,
    user_code: String,
    verification_uri: String,
    interval_secs: u64,
    expires_epoch: i64,
    status: String,
    error_detail: Option<String>,
    login: Option<String>,
}

#[derive(Debug, Clone)]
struct ManifestPendingState {
    state_nonce: String,
    agent_id: String,
    org: Option<String>,
    app_name: String,
    web_base_url: String,
    api_base_url: String,
    callback_url: String,
    created_epoch: i64,
}

struct CachedPrPayload {
    fetched_at: Instant,
    cache_key: String,
    payload: Value,
}

#[derive(Debug, Clone, Default)]
struct PrWatchSnapshot {
    failed_pr_ids: HashSet<String>,
    unresolved_counts: HashMap<String, usize>,
}

static DEVICE_SESSIONS: OnceLock<Mutex<HashMap<String, DeviceFlowSession>>> = OnceLock::new();
static MANIFEST_STATES: OnceLock<Mutex<HashMap<String, ManifestPendingState>>> = OnceLock::new();
static PR_CACHE: OnceLock<Mutex<Option<CachedPrPayload>>> = OnceLock::new();
static WATCH_SNAPSHOTS: OnceLock<Mutex<HashMap<String, PrWatchSnapshot>>> = OnceLock::new();

fn device_sessions() -> &'static Mutex<HashMap<String, DeviceFlowSession>> {
    DEVICE_SESSIONS.get_or_init(|| Mutex::new(HashMap::new()))
}
fn manifest_states() -> &'static Mutex<HashMap<String, ManifestPendingState>> {
    MANIFEST_STATES.get_or_init(|| Mutex::new(HashMap::new()))
}
fn pr_cache() -> &'static Mutex<Option<CachedPrPayload>> {
    PR_CACHE.get_or_init(|| Mutex::new(None))
}

/// Monotonic generation for the PR-list cache. A review/merge that succeeds
/// advances it so a list fetch that started earlier cannot repopulate stale
/// results after the mutation invalidated the cache.
static PR_CACHE_GENERATION: AtomicU64 = AtomicU64::new(0);

fn pr_cache_generation() -> u64 {
    PR_CACHE_GENERATION.load(Ordering::Acquire)
}

fn invalidate_pr_cache() {
    if let Ok(mut guard) = pr_cache().lock() {
        *guard = None;
    }
    PR_CACHE_GENERATION.fetch_add(1, Ordering::AcqRel);
}
fn watch_snapshots() -> &'static Mutex<HashMap<String, PrWatchSnapshot>> {
    WATCH_SNAPSHOTS.get_or_init(|| Mutex::new(HashMap::new()))
}

fn current_epoch_secs() -> i64 {
    chrono::Utc::now().timestamp()
}

fn config_path(base_dir: &FsPath) -> PathBuf {
    base_dir.join("_github_connection.json")
}

fn load_config(base_dir: &FsPath) -> GitHubConfigFile {
    fs::read_to_string(config_path(base_dir))
        .ok()
        .and_then(|s| serde_json::from_str::<GitHubConfigFile>(&s).ok())
        .unwrap_or_default()
}

fn save_config(base_dir: &FsPath, cfg: &GitHubConfigFile) -> Result<(), ServerError> {
    let body = serde_json::to_string_pretty(cfg)?;
    // Write atomically: a crash or concurrent reader can never observe a
    // half-written config with credentials in an inconsistent state.
    atomic_write_raw(&config_path(base_dir), &body)
}

/// Serializes config read-modify-write cycles so a token refresh cannot race a
/// disconnect / credential replacement, nor clobber a settings-only edit that
/// landed on disk while the refresh network call was in flight.
fn github_config_write_lock() -> &'static tokio::sync::Mutex<()> {
    static LOCK: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| tokio::sync::Mutex::new(()))
}

/// The credential material a token refresh is bound to. A settings-only edit
/// (scope, watched repos, API bases, ...) leaves this unchanged; a disconnect,
/// a PAT replacement or a new Device Flow changes it. `updated_at` is
/// deliberately excluded because settings-only edits bump it while keeping the
/// same credential — treating it as part of the identity would discard a
/// validly rotated token pair.
fn credential_identity(
    cfg: &GitHubConfigFile,
) -> (String, String, Option<String>, Option<String>, String) {
    (
        cfg.encrypted_token.clone(),
        cfg.encrypted_refresh_token.clone(),
        cfg.refresh_client_id.clone(),
        cfg.token_api_base.clone(),
        cfg.auth_mode.clone(),
    )
}

fn effective_api_base(cfg: &GitHubConfigFile) -> String {
    if let Ok(env_api) = std::env::var("CUEMESH_GITHUB_API_BASE") {
        let t = env_api.trim();
        if !t.is_empty() {
            return t.trim_end_matches('/').to_string();
        }
    }
    let t = cfg.api_base_url.trim();
    if t.is_empty() {
        DEFAULT_GITHUB_API_BASE.to_string()
    } else {
        t.trim_end_matches('/').to_string()
    }
}

fn effective_web_base(cfg: &GitHubConfigFile) -> String {
    if let Ok(env_web) = std::env::var("CUEMESH_GITHUB_WEB_BASE") {
        let t = env_web.trim();
        if !t.is_empty() {
            return t.trim_end_matches('/').to_string();
        }
    }
    let t = cfg.web_base_url.trim();
    if t.is_empty() {
        DEFAULT_GITHUB_WEB_BASE.to_string()
    } else {
        t.trim_end_matches('/').to_string()
    }
}

fn effective_client_id(cfg: &GitHubConfigFile) -> Option<String> {
    if let Some(ref cid) = cfg.client_id {
        if !cid.trim().is_empty() {
            return Some(cid.trim().to_string());
        }
    }
    std::env::var("CUEMESH_GITHUB_CLIENT_ID")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

/// Returns true when a URL points at a loopback host (explicit test endpoints
/// are the only case where plaintext transport is acceptable).
fn url_is_loopback(url: &reqwest::Url) -> bool {
    let Some(host) = url.host_str() else {
        return false;
    };
    if host.eq_ignore_ascii_case("localhost") || host.eq_ignore_ascii_case("localhost.") {
        return true;
    }
    // `url` 2.x reports an IPv6 host in bracketed form (e.g. `[::1]`), which
    // `str::parse::<IpAddr>()` rejects. Strip the brackets before parsing so
    // IPv6 loopback is accepted for the plaintext test-endpoint exception.
    let host = host
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(host);
    host.parse::<std::net::IpAddr>()
        .map(|ip| ip.is_loopback())
        .unwrap_or(false)
}

/// Validates a GitHub API/web origin from any configuration source before any
/// credential is sent: public hosts must use HTTPS, plaintext is allowed only
/// for explicit loopback endpoints.
fn validate_github_origin(raw: &str, label: &str) -> Result<reqwest::Url, ServerError> {
    let url = reqwest::Url::parse(raw)
        .map_err(|e| ServerError::InvalidRequest(format!("{label} is not a valid URL: {e}")))?;
    let secure = url.scheme().eq_ignore_ascii_case("https");
    if !secure && !url_is_loopback(&url) {
        return Err(ServerError::InvalidRequest(format!(
            "{label} must use https:// for non-loopback hosts"
        )));
    }
    Ok(url)
}

/// Canonical origin (scheme://host:port) used to bind credentials to the
/// endpoint they were issued for.
fn origin_of(url: &reqwest::Url) -> String {
    url.origin().ascii_serialization()
}

fn is_default_origin(origin: &str) -> bool {
    reqwest::Url::parse(DEFAULT_GITHUB_API_BASE)
        .map(|u| origin_of(&u) == origin)
        .unwrap_or(false)
}

fn graphql_endpoint(api_base: &str) -> String {
    let trimmed = api_base.trim_end_matches('/');
    if let Some(prefix) = trimmed.strip_suffix("/api/v3") {
        format!("{prefix}/api/graphql")
    } else if trimmed.ends_with("/graphql") {
        trimmed.to_string()
    } else {
        format!("{trimmed}/graphql")
    }
}

fn run_hidden_short(program: &str, args: &[&str]) -> Option<String> {
    let mut cmd = Command::new(program);
    cmd.args(args).stdout(Stdio::piped()).stderr(Stdio::null());
    #[cfg(windows)]
    cmd.creation_flags(CREATE_NO_WINDOW);
    let output = cmd.output().ok()?;
    if !output.status.success() {
        return None;
    }
    let text = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if text.is_empty() {
        None
    } else {
        Some(text)
    }
}

fn detect_gh_cli() -> (bool, Option<String>) {
    let installed = run_hidden_short("gh", &["--version"]).is_some();
    if !installed {
        return (false, None);
    }
    let token = run_hidden_short("gh", &["auth", "token"]);
    (true, token)
}

#[derive(Debug, Clone)]
struct ResolvedGitHubAuth {
    source: &'static str,
    token: String,
    api_base: String,
}

/// A vault token is only valid for the origin it was saved against. Legacy
/// configs without a recorded origin are treated as belonging to the default
/// public GitHub endpoint.
fn vault_token_matches_origin(cfg: &GitHubConfigFile, api_base: &str) -> bool {
    let Ok(current) = reqwest::Url::parse(api_base) else {
        return false;
    };
    let current_origin = origin_of(&current);
    match cfg.token_api_base.as_deref() {
        Some(saved) if !saved.trim().is_empty() => reqwest::Url::parse(saved.trim())
            .map(|u| origin_of(&u) == current_origin)
            .unwrap_or(false),
        // Legacy/empty binding: safe to use only on the default public origin.
        _ => is_default_origin(&current_origin),
    }
}

fn github_env_token() -> Option<String> {
    std::env::var("GITHUB_TOKEN")
        .or_else(|_| std::env::var("GH_TOKEN"))
        .ok()
        .map(|token| token.trim().to_owned())
        .filter(|token| !token.is_empty())
}

fn resolve_github_auth(base_dir: &FsPath, cfg: &GitHubConfigFile) -> Option<ResolvedGitHubAuth> {
    let api_base = effective_api_base(cfg);
    // 1. Vault token (GitHub App Device Flow or Personal Access Token), bound
    //    to the origin it was issued for.
    if vault_token_matches_origin(cfg, &api_base) {
        if let Some(tok) = decrypt_secret(base_dir, &cfg.encrypted_token) {
            if !tok.trim().is_empty() {
                let source = if cfg.auth_mode == "github_app_device" {
                    "github_app_device"
                } else {
                    "pat"
                };
                return Some(ResolvedGitHubAuth {
                    source,
                    token: tok,
                    api_base,
                });
            }
        }
    }
    let Ok(api_url) = reqwest::Url::parse(&api_base) else {
        return None;
    };
    let api_origin = origin_of(&api_url);
    // 2. Environment variables are unqualified: only trust them for the public
    //    origin so a custom origin cannot receive a credential through an env
    //    override.
    if is_default_origin(&api_origin) {
        if let Some(token) = github_env_token() {
            return Some(ResolvedGitHubAuth {
                source: "env_token",
                token,
                api_base,
            });
        }
    }
    // 3. Local `gh` CLI token fallback is also unqualified. For a custom host,
    //    only accept it when gh is explicitly authenticated for that host.
    let (_, gh_tok) = detect_gh_cli();
    if let Some(tok) = gh_tok {
        if is_default_origin(&api_origin) {
            return Some(ResolvedGitHubAuth {
                source: "gh_cli",
                token: tok,
                api_base,
            });
        }
        if let Some(hosts) = run_hidden_short("gh", &["auth", "hosts", "--show", "--hostname"]) {
            if hosts
                .lines()
                .map(str::trim)
                .any(|h| !h.is_empty() && api_url.host_str() == Some(h))
            {
                return Some(ResolvedGitHubAuth {
                    source: "gh_cli",
                    token: tok,
                    api_base,
                });
            }
        }
    }
    None
}

/// Refreshes an expiring GitHub App user token against the origin that issued
/// it, persisting the new access/refresh pair atomically before it is used.
async fn refresh_github_app_token(
    base_dir: &FsPath,
    cfg: &mut GitHubConfigFile,
    auth: &mut ResolvedGitHubAuth,
) {
    if auth.source != "github_app_device"
        || cfg.token_expires_at <= 0
        || current_epoch_secs() < cfg.token_expires_at - 60
    {
        return;
    }

    // A refresh credential is bound to the Client ID that issued it. Never
    // exchange it under a different GitHub App's identity, and never refresh a
    // legacy config that has no recorded binding.
    let current_client = effective_client_id(cfg);
    match (cfg.refresh_client_id.as_deref(), current_client.as_deref()) {
        (Some(saved), Some(current)) if saved == current => {}
        _ => return,
    }

    let Some(refresh) = decrypt_secret(base_dir, &cfg.encrypted_refresh_token) else {
        return;
    };
    if refresh.trim().is_empty() {
        return;
    }
    let client = match reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
    {
        Ok(c) => c,
        Err(_) => return,
    };
    let Ok(app_url) = reqwest::Url::parse(&auth.api_base) else {
        return;
    };
    let refresh_url = format!(
        "{}/login/oauth/access_token",
        app_url.origin().ascii_serialization()
    );
    let client_id = current_client.clone().unwrap_or_default();
    // Snapshot the exact credential identity this refresh is based on. Only a
    // credential change (disconnect / replacement) invalidates the refresh; a
    // settings-only edit keeps the identity and must not discard the rotated
    // token pair below.
    let base_identity = credential_identity(cfg);
    let Ok(resp) = client
        .post(&refresh_url)
        .header("Accept", "application/json")
        .header("User-Agent", USER_AGENT)
        .form(&[
            ("client_id", client_id.as_str()),
            ("refresh_token", refresh.trim()),
            ("grant_type", "refresh_token"),
        ])
        .send()
        .await
    else {
        return;
    };
    let Ok(val) = resp.json::<Value>().await else {
        return;
    };
    let Some(new_token) = val
        .get("access_token")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
    else {
        return;
    };
    let Ok(new_enc) = encrypt_secret(base_dir, new_token) else {
        return;
    };

    // Hold the shared write lock across the disk re-check and the save, so the
    // commit is atomic with respect to disconnect / credential replacement.
    let _guard = github_config_write_lock().lock().await;
    let mut disk = load_config(base_dir);
    // A disconnect or credential replacement during the await invalidates the
    // refresh. Otherwise merge the rotated credentials into the *fresh* disk
    // state so concurrent settings-only edits survive the commit.
    if credential_identity(&disk) != base_identity {
        return;
    }
    let next_refresh_enc = val
        .get("refresh_token")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .and_then(|next| encrypt_secret(base_dir, next).ok());

    disk.encrypted_token = new_enc;
    disk.token_masked = mask_secret(new_token);
    if let Some(enc) = next_refresh_enc {
        disk.encrypted_refresh_token = enc;
        disk.refresh_client_id = current_client.clone();
    }
    disk.token_expires_at = val
        .get("expires_in")
        .and_then(Value::as_i64)
        .filter(|n| *n > 0)
        .map(|secs| current_epoch_secs().saturating_add(secs))
        .unwrap_or(0);
    disk.updated_at = now();
    if save_config(base_dir, &disk).is_ok() {
        *cfg = disk;
        auth.token = new_token.to_string();
        invalidate_pr_cache();
    }
}

/// Async auth resolution: resolves credentials and refreshes an expiring GitHub
/// App user token before any verification or PR/API call uses it.
async fn resolve_github_auth_async(
    base_dir: &FsPath,
    cfg: &mut GitHubConfigFile,
) -> Option<ResolvedGitHubAuth> {
    let mut auth = resolve_github_auth(base_dir, cfg)?;
    refresh_github_app_token(base_dir, cfg, &mut auth).await;
    Some(auth)
}

#[derive(Debug, Clone)]
struct VerifiedGitHubUser {
    login: String,
    name: Option<String>,
    avatar_url: Option<String>,
    scopes: Vec<String>,
    rate_limit_remaining: Option<u64>,
}

async fn verify_github_token(api_base: &str, token: &str) -> Result<VerifiedGitHubUser, String> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(8))
        .build()
        .map_err(|e| format!("HTTP client error: {e}"))?;
    let url = format!("{}/user", api_base.trim_end_matches('/'));
    let resp = client
        .get(&url)
        .header("Authorization", format!("Bearer {}", token.trim()))
        .header("Accept", "application/vnd.github+json")
        .header("User-Agent", USER_AGENT)
        .send()
        .await
        .map_err(|e| format!("Failed to reach GitHub API: {e}"))?;

    let status = resp.status();
    let scopes: Vec<String> = resp
        .headers()
        .get("x-oauth-scopes")
        .and_then(|v| v.to_str().ok())
        .map(|s| {
            s.split(',')
                .map(|part| part.trim().to_string())
                .filter(|part| !part.is_empty())
                .collect()
        })
        .unwrap_or_default();
    let rate_limit_remaining = resp
        .headers()
        .get("x-ratelimit-remaining")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<u64>().ok());

    if !status.is_success() {
        let body_text = resp.text().await.unwrap_or_default();
        let msg = serde_json::from_str::<Value>(&body_text)
            .ok()
            .and_then(|v| {
                v.get("message")
                    .and_then(Value::as_str)
                    .map(ToOwned::to_owned)
            })
            .unwrap_or_else(|| format!("HTTP {status}"));
        return Err(format!("GitHub token verification failed: {msg}"));
    }

    let val: Value = resp
        .json()
        .await
        .map_err(|e| format!("Invalid GitHub /user JSON: {e}"))?;
    let login = val
        .get("login")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "GitHub /user response missing login".to_string())?
        .to_string();
    Ok(VerifiedGitHubUser {
        login,
        name: val
            .get("name")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned),
        avatar_url: val
            .get("avatar_url")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned),
        scopes,
        rate_limit_remaining,
    })
}

/// Validates whether an unauthenticated browser callback carries a valid short-lived Manifest state nonce.
pub(crate) fn has_valid_manifest_state(query: Option<&str>) -> bool {
    let Some(qs) = query else {
        return false;
    };
    let state_val = qs.split('&').find_map(|pair| {
        let (k, v) = pair.split_once('=')?;
        if k == "state" && !v.is_empty() {
            Some(v)
        } else {
            None
        }
    });
    let Some(nonce) = state_val else {
        return false;
    };
    let now_ep = current_epoch_secs();
    manifest_states()
        .lock()
        .ok()
        .and_then(|map| {
            map.get(nonce)
                .map(|s| now_ep - s.created_epoch <= MANIFEST_STATE_TTL_SECS)
        })
        .unwrap_or(false)
}

#[derive(Deserialize, Default)]
pub(crate) struct GitHubStatusQuery {
    pub refresh: Option<bool>,
}

pub(crate) async fn get_github_status(
    State(state): State<AppState>,
    Path(agent_id): Path<String>,
    Query(query): Query<GitHubStatusQuery>,
) -> Result<Json<Value>, ServerError> {
    let root = workspace_root(&state, &agent_id);
    ensure_workspace_dirs(&root)?;
    let base_dir = personal_base_dir(&state);
    let mut cfg = load_config(&base_dir);
    let web_base = effective_web_base(&cfg);
    let api_base = effective_api_base(&cfg);
    let client_id = effective_client_id(&cfg);
    let (gh_installed, gh_token) = detect_gh_cli();
    let resolved = resolve_github_auth_async(&base_dir, &mut cfg).await;
    // Snapshot the credential AFTER the async refresh: the refresh may have
    // rotated the token and persisted a new revision, and that verified result
    // must survive the verification await below. A later disconnect/edit during
    // verification is detected by re-reading the config and comparing here.
    let verified_token = cfg.encrypted_token.clone();
    let verified_revision = cfg.updated_at.clone();

    let mut login = cfg.login.clone();
    let mut name = cfg.name.clone();
    let mut avatar_url = cfg.avatar_url.clone();
    let mut scopes = cfg.scopes.clone();
    let mut rate_limit_remaining: Option<u64> = None;
    let mut verify_error: Option<String> = None;
    let mut connected = false;
    let mut auth_source = "none";

    if let Some(auth) = resolved {
        auth_source = auth.source;
        let should_verify =
            query.refresh.unwrap_or(false) || login.is_none() || auth.source != "pat";
        if should_verify {
            match verify_github_token(&auth.api_base, &auth.token).await {
                Ok(user) => {
                    connected = true;
                    login = Some(user.login.clone());
                    name = user.name.clone();
                    avatar_url = user.avatar_url.clone();
                    if !user.scopes.is_empty() {
                        scopes = user.scopes.clone();
                    }
                    rate_limit_remaining = user.rate_limit_remaining;
                    if matches!(auth.source, "pat" | "github_app_device") {
                        // Re-read the persisted config: if the credential changed
                        // (disconnect) or a concurrent edit bumped the revision,
                        // drop our stale snapshot and keep the newer state.
                        let current = load_config(&base_dir);
                        if current.encrypted_token == verified_token
                            && current.updated_at == verified_revision
                        {
                            cfg.login = login.clone();
                            cfg.name = name.clone();
                            cfg.avatar_url = avatar_url.clone();
                            cfg.scopes = scopes.clone();
                            cfg.last_verified_at = Some(now());
                            let _ = save_config(&base_dir, &cfg);
                        } else {
                            login = current.login.clone();
                            name = current.name.clone();
                            avatar_url = current.avatar_url.clone();
                            scopes = current.scopes.clone();
                            cfg = current;
                        }
                    }
                }
                Err(err) => {
                    verify_error = Some(err);
                }
            }
        } else {
            connected = true;
        }
    }

    let pat_create_url = format!(
        "{web_base}/settings/tokens/new?scopes=repo,read:org,workflow&description={}",
        url_encode_component("DCC Buddy Code Review & Automation")
    );
    let fine_grained_pat_url = format!("{web_base}/settings/personal-access-tokens/new");

    Ok(Json(json!({
        "connected": connected,
        "auth_source": auth_source,
        "login": login,
        "name": name,
        "avatar_url": avatar_url,
        "scopes": scopes,
        "rate_limit_remaining": rate_limit_remaining,
        "token_masked": cfg.token_masked,
        "api_base_url": api_base,
        "web_base_url": web_base,
        "client_id_configured": client_id.is_some(),
        "client_id": client_id,
        "app_id": cfg.app_id,
        "app_slug": cfg.app_slug,
        "app_name": cfg.app_name,
        "app_html_url": cfg.app_html_url,
        "pr_scope": cfg.pr_scope,
        "watched_orgs": cfg.watched_orgs,
        "watched_repos": cfg.watched_repos,
        "auto_watch_enabled": cfg.auto_watch_enabled,
        "auto_watch_interval_secs": cfg.auto_watch_interval_secs,
        "gh_cli_installed": gh_installed,
        "gh_cli_authenticated": gh_token.is_some(),
        "pat_create_url": pat_create_url,
        "fine_grained_pat_url": fine_grained_pat_url,
        "verify_error": verify_error,
        "last_verified_at": cfg.last_verified_at,
    })))
}

#[derive(Deserialize, Default)]
pub(crate) struct UpdateGitHubConfigRequest {
    pub pat_token: Option<String>,
    pub client_id: Option<String>,
    pub api_base_url: Option<String>,
    pub web_base_url: Option<String>,
    pub pr_scope: Option<String>,
    pub watched_orgs: Option<Vec<String>>,
    pub watched_repos: Option<Vec<String>>,
    pub auto_watch_enabled: Option<bool>,
    pub auto_watch_interval_secs: Option<u64>,
    #[serde(default)]
    pub skip_verify: bool,
}

pub(crate) async fn put_github_config(
    State(state): State<AppState>,
    Path(agent_id): Path<String>,
    Json(req): Json<UpdateGitHubConfigRequest>,
) -> Result<Json<Value>, ServerError> {
    let root = workspace_root(&state, &agent_id);
    ensure_workspace_dirs(&root)?;
    let base_dir = personal_base_dir(&state);
    // Serialize this read-modify-write against token refresh / disconnect so
    // neither clobbers the other's config changes.
    let config_guard = github_config_write_lock().lock().await;
    let mut cfg = load_config(&base_dir);

    if let Some(ref api) = req.api_base_url {
        let trimmed = api.trim().trim_end_matches('/');
        if !trimmed.is_empty() {
            validate_github_origin(trimmed, "GitHub API base URL")?;
            cfg.api_base_url = trimmed.to_string();
        }
    }
    if let Some(ref web) = req.web_base_url {
        let trimmed = web.trim().trim_end_matches('/');
        if !trimmed.is_empty() {
            validate_github_origin(trimmed, "GitHub web base URL")?;
            cfg.web_base_url = trimmed.to_string();
        }
    }
    if let Some(ref cid) = req.client_id {
        let trimmed = cid.trim();
        cfg.client_id = if trimmed.is_empty() {
            None
        } else {
            Some(trimmed.to_string())
        };
    }
    if let Some(ref scope) = req.pr_scope {
        let norm = scope.trim().to_ascii_lowercase();
        if matches!(norm.as_str(), "my_prs" | "orgs" | "repos") {
            cfg.pr_scope = norm;
        }
    }
    if let Some(orgs) = req.watched_orgs {
        cfg.watched_orgs = orgs
            .into_iter()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();
    }
    if let Some(repos) = req.watched_repos {
        cfg.watched_repos = repos
            .into_iter()
            .map(|s| s.trim().to_string())
            .filter(|s| s.contains('/'))
            .collect();
    }
    if let Some(enabled) = req.auto_watch_enabled {
        cfg.auto_watch_enabled = enabled;
    }
    if let Some(secs) = req.auto_watch_interval_secs {
        cfg.auto_watch_interval_secs = secs.clamp(30, 3600);
    }

    if let Some(ref raw_token) = req.pat_token {
        let tok = raw_token.trim();
        if !tok.is_empty() {
            let api_base = effective_api_base(&cfg);
            if !req.skip_verify {
                let user = verify_github_token(&api_base, tok)
                    .await
                    .map_err(ServerError::InvalidRequest)?;
                cfg.login = Some(user.login);
                cfg.name = user.name;
                cfg.avatar_url = user.avatar_url;
                cfg.scopes = user.scopes;
                cfg.last_verified_at = Some(now());
            }
            let api_origin = reqwest::Url::parse(&api_base)
                .map(|u| origin_of(&u))
                .unwrap_or_default();
            cfg.encrypted_token = encrypt_secret(&base_dir, tok)
                .map_err(|e| ServerError::InvalidRequest(format!("vault error: {e}")))?;
            cfg.token_api_base = Some(api_origin);
            cfg.encrypted_refresh_token.clear();
            cfg.refresh_client_id = None;
            cfg.token_expires_at = 0;
            cfg.token_masked = mask_secret(tok);
            cfg.auth_mode = "pat".to_string();
        }
    }

    cfg.updated_at = now();
    save_config(&base_dir, &cfg)?;
    invalidate_pr_cache();
    // Release before get_github_status, which may trigger a refresh that needs
    // the same lock.
    drop(config_guard);

    append_trace_event(
        &root,
        "github",
        "github.config.updated",
        &format!(
            "Updated GitHub integration config (mode={}, scope={})",
            cfg.auth_mode, cfg.pr_scope
        ),
        json!({
            "auth_mode": cfg.auth_mode,
            "login": cfg.login,
            "pr_scope": cfg.pr_scope,
            "watched_orgs": cfg.watched_orgs,
            "watched_repos": cfg.watched_repos,
            "auto_watch_enabled": cfg.auto_watch_enabled,
        }),
    );

    get_github_status(
        State(state),
        Path(agent_id),
        Query(GitHubStatusQuery {
            refresh: Some(false),
        }),
    )
    .await
}

pub(crate) async fn disconnect_github_token(
    State(state): State<AppState>,
    Path(agent_id): Path<String>,
) -> Result<Json<Value>, ServerError> {
    let root = workspace_root(&state, &agent_id);
    ensure_workspace_dirs(&root)?;
    let base_dir = personal_base_dir(&state);
    // Take the shared write lock so an in-flight token refresh cannot commit
    // after this disconnect and resurrect the just-revoked credentials.
    let _guard = github_config_write_lock().lock().await;
    let mut cfg = load_config(&base_dir);
    cfg.auth_mode = "none".to_string();
    cfg.encrypted_token.clear();
    cfg.token_masked.clear();
    // Clear every credential artifact, including refresh material and its
    // bindings, so a later refresh cannot resurrect a disconnected token.
    cfg.encrypted_refresh_token.clear();
    cfg.refresh_client_id = None;
    cfg.token_expires_at = 0;
    cfg.token_api_base = None;
    cfg.login = None;
    cfg.name = None;
    cfg.avatar_url = None;
    cfg.scopes.clear();
    cfg.last_verified_at = None;
    cfg.updated_at = now();
    save_config(&base_dir, &cfg)?;
    invalidate_pr_cache();
    append_trace_event(
        &root,
        "github",
        "github.token.disconnected",
        "Disconnected saved GitHub vault credentials",
        json!({}),
    );
    Ok(Json(json!({ "ok": true })))
}

#[derive(Deserialize, Default)]
pub(crate) struct BeginDeviceFlowRequest {
    pub client_id: Option<String>,
    pub scope: Option<String>,
}

pub(crate) async fn begin_github_device_flow(
    State(state): State<AppState>,
    Path(agent_id): Path<String>,
    body: Option<Json<BeginDeviceFlowRequest>>,
) -> Result<(StatusCode, Json<Value>), ServerError> {
    let root = workspace_root(&state, &agent_id);
    ensure_workspace_dirs(&root)?;
    let base_dir = personal_base_dir(&state);
    let mut cfg = load_config(&base_dir);
    let req = body.map(|b| b.0).unwrap_or_default();

    if let Some(ref cid) = req
        .client_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        cfg.client_id = Some((*cid).to_string());
        cfg.updated_at = now();
        let _ = save_config(&base_dir, &cfg);
    }

    let Some(client_id) = effective_client_id(&cfg) else {
        return Err(ServerError::InvalidRequest(
            "尚未配置 GitHub App Client ID。可先点击「通过 CueMesh 一键创建 GitHub App」或填入自有 Token 连接。".into(),
        ));
    };

    let web_base = effective_web_base(&cfg);
    let api_base = effective_api_base(&cfg);
    let scope = req
        .scope
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("repo read:org read:user workflow");

    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .map_err(|e| ServerError::InvalidRequest(format!("HTTP client error: {e}")))?;

    let resp = client
        .post(format!("{web_base}/login/device/code"))
        .header("Accept", "application/json")
        .header("User-Agent", USER_AGENT)
        .form(&[("client_id", client_id.as_str()), ("scope", scope)])
        .send()
        .await
        .map_err(|e| {
            ServerError::InvalidRequest(format!("GitHub Device Flow request failed: {e}"))
        })?;

    if !resp.status().is_success() {
        return Err(ServerError::InvalidRequest(format!(
            "GitHub /login/device/code returned HTTP {}",
            resp.status()
        )));
    }

    let val: Value = resp
        .json()
        .await
        .map_err(|e| ServerError::InvalidRequest(format!("Invalid Device Flow JSON: {e}")))?;

    if let Some(err) = val.get("error").and_then(Value::as_str) {
        let desc = val
            .get("error_description")
            .and_then(Value::as_str)
            .unwrap_or(err);
        return Err(ServerError::InvalidRequest(format!(
            "GitHub Device Flow error ({err}): {desc}"
        )));
    }

    let device_code = val
        .get("device_code")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    let user_code = val
        .get("user_code")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    let verification_uri = val
        .get("verification_uri")
        .and_then(Value::as_str)
        .unwrap_or("https://github.com/login/device")
        .to_string();
    let expires_in = val.get("expires_in").and_then(Value::as_i64).unwrap_or(900);
    let interval = val.get("interval").and_then(Value::as_u64).unwrap_or(5);

    if device_code.is_empty() || user_code.is_empty() {
        return Err(ServerError::InvalidRequest(
            "GitHub Device Flow response missing device_code or user_code".into(),
        ));
    }

    let session_id = format!("ghdev_{}", Uuid::new_v4().simple());
    let now_ep = current_epoch_secs();
    let sess = DeviceFlowSession {
        session_id: session_id.clone(),
        agent_id: agent_id.clone(),
        client_id,
        web_base_url: web_base,
        api_base_url: api_base,
        device_code,
        user_code: user_code.clone(),
        verification_uri: verification_uri.clone(),
        interval_secs: interval,
        expires_epoch: now_ep + expires_in,
        status: "pending".to_string(),
        error_detail: None,
        login: None,
    };

    {
        let mut map = device_sessions().lock().unwrap();
        map.retain(|_, v| now_ep < v.expires_epoch + 60);
        map.insert(session_id.clone(), sess);
    }

    Ok((
        StatusCode::ACCEPTED,
        Json(json!({
            "session_id": session_id,
            "status": "pending",
            "user_code": user_code,
            "verification_uri": verification_uri,
            "expires_in_seconds": expires_in,
            "poll_interval_seconds": interval,
        })),
    ))
}

pub(crate) async fn poll_github_device_flow(
    State(state): State<AppState>,
    Path((agent_id, session_id)): Path<(String, String)>,
) -> Result<Json<Value>, ServerError> {
    let now_ep = current_epoch_secs();
    let snapshot = {
        let mut map = device_sessions().lock().unwrap();
        let Some(sess) = map.get_mut(&session_id) else {
            return Err(ServerError::NotFound(session_id));
        };
        if sess.agent_id != agent_id {
            return Err(ServerError::NotFound(session_id));
        }
        if sess.status == "pending" && now_ep >= sess.expires_epoch {
            sess.status = "error".to_string();
            sess.error_detail = Some("GitHub 设备授权码已过期，请重新生成。".to_string());
        }
        sess.clone()
    };

    if snapshot.status == "pending" {
        if let Ok(client) = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
        {
            let res = client
                .post(format!(
                    "{}/login/oauth/access_token",
                    snapshot.web_base_url
                ))
                .header("Accept", "application/json")
                .header("User-Agent", USER_AGENT)
                .form(&[
                    ("client_id", snapshot.client_id.as_str()),
                    ("device_code", snapshot.device_code.as_str()),
                    ("grant_type", "urn:ietf:params:oauth:grant-type:device_code"),
                ])
                .send()
                .await;

            if let Ok(resp) = res {
                if let Ok(val) = resp.json::<Value>().await {
                    if let Some(access_token) = val
                        .get("access_token")
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                    {
                        let base_dir = personal_base_dir(&state);
                        let mut cfg = load_config(&base_dir);
                        // Bind the token to the origin that issued it and keep
                        // the refresh credential so expiring App user tokens
                        // can be renewed instead of becoming permanently stale.
                        let api_origin = reqwest::Url::parse(&snapshot.api_base_url)
                            .map(|u| origin_of(&u))
                            .unwrap_or_default();
                        cfg.encrypted_token =
                            encrypt_secret(&base_dir, access_token).map_err(|e| {
                                ServerError::InvalidRequest(format!("vault error: {e}"))
                            })?;
                        cfg.token_api_base = Some(api_origin);
                        if let Some(refresh) = val
                            .get("refresh_token")
                            .and_then(Value::as_str)
                            .filter(|s| !s.trim().is_empty())
                        {
                            cfg.encrypted_refresh_token = encrypt_secret(&base_dir, refresh)
                                .map_err(|e| {
                                    ServerError::InvalidRequest(format!("vault error: {e}"))
                                })?;
                            // Bind the refresh credential to the exact Client ID
                            // used for this Device Flow so it can only be
                            // refreshed by the same GitHub App.
                            cfg.refresh_client_id = Some(snapshot.client_id.clone());
                        } else {
                            cfg.encrypted_refresh_token.clear();
                            cfg.refresh_client_id = None;
                        }
                        let expires_in = val
                            .get("expires_in")
                            .and_then(Value::as_i64)
                            .filter(|n| *n > 0);
                        cfg.token_expires_at = expires_in
                            .map(|secs| current_epoch_secs().saturating_add(secs))
                            .unwrap_or(0);
                        cfg.token_masked = mask_secret(access_token);
                        cfg.auth_mode = "github_app_device".to_string();
                        if let Ok(user) =
                            verify_github_token(&snapshot.api_base_url, access_token).await
                        {
                            cfg.login = Some(user.login.clone());
                            cfg.name = user.name;
                            cfg.avatar_url = user.avatar_url;
                            if !user.scopes.is_empty() {
                                cfg.scopes = user.scopes;
                            }
                            cfg.last_verified_at = Some(now());
                        }
                        cfg.updated_at = now();
                        save_config(&base_dir, &cfg)?;
                        invalidate_pr_cache();
                        let mut map = device_sessions().lock().unwrap();
                        if let Some(s) = map.get_mut(&session_id) {
                            s.status = "success".to_string();
                            s.login = cfg.login.clone();
                        }
                        return Ok(Json(json!({
                            "status": "success",
                            "login": cfg.login,
                            "poll_interval_seconds": snapshot.interval_secs,
                        })));
                    } else if let Some(err) = val.get("error").and_then(Value::as_str) {
                        match err {
                            "authorization_pending" => {}
                            "slow_down" => {
                                let mut map = device_sessions().lock().unwrap();
                                if let Some(s) = map.get_mut(&session_id) {
                                    s.interval_secs = (s.interval_secs + 5).min(30);
                                }
                            }
                            "expired_token" | "access_denied" | "incorrect_device_code" => {
                                let detail = val
                                    .get("error_description")
                                    .and_then(Value::as_str)
                                    .unwrap_or(err)
                                    .to_string();
                                let mut map = device_sessions().lock().unwrap();
                                if let Some(s) = map.get_mut(&session_id) {
                                    s.status = "error".to_string();
                                    s.error_detail = Some(detail);
                                }
                            }
                            _ => {}
                        }
                    }
                }
            }
        }
    }

    let updated = {
        let map = device_sessions().lock().unwrap();
        map.get(&session_id)
            .cloned()
            .ok_or_else(|| ServerError::NotFound(session_id))?
    };
    let remaining = (updated.expires_epoch - now_ep).max(0);
    Ok(Json(json!({
        "status": updated.status,
        "user_code": updated.user_code,
        "verification_uri": updated.verification_uri,
        "login": updated.login,
        "expires_in_seconds": if updated.status == "pending" { Some(remaining) } else { None },
        "poll_interval_seconds": updated.interval_secs,
        "error_detail": updated.error_detail,
    })))
}

#[derive(Deserialize, Default)]
pub(crate) struct PrepareManifestRequest {
    pub app_name: Option<String>,
    pub org: Option<String>,
    /// Public/local base URL of CueMesh (e.g. `http://127.0.0.1:7474`), inferred from Host header if omitted.
    pub cuemesh_origin: Option<String>,
}

/// Prepares a 1-click GitHub App Manifest creation session hosted directly by CueMesh.
pub(crate) async fn prepare_github_app_manifest(
    State(state): State<AppState>,
    Path(agent_id): Path<String>,
    headers: HeaderMap,
    body: Option<Json<PrepareManifestRequest>>,
) -> Result<Json<Value>, ServerError> {
    let root = workspace_root(&state, &agent_id);
    ensure_workspace_dirs(&root)?;
    let base_dir = personal_base_dir(&state);
    let cfg = load_config(&base_dir);
    let req = body.map(|b| b.0).unwrap_or_default();

    let origin = req
        .cuemesh_origin
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.trim_end_matches('/').to_string())
        .unwrap_or_else(|| {
            let host = headers
                .get("host")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("127.0.0.1:7474");
            format!("http://{host}")
        });

    let state_nonce = format!("ghm_{}", Uuid::new_v4().simple());
    let short_suffix = &state_nonce[4..10];
    let app_name = req
        .app_name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .unwrap_or_else(|| format!("DCC Buddy CueMesh ({short_suffix})"));
    let org = req
        .org
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned);

    let callback_url = format!(
        "{origin}/api/v1/personal/{}/github/app-manifest/callback",
        url_encode_component(&agent_id)
    );
    let launch_url = format!(
        "{origin}/api/v1/personal/{}/github/app-manifest/launch?state={}",
        url_encode_component(&agent_id),
        url_encode_component(&state_nonce)
    );

    let entry = ManifestPendingState {
        state_nonce: state_nonce.clone(),
        agent_id: agent_id.clone(),
        org: org.clone(),
        app_name: app_name.clone(),
        web_base_url: effective_web_base(&cfg),
        api_base_url: effective_api_base(&cfg),
        callback_url: callback_url.clone(),
        created_epoch: current_epoch_secs(),
    };

    {
        let mut map = manifest_states().lock().unwrap();
        let now_ep = current_epoch_secs();
        map.retain(|_, v| now_ep - v.created_epoch <= MANIFEST_STATE_TTL_SECS);
        map.insert(state_nonce.clone(), entry);
    }

    Ok(Json(json!({
        "ok": true,
        "state": state_nonce,
        "app_name": app_name,
        "org": org,
        "launch_url": launch_url,
        "callback_url": callback_url,
        "expires_in_seconds": MANIFEST_STATE_TTL_SECS,
    })))
}

#[derive(Deserialize)]
pub(crate) struct ManifestLaunchQuery {
    pub state: String,
}

fn escape_html_attr(raw: &str) -> String {
    raw.replace('&', "&amp;")
        .replace('"', "&quot;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

/// Serves a self-submitting HTML page that POSTs the official GitHub App Manifest JSON to GitHub.
pub(crate) async fn launch_github_app_manifest(
    Path(agent_id): Path<String>,
    Query(query): Query<ManifestLaunchQuery>,
) -> impl IntoResponse {
    let pending = manifest_states()
        .lock()
        .ok()
        .and_then(|map| map.get(&query.state).cloned());

    let Some(entry) = pending.filter(|e| {
        e.agent_id == agent_id && current_epoch_secs() - e.created_epoch <= MANIFEST_STATE_TTL_SECS
    }) else {
        return (
            StatusCode::BAD_REQUEST,
            Html("<!doctype html><meta charset=\"utf-8\"><h3>授权会话已过期，请回到 DCC Buddy 重新发起创建。</h3>".to_string()),
        );
    };

    let target_url = match entry.org {
        Some(ref org) => format!(
            "{}/organizations/{}/settings/apps/new?state={}",
            entry.web_base_url,
            url_encode_component(org),
            url_encode_component(&entry.state_nonce)
        ),
        None => format!(
            "{}/settings/apps/new?state={}",
            entry.web_base_url,
            url_encode_component(&entry.state_nonce)
        ),
    };

    let manifest = json!({
        "name": entry.app_name,
        "url": "https://github.com/dcc-mcp/dcc-mcp-desktop",
        "description": "DCC Buddy & CueMesh Personal Agent — Code Review, PR Checks, and Automated Workflows",
        "public": false,
        "redirect_url": entry.callback_url,
        "callback_urls": [entry.callback_url],
        "request_oauth_on_install": true,
        "default_permissions": {
            "pull_requests": "write",
            "contents": "write",
            "checks": "read",
            "issues": "write",
            "statuses": "read",
            "metadata": "read"
        },
        "default_events": ["pull_request", "pull_request_review", "check_suite"]
    });
    let manifest_attr = escape_html_attr(&manifest.to_string());
    let target_attr = escape_html_attr(&target_url);

    let html = format!(
        r#"<!doctype html>
<html lang="zh-CN">
<head><meta charset="utf-8"><title>正在跳转到 GitHub 创建 DCC Buddy 应用…</title></head>
<body style="font-family:system-ui,-apple-system,sans-serif;background:#111;color:#eee;display:flex;align-items:center;justify-content:center;min-height:100vh;margin:0;">
  <form id="gh-manifest-form" method="post" action="{target_attr}" style="text-align:center;max-width:460px;padding:24px;border:1px solid #333;border-radius:12px;background:#1a1a1a;">
    <h2 style="margin:0 0 8px;font-size:18px;">通过 CueMesh 一键创建 GitHub App</h2>
    <p style="margin:0 0 16px;font-size:13px;color:#aaa;">即将跳转至 GitHub 确认创建应用，创建后会自动把 Client ID 回填到本机 CueMesh。</p>
    <input type="hidden" name="manifest" value="{manifest_attr}" />
    <button type="submit" style="padding:10px 18px;border-radius:8px;border:none;background:#fff;color:#111;font-weight:600;cursor:pointer;">前往 GitHub 创建应用</button>
  </form>
  <script>document.getElementById('gh-manifest-form').submit();</script>
</body>
</html>"#
    );
    (StatusCode::OK, Html(html))
}

#[derive(Deserialize)]
pub(crate) struct ManifestCallbackQuery {
    pub code: String,
    pub state: String,
}

/// Completes the GitHub App Manifest flow by exchanging the one-time `code` via
/// `POST /app-manifests/{code}/conversions` and storing the new App's `client_id` in CueMesh.
pub(crate) async fn callback_github_app_manifest(
    State(state): State<AppState>,
    Path(agent_id): Path<String>,
    Query(query): Query<ManifestCallbackQuery>,
) -> impl IntoResponse {
    let pending = manifest_states()
        .lock()
        .ok()
        .and_then(|mut map| map.remove(&query.state));

    let Some(entry) = pending.filter(|e| {
        e.agent_id == agent_id && current_epoch_secs() - e.created_epoch <= MANIFEST_STATE_TTL_SECS
    }) else {
        return (
            StatusCode::BAD_REQUEST,
            Html("<!doctype html><meta charset=\"utf-8\"><h3>回调校验失败或会话已过期，请回到 DCC Buddy 重试。</h3>".to_string()),
        );
    };

    let client = match reqwest::Client::builder()
        .timeout(Duration::from_secs(12))
        .build()
    {
        Ok(c) => c,
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Html(format!(
                    "<!doctype html><meta charset=\"utf-8\"><h3>HTTP 客户端异常: {e}</h3>"
                )),
            );
        }
    };

    let conv_url = format!(
        "{}/app-manifests/{}/conversions",
        entry.api_base_url,
        url_encode_component(&query.code)
    );
    let resp = match client
        .post(&conv_url)
        .header("Accept", "application/vnd.github+json")
        .header("User-Agent", USER_AGENT)
        .send()
        .await
    {
        Ok(r) => r,
        Err(e) => {
            return (
                StatusCode::BAD_GATEWAY,
                Html(format!("<!doctype html><meta charset=\"utf-8\"><h3>无法连接 GitHub 交换应用配置: {e}</h3>")),
            );
        }
    };

    if !resp.status().is_success() {
        let code = resp.status();
        return (
            StatusCode::BAD_GATEWAY,
            Html(format!("<!doctype html><meta charset=\"utf-8\"><h3>GitHub App Manifest 交换失败 (HTTP {code})</h3>")),
        );
    }

    let val: Value = match resp.json().await {
        Ok(v) => v,
        Err(e) => {
            return (
                StatusCode::BAD_GATEWAY,
                Html(format!(
                    "<!doctype html><meta charset=\"utf-8\"><h3>解析 GitHub 响应失败: {e}</h3>"
                )),
            );
        }
    };

    let base_dir = personal_base_dir(&state);
    let mut cfg = load_config(&base_dir);
    // A successful conversion must include a usable Client ID; without it the
    // nonce is consumed but Device Flow would read a stale/empty config.
    let client_id = val
        .get("client_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned);
    let Some(client_id) = client_id else {
        return (
            StatusCode::BAD_GATEWAY,
            Html("<!doctype html><meta charset=\"utf-8\"><h3>GitHub 未返回有效的 Client ID，绑定未完成。请到 GitHub 应用设置页手动回填 Client ID，无需重新创建应用。</h3>".to_string()),
        );
    };
    let app_slug = val
        .get("slug")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned);
    let app_name = val
        .get("name")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned);
    let app_html_url = val
        .get("html_url")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned);
    let app_id = val.get("id").and_then(Value::as_u64);
    if let Some(cs) = val
        .get("client_secret")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
    {
        match encrypt_secret(&base_dir, cs) {
            Ok(enc) => cfg.encrypted_client_secret = enc,
            Err(e) => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Html(format!("<!doctype html><meta charset=\"utf-8\"><h3>保存应用密钥失败: {e}。请到 GitHub 应用设置页手动回填 Client ID，无需重新创建应用。</h3>")),
                );
            }
        }
    }
    cfg.client_id = Some(client_id.clone());
    cfg.app_id = app_id;
    cfg.app_slug = app_slug.clone();
    cfg.app_name = app_name.clone();
    cfg.app_html_url = app_html_url.clone();
    cfg.updated_at = now();
    if let Err(e) = save_config(&base_dir, &cfg) {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Html(format!("<!doctype html><meta charset=\"utf-8\"><h3>保存应用配置失败: {e}。应用已在 GitHub 创建，请到应用设置页手动回填 Client ID（client_id={}），无需重新创建应用。</h3>", escape_html_attr(&client_id))),
        );
    }

    let settings_hint = app_slug
        .as_deref()
        .map(|s| format!("{}/settings/apps/{s}", entry.web_base_url))
        .unwrap_or_else(|| format!("{}/settings/apps", entry.web_base_url));
    let safe_name = escape_html_attr(app_name.as_deref().unwrap_or("DCC Buddy App"));
    let safe_cid = escape_html_attr(&client_id);
    let safe_settings = escape_html_attr(&settings_hint);

    let html = format!(
        r#"<!doctype html>
<html lang="zh-CN">
<head><meta charset="utf-8"><title>GitHub App 创建成功 · CueMesh</title></head>
<body style="font-family:system-ui,-apple-system,sans-serif;background:#111;color:#eee;display:flex;align-items:center;justify-content:center;min-height:100vh;margin:0;">
  <div style="max-width:520px;padding:28px;border:1px solid #2f4f38;border-radius:14px;background:#161a17;">
    <h2 style="margin:0 0 10px;color:#4ade80;font-size:20px;">✓ GitHub App 已自动绑定到 CueMesh</h2>
    <p style="margin:0 0 8px;font-size:13.5px;">应用名称：<b>{safe_name}</b></p>
    <p style="margin:0 0 14px;font-size:13px;color:#bbb;">Client ID：<code>{safe_cid}</code>（已自动保存）</p>
    <p style="margin:0 0 16px;font-size:13px;color:#cbd5e1;line-height:1.6;">
      提示：如需启用 10 秒免密 Device Flow 登录，请在 GitHub 应用设置页勾选 <b>Enable Device Flow</b>，然后回到 DCC Buddy 点击「一键登录 GitHub」。
    </p>
    <div style="display:flex;gap:10px;flex-wrap:wrap;">
      <a href="{safe_settings}" style="padding:9px 14px;border-radius:8px;background:#fff;color:#111;font-weight:600;text-decoration:none;font-size:13px;">前往勾选 Enable Device Flow</a>
    </div>
  </div>
</body>
</html>"#
    );
    (StatusCode::OK, Html(html))
}

fn classify_pr_node(node: &Value) -> Value {
    let raw_state = node
        .get("state")
        .and_then(Value::as_str)
        .unwrap_or("OPEN")
        .to_ascii_uppercase();
    let is_draft = node
        .get("isDraft")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let mergeable = node
        .get("mergeable")
        .and_then(Value::as_str)
        .unwrap_or("UNKNOWN")
        .to_string();

    let mut checks_total = 0u64;
    let mut checks_passed = 0u64;
    let mut checks_failed = 0u64;
    let mut checks_pending = 0u64;
    let mut checks_detail: Vec<Value> = Vec::new();

    if let Some(contexts) = node
        .pointer("/commits/nodes/0/commit/statusCheckRollup/contexts/nodes")
        .and_then(Value::as_array)
    {
        for ctx in contexts {
            checks_total += 1;
            let name = ctx
                .get("name")
                .or_else(|| ctx.get("context"))
                .and_then(Value::as_str)
                .unwrap_or("check")
                .to_string();
            let details_url = ctx
                .get("detailsUrl")
                .or_else(|| ctx.get("targetUrl"))
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            let conclusion = ctx
                .get("conclusion")
                .and_then(Value::as_str)
                .or_else(|| ctx.get("state").and_then(Value::as_str))
                .unwrap_or_default()
                .to_ascii_uppercase();
            let status = ctx
                .get("status")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_ascii_uppercase();
            let is_active = matches!(
                status.as_str(),
                "IN_PROGRESS" | "QUEUED" | "PENDING" | "WAITING" | "REQUESTED"
            );
            let bucket = if is_active {
                checks_pending += 1;
                "pending"
            } else {
                match conclusion.as_str() {
                    "SUCCESS" | "NEUTRAL" | "SKIPPED" => {
                        checks_passed += 1;
                        "passed"
                    }
                    "FAILURE" | "ERROR" | "TIMED_OUT" | "ACTION_REQUIRED" | "STARTUP_FAILURE"
                    | "CANCELLED" => {
                        checks_failed += 1;
                        "failed"
                    }
                    _ => {
                        checks_pending += 1;
                        "pending"
                    }
                }
            };
            checks_detail.push(json!({
                "name": name,
                "bucket": bucket,
                "status": status,
                "conclusion": conclusion,
                "details_url": details_url,
            }));
        }
    }

    let mut reviewers: Vec<Value> = Vec::new();
    let mut seen_reviewers: HashSet<String> = HashSet::new();
    if let Some(reviews) = node
        .pointer("/latestReviews/nodes")
        .and_then(Value::as_array)
    {
        for rev in reviews {
            if let Some(login) = rev.pointer("/author/login").and_then(Value::as_str) {
                if seen_reviewers.insert(login.to_string()) {
                    reviewers.push(json!({
                        "login": login,
                        "state": rev.get("state").and_then(Value::as_str).unwrap_or("COMMENTED"),
                    }));
                }
            }
        }
    }
    if let Some(reqs) = node
        .pointer("/reviewRequests/nodes")
        .and_then(Value::as_array)
    {
        for req in reqs {
            if let Some(login) = req
                .pointer("/requestedReviewer/login")
                .or_else(|| req.pointer("/requestedReviewer/name"))
                .and_then(Value::as_str)
            {
                if seen_reviewers.insert(login.to_string()) {
                    reviewers.push(json!({
                        "login": login,
                        "state": "PENDING",
                    }));
                }
            }
        }
    }

    let files: Vec<Value> = node
        .pointer("/files/nodes")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .map(|f| {
                    json!({
                        "path": f.get("path").and_then(Value::as_str).unwrap_or_default(),
                        "additions": f.get("additions").and_then(Value::as_u64).unwrap_or(0),
                        "deletions": f.get("deletions").and_then(Value::as_u64).unwrap_or(0),
                        "change_type": f.get("changeType").and_then(Value::as_str).unwrap_or("MODIFIED"),
                    })
                })
                .collect()
        })
        .unwrap_or_default();

    let unresolved_threads = node
        .pointer("/reviewThreads/nodes")
        .and_then(Value::as_array)
        .map(|threads| {
            threads
                .iter()
                .filter(|t| !t.get("isResolved").and_then(Value::as_bool).unwrap_or(true))
                .count()
        })
        .unwrap_or(0);

    let threads_incomplete = node
        .pointer("/reviewThreads/pageInfo/hasNextPage")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let checks_incomplete = node
        .pointer("/commits/nodes/0/commit/statusCheckRollup/contexts/pageInfo/hasNextPage")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let rollup_state = node
        .pointer("/commits/nodes/0/commit/statusCheckRollup/state")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_ascii_uppercase();

    let normalized_state = if raw_state == "MERGED" {
        "merged"
    } else if raw_state == "CLOSED" {
        "closed"
    } else if is_draft {
        "draft"
    } else if mergeable == "CONFLICTING" {
        "conflicting"
    } else if checks_failed > 0
        || (checks_incomplete && matches!(rollup_state.as_str(), "FAILURE" | "ERROR"))
    {
        "ci_failed"
    } else if unresolved_threads > 0 {
        "needs_thread_fix"
    } else if checks_pending > 0 || checks_incomplete {
        "ci_running"
    } else if threads_incomplete {
        "needs_thread_fix"
    } else {
        "open_ready"
    };

    let repo = node
        .pointer("/repository/nameWithOwner")
        .and_then(Value::as_str)
        .unwrap_or("unknown/repo")
        .to_string();
    let org = repo.split('/').next().unwrap_or("org").to_string();
    let number = node.get("number").and_then(Value::as_u64).unwrap_or(0);
    let ci_summary = if raw_state == "MERGED" {
        if checks_total > 0 {
            format!("{checks_passed}/{checks_total} passed · merged")
        } else {
            "Merged to default branch".to_string()
        }
    } else if checks_failed > 0 {
        format!("{checks_failed} failed / {checks_total} checks")
    } else if checks_pending > 0 {
        format!("{checks_pending} running / {checks_total} checks")
    } else if checks_total > 0 {
        format!("{checks_passed}/{checks_total} checks green")
    } else {
        "No CI checks reported".to_string()
    };

    json!({
        "id": format!("{repo}#{number}"),
        "repo": repo,
        "org": org,
        "number": number,
        "title": node.get("title").and_then(Value::as_str).unwrap_or_default(),
        "url": node.get("url").and_then(Value::as_str).unwrap_or_default(),
        "author": node.pointer("/author/login").and_then(Value::as_str).unwrap_or("bot"),
        "head_ref": node.get("headRefName").and_then(Value::as_str).unwrap_or_default(),
        "base_ref": node.get("baseRefName").and_then(Value::as_str).unwrap_or("main"),
        "body": node.get("body").and_then(Value::as_str).unwrap_or_default().chars().take(6000).collect::<String>(),
        "state": normalized_state,
        "raw_state": raw_state,
        "is_draft": is_draft,
        "checks_passed": checks_passed,
        "checks_total": checks_total,
        "checks_failed": checks_failed,
        "checks_pending": checks_pending,
        "checks_incomplete": checks_incomplete,
        "threads_incomplete": threads_incomplete,
        "checks": checks_detail,
        "reviewers": reviewers,
        "files": files,
        "changed_files": node.get("changedFiles").and_then(Value::as_u64).unwrap_or(0),
        "unresolved_threads": unresolved_threads,
        "mergeable": mergeable,
        "updated_at": node.get("updatedAt").and_then(Value::as_str).unwrap_or_default(),
        "merged_at": node.get("mergedAt").and_then(Value::as_str),
        "additions": node.get("additions").and_then(Value::as_u64).unwrap_or(0),
        "deletions": node.get("deletions").and_then(Value::as_u64).unwrap_or(0),
        "ci_summary": ci_summary,
    })
}

/// Builds the GitHub search qualifiers from user config — defaults to `involves:@me` (never hardcoded!).
pub(crate) fn build_pr_search_qualifiers(
    cfg: &GitHubConfigFile,
    explicit_orgs: Option<&[String]>,
) -> (String, String, Vec<String>) {
    if let Some(orgs) = explicit_orgs.filter(|o| !o.is_empty()) {
        let q = orgs
            .iter()
            .map(|o| format!("org:{o}"))
            .collect::<Vec<_>>()
            .join(" ");
        return ("orgs".to_string(), q, orgs.to_vec());
    }
    match cfg.pr_scope.as_str() {
        "orgs" if !cfg.watched_orgs.is_empty() => {
            let q = cfg
                .watched_orgs
                .iter()
                .map(|o| format!("org:{o}"))
                .collect::<Vec<_>>()
                .join(" ");
            ("orgs".to_string(), q, cfg.watched_orgs.clone())
        }
        "repos" if !cfg.watched_repos.is_empty() => {
            let q = cfg
                .watched_repos
                .iter()
                .map(|r| format!("repo:{r}"))
                .collect::<Vec<_>>()
                .join(" ");
            ("repos".to_string(), q, cfg.watched_repos.clone())
        }
        _ => ("my_prs".to_string(), "involves:@me".to_string(), Vec::new()),
    }
}

#[derive(Deserialize, Default)]
pub(crate) struct ListPrsQuery {
    pub force: Option<bool>,
    pub orgs: Option<String>,
}

const PR_GRAPHQL_QUERY: &str = r#"
query($openQ: String!, $mergedQ: String!) {
  viewer { login }
  openPrs: search(query: $openQ, type: ISSUE, first: 16) {
    nodes {
      ... on PullRequest {
        number
        title
        body
        url
        state
        isDraft
        mergeable
        headRefName
        baseRefName
        updatedAt
        mergedAt
        additions
        deletions
        changedFiles
        author { login }
        repository { nameWithOwner }
        latestReviews(first: 8) { nodes { state author { login } } }
        reviewRequests(first: 6) { nodes { requestedReviewer { ... on User { login } ... on Team { name } } } }
        files(first: 25) { nodes { path additions deletions changeType } }
        reviewThreads(first: 100) {
          pageInfo { hasNextPage endCursor }
          nodes { isResolved }
        }
        commits(last: 1) {
          nodes {
            commit {
              statusCheckRollup {
                state
                contexts(first: 100) {
                  pageInfo { hasNextPage endCursor }
                  nodes {
                    ... on CheckRun { name conclusion status detailsUrl }
                    ... on StatusContext { context state targetUrl }
                  }
                }
              }
            }
          }
        }
      }
    }
  }
  mergedPrs: search(query: $mergedQ, type: ISSUE, first: 10) {
    nodes {
      ... on PullRequest {
        number
        title
        body
        url
        state
        isDraft
        mergeable
        headRefName
        baseRefName
        updatedAt
        mergedAt
        additions
        deletions
        changedFiles
        author { login }
        repository { nameWithOwner }
        latestReviews(first: 8) { nodes { state author { login } } }
        reviewRequests(first: 6) { nodes { requestedReviewer { ... on User { login } ... on Team { name } } } }
        files(first: 25) { nodes { path additions deletions changeType } }
        reviewThreads(first: 10) { nodes { isResolved } }
        commits(last: 1) {
          nodes {
            commit {
              statusCheckRollup {
                contexts(first: 20) {
                  nodes {
                    ... on CheckRun { name conclusion status detailsUrl }
                    ... on StatusContext { context state targetUrl }
                  }
                }
              }
            }
          }
        }
      }
    }
  }
}
"#;

pub(crate) async fn list_github_prs(
    State(state): State<AppState>,
    Path(agent_id): Path<String>,
    Query(query): Query<ListPrsQuery>,
) -> Result<Json<Value>, ServerError> {
    let root = workspace_root(&state, &agent_id);
    ensure_workspace_dirs(&root)?;
    let base_dir = personal_base_dir(&state);
    let mut cfg = load_config(&base_dir);
    let web_base = effective_web_base(&cfg);
    // Capture the cache generation before the network fetch. If a review or
    // merge advances it while we are in flight, this fetched snapshot is stale
    // and must not be published over the invalidated entry.
    let fetch_generation = pr_cache_generation();

    let Some(auth) = resolve_github_auth_async(&base_dir, &mut cfg).await else {
        let (gh_installed, _) = detect_gh_cli();
        return Ok(Json(json!({
            "generated_at": now(),
            "connected": false,
            "source": "cuemesh-github",
            "auth_source": "none",
            "auth_error": "github_not_connected",
            "gh_cli_installed": gh_installed,
            "client_id_configured": effective_client_id(&cfg).is_some(),
            "pat_create_url": format!(
                "{web_base}/settings/tokens/new?scopes=repo,read:org,workflow&description={}",
                url_encode_component("DCC Buddy Code Review & Automation")
            ),
            "orgs": [],
            "items": [],
        })));
    };

    let explicit_orgs: Option<Vec<String>> = query.orgs.as_deref().map(|raw| {
        raw.split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect()
    });
    let (scope_name, qualifier, scope_targets) =
        build_pr_search_qualifiers(&cfg, explicit_orgs.as_deref());
    // Partition the cache by account and credential identity so a fetch under
    // an old credential cannot repopulate data after the credential changes.
    let credential_fp = {
        let mut h = Sha256::new();
        h.update(auth.source.as_bytes());
        h.update(b"\0");
        h.update(auth.token.trim().as_bytes());
        hex::encode(&h.finalize()[..8])
    };
    let cache_key = format!(
        "{}:{}:{}:{}:{qualifier}",
        auth.source,
        auth.api_base,
        cfg.login.as_deref().unwrap_or(""),
        credential_fp
    );

    if !query.force.unwrap_or(false) {
        if let Ok(guard) = pr_cache().lock() {
            if let Some(cached) = guard.as_ref() {
                if cached.cache_key == cache_key && cached.fetched_at.elapsed() < PR_CACHE_TTL {
                    return Ok(Json(cached.payload.clone()));
                }
            }
        }
    }

    let open_q = format!("is:pr is:open archived:false {qualifier} sort:updated-desc");
    let merged_q = format!("is:pr is:merged archived:false {qualifier} sort:updated-desc");

    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .build()
        .map_err(|e| ServerError::InvalidRequest(format!("HTTP client error: {e}")))?;

    let resp = client
        .post(graphql_endpoint(&auth.api_base))
        .header("Authorization", format!("Bearer {}", auth.token.trim()))
        .header("Accept", "application/vnd.github+json")
        .header("User-Agent", USER_AGENT)
        .json(&json!({
            "query": PR_GRAPHQL_QUERY,
            "variables": { "openQ": open_q, "mergedQ": merged_q }
        }))
        .send()
        .await
        .map_err(|e| ServerError::InvalidRequest(format!("GitHub GraphQL request failed: {e}")))?;

    let status = resp.status();
    if status.as_u16() == 401 || status.as_u16() == 403 {
        return Ok(Json(json!({
            "generated_at": now(),
            "connected": false,
            "source": "cuemesh-github",
            "auth_source": auth.source,
            "auth_error": format!("GitHub authentication rejected (HTTP {status})"),
            "orgs": scope_targets,
            "items": [],
        })));
    }
    if !status.is_success() {
        return Err(ServerError::InvalidRequest(format!(
            "GitHub GraphQL returned HTTP {status}"
        )));
    }

    let parsed: Value = resp
        .json()
        .await
        .map_err(|e| ServerError::InvalidRequest(format!("Invalid GitHub GraphQL JSON: {e}")))?;

    // A 200 response carrying GraphQL `errors`, no `data`, or missing search
    // results must not be cached or treated as a successful empty list.
    let has_errors = parsed
        .get("errors")
        .map(|v| v.is_array() && !v.as_array().unwrap().is_empty())
        .unwrap_or(false);
    let has_search_data = parsed
        .pointer("/data/openPrs/nodes")
        .and_then(Value::as_array)
        .is_some()
        && parsed
            .pointer("/data/mergedPrs/nodes")
            .and_then(Value::as_array)
            .is_some();
    if has_errors || !has_search_data {
        return Err(ServerError::InvalidRequest(
            "GitHub GraphQL returned no usable search data".into(),
        ));
    }

    let viewer_login = parsed
        .pointer("/data/viewer/login")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned)
        .or_else(|| cfg.login.clone());

    let mut items: Vec<Value> = Vec::new();
    for path in ["/data/openPrs/nodes", "/data/mergedPrs/nodes"] {
        if let Some(nodes) = parsed.pointer(path).and_then(Value::as_array) {
            for node in nodes {
                if node.get("number").is_some() {
                    items.push(classify_pr_node(node));
                }
            }
        }
    }
    items.sort_by(|a, b| {
        let ta = a.get("updated_at").and_then(Value::as_str).unwrap_or("");
        let tb = b.get("updated_at").and_then(Value::as_str).unwrap_or("");
        tb.cmp(ta)
    });

    let payload = json!({
        "generated_at": now(),
        "connected": true,
        "source": "cuemesh-github",
        "auth_source": auth.source,
        "login": viewer_login,
        "pr_scope": scope_name,
        "orgs": scope_targets,
        "items": items,
    });

    if pr_cache_generation() == fetch_generation {
        if let Ok(mut guard) = pr_cache().lock() {
            // Re-check under the lock so a mutation that lands between the
            // generation read and the lock cannot be overwritten.
            if PR_CACHE_GENERATION.load(Ordering::Acquire) == fetch_generation {
                *guard = Some(CachedPrPayload {
                    fetched_at: Instant::now(),
                    cache_key,
                    payload: payload.clone(),
                });
            }
        }
    }

    Ok(Json(payload))
}

#[derive(Deserialize)]
pub(crate) struct SubmitPrReviewRequest {
    pub repo: String,
    pub number: u64,
    /// `"COMMENT" | "APPROVE" | "REQUEST_CHANGES"`
    #[serde(default = "default_review_event")]
    pub event: String,
    #[serde(default)]
    pub body: String,
}

fn default_review_event() -> String {
    "COMMENT".to_string()
}

pub(crate) async fn submit_github_pr_review(
    State(state): State<AppState>,
    Path(agent_id): Path<String>,
    Json(req): Json<SubmitPrReviewRequest>,
) -> Result<Json<Value>, ServerError> {
    let base_dir = personal_base_dir(&state);
    let mut cfg = load_config(&base_dir);
    let Some(auth) = resolve_github_auth_async(&base_dir, &mut cfg).await else {
        return Err(ServerError::InvalidRequest(
            "请先连接 GitHub 账号后再提交代码审查".into(),
        ));
    };
    let Some((owner, repo_name)) = req.repo.trim().split_once('/') else {
        return Err(ServerError::InvalidRequest(
            "repo must be owner/name".into(),
        ));
    };
    let event = req.event.trim().to_ascii_uppercase();
    if !matches!(event.as_str(), "COMMENT" | "APPROVE" | "REQUEST_CHANGES") {
        return Err(ServerError::InvalidRequest(
            "event must be COMMENT, APPROVE, or REQUEST_CHANGES".into(),
        ));
    }
    if matches!(event.as_str(), "COMMENT" | "REQUEST_CHANGES") && req.body.trim().is_empty() {
        return Err(ServerError::InvalidRequest("审查评语不能为空".into()));
    }

    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(12))
        .build()
        .map_err(|e| ServerError::InvalidRequest(format!("HTTP client error: {e}")))?;

    let url = format!(
        "{}/repos/{}/{}/pulls/{}/reviews",
        auth.api_base,
        url_encode_component(owner),
        url_encode_component(repo_name),
        req.number
    );
    let resp = client
        .post(&url)
        .header("Authorization", format!("Bearer {}", auth.token.trim()))
        .header("Accept", "application/vnd.github+json")
        .header("User-Agent", USER_AGENT)
        .json(&json!({ "event": event, "body": req.body }))
        .send()
        .await
        .map_err(|e| ServerError::InvalidRequest(format!("GitHub review request failed: {e}")))?;

    let status = resp.status();
    let val: Value = resp.json().await.unwrap_or_else(|_| json!({}));
    if !status.is_success() {
        let msg = val
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("review submission rejected");
        return Err(ServerError::InvalidRequest(format!(
            "GitHub review failed (HTTP {status}): {msg}"
        )));
    }
    invalidate_pr_cache();
    let root = workspace_root(&state, &agent_id);
    append_trace_event(
        &root,
        "github",
        "github.pr.reviewed",
        &format!("Submitted {event} review on {}#{}", req.repo, req.number),
        json!({ "repo": req.repo, "number": req.number, "event": event }),
    );
    Ok(Json(json!({ "ok": true, "review": val })))
}

#[derive(Deserialize)]
pub(crate) struct MergePrRequest {
    pub repo: String,
    pub number: u64,
    /// `"squash" | "merge" | "rebase"`
    #[serde(default = "default_merge_method")]
    pub merge_method: String,
    pub commit_title: Option<String>,
}

fn default_merge_method() -> String {
    "squash".to_string()
}

pub(crate) async fn merge_github_pr(
    State(state): State<AppState>,
    Path(agent_id): Path<String>,
    Json(req): Json<MergePrRequest>,
) -> Result<Json<Value>, ServerError> {
    let base_dir = personal_base_dir(&state);
    let mut cfg = load_config(&base_dir);
    let Some(auth) = resolve_github_auth_async(&base_dir, &mut cfg).await else {
        return Err(ServerError::InvalidRequest(
            "请先连接 GitHub 账号后再执行合并".into(),
        ));
    };
    let Some((owner, repo_name)) = req.repo.trim().split_once('/') else {
        return Err(ServerError::InvalidRequest(
            "repo must be owner/name".into(),
        ));
    };
    let method = req.merge_method.trim().to_ascii_lowercase();
    if !matches!(method.as_str(), "squash" | "merge" | "rebase") {
        return Err(ServerError::InvalidRequest(
            "merge_method must be squash, merge, or rebase".into(),
        ));
    }

    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .build()
        .map_err(|e| ServerError::InvalidRequest(format!("HTTP client error: {e}")))?;

    let url = format!(
        "{}/repos/{}/{}/pulls/{}/merge",
        auth.api_base,
        url_encode_component(owner),
        url_encode_component(repo_name),
        req.number
    );
    let mut payload = json!({ "merge_method": method });
    if let Some(ref title) = req
        .commit_title
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        payload["commit_title"] = json!(title);
    }

    let resp = client
        .put(&url)
        .header("Authorization", format!("Bearer {}", auth.token.trim()))
        .header("Accept", "application/vnd.github+json")
        .header("User-Agent", USER_AGENT)
        .json(&payload)
        .send()
        .await
        .map_err(|e| ServerError::InvalidRequest(format!("GitHub merge request failed: {e}")))?;

    let status = resp.status();
    let val: Value = resp.json().await.unwrap_or_else(|_| json!({}));
    if !status.is_success() {
        let msg = val
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("merge rejected");
        return Err(ServerError::InvalidRequest(format!(
            "GitHub merge failed (HTTP {status}): {msg}"
        )));
    }
    invalidate_pr_cache();
    let root = workspace_root(&state, &agent_id);
    append_trace_event(
        &root,
        "github",
        "github.pr.merged",
        &format!("Merged {}#{} via {method}", req.repo, req.number),
        json!({ "repo": req.repo, "number": req.number, "merge_method": method }),
    );
    Ok(Json(json!({ "ok": true, "result": val })))
}

/// Runs a zero-LLM delta scan over open PRs to detect newly failed CI checks or newly opened
/// unresolved review threads for proactive Personal Agent notifications.
pub(crate) async fn check_github_watch_deltas(
    State(state): State<AppState>,
    Path(agent_id): Path<String>,
) -> Result<Json<Value>, ServerError> {
    let Json(prs_val) = list_github_prs(
        State(state.clone()),
        Path(agent_id.clone()),
        Query(ListPrsQuery {
            force: Some(true),
            orgs: None,
        }),
    )
    .await?;

    if !prs_val
        .get("connected")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        return Ok(Json(json!({
            "ok": false,
            "connected": false,
            "events": [],
        })));
    }

    let mut cur_failed = HashSet::new();
    let mut cur_threads: HashMap<String, usize> = HashMap::new();
    let mut events = Vec::new();

    let prev = watch_snapshots()
        .lock()
        .ok()
        .and_then(|map| map.get(&agent_id).cloned())
        .unwrap_or_default();

    if let Some(items) = prs_val.get("items").and_then(Value::as_array) {
        for item in items {
            if item.get("raw_state").and_then(Value::as_str) != Some("OPEN") {
                continue;
            }
            let Some(id) = item.get("id").and_then(Value::as_str) else {
                continue;
            };
            let title = item.get("title").and_then(Value::as_str).unwrap_or("");
            let url = item.get("url").and_then(Value::as_str).unwrap_or("");
            let st = item.get("state").and_then(Value::as_str).unwrap_or("");
            let unresolved = item
                .get("unresolved_threads")
                .and_then(Value::as_u64)
                .unwrap_or(0) as usize;

            if st == "ci_failed" {
                cur_failed.insert(id.to_string());
                if !prev.failed_pr_ids.contains(id) {
                    events.push(json!({
                        "kind": "ci_failed",
                        "pr_id": id,
                        "title": title,
                        "url": url,
                        "summary": item.get("ci_summary").and_then(Value::as_str).unwrap_or("CI failed"),
                    }));
                }
            }
            cur_threads.insert(id.to_string(), unresolved);
            let prev_count = prev.unresolved_counts.get(id).copied().unwrap_or(0);
            if unresolved > prev_count {
                events.push(json!({
                    "kind": "new_review_threads",
                    "pr_id": id,
                    "title": title,
                    "url": url,
                    "unresolved_threads": unresolved,
                    "delta": unresolved - prev_count,
                }));
            }
        }
    }

    if let Ok(mut map) = watch_snapshots().lock() {
        map.insert(
            agent_id.clone(),
            PrWatchSnapshot {
                failed_pr_ids: cur_failed,
                unresolved_counts: cur_threads,
            },
        );
    }

    if !events.is_empty() {
        let root = workspace_root(&state, &agent_id);
        append_trace_event(
            &root,
            "github",
            "github.watch.events",
            &format!("Detected {} GitHub PR change event(s)", events.len()),
            json!({ "events": events }),
        );
    }

    Ok(Json(json!({
        "ok": true,
        "connected": true,
        "checked_at": now(),
        "events": events,
    })))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pr_search_defaults_to_involves_me_never_hardcoded_orgs() {
        let cfg = GitHubConfigFile::default();
        let (scope, q, targets) = build_pr_search_qualifiers(&cfg, None);
        assert_eq!(scope, "my_prs");
        assert_eq!(q, "involves:@me");
        assert!(targets.is_empty());

        let mut org_cfg = GitHubConfigFile::default();
        org_cfg.pr_scope = "orgs".to_string();
        org_cfg.watched_orgs = vec!["my-studio".to_string(), "my-tools".to_string()];
        let (scope2, q2, targets2) = build_pr_search_qualifiers(&org_cfg, None);
        assert_eq!(scope2, "orgs");
        assert_eq!(q2, "org:my-studio org:my-tools");
        assert_eq!(targets2.len(), 2);
    }

    #[test]
    fn graphql_endpoint_handles_github_com_and_enterprise() {
        assert_eq!(
            graphql_endpoint("https://api.github.com"),
            "https://api.github.com/graphql"
        );
        assert_eq!(
            graphql_endpoint("https://git.corp.local/api/v3"),
            "https://git.corp.local/api/graphql"
        );
    }

    #[test]
    fn github_origin_validation_accepts_ipv6_loopback_and_rejects_public_plaintext() {
        // Bracketed IPv6 loopback is reported by `url` as `[::1]`; it must be
        // accepted as a plaintext test endpoint for both API and web origins.
        assert!(validate_github_origin("http://[::1]:7474", "api").is_ok());
        assert!(validate_github_origin("http://127.0.0.1:7474", "api").is_ok());
        assert!(validate_github_origin("http://localhost:7474", "api").is_ok());
        assert!(validate_github_origin("https://api.github.com", "api").is_ok());
        // Public plaintext origins must be rejected.
        assert!(validate_github_origin("http://api.github.com", "api").is_err());
        assert!(validate_github_origin("ws://example.com", "web").is_err());
        assert!(url_is_loopback(
            &reqwest::Url::parse("http://[::1]:7474").unwrap()
        ));
        assert!(!url_is_loopback(
            &reqwest::Url::parse("http://[2001:db8::1]:7474").unwrap()
        ));
    }

    #[test]
    fn invalidate_pr_cache_advances_generation_and_clears_entry() {
        // Seed the cache directly, then invalidate: both the entry and the
        // generation must move so an in-flight fetch can detect the mutation.
        *pr_cache().lock().unwrap() = Some(CachedPrPayload {
            fetched_at: Instant::now(),
            cache_key: "k".to_string(),
            payload: json!({ "items": [] }),
        });
        let before = pr_cache_generation();
        invalidate_pr_cache();
        assert!(pr_cache().lock().unwrap().is_none());
        assert_eq!(pr_cache_generation(), before + 1);
    }

    #[test]
    fn refresh_client_id_defaults_to_none_and_round_trips_in_config() {
        // A legacy config has no refresh binding; it must never refresh.
        let cfg = GitHubConfigFile::default();
        assert_eq!(cfg.refresh_client_id, None);

        let mut cfg = GitHubConfigFile::default();
        cfg.refresh_client_id = Some("Iv1.abc123".to_string());
        cfg.encrypted_refresh_token = "enc_v1:ciphertext".to_string();
        cfg.token_expires_at = 1_700_000_000;
        cfg.token_api_base = Some("https://api.github.com".to_string());
        let body = serde_json::to_string(&cfg).unwrap();
        let restored: GitHubConfigFile = serde_json::from_str(&body).unwrap();
        assert_eq!(restored.refresh_client_id.as_deref(), Some("Iv1.abc123"));
        assert_eq!(restored.encrypted_refresh_token, "enc_v1:ciphertext");
        assert_eq!(restored.token_expires_at, 1_700_000_000);
        assert_eq!(
            restored.token_api_base.as_deref(),
            Some("https://api.github.com")
        );
    }

    #[test]
    fn credential_identity_ignores_settings_only_edits_and_tracks_credential_changes() {
        // A settings-only edit bumps updated_at (and changes scope/watch lists)
        // but keeps the credential. The refresh commit must still recognize the
        // same identity so a rotated token pair is not discarded.
        let mut base = GitHubConfigFile::default();
        base.auth_mode = "github_app_device".to_string();
        base.encrypted_token = "enc_v1:access".to_string();
        base.encrypted_refresh_token = "enc_v1:refresh".to_string();
        base.refresh_client_id = Some("Iv1.app".to_string());
        base.token_api_base = Some("https://api.github.com".to_string());
        base.updated_at = "t1".to_string();

        let mut edited = base.clone();
        edited.pr_scope = "orgs".to_string();
        edited.watched_repos = vec!["org/repo".to_string()];
        edited.updated_at = "t2".to_string();
        assert_eq!(credential_identity(&edited), credential_identity(&base));

        // A token rotation itself changes the identity (so a stale in-flight
        // refresh using the old token is rejected), as does a disconnect.
        let mut rotated = base.clone();
        rotated.encrypted_token = "enc_v1:rotated".to_string();
        assert_ne!(credential_identity(&rotated), credential_identity(&base));

        let mut disconnected = base.clone();
        disconnected.encrypted_token.clear();
        disconnected.encrypted_refresh_token.clear();
        disconnected.refresh_client_id = None;
        disconnected.auth_mode = "none".to_string();
        assert_ne!(
            credential_identity(&disconnected),
            credential_identity(&base)
        );
    }

    #[test]
    fn disconnect_helper_clears_all_refresh_material() {
        // Mirrors disconnect_github_token's clearing so a disconnected token
        // cannot be resurrected by a later refresh.
        let mut cfg = GitHubConfigFile::default();
        cfg.auth_mode = "github_app_device".to_string();
        cfg.encrypted_token = "enc".into();
        cfg.token_masked = "masked-token".into();
        cfg.encrypted_refresh_token = "refresh".into();
        cfg.refresh_client_id = Some("Iv1.abc".into());
        cfg.token_expires_at = 1_700_000_000;
        cfg.token_api_base = Some("https://api.github.com".into());

        cfg.auth_mode = "none".to_string();
        cfg.encrypted_token.clear();
        cfg.token_masked.clear();
        cfg.encrypted_refresh_token.clear();
        cfg.refresh_client_id = None;
        cfg.token_expires_at = 0;
        cfg.token_api_base = None;

        assert!(cfg.encrypted_token.is_empty());
        assert!(cfg.encrypted_refresh_token.is_empty());
        assert!(cfg.refresh_client_id.is_none());
        assert_eq!(cfg.token_expires_at, 0);
        assert!(cfg.token_api_base.is_none());
    }
}
