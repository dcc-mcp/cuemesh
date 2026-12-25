//! Private local Custom Runtime Registry (`$CUEMESH_HOME/runtimes/*.yaml`).
//!
//! Keeps internal/proprietary desktop engines, self-hosted model gateways,
//! private MCP servers, and studio WorkTrackers strictly out of public source
//! code while projecting enabled runtimes seamlessly into CueMesh discovery,
//! chat routing, `cuemesh_delegate`, and bidirectional MCP/Codex handshakes.

use crate::accounts::{self, ScopedState};
use crate::{now, AppState, ServerError};
use axum::extract::Path;
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Extension, Json, Router};
use cuemesh_core::platform::{AuditOutcome, Principal};
use cuemesh_core::runtime_registry::{
    is_valid_runtime_id, CuaFallbackHint, CustomRuntimeKind, CustomRuntimeSpec, RuntimeAuthMode,
    RuntimeDirection, RuntimeHealthSnapshot, RuntimeHealthStatus,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::path::{Path as FsPath, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};
use tokio::net::TcpStream;
use tokio::time::timeout;
use uuid::Uuid;

#[derive(Clone, Default)]
pub struct RuntimeRegistry {
    dir: Arc<RwLock<Option<PathBuf>>>,
    specs: Arc<RwLock<BTreeMap<String, CustomRuntimeSpec>>>,
    sources: Arc<RwLock<BTreeMap<String, Vec<PathBuf>>>>,
    health: Arc<RwLock<BTreeMap<String, RuntimeHealthSnapshot>>>,
}

impl RuntimeRegistry {
    pub fn new(dir: Option<PathBuf>) -> Self {
        let reg = Self::default();
        if let Some(path) = dir {
            reg.set_dir(path);
        }
        reg
    }

    pub fn set_dir(&self, dir: PathBuf) {
        if let Ok(mut guard) = self.dir.write() {
            *guard = Some(dir.clone());
        }
        let _ = self.reload_from_disk();
    }

    pub fn directory(&self) -> Option<PathBuf> {
        self.dir.read().ok().and_then(|g| g.clone())
    }

    fn reload_from_disk(&self) -> Result<(), ServerError> {
        let Some(dir) = self.directory() else {
            return Ok(());
        };
        if !dir.is_dir() {
            return Ok(());
        }
        let entries = std::fs::read_dir(&dir).map_err(|e| {
            ServerError::Unavailable(format!("cannot read runtimes directory: {e}"))
        })?;
        let mut loaded = BTreeMap::new();
        let mut loaded_sources: BTreeMap<String, Vec<PathBuf>> = BTreeMap::new();
        for entry in entries.flatten() {
            let path = entry.path();
            if !path.is_file() {
                continue;
            }
            let ext = path
                .extension()
                .and_then(|s| s.to_str())
                .map(str::to_ascii_lowercase);
            if !matches!(ext.as_deref(), Some("yaml" | "yml")) {
                continue;
            }
            let Ok(raw) = std::fs::read_to_string(&path) else {
                continue;
            };
            let Ok(spec) = serde_yaml::from_str::<CustomRuntimeSpec>(&raw) else {
                continue;
            };
            if spec.validate().is_ok() {
                loaded_sources
                    .entry(spec.id.clone())
                    .or_default()
                    .push(path);
                loaded.insert(spec.id.clone(), spec);
            }
        }
        if let Ok(mut guard) = self.specs.write() {
            *guard = loaded;
        }
        if let Ok(mut guard) = self.sources.write() {
            *guard = loaded_sources;
        }
        Ok(())
    }

    pub fn list(&self) -> Vec<CustomRuntimeSpec> {
        let _ = self.reload_from_disk();
        self.specs
            .read()
            .map(|g| g.values().cloned().collect())
            .unwrap_or_default()
    }

    pub fn get(&self, id: &str) -> Option<CustomRuntimeSpec> {
        let _ = self.reload_from_disk();
        self.specs.read().ok()?.get(id).cloned()
    }

    pub fn health_of(&self, id: &str) -> Option<RuntimeHealthSnapshot> {
        self.health.read().ok()?.get(id).cloned()
    }

    pub fn set_health(&self, id: &str, snapshot: RuntimeHealthSnapshot) {
        if let Ok(mut guard) = self.health.write() {
            guard.insert(id.to_owned(), snapshot);
        }
    }

    pub fn upsert(&self, mut spec: CustomRuntimeSpec) -> Result<CustomRuntimeSpec, ServerError> {
        spec.validate().map_err(ServerError::InvalidRequest)?;
        let _ = self.reload_from_disk();
        let existing_created = self
            .specs
            .read()
            .ok()
            .and_then(|g| g.get(&spec.id).and_then(|s| s.created_at.clone()));
        let ts = now();
        spec.created_at = existing_created
            .or(spec.created_at)
            .or_else(|| Some(ts.clone()));
        spec.updated_at = Some(ts);

        if let Some(dir) = self.directory() {
            std::fs::create_dir_all(&dir).map_err(|e| {
                ServerError::Unavailable(format!("failed to create runtimes directory: {e}"))
            })?;
            let yaml = serde_yaml::to_string(&spec).map_err(|e| {
                ServerError::Unavailable(format!("failed to serialize runtime spec: {e}"))
            })?;
            let final_path = dir.join(format!("{}.yaml", spec.id));
            let tmp_path = dir.join(format!(".{}.{}.yaml.tmp", spec.id, Uuid::new_v4().simple()));
            std::fs::write(&tmp_path, yaml).map_err(|e| {
                ServerError::Unavailable(format!("failed to write runtime spec: {e}"))
            })?;
            if let Err(err) = std::fs::rename(&tmp_path, &final_path) {
                let _ = std::fs::remove_file(&tmp_path);
                return Err(ServerError::Unavailable(format!(
                    "failed to persist runtime spec: {err}"
                )));
            }
            if let Ok(mut src_guard) = self.sources.write() {
                let entry = src_guard.entry(spec.id.clone()).or_default();
                if !entry.iter().any(|p| p == &final_path) {
                    entry.push(final_path);
                }
            }
        }

        if let Ok(mut guard) = self.specs.write() {
            guard.insert(spec.id.clone(), spec.clone());
        }
        Ok(spec)
    }

    pub fn delete(&self, id: &str) -> Result<bool, ServerError> {
        if !is_valid_runtime_id(id) {
            return Err(ServerError::InvalidRequest("invalid runtime id".into()));
        }
        let _ = self.reload_from_disk();
        let existed = self.specs.read().ok().is_some_and(|g| g.contains_key(id));
        if !existed {
            return Ok(false);
        }

        let mut paths_to_remove: Vec<PathBuf> = self
            .sources
            .read()
            .ok()
            .and_then(|g| g.get(id).cloned())
            .unwrap_or_default();
        if let Some(dir) = self.directory() {
            for ext in ["yaml", "yml"] {
                let canonical = dir.join(format!("{id}.{ext}"));
                if canonical.is_file() && !paths_to_remove.iter().any(|p| p == &canonical) {
                    paths_to_remove.push(canonical);
                }
            }
        }
        for path in &paths_to_remove {
            if let Err(err) = std::fs::remove_file(path) {
                if err.kind() != std::io::ErrorKind::NotFound {
                    return Err(ServerError::Unavailable(format!(
                        "failed to delete runtime spec '{}': {err}",
                        path.display()
                    )));
                }
            }
        }
        if let Ok(mut guard) = self.specs.write() {
            guard.remove(id);
        }
        if let Ok(mut guard) = self.sources.write() {
            guard.remove(id);
        }
        if let Ok(mut guard) = self.health.write() {
            guard.remove(id);
        }
        Ok(true)
    }
}

/// Project all enabled outbound/bidirectional custom runtimes into a live
/// [`ManifestSet`] so directory listing, chat, and `cuemesh_delegate` see them
/// immediately with zero server restart.
///
/// Only projected for the host/default account scope so isolated accounts never
/// inherit host-global runtime definitions without an explicit grant.
pub(crate) fn augment_set(state: &AppState, set: &mut cuemesh_manifest::ManifestSet) -> bool {
    if state.scope.account_id != accounts::DEFAULT_ACCOUNT_ID {
        return false;
    }
    let specs = state.custom_runtimes.list();
    let mut mutated = false;
    for spec in specs {
        if let Some(manifest) = spec.to_agent_manifest() {
            if !set.team.agents.iter().any(|a| a.id == manifest.id) {
                set.team.agents.push(manifest);
                mutated = true;
            }
        }
    }
    mutated
}

/// Compact summary for `GET /api/v1/super/discover` and `cuemesh_discover`.
pub(crate) fn summary_snapshot(state: &AppState) -> Value {
    if state.scope.account_id != accounts::DEFAULT_ACCOUNT_ID {
        return json!({
            "count": 0,
            "runtimes_dir": Value::Null,
            "items": [],
        });
    }
    let specs = state.custom_runtimes.list();
    let items: Vec<Value> = specs
        .into_iter()
        .map(|spec| {
            let health = state.custom_runtimes.health_of(&spec.id);
            let projected_agent = spec.to_agent_manifest().is_some();
            json!({
                "id": spec.id,
                "name": spec.name,
                "kind": spec.kind,
                "enabled": spec.enabled,
                "direction": spec.direction,
                "auth_mode": spec.auth_mode,
                "subscription_label": spec.subscription_label,
                "chat_enabled": spec.chat_enabled,
                "delegate_enabled": spec.delegate_enabled,
                "role": spec.role,
                "capability_tags": spec.capability_tags,
                "projected_agent": projected_agent,
                "has_cua_fallback": spec.cua_fallback.is_some(),
                "health": health,
            })
        })
        .collect();
    json!({
        "count": items.len(),
        "runtimes_dir": state.custom_runtimes.directory(),
        "items": items,
    })
}

pub(crate) fn routes() -> Router<AppState> {
    Router::new()
        .route(
            "/api/v1/custom-runtimes",
            get(list_runtimes).post(upsert_runtime),
        )
        .route(
            "/api/v1/custom-runtimes/{id}",
            get(get_runtime).patch(patch_runtime).delete(delete_runtime),
        )
        .route("/api/v1/custom-runtimes/{id}/export", get(export_runtime))
        .route("/api/v1/custom-runtimes/{id}/probe", post(probe_runtime))
        .route(
            "/api/v1/custom-runtimes/{id}/handshake",
            post(handshake_runtime),
        )
}

/// Verify that the caller has host-admin (instance owner) authority on the
/// default host scope. Isolated account tokens carry `account:write` but NOT
/// the `"owner"` role and must never read or mutate the host-global runtime
/// registry or write consumer config files.
pub(crate) fn require_host_admin(
    state: &AppState,
    principal: Option<&Principal>,
) -> Result<Principal, ServerError> {
    let p = principal.cloned().ok_or(ServerError::Unauthorized)?;
    accounts::require_owner(&p)?;
    if state.scope.account_id != accounts::DEFAULT_ACCOUNT_ID {
        return Err(ServerError::Forbidden);
    }
    Ok(p)
}

pub(crate) fn is_host_admin(state: &AppState, principal: Option<&Principal>) -> bool {
    require_host_admin(state, principal).is_ok()
}

fn runtime_envelope(state: &AppState, spec: CustomRuntimeSpec) -> Value {
    let health = state.custom_runtimes.health_of(&spec.id);
    let projected_agent = spec.to_agent_manifest().is_some();
    json!({
        "spec": spec,
        "health": health,
        "projected_agent": projected_agent,
    })
}

async fn list_runtimes(
    ScopedState(state): ScopedState,
    principal: Option<Extension<Principal>>,
) -> Result<Json<Value>, ServerError> {
    require_host_admin(&state, principal.as_deref())?;
    Ok(Json(list_runtimes_value(&state)))
}

pub(crate) fn list_runtimes_value(state: &AppState) -> Value {
    let specs = state.custom_runtimes.list();
    let runtimes: Vec<Value> = specs
        .into_iter()
        .map(|spec| runtime_envelope(state, spec))
        .collect();
    json!({
        "count": runtimes.len(),
        "runtimes_dir": state.custom_runtimes.directory(),
        "runtimes": runtimes,
    })
}

async fn get_runtime(
    ScopedState(state): ScopedState,
    principal: Option<Extension<Principal>>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ServerError> {
    require_host_admin(&state, principal.as_deref())?;
    let spec = state
        .custom_runtimes
        .get(&id)
        .ok_or_else(|| ServerError::NotFound(format!("custom runtime '{id}'")))?;
    Ok(Json(runtime_envelope(&state, spec)))
}

async fn upsert_runtime(
    ScopedState(state): ScopedState,
    principal: Option<Extension<Principal>>,
    Json(spec): Json<CustomRuntimeSpec>,
) -> Result<(StatusCode, Json<Value>), ServerError> {
    let principal = require_host_admin(&state, principal.as_deref())?;
    let saved = state.custom_runtimes.upsert(spec)?;
    crate::scheduler::Health::configure(&state).await;
    accounts::record_audit(
        &state,
        &principal,
        "runtime.upsert",
        &saved.id,
        AuditOutcome::Allowed,
        BTreeMap::from([
            ("kind".into(), json!(saved.kind.as_str())),
            ("enabled".into(), json!(saved.enabled)),
        ]),
    )
    .await;
    Ok((StatusCode::CREATED, Json(runtime_envelope(&state, saved))))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PatchRuntimeInput {
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    enabled: Option<bool>,
    #[serde(default)]
    direction: Option<RuntimeDirection>,
    #[serde(default)]
    auth_mode: Option<RuntimeAuthMode>,
    #[serde(default)]
    subscription_label: Option<String>,
    #[serde(default)]
    chat_enabled: Option<bool>,
    #[serde(default)]
    delegate_enabled: Option<bool>,
    #[serde(default)]
    description: Option<String>,
    #[serde(default)]
    role: Option<String>,
    #[serde(default)]
    capability_tags: Option<Vec<String>>,
    #[serde(default, deserialize_with = "present_max_concurrent_runs")]
    max_concurrent_runs: Option<Option<usize>>,
    #[serde(default)]
    cua_fallback: Option<Option<CuaFallbackHint>>,
    #[serde(default)]
    config: Option<Value>,
}

fn present_max_concurrent_runs<'de, D: serde::Deserializer<'de>>(
    input: D,
) -> Result<Option<Option<usize>>, D::Error> {
    use serde::Deserialize as _;
    Option::<usize>::deserialize(input).map(Some)
}

async fn patch_runtime(
    ScopedState(state): ScopedState,
    principal: Option<Extension<Principal>>,
    Path(id): Path<String>,
    Json(input): Json<PatchRuntimeInput>,
) -> Result<Json<Value>, ServerError> {
    let principal = require_host_admin(&state, principal.as_deref())?;
    let mut spec = state
        .custom_runtimes
        .get(&id)
        .ok_or_else(|| ServerError::NotFound(format!("custom runtime '{id}'")))?;
    if let Some(name) = input.name {
        spec.name = name;
    }
    if let Some(enabled) = input.enabled {
        spec.enabled = enabled;
    }
    if let Some(direction) = input.direction {
        spec.direction = direction;
    }
    if let Some(auth_mode) = input.auth_mode {
        spec.auth_mode = auth_mode;
    }
    if let Some(sub) = input.subscription_label {
        spec.subscription_label = (!sub.trim().is_empty()).then_some(sub);
    }
    if let Some(chat_enabled) = input.chat_enabled {
        spec.chat_enabled = chat_enabled;
    }
    if let Some(delegate_enabled) = input.delegate_enabled {
        spec.delegate_enabled = delegate_enabled;
    }
    if let Some(description) = input.description {
        spec.description = (!description.trim().is_empty()).then_some(description);
    }
    if let Some(role) = input.role {
        spec.role = (!role.trim().is_empty()).then_some(role);
    }
    if let Some(tags) = input.capability_tags {
        spec.capability_tags = tags;
    }
    if let Some(max_runs) = input.max_concurrent_runs {
        spec.max_concurrent_runs = max_runs;
    }
    if let Some(fallback) = input.cua_fallback {
        spec.cua_fallback = fallback;
    }
    if let Some(patch_cfg) = input.config {
        match (spec.config.as_object_mut(), patch_cfg) {
            (Some(target), Value::Object(src)) => {
                for (k, v) in src {
                    if v.is_null() {
                        target.remove(&k);
                    } else {
                        target.insert(k, v);
                    }
                }
            }
            (_, other) => {
                spec.config = other;
            }
        }
    }
    let saved = state.custom_runtimes.upsert(spec)?;
    crate::scheduler::Health::configure(&state).await;
    accounts::record_audit(
        &state,
        &principal,
        "runtime.patch",
        &saved.id,
        AuditOutcome::Allowed,
        BTreeMap::from([("enabled".into(), json!(saved.enabled))]),
    )
    .await;
    Ok(Json(runtime_envelope(&state, saved)))
}

async fn delete_runtime(
    ScopedState(state): ScopedState,
    principal: Option<Extension<Principal>>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ServerError> {
    let principal = require_host_admin(&state, principal.as_deref())?;
    let deleted = state.custom_runtimes.delete(&id)?;
    if !deleted {
        return Err(ServerError::NotFound(format!("custom runtime '{id}'")));
    }
    crate::scheduler::Health::configure(&state).await;
    accounts::record_audit(
        &state,
        &principal,
        "runtime.delete",
        &id,
        AuditOutcome::Allowed,
        BTreeMap::new(),
    )
    .await;
    Ok(Json(json!({ "deleted": true, "id": id })))
}

async fn export_runtime(
    ScopedState(state): ScopedState,
    principal: Option<Extension<Principal>>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ServerError> {
    require_host_admin(&state, principal.as_deref())?;
    let spec = state
        .custom_runtimes
        .get(&id)
        .ok_or_else(|| ServerError::NotFound(format!("custom runtime '{id}'")))?;
    let redacted = spec.export_redacted();
    let yaml = serde_yaml::to_string(&redacted)
        .map_err(|e| ServerError::Unavailable(format!("failed to serialize export: {e}")))?;
    Ok(Json(json!({
        "id": redacted.id,
        "spec": redacted,
        "yaml": yaml,
    })))
}

// ---------------------------------------------------------------------------
// Live protocol-aware probing
// ---------------------------------------------------------------------------

async fn probe_runtime(
    ScopedState(state): ScopedState,
    principal: Option<Extension<Principal>>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ServerError> {
    require_host_admin(&state, principal.as_deref())?;
    Ok(Json(probe_runtime_by_id(&state, &id).await?))
}

pub(crate) async fn probe_runtime_by_id(state: &AppState, id: &str) -> Result<Value, ServerError> {
    let spec = state
        .custom_runtimes
        .get(id)
        .ok_or_else(|| ServerError::NotFound(format!("custom runtime '{id}'")))?;
    let started = Instant::now();
    let mut snapshot = match spec.kind {
        CustomRuntimeKind::CodexAppServer => probe_codex_app_server(&spec).await,
        CustomRuntimeKind::AcpCli => probe_acp_cli(&spec),
        CustomRuntimeKind::ModelApi => probe_model_api(&state.registry_client, &spec).await,
        CustomRuntimeKind::McpRemote => probe_mcp_remote(&state.registry_client, &spec).await,
        CustomRuntimeKind::WorkTracker => probe_work_tracker(&state.registry_client, &spec).await,
        CustomRuntimeKind::A2aPeer => probe_a2a_peer(&state.registry_client, &spec).await,
    };
    snapshot.latency_ms = Some(started.elapsed().as_millis() as u64);
    snapshot.checked_at = now();
    state.custom_runtimes.set_health(&spec.id, snapshot.clone());
    Ok(json!({
        "id": spec.id,
        "health": snapshot,
    }))
}

#[derive(Debug, Default)]
pub(crate) struct ParsedCodexConfig {
    pub model: Option<String>,
    pub model_provider: Option<String>,
    pub reasoning_effort: Option<String>,
    pub provider_base_url: Option<String>,
    pub provider_wire_api: Option<String>,
}

/// Lightweight parser for standard Codex `config.toml` files (both `~/.codex/config.toml`
/// and desktop-embedded Codex engines that inject a dynamic local proxy `base_url`).
pub(crate) fn parse_codex_config_toml(raw: &str) -> ParsedCodexConfig {
    let mut current_section = String::new();
    let mut top_model = None;
    let mut top_provider = None;
    let mut top_effort = None;
    let mut provider_urls: BTreeMap<String, String> = BTreeMap::new();
    let mut provider_wire_apis: BTreeMap<String, String> = BTreeMap::new();

    for raw_line in raw.lines() {
        let line = strip_toml_comment(raw_line).trim();
        if line.is_empty() {
            continue;
        }
        if line.starts_with('[') && line.ends_with(']') {
            current_section = line[1..line.len() - 1].trim().to_owned();
            continue;
        }
        let Some((k, v)) = line.split_once('=') else {
            continue;
        };
        let key = k.trim();
        let val = unquote_toml_value(v.trim());
        if current_section.is_empty() {
            match key {
                "model" => top_model = Some(val),
                "model_provider" => top_provider = Some(val),
                "model_reasoning_effort" => top_effort = Some(val),
                _ => {}
            }
        } else if let Some(prov) = current_section.strip_prefix("model_providers.") {
            let prov_name = prov.trim().trim_matches('"').trim_matches('\'').to_owned();
            match key {
                "base_url" => {
                    provider_urls.insert(prov_name, val);
                }
                "wire_api" => {
                    provider_wire_apis.insert(prov_name, val);
                }
                _ => {}
            }
        }
    }

    let chosen_provider = top_provider
        .clone()
        .or_else(|| provider_urls.keys().next().cloned());
    let provider_base_url = chosen_provider
        .as_ref()
        .and_then(|p| provider_urls.get(p).cloned());
    let provider_wire_api = chosen_provider
        .as_ref()
        .and_then(|p| provider_wire_apis.get(p).cloned());

    ParsedCodexConfig {
        model: top_model,
        model_provider: top_provider,
        reasoning_effort: top_effort,
        provider_base_url,
        provider_wire_api,
    }
}

fn strip_toml_comment(line: &str) -> &str {
    let mut in_double = false;
    let mut in_single = false;
    let mut escape = false;
    for (idx, ch) in line.char_indices() {
        if escape {
            escape = false;
            continue;
        }
        match ch {
            '\\' if in_double => escape = true,
            '"' if !in_single => in_double = !in_double,
            '\'' if !in_double => in_single = !in_single,
            '#' if !in_double && !in_single => return &line[..idx],
            _ => {}
        }
    }
    line
}

fn unquote_toml_value(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.len() >= 2
        && ((trimmed.starts_with('"') && trimmed.ends_with('"'))
            || (trimmed.starts_with('\'') && trimmed.ends_with('\'')))
    {
        trimmed[1..trimmed.len() - 1].to_owned()
    } else {
        trimmed.to_owned()
    }
}

fn resolve_executable(bin: &str) -> Option<PathBuf> {
    let trimmed = bin.trim();
    if trimmed.is_empty() {
        return None;
    }
    let path = FsPath::new(trimmed);
    if path.components().count() > 1 || trimmed.contains('/') || trimmed.contains('\\') {
        return path.is_file().then(|| path.to_path_buf());
    }
    let path_var = std::env::var_os("PATH")?;
    let exts: Vec<String> = if cfg!(windows) {
        std::env::var("PATHEXT")
            .unwrap_or_else(|_| ".EXE;.CMD;.BAT;.COM".into())
            .split(';')
            .filter(|e| !e.trim().is_empty())
            .map(|e| e.trim().to_ascii_lowercase())
            .collect()
    } else {
        vec![String::new()]
    };
    for dir in std::env::split_paths(&path_var) {
        let direct = dir.join(trimmed);
        if direct.is_file() {
            return Some(direct);
        }
        if cfg!(windows) && path.extension().is_none() {
            for ext in &exts {
                let candidate = dir.join(format!("{trimmed}{ext}"));
                if candidate.is_file() {
                    return Some(candidate);
                }
            }
        }
    }
    None
}

async fn tcp_reachable_for_url(raw_url: &str) -> Option<bool> {
    let parsed = reqwest::Url::parse(raw_url).ok()?;
    let host = parsed.host_str()?;
    let port = parsed.port_or_known_default()?;
    let addr = format!("{host}:{port}");
    match timeout(Duration::from_secs(2), TcpStream::connect(addr)).await {
        Ok(Ok(_)) => Some(true),
        _ => Some(false),
    }
}

async fn probe_codex_app_server(spec: &CustomRuntimeSpec) -> RuntimeHealthSnapshot {
    let cfg = spec.config.as_object();
    let binary = cfg
        .and_then(|c| c.get("binary_path"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let resolved_bin = resolve_executable(binary);
    let binary_exists = resolved_bin.is_some();

    let codex_home = cfg
        .and_then(|c| c.get("codex_home"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let mut details = BTreeMap::new();
    details.insert("binary_exists".into(), json!(binary_exists));
    if let Some(p) = &resolved_bin {
        details.insert("resolved_binary".into(), json!(p));
    }

    let mut detected_models = Vec::new();
    if let Some(m) = cfg
        .and_then(|c| c.get("default_model"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        detected_models.push(m.to_owned());
    }

    let mut detected_endpoint = None;
    let mut endpoint_reachable: Option<bool> = None;

    if let Some(home) = codex_home {
        let home_path = PathBuf::from(home);
        let config_path = home_path.join("config.toml");
        let config_exists = config_path.is_file();
        details.insert("config_toml_exists".into(), json!(config_exists));
        if config_exists {
            if let Ok(raw) = std::fs::read_to_string(&config_path) {
                let parsed = parse_codex_config_toml(&raw);
                if let Some(m) = parsed.model {
                    if !detected_models.contains(&m) {
                        detected_models.insert(0, m);
                    }
                }
                if let Some(prov) = parsed.model_provider {
                    details.insert("model_provider".into(), json!(prov));
                }
                if let Some(wire) = parsed.provider_wire_api {
                    details.insert("wire_api".into(), json!(wire));
                }
                if let Some(effort) = parsed.reasoning_effort {
                    details.insert("reasoning_effort".into(), json!(effort));
                }
                if let Some(base_url) = parsed.provider_base_url {
                    let reachable = tcp_reachable_for_url(&base_url).await;
                    endpoint_reachable = reachable;
                    details.insert("endpoint_reachable".into(), json!(reachable));
                    detected_endpoint = Some(base_url);
                }
            }
        }
        if let Some(parent) = home_path.parent() {
            let ext_toml = parent.join("extensions.toml");
            if ext_toml.is_file() {
                details.insert("extensions_toml_path".into(), json!(ext_toml));
            }
        }
    }

    let (status, message) = if !binary_exists {
        (
            RuntimeHealthStatus::Offline,
            format!("binary not found: {binary}"),
        )
    } else if endpoint_reachable == Some(false) {
        (
            RuntimeHealthStatus::Degraded,
            "Codex binary present, but local provider endpoint in config.toml is currently unreachable (host desktop app may be closed)".into(),
        )
    } else {
        (
            RuntimeHealthStatus::Online,
            "Codex app-server binary and configuration ready".into(),
        )
    };

    RuntimeHealthSnapshot {
        status,
        checked_at: now(),
        latency_ms: None,
        message: Some(message),
        detected_endpoint,
        detected_models,
        details,
    }
}

fn probe_acp_cli(spec: &CustomRuntimeSpec) -> RuntimeHealthSnapshot {
    let cfg = spec.config.as_object();
    let bin = cfg
        .and_then(|c| c.get("command"))
        .and_then(|v| {
            v.as_array()
                .and_then(|a| a.first().and_then(Value::as_str))
                .or_else(|| v.as_str())
        })
        .unwrap_or("");
    let resolved = resolve_executable(bin);
    let mut details = BTreeMap::new();
    details.insert("binary_exists".into(), json!(resolved.is_some()));
    if let Some(p) = &resolved {
        details.insert("resolved_binary".into(), json!(p));
    }
    let (status, message) = if resolved.is_some() {
        (
            RuntimeHealthStatus::Online,
            format!("CLI executable ready: {bin}"),
        )
    } else {
        (
            RuntimeHealthStatus::Offline,
            format!("CLI executable not found: {bin}"),
        )
    };
    RuntimeHealthSnapshot {
        status,
        checked_at: now(),
        latency_ms: None,
        message: Some(message),
        detected_endpoint: None,
        detected_models: cfg
            .and_then(|c| c.get("model"))
            .and_then(Value::as_str)
            .map(|m| vec![m.to_owned()])
            .unwrap_or_default(),
        details,
    }
}

async fn probe_model_api(
    client: &reqwest::Client,
    spec: &CustomRuntimeSpec,
) -> RuntimeHealthSnapshot {
    let cfg = spec.config.as_object();
    let base_url = cfg
        .and_then(|c| c.get("base_url"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim_end_matches('/');
    let mut details = BTreeMap::new();
    if let Some(sec) = cfg
        .and_then(|c| c.get("secret_ref").or_else(|| c.get("token_env")))
        .and_then(Value::as_str)
    {
        let env_key = sec.strip_prefix("env:").unwrap_or(sec);
        let present = std::env::var(env_key).is_ok_and(|v| !v.trim().is_empty());
        details.insert("secret_env_present".into(), json!(present));
    }

    let models_url = format!("{base_url}/models");
    let mut detected_models = Vec::new();
    let (status, message) = match client
        .get(&models_url)
        .timeout(Duration::from_secs(2))
        .send()
        .await
    {
        Ok(resp) => {
            let code = resp.status().as_u16();
            details.insert("http_status".into(), json!(code));
            if resp.status().is_success() {
                if let Ok(body) = resp.json::<Value>().await {
                    if let Some(arr) = body.get("data").and_then(Value::as_array) {
                        for item in arr.iter().take(24) {
                            if let Some(mid) = item.get("id").and_then(Value::as_str) {
                                detected_models.push(mid.to_owned());
                            }
                        }
                    }
                }
                (
                    RuntimeHealthStatus::Online,
                    format!("Model API reachable (HTTP {code})"),
                )
            } else if code == 401 || code == 403 || code == 404 || code == 405 {
                (
                    RuntimeHealthStatus::Online,
                    format!("Model API host reachable (HTTP {code}; authentication or /models listing may be restricted)"),
                )
            } else {
                (
                    RuntimeHealthStatus::Degraded,
                    format!("Model API responded with HTTP {code}"),
                )
            }
        }
        Err(err) => (
            RuntimeHealthStatus::Offline,
            format!("Model API unreachable: {err}"),
        ),
    };

    RuntimeHealthSnapshot {
        status,
        checked_at: now(),
        latency_ms: None,
        message: Some(message),
        detected_endpoint: (!base_url.is_empty()).then(|| base_url.to_owned()),
        detected_models,
        details,
    }
}

async fn probe_mcp_remote(
    client: &reqwest::Client,
    spec: &CustomRuntimeSpec,
) -> RuntimeHealthSnapshot {
    let cfg = spec.config.as_object();
    if let Some(url) = cfg
        .and_then(|c| c.get("url"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let mut details = BTreeMap::new();
        let (status, message) = match client.get(url).timeout(Duration::from_secs(2)).send().await {
            Ok(resp) => {
                let code = resp.status().as_u16();
                details.insert("http_status".into(), json!(code));
                if code < 500 {
                    (
                        RuntimeHealthStatus::Online,
                        format!("MCP endpoint reachable (HTTP {code})"),
                    )
                } else {
                    (
                        RuntimeHealthStatus::Degraded,
                        format!("MCP endpoint returned HTTP {code}"),
                    )
                }
            }
            Err(err) => (
                RuntimeHealthStatus::Offline,
                format!("MCP endpoint unreachable: {err}"),
            ),
        };
        return RuntimeHealthSnapshot {
            status,
            checked_at: now(),
            latency_ms: None,
            message: Some(message),
            detected_endpoint: Some(url.to_owned()),
            detected_models: Vec::new(),
            details,
        };
    }
    probe_acp_cli(spec)
}

async fn probe_work_tracker(
    client: &reqwest::Client,
    spec: &CustomRuntimeSpec,
) -> RuntimeHealthSnapshot {
    let cfg = spec.config.as_object();
    let driver = cfg
        .and_then(|c| c.get("driver"))
        .and_then(Value::as_str)
        .unwrap_or("generic")
        .trim()
        .to_ascii_lowercase();
    let mut details = BTreeMap::new();
    details.insert("driver".into(), json!(driver));

    match driver.as_str() {
        "dcc-mcp-fpt" => {
            let gw = cfg
                .and_then(|c| c.get("gateway_url").or_else(|| c.get("base_url")))
                .and_then(Value::as_str)
                .unwrap_or("http://127.0.0.1:9765")
                .trim_end_matches('/');
            let url = format!("{gw}/v1/instances");
            let (status, message) = match client
                .get(&url)
                .timeout(Duration::from_secs(2))
                .send()
                .await
            {
                Ok(resp) if resp.status().is_success() => {
                    let body = resp.json::<Value>().await.unwrap_or_else(|_| json!({}));
                    let instances = body
                        .get("instances")
                        .and_then(Value::as_array)
                        .cloned()
                        .unwrap_or_default();
                    let has_fpt = instances.iter().any(|i| {
                        let dcc_type = i
                            .get("dcc_type")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_ascii_lowercase();
                        dcc_type.contains("fpt") || dcc_type.contains("shotgrid")
                    });
                    details.insert("gateway_instances".into(), json!(instances.len()));
                    details.insert("fpt_instance_registered".into(), json!(has_fpt));
                    if has_fpt {
                        (
                            RuntimeHealthStatus::Online,
                            "dcc-mcp-fpt instance registered on local DCC-MCP Gateway".into(),
                        )
                    } else {
                        (
                            RuntimeHealthStatus::Degraded,
                            "DCC-MCP Gateway is online, but no dcc-mcp-fpt instance is currently registered".into(),
                        )
                    }
                }
                Ok(resp) => (
                    RuntimeHealthStatus::Degraded,
                    format!(
                        "DCC-MCP Gateway responded with HTTP {}",
                        resp.status().as_u16()
                    ),
                ),
                Err(err) => (
                    RuntimeHealthStatus::Offline,
                    format!("DCC-MCP Gateway unreachable at {gw}: {err}"),
                ),
            };
            RuntimeHealthSnapshot {
                status,
                checked_at: now(),
                latency_ms: None,
                message: Some(message),
                detected_endpoint: Some(gw.to_owned()),
                detected_models: Vec::new(),
                details,
            }
        }
        "fpt-cli" => {
            let bin = cfg
                .and_then(|c| c.get("binary_path"))
                .and_then(Value::as_str)
                .unwrap_or("fpt");
            let resolved = resolve_executable(bin);
            if let Some(exe) = resolved {
                details.insert("resolved_binary".into(), json!(exe));
                let version_out = timeout(
                    Duration::from_secs(3),
                    tokio::process::Command::new(&exe).arg("--version").output(),
                )
                .await;
                if let Ok(Ok(out)) = version_out {
                    if out.status.success() {
                        let ver = String::from_utf8_lossy(&out.stdout).trim().to_owned();
                        if !ver.is_empty() {
                            details.insert("cli_version".into(), json!(ver));
                        }
                    }
                }
                RuntimeHealthSnapshot {
                    status: RuntimeHealthStatus::Online,
                    checked_at: now(),
                    latency_ms: None,
                    message: Some(format!("fpt-cli ready ({bin})")),
                    detected_endpoint: None,
                    detected_models: Vec::new(),
                    details,
                }
            } else {
                RuntimeHealthSnapshot {
                    status: RuntimeHealthStatus::Offline,
                    checked_at: now(),
                    latency_ms: None,
                    message: Some(format!("fpt-cli executable not found: {bin}")),
                    detected_endpoint: None,
                    detected_models: Vec::new(),
                    details,
                }
            }
        }
        "kitsu" | "ayon" | "multica" | "ftrack" | "tapd" | "linear" | "jira" | "github"
        | "generic" | "mcp-bridge" => {
            if let Some(base_url) = cfg
                .and_then(|c| c.get("base_url").or_else(|| c.get("url")))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                let trimmed = base_url.trim_end_matches('/');
                let probe_url = match driver.as_str() {
                    "kitsu" => format!("{trimmed}/api/status"),
                    "ayon" => format!("{trimmed}/api/info"),
                    _ => trimmed.to_owned(),
                };
                let (status, message) = match client
                    .get(&probe_url)
                    .timeout(Duration::from_secs(2))
                    .send()
                    .await
                {
                    Ok(resp) => {
                        let code = resp.status().as_u16();
                        details.insert("http_status".into(), json!(code));
                        if code < 500 {
                            (
                                RuntimeHealthStatus::Online,
                                format!("WorkTracker ({driver}) reachable (HTTP {code})"),
                            )
                        } else {
                            (
                                RuntimeHealthStatus::Degraded,
                                format!("WorkTracker ({driver}) returned HTTP {code}"),
                            )
                        }
                    }
                    Err(err) => (
                        RuntimeHealthStatus::Offline,
                        format!("WorkTracker ({driver}) unreachable: {err}"),
                    ),
                };
                return RuntimeHealthSnapshot {
                    status,
                    checked_at: now(),
                    latency_ms: None,
                    message: Some(message),
                    detected_endpoint: Some(trimmed.to_owned()),
                    detected_models: Vec::new(),
                    details,
                };
            }
            if let Some(bin) = cfg
                .and_then(|c| c.get("binary_path"))
                .and_then(Value::as_str)
            {
                let exists = resolve_executable(bin).is_some();
                return RuntimeHealthSnapshot {
                    status: if exists {
                        RuntimeHealthStatus::Online
                    } else {
                        RuntimeHealthStatus::Offline
                    },
                    checked_at: now(),
                    latency_ms: None,
                    message: Some(if exists {
                        format!("WorkTracker CLI ready: {bin}")
                    } else {
                        format!("WorkTracker CLI not found: {bin}")
                    }),
                    detected_endpoint: None,
                    detected_models: Vec::new(),
                    details,
                };
            }
            RuntimeHealthSnapshot {
                status: RuntimeHealthStatus::Unknown,
                checked_at: now(),
                latency_ms: None,
                message: Some(format!(
                    "No base_url or binary_path configured to probe tracker '{driver}'"
                )),
                detected_endpoint: None,
                detected_models: Vec::new(),
                details,
            }
        }
        _ => RuntimeHealthSnapshot {
            status: RuntimeHealthStatus::Unknown,
            checked_at: now(),
            latency_ms: None,
            message: Some(format!("Unknown work-tracker driver '{driver}'")),
            detected_endpoint: None,
            detected_models: Vec::new(),
            details,
        },
    }
}

async fn probe_a2a_peer(
    client: &reqwest::Client,
    spec: &CustomRuntimeSpec,
) -> RuntimeHealthSnapshot {
    let cfg = spec.config.as_object();
    let url = cfg
        .and_then(|c| c.get("agent_card_url").or_else(|| c.get("url")))
        .and_then(Value::as_str)
        .unwrap_or("");
    let mut details = BTreeMap::new();
    let (status, message) = match client.get(url).timeout(Duration::from_secs(2)).send().await {
        Ok(resp) if resp.status().is_success() => {
            let code = resp.status().as_u16();
            details.insert("http_status".into(), json!(code));
            if let Ok(card) = resp.json::<Value>().await {
                if let Some(name) = card.get("name").and_then(Value::as_str) {
                    details.insert("agent_card_name".into(), json!(name));
                }
            }
            (
                RuntimeHealthStatus::Online,
                format!("A2A peer reachable (HTTP {code})"),
            )
        }
        Ok(resp) => (
            RuntimeHealthStatus::Degraded,
            format!("A2A peer responded with HTTP {}", resp.status().as_u16()),
        ),
        Err(err) => (
            RuntimeHealthStatus::Offline,
            format!("A2A peer unreachable: {err}"),
        ),
    };
    RuntimeHealthSnapshot {
        status,
        checked_at: now(),
        latency_ms: None,
        message: Some(message),
        detected_endpoint: (!url.is_empty()).then(|| url.to_owned()),
        detected_models: Vec::new(),
        details,
    }
}

// ---------------------------------------------------------------------------
// Bidirectional handshake config generator (preview-first + safe backup apply)
// ---------------------------------------------------------------------------

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub(crate) struct HandshakeRequest {
    #[serde(default)]
    pub(crate) format: Option<String>,
    #[serde(default)]
    pub(crate) mode: Option<String>,
    #[serde(default)]
    pub(crate) cuemesh_url: Option<String>,
    #[serde(default)]
    pub(crate) apply: bool,
    #[serde(default)]
    pub(crate) target_path: Option<String>,
}

#[derive(Serialize)]
pub(crate) struct HandshakeResponse {
    pub(crate) runtime_id: String,
    pub(crate) format: String,
    pub(crate) mode: String,
    pub(crate) server_name: String,
    pub(crate) cuemesh_mcp_url: String,
    pub(crate) target_path_hint: Option<String>,
    pub(crate) snippet: String,
    pub(crate) applied: bool,
    pub(crate) backup_path: Option<String>,
}

fn default_cuemesh_base_url(bind: &str) -> String {
    let trimmed = bind.trim();
    if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        return trimmed.trim_end_matches('/').to_owned();
    }
    let normalized = if let Some(rest) = trimmed.strip_prefix("0.0.0.0:") {
        format!("127.0.0.1:{rest}")
    } else if let Some(rest) = trimmed.strip_prefix("[::]:") {
        format!("127.0.0.1:{rest}")
    } else {
        trimmed.to_owned()
    };
    format!("http://{normalized}")
}

fn build_handshake_snippet(
    format: &str,
    mode: &str,
    server_name: &str,
    runtime_id: &str,
    mcp_url: &str,
    base_url: &str,
    requires_token: bool,
) -> Result<String, ServerError> {
    match format {
        "codex_toml" => {
            let mut out = String::new();
            out.push_str(&format!("[mcp_servers.{server_name}]\n"));
            out.push_str("enabled = true\n");
            out.push_str(&format!("url = \"{mcp_url}\"\n"));
            if requires_token {
                out.push_str(&format!(
                    "http_headers = {{ \"X-CueMesh-Caller\" = \"{runtime_id}\", \"Authorization\" = \"Bearer <CUEMESH_TOKEN>\" }}\n"
                ));
            } else {
                out.push_str(&format!(
                    "http_headers = {{ \"X-CueMesh-Caller\" = \"{runtime_id}\" }}\n"
                ));
            }
            Ok(out)
        }
        "mcp_json" => {
            let mut headers = serde_json::Map::new();
            headers.insert("X-CueMesh-Caller".into(), json!(runtime_id));
            if requires_token {
                headers.insert("Authorization".into(), json!("Bearer <CUEMESH_TOKEN>"));
            }
            let obj = json!({
                "mcpServers": {
                    server_name: {
                        "url": mcp_url,
                        "headers": headers,
                    }
                }
            });
            serde_json::to_string_pretty(&obj)
                .map_err(|e| ServerError::Unavailable(format!("json render error: {e}")))
        }
        "stdio_cli" => {
            let obj = json!({
                "command": "cuemesh",
                "args": [
                    "mcp",
                    "--mode",
                    mode,
                    "--url",
                    base_url,
                    "--caller",
                    runtime_id
                ]
            });
            serde_json::to_string_pretty(&obj)
                .map_err(|e| ServerError::Unavailable(format!("json render error: {e}")))
        }
        "a2a_card" => {
            let obj = json!({
                "cuemesh_a2a_endpoint": format!("{base_url}/a2a"),
                "cuemesh_super_agent_mcp": format!("{base_url}/mcp/super-agent"),
                "cuemesh_super_runs": format!("{base_url}/api/v1/super/runs"),
                "required_headers": {
                    "X-CueMesh-Caller": runtime_id,
                    "X-CueMesh-Call-Depth": "1",
                    "X-CueMesh-Call-Chain": runtime_id
                }
            });
            serde_json::to_string_pretty(&obj)
                .map_err(|e| ServerError::Unavailable(format!("json render error: {e}")))
        }
        other => Err(ServerError::InvalidRequest(format!(
            "unsupported handshake format '{other}'; expected codex_toml, mcp_json, stdio_cli, or a2a_card"
        ))),
    }
}

fn infer_target_path_hint(spec: &CustomRuntimeSpec, format: &str) -> Option<String> {
    let cfg = spec.config.as_object()?;
    if format == "codex_toml" {
        if let Some(ext) = cfg
            .get("extensions_toml")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return Some(ext.to_owned());
        }
        if let Some(home) = cfg
            .get("codex_home")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let parent = PathBuf::from(home).parent().map(FsPath::to_path_buf);
            if let Some(p) = parent {
                let candidate = p.join("extensions.toml");
                if candidate.is_file() {
                    return Some(candidate.to_string_lossy().into_owned());
                }
            }
            return Some(
                PathBuf::from(home)
                    .join("config.toml")
                    .to_string_lossy()
                    .into_owned(),
            );
        }
    }
    if format == "mcp_json" {
        if let Some(path) = cfg
            .get("mcp_config_path")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return Some(path.to_owned());
        }
    }
    None
}

fn apply_handshake_to_file(
    format: &str,
    server_name: &str,
    target_path: &FsPath,
    runtime_id: &str,
    mcp_url: &str,
    requires_token: bool,
    snippet: &str,
) -> Result<Option<String>, ServerError> {
    if target_path
        .components()
        .any(|c| matches!(c, std::path::Component::ParentDir))
    {
        return Err(ServerError::InvalidRequest(
            "target_path must not contain '..' segments".into(),
        ));
    }
    let ext = target_path
        .extension()
        .and_then(|e| e.to_str())
        .map(str::to_ascii_lowercase);
    match (format, ext.as_deref()) {
        ("codex_toml", Some("toml")) | ("mcp_json", Some("json")) => {}
        _ => {
            return Err(ServerError::InvalidRequest(
                "apply=true requires a .toml path for codex_toml or .json path for mcp_json".into(),
            ));
        }
    }

    // Read the existing target snapshot ONCE so backup and merge operate on the
    // exact same bytes (no TOCTOU window), use a unique backup suffix so rapid
    // applies never clobber an earlier recovery copy, and publish via a unique
    // temporary file + atomic rename.
    let (existing_content, backup_path) = if target_path.is_file() {
        let original = std::fs::read_to_string(target_path)
            .map_err(|e| ServerError::Unavailable(format!("failed to read target config: {e}")))?;
        let stamp = chrono::Utc::now().format("%Y%m%d%H%M%S");
        let unique = &Uuid::new_v4().simple().to_string()[..8];
        let bak = PathBuf::from(format!(
            "{}.bak-cuemesh-{stamp}-{unique}",
            target_path.to_string_lossy()
        ));
        std::fs::write(&bak, &original).map_err(|e| {
            ServerError::Unavailable(format!(
                "failed to create backup before handshake apply: {e}"
            ))
        })?;
        (Some(original), Some(bak.to_string_lossy().into_owned()))
    } else {
        if let Some(parent) = target_path.parent() {
            std::fs::create_dir_all(parent).map_err(|e| {
                ServerError::Unavailable(format!("failed to create target parent dir: {e}"))
            })?;
        }
        (None, None)
    };

    let next_content = if format == "mcp_json" {
        let mut root: Value = if let Some(existing) = existing_content.as_deref() {
            serde_json::from_str(existing).map_err(|e| {
                ServerError::InvalidRequest(format!("target json is not valid JSON: {e}"))
            })?
        } else {
            json!({})
        };
        let obj = root.as_object_mut().ok_or_else(|| {
            ServerError::InvalidRequest("target mcp.json root must be a JSON object".into())
        })?;
        let servers = obj
            .entry("mcpServers".to_owned())
            .or_insert_with(|| json!({}))
            .as_object_mut()
            .ok_or_else(|| {
                ServerError::InvalidRequest("target mcp.json 'mcpServers' must be an object".into())
            })?;
        let mut headers = serde_json::Map::new();
        headers.insert("X-CueMesh-Caller".into(), json!(runtime_id));
        if requires_token {
            headers.insert("Authorization".into(), json!("Bearer <CUEMESH_TOKEN>"));
        }
        servers.insert(
            server_name.to_owned(),
            json!({
                "url": mcp_url,
                "headers": headers,
            }),
        );
        serde_json::to_string_pretty(&root)
            .map_err(|e| ServerError::Unavailable(format!("failed to format json: {e}")))?
    } else {
        let existing = existing_content.as_deref().unwrap_or("");
        let header = format!("[mcp_servers.{server_name}]");
        let merged = upsert_toml_section(existing, &header, snippet);
        validate_toml_unique_headers(&merged)?;
        merged
    };

    let parent_dir = target_path.parent().unwrap_or_else(|| FsPath::new("."));
    let file_stem = target_path
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("config");
    let tmp_path = parent_dir.join(format!(".{file_stem}.{}.tmp", Uuid::new_v4().simple()));
    std::fs::write(&tmp_path, next_content)
        .map_err(|e| ServerError::Unavailable(format!("failed to write handshake config: {e}")))?;
    if let Err(err) = std::fs::rename(&tmp_path, target_path) {
        let _ = std::fs::remove_file(&tmp_path);
        return Err(ServerError::Unavailable(format!(
            "failed to replace handshake config: {err}"
        )));
    }
    Ok(backup_path)
}

/// Parse a standard TOML `[table.key]` header line (supporting trailing `# comments`,
/// extra spaces, and quoted dotted segments) into its canonical key path.
fn parse_toml_table_key(line: &str) -> Option<Vec<String>> {
    let no_comment = strip_toml_comment(line).trim();
    if !no_comment.starts_with('[') || !no_comment.ends_with(']') {
        return None;
    }
    if no_comment.starts_with("[[") && no_comment.ends_with("]]") {
        // Array-of-tables header starts a new section, never matches a plain table.
        return Some(vec!["__array_table__".into(), no_comment.to_owned()]);
    }
    let inner = no_comment[1..no_comment.len() - 1].trim();
    if inner.is_empty() {
        return None;
    }
    let mut parts = Vec::new();
    let mut current = String::new();
    let mut in_single = false;
    let mut in_double = false;
    let mut escaped = false;
    for ch in inner.chars() {
        if escaped {
            current.push(ch);
            escaped = false;
            continue;
        }
        if in_double && ch == '\\' {
            escaped = true;
            continue;
        }
        if !in_single && ch == '"' {
            in_double = !in_double;
            continue;
        }
        if !in_double && ch == '\'' {
            in_single = !in_single;
            continue;
        }
        if !in_single && !in_double && ch == '.' {
            let seg = current.trim().to_owned();
            if seg.is_empty() {
                return None;
            }
            parts.push(seg);
            current.clear();
            continue;
        }
        current.push(ch);
    }
    if in_single || in_double {
        return None;
    }
    let seg = current.trim().to_owned();
    if seg.is_empty() {
        return None;
    }
    parts.push(seg);
    Some(parts)
}

fn validate_toml_unique_headers(content: &str) -> Result<(), ServerError> {
    let mut seen = std::collections::BTreeSet::new();
    for line in content.lines() {
        if let Some(key) = parse_toml_table_key(line) {
            if key.first().map(String::as_str) == Some("__array_table__") {
                continue;
            }
            if !seen.insert(key.clone()) {
                return Err(ServerError::InvalidRequest(format!(
                    "merged TOML contains duplicate table header [{}]",
                    key.join(".")
                )));
            }
        }
    }
    Ok(())
}

fn upsert_toml_section(existing: &str, header: &str, replacement: &str) -> String {
    let target_key = parse_toml_table_key(header);
    let mut lines: Vec<&str> = Vec::new();
    let mut skipping = false;
    let mut replaced = false;

    for line in existing.lines() {
        if let Some(parsed_key) = parse_toml_table_key(line) {
            if skipping {
                skipping = false;
            }
            if target_key.as_ref() == Some(&parsed_key) {
                skipping = true;
                if !replaced {
                    replaced = true;
                    for rep_line in replacement.trim_end().lines() {
                        lines.push(rep_line);
                    }
                }
                continue;
            }
        }
        if !skipping {
            lines.push(line);
        }
    }

    if !replaced {
        if !lines.is_empty() && !lines.last().is_some_and(|l| l.trim().is_empty()) {
            lines.push("");
        }
        for rep_line in replacement.trim_end().lines() {
            lines.push(rep_line);
        }
    }
    let mut out = lines.join("\n");
    out.push('\n');
    out
}

async fn handshake_runtime(
    ScopedState(state): ScopedState,
    principal: Option<Extension<Principal>>,
    Path(id): Path<String>,
    Json(req): Json<HandshakeRequest>,
) -> Result<Json<HandshakeResponse>, ServerError> {
    Ok(Json(
        handshake_runtime_by_id(&state, principal.as_deref(), &id, req).await?,
    ))
}

pub(crate) async fn handshake_runtime_by_id(
    state: &AppState,
    principal: Option<&Principal>,
    id: &str,
    req: HandshakeRequest,
) -> Result<HandshakeResponse, ServerError> {
    let admin = require_host_admin(state, principal)?;
    let spec = state
        .custom_runtimes
        .get(id)
        .ok_or_else(|| ServerError::NotFound(format!("custom runtime '{id}'")))?;
    let format = req.format.unwrap_or_else(|| match spec.kind {
        CustomRuntimeKind::CodexAppServer => "codex_toml".into(),
        CustomRuntimeKind::A2aPeer => "a2a_card".into(),
        _ => "mcp_json".into(),
    });
    let mode = match req
        .mode
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("legacy")
    {
        "super-agent" | "super_agent" | "superagent" => "super-agent".to_owned(),
        "legacy" | "full" => "legacy".to_owned(),
        other => {
            return Err(ServerError::InvalidRequest(format!(
                "unsupported handshake mode '{other}'; expected 'super-agent' or 'legacy'"
            )));
        }
    };
    let server_name = if mode == "super-agent" {
        "super-agent".to_owned()
    } else {
        "cuemesh".to_owned()
    };
    let base_url = req
        .cuemesh_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.trim_end_matches('/').to_owned())
        .unwrap_or_else(|| default_cuemesh_base_url(&state.bind));
    let mcp_url = if mode == "super-agent" {
        format!("{base_url}/mcp/super-agent")
    } else {
        format!("{base_url}/mcp")
    };
    let requires_token = state.token.is_some();
    let snippet = build_handshake_snippet(
        &format,
        &mode,
        &server_name,
        &spec.id,
        &mcp_url,
        &base_url,
        requires_token,
    )?;
    let target_path_hint = req
        .target_path
        .clone()
        .or_else(|| infer_target_path_hint(&spec, &format));

    let mut applied = false;
    let mut backup_path = None;
    if req.apply {
        let target = req.target_path.as_deref().ok_or_else(|| {
            ServerError::InvalidRequest("apply=true requires explicit target_path".into())
        })?;
        backup_path = apply_handshake_to_file(
            &format,
            &server_name,
            FsPath::new(target),
            &spec.id,
            &mcp_url,
            requires_token,
            &snippet,
        )?;
        applied = true;
        accounts::record_audit(
            state,
            &admin,
            "runtime.handshake.apply",
            &spec.id,
            AuditOutcome::Allowed,
            BTreeMap::from([
                ("format".into(), json!(format)),
                ("mode".into(), json!(mode)),
                ("target_path".into(), json!(target)),
                ("backup_path".into(), json!(backup_path)),
            ]),
        )
        .await;
    }

    Ok(HandshakeResponse {
        runtime_id: spec.id,
        format,
        mode,
        server_name,
        cuemesh_mcp_url: mcp_url,
        target_path_hint,
        snippet,
        applied,
        backup_path,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_codex_config_toml_with_dynamic_provider_base_url() {
        let sample = r#"
# Embedded codex config
model_provider = "local_proxy"
model = "gpt-6.1-terra"
model_reasoning_effort = "high"

[model_providers.local_proxy]
name = "Local Proxy"
base_url = "http://127.0.0.1:42953/api/proxy/openai"
wire_api = "responses"
"#;
        let parsed = parse_codex_config_toml(sample);
        assert_eq!(parsed.model.as_deref(), Some("gpt-6.1-terra"));
        assert_eq!(parsed.model_provider.as_deref(), Some("local_proxy"));
        assert_eq!(parsed.reasoning_effort.as_deref(), Some("high"));
        assert_eq!(
            parsed.provider_base_url.as_deref(),
            Some("http://127.0.0.1:42953/api/proxy/openai")
        );
        assert_eq!(parsed.provider_wire_api.as_deref(), Some("responses"));
    }

    #[test]
    fn upserts_toml_section_without_clobbering_other_servers() {
        let existing = "[mcp_servers.other]\nurl = \"http://127.0.0.1:9000/mcp\"\n\n[mcp_servers.cuemesh] # managed locally\nurl = \"http://old/mcp\"\n\n[features]\nmulti_agent = true\n";
        let replacement =
            "[mcp_servers.cuemesh]\nenabled = true\nurl = \"http://127.0.0.1:4318/mcp\"\n";
        let updated = upsert_toml_section(existing, "[mcp_servers.cuemesh]", replacement);
        validate_toml_unique_headers(&updated).expect("no duplicate headers");
        assert!(updated.contains("[mcp_servers.other]"));
        assert!(updated.contains("http://127.0.0.1:4318/mcp"));
        assert!(!updated.contains("http://old/mcp"));
        assert_eq!(updated.matches("[mcp_servers.cuemesh]").count(), 1);
        assert!(updated.contains("[features]\nmulti_agent = true"));
    }
}
