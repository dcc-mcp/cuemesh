//! Live runtime wiring for CueMesh's DSH/Hunyuan Harness Kernel.
//!
//! Coordinates:
//! - [`HarnessKernel`]: Three-Role Seam bindings, reversible runtime toggles, BGPD behaviors
//! - [`MemoryAuditSink`]: ring-buffer (+ optional JSONL tee) audit sink exposed via `/api/v1/harness/audit`
//! - [`PolicyEngine`]: evaluated from the `policy-guard` plugin's config block (DSH full-block semantics)
//! - [`DccCapabilityRegistry`]: built-in + custom studio DCC capability profiles aligned with `studio/inventory.rs`
//! - Extra skill directories configured via `--skills-dir` or `skills-provider` config (consumed by SEP-2640 `/mcp`)
//!
//! Does NOT duplicate `plugins.rs` (`/api/v1/plugins/*`), `artifacts/` (Magpie artifacts),
//! or `run_approvals.rs` (dynamic ACP permissions) — complements them cleanly under `/api/v1/harness/*`.

use crate::accounts::{self, ScopedState};
use crate::{AppState, ServerError};
use axum::extract::{Path, Query};
use axum::routing::{get, patch};
use axum::{Extension, Json, Router};
use cuemesh_core::harness::{HarnessError, HarnessKernel, HarnessPluginSpec};
use cuemesh_core::platform::{
    AuditOutcome, DccCapabilityProfile, DccCapabilityRegistry, DccToolBinding, MemoryAuditSink,
    PolicyConfig, PolicyEngine, Principal,
};
use cuemesh_manifest::profile::{PluginEntry, ResolvedProfile};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, RwLock};

#[derive(Clone)]
pub struct HarnessRuntime {
    pub kernel: HarnessKernel,
    pub audit_sink: MemoryAuditSink,
    pub policy_engine: Arc<RwLock<PolicyEngine>>,
    pub dcc_registry: Arc<RwLock<DccCapabilityRegistry>>,
    extra_skill_dirs: Arc<RwLock<Vec<PathBuf>>>,
}

impl HarnessRuntime {
    pub fn from_resolved(resolved: ResolvedProfile) -> Self {
        let kernel = HarnessKernel::from_resolved(resolved);
        let audit_sink = build_audit_sink(&kernel);
        let policy_engine = Arc::new(RwLock::new(build_policy_engine(&kernel)));
        let dcc_registry = Arc::new(RwLock::new(build_dcc_registry(&kernel)));
        let extra_skill_dirs = Arc::new(RwLock::new(Vec::new()));
        Self {
            kernel,
            audit_sink,
            policy_engine,
            dcc_registry,
            extra_skill_dirs,
        }
    }

    pub fn add_skill_dirs(&self, dirs: Vec<PathBuf>) {
        if let Ok(mut guard) = self.extra_skill_dirs.write() {
            for dir in dirs {
                if !guard.iter().any(|existing| existing == &dir) {
                    guard.push(dir);
                }
            }
        }
    }

    pub fn skill_dirs(&self) -> Vec<PathBuf> {
        // Command-line roots persist across full replacement of the profile block.
        let mut dirs = extract_skill_dirs(&self.kernel);
        if let Ok(extra) = self.extra_skill_dirs.read() {
            for dir in extra.iter() {
                if !dirs.contains(dir) {
                    dirs.push(dir.clone());
                }
            }
        }
        dirs
    }

    pub fn dcc_profiles(&self) -> Vec<DccCapabilityProfile> {
        if !self.kernel.is_enabled("dcc-capabilities") {
            return Vec::new();
        }
        self.dcc_registry
            .read()
            .map(|g| g.all().into_iter().cloned().collect())
            .unwrap_or_default()
    }

    pub fn max_call_depth(&self) -> u32 {
        self.kernel
            .plugin_config("super-router")
            .and_then(|cfg| cfg.get("max_call_depth").and_then(Value::as_u64))
            .map(|v| v.clamp(1, 16) as u32)
            .unwrap_or(3)
    }

    pub fn reject_call_cycles(&self) -> bool {
        self.kernel
            .plugin_config("super-router")
            .and_then(|cfg| cfg.get("reject_call_cycles").and_then(Value::as_bool))
            .unwrap_or(true)
    }

    pub fn default_super_mode(&self) -> String {
        self.kernel
            .plugin_config("super-router")
            .and_then(|cfg| cfg.get("default_mode").and_then(Value::as_str).map(str::to_owned))
            .unwrap_or_else(|| "auto".into())
    }

    pub fn max_parallel_subagents(&self) -> usize {
        self.kernel.plugin_config("subagent-orchestrator")
            .and_then(|cfg| cfg.get("max_parallel_subagents").and_then(Value::as_u64))
            .map(|v| v.clamp(1, 12) as usize)
            .unwrap_or(6)
    }

    pub fn default_timeout_secs(&self) -> u64 {
        self.kernel.plugin_config("subagent-orchestrator")
            .and_then(|cfg| cfg.get("default_timeout_secs").and_then(Value::as_u64))
            .unwrap_or(120)
    }

    pub fn max_hyra_iterations(&self) -> u8 {
        self.kernel
            .plugin_config("subagent-orchestrator")
            .and_then(|cfg| cfg.get("max_hyra_iterations").and_then(Value::as_u64))
            .map(|v| v.clamp(1, 5) as u8)
            .unwrap_or(3)
    }

    pub fn use_promoted_strategies(&self) -> bool {
        self.kernel.is_enabled("evolution-engine")
            && self
                .kernel
                .plugin_config("super-router")
                .and_then(|cfg| cfg.get("use_promoted_strategies").and_then(Value::as_bool))
                .unwrap_or(true)
    }

    pub fn auto_ingest_curriculum(&self) -> bool {
        self.kernel
            .plugin_config("evolution-engine")
            .and_then(|cfg| cfg.get("auto_ingest_curriculum").and_then(Value::as_bool))
            .unwrap_or(true)
    }

    fn refresh_derived_seams(&self) {
        if let Ok(mut guard) = self.policy_engine.write() {
            *guard = build_policy_engine(&self.kernel);
        }
        if let Ok(mut guard) = self.dcc_registry.write() {
            *guard = build_dcc_registry(&self.kernel);
        }
    }
}

fn build_audit_sink(kernel: &HarnessKernel) -> MemoryAuditSink {
    let cfg = kernel.plugin_config("audit-sink").unwrap_or_else(|| json!({}));
    let max_events = cfg
        .get("max_events")
        .and_then(Value::as_u64)
        .map(|v| v.clamp(16, 10_000) as usize)
        .unwrap_or(1000);
    let jsonl_path = cfg
        .get("jsonl_path")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .map(PathBuf::from);
    MemoryAuditSink::new(max_events, jsonl_path)
}

fn build_policy_engine(kernel: &HarnessKernel) -> PolicyEngine {
    let Some(cfg) = kernel.plugin_config("policy-guard") else {
        return PolicyEngine::new(PolicyConfig::default());
    };
    let parsed: PolicyConfig = serde_json::from_value(cfg).unwrap_or_default();
    PolicyEngine::new(parsed)
}

fn build_dcc_registry(kernel: &HarnessKernel) -> DccCapabilityRegistry {
    let cfg = kernel
        .plugin_config("dcc-capabilities")
        .unwrap_or_else(|| json!({ "include_builtins": true }));
    let include_builtins = cfg
        .get("include_builtins")
        .and_then(Value::as_bool)
        .unwrap_or(true);
    let mut registry = if include_builtins {
        DccCapabilityRegistry::with_builtins()
    } else {
        DccCapabilityRegistry::default()
    };
    if let Some(profiles) = cfg.get("profiles").and_then(Value::as_object) {
        for (app, raw) in profiles {
            let scene_list = raw
                .get("scene_list")
                .and_then(|v| serde_json::from_value::<DccToolBinding>(v.clone()).ok());
            let viewport_capture = raw
                .get("viewport_capture")
                .and_then(|v| serde_json::from_value::<DccToolBinding>(v.clone()).ok());
            let actions = raw
                .get("actions")
                .and_then(|v| serde_json::from_value::<BTreeMap<String, DccToolBinding>>(v.clone()).ok())
                .unwrap_or_default();
            registry.register(DccCapabilityProfile {
                app: app.clone(),
                scene_list,
                viewport_capture,
                actions,
            });
        }
    }
    registry
}

fn extract_skill_dirs(kernel: &HarnessKernel) -> Vec<PathBuf> {
    kernel
        .plugin_config("skills-provider")
        .and_then(|cfg| cfg.get("dirs").and_then(Value::as_array).cloned())
        .unwrap_or_default()
        .into_iter()
        .filter_map(|v| v.as_str().map(PathBuf::from))
        .collect()
}

pub(crate) fn routes() -> Router<AppState> {
    Router::new()
        .route("/api/v1/harness/topology", get(get_topology))
        .route("/api/v1/harness/config", get(get_config))
        .route(
            "/api/v1/harness/plugins",
            get(list_plugins).post(mount_plugin),
        )
        .route(
            "/api/v1/harness/plugins/{id}",
            patch(update_plugin).delete(unmount_plugin),
        )
        .route("/api/v1/harness/audit", get(get_audit))
        .route("/api/v1/harness/dcc-profiles", get(list_dcc_profiles))
}

fn map_harness_error(err: HarnessError) -> ServerError {
    match err {
        HarnessError::PluginNotFound(id) => ServerError::NotFound(format!("harness plugin {id}")),
        HarnessError::InvalidPluginId(msg) => ServerError::InvalidRequest(msg),
        HarnessError::EmptyPluginName => {
            ServerError::InvalidRequest("plugin name cannot be empty".into())
        }
        HarnessError::LockPoisoned => ServerError::Unavailable("harness lock poisoned".into()),
    }
}

async fn get_topology(ScopedState(state): ScopedState) -> Json<Value> {
    Json(serde_json::to_value(state.harness.kernel.topology()).unwrap_or_else(|_| json!({})))
}

async fn get_config(ScopedState(state): ScopedState) -> Json<Value> {
    Json(state.harness.kernel.dump_config())
}

async fn list_plugins(ScopedState(state): ScopedState) -> Json<Value> {
    let plugins = state.harness.kernel.plugins();
    Json(json!({
        "revision": state.harness.kernel.revision(),
        "profile": state.harness.kernel.profile_name(),
        "count": plugins.len(),
        "plugins": plugins
    }))
}

async fn mount_plugin(
    ScopedState(state): ScopedState,
    Extension(principal): Extension<Principal>,
    Json(entry): Json<PluginEntry>,
) -> Result<Json<HarnessPluginSpec>, ServerError> {
    accounts::require_owner(&principal)?;
    let spec = state
        .harness
        .kernel
        .mount_plugin(entry)
        .map_err(map_harness_error)?;
    state.harness.refresh_derived_seams();
    accounts::record_audit(
        &state,
        &principal,
        "harness.plugin.mount",
        &spec.id,
        AuditOutcome::Allowed,
        BTreeMap::from([("revision".into(), json!(spec.revision))]),
    )
    .await;
    Ok(Json(spec))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UpdatePluginInput {
    #[serde(default)]
    enabled: Option<bool>,
    #[serde(default)]
    config: Option<Value>,
}

async fn update_plugin(
    ScopedState(state): ScopedState,
    Extension(principal): Extension<Principal>,
    Path(id): Path<String>,
    Json(input): Json<UpdatePluginInput>,
) -> Result<Json<HarnessPluginSpec>, ServerError> {
    accounts::require_owner(&principal)?;
    let mut latest = None;
    if let Some(enabled) = input.enabled {
        latest = Some(
            state
                .harness
                .kernel
                .toggle_plugin(&id, enabled)
                .map_err(map_harness_error)?,
        );
    }
    if let Some(config) = input.config {
        latest = Some(
            state
                .harness
                .kernel
                .replace_plugin_config(&id, config)
                .map_err(map_harness_error)?,
        );
    }
    let spec = latest
        .or_else(|| state.harness.kernel.plugin(&id))
        .ok_or_else(|| ServerError::NotFound(format!("harness plugin {id}")))?;
    state.harness.refresh_derived_seams();
    accounts::record_audit(
        &state,
        &principal,
        "harness.plugin.update",
        &id,
        AuditOutcome::Allowed,
        BTreeMap::from([
            ("enabled".into(), json!(spec.enabled)),
            ("revision".into(), json!(spec.revision)),
        ]),
    )
    .await;
    Ok(Json(spec))
}

async fn unmount_plugin(
    ScopedState(state): ScopedState,
    Extension(principal): Extension<Principal>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ServerError> {
    accounts::require_owner(&principal)?;
    let removed = state
        .harness
        .kernel
        .unmount_plugin(&id)
        .map_err(map_harness_error)?;
    if !removed {
        return Err(ServerError::NotFound(format!("harness plugin {id}")));
    }
    state.harness.refresh_derived_seams();
    accounts::record_audit(
        &state,
        &principal,
        "harness.plugin.unmount",
        &id,
        AuditOutcome::Allowed,
        BTreeMap::from([("revision".into(), json!(state.harness.kernel.revision()))]),
    )
    .await;
    Ok(Json(json!({
        "unmounted": true,
        "id": id,
        "revision": state.harness.kernel.revision()
    })))
}

#[derive(Deserialize, Default)]
struct AuditQuery {
    limit: Option<usize>,
}

async fn get_audit(
    ScopedState(state): ScopedState,
    Query(query): Query<AuditQuery>,
) -> Json<Value> {
    let limit = query.limit.unwrap_or(100).clamp(1, 500);
    let events = state
        .harness
        .audit_sink
        .recent_for_tenant(&state.account_id, limit);
    Json(json!({
        "count": events.len(),
        "events": events
    }))
}

async fn list_dcc_profiles(ScopedState(state): ScopedState) -> Json<Value> {
    let profiles = state.harness.dcc_profiles();
    Json(json!({
        "count": profiles.len(),
        "profiles": profiles
    }))
}
