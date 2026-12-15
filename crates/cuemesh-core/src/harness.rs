//! DeepSeek Harness (DSH) + Hunyuan Harness-inspired plugin kernel for CueMesh.
//!
//! Combines three architectural principles:
//! 1. **Three-Role Seam Pattern (DSH)**: Every core capability separates
//!    `Service Definition` (seam name), `Service Provider` (mounted plugin), and
//!    `Consumer` (components depending on the seam).
//! 2. **Reversible Plugin Lifecycle (Cordis)**: Plugins can be mounted, unmounted,
//!    toggled, or reconfigured with full-block config replacement at runtime while
//!    atomically updating seam bindings and topology revision.
//! 3. **Behavior-Centric Progressive Disclosure (Hunyuan Harness Handbook)**:
//!    Every plugin declares the concrete agent behaviors, API/MCP/CLI surfaces,
//!    and config keys it owns so humans and coding agents (Codex, WorkBuddy,
//!    Claude Code) can inspect the live harness without reading source code.

use cuemesh_manifest::profile::{
    validate_plugin_id, AppliedLayer, PluginEntry, ResolvedProfile, PROFILE_SCHEMA_V1,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, RwLock};
use thiserror::Error;

pub const HARNESS_TOPOLOGY_SCHEMA_V1: &str = "cuemesh.harness.topology.v1";

#[derive(Debug, Error)]
pub enum HarnessError {
    #[error("plugin not found: {0}")]
    PluginNotFound(String),
    #[error("invalid plugin id: {0}")]
    InvalidPluginId(String),
    #[error("plugin name cannot be empty")]
    EmptyPluginName,
    #[error("harness lock poisoned")]
    LockPoisoned,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum PluginRole {
    ServiceProvider,
    Router,
    Orchestrator,
    Middleware,
    Transport,
    WorkerPreset,
    Watcher,
}

/// Behavior-centric declaration (Hunyuan Harness Handbook BGPD).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BehaviorSpec {
    pub id: String,
    pub summary: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub surfaces: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub config_keys: Vec<String>,
}

/// Complete mounted plugin record inside [`HarnessKernel`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HarnessPluginSpec {
    pub id: String,
    pub name: String,
    pub role: PluginRole,
    pub order: i32,
    pub enabled: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub provides: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub requires: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub consumes: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub behaviors: Vec<BehaviorSpec>,
    pub config: Value,
    pub revision: u64,
}

/// Three-Role Seam binding snapshot (`seam -> active provider + consumers`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SeamBinding {
    pub seam: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub provider_plugin_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub provider_name: Option<String>,
    pub active: bool,
    pub consumers: Vec<String>,
}

/// Full inspectable harness topology (served at `GET /api/v1/harness/topology`
/// and `resources/read` -> `cuemesh://harness/topology`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HarnessTopology {
    pub schema: String,
    pub profile: String,
    pub bundle: String,
    pub revision: u64,
    pub layers: Vec<AppliedLayer>,
    pub seams: Vec<SeamBinding>,
    pub plugins: Vec<HarnessPluginSpec>,
    pub behaviors: Vec<BehaviorIndexEntry>,
    #[serde(default)]
    pub warnings: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BehaviorIndexEntry {
    pub id: String,
    pub plugin_id: String,
    pub active: bool,
    pub summary: String,
    pub surfaces: Vec<String>,
}

struct KernelInner {
    profile: String,
    bundle: String,
    layers: Vec<AppliedLayer>,
    plugins: BTreeMap<String, HarnessPluginSpec>,
    revision: u64,
}

/// Thread-safe, reversible Harness plugin registry.
#[derive(Clone)]
pub struct HarnessKernel {
    inner: Arc<RwLock<KernelInner>>,
}

impl HarnessKernel {
    pub fn from_resolved(resolved: ResolvedProfile) -> Self {
        let mut plugins = BTreeMap::new();
        for entry in resolved.plugins {
            let spec = hydrate_plugin(entry, 1);
            plugins.insert(spec.id.clone(), spec);
        }
        Self {
            inner: Arc::new(RwLock::new(KernelInner {
                profile: resolved.profile,
                bundle: resolved.bundle,
                layers: resolved.layers,
                plugins,
                revision: 1,
            })),
        }
    }

    pub fn default_local() -> Self {
        let resolved = cuemesh_manifest::profile::resolve_profile("default", &[], &[], &[])
            .expect("default profile must resolve");
        Self::from_resolved(resolved)
    }

    pub fn revision(&self) -> u64 {
        self.inner.read().map(|g| g.revision).unwrap_or(0)
    }

    pub fn profile_name(&self) -> String {
        self.inner
            .read()
            .map(|g| g.profile.clone())
            .unwrap_or_else(|_| "default".into())
    }

    pub fn is_enabled(&self, id: &str) -> bool {
        self.inner
            .read()
            .ok()
            .and_then(|g| g.plugins.get(id).map(|p| p.enabled))
            .unwrap_or(false)
    }

    pub fn plugin(&self, id: &str) -> Option<HarnessPluginSpec> {
        self.inner
            .read()
            .ok()
            .and_then(|g| g.plugins.get(id).cloned())
    }

    pub fn plugin_config(&self, id: &str) -> Option<Value> {
        self.inner.read().ok().and_then(|g| {
            g.plugins
                .get(id)
                .filter(|p| p.enabled)
                .map(|p| p.config.clone())
        })
    }

    pub fn plugins(&self) -> Vec<HarnessPluginSpec> {
        let Ok(guard) = self.inner.read() else {
            return Vec::new();
        };
        sorted_plugins(&guard.plugins)
    }

    /// Reversible runtime toggle of a plugin.
    pub fn toggle_plugin(
        &self,
        id: &str,
        enabled: bool,
    ) -> Result<HarnessPluginSpec, HarnessError> {
        let mut guard = self.inner.write().map_err(|_| HarnessError::LockPoisoned)?;
        let next_rev = guard.revision + 1;
        let plugin = guard
            .plugins
            .get_mut(id)
            .ok_or_else(|| HarnessError::PluginNotFound(id.into()))?;
        plugin.enabled = enabled;
        plugin.revision = next_rev;
        let snapshot = plugin.clone();
        guard.revision = next_rev;
        Ok(snapshot)
    }

    /// Full-block config replacement (DSH semantics) with revision bump.
    pub fn replace_plugin_config(
        &self,
        id: &str,
        config: Value,
    ) -> Result<HarnessPluginSpec, HarnessError> {
        let mut guard = self.inner.write().map_err(|_| HarnessError::LockPoisoned)?;
        let next_rev = guard.revision + 1;
        let plugin = guard
            .plugins
            .get_mut(id)
            .ok_or_else(|| HarnessError::PluginNotFound(id.into()))?;
        plugin.config = config;
        plugin.revision = next_rev;
        let snapshot = plugin.clone();
        guard.revision = next_rev;
        Ok(snapshot)
    }

    /// Mount or replace a plugin entry dynamically.
    pub fn mount_plugin(&self, entry: PluginEntry) -> Result<HarnessPluginSpec, HarnessError> {
        validate_plugin_id(&entry.id)
            .map_err(|_| HarnessError::InvalidPluginId(entry.id.clone()))?;
        if entry.name.trim().is_empty() {
            return Err(HarnessError::EmptyPluginName);
        }
        let mut guard = self.inner.write().map_err(|_| HarnessError::LockPoisoned)?;
        let next_rev = guard.revision + 1;
        let spec = hydrate_plugin(entry, next_rev);
        guard.plugins.insert(spec.id.clone(), spec.clone());
        guard.revision = next_rev;
        Ok(spec)
    }

    /// Unmount a plugin cleanly with zero leftover state.
    pub fn unmount_plugin(&self, id: &str) -> Result<bool, HarnessError> {
        let mut guard = self.inner.write().map_err(|_| HarnessError::LockPoisoned)?;
        let removed = guard.plugins.remove(id).is_some();
        if removed {
            guard.revision += 1;
        }
        Ok(removed)
    }

    /// Full Behavior-Guided Progressive Disclosure topology.
    pub fn topology(&self) -> HarnessTopology {
        let Ok(guard) = self.inner.read() else {
            return HarnessTopology {
                schema: HARNESS_TOPOLOGY_SCHEMA_V1.into(),
                profile: "default".into(),
                bundle: "default".into(),
                revision: 0,
                layers: Vec::new(),
                seams: Vec::new(),
                plugins: Vec::new(),
                behaviors: Vec::new(),
                warnings: vec!["harness lock poisoned".into()],
            };
        };
        let plugins = sorted_plugins(&guard.plugins);
        let mut seam_names = BTreeSet::new();
        for p in &plugins {
            for s in &p.provides {
                seam_names.insert(s.clone());
            }
            for s in &p.requires {
                seam_names.insert(s.clone());
            }
            for s in &p.consumes {
                seam_names.insert(s.clone());
            }
        }

        let mut seams = Vec::new();
        let mut active_seams = BTreeSet::new();
        for seam in seam_names {
            let provider = plugins
                .iter()
                .rev()
                .find(|p| p.enabled && p.provides.iter().any(|s| s == &seam));
            let consumers: Vec<String> = plugins
                .iter()
                .filter(|p| {
                    p.enabled
                        && (p.consumes.iter().any(|s| s == &seam)
                            || p.requires.iter().any(|s| s == &seam))
                })
                .map(|p| p.id.clone())
                .collect();
            if provider.is_some() {
                active_seams.insert(seam.clone());
            }
            seams.push(SeamBinding {
                seam,
                provider_plugin_id: provider.map(|p| p.id.clone()),
                provider_name: provider.map(|p| p.name.clone()),
                active: provider.is_some(),
                consumers,
            });
        }

        let mut warnings = Vec::new();
        for p in &plugins {
            if !p.enabled {
                continue;
            }
            for req in &p.requires {
                if !active_seams.contains(req) {
                    warnings.push(format!(
                        "plugin '{}' requires inactive seam '{}'",
                        p.id, req
                    ));
                }
            }
        }

        let mut behaviors = Vec::new();
        for p in &plugins {
            for b in &p.behaviors {
                behaviors.push(BehaviorIndexEntry {
                    id: b.id.clone(),
                    plugin_id: p.id.clone(),
                    active: p.enabled,
                    summary: b.summary.clone(),
                    surfaces: b.surfaces.clone(),
                });
            }
        }

        HarnessTopology {
            schema: HARNESS_TOPOLOGY_SCHEMA_V1.into(),
            profile: guard.profile.clone(),
            bundle: guard.bundle.clone(),
            revision: guard.revision,
            layers: guard.layers.clone(),
            seams,
            plugins,
            behaviors,
            warnings,
        }
    }

    /// Auditable resolved configuration dump (analogous to `dsh --dump-config`).
    pub fn dump_config(&self) -> Value {
        let Ok(guard) = self.inner.read() else {
            return json!({});
        };
        let plugins: Vec<PluginEntry> = sorted_plugins(&guard.plugins)
            .into_iter()
            .map(|p| PluginEntry {
                id: p.id,
                name: p.name,
                disabled: !p.enabled,
                order: p.order,
                config: p.config,
            })
            .collect();
        json!({
            "schema": PROFILE_SCHEMA_V1,
            "profile": guard.profile,
            "bundle": guard.bundle,
            "revision": guard.revision,
            "layers": guard.layers,
            "plugins": plugins,
        })
    }
}

fn sorted_plugins(map: &BTreeMap<String, HarnessPluginSpec>) -> Vec<HarnessPluginSpec> {
    let mut list: Vec<HarnessPluginSpec> = map.values().cloned().collect();
    list.sort_by(|a, b| a.order.cmp(&b.order).then_with(|| a.id.cmp(&b.id)));
    list
}

fn hydrate_plugin(entry: PluginEntry, revision: u64) -> HarnessPluginSpec {
    let (role, provides, requires, consumes, behaviors) = builtin_metadata(&entry.id, &entry.name);
    HarnessPluginSpec {
        id: entry.id,
        name: entry.name,
        role,
        order: entry.order,
        enabled: !entry.disabled,
        provides,
        requires,
        consumes,
        behaviors,
        config: entry.config,
        revision,
    }
}

fn builtin_metadata(
    id: &str,
    name: &str,
) -> (
    PluginRole,
    Vec<String>,
    Vec<String>,
    Vec<String>,
    Vec<BehaviorSpec>,
) {
    match id {
        "blob-store" => (
            PluginRole::ServiceProvider,
            vec!["blob-store".into()],
            vec![],
            vec![],
            vec![BehaviorSpec {
                id: "artifacts.content_addressed_store".into(),
                summary: "Store binary/text artifacts and serve lightweight artifact:// URIs".into(),
                surfaces: vec![
                    "GET/POST /api/v1/artifacts".into(),
                    "mcp:tools/call(publish_artifact)".into(),
                    "mcp:resources/read(artifact://...)".into(),
                ],
                config_keys: vec!["backend".into(), "max_artifact_bytes".into()],
            }],
        ),
        "audit-sink" => (
            PluginRole::ServiceProvider,
            vec!["audit-sink".into()],
            vec![],
            vec![],
            vec![BehaviorSpec {
                id: "observability.structured_audit".into(),
                summary: "Record secret-redacted audit trail for delegations, evolution promotions, policy checks, and approvals".into(),
                surfaces: vec!["GET /api/v1/harness/audit".into()],
                config_keys: vec!["backend".into(), "max_events".into(), "jsonl_path".into()],
            }],
        ),
        "policy-guard" => (
            PluginRole::Middleware,
            vec!["policy-engine".into()],
            vec![],
            vec!["audit-sink".into()],
            vec![BehaviorSpec {
                id: "policy.interrupt_and_approval".into(),
                summary: "Evaluate tool/permission requests against cuemesh.policy.v1 and coordinate approval suspension".into(),
                surfaces: vec![
                    "GET /api/v1/approvals".into(),
                    "POST /api/v1/approvals/{id}".into(),
                    "mcp:tools/call(cuemesh_approve)".into(),
                ],
                config_keys: vec![
                    "enforcement".into(),
                    "default_decision".into(),
                    "approval_timeout_secs".into(),
                    "allow_readonly_dcc".into(),
                    "rules".into(),
                ],
            }],
        ),
        "dcc-capabilities" => (
            PluginRole::ServiceProvider,
            vec!["dcc-capabilities".into()],
            vec![],
            vec!["policy-engine".into()],
            vec![BehaviorSpec {
                id: "dcc.declarative_profiles".into(),
                summary: "Map arbitrary DCC hosts (Maya, Blender, Houdini, 3ds Max, Unreal, Photoshop, Nuke) to scene/viewport/action tools".into(),
                surfaces: vec![
                    "GET /api/v1/harness/dcc-profiles".into(),
                    "GET /api/v1/dcc/instances".into(),
                    "GET /api/v1/dcc/context".into(),
                ],
                config_keys: vec!["include_builtins".into(), "profiles".into()],
            }],
        ),
        "skills-provider" => (
            PluginRole::ServiceProvider,
            vec!["skills-provider".into()],
            vec![],
            vec!["dcc-capabilities".into()],
            vec![BehaviorSpec {
                id: "skills.progressive_disclosure".into(),
                summary: "Serve SEP-2640 (io.modelcontextprotocol/skills) 3-tier progressive skill catalogs with SHA-256 resource digests".into(),
                surfaces: vec![
                    "mcp:skills/list".into(),
                    "mcp:skills/get".into(),
                    "mcp:resources/read(skill://...)".into(),
                    "mcp:resources/directory/read".into(),
                ],
                config_keys: vec![
                    "protocol".into(),
                    "directory_read".into(),
                    "include_live_dcc_skills".into(),
                    "dirs".into(),
                ],
            }],
        ),
        "evolution-engine" => (
            PluginRole::ServiceProvider,
            vec!["evolution".into()],
            vec![],
            vec!["audit-sink".into()],
            vec![BehaviorSpec {
                id: "gear.continuous_evolution".into(),
                summary: "Reviewed continuous improvement loop (ACE playbooks, GEPA Pareto search, RRSI screening, OPRO trajectories, DarwinX fresh verification, Curriculum regression synthesis)".into(),
                surfaces: vec![
                    "GET/POST /api/v1/evolution/evidence".into(),
                    "POST /api/v1/evolution/diagnose".into(),
                    "GET/POST /api/v1/evolution/strategies/*".into(),
                    "GET/POST /api/v1/evolution/curriculum/*".into(),
                    "GET/POST /api/v1/evolution/opro/*".into(),
                    "POST /api/v1/evolution/rrsi/screen".into(),
                    "POST /api/v1/evolution/darwinx/verify".into(),
                    "GET/POST /api/v1/contexts/{client_id}/evolution/*".into(),
                    "mcp:tools/call(cuemesh_evolution)".into(),
                ],
                config_keys: vec![
                    "algorithms".into(),
                    "require_review_before_promote".into(),
                    "auto_ingest_curriculum".into(),
                    "small_suite_exact_threshold".into(),
                    "darwinx_max_gap_bps".into(),
                ],
            }],
        ),
        "super-router" => (
            PluginRole::Router,
            vec!["super-router".into()],
            vec![],
            vec!["dcc-capabilities".into(), "evolution".into()],
            vec![BehaviorSpec {
                id: "routing.capability_and_depth_guard".into(),
                summary: "Route goals to best ready agent/DCC specialist using promoted evolution strategies and enforce anti-recursion call chain depth limits".into(),
                surfaces: vec![
                    "GET /api/v1/super/discover".into(),
                    "POST /api/v1/super/runs".into(),
                    "mcp:tools/call(cuemesh_delegate)".into(),
                    "cli:cuemesh delegate".into(),
                ],
                config_keys: vec![
                    "default_mode".into(),
                    "max_call_depth".into(),
                    "reject_call_cycles".into(),
                    "use_promoted_strategies".into(),
                    "preferred_order".into(),
                ],
            }],
        ),
        "subagent-orchestrator" => (
            PluginRole::Orchestrator,
            vec!["subagent-orchestrator".into()],
            vec!["super-router".into()],
            vec![
                "evolution".into(),
                "policy-engine".into(),
                "blob-store".into(),
            ],
            vec![BehaviorSpec {
                id: "orchestration.subagents_fork_and_hyra".into(),
                summary: "Coordinate native session forks, parallel isolated subagents, cascade cancellation (ADR 0006), goals (ADR 0007), and Hyra iterative refinement linked to Gear Curriculum".into(),
                surfaces: vec![
                    "POST /api/v1/sessions/{id}/fork".into(),
                    "GET/POST /api/v1/sessions/{id}/subagents".into(),
                    "POST /api/v1/sessions/{id}/subagents/assign".into(),
                    "POST /api/v1/super/runs".into(),
                    "GET /api/v1/super/runs/{id}/events".into(),
                ],
                config_keys: vec![
                    "max_parallel_subagents".into(),
                    "default_timeout_secs".into(),
                    "max_hyra_iterations".into(),
                    "cascade_cancel".into(),
                ],
            }],
        ),
        "mcp-server" => (
            PluginRole::Transport,
            vec!["mcp-server".into()],
            vec!["skills-provider".into(), "super-router".into()],
            vec![
                "subagent-orchestrator".into(),
                "policy-engine".into(),
                "evolution".into(),
                "blob-store".into(),
            ],
            vec![BehaviorSpec {
                id: "transport.mcp_super_agent".into(),
                summary: "Expose Magpie artifact tools, compact Super Agent meta-tools, and SEP-2640 progressive skills over Streamable HTTP (/mcp) and stdio (cuemesh mcp)".into(),
                surfaces: vec!["POST /mcp".into(), "cli:cuemesh mcp".into()],
                config_keys: vec![
                    "path".into(),
                    "tools_list_changed".into(),
                    "skills_extension".into(),
                    "compact_meta_tools".into(),
                ],
            }],
        ),
        "a2a-gateway" => (
            PluginRole::Transport,
            vec!["a2a-gateway".into()],
            vec!["super-router".into()],
            vec!["skills-provider".into()],
            vec![BehaviorSpec {
                id: "transport.a2a_async_router".into(),
                summary: "Serve Agent-to-Agent protocol with optional auto-routing, tasks/get, tasks/cancel, and dynamic agent-card.json".into(),
                surfaces: vec![
                    "POST /a2a".into(),
                    "GET /.well-known/agent-card.json".into(),
                ],
                config_keys: vec!["allow_auto_route".into(), "async_tasks".into()],
            }],
        ),
        "channel-watchers" => (
            PluginRole::Watcher,
            vec!["channel-watchers".into()],
            vec![],
            vec!["super-router".into()],
            vec![BehaviorSpec {
                id: "intake.channel_watchers".into(),
                summary: "Watch external chat and webhook platforms (WeCom, Feishu, WeChat, Bridge) and route into durable sessions".into(),
                surfaces: vec![
                    "POST /api/v1/channels/{id}/ingress".into(),
                    "POST /api/v1/channels/feishu/events".into(),
                    "POST /api/v1/channels/wecom/events".into(),
                ],
                config_keys: vec!["wecom".into(), "feishu".into(), "bridge".into()],
            }],
        ),
        "web-ui" => (
            PluginRole::Transport,
            vec!["web-ui".into()],
            vec![],
            vec![],
            vec![BehaviorSpec {
                id: "transport.web_ui".into(),
                summary: "Serve built-in Web Chat (/), lightweight Console (/console), and optional custom static SPA bundle".into(),
                surfaces: vec![
                    "GET /".into(),
                    "GET /console".into(),
                    "GET /api/v1/web-auth/network".into(),
                ],
                config_keys: vec!["dir".into()],
            }],
        ),
        _ => {
            let role = if name.contains("worker") || name.contains("preset") {
                PluginRole::WorkerPreset
            } else if name.contains("watch") {
                PluginRole::Watcher
            } else if name.contains("policy") || name.contains("guard") {
                PluginRole::Middleware
            } else {
                PluginRole::ServiceProvider
            };
            (role, vec![id.to_string()], vec![], vec![], vec![])
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cuemesh_manifest::profile::resolve_profile;

    #[test]
    fn kernel_mounts_seams_and_tracks_reversible_toggles() {
        let resolved = resolve_profile("superagent", &[], &[], &[]).unwrap();
        let kernel = HarnessKernel::from_resolved(resolved);

        let topo = kernel.topology();
        assert_eq!(topo.profile, "superagent");
        assert!(topo.warnings.is_empty());
        assert!(topo
            .seams
            .iter()
            .any(|s| s.seam == "skills-provider" && s.active));
        assert!(topo.seams.iter().any(|s| s.seam == "evolution" && s.active));
        assert!(topo
            .behaviors
            .iter()
            .any(|b| b.id == "gear.continuous_evolution" && b.active));

        // Disabling skills-provider surfaces a warning on mcp-server's required seam.
        kernel.toggle_plugin("skills-provider", false).unwrap();
        let degraded = kernel.topology();
        assert_eq!(degraded.revision, 2);
        assert!(degraded
            .warnings
            .iter()
            .any(|w| w.contains("mcp-server") && w.contains("skills-provider")));

        // Re-enabling restores clean topology cleanly.
        kernel.toggle_plugin("skills-provider", true).unwrap();
        assert!(kernel.topology().warnings.is_empty());
    }

    #[test]
    fn kernel_mounts_and_unmounts_custom_worker_preset() {
        let kernel = HarnessKernel::default_local();
        let spec = kernel
            .mount_plugin(PluginEntry {
                id: "houdini-worker".into(),
                name: "@studio/houdini-worker-preset".into(),
                disabled: false,
                order: 90,
                config: json!({"app": "houdini"}),
            })
            .unwrap();
        assert_eq!(spec.role, PluginRole::WorkerPreset);
        assert!(kernel.is_enabled("houdini-worker"));
        assert!(kernel.unmount_plugin("houdini-worker").unwrap());
        assert!(!kernel.is_enabled("houdini-worker"));
    }

    #[test]
    fn web_ui_plugin_is_disabled_by_default_without_topology_warnings() {
        let kernel = HarnessKernel::default_local();
        assert!(!kernel.is_enabled("web-ui"));
        let spec = kernel.plugin("web-ui").expect("web-ui plugin");
        assert_eq!(spec.role, PluginRole::Transport);
        assert!(!spec.enabled);

        let topo = kernel.topology();
        assert!(topo.warnings.is_empty());
        assert!(topo
            .behaviors
            .iter()
            .any(|b| b.id == "transport.web_ui" && !b.active));

        kernel.toggle_plugin("web-ui", true).unwrap();
        assert!(kernel.is_enabled("web-ui"));
        let active_topo = kernel.topology();
        assert!(active_topo.warnings.is_empty());
        assert!(active_topo
            .behaviors
            .iter()
            .any(|b| b.id == "transport.web_ui" && b.active));
    }
}
