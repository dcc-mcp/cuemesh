//! DSH-inspired layered plugin profile & patch composition (`cuemesh.patch.yaml`).
//!
//! Configuration is constructed in ordered layers:
//! 1. Built-in bundle (`default`/`local`, `desktop`, `superagent`, `headless`)
//! 2. Team manifest `plugins` directives
//! 3. Profile patch file(s) (`<home>/profiles/<profile>/cuemesh.patch.yaml` or `.yml`/`.json`)
//! 4. CLI `--patch` overrides
//!
//! Following DeepSeek Harness (DSH / Cordis) semantics, targeting an existing
//! plugin ID with a `config` block performs a **full-block replacement** rather
//! than an implicit deep merge so effective config trees stay predictable and
//! auditable via `cuemesh config dump`.

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use thiserror::Error;

pub const PROFILE_SCHEMA_V1: &str = "cuemesh.profile.v1";

#[derive(Debug, Error)]
pub enum ProfileError {
    #[error("invalid profile name: {0}")]
    InvalidProfileName(String),
    #[error("failed to read profile patch {path}: {source}")]
    Read {
        path: String,
        source: std::io::Error,
    },
    #[error("failed to parse profile patch {path}: {message}")]
    Parse { path: String, message: String },
    #[error("invalid plugin id: {0}")]
    InvalidPluginId(String),
    #[error("invalid patch directive: {0}")]
    InvalidPatch(String),
}

/// One plugin row mounted inside a CueMesh Harness profile.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PluginEntry {
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub disabled: bool,
    #[serde(default = "default_order")]
    pub order: i32,
    #[serde(default = "default_config")]
    pub config: Value,
}

fn default_order() -> i32 {
    50
}

fn default_config() -> Value {
    json!({})
}

/// A DSH/Cordis-style patch operation in `cuemesh.patch.yaml` or `--patch`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum PatchDirective {
    /// Mount one or more new plugin rows (or replace if an identical ID already exists).
    Insert { insert: Vec<PluginEntry> },
    /// Override or remove an existing plugin row by ID.
    /// When `config` is present, it replaces the plugin's entire config block.
    Target {
        id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        name: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        disabled: Option<bool>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        order: Option<i32>,
        #[serde(default)]
        remove: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        config: Option<Value>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AppliedLayer {
    pub kind: String,
    pub source: String,
    pub directives: usize,
}

/// Fully resolved Harness plugin composition tree (auditable via `cuemesh config dump`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ResolvedProfile {
    pub schema: String,
    pub profile: String,
    pub bundle: String,
    pub layers: Vec<AppliedLayer>,
    pub plugins: Vec<PluginEntry>,
}

impl ResolvedProfile {
    pub fn plugin(&self, id: &str) -> Option<&PluginEntry> {
        self.plugins.iter().find(|entry| entry.id == id)
    }

    pub fn is_enabled(&self, id: &str) -> bool {
        self.plugin(id).is_some_and(|entry| !entry.disabled)
    }
}

pub fn validate_profile_name(name: &str) -> Result<(), ProfileError> {
    if name.is_empty()
        || name.len() > 64
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
    {
        return Err(ProfileError::InvalidProfileName(name.to_string()));
    }
    Ok(())
}

pub fn validate_plugin_id(id: &str) -> Result<(), ProfileError> {
    if id.is_empty()
        || id.len() > 128
        || !id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'/'))
    {
        return Err(ProfileError::InvalidPluginId(id.to_string()));
    }
    Ok(())
}

/// Built-in ordered plugin stack for a named bundle (`default`/`local`, `desktop`,
/// `superagent`, `headless`). Custom profile names inherit from `default` and apply
/// their own `profiles/<name>/cuemesh.patch.yaml`.
pub fn builtin_bundle(profile_name: &str) -> (&'static str, Vec<PluginEntry>) {
    let mut plugins = vec![
        PluginEntry {
            id: "blob-store".into(),
            name: "@cuemesh/blob-store-localfs".into(),
            disabled: false,
            order: 10,
            config: json!({
                "backend": "localfs",
                "max_artifact_bytes": 16 * 1024 * 1024
            }),
        },
        PluginEntry {
            id: "audit-sink".into(),
            name: "@cuemesh/audit-sink-memory".into(),
            disabled: false,
            order: 15,
            config: json!({
                "backend": "memory",
                "max_events": 1000,
                "jsonl_path": null
            }),
        },
        PluginEntry {
            id: "policy-guard".into(),
            name: "@cuemesh/policy-guard".into(),
            disabled: false,
            order: 20,
            config: json!({
                "enforcement": "enforce",
                "default_decision": "ask",
                "approval_timeout_secs": 300,
                "allow_readonly_tools": true,
                "allow_readonly_dcc": true,
                "rules": []
            }),
        },
        PluginEntry {
            id: "dcc-capabilities".into(),
            name: "@cuemesh/dcc-capabilities".into(),
            disabled: false,
            order: 30,
            config: json!({
                "include_builtins": true,
                "profiles": {}
            }),
        },
        PluginEntry {
            id: "skills-provider".into(),
            name: "@cuemesh/skills-over-mcp".into(),
            disabled: false,
            order: 35,
            config: json!({
                "protocol": "io.modelcontextprotocol/skills",
                "directory_read": true,
                "include_live_dcc_skills": true,
                "dirs": []
            }),
        },
        PluginEntry {
            id: "evolution-engine".into(),
            name: "@cuemesh/evolution-gear".into(),
            disabled: false,
            order: 40,
            config: json!({
                "algorithms": ["ace", "gepa", "rrsi", "opro", "darwinx", "curriculum"],
                "require_review_before_promote": true,
                "auto_ingest_curriculum": true,
                "small_suite_exact_threshold": 48,
                "darwinx_max_gap_bps": 2000
            }),
        },
        PluginEntry {
            id: "super-router".into(),
            name: "@cuemesh/super-router".into(),
            disabled: false,
            order: 50,
            config: json!({
                "default_mode": "fast",
                "max_call_depth": 3,
                "reject_call_cycles": true,
                "use_promoted_strategies": true,
                "preferred_order": ["deepseek-coder", "claude", "codex", "codebuddy", "workbuddy", "kimi-cli"]
            }),
        },
        PluginEntry {
            id: "subagent-orchestrator".into(),
            name: "@cuemesh/subagent-orchestrator".into(),
            disabled: false,
            order: 55,
            config: json!({
                "max_parallel_subagents": 6,
                "default_timeout_secs": 300,
                "max_hyra_iterations": 4,
                "cascade_cancel": true
            }),
        },
        PluginEntry {
            id: "mcp-server".into(),
            name: "@cuemesh/mcp-server".into(),
            disabled: false,
            order: 60,
            config: json!({
                "path": "/mcp",
                "tools_list_changed": true,
                "skills_extension": true,
                "compact_meta_tools": true,
                "tool_groups": ["superagent", "feeds", "memory", "mesh", "dcc", "surface", "artifacts"]
            }),
        },
        PluginEntry {
            id: "a2a-gateway".into(),
            name: "@cuemesh/a2a-gateway".into(),
            disabled: false,
            order: 65,
            config: json!({
                "allow_auto_route": true,
                "async_tasks": true
            }),
        },
        PluginEntry {
            id: "channel-watchers".into(),
            name: "@cuemesh/channel-watchers".into(),
            disabled: false,
            order: 70,
            config: json!({
                "wecom": true,
                "feishu": true,
                "bridge": true
            }),
        },
        PluginEntry {
            id: "web-ui".into(),
            name: "@cuemesh/web-ui".into(),
            disabled: true,
            order: 75,
            config: json!({
                "dir": null
            }),
        },
    ];

    let bundle = match profile_name {
        "superagent" => {
            if let Some(router) = plugins.iter_mut().find(|p| p.id == "super-router") {
                router.config = json!({
                    "default_mode": "auto",
                    "max_call_depth": 4,
                    "reject_call_cycles": true,
                    "use_promoted_strategies": true,
                    "preferred_order": ["deepseek-coder", "claude", "codex", "codebuddy", "workbuddy", "kimi-cli"]
                });
            }
            if let Some(skills) = plugins.iter_mut().find(|p| p.id == "skills-provider") {
                skills.config = json!({
                    "protocol": "io.modelcontextprotocol/skills",
                    "directory_read": true,
                    "include_live_dcc_skills": false,
                    "dirs": []
                });
            }
            if let Some(mcp) = plugins.iter_mut().find(|p| p.id == "mcp-server") {
                mcp.config = json!({
                    "path": "/mcp",
                    "tools_list_changed": true,
                    "skills_extension": true,
                    "compact_meta_tools": true,
                    "tool_groups": ["superagent", "feeds", "memory", "mesh", "dcc", "surface"]
                });
            }
            if let Some(orch) = plugins.iter_mut().find(|p| p.id == "subagent-orchestrator") {
                orch.config = json!({
                    "max_parallel_subagents": 12,
                    "default_timeout_secs": 600,
                    "max_hyra_iterations": 5,
                    "cascade_cancel": true
                });
            }
            if let Some(evo) = plugins.iter_mut().find(|p| p.id == "evolution-engine") {
                evo.config = json!({
                    "algorithms": ["ace", "gepa", "rrsi", "opro", "darwinx", "curriculum"],
                    "require_review_before_promote": true,
                    "auto_ingest_curriculum": true,
                    "small_suite_exact_threshold": 48,
                    "darwinx_max_gap_bps": 1500
                });
            }
            "superagent"
        }
        "desktop" => {
            if let Some(policy) = plugins.iter_mut().find(|p| p.id == "policy-guard") {
                policy.config = json!({
                    "enforcement": "enforce",
                    "default_decision": "ask",
                    "approval_timeout_secs": 600,
                    "allow_readonly_tools": true,
                    "allow_readonly_dcc": true,
                    "inbox_notifications": true,
                    "rules": []
                });
            }
            "desktop"
        }
        "headless" | "cloud" => {
            if let Some(dcc) = plugins.iter_mut().find(|p| p.id == "dcc-capabilities") {
                dcc.disabled = true;
            }
            if let Some(skills) = plugins.iter_mut().find(|p| p.id == "skills-provider") {
                skills.config = json!({
                    "protocol": "io.modelcontextprotocol/skills",
                    "directory_read": true,
                    "include_live_dcc_skills": false,
                    "dirs": []
                });
            }
            if let Some(mcp) = plugins.iter_mut().find(|p| p.id == "mcp-server") {
                mcp.config = json!({
                    "path": "/mcp",
                    "tools_list_changed": true,
                    "skills_extension": true,
                    "compact_meta_tools": true,
                    "tool_groups": ["superagent", "feeds", "memory"]
                });
            }
            if let Some(watchers) = plugins.iter_mut().find(|p| p.id == "channel-watchers") {
                watchers.disabled = true;
            }
            if let Some(policy) = plugins.iter_mut().find(|p| p.id == "policy-guard") {
                policy.config = json!({
                    "enforcement": "enforce",
                    "default_decision": "deny",
                    "approval_timeout_secs": 120,
                    "allow_readonly_tools": true,
                    "rules": []
                });
            }
            if profile_name == "cloud" {
                "cloud"
            } else {
                "headless"
            }
        }
        "local" | "default" => "default",
        _ => "default",
    };

    (bundle, plugins)
}

/// Parse a YAML or JSON patch document (either a sequence of directives or a single directive).
pub fn parse_patch_str(raw: &str, source_label: &str) -> Result<Vec<PatchDirective>, ProfileError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(Vec::new());
    }
    let value: Value = serde_yaml::from_str(trimmed).map_err(|err| ProfileError::Parse {
        path: source_label.to_string(),
        message: err.to_string(),
    })?;
    parse_patch_value(value, source_label)
}

pub fn parse_patch_value(
    value: Value,
    source_label: &str,
) -> Result<Vec<PatchDirective>, ProfileError> {
    match value {
        Value::Null => Ok(Vec::new()),
        Value::Array(items) => items
            .into_iter()
            .map(|item| {
                serde_json::from_value::<PatchDirective>(item).map_err(|err| ProfileError::Parse {
                    path: source_label.to_string(),
                    message: err.to_string(),
                })
            })
            .collect(),
        Value::Object(_) => {
            let single = serde_json::from_value::<PatchDirective>(value).map_err(|err| {
                ProfileError::Parse {
                    path: source_label.to_string(),
                    message: err.to_string(),
                }
            })?;
            Ok(vec![single])
        }
        _ => Err(ProfileError::Parse {
            path: source_label.to_string(),
            message: "patch document must be a YAML/JSON list or directive object".into(),
        }),
    }
}

pub fn load_patch_file(path: &Path) -> Result<Vec<PatchDirective>, ProfileError> {
    let raw = fs::read_to_string(path).map_err(|source| ProfileError::Read {
        path: path.display().to_string(),
        source,
    })?;
    parse_patch_str(&raw, &path.display().to_string())
}

/// Discover profile patch files under `<home_root>/cuemesh.patch.{yaml,yml,json}`
/// and `<home_root>/profiles/<profile>/cuemesh.patch.{yaml,yml,json}`.
pub fn discover_profile_patches(home_root: &Path, profile_name: &str) -> Vec<std::path::PathBuf> {
    let candidates = [
        home_root.join("cuemesh.patch.yaml"),
        home_root.join("cuemesh.patch.yml"),
        home_root.join("cuemesh.patch.json"),
        home_root
            .join("profiles")
            .join(profile_name)
            .join("cuemesh.patch.yaml"),
        home_root
            .join("profiles")
            .join(profile_name)
            .join("cuemesh.patch.yml"),
        home_root
            .join("profiles")
            .join(profile_name)
            .join("cuemesh.patch.json"),
    ];
    candidates.into_iter().filter(|p| p.is_file()).collect()
}

/// Apply ordered layers onto a base bundle to produce a deterministic [`ResolvedProfile`].
pub fn resolve_profile(
    profile_name: &str,
    manifest_patches: &[PatchDirective],
    patch_files: &[&Path],
    inline_patches: &[(String, Vec<PatchDirective>)],
) -> Result<ResolvedProfile, ProfileError> {
    validate_profile_name(profile_name)?;
    let (bundle, base_plugins) = builtin_bundle(profile_name);
    let mut table: BTreeMap<String, PluginEntry> = BTreeMap::new();
    for entry in base_plugins {
        table.insert(entry.id.clone(), entry);
    }

    let mut layers = vec![AppliedLayer {
        kind: "bundle".into(),
        source: bundle.into(),
        directives: table.len(),
    }];

    if !manifest_patches.is_empty() {
        apply_directives(&mut table, manifest_patches)?;
        layers.push(AppliedLayer {
            kind: "manifest".into(),
            source: "team-manifests".into(),
            directives: manifest_patches.len(),
        });
    }

    for path in patch_files {
        let directives = load_patch_file(path)?;
        if !directives.is_empty() {
            apply_directives(&mut table, &directives)?;
            layers.push(AppliedLayer {
                kind: "patch-file".into(),
                source: path.display().to_string(),
                directives: directives.len(),
            });
        }
    }

    for (source, directives) in inline_patches {
        if !directives.is_empty() {
            apply_directives(&mut table, directives)?;
            layers.push(AppliedLayer {
                kind: "cli-patch".into(),
                source: source.clone(),
                directives: directives.len(),
            });
        }
    }

    let mut plugins: Vec<PluginEntry> = table.into_values().collect();
    plugins.sort_by(|a, b| a.order.cmp(&b.order).then_with(|| a.id.cmp(&b.id)));

    Ok(ResolvedProfile {
        schema: PROFILE_SCHEMA_V1.into(),
        profile: profile_name.into(),
        bundle: bundle.into(),
        layers,
        plugins,
    })
}

fn apply_directives(
    table: &mut BTreeMap<String, PluginEntry>,
    directives: &[PatchDirective],
) -> Result<(), ProfileError> {
    for directive in directives {
        match directive {
            PatchDirective::Insert { insert } => {
                for entry in insert {
                    validate_plugin_id(&entry.id)?;
                    if entry.name.trim().is_empty() {
                        return Err(ProfileError::InvalidPatch(format!(
                            "inserted plugin '{}' requires a non-empty name",
                            entry.id
                        )));
                    }
                    table.insert(entry.id.clone(), entry.clone());
                }
            }
            PatchDirective::Target {
                id,
                name,
                disabled,
                order,
                remove,
                config,
            } => {
                validate_plugin_id(id)?;
                if *remove {
                    table.remove(id);
                    continue;
                }
                if let Some(existing) = table.get_mut(id) {
                    if let Some(name) = name {
                        if name.trim().is_empty() {
                            return Err(ProfileError::InvalidPatch(format!(
                                "plugin '{id}' name cannot be empty"
                            )));
                        }
                        existing.name = name.clone();
                    }
                    if let Some(disabled) = disabled {
                        existing.disabled = *disabled;
                    }
                    if let Some(order) = order {
                        existing.order = *order;
                    }
                    // DSH invariant: config override is full-block replacement.
                    if let Some(config) = config {
                        existing.config = config.clone();
                    }
                } else {
                    let Some(name) = name else {
                        return Err(ProfileError::InvalidPatch(format!(
                            "target plugin '{id}' does not exist; supply 'name' or use 'insert'"
                        )));
                    };
                    table.insert(
                        id.clone(),
                        PluginEntry {
                            id: id.clone(),
                            name: name.clone(),
                            disabled: disabled.unwrap_or(false),
                            order: order.unwrap_or_else(default_order),
                            config: config.clone().unwrap_or_else(default_config),
                        },
                    );
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolves_superagent_bundle_and_full_block_config_override() {
        let patch_yaml = r#"
- insert:
    - id: custom-worker-preset
      name: "@cuemesh/worker-preset"
      order: 85
      config:
        role: houdini-fx
        max_steps: 12
- id: policy-guard
  config:
    enforcement: audit_only
    default_decision: allow
    rules: []
- id: channel-watchers
  disabled: true
"#;
        let directives = parse_patch_str(patch_yaml, "test.patch.yaml").unwrap();
        let resolved =
            resolve_profile("superagent", &[], &[], &[("inline".into(), directives)]).unwrap();

        assert_eq!(resolved.bundle, "superagent");
        assert!(resolved.is_enabled("custom-worker-preset"));
        assert!(resolved.is_enabled("evolution-engine"));
        assert!(!resolved.is_enabled("channel-watchers"));

        // Full-block replacement: old keys like allow_readonly_dcc are NOT silently merged in.
        let policy = resolved.plugin("policy-guard").unwrap();
        assert_eq!(policy.config["enforcement"], "audit_only");
        assert!(policy.config.get("allow_readonly_dcc").is_none());

        // Sorted deterministically by order then id.
        let orders: Vec<i32> = resolved.plugins.iter().map(|p| p.order).collect();
        let mut sorted = orders.clone();
        sorted.sort();
        assert_eq!(orders, sorted);
    }

    #[test]
    fn remove_directive_unmounts_plugin_cleanly() {
        let directives = parse_patch_str("- id: a2a-gateway\n  remove: true\n", "rm").unwrap();
        let resolved = resolve_profile("default", &directives, &[], &[]).unwrap();
        assert!(resolved.plugin("a2a-gateway").is_none());
    }

    #[test]
    fn targeting_unknown_plugin_without_name_fails() {
        let directives = parse_patch_str("- id: nonexistent\n  disabled: true\n", "bad").unwrap();
        let err = resolve_profile("default", &directives, &[], &[]).unwrap_err();
        assert!(matches!(err, ProfileError::InvalidPatch(_)));
    }

    #[test]
    fn web_ui_plugin_is_disabled_by_default_and_configurable_via_patch() {
        for profile in [
            "default",
            "local",
            "desktop",
            "superagent",
            "headless",
            "cloud",
        ] {
            let resolved = resolve_profile(profile, &[], &[], &[]).unwrap();
            let entry = resolved
                .plugin("web-ui")
                .expect("builtin bundle includes web-ui plugin");
            assert!(
                entry.disabled,
                "web-ui must be disabled by default in {profile}"
            );
            assert!(!resolved.is_enabled("web-ui"));
            assert_eq!(entry.config, json!({ "dir": null }));
        }

        let enable_patch = parse_patch_str("- id: web-ui\n  disabled: false\n", "enable").unwrap();
        let enabled =
            resolve_profile("default", &[], &[], &[("cli".into(), enable_patch)]).unwrap();
        assert!(enabled.is_enabled("web-ui"));
        assert_eq!(
            enabled.plugin("web-ui").unwrap().config,
            json!({ "dir": null })
        );

        let custom_dir_patch = parse_patch_str(
            "- id: web-ui\n  disabled: false\n  config:\n    dir: /srv/custom-web\n",
            "custom-dir",
        )
        .unwrap();
        let custom =
            resolve_profile("default", &[], &[], &[("cli".into(), custom_dir_patch)]).unwrap();
        assert!(custom.is_enabled("web-ui"));
        assert_eq!(
            custom.plugin("web-ui").unwrap().config,
            json!({ "dir": "/srv/custom-web" })
        );
    }
}
