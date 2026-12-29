//! Read-only shortcut placements for one agent's effective skill inventory.
//!
//! Shortcut metadata is declared under consumer-owned manifest namespaces
//! (`<provider>: { shortcuts: [{ host, phase, group }] }`). CueMesh enforces
//! eligibility and identifier safety without hard-coding product names.
use crate::settings::assistant_home::{placement, valid_agent, valid_skill, valid_slot, PIN_LIMIT};
use cuemesh_core::{Directory, ResourceList, SkillView};
use cuemesh_manifest::{AgentManifest, Capability};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};

pub(super) fn project(
    directory: &Directory,
    agent: &AgentManifest,
    skills: &ResourceList<SkillView>,
    prompt_guidance: &[String],
    provider_filter: Option<&str>,
) -> Vec<Value> {
    if agent.enabled == Some(false)
        || !valid_agent(&agent.id)
        || skills.status != Capability::Supported
        || prompt_guidance.is_empty()
    {
        return Vec::new();
    }
    // Only unique, declared, enabled, non-drifted skills in the agent's
    // prompt allowlist are eligible. A discovered resource sharing a catalog
    // ID cannot substitute for the declared skill.
    let mut eligible = HashMap::new();
    for item in skills.items.iter().flatten() {
        eligible
            .entry(item.id.as_str())
            .and_modify(|unique| *unique = false)
            .or_insert(item.source == "declared" && item.enabled && !item.drift);
    }

    let mut seen = HashSet::new();
    let mut result = Vec::new();
    // Keep the prompt allowlist's binding order, deterministic namespace order,
    // and the manifest's row order.
    for id in prompt_guidance {
        if eligible.get(id.as_str()) != Some(&true) || !valid_skill(id) {
            continue;
        }
        let Some(entry) = directory.set().skill_catalog(id) else {
            continue;
        };
        for (provider, value) in &entry.extra {
            if !valid_slot(provider) {
                continue;
            }
            if let Some(expected) = provider_filter {
                if provider != expected {
                    continue;
                }
            }
            let Some(namespace) = value.as_object().filter(|fields| fields.len() == 1) else {
                continue;
            };
            let Some(rows) = namespace.get("shortcuts").and_then(Value::as_array) else {
                continue;
            };
            for row in rows {
                let Some((host, phase, group)) = placement(row) else {
                    continue;
                };
                if row.as_object().is_none_or(|fields| fields.len() != 3)
                    || !seen.insert((id.as_str(), provider.as_str(), host, phase, group))
                {
                    continue;
                }
                // The catalog supplies identity. Never copy an entire manifest
                // object, an instruction, a path or a capability into the result.
                result.push(json!({
                    "skillId": id,
                    "provider": provider,
                    "host": host,
                    "phase": phase,
                    "group": group
                }));
                if result.len() == PIN_LIMIT {
                    return result;
                }
            }
        }
    }
    result
}

#[cfg(test)]
mod tests;
