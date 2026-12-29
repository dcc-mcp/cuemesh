//! Read-only home placements for one agent's effective skill inventory.
use crate::settings::assistant_home::{placement, valid_agent, valid_skill, PIN_LIMIT};
use cuemesh_core::{Directory, ResourceList, SkillView};
use cuemesh_manifest::{AgentManifest, Capability};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};

pub(super) fn project(
    directory: &Directory,
    agent: &AgentManifest,
    skills: &ResourceList<SkillView>,
    prompt_guidance: &[String],
) -> Vec<Value> {
    if agent.enabled == Some(false)
        || !valid_agent(&agent.id)
        || skills.status != Capability::Supported
        || prompt_guidance.is_empty()
        || !directory
            .team()
            .catalogs
            .skills
            .iter()
            .any(|entry| entry.extra.contains_key("buddy"))
    {
        return Vec::new();
    }
    // Match Desktop's agentGuidance trust boundary. A discovered resource
    // sharing a catalog ID cannot substitute for the declared skill.
    let mut eligible = HashMap::new();
    for item in skills.items.iter().flatten() {
        eligible
            .entry(item.id.as_str())
            .and_modify(|unique| *unique = false)
            .or_insert(item.source == "declared" && item.enabled && !item.drift);
    }

    let mut seen = HashSet::new();
    let mut result = Vec::new();
    // Keep the prompt allowlist's binding order and the manifest's row order.
    for id in prompt_guidance {
        if eligible.get(id.as_str()) != Some(&true) || !valid_skill(id) {
            continue;
        }
        let Some(buddy) = directory
            .set()
            .skill_catalog(id)
            .and_then(|entry| entry.extra.get("buddy"))
            .and_then(Value::as_object)
            .filter(|fields| fields.len() == 1)
        else {
            continue;
        };
        let Some(rows) = buddy.get("shortcuts").and_then(Value::as_array) else {
            continue;
        };
        for row in rows {
            let Some((host, phase, group)) = placement(row) else {
                continue;
            };
            if row.as_object().is_none_or(|fields| fields.len() != 3)
                || !seen.insert((id, host, phase, group))
            {
                continue;
            }
            // The catalog supplies identity. Never copy an entire manifest
            // object, an instruction, a path or a capability into the result.
            result.push(json!({"skillId":id,"host":host,"phase":phase,"group":group}));
            if result.len() == PIN_LIMIT {
                return result;
            }
        }
    }
    result
}

#[cfg(test)]
mod tests;
