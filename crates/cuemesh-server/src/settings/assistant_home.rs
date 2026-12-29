//! Portable shortcut preferences. These identifiers grant no ability to
//! install, load or execute a skill, or to change the active agent or target.
use serde_json::{json, Value};
use std::collections::HashSet;

pub(crate) const PIN_LIMIT: usize = 32;
const PHASES: &[&str] = &[
    "general",
    "concept",
    "modeling",
    "rigging",
    "animation",
    "lookdev",
    "fx",
    "rendering",
    "compositing",
    "review",
    "publish",
];

// Desktop stageSkills/rules.ts accepts desktop or hostKey(id) == id.
// The canonical HostTheme profile takes precedence over catalog aliases.
const HOSTS: &[&str] = &[
    "3dsmax",
    "aftereffects",
    "autocad",
    "blender",
    "blockbench",
    "c4d",
    "capcut",
    "cascadeur",
    "clarisse",
    "clo3d",
    "comfyui",
    "davinci",
    "desktop",
    "embergen",
    "epic",
    "excel",
    "freecad",
    "gaea",
    "gaffer",
    "gimp",
    "godot",
    "houdini",
    "illustrator",
    "katana",
    "kdenlive",
    "krita",
    "liquigen",
    "mari",
    "marmoset",
    "marvelous",
    "material-maker",
    "maya",
    "mobu",
    "modo",
    "nomad",
    "nuke",
    "o3de",
    "obs",
    "omniverse",
    "openscad",
    "openscreen",
    "openusd",
    "photocraft",
    "photoshop",
    "powerpoint",
    "premiere",
    "renderdoc",
    "rhino",
    "roblox-studio",
    "shogun",
    "shotgrid",
    "sketchup",
    "speedtree",
    "substance3d_designer",
    "substance3d_painter",
    "tiled",
    "touchdesigner",
    "tracy",
    "unity",
    "unreal",
    "word",
    "wwise",
    "zbrush",
];

pub(crate) fn valid_skill(id: &str) -> bool {
    id.len() <= 64
        && id.split('-').all(|part| {
            !part.is_empty()
                && part
                    .bytes()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
        })
}

pub(crate) fn valid_agent(id: &str) -> bool {
    id.len() <= 96
        && id.as_bytes().first().is_some_and(u8::is_ascii_alphanumeric)
        && !id.contains("..")
        && id
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"._:-".contains(&c))
}

pub(crate) fn placement(row: &Value) -> Option<(&str, &str, &str)> {
    let host = row.get("host")?.as_str()?;
    let phase = row.get("phase")?.as_str()?;
    let group = row.get("group")?.as_str()?;
    (HOSTS.contains(&host) && PHASES.contains(&phase) && matches!(group, "shortcuts" | "gallery"))
        .then_some((host, phase, group))
}

// Validate both ingress and stored data. A malformed historical record
// must not expose a prefix of a list or unrecognized fields to a client.
pub(super) fn project(value: &Value) -> Option<Value> {
    let phase = value.get("skillPhase")?.as_str()?;
    let rows = value.get("skillPins")?.as_array()?;
    if value.as_object()?.len() != 2 || !PHASES.contains(&phase) || rows.len() > PIN_LIMIT {
        return None;
    }
    let mut pins = Vec::with_capacity(rows.len());
    let mut seen = HashSet::new();
    for row in rows {
        let skill = row.get("skillId")?.as_str()?;
        let agent = row.get("agentId")?.as_str()?;
        let (host, stage, group) = placement(row)?;
        if row.as_object()?.len() != 5 || !valid_skill(skill) || !valid_agent(agent) {
            return None;
        }
        if seen.insert((agent, host, stage, group, skill)) {
            pins.push(row);
        }
    }
    Some(json!({"skillPhase":phase,"skillPins":pins}))
}

/// Construct only this field of the store's revision-checked JSON merge patch.
/// Missing siblings preserve validated preferences. A dirty object must be
/// repairable without retaining hidden keys or rewriting other preferences.
pub(super) fn patch(input: Value, stored: &Value) -> Option<Value> {
    if input.is_null() {
        return Some(Value::Null);
    }
    let Value::Object(fields) = input else {
        return None;
    };
    if fields.is_empty()
        || fields
            .keys()
            .any(|k| !matches!(k.as_str(), "skillPhase" | "skillPins"))
    {
        return None;
    }
    let mut home =
        project(stored).unwrap_or_else(|| json!({"skillPhase":"general","skillPins":[]}));
    home.as_object_mut()?.extend(fields);
    let mut clean = project(&home)?;
    if let Some(previous) = stored.as_object() {
        for key in previous.keys() {
            if clean.get(key).is_none() {
                // The store removes null-valued keys atomically with the update.
                clean[key] = Value::Null;
            }
        }
    }
    Some(clean)
}

#[cfg(test)]
mod tests;
