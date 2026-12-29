//! Portable shortcut preferences. These identifiers grant no ability to
//! install, load or execute a skill, or to change the active agent or target.
use serde_json::{json, Value};
use std::collections::HashSet;

pub(crate) const PIN_LIMIT: usize = 32;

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

/// Validates a consumer-defined lowercase slot identifier (host, stage, group,
/// or extension namespace). CueMesh does not hard-code product vocabularies.
pub(crate) fn valid_slot(id: &str) -> bool {
    let bytes = id.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 64
        && (bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit())
        && bytes
            .iter()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == b'-' || *c == b'_')
}

pub(crate) fn placement(row: &Value) -> Option<(&str, &str, &str)> {
    let host = row.get("host")?.as_str()?;
    let phase = row.get("phase")?.as_str()?;
    let group = row.get("group")?.as_str()?;
    (valid_slot(host) && valid_slot(phase) && valid_slot(group)).then_some((host, phase, group))
}

// Validate both ingress and stored data. A malformed historical record
// must not expose a prefix of a list or unrecognized fields to a client.
pub(super) fn project(value: &Value) -> Option<Value> {
    let fields = value.as_object()?;
    if fields
        .keys()
        .any(|k| !matches!(k.as_str(), "skillPhase" | "skillPins"))
    {
        return None;
    }
    let phase = match fields.get("skillPhase") {
        None | Some(Value::Null) => Value::Null,
        Some(Value::String(s)) if valid_slot(s) => Value::String(s.clone()),
        _ => return None,
    };
    let rows = fields.get("skillPins")?.as_array()?;
    if rows.len() > PIN_LIMIT {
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
    let mut home = project(stored).unwrap_or_else(|| json!({"skillPhase":null,"skillPins":[]}));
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
