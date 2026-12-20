//! Immutable session settings saved alongside a newly admitted channel prompt.
use super::{
    merge_json_patch, read_settings, write_settings, Connection, PersistError, TaskRecord,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

pub const PROVENANCE_SCHEMA_VERSION: u32 = 1;
const PROVENANCE_KEY_PREFIX: &str = "session_provenance:";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionProvenance {
    pub schema_version: u32,
    pub session_id: String,
    pub agent_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub harness_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub permission_mode: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project_dir: Option<String>,
    pub bound_at: String,
}

pub fn provenance_key(session_id: &str) -> String {
    format!("{PROVENANCE_KEY_PREFIX}{session_id}")
}

pub fn extract_binding(stored: &Value) -> Option<SessionProvenance> {
    let binding = stored.get("binding")?;
    if binding.is_null() {
        return None;
    }
    serde_json::from_value::<SessionProvenance>(binding.clone()).ok()
}

/// The caller holds the same write reservation as the inbox and prompt inserts.
/// A valid first binding is immutable until an explicit session reset clears it.
pub(super) fn bind_in(
    transaction: &Connection,
    task: &TaskRecord,
    candidate: &SessionProvenance,
) -> Result<(), PersistError> {
    if task.session_id.as_deref() != Some(candidate.session_id.as_str())
        || task.agent_id != candidate.agent_id
        || task.created_at != candidate.bound_at
        || task.execution_dir != candidate.project_dir
    {
        return Err(PersistError::InvalidInput(
            "channel binding does not match its task",
        ));
    }
    let key = provenance_key(&candidate.session_id);
    let (_, stored) = read_settings(transaction, &key)?;
    if extract_binding(&stored).is_none() {
        let patch = json!({ "binding": serde_json::to_value(candidate)? });
        write_settings(transaction, &key, &merge_json_patch(stored, patch))?;
    }
    Ok(())
}
