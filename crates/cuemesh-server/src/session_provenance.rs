//! Immutable per-session configuration provenance snapshots.
//!
//! Records the exact `{agent_id, harness_id, model, effort, permission_mode, project_dir}`
//! bound when a session first executes so subsequent edits to global defaults never
//! silently rewrite a running or historical conversation's provenance.
//! Explicit Start Fresh (`POST /api/v1/sessions/{id}/reset`) clears the binding so the
//! next turn after reset captures the new configuration cleanly.

use super::*;
use axum::extract::Path;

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

fn provenance_key(session_id: &str) -> String {
    format!("{PROVENANCE_KEY_PREFIX}{session_id}")
}

fn extract_binding(stored: &Value) -> Option<SessionProvenance> {
    let binding = stored.get("binding")?;
    if binding.is_null() {
        return None;
    }
    serde_json::from_value::<SessionProvenance>(binding.clone()).ok()
}

/// Read the immutable provenance binding for a session, if one has been recorded.
pub(crate) async fn get_provenance(
    state: &AppState,
    session_id: &str,
) -> Result<Option<SessionProvenance>, ServerError> {
    let (_, stored) = state.store.settings(&provenance_key(session_id)).await?;
    Ok(extract_binding(&stored))
}

/// Record session provenance once (atomic revision-guarded write-once semantics).
/// If a valid binding already exists for `session_id`, returns the existing immutable
/// binding untouched.
pub(crate) async fn record_provenance_if_absent(
    state: &AppState,
    candidate: SessionProvenance,
) -> Result<SessionProvenance, ServerError> {
    let key = provenance_key(&candidate.session_id);
    let (revision, stored) = state.store.settings(&key).await?;
    if let Some(existing) = extract_binding(&stored) {
        return Ok(existing);
    }
    let patch = json!({ "binding": serde_json::to_value(&candidate)? });
    match state.store.merge_settings(&key, revision, patch).await {
        Ok(_) => Ok(candidate),
        Err(PersistError::StaleRevision | PersistError::Conflict(_)) => {
            // Concurrent turn won the write-once race; return its committed provenance.
            if let Some(existing) = get_provenance(state, &candidate.session_id).await? {
                Ok(existing)
            } else {
                Ok(candidate)
            }
        }
        Err(err) => Err(err.into()),
    }
}

/// Clear a session's provenance binding when the user explicitly triggers Start Fresh.
pub(crate) async fn clear_provenance_on_reset(
    state: &AppState,
    session_id: &str,
) -> Result<(), ServerError> {
    let key = provenance_key(session_id);
    for attempt in 0..3 {
        let (revision, stored) = state.store.settings(&key).await?;
        if extract_binding(&stored).is_none() {
            return Ok(());
        }
        match state
            .store
            .merge_settings(&key, revision, json!({ "binding": Value::Null }))
            .await
        {
            Ok(_) => return Ok(()),
            Err(PersistError::StaleRevision) if attempt < 2 => continue,
            Err(err) => return Err(err.into()),
        }
    }
    Ok(())
}

/// `GET /api/v1/sessions/{id}/provenance`
pub(super) async fn get_provenance_handler(
    accounts::ScopedState(state): accounts::ScopedState,
    Path(id): Path<String>,
) -> Result<Json<Value>, ServerError> {
    let session = state
        .store
        .get_session(&id)
        .await?
        .ok_or_else(|| ServerError::NotFound(format!("session '{id}' not found")))?;
    let binding = get_provenance(&state, &session.id).await?;
    Ok(Json(json!({
        "session_id": session.id,
        "bound": binding.is_some(),
        "provenance": binding,
    })))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn provenance_roundtrips_cleanly_and_uses_scoped_key() {
        let p = SessionProvenance {
            schema_version: PROVENANCE_SCHEMA_VERSION,
            session_id: "ses_abc123".into(),
            agent_id: "lead-agent".into(),
            harness_id: Some("acp".into()),
            model: Some("provider-a/model-1".into()),
            effort: Some("medium".into()),
            permission_mode: Some("default".into()),
            project_dir: Some("/workspace/demo".into()),
            bound_at: "2026-12-11T00:00:00Z".into(),
        };
        assert_eq!(
            provenance_key(&p.session_id),
            "session_provenance:ses_abc123"
        );
        let wrapped = json!({ "binding": serde_json::to_value(&p).unwrap() });
        let decoded = extract_binding(&wrapped).unwrap();
        assert_eq!(decoded, p);
        assert!(extract_binding(&json!({ "binding": Value::Null })).is_none());
    }
}
