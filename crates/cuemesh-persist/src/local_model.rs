//! Read one non-secret preference from the same local account that owns the
//! editor broker. Opening a panel must never create or migrate the account DB.
use crate::PersistError;
use rusqlite::{Connection, OpenFlags, OptionalExtension};
use std::{path::Path, time::Duration};

/// Returns the saved model ID, if any. The caller still checks membership
/// against its live runtime catalog. Nothing else in the profile is returned.
pub fn local_agent_model(path: &Path, agent_id: &str) -> Result<Option<String>, PersistError> {
    if agent_id.is_empty()
        || agent_id.len() > 128
        || !agent_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
    {
        return Err(PersistError::InvalidInput(
            "invalid agent for model preference",
        ));
    }
    match path.try_exists() {
        Ok(false) => return Ok(None),
        Ok(true) => (),
        Err(e) => return Err(e.into()),
    }
    let db = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    db.busy_timeout(Duration::from_millis(200))?;
    db.execute_batch("PRAGMA query_only=ON; PRAGMA trusted_schema=OFF;")?;
    let installed:bool=db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='workspace_settings')",
        [],|r|r.get(0))?;
    if !installed {
        return Ok(None);
    }
    let selected:Option<String>=db.query_row(
        "SELECT CASE WHEN json_valid(value) THEN
                 CASE WHEN json_type(value,'$.model')='text' THEN substr(json_extract(value,'$.model'),1,129) END
                END FROM workspace_settings WHERE key=?1",
        [format!("agent:{agent_id}")], |r|r.get(0),
    ).optional()?.flatten();
    let Some(model) = selected else {
        return Ok(None);
    };
    if model.is_empty() || model == "default" {
        return Ok(None);
    }
    if model.len() > 128
        || model.starts_with('-')
        || !model
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"-_.:/@[]".contains(&c))
    {
        return Err(PersistError::InvalidInput("invalid local model preference"));
    }
    Ok(Some(model))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{SqliteStore, Store};
    use serde_json::json;

    #[tokio::test]
    async fn reads_only_the_selected_agent_from_a_reopened_local_store() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cuemesh.db");
        assert_eq!(local_agent_model(&path, "dcc-main").unwrap(), None);
        assert!(!path.exists());
        {
            let store = SqliteStore::open(&path).unwrap();
            store.migrate().await.unwrap();
            store
                .merge_settings(
                    "agent:dcc-main",
                    0,
                    json!({
                        "model":"hy-eval/hy4-flash","instructions":"not exported"
                    }),
                )
                .await
                .unwrap();
            assert_eq!(local_agent_model(&path, "voxy-lead").unwrap(), None);
            assert_eq!(
                local_agent_model(&path, "dcc-main").unwrap().as_deref(),
                Some("hy-eval/hy4-flash")
            );
        }
        assert_eq!(
            local_agent_model(&path, "dcc-main").unwrap().as_deref(),
            Some("hy-eval/hy4-flash")
        );
        let store = SqliteStore::open(&path).unwrap();
        store
            .merge_settings("agent:dcc-main", 1, json!({"model":"--wrong-flag"}))
            .await
            .unwrap();
        assert!(local_agent_model(&path, "dcc-main").is_err());
        store
            .merge_settings("agent:dcc-main", 2, json!({"model":""}))
            .await
            .unwrap();
        assert_eq!(local_agent_model(&path, "dcc-main").unwrap(), None);
    }
}
