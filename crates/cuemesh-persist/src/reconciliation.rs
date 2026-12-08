//! An explicit operator acknowledgement unblocks *new* work; it does not retry,
//! finish, or alter the recorded outcome of the interrupted external operation.
use super::*;
use serde_json::json;

fn receipt(session: &str, run: &str, note: &str, at: &str) -> Value {
    json!({"run_id":run,"session_id":session,"resolution":"verified_safe_to_continue","note":note,"acknowledged_at":at})
}

pub(super) fn get(db: &Connection, session: &str, run: &str) -> Result<Value, PersistError> {
    db.query_row("SELECT note, acknowledged_at FROM prompt_reconciliations WHERE run_id=?1 AND session_id=?2", params![run,session], |r| {
        Ok(receipt(session, run, &r.get::<String>(0)?, &r.get::<String>(1)?))
    }).optional()?.ok_or_else(|| PersistError::NotFound(run.into()))
}

pub(super) fn acknowledge(
    db: &Connection,
    session: &str,
    run: &str,
    note: &str,
) -> Result<Value, PersistError> {
    if note.trim().is_empty() || note.len() > 1024 || note.contains('\0') {
        return Err(PersistError::InvalidInput(
            "expected 1..1024 bytes of reconciliation note",
        ));
    }
    let tx = db.begin(true)?;
    let uncertain = tx.query_row(
        "SELECT CASE WHEN kind='prompt' AND status IN ('failed','cancelled') AND last_error=?3 THEN 1 ELSE 0 END FROM tasks WHERE id=?1 AND session_id=?2",
        params![run,session,cuemesh_core::RECONCILIATION_REQUIRED_ERROR], |r|r.get::<i64>(0),
    ).optional()?.ok_or_else(|| PersistError::NotFound(run.into()))?;
    if uncertain == 0 {
        return Err(PersistError::Conflict(
            "run has no uncertain external outcome",
        ));
    }
    let previous = tx.query_row("SELECT note,acknowledged_at FROM prompt_reconciliations WHERE run_id=?1 AND session_id=?2", params![run,session], |r|Ok((r.get::<String>(0)?,r.get::<String>(1)?))).optional()?;
    let at = if let Some((old, at)) = previous {
        if note != old {
            return Err(PersistError::Conflict(
                "this run has a different reconciliation receipt",
            ));
        }
        at
    } else {
        let at = now();
        tx.execute("INSERT INTO prompt_reconciliations(run_id,session_id,note,acknowledged_at) VALUES(?1,?2,?3,?4)",params![run,session,note,at])?;
        turns::write_event(
            &tx,
            &EventRecord {
                id: format!("evt_reconciled_{run}"),
                session_id: session.into(),
                seq: 0,
                event_type: "prompt.reconciled".into(),
                data: json!({"run_id":run,"resolution":"verified_safe_to_continue","actor":"instance_owner"}),
                created_at: at.clone(),
            },
        )?;
        crate::sync::capture_run(&tx, run)?;
        at
    };
    tx.commit()?;
    Ok(receipt(session, run, note, &at))
}
