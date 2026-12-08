//! Read model for reopening a session. Reports observed, committed state, not
//! a process-liveness claim or an instruction to relaunch an external action.
#[cfg(test)]
mod tests;

use super::db::{Connection, OptionalExtension, Params, Row};
use super::{session_from_row, PersistError};
use rusqlite::params;
use serde_json::{json, Value};

const MESSAGES: usize = 16;
const RECEIPTS: usize = 8;
const APPROVALS: usize = 16;
const EXCERPT_CHARS: usize = 256;

// Every caller binds limit + 1 in SQL. No count, history load, or offset scan.
fn page<T>(
    db: &Connection,
    query: &str,
    args: impl Params,
    limit: usize,
    row: impl FnMut(&Row<'_, '_>) -> rusqlite::Result<T>,
) -> Result<(Vec<T>, bool), PersistError> {
    let mut items: Vec<_> = db
        .prepare(query)?
        .query_map(args, row)?
        .collect::<Result<_, _>>()?;
    let more = items.len() > limit;
    items.truncate(limit);
    Ok((items, more))
}

fn task_receipts(
    db: &Connection,
    id: &str,
    terminal: bool,
) -> Result<(Vec<Value>, bool), PersistError> {
    // Literal status sets match the partial indexes in resume.sql. A session
    // can have many terminal tasks ahead of its most recent queued task.
    let statuses = if terminal {
        "('completed','failed','cancelled')"
    } else {
        "('queued','running','retry_wait','cancel_requested')"
    };
    let sql = format!(
        "SELECT t.id,t.kind,t.status,t.attempts,t.updated_at,t.completed_at,
        CASE WHEN t.status IN ('failed','cancelled') AND t.last_error=?2 THEN 1 ELSE 0 END,
        ack.run_id IS NOT NULL
        FROM tasks t LEFT JOIN prompt_reconciliations ack
          ON ack.run_id=t.id AND ack.session_id=t.session_id
        WHERE t.session_id=?1 AND t.status IN {statuses}
        ORDER BY t.updated_at DESC,t.id DESC LIMIT ?3"
    );
    page(
        db,
        &sql,
        params![
            id,
            cuemesh_core::RECONCILIATION_REQUIRED_ERROR,
            (RECEIPTS + 1) as i64
        ],
        RECEIPTS,
        |r| {
            let uncertain = r.get::<i64>(6)? != 0;
            let acknowledged = uncertain && r.get::<bool>(7)?;
            Ok(json!({
                "id": r.get::<String>(0)?,
                "kind": r.get::<String>(1)?,
                "status": r.get::<String>(2)?,
                "attempts": r.get::<i64>(3)?,
                "updated_at": r.get::<String>(4)?,
                "completed_at": r.get::<Option<String>>(5)?,
                "needs_reconciliation": uncertain && !acknowledged,
                "reconciliation_acknowledged": acknowledged,
                "recovery_code": uncertain.then_some("needs_reconciliation")
            }))
        },
    )
}

pub(super) fn snapshot(db: &Connection, id: &str) -> Result<Value, PersistError> {
    let tx = db.begin(false)?;
    let session = tx
        .query_row(
            "SELECT id,agent_id,status,created_at,updated_at,closed_at FROM sessions WHERE id=?1",
            [id],
            session_from_row,
        )
        .optional()?
        .ok_or_else(|| PersistError::NotFound(id.into()))?;
    let event_cursor: i64 = tx.query_row(
        "SELECT COALESCE(MAX(seq),-1) FROM events WHERE session_id=?1",
        [id],
        |r| r.get(0),
    )?;
    // Read one extra Unicode scalar inside SQL instead of fetching and cloning
    // a potentially large transcript (or scanning LENGTH(content) to the end).
    let (mut messages, more_messages) = page(
        &tx,
        "SELECT id,seq,role,substr(content,1,?2),created_at FROM messages
         WHERE session_id=?1 ORDER BY seq DESC LIMIT ?3",
        params![id, (EXCERPT_CHARS + 1) as i32, (MESSAGES + 1) as i64],
        MESSAGES,
        |r| {
            let mut excerpt: String = r.get(3)?;
            let end = excerpt.char_indices().nth(EXCERPT_CHARS).map(|(i, _)| i);
            if let Some(i) = end {
                excerpt.truncate(i);
            }
            Ok(json!({
                "id": r.get::<String>(0)?,
                "seq": r.get::<i64>(1)?,
                "role": r.get::<String>(2)?,
                "excerpt": excerpt,
                "truncated": end.is_some(),
                "created_at": r.get::<String>(4)?
            }))
        },
    )?;
    messages.reverse();
    // Unlike a recent-activity window, the session safety flag must not drop an
    // old, unresolved external outcome. The partial index contains rare markers only.
    let (unresolved_run_ids, more_unresolved) = page(
        &tx,
        "SELECT t.id FROM tasks t WHERE t.session_id=?1 AND t.status IN ('failed','cancelled')
           AND t.last_error=?2 AND NOT EXISTS(SELECT 1 FROM prompt_reconciliations ack
               WHERE ack.run_id=t.id AND ack.session_id=t.session_id)
         ORDER BY t.updated_at DESC,t.id DESC LIMIT ?3",
        params![
            id,
            cuemesh_core::RECONCILIATION_REQUIRED_ERROR,
            (RECEIPTS + 1) as i64
        ],
        RECEIPTS,
        |r| r.get::<String>(0),
    )?;
    let needs_reconciliation = !unresolved_run_ids.is_empty();
    let (active_tasks, more_active) = task_receipts(&tx, id, false)?;
    let (recent_terminal_tasks, more_terminal) = task_receipts(&tx, id, true)?;
    let (recent_tool_runs, more_runs) = page(
        &tx,
        "SELECT id,kind,status,updated_at,finished_at FROM runs
         WHERE session_id=?1 ORDER BY updated_at DESC,id DESC LIMIT ?2",
        params![id, (RECEIPTS + 1) as i64],
        RECEIPTS,
        |r| {
            Ok(json!({
                "id": r.get::<String>(0)?,
                "kind": r.get::<String>(1)?,
                "status": r.get::<String>(2)?,
                "updated_at": r.get::<String>(3)?,
                "finished_at": r.get::<Option<String>>(4)?
            }))
        },
    )?;
    let (pending_approval_ids, more_approvals) = page(
        &tx,
        "SELECT id FROM approvals WHERE session_id=?1 AND status='pending'
         ORDER BY created_at DESC,id DESC LIMIT ?2",
        params![id, (APPROVALS + 1) as i64],
        APPROVALS,
        |r| r.get::<String>(0),
    )?;
    tx.commit()?;
    Ok(json!({
        "session": session,
        "event_cursor": event_cursor,
        "messages": messages,
        "active_tasks": active_tasks,
        "recent_terminal_tasks": recent_terminal_tasks,
        "recent_tool_runs": recent_tool_runs,
        "pending_approval_ids": pending_approval_ids,
        "partial_output_included": false,
        "needs_reconciliation": needs_reconciliation,
        "unresolved_run_ids": unresolved_run_ids,
        "truncated": {
            "unresolved_run_ids": more_unresolved,
            "messages": more_messages,
            "active_tasks": more_active,
            "recent_terminal_tasks": more_terminal,
            "recent_tool_runs": more_runs,
            "pending_approval_ids": more_approvals
        }
    }))
}
