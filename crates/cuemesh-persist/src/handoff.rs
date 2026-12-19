//! Durable delegation ledger. Every transition shares the task's write transaction.
//! The current unreported revision is the outbox. Replacing needs_input with a
//! later state supersedes an obsolete question without losing its audit entry.
use super::*;
use serde::Serialize;
#[path = "handoff_limits.rs"]
mod limits;
pub(super) use limits::{check, insert};
pub use limits::{HandoffRequest, ReturnReason};

#[derive(Clone, Debug)]
pub struct NewHandoff {
    pub source_session_id: String,
    pub source_run_id: Option<String>,
    pub key: String,
    pub checkpoint: RunCheckpoint,
}

#[derive(Debug, Serialize)]
pub struct Handoff {
    pub handoff_id: String,
    pub root_id: String,
    pub parent_handoff_id: Option<String>,
    pub depth: i64,
    pub source_session_id: Option<String>,
    pub source_run_id: Option<String>,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub target_session_id: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub target_run_id: String,
    pub target_agent_id: String,
    pub target_dcc_instance: Option<String>,
    pub idempotency_key: String,
    pub status: String,
    pub revision: i64,
    pub result_ref: Option<String>,
    pub wake_run_id: Option<String>,
    pub created_at: String,
    pub updated_at: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub return_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub returned_to: Option<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub audit: Vec<HandoffChange>,
}

#[derive(Debug, Serialize)]
pub struct HandoffChange {
    #[serde(skip_serializing_if = "Option::is_none")]
    return_reason: Option<String>,
    revision: i64,
    status: String,
    result_ref: Option<String>,
    created_at: String,
}

const COLUMNS: &str = "handoff_id, root_id, parent_handoff_id, depth, source_session_id,
    source_run_id, target_session_id, target_run_id, target_agent_id, target_dcc_instance,
    idempotency_key, status, revision, result_ref, wake_run_id, created_at, updated_at";

const DELIVERY: &str = "(SELECT h.*, r.reason AS return_reason, r.main_session_id AS returned_to,
    COALESCE(r.main_session_id, h.source_session_id) AS report_session_id
    FROM handoffs h LEFT JOIN handoff_returns r ON r.handoff_id=h.handoff_id) d";

fn row(r: &db::Row<'_, '_>) -> rusqlite::Result<Handoff> {
    let target_session_id: String = r.get(6)?;
    Ok(Handoff {
        handoff_id: r.get(0)?,
        root_id: r.get(1)?,
        parent_handoff_id: r.get(2)?,
        depth: r.get(3)?,
        source_session_id: r.get(4)?,
        source_run_id: r.get(5)?,
        target_run_id: if target_session_id.is_empty() {
            String::new()
        } else {
            r.get(7)?
        },
        target_session_id,
        target_agent_id: r.get(8)?,
        target_dcc_instance: r.get(9)?,
        idempotency_key: r.get(10)?,
        status: r.get(11)?,
        revision: r.get(12)?,
        result_ref: r.get(13)?,
        wake_run_id: r.get(14)?,
        created_at: r.get(15)?,
        updated_at: r.get(16)?,
        return_reason: r.get(17)?,
        returned_to: r.get(18)?,
        audit: Vec::new(),
    })
}

pub(super) fn list(db: &Connection, session: &str) -> Result<Vec<Handoff>, PersistError> {
    let mut stmt = db.prepare(&format!(
        "SELECT {COLUMNS},return_reason,returned_to FROM {DELIVERY}
        WHERE source_session_id=?1 OR target_session_id=?1 OR returned_to=?1 ORDER BY created_at, handoff_id"
    ))?;
    let rows = stmt
        .query_map([session], row)?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(rows)
}

pub(super) fn get(db: &Connection, id: &str) -> Result<Option<Handoff>, PersistError> {
    let Some(mut item) = db
        .query_row(
            &format!(
                "SELECT {COLUMNS},return_reason,returned_to FROM {DELIVERY} WHERE handoff_id=?1"
            ),
            [id],
            row,
        )
        .optional()?
    else {
        return Ok(None);
    };
    item.audit = db
        .prepare(
            "SELECT revision,status,result_ref,created_at FROM handoff_audit
        WHERE handoff_id=?1 AND revision<=?2 ORDER BY revision",
        )?
        .query_map(params![id, item.revision], |r| {
            Ok(HandoffChange {
                return_reason: if r.get::<i64>(0)? == item.revision {
                    item.return_reason.clone()
                } else {
                    None
                },
                revision: r.get(0)?,
                status: r.get(1)?,
                result_ref: r.get(2)?,
                created_at: r.get(3)?,
            })
        })?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Some(item))
}

fn audit(db: &Connection, run: &str) -> Result<(), PersistError> {
    db.execute("INSERT INTO handoff_audit(handoff_id,revision,status,result_ref,created_at)
        SELECT handoff_id,revision,status,result_ref,updated_at FROM handoffs WHERE target_run_id=?1",
        [run])?;
    Ok(())
}

/// A queued correction runs in the same child session under the original
/// delegation. Keep the previous run immutable and give the new result its
/// own receipt, without opening another level of delegation.
pub(super) fn inherit(
    db: &Connection,
    parent: &str,
    task: &TaskRecord,
    at: &str,
) -> Result<(), PersistError> {
    if !matches!(task.source.as_str(), "subagent" | "subagent_followup") {
        return Ok(());
    }
    let id = format!("handoff_{}", task.id);
    if db.execute(
        &format!(
            "INSERT INTO handoffs({COLUMNS})
        SELECT ?1,root_id,parent_handoff_id,depth,source_session_id,source_run_id,
        target_session_id,?2,target_agent_id,target_dcc_instance,?3,'queued',1,NULL,NULL,?4,?4
        FROM handoffs WHERE target_run_id=?5 AND target_session_id=?6"
        ),
        params![
            id,
            task.id,
            format!("steer:{}", task.id),
            at,
            parent,
            task.session_id
        ],
    )? != 0
    {
        db.execute("INSERT INTO handoff_senders(handoff_id,agent_id,fingerprint)
            SELECT ?1,s.agent_id,?2 FROM handoff_senders s JOIN handoffs h ON s.handoff_id=h.handoff_id
            WHERE h.target_run_id=?3", params![id,task.id,parent])?;
        audit(db, &task.id)?;
    }
    Ok(())
}

pub(super) fn transition(
    db: &Connection,
    task: &TaskRecord,
    status: &str,
    result: Option<&str>,
    at: &str,
) -> Result<(), PersistError> {
    if !matches!(
        task.source.as_str(),
        "subagent" | "subagent_followup" | "team-workflow"
    ) {
        return Ok(());
    }
    // A question can be resolved between admission and claim. Invalidate the
    // queued snapshot under the same write reservation as the revision change.
    // Release its other results so the dispatcher builds a fresh batch.
    if status != "needs_input" {
        if let Some(wake) = db
            .query_row(
                "SELECT t.id FROM handoffs h JOIN tasks t ON t.id=h.wake_run_id
             WHERE h.target_run_id=?1 AND h.status='needs_input'
               AND t.source='handoff_wake' AND t.status='queued' AND t.attempts=0",
                [&task.id],
                |row| row.get::<String>(0),
            )
            .optional()?
        {
            turns::cancel_one(db, &wake, at)?;
            db.execute(
                "UPDATE handoffs SET wake_run_id=NULL WHERE wake_run_id=?1",
                [&wake],
            )?;
        }
    }
    if db.execute(
        "UPDATE handoffs SET status=?2,revision=revision+1,result_ref=?3,
        updated_at=?4,wake_run_id=NULL WHERE target_run_id=?1
        AND status NOT IN ('completed','failed','cancelled') AND status<>?2",
        params![task.id, status, result, at],
    )? == 0
    {
        return Ok(());
    }
    audit(db, &task.id)?;
    if status == "failed" {
        limits::child_failed(db, &task.id, at)?;
    }
    if matches!(status, "failed" | "cancelled" | "needs_input") {
        if let Some(session) = db.query_row(
            "SELECT source_session_id FROM handoffs
            WHERE target_run_id=?1",
            [&task.id],
            |r| r.get::<Option<String>>(0),
        )? {
            turns::write_event(
                db,
                &EventRecord {
                    id: format!("evt_handoff_{}_{}", task.id, result.unwrap_or(status)),
                    session_id: session,
                    seq: 0,
                    event_type: "handoff.updated".into(),
                    data: serde_json::json!({"handoff_id":format!("handoff_{}",task.id),
                    "run_id":task.id,"status":status,"result_ref":result}),
                    created_at: at.to_owned(),
                },
            )?;
        }
    }
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct WakeItem {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub return_reason: Option<String>,
    pub handoff_id: String,
    pub revision: i64,
    pub status: String,
    pub result_ref: String,
    pub target_agent_id: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub target_session_id: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub target_run_id: String,
}

const PENDING: &str =
    "wake_run_id IS NULL AND status IN ('completed','failed','cancelled','needs_input')";
const IDLE: &str = "EXISTS(SELECT 1 FROM sessions s WHERE s.id=d.report_session_id AND s.status='open')
    AND NOT EXISTS(SELECT 1 FROM tasks f WHERE f.session_id=d.report_session_id
        AND f.status IN ('failed','cancelled') AND f.last_error=?1
        AND NOT EXISTS(SELECT 1 FROM prompt_reconciliations r WHERE r.run_id=f.id AND r.session_id=f.session_id))
    AND NOT EXISTS(SELECT 1 FROM approvals a WHERE a.session_id=d.report_session_id AND a.status='pending')
    AND NOT EXISTS(SELECT 1 FROM tasks t WHERE t.session_id=d.report_session_id
        AND t.status IN ('queued','running','retry_wait','cancel_requested'))";

pub(super) fn pending(db: &Connection) -> Result<Vec<String>, PersistError> {
    // PostgreSQL locks every relation at statement planning time, even if the
    // handoff side of the join is empty. Leave sessions available to readers.
    if !db.query_row(
        &format!("SELECT EXISTS(SELECT 1 FROM handoffs WHERE {PENDING})"),
        params![],
        |row| row.get::<bool>(0),
    )? {
        return Ok(Vec::new());
    }
    let mut stmt = db.prepare(&format!(
        "SELECT DISTINCT report_session_id FROM {DELIVERY}
        WHERE {PENDING} AND {IDLE} ORDER BY report_session_id"
    ))?;
    let rows = stmt
        .query_map(params![cuemesh_core::RECONCILIATION_REQUIRED_ERROR], |r| {
            r.get(0)
        })?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(rows)
}

pub(super) fn batch(db: &Connection, session: &str) -> Result<Vec<WakeItem>, PersistError> {
    // Bound the prompt even if a session accumulates many results offline.
    let mut stmt = db.prepare(&format!(
        "SELECT handoff_id, revision, status, result_ref, target_agent_id,
        target_session_id,target_run_id,return_reason FROM {DELIVERY} WHERE report_session_id=?2 AND {PENDING}
        AND {IDLE} ORDER BY handoff_id LIMIT 128"
    ))?;
    let rows = stmt
        .query_map(
            params![cuemesh_core::RECONCILIATION_REQUIRED_ERROR, session],
            |r| {
                let target_session_id: String = r.get(5)?;
                Ok(WakeItem {
                    return_reason: r.get(7)?,
                    handoff_id: r.get(0)?,
                    revision: r.get(1)?,
                    status: r.get(2)?,
                    result_ref: r.get(3)?,
                    target_agent_id: r.get(4)?,
                    target_run_id: if target_session_id.is_empty() {
                        String::new()
                    } else {
                        r.get(6)?
                    },
                    target_session_id,
                })
            },
        )?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(rows)
}

pub(super) fn wake(
    db: &Connection,
    task: &TaskRecord,
    items: &[WakeItem],
    key: &str,
    fingerprint: &str,
) -> Result<bool, PersistError> {
    let session = task
        .session_id
        .as_deref()
        .ok_or(PersistError::InvalidInput("missing wake session"))?;
    let tx = db.begin(true)?;
    // Recheck under the same write lock as admission. A competing dispatcher,
    // late result, approval or user turn invalidates the prepared snapshot.
    if items.is_empty() || batch(&tx, session)? != items {
        return Ok(false);
    }
    turns::admit_new(&tx, task, None)?;
    tx.execute(
        "INSERT INTO prompt_requests(session_id,key,fingerprint,task_id) VALUES (?1,?2,?3,?4)",
        params![session, key, fingerprint, task.id],
    )?;
    for item in items {
        tx.execute(
            "UPDATE handoffs SET wake_run_id=?1 WHERE handoff_id=?2",
            params![task.id, item.handoff_id],
        )?;
    }
    tx.commit()?;
    Ok(true)
}
