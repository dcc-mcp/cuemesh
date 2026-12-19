//! Handoff limits are independent of goal usage and cancellation lineage.
//! All decisions run under the same write reservation as the ledger update.
use super::*;
use serde::Deserialize;

const MAX_DEPTH: i64 = 3;
const MAX_PAIR: i64 = 3;
const MAX_HANDOFFS: i64 = 16;
const WINDOW_MINUTES: i64 = 10;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[serde(rename_all = "snake_case")]
pub enum ReturnReason {
    #[error("the delegation depth limit was reached")]
    DepthLimit,
    #[error("the destination is an ancestor of this handoff")]
    Ancestor,
    #[error("the round-trip limit for these participants was reached")]
    RoundTripLimit,
    #[error("the handoff limit for this time window was reached")]
    TotalLimit,
    #[error("no next owner was specified")]
    MissingOwner,
    #[error("the delegated task failed")]
    ChildFailed,
}

#[derive(Clone, Debug)]
pub struct HandoffRequest {
    pub attempt_id: String,
    pub source_session_id: String,
    pub source_run_id: Option<String>,
    pub key: String,
    pub target_agent_id: String,
}

struct Candidate<'a> {
    attempt: &'a str,
    source: Option<&'a str>,
    run: Option<&'a str>,
    key: &'a str,
    agent: &'a str,
    session: Option<&'a str>,
    at: &'a str,
}

struct Branch {
    root: String,
    parent: Option<String>,
    depth: i64,
}

pub(crate) fn check(db: &Connection, request: &HandoffRequest) -> Result<(), PersistError> {
    let tx = db.begin(true)?;
    let candidate = Candidate {
        attempt: &request.attempt_id,
        source: Some(&request.source_session_id),
        run: request.source_run_id.as_deref(),
        key: &request.key,
        agent: &request.target_agent_id,
        session: None,
        at: &now(),
    };
    let outcome = candidate.evaluate(&tx, None);
    if matches!(outcome, Err(PersistError::HandoffReturned { .. })) {
        tx.commit()?;
    }
    outcome
}

pub(crate) fn insert(
    db: &Connection,
    task: &TaskRecord,
    source: Option<&str>,
    run: Option<&str>,
    key: &str,
) -> Result<(), PersistError> {
    Candidate {
        attempt: &task.id,
        source,
        run,
        key,
        agent: &task.agent_id,
        session: task.session_id.as_deref(),
        at: &task.created_at,
    }
    .evaluate(db, Some(task))
}

impl Candidate<'_> {
    fn branch(&self, db: &Connection, id: &str) -> Result<Branch, PersistError> {
        let incoming = if let Some(source) = self.source {
            db.query_row(
                "SELECT root_id,handoff_id,depth+1 FROM handoffs WHERE target_session_id=?1
                 ORDER BY CASE WHEN target_run_id=?2 THEN 0 ELSE 1 END,
                 created_at DESC,handoff_id LIMIT 1",
                params![source, self.run],
                branch_row,
            )
            .optional()?
        } else {
            // A workflow is owned by a run and has no chat to wake.
            db.query_row(
                "SELECT root_id,handoff_id,depth+1 FROM handoffs WHERE source_session_id IS NULL
                 AND source_run_id=?1 AND target_session_id<>'' ORDER BY depth DESC LIMIT 1",
                params![self.run],
                branch_row,
            )
            .optional()?
        };
        if let Some(branch) = incoming {
            return Ok(branch);
        }
        // Siblings from one originating turn share a budget. Sending more work
        // to an existing direct child keeps its tree and does not add a level.
        if let Some(branch) = db
            .query_row(
                "SELECT root_id,parent_handoff_id,depth FROM handoffs WHERE source_session_id=?1
                 AND target_session_id<>'' AND (target_session_id=?2 OR source_run_id=?3)
                 ORDER BY created_at,handoff_id LIMIT 1",
                params![self.source, self.session, self.run],
                branch_row,
            )
            .optional()?
        {
            return Ok(branch);
        }
        Ok(Branch {
            root: id.into(),
            parent: None,
            depth: 0,
        })
    }

    fn refusal(
        &self,
        db: &Connection,
        branch: &Branch,
    ) -> Result<Option<ReturnReason>, PersistError> {
        if self.agent.trim().is_empty() {
            return Ok(Some(ReturnReason::MissingOwner));
        }
        if branch.depth > MAX_DEPTH {
            return Ok(Some(ReturnReason::DepthLimit));
        }
        if self.session.is_some() && self.session == self.source {
            return Ok(Some(ReturnReason::Ancestor));
        }
        // Walk only this path, never siblings. A fresh session may use the
        // sender's runtime; returning to an earlier owner is disallowed.
        let mut cursor = branch.parent.clone();
        let mut sender = self
            .source
            .map(|s| {
                db.query_row("SELECT agent_id FROM sessions WHERE id=?1", [s], |row| {
                    row.get::<String>(0)
                })
            })
            .transpose()?;
        for level in 0..branch.depth {
            let (previous, session, agent, target) = db.query_row(
                "SELECT h.parent_handoff_id,h.source_session_id,s.agent_id,h.target_agent_id
                 FROM handoffs h LEFT JOIN handoff_senders s ON s.handoff_id=h.handoff_id
                 WHERE h.handoff_id=?1 AND h.root_id=?2",
                params![cursor, branch.root],
                |r| {
                    Ok((
                        r.get::<Option<String>>(0)?,
                        r.get::<Option<String>>(1)?,
                        r.get::<Option<String>>(2)?,
                        r.get::<String>(3)?,
                    ))
                },
            )?;
            if sender.is_none() {
                sender = Some(target.clone());
            }
            if (session.is_some() && session.as_deref() == self.session)
                || agent.as_deref() == Some(self.agent)
                || (level > 0 && target == self.agent)
            {
                return Ok(Some(ReturnReason::Ancestor));
            }
            cursor = previous;
        }
        let cutoff = chrono::DateTime::parse_from_rfc3339(self.at)
            .map_err(|_| PersistError::InvalidInput("invalid handoff timestamp"))?
            .with_timezone(&Utc)
            - chrono::Duration::minutes(WINDOW_MINUTES);
        let pair = db.query_row(
            "SELECT COUNT(*)
             FROM handoffs h LEFT JOIN handoff_senders s ON s.handoff_id=h.handoff_id
             LEFT JOIN handoffs p ON p.handoff_id=h.parent_handoff_id
             WHERE h.root_id=?1 AND h.target_session_id<>'' AND
             ((COALESCE(s.agent_id,p.target_agent_id)=?2 AND h.target_agent_id=?3)
             OR (COALESCE(s.agent_id,p.target_agent_id)=?3 AND h.target_agent_id=?2))",
            params![branch.root, sender, self.agent],
            |r| r.get::<i64>(0),
        )?;
        if pair >= MAX_PAIR {
            return Ok(Some(ReturnReason::RoundTripLimit));
        }
        // Stored UTC timestamps may use Z or +00:00 and variable precision.
        // Compare instants at the window boundary, not their string suffixes.
        let mut recent = 0;
        let mut times = db.prepare(
            "SELECT created_at FROM handoffs WHERE root_id=?1 AND target_session_id<>''
             AND created_at>=?2",
        )?;
        for row in times.query_map(
            params![branch.root, cutoff.format("%Y-%m-%dT%H:%M:%S").to_string()],
            |r| r.get::<String>(0),
        )? {
            if chrono::DateTime::parse_from_rfc3339(&row?)
                .map_err(|_| PersistError::InvalidInput("invalid handoff timestamp"))?
                > cutoff
            {
                recent += 1;
            }
        }
        Ok((recent >= MAX_HANDOFFS).then_some(ReturnReason::TotalLimit))
    }

    fn evaluate(&self, db: &Connection, task: Option<&TaskRecord>) -> Result<(), PersistError> {
        // A rejected key stays rejected across restart and window expiration.
        if let Some((handoff_id, code)) = db
            .query_row(
                "SELECT h.handoff_id,r.reason FROM handoffs h JOIN handoff_returns r
                 ON r.handoff_id=h.handoff_id WHERE h.target_session_id='' AND h.idempotency_key=?1
                 AND (h.source_session_id=?2 OR
                      (?2 IS NULL AND h.source_session_id IS NULL AND h.source_run_id=?3))",
                params![self.key, self.source, self.run],
                |r| Ok((r.get::<String>(0)?, r.get::<String>(1)?)),
            )
            .optional()?
        {
            let reason = serde_json::from_value(Value::String(code))?;
            return Err(PersistError::HandoffReturned { handoff_id, reason });
        }
        let id = format!("handoff_{}", self.attempt);
        let branch = self.branch(db, &id)?;
        let reason = self.refusal(db, &branch)?;
        if reason.is_none() && task.is_none() {
            return Ok(());
        }
        let instance = task
            .and_then(|t| t.context.as_ref())
            .and_then(|c| c.pointer("/attrs/gateway_session"))
            .and_then(Value::as_str);
        // v1 requires a unique, non-null run key. Reserve a private key on
        // refusal, never publish it as an executable run or a child session.
        let (session, run, status, result) = if reason.is_some() {
            (
                "",
                format!("declined_{}", self.attempt),
                "failed",
                self.source.map(|_| format!("msg_{id}")),
            )
        } else {
            (
                self.session
                    .ok_or(PersistError::InvalidInput("missing target session"))?,
                self.attempt.to_owned(),
                "queued",
                None,
            )
        };
        db.execute(
            &format!(
                "INSERT INTO handoffs({COLUMNS}) VALUES
            (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,1,?13,NULL,?14,?14)"
            ),
            params![
                id,
                branch.root,
                branch.parent,
                branch.depth,
                self.source,
                self.run,
                session,
                run,
                self.agent,
                instance,
                self.key,
                status,
                result,
                self.at
            ],
        )?;
        audit(db, &run)?;
        if let Some(reason) = reason {
            record_return(db, &id, reason, self.at)?;
            return Err(PersistError::HandoffReturned {
                handoff_id: id,
                reason,
            });
        }
        Ok(())
    }
}

fn branch_row(r: &db::Row<'_, '_>) -> rusqlite::Result<Branch> {
    Ok(Branch {
        root: r.get(0)?,
        parent: r.get(1)?,
        depth: r.get(2)?,
    })
}

pub(super) fn child_failed(db: &Connection, run: &str, at: &str) -> Result<(), PersistError> {
    record_return(db, &format!("handoff_{run}"), ReturnReason::ChildFailed, at)
}

fn record_return(
    db: &Connection,
    id: &str,
    reason: ReturnReason,
    at: &str,
) -> Result<(), PersistError> {
    let main = db.query_row(
        "SELECT COALESCE(root.source_session_id,h.source_session_id) FROM handoffs h
         JOIN handoffs root ON root.handoff_id=h.root_id WHERE h.handoff_id=?1",
        [id],
        |r| r.get::<Option<String>>(0),
    )?;
    let code = serde_json::to_value(reason)?;
    db.execute(
        "INSERT INTO handoff_returns(handoff_id,main_session_id,reason) VALUES(?1,?2,?3)",
        params![id, main, code.as_str()],
    )?;
    if let Some(session_id) = main {
        turns::write_message(
            db,
            &MessageRecord {
                id: format!("msg_{id}"),
                session_id,
                role: "assistant".into(),
                content: format!(
                    "CueMesh returned work to the main agent because {reason}. No automatic retry."
                ),
                context: Some(serde_json::json!({"handoff_id":id,"return_reason":reason})),
                seq: 0,
                created_at: at.into(),
            },
            None,
        )?;
    }
    Ok(())
}
