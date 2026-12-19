//! Per-run FIFO, shared by SQLite and PostgreSQL. The write reservation orders
//! submissions, runtime handoff and promotion relative to cancellation and claims.
use super::*;

#[derive(Clone, Debug)]
pub struct SteerInput {
    pub id: String,
    pub content: String,
    pub state: String,
}

#[async_trait]
pub trait SteerStore: Send + Sync {
    async fn submit_input(
        &self,
        run: &str,
        key: &str,
        input: SteerInput,
    ) -> Result<Option<SteerInput>, PersistError>;
    async fn steer_input(&self, run: &str, key: &str) -> Result<Option<SteerInput>, PersistError>;
    async fn reserve_input(&self, task: &TaskRecord) -> Result<Option<SteerInput>, PersistError>;
    async fn resolve_input(
        &self,
        task: &TaskRecord,
        id: &str,
        accepted: bool,
    ) -> Result<(), PersistError>;
}

fn row(r: &db::Row<'_, '_>) -> rusqlite::Result<SteerInput> {
    Ok(SteerInput {
        id: r.get(0)?,
        content: r.get(1)?,
        state: r.get(2)?,
    })
}

fn lookup(db: &Connection, run: &str, key: &str) -> Result<Option<SteerInput>, PersistError> {
    Ok(db
        .query_row(
            "SELECT input_id,content,state FROM steer_inputs WHERE run_id=?1 AND key_hash=?2",
            params![run, key],
            row,
        )
        .optional()?)
}

#[async_trait]
impl SteerStore for RelationalStore {
    async fn steer_input(&self, run: &str, key: &str) -> Result<Option<SteerInput>, PersistError> {
        lookup(&*self.read_connection()?, run, key)
    }

    async fn submit_input(
        &self,
        run: &str,
        key: &str,
        input: SteerInput,
    ) -> Result<Option<SteerInput>, PersistError> {
        let conn = self.connection()?;
        let tx = conn.begin(true)?;
        if let Some(existing) = lookup(&tx, run, key)? {
            if existing.content != input.content {
                return Err(PersistError::Conflict(
                    "input key reused for different content",
                ));
            }
            return Ok(Some(existing));
        }
        let task =
            turns::task_by_id(&tx, run)?.ok_or_else(|| PersistError::NotFound(run.into()))?;
        let Some(session) = task.session_id.as_deref() else {
            return Ok(None);
        };
        if task.kind != "prompt"
            || !matches!(task.status.as_str(), "queued" | "running" | "retry_wait")
            || turns::session_fenced(&tx, session)?
            || !tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM sessions WHERE id=?1 AND status='open')",
                [session],
                |r| r.get::<bool>(0),
            )?
        {
            return Ok(None);
        }
        if !matches!(input.state.as_str(), "queued" | "next_turn") {
            return Err(PersistError::InvalidInput("invalid initial input state"));
        }
        tx.execute(
            "INSERT INTO steer_inputs(run_id,seq,input_id,key_hash,content,state,created_at)
            SELECT ?1,COALESCE(MAX(seq),0)+1,?2,?3,?4,?5,?6 FROM steer_inputs WHERE run_id=?1",
            params![run, input.id, key, input.content, input.state, now()],
        )?;
        tx.commit()?;
        Ok(Some(input))
    }

    async fn reserve_input(&self, task: &TaskRecord) -> Result<Option<SteerInput>, PersistError> {
        let Some(session) = task.session_id.as_deref() else {
            return Ok(None);
        };
        // Keep empty polls off the global writer lock.
        if !self.read_connection()?.query_row(
            "SELECT EXISTS(SELECT 1 FROM steer_inputs WHERE run_id=?1 AND state='queued')",
            params![task.id],
            |r| r.get::<bool>(0),
        )? {
            return Ok(None);
        }
        let conn = self.connection()?;
        let tx = conn.begin(true)?;
        if turns::active_task(&tx, task, &now())?.as_deref() != Some("running")
            || turns::session_fenced(&tx, session)?
        {
            return Ok(None);
        }
        let head = tx
            .query_row(
                "SELECT input_id,content,state FROM steer_inputs
             WHERE run_id=?1 AND state IN ('queued','sending','next_turn') ORDER BY seq LIMIT 1",
                params![task.id],
                row,
            )
            .optional()?;
        let Some(mut input) = head.filter(|i| i.state == "queued") else {
            return Ok(None);
        };
        tx.execute(
            "UPDATE steer_inputs SET state='sending' WHERE input_id=?1",
            params![input.id],
        )?;
        tx.commit()?;
        input.state = "sending".into();
        Ok(Some(input))
    }

    async fn resolve_input(
        &self,
        task: &TaskRecord,
        id: &str,
        accepted: bool,
    ) -> Result<(), PersistError> {
        let conn = self.connection()?;
        let tx = conn.begin(true)?;
        let at = now();
        if turns::active_task(&tx, task, &at)?.as_deref() != Some("running") {
            return Err(PersistError::Conflict("steering lease expired"));
        }
        let state = if accepted { "steered" } else { "next_turn" };
        let input = tx.query_row(
            "UPDATE steer_inputs SET state=?3 WHERE run_id=?1 AND input_id=?2 AND state='sending'
             RETURNING input_id,content,state",
            params![task.id, id, state],
            row,
        )?;
        if accepted {
            let session = task
                .session_id
                .clone()
                .ok_or(PersistError::InvalidInput("missing input session"))?;
            turns::write_message(
                &tx,
                &MessageRecord {
                    id: format!("msg_steer_{id}"),
                    session_id: session,
                    role: "user".into(),
                    content: input.content,
                    seq: 0,
                    created_at: at,
                    context: None,
                },
                Some(task),
            )?;
        }
        tx.commit()?;
        Ok(())
    }
}

/// Promote untouched or explicitly rejected inputs under the scheduler's claim
/// transaction. Never resend an ambiguous provider write or revive a stopped run.
pub(super) fn schedule_followups(tx: &Connection, at: &str) -> Result<(), PersistError> {
    // Claims run frequently, including while another request may hold a lock on
    // sessions. Avoid touching that table when the durable input queue is empty.
    let has_pending: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM steer_inputs WHERE state IN ('queued','next_turn'))",
        params![],
        |r| r.get(0),
    )?;
    if !has_pending {
        return Ok(());
    }
    let pending = tx.prepare("SELECT i.run_id,i.input_id,i.content FROM steer_inputs i
        JOIN tasks t ON t.id=i.run_id JOIN sessions s ON s.id=t.session_id
        WHERE i.state IN ('queued','next_turn') AND t.status IN ('completed','failed') AND s.status='open'
        AND NOT EXISTS (SELECT 1 FROM tasks f WHERE f.session_id=t.session_id AND f.status IN ('failed','cancelled')
            AND f.last_error=?1 AND NOT EXISTS(SELECT 1 FROM prompt_reconciliations r WHERE r.run_id=f.id AND r.session_id=f.session_id))
        AND NOT EXISTS (SELECT 1 FROM steer_inputs prev WHERE prev.run_id=i.run_id AND prev.seq<i.seq
            AND (prev.state IN ('queued','sending','next_turn') OR (prev.state='scheduled' AND EXISTS
               (SELECT 1 FROM tasks child WHERE child.id='run_steer_' || prev.input_id AND child.status NOT IN ('completed','failed')))))
        ORDER BY i.created_at,i.seq LIMIT 32")?
        .query_map(params![cuemesh_core::RECONCILIATION_REQUIRED_ERROR], |r| Ok((r.get::<String>(0)?,r.get::<String>(1)?,r.get::<String>(2)?)))?
        .collect::<Result<Vec<_>,_>>()?;
    for (parent, id, content) in pending {
        let original = turns::task_by_id(tx, &parent)?
            .ok_or_else(|| PersistError::NotFound(parent.clone()))?;
        let old = original.context.as_ref().and_then(|c| c.get("attrs"));
        let mut attrs = serde_json::json!({"parent_run_id":parent,"steer_input_id":id});
        for k in [
            "dcc_lock",
            "gateway_session",
            "lane_id",
            "origin_node_id",
            "origin_node_label",
        ] {
            if let Some(value) = old.and_then(|a| a.get(k)) {
                attrs[k] = value.clone();
            }
        }
        // Keep the host identity so the usual DCC preflight still runs.
        // Do not copy attachments, approval decisions or previous tool output.
        let mut context = serde_json::json!({"kind":"other","app":"steer","attrs":attrs});
        if let Some(original_context) = &original.context {
            for key in ["kind", "app", "host"] {
                if let Some(value) = original_context.get(key) {
                    context[key] = value.clone();
                }
            }
        }
        let task = TaskRecord {
            id: format!("run_steer_{id}"),
            prompt: content,
            status: "queued".into(),
            context: Some(context),
            attempts: 0,
            max_attempts: 1,
            worker_id: None,
            lease_owner: None,
            lease_until: None,
            lease_generation: 0,
            created_at: at.into(),
            updated_at: at.into(),
            run_after: at.into(),
            completed_at: None,
            last_error: None,
            ..original
        };
        turns::admit_new(
            tx,
            &task,
            Some(&Admission {
                parent: Some((parent, REQUEST_CANCEL.into())),
                ..Default::default()
            }),
        )?;
        tx.execute(
            "UPDATE steer_inputs SET state='scheduled' WHERE input_id=?1",
            [id],
        )?;
    }
    Ok(())
}
