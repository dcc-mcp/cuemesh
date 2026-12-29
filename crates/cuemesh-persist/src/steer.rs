//! Per-run FIFO, shared by SQLite and PostgreSQL. The write reservation orders
//! submissions, runtime handoff and promotion relative to cancellation and claims.
use super::*;

mod dispatcher;

#[derive(Clone, Debug)]
pub struct SteerInput {
    pub id: String,
    pub content: String,
    pub state: String,
    pub fingerprint: Option<String>,
}

impl SteerInput {
    /// Older databases can have receipts without a pre-redaction fingerprint.
    pub fn matches_request(&self, request: &Self) -> bool {
        self.fingerprint.as_ref().map_or_else(
            || self.content == request.content,
            |previous| Some(previous) == request.fingerprint.as_ref(),
        )
    }
}

#[async_trait]
pub trait SteerStore: Send + Sync {
    /// Under the scheduler's write reservation, either admit a prepared
    /// dispatcher turn or append to the coordination FIFO. The optional
    /// recipient identifies the only turn eligible for a live write.
    async fn dispatch_message(
        &self,
        turn: &TaskRecord,
        key_hash: &str,
        input: SteerInput,
        live: Option<&str>,
    ) -> Result<(TaskRecord, Option<SteerInput>), PersistError>;

    async fn dispatcher_snapshot(
        &self,
        session: &str,
        agent: &str,
    ) -> Result<(Option<TaskRecord>, Vec<Value>), PersistError>;

    async fn submit_input(
        &self,
        run: &str,
        key: &str,
        input: SteerInput,
    ) -> Result<Option<SteerInput>, PersistError>;
    async fn steer_input(&self, run: &str, key: &str) -> Result<Option<SteerInput>, PersistError>;
    async fn reserve_input(&self, task: &TaskRecord) -> Result<Option<SteerInput>, PersistError>;
    /// At a confirmed native turn boundary, reserve a previously rejected
    /// steer or an as-yet untouched live input on the same leased process.
    async fn reserve_next_turn(
        &self,
        task: &TaskRecord,
        rejected: Option<&str>,
    ) -> Result<Option<SteerInput>, PersistError>;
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
        fingerprint: None,
    })
}

pub(super) fn lookup(
    db: &Connection,
    run: &str,
    key: &str,
) -> Result<Option<SteerInput>, PersistError> {
    Ok(db
        .query_row(
            "SELECT i.input_id,i.content,i.state,r.fingerprint FROM steer_inputs i
             LEFT JOIN steer_receipts r ON i.input_id=r.input_id WHERE run_id=?1 AND key_hash=?2",
            params![run, key],
            |r| {
                let mut input = row(r)?;
                input.fingerprint = r.get(3)?;
                Ok(input)
            },
        )
        .optional()?)
}

fn session_open(tx: &Connection, session: &str) -> Result<bool, PersistError> {
    Ok(!turns::session_fenced(tx, session)?
        && tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM sessions WHERE id=?1 AND status='open')",
            [session],
            |r| r.get::<bool>(0),
        )?)
}

fn insert(tx: &Connection, run: &str, key: &str, input: &SteerInput) -> Result<(), PersistError> {
    if !matches!(input.state.as_str(), "queued" | "next_turn") {
        return Err(PersistError::InvalidInput("invalid initial input state"));
    }
    tx.execute(
        "INSERT INTO steer_inputs(run_id,seq,input_id,key_hash,content,state,created_at,quota_subject)
        SELECT ?1,COALESCE(MAX(seq),0)+1,?2,?3,?4,?5,?6,?7 FROM steer_inputs WHERE run_id=?1",
        params![run, input.id, key, input.content, input.state, now(), quota::Subject::current().as_str()],
    )?;
    if let Some(fingerprint) = &input.fingerprint {
        tx.execute(
            "INSERT INTO steer_receipts(input_id,fingerprint) VALUES(?1,?2)",
            params![input.id, fingerprint],
        )?;
    }
    Ok(())
}

/// Share one admission primitive between the inbox and the provider FIFO.
/// The caller owns the write reservation, including the receipt and ledger event.
pub(super) fn submit_in(
    tx: &Connection,
    run: &str,
    key: &str,
    mut input: SteerInput,
) -> Result<Option<SteerInput>, PersistError> {
    if let Some(existing) = lookup(tx, run, key)? {
        if !existing.matches_request(&input) {
            return Err(PersistError::Conflict(
                "input key reused for different content",
            ));
        }
        return Ok(Some(existing));
    }
    let task = turns::task_by_id(tx, run)?.ok_or_else(|| PersistError::NotFound(run.into()))?;
    let Some(session) = task.session_id.as_deref() else {
        return Ok(None);
    };
    if task.kind != "prompt"
        || !matches!(task.status.as_str(), "queued" | "running" | "retry_wait")
        || !session_open(tx, session)?
    {
        return Ok(None);
    }
    if task.waiting_reason.as_deref() == Some("waiting_for_input") {
        input.state = "next_turn".into();
    }
    insert(tx, run, key, &input)?;
    // Only user corrections update the request summary. The dispatcher
    // also uses insert() for its own generated coordination prompts.
    user_tasks::on_steer(tx, run, &input)?;
    Ok(Some(input))
}

#[async_trait]
impl SteerStore for RelationalStore {
    async fn dispatch_message(
        &self,
        turn: &TaskRecord,
        key_hash: &str,
        input: SteerInput,
        live: Option<&str>,
    ) -> Result<(TaskRecord, Option<SteerInput>), PersistError> {
        dispatcher::submit(&*self.connection()?, turn, key_hash, input, live)
    }

    async fn dispatcher_snapshot(
        &self,
        session: &str,
        agent: &str,
    ) -> Result<(Option<TaskRecord>, Vec<Value>), PersistError> {
        let db = self.read_connection()?;
        let tx = db.begin(false)?;
        let dispatcher = format!("{session}:lane:dispatcher");
        let frontdesk = format!("{session}:lane:frontdesk_");
        // Match the literal prefix (including underscores) on both backends.
        // Repeat resume_active_tasks' partial-index predicate before narrowing status.
        let recipient = tx
            .query_row(
                &format!(
                    "SELECT {TASK_COLUMNS} FROM tasks
                     WHERE session_id=?1 AND agent_id=?2
                       AND status IN ('queued','running','retry_wait','cancel_requested')
                       AND status='running' AND kind='prompt'
                       AND (thread_id=?3 OR substr(thread_id,1,length(?4))=?4)
                     ORDER BY (thread_id=?3) DESC, created_at DESC, id DESC LIMIT 1"
                ),
                params![session, agent, dispatcher, frontdesk],
                task_from_row,
            )
            .optional()?;
        let previews = tx
            .prepare(
                "SELECT id, COALESCE(thread_id,''), status, substr(prompt,1,88) FROM tasks
                 WHERE session_id=?1 AND agent_id=?2
                   AND status IN ('queued','running','retry_wait','cancel_requested')
                   AND status <> 'cancel_requested'
                   AND (thread_id IS NULL OR
                       (thread_id<>?3 AND substr(thread_id,1,length(?4))<>?4))
                 ORDER BY updated_at DESC, id DESC LIMIT 64",
            )?
            .query_map(params![session, agent, dispatcher, frontdesk], |row| {
                Ok(serde_json::json!({
                    "run_id": row.get::<String>(0)?,
                    "lane_id": row.get::<String>(1)?,
                    "status": row.get::<String>(2)?,
                    "preview": row.get::<String>(3)?,
                }))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        Ok((recipient, previews))
    }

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
        let result = submit_in(&tx, run, key, input)?;
        tx.commit()?;
        Ok(result)
    }

    async fn reserve_input(&self, task: &TaskRecord) -> Result<Option<SteerInput>, PersistError> {
        reserve(self, task, Reservation::Steer)
    }

    async fn reserve_next_turn(
        &self,
        task: &TaskRecord,
        rejected: Option<&str>,
    ) -> Result<Option<SteerInput>, PersistError> {
        reserve(self, task, Reservation::NextTurn(rejected))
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
        // A rejected steer and its same-process continuation are different
        // writes for one input. Preserve each phase in its own delivery event.
        let mut input = tx.query_row(
            "SELECT input_id,content,state FROM steer_inputs
             WHERE run_id=?1 AND input_id=?2 AND state IN ('sending','starting')",
            params![task.id, id],
            row,
        )?;
        let phase = input.state;
        input.state = match (accepted, phase.as_str()) {
            (false, _) => "next_turn",
            (true, "starting") => "continued",
            (true, _) => "steered",
        }
        .into();
        tx.execute(
            "UPDATE steer_inputs SET state=?2 WHERE input_id=?1",
            params![input.id, input.state],
        )?;
        run_control::delivered(&tx, task, &input, &phase, &at)?;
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

enum Reservation<'a> {
    Steer,
    NextTurn(Option<&'a str>),
}

fn reserve(
    store: &RelationalStore,
    task: &TaskRecord,
    reservation: Reservation<'_>,
) -> Result<Option<SteerInput>, PersistError> {
    let Some(session) = task.session_id.as_deref() else {
        return Ok(None);
    };
    // Keep empty polls off the global writer lock.
    if !matches!(reservation, Reservation::NextTurn(Some(_)))
        && !store.read_connection()?.query_row(
            "SELECT EXISTS(SELECT 1 FROM steer_inputs WHERE run_id=?1 AND state='queued')",
            params![task.id],
            |r| r.get::<bool>(0),
        )?
    {
        return Ok(None);
    }
    let conn = store.connection()?;
    let tx = conn.begin(true)?;
    if turns::active_task(&tx, task, &now())?.as_deref() != Some("running")
        || !session_open(&tx, session)?
        || run_control::held(&tx, &task.id)?
        || tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM run_questions WHERE run_id=?1 AND status='pending')",
            [&task.id],
            |r| r.get::<bool>(0),
        )?
    {
        return Ok(None);
    }
    let Some(mut input) = tx.query_row(
        "SELECT input_id,content,state FROM steer_inputs
         WHERE run_id=?1 AND state IN ('queued','sending','starting','next_turn') ORDER BY seq LIMIT 1",
        params![task.id], row,
    ).optional()? else { return Ok(None) };
    input.state = match reservation {
        Reservation::Steer if input.state == "queued" => "sending",
        Reservation::NextTurn(rejected)
            if input.state == "queued"
                || (input.state == "next_turn" && rejected == Some(input.id.as_str())) =>
        {
            // A new delegated turn must pass handoff limits just like a
            // budgeted turn passes goal checks. Never continue either inline.
            if goals::goal(&tx, &goals::root_of(&tx, &task.id)?)?.is_some()
                || tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM handoffs WHERE target_run_id=?1)",
                    [&task.id],
                    |row| row.get::<bool>(0),
                )?
            {
                return Ok(None);
            }
            "starting"
        }
        _ => return Ok(None),
    }
    .into();
    tx.execute(
        "UPDATE steer_inputs SET state=?2 WHERE input_id=?1",
        params![input.id, input.state],
    )?;
    tx.commit()?;
    Ok(Some(input))
}

/// Promote untouched or explicitly rejected inputs under the scheduler's claim
/// transaction. Never resend an ambiguous provider write or revive a stopped run.
pub(super) fn schedule_followups(tx: &Connection, at: &str) -> Result<(), PersistError> {
    // The scheduler runs while the queue is empty too. Avoid taking a session
    // table lock just to discover that there is nothing to promote.
    if !tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM steer_inputs WHERE state IN ('queued','next_turn'))",
        params![],
        |row| row.get::<bool>(0),
    )? {
        return Ok(());
    }
    let pending = tx.prepare("SELECT i.run_id,i.input_id,i.content,i.quota_subject FROM steer_inputs i
        JOIN tasks t ON t.id=i.run_id JOIN sessions s ON s.id=t.session_id
        WHERE i.state IN ('queued','next_turn') AND t.status IN ('completed','failed') AND s.status='open'
        AND NOT EXISTS (SELECT 1 FROM tasks f WHERE f.session_id=t.session_id AND f.status IN ('failed','cancelled')
            AND f.last_error=?1 AND NOT EXISTS(SELECT 1 FROM prompt_reconciliations r WHERE r.run_id=f.id AND r.session_id=f.session_id))
        AND NOT EXISTS (SELECT 1 FROM steer_inputs prev WHERE prev.run_id=i.run_id AND prev.seq<i.seq
            AND (prev.state IN ('queued','sending','starting','next_turn') OR (prev.state='scheduled' AND EXISTS
               (SELECT 1 FROM tasks child WHERE child.id='run_steer_' || prev.input_id AND child.status NOT IN ('completed','failed','cancelled')))))
        ORDER BY i.created_at,i.seq LIMIT 32")?
        .query_map(params![cuemesh_core::RECONCILIATION_REQUIRED_ERROR], |r| Ok((r.get::<String>(0)?,r.get::<String>(1)?,r.get::<String>(2)?,r.get::<String>(3)?)))?
        .collect::<Result<Vec<_>,_>>()?;
    for (parent, id, content, subject) in pending {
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
            if original_context["kind"] == "dcc"
                && context["attrs"].get("gateway_session").is_some()
            {
                for key in ["pid", "instance_id", "target_online"] {
                    if let Some(value) = old.and_then(|a| a.get(key)) {
                        context["attrs"][key] = value.clone();
                    }
                }
            }
            for key in ["kind", "app", "host"] {
                if let Some(value) = original_context.get(key) {
                    context[key] = value.clone();
                }
            }
        }
        let task = TaskRecord {
            id: format!("run_steer_{id}"),
            deployment_admission: crate::deployment::inherit(tx, &parent)?,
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
        // A refused correction commits only its return and receipt. Keep the
        // scheduler transaction usable for unrelated lanes and later inputs.
        match handoff::inherit(tx, &parent, &task, &format!("steer:{}", task.id), at) {
            Ok(()) => {}
            Err(PersistError::HandoffReturned { .. }) => {
                tx.execute(
                    "UPDATE steer_inputs SET state='handoff_returned' WHERE input_id=?1",
                    [id],
                )?;
                continue;
            }
            Err(error) => return Err(error),
        }
        // The scheduler may promote this input after a restart or while a
        // different user is active. Preserve the original submitter.
        quota::Subject::restored(subject).sync_scope(|| {
            turns::admit_new(
                tx,
                &task,
                Some(&Admission {
                    parent: Some((parent.clone(), REQUEST_CANCEL.into())),
                    ..Default::default()
                }),
            )
        })?;
        user_tasks::on_followup(tx, &parent, &task, &id)?;
        tx.execute(
            "UPDATE steer_inputs SET state='scheduled' WHERE input_id=?1",
            [id],
        )?;
    }
    Ok(())
}
