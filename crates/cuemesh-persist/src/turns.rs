use super::*;

pub(super) const TASK_COLUMNS: &str =
    "id, session_id, agent_id, kind, source, thread_id, worker_id,
    execution_dir, prompt, status, attempts, max_attempts, run_after, lease_until, lease_owner,
    last_error, created_at, updated_at, completed_at, options_json, context_json, lease_generation,
    waiting_reason, notification";

const BLOCKED_BY_PREDECESSOR: &str =
    "blocked_by_uncertain_predecessor: not dispatched; inspect the previous run before submitting new work";

pub(super) fn insert_task(connection: &Connection, task: &TaskRecord) -> Result<(), PersistError> {
    // Admission and the fence are serialized by the caller's write transaction. Existing
    // idempotency keys are resolved before this point, so the original receipt stays readable.
    if let Some(session) = &task.session_id {
        if session_fenced(connection, session)? {
            return Err(PersistError::Conflict(
                "session has an unconfirmed prompt outcome; reconcile before submitting new work",
            ));
        }
    }
    connection.execute(
        &format!(
            "INSERT INTO tasks({TASK_COLUMNS}) VALUES
            (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21, 0, ?22, ?23)"
        ),
        params![
            task.id,
            task.session_id,
            task.agent_id,
            task.kind,
            task.source,
            task.thread_id,
            task.worker_id,
            task.execution_dir,
            task.prompt,
            task.status,
            task.attempts,
            task.max_attempts,
            task.run_after,
            task.lease_until,
            task.lease_owner,
            task.last_error,
            task.created_at,
            task.updated_at,
            task.completed_at,
            task.options_json,
            task.context,
            task.waiting_reason,
            task.notification
        ],
    )?;
    Ok(())
}

pub(super) fn task_by_id(connection: &Connection, id: &str) -> db::Result<Option<TaskRecord>> {
    connection
        .query_row(
            &format!("SELECT {TASK_COLUMNS} FROM tasks WHERE id = ?1"),
            [id],
            task_from_row,
        )
        .optional()
}

pub(super) fn write_event(
    connection: &Connection,
    event: &EventRecord,
) -> Result<(), PersistError> {
    connection.execute(
        "INSERT INTO events(id, session_id, seq, event_type, data_json, created_at)
         SELECT ?1, ?2, COALESCE(MAX(seq) + 1, 0), ?3, ?4, ?5
         FROM events WHERE session_id = ?2",
        params![
            event.id,
            event.session_id,
            event.event_type,
            serde_json::to_string(&event.data)?,
            event.created_at
        ],
    )?;
    Ok(())
}

fn task_event_id(task: &TaskRecord, kind: &str) -> String {
    format!("evt_{}_{kind}_{}", task.id, task.attempts)
}

pub(super) fn task_event(
    connection: &Connection,
    task: &TaskRecord,
    kind: &str,
    at: &str,
) -> Result<(), PersistError> {
    if let Some(session_id) = &task.session_id {
        let mut data = serde_json::json!({
            "run_id": task.id, "attempt": task.attempts,
            "agent_id": task.agent_id, "status": task.status, "error": task.last_error
        });
        if task.needs_reconciliation() {
            data["needs_reconciliation"] = Value::Bool(true);
        }
        if let Some(context) = &task.context {
            data["context"] = context.clone();
        }
        write_event(
            connection,
            &EventRecord {
                id: task_event_id(task, kind),
                session_id: session_id.clone(),
                seq: 0,
                event_type: kind.to_string(),
                data,
                created_at: at.to_string(),
            },
        )?;
    }
    Ok(())
}

pub(super) fn write_message(
    connection: &Connection,
    message: &MessageRecord,
    run: Option<&TaskRecord>,
) -> Result<MessageRecord, PersistError> {
    let seq = connection
        .query_row(
            "INSERT INTO messages(id, session_id, role, content, seq, created_at, context_json)
         SELECT ?1, ?2, ?3, ?4, COALESCE(MAX(seq) + 1, 0), ?5, ?6
         FROM messages WHERE session_id = ?2
         ON CONFLICT(id) DO NOTHING RETURNING seq",
            params![
                message.id,
                message.session_id,
                message.role,
                message.content,
                message.created_at,
                message.context
            ],
            |row| row.get::<i64>(0),
        )
        .optional()?;
    let mut result = message.clone();
    if let Some(seq) = seq {
        result.seq = seq;
        connection.execute(
            "UPDATE sessions SET updated_at = CASE WHEN updated_at >= ?1 THEN updated_at ELSE ?1 END WHERE id = ?2",
            params![message.created_at, message.session_id],
        )?;
        let mut data = serde_json::json!({ "message_id": message.id, "role": message.role });
        if let Some(context) = &message.context {
            data["context"] = context.clone();
        }
        if let Some(run) = run {
            data["run_id"] = serde_json::json!(run.id);
            data["attempt"] = serde_json::json!(run.attempts);
        }
        write_event(
            connection,
            &EventRecord {
                id: format!("evt_{}", message.id),
                session_id: message.session_id.clone(),
                seq: 0,
                event_type: "message.created".to_string(),
                data,
                created_at: message.created_at.clone(),
            },
        )?;
        crate::sync::capture_message(connection, &result)?;
    } else {
        result.seq = connection.query_row(
            "SELECT seq FROM messages WHERE id = ?1 AND session_id = ?2",
            params![message.id, message.session_id],
            |row| row.get(0),
        )?;
    }
    Ok(result)
}

pub(super) fn active_task(
    connection: &Connection,
    task: &TaskRecord,
    at: &str,
) -> db::Result<Option<String>> {
    connection
        .query_row(
            "SELECT status FROM tasks WHERE id = ?1 AND lease_owner = ?2
         AND attempts = ?3 AND lease_until > ?4 AND lease_generation = ?5
         AND status IN ('running', 'cancel_requested')",
            params![
                task.id,
                task.lease_owner,
                task.attempts,
                at,
                task.lease_generation
            ],
            |row| row.get(0),
        )
        .optional()
}

/// Admit `task` with its lineage and goal in the same transaction: a run that
/// becomes claimable must already belong to its tree and carry its budget (an
/// unlinked child would look like an unbounded root), and a goal or link that
/// cannot be stored must not leave a run behind.
pub(super) fn enqueue(
    connection: &mut Connection,
    task: &TaskRecord,
    idempotency: Option<(&str, &str)>,
    admission: Option<&crate::goals::Admission>,
    handoff: Option<&NewHandoff>,
) -> Result<(TaskRecord, bool), PersistError> {
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    enqueue_in(transaction, task, idempotency, admission, handoff, None)
}

fn is_timestamp_after(candidate: &str, baseline: &str) -> bool {
    match (
        chrono::DateTime::parse_from_rfc3339(candidate),
        chrono::DateTime::parse_from_rfc3339(baseline),
    ) {
        (Ok(candidate), Ok(baseline)) => candidate > baseline,
        _ => candidate > baseline,
    }
}

fn has_fresh_start_after(
    connection: &Connection,
    session_id: &str,
    created_at: &str,
) -> Result<bool, PersistError> {
    let mut stmt = connection.prepare(
        "SELECT created_at FROM events WHERE session_id=?1 AND event_type='session.fresh_start'",
    )?;
    for row in stmt.query_map(params![session_id], |row| row.get::<String>(0))? {
        if is_timestamp_after(&row?, created_at) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Resolve an existing receipt inside the admission write reservation, replaying
/// its run and session provenance only when the submitted goal, parent lineage,
/// options and schedule all match. A fingerprint mismatch is a 409, never a new
/// run, even when the live DCC check could not complete.
pub(super) fn replay(
    connection: &mut Connection,
    task: &TaskRecord,
    key: &str,
    fingerprint: &str,
    admission: &crate::goals::Admission,
    harness_id: Option<String>,
    default_model: Option<String>,
) -> Result<Option<(TaskRecord, Option<provenance::SessionProvenance>)>, PersistError> {
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let receipt = transaction
        .query_row(
            "SELECT task_id, fingerprint FROM prompt_requests WHERE session_id=?1 AND key=?2",
            params![task.session_id, key],
            |row| Ok((row.get::<String>(0)?, row.get::<String>(1)?)),
        )
        .optional()?;
    let Some((id, previous)) = receipt else {
        transaction.commit()?;
        return Ok(None);
    };
    // The submitted content, options, context, schedule and explicit goal are
    // covered by the fingerprint computed on the normal admission path.
    if previous != fingerprint {
        return Err(PersistError::Conflict(
            "idempotency key already used for a different run",
        ));
    }
    if let Some((parent, policy)) = admission.parent.as_ref() {
        crate::lineage::link_in(&transaction, &id, parent, policy, &task.created_at)?;
    }
    let existing = task_by_id(&transaction, &id)?.ok_or(PersistError::NotFound(id))?;
    let session_id = existing.session_id.clone().unwrap_or_default();
    let (_, stored) = read_settings(&transaction, &provenance::provenance_key(&session_id))?;
    if let Some(bound) = provenance::extract_binding(&stored) {
        transaction.commit()?;
        return Ok(Some((existing, Some(bound))));
    }
    // An explicit Start Fresh reset clears session provenance so the next new
    // turn captures post-reset settings; replaying a pre-reset receipt must not
    // resurrect the pre-reset binding.
    if has_fresh_start_after(&transaction, &session_id, &existing.created_at)? {
        transaction.commit()?;
        return Ok(Some((existing, None)));
    }
    // The receipt carries the original task's immutable configuration. Bind the
    // session's write-once provenance to it if the first request failed after
    // committing, so a later turn cannot capture its own settings instead.
    let options = existing
        .options_json
        .as_deref()
        .and_then(|value| serde_json::from_str::<Value>(value).ok());
    let text_option = |field: &str| {
        options
            .as_ref()
            .and_then(|options| options.get(field))
            .and_then(Value::as_str)
            .filter(|value| !value.trim().is_empty())
            .map(str::to_owned)
    };
    let binding = provenance::SessionProvenance {
        schema_version: provenance::PROVENANCE_SCHEMA_VERSION,
        session_id,
        agent_id: existing.agent_id.clone(),
        harness_id,
        model: text_option("model")
            .or_else(|| default_model.filter(|value| !value.trim().is_empty())),
        effort: text_option("effort"),
        permission_mode: text_option("permission_mode"),
        project_dir: existing.execution_dir.clone(),
        bound_at: existing.created_at.clone(),
    };
    provenance::bind_in(&transaction, &existing, &binding)?;
    transaction.commit()?;
    Ok(Some((existing, Some(binding))))
}

pub(super) fn remember_event(
    connection: &Connection,
    channel: &str,
    event: &str,
) -> Result<bool, PersistError> {
    let changed = connection.execute(
        "INSERT INTO channel_inbox(channel_id, platform_event_id, processed_at)
         VALUES (?1, ?2, ?3) ON CONFLICT(channel_id, platform_event_id) DO NOTHING",
        params![channel, event, Utc::now().to_rfc3339()],
    )?;
    Ok(changed == 1)
}

pub(super) fn enqueue_channel(
    connection: &mut Connection,
    channel: &str,
    event: &str,
    task: &TaskRecord,
    idempotency: (&str, &str),
    binding: &provenance::SessionProvenance,
) -> Result<Option<TaskRecord>, PersistError> {
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    if !remember_event(&transaction, channel, event)? {
        return Ok(None);
    }
    // Admission failures roll back both records. A retry must not re-send an
    // existing task's output even if its inbox marker was previously missing.
    let (stored, fresh) = enqueue_in(
        transaction,
        task,
        Some(idempotency),
        None,
        None,
        Some(binding),
    )?;
    Ok(fresh.then_some(stored))
}

fn enqueue_in(
    transaction: db::Transaction<'_>,
    task: &TaskRecord,
    idempotency: Option<(&str, &str)>,
    admission: Option<&crate::goals::Admission>,
    handoff: Option<&NewHandoff>,
    binding: Option<&provenance::SessionProvenance>,
) -> Result<(TaskRecord, bool), PersistError> {
    let parent = admission.and_then(|a| a.parent.as_ref());
    if let Some((key, fingerprint)) = idempotency {
        let receipt = |row: &db::Row<'_, '_>| -> rusqlite::Result<(String, String)> {
            Ok((row.get(0)?, row.get(1)?))
        };
        let existing = if let Some(new) = handoff {
            transaction
                .query_row(
                    "SELECT h.target_run_id, s.fingerprint FROM handoffs h
                 JOIN handoff_senders s ON s.handoff_id=h.handoff_id
                 WHERE h.source_session_id=?1 AND h.idempotency_key=?2",
                    params![new.source_session_id, key],
                    receipt,
                )
                .optional()?
        } else {
            transaction.query_row(
                "SELECT task_id, fingerprint FROM prompt_requests WHERE session_id=?1 AND key=?2",
                params![task.session_id, key],
                receipt,
            ).optional()?
        };
        if let Some((id, previous)) = existing {
            if previous != fingerprint {
                return Err(PersistError::Conflict(
                    "idempotency key already used for a different run",
                ));
            }
            // A replay links the original run: idempotent for the same parent, a
            // conflict for another, and a repair for a run admitted before links
            // were written with it.
            if let Some((parent, policy)) = parent {
                crate::lineage::link_in(&transaction, &id, parent, policy, &task.created_at)?;
            }
            let existing = task_by_id(&transaction, &id)?.ok_or(PersistError::NotFound(id))?;
            transaction.commit()?;
            return Ok((existing, false));
        }
    }
    // Refusals commit only their audit and return note. No runnable task,
    // checkpoint, goal or cancellation link exists at that point.
    let decision = if let Some(new) = handoff {
        handoff::insert(
            &transaction,
            task,
            Some(&new.source_session_id),
            new.source_run_id.as_deref(),
            &new.key,
        )
    } else if task.source == "team-workflow" && task.kind == "prompt" {
        if let (Some((run, _)), Some((key, _))) = (parent, idempotency) {
            handoff::insert(&transaction, task, None, Some(run), key)
        } else {
            Ok(())
        }
    } else {
        Ok(())
    };
    if let Err(error) = decision {
        if matches!(error, PersistError::HandoffReturned { .. }) {
            transaction.commit()?;
        }
        return Err(error);
    }
    admit_new(&transaction, task, admission)?;
    if let Some(new) = handoff {
        write_checkpoint(&transaction, &new.checkpoint)?;
        let (_, fingerprint) = idempotency.ok_or(PersistError::InvalidInput(
            "managed handoff requires a receipt",
        ))?;
        // Under the same write reservation as the pair check, freeze the
        // sender even for direct assignments with no source run.
        let written = transaction.execute(
            "INSERT INTO handoff_senders(handoff_id,agent_id,fingerprint)
             SELECT h.handoff_id,s.agent_id,?2 FROM handoffs h
             JOIN sessions s ON s.id=h.source_session_id WHERE h.target_run_id=?1",
            params![task.id, fingerprint],
        )?;
        if written != 1 {
            return Err(PersistError::Conflict("missing handoff sender"));
        }
    } else if let Some((key, fingerprint)) = idempotency {
        transaction.execute(
            "INSERT INTO prompt_requests(session_id, key, fingerprint, task_id) VALUES (?1, ?2, ?3, ?4)",
            params![task.session_id, key, fingerprint, task.id],
        )?;
    }
    if let Some(binding) = binding {
        provenance::bind_in(&transaction, task, binding)?;
    }
    transaction.commit()?;
    Ok((task.clone(), true))
}

pub(super) fn admit_new(
    transaction: &Connection,
    task: &TaskRecord,
    admission: Option<&Admission>,
) -> Result<(), PersistError> {
    let goal = admission.and_then(|a| a.goal.as_ref());
    if let Some((objective, limits)) = goal {
        crate::goals::check(objective, limits)?;
    }
    insert_task(transaction, task)?;
    if let Some((parent, policy)) = admission.and_then(|a| a.parent.as_ref()) {
        crate::lineage::link_in(transaction, &task.id, parent, policy, &task.created_at)?;
    }
    if let Some((objective, limits)) = goal {
        crate::goals::insert(transaction, &task.id, objective, limits, &task.created_at)?;
    }
    task_event(transaction, task, "prompt.queued", &task.created_at)
}

pub(super) fn session_fenced(connection: &Connection, session: &str) -> Result<bool, PersistError> {
    Ok(connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM tasks t WHERE t.session_id=?1\n         AND t.status IN ('failed','cancelled') AND t.last_error=?2\n         AND NOT EXISTS(SELECT 1 FROM prompt_reconciliations r WHERE r.run_id=t.id AND r.session_id=t.session_id))",
        params![session, cuemesh_core::RECONCILIATION_REQUIRED_ERROR],
        |r| r.get::<bool>(0),
    )?)
}

pub(super) fn stage_attempt(
    connection: &mut Connection,
    task: &TaskRecord,
    message: &MessageRecord,
    dispatch: bool,
) -> Result<bool, PersistError> {
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    if active_task(&transaction, task, &message.created_at)?.as_deref() != Some("running") {
        return Ok(false);
    }
    if task.session_id.as_deref() != Some(message.session_id.as_str()) {
        return Err(PersistError::Conflict(
            "prompt message belongs to another session",
        ));
    }
    if started(&transaction, task)? {
        return Ok(false); // A repeated start is not permission to invoke the runtime again.
    }
    // A claim can outlive another run in the same session becoming uncertain, so
    // recheck here: a fenced session must not stage or dispatch a new prompt even
    // though this run still holds a valid lease.
    if let Some(session) = task.session_id.as_deref() {
        if session_fenced(&transaction, session)? {
            return Ok(false);
        }
    }
    write_message(&transaction, message, Some(task))?;
    if dispatch {
        task_event(&transaction, task, "prompt.started", &message.created_at)?;
    }
    transaction.commit()?;
    Ok(true)
}

pub(super) fn finish(
    connection: &mut Connection,
    task: &TaskRecord,
    output: Option<&MessageRecord>,
    usage: Option<&UsageRecord>,
) -> Result<bool, PersistError> {
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let Some(current) = active_task(&transaction, task, &task.updated_at)? else {
        return Ok(false);
    };
    let mut task = task.clone();
    if current == "cancel_requested" {
        task.status = "cancelled".into();
        task.last_error = None;
        task.waiting_reason = None;
        task.completed_at = Some(task.updated_at.clone());
    }
    if task.completed_at.is_some() {
        task.waiting_reason = None;
    }
    if matches!(task.status.as_str(), "retry_wait" | "failed" | "cancelled")
        && started(&transaction, &task)?
        && (task.needs_reconciliation()
            || !(task.status == "failed" && confirmed_provider_failure(&transaction, &task)?))
    {
        mark_uncertain(&mut task);
    }
    if task.status == "completed" {
        if let Some(output) = output {
            write_message(&transaction, output, Some(&task))?;
        }
        if let Some(usage) = usage {
            write_usage(&transaction, usage)?;
            // ADR 0007: goals sum usage per run tree, not per session.
            transaction.execute(
                "INSERT INTO run_usage(usage_id, run_id) VALUES (?1, ?2)",
                params![usage.id, task.id],
            )?;
        }
    }
    settle(&transaction, &task, output.map(|m| m.id.as_str()))?;
    transaction.commit()?;
    Ok(true)
}

pub(super) fn cancel(
    connection: &mut Connection,
    id: &str,
    at: &str,
) -> Result<Option<TaskRecord>, PersistError> {
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let Some(task) = cancel_one(&transaction, id, at)? else {
        return Ok(None);
    };
    // ADR 0006: an explicit cancel reaches every descendant whose policy is
    // request_cancel, in the same transaction. Walking even when the parent is
    // already terminal lets a repeated cancel repair an interrupted one.
    for child in crate::lineage::cancellable_descendants(&transaction, id)? {
        cancel_one(&transaction, &child, at)?;
    }
    transaction.commit()?;
    Ok(Some(task))
}

/// ADR 0007: refuse `task` because its tree reached a goal limit, then cancel
/// the tree's runs that have not started. A run that is executing is left alone:
/// it finishes its turn and its output and usage are kept. Anything it starts
/// later is refused at claim, because the goal is no longer active.
pub(super) fn stop_for_goal(
    transaction: &Connection,
    task: &TaskRecord,
    reason: &str,
    at: &str,
) -> Result<(), PersistError> {
    let mut refused = task.clone();
    refused.status = "cancelled".into();
    refused.last_error = Some(format!("{}:{reason}", crate::goals::GOAL_LIMIT_ERROR));
    refused.waiting_reason = None;
    refused.updated_at = at.into();
    refused.completed_at = Some(at.into());
    refused.lease_until = None;
    refused.lease_owner = None;
    settle(transaction, &refused, None)?;
    let root = crate::goals::root_of(transaction, &task.id)?;
    let descendants = crate::lineage::cancellable_descendants(transaction, &root)?;
    for id in std::iter::once(root).chain(descendants) {
        let waiting = task_by_id(transaction, &id)?
            .is_some_and(|run| matches!(run.status.as_str(), "queued" | "retry_wait"));
        if waiting {
            cancel_one(transaction, &id, at)?;
        }
    }
    Ok(())
}

pub(super) fn cancel_one(
    transaction: &Connection,
    id: &str,
    at: &str,
) -> Result<Option<TaskRecord>, PersistError> {
    let Some(mut task) = task_by_id(transaction, id)? else {
        return Ok(None);
    };
    // A stop can arrive after completion but before promotion of the next input.
    transaction.execute(
        "UPDATE steer_inputs SET state='stopped' WHERE run_id=?1 AND state IN ('queued','next_turn')",
        [id],
    )?;
    match task.status.as_str() {
        "running" => {
            task.status = "cancel_requested".into();
            task.updated_at = at.into();
            transaction.execute(
                "UPDATE tasks SET status = 'cancel_requested', updated_at = ?1 WHERE id = ?2",
                params![at, id],
            )?;
            task_event(transaction, &task, "prompt.cancel_requested", at)?;
        }
        "queued" | "retry_wait" => {
            task.status = "cancelled".into();
            task.last_error = None;
            task.waiting_reason = None;
            task.updated_at = at.into();
            task.completed_at = Some(at.into());
            task.lease_until = None;
            task.lease_owner = None;
            if started(transaction, &task)? {
                mark_uncertain(&mut task);
            }
            settle(transaction, &task, None)?;
        }
        _ => {}
    }
    Ok(Some(task))
}

pub(super) fn recover_expired(connection: &Connection, at: &str) -> Result<usize, PersistError> {
    // Older versions could persist retry_wait after a send. Do not let an upgrade
    // replay such work. An earlier attempt (not just the latest claimed one) could
    // have crossed dispatch. Look up this run in the partial dispatch-event index.
    let mut statement = connection.prepare(
        "SELECT id FROM tasks WHERE (status IN ('running', 'cancel_requested')
         AND (lease_until IS NULL OR lease_until <= ?1)) OR (status IN ('retry_wait','queued') AND attempts>0 AND kind<>'team'
         AND EXISTS(
             SELECT 1 FROM events AS started
             WHERE started.event_type='prompt.started' AND started.session_id=tasks.session_id
               AND json_extract(started.data_json,'$.run_id')=tasks.id
               AND NOT EXISTS(
                   SELECT 1 FROM events AS fb
                   WHERE fb.session_id=started.session_id
                     AND fb.event_type='prompt.runtime_fallback'
                     AND json_extract(fb.data_json,'$.run_id')=tasks.id
                     AND CAST(json_extract(fb.data_json,'$.attempt') AS TEXT)
                         = CAST(json_extract(started.data_json,'$.attempt') AS TEXT)
               )
         ))"
    )?;
    let expired = statement
        .query_map([at], |r| r.get::<String>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    let mut count = 0;
    for id in expired {
        // An earlier uncertain run in this same transaction may have settled a
        // dependent. Never apply a transition from a stale materialized task row.
        let Some(mut task) = task_by_id(connection, &id)? else {
            continue;
        };
        if !matches!(
            task.status.as_str(),
            "running" | "cancel_requested" | "retry_wait" | "queued"
        ) {
            continue;
        }
        count += 1;
        task.updated_at = at.into();
        task.run_after = at.into();
        task.waiting_reason = None;
        if started(connection, &task)? {
            mark_uncertain(&mut task);
        } else if task.status == "cancel_requested" {
            task.status = "cancelled".into();
            task.last_error = None;
        } else {
            // A default single-attempt prompt that never reached dispatch gets ONE
            // replacement claim. Generation (never decremented) keeps this bounded
            // and fences stale workers even if attempt/owner are reused.
            if task.kind == "prompt"
                && task.max_attempts == 1
                && task.attempts == 1
                && task.lease_generation == 1
            {
                task.attempts = 0;
            }
            task.status = if task.attempts >= task.max_attempts {
                "failed"
            } else {
                "retry_wait"
            }
            .into();
            task.last_error = Some("task worker lease expired".into());
        }
        task.completed_at = (task.status != "retry_wait").then(|| at.to_string());
        settle(connection, &task, None)?;
    }
    Ok(count)
}

fn started(connection: &Connection, task: &TaskRecord) -> db::Result<bool> {
    if task.kind == "team" || task.attempts == 0 || task.session_id.is_none() {
        return Ok(false);
    }
    connection.query_row(
        "SELECT EXISTS(
             SELECT 1 FROM events AS started
             WHERE started.session_id=?1
               AND started.event_type='prompt.started'
               AND json_extract(started.data_json,'$.run_id')=?2
               AND NOT EXISTS(
                   SELECT 1 FROM events AS fb
                   WHERE fb.session_id=started.session_id
                     AND fb.event_type='prompt.runtime_fallback'
                     AND json_extract(fb.data_json,'$.run_id')=?2
                     AND CAST(json_extract(fb.data_json,'$.attempt') AS TEXT)
                         = CAST(json_extract(started.data_json,'$.attempt') AS TEXT)
               )
         )",
        params![task.session_id, task.id],
        |row| row.get(0),
    )
}

fn confirmed_provider_failure(connection: &Connection, task: &TaskRecord) -> db::Result<bool> {
    if task.kind == "team" || task.attempts == 0 || task.session_id.is_none() {
        return Ok(false);
    }
    let attempt = task.attempts.to_string();
    connection.query_row(
        "SELECT EXISTS(
             SELECT 1 FROM events
             WHERE session_id=?1
               AND event_type='prompt.provider_failed'
               AND json_extract(data_json,'$.run_id')=?2
               AND (json_extract(data_json,'$.attempt') IS NULL
                    OR CAST(json_extract(data_json,'$.attempt') AS TEXT)=?3)
         )",
        params![task.session_id, task.id, attempt],
        |row| row.get(0),
    )
}

pub(super) const FALLBACK_CONTEXT_KEYS: &[&str] = &[
    "original_runtime",
    "fallback_runtime",
    "runtime_fallback_reason",
    "runtime_fallback_status",
    "runtime_fallback_tried",
];

pub(super) fn can_fallback_attempt(connection: &Connection, task: &TaskRecord) -> db::Result<bool> {
    let has_effects: bool = connection.query_row(
        "SELECT EXISTS(
             SELECT 1 FROM events
             WHERE session_id=?1
               AND json_extract(data_json,'$.run_id')=?2
               AND event_type IN (
                   'prompt.tool.started',
                   'prompt.tool.updated',
                   'prompt.tool.completed',
                   'prompt.tool.failed',
                   'dcc.mcp.tool',
                   'prompt.delta',
                   'openmausbot.needs_approval',
                   'prompt.approval.requested',
                   'prompt.approval.resolved'
               )
         )",
        params![task.session_id, task.id],
        |row| row.get(0),
    )?;
    if has_effects {
        return Ok(false);
    }
    // Fail closed if the task already owns a registered worktree or if the
    // ownership registry cannot be parsed.
    let ownership_raw: Option<String> = connection
        .query_row(
            "SELECT value FROM workspace_settings WHERE key = 'task_worktrees'",
            params![],
            |row| row.get(0),
        )
        .optional()?;
    if let Some(raw) = ownership_raw {
        let Ok(value) = serde_json::from_str::<serde_json::Value>(&raw) else {
            return Ok(false);
        };
        let Some(entries) = value.as_object() else {
            return Ok(false);
        };
        for entry in entries.values() {
            let Some(owner) = entry.get("task_id").and_then(serde_json::Value::as_str) else {
                return Ok(false);
            };
            if owner.trim().is_empty() || owner == task.id {
                return Ok(false);
            }
        }
    }
    if !started(connection, task)? {
        return Ok(true);
    }
    confirmed_provider_failure(connection, task)
}

fn mark_uncertain(task: &mut TaskRecord) {
    task.status = if matches!(task.status.as_str(), "cancel_requested" | "cancelled") {
        "cancelled"
    } else {
        "failed"
    }
    .into();
    task.last_error = Some(cuemesh_core::RECONCILIATION_REQUIRED_ERROR.into());
    task.completed_at = Some(task.updated_at.clone());
}

fn settle(
    connection: &Connection,
    task: &TaskRecord,
    message_id: Option<&str>,
) -> Result<(), PersistError> {
    update_finished(connection, task, message_id)?;
    if task.completed_at.is_some() {
        // An in-flight provider write may have landed. Never replay it, but
        // allow later untouched inputs to resume after reconciliation.
        connection.execute(
            "UPDATE steer_inputs SET state='unconfirmed' WHERE run_id=?1 AND state='sending'",
            params![task.id],
        )?;
    }
    task_event(
        connection,
        task,
        terminal_event(&task.status),
        &task.updated_at,
    )?;
    if task.needs_reconciliation() {
        // Nothing already queued in the same transcript may act on a missing outcome.
        // Legacy retry_wait attempts WITH a dispatch marker must receive their own
        // uncertain receipt, not a misleading claim that they were never sent.
        loop {
            let pending = connection.prepare(&format!("SELECT {TASK_COLUMNS} FROM tasks WHERE session_id=?1
                AND status IN ('queued','retry_wait') AND NOT EXISTS(SELECT 1 FROM events WHERE
                event_type='prompt.started' AND session_id=tasks.session_id AND json_extract(data_json,'$.run_id')=tasks.id) LIMIT 16"))?
                .query_map(params![task.session_id],task_from_row)?.collect::<Result<Vec<_>,_>>()?;
            if pending.is_empty() {
                break;
            }
            for mut dependent in pending {
                dependent.status = "cancelled".into();
                dependent.last_error = Some(BLOCKED_BY_PREDECESSOR.into());
                dependent.waiting_reason = None;
                dependent.updated_at = task.updated_at.clone();
                dependent.completed_at = Some(task.updated_at.clone());
                update_finished(connection, &dependent, None)?;
                task_event(connection, &dependent, "prompt.cancelled", &task.updated_at)?;
            }
        }
    }
    Ok(())
}

pub(super) fn merged_context_json(
    connection: &Connection,
    task_id: &str,
    incoming: Option<&serde_json::Value>,
    remove_keys: &[&str],
) -> Result<Option<String>, PersistError> {
    let existing_raw: Option<Option<String>> = connection
        .query_row(
            "SELECT context_json FROM tasks WHERE id = ?1",
            params![task_id],
            |row| row.get(0),
        )
        .optional()?;
    let existing_raw = existing_raw.flatten();
    let Some(incoming) = incoming else {
        return Ok(existing_raw);
    };
    let existing = existing_raw
        .as_deref()
        .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok());
    let merged = match (existing, incoming) {
        (Some(serde_json::Value::Object(mut base)), serde_json::Value::Object(patch)) => {
            // Only apply scheduler-owned fallback/reconciliation keys so a
            // stale claim-time worker snapshot never overwrites concurrent
            // updates to existing context keys (such as worktree_reclamation).
            for key in FALLBACK_CONTEXT_KEYS {
                if let Some(value) = patch.get(*key) {
                    base.insert((*key).to_owned(), value.clone());
                }
            }
            for key in remove_keys {
                base.remove(*key);
            }
            serde_json::Value::Object(base)
        }
        (_, other) => {
            let mut value = other.clone();
            if let Some(map) = value.as_object_mut() {
                for key in remove_keys {
                    map.remove(*key);
                }
            }
            value
        }
    };
    Ok(Some(merged.to_string()))
}

fn update_finished(
    connection: &Connection,
    task: &TaskRecord,
    message_id: Option<&str>,
) -> Result<(), PersistError> {
    let waiting_reason = if task.completed_at.is_some() {
        None
    } else {
        task.waiting_reason.as_deref()
    };
    let context_json = merged_context_json(connection, &task.id, task.context.as_ref(), &[])?;
    connection.execute(
        "UPDATE tasks SET status = ?1, run_after = ?2, last_error = ?3, updated_at = ?4,
         completed_at = ?5, lease_until = NULL, lease_owner = NULL, attempts = ?7,
         waiting_reason = ?8, context_json = ?9 WHERE id = ?6",
        params![
            task.status,
            task.run_after,
            task.last_error,
            task.updated_at,
            task.completed_at,
            task.id,
            task.attempts,
            waiting_reason,
            context_json
        ],
    )?;
    if task.status == "retry_wait" {
        handoff::transition(connection, task, "waiting", None, &task.updated_at)?;
    }
    if task.completed_at.is_some() {
        let event_id = task_event_id(task, terminal_event(&task.status));
        let result = if task.status == "completed" {
            message_id.unwrap_or(&event_id)
        } else {
            &event_id
        };
        handoff::transition(
            connection,
            task,
            &task.status,
            Some(result),
            &task.updated_at,
        )?;
        work::finish_run(connection, task)?;
        crate::feed::project_terminal(connection, task)?;
        crate::sync::capture_run(connection, &task.id)?;
    }
    Ok(())
}

fn terminal_event(status: &str) -> &'static str {
    match status {
        "completed" => "prompt.completed",
        "retry_wait" => "prompt.retry_wait",
        "cancelled" => "prompt.cancelled",
        _ => "prompt.failed",
    }
}

pub(super) fn import(
    connection: &mut Connection,
    session: &SessionRecord,
    messages: &[MessageRecord],
    identity: Option<(&str, &str, &str)>,
) -> Result<(SessionRecord, bool), PersistError> {
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    if let Some((source, external_id, digest)) = identity {
        let existing = transaction.query_row(
            "SELECT session_id, digest FROM session_imports WHERE agent_id = ?1 AND source = ?2 AND external_id = ?3",
            params![session.agent_id, source, external_id],
            |row| Ok((row.get::< String>(0)?, row.get::< String>(1)?)),
        ).optional()?;
        if let Some((id, stored_digest)) = existing {
            if stored_digest != digest {
                return Err(PersistError::Conflict(
                    "external session already imported with a different transcript",
                ));
            }
            let stored = transaction.query_row(
                "SELECT id, agent_id, status, created_at, updated_at, closed_at FROM sessions WHERE id = ?1",
                [id], session_from_row,
            )?;
            return Ok((stored, false));
        }
    }
    transaction.execute(
        "INSERT INTO sessions(id, agent_id, status, created_at, updated_at, closed_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        params![session.id, session.agent_id, session.status, session.created_at, session.updated_at, session.closed_at],
    )?;
    crate::sync::capture_session(&transaction, &session.id)?;
    for message in messages {
        write_message(&transaction, message, None)?;
    }
    if let Some((source, external_id, digest)) = identity {
        transaction.execute(
            "INSERT INTO session_imports(agent_id, source, external_id, digest, session_id) VALUES (?1, ?2, ?3, ?4, ?5)",
            params![session.agent_id, source, external_id, digest, session.id],
        )?;
    }
    write_event(
        &transaction,
        &EventRecord {
            id: format!("evt_{}_imported", session.id),
            session_id: session.id.clone(),
            seq: 0,
            event_type: "session.imported".to_string(),
            data: serde_json::json!({ "message_count": messages.len() }),
            created_at: session.updated_at.clone(),
        },
    )?;
    let session = transaction.query_row(
        "SELECT id, agent_id, status, created_at, updated_at, closed_at FROM sessions WHERE id = ?1",
        [&session.id], session_from_row,
    )?;
    transaction.commit()?;
    Ok((session, true))
}
