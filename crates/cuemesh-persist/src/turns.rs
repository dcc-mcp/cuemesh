use super::*;

pub(super) const TASK_COLUMNS: &str =
    "id, session_id, agent_id, kind, source, thread_id, worker_id,
    execution_dir, prompt, status, attempts, max_attempts, run_after, lease_until, lease_owner,
    last_error, created_at, updated_at, completed_at, options_json, context_json, lease_generation";

pub(super) fn insert_task(connection: &Connection, task: &TaskRecord) -> db::Result<()> {
    connection.execute(
        &format!(
            "INSERT INTO tasks({TASK_COLUMNS}) VALUES
            (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21, 0)"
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
            task.context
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

fn task_event(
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
        if let Some(context) = &task.context {
            data["context"] = context.clone();
        }
        write_event(
            connection,
            &EventRecord {
                id: format!("evt_{}_{kind}_{}", task.id, task.attempts),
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

pub(super) fn enqueue(
    connection: &mut Connection,
    task: &TaskRecord,
    idempotency: Option<(&str, &str)>,
) -> Result<(TaskRecord, bool), PersistError> {
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    if let Some((key, fingerprint)) = idempotency {
        let existing = transaction.query_row(
            "SELECT task_id, fingerprint FROM prompt_requests WHERE session_id = ?1 AND key = ?2",
            params![task.session_id, key],
            |row| Ok((row.get::< String>(0)?, row.get::< String>(1)?)),
        ).optional()?;
        if let Some((id, previous)) = existing {
            if previous != fingerprint {
                return Err(PersistError::Conflict(
                    "idempotency key already used for a different run",
                ));
            }
            return Ok((
                task_by_id(&transaction, &id)?.ok_or(PersistError::NotFound(id))?,
                false,
            ));
        }
        insert_task(&transaction, task)?;
        transaction.execute(
            "INSERT INTO prompt_requests(session_id, key, fingerprint, task_id) VALUES (?1, ?2, ?3, ?4)",
            params![task.session_id, key, fingerprint, task.id],
        )?;
    } else {
        insert_task(&transaction, task)?;
    }
    task_event(&transaction, task, "prompt.queued", &task.created_at)?;
    transaction.commit()?;
    Ok((task.clone(), true))
}

pub(super) fn start(
    connection: &mut Connection,
    task: &TaskRecord,
    message: &MessageRecord,
) -> Result<bool, PersistError> {
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    if active_task(&transaction, task, &message.created_at)?.as_deref() != Some("running") {
        return Ok(false);
    }
    write_message(&transaction, message, Some(task))?;
    task_event(&transaction, task, "prompt.started", &message.created_at)?;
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
        task.completed_at = Some(task.updated_at.clone());
    }
    if task.status == "completed" {
        if let Some(output) = output {
            write_message(&transaction, output, Some(&task))?;
        }
        if let Some(usage) = usage {
            write_usage(&transaction, usage)?;
        }
    }
    update_finished(&transaction, &task)?;
    task_event(
        &transaction,
        &task,
        terminal_event(&task.status),
        &task.updated_at,
    )?;
    transaction.commit()?;
    Ok(true)
}

pub(super) fn cancel(
    connection: &mut Connection,
    id: &str,
    at: &str,
) -> Result<Option<TaskRecord>, PersistError> {
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let Some(mut task) = task_by_id(&transaction, id)? else {
        return Ok(None);
    };
    match task.status.as_str() {
        "running" => {
            task.status = "cancel_requested".into();
            task.updated_at = at.into();
            transaction.execute(
                "UPDATE tasks SET status = 'cancel_requested', updated_at = ?1 WHERE id = ?2",
                params![at, id],
            )?;
            task_event(&transaction, &task, "prompt.cancel_requested", at)?;
        }
        "queued" | "retry_wait" => {
            task.status = "cancelled".into();
            task.last_error = None;
            task.updated_at = at.into();
            task.completed_at = Some(at.into());
            task.lease_until = None;
            task.lease_owner = None;
            update_finished(&transaction, &task)?;
            task_event(&transaction, &task, "prompt.cancelled", at)?;
        }
        _ => {}
    }
    transaction.commit()?;
    Ok(Some(task))
}

pub(super) fn recover_expired(connection: &Connection, at: &str) -> Result<usize, PersistError> {
    let mut statement = connection.prepare(&format!(
        "SELECT {TASK_COLUMNS} FROM tasks WHERE status IN ('running', 'cancel_requested')
         AND (lease_until IS NULL OR lease_until <= ?1)"
    ))?;
    let expired = statement
        .query_map([at], task_from_row)?
        .collect::<Result<Vec<_>, _>>()?;
    for mut task in expired.iter().cloned() {
        task.updated_at = at.into();
        task.run_after = at.into();
        if task.status == "cancel_requested" {
            task.status = "cancelled".into();
            task.last_error = None;
        } else {
            task.status = if task.attempts >= task.max_attempts {
                "failed"
            } else {
                "retry_wait"
            }
            .into();
            task.last_error = Some("task worker lease expired".into());
        }
        task.completed_at = (task.status != "retry_wait").then(|| at.to_string());
        update_finished(connection, &task)?;
        task_event(connection, &task, terminal_event(&task.status), at)?;
    }
    Ok(expired.len())
}

fn update_finished(connection: &Connection, task: &TaskRecord) -> Result<(), PersistError> {
    connection.execute(
        "UPDATE tasks SET status = ?1, run_after = ?2, last_error = ?3, updated_at = ?4,
         completed_at = ?5, lease_until = NULL, lease_owner = NULL WHERE id = ?6",
        params![
            task.status,
            task.run_after,
            task.last_error,
            task.updated_at,
            task.completed_at,
            task.id
        ],
    )?;
    if task.completed_at.is_some() {
        work::finish_run(connection, task)?;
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
