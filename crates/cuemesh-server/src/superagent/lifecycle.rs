//! Coordinate durable SuperRun transitions. A receipt and its tasks become
//! visible together. Concurrent workers use the receipt revision as a fence.

use super::*;
use crate::conversations::prepare_turn;
use crate::session_provenance::{record_provenance_if_absent, SessionProvenance};
use cuemesh_core::{SessionRecord, TaskRecord};
use cuemesh_persist::RunCheckpoint;

#[derive(Default)]
pub(super) struct Batch {
    runs: Vec<(TaskRecord, Admission)>,
    provenance: Vec<SessionProvenance>,
}

impl Batch {
    pub(super) async fn push(
        &mut self,
        state: &AppState,
        record: &mut SuperRunRecord,
        session: &SessionRecord,
        turn: TurnRequest<'_>,
        max_runs: i64,
    ) -> Result<(), ServerError> {
        let admission = match &record.root_run_id {
            Some(root) => Admission {
                parent: Some((root.clone(), cuemesh_persist::REQUEST_CANCEL.into())),
                goal: None,
            },
            None => Admission {
                goal: Some((
                    record.goal.clone(),
                    GoalLimits {
                        max_runs: Some(max_runs),
                        ..Default::default()
                    },
                )),
                parent: None,
            },
        };
        let prepared = prepare_turn(state, session, turn, &admission).await?;
        let task = prepared.task;
        record.root_run_id.get_or_insert_with(|| task.id.clone());
        record.child_run_ids.push(task.id.clone());
        self.runs.push((task, admission));
        self.provenance.push(prepared.provenance);
        Ok(())
    }

    async fn commit(
        &self,
        state: &AppState,
        record: &SuperRunRecord,
        revision: i64,
    ) -> Result<(), ServerError> {
        let mut checkpoints = vec![RunCheckpoint {
            key: super_run_key(&record.id),
            revision,
            value: serde_json::to_value(record)?,
        }];
        if revision == 0 {
            let (revision, data) = state.store.settings(SUPER_RUN_INDEX_KEY).await?;
            let mut ids: Vec<String> = data
                .get("ids")
                .cloned()
                .map(serde_json::from_value)
                .transpose()?
                .unwrap_or_default();
            ids.insert(0, record.id.clone());
            ids.truncate(MAX_SUPER_RUN_INDEX);
            checkpoints.push(RunCheckpoint {
                key: SUPER_RUN_INDEX_KEY.into(),
                revision,
                value: json!({"ids": ids}),
            });
        }
        state
            .store
            .commit_run_batch(&self.runs, &checkpoints)
            .await?;
        for candidate in &self.provenance {
            record_provenance_if_absent(state, candidate.clone()).await?;
        }
        if !self.runs.is_empty() {
            state.scheduler_notify.notify_one();
        }
        Ok(())
    }

    pub(super) async fn start(
        self,
        state: &AppState,
        record: SuperRunRecord,
    ) -> Result<SuperRunRecord, ServerError> {
        for _ in 0..5 {
            match self.commit(state, &record, 0).await {
                Ok(()) => return Ok(record),
                Err(ServerError::Persist(PersistError::StaleRevision)) => {
                    if let Some(existing) =
                        replay(state, &record.id, &record.request_digest).await?
                    {
                        return Ok(existing);
                    }
                }
                Err(err) => return Err(err),
            }
        }
        Err(ServerError::Conflict(
            "super run index changed concurrently; retry".into(),
        ))
    }
}

pub(super) async fn replay(
    state: &AppState,
    id: &str,
    digest: &Option<String>,
) -> Result<Option<SuperRunRecord>, ServerError> {
    let (revision, data) = state.store.settings(&super_run_key(id)).await?;
    if revision == 0 {
        return Ok(None);
    }
    let existing: SuperRunRecord = serde_json::from_value(data)?;
    if digest.is_none() || &existing.request_digest != digest {
        return Err(ServerError::Conflict(
            "idempotency key already used for another request".into(),
        ));
    }
    Ok(Some(existing))
}

pub(super) async fn receipt(
    state: &AppState,
    mut record: SuperRunRecord,
    wait: bool,
    timeout_secs: u64,
) -> Result<(StatusCode, Value), ServerError> {
    let deadline = Instant::now() + Duration::from_secs(timeout_secs);
    while wait && !terminal(&record.status) && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(120)).await;
        record = load_super_run(state, &record.id).await?;
    }
    let code = if terminal(&record.status) {
        StatusCode::OK
    } else {
        StatusCode::ACCEPTED
    };
    Ok((code, super_run_receipt(state, &record).await))
}

pub(crate) async fn on_task_finished(state: &AppState, task: &TaskRecord) {
    let Some(id) = task
        .context
        .as_ref()
        .and_then(|ctx| ctx.pointer("/attrs/super_run_id"))
        .and_then(Value::as_str)
    else {
        return;
    };
    if let Err(err) = reconcile(state, id, Some(&task.id), false).await {
        eprintln!("CueMesh could not reconcile super run: {err}");
    }
}

pub(crate) async fn load_super_run(
    state: &AppState,
    id: &str,
) -> Result<SuperRunRecord, ServerError> {
    reconcile(state, id, None, false).await
}

pub(crate) async fn cancel_super_run_internal(
    state: &AppState,
    id: &str,
) -> Result<Value, ServerError> {
    let record = reconcile(state, id, None, true).await?;
    Ok(super_run_receipt(state, &record).await)
}

async fn reconcile(
    state: &AppState,
    id: &str,
    completed_child: Option<&str>,
    cancel: bool,
) -> Result<SuperRunRecord, ServerError> {
    for _ in 0..5 {
        let (revision, data) = state.store.settings(&super_run_key(id)).await?;
        if revision == 0 {
            return Err(ServerError::NotFound(format!("super run '{id}'")));
        }
        let mut record: SuperRunRecord = serde_json::from_value(data)?;
        if terminal(&record.status)
            || completed_child.is_some_and(|child| !record.child_run_ids.iter().any(|c| c == child))
        {
            return Ok(record);
        }
        let hyra = record.effective_mode == "hyra";
        let mut tasks = Vec::new();
        for child in &record.child_run_ids {
            if hyra && Some(child) != record.child_run_ids.last() {
                continue;
            }
            let task =
                if cancel {
                    request_cancel(state, child).await?
                } else {
                    state.store.get_task(child).await?.ok_or_else(|| {
                        ServerError::NotFound(format!("super run child '{child}'"))
                    })?
                };
            if !terminal(&task.status) && !cancel {
                return Ok(record);
            }
            tasks.push(task);
        }
        let Some(last) = tasks.last() else {
            return Err(ServerError::Conflict(
                "super run has no admitted tasks".into(),
            ));
        };
        let failure = tasks.iter().find(|t| t.status == "failed");
        let cancelled = tasks.iter().any(|t| t.status == "cancelled");
        let mut next = Batch::default();
        if record.record_evidence && state.harness.kernel.is_enabled("evolution-engine") {
            for task in &tasks {
                record_outcome(state, &mut record, task).await?;
            }
        }
        let should_retry = hyra
            && !cancel
            && failure.is_some()
            && record.iterations < record.max_iterations
            && !last.needs_reconciliation()
            && last
                .last_error
                .as_deref()
                .is_none_or(|err| !err.starts_with(cuemesh_persist::GOAL_LIMIT_ERROR));
        record.updated_at = now();
        if should_retry {
            if let Err(err) = prepare_retry(state, &mut record, last, &mut next).await {
                record.status = "failed".into();
                record.error = Some(crate::redact_secrets(&err.to_string()));
                record.completed_at = Some(record.updated_at.clone());
            }
        } else {
            record.status = if cancelled || (cancel && failure.is_some()) {
                "cancelled"
            } else if failure.is_some() {
                "failed"
            } else {
                "completed"
            }
            .into();
            record.error = failure.and_then(|task| task.last_error.clone());
            record.completed_at = Some(record.updated_at.clone());
        }
        match next.commit(state, &record, revision).await {
            Ok(()) => return Ok(record),
            Err(ServerError::Persist(PersistError::StaleRevision)) => continue,
            Err(err) => return Err(err),
        }
    }
    Err(ServerError::Conflict(
        "super run changed concurrently; retry".into(),
    ))
}

async fn prepare_retry(
    state: &AppState,
    record: &mut SuperRunRecord,
    last: &TaskRecord,
    batch: &mut Batch,
) -> Result<(), ServerError> {
    let session = open_session_for_agent(state, &record.primary_agent_id).await?;
    let iteration = record.iterations + 1;
    let error = last.last_error.as_deref().unwrap_or("failed");
    let prompt = format!(
        "{}\n\n[Hyra retry {}/{}] Previous attempt failed ({}). Diagnose root cause and resolve cleanly.",
        record.goal, iteration, record.max_iterations, error
    );
    let options = options_for_skills(&record.skill_ids);
    let mut retry_context = last.context.clone();
    if let Some(ref mut ctx) = retry_context {
        crate::runtime_fallback::strip_transient_fields(ctx);
    }
    batch
        .push(
            state,
            record,
            &session,
            TurnRequest {
                content: &prompt,
                context: retry_context,
                options,
                source: &last.source,
                key: None,
                thread_id: None,
                max_attempts: 1,
                run_after: None,
                runtime_fallback: None,
            },
            0,
        )
        .await?;
    record.iterations = iteration;
    Ok(())
}

async fn record_outcome(
    state: &AppState,
    record: &mut SuperRunRecord,
    task: &TaskRecord,
) -> Result<(), ServerError> {
    if task.needs_reconciliation() {
        return Ok(());
    }
    let outcome = match task.status.as_str() {
        "completed" => RunOutcome::Succeeded,
        "failed" => RunOutcome::Failed,
        "cancelled" => RunOutcome::Cancelled,
        _ => return Ok(()),
    };
    // Derive stable evidence from persisted timestamps, including on a replay.
    let duration_ms = parse_timestamp_ms(&task.created_at)
        .zip(task.completed_at.as_deref().and_then(parse_timestamp_ms))
        .map(|(start, end)| end.saturating_sub(start).max(0) as u64)
        .unwrap_or(0);
    let evidence = ExecutionEvidence {
        run_id: task.id.clone(),
        agent_id: task.agent_id.clone(),
        mode: match record.effective_mode.as_str() {
            "hyra" => ExecutionMode::Hyra,
            "fanout" => ExecutionMode::Fanout,
            _ => ExecutionMode::Fast,
        },
        intent_tag: record.intent_tag.clone(),
        skill_ids: record.skill_ids.clone(),
        outcome,
        failure_class: (outcome == RunOutcome::Failed).then_some(FailureClass::ToolError),
        duration_ms,
        iterations: record.iterations,
        tool_calls: 0,
        verified: true,
    };
    evolution_engine::record_evidence_internal(state, evidence.clone()).await?;
    record.evidence_recorded = true;
    if outcome == RunOutcome::Failed && state.harness.auto_ingest_curriculum() {
        let ids = evolution_engine::ingest_curriculum_from_evidence(state, &[evidence]).await?;
        for id in ids {
            if !record.curriculum_case_ids.contains(&id) {
                record.curriculum_case_ids.push(id);
            }
        }
    }
    Ok(())
}
