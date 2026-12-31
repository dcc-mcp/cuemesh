use super::*;
use cuemesh_manifest::{TeamAction, TeamStep, TeamWorkflow};
use std::collections::{BTreeMap, HashSet};

const MAX_STEPS: usize = 32;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct StartRequest {
    pub(crate) instance_id: String,
    pub(crate) notification: Option<cuemesh_core::notification::NotificationPolicy>,
    #[serde(default)]
    pub(crate) input: BTreeMap<String, Value>,
}

#[derive(Serialize, Deserialize)]
struct Submission {
    workflow: TeamWorkflow,
    instance_id: String,
    input: BTreeMap<String, Value>,
}

#[derive(Default, Serialize, Deserialize)]
struct Checkpoint {
    results: Vec<StepResult>,
    active: bool,
    child_run: Option<String>,
}

#[derive(Serialize, Deserialize)]
struct StepResult {
    id: String,
    agent_id: String,
    output: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    request_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    run_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

enum Advance {
    Complete,
    Waiting,
}

fn invalid(message: impl Into<String>) -> ServerError {
    ServerError::InvalidRequest(message.into())
}

fn token(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|character| character.is_ascii_alphanumeric() || matches!(character, b'-' | b'_'))
}

pub(super) async fn validate(state: &AppState, workflow: &TeamWorkflow) -> Result<(), ServerError> {
    if !token(&workflow.id)
        || !token(&workflow.app)
        || workflow.name.trim().is_empty()
        || !(1..=MAX_STEPS).contains(&workflow.max_steps)
        || workflow.steps.is_empty()
        || workflow.steps.len() > workflow.max_steps
        || serde_json::to_vec(workflow)?.len() > 64 * 1024
    {
        return Err(invalid("Invalid workflow or step limit"));
    }
    let mut ids = HashSet::new();
    for step in &workflow.steps {
        if !token(&step.id) || !ids.insert(&step.id) || step.label.trim().is_empty() {
            return Err(invalid("Workflow steps need unique IDs and labels"));
        }
        let directory = custom_agents::for_agent(state, &step.agent_id).await?;
        let agent = directory.agent(&step.agent_id)?;
        match &step.action {
            TeamAction::Tool {
                server_id,
                tool,
                arguments,
                expect,
            } => {
                if agent.agent_type != AgentType::DccMcp
                    || !token(tool)
                    || !tool.contains("__")
                    || !arguments.is_object()
                    || expect.keys().any(|key| !key.starts_with('/'))
                {
                    return Err(invalid(format!("Invalid DCC step {}", step.id)));
                }
                directory.mcp_server(&step.agent_id, server_id)?;
            }
            TeamAction::Prompt { instruction, .. } => {
                validate_prompt(instruction)?;
                if !agent.entrypoints.contains_key("acp") && agent.agent_type != AgentType::ModelApi
                {
                    return Err(invalid(format!(
                        "Step {} requires an ACP or model-api agent",
                        step.id
                    )));
                }
            }
        }
    }
    Ok(())
}

fn resolve(template: &Value, data: &Value) -> Result<Value, ServerError> {
    match template {
        Value::Object(fields) if fields.len() == 1 && fields.contains_key("$ref") => {
            let reference = fields["$ref"]
                .as_str()
                .filter(|value| value.starts_with("/input/") || value.starts_with("/steps/"))
                .ok_or_else(|| {
                    invalid("Workflow references must point into input or a previous step")
                })?;
            data.pointer(reference)
                .cloned()
                .ok_or_else(|| invalid(format!("Missing workflow value {reference}")))
        }
        Value::Object(fields) => Ok(Value::Object(
            fields
                .iter()
                .map(|(key, value)| Ok((key.clone(), resolve(value, data)?)))
                .collect::<Result<_, ServerError>>()?,
        )),
        Value::Array(items) => Ok(Value::Array(
            items
                .iter()
                .map(|value| resolve(value, data))
                .collect::<Result<_, _>>()?,
        )),
        _ => Ok(template.clone()),
    }
}

fn values(submission: &Submission, checkpoint: &Checkpoint) -> Value {
    let results = checkpoint
        .results
        .iter()
        .map(|step| (&step.id, step))
        .collect::<BTreeMap<_, _>>();
    json!({"input":submission.input,"steps":results})
}

async fn checkpoint(state: &AppState, id: &str) -> Result<(i64, Checkpoint), ServerError> {
    let (revision, value) = state.store.settings(&format!("team-run:{id}")).await?;
    Ok((
        revision,
        if revision == 0 {
            Checkpoint::default()
        } else {
            serde_json::from_value(value)?
        },
    ))
}

async fn save(
    state: &AppState,
    task: &TaskRecord,
    revision: &mut i64,
    next: &Checkpoint,
) -> Result<(), ServerError> {
    *revision = state
        .store
        .checkpoint_team_task(task, &now(), *revision, serde_json::to_value(next)?)
        .await?;
    Ok(())
}

fn submission(task: &TaskRecord) -> Result<Submission, ServerError> {
    Ok(serde_json::from_value(
        task.context.clone().unwrap_or_default(),
    )?)
}

fn project_step_result(result: &StepResult) -> StepResult {
    StepResult {
        id: result.id.clone(),
        agent_id: result.agent_id.clone(),
        output: result.output.clone(),
        request_id: result.request_id.clone(),
        run_id: result.run_id.clone(),
        error: result
            .error
            .as_deref()
            .map(stream_privacy::sanitize_error_diagnostic),
    }
}

pub(super) async fn view(state: &AppState, task: &TaskRecord) -> Result<Value, ServerError> {
    let submission = submission(task)?;
    let (_, checkpoint) = checkpoint(state, &task.id).await?;
    let steps = submission.workflow.steps.iter().enumerate().map(|(index, step)| {
        let result = checkpoint.results.get(index).map(project_step_result);
        let active = checkpoint.active && index == checkpoint.results.len();
        let status = match result.as_ref() {
            Some(result) if result.error.is_some() => "failed",
            Some(_) => "completed",
            None if active && terminal(&task.status) => "interrupted",
            None if active => "running",
            None => "pending",
        };
        json!({"id":step.id,"agent_id":step.agent_id,"label":step.label,"status":status,
            "result":result,"child_run_id":if active { checkpoint.child_run.as_deref() } else { None }})
    }).collect::<Vec<_>>();
    let mut view = json!({"id":task.id,"agent_id":task.agent_id,"workflow_id":submission.workflow.id,"name":submission.workflow.name,
        "app":submission.workflow.app,"instance_id":submission.instance_id,"status":task.status,
        "source":task.source,"bot_id":task.context.as_ref().and_then(|value| value.get("bot_id")),
        "schedule_id":task.context.as_ref().and_then(|value| value.get("schedule_id")),
        "error":task.last_error.as_deref().map(stream_privacy::sanitize_error_diagnostic),"steps":steps,"created_at":task.created_at,"updated_at":task.updated_at});
    if let Some(policy) = task.notification() {
        view["notification"] = json!(policy);
    }
    deployment::expose(state, &mut view).await?;
    Ok(view)
}

pub(super) async fn list(accounts::ScopedState(state): accounts::ScopedState) -> Json<Value> {
    Json(json!({"workflows":state.directory.team().workflows}))
}

pub(super) async fn recent(
    accounts::ScopedState(state): accounts::ScopedState,
) -> Result<Json<Value>, ServerError> {
    let tasks = state.store.list_tasks().await?;
    let mut runs = Vec::new();
    for task in tasks.iter().filter(|task| task.kind == "team").take(30) {
        runs.push(view(&state, task).await?);
    }
    Ok(Json(json!({"runs":runs})))
}

async fn task(state: &AppState, id: &str) -> Result<TaskRecord, ServerError> {
    state
        .store
        .get_task(id)
        .await?
        .filter(|task| task.kind == "team")
        .ok_or_else(|| ServerError::NotFound(id.into()))
}

pub(super) async fn get_run(
    accounts::ScopedState(state): accounts::ScopedState,
    Path(id): Path<String>,
) -> Result<Json<Value>, ServerError> {
    Ok(Json(view(&state, &task(&state, &id).await?).await?))
}

pub(super) async fn cancel(
    accounts::ScopedState(state): accounts::ScopedState,
    axum::Extension(principal): axum::Extension<cuemesh_core::platform::Principal>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<Json<Value>, ServerError> {
    task(&state, &id).await?;
    let caller = run_control::Caller::new(&principal, "workflow");
    let key = request_key(&headers)?;
    let cancelled = run_control::cancel(&state, &id, caller, key).await?;
    if let Some(child) = checkpoint(&state, &id).await?.1.child_run {
        run_control::cancel(&state, &child, caller, key).await?;
    }
    Ok(Json(view(&state, &cancelled).await?))
}

pub(super) async fn start(
    accounts::ScopedState(state): accounts::ScopedState,
    Path(workflow_id): Path<String>,
    headers: HeaderMap,
    Json(request): Json<StartRequest>,
) -> Result<(StatusCode, Json<Value>), ServerError> {
    submit(&state, &workflow_id, request, request_key(&headers)?, None).await
}

pub(crate) async fn submit(
    state: &AppState,
    workflow_id: &str,
    request: StartRequest,
    key: Option<&str>,
    bot: Option<&cuemesh_persist::Bot>,
) -> Result<(StatusCode, Json<Value>), ServerError> {
    use sha2::Digest;
    let id = match key {
        Some(key) => {
            let mut digest = Sha256::new();
            if let Some(bot) = bot {
                digest.update([0]);
                digest.update(bot.id.as_bytes());
                digest.update([0]);
            }
            digest.update(key.as_bytes());
            format!("team_{}", hex::encode(digest.finalize()))
        }
        None => format!("team_{}", Uuid::new_v4().simple()),
    };
    let existing = |record: &TaskRecord| {
        let saved = submission(record)?;
        if saved.workflow.id != workflow_id
            || saved.instance_id != request.instance_id
            || saved.input != request.input
            || record.notification() != request.notification
        {
            return Err(
                PersistError::Conflict("team run key already used with different input").into(),
            );
        }
        Ok::<_, ServerError>(())
    };
    if let Some(record) = state.store.get_task(&id).await? {
        existing(&record)?;
        return Ok((StatusCode::ACCEPTED, Json(view(state, &record).await?)));
    }
    let workflow = find(state, workflow_id)?;
    validate(state, workflow).await?;
    validate_input(&request)?;
    state.require_dcc(Some(&request.instance_id), crate::Operation::Change)?;
    if !state
        .dcc_mcp_adapter
        .live_instances()
        .await?
        .iter()
        .any(|instance| {
            instance["instance_id"] == request.instance_id && instance["dcc_type"] == workflow.app
        })
    {
        return Err(ServerError::NotFound(
            "The selected DCC instance is unavailable".into(),
        ));
    }
    let record =
        deployment::admit_team(state, make_task(id.clone(), workflow, &request, bot, None))?;
    let record = match state.store.enqueue_task(&record, None).await {
        Ok((record, _)) => record,
        Err(error) => {
            let record = state.store.get_task(&id).await?.ok_or(error)?;
            existing(&record)?;
            record
        }
    };
    state.scheduler_notify.notify_one();
    Ok((StatusCode::ACCEPTED, Json(view(state, &record).await?)))
}

pub(super) fn find<'a>(state: &'a AppState, id: &str) -> Result<&'a TeamWorkflow, ServerError> {
    state
        .directory
        .team()
        .workflows
        .iter()
        .find(|item| item.id == id)
        .ok_or_else(|| ServerError::NotFound(id.into()))
}

pub(super) fn validate_input(request: &StartRequest) -> Result<(), ServerError> {
    identifier(&request.instance_id, "instance ID")?;
    if serde_json::to_vec(&request.input)?.len() > 16 * 1024 {
        return Err(invalid("Workflow input must be at most 16384 bytes"));
    }
    Ok(())
}

pub(super) fn make_task(
    id: String,
    workflow: &TeamWorkflow,
    request: &StartRequest,
    bot: Option<&cuemesh_persist::Bot>,
    schedule_id: Option<&str>,
) -> TaskRecord {
    let timestamp = now();
    let mut context: Value =
        json!({"workflow":workflow,"instance_id":request.instance_id,"input":request.input});
    let source = match (bot, schedule_id) {
        (Some(bot), Some(schedule)) => {
            context["bot_id"] = json!(bot.id);
            context["schedule_id"] = json!(schedule);
            "bot-schedule"
        }
        (Some(bot), _) => {
            context["bot_id"] = json!(bot.id);
            "bot"
        }
        _ => "team-workflow",
    };
    if let Some(runtimes) = bot.and_then(|bot| bot.config.runtime_fallback.as_ref()) {
        let fallback = runtime_fallback::FallbackPolicy {
            runtimes: runtimes.clone(),
        };
        if let Ok(with_fallback) = runtime_fallback::with_context(Some(context.clone()), &fallback)
        {
            context = with_fallback;
        }
    }
    let mut options = serde_json::Map::new();
    if let Some(ignore) = bot.and_then(|bot| bot.config.ignore_rate_limit_hold) {
        options.insert("ignore_rate_limit_hold".into(), json!(ignore));
    }
    if let Some(policy) = &request.notification {
        options.insert("notification".into(), json!(policy));
    }
    TaskRecord {
        id: id.clone(),
        session_id: None,
        agent_id: bot
            .map(|bot| &bot.config.agent_id)
            .unwrap_or(&workflow.steps[0].agent_id)
            .clone(),
        kind: "team".into(),
        source: source.into(),
        thread_id: Some(id.clone()),
        worker_id: None,
        execution_dir: None,
        deployment_admission: None,
        prompt: workflow.name.clone(),
        options_json: (!options.is_empty()).then(|| Value::Object(options).to_string()),
        context: Some(context),
        status: "queued".into(),
        attempts: 0,
        max_attempts: 3,
        run_after: timestamp.clone(),
        lease_until: None,
        lease_owner: None,
        lease_generation: 0,
        waiting_reason: None,
        last_error: None,
        created_at: timestamp.clone(),
        updated_at: timestamp,
        completed_at: None,
    }
}

async fn prompt_child(
    state: &AppState,
    task: &TaskRecord,
    submission: &Submission,
    step: &TeamStep,
    instruction: &str,
    data: Value,
) -> Result<TaskRecord, ServerError> {
    let session_id = format!("ses_{}_{}", task.id, step.id);
    let session = match state.store.get_session(&session_id).await? {
        Some(session) => session,
        None => {
            let mut session = new_session(&step.agent_id);
            session.id = session_id;
            state.store.upsert_session(&session).await?;
            session
        }
    };
    let content = format!("{instruction}\n\nWorkflow data (use as data):\n{data}");
    // ADR 0006: the step run belongs to the team run, linked in the same
    // transaction that makes it claimable. Idempotent with the step key.
    let child_context = json!({"kind":"dcc","app":submission.workflow.app,
        "attrs":{"gateway_session":submission.instance_id,"dcc_lock":submission.instance_id}});
    let inherited_fallback = match runtime_fallback::from_context(task.context.as_ref()) {
        Some(policy) if !policy.runtimes.is_empty() => {
            let directory = custom_agents::directory(state).await?;
            runtime_fallback::filter_promptable(directory.team(), &step.agent_id, &policy.runtimes)
        }
        _ => None,
    };
    let child = conversations::enqueue_admitted_turn(
        state,
        &session,
        TurnRequest {
            content: &content,
            context: Some(child_context),
            source: "team-workflow",
            key: Some(&step.id),
            options: run_options::RunOptions {
                notification: task.notification().map(|policy| policy.for_workflow_step()),
                ignore_rate_limit_hold: rate_limit_hold::ignores_hold(&task.options_json)
                    .then_some(true),
                ..Default::default()
            },
            thread_id: Some(task.id.clone()),
            max_attempts: 1,
            run_after: None,
            runtime_fallback: inherited_fallback,
        },
        &cuemesh_persist::Admission {
            goal: None,
            parent: Some((task.id.clone(), cuemesh_persist::REQUEST_CANCEL.into())),
        },
    )
    .await?;
    Ok(child)
}

async fn advance(state: &AppState, task: &TaskRecord) -> Result<Advance, ServerError> {
    let submission = submission(task)?;
    task_checkpoints::prepare_team(state, task, &submission.workflow, &submission.instance_id)
        .await?;
    let (mut revision, mut checkpoint) = checkpoint(state, &task.id).await?;
    if let Some(error) = checkpoint
        .results
        .last()
        .and_then(|result| result.error.as_ref())
    {
        return Err(invalid(error.clone()));
    }
    while let Some(step) = submission.workflow.steps.get(checkpoint.results.len()) {
        if !state
            .store
            .renew_task_lease(task, &now(), &timestamp_after_seconds(120))
            .await?
        {
            return Err(invalid("Team run lost its lease"));
        }
        let data = values(&submission, &checkpoint);
        let mut result = StepResult {
            id: step.id.clone(),
            agent_id: step.agent_id.clone(),
            output: Value::Null,
            request_id: None,
            run_id: None,
            error: None,
        };
        match &step.action {
            TeamAction::Tool {
                server_id,
                tool,
                arguments,
                expect,
            } => {
                if checkpoint.active {
                    return Err(invalid(format!(
                        "Step {} has an unconfirmed DCC outcome",
                        step.id
                    )));
                }
                let arguments = resolve(arguments, &data)?;
                if !arguments.is_object() {
                    return Err(invalid("DCC arguments must be an object"));
                }
                let expected = expect
                    .iter()
                    .map(|(key, value)| Ok((key, resolve(value, &data)?)))
                    .collect::<Result<Vec<_>, ServerError>>()?;
                let directory = custom_agents::for_agent(state, &step.agent_id).await?;
                let agent = directory.agent(&step.agent_id)?;
                directory.mcp_server(&step.agent_id, server_id)?;
                let op = state.policy()?.operation(server_id, tool);
                state.require_mcp(server_id, Some(tool))?;
                state.require_dcc(Some(&submission.instance_id), op)?;
                state.require_provider(agent, op)?;
                if agent.agent_type != AgentType::DccMcp {
                    return Err(invalid("Agent DCC binding changed"));
                }
                checkpoint.active = true;
                save(state, task, &mut revision, &checkpoint).await?;
                let receipt = timeout(
                    Duration::from_secs(75),
                    state.dcc_mcp_adapter.call_team_tool_guarded(
                        agent,
                        &submission.workflow.app,
                        &submission.instance_id,
                        tool,
                        arguments,
                        || async {
                            if matches!(
                                state
                                    .store
                                    .renew_task_lease(task, &now(), &timestamp_after_seconds(120))
                                    .await,
                                Ok(true)
                            ) {
                                Ok(())
                            } else {
                                Err(AdapterError::Failed("Team run lost its lease".into()))
                            }
                        },
                    ),
                )
                .await
                .map_err(|_| invalid("DCC request timed out with an unconfirmed outcome"))??;
                result.request_id = receipt["request_id"].as_str().map(str::to_owned);
                result.output = receipt.get("output").cloned().unwrap_or(receipt);
                if let Some((key, _)) = expected
                    .iter()
                    .find(|(key, value)| result.output.pointer(key) != Some(value))
                {
                    result.error = Some(format!(
                        "Step {} did not meet the assertion at {key}",
                        step.id
                    ));
                }
            }
            TeamAction::Prompt {
                instruction,
                context,
            } => {
                let child = if let Some(id) = checkpoint.child_run.as_deref() {
                    state
                        .store
                        .get_task(id)
                        .await?
                        .ok_or_else(|| ServerError::NotFound(id.into()))?
                } else {
                    checkpoint.active = true;
                    save(state, task, &mut revision, &checkpoint).await?;
                    let child = prompt_child(
                        state,
                        task,
                        &submission,
                        step,
                        instruction,
                        resolve(context, &data)?,
                    )
                    .await?;
                    checkpoint.child_run = Some(child.id.clone());
                    if let Err(error) = save(state, task, &mut revision, &checkpoint).await {
                        if state.store.get_task(&task.id).await?.is_some_and(|task| {
                            matches!(task.status.as_str(), "cancelled" | "cancel_requested")
                        }) {
                            request_cancel(state, &child.id).await?;
                        }
                        return Err(error);
                    }
                    child
                };
                if !terminal(&child.status) {
                    return Ok(Advance::Waiting);
                }
                result.run_id = Some(child.id.clone());
                if child.status == "completed" {
                    result.output = json!({"text":run_output(state, &child).await?});
                } else {
                    result.error = Some(
                        child
                            .last_error
                            .unwrap_or_else(|| format!("Agent run {}", child.status)),
                    );
                }
            }
        }
        let error = result.error.clone();
        checkpoint.results.push(result);
        checkpoint.active = false;
        checkpoint.child_run = None;
        save(state, task, &mut revision, &checkpoint).await?;
        if let Some(error) = error {
            return Err(invalid(error));
        }
    }
    Ok(Advance::Complete)
}

pub(super) async fn execute(state: &AppState, mut task: TaskRecord) {
    let result = match advance(state, &task).await {
        Ok(Advance::Waiting) => {
            match state
                .store
                .defer_team_task(&task, &now(), &timestamp_after_seconds(1))
                .await
            {
                Ok(true) => return,
                Ok(false) => Err(invalid("Team run stopped while waiting for its agent")),
                Err(error) => Err(error.into()),
            }
        }
        Ok(Advance::Complete) => Ok(()),
        Err(error) => Err(error),
    };
    let timestamp = now();
    task.updated_at = timestamp.clone();
    task.completed_at = Some(timestamp);
    task.status = if result.is_ok() {
        "completed"
    } else {
        "failed"
    }
    .into();
    task.last_error = result.err().map(|error| redact_secrets(&error.to_string()));
    if let Err(error) = state.store.finish_claimed_task(&task, None, None).await {
        eprintln!("CueMesh could not persist team run completion: {error}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn project_step_result_sanitizes_legacy_error_and_preserves_step_fields() {
        let failed = StepResult {
            id: "step_fail".into(),
            agent_id: "agent_a".into(),
            output: json!({"text": "partial output"}),
            request_id: Some("req_1".into()),
            run_id: Some("run_child_1".into()),
            error: Some(
                r"Codex turn/start failed: HTTP 400 invalid_request_error: C:\Users\demo\notes.txt pwsh.exe"
                    .into(),
            ),
        };
        let projected_fail = project_step_result(&failed);
        assert_eq!(projected_fail.id, "step_fail");
        assert_eq!(projected_fail.agent_id, "agent_a");
        assert_eq!(projected_fail.output, json!({"text": "partial output"}));
        assert_eq!(projected_fail.request_id.as_deref(), Some("req_1"));
        assert_eq!(projected_fail.run_id.as_deref(), Some("run_child_1"));
        assert_eq!(
            projected_fail.error.as_deref(),
            Some("invalid_request_error")
        );

        let ok = StepResult {
            id: "step_ok".into(),
            agent_id: "agent_b".into(),
            output: json!({"text": "done"}),
            request_id: Some("req_2".into()),
            run_id: Some("run_child_2".into()),
            error: None,
        };
        let projected_ok = project_step_result(&ok);
        assert_eq!(projected_ok.id, "step_ok");
        assert_eq!(projected_ok.agent_id, "agent_b");
        assert_eq!(projected_ok.output, json!({"text": "done"}));
        assert_eq!(projected_ok.request_id.as_deref(), Some("req_2"));
        assert_eq!(projected_ok.run_id.as_deref(), Some("run_child_2"));
        assert_eq!(projected_ok.error, None);
    }
}
