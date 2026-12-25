use super::*;
use cuemesh_persist::{Bot, BotConfig, BotSchedule, ScheduleConfig};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Update<T> {
    revision: i64,
    config: T,
}

fn invalid(message: &str) -> ServerError {
    ServerError::InvalidRequest(message.into())
}

fn validate_id(id: &str) -> Result<(), ServerError> {
    if id.is_empty()
        || id.len() > 64
        || !id
            .bytes()
            .all(|value| value.is_ascii_alphanumeric() || matches!(value, b'-' | b'_'))
    {
        return Err(invalid(
            "Bot and schedule IDs must be 1 to 64 letters, digits, hyphens or underscores",
        ));
    }
    Ok(())
}

pub(super) fn workflow_request(config: &BotConfig) -> workflows::StartRequest {
    workflows::StartRequest {
        instance_id: config.instance_id.clone(),
        input: config.input.clone(),
    }
}

pub(super) async fn list(State(state): State<AppState>) -> Result<Json<Value>, ServerError> {
    Ok(Json(json!({"bots": state.store.bots().await?})))
}

pub(super) async fn get(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<Bot>, ServerError> {
    Ok(Json(state.store.bot(&id).await?))
}

pub(super) async fn save(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(body): Json<Update<BotConfig>>,
) -> Result<Json<Bot>, ServerError> {
    validate_id(&id)?;
    identifier(&body.config.name, "bot name")?;
    let mut config = body.config;
    let primary_directory = custom_agents::for_agent(&state, &config.agent_id).await?;
    primary_directory.agent(&config.agent_id)?;
    if let Some(runtimes) = &config.runtime_fallback {
        let directory = custom_agents::directory(&state).await?;
        let normalized = runtime_fallback::FallbackPolicy {
            runtimes: runtimes.clone(),
        }
        .normalized_for(directory.team(), &config.agent_id)?;
        config.runtime_fallback = (!normalized.runtimes.is_empty()).then_some(normalized.runtimes);
    }
    let workflow = workflows::find(&state, &config.workflow_id)?;
    workflows::validate(&state, workflow).await?;
    workflows::validate_input(&workflow_request(&config))?;
    let bot = state
        .store
        .save_bot(&Bot {
            id,
            revision: body.revision,
            config,
        })
        .await?;
    state.scheduler_notify.notify_one();
    Ok(Json(bot))
}

pub(super) async fn start(
    State(state): State<AppState>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Result<(StatusCode, Json<Value>), ServerError> {
    let bot = state.store.bot(&id).await?;
    // A paused bot can be tested manually with its saved configuration.
    workflows::submit(
        &state,
        &bot.config.workflow_id,
        workflow_request(&bot.config),
        request_key(&headers)?,
        Some(&bot),
    )
    .await
}

pub(super) async fn schedules(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ServerError> {
    state.store.bot(&id).await?;
    Ok(Json(
        json!({"schedules": state.store.bot_schedules(&id).await?}),
    ))
}

pub(super) async fn save_schedule(
    State(state): State<AppState>,
    Path((bot_id, id)): Path<(String, String)>,
    Json(body): Json<Update<ScheduleConfig>>,
) -> Result<Json<BotSchedule>, ServerError> {
    validate_id(&id)?;
    let config = body.config;
    let next_run_at_unix = config.first_run(chrono::Utc::now().timestamp()).ok_or_else(|| {
        invalid("Use a Unix start and interval of 5 to 31536000 seconds, or a calendar with an IANA timezone, local time and ISO weekdays 1 to 7")
    })?;
    let schedule = state
        .store
        .save_bot_schedule(&BotSchedule {
            id,
            bot_id,
            revision: body.revision,
            next_run_at_unix,
            config,
            last_run_id: None,
            last_error: None,
        })
        .await?;
    state.scheduler_notify.notify_one();
    Ok(Json(schedule))
}

pub(super) async fn dispatch_due(state: &AppState, at: i64) -> Result<(), ServerError> {
    for (bot, schedule) in state.store.due_bot_schedules(at).await? {
        let next = schedule
            .config
            .next_run_after(at, schedule.next_run_at_unix)
            .ok_or_else(|| invalid("Saved schedule has no next occurrence"))?;
        let task = match workflows::find(state, &bot.config.workflow_id) {
            Ok(workflow) => Ok(workflows::make_task(
                format!("team_{}", Uuid::new_v4().simple()),
                workflow,
                &workflow_request(&bot.config),
                Some(&bot),
                Some(&schedule.id),
            )),
            Err(error) => Err(redact_secrets(&error.to_string())),
        };
        state
            .store
            .dispatch_bot_schedule(&bot, &schedule, next, task.as_ref().map_err(String::as_str))
            .await?;
    }
    Ok(())
}
