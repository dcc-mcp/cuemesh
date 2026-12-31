use super::lanes::ensure_personal_session;
use super::scheduler::{dispatch_autonomy_task_inner, dispatch_proactive_pulse_inner, Pulse};
use super::types::*;
use super::workspace::*;
use crate::{
    custom_agents, enqueue_turn, now, runtime_fallback, ServerError, TurnRequest,
};
use axum::extract::Path;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use cuemesh_core::notification::NotificationPolicy;
use serde::Deserialize;
use serde_json::{json, Value};
use std::fs;
use uuid::Uuid;

pub(crate) async fn list_personal_schedules(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    Path(agent_id): Path<String>,
) -> Result<Json<Value>, ServerError> {
    let root = workspace_root(&state, &agent_id);
    ensure_workspace_dirs(&root)?;
    Ok(Json(json!({ "schedules": load_schedules(&root) })))
}

#[derive(Debug)]
pub(crate) enum ScheduleApiError {
    Server(ServerError),
    RevisionConflict { message: String, revision: u64 },
}

impl From<ServerError> for ScheduleApiError {
    fn from(err: ServerError) -> Self {
        Self::Server(err)
    }
}

impl IntoResponse for ScheduleApiError {
    fn into_response(self) -> Response {
        match self {
            Self::Server(err) => err.into_response(),
            Self::RevisionConflict { message, revision } => (
                StatusCode::CONFLICT,
                Json(json!({ "error": message, "revision": revision })),
            )
                .into_response(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct SavePersonalScheduleRequest {
    id: Option<String>,
    /// Optional optimistic-concurrency guard. When provided, updates must match
    /// the stored `revision` and creates must pass `0`; otherwise HTTP 409 is
    /// returned with the current `revision`.
    #[serde(default)]
    expected_revision: Option<u64>,
    #[serde(default, deserialize_with = "deserialize_optional_value")]
    notification: Option<Option<NotificationPolicy>>,
    name: String,
    schedule_expr: String,
    prompt: String,
    target_dcc: Option<String>,
    /// Outer `None` means the field was omitted (preserve an existing timezone);
    /// `Some(None)` clears it back to host-local time.
    #[serde(default, deserialize_with = "deserialize_optional_value")]
    timezone: Option<Option<String>>,
    #[serde(default, alias = "ignoreRateLimitHold")]
    ignore_rate_limit_hold: Option<bool>,
    /// Outer `None` preserves an existing fallback policy on update; `Some(None)`
    /// or an empty list clears it.
    #[serde(
        default,
        deserialize_with = "crate::runtime_fallback::deserialize_tri_state_policy"
    )]
    runtime_fallback: Option<Option<runtime_fallback::FallbackPolicy>>,
    #[serde(default = "default_true")]
    enabled: bool,
}

// Distinguish omitted fields (preserve on edit) from an explicit null (clear).
fn deserialize_optional_value<'de, D, T>(deserializer: D) -> Result<Option<Option<T>>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::<T>::deserialize(deserializer).map(Some)
}

pub(crate) async fn save_personal_schedule(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    Path(agent_id): Path<String>,
    Json(req): Json<SavePersonalScheduleRequest>,
) -> Result<Json<Value>, ScheduleApiError> {
    if !crate::automation_mcp::valid_cron(req.schedule_expr.trim()) {
        return Err(ServerError::InvalidRequest(
            "schedule_expr must be a valid 5-field cron expression".into(),
        )
        .into());
    }
    let mut timezone = parse_schedule_timezone(req.timezone.as_ref().and_then(|tz| tz.as_deref()))?;
    let mut normalized_fallback: Option<Option<Vec<String>>> = match &req.runtime_fallback {
        Some(Some(policy)) => {
            let directory = custom_agents::directory(&state).await?;
            let normalized = policy.normalized_for(directory.team(), &agent_id)?;
            Some((!normalized.runtimes.is_empty()).then_some(normalized.runtimes))
        }
        Some(None) => Some(None),
        None => None,
    };
    let root = workspace_root(&state, &agent_id);
    let _guard = schedules_lock().lock().await;
    ensure_workspace_dirs(&root)?;
    let mut items = load_schedules(&root);
    let id = req
        .id
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| format!("sched_{}", Uuid::new_v4().simple()));
    if let Some(existing) = items.iter_mut().find(|s| s.id == id) {
        if let Some(expected) = req.expected_revision {
            if expected != existing.revision {
                return Err(ScheduleApiError::RevisionConflict {
                    message: format!(
                        "schedule '{id}' revision mismatch: expected {expected}, current {}",
                        existing.revision
                    ),
                    revision: existing.revision,
                });
            }
        }
        let mut config_changed = false;
        let next_name = req.name.trim().to_string();
        if existing.name != next_name {
            existing.name = next_name;
            config_changed = true;
        }
        let next_expr = req.schedule_expr.trim().to_string();
        let expr_changed = existing.schedule_expr != next_expr;
        if expr_changed {
            existing.schedule_expr = next_expr;
            config_changed = true;
        }
        let next_prompt = req.prompt.trim().to_string();
        if existing.prompt != next_prompt {
            existing.prompt = next_prompt;
            config_changed = true;
        }
        if existing.target_dcc != req.target_dcc {
            existing.target_dcc = req.target_dcc;
            config_changed = true;
        }
        let timezone_changed = if req.timezone.is_some() {
            let tz = timezone.take();
            if existing.timezone != tz {
                existing.timezone = tz;
                true
            } else {
                false
            }
        } else {
            false
        };
        if timezone_changed {
            config_changed = true;
        }
        if expr_changed || timezone_changed {
            // The previous minute key was computed under a different schedule.
            existing.last_minute_key = None;
        }
        if req.ignore_rate_limit_hold.is_some()
            && existing.ignore_rate_limit_hold != req.ignore_rate_limit_hold
        {
            existing.ignore_rate_limit_hold = req.ignore_rate_limit_hold;
            config_changed = true;
        }
        if let Some(policy) = req.notification {
            if existing.notification != policy {
                existing.notification = policy;
                config_changed = true;
            }
        }
        if let Some(updated_fallback) = normalized_fallback.take() {
            if existing.runtime_fallback != updated_fallback {
                existing.runtime_fallback = updated_fallback;
                config_changed = true;
            }
        }
        if existing.enabled != req.enabled {
            existing.enabled = req.enabled;
            config_changed = true;
        }
        if config_changed {
            existing.revision = existing.revision.saturating_add(1);
        }
    } else {
        if let Some(expected) = req.expected_revision {
            if expected != 0 {
                return Err(ScheduleApiError::RevisionConflict {
                    message: format!(
                        "schedule '{id}' does not exist: expected revision {expected}, current 0"
                    ),
                    revision: 0,
                });
            }
        }
        items.insert(
            0,
            PersonalScheduleItem {
                id: id.clone(),
                notification: req.notification.flatten(),
                name: req.name.trim().to_string(),
                schedule_expr: req.schedule_expr.trim().to_string(),
                prompt: req.prompt.trim().to_string(),
                target_dcc: req.target_dcc,
                timezone,
                ignore_rate_limit_hold: req.ignore_rate_limit_hold,
                runtime_fallback: normalized_fallback.flatten(),
                enabled: req.enabled,
                revision: 1,
                created_at: now(),
                last_run_at: None,
                last_run_id: None,
                last_minute_key: None,
                run_count: 0,
            },
        );
    }
    save_schedules(&root, &items)?;
    state.scheduler_notify.notify_one();
    append_trace_event(
        &root,
        "scheduler",
        "schedule.saved",
        &format!(
            "Saved native CueMesh schedule '{}' ({})",
            req.name, req.schedule_expr
        ),
        json!({ "id": id, "schedule_expr": req.schedule_expr }),
    );
    Ok(Json(json!({ "ok": true, "schedules": items })))
}

#[derive(Debug, Clone, Default, Deserialize)]
pub(crate) struct RunPersonalScheduleRequest {
    #[serde(default)]
    pub(crate) expected_revision: Option<u64>,
}

pub(crate) async fn run_personal_schedule_now(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    Path((agent_id, sched_id)): Path<(String, String)>,
    body: Option<Json<RunPersonalScheduleRequest>>,
) -> Result<Json<Value>, ScheduleApiError> {
    let expected_revision = body.and_then(|b| b.0.expected_revision);
    let root = workspace_root(&state, &agent_id);
    let _guard = schedules_lock().lock().await;
    let mut items = load_schedules(&root);
    let Some(sched) = items.iter_mut().find(|s| s.id == sched_id) else {
        return Err(ServerError::NotFound(sched_id).into());
    };
    if let Some(expected) = expected_revision {
        if expected != sched.revision {
            return Err(ScheduleApiError::RevisionConflict {
                message: format!(
                    "schedule '{sched_id}' revision mismatch: expected {expected}, current {}",
                    sched.revision
                ),
                revision: sched.revision,
            });
        }
    }
    let session = ensure_personal_session(&state, &agent_id).await?;
    let prompt = format!(
        "[Scheduled Task · {} ({})]\n{}",
        sched.name, sched.schedule_expr, sched.prompt
    );
    let fallback = match sched.runtime_fallback.as_ref() {
        Some(runtimes) if !runtimes.is_empty() => {
            let directory = custom_agents::directory(&state).await?;
            runtime_fallback::filter_promptable(directory.team(), &agent_id, runtimes)
        }
        _ => None,
    };
    let task = enqueue_turn(
        &state,
        &session,
        TurnRequest {
            content: &prompt,
            context: Some(json!({
                "kind": "runtime",
                "app": "schedule",
                "attrs": {
                    "schedule_id": sched.id,
                    "schedule_revision": sched.revision
                }
            })),
            source: "schedule",
            key: None,
            options: crate::run_options::RunOptions {
                notification: sched.notification.clone(),
                ignore_rate_limit_hold: sched.ignore_rate_limit_hold,
                ..Default::default()
            },
            thread_id: None,
            max_attempts: 1,
            run_after: None,
            runtime_fallback: fallback,
        },
    )
    .await?;
    sched.last_run_at = Some(now());
    sched.last_run_id = Some(task.id.clone());
    sched.run_count += 1;
    let sched_name = sched.name.clone();
    save_schedules(&root, &items)?;
    append_trace_event(
        &root,
        "scheduler",
        "schedule.manual_run",
        &format!(
            "Manually triggered schedule '{}' -> run {}",
            sched_name, task.id
        ),
        json!({ "schedule_id": sched_id, "run_id": task.id }),
    );
    Ok(Json(json!({
        "ok": true,
        "run_id": task.id,
        "session_id": session.id,
        "schedules": items
    })))
}

pub(crate) async fn delete_personal_schedule(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    Path((agent_id, sched_id)): Path<(String, String)>,
) -> Result<Json<Value>, ServerError> {
    let root = workspace_root(&state, &agent_id);
    let _guard = schedules_lock().lock().await;
    let mut items = load_schedules(&root);
    items.retain(|s| s.id != sched_id);
    save_schedules(&root, &items)?;
    Ok(Json(json!({ "ok": true, "schedules": items })))
}

pub(crate) async fn list_autonomy_tasks(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    Path(agent_id): Path<String>,
) -> Result<Json<Value>, ServerError> {
    let root = workspace_root(&state, &agent_id);
    ensure_workspace_dirs(&root)?;
    Ok(Json(json!({
        "tasks": load_autonomy_tasks(&root),
        "sensor_state": load_sensor_state(&root),
    })))
}

#[derive(Deserialize)]
pub(crate) struct SaveAutonomyTaskRequest {
    id: Option<String>,
    #[serde(default, deserialize_with = "deserialize_optional_value")]
    notification: Option<Option<NotificationPolicy>>,
    title: String,
    goal: String,
    trigger_kind: Option<String>,
    target_dcc: Option<String>,
    status: Option<String>,
    priority: Option<String>,
    due_at: Option<String>,
}

fn normalize_dcc(value: &str) -> Result<String, ServerError> {
    let app = value.trim();
    if app.is_empty()
        || app.len() > 64
        || !app
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
    {
        return Err(ServerError::InvalidRequest(
            "target_dcc must be a DCC type".into(),
        ));
    }
    Ok(app.to_ascii_lowercase())
}

pub(crate) async fn save_autonomy_task(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    Path(agent_id): Path<String>,
    Json(req): Json<SaveAutonomyTaskRequest>,
) -> Result<Json<Value>, ServerError> {
    if req.title.trim().is_empty() {
        return Err(ServerError::InvalidRequest(
            "autonomy task title cannot be empty".into(),
        ));
    }
    let root = workspace_root(&state, &agent_id);
    ensure_workspace_dirs(&root)?;
    let target_dcc = req.target_dcc.as_deref().map(normalize_dcc).transpose()?;
    let (node_id, _) = crate::federation::local_node_identity(&state, &agent_id);
    let mut items = load_autonomy_tasks(&root);
    let id = req
        .id
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| format!("auto_{}", &Uuid::new_v4().simple().to_string()[..10]));
    let existing = items.iter_mut().find(|t| t.id == id);
    let trigger = req
        .trigger_kind
        .as_deref()
        .or_else(|| existing.as_ref().map(|t| t.trigger_kind.as_str()));
    if target_dcc.is_some() && trigger != Some("dcc_online") {
        return Err(ServerError::InvalidRequest(
            "target_dcc requires a dcc_online trigger".into(),
        ));
    }
    if let Some(existing) = existing {
        existing.title = req.title.trim().to_string();
        if let Some(policy) = req.notification {
            existing.notification = policy;
        }
        existing.goal = req.goal.trim().to_string();
        if let Some(tk) = req.trigger_kind {
            existing.trigger_kind = tk;
            if existing.trigger_kind != "dcc_online" {
                existing.target_dcc = None;
            }
        }
        if target_dcc.is_some() {
            existing.target_dcc = target_dcc;
        }
        if let Some(st) = req.status {
            if st == "completed" && existing.completed_at.is_none() {
                existing.completed_at = Some(now());
            }
            existing.status = st;
        }
        if let Some(pr) = req.priority {
            existing.priority = pr;
        }
        if req.due_at.is_some() {
            existing.due_at = req.due_at;
        }
    } else {
        items.insert(
            0,
            AutonomousTaskItem {
                id: id.clone(),
                notification: req.notification.flatten(),
                title: req.title.trim().to_string(),
                goal: if req.goal.trim().is_empty() {
                    req.title.trim().to_string()
                } else {
                    req.goal.trim().to_string()
                },
                trigger_kind: req.trigger_kind.unwrap_or_else(default_trigger_kind),
                target_dcc,
                status: req.status.unwrap_or_else(default_pending_status),
                priority: req.priority.unwrap_or_else(default_normal_priority),
                origin_node_id: node_id,
                created_at: now(),
                due_at: req.due_at,
                completed_at: None,
                last_run_id: None,
                last_result: None,
            },
        );
    }
    save_autonomy_tasks(&root, &items)?;
    append_trace_event(
        &root,
        "autonomy",
        "autonomy.task_saved",
        &format!("Saved autonomous task '{}'", req.title.trim()),
        json!({ "id": id, "title": req.title.trim() }),
    );
    Ok(Json(json!({ "ok": true, "tasks": items })))
}

pub(crate) async fn run_autonomy_task_now(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    Path((agent_id, task_id)): Path<(String, String)>,
) -> Result<Json<Value>, ServerError> {
    let run_task = dispatch_autonomy_task_inner(&state, &agent_id, &task_id).await?;
    let root = workspace_root(&state, &agent_id);
    Ok(Json(json!({
        "ok": true,
        "run_id": run_task.id,
        "session_id": run_task.session_id,
        "tasks": load_autonomy_tasks(&root),
    })))
}

pub(crate) async fn delete_autonomy_task(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    Path((agent_id, task_id)): Path<(String, String)>,
) -> Result<Json<Value>, ServerError> {
    let root = workspace_root(&state, &agent_id);
    let mut items = load_autonomy_tasks(&root);
    items.retain(|t| t.id != task_id);
    save_autonomy_tasks(&root, &items)?;
    Ok(Json(json!({ "ok": true, "tasks": items })))
}

pub(crate) async fn get_proactive_config(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    Path(agent_id): Path<String>,
) -> Result<Json<Value>, ServerError> {
    let root = workspace_root(&state, &agent_id);
    ensure_workspace_dirs(&root)?;
    Ok(Json(json!({
        "proactive": load_proactive_config(&root),
        "sensor_state": load_sensor_state(&root),
        "heartbeat_md": fs::read_to_string(root.join("HEARTBEAT.md")).unwrap_or_default(),
    })))
}

#[derive(Deserialize)]
pub(crate) struct PutProactiveRequest {
    enabled: Option<bool>,
    #[serde(default, deserialize_with = "deserialize_optional_value")]
    notification: Option<Option<NotificationPolicy>>,
    auto_on_delta: Option<bool>,
    target_dcc: Option<String>,
    silent_when_ok: Option<bool>,
    interval_minutes: Option<u64>,
    quiet_start_hour: Option<u8>,
    quiet_end_hour: Option<u8>,
}

pub(crate) async fn put_proactive_config(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    Path(agent_id): Path<String>,
    Json(req): Json<PutProactiveRequest>,
) -> Result<Json<Value>, ServerError> {
    let root = workspace_root(&state, &agent_id);
    ensure_workspace_dirs(&root)?;
    let _guard = proactive_write_guard();
    let mut cfg = load_proactive_config(&root);
    if let Some(en) = req.enabled {
        cfg.enabled = en;
    }
    if let Some(ad) = req.auto_on_delta {
        cfg.auto_on_delta = ad;
    }
    let previous_target = cfg.target_dcc.clone();
    if let Some(target) = req.target_dcc {
        cfg.target_dcc = if target.trim().is_empty() {
            None
        } else {
            Some(normalize_dcc(&target)?)
        };
    }
    if let Some(sw) = req.silent_when_ok {
        cfg.silent_when_ok = sw;
    }
    if let Some(policy) = req.notification {
        cfg.notification = policy;
    }
    if let Some(iv) = req.interval_minutes {
        cfg.interval_minutes = iv.clamp(5, 1440);
    }
    if req.quiet_start_hour.is_some() {
        cfg.quiet_start_hour = req.quiet_start_hour;
    }
    if req.quiet_end_hour.is_some() {
        cfg.quiet_end_hour = req.quiet_end_hour;
    }
    save_proactive_config(&root, &cfg)?;
    if !cfg.enabled || !cfg.auto_on_delta || previous_target != cfg.target_dcc {
        // An off/on cycle between two polls must also withdraw the old reminder.
        let mut sensor = load_sensor_state(&root);
        if sensor.pending_dcc_delta.take().is_some() {
            save_sensor_state(&root, &sensor)?;
        }
    }
    append_trace_event(
        &root,
        "proactive",
        "proactive.config_updated",
        &format!(
            "Updated proactive heartbeat: enabled={}, auto_on_delta={}, silent_when_ok={}, interval={}m",
            cfg.enabled, cfg.auto_on_delta, cfg.silent_when_ok, cfg.interval_minutes
        ),
        serde_json::to_value(&cfg).unwrap_or(Value::Null),
    );
    Ok(Json(json!({ "ok": true, "proactive": cfg })))
}

#[derive(Deserialize, Default)]
pub(crate) struct PulseRequest {
    reason: Option<String>,
}

pub(crate) async fn trigger_proactive_pulse(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    Path(agent_id): Path<String>,
    body: Option<Json<PulseRequest>>,
) -> Result<(StatusCode, Json<Value>), ServerError> {
    let reason = body
        .and_then(|b| b.0.reason)
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "manual_check_in".to_string());
    let task = dispatch_proactive_pulse_inner(&state, &agent_id, Pulse::Manual(&reason)).await?;
    Ok((
        StatusCode::ACCEPTED,
        Json(json!({
            "ok": true,
            "run_id": task.id,
            "session_id": task.session_id,
            "status": task.status,
        })),
    ))
}
