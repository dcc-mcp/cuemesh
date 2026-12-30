mod dcc;

use super::context::summarize_slice_to_episode;
use super::lanes::ensure_personal_session;
use super::types::*;
use super::workspace::*;
use crate::{
    custom_agents, enqueue_turn, now, AppState, MessageRecord, ServerError, TaskRecord, TurnRequest,
};
use chrono::{Datelike, Local, TimeZone, Timelike, Utc};
use chrono_tz::Tz;
use dcc::Topology;
use serde_json::{json, Value};
use std::fs;
use std::sync::OnceLock;

fn cron_field_matches(field: &str, value: u32) -> bool {
    let f = field.trim();
    if f == "*" {
        return true;
    }
    for part in f.split(',') {
        let part = part.trim();
        if part == "*" {
            return true;
        }
        if let Some(step_str) = part.strip_prefix("*/") {
            if let Ok(step) = step_str.parse::<u32>() {
                if step > 0 && value % step == 0 {
                    return true;
                }
            }
            continue;
        }
        if let Some((start_s, end_s)) = part.split_once('-') {
            if let (Ok(s), Ok(e)) = (start_s.parse::<u32>(), end_s.parse::<u32>()) {
                if value >= s && value <= e {
                    return true;
                }
            }
            continue;
        }
        if let Ok(exact) = part.parse::<u32>() {
            if exact == value {
                return true;
            }
        }
    }
    false
}

pub fn matches_cron_5field<T: TimeZone>(expr: &str, dt: &chrono::DateTime<T>) -> bool {
    let parts: Vec<&str> = expr.split_whitespace().collect();
    if parts.len() != 5 {
        return false;
    }
    let minute = dt.minute();
    let hour = dt.hour();
    let dom = dt.day();
    let month = dt.month();
    let dow = dt.weekday().num_days_from_sunday();
    let dow_iso = if dow == 0 { 7 } else { dow };

    cron_field_matches(parts[0], minute)
        && cron_field_matches(parts[1], hour)
        && cron_field_matches(parts[2], dom)
        && cron_field_matches(parts[3], month)
        && (cron_field_matches(parts[4], dow) || cron_field_matches(parts[4], dow_iso))
}

fn is_in_quiet_hours(hour: u32, start: Option<u8>, end: Option<u8>) -> bool {
    let (Some(s), Some(e)) = (start, end) else {
        return false;
    };
    let s = s as u32;
    let e = e as u32;
    if s == e {
        return false;
    }
    if s < e {
        hour >= s && hour < e
    } else {
        hour >= s || hour < e
    }
}

/// Per-account throttle so every account's personal scheduler ticks
/// independently instead of sharing one process-global timestamp.
static LAST_PERSONAL_TICK_MS: OnceLock<std::sync::Mutex<std::collections::HashMap<String, u128>>> =
    OnceLock::new();

/// Tick the personal scheduler for the root (`"default"`) scope.
pub async fn tick_scheduler(state: &AppState) {
    tick_scheduler_for(state).await;
}

/// Tick the personal scheduler for one account scope.
///
/// The 10s throttle is keyed by `account_id` so an isolated account's cron
/// schedules, script watchers and sensor loop are never suppressed by the
/// root account's tick (and vice versa).
pub async fn tick_scheduler_for(state: &AppState) {
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0);
    {
        let mtx = LAST_PERSONAL_TICK_MS
            .get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()));
        let mut guard = mtx
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let last = guard.entry(state.account_id.clone()).or_insert(0);
        if now_ms.saturating_sub(*last) < 10_000 {
            return;
        }
        *last = now_ms;
    }

    // Background ecosystem auto-updater check (respects user `auto_upgrade_enabled` toggle!)
    super::ecosystem::maybe_tick_background_updater(state).await;

    let base = personal_base_dir(state);
    let Ok(entries) = fs::read_dir(&base) else {
        return;
    };

    // A failed probe is unknown, not proof that every host disconnected.
    let live = if state.require_dcc(None, crate::Operation::Read).is_ok() {
        state
            .dcc_mcp_adapter
            .live_instances()
            .await
            .ok()
            .map(|instances| Topology::from_live(&instances))
    } else {
        None
    };
    let all_tasks = state.store.list_tasks().await.ok();

    let local_now = Local::now();

    for entry in entries.flatten() {
        let root = entry.path();
        if !root.is_dir() {
            continue;
        }
        let Some(agent_id) = root
            .file_name()
            .and_then(|s| s.to_str())
            .map(str::to_string)
        else {
            continue;
        };
        if agent_id == "logs" || agent_id.starts_with('_') {
            continue;
        }
        let Ok(dir) = custom_agents::for_agent(state, &agent_id).await else {
            continue;
        };
        if dir.agent(&agent_id).is_err() {
            continue;
        }

        // Zero-token script watchers: deterministic polls never enqueue an LLM
        // turn unless an event explicitly asks for it.
        super::script_watcher::tick_watchers(state, &agent_id).await;

        let sid = personal_session_id(&agent_id);
        let mut session_busy = all_tasks.as_ref().is_none_or(|tasks| {
            tasks.iter().any(|t| {
                t.session_id.as_deref() == Some(sid.as_str())
                    && matches!(t.status.as_str(), "queued" | "running" | "retry_wait")
            })
        });

        {
            let _guard = schedules_lock().lock().await;
            let mut schedules = load_schedules(&root);
            let mut schedules_dirty = false;
            for sched in &mut schedules {
                if !sched.enabled {
                    continue;
                }
                let scheduled_now: chrono::DateTime<chrono::FixedOffset> =
                    match sched.timezone.as_deref() {
                        Some(tz_name) => match tz_name.parse::<Tz>() {
                            Ok(tz) => local_now.with_timezone(&tz).fixed_offset(),
                            Err(_) => {
                                append_trace_event(
                                    &root,
                                    "scheduler",
                                    "schedule.invalid_timezone",
                                    &format!(
                                        "Skipping schedule '{}': unknown IANA timezone '{tz_name}'",
                                        sched.name
                                    ),
                                    json!({ "id": sched.id, "timezone": tz_name }),
                                );
                                continue;
                            }
                        },
                        None => local_now.fixed_offset(),
                    };
                let minute_key = scheduled_now.format("%Y-%m-%d %H:%M").to_string();
                if sched.last_minute_key.as_deref() == Some(minute_key.as_str()) {
                    continue;
                }
                if matches_cron_5field(&sched.schedule_expr, &scheduled_now) {
                    let expected_revision = sched.revision;
                    sched.last_minute_key = Some(minute_key);
                    if let Ok(session) = ensure_personal_session(state, &agent_id).await {
                        let fallback = match sched.runtime_fallback.as_ref() {
                            Some(runtimes) if !runtimes.is_empty() => {
                                let all_agents =
                                    custom_agents::directory(state).await.unwrap_or_else(|_| {
                                        std::borrow::Cow::Borrowed(&state.directory)
                                    });
                                crate::runtime_fallback::filter_promptable(
                                    all_agents.team(),
                                    &agent_id,
                                    runtimes,
                                )
                            }
                            _ => None,
                        };
                        let current = load_schedules(&root);
                        let Some(fresh) = current.iter().find(|s| s.id == sched.id) else {
                            continue;
                        };
                        if !fresh.enabled || fresh.revision != expected_revision {
                            continue;
                        }
                        let prompt = format!(
                            "[Scheduled Task · {} ({})]\n{}",
                            fresh.name, fresh.schedule_expr, fresh.prompt
                        );
                        if let Ok(task) = enqueue_turn(
                            state,
                            &session,
                            TurnRequest {
                                content: &prompt,
                                context: Some(json!({
                                    "kind": "runtime",
                                    "app": "schedule",
                                    "attrs": {
                                        "schedule_id": fresh.id,
                                        "schedule_name": fresh.name,
                                        "schedule_revision": expected_revision
                                    }
                                })),
                                source: "schedule",
                                key: None,
                                options: crate::run_options::RunOptions {
                                    notification: fresh.notification.clone(),
                                    ignore_rate_limit_hold: fresh.ignore_rate_limit_hold,
                                    ..Default::default()
                                },
                                thread_id: None,
                                max_attempts: 1,
                                run_after: None,
                                runtime_fallback: fallback,
                            },
                        )
                        .await
                        {
                            sched.last_run_at = Some(now());
                            sched.last_run_id = Some(task.id.clone());
                            sched.run_count += 1;
                            schedules_dirty = true;
                            session_busy = true;
                            append_trace_event(
                                &root,
                                "scheduler",
                                "schedule.dispatched",
                                &format!(
                                    "Dispatched scheduled task '{}' -> run {}",
                                    sched.name, task.id
                                ),
                                json!({ "schedule_id": sched.id, "run_id": task.id }),
                            );
                        }
                    }
                }
            }
            if schedules_dirty {
                let _ = save_schedules(&root, &schedules);
            }
        }

        let mut session_idle_secs: i64 = 0;
        if let Ok(messages) = state.store.list_messages(&sid).await {
            session_idle_secs = 3600;
            if let Some(last_msg) = messages.last() {
                if let Ok(last_dt) = chrono::DateTime::parse_from_rfc3339(&last_msg.created_at) {
                    session_idle_secs = Utc::now()
                        .signed_duration_since(last_dt.with_timezone(&Utc))
                        .num_seconds();
                }
            }
            // Idle summaries become agent-wide context on future turns.
            if messages.len() > 6
                && session_idle_secs >= IDLE_EPISODE_GAP_SECONDS
                && crate::engine_selection::require_legacy_session(state, &sid)
                    .await
                    .is_ok()
            {
                let mut episodes = load_episodes(&root);
                let cutoff = messages.len().saturating_sub(6);
                let last_seq = episodes.last().map(|e| e.end_seq).unwrap_or(-1);
                let uncompacted: Vec<MessageRecord> = messages[..cutoff]
                    .iter()
                    .filter(|m| m.seq > last_seq)
                    .cloned()
                    .collect();
                if !uncompacted.is_empty() {
                    let ep = summarize_slice_to_episode(&uncompacted, "idle_sleep_worker");
                    episodes.push(ep.clone());
                    let _ = save_episodes(&root, &episodes);
                    append_trace_event(
                        &root,
                        "memory",
                        "memory.idle_sleep_compacted",
                        &format!(
                            "Background worker compacted {} idle messages into {}",
                            uncompacted.len(),
                            ep.id
                        ),
                        json!({ "episode_id": ep.id, "messages": uncompacted.len() }),
                    );
                }
            }
        }

        tick_automation(
            state,
            &agent_id,
            live.as_ref(),
            all_tasks.as_deref().unwrap_or_default(),
            session_busy,
            session_idle_secs,
            local_now,
        )
        .await;

        crate::federation::tick_auto_sync(state, &agent_id).await;
    }
}

fn record_pulse_receipt(cfg: &mut ProactiveConfig, task: &TaskRecord) {
    if cfg.last_run_id.as_deref() == Some(&task.id) {
        return;
    }
    cfg.last_pulse_at = Some(task.created_at.clone());
    cfg.last_run_id = Some(task.id.clone());
    cfg.pulse_count += 1;
    if let Some(attrs) = task.context.as_ref().and_then(|ctx| ctx.get("attrs")) {
        if attrs["dcc_delta_key"].is_string() {
            cfg.last_delta = attrs["reason"]
                .as_str()
                .and_then(|reason| reason.strip_prefix("world_delta:"))
                .map(str::to_owned);
        }
    }
}

async fn tick_automation(
    state: &AppState,
    agent_id: &str,
    live: Option<&Topology>,
    runs: &[TaskRecord],
    session_busy: bool,
    idle_secs: i64,
    local_now: chrono::DateTime<Local>,
) {
    let root = workspace_root(state, agent_id);
    let items = load_autonomy_tasks(&root);
    let (cfg, sensor) = {
        let _guard = proactive_write_guard();
        let mut cfg = load_proactive_config(&root);
        let mut sensor = load_sensor_state(&root);
        // A crash can leave the durable turn ahead of both workspace files.
        // Recover by event identity before a new snapshot changes the prompt
        // fingerprint or a busy session delays clearing the old event.
        if let Some(delta) = &sensor.pending_dcc_delta {
            let sid = personal_session_id(agent_id);
            if let Some(run) = runs.iter().find(|run| {
                run.source == "proactive"
                    && run.agent_id == agent_id
                    && run.session_id.as_deref() == Some(&sid)
                    && run.context.as_ref().is_some_and(|ctx| {
                        ctx["attrs"]["automatic"] == true
                            && ctx["attrs"]["dcc_delta_key"] == delta.key
                    })
            }) {
                record_pulse_receipt(&mut cfg, run);
                if save_proactive_config(&root, &cfg).is_err() {
                    return;
                }
                sensor.pending_dcc_delta = None;
                if live.is_none() && save_sensor_state(&root, &sensor).is_err() {
                    return;
                }
            }
        }
        if let Some(live) = live {
            sensor.observe(live, &items, &cfg);
            sensor.memory_lines = fs::read_to_string(root.join("MEMORY.md"))
                .map(|s| s.lines().count())
                .unwrap_or(0);
            if save_sensor_state(&root, &sensor).is_err() {
                return;
            }
        }
        (cfg, sensor)
    };

    if session_busy || is_in_quiet_hours(local_now.hour(), cfg.quiet_start_hour, cfg.quiet_end_hour)
    {
        return;
    }

    // Only existing autonomous tasks use this execution path. Subscribing to
    // a DCC change never creates a task or supplies a task's target.
    let now_utc = local_now.with_timezone(&Utc);
    if idle_secs >= 45 {
        if let Some(item) = items.iter().find(|item| {
            item.status == "pending"
                && (item.trigger_kind != "dcc_online"
                    || live.is_some_and(|dcc| dcc.online(item.target_dcc.as_deref())))
                && item
                    .due_at
                    .as_deref()
                    .and_then(|ts| chrono::DateTime::parse_from_rfc3339(ts).ok())
                    .is_none_or(|due| now_utc >= due)
        }) {
            if dispatch_autonomy_task_inner(state, agent_id, &item.id)
                .await
                .is_ok()
            {
                return;
            }
        }
    }

    if !cfg.enabled || live.is_none() {
        return;
    }
    let minutes = cfg
        .last_pulse_at
        .as_deref()
        .and_then(|ts| chrono::DateTime::parse_from_rfc3339(ts).ok())
        .map(|dt| now_utc.signed_duration_since(dt).num_minutes());

    if let Some(delta) = sensor.pending_dcc_delta {
        // A regular heartbeat must not overtake the pending change at 60s.
        // The initial interval anchor is not a delivered pulse.
        let first_pulse = cfg.pulse_count == 0 && cfg.last_run_id.is_none();
        if idle_secs >= 90 && (first_pulse || minutes.is_none_or(|mins| mins >= 3)) {
            let _ =
                dispatch_proactive_pulse_inner(state, agent_id, Pulse::Change(&delta.key)).await;
        }
    } else if cfg.interval_minutes >= 5 {
        match minutes {
            Some(mins) if mins >= cfg.interval_minutes as i64 && idle_secs >= 60 => {
                let _ = dispatch_proactive_pulse_inner(state, agent_id, Pulse::Interval).await;
            }
            None => {
                let _guard = proactive_write_guard();
                let mut current = load_proactive_config(&root);
                if current.enabled && current.last_pulse_at == cfg.last_pulse_at {
                    current.last_pulse_at = Some(now_utc.to_rfc3339());
                    let _ = save_proactive_config(&root, &current);
                }
            }
            _ => {}
        }
    }
}

pub(crate) async fn dispatch_autonomy_task_inner(
    state: &AppState,
    agent_id: &str,
    task_id: &str,
) -> Result<TaskRecord, ServerError> {
    let root = workspace_root(state, agent_id);
    ensure_workspace_dirs(&root)?;
    let mut items = load_autonomy_tasks(&root);
    let Some(idx) = items.iter().position(|t| t.id == task_id) else {
        return Err(ServerError::NotFound(task_id.to_string()));
    };
    let item = items[idx].clone();
    let session = ensure_personal_session(state, agent_id).await?;
    let sensor = load_sensor_state(&root);
    let prompt = format!(
        "[Self-Directed Autonomous Execution · {}]\n\
- Task ID: `{}`\n\
- Goal: {}\n\
- Live DCC Environment: {} ({} host(s) online)\n\n\
请作为用户的 Personal Agent 自主推进该待办目标（先通过只读探测确认当前真实环境或记忆，不执行未经授权的破坏性写操作）。\n\
完成后给出精简可操作的进展汇报，并在末尾附上 `[AUTONOMY_DONE: {}]`；若当前条件尚不具备无需打扰用户，仅回复 `[HEARTBEAT_OK]`。",
        item.title, item.id, item.goal, sensor.live_dcc_signature, sensor.live_dcc_count, item.id
    );
    let run_task = enqueue_turn(
        state,
        &session,
        TurnRequest {
            content: &prompt,
            context: Some(json!({
                "kind": "runtime",
                "app": "autonomy",
                "attrs": { "autonomy_task_id": item.id, "autonomy_title": item.title }
            })),
            source: "autonomy",
            key: None,
            options: crate::run_options::RunOptions {
                notification: item.notification,
                ..Default::default()
            },
            thread_id: Some(format!("{}:lane:bg_autonomy", session.id)),
            max_attempts: 1,
            run_after: None,
            runtime_fallback: None,
        },
    )
    .await?;

    items[idx].status = "running".to_string();
    items[idx].last_run_id = Some(run_task.id.clone());
    save_autonomy_tasks(&root, &items)?;
    append_trace_event(
        &root,
        "autonomy",
        "autonomy.task_dispatched",
        &format!(
            "Dispatched autonomous task '{}' -> run {}",
            item.title, run_task.id
        ),
        json!({ "autonomy_task_id": item.id, "run_id": run_task.id }),
    );
    Ok(run_task)
}

pub(crate) enum Pulse<'a> {
    Manual(&'a str),
    Interval,
    Change(&'a str),
}

pub(crate) async fn dispatch_proactive_pulse_inner(
    state: &AppState,
    agent_id: &str,
    pulse: Pulse<'_>,
) -> Result<TaskRecord, ServerError> {
    let session = ensure_personal_session(state, agent_id).await?;
    let root = workspace_root(state, agent_id);
    ensure_workspace_dirs(&root)?;
    let is_manual = matches!(pulse, Pulse::Manual(_));
    let heartbeat = match pulse {
        Pulse::Change(_) => String::new(),
        Pulse::Interval | Pulse::Manual(_) => load_bounded_doc(&root, "HEARTBEAT.md", 3_500),
    };
    let sensor = load_sensor_state(&root);
    let proactive_cfg = load_proactive_config(&root);
    let items = load_autonomy_tasks(&root);
    let withdrawn = || ServerError::InvalidRequest("Proactive check-in withdrawn".into());
    let (trigger_reason, change) = match pulse {
        Pulse::Manual(reason) => (reason.to_owned(), None),
        Pulse::Interval if proactive_cfg.enabled => ("auto_heartbeat".to_owned(), None),
        Pulse::Change(key) => {
            let delta = sensor
                .pending_dcc_delta
                .as_ref()
                .filter(|delta| delta.key == key && delta.relevant(&sensor, &items, &proactive_cfg))
                .ok_or_else(withdrawn)?;
            let reason = format!(
                "world_delta:dcc_topology: {} -> {}",
                delta.baseline, sensor.live_dcc_signature
            );
            (reason, Some(delta))
        }
        _ => return Err(withdrawn()),
    };
    let key = change.map(|delta| delta.key.as_str());
    let pending_tasks: Vec<String> = items
        .iter()
        .filter(|t| match change {
            Some(delta) => delta.matches_task(&sensor, t),
            None => t.status == "pending",
        })
        .take(5)
        .map(|t| format!("- `{}`: {} ({})", t.id, t.title, t.goal))
        .collect();
    let pending_block = if pending_tasks.is_empty() {
        "（当前无挂起的自主待办）".to_string()
    } else {
        pending_tasks.join("\n")
    };
    let instruction = match pulse {
        Pulse::Manual(_) => "请向用户发送一条精简、温暖且言之有物的主动状态简报（不超过 120 字，附 1-2 个关键真实指标或下一步建议）。若发现值得后续空闲跟进的子事项，可在末尾附 `[AUTONOMY_TASK: 标题 | 目标]`。",
        Pulse::Interval => "根据心跳清单、快照和待办进行简短只读巡检，不得更改记忆或执行、创建、完成任务。简报不超过 120 字。",
        Pulse::Change(_) => "仅根据快照和相关待办发送不超过 120 字的提醒，不得更改记忆、调用工具或执行、创建、完成任务。",
    };
    let silence = if !is_manual && proactive_cfg.silent_when_ok {
        "没有值得提醒的新情况时只回复 `[HEARTBEAT_OK]`。"
    } else {
        ""
    };

    let prompt = format!(
        "[Proactive Check-in · {trigger_reason}]\n\
- World Sensor Snapshot: live_dcc=`{}` ({} online), memory_lines={}\n\
- Pending Autonomous Tasks:\n{pending_block}\n\n\
{instruction}{silence}\n\n\
{heartbeat}",
        sensor.live_dcc_signature, sensor.live_dcc_count, sensor.memory_lines
    );
    // Keep routine heartbeats strictly low-cost and read-only so an unattended check-in
    // never inherits `xhigh` reasoning effort or triggers unbounded shell tool loops.
    let heartbeat_options = if is_manual {
        Default::default()
    } else {
        crate::run_options::RunOptions {
            effort: Some("low".to_string()),
            permission_mode: Some("read-only".to_string()),
            ..Default::default()
        }
    };
    let mut attrs = json!({ "reason": trigger_reason, "automatic": !is_manual });
    if let Some(key) = key {
        attrs["dcc_delta_key"] = json!(key);
    }
    let make_req = |options: crate::run_options::RunOptions| TurnRequest {
        content: &prompt,
        context: Some(json!({
            "kind": "runtime",
            "app": "proactive",
            "attrs": attrs
        })),
        source: "proactive",
        key,
        options: crate::run_options::RunOptions {
            notification: proactive_cfg.notification.clone(),
            ..options
        },
        thread_id: Some(format!("{}:lane:bg_proactive", session.id)),
        max_attempts: 1,
        run_after: None,
        runtime_fallback: None,
    };
    let task = match enqueue_turn(state, &session, make_req(heartbeat_options)).await {
        Ok(task) => task,
        Err(ServerError::InvalidRequest(_)) if !is_manual => {
            // Some ACP runtimes reject effort. Never retry without read-only mode.
            enqueue_turn(
                state,
                &session,
                make_req(crate::run_options::RunOptions {
                    permission_mode: Some("read-only".to_string()),
                    ..Default::default()
                }),
            )
            .await?
        }
        Err(err) => return Err(err),
    };

    let _guard = proactive_write_guard();
    let mut proactive = load_proactive_config(&root);
    record_pulse_receipt(&mut proactive, &task);
    // Admission has already succeeded. Leave an automatic receipt recoverable
    // if the workspace write fails, without asking a manual caller to retry.
    let saved = save_proactive_config(&root, &proactive).is_ok();
    if let Some(handled) = sensor.pending_dcc_delta.filter(|_| is_manual || saved) {
        let mut current = load_sensor_state(&root);
        if current
            .pending_dcc_delta
            .as_ref()
            .is_some_and(|delta| delta.key == handled.key)
        {
            current.pending_dcc_delta = None;
            let _ = save_sensor_state(&root, &current);
        }
    }
    drop(_guard);

    append_trace_event(
        &root,
        "proactive",
        "proactive.pulse_dispatched",
        &format!(
            "Dispatched proactive check-in ({trigger_reason}) -> run {}",
            task.id
        ),
        json!({ "reason": trigger_reason, "run_id": task.id }),
    );
    Ok(task)
}

/// The slow path: a script watcher produced a high-value event that opted in to
/// waking the Personal Agent. This is the only place a watcher touches an LLM
/// lane. The agent receives a compact summary and decides DAG unlocks, priority
/// reshuffles and conflict-aware throttling from its own durable state.
pub(crate) async fn dispatch_script_watch_event(
    state: &AppState,
    agent_id: &str,
    watcher: &super::types::ScriptWatcherItem,
    event: &Value,
) {
    let event_type = event
        .get("event_type")
        .and_then(Value::as_str)
        .unwrap_or("");
    let external_id = event.get("id").and_then(Value::as_str).unwrap_or("");
    let title = event.get("title").and_then(Value::as_str).unwrap_or("");
    let description = event
        .get("description")
        .and_then(Value::as_str)
        .unwrap_or("");
    let prompt = format!(
        "[Script Watcher Event · {event_type}]\n\
         - Watcher: {} ({})\n\
         - Event id: {external_id}\n\
         - Title: {title}\n\
         - Detail: {description}\n\n\
         基于当前全局任务摘要与事件类型，判断是否需要解锁下游依赖、重排优先级或对高冲突仓库做并发限流；\
         若无需动作请仅回复 `[NO_ACTION]`。",
        watcher.name, watcher.id
    );
    let Ok(session) = ensure_personal_session(state, agent_id).await else {
        return;
    };
    let key = format!("watcher:{}:{}", watcher.id, external_id);
    let result = enqueue_turn(
        state,
        &session,
        TurnRequest {
            content: &prompt,
            context: Some(json!({
                "kind": "runtime",
                "app": "script_watcher",
                "attrs": {
                    "watcher_id": watcher.id,
                    "event_id": external_id,
                    "event_type": event_type
                }
            })),
            source: "script_watcher",
            key: Some(&key),
            options: crate::run_options::RunOptions {
                notification: watcher.notification.clone(),
                ..Default::default()
            },
            thread_id: Some(format!("{}:lane:watcher", session.id)),
            max_attempts: 1,
            run_after: None,
            runtime_fallback: None,
        },
    )
    .await;
    let root = super::workspace::workspace_root(state, agent_id);
    match result {
        Ok(task) => super::workspace::append_trace_event(
            &root,
            "watcher",
            "watcher.agent_woken",
            &format!("Watcher '{}' woke agent for {event_type}", watcher.name),
            json!({ "watcher_id": watcher.id, "event_id": external_id, "run_id": task.id }),
        ),
        Err(error) => super::workspace::append_trace_event(
            &root,
            "watcher",
            "watcher.wake_failed",
            &format!("Watcher '{}' could not wake agent: {error}", watcher.name),
            json!({ "watcher_id": watcher.id, "event_id": external_id }),
        ),
    }
}

#[cfg(test)]
mod tests;
