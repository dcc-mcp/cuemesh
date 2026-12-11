use super::context::summarize_slice_to_episode;
use super::lanes::ensure_personal_session;
use super::types::*;
use super::workspace::*;
use crate::{
    custom_agents, enqueue_turn, now, AppState, MessageRecord, ServerError, TaskRecord, TurnRequest,
};
use chrono::{Datelike, Local, Timelike, Utc};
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

pub fn matches_cron_5field(expr: &str, dt: &chrono::DateTime<Local>) -> bool {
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

fn summarize_live_dcc_topology(instances: &[Value]) -> (String, usize) {
    if instances.is_empty() {
        return ("none".to_string(), 0);
    }
    let mut parts: Vec<String> = instances
        .iter()
        .filter_map(|inst| {
            let app = inst["dcc_type"].as_str()?;
            let docs: Vec<&str> = inst["documents"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .filter_map(|p| p.rsplit(['/', '\\']).next())
                .filter(|n| !n.is_empty())
                .collect();
            if docs.is_empty() {
                Some(format!("{app}:untitled"))
            } else {
                Some(format!("{app}:{}", docs.join(",")))
            }
        })
        .collect();
    parts.sort();
    (parts.join(" | "), instances.len())
}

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

    let live_dccs = state
        .dcc_mcp_adapter
        .live_instances()
        .await
        .unwrap_or_default();
    let (live_dcc_signature, live_dcc_count) = summarize_live_dcc_topology(&live_dccs);
    let all_tasks = state.store.list_tasks().await.unwrap_or_default();

    let local_now = Local::now();
    let minute_key = local_now.format("%Y-%m-%d %H:%M").to_string();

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
        let mut session_busy = all_tasks.iter().any(|t| {
            t.session_id.as_deref() == Some(sid.as_str())
                && matches!(t.status.as_str(), "queued" | "running")
        });

        let prev_sensor = load_sensor_state(&root);
        let autonomy_items = load_autonomy_tasks(&root);
        let pending_autonomy = autonomy_items
            .iter()
            .filter(|t| t.status == "pending")
            .count();
        let mem_lines = fs::read_to_string(root.join("MEMORY.md"))
            .map(|s| s.lines().count())
            .unwrap_or(0);
        let detected_delta = if !prev_sensor.checked_at.is_empty()
            && prev_sensor.live_dcc_signature != live_dcc_signature
        {
            Some(format!(
                "dcc_topology: {} -> {}",
                prev_sensor.live_dcc_signature, live_dcc_signature
            ))
        } else {
            None
        };
        let next_sensor = WorldSensorState {
            checked_at: now(),
            live_dcc_signature: live_dcc_signature.clone(),
            live_dcc_count,
            memory_lines: mem_lines,
            pending_autonomy_tasks: pending_autonomy,
            last_delta: detected_delta.clone().or(prev_sensor.last_delta),
            silent_heartbeat_count: prev_sensor.silent_heartbeat_count,
        };
        let _ = save_sensor_state(&root, &next_sensor);

        {
            let _guard = schedules_lock().lock().await;
            let mut schedules = load_schedules(&root);
            let mut schedules_dirty = false;
            for sched in &mut schedules {
                if !sched.enabled {
                    continue;
                }
                if sched.last_minute_key.as_deref() == Some(minute_key.as_str()) {
                    continue;
                }
                if matches_cron_5field(&sched.schedule_expr, &local_now) {
                    sched.last_minute_key = Some(minute_key.clone());
                    if let Ok(session) = ensure_personal_session(state, &agent_id).await {
                        let prompt = format!(
                            "[Scheduled Task · {} ({})]\n{}",
                            sched.name, sched.schedule_expr, sched.prompt
                        );
                        if let Ok(task) = enqueue_turn(
                            state,
                            &session,
                            TurnRequest {
                                content: &prompt,
                                context: Some(json!({
                                    "kind": "runtime",
                                    "app": "schedule",
                                    "attrs": { "schedule_id": sched.id, "schedule_name": sched.name }
                                })),
                                source: "schedule",
                                key: None,
                                options: Default::default(),
                                thread_id: None,
                                max_attempts: 1,
                                run_after: None,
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

        let mut session_idle_secs: i64 = 3600;
        if let Ok(messages) = state.store.list_messages(&sid).await {
            if let Some(last_msg) = messages.last() {
                if let Ok(last_dt) = chrono::DateTime::parse_from_rfc3339(&last_msg.created_at) {
                    session_idle_secs = Utc::now()
                        .signed_duration_since(last_dt.with_timezone(&Utc))
                        .num_seconds();
                }
            }
            if messages.len() > 6 && session_idle_secs >= IDLE_EPISODE_GAP_SECONDS {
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

        let mut proactive = load_proactive_config(&root);
        let in_quiet = is_in_quiet_hours(
            local_now.hour(),
            proactive.quiet_start_hour,
            proactive.quiet_end_hour,
        );

        if !session_busy && !in_quiet && session_idle_secs >= 45 {
            let now_utc = Utc::now();
            if let Some(due_task) = autonomy_items.iter().find(|it| {
                if it.status != "pending" {
                    return false;
                }
                if it.trigger_kind == "dcc_online" && live_dcc_count == 0 {
                    return false;
                }
                match it.due_at.as_deref() {
                    Some(ts) => chrono::DateTime::parse_from_rfc3339(ts)
                        .map(|dt| now_utc >= dt.with_timezone(&Utc))
                        .unwrap_or(true),
                    None => true,
                }
            }) {
                if dispatch_autonomy_task_inner(state, &agent_id, &due_task.id)
                    .await
                    .is_ok()
                {
                    session_busy = true;
                }
            }
        }

        if !session_busy && proactive.enabled && !in_quiet {
            let mins_since_last = proactive
                .last_pulse_at
                .as_deref()
                .and_then(|ts| chrono::DateTime::parse_from_rfc3339(ts).ok())
                .map(|dt| {
                    Utc::now()
                        .signed_duration_since(dt.with_timezone(&Utc))
                        .num_minutes()
                });

            if let Some(ref delta_desc) = detected_delta {
                proactive.last_delta = Some(delta_desc.clone());
                let _ = save_proactive_config(&root, &proactive);
                if proactive.auto_on_delta
                    && session_idle_secs >= 90
                    && mins_since_last.unwrap_or(999) >= 3
                {
                    let _ = dispatch_proactive_pulse_inner(
                        state,
                        &agent_id,
                        &format!("world_delta:{delta_desc}"),
                        false,
                    )
                    .await;
                    session_busy = true;
                }
            }

            if !session_busy && proactive.interval_minutes >= 5 {
                let due = match mins_since_last {
                    Some(mins) => mins >= proactive.interval_minutes as i64,
                    None => {
                        proactive.last_pulse_at = Some(now());
                        let _ = save_proactive_config(&root, &proactive);
                        false
                    }
                };
                if due && session_idle_secs >= 60 {
                    let _ =
                        dispatch_proactive_pulse_inner(state, &agent_id, "auto_heartbeat", false)
                            .await;
                }
            }
        }

        crate::federation::tick_auto_sync(state, &agent_id).await;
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
            options: Default::default(),
            thread_id: Some(format!("{}:lane:bg_autonomy", session.id)),
            max_attempts: 1,
            run_after: None,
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

pub(crate) async fn dispatch_proactive_pulse_inner(
    state: &AppState,
    agent_id: &str,
    trigger_reason: &str,
    is_manual: bool,
) -> Result<TaskRecord, ServerError> {
    let session = ensure_personal_session(state, agent_id).await?;
    let root = workspace_root(state, agent_id);
    ensure_workspace_dirs(&root)?;
    let heartbeat = load_bounded_doc(&root, "HEARTBEAT.md", 3_500);
    let sensor = load_sensor_state(&root);
    let proactive_cfg = load_proactive_config(&root);
    let pending_tasks: Vec<String> = load_autonomy_tasks(&root)
        .into_iter()
        .filter(|t| t.status == "pending")
        .take(5)
        .map(|t| format!("- `{}`: {} ({})", t.id, t.title, t.goal))
        .collect();
    let pending_block = if pending_tasks.is_empty() {
        "（当前无挂起的自主待办）".to_string()
    } else {
        pending_tasks.join("\n")
    };
    let silent_instruction = if !is_manual && proactive_cfg.silent_when_ok {
        "重要静默规则：这是一次例行后台心跳巡检，**禁止执行多步 shell 扫描或反复调用工具**；仅根据上方 World Sensor Snapshot 与挂起待办判断。如果当前没有任何新变化、异常或值得打扰用户的价值事项，请**直接回复 `[HEARTBEAT_OK]`**（系统会自动静默折叠）；只有在确实发现环境新变化、异常或有价值建议时，才输出不超过 120 字的精简状态简报。若发现值得后续空闲跟进的子事项，可在末尾附 `[AUTONOMY_TASK: 标题 | 目标]`。"
    } else {
        "请向用户发送一条精简、温暖且言之有物的主动状态简报（不超过 120 字，附 1-2 个关键真实指标或下一步建议）。若发现值得后续空闲跟进的子事项，可在末尾附 `[AUTONOMY_TASK: 标题 | 目标]`。"
    };

    let prompt = format!(
        "[Proactive Check-in · {trigger_reason}]\n\
- World Sensor Snapshot: live_dcc=`{}` ({} online), memory_lines={}\n\
- Pending Autonomous Tasks:\n{pending_block}\n\n\
{silent_instruction}\n\n\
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
    let make_req = |options: crate::run_options::RunOptions| TurnRequest {
        content: &prompt,
        context: Some(json!({
            "kind": "runtime",
            "app": "proactive",
            "attrs": { "reason": trigger_reason }
        })),
        source: "proactive",
        key: None,
        options,
        thread_id: Some(format!("{}:lane:bg_proactive", session.id)),
        max_attempts: 1,
        run_after: None,
    };
    let task = match enqueue_turn(state, &session, make_req(heartbeat_options)).await {
        Ok(task) => task,
        Err(ServerError::InvalidRequest(_)) if !is_manual => {
            enqueue_turn(state, &session, make_req(Default::default())).await?
        }
        Err(err) => return Err(err),
    };

    let mut proactive = load_proactive_config(&root);
    proactive.last_pulse_at = Some(now());
    proactive.last_run_id = Some(task.id.clone());
    proactive.pulse_count += 1;
    let _ = save_proactive_config(&root, &proactive);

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
            options: Default::default(),
            thread_id: Some(format!("{}:lane:watcher", session.id)),
            max_attempts: 1,
            run_after: None,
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
