use super::types::default_personal_source;
use super::workspace::*;
use crate::{
    conversations, custom_agents, now, run_control, run_options, steer, AppState, MessageRecord,
    ServerError, SessionRecord, TurnRequest,
};
use axum::extract::{Path, Query};
use axum::http::{HeaderMap, StatusCode};
use axum::Json;
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::HashSet;
use std::fs;
use uuid::Uuid;

mod dispatch;

pub(crate) async fn ensure_personal_session(
    state: &AppState,
    agent_id: &str,
) -> Result<SessionRecord, ServerError> {
    let directory = custom_agents::for_agent(state, agent_id).await?;
    directory.agent(agent_id)?;
    let sid = personal_session_id(agent_id);
    if let Some(existing) = state.store.get_session(&sid).await? {
        return Ok(existing);
    }
    let timestamp = now();
    let session = SessionRecord {
        id: sid,
        agent_id: agent_id.to_string(),
        status: "open".to_string(),
        created_at: timestamp.clone(),
        updated_at: timestamp,
        closed_at: None,
    };
    state.store.upsert_session(&session).await?;
    Ok(session)
}

#[derive(Deserialize, Default)]
pub(crate) struct TimelineQuery {
    limit: Option<usize>,
    before_seq: Option<i64>,
}

pub(crate) async fn get_timeline(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    Path(agent_id): Path<String>,
    Query(query): Query<TimelineQuery>,
) -> Result<Json<Value>, ServerError> {
    let session = ensure_personal_session(&state, &agent_id).await?;
    let event_cursor = state.store.event_cursor(&session.id).await?;
    let all_messages = state.store.list_messages(&session.id).await?;

    let all_ids: HashSet<&str> = all_messages.iter().map(|m| m.id.as_str()).collect();
    let mut silent_ids = HashSet::new();
    for m in &all_messages {
        if m.role == "assistant" && is_silent_heartbeat_reply(&m.content) {
            silent_ids.insert(m.id.clone());
            if let Some(run_id) =
                m.id.strip_prefix("msg_")
                    .and_then(|s| s.strip_suffix("_assistant"))
            {
                silent_ids.insert(format!("msg_{run_id}_user"));
            }
        } else if m.role == "user" {
            let app = m
                .context
                .as_ref()
                .and_then(|c| c.get("app"))
                .and_then(Value::as_str)
                .unwrap_or("");
            if matches!(app, "proactive" | "autonomy") {
                if let Some(run_id) =
                    m.id.strip_prefix("msg_")
                        .and_then(|s| s.strip_suffix("_user"))
                {
                    let assistant_msg_id = format!("msg_{run_id}_assistant");
                    if !all_ids.contains(assistant_msg_id.as_str()) {
                        silent_ids.insert(m.id.clone());
                    }
                }
            }
        }
    }

    let visible: Vec<&MessageRecord> = all_messages
        .iter()
        .filter(|m| !silent_ids.contains(&m.id))
        .collect();

    let filtered: Vec<&MessageRecord> = match query.before_seq {
        Some(before) => visible.into_iter().filter(|m| m.seq < before).collect(),
        None => visible,
    };
    let limit = query.limit.unwrap_or(60).clamp(1, 300);
    let start = filtered.len().saturating_sub(limit);
    let page: Vec<&MessageRecord> = filtered[start..].to_vec();
    let has_more = start > 0;
    let earliest_seq = page.first().map(|m| m.seq);

    let root = workspace_root(&state, &agent_id);
    let _ = ensure_workspace_dirs(&root);
    let raw_mem = fs::read_to_string(root.join("MEMORY.md")).unwrap_or_default();
    let identity_md = fs::read_to_string(root.join("IDENTITY.md")).unwrap_or_default();
    let gauge = compute_gauge(&raw_mem);
    let episodes = load_episodes(&root);

    Ok(Json(json!({
        "agent_id": agent_id,
        "identity_name": parse_identity_name(&identity_md),
        "session": session,
        "messages": page,
        "total_messages": all_messages.len().saturating_sub(silent_ids.len()),
        "has_more": has_more,
        "earliest_seq": earliest_seq,
        "event_cursor": event_cursor,
        "episodes": episodes,
        "memory_gauge": gauge,
    })))
}

#[derive(Deserialize)]
pub(crate) struct PersonalRunRequest {
    #[serde(
        default,
        rename = "full_access",
        alias = "fullAccess",
        deserialize_with = "crate::foreground::reject"
    )]
    _unsupported: (),
    content: String,
    notification: Option<cuemesh_core::notification::NotificationPolicy>,
    #[serde(default, alias = "userTask")]
    user_task: Option<crate::user_tasks::RequestHint>,
    #[serde(default = "default_personal_source")]
    source: String,
    lane: Option<String>,
    dcc_lock: Option<String>,
    parent_run_id: Option<String>,
    context: Option<Value>,
    #[serde(default)]
    options: run_options::RunOptions,
}

pub(crate) fn infer_dcc_lock(
    source: &str,
    context: Option<&Value>,
    explicit: Option<&str>,
) -> Option<String> {
    if let Some(exp) = explicit.map(str::trim).filter(|s| !s.is_empty()) {
        return Some(exp.to_lowercase());
    }
    if let Some(ctx) = context {
        if let Some(lock) = ctx
            .pointer("/attrs/dcc_lock")
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
        {
            return Some(lock.trim().to_lowercase());
        }
        if let Some(refs) = ctx.pointer("/attrs/dcc_refs").and_then(Value::as_array) {
            if let Some(first_dcc) = refs
                .first()
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
            {
                return Some(first_dcc.trim().to_lowercase());
            }
        }
        if ctx.get("kind").and_then(Value::as_str) == Some("dcc") {
            if let Some(gw) = ctx
                .pointer("/attrs/gateway_session")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
            {
                return Some(format!("dcc:{gw}"));
            }
            if let Some(app) = ctx
                .get("app")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
            {
                return Some(app.trim().to_lowercase());
            }
        }
    }
    if matches!(
        source,
        "maya" | "houdini" | "blender" | "unreal" | "3dsmax" | "nuke" | "krita" | "photoshop"
    ) {
        return Some(source.to_string());
    }
    None
}

async fn personal_target(
    state: &AppState,
    session: &SessionRecord,
    id: &str,
) -> Result<crate::TaskRecord, ServerError> {
    state
        .store
        .get_task(id)
        .await?
        .filter(|task| {
            task.session_id.as_deref() == Some(&session.id) && task.agent_id == session.agent_id
        })
        .ok_or_else(|| ServerError::NotFound(id.to_owned()))
}

fn personal_admission(parent: Option<String>) -> cuemesh_persist::Admission {
    cuemesh_persist::Admission {
        parent: parent.map(|id| (id, cuemesh_persist::ABANDON.to_owned())),
        ..Default::default()
    }
}

/// These names are reserved for the coordination lanes selected by dispatcher_snapshot.
pub(crate) fn is_dispatcher_lane_name(name: &str) -> bool {
    name == "dispatcher" || name.starts_with("frontdesk_")
}

const REMEMBER_PREFIXES: [&str; 6] = [
    "记住：",
    "记住:",
    "请记住：",
    "请记住:",
    "Remember:",
    "remember:",
];
const FORGET_PREFIXES: [&str; 6] = ["忘掉：", "忘掉:", "忘记：", "忘记:", "Forget:", "forget:"];

fn has_memory_commands(content: &str) -> bool {
    content.lines().any(|line| {
        let trimmed = line.trim();
        REMEMBER_PREFIXES
            .iter()
            .chain(FORGET_PREFIXES.iter())
            .any(|prefix| trimmed.starts_with(prefix))
    })
}

pub(crate) async fn start_personal_run(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    Path(agent_id): Path<String>,
    headers: HeaderMap,
    Json(req): Json<PersonalRunRequest>,
) -> Result<(StatusCode, Json<Value>), ServerError> {
    if let Some(target) = crate::dcc_route::target(req.context.as_ref())? {
        if req
            .dcc_lock
            .as_deref()
            .is_some_and(|lock| lock.trim().to_lowercase() != target.id)
            || (req.source != "desktop" && req.source != target.app)
        {
            return Err(ServerError::DccTargetChanged);
        }
    }
    let mut options = req.options.with_notification(req.notification)?;
    let session = if options.execution.is_some() {
        let session = crate::ensure_session(&state, &personal_session_id(&agent_id)).await?;
        crate::engine_selection::authorize(
            &state,
            &mut options,
            &session,
            req.context.as_ref(),
            session.agent_id == agent_id
                && req.source == "desktop"
                && req.dcc_lock.is_none()
                && req.parent_run_id.is_none()
                && req.user_task.is_none()
                && matches!(req.lane.as_deref(), None | Some("auto" | "serial")),
        )?;
        session
    } else {
        ensure_personal_session(&state, &agent_id).await?
    };
    if let Some(parent) = req.parent_run_id.as_deref() {
        personal_target(&state, &session, parent).await?;
    }
    let source_clean: String = req
        .source
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_')
        .take(32)
        .collect();
    let effective_source = if source_clean.is_empty() {
        "desktop"
    } else {
        source_clean.as_str()
    };
    let registration = crate::user_tasks::text_registration(
        &state,
        &req.content,
        req.context.as_ref(),
        req.user_task,
        req.parent_run_id.is_none()
            && !matches!(effective_source, "schedule" | "proactive" | "autonomy"),
    )?;

    let default_kind = match effective_source {
        "maya" | "houdini" | "blender" | "unreal" | "3dsmax" | "nuke" => "dcc",
        "feishu" | "dingtalk" | "wecom" | "im" => "channel",
        "schedule" | "proactive" | "autonomy" => "runtime",
        _ => "other",
    };

    let lane_mode = req.lane.as_deref().unwrap_or("auto").trim();
    // A sanitized source cannot contain ':'. Escape only names that would
    // otherwise opt ordinary surface runs into dispatcher routing and cancellation.
    let base_surface_lane = if is_dispatcher_lane_name(effective_source) {
        format!("{}:lane:source:{effective_source}", session.id)
    } else {
        format!("{}:lane:{effective_source}", session.id)
    };
    // Reuse the receipt's lane before computing load-dependent routing. The
    // normal admission fingerprint still validates content, source and options.
    let request_key = conversations::request_key(&headers)?;
    let previous_lane = match request_key {
        Some(key) => state.store.request_thread(&session.id, key).await?,
        None => None,
    };
    let apply_memory_commands = options.execution.is_none() && previous_lane.is_none();
    let resolved_lane_id = if let Some(lane) = previous_lane.filter(|lane| match lane_mode {
        "parallel" | "worker" | "frontdesk" => {
            lane.starts_with(&format!("{}:lane:{}_", session.id, lane_mode))
        }
        "serial" => lane == &base_surface_lane,
        _ => lane == &base_surface_lane || lane.starts_with(&format!("{}:lane:live_", session.id)),
    }) {
        lane
    } else if matches!(lane_mode, "parallel" | "worker" | "frontdesk") {
        format!(
            "{}:lane:{}_{}",
            session.id,
            lane_mode,
            &Uuid::new_v4().simple().to_string()[..8]
        )
    } else if lane_mode == "serial" {
        base_surface_lane
    } else {
        let surface_busy = state
            .store
            .list_tasks()
            .await
            .unwrap_or_default()
            .iter()
            .any(|t| {
                t.session_id.as_deref() == Some(session.id.as_str())
                    && t.thread_id.as_deref() == Some(base_surface_lane.as_str())
                    && matches!(t.status.as_str(), "queued" | "running")
            });
        if surface_busy {
            format!(
                "{}:lane:live_{}",
                session.id,
                &Uuid::new_v4().simple().to_string()[..8]
            )
        } else {
            base_surface_lane
        }
    };

    let computed_dcc_lock = infer_dcc_lock(
        effective_source,
        req.context.as_ref(),
        req.dcc_lock.as_deref(),
    );
    let (local_node_id, local_node_label) =
        crate::federation::local_node_identity(&state, &agent_id);
    let enriched_context = match req.context {
        Some(Value::Object(mut map)) => {
            let valid_kind = matches!(
                map.get("kind").and_then(Value::as_str),
                Some("dcc" | "channel" | "runtime" | "browser" | "shell" | "voice" | "other")
            );
            if !valid_kind {
                map.insert("kind".to_string(), json!(default_kind));
            }
            if map
                .get("app")
                .and_then(Value::as_str)
                .is_none_or(|s| s.trim().is_empty())
            {
                map.insert("app".to_string(), json!(effective_source));
            }
            let attrs = map.entry("attrs".to_string()).or_insert_with(|| json!({}));
            if let Some(attr_obj) = attrs.as_object_mut() {
                attr_obj
                    .entry("origin_node_id".to_string())
                    .or_insert_with(|| json!(local_node_id));
                attr_obj
                    .entry("origin_node_label".to_string())
                    .or_insert_with(|| json!(local_node_label));
                attr_obj.insert("lane_id".to_string(), json!(resolved_lane_id));
                if let Some(ref lock_key) = computed_dcc_lock {
                    attr_obj.insert("dcc_lock".to_string(), json!(lock_key));
                }
                if let Some(ref parent) = req.parent_run_id {
                    attr_obj.insert("parent_run_id".to_string(), json!(parent));
                }
            }
            Some(Value::Object(map))
        }
        _ => {
            let mut attrs = serde_json::Map::new();
            attrs.insert("origin_node_id".to_string(), json!(local_node_id));
            attrs.insert("origin_node_label".to_string(), json!(local_node_label));
            attrs.insert("lane_id".to_string(), json!(resolved_lane_id));
            if let Some(ref lock_key) = computed_dcc_lock {
                attrs.insert("dcc_lock".to_string(), json!(lock_key));
            }
            if let Some(ref parent) = req.parent_run_id {
                attrs.insert("parent_run_id".to_string(), json!(parent));
            }
            Some(json!({
                "kind": default_kind,
                "app": effective_source,
                "attrs": Value::Object(attrs),
            }))
        }
    };

    // Hold the scheduler claim lock across admission and local memory updates so
    // an in-flight claim or the 500ms poll cannot claim the queued turn with stale memory.
    let claim_guard = if apply_memory_commands && has_memory_commands(&req.content) {
        Some(state.runtime_usage.lock_claims().await)
    } else {
        None
    };

    let (task, created) = conversations::admit_requested_turn(
        &state,
        &session,
        TurnRequest {
            content: &req.content,
            context: enriched_context,
            source: effective_source,
            key: request_key,
            options,
            thread_id: Some(resolved_lane_id.clone()),
            max_attempts: 1,
            run_after: None,
            runtime_fallback: None,
        },
        &personal_admission(req.parent_run_id),
        registration,
    )
    .await?;

    // Only newly admitted ordinary turns may update memory. Finish these
    // updates before releasing the claim lock and notifying the scheduler.
    let root = workspace_root(&state, &agent_id);
    if created && apply_memory_commands {
        let _ = ensure_workspace_dirs(&root);
        for line in req.content.lines() {
            let trimmed = line.trim();
            for prefix in REMEMBER_PREFIXES {
                if let Some(rest) = trimmed.strip_prefix(prefix) {
                    let _ = append_memory_fact(&root, rest, effective_source, None);
                }
            }
            for prefix in FORGET_PREFIXES {
                if let Some(rest) = trimmed.strip_prefix(prefix) {
                    let _ = forget_memory_keyword(&root, rest);
                }
            }
        }
    }
    drop(claim_guard);
    state.scheduler_notify.notify_one();

    append_trace_event(
        &root,
        "run",
        "personal.run.started",
        &format!(
            "Started personal run {} (source={effective_source}, lane={resolved_lane_id})",
            task.id
        ),
        json!({
            "run_id": task.id,
            "source": effective_source,
            "lane_id": resolved_lane_id,
            "dcc_lock": computed_dcc_lock,
        }),
    );

    let mut run_val = conversations::prompt_run(&task);
    crate::user_tasks::attach_receipt(&state, &task, &mut run_val).await?;
    run_val["personal_session_id"] = json!(session.id);
    run_val["lane_id"] = json!(resolved_lane_id);
    run_val["dcc_lock"] = json!(computed_dcc_lock);
    Ok((StatusCode::ACCEPTED, Json(run_val)))
}

pub(crate) async fn list_personal_lanes(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    Path(agent_id): Path<String>,
) -> Result<Json<Value>, ServerError> {
    let session = ensure_personal_session(&state, &agent_id).await?;
    let all_tasks = state.store.list_tasks().await?;
    let mut active_lanes = Vec::new();
    let mut recent_lanes = Vec::new();

    for t in all_tasks
        .into_iter()
        .filter(|t| t.session_id.as_deref() == Some(session.id.as_str()))
    {
        let preview: String = t
            .prompt
            .lines()
            .find(|l| !l.trim().is_empty())
            .unwrap_or("")
            .chars()
            .take(88)
            .collect();
        let dcc_lock = t
            .context
            .as_ref()
            .and_then(|c| c.pointer("/attrs/dcc_lock"))
            .and_then(Value::as_str)
            .map(str::to_string);
        let item = json!({
            "run_id": t.id,
            "lane_id": t.thread_id.clone().unwrap_or_else(|| session.id.clone()),
            "source": t.source,
            "status": t.status,
            "prompt_preview": preview,
            "dcc_lock": dcc_lock,
            "created_at": t.created_at,
            "updated_at": t.updated_at,
            "completed_at": t.completed_at,
        });
        if matches!(t.status.as_str(), "queued" | "running" | "retry_wait") {
            active_lanes.push(item);
        } else if recent_lanes.len() < 12 {
            recent_lanes.push(item);
        }
    }

    Ok(Json(json!({
        "agent_id": agent_id,
        "session_id": session.id,
        "active": active_lanes,
        "recent": recent_lanes,
    })))
}

fn default_steer_mode() -> String {
    "dispatch".to_string()
}

#[derive(Deserialize)]
pub(crate) struct SteerPersonalRunRequest {
    #[serde(
        default,
        rename = "full_access",
        alias = "fullAccess",
        deserialize_with = "crate::foreground::reject"
    )]
    _unsupported: (),
    #[serde(default)]
    note: String,
    idempotency_key: Option<String>,
    #[serde(default = "default_steer_mode")]
    mode: String,
    #[serde(default = "default_personal_source")]
    source: String,
    #[serde(default)]
    options: run_options::RunOptions,
}

pub(crate) async fn steer_personal_run(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    axum::Extension(principal): axum::Extension<cuemesh_core::platform::Principal>,
    Path((agent_id, run_id)): Path<(String, String)>,
    Json(req): Json<SteerPersonalRunRequest>,
) -> Result<(StatusCode, Json<Value>), ServerError> {
    if req.options.execution.is_some() {
        return Err(crate::engine_selection::incompatible());
    }
    let caller = run_control::Caller::new(&principal, "personal");
    if req.mode != "stop" && req.note.trim().is_empty() {
        return Err(ServerError::InvalidRequest(
            "steer note cannot be empty".into(),
        ));
    }
    let session = ensure_personal_session(&state, &agent_id).await?;
    let target_task = personal_target(&state, &session, &run_id).await?;
    if req.mode != "stop" && crate::engine_selection::selection(&target_task)?.is_some() {
        return Err(crate::engine_selection::incompatible());
    }
    let root = workspace_root(&state, &agent_id);
    let trace = |outcome: &str, result: &Value| {
        append_trace_event(
            &root,
            "run",
            "personal.run.steered",
            outcome,
            json!({"target_run_id":run_id,"mode":req.mode,"outcome":outcome,
                "run_id":result["id"],"input_id":result["input_id"],
                "cancelled_previous":result["cancelled_previous"]}),
        );
    };
    if req.mode == "stop" {
        let receipt = run_control::submit(
            &state,
            &run_id,
            caller,
            req.idempotency_key.as_deref(),
            run_control::Signal::Cancel {},
        )
        .await?;
        let stopped = personal_target(&state, &session, &run_id).await?;
        let mut result = conversations::prompt_run(&stopped);
        let accepted = receipt["outcome"] != "refused";
        let outcome = if accepted { "stopped_run" } else { "refused" };
        result["outcome"] = json!(outcome);
        result["cancelled_previous"] = json!(accepted);
        result["reason"] = receipt["reason"].clone();
        result["control"] = receipt;
        trace(outcome, &result);
        return Ok((StatusCode::ACCEPTED, Json(result)));
    }
    conversations::validate_prompt(&req.note)?;
    conversations::identifier(&req.source, "source")?;
    if let Some(key) = &req.idempotency_key {
        conversations::identifier(key, "idempotency key")?;
    }
    // Forward uses submit's receipt-first lookup, even while new inputs are fenced.
    if req.mode == "forward" {
        let key = req
            .idempotency_key
            .clone()
            .unwrap_or_else(|| Uuid::new_v4().to_string());
        let mut result = steer::forward(&state, &target_task.id, caller, &req.note, &key).await?;
        let outcome = match result["outcome"].as_str() {
            Some("steered") => "forwarded_to_run",
            Some("refused") => "refused",
            _ => "queued",
        };
        result["delivery"] = result["outcome"].clone();
        result["outcome"] = json!(outcome);
        result["id"] = json!(target_task.id);
        result["personal_session_id"] = json!(session.id);
        result["lane_id"] = json!(target_task.thread_id);
        result["steered_from_run_id"] = json!(run_id);
        result["cancelled_previous"] = json!(false);
        trace(outcome, &result);
        return Ok((StatusCode::ACCEPTED, Json(result)));
    }
    if req.mode != "preempt" {
        let result = dispatch::submit(&state, &session, &run_id, &req).await?;
        trace(result["outcome"].as_str().unwrap_or("refused"), &result);
        return Ok((StatusCode::ACCEPTED, Json(result)));
    }
    // Validate the exact replacement before committing the stop. Two concurrent
    // retries must prepare the same lane and share the same intake receipt.
    let key = req
        .idempotency_key
        .clone()
        .unwrap_or_else(|| Uuid::new_v4().to_string());
    let replacement_id = conversations::digest(&json!([&run_id, &key]));
    let replacement_key = format!("preempt:{replacement_id}");
    let new_lane = format!("{}:lane:steer_{}", session.id, &replacement_id[..16]);
    let signal = run_control::Signal::Preempt {
        note: req.note.clone(),
        source: req.source.clone(),
        options: json!(req.options),
    };
    let control = caller.control(&state, &run_id, Some(&key), &signal)?;
    let replay = state.store.control_receipt(&control).await?;
    if let Some(receipt) = replay.as_ref().filter(|r| r["outcome"] == "refused") {
        return Ok((StatusCode::ACCEPTED, Json(receipt.clone())));
    }
    crate::sync::ensure_session_home(&state, &session.id).await?;
    if replay.is_none()
        && state.store.session_resume(&session.id).await?["needs_reconciliation"] == true
    {
        return Err(ServerError::ReconciliationRequired(run_id));
    }
    let original_preview: String = target_task.prompt.chars().take(360).collect();
    let steered_prompt = format!(
            "[实时插话纠偏 · 接续已中断任务 {run_id}]\n原任务目标：{original_preview}\n\n用户最新实时调整指令：{}\n\n请立即按最新调整后的方向推进，并先给出一句简明的纠偏反馈与建议。",
            req.note.trim()
        );
    let (local_node_id, local_node_label) =
        crate::federation::local_node_identity(&state, &agent_id);
    // Validate the replacement, including its final size and runtime policy,
    // before stopping the selected task.
    let admission = personal_admission(Some(run_id.clone()));
    let prepared = conversations::prepare_turn(
        &state,
        &session,
        TurnRequest {
            content: &steered_prompt,
            context: Some(json!({
                "kind": "other",
                "app": req.source,
                "attrs": {
                    "origin_node_id": local_node_id,
                    "origin_node_label": local_node_label,
                    "lane_id": new_lane,
                    "parent_run_id": run_id,
                    "steer_mode": req.mode,
                }
            })),
            source: &req.source,
            key: Some(&replacement_key),
            options: req.options,
            thread_id: Some(new_lane.clone()),
            max_attempts: 1,
            run_after: None,
            runtime_fallback: None,
        },
        &admission,
    )
    .await?;
    let receipt = run_control::submit_control(&state, control, Some(&key), signal).await?;
    if receipt["outcome"] == "refused" {
        trace("refused", &receipt);
        return Ok((StatusCode::ACCEPTED, Json(receipt)));
    }
    let (task, provenance) = prepared
        .commit(&state, Some(&replacement_key), &admission)
        .await?;
    crate::session_provenance::record_provenance_if_absent(&state, provenance).await?;
    state.scheduler_notify.notify_one();

    let mut run_val = conversations::prompt_run(&task);
    run_val["personal_session_id"] = json!(session.id);
    run_val["lane_id"] = json!(new_lane);
    run_val["steered_from_run_id"] = json!(run_id);
    run_val["cancelled_previous"] = json!(true);
    run_val["control"] = receipt;
    run_val["outcome"] = json!("preempt");
    trace("preempt", &run_val);
    Ok((StatusCode::ACCEPTED, Json(run_val)))
}
