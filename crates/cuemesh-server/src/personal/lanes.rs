use super::types::default_personal_source;
use super::workspace::*;
use crate::{
    conversations, custom_agents, enqueue_turn, now, request_cancel, run_options, terminal,
    AppState, MessageRecord, ServerError, SessionRecord, TurnRequest,
};
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::Json;
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::HashSet;
use std::fs;
use uuid::Uuid;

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
    State(state): State<AppState>,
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
    content: String,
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

pub(crate) async fn start_personal_run(
    State(state): State<AppState>,
    Path(agent_id): Path<String>,
    headers: HeaderMap,
    Json(req): Json<PersonalRunRequest>,
) -> Result<(StatusCode, Json<Value>), ServerError> {
    let session = ensure_personal_session(&state, &agent_id).await?;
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

    let root = workspace_root(&state, &agent_id);
    let _ = ensure_workspace_dirs(&root);
    for line in req.content.lines() {
        let trimmed = line.trim();
        for prefix in [
            "记住：",
            "记住:",
            "请记住：",
            "请记住:",
            "Remember:",
            "remember:",
        ] {
            if let Some(rest) = trimmed.strip_prefix(prefix) {
                let _ = append_memory_fact(&root, rest, effective_source, None);
            }
        }
        for prefix in ["忘掉：", "忘掉:", "忘记：", "忘记:", "Forget:", "forget:"] {
            if let Some(rest) = trimmed.strip_prefix(prefix) {
                let _ = forget_memory_keyword(&root, rest);
            }
        }
    }

    let default_kind = match effective_source {
        "maya" | "houdini" | "blender" | "unreal" | "3dsmax" | "nuke" => "dcc",
        "feishu" | "dingtalk" | "wecom" | "im" => "channel",
        "schedule" | "proactive" | "autonomy" => "runtime",
        _ => "other",
    };

    let lane_mode = req.lane.as_deref().unwrap_or("auto").trim();
    let base_surface_lane = format!("{}:lane:{effective_source}", session.id);
    let resolved_lane_id = if matches!(lane_mode, "parallel" | "worker" | "frontdesk") {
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

    let task = enqueue_turn(
        &state,
        &session,
        TurnRequest {
            content: &req.content,
            context: enriched_context,
            source: effective_source,
            key: conversations::request_key(&headers)?,
            options: req.options,
            thread_id: Some(resolved_lane_id.clone()),
            max_attempts: 1,
            run_after: None,
        },
    )
    .await?;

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
    run_val["personal_session_id"] = json!(session.id);
    run_val["lane_id"] = json!(resolved_lane_id);
    run_val["dcc_lock"] = json!(computed_dcc_lock);
    Ok((StatusCode::ACCEPTED, Json(run_val)))
}

pub(crate) async fn list_personal_lanes(
    State(state): State<AppState>,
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
    "preempt".to_string()
}

#[derive(Deserialize)]
pub(crate) struct SteerPersonalRunRequest {
    note: String,
    #[serde(default = "default_steer_mode")]
    mode: String,
    #[serde(default = "default_personal_source")]
    source: String,
    #[serde(default)]
    options: run_options::RunOptions,
}

pub(crate) async fn steer_personal_run(
    State(state): State<AppState>,
    Path((agent_id, run_id)): Path<(String, String)>,
    Json(req): Json<SteerPersonalRunRequest>,
) -> Result<(StatusCode, Json<Value>), ServerError> {
    if req.note.trim().is_empty() {
        return Err(ServerError::InvalidRequest(
            "steer note cannot be empty".into(),
        ));
    }
    let session = ensure_personal_session(&state, &agent_id).await?;
    let target_task = state
        .store
        .get_task(&run_id)
        .await?
        .ok_or_else(|| ServerError::NotFound(run_id.clone()))?;
    let original_preview: String = target_task.prompt.chars().take(360).collect();

    let mut cancelled_previous = false;
    if req.mode == "preempt" && !terminal(&target_task.status) {
        let _ = request_cancel(&state, &run_id).await;
        cancelled_previous = true;
    }

    let steered_prompt = if cancelled_previous {
        format!(
            "[实时插话纠偏 · 接续已中断任务 {run_id}]\n原任务目标：{original_preview}\n\n用户最新实时调整指令：{}\n\n请立即按最新调整后的方向推进，并先给出一句简明的纠偏反馈与建议。",
            req.note.trim()
        )
    } else {
        format!(
            "[并行实时沟通 · 后台任务 {run_id} 仍在运行]\n后台正在执行：{original_preview}\n\n用户实时插话：{}\n\n请在不阻塞后台任务的前提下，立即回应用户的最新想法并提供可操作建议。",
            req.note.trim()
        )
    };

    let new_lane = format!(
        "{}:lane:steer_{}",
        session.id,
        &Uuid::new_v4().simple().to_string()[..8]
    );
    let (local_node_id, local_node_label) =
        crate::federation::local_node_identity(&state, &agent_id);
    let task = enqueue_turn(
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
            key: None,
            options: req.options,
            thread_id: Some(new_lane.clone()),
            max_attempts: 1,
            run_after: None,
        },
    )
    .await?;

    let root = workspace_root(&state, &agent_id);
    append_trace_event(
        &root,
        "run",
        "personal.run.steered",
        &format!(
            "Mid-flight steer ({}) on {} -> spawned {}",
            req.mode, run_id, task.id
        ),
        json!({
            "target_run_id": run_id,
            "new_run_id": task.id,
            "mode": req.mode,
            "cancelled_previous": cancelled_previous,
        }),
    );

    let mut run_val = conversations::prompt_run(&task);
    run_val["personal_session_id"] = json!(session.id);
    run_val["lane_id"] = json!(new_lane);
    run_val["steered_from_run_id"] = json!(run_id);
    run_val["cancelled_previous"] = json!(cancelled_previous);
    Ok((StatusCode::ACCEPTED, Json(run_val)))
}
