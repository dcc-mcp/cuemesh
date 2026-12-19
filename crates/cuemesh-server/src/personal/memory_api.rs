use super::types::default_personal_source;
use super::workspace::*;
use crate::{
    custom_agents, redact_secrets, settings, settings::validate_profile, ServerError,
};
use axum::extract::{Path, Query};
use axum::http::StatusCode;
use axum::Json;
use chrono::Utc;
use serde::Deserialize;
use serde_json::{json, Value};
use std::fs;

pub(crate) async fn memory_records(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    principal: Option<axum::Extension<cuemesh_core::platform::Principal>>,
    headers: axum::http::HeaderMap,
    Path(agent): Path<String>,
    Json(req): Json<crate::memory_provider::Request>,
) -> Result<impl axum::response::IntoResponse, ServerError> {
    let result =
        crate::memory_provider::execute(&state, principal.as_deref(), &headers, &agent, req)
            .await?;
    Ok((
        [(axum::http::header::CACHE_CONTROL, "private, no-store")],
        Json(result),
    ))
}

#[derive(Deserialize)]
pub(crate) struct PutPersonalIdentityRequest {
    name: String,
    role: Option<String>,
    character: Option<String>,
    vibe: Option<String>,
    description: Option<String>,
}

pub(crate) async fn put_personal_identity(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    Path(agent_id): Path<String>,
    Json(req): Json<PutPersonalIdentityRequest>,
) -> Result<Json<Value>, ServerError> {
    // An identity name is written into several single-line Markdown fields.
    // Reject embedded line breaks so `parse_identity_name` cannot read back a
    // different value than the profile stores.
    let clean_name = req.name.trim();
    if clean_name.is_empty() || clean_name.chars().any(|c| c == '\n' || c == '\r') {
        return Err(ServerError::InvalidRequest(
            "identity name must be a single non-empty line".into(),
        ));
    }
    // Validate the profile fields we are about to write before touching the
    // workspace, so an invalid field cannot leave a partial rename behind.
    // The field order matches profile PATCH: name, avatar, description,
    // instructions (the identity PUT writes name + description only).
    validate_profile([Some(&req.name), None, req.description.as_ref(), None])?;

    // Serialize the whole update for this agent: the workspace rename and the
    // profile commit must not interleave with another identity PUT, or an older
    // request could commit its profile name after a newer workspace write.
    let identity_guard = state.identity_lock(&agent_id).await;
    let _identity_guard = identity_guard.lock().await;
    let root = workspace_root(&state, &agent_id);
    ensure_workspace_dirs(&root)?;

    // Resolve every profile input before mutating the workspace. If the
    // settings read or profile lookup fails, the operation stays retryable and
    // never reports `profile_synced: true` for a partially applied rename.
    let (revision, current_settings) = state
        .store
        .settings(&format!("agent:{agent_id}"))
        .await?;
    let directory = custom_agents::for_agent(&state, &agent_id).await?;
    let (_, manifest_view) =
        settings::profile_in_directory(&state, &directory, &agent_id).await?;

    let (synced_name, memory_sync) = sync_identity_across_memory(&root, &req.name)?;
    let identity_path = root.join("IDENTITY.md");
    if req.role.is_some() || req.character.is_some() || req.vibe.is_some() {
        let current = fs::read_to_string(&identity_path).unwrap_or_default();
        let mut lines: Vec<String> = current.lines().map(str::to_string).collect();
        for (label, val_opt) in [
            ("Role", req.role.as_deref()),
            ("Character", req.character.as_deref()),
            ("Vibe", req.vibe.as_deref()),
        ] {
            if let Some(val) = val_opt.map(str::trim).filter(|s| !s.is_empty()) {
                let prefix = format!("- **{label}**:");
                if let Some(existing) = lines
                    .iter_mut()
                    .find(|l| l.trim_start().starts_with(&prefix))
                {
                    *existing = format!("{prefix} {val}");
                } else {
                    lines.push(format!("{prefix} {val}"));
                }
            }
        }
        atomic_write(
            &identity_path,
            &format!("{}\n", lines.join("\n").trim_end()),
        )?;
    }

    // Keep CueMesh agent profile settings aligned so every downstream turn & client view
    // reflects the renamed companion immediately.
    // Start from the effective profile, not just stored overrides: when a
    // manifest fallback mentions the old name and no override exists, the
    // runtime would otherwise keep serving the stale text. Rewrite both the
    // memory name and the effective pre-rename profile name (they can differ).
    let mut prev_names: Vec<String> = Vec::new();
    if let Some(name) = memory_sync["previous_name"]
        .as_str()
        .filter(|s| !s.is_empty())
    {
        prev_names.push(name.to_string());
    }
    if let Some(name) = manifest_view
        .name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        // Keep case-distinct spellings: `NOVA` in memory and `Nova` in the
        // profile are two different rewrite targets, not duplicates.
        if !prev_names.iter().any(|n| n == name) {
            prev_names.push(name.to_string());
        }
    }

    let mut patch = serde_json::Map::new();
    patch.insert("name".into(), json!(synced_name));
    match req
        .description
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        // An explicitly requested description stays authoritative.
        Some(desc) => {
            patch.insert("description".into(), json!(desc));
        }
        None if !prev_names.is_empty() => {
            let effective_desc = current_settings["description"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .or_else(|| manifest_view.description.clone());
            if let Some(effective_desc) = effective_desc {
                let rewritten =
                    replace_self_name_in_prose(&effective_desc, &prev_names, &synced_name);
                if rewritten != effective_desc {
                    patch.insert("description".into(), json!(rewritten));
                }
            }
        }
        None => {}
    }
    if !prev_names.is_empty() {
        let effective_inst = current_settings["instructions"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .or_else(|| manifest_view.instructions.clone());
        if let Some(effective_inst) = effective_inst {
            let rewritten =
                replace_self_name_in_prose(&effective_inst, &prev_names, &synced_name);
            if rewritten != effective_inst {
                patch.insert("instructions".into(), json!(rewritten));
            }
        }
    }

    // Validate the effective patch with the same field limits as PATCH before
    // committing, so a rewritten description cannot exceed persistence limits.
    let eff_name = patch.get("name").and_then(Value::as_str).map(str::to_string);
    let eff_desc = patch
        .get("description")
        .and_then(Value::as_str)
        .map(str::to_string);
    let eff_inst = patch
        .get("instructions")
        .and_then(Value::as_str)
        .map(str::to_string);
    validate_profile([eff_name.as_ref(), None, eff_desc.as_ref(), eff_inst.as_ref()])?;
    let profile_synced = state
        .store
        .merge_settings(&format!("agent:{agent_id}"), revision, Value::Object(patch))
        .await
        .is_ok();

    let identity_md = fs::read_to_string(&identity_path).unwrap_or_default();
    Ok(Json(json!({
        "ok": true,
        "agent_id": agent_id,
        "identity_name": synced_name,
        "identity_md": identity_md,
        "identity_updated_at": file_mtime_iso(&identity_path),
        "profile_synced": profile_synced,
        "memory_sync": memory_sync,
    })))
}

pub(crate) async fn get_memory_overview(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    Path(agent_id): Path<String>,
) -> Result<Json<Value>, ServerError> {
    let root = workspace_root(&state, &agent_id);
    ensure_workspace_dirs(&root)?;

    // Hold the same lock as PUT while checking/adopting the manifest name AND
    // while snapshotting the identity documents. A rename cannot commit between
    // these reads, so the response never mixes a new name with an old fact.
    let identity_guard = state.identity_lock(&agent_id).await;
    let _guard = identity_guard.lock().await;

    let mem_path = root.join("MEMORY.md");
    let identity_path = root.join("IDENTITY.md");
    let soul_path = root.join("SOUL.md");
    let heartbeat_path = root.join("HEARTBEAT.md");

    // Validate the manifest name before it reaches the shared write boundary.
    // A failed adoption is surfaced in the response rather than silently
    // returning a mismatched identity/memory snapshot.
    let mut adoption_error: Option<String> = None;
    if let Ok(dir) = custom_agents::for_agent(&state, &agent_id).await {
        if let Ok(manifest_agent) = dir.agent(&agent_id) {
            let manifest_name = manifest_agent.name.as_deref().unwrap_or_default().trim();
            if !manifest_name.is_empty() {
                // Re-read the current name under the lock.
                let cur_id = fs::read_to_string(&identity_path).unwrap_or_default();
                let cur_name = parse_identity_name(&cur_id);
                // A non-empty stored name override means the user explicitly
                // chose a name (including an explicit `DCC Buddy`); leave it
                // untouched. Without an override the current name is an
                // untouched generated default that may adopt the manifest.
                let explicit_choice = state
                    .store
                    .settings(&format!("agent:{agent_id}"))
                    .await
                    .ok()
                    .and_then(|(_, s)| {
                        s["name"]
                            .as_str()
                            .filter(|v| !v.trim().is_empty())
                            .map(str::to_string)
                    });
                let generated_default = cur_name.eq_ignore_ascii_case(DEFAULT_PERSONAL_NAME)
                    || cur_name.eq_ignore_ascii_case(LEGACY_PERSONAL_NAME);
                // Any distinct nonblank single-line target is valid, including
                // `DCC Buddy` when migrating a legacy `Voxy` workspace.
                if generated_default
                    && explicit_choice.is_none()
                    && !manifest_name.eq_ignore_ascii_case(&cur_name)
                    && !manifest_name.chars().any(|c| c == '\n' || c == '\r')
                {
                    // Surface a failed adoption instead of hiding it: callers
                    // should know the identity did not fully synchronize.
                    if let Err(err) = sync_identity_name(&root, manifest_name) {
                        adoption_error = Some(err.to_string());
                    }
                }
            }
        }
    }

    let raw_mem = fs::read_to_string(&mem_path).unwrap_or_default();
    let identity_md = fs::read_to_string(&identity_path).unwrap_or_default();
    let soul_md = fs::read_to_string(&soul_path).unwrap_or_default();
    let heartbeat_md = fs::read_to_string(&heartbeat_path).unwrap_or_default();

    let gauge = compute_gauge(&raw_mem);
    let topics = list_topics(&root);
    let episodes = load_episodes(&root);
    let proactive = load_proactive_config(&root);
    let schedules = load_schedules(&root);
    let autonomy_tasks = load_autonomy_tasks(&root);
    let sensor_state = load_sensor_state(&root);
    let federation = crate::federation::get_status_value(&state, &agent_id).await;

    let mut logs = Vec::new();
    if let Ok(entries) = fs::read_dir(root.join("memory").join("log")) {
        for e in entries.flatten() {
            if let Some(name) = e.path().file_name().and_then(|s| s.to_str()) {
                if name.ends_with(".md") {
                    logs.push(format!("memory/log/{name}"));
                }
            }
        }
    }
    logs.sort();
    logs.reverse();

    Ok(Json(json!({
        "agent_id": agent_id,
        "identity_name": parse_identity_name(&identity_md),
        "workspace_path": root.display().to_string(),
        "gauge": gauge,
        "memory_md": raw_mem,
        "memory_updated_at": file_mtime_iso(&mem_path),
        "identity_md": identity_md,
        "identity_updated_at": file_mtime_iso(&identity_path),
        "soul_md": soul_md,
        "soul_updated_at": file_mtime_iso(&soul_path),
        "heartbeat_md": heartbeat_md,
        "heartbeat_updated_at": file_mtime_iso(&heartbeat_path),
        "hash": sha256_hex(&raw_mem),
        "topics": topics,
        "logs": logs,
        "episodes": episodes,
        "proactive": proactive,
        "schedules": schedules,
        "autonomy_tasks": autonomy_tasks,
        "sensor_state": sensor_state,
        "federation": federation,
        "identity_adoption_error": adoption_error,
    })))
}

#[derive(Deserialize)]
pub(crate) struct MemoryFileQuery {
    path: String,
}

pub(crate) async fn read_memory_file(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    Path(agent_id): Path<String>,
    Query(query): Query<MemoryFileQuery>,
) -> Result<Json<Value>, ServerError> {
    let root = workspace_root(&state, &agent_id);
    ensure_workspace_dirs(&root)?;
    let full = resolve_safe_memory_file(&root, &query.path)?;
    let text = fs::read_to_string(&full).unwrap_or_default();
    Ok(Json(json!({
        "path": query.path,
        "text": text,
        "hash": sha256_hex(&text),
        "bytes": text.len(),
        "updated_at": file_mtime_iso(&full),
    })))
}

#[derive(Deserialize)]
pub(crate) struct WriteMemoryFileRequest {
    path: String,
    text: String,
    expected_hash: Option<String>,
}

pub(crate) async fn write_memory_file(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    Path(agent_id): Path<String>,
    Json(req): Json<WriteMemoryFileRequest>,
) -> Result<(StatusCode, Json<Value>), ServerError> {
    let root = workspace_root(&state, &agent_id);
    ensure_workspace_dirs(&root)?;
    let full = resolve_safe_memory_file(&root, &req.path)?;
    // Take the guard before reading for the hash comparison: otherwise a
    // rename can write between the check and the write, and this save would
    // clobber it while still passing the stale hash. Hold it through the save.
    let memory_lock = memory_mutation_guard(&root);
    let _memory_guard = memory_lock.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(expected) = req.expected_hash.as_deref().filter(|s| !s.is_empty()) {
        if full.exists() {
            let current = fs::read_to_string(&full).unwrap_or_default();
            let curr_hash = sha256_hex(&current);
            if curr_hash != expected {
                return Ok((
                    StatusCode::CONFLICT,
                    Json(json!({
                        "error": "Memory file changed concurrently while you were editing",
                        "current_text": current,
                        "current_hash": curr_hash,
                    })),
                ));
            }
        }
    }
    atomic_write(&full, &req.text)?;
    let saved = fs::read_to_string(&full).unwrap_or_default();
    append_trace_event(
        &root,
        "memory",
        "memory.file_edited",
        &format!("Edited {} ({} bytes)", req.path, saved.len()),
        json!({ "path": req.path, "bytes": saved.len() }),
    );
    Ok((
        StatusCode::OK,
        Json(json!({
            "ok": true,
            "path": req.path,
            "hash": sha256_hex(&saved),
            "updated_at": file_mtime_iso(&full),
            "gauge": compute_gauge(&fs::read_to_string(root.join("MEMORY.md")).unwrap_or_default()),
        })),
    ))
}

pub(crate) async fn delete_memory_file(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    Path(agent_id): Path<String>,
    Query(query): Query<MemoryFileQuery>,
) -> Result<Json<Value>, ServerError> {
    if matches!(
        query.path.trim(),
        "MEMORY.md" | "IDENTITY.md" | "SOUL.md" | "HEARTBEAT.md"
    ) {
        return Err(ServerError::InvalidRequest(
            "Core identity/soul/memory files cannot be deleted; edit their contents instead".into(),
        ));
    }
    let root = workspace_root(&state, &agent_id);
    let full = resolve_safe_memory_file(&root, &query.path)?;
    if full.exists() {
        let _ = fs::remove_file(&full);
        append_trace_event(
            &root,
            "memory",
            "memory.file_deleted",
            &format!("Deleted {}", query.path),
            json!({ "path": query.path }),
        );
    }
    Ok(Json(json!({ "ok": true, "deleted": query.path })))
}

#[derive(Deserialize)]
pub(crate) struct UpdateMemoryRequest {
    action: String,
    content: String,
    #[serde(default = "default_personal_source")]
    source: String,
    topic: Option<String>,
    until: Option<String>,
    /// Optional L2 provenance pointer (e.g. `msg_xxx` or `node_pc8#seq42`) attached to L0 cache entry.
    #[serde(default)]
    source_event_id: Option<String>,
    /// Optional keyword/fragment to invalidate an older L0 cached fact before writing the new one.
    #[serde(default)]
    supersedes: Option<String>,
}

pub(crate) async fn update_memory(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    Path(agent_id): Path<String>,
    Json(req): Json<UpdateMemoryRequest>,
) -> Result<Json<Value>, ServerError> {
    let root = workspace_root(&state, &agent_id);
    ensure_workspace_dirs(&root)?;
    match req.action.as_str() {
        "remember" => {
            let invalidated = if let Some(old_kw) = req
                .supersedes
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                forget_memory_keyword(&root, old_kw)?
            } else {
                0
            };
            let content_with_ref = match req
                .source_event_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                Some(ev_ref) => format!("{} · ref:{ev_ref}", req.content.trim()),
                None => req.content.clone(),
            };
            let gauge =
                append_memory_fact(&root, &content_with_ref, &req.source, req.until.as_deref())?;
            Ok(Json(json!({
                "ok": true,
                "action": "remember",
                "invalidated": invalidated,
                "source_event_id": req.source_event_id,
                "gauge": gauge,
            })))
        }
        "forget" => {
            let removed = forget_memory_keyword(&root, &req.content)?;
            Ok(Json(
                json!({ "ok": true, "action": "forget", "removed": removed }),
            ))
        }
        "topic" => {
            let slug: String = req
                .topic
                .unwrap_or_else(|| "notes".to_string())
                .chars()
                .filter(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_')
                .take(48)
                .collect();
            let rel = format!(
                "memory/{}.md",
                if slug.is_empty() { "notes" } else { &slug }
            );
            let full = resolve_safe_memory_file(&root, &rel)?;
            // Serialize the topic append's read–modify–write with the identity
            // cascade's topic rewrites so neither clobbers the other.
            let memory_lock = memory_mutation_guard(&root);
            let _memory_guard = memory_lock.lock().unwrap_or_else(|e| e.into_inner());
            let mut txt = fs::read_to_string(&full).unwrap_or_else(|_| {
                format!("# {}\n\n", if slug.is_empty() { "notes" } else { &slug })
            });
            txt.push_str(&format!(
                "- {} · [{}] {}\n",
                Utc::now().format("%Y-%m-%d"),
                req.source,
                redact_secrets(req.content.trim())
            ));
            atomic_write(&full, &txt)?;
            append_trace_event(
                &root,
                "memory",
                "memory.topic_appended",
                &format!("Appended note to {rel} from [{}]", req.source),
                json!({ "path": rel, "source": req.source }),
            );
            Ok(Json(json!({ "ok": true, "action": "topic", "path": rel })))
        }
        other => Err(ServerError::InvalidRequest(format!(
            "unsupported memory action: {other}"
        ))),
    }
}

#[derive(Deserialize, Default)]
pub(crate) struct TracesQuery {
    limit: Option<usize>,
}

pub(crate) async fn get_personal_traces(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    Path(agent_id): Path<String>,
    Query(q): Query<TracesQuery>,
) -> Result<Json<Value>, ServerError> {
    let root = workspace_root(&state, &agent_id);
    let trace_path = root.join("trace.jsonl");
    let limit = q.limit.unwrap_or(120).clamp(1, 500);
    let mut items: Vec<Value> = Vec::new();
    if let Ok(raw) = fs::read_to_string(&trace_path) {
        for line in raw.lines().rev().take(limit) {
            if let Ok(v) = serde_json::from_str::<Value>(line) {
                items.push(v);
            }
        }
    }
    Ok(Json(json!({
        "agent_id": agent_id,
        "trace_file": trace_path.display().to_string(),
        "items": items,
    })))
}

#[derive(Deserialize, Default)]
pub(crate) struct MemorySearchQuery {
    q: String,
    #[serde(default)]
    limit: Option<usize>,
    #[serde(default)]
    all_sessions: Option<bool>,
}

/// Closed-loop L1/L2 FTS5 full-text search over the immutable message log.
pub(crate) async fn search_memory_fts(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    Path(agent_id): Path<String>,
    Query(q): Query<MemorySearchQuery>,
) -> Result<Json<Value>, ServerError> {
    let session_scope = if q.all_sessions.unwrap_or(false) {
        None
    } else {
        Some(personal_session_id(&agent_id))
    };
    let limit = q.limit.unwrap_or(20).clamp(1, 100);
    let hits = state
        .store
        .search_messages_fts(session_scope.as_deref(), &q.q, limit)
        .await?;
    Ok(Json(json!({
        "ok": true,
        "agent_id": agent_id,
        "session_scope": session_scope,
        "query": q.q,
        "total": hits.len(),
        "hits": hits,
    })))
}

#[derive(Deserialize)]
pub(crate) struct MemoryReadQuery {
    #[serde(default)]
    session_id: Option<String>,
    from_seq: i64,
    to_seq: i64,
    #[serde(default)]
    limit: Option<usize>,
}

/// Closed-loop L2 verbatim window read (`from_seq..=to_seq`) directly from the immutable log.
pub(crate) async fn read_memory_window(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    Path(agent_id): Path<String>,
    Query(q): Query<MemoryReadQuery>,
) -> Result<Json<Value>, ServerError> {
    let session_id = q
        .session_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| personal_session_id(&agent_id));
    let limit = q.limit.unwrap_or(50).clamp(1, 200);
    let messages = state
        .store
        .read_message_window(&session_id, q.from_seq, q.to_seq, limit)
        .await?;
    Ok(Json(json!({
        "ok": true,
        "agent_id": agent_id,
        "session_id": session_id,
        "from_seq": q.from_seq,
        "to_seq": q.to_seq,
        "total_returned": messages.len(),
        "messages": messages,
    })))
}

#[derive(Deserialize)]
pub(crate) struct MemorySqlQueryRequest {
    sql: String,
    #[serde(default)]
    limit: Option<usize>,
}

/// Closed-loop L2 strictly read-only SQL query over safe memory/event tables.
pub(crate) async fn query_memory_sql(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    Path(agent_id): Path<String>,
    Json(req): Json<MemorySqlQueryRequest>,
) -> Result<Json<Value>, ServerError> {
    let limit = req.limit.unwrap_or(50).clamp(1, 200);
    let result = state
        .store
        .query_memory_readonly(&req.sql, limit)
        .await
        .map_err(|e| ServerError::InvalidRequest(e.to_string()))?;
    Ok(Json(json!({
        "ok": true,
        "agent_id": agent_id,
        "result": result,
    })))
}
