use super::*;
use serde_json::Map;

const MODE_MANAGED: &str = "cuemesh-managed";
const MAX_SUBAGENT_CHILDREN: usize = 8;
const MAX_FORK_MESSAGES: usize = 1000;

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct SubagentRecipient {
    pub(super) agent_id: String,
    pub(super) label: String,
    pub(super) task: String,
    #[serde(default)]
    pub(super) instructions: String,
    #[serde(default)]
    pub(super) skill_ids: Vec<String>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub(super) struct SubagentAssignmentOptions {
    pub(super) model: Option<String>,
    pub(super) effort: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct StartProposalInput {
    proposal_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct AssignSubagentInput {
    key: String,
    recipient: SubagentRecipient,
    #[serde(default)]
    options: Option<SubagentAssignmentOptions>,
    #[serde(default)]
    dcc_source_run_id: Option<String>,
    /// ADR 0006: the parent-session run that delegates this work. Cancelling it
    /// cancels the child.
    #[serde(default)]
    parent_run_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ForkSessionInput {
    agent_id: String,
    key: String,
    #[serde(default)]
    through_seq: Option<i64>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct StoredChildRecord {
    proposal_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    assign_key: Option<String>,
    agent_id: String,
    session_id: String,
    run_id: String,
    label: String,
    #[serde(default)]
    effective_skill_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    dcc_read_scope: Option<Value>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
struct StoredParentSubagents {
    #[serde(default)]
    children: Vec<StoredChildRecord>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct StoredChildMetadata {
    parent_session_id: String,
    proposal_id: String,
    label: String,
    #[serde(default)]
    instructions: String,
    #[serde(default)]
    effective_skill_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    dcc_read_scope: Option<Value>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct StoredForkRecord {
    session_id: String,
    agent_id: String,
    through_seq: Option<i64>,
    copied_messages: usize,
}

#[derive(Deserialize)]
struct ParsedSubagentPlan {
    children: Vec<SubagentRecipient>,
}

fn parent_settings_key(session_id: &str) -> String {
    format!("session:{session_id}:subagents")
}

fn child_settings_key(session_id: &str) -> String {
    format!("session:{session_id}:subagent")
}

fn fork_settings_key(session_id: &str) -> String {
    format!("session:{session_id}:forks")
}

pub(super) fn is_delegation_parent(agent: &cuemesh_manifest::AgentManifest) -> bool {
    agent
        .entrypoints
        .get("acp")
        .and_then(|ep| ep.extra.get("delegation_parent"))
        .and_then(Value::as_bool)
        == Some(true)
}

pub(super) fn is_delegation_target(agent: &cuemesh_manifest::AgentManifest) -> bool {
    agent
        .entrypoints
        .get("acp")
        .and_then(|ep| ep.extra.get("delegation_target"))
        .and_then(Value::as_bool)
        == Some(true)
}

pub(super) fn runtime_capabilities(agent: &cuemesh_manifest::AgentManifest) -> Value {
    let parent = is_delegation_parent(agent);
    let target = is_delegation_target(agent);
    let dcc_read_target = agent.entrypoints.get("acp").is_some_and(|ep| {
        ep.extra
            .get("delegation_dcc_read_target")
            .and_then(Value::as_bool)
            == Some(true)
            || ep.extra.contains_key("studio_dcc_agent")
    });
    let assignment_options = target && agent.entrypoints.get("acp").is_some_and(is_claude_cli);
    json!({
        "parent": parent,
        "target": target,
        "dcc_read_target": dcc_read_target,
        "assignment_options": assignment_options,
    })
}

pub(super) fn prompt_guidance_ids(
    directory: &Directory,
    agent_id: &str,
) -> Result<Vec<String>, ServerError> {
    let declared = directory.skills(agent_id)?;
    let mut ids = Vec::new();
    for item in declared.items.unwrap_or_default() {
        if !item.enabled {
            continue;
        }
        if directory
            .set()
            .skill_catalog(&item.id)
            .and_then(|entry| entry.prompt_guidance.as_deref())
            .is_some_and(|guidance| !guidance.trim().is_empty())
        {
            ids.push(item.id);
        }
    }
    Ok(ids)
}

async fn load_child_metadata(
    state: &AppState,
    session_id: &str,
) -> Result<Option<StoredChildMetadata>, ServerError> {
    let (_, raw) = state
        .store
        .settings(&child_settings_key(session_id))
        .await?;
    if raw.is_null() || raw.as_object().is_some_and(Map::is_empty) {
        return Ok(None);
    }
    Ok(serde_json::from_value::<StoredChildMetadata>(raw).ok())
}

pub(super) async fn augment_claude_instructions(
    state: &AppState,
    directory: &Directory,
    agent: &cuemesh_manifest::AgentManifest,
    session_id: Option<&str>,
    selected_skill_ids: Option<&[String]>,
    base: Option<String>,
) -> Result<Option<String>, ServerError> {
    let child_meta = match session_id {
        Some(sid) => load_child_metadata(state, sid).await?,
        None => None,
    };

    let mut sections: Vec<String> = Vec::new();
    if let Some(base) = base.filter(|s| !s.trim().is_empty()) {
        sections.push(base);
    }

    if let Some(meta) = &child_meta {
        if !meta.instructions.trim().is_empty() {
            sections.push(meta.instructions.trim().to_owned());
        }
    }

    let effective_skills: &[String] = if let Some(selected) = selected_skill_ids {
        selected
    } else if let Some(meta) = &child_meta {
        &meta.effective_skill_ids
    } else {
        &[]
    };

    for skill_id in effective_skills {
        if let Some(guidance) = directory
            .set()
            .skill_catalog(skill_id)
            .and_then(|entry| entry.prompt_guidance.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            sections.push(format!("[Skill guidance: {skill_id}]\n{guidance}"));
        }
    }

    if child_meta.is_none() && is_delegation_parent(agent) {
        let candidates: Vec<String> = directory
            .team()
            .agents
            .iter()
            .filter(|candidate| is_delegation_target(candidate))
            .map(|candidate| {
                let display = candidate.name.as_deref().unwrap_or(&candidate.id);
                format!("- {} ({})", candidate.id, display)
            })
            .collect();
        if !candidates.is_empty() {
            sections.push(format!(
                "[CueMesh subagent delegation]\nCandidate agents:\n{}\nWhen delegating subtasks, emit a ```cuemesh-subagents JSON block containing {{\"children\":[{{\"agent_id\":\"...\",\"label\":\"...\",\"task\":\"...\",\"instructions\":\"...\",\"skill_ids\":[]}}]}}.\n[End CueMesh subagent delegation]",
                candidates.join("\n")
            ));
        }
    }

    if sections.is_empty() {
        Ok(None)
    } else {
        Ok(Some(sections.join("\n\n")))
    }
}

fn extract_subagent_plan(text: &str) -> Option<ParsedSubagentPlan> {
    let fence = "```cuemesh-subagents";
    let start = text.find(fence)?;
    let after_fence = &text[start + fence.len()..];
    let body_start = after_fence.find('\n').map(|idx| idx + 1).unwrap_or(0);
    let body = &after_fence[body_start..];
    let end = body.find("```")?;
    let raw_json = body[..end].trim();
    serde_json::from_str::<ParsedSubagentPlan>(raw_json)
        .ok()
        .filter(|plan| !plan.children.is_empty() && plan.children.len() <= MAX_SUBAGENT_CHILDREN)
}

async fn save_settings_with_retry(
    state: &AppState,
    key: &str,
    build_patch: impl Fn(Value) -> Result<Value, ServerError>,
) -> Result<(), ServerError> {
    for _ in 0..8 {
        let (revision, current) = state.store.settings(key).await?;
        let next = build_patch(current)?;
        match state.store.merge_settings(key, revision, next).await {
            Ok(_) => return Ok(()),
            Err(PersistError::StaleRevision) => continue,
            Err(err) => return Err(err.into()),
        }
    }
    Err(PersistError::Conflict("Subagent state changed concurrently. Retry request.").into())
}

async fn spawn_managed_child(
    state: &AppState,
    directory: &Directory,
    parent_session_id: &str,
    proposal_id: &str,
    assign_key: Option<String>,
    recipient: &SubagentRecipient,
    options: Option<&SubagentAssignmentOptions>,
    dcc_read_scope: Option<Value>,
    idempotency_seed: &str,
    parent_run: Option<&str>,
) -> Result<StoredChildRecord, ServerError> {
    conversations::identifier(&recipient.agent_id, "recipient.agent_id")?;
    conversations::identifier(&recipient.label, "recipient.label")?;
    conversations::validate_prompt(&recipient.task)?;
    let target = directory.agent(&recipient.agent_id)?;
    if !is_delegation_target(target) {
        return Err(ServerError::InvalidRequest(format!(
            "agent '{}' is not configured as a subagent target",
            recipient.agent_id
        )));
    }
    let allowed_skills = prompt_guidance_ids(directory, &recipient.agent_id)?;
    let run_opts = run_options::RunOptions {
        model: options.and_then(|o| o.model.clone()),
        effort: options.and_then(|o| o.effort.clone()),
        tier: None,
        permission_mode: None,
        skill_ids: (!recipient.skill_ids.is_empty()).then(|| recipient.skill_ids.clone()),
    };
    let entrypoint = target
        .entrypoints
        .get("acp")
        .ok_or_else(|| ServerError::InvalidRequest("target agent has no ACP entrypoint".into()))?;
    let _ = run_opts.encode_with_skills(entrypoint, &allowed_skills)?;

    let child_session = open_session_for_agent(state, &recipient.agent_id).await?;
    let meta = StoredChildMetadata {
        parent_session_id: parent_session_id.to_owned(),
        proposal_id: proposal_id.to_owned(),
        label: recipient.label.clone(),
        instructions: recipient.instructions.clone(),
        effective_skill_ids: recipient.skill_ids.clone(),
        dcc_read_scope: dcc_read_scope.clone(),
    };
    let meta_value = serde_json::to_value(&meta)?;
    save_settings_with_retry(state, &child_settings_key(&child_session.id), |_| {
        Ok(meta_value.clone())
    })
    .await?;

    let context = dcc_read_scope.as_ref().map(|scope| {
        json!({
            "kind": "dcc",
            "app": scope["app"],
            "attrs": {
                "gateway_session": scope["instance_id"],
            }
        })
    });

    // ADR 0006: linked to the parent run in the transaction that makes it
    // claimable, so it is never briefly an unbounded root.
    let child_task = conversations::enqueue_admitted_turn(
        state,
        &child_session,
        conversations::TurnRequest {
            content: &recipient.task,
            context,
            options: run_opts,
            source: "subagent",
            key: Some(idempotency_seed),
            thread_id: None,
            max_attempts: 1,
            run_after: None,
        },
        &cuemesh_persist::Admission {
            goal: None,
            parent: parent_run
                .map(|run| (run.to_owned(), cuemesh_persist::REQUEST_CANCEL.to_owned())),
        },
    )
    .await?;

    state
        .store
        .append_event(&event(
            parent_session_id,
            "subagent.created",
            json!({
                "proposal_id": proposal_id,
                "session_id": child_session.id,
                "run_id": child_task.id,
                "agent_id": recipient.agent_id,
                "label": recipient.label,
                "mode": MODE_MANAGED,
            }),
        ))
        .await?;

    Ok(StoredChildRecord {
        proposal_id: proposal_id.to_owned(),
        assign_key,
        agent_id: recipient.agent_id.clone(),
        session_id: child_session.id,
        run_id: child_task.id,
        label: recipient.label.clone(),
        effective_skill_ids: recipient.skill_ids.clone(),
        dcc_read_scope,
    })
}

pub(super) async fn on_task_completed(
    state: &AppState,
    task: &TaskRecord,
    output: Option<&MessageRecord>,
) {
    let Some(session_id) = task.session_id.as_deref() else {
        return;
    };
    let Some(assistant_message) = output else {
        return;
    };

    if let Ok(Some(child_meta)) = load_child_metadata(state, session_id).await {
        let _ = state
            .store
            .append_event(&event(
                &child_meta.parent_session_id,
                "subagent.result",
                json!({
                    "proposal_id": child_meta.proposal_id,
                    "session_id": session_id,
                    "run_id": task.id,
                    "agent_id": task.agent_id,
                    "label": child_meta.label,
                    "message_id": assistant_message.id,
                    "status": "completed",
                }),
            ))
            .await;
        return;
    }

    let Ok(directory) = custom_agents::directory(state).await else {
        return;
    };
    let Ok(agent) = directory.agent(&task.agent_id) else {
        return;
    };
    if !is_delegation_parent(agent) {
        return;
    }
    let Some(plan) = extract_subagent_plan(&assistant_message.content) else {
        return;
    };

    let proposal_id = format!("prop_{}", task.id);
    let _guard = state.subagent_lock.lock().await;
    let key = parent_settings_key(session_id);
    let Ok((_, current)) = state.store.settings(&key).await else {
        return;
    };
    let mut stored = serde_json::from_value::<StoredParentSubagents>(current).unwrap_or_default();
    if stored
        .children
        .iter()
        .any(|item| item.proposal_id == proposal_id)
    {
        return;
    }

    let mut spawned = Vec::with_capacity(plan.children.len());
    for (idx, recipient) in plan.children.iter().enumerate() {
        let seed = format!("{proposal_id}:{idx}");
        match spawn_managed_child(
            state,
            &directory,
            session_id,
            &proposal_id,
            None,
            recipient,
            None,
            None,
            &seed,
            None,
        )
        .await
        {
            Ok(record) => spawned.push(record),
            Err(err) => {
                eprintln!(
                    "CueMesh subagent dispatch skipped recipient '{}': {}",
                    recipient.label,
                    redact_secrets(&err.to_string())
                );
            }
        }
    }
    if spawned.is_empty() {
        return;
    }
    stored.children.extend(spawned);
    if let Ok(serialized) = serde_json::to_value(&stored) {
        let _ = save_settings_with_retry(state, &key, |_| Ok(serialized.clone())).await;
    }
}

async fn hydrate_child(state: &AppState, child: &StoredChildRecord) -> Result<Value, ServerError> {
    let status = state.store.get_task(&child.run_id).await?.map(|task| {
        if task.status == "cancel_requested" {
            "running".to_owned()
        } else {
            task.status
        }
    });
    let approvals = state
        .pending_run_approvals
        .for_session(&child.session_id)
        .await;
    Ok(json!({
        "proposal_id": child.proposal_id,
        "agent_id": child.agent_id,
        "session_id": child.session_id,
        "run_id": child.run_id,
        "label": child.label,
        "status": status,
        "mode": MODE_MANAGED,
        "can_continue": true,
        "effective_skill_ids": child.effective_skill_ids,
        "dcc_read_scope": child.dcc_read_scope,
        "pending_approvals": approvals,
    }))
}

async fn build_state_payload(state: &AppState, session_id: &str) -> Result<Value, ServerError> {
    ensure_session(state, session_id).await?;
    let (_, raw_parent) = state
        .store
        .settings(&parent_settings_key(session_id))
        .await?;
    let stored = serde_json::from_value::<StoredParentSubagents>(raw_parent).unwrap_or_default();
    let mut children = Vec::with_capacity(stored.children.len());
    let mut pending_approvals = Vec::new();
    for child in &stored.children {
        pending_approvals.extend(
            state
                .pending_run_approvals
                .for_session(&child.session_id)
                .await,
        );
        children.push(hydrate_child(state, child).await?);
    }
    let parent = load_child_metadata(state, session_id).await?.map(|meta| {
        json!({
            "session_id": meta.parent_session_id,
            "proposal_id": meta.proposal_id,
            "mode": MODE_MANAGED,
            "can_continue": true,
            "effective_skill_ids": meta.effective_skill_ids,
            "dcc_read_scope": meta.dcc_read_scope,
        })
    });
    Ok(json!({
        "proposal": Value::Null,
        "children": children,
        "parent": parent,
        "pending_approvals": pending_approvals,
    }))
}

pub(super) async fn get_state(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ServerError> {
    Ok(Json(build_state_payload(&state, &id).await?))
}

pub(super) async fn start_proposal(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(input): Json<StartProposalInput>,
) -> Result<Json<Value>, ServerError> {
    conversations::identifier(&input.proposal_id, "proposal_id")?;
    let _guard = state.subagent_lock.lock().await;
    ensure_session(&state, &id).await?;
    let (_, raw_parent) = state.store.settings(&parent_settings_key(&id)).await?;
    let stored = serde_json::from_value::<StoredParentSubagents>(raw_parent).unwrap_or_default();
    if !stored
        .children
        .iter()
        .any(|item| item.proposal_id == input.proposal_id)
    {
        return Err(ServerError::NotFound(input.proposal_id));
    }
    Ok(Json(build_state_payload(&state, &id).await?))
}

pub(super) async fn assign(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(input): Json<AssignSubagentInput>,
) -> Result<Json<Value>, ServerError> {
    conversations::identifier(&input.key, "key")?;
    ensure_session(&state, &id).await?;
    let dcc_read_scope = if let Some(source_run_id) = &input.dcc_source_run_id {
        conversations::identifier(source_run_id, "dcc_source_run_id")?;
        let source_task = state
            .store
            .get_task(source_run_id)
            .await?
            .filter(|task| task.session_id.as_deref() == Some(id.as_str()))
            .ok_or_else(|| ServerError::NotFound(source_run_id.clone()))?;
        let ctx = source_task
            .context
            .as_ref()
            .filter(|c| c["kind"] == "dcc")
            .ok_or_else(|| {
                ServerError::InvalidRequest("dcc_source_run_id has no DCC turn context".into())
            })?;
        let app = ctx["app"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| ServerError::InvalidRequest("missing DCC app on source run".into()))?;
        let instance_id = ctx
            .pointer("/attrs/gateway_session")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                ServerError::InvalidRequest("missing DCC instance on source run".into())
            })?;
        let gateway_id = ctx
            .pointer("/attrs/gateway_id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .unwrap_or("local")
            .to_owned();
        Some(json!({
            "app": app,
            "instance_id": instance_id,
            "gateway_id": gateway_id,
        }))
    } else {
        None
    };

    let parent_run = match input.parent_run_id.as_deref() {
        Some(run) => {
            conversations::identifier(run, "parent_run_id")?;
            state
                .store
                .get_task(run)
                .await?
                .filter(|task| task.session_id.as_deref() == Some(id.as_str()))
                .ok_or_else(|| ServerError::NotFound(run.to_owned()))?;
            Some(run.to_owned())
        }
        None => None,
    };
    let _guard = state.subagent_lock.lock().await;
    let key = parent_settings_key(&id);
    let (_, raw_parent) = state.store.settings(&key).await?;
    let mut stored =
        serde_json::from_value::<StoredParentSubagents>(raw_parent).unwrap_or_default();
    if let Some(existing) = stored
        .children
        .iter()
        .find(|item| item.assign_key.as_deref() == Some(input.key.as_str()))
    {
        return Ok(Json(json!({
            "children": [hydrate_child(&state, existing).await?],
        })));
    }

    let directory = custom_agents::directory(&state).await?;
    let proposal_id = format!("prop_assign_{}", Uuid::new_v4().simple());
    let seed = format!("assign:{}", input.key);
    let record = spawn_managed_child(
        &state,
        &directory,
        &id,
        &proposal_id,
        Some(input.key),
        &input.recipient,
        input.options.as_ref(),
        dcc_read_scope,
        &seed,
        parent_run.as_deref(),
    )
    .await?;
    let hydrated = hydrate_child(&state, &record).await?;
    stored.children.push(record);
    let serialized = serde_json::to_value(&stored)?;
    save_settings_with_retry(&state, &key, |_| Ok(serialized.clone())).await?;
    Ok(Json(json!({ "children": [hydrated] })))
}

pub(super) async fn fork_session(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(input): Json<ForkSessionInput>,
) -> Result<(StatusCode, Json<Value>), ServerError> {
    conversations::identifier(&input.key, "key")?;
    conversations::identifier(&input.agent_id, "agent_id")?;
    ensure_session(&state, &id).await?;
    custom_agents::for_agent(&state, &input.agent_id)
        .await?
        .agent(&input.agent_id)?;

    let _guard = state.subagent_lock.lock().await;
    let fork_key = fork_settings_key(&id);
    let (_, raw_forks) = state.store.settings(&fork_key).await?;
    if let Some(existing_val) = raw_forks.get(&input.key) {
        if let Ok(existing) = serde_json::from_value::<StoredForkRecord>(existing_val.clone()) {
            if existing.agent_id != input.agent_id || existing.through_seq != input.through_seq {
                return Err(PersistError::Conflict(
                    "fork key already used for different parameters",
                )
                .into());
            }
            let session = state
                .store
                .get_session(&existing.session_id)
                .await?
                .ok_or_else(|| ServerError::NotFound(existing.session_id.clone()))?;
            let titles = state.store.session_titles().await?;
            return Ok((
                StatusCode::OK,
                Json(json!({
                    "session": {
                        "id": session.id,
                        "agent_id": session.agent_id,
                        "updated_at": session.updated_at,
                        "title": titles.get(&session.id),
                    },
                    "source_session_id": id,
                    "copied_messages": existing.copied_messages,
                    "created": false,
                })),
            ));
        }
    }

    let source_messages = state.store.list_messages(&id).await?;
    let filtered: Vec<_> = source_messages
        .into_iter()
        .filter(|msg| {
            matches!(msg.role.as_str(), "user" | "assistant")
                && input.through_seq.is_none_or(|max_seq| msg.seq <= max_seq)
        })
        .collect();
    if filtered.len() > MAX_FORK_MESSAGES {
        return Err(ServerError::InvalidRequest(
            "session fork supports at most 1000 messages".into(),
        ));
    }

    let mut target_session = open_session_for_agent(&state, &input.agent_id).await?;
    for msg in &filtered {
        let mut copy = conversations::message_record(&target_session.id, &msg.role, &msg.content);
        copy.context = None;
        let saved = state.store.append_message(&copy).await?;
        target_session.updated_at = saved.created_at;
    }

    let record = StoredForkRecord {
        session_id: target_session.id.clone(),
        agent_id: input.agent_id.clone(),
        through_seq: input.through_seq,
        copied_messages: filtered.len(),
    };
    let mut patch = Map::new();
    patch.insert(input.key, serde_json::to_value(&record)?);
    save_settings_with_retry(&state, &fork_key, |_| Ok(Value::Object(patch.clone()))).await?;

    let titles = state.store.session_titles().await?;
    Ok((
        StatusCode::CREATED,
        Json(json!({
            "session": {
                "id": target_session.id,
                "agent_id": target_session.agent_id,
                "updated_at": target_session.updated_at,
                "title": titles.get(&target_session.id),
            },
            "source_session_id": id,
            "copied_messages": filtered.len(),
            "created": true,
        })),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use tower::ServiceExt;

    #[test]
    fn extracts_fenced_subagent_plan_and_rejects_empty_list() {
        let content = "Delegating:\n```cuemesh-subagents\n{\"children\":[{\"agent_id\":\"child-a\",\"label\":\"a\",\"task\":\"check scene\",\"instructions\":\"READ_ONLY\",\"skill_ids\":[\"active\"]}]}\n```\n";
        let parsed = extract_subagent_plan(content).expect("valid plan");
        assert_eq!(parsed.children.len(), 1);
        assert_eq!(parsed.children[0].agent_id, "child-a");
        assert_eq!(parsed.children[0].skill_ids, vec!["active"]);
        assert!(extract_subagent_plan("```cuemesh-subagents\n{\"children\":[]}\n```").is_none());
    }

    #[tokio::test]
    async fn installed_plugins_connections_and_session_fork_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("team.cuemesh.yaml"),
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
catalogs:
  skills:
    - id: active
      prompt_guidance: SKILL_ON
agents:
  - id: dcc-main
    type: claude
    skills:
      items: [{ ref: active }]
    entrypoints:
      acp:
        command: [claude]
        protocol: claude-cli
        delegation_parent: true
        delegation_target: true
    capabilities:
      sessions: supported
      acp: supported
      skills: supported
"#,
        )
        .unwrap();
        let store =
            Arc::new(cuemesh_persist::SqliteStore::open(&dir.path().join("test.db")).unwrap());
        store.migrate().await.unwrap();
        let directory = Directory::new(cuemesh_manifest::ManifestSet::load(dir.path()).unwrap());
        let state = AppState::new(directory, store, "local", "127.0.0.1:0", None).unwrap();
        let app = router(state);

        let reg = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/plugins/installed")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"id":"example.org/mcp","version":"1.0.0","endpoint":"https://example.org/mcp"}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(reg.status(), StatusCode::OK);

        let conn_res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/connections")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"agent_id":"dcc-main","plugin_id":"example.org/mcp"}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(conn_res.status(), StatusCode::OK);

        let skills_res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/api/v1/agents/dcc-main/skills")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(skills_res.status(), StatusCode::OK);
        let skills_body: Value = serde_json::from_slice(
            &axum::body::to_bytes(skills_res.into_body(), 65_536)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(skills_body["prompt_guidance"], json!(["active"]));

        let sess_res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/sessions")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"agent_id":"dcc-main"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(sess_res.status(), StatusCode::CREATED);
        let sess: Value = serde_json::from_slice(
            &axum::body::to_bytes(sess_res.into_body(), 65_536)
                .await
                .unwrap(),
        )
        .unwrap();
        let sid = sess["id"].as_str().unwrap();

        let _ = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/api/v1/sessions/{sid}/messages"))
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"role":"user","content":"Inspect Maya scene","context":{"kind":"dcc","app":"maya"}}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();

        let fork1 = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/api/v1/sessions/{sid}/fork"))
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"agent_id":"dcc-main","key":"fork-key-1"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(fork1.status(), StatusCode::CREATED);
        let fork1_body: Value = serde_json::from_slice(
            &axum::body::to_bytes(fork1.into_body(), 65_536)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(fork1_body["created"], true);
        assert_eq!(fork1_body["copied_messages"], 1);

        let fork_replay = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/api/v1/sessions/{sid}/fork"))
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"agent_id":"dcc-main","key":"fork-key-1"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(fork_replay.status(), StatusCode::OK);

        let fork_conflict = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/api/v1/sessions/{sid}/fork"))
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"agent_id":"dcc-main","key":"fork-key-1","through_seq":0}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(fork_conflict.status(), StatusCode::CONFLICT);
    }
}
