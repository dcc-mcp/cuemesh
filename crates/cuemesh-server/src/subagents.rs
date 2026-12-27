use super::*;
use serde_json::Map;

const MODE_MANAGED: &str = "cuemesh-managed";
const MAX_SUBAGENT_CHILDREN: usize = 8;
const MAX_FORK_MESSAGES: usize = 1000;

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default)]
pub(super) struct SubagentRecipient {
    #[serde(default, deserialize_with = "deserialize_owner")]
    pub(super) agent_id: String,
    pub(super) label: String,
    pub(super) task: String,
    #[serde(default)]
    pub(super) role: Option<String>,
    #[serde(default)]
    pub(super) instructions: String,
    #[serde(default)]
    pub(super) skill_ids: Vec<String>,
    #[serde(default)]
    pub(super) runtime_fallback: Option<runtime_fallback::FallbackPolicy>,
}

fn deserialize_owner<'de, D: serde::Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    Ok(Option::<String>::deserialize(d)?.unwrap_or_default())
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub(super) struct SubagentAssignmentOptions {
    pub(super) model: Option<String>,
    pub(super) effort: Option<String>,
    pub(super) strict_model: Option<bool>,
    pub(super) open_in_pane: Option<bool>,
    pub(super) issue_id: Option<String>,
    pub(super) auto_create_issue: Option<bool>,
    pub(super) runtime_fallback: Option<runtime_fallback::FallbackPolicy>,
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
    recipient: Option<SubagentRecipient>,
    #[serde(default)]
    options: Option<SubagentAssignmentOptions>,
    #[serde(default)]
    dcc_source_run_id: Option<String>,
    /// ADR 0006: the delegating run. Personal dispatcher work outlives its turn.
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
    /// The initial run for keyed assignments. Follow-ups only change run_id.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    assigned_run_id: Option<String>,
    agent_id: String,
    session_id: String,
    run_id: String,
    label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    role: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    requested_model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    requested_effort: Option<String>,
    #[serde(default)]
    strict_model: bool,
    #[serde(default)]
    effective_skill_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    dcc_read_scope: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    runtime_fallback: Option<runtime_fallback::FallbackPolicy>,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    role: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    requested_model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    requested_effort: Option<String>,
    #[serde(default)]
    strict_model: bool,
    #[serde(default)]
    instructions: String,
    #[serde(default)]
    effective_skill_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    dcc_read_scope: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    runtime_fallback: Option<runtime_fallback::FallbackPolicy>,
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
    let is_promptable = agent.enabled != Some(false)
        && (agent.agent_type == AgentType::ModelApi || agent.entrypoints.contains_key("acp"));
    let assignment_options = is_promptable
        && (agent.agent_type == AgentType::ModelApi
            || agent
                .entrypoints
                .get("acp")
                .is_some_and(|ep| is_claude_cli(ep) || codex_app_server::matches(ep)));
    json!({
        "parent": parent,
        "target": target || is_promptable,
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
        match state.store.replace_settings(key, revision, next).await {
            Ok(_) => return Ok(()),
            Err(PersistError::StaleRevision) => continue,
            Err(err) => return Err(err.into()),
        }
    }
    Err(PersistError::Conflict("Subagent state changed concurrently. Retry request.").into())
}

fn models_match(requested: &str, actual: &str) -> bool {
    let req = requested.trim();
    let act = actual.trim();
    if req.eq_ignore_ascii_case(act) {
        return true;
    }
    // Preserve provider namespaces when both identifiers are qualified so
    // `vendor-a/model-x` never matches `vendor-b/model-x`.
    if req.contains('/') && act.contains('/') {
        return false;
    }
    let req_tail = req.rsplit('/').next().unwrap_or(req);
    let act_tail = act.rsplit('/').next().unwrap_or(act);
    !req_tail.is_empty() && req_tail.eq_ignore_ascii_case(act_tail)
}

struct SpawnChildParams<'a> {
    parent_session_id: &'a str,
    proposal_id: &'a str,
    assign_key: Option<String>,
    recipient: &'a SubagentRecipient,
    options: Option<&'a SubagentAssignmentOptions>,
    dcc_read_scope: Option<Value>,
    idempotency_seed: &'a str,
    parent_run: Option<&'a str>,
    source_run: Option<&'a str>,
    allow_any_promptable: bool,
}

fn managed_parent_link(
    session: &str,
    parent_run: Option<&str>,
    source: Option<&TaskRecord>,
) -> Option<(String, String)> {
    let id = parent_run?;
    // Match the stored lanes selected by dispatcher_snapshot, never a caller's
    // source label or a DCC context borrowed from a different run.
    let dispatcher = source.is_some_and(|task| {
        task.id == id
            && task.session_id.as_deref() == Some(session)
            && personal::personal_session_id(&task.agent_id) == session
            && task
                .thread_id
                .as_deref()
                .and_then(|thread| thread.strip_prefix(session))
                .and_then(|suffix| suffix.strip_prefix(":lane:"))
                .is_some_and(personal::lanes::is_dispatcher_lane_name)
    });
    let policy = if dispatcher {
        cuemesh_persist::ABANDON
    } else {
        cuemesh_persist::REQUEST_CANCEL
    };
    Some((id.to_owned(), policy.to_owned()))
}

async fn spawn_managed_child(
    state: &AppState,
    directory: &Directory,
    params: SpawnChildParams<'_>,
) -> Result<StoredChildRecord, ServerError> {
    let SpawnChildParams {
        parent_session_id,
        proposal_id,
        assign_key,
        recipient,
        options,
        dcc_read_scope,
        idempotency_seed,
        parent_run,
        source_run,
        allow_any_promptable,
    } = params;
    let source = match source_run {
        Some(run) => state.store.get_task(run).await?,
        None => None,
    };
    if source
        .as_ref()
        .is_some_and(|task| task.source == handoff::WAKE_SOURCE)
    {
        return Err(ServerError::InvalidRequest(
            "a handoff report cannot delegate work".into(),
        ));
    }
    let parent = managed_parent_link(parent_session_id, parent_run, source.as_ref());
    if !recipient.agent_id.trim().is_empty() {
        conversations::identifier(&recipient.agent_id, "recipient.agent_id")?;
    }
    state
        .store
        .check_handoff(&cuemesh_persist::HandoffRequest {
            attempt_id: Uuid::new_v4().simple().to_string(),
            source_session_id: parent_session_id.to_owned(),
            source_run_id: source_run.map(str::to_owned),
            key: idempotency_seed.to_owned(),
            target_agent_id: recipient.agent_id.trim().to_owned(),
        })
        .await?;
    conversations::identifier(&recipient.label, "recipient.label")?;
    conversations::validate_prompt(&recipient.task)?;
    let target = directory.agent(&recipient.agent_id)?;
    let is_promptable = target.enabled != Some(false)
        && (target.agent_type == AgentType::ModelApi || target.entrypoints.contains_key("acp"));
    if allow_any_promptable {
        if !is_promptable {
            return Err(ServerError::InvalidRequest(format!(
                "agent '{}' is disabled or not promptable as a subagent",
                recipient.agent_id
            )));
        }
    } else if !is_delegation_target(target) {
        return Err(ServerError::InvalidRequest(format!(
            "agent '{}' is not configured as a subagent target",
            recipient.agent_id
        )));
    }

    let allowed_skills = prompt_guidance_ids(directory, &recipient.agent_id)?;
    let requested_model = options
        .and_then(|o| o.model.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let requested_effort = options
        .and_then(|o| o.effort.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let strict_model = options.and_then(|o| o.strict_model).unwrap_or(false);
    let open_in_pane = options.and_then(|o| o.open_in_pane).unwrap_or(false);
    let role = recipient
        .role
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);

    let run_opts = run_options::RunOptions {
        model: requested_model.clone(),
        effort: requested_effort.clone(),
        tier: None,
        permission_mode: None,
        skill_ids: (!recipient.skill_ids.is_empty()).then(|| recipient.skill_ids.clone()),
        ignore_rate_limit_hold: None,
    };
    if target.agent_type == AgentType::ModelApi {
        let resolved = directory
            .team()
            .resolve_model_api(target)
            .map_err(ServerError::InvalidRequest)?;
        let _ = run_opts.encode_for_model_api(&resolved, &allowed_skills)?;
    } else if let Some(entrypoint) = target.entrypoints.get("acp") {
        let _ = run_opts.encode_with_skills(entrypoint, &allowed_skills)?;
    } else {
        return Err(ServerError::InvalidRequest(
            "target agent has no ACP or model-api entrypoint".into(),
        ));
    }

    // Bind a presentation-only observation before admission. Missing lineage
    // never changes cancellation, approval or execution permissions.
    let observation = companion::prepare(state, parent_session_id, parent_run).await;
    let child_session = open_session_for_agent(state, &recipient.agent_id).await?;
    let effective_fallback = options
        .and_then(|o| o.runtime_fallback.clone())
        .or_else(|| recipient.runtime_fallback.clone())
        .or_else(|| {
            source
                .as_ref()
                .and_then(|run| runtime_fallback::from_context(run.context.as_ref()))
                .and_then(|policy| {
                    runtime_fallback::filter_promptable(
                        directory.team(),
                        &recipient.agent_id,
                        &policy.runtimes,
                    )
                })
        });
    let meta = StoredChildMetadata {
        parent_session_id: parent_session_id.to_owned(),
        proposal_id: proposal_id.to_owned(),
        label: recipient.label.clone(),
        role: role.clone(),
        requested_model: requested_model.clone(),
        requested_effort: requested_effort.clone(),
        strict_model,
        instructions: recipient.instructions.clone(),
        effective_skill_ids: recipient.skill_ids.clone(),
        dcc_read_scope: dcc_read_scope.clone(),
        runtime_fallback: effective_fallback.clone(),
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
    let admission = cuemesh_persist::Admission { goal: None, parent };
    let prepared = conversations::prepare_turn(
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
            runtime_fallback: effective_fallback,
            notification: None,
        },
        &admission,
    )
    .await?;
    let normalized_child_fallback = runtime_fallback::from_context(prepared.task.context.as_ref());
    let record = StoredChildRecord {
        proposal_id: proposal_id.to_owned(),
        assigned_run_id: assign_key.as_ref().map(|_| prepared.task.id.clone()),
        assign_key,
        agent_id: recipient.agent_id.clone(),
        session_id: child_session.id.clone(),
        run_id: prepared.task.id.clone(),
        label: recipient.label.clone(),
        role: role.clone(),
        requested_model: requested_model.clone(),
        requested_effort: requested_effort.clone(),
        strict_model,
        effective_skill_ids: recipient.skill_ids.clone(),
        dcc_read_scope,
        runtime_fallback: normalized_child_fallback,
    };
    let key = parent_settings_key(parent_session_id);
    let (revision, raw) = state.store.settings(&key).await?;
    let mut stored = serde_json::from_value::<StoredParentSubagents>(raw)?;
    stored.children.push(record.clone());
    let child_task = handoff::admit(
        state,
        prepared,
        &admission,
        cuemesh_persist::NewHandoff {
            source_session_id: parent_session_id.to_owned(),
            source_run_id: source_run.map(str::to_owned),
            key: idempotency_seed.to_owned(),
            checkpoint: cuemesh_persist::RunCheckpoint {
                key,
                revision,
                value: serde_json::to_value(stored)?,
            },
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
                "role": role,
                "requested_model": requested_model,
                "requested_effort": requested_effort,
                "strict_model": strict_model,
                "mode": MODE_MANAGED,
            }),
        ))
        .await?;

    if let Some(observation) = observation {
        observation.follow(state, &child_task);
    }
    if open_in_pane {
        let _ = state
            .surface_bridge
            .dispatch(
                "open_session_tab",
                json!({
                    "session_id": child_session.id,
                    "parent_session_id": parent_session_id,
                    "label": recipient.label,
                    "agent_id": recipient.agent_id,
                    "model": requested_model,
                    "effort": requested_effort,
                    "role": role,
                    "pane": "right",
                }),
                Some(recipient.agent_id.clone()),
                Some(child_task.id.clone()),
                Some(child_session.id.clone()),
            )
            .await;
    }

    Ok(record)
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
    let stored = serde_json::from_value::<StoredParentSubagents>(current).unwrap_or_default();
    if stored
        .children
        .iter()
        .any(|item| item.proposal_id == proposal_id)
    {
        return;
    }

    for (idx, recipient) in plan.children.iter().enumerate() {
        let seed = format!("{proposal_id}:{idx}");
        if let Err(err) = spawn_managed_child(
            state,
            &directory,
            SpawnChildParams {
                parent_session_id: session_id,
                proposal_id: &proposal_id,
                assign_key: None,
                recipient,
                options: None,
                dcc_read_scope: None,
                idempotency_seed: &seed,
                parent_run: None,
                source_run: Some(&task.id),
                allow_any_promptable: false,
            },
        )
        .await
        {
            eprintln!(
                "CueMesh subagent dispatch skipped recipient '{}': {}",
                recipient.label,
                redact_secrets(&err.to_string())
            );
        }
    }
}

async fn read_accepted_model_receipt(
    state: &AppState,
    session_id: &str,
    run_id: &str,
) -> (Option<String>, Option<String>) {
    let Ok(events) = state.store.event_page(session_id, Some(run_id), -1).await else {
        return (None, None);
    };
    for ev in events.iter().rev() {
        if ev.event_type == "prompt.options.accepted" {
            let model = ev
                .data
                .get("model")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
            let effort = ev
                .data
                .get("effort")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
            if model.is_some() || effort.is_some() {
                return (model, effort);
            }
        }
    }
    for ev in events.iter().rev() {
        if ev.event_type == "session.usage.updated" {
            if let Some(model) = ev
                .data
                .get("model")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
            {
                return (Some(model), None);
            }
        }
    }
    (None, None)
}

/// The child index follows the latest conversation turn. A replay of an
/// assignment key must continue to identify the originally assigned run.
async fn replay_assignment(
    state: &AppState,
    parent: &str,
    key: &str,
    child: &StoredChildRecord,
) -> Result<Value, ServerError> {
    let conflict =
        || ServerError::Conflict("Cannot verify the original subagent assignment".into());
    let matches_child = |task: &TaskRecord| {
        if task.session_id.as_deref() != Some(&child.session_id) {
            return false;
        }
        if task.agent_id == child.agent_id {
            return true;
        }
        // After a runtime fallback, tasks.agent_id points at the backup runtime
        // while the child index and handoff ledger retain the original runtime.
        task.context.as_ref().is_some_and(|ctx| {
            ctx.get("original_runtime").and_then(Value::as_str) == Some(&child.agent_id)
                && ctx.get("fallback_runtime").and_then(Value::as_str) == Some(&task.agent_id)
        })
    };
    let id = child.assigned_run_id.as_ref().unwrap_or(&child.run_id);
    let mut task = state
        .store
        .get_task(id)
        .await?
        .filter(matches_child)
        .ok_or_else(conflict)?;
    // Only legacy indexes overwritten by a follow-up require a ledger lookup.
    if child.assigned_run_id.is_none() && task.source == "subagent_followup" {
        let assignment_key = format!("assign:{key}");
        let receipt = state
            .store
            .handoffs(&child.session_id)
            .await?
            .into_iter()
            .find(|row| {
                row.source_session_id.as_deref() == Some(parent)
                    && row.idempotency_key == assignment_key
                    && row.target_session_id == child.session_id
                    && row.target_agent_id == child.agent_id
            })
            .ok_or_else(conflict)?;
        task = state
            .store
            .get_task(&receipt.target_run_id)
            .await?
            .filter(matches_child)
            .ok_or_else(conflict)?;
    }
    if task.source != "subagent" {
        return Err(conflict());
    }
    let mut original = child.clone();
    let mut approvals = state
        .pending_run_approvals
        .for_session(&child.session_id)
        .await;
    if task.id != child.run_id {
        let meta = load_child_metadata(state, &child.session_id)
            .await?
            .filter(|m| m.parent_session_id == parent && m.proposal_id == child.proposal_id)
            .ok_or_else(conflict)?;
        original.run_id = task.id;
        original.requested_model = meta.requested_model;
        original.requested_effort = meta.requested_effort;
        approvals.retain(|approval| approval.run_id == original.run_id);
    }
    child_view(state, &original, Some(task.status), approvals).await
}

async fn hydrate_child(state: &AppState, child: &StoredChildRecord) -> Result<Value, ServerError> {
    let status = state
        .store
        .get_task(&child.run_id)
        .await?
        .map(|task| task.status);
    let approvals = state
        .pending_run_approvals
        .for_session(&child.session_id)
        .await;
    child_view(state, child, status, approvals).await
}

async fn child_view(
    state: &AppState,
    child: &StoredChildRecord,
    status: Option<String>,
    approvals: Vec<run_approvals::PendingApprovalSummary>,
) -> Result<Value, ServerError> {
    let status = status.map(|value| {
        if value == "cancel_requested" {
            "running".to_owned()
        } else {
            value
        }
    });
    let (actual_model, actual_effort) =
        read_accepted_model_receipt(state, &child.session_id, &child.run_id).await;
    let model_verified = match (child.requested_model.as_deref(), actual_model.as_deref()) {
        (Some(req), Some(act)) => Some(models_match(req, act)),
        _ => None,
    };
    let mut effective_status = status;
    let mut model_verification_error: Option<String> = None;
    if child.strict_model
        && child.requested_model.is_some()
        && effective_status.as_deref() == Some("completed")
    {
        match model_verified {
            Some(true) => {}
            Some(false) => {
                effective_status = Some("failed".to_owned());
                model_verification_error = Some(format!(
                    "strict_model verification failed: requested '{}', runtime reported '{}'",
                    child.requested_model.as_deref().unwrap_or(""),
                    actual_model.as_deref().unwrap_or("")
                ));
            }
            None => {
                effective_status = Some("failed".to_owned());
                model_verification_error = Some(format!(
                    "strict_model verification failed: requested '{}' but runtime emitted no model receipt",
                    child.requested_model.as_deref().unwrap_or("")
                ));
            }
        }
    }
    Ok(json!({
        "proposal_id": child.proposal_id,
        "agent_id": child.agent_id,
        "session_id": child.session_id,
        "run_id": child.run_id,
        "label": child.label,
        "role": child.role,
        "requested_model": child.requested_model,
        "requested_effort": child.requested_effort,
        "actual_model": actual_model,
        "actual_effort": actual_effort,
        "model_verified": model_verified,
        "strict_model": child.strict_model,
        "model_verification_error": model_verification_error,
        "status": effective_status,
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
    accounts::ScopedState(state): accounts::ScopedState,
    Path(id): Path<String>,
) -> Result<Json<Value>, ServerError> {
    Ok(Json(build_state_payload(&state, &id).await?))
}

pub(super) async fn start_proposal(
    accounts::ScopedState(state): accounts::ScopedState,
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
    accounts::ScopedState(state): accounts::ScopedState,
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
    let stored = serde_json::from_value::<StoredParentSubagents>(raw_parent).unwrap_or_default();
    if let Some(existing) = stored
        .children
        .iter()
        .find(|item| item.assign_key.as_deref() == Some(input.key.as_str()))
    {
        return Ok(Json(json!({
            "children": [replay_assignment(&state, &id, &input.key, existing).await?],
        })));
    }

    let explicit_issue_id = input
        .options
        .as_ref()
        .and_then(|o| o.issue_id.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let auto_create_issue = input
        .options
        .as_ref()
        .and_then(|o| o.auto_create_issue)
        .unwrap_or(false);
    if let Some(iid) = explicit_issue_id {
        if !auto_create_issue {
            crate::issues::validate_issue_exists(&state, iid).await?;
        }
    }

    let directory = custom_agents::directory(&state).await?;
    let proposal_id = format!("prop_assign_{}", Uuid::new_v4().simple());
    let seed = format!("assign:{}", input.key);
    let recipient = input.recipient.unwrap_or_default();
    let record = spawn_managed_child(
        &state,
        &directory,
        SpawnChildParams {
            parent_session_id: &id,
            proposal_id: &proposal_id,
            assign_key: Some(input.key),
            recipient: &recipient,
            options: input.options.as_ref(),
            dcc_read_scope,
            idempotency_seed: &seed,
            parent_run: parent_run.as_deref(),
            source_run: parent_run.as_deref().or(input.dcc_source_run_id.as_deref()),
            allow_any_promptable: true,
        },
    )
    .await?;
    let hydrated = hydrate_child(&state, &record).await?;
    let (bound_issue, issue_binding_error) = match crate::issues::bind_or_create_for_subagent(
        &state,
        explicit_issue_id,
        auto_create_issue,
        &id,
        &record.session_id,
        &record.agent_id,
        &record.label,
        record.role.as_deref(),
        &recipient.task,
    )
    .await
    {
        Ok(bound) => (bound, None),
        Err(err) => (None, Some(err.to_string())),
    };
    let mut payload = json!({
        "children": [hydrated],
        "issue": bound_issue.map(|(issue_id, issue_key)| json!({ "id": issue_id, "key": issue_key })),
    });
    if let Some(err) = issue_binding_error {
        payload["issue_binding_error"] = json!(err);
    }
    Ok(Json(payload))
}

#[derive(Clone, Debug, Default, Deserialize)]
pub(crate) struct SpawnNamedSubagentRequest {
    #[serde(default)]
    pub parent_session_id: Option<String>,
    pub agent_id: String,
    pub label: String,
    pub task: String,
    #[serde(default)]
    pub role: Option<String>,
    #[serde(default)]
    pub instructions: Option<String>,
    #[serde(default)]
    pub skill_ids: Vec<String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub effort: Option<String>,
    #[serde(default)]
    pub strict_model: bool,
    #[serde(default)]
    pub open_in_pane: bool,
    #[serde(default)]
    pub key: Option<String>,
    #[serde(default)]
    pub parent_run_id: Option<String>,
    #[serde(default)]
    pub issue_id: Option<String>,
    #[serde(default)]
    pub auto_create_issue: bool,
    #[serde(default)]
    pub runtime_fallback: Option<runtime_fallback::FallbackPolicy>,
}

/// Programmatic entry point shared by `cuemesh_subagent` MCP tool and Codex-style
/// split-pane orchestration: spawns a named worker subagent with independent
/// `model`/`effort` overrides, verifies model receipts, and optionally opens a
/// right split-pane tab on the connected desktop surface.
pub(crate) async fn spawn_named_subagent(
    state: &AppState,
    req: SpawnNamedSubagentRequest,
) -> Result<Value, ServerError> {
    let directory = custom_agents::directory(state).await?;
    let resolved_agent_id = if req.agent_id == "auto" {
        superagent::route_agent(state, &req.task, &[], None, None, None).await?
    } else {
        req.agent_id.trim().to_owned()
    };
    if resolved_agent_id.is_empty()
        && req
            .parent_session_id
            .as_deref()
            .is_none_or(|s| s.trim().is_empty())
    {
        return Err(ServerError::InvalidRequest(
            "missing_owner: provide a parent session or name the worker (or 'auto')".into(),
        ));
    }

    let explicit_key = req
        .key
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let assign_key = explicit_key
        .clone()
        .unwrap_or_else(|| format!("sub_{}", Uuid::new_v4().simple()));

    let _guard = state.subagent_lock.lock().await;
    let implicit_key_setting = explicit_key
        .as_deref()
        .map(|k| format!("subagent:implicit_key:{k}"));
    let parent_session_id = match req
        .parent_session_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(sid) => {
            ensure_session(state, sid).await?;
            sid.to_owned()
        }
        None => {
            // If an idempotency key was provided without a parent_session_id,
            // resolve any previously created implicit parent BEFORE opening a
            // fresh session so retries remain strictly idempotent.
            let reused_parent = if let Some(ref ikey) = implicit_key_setting {
                state.store.settings(ikey).await.ok().and_then(|(_, v)| {
                    v.get("parent_session_id")
                        .and_then(Value::as_str)
                        .map(str::to_owned)
                })
            } else {
                None
            };
            if let Some(existing_parent) = reused_parent {
                if ensure_session(state, &existing_parent).await.is_ok() {
                    existing_parent
                } else {
                    open_session_for_agent(state, &resolved_agent_id).await?.id
                }
            } else {
                open_session_for_agent(state, &resolved_agent_id).await?.id
            }
        }
    };

    let key = parent_settings_key(&parent_session_id);
    let (_, raw_parent) = state.store.settings(&key).await?;
    let stored = serde_json::from_value::<StoredParentSubagents>(raw_parent).unwrap_or_default();
    if let Some(existing) = stored
        .children
        .iter()
        .find(|item| item.assign_key.as_deref() == Some(assign_key.as_str()))
    {
        return Ok(json!({
            "parent_session_id": parent_session_id,
            "reused": true,
            "subagent": replay_assignment(state, &parent_session_id, &assign_key, existing).await?,
        }));
    }

    let explicit_issue_id = req
        .issue_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    if let Some(iid) = explicit_issue_id {
        if !req.auto_create_issue {
            crate::issues::validate_issue_exists(state, iid).await?;
        }
    }

    let recipient = SubagentRecipient {
        agent_id: resolved_agent_id,
        label: req.label,
        task: req.task,
        role: req.role,
        instructions: req.instructions.unwrap_or_default(),
        skill_ids: req.skill_ids,
        runtime_fallback: req.runtime_fallback.clone(),
    };
    let options = SubagentAssignmentOptions {
        model: req.model,
        effort: req.effort,
        strict_model: Some(req.strict_model),
        open_in_pane: Some(req.open_in_pane),
        issue_id: req.issue_id.clone(),
        auto_create_issue: Some(req.auto_create_issue),
        runtime_fallback: req.runtime_fallback,
    };
    let proposal_id = format!("prop_assign_{}", Uuid::new_v4().simple());
    let seed = format!("assign:{assign_key}");
    let record = spawn_managed_child(
        state,
        &directory,
        SpawnChildParams {
            parent_session_id: &parent_session_id,
            proposal_id: &proposal_id,
            assign_key: Some(assign_key),
            recipient: &recipient,
            options: Some(&options),
            dcc_read_scope: None,
            idempotency_seed: &seed,
            parent_run: req.parent_run_id.as_deref(),
            source_run: req.parent_run_id.as_deref(),
            allow_any_promptable: true,
        },
    )
    .await?;
    let hydrated = hydrate_child(state, &record).await?;
    let (bound_issue, issue_binding_error) = match crate::issues::bind_or_create_for_subagent(
        state,
        explicit_issue_id,
        req.auto_create_issue,
        &parent_session_id,
        &record.session_id,
        &record.agent_id,
        &record.label,
        record.role.as_deref(),
        &recipient.task,
    )
    .await
    {
        Ok(bound) => (bound, None),
        Err(err) => (None, Some(err.to_string())),
    };
    if req.parent_session_id.is_none() {
        if let Some(ref ikey) = implicit_key_setting {
            let mapping = json!({ "parent_session_id": parent_session_id });
            let _ = save_settings_with_retry(state, ikey, |_| Ok(mapping.clone())).await;
        }
    }
    let mut payload = json!({
        "parent_session_id": parent_session_id,
        "reused": false,
        "subagent": hydrated,
        "issue": bound_issue.map(|(issue_id, issue_key)| json!({ "id": issue_id, "key": issue_key })),
    });
    if let Some(err) = issue_binding_error {
        payload["issue_binding_error"] = json!(err);
    }
    Ok(payload)
}

pub(crate) async fn list_subagents(
    state: &AppState,
    parent_session_id: &str,
) -> Result<Value, ServerError> {
    build_state_payload(state, parent_session_id).await
}

pub(crate) async fn inspect_subagent(
    state: &AppState,
    child_session_id: &str,
) -> Result<Value, ServerError> {
    let meta = load_child_metadata(state, child_session_id)
        .await?
        .ok_or_else(|| ServerError::NotFound(format!("subagent session '{child_session_id}'")))?;
    let (_, raw_parent) = state
        .store
        .settings(&parent_settings_key(&meta.parent_session_id))
        .await?;
    let stored = serde_json::from_value::<StoredParentSubagents>(raw_parent).unwrap_or_default();
    let child_record = stored
        .children
        .iter()
        .find(|c| c.session_id == child_session_id)
        .cloned()
        .ok_or_else(|| ServerError::NotFound(format!("subagent '{child_session_id}'")))?;
    let hydrated = hydrate_child(state, &child_record).await?;
    let messages = state.store.list_messages(child_session_id).await?;
    let recent: Vec<Value> = messages
        .into_iter()
        .rev()
        .take(10)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .map(|m| {
            json!({
                "id": m.id,
                "seq": m.seq,
                "role": m.role,
                "content": m.content,
                "created_at": m.created_at,
            })
        })
        .collect();
    Ok(json!({
        "parent_session_id": meta.parent_session_id,
        "subagent": hydrated,
        "messages": recent,
    }))
}

pub(crate) async fn send_subagent_followup(
    state: &AppState,
    child_session_id: &str,
    message: &str,
    model_override: Option<String>,
    effort_override: Option<String>,
) -> Result<Value, ServerError> {
    conversations::validate_prompt(message)?;
    let meta = load_child_metadata(state, child_session_id)
        .await?
        .ok_or_else(|| ServerError::NotFound(format!("subagent session '{child_session_id}'")))?;
    let child_session = state
        .store
        .get_session(child_session_id)
        .await?
        .ok_or_else(|| ServerError::NotFound(format!("session '{child_session_id}'")))?;

    let effective_model = model_override
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .or_else(|| meta.requested_model.clone());
    let effective_effort = effort_override
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .or_else(|| meta.requested_effort.clone());

    let run_opts = run_options::RunOptions {
        model: effective_model.clone(),
        effort: effective_effort.clone(),
        tier: None,
        permission_mode: None,
        skill_ids: (!meta.effective_skill_ids.is_empty()).then(|| meta.effective_skill_ids.clone()),
        ignore_rate_limit_hold: None,
    };

    let effective_fallback = match meta.runtime_fallback.as_ref() {
        Some(policy) => {
            let directory = custom_agents::directory(state).await?;
            runtime_fallback::filter_promptable(
                directory.team(),
                &child_session.agent_id,
                &policy.runtimes,
            )
        }
        None => None,
    };

    let prepared = conversations::prepare_turn(
        state,
        &child_session,
        conversations::TurnRequest {
            content: message,
            context: None,
            options: run_opts,
            source: "subagent_followup",
            key: None,
            thread_id: None,
            max_attempts: 1,
            run_after: None,
            runtime_fallback: effective_fallback,
            notification: None,
        },
        &cuemesh_persist::Admission {
            goal: None,
            parent: None,
        },
    )
    .await?;

    let _guard = state.subagent_lock.lock().await;
    let pkey = parent_settings_key(&meta.parent_session_id);
    let (revision, raw_parent) = state.store.settings(&pkey).await?;
    let mut stored = serde_json::from_value::<StoredParentSubagents>(raw_parent)?;
    let mut updated_child = None;
    for child in &mut stored.children {
        if child.session_id == child_session_id {
            child.run_id = prepared.task.id.clone();
            if effective_model.is_some() {
                child.requested_model = effective_model.clone();
            }
            if effective_effort.is_some() {
                child.requested_effort = effective_effort.clone();
            }
            updated_child = Some(child.clone());
            break;
        }
    }
    let new = cuemesh_persist::NewHandoff {
        source_session_id: meta.parent_session_id.clone(),
        source_run_id: None,
        key: format!("followup:{}", prepared.task.id),
        checkpoint: cuemesh_persist::RunCheckpoint {
            key: pkey,
            revision,
            value: serde_json::to_value(stored)?,
        },
    };
    let task = handoff::admit(state, prepared, &Default::default(), new).await?;
    if let Some(child) = updated_child {
        let hydrated = hydrate_child(state, &child).await?;
        return Ok(json!({
            "parent_session_id": meta.parent_session_id,
            "run_id": task.id,
            "subagent": hydrated,
        }));
    }
    Ok(json!({
        "parent_session_id": meta.parent_session_id,
        "session_id": child_session_id,
        "run_id": task.id,
    }))
}

pub(crate) async fn cancel_subagent(
    state: &AppState,
    child_session_id: &str,
) -> Result<Value, ServerError> {
    let meta = load_child_metadata(state, child_session_id)
        .await?
        .ok_or_else(|| ServerError::NotFound(format!("subagent session '{child_session_id}'")))?;
    let (_, raw_parent) = state
        .store
        .settings(&parent_settings_key(&meta.parent_session_id))
        .await?;
    let stored = serde_json::from_value::<StoredParentSubagents>(raw_parent).unwrap_or_default();
    let child = stored
        .children
        .iter()
        .find(|c| c.session_id == child_session_id)
        .ok_or_else(|| ServerError::NotFound(format!("subagent '{child_session_id}'")))?;
    // Cancel ALL active and queued turns belonging to this child session (not
    // only the latest queued follow-up) so an in-flight earlier run stops too.
    let all_tasks = state.store.list_tasks().await?;
    let mut target_run_ids: Vec<String> = all_tasks
        .into_iter()
        .filter(|t| {
            t.session_id.as_deref() == Some(child_session_id)
                && matches!(t.status.as_str(), "running" | "queued" | "cancel_requested")
        })
        .map(|t| t.id)
        .collect();
    if !target_run_ids.iter().any(|rid| rid == &child.run_id) {
        target_run_ids.push(child.run_id.clone());
    }
    let mut cancelled_run_ids = Vec::new();
    let mut primary_status = String::new();
    for rid in &target_run_ids {
        match conversations::request_cancel(state, rid).await {
            Ok(t) => {
                cancelled_run_ids.push(t.id.clone());
                if rid == &child.run_id || primary_status.is_empty() {
                    primary_status = t.status;
                }
            }
            Err(_) if rid != &child.run_id => {}
            Err(err) => return Err(err),
        }
    }
    Ok(json!({
        "parent_session_id": meta.parent_session_id,
        "session_id": child.session_id,
        "run_id": child.run_id,
        "cancelled_run_ids": cancelled_run_ids,
        "label": child.label,
        "cancelled": true,
        "status": primary_status,
    }))
}

pub(super) async fn inspect_handler(
    accounts::ScopedState(state): accounts::ScopedState,
    Path((parent_id, child_id)): Path<(String, String)>,
) -> Result<Json<Value>, ServerError> {
    ensure_session(&state, &parent_id).await?;
    let data = inspect_subagent(&state, &child_id).await?;
    if data["parent_session_id"].as_str() != Some(parent_id.as_str()) {
        return Err(ServerError::NotFound(format!(
            "subagent '{child_id}' under session '{parent_id}'"
        )));
    }
    Ok(Json(data))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SubagentFollowupInput {
    message: String,
    #[serde(default)]
    model: Option<String>,
    #[serde(default)]
    effort: Option<String>,
}

pub(super) async fn send_message_handler(
    accounts::ScopedState(state): accounts::ScopedState,
    Path((parent_id, child_id)): Path<(String, String)>,
    Json(input): Json<SubagentFollowupInput>,
) -> Result<Json<Value>, ServerError> {
    ensure_session(&state, &parent_id).await?;
    let meta = load_child_metadata(&state, &child_id)
        .await?
        .filter(|m| m.parent_session_id == parent_id)
        .ok_or_else(|| {
            ServerError::NotFound(format!("subagent '{child_id}' under session '{parent_id}'"))
        })?;
    let _ = meta;
    Ok(Json(
        send_subagent_followup(&state, &child_id, &input.message, input.model, input.effort)
            .await?,
    ))
}

pub(super) async fn cancel_handler(
    accounts::ScopedState(state): accounts::ScopedState,
    Path((parent_id, child_id)): Path<(String, String)>,
) -> Result<Json<Value>, ServerError> {
    ensure_session(&state, &parent_id).await?;
    let _ = load_child_metadata(&state, &child_id)
        .await?
        .filter(|m| m.parent_session_id == parent_id)
        .ok_or_else(|| {
            ServerError::NotFound(format!("subagent '{child_id}' under session '{parent_id}'"))
        })?;
    Ok(Json(cancel_subagent(&state, &child_id).await?))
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
