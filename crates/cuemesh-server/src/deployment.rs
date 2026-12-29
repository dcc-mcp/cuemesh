//! A run's authority is computed before enqueue, independently of its prompt,
//! and committed by the store in the same transaction as the task. The
//! scheduler selects a pre-admitted snapshot by runtime on every claim.
use super::*;
pub(super) use cuemesh_core::deployment::DeploymentContract as Contract;
use cuemesh_core::deployment::{
    AccessibleResources as Resources, DeploymentMode, HostKind, PermissionBoundary as Boundary,
};
use cuemesh_manifest::{TeamAction, TeamWorkflow};
use resource_access::Mode;
use std::collections::BTreeMap;

#[cfg(test)]
mod tests;

impl From<cuemesh_core::deployment::Denied> for ServerError {
    fn from(error: cuemesh_core::deployment::Denied) -> Self {
        Self::AccessDenied(error.to_string())
    }
}

/// Keep the configuration digest private. A changed executable, gateway,
/// plugin endpoint or binding cannot silently acquire an old run's authority.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Snapshot {
    contract: Contract,
    configuration_digest: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    dcc_registration: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    project: Option<Project>,
}

/// A durable workspace grant for the primary runtime and any admitted
/// fallbacks. A user can change future turns without retargeting queued work.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Project {
    agent: String,
    path: String,
    repository: bool,
}

impl Project {
    fn inspect(state: &AppState, task: &TaskRecord, agent: &str) -> Result<Self, ServerError> {
        let raw = task
            .execution_dir
            .as_deref()
            .ok_or_else(|| blocked("missing bound directory"))?;
        let path = automation_mcp::validated_directory(state, agent, raw)?;
        let dir = std::path::Path::new(&path);
        if !worktree_reclaim::same_path(dir, std::path::Path::new(raw)) {
            return Err(blocked("project directory was redirected"));
        }
        let repository = task_workspace::has_git_metadata(state, dir)?;
        Ok(Self {
            agent: agent.into(),
            path,
            repository,
        })
    }
}

pub(super) fn writable_project_checkout(task: &TaskRecord) -> Result<bool, ServerError> {
    let Some(snapshot) = task
        .deployment_admission
        .as_ref()
        .and_then(|all| all.get(&task.agent_id))
        .filter(|s| s.get("project").is_some())
    else {
        return Ok(false);
    };
    let admitted: Snapshot = serde_json::from_value(snapshot.clone())?;
    Ok(
        admitted.project.is_some_and(|project| project.repository)
            && !admitted.contract.read_only(),
    )
}

pub(super) fn verify_project(state: &AppState, task: &TaskRecord) -> Result<bool, ServerError> {
    let Some(data) = task
        .deployment_admission
        .as_ref()
        .and_then(|snapshots| snapshots.get(&task.agent_id))
        .and_then(|snapshot| snapshot.get("project"))
    else {
        return Ok(false);
    };
    let expected: Project = serde_json::from_value(data.clone())?;
    if expected != Project::inspect(state, task, &expected.agent)? {
        return Err(blocked(
            "project location or repository changed after admission",
        ));
    }
    Ok(true)
}

fn blocked(reason: &str) -> ServerError {
    ServerError::AccessDenied(format!("deployment contract: {reason}"))
}

/// A warm process may be reused only when both its public grants and the
/// exact executable, endpoints and classified tools still agree.
pub(super) fn session_key(task: Option<&TaskRecord>) -> Result<String, ServerError> {
    let task = task.ok_or_else(|| blocked("missing runtime task binding"))?;
    let snapshot = task
        .deployment_admission
        .as_ref()
        .and_then(|data| data.get(&task.agent_id))
        .ok_or_else(|| blocked("missing runtime admission"))?;
    Ok(digest(snapshot))
}

pub(super) fn contract_for(state: &AppState, access: Mode) -> Result<Contract, ServerError> {
    let (deployment_mode, host_kind) = match state.mode.as_str() {
        "local" if state.owner_pid.is_some_and(|pid| pid > 0) => {
            (DeploymentMode::Local, HostKind::DesktopOwned)
        }
        "local" if state.owner_pid.is_none() => (DeploymentMode::Local, HostKind::SharedService),
        "remote" => (DeploymentMode::Remote, HostKind::RemoteService),
        _ => return Err(blocked("missing or invalid startup mode or owner")),
    };
    let account = &state.scope.account_id;
    if account != accounts::DEFAULT_ACCOUNT_ID {
        accounts::validate_account_id(account)?;
    }
    let (workspace_access, workspace_roots) = match state.runtime_home()? {
        Some(home) => ("account", vec![home.workspace]),
        // An empty list alone would be ambiguous. Unconfined desktop
        // mode explicitly delegates filesystem authority to the OS user.
        None => ("unrestricted_host", Vec::new()),
    };
    Ok(Contract {
        deployment_mode,
        host_kind,
        // Only the local worker can create an attempt here. Remote mesh
        // workers admit on the selected node, never on the forwarding hub.
        execution_node: "local".into(),
        permission_boundary: Boundary {
            account_id: account.clone(),
            scope: if account == accounts::DEFAULT_ACCOUNT_ID {
                "owner"
            } else {
                "account"
            }
            .into(),
            access_level: access,
            device: state.device.clone(),
        },
        accessible_resources: Resources {
            workspace_access: workspace_access.into(),
            workspace_roots,
            dcc_instances: BTreeMap::new(),
            mcp_servers: BTreeMap::new(),
            tool_providers: BTreeMap::new(),
            runtimes: BTreeMap::new(),
        },
    })
}

/// Arbitrary prompts and raw ACP messages are potentially mutating. Only
/// adapters which enforce a native restrictive mode may accept a read turn.
fn prompt_operation(
    agent: &AgentManifest,
    options: Option<&str>,
) -> Result<Operation, ServerError> {
    let mode = options
        .map(serde_json::from_str::<run_options::RunOptions>)
        .transpose()?
        .and_then(|o| o.permission_mode);
    let restrictive = matches!(mode.as_deref(), Some("read-only" | "plan"));
    Ok(
        if restrictive
            && agent
                .entrypoints
                .get("acp")
                .is_some_and(|entry| codex_app_server::matches(entry) || is_claude_cli(entry))
        {
            Operation::Read
        } else {
            Operation::Change
        },
    )
}

async fn prompt_snapshot(
    state: &AppState,
    directory: &Directory,
    agent: &AgentManifest,
    task: &TaskRecord,
    options: Option<&str>,
    fallback: bool,
) -> Result<Snapshot, ServerError> {
    if task.source != foreground::SOURCE {
        if let Some(id) = task.session_id.as_deref() {
            foreground::ordinary(state, id, agent, options, fallback).await?;
        } else if foreground::protected(state) {
            return Err(ServerError::Forbidden);
        }
    }
    let policy = state.policy()?;
    let runtime = policy.agent(agent).restrict(policy.node("local"));
    let panel = dcc_route::target(task.context.as_ref())?;
    if panel.is_some() {
        dcc_route::require_scoped_runtime(state, directory, agent).await?;
        if engine_selection::selection(task)?.is_some()
            || matches!(task.source.as_str(), foreground::SOURCE | "live")
        {
            return Err(ServerError::Forbidden);
        }
    }
    if let Some(selection) = engine_selection::selection(task)? {
        // A selected text-only driver receives no MCP, DCC, or workspace grants.
        runtime
            .restrict(policy.runtime(&selection.engine_id))
            .restrict(policy.provider(&selection.engine_id))
            .restrict(policy.provider_for(agent))
            .require(Operation::Read)?;
        let mut contract = contract_for(state, Mode::ReadOnly)?;
        let resources = &mut contract.accessible_resources;
        resources.workspace_access = "none".into();
        resources.workspace_roots.clear();
        resources.runtimes.insert(agent.id.clone(), Mode::ReadOnly);
        resources
            .runtimes
            .insert(selection.engine_id.clone(), Mode::ReadOnly);
        return Ok(Snapshot {
            contract,
            dcc_registration: None,
            project: None,
            configuration_digest: digest(&json!([agent, selection, options])),
        });
    }
    // A coding task always provisions a writable private worktree. A model's
    // plan/read-only setting cannot turn that admission into an inspection.
    let op = if task_workspace::requires_write(task) {
        Operation::Change
    } else {
        prompt_operation(agent, options)?
    };
    runtime.require(op)?;
    if agent.enabled == Some(false) {
        return Err(blocked("runtime is disabled"));
    }
    let ceiling = if panel.is_some() {
        Mode::ReadOnly
    } else {
        runtime.access_mode
    };
    let mut contract = contract_for(state, ceiling)?;
    let resources = &mut contract.accessible_resources;
    resources.runtimes.insert(agent.id.clone(), ceiling);
    let mut bindings = Vec::new();
    let mut add_server = |id: &str, mode: Mode| {
        if mode != Mode::Disabled {
            resources
                .mcp_servers
                .insert(id.to_owned(), mode.max(ceiling));
        }
    };
    // Structured, validated DCC selectors only select a subset of an
    // operator grant. No transcript text or free-form context grants access.
    let instance = studio::bound_target(task.context.as_ref()).map(|(_, id)| id);
    if let Some(id) = instance {
        let decision = policy.dcc(Some(id));
        decision.require(Operation::Read)?;
        resources
            .dcc_instances
            .insert(id.into(), decision.access_mode.max(ceiling));
    }
    if let Some(entry) = agent.entrypoints.get("acp") {
        if panel.is_some() {
            add_server("dcc", Mode::ReadOnly);
        } else if entry.extra.contains_key("studio_dcc_agent") {
            if instance.is_some() {
                add_server("dcc", policy.dcc(instance).access_mode);
            }
        } else {
            if (is_claude_cli(entry) || codex_app_server::matches(entry))
                && automation_mcp::enabled(entry)
                && task.source != cuemesh_persist::coding_thread::SOURCE
            {
                let automation = policy.mcp("cuemesh_automation").restrict(runtime.clone());
                add_server("cuemesh_automation", automation.access_mode);
                if automation.access_mode != Mode::Disabled
                    && matches!(task.source.as_str(), "web" | "live")
                {
                    resources.tool_providers = automation_mcp::tracker_connections::admitted(
                        state,
                        &agent.id,
                        &policy,
                        &automation,
                    );
                }
            }
            if !pi_rpc::matches(entry) && agent.capabilities.mcp != Capability::Unsupported {
                let projection =
                    plugins::Projection::for_agent(state, directory, agent, &policy).await?;
                for granted in projection.servers {
                    let id = &granted.id;
                    let server = directory
                        .set()
                        .mcp_catalog(id)
                        .ok_or_else(|| blocked("missing MCP catalog entry"))?;
                    add_server(id, state.plugin_access(&policy, agent, id).access_mode);
                    bindings.push((server, policy.classified_reads(id)));
                }
            }
        }
    } else if !model_api::is_model_api_agent(agent) {
        return Err(blocked("missing runtime entrypoint"));
    }
    let model_target = if model_api::is_model_api_agent(agent) {
        let resolved = directory
            .team()
            .resolve_model_api(agent)
            .map_err(ServerError::InvalidRequest)?;
        Some(json!([
            resolved.gateway_id,
            resolved.base_url,
            resolved.protocol,
            resolved.allowed_models,
            resolved.token_env,
            resolved.headers_env,
            resolved.proxy
        ]))
    } else {
        None
    };
    Ok(Snapshot {
        contract,
        dcc_registration: None,
        project: None,
        configuration_digest: digest(&json!([
            agent.entrypoints,
            agent.agent_type,
            bindings,
            model_target
        ])),
    })
}

pub(super) async fn admit_prompt(
    state: &AppState,
    task: &mut TaskRecord,
    workspace: Option<isolation::SessionWorkspace>,
) -> Result<(), ServerError> {
    let directory = custom_agents::for_agent(state, &task.agent_id).await?;
    let agent = directory.agent(&task.agent_id)?;
    let mut primary = prompt_snapshot(
        state,
        &directory,
        agent,
        task,
        task.options_json.as_deref(),
        false,
    )
    .await?;
    automation_mcp::management::admit(state, task, &mut primary.contract, None);
    let mut snapshots = BTreeMap::from([(task.agent_id.clone(), primary)]);
    if let Some(fallback) = runtime_fallback::from_context(task.context.as_ref()) {
        for id in fallback.runtimes {
            if snapshots.contains_key(&id) {
                continue;
            }
            let directory = custom_agents::for_agent(state, &id).await?;
            let agent = directory.agent(&id)?;
            let options = runtime_fallback::adapt_options_for_runtime(
                &directory,
                &id,
                task.options_json.as_deref(),
            );
            let snapshot =
                prompt_snapshot(state, &directory, agent, task, options.as_deref(), true).await?;
            snapshots.insert(id, snapshot);
        }
    }
    if workspace.as_ref().is_some_and(|w| w.bound) {
        if !state.accounts.owns_scope(&state.scope).await {
            return Err(ServerError::Forbidden);
        }
        let project = Project::inspect(state, task, &task.agent_id)?;
        for snapshot in snapshots.values_mut() {
            snapshot.project = Some(project.clone());
        }
    }
    task.deployment_admission = Some(serde_json::to_value(snapshots)?);
    if let Some(id) = workspace.and_then(|w| w.selected) {
        cuemesh_persist::stage_session_project(task, id)?;
    }
    Ok(())
}

/// Validate after computing the request fingerprint. An exact retry can still
/// recover the already committed receipt when the original host has gone away.
pub(super) async fn bind_dcc(state: &AppState, task: &mut TaskRecord) -> Result<(), ServerError> {
    let Some(target) = dcc_route::target(task.context.as_ref())? else {
        return Ok(());
    };
    let launch = target.launch(state).await?;
    let snapshots = task
        .deployment_admission
        .as_mut()
        .and_then(Value::as_object_mut)
        .ok_or_else(|| blocked("missing DCC admission"))?;
    for snapshot in snapshots.values_mut() {
        snapshot["dcc_registration"] = json!(launch);
    }
    Ok(())
}

fn team_snapshot(state: &AppState, task: &TaskRecord) -> Result<Snapshot, ServerError> {
    let policy = state.policy()?;
    policy.node("local").require(Operation::Change)?;
    let context = task
        .context
        .as_ref()
        .ok_or_else(|| blocked("missing workflow"))?;
    let workflow: TeamWorkflow = serde_json::from_value(context["workflow"].clone())?;
    let target = context["instance_id"]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| blocked("missing workflow target"))?;
    let access = policy.dcc(Some(target));
    access.require(Operation::Change)?;
    let mut contract = contract_for(state, Mode::Allow)?;
    let resources = &mut contract.accessible_resources;
    resources
        .dcc_instances
        .insert(target.into(), access.access_mode);
    for step in &workflow.steps {
        let runtime = policy.runtime(&step.agent_id);
        runtime.require(Operation::Change)?;
        resources
            .runtimes
            .insert(step.agent_id.clone(), runtime.access_mode);
        if let TeamAction::Tool {
            server_id, tool, ..
        } = &step.action
        {
            policy.check_tool(server_id, tool)?;
            resources
                .mcp_servers
                .insert(server_id.clone(), policy.mcp(server_id).access_mode);
        }
    }
    Ok(Snapshot {
        contract,
        dcc_registration: None,
        project: None,
        configuration_digest: digest(&context["workflow"]),
    })
}

pub(super) fn admit_team(
    state: &AppState,
    mut task: TaskRecord,
) -> Result<TaskRecord, ServerError> {
    let snapshot = team_snapshot(state, &task)?;
    task.deployment_admission = Some(json!({(task.agent_id.clone()): snapshot}));
    Ok(task)
}

pub(super) async fn for_attempt(
    state: &AppState,
    task: &TaskRecord,
) -> Result<AppState, ServerError> {
    let data = task
        .deployment_admission
        .as_ref()
        .and_then(|data| data.get(&task.agent_id))
        .ok_or_else(|| blocked("missing admission for this attempt"))?;
    let stored: Snapshot =
        serde_json::from_value(data.clone()).map_err(|_| blocked("invalid attempt data"))?;
    if stored.project.is_some() && !state.accounts.owns_scope(&state.scope).await {
        return Err(ServerError::Forbidden);
    }
    let mut scoped = state.clone();
    scoped.device = stored.contract.permission_boundary.device.clone();
    let mut live = if task.kind == "team" {
        team_snapshot(&scoped, task)?
    } else {
        let directory = custom_agents::for_agent(&scoped, &task.agent_id).await?;
        let agent = directory.agent(&task.agent_id)?;
        let is_fallback = task
            .context
            .as_ref()
            .and_then(|c| c.get("fallback_runtime"))
            .and_then(Value::as_str)
            == Some(task.agent_id.as_str());
        prompt_snapshot(
            &scoped,
            &directory,
            agent,
            task,
            task.options_json.as_deref(),
            is_fallback,
        )
        .await?
    };
    automation_mcp::management::admit(&scoped, task, &mut live.contract, Some(&stored.contract));
    if task.kind == "prompt" {
        if let Some(binding) = dcc_route::Binding::for_task(task)? {
            binding.verify(&scoped).await?;
            live.dcc_registration = stored.dcc_registration.clone();
        }
    }
    if let Some(project) = &stored.project {
        live.project = Some(Project::inspect(&scoped, task, &project.agent)?);
    }
    if stored != live {
        return Err(blocked(
            "deployment, runtime or resource grants changed after admission",
        ));
    }
    scoped.deployment = Some(Arc::new(stored.contract));
    Ok(scoped)
}

pub(super) async fn admit_mcp(
    state: &AppState,
    run: &RunRecord,
    agent: &AgentManifest,
    server: &str,
    dcc_instance: Option<&str>,
) -> Result<Contract, ServerError> {
    let policy = state.policy()?;
    let mut access = policy.mcp(server).restrict(policy.provider_for(agent));
    if let Some(id) = dcc_instance {
        access = access.restrict(policy.dcc(Some(id)));
    }
    let tool = run
        .tool
        .as_deref()
        .ok_or_else(|| blocked("missing MCP tool"))?;
    access.require(policy.operation(server, tool))?;
    let mut contract = contract_for(state, access.access_mode)?;
    if let Some(id) = dcc_instance {
        contract
            .accessible_resources
            .dcc_instances
            .insert(id.into(), access.access_mode);
    }
    contract
        .accessible_resources
        .mcp_servers
        .insert(server.into(), access.access_mode);
    contract
        .accessible_resources
        .runtimes
        .insert(agent.id.clone(), policy.agent(agent).access_mode);
    state
        .store
        .replace_settings(
            &cuemesh_persist::deployment_key(&run.id),
            0,
            json!({
                "snapshots": { (agent.id.clone()): {"contract": contract} },
                "attempts": [{"attempt": 1, "generation": 1, "runtime": agent.id}]
            }),
        )
        .await?;
    Ok(contract)
}

pub(super) async fn expose(state: &AppState, run: &mut Value) -> Result<(), ServerError> {
    let id = run["id"]
        .as_str()
        .ok_or_else(|| blocked("missing run ID"))?;
    let (_, ledger) = state
        .store
        .settings(&cuemesh_persist::deployment_key(id))
        .await?;
    project(run, &ledger)
}

pub(super) async fn expose_list(state: &AppState, runs: &mut [Value]) -> Result<(), ServerError> {
    for chunk in runs.chunks_mut(128) {
        let keys: Vec<_> = chunk
            .iter()
            .map(|run| {
                run["id"]
                    .as_str()
                    .map(cuemesh_persist::deployment_key)
                    .ok_or_else(|| blocked("missing run ID"))
            })
            .collect::<Result<_, _>>()?;
        let ledgers = state.store.settings_many(&keys).await?;
        for (run, ledger) in chunk.iter_mut().zip(ledgers) {
            project(run, &ledger)?;
        }
    }
    Ok(())
}

fn project(run: &mut Value, ledger: &Value) -> Result<(), ServerError> {
    let runtime = run["agent_id"]
        .as_str()
        .ok_or_else(|| blocked("missing runtime ID"))?;
    let current = &ledger["snapshots"][runtime]["contract"];
    if current.is_null() {
        run["deployment_contract"] = Value::Null;
        run["deployment_blocked_reason"] = json!("no recorded deployment admission");
        return Ok(());
    }
    let mut attempts = Vec::new();
    for item in ledger["attempts"].as_array().into_iter().flatten() {
        let id = item["runtime"]
            .as_str()
            .ok_or_else(|| blocked("missing attempt runtime"))?;
        let mut receipt = item.clone();
        receipt["deployment_contract"] = ledger["snapshots"][id]["contract"].clone();
        attempts.push(receipt);
    }
    run["deployment_contract"] = current.clone();
    run["deployment_attempts"] = json!(attempts);
    Ok(())
}
