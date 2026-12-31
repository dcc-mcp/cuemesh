//! Only an admitted, live personal lead turn can discover or save Bot profiles.
use super::*;
use resource_access::Mode;

const LIST: &str = "list_bot_runtimes";
const CREATE: &str = "create_bot";
const MAX_RUNTIMES: usize = 64;

/// Template references allow saving profiles only. Do not put another
/// agent in the set of runtimes the calling turn can execute.
fn template_grant(source: &AgentManifest) -> String {
    format!(
        "{BOT_GRANT}:{}",
        conversations::digest(&json!([source.id, source.agent_type, source.entrypoints]))
    )
}

pub(super) fn admit(state: &AppState, task: &TaskRecord, contract: &mut deployment::Contract) {
    let resources = &mut contract.accessible_resources;
    let Some(&automation) = resources.mcp_servers.get(SERVER_KEY) else {
        return;
    };
    let Ok(policy) = state.policy() else { return };
    let Ok(lead) = state.directory.agent(&task.agent_id) else {
        return;
    };
    let mut mode = automation
        .max(policy.provider(BOT_GRANT).access_mode)
        .max(policy.provider_for(lead).access_mode);
    if mode == Mode::Disabled {
        return;
    }
    if let Some(options) = task.options_json.as_deref() {
        let Ok(options) = serde_json::from_str::<run_options::RunOptions>(options) else {
            return;
        };
        if matches!(
            options.permission_mode.as_deref().map(str::trim),
            Some("read-only" | "plan")
        ) {
            mode = Mode::ReadOnly;
        }
    }
    resources.tool_providers.insert(grant_key(state), mode);
    for source in candidates(state, policy).take(MAX_RUNTIMES + 1) {
        resources
            .tool_providers
            .insert(template_grant(source), mode);
    }
}

pub(in crate::automation_mcp) fn capabilities(
    available: &[String],
    unavailable: &mut Vec<Value>,
) -> Value {
    let mut has = |tool: &str| {
        let granted = available.iter().any(|name| name == tool);
        if !granted {
            unavailable.push(json!({"name":tool,"domain":"bots","state":"filtered",
                "reason":"Requires an authorized active personal lead turn and runtime access"}));
        }
        granted
    };
    json!({"read":has(LIST),"write":has(CREATE),"scope":"personal_lead"})
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Create {
    template_id: String,
    name: String,
    #[serde(default)]
    profession_id: Option<String>,
    #[serde(default)]
    template_provider: Option<String>,
}

async fn authorize(scope: &Scope, tool: &str) -> Result<(), ServerError> {
    let state = &scope.state;
    let contract = state.deployment.as_ref().ok_or(ServerError::Forbidden)?;
    let grant = contract
        .accessible_resources
        .tool_providers
        .get(&grant_key(state));
    let allowed = match tool {
        LIST => matches!(grant, Some(Mode::Allow | Mode::ReadOnly)),
        CREATE => grant == Some(&Mode::Allow),
        _ => false,
    };
    if !allowed
        || contract.deployment_mode != cuemesh_core::deployment::DeploymentMode::Local
        || contract.permission_boundary.account_id != state.account_id
        || contract.permission_boundary.scope != "owner"
        || contract.permission_boundary.device.is_some()
        || contract.execution_node != "local"
    {
        return Err(ServerError::Forbidden);
    }
    let policy = state.policy()?;
    policy
        .provider(BOT_GRANT)
        .require(policy.operation(SERVER_KEY, tool))?;
    let task = scope.live_task().await?;
    if !direct_turn(&task) || state.store.run_parent(&scope.run).await?.is_some() {
        return Err(ServerError::Forbidden);
    }
    scope.check_project_action(tool).await?;
    lead(state, &scope.agent, tool)
}

pub(in crate::automation_mcp) fn list_tool() -> Value {
    json!({
        "name":LIST,
        "description":"List permitted configured Bot runtime template IDs and extension-registered role templates without launching, authenticating or granting tools.",
        "inputSchema":{"type":"object","properties":{},"additionalProperties":false},
        "annotations":{"readOnlyHint":true,"destructiveHint":false,"idempotentHint":true}
    })
}

pub(in crate::automation_mcp) fn create_tool() -> Value {
    json!({
        "name":CREATE,
        "description":"Only when explicitly requested, save a new Bot profile with the exact runtime selected from list_bot_runtimes. Optional profession_id (and template_provider when ambiguous) copies extension-supplied role instructions, not resource grants. Ask if the choice is unclear. Does not start a run, deploy a Bot or connect a channel.",
        "inputSchema":{
            "type":"object","additionalProperties":false,"required":["name","template_id"],
            "properties":{
                "name":{"type":"string","minLength":1,"maxLength":240},
                "template_id":{"type":"string","minLength":1,"maxLength":128},
                "profession_id":{"type":"string","minLength":1,"maxLength":128},
                "template_provider":{"type":"string","minLength":1,"maxLength":128}
            }
        },
        "annotations":{"readOnlyHint":false,"destructiveHint":false,"idempotentHint":false}
    })
}

pub(in crate::automation_mcp) async fn extend(scope: &Scope, tools: &mut Vec<Value>) {
    if authorize(scope, LIST).await.is_err() {
        return;
    }
    tools.push(list_tool());
    if authorize(scope, CREATE).await.is_ok() {
        tools.push(create_tool());
    }
}

fn candidates(
    state: &AppState,
    policy: resource_access::Policy,
) -> impl Iterator<Item = &AgentManifest> {
    let privacy = stream_privacy::Stream::new(state);
    let directory = &state.directory;
    directory.team().agents.iter().filter(move |source| {
        let id = source.id.as_str();
        if id.is_empty()
            || id.len() > 128
            || !id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
            || privacy.complete(id) != id
            || custom_agents::template(directory, id).is_err()
            || policy
                .provider_for(source)
                .require(Operation::Change)
                .is_err()
            || source.provider.as_deref().is_some_and(|provider| {
                policy
                    .provider(provider)
                    .require(Operation::Change)
                    .is_err()
            })
        {
            return false;
        }
        true
    })
}

/// Check the selected chat transport without launching a discovery probe.
fn runtimes(state: &AppState) -> Result<(Vec<&str>, bool), ServerError> {
    let policy = state.policy()?;
    let contract = state.deployment.as_ref().ok_or(ServerError::Forbidden)?;
    let grants = &contract.accessible_resources.tool_providers;
    let mut ids = Vec::new();
    for source in candidates(state, policy) {
        if !grants.contains_key(&template_grant(source)) {
            continue;
        }
        let protocol = if model_api::is_model_api_agent(source) {
            "model"
        } else {
            "acp"
        };
        let Some(entry) = source.entrypoints.get(protocol) else {
            continue;
        };
        if protocol == "acp"
            && (entry.endpoint.is_some()
                || entry.extra.contains_key("studio_dcc_agent")
                || entry
                    .command
                    .as_ref()
                    .and_then(|c| c.first())
                    .is_none_or(|p| p.trim().is_empty()))
        {
            continue;
        }
        if !entrypoint_availability(state, &state.directory, None, source, protocol, entry)
            .available
        {
            continue;
        }
        if ids.len() == MAX_RUNTIMES {
            return Ok((ids, true));
        }
        ids.push(source.id.as_str());
    }
    Ok((ids, false))
}

pub(in crate::automation_mcp) async fn call(
    scope: &Scope,
    tool: &str,
    args: Value,
) -> Result<Value, ServerError> {
    authorize(scope, tool).await?;
    match tool {
        LIST => {
            if !args.as_object().is_some_and(|args| args.is_empty()) {
                return Err(invalid("list_bot_runtimes takes no arguments"));
            }
            let (ids, truncated) = runtimes(&scope.state)?;
            let runtimes = ids
                .into_iter()
                .map(|id| json!({"template_id":id}))
                .collect::<Vec<_>>();
            Ok(
                json!({"runtimes":runtimes, "truncated":truncated, "template_catalog":custom_agents::template_catalog(&scope.state)}),
            )
        }
        CREATE => {
            let input: Create = serde_json::from_value(args).map_err(|_| {
                invalid(
                    "Provide only name, template_id and optional profession_id / template_provider",
                )
            })?;
            let template_id = input.template_id.as_str();
            let name = input.name.trim();
            let check = || async {
                authorize(scope, CREATE).await?;
                if !runtimes(&scope.state)?.0.contains(&template_id) {
                    return Err(invalid(
                        "Choose a permitted template from list_bot_runtimes",
                    ));
                }
                Ok(())
            };
            check().await?;
            let (id, applied) = custom_agents::create_bot(
                &scope.state,
                template_id,
                name,
                input.profession_id.as_deref(),
                input.template_provider.as_deref(),
                check,
            )
            .await?;
            let mut receipt = json!({"id":id,"name":name,"template_id":template_id});
            if let Some(applied) = applied {
                if let Some(category) = applied.category {
                    receipt["category"] = json!(category);
                }
                receipt["profession_id"] = json!(applied.id);
                receipt["template_provider"] = json!(applied.provider);
                receipt["template_version"] = json!(applied.version);
                receipt["skill_binding_status"] = json!("not_granted_by_template");
            }
            Ok(receipt)
        }
        _ => Err(ServerError::Forbidden),
    }
}
