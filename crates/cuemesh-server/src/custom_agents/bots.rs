//! Automation can save a named runtime reference only. Project the transport
//! afresh on every read without inheriting another agent's identity or grants.
use super::*;

pub(super) const PREFIX: &str = "custom-bot-";
const MAX_CUSTOM: usize = 50;

pub(crate) async fn create_bot<F>(
    state: &AppState,
    template_id: &str,
    name: &str,
    authorize: impl Fn() -> F,
) -> Result<String, ServerError>
where
    F: std::future::Future<Output = Result<(), ServerError>>,
{
    let profile = CustomAgent {
        template_id: template_id.into(),
        name: name.into(),
        avatar: String::new(),
        description: String::new(),
        instructions: String::new(),
    };
    register(state, profile, PREFIX, authorize).await
}

pub(super) fn runtime(source: &AgentManifest) -> Result<AgentManifest, ServerError> {
    let protocol = if model_api::is_model_api_agent(source) {
        "model"
    } else {
        "acp"
    };
    let mut entry =
        source.entrypoints.get(protocol).cloned().ok_or_else(|| {
            ServerError::InvalidRequest("Bot runtime template is unavailable".into())
        })?;
    if protocol == "acp" {
        entry.extra.retain(|key, _| {
            matches!(
                key.as_str(),
                "protocol" | "cwd" | "models" | "local_runtime_default"
            )
        });
        entry.extra.insert("automation_tools".into(), json!(false));
        entry.extra.insert("tools".into(), json!(""));
    }
    Ok(AgentManifest {
        agent_type: source.agent_type,
        enabled: source.enabled,
        provider: source.provider.clone(),
        model: source.model.clone(),
        entrypoints: [(protocol.into(), entry)].into(),
        capabilities: cuemesh_manifest::Capabilities {
            acp: source.capabilities.acp,
            sessions: source.capabilities.sessions,
            mcp: Capability::Unsupported,
            skills: Capability::Unsupported,
            channels: Capability::Unsupported,
            ..Default::default()
        },
        max_concurrent_runs: source.max_concurrent_runs,
        ..Default::default()
    })
}

/// Recheck the same revision that will be merged so competing creates cannot
/// exceed the quota or give two agents the same name.
pub(super) async fn check_name_and_capacity(
    state: &AppState,
    entries: &Value,
    name: &str,
) -> Result<(), ServerError> {
    let entries = entries.as_object().ok_or(ServerError::Forbidden)?;
    if entries.len() >= MAX_CUSTOM {
        return Err(ServerError::Conflict("Custom agent limit reached".into()));
    }
    if !name.chars().any(char::is_alphanumeric)
        || !name
            .chars()
            .all(|c| c.is_alphanumeric() || matches!(c, ' ' | '-' | '_' | '.'))
        || stream_privacy::Stream::new(state).complete(name) != name
    {
        return Err(ServerError::InvalidRequest(
            "Use a short, plain Bot name".into(),
        ));
    }
    let normalized = |s: &str| {
        s.split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .to_lowercase()
    };
    let label = normalized(name);
    let matches = |s: &str| normalized(s) == label;
    let reserved = [
        "lead",
        "leader",
        "owner",
        "admin",
        "user",
        "system",
        "assistant",
        "dcc buddy",
    ];
    let agents = &state.directory.team().agents;
    let taken = || ServerError::Conflict("Choose a distinct Bot name".into());
    if reserved.into_iter().any(matches)
        || agents
            .iter()
            .any(|a| matches(&a.id) || a.name.as_deref().is_some_and(matches))
        || entries
            .iter()
            .any(|(id, profile)| matches(id) || profile["name"].as_str().is_some_and(matches))
    {
        return Err(taken());
    }
    // Desktop may have renamed either a base agent or a previous custom agent.
    let ids = agents.iter().map(|a| &a.id).chain(entries.keys());
    let keys = ids.map(|id| format!("agent:{id}")).collect::<Vec<_>>();
    for chunk in keys.chunks(128) {
        if state
            .store
            .settings_many(chunk)
            .await?
            .iter()
            .any(|profile| profile["name"].as_str().is_some_and(matches))
        {
            return Err(taken());
        }
    }
    Ok(())
}
