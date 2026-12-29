//! Automation can save a named runtime reference only. Project the transport
//! afresh on every read without inheriting another agent's identity or grants.
//! Role templates come exclusively from enabled, policy-permitted extensions
//! mounted in the existing `HarnessKernel`; core ships no product catalog.
use super::*;
use cuemesh_core::bot_template_contract::{
    BotTemplateCatalog, BotTemplateDescriptor, BOT_TEMPLATE_CONTRACT_V1,
};

pub(super) const PREFIX: &str = "custom-bot-";
const MAX_CUSTOM: usize = 50;

pub(crate) struct AppliedTemplate {
    pub(crate) id: String,
    pub(crate) provider: String,
    pub(crate) version: u32,
    pub(crate) category: Option<String>,
}

fn registered_catalogs(state: &AppState, op: Operation) -> Vec<BotTemplateCatalog> {
    let Ok(policy) = state.policy() else {
        return Vec::new();
    };
    let kernel = &state.harness.kernel;
    let mut catalogs = Vec::new();
    for plugin in kernel.plugins() {
        if !plugin.enabled {
            continue;
        }
        if plugin.config.get("contract").and_then(Value::as_str) != Some(BOT_TEMPLATE_CONTRACT_V1) {
            continue;
        }
        if policy.provider(&plugin.id).require(op).is_err() {
            continue;
        }
        let Ok(binding) = kernel.bind_provider(&plugin.id) else {
            continue;
        };
        if kernel.verify_provider_binding(&binding).is_err() {
            continue;
        }
        let Ok(catalog) = BotTemplateCatalog::parse(plugin.config) else {
            continue;
        };
        if catalog.provider() != plugin.id {
            continue;
        }
        catalogs.push(catalog);
    }
    catalogs
}

pub(crate) fn template_catalog(state: &AppState) -> Value {
    let catalogs = registered_catalogs(state, Operation::Read);
    let mut catalog_summaries = Vec::with_capacity(catalogs.len());
    let mut categories = Vec::new();
    let mut templates = Vec::new();
    for catalog in catalogs {
        let provider = catalog.provider().to_owned();
        let revision = catalog.revision();
        catalog_summaries.push(json!({
            "provider": provider,
            "revision": revision,
            "category_count": catalog.categories().len(),
            "template_count": catalog.templates().len(),
        }));
        for category in catalog.categories() {
            let mut value = serde_json::to_value(category).unwrap_or_else(|_| json!({}));
            value["provider"] = json!(provider);
            value["catalog_revision"] = json!(revision);
            categories.push(value);
        }
        for template in catalog.templates() {
            let mut value = serde_json::to_value(template).unwrap_or_else(|_| json!({}));
            value["provider"] = json!(provider);
            value["catalog_revision"] = json!(revision);
            templates.push(value);
        }
    }
    json!({
        "contract": BOT_TEMPLATE_CONTRACT_V1,
        "catalogs": catalog_summaries,
        "categories": categories,
        "templates": templates,
        "custom_supported": true,
        "skill_binding_status": "not_granted_by_template",
        "capability_hints_are_requirements": true,
    })
}

fn resolve_template(
    state: &AppState,
    template_id: &str,
    provider_hint: Option<&str>,
) -> Result<(String, BotTemplateDescriptor), ServerError> {
    let catalogs = registered_catalogs(state, Operation::Change);
    let mut matches = catalogs.into_iter().filter_map(|catalog| {
        if let Some(hint) = provider_hint {
            if catalog.provider() != hint {
                return None;
            }
        }
        catalog
            .template(template_id)
            .cloned()
            .map(|template| (catalog.provider().to_owned(), template))
    });
    let Some(first) = matches.next() else {
        return Err(ServerError::InvalidRequest(
            "Choose a role template from an enabled template catalog provider".into(),
        ));
    };
    if matches.next().is_some() {
        return Err(ServerError::InvalidRequest(
            "Role template ID is provided by multiple catalogs; specify template_provider".into(),
        ));
    }
    Ok(first)
}

pub(crate) async fn create_bot<F>(
    state: &AppState,
    template_id: &str,
    name: &str,
    profession_id: Option<&str>,
    template_provider: Option<&str>,
    authorize: impl Fn() -> F,
) -> Result<(String, Option<AppliedTemplate>), ServerError>
where
    F: std::future::Future<Output = Result<(), ServerError>>,
{
    if profession_id.is_none() && template_provider.is_some() {
        return Err(ServerError::InvalidRequest(
            "template_provider requires profession_id".into(),
        ));
    }
    let resolved = profession_id
        .map(|id| resolve_template(state, id, template_provider))
        .transpose()?;
    let (description, instructions, applied) = match resolved {
        Some((provider, template)) => (
            template.description,
            template.instructions,
            Some(AppliedTemplate {
                id: template.id,
                provider,
                version: template.version,
                category: template.category,
            }),
        ),
        None => (String::new(), String::new(), None),
    };
    let profile = CustomAgent {
        template_id: template_id.into(),
        name: name.into(),
        avatar: String::new(),
        description,
        instructions,
        profession_id: applied.as_ref().map(|t| t.id.clone()),
        template_provider: applied.as_ref().map(|t| t.provider.clone()),
        template_version: applied.as_ref().map(|t| t.version),
    };
    let id = register(state, profile, PREFIX, authorize).await?;
    Ok((id, applied))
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
