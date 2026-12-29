use super::*;
use serde_json::Map;
use std::borrow::Cow;

mod bots;
pub(super) use bots::{create_bot, template_catalog};

const KEY: &str = "custom-agents";
const PREFIX: &str = "custom-";

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct CustomAgent {
    template_id: String,
    name: String,
    #[serde(default)]
    avatar: String,
    #[serde(default)]
    description: String,
    #[serde(default)]
    instructions: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    profession_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    template_provider: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    template_version: Option<u32>,
}

pub(super) fn template<'a>(
    directory: &'a Directory,
    id: &str,
) -> Result<&'a cuemesh_manifest::AgentManifest, ServerError> {
    let agent = directory.agent(id)?;
    let model_api = crate::model_api::is_model_api_agent(agent);
    let acp_ready =
        agent.capabilities.acp == Capability::Supported && agent.entrypoints.contains_key("acp");
    if !acp_ready && !model_api {
        return Err(ServerError::InvalidRequest(
            "Choose a configured chat agent as the runtime template".into(),
        ));
    }
    Ok(agent)
}

fn append(
    set: &mut cuemesh_manifest::ManifestSet,
    directory: &Directory,
    id: &str,
    profile: CustomAgent,
) -> Result<(), ServerError> {
    let source = template(directory, &profile.template_id)?;
    let mut agent = if id.starts_with(bots::PREFIX) {
        bots::runtime(source)?
    } else {
        source.clone()
    };
    agent
        .tags
        .push(format!("cuemesh:runtime-source:{}", profile.template_id));
    if id.starts_with(bots::PREFIX) {
        if let Some(profession_id) = profile.profession_id.as_deref() {
            agent
                .tags
                .push(format!("cuemesh:profession:{profession_id}"));
        }
    }
    agent.id = id.into();
    agent.name = Some(profile.name);
    agent.avatar = optional(profile.avatar);
    agent.description = optional(profile.description);
    agent.instructions = optional(profile.instructions).or(agent.instructions);
    set.team.agents.push(agent);
    Ok(())
}

fn optional(value: String) -> Option<String> {
    (!value.trim().is_empty()).then_some(value)
}

pub(super) fn templates(directory: &Directory) -> Vec<&str> {
    directory
        .team()
        .agents
        .iter()
        .map(|agent| agent.id.as_str())
        .filter(|id| template(directory, id).is_ok())
        .collect()
}

pub(super) async fn for_agent<'a>(
    state: &'a AppState,
    id: &str,
) -> Result<Cow<'a, Directory>, ServerError> {
    let custom_needed =
        id.starts_with(PREFIX) && state.directory.set().manifests_for(id).is_empty();
    let (_, entries) = if custom_needed {
        state.store.settings(KEY).await?
    } else {
        (0, Value::Null)
    };
    let mut set = state.directory.set().clone();
    let mut mutated = false;
    if custom_needed {
        if let Some(profile) = entries.get(id) {
            append(
                &mut set,
                &state.directory,
                id,
                serde_json::from_value(profile.clone())?,
            )?;
            mutated = true;
        }
    }
    if plugins::augment_set(state, &mut set).await? {
        mutated = true;
    }
    if runtime_registry::augment_set(state, &mut set) {
        mutated = true;
    }
    mutated |= crate::gateway::local::project(state, id, &mut set).await?;
    mutated |= state.scope_entrypoints(&mut set)?;
    if !mutated {
        return Ok(Cow::Borrowed(&state.directory));
    }
    Ok(Cow::Owned(Directory::new(set)))
}

pub(super) async fn directory(state: &AppState) -> Result<Cow<'_, Directory>, ServerError> {
    let (_, entries) = state.store.settings(KEY).await?;
    let mut set = state.directory.set().clone();
    let mut mutated = false;
    if let Some(entries) = entries.as_object().filter(|entries| !entries.is_empty()) {
        for (id, entry) in entries {
            let profile: CustomAgent = serde_json::from_value(entry.clone())?;
            if template(&state.directory, &profile.template_id).is_ok()
                && state.directory.set().manifests_for(id).is_empty()
            {
                append(&mut set, &state.directory, id, profile)?;
                mutated = true;
            }
        }
    }
    if plugins::augment_set(state, &mut set).await? {
        mutated = true;
    }
    if runtime_registry::augment_set(state, &mut set) {
        mutated = true;
    }
    mutated |= state.scope_entrypoints(&mut set)?;
    if !mutated {
        return Ok(Cow::Borrowed(&state.directory));
    }
    Ok(Cow::Owned(Directory::new(set)))
}

pub(super) async fn create(
    accounts::ScopedState(state): accounts::ScopedState,
    Json(profile): Json<CustomAgent>,
) -> Result<(StatusCode, Json<cuemesh_core::AgentView>), ServerError> {
    if profile.profession_id.is_some()
        || profile.template_provider.is_some()
        || profile.template_version.is_some()
    {
        return Err(ServerError::InvalidRequest(
            "Role templates require the trusted Bot creation path".into(),
        ));
    }
    let id = register(&state, profile, PREFIX, || std::future::ready(Ok(()))).await?;
    let directory = for_agent(&state, &id).await?;
    Ok((StatusCode::CREATED, Json(directory.agent_view(&id)?)))
}

async fn register<F>(
    state: &AppState,
    mut profile: CustomAgent,
    prefix: &str,
    authorize: impl Fn() -> F,
) -> Result<String, ServerError>
where
    F: std::future::Future<Output = Result<(), ServerError>>,
{
    template(&state.directory, &profile.template_id)?;
    profile.name = profile.name.trim().to_owned();
    if profile.name.is_empty() {
        return Err(ServerError::InvalidRequest(
            "An agent name is required".into(),
        ));
    }
    settings::validate_profile(
        [
            &profile.name,
            &profile.avatar,
            &profile.description,
            &profile.instructions,
        ]
        .map(Some),
    )?;
    let id = format!("{prefix}{}", Uuid::new_v4().simple());
    let mut patch = Map::new();
    patch.insert(id.clone(), serde_json::to_value(&profile)?);
    for _ in 0..5 {
        let (revision, entries) = state.store.settings(KEY).await?;
        if prefix == bots::PREFIX {
            bots::check_name_and_capacity(state, &entries, &profile.name).await?;
        }
        authorize().await?;
        match state
            .store
            .merge_settings(KEY, revision, Value::Object(patch.clone()))
            .await
        {
            Ok(_) => return Ok(id),
            Err(PersistError::StaleRevision) => continue,
            Err(error) => return Err(error.into()),
        }
    }
    Err(PersistError::Conflict("Agent configuration changed concurrently. Retry creation.").into())
}
