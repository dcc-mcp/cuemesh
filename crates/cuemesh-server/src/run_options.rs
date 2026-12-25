use super::*;
use std::collections::{BTreeMap, HashSet};

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub(super) struct RunOptions {
    pub(super) model: Option<String>,
    pub(super) effort: Option<String>,
    pub(super) tier: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) permission_mode: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) skill_ids: Option<Vec<String>>,
    /// Opt out of the scheduler's rate-limit hold for an interactive turn.
    #[serde(alias = "ignoreRateLimitHold", skip_serializing_if = "Option::is_none")]
    pub(super) ignore_rate_limit_hold: Option<bool>,
}

const MODELS: &[&str] = &["sonnet", "haiku", "opus"];
const EFFORT: &[&str] = &[
    "none", "minimal", "low", "medium", "high", "xhigh", "max", "ultra",
];
const PERMISSION_MODES: &[&str] = &[
    "auto",
    "approval",
    "default",
    "acceptEdits",
    "plan",
    "bypassPermissions",
    "read-only",
    "workspace-write",
    "danger-full-access",
];

fn allowed_models(
    entrypoint: &cuemesh_manifest::Entrypoint,
) -> Vec<runtime_discovery::ClaudeModel> {
    let plain = |model: &str| runtime_discovery::ClaudeModel {
        model: model.to_owned(),
        label: None,
    };
    let models = if let Some(declared) = entrypoint.extra.get("models").and_then(Value::as_array) {
        declared
            .iter()
            .filter_map(Value::as_str)
            .map(plain)
            .collect()
    } else if entrypoint
        .extra
        .get("discover_models")
        .and_then(Value::as_bool)
        == Some(true)
    {
        let models = runtime_discovery::claude_models();
        if models.is_empty() {
            MODELS.iter().map(|model| plain(model)).collect()
        } else {
            models
        }
    } else {
        MODELS.iter().map(|model| plain(model)).collect()
    };
    let mut seen = HashSet::new();
    models
        .into_iter()
        .filter(|item| {
            let id = &item.model;
            !id.is_empty()
                && id != "default"
                && !id.starts_with('-')
                && id.len() <= 128
                && id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-_.:/@[]".contains(&b))
                && seen.insert(id.clone())
        })
        .collect()
}

fn fast_models<'a>(
    entrypoint: &'a cuemesh_manifest::Entrypoint,
    models: &[runtime_discovery::ClaudeModel],
) -> Vec<&'a str> {
    entrypoint
        .extra
        .get("fast_models")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .filter(|model| models.iter().any(|item| item.model == *model))
        .collect()
}

pub(super) fn catalog_in_team(
    team: &cuemesh_manifest::TeamManifest,
    agent: &cuemesh_manifest::AgentManifest,
) -> Value {
    if agent.agent_type == AgentType::ModelApi {
        if let Ok(resolved) = team.resolve_model_api(agent) {
            let mut models = resolved.allowed_models;
            if models.is_empty() {
                if let Some(m) = resolved.model {
                    models.push(m);
                }
            }
            let model_labels = agent
                .entrypoints
                .get("model")
                .and_then(|ep| ep.extra.get("model_labels"))
                .filter(|v| v.is_object())
                .cloned()
                .unwrap_or_else(|| json!({}));
            return json!({
                "models": models,
                "model_labels": model_labels,
                "efforts": EFFORT,
                "tiers": ["standard", "primary", "auxiliary"],
                "fast_models": [],
            });
        }
        return json!({"models": [], "efforts": [], "tiers": []});
    }
    catalog(agent)
}

fn discover_enabled(entrypoint: &cuemesh_manifest::Entrypoint) -> bool {
    entrypoint
        .extra
        .get("discover_models")
        .and_then(Value::as_bool)
        == Some(true)
}

fn declared_or_discovered_generic_models(
    entrypoint: &cuemesh_manifest::Entrypoint,
    agent_id: Option<&str>,
) -> Vec<runtime_discovery::ClaudeModel> {
    let plain = |model: &str| runtime_discovery::ClaudeModel {
        model: model.to_owned(),
        label: None,
    };
    let models = if let Some(declared) = entrypoint.extra.get("models").and_then(Value::as_array) {
        declared
            .iter()
            .filter_map(Value::as_str)
            .map(plain)
            .collect()
    } else if discover_enabled(entrypoint) {
        let runtime_id = entrypoint
            .extra
            .get("runtime_id")
            .and_then(Value::as_str)
            .or(agent_id)
            .unwrap_or_default();
        runtime_discovery::local_acp_models(runtime_id)
    } else {
        Vec::new()
    };
    let mut seen = HashSet::new();
    models
        .into_iter()
        .filter(|item| {
            let id = &item.model;
            !id.is_empty()
                && id != "default"
                && !id.starts_with('-')
                && id.len() <= 128
                && id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-_.:/@[]".contains(&b))
                && seen.insert(id.clone())
        })
        .collect()
}

fn format_model_labels(models: &[runtime_discovery::ClaudeModel]) -> BTreeMap<&str, &str> {
    models
        .iter()
        .filter_map(|item| {
            let label = item.label.as_deref().map(str::trim)?;
            (!label.is_empty() && label.len() <= 160 && !label.chars().any(char::is_control))
                .then_some((item.model.as_str(), label))
        })
        .collect()
}

pub(super) fn catalog(agent: &cuemesh_manifest::AgentManifest) -> Value {
    let Some(entrypoint) = agent.entrypoints.get("acp") else {
        return json!({"models": [], "efforts": [], "tiers": []});
    };
    if codex_app_server::matches(entrypoint) {
        let (models, model_labels): (Vec<String>, BTreeMap<String, String>) = if entrypoint
            .extra
            .get("models")
            .and_then(Value::as_array)
            .is_some()
        {
            (
                allowed_models(entrypoint)
                    .into_iter()
                    .map(|item| item.model)
                    .collect(),
                BTreeMap::new(),
            )
        } else if discover_enabled(entrypoint) || runtime_discovery::is_automatic(entrypoint) {
            let discovered = codex_app_server::local_catalog_entries();
            let labels = discovered
                .iter()
                .filter_map(|(model, display_name)| {
                    let label = display_name.trim();
                    (!label.is_empty()
                        && label.len() <= 160
                        && !label.chars().any(char::is_control))
                    .then_some((model.clone(), label.to_owned()))
                })
                .collect();
            (
                discovered.into_iter().map(|(model, _)| model).collect(),
                labels,
            )
        } else {
            (Vec::new(), BTreeMap::new())
        };
        return json!({
            "models": models,
            "model_labels": model_labels,
            "efforts": EFFORT,
            "tiers": ["standard"],
            "fast_models": [],
        });
    }
    if !is_claude_cli(entrypoint) {
        let models = declared_or_discovered_generic_models(entrypoint, Some(&agent.id));
        if models.is_empty() {
            return json!({"models": [], "efforts": [], "tiers": []});
        }
        let labels = format_model_labels(&models);
        return json!({
            "models": models.iter().map(|item| &item.model).collect::<Vec<_>>(),
            "model_labels": labels,
            "efforts": [],
            "tiers": ["standard"],
            "fast_models": [],
        });
    }
    let models = allowed_models(entrypoint);
    let fast = fast_models(entrypoint, &models);
    let tiers = if !fast.is_empty() {
        &["standard", "fast"][..]
    } else {
        &["standard"][..]
    };
    let labels = format_model_labels(&models);
    json!({"models": models.iter().map(|item| &item.model).collect::<Vec<_>>(), "model_labels":labels,
        "efforts": EFFORT, "tiers": tiers, "fast_models": fast})
}

pub(super) async fn get(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ServerError> {
    let directory = custom_agents::for_agent(&state, &id).await?;
    Ok(Json(catalog_in_team(
        directory.team(),
        directory.agent(&id)?,
    )))
}

impl RunOptions {
    pub(super) fn encode_for_model_api(
        &self,
        resolved: &cuemesh_manifest::ResolvedModelApi,
        allowed_skill_ids: &[String],
    ) -> Result<Option<String>, ServerError> {
        if self.model.is_none()
            && self.effort.is_none()
            && self.tier.is_none()
            && self.permission_mode.is_none()
            && self.skill_ids.is_none()
            && self.ignore_rate_limit_hold.is_none()
        {
            return Ok(None);
        }
        if let Some(mode) = self.permission_mode.as_deref() {
            if !PERMISSION_MODES.contains(&mode) {
                return Err(ServerError::InvalidRequest(format!(
                    "Unsupported permission_mode '{mode}'"
                )));
            }
        }
        if let Some(model) = self.model.as_deref() {
            if model.is_empty()
                || model.len() > 128
                || model.chars().any(char::is_control)
                || (!resolved.allowed_models.is_empty()
                    && !resolved
                        .allowed_models
                        .iter()
                        .any(|allowed| allowed == model))
            {
                return Err(ServerError::InvalidRequest(format!(
                    "Model '{model}' is not in the gateway allowlist for this agent"
                )));
            }
        }
        if self
            .effort
            .as_deref()
            .is_some_and(|effort| !EFFORT.contains(&effort))
        {
            return Err(ServerError::InvalidRequest(
                "Effort is unavailable for this agent".into(),
            ));
        }
        if self
            .tier
            .as_deref()
            .is_some_and(|tier| !matches!(tier, "standard" | "primary" | "auxiliary"))
        {
            return Err(ServerError::InvalidRequest(
                "Tier is unavailable for this model-api agent".into(),
            ));
        }
        if let Some(skill_ids) = &self.skill_ids {
            if skill_ids.len() > 16 {
                return Err(ServerError::InvalidRequest(
                    "Run skill_ids must contain at most 16 entries".into(),
                ));
            }
            let mut seen = HashSet::new();
            for skill_id in skill_ids {
                if skill_id.is_empty()
                    || skill_id.trim() != skill_id
                    || skill_id.chars().any(char::is_control)
                    || !seen.insert(skill_id.as_str())
                    || !allowed_skill_ids.iter().any(|allowed| allowed == skill_id)
                {
                    return Err(ServerError::InvalidRequest(format!(
                        "Skill guidance '{skill_id}' is unavailable for this agent"
                    )));
                }
            }
        }
        Ok(Some(json!(self).to_string()))
    }

    pub(super) fn encode_with_skills(
        &self,
        entrypoint: &cuemesh_manifest::Entrypoint,
        allowed_skill_ids: &[String],
    ) -> Result<Option<String>, ServerError> {
        if self.model.is_none()
            && self.effort.is_none()
            && self.tier.is_none()
            && self.permission_mode.is_none()
            && self.skill_ids.is_none()
            && self.ignore_rate_limit_hold.is_none()
        {
            return Ok(None);
        }
        if let Some(mode) = self.permission_mode.as_deref() {
            if !PERMISSION_MODES.contains(&mode) {
                return Err(ServerError::InvalidRequest(format!(
                    "Unsupported permission_mode '{mode}'"
                )));
            }
        }
        let has_model_or_effort_opts = self.model.is_some()
            || self.effort.is_some()
            || self.tier.is_some()
            || self.skill_ids.is_some();
        if has_model_or_effort_opts {
            if codex_app_server::matches(entrypoint) {
                if let Some(model) = self.model.as_deref() {
                    if model.is_empty()
                        || model.starts_with('-')
                        || model.len() > 128
                        || !model
                            .bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b"-_.:/@[]".contains(&b))
                    {
                        return Err(ServerError::InvalidRequest(format!(
                            "Model '{model}' is invalid for this agent"
                        )));
                    }
                }
                if self
                    .effort
                    .as_deref()
                    .is_some_and(|effort| !EFFORT.contains(&effort))
                {
                    return Err(ServerError::InvalidRequest(
                        "Effort is unavailable for this agent".into(),
                    ));
                }
                if self.tier.as_deref().is_some_and(|tier| tier != "standard") {
                    return Err(ServerError::InvalidRequest(
                        "Tier is unavailable for this agent".into(),
                    ));
                }
            } else if is_claude_cli(entrypoint) {
                let models = allowed_models(entrypoint);
                if self.model.as_deref().is_some_and(|model| {
                    !models.iter().any(|item| item.model == model)
                        && !model_catalog::accepts(entrypoint, model)
                }) || self
                    .effort
                    .as_deref()
                    .is_some_and(|effort| !EFFORT.contains(&effort))
                    || self.tier.as_deref().is_some_and(|tier| {
                        tier != "standard"
                            && !(tier == "fast"
                                && self.model.as_deref().is_some_and(|model| {
                                    fast_models(entrypoint, &models).contains(&model)
                                }))
                    })
                {
                    return Err(ServerError::InvalidRequest(
                        "Model, effort or tier is unavailable for this agent".into(),
                    ));
                }
            } else {
                let models = declared_or_discovered_generic_models(entrypoint, None);
                let catalog_model = self
                    .model
                    .as_deref()
                    .is_some_and(|model| model_catalog::accepts(entrypoint, model));
                if (models.is_empty() && !catalog_model)
                    || self.model.as_deref().is_some_and(|model| {
                        !catalog_model && !models.iter().any(|item| item.model == model)
                    })
                    || self.effort.is_some()
                    || self.tier.as_deref().is_some_and(|tier| tier != "standard")
                {
                    return Err(ServerError::InvalidRequest(
                        "Model, effort or tier is unavailable for this agent".into(),
                    ));
                }
            }
        }
        if let Some(skill_ids) = &self.skill_ids {
            if skill_ids.len() > 16 {
                return Err(ServerError::InvalidRequest(
                    "Run skill_ids must contain at most 16 entries".into(),
                ));
            }
            let mut seen = HashSet::new();
            for skill_id in skill_ids {
                if skill_id.is_empty()
                    || skill_id.trim() != skill_id
                    || skill_id.chars().any(char::is_control)
                    || !seen.insert(skill_id.as_str())
                    || !allowed_skill_ids.iter().any(|allowed| allowed == skill_id)
                {
                    return Err(ServerError::InvalidRequest(format!(
                        "Skill guidance '{skill_id}' is unavailable for this agent"
                    )));
                }
            }
        }
        Ok(Some(json!(self).to_string()))
    }

    pub(super) fn apply(&self, command: &mut Command) {
        if let Some(model) = &self.model {
            command.args(["--model", model]);
        }
        if let Some(effort) = &self.effort {
            command.args(["--effort", effort]);
        }
        if let Some(tier) = &self.tier {
            let settings = json!({"fastMode": tier == "fast"});
            command.args(["--settings", &settings.to_string()]);
        }
        if let Some(claude_mode) = self.claude_permission_mode() {
            command.args(["--permission-mode", claude_mode]);
        }
    }

    pub(super) fn claude_permission_mode(&self) -> Option<&'static str> {
        match self.permission_mode.as_deref()? {
            "auto" | "danger-full-access" | "bypassPermissions" => Some("bypassPermissions"),
            "approval" | "default" => Some("default"),
            "workspace-write" | "acceptEdits" => Some("acceptEdits"),
            "read-only" | "plan" => Some("plan"),
            _ => None,
        }
    }

    pub(super) fn codex_sandbox_mode(&self) -> Option<&'static str> {
        match self.permission_mode.as_deref()? {
            "read-only" | "plan" => Some("read-only"),
            "approval" | "workspace-write" | "acceptEdits" | "default" => Some("workspace-write"),
            "auto" | "danger-full-access" | "bypassPermissions" => Some("danger-full-access"),
            _ => None,
        }
    }

    pub(super) fn codex_approval_policy(&self) -> Option<&'static str> {
        match self.permission_mode.as_deref()? {
            "auto" | "danger-full-access" | "bypassPermissions" => Some("never"),
            "approval" | "workspace-write" | "acceptEdits" | "default" | "read-only" | "plan" => {
                Some("on-request")
            }
            _ => None,
        }
    }
}
