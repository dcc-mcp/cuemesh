use super::*;
use std::collections::{BTreeMap, HashSet};

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub(super) struct RunOptions {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) notification: Option<cuemesh_core::notification::NotificationPolicy>,
    pub(super) model: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "engine_selection::deserialize"
    )]
    pub(super) execution: Option<engine_selection::Execution>,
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
    "none",
    "minimal",
    "low",
    "medium",
    "high",
    "xhigh",
    "max",
    "ultra",
    "persistent",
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
        let models = runtime_discovery::claude_models(
            entrypoint
                .extra
                .get("claude_config_dir")
                .and_then(Value::as_str),
        );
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
            return json!({
                "models": models,
                "model_labels": {},
                "efforts": EFFORT,
                "tiers": ["standard", "primary", "auxiliary"],
                "fast_models": [],
            });
        }
        return json!({"models": [], "efforts": [], "tiers": []});
    }
    catalog(agent)
}

pub(super) fn catalog(agent: &cuemesh_manifest::AgentManifest) -> Value {
    let Some(entrypoint) = agent.entrypoints.get("acp") else {
        return json!({"models": [], "efforts": [], "tiers": []});
    };
    if codex_app_server::matches(entrypoint) || pi_rpc::matches(entrypoint) {
        let models = if entrypoint
            .extra
            .get("models")
            .and_then(Value::as_array)
            .is_some()
        {
            allowed_models(entrypoint)
                .into_iter()
                .map(|item| item.model)
                .collect::<Vec<_>>()
        } else {
            Vec::new()
        };
        return json!({
            "models": models,
            "model_labels": {},
            "efforts": EFFORT,
            "tiers": ["standard"],
            "fast_models": [],
        });
    }
    if !is_claude_cli(entrypoint) {
        return json!({"models": [], "efforts": [], "tiers": []});
    }
    let models = allowed_models(entrypoint);
    let fast = fast_models(entrypoint, &models);
    let tiers = if !fast.is_empty() {
        &["standard", "fast"][..]
    } else {
        &["standard"][..]
    };
    let labels: BTreeMap<_, _> = models
        .iter()
        .filter_map(|item| {
            let label = item.label.as_deref().map(str::trim)?;
            (!label.is_empty() && label.len() <= 160 && !label.chars().any(char::is_control))
                .then_some((&item.model, label))
        })
        .collect();
    json!({"models": models.iter().map(|item| &item.model).collect::<Vec<_>>(), "model_labels":labels,
        "efforts": EFFORT, "tiers": tiers, "fast_models": fast})
}

pub(super) async fn get(
    accounts::ScopedState(state): accounts::ScopedState,
    Path(id): Path<String>,
) -> Result<Json<Value>, ServerError> {
    let directory = custom_agents::for_agent(&state, &id).await?;
    Ok(Json(catalog_in_team(
        directory.team(),
        directory.agent(&id)?,
    )))
}

impl RunOptions {
    pub(super) fn with_notification(
        mut self,
        notification: Option<cuemesh_core::notification::NotificationPolicy>,
    ) -> Result<Self, ServerError> {
        if let Some(policy) = notification {
            if self.notification.is_some() {
                return Err(ServerError::InvalidRequest(
                    "declare notification either at the top level or in options".into(),
                ));
            }
            self.notification = Some(policy);
        }
        Ok(self)
    }

    pub(super) fn encode_for_model_api(
        &self,
        resolved: &cuemesh_manifest::ResolvedModelApi,
        allowed_skill_ids: &[String],
    ) -> Result<Option<String>, ServerError> {
        if self.execution.is_some() {
            return Err(engine_selection::incompatible());
        }
        if self.model.is_none()
            && self.effort.is_none()
            && self.tier.is_none()
            && self.permission_mode.is_none()
            && self.skill_ids.is_none()
            && self.ignore_rate_limit_hold.is_none()
            && self.notification.is_none()
        {
            return Ok(None);
        }
        if let Some(mode) = self.permission_mode.as_deref() {
            runtime_policy::validate_run_permission_mode(
                runtime_policy::PolicyProvider::ModelApi,
                mode,
            )?;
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
        if self.execution.is_some() {
            return Err(engine_selection::incompatible());
        }
        if self.model.is_none()
            && self.effort.is_none()
            && self.tier.is_none()
            && self.permission_mode.is_none()
            && self.skill_ids.is_none()
            && self.ignore_rate_limit_hold.is_none()
            && self.notification.is_none()
        {
            return Ok(None);
        }
        if let Some(mode) = self.permission_mode.as_deref() {
            runtime_policy::validate_run_permission_mode(
                runtime_policy::PolicyProvider::for_entrypoint(entrypoint),
                mode,
            )?;
        }
        let has_model_or_effort_opts = self.model.is_some()
            || self.effort.is_some()
            || self.tier.is_some()
            || self.skill_ids.is_some();
        if has_model_or_effort_opts {
            if codex_app_server::matches(entrypoint) || pi_rpc::matches(entrypoint) {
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
            } else {
                let models = allowed_models(entrypoint);
                if !is_claude_cli(entrypoint)
                    || self
                        .model
                        .as_deref()
                        .is_some_and(|model| !models.iter().any(|item| item.model == model))
                    || self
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

    pub(super) fn apply(&self, command: &mut Command, disable_hooks: bool) {
        if let Some(model) = &self.model {
            command.args(["--model", model]);
        }
        if let Some(effort) = &self.effort {
            command.args(["--effort", effort]);
        }
        // The CLI accepts a single settings document. A tier change must
        // never override the protection on a scoped DCC invocation.
        let mut settings = serde_json::Map::new();
        if disable_hooks {
            settings.insert("disableAllHooks".into(), json!(true));
        }
        if let Some(tier) = &self.tier {
            settings.insert("fastMode".into(), json!(tier == "fast"));
        }
        if !settings.is_empty() {
            let settings = Value::Object(settings);
            command.args(["--settings", &settings.to_string()]);
        }
        if let Some(claude_mode) = self.claude_permission_mode() {
            command.args(["--permission-mode", claude_mode]);
        }
    }

    pub(super) fn claude_permission_mode(&self) -> Option<&'static str> {
        runtime_policy::validate_claude_permission_mode(self.permission_mode.as_deref()?).ok()
    }

    pub(super) fn codex_sandbox_mode(&self) -> Option<&'static str> {
        runtime_policy::map_codex_permission_mode(self.permission_mode.as_deref()?)
            .ok()
            .map(|(sandbox, _)| sandbox)
    }
}
