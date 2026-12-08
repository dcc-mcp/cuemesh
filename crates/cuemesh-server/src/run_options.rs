use super::*;
use std::collections::{BTreeMap, HashSet};

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub(super) struct RunOptions {
    pub(super) model: Option<String>,
    pub(super) effort: Option<String>,
    pub(super) tier: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) skill_ids: Option<Vec<String>>,
}

const MODELS: &[&str] = &["sonnet", "haiku", "opus"];
const EFFORT: &[&str] = &["low", "medium", "high", "xhigh", "max"];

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

pub(super) fn catalog(agent: &cuemesh_manifest::AgentManifest) -> Value {
    let Some(entrypoint) = agent
        .entrypoints
        .get("acp")
        .filter(|entrypoint| is_claude_cli(entrypoint))
    else {
        return json!({"models": [], "efforts": [], "tiers": []});
    };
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
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ServerError> {
    let directory = custom_agents::for_agent(&state, &id).await?;
    Ok(Json(catalog(directory.agent(&id)?)))
}

impl RunOptions {
    pub(super) fn encode_with_skills(
        &self,
        entrypoint: &cuemesh_manifest::Entrypoint,
        allowed_skill_ids: &[String],
    ) -> Result<Option<String>, ServerError> {
        if self.model.is_none()
            && self.effort.is_none()
            && self.tier.is_none()
            && self.skill_ids.is_none()
        {
            return Ok(None);
        }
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
                        && self
                            .model
                            .as_deref()
                            .is_some_and(|model| fast_models(entrypoint, &models).contains(&model)))
            })
        {
            return Err(ServerError::InvalidRequest(
                "Model, effort or tier is unavailable for this agent".into(),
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
    }
}
