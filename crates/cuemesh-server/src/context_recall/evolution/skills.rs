//! Recommend existing prompt guidance by ID. Reproduce a reviewed selection
//! from a completed run without inferring success, loading guidance or running it.
use super::*;
use cuemesh_evolution::{Edit, Evaluator, Rank};
use std::collections::BTreeSet;

async fn allowed(state: &AppState, client: &str) -> Result<BTreeSet<String>, ServerError> {
    let directory = custom_agents::for_agent(state, client).await?;
    let agent = directory.agent(client)?;
    if agent.enabled == Some(false) {
        return Ok(BTreeSet::new());
    }
    Ok(subagents::prompt_guidance_ids(&directory, client)?
        .into_iter()
        .collect())
}

fn invalid() -> ServerError {
    ServerError::InvalidRequest("expected a visible completed prompt with matching text and zero or one enabled guidance skill".into())
}

#[derive(PartialEq, Eq)]
pub(super) struct Selections {
    pub(super) labels: Vec<Option<String>>,
    allowed: BTreeSet<String>,
}

impl Selections {
    pub(super) async fn load(access: &Access, data: &Experiment) -> Result<Self, ServerError> {
        let allowed = allowed(&access.state, &access.client).await?;
        let mut labels = Vec::new();
        for row in data.training.iter().chain(&data.holdout) {
            let target = &row.target;
            if Recall(&access.state)
                .client(&target.context_id)
                .await?
                .as_ref()
                != Some(&access.client)
            {
                return Err(missing());
            }
            let task = access
                .state
                .store
                .get_task(&target.record_id)
                .await?
                .filter(|t| {
                    t.session_id.as_ref() == Some(&target.context_id) && t.agent_id == access.client
                })
                .ok_or_else(missing)?;
            if task.kind != "prompt" || task.status != "completed" || task.prompt != row.q {
                return Err(invalid());
            }
            let options = task
                .options_json
                .as_deref()
                .map(serde_json::from_str::<run_options::RunOptions>)
                .transpose()
                .map_err(|_| invalid())?
                .unwrap_or_default();
            let choice = match options.skill_ids.as_deref().unwrap_or_default() {
                [] => None,
                [id] if allowed.contains(id) => Some(id.clone()),
                _ => return Err(invalid()),
            };
            labels.push(choice);
        }
        Ok(Self { labels, allowed })
    }

    pub(super) fn validate(&self, edits: &[Edit]) -> Result<(), ServerError> {
        if edits
            .iter()
            .filter_map(Edit::terms)
            .any(|(_, skill)| !self.allowed.contains(skill))
        {
            return Err(invalid());
        }
        Ok(())
    }
}

/// Keep the natural language around tool names, paths and IDs. A separator
/// prevents the words on either side from forming a new phrase. Use the same
/// projection for proposing a trigger, scoring it and suggesting a Skill.
pub(super) fn matching_text(prompt: &str) -> String {
    let mut text = String::with_capacity(prompt.len());
    let is_part = |c: char| c.is_alphanumeric() || "_./\\@:-".contains(c);
    let mut rest = prompt;
    while let Some(start) = rest.find(is_part) {
        text.push_str(&rest[..start]);
        rest = &rest[start..];
        let len = rest.find(|c| !is_part(c)).unwrap_or(rest.len());
        let token = &rest[..len];
        let word = token.trim_end_matches(['.', ':']);
        if word.chars().any(char::is_numeric) || word.contains(['_', '/', '\\', '@', ':', '.']) {
            text.push('?');
        } else {
            text.push_str(word);
        }
        if word.len() < token.len() {
            text.push('.');
        }
        rest = &rest[len..];
    }
    text.push_str(rest);
    text
}

impl Evaluator for Selections {
    type Error = ServerError;
    async fn evaluate(&self, id: usize, alternative: Option<&str>) -> Result<Rank, Self::Error> {
        let selected = alternative.filter(|s| self.allowed.contains(*s));
        Ok(if selected == self.labels[id].as_deref() {
            Rank::First
        } else {
            Rank::Miss
        })
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SuggestRequest {
    pub(crate) q: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Suggestion {
    pub(crate) revision: i64,
    pub(crate) skill_id: Option<String>,
}

pub(crate) async fn suggestion(
    state: &AppState,
    client: &str,
    q: &str,
) -> Result<Suggestion, ServerError> {
    if !valid_id(client)
        || q.len() > 256
        || !q.chars().any(char::is_alphanumeric)
        || q.chars().any(char::is_control)
        || !safe_text(q)
    {
        return Err(ServerError::InvalidRequest(
            "expected scope=skills and a short prompt".into(),
        ));
    }
    let (revision, history) = load(state, &key(client, Domain::Skills)).await?;
    let book = history.current();
    let skill = match book.alternative(&matching_text(q)) {
        Some(id) if allowed(state, client).await?.contains(id) => Some(id),
        _ => None,
    };
    Ok(Suggestion {
        revision,
        skill_id: skill.map(str::to_owned),
    })
}

pub(super) async fn suggest(
    access: Access,
    Json(request): Json<SuggestRequest>,
) -> Result<Response, ServerError> {
    if access.domain != Domain::Skills {
        return Err(ServerError::InvalidRequest(
            "suggest requires scope=skills".into(),
        ));
    }
    let result = suggestion(&access.state, &access.client, &request.q).await?;
    Ok(response(result.revision, serde_json::to_value(result)?))
}
