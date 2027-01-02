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

async fn dynamic_acp_run_options(
    state: &AppState,
    principal: Option<&cuemesh_core::platform::Principal>,
    agent: &cuemesh_manifest::AgentManifest,
) -> Option<Value> {
    if state.ingress != Ingress::Listener
        || !runtime_policy::local_policy_environment(state)
        || !principal.is_some_and(|p| p.has_role("owner"))
        || agent.enabled == Some(false)
    {
        return None;
    }
    let provider = runtime_policy::PolicyProvider::for_agent(agent);
    if provider != runtime_policy::PolicyProvider::AntigravityAcp {
        return None;
    }
    if state.require_runtime(agent, Operation::Read).is_err()
        || state.require_provider(agent, Operation::Read).is_err()
    {
        return None;
    }
    let entry = agent.entrypoints.get("acp")?;
    let probed = runtime_options::catalog::probe_acp_cached(state, entry, provider, false)
        .await
        .ok()?;
    runtime_options::catalog::project_run_options(&probed).ok()
}

pub(super) async fn get(
    accounts::ScopedState(state): accounts::ScopedState,
    principal: Option<axum::Extension<cuemesh_core::platform::Principal>>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ServerError> {
    let directory = custom_agents::for_agent(&state, &id).await?;
    let fallback_agent;
    let (agent, from_fallback) = match directory.agent(&id) {
        Ok(agent) => (agent, false),
        Err(DirectoryError::AgentNotFound(_)) => {
            fallback_agent = runtime_discovery::resolve_installed_builtin_agent(&state, &id)
                .await
                .ok_or_else(|| DirectoryError::AgentNotFound(id.clone()))?;
            state.require_runtime(&fallback_agent, Operation::Read)?;
            state.require_provider(&fallback_agent, Operation::Read)?;
            (&fallback_agent, true)
        }
        Err(err) => return Err(err.into()),
    };
    if let Some(dynamic) =
        dynamic_acp_run_options(&state, principal.as_ref().map(|ext| &ext.0), agent).await
    {
        return Ok(Json(dynamic));
    }
    if from_fallback {
        Ok(Json(catalog(agent)))
    } else {
        Ok(Json(catalog_in_team(directory.team(), agent)))
    }
}

pub(super) async fn validate_cached_acp_options(
    state: &AppState,
    agent: &cuemesh_manifest::AgentManifest,
    entrypoint: &cuemesh_manifest::Entrypoint,
    options: &RunOptions,
) -> Result<(), ServerError> {
    if options.model.is_none() && options.effort.is_none() {
        return Ok(());
    }
    let provider = runtime_policy::PolicyProvider::for_agent(agent);
    if provider != runtime_policy::PolicyProvider::AntigravityAcp {
        return Ok(());
    }
    let Some(catalog) =
        runtime_options::catalog::cached_run_options(state, entrypoint, provider).await
    else {
        return Ok(());
    };
    if let Some(model) = options.model.as_deref() {
        if !catalog["models"]
            .as_array()
            .is_some_and(|items| items.iter().any(|item| item.as_str() == Some(model)))
        {
            return Err(ServerError::InvalidRequest(format!(
                "Model '{model}' is not advertised for this agent"
            )));
        }
    }
    if let Some(effort) = options.effort.as_deref() {
        if !catalog["efforts"]
            .as_array()
            .is_some_and(|items| items.iter().any(|item| item.as_str() == Some(effort)))
        {
            return Err(ServerError::InvalidRequest(format!(
                "Effort '{effort}' is not advertised for this agent"
            )));
        }
    }
    Ok(())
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
            let is_antigravity = runtime_policy::PolicyProvider::for_entrypoint(entrypoint)
                == runtime_policy::PolicyProvider::AntigravityAcp;
            if codex_app_server::matches(entrypoint)
                || pi_rpc::matches(entrypoint)
                || is_antigravity
            {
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
                if let Some(effort) = self.effort.as_deref() {
                    let effort_ok = if is_antigravity {
                        !effort.is_empty()
                            && !effort.starts_with('-')
                            && effort.len() <= 128
                            && effort
                                .bytes()
                                .all(|b| b.is_ascii_alphanumeric() || b"-_.:/@[]".contains(&b))
                    } else {
                        EFFORT.contains(&effort)
                    };
                    if !effort_ok {
                        return Err(ServerError::InvalidRequest(
                            "Effort is unavailable for this agent".into(),
                        ));
                    }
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

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use cuemesh_manifest::ManifestSet;
    use cuemesh_persist::SqliteStore;
    use tower::ServiceExt;

    async fn build_partial_manifest_state(
        dir: &std::path::Path,
        mode: &str,
        bind: &str,
        installed_ids: &[&str],
    ) -> AppState {
        std::fs::write(
            dir.join("claude.cuemesh.yaml"),
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata: {name: partial-team}
agents:
  - id: claude
    type: claude
    entrypoints:
      acp:
        command: [claude]
        protocol: claude-cli
        models: [custom-sonnet]
"#,
        )
        .unwrap();
        let directory = Directory::new(ManifestSet::load(dir).unwrap());
        let store = Arc::new(SqliteStore::open_memory().unwrap());
        store.migrate().await.unwrap();
        let mut state = AppState::new(directory, store, mode, bind, None)
            .unwrap()
            .with_manifest_directory(dir.to_path_buf());
        state.local_discovery = Some(runtime_discovery::Discovery::static_for_test(
            dir.to_path_buf(),
            installed_ids,
        ));
        state
    }

    async fn fetch_run_options(app: &Router, agent_id: &str) -> (StatusCode, Value) {
        fetch_run_options_with_token(app, agent_id, None).await
    }

    async fn fetch_run_options_with_token(
        app: &Router,
        agent_id: &str,
        token: Option<&str>,
    ) -> (StatusCode, Value) {
        let mut req = Request::builder().uri(format!("/api/v1/agents/{agent_id}/run-options"));
        if let Some(token) = token {
            req = req.header(header::AUTHORIZATION, format!("Bearer {token}"));
        }
        let response = app
            .clone()
            .oneshot(req.body(Body::empty()).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), 16 * 1024)
            .await
            .unwrap();
        (status, serde_json::from_slice(&bytes).unwrap())
    }

    #[tokio::test]
    async fn run_options_falls_back_to_locally_discovered_builtin_runtimes() {
        let dir = tempfile::tempdir().unwrap();
        let state = build_partial_manifest_state(
            dir.path(),
            "local",
            "127.0.0.1:7474",
            &["codex", "claude-code", "pi"],
        )
        .await;
        let app = router(state);

        // Explicit manifest agent uses its declared models directly.
        let (status, claude) = fetch_run_options(&app, "claude").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(claude["models"], json!(["custom-sonnet"]));

        // Built-in locally discovered runtimes absent from `--dir` succeed gracefully.
        let (status, codex) = fetch_run_options(&app, "codex").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(codex["models"], json!([]));
        assert_eq!(codex["tiers"], json!(["standard"]));
        assert!(codex["efforts"].as_array().is_some_and(|e| !e.is_empty()));

        let (status, claude_code) = fetch_run_options(&app, "claude-code").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(claude_code["models"], json!(["sonnet", "haiku", "opus"]));
        assert_eq!(claude_code["tiers"], json!(["standard"]));

        let (status, pi) = fetch_run_options(&app, "pi").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(pi["tiers"], json!(["standard"]));

        // Uninstalled built-in runtime and unknown agent IDs still return 404.
        let (status, _) = fetch_run_options(&app, "auggie").await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        let (status, _) = fetch_run_options(&app, "nonexistent-agent").await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn run_options_fallback_respects_resource_policy_and_host_scope() {
        let dir = tempfile::tempdir().unwrap();
        let policy_path = dir.path().join("policy.yaml");
        std::fs::write(&policy_path, "runtimes:\n  codex: disabled\n").unwrap();
        let state = build_partial_manifest_state(
            dir.path(),
            "local",
            "127.0.0.1:7474",
            &["codex", "claude-code"],
        )
        .await
        .with_resource_policy(policy_path)
        .unwrap();
        let app = router(state.clone());

        let (status, _) = fetch_run_options(&app, "codex").await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        let (status, _) = fetch_run_options(&app, "claude-code").await;
        assert_eq!(status, StatusCode::OK);

        // Cloud Relay ingress and non-local modes must never fall back to host PATH runtimes.
        let mut authed_state = state.clone();
        authed_state.token = Some("relay-owner-token".into());
        let relayed = router(authed_state.relay_ingress());
        let (status, _) =
            fetch_run_options_with_token(&relayed, "claude-code", Some("relay-owner-token")).await;
        assert_eq!(status, StatusCode::NOT_FOUND);

        let team_state =
            build_partial_manifest_state(dir.path(), "team", "127.0.0.1:7474", &["codex"]).await;
        let team_app = router(team_state);
        let (status, _) = fetch_run_options(&team_app, "codex").await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn run_options_dynamically_returns_antigravity_models_and_thought_levels() {
        let dir = tempfile::tempdir().unwrap();
        let state =
            build_partial_manifest_state(dir.path(), "local", "127.0.0.1:7474", &["antigravity"])
                .await;
        state
            .acp_catalogs
            .seed_for_test(
                "agy",
                runtime_policy::PolicyProvider::AntigravityAcp,
                json!({
                    "models": [
                        { "value": "model-alpha", "name": "Alpha Model" },
                        { "value": "model-beta", "name": "Beta Model" }
                    ],
                    "current_model": "model-alpha",
                    "efforts": [
                        { "value": "low", "name": "Low" },
                        { "value": "medium", "name": "Medium" },
                        { "value": "high", "name": "High" },
                        { "value": "xhigh", "name": "Extra" }
                    ],
                    "current_effort": "high"
                }),
            )
            .await;

        let app = router(state.clone());
        let (status, body) = fetch_run_options(&app, "antigravity").await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["models"], json!(["model-alpha", "model-beta"]));
        assert_eq!(body["model_labels"]["model-alpha"], "Alpha Model");
        assert_eq!(body["current_model"], "model-alpha");
        assert_eq!(body["efforts"], json!(["low", "medium", "high", "xhigh"]));
        assert_eq!(body["effort_labels"]["xhigh"], "Extra");
        assert_eq!(body["current_effort"], "high");
        assert_eq!(body["tiers"], json!(["standard"]));

        // Relayed ingress must never trigger local ACP discovery fallback.
        let mut authed = state.clone();
        authed.token = Some("relay-owner-token".into());
        let relayed = router(authed.relay_ingress());
        let (status, _) =
            fetch_run_options_with_token(&relayed, "antigravity", Some("relay-owner-token")).await;
        assert_eq!(status, StatusCode::NOT_FOUND);

        // Advertised model, effort, and standard tier pass run admission while
        // unadvertised or invalid values are rejected cleanly.
        let agy_agent = runtime_discovery::resolve_installed_builtin_agent(&state, "antigravity")
            .await
            .expect("discovered antigravity agent");
        let agy_entry = agy_agent.entrypoints.get("acp").expect("acp entrypoint");

        let valid = RunOptions {
            model: Some("model-alpha".into()),
            effort: Some("xhigh".into()),
            tier: Some("standard".into()),
            ..Default::default()
        };
        assert!(valid.encode_with_skills(agy_entry, &[]).unwrap().is_some());
        assert!(
            validate_cached_acp_options(&state, &agy_agent, agy_entry, &valid)
                .await
                .is_ok()
        );

        let bad_tier = RunOptions {
            tier: Some("fast".into()),
            ..Default::default()
        };
        assert!(bad_tier.encode_with_skills(agy_entry, &[]).is_err());

        let bad_model_syntax = RunOptions {
            model: Some("--inject".into()),
            ..Default::default()
        };
        assert!(bad_model_syntax.encode_with_skills(agy_entry, &[]).is_err());

        let bad_effort_syntax = RunOptions {
            effort: Some("--inject".into()),
            ..Default::default()
        };
        assert!(bad_effort_syntax
            .encode_with_skills(agy_entry, &[])
            .is_err());

        let unadvertised_model = RunOptions {
            model: Some("model-unadvertised".into()),
            ..Default::default()
        };
        assert!(
            validate_cached_acp_options(&state, &agy_agent, agy_entry, &unadvertised_model)
                .await
                .is_err()
        );

        let unadvertised_effort = RunOptions {
            effort: Some("ultra".into()),
            ..Default::default()
        };
        assert!(
            validate_cached_acp_options(&state, &agy_agent, agy_entry, &unadvertised_effort)
                .await
                .is_err()
        );
    }
}
