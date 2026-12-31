//! One selection per live call. Only the immutable turn options reach the scheduler.
//! In particular, never write the agent profile or the managed ACP session picker.
use super::*;
use cuemesh_core::platform::Principal;

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Changes {
    #[serde(default, deserialize_with = "model_field")]
    pub model: Option<String>,
    pub expected_model_revision: Option<u64>,
    pub effort: Option<String>,
    pub permission_mode: Option<String>,
}

// Missing means keep the current selection. An explicit null or non-string is
// invalid and must go through the same error path as an empty model ID.
fn model_field<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<String>, D::Error> {
    Ok(Some(
        Value::deserialize(deserializer)?
            .as_str()
            .unwrap_or_default()
            .to_owned(),
    ))
}

impl Changes {
    pub fn is_empty(&self) -> bool {
        self.model.is_none()
            && self.expected_model_revision.is_none()
            && self.effort.is_none()
            && self.permission_mode.is_none()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Execution {
    pub model: Option<String>,
    pub revision: u64,
    pub effort: Option<String>,
    pub permission_mode: Option<String>,
    pub last_model_receipt: Option<Value>,
    per_turn: bool,
    implicit_effort: Option<String>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ModelSource {
    Saved,
    Client,
    Spoken,
}

impl Execution {
    /// Pre-warm the Codex model catalog cache for `agent_id` so the next
    /// `Execution::initial` validates the requested model in `< 1 ms`.
    pub(super) async fn prewarm_catalog(
        state: &AppState,
        agent_id: &str,
        launch: &agent_env::Launch,
    ) -> bool {
        let Ok(directory) = custom_agents::for_agent(state, agent_id).await else {
            return false;
        };
        let Ok(agent) = directory.agent(agent_id) else {
            return false;
        };
        if state
            .require_runtime(agent, crate::Operation::Change)
            .is_err()
        {
            return false;
        }
        let Some(codex) = agent
            .entrypoints
            .get("acp")
            .filter(|e| codex_app_server::matches(e) && !e.extra.contains_key("models"))
        else {
            return false;
        };
        state
            .codex_catalogs
            .models(codex, launch.clone())
            .await
            .is_ok()
    }

    pub async fn initial(
        state: &AppState,
        session: &SessionRecord,
        principal: &Principal,
        req: &CreateLiveSessionRequest,
        config: &LiveConfig,
    ) -> Result<Self, LiveCallError> {
        let directory = custom_agents::for_agent(state, &session.agent_id).await?;
        let agent = directory.agent(&session.agent_id)?;
        // A session-only switch would mutate the conversation after hang-up.
        let per_turn = model_api::is_model_api_agent(agent)
            || agent
                .entrypoints
                .get("acp")
                .is_some_and(|entry| codex_app_server::matches(entry) || is_claude_cli(entry));
        let mut initial = Self {
            model: if per_turn {
                default_model(state, &session.agent_id).await
            } else {
                None
            },
            revision: 0,
            effort: None,
            permission_mode: normalize_optional_permission_mode(req.permission_mode.as_deref()),
            last_model_receipt: None,
            per_turn,
            implicit_effort: per_turn.then(|| "low".into()),
        };
        if initial.model.is_none()
            && agent
                .entrypoints
                .get("acp")
                .is_some_and(codex_app_server::matches)
        {
            let (_, saved) = codex_app_server::selection(state, &session.id).await?;
            initial.model =
                saved.and_then(|selection| normalize_optional_model(Some(&selection.model)));
        }
        // An account preference can belong to a different runtime. Only
        // inherit its effort if it also applies to this model.
        let saved_model = config.execution_model.as_deref().filter(|_| per_turn);
        let (requested, source) = match req.model.as_deref() {
            Some(id) => {
                initial.authorize(principal)?;
                (Some(id), ModelSource::Client)
            }
            None => (saved_model, ModelSource::Saved),
        };
        if let Some(raw) = req.effort.as_deref() {
            initial.set_effort(raw)?;
        } else if per_turn && (saved_model.is_none() || saved_model == requested.map(str::trim)) {
            initial.effort = normalize_optional_effort(config.execution_effort.as_deref());
        }
        if let Some(raw) = requested {
            initial.check_grant(state, &session.id).await?;
            initial
                .select(state, &session.agent_id, raw, source, req.effort.is_some())
                .await?;
            initial.check_grant(state, &session.id).await?;
        }
        Ok(initial)
    }

    pub(super) fn error(
        &self,
        status: StatusCode,
        code: &'static str,
        message: &'static str,
    ) -> LiveCallError {
        LiveCallError::ModelSelection {
            status,
            code,
            message,
            model: self.model.clone(),
            revision: self.revision,
        }
    }

    fn unsupported(&self) -> LiveCallError {
        self.error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "unsupported_model",
            "Choose a model supported by this agent's run options or Codex model catalog. Session-only runtimes cannot switch models for one call.",
        )
    }

    fn authorize(&self, principal: &Principal) -> Result<(), LiveCallError> {
        accounts::require_owner(principal).map_err(|_| {
            self.error(
                StatusCode::FORBIDDEN,
                "forbidden",
                "Ask the owner to change the execution model for this call.",
            )
        })
    }

    async fn check_grant(&self, state: &AppState, session_id: &str) -> Result<(), LiveCallError> {
        match runtime_policy::ensure_session_not_revoked(
            state.store.as_ref(), session_id, &state.scope.account_id,
        ).await {
            Ok(_) => Ok(()),
            Err(ServerError::Forbidden | ServerError::Unauthorized | ServerError::Conflict(_)) => Err(self.error(
                StatusCode::FORBIDDEN,
                "forbidden",
                "Confirm the session's execution policy before changing its model.",
            )),
            Err(_) => Err(self.error(StatusCode::SERVICE_UNAVAILABLE, "policy_unavailable",
                "Could not verify this session's execution policy. Retry when the service is available.")),
        }
    }

    fn stale(&self) -> LiveCallError {
        self.error(
            StatusCode::CONFLICT,
            "model_revision_conflict",
            "The call options changed. Refresh this call and retry with the current modelRevision.",
        )
    }

    fn set_effort(&mut self, raw: &str) -> Result<(), LiveCallError> {
        let level = normalize_optional_effort(Some(raw));
        if level.is_none() && !raw.is_empty() && raw != "default" {
            return Err(self.error(
                StatusCode::BAD_REQUEST,
                "invalid_effort",
                "Choose a supported reasoning effort or 'default'.",
            ));
        }
        self.effort = level;
        Ok(())
    }

    // Only called on an unpublished initial selection or a staged copy.
    async fn select(
        &mut self,
        state: &AppState,
        agent_id: &str,
        raw: &str,
        source: ModelSource,
        explicit_effort: bool,
    ) -> Result<(), LiveCallError> {
        let requested = raw.trim();
        if requested.is_empty() || requested.len() > 128 || raw.chars().any(char::is_control) {
            return Err(self.error(
                StatusCode::BAD_REQUEST,
                "invalid_model",
                "Supply one model ID of 1 to 128 bytes, or 'default' to restore the agent model.",
            ));
        }
        if !self.per_turn {
            return Err(self.unsupported());
        }
        let reset =
            requested.eq_ignore_ascii_case("default") || requested.eq_ignore_ascii_case("auto");
        let requested = if reset {
            default_model(state, agent_id)
                .await
                .ok_or_else(|| self.unsupported())?
        } else {
            requested.to_owned()
        };
        let directory = custom_agents::for_agent(state, agent_id).await?;
        let agent = directory.agent(agent_id)?;
        state.require_runtime(agent, crate::Operation::Change)?;
        let entry = agent.entrypoints.get("acp");
        let mut implicit_effort = Some("low".to_owned());
        let spoken = source == ModelSource::Spoken;
        let native = if let Some(codex) =
            entry.filter(|e| codex_app_server::matches(e) && !e.extra.contains_key("models"))
        {
            let models = state
                .codex_catalogs
                .models(codex, state.runtime_launch()?)
                .await
                .map_err(|_| {
                    self.error(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "model_catalog_unavailable",
                        "Refresh the Codex model catalog and retry when it is available.",
                    )
                })?;
            // Access may have changed while the process was loading its catalog.
            state.require_runtime(agent, crate::Operation::Change)?;
            Some(models)
        } else {
            None
        };
        let model = if let Some(models) = &native {
            match_codex_model(&requested, spoken, models)
        } else {
            let catalog = run_options::catalog_in_team(directory.team(), agent);
            match_model(
                &requested,
                spoken,
                catalog["models"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str),
            )
        };
        let Some(model) = model else {
            // Only a confirmed catalog miss for an implicit preference may
            // retain the agent/session default. Never mask a lookup failure.
            if source == ModelSource::Saved {
                if !explicit_effort {
                    self.effort = None;
                }
                return Ok(());
            }
            return Err(self.unsupported());
        };
        if let Some(models) = native {
            let choice = models
                .iter()
                .find(|m| m.model == model)
                .ok_or_else(|| self.unsupported())?;
            if self
                .effort
                .as_deref()
                .is_some_and(|level| !choice.supports(level))
            {
                if explicit_effort {
                    return Err(self.error(
                        StatusCode::UNPROCESSABLE_ENTITY,
                        "unsupported_effort",
                        "Choose a reasoning effort advertised for this model.",
                    ));
                }
                self.effort = choice.preferred_live_effort();
            }
            implicit_effort = choice.preferred_live_effort();
        }
        let options = run_options::RunOptions {
            model: Some(model.clone()),
            effort: self.effort.clone().or_else(|| implicit_effort.clone()),
            ..Default::default()
        };
        if model_api::is_model_api_agent(agent) {
            let resolved = directory
                .team()
                .resolve_model_api(agent)
                .map_err(|_| self.unsupported())?;
            if resolved.protocol == cuemesh_manifest::ModelApiProtocol::Gemini
                && model_api::validate_gemini_model_path(&model).is_err()
            {
                return Err(self.unsupported());
            }
            options
                .encode_for_model_api(&resolved, &[])
                .map_err(|_| self.unsupported())?;
            if !model_api::is_available(directory.team(), agent, &state.scope) {
                return Err(self.error(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "model_unavailable",
                    "Configure the model provider for this account and try again.",
                ));
            }
        } else {
            options
                .encode_with_skills(entry.ok_or_else(|| self.unsupported())?, &[])
                .map_err(|_| self.unsupported())?;
        }
        self.model = Some(model);
        self.implicit_effort = implicit_effort;
        Ok(())
    }

    pub fn run_options(&self, default_permission: &str) -> run_options::RunOptions {
        run_options::RunOptions {
            model: self.model.clone(),
            effort: if self.per_turn {
                self.effort.clone().or_else(|| self.implicit_effort.clone())
            } else {
                None
            },
            permission_mode: Some(
                self.permission_mode
                    .clone()
                    .unwrap_or_else(|| default_permission.to_owned()),
            ),
            ..Default::default()
        }
    }

    pub fn payload(&self, call: &ActiveCall) -> Value {
        json!({
            "callId": call.call_id,
            "sessionId": call.session_id,
            "agentId": call.agent_id,
            "provider": call.provider,
            "model": self.model,
            "modelRevision": self.revision,
            "effort": self.effort,
            "permissionMode": self.permission_mode,
        })
    }
}

async fn default_model(state: &AppState, agent_id: &str) -> Option<String> {
    if let Some(model) = resolve_agent_default_model(state, agent_id).await {
        return Some(model);
    }
    let directory = custom_agents::for_agent(state, agent_id).await.ok()?;
    let agent = directory.agent(agent_id).ok()?;
    let resolved = directory.team().resolve_model_api(agent).ok()?;
    resolved
        .model
        .or_else(|| resolved.allowed_models.first().cloned())
}

// Spoken punctuation and spacing are accepted only for a unique match in the
// advertised catalog. Client IDs must match exact slug (or unique display name
// for custom/gateway catalogs such as "Alpha 4 Flash · Custom" -> "acme/alpha-4-flash").
fn normalize_model_key(raw: &str) -> String {
    raw.trim()
        .to_ascii_lowercase()
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .collect()
}

pub(super) fn match_codex_model(
    requested: &str,
    spoken: bool,
    models: &[codex_app_server::Model],
) -> Option<String> {
    if let Some(exact) = models.iter().find(|m| m.model == requested) {
        return Some(exact.model.clone());
    }
    // Exact display_name match (e.g. client or UI sends "Alpha 4 Flash · Custom").
    let mut display_candidate: Option<&str> = None;
    let mut display_ambiguous = false;
    for m in models {
        if m.display_name == requested {
            if display_candidate.is_some_and(|prev| prev != m.model) {
                display_ambiguous = true;
            }
            display_candidate = Some(m.model.as_str());
        }
    }
    if let Some(found) = display_candidate.filter(|_| !display_ambiguous) {
        return Some(found.to_owned());
    }
    if !spoken {
        return None;
    }
    let query = normalize_model_key(requested);
    if query.is_empty() {
        return None;
    }
    let mut candidate: Option<&str> = None;
    let mut ambiguous = false;
    for m in models {
        let slug_tail = m.model.rsplit('/').next().unwrap_or(m.model.as_str());
        let display_head = m.display_name.split('·').next().unwrap_or(&m.display_name);
        let matches = normalize_model_key(&m.model) == query
            || normalize_model_key(slug_tail) == query
            || normalize_model_key(&m.display_name) == query
            || normalize_model_key(display_head) == query;
        if matches {
            if candidate.is_some_and(|prev| prev != m.model) {
                ambiguous = true;
            }
            candidate = Some(m.model.as_str());
        }
    }
    if ambiguous {
        return None;
    }
    if let Some(found) = candidate {
        return Some(found.to_owned());
    }
    // Fallback for mixed-script spoken names (e.g. localized brand prefix + ASCII
    // version/tier suffix like "4 Flash"): only match when the ASCII suffix is
    // specific (>= 4 chars with a digit), respects numeric token boundaries
    // ("4flash" never matches "alpha14flash"), and resolves uniquely.
    if query.len() >= 4 && query.chars().any(|c| c.is_ascii_digit()) {
        let query_starts_digit = query.as_bytes().first().is_some_and(u8::is_ascii_digit);
        let matches_suffix = |haystack: &str| -> bool {
            let Some(prefix) = haystack.strip_suffix(&query) else {
                return false;
            };
            if query_starts_digit && prefix.as_bytes().last().is_some_and(u8::is_ascii_digit) {
                return false;
            }
            true
        };
        let mut suffix_candidate: Option<&str> = None;
        let mut suffix_ambiguous = false;
        for m in models {
            let slug_tail = normalize_model_key(m.model.rsplit('/').next().unwrap_or(&m.model));
            let display_head =
                normalize_model_key(m.display_name.split('·').next().unwrap_or(&m.display_name));
            if matches_suffix(&slug_tail) || matches_suffix(&display_head) {
                if suffix_candidate.is_some_and(|prev| prev != m.model) {
                    suffix_ambiguous = true;
                }
                suffix_candidate = Some(m.model.as_str());
            }
        }
        return suffix_candidate
            .filter(|_| !suffix_ambiguous)
            .map(str::to_owned);
    }
    None
}

fn match_model<'a>(
    requested: &str,
    spoken: bool,
    models: impl Iterator<Item = &'a str>,
) -> Option<String> {
    let spoken_key = spoken.then(|| normalize_model_key(requested));
    let mut candidate = None;
    let mut ambiguous = false;
    for model in models {
        if model == requested {
            return Some(model.to_owned());
        }
        if let Some(q) = spoken_key.as_ref().filter(|q| !q.is_empty()) {
            let tail = model.rsplit('/').next().unwrap_or(model);
            if normalize_model_key(model) == *q || normalize_model_key(tail) == *q {
                if candidate.is_some_and(|last| last != model) {
                    ambiguous = true;
                }
                candidate = Some(model);
            }
        }
    }
    candidate.filter(|_| !ambiguous).map(str::to_owned)
}

/// Serializes changes with the relatively short preparation of a turn, never
/// its execution. Dropping a staged change on any error leaves the call intact.
pub(super) struct Update<'a> {
    pub current: tokio::sync::MutexGuard<'a, Execution>,
    pub next: Execution,
}

impl Update<'_> {
    // Callers hold the call's admission guard while committing.
    pub async fn commit(
        mut self,
        call: &ActiveCall,
        source: &str,
        utterance_id: Option<&str>,
    ) -> Value {
        let mut data = self.next.payload(call);
        if *self.current != self.next {
            *self.current = self.next;
            data["source"] = json!(source);
            if let Some(id) = utterance_id {
                data["utteranceId"] = json!(id);
            }
            call.emit("live.options.updated", data.clone()).await;
        }
        data
    }
}

impl ActiveCall {
    pub(super) async fn record_control(
        &self,
        id: &str,
        principal: &Principal,
        response: Value,
    ) -> (StatusCode, Json<Value>) {
        self.utterances.lock().await.insert(
            id.to_owned(),
            Replay::Control {
                actor: principal.subject_id.clone(),
                response: response.clone(),
            },
        );
        (StatusCode::ACCEPTED, Json(response))
    }

    pub(super) async fn apply_voice_model(
        &self,
        state: &AppState,
        principal: &Principal,
        update: Update<'_>,
        utterance_id: &str,
    ) -> Result<(StatusCode, Json<Value>), LiveCallError> {
        let changed = update.current.revision != update.next.revision;
        let receipt = {
            let _admission = self.enter(state).await?;
            let mut utterances = self.utterances.lock().await;
            if let Some(receipt) = utterances.get(utterance_id) {
                return receipt.response(state, principal);
            }
            let receipt = Utterance::model_control(&update.next);
            utterances.insert(utterance_id.to_owned(), Replay::Execution(receipt.clone()));
            update.commit(self, "voice", Some(utterance_id)).await;
            receipt
        };
        if let Some(model) = receipt.model.as_ref().filter(|_| changed) {
            self.control_feedback(
                "model",
                &format!(
                    "The next task will use {model}. Running tasks keep their original model."
                ),
            )
            .await;
        }
        Ok(receipt.response())
    }

    pub(super) async fn stage_execution(
        &self,
        state: &AppState,
        principal: &Principal,
        changes: &Changes,
        spoken: Option<&str>,
    ) -> Result<Update<'_>, LiveCallError> {
        let mut current = self.execution.lock().await;
        let requested = spoken.or(changes.model.as_deref());
        if requested.is_some() {
            current.authorize(principal)?;
            current.check_grant(state, &self.session_id).await?;
        }
        if changes
            .expected_model_revision
            .is_some_and(|revision| revision != current.revision)
        {
            return Err(current.stale());
        }
        let mut next = current.clone();
        if let Some(raw) = changes.effort.as_deref() {
            next.set_effort(raw)?;
        }
        if let Some(raw) = changes.permission_mode.as_deref() {
            next.permission_mode = normalize_optional_permission_mode(Some(raw));
            if next.permission_mode.is_none() && !raw.is_empty() && raw != "default" {
                return Err(current.error(
                    StatusCode::BAD_REQUEST,
                    "invalid_permission_mode",
                    "Choose a supported permission mode or 'default'.",
                ));
            }
        }
        if let Some(raw) = requested {
            // Loading a native catalog can start a CLI process. Do not block
            // current run receipts, reads, or a different call on its startup.
            let snapshot = current.clone();
            drop(current);
            let source = if spoken.is_some() {
                ModelSource::Spoken
            } else {
                ModelSource::Client
            };
            let selection = next
                .select(state, &self.agent_id, raw, source, changes.effort.is_some())
                .await;
            current = self.execution.lock().await;
            if current.revision != snapshot.revision
                || current.effort != snapshot.effort
                || current.permission_mode != snapshot.permission_mode
            {
                return Err(current.stale());
            }
            selection?;
            current.check_grant(state, &self.session_id).await?;
            next.last_model_receipt
                .clone_from(&current.last_model_receipt);
            if spoken.is_some()
                && changes
                    .model
                    .as_deref()
                    .is_some_and(|id| Some(id.trim()) != next.model.as_deref())
            {
                return Err(current.error(
                    StatusCode::BAD_REQUEST,
                    "invalid_model",
                    "The transcript and model field disagree. Send one selection.",
                ));
            }
            if current.model != next.model {
                next.revision += 1;
                next.last_model_receipt = None;
            }
        }
        Ok(Update { current, next })
    }

    pub(super) async fn report_rejection(
        &self,
        err: &LiveCallError,
        utterance: Option<&str>,
        spoken: bool,
    ) {
        let LiveCallError::ModelSelection { model, .. } = err else {
            return;
        };
        let mut payload = err.payload();
        payload["callId"] = json!(self.call_id);
        payload["sessionId"] = json!(self.session_id);
        if let Some(id) = utterance {
            payload["utteranceId"] = json!(id);
        }
        self.emit("live.options.rejected", payload).await;
        if spoken {
            self.control_feedback(
                "model",
                &format!(
                    "Model change failed. {} The model remains {}.",
                    err.message(),
                    model.as_deref().unwrap_or("the runtime default")
                ),
            )
            .await;
        }
    }
}

/// Control replies do not create turns or change the negotiated model. Keep
/// them distinct so reconnects count and expose only actual admitted runs.
pub(super) enum Replay {
    Execution(Utterance),
    Control { actor: String, response: Value },
}

impl Replay {
    pub(super) fn run_id(&self) -> Option<&str> {
        match self {
            Self::Execution(receipt) => receipt.run_id.as_deref(),
            Self::Control { .. } => None,
        }
    }

    pub(super) fn response(
        &self,
        state: &AppState,
        principal: &Principal,
    ) -> Result<(StatusCode, Json<Value>), LiveCallError> {
        match self {
            Self::Execution(receipt) if receipt.run_id.is_some() || principal.has_role("owner") => {
                Ok(receipt.response())
            }
            Self::Execution(_) => Err(LiveCallError::Forbidden),
            Self::Control { actor, response }
                if actor == &principal.subject_id
                    && (response["approvalResolved"] != true
                        || crate::artifacts::mcp_provider::require_scoped_approver(
                            state,
                            Some(principal),
                        )
                        .is_ok()) =>
            {
                Ok((StatusCode::ACCEPTED, Json(response.clone())))
            }
            Self::Control { .. } => Err(LiveCallError::Forbidden),
        }
    }
}

/// The receipt stays tied to the original utterance even after later switches.
#[derive(Clone)]
pub(super) struct Utterance {
    pub run_id: Option<String>,
    pub notification: Option<cuemesh_core::notification::NotificationPolicy>,
    pub user_task_id: Option<String>,
    pub origin_call: Option<String>,
    pub model: Option<String>,
    pub revision: u64,
}

impl Utterance {
    fn model_control(execution: &Execution) -> Self {
        Self {
            run_id: None,
            notification: None,
            user_task_id: None,
            origin_call: None,
            model: execution.model.clone(),
            revision: execution.revision,
        }
    }

    /// Reopening a conversation observes the immutable admission choice. The
    /// replacement call may already have a different model at the same revision.
    pub fn from_run(run: &TaskRecord, user_task_id: Option<String>) -> Self {
        let attrs = run.context.as_ref().and_then(|ctx| ctx.get("attrs"));
        let field = |key: &str| {
            attrs
                .and_then(|a| a.get(key))
                .and_then(Value::as_str)
                .map(str::to_owned)
        };
        Self {
            run_id: Some(run.id.clone()),
            notification: run.notification(),
            user_task_id,
            origin_call: field("call_id"),
            model: field("execution_model"),
            revision: attrs
                .and_then(|a| a["model_revision"].as_u64())
                .unwrap_or_default(),
        }
    }

    pub fn response(&self) -> (StatusCode, Json<Value>) {
        let mut data =
            json!({"accepted": true, "model": self.model, "modelRevision": self.revision});
        if let Some(run_id) = &self.run_id {
            data["runId"] = json!(run_id);
            if let Some(id) = &self.user_task_id {
                data["userTaskId"] = json!(id);
            }
        } else {
            data["control"] = json!("model");
        }
        (StatusCode::ACCEPTED, Json(data))
    }

    pub fn filtered(&self) -> bool {
        self.notification
            .as_ref()
            .is_some_and(|p| p.filters_outcomes())
    }

    pub fn allows(&self, status: &str) -> bool {
        self.notification
            .as_ref()
            .is_none_or(|p| p.allows(status, None))
    }

    // Only prompt.options.accepted carries runtime evidence. The selected
    // model, queued task and usage estimates cannot prove what actually ran.
    pub async fn report_model(
        &self,
        call: &ActiveCall,
        receipt: Option<&cuemesh_core::EventRecord>,
    ) {
        let reported = receipt
            .and_then(|ev| ev.data["model"].as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty() && s.len() <= 128 && !s.chars().any(char::is_control));
        let status = match (self.model.as_deref(), reported) {
            _ if receipt.is_some_and(|ev| ev.event_type == "prompt.options.rejected") => "rejected",
            (Some(expected), Some(actual)) if expected == actual => "verified",
            (Some(_), Some(_)) => "mismatch",
            _ => "unverified",
        };
        let mut data = json!({
            "callId": call.call_id,
            "sessionId": call.session_id,
            "runId": self.run_id,
            "userTaskId": self.user_task_id,
            "model": self.model,
            "modelRevision": self.revision,
            "reportedModel": reported,
            "status": status,
        });
        if status == "rejected" {
            data["error"] = json!("The runtime did not confirm the selected model. No prompt was sent. Refresh the model catalog and choose another model.");
        } else if status == "mismatch" {
            data["error"] = json!("The provider reported a different model. Check the runtime and its model aliases before continuing.");
        }
        {
            let mut execution = call.execution.lock().await;
            data["sourceCallId"] = json!(self.origin_call);
            if execution.revision == self.revision
                && self.origin_call.as_deref() == Some(call.call_id.as_str())
            {
                execution.last_model_receipt = Some(data.clone());
            }
            call.emit("live.run.model", data).await;
        }
        if status == "mismatch"
            && self.origin_call.as_deref() == Some(call.call_id.as_str())
            && !self.filtered()
        {
            call.upstream.append_speech(
                "[CueMesh Model] Warn the caller that the runtime reported a different execution model. Ask them to check the provider configuration.".into()
            ).await;
        }
    }
}

/// Recognize complete, explicit model commands. In particular "switch the
/// camera", quoted instructions and descriptions of 3D models are normal turns.
pub(super) fn voice_model(text: &str) -> Option<&str> {
    let text = text
        .trim()
        .trim_end_matches(['.', '!', '?', '。', '！', '？'])
        .trim();
    let lower = text.to_ascii_lowercase();
    let offset = ["please ", "请帮我", "帮我", "请"]
        .iter()
        .find(|prefix| lower.starts_with(**prefix))
        .map_or(0, |prefix| prefix.len());
    let command = lower[offset..].trim_start();
    let strip = |prefix: &str| {
        let tail = command.strip_prefix(prefix)?;
        Some(text[text.len() - tail.len()..].trim())
    };
    for verb in ["switch", "change", "set"] {
        for target in [
            "the execution model",
            "execution model",
            "the model",
            "model",
        ] {
            let prefix = format!("{verb} {target} to ");
            if let Some(model) = strip(&prefix) {
                return Some(model);
            }
        }
    }
    for prefix in [
        "switch to model ",
        "use model ",
        "把执行模型切换到",
        "把执行模型切换成",
        "将执行模型切换到",
        "把模型切换到",
        "把模型切换成",
        "把模型切到",
        "将模型切换到",
        "把模型换成",
        "执行模型切换到",
        "模型切换到",
        "模型切换为",
        "模型切到",
        "模型换成",
        "切换执行模型到",
        "切换执行模型为",
        "切换模型到",
        "切换模型为",
        "切换模型 ",
        "切换到模型",
        "切到模型",
        "更换模型为",
        "使用模型 ",
    ] {
        if let Some(model) = strip(prefix) {
            return Some(model);
        }
    }
    for (prefix, suffix) in [
        ("switch to ", " model"),
        ("切换到", "模型"),
        ("换成", "模型"),
    ] {
        if command.ends_with(suffix) {
            if let Some(tail) = strip(prefix) {
                return tail
                    .get(..tail.len().checked_sub(suffix.len())?)
                    .map(str::trim);
            }
        }
    }
    None
}
