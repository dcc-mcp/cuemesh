use super::*;

#[derive(Deserialize)]
pub(super) struct CreateRunRequest {
    content: String,
    notification: Option<cuemesh_core::notification::NotificationPolicy>,
    context: Option<Value>,
    #[serde(default)]
    options: run_options::RunOptions,
    /// Schedule a run instead of starting it now; omitted means immediately due.
    #[serde(default)]
    run_after: Option<String>,
    /// ADR 0006: the run this one was started on behalf of.
    #[serde(default)]
    parent_run_id: Option<String>,
    /// `request_cancel` (default) or `abandon` when the parent is cancelled.
    #[serde(default)]
    on_parent_cancel: Option<String>,
    /// ADR 0007: bound the tree this run roots. Only valid without a parent.
    #[serde(default)]
    goal: Option<RunGoal>,
    /// Ordered runtime fallbacks declared for this scheduled or delegated run.
    #[serde(default)]
    runtime_fallback: Option<runtime_fallback::FallbackPolicy>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RunGoal {
    #[serde(default)]
    objective: String,
    #[serde(flatten)]
    limits: cuemesh_persist::GoalLimits,
}

/// Validate a parent before admitting the child, so a bad parent never leaves
/// an orphan run behind.
pub(super) async fn check_parent(
    state: &AppState,
    parent: Option<&str>,
    policy: Option<&str>,
) -> Result<Option<(String, String)>, ServerError> {
    let Some(parent) = parent else {
        if policy.is_some() {
            return Err(ServerError::InvalidRequest(
                "on_parent_cancel requires parent_run_id".into(),
            ));
        }
        return Ok(None);
    };
    identifier(parent, "parent_run_id")?;
    let policy = policy.unwrap_or(cuemesh_persist::REQUEST_CANCEL);
    if !matches!(
        policy,
        cuemesh_persist::REQUEST_CANCEL | cuemesh_persist::ABANDON
    ) {
        return Err(ServerError::InvalidRequest(
            "on_parent_cancel must be request_cancel or abandon".into(),
        ));
    }
    state
        .store
        .get_task(parent)
        .await?
        .ok_or_else(|| ServerError::NotFound(parent.into()))?;
    Ok(Some((parent.to_owned(), policy.to_owned())))
}

pub(super) async fn create_session_run(
    accounts::ScopedState(state): accounts::ScopedState,
    Path(id): Path<String>,
    headers: HeaderMap,
    Json(request): Json<CreateRunRequest>,
) -> Result<(StatusCode, Json<Value>), ServerError> {
    let session = ensure_session(&state, &id).await?;
    let parent = check_parent(
        &state,
        request.parent_run_id.as_deref(),
        request.on_parent_cancel.as_deref(),
    )
    .await?;
    if request.goal.is_some() && parent.is_some() {
        return Err(ServerError::InvalidRequest(
            "a goal belongs to the root run; omit parent_run_id or set the goal on the root".into(),
        ));
    }
    let admission = cuemesh_persist::Admission {
        goal: request
            .goal
            .as_ref()
            .map(|goal| (goal.objective.clone(), goal.limits.clone())),
        parent: parent.clone(),
    };
    let task = enqueue_admitted_turn(
        &state,
        &session,
        TurnRequest {
            content: &request.content,
            context: request.context,
            source: "web",
            key: request_key(&headers)?,
            options: request.options.with_notification(request.notification)?,
            thread_id: None,
            max_attempts: 1,
            run_after: request.run_after,
            runtime_fallback: request.runtime_fallback,
        },
        &admission,
    )
    .await?;
    let mut run = prompt_run(&task);
    if let Some((parent, policy)) = parent {
        // Linked in the admission transaction; a replay with another parent is 409.
        run["parent_run_id"] = json!(parent);
        run["on_parent_cancel"] = json!(policy);
    }
    if request.goal.is_some() {
        // Stored with the run in one transaction; read back for the receipt.
        if let Some((goal, _)) = state.store.goal_for_run(&task.id).await? {
            run["goal"] = json!(goal);
        }
    }
    Ok((StatusCode::ACCEPTED, Json(run)))
}

pub(super) fn prompt_run(task: &TaskRecord) -> Value {
    let mut run = json!({
        "id": task.id, "session_id": task.session_id, "agent_id": task.agent_id,
        "kind": task.kind, "source": task.source, "status": task.status,
        "attempts": task.attempts, "max_attempts": task.max_attempts,
        "run_after": task.run_after,
        "created_at": task.created_at, "updated_at": task.updated_at,
        "completed_at": task.completed_at, "error": task.last_error,
        // This run's original outcome is immutable. GET session /resume reports
        // whether an unacknowledged outcome still fences further work now.
        "original_outcome_unconfirmed": task.needs_reconciliation(),
        "needs_reconciliation": task.needs_reconciliation(),
        "options": task.options_json.as_deref().and_then(|value| serde_json::from_str::<Value>(value).ok())
    });
    if let Some(policy) = task.notification() {
        run["notification"] = json!(policy);
    }
    if task.kind == crate::execution_nodes::TASK_KIND {
        run["kind"] = json!(task.kind);
    }
    if let Some(context) = &task.context {
        run["context"] = context.clone();
        if let Some(workspace) = context.get("workspace") {
            run["workspace"] = workspace.clone();
        }
        for key in [
            "runtime_fallback",
            "original_runtime",
            "fallback_runtime",
            "runtime_fallback_reason",
            "runtime_fallback_status",
        ] {
            if let Some(value) = context.get(key) {
                run[key] = value.clone();
            }
        }
    }
    run
}

pub(super) fn request_key(headers: &HeaderMap) -> Result<Option<&str>, ServerError> {
    headers
        .get("idempotency-key")
        .map(|value| {
            let key = value
                .to_str()
                .map_err(|_| ServerError::InvalidRequest("invalid idempotency key".into()))?;
            identifier(key, "idempotency key")?;
            Ok(key)
        })
        .transpose()
}

pub(super) fn validate_prompt(content: &str) -> Result<(), ServerError> {
    if content.trim().is_empty() || content.len() > 256 * 1024 {
        return Err(ServerError::InvalidRequest(
            "prompt must be 1 to 262144 bytes".into(),
        ));
    }
    Ok(())
}

pub(super) fn identifier(value: &str, field: &str) -> Result<(), ServerError> {
    if value.trim().is_empty() || value.len() > 200 || value.chars().any(char::is_control) {
        return Err(ServerError::InvalidRequest(format!(
            "{field} must be 1 to 200 bytes without control characters"
        )));
    }
    Ok(())
}

pub(super) fn validate_context(context: Option<&Value>) -> Result<(), ServerError> {
    let Some(context) = context else {
        return Ok(());
    };
    let invalid = |message: &str| ServerError::InvalidRequest(format!("context {message}"));
    if context.to_string().len() > 16 * 1024 {
        return Err(invalid("must be at most 16384 bytes"));
    }
    let object = context
        .as_object()
        .ok_or_else(|| invalid("must be an object"))?;
    if !matches!(
        object.get("kind").and_then(Value::as_str),
        Some("dcc" | "channel" | "runtime" | "browser" | "shell" | "voice" | "other")
    ) {
        return Err(invalid(
            "kind is required and must be a supported source type",
        ));
    }
    identifier(
        object
            .get("app")
            .and_then(Value::as_str)
            .ok_or_else(|| invalid("app is required"))?,
        "context.app",
    )?;
    if let Some(host) = object.get("host") {
        identifier(
            host.as_str()
                .ok_or_else(|| invalid("host must be a string"))?,
            "context.host",
        )?;
    }
    if let Some(time) = object.get("captured_at") {
        utc_timestamp(
            time.as_str()
                .ok_or_else(|| invalid("captured_at must be RFC3339"))?,
        )?;
    }
    if let Some(attrs) = object.get("attrs") {
        let attrs = attrs
            .as_object()
            .ok_or_else(|| invalid("attrs must be an object"))?;
        if let Some(modality) = attrs.get("input_modality") {
            if !matches!(
                modality.as_str(),
                Some("text" | "voice_dictation" | "voice_live_call")
            ) {
                return Err(invalid(
                    "attrs.input_modality must be 'text', 'voice_dictation', or 'voice_live_call'",
                ));
            }
        }
        if let Some(speech) = attrs.get("speech") {
            let speech_obj = speech
                .as_object()
                .ok_or_else(|| invalid("attrs.speech must be an object"))?;
            for field in ["source", "provider", "locale", "utterance_id"] {
                if let Some(v) = speech_obj.get(field) {
                    if !v.is_string() {
                        return Err(invalid(&format!("attrs.speech.{field} must be a string")));
                    }
                }
            }
            if let Some(conf) = speech_obj.get("confidence") {
                let valid = conf
                    .as_f64()
                    .is_some_and(|n| (0.0..=1.0).contains(&n) && n.is_finite());
                if !valid {
                    return Err(invalid(
                        "attrs.speech.confidence must be a number in 0.0..=1.0",
                    ));
                }
            }
            if let Some(homo) = speech_obj.get("possible_homophones") {
                if !homo.is_boolean() {
                    return Err(invalid(
                        "attrs.speech.possible_homophones must be a boolean",
                    ));
                }
            }
        }
        if object["kind"] == "dcc" {
            if let Some(target) = attrs.get("gateway_session") {
                identifier(
                    target
                        .as_str()
                        .ok_or_else(|| invalid("gateway_session must be a string"))?,
                    "context.attrs.gateway_session",
                )?;
                dcc_context::requested_pid(attrs.get("pid"))?;
            }
            for field in ["file", "scene"] {
                if attrs.get(field).is_some_and(|value| !value.is_string()) {
                    return Err(invalid("dcc file and scene must be strings"));
                }
            }
            if attrs.get("selection").is_some_and(|selection| {
                selection
                    .as_array()
                    .is_none_or(|items| items.iter().any(|item| !item.is_string()))
            }) {
                return Err(invalid("dcc selection must be an array of strings"));
            }
        }
    }
    Ok(())
}

pub(super) async fn enqueue_prompt(
    state: &AppState,
    session: &SessionRecord,
    content: &str,
    source: &str,
    key: Option<&str>,
) -> Result<TaskRecord, ServerError> {
    enqueue_turn(state, session, prompt_request(content, source, key)).await
}

pub(super) fn prompt_request<'a>(
    content: &'a str,
    source: &'a str,
    key: Option<&'a str>,
) -> TurnRequest<'a> {
    TurnRequest {
        content,
        context: None,
        options: Default::default(),
        source,
        key,
        thread_id: None,
        max_attempts: 1,
        run_after: None,
        runtime_fallback: None,
    }
}

#[derive(Clone)]
pub(super) struct TurnRequest<'a> {
    pub content: &'a str,
    pub context: Option<Value>,
    pub options: run_options::RunOptions,
    pub source: &'a str,
    pub key: Option<&'a str>,
    pub thread_id: Option<String>,
    pub max_attempts: i64,
    pub run_after: Option<String>,
    pub runtime_fallback: Option<runtime_fallback::FallbackPolicy>,
}

/// Give every DCC turn a stable host key so the claim query can serialize
/// turns that mutate the same host even when they use different thread lanes.
/// An explicit `dcc_lock` wins; otherwise fall back to the gateway session id.
pub(super) fn with_dcc_lock(context: Option<Value>) -> Option<Value> {
    let mut context = context?;
    if context["kind"] != "dcc" {
        return Some(context);
    }
    let Some(attrs) = context.get_mut("attrs").and_then(Value::as_object_mut) else {
        return Some(context);
    };
    if attrs.contains_key("dcc_lock") {
        return Some(context);
    }
    if let Some(session) = attrs
        .get("gateway_session")
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
    {
        attrs.insert("dcc_lock".into(), json!(session));
    }
    Some(context)
}

pub(super) async fn enqueue_turn(
    state: &AppState,
    session: &SessionRecord,
    request: TurnRequest<'_>,
) -> Result<TaskRecord, ServerError> {
    enqueue_admitted_turn(state, session, request, &Default::default()).await
}

/// ADR 0006/0007: the run is stored with its parent link and goal in one
/// transaction, so no worker can claim it before it is bounded. The goal is part
/// of the idempotency fingerprint, so a retry that adds, drops or changes it is a
/// different request (409), not a silent replay; a different parent is a 409
/// from the link itself.
pub(super) async fn enqueue_admitted_turn(
    state: &AppState,
    session: &SessionRecord,
    request: TurnRequest<'_>,
    admission: &cuemesh_persist::Admission,
) -> Result<TaskRecord, ServerError> {
    let key = request.key;
    let prepared = prepare_turn_without_skill_check(state, session, &request, admission).await?;
    if let Err(err) = runtime_policy::ensure_session_not_revoked(
        state.store.as_ref(),
        &session.id,
        &state.scope.account_id,
    )
    .await
    {
        if let Some(key) = key {
            if let Some((task, _)) = state
                .store
                .replay_task(
                    &prepared.task,
                    key,
                    &prepared.fingerprint,
                    admission,
                    prepared.provenance.harness_id.clone(),
                    prepared.provenance.model.clone(),
                )
                .await?
            {
                return Ok(task);
            }
        }
        return Err(err);
    }
    if let Err(error) = dcc_context::confirm_turn_skill(state, prepared.task.context.as_ref()).await
    {
        // A concurrent or reconnect retry can reach the live skill check after
        // the original run committed and its skill unloaded or host changed.
        // Resolve the receipt in the admission transaction so the fingerprint,
        // goal, options, schedule and parent lineage contracts still hold;
        // genuine conflicts stay 409, while non-DCC preflight errors never enter
        // this fallback.
        if let Some(key) = key {
            if let Some((task, _)) = state
                .store
                .replay_task(
                    &prepared.task,
                    key,
                    &prepared.fingerprint,
                    admission,
                    prepared.provenance.harness_id.clone(),
                    prepared.provenance.model.clone(),
                )
                .await?
            {
                return Ok(task);
            }
        }
        return Err(error);
    }
    let replay_task = prepared.task.clone();
    let replay_fingerprint = prepared.fingerprint.clone();
    let (task, provenance, created) = prepared.commit_with_status(state, key, admission).await?;
    if created {
        super::session_provenance::record_provenance_if_absent(state, provenance).await?;
    } else if let Some(key) = key {
        state
            .store
            .replay_task(
                &replay_task,
                key,
                &replay_fingerprint,
                admission,
                provenance.harness_id,
                provenance.model,
            )
            .await?;
    }
    state.scheduler_notify.notify_one();
    Ok(task)
}

impl PreparedTurn {
    /// Finish only the storage work once validation and runtime preparation are done.
    pub(super) async fn commit(
        self,
        state: &AppState,
        key: Option<&str>,
        admission: &cuemesh_persist::Admission,
    ) -> Result<(TaskRecord, super::session_provenance::SessionProvenance), ServerError> {
        let (task, provenance, _) = self.commit_with_status(state, key, admission).await?;
        Ok((task, provenance))
    }

    async fn commit_with_status(
        self,
        state: &AppState,
        key: Option<&str>,
        admission: &cuemesh_persist::Admission,
    ) -> Result<
        (
            TaskRecord,
            super::session_provenance::SessionProvenance,
            bool,
        ),
        ServerError,
    > {
        let Self {
            mut task,
            fingerprint,
            mut provenance,
            pending_project_bind,
            offline_project_dir,
        } = self;
        if let Some(sid) = task.session_id.as_deref() {
            if let Err(err) = runtime_policy::ensure_session_not_revoked(
                state.store.as_ref(),
                sid,
                &state.scope.account_id,
            )
            .await
            {
                if let Some(key) = key {
                    if let Some((replayed, _)) = state
                        .store
                        .replay_task(
                            &task,
                            key,
                            &fingerprint,
                            admission,
                            provenance.harness_id.clone(),
                            provenance.model.clone(),
                        )
                        .await?
                    {
                        provenance.bound_at = replayed.created_at.clone();
                        provenance.project_dir = replayed.execution_dir.clone();
                        return Ok((replayed, provenance, false));
                    }
                }
                return Err(err);
            }
        }
        // Check idempotency replay before failing on an offline bound directory so
        // retries of already-accepted requests still recover their original receipt
        // (and conflicting payloads still return 409).
        if let Some(offline_dir) = offline_project_dir {
            if let Some(key) = key {
                if let Some((replayed, _)) = state
                    .store
                    .replay_task(
                        &task,
                        key,
                        &fingerprint,
                        admission,
                        provenance.harness_id.clone(),
                        provenance.model.clone(),
                    )
                    .await?
                {
                    provenance.bound_at = replayed.created_at.clone();
                    provenance.project_dir = replayed.execution_dir.clone();
                    return Ok((replayed, provenance, false));
                }
            }
            return Err(ServerError::InvalidRequest(format!(
                "bound project directory is unavailable: {offline_dir}"
            )));
        }
        // Bind the session's first project directory BEFORE enqueuing the task so
        // no task ever becomes claimable while binding fails or disagrees with the
        // winning concurrent selection.
        apply_pending_project_bind(
            state,
            &mut task,
            &mut provenance,
            pending_project_bind,
            key,
            &fingerprint,
            admission,
        )
        .await?;
        let idempotency = key.map(|key| (key, fingerprint.as_str()));
        let (task, created) = if admission.goal.is_some() || admission.parent.is_some() {
            state
                .store
                .admit_task(&task, idempotency, admission)
                .await?
        } else {
            state.store.enqueue_task(&task, idempotency).await?
        };
        provenance.bound_at = task.created_at.clone();
        provenance.project_dir = task.execution_dir.clone();
        Ok((task, provenance, created))
    }

    /// Persist the session's first project binding before a caller enqueues the
    /// prepared task directly (e.g. personal channel replies, local gateway,
    /// handoffs, external continuation, or superagent batches).
    /// Skips mutation on idempotency replays, validates goal & directory before
    /// writing, propagates errors before any task becomes claimable, and aligns
    /// `task.execution_dir` + `provenance` with the winning concurrent bind.
    pub(super) async fn bind_project_if_pending(
        &mut self,
        state: &AppState,
        key: Option<&str>,
        admission: &cuemesh_persist::Admission,
    ) -> Result<(), ServerError> {
        if let Some(offline_dir) = self.offline_project_dir.as_deref() {
            if let Some(key) = key {
                if state
                    .store
                    .replay_task(
                        &self.task,
                        key,
                        &self.fingerprint,
                        admission,
                        self.provenance.harness_id.clone(),
                        self.provenance.model.clone(),
                    )
                    .await?
                    .is_some()
                {
                    return Ok(());
                }
            }
            return Err(ServerError::InvalidRequest(format!(
                "bound project directory is unavailable: {offline_dir}"
            )));
        }
        let pending = self.pending_project_bind.take();
        apply_pending_project_bind(
            state,
            &mut self.task,
            &mut self.provenance,
            pending,
            key,
            &self.fingerprint,
            admission,
        )
        .await
    }
}

async fn apply_pending_project_bind(
    state: &AppState,
    task: &mut TaskRecord,
    provenance: &mut super::session_provenance::SessionProvenance,
    pending_project_bind: Option<PendingProjectBind>,
    key: Option<&str>,
    fingerprint: &str,
    admission: &cuemesh_persist::Admission,
) -> Result<(), ServerError> {
    let Some(pending) = pending_project_bind else {
        return Ok(());
    };
    if let Some(key) = key {
        if state
            .store
            .replay_task(
                task,
                key,
                fingerprint,
                admission,
                provenance.harness_id.clone(),
                provenance.model.clone(),
            )
            .await?
            .is_some()
        {
            return Ok(());
        }
    }
    // Validate goal limits and directory existence BEFORE committing any session
    // binding so a rejected goal (>2000 chars) or deleted directory never leaves
    // a dangling binding on an unbound session.
    if let Some((objective, limits)) = admission.goal.as_ref() {
        cuemesh_persist::check_goal(objective, limits)?;
    }
    if !std::path::Path::new(&pending.project_dir).is_dir() {
        return Err(ServerError::InvalidRequest(format!(
            "bound project directory is unavailable: {}",
            pending.project_dir
        )));
    }
    if let Some(bound_dir) = bind_session_project_dir_if_unbound(
        state,
        &pending.session_id,
        pending.expected_revision,
        &pending.project_dir,
    )
    .await?
    {
        if !std::path::Path::new(&bound_dir).is_dir() {
            return Err(ServerError::InvalidRequest(format!(
                "bound project directory is unavailable: {bound_dir}"
            )));
        }
        task.execution_dir = Some(bound_dir.clone());
        provenance.project_dir = Some(bound_dir);
    }
    Ok(())
}

pub(super) struct PendingProjectBind {
    session_id: String,
    expected_revision: i64,
    project_dir: String,
}

pub(super) struct PreparedTurn {
    pub task: TaskRecord,
    pub provenance: super::session_provenance::SessionProvenance,
    pub(super) fingerprint: String,
    pub(super) pending_project_bind: Option<PendingProjectBind>,
    pub(super) offline_project_dir: Option<String>,
}

/// Strip scheduler-owned deferral and fallback provenance state from
/// caller-supplied context so client requests cannot impersonate an active
/// rate-limit hold or forge prior fallback attempts.
fn strip_reserved_task_context(context: Option<Value>) -> Option<Value> {
    let mut context = context?;
    if let Some(object) = context.as_object_mut() {
        object.remove(rate_limit_hold::CONTEXT_KEY);
    }
    runtime_fallback::strip_transient_fields(&mut context);
    Some(context)
}

/// Validate and encode the turn before any worker in a batch becomes runnable.
pub(super) async fn prepare_turn(
    state: &AppState,
    session: &SessionRecord,
    request: TurnRequest<'_>,
    admission: &cuemesh_persist::Admission,
) -> Result<PreparedTurn, ServerError> {
    let prepared = prepare_turn_without_skill_check(state, session, &request, admission).await?;
    if let Err(err) = runtime_policy::ensure_session_not_revoked(
        state.store.as_ref(),
        &session.id,
        &state.scope.account_id,
    )
    .await
    {
        if let Some(key) = request.key {
            if state
                .store
                .replay_task(
                    &prepared.task,
                    key,
                    &prepared.fingerprint,
                    admission,
                    prepared.provenance.harness_id.clone(),
                    prepared.provenance.model.clone(),
                )
                .await?
                .is_some()
            {
                return Ok(prepared);
            }
        }
        return Err(err);
    }
    dcc_context::confirm_turn_skill(state, prepared.task.context.as_ref()).await?;
    Ok(prepared)
}

async fn prepare_turn_without_skill_check(
    state: &AppState,
    session: &SessionRecord,
    request: &TurnRequest<'_>,
    admission: &cuemesh_persist::Admission,
) -> Result<PreparedTurn, ServerError> {
    let context = with_dcc_lock(request.context.clone());
    validate_prompt(request.content)?;
    validate_context(context.as_ref())?;
    let mut context = strip_reserved_task_context(context);
    if let Some(policy) = &request.runtime_fallback {
        let directory = custom_agents::directory(state).await?;
        let normalized = policy.normalized_for(directory.team(), &session.agent_id)?;
        context = Some(runtime_fallback::with_context(context, &normalized)?);
        validate_context(context.as_ref())?;
    } else if let Some(existing) = runtime_fallback::from_context(context.as_ref()) {
        let directory = custom_agents::directory(state).await?;
        let normalized = existing.normalized_for(directory.team(), &session.agent_id)?;
        context = Some(runtime_fallback::with_context(context, &normalized)?);
        validate_context(context.as_ref())?;
    }
    if context
        .as_ref()
        .and_then(|ctx| ctx.pointer("/external_resume"))
        .is_some_and(|v| !v.is_null())
        && state.account_id != accounts::DEFAULT_ACCOUNT_ID
    {
        return Err(ServerError::Forbidden);
    }
    sync::ensure_session_home(state, &session.id).await?;
    images::validate_reference(state, &session.id, context.as_ref()).await?;
    encode_turn(state, session, request, admission, context).await
}

/// Encode a validated turn into its deterministic fingerprint and task payload.
/// Shared with the idempotent replay fallback so a receipt is resolved against
/// the exact admission contract (options, goal, context, schedule) of the retry.
async fn encode_turn(
    state: &AppState,
    session: &SessionRecord,
    request: &TurnRequest<'_>,
    admission: &cuemesh_persist::Admission,
    context: Option<Value>,
) -> Result<PreparedTurn, ServerError> {
    if !(1..=10).contains(&request.max_attempts) || session.status != "open" {
        return Err(ServerError::InvalidRequest(
            "run requires an open session and 1 to 10 attempts".into(),
        ));
    }
    // Non-idempotent requests fail closed immediately; idempotent retries defer
    // revocation check until replay_task has had a chance to return an existing run receipt.
    if request.key.is_none() {
        runtime_policy::ensure_session_not_revoked(
            state.store.as_ref(),
            &session.id,
            &state.scope.account_id,
        )
        .await?;
    }
    let directory = custom_agents::for_agent(state, &session.agent_id).await?;
    let agent = directory.agent(&session.agent_id)?;
    let allowed_skills = subagents::prompt_guidance_ids(&directory, &session.agent_id)?;
    let (
        options_json,
        execution_dir,
        effective_model,
        effective_effort,
        provenance_harness,
        pending_project_bind,
        offline_project_dir,
    ) = if model_api::is_model_api_agent(agent) {
        let resolved = directory
            .team()
            .resolve_model_api(agent)
            .map_err(ServerError::InvalidRequest)?;
        let opts = request
            .options
            .encode_for_model_api(&resolved, &allowed_skills)?;
        let eff_model = request
            .options
            .model
            .clone()
            .filter(|m| !m.trim().is_empty())
            .or_else(|| resolved.model.clone());
        let eff_effort = request
            .options
            .effort
            .clone()
            .filter(|e| !e.trim().is_empty());
        (
            opts,
            None,
            eff_model,
            eff_effort,
            Some("model-api".to_string()),
            None,
            None,
        )
    } else {
        let entrypoint = agent
            .entrypoints
            .get("acp")
            .ok_or_else(|| ServerError::InvalidRequest("agent has no ACP entrypoint".into()))?;
        let opts = request
            .options
            .encode_with_skills(entrypoint, &allowed_skills)?;
        // Read-only resolution during prepare: never mutate session metadata before
        // revocation, skill confirmation, and idempotency checks pass. Defer offline
        // refusal until after fingerprint computation and replay lookup so retries
        // of already-accepted requests still recover their original receipt.
        let (bound_project_dir, pending_bind, offline_dir) =
            match resolve_session_project_readonly(state, &session).await? {
                SessionProjectResolution::Bound(dir) => (Some(dir), None, None),
                SessionProjectResolution::BoundOffline(dir) => (None, None, Some(dir)),
                SessionProjectResolution::Unbound {
                    revision,
                    candidate: Some(dir),
                } => (
                    Some(dir.clone()),
                    Some(PendingProjectBind {
                        session_id: session.id.clone(),
                        expected_revision: revision,
                        project_dir: dir,
                    }),
                    None,
                ),
                // Keep execution_dir as None when no project is explicitly bound/selected so
                // downstream workspace prep can distinguish selected projects from the
                // entrypoint's default checkout.
                SessionProjectResolution::Unbound {
                    candidate: None, ..
                } => (None, None, None),
            };
        let eff_model = request
            .options
            .model
            .clone()
            .filter(|m| !m.trim().is_empty());
        let eff_effort = request
            .options
            .effort
            .clone()
            .filter(|e| !e.trim().is_empty());
        (
            opts,
            bound_project_dir,
            eff_model,
            eff_effort,
            Some("acp".to_string()),
            pending_bind,
            offline_dir,
        )
    };
    let timestamp = now();
    let scheduled = request
        .run_after
        .as_deref()
        .map(utc_timestamp)
        .transpose()?;
    let thread_id = request
        .thread_id
        .clone()
        .unwrap_or_else(|| session.id.clone());
    let mut input = vec![
        json!(request.content),
        json!(request.source),
        json!(thread_id),
        json!(request.max_attempts),
        json!(scheduled),
    ];
    if let Some(options) = &options_json {
        input.push(json!(options));
    }
    if let Some(context) = &context {
        input.push(json!({ "context": context }));
    }
    if let Some((objective, limits)) = &admission.goal {
        // Absent goals add nothing, so fingerprints of existing keys are unchanged.
        input.push(json!({ "goal": { "objective": objective, "limits": limits } }));
    }
    if let Some(policy) = runtime_fallback::from_context(context.as_ref()) {
        input.push(json!({ "runtime_fallback": policy }));
    }
    let fingerprint = digest(&json!(input));
    let task = TaskRecord {
        id: format!("run_{}", Uuid::new_v4().simple()),
        session_id: Some(session.id.clone()),
        agent_id: session.agent_id.clone(),
        kind: "prompt".into(),
        source: request.source.into(),
        thread_id: Some(thread_id),
        worker_id: None,
        execution_dir,
        prompt: redact_secrets(request.content),
        options_json,
        context,
        status: "queued".into(),
        attempts: 0,
        max_attempts: request.max_attempts,
        run_after: scheduled.unwrap_or_else(|| timestamp.clone()),
        lease_until: None,
        lease_owner: None,
        lease_generation: 0,
        waiting_reason: None,
        last_error: None,
        created_at: timestamp.clone(),
        updated_at: timestamp,
        completed_at: None,
    };
    let provenance = super::session_provenance::SessionProvenance {
        schema_version: super::session_provenance::PROVENANCE_SCHEMA_VERSION,
        session_id: session.id.clone(),
        agent_id: session.agent_id.clone(),
        harness_id: provenance_harness,
        model: effective_model,
        effort: effective_effort,
        permission_mode: request.options.permission_mode.clone(),
        project_dir: task.execution_dir.clone(),
        bound_at: task.created_at.clone(),
    };
    Ok(PreparedTurn {
        task,
        fingerprint,
        provenance,
        pending_project_bind,
        offline_project_dir,
    })
}

pub(crate) fn digest(value: &Value) -> String {
    use sha2::Digest;
    hex::encode(Sha256::digest(value.to_string()))
}

pub(crate) fn utc_timestamp(value: &str) -> Result<String, ServerError> {
    chrono::DateTime::parse_from_rfc3339(value)
        .map(|value| value.with_timezone(&Utc).to_rfc3339())
        .map_err(|_| ServerError::InvalidRequest("timestamp must be RFC3339".into()))
}

#[derive(Serialize, Deserialize)]
struct ImportMessage {
    role: String,
    content: String,
    created_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    context: Option<Value>,
}

#[derive(Deserialize)]
pub(super) struct ImportSessionRequest {
    agent_id: String,
    source: Option<String>,
    external_id: Option<String>,
    messages: Vec<ImportMessage>,
}

pub(super) async fn import_session(
    accounts::ScopedState(state): accounts::ScopedState,
    Json(request): Json<ImportSessionRequest>,
) -> Result<(StatusCode, Json<Value>), ServerError> {
    custom_agents::for_agent(&state, &request.agent_id)
        .await?
        .agent(&request.agent_id)?;
    if request.messages.is_empty()
        || request.messages.len() > 1000
        || request
            .messages
            .iter()
            .map(|message| {
                message.content.len()
                    + message
                        .context
                        .as_ref()
                        .map_or(0, |context| context.to_string().len())
            })
            .sum::<usize>()
            > 1024 * 1024
    {
        return Err(ServerError::InvalidRequest(
            "import requires 1 to 1000 text messages totaling at most 1 MiB".into(),
        ));
    }
    let fingerprint = digest(&json!(&request.messages));
    let identity = match (request.source.as_deref(), request.external_id.as_deref()) {
        (Some(source), Some(id)) => {
            identifier(source, "source")?;
            identifier(id, "external_id")?;
            Some((source, id, fingerprint.as_str()))
        }
        (None, None) => None,
        _ => {
            return Err(ServerError::InvalidRequest(
                "source and external_id must be supplied together".into(),
            ))
        }
    };
    let mut session = new_session(&request.agent_id);
    let mut messages = Vec::with_capacity(request.messages.len());
    for input in request.messages {
        if !matches!(input.role.as_str(), "user" | "assistant") || input.content.trim().is_empty() {
            return Err(ServerError::InvalidRequest(
                "import messages require user or assistant role and non-empty text".into(),
            ));
        }
        let mut message = message_record(&session.id, &input.role, &input.content);
        validate_context(input.context.as_ref())?;
        message.context = input.context;
        message.created_at = input
            .created_at
            .map(|value| utc_timestamp(&value))
            .transpose()?
            .unwrap_or_else(|| session.created_at.clone());
        messages.push(message);
    }
    session.created_at = messages[0].created_at.clone();
    let (session, created) = state
        .store
        .import_session(&session, &messages, identity)
        .await?;
    Ok((
        if created {
            StatusCode::CREATED
        } else {
            StatusCode::OK
        },
        Json(
            json!({ "session": session, "imported_messages": messages.len(), "created": created }),
        ),
    ))
}

pub(super) fn message_record(session_id: &str, role: &str, content: &str) -> MessageRecord {
    MessageRecord {
        id: format!("msg_{}", Uuid::new_v4().simple()),
        session_id: session_id.into(),
        role: role.into(),
        content: redact_secrets(content),
        context: None,
        seq: 0,
        created_at: now(),
    }
}

pub(super) async fn cancel_run(
    accounts::ScopedState(state): accounts::ScopedState,
    Path(id): Path<String>,
) -> Result<Json<Value>, ServerError> {
    Ok(Json(prompt_run(&request_cancel(&state, &id).await?)))
}

pub(super) async fn request_cancel(state: &AppState, id: &str) -> Result<TaskRecord, ServerError> {
    let task = state
        .store
        .cancel_task(id, &now())
        .await?
        .ok_or_else(|| ServerError::NotFound(id.into()))?;
    state.pending_run_approvals.cancel_for_run(id).await;
    // The store cancelled request_cancel descendants in the same transaction;
    // release any approval prompt they were waiting on as well.
    let mut stack = vec![id.to_owned()];
    let mut visited = 0usize;
    while let Some(parent) = stack.pop() {
        for link in state.store.run_children(&parent).await? {
            if link.on_parent_cancel != cuemesh_persist::REQUEST_CANCEL || visited >= 1000 {
                continue;
            }
            visited += 1;
            state
                .pending_run_approvals
                .cancel_for_run(&link.run_id)
                .await;
            stack.push(link.run_id);
        }
    }
    Ok(task)
}

pub(super) fn terminal(status: &str) -> bool {
    matches!(status, "completed" | "failed" | "cancelled")
}

pub(super) fn assistant_id(task: &TaskRecord) -> String {
    format!("msg_{}_assistant", task.id)
}

pub(super) async fn run_output(
    state: &AppState,
    task: &TaskRecord,
) -> Result<Option<String>, ServerError> {
    let session_id = task
        .session_id
        .as_deref()
        .ok_or_else(|| ServerError::InvalidRequest("run has no session".into()))?;
    let id = assistant_id(task);
    Ok(state.store.message_content(session_id, &id).await?)
}

pub(super) async fn await_output(
    state: &AppState,
    task: &TaskRecord,
) -> Result<Option<String>, ServerError> {
    loop {
        let task = state
            .store
            .get_task(&task.id)
            .await?
            .ok_or_else(|| ServerError::NotFound(task.id.clone()))?;
        match task.status.as_str() {
            "completed" => return run_output(state, &task).await,
            "failed" | "cancelled" => {
                // A fenced run is not a bad request: the caller must inspect the
                // original attempt before any retry can mean anything.
                if task.needs_reconciliation() {
                    return Err(ServerError::ReconciliationRequired(task.id.clone()));
                }
                return Err(ServerError::BadGateway(
                    task.last_error
                        .unwrap_or_else(|| format!("run was {}", task.status)),
                ));
            }
            _ => tokio::time::sleep(Duration::from_millis(200)).await,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum SessionProjectResolution {
    /// Session has a configured `worktree_path` or `project_dir` that exists on disk.
    Bound(String),
    /// Session has a configured `worktree_path`/`project_dir`, but none are currently
    /// accessible on disk. Do not overwrite or fall back to the active project.
    BoundOffline(String),
    /// Session has no directory metadata configured yet; `revision` is the observed
    /// settings revision for conditional CAS binding after task creation.
    Unbound {
        revision: i64,
        candidate: Option<String>,
    },
}

fn non_empty_meta_str(meta: &Value, key: &str) -> Option<String> {
    meta.get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

async fn resolve_session_project_readonly(
    state: &AppState,
    session: &SessionRecord,
) -> Result<SessionProjectResolution, ServerError> {
    let (revision, map) = super::load_session_threads_meta(state).await?;
    if let Some(meta) = map.get(&session.id) {
        let wt = non_empty_meta_str(meta, "worktree_path");
        let pd = non_empty_meta_str(meta, "project_dir");
        if let Some(dir) = wt.as_deref().filter(|d| std::path::Path::new(d).is_dir()) {
            return Ok(SessionProjectResolution::Bound(dir.to_owned()));
        }
        if let Some(dir) = pd.as_deref().filter(|d| std::path::Path::new(d).is_dir()) {
            return Ok(SessionProjectResolution::Bound(dir.to_owned()));
        }
        if let Some(offline) = wt.or(pd) {
            return Ok(SessionProjectResolution::BoundOffline(offline));
        }
    }
    let active =
        crate::automation_mcp::active_project_dir_for_agent(state, &session.agent_id).await;
    Ok(SessionProjectResolution::Unbound {
        revision,
        candidate: active,
    })
}

/// Conditionally persist `project_dir` on a session only if it is still unbound.
/// Uses optimistic CAS against `expected_revision` and re-reads on `StaleRevision`
/// so a concurrent project selection is never overwritten.
async fn bind_session_project_dir_if_unbound(
    state: &AppState,
    session_id: &str,
    expected_revision: i64,
    project_dir: &str,
) -> Result<Option<String>, ServerError> {
    const MAX_ATTEMPTS: usize = 4;
    let mut revision = expected_revision;
    for attempt in 0..MAX_ATTEMPTS {
        let (_, current_map) = if attempt == 0 {
            (revision, Value::Null)
        } else {
            let (rev, map) = super::load_session_threads_meta(state).await?;
            revision = rev;
            (rev, map)
        };
        if attempt > 0 {
            if let Some(meta) = current_map.get(session_id) {
                if meta
                    .get("deleted")
                    .and_then(Value::as_bool)
                    .unwrap_or(false)
                {
                    return Ok(None);
                }
                if let Some(existing) = non_empty_meta_str(meta, "worktree_path")
                    .or_else(|| non_empty_meta_str(meta, "project_dir"))
                {
                    return Ok(Some(existing));
                }
            }
        }
        let mut entry = serde_json::Map::new();
        entry.insert("project_dir".into(), json!(project_dir));
        let mut patch = serde_json::Map::new();
        patch.insert(session_id.to_owned(), Value::Object(entry));
        match state
            .store
            .merge_settings(
                super::SESSION_THREADS_SETTINGS_KEY,
                revision,
                Value::Object(patch),
            )
            .await
        {
            Ok(_) => return Ok(Some(project_dir.to_owned())),
            Err(cuemesh_persist::PersistError::StaleRevision) if attempt + 1 < MAX_ATTEMPTS => {
                continue;
            }
            Err(err) => return Err(err.into()),
        }
    }
    Err(cuemesh_persist::PersistError::StaleRevision.into())
}

pub(super) async fn execute_task(state: &AppState, mut task: TaskRecord) {
    if task.kind == "team" {
        return workflows::execute(state, task).await;
    }
    // Prepare the task-scoped workspace before starting the runtime lane so the
    // effective cwd reaches ACP `session/new` and the spawned child process.
    // A blocked write task ends as `failed` with the effective mode recorded.
    let lane_key =
        session_runtime::key(task.session_id.as_deref().unwrap_or_default(), &task).into_owned();
    let prepared = async {
        let directory = custom_agents::for_agent(state, &task.agent_id).await?;
        let agent = directory.agent(&task.agent_id)?;
        if task.source == cuemesh_persist::coding_thread::SOURCE {
            coding_run::check(state, &task, agent).await?;
        }
        match agent
            .entrypoints
            .get("acp")
            .filter(|_| !model_api::is_model_api_agent(agent))
        {
            Some(entrypoint) => task_workspace::prepare(state, &task, entrypoint).await,
            None => Ok(None),
        }
    }
    .await;
    let prepare_failed = prepared.is_err();
    let (prepared_worktree, outcome) = match prepared {
        Ok(workspace) => {
            let prepared_worktree = workspace.is_some();
            let bound_cwd = workspace.map(|cwd| cwd.to_string_lossy().into_owned());
            if let Some(cwd) = &bound_cwd {
                task.execution_dir = Some(cwd.clone());
            }
            state
                .runtime_sessions
                .bind_task(&lane_key, &task, bound_cwd)
                .await;
            (prepared_worktree, work_attempt(state, &task).await)
        }
        Err(error) => (false, Err(error)),
    };
    let timestamp = now();
    task.updated_at = timestamp.clone();
    if let Err(error) = &outcome {
        if runtime_fallback::from_context(task.context.as_ref()).is_some() {
            match fallback_decision(state, &task, error).await {
                Ok(Some(runtime_fallback::Decision::Park(reason))) => {
                    state.runtime_sessions.unbind_task(&lane_key).await;
                    return park_for_reconciliation(state, &mut task, reason).await;
                }
                Ok(Some(runtime_fallback::Decision::Fallback { runtime, reason })) => {
                    state.runtime_sessions.unbind_task(&lane_key).await;
                    return dispatch_fallback(state, &mut task, &runtime, reason).await;
                }
                Ok(Some(runtime_fallback::Decision::Settle)) | Ok(None) => {}
                Err(error) => eprintln!("CueMesh runtime fallback check failed: {error}"),
            }
        }
    }
    let (output, usage) = match outcome {
        Ok((output, usage)) => {
            task.status = "completed".into();
            task.last_error = None;
            task.completed_at = Some(timestamp);
            (output, Some(usage))
        }
        Err(error) => {
            state.runtime_sessions.unbind_task(&lane_key).await;
            if let Some(session_id) = task.session_id.as_deref() {
                let key = session_runtime::key(session_id, &task);
                discard_upstream(state, &task.agent_id, session_id, Some(&key)).await;
            }
            let error_text = stream_privacy::Stream::new(state).complete(&error.to_string());
            // Retry policy branches on the structured error, never on message text.
            match &error {
                ServerError::ReconciliationRequired(_) => {
                    task.last_error = Some(cuemesh_core::RECONCILIATION_REQUIRED_ERROR.into());
                    task.status = "failed".into();
                    task.completed_at = Some(timestamp);
                }
                ServerError::ProviderTurnFailed(_)
                | ServerError::Conflict(_)
                | ServerError::Forbidden => {
                    task.last_error = Some(error_text);
                    task.status = "failed".into();
                    task.completed_at = Some(timestamp);
                }
                _ if prepare_failed => {
                    task.last_error = Some(error_text);
                    task.status = "failed".into();
                    task.completed_at = Some(timestamp);
                }
                ServerError::ModelApi { retryable, .. } => {
                    task.last_error = Some(error_text);
                    if *retryable && task.attempts < task.max_attempts {
                        task.status = "retry_wait".into();
                        task.run_after = timestamp_after_seconds((task.attempts * 2).min(60));
                    } else {
                        task.status = "failed".into();
                        task.completed_at = Some(timestamp);
                    }
                }
                _ => {
                    task.last_error = Some(error_text);
                    if task.attempts < task.max_attempts {
                        task.status = "retry_wait".into();
                        task.run_after = timestamp_after_seconds((task.attempts * 2).min(60));
                    } else {
                        task.status = "failed".into();
                        task.completed_at = Some(timestamp);
                    }
                }
            }
            (None, None)
        }
    };
    state.runtime_sessions.unbind_task(&lane_key).await;
    if prepared_worktree && terminal(&task.status) {
        // Release the child process holding the task worktree cwd before reclaim
        // runs (required on Windows for `git worktree remove` to succeed).
        let runtime = state.runtime_sessions.get(&lane_key).await;
        runtime
            .session
            .lock()
            .await
            .disconnect(state, &task.agent_id, &lane_key)
            .await;
    }
    let committed = state
        .store
        .finish_claimed_task(&task, output.as_ref(), usage.as_ref())
        .await;
    if let Err(error) = &committed {
        eprintln!("CueMesh could not persist run completion: {error}");
    } else {
        personal::record_turn_diary(state, &task, output.as_ref());
    }
    let completed = matches!(committed, Ok(true))
        && state
            .store
            .get_task(&task.id)
            .await
            .ok()
            .flatten()
            .is_some_and(|current| current.status == "completed");
    if prepared_worktree && completed {
        task_workspace::publish_delivery(state, &task, output.as_ref()).await;
    }
    if matches!(committed, Ok(true)) && terminal(&task.status) {
        super::superagent::on_task_finished(state, &task).await;
    }
    // A report is a leaf even if the model echoes a delegation plan.
    if completed
        && !matches!(
            task.source.as_str(),
            handoff::WAKE_SOURCE | cuemesh_persist::coding_thread::SOURCE
        )
    {
        subagents::on_task_completed(state, &task, output.as_ref()).await;
    }
    if usage.is_some() && !completed {
        if let Some(session) = task.session_id.as_deref() {
            let key = session_runtime::key(session, &task);
            discard_upstream(state, &task.agent_id, session, Some(&key)).await;
        }
    }
}

pub(super) async fn fallback_decision(
    state: &AppState,
    task: &TaskRecord,
    error: &ServerError,
) -> Result<Option<runtime_fallback::Decision>, ServerError> {
    let session_id = task
        .session_id
        .as_deref()
        .ok_or_else(|| ServerError::InvalidRequest("run has no session".into()))?;
    let task_cancelled = state
        .store
        .get_task(&task.id)
        .await?
        .is_some_and(|current| matches!(current.status.as_str(), "cancel_requested" | "cancelled"));
    let events = state.store.list_events(session_id, 0).await?;
    let matches_current_attempt = |item: &EventRecord| -> bool {
        if item.data.get("run_id").and_then(Value::as_str) != Some(task.id.as_str()) {
            return false;
        }
        match item.data.get("attempt").and_then(Value::as_i64) {
            Some(attempt) => attempt == task.attempts,
            None => true,
        }
    };
    let dispatched = events
        .iter()
        .any(|item| item.event_type == "prompt.started" && matches_current_attempt(item));
    let provider_failure_event = events
        .iter()
        .rev()
        .find(|item| item.event_type == "prompt.provider_failed" && matches_current_attempt(item));
    let confirmed_provider_failure = provider_failure_event.is_some();
    let provider_error_info = provider_failure_event
        .and_then(|item| item.data.get("codex_error_info"))
        .and_then(|info| {
            info.as_str()
                .map(str::to_owned)
                .or_else(|| (!info.is_null()).then(|| info.to_string()))
        });
    let has_side_effect_events = events.iter().any(|item| {
        item.data.get("run_id").and_then(Value::as_str) == Some(task.id.as_str())
            && matches!(
                item.event_type.as_str(),
                "prompt.tool.started"
                    | "prompt.tool.updated"
                    | "prompt.tool.completed"
                    | "prompt.tool.failed"
                    | "dcc.mcp.tool"
                    | "prompt.delta"
                    | "openmausbot.needs_approval"
                    | "prompt.approval.requested"
                    | "prompt.approval.resolved"
            )
    });
    let owns_worktree = worktree_reclaim::has_owned_worktree(state, &task.id).await;
    let safety = if matches!(error, ServerError::ReconciliationRequired(_))
        || has_side_effect_events
        || !matches!(owns_worktree, Ok(false))
    {
        runtime_fallback::AttemptSafety::UncertainOrSideEffects
    } else if !dispatched {
        runtime_fallback::AttemptSafety::NotDispatched
    } else if confirmed_provider_failure {
        runtime_fallback::AttemptSafety::CleanProviderRejection
    } else {
        runtime_fallback::AttemptSafety::UncertainOrSideEffects
    };

    let hold_config = rate_limit_hold::load_config(state).await;
    let discovery = local_runtime_discovery(state, false).await;
    let discovery_hint = discovery
        .as_ref()
        .and_then(|d| d.unavailability_hint(&task.agent_id));
    let quota_exhausted =
        context_budget::is_agent_quota_exhausted_with_config(state, &task.agent_id, hold_config);
    let reason = runtime_fallback::classify_failure(
        error,
        dispatched,
        task_cancelled,
        discovery_hint,
        quota_exhausted,
        provider_error_info.as_deref(),
    );
    let directory = custom_agents::directory(state).await?;
    Ok(Some(runtime_fallback::decide(
        task,
        reason,
        safety,
        |candidate| {
            let promptable = directory.agent(candidate).is_ok_and(|agent| {
                agent.enabled != Some(false)
                    && (agent.agent_type == AgentType::ModelApi
                        || agent.entrypoints.contains_key("acp"))
            });
            let available = discovery
                .as_ref()
                .and_then(|value| value.available(candidate))
                .unwrap_or(true);
            promptable
                && available
                && !context_budget::is_agent_quota_exhausted_with_config(
                    state,
                    candidate,
                    hold_config,
                )
        },
    )))
}

/// A turn whose outcome is unknown or may have changed external state is never
/// replayed on another runtime: park the run for reconciliation, fence the
/// session, and record the unavailability reason.
pub(super) async fn park_for_reconciliation(
    state: &AppState,
    task: &mut TaskRecord,
    reason: runtime_fallback::UnavailabilityReason,
) {
    if let Some(session_id) = task.session_id.as_deref() {
        let key = session_runtime::key(session_id, task);
        discard_upstream(state, &task.agent_id, session_id, Some(&key)).await;
    }
    let original = task
        .context
        .as_ref()
        .and_then(|ctx| ctx.get("original_runtime"))
        .and_then(Value::as_str)
        .unwrap_or(task.agent_id.as_str())
        .to_owned();
    let mut context = task.context.take().unwrap_or_else(|| json!({}));
    runtime_fallback::record(&mut context, "original_runtime", json!(original));
    runtime_fallback::record(
        &mut context,
        "runtime_fallback_reason",
        json!(reason.as_str()),
    );
    runtime_fallback::record(
        &mut context,
        "runtime_fallback_status",
        json!("parked_for_reconciliation"),
    );
    task.context = Some(context);
    task.last_error = Some(cuemesh_core::RECONCILIATION_REQUIRED_ERROR.into());
    task.status = "failed".into();
    task.completed_at = Some(task.updated_at.clone());
    let committed = state.store.finish_claimed_task(task, None, None).await;
    match committed {
        Ok(true) => {
            personal::record_turn_diary(state, task, None);
            super::superagent::on_task_finished(state, task).await;
        }
        Ok(false) => {}
        Err(error) => eprintln!("CueMesh could not persist parked run: {error}"),
    }
}

/// Requeue the same turn on the next declared runtime, recording provenance.
pub(super) async fn dispatch_fallback(
    state: &AppState,
    task: &mut TaskRecord,
    runtime: &str,
    reason: runtime_fallback::UnavailabilityReason,
) {
    if let Some(session_id) = task.session_id.as_deref() {
        let key = session_runtime::key(session_id, task);
        discard_upstream(state, &task.agent_id, session_id, Some(&key)).await;
    }
    let original = task
        .context
        .as_ref()
        .and_then(|ctx| ctx.get("original_runtime"))
        .and_then(Value::as_str)
        .unwrap_or(task.agent_id.as_str())
        .to_owned();
    let mut fallback_context = task.context.clone().unwrap_or_else(|| json!({}));
    let mut tried: Vec<String> = fallback_context
        .get("runtime_fallback_tried")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(str::to_owned)
        .collect();
    if !tried.iter().any(|item| item == &task.agent_id) {
        tried.push(task.agent_id.clone());
    }
    if runtime != original {
        if let Some(object) = fallback_context.as_object_mut() {
            object.remove("external_resume");
        }
    }
    runtime_fallback::record(&mut fallback_context, "original_runtime", json!(original));
    runtime_fallback::record(&mut fallback_context, "fallback_runtime", json!(runtime));
    runtime_fallback::record(
        &mut fallback_context,
        "runtime_fallback_reason",
        json!(reason.as_str()),
    );
    runtime_fallback::record(
        &mut fallback_context,
        "runtime_fallback_status",
        json!("fallback_dispatched"),
    );
    runtime_fallback::record(
        &mut fallback_context,
        "runtime_fallback_tried",
        json!(tried),
    );
    let adapted_options = match custom_agents::directory(state).await {
        Ok(directory) => runtime_fallback::adapt_options_for_runtime(
            &directory,
            runtime,
            task.options_json.as_deref(),
        ),
        Err(_) => None,
    };
    match state
        .store
        .requeue_claimed_task(
            task,
            runtime,
            &fallback_context,
            adapted_options.as_deref(),
            &task.updated_at,
        )
        .await
    {
        Ok(true) => state.scheduler_notify.notify_one(),
        Ok(false) => {
            // Keep the original un-mutated context: the switch to `runtime`
            // never happened. If the task was concurrently cancelled, settle as
            // cancelled without stamping fallback or reconciliation fields.
            if let Ok(Some(current)) = state.store.get_task(&task.id).await {
                if matches!(current.status.as_str(), "cancel_requested" | "cancelled") {
                    if current.status == "cancel_requested" {
                        task.status = "cancelled".into();
                        task.last_error = None;
                        task.completed_at = Some(task.updated_at.clone());
                        if matches!(
                            state.store.finish_claimed_task(task, None, None).await,
                            Ok(true)
                        ) {
                            personal::record_turn_diary(state, task, None);
                            super::superagent::on_task_finished(state, task).await;
                        }
                    }
                    return;
                }
                if current.status != "running" {
                    return;
                }
            }
            park_for_reconciliation(state, task, reason).await;
        }
        Err(error) => {
            eprintln!("CueMesh could not queue runtime fallback: {error}");
            // Never leave the claimed lease orphaned until expiry: settle via
            // parking with the original un-mutated context.
            park_for_reconciliation(state, task, reason).await;
        }
    }
}

/// Failed turns discard one lane. Start Fresh discards every warm Codex lane.
pub(super) async fn discard_upstream(
    state: &AppState,
    agent_id: &str,
    session_id: &str,
    lane: Option<&str>,
) {
    let account_id = &state.scope.account_id;
    match lane {
        Some(key) => {
            state
                .codex_warm
                .close_lane(account_id, session_id, key)
                .await
        }
        None => state.codex_warm.close_session(account_id, session_id).await,
    }
    let key = lane.unwrap_or(session_id);
    let runtime = state.runtime_sessions.get(key).await;
    runtime
        .session
        .lock()
        .await
        .disconnect(state, agent_id, key)
        .await;
}

fn classify_interrupted_receipt(
    current: Option<&TaskRecord>,
    err: Option<&ServerError>,
) -> (
    command_receipts::CommandState,
    command_receipts::TerminationReason,
) {
    let cancelled =
        current.is_some_and(|run| matches!(run.status.as_str(), "cancel_requested" | "cancelled"));
    if cancelled {
        (
            command_receipts::CommandState::Cancelled,
            command_receipts::TerminationReason::Cancelled,
        )
    } else if matches!(err, Some(ServerError::Timeout(_))) {
        (
            command_receipts::CommandState::TimedOut,
            command_receipts::TerminationReason::Timeout,
        )
    } else {
        (
            command_receipts::CommandState::Unknown,
            command_receipts::TerminationReason::TransportDisconnect,
        )
    }
}

async fn run_execution_with_receipt_finalization<T>(
    state: &AppState,
    task: &TaskRecord,
    session_id: &str,
    execution: impl std::future::Future<Output = Result<T, ServerError>>,
) -> Result<T, ServerError> {
    let mut execution = Box::pin(execution);
    let mut tick = tokio::time::interval(Duration::from_millis(250));
    let mut heartbeat = tokio::time::interval(Duration::from_secs(30));
    heartbeat.tick().await;
    loop {
        tokio::select! {
            result = &mut execution => match result {
                Ok(value) => return Ok(value),
                Err(err) => {
                    drop(execution);
                    let current = state.store.get_task(&task.id).await.ok().flatten();
                    let (final_state, final_reason) =
                        classify_interrupted_receipt(current.as_ref(), Some(&err));
                    command_receipts::finalize_open_receipts(
                        state,
                        task,
                        session_id,
                        final_state,
                        final_reason,
                    )
                    .await;
                    return Err(err);
                }
            },
            _ = tick.tick() => {
                let current = state.store.get_task(&task.id).await?;
                let (final_state, final_reason) =
                    classify_interrupted_receipt(current.as_ref(), None);
                if current.is_none_or(|run| run.status != "running" || run.lease_generation != task.lease_generation
                    || run.lease_owner != task.lease_owner || run.attempts != task.attempts) {
                    drop(execution);
                    command_receipts::finalize_open_receipts(
                        state,
                        task,
                        session_id,
                        final_state,
                        final_reason,
                    )
                    .await;
                    return Err(ServerError::InvalidRequest("run stopped".into()));
                }
            }
            _ = heartbeat.tick() => {
                if !state.store.renew_task_lease(task, &now(), &timestamp_after_seconds(120)).await? {
                    drop(execution);
                    command_receipts::finalize_open_receipts(
                        state,
                        task,
                        session_id,
                        command_receipts::CommandState::Unknown,
                        command_receipts::TerminationReason::TransportDisconnect,
                    )
                    .await;
                    return Err(ServerError::InvalidRequest("run lease is no longer active".into()));
                }
            }
        }
    }
}

pub(super) async fn work_attempt(
    state: &AppState,
    task: &TaskRecord,
) -> Result<(Option<MessageRecord>, UsageRecord), ServerError> {
    integrations::check_task_target(state, task)?;
    let session_id = task
        .session_id
        .as_deref()
        .ok_or_else(|| ServerError::InvalidRequest("run has no session".into()))?;
    runtime_policy::ensure_session_not_revoked(
        state.store.as_ref(),
        session_id,
        &state.scope.account_id,
    )
    .await?;
    let mut user = message_record(session_id, "user", &task.prompt);
    user.context = task.context.clone();
    user.id = format!("msg_{}_user", task.id);
    if !state.store.prepare_prompt_attempt(task, &user).await? {
        return Err(ServerError::InvalidRequest(
            "run stopped before dispatch".into(),
        ));
    }
    let mut media = images::publication::Turn::default();
    let (output, usage) = run_execution_with_receipt_finalization(
        state,
        task,
        session_id,
        prompt_acp_session(state, task, session_id, &user, &mut media),
    )
    .await?;
    let directory = custom_agents::for_agent(state, &task.agent_id).await?;
    let agent = directory.agent(&task.agent_id)?;
    let output = output.or_else(|| media.has_output().then(String::new));
    let usage_raw = usage.clone();
    let usage = prompt_usage(
        session_id,
        agent,
        &task.prompt,
        output.as_deref(),
        usage.as_ref(),
    );
    // Persist normalized last-turn token occupancy & auto-compaction trigger.
    let last_turn_snapshot = context_budget::TokenUsageSnapshot {
        input_tokens: u64::try_from(usage.input_tokens).ok(),
        cached_input_tokens: usage_raw
            .as_ref()
            .and_then(|u| {
                u.get("cached_input_tokens")
                    .or_else(|| u.get("cached_tokens"))
            })
            .and_then(Value::as_u64),
        output_tokens: u64::try_from(usage.output_tokens).ok(),
        reasoning_tokens: usage_raw
            .as_ref()
            .and_then(|u| u.get("reasoning_tokens"))
            .and_then(Value::as_u64),
        context_used: usage_raw
            .as_ref()
            .and_then(|u| u.get("context_used"))
            .and_then(Value::as_u64)
            .or_else(|| u64::try_from(usage.input_tokens).ok()),
        context_window: usage_raw
            .as_ref()
            .and_then(|u| u.get("context_window"))
            .and_then(Value::as_u64),
        cost_micros: (usage.cost_micros > 0).then_some(usage.cost_micros),
    };
    let _ = context_budget::record_turn_usage(
        state,
        session_id,
        Some(&usage.provider),
        Some(&usage.model),
        last_turn_snapshot,
        None,
        true,
    )
    .await;
    // Emit a run-scoped receipt whenever a Model API provider explicitly
    // reported the executed model (never fabricate one from the requested model).
    if let Some(reported_model) = usage_raw
        .as_ref()
        .and_then(|u| u.get("provider_reported_model"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let receipt = event(
            session_id,
            "prompt.options.accepted",
            json!({
                "run_id": task.id,
                "model": reported_model,
                "provider": usage.provider,
                "source": "model_api",
            }),
        );
        let _ = state.store.append_event(&receipt).await;
    }
    let message = output.map(|text| {
        let text = stream_privacy::Stream::new(state).complete(&text);
        let mut message = message_record(session_id, "assistant", &text);
        message.id = assistant_id(task);
        message.context = task.context.clone();
        message
    });
    if let Some(row) = &message {
        media.stage(state, task, row).await;
    }
    Ok((message, usage))
}

#[derive(Deserialize)]
pub(super) struct EventQuery {
    after: Option<i64>,
    #[serde(default)]
    message_deltas: bool,
}

pub(super) async fn session_events(
    accounts::ScopedState(state): accounts::ScopedState,
    Path(id): Path<String>,
    Query(query): Query<EventQuery>,
    headers: HeaderMap,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, ServerError> {
    ensure_session(&state, &id).await?;
    let deltas = query.message_deltas;
    let stream = subscribe(state.clone(), id, None, cursor(query, &headers)?);
    Ok(sse(state, stream, deltas))
}

pub(super) async fn run_events(
    accounts::ScopedState(state): accounts::ScopedState,
    Path(id): Path<String>,
    Query(query): Query<EventQuery>,
    headers: HeaderMap,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, ServerError> {
    let task = state
        .store
        .get_task(&id)
        .await?
        .ok_or_else(|| ServerError::NotFound(id.clone()))?;
    let session_id = task
        .session_id
        .ok_or_else(|| ServerError::InvalidRequest("run has no session".into()))?;
    let stream = subscribe(
        state.clone(),
        session_id,
        Some(id),
        cursor(query, &headers)?,
    );
    Ok(sse(state, stream, false))
}

pub(super) fn cursor(query: EventQuery, headers: &HeaderMap) -> Result<i64, ServerError> {
    let last = headers
        .get("last-event-id")
        .map(|value| {
            value
                .to_str()
                .ok()
                .and_then(|value| value.parse::<i64>().ok())
                .filter(|value| *value >= 0)
                .ok_or_else(|| ServerError::InvalidRequest("invalid Last-Event-ID".into()))
        })
        .transpose()?;
    let after = query.after.unwrap_or(-1);
    if after < -1 {
        return Err(ServerError::InvalidRequest("invalid event cursor".into()));
    }
    Ok(after.max(last.unwrap_or(-1)))
}

pub(super) async fn session_events_json(
    accounts::ScopedState(state): accounts::ScopedState,
    Path(id): Path<String>,
    Query(query): Query<EventQuery>,
) -> Result<Json<Value>, ServerError> {
    ensure_session(&state, &id).await?;
    let after = cursor(query, &HeaderMap::new())?;
    let mut events = state.store.event_page(&id, None, after).await?;
    for event in &mut events {
        message_events::filter_metadata(&state, event);
    }
    let next_after = events.last().map(|event| event.seq).unwrap_or(after);
    Ok(Json(
        json!({ "session_id": id, "events": events, "next_after": next_after }),
    ))
}

pub(super) fn subscribe(
    state: AppState,
    session_id: String,
    run_id: Option<String>,
    after: i64,
) -> tokio_stream::wrappers::ReceiverStream<Result<EventRecord, PersistError>> {
    subscribe_with_reads(state, session_id, run_id, after, || {})
}

fn subscribe_with_reads(
    state: AppState,
    session_id: String,
    run_id: Option<String>,
    mut after: i64,
    on_read: impl Fn() + Send + 'static,
) -> tokio_stream::wrappers::ReceiverStream<Result<EventRecord, PersistError>> {
    let (send, receive) = mpsc::channel(32);
    // Register before the first snapshot: a commit during event_page must leave a wake queued.
    let topics = state.store.event_topics();
    let mut subscription = topics.as_ref().map(|topics| {
        topics.subscribe(cuemesh_persist::live::event_topic(
            &session_id,
            run_id.as_deref(),
        ))
    });
    tokio::spawn(async move {
        loop {
            if send.is_closed() {
                break;
            }
            if let Some(subscription) = subscription.as_mut() {
                subscription.drain();
            }
            let finished = if let Some(id) = &run_id {
                match state.store.get_task(id).await {
                    Ok(task) => task.is_none_or(|task| terminal(&task.status)),
                    Err(error) => {
                        let _ = send.send(Err(error)).await;
                        break;
                    }
                }
            } else {
                false
            };
            on_read();
            match state
                .store
                .event_page(&session_id, run_id.as_deref(), after)
                .await
            {
                Ok(events) if events.is_empty() && finished => break,
                Ok(events) if events.is_empty() => {
                    tokio::select! {
                        _ = send.closed() => break,
                        _ = async {
                            if let Some(subscription) = subscription.as_mut() {
                                // A lagged notification still means the durable cursor needs draining.
                                let _ = subscription.recv().await;
                            } else {
                                std::future::pending::<()>().await;
                            }
                        } => {},
                        // Reconcile external-process writes and terminal runs at a slow pace.
                        _ = tokio::time::sleep(topics.as_ref().map(|topics| topics.keepalive()).unwrap_or(Duration::from_secs(30))) => {}
                    }
                }
                Ok(events) => {
                    for event in events {
                        after = event.seq;
                        if send.send(Ok(event)).await.is_err() {
                            return;
                        }
                    }
                }
                Err(error) => {
                    let _ = send.send(Err(error)).await;
                    break;
                }
            }
        }
    });
    tokio_stream::wrappers::ReceiverStream::new(receive)
}

mod message_events;

fn sse(
    state: AppState,
    stream: impl Stream<Item = Result<EventRecord, PersistError>> + Send + 'static,
    message_deltas: bool,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let interval = live_updates::session_interval(&state);
    let state = Arc::new(state);
    let events = stream.filter_map(move |item| {
        let state = Arc::clone(&state);
        async move {
            // A storage error ends the stream. Reconnect from the last delivered ID.
            let mut item = item.ok()?;
            message_events::filter_metadata(&state, &mut item);
            if message_deltas && item.event_type == "message.created" {
                message_events::add_delta(&state, &mut item).await;
            }
            Some(Ok(Event::default()
                .id(item.seq.to_string())
                .event(item.event_type)
                .data(item.data.to_string())))
        }
    });
    live_updates::sse(events, interval)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_invalid_dcc_pid_cannot_fall_back_to_instance_only_routing() {
        let mut ctx = json!({"kind":"dcc","app":"maya","attrs":{"gateway_session":"host"}});
        assert!(validate_context(Some(&ctx)).is_ok());
        for invalid in [
            json!(0),
            json!(-1),
            json!(true),
            json!("9"),
            json!(null),
            json!(1_u64 << 32),
        ] {
            ctx["attrs"]["pid"] = invalid;
            assert!(validate_context(Some(&ctx)).is_err());
        }
        ctx["attrs"]["pid"] = json!(u32::MAX);
        assert!(validate_context(Some(&ctx)).is_ok());
    }

    #[test]
    fn dcc_lock_defaults_to_the_gateway_session() {
        let context = with_dcc_lock(Some(json!({
            "kind": "dcc", "app": "maya",
            "attrs": {"gateway_session": "maya-session", "scene": "shot"}
        })))
        .unwrap();
        assert_eq!(context["attrs"]["dcc_lock"], "maya-session");
        assert_eq!(context["attrs"]["gateway_session"], "maya-session");
        assert_eq!(context["attrs"]["scene"], "shot");
    }

    #[test]
    fn dcc_lock_keeps_an_explicit_host_key() {
        let context = with_dcc_lock(Some(json!({
            "kind": "dcc", "app": "blender",
            "attrs": {"gateway_session": "blender-session", "dcc_lock": "shared-host"}
        })))
        .unwrap();
        assert_eq!(context["attrs"]["dcc_lock"], "shared-host");
    }

    #[test]
    fn dcc_lock_leaves_non_dcc_and_attachmentless_contexts_untouched() {
        assert!(with_dcc_lock(None).is_none());
        let other = json!({"kind": "channel", "attrs": {"gateway_session": "x"}});
        assert_eq!(with_dcc_lock(Some(other.clone())).unwrap(), other);
        let bare = json!({"kind": "dcc", "app": "maya"});
        assert_eq!(with_dcc_lock(Some(bare.clone())).unwrap(), bare);
    }

    async fn test_state_with_running_task(
        run_id: &str,
    ) -> (tempfile::TempDir, AppState, TaskRecord, String) {
        let tmp = tempfile::tempdir().unwrap();
        let manifests = tmp.path().join("manifests");
        std::fs::create_dir_all(&manifests).unwrap();
        std::fs::write(
            manifests.join("team.cuemesh.yaml"),
            "apiVersion: cuemesh.dev/v1\nkind: Team\nmetadata: { name: t }\nagents: []\n",
        )
        .unwrap();
        let store = std::sync::Arc::new(cuemesh_persist::SqliteStore::open_memory().unwrap());
        store.migrate().await.unwrap();
        let directory =
            cuemesh_core::Directory::new(cuemesh_manifest::ManifestSet::load(&manifests).unwrap());
        let state = AppState::new(directory, store, "local", "127.0.0.1:0", None)
            .unwrap()
            .with_manifest_directory(manifests);
        let session = new_session("agent_test");
        state.store.upsert_session(&session).await.unwrap();
        let at = now();
        let task: TaskRecord = serde_json::from_value(json!({
            "id": run_id,
            "agent_id": "agent_test",
            "session_id": session.id,
            "source": "test",
            "kind": "prompt",
            "prompt": "hi",
            "status": "queued",
            "attempts": 0,
            "max_attempts": 1,
            "run_after": at,
            "created_at": at,
            "updated_at": at
        }))
        .unwrap();
        state.store.enqueue_task(&task, None).await.unwrap();
        let claim = state
            .store
            .claim_next_task(&at, &timestamp_after_seconds(120), "worker")
            .await
            .unwrap()
            .unwrap();
        let user = message_record(&session.id, "user", "hi");
        assert!(state
            .store
            .prepare_prompt_attempt(&claim, &user)
            .await
            .unwrap());
        (tmp, state, claim, session.id)
    }

    #[tokio::test]
    async fn execution_error_after_cancel_finalizes_open_receipt_before_tick() {
        let (_tmp, state, claim, session_id) =
            test_state_with_running_task("run_cancel_race").await;
        let result: Result<(), ServerError> =
            run_execution_with_receipt_finalization(&state, &claim, &session_id, async {
                let approvals = crate::run_approvals::PendingRunApprovals::default();
                let privacy = crate::stream_privacy::Stream::default();
                let node = command_receipts::ExecutionNode::local();
                let sink = crate::DeltaSink {
                    store: state.store.as_ref(),
                    task: &claim,
                    approvals: &approvals,
                    media: None,
                    privacy: &privacy,
                    receipts: Some(command_receipts::ReceiptSink {
                        store: None,
                        base_url: "http://127.0.0.1:0",
                        execution_node: &node,
                    }),
                };
                let mut tracker = command_receipts::CommandTracker::default();
                crate::acp_emit_command_receipt(
                    &json!({
                        "sessionUpdate": "tool_call",
                        "toolCallId": "cmd-race",
                        "kind": "execute",
                        "title": "sleep 60",
                        "status": "in_progress",
                        "content": "started before cancel"
                    }),
                    Some(sink),
                    &mut tracker,
                )
                .await
                .unwrap();

                // Simulate cancel landing before the 250ms poll tick, followed immediately
                // by another command event whose append_prompt_delta returns Ok(false).
                state.store.cancel_task(&claim.id, &now()).await.unwrap();
                crate::acp_emit_command_receipt(
                    &json!({
                        "sessionUpdate": "tool_call_update",
                        "toolCallId": "cmd-race",
                        "status": "in_progress",
                        "content": "late event after cancel"
                    }),
                    Some(sink),
                    &mut tracker,
                )
                .await
            })
            .await;

        assert!(result.is_err(), "late event after cancel must fail");
        let events =
            command_receipts::load_run_events(state.store.as_ref(), &session_id, &claim.id)
                .await
                .unwrap();
        let receipts =
            command_receipts::fold_receipts(&events, Some("cmd-race"), Some(claim.attempts));
        assert_eq!(receipts.len(), 1);
        assert_eq!(receipts[0].state, command_receipts::CommandState::Cancelled);
        assert_eq!(
            receipts[0].termination_reason,
            Some(command_receipts::TerminationReason::Cancelled)
        );
        assert!(receipts[0]
            .output_summary
            .as_deref()
            .unwrap_or("")
            .contains("started before cancel"));
    }

    #[tokio::test]
    async fn execution_timeout_and_disconnect_finalize_open_receipts() {
        for (run_id, err, expected_state, expected_reason) in [
            (
                "run_exec_timeout",
                ServerError::Timeout("turn timed out".into()),
                command_receipts::CommandState::TimedOut,
                command_receipts::TerminationReason::Timeout,
            ),
            (
                "run_exec_disconnect",
                ServerError::BadGateway("transport dropped".into()),
                command_receipts::CommandState::Unknown,
                command_receipts::TerminationReason::TransportDisconnect,
            ),
        ] {
            let (_tmp, state, claim, session_id) = test_state_with_running_task(run_id).await;
            let result: Result<(), ServerError> =
                run_execution_with_receipt_finalization(&state, &claim, &session_id, async {
                    let approvals = crate::run_approvals::PendingRunApprovals::default();
                    let privacy = crate::stream_privacy::Stream::default();
                    let node = command_receipts::ExecutionNode::local();
                    let sink = crate::DeltaSink {
                        store: state.store.as_ref(),
                        task: &claim,
                        approvals: &approvals,
                        media: None,
                        privacy: &privacy,
                        receipts: Some(command_receipts::ReceiptSink {
                            store: None,
                            base_url: "http://127.0.0.1:0",
                            execution_node: &node,
                        }),
                    };
                    let mut tracker = command_receipts::CommandTracker::default();
                    crate::acp_emit_command_receipt(
                        &json!({
                            "sessionUpdate": "tool_call",
                            "toolCallId": "cmd-open",
                            "kind": "execute",
                            "title": "cargo test",
                            "status": "in_progress",
                            "content": "running"
                        }),
                        Some(sink),
                        &mut tracker,
                    )
                    .await
                    .unwrap();
                    Err(err)
                })
                .await;
            assert!(result.is_err());
            let events =
                command_receipts::load_run_events(state.store.as_ref(), &session_id, &claim.id)
                    .await
                    .unwrap();
            let receipts =
                command_receipts::fold_receipts(&events, Some("cmd-open"), Some(claim.attempts));
            assert_eq!(receipts.len(), 1);
            assert_eq!(receipts[0].state, expected_state);
            assert_eq!(receipts[0].termination_reason, Some(expected_reason));
        }
    }

    #[tokio::test]
    async fn session_project_binding_falls_back_past_deleted_worktree_and_pins_active() {
        let dir = tempfile::tempdir().unwrap();
        let proj_a = dir.path().join("proj-a");
        let proj_b = dir.path().join("proj-b");
        let deleted_wt = dir.path().join("deleted-wt");
        std::fs::create_dir_all(&proj_a).unwrap();
        std::fs::create_dir_all(&proj_b).unwrap();

        let (tmp, state, _claim, session_id) = test_state_with_running_task("run_bind_test").await;
        let session = state.store.get_session(&session_id).await.unwrap().unwrap();
        let proj_a_str = proj_a.to_string_lossy().into_owned();
        let proj_b_str = proj_b.to_string_lossy().into_owned();

        // Deleted worktree_path must not hide a valid project_dir.
        super::apply_session_meta_patch(
            &state,
            &session,
            super::UpdateSessionRequest {
                worktree_path: Some(deleted_wt.to_string_lossy().into_owned()),
                project_dir: Some(proj_a_str.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let resolved = resolve_session_project_readonly(&state, &session)
            .await
            .unwrap();
        assert_eq!(
            resolved,
            SessionProjectResolution::Bound(proj_a_str.clone())
        );

        // A session bound to a temporarily offline project must NOT be overwritten
        // or redirected to the active project.
        let offline_dir = dir.path().join("offline-proj");
        let offline_str = offline_dir.to_string_lossy().into_owned();
        super::apply_session_meta_patch(
            &state,
            &session,
            super::UpdateSessionRequest {
                worktree_path: Some(String::new()),
                project_dir: Some(offline_str.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let offline = resolve_session_project_readonly(&state, &session)
            .await
            .unwrap();
        assert_eq!(
            offline,
            SessionProjectResolution::BoundOffline(offline_str.clone())
        );

        // A session without directory metadata pins the active registered project only
        // when committed after task creation, so later active-project switches do not
        // redirect this session and read-only prepare never mutates metadata.
        let mut state_with_ws = state.clone();
        state_with_ws.accounts = std::sync::Arc::new(crate::accounts::AccountRegistry::new(
            Some(tmp.path().to_owned()),
            Uuid::new_v4(),
        ));
        state_with_ws
            .accounts
            .create_account("work", None, Default::default(), false)
            .unwrap();
        let isolated = state_with_ws.for_account_id("work").await.unwrap();
        let fresh_session = new_session("buddy");
        isolated.store.upsert_session(&fresh_session).await.unwrap();
        let ws = crate::personal::workspace_root(&isolated, "buddy");
        std::fs::create_dir_all(&ws).unwrap();
        let write_projects = |active: &str| {
            std::fs::write(
                ws.join("projects.json"),
                serde_json::to_string(&json!({
                    "active_project_id": active,
                    "projects": [
                        { "id": "proj-a", "name": "A", "kind": "local_workspace", "path": proj_a_str, "source": "created" },
                        { "id": "proj-b", "name": "B", "kind": "local_workspace", "path": proj_b_str, "source": "created" }
                    ]
                }))
                .unwrap(),
            )
            .unwrap();
        };
        write_projects("proj-a");

        // Read-only resolution must not persist binding on its own.
        let first = resolve_session_project_readonly(&isolated, &fresh_session)
            .await
            .unwrap();
        let (rev_a, cand_a) = match first {
            SessionProjectResolution::Unbound {
                revision,
                candidate: Some(c),
            } => (revision, c),
            other => panic!("expected Unbound(Some), got {other:?}"),
        };
        assert_eq!(cand_a, proj_a_str);
        let (_, meta_after_readonly) = super::load_session_threads_meta(&isolated).await.unwrap();
        assert!(meta_after_readonly.get(&fresh_session.id).is_none());

        // Commit binding via CAS after task creation.
        let bound =
            bind_session_project_dir_if_unbound(&isolated, &fresh_session.id, rev_a, &cand_a)
                .await
                .unwrap();
        assert_eq!(bound.as_deref(), Some(proj_a_str.as_str()));

        // Switch active project to B; fresh_session must stay bound to A.
        write_projects("proj-b");
        let second = resolve_session_project_readonly(&isolated, &fresh_session)
            .await
            .unwrap();
        assert_eq!(second, SessionProjectResolution::Bound(proj_a_str.clone()));

        // Concurrent selection race: observe unbound rev, another request binds A,
        // our stale CAS attempt with B must keep A and never overwrite it.
        let race_session = new_session("buddy");
        isolated.store.upsert_session(&race_session).await.unwrap();
        let observed_unbound = resolve_session_project_readonly(&isolated, &race_session)
            .await
            .unwrap();
        let stale_rev = match observed_unbound {
            SessionProjectResolution::Unbound { revision, .. } => revision,
            other => panic!("expected Unbound, got {other:?}"),
        };
        super::apply_session_meta_patch(
            &isolated,
            &race_session,
            super::UpdateSessionRequest {
                project_dir: Some(proj_a_str.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let winner = bind_session_project_dir_if_unbound(
            &isolated,
            &race_session.id,
            stale_rev,
            &proj_b_str,
        )
        .await
        .unwrap();
        assert_eq!(winner.as_deref(), Some(proj_a_str.as_str()));
        let (_, race_meta) = super::load_session_threads_meta(&isolated).await.unwrap();
        assert_eq!(
            race_meta
                .get(&race_session.id)
                .and_then(|m| m.get("project_dir"))
                .and_then(Value::as_str),
            Some(proj_a_str.as_str())
        );
    }

    #[tokio::test]
    async fn session_project_binding_not_persisted_on_rejected_or_replayed_turn() {
        let dir = tempfile::tempdir().unwrap();
        let proj_a = dir.path().join("proj-a");
        let proj_b = dir.path().join("proj-b");
        std::fs::create_dir_all(&proj_a).unwrap();
        std::fs::create_dir_all(&proj_b).unwrap();
        let proj_a_str = proj_a.to_string_lossy().into_owned();
        let proj_b_str = proj_b.to_string_lossy().into_owned();

        let tmp = tempfile::tempdir().unwrap();
        let manifests = tmp.path().join("manifests");
        std::fs::create_dir_all(&manifests).unwrap();
        std::fs::write(
            manifests.join("cuemesh.json"),
            serde_json::to_string(&json!({
                "apiVersion": "cuemesh.dev/v1",
                "kind": "Team",
                "metadata": { "name": "t" },
                "agents": [{
                    "id": "agent_test",
                    "type": "generic",
                    "entrypoints": { "acp": { "command": ["echo"] } }
                }]
            }))
            .unwrap(),
        )
        .unwrap();
        let store = std::sync::Arc::new(cuemesh_persist::SqliteStore::open_memory().unwrap());
        store.migrate().await.unwrap();
        let directory =
            cuemesh_core::Directory::new(cuemesh_manifest::ManifestSet::load(&manifests).unwrap());
        let mut state_with_ws = AppState::new(directory, store, "local", "127.0.0.1:0", None)
            .unwrap()
            .with_manifest_directory(manifests);
        state_with_ws.accounts = std::sync::Arc::new(crate::accounts::AccountRegistry::new(
            Some(tmp.path().to_owned()),
            Uuid::new_v4(),
        ));
        state_with_ws
            .accounts
            .create_account("work2", None, Default::default(), false)
            .unwrap();
        let isolated = state_with_ws.for_account_id("work2").await.unwrap();
        let ws = crate::personal::workspace_root(&isolated, "agent_test");
        std::fs::create_dir_all(&ws).unwrap();
        let write_projects = |active: &str| {
            std::fs::write(
                ws.join("projects.json"),
                serde_json::to_string(&json!({
                    "active_project_id": active,
                    "projects": [
                        { "id": "proj-a", "name": "A", "kind": "local_workspace", "path": proj_a_str, "source": "created" },
                        { "id": "proj-b", "name": "B", "kind": "local_workspace", "path": proj_b_str, "source": "created" }
                    ]
                }))
                .unwrap(),
            )
            .unwrap();
        };
        write_projects("proj-a");

        let session = new_session("agent_test");
        isolated.store.upsert_session(&session).await.unwrap();

        // A rejected turn (revoked session) must NOT bind project_dir.
        let revoked_record = super::runtime_policy::SessionPolicyRecord {
            revision: 1,
            session_id: session.id.clone(),
            account_id: isolated.scope.account_id.clone(),
            provider: super::runtime_policy::PolicyProvider::GenericAcp,
            sync_state: super::runtime_policy::PolicySyncState::Revoked,
            desired: None,
            configured: None,
            effective: None,
            proven_callable: false,
            revoked: true,
            last_actor: Some("test".into()),
            last_source: Some("test".into()),
            last_receipt: None,
            last_error: Some("test-revoke".into()),
            updated_at: now(),
            verified_at: None,
        };
        isolated
            .store
            .replace_settings(
                &super::runtime_policy::policy_key(&session.id),
                0,
                json!({ "policy": serde_json::to_value(&revoked_record).unwrap() }),
            )
            .await
            .unwrap();
        let err = enqueue_turn(
            &isolated,
            &session,
            TurnRequest {
                content: "blocked turn",
                source: "user",
                thread_id: None,
                options: Default::default(),
                context: None,
                key: Some("idem-revoked"),
                max_attempts: 1,
                run_after: None,
                runtime_fallback: None,
            },
        )
        .await;
        assert!(err.is_err());
        let (_, meta_after_reject) = super::load_session_threads_meta(&isolated).await.unwrap();
        assert!(
            meta_after_reject
                .get(&session.id)
                .and_then(|m| m.get("project_dir"))
                .is_none(),
            "rejected turn must not bind project_dir"
        );

        // An accepted turn with idempotency key binds proj-a on creation.
        let unrevoked_session = new_session("agent_test");
        isolated
            .store
            .upsert_session(&unrevoked_session)
            .await
            .unwrap();
        let first = enqueue_turn(
            &isolated,
            &unrevoked_session,
            TurnRequest {
                content: "hello",
                source: "user",
                thread_id: None,
                options: Default::default(),
                context: None,
                key: Some("idem-once"),
                max_attempts: 1,
                run_after: None,
                runtime_fallback: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(first.execution_dir.as_deref(), Some(proj_a_str.as_str()));

        // Replaying the same request after active project switches to B must not overwrite A.
        write_projects("proj-b");
        let replay = enqueue_turn(
            &isolated,
            &unrevoked_session,
            TurnRequest {
                content: "hello",
                source: "user",
                thread_id: None,
                options: Default::default(),
                context: None,
                key: Some("idem-once"),
                max_attempts: 1,
                run_after: None,
                runtime_fallback: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(replay.id, first.id);
        let (_, meta_after_replay) = super::load_session_threads_meta(&isolated).await.unwrap();
        assert_eq!(
            meta_after_replay
                .get(&unrevoked_session.id)
                .and_then(|m| m.get("project_dir"))
                .and_then(Value::as_str),
            Some(proj_a_str.as_str())
        );

        // Concurrent first-bind before enqueue: prepare turn A on an unbound session,
        // let B win the session binding before commit, then bind_project_if_pending
        // must align task.execution_dir and provenance.project_dir with B (never A).
        let race_session = new_session("agent_test");
        isolated.store.upsert_session(&race_session).await.unwrap();
        write_projects("proj-a");
        let mut prepared_a = prepare_turn(
            &isolated,
            &race_session,
            TurnRequest {
                content: "race-a",
                source: "user",
                thread_id: None,
                options: Default::default(),
                context: None,
                key: Some("idem-race-a"),
                max_attempts: 1,
                run_after: None,
                runtime_fallback: None,
            },
            &Default::default(),
        )
        .await
        .unwrap();
        assert_eq!(
            prepared_a.task.execution_dir.as_deref(),
            Some(proj_a_str.as_str())
        );
        // Concurrent request binds B before prepared_a commits.
        super::apply_session_meta_patch(
            &isolated,
            &race_session,
            super::UpdateSessionRequest {
                project_dir: Some(proj_b_str.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        prepared_a
            .bind_project_if_pending(&isolated, Some("idem-race-a"), &Default::default())
            .await
            .unwrap();
        assert_eq!(
            prepared_a.task.execution_dir.as_deref(),
            Some(proj_b_str.as_str())
        );
        assert_eq!(
            prepared_a.provenance.project_dir.as_deref(),
            Some(proj_b_str.as_str())
        );
        let (_, meta_after_race) = super::load_session_threads_meta(&isolated).await.unwrap();
        assert_eq!(
            meta_after_race
                .get(&race_session.id)
                .and_then(|m| m.get("project_dir"))
                .and_then(Value::as_str),
            Some(proj_b_str.as_str())
        );

        // Overlong goal (>2000 chars) must fail BEFORE writing session binding or queueing a task.
        let goal_session = new_session("agent_test");
        isolated.store.upsert_session(&goal_session).await.unwrap();
        let bad_goal_admission = cuemesh_persist::Admission {
            goal: Some(("x".repeat(2001), Default::default())),
            parent: None,
        };
        let err = enqueue_admitted_turn(
            &isolated,
            &goal_session,
            TurnRequest {
                content: "overlong-goal",
                source: "user",
                thread_id: None,
                options: Default::default(),
                context: None,
                key: Some("idem-bad-goal"),
                max_attempts: 1,
                run_after: None,
                runtime_fallback: None,
            },
            &bad_goal_admission,
        )
        .await;
        assert!(err.is_err());
        let (_, meta_bad_goal) = super::load_session_threads_meta(&isolated).await.unwrap();
        assert!(
            meta_bad_goal
                .get(&goal_session.id)
                .and_then(|m| m.get("project_dir"))
                .is_none(),
            "rejected overlong goal must not persist project_dir"
        );

        // Deleting the candidate dir between prepare and commit must fail without binding.
        let ephemeral = dir.path().join("ephemeral-proj");
        std::fs::create_dir_all(&ephemeral).unwrap();
        let ephemeral_str = ephemeral.to_string_lossy().into_owned();
        std::fs::write(
            ws.join("projects.json"),
            serde_json::to_string(&json!({
                "active_project_id": "proj-eph",
                "projects": [
                    { "id": "proj-eph", "name": "Eph", "kind": "local_workspace", "path": ephemeral_str, "source": "created" }
                ]
            }))
            .unwrap(),
        )
        .unwrap();
        let eph_session = new_session("agent_test");
        isolated.store.upsert_session(&eph_session).await.unwrap();
        let mut prepared_eph = prepare_turn(
            &isolated,
            &eph_session,
            TurnRequest {
                content: "eph",
                source: "user",
                thread_id: None,
                options: Default::default(),
                context: None,
                key: Some("idem-eph"),
                max_attempts: 1,
                run_after: None,
                runtime_fallback: None,
            },
            &Default::default(),
        )
        .await
        .unwrap();
        std::fs::remove_dir_all(&ephemeral).unwrap();
        let err = prepared_eph
            .bind_project_if_pending(&isolated, Some("idem-eph"), &Default::default())
            .await;
        assert!(err.is_err());
        let (_, meta_eph) = super::load_session_threads_meta(&isolated).await.unwrap();
        assert!(
            meta_eph
                .get(&eph_session.id)
                .and_then(|m| m.get("project_dir"))
                .is_none(),
            "deleted dir between prepare and commit must not persist project_dir"
        );

        // Offline bound project: replay with same key+content recovers the original task;
        // same key+different content conflicts; new request is rejected.
        let off_dir = dir.path().join("goes-offline");
        std::fs::create_dir_all(&off_dir).unwrap();
        let off_str = off_dir.to_string_lossy().into_owned();
        let off_session = new_session("agent_test");
        isolated.store.upsert_session(&off_session).await.unwrap();
        super::apply_session_meta_patch(
            &isolated,
            &off_session,
            super::UpdateSessionRequest {
                project_dir: Some(off_str),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let accepted = enqueue_turn(
            &isolated,
            &off_session,
            TurnRequest {
                content: "offline-replay-msg",
                source: "user",
                thread_id: None,
                options: Default::default(),
                context: None,
                key: Some("idem-offline"),
                max_attempts: 1,
                run_after: None,
                runtime_fallback: None,
            },
        )
        .await
        .unwrap();
        std::fs::remove_dir_all(&off_dir).unwrap();
        let replayed = enqueue_turn(
            &isolated,
            &off_session,
            TurnRequest {
                content: "offline-replay-msg",
                source: "user",
                thread_id: None,
                options: Default::default(),
                context: None,
                key: Some("idem-offline"),
                max_attempts: 1,
                run_after: None,
                runtime_fallback: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(replayed.id, accepted.id);
        let conflict = enqueue_turn(
            &isolated,
            &off_session,
            TurnRequest {
                content: "different-content",
                source: "user",
                thread_id: None,
                options: Default::default(),
                context: None,
                key: Some("idem-offline"),
                max_attempts: 1,
                run_after: None,
                runtime_fallback: None,
            },
        )
        .await;
        assert!(matches!(
            conflict,
            Err(ServerError::Persist(
                cuemesh_persist::PersistError::Conflict(_)
            )) | Err(ServerError::Conflict(_))
        ));
        let new_req = enqueue_turn(
            &isolated,
            &off_session,
            TurnRequest {
                content: "brand-new",
                source: "user",
                thread_id: None,
                options: Default::default(),
                context: None,
                key: Some("idem-offline-new"),
                max_attempts: 1,
                run_after: None,
                runtime_fallback: None,
            },
        )
        .await;
        assert!(matches!(new_req, Err(ServerError::InvalidRequest(_))));
    }
}

#[cfg(test)]
mod live_tests;
