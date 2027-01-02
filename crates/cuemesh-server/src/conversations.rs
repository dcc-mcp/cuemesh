use super::*;

#[derive(Deserialize)]
#[serde(untagged)]
pub(super) enum RunSubmission {
    Foreground(DirectRun),
    Ordinary(CreateRunRequest),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct DirectRun {
    content: String,
    context: Value,
    #[serde(default)]
    options: DirectOptions,
    full_access: foreground::DesktopPolicyScope,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct DirectOptions {
    model: Option<String>,
    effort: Option<String>,
    tier: Option<String>,
}

#[derive(Deserialize)]
pub(super) struct CreateRunRequest {
    // Never let a malformed direct submission fall through to ordinary admission.
    #[serde(
        default,
        rename = "full_access",
        alias = "fullAccess",
        deserialize_with = "foreground::reject"
    )]
    _unsupported: (),
    content: String,
    notification: Option<cuemesh_core::notification::NotificationPolicy>,
    context: Option<Value>,
    #[serde(default, alias = "userTask")]
    user_task: Option<user_tasks::RequestHint>,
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
    let task = state
        .store
        .get_task(parent)
        .await?
        .ok_or_else(|| ServerError::NotFound(parent.into()))?;
    if task.source == foreground::SOURCE {
        return Err(ServerError::Forbidden);
    }
    Ok(Some((parent.to_owned(), policy.to_owned())))
}

pub(super) async fn create_session_run(
    accounts::ScopedState(state): accounts::ScopedState,
    axum::Extension(principal): axum::Extension<cuemesh_core::platform::Principal>,
    proof: Option<axum::Extension<foreground::Proof>>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Json(submission): Json<RunSubmission>,
) -> Result<(StatusCode, Json<Value>), ServerError> {
    let session = ensure_session(&state, &id).await?;
    let mut request = match submission {
        RunSubmission::Foreground(direct) => {
            let axum::Extension(proof) = proof.ok_or(ServerError::Forbidden)?;
            return submit_foreground(&state, &session, &principal, proof, &headers, direct).await;
        }
        RunSubmission::Ordinary(_) if proof.is_some() => return Err(ServerError::Forbidden),
        RunSubmission::Ordinary(request) => request,
    };
    engine_selection::authorize(
        &state,
        &mut request.options,
        &session,
        request.context.as_ref(),
        request.parent_run_id.is_none()
            && request.goal.is_none()
            && request.run_after.is_none()
            && request.runtime_fallback.is_none()
            && request.notification.is_none()
            && request.user_task.is_none(),
    )?;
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
    let registration = user_tasks::text_registration(
        &state,
        &request.content,
        request.context.as_ref(),
        request.user_task,
        parent.is_none(),
    )?;
    let task = enqueue_requested_turn(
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
        registration,
    )
    .await?;
    let mut run = prompt_run(&task);
    user_tasks::attach_receipt(&state, &task, &mut run).await?;
    deployment::expose(&state, &mut run).await?;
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

async fn submit_foreground(
    state: &AppState,
    session: &SessionRecord,
    principal: &cuemesh_core::platform::Principal,
    proof: foreground::Proof,
    headers: &HeaderMap,
    request: DirectRun,
) -> Result<(StatusCode, Json<Value>), ServerError> {
    if !foreground::text_context(Some(&request.context))
        || headers.get_all("idempotency-key").iter().count() != 1
        || request.full_access.session_id != session.id
        || request.full_access.agent_id != session.agent_id
    {
        return Err(ServerError::Forbidden);
    }
    let key = request_key(headers)?.ok_or(ServerError::Forbidden)?;
    let registration =
        user_tasks::text_registration(state, &request.content, Some(&request.context), None, true)?;
    if registration
        .as_ref()
        .is_some_and(|r| r.intent != cuemesh_persist::user_tasks::Intent::New)
    {
        return Err(ServerError::Forbidden);
    }
    let turn = TurnRequest {
        context: Some(request.context),
        options: run_options::RunOptions {
            model: request.options.model,
            effort: request.options.effort,
            tier: request.options.tier,
            ..Default::default()
        },
        ..prompt_request(&request.content, foreground::SOURCE, Some(key))
    };
    let admission = cuemesh_persist::Admission::default();
    let mut prepared = prepare_turn_without_skill_check(state, session, &turn, &admission)
        .await?
        .with_registration(registration);
    prepared.fingerprint = digest(&json!([prepared.fingerprint, request.full_access]));
    let id = prepared.task.id.clone();
    let claims = state.runtime_usage.lock_claims().await;
    let pending = foreground::Pending::reserve(
        state,
        principal,
        proof,
        request.full_access,
        key,
        &prepared.task,
    )
    .await?;
    let (task, provenance, created) = prepared
        .commit_with_status(state, Some(key), &admission)
        .await?;
    if !created || task.id != id {
        return Err(ServerError::Conflict(
            "Foreground submission cannot be replayed".into(),
        ));
    }
    super::session_provenance::record_provenance_if_absent(state, provenance).await?;
    drop(claims);
    state.scheduler_notify.notify_one();
    let (task, scope) = pending.receipt().await?;
    let mut run = prompt_run(&task);
    run["full_access"] = json!(scope);
    user_tasks::attach_receipt(state, &task, &mut run).await?;
    deployment::expose(state, &mut run).await?;
    Ok((StatusCode::ACCEPTED, Json(run)))
}

pub(super) fn prompt_run(task: &TaskRecord) -> Value {
    let mut run = json!({
        "id": task.id, "session_id": task.session_id, "agent_id": task.agent_id,
        "kind": task.kind, "source": task.source, "status": task.status,
        "attempts": task.attempts, "max_attempts": task.max_attempts,
        "run_after": task.run_after, "waiting_reason": task.waiting_reason,
        "created_at": task.created_at, "updated_at": task.updated_at,
        "completed_at": task.completed_at, "error": task.last_error.as_deref().map(stream_privacy::sanitize_error_diagnostic),
        // This run's original outcome is immutable. GET session /resume reports
        // whether an unacknowledged outcome still fences further work now.
        "original_outcome_unconfirmed": task.needs_reconciliation(),
        "needs_reconciliation": task.needs_reconciliation() || task.status == cuemesh_persist::task_checkpoints::HELD,
        "options": task.options_json.as_deref().and_then(|value| serde_json::from_str::<Value>(value).ok())
    });
    if let Some(execution) = engine_selection::receipt(&run["options"]) {
        run["execution"] = execution;
    }
    if let Some(policy) = task.notification() {
        run["notification"] = json!(policy);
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
    images::reference_ids(context)?;
    dcc_route::target(Some(context))?;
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
    enqueue_requested_turn(state, session, request, admission, None).await
}

pub(super) async fn enqueue_requested_turn(
    state: &AppState,
    session: &SessionRecord,
    request: TurnRequest<'_>,
    admission: &cuemesh_persist::Admission,
    registration: Option<cuemesh_persist::user_tasks::Registration>,
) -> Result<TaskRecord, ServerError> {
    let (task, _) = admit_requested_turn(state, session, request, admission, registration).await?;
    state.scheduler_notify.notify_one();
    Ok(task)
}

/// Admit a turn without waking the scheduler so callers can finish post-admission
/// workspace updates (such as personal memory commands) before notifying workers.
pub(super) async fn admit_requested_turn(
    state: &AppState,
    session: &SessionRecord,
    request: TurnRequest<'_>,
    admission: &cuemesh_persist::Admission,
    registration: Option<cuemesh_persist::user_tasks::Registration>,
) -> Result<(TaskRecord, bool), ServerError> {
    let key = request.key;
    if request.source == foreground::SOURCE {
        return Err(ServerError::Forbidden);
    }
    let mut prepared = prepare_turn_without_skill_check(state, session, &request, admission)
        .await?
        .with_registration(registration);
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
                return Ok((task, false));
            }
        }
        return Err(err);
    }
    if let Err(error) = prepared.confirm_dcc(state).await {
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
                return Ok((task, false));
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
    Ok((task, created))
}

impl PreparedTurn {
    async fn confirm_dcc(&mut self, state: &AppState) -> Result<(), ServerError> {
        dcc_context::confirm_turn_skill(state, self.task.context.as_ref()).await?;
        deployment::bind_dcc(state, &mut self.task).await
    }

    pub(super) fn with_registration(
        mut self,
        registration: Option<cuemesh_persist::user_tasks::Registration>,
    ) -> Self {
        if let Some(reg) = &registration {
            // Default text admission must still replay pre-upgrade keys.
            if reg.intent != cuemesh_persist::user_tasks::Intent::New
                || reg.alias.is_some()
                || reg.summary_supplied
            {
                self.fingerprint = digest(&json!([self.fingerprint, reg]));
            }
        }
        self.registration = registration;
        self
    }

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
            task,
            fingerprint,
            mut provenance,
            registration,
        } = self;
        let gate = async {
            let guard = if registration
                .as_ref()
                .is_some_and(|reg| reg.intent != cuemesh_persist::user_tasks::Intent::New)
            {
                Some(automation_mcp::guard_continuation(state, &task).await?)
            } else {
                None
            };
            if let Some(sid) = task.session_id.as_deref() {
                runtime_policy::ensure_session_not_revoked(
                    state.store.as_ref(),
                    sid,
                    &state.scope.account_id,
                )
                .await?;
            }
            let engine_guard = engine_selection::guard_admission(state, &task).await?;
            Ok::<_, ServerError>((guard, engine_guard))
        }
        .await;
        let _selection_guard = match gate {
            Ok(guard) => guard,
            Err(err) => {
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
        };
        let idempotency = key.map(|key| (key, fingerprint.as_str()));
        let (task, created) = if let Some(registration) = registration {
            state
                .store
                .admit_request(&task, idempotency, admission, registration)
                .await?
        } else if admission.goal.is_some() || admission.parent.is_some() {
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
}

pub(super) struct PreparedTurn {
    registration: Option<cuemesh_persist::user_tasks::Registration>,
    pub task: TaskRecord,
    pub provenance: super::session_provenance::SessionProvenance,
    pub(super) fingerprint: String,
}

/// Strip scheduler-owned deferral and fallback provenance state from
/// caller-supplied context so client requests cannot impersonate an active
/// rate-limit hold or forge prior fallback attempts.
fn strip_reserved_task_context(context: Option<Value>) -> Option<Value> {
    let mut context = context?;
    if let Some(object) = context.as_object_mut() {
        object.remove(rate_limit_hold::CONTEXT_KEY);
        object.remove("deployment_contract");
        object.remove("deployment_attempts");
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
    if request.source == foreground::SOURCE {
        return Err(ServerError::Forbidden);
    }
    let mut prepared =
        prepare_turn_without_skill_check(state, session, &request, admission).await?;
    engine_selection::require_legacy_session(state, &session.id).await?;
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
    prepared.confirm_dcc(state).await?;
    Ok(prepared)
}

async fn prepare_turn_without_skill_check(
    state: &AppState,
    session: &SessionRecord,
    request: &TurnRequest<'_>,
    admission: &cuemesh_persist::Admission,
) -> Result<PreparedTurn, ServerError> {
    if request
        .options
        .execution
        .as_ref()
        .is_some_and(|selection| !selection.direct)
    {
        return Err(engine_selection::incompatible());
    }
    // Do not repair a partial Desktop selection using a legacy lock default.
    dcc_route::target(request.context.as_ref())?;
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
        && (state.isolation.is_some() || state.account_id != accounts::DEFAULT_ACCOUNT_ID)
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
    if context.as_ref().is_some_and(images::has_reference) {
        images::require_image_adapter(agent)?;
    }
    let allowed_skills = subagents::prompt_guidance_ids(&directory, &session.agent_id)?;
    let mut session_workspace = None;
    let (options_json, execution_dir, effective_model, effective_effort, provenance_harness) =
        if model_api::is_model_api_agent(agent) {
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
            )
        } else {
            let entrypoint = agent
                .entrypoints
                .get("acp")
                .ok_or_else(|| ServerError::InvalidRequest("agent has no ACP entrypoint".into()))?;
            let opts = if request.options.execution.is_some() {
                Some(serde_json::to_string(&request.options)?)
            } else {
                let encoded = request
                    .options
                    .encode_with_skills(entrypoint, &allowed_skills)?;
                run_options::validate_cached_acp_options(
                    state,
                    agent,
                    entrypoint,
                    &request.options,
                )
                .await?;
                encoded
            };
            let bound_project_dir = if request.options.execution.is_some()
                || request.source == cuemesh_persist::coding_thread::SOURCE
            {
                // Coding threads pin their explicit project before enqueue, and
                // selected text turns receive no workspace grant or project pin.
                None
            } else {
                let workspace = state
                    .session_workspace(&session.id, &session.agent_id, entrypoint_cwd(entrypoint))
                    .await?;
                let cwd = workspace.cwd.clone();
                session_workspace = Some(workspace);
                cwd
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
    let mut task = TaskRecord {
        id: format!("run_{}", Uuid::new_v4().simple()),
        session_id: Some(session.id.clone()),
        agent_id: session.agent_id.clone(),
        kind: "prompt".into(),
        source: request.source.into(),
        thread_id: Some(thread_id),
        worker_id: None,
        execution_dir,
        deployment_admission: None,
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
    if let Some(execution) = &request.options.execution {
        // The store uses this server-assigned key for capacity before claiming a task.
        task.context
            .get_or_insert_with(|| json!({"kind":"other","app":"desktop"}))["runtime"] =
            json!(execution.engine_id);
    }
    deployment::admit_prompt(state, &mut task, session_workspace).await?;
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
        registration: None,
        task,
        fingerprint,
        provenance,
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
    axum::Extension(principal): axum::Extension<cuemesh_core::platform::Principal>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Result<Json<Value>, ServerError> {
    let caller = run_control::Caller::new(&principal, "http");
    let receipt = run_control::submit(
        &state,
        &id,
        caller,
        request_key(&headers)?,
        run_control::Signal::Cancel {},
    )
    .await?;
    let task = state
        .store
        .get_task(&id)
        .await?
        .ok_or_else(|| ServerError::NotFound(id))?;
    let mut result = prompt_run(&task);
    result["control"] = receipt;
    Ok(Json(result))
}

pub(super) async fn request_cancel(state: &AppState, id: &str) -> Result<TaskRecord, ServerError> {
    run_control::cancel(state, id, run_control::Caller::internal("scheduler"), None).await
}

pub(super) async fn release_cancelled_approvals(
    state: &AppState,
    id: &str,
) -> Result<(), ServerError> {
    // The store cancelled request_cancel descendants in the same transaction;
    // release any approval prompt they were waiting on as well.
    let mut stack = vec![id.to_owned()];
    let mut visited = 0usize;
    while let Some(parent) = stack.pop() {
        state.pending_run_approvals.cancel_for_run(&parent).await;
        if let Some(task) = state.store.get_task(&parent).await? {
            if matches!(task.status.as_str(), "cancel_requested" | "cancelled") {
                user_tasks::interrupt_actions(state, &task).await?;
            }
        }
        for link in state.store.run_children(&parent).await? {
            if link.on_parent_cancel != cuemesh_persist::REQUEST_CANCEL || visited >= 1000 {
                continue;
            }
            visited += 1;
            stack.push(link.run_id);
        }
    }
    Ok(())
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
    if task_checkpoints::is_rewind(task) && task.status == "completed" {
        if let Some(origin) = state
            .store
            .rewind_origin(&task.id)
            .await?
            .filter(|cp| cp.complete)
        {
            let message = origin
                .receipts
                .last()
                .and_then(|r| r["message_id"].as_str());
            return match message {
                Some(id) => Ok(state.store.message_content(session_id, id).await?),
                None => Ok(None),
            };
        }
    }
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

pub(super) async fn execute_task(state: &AppState, mut task: TaskRecord) {
    let (attempt, _foreground_claim) = match async {
        let claim = foreground::claim(state, &task).await?;
        let scoped = deployment::for_attempt(state, &task).await?;
        Ok::<_, ServerError>((scoped, claim))
    }
    .await
    {
        Ok(scoped) => scoped,
        Err(error) => {
            // A failed resource check is terminal. It must not be classified
            // as runtime unavailability and rerouted to a different provider.
            task.status = "failed".into();
            task.updated_at = now();
            task.completed_at = Some(task.updated_at.clone());
            task.last_error = Some(stream_privacy::Stream::new(state).complete(&error.to_string()));
            match state.store.finish_claimed_task(&task, None, None).await {
                Ok(true) => super::superagent::on_task_finished(state, &task).await,
                Ok(false) => {}
                Err(error) => eprintln!("CueMesh could not settle refused attempt: {error}"),
            }
            return;
        }
    };
    let state = &attempt;
    if task.kind == "team" {
        return workflows::execute(state, task).await;
    }
    // Prepare the task-scoped workspace before starting the runtime lane so the
    // effective cwd reaches ACP `session/new` and the spawned child process.
    // A blocked write task ends as `failed` with the effective mode recorded.
    let lane_key =
        session_runtime::key(task.session_id.as_deref().unwrap_or_default(), &task).into_owned();
    let prepared = async {
        if let Some(home) = state.runtime_home()? {
            if let Some(raw) = task
                .context
                .as_ref()
                .and_then(|ctx| ctx.pointer("/external_resume/project_dir"))
                .and_then(Value::as_str)
            {
                home.resolve("external_resume.project_dir", raw)?;
            }
            task.execution_dir = Some(home.resolve(
                "execution_dir",
                task.execution_dir.as_deref().unwrap_or("."),
            )?);
        }
        let directory = custom_agents::for_agent(state, &task.agent_id).await?;
        let agent = directory.agent(&task.agent_id)?;
        if task.source == cuemesh_persist::coding_thread::SOURCE {
            coding_run::check(state, &task, agent).await?;
        }
        if engine_selection::selection(&task)?.is_some() {
            return Ok(None);
        }
        if let Some(id) = task.session_id.as_deref() {
            engine_selection::require_legacy_session(state, id).await?;
        }
        let rewound = task_checkpoints::is_rewind(&task);
        if rewound {
            state
                .runtime_sessions
                .bind_task(&lane_key, &task, task.execution_dir.clone())
                .await;
        }
        task_checkpoints::prepare_prompt(state, &task, &directory, agent).await?;
        match agent
            .entrypoints
            .get("acp")
            .filter(|_| !model_api::is_model_api_agent(agent))
        {
            Some(_)
                if state
                    .deployment
                    .as_deref()
                    .is_some_and(deployment::Contract::read_only) =>
            {
                Ok(None)
            }
            Some(entrypoint) => {
                if state.store.taken_over(&task.id).await? {
                    let session = task
                        .session_id
                        .as_deref()
                        .ok_or_else(|| ServerError::InvalidRequest("run has no session".into()))?;
                    run_execution_with_receipt_finalization(
                        state,
                        &task,
                        session,
                        run_control::wait_for_runtime(state.store.as_ref(), &task),
                    )
                    .await?;
                }
                task_workspace::prepare(state, &task, entrypoint).await
            }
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
        Err(error) => {
            if task_checkpoints::is_rewind(&task) {
                state.runtime_sessions.unbind_task(&lane_key).await;
            }
            (false, Err(error))
        }
    };
    let timestamp = now();
    task.updated_at = timestamp.clone();
    if let Err(error) = &outcome {
        if !task_checkpoints::is_rewind(&task)
            && runtime_fallback::from_context(task.context.as_ref()).is_some()
        {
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
            let error_text = match &error {
                ServerError::ProviderTurnFailed(detail) => {
                    stream_privacy::Stream::new(state).complete_error(detail)
                }
                _ => stream_privacy::Stream::new(state).complete(&error.to_string()),
            };
            // Retry policy branches on the structured error, never on message text.
            match &error {
                ServerError::ReconciliationRequired(_) => {
                    task.last_error = Some(cuemesh_core::RECONCILIATION_REQUIRED_ERROR.into());
                    task.status = "failed".into();
                    task.completed_at = Some(timestamp);
                }
                ServerError::ProviderTurnFailed(_)
                | ServerError::Conflict(_)
                | ServerError::AccessDenied(_)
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
                ServerError::Quota { retry_after, .. } => {
                    task.last_error = Some(error_text);
                    if task.attempts < task.max_attempts {
                        task.status = "retry_wait".into();
                        task.run_after = timestamp_after_seconds(i64::from(*retry_after));
                    } else {
                        task.status = "failed".into();
                        task.completed_at = Some(timestamp);
                    }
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
    } else if matches!(committed, Ok(true)) {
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
        && matches!(engine_selection::selection(&task), Ok(None))
        && !matches!(
            task.source.as_str(),
            handoff::WAKE_SOURCE | cuemesh_persist::coding_thread::SOURCE
        )
    {
        subagents::on_task_completed(state, &task, output.as_ref()).await;
    }
    if usage.is_some() && (!completed || task_checkpoints::is_rewind(&task)) {
        if let Some(session) = task.session_id.as_deref() {
            let key = session_runtime::key(session, &task);
            discard_upstream(state, &task.agent_id, session, Some(&key)).await;
        }
    }
    if task_checkpoints::is_rewind(&task) {
        state.runtime_sessions.forget_rewind(&lane_key).await;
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
                    | "prompt.input.requested"
                    | "prompt.input.resolved"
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
    let (_, policy) = runtime_policy::load_record(state.store.as_ref(), session_id).await?;
    let options = task
        .options_json
        .as_deref()
        .map(serde_json::from_str::<run_options::RunOptions>)
        .transpose()?;
    let mode = options.as_ref().and_then(|o| o.permission_mode.as_deref());
    Ok(Some(runtime_fallback::decide(
        task,
        reason,
        safety,
        |candidate| {
            let promptable = directory.agent(candidate).is_ok_and(|agent| {
                agent.enabled != Some(false)
                    && policy.as_ref().is_none_or(|p| {
                        foreground::supports_fallback(
                            p,
                            runtime_policy::PolicyProvider::for_agent(agent),
                            mode,
                        )
                    })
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

// A live Codex interrupt can take over two seconds even without an active
// tool. Leave time to persist the receipt before dropping the execution.
pub(super) const STOP_RECEIPT_TIMEOUT: Duration = Duration::from_secs(5);

// Only a runtime with an active interrupt handler subscribes. This is scoped
// to one execution, never a process-wide registry of runs or sessions.
tokio::task_local! {
    pub(super) static STOP: tokio::sync::watch::Sender<()>;
}

async fn run_execution_with_receipt_finalization<T>(
    state: &AppState,
    task: &TaskRecord,
    session_id: &str,
    execution: impl std::future::Future<Output = Result<T, ServerError>>,
) -> Result<T, ServerError> {
    let (stop, _) = tokio::sync::watch::channel(());
    let mut execution = Box::pin(STOP.scope(stop.clone(), execution));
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
                let owned = current.as_ref().filter(|run| run.lease_generation == task.lease_generation
                    && run.lease_owner == task.lease_owner && run.attempts == task.attempts);
                if owned.is_none_or(|run| run.status != "running") {
                    // A revoked lease still drops immediately. A stop can wait
                    // briefly for a provider receipt, never for new work.
                    if owned.is_some_and(|run| run.status == "cancel_requested") && stop.send(()).is_ok() {
                        let grace = STOP_RECEIPT_TIMEOUT + Duration::from_millis(500);
                        let _ = timeout(grace, &mut execution).await;
                    }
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
    foreground::worker(state, task).await?;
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
    // Scoped Desktop inputs are staged atomically by mark_dispatch after
    // isolation and readback checks. Failed preflight must not add a bubble.
    if engine_selection::selection(task)?.is_none()
        && !state.store.prepare_prompt_attempt(task, &user).await?
    {
        return Err(ServerError::InvalidRequest(
            "run stopped before dispatch".into(),
        ));
    }
    let mut media = images::publication::Turn::default();
    let (output, usage) = run_execution_with_receipt_finalization(state, task, session_id, async {
        run_control::wait_for_runtime(state.store.as_ref(), task).await?;
        let output = prompt_acp_session(state, task, session_id, &user, &mut media).await?;
        // An autonomous provider may finish while held. Keep the lease alive
        // until hand-back before publishing or admitting downstream work.
        run_control::wait_for_runtime(state.store.as_ref(), task).await?;
        Ok(output)
    })
    .await?;
    let directory = custom_agents::for_agent(state, &task.agent_id).await?;
    let agent = directory.agent(&task.agent_id)?;
    let output = output.or_else(|| media.has_output().then(String::new));
    let usage_raw = usage.clone();
    let mut usage = prompt_usage(
        session_id,
        agent,
        &task.prompt,
        output.as_deref(),
        usage.as_ref(),
    );
    if let Some(selection) = engine_selection::selection(task)? {
        usage.provider = selection.engine_id;
    }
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
    let session_id = match state.store.get_task(&id).await? {
        Some(task) => task.session_id,
        None => {
            state
                .store
                .get_run(&id)
                .await?
                .ok_or_else(|| ServerError::NotFound(id.clone()))?
                .session_id
        }
    }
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
                    Ok(Some(task)) => terminal(&task.status),
                    Ok(None) => match state.store.get_run(id).await {
                        Ok(run) => {
                            run.is_none_or(|r| r.finished_at.is_some() || r.status != "running")
                        }
                        Err(error) => {
                            let _ = send.send(Err(error)).await;
                            break;
                        }
                    },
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
}

#[cfg(test)]
mod live_tests;
