use super::*;
pub(super) mod permissions;
use std::borrow::Cow;

/// A workflow can give multiple child sessions the same thread ID. Scope
/// each secondary lane to its session while retaining the ordinary session
/// key for options, resets and single-lane conversations.
pub(super) fn key<'a>(session: &'a str, task: &TaskRecord) -> Cow<'a, str> {
    if task_checkpoints::is_rewind(task) {
        return Cow::Owned(format!(
            "rewind:{}:{session}:{}:{}",
            session.len(),
            task.id,
            task.lease_generation
        ));
    }
    match task.thread_id.as_deref() {
        Some(thread) if thread != session => {
            Cow::Owned(format!("lane:{}:{session}:{thread}", session.len()))
        }
        _ => Cow::Borrowed(session),
    }
}

/// Admission needs the reset boundary and binding state, never a native session ID.
pub(super) struct Continuity {
    pub(super) bound: bool,
    pub(super) generation: u64,
    pub(super) reset_at: Option<String>,
}

#[derive(Clone, Default)]
pub(super) struct Sessions(Arc<Mutex<HashMap<String, Arc<Handle>>>>);

#[derive(Default)]
pub(super) struct Handle {
    pub(crate) command_memory: Mutex<run_approvals::interactive::Memory>,
    pub(super) session: Mutex<RuntimeSession>,
    pub(super) admission: Arc<Mutex<()>>,
    last_options: Mutex<Option<Value>>,
    /// Claimed task currently using this lane, so ACP `session/new` picks up its cwd.
    task: Mutex<Option<TaskRecord>>,
    /// In-memory prepared worktree cwd for the active task so settings read
    /// failures never fall back to the entrypoint checkout.
    worktree_cwd: Mutex<Option<String>>,
}

impl Sessions {
    pub(super) async fn get(&self, id: &str) -> Arc<Handle> {
        self.0.lock().await.entry(id.into()).or_default().clone()
    }

    pub(super) async fn bind_task(
        &self,
        id: &str,
        task: &TaskRecord,
        worktree_cwd: Option<String>,
    ) {
        let handle = self.get(id).await;
        *handle.task.lock().await = Some(task.clone());
        *handle.worktree_cwd.lock().await = worktree_cwd.filter(|cwd| !cwd.is_empty());
    }

    pub(super) async fn unbind_task(&self, id: &str) {
        let handle = { self.0.lock().await.get(id).cloned() };
        if let Some(handle) = handle {
            *handle.task.lock().await = None;
            *handle.worktree_cwd.lock().await = None;
        }
    }

    /// Rewind lanes are private to a single claim and will never be reused.
    pub(super) async fn forget_rewind(&self, id: &str) {
        self.0.lock().await.remove(id);
    }

    pub(super) async fn bound_task(&self, id: &str) -> Option<TaskRecord> {
        let handle = { self.0.lock().await.get(id).cloned() };
        match handle {
            Some(handle) => handle.task.lock().await.clone(),
            None => None,
        }
    }

    pub(super) async fn bound_worktree_cwd(&self, id: &str) -> Option<String> {
        let handle = { self.0.lock().await.get(id).cloned() };
        match handle {
            Some(handle) => handle.worktree_cwd.lock().await.clone(),
            None => None,
        }
    }
}

#[derive(Default)]
pub(super) struct RuntimeSession {
    deployment_key: Option<String>,
    agent_id: Option<String>,
    upstream: Option<String>,
    cwd: Option<String>,
    prompted: bool,
}

impl RuntimeSession {
    pub(super) async fn connect(
        &mut self,
        state: &AppState,
        agent: &cuemesh_manifest::AgentManifest,
        session: &str,
        entry: &cuemesh_manifest::Entrypoint,
    ) -> Result<String, ServerError> {
        let bound = state.runtime_sessions.bound_task(session).await;
        let mut deployment_key = state
            .deployment
            .as_ref()
            .map(|_| deployment::session_key(bound.as_ref()))
            .transpose()?;
        // Disable followed by re-enable may leave the exact same catalog and
        // policy. An old proxy must stay dead and the next turn needs a new
        // session. In-memory revisions belong to this process, not the ledger.
        if !agent.mcp_servers.items.is_empty() {
            let mut revisions = Vec::new();
            for binding in &agent.mcp_servers.items {
                let id = &binding.reference;
                revisions.push((id, state.mcp_apps.revision(&agent.id, id).await));
            }
            deployment_key = Some(digest(&json!([deployment_key, revisions])));
        }
        let bound_cwd = state.runtime_sessions.bound_worktree_cwd(session).await;
        if let Some(task) = bound
            .as_ref()
            .filter(|task| task.source == foreground::SOURCE)
        {
            deployment_key = Some(digest(&json!([
                deployment_key,
                task.id,
                task.lease_generation
            ])));
        }
        let cwd = state
            .task_cwd(bound.as_ref(), bound_cwd.as_deref(), entry)
            .await?
            .or_else(|| {
                managed_stdio(entry)
                    .then(|| std::env::current_dir().ok()?.to_str().map(str::to_owned))
                    .flatten()
            });
        if let Some(upstream) = &self.upstream {
            if self.agent_id.as_deref() == Some(agent.id.as_str())
                && self.cwd == cwd
                && self.deployment_key == deployment_key
            {
                return Ok(upstream.clone());
            }
            // A prior turn on this session ran on a different agent (e.g. after
            // runtime fallback) or working directory (e.g. options probe or a
            // non-worktree turn before a task worktree). Close the previous
            // process under its owning ID and reset `prompted` so the new
            // runtime replays history in the target cwd.
            let previous_agent = self.agent_id.clone().unwrap_or_else(|| agent.id.clone());
            self.disconnect(state, &previous_agent, session).await;
        }
        let response = acp_request_inner(
            state,
            &agent.id,
            AcpRequest {
                method: "session/new".into(),
                params: json!({"cwd":cwd,"mcpServers":[]}),
                id: json!("cuemesh-new"),
                timeout_ms: Some(30_000),
            },
            None,
            Some(session),
            None,
        )
        .await?;
        if runtime_discovery::is_acp_auth_error(&response) {
            return Err(ServerError::Unauthorized);
        }
        let upstream = response["result"]["sessionId"]
            .as_str()
            .ok_or_else(|| {
                ServerError::InvalidRequest("ACP runtime could not open the session".into())
            })?
            .to_owned();
        self.agent_id = Some(agent.id.clone());
        self.deployment_key = deployment_key;
        self.upstream = Some(upstream.clone());
        self.cwd = cwd;
        if managed_stdio(entry) {
            let replay = async {
                let process = process(state, &agent.id, session, &upstream).await?;
                let mut process = process.lock().await;
                let confirmation = state.runtime_options.confirmation(agent, entry);
                let (_, saved) = saved_options(state, session, &agent.id).await?;
                for option in saved {
                    if option.config_id == "mode"
                        && runtime_policy::PolicyProvider::for_agent(agent).managed_acp()
                    {
                        continue;
                    }
                    validate_option(&process.config_options, &option)?;
                    apply_option(&mut process, &upstream, &option, confirmation.as_ref()).await?;
                }
                Ok::<(), ServerError>(())
            }
            .await;
            if let Err(error) = replay {
                self.disconnect(state, &agent.id, session).await;
                return Err(error);
            }
        }
        Ok(upstream)
    }

    pub(super) fn first_prompt(&self) -> bool {
        !self.prompted
    }

    pub(super) fn prompt_succeeded(&mut self) {
        self.prompted = true;
    }

    pub(super) async fn disconnect(&mut self, state: &AppState, agent: &str, session: &str) {
        self.prompted = false;
        self.deployment_key = None;
        self.cwd = None;
        let owner = self.agent_id.take();
        let owner_agent = owner.as_deref().unwrap_or(agent);
        if let Some(upstream) = self.upstream.take() {
            let key = acp_session_key(owner_agent, &upstream, Some(session));
            state.bot_sessions.close(&key).await;
            let process = state.acp_sessions.lock().await.remove(&key);
            if let Ok(mut caps) = state.acp_agent_capabilities.write() {
                caps.remove(&key);
            }
            if let Some(process) = process {
                process.lock().await.terminate().await;
            }
        }
        // A failed or cancelled prompt may have stopped before `session/new`
        // registered the upstream id; terminate any spawned process for this lane.
        let stale: Vec<_> = {
            let mut sessions = state.acp_sessions.lock().await;
            let keys: Vec<_> = sessions
                .keys()
                .filter(|(_, scope, _)| scope.as_deref() == Some(session))
                .cloned()
                .collect();
            keys.into_iter()
                .filter_map(|key| sessions.remove(&key))
                .collect()
        };
        for process in stale {
            process.lock().await.terminate().await;
        }
    }
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct SetAcpOption {
    pub(super) config_id: String,
    pub(super) value: String,
}

pub(super) fn managed_stdio(entry: &cuemesh_manifest::Entrypoint) -> bool {
    entry
        .command
        .as_ref()
        .is_some_and(|command| !command.is_empty())
        && entry.endpoint.is_none()
        && !is_claude_cli(entry)
        && !codex_app_server::matches(entry)
        && !pi_rpc::matches(entry)
}

#[derive(Deserialize)]
pub(super) struct OptionsQuery {
    #[serde(default)]
    refresh: bool,
}

pub(super) async fn get_options(
    accounts::ScopedState(state): accounts::ScopedState,
    Path(id): Path<String>,
    Query(query): Query<OptionsQuery>,
) -> Result<Json<Value>, ServerError> {
    Ok(Json(options(&state, &id, None, query.refresh).await?))
}

pub(super) async fn set_option(
    accounts::ScopedState(state): accounts::ScopedState,
    Path(id): Path<String>,
    Json(option): Json<SetAcpOption>,
) -> Result<Json<Value>, ServerError> {
    conversations::identifier(&option.config_id, "configId")?;
    conversations::identifier(&option.value, "option value")?;
    Ok(Json(options(&state, &id, Some(option), false).await?))
}

async fn options(
    state: &AppState,
    id: &str,
    update: Option<SetAcpOption>,
    refresh: bool,
) -> Result<Value, ServerError> {
    let session = ensure_session(state, id).await?;
    let directory = custom_agents::for_agent(state, &session.agent_id).await?;
    let agent = directory.agent(&session.agent_id)?;
    state.require_runtime(
        agent,
        if update.is_some() {
            Operation::Change
        } else {
            Operation::Read
        },
    )?;
    if session.status != "open" {
        return Err(ServerError::InvalidRequest("Session is closed".into()));
    }
    let handle = state.runtime_sessions.get(id).await;
    let mut runtime = if let Ok(runtime) = handle.session.try_lock() {
        runtime
    } else if update.is_none() && !refresh {
        if let Some(options) = handle.last_options.lock().await.clone() {
            return Ok(options);
        }
        handle.session.lock().await
    } else {
        return Err(ServerError::InvalidRequest(
            "Session runtime is busy".into(),
        ));
    };
    if let Some(entry) = agent.entrypoints.get("acp") {
        if let Some(adapter) = state.runtime_options.resolve(agent, entry) {
            if refresh {
                state.require_runtime(agent, Operation::Change)?;
                state.require_provider(agent, Operation::Read)?;
                if !state.pending_run_approvals.for_session(id).await.is_empty()
                    || handle.task.lock().await.is_some()
                {
                    return Err(ServerError::Conflict("Session runtime is busy".into()));
                }
                if codex_app_server::matches(entry) {
                    codex_app_server::preview_models(state, entry, true).await?;
                } else if managed_stdio(entry) {
                    // ACP provides a complete model list at session/new. Only
                    // an explicit idle refresh may replace the upstream process.
                    // The CueMesh session, messages and saved choices stay intact.
                    *handle.last_options.lock().await = None;
                    runtime.disconnect(state, &agent.id, id).await;
                }
            }
            let options = adapter
                .options(runtime_options::Context {
                    state,
                    agent,
                    session: id,
                    entry,
                    runtime: &mut runtime,
                    update,
                })
                .await?;
            *handle.last_options.lock().await = Some(options.clone());
            return Ok(options);
        }
    }
    if update.is_some() {
        return Err(ServerError::InvalidRequest(
            "Runtime does not expose managed session options".into(),
        ));
    }
    Ok(json!({"configOptions":[]}))
}

pub(super) async fn stdio_options(
    context: runtime_options::Context<'_>,
) -> Result<Value, ServerError> {
    let runtime_options::Context {
        state,
        agent,
        session: id,
        entry,
        runtime,
        update,
    } = context;
    let upstream = runtime.connect(state, agent, id, entry).await?;
    let process = process(state, &agent.id, id, &upstream).await?;
    let mut process = process.lock().await;
    let confirmation = state.runtime_options.confirmation(agent, entry);
    if let Some(option) = update {
        let provider = runtime_policy::PolicyProvider::for_agent(agent);
        if provider.managed_acp()
            && (option.config_id == "mode"
                || process
                    .config_options
                    .iter()
                    .any(|row| row["id"] == option.config_id && row["category"] == "mode"))
        {
            return Err(ServerError::Conflict(
                "Use the session permission policy to change this mode".into(),
            ));
        }
        validate_option(&process.config_options, &option)?;
        let updated = async {
            let (revision, mut saved) = saved_options(state, id, &agent.id).await?;
            apply_option(&mut process, &upstream, &option, confirmation.as_ref()).await?;
            saved.retain(|previous| previous.config_id != option.config_id);
            // Replay mode and model before their dependent options.
            saved.push(option);
            saved.sort_by_key(|item| match item.config_id.as_str() {
                "mode" => 0,
                "model" => 1,
                _ => 2,
            });
            saved.retain(|item| confirmation.selected(&process.config_options, item));
            state
                .store
                .merge_settings(
                    &agent_settings_key(id, &agent.id),
                    revision,
                    json!({"options":saved}),
                )
                .await?;
            Ok::<(), ServerError>(())
        }
        .await;
        if let Err(error) = updated {
            drop(process);
            runtime.disconnect(state, &agent.id, id).await;
            return Err(error);
        }
    }
    let selectable: Vec<_> = process
        .config_options
        .iter()
        .filter(|item| item["type"] == "select")
        .collect();
    let options = json!({"configOptions":selectable});
    Ok(options)
}

async fn process(
    state: &AppState,
    agent: &str,
    session: &str,
    upstream: &str,
) -> Result<Arc<Mutex<AcpProcess>>, ServerError> {
    state
        .acp_sessions
        .lock()
        .await
        .get(&acp_session_key(agent, upstream, Some(session)))
        .cloned()
        .ok_or_else(|| ServerError::InvalidRequest("ACP session is not connected".into()))
}

fn validate_option(options: &[Value], option: &SetAcpOption) -> Result<(), ServerError> {
    let advertised = options
        .iter()
        .find(|item| item["id"] == option.config_id && item["type"] == "select")
        .and_then(|item| item["options"].as_array());
    let contains = |item: &Value| item["value"] == option.value;
    if !advertised.is_some_and(|items| {
        items.iter().any(|item| {
            contains(item)
                || item["options"]
                    .as_array()
                    .is_some_and(|group| group.iter().any(contains))
        })
    }) {
        return Err(ServerError::InvalidRequest(
            "ACP runtime did not advertise this option value".into(),
        ));
    }
    Ok(())
}

async fn apply_option(
    process: &mut AcpProcess,
    upstream: &str,
    option: &SetAcpOption,
    confirmation: &dyn OptionConfirmation,
) -> Result<(), ServerError> {
    let id = Uuid::new_v4().to_string();
    let (used_legacy, request) = if option.config_id == "model" && process.legacy_model_option {
        (
            true,
            json!({
                "jsonrpc": "2.0", "id": id, "method": "session/set_model",
                "params": {"sessionId": upstream, "modelId": option.value}
            }),
        )
    } else if option.config_id == "mode" && process.legacy_mode_option {
        (
            true,
            json!({
                "jsonrpc": "2.0", "id": id, "method": "session/set_mode",
                "params": {"sessionId": upstream, "modeId": option.value}
            }),
        )
    } else {
        (
            false,
            json!({
                "jsonrpc": "2.0", "id": id, "method": "session/set_config_option",
                "params": {"sessionId": upstream, "configId": option.config_id, "value": option.value}
            }),
        )
    };
    let response = acp_send_request(
        process,
        request,
        turn_timeouts::TurnLimits::fixed(Duration::from_millis(15_000)),
        None,
        None,
    )
    .await?;
    let needs_mode_readback = process.managed_acp && option.config_id == "mode";
    if used_legacy
        && !needs_mode_readback
        && response.get("error").is_none()
        && process.option_notification.is_none()
    {
        if let Some(target) = process
            .config_options
            .iter_mut()
            .find(|item| item["id"] == option.config_id)
        {
            target["currentValue"] = Value::String(option.value.clone());
        }
    }
    if !confirmation.confirmed(
        &process.config_options,
        option,
        &response,
        process.option_notification.as_deref(),
    ) {
        return Err(ServerError::InvalidRequest(
            "ACP runtime did not confirm the requested setting".into(),
        ));
    }
    Ok(())
}

fn is_selected(options: &[Value], selection: &SetAcpOption) -> bool {
    options.iter().any(|option| {
        option["id"] == selection.config_id && option["currentValue"] == selection.value
    })
}

pub(super) trait OptionConfirmation: Send + Sync {
    fn selected(&self, options: &[Value], selection: &SetAcpOption) -> bool {
        is_selected(options, selection)
    }

    fn confirmed(
        &self,
        options: &[Value],
        selection: &SetAcpOption,
        reply: &Value,
        _notification: Option<&[Value]>,
    ) -> bool {
        reply.get("error").is_none() && is_selected(options, selection)
    }
}

pub(super) struct ExactConfirmation;
impl OptionConfirmation for ExactConfirmation {}

fn settings_key(id: &str) -> String {
    format!("session:{id}:acp")
}

fn agent_settings_key(id: &str, agent_id: &str) -> String {
    format!("session:{id}:acp:{agent_id}")
}

async fn saved_options(
    state: &AppState,
    id: &str,
    agent_id: &str,
) -> Result<(i64, Vec<SetAcpOption>), ServerError> {
    let (revision, value) = state
        .store
        .settings(&agent_settings_key(id, agent_id))
        .await?;
    if let Some(raw) = value.get("options") {
        let saved: Option<Vec<_>> = serde_json::from_value(raw.clone())?;
        return Ok((revision, saved.unwrap_or_default()));
    }
    // Fall back to the legacy shared key only for the session's original primary runtime.
    if let Some(session) = state.store.get_session(id).await? {
        if session.agent_id == agent_id {
            let (_, legacy) = state.store.settings(&settings_key(id)).await?;
            let saved: Option<Vec<_>> = serde_json::from_value(legacy["options"].clone())?;
            return Ok((revision, saved.unwrap_or_default()));
        }
    }
    Ok((revision, Vec::new()))
}

pub(super) async fn emit_accepted(
    sink: Option<DeltaSink<'_>>,
    options: &[Value],
) -> Result<(), ServerError> {
    let Some(sink) = sink else { return Ok(()) };
    let current = |category: &str| {
        options
            .iter()
            .find(|option| option["category"] == category)
            .and_then(|option| option["currentValue"].as_str())
    };
    let (model, effort) = (current("model"), current("thought_level"));
    if let (Some(session), true) = (
        sink.task.session_id.as_deref(),
        model.is_some() || effort.is_some(),
    ) {
        let receipt = event(
            session,
            "prompt.options.accepted",
            json!({
                "run_id":sink.task.id, "attempt":sink.task.attempts, "provider":"acp", "model":model, "effort":effort
            }),
        );
        if !sink.store.append_prompt_delta(sink.task, &receipt).await? {
            return Err(ServerError::InvalidRequest("run stopped".into()));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use cuemesh_manifest::ManifestSet;
    use cuemesh_persist::SqliteStore;

    #[tokio::test]
    async fn saved_options_are_isolated_per_runtime_with_legacy_primary_fallback() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("team.cuemesh.yaml"),
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata: {name: acp-opts-test}
agents:
  - id: primary
    type: generic
    entrypoints:
      acp:
        command: ["placeholder-primary"]
        protocol: cli
  - id: backup
    type: generic
    entrypoints:
      acp:
        command: ["placeholder-backup"]
        protocol: cli
"#,
        )
        .unwrap();
        let db = Arc::new(SqliteStore::open_memory().unwrap());
        db.migrate().await.unwrap();
        let state = AppState::new(
            Directory::new(ManifestSet::load(dir.path()).unwrap()),
            db,
            "local",
            "127.0.0.1:0",
            None,
        )
        .unwrap();
        let session = open_session_for_agent(&state, "primary").await.unwrap();

        // Seed a legacy shared key owned by the session's original primary runtime.
        let primary_opt = json!([{"configId": "model", "value": "primary-only-model"}]);
        state
            .store
            .merge_settings(
                &settings_key(&session.id),
                0,
                json!({"options": primary_opt}),
            )
            .await
            .unwrap();

        let (_, primary_loaded) = saved_options(&state, &session.id, "primary").await.unwrap();
        assert_eq!(primary_loaded.len(), 1);
        assert_eq!(primary_loaded[0].value, "primary-only-model");

        // Fallback runtime must NOT inherit the primary runtime's options.
        let (backup_rev, backup_loaded) =
            saved_options(&state, &session.id, "backup").await.unwrap();
        assert!(backup_loaded.is_empty());

        // Saving an option for backup must not overwrite primary's saved option.
        state
            .store
            .merge_settings(
                &agent_settings_key(&session.id, "backup"),
                backup_rev,
                json!({"options": [{"configId": "model", "value": "backup-model"}]}),
            )
            .await
            .unwrap();
        let (_, backup_after) = saved_options(&state, &session.id, "backup").await.unwrap();
        assert_eq!(backup_after.len(), 1);
        assert_eq!(backup_after[0].value, "backup-model");
        let (_, primary_after) = saved_options(&state, &session.id, "primary").await.unwrap();
        assert_eq!(primary_after.len(), 1);
        assert_eq!(primary_after[0].value, "primary-only-model");
    }
}
