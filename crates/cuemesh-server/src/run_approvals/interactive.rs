//! Permission callbacks for CLI stream-json and managed ACP processes.
//! The only reusable evidence is held by the owning, live runtime lane.
use super::*;
use runtime_policy::{PolicyProvider, PolicySyncState};

#[derive(Default)]
pub(crate) struct Memory {
    grant: Option<(String, u64, std::time::Instant)>,
}

pub(crate) struct Turn {
    lane: Arc<session_runtime::Handle>,
    provider: PolicyProvider,
    directory: String,
    contract: String,
    revision: Option<u64>,
    grant: Option<String>,
    seen: std::collections::HashSet<String>,
}

fn identifier(value: &Value) -> Option<&str> {
    value.as_str().filter(|s| {
        !s.is_empty() && s.len() <= 256 && *s == s.trim() && !s.chars().any(char::is_control)
    })
}

fn command(input: &Value) -> Option<&str> {
    let cmd = input["command"].as_str()?;
    (!cmd.is_empty()
        && cmd.trim() == cmd
        && cmd.chars().count() <= 320
        && !cmd.chars().any(char::is_control)
        && redact_secrets(cmd) == cmd)
        .then_some(cmd)
}

impl Turn {
    pub(crate) async fn begin(
        state: &AppState,
        task: &TaskRecord,
        provider: PolicyProvider,
        cwd: Option<&str>,
        config: Value,
        expected: Option<u64>,
    ) -> Option<Self> {
        let session = task.session_id.as_deref()?;
        let lane = state
            .runtime_sessions
            .get(&session_runtime::key(session, task))
            .await;
        let previous = lane.command_memory.lock().await.grant.take();
        if !runtime_policy::local_policy_environment(state)
            || task.source != "web"
            || task.created_at != task.run_after
            || task.context.as_ref().is_some_and(|context| {
                speech_modality_prompt_notice(context).is_some()
                    || matches!(context["kind"].as_str(), Some("channel" | "dcc"))
                    || !context["external_resume"].is_null()
            })
        {
            return None;
        }
        let directory = cwd
            .filter(|cwd| std::path::Path::new(cwd).is_absolute())?
            .to_owned();
        let grant = previous
            .filter(|(_, revision, at)| {
                Some(*revision) == expected && at.elapsed() < Duration::from_secs(300)
            })
            .map(|(key, _, _)| key);
        let contract = digest(&json!([
            session,
            task.agent_id,
            provider,
            directory,
            config
        ]));
        Some(Self {
            lane,
            provider,
            directory,
            contract,
            revision: None,
            grant,
            seen: Default::default(),
        })
    }

    pub(crate) fn verified(&mut self, revision: u64) {
        self.revision = Some(revision);
    }

    pub(crate) async fn finish(&self, revision: u64) {
        if self.revision.and_then(|r| r.checked_add(1)) == Some(revision) {
            if let Some(key) = self.grant.as_ref() {
                self.lane.command_memory.lock().await.grant =
                    Some((key.clone(), revision, std::time::Instant::now()));
            }
        }
    }

    async fn current(&self, sink: DeltaSink<'_>) -> Result<(), ServerError> {
        run_control::wait_for_runtime(sink.store, sink.task).await?;
        let session = sink
            .task
            .session_id
            .as_deref()
            .ok_or(ServerError::Forbidden)?;
        let record = runtime_policy::ensure_session_not_revoked(
            sink.store,
            session,
            accounts::DEFAULT_ACCOUNT_ID,
        )
        .await?
        .ok_or(ServerError::Forbidden)?;
        if Some(record.revision) != self.revision
            || record.provider != self.provider
            || record.sync_state != PolicySyncState::Effective
            || record.foreground_agent_id.is_some()
            || record
                .effective
                .as_ref()
                .and_then(|p| p.permission_mode.as_deref())
                != Some("default")
        {
            return Err(ServerError::Conflict(
                "The session permission changed".into(),
            ));
        }
        Ok(())
    }

    async fn choose(
        &mut self,
        sink: DeltaSink<'_>,
        activity: &turn_timeouts::TurnActivity,
        item: &str,
        tool: &str,
        input: &Value,
        cmd: &str,
    ) -> Result<bool, ServerError> {
        if self.revision.is_none() || self.seen.len() >= 1024 || !self.seen.insert(item.to_owned())
        {
            return Ok(false);
        }
        let eligible = input.as_object().is_some_and(|map| {
            map.keys().all(|k| {
                matches!(
                    k.as_str(),
                    "command"
                        | "description"
                        | "timeout"
                        | "cwd"
                        | "working_directory"
                        | "run_in_background"
                )
            }) && map.get("run_in_background").is_none_or(|v| v == false)
                && ["cwd", "working_directory"]
                    .iter()
                    .all(|k| map.get(*k).is_none_or(|v| v == &self.directory))
        });
        let key = digest(&json!([self.contract, tool, input]));
        let session = sink
            .task
            .session_id
            .as_deref()
            .ok_or(ServerError::Forbidden)?;
        if eligible && self.grant.as_ref() == Some(&key) {
            self.current(sink).await?;
            let ev = event(
                session,
                "prompt.approval.reused",
                json!({"session_id":session,"run_id":sink.task.id,
                "attempt":sink.task.attempts,"item_id":item,"provider":self.provider,"session_scope":SESSION_COMMAND_SCOPE,"option_id":SESSION_COMMAND_OPTION}),
            );
            if !sink.store.append_prompt_delta(sink.task, &ev).await? {
                return Err(ServerError::Forbidden);
            }
            return Ok(true);
        }
        self.grant = None;
        let mut options =
            vec![json!({"optionId":"accept","name":"Allow once","kind":"allow_once"})];
        if eligible {
            options.push(json!({"optionId":SESSION_COMMAND_OPTION,"name":"Allow this command for this session","kind":"allow_always"}));
        }
        options.push(json!({"optionId":"decline","name":"Decline","kind":"reject_once"}));
        let request = json!({"title":"Approve command execution","approval_kind":"command_execution",
            "command_execution":{"session_scope":eligible.then_some(SESSION_COMMAND_SCOPE),"identity_source":"request_params",
            "kind":"command","thread_id":session,"turn_id":sink.task.id,"item_id":item,"cwd":self.directory,"command":cmd},
            "options":options});
        let result = request_permission(sink, &request, Some(activity), true).await?;
        let selected = result.as_ref().and_then(|v| v["optionId"].as_str());
        if !matches!(selected, Some("accept" | SESSION_COMMAND_OPTION)) {
            return Ok(false);
        }
        self.current(sink).await?;
        if eligible && selected == Some(SESSION_COMMAND_OPTION) {
            self.grant = Some(key);
        }
        Ok(true)
    }

    pub(crate) async fn acp(
        &mut self,
        sink: DeltaSink<'_>,
        activity: &turn_timeouts::TurnActivity,
        params: &Value,
    ) -> Result<Option<Value>, ServerError> {
        let call = &params["toolCall"];
        let Some(item) = identifier(&call["toolCallId"]) else {
            return Ok(None);
        };
        let input = &call["rawInput"];
        let Some(cmd) = command(input) else {
            return Ok(None);
        };
        if call["kind"] != "execute" {
            return Ok(None);
        }
        let options = parse_permission_options(params);
        let unique = |kind: &str| {
            let mut choices = options.iter().filter(|o| o.kind.as_deref() == Some(kind));
            let id = choices.next()?.id.clone();
            choices.next().is_none().then_some(id)
        };
        let (Some(yes), Some(no)) = (unique("allow_once"), unique("reject_once")) else {
            return Ok(None);
        };
        if yes == no
            || options
                .iter()
                .any(|o| options.iter().filter(|v| v.id == o.id).count() != 1)
        {
            return Ok(Some(json!({"outcome":"cancelled"})));
        }
        let allowed = self
            .choose(sink, activity, item, "execute", input, cmd)
            .await?;
        Ok(Some(
            json!({"outcome":"selected","optionId":if allowed {yes}else{no}}),
        ))
    }
}

pub(crate) async fn claude(
    process: &mut AcpProcess,
    response: &Value,
    sink: Option<DeltaSink<'_>>,
    activity: &turn_timeouts::TurnActivity,
    session: Option<&str>,
    verified: bool,
) -> Result<(), ServerError> {
    let id = identifier(&response["request_id"]).ok_or(ServerError::Forbidden)?;
    let request = &response["request"];
    let input = &request["input"];
    let tool = identifier(&request["tool_name"]);
    let item = identifier(&request["tool_use_id"]);
    let valid = verified
        && request["subtype"] == "can_use_tool"
        && input.is_object()
        && request["agent_id"].is_null()
        && response["parent_tool_use_id"].is_null()
        && (response["session_id"].is_null() || response["session_id"].as_str() == session);
    let mut allow = false;
    if let (true, Some(sink), Some(name), Some(item)) = (valid, sink, tool, item) {
        if matches!(name, "Bash" | "PowerShell")
            && command(input).is_some()
            && process.permissions.is_some()
        {
            let turn = process.permissions.as_mut().ok_or(ServerError::Forbidden)?;
            allow = turn
                .choose(
                    sink,
                    activity,
                    item,
                    name,
                    input,
                    command(input).ok_or(ServerError::Forbidden)?,
                )
                .await?;
        } else {
            let summary = redact_secrets(&input.to_string());
            let mut options =
                vec![json!({"optionId":"decline","name":"Decline","kind":"reject_once"})];
            if summary.chars().count() <= 320
                && summary == input.to_string()
                && !matches!(name, "Bash" | "PowerShell")
            {
                options.insert(
                    0,
                    json!({"optionId":"accept","name":"Allow once","kind":"allow_once"}),
                );
            }
            let question = json!({"title":format!("Review {}",redact_secrets(name)),"detail":summary.chars().take(320).collect::<String>(),"options":options});
            let result = request_permission(sink, &question, Some(activity), false).await?;
            allow = result.as_ref().is_some_and(|v| v["optionId"] == "accept");
        }
        run_control::wait_for_runtime(sink.store, sink.task).await?;
    }
    let decision = if allow {
        json!({"behavior":"allow","updatedInput":input})
    } else {
        json!({"behavior":"deny","message":"The requested action was declined."})
    };
    let mut line = serde_json::to_vec(&json!({"type":"control_response",
        "response":{"subtype":"success","request_id":id,"response":decision}}))?;
    line.push(b'\n');
    process
        .stdin
        .write_all(&line)
        .await
        .map_err(|_| ServerError::Unavailable("Approval transport closed".into()))?;
    process
        .stdin
        .flush()
        .await
        .map_err(|_| ServerError::Unavailable("Approval transport closed".into()))
}
