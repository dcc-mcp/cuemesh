//! Permission callbacks for CLI stream-json and managed ACP processes.
//! The only reusable evidence is held by the owning, live runtime lane.
use super::*;
use runtime_policy::{PolicyProvider, PolicySyncState};

/// The main desktop composer uses the personal runs endpoint while a
/// separate chat uses the sessions endpoint. Only the serial surface lane
/// can retain an approval. A source label alone is not sufficient.
pub(crate) fn interactive_chat(task: &TaskRecord) -> bool {
    let Some(session) = task.session_id.as_deref().filter(|id| !id.is_empty()) else {
        return false;
    };
    if task.run_after != task.created_at
        || task.kind != "prompt"
        || task.context.as_ref().is_some_and(|context| {
            speech_modality_prompt_notice(context).is_some()
                || matches!(
                    context["kind"].as_str(),
                    Some("channel" | "voice" | "dcc" | "runtime")
                )
                || !context["external_resume"].is_null()
                || !context["fallback_runtime"].is_null()
                || !context["attrs"]["parent_run_id"].is_null()
                || !context["attrs"]["dcc_lock"].is_null()
        })
        || task.options_json.as_deref().is_some_and(|raw| {
            !serde_json::from_str::<run_options::RunOptions>(raw).is_ok_and(|options| {
                options.permission_mode.is_none() && options.execution.is_none()
            })
        })
    {
        return false;
    }
    match task.source.as_str() {
        "web" => task
            .thread_id
            .as_deref()
            .is_none_or(|thread| thread == session),
        "desktop" if session == personal::personal_session_id(&task.agent_id) => {
            let lane = format!("{session}:lane:desktop");
            task.thread_id.as_deref() == Some(lane.as_str())
                && task.context.as_ref().is_some_and(|context| {
                    context["kind"] == "other"
                        && context["app"] == "desktop"
                        && context["origin_source"] == "desktop"
                        && context["attrs"]["lane_id"] == lane
                })
        }
        _ => false,
    }
}

/// A native reply may arrive after a pause or a policy change. Match the
/// committed readback for this exact run at the final write boundary.
pub(crate) struct Binding {
    account: String,
    primary: PolicyProvider,
    provider: PolicyProvider,
    revision: u64,
    mode: String,
}

impl Binding {
    pub(crate) fn new(
        account: &str,
        primary: PolicyProvider,
        provider: PolicyProvider,
        revision: u64,
        mode: &str,
    ) -> Self {
        Self {
            account: account.to_owned(),
            primary,
            provider,
            revision,
            mode: mode.to_owned(),
        }
    }

    pub(crate) async fn current(&self, sink: DeltaSink<'_>) -> bool {
        let Some(session) = sink.task.session_id.as_deref() else {
            return false;
        };
        let Ok(Some(record)) =
            runtime_policy::ensure_session_not_revoked(sink.store, session, &self.account).await
        else {
            return false;
        };
        self.matches(&record, session, &sink.task.id)
    }

    pub(crate) fn matches(
        &self,
        record: &runtime_policy::SessionPolicyRecord,
        session: &str,
        run: &str,
    ) -> bool {
        record.revision == self.revision
            && !record.revoked
            && !record.proven_callable
            && record.session_id == session
            && record.account_id == self.account
            && record.provider == self.primary
            && record.readback_provider() == Some(self.provider)
            && record.sync_state == PolicySyncState::Effective
            && record.foreground_agent_id.is_none()
            && record
                .effective
                .as_ref()
                .and_then(|p| p.permission_mode.as_deref())
                == Some(self.mode.as_str())
            && record
                .last_receipt
                .as_ref()
                .is_some_and(|r| r.run_id.as_deref() == Some(run))
    }
}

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
        if !runtime_policy::local_policy_environment(state) || !interactive_chat(task) {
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
        if self.revision.is_none()
            || self.seen.len() >= 1024
            || !self.seen.insert(item.to_owned())
            || tool_output_preview::redact_value(input, sink.privacy) != *input
            || sink.privacy.complete(&self.directory) != self.directory
        {
            return Ok(false);
        }
        let mut directory = self.directory.as_str();
        for key in ["cwd", "working_directory"] {
            if let Some(value) = input.get(key) {
                let Some(path) = identifier(value) else {
                    return Ok(false);
                };
                if !std::path::Path::new(path).is_absolute()
                    || (directory != self.directory && directory != path)
                {
                    return Ok(false);
                }
                directory = path;
            }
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
            "kind":"command","thread_id":session,"turn_id":sink.task.id,"item_id":item,"cwd":directory,"command":cmd},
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

/// Limit the native adapter to one-use decisions. A session choice can
/// only be minted by the exact-command path above, never by a provider.
pub(crate) fn one_time_request(
    params: &Value,
    privacy: &stream_privacy::Stream<'_>,
) -> Option<Value> {
    let options = params["options"].as_array()?;
    let mut ids = std::collections::HashSet::new();
    let mut safe = Vec::new();
    for item in options {
        let id = identifier(&item["optionId"])?;
        if !ids.insert(id) || id == SESSION_COMMAND_OPTION || privacy.complete(id) != id {
            return None;
        }
        let label = match item["kind"].as_str() {
            Some("allow_once") => "Allow once",
            Some("reject_once") => "Decline",
            _ => continue,
        };
        safe.push(json!({"optionId":id,"kind":item["kind"],"name":label}));
    }
    let title = identifier(&params["toolCall"]["title"])?;
    if safe.is_empty() || tool_output_preview::redact_value(&json!(title), privacy) != title {
        return None;
    }
    Some(json!({"title":title,"options":safe}))
}

/// Do not write tool payloads, file contents, URLs or headers into approval
/// history. Only a non-sensitive, bounded file target is useful to display.
fn tool_review(name: &str, input: &Value, privacy: &stream_privacy::Stream<'_>) -> Value {
    let clean = tool_output_preview::redact_value(input, privacy);
    let target = match name {
        "Bash" | "PowerShell" => command(&clean),
        "Read" | "Write" | "Edit" | "MultiEdit" => identifier(&clean["file_path"]),
        "Glob" | "Grep"
            if !clean
                .as_object()
                .is_some_and(|object| object.contains_key("path")) =>
        {
            identifier(&clean["pattern"]).map(|_| "Current working directory")
        }
        "Glob" | "Grep" | "LS" => identifier(&clean["path"]),
        _ => None,
    }
    .filter(|path| {
        !path.contains("://") && !path.contains("[REDACTED]") && !path.contains("[redacted]")
    });
    let title = if name
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
    {
        format!("Review {}", privacy.complete(name))
    } else {
        "Review tool request".to_owned()
    };
    let mut options = vec![json!({"optionId":"decline","name":"Decline","kind":"reject_once"})];
    let safe = target.is_some() && clean == *input;
    if safe {
        options.insert(
            0,
            json!({"optionId":"accept","name":"Allow once","kind":"allow_once"}),
        );
    }
    json!({"title":if safe {title} else {"Unsafe tool preview — decline only".to_owned()},
        "detail":target.unwrap_or("The action cannot be safely previewed."),"options":options})
}

pub(crate) async fn claude(
    process: &mut AcpProcess,
    response: &Value,
    sink: Option<DeltaSink<'_>>,
    activity: &turn_timeouts::TurnActivity,
    session: Option<&str>,
    binding: Option<&Binding>,
) -> Result<(), ServerError> {
    let id = identifier(&response["request_id"]).ok_or(ServerError::Forbidden)?;
    let request = &response["request"];
    let input = &request["input"];
    let tool = identifier(&request["tool_name"]);
    let item = identifier(&request["tool_use_id"]);
    let valid = binding.is_some()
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
            let question = tool_review(name, input, sink.privacy);
            let result = request_permission(sink, &question, Some(activity), false).await?;
            allow = result.as_ref().is_some_and(|v| v["optionId"] == "accept");
        }
        run_control::wait_for_runtime(sink.store, sink.task).await?;
        if allow {
            allow = match binding {
                Some(binding) => binding.current(sink).await,
                None => false,
            };
        }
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

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn native_options_never_offer_a_persistent_rule_or_duplicate_decision() {
        let privacy = stream_privacy::Stream::default();
        let mut params = json!({"toolCall":{"title":"Read project","rawInput":{"secret":"private"}},
            "options":[{"optionId":"allow","kind":"allow_once"},{"optionId":"forever","kind":"allow_always"},
                {"optionId":"no","kind":"reject_once"}]});
        let safe = one_time_request(&params, &privacy).unwrap();
        assert_eq!(safe["options"].as_array().unwrap().len(), 2);
        assert!(!safe.to_string().contains("forever"));
        assert!(!safe.to_string().contains("private"));
        params["options"][1]["optionId"] = json!("allow");
        assert!(one_time_request(&params, &privacy).is_none());
    }

    #[test]
    fn review_discloses_only_a_safe_file_target() {
        let privacy = stream_privacy::Stream::default();
        for name in ["Glob", "Grep"] {
            let query = tool_review(name, &json!({"pattern":"example"}), &privacy);
            assert_eq!(query["detail"], "Current working directory");
            assert_eq!(query["options"][0]["kind"], "allow_once");
            let invalid = tool_review(name, &json!({"path":null,"pattern":"example"}), &privacy);
            assert_eq!(invalid["options"][0]["kind"], "reject_once");
            assert!(invalid["title"].as_str().unwrap().contains("decline only"));
        }
        let question = tool_review(
            "Write",
            &json!({"file_path":"example.txt","content":"private draft"}),
            &privacy,
        );
        assert_eq!(question["detail"], "example.txt");
        assert!(!question.to_string().contains("private draft"));
        assert_eq!(question["options"][0]["kind"], "allow_once");
        for name in ["Read", "PowerShell", "Bash", "WebFetch"] {
            let question = tool_review(
                name,
                &json!({"file_path":"example.txt","nested":[{"api_key":"private draft"}]}),
                &privacy,
            );
            assert!(!question.to_string().contains("private draft"));
            assert_eq!(question["options"].as_array().unwrap().len(), 1);
            assert_eq!(question["options"][0]["kind"], "reject_once");
        }
    }
}
