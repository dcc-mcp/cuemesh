//! Request, confirm and record native ACP modes on the very process that
//! receives the prompt. Saved choices and display previews alone are insufficient.
use super::*;
use runtime_policy::{NormalizedPolicy, PolicyProvider, PolicySyncState};

pub(crate) struct Verified {
    provider: PolicyProvider,
    session: String,
    revision: Option<u64>,
    mode: String,
    direct: bool,
    turn_override: bool,
}

fn mismatch() -> ServerError {
    ServerError::Conflict("The runtime did not confirm this session's permission mode".into())
}

fn native_mode<'a>(options: &'a [Value], requested: &str) -> Result<&'a str, ServerError> {
    let mut rows = options
        .iter()
        .filter(|row| row["id"] == "mode" || row["category"] == "mode");
    let row = rows.next().ok_or_else(mismatch)?;
    if rows.next().is_some()
        || row["id"] != "mode"
        || (!row["category"].is_null() && row["category"] != "mode")
        || row["type"] != "select"
    {
        return Err(mismatch());
    }
    let choices = row["options"].as_array().ok_or_else(mismatch)?;
    let current = row["currentValue"].as_str().ok_or_else(mismatch)?;
    let advertised = |value: &str| {
        choices
            .iter()
            .filter(|item| {
                item["value"] == value && item["disabled"] != true && item["available"] != false
            })
            .count()
            == 1
    };
    if !advertised(current)
        || !advertised(requested)
        || (current != requested && row["readOnly"] == true)
    {
        return Err(mismatch());
    }
    Ok(current)
}

impl Verified {
    async fn reject(&self, state: &AppState, task: &TaskRecord) -> ServerError {
        let _ = runtime_policy::record_policy_failure(
            state.store.as_ref(),
            &self.session,
            &state.account_id,
            self.provider,
            self.revision,
            Some(&task.id),
            PolicySyncState::Rejected,
            "ACP did not confirm the requested permission mode",
            None,
        )
        .await;
        mismatch()
    }

    fn launch_only(&self) -> bool {
        self.direct && self.provider == PolicyProvider::AntigravityAcp
    }

    async fn record(
        &mut self,
        state: &AppState,
        task: &TaskRecord,
        complete: bool,
    ) -> Result<(), ServerError> {
        // Antigravity has a launch flag for full access and no corresponding
        // mode in its native catalog. Do not invent a mode readback.
        if self.launch_only() {
            return Ok(());
        }
        let saved = runtime_policy::record_native_readback(
            state.store.as_ref(),
            &self.session,
            &state.account_id,
            self.provider,
            self.revision,
            Some(&task.id),
            NormalizedPolicy {
                permission_mode: Some(self.mode.clone()),
                ..Default::default()
            },
            complete,
            !self.turn_override,
        )
        .await?
        .ok_or_else(mismatch)?;
        self.revision = Some(saved.revision);
        Ok(())
    }

    pub(crate) async fn dispatch(
        &self,
        state: &AppState,
        task: &TaskRecord,
    ) -> Result<(), ServerError> {
        let policy = runtime_policy::ensure_session_not_revoked(
            state.store.as_ref(),
            &self.session,
            &state.account_id,
        )
        .await?;
        if self.revision != policy.as_ref().map(|record| record.revision)
            || task.session_id.as_ref() != Some(&self.session)
        {
            return Err(mismatch());
        }
        if self.direct {
            foreground::acp(
                state,
                task,
                self.provider,
                self.revision.ok_or_else(mismatch)?,
                true,
            )
            .await?;
        }
        Ok(())
    }

    pub(crate) async fn finish(
        &mut self,
        state: &AppState,
        task: &TaskRecord,
        process: &AcpProcess,
    ) -> Result<(), ServerError> {
        if !self.launch_only()
            && native_mode(&process.config_options, &self.mode).ok() != Some(self.mode.as_str())
        {
            return Err(self.reject(state, task).await);
        }
        self.record(state, task, true).await?;
        if let (Some(memory), Some(revision)) = (&process.permissions, self.revision) {
            memory.finish(revision).await;
        }
        Ok(())
    }
}

pub(crate) async fn prepare(
    state: &AppState,
    agent: &cuemesh_manifest::AgentManifest,
    task: &TaskRecord,
    process: &mut AcpProcess,
    upstream: &str,
) -> Result<Option<Verified>, ServerError> {
    let provider = PolicyProvider::for_agent(agent);
    process.permissions = None;
    process.approval_binding = None;
    if !provider.managed_acp() {
        return Ok(None);
    }
    let session = task.session_id.clone().ok_or_else(mismatch)?;
    let saved = runtime_policy::ensure_session_not_revoked(
        state.store.as_ref(),
        &session,
        &state.account_id,
    )
    .await?;
    if saved
        .as_ref()
        .is_some_and(|record| record.session_id != session)
    {
        return Err(mismatch());
    }
    let revision = saved.as_ref().map(|p| p.revision);
    let configured = saved
        .as_ref()
        .and_then(|p| p.configured.as_ref())
        .and_then(|p| p.permission_mode.as_deref());
    let raw = task
        .options_json
        .as_deref()
        .map(serde_json::from_str::<run_options::RunOptions>)
        .transpose()?;
    let one = raw.as_ref().and_then(|o| o.permission_mode.as_deref());
    if let Some(record) = saved.as_ref().filter(|p| p.provider != provider) {
        let owner = ensure_session(state, &session).await?.agent_id;
        if task.agent_id != agent.id
            || !runtime_fallback::dispatched(task, &owner)
            || !foreground::supports_fallback(record, provider, one)
            || PolicyProvider::for_agent(
                custom_agents::for_agent(state, &owner)
                    .await?
                    .agent(&owner)?,
            ) != record.provider
        {
            return Err(mismatch());
        }
    }
    let direct = task.source == foreground::SOURCE;
    if direct {
        if one.is_some()
            || configured != Some("fullAccess")
            || process.foreground_run.as_deref() != Some(task.id.as_str())
        {
            return Err(ServerError::Forbidden);
        }
        foreground::acp(state, task, provider, revision.ok_or_else(mismatch)?, false).await?;
    } else if process.foreground_run.is_some()
        || saved
            .as_ref()
            .is_some_and(|p| p.foreground_agent_id.is_some())
    {
        return Err(ServerError::Forbidden);
    }
    // Standalone ACP also needs a verified binding for an allow-once reply.
    // Preserve a reported bounded mode instead of overwriting a native plan.
    let requested = match one.or(configured) {
        Some(value) => value,
        None if foreground::protected(state) => "default",
        None => process
            .config_options
            .iter()
            .find(|row| row["id"] == "mode")
            .and_then(|row| row["currentValue"].as_str())
            .ok_or_else(mismatch)?,
    };
    let mode = provider.acp_mode(requested)?;
    if (!direct && !provider.bounded_acp_mode(mode))
        || (one.is_some()
            && configured.is_some_and(|old| !provider.permits_acp_override(old, mode)))
    {
        return Err(ServerError::Forbidden);
    }
    let mut check = Verified {
        provider,
        session,
        revision,
        mode: mode.to_owned(),
        direct,
        turn_override: one.is_some(),
    };
    let verify = async {
        if check.launch_only() {
            return Ok::<(), ServerError>(());
        }
        if native_mode(&process.config_options, mode)? != mode {
            let option = SetAcpOption {
                config_id: "mode".into(),
                value: mode.to_owned(),
            };
            let entry = &agent.entrypoints["acp"];
            let confirmation = state.runtime_options.confirmation(agent, entry);
            apply_option(process, upstream, &option, confirmation.as_ref()).await?;
        }
        if native_mode(&process.config_options, mode)? != mode {
            return Err(mismatch());
        }
        Ok(())
    }
    .await;
    if verify.is_err() {
        return Err(check.reject(state, task).await);
    }
    if !direct {
        check.record(state, task, false).await?;
        process.approval_binding = Some(run_approvals::interactive::Binding::new(
            &state.account_id,
            saved.as_ref().map_or(provider, |record| record.provider),
            provider,
            check.revision.ok_or_else(mismatch)?,
            mode,
        ));
        if mode == "default" && one.is_none() && configured == Some("default") {
            let entry = &agent.entrypoints["acp"];
            let cwd = task.execution_dir.clone().or_else(|| entrypoint_cwd(entry));
            process.permissions = run_approvals::interactive::Turn::begin(
                state,
                task,
                provider,
                cwd.as_deref(),
                json!([upstream, entry, task.options_json]),
                revision,
            )
            .await;
            if let (Some(memory), Some(rev)) = (&mut process.permissions, check.revision) {
                memory.verified(rev);
            }
        }
    }
    Ok(Some(check))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn native_mode_requires_one_consistent_selector_and_enabled_value() {
        let row = json!({"id":"mode","category":"mode","type":"select","currentValue":"default",
            "options":[{"value":"default"},{"value":"accept-edits"},{"value":"fullAccess","disabled":true}]});
        assert_eq!(
            native_mode(std::slice::from_ref(&row), "accept-edits").unwrap(),
            "default"
        );
        assert!(native_mode(std::slice::from_ref(&row), "acceptEdits").is_err());
        assert!(native_mode(std::slice::from_ref(&row), "fullAccess").is_err());
        assert!(native_mode(&[row.clone(), row], "default").is_err());
    }
}
