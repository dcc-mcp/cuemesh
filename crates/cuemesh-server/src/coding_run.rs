//! The run is bound to its caller's agent. Carry the caller's effective
//! restrictions without copying a grant, an approval, or a resume handle.
use super::*;
use cuemesh_persist::coding_thread as ledger;
use runtime_policy::{EffectivePolicyPlan, NormalizedPolicy, PolicyProvider};

#[derive(Serialize, Deserialize)]
pub(super) struct Ceiling {
    origin: String,
    provider: PolicyProvider,
    limits: NormalizedPolicy,
    configured: Option<NormalizedPolicy>,
}

pub(super) async fn inherit(
    state: &AppState,
    parent: &TaskRecord,
    session: &SessionRecord,
) -> Result<(run_options::RunOptions, Ceiling), ServerError> {
    if parent.source == foreground::SOURCE {
        return Err(ServerError::Forbidden);
    }
    let directory = custom_agents::for_agent(state, &session.agent_id).await?;
    let agent = directory.agent(&session.agent_id)?;
    let entry = agent
        .entrypoints
        .get("acp")
        .filter(|entry| {
            agent.enabled != Some(false)
                && !model_api::is_model_api_agent(agent)
                && !entry.extra.contains_key("studio_dcc_agent")
                && supports_worktree(entry)
        })
        .ok_or_else(|| {
            ServerError::InvalidRequest(
                "Coding needs a local runtime with isolated working directory support".into(),
            )
        })?;
    let origin = parent.session_id.as_deref().ok_or(ServerError::Forbidden)?;
    let store = state.store.as_ref();
    let account = &state.account_id;
    let saved = runtime_policy::ensure_session_not_revoked(store, origin, account).await?;
    let provider = PolicyProvider::for_entrypoint(entry);
    let options = parent
        .options_json
        .as_deref()
        .map(serde_json::from_str::<run_options::RunOptions>)
        .transpose()?;
    let mut inherited = run_options::RunOptions::default();
    let mut limits = NormalizedPolicy::default();
    match provider {
        PolicyProvider::CodexAppServer => {
            let plan = runtime_policy::resolve_codex_turn_policy(
                store,
                origin,
                account,
                entry,
                options.as_ref(),
                false,
            )
            .await?;
            limits.sandbox = plan.expected_sandbox;
            limits.approval_policy = plan.expected_approval_policy;
        }
        PolicyProvider::ClaudeCli => {
            let plan = runtime_policy::resolve_claude_turn_policy(
                store,
                origin,
                account,
                entry,
                options.as_ref(),
            )
            .await?;
            limits.permission_mode = Some(
                plan.expected_claude_mode
                    .unwrap_or_else(|| "default".into()),
            );
        }
        PolicyProvider::AntigravityAcp | PolicyProvider::WorkbuddyCode => {
            // Detached work never inherits a local interactive or unrestricted grant.
            let policy = runtime_policy::ensure_session_not_revoked(store, origin, account).await?;
            let configured = policy
                .as_ref()
                .and_then(|record| record.configured.as_ref())
                .and_then(|config| config.permission_mode.as_deref());
            let requested = options.as_ref().and_then(|o| o.permission_mode.as_deref());
            if policy
                .as_ref()
                .is_some_and(|p| p.provider != provider || p.foreground_agent_id.is_some())
                || [configured, requested].into_iter().flatten().any(|value| {
                    !matches!(
                        provider.acp_mode(value),
                        Ok("default" | "plan" | "acceptEdits" | "accept-edits")
                    )
                })
            {
                return Err(ServerError::Forbidden);
            }
            inherited.permission_mode = Some("plan".into());
        }
        PolicyProvider::GenericAcp => {
            inherited.permission_mode = options.and_then(|o| o.permission_mode);
        }
        PolicyProvider::ModelApi => return Err(ServerError::Forbidden),
    }
    Ok((
        inherited,
        Ceiling {
            origin: origin.into(),
            provider,
            limits,
            configured: saved.and_then(|record| record.configured),
        },
    ))
}

pub(crate) fn supports_worktree(entry: &cuemesh_manifest::Entrypoint) -> bool {
    entry.command.as_ref().is_some_and(|cmd| !cmd.is_empty())
        && entry.endpoint.is_none()
        && (session_runtime::managed_stdio(entry)
            || is_claude_cli(entry)
            || codex_app_server::matches(entry))
}

fn ceiling(task: &TaskRecord) -> Result<Ceiling, ServerError> {
    serde_json::from_value(
        task.context.as_ref().ok_or(ServerError::Forbidden)?["coding_policy"].clone(),
    )
    .map_err(|_| ServerError::Forbidden)
}

pub(super) fn check_target(meta: &Value, project: &str) -> Result<(), ServerError> {
    let dir = meta["project_dir"].as_str().map(std::path::Path::new);
    if meta["deleted"] == true
        || meta["archived"] == true
        || meta["is_default_inbox"] == true
        || ["worktree_path", "git_branch", "external_id", "forked_from"]
            .iter()
            .any(|field| !meta[*field].is_null())
        || !dir.is_some_and(|path| {
            path.is_absolute() && worktree_reclaim::same_path(path, std::path::Path::new(project))
        })
    {
        return Err(ServerError::Conflict("Choose an open, empty local target in the same project without a branch, worktree or external binding".into()));
    }
    Ok(())
}

/// A queued run cannot outlive revocation or silently switch runtimes.
pub(crate) async fn check(
    state: &AppState,
    task: &TaskRecord,
    agent: &AgentManifest,
) -> Result<(), ServerError> {
    let bound = ceiling(task)?;
    let origin = runtime_policy::ensure_session_not_revoked(
        state.store.as_ref(),
        &bound.origin,
        &state.account_id,
    )
    .await?;
    if origin.and_then(|p| p.configured) != bound.configured
        || agent.enabled == Some(false)
        || PolicyProvider::for_agent(agent) != bound.provider
        || !agent
            .entrypoints
            .get("acp")
            .is_some_and(|e| supports_worktree(e) && !e.extra.contains_key("studio_dcc_agent"))
    {
        return Err(ServerError::Conflict(
            "Coding runtime or originating policy changed before dispatch".into(),
        ));
    }
    let target = task.session_id.as_deref().ok_or(ServerError::Forbidden)?;
    let session = state
        .store
        .get_session(target)
        .await?
        .ok_or(ServerError::Forbidden)?;
    if session.status != "open" || session.agent_id != task.agent_id {
        return Err(ServerError::Conflict(
            "Coding target is no longer available".into(),
        ));
    }
    let (_, map) = load_session_threads_meta(state).await?;
    check_target(
        &map[target],
        task.execution_dir
            .as_deref()
            .ok_or(ServerError::Forbidden)?,
    )?;
    runtime_policy::ensure_session_not_revoked(state.store.as_ref(), target, &state.account_id)
        .await?;
    Ok(())
}

/// A newly allocated session inherits the original turn's restrictions.
/// A preconfigured target also keeps each of its stricter settings.
pub(crate) fn constrain(
    task: &TaskRecord,
    plan: &mut EffectivePolicyPlan,
) -> Result<(), ServerError> {
    if task.source != ledger::SOURCE {
        return Ok(());
    }
    let bound = ceiling(task)?;
    let limit = |target: &mut Option<String>,
                 explicit: bool,
                 parent: Option<String>,
                 broader: fn(&str, &str) -> bool| {
        if let Some(parent) = parent {
            if !explicit
                || target
                    .as_deref()
                    .is_none_or(|actual| broader(actual, &parent))
            {
                *target = Some(parent);
            }
        }
    };
    limit(
        &mut plan.expected_sandbox,
        plan.explicit_sandbox,
        bound.limits.sandbox,
        runtime_policy::is_broader_codex_sandbox,
    );
    limit(
        &mut plan.expected_approval_policy,
        plan.explicit_approval_policy,
        bound.limits.approval_policy,
        runtime_policy::is_broader_codex_approval,
    );
    limit(
        &mut plan.expected_claude_mode,
        plan.explicit_claude_mode,
        bound.limits.permission_mode,
        runtime_policy::is_broader_claude_mode,
    );
    plan.explicit_sandbox = plan.expected_sandbox.is_some();
    plan.explicit_approval_policy = plan.expected_approval_policy.is_some();
    plan.explicit_claude_mode = plan.expected_claude_mode.is_some();
    Ok(())
}
