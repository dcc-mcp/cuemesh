//! A stored policy describes configuration. Only the owning desktop can
//! attest one live user action, through an in-process request extension.
use super::*;
use cuemesh_core::platform::Principal;
use runtime_policy::{
    EffectivePolicyPlan, NormalizedPolicy, PolicyProvider, PolicySyncState, SessionPolicyRecord,
};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Weak,
};
use tokio::sync::oneshot;

pub(super) const SOURCE: &str = "desktop_foreground";
const CODEX: &str = "codex-app-server";
const FULL: &str = "danger-full-access";
const CLAUDE: &str = "claude-cli";
const CLAUDE_FULL: &str = "bypassPermissions";

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DesktopPolicyScope {
    pub session_id: String,
    pub agent_id: String,
    pub account_id: String,
    pub provider: String,
    pub expected_revision: u64,
}

/// Check the production window, native agent registration and current user
/// gesture again at each boundary. Never accept these facts from HTTP.
pub enum DesktopPolicyAction<'a> {
    Inspect,
    Configure,
    Submit { key: &'a str, content: &'a str },
    Dispatch { key: &'a str, run_id: &'a str },
}

type Verify = dyn Fn(&DesktopPolicyScope, DesktopPolicyAction<'_>) -> bool + Send + Sync;

#[derive(Default)]
pub(super) struct Guard {
    instance_id: String,
    agents: HashMap<String, (String, PolicyProvider)>,
    programs: HashMap<String, Vec<String>>,
    // The pending POST owns the ticket. Recovery, a second process and a
    // dropped request cannot reconstruct it from the task or its source.
    pending: std::sync::Mutex<Weak<Ticket>>,
}

pub struct DesktopForeground(Arc<Guard>);

#[derive(Clone)]
pub(super) struct Proof {
    guard: Weak<Guard>,
    verify: Arc<Verify>,
    used: Arc<AtomicBool>,
}

impl AppState {
    /// Install before cloning state for the router and scheduler. An empty
    /// list installs protection only. Register verified native agents only.
    pub fn with_desktop_foreground_policy(
        self,
        agent_ids: &[&str],
    ) -> Result<(Self, DesktopForeground), ServerError> {
        // Hosts compiled against the original contract opted in to Codex only.
        let entries = agent_ids
            .iter()
            .map(|id| (*id, CODEX, None, None))
            .collect::<Vec<_>>();
        self.register_foreground(&entries)
    }

    /// Register only the exact native provider attested by the embedding host.
    /// A manifest that resolves to a different provider never acquires a grant.
    pub fn with_desktop_foreground_providers(
        self,
        entries: &[(&str, &str, &std::path::Path)],
    ) -> Result<(Self, DesktopForeground), ServerError> {
        let entries = entries
            .iter()
            .map(|&(id, provider, program)| (id, provider, Some(program), None))
            .collect::<Vec<_>>();
        self.register_foreground(&entries)
    }

    /// Register a host-verified native binary and, for WorkBuddy Code only,
    /// its independently pinned CLI entry file. No caller arguments are accepted.
    pub fn with_desktop_foreground_launchers(
        self,
        entries: &[(&str, &str, &std::path::Path, Option<&std::path::Path>)],
    ) -> Result<(Self, DesktopForeground), ServerError> {
        let entries = entries
            .iter()
            .map(|&(id, provider, program, script)| (id, provider, Some(program), script))
            .collect::<Vec<_>>();
        self.register_foreground(&entries)
    }

    fn register_foreground(
        mut self,
        entries: &[(
            &str,
            &str,
            Option<&std::path::Path>,
            Option<&std::path::Path>,
        )],
    ) -> Result<(Self, DesktopForeground), ServerError> {
        let mut guard = Guard {
            instance_id: self.instance_id.clone(),
            ..Guard::default()
        };
        for &(id, protocol, program, script) in entries {
            let agent = self.directory.agent(id)?;
            let provider = PolicyProvider::for_agent(agent);
            if provider.as_str() != protocol || full_mode(provider).is_none() {
                continue;
            }
            if script.is_some() && (provider != PolicyProvider::WorkbuddyCode || program.is_none())
            {
                return Err(denied());
            }
            let mut launch = Vec::new();
            for path in program.into_iter().chain(script) {
                if !path.is_absolute()
                    || !path.is_file()
                    || path
                        .components()
                        .any(|part| part == std::path::Component::ParentDir)
                {
                    return Err(denied());
                }
                launch.push(path.to_str().ok_or_else(denied)?.to_owned());
            }
            if !launch.is_empty() {
                guard.programs.insert(id.to_owned(), launch);
            }
            if guard
                .agents
                .insert(id.to_owned(), (digest(&json!(agent)), provider))
                .is_some()
            {
                return Err(denied());
            }
        }
        let guard = Arc::new(guard);
        self.desktop_foreground = Some(guard.clone());
        Ok((self, DesktopForeground(guard)))
    }
}

impl DesktopForeground {
    /// Attach only to a single authenticated in-process production request.
    /// The host must reject QA, remote, synthetic and automated callers.
    /// Do not install this on a listener or generic proxy.
    pub fn bind<B>(
        &self,
        request: &mut Request<B>,
        verify: impl Fn(&DesktopPolicyScope, DesktopPolicyAction<'_>) -> bool + Send + Sync + 'static,
    ) {
        request.extensions_mut().insert(Proof {
            guard: Arc::downgrade(&self.0),
            verify: Arc::new(verify),
            used: Arc::new(AtomicBool::new(false)),
        });
    }
}

pub(super) fn reject<'de, D: serde::Deserializer<'de>>(_: D) -> Result<(), D::Error> {
    Err(serde::de::Error::custom(
        "full_access requires an authenticated direct turn",
    ))
}

pub(super) fn protected(state: &AppState) -> bool {
    // Desktop-owned sidecars must also deny inherited privileges. Only
    // Proof::private accepts the embedding process itself as the issuer.
    state.desktop_foreground.is_some() || state.owner_pid.is_some() || state.dcc_buddy.is_some()
}

fn denied() -> ServerError {
    ServerError::Conflict("A current, directly confirmed desktop turn is required".into())
}

fn bounded_mode(mode: &str) -> bool {
    matches!(
        mode.trim(),
        "read-only" | "workspace-write" | "default" | "approval" | "acceptEdits" | "plan"
    )
}

/// True only when a provider-enforced bounded sandbox (`read-only` or
/// `workspace-write`) is explicitly paired with `approval_policy: "never"`
/// (no escalation out of sandbox, never equivalent to `danger-full-access`).
pub(super) fn is_scoped_non_interactive(policy: &NormalizedPolicy) -> bool {
    let bounded_sandbox = matches!(
        policy
            .sandbox
            .as_deref()
            .map(runtime_policy::validate_codex_sandbox),
        Some(Ok("read-only" | "workspace-write"))
    );
    let never_approval = matches!(
        policy
            .approval_policy
            .as_deref()
            .map(runtime_policy::validate_codex_approval_policy),
        Some(Ok("never"))
    );
    let bounded_perm = policy.permission_mode.as_deref().is_none_or(bounded_mode);
    bounded_sandbox && never_approval && bounded_perm
}

pub(super) fn bounded(policy: &NormalizedPolicy) -> bool {
    if is_scoped_non_interactive(policy) {
        return true;
    }
    policy.permission_mode.as_deref().is_none_or(bounded_mode)
        && policy.sandbox.as_deref().is_none_or(|s| {
            matches!(
                runtime_policy::validate_codex_sandbox(s),
                Ok("read-only" | "workspace-write")
            )
        })
        && policy.approval_policy.as_deref().is_none_or(|p| {
            matches!(
                runtime_policy::validate_codex_approval_policy(p),
                Ok("on-request" | "on-failure" | "untrusted")
            )
        })
}

fn bounded_for(provider: PolicyProvider, policy: &NormalizedPolicy) -> bool {
    if !provider.managed_acp() {
        return bounded(policy);
    }
    policy.sandbox.is_none()
        && policy.approval_policy.is_none()
        && policy
            .permission_mode
            .as_deref()
            .is_some_and(|value| provider.bounded_acp_mode(value))
}

pub(super) fn requires_confirmation(
    provider: PolicyProvider,
    desired: &NormalizedPolicy,
    configured: &NormalizedPolicy,
) -> bool {
    !bounded_for(provider, desired) || !bounded_for(provider, configured)
}

pub(super) fn full_mode(provider: PolicyProvider) -> Option<&'static str> {
    match provider {
        PolicyProvider::CodexAppServer => Some(FULL),
        PolicyProvider::ClaudeCli => Some(CLAUDE_FULL),
        PolicyProvider::WorkbuddyCode | PolicyProvider::AntigravityAcp => Some("fullAccess"),
        _ => None,
    }
}

fn exact_full_values(record: &SessionPolicyRecord) -> bool {
    let Some(permission) = full_mode(record.provider) else {
        return false;
    };
    let mode = NormalizedPolicy {
        permission_mode: Some(permission.into()),
        ..Default::default()
    };
    let config = if record.provider == PolicyProvider::CodexAppServer {
        NormalizedPolicy {
            sandbox: Some(FULL.into()),
            approval_policy: Some("never".into()),
            ..mode.clone()
        }
    } else {
        mode.clone()
    };
    record.revision > 0
        && !record.revoked
        && record.desired.as_ref() == Some(&mode)
        && record.configured.as_ref() == Some(&config)
}

fn exact_full(record: &SessionPolicyRecord) -> bool {
    let Some(config) = record.configured.as_ref() else {
        return false;
    };
    exact_full_values(record)
        && record.last_error.is_none()
        && match record.sync_state {
            PolicySyncState::Configured => record.effective.is_none() && !record.proven_callable,
            PolicySyncState::Effective => {
                record.proven_callable
                    && record.effective.as_ref().is_some_and(|p| {
                        p.permission_mode == config.permission_mode
                            && p.sandbox == config.sandbox
                            && p.approval_policy == config.approval_policy
                    })
            }
            _ => false,
        }
}

fn bounded_entry(agent: &AgentManifest) -> bool {
    let Some(entry) = agent.entrypoints.get("acp") else {
        return true;
    };
    let field = |key: &str, valid: fn(&str) -> bool| {
        entry
            .extra
            .get(key)
            .is_none_or(|v| v.as_str().is_some_and(valid))
    };
    let provider = PolicyProvider::for_agent(agent);
    let permitted = if provider.managed_acp() {
        entry.extra.get("permission_mode").is_none_or(|v| {
            v.as_str()
                .is_some_and(|mode| provider.bounded_acp_mode(mode))
        })
    } else {
        field("permission_mode", bounded_mode)
    };
    permitted
        && field("sandbox", |s| {
            matches!(
                runtime_policy::validate_codex_sandbox(s),
                Ok("read-only" | "workspace-write")
            )
        })
        && field("approval_policy", |s| {
            matches!(
                runtime_policy::validate_codex_approval_policy(s),
                Ok("untrusted" | "on-request" | "on-failure")
            )
        })
}

fn check_override(
    provider: PolicyProvider,
    configured: &NormalizedPolicy,
    mode: &str,
) -> Result<(), ServerError> {
    let broader = match provider {
        PolicyProvider::CodexAppServer => {
            let (sandbox, approval) = runtime_policy::map_codex_permission_mode(mode)?;
            configured
                .sandbox
                .as_deref()
                .is_some_and(|base| runtime_policy::is_broader_codex_sandbox(sandbox, base))
                || configured
                    .approval_policy
                    .as_deref()
                    .is_some_and(|base| runtime_policy::is_broader_codex_approval(approval, base))
        }
        PolicyProvider::ClaudeCli => {
            let actual = runtime_policy::validate_claude_permission_mode(mode)?;
            configured
                .permission_mode
                .as_deref()
                .is_some_and(|base| runtime_policy::is_broader_claude_mode(actual, base))
        }
        provider if provider.managed_acp() => !configured
            .permission_mode
            .as_deref()
            .is_some_and(|base| provider.permits_acp_override(base, mode)),
        _ => true,
    };
    if broader {
        return Err(denied());
    }
    Ok(())
}

fn adapt_configured(target: PolicyProvider, configured: &NormalizedPolicy) -> NormalizedPolicy {
    match target {
        PolicyProvider::CodexAppServer => {
            let mapped = configured
                .permission_mode
                .as_deref()
                .and_then(|m| runtime_policy::map_codex_permission_mode(m).ok());
            NormalizedPolicy {
                sandbox: configured
                    .sandbox
                    .clone()
                    .or_else(|| mapped.map(|(s, _)| s.to_owned())),
                approval_policy: configured
                    .approval_policy
                    .clone()
                    .or_else(|| mapped.map(|(_, a)| a.to_owned())),
                ..configured.clone()
            }
        }
        PolicyProvider::ClaudeCli => NormalizedPolicy {
            permission_mode: configured
                .permission_mode
                .as_deref()
                .or(configured.sandbox.as_deref())
                .and_then(|m| runtime_policy::validate_claude_permission_mode(m).ok())
                .map(str::to_owned),
            ..configured.clone()
        },
        _ => configured.clone(),
    }
}

/// A sandbox, automatic approvals and editing modes are not portable
/// capabilities. Only a bounded read-only plan is shared across dialects.
pub(super) fn supports_fallback(
    saved: &SessionPolicyRecord,
    destination: PolicyProvider,
    requested: Option<&str>,
) -> bool {
    if saved.foreground_agent_id.is_some()
        || saved.revoked
        || saved.sync_state == PolicySyncState::Revoked
    {
        return false;
    }
    if saved.provider == destination
        || (!saved.provider.managed_acp() && !destination.managed_acp())
    {
        return true;
    }
    let Some(configured) = saved.configured.as_ref() else {
        return false;
    };
    let known = |p: PolicyProvider| {
        p.managed_acp()
            || matches!(
                p,
                PolicyProvider::CodexAppServer | PolicyProvider::ClaudeCli
            )
    };
    known(saved.provider)
        && known(destination)
        && requested.is_none_or(|value| matches!(value, "read-only" | "plan"))
        && matches!(
            configured
                .permission_mode
                .as_deref()
                .or(configured.sandbox.as_deref()),
            Some("read-only" | "plan")
        )
        && configured
            .sandbox
            .as_deref()
            .is_none_or(|s| s == "read-only")
        && configured
            .approval_policy
            .as_deref()
            .is_none_or(|s| s == "on-request")
        && [
            saved.configured.as_ref(),
            saved.desired.as_ref(),
            saved.effective.as_ref(),
        ]
        .into_iter()
        .flatten()
        .all(|value| bounded_for(saved.provider, value))
}

/// Common admission and worker gate, including old tasks with no receipt.
pub(super) async fn ordinary(
    state: &AppState,
    id: &str,
    agent: &AgentManifest,
    options: Option<&str>,
    fallback: bool,
) -> Result<(), ServerError> {
    let (_, saved) = runtime_policy::load_record(state.store.as_ref(), id).await?;
    if saved
        .as_ref()
        .is_some_and(|p| p.foreground_agent_id.is_some())
    {
        return Err(denied());
    }
    if !protected(state) {
        return Ok(());
    }
    let options = options
        .map(serde_json::from_str::<run_options::RunOptions>)
        .transpose()?;
    let mode = options.as_ref().and_then(|o| o.permission_mode.as_deref());
    let agent_provider = PolicyProvider::for_agent(agent);
    if !mode.is_none_or(|value| {
        if agent_provider.managed_acp() {
            agent_provider.bounded_acp_mode(value)
        } else {
            bounded_mode(value)
        }
    }) || !bounded_entry(agent)
    {
        return Err(denied());
    }
    if let Some(p) = saved {
        if p.session_id != id
            || p.account_id != state.account_id
            || (p.provider != agent_provider
                && (!fallback || !supports_fallback(&p, agent_provider, mode)))
            || !p
                .configured
                .as_ref()
                .is_none_or(|v| bounded_for(p.provider, v))
            || !p
                .desired
                .as_ref()
                .is_none_or(|v| bounded_for(p.provider, v))
            || !p
                .effective
                .as_ref()
                .is_none_or(|v| bounded_for(p.provider, v))
        {
            return Err(denied());
        }
        if let (Some(configured), Some(mode)) = (p.configured.as_ref(), mode) {
            if p.provider == agent_provider {
                check_override(p.provider, configured, mode)?;
            } else {
                let adapted = adapt_configured(agent_provider, configured);
                check_override(agent_provider, &adapted, mode)?;
            }
        }
    }
    Ok(())
}

pub(super) fn bounded_plan(plan: &EffectivePolicyPlan) -> Result<(), ServerError> {
    if !bounded(&NormalizedPolicy {
        permission_mode: plan.expected_claude_mode.clone(),
        sandbox: plan.expected_sandbox.clone(),
        approval_policy: plan.expected_approval_policy.clone(),
        ..Default::default()
    }) {
        return Err(denied());
    }
    Ok(())
}

fn idle(snapshot: &Value, scope: &DesktopPolicyScope, running: Option<&str>) -> bool {
    snapshot["session"]["id"] == scope.session_id
        && snapshot["session"]["agent_id"] == scope.agent_id
        && snapshot["session"]["status"] == "open"
        && snapshot["needs_reconciliation"] == false
        && ["active_tasks", "pending_approval_ids", "unresolved_run_ids"]
            .iter()
            .all(|&k| snapshot["truncated"][k] == false)
        && snapshot["pending_approval_ids"] == json!([])
        && snapshot["unresolved_run_ids"] == json!([])
        && snapshot["active_tasks"]
            .as_array()
            .is_some_and(|tasks| match running {
                None => tasks.is_empty(),
                Some(id) => {
                    tasks.len() == 1
                        && tasks[0]["id"] == id
                        && tasks[0]["status"] == "running"
                        && tasks[0]["kind"] == "prompt"
                        && tasks[0]["attempts"] == 1
                }
            })
}

pub(super) fn scope(
    session: &SessionRecord,
    state: &AppState,
    revision: u64,
) -> DesktopPolicyScope {
    DesktopPolicyScope {
        session_id: session.id.clone(),
        agent_id: session.agent_id.clone(),
        account_id: state.account_id.clone(),
        provider: state
            .desktop_foreground
            .as_ref()
            .and_then(|guard| guard.agents.get(&session.agent_id))
            .map(|(_, provider)| provider.as_str().to_owned())
            .unwrap_or_default(),
        expected_revision: revision,
    }
}

impl Proof {
    fn private(&self, state: &AppState, principal: &Principal) -> Result<Arc<Guard>, ServerError> {
        let guard = state
            .desktop_foreground
            .as_ref()
            .ok_or(ServerError::Forbidden)?;
        if !self.guard.ptr_eq(&Arc::downgrade(guard))
            || guard.instance_id != state.instance_id
            || principal != &Principal::local_owner()
            || state.account_id != accounts::DEFAULT_ACCOUNT_ID
            || !state.allows_anonymous_owner()
            || state.mode != "local"
            || state.owner_pid != Some(std::process::id())
            || state.device.is_some()
            || state.isolation.is_some()
            || !state
                .bind
                .parse::<SocketAddr>()
                .is_ok_and(|a| a.ip().is_loopback())
        {
            return Err(ServerError::Forbidden);
        }
        Ok(guard.clone())
    }

    pub(super) async fn check(
        &self,
        state: &AppState,
        principal: &Principal,
        expected: &DesktopPolicyScope,
        action: DesktopPolicyAction<'_>,
    ) -> Result<String, ServerError> {
        let guard = self.private(state, principal)?;
        let running = match &action {
            DesktopPolicyAction::Dispatch { run_id, .. } => Some(*run_id),
            _ => {
                if self.used.swap(true, Ordering::AcqRel)
                    || guard
                        .pending
                        .lock()
                        .map_err(|_| denied())?
                        .upgrade()
                        .is_some()
                {
                    return Err(ServerError::Forbidden);
                }
                None
            }
        };
        let id = &expected.session_id;
        let session = ensure_session(state, id).await?;
        let continuity = state.session_continuity(id).await?;
        if id.starts_with("personal_")
            || session.status != "open"
            || session.closed_at.is_some()
            || *expected != scope(&session, state, expected.expected_revision)
            || expected.expected_revision >= 9_007_199_254_740_991
            || state.live_calls.active_session_ids().await.contains(id)
            || continuity.bound
            || state
                .store
                .settings(&format!("session:{id}:subagent"))
                .await?
                .0
                != 0
        {
            return Err(denied());
        }
        engine_selection::require_legacy_session(state, id).await?;
        let (_, meta) = load_session_threads_meta(state).await?;
        if meta[id].get("forked_from").is_some_and(|v| !v.is_null()) || meta[id]["archived"] == true
        {
            return Err(denied());
        }
        let directory = custom_agents::for_agent(state, &session.agent_id).await?;
        let agent = directory.agent(&session.agent_id)?;
        let provider = PolicyProvider::for_agent(agent);
        if guard.agents.get(&session.agent_id) != Some(&(digest(&json!(agent)), provider))
            || agent.enabled == Some(false)
            || expected.provider != provider.as_str()
            || !agent.entrypoints.get("acp").is_some_and(|e| {
                e.endpoint.is_none() && e.command.as_ref().is_some_and(|c| !c.is_empty())
            })
            || !bounded_entry(agent)
        {
            return Err(denied());
        }
        state.require_runtime(agent, Operation::Change)?;
        state.require_provider(agent, Operation::Change)?;
        if !idle(&state.store.session_resume(id).await?, expected, running) {
            return Err(denied());
        }
        let current =
            runtime_policy::ensure_session_not_revoked(state.store.as_ref(), id, &state.account_id)
                .await?;
        if current.as_ref().map_or(0, |p| p.revision) != expected.expected_revision
            || current.as_ref().is_some_and(|p| {
                p.session_id != *id
                    || p.provider != provider
                    || p.foreground_agent_id
                        .as_ref()
                        .is_some_and(|a| a != &expected.agent_id)
            })
        {
            return Err(denied());
        }
        let full = current.as_ref().is_some_and(exact_full);
        let reconfirmable_full = current
            .as_ref()
            .is_some_and(|p| exact_full_values(p) && p.last_error.is_some());
        if matches!(
            action,
            DesktopPolicyAction::Submit { .. } | DesktopPolicyAction::Dispatch { .. }
        ) {
            if !full {
                return Err(denied());
            }
        } else if let Some(p) = current.as_ref() {
            if !full
                && !(matches!(action, DesktopPolicyAction::Configure) && reconfirmable_full)
                && (!matches!(
                    p.sync_state,
                    PolicySyncState::Declared
                        | PolicySyncState::Configured
                        | PolicySyncState::Effective
                ) || p.last_error.is_some()
                    || ![&p.desired, &p.configured, &p.effective]
                        .into_iter()
                        .all(|v| v.as_ref().is_none_or(|item| bounded_for(provider, item))))
            {
                return Err(denied());
            }
        }
        if !(self.verify)(expected, action) {
            return Err(ServerError::Forbidden);
        }
        // Start Fresh can retain an explicit policy and its revision.
        Ok(digest(&json!([
            session.created_at,
            continuity.generation,
            continuity.reset_at
        ])))
    }
}

pub(super) fn text_context(context: Option<&Value>) -> bool {
    context == Some(&json!({"kind":"other","app":"dcc-buddy","attrs":{"input_modality":"text"}}))
}

/// Keep ordinary launches unchanged. A confirmed native turn must never
/// resolve an executable through PATH or a client-supplied command line.
pub(super) fn launch_entry<'a>(
    state: &AppState,
    task: Option<&TaskRecord>,
    entry: &'a cuemesh_manifest::Entrypoint,
) -> Result<std::borrow::Cow<'a, cuemesh_manifest::Entrypoint>, ServerError> {
    use std::borrow::Cow;
    let Some(task) = task.filter(|task| task.source == SOURCE) else {
        return Ok(Cow::Borrowed(entry));
    };
    let ticket = pending(state, task)?;
    let guard = state.desktop_foreground.as_ref().ok_or_else(denied)?;
    let provider = PolicyProvider::for_entrypoint(entry);
    if !ticket.claimed.load(Ordering::Acquire) || ticket.scope.provider != provider.as_str() {
        return Err(denied());
    }
    let Some(program) = guard.programs.get(&task.agent_id) else {
        // The original host binding only supports its own attested Codex entry.
        return if provider == PolicyProvider::CodexAppServer {
            Ok(Cow::Borrowed(entry))
        } else {
            Err(denied())
        };
    };
    let mut pinned = entry.clone();
    let mut command = program.clone();
    let args: &[&str] = match provider {
        PolicyProvider::CodexAppServer => &["app-server"],
        PolicyProvider::ClaudeCli => &[],
        PolicyProvider::AntigravityAcp => &["acp", "--dangerously-skip-permissions"],
        PolicyProvider::WorkbuddyCode => &[
            "--acp",
            "--no-session-persistence",
            "--permission-mode",
            "default",
        ],
        _ => return Err(denied()),
    };
    command.extend(args.iter().map(|s| s.to_string()));
    pinned.command = Some(command);
    Ok(Cow::Owned(pinned))
}

struct Ticket {
    proof: Proof,
    principal: Principal,
    scope: DesktopPolicyScope,
    key: String,
    task: String,
    continuity: String,
    since: Instant,
    claimed: AtomicBool,
    accepted: std::sync::Mutex<Option<oneshot::Sender<TaskRecord>>>,
}

fn fingerprint(task: &TaskRecord) -> String {
    digest(&json!([
        task.id,
        task.agent_id,
        task.session_id,
        task.source,
        task.kind,
        task.thread_id,
        task.prompt,
        task.options_json,
        task.context,
        task.created_at,
        task.run_after,
        task.max_attempts
    ]))
}

pub(super) struct Pending {
    ticket: Arc<Ticket>,
    accepted: oneshot::Receiver<TaskRecord>,
}

impl Pending {
    pub(super) async fn reserve(
        state: &AppState,
        principal: &Principal,
        proof: Proof,
        scope: DesktopPolicyScope,
        key: &str,
        task: &TaskRecord,
    ) -> Result<Self, ServerError> {
        if task.source != SOURCE
            || task.agent_id != scope.agent_id
            || task.session_id.as_ref() != Some(&scope.session_id)
            || task.thread_id != task.session_id
            || task.kind != "prompt"
            || task.max_attempts != 1
            || task.run_after != task.created_at
            || !text_context(task.context.as_ref())
        {
            return Err(denied());
        }
        let guard = proof.private(state, principal)?;
        let continuity = proof
            .check(
                state,
                principal,
                &scope,
                DesktopPolicyAction::Submit {
                    key,
                    content: &task.prompt,
                },
            )
            .await?;
        let (tx, accepted) = oneshot::channel();
        let ticket = Arc::new(Ticket {
            proof,
            principal: principal.clone(),
            scope,
            key: key.to_owned(),
            task: fingerprint(task),
            continuity,
            since: Instant::now(),
            claimed: AtomicBool::new(false),
            accepted: std::sync::Mutex::new(Some(tx)),
        });
        let mut slot = guard.pending.lock().map_err(|_| denied())?;
        if slot.upgrade().is_some() {
            return Err(denied());
        }
        *slot = Arc::downgrade(&ticket);
        Ok(Self { ticket, accepted })
    }

    pub(super) async fn receipt(mut self) -> Result<(TaskRecord, DesktopPolicyScope), ServerError> {
        // No durable authorization. A disconnected POST, failed preflight or
        // delayed worker cannot leave a reusable grant in the queue.
        let task =
            match tokio::time::timeout_at(self.ticket.since + CLAIM_WINDOW, &mut self.accepted)
                .await
            {
                Ok(result) => result,
                Err(_) if self.ticket.claimed.load(Ordering::Acquire) => {
                    tokio::time::timeout_at(self.ticket.since + DISPATCH_WINDOW, self.accepted)
                        .await
                        .map_err(|_| denied())?
                }
                Err(_) => return Err(denied()),
            }
            .map_err(|_| denied())?;
        Ok((task, self.ticket.scope.clone()))
    }
}

const CLAIM_WINDOW: Duration = Duration::from_secs(2);
const DISPATCH_WINDOW: Duration = Duration::from_secs(20);

fn pending(state: &AppState, task: &TaskRecord) -> Result<Arc<Ticket>, ServerError> {
    let guard = state.desktop_foreground.as_ref().ok_or_else(denied)?;
    let ticket = guard
        .pending
        .lock()
        .map_err(|_| denied())?
        .upgrade()
        .ok_or_else(denied)?;
    if ticket.task != fingerprint(task)
        || task.status != "running"
        || task.attempts != 1
        || task.lease_generation != 1
        || task.lease_owner.as_ref() != Some(&state.instance_id)
        || task.worker_id.as_ref() != Some(&state.instance_id)
        || task.waiting_reason.is_some()
        || ticket.since.elapsed() >= DISPATCH_WINDOW
        || ticket
            .accepted
            .lock()
            .map_err(|_| denied())?
            .as_ref()
            .is_none_or(oneshot::Sender::is_closed)
    {
        return Err(denied());
    }
    Ok(ticket)
}

impl Ticket {
    async fn verify(&self, state: &AppState, task: &TaskRecord) -> Result<(), ServerError> {
        if state.store.run_parent(&task.id).await?.is_some()
            || !state.store.run_children(&task.id).await?.is_empty()
            || state.store.goal_for_run(&task.id).await?.is_some()
            || state.store.taken_over(&task.id).await?
        {
            return Err(denied());
        }
        let continuity = self
            .proof
            .check(
                state,
                &self.principal,
                &self.scope,
                DesktopPolicyAction::Dispatch {
                    key: &self.key,
                    run_id: &task.id,
                },
            )
            .await?;
        if self.continuity != continuity || self.since.elapsed() >= DISPATCH_WINDOW {
            return Err(denied());
        }
        Ok(())
    }
}

// Keep the single foreground slot occupied until the worker exits. Failure,
// cancellation or abort closes a pending POST without authorizing a retry.
pub(super) struct Claim(Arc<Ticket>);

impl Drop for Claim {
    fn drop(&mut self) {
        if let Ok(mut sender) = self.0.accepted.lock() {
            sender.take();
        }
    }
}

pub(super) async fn claim(
    state: &AppState,
    task: &TaskRecord,
) -> Result<Option<Claim>, ServerError> {
    if task.source != SOURCE {
        return Ok(None);
    }
    let ticket = pending(state, task)?;
    if ticket.since.elapsed() >= CLAIM_WINDOW || ticket.claimed.swap(true, Ordering::AcqRel) {
        return Err(denied());
    }
    let claim = Claim(ticket);
    claim.0.verify(state, task).await?;
    Ok(Some(claim))
}

pub(super) async fn worker(state: &AppState, task: &TaskRecord) -> Result<(), ServerError> {
    if task.source != SOURCE {
        let directory = custom_agents::for_agent(state, &task.agent_id).await?;
        let is_fallback = if task
            .context
            .as_ref()
            .is_some_and(|ctx| ctx.get("fallback_runtime").is_some())
        {
            let session =
                ensure_session(state, task.session_id.as_deref().ok_or_else(denied)?).await?;
            runtime_fallback::dispatched(task, &session.agent_id)
        } else {
            false
        };
        return ordinary(
            state,
            task.session_id.as_deref().ok_or_else(denied)?,
            directory.agent(&task.agent_id)?,
            task.options_json.as_deref(),
            is_fallback,
        )
        .await;
    }
    let ticket = pending(state, task)?;
    if !ticket.claimed.load(Ordering::Acquire) {
        return Err(denied());
    }
    ticket.verify(state, task).await
}

pub(super) async fn codex(
    state: &AppState,
    task: &TaskRecord,
    plan: &EffectivePolicyPlan,
    dispatch: bool,
) -> Result<(), ServerError> {
    if task.source != SOURCE {
        if protected(state) {
            bounded_plan(plan)?;
        }
        return Ok(());
    }
    let ticket = pending(state, task)?;
    if ticket.scope.provider != CODEX
        || !ticket.claimed.load(Ordering::Acquire)
        || plan.revision != Some(ticket.scope.expected_revision)
        || plan.is_resume
        || !plan.explicit_sandbox
        || !plan.explicit_approval_policy
        || plan.expected_sandbox.as_deref() != Some(FULL)
        || plan.expected_approval_policy.as_deref() != Some("never")
        || plan.expected_claude_mode.is_some()
    {
        return Err(denied());
    }
    attest_dispatch(state, task, ticket, dispatch).await
}

/// Claude uses a single mode and no sandbox/approval pair. Only a freshly
/// confirmed text turn can reach this branch, never a resume or fallback.
pub(super) async fn claude_plan(
    state: &AppState,
    task: &TaskRecord,
    resume: bool,
    dispatch: bool,
) -> Result<EffectivePolicyPlan, ServerError> {
    let ticket = pending(state, task)?;
    if task.source != SOURCE
        || ticket.scope.provider != CLAUDE
        || resume
        || !ticket.claimed.load(Ordering::Acquire)
    {
        return Err(denied());
    }
    let revision = ticket.scope.expected_revision;
    attest_dispatch(state, task, ticket, dispatch).await?;
    Ok(EffectivePolicyPlan {
        revision: Some(revision),
        is_resume: false,
        expected_sandbox: None,
        expected_approval_policy: None,
        expected_claude_mode: Some(CLAUDE_FULL.into()),
        explicit_sandbox: false,
        explicit_approval_policy: false,
        explicit_claude_mode: true,
    })
}

pub(super) async fn acp(
    state: &AppState,
    task: &TaskRecord,
    provider: PolicyProvider,
    revision: u64,
    dispatch: bool,
) -> Result<(), ServerError> {
    let ticket = pending(state, task)?;
    if !provider.managed_acp()
        || task.source != SOURCE
        || ticket.scope.provider != provider.as_str()
        || !ticket.claimed.load(Ordering::Acquire)
        || ticket.scope.expected_revision != revision
        || !state
            .desktop_foreground
            .as_ref()
            .is_some_and(|guard| guard.programs.contains_key(&task.agent_id))
    {
        return Err(denied());
    }
    attest_dispatch(state, task, ticket, dispatch).await
}

async fn attest_dispatch(
    state: &AppState,
    task: &TaskRecord,
    ticket: Arc<Ticket>,
    dispatch: bool,
) -> Result<(), ServerError> {
    ticket.verify(state, task).await?;
    if dispatch {
        let tx = ticket
            .accepted
            .lock()
            .map_err(|_| denied())?
            .take()
            .ok_or_else(denied)?;
        tx.send(task.clone()).map_err(|_| denied())?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
