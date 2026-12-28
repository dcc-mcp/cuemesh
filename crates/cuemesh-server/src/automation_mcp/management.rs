//! Private desktop management. Authenticate the request at ingress and carry
//! only a narrowly scoped grant across the scheduler boundary.
use super::*;
use axum::Extension;
use cuemesh_core::platform::{AuthMethod, Principal};

pub(super) mod bots;
mod embedded;
pub(crate) mod projects;
pub(crate) use embedded::Binding;
pub use embedded::DesktopManagement;

#[cfg(test)]
mod tests;

fn local(state: &AppState) -> bool {
    state.mode == "local"
        && state.ingress == Ingress::Listener
        && state.device.is_none()
        && state.account_id == accounts::DEFAULT_ACCOUNT_ID
        && state
            .bind
            .parse::<SocketAddr>()
            .is_ok_and(|addr| addr.ip().is_loopback())
}

fn owner(
    state: &AppState,
    principal: Extension<Principal>,
    headers: &HeaderMap,
) -> Result<(), ServerError> {
    // Browser cookies also resolve to the static owner principal. Require
    // the actual credential on this request, including for embedded clients.
    let mut expected = Principal::local_owner();
    expected.auth_method = AuthMethod::StaticToken;
    if !local(state)
        || state.token.as_deref().is_none_or(|t| t.trim().is_empty())
        || principal.0 != expected
        || !has_api_token(state, headers)
    {
        return Err(ServerError::Forbidden);
    }
    Ok(())
}

fn registered_lead<'a>(state: &'a AppState, id: &str) -> Result<&'a AgentManifest, ServerError> {
    let agent = state
        .directory
        .agent(id)
        .map_err(|_| ServerError::Forbidden)?;
    if !local(state)
        || agent.role.as_deref() != Some("lead")
        || agent.enabled == Some(false)
        || agent.capabilities.acp == Capability::Unsupported
        || !agent.entrypoints.get("acp").is_some_and(|entry| {
            enabled(entry)
                && entry.endpoint.is_none()
                && !entry.extra.contains_key("studio_dcc_agent")
                && entry
                    .command
                    .as_ref()
                    .and_then(|c| c.first())
                    .is_some_and(|p| !p.trim().is_empty())
        })
        || id.is_empty()
        || !id
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
    {
        return Err(ServerError::Forbidden);
    }
    // The personal workspace sanitizes IDs. A second manifest mapping to
    // the same folder would otherwise share a registry across actors.
    let root = workspace_root(state, id);
    if state.directory.team().agents.iter().any(|other| {
        other.id != id
            && (personal::personal_session_id(&other.id) == personal::personal_session_id(id)
                || paths_equal(
                    &root.to_string_lossy(),
                    &workspace_root(state, &other.id).to_string_lossy(),
                ))
    }) {
        return Err(ServerError::Forbidden);
    }
    Ok(agent)
}

fn lead(state: &AppState, id: &str, tool: &str) -> Result<(), ServerError> {
    let agent = registered_lead(state, id)?;
    // The public scheduler has no bearer. It may revalidate a private
    // admission only against its own still-live embedded host.
    let authorized = match &state.desktop_management {
        Some(binding) => binding.allows(state, id),
        None => state.token.as_deref().is_some_and(|t| !t.trim().is_empty()),
    };
    if !authorized {
        return Err(ServerError::Forbidden);
    }
    state.require_mcp(SERVER_KEY, Some(tool))?;
    let policy = state.policy()?;
    policy
        .provider_for(agent)
        .require(policy.operation(SERVER_KEY, tool))
}

tokio::task_local! {
    static OWNER_TURN: ();
}

/// Installed only on the two direct run routes. Never infer an owner grant
/// from a source label, lane, agent display name or prompt context.
pub(crate) async fn owner_turn(
    Extension(accounts::ScopedAppState(state)): Extension<accounts::ScopedAppState>,
    principal: Extension<Principal>,
    request: Request<axum::body::Body>,
    next: Next,
) -> Response {
    if owner(&state, principal, request.headers()).is_ok() {
        OWNER_TURN.scope((), next.run(request)).await
    } else {
        next.run(request).await
    }
}

const BOT_GRANT: &str = "cuemesh_automation:bot_profiles";

fn grant_key(state: &AppState) -> String {
    match &state.desktop_management {
        Some(binding) => format!("{BOT_GRANT}:{}", binding.generation),
        None => BOT_GRANT.into(),
    }
}

fn direct_turn(task: &TaskRecord) -> bool {
    let session = personal::personal_session_id(&task.agent_id);
    task.kind == "prompt"
        && task.session_id.as_deref() == Some(&session)
        && match (task.source.as_str(), task.thread_id.as_deref()) {
            ("web", Some(lane)) => lane == session,
            ("desktop", Some(lane)) => lane == format!("{session}:lane:desktop"),
            _ => false,
        }
}

/// Only the primary runtime can receive this grant. An attempt can renew
/// the original admission but cannot add it to a queued or fallback run.
pub(crate) fn admit(
    state: &AppState,
    task: &TaskRecord,
    contract: &mut deployment::Contract,
    previous: Option<&deployment::Contract>,
) {
    let authorized = match previous {
        None => OWNER_TURN.try_with(|_| ()).is_ok() && task.run_after == task.created_at,
        Some(original) => original
            .accessible_resources
            .tool_providers
            .contains_key(&grant_key(state)),
    };
    if !authorized
        || !direct_turn(task)
        || lead(state, &task.agent_id, "list_bot_runtimes").is_err()
    {
        return;
    }
    bots::admit(state, task, contract);
}
