//! The caller opts in to registering selected output labels from a single
//! turn. The service derives all identity, timestamps and provenance itself.
use super::{access::Session, index::digest, Access, AppState, ScopedState, ServerError};
use crate::{
    accounts, artifacts::types::valid_artifact_id, context_recall::Recall, runtime_policy,
};
use axum::{
    body::to_bytes,
    extract::Request,
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    Extension, Json,
};
use cuemesh_core::{
    library::OutputAssetKind,
    platform::{AuditOutcome, AuthMethod, Principal, LOCAL_OWNER_SUBJECT},
};
use cuemesh_persist::{
    artifact_catalog::library::registration::{Batch, Publication, MAX_BATCH},
    PersistError,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::BTreeMap;

const MAX_BYTES: usize = 64 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Registration {
    session_id: String,
    agent_id: String,
    run_id: String,
    project: Option<String>,
    outputs: Vec<Claim>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Claim {
    path: String,
    kind: OutputAssetKind,
}

fn invalid() -> ServerError {
    ServerError::InvalidRequest("invalid library registration".into())
}

fn unavailable() -> ServerError {
    ServerError::Unavailable("library registration unavailable".into())
}

fn parse(bytes: &[u8]) -> Result<Registration, ServerError> {
    // Struct deserialization can accept positional arrays. Check the wire
    // shape first, then decode the original bytes to reject duplicate keys.
    let value: Value = serde_json::from_slice(bytes).map_err(|_| invalid())?;
    let outputs = value
        .get("outputs")
        .and_then(Value::as_array)
        .ok_or_else(invalid)?;
    if !(1..=MAX_BATCH).contains(&outputs.len())
        || value.get("project").is_some_and(|v| !v.is_string())
        || outputs
            .iter()
            .any(|entry| !entry["kind"].is_string() || !entry["path"].is_string())
    {
        return Err(invalid());
    }
    serde_json::from_slice(bytes).map_err(|_| invalid())
}

fn authorize(
    state: &AppState,
    principal: Option<Extension<Principal>>,
    headers: &HeaderMap,
) -> Result<Principal, ServerError> {
    Recall::http(state, principal.clone(), headers)?;
    let Extension(p) = principal.ok_or(ServerError::Unauthorized)?;
    let owner =
        state.account_id == accounts::DEFAULT_ACCOUNT_ID && p.subject_id == LOCAL_OWNER_SUBJECT;
    let account =
        p.mapped_account_id() == Some(state.account_id.as_str()) && p.has_role("account-user");
    if p.auth_method != AuthMethod::StaticToken
        || !(owner || account)
        || !p
            .scopes
            .iter()
            .any(|scope| matches!(scope.as_str(), "*" | "account:write"))
        || headers.get_all(header::AUTHORIZATION).iter().count()
            + headers.get_all("x-cuemesh-token").iter().count()
            != 1
    {
        return Err(ServerError::Forbidden);
    }
    Ok(p)
}

fn file_kind(path: &str) -> OutputAssetKind {
    match path
        .rsplit('.')
        .next()
        .unwrap_or_default()
        .to_ascii_lowercase()
        .as_str()
    {
        "hdr" | "tga" | "avif" | "tif" | "tiff" => OutputAssetKind::Image,
        "rar" | "tgz" | "bz2" | "xz" | "zst" => OutputAssetKind::Archive,
        "cpp" | "c" | "h" | "hpp" | "cs" | "go" | "java" | "sql" | "xml" | "lua" | "mel" => {
            OutputAssetKind::Code
        }
        _ => OutputAssetKind::from_path_or_mime(path, None),
    }
}

fn publication(
    access: &Access<'_>,
    session: &Session,
    run: &str,
    claim: Claim,
) -> Result<Option<Publication>, ServerError> {
    let path = claim.path;
    let project = session.project.as_ref();
    let title = if let Some(id) = path.strip_prefix("artifact://") {
        if claim.kind != OutputAssetKind::Space
            || !valid_artifact_id(id)
            || !access.labels.id(id)
            || id.starts_with("worktree_receipt_")
        {
            return Ok(None);
        }
        let Some(head) = access
            .state
            .artifact_store()
            .and_then(|store| store.library_heads(Some(id.to_owned()), 0))
            .map_err(|_| unavailable())?
            .pop()
        else {
            return Ok(None);
        };
        // The address cannot confer a grant. Only the current account's
        // existing head with a matching publication owner and job can link.
        if head.agent.as_deref() != Some(session.agent.as_str())
            || head.project.as_ref() != project.map(|p| &p.project_id)
            || head.job.as_deref() != Some(run)
        {
            return Ok(None);
        }
        access.labels.title(&head.title, "Interactive Artifact")
    } else {
        if path.contains(['\\', ':'])
            || (path.starts_with('/') && !path.starts_with("/artifacts/"))
            || access
                .labels
                .output(&path, project.map(|p| p.project.as_str()))
                .as_deref()
                != Some(path.as_str())
            || file_kind(&path) != claim.kind
        {
            return Ok(None);
        }
        path.rsplit('/').next().unwrap_or_default().to_owned()
    };
    let identity = digest(&[
        &access.state.account_id,
        &session.agent,
        &session.id,
        run,
        project.map_or("", |p| p.project_id.as_str()),
        &path,
    ]);
    Ok(Some(Publication {
        id: format!("out_{identity}"),
        path,
        kind: claim.kind,
        title,
    }))
}

pub(super) async fn register(
    ScopedState(state): ScopedState,
    principal: Option<Extension<Principal>>,
    request: Request,
) -> Result<Response, ServerError> {
    let principal = authorize(&state, principal, request.headers())?;
    if request.uri().query().is_some()
        || !request
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.split(';').next())
            .is_some_and(|s| s.trim().eq_ignore_ascii_case("application/json"))
    {
        return Err(invalid());
    }
    let Ok(bytes) = to_bytes(request.into_body(), MAX_BYTES).await else {
        return Ok((
            StatusCode::PAYLOAD_TOO_LARGE,
            Json(json!({"error":"registration too large"})),
        )
            .into_response());
    };
    let input = parse(&bytes)?;
    let mut access = Access::new(&state).await?;
    if ![&input.session_id, &input.agent_id, &input.run_id]
        .into_iter()
        .all(|id| access.labels.id(id))
        || input
            .project
            .as_ref()
            .is_some_and(|p| p.is_empty() || p.len() > 1024)
    {
        return Err(invalid());
    }
    let (policy_revision, _) = state
        .store
        .settings(&runtime_policy::policy_key(&input.session_id))
        .await
        .map_err(|_| unavailable())?;
    let session = access
        .session(&input.session_id)
        .await
        .ok_or_else(super::missing)?;
    if session.agent != input.agent_id
        || session.project.as_ref().map(|p| &p.project) != input.project.as_ref()
    {
        return Err(super::missing());
    }
    access.require_change(&session.agent)?;
    let count = input.outputs.len();
    let mut outputs = Vec::with_capacity(count);
    for claim in input.outputs {
        if let Some(output) = publication(&access, &session, &input.run_id, claim)? {
            outputs.push(output);
        }
    }
    if !state.accounts.owns_scope(&state.scope).await {
        return Err(ServerError::Forbidden);
    }
    let batch = Batch {
        account: state.account_id.clone(),
        agent: session.agent,
        session: session.id,
        run: input.run_id.clone(),
        project: session.project.as_ref().map(|p| p.project.clone()),
        project_id: session.project.map(|p| p.project_id),
        threads_revision: access.threads_revision,
        policy_revision,
        outputs,
    };
    let registered =
        state
            .store
            .register_publications(batch)
            .await
            .map_err(|error| match error {
                PersistError::NotFound(_) => super::missing(),
                PersistError::Conflict(_) | PersistError::StaleRevision => {
                    ServerError::Conflict("library registration is stale or unavailable".into())
                }
                _ => unavailable(),
            })?;
    accounts::record_audit(
        &state,
        &principal,
        "library.register_outputs",
        &input.run_id,
        AuditOutcome::Allowed,
        BTreeMap::from([("registered".into(), json!(registered))]),
    )
    .await;
    Ok((
        [(header::CACHE_CONTROL, "private, no-store")],
        Json(json!({
            "session_id":input.session_id,"run_id":input.run_id,
            "registered":registered,"skipped":count-registered
        })),
    )
        .into_response())
}
