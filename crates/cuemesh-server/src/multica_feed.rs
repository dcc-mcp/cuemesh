//! Operator-triggered, read-only Multica Plugin API v1 import. This adapter is
//! deliberately not an execution runtime, a generic HTTP proxy, or a poller.
use super::{AppState, ServerError};
use axum::{
    body::Bytes,
    extract::{DefaultBodyLimit, Path, RawQuery, State},
    routing::post,
    Json, Router,
};
use cuemesh_persist::{FeedEntry, NewFeedEntry};
use reqwest::{redirect::Policy, Client, StatusCode, Url};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, env, net::IpAddr, time::Duration};
use uuid::Uuid;

const CONFIG: &str = "CUEMESH_MULTICA_INSTANCES";
const MAX_RESPONSE: usize = 256 * 1024;

pub(super) fn routes() -> Router<AppState> {
    Router::new()
        .route(
            "/api/v1/integrations/{id}/issues/{issue_id}/import",
            post(import),
        )
        .layer(DefaultBodyLimit::max(0))
}

fn invalid_config() -> ServerError {
    ServerError::BadGateway("invalid Multica instance configuration".into())
}

fn invalid_issue() -> ServerError {
    ServerError::BadGateway("Multica returned an invalid issue summary".into())
}

fn not_found() -> ServerError {
    ServerError::NotFound("Multica instance".into())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InstanceConfig {
    id: String,
    origin: String,
    workspace_id: Uuid,
}

struct Binding {
    origin: Url,
    workspace_id: Uuid,
}

fn registry() -> Result<BTreeMap<String, Binding>, ServerError> {
    match env::var(CONFIG) {
        Ok(raw) => parse_registry(&raw),
        Err(env::VarError::NotPresent) => Ok(BTreeMap::new()),
        Err(_) => Err(invalid_config()),
    }
}

fn parse_registry(raw: &str) -> Result<BTreeMap<String, Binding>, ServerError> {
    if raw.len() > 32 * 1024 {
        return Err(invalid_config());
    }
    let rows: Vec<InstanceConfig> = serde_json::from_str(raw).map_err(|_| invalid_config())?;
    let mut entries = BTreeMap::new();
    for row in rows {
        let suffix = row.id.strip_prefix("multica-").ok_or_else(invalid_config)?;
        if !(1..=50).contains(&suffix.len())
            || suffix.split('-').any(|part| {
                part.is_empty()
                    || !part
                        .bytes()
                        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
            })
        {
            return Err(invalid_config());
        }
        let url = Url::parse(&row.origin).map_err(|_| invalid_config())?;
        // No DNS name is trusted for cleartext. Brackets enclose an IPv6 literal.
        let loopback = url.host_str().is_some_and(|host| {
            host.trim_matches(['[', ']'])
                .parse::<IpAddr>()
                .is_ok_and(|ip| ip.is_loopback())
        });
        if url.host_str().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
            || url.path() != "/"
            || !(url.scheme() == "https" || (url.scheme() == "http" && loopback))
        {
            return Err(invalid_config());
        }
        let binding = Binding {
            origin: url,
            workspace_id: row.workspace_id,
        };
        if binding.workspace_id.is_nil() || entries.insert(row.id, binding).is_some() {
            return Err(invalid_config());
        }
    }
    Ok(entries)
}

pub(super) fn instances() -> Result<Vec<Value>, ServerError> {
    Ok(registry()?
        .into_keys()
        .map(|id| json!({"kind":"multica","id":id,"name":id,"capabilities":["issues.import"]}))
        .collect())
}

// The environment variable is derived only from a validated registry key. No
// caller or configuration entry can redirect lookup to another service secret.
fn token_for(id: &str) -> Result<String, ServerError> {
    let suffix = id.strip_prefix("multica-").ok_or_else(not_found)?;
    let name = format!(
        "CUEMESH_MULTICA_TOKEN_{}",
        suffix.replace('-', "_").to_ascii_uppercase()
    );
    env::var(name)
        .ok()
        .filter(|token| {
            token.strip_prefix("mpi_").is_some_and(|tail| {
                !tail.is_empty()
                    && tail.len() <= 512
                    && tail
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
            })
        })
        .ok_or_else(|| {
            ServerError::BadGateway("Multica installation token is not configured".into())
        })
}

fn identifier(s: &str) -> bool {
    s.split_once('-').is_some_and(|(prefix, n)| {
        (1..=10).contains(&prefix.len())
            && prefix.bytes().all(|b| b.is_ascii_alphanumeric())
            && !n.starts_with('0')
            && n.bytes().all(|b| b.is_ascii_digit())
            && n.parse::<i32>().is_ok_and(|n| n > 0)
    })
}

pub(crate) fn issue_ref(s: &str) -> bool {
    identifier(s) || (s.len() == 36 && Uuid::parse_str(s).is_ok())
}

async fn import(
    State(state): State<AppState>,
    Path((id, issue)): Path<(String, String)>,
    RawQuery(query): RawQuery,
    body: Bytes,
) -> Result<Json<FeedEntry>, ServerError> {
    // The enclosing owner middleware permits anonymous loopback access without
    // an owner token. That fallback must never authorize a credentialed import.
    let owner = state
        .token
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .ok_or(ServerError::Unauthorized)?;
    if query.is_some() || !body.is_empty() || !issue_ref(&issue) {
        return Err(ServerError::InvalidRequest(
            "expected an issue UUID or identifier and no query".into(),
        ));
    }
    if state.directory.set().agent(&id).is_some() {
        return Err(not_found());
    }
    let binding = registry()?.remove(&id).ok_or_else(not_found)?;
    let token = token_for(&id)?;
    if token == owner {
        return Err(invalid_config());
    }
    let entry = fetch(state.store.as_ref(), &id, binding, &issue, &token, owner).await?;
    Ok(Json(entry))
}

#[derive(Deserialize)]
struct Issue {
    workspace_id: Uuid,
    id: Uuid,
    identifier: String,
    revision: i64,
    title: String,
    status: String,
}

async fn fetch(
    store: &dyn cuemesh_persist::Store,
    id: &str,
    binding: Binding,
    issue_ref: &str,
    token: &str,
    owner: &str,
) -> Result<FeedEntry, ServerError> {
    let mut origin = binding.origin;
    origin
        .path_segments_mut()
        .map_err(|_| invalid_config())?
        .extend(["v1", "issues", issue_ref]);
    let mut builder = Client::builder()
        .redirect(Policy::none())
        .timeout(Duration::from_secs(8));
    // Only literal loopback origins passed validation for HTTP. Never send
    // their cleartext Authorization headers to a system-configured proxy.
    if origin.scheme() == "http" {
        builder = builder.no_proxy();
    }
    let upstream = || ServerError::BadGateway("Multica issue read failed".into());
    let mut response = builder
        .build()
        .map_err(|_| upstream())?
        .get(origin)
        .bearer_auth(token)
        .header(reqwest::header::ACCEPT, "application/json")
        .send()
        .await
        .map_err(|_| upstream())?;
    match response.status() {
        StatusCode::OK => {}
        StatusCode::NOT_FOUND => return Err(ServerError::NotFound("Multica issue".into())),
        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => {
            return Err(ServerError::BadGateway(
                "Multica denied the issue read; check the installation and issues:read scope"
                    .into(),
            ))
        }
        _ => return Err(upstream()),
    }
    if response
        .content_length()
        .is_some_and(|n| n > MAX_RESPONSE as u64)
    {
        return Err(invalid_issue());
    }
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| upstream())? {
        if chunk.len() > MAX_RESPONSE - body.len() {
            return Err(invalid_issue());
        }
        body.extend_from_slice(&chunk);
    }
    let issue: Issue = serde_json::from_slice(&body).map_err(|_| invalid_issue())?;
    let canonical = issue.id.to_string();
    if !(issue.identifier.eq_ignore_ascii_case(issue_ref)
        || canonical.eq_ignore_ascii_case(issue_ref))
        || issue.id.is_nil()
        || issue.workspace_id != binding.workspace_id
        || !identifier(&issue.identifier)
        || issue.revision < 1
        || issue.title.trim().is_empty()
        || issue.status.trim().is_empty()
        || issue.status.len() > 128
        || [&issue.title, &issue.status, &issue.identifier]
            .iter()
            .any(|s| s.chars().any(char::is_control) || s.contains(token) || s.contains(owner))
    {
        return Err(invalid_issue());
    }
    let mut title = issue.title.trim().to_owned();
    // Store limit is in UTF-8 bytes, not code points.
    if title.len() > 256 {
        title.truncate(title.floor_char_boundary(253));
        title.push('…');
    }
    let summary = format!(
        "{} · {} · revision {}",
        issue.identifier, issue.status, issue.revision
    );
    // Both immutable upstream IDs and revision belong in the key. A changed
    // visible summary at the same revision (e.g. a renamed status) is distinct.
    let digest = hex::encode(Sha256::digest(format!("{title}\0{summary}")));
    Ok(store
        .append_feed(NewFeedEntry {
            agent_id: None,
            source: format!("multica.{id}"),
            kind: "issue.summary".into(),
            style: None,
            event_key: format!(
                "{}:{}:{}:{digest}",
                issue.workspace_id, issue.id, issue.revision
            ),
            title,
            body: summary,
        })
        .await?)
}

#[cfg(test)]
mod tests;
