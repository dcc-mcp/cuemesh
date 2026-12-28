//! Account-scoped discovery and revalidation for DCC Buddy. The legacy
//! transcript-based output endpoints intentionally have a separate contract.
mod access;
mod index;
mod public;
mod register;

use super::ScopedState;
use crate::{context_recall::Recall, AppState, ServerError};
use access::{Access, Project};
use axum::extract::{rejection::QueryRejection, Path, Query};
use axum::http::{header, HeaderMap};
use axum::response::IntoResponse;
use axum::routing::get;
use axum::{Extension, Json, Router};
use cuemesh_core::{library::OutputAssetKind, platform::Principal};
use serde::{Deserialize, Serialize};

pub(super) fn routes() -> Router<AppState> {
    Router::new()
        .route("/api/v1/library/items", get(list).post(register::register))
        .route("/api/v1/library/items/{id}", get(read))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Filter {
    q: Option<String>,
    kind: Option<String>,
    project: Option<String>,
    project_id: Option<String>,
    session_id: Option<String>,
    agent_id: Option<String>,
    limit: Option<usize>,
    #[serde(default)]
    offset: usize,
}

impl Filter {
    fn parse(raw: Result<Query<Self>, QueryRejection>) -> Result<Self, ServerError> {
        let invalid = || ServerError::InvalidRequest("invalid library query".into());
        let Query(mut query) = raw.map_err(|_| invalid())?;
        if query.limit.is_some_and(|n| !(1..=100).contains(&n))
            || query.offset > i32::MAX as usize
            || query.q.as_ref().is_some_and(|s| s.len() > 512)
            || query
                .project
                .as_ref()
                .is_some_and(|s| s.len() > 1024 || s.trim().is_empty())
            || [&query.project_id, &query.session_id, &query.agent_id]
                .into_iter()
                .flatten()
                .any(|s| s.len() > 128 || !crate::context_recall::valid_id(s))
            || query.kind.as_deref().is_some_and(|s| {
                !matches!(
                    s,
                    "all"
                        | "space"
                        | "image"
                        | "video"
                        | "audio"
                        | "document"
                        | "model3d"
                        | "archive"
                        | "code"
                )
            })
        {
            return Err(invalid());
        }
        query.q = query
            .q
            .map(|s| s.trim().to_lowercase())
            .filter(|s| !s.is_empty());
        Ok(query)
    }

    fn matches(&self, item: &Item) -> bool {
        let project = item.project.as_ref();
        self.session_id
            .as_ref()
            .is_none_or(|s| item.session_id.as_ref() == Some(s))
            && self
                .agent_id
                .as_ref()
                .is_none_or(|s| item.agent_id.as_ref() == Some(s))
            && self
                .project
                .as_ref()
                .is_none_or(|s| project.is_some_and(|p| &p.project == s))
            && self
                .project_id
                .as_ref()
                .is_none_or(|s| project.is_some_and(|p| &p.project_id == s))
            && self
                .kind
                .as_deref()
                .is_none_or(|s| s == "all" || s == item.kind.as_str())
            && self.q.as_deref().is_none_or(|q| {
                let name = match &item.content {
                    Content::Artifact { artifact_id, .. } => artifact_id,
                    Content::Output { path, .. } => path,
                };
                [
                    Some(item.title.as_str()),
                    Some(name.as_str()),
                    Some(item.kind.as_str()),
                    item.agent_id.as_deref(),
                ]
                .into_iter()
                .flatten()
                .any(|s| s.to_lowercase().contains(q))
            })
    }
}

#[derive(Serialize)]
struct Item {
    id: String,
    account_id: String,
    title: String,
    kind: OutputAssetKind,
    created_at: String,
    updated_at: String,
    #[serde(flatten)]
    project: Option<Project>,
    #[serde(skip_serializing_if = "Option::is_none")]
    agent_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    session_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    parent_session_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    message_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    turn_index: Option<u64>,
    #[serde(flatten)]
    content: Content,
}

#[derive(Serialize)]
#[serde(tag = "source", rename_all = "lowercase")]
enum Content {
    Artifact {
        artifact_id: String,
        version: i64,
    },
    Output {
        path: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        size_bytes: Option<u64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        duration_ms: Option<u64>,
    },
}

#[derive(Serialize)]
struct Page {
    items: Vec<Item>,
    count: usize,
    has_more: bool,
    next_offset: Option<usize>,
    partial: bool,
    truncated: bool,
}

#[derive(Serialize)]
struct Detail {
    item: Item,
}

fn missing() -> ServerError {
    ServerError::NotFound("library item".into())
}

async fn list(
    ScopedState(state): ScopedState,
    principal: Option<Extension<Principal>>,
    headers: HeaderMap,
    query: Result<Query<Filter>, QueryRejection>,
) -> Result<impl IntoResponse, ServerError> {
    Recall::http(&state, principal, &headers)?;
    let filter = Filter::parse(query)?;
    let page = index::page(Access::new(&state).await?, filter, None).await?;
    Ok(([(header::CACHE_CONTROL, "private, no-store")], Json(page)))
}

async fn read(
    ScopedState(state): ScopedState,
    principal: Option<Extension<Principal>>,
    headers: HeaderMap,
    Path(id): Path<String>,
    query: Result<Query<Filter>, QueryRejection>,
) -> Result<impl IntoResponse, ServerError> {
    Recall::http(&state, principal, &headers)?;
    let filter = Filter::parse(query)?;
    if filter.offset != 0 || filter.limit.is_some() {
        return Err(ServerError::InvalidRequest(
            "unexpected library paging".into(),
        ));
    }
    let mut page = index::page(Access::new(&state).await?, filter, Some(&id)).await?;
    let item = match page.items.pop() {
        Some(item) => item,
        None if page.partial => {
            return Err(ServerError::Unavailable(
                "library lookup unavailable".into(),
            ));
        }
        None => return Err(missing()),
    };
    Ok((
        [(header::CACHE_CONTROL, "private, no-store")],
        Json(Detail { item }),
    ))
}
