//! Muse-style Global Deliverable Library & Thread Output Locator (`/api/v1/library/outputs`
//! & `/api/v1/sessions/{id}/outputs`).
//!
//! Combines explicitly registered outputs (videos, renders, screenshots, Spaces,
//! documents, 3D DCC assets) with automatic media/file extraction from persisted
//! session messages so users across Desktop, Web, Mobile, and DCC sidebars can:
//! 1. Search & filter all generated assets globally by facet (`Videos`, `Images`,
//!    `Documents`, `Spaces`, `Model3d`, `Audio`, `Code`), Issue, or keyword.
//! 2. Quickly locate & jump to the exact conversation message turn (`session_id` +
//!    `message_id` / `turn_index`) that produced any video or artifact.

mod items;

use crate::accounts::{self, ScopedState};
use crate::{issues, now, AppState, ServerError};
use axum::extract::{Path, Query};
use axum::http::StatusCode;
use axum::routing::get;
use axum::{Extension, Json, Router};
use cuemesh_core::library::{OutputAssetKind, OutputAssetRecord};
use cuemesh_core::platform::{AuditOutcome, Principal};
use cuemesh_core::work_tracker::IssueArtifactLink;
use cuemesh_persist::PersistError;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashSet};
use uuid::Uuid;

use cuemesh_persist::artifact_catalog::library::registration::{
    MAX_OUTPUTS, OUTPUTS_KEY as LIBRARY_OUTPUTS_KEY,
};

pub(crate) fn routes() -> Router<AppState> {
    Router::new()
        .merge(items::routes())
        .route("/api/v1/library/outputs", get(list_global_outputs_handler))
        .route(
            "/api/v1/sessions/{id}/outputs",
            get(list_session_outputs_handler).post(register_session_output_handler),
        )
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct StoredLibraryState {
    #[serde(default)]
    items: Vec<OutputAssetRecord>,
}

async fn load_library_state(state: &AppState) -> Result<StoredLibraryState, ServerError> {
    let (_, raw) = state.store.settings(LIBRARY_OUTPUTS_KEY).await?;
    if raw.is_null() {
        return Ok(StoredLibraryState::default());
    }
    Ok(serde_json::from_value::<StoredLibraryState>(raw).unwrap_or_default())
}

async fn save_output_record(
    state: &AppState,
    record: OutputAssetRecord,
) -> Result<OutputAssetRecord, ServerError> {
    for _ in 0..8 {
        let (rev, raw) = state.store.settings(LIBRARY_OUTPUTS_KEY).await?;
        let mut st = if raw.is_null() {
            StoredLibraryState::default()
        } else {
            serde_json::from_value::<StoredLibraryState>(raw).unwrap_or_default()
        };
        if let Some(existing) = st
            .items
            .iter_mut()
            .find(|i| i.session_id == record.session_id && i.path == record.path)
        {
            *existing = record.clone();
        } else {
            st.items.insert(0, record.clone());
        }
        if st.items.len() > MAX_OUTPUTS {
            st.items.truncate(MAX_OUTPUTS);
        }
        let serialized = serde_json::to_value(&st)?;
        match state
            .store
            .merge_settings(LIBRARY_OUTPUTS_KEY, rev, serialized)
            .await
        {
            Ok(_) => return Ok(record),
            Err(PersistError::StaleRevision) => continue,
            Err(err) => return Err(err.into()),
        }
    }
    Err(PersistError::Conflict("Library state updated concurrently").into())
}

/// Extract media/deliverable URLs or paths from markdown message content so even
/// un-registered legacy sessions populate the Library & Thread Locator immediately.
fn extract_media_refs_from_text(text: &str) -> Vec<(String, String)> {
    let mut found = Vec::new();
    let mut seen = HashSet::new();
    for raw_token in text.split(|c: char| {
        c.is_whitespace() || matches!(c, '(' | ')' | '[' | ']' | '"' | '\'' | '<' | '>' | '`')
    }) {
        let token = raw_token.trim_end_matches([',', '.', ';', ':']);
        if token.len() < 5 {
            continue;
        }
        let looks_like_asset = token.starts_with("/artifacts/")
            || token.starts_with("file:///")
            || token.starts_with("http://")
            || token.starts_with("https://")
            || token.contains(":\\")
            || token.contains(":/");
        if !looks_like_asset {
            continue;
        }
        let clean = token.split(['?', '#']).next().unwrap_or(token);
        let ext = clean
            .rsplit('.')
            .next()
            .map(str::to_ascii_lowercase)
            .unwrap_or_default();
        if !matches!(
            ext.as_str(),
            "mp4"
                | "webm"
                | "mov"
                | "m4v"
                | "png"
                | "jpg"
                | "jpeg"
                | "webp"
                | "gif"
                | "svg"
                | "mp3"
                | "wav"
                | "glb"
                | "gltf"
                | "usd"
                | "usda"
                | "usdc"
                | "fbx"
                | "blend"
                | "html"
                | "pdf"
        ) {
            continue;
        }
        if seen.insert(token.to_owned()) {
            let title = clean.rsplit(['/', '\\']).next().unwrap_or(clean).to_owned();
            found.push((title, token.to_owned()));
        }
    }
    found
}

async fn collect_extracted_session_outputs(
    state: &AppState,
    session_id: &str,
    parent_session_id: Option<String>,
    agent_id: Option<String>,
) -> Vec<OutputAssetRecord> {
    let Ok(messages) = state.store.list_messages(session_id).await else {
        return Vec::new();
    };
    let bound_issue = issues::find_issue_for_session(state, session_id).await;
    let mut out = Vec::new();
    for msg in messages {
        let refs = extract_media_refs_from_text(&msg.content);
        for (idx, (title, path)) in refs.into_iter().enumerate() {
            let kind = OutputAssetKind::from_path_or_mime(&path, None);
            let preview_url = if path.starts_with("http://")
                || path.starts_with("https://")
                || path.starts_with("/artifacts/")
            {
                Some(path.clone())
            } else {
                None
            };
            let snippet: String = msg
                .content
                .lines()
                .next()
                .unwrap_or("")
                .trim()
                .chars()
                .take(140)
                .collect();
            out.push(OutputAssetRecord {
                id: format!("ext_{}_{}_{}", session_id, msg.seq, idx),
                kind,
                title,
                path,
                preview_url,
                mime_type: None,
                size_bytes: None,
                duration_ms: None,
                session_id: Some(session_id.to_owned()),
                parent_session_id: parent_session_id.clone(),
                session_title: None,
                message_id: Some(msg.id.clone()),
                turn_index: Some(msg.seq.max(0) as u64),
                agent_id: agent_id.clone(),
                issue_id: bound_issue.as_ref().map(|(id, _)| id.clone()),
                issue_key: bound_issue.as_ref().map(|(_, k)| k.clone()),
                snippet: (!snippet.is_empty()).then_some(snippet),
                metadata: BTreeMap::from([("source".into(), json!("message_scan"))]),
                created_at: msg.created_at.clone(),
            });
        }
    }
    out
}

fn facet_counts(items: &[OutputAssetRecord]) -> BTreeMap<String, usize> {
    let mut counts = BTreeMap::from([
        ("all".to_owned(), items.len()),
        ("video".to_owned(), 0),
        ("image".to_owned(), 0),
        ("audio".to_owned(), 0),
        ("document".to_owned(), 0),
        ("space".to_owned(), 0),
        ("model3d".to_owned(), 0),
        ("code".to_owned(), 0),
    ]);
    for item in items {
        *counts.entry(item.kind.as_str().to_owned()).or_insert(0) += 1;
    }
    counts
}

fn filter_outputs(
    mut items: Vec<OutputAssetRecord>,
    q: Option<&str>,
    kind: Option<&str>,
    issue_id: Option<&str>,
    limit: usize,
) -> (BTreeMap<String, usize>, Vec<OutputAssetRecord>) {
    items.sort_by(|a, b| {
        b.created_at
            .cmp(&a.created_at)
            .then_with(|| a.title.cmp(&b.title))
    });
    let counts = facet_counts(&items);

    if let Some(k) = kind
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"))
    {
        let low = k.to_ascii_lowercase();
        items.retain(|i| i.kind.as_str() == low);
    }
    if let Some(iss) = issue_id.map(str::trim).filter(|s| !s.is_empty()) {
        items.retain(|i| {
            i.issue_id.as_deref() == Some(iss)
                || i.issue_key
                    .as_deref()
                    .is_some_and(|k| k.eq_ignore_ascii_case(iss))
        });
    }
    if let Some(query) = q.map(str::trim).filter(|s| !s.is_empty()) {
        let low = query.to_ascii_lowercase();
        items.retain(|i| {
            i.title.to_ascii_lowercase().contains(&low)
                || i.path.to_ascii_lowercase().contains(&low)
                || i.snippet
                    .as_deref()
                    .is_some_and(|s| s.to_ascii_lowercase().contains(&low))
                || i.issue_key
                    .as_deref()
                    .is_some_and(|k| k.to_ascii_lowercase().contains(&low))
                || i.agent_id
                    .as_deref()
                    .is_some_and(|a| a.to_ascii_lowercase().contains(&low))
        });
    }
    items.truncate(limit.clamp(1, 300));
    (counts, items)
}

#[derive(Deserialize, Default)]
pub(crate) struct LibraryQuery {
    #[serde(default)]
    pub(crate) q: Option<String>,
    #[serde(default)]
    pub(crate) kind: Option<String>,
    #[serde(default)]
    pub(crate) session_id: Option<String>,
    #[serde(default)]
    pub(crate) issue_id: Option<String>,
    #[serde(default)]
    pub(crate) limit: Option<usize>,
}

async fn list_global_outputs_handler(
    ScopedState(state): ScopedState,
    Query(query): Query<LibraryQuery>,
) -> Result<Json<Value>, ServerError> {
    Ok(Json(list_global_outputs(&state, query).await?))
}

pub(crate) async fn list_global_outputs(
    state: &AppState,
    query: LibraryQuery,
) -> Result<Value, ServerError> {
    let stored = load_library_state(state).await?;
    let mut combined = stored.items;
    let mut seen: HashSet<(Option<String>, String)> = combined
        .iter()
        .map(|i| (i.session_id.clone(), i.path.clone()))
        .collect();

    // Scan recent sessions so outputs produced inside regular chat turns are also searchable.
    if let Ok(sessions) = state.store.list_sessions().await {
        for sess in sessions.into_iter().take(40) {
            if let Some(target_sid) = query.session_id.as_deref() {
                if sess.id != target_sid {
                    continue;
                }
            }
            for item in
                collect_extracted_session_outputs(state, &sess.id, None, Some(sess.agent_id)).await
            {
                if seen.insert((item.session_id.clone(), item.path.clone())) {
                    combined.push(item);
                }
            }
        }
    }

    if let Some(sid) = query
        .session_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        combined.retain(|i| {
            i.session_id.as_deref() == Some(sid) || i.parent_session_id.as_deref() == Some(sid)
        });
    }

    let (counts, items) = filter_outputs(
        combined,
        query.q.as_deref(),
        query.kind.as_deref(),
        query.issue_id.as_deref(),
        query.limit.unwrap_or(100),
    );

    Ok(json!({
        "count": items.len(),
        "facet_counts": counts,
        "items": items,
    }))
}

#[derive(Deserialize, Default)]
pub(crate) struct SessionOutputsQuery {
    #[serde(default)]
    pub(crate) q: Option<String>,
    #[serde(default)]
    pub(crate) kind: Option<String>,
    #[serde(default = "default_true_opt")]
    pub(crate) include_subagents: bool,
    #[serde(default)]
    pub(crate) limit: Option<usize>,
}

fn default_true_opt() -> bool {
    true
}

async fn list_session_outputs_handler(
    ScopedState(state): ScopedState,
    Path(session_id): Path<String>,
    Query(query): Query<SessionOutputsQuery>,
) -> Result<Json<Value>, ServerError> {
    Ok(Json(
        list_session_outputs(&state, &session_id, query).await?,
    ))
}

pub(crate) async fn list_session_outputs(
    state: &AppState,
    session_id: &str,
    query: SessionOutputsQuery,
) -> Result<Value, ServerError> {
    let mut session_ids = HashSet::from([session_id.to_owned()]);
    if query.include_subagents {
        if let Ok((_, raw_sub)) = state
            .store
            .settings(&format!("session:{session_id}:subagents"))
            .await
        {
            if let Some(children) = raw_sub.get("children").and_then(Value::as_array) {
                for child in children {
                    if let Some(cid) = child.get("session_id").and_then(Value::as_str) {
                        session_ids.insert(cid.to_owned());
                    }
                }
            }
        }
    }

    let stored = load_library_state(state).await?;
    let mut combined: Vec<OutputAssetRecord> = stored
        .items
        .into_iter()
        .filter(|i| {
            i.session_id
                .as_deref()
                .is_some_and(|sid| session_ids.contains(sid))
                || i.parent_session_id.as_deref() == Some(session_id)
        })
        .collect();
    let mut seen: HashSet<(Option<String>, String)> = combined
        .iter()
        .map(|i| (i.session_id.clone(), i.path.clone()))
        .collect();

    for sid in &session_ids {
        let parent = (sid != session_id).then(|| session_id.to_owned());
        let agent = state
            .store
            .get_session(sid)
            .await
            .ok()
            .flatten()
            .map(|s| s.agent_id);
        for item in collect_extracted_session_outputs(state, sid, parent, agent).await {
            if seen.insert((item.session_id.clone(), item.path.clone())) {
                combined.push(item);
            }
        }
    }

    let (counts, items) = filter_outputs(
        combined,
        query.q.as_deref(),
        query.kind.as_deref(),
        None,
        query.limit.unwrap_or(100),
    );

    Ok(json!({
        "session_id": session_id,
        "count": items.len(),
        "facet_counts": counts,
        "items": items,
    }))
}

#[derive(Deserialize)]
pub(crate) struct RegisterOutputInput {
    pub(crate) title: String,
    pub(crate) path: String,
    #[serde(default)]
    pub(crate) kind: Option<OutputAssetKind>,
    #[serde(default)]
    pub(crate) preview_url: Option<String>,
    #[serde(default)]
    pub(crate) mime_type: Option<String>,
    #[serde(default)]
    pub(crate) size_bytes: Option<u64>,
    #[serde(default)]
    pub(crate) duration_ms: Option<u64>,
    #[serde(default)]
    pub(crate) parent_session_id: Option<String>,
    #[serde(default)]
    pub(crate) session_title: Option<String>,
    #[serde(default)]
    pub(crate) message_id: Option<String>,
    #[serde(default)]
    pub(crate) turn_index: Option<u64>,
    #[serde(default)]
    pub(crate) agent_id: Option<String>,
    #[serde(default)]
    pub(crate) issue_id: Option<String>,
    #[serde(default)]
    pub(crate) snippet: Option<String>,
    #[serde(default)]
    pub(crate) metadata: BTreeMap<String, Value>,
}

async fn register_session_output_handler(
    ScopedState(state): ScopedState,
    principal: Option<Extension<Principal>>,
    Path(session_id): Path<String>,
    Json(input): Json<RegisterOutputInput>,
) -> Result<(StatusCode, Json<Value>), ServerError> {
    let out = register_session_output(&state, principal.as_deref(), &session_id, input).await?;
    Ok((StatusCode::CREATED, Json(out)))
}

pub(crate) async fn register_session_output(
    state: &AppState,
    principal: Option<&Principal>,
    session_id: &str,
    input: RegisterOutputInput,
) -> Result<Value, ServerError> {
    let p = principal.cloned().ok_or(ServerError::Unauthorized)?;
    if !p
        .scopes
        .iter()
        .any(|s| matches!(s.as_str(), "*" | "account:write"))
    {
        return Err(ServerError::Forbidden);
    }
    let path = input.path.trim().to_owned();
    let title = input.title.trim().to_owned();
    if path.is_empty() || title.is_empty() {
        return Err(ServerError::InvalidRequest(
            "output title and path are required".into(),
        ));
    }
    let kind = input
        .kind
        .unwrap_or_else(|| OutputAssetKind::from_path_or_mime(&path, input.mime_type.as_deref()));

    let resolved_issue = if let Some(iid) = input
        .issue_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        issues::resolve_issue_key(state, iid)
            .await
            .or_else(|| Some((iid.to_owned(), iid.to_owned())))
    } else {
        issues::find_issue_for_session(state, session_id).await
    };

    let ts = now();
    let record = OutputAssetRecord {
        id: format!("out_{}", Uuid::new_v4().simple()),
        kind,
        title: title.clone(),
        path: path.clone(),
        preview_url: input.preview_url.clone(),
        mime_type: input.mime_type.clone(),
        size_bytes: input.size_bytes,
        duration_ms: input.duration_ms,
        session_id: Some(session_id.to_owned()),
        parent_session_id: input.parent_session_id.clone(),
        session_title: input.session_title.clone(),
        message_id: input.message_id.clone(),
        turn_index: input.turn_index,
        agent_id: input.agent_id.clone(),
        issue_id: resolved_issue.as_ref().map(|(id, _)| id.clone()),
        issue_key: resolved_issue.as_ref().map(|(_, k)| k.clone()),
        snippet: input.snippet.clone(),
        metadata: input.metadata.clone(),
        created_at: ts.clone(),
    };

    let saved = save_output_record(state, record).await?;

    if let Some((iid, _)) = resolved_issue {
        issues::attach_output_asset(
            state,
            &iid,
            IssueArtifactLink {
                output_id: saved.id.clone(),
                kind: saved.kind.as_str().to_owned(),
                title: saved.title.clone(),
                path: saved.path.clone(),
                preview_url: saved.preview_url.clone(),
                session_id: saved.session_id.clone(),
                message_id: saved.message_id.clone(),
                created_at: ts,
            },
        )
        .await;
    }

    accounts::record_audit(
        state,
        &p,
        "library.register_output",
        &saved.id,
        AuditOutcome::Allowed,
        BTreeMap::from([
            ("kind".into(), json!(saved.kind.as_str())),
            ("session_id".into(), json!(session_id)),
        ]),
    )
    .await;

    Ok(json!({ "output": saved }))
}
