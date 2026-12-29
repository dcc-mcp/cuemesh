//! Unified Issue Spine & Bidirectional External Bridge Protocol (`/api/v1/issues`).
//!
//! Unites:
//! - Native CueMesh Issues (`CM-xxx`) with extensible `metadata` (`BTreeMap<String, Value>`)
//! - Bidirectional Sync Bridges across 7 mainstream platforms (`jira`, `tapd`,
//!   `multica`, `ftrack`, `dcc-mcp-fpt`/`fpt-cli`, `kitsu`, `ayon`) + future plugins
//! - Explicit & optional auto-created bindings to main Agent threads, Codex-style
//!   named Subagents, Git Pull Requests (`linked_prs`), deliverable outputs
//!   (`linked_artifacts`), and PolicyGuard approvals (`Needs You`).
//! - Multi-surface friendly (`compact=true` projection for Mobile & DCC sidebars).

use crate::accounts::{self, ScopedState};
use crate::{now, subagents, work_trackers, AppState, ServerError};
use axum::extract::{Path, Query};
use axum::http::{HeaderMap, StatusCode};
use axum::routing::{delete, get, post};
use axum::{Extension, Json, Router};
use cuemesh_core::platform::{AuditOutcome, Principal};
use cuemesh_core::work_tracker::{
    AgentSessionState, ExternalIssueBinding, IssueArtifactLink, IssueBridgeCapabilities,
    IssueComment, IssuePrLink, IssueRecord, IssueSessionBinding, SyncDirection, SyncState,
    WorkFolder, WorkItemKind, WorkStatusState,
};
use cuemesh_persist::{issues::IssueSelection, PersistError};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashSet};
use uuid::Uuid;

pub(crate) fn routes() -> Router<AppState> {
    Router::new()
        .route(
            "/api/v1/issues",
            get(list_issues_handler).post(create_issue_handler),
        )
        .route("/api/v1/issues/prs", get(list_prs_handler))
        .route("/api/v1/issues/import", post(import_external_handler))
        .route(
            "/api/v1/issues/{id}",
            get(get_issue_handler)
                .patch(patch_issue_handler)
                .delete(delete_issue_handler),
        )
        .route("/api/v1/issues/{id}/sync", post(sync_issue_handler))
        .route("/api/v1/issues/{id}/sessions", post(bind_session_handler))
        .route("/api/v1/issues/{id}/prs", post(link_pr_handler))
        .route("/api/v1/issues/{id}/prs/{pr_id}", delete(unlink_pr_handler))
        .route("/api/v1/issues/{id}/comments", post(add_comment_handler))
        .route("/api/v1/issues/{id}/dispatch", post(dispatch_issue_handler))
}

type StoredIssuesState = cuemesh_persist::issues::IssueSnapshot;

async fn load_issues_state(state: &AppState) -> Result<StoredIssuesState, ServerError> {
    Ok(state.store.issue_snapshot(IssueSelection::All).await?)
}

async fn load_selected_issues(
    state: &AppState,
    ids: &[&str],
) -> Result<StoredIssuesState, ServerError> {
    Ok(state
        .store
        .issue_snapshot(IssueSelection::Ids(
            ids.iter().map(|s| (*s).to_owned()).collect(),
        ))
        .await?)
}

async fn mutate_issues_state<T, F>(
    state: &AppState,
    selection: IssueSelection,
    mutator: F,
) -> Result<T, ServerError>
where
    F: Fn(&mut StoredIssuesState) -> Result<T, ServerError>,
{
    for _ in 0..8 {
        let mut current = state.store.issue_snapshot(selection.clone()).await?;
        let before = current.records.clone();
        let outcome = mutator(&mut current)?;
        let changes = current
            .records
            .values()
            .filter(|r| before.get(&r.id) != Some(*r))
            .cloned()
            .collect();
        match state
            .store
            .commit_issues(current.revision, current.next_seq, changes)
            .await
        {
            Ok(()) => return Ok(outcome),
            Err(PersistError::StaleRevision) => continue,
            Err(err) => return Err(err.into()),
        }
    }
    Err(PersistError::Conflict("Issue state updated concurrently").into())
}

fn find_issue_id(state: &StoredIssuesState, id_or_key: &str) -> Option<String> {
    if state.records.contains_key(id_or_key) {
        return Some(id_or_key.to_owned());
    }
    let upper = id_or_key.trim().to_ascii_uppercase();
    state
        .records
        .values()
        .find(|rec| rec.key.eq_ignore_ascii_case(&upper))
        .map(|rec| rec.id.clone())
}

fn require_write(principal: Option<&Principal>) -> Result<Principal, ServerError> {
    let p = principal.cloned().ok_or(ServerError::Unauthorized)?;
    if !p
        .scopes
        .iter()
        .any(|s| matches!(s.as_str(), "*" | "account:write"))
    {
        return Err(ServerError::Forbidden);
    }
    Ok(p)
}

fn default_issue_kind() -> WorkItemKind {
    WorkItemKind::Issue
}
pub(crate) type ListIssuesQuery = cuemesh_persist::issues::IssueFilter;

use cuemesh_persist::issues::issue_project_name;

async fn list_issues_handler(
    ScopedState(state): ScopedState,
    Query(query): Query<ListIssuesQuery>,
) -> Result<Json<Value>, ServerError> {
    Ok(Json(list_issues(&state, query).await?))
}

pub(crate) async fn list_issues(
    state: &AppState,
    query: ListIssuesQuery,
) -> Result<Value, ServerError> {
    let page = state.store.issue_page(query.clone()).await?;
    let items = page.items;

    let subtask_counts = page.subtask_counts;
    let counts_by_status = page.counts.by_status;
    let project_counts = page.counts.projects;

    let compact = query.compact.unwrap_or(false);
    let rendered: Vec<Value> = if compact {
        items
            .iter()
            .map(|i| {
                json!({
                    "id": i.id,
                    "key": i.key,
                    "kind": i.kind,
                    "raw_type": i.raw_type,
                    "parent_id": i.parent_id,
                    "parent_key": i.parent_key,
                    "subtask_count": subtask_counts.get(&i.id).copied().unwrap_or(0),
                    "title": i.title,
                    "status_state": i.status_state,
                    "raw_status": i.raw_status,
                    "priority": i.priority,
                    "assignee": i.assignee,
                    "dcc_app": i.dcc_app,
                    "sources": i.external_bindings.iter().map(|b| json!({"tracker_id": b.tracker_id, "driver": b.driver, "external_key": b.external_key.as_deref().unwrap_or(&b.external_id), "sync_state": b.sync_state})).collect::<Vec<_>>(),
                    "session_count": i.bound_sessions.len(),
                    "pr_count": i.linked_prs.len(),
                    "artifact_count": i.linked_artifacts.len(),
                    "updated_at": i.updated_at,
                })
            })
            .collect()
    } else {
        items
            .iter()
            .map(|i| serde_json::to_value(i).unwrap_or(Value::Null))
            .collect()
    };

    let mut sources = vec![json!({
        "id": "local",
        "name": "CueMesh 本地工单",
        "driver": "local",
        "enabled": true,
        "bridge_capabilities": IssueBridgeCapabilities::for_driver("local"),
    })];
    if let Some(arr) = work_trackers::list_trackers(state)
        .get("trackers")
        .and_then(Value::as_array)
    {
        for t in arr {
            sources.push(t.clone());
        }
    }

    let projects: Vec<Value> = project_counts
        .into_iter()
        .map(|(name, count)| json!({ "name": name, "issue_count": count }))
        .collect();

    Ok(json!({
        "count": rendered.len(),
        "total": page.counts.total,
        "next_cursor": page.next_cursor,
        "compact": compact,
        "counts_by_status": counts_by_status,
        "sources": sources,
        "projects": projects,
        "items": rendered,
    }))
}

#[derive(Clone, Debug, Default, Deserialize)]
pub(crate) struct ListPrsQuery {
    #[serde(default)]
    pub(crate) status: Option<String>,
    #[serde(default)]
    pub(crate) ci_status: Option<String>,
    #[serde(default)]
    pub(crate) repo: Option<String>,
    #[serde(default)]
    pub(crate) q: Option<String>,
    #[serde(default)]
    pub(crate) limit: Option<usize>,
}

async fn list_prs_handler(
    ScopedState(state): ScopedState,
    Query(query): Query<ListPrsQuery>,
) -> Result<Json<Value>, ServerError> {
    Ok(Json(list_prs(&state, query).await?))
}

/// First-class PR index (`GET /api/v1/issues/prs`) powering Orca/Linear-style
/// `PR | Issues | Projects` tables and headless agent PR status inspection.
pub(crate) async fn list_prs(state: &AppState, query: ListPrsQuery) -> Result<Value, ServerError> {
    let stored = load_issues_state(state).await?;
    let mut rows: Vec<Value> = Vec::new();
    for issue in stored.records.values() {
        for pr in &issue.linked_prs {
            if let Some(st) = query
                .status
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"))
            {
                if !pr.status.eq_ignore_ascii_case(st) {
                    continue;
                }
            }
            if let Some(ci) = query
                .ci_status
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"))
            {
                if !pr.ci_status.eq_ignore_ascii_case(ci) {
                    continue;
                }
            }
            if let Some(repo) = query
                .repo
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                if !pr
                    .repo
                    .to_ascii_lowercase()
                    .contains(&repo.to_ascii_lowercase())
                {
                    continue;
                }
            }
            if let Some(q) = query.q.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                let mut matched = true;
                for tok in q.split_whitespace() {
                    let low = tok.to_ascii_lowercase();
                    if let Some(flag) = low.strip_prefix("is:") {
                        match flag {
                            "pr" => {}
                            "open" => {
                                if !pr.status.eq_ignore_ascii_case("open")
                                    && !pr.status.eq_ignore_ascii_case("draft")
                                {
                                    matched = false;
                                }
                            }
                            "merged" => {
                                if !pr.status.eq_ignore_ascii_case("merged") {
                                    matched = false;
                                }
                            }
                            "closed" => {
                                if !pr.status.eq_ignore_ascii_case("closed")
                                    && !pr.status.eq_ignore_ascii_case("merged")
                                {
                                    matched = false;
                                }
                            }
                            _ => {}
                        }
                    } else if !pr.title.to_ascii_lowercase().contains(&low)
                        && !pr.repo.to_ascii_lowercase().contains(&low)
                        && !issue.key.to_ascii_lowercase().contains(&low)
                        && !issue.title.to_ascii_lowercase().contains(&low)
                        && !pr
                            .branch
                            .as_deref()
                            .is_some_and(|b| b.to_ascii_lowercase().contains(&low))
                    {
                        matched = false;
                    }
                    if !matched {
                        break;
                    }
                }
                if !matched {
                    continue;
                }
            }
            rows.push(json!({
                "id": pr.id,
                "repo": pr.repo,
                "number": pr.number,
                "title": pr.title,
                "url": pr.url,
                "branch": pr.branch,
                "status": pr.status,
                "ci_status": pr.ci_status,
                "linked_at": pr.linked_at,
                "issue_id": issue.id,
                "issue_key": issue.key,
                "issue_title": issue.title,
                "issue_status": issue.status_state,
                "assignee": issue.assignee,
                "project": issue_project_name(issue),
                "updated_at": issue.updated_at,
            }));
        }
    }
    rows.sort_by(|a, b| {
        let ta = a.get("updated_at").and_then(Value::as_str).unwrap_or("");
        let tb = b.get("updated_at").and_then(Value::as_str).unwrap_or("");
        tb.cmp(ta)
    });
    rows.truncate(query.limit.unwrap_or(100).clamp(1, 200));
    Ok(json!({
        "count": rows.len(),
        "items": rows,
    }))
}

#[derive(Deserialize)]
pub(crate) struct CreateIssueInput {
    pub(crate) title: String,
    #[serde(default)]
    pub(crate) description: String,
    #[serde(default)]
    pub(crate) kind: Option<WorkItemKind>,
    #[serde(default)]
    pub(crate) raw_type: Option<String>,
    #[serde(default)]
    pub(crate) parent_id: Option<String>,
    #[serde(default)]
    pub(crate) parent_key: Option<String>,
    #[serde(default)]
    pub(crate) status: Option<String>,
    #[serde(default)]
    pub(crate) priority: Option<String>,
    #[serde(default)]
    pub(crate) assignee: Option<String>,
    #[serde(default)]
    pub(crate) dcc_app: Option<String>,
    #[serde(default)]
    pub(crate) task_type: Option<String>,
    #[serde(default)]
    pub(crate) folder: Option<WorkFolder>,
    #[serde(default)]
    pub(crate) labels: Vec<String>,
    #[serde(default)]
    pub(crate) external_binding: Option<ExternalIssueBinding>,
    #[serde(default)]
    pub(crate) session_binding: Option<IssueSessionBinding>,
    #[serde(default)]
    pub(crate) pr: Option<LinkPrInput>,
    #[serde(default)]
    pub(crate) metadata: BTreeMap<String, Value>,
    #[serde(default)]
    pub(crate) source_surface: Option<String>,
}

async fn create_issue_handler(
    ScopedState(state): ScopedState,
    principal: Option<Extension<Principal>>,
    Json(input): Json<CreateIssueInput>,
) -> Result<(StatusCode, Json<Value>), ServerError> {
    let out = create_issue(&state, principal.as_deref(), input).await?;
    Ok((StatusCode::CREATED, Json(out)))
}

pub(crate) async fn create_issue(
    state: &AppState,
    principal: Option<&Principal>,
    input: CreateIssueInput,
) -> Result<Value, ServerError> {
    let principal = require_write(principal)?;
    let title = input.title.trim().to_owned();
    if title.is_empty() || title.len() > 240 {
        return Err(ServerError::InvalidRequest(
            "issue title must be 1..=240 characters".into(),
        ));
    }
    let ts = now();
    let raw_status = input
        .status
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("todo")
        .to_owned();
    let status_state = WorkStatusState::normalize(&raw_status, None);

    let mut metadata = input.metadata;
    if let Some(surface) = input
        .source_surface
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        metadata
            .entry("source_surface".into())
            .or_insert_with(|| json!(surface));
    }

    let selection = IssueSelection::Ids(
        input
            .parent_id
            .iter()
            .chain(input.parent_key.iter())
            .cloned()
            .collect(),
    );
    let created = mutate_issues_state(state, selection, |st| {
        st.next_seq += 1;
        let id = format!("iss_{}", Uuid::new_v4().simple());
        let key = format!("CM-{}", st.next_seq);
        let mut external_bindings = Vec::new();
        if let Some(eb) = input.external_binding.clone() {
            external_bindings.push(eb);
        }
        let mut bound_sessions = Vec::new();
        if let Some(sb) = input.session_binding.clone() {
            bound_sessions.push(sb);
        }
        let mut linked_prs = Vec::new();
        if let Some(pr) = input.pr.clone() {
            linked_prs.push(IssuePrLink {
                id: format!("pr_{}", Uuid::new_v4().simple()),
                repo: pr.repo,
                number: pr.number,
                title: pr.title,
                url: pr.url,
                branch: pr.branch,
                status: pr.status.unwrap_or_else(|| "open".into()),
                ci_status: pr.ci_status.unwrap_or_else(|| "unknown".into()),
                linked_at: ts.clone(),
            });
        }
        let (resolved_parent_id, resolved_parent_key) = match input
            .parent_id
            .as_deref()
            .or(input.parent_key.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(pref) => {
                if let Some(pid) = find_issue_id(st, pref) {
                    let pkey = st.records.get(&pid).map(|r| r.key.clone());
                    (Some(pid), pkey)
                } else {
                    (
                        input.parent_id.clone(),
                        input.parent_key.clone().or_else(|| Some(pref.to_owned())),
                    )
                }
            }
            None => (None, None),
        };
        let raw_type = input
            .raw_type
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let effective_kind = input.kind.unwrap_or_else(|| {
            if let Some(rt) = raw_type.as_deref() {
                WorkItemKind::normalize(rt, false)
            } else if resolved_parent_id.is_some() {
                WorkItemKind::Subtask
            } else {
                default_issue_kind()
            }
        });
        let record = IssueRecord {
            id: id.clone(),
            key,
            kind: effective_kind,
            raw_type,
            parent_id: resolved_parent_id,
            parent_key: resolved_parent_key,
            title: title.clone(),
            description: input.description.clone(),
            status_state,
            raw_status: raw_status.clone(),
            priority: input.priority.clone().or_else(|| Some("medium".into())),
            assignee: input.assignee.clone(),
            dcc_app: input.dcc_app.clone(),
            task_type: input.task_type.clone(),
            folder: input.folder.clone(),
            labels: input.labels.clone(),
            external_bindings,
            bound_sessions,
            linked_prs,
            linked_artifacts: Vec::new(),
            comments: Vec::new(),
            metadata: metadata.clone(),
            created_at: ts.clone(),
            updated_at: ts.clone(),
        };
        st.records.insert(id, record.clone());
        Ok(record)
    })
    .await?;

    accounts::record_audit(
        state,
        &principal,
        "issue.create",
        &created.key,
        AuditOutcome::Allowed,
        BTreeMap::from([("issue_id".into(), json!(created.id))]),
    )
    .await;

    Ok(json!({ "issue": created }))
}

#[derive(Deserialize)]
pub(crate) struct ImportExternalInput {
    pub(crate) tracker_id: String,
    pub(crate) external_id: String,
    #[serde(default)]
    pub(crate) project: Option<String>,
    #[serde(default)]
    pub(crate) sync_direction: Option<SyncDirection>,
}

/// Promote / bind an external tracker WorkItem into a bidirectional CueMesh Issue (`CM-xxx`).
async fn import_external_handler(
    ScopedState(state): ScopedState,
    principal: Option<Extension<Principal>>,
    Json(input): Json<ImportExternalInput>,
) -> Result<Json<Value>, ServerError> {
    Ok(Json(
        import_external(&state, principal.as_deref(), input).await?,
    ))
}

fn resolve_local_parent(
    st: &StoredIssuesState,
    tracker_id: &str,
    item: &cuemesh_core::work_tracker::WorkItem,
) -> (Option<String>, Option<String>, bool) {
    if let Some(ext_parent) = item.parent_key.as_deref().or(item.parent_id.as_deref()) {
        if let Some(parent_rec) = st.records.values().find(|rec| {
            rec.external_bindings.iter().any(|b| {
                b.tracker_id == tracker_id
                    && (b.external_id == ext_parent
                        || b.external_key.as_deref() == Some(ext_parent))
            })
        }) {
            return (
                Some(parent_rec.id.clone()),
                Some(parent_rec.key.clone()),
                false,
            );
        }
        return (item.parent_id.clone(), item.parent_key.clone(), true);
    }
    (None, None, false)
}

fn binding_project(rec: &IssueRecord, binding: &ExternalIssueBinding) -> Option<String> {
    binding
        .raw_metadata
        .get("project")
        .or_else(|| rec.metadata.get("project"))
        .and_then(|v| {
            v.as_str()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .or_else(|| {
                    v.get("name")
                        .or_else(|| v.get("key"))
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_owned)
                })
        })
        .or_else(|| {
            rec.folder
                .as_ref()
                .map(|f| f.project.trim().to_owned())
                .filter(|s| !s.is_empty())
        })
}

pub(crate) async fn import_external(
    state: &AppState,
    principal: Option<&Principal>,
    input: ImportExternalInput,
) -> Result<Value, ServerError> {
    let principal = require_write(principal)?;
    let requested_project = input
        .project
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let mut item = work_trackers::get_item(
        state,
        &input.tracker_id,
        &input.external_id,
        requested_project.clone(),
    )
    .await?;
    if let Some(proj) = &requested_project {
        item.metadata
            .entry("project".into())
            .or_insert_with(|| json!(proj));
    }
    let canonical_external_id = item.external_id.clone();
    let driver = state
        .custom_runtimes
        .get(&input.tracker_id)
        .and_then(|s| {
            s.config
                .get("driver")
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
        .unwrap_or_else(|| "generic".into());
    let ts = now();

    let selection = IssueSelection::External {
        tracker: input.tracker_id.clone(),
        keys: std::iter::once(canonical_external_id.clone())
            .chain(item.parent_key.iter().chain(item.parent_id.iter()).cloned())
            .collect(),
    };
    let (record, existed) = mutate_issues_state(state, selection, |st| {
        let (resolved_parent_id, resolved_parent_key, parent_unresolved) =
            resolve_local_parent(st, &input.tracker_id, &item);
        if let Some(existing_id) = st
            .records
            .iter()
            .find(|(_, rec)| {
                rec.external_bindings.iter().any(|b| {
                    b.tracker_id == input.tracker_id && b.external_id == canonical_external_id
                })
            })
            .map(|(k, _)| k.clone())
        {
            if let Some(existing) = st.records.get_mut(&existing_id) {
                existing.kind = item.kind;
                existing.raw_type = item.raw_type.clone().or_else(|| existing.raw_type.clone());
                if resolved_parent_id.is_some() || resolved_parent_key.is_some() {
                    existing.parent_id = resolved_parent_id.or_else(|| existing.parent_id.clone());
                    existing.parent_key =
                        resolved_parent_key.or_else(|| existing.parent_key.clone());
                    if parent_unresolved {
                        existing
                            .metadata
                            .insert("external_parent_unresolved".into(), json!(true));
                    } else {
                        existing.metadata.remove("external_parent_unresolved");
                    }
                }
                existing.title = item.title.clone();
                existing.description = item.description.clone();
                existing.raw_status = item.raw_status.clone();
                existing.status_state = item.status_state;
                existing.assignee = item.assignee.clone().or_else(|| existing.assignee.clone());
                existing.priority = item.priority.clone().or_else(|| existing.priority.clone());
                existing.dcc_app = item.dcc_app.clone().or_else(|| existing.dcc_app.clone());
                existing.folder = item.folder.clone().or_else(|| existing.folder.clone());
                for (k, v) in &item.metadata {
                    existing.metadata.insert(k.clone(), v.clone());
                }
                for eb in &mut existing.external_bindings {
                    if eb.tracker_id == input.tracker_id && eb.external_id == canonical_external_id
                    {
                        eb.sync_state = SyncState::Synced;
                        eb.last_synced_at = Some(ts.clone());
                        eb.remote_status = Some(item.raw_status.clone());
                        for (k, v) in &item.metadata {
                            eb.raw_metadata.insert(k.clone(), v.clone());
                        }
                    }
                }
                existing.updated_at = ts.clone();
                return Ok((existing.clone(), true));
            }
        }

        st.next_seq += 1;
        let id = format!("iss_{}", Uuid::new_v4().simple());
        let key = format!("CM-{}", st.next_seq);
        let binding = ExternalIssueBinding {
            tracker_id: input.tracker_id.clone(),
            driver: driver.clone(),
            external_id: canonical_external_id.clone(),
            external_key: Some(canonical_external_id.clone()),
            url: item.url.clone(),
            sync_direction: input.sync_direction.unwrap_or(SyncDirection::Bidirectional),
            sync_state: SyncState::Synced,
            last_synced_at: Some(ts.clone()),
            remote_status: Some(item.raw_status.clone()),
            raw_metadata: item.metadata.clone(),
        };
        let mut bound_sessions = Vec::new();
        if let Some(s) = &item.agent_session {
            bound_sessions.push(IssueSessionBinding {
                session_id: s.session_id.clone(),
                parent_session_id: None,
                agent_id: s.agent_id.clone(),
                label: None,
                role: Some("dispatched".into()),
                relation: "dispatched".into(),
                state: s.state,
                bound_at: s.updated_at.clone(),
            });
        }
        let mut metadata = item.metadata.clone();
        if parent_unresolved {
            metadata.insert("external_parent_unresolved".into(), json!(true));
        }
        let record = IssueRecord {
            id: id.clone(),
            key,
            kind: item.kind,
            raw_type: item.raw_type.clone(),
            parent_id: resolved_parent_id,
            parent_key: resolved_parent_key,
            title: item.title.clone(),
            description: item.description.clone(),
            status_state: item.status_state,
            raw_status: item.raw_status.clone(),
            priority: item.priority.clone().or_else(|| Some("medium".into())),
            assignee: item.assignee.clone(),
            dcc_app: item.dcc_app.clone(),
            task_type: item.task_type.clone(),
            folder: item.folder.clone(),
            labels: item.labels.clone(),
            external_bindings: vec![binding],
            bound_sessions,
            linked_prs: Vec::new(),
            linked_artifacts: Vec::new(),
            comments: Vec::new(),
            metadata,
            created_at: ts.clone(),
            updated_at: ts.clone(),
        };
        st.records.insert(id, record.clone());
        Ok((record, false))
    })
    .await?;

    accounts::record_audit(
        state,
        &principal,
        "issue.import_external",
        &record.key,
        AuditOutcome::Allowed,
        BTreeMap::from([
            ("tracker_id".into(), json!(input.tracker_id)),
            ("external_id".into(), json!(input.external_id)),
            ("reused".into(), json!(existed)),
        ]),
    )
    .await;

    Ok(json!({
        "reused": existed,
        "issue": record,
    }))
}

async fn get_issue_handler(
    ScopedState(state): ScopedState,
    Path(id): Path<String>,
) -> Result<Json<Value>, ServerError> {
    Ok(Json(get_issue(&state, &id).await?))
}

pub(crate) async fn get_issue(state: &AppState, id: &str) -> Result<Value, ServerError> {
    let detail = state
        .store
        .issue_detail(id)
        .await
        .map_err(|err| match err {
            PersistError::NotFound(_) => ServerError::NotFound(format!("issue '{id}'")),
            err => err.into(),
        })?;
    let record = detail.issue;
    let related_approvals: Vec<Value> = detail
        .approvals
        .into_iter()
        .map(|a| {
            json!({
                "id": a.id,
                "status": a.status,
                "summary": a.summary,
                "session_id": a.session_id,
                "created_at": a.created_at,
            })
        })
        .collect();

    let subtasks: Vec<Value> = detail
        .subtasks
        .iter()
        .map(|child| {
            json!({
                "id": child.id,
                "key": child.key,
                "kind": child.kind,
                "raw_type": child.raw_type,
                "title": child.title,
                "status_state": child.status_state,
                "raw_status": child.raw_status,
                "priority": child.priority,
                "assignee": child.assignee,
                "updated_at": child.updated_at,
            })
        })
        .collect();

    Ok(json!({
        "issue": record,
        "subtasks": subtasks,
        "pending_approvals": related_approvals,
    }))
}

#[derive(Deserialize)]
pub(crate) struct PatchIssueInput {
    #[serde(default)]
    pub(crate) title: Option<String>,
    #[serde(default)]
    pub(crate) description: Option<String>,
    #[serde(default)]
    pub(crate) kind: Option<WorkItemKind>,
    #[serde(default)]
    pub(crate) raw_type: Option<String>,
    #[serde(default)]
    pub(crate) parent_id: Option<String>,
    #[serde(default)]
    pub(crate) status: Option<String>,
    #[serde(default)]
    pub(crate) priority: Option<String>,
    #[serde(default)]
    pub(crate) assignee: Option<String>,
    #[serde(default)]
    pub(crate) labels: Option<Vec<String>>,
    #[serde(default)]
    pub(crate) metadata: Option<BTreeMap<String, Value>>,
}

async fn patch_issue_handler(
    ScopedState(state): ScopedState,
    principal: Option<Extension<Principal>>,
    Path(id): Path<String>,
    Json(input): Json<PatchIssueInput>,
) -> Result<Json<Value>, ServerError> {
    Ok(Json(
        patch_issue(&state, principal.as_deref(), &id, input).await?,
    ))
}

async fn delete_issue_handler(
    ScopedState(state): ScopedState,
    principal: Option<Extension<Principal>>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ServerError> {
    Ok(Json(delete_issue(&state, principal.as_deref(), &id).await?))
}

pub(crate) async fn delete_issue(
    state: &AppState,
    principal: Option<&Principal>,
    id: &str,
) -> Result<Value, ServerError> {
    let principal = require_write(principal)?;
    for _ in 0..8 {
        let current = load_issues_state(state).await?;
        let resolved = find_issue_id(&current, id)
            .ok_or_else(|| ServerError::NotFound(format!("issue '{id}'")))?;
        let mut ids = vec![resolved.clone()];
        let mut seen = HashSet::from([resolved.clone()]);
        let mut cursor = 0;
        while cursor < ids.len() {
            let parent_id = ids[cursor].clone();
            let parent_key = current
                .records
                .get(&parent_id)
                .map(|record| record.key.as_str());
            for record in current.records.values() {
                let has_unresolved_external_parent = record
                    .metadata
                    .get("external_parent_unresolved")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let is_child = if record.parent_id.as_deref() == Some(parent_id.as_str()) {
                    true
                } else if !has_unresolved_external_parent {
                    // Preserve cascading deletion for native children linked only by parent_key,
                    // including native issues that also carry external bindings.
                    parent_key.is_some_and(|key| record.parent_key.as_deref() == Some(key))
                } else {
                    // Imported tracker issues retain unresolved external parent references in
                    // parent_key; never cascade-delete them merely because an unrelated local
                    // issue shares the same key.
                    false
                };
                if is_child && seen.insert(record.id.clone()) {
                    ids.push(record.id.clone());
                }
            }
            cursor += 1;
        }
        match state
            .store
            .delete_issues(current.revision, ids.clone())
            .await
        {
            Ok(()) => {
                accounts::record_audit(
                    state,
                    &principal,
                    "issue.delete",
                    &resolved,
                    AuditOutcome::Allowed,
                    BTreeMap::from([("count".into(), json!(ids.len()))]),
                )
                .await;
                return Ok(json!({ "deleted": true, "id": resolved, "count": ids.len() }));
            }
            Err(PersistError::StaleRevision) => continue,
            Err(err) => return Err(err.into()),
        }
    }
    Err(PersistError::Conflict("Issue state updated concurrently").into())
}

pub(crate) async fn patch_issue(
    state: &AppState,
    principal: Option<&Principal>,
    id: &str,
    input: PatchIssueInput,
) -> Result<Value, ServerError> {
    let principal = require_write(principal)?;
    let ts = now();
    let selection = IssueSelection::Ids(
        std::iter::once(id.to_owned())
            .chain(input.parent_id.iter().cloned())
            .collect(),
    );
    let updated = mutate_issues_state(state, selection, |st| {
        let resolved =
            find_issue_id(st, id).ok_or_else(|| ServerError::NotFound(format!("issue '{id}'")))?;
        let parent_lookup = input.parent_id.as_deref().map(|raw_pid| {
            let trimmed = raw_pid.trim();
            if trimmed.is_empty() {
                (None, None)
            } else if let Some(pid) = find_issue_id(st, trimmed) {
                let pkey = st.records.get(&pid).map(|r| r.key.clone());
                (Some(pid), pkey)
            } else {
                (Some(trimmed.to_owned()), Some(trimmed.to_owned()))
            }
        });
        let rec = st
            .records
            .get_mut(&resolved)
            .ok_or_else(|| ServerError::NotFound(format!("issue '{id}'")))?;
        if let Some(t) = input
            .title
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            rec.title = t.to_owned();
        }
        if let Some(d) = &input.description {
            rec.description = d.clone();
        }
        if let Some(rt) = &input.raw_type {
            let trimmed = rt.trim();
            rec.raw_type = (!trimmed.is_empty()).then(|| trimmed.to_owned());
            if input.kind.is_none() && !trimmed.is_empty() {
                rec.kind = WorkItemKind::normalize(trimmed, false);
            }
        }
        if let Some(k) = input.kind {
            rec.kind = k;
        }
        if let Some((pid, pkey)) = parent_lookup {
            if pid.as_deref() != Some(rec.id.as_str()) {
                rec.parent_id = pid;
                rec.parent_key = pkey;
                rec.metadata.remove("external_parent_unresolved");
            }
        }
        if let Some(st_raw) = input
            .status
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            rec.raw_status = st_raw.to_owned();
            rec.status_state = WorkStatusState::normalize(st_raw, None);
            for eb in &mut rec.external_bindings {
                if eb.sync_direction != SyncDirection::Pull {
                    eb.sync_state = SyncState::PendingPush;
                }
            }
        }
        if let Some(p) = &input.priority {
            rec.priority = (!p.trim().is_empty()).then(|| p.trim().to_owned());
        }
        if let Some(a) = &input.assignee {
            rec.assignee = (!a.trim().is_empty()).then(|| a.trim().to_owned());
        }
        if let Some(l) = &input.labels {
            rec.labels = l.clone();
        }
        if let Some(meta) = &input.metadata {
            for (k, v) in meta {
                rec.metadata.insert(k.clone(), v.clone());
            }
        }
        rec.updated_at = ts.clone();
        Ok(rec.clone())
    })
    .await?;

    accounts::record_audit(
        state,
        &principal,
        "issue.patch",
        &updated.key,
        AuditOutcome::Allowed,
        BTreeMap::from([("status".into(), json!(updated.raw_status))]),
    )
    .await;

    Ok(json!({ "issue": updated }))
}

#[derive(Deserialize)]
pub(crate) struct SyncIssueInput {
    #[serde(default)]
    pub(crate) tracker_id: Option<String>,
    #[serde(default)]
    pub(crate) direction: Option<SyncDirection>,
    #[serde(default = "default_true_bool")]
    pub(crate) dry_run: bool,
    #[serde(default)]
    pub(crate) status: Option<String>,
    #[serde(default)]
    pub(crate) approval_id: Option<String>,
}

fn default_true_bool() -> bool {
    true
}

fn resolve_sync_direction(
    binding_dir: SyncDirection,
    requested: Option<SyncDirection>,
) -> Result<SyncDirection, ServerError> {
    let dir = requested.unwrap_or(binding_dir);
    let permitted = match binding_dir {
        SyncDirection::Bidirectional => true,
        SyncDirection::Pull => dir == SyncDirection::Pull,
        SyncDirection::Push => dir == SyncDirection::Push,
    };
    if !permitted {
        return Err(ServerError::InvalidRequest(format!(
            "sync direction '{dir:?}' is not permitted by binding direction '{binding_dir:?}'"
        )));
    }
    Ok(dir)
}

async fn sync_issue_handler(
    ScopedState(state): ScopedState,
    principal: Option<Extension<Principal>>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(input): Json<SyncIssueInput>,
) -> Result<Json<Value>, ServerError> {
    Ok(Json(
        sync_issue(&state, principal.as_deref(), &headers, &id, input).await?,
    ))
}

pub(crate) async fn sync_issue(
    state: &AppState,
    principal: Option<&Principal>,
    headers: &HeaderMap,
    id: &str,
    input: SyncIssueInput,
) -> Result<Value, ServerError> {
    let _principal = require_write(principal)?;
    let stored = load_selected_issues(state, &[id]).await?;
    let resolved =
        find_issue_id(&stored, id).ok_or_else(|| ServerError::NotFound(format!("issue '{id}'")))?;
    let rec = stored
        .records
        .get(&resolved)
        .cloned()
        .ok_or_else(|| ServerError::NotFound(format!("issue '{id}'")))?;

    let binding = match input.tracker_id.as_deref() {
        Some(tid) => rec
            .external_bindings
            .iter()
            .find(|b| b.tracker_id == tid)
            .cloned(),
        None => rec.external_bindings.first().cloned(),
    }
    .ok_or_else(|| {
        ServerError::InvalidRequest("issue has no external tracker binding to sync".into())
    })?;

    let effective_direction = resolve_sync_direction(binding.sync_direction, input.direction)?;
    let project = binding_project(&rec, &binding);
    let initial_raw_status = rec.raw_status.clone();
    let initial_updated_at = rec.updated_at.clone();

    let mut pull_result = Value::Null;
    let mut push_result = Value::Null;
    let mut conflict_preserved = false;
    let mut local_persist_error: Option<String> = None;
    let ts = now();

    if matches!(
        effective_direction,
        SyncDirection::Pull | SyncDirection::Bidirectional
    ) {
        let remote = work_trackers::get_item(
            state,
            &binding.tracker_id,
            &binding.external_id,
            project.clone(),
        )
        .await?;
        pull_result = serde_json::to_value(&remote).unwrap_or(Value::Null);
        if !input.dry_run {
            let selection = IssueSelection::Ids(vec![resolved.clone()]);
            mutate_issues_state(state, selection, |st| {
                if let Some(target) = st.records.get_mut(&resolved) {
                    if effective_direction == SyncDirection::Pull {
                        target.raw_status = remote.raw_status.clone();
                        target.status_state = remote.status_state;
                    }
                    if let Some(eb) = target.external_bindings.iter_mut().find(|b| {
                        b.tracker_id == binding.tracker_id && b.external_id == binding.external_id
                    }) {
                        eb.remote_status = Some(remote.raw_status.clone());
                        eb.last_synced_at = Some(ts.clone());
                        if effective_direction == SyncDirection::Pull {
                            eb.sync_state = SyncState::Synced;
                        }
                    }
                    target.updated_at = ts.clone();
                }
                Ok(())
            })
            .await?;
        }
    }

    if matches!(
        effective_direction,
        SyncDirection::Push | SyncDirection::Bidirectional
    ) {
        let explicit_status = input
            .status
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let target_status = explicit_status
            .clone()
            .unwrap_or_else(|| rec.raw_status.clone());
        push_result = work_trackers::transition_item(
            state,
            principal,
            headers,
            &binding.tracker_id,
            &binding.external_id,
            work_trackers::TransitionInput {
                status: target_status.clone(),
                project: project.clone(),
                dry_run: input.dry_run,
                approval_id: input.approval_id.clone(),
            },
        )
        .await?;

        if push_result.get("executed").and_then(Value::as_bool) == Some(true) {
            let selection = IssueSelection::Ids(vec![resolved.clone()]);
            match mutate_issues_state(state, selection, |st| {
                let mut preserved = false;
                if let Some(target) = st.records.get_mut(&resolved) {
                    // Preserve any newer local status edit made while the push was
                    // in flight: record the confirmed remote status without
                    // clobbering local status or clearing PendingPush.
                    let local_changed_in_flight = target.raw_status != initial_raw_status
                        || (explicit_status.is_none()
                            && target.updated_at != initial_updated_at
                            && target.raw_status != target_status);
                    if local_changed_in_flight && target.raw_status != target_status {
                        preserved = true;
                        if let Some(eb) = target.external_bindings.iter_mut().find(|b| {
                            b.tracker_id == binding.tracker_id
                                && b.external_id == binding.external_id
                        }) {
                            eb.remote_status = Some(target_status.clone());
                            eb.last_synced_at = Some(ts.clone());
                            eb.sync_state = SyncState::PendingPush;
                        }
                    } else {
                        target.raw_status = target_status.clone();
                        target.status_state = WorkStatusState::normalize(&target_status, None);
                        if let Some(eb) = target.external_bindings.iter_mut().find(|b| {
                            b.tracker_id == binding.tracker_id
                                && b.external_id == binding.external_id
                        }) {
                            eb.remote_status = Some(target_status.clone());
                            eb.sync_state = SyncState::Synced;
                            eb.last_synced_at = Some(ts.clone());
                        }
                        target.updated_at = ts.clone();
                    }
                }
                Ok(preserved)
            })
            .await
            {
                Ok(preserved) => conflict_preserved = preserved,
                Err(err) => {
                    local_persist_error = Some(err.to_string());
                }
            }
        }
    }

    let fresh = load_selected_issues(state, &[id])
        .await?
        .records
        .remove(&resolved);

    let mut response = json!({
        "direction": effective_direction,
        "dry_run": input.dry_run,
        "tracker_id": binding.tracker_id,
        "external_id": binding.external_id,
        "pull": pull_result,
        "push": push_result,
        "conflict_preserved": conflict_preserved,
        "issue": fresh,
    });
    if let Some(err) = local_persist_error {
        response["partial_outcome"] = json!(true);
        response["local_persist_error"] = json!(err);
    }
    Ok(response)
}

#[derive(Deserialize)]
pub(crate) struct BindSessionInput {
    pub(crate) session_id: String,
    #[serde(default)]
    pub(crate) parent_session_id: Option<String>,
    pub(crate) agent_id: String,
    #[serde(default)]
    pub(crate) label: Option<String>,
    #[serde(default)]
    pub(crate) role: Option<String>,
    #[serde(default)]
    pub(crate) relation: Option<String>,
}

async fn bind_session_handler(
    ScopedState(state): ScopedState,
    principal: Option<Extension<Principal>>,
    Path(id): Path<String>,
    Json(input): Json<BindSessionInput>,
) -> Result<Json<Value>, ServerError> {
    Ok(Json(
        bind_session(&state, principal.as_deref(), &id, input).await?,
    ))
}

pub(crate) async fn bind_session(
    state: &AppState,
    principal: Option<&Principal>,
    id: &str,
    input: BindSessionInput,
) -> Result<Value, ServerError> {
    let _principal = require_write(principal)?;
    let ts = now();
    let selection = IssueSelection::Ids(vec![id.to_owned()]);
    let updated = mutate_issues_state(state, selection, |st| {
        let resolved =
            find_issue_id(st, id).ok_or_else(|| ServerError::NotFound(format!("issue '{id}'")))?;
        let rec = st
            .records
            .get_mut(&resolved)
            .ok_or_else(|| ServerError::NotFound(format!("issue '{id}'")))?;
        let binding = IssueSessionBinding {
            session_id: input.session_id.clone(),
            parent_session_id: input.parent_session_id.clone(),
            agent_id: input.agent_id.clone(),
            label: input.label.clone(),
            role: input.role.clone(),
            relation: input.relation.clone().unwrap_or_else(|| "primary".into()),
            state: AgentSessionState::Working,
            bound_at: ts.clone(),
        };
        if let Some(existing) = rec
            .bound_sessions
            .iter_mut()
            .find(|b| b.session_id == input.session_id)
        {
            *existing = binding;
        } else {
            rec.bound_sessions.push(binding);
        }
        rec.updated_at = ts.clone();
        Ok(rec.clone())
    })
    .await?;
    Ok(json!({ "issue": updated }))
}

#[derive(Clone, Deserialize)]
pub(crate) struct LinkPrInput {
    pub(crate) repo: String,
    pub(crate) number: u64,
    pub(crate) title: String,
    pub(crate) url: String,
    #[serde(default)]
    pub(crate) branch: Option<String>,
    #[serde(default)]
    pub(crate) status: Option<String>,
    #[serde(default)]
    pub(crate) ci_status: Option<String>,
}

async fn link_pr_handler(
    ScopedState(state): ScopedState,
    principal: Option<Extension<Principal>>,
    Path(id): Path<String>,
    Json(input): Json<LinkPrInput>,
) -> Result<Json<Value>, ServerError> {
    Ok(Json(
        link_pr(&state, principal.as_deref(), &id, input).await?,
    ))
}

pub(crate) async fn link_pr(
    state: &AppState,
    principal: Option<&Principal>,
    id: &str,
    input: LinkPrInput,
) -> Result<Value, ServerError> {
    let principal = require_write(principal)?;
    let ts = now();
    let selection = IssueSelection::Ids(vec![id.to_owned()]);
    let updated = mutate_issues_state(state, selection, |st| {
        let resolved =
            find_issue_id(st, id).ok_or_else(|| ServerError::NotFound(format!("issue '{id}'")))?;
        let rec = st
            .records
            .get_mut(&resolved)
            .ok_or_else(|| ServerError::NotFound(format!("issue '{id}'")))?;
        let pr = IssuePrLink {
            id: format!("pr_{}", Uuid::new_v4().simple()),
            repo: input.repo.trim().to_owned(),
            number: input.number,
            title: input.title.trim().to_owned(),
            url: input.url.trim().to_owned(),
            branch: input.branch.clone(),
            status: input.status.clone().unwrap_or_else(|| "open".into()),
            ci_status: input.ci_status.clone().unwrap_or_else(|| "unknown".into()),
            linked_at: ts.clone(),
        };
        if let Some(existing) = rec
            .linked_prs
            .iter_mut()
            .find(|p| p.repo.eq_ignore_ascii_case(&pr.repo) && p.number == pr.number)
        {
            existing.title = pr.title;
            existing.url = pr.url;
            existing.branch = pr.branch;
            existing.status = pr.status;
            existing.ci_status = pr.ci_status;
        } else {
            rec.linked_prs.push(pr);
        }
        rec.updated_at = ts.clone();
        Ok(rec.clone())
    })
    .await?;

    accounts::record_audit(
        state,
        &principal,
        "issue.link_pr",
        &updated.key,
        AuditOutcome::Allowed,
        BTreeMap::from([
            ("repo".into(), json!(input.repo)),
            ("pr_number".into(), json!(input.number)),
        ]),
    )
    .await;

    Ok(json!({ "issue": updated }))
}

async fn unlink_pr_handler(
    ScopedState(state): ScopedState,
    principal: Option<Extension<Principal>>,
    Path((id, pr_id)): Path<(String, String)>,
) -> Result<Json<Value>, ServerError> {
    Ok(Json(
        unlink_pr(&state, principal.as_deref(), &id, &pr_id).await?,
    ))
}

pub(crate) async fn unlink_pr(
    state: &AppState,
    principal: Option<&Principal>,
    id: &str,
    pr_id: &str,
) -> Result<Value, ServerError> {
    let _principal = require_write(principal)?;
    let ts = now();
    let selection = IssueSelection::Ids(vec![id.to_owned()]);
    let updated = mutate_issues_state(state, selection, |st| {
        let resolved =
            find_issue_id(st, id).ok_or_else(|| ServerError::NotFound(format!("issue '{id}'")))?;
        let rec = st
            .records
            .get_mut(&resolved)
            .ok_or_else(|| ServerError::NotFound(format!("issue '{id}'")))?;
        rec.linked_prs.retain(|p| p.id != pr_id);
        rec.updated_at = ts.clone();
        Ok(rec.clone())
    })
    .await?;
    Ok(json!({ "issue": updated }))
}

#[derive(Deserialize)]
pub(crate) struct AddCommentInput {
    pub(crate) body: String,
    #[serde(default)]
    pub(crate) author: Option<String>,
    #[serde(default)]
    pub(crate) sync_external: bool,
    #[serde(default = "default_true_bool")]
    pub(crate) dry_run: bool,
    #[serde(default)]
    pub(crate) approval_id: Option<String>,
}

async fn add_comment_handler(
    ScopedState(state): ScopedState,
    principal: Option<Extension<Principal>>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(input): Json<AddCommentInput>,
) -> Result<Json<Value>, ServerError> {
    Ok(Json(
        add_comment(&state, principal.as_deref(), &headers, &id, input).await?,
    ))
}

pub(crate) async fn add_comment(
    state: &AppState,
    principal: Option<&Principal>,
    headers: &HeaderMap,
    id: &str,
    input: AddCommentInput,
) -> Result<Value, ServerError> {
    let p = require_write(principal)?;
    let body = input.body.trim().to_owned();
    if body.is_empty() {
        return Err(ServerError::InvalidRequest(
            "comment body cannot be empty".into(),
        ));
    }
    let ts = now();
    let author = input
        .author
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(&p.subject_id)
        .to_owned();

    let mut external_result = Value::Null;
    let stored = load_selected_issues(state, &[id]).await?;
    let resolved =
        find_issue_id(&stored, id).ok_or_else(|| ServerError::NotFound(format!("issue '{id}'")))?;
    let rec_opt = stored.records.get(&resolved);
    let first_ext = rec_opt.and_then(|r| {
        r.external_bindings
            .first()
            .cloned()
            .map(|b| (binding_project(r, &b), b))
    });

    let mut synced_tracker = None;
    if input.sync_external {
        if let Some((proj, ext)) = first_ext {
            external_result = work_trackers::comment_item(
                state,
                principal,
                headers,
                &ext.tracker_id,
                &ext.external_id,
                work_trackers::CommentInput {
                    body: body.clone(),
                    project: proj,
                    dry_run: input.dry_run,
                    approval_id: input.approval_id.clone(),
                },
            )
            .await?;
            if external_result.get("executed").and_then(Value::as_bool) == Some(true) {
                synced_tracker = Some(ext.tracker_id);
            } else {
                // External sync returned a dry-run preview or requires PolicyGuard
                // approval; do not append a local comment yet so retrying with
                // `approval_id` will not create duplicate local comments.
                return Ok(json!({
                    "issue": rec_opt.cloned(),
                    "external_sync": external_result,
                    "local_comment_appended": false,
                }));
            }
        }
    }

    let selection = IssueSelection::Ids(vec![resolved.clone()]);
    let updated = mutate_issues_state(state, selection, |st| {
        let rec = st
            .records
            .get_mut(&resolved)
            .ok_or_else(|| ServerError::NotFound(format!("issue '{id}'")))?;
        rec.comments.push(IssueComment {
            id: format!("cmt_{}", Uuid::new_v4().simple()),
            author: author.clone(),
            body: body.clone(),
            created_at: ts.clone(),
            synced_to_tracker: synced_tracker.clone(),
        });
        rec.updated_at = ts.clone();
        Ok(rec.clone())
    })
    .await?;

    Ok(json!({
        "issue": updated,
        "external_sync": external_result,
    }))
}

#[derive(Deserialize)]
pub(crate) struct DispatchIssueInput {
    #[serde(default)]
    pub(crate) parent_session_id: Option<String>,
    #[serde(default)]
    pub(crate) agent_id: Option<String>,
    #[serde(default)]
    pub(crate) label: Option<String>,
    #[serde(default)]
    pub(crate) role: Option<String>,
    #[serde(default)]
    pub(crate) model: Option<String>,
    #[serde(default)]
    pub(crate) effort: Option<String>,
    #[serde(default)]
    pub(crate) strict_model: bool,
    #[serde(default = "default_true_bool")]
    pub(crate) open_in_pane: bool,
    #[serde(default)]
    pub(crate) prompt: Option<String>,
}

async fn dispatch_issue_handler(
    ScopedState(state): ScopedState,
    principal: Option<Extension<Principal>>,
    Path(id): Path<String>,
    Json(input): Json<DispatchIssueInput>,
) -> Result<Json<Value>, ServerError> {
    Ok(Json(
        dispatch_issue(&state, principal.as_deref(), &id, input).await?,
    ))
}

pub(crate) async fn dispatch_issue(
    state: &AppState,
    principal: Option<&Principal>,
    id: &str,
    input: DispatchIssueInput,
) -> Result<Value, ServerError> {
    let principal = require_write(principal)?;
    let stored = load_selected_issues(state, &[id]).await?;
    let resolved =
        find_issue_id(&stored, id).ok_or_else(|| ServerError::NotFound(format!("issue '{id}'")))?;
    let rec = stored
        .records
        .get(&resolved)
        .cloned()
        .ok_or_else(|| ServerError::NotFound(format!("issue '{id}'")))?;

    let task = input
        .prompt
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .unwrap_or_else(|| format!("[{}] {}\n{}", rec.key, rec.title, rec.description));
    let label = input
        .label
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .unwrap_or_else(|| format!("Worker-{}", rec.key));

    let spawned = subagents::spawn_named_subagent(
        state,
        subagents::SpawnNamedSubagentRequest {
            parent_session_id: input.parent_session_id.clone(),
            agent_id: input.agent_id.unwrap_or_else(|| "auto".into()),
            label: label.clone(),
            task,
            role: input.role.clone().or_else(|| rec.task_type.clone()),
            instructions: None,
            skill_ids: Vec::new(),
            model: input.model.clone(),
            effort: input.effort.clone(),
            strict_model: input.strict_model,
            open_in_pane: input.open_in_pane,
            key: None,
            parent_run_id: None,
            issue_id: Some(rec.id.clone()),
            auto_create_issue: false,
            runtime_fallback: None,
        },
    )
    .await?;

    let fresh = load_selected_issues(state, &[id])
        .await?
        .records
        .remove(&resolved);

    accounts::record_audit(
        state,
        &principal,
        "issue.dispatch",
        &rec.key,
        AuditOutcome::Allowed,
        BTreeMap::from([("label".into(), json!(label))]),
    )
    .await;

    Ok(json!({
        "issue": fresh,
        "dispatch": spawned,
    }))
}

pub(crate) async fn counts_summary(state: &AppState) -> Value {
    match state.store.issue_counts().await {
        Ok(counts) => json!({"total": counts.total, "counts_by_status": counts.by_status}),
        Err(_) => json!({ "total": 0 }),
    }
}

// ---------------------------------------------------------------------------
// Internal helpers called by `subagents.rs` and `library.rs`
// ---------------------------------------------------------------------------

pub(crate) async fn resolve_issue_key(
    state: &AppState,
    id_or_key: &str,
) -> Option<(String, String)> {
    let stored = load_selected_issues(state, &[id_or_key]).await.ok()?;
    let resolved = find_issue_id(&stored, id_or_key)?;
    stored
        .records
        .get(&resolved)
        .map(|rec| (rec.id.clone(), rec.key.clone()))
}

pub(crate) async fn find_issue_for_session(
    state: &AppState,
    session_id: &str,
) -> Option<(String, String)> {
    let stored = state
        .store
        .issue_snapshot(IssueSelection::Session(session_id.to_owned()))
        .await
        .ok()?;
    stored
        .records
        .values()
        .next()
        .map(|rec| (rec.id.clone(), rec.key.clone()))
}

pub(crate) async fn validate_issue_exists(
    state: &AppState,
    id_or_key: &str,
) -> Result<(String, String), ServerError> {
    let trimmed = id_or_key.trim();
    if trimmed.is_empty() {
        return Err(ServerError::InvalidRequest(
            "issue_id cannot be empty".into(),
        ));
    }
    let stored = load_selected_issues(state, &[trimmed]).await?;
    let resolved = find_issue_id(&stored, trimmed)
        .ok_or_else(|| ServerError::NotFound(format!("issue '{trimmed}'")))?;
    let rec = stored
        .records
        .get(&resolved)
        .ok_or_else(|| ServerError::NotFound(format!("issue '{trimmed}'")))?;
    Ok((rec.id.clone(), rec.key.clone()))
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn bind_or_create_for_subagent(
    state: &AppState,
    explicit_issue_id: Option<&str>,
    auto_create: bool,
    parent_session_id: &str,
    child_session_id: &str,
    agent_id: &str,
    label: &str,
    role: Option<&str>,
    task_title: &str,
) -> Result<Option<(String, String)>, ServerError> {
    let explicit = explicit_issue_id
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let target_id = if let Some(id) = explicit.clone() {
        Some(id)
    } else if let Some((existing_id, _)) = find_issue_for_session(state, parent_session_id).await {
        Some(existing_id)
    } else {
        None
    };

    if target_id.is_none() && !auto_create {
        return Ok(None);
    }

    let ts = now();
    let binding = IssueSessionBinding {
        session_id: child_session_id.to_owned(),
        parent_session_id: Some(parent_session_id.to_owned()),
        agent_id: agent_id.to_owned(),
        label: Some(label.to_owned()),
        role: role.map(str::to_owned),
        relation: "subagent".into(),
        state: AgentSessionState::Working,
        bound_at: ts.clone(),
    };

    let selection = IssueSelection::Ids(target_id.iter().cloned().collect());
    mutate_issues_state(state, selection, |st| {
        if let Some(tid) = &target_id {
            if let Some(resolved) = find_issue_id(st, tid) {
                if let Some(rec) = st.records.get_mut(&resolved) {
                    if !rec
                        .bound_sessions
                        .iter()
                        .any(|b| b.session_id == child_session_id)
                    {
                        rec.bound_sessions.push(binding.clone());
                    }
                    if rec.status_state == WorkStatusState::NotStarted {
                        rec.status_state = WorkStatusState::InProgress;
                        rec.raw_status = "in_progress".into();
                    }
                    rec.updated_at = ts.clone();
                    return Ok(Some((rec.id.clone(), rec.key.clone())));
                }
            }
            if explicit.is_some() && !auto_create {
                return Err(ServerError::NotFound(format!("issue '{tid}'")));
            }
        }
        if !auto_create {
            return Ok(None);
        }
        st.next_seq += 1;
        let id = format!("iss_{}", Uuid::new_v4().simple());
        let key = format!("CM-{}", st.next_seq);
        let clean_title: String = task_title
            .lines()
            .next()
            .unwrap_or(label)
            .trim()
            .chars()
            .take(120)
            .collect();
        let rec = IssueRecord {
            id: id.clone(),
            key: key.clone(),
            kind: WorkItemKind::Task,
            raw_type: Some("Task".into()),
            parent_id: None,
            parent_key: None,
            title: if clean_title.is_empty() {
                format!("Subagent task: {label}")
            } else {
                clean_title
            },
            description: task_title.to_owned(),
            status_state: WorkStatusState::InProgress,
            raw_status: "in_progress".into(),
            priority: Some("medium".into()),
            assignee: Some(label.to_owned()),
            dcc_app: None,
            task_type: role.map(str::to_owned),
            folder: None,
            labels: vec!["auto-subagent".into()],
            external_bindings: Vec::new(),
            bound_sessions: vec![binding.clone()],
            linked_prs: Vec::new(),
            linked_artifacts: Vec::new(),
            comments: Vec::new(),
            metadata: BTreeMap::from([("auto_created_by".into(), json!("subagent_assign"))]),
            created_at: ts.clone(),
            updated_at: ts.clone(),
        };
        st.records.insert(id.clone(), rec);
        Ok(Some((id, key)))
    })
    .await
}

pub(crate) async fn attach_output_asset(
    state: &AppState,
    issue_id_or_key: &str,
    link: IssueArtifactLink,
) {
    let ts = now();
    let selection = IssueSelection::Ids(vec![issue_id_or_key.to_owned()]);
    let _ = mutate_issues_state(state, selection, |st| {
        if let Some(resolved) = find_issue_id(st, issue_id_or_key) {
            if let Some(rec) = st.records.get_mut(&resolved) {
                if !rec
                    .linked_artifacts
                    .iter()
                    .any(|a| a.output_id == link.output_id || a.path == link.path)
                {
                    rec.linked_artifacts.push(link.clone());
                    rec.updated_at = ts.clone();
                }
            }
        }
        Ok(())
    })
    .await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use cuemesh_core::Directory;
    use cuemesh_manifest::ManifestSet;
    use cuemesh_persist::{SqliteStore, Store};
    use std::fs;
    use std::sync::Arc;
    use tempfile::tempdir;

    const TEST_TEAM_YAML: &str = r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata:
  name: issues-delete-unit-test
agents:
  - id: claude-lead
    type: claude
    role: lead
    tags: [coding]
    entrypoints:
      acp:
        command: ["claude"]
        protocol: claude-cli
    capabilities:
      sessions: supported
      acp: supported
"#;

    #[tokio::test]
    async fn delete_issue_rejects_missing_and_read_only_principals() {
        let dir = tempdir().expect("tempdir");
        let manifest_dir = dir.path().join("manifests");
        fs::create_dir_all(&manifest_dir).unwrap();
        fs::write(manifest_dir.join("team.cuemesh.yaml"), TEST_TEAM_YAML).unwrap();

        let set = ManifestSet::load(&manifest_dir).expect("load manifests");
        let store = Arc::new(SqliteStore::open(&dir.path().join("cuemesh.db")).expect("sqlite"));
        store.migrate().await.expect("migrate");
        let state = AppState::new(Directory::new(set), store, "local", "127.0.0.1:4318", None)
            .expect("state")
            .with_manifest_directory(manifest_dir);

        let writer = Principal::local_owner();
        let created = create_issue(
            &state,
            Some(&writer),
            CreateIssueInput {
                title: "Protected issue".into(),
                description: String::new(),
                kind: None,
                raw_type: None,
                parent_id: None,
                parent_key: None,
                status: None,
                priority: None,
                assignee: None,
                dcc_app: None,
                task_type: None,
                folder: None,
                labels: Vec::new(),
                external_binding: None,
                session_binding: None,
                pr: None,
                metadata: BTreeMap::new(),
                source_surface: None,
            },
        )
        .await
        .expect("create issue");
        let key = created["issue"]["key"].as_str().unwrap().to_owned();

        let err = delete_issue(&state, None, &key)
            .await
            .expect_err("missing principal must be unauthorized");
        assert!(matches!(err, ServerError::Unauthorized));

        let read_only = Principal {
            scopes: vec!["account:read".into()],
            ..Principal::local_owner()
        };
        let err = delete_issue(&state, Some(&read_only), &key)
            .await
            .expect_err("read-only principal must be forbidden");
        assert!(matches!(err, ServerError::Forbidden));

        let still_there = get_issue(&state, &key).await.expect("issue still exists");
        assert_eq!(still_there["issue"]["key"], key);
    }
}
