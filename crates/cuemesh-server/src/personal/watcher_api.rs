//! HTTP surface for zero-token script watchers.

use super::script_watcher;
use super::types::ScriptWatcherItem;
use super::workspace::{ensure_workspace_dirs, workspace_root};
use crate::{AppState, ServerError};
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::Json;
use serde::Deserialize;
use serde_json::{json, Value};

pub(crate) async fn list_watchers(
    State(state): State<AppState>,
    Path(agent_id): Path<String>,
) -> Result<Json<Value>, ServerError> {
    let root = workspace_root(&state, &agent_id);
    ensure_workspace_dirs(&root)?;
    Ok(Json(json!({ "watchers": script_watcher::load_watchers(&root) })))
}

#[derive(Debug, Deserialize)]
pub(crate) struct SaveWatcherRequest {
    #[serde(default)]
    id: String,
    name: String,
    command: String,
    #[serde(default)]
    args: Vec<String>,
    #[serde(default)]
    schedule: Option<String>,
    #[serde(default = "default_interval")]
    interval_seconds: u64,
    #[serde(default)]
    working_dir: Option<String>,
    #[serde(default)]
    env: std::collections::BTreeMap<String, String>,
    #[serde(default = "default_timeout")]
    timeout_seconds: u64,
    #[serde(default = "default_true")]
    single_flight: bool,
    #[serde(default = "default_backoff")]
    max_backoff_seconds: u64,
    #[serde(default)]
    wake_agent: bool,
    #[serde(default = "default_true")]
    enabled: bool,
}

fn default_interval() -> u64 {
    60
}
fn default_timeout() -> u64 {
    30
}
fn default_backoff() -> u64 {
    600
}
fn default_true() -> bool {
    true
}

pub(crate) async fn save_watcher(
    State(state): State<AppState>,
    Path(agent_id): Path<String>,
    Json(req): Json<SaveWatcherRequest>,
) -> Result<(StatusCode, Json<ScriptWatcherItem>), ServerError> {
    let item = ScriptWatcherItem {
        id: req.id,
        name: req.name,
        command: req.command,
        args: req.args,
        schedule: req.schedule,
        interval_seconds: req.interval_seconds,
        working_dir: req.working_dir,
        env: req.env,
        timeout_seconds: req.timeout_seconds,
        single_flight: req.single_flight,
        max_backoff_seconds: req.max_backoff_seconds,
        wake_agent: req.wake_agent,
        enabled: req.enabled,
        created_at: String::new(),
        last_run: None,
    };
    let saved = script_watcher::save_watcher(&state, &agent_id, item).await?;
    Ok((StatusCode::OK, Json(saved)))
}

pub(crate) async fn delete_watcher(
    State(state): State<AppState>,
    Path((agent_id, watcher_id)): Path<(String, String)>,
) -> Result<Json<Value>, ServerError> {
    script_watcher::delete_watcher(&state, &agent_id, &watcher_id).await?;
    Ok(Json(json!({ "ok": true })))
}

#[derive(Debug, Deserialize)]
pub(crate) struct EnabledRequest {
    enabled: bool,
}

pub(crate) async fn set_watcher_enabled(
    State(state): State<AppState>,
    Path((agent_id, watcher_id)): Path<(String, String)>,
    Json(req): Json<EnabledRequest>,
) -> Result<Json<Value>, ServerError> {
    let item = script_watcher::set_watcher_enabled(
        &state, &agent_id, &watcher_id, req.enabled,
    )
    .await?;
    Ok(Json(json!({ "ok": true, "watcher": item })))
}

pub(crate) async fn run_watcher(
    State(state): State<AppState>,
    Path((agent_id, watcher_id)): Path<(String, String)>,
) -> Result<Json<Value>, ServerError> {
    let root = workspace_root(&state, &agent_id);
    let watcher = script_watcher::load_watchers(&root)
        .into_iter()
        .find(|w| w.id == watcher_id)
        .ok_or_else(|| ServerError::NotFound(watcher_id.clone()))?;
    let outcome = script_watcher::run_watcher(&state, &agent_id, &watcher).await?;
    let emitted = serde_json::to_value(&outcome.result).unwrap_or(json!("no_change"));
    Ok(Json(json!({
        "ok": true,
        "watcher_id": watcher_id,
        "status": outcome.error.as_deref().unwrap_or("ok"),
        "result": emitted,
        "events": script_watcher::read_events(&root, &watcher_id),
    })))
}

pub(crate) async fn watcher_events(
    State(state): State<AppState>,
    Path((agent_id, watcher_id)): Path<(String, String)>,
) -> Result<Json<Value>, ServerError> {
    let root = workspace_root(&state, &agent_id);
    // An unknown watcher id has no log; return an empty list rather than 404 so
    // a freshly created watcher can be polled immediately.
    Ok(Json(json!({
        "watcher_id": watcher_id,
        "events": script_watcher::read_events(&root, &watcher_id),
    })))
}

/// Validate a script result without running it. Useful for authors iterating
/// on the structured stdout protocol from the desktop app.
pub(crate) async fn validate_result(Json(body): Json<Value>) -> Result<Json<Value>, ServerError> {
    let text = match body.get("stdout") {
        Some(Value::String(s)) => s.clone(),
        Some(value) => value.to_string(),
        None => {
            return Err(ServerError::InvalidRequest(
                "stdout is required".into(),
            ))
        }
    };
    let parsed = script_watcher::parse_result_for_api(&text)
        .map_err(ServerError::InvalidRequest)?;
    Ok(Json(json!({ "ok": true, "result": parsed })))
}
