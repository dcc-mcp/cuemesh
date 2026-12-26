//! Global user-facing schedules, countdown reminders, and delayed actions.
//!
//! Stored per account as atomic JSON beside the personal workspace root so
//! schedules survive restarts across `dcc-skydive`, desktop, and CLI clients.
//! Events are broadcast over SSE on `GET /api/v1/schedules/events`.

use std::convert::Infallible;
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::time::Duration;

use axum::extract::Path as AxumPath;
use axum::http::StatusCode;
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::Json;
use chrono::{DateTime, Local, Utc};
use futures_util::stream::Stream;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::mpsc;
use uuid::Uuid;

use crate::accounts::ScopedState;
use crate::personal::scheduler::matches_cron_5field;
use crate::personal::workspace::personal_base_dir;
use crate::{now, AppState, ServerError};

const MAX_DELAY_SECONDS: u64 = 31_536_000;
const MAX_STORED_SCHEDULES: usize = 50;
const MAX_TITLE_CHARS: usize = 48;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScheduleKind {
    #[default]
    Remind,
    Execute,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScheduleStatus {
    #[default]
    Pending,
    Fired,
    Cancelled,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UserSchedule {
    pub id: String,
    pub title: String,
    #[serde(default)]
    pub kind: ScheduleKind,
    pub prompt: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_app: Option<String>,
    #[serde(default)]
    pub requires_confirm: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cron: Option<String>,
    #[serde(default)]
    pub one_shot: bool,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default)]
    pub status: ScheduleStatus,
    pub created_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_fired_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_minute_key: Option<String>,
    #[serde(default)]
    pub fire_count: u64,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Deserialize)]
pub struct CreateUserScheduleRequest {
    pub title: Option<String>,
    pub kind: Option<ScheduleKind>,
    pub prompt: String,
    pub target_app: Option<String>,
    pub requires_confirm: Option<bool>,
    pub delay_seconds: Option<u64>,
    pub run_at: Option<String>,
    pub cron: Option<String>,
    pub one_shot: Option<bool>,
}

pub(crate) struct UserSchedulesHandle {
    task: tokio::task::JoinHandle<()>,
}

impl UserSchedulesHandle {
    pub(crate) async fn shutdown(self) {
        let mut task = self.task;
        if tokio::time::timeout(Duration::from_millis(1500), &mut task)
            .await
            .is_err()
        {
            task.abort();
            let _ = tokio::time::timeout(Duration::from_millis(200), task).await;
        }
    }
}

fn sanitize_id(raw: &str) -> String {
    let cleaned: String = raw
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    if cleaned.is_empty() {
        "default".to_string()
    } else {
        cleaned
    }
}

fn schedules_file_path(state: &AppState) -> PathBuf {
    let base = personal_base_dir(state);
    let root = base
        .parent()
        .map(|p| p.join("user_schedules"))
        .unwrap_or_else(|| base.join("user_schedules"));
    root.join(format!("{}.json", sanitize_id(&state.account_id)))
}

fn load_from_path(path: &Path) -> Result<Vec<UserSchedule>, ServerError> {
    let raw = match fs::read_to_string(path) {
        Ok(raw) => raw,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
        Err(err) => {
            return Err(ServerError::Unavailable(format!(
                "read user schedules file: {err}"
            )));
        }
    };
    serde_json::from_str::<Vec<UserSchedule>>(&raw)
        .map_err(|err| ServerError::Unavailable(format!("parse user schedules file: {err}")))
}

fn save_to_path(path: &Path, items: &[UserSchedule]) -> Result<(), ServerError> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)
            .map_err(|e| ServerError::Unavailable(format!("create user_schedules dir: {e}")))?;
    }
    let tmp = path.with_extension("json.tmp");
    let data = serde_json::to_vec_pretty(items)?;
    fs::write(&tmp, data)
        .map_err(|e| ServerError::Unavailable(format!("write user schedules tmp: {e}")))?;
    if let Err(err) = fs::rename(&tmp, path) {
        let _ = fs::remove_file(&tmp);
        return Err(ServerError::Unavailable(format!(
            "rename user schedules file: {err}"
        )));
    }
    Ok(())
}

fn sort_schedules(items: &mut [UserSchedule]) {
    items.sort_by(|a, b| {
        let rank = |s: ScheduleStatus| match s {
            ScheduleStatus::Pending => 0u8,
            ScheduleStatus::Fired => 1u8,
            ScheduleStatus::Cancelled => 2u8,
        };
        let ra = rank(a.status);
        let rb = rank(b.status);
        if ra != rb {
            return ra.cmp(&rb);
        }
        if a.status == ScheduleStatus::Pending {
            match (&a.run_at, &b.run_at) {
                (Some(at_a), Some(at_b)) => at_a.cmp(at_b),
                (Some(_), None) => std::cmp::Ordering::Less,
                (None, Some(_)) => std::cmp::Ordering::Greater,
                (None, None) => a.created_at.cmp(&b.created_at),
            }
        } else {
            let ta = a.last_fired_at.as_deref().unwrap_or(&a.created_at);
            let tb = b.last_fired_at.as_deref().unwrap_or(&b.created_at);
            tb.cmp(ta)
        }
    });
}

/// Evict oldest terminal records when at capacity; never silently drop pending items.
fn trim_terminal_to_cap(items: &mut Vec<UserSchedule>) {
    while items.len() > MAX_STORED_SCHEDULES {
        let evict_idx = items
            .iter()
            .enumerate()
            .filter(|(_, item)| item.status != ScheduleStatus::Pending)
            .min_by(|(_, a), (_, b)| {
                let ta = a.last_fired_at.as_deref().unwrap_or(&a.created_at);
                let tb = b.last_fired_at.as_deref().unwrap_or(&b.created_at);
                ta.cmp(tb)
            })
            .map(|(idx, _)| idx);
        let Some(idx) = evict_idx else {
            break;
        };
        items.remove(idx);
    }
}

fn insert_with_cap(items: &mut Vec<UserSchedule>, item: UserSchedule) -> Result<(), ServerError> {
    if items.len() >= MAX_STORED_SCHEDULES {
        // Free room by evicting the oldest terminal record(s); refuse if all slots are pending.
        let evict_needed = items.len() + 1 - MAX_STORED_SCHEDULES;
        for _ in 0..evict_needed {
            let evict_idx = items
                .iter()
                .enumerate()
                .filter(|(_, existing)| existing.status != ScheduleStatus::Pending)
                .min_by(|(_, a), (_, b)| {
                    let ta = a.last_fired_at.as_deref().unwrap_or(&a.created_at);
                    let tb = b.last_fired_at.as_deref().unwrap_or(&b.created_at);
                    ta.cmp(tb)
                })
                .map(|(idx, _)| idx);
            let Some(idx) = evict_idx else {
                return Err(ServerError::Conflict(format!(
                    "maximum of {MAX_STORED_SCHEDULES} pending schedules reached"
                )));
            };
            items.remove(idx);
        }
    }
    items.insert(0, item);
    sort_schedules(items);
    Ok(())
}

fn default_title(prompt: &str) -> String {
    let trimmed = prompt.trim();
    let mut chars = trimmed.chars();
    let out: String = chars.by_ref().take(MAX_TITLE_CHARS).collect();
    if chars.next().is_some() {
        format!("{out}…")
    } else {
        out
    }
}

fn build_schedule(
    req: CreateUserScheduleRequest,
    now_utc: DateTime<Utc>,
) -> Result<UserSchedule, ServerError> {
    let prompt = req.prompt.trim().to_string();
    if prompt.is_empty() {
        return Err(ServerError::InvalidRequest(
            "prompt must not be empty".into(),
        ));
    }

    let cron = req
        .cron
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    if let Some(ref expr) = cron {
        if !crate::automation_mcp::valid_cron(expr) {
            return Err(ServerError::InvalidRequest(
                "cron must be a valid 5-field expression".into(),
            ));
        }
    }

    let raw_run_at = req
        .run_at
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    if req.delay_seconds.is_some() && raw_run_at.is_some() {
        return Err(ServerError::InvalidRequest(
            "provide either delay_seconds or run_at, not both".into(),
        ));
    }

    let run_at = if let Some(delay) = req.delay_seconds {
        if delay == 0 || delay > MAX_DELAY_SECONDS {
            return Err(ServerError::InvalidRequest(format!(
                "delay_seconds must be between 1 and {MAX_DELAY_SECONDS}"
            )));
        }
        Some((now_utc + chrono::Duration::seconds(delay as i64)).to_rfc3339())
    } else if let Some(raw_at) = raw_run_at {
        let parsed = DateTime::parse_from_rfc3339(raw_at).map_err(|_| {
            ServerError::InvalidRequest("run_at must be a valid RFC3339 timestamp".into())
        })?;
        Some(parsed.with_timezone(&Utc).to_rfc3339())
    } else {
        None
    };

    if run_at.is_none() && cron.is_none() {
        return Err(ServerError::InvalidRequest(
            "provide delay_seconds, run_at, or cron".into(),
        ));
    }

    if cron.is_none() && req.one_shot == Some(false) {
        return Err(ServerError::InvalidRequest(
            "one_shot cannot be false without a cron expression".into(),
        ));
    }

    let kind = req.kind.unwrap_or_default();
    // A caller-provided flag carries no user grant for a future action.
    let requires_confirm =
        matches!(kind, ScheduleKind::Execute) || req.requires_confirm.unwrap_or(false);
    let one_shot = req.one_shot.unwrap_or(cron.is_none());
    let title = req
        .title
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| default_title(&prompt));
    let target_app = req
        .target_app
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    Ok(UserSchedule {
        id: format!("usched_{}", Uuid::new_v4().simple()),
        title,
        kind,
        prompt,
        target_app,
        requires_confirm,
        run_at,
        cron,
        one_shot,
        enabled: true,
        status: ScheduleStatus::Pending,
        created_at: now_utc.to_rfc3339(),
        last_fired_at: None,
        last_minute_key: None,
        fire_count: 0,
    })
}

fn emit_event(state: &AppState, event: &str, payload: Value) {
    let mut envelope = json!({
        "account_id": state.account_id,
        "event": event,
    });
    if let (Some(dst), Some(src)) = (envelope.as_object_mut(), payload.as_object()) {
        for (k, v) in src {
            dst.insert(k.clone(), v.clone());
        }
    }
    let _ = state.schedule_events_tx.send(envelope);
}

fn due_schedules(
    items: &mut [UserSchedule],
    now_utc: DateTime<Utc>,
    now_local: DateTime<Local>,
) -> Vec<UserSchedule> {
    let minute_key = now_local.format("%Y-%m-%d %H:%M").to_string();
    let mut fired = Vec::new();
    for item in items.iter_mut() {
        if !item.enabled || item.status != ScheduleStatus::Pending {
            continue;
        }
        let due_by_time = item
            .run_at
            .as_deref()
            .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
            .is_some_and(|dt| dt.with_timezone(&Utc) <= now_utc);
        let due_by_cron = item.cron.as_deref().is_some_and(|expr| {
            item.last_minute_key.as_deref() != Some(minute_key.as_str())
                && matches_cron_5field(expr, &now_local)
        });
        if !due_by_time && !due_by_cron {
            continue;
        }
        if due_by_cron {
            item.last_minute_key = Some(minute_key.clone());
        }
        item.last_fired_at = Some(now());
        item.fire_count = item.fire_count.saturating_add(1);
        if item.one_shot || (due_by_time && item.cron.is_none()) {
            item.status = ScheduleStatus::Fired;
            item.enabled = false;
        } else if due_by_time {
            // Consume the initial run_at trigger so recurring cron schedules never storm.
            item.run_at = None;
        }
        fired.push(item.clone());
    }
    fired
}

async fn tick_scope(state: &AppState) {
    let path = schedules_file_path(state);
    let fired = {
        let _guard = state.user_schedule_lock.lock().await;
        let mut items = match load_from_path(&path) {
            Ok(items) => items,
            Err(err) => {
                eprintln!(
                    "CueMesh user schedule tick skipped for account {}: {err}",
                    state.account_id
                );
                return;
            }
        };
        if items.is_empty() {
            return;
        }
        let fired = due_schedules(&mut items, Utc::now(), Local::now());
        if !fired.is_empty() {
            sort_schedules(&mut items);
            trim_terminal_to_cap(&mut items);
            if let Err(err) = save_to_path(&path, &items) {
                eprintln!(
                    "CueMesh failed to persist fired user schedules for account {}; suppressing events until saved: {err}",
                    state.account_id
                );
                return;
            }
        }
        fired
    };
    for item in fired {
        emit_event(state, "schedule.fired", json!({ "schedule": item }));
    }
}

pub(crate) fn start(
    state: &AppState,
    mut stopping: tokio::sync::watch::Receiver<bool>,
) -> UserSchedulesHandle {
    let state = state.clone();
    let task = tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_millis(500));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = stopping.changed() => {
                    if *stopping.borrow() {
                        break;
                    }
                }
                _ = state.user_schedule_notify.notified() => {}
                _ = interval.tick() => {}
            }
            if *stopping.borrow() {
                break;
            }
            tick_scope(&state).await;
            for account_id in state.accounts.active_account_ids() {
                if *stopping.borrow() {
                    break;
                }
                if account_id == state.account_id {
                    continue;
                }
                let scoped = tokio::select! {
                    _ = stopping.wait_for(|s| *s) => break,
                    res = state.for_account_id(&account_id) => res,
                };
                match scoped {
                    Ok(scoped) => tick_scope(&scoped).await,
                    Err(ServerError::Unauthorized) => continue,
                    Err(err) => {
                        eprintln!(
                            "CueMesh failed to resolve account scope {account_id} for user schedule tick: {err}"
                        );
                    }
                }
            }
        }
    });
    UserSchedulesHandle { task }
}

pub(crate) async fn list_schedules(
    ScopedState(state): ScopedState,
) -> Result<Json<Value>, ServerError> {
    let path = schedules_file_path(&state);
    let _guard = state.user_schedule_lock.lock().await;
    let mut items = load_from_path(&path)?;
    sort_schedules(&mut items);
    Ok(Json(json!({ "schedules": items })))
}

pub(crate) async fn create_schedule(
    ScopedState(state): ScopedState,
    Json(req): Json<CreateUserScheduleRequest>,
) -> Result<(StatusCode, Json<Value>), ServerError> {
    let item = build_schedule(req, Utc::now())?;
    let path = schedules_file_path(&state);
    let items = {
        let _guard = state.user_schedule_lock.lock().await;
        let mut items = load_from_path(&path)?;
        insert_with_cap(&mut items, item.clone())?;
        save_to_path(&path, &items)?;
        items
    };
    state.user_schedule_notify.notify_one();
    emit_event(&state, "schedule.created", json!({ "schedule": item }));
    Ok((
        StatusCode::CREATED,
        Json(json!({
            "ok": true,
            "schedule": item,
            "schedules": items,
        })),
    ))
}

pub(crate) async fn delete_schedule(
    ScopedState(state): ScopedState,
    AxumPath(id): AxumPath<String>,
) -> Result<Json<Value>, ServerError> {
    let path = schedules_file_path(&state);
    let items = {
        let _guard = state.user_schedule_lock.lock().await;
        let mut items = load_from_path(&path)?;
        let Some(target) = items.iter_mut().find(|item| item.id == id) else {
            return Err(ServerError::NotFound(id));
        };
        target.status = ScheduleStatus::Cancelled;
        target.enabled = false;
        sort_schedules(&mut items);
        trim_terminal_to_cap(&mut items);
        save_to_path(&path, &items)?;
        items
    };
    emit_event(&state, "schedule.cancelled", json!({ "id": id }));
    Ok(Json(json!({
        "ok": true,
        "id": id,
        "schedules": items,
    })))
}

pub(crate) async fn fire_schedule(
    ScopedState(state): ScopedState,
    AxumPath(id): AxumPath<String>,
) -> Result<Json<Value>, ServerError> {
    let path = schedules_file_path(&state);
    let fired = {
        let _guard = state.user_schedule_lock.lock().await;
        let mut items = load_from_path(&path)?;
        let Some(target) = items.iter_mut().find(|item| item.id == id) else {
            return Err(ServerError::NotFound(id));
        };
        if !target.enabled || target.status != ScheduleStatus::Pending {
            return Err(ServerError::InvalidRequest(
                "schedule is not pending".into(),
            ));
        }
        target.last_fired_at = Some(now());
        target.fire_count = target.fire_count.saturating_add(1);
        if target.one_shot || target.cron.is_none() {
            target.status = ScheduleStatus::Fired;
            target.enabled = false;
        }
        let cloned = target.clone();
        sort_schedules(&mut items);
        trim_terminal_to_cap(&mut items);
        save_to_path(&path, &items)?;
        cloned
    };
    emit_event(&state, "schedule.fired", json!({ "schedule": fired }));
    Ok(Json(json!({
        "ok": true,
        "schedule": fired,
    })))
}

async fn load_snapshot(state: &AppState, path: &Path) -> Result<Vec<UserSchedule>, ServerError> {
    let _guard = state.user_schedule_lock.lock().await;
    let mut items = load_from_path(path)?;
    sort_schedules(&mut items);
    Ok(items)
}

pub(crate) async fn events(
    ScopedState(state): ScopedState,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, ServerError> {
    let path = schedules_file_path(&state);
    let account_id = state.account_id.clone();
    // Subscribe before loading the snapshot so concurrent mutations are not missed.
    let mut rx = state.schedule_events_tx.subscribe();
    let snapshot = load_snapshot(&state, &path).await?;
    let (tx, out) = mpsc::channel(32);
    let state_for_task = state.clone();
    tokio::spawn(async move {
        let init_data = json!({ "schedules": snapshot }).to_string();
        if tx
            .send(Ok(Event::default()
                .event("schedule.snapshot")
                .data(init_data)))
            .await
            .is_err()
        {
            return;
        }
        loop {
            tokio::select! {
                _ = tx.closed() => return,
                msg = rx.recv() => match msg {
                    Ok(envelope) => {
                        if envelope.get("account_id").and_then(Value::as_str) != Some(account_id.as_str()) {
                            continue;
                        }
                        let event_name = envelope
                            .get("event")
                            .and_then(Value::as_str)
                            .unwrap_or("schedule.updated")
                            .to_string();
                        let data = envelope.to_string();
                        if tx
                            .send(Ok(Event::default().event(event_name).data(data)))
                            .await
                            .is_err()
                        {
                            return;
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                        // Resynchronize from persisted state after dropped events; close on read failure.
                        let Ok(snapshot) = load_snapshot(&state_for_task, &path).await else {
                            return;
                        };
                        let resync_data = json!({ "schedules": snapshot }).to_string();
                        if tx
                            .send(Ok(Event::default()
                                .event("schedule.snapshot")
                                .data(resync_data)))
                            .await
                            .is_err()
                        {
                            return;
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => return,
                }
            }
        }
    });
    Ok(Sse::new(tokio_stream::wrappers::ReceiverStream::new(out))
        .keep_alive(KeepAlive::new().interval(Duration::from_secs(15))))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::{header, Method, Request};
    use chrono::Timelike;
    use cuemesh_persist::Store;
    use futures_util::StreamExt;
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use tempfile::tempdir;
    use tower::ServiceExt;

    async fn test_app_state(root: &Path) -> AppState {
        let db = root.join("cuemesh.db");
        let relational = cuemesh_persist::RelationalStore::open(&db).unwrap();
        relational.migrate().await.unwrap();
        let store: Arc<dyn crate::Store> = Arc::new(relational);
        let manifest_dir = root.join("manifests");
        fs::create_dir_all(&manifest_dir).unwrap();
        fs::write(
            manifest_dir.join("cuemesh.yaml"),
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata:
  name: test-schedules
agents:
  - id: muse
    type: model-api
    name: Muse
    model: muse-wonder-1.0
    entrypoints:
      model:
        base_url: https://api.example.invalid/v1
        token_env: CUEMESH_TEST_MODEL_KEY
        protocol: responses
    capabilities:
      sessions: supported
"#,
        )
        .unwrap();
        let set = cuemesh_manifest::ManifestSet::load(&manifest_dir).unwrap();
        let directory = cuemesh_core::Directory::new(set);
        AppState::new(
            directory,
            store,
            "local",
            "127.0.0.1:0",
            Some("owner-token".into()),
        )
        .unwrap()
        .with_personal_directory(root.join("personal"))
        .with_accounts_directory(root.join("accounts"))
    }

    async fn json_response(resp: axum::response::Response) -> (StatusCode, Value) {
        let status = resp.status();
        let bytes = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
            .await
            .unwrap();
        let body = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        (status, body)
    }

    #[test]
    fn caller_cannot_waive_delayed_execution_confirmation() {
        for flag in [None, Some(false), Some(true)] {
            let mut req: CreateUserScheduleRequest = serde_json::from_value(json!({
                "kind": "execute", "prompt": "test only", "delay_seconds": 5
            }))
            .unwrap();
            req.requires_confirm = flag;
            assert!(build_schedule(req, Utc::now()).unwrap().requires_confirm);
        }
        let req = serde_json::from_value(json!({
            "kind": "remind", "prompt": "test only", "delay_seconds": 5, "requires_confirm": false
        }))
        .unwrap();
        assert!(!build_schedule(req, Utc::now()).unwrap().requires_confirm);
    }

    #[test]
    fn create_one_shot_delay_fires_and_marks_fired() {
        let t0 = Utc::now();
        let req = CreateUserScheduleRequest {
            title: None,
            kind: Some(ScheduleKind::Remind),
            prompt: "Drink water and stretch".into(),
            target_app: None,
            requires_confirm: None,
            delay_seconds: Some(10),
            run_at: None,
            cron: None,
            one_shot: None,
        };
        let item = build_schedule(req, t0).expect("valid schedule");
        assert_eq!(item.kind, ScheduleKind::Remind);
        assert_eq!(item.status, ScheduleStatus::Pending);
        assert!(item.one_shot);
        assert!(!item.requires_confirm);
        assert!(item.enabled);

        let mut items = vec![item];
        assert!(due_schedules(&mut items, t0, Local::now()).is_empty());

        let later = t0 + chrono::Duration::seconds(11);
        let fired = due_schedules(&mut items, later, Local::now());
        assert_eq!(fired.len(), 1);
        assert_eq!(items[0].status, ScheduleStatus::Fired);
        assert!(!items[0].enabled);
        assert_eq!(items[0].fire_count, 1);

        // Must never fire twice.
        assert!(due_schedules(
            &mut items,
            later + chrono::Duration::seconds(60),
            Local::now()
        )
        .is_empty());
    }

    #[test]
    fn cancel_prevents_firing() {
        let t0 = Utc::now();
        let req = CreateUserScheduleRequest {
            title: Some("Ping teammate".into()),
            kind: Some(ScheduleKind::Execute),
            prompt: "Send status update".into(),
            target_app: Some("Weixin.exe".into()),
            requires_confirm: None,
            delay_seconds: Some(5),
            run_at: None,
            cron: None,
            one_shot: None,
        };
        let mut item = build_schedule(req, t0).expect("valid schedule");
        assert!(item.requires_confirm);
        item.status = ScheduleStatus::Cancelled;
        item.enabled = false;
        let mut items = vec![item];
        assert!(
            due_schedules(&mut items, t0 + chrono::Duration::seconds(30), Local::now()).is_empty()
        );
    }

    #[test]
    fn rejects_empty_timing_invalid_cron_and_non_cron_recurring() {
        let t0 = Utc::now();
        let no_time = CreateUserScheduleRequest {
            title: None,
            kind: None,
            prompt: "Check logs".into(),
            target_app: None,
            requires_confirm: None,
            delay_seconds: None,
            run_at: None,
            cron: None,
            one_shot: None,
        };
        assert!(build_schedule(no_time, t0).is_err());

        let bad_cron = CreateUserScheduleRequest {
            title: None,
            kind: None,
            prompt: "Check logs".into(),
            target_app: None,
            requires_confirm: None,
            delay_seconds: None,
            run_at: None,
            cron: Some("not a cron".into()),
            one_shot: None,
        };
        assert!(build_schedule(bad_cron, t0).is_err());

        let blank_prompt = CreateUserScheduleRequest {
            title: None,
            kind: None,
            prompt: "   ".into(),
            target_app: None,
            requires_confirm: None,
            delay_seconds: Some(60),
            run_at: None,
            cron: None,
            one_shot: None,
        };
        assert!(build_schedule(blank_prompt, t0).is_err());

        let recurring_delay = CreateUserScheduleRequest {
            title: None,
            kind: None,
            prompt: "Storm check".into(),
            target_app: None,
            requires_confirm: None,
            delay_seconds: Some(5),
            run_at: None,
            cron: None,
            one_shot: Some(false),
        };
        assert!(build_schedule(recurring_delay, t0).is_err());

        let recurring_run_at = CreateUserScheduleRequest {
            title: None,
            kind: None,
            prompt: "Storm check".into(),
            target_app: None,
            requires_confirm: None,
            delay_seconds: None,
            run_at: Some((t0 + chrono::Duration::seconds(5)).to_rfc3339()),
            cron: None,
            one_shot: Some(false),
        };
        assert!(build_schedule(recurring_run_at, t0).is_err());

        let both_times = CreateUserScheduleRequest {
            title: None,
            kind: None,
            prompt: "Ambiguous".into(),
            target_app: None,
            requires_confirm: None,
            delay_seconds: Some(5),
            run_at: Some((t0 + chrono::Duration::seconds(10)).to_rfc3339()),
            cron: None,
            one_shot: None,
        };
        assert!(build_schedule(both_times, t0).is_err());
    }

    #[test]
    fn cron_dedupes_within_minute_and_consumes_initial_run_at() {
        let t0 = Utc::now();
        let mut req = CreateUserScheduleRequest {
            title: None,
            kind: Some(ScheduleKind::Remind),
            prompt: "Recurring".into(),
            target_app: None,
            requires_confirm: None,
            delay_seconds: None,
            run_at: Some((t0 - chrono::Duration::seconds(5)).to_rfc3339()),
            cron: Some("* * * * *".into()),
            one_shot: Some(false),
        };
        let mut item = build_schedule(req.clone(), t0).unwrap();
        let local_now = Local::now();
        let fired = due_schedules(std::slice::from_mut(&mut item), t0, local_now);
        assert_eq!(fired.len(), 1);
        assert_eq!(item.status, ScheduleStatus::Pending);
        assert!(item.run_at.is_none());
        assert_eq!(item.fire_count, 1);

        // Same minute must not refire.
        assert!(due_schedules(
            std::slice::from_mut(&mut item),
            t0 + chrono::Duration::seconds(1),
            local_now
        )
        .is_empty());

        // Next minute fires once more.
        let next_minute = local_now + chrono::Duration::minutes(1);
        let fired_next = due_schedules(
            std::slice::from_mut(&mut item),
            t0 + chrono::Duration::minutes(1),
            next_minute,
        );
        assert_eq!(fired_next.len(), 1);
        assert_eq!(item.fire_count, 2);

        // Legacy record with one_shot=false and no cron must transition to Fired instead of storming.
        req.cron = None;
        req.one_shot = Some(true);
        let mut legacy = build_schedule(req, t0).unwrap();
        legacy.one_shot = false;
        let fired_legacy = due_schedules(std::slice::from_mut(&mut legacy), t0, local_now);
        assert_eq!(fired_legacy.len(), 1);
        assert_eq!(legacy.status, ScheduleStatus::Fired);
        assert!(!legacy.enabled);
        assert!(due_schedules(
            std::slice::from_mut(&mut legacy),
            t0 + chrono::Duration::seconds(1),
            local_now
        )
        .is_empty());
        assert!(local_now.second() < 60);
    }

    #[test]
    fn load_from_path_distinguishes_not_found_from_corrupt_json() {
        let dir = tempdir().unwrap();
        let missing = dir.path().join("missing.json");
        assert!(load_from_path(&missing).unwrap().is_empty());

        let corrupt = dir.path().join("corrupt.json");
        fs::write(&corrupt, "{ not valid json").unwrap();
        assert!(load_from_path(&corrupt).is_err());
    }

    #[test]
    fn insert_with_cap_evicts_terminal_and_refuses_when_all_pending() {
        let t0 = Utc::now();
        let mut items = Vec::new();
        for i in 0..MAX_STORED_SCHEDULES {
            let mut s = build_schedule(
                CreateUserScheduleRequest {
                    title: Some(format!("p-{i}")),
                    kind: None,
                    prompt: format!("prompt-{i}"),
                    target_app: None,
                    requires_confirm: None,
                    delay_seconds: Some((i as u64) + 10),
                    run_at: None,
                    cron: None,
                    one_shot: None,
                },
                t0,
            )
            .unwrap();
            if i == 0 {
                s.status = ScheduleStatus::Cancelled;
                s.enabled = false;
            }
            items.push(s);
        }
        let newcomer = build_schedule(
            CreateUserScheduleRequest {
                title: Some("newcomer".into()),
                kind: None,
                prompt: "keep me".into(),
                target_app: None,
                requires_confirm: None,
                delay_seconds: Some(9999),
                run_at: None,
                cron: None,
                one_shot: None,
            },
            t0,
        )
        .unwrap();
        let newcomer_id = newcomer.id.clone();
        insert_with_cap(&mut items, newcomer).unwrap();
        assert_eq!(items.len(), MAX_STORED_SCHEDULES);
        assert!(items.iter().any(|s| s.id == newcomer_id));
        assert!(items.iter().all(|s| s.status == ScheduleStatus::Pending));

        let overflow = build_schedule(
            CreateUserScheduleRequest {
                title: Some("overflow".into()),
                kind: None,
                prompt: "should fail".into(),
                target_app: None,
                requires_confirm: None,
                delay_seconds: Some(99999),
                run_at: None,
                cron: None,
                one_shot: None,
            },
            t0,
        )
        .unwrap();
        assert!(matches!(
            insert_with_cap(&mut items, overflow),
            Err(ServerError::Conflict(_))
        ));
    }

    #[tokio::test]
    async fn http_multi_account_isolation_fire_guards_and_sse() {
        let dir = tempdir().unwrap();
        let state = test_app_state(dir.path()).await;
        let (_, alice_token) = state
            .accounts
            .create_account("alice", None, BTreeMap::new(), false)
            .unwrap();
        let router = crate::router(state.clone());

        // Owner creates a schedule (with execute + requires_confirm=false coerced to true).
        let create_owner = Request::builder()
            .method(Method::POST)
            .uri("/api/v1/schedules")
            .header(header::AUTHORIZATION, "Bearer owner-token")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                json!({
                    "kind": "execute",
                    "prompt": "Owner action",
                    "delay_seconds": 300,
                    "requires_confirm": false
                })
                .to_string(),
            ))
            .unwrap();
        let (status, owner_body) =
            json_response(router.clone().oneshot(create_owner).await.unwrap()).await;
        assert_eq!(status, StatusCode::CREATED);
        let owner_id = owner_body["schedule"]["id"].as_str().unwrap().to_string();
        assert_eq!(owner_body["schedule"]["requires_confirm"], json!(true));

        // Alice must see an empty list, not owner's schedule.
        let list_alice = Request::builder()
            .method(Method::GET)
            .uri("/api/v1/schedules")
            .header(header::AUTHORIZATION, format!("Bearer {alice_token}"))
            .body(Body::empty())
            .unwrap();
        let (status, alice_list) =
            json_response(router.clone().oneshot(list_alice).await.unwrap()).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(alice_list["schedules"].as_array().unwrap().len(), 0);

        // Alice cannot cancel or fire owner's schedule.
        let delete_cross = Request::builder()
            .method(Method::DELETE)
            .uri(format!("/api/v1/schedules/{owner_id}"))
            .header(header::AUTHORIZATION, format!("Bearer {alice_token}"))
            .body(Body::empty())
            .unwrap();
        let (status, _) = json_response(router.clone().oneshot(delete_cross).await.unwrap()).await;
        assert_eq!(status, StatusCode::NOT_FOUND);

        let fire_cross = Request::builder()
            .method(Method::POST)
            .uri(format!("/api/v1/schedules/{owner_id}/fire"))
            .header(header::AUTHORIZATION, format!("Bearer {alice_token}"))
            .body(Body::empty())
            .unwrap();
        let (status, _) = json_response(router.clone().oneshot(fire_cross).await.unwrap()).await;
        assert_eq!(status, StatusCode::NOT_FOUND);

        // Alice's SSE stream only receives Alice's events, never owner's.
        let alice_scope = state.for_account_id("alice").await.unwrap();
        let mut alice_rx = alice_scope.schedule_events_tx.subscribe();
        let create_owner_2 = Request::builder()
            .method(Method::POST)
            .uri("/api/v1/schedules")
            .header(header::AUTHORIZATION, "Bearer owner-token")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                json!({ "kind": "remind", "prompt": "Owner private", "delay_seconds": 60 })
                    .to_string(),
            ))
            .unwrap();
        let (status, _) =
            json_response(router.clone().oneshot(create_owner_2).await.unwrap()).await;
        assert_eq!(status, StatusCode::CREATED);
        assert!(alice_rx.try_recv().is_err());

        // Owner fires the schedule once -> OK; firing again -> 400.
        let fire_ok = Request::builder()
            .method(Method::POST)
            .uri(format!("/api/v1/schedules/{owner_id}/fire"))
            .header(header::AUTHORIZATION, "Bearer owner-token")
            .body(Body::empty())
            .unwrap();
        let (status, fired_body) =
            json_response(router.clone().oneshot(fire_ok).await.unwrap()).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(fired_body["schedule"]["status"], json!("fired"));

        let fire_again = Request::builder()
            .method(Method::POST)
            .uri(format!("/api/v1/schedules/{owner_id}/fire"))
            .header(header::AUTHORIZATION, "Bearer owner-token")
            .body(Body::empty())
            .unwrap();
        let (status, _) = json_response(router.clone().oneshot(fire_again).await.unwrap()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        // Owner cancels a new schedule -> firing it returns 400.
        let create_cancel = Request::builder()
            .method(Method::POST)
            .uri("/api/v1/schedules")
            .header(header::AUTHORIZATION, "Bearer owner-token")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                json!({ "kind": "remind", "prompt": "Cancel me", "delay_seconds": 60 }).to_string(),
            ))
            .unwrap();
        let (status, cancel_body) =
            json_response(router.clone().oneshot(create_cancel).await.unwrap()).await;
        assert_eq!(status, StatusCode::CREATED);
        let cancel_id = cancel_body["schedule"]["id"].as_str().unwrap().to_string();

        let do_cancel = Request::builder()
            .method(Method::DELETE)
            .uri(format!("/api/v1/schedules/{cancel_id}"))
            .header(header::AUTHORIZATION, "Bearer owner-token")
            .body(Body::empty())
            .unwrap();
        let (status, _) = json_response(router.clone().oneshot(do_cancel).await.unwrap()).await;
        assert_eq!(status, StatusCode::OK);

        let fire_cancelled = Request::builder()
            .method(Method::POST)
            .uri(format!("/api/v1/schedules/{cancel_id}/fire"))
            .header(header::AUTHORIZATION, "Bearer owner-token")
            .body(Body::empty())
            .unwrap();
        let (status, _) =
            json_response(router.clone().oneshot(fire_cancelled).await.unwrap()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        // Corrupting the file makes list fail instead of returning empty.
        let owner_file = schedules_file_path(&state);
        fs::write(&owner_file, "{corrupt").unwrap();
        let list_corrupt = Request::builder()
            .method(Method::GET)
            .uri("/api/v1/schedules")
            .header(header::AUTHORIZATION, "Bearer owner-token")
            .body(Body::empty())
            .unwrap();
        let (status, _) = json_response(router.clone().oneshot(list_corrupt).await.unwrap()).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);

        // SSE endpoint returns 200 for scoped caller and rejects unauthenticated requests.
        let sse_unauth = Request::builder()
            .method(Method::GET)
            .uri("/api/v1/schedules/events")
            .body(Body::empty())
            .unwrap();
        let resp = router.clone().oneshot(sse_unauth).await.unwrap();
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);

        let sse_alice = Request::builder()
            .method(Method::GET)
            .uri("/api/v1/schedules/events")
            .header(header::AUTHORIZATION, format!("Bearer {alice_token}"))
            .body(Body::empty())
            .unwrap();
        let resp = router.oneshot(sse_alice).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn background_ticker_fires_persisted_active_account_after_restart() {
        let dir = tempdir().unwrap();
        let state = test_app_state(dir.path()).await;
        let (_, alice_token) = state
            .accounts
            .create_account("alice", None, BTreeMap::new(), false)
            .unwrap();
        let alice_scope = state.for_account_id("alice").await.unwrap();
        let alice_path = schedules_file_path(&alice_scope);
        let due_item = build_schedule(
            CreateUserScheduleRequest {
                title: Some("Restarted".into()),
                kind: Some(ScheduleKind::Remind),
                prompt: "Fire after restart".into(),
                target_app: None,
                requires_confirm: None,
                delay_seconds: None,
                run_at: Some((Utc::now() - chrono::Duration::seconds(5)).to_rfc3339()),
                cron: None,
                one_shot: None,
            },
            Utc::now() - chrono::Duration::seconds(10),
        )
        .unwrap();
        save_to_path(&alice_path, &[due_item]).unwrap();
        assert!(!alice_token.is_empty());

        // Simulate a fresh server instance reading persisted accounts + schedule files.
        let restarted = test_app_state(dir.path()).await;
        let alice_restarted = restarted.for_account_id("alice").await.unwrap();
        let mut rx = alice_restarted.schedule_events_tx.subscribe();
        let (stop, stopping) = tokio::sync::watch::channel(false);
        let handle = start(&restarted, stopping);
        let event = tokio::time::timeout(Duration::from_secs(3), rx.recv())
            .await
            .expect("alice schedule event should fire")
            .expect("broadcast ok");
        assert_eq!(event["event"], json!("schedule.fired"));
        assert_eq!(event["account_id"], json!("alice"));
        let _ = stop.send(true);
        handle.shutdown().await;

        let reloaded = load_from_path(&alice_path).unwrap();
        assert_eq!(reloaded.len(), 1);
        assert_eq!(reloaded[0].status, ScheduleStatus::Fired);
        assert_eq!(reloaded[0].fire_count, 1);
    }

    #[tokio::test]
    async fn tick_scope_suppresses_event_when_save_fails() {
        let dir = tempdir().unwrap();
        let state = test_app_state(dir.path()).await;
        let path = schedules_file_path(&state);
        let due_item = build_schedule(
            CreateUserScheduleRequest {
                title: Some("Readonly".into()),
                kind: Some(ScheduleKind::Remind),
                prompt: "Do not emit without save".into(),
                target_app: None,
                requires_confirm: None,
                delay_seconds: None,
                run_at: Some((Utc::now() - chrono::Duration::seconds(5)).to_rfc3339()),
                cron: None,
                one_shot: None,
            },
            Utc::now() - chrono::Duration::seconds(10),
        )
        .unwrap();
        save_to_path(&path, &[due_item]).unwrap();
        // Make temp path a directory so save_to_path fails deterministically across platforms.
        fs::create_dir_all(path.with_extension("json.tmp")).unwrap();
        let mut rx = state.schedule_events_tx.subscribe();
        tick_scope(&state).await;
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn sse_endpoint_delivers_snapshot_and_live_created_event() {
        let dir = tempdir().unwrap();
        let state = test_app_state(dir.path()).await;
        let router = crate::router(state.clone());

        let sse_req = Request::builder()
            .method(Method::GET)
            .uri("/api/v1/schedules/events")
            .header(header::AUTHORIZATION, "Bearer owner-token")
            .body(Body::empty())
            .unwrap();
        let resp = router.clone().oneshot(sse_req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let mut stream = resp.into_body().into_data_stream();

        let first = tokio::time::timeout(Duration::from_secs(2), stream.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let first_text = String::from_utf8_lossy(&first);
        assert!(first_text.contains("schedule.snapshot"));

        let create_req = Request::builder()
            .method(Method::POST)
            .uri("/api/v1/schedules")
            .header(header::AUTHORIZATION, "Bearer owner-token")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                json!({ "kind": "remind", "prompt": "Live SSE", "delay_seconds": 120 }).to_string(),
            ))
            .unwrap();
        let (status, _) = json_response(router.oneshot(create_req).await.unwrap()).await;
        assert_eq!(status, StatusCode::CREATED);

        let second = tokio::time::timeout(Duration::from_secs(2), stream.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let second_text = String::from_utf8_lossy(&second);
        assert!(second_text.contains("schedule.created"));
        assert!(second_text.contains("Live SSE"));
    }

    #[tokio::test]
    async fn direct_unscoped_handler_call_fails_closed() {
        let dir = tempdir().unwrap();
        let state = test_app_state(dir.path()).await;
        let router = axum::Router::new()
            .route("/api/v1/schedules", axum::routing::get(list_schedules))
            .with_state(state);
        let req = Request::builder()
            .method(Method::GET)
            .uri("/api/v1/schedules")
            .body(Body::empty())
            .unwrap();
        let (status, _) = json_response(router.oneshot(req).await.unwrap()).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
    }

    #[test]
    fn cron_list_wildcard_member_matches() {
        let t0 = Utc::now();
        let local_now = Local::now();
        for expr in ["*,* * * * *", "*,5 * * * *", "* * * * *"] {
            let req = CreateUserScheduleRequest {
                title: None,
                kind: Some(ScheduleKind::Remind),
                prompt: "Wildcard list".into(),
                target_app: None,
                requires_confirm: None,
                delay_seconds: None,
                run_at: None,
                cron: Some(expr.into()),
                one_shot: Some(false),
            };
            let mut item = build_schedule(req, t0).unwrap();
            let fired = due_schedules(std::slice::from_mut(&mut item), t0, local_now);
            assert_eq!(fired.len(), 1, "expected cron {expr:?} to fire");
        }
    }

    #[tokio::test]
    async fn sse_resynchronizes_snapshot_after_broadcast_lag() {
        let dir = tempdir().unwrap();
        let state = test_app_state(dir.path()).await;
        let router = crate::router(state.clone());

        let sse_req = Request::builder()
            .method(Method::GET)
            .uri("/api/v1/schedules/events")
            .header(header::AUTHORIZATION, "Bearer owner-token")
            .body(Body::empty())
            .unwrap();
        let resp = router.clone().oneshot(sse_req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let mut stream = resp.into_body().into_data_stream();

        let first = tokio::time::timeout(Duration::from_secs(2), stream.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(String::from_utf8_lossy(&first).contains("schedule.snapshot"));

        // Persist a schedule, then overflow the 128-slot broadcast channel so the subscriber lags.
        let persisted = build_schedule(
            CreateUserScheduleRequest {
                title: Some("After lag".into()),
                kind: Some(ScheduleKind::Remind),
                prompt: "Recovered via snapshot".into(),
                target_app: None,
                requires_confirm: None,
                delay_seconds: Some(300),
                run_at: None,
                cron: None,
                one_shot: None,
            },
            Utc::now(),
        )
        .unwrap();
        save_to_path(&schedules_file_path(&state), &[persisted]).unwrap();
        for i in 0..200 {
            emit_event(&state, "schedule.created", json!({ "seq": i }));
        }

        let mut saw_resync = false;
        for _ in 0..64 {
            let chunk = tokio::time::timeout(Duration::from_secs(2), stream.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let text = String::from_utf8_lossy(&chunk);
            if text.contains("schedule.snapshot") && text.contains("Recovered via snapshot") {
                saw_resync = true;
                break;
            }
        }
        assert!(saw_resync, "expected SSE snapshot resync after lag");
    }
}
