//! Global user-facing schedules, countdown reminders, and delayed actions.
//!
//! Stored per account as atomic JSON beside the personal workspace root so
//! schedules survive restarts across `dcc-skydive`, desktop, and CLI clients.
//! Events are broadcast over SSE on `GET /api/v1/schedules/events`.

use std::collections::HashMap;
use std::convert::Infallible;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Mutex as StdMutex, OnceLock};
use std::time::Duration;

use axum::extract::{Path as AxumPath, State};
use axum::http::StatusCode;
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::Json;
use chrono::{DateTime, Local, Utc};
use futures_util::stream::Stream;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::mpsc;
use uuid::Uuid;

use crate::personal::scheduler::matches_cron_5field;
use crate::personal::workspace::personal_base_dir;
use crate::{now, AppState, ServerError};

const MAX_DELAY_SECONDS: u64 = 31_536_000;
const MAX_STORED_SCHEDULES: usize = 50;
const MAX_TITLE_CHARS: usize = 48;

static FILE_LOCK: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();
static TRACKED_FILES: OnceLock<StdMutex<HashMap<String, PathBuf>>> = OnceLock::new();

fn file_lock() -> &'static tokio::sync::Mutex<()> {
    FILE_LOCK.get_or_init(|| tokio::sync::Mutex::new(()))
}

fn tracked_files() -> &'static StdMutex<HashMap<String, PathBuf>> {
    TRACKED_FILES.get_or_init(|| StdMutex::new(HashMap::new()))
}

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

fn register_file(account_id: &str, path: PathBuf) {
    let mut guard = tracked_files()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    guard.insert(account_id.to_string(), path);
}

fn load_from_path(path: &Path) -> Vec<UserSchedule> {
    let Ok(raw) = fs::read_to_string(path) else {
        return Vec::new();
    };
    serde_json::from_str::<Vec<UserSchedule>>(&raw).unwrap_or_default()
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
    fs::rename(&tmp, path)
        .map_err(|e| ServerError::Unavailable(format!("rename user schedules file: {e}")))?;
    Ok(())
}

fn sort_and_cap(items: &mut Vec<UserSchedule>) {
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
    if items.len() > MAX_STORED_SCHEDULES {
        items.truncate(MAX_STORED_SCHEDULES);
    }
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

    let run_at = if let Some(delay) = req.delay_seconds {
        if delay == 0 || delay > MAX_DELAY_SECONDS {
            return Err(ServerError::InvalidRequest(format!(
                "delay_seconds must be between 1 and {MAX_DELAY_SECONDS}"
            )));
        }
        Some((now_utc + chrono::Duration::seconds(delay as i64)).to_rfc3339())
    } else if let Some(raw_at) = req
        .run_at
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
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

fn emit_event(state: &AppState, account_id: &str, event: &str, payload: Value) {
    let mut envelope = json!({
        "account_id": account_id,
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
        if item.one_shot {
            item.status = ScheduleStatus::Fired;
            item.enabled = false;
        }
        fired.push(item.clone());
    }
    fired
}

async fn tick_path(state: &AppState, account_id: &str, path: &Path) {
    let fired = {
        let _guard = file_lock().lock().await;
        let mut items = load_from_path(path);
        if items.is_empty() {
            return;
        }
        let fired = due_schedules(&mut items, Utc::now(), Local::now());
        if !fired.is_empty() {
            sort_and_cap(&mut items);
            let _ = save_to_path(path, &items);
        }
        fired
    };
    for item in fired {
        emit_event(
            state,
            account_id,
            "schedule.fired",
            json!({ "schedule": item }),
        );
    }
}

pub(crate) fn start(
    state: &AppState,
    mut stopping: tokio::sync::watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    let state = state.clone();
    register_file(&state.account_id, schedules_file_path(&state));
    tokio::spawn(async move {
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
            let targets: Vec<(String, PathBuf)> = {
                let guard = tracked_files()
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                guard.iter().map(|(k, v)| (k.clone(), v.clone())).collect()
            };
            for (account_id, path) in targets {
                tick_path(&state, &account_id, &path).await;
            }
        }
    })
}

pub(crate) async fn list_schedules(
    State(state): State<AppState>,
) -> Result<Json<Value>, ServerError> {
    let path = schedules_file_path(&state);
    register_file(&state.account_id, path.clone());
    let _guard = file_lock().lock().await;
    let mut items = load_from_path(&path);
    sort_and_cap(&mut items);
    Ok(Json(json!({ "schedules": items })))
}

pub(crate) async fn create_schedule(
    State(state): State<AppState>,
    Json(req): Json<CreateUserScheduleRequest>,
) -> Result<(StatusCode, Json<Value>), ServerError> {
    let item = build_schedule(req, Utc::now())?;
    let path = schedules_file_path(&state);
    register_file(&state.account_id, path.clone());
    let items = {
        let _guard = file_lock().lock().await;
        let mut items = load_from_path(&path);
        items.insert(0, item.clone());
        sort_and_cap(&mut items);
        save_to_path(&path, &items)?;
        items
    };
    state.user_schedule_notify.notify_one();
    emit_event(
        &state,
        &state.account_id,
        "schedule.created",
        json!({ "schedule": item }),
    );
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
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
) -> Result<Json<Value>, ServerError> {
    let path = schedules_file_path(&state);
    register_file(&state.account_id, path.clone());
    let items = {
        let _guard = file_lock().lock().await;
        let mut items = load_from_path(&path);
        let Some(target) = items.iter_mut().find(|item| item.id == id) else {
            return Err(ServerError::NotFound(id));
        };
        target.status = ScheduleStatus::Cancelled;
        target.enabled = false;
        sort_and_cap(&mut items);
        save_to_path(&path, &items)?;
        items
    };
    emit_event(
        &state,
        &state.account_id,
        "schedule.cancelled",
        json!({ "id": id }),
    );
    Ok(Json(json!({
        "ok": true,
        "id": id,
        "schedules": items,
    })))
}

pub(crate) async fn fire_schedule(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<String>,
) -> Result<Json<Value>, ServerError> {
    let path = schedules_file_path(&state);
    register_file(&state.account_id, path.clone());
    let fired = {
        let _guard = file_lock().lock().await;
        let mut items = load_from_path(&path);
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
        if target.one_shot {
            target.status = ScheduleStatus::Fired;
            target.enabled = false;
        }
        let cloned = target.clone();
        sort_and_cap(&mut items);
        save_to_path(&path, &items)?;
        cloned
    };
    emit_event(
        &state,
        &state.account_id,
        "schedule.fired",
        json!({ "schedule": fired }),
    );
    Ok(Json(json!({
        "ok": true,
        "schedule": fired,
    })))
}

pub(crate) async fn events(
    State(state): State<AppState>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let path = schedules_file_path(&state);
    register_file(&state.account_id, path.clone());
    let account_id = state.account_id.clone();
    let mut rx = state.schedule_events_tx.subscribe();
    let (tx, out) = mpsc::channel(32);
    let snapshot = {
        let _guard = file_lock().lock().await;
        let mut items = load_from_path(&path);
        sort_and_cap(&mut items);
        items
    };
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
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => return,
                }
            }
        }
    });
    Sse::new(tokio_stream::wrappers::ReceiverStream::new(out))
        .keep_alive(KeepAlive::new().interval(Duration::from_secs(15)))
}

#[cfg(test)]
mod tests {
    use super::*;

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
            "kind":"remind", "prompt":"test only", "delay_seconds":5, "requires_confirm":false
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
    fn rejects_empty_timing_and_invalid_cron() {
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
    }
}
