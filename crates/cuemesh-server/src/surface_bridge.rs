//! Client-agnostic bidirectional Surface Bridge between CueMesh and connected UI clients
//! (e.g. DCC Buddy Desktop, AuroraView DCC docks, Web UI, Mobile clients).
//!
//! - Clients mirror their live workspace state & curated hotspots/feed snapshot via
//!   `POST /api/v1/client/state` so any agent turn (chat, voice, or subagent) knows
//!   the exact runtime environment without brittle host scraping.
//! - Agents dispatch validated, allowlisted UI commands (`open_url`, `open_file`,
//!   `open_report`, `open_artifact`, `navigate_view`, `toggle_right_pane`,
//!   `toggle_sidebar`, `collapse_side_panels`, `get_appearance`, `set_appearance`,
//!   `switch_workspace_mode`, `refresh_feed`) through
//!   `cuemesh_automation` MCP tools; CueMesh fans them out in real time over
//!   `GET /api/v1/client/actions/stream` (SSE with sequence replay).
//! - Clients report execution receipts via `POST /api/v1/client/actions/result`,
//!   and callers query them via `GET /api/v1/client/actions/{action_id}/result`.

pub(crate) mod targeted;

use super::*;
use axum::extract::Query;
use axum::response::sse::{Event, KeepAlive, Sse};
use std::convert::Infallible;
use std::time::Duration;
use tokio::sync::broadcast;

const MAX_TABS: usize = 20;
const MAX_DCCS: usize = 24;
const MAX_HOTSPOTS: usize = 60;
const MAX_SUBSCRIPTIONS: usize = 64;
const MAX_ACTION_HISTORY: usize = 128;
const MAX_ACTION_CATALOG: usize = 64;
const MAX_ACTION_RESULT_BYTES: usize = 64 * 1024;
const MAX_REPORT_MARKDOWN_BYTES: usize = 64 * 1024;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct SurfaceTabInfo {
    pub id: String,
    pub kind: String,
    pub title: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub file_path: Option<String>,
}

impl SurfaceTabInfo {
    // Older clients include local file paths in multiple fields, including IDs.
    // The shared inventory is visible outside the turn that opened a preview.
    fn shared_slot(&self, index: usize) -> Self {
        let kind = match self.kind.as_str() {
            kind @ ("diff" | "code" | "browser" | "newtab" | "slides" | "report" | "editor"
            | "media" | "presentation" | "asset" | "dcc-viewport" | "artifact"
            | "session") => kind,
            _ => "unknown",
        };
        Self {
            id: format!("slot-{}", index + 1),
            kind: kind.into(),
            title: kind.into(),
            ..Default::default()
        }
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct SurfaceDccInfo {
    pub id: String,
    pub dcc_app: String,
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scene: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub port: Option<u16>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct SurfaceHotspotItem {
    pub id: String,
    pub title: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub topic_tag: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub link_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub published_at: Option<String>,
    #[serde(default)]
    pub liked: bool,
    /// An older Desktop has no reading state. Never infer it from a like.
    #[serde(alias = "isRead")]
    pub read: Option<bool>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct SurfaceSnapshot {
    /// A disconnected window cannot remain an available fallback snapshot.
    #[serde(skip)]
    pub(crate) lifetime: Option<std::sync::Weak<()>>,
    pub client_id: String,
    pub app_name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub app_version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub workspace_mode: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub active_view: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub active_session_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub active_agent_id: Option<String>,
    #[serde(default)]
    pub sidebar_collapsed: bool,
    #[serde(default)]
    pub right_pane_collapsed: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub theme_preference: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub effective_theme: Option<String>,
    #[serde(default)]
    pub open_tabs: Vec<SurfaceTabInfo>,
    #[serde(default)]
    pub online_dccs: Vec<SurfaceDccInfo>,
    #[serde(default)]
    pub hotspots: Vec<SurfaceHotspotItem>,
    #[serde(default)]
    pub subscriptions: Vec<String>,
    #[serde(default)]
    pub supported_actions: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub action_catalog_version: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub action_catalog: Vec<Value>,
    /// New catalog is accepted only from a bound connection, never shared.
    #[serde(skip_serializing)]
    pub(crate) extension_catalog: Option<Value>,
    #[serde(default)]
    pub updated_at: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SurfaceActionResult {
    pub action_id: String,
    pub seq: u64,
    pub action: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub catalog_revision: Option<u64>,
    pub ok: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(default)]
    pub received_at: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SurfaceActionEvent {
    pub seq: u64,
    pub id: String,
    pub action: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub catalog_revision: Option<u64>,
    pub params: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target_client_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    pub created_at: String,
}

#[derive(Clone)]
pub struct SurfaceBridgeRegistry {
    clients: targeted::Clients,
    store: Option<Arc<dyn Store>>,
    snapshot: Arc<Mutex<Option<SurfaceSnapshot>>>,
    history: Arc<Mutex<(u64, Vec<SurfaceActionEvent>)>>,
    results: Arc<Mutex<Vec<SurfaceActionResult>>>,
    tx: broadcast::Sender<SurfaceActionEvent>,
    result_tx: broadcast::Sender<SurfaceActionResult>,
}

impl Default for SurfaceBridgeRegistry {
    fn default() -> Self {
        let (tx, _) = broadcast::channel(128);
        let (result_tx, _) = broadcast::channel(128);
        Self {
            clients: targeted::Clients::default(),
            store: None,
            snapshot: Arc::new(Mutex::new(None)),
            history: Arc::new(Mutex::new((0, Vec::new()))),
            results: Arc::new(Mutex::new(Vec::new())),
            tx,
            result_tx,
        }
    }
}

fn clamp_text(raw: &str, max_chars: usize) -> String {
    let cleaned = redact_secrets(raw.trim());
    cleaned.chars().take(max_chars).collect()
}

fn sanitize_optional(raw: Option<String>, max_chars: usize) -> Option<String> {
    raw.map(|s| clamp_text(&s, max_chars))
        .filter(|s| !s.is_empty())
}

fn sanitize_http_url(raw: &str) -> Result<String, ServerError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 2048 || trimmed.chars().any(char::is_control) {
        return Err(ServerError::InvalidRequest(
            "url must be a valid http(s) URL up to 2048 bytes".into(),
        ));
    }
    let low = trimmed.to_ascii_lowercase();
    if !low.starts_with("http://") && !low.starts_with("https://") {
        return Err(ServerError::InvalidRequest(
            "url must start with http:// or https://".into(),
        ));
    }
    Ok(trimmed.to_owned())
}

pub(crate) fn is_native_feed_id(id: &str) -> bool {
    id.strip_prefix("feed_")
        .and_then(|s| s.parse::<i64>().ok())
        .is_some_and(|n| n > 0 && format!("feed_{n}") == id)
}

impl SurfaceBridgeRegistry {
    pub(crate) fn with_store(store: Arc<dyn Store>) -> Self {
        Self {
            store: Some(store),
            ..Self::default()
        }
    }

    // Serialize snapshot acknowledgements and targeted publishes with explicit
    // marks so concurrent state POSTs cannot leave a targeted snapshot older
    // than the shared snapshot.
    async fn sync_snapshot(
        &self,
        mut incoming: SurfaceSnapshot,
        key: Option<Uuid>,
    ) -> Result<SurfaceSnapshot, ServerError> {
        let _guard = self.history.lock().await;
        let catalog = incoming
            .extension_catalog
            .take()
            .map(cuemesh_core::surface_contract::SurfaceCatalog::parse)
            .transpose()
            .map_err(|err| ServerError::InvalidRequest(err.to_string()))?;
        if catalog.is_some() && key.is_none() {
            return Err(ServerError::Forbidden);
        }
        incoming.hotspots.truncate(MAX_HOTSPOTS * 4);
        for item in &incoming.hotspots {
            if contains_credential_assignment(&item.id) {
                return Err(ServerError::InvalidRequest(
                    "hotspot id must not contain credential assignments".into(),
                ));
            }
        }
        let raw_observations = sanitize_and_dedup_hotspots(&mut incoming.hotspots);
        if let Some(store) = self.store.as_deref() {
            hotspot_read_state::reconcile(store, &mut incoming.hotspots, &raw_observations).await?;
        }
        let saved = Self::normalize_snapshot(incoming);
        if let Some(key) = key {
            self.clients.publish(key, &saved, catalog)?;
        }
        let mut snapshot = self.snapshot.lock().await;
        if key.is_some()
            && saved
                .lifetime
                .as_ref()
                .is_some_and(|lifetime| lifetime.strong_count() == 0)
        {
            return Err(ServerError::Forbidden);
        }
        *snapshot = Some(saved.clone());
        Ok(saved)
    }

    pub async fn update_snapshot(&self, incoming: SurfaceSnapshot) -> SurfaceSnapshot {
        let saved = Self::normalize_snapshot(incoming);
        *self.snapshot.lock().await = Some(saved.clone());
        saved
    }

    fn normalize_snapshot(mut incoming: SurfaceSnapshot) -> SurfaceSnapshot {
        incoming.extension_catalog = None;
        incoming.client_id = if incoming.client_id.trim().is_empty() {
            "desktop".into()
        } else {
            clamp_text(&incoming.client_id, 64)
        };
        incoming.app_name = if incoming.app_name.trim().is_empty() {
            "DCC Buddy Desktop".into()
        } else {
            clamp_text(&incoming.app_name, 96)
        };
        incoming.app_version = sanitize_optional(incoming.app_version, 32);
        incoming.workspace_mode = sanitize_optional(incoming.workspace_mode, 32);
        incoming.active_view = sanitize_optional(incoming.active_view, 32);
        incoming.active_session_id = sanitize_optional(incoming.active_session_id, 128);
        incoming.active_agent_id = sanitize_optional(incoming.active_agent_id, 128);
        incoming.theme_preference = incoming
            .theme_preference
            .take()
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| matches!(s.as_str(), "light" | "dark" | "system"));
        incoming.effective_theme = incoming
            .effective_theme
            .take()
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| matches!(s.as_str(), "light" | "dark"));
        incoming.open_tabs.truncate(MAX_TABS);
        for (index, tab) in incoming.open_tabs.iter_mut().enumerate() {
            *tab = tab.shared_slot(index);
        }
        incoming.online_dccs.truncate(MAX_DCCS);
        for dcc in &mut incoming.online_dccs {
            dcc.id = clamp_text(&dcc.id, 96);
            dcc.dcc_app = clamp_text(&dcc.dcc_app, 48);
            dcc.name = clamp_text(&dcc.name, 96);
            dcc.scene = sanitize_optional(dcc.scene.take(), 256);
        }
        sanitize_and_dedup_hotspots(&mut incoming.hotspots);
        let mut seen_subs = std::collections::HashSet::new();
        let mut clean_subs =
            Vec::with_capacity(incoming.subscriptions.len().min(MAX_SUBSCRIPTIONS));
        for sub in incoming.subscriptions.drain(..) {
            let trimmed = clamp_text(&sub, 64);
            if !trimmed.is_empty() && seen_subs.insert(trimmed.to_ascii_lowercase()) {
                clean_subs.push(trimmed);
                if clean_subs.len() >= MAX_SUBSCRIPTIONS {
                    break;
                }
            }
        }
        incoming.subscriptions = clean_subs;
        incoming.supported_actions.truncate(MAX_ACTION_CATALOG);
        for act in &mut incoming.supported_actions {
            *act = clamp_text(act, 48);
        }
        incoming.action_catalog_version = sanitize_optional(incoming.action_catalog_version, 32);
        incoming.action_catalog.truncate(MAX_ACTION_CATALOG);
        incoming.updated_at = now();
        incoming
    }

    pub async fn snapshot(&self) -> Option<SurfaceSnapshot> {
        let mut snapshot = self.snapshot.lock().await;
        if snapshot
            .as_ref()
            .and_then(|state| state.lifetime.as_ref())
            .is_some_and(|lifetime| lifetime.strong_count() == 0)
        {
            *snapshot = None;
        }
        snapshot.clone()
    }

    pub async fn set_hotspot_liked(&self, id: &str, liked: bool) -> bool {
        let target = id.trim();
        if target.is_empty() {
            return false;
        }
        let mut guard = self.snapshot.lock().await;
        if let Some(snap) = guard.as_mut() {
            if let Some(item) = snap
                .hotspots
                .iter_mut()
                .find(|item| item.id.trim() == target)
            {
                item.liked = liked;
                snap.updated_at = now();
                return true;
            }
        }
        false
    }

    pub fn subscriber_count(&self) -> usize {
        self.tx.receiver_count()
    }

    #[cfg(test)]
    pub(crate) fn subscribe(&self) -> broadcast::Receiver<SurfaceActionEvent> {
        self.tx.subscribe()
    }

    #[cfg(test)]
    pub(crate) async fn history_snapshot(&self) -> Vec<SurfaceActionEvent> {
        self.history.lock().await.1.clone()
    }

    #[cfg(test)]
    pub(crate) fn subscribe_results(&self) -> broadcast::Receiver<SurfaceActionResult> {
        self.result_tx.subscribe()
    }

    fn validate_result(incoming: &mut SurfaceActionResult) -> Result<(), ServerError> {
        incoming.action_id = incoming.action_id.trim().to_owned();
        if incoming.action_id.is_empty()
            || incoming.action_id.len() > 128
            || incoming.action_id.chars().any(char::is_control)
        {
            return Err(ServerError::InvalidRequest(
                "actionId must be a non-empty string up to 128 bytes without control characters"
                    .into(),
            ));
        }
        if incoming.seq == 0 {
            return Err(ServerError::InvalidRequest(
                "seq must be a positive integer".into(),
            ));
        }
        incoming.action = incoming.action.trim().to_owned();
        if incoming.action.is_empty()
            || incoming.action.len() > 64
            || incoming.action.chars().any(char::is_control)
        {
            return Err(ServerError::InvalidRequest(
                "action must be a non-empty string up to 64 bytes without control characters"
                    .into(),
            ));
        }
        if let Some(ref res) = incoming.result {
            if !res.is_object() {
                return Err(ServerError::InvalidRequest(
                    "result must be a JSON object when provided".into(),
                ));
            }
            let encoded_len = serde_json::to_vec(res)
                .map_err(|e| ServerError::InvalidRequest(format!("invalid result JSON: {e}")))?
                .len();
            if encoded_len > MAX_ACTION_RESULT_BYTES {
                return Err(ServerError::InvalidRequest(format!(
                    "result must be at most {MAX_ACTION_RESULT_BYTES} bytes"
                )));
            }
        }
        incoming.error = sanitize_optional(incoming.error.take(), 1024);
        Ok(())
    }

    pub async fn record_result(
        &self,
        mut incoming: SurfaceActionResult,
    ) -> Result<SurfaceActionResult, ServerError> {
        Self::validate_result(&mut incoming)?;
        // Require the action event to exist in recent history and match seq/action.
        let history = self.history.lock().await;
        let Some(ev) = history.1.iter().find(|ev| ev.id == incoming.action_id) else {
            return Err(ServerError::NotFound(format!(
                "Unknown or expired action '{}'",
                incoming.action_id
            )));
        };
        if ev.seq != incoming.seq || ev.action != incoming.action {
            return Err(ServerError::InvalidRequest(
                "action result seq or action does not match dispatched event".into(),
            ));
        }

        incoming.received_at = now();
        let mut results = self.results.lock().await;
        if let Some(existing) = results
            .iter_mut()
            .find(|r| r.action_id == incoming.action_id)
        {
            *existing = incoming.clone();
        } else {
            results.push(incoming.clone());
            if results.len() > MAX_ACTION_HISTORY {
                let drain = results.len() - MAX_ACTION_HISTORY;
                results.drain(0..drain);
            }
        }
        drop(results);
        drop(history);
        let _ = self.result_tx.send(incoming.clone());
        Ok(incoming)
    }

    pub async fn action_result(&self, action_id: &str) -> Option<SurfaceActionResult> {
        let target = action_id.trim();
        if target.is_empty() {
            return None;
        }
        self.results
            .lock()
            .await
            .iter()
            .find(|r| r.action_id == target)
            .cloned()
    }

    async fn mark_read(&self, id: &str, read: bool) -> Result<(), ServerError> {
        let store = self
            .store
            .as_deref()
            .ok_or_else(|| ServerError::Unavailable("No account feed store".into()))?;
        let mut snapshot = self.snapshot.lock().await;
        if let Some(snap) = snapshot.as_mut() {
            if let Some(item) = snap.hotspots.iter_mut().find(|item| item.id == id) {
                if item.read.is_none()
                    || !snap
                        .supported_actions
                        .iter()
                        .any(|a| a == "set_hotspot_read")
                {
                    return Err(ServerError::InvalidRequest(
                        "Desktop does not support reading state for this hotspot".into(),
                    ));
                }
                hotspot_read_state::mark(store, id, read).await?;
                if item.read != Some(read) {
                    item.read = Some(read);
                    snap.updated_at = now();
                }
                return Ok(());
            }
        }
        drop(snapshot);
        if is_native_feed_id(id) {
            let seq = id["feed_".len()..].parse::<i64>().unwrap();
            let page = store.list_feed(None, seq.checked_add(1), 1).await?;
            if page
                .items
                .first()
                .is_some_and(|e| e.seq == seq && e.entry.source != "cuemesh.run")
            {
                return write_read_mark(store, &native_read_key(seq), json!({"read":read})).await;
            }
        }
        Err(ServerError::NotFound(
            "Hotspot is not present in this account's feed".into(),
        ))
    }

    pub async fn dispatch(
        &self,
        action: &str,
        params: Value,
        agent_id: Option<String>,
        run_id: Option<String>,
        session_id: Option<String>,
    ) -> Result<(SurfaceActionEvent, usize), ServerError> {
        let validated_params = validate_surface_action(action, params)?;
        let mut guard = self.history.lock().await;
        if action == "set_hotspot_read" {
            if let (Some(id), Some(read)) = (
                validated_params["id"].as_str(),
                validated_params["read"].as_bool(),
            ) {
                self.mark_read(id, read).await?;
            }
        }
        if action == "set_hotspot_like" {
            if let (Some(id), Some(liked)) = (
                validated_params.get("id").and_then(Value::as_str),
                validated_params.get("liked").and_then(Value::as_bool),
            ) {
                let updated = self.set_hotspot_liked(id, liked).await;
                if !updated && id.starts_with("feed_") {
                    return Err(ServerError::InvalidRequest(format!(
                        "set_hotspot_like is not supported for native feed item '{id}'"
                    )));
                }
            }
        }
        guard.0 += 1;
        let ev = SurfaceActionEvent {
            catalog_revision: None,
            seq: guard.0,
            target_client_id: None,
            id: format!("act_{}", Uuid::new_v4().simple()),
            action: action.to_owned(),
            params: validated_params,
            agent_id,
            run_id,
            session_id,
            created_at: now(),
        };
        guard.1.push(ev.clone());
        if guard.1.len() > MAX_ACTION_HISTORY {
            let drain = guard.1.len() - MAX_ACTION_HISTORY;
            guard.1.drain(0..drain);
        }
        let delivered = self.tx.send(ev.clone()).unwrap_or(0);
        drop(guard);
        Ok((ev, delivered))
    }
}

fn native_read_key(seq: i64) -> String {
    format!("hotspot.read.native.{seq}")
}

async fn write_read_mark(store: &dyn Store, key: &str, value: Value) -> Result<(), ServerError> {
    let (revision, current) = store.settings(key).await?;
    if current != value {
        store.replace_settings(key, revision, value).await?;
    }
    Ok(())
}

pub(crate) fn validate_surface_action(action: &str, params: Value) -> Result<Value, ServerError> {
    let obj = params.as_object().cloned().unwrap_or_default();
    match action {
        "open_url" => {
            let url = obj
                .get("url")
                .and_then(Value::as_str)
                .ok_or_else(|| ServerError::InvalidRequest("open_url requires `url`".into()))?;
            let clean_url = sanitize_http_url(url)?;
            let title = obj
                .get("title")
                .and_then(Value::as_str)
                .map(|t| clamp_text(t, 120))
                .filter(|t| !t.is_empty());
            Ok(json!({ "url": clean_url, "title": title }))
        }
        "open_file" => {
            let fp = obj
                .get("file_path")
                .or_else(|| obj.get("filePath"))
                .or_else(|| obj.get("path"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty() && s.len() <= 512 && !s.chars().any(char::is_control))
                .ok_or_else(|| {
                    ServerError::InvalidRequest("open_file requires a valid `file_path`".into())
                })?;
            let title = obj
                .get("title")
                .and_then(Value::as_str)
                .map(|t| clamp_text(t, 120))
                .filter(|t| !t.is_empty());
            Ok(json!({ "filePath": fp, "title": title }))
        }
        "open_report" => {
            let title = obj
                .get("title")
                .and_then(Value::as_str)
                .map(|t| clamp_text(t, 120))
                .filter(|t| !t.is_empty())
                .unwrap_or_else(|| "Agent Report".into());
            let markdown = obj
                .get("markdown")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    ServerError::InvalidRequest("open_report requires `markdown`".into())
                })?;
            if markdown.len() > MAX_REPORT_MARKDOWN_BYTES {
                return Err(ServerError::InvalidRequest(format!(
                    "open_report markdown must be at most {MAX_REPORT_MARKDOWN_BYTES} bytes"
                )));
            }
            Ok(json!({ "title": title, "markdown": markdown }))
        }
        "open_artifact" => {
            let artifact_id = obj
                .get("artifact_id")
                .or_else(|| obj.get("artifactId"))
                .and_then(Value::as_str)
                .map(|s| clamp_text(s, 128))
                .filter(|s| !s.is_empty());
            let title = obj
                .get("title")
                .and_then(Value::as_str)
                .map(|t| clamp_text(t, 120))
                .filter(|t| !t.is_empty());
            Ok(json!({ "artifactId": artifact_id, "title": title }))
        }
        "open_session_tab" => {
            let session_id = obj
                .get("session_id")
                .or_else(|| obj.get("sessionId"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty() && s.len() <= 128 && !s.chars().any(char::is_control))
                .ok_or_else(|| {
                    ServerError::InvalidRequest("open_session_tab requires `session_id`".into())
                })?;
            let label = obj
                .get("label")
                .or_else(|| obj.get("title"))
                .and_then(Value::as_str)
                .map(|t| clamp_text(t, 120))
                .filter(|t| !t.is_empty());
            let agent_id = obj
                .get("agent_id")
                .or_else(|| obj.get("agentId"))
                .and_then(Value::as_str)
                .map(|t| clamp_text(t, 120))
                .filter(|t| !t.is_empty());
            let model = obj
                .get("model")
                .and_then(Value::as_str)
                .map(|t| clamp_text(t, 128))
                .filter(|t| !t.is_empty());
            let effort = obj
                .get("effort")
                .and_then(Value::as_str)
                .map(|t| clamp_text(t, 32))
                .filter(|t| !t.is_empty());
            let role = obj
                .get("role")
                .and_then(Value::as_str)
                .map(|t| clamp_text(t, 64))
                .filter(|t| !t.is_empty());
            let parent_session_id = obj
                .get("parent_session_id")
                .or_else(|| obj.get("parentSessionId"))
                .and_then(Value::as_str)
                .map(|t| clamp_text(t, 128))
                .filter(|t| !t.is_empty());
            let pane = obj
                .get("pane")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|p| matches!(*p, "right" | "main"))
                .unwrap_or("right");
            let activate = obj
                .get("activate")
                .and_then(Value::as_bool)
                .unwrap_or(pane == "main");
            let preserve_call = obj
                .get("preserve_call")
                .or_else(|| obj.get("preserveCall"))
                .and_then(Value::as_bool)
                .unwrap_or(true);
            Ok(json!({
                "sessionId": session_id,
                "label": label,
                "agentId": agent_id,
                "model": model,
                "effort": effort,
                "role": role,
                "parentSessionId": parent_session_id,
                "pane": pane,
                "activate": activate,
                "preserveCall": preserve_call,
            }))
        }
        "navigate_view" => {
            let view = obj
                .get("view")
                .and_then(Value::as_str)
                .map(str::trim)
                .unwrap_or("");
            if !matches!(
                view,
                "home"
                    | "feed"
                    | "memory"
                    | "automations"
                    | "files"
                    | "plugins"
                    | "runtimes"
                    | "trackers"
                    | "inbox"
                    | "settings"
            ) {
                return Err(ServerError::InvalidRequest(
                    "navigate_view requires `view` in: home, feed, memory, automations, files, plugins, runtimes, trackers, inbox, settings".into(),
                ));
            }
            Ok(json!({ "view": view }))
        }
        "toggle_right_pane" | "toggle_sidebar" => {
            let open = obj.get("open").and_then(Value::as_bool);
            Ok(json!({ "open": open }))
        }
        "collapse_side_panels" => {
            let left = match obj.get("left") {
                None | Some(Value::Null) => true,
                Some(Value::Bool(v)) => *v,
                Some(_) => {
                    return Err(ServerError::InvalidRequest(
                        "collapse_side_panels `left` must be a boolean".into(),
                    ));
                }
            };
            let right = match obj.get("right") {
                None | Some(Value::Null) => true,
                Some(Value::Bool(v)) => *v,
                Some(_) => {
                    return Err(ServerError::InvalidRequest(
                        "collapse_side_panels `right` must be a boolean".into(),
                    ));
                }
            };
            Ok(json!({ "left": left, "right": right }))
        }
        "get_appearance" => Ok(json!({})),
        "set_appearance" => {
            let theme = obj
                .get("theme")
                .and_then(Value::as_str)
                .map(str::trim)
                .unwrap_or("");
            if !matches!(theme, "light" | "dark" | "system") {
                return Err(ServerError::InvalidRequest(
                    "set_appearance requires `theme` in: light, dark, system".into(),
                ));
            }
            Ok(json!({ "theme": theme }))
        }
        "switch_workspace_mode" => {
            let mode = obj
                .get("mode")
                .and_then(Value::as_str)
                .map(str::trim)
                .unwrap_or("");
            if !matches!(mode, "muse" | "grok-bots" | "codex-dots") {
                return Err(ServerError::InvalidRequest(
                    "switch_workspace_mode requires `mode` in: muse, grok-bots, codex-dots".into(),
                ));
            }
            Ok(json!({ "mode": mode }))
        }
        "refresh_feed" => {
            let query = obj
                .get("query")
                .and_then(Value::as_str)
                .map(|q| clamp_text(q, 240))
                .filter(|q| !q.is_empty());
            Ok(json!({ "query": query }))
        }
        "set_hotspot_like" | "set_hotspot_read" => {
            let id = obj
                .get("id")
                .or_else(|| obj.get("item_id"))
                .or_else(|| obj.get("itemId"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| {
                    !s.is_empty()
                        && s.chars().count() <= 128
                        && !s.chars().any(char::is_control)
                        && !contains_credential_assignment(s)
                })
                .ok_or_else(|| {
                    ServerError::InvalidRequest(format!("{action} requires a valid `id`"))
                })?;
            if action == "set_hotspot_read" {
                let read = obj.get("read").and_then(Value::as_bool).ok_or_else(|| {
                    ServerError::InvalidRequest(
                        "set_hotspot_read requires explicit boolean `read`".into(),
                    )
                })?;
                return Ok(json!({"id": id, "read":read}));
            }
            let liked = obj.get("liked").and_then(Value::as_bool).ok_or_else(|| {
                ServerError::InvalidRequest(
                    "set_hotspot_like requires explicit boolean `liked`".into(),
                )
            })?;
            Ok(json!({ "id": id, "liked": liked }))
        }
        "schedules_updated" => Ok(Value::Object(obj)),
        other => Err(ServerError::InvalidRequest(format!(
            "Unsupported desktop UI action '{other}'"
        ))),
    }
}

fn sanitize_and_dedup_hotspots(items: &mut Vec<SurfaceHotspotItem>) -> Vec<(String, bool)> {
    items.truncate(MAX_HOTSPOTS * 4);
    for item in items.iter_mut() {
        item.id = clamp_text(&item.id, 128);
        item.title = clamp_text(&item.title, 240);
        item.summary = sanitize_optional(item.summary.take(), 480);
        item.topic_tag = sanitize_optional(item.topic_tag.take(), 64);
        item.source = sanitize_optional(item.source.take(), 64);
        item.link_url = item
            .link_url
            .take()
            .and_then(|u| sanitize_http_url(&u).ok());
        item.published_at = sanitize_optional(item.published_at.take(), 64);
    }
    let raw_observations = sort_and_dedup_hotspots_with_observations(items);
    items.truncate(MAX_HOTSPOTS);
    raw_observations
}

fn contains_credential_assignment(value: &str) -> bool {
    let lower = value.to_ascii_lowercase();
    ["token=", "api_key=", "apikey=", "secret=", "password="]
        .iter()
        .any(|needle| lower.contains(needle))
}

fn hotspot_dedup_key(item: &SurfaceHotspotItem) -> String {
    if let Some(url) = item
        .link_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return format!("url:{}", url.to_ascii_lowercase());
    }
    if !item.id.trim().is_empty() {
        return format!("id:{}", item.id.trim().to_ascii_lowercase());
    }
    format!(
        "title:{}|{}",
        item.source
            .as_deref()
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase(),
        item.title.trim().to_ascii_lowercase()
    )
}

fn merge_hotspot_items(existing: &mut SurfaceHotspotItem, incoming: SurfaceHotspotItem) {
    let stable_id = (!existing.id.trim().is_empty()).then(|| existing.id.clone());
    let same_id = !existing.id.trim().is_empty() && existing.id.trim() == incoming.id.trim();
    let canonical_read = existing.read;
    let incoming_read = incoming.read;
    let existing_ts = existing
        .published_at
        .as_deref()
        .and_then(superagent::parse_timestamp_ms);
    let incoming_ts = incoming
        .published_at
        .as_deref()
        .and_then(superagent::parse_timestamp_ms);
    let liked = existing.liked || incoming.liked;
    if (incoming_ts.is_some(), incoming_ts) > (existing_ts.is_some(), existing_ts) {
        let mut newer = incoming;
        newer.liked = liked;
        newer.read = if same_id || stable_id.is_none() {
            incoming_read.or(canonical_read)
        } else {
            canonical_read
        };
        *existing = newer;
    } else {
        existing.liked = liked;
        existing.read = if same_id || stable_id.is_none() {
            canonical_read.or(incoming_read)
        } else {
            canonical_read
        };
        if existing.summary.is_none() {
            existing.summary = incoming.summary;
        }
        if existing.topic_tag.is_none() {
            existing.topic_tag = incoming.topic_tag;
        }
    }
    if let Some(stable_id) = stable_id {
        existing.id = stable_id;
    }
}

fn hotspot_group_keys(item: &SurfaceHotspotItem) -> std::collections::BTreeSet<String> {
    let mut keys = std::collections::BTreeSet::new();
    let id = item.id.trim();
    if !id.is_empty() {
        keys.insert(format!("id:{}", id.to_ascii_lowercase()));
    }
    keys.insert(hotspot_dedup_key(item));
    keys
}

fn sort_and_dedup_hotspots_with_observations(
    items: &mut Vec<SurfaceHotspotItem>,
) -> Vec<(String, bool)> {
    let mut deduped: Vec<(SurfaceHotspotItem, std::collections::BTreeSet<String>)> =
        Vec::with_capacity(items.len());
    // Retain all original (id, read) observations before merges or display
    // truncation so surviving, alias-discarded, and truncated pending marks can
    // all be acknowledged in one atomic reconciliation write.
    let mut raw_observations = std::collections::BTreeSet::<(String, bool)>::new();
    for item in items.drain(..) {
        let id_key = item.id.trim().to_owned();
        if !id_key.is_empty() {
            if let Some(read) = item.read {
                raw_observations.insert((id_key.clone(), read));
            }
        }
        let item_keys = hotspot_group_keys(&item);
        let matching: Vec<usize> = deduped
            .iter()
            .enumerate()
            .filter_map(|(idx, (_, keys))| {
                item_keys.iter().any(|k| keys.contains(k)).then_some(idx)
            })
            .collect();
        if matching.is_empty() {
            deduped.push((item, item_keys));
            continue;
        }

        let mut canonical_idx = matching
            .iter()
            .copied()
            .find(|idx| !id_key.is_empty() && deduped[*idx].0.id.trim() == id_key)
            .unwrap_or(matching[0]);
        let mut other_indices: Vec<usize> = matching
            .into_iter()
            .filter(|idx| *idx != canonical_idx)
            .collect();
        other_indices.sort_unstable_by(|a, b| b.cmp(a));
        for idx in other_indices {
            let (other, other_keys) = deduped.remove(idx);
            if idx < canonical_idx {
                canonical_idx -= 1;
            }
            deduped[canonical_idx].1.extend(other_keys);
            merge_hotspot_items(&mut deduped[canonical_idx].0, other);
        }
        deduped[canonical_idx].1.extend(item_keys);
        merge_hotspot_items(&mut deduped[canonical_idx].0, item);
    }
    let mut sorted: Vec<SurfaceHotspotItem> = deduped.into_iter().map(|(item, _)| item).collect();
    sorted.sort_by(|a, b| {
        let ta = a
            .published_at
            .as_deref()
            .and_then(superagent::parse_timestamp_ms);
        let tb = b
            .published_at
            .as_deref()
            .and_then(superagent::parse_timestamp_ms);
        tb.is_some()
            .cmp(&ta.is_some())
            .then_with(|| tb.cmp(&ta))
            .then_with(|| {
                b.published_at
                    .as_deref()
                    .unwrap_or("")
                    .cmp(a.published_at.as_deref().unwrap_or(""))
            })
    });
    *items = sorted;
    raw_observations.into_iter().collect()
}

pub(crate) async fn query_hotspots_core(
    state: &AppState,
    query: Option<&str>,
    topic: Option<&str>,
    limit: usize,
    sort_mode: Option<&str>,
    unread_only: bool,
) -> Result<Value, ServerError> {
    let cap = limit.clamp(1, MAX_HOTSPOTS);
    let q_low = query.unwrap_or("").trim().to_lowercase();
    let topic_low = topic.unwrap_or("").trim().to_lowercase();
    let sort = sort_mode.unwrap_or("latest");

    let snapshot = state.surface_bridge.snapshot().await;
    type Ranked = (Option<i64>, bool, String, Value);
    let mut ranked = Vec::<Ranked>::new();
    let mut unread = 0usize;
    let mut unknown = 0usize;
    let mut total = 0usize;
    let liked_first = matches!(sort, "liked_first" | "highlight_first");
    let rank_page = |items: &mut Vec<Ranked>| {
        items.sort_by(|a, b| {
            (liked_first && b.1)
                .cmp(&(liked_first && a.1))
                .then_with(|| b.0.cmp(&a.0))
                .then_with(|| superagent::compare_created_at_desc(&a.2, &b.2))
        });
        items.truncate(cap);
    };
    let mut seen_titles: std::collections::HashSet<(String, String)> =
        std::collections::HashSet::new();

    if let Some(snap) = snapshot.as_ref() {
        for item in &snap.hotspots {
            if !topic_low.is_empty() {
                let tag = item.topic_tag.as_deref().unwrap_or("").to_lowercase();
                if !tag.contains(&topic_low) {
                    continue;
                }
            }
            if !q_low.is_empty() {
                let hay = format!(
                    "{} {} {} {}",
                    item.title,
                    item.summary.as_deref().unwrap_or(""),
                    item.topic_tag.as_deref().unwrap_or(""),
                    item.source.as_deref().unwrap_or("")
                )
                .to_lowercase();
                if !hay.contains(&q_low) {
                    continue;
                }
            }
            let src_key = item
                .source
                .as_deref()
                .unwrap_or("desktop_feed")
                .trim()
                .to_ascii_lowercase();
            let title_key = item.title.trim().to_ascii_lowercase();
            seen_titles.insert((src_key, title_key));
            total += 1;
            unknown += usize::from(item.read.is_none());
            unread += usize::from(item.read == Some(false));
            if unread_only && item.read != Some(false) {
                continue;
            }
            let ts_ms = item
                .published_at
                .as_deref()
                .and_then(superagent::parse_timestamp_ms);
            let raw_ts = item.published_at.clone().unwrap_or_default();
            ranked.push((
                ts_ms,
                item.liked,
                raw_ts,
                json!({
                    "id": item.id,
                    "title": item.title,
                    "summary": item.summary,
                    "topicTag": item.topic_tag,
                    "source": item.source,
                    "linkUrl": item.link_url,
                    "publishedAt": item.published_at,
                    "publishedAtMs": ts_ms,
                    "liked": item.liked,
                    "read": item.read,
                    "origin": "desktop_feed",
                }),
            ));
        }
    }

    // Supplement with CueMesh native feed entries (excluding internal
    // `cuemesh.run` completion noise and sorted deterministically by timestamp).
    let mut before = None;
    loop {
        let page = state.store.list_feed(None, before, 100).await?;
        let mut feed_items: Vec<_> = page
            .items
            .into_iter()
            .filter(|e| e.entry.source != "cuemesh.run")
            .collect();
        superagent::sort_feed_entries(&mut feed_items, "latest");
        let keys: Vec<_> = feed_items
            .iter()
            .map(|entry| native_read_key(entry.seq))
            .collect();
        let marks = if keys.is_empty() {
            Vec::new()
        } else {
            state.store.settings_many(&keys).await?
        };
        for (entry, mark) in feed_items.into_iter().zip(marks) {
            let inner = &entry.entry;
            if !topic_low.is_empty() {
                let tag_hay =
                    format!("{} {} {}", inner.kind, inner.source, inner.title).to_lowercase();
                if !tag_hay.contains(&topic_low) {
                    continue;
                }
            }
            if !q_low.is_empty()
                && !inner.title.to_lowercase().contains(&q_low)
                && !inner.body.to_lowercase().contains(&q_low)
                && !inner.kind.to_lowercase().contains(&q_low)
                && !inner.source.to_lowercase().contains(&q_low)
            {
                continue;
            }
            let src_key = inner.source.trim().to_ascii_lowercase();
            let title_key = inner.title.trim().to_ascii_lowercase();
            if !seen_titles.insert((src_key, title_key)) {
                continue;
            }
            let read = mark["read"].as_bool().unwrap_or(false);
            total += 1;
            unread += usize::from(!read);
            if unread_only && read {
                continue;
            }
            let ts_ms = if entry.observed_at_ms > 0 {
                Some(entry.observed_at_ms)
            } else {
                superagent::parse_timestamp_ms(&entry.created_at)
            };
            let highlighted = matches!(
                inner.style.as_deref(),
                Some("highlight" | "breaking" | "pinned" | "alert" | "featured")
            );
            ranked.push((
                ts_ms,
                highlighted,
                entry.created_at.clone(),
                json!({
                    "id": format!("feed_{}", entry.seq),
                    "title": inner.title,
                    "summary": inner.body.chars().take(360).collect::<String>(),
                    "topicTag": inner.kind,
                    "source": inner.agent_id.as_deref().unwrap_or(&inner.source),
                    "linkUrl": Value::Null,
                    "publishedAt": entry.created_at,
                    "publishedAtMs": ts_ms,
                    "liked": highlighted,
                    "read": read,
                    "origin": "cuemesh_feed",
                }),
            ));
        }
        // Keep only the best page between batches. Counting still visits
        // every matching native entry, independent of the requested limit.
        rank_page(&mut ranked);
        before = page.next_before;
        if before.is_none() {
            break;
        }
    }

    let items: Vec<Value> = ranked.into_iter().map(|(_, _, _, v)| v).collect();

    let subscriptions = snapshot
        .as_ref()
        .map(|s| s.subscriptions.clone())
        .unwrap_or_default();

    Ok(json!({
        "sort": sort,
        "count": items.len(),
        "unreadCount": (unknown == 0).then_some(unread),
        "knownUnreadCount": unread,
        "totalCount": if unread_only { unread } else { total },
        "readStateKnown": unknown == 0,
        "unreadOnly": unread_only,
        "unknownReadCount": unknown,
        "updatedAt": snapshot.as_ref().map(|s| s.updated_at.clone()),
        "clientConnected": state.surface_bridge.subscriber_count() > 0 || snapshot.is_some(),
        "subscriptions": subscriptions,
        "hotspots": items,
    }))
}

pub(super) async fn get_client_state(
    accounts::ScopedState(state): accounts::ScopedState,
) -> Json<Value> {
    let snap = state.surface_bridge.snapshot().await;
    Json(json!({
        "connected": state.surface_bridge.subscriber_count() > 0 || snap.is_some(),
        "subscribers": state.surface_bridge.subscriber_count(),
        "state": snap,
    }))
}

pub(super) async fn update_client_state(
    accounts::ScopedState(state): accounts::ScopedState,
    headers: HeaderMap,
    Json(mut incoming): Json<SurfaceSnapshot>,
) -> Result<Json<Value>, ServerError> {
    let key = targeted::connection_key(&headers)?;
    incoming.lifetime = state
        .surface_bridge
        .clients
        .binding(key, &incoming.client_id)?;
    let saved = state.surface_bridge.sync_snapshot(incoming, key).await?;
    Ok(Json(json!({
        "ok": true,
        "updatedAt": saved.updated_at,
        "hotspotCount": saved.hotspots.len(),
        "tabCount": saved.open_tabs.len(),
        "dccCount": saved.online_dccs.len(),
    })))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct PostClientActionRequest {
    pub action: String,
    #[serde(default)]
    pub params: Value,
    #[serde(default)]
    pub agent_id: Option<String>,
    #[serde(default)]
    pub run_id: Option<String>,
    #[serde(default)]
    pub session_id: Option<String>,
}

pub(super) async fn post_client_action(
    accounts::ScopedState(state): accounts::ScopedState,
    Json(req): Json<PostClientActionRequest>,
) -> Result<Json<Value>, ServerError> {
    let (ev, delivered) = state
        .surface_bridge
        .dispatch(
            req.action.trim(),
            req.params,
            req.agent_id,
            req.run_id,
            req.session_id,
        )
        .await?;
    Ok(Json(json!({
        "dispatched": true,
        "deliveredSubscribers": delivered,
        "event": ev,
    })))
}

pub(super) async fn post_client_action_result(
    accounts::ScopedState(state): accounts::ScopedState,
    headers: HeaderMap,
    Json(mut incoming): Json<SurfaceActionResult>,
) -> Result<Json<Value>, ServerError> {
    if targeted::is_private(incoming.action_id.trim()) {
        let key = targeted::connection_key(&headers)?.ok_or(ServerError::Forbidden)?;
        SurfaceBridgeRegistry::validate_result(&mut incoming)?;
        state.surface_bridge.clients.deliver_result(key, incoming)?;
        return Ok(Json(json!({ "ok": true })));
    }
    let saved = state.surface_bridge.record_result(incoming).await?;
    Ok(Json(json!({
        "ok": true,
        "result": saved,
    })))
}

pub(super) async fn get_client_action_result(
    accounts::ScopedState(state): accounts::ScopedState,
    Path(action_id): Path<String>,
) -> Result<Json<Value>, ServerError> {
    let Some(saved) = state.surface_bridge.action_result(&action_id).await else {
        return Err(ServerError::NotFound(format!(
            "No action result recorded for '{action_id}'"
        )));
    };
    Ok(Json(json!({
        "ok": true,
        "result": saved,
    })))
}

#[derive(Debug, Deserialize, Default)]
pub(super) struct ActionStreamQuery {
    #[serde(default)]
    pub after: Option<u64>,
    #[serde(default, rename = "clientId")]
    pub client_id: Option<String>,
}

pub(super) async fn stream_client_actions(
    accounts::ScopedState(state): accounts::ScopedState,
    Query(query): Query<ActionStreamQuery>,
) -> Result<impl axum::response::IntoResponse, ServerError> {
    let after = query.after.unwrap_or(0);
    let mut rx = state.surface_bridge.tx.subscribe();
    let connection = query
        .client_id
        .map(|id| state.surface_bridge.clients.register(id))
        .transpose()?;
    let mut headers = HeaderMap::new();
    if let Some(binding) = &connection {
        headers.insert(targeted::CONNECTION_HEADER, binding.response_header()?);
        headers.insert(
            header::CACHE_CONTROL,
            http::HeaderValue::from_static("no-store"),
        );
    }
    let replay: Vec<SurfaceActionEvent> = if after > 0 {
        state
            .surface_bridge
            .history
            .lock()
            .await
            .1
            .iter()
            .filter(|ev| ev.seq > after)
            .cloned()
            .collect()
    } else {
        Vec::new()
    };

    let (tx, out_rx) = mpsc::channel::<Result<Event, Infallible>>(64);
    tokio::spawn(async move {
        let mut last_seq = after;
        for ev in replay {
            last_seq = ev.seq;
            let data = serde_json::to_string(&ev).unwrap_or_else(|_| "{}".into());
            let sse = Event::default()
                .id(ev.seq.to_string())
                .event("client.action")
                .data(data);
            if tx.send(Ok(sse)).await.is_err() {
                return;
            }
        }
        loop {
            let received = tokio::select! {
                biased;
                _ = tx.closed() => break,
                received = rx.recv() => received,
            };
            match received {
                Ok(ev) => {
                    if ev.seq <= last_seq {
                        continue;
                    }
                    last_seq = ev.seq;
                    let ev = if targeted::is_private(&ev.id) {
                        let Some(event) = connection.as_ref().and_then(|c| c.request(&ev.id))
                        else {
                            continue;
                        };
                        event
                    } else {
                        ev
                    };
                    let data = serde_json::to_string(&ev).unwrap_or_else(|_| "{}".into());
                    let sse = Event::default()
                        .id(ev.seq.to_string())
                        .event("client.action")
                        .data(data);
                    if tx.send(Ok(sse)).await.is_err() {
                        break;
                    }
                }
                Err(broadcast::error::RecvError::Lagged(_)) => continue,
                Err(broadcast::error::RecvError::Closed) => break,
            }
        }
    });

    let stream = Sse::new(tokio_stream::wrappers::ReceiverStream::new(out_rx))
        .keep_alive(KeepAlive::new().interval(Duration::from_secs(15)));
    Ok((headers, stream))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn shared_tabs_never_republish_private_preview_details_from_legacy_clients() {
        let bridge = SurfaceBridgeRegistry::default();
        let preview = SurfaceTabInfo {
            id: "tab-file-private-id".into(),
            kind: "media".into(),
            title: "private-title".into(),
            url: Some("/artifacts/private-render.png".into()),
            file_path: Some("/private-shot/render.png".into()),
        };
        let saved = bridge
            .update_snapshot(SurfaceSnapshot {
                open_tabs: vec![
                    preview.clone(),
                    SurfaceTabInfo {
                        kind: "private-type".into(),
                        ..preview
                    },
                ],
                ..Default::default()
            })
            .await;
        for snapshot in [saved, bridge.snapshot().await.unwrap()] {
            let tabs = serde_json::to_value(&snapshot.open_tabs).unwrap();
            assert!(!tabs.to_string().contains("private"));
            assert_eq!(tabs[0]["id"], "slot-1");
            assert_eq!(tabs[1]["id"], "slot-2");
            assert_eq!(tabs[0]["kind"], "media");
            assert_eq!(tabs[1]["kind"], "unknown");
            assert!(tabs[0].get("url").is_none() && tabs[0].get("filePath").is_none());
        }
    }

    #[tokio::test]
    async fn surface_bridge_mirrors_hotspots_and_validates_ui_actions() {
        let bridge = SurfaceBridgeRegistry::default();
        let saved = bridge
            .update_snapshot(SurfaceSnapshot {
                client_id: "dcc-mcp-desktop".into(),
                app_name: "DCC Buddy Desktop".into(),
                workspace_mode: Some("muse".into()),
                active_view: Some("home".into()),
                hotspots: vec![
                    SurfaceHotspotItem {
                        id: "h1".into(),
                        title: "Blender 5.0 Geometry Nodes Update".into(),
                        topic_tag: Some("Blender".into()),
                        source: Some("GitHub".into()),
                        link_url: Some("https://blender.org/news".into()),
                        ..Default::default()
                    },
                    SurfaceHotspotItem {
                        id: "h2".into(),
                        title: "Invalid JS URL filtered".into(),
                        link_url: Some("javascript:alert(1)".into()),
                        ..Default::default()
                    },
                ],
                ..Default::default()
            })
            .await;
        assert_eq!(saved.hotspots.len(), 2);
        assert_eq!(
            saved.hotspots[0].link_url.as_deref(),
            Some("https://blender.org/news")
        );
        assert_eq!(saved.hotspots[1].link_url, None);

        // Allowlisted URL action succeeds and reaches live subscriber.
        let mut rx = bridge.tx.subscribe();
        let (ev, delivered) = bridge
            .dispatch(
                "open_url",
                json!({ "url": "https://blender.org/news", "title": "Blender News" }),
                Some("voxy-lead".into()),
                Some("run_1".into()),
                None,
            )
            .await
            .unwrap();
        assert_eq!(delivered, 1);
        assert_eq!(ev.action, "open_url");
        let received = rx.recv().await.unwrap();
        assert_eq!(received.params["url"], "https://blender.org/news");

        // Unsafe URL schemes and unknown views are rejected.
        assert!(bridge
            .dispatch(
                "open_url",
                json!({ "url": "javascript:alert(1)" }),
                None,
                None,
                None
            )
            .await
            .is_err());
        assert!(bridge
            .dispatch(
                "navigate_view",
                json!({ "view": "evil_panel" }),
                None,
                None,
                None
            )
            .await
            .is_err());
    }

    #[tokio::test]
    async fn surface_bridge_sorts_dedups_and_truncates_hotspots_by_utc_timestamp() {
        let bridge = SurfaceBridgeRegistry::default();
        // Mix timezone offsets (+08:00 vs Z), fractional seconds, RFC 2822 RSS dates,
        // undated items, duplicates, and > MAX_HOTSPOTS (60) items where the truly
        // newest item arrives at the very tail of the array.
        let mut hotspots = Vec::new();
        for idx in 0..65 {
            hotspots.push(SurfaceHotspotItem {
                id: format!("old-{idx}"),
                title: format!("Older Feed Item {idx}"),
                published_at: Some(format!("2026-12-10T00:{:02}:00Z", idx % 60)),
                ..Default::default()
            });
        }
        // Undated item pushed early must sink behind all dated items.
        hotspots.insert(
            0,
            SurfaceHotspotItem {
                id: "undated".into(),
                title: "Undated Item".into(),
                published_at: Some("recently".into()),
                ..Default::default()
            },
        );
        // Add mixed-format newer items at the tail past MAX_HOTSPOTS.
        hotspots.push(SurfaceHotspotItem {
            id: "cn-tz".into(),
            title: "CST +08:00 (02:00 UTC)".into(),
            published_at: Some("2026-12-15T10:00:00+08:00".into()),
            ..Default::default()
        });
        hotspots.push(SurfaceHotspotItem {
            id: "utc-z".into(),
            title: "UTC Z (05:00:00 UTC)".into(),
            published_at: Some("2026-12-15T05:00:00Z".into()),
            ..Default::default()
        });
        hotspots.push(SurfaceHotspotItem {
            id: "utc-frac".into(),
            title: "UTC Frac (05:00:00.500 UTC)".into(),
            published_at: Some("2026-12-15T05:00:00.500Z".into()),
            link_url: Some("https://example.com/frac".into()),
            liked: false,
            ..Default::default()
        });
        // Duplicate URL with liked=true should merge without duplicating.
        hotspots.push(SurfaceHotspotItem {
            id: "utc-frac-dup".into(),
            title: "UTC Frac Duplicate".into(),
            published_at: Some("2026-12-15T05:00:00.500Z".into()),
            link_url: Some("https://example.com/frac".into()),
            liked: true,
            ..Default::default()
        });
        // RSS RFC 2822 newest item ("Fri, 18 Dec 2026 ...").
        hotspots.push(SurfaceHotspotItem {
            id: "rss-newest".into(),
            title: "RSS Friday Newest".into(),
            published_at: Some("Fri, 18 Dec 2026 09:00:00 GMT".into()),
            ..Default::default()
        });

        let saved = bridge
            .update_snapshot(SurfaceSnapshot {
                client_id: "dcc-mcp-desktop".into(),
                app_name: "DCC Buddy Desktop".into(),
                hotspots,
                ..Default::default()
            })
            .await;

        assert_eq!(saved.hotspots.len(), MAX_HOTSPOTS);
        assert_eq!(saved.hotspots[0].id, "rss-newest");
        assert_eq!(saved.hotspots[1].id, "utc-frac");
        assert!(saved.hotspots[1].liked, "dedup must preserve liked=true");
        assert_eq!(saved.hotspots[2].id, "utc-z");
        assert_eq!(saved.hotspots[3].id, "cn-tz");
        assert!(
            !saved.hotspots.iter().any(|h| h.id == "undated"),
            "undated item must sink behind 60 dated items and be truncated last"
        );
    }

    #[tokio::test]
    async fn read_marks_survive_replay_and_counts_precede_the_page_limit() {
        use crate::context_recall::tests::state;
        let state = state().await;
        let bridge = &state.surface_bridge;
        let snapshot: SurfaceSnapshot = serde_json::from_value(json!({
            "supportedActions":["set_hotspot_read"],
            "hotspots":[
                {"id":"a","title":"Lighting","topicTag":"3d","read":false,"liked":true},
                {"id":"b","title":"Modeling","topicTag":"3d","read":false},
                {"id":"c","title":"Sound","topicTag":"audio","read":true}
            ]
        }))
        .unwrap();
        bridge.sync_snapshot(snapshot.clone(), None).await.unwrap();
        async fn check(state: &AppState, count: usize) {
            let page = query_hotspots_core(state, None, None, 1, None, true)
                .await
                .unwrap();
            assert_eq!(page["unreadCount"], count);
            assert_eq!(page["count"], count.min(1));
            if count > 0 {
                assert_eq!(page["hotspots"][0]["read"], false);
            }
        }
        check(&state, 2).await;
        let audio = query_hotspots_core(&state, None, Some("audio"), 1, None, false)
            .await
            .unwrap();
        assert_eq!(audio["unreadCount"], 0);
        let update = |id: &'static str, read| {
            bridge.dispatch(
                "set_hotspot_read",
                json!({"id":id, "read":read}),
                None,
                None,
                None,
            )
        };
        update("a", true).await.unwrap();
        update("a", true).await.unwrap();
        bridge.sync_snapshot(snapshot.clone(), None).await.unwrap();
        check(&state, 1).await;
        let restarted = SurfaceBridgeRegistry::with_store(state.store.clone());
        let replay = restarted
            .sync_snapshot(snapshot.clone(), None)
            .await
            .unwrap();
        assert_eq!(replay.hotspots[0].read, Some(true));
        assert!(replay.hotspots[0].liked);
        bridge.sync_snapshot(replay, None).await.unwrap();
        update("a", false).await.unwrap();
        check(&state, 2).await;
        update("a", true).await.unwrap();
        update("b", true).await.unwrap();
        check(&state, 0).await;
        assert!(update("nonexistent", true).await.is_err());
        assert!(
            validate_surface_action("set_hotspot_read", json!({"id":"a","read":"true"})).is_err()
        );
        let other = crate::context_recall::tests::state().await;
        other
            .surface_bridge
            .sync_snapshot(snapshot, None)
            .await
            .unwrap();
        check(&other, 2).await;
    }

    #[tokio::test]
    async fn legacy_hotspot_read_status_is_unknown_and_never_inferred_from_likes() {
        let state = crate::context_recall::tests::state().await;
        let bridge = &state.surface_bridge;
        let legacy = serde_json::from_value(json!({
            "hotspots":[{"id":"old","title":"Old","liked":true},
                        {"id":"new","title":"New","read":false}]
        }))
        .unwrap();
        bridge.sync_snapshot(legacy, None).await.unwrap();
        let all = query_hotspots_core(&state, None, None, 10, None, false)
            .await
            .unwrap();
        assert_eq!(all["unreadCount"], Value::Null);
        assert_eq!(all["unknownReadCount"], 1);
        assert_eq!(all["knownUnreadCount"], 1);
        assert_eq!(all["hotspots"][0]["read"], Value::Null);
        let confirmed = query_hotspots_core(&state, None, None, 10, None, true)
            .await
            .unwrap();
        assert_eq!(confirmed["count"], 1);
        assert_eq!(confirmed["hotspots"][0]["id"], "new");
        assert!(bridge
            .dispatch(
                "set_hotspot_read",
                json!({"id":"old","read":true}),
                None,
                None,
                None
            )
            .await
            .is_err());
    }

    #[tokio::test]
    async fn native_read_marks_include_matches_past_the_first_feed_page() {
        let state = crate::context_recall::tests::state().await;
        let mut first = String::new();
        for i in 0..103 {
            let entry = state
                .store
                .append_feed(cuemesh_persist::NewFeedEntry {
                    agent_id: None,
                    source: "test-feed".into(),
                    event_key: format!("post-{i}"),
                    kind: "news".into(),
                    title: format!("Event {i}"),
                    body: String::new(),
                    style: None,
                })
                .await
                .unwrap();
            if i == 0 {
                first = format!("feed_{}", entry.seq);
            }
        }
        let page = query_hotspots_core(&state, None, None, 1, None, true)
            .await
            .unwrap();
        assert_eq!(page["unreadCount"], 103);
        assert_eq!(page["count"], 1);
        state
            .surface_bridge
            .dispatch(
                "set_hotspot_read",
                json!({"id":first,"read":true}),
                None,
                None,
                None,
            )
            .await
            .unwrap();
        let page = query_hotspots_core(&state, Some("Event 0"), None, 1, None, false)
            .await
            .unwrap();
        assert_eq!(page["unreadCount"], 0);
        assert_eq!(page["hotspots"][0]["read"], true);
        assert_eq!(page["hotspots"][0]["liked"], false);
    }

    #[tokio::test]
    async fn set_hotspot_like_and_subscriptions_are_explicit_and_idempotent() {
        let bridge = SurfaceBridgeRegistry::default();
        let saved = bridge
            .update_snapshot(SurfaceSnapshot {
                client_id: "desktop".into(),
                app_name: "DCC Buddy Desktop".into(),
                subscriptions: vec![
                    "Blender".into(),
                    "blender".into(),
                    "  ".into(),
                    "MCP".into(),
                ],
                hotspots: vec![
                    SurfaceHotspotItem {
                        id: "item-1".into(),
                        title: "First".into(),
                        liked: false,
                        ..Default::default()
                    },
                    SurfaceHotspotItem {
                        id: "item-2".into(),
                        title: "Second".into(),
                        liked: false,
                        ..Default::default()
                    },
                ],
                ..Default::default()
            })
            .await;
        assert_eq!(saved.subscriptions, vec!["Blender", "MCP"]);

        assert!(validate_surface_action("set_hotspot_like", json!({ "id": "item-2" })).is_err());
        assert!(
            validate_surface_action("set_hotspot_like", json!({ "id": " ", "liked": true }))
                .is_err()
        );
        assert!(validate_surface_action(
            "set_hotspot_like",
            json!({ "id": "token=supersecret", "liked": true })
        )
        .is_err());
        let unicode_128 = "项".repeat(128);
        assert!(validate_surface_action(
            "set_hotspot_like",
            json!({ "id": unicode_128, "liked": true })
        )
        .is_ok());
        assert!(bridge
            .dispatch(
                "set_hotspot_like",
                json!({ "id": "feed_1", "liked": true }),
                None,
                None,
                None,
            )
            .await
            .is_err());
        let ok =
            validate_surface_action("set_hotspot_like", json!({ "id": "item-2", "liked": true }))
                .unwrap();
        assert_eq!(ok, json!({ "id": "item-2", "liked": true }));

        assert!(bridge.set_hotspot_liked("item-2", true).await);
        // Retry with liked=true must remain true (no toggle semantics).
        assert!(bridge.set_hotspot_liked("item-2", true).await);
        assert!(!bridge.set_hotspot_liked("missing-id", true).await);
        let snap = bridge.snapshot().await.unwrap();
        assert!(!snap.hotspots[0].liked);
        assert!(snap.hotspots[1].liked);

        assert!(bridge.set_hotspot_liked("item-2", false).await);
        let snap = bridge.snapshot().await.unwrap();
        assert!(!snap.hotspots[1].liked);

        // Dispatch path must update the snapshot cache synchronously before broadcasting.
        let mut rx = bridge.tx.subscribe();
        let snap_guard = bridge.snapshot.lock().await;
        let bridge_for_task = bridge.clone();
        let handle = tokio::spawn(async move {
            bridge_for_task
                .dispatch(
                    "set_hotspot_like",
                    json!({ "id": "item-1", "liked": true }),
                    None,
                    None,
                    None,
                )
                .await
        });
        for _ in 0..5 {
            tokio::task::yield_now().await;
        }
        assert!(
            rx.try_recv().is_err(),
            "broadcast must wait for snapshot update"
        );
        drop(snap_guard);
        let (ev, delivered) = handle.await.unwrap().unwrap();
        assert_eq!(delivered, 1);
        assert_eq!(ev.action, "set_hotspot_like");
        let received = rx.recv().await.unwrap();
        assert_eq!(received.action, "set_hotspot_like");
        let snap = bridge.snapshot().await.unwrap();
        assert!(
            snap.hotspots[0].liked,
            "dispatch must update snapshot before broadcast"
        );
        assert!(!snap.hotspots[1].liked);
    }
    async fn make_hotspot_test_state(root: &std::path::Path) -> AppState {
        let db = root.join("cuemesh.db");
        let relational = cuemesh_persist::RelationalStore::open(&db).unwrap();
        relational.migrate().await.unwrap();
        let store: Arc<dyn crate::Store> = Arc::new(relational);
        let manifest_dir = root.join("manifests");
        std::fs::create_dir_all(&manifest_dir).unwrap();
        std::fs::write(
            manifest_dir.join("cuemesh.yaml"),
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata:
  name: test-hotspots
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
            Some("hotspot-token".into()),
        )
        .unwrap()
        .with_personal_directory(root.join("personal"))
        .with_accounts_directory(root.join("accounts"))
    }

    #[tokio::test]
    async fn hotspot_read_state_counts_filters_idempotency_legacy_and_restart() {
        let tmp = tempfile::tempdir().unwrap();
        let state = make_hotspot_test_state(tmp.path()).await;

        // Validation guards: explicit boolean `read` and safe non-empty `id`.
        assert!(validate_surface_action("set_hotspot_read", json!({ "id": "h1" })).is_err());
        assert!(
            validate_surface_action("set_hotspot_read", json!({ "id": " ", "read": true }))
                .is_err()
        );
        assert!(validate_surface_action(
            "set_hotspot_read",
            json!({ "id": "token=secret", "read": true })
        )
        .is_err());
        assert_eq!(
            validate_surface_action("set_hotspot_read", json!({ "id": "h1", "read": true }))
                .unwrap(),
            json!({ "id": "h1", "read": true })
        );

        // Legacy client omits `read` on all 3 items -> explicit unknown, NOT 0 or 3 unread.
        state
            .surface_bridge
            .update_snapshot(SurfaceSnapshot {
                client_id: "legacy-desktop".into(),
                app_name: "DCC Buddy Desktop".into(),
                hotspots: vec![
                    SurfaceHotspotItem {
                        id: "legacy-1".into(),
                        title: "Legacy One".into(),
                        topic_tag: Some("Blender".into()),
                        published_at: Some("2026-12-27T10:00:00Z".into()),
                        ..Default::default()
                    },
                    SurfaceHotspotItem {
                        id: "legacy-2".into(),
                        title: "Legacy Two".into(),
                        topic_tag: Some("Maya".into()),
                        published_at: Some("2026-12-27T09:00:00Z".into()),
                        ..Default::default()
                    },
                    SurfaceHotspotItem {
                        id: "legacy-3".into(),
                        title: "Legacy Three".into(),
                        topic_tag: Some("Blender".into()),
                        published_at: Some("2026-12-27T08:00:00Z".into()),
                        ..Default::default()
                    },
                ],
                ..Default::default()
            })
            .await;

        let legacy = query_hotspots_core(&state, None, None, 1, None, false)
            .await
            .unwrap();
        assert_eq!(legacy["count"], 1);
        assert_eq!(legacy["totalCount"], 3);
        assert!(
            legacy["unreadCount"].is_null(),
            "legacy unknown must not report 0"
        );
        assert_eq!(legacy["knownUnreadCount"], 0);
        assert_eq!(legacy["unknownReadCount"], 3);
        assert_eq!(legacy["readStateKnown"], false);
        assert!(legacy["hotspots"][0]["read"].is_null());

        let legacy_unread_only = query_hotspots_core(&state, None, None, 10, None, true)
            .await
            .unwrap();
        assert_eq!(legacy_unread_only["count"], 0);
        assert_eq!(legacy_unread_only["totalCount"], 0);
        assert!(legacy_unread_only["unreadCount"].is_null());
        assert_eq!(legacy_unread_only["unknownReadCount"], 3);
        assert_eq!(legacy_unread_only["readStateKnown"], false);
        assert!(
            state
                .store
                .settings(hotspot_read_state::KEY)
                .await
                .unwrap()
                .0
                == 0,
            "read-only queries must never write read-state storage"
        );

        // Modern client pushes 3 items (2 unread, 1 read); limit=1 must still report 2 unread.
        let mut modern_items = vec![
            SurfaceHotspotItem {
                id: "h1".into(),
                title: "Blender 5.1".into(),
                topic_tag: Some("Blender".into()),
                published_at: Some("2026-12-27T12:00:00Z".into()),
                liked: false,
                read: Some(false),
                ..Default::default()
            },
            SurfaceHotspotItem {
                id: "h2".into(),
                title: "Maya USD Update".into(),
                topic_tag: Some("Maya".into()),
                published_at: Some("2026-12-27T11:00:00Z".into()),
                liked: true,
                read: Some(false),
                ..Default::default()
            },
            SurfaceHotspotItem {
                id: "h3".into(),
                title: "Blender Addon Guide".into(),
                topic_tag: Some("Blender".into()),
                published_at: Some("2026-12-27T10:00:00Z".into()),
                liked: false,
                read: Some(true),
                ..Default::default()
            },
        ];
        hotspot_read_state::reconcile(state.store.as_ref(), &mut modern_items, &[])
            .await
            .unwrap();
        state
            .surface_bridge
            .update_snapshot(SurfaceSnapshot {
                client_id: "dcc-mcp-desktop".into(),
                app_name: "DCC Buddy Desktop".into(),
                hotspots: modern_items,
                supported_actions: vec!["set_hotspot_read".into()],
                ..Default::default()
            })
            .await;

        let page1 = query_hotspots_core(&state, None, None, 1, None, false)
            .await
            .unwrap();
        assert_eq!(page1["count"], 1);
        assert_eq!(page1["totalCount"], 3);
        assert_eq!(page1["unreadCount"], 2);
        assert_eq!(page1["unknownReadCount"], 0);
        assert_eq!(page1["readStateKnown"], true);
        assert_eq!(page1["hotspots"][0]["id"], "h1");
        assert_eq!(page1["hotspots"][0]["read"], false);
        assert_eq!(page1["hotspots"][0]["liked"], false);

        // Topic filter + unread_only: Blender has h1 (unread) and h3 (read) -> 1 unread.
        let blender = query_hotspots_core(&state, None, Some("Blender"), 1, None, false)
            .await
            .unwrap();
        assert_eq!(blender["count"], 1);
        assert_eq!(blender["totalCount"], 2);
        assert_eq!(blender["unreadCount"], 1);

        let unread_only = query_hotspots_core(&state, None, None, 10, None, true)
            .await
            .unwrap();
        assert_eq!(unread_only["count"], 2);
        assert_eq!(unread_only["totalCount"], 2);
        assert_eq!(unread_only["unreadCount"], 2);
        assert_eq!(unread_only["hotspots"][0]["id"], "h1");
        assert_eq!(unread_only["hotspots"][1]["id"], "h2");

        // Mark h1 read -> unreadCount becomes 1; repeat mark read stays 1; liked untouched.
        state
            .surface_bridge
            .dispatch(
                "set_hotspot_read",
                json!({ "id": "h1", "read": true }),
                None,
                None,
                None,
            )
            .await
            .unwrap();
        let after_mark = query_hotspots_core(&state, None, None, 1, None, false)
            .await
            .unwrap();
        assert_eq!(after_mark["unreadCount"], 1);
        assert_eq!(after_mark["hotspots"][0]["read"], true);
        assert_eq!(after_mark["hotspots"][0]["liked"], false);

        // Repeat identical set_hotspot_read(true) must be idempotent.
        state
            .surface_bridge
            .dispatch(
                "set_hotspot_read",
                json!({ "id": "h1", "read": true }),
                None,
                None,
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            query_hotspots_core(&state, None, None, 1, None, false)
                .await
                .unwrap()["unreadCount"],
            1
        );

        // Restore h1 unread -> unreadCount returns to 2.
        state
            .surface_bridge
            .dispatch(
                "set_hotspot_read",
                json!({ "id": "h1", "read": false }),
                None,
                None,
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            query_hotspots_core(&state, None, None, 1, None, false)
                .await
                .unwrap()["unreadCount"],
            2
        );

        // Mark both unread items read -> explicit 0 unread, readStateKnown == true.
        for id in ["h1", "h2"] {
            state
                .surface_bridge
                .dispatch(
                    "set_hotspot_read",
                    json!({ "id": id, "read": true }),
                    None,
                    None,
                    None,
                )
                .await
                .unwrap();
        }
        let all_read = query_hotspots_core(&state, None, None, 1, None, false)
            .await
            .unwrap();
        assert_eq!(all_read["unreadCount"], 0);
        assert_eq!(all_read["unknownReadCount"], 0);
        assert_eq!(all_read["readStateKnown"], true);
        let all_read_unread_only = query_hotspots_core(&state, None, None, 10, None, true)
            .await
            .unwrap();
        assert_eq!(all_read_unread_only["count"], 0);
        assert_eq!(all_read_unread_only["totalCount"], 0);
        assert_eq!(all_read_unread_only["unreadCount"], 0);

        // Likes are independent. An absent native item must not acquire a mark.
        state
            .surface_bridge
            .dispatch(
                "set_hotspot_like",
                json!({ "id": "h1", "liked": true }),
                None,
                None,
                None,
            )
            .await
            .unwrap();
        let after_like = query_hotspots_core(&state, None, None, 1, None, false)
            .await
            .unwrap();
        assert_eq!(after_like["hotspots"][0]["liked"], true);
        assert_eq!(after_like["hotspots"][0]["read"], true);
        assert!(state
            .surface_bridge
            .dispatch(
                "set_hotspot_read",
                json!({ "id": "feed_42", "read": true }),
                None,
                None,
                None,
            )
            .await
            .is_err());

        // Simulated server restart + refresh with `read: None` preserves persisted state.
        let restarted = make_hotspot_test_state(tmp.path()).await;
        let mut refreshed = vec![
            SurfaceHotspotItem {
                id: "h1".into(),
                title: "Blender 5.1".into(),
                published_at: Some("2026-12-27T12:00:00Z".into()),
                read: None,
                ..Default::default()
            },
            SurfaceHotspotItem {
                id: "h2".into(),
                title: "Maya USD Update".into(),
                published_at: Some("2026-12-27T11:00:00Z".into()),
                read: None,
                ..Default::default()
            },
            SurfaceHotspotItem {
                id: "h3".into(),
                title: "Blender Addon Guide".into(),
                published_at: Some("2026-12-27T10:00:00Z".into()),
                read: None,
                ..Default::default()
            },
        ];
        hotspot_read_state::reconcile(restarted.store.as_ref(), &mut refreshed, &[])
            .await
            .unwrap();
        restarted
            .surface_bridge
            .update_snapshot(SurfaceSnapshot {
                client_id: "dcc-mcp-desktop".into(),
                app_name: "DCC Buddy Desktop".into(),
                hotspots: refreshed,
                ..Default::default()
            })
            .await;
        let after_restart = query_hotspots_core(&restarted, None, None, 10, None, false)
            .await
            .unwrap();
        assert_eq!(after_restart["unreadCount"], 0);
        assert_eq!(after_restart["readStateKnown"], true);
        assert_eq!(after_restart["hotspots"][0]["read"], true);
        assert_eq!(after_restart["hotspots"][1]["read"], true);
        assert_eq!(after_restart["hotspots"][2]["read"], true);

        // Read-only query stays side-effect-free on the restarted instance.
        let _ = query_hotspots_core(&restarted, None, None, 1, None, false)
            .await
            .unwrap();
        assert_eq!(
            query_hotspots_core(&restarted, None, None, 1, None, false)
                .await
                .unwrap()["unreadCount"],
            0
        );
    }

    #[tokio::test]
    async fn surface_bridge_validates_appearance_panel_actions_and_action_results() {
        let bridge = SurfaceBridgeRegistry::default();

        // Snapshot accepts appearance and action catalog fields and normalizes invalid themes.
        let saved: SurfaceSnapshot = bridge
            .update_snapshot(
                serde_json::from_value(json!({
                    "clientId": "dcc-mcp-desktop",
                    "appName": "DCC Buddy",
                    "themePreference": "SYSTEM",
                    "effectiveTheme": "dark",
                    "actionCatalogVersion": "1.0.0",
                    "actionCatalog": [
                        { "id": "get_appearance", "surface": "settings", "callable": true },
                        { "id": "collapse_side_panels", "surface": "workspace", "callable": true }
                    ]
                }))
                .unwrap(),
            )
            .await;
        assert_eq!(saved.theme_preference.as_deref(), Some("system"));
        assert_eq!(saved.effective_theme.as_deref(), Some("dark"));
        assert_eq!(saved.action_catalog_version.as_deref(), Some("1.0.0"));
        assert_eq!(saved.action_catalog.len(), 2);

        let invalid_theme = bridge
            .update_snapshot(
                serde_json::from_value(json!({
                    "themePreference": "neon",
                    "effectiveTheme": "purple"
                }))
                .unwrap(),
            )
            .await;
        assert_eq!(invalid_theme.theme_preference, None);
        assert_eq!(invalid_theme.effective_theme, None);

        // Allowlisted panel and appearance actions validate strictly.
        assert_eq!(
            validate_surface_action("collapse_side_panels", json!({})).unwrap(),
            json!({ "left": true, "right": true })
        );
        assert_eq!(
            validate_surface_action("collapse_side_panels", json!({ "left": false })).unwrap(),
            json!({ "left": false, "right": true })
        );
        assert!(validate_surface_action("collapse_side_panels", json!({ "left": "yes" })).is_err());
        assert!(validate_surface_action("collapse_side_panels", json!({ "right": 1 })).is_err());
        assert_eq!(
            validate_surface_action("get_appearance", json!({})).unwrap(),
            json!({})
        );
        assert_eq!(
            validate_surface_action("set_appearance", json!({ "theme": "system" })).unwrap(),
            json!({ "theme": "system" })
        );
        assert_eq!(
            validate_surface_action("set_appearance", json!({ "theme": "light" })).unwrap(),
            json!({ "theme": "light" })
        );
        assert!(validate_surface_action("set_appearance", json!({})).is_err());
        assert!(validate_surface_action("set_appearance", json!({ "theme": "rainbow" })).is_err());

        // Dispatch action and verify correlated receipt recording & broadcast subscription.
        let mut res_rx = bridge.subscribe_results();
        let (ev, _) = bridge
            .dispatch(
                "set_appearance",
                json!({ "theme": "dark" }),
                None,
                None,
                None,
            )
            .await
            .unwrap();

        // Reject invalid result payloads and mismatched event metadata.
        for bad in [
            json!({ "actionId": "", "seq": 1, "action": "set_appearance", "ok": true }),
            json!({ "actionId": "act_x", "seq": 0, "action": "set_appearance", "ok": true }),
            json!({ "actionId": "act_x", "seq": 1, "action": "", "ok": true }),
            json!({ "actionId": "act_x", "seq": 1, "action": "set_appearance", "ok": true, "result": "not-an-object" }),
            json!({ "actionId": ev.id, "seq": ev.seq + 1, "action": ev.action, "ok": true }),
            json!({ "actionId": ev.id, "seq": ev.seq, "action": "get_appearance", "ok": true }),
        ] {
            let parsed: SurfaceActionResult = serde_json::from_value(bad).unwrap();
            assert!(bridge.record_result(parsed).await.is_err());
        }

        let stored = bridge
            .record_result(
                serde_json::from_value(json!({
                    "actionId": ev.id,
                    "seq": ev.seq,
                    "action": ev.action,
                    "ok": true,
                    "result": { "preference": "dark", "effectiveTheme": "dark" }
                }))
                .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(stored.action_id, ev.id);
        assert!(!stored.received_at.is_empty());

        let received = res_rx.recv().await.unwrap();
        assert_eq!(received.action_id, ev.id);
        assert_eq!(received.result.unwrap()["effectiveTheme"], "dark");

        // Retrying the same actionId updates in place idempotently.
        let updated = bridge
            .record_result(
                serde_json::from_value(json!({
                    "actionId": ev.id,
                    "seq": ev.seq,
                    "action": ev.action,
                    "ok": false,
                    "error": "failed with token=sk-secret123456"
                }))
                .unwrap(),
            )
            .await
            .unwrap();
        assert!(!updated.ok);
        let fetched = bridge.action_result(&ev.id).await.unwrap();
        assert!(!fetched.ok);
        assert!(fetched
            .error
            .as_deref()
            .is_some_and(|e| !e.contains("sk-secret123456")));

        // Unknown actionId must be rejected and never stored.
        let unknown_res = bridge
            .record_result(
                serde_json::from_value(json!({
                    "actionId": "act_unknown",
                    "seq": 1,
                    "action": "get_appearance",
                    "ok": true
                }))
                .unwrap(),
            )
            .await;
        assert!(matches!(unknown_res, Err(ServerError::NotFound(_))));
        assert!(bridge.action_result("act_unknown").await.is_none());

        // Evicted actionId must also be rejected so expired IDs cannot be forged.
        let (old_ev, _) = bridge
            .dispatch("get_appearance", json!({}), None, None, None)
            .await
            .unwrap();
        for _ in 0..MAX_ACTION_HISTORY {
            bridge
                .dispatch("get_appearance", json!({}), None, None, None)
                .await
                .unwrap();
        }
        let evicted_res = bridge
            .record_result(
                serde_json::from_value(json!({
                    "actionId": old_ev.id,
                    "seq": old_ev.seq,
                    "action": old_ev.action,
                    "ok": true
                }))
                .unwrap(),
            )
            .await;
        assert!(matches!(evicted_res, Err(ServerError::NotFound(_))));
        assert!(bridge.action_result(&old_ev.id).await.is_none());
    }

    #[tokio::test]
    async fn keyed_sync_snapshot_does_not_overwrite_shared_state_after_disconnect() {
        let bridge = SurfaceBridgeRegistry::default();
        let conn = bridge.clients.register("win-1".into()).unwrap();
        let key = conn
            .response_header()
            .unwrap()
            .to_str()
            .ok()
            .and_then(|v| Uuid::parse_str(v).ok())
            .unwrap();
        let mut initial = SurfaceSnapshot {
            client_id: "win-1".into(),
            active_session_id: Some("session-initial".into()),
            ..Default::default()
        };
        initial.lifetime = bridge.clients.binding(Some(key), "win-1").unwrap();
        bridge.sync_snapshot(initial, Some(key)).await.unwrap();

        let mut stale = SurfaceSnapshot {
            client_id: "win-1".into(),
            active_session_id: Some("session-stale".into()),
            ..Default::default()
        };
        stale.lifetime = bridge.clients.binding(Some(key), "win-1").unwrap();
        // Disconnect before sync_snapshot runs.
        drop(conn);

        let err = bridge.sync_snapshot(stale, Some(key)).await.unwrap_err();
        assert!(matches!(err, ServerError::Forbidden));
        // Dead-lifetime snapshot is cleared on read rather than replaced by stale state.
        assert!(bridge.snapshot().await.is_none());

        // Also verify an unrelated live shared snapshot is preserved when a dropped key posts.
        let live_conn = bridge.clients.register("win-live".into()).unwrap();
        let live_key = live_conn
            .response_header()
            .unwrap()
            .to_str()
            .ok()
            .and_then(|v| Uuid::parse_str(v).ok())
            .unwrap();
        let mut live = SurfaceSnapshot {
            client_id: "win-live".into(),
            active_session_id: Some("session-live".into()),
            ..Default::default()
        };
        live.lifetime = bridge.clients.binding(Some(live_key), "win-live").unwrap();
        bridge.sync_snapshot(live, Some(live_key)).await.unwrap();

        let dropped_conn = bridge.clients.register("win-drop".into()).unwrap();
        let dropped_key = dropped_conn
            .response_header()
            .unwrap()
            .to_str()
            .ok()
            .and_then(|v| Uuid::parse_str(v).ok())
            .unwrap();
        let mut dropped = SurfaceSnapshot {
            client_id: "win-drop".into(),
            active_session_id: Some("session-drop".into()),
            ..Default::default()
        };
        dropped.lifetime = bridge
            .clients
            .binding(Some(dropped_key), "win-drop")
            .unwrap();
        drop(dropped_conn);

        let err = bridge
            .sync_snapshot(dropped, Some(dropped_key))
            .await
            .unwrap_err();
        assert!(matches!(err, ServerError::Forbidden));
        assert_eq!(
            bridge
                .snapshot()
                .await
                .unwrap()
                .active_session_id
                .as_deref(),
            Some("session-live")
        );
    }

    #[tokio::test]
    async fn sync_snapshot_rejects_credential_id_dedups_before_reconcile_and_protects_same_value_mark(
    ) {
        let tmp = tempfile::tempdir().unwrap();
        let state = make_hotspot_test_state(tmp.path()).await;

        // Thread 2: credential-bearing IDs in snapshot sync must be rejected before persistence.
        let cred_err = state
            .surface_bridge
            .sync_snapshot(
                SurfaceSnapshot {
                    client_id: "dcc-mcp-desktop".into(),
                    app_name: "DCC Buddy Desktop".into(),
                    supported_actions: vec!["set_hotspot_read".into()],
                    hotspots: vec![SurfaceHotspotItem {
                        id: "story?token=placeholder".into(),
                        title: "Bad ID".into(),
                        read: Some(true),
                        ..Default::default()
                    }],
                    ..Default::default()
                },
                None,
            )
            .await;
        assert!(cred_err.is_err(), "credential-bearing id must be rejected");
        let (_, stored_after_reject) = state.store.settings(hotspot_read_state::KEY).await.unwrap();
        assert!(
            stored_after_reject.is_null()
                || stored_after_reject.as_object().is_none_or(|m| m.is_empty()),
            "rejected credential id must never be persisted"
        );

        // Thread 4: explicit mark matching cached settled value still records pending protection.
        state
            .surface_bridge
            .sync_snapshot(
                SurfaceSnapshot {
                    client_id: "dcc-mcp-desktop".into(),
                    app_name: "DCC Buddy Desktop".into(),
                    supported_actions: vec!["set_hotspot_read".into()],
                    hotspots: vec![SurfaceHotspotItem {
                        id: "a".into(),
                        title: "Story A".into(),
                        link_url: Some("https://example.com/a".into()),
                        published_at: Some("2026-12-27T12:00:00Z".into()),
                        read: Some(true),
                        ..Default::default()
                    }],
                    ..Default::default()
                },
                None,
            )
            .await
            .unwrap();
        state
            .surface_bridge
            .dispatch(
                "set_hotspot_read",
                json!({ "id": "a", "read": true }),
                None,
                None,
                None,
            )
            .await
            .unwrap();
        // A stale pre-action snapshot reporting false must NOT overwrite the pending true mark.
        let stale = state
            .surface_bridge
            .sync_snapshot(
                SurfaceSnapshot {
                    client_id: "dcc-mcp-desktop".into(),
                    app_name: "DCC Buddy Desktop".into(),
                    supported_actions: vec!["set_hotspot_read".into()],
                    hotspots: vec![SurfaceHotspotItem {
                        id: "a".into(),
                        title: "Story A".into(),
                        link_url: Some("https://example.com/a".into()),
                        published_at: Some("2026-12-27T12:00:00Z".into()),
                        read: Some(false),
                        ..Default::default()
                    }],
                    ..Default::default()
                },
                None,
            )
            .await
            .unwrap();
        assert_eq!(stale.hotspots[0].read, Some(true));

        // Thread 3: duplicate URL+timestamp items must deduplicate before reconciliation so
        // snapshot and persisted storage agree on the retained canonical item (`true`).
        let deduped = state
            .surface_bridge
            .sync_snapshot(
                SurfaceSnapshot {
                    client_id: "dcc-mcp-desktop".into(),
                    app_name: "DCC Buddy Desktop".into(),
                    supported_actions: vec!["set_hotspot_read".into()],
                    hotspots: vec![
                        SurfaceHotspotItem {
                            id: "a".into(),
                            title: "Story A".into(),
                            link_url: Some("https://example.com/a".into()),
                            published_at: Some("2026-12-27T12:00:00Z".into()),
                            read: Some(true),
                            ..Default::default()
                        },
                        SurfaceHotspotItem {
                            id: "a".into(),
                            title: "Story A".into(),
                            link_url: Some("https://example.com/a".into()),
                            published_at: Some("2026-12-27T12:00:00Z".into()),
                            read: Some(false),
                            ..Default::default()
                        },
                    ],
                    ..Default::default()
                },
                None,
            )
            .await
            .unwrap();
        assert_eq!(deduped.hotspots.len(), 1);
        assert_eq!(deduped.hotspots[0].read, Some(true));
        let (_, stored) = state.store.settings(hotspot_read_state::KEY).await.unwrap();
        assert_eq!(stored["a"]["read"], true);
        assert_eq!(stored["a"]["pending"], false);
    }

    #[tokio::test]
    async fn same_id_different_urls_dedup_keeps_storage_marks_restart_and_counts_consistent() {
        let tmp = tempfile::tempdir().unwrap();
        let state = make_hotspot_test_state(tmp.path()).await;

        let synced = state
            .surface_bridge
            .sync_snapshot(
                SurfaceSnapshot {
                    client_id: "dcc-mcp-desktop".into(),
                    app_name: "DCC Buddy Desktop".into(),
                    supported_actions: vec!["set_hotspot_read".into()],
                    hotspots: vec![
                        SurfaceHotspotItem {
                            id: "shared-id".into(),
                            title: "Story Shared".into(),
                            link_url: Some("https://example.com/shared?ref=1".into()),
                            published_at: Some("2026-12-27T12:00:00Z".into()),
                            read: Some(true),
                            ..Default::default()
                        },
                        SurfaceHotspotItem {
                            id: "shared-id".into(),
                            title: "Story Shared".into(),
                            link_url: Some("https://example.com/shared?ref=2".into()),
                            published_at: Some("2026-12-27T12:00:00Z".into()),
                            read: Some(false),
                            ..Default::default()
                        },
                    ],
                    ..Default::default()
                },
                None,
            )
            .await
            .unwrap();
        assert_eq!(synced.hotspots.len(), 1);
        assert_eq!(synced.hotspots[0].id, "shared-id");
        assert_eq!(synced.hotspots[0].read, Some(true));

        let (_, stored) = state.store.settings(hotspot_read_state::KEY).await.unwrap();
        assert_eq!(stored["shared-id"]["read"], true);
        assert_eq!(stored["shared-id"]["pending"], false);

        let before_mark = query_hotspots_core(&state, None, None, 10, None, false)
            .await
            .unwrap();
        assert_eq!(before_mark["totalCount"], 1);
        assert_eq!(before_mark["unreadCount"], 0);
        assert_eq!(before_mark["unknownReadCount"], 0);

        // Mark unread twice (duplicate mark) and verify count + persisted pending state.
        for _ in 0..2 {
            state
                .surface_bridge
                .dispatch(
                    "set_hotspot_read",
                    json!({ "id": "shared-id", "read": false }),
                    None,
                    None,
                    None,
                )
                .await
                .unwrap();
        }
        let after_mark = query_hotspots_core(&state, None, None, 10, None, false)
            .await
            .unwrap();
        assert_eq!(after_mark["totalCount"], 1);
        assert_eq!(after_mark["unreadCount"], 1);
        assert_eq!(after_mark["readStateKnown"], true);
        let (_, stored_pending) = state.store.settings(hotspot_read_state::KEY).await.unwrap();
        assert_eq!(stored_pending["shared-id"]["read"], false);
        assert_eq!(stored_pending["shared-id"]["pending"], true);

        // Stale snapshot with opposite value and alternate URL must not revert pending mark.
        let stale = state
            .surface_bridge
            .sync_snapshot(
                SurfaceSnapshot {
                    client_id: "dcc-mcp-desktop".into(),
                    app_name: "DCC Buddy Desktop".into(),
                    supported_actions: vec!["set_hotspot_read".into()],
                    hotspots: vec![SurfaceHotspotItem {
                        id: "shared-id".into(),
                        title: "Story Shared".into(),
                        link_url: Some("https://example.com/shared?ref=3".into()),
                        published_at: Some("2026-12-27T12:00:00Z".into()),
                        read: Some(true),
                        ..Default::default()
                    }],
                    ..Default::default()
                },
                None,
            )
            .await
            .unwrap();
        assert_eq!(stale.hotspots.len(), 1);
        assert_eq!(stale.hotspots[0].read, Some(false));

        // Restart recovery with `read: None` preserves the unread state and counts.
        let restarted = make_hotspot_test_state(tmp.path()).await;
        let recovered = restarted
            .surface_bridge
            .sync_snapshot(
                SurfaceSnapshot {
                    client_id: "dcc-mcp-desktop".into(),
                    app_name: "DCC Buddy Desktop".into(),
                    supported_actions: vec!["set_hotspot_read".into()],
                    hotspots: vec![SurfaceHotspotItem {
                        id: "shared-id".into(),
                        title: "Story Shared".into(),
                        link_url: Some("https://example.com/shared?ref=2".into()),
                        published_at: Some("2026-12-27T12:00:00Z".into()),
                        read: None,
                        ..Default::default()
                    }],
                    ..Default::default()
                },
                None,
            )
            .await
            .unwrap();
        assert_eq!(recovered.hotspots.len(), 1);
        assert_eq!(recovered.hotspots[0].read, Some(false));
        let after_restart = query_hotspots_core(&restarted, None, None, 10, None, false)
            .await
            .unwrap();
        assert_eq!(after_restart["totalCount"], 1);
        assert_eq!(after_restart["unreadCount"], 1);
        assert_eq!(after_restart["readStateKnown"], true);
    }

    #[tokio::test]
    async fn reconcile_hydrates_before_eviction_and_reports_unpersisted_read_as_unknown() {
        let tmp = tempfile::tempdir().unwrap();
        let state = make_hotspot_test_state(tmp.path()).await;
        let mut saved = serde_json::Map::new();
        for idx in 0..512 {
            let id = if idx == 0 {
                "oldest".to_owned()
            } else {
                format!("settled-{idx}")
            };
            saved.insert(
                id,
                json!({
                    "read": idx % 2 == 0,
                    "updated_at": if idx == 0 { "2020-01-01T00:00:00Z" } else { "2026-12-28T00:00:00Z" },
                    "pending": false
                }),
            );
        }
        let (revision, _) = state.store.settings(hotspot_read_state::KEY).await.unwrap();
        state
            .store
            .replace_settings(hotspot_read_state::KEY, revision, Value::Object(saved))
            .await
            .unwrap();

        let hydrated = state
            .surface_bridge
            .sync_snapshot(
                SurfaceSnapshot {
                    hotspots: vec![
                        SurfaceHotspotItem {
                            id: "newest".into(),
                            title: "New item".into(),
                            published_at: Some("2026-12-29T00:00:00Z".into()),
                            read: Some(false),
                            ..Default::default()
                        },
                        SurfaceHotspotItem {
                            id: "oldest".into(),
                            title: "Previously saved".into(),
                            published_at: Some("2026-12-28T00:00:00Z".into()),
                            read: None,
                            ..Default::default()
                        },
                    ],
                    ..Default::default()
                },
                None,
            )
            .await
            .unwrap();
        let old = hydrated
            .hotspots
            .iter()
            .find(|item| item.id == "oldest")
            .unwrap();
        assert_eq!(old.read, Some(true));

        let mut pending = serde_json::Map::new();
        for idx in 0..512 {
            pending.insert(
                format!("pending-{idx}"),
                json!({
                    "read": true,
                    "updated_at": "2026-12-28T00:00:00Z",
                    "pending": true
                }),
            );
        }
        let (revision, _) = state.store.settings(hotspot_read_state::KEY).await.unwrap();
        state
            .store
            .replace_settings(hotspot_read_state::KEY, revision, Value::Object(pending))
            .await
            .unwrap();
        let full = state
            .surface_bridge
            .sync_snapshot(
                SurfaceSnapshot {
                    hotspots: vec![SurfaceHotspotItem {
                        id: "unrecorded".into(),
                        title: "Capacity limited".into(),
                        read: Some(true),
                        ..Default::default()
                    }],
                    ..Default::default()
                },
                None,
            )
            .await
            .unwrap();
        assert_eq!(full.hotspots[0].read, None);
        let counts = query_hotspots_core(&state, None, None, 10, None, false)
            .await
            .unwrap();
        assert_eq!(counts["unreadCount"], Value::Null);
        assert_eq!(counts["unknownReadCount"], 1);
    }

    #[tokio::test]
    async fn dedup_preserves_removed_pending_ack_and_merges_id_url_groups() {
        let tmp = tempfile::tempdir().unwrap();
        let state = make_hotspot_test_state(tmp.path()).await;
        state
            .surface_bridge
            .sync_snapshot(
                SurfaceSnapshot {
                    supported_actions: vec!["set_hotspot_read".into()],
                    hotspots: vec![SurfaceHotspotItem {
                        id: "pending-id".into(),
                        title: "Pending item".into(),
                        link_url: Some("https://example.com/shared".into()),
                        read: Some(true),
                        ..Default::default()
                    }],
                    ..Default::default()
                },
                None,
            )
            .await
            .unwrap();
        state
            .surface_bridge
            .dispatch(
                "set_hotspot_read",
                json!({ "id": "pending-id", "read": true }),
                None,
                None,
                None,
            )
            .await
            .unwrap();

        let merged = state
            .surface_bridge
            .sync_snapshot(
                SurfaceSnapshot {
                    hotspots: vec![
                        SurfaceHotspotItem {
                            id: "canonical-id".into(),
                            title: "Canonical item".into(),
                            link_url: Some("https://example.com/shared".into()),
                            read: Some(true),
                            ..Default::default()
                        },
                        SurfaceHotspotItem {
                            id: "pending-id".into(),
                            title: "Pending item".into(),
                            link_url: Some("https://example.com/shared".into()),
                            read: Some(true),
                            ..Default::default()
                        },
                    ],
                    ..Default::default()
                },
                None,
            )
            .await
            .unwrap();
        assert_eq!(merged.hotspots.len(), 1);
        assert_eq!(merged.hotspots[0].id, "canonical-id");
        let (_, stored) = state.store.settings(hotspot_read_state::KEY).await.unwrap();
        assert_eq!(stored["pending-id"]["pending"], false);

        let separate = state
            .surface_bridge
            .sync_snapshot(
                SurfaceSnapshot {
                    hotspots: vec![
                        SurfaceHotspotItem {
                            id: "stable-id".into(),
                            title: "Stable item".into(),
                            link_url: Some("https://example.com/one".into()),
                            read: Some(false),
                            ..Default::default()
                        },
                        SurfaceHotspotItem {
                            id: "other-id".into(),
                            title: "Other item".into(),
                            link_url: Some("https://example.com/two".into()),
                            read: Some(true),
                            ..Default::default()
                        },
                    ],
                    ..Default::default()
                },
                None,
            )
            .await
            .unwrap();
        assert_eq!(separate.hotspots.len(), 2);
        let merged_groups = state
            .surface_bridge
            .sync_snapshot(
                SurfaceSnapshot {
                    hotspots: vec![SurfaceHotspotItem {
                        id: "stable-id".into(),
                        title: "Stable item".into(),
                        link_url: Some("https://example.com/two".into()),
                        read: Some(false),
                        ..Default::default()
                    }],
                    ..Default::default()
                },
                None,
            )
            .await
            .unwrap();
        assert_eq!(merged_groups.hotspots.len(), 1);
        assert_eq!(merged_groups.hotspots[0].id, "stable-id");
    }

    #[tokio::test]
    async fn pending_mark_survives_omitted_read_and_subsequent_stale_snapshot() {
        let tmp = tempfile::tempdir().unwrap();
        let state = make_hotspot_test_state(tmp.path()).await;
        state
            .surface_bridge
            .sync_snapshot(
                SurfaceSnapshot {
                    supported_actions: vec!["set_hotspot_read".into()],
                    hotspots: vec![SurfaceHotspotItem {
                        id: "pending-omit".into(),
                        title: "Pending omitted read".into(),
                        read: Some(false),
                        ..Default::default()
                    }],
                    ..Default::default()
                },
                None,
            )
            .await
            .unwrap();
        state
            .surface_bridge
            .dispatch(
                "set_hotspot_read",
                json!({ "id": "pending-omit", "read": true }),
                None,
                None,
                None,
            )
            .await
            .unwrap();

        let omitted = state
            .surface_bridge
            .sync_snapshot(
                SurfaceSnapshot {
                    hotspots: vec![SurfaceHotspotItem {
                        id: "pending-omit".into(),
                        title: "Pending omitted read".into(),
                        read: None,
                        ..Default::default()
                    }],
                    ..Default::default()
                },
                None,
            )
            .await
            .unwrap();
        assert_eq!(omitted.hotspots[0].read, Some(true));
        let (_, stored_after_omit) = state.store.settings(hotspot_read_state::KEY).await.unwrap();
        assert_eq!(stored_after_omit["pending-omit"]["pending"], true);

        let stale = state
            .surface_bridge
            .sync_snapshot(
                SurfaceSnapshot {
                    hotspots: vec![SurfaceHotspotItem {
                        id: "pending-omit".into(),
                        title: "Pending omitted read".into(),
                        read: Some(false),
                        ..Default::default()
                    }],
                    ..Default::default()
                },
                None,
            )
            .await
            .unwrap();
        assert_eq!(stale.hotspots[0].read, Some(true));
        let (_, stored_after_stale) = state.store.settings(hotspot_read_state::KEY).await.unwrap();
        assert_eq!(stored_after_stale["pending-omit"]["read"], true);
        assert_eq!(stored_after_stale["pending-omit"]["pending"], true);

        let acked = state
            .surface_bridge
            .sync_snapshot(
                SurfaceSnapshot {
                    hotspots: vec![SurfaceHotspotItem {
                        id: "pending-omit".into(),
                        title: "Pending omitted read".into(),
                        read: Some(true),
                        ..Default::default()
                    }],
                    ..Default::default()
                },
                None,
            )
            .await
            .unwrap();
        assert_eq!(acked.hotspots[0].read, Some(true));
        let (_, stored_after_ack) = state.store.settings(hotspot_read_state::KEY).await.unwrap();
        assert_eq!(stored_after_ack["pending-omit"]["pending"], false);
    }

    #[tokio::test]
    async fn group_merge_preserves_original_ack_observation_for_discarded_alias() {
        let tmp = tempfile::tempdir().unwrap();
        let state = make_hotspot_test_state(tmp.path()).await;
        state
            .surface_bridge
            .sync_snapshot(
                SurfaceSnapshot {
                    supported_actions: vec!["set_hotspot_read".into()],
                    hotspots: vec![SurfaceHotspotItem {
                        id: "a".into(),
                        title: "Alias item".into(),
                        link_url: Some("https://example.com/1".into()),
                        published_at: Some("2026-12-28T00:00:01Z".into()),
                        read: Some(false),
                        ..Default::default()
                    }],
                    ..Default::default()
                },
                None,
            )
            .await
            .unwrap();
        state
            .surface_bridge
            .dispatch(
                "set_hotspot_read",
                json!({ "id": "a", "read": true }),
                None,
                None,
                None,
            )
            .await
            .unwrap();

        let merged = state
            .surface_bridge
            .sync_snapshot(
                SurfaceSnapshot {
                    hotspots: vec![
                        SurfaceHotspotItem {
                            id: "a".into(),
                            title: "Alias older ack".into(),
                            link_url: Some("https://example.com/1".into()),
                            published_at: Some("2026-12-28T00:00:01Z".into()),
                            read: Some(true),
                            ..Default::default()
                        },
                        SurfaceHotspotItem {
                            id: "a".into(),
                            title: "Alias newer overwrite".into(),
                            link_url: Some("https://example.com/1".into()),
                            published_at: Some("2026-12-28T00:00:02Z".into()),
                            read: Some(false),
                            ..Default::default()
                        },
                        SurfaceHotspotItem {
                            id: "b".into(),
                            title: "Canonical initial".into(),
                            link_url: Some("https://example.com/2".into()),
                            published_at: Some("2026-12-28T00:00:01Z".into()),
                            read: Some(false),
                            ..Default::default()
                        },
                        SurfaceHotspotItem {
                            id: "b".into(),
                            title: "Canonical merge".into(),
                            link_url: Some("https://example.com/1".into()),
                            published_at: Some("2026-12-28T00:00:03Z".into()),
                            read: Some(false),
                            ..Default::default()
                        },
                    ],
                    ..Default::default()
                },
                None,
            )
            .await
            .unwrap();
        assert_eq!(merged.hotspots.len(), 1);
        assert_eq!(merged.hotspots[0].id, "b");
        let (_, stored) = state.store.settings(hotspot_read_state::KEY).await.unwrap();
        assert_eq!(stored["a"]["pending"], false);
    }

    #[tokio::test]
    async fn truncation_preserves_pending_ack_beyond_display_limit() {
        let tmp = tempfile::tempdir().unwrap();
        let state = make_hotspot_test_state(tmp.path()).await;
        let mut initial: Vec<SurfaceHotspotItem> = (0..MAX_HOTSPOTS)
            .map(|idx| SurfaceHotspotItem {
                id: format!("item-{idx:02}"),
                title: format!("Item {idx:02}"),
                link_url: Some(format!("https://example.com/item-{idx:02}")),
                published_at: Some(format!("2026-12-28T01:{idx:02}:00Z")),
                read: Some(false),
                ..Default::default()
            })
            .collect();
        state
            .surface_bridge
            .sync_snapshot(
                SurfaceSnapshot {
                    supported_actions: vec!["set_hotspot_read".into()],
                    hotspots: vec![SurfaceHotspotItem {
                        id: "pending-overflow".into(),
                        title: "Overflow item".into(),
                        link_url: Some("https://example.com/overflow".into()),
                        published_at: Some("2026-12-27T00:00:00Z".into()),
                        read: Some(false),
                        ..Default::default()
                    }],
                    ..Default::default()
                },
                None,
            )
            .await
            .unwrap();
        state
            .surface_bridge
            .dispatch(
                "set_hotspot_read",
                json!({ "id": "pending-overflow", "read": true }),
                None,
                None,
                None,
            )
            .await
            .unwrap();

        initial.push(SurfaceHotspotItem {
            id: "pending-overflow".into(),
            title: "Overflow item".into(),
            link_url: Some("https://example.com/overflow".into()),
            published_at: Some("2026-12-27T00:00:00Z".into()),
            read: Some(true),
            ..Default::default()
        });
        let synced = state
            .surface_bridge
            .sync_snapshot(
                SurfaceSnapshot {
                    hotspots: initial,
                    ..Default::default()
                },
                None,
            )
            .await
            .unwrap();
        assert_eq!(synced.hotspots.len(), MAX_HOTSPOTS);
        assert!(synced
            .hotspots
            .iter()
            .all(|item| item.id != "pending-overflow"));
        let (_, stored) = state.store.settings(hotspot_read_state::KEY).await.unwrap();
        assert_eq!(stored["pending-overflow"]["read"], true);
        assert_eq!(stored["pending-overflow"]["pending"], false);
    }

    #[tokio::test]
    async fn equal_timestamp_duplicates_acknowledge_matching_pending_mark() {
        let tmp = tempfile::tempdir().unwrap();
        let state = make_hotspot_test_state(tmp.path()).await;
        state
            .surface_bridge
            .sync_snapshot(
                SurfaceSnapshot {
                    supported_actions: vec!["set_hotspot_read".into()],
                    hotspots: vec![SurfaceHotspotItem {
                        id: "dup-pending".into(),
                        title: "Duplicate".into(),
                        link_url: Some("https://example.com/dup".into()),
                        published_at: Some("2026-12-28T00:00:01Z".into()),
                        read: Some(false),
                        ..Default::default()
                    }],
                    ..Default::default()
                },
                None,
            )
            .await
            .unwrap();
        state
            .surface_bridge
            .dispatch(
                "set_hotspot_read",
                json!({ "id": "dup-pending", "read": true }),
                None,
                None,
                None,
            )
            .await
            .unwrap();

        let synced = state
            .surface_bridge
            .sync_snapshot(
                SurfaceSnapshot {
                    hotspots: vec![
                        SurfaceHotspotItem {
                            id: "dup-pending".into(),
                            title: "Duplicate false".into(),
                            link_url: Some("https://example.com/dup".into()),
                            published_at: Some("2026-12-28T00:00:01Z".into()),
                            read: Some(false),
                            ..Default::default()
                        },
                        SurfaceHotspotItem {
                            id: "dup-pending".into(),
                            title: "Duplicate true".into(),
                            link_url: Some("https://example.com/dup".into()),
                            published_at: Some("2026-12-28T00:00:01Z".into()),
                            read: Some(true),
                            ..Default::default()
                        },
                    ],
                    ..Default::default()
                },
                None,
            )
            .await
            .unwrap();
        assert_eq!(synced.hotspots.len(), 1);
        assert_eq!(synced.hotspots[0].read, Some(true));
        let (_, stored) = state.store.settings(hotspot_read_state::KEY).await.unwrap();
        assert_eq!(stored["dup-pending"]["read"], true);
        assert_eq!(stored["dup-pending"]["pending"], false);
    }

    #[tokio::test]
    async fn cross_id_merge_does_not_borrow_read_to_ack_canonical_id() {
        let tmp = tempfile::tempdir().unwrap();
        let state = make_hotspot_test_state(tmp.path()).await;
        state
            .surface_bridge
            .sync_snapshot(
                SurfaceSnapshot {
                    supported_actions: vec!["set_hotspot_read".into()],
                    hotspots: vec![SurfaceHotspotItem {
                        id: "canon-a".into(),
                        title: "Canonical".into(),
                        link_url: Some("https://example.com/x".into()),
                        published_at: Some("2026-12-28T00:00:01Z".into()),
                        read: Some(false),
                        ..Default::default()
                    }],
                    ..Default::default()
                },
                None,
            )
            .await
            .unwrap();
        state
            .surface_bridge
            .dispatch(
                "set_hotspot_read",
                json!({ "id": "canon-a", "read": true }),
                None,
                None,
                None,
            )
            .await
            .unwrap();

        let synced = state
            .surface_bridge
            .sync_snapshot(
                SurfaceSnapshot {
                    hotspots: vec![
                        SurfaceHotspotItem {
                            id: "canon-a".into(),
                            title: "Canonical omitted".into(),
                            link_url: Some("https://example.com/x".into()),
                            published_at: Some("2026-12-28T00:00:01Z".into()),
                            read: None,
                            ..Default::default()
                        },
                        SurfaceHotspotItem {
                            id: "other-b".into(),
                            title: "Other read true".into(),
                            link_url: Some("https://example.com/x".into()),
                            published_at: Some("2026-12-28T00:00:02Z".into()),
                            read: Some(true),
                            ..Default::default()
                        },
                    ],
                    ..Default::default()
                },
                None,
            )
            .await
            .unwrap();
        assert_eq!(synced.hotspots.len(), 1);
        assert_eq!(synced.hotspots[0].id, "canon-a");
        assert_eq!(synced.hotspots[0].read, Some(true));
        let (_, stored) = state.store.settings(hotspot_read_state::KEY).await.unwrap();
        assert_eq!(stored["canon-a"]["read"], true);
        assert_eq!(stored["canon-a"]["pending"], true);
    }

    #[tokio::test]
    async fn multi_hop_url_change_merges_via_absorbed_alias_keys() {
        let mut items = vec![
            SurfaceHotspotItem {
                id: "a".into(),
                title: "First".into(),
                link_url: Some("https://example.com/1".into()),
                published_at: Some("2026-12-28T00:00:01Z".into()),
                read: Some(false),
                ..Default::default()
            },
            SurfaceHotspotItem {
                id: "a".into(),
                title: "Second".into(),
                link_url: Some("https://example.com/2".into()),
                published_at: Some("2026-12-28T00:00:02Z".into()),
                read: Some(false),
                ..Default::default()
            },
            SurfaceHotspotItem {
                id: "c".into(),
                title: "Third".into(),
                link_url: Some("https://example.com/1".into()),
                published_at: Some("2026-12-28T00:00:03Z".into()),
                read: Some(true),
                ..Default::default()
            },
        ];
        let _ = sanitize_and_dedup_hotspots(&mut items);
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].id, "a");
        assert_eq!(items[0].link_url.as_deref(), Some("https://example.com/1"));
    }

    #[tokio::test]
    async fn pending_ack_precedes_new_settled_insert_at_capacity_in_both_orders() {
        for new_first in [true, false] {
            let tmp = tempfile::tempdir().unwrap();
            let state = make_hotspot_test_state(tmp.path()).await;
            let mut pending = serde_json::Map::new();
            for idx in 0..512 {
                pending.insert(
                    format!("p-{idx:03}"),
                    json!({
                        "read": true,
                        "pending": true,
                        "updated_at": format!("2026-12-28T00:{:02}:{:02}Z", idx / 60, idx % 60),
                    }),
                );
            }
            let (revision, _) = state.store.settings(hotspot_read_state::KEY).await.unwrap();
            state
                .store
                .replace_settings(hotspot_read_state::KEY, revision, Value::Object(pending))
                .await
                .unwrap();

            let p_item = SurfaceHotspotItem {
                id: "p-000".into(),
                title: "Pending acked".into(),
                published_at: Some("2026-12-28T00:00:01Z".into()),
                read: Some(true),
                ..Default::default()
            };
            let n_item = SurfaceHotspotItem {
                id: "new-settled".into(),
                title: "New settled".into(),
                published_at: Some("2026-12-28T00:00:02Z".into()),
                read: Some(false),
                ..Default::default()
            };
            let hotspots = if new_first {
                vec![n_item, p_item]
            } else {
                vec![p_item, n_item]
            };
            let synced = state
                .surface_bridge
                .sync_snapshot(
                    SurfaceSnapshot {
                        hotspots,
                        ..Default::default()
                    },
                    None,
                )
                .await
                .unwrap();
            let new_read = synced
                .hotspots
                .iter()
                .find(|item| item.id == "new-settled")
                .and_then(|item| item.read);
            let p_read = synced
                .hotspots
                .iter()
                .find(|item| item.id == "p-000")
                .and_then(|item| item.read);
            assert_eq!(new_read, Some(false), "new_first={new_first}");
            assert_eq!(p_read, Some(true), "new_first={new_first}");
            let (_, stored) = state.store.settings(hotspot_read_state::KEY).await.unwrap();
            assert_eq!(
                stored["new-settled"]["read"], false,
                "new_first={new_first}"
            );
            assert!(stored.get("p-000").is_none(), "new_first={new_first}");
        }
    }
}
