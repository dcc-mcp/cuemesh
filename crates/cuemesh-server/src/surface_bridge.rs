//! Client-agnostic bidirectional Surface Bridge between CueMesh and connected UI clients
//! (e.g. DCC Buddy Desktop, AuroraView DCC docks, Web UI, Mobile clients).
//!
//! - Clients mirror their live workspace state & curated hotspots/feed snapshot via
//!   `POST /api/v1/client/state` so any agent turn (chat, voice, or subagent) knows
//!   the exact runtime environment without brittle host scraping.
//! - Agents dispatch validated, allowlisted UI commands (`open_url`, `open_file`,
//!   `open_report`, `open_artifact`, `navigate_view`, `toggle_right_pane`,
//!   `toggle_sidebar`, `switch_workspace_mode`, `refresh_feed`) through
//!   `cuemesh_automation` MCP tools; CueMesh fans them out in real time over
//!   `GET /api/v1/client/actions/stream` (SSE with sequence replay).

use super::*;
use axum::extract::Query;
use axum::response::sse::{Event, KeepAlive, Sse};
use std::convert::Infallible;
use std::time::Duration;
use tokio::sync::broadcast;
use tokio_stream::Stream;

const MAX_TABS: usize = 20;
const MAX_DCCS: usize = 24;
const MAX_HOTSPOTS: usize = 60;
const MAX_ACTION_HISTORY: usize = 128;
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
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct SurfaceSnapshot {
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
    #[serde(default)]
    pub open_tabs: Vec<SurfaceTabInfo>,
    #[serde(default)]
    pub online_dccs: Vec<SurfaceDccInfo>,
    #[serde(default)]
    pub hotspots: Vec<SurfaceHotspotItem>,
    #[serde(default)]
    pub supported_actions: Vec<String>,
    #[serde(default)]
    pub updated_at: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SurfaceActionEvent {
    pub seq: u64,
    pub id: String,
    pub action: String,
    pub params: Value,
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
    snapshot: Arc<Mutex<Option<SurfaceSnapshot>>>,
    history: Arc<Mutex<(u64, Vec<SurfaceActionEvent>)>>,
    tx: broadcast::Sender<SurfaceActionEvent>,
}

impl Default for SurfaceBridgeRegistry {
    fn default() -> Self {
        let (tx, _) = broadcast::channel(128);
        Self {
            snapshot: Arc::new(Mutex::new(None)),
            history: Arc::new(Mutex::new((0, Vec::new()))),
            tx,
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

impl SurfaceBridgeRegistry {
    pub async fn update_snapshot(&self, mut incoming: SurfaceSnapshot) -> SurfaceSnapshot {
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
        incoming.open_tabs.truncate(MAX_TABS);
        for tab in &mut incoming.open_tabs {
            tab.id = clamp_text(&tab.id, 96);
            tab.kind = clamp_text(&tab.kind, 32);
            tab.title = clamp_text(&tab.title, 160);
            tab.url = sanitize_optional(tab.url.take(), 512);
            tab.file_path = sanitize_optional(tab.file_path.take(), 512);
        }
        incoming.online_dccs.truncate(MAX_DCCS);
        for dcc in &mut incoming.online_dccs {
            dcc.id = clamp_text(&dcc.id, 96);
            dcc.dcc_app = clamp_text(&dcc.dcc_app, 48);
            dcc.name = clamp_text(&dcc.name, 96);
            dcc.scene = sanitize_optional(dcc.scene.take(), 256);
        }
        incoming.hotspots.truncate(MAX_HOTSPOTS);
        for item in &mut incoming.hotspots {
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
        incoming.supported_actions.truncate(24);
        for act in &mut incoming.supported_actions {
            *act = clamp_text(act, 48);
        }
        incoming.updated_at = now();
        *self.snapshot.lock().await = Some(incoming.clone());
        incoming
    }

    pub async fn snapshot(&self) -> Option<SurfaceSnapshot> {
        self.snapshot.lock().await.clone()
    }

    pub fn subscriber_count(&self) -> usize {
        self.tx.receiver_count()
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
        guard.0 += 1;
        let ev = SurfaceActionEvent {
            seq: guard.0,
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
        drop(guard);
        let delivered = self.tx.send(ev.clone()).unwrap_or(0);
        Ok((ev, delivered))
    }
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
        "navigate_view" => {
            let view = obj
                .get("view")
                .and_then(Value::as_str)
                .map(str::trim)
                .unwrap_or("");
            if !matches!(
                view,
                "home" | "feed" | "memory" | "automations" | "files" | "plugins" | "settings"
            ) {
                return Err(ServerError::InvalidRequest(
                    "navigate_view requires `view` in: home, feed, memory, automations, files, plugins, settings".into(),
                ));
            }
            Ok(json!({ "view": view }))
        }
        "toggle_right_pane" | "toggle_sidebar" => {
            let open = obj.get("open").and_then(Value::as_bool);
            Ok(json!({ "open": open }))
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
        "schedules_updated" => Ok(Value::Object(obj)),
        other => Err(ServerError::InvalidRequest(format!(
            "Unsupported desktop UI action '{other}'"
        ))),
    }
}

pub(crate) async fn query_hotspots_core(
    state: &AppState,
    query: Option<&str>,
    topic: Option<&str>,
    limit: usize,
) -> Value {
    let cap = limit.clamp(1, MAX_HOTSPOTS);
    let q_low = query.unwrap_or("").trim().to_lowercase();
    let topic_low = topic.unwrap_or("").trim().to_lowercase();

    let snapshot = state.surface_bridge.snapshot().await;
    let mut items: Vec<Value> = Vec::new();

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
            items.push(json!({
                "id": item.id,
                "title": item.title,
                "summary": item.summary,
                "topicTag": item.topic_tag,
                "source": item.source,
                "linkUrl": item.link_url,
                "publishedAt": item.published_at,
                "liked": item.liked,
                "origin": "desktop_feed",
            }));
            if items.len() >= cap {
                break;
            }
        }
    }

    // Supplement with CueMesh native feed entries if room remains.
    if items.len() < cap {
        if let Ok(page) = state.store.list_feed(None, None, cap - items.len()).await {
            for entry in page.items {
                let inner = &entry.entry;
                if !q_low.is_empty()
                    && !inner.title.to_lowercase().contains(&q_low)
                    && !inner.body.to_lowercase().contains(&q_low)
                {
                    continue;
                }
                items.push(json!({
                    "id": format!("feed_{}", entry.seq),
                    "title": inner.title,
                    "summary": inner.body.chars().take(360).collect::<String>(),
                    "topicTag": inner.kind,
                    "source": inner.agent_id,
                    "linkUrl": Value::Null,
                    "publishedAt": entry.created_at,
                    "liked": false,
                    "origin": "cuemesh_feed",
                }));
                if items.len() >= cap {
                    break;
                }
            }
        }
    }

    json!({
        "count": items.len(),
        "updatedAt": snapshot.as_ref().map(|s| s.updated_at.clone()),
        "clientConnected": state.surface_bridge.subscriber_count() > 0 || snapshot.is_some(),
        "hotspots": items,
    })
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
    Json(incoming): Json<SurfaceSnapshot>,
) -> Json<Value> {
    let saved = state.surface_bridge.update_snapshot(incoming).await;
    Json(json!({
        "ok": true,
        "updatedAt": saved.updated_at,
        "hotspotCount": saved.hotspots.len(),
        "tabCount": saved.open_tabs.len(),
        "dccCount": saved.online_dccs.len(),
    }))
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

#[derive(Debug, Deserialize, Default)]
pub(super) struct ActionStreamQuery {
    #[serde(default)]
    pub after: Option<u64>,
}

pub(super) async fn stream_client_actions(
    accounts::ScopedState(state): accounts::ScopedState,
    Query(query): Query<ActionStreamQuery>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let after = query.after.unwrap_or(0);
    let mut rx = state.surface_bridge.tx.subscribe();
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
            match rx.recv().await {
                Ok(ev) => {
                    if ev.seq <= last_seq {
                        continue;
                    }
                    last_seq = ev.seq;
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

    Sse::new(tokio_stream::wrappers::ReceiverStream::new(out_rx))
        .keep_alive(KeepAlive::new().interval(Duration::from_secs(15)))
}

#[cfg(test)]
mod tests {
    use super::*;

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
}
