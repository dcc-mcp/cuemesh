//! Account-local, single-window delivery for the automation bridge.
//!
//! Only an opaque wakeup enters the shared sequence. Parameters live on the
//! selected stream and replies go straight to the requesting task, never to
//! replay history, a general snapshot, or the public action-result cache.

use super::{
    now, ServerError, SurfaceActionEvent, SurfaceActionResult, SurfaceBridgeRegistry,
    SurfaceSnapshot,
};
use axum::http::{HeaderMap, HeaderValue};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::oneshot;
use uuid::Uuid;

pub(crate) const CONNECTION_HEADER: &str = "x-cuemesh-surface";
const MAX_CLIENTS: usize = 32;
const MAX_PENDING: usize = 16;
const RESPONSE_DEADLINE: Duration = Duration::from_secs(6);
const PRIVATE_PREFIX: &str = "act_scoped_";

#[derive(Clone, Default)]
pub(super) struct Clients(Arc<Mutex<HashMap<Uuid, Client>>>);

struct Client {
    id: String,
    lifetime: Arc<()>,
    snapshot: Option<SurfaceSnapshot>,
    pending: HashMap<String, Pending>,
}

struct Pending {
    request: SurfaceActionEvent,
    reply: oneshot::Sender<SurfaceActionResult>,
}

// Neither handle implements Debug or Serialize. The proof exists for one
// authenticated SSE connection, independently of the published client ID.
pub(super) struct Connection {
    clients: Clients,
    key: Uuid,
}

struct Ticket {
    clients: Clients,
    key: Uuid,
    id: String,
}

impl Drop for Connection {
    fn drop(&mut self) {
        if let Ok(mut clients) = self.clients.0.lock() {
            clients.remove(&self.key);
        }
    }
}

impl Drop for Ticket {
    fn drop(&mut self) {
        if let Ok(mut clients) = self.clients.0.lock() {
            if let Some(client) = clients.get_mut(&self.key) {
                client.pending.remove(&self.id);
            }
        }
    }
}

fn disconnected() -> ServerError {
    ServerError::Unavailable("Desktop action requires a connected window for this session".into())
}

fn selected(
    clients: &HashMap<Uuid, Client>,
    agent: &str,
    session: &str,
) -> Result<Uuid, ServerError> {
    if agent.is_empty() || session.is_empty() {
        return Err(ServerError::Forbidden);
    }
    let mut matching = clients.iter().filter_map(|(key, client)| {
        let state = client.snapshot.as_ref()?;
        (state.active_agent_id.as_deref() == Some(agent)
            && state.active_session_id.as_deref() == Some(session))
        .then_some(*key)
    });
    let key = matching.next().ok_or_else(disconnected)?;
    if matching.next().is_some() {
        return Err(ServerError::Conflict(
            "Multiple desktop windows have this session open".into(),
        ));
    }
    Ok(key)
}

pub(super) fn connection_key(headers: &HeaderMap) -> Result<Option<Uuid>, ServerError> {
    let mut values = headers.get_all(CONNECTION_HEADER).iter();
    let Some(value) = values.next() else {
        return Ok(None);
    };
    if values.next().is_some() {
        return Err(ServerError::Forbidden);
    }
    value
        .to_str()
        .ok()
        .and_then(|v| Uuid::parse_str(v).ok())
        .map(Some)
        .ok_or(ServerError::Forbidden)
}

impl Clients {
    pub(super) fn register(&self, id: String) -> Result<Connection, ServerError> {
        if id.is_empty()
            || id.len() > 64
            || !id
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'.' | b'_' | b'-'))
        {
            return Err(ServerError::InvalidRequest(
                "Invalid desktop client ID".into(),
            ));
        }
        let mut clients = self.0.lock().map_err(|_| disconnected())?;
        if clients.len() >= MAX_CLIENTS {
            return Err(ServerError::Unavailable(
                "Desktop connection limit reached".into(),
            ));
        }
        if clients.values().any(|client| client.id == id) {
            return Err(ServerError::Conflict(
                "Desktop window already connected".into(),
            ));
        }
        let key = Uuid::new_v4();
        clients.insert(
            key,
            Client {
                id,
                lifetime: Arc::new(()),
                snapshot: None,
                pending: HashMap::new(),
            },
        );
        Ok(Connection {
            key,
            clients: self.clone(),
        })
    }

    pub(super) fn binding(
        &self,
        key: Option<Uuid>,
        id: &str,
    ) -> Result<Option<std::sync::Weak<()>>, ServerError> {
        let clients = self.0.lock().map_err(|_| disconnected())?;
        match key {
            Some(key) => clients
                .get(&key)
                .filter(|client| client.id == id)
                .map(|client| Some(Arc::downgrade(&client.lifetime)))
                .ok_or(ServerError::Forbidden),
            None if !clients.values().any(|client| client.id == id) => Ok(None),
            _ => Err(ServerError::Forbidden),
        }
    }

    pub(super) fn publish(&self, key: Uuid, state: &SurfaceSnapshot) -> Result<(), ServerError> {
        let mut clients = self.0.lock().map_err(|_| disconnected())?;
        let client = clients.get_mut(&key).ok_or(ServerError::Forbidden)?;
        if client.id != state.client_id {
            return Err(ServerError::Forbidden);
        }
        if client.snapshot.as_ref().is_some_and(|previous| {
            previous.active_agent_id != state.active_agent_id
                || previous.active_session_id != state.active_session_id
        }) {
            client.pending.clear();
        }
        client.snapshot = Some(state.clone());
        Ok(())
    }

    pub(super) fn deliver_result(
        &self,
        key: Uuid,
        mut receipt: SurfaceActionResult,
    ) -> Result<(), ServerError> {
        let mut clients = self.0.lock().map_err(|_| disconnected())?;
        let client = clients.get_mut(&key).ok_or(ServerError::Forbidden)?;
        let request = &client
            .pending
            .get(&receipt.action_id)
            .ok_or(ServerError::Forbidden)?
            .request;
        if request.seq != receipt.seq || request.action != receipt.action {
            return Err(ServerError::InvalidRequest(
                "Mismatched desktop receipt".into(),
            ));
        }
        receipt.received_at = now();
        let pending = client
            .pending
            .remove(&receipt.action_id)
            .ok_or(ServerError::Forbidden)?;
        pending.reply.send(receipt).map_err(|_| disconnected())
    }
}

impl Connection {
    pub(super) fn response_header(&self) -> Result<HeaderValue, ServerError> {
        let mut value =
            HeaderValue::from_str(&self.key.simple().to_string()).map_err(|_| disconnected())?;
        value.set_sensitive(true);
        Ok(value)
    }

    pub(super) fn request(&self, id: &str) -> Option<SurfaceActionEvent> {
        let clients = self.clients.0.lock().ok()?;
        let pending = clients.get(&self.key)?.pending.get(id)?;
        (!pending.reply.is_closed()).then(|| pending.request.clone())
    }
}

pub(super) fn is_private(id: &str) -> bool {
    id.starts_with(PRIVATE_PREFIX)
}

impl SurfaceBridgeRegistry {
    pub(crate) fn has_targeted_clients(&self) -> bool {
        // A broken registry cannot authorize a fallback broadcast.
        self.clients
            .0
            .lock()
            .map(|clients| !clients.is_empty())
            .unwrap_or(true)
    }

    pub(crate) fn targeted_snapshot(
        &self,
        agent: &str,
        session: Option<&str>,
    ) -> Option<SurfaceSnapshot> {
        let clients = self.clients.0.lock().ok()?;
        let key = selected(&clients, agent, session?).ok()?;
        clients.get(&key)?.snapshot.clone()
    }

    /// Scope and parameter validation belong to the automation tool. Only
    /// actions advertised by this connected session may cross the bridge.
    pub(crate) async fn dispatch_to_desktop(
        &self,
        agent: &str,
        run: &str,
        session: &str,
        action: &str,
        params: serde_json::Value,
    ) -> Result<SurfaceActionResult, ServerError> {
        if run.is_empty() {
            return Err(ServerError::Forbidden);
        }
        let expected = {
            let clients = self.clients.0.lock().map_err(|_| disconnected())?;
            selected(&clients, agent, session)?
        };
        let (reply, receiver) = oneshot::channel();
        let id = format!("{PRIVATE_PREFIX}{}", Uuid::new_v4().simple());
        let ticket = {
            let mut history = self.history.lock().await;
            let mut clients = self.clients.0.lock().map_err(|_| disconnected())?;
            let key = selected(&clients, agent, session)?;
            if key != expected {
                return Err(disconnected());
            }
            let client = clients.get_mut(&key).ok_or_else(disconnected)?;
            let state = client.snapshot.as_ref().ok_or_else(disconnected)?;
            if !state.supported_actions.iter().any(|name| name == action) {
                return Err(ServerError::Unavailable(
                    "Action unavailable in the current view".into(),
                ));
            }
            if client.pending.len() >= MAX_PENDING {
                return Err(ServerError::Unavailable("Desktop window is busy".into()));
            }
            history.0 += 1;
            let seq = history.0;
            let request = SurfaceActionEvent {
                id: id.clone(),
                seq,
                action: action.to_owned(),
                params,
                target_client_id: Some(client.id.clone()),
                agent_id: Some(agent.to_owned()),
                run_id: Some(run.to_owned()),
                session_id: Some(session.to_owned()),
                created_at: now(),
            };
            client
                .pending
                .insert(id.clone(), Pending { request, reply });
            // Keep the same ordering as ordinary events without broadcasting
            // the query, window ID, session, or result to other subscribers.
            let wakeup = SurfaceActionEvent {
                id: id.clone(),
                seq,
                action: String::new(),
                params: serde_json::Value::Null,
                target_client_id: None,
                agent_id: None,
                run_id: None,
                session_id: None,
                created_at: String::new(),
            };
            if self.tx.send(wakeup).is_err() {
                client.pending.remove(&id);
                return Err(disconnected());
            }
            Ticket {
                clients: self.clients.clone(),
                key,
                id,
            }
        };
        let receipt = tokio::time::timeout(RESPONSE_DEADLINE, receiver)
            .await
            .map_err(|_| {
                ServerError::Unavailable("Desktop action timed out; outcome unconfirmed".into())
            })?
            .map_err(|_| disconnected())?;
        drop(ticket);
        Ok(receipt)
    }
}

#[cfg(test)]
mod tests;
