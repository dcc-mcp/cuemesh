//! Scoped service data plane. A trusted, replaceable file selects exact destinations.
//! There is no fallback to listener/owner authentication or a caller-supplied URL.
mod config;
pub(crate) mod local;
mod model;
mod services;
#[cfg(test)]
mod tests;
pub(crate) mod usage;

use crate::AppState;
use axum::{
    body::Bytes,
    extract::{OriginalUri, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
pub(crate) use config::Gateway;
use config::{valid, App, Connection, Registry};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::time::Duration;
use subtle::ConstantTimeEq;
use usage::{Attempt, AttemptMeta};

/// Apply the serving host's validation before an operator activates a new registry.
pub fn validate_gateway_registry(bytes: &[u8]) -> bool {
    bytes.len() <= 262144 && serde_json::from_slice::<Registry>(bytes).is_ok_and(|r| r.validate())
}

struct Route {
    client: reqwest::Client,
    url: String,
    secret: String,
    protocol: String,
    model: String,
    alias: String,
    capability: String,
}

pub(super) fn router() -> Router<AppState> {
    Router::new()
        .route("/v1/models", get(handle))
        .route("/v1/services", get(handle))
        .route("/v1/services/{alias}/{capability}/usage", get(handle))
        .route("/v1/chat/completions", post(handle))
        .route("/v1/responses", post(handle))
        .route("/v1/messages", post(handle))
        .route("/v1/services/{alias}/{capability}", post(handle))
        .route("/native/{alias}/v1/issues/{issue}", get(handle))
        .route("/native/{alias}/api/v1/entity/tasks", get(handle))
}

fn hash(data: impl AsRef<[u8]>) -> String {
    hex::encode(Sha256::digest(data))
}
fn header<'a>(h: &'a HeaderMap, name: &str) -> Result<Option<&'a str>, StatusCode> {
    let mut values = h.get_all(name).iter();
    let first = values.next();
    if values.next().is_some() {
        return Err(StatusCode::BAD_REQUEST);
    }
    first
        .map(|v| v.to_str().map_err(|_| StatusCode::BAD_REQUEST))
        .transpose()
}
fn authorize<'a>(r: &'a Registry, h: &HeaderMap) -> Result<&'a App, StatusCode> {
    let unauthorized = StatusCode::UNAUTHORIZED;
    let token = match (header(h, "authorization")?, header(h, "x-api-key")?) {
        (Some(s), None) => s.strip_prefix("Bearer ").ok_or(unauthorized)?,
        (None, Some(s)) => s,
        _ => return Err(unauthorized),
    };
    if !token.starts_with("cmgw_") || token.len() < 37 {
        return Err(unauthorized);
    }
    let digest = hash(token);
    r.apps
        .iter()
        .find(|a| bool::from(a.key_sha256.as_bytes().ct_eq(digest.as_bytes())))
        .ok_or(unauthorized)
}

fn error(status: StatusCode, anthropic: bool) -> Response {
    let kind = match status.as_u16() {
        401 => "authentication_error",
        403 => "permission_error",
        404 => "not_found_error",
        501 => "unsupported_capability",
        400..=499 => "invalid_request_error",
        _ => "api_error",
    };
    let mut v = json!({"error":{"type":kind,"message":status.canonical_reason().unwrap_or("Gateway error")}});
    if anthropic {
        v["type"] = json!("error")
    }
    (status, Json(v)).into_response()
}

async fn handle(
    State(state): State<AppState>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let path = uri.path();
    let result = dispatch(&state, &uri, &headers, body).await;
    let mut response = result.unwrap_or_else(|s| error(s, path == "/v1/messages"));
    response.headers_mut().insert(
        "cache-control",
        http::HeaderValue::from_static("private, no-store"),
    );
    response
}

#[derive(serde::Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
struct Search {
    q: String,
}

fn catalog(state: &AppState, registry: &Registry, app: &App, models: bool, query: &str) -> Value {
    let needle = query.trim().to_lowercase();
    let mut data = Vec::new();
    for b in &app.bindings {
        let Some(c) = registry.connections.iter().find(|c| c.id == b.connection) else {
            continue;
        };
        if models {
            if c.is_model() {
                data.push(json!({
                    "id":b.alias,"object":"model","created":0,"owned_by":"cuemesh",
                    "display_name":b.alias,"type":"model","created_at":"1970-01-01T00:00:00Z"
                }));
            }
            continue;
        }
        let category = match c.protocol.as_str() {
            "multica" | "shotgrid" => "work",
            "openai" | "anthropic" => "model",
            "github" => "code",
            "local" => "runtime",
            _ => "plugin",
        };
        let name = c.name.as_deref().unwrap_or(&c.id);
        let labels = [name, category, &c.protocol, &b.alias, &c.id];
        if !labels
            .into_iter()
            .chain(c.aliases.iter().chain(&b.capabilities).map(String::as_str))
            .any(|s| s.to_lowercase().contains(&needle))
        {
            continue;
        }
        let missing = c
            .secret_ref
            .strip_prefix("env:")
            .is_some_and(|s| crate::model_api::resolve_env_secret(&state.scope, s).is_none());
        let status = if missing {
            "authorization_required"
        } else if c.protocol == "github" && !crate::personal::github::gateway_gh_installed() {
            "dependency_missing"
        } else {
            "configured"
        };
        let writes: Vec<_> = b
            .capabilities
            .iter()
            .filter(|op| {
                (c.protocol == "multica" && *op == "work.comment") || c.writes.contains(op)
            })
            .collect();
        data.push(json!({
            "alias":b.alias,"protocol":c.protocol,"version":c.version,"capabilities":b.capabilities,
            "connection":c.id,"category":category,"name":name,"aliases":c.aliases,
            "status":status,"available":null,"writes":writes
        }));
    }
    json!({"object":"list","gateway_version":1,"data":data,"has_more":false})
}

async fn dispatch(
    root: &AppState,
    uri: &http::Uri,
    headers: &HeaderMap,
    body: Bytes,
) -> Result<Response, StatusCode> {
    let invalid = StatusCode::BAD_REQUEST;
    let path = uri.path();
    if path != "/v1/services" && uri.query().is_some() {
        return Err(invalid);
    }
    let r = root.gateway.load().await?;
    let app = authorize(&r, headers)?;
    let state = root
        .for_account_id(&app.account)
        .await
        .map_err(|_| StatusCode::FORBIDDEN)?;
    if state.scope.account_id != app.account {
        return Err(StatusCode::FORBIDDEN);
    }
    if matches!(path, "/v1/services" | "/v1/models") {
        let axum::extract::Query(search) =
            axum::extract::Query::<Search>::try_from_uri(uri).map_err(|_| invalid)?;
        if search.q.len() > 128 {
            return Err(invalid);
        }
        return Ok(Json(catalog(&state, &r, app, path == "/v1/models", &search.q)).into_response());
    }
    let parts: Vec<_> = path.trim_start_matches('/').split('/').collect();
    if let ["v1", "services", alias, op, "usage"] = parts.as_slice() {
        if !body.is_empty() || header(headers, "x-cuemesh-connection")?.is_none() {
            return Err(invalid);
        }
        let call = Call::new(&state, &r, app, alias, op, headers)?;
        return usage::app_summary(&call).await.map(IntoResponse::into_response);
    }
    let mut input = if body.is_empty() {
        json!({})
    } else {
        serde_json::from_slice(&body).map_err(|_| invalid)?
    };
    if !input.is_object() {
        return Err(invalid);
    }
    let (alias, op, native) = match parts.as_slice() {
        ["v1", "services", alias, op] => (*alias, *op, None),
        ["native", alias, "v1", "issues", id] if body.is_empty() => {
            input = json!({"id":id});
            (*alias, "work.get", Some("multica"))
        }
        ["native", alias, "api", "v1", "entity", "tasks"] if body.is_empty() => {
            (*alias, "work.list", Some("shotgrid"))
        }
        _ => {
            let cap = match path {
                "/v1/chat/completions" => "chat.completions",
                "/v1/responses" => "responses",
                "/v1/messages" => "messages",
                _ => return Err(invalid),
            };
            (input["model"].as_str().ok_or(invalid)?, cap, Some("model"))
        }
    };
    let call = match Call::new(&state, &r, app, alias, op, headers) {
        Ok(c) => c,
        Err(status) => {
            audit(&state, app, "unresolved", "resolve", status, None).await;
            return Err(status);
        }
    };
    let compatible = match native {
        Some("model") => call.conn.is_model(),
        Some(protocol) => call.conn.protocol == protocol,
        None => true,
    };
    let result = if !compatible {
        Err(StatusCode::NOT_IMPLEMENTED)
    } else if call.conn.is_model() && op != "models.list" {
        let mut payload = input.clone();
        payload["model"] = json!(alias);
        call.forward(headers, payload).await
    } else {
        services::invoke(&call, headers, &input, native.is_some()).await
    };
    audit(
        &state,
        app,
        &call.conn.id,
        op,
        result.as_ref().map_or_else(|e| *e, Response::status),
        result.as_ref().ok().and_then(attempt_id),
    )
    .await;
    result
}

fn attempt_id(response: &Response) -> Option<String> {
    response
        .headers()
        .get("x-cuemesh-attempt")?
        .to_str()
        .ok()
        .map(str::to_owned)
}

// Streaming admission and the eventual outcome in usage share the attempt ID.
async fn audit(
    state: &AppState,
    app: &App,
    connection: &str,
    op: &str,
    status: StatusCode,
    request_id: Option<String>,
) {
    use cuemesh_core::platform::{AuditEvent, AuditOutcome};
    state
        .audit
        .record(AuditEvent {
            timestamp: chrono::Utc::now(),
            request_id,
            principal_id: app.id.clone(),
            tenant_id: app.tenant.clone(),
            workspace_id: app.workspace.clone(),
            action: format!("gateway.{op}"),
            resource: connection.into(),
            outcome: if status.is_server_error() {
                AuditOutcome::Failed
            } else if status.is_client_error() || status == StatusCode::ACCEPTED {
                AuditOutcome::Denied
            } else {
                AuditOutcome::Allowed
            },
            metadata: std::collections::BTreeMap::from([("status".into(), json!(status.as_u16()))]),
        })
        .await;
}

struct Call<'a> {
    state: &'a AppState,
    app: &'a App,
    conn: &'a Connection,
    alias: &'a str,
    op: &'a str,
    scope: String,
    session: Option<String>,
    fingerprint: String,
}
impl<'a> Call<'a> {
    fn new(
        state: &'a AppState,
        r: &'a Registry,
        app: &'a App,
        alias: &'a str,
        op: &'a str,
        h: &HeaderMap,
    ) -> Result<Self, StatusCode> {
        let conn = r.resolve(app, alias, op)?;
        if header(h, "x-cuemesh-connection")?.is_some_and(|id| id != conn.id) {
            return Err(StatusCode::CONFLICT);
        }
        let scope =
            hash(json!([app.account, app.tenant, app.workspace, app.id, alias]).to_string());
        let fingerprint = hash(json!(conn).to_string());
        let session = header(h, "x-cuemesh-session")?;
        Ok(Self {
            state,
            app,
            conn,
            alias,
            op,
            scope,
            session: session.map(str::to_owned),
            fingerprint,
        })
    }
    async fn pin(&self) -> Result<(), StatusCode> {
        let state = self.state;
        let session = self.session.as_deref();
        let scope = &self.scope;
        let fingerprint = self.fingerprint.as_str();
        if let Some(s) = session {
            if !valid(s) {
                return Err(StatusCode::BAD_REQUEST);
            }
            let key = format!("gateway.pin.{}", hash(format!("{scope}:{s}")));
            let (rev, mut pin) = state
                .store
                .settings(&key)
                .await
                .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
            if rev == 0 {
                match state
                    .store
                    .replace_settings(&key, 0, json!(fingerprint))
                    .await
                {
                    Ok(_) => pin = json!(fingerprint),
                    Err(_) => {
                        pin = state
                            .store
                            .settings(&key)
                            .await
                            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?
                            .1
                    }
                }
            }
            if pin != fingerprint {
                return Err(StatusCode::CONFLICT);
            }
        }
        Ok(())
    }
    fn client(&self) -> Result<reqwest::Client, StatusCode> {
        self.state
            .gateway
            .client
            .clone()
            .ok_or(StatusCode::SERVICE_UNAVAILABLE)
    }
    fn secret(&self) -> Result<String, StatusCode> {
        crate::model_api::resolve_env_secret(
            &self.state.scope,
            self.conn.secret_ref.trim_start_matches("env:"),
        )
        .ok_or(StatusCode::SERVICE_UNAVAILABLE)
    }
    async fn forward(&self, h: &HeaderMap, body: Value) -> Result<Response, StatusCode> {
        if model::references_stored_resource(&body) {
            return Err(StatusCode::BAD_REQUEST);
        }
        let suffix = match self.op {
            "chat.completions" => "chat/completions",
            "responses" => "responses",
            "messages" => "messages",
            _ => return Err(StatusCode::NOT_IMPLEMENTED),
        };
        let route = Route {
            client: self.client()?,
            url: format!("{}/v1/{suffix}", self.conn.origin),
            secret: self.secret()?,
            protocol: self.conn.protocol.clone(),
            model: self.conn.model.clone(),
            alias: self.alias.into(),
            capability: self.op.into(),
        };
        self.pin().await?;
        Ok(model::forward(route, h.clone(), body, self.attempt()?).await)
    }
    fn attempt(&self) -> Result<Attempt, StatusCode> {
        self.admit(self.state.gateway.journal.reserve()?)
    }
    fn admit(&self, reservation: usage::Reservation) -> Result<Attempt, StatusCode> {
        Attempt::admit(
            self.state,
            AttemptMeta {
                app: self.app.id.clone(),
                workspace: self.app.workspace.clone(),
                tenant: self.app.tenant.clone(),
                route: format!("{}/{}", self.alias, self.op),
                service: self.conn.id.clone(),
                source: self.conn.protocol.clone(),
                model: self.conn.model.clone(),
                session_id: self.session.clone(),
                agent_id: self.alias.into(),
                ..Default::default()
            },
            reservation,
        )
    }
}

/// Server-side delegation only. The surface policy and the service policy must agree.
pub(crate) async fn chat(
    state: &AppState,
    app: &str,
    tenant: &str,
    workspace: &str,
    alias: &str,
    session: &str,
    text: &str,
) -> Result<String, StatusCode> {
    let r = state.gateway.load().await?;
    let a = r
        .apps
        .iter()
        .find(|a| {
            a.internal_chat
                && a.id == app
                && a.tenant == tenant
                && a.workspace == workspace
                && a.account == state.scope.account_id
        })
        .ok_or(StatusCode::FORBIDDEN)?;
    let mut headers = HeaderMap::new();
    headers.insert(
        "x-cuemesh-session",
        session.parse().map_err(|_| StatusCode::BAD_REQUEST)?,
    );
    let call = Call::new(state, &r, a, alias, "chat.completions", &headers)?;
    if call.conn.protocol != "openai" {
        return Err(StatusCode::NOT_IMPLEMENTED);
    }
    let resp = call
        .forward(
            &headers,
            json!({"model":alias,"messages":[{"role":"user","content":text}]}),
        )
        .await?;
    audit(
        state,
        a,
        &call.conn.id,
        call.op,
        resp.status(),
        attempt_id(&resp),
    )
    .await;
    if !resp.status().is_success() {
        return Err(resp.status());
    }
    let err = StatusCode::BAD_GATEWAY;
    let bytes = axum::body::to_bytes(resp.into_body(), 2 * 1024 * 1024)
        .await
        .map_err(|_| err)?;
    serde_json::from_slice::<Value>(&bytes)
        .map_err(|_| err)?
        .pointer("/choices/0/message/content")
        .and_then(Value::as_str)
        .map(str::to_owned)
        .ok_or(err)
}
