use super::*;
use cuemesh_manifest::{AgentManifest, McpCatalogEntry};
use reqwest::Url;
use std::collections::HashSet;
use std::time::Instant;

const MIME: &str = "text/html;profile=mcp-app";
const VERSION: &str = "2025-11-25";
const MAX_REPLY: usize = 2 * 1024 * 1024;
const APP_LIFETIME: Duration = Duration::from_secs(20 * 60);

pub(super) fn routes(state: AppState) -> Router<AppState> {
    Router::new()
        .route(
            "/api/v1/sessions/{id}/mcp-apps",
            get(list_servers).post(open),
        )
        .route(
            "/api/v1/sessions/{id}/mcp-apps/servers/{server}",
            get(list_tools),
        )
        .route(
            "/api/v1/sessions/{id}/mcp-apps/{app}/resource",
            get(read_resource),
        )
        .route(
            "/api/v1/sessions/{id}/mcp-apps/{app}/tools/call",
            post(call),
        )
        .route_layer(middleware::from_fn_with_state(state, request_policy))
}

async fn request_policy(
    State(state): State<AppState>,
    request: Request<axum::body::Body>,
    next: Next,
) -> Response {
    if state.token.is_none()
        && !web_chat::same_origin(request.headers())
        && (request.headers().contains_key(header::ORIGIN)
            || request
                .headers()
                .get("sec-fetch-site")
                .is_some_and(|site| site == "cross-site"))
    {
        return StatusCode::FORBIDDEN.into_response();
    }
    let mut response = next.run(request).await;
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        "no-store".parse().expect("static header"),
    );
    response
}

#[derive(Default)]
pub(super) struct Apps {
    entries: Mutex<HashMap<String, OpenApp>>,
    /// Bindings for which a `tools/call` actually reached the provider.
    /// Keyed by `(agent_id, plugin_id)`; populated only after a successful
    /// call, so a declaration or a projected config can never mark it.
    successful_bindings: Mutex<HashSet<(String, String)>>,
}

impl Apps {
    /// Whether a real provider call was observed for this agent binding.
    pub(super) async fn has_successful_binding(&self, agent_id: &str, plugin_id: &str) -> bool {
        self.successful_bindings
            .lock()
            .await
            .contains(&(agent_id.to_owned(), plugin_id.to_owned()))
    }

    async fn record_success(&self, agent_id: &str, plugin_id: &str) {
        self.successful_bindings
            .lock()
            .await
            .insert((agent_id.to_owned(), plugin_id.to_owned()));
    }
}

#[derive(Clone)]
pub(super) struct Server {
    id: String,
    name: String,
    endpoint: Url,
    token: Option<String>,
}

impl Server {
    pub(super) fn configured(entry: &McpCatalogEntry) -> Option<Self> {
        if entry.transport.as_deref() != Some("streamable-http") {
            return None;
        }
        let endpoint = Url::parse(entry.extra.get("endpoint")?.as_str()?).ok()?;
        let loopback = matches!(
            endpoint.host_str(),
            Some("localhost" | "127.0.0.1" | "[::1]")
        );
        if !(endpoint.scheme() == "https" || endpoint.scheme() == "http" && loopback)
            || !endpoint.has_host()
            || !endpoint.username().is_empty()
            || endpoint.password().is_some()
            || endpoint.query().is_some()
            || endpoint.fragment().is_some()
        {
            return None;
        }
        let token = match entry.extra.get("token_env") {
            None => None,
            Some(variable) => {
                let variable = variable.as_str()?;
                if endpoint.scheme() != "https"
                    || variable.is_empty()
                    || !variable
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'_')
                {
                    return None;
                }
                Some(
                    std::env::var(variable)
                        .ok()
                        .filter(|value| !value.trim().is_empty())?,
                )
            }
        };
        Some(Self {
            id: entry.id.clone(),
            name: entry.name.clone().unwrap_or_else(|| entry.id.clone()),
            endpoint,
            token,
        })
    }
}

#[derive(Clone)]
struct Connection {
    client: reqwest::Client,
    server: Server,
    session: Option<String>,
    version: String,
}

fn upstream(detail: &str) -> ServerError {
    ServerError::BadGateway(format!("MCP Apps upstream: {detail}"))
}

fn rpc_result(message: Value, id: &str) -> Option<Result<Value, ServerError>> {
    if message["jsonrpc"] != "2.0" || message["id"].as_str() != Some(id) {
        return None;
    }
    Some(if message.get("error").is_some() {
        Err(upstream("RPC request failed"))
    } else {
        message
            .get("result")
            .cloned()
            .ok_or_else(|| upstream("RPC result missing"))
    })
}

#[derive(Default)]
struct SseEvents {
    line_start: usize,
    event_start: usize,
    scanned: usize,
}

impl SseEvents {
    fn result(&mut self, buffer: &[u8], id: &str) -> Option<Result<Value, ServerError>> {
        for end in self.scanned..buffer.len() {
            if buffer[end] != b'\n' {
                continue;
            }
            let line = &buffer[self.line_start..end];
            self.line_start = end + 1;
            if line.is_empty() || line == b"\r" {
                let start = self.event_start;
                self.event_start = end + 1;
                let Ok(event) = std::str::from_utf8(&buffer[start..end]) else {
                    continue;
                };
                let data = event
                    .lines()
                    .filter_map(|line| line.strip_prefix("data:"))
                    .map(|line| line.strip_prefix(' ').unwrap_or(line))
                    .collect::<Vec<_>>()
                    .join("\n");
                if let Some(result) = serde_json::from_str(&data)
                    .ok()
                    .and_then(|message| rpc_result(message, id))
                {
                    return Some(result);
                }
            }
        }
        self.scanned = buffer.len();
        None
    }
}

impl Connection {
    async fn open(server: Server) -> Result<Self, ServerError> {
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(12))
            .build()
            .map_err(|_| upstream("HTTP client unavailable"))?;
        let mut connection = Self {
            client,
            server,
            session: None,
            version: VERSION.into(),
        };
        let (result, session) = connection.rpc("initialize", json!({
            "protocolVersion": VERSION,
            "clientInfo": {"name": "CueMesh MCP Apps", "version": env!("CARGO_PKG_VERSION")},
            "capabilities": {"extensions": {"io.modelcontextprotocol/ui": {"mimeTypes": [MIME]}}}
        })).await?;
        connection.version = result["protocolVersion"]
            .as_str()
            .filter(|version| matches!(*version, VERSION | "2025-06-18" | "2025-03-26"))
            .ok_or_else(|| upstream("Unsupported MCP protocol version"))?
            .into();
        connection.session = session;
        connection
            .rpc("notifications/initialized", json!({}))
            .await?;
        Ok(connection)
    }

    async fn rpc(
        &self,
        method: &str,
        params: Value,
    ) -> Result<(Value, Option<String>), ServerError> {
        let id = Uuid::new_v4().to_string();
        let notification = method == "notifications/initialized";
        let mut body = json!({"jsonrpc":"2.0", "method":method, "params":params});
        if !notification {
            body["id"] = json!(id);
        }
        let mut request = self
            .client
            .post(self.server.endpoint.clone())
            .header(header::ACCEPT, "application/json, text/event-stream");
        if method != "initialize" {
            request = request.header("MCP-Protocol-Version", &self.version);
        }
        if let Some(session) = &self.session {
            request = request.header("Mcp-Session-Id", session);
        }
        if let Some(token) = &self.server.token {
            request = request.bearer_auth(token);
        }
        let mut response = request
            .json(&body)
            .send()
            .await
            .map_err(|_| upstream("HTTP request failed"))?;
        if !response.status().is_success() {
            return Err(upstream("server rejected the request"));
        }
        let session = response
            .headers()
            .get("mcp-session-id")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        if notification {
            return Ok((Value::Null, session));
        }
        let stream = response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|value| value.starts_with("text/event-stream"));
        let mut buffer = Vec::new();
        let mut events = SseEvents::default();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|_| upstream("response read failed"))?
        {
            if chunk.len() > MAX_REPLY - buffer.len() {
                return Err(upstream("response exceeds 2 MiB"));
            }
            buffer.extend_from_slice(&chunk);
            if stream {
                if let Some(result) = events.result(&buffer, &id) {
                    return Ok((result?, session));
                }
            }
        }
        let result = serde_json::from_slice(&buffer)
            .ok()
            .and_then(|message| rpc_result(message, &id))
            .ok_or_else(|| upstream("response did not match the request"))??;
        Ok((result, session))
    }

    async fn tools(&self) -> Result<Vec<Tool>, ServerError> {
        let mut tools = Vec::new();
        let mut cursor = None;
        for _ in 0..10 {
            let params = cursor
                .take()
                .map_or_else(|| json!({}), |cursor: String| json!({ "cursor": cursor }));
            let (result, _) = self.rpc("tools/list", params).await?;
            let items = result["tools"]
                .as_array()
                .ok_or_else(|| upstream("invalid tool list"))?;
            tools.extend(items.iter().filter_map(Tool::from_list));
            if tools.len() > 500 {
                return Err(upstream("tool catalog exceeds 500 entries"));
            }
            cursor = result["nextCursor"]
                .as_str()
                .filter(|value| !value.is_empty())
                .map(str::to_owned);
            if cursor.is_none() {
                return Ok(tools);
            }
        }
        Err(upstream("tool listing exceeded the page limit"))
    }

    async fn resource(&self, uri: &str) -> Result<Value, ServerError> {
        use base64::Engine;
        let (result, _) = self.rpc("resources/read", json!({ "uri": uri })).await?;
        let content = result["contents"]
            .as_array()
            .and_then(|items| {
                items
                    .iter()
                    .find(|item| item["uri"] == uri && item["mimeType"] == MIME)
            })
            .ok_or_else(|| upstream("the tool did not return its MCP App HTML resource"))?;
        let text = match (content["text"].as_str(), content["blob"].as_str()) {
            (Some(value), None) => value.to_owned(),
            (None, Some(blob)) => base64::engine::general_purpose::STANDARD
                .decode(blob)
                .ok()
                .and_then(|bytes| String::from_utf8(bytes).ok())
                .ok_or_else(|| upstream("the HTML resource is not UTF-8"))?,
            _ => return Err(upstream("the HTML resource must have one body")),
        };
        if text.trim().is_empty() {
            return Err(upstream("the HTML resource is empty"));
        }
        Ok(json!({"contents":[{"uri":uri,"mimeType":MIME,"text":text}]}))
    }

    async fn call(&self, name: &str, arguments: Value) -> Result<Value, ServerError> {
        let (result, _) = self
            .rpc("tools/call", json!({"name":name,"arguments":arguments}))
            .await?;
        if !result["content"].is_array() {
            return Err(upstream("tool result has no MCP content array"));
        }
        let mut response = json!({"content":result["content"]});
        for field in ["structuredContent", "isError", "_meta"] {
            if let Some(value) = result.get(field) {
                response[field] = value.clone();
            }
        }
        Ok(response)
    }
}

#[derive(Clone, Serialize)]
struct Tool {
    name: String,
    description: Option<String>,
    #[serde(rename = "inputSchema")]
    input_schema: Value,
    resource_uri: Option<String>,
    #[serde(skip)]
    from_model: bool,
    #[serde(skip)]
    from_app: bool,
}

impl Tool {
    fn from_list(value: &Value) -> Option<Self> {
        let name = value["name"]
            .as_str()
            .filter(|name| !name.is_empty() && name.len() <= 128)?;
        let visibility = value.pointer("/_meta/ui/visibility");
        let visible = |scope: &str| {
            visibility.is_none_or(|scopes| {
                scopes
                    .as_array()
                    .is_some_and(|scopes| scopes.iter().any(|item| item.as_str() == Some(scope)))
            })
        };
        let resource_uri = value
            .pointer("/_meta/ui/resourceUri")
            .and_then(Value::as_str)
            .filter(|uri| uri.len() <= 2048 && !uri.chars().any(char::is_control))
            .filter(|uri| {
                Url::parse(uri).is_ok_and(|url| {
                    url.scheme() == "ui"
                        && url.has_host()
                        && url.username().is_empty()
                        && url.password().is_none()
                })
            })
            .map(str::to_owned);
        Some(Self {
            name: name.into(),
            description: value["description"].as_str().map(str::to_owned),
            input_schema: value["inputSchema"].clone(),
            resource_uri,
            from_model: visible("model"),
            from_app: visible("app"),
        })
    }
}

#[derive(Clone)]
struct OpenApp {
    session_id: String,
    connection: Connection,
    resource: Arc<Value>,
    created: Instant,
}

fn no_app() -> ServerError {
    ServerError::NotFound("MCP App is unavailable in this session".into())
}

async fn available(state: &AppState, session_id: &str) -> Result<Vec<Server>, ServerError> {
    let session = ensure_session(state, session_id).await?;
    if session.closed_at.is_some() {
        return Err(no_app());
    }
    let directory = custom_agents::for_agent(state, &session.agent_id).await?;
    let agent: &AgentManifest = directory.agent(&session.agent_id)?;
    if agent.capabilities.mcp == Capability::Unsupported {
        return Ok(Vec::new());
    }
    let overrides = state.store.plugin_overrides(&session.agent_id).await?;
    Ok(agent
        .mcp_servers
        .items
        .iter()
        .filter(|binding| {
            overrides
                .get(&binding.reference)
                .copied()
                .or(binding.enabled)
                .unwrap_or(true)
        })
        .filter_map(|binding| directory.set().mcp_catalog(&binding.reference))
        .filter_map(Server::configured)
        .collect())
}

async fn server(state: &AppState, session: &str, id: &str) -> Result<Server, ServerError> {
    available(state, session)
        .await?
        .into_iter()
        .find(|server| server.id == id)
        .ok_or_else(|| ServerError::NotFound("MCP server is not enabled for this session".into()))
}

async fn app(state: &AppState, session: &str, id: &str) -> Result<OpenApp, ServerError> {
    let record = state
        .mcp_apps
        .entries
        .lock()
        .await
        .get(id)
        .filter(|record| record.session_id == session && record.created.elapsed() < APP_LIFETIME)
        .cloned()
        .ok_or_else(no_app)?;
    let current = server(state, session, &record.connection.server.id).await?;
    if current.endpoint != record.connection.server.endpoint
        || current.token != record.connection.server.token
    {
        return Err(no_app());
    }
    Ok(record)
}

pub(super) async fn list_servers(
    State(state): State<AppState>,
    Path(session): Path<String>,
) -> Result<Json<Value>, ServerError> {
    let servers = available(&state, &session)
        .await?
        .into_iter()
        .map(|server| json!({"id":server.id,"name":server.name}))
        .collect::<Vec<_>>();
    Ok(Json(json!({"servers":servers})))
}

pub(super) async fn list_tools(
    State(state): State<AppState>,
    Path((session, id)): Path<(String, String)>,
) -> Result<Json<Value>, ServerError> {
    let connection = Connection::open(server(&state, &session, &id).await?).await?;
    let apps = connection
        .tools()
        .await?
        .into_iter()
        .filter(|tool| tool.from_model && tool.resource_uri.is_some())
        .collect::<Vec<_>>();
    Ok(Json(json!({"apps":apps})))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct OpenRequest {
    server_id: String,
    tool: String,
    #[serde(default)]
    arguments: serde_json::Map<String, Value>,
}

pub(super) async fn open(
    State(state): State<AppState>,
    Path(session): Path<String>,
    Json(input): Json<OpenRequest>,
) -> Result<Json<Value>, ServerError> {
    let connection = Connection::open(server(&state, &session, &input.server_id).await?).await?;
    let tool = connection
        .tools()
        .await?
        .into_iter()
        .find(|tool| tool.name == input.tool && tool.from_model && tool.resource_uri.is_some())
        .ok_or_else(no_app)?;
    let resource = connection
        .resource(tool.resource_uri.as_deref().ok_or_else(no_app)?)
        .await?;
    let result = connection
        .call(&tool.name, Value::Object(input.arguments))
        .await?;
    if result["isError"] == true {
        return Ok(Json(json!({"tool_result":result})));
    }
    // Only a successful provider call marks this binding as observed-callable.
    if let Ok(Some(session)) = state.store.get_session(&session).await {
        state
            .mcp_apps
            .record_success(&session.agent_id, &input.server_id)
            .await;
    }
    let id = Uuid::new_v4().simple().to_string();
    let mut entries = state.mcp_apps.entries.lock().await;
    entries.retain(|_, entry| entry.created.elapsed() < APP_LIFETIME);
    if entries.len() >= 64 {
        if let Some(oldest) = entries
            .iter()
            .min_by_key(|(_, entry)| entry.created)
            .map(|(id, _)| id.clone())
        {
            entries.remove(&oldest);
        }
    }
    entries.insert(
        id.clone(),
        OpenApp {
            session_id: session,
            connection,
            resource: Arc::new(resource),
            created: Instant::now(),
        },
    );
    Ok(Json(json!({"app_id":id,"tool":tool,"tool_result":result})))
}

pub(super) async fn read_resource(
    State(state): State<AppState>,
    Path((session, id)): Path<(String, String)>,
) -> Result<Json<Value>, ServerError> {
    Ok(Json((*app(&state, &session, &id).await?.resource).clone()))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ToolRequest {
    name: String,
    #[serde(default)]
    arguments: serde_json::Map<String, Value>,
}

pub(super) async fn call(
    State(state): State<AppState>,
    Path((session, id)): Path<(String, String)>,
    Json(input): Json<ToolRequest>,
) -> Result<Json<Value>, ServerError> {
    let record = app(&state, &session, &id).await?;
    let eligible = record
        .connection
        .tools()
        .await?
        .into_iter()
        .any(|tool| tool.name == input.name && tool.from_app);
    if !eligible {
        return Err(AdapterError::AuthorizationRequired(
            "Tool is unavailable to this MCP App".into(),
        )
        .into());
    }
    let result = record
        .connection
        .call(&input.name, Value::Object(input.arguments))
        .await?;
    if result["isError"] != true {
        if let Ok(Some(session)) = state.store.get_session(&session).await {
            state
                .mcp_apps
                .record_success(&session.agent_id, &record.connection.server.id)
                .await;
        }
    }
    Ok(Json(result))
}

#[cfg(test)]
mod tests;
