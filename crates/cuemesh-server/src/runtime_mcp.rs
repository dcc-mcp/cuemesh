//! Project governed Streamable HTTP bindings into native runtimes. Handing
//! out the original URL + bearer would let tools/call outlive a revocation.
//! The loopback route owns exactly one destination, cannot be retargeted by a
//! request, and expires with the runtime connection.
use super::*;
use axum::body::Body;
use axum::routing::any;
use resource_access::{Policy, Source};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Weak;

pub(super) struct Mounts {
    pub(super) projection: plugins::Projection,
    pub(super) lease: Option<Lease>,
}

impl Mounts {
    /// No catalog URLs or credentials may bypass a per-run DCC connection.
    pub(super) fn isolated(directory: &Directory) -> Self {
        let mut projection = plugins::Projection::default();
        projection.env = plugins::Environment::masked(directory);
        Self {
            projection,
            lease: None,
        }
    }
}

pub(super) struct Lease {
    active: Arc<AtomicBool>,
    server: tokio::task::JoinHandle<()>,
}

impl Drop for Lease {
    fn drop(&mut self) {
        self.active.store(false, Ordering::Release);
        self.server.abort();
    }
}

struct Binding {
    id: String,
    agent: AgentManifest,
    revision: u64,
    url: reqwest::Url,
    token_env: Option<String>,
    scope: Weak<accounts::AccountScope>,
    registry: Weak<accounts::AccountRegistry>,
    device: Option<String>,
    policy: Source,
    original: Arc<Policy>,
    contract: Option<Arc<deployment::Contract>>,
    client: reqwest::Client,
    active: Arc<AtomicBool>,
}

fn invalid() -> ServerError {
    ServerError::InvalidRequest("invalid or unavailable scoped MCP binding".into())
}

pub(super) async fn mounts(
    state: &AppState,
    directory: &Directory,
    agent: &AgentManifest,
) -> Result<Mounts, ServerError> {
    let policy = Arc::new(state.policy()?);
    let guarded = state.resource_policy.configured()
        || state.isolation.is_some()
        || state.account_id != accounts::DEFAULT_ACCOUNT_ID;
    let mut revisions = std::collections::BTreeMap::new();
    if guarded {
        for binding in &agent.mcp_servers.items {
            let id = &binding.reference;
            revisions.insert(id.clone(), state.mcp_apps.revision(&agent.id, id).await);
        }
    }
    let mut projection = plugins::Projection::for_agent(state, directory, agent, &policy).await?;
    if let Some(contract) = &state.deployment {
        for server in &projection.servers {
            contract.require_mcp(&server.id, Operation::Read)?;
        }
    }
    if !guarded || projection.servers.is_empty() {
        return Ok(Mounts {
            projection,
            lease: None,
        });
    }

    // Only the proxy can resolve the original bearer. The runtime gets
    // neither account credentials nor an endpoint that bypasses live checks.
    projection.env = plugins::Environment::masked(directory);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .map_err(|_| invalid())?;
    let address = listener.local_addr().map_err(|_| invalid())?;
    let active = Arc::new(AtomicBool::new(true));
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(8))
        .timeout(Duration::from_secs(300))
        .build()
        .map_err(|_| invalid())?;
    let mut router = Router::new();
    for server in &mut projection.servers {
        let revision = *revisions.get(&server.id).ok_or_else(invalid)?;
        let endpoint = plugins::parse_endpoint(&server.url).ok_or_else(invalid)?;
        let declaration = directory
            .set()
            .mcp_catalog(&server.id)
            .ok_or_else(invalid)?;
        let token_env = declaration
            .extra
            .get("token_env")
            .and_then(Value::as_str)
            .map(str::to_owned);
        if server.token_env.take().is_some() != token_env.is_some() {
            return Err(invalid());
        }
        let route = format!("/mcp/{}", Uuid::new_v4().simple());
        let target = Arc::new(Binding {
            id: server.id.clone(),
            agent: agent.clone(),
            revision,
            url: endpoint,
            token_env,
            scope: Arc::downgrade(&state.scope),
            registry: Arc::downgrade(&state.accounts),
            device: state.device.clone(),
            policy: state.resource_policy.clone(),
            original: policy.clone(),
            contract: state.deployment.clone(),
            client: client.clone(),
            active: active.clone(),
        });
        router = router.route(&route, any(forward).with_state(target));
        server.url = format!("http://{address}{route}");
    }
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    Ok(Mounts {
        projection,
        lease: Some(Lease { server, active }),
    })
}

impl Binding {
    fn authorize(&self, policy: &Policy, message: &Value) -> Result<(), ServerError> {
        if let Some(device) = &self.device {
            policy.device(device).require(Operation::Read)?;
        }
        let method = message
            .get("method")
            .and_then(Value::as_str)
            .ok_or_else(invalid)?;
        let op = match method {
            "initialize"
            | "ping"
            | "notifications/initialized"
            | "notifications/cancelled"
            | "tools/list"
            | "resources/list"
            | "resources/templates/list"
            | "resources/read"
            | "prompts/list"
            | "prompts/get"
            | "completion/complete" => Operation::Read,
            "tools/call" => {
                let name = message
                    .pointer("/params/name")
                    .and_then(Value::as_str)
                    .filter(|name| !name.is_empty())
                    .ok_or_else(invalid)?;
                policy.operation(&self.id, name)
            }
            _ => Operation::Change,
        };
        policy.plugin(&self.agent, &self.id).require(op)?;
        if let Some(contract) = &self.contract {
            contract.require_mcp(&self.id, op)?;
        }
        Ok(())
    }
}

async fn forward(
    State(target): State<Arc<Binding>>,
    method: http::Method,
    headers: HeaderMap,
    bytes: Bytes,
) -> Result<Response, ServerError> {
    if headers.contains_key(header::ORIGIN) {
        return Err(ServerError::Forbidden);
    }
    let scope = target.scope.upgrade().ok_or(ServerError::Forbidden)?;
    let registry = target.registry.upgrade().ok_or(ServerError::Forbidden)?;
    if !registry.owns_scope(&scope).await
        || scope.mcp_apps.revision(&target.agent.id, &target.id).await != target.revision
    {
        return Err(ServerError::Forbidden);
    }
    if scope
        .store
        .plugin_overrides(&target.agent.id)
        .await?
        .get(&target.id)
        == Some(&false)
    {
        return Err(ServerError::AccessDenied(format!(
            "MCP binding {} is disabled",
            target.id
        )));
    }
    let body: Value = match method {
        http::Method::POST => serde_json::from_slice(&bytes).map_err(|_| invalid())?,
        http::Method::GET | http::Method::DELETE if bytes.is_empty() => json!({"method": "ping"}),
        _ => return Err(invalid()),
    };
    let live = target.policy.load()?;
    let messages = body
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_else(|| std::slice::from_ref(&body));
    if messages.is_empty() {
        return Err(invalid());
    }
    for message in messages {
        target.authorize(&target.original, message)?;
        target.authorize(&live, message)?;
    }
    let mut request = target.client.request(method.clone(), target.url.clone());
    for name in [
        "accept",
        "mcp-session-id",
        "mcp-protocol-version",
        "last-event-id",
    ] {
        if let Some(value) = headers.get(name) {
            request = request.header(name, value);
        }
    }
    if let Some(variable) = &target.token_env {
        let token = plugins::resolve_token(&scope, variable).ok_or_else(invalid)?;
        request = request.bearer_auth(token);
    }
    if method == http::Method::POST {
        // Send the exact parsed envelope we authorized, including for batches.
        request = request.json(&body);
    }
    if !target.active.load(Ordering::Acquire)
        || scope.mcp_apps.revision(&target.agent.id, &target.id).await != target.revision
        || !registry.owns_scope(&scope).await
    {
        return Err(ServerError::Forbidden);
    }
    let upstream = request
        .send()
        .await
        .map_err(|_| ServerError::BadGateway("MCP upstream failed".into()))?;
    let mut response = Response::builder().status(upstream.status());
    for name in ["content-type", "mcp-session-id", "mcp-protocol-version"] {
        if let Some(value) = upstream.headers().get(name) {
            response = response.header(name, value);
        }
    }
    let stream = futures_util::stream::try_unfold(upstream, |mut upstream| async move {
        upstream
            .chunk()
            .await
            .map(|chunk| chunk.map(|c| (c, upstream)))
    });
    response
        .body(Body::from_stream(stream))
        .map_err(|_| invalid())
}
