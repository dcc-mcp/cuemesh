mod dcc_inspection;
pub use dcc_inspection::{instance_reads, valid_instance_read};
mod dcc_skills;
pub mod openmausbot;
pub use dcc_skills::MAX_DCC_SKILL_NAME_LEN;

use async_trait::async_trait;
use cuemesh_core::{McpServerView, ResourceList, SkillView, ToolView};
use cuemesh_manifest::{AgentManifest, AgentType};
use dcc_inspection::Inspection;
use serde_json::{json, Value};
use std::env;
use std::net::IpAddr;
use uuid::Uuid;

#[derive(Clone)]
pub struct DccMcpAdapter {
    client: reqwest::Client,
    base_url: String,
}

pub struct DccSceneContext {
    pub file: Option<String>,
    pub unsaved: bool,
    pub scene: Option<String>,
    pub version: Option<String>,
}

/// Exact gateway selection made before the service records a tool run.
pub struct DccToolTarget {
    pub slug: String,
    pub instance_id: String,
}

#[derive(Clone)]
pub struct MonicaAdapter {
    client: reqwest::Client,
    default_base_url: Option<String>,
    token: Option<String>,
    workspace: Option<String>,
}

impl MonicaAdapter {
    pub fn from_env() -> Self {
        Self {
            client: reqwest::Client::new(),
            default_base_url: env::var("CUEMESH_MONICA_URL")
                .ok()
                .map(|value| normalize_base_url(&value)),
            token: env::var("CUEMESH_MONICA_TOKEN").ok(),
            workspace: env::var("CUEMESH_MONICA_WORKSPACE").ok(),
        }
    }

    fn endpoint_for(&self, agent: &AgentManifest) -> Option<String> {
        let endpoint = agent
            .entrypoints
            .get("monica")
            .and_then(|entrypoint| entrypoint.endpoint.as_deref())
            .map(normalize_base_url)
            .or_else(|| self.default_base_url.clone());
        endpoint
    }

    fn agent_id(agent: &AgentManifest) -> String {
        agent
            .entrypoints
            .get("monica")
            .and_then(|entrypoint| {
                entrypoint
                    .extra
                    .get("agent_id")
                    .or_else(|| entrypoint.extra.get("agent"))
            })
            .and_then(Value::as_str)
            .unwrap_or(&agent.id)
            .to_string()
    }

    fn workspace(agent: &AgentManifest) -> Option<String> {
        agent
            .entrypoints
            .get("monica")
            .and_then(|entrypoint| entrypoint.extra.get("workspace"))
            .and_then(Value::as_str)
            .map(str::to_string)
    }

    async fn request_json(
        &self,
        agent: &AgentManifest,
        method: reqwest::Method,
        path: &str,
        body: Option<Value>,
    ) -> Result<Value, AdapterError> {
        let base_url = self.endpoint_for(agent).ok_or_else(|| {
            AdapterError::Unsupported(
                "Monica agent has no entrypoints.monica.endpoint or CUEMESH_MONICA_URL".to_string(),
            )
        })?;
        let url = format!("{}{}", base_url, path);
        let mut request = self
            .client
            .request(method, url)
            .header(reqwest::header::ACCEPT, "application/json")
            .header(
                reqwest::header::USER_AGENT,
                env::var("CUEMESH_MONICA_USER_AGENT")
                    .unwrap_or_else(|_| "monica/0.8.0".to_string()),
            );
        if let Some(token) = &self.token {
            request = request.bearer_auth(token);
        }
        if let Some(workspace) = Self::workspace(agent).or_else(|| self.workspace.clone()) {
            request = request.header("X-Workspace-Slug", workspace);
        }
        if let Some(body) = body {
            request = request.json(&body);
        }
        let response = request
            .send()
            .await
            .map_err(|error| AdapterError::Failed(format!("Monica request failed: {error}")))?;
        let status = response.status();
        let text = response.text().await.map_err(|error| {
            AdapterError::Failed(format!("Monica returned invalid JSON: {error}"))
        })?;
        let payload = if text.trim().is_empty() {
            Value::Null
        } else {
            serde_json::from_str::<Value>(&text).map_err(|error| {
                AdapterError::Failed(format!("Monica returned invalid JSON: {error}"))
            })?
        };
        if !status.is_success() {
            if status == reqwest::StatusCode::UNAUTHORIZED {
                return Err(AdapterError::AuthorizationRequired(
                    "Monica credentials were rejected".to_string(),
                ));
            }
            if status == reqwest::StatusCode::FORBIDDEN {
                return Err(AdapterError::AuthorizationRequired(
                    "Monica host security policy denied this network request. Confirm the request in the host security settings and retry".to_string(),
                ));
            }
            return Err(AdapterError::Failed(format!(
                "Monica returned {status}: {payload}"
            )));
        }
        Ok(payload)
    }

    async fn mcp_server_config(
        &self,
        agent: &AgentManifest,
        server_id: &str,
    ) -> Result<Value, AdapterError> {
        let response = self
            .request_json(
                agent,
                reqwest::Method::GET,
                &format!("/api/agents/{}", Self::agent_id(agent)),
                None,
            )
            .await?;
        response
            .get("mcp_config")
            .and_then(|config| config.get("mcpServers"))
            .and_then(|servers| servers.get(server_id))
            .cloned()
            .ok_or_else(|| {
                AdapterError::Unsupported(format!(
                    "Monica agent has no MCP server named {server_id}"
                ))
            })
    }

    async fn mcp_rpc(
        &self,
        server: &Value,
        method: &str,
        params: Option<Value>,
        session_id: Option<&str>,
        notification: bool,
    ) -> Result<(Option<Value>, Option<String>), AdapterError> {
        let endpoint = server
            .get("url")
            .and_then(Value::as_str)
            .ok_or_else(|| AdapterError::Unsupported("Monica MCP server has no URL".to_string()))?;
        let mut request = self
            .client
            .post(endpoint)
            .header(
                reqwest::header::ACCEPT,
                "application/json, text/event-stream",
            )
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .header(
                reqwest::header::USER_AGENT,
                env::var("CUEMESH_MONICA_USER_AGENT")
                    .unwrap_or_else(|_| "monica/0.8.0".to_string()),
            );
        if let Some(headers) = server.get("headers").and_then(Value::as_object) {
            for (name, value) in headers {
                if let Some(value) = value.as_str() {
                    request = request.header(name, value);
                }
            }
        }
        if let Some(session_id) = session_id {
            request = request.header("Mcp-Session-Id", session_id);
        }
        let request_id = Uuid::new_v4().simple().to_string();
        let params = params.unwrap_or_else(|| json!({}));
        let body = if notification {
            json!({"jsonrpc": "2.0", "method": method, "params": params})
        } else {
            json!({"jsonrpc": "2.0", "id": request_id, "method": method, "params": params})
        };
        let response =
            request.json(&body).send().await.map_err(|error| {
                AdapterError::Failed(format!("Monica MCP request failed: {error}"))
            })?;
        let status = response.status();
        let response_session_id = response
            .headers()
            .get("Mcp-Session-Id")
            .and_then(|value| value.to_str().ok())
            .map(str::to_string);
        let content_type = response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
            .to_string();
        let text = response.text().await.map_err(|error| {
            AdapterError::Failed(format!("Monica MCP response read failed: {error}"))
        })?;
        if !status.is_success() {
            return Err(AdapterError::Failed(format!(
                "Monica MCP returned {status}: {}",
                text.trim()
            )));
        }
        if notification || text.trim().is_empty() {
            return Ok((None, response_session_id));
        }
        let payload = if content_type.contains("text/event-stream") {
            text.lines()
                .filter_map(|line| line.strip_prefix("data:"))
                .map(str::trim)
                .rfind(|line| !line.is_empty())
                .ok_or_else(|| {
                    AdapterError::Failed("Monica MCP SSE response had no data event".to_string())
                })?
                .to_string()
        } else {
            text
        };
        let payload = serde_json::from_str::<Value>(&payload).map_err(|error| {
            AdapterError::Failed(format!("Monica MCP returned invalid JSON-RPC: {error}"))
        })?;
        if let Some(error) = payload.get("error") {
            return Err(AdapterError::Failed(format!("Monica MCP error: {error}")));
        }
        Ok((Some(payload), response_session_id))
    }

    async fn mcp_initialize(&self, server: &Value) -> Result<Option<String>, AdapterError> {
        let (response, session_id) = self
            .mcp_rpc(
                server,
                "initialize",
                Some(json!({
                    "protocolVersion": "2025-03-26",
                    "capabilities": {},
                    "clientInfo": {"name": "cuemesh", "version": env!("CARGO_PKG_VERSION")}
                })),
                None,
                false,
            )
            .await?;
        if response.is_none() {
            return Err(AdapterError::Failed(
                "Monica MCP initialize returned no response".to_string(),
            ));
        }
        let _ = self
            .mcp_rpc(
                server,
                "notifications/initialized",
                None,
                session_id.as_deref(),
                true,
            )
            .await?;
        Ok(session_id)
    }
}

#[async_trait]
impl Adapter for MonicaAdapter {
    fn agent_type(&self) -> AgentType {
        AgentType::Monica
    }

    async fn list_skills(
        &self,
        agent: &AgentManifest,
        _declared: ResourceList<SkillView>,
    ) -> Result<ResourceList<SkillView>, AdapterError> {
        let response = self
            .request_json(
                agent,
                reqwest::Method::GET,
                &format!("/api/agents/{}/skills", Self::agent_id(agent)),
                None,
            )
            .await?;
        let items = response
            .as_array()
            .or_else(|| response.get("items").and_then(Value::as_array))
            .map(|items| {
                items
                    .iter()
                    .filter_map(|item| {
                        let id = item.get("id").or_else(|| item.get("name"))?.as_str()?;
                        Some(SkillView {
                            id: id.to_string(),
                            name: item
                                .get("name")
                                .and_then(Value::as_str)
                                .unwrap_or(id)
                                .to_string(),
                            description: item
                                .get("description")
                                .and_then(Value::as_str)
                                .map(str::to_string),
                            version: item
                                .get("version")
                                .and_then(Value::as_str)
                                .map(str::to_string),
                            source: "discovered".to_string(),
                            drift: false,
                            invocable: true,
                            enabled: item.get("enabled").and_then(Value::as_bool).unwrap_or(true),
                        })
                    })
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        Ok(ResourceList::supported(items))
    }

    async fn list_mcp_servers(
        &self,
        agent: &AgentManifest,
        _declared: ResourceList<McpServerView>,
    ) -> Result<ResourceList<McpServerView>, AdapterError> {
        let response = self
            .request_json(
                agent,
                reqwest::Method::GET,
                &format!("/api/agents/{}", Self::agent_id(agent)),
                None,
            )
            .await?;
        let items = response
            .get("mcp_config")
            .and_then(|config| config.get("mcpServers"))
            .and_then(Value::as_object)
            .map(|items| {
                items
                    .iter()
                    .map(|(id, item)| McpServerView {
                        id: id.to_string(),
                        name: item
                            .get("name")
                            .and_then(Value::as_str)
                            .unwrap_or(id)
                            .to_string(),
                        description: item
                            .get("description")
                            .and_then(Value::as_str)
                            .map(str::to_string),
                        transport: item
                            .get("transport")
                            .and_then(Value::as_str)
                            .or_else(|| item.get("transportType").and_then(Value::as_str))
                            .map(str::to_string),
                        enabled: item
                            .get("disabled")
                            .and_then(Value::as_bool)
                            .map(|value| !value)
                            .unwrap_or(true),
                        source: "monica".to_string(),
                        drift: false,
                    })
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        Ok(ResourceList::supported(items))
    }

    async fn list_tools(
        &self,
        agent: &AgentManifest,
        server_id: &str,
    ) -> Result<ResourceList<ToolView>, AdapterError> {
        let server = self.mcp_server_config(agent, server_id).await?;
        let session_id = self.mcp_initialize(&server).await?;
        let (response, _) = self
            .mcp_rpc(
                &server,
                "tools/list",
                Some(json!({})),
                session_id.as_deref(),
                false,
            )
            .await?;
        let tools = response
            .and_then(|response| response.get("result").cloned())
            .and_then(|result| result.get("tools").cloned())
            .and_then(|tools| tools.as_array().cloned())
            .unwrap_or_default()
            .into_iter()
            .filter_map(|tool| {
                Some(ToolView {
                    name: tool.get("name")?.as_str()?.to_string(),
                    description: tool
                        .get("description")
                        .and_then(Value::as_str)
                        .map(str::to_string),
                })
            })
            .collect::<Vec<_>>();
        Ok(ResourceList::supported(tools))
    }

    async fn invoke_skill(
        &self,
        agent: &AgentManifest,
        skill_id: &str,
        prompt: &str,
    ) -> Result<InvokeResult, AdapterError> {
        let session = self
            .request_json(
                agent,
                reqwest::Method::POST,
                "/api/chat/sessions",
                Some(json!({
                    "agent_id": Self::agent_id(agent),
                    "title": format!("CueMesh skill {skill_id}")
                })),
            )
            .await?;
        let session_id = session
            .get("id")
            .and_then(Value::as_str)
            .ok_or_else(|| AdapterError::Failed("Monica session response has no id".to_string()))?;
        let message = self
            .request_json(
                agent,
                reqwest::Method::POST,
                &format!("/api/chat/sessions/{session_id}/messages"),
                Some(json!({ "content": prompt })),
            )
            .await?;
        Ok(InvokeResult {
            session_id: session_id.to_string(),
            events_url: message
                .get("task_id")
                .and_then(Value::as_str)
                .map(|task_id| {
                    format!(
                        "{}/api/tasks/{task_id}/messages",
                        self.endpoint_for(agent).unwrap_or_default()
                    )
                })
                .unwrap_or_else(|| format!("/api/chat/sessions/{session_id}/messages")),
        })
    }

    async fn call_tool(
        &self,
        agent: &AgentManifest,
        server_id: &str,
        tool: &str,
        arguments: Value,
    ) -> Result<ToolCallResult, AdapterError> {
        let server = self.mcp_server_config(agent, server_id).await?;
        let session_id = self.mcp_initialize(&server).await?;
        let (response, _) = self
            .mcp_rpc(
                &server,
                "tools/call",
                Some(json!({ "name": tool, "arguments": arguments })),
                session_id.as_deref(),
                false,
            )
            .await?;
        let response = response.ok_or_else(|| {
            AdapterError::Failed("Monica MCP tools/call returned no response".to_string())
        })?;
        Ok(ToolCallResult {
            run_id: format!("monica-mcp-{}", Uuid::new_v4().simple()),
            events_url: String::new(),
            result: response,
        })
    }
}

impl DccMcpAdapter {
    pub fn from_env() -> Result<Self, AdapterError> {
        let base_url =
            env::var("CUEMESH_DCC_MCP_URL").unwrap_or_else(|_| "http://127.0.0.1:9765".to_string());
        Self::new(base_url)
    }

    pub fn new(base_url: impl Into<String>) -> Result<Self, AdapterError> {
        let base_url = normalize_base_url(&base_url.into());
        reqwest::Url::parse(&base_url)
            .map_err(|error| AdapterError::Failed(format!("invalid DCC-MCP URL: {error}")))?;
        Ok(Self {
            client: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .connect_timeout(std::time::Duration::from_secs(5))
                .timeout(std::time::Duration::from_secs(20))
                .build()
                .map_err(|error| {
                    AdapterError::Failed(format!("DCC-MCP client initialization failed: {error}"))
                })?,
            base_url,
        })
    }

    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    /// Progressively search Gateway-owned or DCC-owned capabilities via `/v1/search`
    /// so external Super Agents discover exact DCC tools on demand without loading
    /// hundreds of raw tool schemas into their context window.
    pub async fn search_capabilities(
        &self,
        query: &str,
        dcc_type: Option<&str>,
        limit: usize,
    ) -> Result<Value, AdapterError> {
        self.gateway_json(
            &self.base_url,
            reqwest::Method::POST,
            "/v1/search",
            Some(json!({
                "query": query,
                "dcc_type": dcc_type,
                "limit": limit.clamp(1, 50),
                "loaded_only": false,
                "response_format": "json"
            })),
        )
        .await
    }

    /// Discover and invoke a Gateway-owned or DCC-owned capability by name
    /// (for example `artefact_publication__list` or `artefact_publication__read`
    /// under `dcc_type = Some("gateway")`).
    pub async fn call_discovered_capability(
        &self,
        dcc_type: Option<&str>,
        capability: &str,
        arguments: &Value,
    ) -> Result<Value, AdapterError> {
        let slug = if capability.split('.').count() >= 3 {
            capability.to_string()
        } else {
            let search = self.search_capabilities(capability, dcc_type, 10).await?;
            search
                .get("hits")
                .and_then(Value::as_array)
                .and_then(|hits| {
                    hits.iter().find_map(|hit| {
                        hit.get("target_tool_slug")
                            .or_else(|| hit.get("tool_slug"))
                            .or_else(|| hit.get("slug"))
                            .and_then(Value::as_str)
                            .filter(|candidate| {
                                candidate.ends_with(&format!(".{capability}"))
                                    || *candidate == capability
                            })
                    })
                })
                .map(str::to_string)
                .ok_or_else(|| {
                    AdapterError::Unsupported(format!(
                        "DCC-MCP capability was not found: {capability}"
                    ))
                })?
        };
        self.call_gateway_tool(&self.base_url, &slug, arguments)
            .await
    }

    /// Stream an immutable publication file from a `dcc-mcp-core#3069` Gateway
    /// `/reviews/{id}/{version}/{name}` endpoint so single-port CueMesh HTTP/mobile
    /// clients never need direct port `:9765` access or hit `frame-ancestors 'none'`.
    pub async fn fetch_gateway_review_file(
        &self,
        id: &str,
        version: i64,
        name: &str,
    ) -> Result<(String, Vec<u8>), AdapterError> {
        let trimmed = name.trim_start_matches('/');
        let url = format!("{}/reviews/{id}/{version}/{trimmed}", self.base_url);
        let response = self.client.get(url).send().await.map_err(|error| {
            AdapterError::Failed(format!("DCC-MCP review fetch failed: {error}"))
        })?;
        let status = response.status();
        if !status.is_success() {
            return Err(AdapterError::Failed(format!(
                "DCC-MCP review returned {status}"
            )));
        }
        let content_type = response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|val| val.to_str().ok())
            .unwrap_or("application/octet-stream")
            .to_string();
        let bytes = response.bytes().await.map_err(|error| {
            AdapterError::Failed(format!("DCC-MCP review body read failed: {error}"))
        })?;
        Ok((content_type, bytes.to_vec()))
    }

    /// Page through the Gateway search index until every resolvable row is
    /// collected or the index stops reporting more results.
    ///
    /// The Gateway caps a single `/v1/search` response at `MAX_LIMIT` (100)
    /// hits regardless of the requested `limit`, and the reported `total` is
    /// the size of the current page, not of the whole catalog. Following
    /// `offset` therefore cannot extend a page on such a Gateway. This helper
    /// returns the collected hits together with whether the listing is known
    /// to be complete, so callers can present a bounded result honestly and
    /// offer targeted discovery instead of silently claiming a full inventory.
    async fn discover_tools(
        &self,
        base_url: &str,
        dcc_type: Option<&str>,
    ) -> Result<(Vec<Value>, bool), AdapterError> {
        const PAGE_SIZE: u32 = 100;
        const MAX_PAGES: u32 = 100; // safety cap: at most 10,000 tools per agent

        let mut hits: Vec<Value> = Vec::new();
        let mut seen = std::collections::BTreeSet::new();
        let mut offset: u32 = 0;
        for _ in 0..MAX_PAGES {
            let search = self
                .gateway_json(
                    base_url,
                    reqwest::Method::POST,
                    "/v1/search",
                    Some(json!({
                        "query": "",
                        "dcc_type": dcc_type,
                        "limit": PAGE_SIZE,
                        "offset": offset,
                        "loaded_only": false,
                        "response_format": "json"
                    })),
                )
                .await?;
            // An absent or non-array `hits` is a malformed Gateway response,
            // not an empty page. Treating it as empty would let a broken
            // response masquerade as a complete inventory (`complete: true`).
            let page = search
                .get("hits")
                .and_then(Value::as_array)
                .ok_or_else(|| {
                    AdapterError::Failed("DCC-MCP search response has no hits array".to_string())
                })?;
            let page = page.clone();
            let page_len = page.len() as u32;
            if page_len == 0 {
                // A valid empty array is the only proof of exhaustion.
                return Ok((hits, true));
            }
            let mut added = 0usize;
            for hit in page {
                let slug = hit
                    .get("tool_slug")
                    .or_else(|| hit.get("slug"))
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string();
                if seen.insert(slug) {
                    hits.push(hit);
                    added += 1;
                }
            }
            if added == 0 {
                // The Gateway ignored `offset` (older versions cap a single
                // page and cannot enumerate further). Stop and report a
                // bounded result instead of looping over the same window.
                return Ok((hits, false));
            }
            if page_len < PAGE_SIZE {
                // A short page marks the end of the index.
                return Ok((hits, true));
            }
            offset = offset.saturating_add(page_len);
        }
        // Reached the safety cap without an empty tail: we cannot claim a
        // complete inventory. Bounded results are still returned for use.
        Ok((hits, false))
    }

    /// Targeted discovery: search the Gateway catalog by a keyword or partial
    /// name and return the matching callable tools. Used when the Gateway
    /// cannot enumerate its whole catalog so a client can still find a tool
    /// beyond the default result window without knowing its exact name.
    async fn search_tools_impl(
        &self,
        agent: &AgentManifest,
        query: &str,
    ) -> Result<ResourceList<ToolView>, AdapterError> {
        let base_url = self.endpoint_for(agent);
        let search = self
            .gateway_json(
                &base_url,
                reqwest::Method::POST,
                "/v1/search",
                Some(json!({
                    "query": query,
                    "dcc_type": Self::dcc_type(agent),
                    "limit": 100,
                    "loaded_only": false,
                    "response_format": "json"
                })),
            )
            .await?;
        let tools = search
            .get("hits")
            .and_then(Value::as_array)
            .map(|hits| {
                hits.iter()
                    .filter_map(|hit| {
                        let name = hit
                            .get("tool_slug")
                            .or_else(|| hit.get("slug"))
                            .and_then(Value::as_str)?;
                        if Self::dcc_type(agent)
                            .is_some_and(|dcc| name.split('.').next() != Some(dcc))
                        {
                            return None;
                        }
                        let description = hit
                            .get("summary")
                            .or_else(|| hit.get("description"))
                            .and_then(Value::as_str)
                            .map(str::to_string);
                        Some(ToolView {
                            name: name.to_string(),
                            description,
                        })
                    })
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        Ok(ResourceList::supported_bounded(
            tools,
            "keyword search returns a bounded subset of the tool catalog",
        ))
    }

    async fn gateway_json(
        &self,
        base_url: &str,
        method: reqwest::Method,
        path: &str,
        body: Option<Value>,
    ) -> Result<Value, AdapterError> {
        let url = format!("{}{}", base_url, path);
        let mut request = self
            .client
            .request(method, url)
            .header(reqwest::header::ACCEPT, "application/json");
        if let Some(body) = body {
            request = request.json(&body);
        }
        let response = request.send().await.map_err(|error| {
            AdapterError::Failed(format!("DCC-MCP gateway request failed: {error}"))
        })?;
        let status = response.status();
        let payload = response.json::<Value>().await.map_err(|error| {
            AdapterError::Failed(format!("DCC-MCP gateway returned invalid JSON: {error}"))
        })?;
        if !status.is_success() {
            return Err(AdapterError::Failed(format!(
                "DCC-MCP gateway returned {status}: {}",
                payload
            )));
        }
        Ok(payload)
    }

    fn endpoint_for(&self, agent: &AgentManifest) -> String {
        let endpoint = agent
            .entrypoints
            .get("mcp")
            .and_then(|entrypoint| entrypoint.endpoint.as_deref())
            .and_then(|endpoint| {
                endpoint
                    .strip_prefix("env:")
                    .map(|name| env::var(name).ok())
                    .unwrap_or_else(|| Some(endpoint.to_string()))
            })
            .filter(|endpoint| !endpoint.trim().is_empty())
            .map(|endpoint| normalize_base_url(&endpoint))
            .unwrap_or_else(|| self.base_url.clone());
        endpoint
    }

    /// Check a local selection without calling a tool or loading a skill.
    pub async fn verify_local_instance(
        &self,
        app: &str,
        id: &str,
        pid: u32,
    ) -> Result<(), AdapterError> {
        self.verify_local_instance_guarded(app, id, pid, |_| true)
            .await
    }

    /// Check a caller-owned binding against this exact registration. The
    /// identity is private gateway data and must not be logged or persisted.
    pub async fn verify_local_instance_guarded(
        &self,
        app: &str,
        id: &str,
        pid: u32,
        check: impl FnOnce(&Value) -> bool,
    ) -> Result<(), AdapterError> {
        let instances = self.live_instances().await?;
        Inspection::resolve(&instances, app, id, Some(pid))?.check_binding(self, check)
    }

    pub async fn live_instances(&self) -> Result<Vec<Value>, AdapterError> {
        self.live_instances_at(&self.base_url).await
    }

    async fn live_instances_at(&self, base_url: &str) -> Result<Vec<Value>, AdapterError> {
        let payload = self
            .gateway_json(base_url, reqwest::Method::GET, "/v1/instances", None)
            .await?;
        let instances = payload["instances"]
            .as_array()
            .ok_or_else(|| AdapterError::Failed("DCC-MCP response has no instance list".into()))?;
        Ok(instances
            .iter()
            .filter(|instance| {
                instance["stale"].as_bool() == Some(false) && instance["status"] == "available"
            })
            .cloned()
            .collect())
    }

    pub async fn call_team_tool(
        &self,
        agent: &AgentManifest,
        app: &str,
        instance_id: &str,
        tool: &str,
        arguments: Value,
    ) -> Result<Value, AdapterError> {
        self.call_team_tool_guarded(agent, app, instance_id, tool, arguments, || {
            std::future::ready(Ok(()))
        })
        .await
    }

    /// Discovery and skill loading can each outlive a scheduler lease. Ask
    /// the caller to confirm ownership immediately before either mutation.
    pub async fn call_team_tool_guarded<F, Fut>(
        &self,
        agent: &AgentManifest,
        app: &str,
        instance_id: &str,
        tool: &str,
        arguments: Value,
        check: F,
    ) -> Result<Value, AdapterError>
    where
        F: Fn() -> Fut,
        Fut: std::future::Future<Output = Result<(), AdapterError>>,
    {
        let base_url = self.endpoint_for(agent);
        let instances = self.live_instances_at(&base_url).await?;
        let (_, short) = scoped_dcc_instance(&instances, app, instance_id)?;
        let slug = format!("{app}.{short}.{tool}");
        let skill = skill_name_from_tool_slug(&slug)
            .filter(|name| self.skill_load_allowed(agent, name))
            .ok_or_else(|| {
                AdapterError::Unsupported("Tool skill is outside this agent's bindings".into())
            })?;
        check().await?;
        self.load_gateway_skill(&base_url, instance_id, app, &skill)
            .await?;
        check().await?;
        let result = self.call_gateway_tool(&base_url, &slug, &arguments).await?;
        verify_dcc_receipt(&result, instance_id)?;
        Ok(result)
    }

    pub async fn inspect_instance(&self, app: &str, id: &str) -> Result<Value, AdapterError> {
        self.inspect_instance_for_pid(app, id, None).await
    }

    /// Check a captured local host before diagnostics and before accepting their
    /// result. An unbound gateway client can still inspect an instance by ID.
    pub async fn inspect_instance_for_pid(
        &self,
        app: &str,
        id: &str,
        pid: Option<u32>,
    ) -> Result<Value, AdapterError> {
        self.inspect_instance_for_pid_guarded(app, id, pid, |_| true)
            .await
    }

    /// Apply the same binding check to the snapshot used for routing,
    /// before issuing diagnostics. Never expose the gateway data to agents.
    pub async fn inspect_instance_for_pid_guarded(
        &self,
        app: &str,
        id: &str,
        pid: Option<u32>,
        check: impl FnOnce(&Value) -> bool,
    ) -> Result<Value, AdapterError> {
        let instances = self.live_instances().await?;
        let target = Inspection::resolve(&instances, app, id, pid)?;
        target.check_binding(self, check)?;
        self.inspect_resolved(target, app, id).await
    }

    async fn inspect_resolved(
        &self,
        target: Inspection<'_>,
        app: &str,
        id: &str,
    ) -> Result<Value, AdapterError> {
        let (mut tool, mut result) = target
            .read(self, "dcc_diagnostics__get_instance_info")
            .await?;
        let fallback = match (app, result["error"].as_str()) {
            ("3dsmax", Some("unknown-action" | "no-source-file")) => {
                Some("3dsmax_scene__get_scene_info")
            }
            ("houdini", Some("unknown-action" | "no-source-file")) => {
                Some("houdini_scene__get_scene_info")
            }
            ("unreal", Some("unknown-action" | "no-source-file")) => {
                Some("unreal_level__get_level_info")
            }
            ("maya" | "blender", Some("no-source-file" | "unknown-action")) => {
                scene_session_action(app)
            }
            _ => None,
        };
        if let Some(action) = fallback {
            // Inspection never activates skills. The confirmed diagnostics
            // read has already revalidated the original registration.
            (tool, result) = target.read(self, action).await?;
        }
        if !result["error"].is_null() {
            return Err(AdapterError::Failed("DCC-MCP inspection failed".into()));
        }
        verify_dcc_receipt(&result, id)?;
        let instance = target.registration;
        let scene_context = scene_session_context(&result);
        Ok(json!({
            "app": app,
            "gateway_session": id,
            "tool": tool,
            "request_id": result["request_id"],
            "display_id": instance["display_id"],
            "version": result["output"]["dcc_version"].as_str()
                .or(scene_context.version.as_deref()).or_else(|| instance["version"].as_str()),
            "scene": instance["scene"].as_str().or_else(|| result["scene_name"].as_str())
        }))
    }

    pub async fn capture_scene_context(
        &self,
        instances: &[Value],
        app: &str,
        id: &str,
    ) -> Result<Option<DccSceneContext>, AdapterError> {
        let Some(action) = scene_session_action(app) else {
            return Ok(None);
        };
        let (_, short) = scoped_dcc_instance(instances, app, id)?;
        let tool = format!("{app}.{short}.{action}");
        let result = match self
            .call_gateway_tool(&self.base_url, &tool, &json!({}))
            .await
        {
            Err(error) if error.to_string().contains("skill-not-loaded") => {
                self.load_gateway_skill(&self.base_url, id, app, &format!("{app}-scene"))
                    .await?;
                self.call_gateway_tool(&self.base_url, &tool, &json!({}))
                    .await?
            }
            response => response?,
        };
        verify_dcc_receipt(&result, id)?;
        Ok(Some(scene_session_context(&result)))
    }

    pub async fn instance_canvas(&self, id: &str) -> Result<Value, AdapterError> {
        let instances = self.live_instances().await?;
        let app = live_instance_app(&instances, id)?;
        let (skill, action) = match app {
            "comfyui" => ("comfyui-catalog", "comfyui_catalog__get_live_canvas"),
            "unreal" => ("unreal-canvas", "unreal_canvas__get_live_canvas"),
            _ => {
                return Err(AdapterError::Unsupported(
                    "This instance has no live canvas adapter".into(),
                ))
            }
        };
        let (_, short) = scoped_dcc_instance(&instances, app, id)?;
        let slug = format!("{app}.{short}.{action}");
        let result = match self
            .call_gateway_tool(&self.base_url, &slug, &json!({}))
            .await
        {
            Err(error) if error.to_string().contains("skill-not-loaded") => {
                self.load_gateway_skill(&self.base_url, id, app, skill)
                    .await?;
                self.call_gateway_tool(&self.base_url, &slug, &json!({}))
                    .await?
            }
            result => result?,
        };
        verify_dcc_receipt(&result, id)?;
        let context = result
            .pointer("/output/context")
            .unwrap_or(&result["context"]);
        Ok(json!({"status": context["status"], "canvas": context["canvas"]}))
    }

    fn dcc_type(agent: &AgentManifest) -> Option<&str> {
        agent
            .entrypoints
            .get("mcp")?
            .extra
            .get("dcc_type")?
            .as_str()
    }

    pub async fn tool_target(
        &self,
        agent: &AgentManifest,
        requested: &str,
    ) -> Result<DccToolTarget, AdapterError> {
        let base = self.endpoint_for(agent);
        let slug = self.resolve_tool_slug(&base, agent, requested).await?;
        if slug != requested && !slug.ends_with(&format!(".{requested}")) {
            return Err(AdapterError::TargetChanged(
                "DCC tool resolution mismatch".into(),
            ));
        }
        let instance = self.instance_for_tool(&base, &slug).await?;
        let instance_id = instance["instance_id"]
            .as_str()
            .filter(|id| !id.is_empty())
            .ok_or_else(|| AdapterError::TargetChanged("DCC instance has no identity".into()))?;
        if instance["stale"] == true || instance["dcc_type"].as_str() != slug.split('.').next() {
            return Err(AdapterError::TargetChanged(
                "DCC instance has changed".into(),
            ));
        }
        Ok(DccToolTarget {
            slug,
            instance_id: instance_id.to_owned(),
        })
    }

    async fn resolve_tool_slug(
        &self,
        base_url: &str,
        agent: &AgentManifest,
        tool: &str,
    ) -> Result<String, AdapterError> {
        if tool.split('.').count() >= 3 {
            if Self::dcc_type(agent).is_some_and(|dcc| tool.split('.').next() != Some(dcc)) {
                return Err(AdapterError::Unsupported(
                    "Tool is outside this agent's DCC scope".into(),
                ));
            }
            return Ok(tool.to_string());
        }
        let response = self
            .gateway_json(
                base_url,
                reqwest::Method::POST,
                "/v1/search",
                Some(json!({
                    "query": tool.rsplit('.').next().unwrap_or(tool),
                    "dcc_type": Self::dcc_type(agent),
                    "limit": 10,
                    "loaded_only": false,
                    "response_format": "json"
                })),
            )
            .await?;
        response
            .get("hits")
            .and_then(Value::as_array)
            .and_then(|hits| {
                hits.iter().find_map(|hit| {
                    hit.get("target_tool_slug")
                        .or_else(|| hit.get("tool_slug"))
                        .or_else(|| hit.get("slug"))
                        .and_then(Value::as_str)
                        .filter(|slug| {
                            Self::dcc_type(agent)
                                .is_none_or(|dcc| slug.split('.').next() == Some(dcc))
                        })
                })
            })
            .map(str::to_string)
            .ok_or_else(|| AdapterError::Failed(format!("DCC-MCP tool was not found: {tool}")))
    }

    fn skill_load_allowed(&self, agent: &AgentManifest, skill_name: &str) -> bool {
        let declared = agent
            .skills
            .items
            .iter()
            .any(|binding| binding.reference == skill_name && binding.enabled != Some(false));
        match agent.skills.policy {
            cuemesh_manifest::BindingPolicy::DeclaredOnly => declared,
            cuemesh_manifest::BindingPolicy::DeclaredAndDiscover
            | cuemesh_manifest::BindingPolicy::Discover => true,
        }
    }

    async fn load_skill_for_tool(
        &self,
        base_url: &str,
        agent: &AgentManifest,
        tool_slug: &str,
    ) -> Result<bool, AdapterError> {
        let Some(skill_name) = skill_name_from_tool_slug(tool_slug) else {
            return Ok(false);
        };
        if !self.skill_load_allowed(agent, &skill_name) {
            return Ok(false);
        }
        let instance = self.instance_for_tool(base_url, tool_slug).await?;
        let instance_id = instance
            .get("instance_id")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                AdapterError::Failed("DCC-MCP instance metadata has no instance ID".to_string())
            })?;
        self.load_gateway_skill(
            base_url,
            instance_id,
            tool_slug.split('.').next().unwrap_or_default(),
            &skill_name,
        )
        .await?;
        Ok(true)
    }

    async fn load_gateway_skill(
        &self,
        base_url: &str,
        id: &str,
        app: &str,
        skill: &str,
    ) -> Result<(), AdapterError> {
        let receipt = self
            .gateway_json(
                base_url,
                reqwest::Method::POST,
                "/v1/load_skill",
                Some(json!({
                    "skill_name": skill,
                    "dcc_type": app,
                    "instance_id": id,
                    "response_format": "json"
                })),
            )
            .await?;
        if receipt["loaded"].as_bool() == Some(false) {
            return Err(AdapterError::Failed(format!(
                "DCC-MCP could not load {skill} on the selected instance"
            )));
        }
        Ok(())
    }

    async fn call_gateway_tool(
        &self,
        base_url: &str,
        tool_slug: &str,
        arguments: &Value,
    ) -> Result<Value, AdapterError> {
        self.gateway_json(
            base_url,
            reqwest::Method::POST,
            "/v1/call",
            Some(json!({
                "tool_slug": tool_slug,
                "arguments": arguments,
                "response_format": "json"
            })),
        )
        .await
    }

    async fn instance_for_tool(
        &self,
        base_url: &str,
        tool_slug: &str,
    ) -> Result<Value, AdapterError> {
        let instance_short = tool_slug.split('.').nth(1).ok_or_else(|| {
            AdapterError::Failed(format!("DCC-MCP tool slug has no instance: {tool_slug}"))
        })?;
        let instances = self
            .gateway_json(base_url, reqwest::Method::GET, "/v1/instances", None)
            .await?;
        instances
            .get("instances")
            .and_then(Value::as_array)
            .and_then(|items| {
                let mut matches = items.iter().filter(|item| {
                    ["instance_short", "instance_id"]
                        .iter()
                        .any(|key| item.get(key).and_then(Value::as_str) == Some(instance_short))
                });
                let selected = matches.next()?;
                matches.next().is_none().then_some(selected)
            })
            .cloned()
            .ok_or_else(|| {
                AdapterError::Failed(format!("DCC-MCP instance was not found: {instance_short}"))
            })
    }
}

#[async_trait]
impl Adapter for DccMcpAdapter {
    fn agent_type(&self) -> AgentType {
        AgentType::DccMcp
    }

    async fn list_tools(
        &self,
        agent: &AgentManifest,
        _server_id: &str,
    ) -> Result<ResourceList<ToolView>, AdapterError> {
        let base_url = self.endpoint_for(agent);
        let instances = self
            .gateway_json(&base_url, reqwest::Method::GET, "/v1/instances", None)
            .await?;
        if instances.get("total").and_then(Value::as_u64).unwrap_or(0) == 0 {
            return Ok(ResourceList::unknown(
                "DCC-MCP gateway has no live DCC instance",
            ));
        }
        let (hits, complete) = self
            .discover_tools(&base_url, Self::dcc_type(agent))
            .await?;
        let tools = hits
            .iter()
            .filter_map(|hit| {
                let name = hit
                    .get("tool_slug")
                    .or_else(|| hit.get("slug"))
                    .and_then(Value::as_str)?;
                if Self::dcc_type(agent).is_some_and(|dcc| name.split('.').next() != Some(dcc)) {
                    return None;
                }
                let description = hit
                    .get("summary")
                    .or_else(|| hit.get("description"))
                    .and_then(Value::as_str)
                    .map(str::to_string);
                Some(ToolView {
                    name: name.to_string(),
                    description,
                })
            })
            .collect::<Vec<_>>();
        if complete {
            Ok(ResourceList::supported_complete(tools))
        } else {
            Ok(ResourceList::supported_bounded(
                tools,
                "the Gateway cannot enumerate the full tool catalog; use a targeted search to find tools beyond this window",
            ))
        }
    }

    async fn search_tools(
        &self,
        agent: &AgentManifest,
        query: &str,
    ) -> Result<ResourceList<ToolView>, AdapterError> {
        self.search_tools_impl(agent, query).await
    }

    async fn invoke_skill(
        &self,
        _agent: &AgentManifest,
        skill_id: &str,
        _prompt: &str,
    ) -> Result<InvokeResult, AdapterError> {
        Err(AdapterError::Unsupported(format!(
            "DCC-MCP skill {skill_id} is contextual and has no direct invoke endpoint"
        )))
    }

    async fn call_tool(
        &self,
        agent: &AgentManifest,
        _server_id: &str,
        tool: &str,
        arguments: Value,
    ) -> Result<ToolCallResult, AdapterError> {
        self.dispatch_tool(agent, tool, arguments, true).await
    }

    async fn call_admitted_tool(
        &self,
        agent: &AgentManifest,
        server_id: &str,
        tool: &str,
        arguments: Value,
        contract: &cuemesh_core::deployment::DeploymentContract,
        operation: cuemesh_core::deployment::Operation,
    ) -> Result<ToolCallResult, AdapterError> {
        contract.require_runtime(&agent.id)?;
        contract.require_mcp(server_id, operation)?;
        let target = self.tool_target(agent, tool).await?;
        contract.require_dcc(&target.instance_id, operation)?;
        self.dispatch_tool(agent, &target.slug, arguments, !contract.read_only())
            .await
    }
}

impl DccMcpAdapter {
    async fn dispatch_tool(
        &self,
        agent: &AgentManifest,
        tool: &str,
        arguments: Value,
        allow_skill_load: bool,
    ) -> Result<ToolCallResult, AdapterError> {
        let base_url = self.endpoint_for(agent);
        let tool_slug = self.resolve_tool_slug(&base_url, agent, tool).await?;
        // Search may return a related tool. A read-only classification
        // applies only to the exact slug or its fully qualified spelling.
        if !allow_skill_load && tool_slug != tool && !tool_slug.ends_with(&format!(".{tool}")) {
            return Err(AdapterError::AuthorizationRequired(
                "read_only tool resolution mismatch".into(),
            ));
        }
        let result = match self
            .call_gateway_tool(&base_url, &tool_slug, &arguments)
            .await
        {
            Ok(result) => result,
            Err(error) if error.to_string().contains("skill-not-loaded") => {
                if !allow_skill_load {
                    return Err(AdapterError::AuthorizationRequired(
                        "read_only access does not permit loading a DCC skill".into(),
                    ));
                }
                if !self
                    .load_skill_for_tool(&base_url, agent, &tool_slug)
                    .await?
                {
                    return Err(error);
                }
                self.call_gateway_tool(&base_url, &tool_slug, &arguments)
                    .await?
            }
            Err(error) => return Err(error),
        };
        if result.pointer("/output/success").and_then(Value::as_bool) == Some(false) {
            return Err(AdapterError::Failed(
                result
                    .pointer("/output/message")
                    .and_then(Value::as_str)
                    .unwrap_or("DCC-MCP tool reported a failure")
                    .to_owned(),
            ));
        }
        let run_id = result
            .get("run_id")
            .or_else(|| result.get("job_id"))
            .or_else(|| result.get("request_id"))
            .and_then(Value::as_str)
            .map(str::to_string)
            .unwrap_or_else(|| format!("run_{}", Uuid::new_v4().simple()));
        Ok(ToolCallResult {
            run_id,
            events_url: String::new(),
            result,
        })
    }
}

pub use cuemesh_core::{Adapter, AdapterError, GenericAdapter, InvokeResult, ToolCallResult};

fn live_instance_app<'a>(instances: &'a [Value], id: &str) -> Result<&'a str, AdapterError> {
    instances
        .iter()
        .find(|instance| instance["instance_id"] == id)
        .and_then(|instance| instance["dcc_type"].as_str())
        .ok_or_else(|| AdapterError::Failed("The selected DCC instance is unavailable".into()))
}

/// Local gateway process identity shared by target discovery and dispatch.
/// A sidecar PID is a fallback only when no host identity was reported.
pub fn local_host_pid(instance: &Value) -> Option<u64> {
    let host = instance["host"].as_str()?;
    if host != "localhost" && !host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback()) {
        return None;
    }
    let mut declared = [&instance["host_pid"], &instance["lifecycle"]["host_pid"]]
        .into_iter()
        .filter(|v| !v.is_null());
    let pid = declared.next().unwrap_or(&instance["pid"]).as_u64()?;
    if !(1..=u64::from(u32::MAX)).contains(&pid)
        || declared.any(|value| value.as_u64() != Some(pid))
    {
        return None;
    }
    Some(pid)
}

fn verify_host_pid(instance: &Value, pid: Option<u32>) -> Result<(), AdapterError> {
    if let Some(expected) = pid {
        if local_host_pid(instance) != Some(expected.into()) {
            return Err(AdapterError::Failed(
                "The selected DCC process is no longer available".into(),
            ));
        }
    }
    Ok(())
}

fn scoped_dcc_instance<'a>(
    instances: &'a [Value],
    app: &str,
    id: &str,
) -> Result<(&'a Value, &'a str), AdapterError> {
    let mut registered = instances
        .iter()
        .filter(|item| item["instance_id"] == id && item["dcc_type"] == app);
    let instance = registered.next().ok_or_else(|| {
        AdapterError::Failed("The DCC instance captured for this turn is unavailable".into())
    })?;
    if registered.next().is_some() {
        return Err(AdapterError::Failed(
            "DCC-MCP instance ID is ambiguous".into(),
        ));
    }
    let short = instance["instance_short"]
        .as_str()
        .ok_or_else(|| AdapterError::Failed("DCC-MCP instance has no routing prefix".into()))?;
    if instances
        .iter()
        .filter(|item| item["dcc_type"] == app && item["instance_short"] == short)
        .count()
        != 1
    {
        return Err(AdapterError::Failed(
            "DCC-MCP routing prefix is ambiguous".into(),
        ));
    }
    Ok((instance, short))
}

fn dcc_receipt_matches(receipt: &Value, id: &str) -> bool {
    receipt
        .pointer("/_meta/dcc/instance_id")
        .and_then(Value::as_str)
        == Some(id)
}

fn verify_dcc_receipt(receipt: &Value, id: &str) -> Result<(), AdapterError> {
    if !dcc_receipt_matches(receipt, id) || failed_gateway_receipt(receipt) {
        return Err(AdapterError::Failed(
            "DCC-MCP did not confirm the selected instance".into(),
        ));
    }
    Ok(())
}

fn scene_session_action(app: &str) -> Option<&'static str> {
    match app {
        "maya" => Some("maya_scene__get_session_info"),
        "blender" => Some("blender_scene__get_session_info"),
        _ => None,
    }
}

fn scene_session_context(receipt: &Value) -> DccSceneContext {
    let context = receipt
        .pointer("/output/context")
        .unwrap_or(&receipt["context"]);
    let file = context["scene_file"]
        .as_str()
        .filter(|file| !file.is_empty());
    DccSceneContext {
        file: file.filter(|file| *file != "<unsaved>").map(str::to_owned),
        unsaved: file == Some("<unsaved>"),
        scene: context["scene_name"]
            .as_str()
            .filter(|scene| !scene.is_empty())
            .map(str::to_owned),
        version: context["maya_version"]
            .as_str()
            .or_else(|| context["blender_version"].as_str())
            .map(str::to_owned),
    }
}

fn failed_gateway_receipt(receipt: &Value) -> bool {
    receipt["success"] == false
        || receipt["isError"] == true
        || receipt.pointer("/output/success").and_then(Value::as_bool) == Some(false)
}

fn normalize_base_url(value: &str) -> String {
    let trimmed = value.trim_end_matches('/');
    trimmed.strip_suffix("/mcp").unwrap_or(trimmed).to_string()
}

fn skill_name_from_tool_slug(tool_slug: &str) -> Option<String> {
    let skill_component = tool_slug.split('.').nth(2)?;
    let skill = skill_component.split("__").next()?;
    if skill.is_empty() {
        return None;
    }
    Some(skill.replace('_', "-"))
}

#[cfg(test)]
mod tests {
    use super::{
        failed_gateway_receipt, local_host_pid, normalize_base_url, scene_session_context,
        scoped_dcc_instance, skill_name_from_tool_slug, verify_dcc_receipt, verify_host_pid,
    };
    use serde_json::json;

    #[test]
    fn a_local_dcc_pin_requires_an_unambiguous_host_process() {
        let local = json!({"host":"127.0.0.1","pid":900,"host_pid":99});
        assert_eq!(local_host_pid(&local), Some(99));
        assert!(verify_host_pid(&local, Some(99)).is_ok());
        assert!(verify_host_pid(&local, Some(900)).is_err());
        assert!(
            verify_host_pid(&json!({"host":"::1","lifecycle":{"host_pid":99}}), Some(99)).is_ok()
        );
        for other in [
            json!({"host":"remote.invalid","host_pid":99}),
            json!({"host":"localhost","host_pid":99,"lifecycle":{"host_pid":100}}),
            json!({"host":"localhost","pid":99,"host_pid":"bad"}),
            json!({"host":"localhost","pid":99,"host_pid":0}),
            json!({"host":"localhost"}),
        ] {
            assert!(verify_host_pid(&other, Some(99)).is_err());
            assert!(verify_host_pid(&other, None).is_ok());
        }
    }

    #[test]
    fn rejects_duplicate_dcc_instance_ids_with_different_route_prefixes() {
        let rows = [
            json!({"dcc_type":"blender","instance_id":"a","instance_short":"one"}),
            json!({"dcc_type":"blender","instance_id":"a","instance_short":"two"}),
        ];
        assert!(scoped_dcc_instance(&rows, "blender", "a").is_err());
    }

    #[test]
    fn rejects_failed_sidecar_and_wrapped_diagnostic_receipts() {
        assert!(failed_gateway_receipt(
            &json!({"success": false, "error": "unknown-action"})
        ));
        assert!(failed_gateway_receipt(
            &json!({"output": {"success": false}})
        ));
        assert!(failed_gateway_receipt(&json!({"isError": true})));
        assert!(!failed_gateway_receipt(&json!({"success": true})));
    }

    #[test]
    fn reads_scene_metadata_from_scoped_sidecar_and_in_process_receipts() {
        let maya = json!({
            "success": true,
            "context": {"maya_version": "2026", "scene_file": "C:/test/scene.ma"},
            "_meta": {"dcc": {"instance_id": "maya-a"}}
        });
        assert!(verify_dcc_receipt(&maya, "maya-b").is_err());
        verify_dcc_receipt(&maya, "maya-a").unwrap();
        let maya = scene_session_context(&maya);
        assert_eq!(maya.file.as_deref(), Some("C:/test/scene.ma"));
        assert_eq!(maya.version.as_deref(), Some("2026"));
        assert!(!maya.unsaved);

        let blender = scene_session_context(&json!({
            "output": {"success": true, "context": {
                "blender_version": "5.1.1", "scene_name": "Scene", "scene_file": "<unsaved>"
            }}
        }));
        assert_eq!(blender.scene.as_deref(), Some("Scene"));
        assert_eq!(blender.version.as_deref(), Some("5.1.1"));
        assert!(blender.unsaved);
        assert!(blender.file.is_none());
    }

    #[test]
    fn normalizes_gateway_and_mcp_endpoints() {
        assert_eq!(
            normalize_base_url("http://127.0.0.1:9765/"),
            "http://127.0.0.1:9765"
        );
        assert_eq!(
            normalize_base_url("http://127.0.0.1:9765/mcp"),
            "http://127.0.0.1:9765"
        );
    }

    #[test]
    fn extracts_skill_names_from_tool_slugs() {
        assert_eq!(
            skill_name_from_tool_slug("blender.9d31f63c.blender_scene__get_scene_info"),
            Some("blender-scene".to_string())
        );
        assert_eq!(skill_name_from_tool_slug("invalid"), None);
    }

    /// Regression for the Gateway bounded-result discovery gap: a callable
    /// tool sits beyond the first 100-hit window and must still be discoverable
    /// and callable through CueMesh.
    ///
    /// Two mock Gateway modes are exercised:
    /// - `paged`: caps each page at 100 hits but honours `offset` (the fixed
    ///   path: CueMesh follows the pages and reports a complete inventory).
    /// - `capped`: caps at 100 hits and ignores `offset` (older Gateway:
    ///   CueMesh must report a bounded result and find the tool via a targeted
    ///   search, then call it by name).
    mod discovery {
        use crate::{Adapter, DccMcpAdapter};
        use axum::extract::State;
        use axum::routing::{get, post};
        use axum::{Json, Router};
        use cuemesh_manifest::{AgentManifest, BindingList, Capabilities, Entrypoint};
        use serde_json::{json, Value};
        use std::net::SocketAddr;
        use std::sync::{Arc, Mutex};

        const TARGET: &str = "blender.9d31f63c.blender_scene__get_scene_info";

        #[derive(Clone, Copy, PartialEq)]
        enum GatewayMode {
            Paged,
            Capped,
            MalformedHits,
        }

        #[derive(Clone)]
        struct Fixture {
            mode: GatewayMode,
            // tool_slug -> call count, to prove the target was invoked.
            calls: Arc<Mutex<Vec<String>>>,
        }

        fn catalog() -> Vec<String> {
            let mut tools: Vec<String> = (0..150)
                .map(|i| format!("blender.9d31f63c.blender_scene__tool_{i:03}"))
                .collect();
            // Callable tool deliberately placed beyond the first 100-hit window.
            tools.push(TARGET.to_string());
            tools
        }

        fn agent(base_url: &str) -> AgentManifest {
            let mut entrypoint = Entrypoint {
                endpoint: Some(base_url.to_string()),
                ..Entrypoint::default()
            };
            entrypoint.extra.insert("dcc_type".into(), json!("blender"));
            let mut entrypoints = std::collections::BTreeMap::new();
            entrypoints.insert("mcp".into(), entrypoint);
            AgentManifest {
                id: "blender-dcc".into(),
                agent_type: cuemesh_manifest::AgentType::DccMcp,
                entrypoints,
                skills: BindingList {
                    policy: cuemesh_manifest::BindingPolicy::Discover,
                    items: Vec::new(),
                },
                capabilities: Capabilities {
                    tools: cuemesh_manifest::Capability::Supported,
                    ..Capabilities::default()
                },
                ..AgentManifest::default()
            }
        }

        async fn start(mode: GatewayMode) -> (String, Fixture, tokio::task::JoinHandle<()>) {
            let fixture = Fixture {
                mode,
                calls: Arc::new(Mutex::new(Vec::new())),
            };
            let app = Router::new()
                .route("/v1/instances", get(instances))
                .route("/v1/search", post(search))
                .route("/v1/call", post(call))
                .with_state(fixture.clone());
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr: SocketAddr = listener.local_addr().unwrap();
            let handle = tokio::spawn(async move {
                axum::serve(listener, app).await.unwrap();
            });
            (format!("http://{addr}"), fixture, handle)
        }

        async fn instances() -> Json<Value> {
            Json(json!({"total": 1, "instances": [{
                "instance_id": "11111111-2222-3333-4444-555555555555",
                "instance_short": "9d31f63c",
                "dcc_type": "blender",
                "status": "available",
                "stale": false
            }]}))
        }

        async fn search(State(fixture): State<Fixture>, Json(body): Json<Value>) -> Json<Value> {
            // A malformed Gateway response must be reported as an error, never
            // treated as an empty tail and turned into `complete: true`.
            if fixture.mode == GatewayMode::MalformedHits {
                return Json(json!({"total": 0, "hits": null}));
            }
            let tools = catalog();
            let query = body.get("query").and_then(Value::as_str).unwrap_or("");
            let offset = body.get("offset").and_then(Value::as_u64).unwrap_or(0) as usize;
            let limit = body.get("limit").and_then(Value::as_u64).unwrap_or(100) as usize;
            let limit = limit.min(100); // mirror Gateway MAX_LIMIT

            // Targeted (keyword) search: narrow by substring and never paginate.
            let filtered: Vec<&String> = if query.is_empty() {
                tools.iter().collect()
            } else {
                tools.iter().filter(|tool| tool.contains(query)).collect()
            };
            let start = if fixture.mode == GatewayMode::Capped && query.is_empty() {
                // Older Gateway ignores offset for the empty inventory query.
                0
            } else {
                offset.min(filtered.len())
            };
            let page: Vec<Value> = filtered
                .iter()
                .skip(start)
                .take(limit)
                .map(|slug| json!({"tool_slug": slug, "summary": "mock tool"}))
                .collect();
            let total = if fixture.mode == GatewayMode::Capped && query.is_empty() {
                page.len()
            } else {
                filtered.len()
            };
            Json(json!({"total": total, "hits": page}))
        }

        async fn call(State(fixture): State<Fixture>, Json(body): Json<Value>) -> Json<Value> {
            let slug = body.get("tool_slug").and_then(Value::as_str).unwrap_or("");
            fixture.calls.lock().unwrap().push(slug.to_string());
            Json(json!({
                "run_id": "mock-run",
                "success": true,
                "output": {"success": true, "scene": "Scene"}
            }))
        }

        #[tokio::test]
        async fn paged_gateway_discovers_and_calls_tool_beyond_first_window() {
            let (url, fixture, handle) = start(GatewayMode::Paged).await;
            let adapter = DccMcpAdapter::new(&url).unwrap();
            let agent = agent(&url);

            let tools = adapter.list_tools(&agent, "all").await.unwrap();
            assert_eq!(
                tools.complete,
                Some(true),
                "full catalog must be enumerated"
            );
            let names: Vec<&str> = tools
                .items
                .as_ref()
                .unwrap()
                .iter()
                .map(|tool| tool.name.as_str())
                .collect();
            assert_eq!(names.len(), 151);
            assert!(
                names.contains(&TARGET),
                "tool beyond the first window must be discoverable"
            );

            // Known tool still callable by name after discovery.
            let result = adapter
                .call_tool(&agent, "all", TARGET, json!({}))
                .await
                .unwrap();
            assert_eq!(result.result["output"]["scene"], "Scene");
            assert_eq!(
                fixture.calls.lock().unwrap().as_slice(),
                &[TARGET.to_string()]
            );
            handle.abort();
        }

        #[tokio::test]
        async fn capped_gateway_reports_bounded_result_and_targeted_search_finds_tool() {
            let (url, fixture, handle) = start(GatewayMode::Capped).await;
            let adapter = DccMcpAdapter::new(&url).unwrap();
            let agent = agent(&url);

            // The Gateway cannot enumerate beyond its window: CueMesh must say so.
            let listed = adapter.list_tools(&agent, "all").await.unwrap();
            assert_eq!(listed.complete, Some(false));
            assert!(listed
                .reason
                .as_deref()
                .unwrap_or("")
                .contains("cannot enumerate"));
            assert!(
                !listed.items.unwrap().iter().any(|tool| tool.name == TARGET),
                "the bounded window legitimately omits the tool"
            );

            // Targeted discovery, no exact name required.
            let found = adapter.search_tools(&agent, "get_scene").await.unwrap();
            assert_eq!(found.complete, Some(false));
            let names: Vec<&str> = found
                .items
                .as_ref()
                .unwrap()
                .iter()
                .map(|tool| tool.name.as_str())
                .collect();
            assert!(
                names.contains(&TARGET),
                "targeted search must surface the tool beyond the window"
            );

            // Calling by name still works.
            adapter
                .call_tool(&agent, "all", TARGET, json!({}))
                .await
                .unwrap();
            assert_eq!(
                fixture.calls.lock().unwrap().as_slice(),
                &[TARGET.to_string()]
            );
            handle.abort();
        }

        #[tokio::test]
        async fn malformed_hits_is_an_error_not_a_complete_inventory() {
            let (url, _fixture, handle) = start(GatewayMode::MalformedHits).await;
            let adapter = DccMcpAdapter::new(&url).unwrap();
            let agent = agent(&url);

            // `hits: null` is malformed: it must never be reported as an empty
            // (complete) inventory. The caller receives an adapter error.
            let result = adapter.list_tools(&agent, "all").await;
            assert!(
                result.is_err(),
                "a non-array hits field must surface as an error"
            );
            handle.abort();
        }
    }
}
