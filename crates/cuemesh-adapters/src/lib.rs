use async_trait::async_trait;
use cuemesh_core::{McpServerView, ResourceList, SkillView, ToolView};
use cuemesh_manifest::{AgentManifest, AgentType};
use serde_json::{json, Value};
use std::env;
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
            let search = self
                .gateway_json(
                    &self.base_url,
                    reqwest::Method::POST,
                    "/v1/search",
                    Some(json!({
                        "query": capability,
                        "dcc_type": dcc_type,
                        "limit": 10,
                        "loaded_only": false,
                        "response_format": "json"
                    })),
                )
                .await?;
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
        let base_url = self.endpoint_for(agent);
        let instances = self.live_instances_at(&base_url).await?;
        let (_, short) = scoped_dcc_instance(&instances, app, instance_id)?;
        let slug = format!("{app}.{short}.{tool}");
        let skill = skill_name_from_tool_slug(&slug)
            .filter(|name| self.skill_load_allowed(agent, name))
            .ok_or_else(|| {
                AdapterError::Unsupported("Tool skill is outside this agent's bindings".into())
            })?;
        self.load_gateway_skill(&base_url, instance_id, app, &skill)
            .await?;
        let result = self.call_gateway_tool(&base_url, &slug, &arguments).await?;
        verify_dcc_receipt(&result, instance_id)?;
        Ok(result)
    }

    pub async fn inspect_instance(&self, app: &str, id: &str) -> Result<Value, AdapterError> {
        let instances = self.live_instances().await?;
        let (instance, short) = scoped_dcc_instance(&instances, app, id)?;
        let mut tool = format!("{app}.{short}.dcc_diagnostics__get_instance_info");
        let mut result = self
            .call_gateway_tool(&self.base_url, &tool, &json!({}))
            .await?;
        if !dcc_receipt_matches(&result, id) {
            return Err(AdapterError::Failed(
                "DCC-MCP did not confirm the selected instance".into(),
            ));
        }
        let fallback = match (app, result["error"].as_str()) {
            ("3dsmax", Some("unknown-action")) => Some("3dsmax_scene__get_scene_info"),
            ("maya" | "blender", Some("no-source-file" | "unknown-action")) => {
                scene_session_action(app)
            }
            _ => None,
        };
        if let Some(action) = fallback {
            tool = format!("{app}.{short}.{action}");
            result = self.call_scoped_scene_tool(app, id, &tool).await?;
        }
        verify_dcc_receipt(&result, id)?;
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
        let result = self.call_scoped_scene_tool(app, id, &tool).await?;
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

    pub async fn instance_skills(&self, id: &str) -> Result<Vec<Value>, AdapterError> {
        let instances = self.live_instances().await?;
        let app = live_instance_app(&instances, id)?;
        let (_, short) = scoped_dcc_instance(&instances, app, id)?;
        let prefix = format!("{app}.{short}.");
        let catalog = self
            .gateway_json(&self.base_url, reqwest::Method::GET, "/v1/skills", None)
            .await?;
        let actions = catalog["skills"]
            .as_array()
            .ok_or_else(|| AdapterError::Failed("DCC-MCP response has no skill list".into()))?;
        let mut skills = std::collections::BTreeMap::<&str, (usize, usize)>::new();
        for action in actions.iter().filter(|item| {
            item["slug"]
                .as_str()
                .is_some_and(|slug| slug.starts_with(&prefix))
        }) {
            if let Some(name) = action["skill"].as_str() {
                let counts = skills.entry(name).or_default();
                counts.0 += 1;
                counts.1 += usize::from(action["loaded"] == true);
            }
        }
        Ok(skills.into_iter().map(|(name, (tool_count, loaded))| {
            json!({"name":name,"loaded":loaded == tool_count,"tool_count":tool_count})
        }).collect())
    }

    pub async fn activate_instance_skill(&self, id: &str, name: &str) -> Result<(), AdapterError> {
        if !self
            .instance_skills(id)
            .await?
            .iter()
            .any(|skill| skill["name"] == name)
        {
            return Err(AdapterError::Unsupported(
                "Skill is unavailable on the selected DCC instance".into(),
            ));
        }
        let instances = self.live_instances().await?;
        let app = live_instance_app(&instances, id)?;
        self.load_gateway_skill(&self.base_url, id, app, name).await
    }

    async fn call_scoped_scene_tool(
        &self,
        app: &str,
        id: &str,
        tool: &str,
    ) -> Result<Value, AdapterError> {
        match self
            .call_gateway_tool(&self.base_url, tool, &json!({}))
            .await
        {
            Err(error) if error.to_string().contains("skill-not-loaded") => {
                self.load_gateway_skill(&self.base_url, id, app, &format!("{app}-scene"))
                    .await?;
                self.call_gateway_tool(&self.base_url, tool, &json!({}))
                    .await
            }
            response => response,
        }
    }

    fn dcc_type(agent: &AgentManifest) -> Option<&str> {
        agent
            .entrypoints
            .get("mcp")?
            .extra
            .get("dcc_type")?
            .as_str()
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
                items.iter().find(|item| {
                    ["instance_short", "instance_id"]
                        .iter()
                        .any(|key| item.get(key).and_then(Value::as_str) == Some(instance_short))
                })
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
        let search = self
            .gateway_json(
                &base_url,
                reqwest::Method::POST,
                "/v1/search",
                Some(json!({
                    "query": "",
                    "dcc_type": Self::dcc_type(agent),
                    "limit": 200,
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
        Ok(ResourceList::supported(tools))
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
        let base_url = self.endpoint_for(agent);
        let tool_slug = self.resolve_tool_slug(&base_url, agent, tool).await?;
        let result = match self
            .call_gateway_tool(&base_url, &tool_slug, &arguments)
            .await
        {
            Ok(result) => result,
            Err(error) if error.to_string().contains("skill-not-loaded") => {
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

fn scoped_dcc_instance<'a>(
    instances: &'a [Value],
    app: &str,
    id: &str,
) -> Result<(&'a Value, &'a str), AdapterError> {
    let instance = instances
        .iter()
        .find(|item| item["instance_id"] == id && item["dcc_type"] == app)
        .ok_or_else(|| {
            AdapterError::Failed("The DCC instance captured for this turn is unavailable".into())
        })?;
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
        failed_gateway_receipt, normalize_base_url, scene_session_context,
        skill_name_from_tool_slug, verify_dcc_receipt,
    };
    use serde_json::json;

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
}
