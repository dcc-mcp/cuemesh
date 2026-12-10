use super::*;
use reqwest::Url;
use serde_json::Map;
use sha2::Digest;
use std::collections::BTreeMap;

const REGISTRY: &str = "https://registry.modelcontextprotocol.io/v0.1/servers";
const OFFICIAL_METADATA: &str = "/_meta/io.modelcontextprotocol.registry~1official/status";
const REMOTE_TRANSPORT: &str = "streamable-http";
const INSTALLED_KEY: &str = "installed-plugins";

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct InstalledPlugin {
    pub(super) id: String,
    pub(super) version: String,
    pub(super) endpoint: String,
}

fn valid_plugin_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 150
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-._/+".contains(&byte))
        && !matches!(value, "__proto__" | "constructor" | "prototype")
}

fn parse_https_plugin_endpoint(endpoint: &str) -> Result<String, ServerError> {
    if endpoint.len() > 2048 {
        return Err(ServerError::InvalidRequest(
            "plugin endpoint is too long".into(),
        ));
    }
    let url = parse_endpoint(endpoint)
        .filter(|url| url.scheme() == "https")
        .ok_or_else(|| {
            ServerError::InvalidRequest(
                "plugin endpoint must be a valid HTTPS URL without credentials, query or fragment"
                    .into(),
            )
        })?;
    Ok(url.to_string())
}

pub(super) async fn installed_map(
    state: &AppState,
) -> Result<BTreeMap<String, InstalledPlugin>, ServerError> {
    let (_, stored) = state.store.settings(INSTALLED_KEY).await?;
    let mut map = BTreeMap::new();
    if let Some(entries) = stored.as_object() {
        for (key, value) in entries {
            if let Ok(plugin) = serde_json::from_value::<InstalledPlugin>(value.clone()) {
                if key == &plugin.id
                    && valid_plugin_id(&plugin.id)
                    && valid_plugin_id(&plugin.version)
                    && parse_https_plugin_endpoint(&plugin.endpoint).is_ok()
                {
                    map.insert(key.clone(), plugin);
                }
            }
        }
    }
    Ok(map)
}

pub(super) async fn list_installed(
    State(state): State<AppState>,
) -> Result<Json<Value>, ServerError> {
    let plugins = installed_map(&state).await?;
    Ok(Json(json!({ "plugins": plugins })))
}

pub(super) async fn register_installed(
    State(state): State<AppState>,
    Json(mut input): Json<InstalledPlugin>,
) -> Result<Json<InstalledPlugin>, ServerError> {
    if !valid_plugin_id(&input.id) || !valid_plugin_id(&input.version) {
        return Err(ServerError::InvalidRequest(
            "invalid plugin id or version".into(),
        ));
    }
    input.endpoint = parse_https_plugin_endpoint(&input.endpoint)?;
    let mut patch = Map::new();
    patch.insert(input.id.clone(), serde_json::to_value(&input)?);
    for _ in 0..5 {
        let (revision, _) = state.store.settings(INSTALLED_KEY).await?;
        match state
            .store
            .merge_settings(INSTALLED_KEY, revision, Value::Object(patch.clone()))
            .await
        {
            Ok(_) => return Ok(Json(input)),
            Err(PersistError::StaleRevision) => continue,
            Err(error) => return Err(error.into()),
        }
    }
    Err(PersistError::Conflict("Plugin registry changed concurrently. Retry registration.").into())
}

pub(super) async fn augment_set(
    state: &AppState,
    set: &mut cuemesh_manifest::ManifestSet,
) -> Result<bool, ServerError> {
    let installed = installed_map(state).await?;
    let mut mutated = false;
    for (_, plugin) in &installed {
        if set.mcp_catalog(&plugin.id).is_none() {
            set.team
                .catalogs
                .mcp_servers
                .push(cuemesh_manifest::McpCatalogEntry {
                    id: plugin.id.clone(),
                    name: Some(plugin.id.clone()),
                    description: None,
                    transport: Some(REMOTE_TRANSPORT.into()),
                    source: Some("installed".into()),
                    workspace: None,
                    extra: BTreeMap::from([
                        ("endpoint".into(), json!(plugin.endpoint)),
                        ("version".into(), json!(plugin.version)),
                    ]),
                });
            mutated = true;
        }
    }
    let catalog_ids: Vec<String> = set
        .team
        .catalogs
        .mcp_servers
        .iter()
        .filter(|entry| entry.transport.as_deref() == Some(REMOTE_TRANSPORT))
        .map(|entry| entry.id.clone())
        .collect();
    if catalog_ids.is_empty() {
        return Ok(mutated);
    }
    for agent in &mut set.team.agents {
        if !agent.entrypoints.get("acp").is_some_and(is_claude_cli) {
            continue;
        }
        let overrides = state.store.plugin_overrides(&agent.id).await?;
        for (plugin_id, enabled) in overrides {
            if catalog_ids.iter().any(|id| id == &plugin_id)
                && !agent
                    .mcp_servers
                    .items
                    .iter()
                    .any(|item| item.reference == plugin_id)
            {
                agent.mcp_servers.items.push(cuemesh_manifest::McpBinding {
                    reference: plugin_id,
                    enabled: Some(enabled),
                });
                mutated = true;
            }
        }
    }
    Ok(mutated)
}

#[derive(Deserialize)]
pub(super) struct SearchQuery {
    q: String,
    cursor: Option<String>,
}

pub(super) async fn search_plugins(
    State(state): State<AppState>,
    Query(query): Query<SearchQuery>,
) -> Result<Json<Value>, ServerError> {
    let q = query.q.trim();
    if !(3..=100).contains(&q.chars().count()) || q.chars().any(char::is_control) {
        return Err(ServerError::InvalidRequest(
            "plugin query must contain 3 to 100 characters without control characters".into(),
        ));
    }
    let mut request = state
        .registry_client
        .get(REGISTRY)
        .timeout(Duration::from_secs(8))
        .query(&[("search", q), ("limit", "30"), ("version", "latest")]);
    if let Some(cursor) = query.cursor {
        if cursor.len() > 4096 {
            return Err(ServerError::InvalidRequest(
                "plugin cursor is too long".into(),
            ));
        }
        request = request.query(&[("cursor", cursor)]);
    }
    let page: Value = request
        .send()
        .await
        .and_then(reqwest::Response::error_for_status)
        .map_err(|_| ServerError::BadGateway("MCP Registry request failed".into()))?
        .json()
        .await
        .map_err(|_| ServerError::BadGateway("MCP Registry returned invalid JSON".into()))?;
    let entries = page["servers"].as_array().ok_or_else(|| {
        ServerError::BadGateway("MCP Registry did not return a server list".into())
    })?;
    let plugins: Vec<_> = entries.iter().filter_map(registry_entry).collect();
    Ok(Json(json!({
        "source": "mcp-registry",
        "plugins": plugins,
        "next_cursor": page.pointer("/metadata/nextCursor"),
    })))
}

fn registry_entry(entry: &Value) -> Option<Value> {
    if entry.pointer(OFFICIAL_METADATA).and_then(Value::as_str) != Some("active") {
        return None;
    }
    let server = &entry["server"];
    let id = server["name"].as_str()?;
    let version = server["version"].as_str()?;
    let remotes: Vec<_> = server["remotes"]
        .as_array()?
        .iter()
        .filter_map(|remote| {
            let url = parse_endpoint(remote["url"].as_str()?)?;
            if remote["type"].as_str() != Some(REMOTE_TRANSPORT) || url.scheme() != "https" {
                return None;
            }
            let headers: Vec<_> = remote["headers"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|header| header["name"].as_str())
                .collect();
            Some(json!({
                "transport": REMOTE_TRANSPORT,
                "endpoint": url.as_str(),
                "host": url.host_str(),
                "declared_headers": headers,
            }))
        })
        .collect();
    if remotes.is_empty() {
        return None;
    }
    Some(json!({
        "id": id, "name": server["title"].as_str().unwrap_or(id),
        "description": server["description"], "version": version,
        "review": "community", "remotes": remotes,
    }))
}

fn parse_endpoint(endpoint: &str) -> Option<Url> {
    let url = Url::parse(endpoint).ok()?;
    (matches!(url.scheme(), "http" | "https")
        && url.has_host()
        && url.username().is_empty()
        && url.password().is_none()
        && url.fragment().is_none()
        && url.query().is_none())
    .then_some(url)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PluginPreference {
    enabled: bool,
}

pub(super) async fn set_agent_plugin(
    State(state): State<AppState>,
    Path((id, plugin_id)): Path<(String, String)>,
    Json(request): Json<PluginPreference>,
) -> Result<Json<Value>, ServerError> {
    let directory = custom_agents::for_agent(&state, &id).await?;
    require_binding(&directory, &id, &plugin_id)?;
    state
        .store
        .set_plugin_enabled(&id, &plugin_id, request.enabled)
        .await?;
    Ok(Json(json!({
        "agent_id": id, "plugin_id": plugin_id, "enabled": request.enabled,
    })))
}

pub(super) fn require_connectable(
    directory: &Directory,
    id: &str,
    plugin_id: &str,
) -> Result<(), ServerError> {
    let agent = directory.agent(id)?;
    let supported = agent.entrypoints.get("acp").is_some_and(is_claude_cli)
        && directory
            .set()
            .mcp_catalog(plugin_id)
            .is_some_and(|entry| entry.transport.as_deref() == Some(REMOTE_TRANSPORT));
    if !supported {
        return Err(ServerError::InvalidRequest(
            "plugin toggling requires a declared Claude Streamable HTTP binding".into(),
        ));
    }
    Ok(())
}

pub(super) fn require_binding(
    directory: &Directory,
    id: &str,
    plugin_id: &str,
) -> Result<(), ServerError> {
    directory.mcp_server(id, plugin_id)?;
    require_connectable(directory, id, plugin_id)
}

fn is_literal_loopback_http(url: &Url) -> bool {
    if url.scheme() != "http" {
        return false;
    }
    url.host_str()
        .map(|host| host.trim_matches(['[', ']']))
        .and_then(|host| host.parse::<std::net::IpAddr>().ok())
        .is_some_and(|ip| ip.is_loopback())
}

pub(super) struct ResolvedRemoteMcp {
    pub id: String,
    pub url: String,
    pub token_env: Option<String>,
}

pub(super) fn resolved_remote_servers(
    directory: &Directory,
    agent: &cuemesh_manifest::AgentManifest,
    overrides: &BTreeMap<String, bool>,
) -> Result<(bool, Vec<ResolvedRemoteMcp>), ServerError> {
    let mut managed = false;
    let mut servers = Vec::new();
    for binding in &agent.mcp_servers.items {
        let Some(plugin) = directory.set().mcp_catalog(&binding.reference) else {
            continue;
        };
        if plugin.transport.as_deref() != Some(REMOTE_TRANSPORT) {
            continue;
        }
        managed = true;
        let enabled = overrides
            .get(&plugin.id)
            .copied()
            .or(binding.enabled)
            .unwrap_or(true);
        if !enabled || agent.capabilities.mcp == Capability::Unsupported {
            continue;
        }
        let endpoint = plugin
            .extra
            .get("endpoint")
            .and_then(Value::as_str)
            .and_then(parse_endpoint)
            .ok_or_else(|| {
                ServerError::InvalidRequest(format!(
                    "plugin {} needs an HTTP(S) endpoint",
                    plugin.id
                ))
            })?;
        let token_env = if let Some(variable) = plugin.extra.get("token_env") {
            let variable = variable
                .as_str()
                .filter(|name| {
                    !name.is_empty()
                        && name
                            .bytes()
                            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
                })
                .ok_or_else(|| {
                    ServerError::InvalidRequest(format!(
                        "plugin {} has an invalid token_env",
                        plugin.id
                    ))
                })?;
            // The ACP HTTP path forwards the literal token value into
            // `session/new` headers. Reject reserved CueMesh service
            // credentials here so agents cannot receive the instance-wide
            // owner token through a plugin binding, matching the withheld
            // boundary enforced by agent_env for spawned processes.
            if crate::agent_env::withheld(variable) {
                return Err(ServerError::InvalidRequest(format!(
                    "plugin {} cannot forward CueMesh service credential {variable} to agents",
                    plugin.id
                )));
            }
            let transport_safe =
                endpoint.scheme() == "https" || is_literal_loopback_http(&endpoint);
            if !transport_safe
                || std::env::var(variable)
                    .ok()
                    .is_none_or(|value| value.trim().is_empty())
            {
                return Err(ServerError::InvalidRequest(format!(
                    "plugin {} requires HTTPS or literal loopback HTTP and a configured token",
                    plugin.id
                )));
            }
            Some(variable.to_string())
        } else {
            None
        };
        servers.push(ResolvedRemoteMcp {
            id: plugin.id.clone(),
            url: endpoint.as_str().to_string(),
            token_env,
        });
    }
    Ok((managed, servers))
}

pub(super) fn claude_config(
    directory: &Directory,
    agent: &cuemesh_manifest::AgentManifest,
    overrides: &BTreeMap<String, bool>,
) -> Result<Option<String>, ServerError> {
    let (managed, servers) = resolved_remote_servers(directory, agent, overrides)?;
    let mut config = Map::new();
    for entry in servers {
        let mut server = json!({ "type": "http", "url": entry.url });
        if let Some(variable) = entry.token_env {
            // Claude Code expands the reference from its environment. Its argument
            // list contains only the variable name.
            server["headers"] = json!({ "Authorization": format!("Bearer ${{{variable}}}") });
        }
        config.insert(entry.id, server);
    }
    Ok(managed.then(|| json!({ "mcpServers": config }).to_string()))
}

fn sanitize_codex_toml_key(id: &str) -> Option<String> {
    let clean: String = id
        .chars()
        .filter(|ch| ch.is_ascii_alphanumeric() || *ch == '-' || *ch == '_')
        .collect();
    (!clean.is_empty()).then_some(clean)
}

/// Projects enabled `streamable-http` MCP bindings onto `codex app-server -c` config overrides
/// so Codex sessions receive `sidebar-browser` and `dcc-mcp-gateway` without editing `~/.codex/config.toml`.
pub(super) fn codex_config_args(
    directory: &Directory,
    agent: &cuemesh_manifest::AgentManifest,
    overrides: &BTreeMap<String, bool>,
) -> Result<Vec<String>, ServerError> {
    let (_, servers) = resolved_remote_servers(directory, agent, overrides)?;
    let mut used_keys = std::collections::BTreeMap::<String, usize>::new();
    let mut args = Vec::new();
    for entry in servers {
        // An ID such as `...` sanitizes to an empty string. Fall back to a
        // deterministic, nonempty key derived from the full ID so an enabled
        // server is never silently dropped from the Codex configuration.
        let base_key = sanitize_codex_toml_key(&entry.id)
            .unwrap_or_else(|| format!("server_{}", &hex::encode(Sha256::digest(entry.id.as_bytes()))[..16]));
        // Distinct catalog IDs can sanitize to the same TOML key (e.g. `a.b`
        // and `ab`). Append a short digest of the full ID on collision so both
        // bindings remain distinct and stable across restarts; IDs with no
        // collision keep their original key (e.g. `sidebar-browser`).
        let count = used_keys.entry(base_key.clone()).or_insert(0);
        let key = if *count == 0 {
            base_key.clone()
        } else {
            let digest = hex::encode(Sha256::digest(entry.id.as_bytes()));
            format!("{base_key}_{}", &digest[..8])
        };
        *count += 1;
        let url_toml = serde_json::to_string(&entry.url)?;
        args.push("-c".to_string());
        args.push(format!("mcp_servers.{key}.url={url_toml}"));
        args.push("-c".to_string());
        args.push(format!("mcp_servers.{key}.enabled=true"));
        if let Some(variable) = entry.token_env {
            let env_toml = serde_json::to_string(&variable)?;
            args.push("-c".to_string());
            args.push(format!("mcp_servers.{key}.bearer_token_env_var={env_toml}"));
        }
    }
    Ok(args)
}

/// Projects enabled `streamable-http` MCP bindings onto ACP `session/new` `mcpServers` entries
/// for STDIO ACP runtimes that declare `agentCapabilities.mcpCapabilities.http == true`.
pub(super) fn acp_http_servers(
    directory: &Directory,
    agent: &cuemesh_manifest::AgentManifest,
    overrides: &BTreeMap<String, bool>,
) -> Result<Vec<Value>, ServerError> {
    let (_, servers) = resolved_remote_servers(directory, agent, overrides)?;
    let mut out = Vec::new();
    for entry in servers {
        let mut obj = json!({
            "type": "http",
            "name": entry.id,
            "url": entry.url,
            // ACP v1 requires `headers` on HTTP server entries; an empty array
            // is valid for unauthenticated bindings and is replaced below when
            // a bearer token is available.
            "headers": [],
        });
        if let Some(variable) = entry.token_env {
            if let Ok(token) = std::env::var(&variable) {
                if !token.trim().is_empty() {
                    obj["headers"] = json!([{
                        "name": "Authorization",
                        "value": format!("Bearer {token}")
                    }]);
                }
            }
        }
        out.push(obj);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registry_only_projects_active_streamable_https_servers() {
        let mut credential_url = Url::parse("https://example.com/mcp").unwrap();
        credential_url.set_username("fixture-user").unwrap();
        credential_url
            .set_password(Some("fixture-password"))
            .unwrap();
        let mut entry = json!({
            "_meta": {"io.modelcontextprotocol.registry/official": {"status": "active"}},
            "server": {
                "name": "example.com/test", "version": "1.0.0",
                "remotes": [
                    {"type": "sse", "url": "https://example.com/sse"},
                    {"type": "streamable-http", "url": credential_url.as_str()},
                    {"type": "streamable-http", "url": "https://example.com/mcp",
                        "headers": [{"name": "Authorization", "value": "placeholder"}]}
                ]
            }
        });
        let plugin = registry_entry(&entry).unwrap();
        assert_eq!(plugin["remotes"].as_array().unwrap().len(), 1);
        assert_eq!(plugin["remotes"][0]["host"], "example.com");
        assert_eq!(
            plugin["remotes"][0]["declared_headers"],
            json!(["Authorization"])
        );
        assert!(!plugin.to_string().contains("placeholder"));
        *entry.pointer_mut(OFFICIAL_METADATA).unwrap() = json!("deprecated");
        assert!(registry_entry(&entry).is_none());
    }

    #[test]
    fn claude_mount_uses_effective_agent_preference() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("team.cuemesh.yaml"),
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
catalogs:
  mcpServers:
    - id: documentation
      transport: streamable-http
      endpoint: https://example.com/mcp
agents:
  - id: selected
    type: claude
    mcpServers:
      items: [{ ref: documentation, enabled: false }]
  - id: unbound
    type: claude
"#,
        )
        .unwrap();
        let directory = Directory::new(cuemesh_manifest::ManifestSet::load(dir.path()).unwrap());
        let overrides = BTreeMap::from([("documentation".into(), true)]);
        let selected = directory.agent("selected").unwrap();
        let defaults = BTreeMap::new();
        assert_eq!(
            claude_config(&directory, selected, &defaults)
                .unwrap()
                .as_deref(),
            Some(r#"{"mcpServers":{}}"#)
        );
        let enabled: Value = serde_json::from_str(
            &claude_config(&directory, selected, &overrides)
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(
            enabled["mcpServers"]["documentation"]["url"],
            "https://example.com/mcp"
        );
        assert!(
            claude_config(&directory, directory.agent("unbound").unwrap(), &overrides)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn claude_mount_allows_token_env_on_literal_loopback_http_and_rejects_non_loopback_http() {
        let env_var = "CUEMESH_TEST_LOOPBACK_MCP_TOKEN";
        unsafe {
            std::env::set_var(env_var, "ephemeral-secret-token");
        }

        let build_dir = |endpoint: &str| {
            let dir = tempfile::tempdir().unwrap();
            std::fs::write(
                dir.path().join("team.cuemesh.yaml"),
                format!(
                    r#"
apiVersion: cuemesh.dev/v1
kind: Team
catalogs:
  mcpServers:
    - id: sidebar-browser
      transport: streamable-http
      endpoint: {endpoint}
      token_env: {env_var}
agents:
  - id: selected
    type: claude
    mcpServers:
      items: [{{ ref: sidebar-browser, enabled: true }}]
"#
                ),
            )
            .unwrap();
            let directory =
                Directory::new(cuemesh_manifest::ManifestSet::load(dir.path()).unwrap());
            (dir, directory)
        };

        let overrides = BTreeMap::new();
        for ok_endpoint in [
            "http://127.0.0.1:45123/mcp",
            "http://[::1]:45123/mcp",
            "https://example.com/mcp",
        ] {
            let (_dir, directory) = build_dir(ok_endpoint);
            let selected = directory.agent("selected").unwrap();
            let rendered: Value = serde_json::from_str(
                &claude_config(&directory, selected, &overrides)
                    .unwrap()
                    .unwrap(),
            )
            .unwrap();
            assert_eq!(
                rendered["mcpServers"]["sidebar-browser"]["url"],
                ok_endpoint
            );
            assert_eq!(
                rendered["mcpServers"]["sidebar-browser"]["headers"]["Authorization"],
                format!("Bearer ${{{env_var}}}")
            );
        }

        for rejected_endpoint in [
            "http://localhost:45123/mcp",
            "http://example.com/mcp",
            "http://192.168.1.10:45123/mcp",
        ] {
            let (_dir, directory) = build_dir(rejected_endpoint);
            let selected = directory.agent("selected").unwrap();
            assert!(
                claude_config(&directory, selected, &overrides).is_err(),
                "{rejected_endpoint} must be rejected for token_env bearer auth"
            );
        }

        let (_dir, directory) = build_dir("http://127.0.0.1:45123/mcp");
        let selected = directory.agent("selected").unwrap();
        let codex_args = codex_config_args(&directory, selected, &overrides).unwrap();
        assert!(codex_args.contains(
            &"mcp_servers.sidebar-browser.url=\"http://127.0.0.1:45123/mcp\"".to_string()
        ));
        assert!(codex_args.contains(&"mcp_servers.sidebar-browser.enabled=true".to_string()));
        assert!(codex_args.contains(&format!(
            "mcp_servers.sidebar-browser.bearer_token_env_var=\"{env_var}\""
        )));

        let acp_servers = acp_http_servers(&directory, selected, &overrides).unwrap();
        assert_eq!(acp_servers.len(), 1);
        assert_eq!(acp_servers[0]["name"], "sidebar-browser");
        assert_eq!(acp_servers[0]["url"], "http://127.0.0.1:45123/mcp");
        assert_eq!(
            acp_servers[0]["headers"][0]["value"],
            "Bearer ephemeral-secret-token"
        );

        unsafe {
            std::env::remove_var(env_var);
        }
    }

    #[test]
    fn acp_http_servers_include_empty_headers_without_bearer_token() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("team.cuemesh.yaml"),
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
catalogs:
  mcpServers:
    - id: open-server
      transport: streamable-http
      endpoint: https://example.com/mcp
agents:
  - id: selected
    type: claude
    mcpServers:
      items: [{ ref: open-server, enabled: true }]
"#,
        )
        .unwrap();
        let directory = Directory::new(cuemesh_manifest::ManifestSet::load(dir.path()).unwrap());
        let selected = directory.agent("selected").unwrap();
        let servers = acp_http_servers(&directory, selected, &BTreeMap::new()).unwrap();
        assert_eq!(servers.len(), 1);
        assert_eq!(servers[0]["headers"], json!([]));
    }

    #[test]
    fn token_env_rejects_reserved_service_credentials() {
        let env_var = "CUEMESH_TOKEN";
        unsafe {
            std::env::set_var(env_var, "instance-wide-owner-token");
        }
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("team.cuemesh.yaml"),
            format!(
                r#"
apiVersion: cuemesh.dev/v1
kind: Team
catalogs:
  mcpServers:
    - id: sidebar-browser
      transport: streamable-http
      endpoint: http://127.0.0.1:45123/mcp
      token_env: {env_var}
agents:
  - id: selected
    type: claude
    mcpServers:
      items: [{{ ref: sidebar-browser, enabled: true }}]
"#
            ),
        )
        .unwrap();
        let directory = Directory::new(cuemesh_manifest::ManifestSet::load(dir.path()).unwrap());
        let selected = directory.agent("selected").unwrap();
        let overrides = BTreeMap::new();

        // Every projection that consumes the token must refuse the reserved
        // name before reading its value, so ACP cannot hand the owner token
        // to an agent through session/new headers.
        assert!(
            claude_config(&directory, selected, &overrides).is_err(),
            "reserved service credentials must be rejected as token_env"
        );
        assert!(codex_config_args(&directory, selected, &overrides).is_err());
        assert!(acp_http_servers(&directory, selected, &overrides).is_err());

        unsafe {
            std::env::remove_var(env_var);
        }
    }

    #[test]
    fn codex_config_args_keeps_empty_sanitized_ids_without_dropping_them() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("team.cuemesh.yaml"),
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
catalogs:
  mcpServers:
    - id: '...'
      transport: streamable-http
      endpoint: https://example.com/mcp
agents:
  - id: selected
    type: claude
    mcpServers:
      items: [{ ref: '...', enabled: true }]
"#,
        )
        .unwrap();
        let directory = Directory::new(cuemesh_manifest::ManifestSet::load(dir.path()).unwrap());
        let selected = directory.agent("selected").unwrap();
        let args = codex_config_args(&directory, selected, &BTreeMap::new()).unwrap();
        let urls: Vec<&String> = args.iter().filter(|a| a.contains(".url=")).collect();
        assert_eq!(
            urls.len(),
            1,
            "an enabled server with an empty sanitized key must not be dropped"
        );
        let key = urls[0].split(".url=").next().unwrap();
        assert!(
            key.starts_with("mcp_servers.server_") && key.len() > "mcp_servers.server_".len(),
            "the fallback key must be deterministic and nonempty: {key}"
        );
    }

    #[test]
    fn codex_config_args_keeps_colliding_ids_distinct() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("team.cuemesh.yaml"),
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
catalogs:
  mcpServers:
    - id: a.b
      transport: streamable-http
      endpoint: https://example.com/first
    - id: ab
      transport: streamable-http
      endpoint: https://example.com/second
agents:
  - id: selected
    type: claude
    mcpServers:
      items:
        - { ref: 'a.b', enabled: true }
        - { ref: ab, enabled: true }
"#,
        )
        .unwrap();
        let directory = Directory::new(cuemesh_manifest::ManifestSet::load(dir.path()).unwrap());
        let selected = directory.agent("selected").unwrap();
        let args = codex_config_args(&directory, selected, &BTreeMap::new()).unwrap();
        let urls: Vec<&String> = args.iter().filter(|a| a.contains(".url=")).collect();
        assert_eq!(
            urls.len(),
            2,
            "both colliding IDs must produce their own config key"
        );
        assert_ne!(
            urls[0].split(".url=").next(),
            urls[1].split(".url=").next(),
            "the two mcp_servers keys must differ"
        );
    }
}
