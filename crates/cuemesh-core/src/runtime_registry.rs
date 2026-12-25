//! Generic, open-source-clean Custom Runtime Registry schema.
//!
//! Enables users and studios to register private local clients, internal model
//! gateways, self-hosted trackers, and external MCP servers strictly inside
//! `$CUEMESH_HOME/runtimes/*.yaml` without ever hardcoding proprietary products
//! or credentials into the public CueMesh codebase.

use cuemesh_manifest::{AgentManifest, AgentType, Capabilities, Capability, Entrypoint};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeMap;

/// Open protocol connector families supported by the local runtime registry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum CustomRuntimeKind {
    /// Any Codex-based desktop/local engine exposing `codex app-server` + dynamic `config.toml`.
    CodexAppServer,
    /// Any local CLI or Agent Client Protocol (ACP) host.
    AcpCli,
    /// Any OpenAI Chat/Responses, Anthropic, or Gemini-compatible HTTP model gateway.
    ModelApi,
    /// Any external Streamable HTTP or stdio MCP server.
    McpRemote,
    /// Any software or CG production WorkTracker (Multica, Kitsu, AYON, dcc-mcp-fpt, fpt-cli, ftrack, Linear, Jira, generic).
    WorkTracker,
    /// Any Agent-to-Agent (A2A) peer endpoint.
    A2aPeer,
}

impl CustomRuntimeKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::CodexAppServer => "codex-app-server",
            Self::AcpCli => "acp-cli",
            Self::ModelApi => "model-api",
            Self::McpRemote => "mcp-remote",
            Self::WorkTracker => "work-tracker",
            Self::A2aPeer => "a2a-peer",
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeDirection {
    /// CueMesh invokes this external runtime.
    Outbound,
    /// External runtime invokes CueMesh over MCP/A2A.
    Inbound,
    /// Full two-way integration with anti-recursion CallLineage propagation.
    #[default]
    Bidirectional,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeHealthStatus {
    Online,
    Degraded,
    Offline,
    #[default]
    Unknown,
}

/// Optional desktop UI fallback hint for creative/media apps whose UI exposes
/// actions not yet covered by typed MCP/CLI endpoints.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CuaFallbackHint {
    pub app_exe: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title_hint: Option<String>,
}

/// Authentication / token reuse strategy for a custom runtime.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeAuthMode {
    /// Inherit the local CLI/desktop app's existing logged-in subscription or OAuth session.
    #[default]
    InheritSession,
    /// Reuse a local OAuth profile managed by the runtime binary.
    OauthLocal,
    /// Resolve an indirect credential reference (`env:VAR`, `secret:NAME`, `keychain:NAME`).
    SecretRef,
    /// Unauthenticated local endpoint (e.g. local Ollama / self-hosted LAN engine).
    None,
}

impl RuntimeAuthMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::InheritSession => "inherit_session",
            Self::OauthLocal => "oauth_local",
            Self::SecretRef => "secret_ref",
            Self::None => "none",
        }
    }
}

/// Known WorkTracker driver identifiers (extensible via `Generic` / `McpBridge`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum WorkTrackerDriver {
    Local,
    Multica,
    Kitsu,
    Ayon,
    DccMcpFpt,
    FptCli,
    Ftrack,
    Linear,
    Jira,
    Tapd,
    Github,
    McpBridge,
    Generic,
}

/// Live health probe receipt persisted/cached for UI docks and router fallback.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RuntimeHealthSnapshot {
    pub status: RuntimeHealthStatus,
    pub checked_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latency_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detected_endpoint: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub detected_models: Vec<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub details: BTreeMap<String, Value>,
}

/// Declarative custom runtime entry stored at `$CUEMESH_HOME/runtimes/<id>.yaml`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CustomRuntimeSpec {
    pub id: String,
    pub name: String,
    pub kind: CustomRuntimeKind,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default)]
    pub direction: RuntimeDirection,
    /// How this runtime authenticates (defaults to inheriting the local CLI/app login subscription).
    #[serde(default)]
    pub auth_mode: RuntimeAuthMode,
    /// Human-readable subscription or token pool label shown in the main chat switcher.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subscription_label: Option<String>,
    /// Allow selecting this runtime directly in the main chat switcher (like Claude Code / Codex).
    #[serde(default = "default_true")]
    pub chat_enabled: bool,
    /// Allow the Super Agent to dispatch subagent/delegate tasks to this runtime.
    #[serde(default = "default_true")]
    pub delegate_enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub capability_tags: Vec<String>,
    /// Optional cap on concurrent scheduler runs for this custom runtime.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_concurrent_runs: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cua_fallback: Option<CuaFallbackHint>,
    /// Protocol-specific configuration object. Must reference credentials via
    /// `secret_ref` (`env:VAR` or `secret:<name>`), never inline plaintext keys.
    #[serde(default = "default_object")]
    pub config: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<String>,
}

fn default_true() -> bool {
    true
}

fn default_object() -> Value {
    json!({})
}

/// Validates a custom runtime identifier (safe filename & URL path segment).
pub fn is_valid_runtime_id(id: &str) -> bool {
    let bytes = id.as_bytes();
    (2..=64).contains(&bytes.len())
        && bytes[0].is_ascii_alphanumeric()
        && bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'-' | b'_'))
}

/// Check that a credential reference uses an indirect reference (`env:VAR`,
/// `secret:NAME`, or `keychain:NAME`) rather than an inline plaintext token.
pub fn is_indirect_secret_ref(value: &str) -> bool {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return true;
    }
    for prefix in ["env:", "secret:", "keychain:", "dpapi:"] {
        if let Some(rest) = trimmed.strip_prefix(prefix) {
            return !rest.trim().is_empty()
                && rest.len() <= 128
                && rest
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'));
        }
    }
    // Also allow pure uppercase environment variable identifiers (e.g. `DEEPSEEK_API_KEY`).
    trimmed.len() <= 96
        && trimmed
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
        && trimmed
            .bytes()
            .next()
            .is_some_and(|b| b.is_ascii_uppercase())
}

fn is_sensitive_header_name(name: &str) -> bool {
    matches!(
        name.trim().to_ascii_lowercase().as_str(),
        "authorization"
            | "proxy-authorization"
            | "x-api-key"
            | "api-key"
            | "apikey"
            | "x-auth-token"
            | "x-access-token"
            | "x-cuemesh-token"
            | "cookie"
            | "set-cookie"
    )
}

fn is_indirect_header_value(value: &str) -> bool {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return true;
    }
    if trimmed.starts_with('<') && trimmed.ends_with('>') {
        return true;
    }
    if trimmed.starts_with("${") && trimmed.ends_with('}') && trimmed.len() > 3 {
        let inner = &trimmed[2..trimmed.len() - 1];
        return is_indirect_secret_ref(inner);
    }
    if is_indirect_secret_ref(trimmed) {
        return true;
    }
    // Allow scheme-prefixed indirect references such as `Bearer env:MY_TOKEN`
    // or `Bearer ${MY_TOKEN}` or `Bearer <MY_TOKEN>`.
    if let Some((_, rest)) = trimmed.split_once(char::is_whitespace) {
        let rest = rest.trim();
        if (rest.starts_with('<') && rest.ends_with('>'))
            || (rest.starts_with("${")
                && rest.ends_with('}')
                && rest.len() > 3
                && is_indirect_secret_ref(&rest[2..rest.len() - 1]))
            || ["env:", "secret:", "keychain:", "dpapi:"]
                .iter()
                .any(|p| rest.starts_with(p))
                && is_indirect_secret_ref(rest)
        {
            return true;
        }
    }
    false
}

fn url_contains_userinfo(raw: &str) -> bool {
    let trimmed = raw.trim();
    for scheme in ["http://", "https://", "ws://", "wss://"] {
        if let Some(after_scheme) = trimmed
            .get(..scheme.len())
            .filter(|s| s.eq_ignore_ascii_case(scheme))
            .map(|_| &trimmed[scheme.len()..])
        {
            let authority = after_scheme.split(['/', '?', '#']).next().unwrap_or("");
            if authority.contains('@') {
                return true;
            }
        }
    }
    false
}

fn reject_inline_secrets(value: &Value, path: &str) -> Result<(), String> {
    match value {
        Value::Object(map) => {
            for (k, v) in map {
                let k_low = k.to_ascii_lowercase();
                let next_path = if path.is_empty() {
                    k.clone()
                } else {
                    format!("{path}.{k}")
                };
                if matches!(
                    k_low.as_str(),
                    "api_key"
                        | "apikey"
                        | "token"
                        | "access_token"
                        | "bearer_token"
                        | "password"
                        | "secret"
                        | "script_key"
                        | "private_key"
                ) {
                    return Err(format!(
                        "plaintext credential field '{next_path}' is forbidden; use 'secret_ref' (e.g. 'env:MY_TOKEN' or 'secret:my-token')"
                    ));
                }
                if k_low == "headers" {
                    if let Some(hmap) = v.as_object() {
                        for (hk, hv) in hmap {
                            if is_sensitive_header_name(hk) {
                                let allowed = hv
                                    .as_str()
                                    .is_some_and(is_indirect_header_value);
                                if !allowed {
                                    return Err(format!(
                                        "plaintext credential in header '{next_path}.{hk}' is forbidden; use 'secret_ref' or an indirect reference such as 'Bearer env:MY_TOKEN'"
                                    ));
                                }
                            }
                        }
                    }
                } else if is_sensitive_header_name(&k_low) {
                    if let Some(s) = v.as_str() {
                        if !is_indirect_header_value(s) {
                            return Err(format!(
                                "plaintext credential field '{next_path}' is forbidden; use 'secret_ref' or an indirect reference"
                            ));
                        }
                    }
                }
                if matches!(k_low.as_str(), "secret_ref" | "token_env") {
                    if let Some(s) = v.as_str() {
                        if !is_indirect_secret_ref(s) {
                            return Err(format!(
                                "'{next_path}' must be an indirect secret reference ('env:VAR', 'secret:name', or 'ENV_VAR_NAME')"
                            ));
                        }
                    } else if !v.is_null() {
                        return Err(format!("'{next_path}' must be a string"));
                    }
                }
                reject_inline_secrets(v, &next_path)?;
            }
        }
        Value::Array(items) => {
            for (idx, item) in items.iter().enumerate() {
                reject_inline_secrets(item, &format!("{path}[{idx}]"))?;
            }
        }
        Value::String(s) => {
            if url_contains_userinfo(s) {
                return Err(format!(
                    "URL credentials (userinfo) are forbidden in '{path}'; use 'secret_ref' instead"
                ));
            }
        }
        _ => {}
    }
    Ok(())
}

fn non_empty_str<'a>(obj: &'a serde_json::Map<String, Value>, key: &str) -> Option<&'a str> {
    obj.get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

impl CustomRuntimeSpec {
    /// Strict validation ensuring safe IDs, required protocol fields, and zero
    /// plaintext credentials in stored YAML files.
    pub fn validate(&self) -> Result<(), String> {
        if !is_valid_runtime_id(&self.id) {
            return Err(
                "runtime id must be 2..=64 lowercase ASCII alphanumeric/hyphen/underscore chars"
                    .into(),
            );
        }
        if self.name.trim().is_empty() || self.name.len() > 120 {
            return Err("runtime name must be 1..=120 characters".into());
        }
        if self.capability_tags.len() > 32 {
            return Err("capability_tags may contain at most 32 entries".into());
        }
        if self.max_concurrent_runs == Some(0) {
            return Err("max_concurrent_runs must be a positive integer".into());
        }
        let Some(cfg) = self.config.as_object() else {
            return Err("runtime config must be a JSON/YAML object".into());
        };
        reject_inline_secrets(&self.config, "config")?;

        match self.kind {
            CustomRuntimeKind::CodexAppServer => {
                if non_empty_str(cfg, "binary_path").is_none() {
                    return Err("codex-app-server requires config.binary_path".into());
                }
            }
            CustomRuntimeKind::AcpCli => {
                let has_cmd = cfg
                    .get("command")
                    .and_then(Value::as_array)
                    .is_some_and(|a| {
                        !a.is_empty()
                            && a.iter()
                                .all(|v| v.as_str().is_some_and(|s| !s.trim().is_empty()))
                    })
                    || non_empty_str(cfg, "command").is_some();
                if !has_cmd {
                    return Err(
                        "acp-cli requires config.command (non-empty string or string array)".into(),
                    );
                }
            }
            CustomRuntimeKind::ModelApi => {
                let Some(url) = non_empty_str(cfg, "base_url") else {
                    return Err("model-api requires config.base_url".into());
                };
                if !url.starts_with("http://") && !url.starts_with("https://") {
                    return Err(
                        "model-api config.base_url must start with http:// or https://".into(),
                    );
                }
                if non_empty_str(cfg, "model").is_none()
                    && !cfg
                        .get("models")
                        .and_then(Value::as_array)
                        .is_some_and(|a| !a.is_empty())
                {
                    return Err("model-api requires config.model or non-empty config.models".into());
                }
            }
            CustomRuntimeKind::McpRemote => {
                let has_url = non_empty_str(cfg, "url").is_some();
                let has_cmd = cfg
                    .get("command")
                    .and_then(Value::as_array)
                    .is_some_and(|a| !a.is_empty())
                    || non_empty_str(cfg, "command").is_some();
                if !has_url && !has_cmd {
                    return Err(
                        "mcp-remote requires config.url (HTTP) or config.command (stdio)".into(),
                    );
                }
            }
            CustomRuntimeKind::WorkTracker => {
                if non_empty_str(cfg, "driver").is_none() {
                    return Err(
                        "work-tracker requires config.driver (e.g. multica, kitsu, ayon, dcc-mcp-fpt, fpt-cli, ftrack, linear, jira, mcp-bridge)"
                            .into(),
                    );
                }
                let has_secret_ref = non_empty_str(cfg, "secret_ref").is_some()
                    || non_empty_str(cfg, "token_env").is_some();
                if has_secret_ref {
                    for url_key in ["base_url", "url", "gateway_url"] {
                        if let Some(url) = non_empty_str(cfg, url_key) {
                            if url
                                .get(..7)
                                .is_some_and(|p| p.eq_ignore_ascii_case("http://"))
                            {
                                return Err(format!(
                                    "work-tracker config.{url_key} must use https:// when 'secret_ref'/'token_env' is configured (cleartext HTTP with credentials is forbidden)"
                                ));
                            }
                        }
                    }
                }
            }
            CustomRuntimeKind::A2aPeer => {
                let Some(url) =
                    non_empty_str(cfg, "agent_card_url").or_else(|| non_empty_str(cfg, "url"))
                else {
                    return Err("a2a-peer requires config.agent_card_url or config.url".into());
                };
                if !url.starts_with("http://") && !url.starts_with("https://") {
                    return Err("a2a-peer URL must start with http:// or https://".into());
                }
            }
        }
        Ok(())
    }

    /// Produce a redacted shareable template suitable for internal team sharing
    /// (replaces OS user home directories with `<USER_HOME>` and scrubs runtime timestamps).
    pub fn export_redacted(&self) -> Self {
        let mut copy = self.clone();
        copy.created_at = None;
        copy.updated_at = None;
        copy.config = redact_home_paths(&copy.config);
        if let Some(cua) = &mut copy.cua_fallback {
            cua.app_exe = redact_home_str(&cua.app_exe);
        }
        copy
    }

    /// Project an enabled outbound/bidirectional agent runtime into a native
    /// [`AgentManifest`] so CueMesh discovery, chat, and `cuemesh_delegate` can
    /// route to it automatically without restarting the server.
    pub fn to_agent_manifest(&self) -> Option<AgentManifest> {
        if !self.enabled
            || self.direction == RuntimeDirection::Inbound
            || (!self.chat_enabled && !self.delegate_enabled)
        {
            return None;
        }
        let cfg = self.config.as_object()?;
        let mut entrypoints = BTreeMap::new();
        let (agent_type, provider, model, capabilities) = match self.kind {
            CustomRuntimeKind::CodexAppServer => {
                let bin = non_empty_str(cfg, "binary_path")?.to_owned();
                let mut extra = BTreeMap::new();
                extra.insert("protocol".into(), json!("codex-app-server"));
                extra.insert("app_server".into(), json!(true));
                if let Some(home) = non_empty_str(cfg, "codex_home") {
                    extra.insert("codex_home".into(), json!(home));
                    extra.insert("env".into(), json!({ "CODEX_HOME": home }));
                }
                if let Some(cwd) = non_empty_str(cfg, "cwd") {
                    extra.insert("cwd".into(), json!(cwd));
                }
                if cfg
                    .get("watch_config_toml")
                    .and_then(Value::as_bool)
                    .unwrap_or(true)
                {
                    extra.insert("watch_config_toml".into(), json!(true));
                }
                entrypoints.insert(
                    "acp".into(),
                    Entrypoint {
                        command: Some(vec![bin, "app-server".into()]),
                        endpoint: None,
                        extra,
                    },
                );
                let model = non_empty_str(cfg, "default_model").map(str::to_owned);
                (
                    AgentType::Generic,
                    Some("codex-app-server".into()),
                    model,
                    Capabilities {
                        sessions: Capability::Supported,
                        acp: Capability::Supported,
                        ..Default::default()
                    },
                )
            }
            CustomRuntimeKind::AcpCli => {
                let mut cmd: Vec<String> =
                    if let Some(arr) = cfg.get("command").and_then(Value::as_array) {
                        arr.iter()
                            .filter_map(|v| v.as_str().map(str::to_owned))
                            .collect()
                    } else {
                        vec![non_empty_str(cfg, "command")?.to_owned()]
                    };
                if let Some(args) = cfg.get("args").and_then(Value::as_array) {
                    for a in args.iter().filter_map(Value::as_str) {
                        cmd.push(a.to_owned());
                    }
                }
                if cmd.is_empty() {
                    return None;
                }
                let mut extra = BTreeMap::new();
                if let Some(cwd) = non_empty_str(cfg, "cwd") {
                    extra.insert("cwd".into(), json!(cwd));
                }
                entrypoints.insert(
                    "acp".into(),
                    Entrypoint {
                        command: Some(cmd),
                        endpoint: None,
                        extra,
                    },
                );
                (
                    AgentType::Generic,
                    Some("acp-cli".into()),
                    non_empty_str(cfg, "model").map(str::to_owned),
                    Capabilities {
                        sessions: Capability::Supported,
                        acp: Capability::Supported,
                        ..Default::default()
                    },
                )
            }
            CustomRuntimeKind::ModelApi => {
                let base_url = non_empty_str(cfg, "base_url")?.to_owned();
                let protocol = non_empty_str(cfg, "protocol").unwrap_or("chat").to_owned();
                let model = non_empty_str(cfg, "model").map(str::to_owned).or_else(|| {
                    cfg.get("models")
                        .and_then(Value::as_array)
                        .and_then(|a| a.first())
                        .and_then(Value::as_str)
                        .map(str::to_owned)
                });
                let mut extra = BTreeMap::new();
                extra.insert("base_url".into(), json!(base_url));
                extra.insert("protocol".into(), json!(protocol));
                if let Some(m) = &model {
                    extra.insert("model".into(), json!(m));
                }
                if let Some(models) = cfg.get("models").and_then(Value::as_array) {
                    let list: Vec<String> = models
                        .iter()
                        .filter_map(|v| v.as_str().map(str::trim))
                        .filter(|s| !s.is_empty())
                        .map(str::to_owned)
                        .collect();
                    if !list.is_empty() {
                        extra.insert("models".into(), json!(list));
                    }
                }
                if let Some(effort) = non_empty_str(cfg, "effort") {
                    extra.insert("effort".into(), json!(effort));
                }
                if let Some(allow_private) =
                    cfg.get("allow_private_base_url").and_then(Value::as_bool)
                {
                    extra.insert("allow_private_base_url".into(), json!(allow_private));
                }
                if let Some(timeout_ms) = cfg.get("timeout_ms").and_then(Value::as_u64) {
                    extra.insert("timeout_ms".into(), json!(timeout_ms));
                }
                if let Some(proxy) = non_empty_str(cfg, "proxy") {
                    extra.insert("proxy".into(), json!(proxy));
                }
                extra.insert(
                    "stream".into(),
                    json!(cfg.get("stream").and_then(Value::as_bool).unwrap_or(true)),
                );
                if let Some(sec) =
                    non_empty_str(cfg, "secret_ref").or_else(|| non_empty_str(cfg, "token_env"))
                {
                    let env_name = sec.strip_prefix("env:").unwrap_or(sec);
                    extra.insert("token_env".into(), json!(env_name));
                }
                entrypoints.insert(
                    "model".into(),
                    Entrypoint {
                        command: None,
                        endpoint: None,
                        extra,
                    },
                );
                (
                    AgentType::ModelApi,
                    non_empty_str(cfg, "provider")
                        .map(str::to_owned)
                        .or_else(|| Some("custom-model-api".into())),
                    model,
                    Capabilities {
                        sessions: Capability::Supported,
                        ..Default::default()
                    },
                )
            }
            CustomRuntimeKind::McpRemote
            | CustomRuntimeKind::WorkTracker
            | CustomRuntimeKind::A2aPeer => return None,
        };

        let mut tags = self.capability_tags.clone();
        for tag in [
            Some("custom-runtime".to_owned()),
            Some(format!("auth:{}", self.auth_mode.as_str())),
            self.chat_enabled.then(|| "chat-enabled".to_owned()),
            self.delegate_enabled.then(|| "delegate-enabled".to_owned()),
            self.subscription_label
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(|s| format!("sub:{s}")),
        ]
        .into_iter()
        .flatten()
        {
            if !tags.iter().any(|t| t == &tag) {
                tags.push(tag);
            }
        }
        Some(AgentManifest {
            id: self.id.clone(),
            agent_type,
            enabled: Some(self.enabled),
            name: Some(self.name.clone()),
            avatar: None,
            provider,
            model,
            description: self.description.clone(),
            instructions: non_empty_str(cfg, "instructions").map(str::to_owned),
            role: self.role.clone(),
            max_concurrent_runs: self.max_concurrent_runs,
            tags,
            entrypoints,
            skills: Default::default(),
            mcp_servers: Default::default(),
            capabilities,
        })
    }
}

fn redact_url_userinfo(raw: &str) -> String {
    for scheme in ["http://", "https://", "ws://", "wss://"] {
        if raw
            .get(..scheme.len())
            .is_some_and(|s| s.eq_ignore_ascii_case(scheme))
        {
            let rest = &raw[scheme.len()..];
            let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
            let authority = &rest[..authority_end];
            if let Some(at_idx) = authority.rfind('@') {
                return format!(
                    "{}<REDACTED>@{}",
                    &raw[..scheme.len()],
                    &rest[at_idx + 1..]
                );
            }
        }
    }
    raw.to_owned()
}

fn redact_home_paths(value: &Value) -> Value {
    match value {
        Value::String(s) => Value::String(redact_url_userinfo(&redact_home_str(s))),
        Value::Array(items) => Value::Array(items.iter().map(redact_home_paths).collect()),
        Value::Object(map) => Value::Object(
            map.iter()
                .map(|(k, v)| {
                    if k.eq_ignore_ascii_case("headers") {
                        if let Some(hmap) = v.as_object() {
                            let scrubbed: serde_json::Map<String, Value> = hmap
                                .iter()
                                .map(|(hk, hv)| {
                                    if is_sensitive_header_name(hk) {
                                        let keep = hv
                                            .as_str()
                                            .is_some_and(is_indirect_header_value);
                                        if keep {
                                            (hk.clone(), redact_home_paths(hv))
                                        } else {
                                            (hk.clone(), Value::String("<REDACTED>".into()))
                                        }
                                    } else {
                                        (hk.clone(), redact_home_paths(hv))
                                    }
                                })
                                .collect();
                            return (k.clone(), Value::Object(scrubbed));
                        }
                    } else if is_sensitive_header_name(k)
                        && !v.as_str().is_some_and(is_indirect_header_value)
                    {
                        return (k.clone(), Value::String("<REDACTED>".into()));
                    }
                    (k.clone(), redact_home_paths(v))
                })
                .collect(),
        ),
        other => other.clone(),
    }
}

fn redact_home_str(raw: &str) -> String {
    // Redact `C:\Users\<user>\...`, `/Users/<user>/...`, `/home/<user>/...`.
    for (prefix, sep) in [
        ("C:\\Users\\", '\\'),
        ("c:\\Users\\", '\\'),
        ("/Users/", '/'),
        ("/home/", '/'),
    ] {
        if let Some(rest) = raw.strip_prefix(prefix) {
            if let Some(pos) = rest.find(sep) {
                return format!("<USER_HOME>{}", &rest[pos..]);
            }
            return "<USER_HOME>".into();
        }
    }
    raw.to_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_inline_plaintext_credentials_and_accepts_indirect_secret_refs() {
        let bad = CustomRuntimeSpec {
            id: "internal-gw".into(),
            name: "Internal Gateway".into(),
            kind: CustomRuntimeKind::ModelApi,
            enabled: true,
            direction: RuntimeDirection::Outbound,
            auth_mode: RuntimeAuthMode::SecretRef,
            subscription_label: Some("Internal Token Pool".into()),
            chat_enabled: true,
            delegate_enabled: true,
            description: None,
            role: None,
            capability_tags: vec![],
            max_concurrent_runs: None,
            cua_fallback: None,
            config: json!({
                "base_url": "https://api.example.internal/v1",
                "model": "fast-1",
                "api_key": "sk-plaintext-should-fail"
            }),
            created_at: None,
            updated_at: None,
        };
        assert!(bad.validate().is_err());

        let good = CustomRuntimeSpec {
            config: json!({
                "base_url": "https://api.example.internal/v1",
                "model": "fast-1",
                "secret_ref": "env:INTERNAL_API_KEY"
            }),
            ..bad
        };
        assert!(good.validate().is_ok());
        let manifest = good.to_agent_manifest().expect("projects to AgentManifest");
        assert_eq!(manifest.id, "internal-gw");
        assert_eq!(manifest.agent_type, AgentType::ModelApi);
        let parsed_model = manifest.entrypoints["model"]
            .as_model_entrypoint()
            .expect("model entrypoint parses cleanly");
        assert_eq!(parsed_model.token_env.as_deref(), Some("INTERNAL_API_KEY"));
        assert_eq!(parsed_model.model.as_deref(), Some("fast-1"));
    }

    #[test]
    fn codex_app_server_projects_and_redacts_user_home_on_export() {
        let spec = CustomRuntimeSpec {
            id: "local-codex-engine".into(),
            name: "Local Codex Engine".into(),
            kind: CustomRuntimeKind::CodexAppServer,
            enabled: true,
            direction: RuntimeDirection::Bidirectional,
            auth_mode: RuntimeAuthMode::InheritSession,
            subscription_label: Some("Local Codex Subscription".into()),
            chat_enabled: true,
            delegate_enabled: true,
            description: Some("Private desktop Codex engine".into()),
            role: Some("vision-and-code".into()),
            capability_tags: vec!["coding".into(), "vision".into()],
            max_concurrent_runs: None,
            cua_fallback: Some(CuaFallbackHint {
                app_exe: r"C:\Users\alice\AppData\Local\Programs\Demo\Demo.exe".into(),
                title_hint: Some("Demo".into()),
            }),
            config: json!({
                "binary_path": r"C:\Users\alice\apps\codex.exe",
                "codex_home": r"C:\Users\alice\.custom-engine\engine",
                "default_model": "gpt-6.1-terra",
                "watch_config_toml": true
            }),
            created_at: Some("2026-12-16T00:00:00Z".into()),
            updated_at: Some("2026-12-16T00:00:00Z".into()),
        };
        assert!(spec.validate().is_ok());
        let manifest = spec.to_agent_manifest().expect("codex projects");
        assert_eq!(manifest.model.as_deref(), Some("gpt-6.1-terra"));
        assert_eq!(
            manifest.entrypoints["acp"].extra["protocol"],
            json!("codex-app-server")
        );
        assert_eq!(
            manifest.entrypoints["acp"].extra["env"]["CODEX_HOME"],
            json!(r"C:\Users\alice\.custom-engine\engine")
        );
        assert_eq!(
            manifest.entrypoints["acp"].extra["codex_home"],
            json!(r"C:\Users\alice\.custom-engine\engine")
        );

        assert!(manifest.tags.iter().any(|t| t == "auth:inherit_session"));
        assert!(manifest.tags.iter().any(|t| t == "chat-enabled"));
        assert!(manifest.tags.iter().any(|t| t == "delegate-enabled"));
        assert!(manifest
            .tags
            .iter()
            .any(|t| t == "sub:Local Codex Subscription"));

        let exported = spec.export_redacted();
        assert_eq!(
            exported.config["binary_path"],
            r"<USER_HOME>\apps\codex.exe"
        );
        assert_eq!(
            exported.config["codex_home"],
            r"<USER_HOME>\.custom-engine\engine"
        );
        assert_eq!(
            exported.cua_fallback.unwrap().app_exe,
            r"<USER_HOME>\AppData\Local\Programs\Demo\Demo.exe"
        );
        assert!(exported.created_at.is_none());
    }

    #[test]
    fn rejects_credential_headers_url_userinfo_and_cleartext_tracker_secrets() {
        let mut mcp = CustomRuntimeSpec {
            id: "remote-mcp".into(),
            name: "Remote MCP".into(),
            kind: CustomRuntimeKind::McpRemote,
            enabled: true,
            direction: RuntimeDirection::Outbound,
            auth_mode: RuntimeAuthMode::SecretRef,
            subscription_label: None,
            chat_enabled: true,
            delegate_enabled: true,
            description: None,
            role: None,
            capability_tags: vec![],
            max_concurrent_runs: None,
            cua_fallback: None,
            config: json!({
                "url": "https://mcp.example.com/sse",
                "headers": { "Authorization": "Bearer sk-literal-secret-123" }
            }),
            created_at: None,
            updated_at: None,
        };
        assert!(mcp.validate().is_err());

        // Export redaction also scrubs sensitive headers defensively.
        let exported = mcp.export_redacted();
        assert_eq!(exported.config["headers"]["Authorization"], "<REDACTED>");

        // Indirect reference in header is allowed.
        mcp.config = json!({
            "url": "https://mcp.example.com/sse",
            "headers": { "Authorization": "Bearer env:MCP_TOKEN" }
        });
        assert!(mcp.validate().is_ok());

        // URL userinfo credentials are rejected.
        mcp.config = json!({
            "url": "https://user:pass@mcp.example.com/sse"
        });
        assert!(mcp.validate().is_err());

        // WorkTracker with secret_ref + http:// is rejected (CWE-319).
        let mut tracker = CustomRuntimeSpec {
            id: "jira-http".into(),
            name: "Jira HTTP".into(),
            kind: CustomRuntimeKind::WorkTracker,
            enabled: true,
            direction: RuntimeDirection::Bidirectional,
            auth_mode: RuntimeAuthMode::SecretRef,
            subscription_label: None,
            chat_enabled: false,
            delegate_enabled: false,
            description: None,
            role: None,
            capability_tags: vec![],
            max_concurrent_runs: None,
            cua_fallback: None,
            config: json!({
                "driver": "jira",
                "base_url": "http://jira.internal.example",
                "secret_ref": "env:JIRA_TOKEN"
            }),
            created_at: None,
            updated_at: None,
        };
        assert!(tracker.validate().is_err());

        // HTTPS with secret_ref succeeds; credential-free local HTTP also succeeds.
        tracker.config = json!({
            "driver": "jira",
            "base_url": "https://jira.internal.example",
            "secret_ref": "env:JIRA_TOKEN"
        });
        assert!(tracker.validate().is_ok());

        tracker.config = json!({
            "driver": "jira",
            "base_url": "http://127.0.0.1:8080"
        });
        assert!(tracker.validate().is_ok());
    }
}
