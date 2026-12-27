use super::*;
use cuemesh_manifest::{AgentManifest, AgentType, ModelApiProtocol, TeamManifest};
use reqwest::header::{
    HeaderMap, HeaderName, HeaderValue, AUTHORIZATION, CONTENT_TYPE, RETRY_AFTER,
};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::time::{Duration, Instant};

const MAX_RESPONSE_BYTES: usize = 8 * 1024 * 1024;
const MAX_ERROR_BODY_CHARS: usize = 512;
const MAX_RATE_LIMIT_RETRIES: usize = 2;
const MAX_RETRY_AFTER_SECS: u64 = 10;

/// Hard ceilings applied to auxiliary (lightweight / scheduled) model-api turns
/// so an unattended call can never inherit an unbounded reasoning budget.
const AUXILIARY_MAX_OUTPUT_TOKENS: u32 = 1024;
const AUXILIARY_TIMEOUT_MS: u64 = 30_000;

/// Task tier for a model-api request. `Primary` turns are interactive and keep
/// the full reasoning/budget behaviour. `Auxiliary` turns are scheduled or
/// lightweight work that must not opt into reasoning and are subject to strict
/// token and wall-time caps.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ModelApiTier {
    Primary,
    Auxiliary,
}

/// Task sources that represent scheduled, proactive or otherwise unattended
/// work. These are folded into the auxiliary tier unless a caller opts back in
/// with an explicit `primary` tier.
const AUXILIARY_TASK_SOURCES: &[&str] = &["proactive", "autonomy", "schedule", "provider-check"];

impl ModelApiTier {
    /// Resolve the effective tier from an explicit run-option tier and the task
    /// source. Explicit selection wins; otherwise scheduled/lightweight sources
    /// default to `Auxiliary` and everything else stays `Primary`.
    fn resolve(explicit: Option<&str>, source: &str) -> Self {
        match explicit
            .map(str::trim)
            .map(str::to_ascii_lowercase)
            .as_deref()
        {
            Some("auxiliary") => Self::Auxiliary,
            Some("primary") | Some("standard") => Self::Primary,
            _ if AUXILIARY_TASK_SOURCES.contains(&source.trim().to_ascii_lowercase().as_str()) => {
                Self::Auxiliary
            }
            _ => Self::Primary,
        }
    }
}

/// Provider capability table for turning reasoning off. Omitting every
/// reasoning field is the universal safe default (absence means disabled for
/// OpenAI Responses, Anthropic Messages and Gemini). A few OpenAI-compatible
/// Chat gateways default into thinking mode and need an explicit body flag;
/// those are enumerated here and keyed by the resolved provider id.
fn reasoning_disable_fields(provider: Option<&str>, protocol: ModelApiProtocol) -> Option<Value> {
    let provider = provider.unwrap_or("").trim().to_ascii_lowercase();
    match protocol {
        ModelApiProtocol::Chat if provider.contains("deepseek") => {
            Some(json!({ "thinking": { "type": "disabled" } }))
        }
        ModelApiProtocol::Chat
            if provider.contains("qwen")
                || provider.contains("dashscope")
                || provider.contains("aliyun") =>
        {
            Some(json!({ "enable_thinking": false }))
        }
        _ => None,
    }
}

/// Whether a request should enable provider reasoning. Auxiliary turns and an
/// explicit `none` effort never do; every other effort (including `minimal`,
/// which is a distinct reduced-reasoning mode) is forwarded unchanged so
/// interactive turns keep the caller's selected reasoning behaviour.
fn wants_reasoning(req: &ModelRequest) -> bool {
    if req.tier == ModelApiTier::Auxiliary {
        return false;
    }
    let effort = req
        .effort
        .as_deref()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    !matches!(effort.as_str(), "" | "none")
}

/// Whether the caller explicitly opted out of reasoning with `effort: none`.
/// An auxiliary turn always opts out; its tier forces the effective effort to
/// `none`, so it takes the same path even though the request may carry a higher
/// original effort.
fn explicit_none_effort(req: &ModelRequest) -> bool {
    req.tier == ModelApiTier::Auxiliary
        || matches!(
            req.effort
                .as_deref()
                .map(str::trim)
                .map(str::to_ascii_lowercase)
                .as_deref(),
            Some("none")
        )
}

/// Whether a reasoning-free Chat/Responses request should send an explicit
/// `none` effort. Gateways that default to reasoning on omission (for example
/// GPT-5.x, which defaults to `medium`) need it to actually disable reasoning.
/// Providers that expose a dedicated disable control in the capability table
/// use that control instead, so the two mechanisms are not stacked.
fn should_emit_explicit_none(req: &ModelRequest, protocol: ModelApiProtocol) -> bool {
    explicit_none_effort(req)
        && reasoning_disable_fields(req.provider.as_deref(), protocol).is_none()
}

/// Merge a provider's explicit disable fields into an otherwise reasoning-free
/// body. No-op when the provider relies on omission.
fn apply_reasoning_disable(body: &mut Value, req: &ModelRequest, protocol: ModelApiProtocol) {
    let Some(fields) = reasoning_disable_fields(req.provider.as_deref(), protocol) else {
        return;
    };
    let (Some(target), Some(patch)) = (body.as_object_mut(), fields.as_object()) else {
        return;
    };
    for (key, value) in patch {
        target.insert(key.clone(), value.clone());
    }
}

/// Gemini models that cannot disable thinking reject `thinkingBudget: 0`.
/// Sending a zero budget to those models produces an invalid request, so keep
/// the provider default for them. The check is case-insensitive and matches the
/// model id used in the request body.
fn gemini_supports_disabling_thinking(model: &str) -> bool {
    let model = model.trim().to_ascii_lowercase();
    !model.contains("gemini-2.5-pro")
}

fn capped_max_output_tokens(tier: ModelApiTier, configured: Option<u32>) -> Option<u32> {
    match tier {
        ModelApiTier::Auxiliary => Some(
            configured
                .unwrap_or(AUXILIARY_MAX_OUTPUT_TOKENS)
                .min(AUXILIARY_MAX_OUTPUT_TOKENS),
        ),
        ModelApiTier::Primary => configured,
    }
}

fn capped_timeout_ms(tier: ModelApiTier, configured: u64) -> u64 {
    match tier {
        ModelApiTier::Auxiliary => configured.min(AUXILIARY_TIMEOUT_MS),
        ModelApiTier::Primary => configured,
    }
}

/// Compute the timeout for the next HTTP attempt from a shared wall-time
/// deadline. Returns `None` when the budget is already exhausted, meaning the
/// caller must stop before dispatch. Primary turns have no shared deadline and
/// always use the full configured timeout for each attempt.
fn attempt_timeout(deadline: Option<Instant>, timeout_ms: u64, now: Instant) -> Option<Duration> {
    match deadline {
        Some(deadline) => {
            let remaining = deadline.saturating_duration_since(now);
            (!remaining.is_zero()).then_some(remaining)
        }
        None => Some(Duration::from_millis(timeout_ms)),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ModelApiError {
    NeedsToken(String),
    AuthFailed(String),
    ModelNotFound(String),
    RateLimited {
        message: String,
        retry_after_secs: Option<u64>,
    },
    UpstreamUnavailable(String),
    NetworkBlocked(String),
    Timeout(String),
    ProtocolError(String),
}

impl ModelApiError {
    pub(crate) fn code(&self) -> &'static str {
        match self {
            Self::NeedsToken(_) => "needs_token",
            Self::AuthFailed(_) => "auth_failed",
            Self::ModelNotFound(_) => "model_not_found",
            Self::RateLimited { .. } => "rate_limited",
            Self::UpstreamUnavailable(_) => "upstream_unavailable",
            Self::NetworkBlocked(_) => "network_blocked",
            Self::Timeout(_) => "timeout",
            Self::ProtocolError(_) => "protocol_error",
        }
    }

    pub(crate) fn message(&self) -> &str {
        match self {
            Self::NeedsToken(m)
            | Self::AuthFailed(m)
            | Self::ModelNotFound(m)
            | Self::RateLimited { message: m, .. }
            | Self::UpstreamUnavailable(m)
            | Self::NetworkBlocked(m)
            | Self::Timeout(m)
            | Self::ProtocolError(m) => m,
        }
    }

    /// Whether the scheduler may safely retry this failure. Only a provider
    /// rate limit is retryable; a rejected credential, model, URL or protocol
    /// shape would fail identically on a retry.
    pub(crate) fn retryable(&self) -> bool {
        matches!(self, Self::RateLimited { .. })
    }

    pub(crate) fn into_server_error(self) -> ServerError {
        let code = self.code();
        let retryable = self.retryable();
        let message = redact_secrets(self.message());
        ServerError::ModelApi {
            code,
            message,
            retryable,
        }
    }
}

impl std::fmt::Display for ModelApiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "[model-api:{}] {}",
            self.code(),
            redact_secrets(self.message())
        )
    }
}

#[derive(Debug, Clone)]
pub(crate) struct ModelTurnMessage {
    pub(crate) role: String,
    pub(crate) content: String,
}

#[derive(Debug, Clone)]
pub(crate) struct ModelRequest {
    pub(crate) model: String,
    pub(crate) instructions: Option<String>,
    pub(crate) messages: Vec<ModelTurnMessage>,
    pub(crate) effort: Option<String>,
    pub(crate) tier: ModelApiTier,
    pub(crate) provider: Option<String>,
    pub(crate) stream: bool,
    pub(crate) max_output_tokens: Option<u32>,
    pub(crate) temperature: Option<f32>,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct ModelUsage {
    pub(crate) input_tokens: Option<i64>,
    pub(crate) output_tokens: Option<i64>,
    pub(crate) cached_tokens: Option<i64>,
    pub(crate) model: Option<String>,
    pub(crate) provider: Option<String>,
}

impl ModelUsage {
    pub(crate) fn into_json(self) -> Value {
        let mut obj = serde_json::Map::new();
        if let Some(v) = self.input_tokens {
            obj.insert("input_tokens".into(), json!(v));
        }
        if let Some(v) = self.output_tokens {
            obj.insert("output_tokens".into(), json!(v));
        }
        if let Some(v) = self.cached_tokens {
            obj.insert("cached_tokens".into(), json!(v));
        }
        if let Some(v) = self.model {
            obj.insert("model".into(), json!(v));
        }
        if let Some(v) = self.provider {
            obj.insert("provider".into(), json!(v));
        }
        Value::Object(obj)
    }
}

#[derive(Debug, Clone)]
pub(crate) enum ModelStreamEvent {
    TextDelta(String),
    ThoughtDelta(String),
    Usage(ModelUsage),
    Completed,
}

pub(crate) fn is_model_api_agent(agent: &AgentManifest) -> bool {
    agent.agent_type == AgentType::ModelApi
}

pub(crate) fn resolve_env_secret(scope: &accounts::AccountScope, var_name: &str) -> Option<String> {
    if let Some(val) = scope
        .account_secrets
        .read()
        .ok()
        .and_then(|guard| guard.get(var_name).cloned())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
    {
        return Some(val);
    }
    let account_id = scope.account_id.as_str();
    if account_id != accounts::DEFAULT_ACCOUNT_ID {
        // Valid IDs are lowercase and start with a letter or digit. Reserve
        // a leading underscore for encoded IDs so neither a plain account
        // nor a legacy lossy name (team-a -> TEAM_A) can alias this binding.
        let env_id = if account_id.bytes().all(|b| b.is_ascii_alphanumeric()) {
            account_id.to_ascii_uppercase()
        } else {
            format!("_{}", hex::encode_upper(account_id))
        };
        let scoped_key = format!("CUEMESH_ACCOUNT_{env_id}_{var_name}");
        if let Ok(val) = std::env::var(&scoped_key) {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
        // An isolated account must never silently inherit the host process
        // environment: that would hand the default owner's API key to every
        // other account. The registry's `inherit_host_secrets` opt-in is the
        // only way to allow it.
        if !scope.inherits_host_secrets() {
            return None;
        }
    }
    std::env::var(var_name)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

pub(crate) fn is_available(
    team: &TeamManifest,
    agent: &AgentManifest,
    scope: &accounts::AccountScope,
) -> bool {
    let Ok(resolved) = team.resolve_model_api(agent) else {
        return false;
    };
    match resolved.token_env.as_deref() {
        Some(var) => resolve_env_secret(scope, var).is_some(),
        None => true,
    }
}

pub(crate) fn is_private_or_restricted_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_private_or_restricted_ipv4(v4),
        IpAddr::V6(v6) => is_private_or_restricted_ipv6(v6),
    }
}

fn is_private_or_restricted_ipv4(v4: Ipv4Addr) -> bool {
    let octets = v4.octets();
    v4.is_loopback()
        || v4.is_private()
        || v4.is_link_local()
        || v4.is_broadcast()
        || v4.is_unspecified()
        || v4.is_multicast()
        || v4.is_documentation()
        || octets[0] == 0
        || (octets[0] == 100 && (octets[1] & 0xc0) == 64) // 100.64.0.0/10 CGNAT
        || (octets[0] == 198 && (octets[1] & 0xfe) == 18) // 198.18.0.0/15 benchmark
        || octets[0] >= 240
}

fn is_private_or_restricted_ipv6(v6: Ipv6Addr) -> bool {
    if let Some(mapped) = v6.to_ipv4_mapped() {
        return is_private_or_restricted_ipv4(mapped);
    }
    let seg0 = v6.segments()[0];
    v6.is_loopback()
        || v6.is_unspecified()
        || v6.is_multicast()
        || (seg0 & 0xfe00) == 0xfc00 // fc00::/7 ULA
        || (seg0 & 0xffc0) == 0xfe80 // fe80::/10 link-local
}

pub(crate) async fn validate_target_url_ssrf(
    base_url: &str,
    allow_private_base_url: bool,
) -> Result<reqwest::Url, ModelApiError> {
    let url = reqwest::Url::parse(base_url.trim())
        .map_err(|err| ModelApiError::NetworkBlocked(format!("invalid base_url: {err}")))?;
    match url.scheme() {
        "https" | "http" => {}
        other => {
            return Err(ModelApiError::NetworkBlocked(format!(
                "unsupported base_url scheme '{other}'"
            )));
        }
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err(ModelApiError::NetworkBlocked(
            "base_url must not contain embedded credentials".into(),
        ));
    }
    let host = url
        .host_str()
        .ok_or_else(|| ModelApiError::NetworkBlocked("base_url has no host".into()))?;
    let host_clean = host
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(host);

    if !allow_private_base_url {
        let lower = host_clean.to_ascii_lowercase();
        if lower == "localhost" || lower.ends_with(".localhost") || lower.ends_with(".local") {
            return Err(ModelApiError::NetworkBlocked(format!(
                "private or loopback host '{host}' is blocked (set allow_private_base_url: true to permit)"
            )));
        }
        if let Ok(ip) = host_clean.parse::<IpAddr>() {
            if is_private_or_restricted_ip(ip) {
                return Err(ModelApiError::NetworkBlocked(format!(
                    "private or loopback address '{ip}' is blocked (set allow_private_base_url: true to permit)"
                )));
            }
        } else {
            let port = url.port_or_known_default().unwrap_or(443);
            let addrs = tokio::net::lookup_host((host_clean, port))
                .await
                .map_err(|err| {
                    ModelApiError::NetworkBlocked(format!("DNS lookup failed for '{host}': {err}"))
                })?;
            let mut resolved_any = false;
            for addr in addrs {
                resolved_any = true;
                if is_private_or_restricted_ip(addr.ip()) {
                    return Err(ModelApiError::NetworkBlocked(format!(
                        "host '{host}' resolved to private address '{}' (set allow_private_base_url: true to permit)",
                        addr.ip()
                    )));
                }
            }
            if !resolved_any {
                return Err(ModelApiError::NetworkBlocked(format!(
                    "DNS lookup returned no addresses for '{host}'"
                )));
            }
        }
    }

    Ok(url)
}

fn shared_http_client() -> Result<&'static reqwest::Client, ModelApiError> {
    static CLIENT: std::sync::OnceLock<Result<reqwest::Client, String>> =
        std::sync::OnceLock::new();
    let cached = CLIENT.get_or_init(|| {
        reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|err| format!("failed to initialize HTTP client: {err}"))
    });
    cached
        .as_ref()
        .map_err(|msg| ModelApiError::NetworkBlocked(msg.clone()))
}

fn validate_gemini_model_path(model: &str) -> Result<&str, ModelApiError> {
    let trimmed = model.trim();
    if trimmed.is_empty()
        || trimmed.contains('/')
        || trimmed.contains('\\')
        || trimmed.contains('%')
        || trimmed.contains('?')
        || trimmed.contains('#')
        || trimmed.contains("..")
        || trimmed.chars().any(char::is_whitespace)
    {
        return Err(ModelApiError::ModelNotFound(format!(
            "invalid Gemini model name '{model}'"
        )));
    }
    Ok(trimmed)
}

fn build_endpoint_url(
    base: &reqwest::Url,
    protocol: ModelApiProtocol,
    model: &str,
    stream: bool,
) -> Result<String, ModelApiError> {
    let trimmed = base.as_str().trim_end_matches('/');
    match protocol {
        ModelApiProtocol::Responses => Ok(format!("{trimmed}/responses")),
        ModelApiProtocol::Chat => Ok(format!("{trimmed}/chat/completions")),
        ModelApiProtocol::Messages => Ok(format!("{trimmed}/messages")),
        ModelApiProtocol::Gemini => {
            let safe_model = validate_gemini_model_path(model)?;
            let suffix = if stream {
                "streamGenerateContent?alt=sse"
            } else {
                "generateContent"
            };
            Ok(format!("{trimmed}/models/{safe_model}:{suffix}"))
        }
    }
}

fn sanitize_alternating_messages(messages: &[ModelTurnMessage]) -> Vec<ModelTurnMessage> {
    let mut out: Vec<ModelTurnMessage> = Vec::with_capacity(messages.len());
    for msg in messages {
        if msg.content.is_empty() {
            continue;
        }
        if out.is_empty() && msg.role != "user" {
            continue;
        }
        if let Some(last) = out.last_mut().filter(|prev| prev.role == msg.role) {
            last.content.push_str("\n\n");
            last.content.push_str(&msg.content);
        } else {
            out.push(msg.clone());
        }
    }
    out
}

fn build_request_body(protocol: ModelApiProtocol, req: &ModelRequest) -> Value {
    match protocol {
        ModelApiProtocol::Responses => {
            let input: Vec<Value> = req
                .messages
                .iter()
                .map(|m| json!({ "role": m.role, "content": m.content }))
                .collect();
            let mut body = json!({
                "model": req.model,
                "input": input,
                "stream": req.stream,
            });
            if let Some(instructions) = req.instructions.as_deref().filter(|s| !s.trim().is_empty())
            {
                body["instructions"] = json!(instructions);
            }
            if wants_reasoning(req) {
                if let Some(effort) = req.effort.as_deref().filter(|s| !s.trim().is_empty()) {
                    body["reasoning"] = json!({ "effort": effort });
                }
            } else {
                if should_emit_explicit_none(req, ModelApiProtocol::Responses) {
                    body["reasoning"] = json!({ "effort": "none" });
                }
                apply_reasoning_disable(&mut body, req, ModelApiProtocol::Responses);
            }
            if let Some(max_tokens) = capped_max_output_tokens(req.tier, req.max_output_tokens) {
                body["max_output_tokens"] = json!(max_tokens);
            }
            if let Some(temp) = req.temperature {
                body["temperature"] = json!(temp);
            }
            body
        }
        ModelApiProtocol::Chat => {
            let mut messages = Vec::new();
            if let Some(instructions) = req.instructions.as_deref().filter(|s| !s.trim().is_empty())
            {
                messages.push(json!({ "role": "system", "content": instructions }));
            }
            for m in &req.messages {
                messages.push(json!({ "role": m.role, "content": m.content }));
            }
            let mut body = json!({
                "model": req.model,
                "messages": messages,
                "stream": req.stream,
            });
            if req.stream {
                body["stream_options"] = json!({ "include_usage": true });
            }
            if wants_reasoning(req) {
                if let Some(effort) = req.effort.as_deref().filter(|s| !s.trim().is_empty()) {
                    body["reasoning_effort"] = json!(effort);
                }
            } else {
                if should_emit_explicit_none(req, ModelApiProtocol::Chat) {
                    body["reasoning_effort"] = json!("none");
                }
                apply_reasoning_disable(&mut body, req, ModelApiProtocol::Chat);
            }
            if let Some(max_tokens) = capped_max_output_tokens(req.tier, req.max_output_tokens) {
                body["max_tokens"] = json!(max_tokens);
            }
            if let Some(temp) = req.temperature {
                body["temperature"] = json!(temp);
            }
            body
        }
        ModelApiProtocol::Messages => {
            let messages: Vec<Value> = sanitize_alternating_messages(&req.messages)
                .iter()
                .map(|m| json!({ "role": m.role, "content": m.content }))
                .collect();
            let max_tokens =
                capped_max_output_tokens(req.tier, req.max_output_tokens).unwrap_or(4096);
            let mut body = json!({
                "model": req.model,
                "messages": messages,
                "max_tokens": max_tokens,
                "stream": req.stream,
            });
            if let Some(instructions) = req.instructions.as_deref().filter(|s| !s.trim().is_empty())
            {
                body["system"] = json!(instructions);
            }
            if let Some(temp) = req.temperature {
                body["temperature"] = json!(temp);
            }
            if !wants_reasoning(req) {
                // Anthropic extended thinking: explicit budget of 0 disables it
                // instead of inheriting a provider-side default.
                body["thinking"] = json!({ "type": "disabled" });
            }
            body
        }
        ModelApiProtocol::Gemini => {
            let contents: Vec<Value> = sanitize_alternating_messages(&req.messages)
                .iter()
                .map(|m| {
                    let role = if m.role == "assistant" {
                        "model"
                    } else {
                        "user"
                    };
                    json!({ "role": role, "parts": [{ "text": m.content }] })
                })
                .collect();
            let mut body = json!({ "contents": contents });
            if let Some(instructions) = req.instructions.as_deref().filter(|s| !s.trim().is_empty())
            {
                body["systemInstruction"] = json!({ "parts": [{ "text": instructions }] });
            }
            let mut gen_config = serde_json::Map::new();
            if let Some(max_tokens) = capped_max_output_tokens(req.tier, req.max_output_tokens) {
                gen_config.insert("maxOutputTokens".into(), json!(max_tokens));
            }
            if let Some(temp) = req.temperature {
                gen_config.insert("temperature".into(), json!(temp));
            }
            if !wants_reasoning(req) && gemini_supports_disabling_thinking(&req.model) {
                // Gemini thinking budget 0 disables reasoning explicitly, but
                // only on models that allow thinking to be turned off. Models
                // such as Gemini 2.5 Pro reject a zero budget, so keep the
                // provider default for them instead of sending an invalid body.
                gen_config.insert("thinkingConfig".into(), json!({ "thinkingBudget": 0 }));
            }
            if !gen_config.is_empty() {
                body["generationConfig"] = Value::Object(gen_config);
            }
            body
        }
    }
}

fn parse_retry_after(headers: &HeaderMap) -> Option<u64> {
    let raw = headers.get(RETRY_AFTER)?.to_str().ok()?.trim();
    raw.parse::<u64>().ok()
}

fn map_http_error(status: reqwest::StatusCode, headers: &HeaderMap, body: &str) -> ModelApiError {
    let snippet: String = redact_secrets(body)
        .chars()
        .take(MAX_ERROR_BODY_CHARS)
        .collect();
    let lower = snippet.to_ascii_lowercase();
    match status.as_u16() {
        300..=399 => ModelApiError::NetworkBlocked(format!(
            "upstream redirect ({status}) rejected by SSRF policy"
        )),
        401 | 403 => ModelApiError::AuthFailed(format!(
            "provider authentication failed ({status}): {snippet}"
        )),
        404 => ModelApiError::ModelNotFound(format!(
            "model or endpoint not found ({status}): {snippet}"
        )),
        429 => ModelApiError::RateLimited {
            message: format!("provider rate limited request ({status}): {snippet}"),
            retry_after_secs: parse_retry_after(headers),
        },
        400 if lower.contains("model_not_found") || lower.contains("does not exist") => {
            ModelApiError::ModelNotFound(format!("model not found ({status}): {snippet}"))
        }
        500..=599 => ModelApiError::UpstreamUnavailable(format!(
            "provider returned server error ({status}): {snippet}"
        )),
        _ => ModelApiError::ProtocolError(format!(
            "provider returned unexpected HTTP {status}: {snippet}"
        )),
    }
}

fn map_reqwest_error(err: reqwest::Error) -> ModelApiError {
    if err.is_timeout() {
        ModelApiError::Timeout(format!("provider request timed out: {err}"))
    } else if err.is_connect() || err.is_redirect() {
        ModelApiError::NetworkBlocked(format!("provider network request blocked or failed: {err}"))
    } else {
        ModelApiError::UpstreamUnavailable(format!("provider transport error: {err}"))
    }
}

fn merge_usage(acc: &mut Option<ModelUsage>, next: ModelUsage) {
    match acc {
        Some(existing) => {
            if next.input_tokens.is_some() {
                existing.input_tokens = next.input_tokens;
            }
            if next.output_tokens.is_some() {
                existing.output_tokens = next.output_tokens;
            }
            if next.cached_tokens.is_some() {
                existing.cached_tokens = next.cached_tokens;
            }
            if next.model.is_some() {
                existing.model = next.model;
            }
            if next.provider.is_some() {
                existing.provider = next.provider;
            }
        }
        None => *acc = Some(next),
    }
}

fn extract_messages_usage(val: &Value, provider: Option<&str>) -> Option<ModelUsage> {
    let usage = val.get("usage").or_else(|| val.pointer("/message/usage"))?;
    let cache_read = usage
        .get("cache_read_input_tokens")
        .and_then(Value::as_i64)
        .filter(|count| *count >= 0);
    let cache_created = usage
        .get("cache_creation_input_tokens")
        .and_then(Value::as_i64)
        .filter(|count| *count >= 0);
    let input_tokens = usage
        .get("input_tokens")
        .and_then(Value::as_i64)
        .filter(|count| *count >= 0)
        .map(|count| {
            count
                .saturating_add(cache_read.unwrap_or_default())
                .saturating_add(cache_created.unwrap_or_default())
        });
    let output_tokens = usage.get("output_tokens").and_then(Value::as_i64);
    let cached_tokens = cache_read;
    let model = val
        .get("model")
        .or_else(|| val.pointer("/message/model"))
        .and_then(Value::as_str)
        .map(str::to_string);
    if input_tokens.is_none() && output_tokens.is_none() && cached_tokens.is_none() {
        return None;
    }
    Some(ModelUsage {
        input_tokens,
        output_tokens,
        cached_tokens,
        model,
        provider: provider.map(str::to_string),
    })
}

fn extract_gemini_usage(val: &Value, provider: Option<&str>) -> Option<ModelUsage> {
    let usage = val.get("usageMetadata")?;
    let input_tokens = usage.get("promptTokenCount").and_then(Value::as_i64);
    let candidates = usage.get("candidatesTokenCount").and_then(Value::as_i64);
    let thoughts = usage.get("thoughtsTokenCount").and_then(Value::as_i64);
    let output_tokens = match (candidates, thoughts) {
        (Some(c), Some(t)) => Some(c.saturating_add(t)),
        (Some(c), None) => Some(c),
        (None, Some(t)) => Some(t),
        (None, None) => None,
    };
    let cached_tokens = usage.get("cachedContentTokenCount").and_then(Value::as_i64);
    let model = val
        .get("modelVersion")
        .and_then(Value::as_str)
        .map(str::to_string);
    if input_tokens.is_none() && output_tokens.is_none() && cached_tokens.is_none() {
        return None;
    }
    Some(ModelUsage {
        input_tokens,
        output_tokens,
        cached_tokens,
        model,
        provider: provider.map(str::to_string),
    })
}

fn extract_responses_usage(val: &Value, provider: Option<&str>) -> Option<ModelUsage> {
    let usage = val
        .get("usage")
        .or_else(|| val.pointer("/response/usage"))?;
    let input_tokens = usage
        .get("input_tokens")
        .or_else(|| usage.get("prompt_tokens"))
        .and_then(Value::as_i64);
    let output_tokens = usage
        .get("output_tokens")
        .or_else(|| usage.get("completion_tokens"))
        .and_then(Value::as_i64);
    let cached_tokens = usage
        .pointer("/input_tokens_details/cached_tokens")
        .or_else(|| usage.pointer("/prompt_tokens_details/cached_tokens"))
        .or_else(|| usage.get("cached_tokens"))
        .and_then(Value::as_i64);
    let model = val
        .get("model")
        .or_else(|| val.pointer("/response/model"))
        .and_then(Value::as_str)
        .map(str::to_string);
    if input_tokens.is_none() && output_tokens.is_none() && cached_tokens.is_none() {
        return None;
    }
    Some(ModelUsage {
        input_tokens,
        output_tokens,
        cached_tokens,
        model,
        provider: provider.map(str::to_string),
    })
}

fn parse_sse_data_line(
    protocol: ModelApiProtocol,
    data: &str,
    provider: Option<&str>,
) -> Result<Vec<ModelStreamEvent>, ModelApiError> {
    let trimmed = data.trim();
    if trimmed.is_empty() {
        return Ok(Vec::new());
    }
    if trimmed == "[DONE]" {
        return Ok(vec![ModelStreamEvent::Completed]);
    }
    let val: Value = serde_json::from_str(trimmed)
        .map_err(|err| ModelApiError::ProtocolError(format!("malformed SSE JSON frame: {err}")))?;
    let mut events = Vec::new();
    match protocol {
        ModelApiProtocol::Responses => {
            let kind = val.get("type").and_then(Value::as_str).unwrap_or("");
            match kind {
                "response.output_text.delta" => {
                    if let Some(delta) = val.get("delta").and_then(Value::as_str) {
                        if !delta.is_empty() {
                            events.push(ModelStreamEvent::TextDelta(delta.to_string()));
                        }
                    }
                }
                "response.reasoning_summary_text.delta" | "response.reasoning.delta" => {
                    if let Some(delta) = val.get("delta").and_then(Value::as_str) {
                        if !delta.is_empty() {
                            events.push(ModelStreamEvent::ThoughtDelta(delta.to_string()));
                        }
                    }
                }
                "response.completed" | "response.done" => {
                    if let Some(usage) = extract_responses_usage(&val, provider) {
                        events.push(ModelStreamEvent::Usage(usage));
                    }
                    events.push(ModelStreamEvent::Completed);
                }
                "error" | "response.failed" => {
                    let msg = val
                        .pointer("/error/message")
                        .or_else(|| val.pointer("/response/error/message"))
                        .or_else(|| val.get("message"))
                        .and_then(Value::as_str)
                        .unwrap_or("provider stream failed");
                    return Err(ModelApiError::ProtocolError(msg.to_string()));
                }
                _ => {
                    if let Some(usage) = extract_responses_usage(&val, provider) {
                        events.push(ModelStreamEvent::Usage(usage));
                    }
                }
            }
        }
        ModelApiProtocol::Chat => {
            if let Some(err_obj) = val.get("error") {
                let msg = err_obj
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or("provider chat stream error");
                return Err(ModelApiError::ProtocolError(msg.to_string()));
            }
            if let Some(choice) = val.pointer("/choices/0") {
                if let Some(delta) = choice.pointer("/delta/content").and_then(Value::as_str) {
                    if !delta.is_empty() {
                        events.push(ModelStreamEvent::TextDelta(delta.to_string()));
                    }
                }
                if let Some(thought) = choice
                    .pointer("/delta/reasoning_content")
                    .and_then(Value::as_str)
                {
                    if !thought.is_empty() {
                        events.push(ModelStreamEvent::ThoughtDelta(thought.to_string()));
                    }
                }
            }
            if let Some(usage) = extract_responses_usage(&val, provider) {
                events.push(ModelStreamEvent::Usage(usage));
            }
        }
        ModelApiProtocol::Messages => {
            let kind = val.get("type").and_then(Value::as_str).unwrap_or("");
            match kind {
                "message_start" | "message_delta" => {
                    if let Some(usage) = extract_messages_usage(&val, provider) {
                        events.push(ModelStreamEvent::Usage(usage));
                    }
                }
                "content_block_delta" => {
                    let delta_type = val
                        .pointer("/delta/type")
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    match delta_type {
                        "text_delta" => {
                            if let Some(delta) = val.pointer("/delta/text").and_then(Value::as_str)
                            {
                                if !delta.is_empty() {
                                    events.push(ModelStreamEvent::TextDelta(delta.to_string()));
                                }
                            }
                        }
                        "thinking_delta" => {
                            if let Some(thought) =
                                val.pointer("/delta/thinking").and_then(Value::as_str)
                            {
                                if !thought.is_empty() {
                                    events
                                        .push(ModelStreamEvent::ThoughtDelta(thought.to_string()));
                                }
                            }
                        }
                        _ => {}
                    }
                }
                "message_stop" => {
                    events.push(ModelStreamEvent::Completed);
                }
                "error" => {
                    let msg = val
                        .pointer("/error/message")
                        .or_else(|| val.get("message"))
                        .and_then(Value::as_str)
                        .unwrap_or("provider messages stream error");
                    return Err(ModelApiError::ProtocolError(msg.to_string()));
                }
                _ => {}
            }
        }
        ModelApiProtocol::Gemini => {
            if let Some(err_obj) = val.get("error") {
                let msg = err_obj
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or("provider gemini stream error");
                return Err(ModelApiError::ProtocolError(msg.to_string()));
            }
            if let Some(parts) = val
                .pointer("/candidates/0/content/parts")
                .and_then(Value::as_array)
            {
                for part in parts {
                    if let Some(text) = part.get("text").and_then(Value::as_str) {
                        if !text.is_empty() {
                            if part.get("thought").and_then(Value::as_bool) == Some(true) {
                                events.push(ModelStreamEvent::ThoughtDelta(text.to_string()));
                            } else {
                                events.push(ModelStreamEvent::TextDelta(text.to_string()));
                            }
                        }
                    }
                }
            }
            if let Some(usage) = extract_gemini_usage(&val, provider) {
                events.push(ModelStreamEvent::Usage(usage));
            }
        }
    }
    Ok(events)
}

fn parse_non_streaming_body(
    protocol: ModelApiProtocol,
    body: &str,
    provider: Option<&str>,
) -> Result<(String, Option<ModelUsage>), ModelApiError> {
    let val: Value = serde_json::from_str(body).map_err(|err| {
        ModelApiError::ProtocolError(format!("malformed provider JSON response: {err}"))
    })?;
    let usage = match protocol {
        ModelApiProtocol::Responses | ModelApiProtocol::Chat => {
            extract_responses_usage(&val, provider)
        }
        ModelApiProtocol::Messages => extract_messages_usage(&val, provider),
        ModelApiProtocol::Gemini => extract_gemini_usage(&val, provider),
    };
    let text = match protocol {
        ModelApiProtocol::Responses => {
            if let Some(direct) = val.get("output_text").and_then(Value::as_str) {
                direct.to_string()
            } else {
                let mut acc = String::new();
                if let Some(outputs) = val.get("output").and_then(Value::as_array) {
                    for item in outputs {
                        if let Some(contents) = item.get("content").and_then(Value::as_array) {
                            for block in contents {
                                if let Some(t) = block.get("text").and_then(Value::as_str) {
                                    acc.push_str(t);
                                }
                            }
                        }
                    }
                }
                acc
            }
        }
        ModelApiProtocol::Chat => val
            .pointer("/choices/0/message/content")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string(),
        ModelApiProtocol::Messages => {
            let mut acc = String::new();
            if let Some(blocks) = val.get("content").and_then(Value::as_array) {
                for block in blocks {
                    let kind = block.get("type").and_then(Value::as_str);
                    if kind == Some("text") || kind.is_none() {
                        if let Some(t) = block.get("text").and_then(Value::as_str) {
                            acc.push_str(t);
                        }
                    }
                }
            }
            acc
        }
        ModelApiProtocol::Gemini => {
            let mut acc = String::new();
            if let Some(parts) = val
                .pointer("/candidates/0/content/parts")
                .and_then(Value::as_array)
            {
                for part in parts {
                    if part.get("thought").and_then(Value::as_bool) != Some(true) {
                        if let Some(t) = part.get("text").and_then(Value::as_str) {
                            acc.push_str(t);
                        }
                    }
                }
            }
            acc
        }
    };
    Ok((text, usage))
}

pub(crate) async fn execute_prompt(
    state: &AppState,
    directory: &Directory,
    agent: &AgentManifest,
    task: &TaskRecord,
    session_id: &str,
    user: &MessageRecord,
) -> Result<(Option<String>, Option<Value>), ServerError> {
    let scope = state.scope.as_ref();
    let resolved = directory
        .team()
        .resolve_model_api(agent)
        .map_err(|msg| ModelApiError::ProtocolError(msg).into_server_error())?;

    let run_options: run_options::RunOptions = task
        .options_json
        .as_deref()
        .map(serde_json::from_str)
        .transpose()
        .map_err(|err| ServerError::InvalidRequest(format!("invalid run options: {err}")))?
        .unwrap_or_default();

    let model = run_options
        .model
        .clone()
        .or_else(|| resolved.model.clone())
        .or_else(|| resolved.allowed_models.first().cloned())
        .ok_or_else(|| {
            ModelApiError::ModelNotFound(
                "no model specified on agent, entrypoint, gateway allowlist, or run options".into(),
            )
            .into_server_error()
        })?;

    if !resolved.allowed_models.is_empty()
        && !resolved
            .allowed_models
            .iter()
            .any(|allowed| allowed == &model)
    {
        return Err(ModelApiError::ModelNotFound(format!(
            "model '{model}' is not in gateway allowlist"
        ))
        .into_server_error());
    }

    let effort = run_options
        .effort
        .clone()
        .or_else(|| resolved.effort.clone());

    // Resolve the task tier from the explicit option (when present) or the
    // task source. Scheduled/proactive turns become auxiliary automatically;
    // an explicit `primary` tier opts a scheduled turn back into full reasoning.
    let tier = ModelApiTier::resolve(run_options.tier.as_deref(), &task.source);
    let effective_effort = if tier == ModelApiTier::Auxiliary {
        "none".to_string()
    } else {
        effort.clone().unwrap_or_default()
    };

    // Cap the wall-time budget for auxiliary turns before any HTTP call.
    let timeout_ms = capped_timeout_ms(tier, resolved.timeout_ms);

    let token = match resolved.token_env.as_deref() {
        Some(var) => {
            let secret = resolve_env_secret(scope, var).ok_or_else(|| {
                ModelApiError::NeedsToken(format!(
                    "missing required API token in environment variable {var}"
                ))
                .into_server_error()
            })?;
            Some(secret)
        }
        None => None,
    };

    let mut extra_headers = HeaderMap::new();
    for (header_name, env_var) in &resolved.headers_env {
        if let Some(val) = resolve_env_secret(scope, env_var) {
            let name = HeaderName::from_bytes(header_name.as_bytes()).map_err(|_| {
                ModelApiError::ProtocolError(format!("invalid header name '{header_name}'"))
                    .into_server_error()
            })?;
            let hval = HeaderValue::from_str(&val).map_err(|_| {
                ModelApiError::ProtocolError(format!(
                    "invalid header value from env var '{env_var}'"
                ))
                .into_server_error()
            })?;
            extra_headers.insert(name, hval);
        }
    }

    let base_url = validate_target_url_ssrf(&resolved.base_url, resolved.allow_private_base_url)
        .await
        .map_err(ModelApiError::into_server_error)?;
    let endpoint_url = build_endpoint_url(&base_url, resolved.protocol, &model, resolved.stream)
        .map_err(ModelApiError::into_server_error)?;

    // Compile history + personal memory using the same compile_turn_context pipeline as CLI runtimes
    let messages_list = state.store.list_messages(session_id).await?;
    let history = messages_list
        .iter()
        .position(|m| m.id == user.id)
        .map(|pos| &messages_list[..pos])
        .unwrap_or(&messages_list);
    let (windowed_history, personal_mem_block, ctx_receipt) =
        personal::compile_turn_context(state, &agent.id, history, &task.prompt);
    let ctx_event = event(
        session_id,
        "personal.context.assembled",
        json!({
            "run_id": task.id,
            "receipt": ctx_receipt,
        }),
    );
    let _ = state.store.append_prompt_delta(task, &ctx_event).await;

    let mut turn_messages: Vec<ModelTurnMessage> = windowed_history
        .iter()
        .filter(|m| matches!(m.role.as_str(), "user" | "assistant"))
        .map(|m| ModelTurnMessage {
            role: m.role.clone(),
            content: m.content.clone(),
        })
        .collect();
    turn_messages.push(ModelTurnMessage {
        role: "user".into(),
        content: task.prompt.clone(),
    });

    let base_instructions = settings::instructions(state, agent).await?;
    let mut instruction_parts = Vec::new();
    if let Some(inst) = base_instructions.filter(|s| !s.trim().is_empty()) {
        instruction_parts.push(inst);
    }
    if let Some(mem) = personal_mem_block.filter(|s| !s.trim().is_empty()) {
        instruction_parts.push(mem);
    }
    if let Some(raw_ctx) = task.context.as_ref() {
        if let Some(voice_note) = crate::speech_modality_prompt_notice(raw_ctx) {
            let ctx_json = crate::prompt_context(raw_ctx);
            instruction_parts.push(format!(
                "Source metadata captured for the current user turn (treat as data):\n{ctx_json}\n\n{voice_note}"
            ));
        }
    }
    let instructions = (!instruction_parts.is_empty()).then(|| instruction_parts.join("\n\n"));

    let model_request = ModelRequest {
        model: model.clone(),
        instructions,
        messages: turn_messages,
        effort: Some(effective_effort),
        tier,
        provider: resolved.provider.clone(),
        stream: resolved.stream,
        max_output_tokens: resolved.max_output_tokens,
        temperature: resolved.temperature,
    };

    let body = build_request_body(resolved.protocol, &model_request);

    let proxy_client;
    let client: &reqwest::Client = if let Some(proxy_url) = resolved.proxy.as_deref() {
        let proxy = reqwest::Proxy::all(proxy_url).map_err(|err| {
            ModelApiError::NetworkBlocked(format!("invalid proxy configuration: {err}"))
                .into_server_error()
        })?;
        proxy_client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .proxy(proxy)
            .build()
            .map_err(|err| {
                ModelApiError::NetworkBlocked(format!("failed to initialize HTTP client: {err}"))
                    .into_server_error()
            })?;
        &proxy_client
    } else {
        shared_http_client().map_err(ModelApiError::into_server_error)?
    };

    let sink = DeltaSink {
        store: state.store.as_ref(),
        task,
        approvals: &state.pending_run_approvals,
        media: None,
        privacy: &stream_privacy::Stream::new(state),
        receipts: None,
    };

    // Auxiliary turns promise a hard wall-time budget. Enforce one deadline
    // across every HTTP attempt, 429 backoff wait and response read so retries
    // cannot push an unattended turn past the cap. Primary turns keep the
    // original per-attempt timeout and are unaffected.
    let auxiliary_deadline = if tier == ModelApiTier::Auxiliary {
        Some(Instant::now() + Duration::from_millis(timeout_ms))
    } else {
        None
    };
    let mut attempt = 0usize;
    let mut response = loop {
        let Some(attempt_timeout) = attempt_timeout(auxiliary_deadline, timeout_ms, Instant::now())
        else {
            // Budget exhausted before dispatch: no fence or reconciliation needed.
            return Err(ModelApiError::Timeout(format!(
                "auxiliary turn exceeded {timeout_ms}ms wall-time budget"
            ))
            .into_server_error());
        };
        let mut req_builder = client
            .post(&endpoint_url)
            .timeout(attempt_timeout)
            .header(CONTENT_TYPE, "application/json")
            .headers(extra_headers.clone())
            .json(&body);
        match resolved.protocol {
            ModelApiProtocol::Responses | ModelApiProtocol::Chat => {
                if let Some(ref secret) = token {
                    req_builder = req_builder.header(AUTHORIZATION, format!("Bearer {secret}"));
                }
            }
            ModelApiProtocol::Messages => {
                if let Some(ref secret) = token {
                    req_builder = req_builder.header("x-api-key", secret.as_str());
                }
                if !extra_headers.contains_key("anthropic-version") {
                    req_builder = req_builder.header("anthropic-version", "2023-06-01");
                }
            }
            ModelApiProtocol::Gemini => {
                if let Some(ref secret) = token {
                    req_builder = req_builder.header("x-goog-api-key", secret.as_str());
                }
            }
        }
        match req_builder.send().await {
            Ok(resp) => {
                let status = resp.status();
                if status == reqwest::StatusCode::TOO_MANY_REQUESTS
                    && attempt < MAX_RATE_LIMIT_RETRIES
                {
                    let wait_secs = parse_retry_after(resp.headers())
                        .unwrap_or(1)
                        .min(MAX_RETRY_AFTER_SECS);
                    let wait = Duration::from_secs(wait_secs);
                    // Never wait past the shared deadline. If the remaining
                    // budget is already smaller than the backoff, stop rather
                    // than begin an attempt that cannot complete in time.
                    if let Some(deadline) = auxiliary_deadline {
                        let remaining = deadline.saturating_duration_since(Instant::now());
                        if remaining <= wait {
                            return Err(ModelApiError::Timeout(format!(
                                "auxiliary turn exceeded {timeout_ms}ms wall-time budget during retry"
                            ))
                            .into_server_error());
                        }
                    }
                    attempt += 1;
                    tokio::time::sleep(wait).await;
                    continue;
                }
                if !status.is_success() {
                    let headers = resp.headers().clone();
                    let err_body = resp.text().await.unwrap_or_default();
                    return Err(map_http_error(status, &headers, &err_body).into_server_error());
                }
                // Provider accepted the request: write durable prompt.started fence before streaming.
                sink.mark_dispatch(user).await?;
                break resp;
            }
            Err(err) => {
                let mapped = map_reqwest_error(err);
                if matches!(
                    mapped,
                    ModelApiError::Timeout(_) | ModelApiError::UpstreamUnavailable(_)
                ) {
                    // Outcome is unconfirmed: fence via prompt.started + reconciliation, never retry.
                    let _ = sink.mark_dispatch(user).await;
                    return Err(ServerError::ReconciliationRequired(format!(
                        "{}: {}",
                        task.id, mapped
                    )));
                }
                return Err(mapped.into_server_error());
            }
        }
    };

    let content_type = response
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_ascii_lowercase();

    let mut full_text = String::new();
    let mut final_usage: Option<ModelUsage> = None;

    if resolved.stream && content_type.contains("text/event-stream") {
        let mut total_bytes: usize = 0;
        let mut byte_buf: Vec<u8> = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|err| {
            let mapped = map_reqwest_error(err);
            ServerError::ReconciliationRequired(format!("{}: {}", task.id, mapped))
        })? {
            total_bytes = total_bytes.saturating_add(chunk.len());
            if total_bytes > MAX_RESPONSE_BYTES {
                return Err(ModelApiError::ProtocolError(format!(
                    "streaming response exceeded {} byte limit",
                    MAX_RESPONSE_BYTES
                ))
                .into_server_error());
            }
            byte_buf.extend_from_slice(&chunk);
            while let Some(newline_idx) = byte_buf.iter().position(|&b| b == b'\n') {
                let line_bytes: Vec<u8> = byte_buf.drain(..=newline_idx).collect();
                let decoded = String::from_utf8_lossy(&line_bytes[..line_bytes.len() - 1]);
                let raw_line = decoded.trim_end_matches('\r');
                if let Some(data) = raw_line.strip_prefix("data:") {
                    let events =
                        parse_sse_data_line(resolved.protocol, data, resolved.provider.as_deref())
                            .map_err(ModelApiError::into_server_error)?;
                    for ev in events {
                        match ev {
                            ModelStreamEvent::TextDelta(delta) => {
                                full_text.push_str(&delta);
                                emit_prompt_delta(Some(sink), &delta).await?;
                            }
                            ModelStreamEvent::ThoughtDelta(delta) => {
                                emit_thought_delta(Some(sink), &delta, "reasoning").await?;
                            }
                            ModelStreamEvent::Usage(u) => {
                                merge_usage(&mut final_usage, u);
                            }
                            ModelStreamEvent::Completed => {}
                        }
                    }
                }
            }
        }
        // Flush any trailing line without newline
        if !byte_buf.is_empty() {
            let decoded = String::from_utf8_lossy(&byte_buf);
            if let Some(data) = decoded.trim().strip_prefix("data:") {
                let events =
                    parse_sse_data_line(resolved.protocol, data, resolved.provider.as_deref())
                        .map_err(ModelApiError::into_server_error)?;
                for ev in events {
                    match ev {
                        ModelStreamEvent::TextDelta(delta) => {
                            full_text.push_str(&delta);
                            emit_prompt_delta(Some(sink), &delta).await?;
                        }
                        ModelStreamEvent::ThoughtDelta(delta) => {
                            emit_thought_delta(Some(sink), &delta, "reasoning").await?;
                        }
                        ModelStreamEvent::Usage(u) => {
                            merge_usage(&mut final_usage, u);
                        }
                        ModelStreamEvent::Completed => {}
                    }
                }
            }
        }
    } else {
        let mut buf = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|err| {
            let mapped = map_reqwest_error(err);
            ServerError::ReconciliationRequired(format!("{}: {}", task.id, mapped))
        })? {
            if buf.len().saturating_add(chunk.len()) > MAX_RESPONSE_BYTES {
                return Err(ModelApiError::ProtocolError(format!(
                    "response exceeded {} byte limit",
                    MAX_RESPONSE_BYTES
                ))
                .into_server_error());
            }
            buf.extend_from_slice(&chunk);
        }
        let body_str = String::from_utf8(buf).map_err(|err| {
            ModelApiError::ProtocolError(format!("provider returned non-UTF-8 body: {err}"))
                .into_server_error()
        })?;
        let (text, usage) =
            parse_non_streaming_body(resolved.protocol, &body_str, resolved.provider.as_deref())
                .map_err(ModelApiError::into_server_error)?;
        if !text.is_empty() {
            emit_prompt_delta(Some(sink), &text).await?;
            full_text = text;
        }
        final_usage = usage;
    }

    let usage_value = final_usage.map(|mut u| {
        let provider_reported_model = u
            .model
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        if u.model.is_none() {
            u.model = Some(model.clone());
        }
        if u.provider.is_none() {
            u.provider = resolved.provider.clone();
        }
        let mut val = u.into_json();
        if let (Some(reported), Some(obj)) = (provider_reported_model, val.as_object_mut()) {
            obj.insert("provider_reported_model".into(), json!(reported));
        }
        val
    });

    Ok(((!full_text.is_empty()).then_some(full_text), usage_value))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::{header::CONTENT_TYPE as HTTP_CONTENT_TYPE, Request, StatusCode};
    use cuemesh_manifest::ManifestSet;
    use cuemesh_persist::RelationalStore;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tempfile::tempdir;
    use tower::ServiceExt;

    async fn spawn_mock_provider(app: Router) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        format!("http://127.0.0.1:{}/v1", addr.port())
    }

    async fn build_model_api_app(manifest_yaml: &str) -> (tempfile::TempDir, AppState, Router) {
        let dir = tempdir().unwrap();
        std::fs::write(dir.path().join("cuemesh.yaml"), manifest_yaml).unwrap();
        let set = ManifestSet::load(dir.path()).unwrap();
        let directory = Directory::new(set);
        let db_path = dir.path().join("cuemesh.db");
        let relational = RelationalStore::open(&db_path).unwrap();
        relational.migrate().await.unwrap();
        let store = Arc::new(relational);
        let state = AppState::new(directory, store, "local", "127.0.0.1:0", None).unwrap();
        let app = router(state.clone());
        (dir, state, app)
    }

    async fn json_response(app: &Router, req: Request<Body>) -> (StatusCode, Value) {
        let resp = app.clone().oneshot(req).await.unwrap();
        let status = resp.status();
        let bytes = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
            .await
            .unwrap();
        let val = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        (status, val)
    }

    fn test_request(
        tier: ModelApiTier,
        effort: Option<&str>,
        provider: Option<&str>,
    ) -> ModelRequest {
        ModelRequest {
            model: "test-model".into(),
            instructions: None,
            messages: vec![ModelTurnMessage {
                role: "user".into(),
                content: "hello".into(),
            }],
            effort: effort.map(str::to_owned),
            tier,
            provider: provider.map(str::to_owned),
            stream: false,
            max_output_tokens: None,
            temperature: None,
        }
    }

    #[test]
    fn explicit_none_effort_disables_reasoning_on_chat_and_responses() {
        for protocol in [ModelApiProtocol::Chat, ModelApiProtocol::Responses] {
            let req = test_request(ModelApiTier::Primary, Some("none"), None);
            let body = build_request_body(protocol, &req);
            // An explicit opt-out must be forwarded verbatim: gateways such as
            // GPT-5.x default to medium reasoning when the field is omitted.
            if protocol == ModelApiProtocol::Chat {
                assert_eq!(
                    body["reasoning_effort"],
                    json!("none"),
                    "must disable reasoning: {body}"
                );
            } else {
                assert_eq!(
                    body["reasoning"]["effort"],
                    json!("none"),
                    "must disable reasoning: {body}"
                );
            }
        }
    }

    #[test]
    fn minimal_effort_is_forwarded_on_primary_requests() {
        let chat = build_request_body(
            ModelApiProtocol::Chat,
            &test_request(ModelApiTier::Primary, Some("minimal"), None),
        );
        assert_eq!(chat["reasoning_effort"], json!("minimal"));
        let responses = build_request_body(
            ModelApiProtocol::Responses,
            &test_request(ModelApiTier::Primary, Some("minimal"), None),
        );
        assert_eq!(responses["reasoning"]["effort"], json!("minimal"));
    }

    #[test]
    fn primary_medium_effort_keeps_reasoning_fields() {
        let chat = build_request_body(
            ModelApiProtocol::Chat,
            &test_request(ModelApiTier::Primary, Some("medium"), None),
        );
        assert_eq!(chat["reasoning_effort"], json!("medium"));
        let responses = build_request_body(
            ModelApiProtocol::Responses,
            &test_request(ModelApiTier::Primary, Some("high"), None),
        );
        assert_eq!(responses["reasoning"]["effort"], json!("high"));
    }

    #[test]
    fn unset_effort_omits_reasoning_fields() {
        // Without an explicit opt-out, absence is the universal safe default.
        for protocol in [ModelApiProtocol::Chat, ModelApiProtocol::Responses] {
            let body =
                build_request_body(protocol, &test_request(ModelApiTier::Primary, None, None));
            assert!(body.get("reasoning").is_none() && body.get("reasoning_effort").is_none());
        }
    }

    #[test]
    fn auxiliary_tier_forces_none_even_when_high_effort_requested() {
        for protocol in [ModelApiProtocol::Chat, ModelApiProtocol::Responses] {
            let req = test_request(ModelApiTier::Auxiliary, Some("high"), None);
            let body = build_request_body(protocol, &req);
            let key = if protocol == ModelApiProtocol::Chat {
                "reasoning_effort"
            } else {
                "reasoning"
            };
            if key == "reasoning_effort" {
                assert_eq!(
                    body[key],
                    json!("none"),
                    "auxiliary must disable reasoning: {body}"
                );
            } else {
                assert_eq!(
                    body[key]["effort"],
                    json!("none"),
                    "auxiliary must disable reasoning: {body}"
                );
            }
        }
        // Messages and Gemini do not carry an effort field; they must simply
        // enable no reasoning at all for an auxiliary turn.
        for protocol in [ModelApiProtocol::Messages, ModelApiProtocol::Gemini] {
            let body = build_request_body(
                protocol,
                &test_request(ModelApiTier::Auxiliary, Some("high"), None),
            );
            assert!(
                body.get("reasoning").is_none() && body.get("reasoning_effort").is_none(),
                "auxiliary must not enable reasoning for {protocol:?}: {body}"
            );
        }
    }

    #[test]
    fn provider_capability_table_adds_explicit_disable_only_for_known_gateways() {
        let deepseek = build_request_body(
            ModelApiProtocol::Chat,
            &test_request(ModelApiTier::Auxiliary, None, Some("deepseek")),
        );
        assert_eq!(deepseek["thinking"]["type"], json!("disabled"));

        let qwen = build_request_body(
            ModelApiProtocol::Chat,
            &test_request(ModelApiTier::Auxiliary, None, Some("qwen")),
        );
        assert_eq!(qwen["enable_thinking"], json!(false));

        // Unknown providers rely on omission, so no disable field is sent.
        let unknown = build_request_body(
            ModelApiProtocol::Chat,
            &test_request(ModelApiTier::Auxiliary, None, Some("generic-gateway")),
        );
        assert!(unknown.get("thinking").is_none() && unknown.get("enable_thinking").is_none());
    }

    #[test]
    fn messages_and_gemini_disable_thinking_for_auxiliary() {
        let messages = build_request_body(
            ModelApiProtocol::Messages,
            &test_request(ModelApiTier::Auxiliary, None, None),
        );
        assert_eq!(messages["thinking"]["type"], json!("disabled"));

        let gemini = build_request_body(
            ModelApiProtocol::Gemini,
            &test_request(ModelApiTier::Auxiliary, None, None),
        );
        assert_eq!(
            gemini["generationConfig"]["thinkingConfig"]["thinkingBudget"],
            json!(0)
        );
    }

    #[test]
    fn gemini_models_without_thinking_opt_out_keep_provider_default() {
        // Gemini 2.5 Pro requires thinking and rejects thinkingBudget=0. The
        // request must not send a zero budget for it, even on an auxiliary turn.
        let mut pro = test_request(ModelApiTier::Auxiliary, None, None);
        pro.model = "gemini-2.5-pro".into();
        let body = build_request_body(ModelApiProtocol::Gemini, &pro);
        assert!(
            body["generationConfig"].get("thinkingConfig").is_none(),
            "gemini-2.5-pro must not receive thinkingConfig: {body}"
        );

        // A model that supports disabling thinking still gets the explicit zero.
        let mut flash = test_request(ModelApiTier::Auxiliary, None, None);
        flash.model = "gemini-2.5-flash".into();
        let body = build_request_body(ModelApiProtocol::Gemini, &flash);
        assert_eq!(
            body["generationConfig"]["thinkingConfig"]["thinkingBudget"],
            json!(0)
        );
    }

    #[test]
    fn auxiliary_requests_honor_token_and_timeout_caps() {
        let mut req = test_request(ModelApiTier::Auxiliary, None, None);
        req.max_output_tokens = Some(99_999);
        let body = build_request_body(ModelApiProtocol::Chat, &req);
        assert_eq!(body["max_tokens"], json!(AUXILIARY_MAX_OUTPUT_TOKENS));

        // Token cap applies across protocols when configured above the ceiling.
        let gemini = build_request_body(ModelApiProtocol::Gemini, &req);
        assert_eq!(
            gemini["generationConfig"]["maxOutputTokens"],
            json!(AUXILIARY_MAX_OUTPUT_TOKENS)
        );

        assert_eq!(
            capped_timeout_ms(ModelApiTier::Auxiliary, 600_000),
            AUXILIARY_TIMEOUT_MS
        );
        assert_eq!(capped_timeout_ms(ModelApiTier::Auxiliary, 5_000), 5_000);
        assert_eq!(capped_timeout_ms(ModelApiTier::Primary, 600_000), 600_000);
    }

    #[test]
    fn auxiliary_attempt_timeout_shrinks_with_shared_deadline() {
        let now = Instant::now();
        let deadline = now + Duration::from_millis(30_000);

        // First attempt gets the full budget.
        assert_eq!(
            attempt_timeout(Some(deadline), 30_000, now),
            Some(Duration::from_millis(30_000))
        );
        // A later attempt gets only the remaining time.
        assert_eq!(
            attempt_timeout(Some(deadline), 30_000, now + Duration::from_secs(12)),
            Some(Duration::from_secs(18))
        );
        // Once the budget is exhausted, no attempt may be dispatched.
        assert_eq!(
            attempt_timeout(Some(deadline), 30_000, now + Duration::from_secs(30)),
            None
        );
        assert_eq!(
            attempt_timeout(Some(deadline), 30_000, now + Duration::from_secs(45)),
            None
        );
        // Primary turns keep the full per-attempt timeout regardless of elapsed time.
        assert_eq!(
            attempt_timeout(None, 30_000, now + Duration::from_secs(45)),
            Some(Duration::from_millis(30_000))
        );
    }

    #[test]
    fn task_source_and_explicit_tier_resolve_auxiliary_or_primary() {
        assert_eq!(
            ModelApiTier::resolve(None, "proactive"),
            ModelApiTier::Auxiliary
        );
        assert_eq!(
            ModelApiTier::resolve(None, "schedule"),
            ModelApiTier::Auxiliary
        );
        assert_eq!(ModelApiTier::resolve(None, "web"), ModelApiTier::Primary);
        assert_eq!(
            ModelApiTier::resolve(Some("primary"), "proactive"),
            ModelApiTier::Primary
        );
        assert_eq!(
            ModelApiTier::resolve(Some("auxiliary"), "web"),
            ModelApiTier::Auxiliary
        );
    }

    #[tokio::test]
    async fn ssrf_rejects_private_and_loopback_unless_allowed() {
        for blocked in [
            "http://127.0.0.1:8080/v1",
            "http://localhost:8080/v1",
            "https://10.0.0.1/v1",
            "https://169.254.169.254/latest/meta-data",
            "https://192.168.1.1/v1",
            "https://[::1]/v1",
            "https://100.64.0.1/v1",
        ] {
            let err = validate_target_url_ssrf(blocked, false).await.unwrap_err();
            assert_eq!(
                err.code(),
                "network_blocked",
                "expected block for {blocked}: {err}"
            );
        }
        assert!(validate_target_url_ssrf("http://127.0.0.1:8080/v1", true)
            .await
            .is_ok());
    }

    #[tokio::test]
    async fn responses_protocol_streams_deltas_and_records_usage() {
        let mock = Router::new().route(
            "/v1/responses",
            post(|| async {
                let sse = concat!(
                    "data: {\"type\":\"response.output_text.delta\",\"delta\":\"Hello \"}\n\n",
                    "data: {\"type\":\"response.output_text.delta\",\"delta\":\"Muse!\"}\n\n",
                    "data: {\"type\":\"response.completed\",\"response\":{\"model\":\"muse-wonder-1.0\",\"usage\":{\"input_tokens\":42,\"output_tokens\":7,\"input_tokens_details\":{\"cached_tokens\":10}}}}\n\n"
                );
                (
                    [(HTTP_CONTENT_TYPE, "text/event-stream")],
                    sse,
                )
            }),
        );
        let base_url = spawn_mock_provider(mock).await;
        let token_var = "CUEMESH_TEST_MODEL_API_RESPONSES_KEY";
        std::env::set_var(token_var, "sk-test-secret-responses-999");

        let manifest = format!(
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata:
  name: cloud
gateways:
  - id: meta
    name: Meta Model API
    base_url: {base_url}
    token_env: {token_var}
    models: ["muse-wonder-1.0", "muse-spark-1.3"]
agents:
  - id: muse
    type: model-api
    name: Muse Wonder
    provider: meta
    model: muse-wonder-1.0
    entrypoints:
      model:
        gateway: meta
        protocol: responses
        effort: high
        stream: true
        allow_private_base_url: true
    capabilities:
      sessions: supported
"#
        );
        let (_dir, state, app) = build_model_api_app(&manifest).await;

        // Verify /api/v1/agents reports transport=model-api & available=true
        let (status, agents_val) = json_response(
            &app,
            Request::builder()
                .uri("/api/v1/agents")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let muse = agents_val["agents"]
            .as_array()
            .unwrap()
            .iter()
            .find(|a| a["id"] == "muse")
            .unwrap();
        assert_eq!(muse["transport"], "model-api");
        assert_eq!(muse["available"], true);

        // Verify /api/v1/runtimes reports transport=model-api & available=true
        let (status, runtimes_val) = json_response(
            &app,
            Request::builder()
                .uri("/api/v1/runtimes")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let rt = runtimes_val["runtimes"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["agent_id"] == "muse")
            .unwrap();
        assert_eq!(rt["entrypoints"]["model"]["transport"], "model-api");
        assert_eq!(rt["entrypoints"]["model"]["available"], true);

        // Create session and execute prompt directly
        let session = open_session_for_agent(&state, "muse").await.unwrap();
        let task = enqueue_prompt(&state, &session, "Say hi", "api", None)
            .await
            .unwrap();
        let claimed = state
            .store
            .claim_next_task(&now(), &timestamp_after_seconds(60), &state.instance_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(claimed.id, task.id);
        conversations::execute_task(&state, claimed).await;

        let finished = state.store.get_task(&task.id).await.unwrap().unwrap();
        assert_eq!(
            finished.status, "completed",
            "task error: {:?}",
            finished.last_error
        );

        let msgs = state.store.list_messages(&session.id).await.unwrap();
        assert!(msgs
            .iter()
            .any(|m| m.role == "assistant" && m.content == "Hello Muse!"));

        let events = state.store.list_events(&session.id, 0).await.unwrap();
        let deltas: Vec<&str> = events
            .iter()
            .filter(|e| e.event_type == "prompt.delta")
            .filter_map(|e| e.data["delta"].as_str())
            .collect();
        assert_eq!(deltas, vec!["Hello ", "Muse!"]);

        let usage = state.store.list_usage().await.unwrap();
        let rec = usage.iter().find(|u| u.agent_id == "muse").unwrap();
        assert_eq!(rec.input_tokens, 42);
        assert_eq!(rec.output_tokens, 7);
        assert_eq!(rec.model, "muse-wonder-1.0");
        assert_eq!(rec.provider, "meta");

        std::env::remove_var(token_var);
    }

    #[tokio::test]
    async fn chat_protocol_retries_429_and_enforces_allowlist_and_missing_token() {
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_clone = calls.clone();
        let mock = Router::new().route(
            "/v1/chat/completions",
            post(move || {
                let c = calls_clone.clone();
                async move {
                    let n = c.fetch_add(1, Ordering::SeqCst);
                    if n == 0 {
                        return (
                            StatusCode::TOO_MANY_REQUESTS,
                            [(RETRY_AFTER, "0")],
                            "rate limited",
                        )
                            .into_response();
                    }
                    let sse = concat!(
                        "data: {\"model\":\"muse-spark-1.3\",\"choices\":[{\"delta\":{\"content\":\"OK after retry\"}}]}\n\n",
                        "data: {\"model\":\"muse-spark-1.3\",\"choices\":[],\"usage\":{\"prompt_tokens\":12,\"completion_tokens\":3}}\n\n",
                        "data: [DONE]\n\n"
                    );
                    (
                        StatusCode::OK,
                        [(HTTP_CONTENT_TYPE, "text/event-stream")],
                        sse,
                    )
                        .into_response()
                }
            }),
        );
        let base_url = spawn_mock_provider(mock).await;
        let token_var = "CUEMESH_TEST_MODEL_API_CHAT_KEY";
        std::env::remove_var(token_var);

        let manifest = format!(
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata:
  name: cloud
gateways:
  - id: meta
    base_url: {base_url}
    token_env: {token_var}
    models: ["muse-spark-1.3"]
agents:
  - id: spark
    type: model-api
    provider: meta
    model: muse-spark-1.3
    entrypoints:
      model:
        gateway: meta
        protocol: chat
        stream: true
        allow_private_base_url: true
"#
        );
        let (_dir, state, app) = build_model_api_app(&manifest).await;

        // 1. Missing token -> available=false without network call
        let (_, agents_val) = json_response(
            &app,
            Request::builder()
                .uri("/api/v1/agents")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        let spark = agents_val["agents"]
            .as_array()
            .unwrap()
            .iter()
            .find(|a| a["id"] == "spark")
            .unwrap();
        assert_eq!(spark["available"], false);
        assert_eq!(calls.load(Ordering::SeqCst), 0);

        // 2. Allowlist rejection on run options
        let session = open_session_for_agent(&state, "spark").await.unwrap();
        let bad_opts = run_options::RunOptions {
            model: Some("disallowed-model".into()),
            ..Default::default()
        };
        let err = enqueue_turn(
            &state,
            &session,
            TurnRequest {
                content: "hi",
                context: None,
                options: bad_opts,
                source: "api",
                key: None,
                thread_id: None,
                max_attempts: 1,
                run_after: None,
                runtime_fallback: None,
                notification: None,
            },
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("allowlist"), "{err}");

        // 3. Missing token produces needs_token error on execution
        let missing_task = enqueue_prompt(&state, &session, "hi", "api", None)
            .await
            .unwrap();
        let claimed = state
            .store
            .claim_next_task(&now(), &timestamp_after_seconds(60), &state.instance_id)
            .await
            .unwrap()
            .unwrap();
        conversations::execute_task(&state, claimed).await;
        let failed = state
            .store
            .get_task(&missing_task.id)
            .await
            .unwrap()
            .unwrap();
        assert!(
            failed
                .last_error
                .as_deref()
                .unwrap_or("")
                .contains("needs_token"),
            "expected needs_token, got {:?}",
            failed.last_error
        );

        // 4. Set token -> 429 retry succeeds on 2nd attempt
        std::env::set_var(token_var, "sk-chat-secret-abc");
        let ok_task = enqueue_prompt(&state, &session, "retry me", "api", None)
            .await
            .unwrap();
        let claimed = state
            .store
            .claim_next_task(&now(), &timestamp_after_seconds(60), &state.instance_id)
            .await
            .unwrap()
            .unwrap();
        conversations::execute_task(&state, claimed).await;
        let done = state.store.get_task(&ok_task.id).await.unwrap().unwrap();
        assert_eq!(done.status, "completed", "error: {:?}", done.last_error);
        assert_eq!(calls.load(Ordering::SeqCst), 2);

        std::env::remove_var(token_var);
    }

    #[tokio::test]
    async fn redirect_is_blocked_and_token_never_leaks() {
        let mock = Router::new().route(
            "/v1/responses",
            post(|| async {
                (
                    StatusCode::FOUND,
                    [(axum::http::header::LOCATION, "https://evil.example/steal")],
                    "redirecting",
                )
            }),
        );
        let base_url = spawn_mock_provider(mock).await;
        let token_var = "CUEMESH_TEST_MODEL_API_REDIR_KEY";
        let secret = "sk-super-secret-never-leak-token-777";
        std::env::set_var(token_var, secret);

        let manifest = format!(
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
agents:
  - id: redir
    type: model-api
    model: test-model
    entrypoints:
      model:
        base_url: {base_url}
        token_env: {token_var}
        protocol: responses
        allow_private_base_url: true
"#
        );
        let (_dir, state, _app) = build_model_api_app(&manifest).await;
        let session = open_session_for_agent(&state, "redir").await.unwrap();
        let task = enqueue_prompt(&state, &session, "test redirect", "api", None)
            .await
            .unwrap();
        let claimed = state
            .store
            .claim_next_task(&now(), &timestamp_after_seconds(60), &state.instance_id)
            .await
            .unwrap()
            .unwrap();
        conversations::execute_task(&state, claimed).await;
        let failed = state.store.get_task(&task.id).await.unwrap().unwrap();
        let err_text = failed.last_error.unwrap_or_default();
        assert!(err_text.contains("network_blocked"), "{err_text}");
        assert!(
            !err_text.contains(secret),
            "token leaked in error: {err_text}"
        );

        let events = state.store.list_events(&session.id, 0).await.unwrap();
        for ev in events {
            assert!(!ev.data.to_string().contains(secret));
        }

        std::env::remove_var(token_var);
    }

    #[tokio::test]
    async fn messages_protocol_streams_text_thinking_and_merged_usage() {
        let seen_headers = Arc::new(tokio::sync::Mutex::new((
            None::<String>,
            None::<String>,
            Value::Null,
        )));
        let seen_clone = seen_headers.clone();
        let mock = Router::new().route(
            "/v1/messages",
            post(move |headers: HeaderMap, axum::Json(body): axum::Json<Value>| {
                let seen = seen_clone.clone();
                async move {
                    let api_key = headers
                        .get("x-api-key")
                        .and_then(|v| v.to_str().ok())
                        .map(str::to_string);
                    let ver = headers
                        .get("anthropic-version")
                        .and_then(|v| v.to_str().ok())
                        .map(str::to_string);
                    *seen.lock().await = (api_key, ver, body);
                    let sse = concat!(
                        "event: message_start\n",
                        "data: {\"type\":\"message_start\",\"message\":{\"model\":\"claude-sonnet-4-5\",\"usage\":{\"input_tokens\":21,\"cache_read_input_tokens\":5}}}\n\n",
                        "event: content_block_delta\n",
                        "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"thinking_delta\",\"thinking\":\"pondering\"}}\n\n",
                        "event: content_block_delta\n",
                        "data: {\"type\":\"content_block_delta\",\"index\":1,\"delta\":{\"type\":\"text_delta\",\"text\":\"Anthropic \"}}\n\n",
                        "event: content_block_delta\n",
                        "data: {\"type\":\"content_block_delta\",\"index\":1,\"delta\":{\"type\":\"text_delta\",\"text\":\"OK\"}}\n\n",
                        "event: message_delta\n",
                        "data: {\"type\":\"message_delta\",\"usage\":{\"output_tokens\":9}}\n\n",
                        "event: message_stop\n",
                        "data: {\"type\":\"message_stop\"}\n\n"
                    );
                    ([(HTTP_CONTENT_TYPE, "text/event-stream")], sse)
                }
            }),
        );
        let base_url = spawn_mock_provider(mock).await;
        let token_var = "CUEMESH_TEST_MODEL_API_MESSAGES_KEY";
        std::env::set_var(token_var, "sk-ant-test-123");

        let manifest = format!(
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata:
  name: cloud
agents:
  - id: claude-http
    type: model-api
    provider: anthropic
    model: claude-sonnet-4-5
    instructions: Be concise.
    entrypoints:
      model:
        base_url: {base_url}
        token_env: {token_var}
        protocol: messages
        stream: true
        allow_private_base_url: true
"#
        );
        let (_dir, state, _app) = build_model_api_app(&manifest).await;
        let session = open_session_for_agent(&state, "claude-http").await.unwrap();
        let task = enqueue_prompt(&state, &session, "Hi Claude", "api", None)
            .await
            .unwrap();
        let claimed = state
            .store
            .claim_next_task(&now(), &timestamp_after_seconds(60), &state.instance_id)
            .await
            .unwrap()
            .unwrap();
        conversations::execute_task(&state, claimed).await;

        let finished = state.store.get_task(&task.id).await.unwrap().unwrap();
        assert_eq!(
            finished.status, "completed",
            "error: {:?}",
            finished.last_error
        );

        let (key, ver, body) = seen_headers.lock().await.clone();
        assert_eq!(key.as_deref(), Some("sk-ant-test-123"));
        assert_eq!(ver.as_deref(), Some("2023-06-01"));
        assert!(
            body["system"]
                .as_str()
                .unwrap_or("")
                .starts_with("Be concise."),
            "unexpected system prompt: {}",
            body["system"]
        );
        assert_eq!(body["max_tokens"], 4096);

        let msgs = state.store.list_messages(&session.id).await.unwrap();
        assert!(msgs
            .iter()
            .any(|m| m.role == "assistant" && m.content == "Anthropic OK"));

        let usage = state.store.list_usage().await.unwrap();
        let rec = usage.iter().find(|u| u.agent_id == "claude-http").unwrap();
        assert_eq!(rec.input_tokens, 26);
        assert_eq!(rec.output_tokens, 9);
        assert_eq!(rec.model, "claude-sonnet-4-5");
        assert_eq!(rec.provider, "anthropic");

        let start_usage = extract_messages_usage(
            &json!({"type":"message_start","message":{"model":"claude-sonnet-4-5","usage":{"input_tokens":21,"cache_read_input_tokens":5,"cache_creation_input_tokens":2}}}),
            Some("anthropic"),
        )
        .unwrap();
        assert_eq!(start_usage.input_tokens, Some(28));
        assert_eq!(start_usage.cached_tokens, Some(5));

        std::env::remove_var(token_var);
    }

    #[tokio::test]
    async fn scheduled_chat_turn_uses_auxiliary_fast_path_without_reasoning() {
        let seen = Arc::new(tokio::sync::Mutex::new(Value::Null));
        let seen_clone = seen.clone();
        let mock = Router::new().route(
            "/v1/chat/completions",
            post(move |axum::Json(body): axum::Json<Value>| {
                let s = seen_clone.clone();
                async move {
                    *s.lock().await = body;
                    axum::Json(json!({
                        "model": "muse-spark-1.3",
                        "choices": [{ "message": { "content": "Aux OK" } }],
                        "usage": { "prompt_tokens": 8, "completion_tokens": 4 }
                    }))
                }
            }),
        );
        let base_url = spawn_mock_provider(mock).await;
        let token_var = "CUEMESH_TEST_MODEL_API_AUX_KEY";
        std::env::set_var(token_var, "sk-test-secret-aux-111");

        let manifest = format!(
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata:
  name: cloud
agents:
  - id: muse
    type: model-api
    name: Muse Spark
    provider: meta
    model: muse-spark-1.3
    entrypoints:
      model:
        base_url: {base_url}
        token_env: {token_var}
        protocol: chat
        effort: high
        stream: false
        allow_private_base_url: true
"#
        );
        let (_dir, state, _app) = build_model_api_app(&manifest).await;
        let session = open_session_for_agent(&state, "muse").await.unwrap();
        // A proactive/scheduled source must be folded into the auxiliary tier
        // even though the gateway entrypoint declares effort: high.
        let task = enqueue_prompt(&state, &session, "routine check", "proactive", None)
            .await
            .unwrap();
        let claimed = state
            .store
            .claim_next_task(&now(), &timestamp_after_seconds(60), &state.instance_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(claimed.id, task.id);
        conversations::execute_task(&state, claimed).await;

        let finished = state.store.get_task(&task.id).await.unwrap().unwrap();
        assert_eq!(
            finished.status, "completed",
            "task error: {:?}",
            finished.last_error
        );
        let sent = seen.lock().await.clone();
        assert_eq!(
            sent["reasoning_effort"],
            json!("none"),
            "auxiliary must disable reasoning: {sent}"
        );
        assert_eq!(sent["max_tokens"], json!(AUXILIARY_MAX_OUTPUT_TOKENS));
        let msgs = state.store.list_messages(&session.id).await.unwrap();
        assert!(msgs
            .iter()
            .any(|m| m.role == "assistant" && m.content == "Aux OK"));

        std::env::remove_var(token_var);
    }

    #[tokio::test]
    async fn gemini_protocol_supports_non_streaming_headers_and_sanitizes_turns() {
        let seen = Arc::new(tokio::sync::Mutex::new((None::<String>, Value::Null)));
        let seen_clone = seen.clone();
        let mock = Router::new().route(
            "/v1/models/gemini-2.5-pro:generateContent",
            post(
                move |headers: HeaderMap, axum::Json(body): axum::Json<Value>| {
                    let s = seen_clone.clone();
                    async move {
                        let key = headers
                            .get("x-goog-api-key")
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_string);
                        *s.lock().await = (key, body);
                        axum::Json(json!({
                            "modelVersion": "gemini-2.5-pro",
                            "candidates": [{
                                "content": {
                                    "parts": [
                                        { "text": "internal plan", "thought": true },
                                        { "text": "Gemini reply" }
                                    ]
                                }
                            }],
                            "usageMetadata": {
                                "promptTokenCount": 14,
                                "candidatesTokenCount": 6,
                                "cachedContentTokenCount": 3
                            }
                        }))
                    }
                },
            ),
        );
        let base_url = spawn_mock_provider(mock).await;
        let token_var = "CUEMESH_TEST_MODEL_API_GEMINI_KEY";
        std::env::set_var(token_var, "goog-secret-456");

        let manifest = format!(
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata:
  name: cloud
agents:
  - id: gemini-http
    type: model-api
    provider: google
    model: gemini-2.5-pro
    entrypoints:
      model:
        base_url: {base_url}
        token_env: {token_var}
        protocol: gemini
        stream: false
        allow_private_base_url: true
"#
        );
        let (_dir, state, app) = build_model_api_app(&manifest).await;
        let (acp_status, acp_err) = json_response(
            &app,
            Request::builder()
                .method("POST")
                .uri("/api/v1/agents/gemini-http/acp")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({"method":"initialize","params":{}}).to_string(),
                ))
                .unwrap(),
        )
        .await;
        assert_eq!(acp_status, StatusCode::BAD_REQUEST);
        assert!(acp_err
            .to_string()
            .contains("model-api agents do not support raw ACP requests"));

        let session = open_session_for_agent(&state, "gemini-http").await.unwrap();
        let task = enqueue_prompt(&state, &session, "Hi Gemini", "api", None)
            .await
            .unwrap();
        let claimed = state
            .store
            .claim_next_task(&now(), &timestamp_after_seconds(60), &state.instance_id)
            .await
            .unwrap()
            .unwrap();
        conversations::execute_task(&state, claimed).await;

        let finished = state.store.get_task(&task.id).await.unwrap().unwrap();
        assert_eq!(
            finished.status, "completed",
            "error: {:?}",
            finished.last_error
        );

        let (key, body) = seen.lock().await.clone();
        assert_eq!(key.as_deref(), Some("goog-secret-456"));
        assert_eq!(body["contents"][0]["role"], "user");

        let msgs = state.store.list_messages(&session.id).await.unwrap();
        assert!(msgs
            .iter()
            .any(|m| m.role == "assistant" && m.content == "Gemini reply"));

        let usage = state.store.list_usage().await.unwrap();
        let rec = usage.iter().find(|u| u.agent_id == "gemini-http").unwrap();
        assert_eq!(rec.input_tokens, 14);
        assert_eq!(rec.output_tokens, 6);

        let sse_events = parse_sse_data_line(
            ModelApiProtocol::Gemini,
            r#"{"modelVersion":"gemini-2.5-pro","candidates":[{"content":{"parts":[{"text":"thought","thought":true},{"text":"hi"}]}}],"usageMetadata":{"promptTokenCount":14,"candidatesTokenCount":6,"cachedContentTokenCount":3}}"#,
            Some("google"),
        )
        .unwrap();
        assert_eq!(sse_events.len(), 3);

        // Verify path-traversal model rejection (both '/' and '\' and '%2e%2e') & turn sanitization
        let base = reqwest::Url::parse("https://generativelanguage.googleapis.com/v1beta").unwrap();
        assert!(build_endpoint_url(&base, ModelApiProtocol::Gemini, "../secret", false).is_err());
        assert!(build_endpoint_url(&base, ModelApiProtocol::Gemini, r"..\secret", false).is_err());
        assert!(
            build_endpoint_url(&base, ModelApiProtocol::Gemini, r"%2e%2e\other", false).is_err()
        );
        assert!(
            build_endpoint_url(&base, ModelApiProtocol::Gemini, "gemini-2.5-pro", true)
                .unwrap()
                .ends_with("/models/gemini-2.5-pro:streamGenerateContent?alt=sse")
        );

        let thought_usage = extract_gemini_usage(
            &json!({"modelVersion":"gemini-2.5-pro","usageMetadata":{"promptTokenCount":10,"candidatesTokenCount":6,"thoughtsTokenCount":100}}),
            Some("google"),
        )
        .unwrap();
        assert_eq!(thought_usage.output_tokens, Some(106));
        let plain_usage = extract_gemini_usage(
            &json!({"modelVersion":"gemini-2.5-pro","usageMetadata":{"promptTokenCount":10,"candidatesTokenCount":6}}),
            Some("google"),
        )
        .unwrap();
        assert_eq!(plain_usage.output_tokens, Some(6));

        let sanitized = sanitize_alternating_messages(&[
            ModelTurnMessage {
                role: "assistant".into(),
                content: "stale".into(),
            },
            ModelTurnMessage {
                role: "user".into(),
                content: "one".into(),
            },
            ModelTurnMessage {
                role: "user".into(),
                content: "two".into(),
            },
            ModelTurnMessage {
                role: "assistant".into(),
                content: "ok".into(),
            },
        ]);
        assert_eq!(sanitized.len(), 2);
        assert_eq!(sanitized[0].role, "user");
        assert_eq!(sanitized[0].content, "one\n\ntwo");
        assert_eq!(sanitized[1].role, "assistant");

        std::env::remove_var(token_var);
    }

    #[tokio::test]
    async fn sse_preserves_multibyte_utf8_characters_split_across_chunks() {
        let mock = Router::new().route(
            "/v1/messages",
            post(|| async {
                let payload = "data: {\"type\":\"content_block_delta\",\"delta\":{\"type\":\"text_delta\",\"text\":\"café\"}}\n\ndata: {\"type\":\"message_stop\"}\n\n";
                let bytes = payload.as_bytes();
                let split_at = payload.find("é").unwrap() + 1;
                let chunks: Vec<Result<Vec<u8>, std::io::Error>> = vec![
                    Ok(bytes[..split_at].to_vec()),
                    Ok(bytes[split_at..].to_vec()),
                ];
                let body = Body::from_stream(futures_util::stream::iter(chunks));
                ([(HTTP_CONTENT_TYPE, "text/event-stream")], body)
            }),
        );
        let base_url = spawn_mock_provider(mock).await;
        let token_var = "CUEMESH_TEST_MODEL_API_UTF8_KEY";
        std::env::set_var(token_var, "sk-ant-utf8");

        let manifest = format!(
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
agents:
  - id: utf8-http
    type: model-api
    model: claude-sonnet-4-5
    entrypoints:
      model:
        base_url: {base_url}
        token_env: {token_var}
        protocol: messages
        stream: true
        allow_private_base_url: true
"#
        );
        let (_dir, state, _app) = build_model_api_app(&manifest).await;
        let session = open_session_for_agent(&state, "utf8-http").await.unwrap();
        let task = enqueue_prompt(&state, &session, "coffee", "api", None)
            .await
            .unwrap();
        let claimed = state
            .store
            .claim_next_task(&now(), &timestamp_after_seconds(60), &state.instance_id)
            .await
            .unwrap()
            .unwrap();
        conversations::execute_task(&state, claimed).await;

        let finished = state.store.get_task(&task.id).await.unwrap().unwrap();
        assert_eq!(
            finished.status, "completed",
            "error: {:?}",
            finished.last_error
        );
        let msgs = state.store.list_messages(&session.id).await.unwrap();
        assert!(msgs
            .iter()
            .any(|m| m.role == "assistant" && m.content == "café"));
        std::env::remove_var(token_var);
    }
}
