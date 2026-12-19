//! Native model protocols on an already authorized, pinned gateway connection.
//! The caller supplies the exact destination and a no-redirect, timeout-bound client.

use super::{usage::Attempt, Route};
use axum::{
    http::{header, HeaderMap, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use serde_json::{json, Value};

mod sse;
#[cfg(test)]
mod tests;

const MAX_JSON: usize = 8 * 1024 * 1024;

// A credential can serve multiple apps. Stored provider objects have no
// workspace provenance, so require inline content and client-managed history.
pub(super) fn references_stored_resource(value: &Value) -> bool {
    match value {
        Value::Array(items) => items.iter().any(references_stored_resource),
        Value::Object(obj) => {
            obj.get("type").is_some_and(|t| t == "item_reference")
                || obj.get("audio").and_then(|v| v.get("id")).is_some()
                || obj.iter().any(|(key, item)| {
                    (matches!(key.as_str(), "file_id" | "file_ids" | "vector_store_id" | "vector_store_ids" | "container_id" | "audio_id")
                        && !item.is_null())
                        || references_stored_resource(item)
                })
        }
        _ => false,
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Api {
    Chat,
    Responses,
    Messages,
}

impl Api {
    fn resolve(route: &Route) -> Option<Self> {
        match (route.protocol.as_str(), route.capability.as_str()) {
            ("openai", "chat.completions") => Some(Self::Chat),
            ("openai", "responses") => Some(Self::Responses),
            ("anthropic", "messages") => Some(Self::Messages),
            _ => None,
        }
    }

    fn error(self, status: StatusCode) -> Value {
        let kind = match status.as_u16() {
            401 => "authentication_error",
            403 => "permission_error",
            404 => "not_found_error",
            413 => "request_too_large",
            429 => "rate_limit_error",
            400..=499 => "invalid_request_error",
            529 => "overloaded_error",
            _ => "api_error",
        };
        let message = match status {
            StatusCode::BAD_REQUEST => "Invalid or unsupported model request",
            StatusCode::GATEWAY_TIMEOUT => "Upstream model timed out",
            _ => "Model request failed",
        };
        if self == Self::Messages {
            json!({"type":"error","error":{"type":kind,"message":message}})
        } else {
            json!({"error":{"type":kind,"message":message,"code":kind,"param":null}})
        }
    }

    // Only client-executed tools. A model grant must not authorize remote MCP
    // servers, provider-managed tools, or access to another caller's stored turns.
    fn prepare(self, body: &mut Value, route: &Route) -> Result<bool, StatusCode> {
        let invalid = StatusCode::BAD_REQUEST;
        if references_stored_resource(body) {
            return Err(invalid);
        }
        let fields = body.as_object_mut().ok_or(invalid)?;
        if fields.get("model").and_then(Value::as_str) != Some(&route.alias)
            || [
                "previous_response_id",
                "conversation",
                "prompt",
                "mcp_servers",
                "fallbacks",
                "models",
                "provider",
                "container",
                "web_search_options",
            ]
            .iter()
            .any(|key| fields.get(*key).is_some_and(|v| !v.is_null()))
            || ["background", "store"]
                .iter()
                .any(|key| fields.get(*key).is_some_and(|v| !v.is_null() && v != false))
        {
            return Err(invalid);
        }
        if let Some(tools) = fields.get("tools").filter(|v| !v.is_null()) {
            for tool in tools.as_array().ok_or(invalid)? {
                let kind = tool.get("type").and_then(Value::as_str);
                let allowed = match self {
                    Self::Messages => {
                        matches!(kind, None | Some("custom")) && tool.get("name").is_some()
                    }
                    _ => matches!(kind, Some("function" | "custom")),
                };
                if !allowed {
                    return Err(invalid);
                }
            }
        }
        let stream = match fields.get("stream") {
            Some(Value::Bool(value)) => *value,
            None | Some(Value::Null) => false,
            _ => return Err(invalid),
        };
        if self == Self::Responses {
            fields.insert("store".into(), Value::Bool(false));
            if fields
                .get("input")
                .and_then(Value::as_array)
                .is_some_and(|items| items.iter().any(|item| item["type"] == "item_reference"))
            {
                return Err(invalid);
            }
        }
        if self == Self::Chat && stream {
            let options = fields.entry("stream_options").or_insert(json!({}));
            if options.is_null() {
                *options = json!({});
            }
            options
                .as_object_mut()
                .ok_or(invalid)?
                .entry("include_usage")
                .or_insert(Value::Bool(true));
        }
        fields.insert("model".into(), Value::String(route.model.clone()));
        Ok(stream)
    }

    fn request(
        self,
        route: &Route,
        headers: &HeaderMap,
        stream: bool,
    ) -> Result<reqwest::RequestBuilder, StatusCode> {
        let request = route
            .client
            .post(&route.url)
            .header(header::CONTENT_TYPE, "application/json")
            .header(
                header::ACCEPT,
                if stream {
                    "text/event-stream"
                } else {
                    "application/json"
                },
            );
        if self != Self::Messages {
            return Ok(request.bearer_auth(&route.secret));
        }
        let mut key = HeaderValue::from_str(&route.secret).map_err(|_| StatusCode::BAD_GATEWAY)?;
        key.set_sensitive(true);
        let version = headers
            .get("anthropic-version")
            .cloned()
            .unwrap_or_else(|| HeaderValue::from_static("2023-06-01"));
        Ok(request
            .header("x-api-key", key)
            .header("anthropic-version", version))
    }
}

pub(super) async fn forward(
    route: Route,
    headers: HeaderMap,
    body: Value,
    mut attempt: Attempt,
) -> Response {
    let Some(api) = Api::resolve(&route) else {
        attempt.discard();
        let status = StatusCode::BAD_REQUEST;
        let expected = if route.capability == "messages" {
            Api::Messages
        } else {
            Api::Chat
        };
        return (status, Json(expected.error(status))).into_response();
    };
    let attempt_id = attempt.id().to_owned();
    let mut response = dispatch(api, route, headers, body, attempt).await;
    if let Ok(value) = attempt_id.parse() {
        response.headers_mut().insert("x-cuemesh-attempt", value);
    }
    response
}

async fn dispatch(
    api: Api,
    route: Route,
    headers: HeaderMap,
    body: Value,
    mut attempt: Attempt,
) -> Response {
    let result = send(api, &route, &headers, body, &mut attempt).await;
    let response = match result {
        Ok((upstream, true)) => return sse::forward(api, route, upstream, attempt),
        Ok((upstream, false)) => read_json(upstream, &route, &mut attempt).await,
        Err(status) => Err(status),
    };
    if attempt.active() {
        attempt.finish(response.is_ok()).await;
    }
    let (status, json) = response.unwrap_or_else(|status| (status, api.error(status)));
    (status, [(header::CACHE_CONTROL, "no-store")], Json(json)).into_response()
}

async fn send(
    api: Api,
    route: &Route,
    headers: &HeaderMap,
    mut body: Value,
    attempt: &mut Attempt,
) -> Result<(reqwest::Response, bool), StatusCode> {
    let stream = api
        .prepare(&mut body, route)
        .inspect_err(|_| attempt.discard())?;
    let bytes = serde_json::to_vec(&body).map_err(|_| StatusCode::BAD_REQUEST)?;
    let request = api.request(route, headers, stream)?;
    attempt.input_bytes(bytes.len());
    let response = request.body(bytes).send().await.map_err(transport_error)?;
    let status = response.status();
    if status.is_client_error() || status.is_server_error() {
        // Provider diagnostics may contain secrets and request excerpts. Never
        // drain an unbounded error body or propagate arbitrary response headers.
        return Err(status);
    }
    let expected = if stream {
        "text/event-stream"
    } else {
        "application/json"
    };
    let mime = response
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split(';').next())
        .unwrap_or_default()
        .trim();
    if !status.is_success() || !mime.eq_ignore_ascii_case(expected) {
        return Err(StatusCode::BAD_GATEWAY);
    }
    Ok((response, stream))
}

fn transport_error(error: reqwest::Error) -> StatusCode {
    if error.is_timeout() {
        StatusCode::GATEWAY_TIMEOUT
    } else {
        StatusCode::BAD_GATEWAY
    }
}

async fn read_json(
    mut upstream: reqwest::Response,
    route: &Route,
    attempt: &mut Attempt,
) -> Result<(StatusCode, Value), StatusCode> {
    let invalid = StatusCode::BAD_GATEWAY;
    let mut bytes = Vec::new();
    while let Some(chunk) = upstream.chunk().await.map_err(transport_error)? {
        attempt.output_bytes(chunk.len());
        if bytes.len() + chunk.len() > MAX_JSON {
            return Err(invalid);
        }
        bytes.extend_from_slice(&chunk);
    }
    let mut json: Value = serde_json::from_slice(&bytes).map_err(|_| invalid)?;
    Tokens::default().observe(&json, attempt);
    normalize(&mut json, route)?;
    Ok((upstream.status(), json))
}

fn normalize(json: &mut Value, route: &Route) -> Result<(), StatusCode> {
    if !json.is_object()
        || !json["error"].is_null()
        || !json["response"]["error"].is_null()
        || matches!(
            json["type"].as_str(),
            Some("error" | "response.failed" | "response.cancelled")
        )
        || matches!(json["status"].as_str(), Some("failed" | "cancelled"))
        || contains_secret(json, &route.secret)
    {
        return Err(StatusCode::BAD_GATEWAY);
    }
    for path in ["/model", "/message/model", "/response/model"] {
        if let Some(model) = json.pointer_mut(path) {
            *model = Value::String(route.alias.clone());
        }
    }
    Ok(())
}

fn contains_secret(value: &Value, key: &str) -> bool {
    let matches = |s: &str| !key.is_empty() && (s == key || (key.len() >= 8 && s.contains(key)));
    match value {
        Value::String(s) => matches(s),
        Value::Object(fields) => fields
            .iter()
            .any(|(k, v)| matches(k) || contains_secret(v, key)),
        Value::Array(items) => items.iter().any(|v| contains_secret(v, key)),
        _ => false,
    }
}

// Anthropic reports cache reads and writes separately from input_tokens.
// message_delta may carry only the cumulative output count.
#[derive(Default)]
struct Tokens {
    input: u64,
    read: u64,
    created: u64,
    output: u64,
}

impl Tokens {
    fn observe(&mut self, value: &Value, attempt: &mut Attempt) {
        let Some(usage) = ["/usage", "/message/usage", "/response/usage"]
            .into_iter()
            .find_map(|path| value.pointer(path).and_then(Value::as_object))
        else {
            return;
        };
        let count = |field: &str| usage.get(field).and_then(Value::as_u64);
        if ![
            "input_tokens",
            "output_tokens",
            "prompt_tokens",
            "completion_tokens",
            "cache_read_input_tokens",
            "cache_creation_input_tokens",
        ]
        .iter()
        .any(|name| count(name).is_some())
        {
            return;
        }
        self.input = count("prompt_tokens")
            .or_else(|| count("input_tokens"))
            .unwrap_or(self.input);
        self.output = count("completion_tokens")
            .or_else(|| count("output_tokens"))
            .unwrap_or(self.output);
        self.read = count("cache_read_input_tokens").unwrap_or(self.read);
        self.created = count("cache_creation_input_tokens").unwrap_or(self.created);
        let input = self
            .input
            .saturating_add(self.read)
            .saturating_add(self.created);
        attempt.usage(input, self.output, count("cost_micros"));
    }
}
