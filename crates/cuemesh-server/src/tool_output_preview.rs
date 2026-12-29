//! Bounded previews for large CueMesh-managed DCC-MCP tool output.
//!
//! A verbose textual tool result (for example a Blender batch-export log) is
//! stored once as a run-linked artifact in a dedicated store that the general
//! artifact endpoints cannot enumerate, and is replaced in the model-facing
//! result by a deterministic, bounded preview plus a capability-bearing
//! artifact reference. The full text is read back by artifact id through
//! bounded line/character ranges; events carry only the reference, so reconnect
//! and replay never replay the log.

use crate::artifacts::store::{ArtifactStore, ArtifactStoreError};
use crate::artifacts::types::{ArtifactCapabilities, ArtifactFileInput, PublishArtifactRequest};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fmt;
use subtle::ConstantTimeEq;
use uuid::Uuid;

/// Model-facing character budget. Outputs at or below this size are returned
/// verbatim; larger outputs are replaced by a bounded head+tail preview.
pub(crate) const PREVIEW_CHARS: usize = 4000;
/// Maximum number of lines one range read may return.
pub(crate) const MAX_RANGE_LINES: usize = 400;
/// Hard cap on characters returned by one range read. A single compact JSON
/// line can hold megabytes, so bounding lines alone is not sufficient.
pub(crate) const MAX_RANGE_CHARS: usize = 8000;
/// Artifact file holding the sanitized full text.
pub(crate) const TOOL_OUTPUT_FILE: &str = "tool-output.txt";
/// Capability key marking an artifact as a stored tool output.
const TOOL_OUTPUT_CAPABILITY: &str = "cuemesh.tool_output";

/// Stable, capability-bearing reference to the full sanitized tool output.
/// Possession of `read_token` authorizes a range read; the token is emitted
/// only to the session that produced the output, through its trace event.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub(crate) struct ToolOutputRef {
    pub(crate) id: String,
    pub(crate) version: i64,
    pub(crate) file: String,
    pub(crate) sha256: String,
    pub(crate) bytes: usize,
    pub(crate) chars: usize,
    pub(crate) session_id: Option<String>,
    pub(crate) run_id: String,
    pub(crate) read_token: String,
}

#[derive(Debug)]
pub(crate) enum ToolOutputError {
    Forbidden,
    NotFound,
    InvalidRequest(String),
    Storage(String),
}

impl fmt::Display for ToolOutputError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Forbidden => write!(f, "forbidden"),
            Self::NotFound => write!(f, "tool output artifact not found"),
            Self::InvalidRequest(message) => write!(f, "invalid request: {message}"),
            Self::Storage(message) => write!(f, "storage failure: {message}"),
        }
    }
}

impl From<ArtifactStoreError> for ToolOutputError {
    fn from(error: ArtifactStoreError) -> Self {
        match error {
            ArtifactStoreError::NotFound(_) => Self::NotFound,
            ArtifactStoreError::InvalidRequest(message) => Self::InvalidRequest(message),
            ArtifactStoreError::VersionConflict { .. } | ArtifactStoreError::Storage(_) => {
                Self::Storage(error.to_string())
            }
        }
    }
}

/// Bounded range-read parameters. `char_offset` continues a line that was cut
/// by the character budget on a previous page; both boundaries are inclusive.
pub(crate) struct ToolOutputRange<'a> {
    pub(crate) id: &'a str,
    pub(crate) session_id: &'a str,
    pub(crate) read_token: &'a str,
    pub(crate) file: Option<&'a str>,
    pub(crate) start_line: usize,
    pub(crate) end_line: usize,
    pub(crate) char_offset: usize,
}

/// Result of applying the bounded-output policy to one tool text.
pub(crate) struct BoundedToolOutput {
    pub(crate) text: String,
    pub(crate) artifact_ref: Option<ToolOutputRef>,
    pub(crate) artifact_unavailable: bool,
    pub(crate) bounded: bool,
}

/// Per-field model-facing budget for structured JSON results. Small fields
/// (status, counts, receipts, paging markers) stay verbatim; only oversized
/// fields are replaced by a bounded preview.
const FIELD_BUDGET_CHARS: usize = 2000;
/// Shared total budget for the serialized structured copy. Every string draws
/// from the same pool, so many individually-small fields (e.g. 64 x 1,999
/// chars) cannot inflate the model-facing value beyond this bound.
const STRUCTURED_BUDGET_CHARS: usize = 8000;
/// Short scalar strings (statuses, request ids, paging markers, names) are
/// receipts: keep them verbatim even after the shared budget is spent so
/// machine-readable fields survive regardless of key ordering.
const RECEIPT_CHAR_LIMIT: usize = 128;

/// Result of bounding a structured JSON tool result. The `value` stays valid
/// JSON so receipt/count fields remain machine-parseable.
pub(crate) struct BoundedToolValue {
    pub(crate) text: String,
    pub(crate) value: Value,
    pub(crate) artifact_ref: Option<ToolOutputRef>,
    pub(crate) artifact_unavailable: bool,
    pub(crate) bounded: bool,
}

/// Remove terminal escape sequences and non-printing control characters, and
/// mask credential-shaped pairs in both `key=value` and JSON `"key":"value"`
/// forms. Producer-side secret markers are applied later by `Stream::complete`.
pub(crate) fn sanitize_tool_text(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut chars = input.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\u{1b}' {
            match chars.peek().copied() {
                Some('[') => {
                    chars.next();
                    // CSI: consume parameter/intermediate bytes through the final byte.
                    while let Some(next) = chars.next() {
                        if ('@'..='~').contains(&next) {
                            break;
                        }
                    }
                }
                Some(']') => {
                    chars.next();
                    // OSC: terminate on BEL or ST (ESC \).
                    let mut escaped = false;
                    while let Some(next) = chars.next() {
                        if next == '\u{7}' || (escaped && next == '\\') {
                            break;
                        }
                        escaped = next == '\u{1b}';
                    }
                }
                _ => {}
            }
            continue;
        }
        if ch.is_control() && !matches!(ch, '\n' | '\r' | '\t') {
            continue;
        }
        out.push(ch);
    }
    // Run quote-aware JSON/assignment redaction first so whitespace-bearing
    // quoted values (e.g. `password="first second"`) are redacted completely
    // before the whitespace-delimited fallback pass runs.
    crate::redact_secrets(&redact_json_secrets(&out))
}

/// ASCII case-insensitive substring search on a UTF-8 string. Returns the
/// byte offset of the first match at or after `from`.
fn find_ci(haystack: &str, needle: &str, from: usize) -> Option<usize> {
    if needle.is_empty() || from > haystack.len() {
        return None;
    }
    let h = haystack.as_bytes();
    let n = needle.as_bytes();
    if n.len() > h.len() {
        return None;
    }
    (from..=h.len() - n.len()).find(|&i| {
        h[i..i + n.len()]
            .iter()
            .zip(n)
            .all(|(a, b)| a.eq_ignore_ascii_case(b))
    })
}

/// Mask credential-shaped pairs in compact JSON tool output that the
/// whitespace-delimited `redact_secrets` pass does not cover:
///   - `"api_key": "value"` / `"API_KEY":"value"` (case-insensitive key names)
///   - `key=value` embedded inside any JSON string value, e.g.
///     `{"name":"api_key=EXAMPLE_ONLY"}`.
fn redact_json_secrets(input: &str) -> String {
    let mut out = input.to_string();
    for key in crate::stream_privacy::KEYS {
        // 1. JSON object keys: `"Key" : "value"` -> `"Key":"[REDACTED]"`.
        let needle = format!("\"{key}\"");
        let mut cursor = 0;
        while let Some(start) = find_ci(&out, &needle, cursor) {
            let after_key = start + needle.len();
            let rest = &out[after_key..];
            let Some(colon_tail) = rest.trim_start().strip_prefix(':') else {
                cursor = after_key;
                continue;
            };
            let value_start = after_key
                + (rest.len() - rest.trim_start().len())
                + 1
                + (colon_tail.len() - colon_tail.trim_start().len());
            let bytes = out.as_bytes();
            if value_start >= bytes.len() || bytes[value_start] != b'"' {
                cursor = after_key;
                continue;
            }
            let mut end = value_start + 1;
            while end < bytes.len() {
                if bytes[end] == b'\\' {
                    end += 2;
                    continue;
                }
                if bytes[end] == b'"' {
                    break;
                }
                end += 1;
            }
            if end >= bytes.len() {
                cursor = after_key;
                continue;
            }
            out.replace_range(value_start..=end, "\"[REDACTED]\"");
            cursor = value_start + "\"[REDACTED]\"".len();
        }

        // 2. `key=value` inside any string: mask the full value (including
        // quoted values containing whitespace and JSON-escaped `\"...\"` values).
        let needle = format!("{key}=");
        let mut cursor = 0;
        while let Some(start) = find_ci(&out, &needle, cursor) {
            let value_start = start + needle.len();
            if out[value_start..].starts_with("[REDACTED]")
                || out[value_start..].starts_with("\"[REDACTED]\"")
                || out[value_start..].starts_with("'[REDACTED]'")
                || out[value_start..].starts_with("\\\"[REDACTED]\\\"")
            {
                cursor = value_start;
                continue;
            }
            let bytes = out.as_bytes();
            let (end, replacement) = if bytes.get(value_start) == Some(&b'"') {
                let mut pos = value_start + 1;
                while pos < bytes.len() {
                    if bytes[pos] == b'\\' {
                        pos = (pos + 2).min(bytes.len());
                        continue;
                    }
                    if bytes[pos] == b'"' || bytes[pos] == b'\n' || bytes[pos] == b'\r' {
                        break;
                    }
                    pos += 1;
                }
                if bytes.get(pos) == Some(&b'"') {
                    (pos + 1, "\"[REDACTED]\"")
                } else {
                    (pos, "\"[REDACTED]\"")
                }
            } else if bytes.get(value_start) == Some(&b'\'') {
                let mut pos = value_start + 1;
                while pos < bytes.len() {
                    if bytes[pos] == b'\\' {
                        pos = (pos + 2).min(bytes.len());
                        continue;
                    }
                    if bytes[pos] == b'\'' || bytes[pos] == b'\n' || bytes[pos] == b'\r' {
                        break;
                    }
                    pos += 1;
                }
                if bytes.get(pos) == Some(&b'\'') {
                    (pos + 1, "'[REDACTED]'")
                } else {
                    (pos, "'[REDACTED]'")
                }
            } else if bytes.get(value_start) == Some(&b'\\')
                && bytes.get(value_start + 1) == Some(&b'"')
            {
                let mut pos = value_start + 2;
                while pos < bytes.len() {
                    if bytes[pos] == b'\\' && bytes.get(pos + 1) == Some(&b'"') {
                        pos += 2;
                        break;
                    }
                    if bytes[pos] == b'\\' {
                        pos = (pos + 2).min(bytes.len());
                        continue;
                    }
                    if bytes[pos] == b'\n' || bytes[pos] == b'\r' {
                        break;
                    }
                    pos += 1;
                }
                (pos, "\\\"[REDACTED]\\\"")
            } else {
                let mut pos = value_start;
                while pos < out.len() {
                    let ch = out.as_bytes()[pos];
                    if ch == b'\\' {
                        pos = (pos + 2).min(out.len());
                        continue;
                    }
                    if matches!(
                        ch,
                        b' ' | b'\t' | b'\n' | b'\r' | b'"' | b'\'' | b',' | b'}' | b']'
                    ) {
                        break;
                    }
                    pos += 1;
                }
                (pos, "[REDACTED]")
            };
            out.replace_range(value_start..end, replacement);
            cursor = value_start + replacement.len();
        }
    }
    out
}

/// Deterministic head+tail preview. Logs usually state the outcome at the top
/// and the failing item at the bottom; keeping both halves preserves the
/// signal while bounding model-visible bytes.
fn bounded_preview(text: &str) -> String {
    bounded_preview_with_budget(text, PREVIEW_CHARS)
}

fn bounded_preview_with_budget(text: &str, budget: usize) -> String {
    let total = text.chars().count();
    if total <= budget {
        return text.to_string();
    }
    let half = budget / 2;
    let head: String = text.chars().take(half).collect();
    let tail: String = text.chars().skip(total - half).collect();
    let omitted = total - budget;
    format!("{head}\n… [{omitted} characters omitted] …\n{tail}")
}

fn preview_with_reference(text: &str, reference: &ToolOutputRef) -> String {
    format!(
        "{}\n\n[output truncated; full sanitized text stored as artifact {} v{} file '{}' ({} bytes, sha256 {}); read with artifact id, session id and read_token {}]",
        bounded_preview(text),
        reference.id,
        reference.version,
        reference.file,
        reference.bytes,
        reference.sha256,
        reference.read_token
    )
}

fn preview_unavailable(text: &str) -> String {
    format!(
        "{}\n\n[output truncated; artifact unavailable: storage failed]",
        bounded_preview(text)
    )
}

/// Persist the sanitized full text as a run-linked artifact. Inline text is
/// used deliberately: no host path and no host-admin authority is involved.
/// A random read token is bound to the artifact and returned in the reference;
/// only its digest is stored, so enumerating artifacts never grants a read.
pub(crate) fn persist_tool_output(
    store: &ArtifactStore,
    session_id: Option<&str>,
    run_id: &str,
    full_text: &str,
    base_url: &str,
) -> Result<ToolOutputRef, ArtifactStoreError> {
    let id = format!("toolout_{}", Uuid::new_v4().simple());
    let read_token = Uuid::new_v4().simple().to_string();
    let read_token_sha256 = hex::encode(Sha256::digest(read_token.as_bytes()));
    let mut files = BTreeMap::new();
    files.insert(
        TOOL_OUTPUT_FILE.to_string(),
        Some(ArtifactFileInput::Text {
            text: full_text.to_string(),
        }),
    );
    let mut capabilities = ArtifactCapabilities::new();
    capabilities.insert(
        TOOL_OUTPUT_CAPABILITY.to_string(),
        json!({
            "kind": "dcc_tool_log",
            "session_id": session_id,
            "run_id": run_id,
            "read_token_sha256": read_token_sha256,
        }),
    );
    let manifest = store.publish(
        PublishArtifactRequest {
            id: Some(id.clone()),
            title: Some("DCC tool output".to_string()),
            html: Some(format!(
                "<!doctype html><html><head><title>DCC tool output</title></head><body><a href=\"{TOOL_OUTPUT_FILE}\">Full tool output</a></body></html>"
            )),
            files,
            capabilities: Some(capabilities),
            job_id: Some(run_id.to_string()),
            ..Default::default()
        },
        base_url,
    )?;
    let entry = manifest.files.get(TOOL_OUTPUT_FILE).ok_or_else(|| {
        ArtifactStoreError::Storage("tool output file missing after publish".into())
    })?;
    Ok(ToolOutputRef {
        id,
        version: manifest.summary.version,
        file: TOOL_OUTPUT_FILE.to_string(),
        sha256: entry.sha256.clone(),
        bytes: entry.size_bytes,
        chars: full_text.chars().count(),
        session_id: session_id.map(str::to_string),
        run_id: run_id.to_string(),
        read_token,
    })
}

/// Apply the bounded-output policy. `privacy` is the producer's redaction
/// stream (`Stream::new(&state)` in production), so host secrets and gateway
/// capability markers are removed before anything is persisted. Passing the
/// store as a `Result` lets a storage failure still yield a bounded preview.
pub(crate) fn bound_tool_output(
    store: Result<ArtifactStore, ArtifactStoreError>,
    session_id: Option<&str>,
    run_id: &str,
    base_url: &str,
    raw_text: &str,
    privacy: &crate::stream_privacy::Stream<'_>,
) -> BoundedToolOutput {
    if raw_text.chars().count() <= PREVIEW_CHARS {
        return BoundedToolOutput {
            text: raw_text.to_string(),
            artifact_ref: None,
            artifact_unavailable: false,
            bounded: false,
        };
    }
    let sanitized = privacy.complete(&sanitize_tool_text(raw_text));
    match store
        .and_then(|store| persist_tool_output(&store, session_id, run_id, &sanitized, base_url))
    {
        Ok(reference) => BoundedToolOutput {
            text: preview_with_reference(&sanitized, &reference),
            artifact_ref: Some(reference),
            artifact_unavailable: false,
            bounded: true,
        },
        Err(_) => BoundedToolOutput {
            text: preview_unavailable(&sanitized),
            artifact_ref: None,
            artifact_unavailable: true,
            bounded: true,
        },
    }
}

/// Bound and sanitize command execution output for structured receipts.
/// Unlike `bound_tool_output`, short outputs are still sanitized so ANSI
/// escapes and credentials never enter event summaries, and the summary omits
/// inline artifact prose because the receipt carries `log_artifact` separately.
pub(crate) fn bound_command_output(
    store: Result<ArtifactStore, ArtifactStoreError>,
    session_id: Option<&str>,
    run_id: &str,
    base_url: &str,
    raw_text: &str,
    privacy: &crate::stream_privacy::Stream<'_>,
    summary_chars: usize,
) -> BoundedToolOutput {
    let sanitized = privacy.complete(&sanitize_tool_text(raw_text));
    if sanitized.chars().count() <= summary_chars {
        return BoundedToolOutput {
            text: sanitized,
            artifact_ref: None,
            artifact_unavailable: false,
            bounded: false,
        };
    }
    match store
        .and_then(|store| persist_tool_output(&store, session_id, run_id, &sanitized, base_url))
    {
        Ok(reference) => BoundedToolOutput {
            text: bounded_preview_with_budget(&sanitized, summary_chars),
            artifact_ref: Some(reference),
            artifact_unavailable: false,
            bounded: true,
        },
        Err(_) => BoundedToolOutput {
            text: bounded_preview_with_budget(&sanitized, summary_chars),
            artifact_ref: None,
            artifact_unavailable: true,
            bounded: true,
        },
    }
}

/// Bound a structured JSON tool result without breaking its envelope. The full
/// sanitized JSON is persisted; only oversized string fields and oversized
/// arrays are replaced in the model-facing copy, so status, error codes,
/// receipts, counts and paging markers stay valid and machine-parseable.
pub(crate) fn bound_tool_value(
    store: Result<ArtifactStore, ArtifactStoreError>,
    session_id: Option<&str>,
    run_id: &str,
    base_url: &str,
    value: &Value,
    privacy: &crate::stream_privacy::Stream<'_>,
) -> BoundedToolValue {
    let raw_text = value.to_string();
    if raw_text.chars().count() <= PREVIEW_CHARS {
        return BoundedToolValue {
            text: raw_text,
            value: value.clone(),
            artifact_ref: None,
            artifact_unavailable: false,
            bounded: false,
        };
    }

    // Redact the structured value recursively BEFORE serializing. Running the
    // whitespace-delimited `redact_secrets` over serialized JSON can swallow
    // the rest of the document (e.g. a `key=value` inside a string); parsing
    // that back and falling back to `value.clone()` would leak plaintext keys.
    // Redacting the Value directly keeps the JSON valid at every step.
    let sanitized = redact_value(value, privacy);
    let full_text = sanitized.to_string();
    let mut budget = STRUCTURED_BUDGET_CHARS;
    let small = bound_json_value(&sanitized, &mut budget);
    let model_text = small.to_string();
    match store
        .and_then(|store| persist_tool_output(&store, session_id, run_id, &full_text, base_url))
    {
        Ok(reference) => BoundedToolValue {
            text: preview_with_reference(&model_text, &reference),
            value: small,
            artifact_ref: Some(reference),
            artifact_unavailable: false,
            bounded: true,
        },
        Err(_) => BoundedToolValue {
            text: preview_unavailable(&model_text),
            value: small,
            artifact_ref: None,
            artifact_unavailable: true,
            bounded: true,
        },
    }
}

/// Recursively redact a structured value without ever breaking its JSON shape.
/// - Object keys matching a sensitive name (case-insensitive) have their entire
///   non-null value replaced with `[REDACTED]` (numbers, bools, objects and
///   arrays included).
/// - String values are stripped of control characters and passed through the
///   producer privacy stream; embedded `key=value` pairs are masked too.
/// Arrays and nested objects are traversed recursively.
pub(crate) fn redact_value(value: &Value, privacy: &crate::stream_privacy::Stream<'_>) -> Value {
    match value {
        Value::Object(map) => {
            let mut out = serde_json::Map::with_capacity(map.len());
            for (key, child) in map {
                let sensitive = crate::stream_privacy::KEYS
                    .iter()
                    .any(|name| name.eq_ignore_ascii_case(key));
                let sanitized = if sensitive {
                    // Redact the entire value under a sensitive key, not just
                    // strings: numbers, bools, objects and arrays can all carry
                    // credentials (e.g. `"api_key": 4839201`). Only explicit
                    // null is left untouched.
                    if child.is_null() {
                        Value::Null
                    } else {
                        json!("[REDACTED]")
                    }
                } else {
                    redact_value(child, privacy)
                };
                out.insert(key.clone(), sanitized);
            }
            Value::Object(out)
        }
        Value::Array(items) => {
            Value::Array(items.iter().map(|v| redact_value(v, privacy)).collect())
        }
        Value::String(text) => Value::String(redact_text_value(text, privacy)),
        other => other.clone(),
    }
}

/// Sanitize one JSON string value: strip escape/control characters, mask
/// credential pairs, then apply the producer's secret-marker redaction.
fn redact_text_value(text: &str, privacy: &crate::stream_privacy::Stream<'_>) -> String {
    let clean: String = text
        .chars()
        .filter(|c| !c.is_control() || matches!(c, '\n' | '\r' | '\t'))
        .collect();
    privacy.complete(&crate::redact_secrets(&redact_json_secrets(&clean)))
}

/// Recursively shrink only oversized fields; keep the JSON envelope valid.
/// `budget` is shared across the whole value so the serialized structured copy
/// stays bounded even with many large fields or array elements. Scalar
/// receipts (status, counts, flags, paging markers) are small and always fit.
fn bound_json_value(value: &Value, budget: &mut usize) -> Value {
    match value {
        Value::Object(map) => {
            let mut out = serde_json::Map::with_capacity(map.len());
            for (key, child) in map {
                out.insert(key.clone(), bound_json_field(child, budget));
            }
            Value::Object(out)
        }
        Value::Array(items) => {
            let mut out: Vec<Value> = Vec::new();
            for item in items.iter().take(64) {
                let bounded = bound_json_field(item, budget);
                out.push(bounded);
                if *budget == 0 {
                    break;
                }
            }
            if items.len() > out.len() {
                out.push(json!(format!(
                    "[{} more items omitted; see artifact]",
                    items.len() - out.len()
                )));
            }
            Value::Array(out)
        }
        other => bound_json_field(other, budget),
    }
}

fn bound_json_field(value: &Value, budget: &mut usize) -> Value {
    match value {
        Value::String(text) => {
            let len = text.chars().count();
            // Short scalar receipts (status, request_id, paging markers,
            // names) stay verbatim regardless of the shared budget so
            // machine-readable fields survive independent of key ordering.
            if len <= RECEIPT_CHAR_LIMIT {
                return value.clone();
            }
            // Every other string draws from the shared budget, even when it
            // is below the per-field cap. Otherwise many individually-small
            // strings (e.g. 64 x 1,999 chars) would bypass the budget and
            // inflate the model-facing copy to ~127 KB. Once the budget is
            // spent only a short omission marker remains.
            let allowance = (*budget).min(FIELD_BUDGET_CHARS);
            let preview = bounded_preview_with_budget(text, allowance);
            *budget = budget.saturating_sub(preview.chars().count());
            json!(preview)
        }
        Value::Object(_) | Value::Array(_) => bound_json_value(value, budget),
        other => other.clone(),
    }
}

/// Read a bounded line/character range of a stored tool output. The file is
/// resolved from the artifact's own file map, never from a caller path. Both
/// the bound session and the capability token carried by the reference are
/// required, so neither enumeration nor a guessed session id grants access.
pub(crate) fn read_tool_output_range(
    store: &ArtifactStore,
    params: &ToolOutputRange<'_>,
) -> Result<Value, ToolOutputError> {
    read_scoped_tool_output_range(store, params, None)
}

pub(crate) fn read_scoped_tool_output_range(
    store: &ArtifactStore,
    params: &ToolOutputRange<'_>,
    run: Option<&str>,
) -> Result<Value, ToolOutputError> {
    let manifest = store.read(params.id, None, false, "")?;
    let binding = manifest
        .summary
        .capabilities
        .get(TOOL_OUTPUT_CAPABILITY)
        .and_then(Value::as_object)
        .ok_or(ToolOutputError::Forbidden)?;
    if binding.get("session_id").and_then(Value::as_str) != Some(params.session_id)
        || run.is_some_and(|id| binding.get("run_id").and_then(Value::as_str) != Some(id))
    {
        return Err(ToolOutputError::Forbidden);
    }
    let expected = binding
        .get("read_token_sha256")
        .and_then(Value::as_str)
        .ok_or(ToolOutputError::Forbidden)?;
    let presented = hex::encode(Sha256::digest(params.read_token.as_bytes()));
    if expected.as_bytes().ct_eq(presented.as_bytes()).unwrap_u8() != 1 {
        return Err(ToolOutputError::Forbidden);
    }
    let file = params.file.unwrap_or(TOOL_OUTPUT_FILE);
    let entry = manifest.files.get(file).ok_or(ToolOutputError::NotFound)?;
    let bytes = store
        .read_blob(&entry.sha256)
        .map_err(ToolOutputError::from)?;
    let text = String::from_utf8_lossy(&bytes);
    let lines: Vec<&str> = text.lines().collect();
    let start = params.start_line.min(lines.len());
    // `end_line` is inclusive. Bound the requested span by both the line cap
    // and the available lines; a caller asking for a huge range still gets at
    // most MAX_RANGE_LINES lines even when those lines are empty (empty lines
    // consume no character budget).
    let end = params
        .end_line
        .saturating_add(1)
        .min(lines.len())
        .min(start.saturating_add(MAX_RANGE_LINES))
        .max(start);

    let mut page: Vec<String> = Vec::new();
    let mut budget = MAX_RANGE_CHARS;
    let mut index = start;
    let mut offset = params.char_offset;
    let mut truncated = false;
    // The actual last line emitted; reported back as the inclusive `end_line`
    // so callers can page forward even when the char budget cuts a page short.
    let mut last_line = start.saturating_sub(1);
    while index < end {
        let line: Vec<char> = lines[index].chars().collect();
        let slice: String = line.iter().skip(offset).copied().collect();
        let len = slice.chars().count();
        last_line = index;
        if len <= budget {
            page.push(slice);
            budget -= len;
            index += 1;
            offset = 0;
        } else {
            page.push(slice.chars().take(budget).collect());
            offset += budget;
            truncated = true;
            break;
        }
    }
    if !truncated {
        truncated = end < lines.len();
    }
    Ok(json!({
        "id": manifest.summary.id,
        "version": manifest.summary.version,
        "file": file,
        "start_line": start,
        "end_line": last_line,
        "total_lines": lines.len(),
        "lines": page,
        "truncated": truncated,
        "next_line": index,
        "next_char_offset": offset,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    fn privacy() -> crate::stream_privacy::Stream<'static> {
        crate::stream_privacy::Stream::default()
    }

    fn test_store() -> (tempfile::TempDir, ArtifactStore) {
        let tmp = tempdir().expect("tempdir");
        let store = ArtifactStore::open(tmp.path().to_path_buf()).expect("open store");
        (tmp, store)
    }

    fn persist(store: &ArtifactStore, text: &str) -> ToolOutputRef {
        persist_tool_output(store, Some("sess_1"), "run_1", text, "http://127.0.0.1")
            .expect("persist")
    }

    fn range<'a>(reference: &'a ToolOutputRef, start: usize, end: usize) -> ToolOutputRange<'a> {
        ToolOutputRange {
            id: &reference.id,
            session_id: "sess_1",
            read_token: &reference.read_token,
            file: None,
            start_line: start,
            end_line: end,
            char_offset: 0,
        }
    }

    fn long_log() -> String {
        let mut log = String::new();
        for i in 0..1200 {
            log.push_str(&format!("line {i:04}: exporting mesh\n"));
        }
        log.push_str("ERROR: item 1187 (chair_back) failed: non-manifold geometry\n");
        log
    }

    #[test]
    fn small_output_is_returned_verbatim_without_an_artifact() {
        let (_tmp, store) = test_store();
        let out = bound_tool_output(
            Ok(store),
            Some("sess_1"),
            "run_1",
            "http://127.0.0.1",
            "ok\n2 items",
            &privacy(),
        );
        assert!(!out.bounded);
        assert!(!out.artifact_unavailable);
        assert_eq!(out.text, "ok\n2 items");
        assert!(out.artifact_ref.is_none());
    }

    #[test]
    fn sanitize_strips_ansi_and_masks_both_secret_forms() {
        let raw = "\u{1b}[31mERROR\u{1b}[0m api_key=supersecret {\"token\": \"abc123\"} keep\n";
        let clean = sanitize_tool_text(raw);
        assert!(clean.starts_with("ERROR api_key=[REDACTED]"));
        assert!(!clean.contains("supersecret"));
        assert!(!clean.contains("abc123"));
        assert!(
            clean.contains("\"token\":\"[REDACTED]\"")
                || clean.contains("\"token\": \"[REDACTED]\"")
        );

        let quoted = sanitize_tool_text(
            "password=\"first second\" keep token='alpha beta' next {\"msg\":\"password=\\\"one two\\\"\"}",
        );
        assert!(!quoted.contains("first"), "leaked first: {quoted}");
        assert!(!quoted.contains("second"), "leaked second: {quoted}");
        assert!(!quoted.contains("alpha"), "leaked alpha: {quoted}");
        assert!(!quoted.contains("beta"), "leaked beta: {quoted}");
        assert!(
            !quoted.contains("one two"),
            "leaked escaped secret: {quoted}"
        );
        assert!(quoted.contains("keep"), "truncated non-secret: {quoted}");
        assert!(quoted.contains("next"), "truncated non-secret: {quoted}");
    }

    #[test]
    fn large_output_persists_artifact_and_bounds_text() {
        let (_tmp, store) = test_store();
        let log = long_log();
        let out = bound_tool_output(
            Ok(store),
            Some("sess_1"),
            "run_1",
            "http://127.0.0.1",
            &log,
            &privacy(),
        );
        assert!(out.bounded);
        assert!(!out.artifact_unavailable);
        let reference = out.artifact_ref.expect("artifact reference");
        assert_eq!(reference.chars, log.chars().count());
        assert_eq!(reference.session_id.as_deref(), Some("sess_1"));
        assert_eq!(reference.run_id, "run_1");
        assert!(out.text.contains(&reference.id));
        assert!(out.text.contains("read_token"));
        assert!(out.text.contains("characters omitted"));
        assert!(out.text.chars().count() < log.chars().count());
        assert!(out.text.contains("chair_back") || out.text.contains("ERROR"));
    }

    #[test]
    fn failure_excerpt_survives_reopening_the_artifact_store() {
        let (tmp, store) = test_store();
        let log = long_log();
        let result = bound_tool_output(
            Ok(store),
            Some("sess_1"),
            "run_1",
            "http://127.0.0.1",
            &log,
            &privacy(),
        );
        let reference = result.artifact_ref.expect("artifact reference");
        let (line, error) = log.lines().enumerate().last().unwrap();
        assert!(result.bounded && result.text.contains(error));
        let reopened = ArtifactStore::open(tmp.path().to_path_buf()).unwrap();
        let page = read_tool_output_range(&reopened, &range(&reference, line, line)).unwrap();
        assert_eq!(page["lines"], json!([error]));
        assert_eq!(reference.run_id, "run_1");
    }

    #[test]
    fn range_read_is_inclusive_and_caps_pages() {
        let (_tmp, store) = test_store();
        let reference = persist(&store, &long_log());
        // Inclusive: a single-line request returns exactly one line.
        let one = read_tool_output_range(&store, &range(&reference, 1200, 1200)).expect("one line");
        assert_eq!(one["start_line"], json!(1200));
        assert_eq!(one["end_line"], json!(1200));
        assert_eq!(one["lines"].as_array().unwrap().len(), 1);
        assert_eq!(
            one["lines"][0],
            json!("ERROR: item 1187 (chair_back) failed: non-manifold geometry")
        );
        // Both caps apply: never more than MAX_RANGE_LINES and never more than
        // MAX_RANGE_CHARS characters in one page.
        let capped =
            read_tool_output_range(&store, &range(&reference, 0, usize::MAX)).expect("capped");
        let page = capped["lines"].as_array().unwrap();
        assert!(page.len() <= MAX_RANGE_LINES);
        let total_chars: usize = page
            .iter()
            .map(|l| l.as_str().unwrap().chars().count())
            .sum();
        assert!(total_chars <= MAX_RANGE_CHARS);
        assert_eq!(capped["truncated"], json!(true));
    }

    #[test]
    fn single_huge_line_is_bounded_and_pageable_by_char_offset() {
        let (_tmp, store) = test_store();
        let mut huge = "x".repeat(MAX_RANGE_CHARS * 2 + 100);
        huge.push('\n');
        huge.push_str("tail-marker\n");
        let reference = persist(&store, &huge);
        let first = read_tool_output_range(&store, &range(&reference, 0, 0)).expect("first page");
        assert_eq!(first["lines"].as_array().unwrap().len(), 1);
        assert_eq!(
            first["lines"][0].as_str().unwrap().chars().count(),
            MAX_RANGE_CHARS
        );
        assert_eq!(first["truncated"], json!(true));
        assert_eq!(first["next_line"], json!(0));
        assert_eq!(first["next_char_offset"], json!(MAX_RANGE_CHARS));

        // Walk pages by (start_line, char_offset) until the trailing marker is
        // reached, proving a single oversized line is fully retrievable in
        // bounded pages.
        let mut line = 0usize;
        let mut offset = first["next_char_offset"].as_u64().unwrap() as usize;
        let mut seen = String::new();
        seen.push_str(first["lines"][0].as_str().unwrap());
        for _ in 0..8 {
            let mut params = range(&reference, line, line);
            params.char_offset = offset;
            let page = read_tool_output_range(&store, &params).expect("continuation page");
            let text = page["lines"][0].as_str().unwrap();
            seen.push_str(text);
            if text.contains("tail-marker") {
                break;
            }
            line = page["next_line"].as_u64().unwrap() as usize;
            offset = page["next_char_offset"].as_u64().unwrap() as usize;
        }
        assert!(
            seen.contains("tail-marker"),
            "continuation must reach the tail"
        );
        // Every source line is fully reconstructed across the bounded pages.
        // `lines()` drops the newline separators, so compare line-by-line.
        for expected_line in huge.lines() {
            assert!(
                seen.contains(expected_line),
                "missing line: {expected_line}"
            );
        }
    }

    #[test]
    fn another_session_or_missing_token_cannot_read_the_artifact() {
        let (_tmp, store) = test_store();
        let reference = persist(&store, &long_log());
        let mut wrong_session = range(&reference, 0, 0);
        wrong_session.session_id = "sess_2";
        assert!(matches!(
            read_tool_output_range(&store, &wrong_session),
            Err(ToolOutputError::Forbidden)
        ));
        let mut wrong_token = range(&reference, 0, 0);
        wrong_token.read_token = "guessed";
        assert!(matches!(
            read_tool_output_range(&store, &wrong_token),
            Err(ToolOutputError::Forbidden)
        ));
        let mut no_token = range(&reference, 0, 0);
        no_token.read_token = "";
        assert!(matches!(
            read_tool_output_range(&store, &no_token),
            Err(ToolOutputError::Forbidden)
        ));
    }

    #[test]
    fn storage_failure_keeps_a_bounded_preview_and_reports_unavailable() {
        let log = long_log();
        let failed = Err(ArtifactStoreError::Storage("simulated failure".into()));
        let out = bound_tool_output(
            failed,
            Some("sess_1"),
            "run_1",
            "http://127.0.0.1",
            &log,
            &privacy(),
        );
        assert!(out.bounded);
        assert!(out.artifact_unavailable);
        assert!(out.artifact_ref.is_none());
        assert!(out.text.contains("artifact unavailable"));
        assert!(out.text.chars().count() < log.chars().count());
    }

    #[test]
    fn many_empty_lines_still_respect_the_line_cap_and_end_line_is_accurate() {
        let (_tmp, store) = test_store();
        let reference = persist(&store, &"\n".repeat(5000));
        let page = read_tool_output_range(&store, &range(&reference, 0, usize::MAX)).expect("page");
        assert_eq!(page["lines"].as_array().unwrap().len(), MAX_RANGE_LINES);
        assert_eq!(page["end_line"], json!(MAX_RANGE_LINES - 1));
        assert_eq!(page["next_line"], json!(MAX_RANGE_LINES));
        assert_eq!(page["truncated"], json!(true));

        // A char-budget cut reports the line actually emitted, not the
        // requested end line.
        let mut huge = "x".repeat(MAX_RANGE_CHARS + 50);
        huge.push('\n');
        huge.push_str("second\n");
        let reference2 = persist(&store, &huge);
        let cut = read_tool_output_range(&store, &range(&reference2, 0, 1)).expect("cut");
        assert_eq!(cut["end_line"], json!(0), "cut happened on line 0");
        assert_eq!(cut["next_line"], json!(0));
        assert_eq!(cut["truncated"], json!(true));
    }

    #[test]
    fn redact_json_secrets_is_case_insensitive_and_covers_embedded_pairs() {
        let raw = r#"{"API_KEY":"SECRET1","Authorization":"Bearer X","objects":[{"name":"api_key=EXAMPLE_ONLY"}]}"#;
        let clean = sanitize_tool_text(raw);
        assert!(!clean.contains("SECRET1"));
        assert!(!clean.contains("Bearer X"));
        assert!(!clean.contains("EXAMPLE_ONLY"));
        assert!(clean.contains("[REDACTED]"));
    }

    #[test]
    fn structured_json_keeps_envelope_receipts_and_small_fields() {
        let (_tmp, store) = test_store();
        let mut objects: Vec<Value> = (0..500)
            .map(|i| json!({"name": format!("obj_{i:04}"), "type": "mesh"}))
            .collect();
        objects.push(json!({"name": "FAIL_ITEM", "type": "mesh"}));
        let value = json!({
            "status": "failed",
            "request_id": "req-42",
            "isError": false,
            "count": objects.len(),
            "objects": objects,
        });
        let out = bound_tool_value(
            Ok(store),
            Some("sess_1"),
            "run_1",
            "http://127.0.0.1",
            &value,
            &privacy(),
        );
        assert!(out.bounded);
        assert!(out.artifact_ref.is_some());
        // The structured copy stays valid JSON with receipt/count fields intact.
        assert_eq!(out.value["status"], json!("failed"));
        assert_eq!(out.value["request_id"], json!("req-42"));
        assert_eq!(out.value["isError"], json!(false));
        assert_eq!(out.value["count"], json!(501));
        assert!(out.value["objects"].as_array().unwrap().len() <= 65);
        assert!(out.text.contains("read_token"));
    }

    #[test]
    fn structured_value_redacts_embedded_secrets_without_dropping_fields() {
        let (_tmp, store) = test_store();
        // `api_key=MY_SECRET` is whitespace-delimited from a JSON quote, so a
        // naive redact_secrets over serialized JSON would swallow the tail.
        let mut objects: Vec<Value> = (0..500)
            .map(|i| json!({"name": format!("obj_{i:04}")}))
            .collect();
        objects.push(json!({"name": "note api_key=MY_SECRET \"q\" password=abc\\\"end"}));
        let value = json!({
            "status": "failed",
            "request_id": "req-secret",
            "count": objects.len(),
            "objects": objects,
        });
        let out = bound_tool_value(
            Ok(store.clone()),
            Some("sess_1"),
            "run_1",
            "http://127.0.0.1",
            &value,
            &privacy(),
        );
        assert!(out.bounded);
        // The returned structured JSON stays valid and keeps later fields.
        assert_eq!(out.value["status"], json!("failed"));
        assert_eq!(out.value["request_id"], json!("req-secret"));
        assert_eq!(out.value["count"], json!(501));
        assert!(out.value["objects"].as_array().unwrap().len() <= 65);
        // No plaintext secrets in either the model-facing payload or the text.
        assert!(!out.value.to_string().contains("MY_SECRET"));
        assert!(!out.value.to_string().contains("abc"));
        assert!(!out.text.contains("MY_SECRET"));
        assert!(!out.text.contains("abc\\\""));
        // The persisted full text is valid JSON, keeps all fields and is redacted.
        let reference = out.artifact_ref.expect("reference");
        let bytes = store.read_blob(&reference.sha256).expect("persisted blob");
        let persisted = String::from_utf8(bytes).expect("utf-8");
        let parsed: Value = serde_json::from_str(&persisted).expect("persisted JSON stays valid");
        assert_eq!(parsed["status"], json!("failed"));
        assert_eq!(parsed["count"], json!(501));
        assert_eq!(parsed["objects"].as_array().unwrap().len(), 501);
        assert!(!persisted.contains("MY_SECRET"));
        assert!(!persisted.contains("abc"));
    }

    #[test]
    fn sensitive_keys_redact_all_non_null_value_types() {
        let (_tmp, store) = test_store();
        // A large object is needed to enter the bounded branch; the sensitive
        // keys below must be fully redacted regardless of their value type.
        let filler = "x".repeat(PREVIEW_CHARS + 100);
        let value = json!({
            "note": filler,
            "api_key": 4839201,
            "token": true,
            "secret": {"inner": "hidden", "n": 1},
            "password": ["hidden", 2, true],
            "optional": null,
        });
        let out = bound_tool_value(
            Ok(store.clone()),
            Some("sess_1"),
            "run_1",
            "http://127.0.0.1",
            &value,
            &privacy(),
        );
        assert!(out.bounded);
        assert_eq!(out.value["api_key"], json!("[REDACTED]"));
        assert_eq!(out.value["token"], json!("[REDACTED]"));
        assert_eq!(out.value["secret"], json!("[REDACTED]"));
        assert_eq!(out.value["password"], json!("[REDACTED]"));
        assert_eq!(out.value["optional"], json!(null));
        // No plaintext secret survives in either copy, the model text, or the
        // persisted full artifact.
        let rendered = out.value.to_string();
        assert!(!rendered.contains("4839201"));
        assert!(!rendered.contains("hidden"));
        assert!(!out.text.contains("4839201"));
        assert!(!out.text.contains("hidden"));
        let reference = out.artifact_ref.expect("reference");
        let bytes = store.read_blob(&reference.sha256).expect("persisted blob");
        let persisted = String::from_utf8(bytes).expect("utf-8");
        assert!(!persisted.contains("4839201"));
        assert!(!persisted.contains("hidden"));
    }

    #[test]
    fn structured_copy_respects_a_shared_total_budget() {
        let (_tmp, store) = test_store();
        // 64 elements each just over the per-field budget would previously
        // yield >127 KB; the shared total budget keeps the whole copy bounded.
        let objects: Vec<Value> = (0..64)
            .map(|i| json!({"name": format!("obj_{i:02}"), "blob": "y".repeat(FIELD_BUDGET_CHARS + 50)}))
            .collect();
        let value = json!({
            "status": "ok",
            "request_id": "req-budget",
            "count": objects.len(),
            "objects": objects,
        });
        let out = bound_tool_value(
            Ok(store),
            Some("sess_1"),
            "run_1",
            "http://127.0.0.1",
            &value,
            &privacy(),
        );
        assert!(out.bounded);
        // Receipt fields survive intact, and the whole structured copy is
        // bounded by the shared budget (with small slack for element wrappers).
        assert_eq!(out.value["status"], json!("ok"));
        assert_eq!(out.value["request_id"], json!("req-budget"));
        assert_eq!(out.value["count"], json!(64));
        let rendered = out.value.to_string();
        assert!(
            rendered.chars().count() < 3 * STRUCTURED_BUDGET_CHARS,
            "structured copy must stay bounded, got {} chars",
            rendered.chars().count()
        );
    }

    #[test]
    fn structured_copy_bounds_many_strings_just_under_field_budget() {
        let (_tmp, store) = test_store();
        // Exact reviewer repro: 64 elements x 1,999 chars. Each string is
        // below FIELD_BUDGET_CHARS, so the old "small fields stay verbatim"
        // rule let all of them through (~128 KB) despite the shared budget.
        let objects: Vec<Value> = (0..64)
            .map(|i| json!({"name": format!("obj_{i:02}"), "blob": "y".repeat(FIELD_BUDGET_CHARS - 1)}))
            .collect();
        let value = json!({
            "status": "ok",
            "request_id": "req-budget-1999",
            "count": objects.len(),
            "objects": objects,
        });
        let out = bound_tool_value(
            Ok(store),
            Some("sess_1"),
            "run_1",
            "http://127.0.0.1",
            &value,
            &privacy(),
        );
        assert!(out.bounded);
        // Receipt fields survive intact even though payload exhausted the budget.
        assert_eq!(out.value["status"], json!("ok"));
        assert_eq!(out.value["request_id"], json!("req-budget-1999"));
        assert_eq!(out.value["count"], json!(64));
        let rendered = out.value.to_string();
        assert!(
            rendered.chars().count() < 3 * STRUCTURED_BUDGET_CHARS,
            "structured copy must stay bounded, got {} chars",
            rendered.chars().count()
        );
    }

    #[test]
    fn reference_round_trips_without_embedding_full_text() {
        let (_tmp, store) = test_store();
        let log = long_log();
        let reference = persist(&store, &log);
        let encoded = serde_json::to_value(&reference).expect("encode");
        let decoded: ToolOutputRef = serde_json::from_value(encoded.clone()).expect("decode");
        assert_eq!(decoded.sha256, reference.sha256);
        assert_eq!(decoded.read_token, reference.read_token);
        assert!(!encoded.to_string().contains("exporting mesh"));
    }
}
