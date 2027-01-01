//! Product-neutral SSE readback/reconnect for durable CueMesh session/run feeds.
//!
//! This slice reuses the existing authoritative `/events` and `/events.json`
//! endpoints, their integer `seq` ledger, and their existing authorization.
//! It adds no scheduler, broker, storage or new publication path.

use axum::{
    body::Body,
    http::{HeaderMap, HeaderName, HeaderValue, StatusCode},
    Router,
};
use futures_util::StreamExt;
use serde::Deserialize;
use serde_json::Value;
use std::{collections::HashSet, time::Duration};
use tower::ServiceExt;

/// Sse frame parsed from the existing server SSE response body.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SseFrame {
    /// Value of the `id:` field, if present (`None` for `live.config` and keep-alives).
    pub id: Option<String>,
    /// Value of the `event:` field, if present.
    pub event: Option<String>,
    /// Raw `data:` payload (already JSON for durable CueMesh events).
    pub data: Option<String>,
    /// Server-advertised reconnect delay in milliseconds from `retry:`.
    pub retry_ms: Option<u64>,
}

/// Parse SSE frames from a raw byte buffer.
///
/// Frames are separated by a blank line; `:` lines are comments (keep-alives).
/// Unrecognized or incomplete trailing lines are ignored, as in standard SSE.
#[must_use]
pub fn parse_sse_frames(bytes: &[u8]) -> Vec<SseFrame> {
    let mut frames = Vec::new();
    let mut current = SseFrame {
        id: None,
        event: None,
        data: None,
        retry_ms: None,
    };
    let mut data_lines: Vec<&str> = Vec::new();
    let mut saw_any = false;
    let text = String::from_utf8_lossy(bytes);
    for line in text.lines() {
        let line = line.trim_end_matches('\r');
        if line.is_empty() {
            if saw_any {
                current.data = Some(data_lines.join("\n"));
                frames.push(std::mem::replace(
                    &mut current,
                    SseFrame {
                        id: None,
                        event: None,
                        data: None,
                        retry_ms: None,
                    },
                ));
                data_lines.clear();
                saw_any = false;
            }
            continue;
        }
        if let Some(field) = line.strip_prefix(':') {
            let _ = field;
            continue;
        }
        let (name, value) = match line.split_once(':') {
            Some((name, value)) => (name, value.strip_prefix(' ').unwrap_or(value)),
            None => (line, ""),
        };
        match name {
            "id" if !value.contains('\0') => current.id = Some(value.to_owned()),
            "event" => current.event = Some(value.to_owned()),
            "data" => data_lines.push(value),
            "retry" => current.retry_ms = value.parse::<u64>().ok(),
            _ => {}
        }
        saw_any = true;
    }
    if saw_any {
        current.data = Some(data_lines.join("\n"));
        frames.push(current);
    }
    frames
}

/// Durable event record from `/api/v1/sessions/{id}/events.json`.
#[derive(Clone, Debug, Deserialize)]
pub struct ReadbackPage {
    #[serde(default)]
    pub session_id: String,
    #[serde(default)]
    pub events: Vec<EventRecord>,
    pub next_after: i64,
}

/// Minimal durable event shape needed for cursor reconciliation.
#[derive(Clone, Debug, Deserialize)]
pub struct EventRecord {
    pub seq: i64,
    #[serde(default)]
    pub event_type: String,
    #[serde(default)]
    pub data: Value,
}

/// Outcome of replaying a bounded readback window before resuming a live SSE tail.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RecoveryOutcome {
    /// The ledger was contiguous from `cursor`; live tail can resume at `cursor`.
    Contiguous { cursor: i64 },
    /// A `seq` gap or missing ledger event was found; a fresh authoritative
    /// snapshot must be reconciled by the caller before consuming further events.
    SnapshotRequired { gap_after: i64, next_after: i64 },
}

/// Reconcile a bounded readback page against a durable cursor.
///
/// Replayed events must have strictly increasing `seq` values starting after
/// `cursor` and with no gap. A gap means the local cursor cannot be trusted;
/// callers must fetch an authoritative snapshot/history and reconcile without
/// re-dispatching any operation. Progress is returned as `next_after` so an
/// interrupted catch-up can resume from the exact durable position.
#[must_use]
pub fn reconcile_readback(cursor: i64, page: &ReadbackPage) -> RecoveryOutcome {
    let mut expected = cursor;
    for event in &page.events {
        if event.seq != expected + 1 {
            return RecoveryOutcome::SnapshotRequired {
                gap_after: expected,
                next_after: page.next_after,
            };
        }
        expected = event.seq;
    }
    if page.next_after < expected {
        return RecoveryOutcome::SnapshotRequired {
            gap_after: expected,
            next_after: page.next_after,
        };
    }
    RecoveryOutcome::Contiguous {
        cursor: page.next_after,
    }
}

/// Typed cursor state for one independent SSE consumer.
///
/// `cursor` is the last *durable* ledger `seq` observed; control frames
/// (`live.config`) and keep-alive comments do not advance it. Calling
/// [`Self::apply_frame`] on the same frame twice is a no-op, so reconnect and
/// replay cannot duplicate durable events in consumer state.
#[derive(Clone, Debug)]
pub struct ReplayCursor {
    cursor: i64,
    seen: HashSet<i64>,
}

impl ReplayCursor {
    #[must_use]
    pub fn new(cursor: i64) -> Self {
        Self {
            cursor,
            seen: HashSet::new(),
        }
    }

    #[must_use]
    pub fn value(&self) -> i64 {
        self.cursor
    }

    /// Apply one SSE frame. Returns `Some(seq)` when it carries a new durable
    /// event, `None` for control/keep-alive frames and duplicate `seq` values.
    pub fn apply_frame(&mut self, frame: &SseFrame) -> Option<i64> {
        let id = frame.id.as_deref()?;
        let seq = id.parse::<i64>().ok()?;
        if seq <= self.cursor || !self.seen.insert(seq) {
            return None;
        }
        self.cursor = seq;
        Some(seq)
    }

    /// Merge an authoritative snapshot cursor, moving strictly forward only.
    pub fn advance_to(&mut self, cursor: i64) {
        if cursor > self.cursor {
            self.cursor = cursor;
        }
    }
}

/// Errors from SSE transport or readback reconciliation.
#[derive(Debug)]
pub enum RealtimeError {
    /// HTTP/router failure or non-success response.
    Transport(String),
    /// A gap or expired cursor requires authoritative snapshot reconciliation.
    SnapshotRequired { gap_after: i64, next_after: i64 },
}

impl std::fmt::Display for RealtimeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Transport(message) => write!(f, "{message}"),
            Self::SnapshotRequired {
                gap_after,
                next_after,
            } => write!(
                f,
                "authoritative snapshot required after seq {gap_after} (next_after={next_after})"
            ),
        }
    }
}

impl std::error::Error for RealtimeError {}

/// Read one bounded `/events.json` page through the existing router.
///
/// `after` follows the server convention: `-1` starts before the first event.
pub async fn readback_page(
    app: &Router,
    headers: &HeaderMap,
    session_id: &str,
    after: i64,
    limit: usize,
) -> Result<ReadbackPage, RealtimeError> {
    let path = format!("/api/v1/sessions/{session_id}/events.json?after={after}");
    let mut request =
        axum::http::Request::get(path)
            .body(Body::empty())
            .map_err(|e: axum::http::Error| {
                RealtimeError::Transport(format!("build readback request: {e}"))
            })?;
    *request.headers_mut() = headers.clone();
    let response = app
        .clone()
        .oneshot(request)
        .await
        .map_err(|e| RealtimeError::Transport(format!("readback request failed: {e}")))?;
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), 16 * 1024 * 1024)
        .await
        .map_err(|e| RealtimeError::Transport(format!("readback body: {e}")))?;
    if !status.is_success() {
        return Err(RealtimeError::Transport(format!(
            "readback returned {status}: {}",
            String::from_utf8_lossy(&body)
        )));
    }
    let mut page: ReadbackPage = serde_json::from_slice(&body)
        .map_err(|e| RealtimeError::Transport(format!("invalid readback JSON: {e}")))?;
    if limit > 0 && page.events.len() > limit {
        page.events.truncate(limit);
        page.next_after = page.events.last().map_or(after, |e| e.seq);
    }
    Ok(page)
}

/// Resume an SSE tail from `cursor`, sending `Last-Event-ID` when resuming.
///
/// Returns the first chunk of parsed frames together with the reconnect delay
/// advertised by the server (`live.config`) and the HTTP status. Callers own
/// the response body stream and can drop it to disconnect; reconnect by
/// calling this again with the same `cursor` updated only by durable frames.
pub async fn open_sse_tail(
    app: &Router,
    headers: &HeaderMap,
    session_id: &str,
    cursor: i64,
) -> Result<(StatusCode, u64, axum::body::BodyDataStream, Vec<SseFrame>), RealtimeError> {
    let mut request_headers = headers.clone();
    if cursor >= 0 {
        let value = HeaderValue::from_str(&cursor.to_string())
            .map_err(|e| RealtimeError::Transport(format!("invalid Last-Event-ID: {e}")))?;
        request_headers.insert(HeaderName::from_static("last-event-id"), value);
    }
    request_headers.insert(
        axum::http::header::ACCEPT,
        HeaderValue::from_static("text/event-stream"),
    );
    let mut request = axum::http::Request::get(format!("/api/v1/sessions/{session_id}/events"))
        .body(Body::empty())
        .map_err(|e: axum::http::Error| {
            RealtimeError::Transport(format!("build SSE request: {e}"))
        })?;
    *request.headers_mut() = request_headers;
    let response = app
        .clone()
        .oneshot(request)
        .await
        .map_err(|e| RealtimeError::Transport(format!("SSE request failed: {e}")))?;
    let status = response.status();
    if !status.is_success() {
        let body = axum::body::to_bytes(response.into_body(), 16 * 1024 * 1024)
            .await
            .unwrap_or_default();
        return Err(RealtimeError::Transport(format!(
            "SSE returned {status}: {}",
            String::from_utf8_lossy(&body)
        )));
    }
    let mut stream = response.into_body().into_data_stream();
    // `live.config` is the first frame; it carries `retry` and no event ID.
    let first = tokio::time::timeout(Duration::from_secs(5), stream.next())
        .await
        .map_err(|_| RealtimeError::Transport("SSE config frame timed out".into()))?
        .transpose()
        .map_err(|e| RealtimeError::Transport(format!("SSE body error: {e}")))?;
    let frames = first
        .map(|chunk| parse_sse_frames(chunk.as_ref()))
        .unwrap_or_default();
    let retry_ms = frames
        .iter()
        .find_map(|frame| frame.retry_ms)
        .unwrap_or(1000);
    Ok((status, retry_ms, stream, frames))
}

/// Read the next chunk of SSE frames from an open tail.
pub async fn next_sse_chunk(
    stream: &mut axum::body::BodyDataStream,
    timeout: Duration,
) -> Result<Vec<SseFrame>, RealtimeError> {
    let chunk = tokio::time::timeout(timeout, stream.next())
        .await
        .map_err(|_| RealtimeError::Transport("SSE chunk timed out".into()))?
        .transpose()
        .map_err(|e| RealtimeError::Transport(format!("SSE body error: {e}")))?;
    Ok(chunk
        .map(|bytes| parse_sse_frames(bytes.as_ref()))
        .unwrap_or_default())
}

/// Bounded tail catch-up: replay from `cursor` via `/events.json`, verify no
/// ledger gap, then open the SSE stream with `Last-Event-ID`.
///
/// Returns the replayed events, the cursor to resume from, and the open SSE
/// tail. When `max_replay` is exceeded the caller receives
/// `RealtimeError::SnapshotRequired`, signaling explicit snapshot recovery.
pub async fn resume_from_cursor(
    app: &Router,
    headers: &HeaderMap,
    session_id: &str,
    cursor: i64,
    max_replay: usize,
) -> Result<
    (
        Vec<EventRecord>,
        i64,
        axum::body::BodyDataStream,
        Vec<SseFrame>,
        u64,
    ),
    RealtimeError,
> {
    let page = readback_page(app, headers, session_id, cursor, max_replay + 1).await?;
    if page.events.len() > max_replay {
        return Err(RealtimeError::SnapshotRequired {
            gap_after: cursor,
            next_after: page.next_after,
        });
    }
    match reconcile_readback(cursor, &page) {
        RecoveryOutcome::SnapshotRequired {
            gap_after,
            next_after,
        } => Err(RealtimeError::SnapshotRequired {
            gap_after,
            next_after,
        }),
        RecoveryOutcome::Contiguous { cursor: resumed } => {
            let (_, retry_ms, stream, frames) =
                open_sse_tail(app, headers, session_id, resumed).await?;
            Ok((page.events, resumed, stream, frames, retry_ms))
        }
    }
}

/// Helper for tests and headless consumers: returns `Some(())` for a live
/// `live.config` control frame or keep-alive comment, `None` for data frames.
#[must_use]
pub fn is_transport_frame(frame: &SseFrame) -> bool {
    frame.id.is_none() && (frame.event.as_deref() == Some("live.config") || frame.data.is_none())
}
