//! Bounded previews for large CueMesh-managed DCC-MCP tool output.
//!
//! A verbose textual tool result (for example a Blender batch-export log) is
//! stored once as a run-linked artifact and replaced in the model-facing result
//! by a deterministic, bounded preview plus a stable artifact reference. The
//! full text is read back by artifact id through bounded line ranges; events
//! carry only the reference, so reconnect and replay never replay the log.

use crate::artifacts::store::{ArtifactStore, ArtifactStoreError};
use crate::artifacts::types::{ArtifactCapabilities, ArtifactFileInput, PublishArtifactRequest};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::fmt;
use uuid::Uuid;

/// Model-facing character budget. Outputs at or below this size are returned
/// verbatim; larger outputs are replaced by a bounded head+tail preview.
pub(crate) const PREVIEW_CHARS: usize = 4000;
/// Maximum number of lines one range read may return.
pub(crate) const MAX_RANGE_LINES: usize = 400;
/// Artifact file holding the sanitized full text.
pub(crate) const TOOL_OUTPUT_FILE: &str = "tool-output.txt";
/// Capability key marking an artifact as a stored tool output.
const TOOL_OUTPUT_CAPABILITY: &str = "cuemesh.tool_output";

/// Stable reference to the full, sanitized tool output.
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
            ArtifactStoreError::VersionConflict { .. } => Self::Storage(error.to_string()),
            ArtifactStoreError::Storage(message) => Self::Storage(message),
        }
    }
}

/// Result of applying the bounded-output policy to one tool text.
pub(crate) struct BoundedToolOutput {
    pub(crate) text: String,
    pub(crate) artifact_ref: Option<ToolOutputRef>,
    pub(crate) artifact_unavailable: bool,
    pub(crate) bounded: bool,
}

/// Remove terminal escape sequences and non-printing control characters, then
/// mask credential-shaped `key=value` pairs. Applied only to text that will be
/// persisted and bounded; small outputs are returned exactly as produced.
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
    crate::redact_secrets(&out)
}

/// Deterministic head+tail preview. Logs usually state the outcome at the top
/// and the failing item at the bottom; keeping both halves preserves the
/// signal while bounding model-visible bytes.
fn bounded_preview(text: &str) -> String {
    let total = text.chars().count();
    if total <= PREVIEW_CHARS {
        return text.to_string();
    }
    let half = PREVIEW_CHARS / 2;
    let head: String = text.chars().take(half).collect();
    let tail: String = text.chars().skip(total - half).collect();
    let omitted = total - PREVIEW_CHARS;
    format!("{head}\n… [{omitted} characters omitted] …\n{tail}")
}

fn preview_with_reference(text: &str, reference: &ToolOutputRef) -> String {
    format!(
        "{}\n\n[output truncated; full sanitized text stored as artifact {} v{} file '{}' ({} bytes, sha256 {})]",
        bounded_preview(text),
        reference.id,
        reference.version,
        reference.file,
        reference.bytes,
        reference.sha256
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
pub(crate) fn persist_tool_output(
    store: &ArtifactStore,
    session_id: Option<&str>,
    run_id: &str,
    full_text: &str,
    base_url: &str,
) -> Result<ToolOutputRef, ArtifactStoreError> {
    let id = format!("toolout_{}", Uuid::new_v4().simple());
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
        json!({ "kind": "dcc_tool_log", "session_id": session_id, "run_id": run_id }),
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
    })
}

/// Apply the bounded-output policy. The `store` is passed as a `Result` so a
/// storage failure still yields a bounded preview with an explicit indicator.
pub(crate) fn bound_tool_output(
    store: Result<ArtifactStore, ArtifactStoreError>,
    session_id: Option<&str>,
    run_id: &str,
    base_url: &str,
    raw_text: &str,
) -> BoundedToolOutput {
    if raw_text.chars().count() <= PREVIEW_CHARS {
        return BoundedToolOutput {
            text: raw_text.to_string(),
            artifact_ref: None,
            artifact_unavailable: false,
            bounded: false,
        };
    }
    let sanitized = sanitize_tool_text(raw_text);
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

/// Read a bounded, line-oriented range of a stored tool output. The file is
/// resolved from the artifact's own file map, never from a caller path. The
/// caller's session must match the session bound at publish time.
pub(crate) fn read_tool_output_range(
    store: &ArtifactStore,
    id: &str,
    session_id: Option<&str>,
    file: Option<&str>,
    start_line: usize,
    end_line: usize,
) -> Result<Value, ToolOutputError> {
    let manifest = store.read(id, None, false, "")?;
    let binding = manifest
        .summary
        .capabilities
        .get(TOOL_OUTPUT_CAPABILITY)
        .and_then(Value::as_object)
        .ok_or(ToolOutputError::Forbidden)?;
    let bound_session = binding.get("session_id").and_then(Value::as_str);
    let caller = session_id.ok_or(ToolOutputError::Forbidden)?;
    if bound_session != Some(caller) {
        return Err(ToolOutputError::Forbidden);
    }
    let file = file.unwrap_or(TOOL_OUTPUT_FILE);
    let entry = manifest.files.get(file).ok_or(ToolOutputError::NotFound)?;
    let bytes = store
        .read_blob(&entry.sha256)
        .map_err(ToolOutputError::from)?;
    let text = String::from_utf8_lossy(&bytes);
    let lines: Vec<&str> = text.lines().collect();
    let start = start_line.min(lines.len());
    let end = end_line
        .min(lines.len())
        .max(start)
        .min(start.saturating_add(MAX_RANGE_LINES));
    Ok(json!({
        "id": manifest.summary.id,
        "version": manifest.summary.version,
        "file": file,
        "start_line": start,
        "end_line": end,
        "total_lines": lines.len(),
        "lines": &lines[start..end],
        "truncated": end < lines.len(),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    fn test_store() -> (tempfile::TempDir, ArtifactStore) {
        let tmp = tempdir().expect("tempdir");
        let store = ArtifactStore::open(tmp.path().to_path_buf()).expect("open store");
        (tmp, store)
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
        );
        assert!(!out.bounded);
        assert!(!out.artifact_unavailable);
        assert_eq!(out.text, "ok\n2 items");
        assert!(out.artifact_ref.is_none());
    }

    #[test]
    fn sanitize_strips_ansi_and_masks_credentials() {
        let raw = "\u{1b}[31mERROR\u{1b}[0m api_key=supersecret value=kept\n";
        assert_eq!(
            sanitize_tool_text(raw),
            "ERROR api_key=[REDACTED] value=kept\n"
        );
    }

    #[test]
    fn large_output_persists_artifact_and_bounds_text() {
        let (_tmp, store) = test_store();
        let log = long_log();
        let out = bound_tool_output(Ok(store), Some("sess_1"), "run_1", "http://127.0.0.1", &log);
        assert!(out.bounded);
        assert!(!out.artifact_unavailable);
        let reference = out.artifact_ref.expect("artifact reference");
        assert_eq!(reference.chars, log.chars().count());
        assert_eq!(reference.session_id.as_deref(), Some("sess_1"));
        assert_eq!(reference.run_id, "run_1");
        assert!(out.text.contains(&reference.id));
        assert!(out.text.contains("characters omitted"));
        assert!(out.text.chars().count() < log.chars().count());
        // The failing item is in the tail, so the bounded preview keeps it.
        assert!(out.text.contains("chair_back") || out.text.contains("ERROR"));
    }

    #[test]
    fn range_read_returns_requested_lines_and_caps_the_page() {
        let (_tmp, store) = test_store();
        let reference = persist_tool_output(
            &store,
            Some("sess_1"),
            "run_1",
            &long_log(),
            "http://127.0.0.1",
        )
        .expect("persist");
        let page = read_tool_output_range(&store, &reference.id, Some("sess_1"), None, 1200, 1201)
            .expect("range read");
        assert_eq!(page["start_line"], json!(1200));
        assert_eq!(
            page["lines"][0],
            json!("ERROR: item 1187 (chair_back) failed: non-manifold geometry")
        );
        let start = page["lines"].as_array().expect("lines").len();
        assert!(start > 0 && start <= MAX_RANGE_LINES);

        let capped =
            read_tool_output_range(&store, &reference.id, Some("sess_1"), None, 0, usize::MAX)
                .expect("capped read");
        assert_eq!(capped["end_line"], json!(MAX_RANGE_LINES));
        assert_eq!(capped["truncated"], json!(true));
    }

    #[test]
    fn another_session_cannot_read_the_artifact() {
        let (_tmp, store) = test_store();
        let reference = persist_tool_output(
            &store,
            Some("sess_1"),
            "run_1",
            &long_log(),
            "http://127.0.0.1",
        )
        .expect("persist");
        assert!(matches!(
            read_tool_output_range(&store, &reference.id, Some("sess_2"), None, 0, 10),
            Err(ToolOutputError::Forbidden)
        ));
        assert!(matches!(
            read_tool_output_range(&store, &reference.id, None, None, 0, 10),
            Err(ToolOutputError::Forbidden)
        ));
    }

    #[test]
    fn storage_failure_keeps_a_bounded_preview_and_reports_unavailable() {
        let log = long_log();
        let failed = Err(ArtifactStoreError::Storage("simulated failure".into()));
        let out = bound_tool_output(failed, Some("sess_1"), "run_1", "http://127.0.0.1", &log);
        assert!(out.bounded);
        assert!(out.artifact_unavailable);
        assert!(out.artifact_ref.is_none());
        assert!(out.text.contains("artifact unavailable"));
        assert!(out.text.chars().count() < log.chars().count());
    }

    #[test]
    fn reference_round_trips_without_embedding_full_text() {
        let (_tmp, store) = test_store();
        let log = long_log();
        let out = bound_tool_output(Ok(store), Some("sess_1"), "run_1", "http://127.0.0.1", &log);
        let reference = out.artifact_ref.expect("reference");
        let encoded = serde_json::to_value(&reference).expect("encode");
        let decoded: ToolOutputRef = serde_json::from_value(encoded.clone()).expect("decode");
        assert_eq!(decoded.sha256, reference.sha256);
        assert!(!encoded.to_string().contains("exporting mesh"));
    }
}
