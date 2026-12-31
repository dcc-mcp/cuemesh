//! Normalized, provider-independent command execution receipts.
//!
//! Runtime adapters emit structured `CommandReceipt` payloads on the existing
//! `prompt.tool.*` run/attempt event stream so initiating agents, UI subscribers,
//! and reconnecting clients share one durable view across local, remote, and
//! sandbox execution nodes without injecting extra prompts or replaying commands.
//!
//! A command's lifecycle status is strictly scoped to that command and never
//! replaces the enclosing task status.

use crate::artifacts::store::{ArtifactStore, ArtifactStoreError};
use crate::tool_output_preview::{self, ToolOutputRef};
use crate::{accounts, tool_activity::ToolKind, DeltaSink, ServerError};
use axum::extract::{Path, Query};
use axum::Json;
use cuemesh_core::EventRecord;
use cuemesh_manifest::{AgentManifest, AgentType, Entrypoint};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashMap;
use tokio::time::Instant;

pub(crate) const RECEIPT_SCHEMA: &str = "cuemesh.command_receipt.v1";
pub(crate) const COMMAND_SUMMARY_CHARS: usize = 1024;
const LAUNCH_ERROR_MARKERS: [&str; 8] = [
    "enoent",
    "not found",
    "is not recognized",
    "cannot find the file",
    "no such file or directory",
    "failed to spawn",
    "os error 2",
    "os error 126",
];
const TIMEOUT_MARKERS: [&str; 4] = ["timed out", "timedout", "timeout", "deadline exceeded"];
const CANCEL_MARKERS: [&str; 4] = ["cancelled", "canceled", "aborted", "interrupted"];

/// Independent lifecycle state for a single command invocation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum CommandState {
    Queued,
    Running,
    Exited,
    LaunchFailed,
    TimedOut,
    Cancelled,
    Unknown,
    Unsupported,
}

impl CommandState {
    pub(crate) fn tool_event_status(self, exit_code: Option<i32>) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Running => "running",
            Self::Exited => match exit_code {
                Some(code) if code != 0 => "failed",
                _ => "done",
            },
            Self::LaunchFailed | Self::TimedOut => "failed",
            Self::Cancelled => "cancelled",
            Self::Unknown => "unknown",
            Self::Unsupported => "unsupported",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ExecutionNodeKind {
    Local,
    Remote,
    Sandbox,
    Unknown,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ExecutionNode {
    pub(crate) kind: ExecutionNodeKind,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) id: Option<String>,
}

impl ExecutionNode {
    pub(crate) fn local() -> Self {
        Self {
            kind: ExecutionNodeKind::Local,
            id: None,
        }
    }

    pub(crate) fn remote(id: Option<String>) -> Self {
        Self {
            kind: ExecutionNodeKind::Remote,
            id,
        }
    }

    pub(crate) fn sandbox(id: Option<String>) -> Self {
        Self {
            kind: ExecutionNodeKind::Sandbox,
            id,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum TerminationReason {
    Exit,
    LaunchError,
    Timeout,
    Cancelled,
    Signal,
    TransportDisconnect,
    Unknown,
    Unsupported,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ReceiptCapabilityStatus {
    Supported,
    Partial,
    Unsupported,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ReceiptCapability {
    pub(crate) status: ReceiptCapabilityStatus,
    pub(crate) runtime: String,
    pub(crate) source: String,
    pub(crate) supports_exit_code: bool,
    pub(crate) supports_output_artifact: bool,
    pub(crate) supports_elapsed_ms: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) reason: Option<String>,
}

/// Durable, secret-free command execution receipt attached to `prompt.tool.*`
/// events. Raw output, credentials, and environment variables are never stored
/// verbatim in this payload.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct CommandReceipt {
    pub(crate) schema: String,
    pub(crate) command_id: String,
    pub(crate) run_id: String,
    pub(crate) attempt: i64,
    pub(crate) execution_node: ExecutionNode,
    pub(crate) runtime: String,
    pub(crate) state: CommandState,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) elapsed_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) exit_code: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) signal: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) termination_reason: Option<TerminationReason>,
    /// True when the runtime explicitly reported failure without an exit code
    /// or signal so `event_status()` stays `"failed"` instead of `"done"`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) explicit_failure: bool,
    /// True when the process exited 0 while emitting stderr warnings.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) has_stderr_warning: bool,
    /// Bounded, ANSI-stripped, secret-redacted summary of command output.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) output_summary: Option<String>,
    #[serde(default)]
    pub(crate) output_bounded: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) log_artifact_unavailable: bool,
    /// Capability-bearing reference to the full sanitized log artifact.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) log_artifact: Option<ToolOutputRef>,
    /// Distinguishes command lifecycle from enclosing task status.
    pub(crate) scope: String,
}

impl CommandReceipt {
    pub(crate) fn new(
        command_id: impl Into<String>,
        run_id: impl Into<String>,
        attempt: i64,
        execution_node: ExecutionNode,
        runtime: impl Into<String>,
        state: CommandState,
    ) -> Self {
        Self {
            schema: RECEIPT_SCHEMA.to_string(),
            command_id: command_id.into(),
            run_id: run_id.into(),
            attempt,
            execution_node,
            runtime: runtime.into(),
            state,
            elapsed_ms: None,
            exit_code: None,
            signal: None,
            termination_reason: None,
            explicit_failure: false,
            has_stderr_warning: false,
            output_summary: None,
            output_bounded: false,
            log_artifact_unavailable: false,
            log_artifact: None,
            scope: "command".to_string(),
        }
    }

    pub(crate) fn event_status(&self) -> &'static str {
        if self.state == CommandState::Exited
            && (self.termination_reason == Some(TerminationReason::Signal) || self.explicit_failure)
        {
            return "failed";
        }
        self.state.tool_event_status(self.exit_code)
    }

    pub(crate) fn is_failed_event(&self) -> bool {
        matches!(self.event_status(), "failed")
    }
}

/// Optional sink carrying the run's dedicated tool-output artifact store and
/// resolved execution node so runtime adapters can persist full sanitized logs
/// without changing every caller signature.
#[derive(Clone, Copy)]
pub(crate) struct ReceiptSink<'a> {
    pub(crate) store: Option<&'a ArtifactStore>,
    pub(crate) base_url: &'a str,
    pub(crate) execution_node: &'a ExecutionNode,
}

impl ReceiptSink<'_> {
    fn store_result(self) -> Result<ArtifactStore, ArtifactStoreError> {
        self.store
            .cloned()
            .ok_or_else(|| ArtifactStoreError::Storage("tool output store unavailable".into()))
    }
}

/// Derive the execution node honestly from an entrypoint manifest and
/// effective per-turn policy defaults (e.g. Codex defaults to `read-only`
/// sandbox when `sandbox` is omitted).
pub(crate) fn execution_node_for_turn(
    entry: &Entrypoint,
    options_json: Option<&str>,
) -> ExecutionNode {
    execution_node_for_turn_with_sandbox(entry, options_json, None)
}

/// Derive the execution node using an already-resolved session sandbox policy
/// when available so command receipts match the actual runtime sandbox.
pub(crate) fn execution_node_for_turn_with_sandbox(
    entry: &Entrypoint,
    options_json: Option<&str>,
    resolved_sandbox: Option<&str>,
) -> ExecutionNode {
    if entry.extra.contains_key("execution_node") || entry.endpoint.is_some() {
        return execution_node_for_entrypoint(entry);
    }
    if crate::codex_app_server::matches(entry) {
        let run_sandbox = options_json
            .and_then(|raw| serde_json::from_str::<crate::run_options::RunOptions>(raw).ok())
            .and_then(|opts| opts.codex_sandbox_mode());
        let sandbox = run_sandbox
            .or(resolved_sandbox)
            .or_else(|| entry.extra.get("sandbox").and_then(Value::as_str))
            .unwrap_or("read-only")
            .trim();
        if !sandbox.is_empty() && !sandbox.eq_ignore_ascii_case("danger-full-access") {
            return ExecutionNode::sandbox(Some(sandbox.to_owned()));
        }
        return ExecutionNode::local();
    }
    execution_node_for_entrypoint(entry)
}

/// Derive the execution node honestly from an entrypoint manifest.
pub(crate) fn execution_node_for_entrypoint(entry: &Entrypoint) -> ExecutionNode {
    if let Some(raw) = entry.extra.get("execution_node") {
        if let Some(kind_str) = raw.as_str() {
            return parse_execution_node(kind_str, None);
        }
        if let Some(obj) = raw.as_object() {
            let kind = obj.get("kind").and_then(Value::as_str).unwrap_or("unknown");
            let id = obj
                .get("id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
            return parse_execution_node(kind, id);
        }
    }
    if entry.endpoint.is_some() {
        return ExecutionNode::remote(None);
    }
    if let Some(sandbox) = entry
        .extra
        .get("sandbox")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("danger-full-access"))
    {
        return ExecutionNode::sandbox(Some(sandbox.to_owned()));
    }
    ExecutionNode::local()
}

fn parse_execution_node(kind: &str, id: Option<String>) -> ExecutionNode {
    match kind.trim().to_ascii_lowercase().as_str() {
        "local" => ExecutionNode {
            kind: ExecutionNodeKind::Local,
            id,
        },
        "remote" | "ssh" => ExecutionNode::remote(id),
        "sandbox" | "container" => ExecutionNode::sandbox(id),
        _ => ExecutionNode {
            kind: ExecutionNodeKind::Unknown,
            id,
        },
    }
}

/// Resolve the runtime's command-receipt capability without overclaiming.
pub(crate) fn receipt_capability(
    agent: Option<&AgentManifest>,
    entrypoint: Option<&Entrypoint>,
    acp_agent_capabilities: Option<&Value>,
) -> ReceiptCapability {
    if agent.is_some_and(|a| a.agent_type == AgentType::ModelApi) {
        return ReceiptCapability {
            status: ReceiptCapabilityStatus::Unsupported,
            runtime: "model-api".to_string(),
            source: "model-api".to_string(),
            supports_exit_code: false,
            supports_output_artifact: false,
            supports_elapsed_ms: false,
            reason: Some(
                "HTTP model-api runtimes do not expose local command execution events".to_string(),
            ),
        };
    }
    if let Some(entry) = entrypoint {
        if crate::codex_app_server::matches(entry) {
            return ReceiptCapability {
                status: ReceiptCapabilityStatus::Supported,
                runtime: "codex-app-server".to_string(),
                source: "native-command-events".to_string(),
                supports_exit_code: true,
                supports_output_artifact: true,
                supports_elapsed_ms: true,
                reason: None,
            };
        }
        if crate::pi_rpc::matches(entry) {
            return ReceiptCapability {
                status: ReceiptCapabilityStatus::Supported,
                runtime: "pi-rpc".to_string(),
                source: "native-tool-execution".to_string(),
                supports_exit_code: true,
                supports_output_artifact: true,
                supports_elapsed_ms: true,
                reason: None,
            };
        }
        if crate::is_claude_cli(entry) {
            return ReceiptCapability {
                status: ReceiptCapabilityStatus::Partial,
                runtime: "claude-cli".to_string(),
                source: "native-tool-result".to_string(),
                supports_exit_code: false,
                supports_output_artifact: true,
                supports_elapsed_ms: true,
                reason: Some(
                    "Exit codes are recorded when provided in tool_use_result; otherwise status is normalized from tool_result".to_string(),
                ),
            };
        }
        if entry.command.as_ref().is_some_and(|c| !c.is_empty()) || entry.endpoint.is_some() {
            let has_terminal = acp_agent_capabilities
                .and_then(|c| c.get("terminal"))
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let explicit_no_terminal = acp_agent_capabilities
                .and_then(|c| c.get("terminal"))
                .and_then(Value::as_bool)
                == Some(false);
            if has_terminal {
                return ReceiptCapability {
                    status: ReceiptCapabilityStatus::Supported,
                    runtime: "acp".to_string(),
                    source: "acp-terminal".to_string(),
                    supports_exit_code: true,
                    supports_output_artifact: true,
                    supports_elapsed_ms: true,
                    reason: None,
                };
            }
            if explicit_no_terminal {
                return ReceiptCapability {
                    status: ReceiptCapabilityStatus::Partial,
                    runtime: "acp".to_string(),
                    source: "acp-tool-updates".to_string(),
                    supports_exit_code: false,
                    supports_output_artifact: true,
                    supports_elapsed_ms: true,
                    reason: Some(
                        "ACP agent reports terminal=false; only tool_call execution updates are normalized".to_string(),
                    ),
                };
            }
            return ReceiptCapability {
                status: ReceiptCapabilityStatus::Partial,
                runtime: "acp".to_string(),
                source: "acp-tool-updates".to_string(),
                supports_exit_code: false,
                supports_output_artifact: true,
                supports_elapsed_ms: true,
                reason: Some(
                    "ACP runtime has not advertised terminal exit-code capability".to_string(),
                ),
            };
        }
    }
    ReceiptCapability {
        status: ReceiptCapabilityStatus::Unsupported,
        runtime: "unknown".to_string(),
        source: "none".to_string(),
        supports_exit_code: false,
        supports_output_artifact: false,
        supports_elapsed_ms: false,
        reason: Some("Runtime does not expose command execution events".to_string()),
    }
}

/// True when a tool name unambiguously represents a shell/command execution tool.
pub(crate) fn is_command_tool_name(name: &str) -> bool {
    matches!(
        name.trim().to_ascii_lowercase().as_str(),
        "bash"
            | "powershell"
            | "pwsh"
            | "sh"
            | "cmd"
            | "shell"
            | "exec"
            | "command"
            | "execute"
            | "terminal"
    )
}

/// Classify a terminal command outcome from structured fields and optional
/// diagnostic text. Never treats stderr presence alone as failure.
pub(crate) fn classify_outcome(
    exit_code: Option<i32>,
    signal: Option<&str>,
    status_hint: Option<&str>,
    error_text: Option<&str>,
    had_stderr: bool,
    is_error_flag: bool,
) -> (CommandState, TerminationReason, bool) {
    let status_lower = status_hint.map(|s| s.trim().to_ascii_lowercase());
    let err_lower = error_text.map(|s| s.trim().to_ascii_lowercase());
    let has_signal = signal.is_some_and(|s| !s.trim().is_empty());

    if let Some(status) = status_lower.as_deref() {
        if matches!(
            status,
            "cancelled" | "canceled" | "declined" | "rejected" | "aborted"
        ) {
            return (CommandState::Cancelled, TerminationReason::Cancelled, false);
        }
        if matches!(status, "timed_out" | "timedout" | "timeout") {
            return (CommandState::TimedOut, TerminationReason::Timeout, false);
        }
        if matches!(status, "launch_failed" | "spawn_failed" | "not_found") {
            return (
                CommandState::LaunchFailed,
                TerminationReason::LaunchError,
                false,
            );
        }
        if matches!(status, "unsupported") {
            return (
                CommandState::Unsupported,
                TerminationReason::Unsupported,
                false,
            );
        }
        if matches!(status, "unknown" | "disconnected") {
            return (
                CommandState::Unknown,
                TerminationReason::TransportDisconnect,
                false,
            );
        }
    }

    if let Some(code) = exit_code {
        if code != 0 && has_signal {
            return (CommandState::Exited, TerminationReason::Signal, false);
        }
        let stderr_warning = code == 0 && had_stderr;
        return (
            CommandState::Exited,
            TerminationReason::Exit,
            stderr_warning,
        );
    }

    if has_signal {
        return (CommandState::Exited, TerminationReason::Signal, false);
    }

    if let Some(err) = err_lower.as_deref() {
        if TIMEOUT_MARKERS.iter().any(|m| err.contains(m)) {
            return (CommandState::TimedOut, TerminationReason::Timeout, false);
        }
        if CANCEL_MARKERS.iter().any(|m| err.contains(m)) {
            return (CommandState::Cancelled, TerminationReason::Cancelled, false);
        }
        if LAUNCH_ERROR_MARKERS.iter().any(|m| err.contains(m)) {
            return (
                CommandState::LaunchFailed,
                TerminationReason::LaunchError,
                false,
            );
        }
    }

    if let Some(status) = status_lower.as_deref() {
        if matches!(
            status,
            "completed" | "done" | "succeeded" | "success" | "ok"
        ) && !is_error_flag
        {
            return (CommandState::Exited, TerminationReason::Exit, had_stderr);
        }
        if matches!(status, "failed" | "error") {
            return (CommandState::Exited, TerminationReason::Unknown, false);
        }
    }

    if is_error_flag {
        return (CommandState::Exited, TerminationReason::Unknown, false);
    }

    (CommandState::Exited, TerminationReason::Exit, had_stderr)
}

/// Apply normalized outcome classification to a terminal `CommandReceipt`.
/// Preserves explicit failure semantics when a runtime omits `exit_code` and
/// inspects `content`/`stderr` fallback text only on explicit failures.
pub(crate) fn apply_outcome(
    receipt: &mut CommandReceipt,
    extracted: &ExtractedOutput,
    status_hint: Option<&str>,
    is_error_flag: bool,
) {
    let explicit_failure = is_error_flag
        || status_hint
            .is_some_and(|s| matches!(s.trim().to_ascii_lowercase().as_str(), "failed" | "error"));
    let diagnostic = if explicit_failure {
        extracted
            .error_text
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| {
                (!extracted.combined.trim().is_empty()).then_some(extracted.combined.as_str())
            })
    } else {
        None
    };
    let (state, reason, stderr_warning) = classify_outcome(
        extracted.exit_code,
        extracted.signal.as_deref(),
        status_hint,
        diagnostic,
        extracted.had_stderr,
        is_error_flag,
    );
    receipt.state = state;
    receipt.exit_code = extracted.exit_code;
    receipt.signal = extracted.signal.clone();
    receipt.termination_reason = Some(reason);
    receipt.has_stderr_warning = stderr_warning;
    receipt.explicit_failure = state == CommandState::Exited
        && explicit_failure
        && extracted.exit_code.is_none()
        && reason != TerminationReason::Signal;
}

/// Apply sanitized output bounding (and artifact persistence when larger than
/// `COMMAND_SUMMARY_CHARS`) to a `CommandReceipt`.
pub(crate) fn attach_output(receipt: &mut CommandReceipt, sink: DeltaSink<'_>, raw_output: &str) {
    if raw_output.is_empty() {
        return;
    }
    let store = sink
        .receipts
        .map(ReceiptSink::store_result)
        .unwrap_or_else(|| {
            Err(ArtifactStoreError::Storage(
                "artifact store unavailable".into(),
            ))
        });
    let base_url = sink.receipts.map(|r| r.base_url).unwrap_or("");
    let bounded = tool_output_preview::bound_command_output(
        store,
        sink.task.session_id.as_deref(),
        &sink.task.id,
        base_url,
        raw_output,
        sink.privacy,
        COMMAND_SUMMARY_CHARS,
    );
    receipt.output_summary = Some(bounded.text);
    receipt.output_bounded = bounded.bounded;
    receipt.log_artifact_unavailable = bounded.artifact_unavailable;
    receipt.log_artifact = bounded.artifact_ref;
}

/// Extract normalized stdout/stderr/combined output text, exit code, and
/// whether stderr was non-empty from a heterogeneous runtime tool payload.
#[derive(Default)]
pub(crate) struct ExtractedOutput {
    pub(crate) exit_code: Option<i32>,
    pub(crate) signal: Option<String>,
    pub(crate) combined: String,
    pub(crate) had_stderr: bool,
    pub(crate) error_text: Option<String>,
    pub(crate) status_hint: Option<String>,
    pub(crate) duration_ms: Option<u64>,
}

pub(crate) fn extract_exit_code(value: &Value) -> Option<i32> {
    for key in ["exitCode", "exit_code", "returnCode", "return_code"] {
        if let Some(code) = value.get(key).and_then(Value::as_i64) {
            return i32::try_from(code).ok();
        }
    }
    None
}

fn push_section(out: &mut String, label: &str, text: &str) {
    if text.is_empty() {
        return;
    }
    if !out.is_empty() {
        out.push('\n');
    }
    if !label.is_empty() {
        out.push('[');
        out.push_str(label);
        out.push_str("]\n");
    }
    out.push_str(text);
}

fn collect_content_text(value: &Value, out: &mut String) {
    match value {
        Value::String(text) => push_section(out, "", text),
        Value::Array(items) => {
            for item in items {
                if let Some(text) = item.get("text").and_then(Value::as_str) {
                    push_section(out, "", text);
                } else if let Some(inner) = item.get("content") {
                    collect_content_text(inner, out);
                } else if let Some(output) = item.get("output").and_then(Value::as_str) {
                    push_section(out, "", output);
                }
            }
        }
        Value::Object(obj) => {
            if let Some(text) = obj.get("text").and_then(Value::as_str) {
                push_section(out, "", text);
            }
        }
        _ => {}
    }
}

pub(crate) fn extract_payload(primary: &Value, secondary: Option<&Value>) -> ExtractedOutput {
    let mut out = ExtractedOutput::default();
    let sources = [Some(primary), secondary];
    let mut explicit_status: Option<String> = None;
    let mut generic_status: Option<String> = None;
    for src in sources.into_iter().flatten() {
        if out.exit_code.is_none() {
            out.exit_code = extract_exit_code(src);
        }
        if out.signal.is_none() {
            out.signal = src
                .get("signal")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
        }
        if out.duration_ms.is_none() {
            out.duration_ms = src
                .get("durationMs")
                .or_else(|| src.get("duration_ms"))
                .or_else(|| src.get("elapsedMs"))
                .or_else(|| src.get("elapsed_ms"))
                .and_then(Value::as_u64);
        }
        if explicit_status.is_none() {
            if src.get("timedOut").and_then(Value::as_bool) == Some(true)
                || src.get("timed_out").and_then(Value::as_bool) == Some(true)
            {
                explicit_status = Some("timed_out".to_string());
            } else if src.get("cancelled").and_then(Value::as_bool) == Some(true)
                || src.get("canceled").and_then(Value::as_bool) == Some(true)
                || src.get("aborted").and_then(Value::as_bool) == Some(true)
                || src.get("interrupted").and_then(Value::as_bool) == Some(true)
            {
                explicit_status = Some("cancelled".to_string());
            }
        }
        if generic_status.is_none() {
            if let Some(s) = src.get("status").and_then(Value::as_str) {
                generic_status = Some(s.to_string());
            }
        }
        if out.error_text.is_none() {
            out.error_text = match src.get("error") {
                Some(Value::String(s)) if !s.trim().is_empty() => Some(s.trim().to_owned()),
                Some(Value::Object(obj)) => obj
                    .get("message")
                    .or_else(|| obj.get("code"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned),
                _ => None,
            };
        }
    }
    out.status_hint = explicit_status.or(generic_status);

    let stdout = primary
        .get("stdout")
        .and_then(Value::as_str)
        .or_else(|| secondary.and_then(|s| s.get("stdout").and_then(Value::as_str)))
        .unwrap_or("");
    let stderr = primary
        .get("stderr")
        .and_then(Value::as_str)
        .or_else(|| secondary.and_then(|s| s.get("stderr").and_then(Value::as_str)))
        .unwrap_or("");
    if !stderr.trim().is_empty() {
        out.had_stderr = true;
    }
    if !stdout.is_empty() || !stderr.is_empty() {
        push_section(&mut out.combined, "stdout", stdout);
        push_section(&mut out.combined, "stderr", stderr);
    } else if let Some(agg) = primary
        .get("aggregatedOutput")
        .or_else(|| primary.get("aggregated_output"))
        .or_else(|| primary.get("output"))
        .and_then(Value::as_str)
        .or_else(|| {
            secondary.and_then(|s| {
                s.get("aggregatedOutput")
                    .or_else(|| s.get("output"))
                    .and_then(Value::as_str)
            })
        })
    {
        push_section(&mut out.combined, "", agg);
    } else if let Some(content) = primary
        .get("content")
        .or_else(|| secondary.and_then(|s| s.get("content")))
    {
        collect_content_text(content, &mut out.combined);
    }
    if out.combined.is_empty() {
        if let Some(err) = &out.error_text {
            out.combined.push_str(err);
        }
    }
    if !out.had_stderr && out.combined.to_ascii_lowercase().contains("[stderr]") {
        out.had_stderr = true;
    }
    out
}

/// Emit a `prompt.tool.*` event carrying a typed `command_receipt`.
pub(crate) async fn emit_command_event(
    sink: Option<DeltaSink<'_>>,
    event_type: &str,
    tool_id: &str,
    tool_name: &str,
    title: &str,
    receipt: &CommandReceipt,
) -> Result<(), ServerError> {
    let Some(sink) = sink else {
        return Ok(());
    };
    let session = sink
        .task
        .session_id
        .as_deref()
        .ok_or_else(|| ServerError::InvalidRequest("run has no session".into()))?;
    let kind = ToolKind::CommandExecution;
    let safe_tool_name = sink
        .privacy
        .complete(&tool_output_preview::sanitize_tool_text(tool_name));
    let safe_title = sink
        .privacy
        .complete(&tool_output_preview::sanitize_tool_text(title));
    let mut receipt = receipt.clone();
    if let Some(signal) = receipt.signal.take() {
        receipt.signal = Some(
            sink.privacy
                .complete(&tool_output_preview::sanitize_tool_text(&signal)),
        );
    }
    let data = json!({
        "run_id": sink.task.id,
        "attempt": sink.task.attempts,
        "tool_id": tool_id,
        "tool_name": safe_tool_name,
        "title": safe_title,
        "status": receipt.event_status(),
        "tool_transport": kind.transport(),
        "kind": kind,
        "command_receipt": receipt,
    });
    let ev = crate::event(session, event_type, data);
    if !sink.store.append_prompt_delta(sink.task, &ev).await? {
        return Err(ServerError::InvalidRequest("run stopped".into()));
    }
    Ok(())
}

struct TrackedCommand {
    started: Instant,
    tool_name: String,
    last_output: Option<String>,
}

/// Per-turn tracker for open command invocations so elapsed time is recorded,
/// sanitized intermediate output survives status-only completion updates, and
/// transport disconnects emit `CommandState::Unknown` (never pretending a
/// disconnect proves command failure).
#[derive(Default)]
pub(crate) struct CommandTracker {
    open: HashMap<String, TrackedCommand>,
}

impl CommandTracker {
    pub(crate) fn start(&mut self, command_id: &str, tool_name: &str) {
        self.open
            .entry(command_id.to_owned())
            .or_insert_with(|| TrackedCommand {
                started: Instant::now(),
                tool_name: tool_name.to_owned(),
                last_output: None,
            });
    }

    pub(crate) fn record_output(&mut self, command_id: &str, sanitized_output: &str) {
        if sanitized_output.is_empty() {
            return;
        }
        if let Some(entry) = self.open.get_mut(command_id) {
            entry.last_output = Some(sanitized_output.to_owned());
        }
    }

    pub(crate) fn elapsed_ms(&self, command_id: &str) -> Option<u64> {
        self.open
            .get(command_id)
            .map(|entry| entry.started.elapsed().as_millis().min(u64::MAX as u128) as u64)
    }

    pub(crate) fn finish(&mut self, command_id: &str) -> Option<(u64, String)> {
        self.finish_with_output(command_id)
            .map(|(ms, name, _)| (ms, name))
    }

    pub(crate) fn finish_with_output(
        &mut self,
        command_id: &str,
    ) -> Option<(u64, String, Option<String>)> {
        self.open.remove(command_id).map(|entry| {
            (
                entry.started.elapsed().as_millis().min(u64::MAX as u128) as u64,
                entry.tool_name,
                entry.last_output,
            )
        })
    }

    pub(crate) fn is_tracked(&self, command_id: &str) -> bool {
        self.open.contains_key(command_id)
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.open.is_empty()
    }

    pub(crate) async fn flush_disconnected(&mut self, sink: Option<DeltaSink<'_>>, runtime: &str) {
        self.flush_with(
            sink,
            runtime,
            CommandState::Unknown,
            TerminationReason::TransportDisconnect,
            "prompt.tool.completed",
        )
        .await;
    }

    pub(crate) async fn flush_timed_out(&mut self, sink: Option<DeltaSink<'_>>, runtime: &str) {
        self.flush_with(
            sink,
            runtime,
            CommandState::TimedOut,
            TerminationReason::Timeout,
            "prompt.tool.failed",
        )
        .await;
    }

    async fn flush_with(
        &mut self,
        sink: Option<DeltaSink<'_>>,
        runtime: &str,
        state: CommandState,
        reason: TerminationReason,
        event_type: &str,
    ) {
        let Some(sink) = sink else {
            self.open.clear();
            return;
        };
        let node = sink
            .receipts
            .map(|r| r.execution_node.clone())
            .unwrap_or_else(ExecutionNode::local);
        let pending: Vec<_> = self.open.drain().collect();
        for (command_id, entry) in pending {
            let mut receipt = CommandReceipt::new(
                command_id.clone(),
                sink.task.id.clone(),
                sink.task.attempts,
                node.clone(),
                runtime,
                state,
            );
            receipt.elapsed_ms =
                Some(entry.started.elapsed().as_millis().min(u64::MAX as u128) as u64);
            receipt.termination_reason = Some(reason);
            if let Some(output) = entry.last_output.as_deref() {
                attach_output(&mut receipt, sink, output);
            }
            let _ = emit_command_event(
                Some(sink),
                event_type,
                &command_id,
                &entry.tool_name,
                "",
                &receipt,
            )
            .await;
        }
    }
}

/// Finalize any command receipts still in `queued` or `running` for the given
/// attempt after an outer run cancellation or lease loss drops the execution
/// future before runtime-level trackers can flush. Writes directly via
/// `append_event` because the task is no longer in `running` state.
pub(crate) async fn finalize_open_receipts(
    state: &crate::AppState,
    task: &cuemesh_core::TaskRecord,
    session_id: &str,
    final_state: CommandState,
    final_reason: TerminationReason,
) {
    let Ok(events) = load_run_events(state.store.as_ref(), session_id, &task.id).await else {
        return;
    };
    let open = fold_receipts(&events, None, Some(task.attempts));
    for mut receipt in open {
        if !matches!(receipt.state, CommandState::Queued | CommandState::Running) {
            continue;
        }
        let command_id = receipt.command_id.clone();
        receipt.state = final_state;
        receipt.termination_reason = Some(final_reason);
        let kind = ToolKind::CommandExecution;
        let ev = crate::event(
            session_id,
            "prompt.tool.completed",
            json!({
                "run_id": task.id,
                "attempt": task.attempts,
                "tool_id": command_id,
                "tool_name": "",
                "title": "",
                "status": receipt.event_status(),
                "tool_transport": kind.transport(),
                "kind": kind,
                "command_receipt": receipt,
            }),
        );
        let _ = state.store.append_event(&ev).await;
    }
}

/// Build a `CommandReceipt` for a running command from a `DeltaSink`.
pub(crate) fn running_receipt(
    sink: DeltaSink<'_>,
    command_id: &str,
    runtime: &str,
    state: CommandState,
    elapsed_ms: Option<u64>,
) -> CommandReceipt {
    let node = sink
        .receipts
        .map(|r| r.execution_node.clone())
        .unwrap_or_else(ExecutionNode::local);
    let mut receipt = CommandReceipt::new(
        command_id,
        sink.task.id.clone(),
        sink.task.attempts,
        node,
        runtime,
        state,
    );
    receipt.elapsed_ms = elapsed_ms;
    receipt
}

/// Load every persisted event for `(session_id, run_id)` across all
/// `Store::event_page` pages so long streaming runs never silently drop
/// command receipts past the 128-event page cap.
pub(crate) async fn load_run_events(
    store: &dyn crate::Store,
    session_id: &str,
    run_id: &str,
) -> Result<Vec<EventRecord>, ServerError> {
    let mut after = -1_i64;
    let mut events = Vec::new();
    loop {
        let page = store.event_page(session_id, Some(run_id), after).await?;
        let Some(last) = page.last() else {
            break;
        };
        let next_after = last.seq;
        if next_after <= after {
            break;
        }
        events.extend(page);
        after = next_after;
    }
    Ok(events)
}

/// Look up cached ACP `initialize` `agentCapabilities` for `(agent_id, session_id)`
/// without waiting on an in-flight `AcpProcess` prompt lock.
pub(crate) fn acp_agent_capabilities_for(
    scope: &accounts::AccountScope,
    agent_id: &str,
    session_id: &str,
) -> Option<Value> {
    let map = scope.acp_agent_capabilities.read().ok()?;
    map.iter()
        .find(|(key, _)| key.0 == agent_id && key.1.as_deref() == Some(session_id))
        .map(|(_, value)| value.clone())
}

/// Fold a run's persisted event stream into deduplicated latest receipts per
/// `(attempt, command_id)`, preserving first-seen event sequence order.
/// Replay/reconnect reads never duplicate commands.
pub(crate) fn fold_receipts(
    events: &[EventRecord],
    command_id_filter: Option<&str>,
    attempt_filter: Option<i64>,
) -> Vec<CommandReceipt> {
    let mut positions: HashMap<(i64, String), usize> = HashMap::new();
    let mut ordered: Vec<CommandReceipt> = Vec::new();
    for ev in events {
        let Some(raw) = ev.data.get("command_receipt") else {
            continue;
        };
        let Ok(receipt) = serde_json::from_value::<CommandReceipt>(raw.clone()) else {
            continue;
        };
        if let Some(id) = command_id_filter {
            if receipt.command_id != id {
                continue;
            }
        }
        if let Some(attempt) = attempt_filter {
            if receipt.attempt != attempt {
                continue;
            }
        }
        let key = (receipt.attempt, receipt.command_id.clone());
        if let Some(&pos) = positions.get(&key) {
            ordered[pos] = receipt;
        } else {
            positions.insert(key, ordered.len());
            ordered.push(receipt);
        }
    }
    ordered
}

/// Query parameters for `GET /api/v1/runs/{id}/commands`.
#[derive(Debug, Default, Deserialize)]
pub(crate) struct RunCommandsQuery {
    #[serde(default)]
    pub(crate) command_id: Option<String>,
    #[serde(default)]
    pub(crate) attempt: Option<i64>,
}

/// Read-only HTTP handler: `GET /api/v1/runs/{id}/commands`.
/// Returns deduplicated normalized command receipts and runtime capability
/// without triggering execution or duplicating side effects.
pub(crate) async fn run_commands(
    accounts::ScopedState(state): accounts::ScopedState,
    Path(id): Path<String>,
    Query(query): Query<RunCommandsQuery>,
) -> Result<Json<Value>, ServerError> {
    let task = state
        .store
        .get_task(&id)
        .await?
        .ok_or_else(|| ServerError::NotFound(id.clone()))?;
    let session_id = task
        .session_id
        .as_deref()
        .ok_or_else(|| ServerError::InvalidRequest("run has no session".into()))?;
    crate::ensure_session(&state, session_id).await?;
    let events = load_run_events(state.store.as_ref(), session_id, &id).await?;
    let commands = fold_receipts(&events, query.command_id.as_deref(), query.attempt);
    let directory = crate::custom_agents::for_agent(&state, &task.agent_id)
        .await
        .ok();
    let agent = directory
        .as_deref()
        .and_then(|dir| dir.agent(&task.agent_id).ok());
    let entrypoint = agent.and_then(|a| a.entrypoints.get("acp"));
    let acp_caps = acp_agent_capabilities_for(&state, &task.agent_id, session_id);
    let capability = if task.kind == crate::execution_nodes::TASK_KIND {
        ReceiptCapability {
            status: ReceiptCapabilityStatus::Supported,
            runtime: crate::execution_nodes::PROTOCOL.to_owned(),
            source: "execution-node".into(),
            supports_exit_code: true,
            supports_output_artifact: false,
            supports_elapsed_ms: true,
            reason: None,
        }
    } else {
        receipt_capability(agent, entrypoint, acp_caps.as_ref())
    };
    let cursor = events.last().map(|ev| ev.seq).unwrap_or(-1);
    Ok(Json(json!({
        "run_id": task.id,
        "session_id": session_id,
        "task_status": task.status,
        "attempts": task.attempts,
        "event_cursor": cursor,
        "capability": capability,
        "commands": commands,
    })))
}

/// Execute a local command directly and emit a normalized `CommandReceipt`.
/// Uses `CREATE_NO_WINDOW` on Windows and never auto-retries.
#[cfg(test)]
pub(crate) async fn run_local_command_receipt(
    sink: DeltaSink<'_>,
    command_id: &str,
    program: &str,
    args: &[&str],
    timeout_duration: Option<std::time::Duration>,
) -> Result<CommandReceipt, ServerError> {
    let started = Instant::now();
    let node = sink
        .receipts
        .map(|r| r.execution_node.clone())
        .unwrap_or_else(ExecutionNode::local);

    let mut running = CommandReceipt::new(
        command_id,
        sink.task.id.clone(),
        sink.task.attempts,
        node.clone(),
        "local-exec",
        CommandState::Running,
    );
    running.elapsed_ms = Some(0);
    emit_command_event(
        Some(sink),
        "prompt.tool.started",
        command_id,
        program,
        program,
        &running,
    )
    .await?;

    let mut cmd = tokio::process::Command::new(program);
    cmd.args(args)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    #[cfg(windows)]
    cmd.creation_flags(0x0800_0000);

    let mut receipt = CommandReceipt::new(
        command_id,
        sink.task.id.clone(),
        sink.task.attempts,
        node,
        "local-exec",
        CommandState::Unknown,
    );

    let spawn_result = cmd.spawn();
    match spawn_result {
        Err(error) => {
            receipt.elapsed_ms = Some(started.elapsed().as_millis().min(u64::MAX as u128) as u64);
            receipt.state = CommandState::LaunchFailed;
            receipt.termination_reason = Some(TerminationReason::LaunchError);
            attach_output(&mut receipt, sink, &error.to_string());
        }
        Ok(child) => {
            let output_result = match timeout_duration {
                Some(limit) => tokio::time::timeout(limit, child.wait_with_output()).await,
                None => Ok(child.wait_with_output().await),
            };
            receipt.elapsed_ms = Some(started.elapsed().as_millis().min(u64::MAX as u128) as u64);
            match output_result {
                Err(_) => {
                    receipt.state = CommandState::TimedOut;
                    receipt.termination_reason = Some(TerminationReason::Timeout);
                    receipt.output_summary = Some("command timed out".to_string());
                }
                Ok(Err(error)) => {
                    receipt.state = CommandState::Unknown;
                    receipt.termination_reason = Some(TerminationReason::Unknown);
                    attach_output(&mut receipt, sink, &error.to_string());
                }
                Ok(Ok(output)) => {
                    let stdout = String::from_utf8_lossy(&output.stdout);
                    let stderr = String::from_utf8_lossy(&output.stderr);
                    let had_stderr = !stderr.trim().is_empty();
                    let exit_code = output.status.code();
                    let (state, reason, stderr_warning) =
                        classify_outcome(exit_code, None, None, None, had_stderr, false);
                    receipt.state = state;
                    receipt.exit_code = exit_code;
                    receipt.termination_reason = Some(reason);
                    receipt.has_stderr_warning = stderr_warning;
                    let mut combined = String::new();
                    push_section(&mut combined, "stdout", &stdout);
                    push_section(&mut combined, "stderr", &stderr);
                    attach_output(&mut receipt, sink, &combined);
                }
            }
        }
    }

    let event_type = if receipt.is_failed_event() {
        "prompt.tool.failed"
    } else {
        "prompt.tool.completed"
    };
    emit_command_event(
        Some(sink),
        event_type,
        command_id,
        program,
        program,
        &receipt,
    )
    .await?;
    Ok(receipt)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        conversations, new_session, now, run_approvals, timestamp_after_seconds, TaskRecord,
    };
    use cuemesh_persist::{SqliteStore, Store};
    use tempfile::tempdir;

    async fn test_context() -> (
        tempfile::TempDir,
        SqliteStore,
        ArtifactStore,
        TaskRecord,
        String,
    ) {
        let dir = tempdir().unwrap();
        let store = SqliteStore::open_memory().unwrap();
        store.migrate().await.unwrap();
        let artifacts = ArtifactStore::open(dir.path().join("tool-outputs")).unwrap();
        let session = new_session("tester");
        store.upsert_session(&session).await.unwrap();
        let at = now();
        let task: TaskRecord = serde_json::from_value(json!({
            "id": "run_cmd_1",
            "agent_id": "tester",
            "session_id": session.id,
            "source": "fixture",
            "kind": "prompt",
            "prompt": "test commands",
            "status": "queued",
            "attempts": 0,
            "max_attempts": 2,
            "run_after": at,
            "created_at": at,
            "updated_at": at
        }))
        .unwrap();
        store.enqueue_task(&task, None).await.unwrap();
        let claim = store
            .claim_next_task(&at, &timestamp_after_seconds(120), "worker")
            .await
            .unwrap()
            .unwrap();
        let user = conversations::message_record(&session.id, "user", "run commands");
        assert!(store.prepare_prompt_attempt(&claim, &user).await.unwrap());
        let approvals = run_approvals::PendingRunApprovals::default();
        let privacy = crate::stream_privacy::Stream::default();
        let sink = DeltaSink {
            store: &store,
            task: &claim,
            approvals: &approvals,
            media: None,
            privacy: &privacy,
            receipts: None,
        };
        sink.mark_dispatch(&user).await.unwrap();
        (dir, store, artifacts, claim, session.id)
    }

    #[test]
    fn classify_distinguishes_exit_stderr_warning_launch_timeout_cancel_and_disconnect() {
        let (state, reason, warn) =
            classify_outcome(Some(0), None, Some("completed"), None, true, false);
        assert_eq!(state, CommandState::Exited);
        assert_eq!(reason, TerminationReason::Exit);
        assert!(warn);

        let (state, reason, warn) =
            classify_outcome(Some(7), None, Some("failed"), None, true, true);
        assert_eq!(state, CommandState::Exited);
        assert_eq!(reason, TerminationReason::Exit);
        assert!(!warn);

        let (state, reason, _) = classify_outcome(
            None,
            None,
            None,
            Some("program not found: ENOENT"),
            false,
            true,
        );
        assert_eq!(state, CommandState::LaunchFailed);
        assert_eq!(reason, TerminationReason::LaunchError);

        let (state, reason, _) = classify_outcome(None, None, Some("timedOut"), None, false, true);
        assert_eq!(state, CommandState::TimedOut);
        assert_eq!(reason, TerminationReason::Timeout);

        let (state, reason, _) =
            classify_outcome(None, None, Some("cancelled"), None, false, false);
        assert_eq!(state, CommandState::Cancelled);
        assert_eq!(reason, TerminationReason::Cancelled);

        let (state, reason, _) =
            classify_outcome(None, None, Some("disconnected"), None, false, false);
        assert_eq!(state, CommandState::Unknown);
        assert_eq!(reason, TerminationReason::TransportDisconnect);
        assert_eq!(state.tool_event_status(None), "unknown");
    }

    #[test]
    fn apply_outcome_handles_signal_missing_exit_code_and_content_diagnostics() {
        let base = || {
            CommandReceipt::new(
                "cmd-x",
                "run-1",
                1,
                ExecutionNode::local(),
                "claude-cli",
                CommandState::Running,
            )
        };

        // Explicit failure with no exit_code preserves failed semantics instead of unknown.
        let mut r = base();
        let extracted = extract_payload(
            &json!({"is_error": true, "content": [{"type": "text", "text": "syntax error"}]}),
            None,
        );
        apply_outcome(&mut r, &extracted, Some("failed"), true);
        assert_eq!(r.state, CommandState::Exited);
        assert_eq!(r.termination_reason, Some(TerminationReason::Unknown));
        assert_eq!(r.event_status(), "failed");
        assert!(r.is_failed_event());

        // Round-trip through JSON preserves explicit_failure status.
        let round_tripped: CommandReceipt =
            serde_json::from_value(serde_json::to_value(&r).unwrap()).unwrap();
        assert_eq!(round_tripped.event_status(), "failed");
        assert!(round_tripped.is_failed_event());

        // Error markers inside content/stderr are classified on explicit failures.
        let mut r_launch = base();
        let launch = extract_payload(
            &json!({"is_error": true, "content": "bash: missing-tool: command not found"}),
            None,
        );
        apply_outcome(&mut r_launch, &launch, None, true);
        assert_eq!(r_launch.state, CommandState::LaunchFailed);
        assert_eq!(
            r_launch.termination_reason,
            Some(TerminationReason::LaunchError)
        );
        assert_eq!(r_launch.event_status(), "failed");

        // Successful command mentioning "timeout" in output must NOT be misclassified.
        let mut r_ok = base();
        let ok_out = extract_payload(
            &json!({"status": "completed", "stdout": "matched timeout in docs"}),
            None,
        );
        apply_outcome(&mut r_ok, &ok_out, Some("completed"), false);
        assert_eq!(r_ok.state, CommandState::Exited);
        assert_eq!(r_ok.termination_reason, Some(TerminationReason::Exit));
        assert_eq!(r_ok.event_status(), "done");
        assert!(!r_ok.is_failed_event());

        // Signal termination reports TerminationReason::Signal and failed status.
        let mut r_sig = base();
        let sig = extract_payload(&json!({"signal": "SIGKILL"}), None);
        apply_outcome(&mut r_sig, &sig, None, false);
        assert_eq!(r_sig.state, CommandState::Exited);
        assert_eq!(r_sig.signal.as_deref(), Some("SIGKILL"));
        assert_eq!(r_sig.termination_reason, Some(TerminationReason::Signal));
        assert_eq!(r_sig.event_status(), "failed");
        assert!(r_sig.is_failed_event());

        // Nonzero exit with signal preserves exit_code and marks TerminationReason::Signal.
        let mut r_sig_code = base();
        let sig_code = extract_payload(&json!({"exitCode": 137, "signal": "SIGKILL"}), None);
        apply_outcome(&mut r_sig_code, &sig_code, Some("failed"), true);
        assert_eq!(r_sig_code.state, CommandState::Exited);
        assert_eq!(r_sig_code.exit_code, Some(137));
        assert_eq!(r_sig_code.signal.as_deref(), Some("SIGKILL"));
        assert_eq!(
            r_sig_code.termination_reason,
            Some(TerminationReason::Signal)
        );
        assert_eq!(r_sig_code.event_status(), "failed");
    }

    #[test]
    fn execution_node_and_unsupported_capability_are_honest() {
        let model_agent = AgentManifest {
            agent_type: AgentType::ModelApi,
            ..Default::default()
        };
        let cap = receipt_capability(Some(&model_agent), None, None);
        assert_eq!(cap.status, ReceiptCapabilityStatus::Unsupported);
        assert!(!cap.supports_exit_code);

        let local_entry: Entrypoint =
            serde_json::from_value(json!({"command": ["codex", "app-server"]})).unwrap();
        assert_eq!(
            execution_node_for_entrypoint(&local_entry).kind,
            ExecutionNodeKind::Local
        );

        let sandbox_entry: Entrypoint = serde_json::from_value(json!({
            "command": ["codex", "app-server"],
            "sandbox": "workspace-write"
        }))
        .unwrap();
        assert_eq!(
            execution_node_for_entrypoint(&sandbox_entry),
            ExecutionNode::sandbox(Some("workspace-write".into()))
        );

        let remote_entry: Entrypoint = serde_json::from_value(json!({
            "endpoint": "https://example.invalid/acp"
        }))
        .unwrap();
        assert_eq!(
            execution_node_for_entrypoint(&remote_entry).kind,
            ExecutionNodeKind::Remote
        );
    }

    #[tokio::test]
    async fn real_windows_commands_distinguish_stderr_warning_nonzero_exit_and_missing_binary() {
        let (_dir, store, artifacts, claim, session_id) = test_context().await;
        let approvals = run_approvals::PendingRunApprovals::default();
        let privacy = crate::stream_privacy::Stream::default();
        let node = ExecutionNode::local();
        let receipt_sink = ReceiptSink {
            store: Some(&artifacts),
            base_url: "http://127.0.0.1:0",
            execution_node: &node,
        };
        let sink = DeltaSink {
            store: &store,
            task: &claim,
            approvals: &approvals,
            media: None,
            privacy: &privacy,
            receipts: Some(receipt_sink),
        };

        #[cfg(windows)]
        let (warn_prog, warn_args, fail_prog, fail_args) = (
            "cmd.exe",
            vec!["/c", "echo warn-msg 1>&2 && echo ok-msg && exit /b 0"],
            "cmd.exe",
            vec!["/c", "echo fail-msg 1>&2 && exit /b 7"],
        );
        #[cfg(not(windows))]
        let (warn_prog, warn_args, fail_prog, fail_args) = (
            "sh",
            vec!["-c", "echo warn-msg >&2; echo ok-msg; exit 0"],
            "sh",
            vec!["-c", "echo fail-msg >&2; exit 7"],
        );

        let warn_receipt = run_local_command_receipt(sink, "cmd-warn", warn_prog, &warn_args, None)
            .await
            .unwrap();
        assert_eq!(warn_receipt.state, CommandState::Exited);
        assert_eq!(warn_receipt.exit_code, Some(0));
        assert!(warn_receipt.has_stderr_warning);
        assert_eq!(warn_receipt.event_status(), "done");
        assert_eq!(
            warn_receipt.termination_reason,
            Some(TerminationReason::Exit)
        );
        assert!(warn_receipt.elapsed_ms.is_some());
        assert!(warn_receipt
            .output_summary
            .as_deref()
            .unwrap_or("")
            .contains("warn-msg"));

        let fail_receipt = run_local_command_receipt(sink, "cmd-fail", fail_prog, &fail_args, None)
            .await
            .unwrap();
        assert_eq!(fail_receipt.state, CommandState::Exited);
        assert_eq!(fail_receipt.exit_code, Some(7));
        assert_eq!(fail_receipt.event_status(), "failed");
        assert!(!fail_receipt.has_stderr_warning);

        let missing_receipt = run_local_command_receipt(
            sink,
            "cmd-missing",
            "cuemesh-definitely-missing-command-159",
            &[],
            None,
        )
        .await
        .unwrap();
        assert_eq!(missing_receipt.state, CommandState::LaunchFailed);
        assert_eq!(missing_receipt.exit_code, None);
        assert_eq!(
            missing_receipt.termination_reason,
            Some(TerminationReason::LaunchError)
        );
        assert_eq!(missing_receipt.event_status(), "failed");

        // Enclosing task status stays independent of command failures.
        assert_eq!(
            store.get_task(&claim.id).await.unwrap().unwrap().status,
            "running"
        );

        // Reconnect folds events cleanly with no duplicate commands.
        let events = store
            .event_page(&session_id, Some(&claim.id), -1)
            .await
            .unwrap();
        let folded = fold_receipts(&events, None, None);
        assert_eq!(folded.len(), 3);
        let ids: Vec<_> = folded.iter().map(|r| r.command_id.as_str()).collect();
        assert_eq!(ids, vec!["cmd-warn", "cmd-fail", "cmd-missing"]);
    }

    #[tokio::test]
    async fn large_output_is_bounded_redacted_and_linked_as_authorized_artifact() {
        let (_dir, store, artifacts, claim, session_id) = test_context().await;
        let approvals = run_approvals::PendingRunApprovals::default();
        let privacy = crate::stream_privacy::Stream::default();
        let node = ExecutionNode::sandbox(Some("test-sandbox".into()));
        let sink = DeltaSink {
            store: &store,
            task: &claim,
            approvals: &approvals,
            media: None,
            privacy: &privacy,
            receipts: Some(ReceiptSink {
                store: Some(&artifacts),
                base_url: "http://127.0.0.1:0",
                execution_node: &node,
            }),
        };

        let huge = format!(
            "\u{1b}[31mSTART\u{1b}[0m api_key=super-secret-value-999\n{}\nEND_SENTINEL",
            "line-payload\n".repeat(400)
        );
        let mut receipt = running_receipt(
            sink,
            "cmd-huge",
            "codex-app-server",
            CommandState::Exited,
            Some(42),
        );
        receipt.exit_code = Some(1);
        receipt.termination_reason = Some(TerminationReason::Exit);
        attach_output(&mut receipt, sink, &huge);

        assert!(receipt.output_bounded);
        let summary = receipt.output_summary.as_deref().unwrap();
        assert!(summary.chars().count() < huge.chars().count());
        assert!(!summary.contains("super-secret-value-999"));
        assert!(!summary.contains("\u{1b}[31m"));
        assert!(summary.contains("START"));
        assert!(summary.contains("END_SENTINEL"));
        let artifact = receipt.log_artifact.as_ref().expect("artifact linked");
        let page = tool_output_preview::read_tool_output_range(
            &artifacts,
            &tool_output_preview::ToolOutputRange {
                id: &artifact.id,
                session_id: &session_id,
                read_token: &artifact.read_token,
                file: None,
                start_line: 0,
                end_line: 10,
                char_offset: 0,
            },
        )
        .unwrap();
        let first_line = page["lines"][0].as_str().unwrap();
        assert!(!first_line.contains("super-secret-value-999"));
        assert!(first_line.contains("[REDACTED]"));

        // Foreign session cannot read the linked log artifact.
        let denied = tool_output_preview::read_tool_output_range(
            &artifacts,
            &tool_output_preview::ToolOutputRange {
                id: &artifact.id,
                session_id: "other-session",
                read_token: &artifact.read_token,
                file: None,
                start_line: 0,
                end_line: 10,
                char_offset: 0,
            },
        );
        assert!(matches!(
            denied,
            Err(tool_output_preview::ToolOutputError::Forbidden)
        ));

        emit_command_event(
            Some(sink),
            "prompt.tool.failed",
            "cmd-huge",
            "bash",
            "bash",
            &receipt,
        )
        .await
        .unwrap();
        let events = store
            .event_page(&session_id, Some(&claim.id), -1)
            .await
            .unwrap();
        let folded = fold_receipts(&events, Some("cmd-huge"), Some(claim.attempts));
        assert_eq!(folded.len(), 1);
        assert_eq!(folded[0].exit_code, Some(1));
        assert_eq!(folded[0].execution_node.kind, ExecutionNodeKind::Sandbox);
    }

    #[tokio::test]
    async fn transport_disconnect_records_unknown_not_failure() {
        let (_dir, store, _artifacts, claim, session_id) = test_context().await;
        let approvals = run_approvals::PendingRunApprovals::default();
        let privacy = crate::stream_privacy::Stream::default();
        let sink = DeltaSink {
            store: &store,
            task: &claim,
            approvals: &approvals,
            media: None,
            privacy: &privacy,
            receipts: None,
        };
        let mut tracker = CommandTracker::default();
        tracker.start("cmd-inflight", "bash");
        tracker.flush_disconnected(Some(sink), "acp").await;

        let events = store
            .event_page(&session_id, Some(&claim.id), -1)
            .await
            .unwrap();
        let folded = fold_receipts(&events, None, None);
        assert_eq!(folded.len(), 1);
        assert_eq!(folded[0].state, CommandState::Unknown);
        assert_eq!(
            folded[0].termination_reason,
            Some(TerminationReason::TransportDisconnect)
        );
        assert_eq!(folded[0].event_status(), "unknown");
        assert_eq!(folded[0].exit_code, None);
    }

    #[tokio::test]
    async fn acp_terminal_updates_and_reconnect_fold_without_replaying_commands() {
        let (_dir, store, artifacts, claim, session_id) = test_context().await;
        let approvals = run_approvals::PendingRunApprovals::default();
        let privacy = crate::stream_privacy::Stream::default();
        let node = ExecutionNode::remote(Some("node-1".into()));
        let sink = DeltaSink {
            store: &store,
            task: &claim,
            approvals: &approvals,
            media: None,
            privacy: &privacy,
            receipts: Some(ReceiptSink {
                store: Some(&artifacts),
                base_url: "http://127.0.0.1:0",
                execution_node: &node,
            }),
        };
        let mut tracker = CommandTracker::default();
        let start = json!({
            "sessionUpdate": "tool_call",
            "toolCallId": "acp-cmd-1",
            "kind": "execute",
            "title": "cargo test",
            "status": "in_progress"
        });
        crate::acp_emit_command_receipt(&start, Some(sink), &mut tracker)
            .await
            .unwrap();
        let end = json!({
            "sessionUpdate": "tool_call_update",
            "toolCallId": "acp-cmd-1",
            "status": "completed",
            "rawOutput": {
                "exitCode": 0,
                "stdout": "all passed",
                "stderr": "warning: unused variable"
            }
        });
        crate::acp_emit_command_receipt(&end, Some(sink), &mut tracker)
            .await
            .unwrap();

        let events = store
            .event_page(&session_id, Some(&claim.id), -1)
            .await
            .unwrap();
        let folded = fold_receipts(&events, None, None);
        assert_eq!(folded.len(), 1);
        assert_eq!(folded[0].command_id, "acp-cmd-1");
        assert_eq!(folded[0].execution_node.kind, ExecutionNodeKind::Remote);
        assert_eq!(folded[0].state, CommandState::Exited);
        assert_eq!(folded[0].exit_code, Some(0));
        assert!(folded[0].has_stderr_warning);
        assert_eq!(folded[0].event_status(), "done");

        // Reconnect from mid-stream cursor sees only subsequent events and
        // never produces duplicate receipts.
        let mid_cursor = events.first().unwrap().seq;
        let tail = store
            .event_page(&session_id, Some(&claim.id), mid_cursor)
            .await
            .unwrap();
        let tail_folded = fold_receipts(&tail, None, None);
        assert_eq!(tail_folded.len(), 1);
        assert_eq!(tail_folded[0].state, CommandState::Exited);

        // Timed-out command emits distinct TimedOut state.
        let mut timeout_tracker = CommandTracker::default();
        timeout_tracker.start("acp-cmd-timeout", "sleep");
        timeout_tracker.flush_timed_out(Some(sink), "acp").await;
        let after_timeout = store
            .event_page(&session_id, Some(&claim.id), -1)
            .await
            .unwrap();
        let timeout_receipt = fold_receipts(&after_timeout, Some("acp-cmd-timeout"), None);
        assert_eq!(timeout_receipt.len(), 1);
        assert_eq!(timeout_receipt[0].state, CommandState::TimedOut);
        assert_eq!(
            timeout_receipt[0].termination_reason,
            Some(TerminationReason::Timeout)
        );
        assert_eq!(timeout_receipt[0].event_status(), "failed");
    }

    #[tokio::test]
    async fn run_commands_http_route_reports_receipts_and_unsupported_capability() {
        use axum::body::Body;
        use axum::http::{Request, StatusCode};
        use tower::ServiceExt;

        let tmp = tempdir().unwrap();
        let manifests = tmp.path().join("manifests");
        std::fs::create_dir_all(&manifests).unwrap();
        std::fs::write(
            manifests.join("team.cuemesh.yaml"),
            "apiVersion: cuemesh.dev/v1\nkind: Team\nmetadata: { name: t }\nagents:\n  - id: cloud-model\n    name: Cloud\n    type: model-api\n    entrypoints:\n      model:\n        protocol: responses\n        base_url: http://127.0.0.1:9999\n        model: gpt-5\n",
        )
        .unwrap();
        let store = std::sync::Arc::new(SqliteStore::open_memory().unwrap());
        store.migrate().await.unwrap();
        let directory =
            cuemesh_core::Directory::new(cuemesh_manifest::ManifestSet::load(&manifests).unwrap());
        let state = crate::AppState::new(directory, store, "local", "127.0.0.1:0", None)
            .unwrap()
            .with_manifest_directory(manifests);
        let app = crate::router(state.clone());

        let session = new_session("cloud-model");
        state.store.upsert_session(&session).await.unwrap();
        let at = now();
        let task: TaskRecord = serde_json::from_value(json!({
            "id": "run_http_cmd",
            "agent_id": "cloud-model",
            "session_id": session.id,
            "source": "test",
            "kind": "prompt",
            "prompt": "hi",
            "status": "queued",
            "attempts": 0,
            "max_attempts": 1,
            "run_after": at,
            "created_at": at,
            "updated_at": at
        }))
        .unwrap();
        state.store.enqueue_task(&task, None).await.unwrap();

        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/api/v1/runs/run_http_cmd/commands")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), 64 * 1024)
            .await
            .unwrap();
        let json: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["run_id"], "run_http_cmd");
        assert_eq!(json["capability"]["status"], "unsupported");
        assert_eq!(json["capability"]["runtime"], "model-api");
        assert_eq!(json["commands"], json!([]));
    }

    #[tokio::test]
    async fn run_commands_paginates_past_128_events_preserves_order_and_reports_acp_terminal() {
        use axum::body::Body;
        use axum::http::{Request, StatusCode};
        use tower::ServiceExt;

        let tmp = tempdir().unwrap();
        let manifests = tmp.path().join("manifests");
        std::fs::create_dir_all(&manifests).unwrap();
        std::fs::write(
            manifests.join("team.cuemesh.yaml"),
            "apiVersion: cuemesh.dev/v1\nkind: Team\nmetadata: { name: t }\nagents:\n  - id: acp-term\n    name: ACP\n    entrypoints:\n      acp:\n        command: [\"echo\", \"acp\"]\n",
        )
        .unwrap();
        let store = std::sync::Arc::new(SqliteStore::open_memory().unwrap());
        store.migrate().await.unwrap();
        let directory =
            cuemesh_core::Directory::new(cuemesh_manifest::ManifestSet::load(&manifests).unwrap());
        let state = crate::AppState::new(directory, store, "local", "127.0.0.1:0", None)
            .unwrap()
            .with_manifest_directory(manifests);

        let session = new_session("acp-term");
        state.store.upsert_session(&session).await.unwrap();
        // Cache ACP initialize agentCapabilities advertising terminal: true.
        state.acp_agent_capabilities.write().unwrap().insert(
            crate::acp_session_key("acp-term", "upstream-1", Some(&session.id)),
            json!({ "terminal": true }),
        );

        let at = now();
        let task: TaskRecord = serde_json::from_value(json!({
            "id": "run_paged_cmd",
            "agent_id": "acp-term",
            "session_id": session.id,
            "source": "test",
            "kind": "prompt",
            "prompt": "hi",
            "status": "queued",
            "attempts": 1,
            "max_attempts": 1,
            "run_after": at,
            "created_at": at,
            "updated_at": at
        }))
        .unwrap();
        state.store.enqueue_task(&task, None).await.unwrap();

        // Emit >128 streaming events before the command receipts so a single
        // event_page call would silently drop both commands.
        for i in 0..140 {
            let ev = crate::event(
                &session.id,
                "prompt.delta",
                json!({ "run_id": task.id, "text": format!("d-{i}") }),
            );
            state.store.append_event(&ev).await.unwrap();
        }
        let emit = |id: &str, state_kind: CommandState, exit_code: Option<i32>| {
            let mut receipt = CommandReceipt::new(
                id,
                task.id.clone(),
                1,
                ExecutionNode::local(),
                "acp",
                state_kind,
            );
            receipt.exit_code = exit_code;
            crate::event(
                &session.id,
                "prompt.tool.completed",
                json!({
                    "run_id": task.id,
                    "attempt": 1,
                    "tool_id": id,
                    "command_receipt": receipt,
                }),
            )
        };
        // Intentionally use cmd-2 before cmd-10 so lexicographic sorting would invert them.
        state
            .store
            .append_event(&emit("cmd-2", CommandState::Running, None))
            .await
            .unwrap();
        state
            .store
            .append_event(&emit("cmd-10", CommandState::Running, None))
            .await
            .unwrap();
        state
            .store
            .append_event(&emit("cmd-10", CommandState::Exited, Some(0)))
            .await
            .unwrap();
        let last_ev = emit("cmd-2", CommandState::Exited, Some(0));
        state.store.append_event(&last_ev).await.unwrap();

        let app = crate::router(state.clone());
        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/api/v1/runs/run_paged_cmd/commands")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), 64 * 1024)
            .await
            .unwrap();
        let json: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["capability"]["status"], "supported");
        assert_eq!(json["capability"]["source"], "acp-terminal");
        assert_eq!(json["capability"]["supports_exit_code"], true);

        let commands = json["commands"].as_array().unwrap();
        assert_eq!(commands.len(), 2);
        assert_eq!(commands[0]["command_id"], "cmd-2");
        assert_eq!(commands[0]["state"], "exited");
        assert_eq!(commands[1]["command_id"], "cmd-10");
        assert_eq!(commands[1]["state"], "exited");
        assert!(json["event_cursor"].as_i64().unwrap() >= 143);
    }

    #[test]
    fn apply_outcome_gates_error_text_and_prefers_secondary_explicit_flags() {
        let base = || {
            CommandReceipt::new(
                "cmd-edge",
                "run-1",
                1,
                ExecutionNode::local(),
                "acp",
                CommandState::Running,
            )
        };

        // Completed command with non-empty error text containing "not found"
        // must not be reclassified as LaunchFailed when exit_code is absent.
        let mut ok_with_err_text = base();
        let extracted = extract_payload(
            &json!({"status": "completed", "error": "lookup: key not found"}),
            None,
        );
        apply_outcome(&mut ok_with_err_text, &extracted, Some("completed"), false);
        assert_eq!(ok_with_err_text.state, CommandState::Exited);
        assert_eq!(
            ok_with_err_text.termination_reason,
            Some(TerminationReason::Exit)
        );
        assert_eq!(ok_with_err_text.event_status(), "done");

        // Secondary rawOutput timedOut flag overrides generic primary status: "completed".
        let mut secondary_timeout = base();
        let extracted_to = extract_payload(
            &json!({"status": "completed"}),
            Some(&json!({"timedOut": true})),
        );
        apply_outcome(
            &mut secondary_timeout,
            &extracted_to,
            extracted_to.status_hint.as_deref(),
            false,
        );
        assert_eq!(secondary_timeout.state, CommandState::TimedOut);
        assert_eq!(
            secondary_timeout.termination_reason,
            Some(TerminationReason::Timeout)
        );
        assert_eq!(secondary_timeout.event_status(), "failed");
    }

    #[test]
    fn execution_node_for_turn_matches_codex_default_sandbox_policy() {
        let codex_default: Entrypoint = serde_json::from_value(json!({
            "command": ["codex", "app-server"],
            "protocol": "codex-app-server"
        }))
        .unwrap();
        assert_eq!(
            execution_node_for_turn(&codex_default, None),
            ExecutionNode::sandbox(Some("read-only".into()))
        );
        let full_access = json!({"permission_mode": "danger-full-access"}).to_string();
        assert_eq!(
            execution_node_for_turn(&codex_default, Some(&full_access)),
            ExecutionNode::local()
        );
        let workspace_write = json!({"permission_mode": "workspace-write"}).to_string();
        assert_eq!(
            execution_node_for_turn(&codex_default, Some(&workspace_write)),
            ExecutionNode::sandbox(Some("workspace-write".into()))
        );
    }

    #[tokio::test]
    async fn acp_status_only_completion_retains_output_and_cancel_finalizes_open_receipts() {
        let (_dir, store, artifacts, claim, session_id) = test_context().await;
        let approvals = run_approvals::PendingRunApprovals::default();
        let privacy = crate::stream_privacy::Stream::default();
        let node = ExecutionNode::local();
        let sink = DeltaSink {
            store: &store,
            task: &claim,
            approvals: &approvals,
            media: None,
            privacy: &privacy,
            receipts: Some(ReceiptSink {
                store: Some(&artifacts),
                base_url: "http://127.0.0.1:0",
                execution_node: &node,
            }),
        };
        let mut tracker = CommandTracker::default();
        crate::acp_emit_command_receipt(
            &json!({
                "sessionUpdate": "tool_call",
                "toolCallId": "acp-retain",
                "kind": "execute",
                "title": "echo hi password=\"title secret\"",
                "status": "in_progress",
                "content": "retained stdout password=\"first second\""
            }),
            Some(sink),
            &mut tracker,
        )
        .await
        .unwrap();
        // Status-only completion update with no content/output.
        crate::acp_emit_command_receipt(
            &json!({
                "sessionUpdate": "tool_call_update",
                "toolCallId": "acp-retain",
                "status": "completed",
                "title": "echo done token=\"end secret\"",
                "signal": "SIGTERM api_key=\"sig secret\""
            }),
            Some(sink),
            &mut tracker,
        )
        .await
        .unwrap();
        let events = load_run_events(&store, &session_id, &claim.id)
            .await
            .unwrap();
        for ev in events
            .iter()
            .filter(|ev| ev.data.get("tool_id").and_then(Value::as_str) == Some("acp-retain"))
        {
            let title = ev.data.get("title").and_then(Value::as_str).unwrap_or("");
            assert!(
                !title.contains("title") && !title.contains("secret"),
                "leaked title secret: {title}"
            );
            assert!(
                !title.contains("end") && !title.contains("secret"),
                "leaked title secret: {title}"
            );
            if let Some(sig) = ev
                .data
                .pointer("/command_receipt/signal")
                .and_then(Value::as_str)
            {
                assert!(
                    !sig.contains("sig") && !sig.contains("secret"),
                    "leaked signal secret: {sig}"
                );
            }
        }
        let folded = fold_receipts(&events, Some("acp-retain"), None);
        assert_eq!(folded.len(), 1);
        let summary = folded[0].output_summary.as_deref().unwrap_or("");
        assert!(summary.contains("retained stdout"), "summary={summary}");
        assert!(!summary.contains("first"), "leaked secret: {summary}");
        assert!(!summary.contains("second"), "leaked secret: {summary}");

        // Open command left running when outer run is cancelled gets finalized.
        crate::acp_emit_command_receipt(
            &json!({
                "sessionUpdate": "tool_call",
                "toolCallId": "acp-cancel-me",
                "kind": "execute",
                "title": "sleep 99",
                "status": "in_progress",
                "content": "started work"
            }),
            Some(sink),
            &mut tracker,
        )
        .await
        .unwrap();
        let tmp = tempdir().unwrap();
        let manifests = tmp.path().join("manifests");
        std::fs::create_dir_all(&manifests).unwrap();
        std::fs::write(
            manifests.join("team.cuemesh.yaml"),
            "apiVersion: cuemesh.dev/v1\nkind: Team\nmetadata: { name: t }\nagents: []\n",
        )
        .unwrap();
        let directory =
            cuemesh_core::Directory::new(cuemesh_manifest::ManifestSet::load(&manifests).unwrap());
        let state = crate::AppState::new(
            directory,
            std::sync::Arc::new(store),
            "local",
            "127.0.0.1:0",
            None,
        )
        .unwrap()
        .with_manifest_directory(manifests);
        finalize_open_receipts(
            &state,
            &claim,
            &session_id,
            CommandState::Cancelled,
            TerminationReason::Cancelled,
        )
        .await;
        let after = load_run_events(state.store.as_ref(), &session_id, &claim.id)
            .await
            .unwrap();
        let cancelled = fold_receipts(&after, Some("acp-cancel-me"), Some(claim.attempts));
        assert_eq!(cancelled.len(), 1);
        assert_eq!(cancelled[0].state, CommandState::Cancelled);
        assert_eq!(
            cancelled[0].termination_reason,
            Some(TerminationReason::Cancelled)
        );
        assert_eq!(cancelled[0].event_status(), "cancelled");
        assert!(cancelled[0]
            .output_summary
            .as_deref()
            .unwrap_or("")
            .contains("started work"));
        // Already-exited command must not be overwritten.
        let still_done = fold_receipts(&after, Some("acp-retain"), Some(claim.attempts));
        assert_eq!(still_done[0].state, CommandState::Exited);
    }

    #[tokio::test]
    async fn run_commands_resolves_custom_agent_template_capability() {
        use axum::body::Body;
        use axum::http::{Request, StatusCode};
        use tower::ServiceExt;

        let tmp = tempdir().unwrap();
        let manifests = tmp.path().join("manifests");
        std::fs::create_dir_all(&manifests).unwrap();
        std::fs::write(
            manifests.join("team.cuemesh.yaml"),
            "apiVersion: cuemesh.dev/v1\nkind: Team\nmetadata: { name: t }\nagents:\n  - id: codex-tpl\n    name: Codex\n    capabilities:\n      acp: supported\n    entrypoints:\n      acp:\n        command: [\"codex\", \"app-server\"]\n        protocol: codex-app-server\n",
        )
        .unwrap();
        let store = std::sync::Arc::new(SqliteStore::open_memory().unwrap());
        store.migrate().await.unwrap();
        store
            .merge_settings(
                "custom-agents",
                0,
                json!({
                    "custom-my-codex": {
                        "template_id": "codex-tpl",
                        "name": "My Codex"
                    }
                }),
            )
            .await
            .unwrap();
        let directory =
            cuemesh_core::Directory::new(cuemesh_manifest::ManifestSet::load(&manifests).unwrap());
        let state = crate::AppState::new(directory, store, "local", "127.0.0.1:0", None)
            .unwrap()
            .with_manifest_directory(manifests);
        let session = new_session("custom-my-codex");
        state.store.upsert_session(&session).await.unwrap();
        let at = now();
        let task: TaskRecord = serde_json::from_value(json!({
            "id": "run_custom_cmd",
            "agent_id": "custom-my-codex",
            "session_id": session.id,
            "source": "test",
            "kind": "prompt",
            "prompt": "hi",
            "status": "queued",
            "attempts": 0,
            "max_attempts": 1,
            "run_after": at,
            "created_at": at,
            "updated_at": at
        }))
        .unwrap();
        state.store.enqueue_task(&task, None).await.unwrap();

        let app = crate::router(state);
        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/api/v1/runs/run_custom_cmd/commands")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), 64 * 1024)
            .await
            .unwrap();
        let json: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["capability"]["status"], "supported");
        assert_eq!(json["capability"]["runtime"], "codex-app-server");
    }
}
