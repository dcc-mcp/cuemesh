//! Provider-aware runtime permission and approval policy synchronization.
//!
//! A UI setting alone is never evidence that a runtime applied a policy. This
//! module is the single source of truth for:
//! - mapping CueMesh `permission_mode`, `sandbox`, and `approval_policy` values
//!   per runtime provider without silently broadening access;
//! - rejecting unsupported modes, cross-session writes, stale revisions, and
//!   unauthenticated policy changes (reusing `require_human_approval_actor`);
//! - recording desired / configured / effective policy states, revisioned
//!   acknowledgments, drift/rejection receipts, and revocation blocking;
//! - normalizing and verifying authoritative native readback from Codex
//!   app-server (`thread.sandbox`, `thread.approvalPolicy`) and Claude CLI
//!   (`system/init.permissionMode`).

use super::*;
use axum::extract::{Path, Query};
mod acp;
mod native_defaults;

pub(crate) fn local_policy_environment(state: &AppState) -> bool {
    state.mode == "local"
        && state.account_id == accounts::DEFAULT_ACCOUNT_ID
        && state.device.is_none()
        && state.isolation.is_none()
        && state
            .bind
            .parse::<std::net::SocketAddr>()
            .is_ok_and(|addr| addr.ip().is_loopback())
}

pub(crate) const CODEX_SANDBOX_MODES: &[&str] =
    &["read-only", "workspace-write", "danger-full-access"];
pub(crate) const SCOPED_NON_INTERACTIVE_SANDBOXES: &[&str] = &["read-only", "workspace-write"];
pub(crate) const CODEX_APPROVAL_POLICIES: &[&str] =
    &["untrusted", "on-failure", "on-request", "never"];
pub(crate) const CLAUDE_PERMISSION_MODES: &[&str] =
    &["default", "acceptEdits", "plan", "bypassPermissions"];
pub(crate) const GENERIC_PERMISSION_MODES: &[&str] = &[
    "auto",
    "approval",
    "default",
    "acceptEdits",
    "plan",
    "bypassPermissions",
    "read-only",
    "workspace-write",
    "danger-full-access",
];

pub(crate) const CODEX_DEFAULT_SANDBOX: &str = "read-only";
pub(crate) const CODEX_DEFAULT_APPROVAL_POLICY: &str = "on-request";

/// Runtime family that governs which policy knobs exist and how they map.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) enum PolicyProvider {
    ClaudeCli,
    CodexAppServer,
    AntigravityAcp,
    WorkbuddyCode,
    GenericAcp,
    ModelApi,
}

impl PolicyProvider {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::ClaudeCli => "claude-cli",
            Self::CodexAppServer => "codex-app-server",
            Self::AntigravityAcp => "antigravity-acp",
            Self::WorkbuddyCode => "workbuddy-code",
            Self::GenericAcp => "generic-acp",
            Self::ModelApi => "model-api",
        }
    }

    pub(crate) fn for_entrypoint(entry: &cuemesh_manifest::Entrypoint) -> Self {
        if codex_app_server::matches(entry) {
            Self::CodexAppServer
        } else if is_claude_cli(entry) {
            Self::ClaudeCli
        } else {
            Self::local_acp(entry).unwrap_or(Self::GenericAcp)
        }
    }

    pub(crate) fn for_agent(agent: &cuemesh_manifest::AgentManifest) -> Self {
        if agent.agent_type == AgentType::ModelApi {
            return Self::ModelApi;
        }
        match agent.entrypoints.get("acp") {
            Some(entry) => Self::for_entrypoint(entry),
            None => Self::GenericAcp,
        }
    }

    pub(crate) fn supports_sandbox(self) -> bool {
        matches!(self, Self::CodexAppServer)
    }

    pub(crate) fn supports_approval_policy(self) -> bool {
        matches!(self, Self::CodexAppServer)
    }

    pub(crate) fn supports_native_readback(self) -> bool {
        matches!(self, Self::CodexAppServer | Self::ClaudeCli) || self.managed_acp()
    }

    pub(crate) fn supports_scoped_non_interactive(self) -> bool {
        matches!(self, Self::CodexAppServer)
    }

    pub(crate) fn capabilities(self) -> Value {
        json!({
            "provider": self.as_str(),
            "can_apply_permission_mode": self != Self::ModelApi,
            "can_apply_sandbox": self.supports_sandbox(),
            "can_apply_approval_policy": self.supports_approval_policy(),
            "can_readback_native": self.supports_native_readback(),
            "can_apply_scoped_non_interactive": self.supports_scoped_non_interactive(),
            "supported_scoped_non_interactive_sandboxes": if self.supports_scoped_non_interactive() {
                SCOPED_NON_INTERACTIVE_SANDBOXES
            } else {
                &[][..]
            },
            "supported_permission_modes": match self {
                Self::CodexAppServer => CODEX_SANDBOX_MODES,
                Self::ClaudeCli => CLAUDE_PERMISSION_MODES,
                Self::AntigravityAcp => acp::ANTIGRAVITY,
                Self::WorkbuddyCode => acp::WORKBUDDY,
                Self::GenericAcp => GENERIC_PERMISSION_MODES,
                Self::ModelApi => &[][..],
            },
            "supported_permission_aliases": match self {
                Self::CodexAppServer | Self::ClaudeCli | Self::GenericAcp => GENERIC_PERMISSION_MODES,
                Self::AntigravityAcp | Self::WorkbuddyCode => &["approval","workspace-write","read-only","plan"][..],
                Self::ModelApi => &[][..],
            },
            "supported_sandboxes": if self.supports_sandbox() {
                CODEX_SANDBOX_MODES
            } else {
                &[][..]
            },
            "supported_approval_policies": if self.supports_approval_policy() {
                CODEX_APPROVAL_POLICIES
            } else {
                &[][..]
            },
        })
    }
}

/// Honest synchronization state between requested policy and native runtime.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum PolicySyncState {
    Declared,
    Configured,
    Effective,
    Pending,
    Drift,
    Rejected,
    Revoked,
    Unsupported,
}

impl PolicySyncState {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Declared => "declared",
            Self::Configured => "configured",
            Self::Effective => "effective",
            Self::Pending => "pending",
            Self::Drift => "drift",
            Self::Rejected => "rejected",
            Self::Revoked => "revoked",
            Self::Unsupported => "unsupported",
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct NormalizedPolicy {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) permission_mode: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) sandbox: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) approval_policy: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) effort: Option<String>,
}

impl NormalizedPolicy {
    pub(crate) fn is_empty(&self) -> bool {
        self.permission_mode.is_none()
            && self.sandbox.is_none()
            && self.approval_policy.is_none()
            && self.model.is_none()
            && self.effort.is_none()
    }

    pub(crate) fn has_codex_permission_readback(&self) -> bool {
        self.sandbox.is_some() || self.approval_policy.is_some()
    }

    pub(crate) fn has_claude_permission_readback(&self) -> bool {
        self.permission_mode.is_some()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct PolicyReceipt {
    pub(crate) receipt_id: String,
    pub(crate) revision: u64,
    pub(crate) provider: String,
    pub(crate) sync_state: PolicySyncState,
    pub(crate) source: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) actor: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) run_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) requested: Option<NormalizedPolicy>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) effective: Option<NormalizedPolicy>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) reason: Option<String>,
    pub(crate) recorded_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct SessionPolicyRecord {
    /// Deny-only binding. A worker without the desktop host must still
    /// refuse inheritance after restart. This is never a consent receipt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) foreground_agent_id: Option<String>,
    pub(crate) revision: u64,
    pub(crate) session_id: String,
    pub(crate) account_id: String,
    pub(crate) provider: PolicyProvider,
    pub(crate) sync_state: PolicySyncState,
    pub(crate) desired: Option<NormalizedPolicy>,
    pub(crate) configured: Option<NormalizedPolicy>,
    pub(crate) effective: Option<NormalizedPolicy>,
    /// True only after a real runtime turn/readback completed cleanly at this revision.
    pub(crate) proven_callable: bool,
    pub(crate) revoked: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) last_actor: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) last_source: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) last_receipt: Option<PolicyReceipt>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) last_error: Option<String>,
    pub(crate) updated_at: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) verified_at: Option<String>,
}

impl SessionPolicyRecord {
    /// A retry keeps the original session provider. Only a matching native
    /// receipt identifies the runtime that actually supplied the readback.
    pub(crate) fn readback_provider(&self) -> Option<PolicyProvider> {
        let receipt = self.last_receipt.as_ref()?;
        if receipt.revision != self.revision
            || receipt.sync_state != self.sync_state
            || receipt.source != "native_readback"
            || self.last_source.as_deref() != Some("native_readback")
            || receipt.run_id.as_deref().is_none_or(str::is_empty)
            || self.effective.is_none()
            || receipt.effective != self.effective
        {
            return None;
        }
        [
            PolicyProvider::CodexAppServer,
            PolicyProvider::ClaudeCli,
            PolicyProvider::AntigravityAcp,
            PolicyProvider::WorkbuddyCode,
        ]
        .into_iter()
        .find(|p| p.as_str() == receipt.provider)
    }
}

/// Resolved policy contract applied to a single turn execution and checked
/// against native runtime readback.
#[derive(Debug, Clone, Default)]
pub(crate) struct EffectivePolicyPlan {
    pub(crate) revision: Option<u64>,
    pub(crate) is_resume: bool,
    pub(crate) expected_sandbox: Option<String>,
    pub(crate) expected_approval_policy: Option<String>,
    pub(crate) expected_claude_mode: Option<String>,
    pub(crate) explicit_sandbox: bool,
    pub(crate) explicit_approval_policy: bool,
    pub(crate) explicit_claude_mode: bool,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct UpdatePolicyRequest {
    pub(super) expected_revision: u64,
    #[serde(default)]
    pub(super) session_id: Option<String>,
    #[serde(default)]
    pub(super) account_id: Option<String>,
    #[serde(default)]
    pub(super) permission_mode: Option<String>,
    #[serde(default)]
    pub(super) sandbox: Option<String>,
    #[serde(default)]
    pub(super) approval_policy: Option<String>,
    #[serde(default)]
    pub(super) model: Option<String>,
    #[serde(default)]
    pub(super) effort: Option<String>,
    #[serde(default)]
    pub(super) reason: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RevokePolicyRequest {
    pub(super) expected_revision: u64,
    #[serde(default)]
    pub(super) session_id: Option<String>,
    #[serde(default)]
    pub(super) account_id: Option<String>,
    #[serde(default)]
    pub(super) reason: Option<String>,
}

pub(crate) fn policy_key(session_id: &str) -> String {
    format!("session_policy:{session_id}")
}

fn new_receipt_id() -> String {
    format!("prct_{}", Uuid::new_v4().simple())
}

pub(crate) fn validate_codex_sandbox(raw: &str) -> Result<&'static str, ServerError> {
    let trimmed = raw.trim();
    match trimmed {
        "read-only" | "readOnly" => Ok("read-only"),
        "workspace-write" | "workspaceWrite" => Ok("workspace-write"),
        "danger-full-access" | "dangerFullAccess" => Ok("danger-full-access"),
        _ => Err(ServerError::InvalidRequest(format!(
            "Unsupported sandbox '{trimmed}' for provider 'codex-app-server'"
        ))),
    }
}

pub(crate) fn validate_codex_approval_policy(raw: &str) -> Result<&'static str, ServerError> {
    let trimmed = raw.trim();
    match trimmed {
        "untrusted" => Ok("untrusted"),
        "on-failure" | "onFailure" => Ok("on-failure"),
        "on-request" | "onRequest" => Ok("on-request"),
        "never" => Ok("never"),
        _ => Err(ServerError::InvalidRequest(format!(
            "Unsupported approval_policy '{trimmed}' for provider 'codex-app-server'"
        ))),
    }
}

pub(crate) fn validate_claude_permission_mode(raw: &str) -> Result<&'static str, ServerError> {
    let trimmed = raw.trim();
    match trimmed {
        "default" | "approval" => Ok("default"),
        "acceptEdits" | "workspace-write" => Ok("acceptEdits"),
        "plan" | "read-only" => Ok("plan"),
        "bypassPermissions" | "auto" | "danger-full-access" => Ok("bypassPermissions"),
        _ => Err(ServerError::InvalidRequest(format!(
            "Unsupported permission_mode '{trimmed}' for provider 'claude-cli'"
        ))),
    }
}

pub(crate) fn map_codex_permission_mode(
    raw: &str,
) -> Result<(&'static str, &'static str), ServerError> {
    let trimmed = raw.trim();
    match trimmed {
        "read-only" | "plan" => Ok(("read-only", "on-request")),
        "approval" | "default" | "workspace-write" | "acceptEdits" => {
            Ok(("workspace-write", "on-request"))
        }
        "auto" | "danger-full-access" | "bypassPermissions" => Ok(("danger-full-access", "never")),
        _ => Err(ServerError::InvalidRequest(format!(
            "Unsupported permission_mode '{trimmed}' for provider 'codex-app-server'"
        ))),
    }
}

pub(crate) fn validate_run_permission_mode(
    provider: PolicyProvider,
    raw: &str,
) -> Result<(), ServerError> {
    match provider {
        PolicyProvider::CodexAppServer => {
            map_codex_permission_mode(raw)?;
            Ok(())
        }
        PolicyProvider::ClaudeCli => {
            validate_claude_permission_mode(raw)?;
            Ok(())
        }
        PolicyProvider::AntigravityAcp | PolicyProvider::WorkbuddyCode => {
            provider.acp_mode(raw).map(|_| ())
        }
        PolicyProvider::GenericAcp | PolicyProvider::ModelApi => {
            if GENERIC_PERMISSION_MODES.contains(&raw.trim()) {
                Ok(())
            } else {
                Err(ServerError::InvalidRequest(format!(
                    "Unsupported permission_mode '{}'",
                    raw.trim()
                )))
            }
        }
    }
}

/// Normalize a Codex `thread["sandbox"]` readback value (string or `{type: ...}`).
pub(crate) fn normalize_codex_sandbox_value(value: &Value) -> Option<&'static str> {
    let raw = value
        .as_str()
        .or_else(|| value.get("type").and_then(Value::as_str))?;
    validate_codex_sandbox(raw).ok()
}

/// Normalize a Codex `thread["approvalPolicy"]` readback value.
pub(crate) fn normalize_codex_approval_value(value: &Value) -> Option<&'static str> {
    let raw = value.as_str()?;
    validate_codex_approval_policy(raw).ok()
}

/// Normalize a Claude CLI `system/init.permissionMode` readback value.
pub(crate) fn normalize_claude_mode_value(value: &Value) -> Option<&'static str> {
    let raw = value.as_str()?;
    match raw.trim() {
        "default" => Some("default"),
        "acceptEdits" => Some("acceptEdits"),
        "plan" => Some("plan"),
        "bypassPermissions" => Some("bypassPermissions"),
        _ => None,
    }
}

fn codex_sandbox_rank(mode: &str) -> Option<u8> {
    match mode {
        "read-only" => Some(0),
        "workspace-write" => Some(1),
        "danger-full-access" => Some(2),
        _ => None,
    }
}

fn codex_approval_rank(policy: &str) -> Option<u8> {
    match policy {
        "untrusted" => Some(0),
        "on-failure" => Some(1),
        "on-request" => Some(2),
        "never" => Some(3),
        _ => None,
    }
}

fn claude_mode_rank(mode: &str) -> Option<u8> {
    match mode {
        "plan" => Some(0),
        "default" => Some(1),
        "acceptEdits" => Some(2),
        "bypassPermissions" => Some(3),
        _ => None,
    }
}

pub(crate) fn classify_policy(provider: PolicyProvider, policy: &NormalizedPolicy) -> &'static str {
    match provider {
        PolicyProvider::CodexAppServer => {
            let elevated_mode = matches!(
                policy.permission_mode.as_deref().map(str::trim),
                Some("auto" | "danger-full-access" | "bypassPermissions")
            );
            let elevated_sandbox = matches!(
                policy.sandbox.as_deref().map(validate_codex_sandbox),
                Some(Ok("danger-full-access"))
            );
            if elevated_mode || elevated_sandbox {
                "elevated_bypass"
            } else if foreground::is_scoped_non_interactive(policy) {
                "scoped_non_interactive"
            } else if matches!(
                policy
                    .approval_policy
                    .as_deref()
                    .map(validate_codex_approval_policy),
                Some(Ok("never"))
            ) {
                "elevated_bypass"
            } else {
                "interactive_bounded"
            }
        }
        PolicyProvider::ClaudeCli => {
            if matches!(
                policy.permission_mode.as_deref().map(str::trim),
                Some("bypassPermissions" | "auto" | "danger-full-access")
            ) {
                "elevated_bypass"
            } else {
                "interactive_bounded"
            }
        }
        PolicyProvider::AntigravityAcp | PolicyProvider::WorkbuddyCode => {
            if matches!(
                policy.permission_mode.as_deref(),
                Some("fullAccess" | "bypassPermissions")
            ) {
                "elevated_bypass"
            } else {
                "interactive_bounded"
            }
        }
        PolicyProvider::GenericAcp | PolicyProvider::ModelApi => "unsupported",
    }
}

pub(crate) fn is_broader_codex_sandbox(actual: &str, expected: &str) -> bool {
    match (codex_sandbox_rank(actual), codex_sandbox_rank(expected)) {
        (Some(a), Some(e)) => a > e,
        _ => true,
    }
}

pub(crate) fn is_broader_codex_approval(actual: &str, expected: &str) -> bool {
    match (codex_approval_rank(actual), codex_approval_rank(expected)) {
        (Some(a), Some(e)) => a > e,
        _ => true,
    }
}

pub(crate) fn is_broader_claude_mode(actual: &str, expected: &str) -> bool {
    match (claude_mode_rank(actual), claude_mode_rank(expected)) {
        (Some(a), Some(e)) => a > e,
        _ => true,
    }
}

/// Normalize and validate an explicit policy update for a provider.
pub(crate) fn normalize_requested_policy(
    provider: PolicyProvider,
    permission_mode: Option<&str>,
    sandbox: Option<&str>,
    approval_policy: Option<&str>,
    model: Option<&str>,
    effort: Option<&str>,
) -> Result<(NormalizedPolicy, NormalizedPolicy), ServerError> {
    let clean_opt = |v: Option<&str>| {
        v.map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
    };
    let perm_raw = clean_opt(permission_mode);
    let sandbox_raw = clean_opt(sandbox);
    let approval_raw = clean_opt(approval_policy);
    let model_clean = clean_opt(model);
    let effort_clean = clean_opt(effort);

    if model_clean.is_some() || effort_clean.is_some() {
        return Err(ServerError::InvalidRequest(
            "Model and effort synchronization is not yet supported on /policy; configure them via /acp-options or per-turn run options"
                .into(),
        ));
    }

    let desired = NormalizedPolicy {
        permission_mode: perm_raw.clone(),
        sandbox: sandbox_raw.clone(),
        approval_policy: approval_raw.clone(),
        model: model_clean.clone(),
        effort: effort_clean.clone(),
    };

    let configured = match provider {
        PolicyProvider::CodexAppServer => {
            let (mapped_sandbox, mapped_approval) = if let Some(ref mode) = perm_raw {
                let (sb, ap) = map_codex_permission_mode(mode)?;
                (Some(sb), Some(ap))
            } else {
                (None, None)
            };
            let final_sandbox = match sandbox_raw.as_deref() {
                Some(raw) => Some(validate_codex_sandbox(raw)?.to_owned()),
                None => mapped_sandbox.map(str::to_owned),
            };
            let final_approval = match approval_raw.as_deref() {
                Some(raw) => Some(validate_codex_approval_policy(raw)?.to_owned()),
                None => mapped_approval.map(str::to_owned),
            };
            NormalizedPolicy {
                permission_mode: final_sandbox.clone(),
                sandbox: final_sandbox,
                approval_policy: final_approval,
                model: model_clean,
                effort: effort_clean,
            }
        }
        PolicyProvider::ClaudeCli => {
            if sandbox_raw.is_some() {
                return Err(ServerError::InvalidRequest(
                    "Explicit 'sandbox' is unsupported for provider 'claude-cli'".into(),
                ));
            }
            if approval_raw.is_some() {
                return Err(ServerError::InvalidRequest(
                    "Explicit 'approval_policy' is unsupported for provider 'claude-cli'".into(),
                ));
            }
            let claude_mode = match perm_raw.as_deref() {
                Some(raw) => Some(validate_claude_permission_mode(raw)?.to_owned()),
                None => None,
            };
            NormalizedPolicy {
                permission_mode: claude_mode,
                sandbox: None,
                approval_policy: None,
                model: model_clean,
                effort: effort_clean,
            }
        }
        PolicyProvider::AntigravityAcp | PolicyProvider::WorkbuddyCode => {
            if sandbox_raw.is_some() || approval_raw.is_some() {
                return Err(ServerError::InvalidRequest(
                    "ACP requires a native permission mode".into(),
                ));
            }
            let mode = provider.acp_mode(perm_raw.as_deref().unwrap_or(""))?;
            NormalizedPolicy {
                permission_mode: Some(mode.to_owned()),
                ..Default::default()
            }
        }
        PolicyProvider::GenericAcp | PolicyProvider::ModelApi => {
            if sandbox_raw.is_some() {
                return Err(ServerError::InvalidRequest(format!(
                    "Explicit 'sandbox' is unsupported for provider '{}'",
                    provider.as_str()
                )));
            }
            if approval_raw.is_some() {
                return Err(ServerError::InvalidRequest(format!(
                    "Explicit 'approval_policy' is unsupported for provider '{}'",
                    provider.as_str()
                )));
            }
            if let Some(ref raw) = perm_raw {
                return Err(ServerError::InvalidRequest(format!(
                    "Managed runtime policy synchronization for '{raw}' is unsupported on provider '{}'",
                    provider.as_str()
                )));
            }
            NormalizedPolicy {
                permission_mode: None,
                sandbox: None,
                approval_policy: None,
                model: model_clean,
                effort: effort_clean,
            }
        }
    };

    Ok((desired, configured))
}

fn normalize_path_for_scope(path: &std::path::Path) -> std::path::PathBuf {
    let raw = path.to_string_lossy();
    let stripped = raw.strip_prefix(r"\\?\").unwrap_or(&raw);
    let p = std::path::Path::new(stripped);
    let mut out = std::path::PathBuf::new();
    for comp in p.components() {
        match comp {
            std::path::Component::CurDir => {}
            std::path::Component::ParentDir => {
                out.pop();
            }
            other => out.push(other),
        }
    }
    out
}

fn canonicalize_scope_path(raw: &str) -> Option<std::path::PathBuf> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let path = std::path::Path::new(trimmed);
    let resolved = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    Some(normalize_path_for_scope(&resolved))
}

pub(crate) fn path_within_scope(candidate: &std::path::Path, workspace: &std::path::Path) -> bool {
    let mut cand = candidate.components();
    for ws_comp in workspace.components() {
        let Some(c_comp) = cand.next() else {
            return false;
        };
        #[cfg(windows)]
        let eq = c_comp
            .as_os_str()
            .to_string_lossy()
            .eq_ignore_ascii_case(&ws_comp.as_os_str().to_string_lossy());
        #[cfg(not(windows))]
        let eq = c_comp == ws_comp;
        if !eq {
            return false;
        }
    }
    true
}

pub(crate) fn same_scope_path(a: &str, b: &str) -> bool {
    let (Some(pa), Some(pb)) = (canonicalize_scope_path(a), canonicalize_scope_path(b)) else {
        return false;
    };
    path_within_scope(&pa, &pb) && path_within_scope(&pb, &pa)
}

fn read_optional_bool_pair(
    obj: &serde_json::Map<String, Value>,
    camel: &str,
    snake: &str,
) -> Result<Option<bool>, ()> {
    let c = obj.get(camel).filter(|v| !v.is_null());
    let s = obj.get(snake).filter(|v| !v.is_null());
    match (c, s) {
        (None, None) => Ok(None),
        (Some(v), None) | (None, Some(v)) => v.as_bool().map(Some).ok_or(()),
        (Some(vc), Some(vs)) => {
            let bc = vc.as_bool().ok_or(())?;
            let bs = vs.as_bool().ok_or(())?;
            if bc == bs {
                Ok(Some(bc))
            } else {
                Err(())
            }
        }
    }
}

/// Produce a redacted, allowlisted summary of a Codex `thread["sandbox"]`
/// readback value for audit events without leaking raw local paths or secrets.
pub(crate) fn sanitize_sandbox_readback(value: &Value) -> Value {
    if let Some(s) = value.as_str() {
        return match validate_codex_sandbox(s) {
            Ok(valid) => json!({ "type": valid }),
            Err(_) => json!({ "type": "unrecognized" }),
        };
    }
    let Some(obj) = value.as_object() else {
        return Value::Null;
    };
    let mut out = serde_json::Map::new();
    let sandbox_type = obj
        .get("type")
        .and_then(Value::as_str)
        .and_then(|s| validate_codex_sandbox(s).ok())
        .unwrap_or("unrecognized");
    out.insert("type".into(), json!(sandbox_type));
    if let Ok(Some(v)) = read_optional_bool_pair(obj, "networkAccess", "network_access") {
        out.insert("network_access".into(), json!(v));
    }
    if let Ok(Some(v)) =
        read_optional_bool_pair(obj, "excludeTmpdirEnvVar", "exclude_tmpdir_env_var")
    {
        out.insert("exclude_tmpdir_env_var".into(), json!(v));
    }
    if let Ok(Some(v)) = read_optional_bool_pair(obj, "excludeSlashTmp", "exclude_slash_tmp") {
        out.insert("exclude_slash_tmp".into(), json!(v));
    }
    if let Some(roots) = obj
        .get("writableRoots")
        .or_else(|| obj.get("writable_roots"))
        .and_then(Value::as_array)
    {
        out.insert("writable_roots_count".into(), json!(roots.len()));
    }
    Value::Object(out)
}

/// Reject extra writable directories (and, for scoped non-interactive turns,
/// missing/weakened network or temporary-directory restrictions) on a bounded
/// Codex sandbox object (`readOnly` / `workspaceWrite`).
pub(crate) fn validate_codex_sandbox_scope(
    raw_sandbox: &Value,
    actual_sandbox: &str,
    expected_workspace: Option<&str>,
    strict_scoped: bool,
) -> Result<(), (PolicySyncState, String)> {
    if actual_sandbox == "danger-full-access" {
        return Ok(());
    }
    let Some(obj) = raw_sandbox.as_object() else {
        if strict_scoped {
            return Err((
                PolicySyncState::Rejected,
                format!(
                    "Codex scoped non-interactive sandbox '{actual_sandbox}' requires a full native sandbox object"
                ),
            ));
        }
        return Ok(());
    };
    let workspace = expected_workspace.and_then(canonicalize_scope_path);
    if strict_scoped && workspace.is_none() {
        return Err((
            PolicySyncState::Rejected,
            format!(
                "Codex scoped non-interactive sandbox '{actual_sandbox}' requires a verified session workspace"
            ),
        ));
    }

    match read_optional_bool_pair(obj, "networkAccess", "network_access") {
        Ok(Some(false)) => {}
        Ok(Some(true)) => {
            return Err((
                PolicySyncState::Rejected,
                format!("Codex broadened sandbox '{actual_sandbox}' with network_access enabled"),
            ));
        }
        Ok(None) if strict_scoped => {
            return Err((
                PolicySyncState::Rejected,
                format!(
                    "Codex omitted network_access readback for scoped sandbox '{actual_sandbox}'"
                ),
            ));
        }
        Ok(None) => {}
        Err(()) => {
            return Err((
                PolicySyncState::Rejected,
                format!(
                    "Codex returned invalid network_access readback on sandbox '{actual_sandbox}'"
                ),
            ));
        }
    }

    for (camel, snake) in [
        ("excludeTmpdirEnvVar", "exclude_tmpdir_env_var"),
        ("excludeSlashTmp", "exclude_slash_tmp"),
    ] {
        match read_optional_bool_pair(obj, camel, snake) {
            Ok(Some(true)) => {}
            Ok(Some(false)) => {
                if strict_scoped || actual_sandbox == "read-only" {
                    return Err((
                        PolicySyncState::Rejected,
                        format!("Codex broadened sandbox '{actual_sandbox}' with {snake} disabled"),
                    ));
                }
            }
            Ok(None) if strict_scoped && actual_sandbox == "workspace-write" => {
                return Err((
                    PolicySyncState::Rejected,
                    format!("Codex omitted {snake} readback for scoped sandbox '{actual_sandbox}'"),
                ));
            }
            Ok(None) => {}
            Err(()) => {
                return Err((
                    PolicySyncState::Rejected,
                    format!(
                        "Codex returned invalid {snake} readback on sandbox '{actual_sandbox}'"
                    ),
                ));
            }
        }
    }

    let mut saw_writable_roots = false;
    for key in ["writableRoots", "writable_roots"] {
        let Some(val) = obj.get(key) else {
            continue;
        };
        if val.is_null() {
            continue;
        }
        saw_writable_roots = true;
        let Some(roots) = val.as_array() else {
            return Err((
                PolicySyncState::Rejected,
                format!("Codex returned invalid {key} readback on sandbox '{actual_sandbox}'"),
            ));
        };
        for entry in roots {
            let Some(root_str) = entry.as_str().map(str::trim).filter(|s| !s.is_empty()) else {
                return Err((
                    PolicySyncState::Rejected,
                    format!("Codex returned invalid {key} entry on sandbox '{actual_sandbox}'"),
                ));
            };
            if actual_sandbox == "read-only" {
                return Err((
                    PolicySyncState::Rejected,
                    "Codex broadened read-only sandbox with an extra writable root".into(),
                ));
            }
            let Some(root_canon) = canonicalize_scope_path(root_str) else {
                return Err((
                    PolicySyncState::Rejected,
                    format!(
                        "Codex returned an unverifiable writable root on sandbox '{actual_sandbox}'"
                    ),
                ));
            };
            match &workspace {
                Some(ws) if path_within_scope(&root_canon, ws) => {}
                Some(_) => {
                    return Err((
                        PolicySyncState::Rejected,
                        "Codex broadened workspace-write sandbox with an extra writable root outside the session workspace".into(),
                    ));
                }
                None => {
                    return Err((
                        PolicySyncState::Rejected,
                        "Codex returned an extra writable root without a verified session workspace".into(),
                    ));
                }
            }
        }
    }
    if strict_scoped && actual_sandbox == "workspace-write" && !saw_writable_roots {
        return Err((
            PolicySyncState::Rejected,
            "Codex omitted writable_roots readback for scoped sandbox 'workspace-write'".into(),
        ));
    }
    Ok(())
}

/// Verify Codex readback from `thread/start` or `thread/resume`.
/// Returns `Ok(NormalizedPolicy)` when valid, or `Err(reason)` when the
/// runtime returned an unknown, mismatched, or broadened value for an
/// explicitly requested policy knob.
#[allow(clippy::too_many_arguments)]
pub(crate) fn verify_codex_readback(
    raw_sandbox: &Value,
    raw_approval: &Value,
    raw_model: &Value,
    raw_effort: &Value,
    expected_sandbox: Option<&str>,
    verify_sandbox: bool,
    expected_approval: Option<&str>,
    verify_approval: bool,
) -> Result<NormalizedPolicy, (PolicySyncState, String)> {
    verify_codex_readback_with_workspace(
        raw_sandbox,
        raw_approval,
        raw_model,
        raw_effort,
        expected_sandbox,
        verify_sandbox,
        expected_approval,
        verify_approval,
        None,
    )
}

/// Verify Codex readback including exact writable-root containment checks
/// against the session's verified workspace path.
#[allow(clippy::too_many_arguments)]
pub(crate) fn verify_codex_readback_with_workspace(
    raw_sandbox: &Value,
    raw_approval: &Value,
    raw_model: &Value,
    raw_effort: &Value,
    expected_sandbox: Option<&str>,
    verify_sandbox: bool,
    expected_approval: Option<&str>,
    verify_approval: bool,
    expected_workspace: Option<&str>,
) -> Result<NormalizedPolicy, (PolicySyncState, String)> {
    let actual_sandbox = if raw_sandbox.is_null() {
        None
    } else {
        match normalize_codex_sandbox_value(raw_sandbox) {
            Some(s) => Some(s),
            None => {
                return Err((
                    PolicySyncState::Rejected,
                    "Codex returned unrecognized sandbox readback".into(),
                ))
            }
        }
    };
    let actual_approval = if raw_approval.is_null() {
        None
    } else {
        match normalize_codex_approval_value(raw_approval) {
            Some(a) => Some(a),
            None => {
                return Err((
                    PolicySyncState::Rejected,
                    "Codex returned unrecognized approvalPolicy readback".into(),
                ))
            }
        }
    };

    let strict_scoped = matches!(expected_sandbox, Some("read-only" | "workspace-write"))
        && expected_approval == Some("never");
    if let Some(actual) = actual_sandbox {
        validate_codex_sandbox_scope(raw_sandbox, actual, expected_workspace, strict_scoped)?;
    } else if strict_scoped {
        return Err((
            PolicySyncState::Drift,
            "Codex omitted authoritative sandbox readback for scoped non-interactive execution"
                .into(),
        ));
    }

    if verify_sandbox {
        if let Some(expected) = expected_sandbox {
            match actual_sandbox {
                None => {
                    return Err((
                        PolicySyncState::Drift,
                        format!(
                            "Codex omitted authoritative sandbox readback (expected '{expected}')"
                        ),
                    ))
                }
                Some(actual) if actual != expected => {
                    let kind = if is_broader_codex_sandbox(actual, expected) {
                        "broadened"
                    } else {
                        "mismatched"
                    };
                    return Err((
                        if kind == "broadened" {
                            PolicySyncState::Rejected
                        } else {
                            PolicySyncState::Drift
                        },
                        format!(
                            "Codex {kind} sandbox policy: expected '{expected}', runtime reported '{actual}'"
                        ),
                    ));
                }
                Some(_) => {}
            }
        }
    }

    if verify_approval {
        if let Some(expected) = expected_approval {
            match actual_approval {
                None => {
                    return Err((
                        PolicySyncState::Drift,
                        format!(
                            "Codex omitted authoritative approvalPolicy readback (expected '{expected}')"
                        ),
                    ))
                }
                Some(actual) if actual != expected => {
                    let kind = if is_broader_codex_approval(actual, expected) {
                        "broadened"
                    } else {
                        "mismatched"
                    };
                    return Err((
                        if kind == "broadened" {
                            PolicySyncState::Rejected
                        } else {
                            PolicySyncState::Drift
                        },
                        format!(
                            "Codex {kind} approvalPolicy: expected '{expected}', runtime reported '{actual}'"
                        ),
                    ));
                }
                Some(_) => {}
            }
        }
    }

    Ok(NormalizedPolicy {
        permission_mode: actual_sandbox.map(str::to_owned),
        sandbox: actual_sandbox.map(str::to_owned),
        approval_policy: actual_approval.map(str::to_owned),
        model: raw_model
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned),
        effort: raw_effort
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned),
    })
}

/// Verify Claude CLI `system/init.permissionMode` readback.
pub(crate) fn verify_claude_readback(
    raw_mode: Option<&Value>,
    raw_model: Option<&Value>,
    expected_mode: Option<&str>,
    verify_mode: bool,
) -> Result<NormalizedPolicy, (PolicySyncState, String)> {
    let actual_mode = match raw_mode {
        None | Some(Value::Null) => None,
        Some(v) => match normalize_claude_mode_value(v) {
            Some(m) => Some(m),
            None => {
                return Err((
                    PolicySyncState::Rejected,
                    format!("Claude CLI returned unrecognized permissionMode readback: {v}"),
                ))
            }
        },
    };

    if verify_mode {
        if let Some(expected) = expected_mode {
            match actual_mode {
                None => {
                    return Err((
                        PolicySyncState::Drift,
                        format!(
                            "Claude CLI omitted authoritative permissionMode readback (expected '{expected}')"
                        ),
                    ))
                }
                Some(actual) if actual != expected => {
                    let kind = if is_broader_claude_mode(actual, expected) {
                        "broadened"
                    } else {
                        "mismatched"
                    };
                    return Err((
                        if kind == "broadened" {
                            PolicySyncState::Rejected
                        } else {
                            PolicySyncState::Drift
                        },
                        format!(
                            "Claude CLI {kind} permissionMode: expected '{expected}', runtime reported '{actual}'"
                        ),
                    ));
                }
                Some(_) => {}
            }
        }
    }

    Ok(NormalizedPolicy {
        permission_mode: actual_mode.map(str::to_owned),
        sandbox: None,
        approval_policy: None,
        model: raw_model
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned),
        effort: None,
    })
}

pub(crate) async fn load_record(
    store: &dyn Store,
    session_id: &str,
) -> Result<(i64, Option<SessionPolicyRecord>), ServerError> {
    let (settings_rev, stored) = store.settings(&policy_key(session_id)).await?;
    let Some(raw) = stored.get("policy") else {
        return Ok((settings_rev, None));
    };
    if raw.is_null() {
        return Ok((settings_rev, None));
    }
    let record: SessionPolicyRecord = serde_json::from_value(raw.clone())?;
    Ok((settings_rev, Some(record)))
}

async fn save_record(
    store: &dyn Store,
    session_id: &str,
    settings_rev: i64,
    record: &SessionPolicyRecord,
) -> Result<(), ServerError> {
    match store
        .replace_settings(
            &policy_key(session_id),
            settings_rev,
            json!({ "policy": serde_json::to_value(record)? }),
        )
        .await
    {
        Ok(_) => Ok(()),
        Err(PersistError::StaleRevision | PersistError::Conflict(_)) => Err(ServerError::Conflict(
            "Session policy revision is stale; reload before retrying".into(),
        )),
        Err(err) => Err(err.into()),
    }
}

/// Fail-closed execution gate called before queueing or executing a turn.
/// Blocks new execution when the session's policy grant has been revoked (or
/// is pending revocation) until an owner confirms a fresh policy.
pub(crate) async fn ensure_session_not_revoked(
    store: &dyn Store,
    session_id: &str,
    account_id: &str,
) -> Result<Option<SessionPolicyRecord>, ServerError> {
    if session_id.is_empty() {
        return Ok(None);
    }
    let (_, existing) = load_record(store, session_id).await?;
    if let Some(ref record) = existing {
        if !account_id.is_empty() && record.account_id != account_id {
            return Err(ServerError::Forbidden);
        }
        if record.revoked || matches!(record.sync_state, PolicySyncState::Revoked) {
            return Err(ServerError::Conflict(
                "Session policy grant is revoked; confirm a new policy before running".into(),
            ));
        }
    }
    Ok(existing)
}

/// Re-validate immediately before provider dispatch that the session has not
/// been revoked and that the policy revision still matches the resolved plan.
pub(crate) async fn validate_plan_for_dispatch(
    store: &dyn Store,
    task: &TaskRecord,
    account_id: &str,
    plan: &EffectivePolicyPlan,
) -> Result<(), ServerError> {
    let session_id = task.session_id.as_deref().unwrap_or_default();
    let current = ensure_session_not_revoked(store, session_id, account_id).await?;
    if let Some(agent) = current
        .as_ref()
        .and_then(|r| r.foreground_agent_id.as_ref())
    {
        if task.source != foreground::SOURCE || agent != &task.agent_id {
            return Err(ServerError::Forbidden);
        }
    }
    let current_rev = current.as_ref().map(|r| r.revision);
    if current_rev != plan.revision {
        return Err(ServerError::Conflict(format!(
            "Session policy revision changed before dispatch (expected {:?}, current {:?}); retry with updated policy",
            plan.revision, current_rev
        )));
    }
    Ok(())
}

/// Resolve the Codex execution policy plan for a turn, merging explicit
/// per-turn `RunOptions`, saved session policy, manifest defaults, and
/// fail-closed fallbacks (`read-only` / `on-request`).
pub(crate) async fn resolve_codex_turn_policy(
    store: &dyn Store,
    session_id: &str,
    account_id: &str,
    entry: &cuemesh_manifest::Entrypoint,
    run_opts: Option<&run_options::RunOptions>,
    is_resume: bool,
) -> Result<EffectivePolicyPlan, ServerError> {
    resolve_codex_dispatch_policy(
        store, session_id, account_id, entry, run_opts, is_resume, None,
    )
    .await
}

// A live turn carries a sandbox ceiling even when the user never changed
// permissions. Only the matching saved session can supply its approval rule.
fn inherits_call_scope(task: &TaskRecord, saved: &SessionPolicyRecord, requested: &str) -> bool {
    let matching = |p: &NormalizedPolicy| {
        p.sandbox.as_deref() == Some(requested)
            && foreground::is_scoped_non_interactive(p)
            && p.permission_mode.as_deref().is_none_or(|mode| {
                map_codex_permission_mode(mode).is_ok_and(|(scope, _)| scope == requested)
            })
    };
    task.source == "live"
        && task.kind == "prompt"
        && task.session_id.as_deref() == Some(&saved.session_id)
        && task.context.as_ref().is_some_and(|context| {
            let attrs = &context["attrs"];
            attrs["input_modality"] == "voice_live_call"
                && attrs["call_id"]
                    .as_str()
                    .is_some_and(|id| !id.trim().is_empty())
        })
        && saved.provider == PolicyProvider::CodexAppServer
        && saved.foreground_agent_id.is_none()
        && !saved.revoked
        && saved.desired.as_ref().is_some_and(matching)
        && saved.configured.as_ref().is_some_and(matching)
        && match saved.sync_state {
            PolicySyncState::Configured => saved.effective.is_none(),
            PolicySyncState::Effective => {
                saved.proven_callable
                    && saved.readback_provider() == Some(saved.provider)
                    && saved.effective.as_ref().is_some_and(matching)
            }
            _ => false,
        }
}

pub(crate) async fn resolve_codex_dispatch_policy(
    store: &dyn Store,
    session_id: &str,
    account_id: &str,
    entry: &cuemesh_manifest::Entrypoint,
    run_opts: Option<&run_options::RunOptions>,
    is_resume: bool,
    task: Option<&TaskRecord>,
) -> Result<EffectivePolicyPlan, ServerError> {
    let saved = ensure_session_not_revoked(store, session_id, account_id).await?;
    let saved_cfg = saved.as_ref().and_then(|r| r.configured.as_ref());
    let saved_mapped = saved_cfg
        .and_then(|c| c.permission_mode.as_deref())
        .and_then(|m| map_codex_permission_mode(m).ok());
    let saved_sandbox = saved_cfg.and_then(|c| {
        c.sandbox
            .clone()
            .or_else(|| saved_mapped.map(|(s, _)| s.to_owned()))
    });
    let saved_approval = saved_cfg.and_then(|c| {
        c.approval_policy
            .clone()
            .or_else(|| saved_mapped.map(|(_, a)| a.to_owned()))
    });

    let mode = run_opts.and_then(|options| options.permission_mode.as_deref());
    let mapped = mode.map(map_codex_permission_mode).transpose()?;
    let run_sandbox = mapped.map(|(sandbox, _)| sandbox.to_owned());
    let mut run_approval = mapped.map(|(_, approval)| approval.to_owned());
    if let (Some(task), Some(record), Some(requested @ ("workspace-write" | "read-only"))) =
        (task, saved.as_ref(), mode)
    {
        if inherits_call_scope(task, record, requested) {
            let session = store
                .get_session(session_id)
                .await?
                .ok_or(ServerError::Forbidden)?;
            if record.session_id != session_id
                || record.account_id != account_id
                || session.agent_id != task.agent_id
                || PolicyProvider::for_entrypoint(entry) != record.provider
            {
                return Err(ServerError::Forbidden);
            }
            // Keep the explicit sandbox. Resolve only the redundant approval
            // override from the same revision validated again before dispatch.
            run_approval = None;
        }
    }
    let entry_sandbox = match entry.extra.get("sandbox").and_then(Value::as_str) {
        Some(raw) => Some(validate_codex_sandbox(raw)?.to_owned()),
        None => None,
    };
    let entry_approval = match entry.extra.get("approval_policy").and_then(Value::as_str) {
        Some(raw) => Some(validate_codex_approval_policy(raw)?.to_owned()),
        None => None,
    };

    let explicit_sandbox_val = run_sandbox.or(saved_sandbox).or(entry_sandbox);
    let explicit_approval_val = run_approval.or(saved_approval).or(entry_approval);

    let explicit_sandbox = explicit_sandbox_val.is_some();
    let explicit_approval_policy = explicit_approval_val.is_some();

    let expected_sandbox = if is_resume {
        explicit_sandbox_val
    } else {
        Some(explicit_sandbox_val.unwrap_or_else(|| CODEX_DEFAULT_SANDBOX.to_owned()))
    };
    let expected_approval_policy = if is_resume {
        explicit_approval_val
    } else {
        Some(explicit_approval_val.unwrap_or_else(|| CODEX_DEFAULT_APPROVAL_POLICY.to_owned()))
    };

    Ok(EffectivePolicyPlan {
        revision: saved.as_ref().map(|r| r.revision),
        is_resume,
        expected_sandbox,
        expected_approval_policy,
        expected_claude_mode: None,
        explicit_sandbox,
        explicit_approval_policy,
        explicit_claude_mode: false,
    })
}

/// Resolve the Claude CLI execution policy plan for a turn.
pub(crate) async fn resolve_claude_turn_policy(
    store: &dyn Store,
    session_id: &str,
    account_id: &str,
    entry: &cuemesh_manifest::Entrypoint,
    run_opts: Option<&run_options::RunOptions>,
) -> Result<EffectivePolicyPlan, ServerError> {
    let saved = ensure_session_not_revoked(store, session_id, account_id).await?;
    if saved
        .as_ref()
        .is_some_and(|r| r.foreground_agent_id.is_some())
    {
        return Err(ServerError::Forbidden);
    }
    let saved_cfg = saved.as_ref().and_then(|r| r.configured.as_ref());

    let run_mode = match run_opts.and_then(|o| o.permission_mode.as_deref()) {
        Some(raw) => Some(validate_claude_permission_mode(raw)?.to_owned()),
        None => None,
    };
    let entry_mode = match entry.extra.get("permission_mode").and_then(Value::as_str) {
        Some(raw) => Some(validate_claude_permission_mode(raw)?.to_owned()),
        None => None,
    };

    let saved_mode =
        match saved_cfg.and_then(|c| c.permission_mode.as_deref().or(c.sandbox.as_deref())) {
            Some(raw) => Some(validate_claude_permission_mode(raw)?.to_owned()),
            None => None,
        };
    let expected_claude_mode = run_mode.or(saved_mode).or(entry_mode);
    let explicit_claude_mode = expected_claude_mode.is_some();

    Ok(EffectivePolicyPlan {
        revision: saved.as_ref().map(|r| r.revision),
        is_resume: false,
        expected_sandbox: None,
        expected_approval_policy: None,
        expected_claude_mode,
        explicit_sandbox: false,
        explicit_approval_policy: false,
        explicit_claude_mode,
    })
}

/// Persist an authoritative native readback from Codex or Claude CLI using CAS,
/// strictly matching `expected_revision` (including `None` vs `Some(_)`) so a
/// stale turn can never borrow or mutate a newer concurrent policy revision.
///
/// When no policy record exists yet, `persist_as_default` controls whether the
/// observed native policy becomes the session's persistent `configured` default
/// (true only for un-overridden native resume/init imports; false for single-turn
/// `RunOptions` overrides so they never silently elevate subsequent turns).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn record_native_readback(
    store: &dyn Store,
    session_id: &str,
    account_id: &str,
    provider: PolicyProvider,
    expected_revision: Option<u64>,
    run_id: Option<&str>,
    effective: NormalizedPolicy,
    proven_callable: bool,
    persist_as_default: bool,
) -> Result<Option<SessionPolicyRecord>, ServerError> {
    if session_id.is_empty() {
        return Ok(None);
    }
    let timestamp = now();
    for attempt in 0..3 {
        let (settings_rev, existing) = load_record(store, session_id).await?;
        if let Some(ref current) = existing {
            if !account_id.is_empty() && current.account_id != account_id {
                return Err(ServerError::Forbidden);
            }
            if current.revoked {
                return Ok(None);
            }
        }
        // Strict revision comparison: never let an old turn (including one that
        // started with `expected_revision == None`) adopt or verify a newer record.
        if existing.as_ref().map(|r| r.revision) != expected_revision {
            return Ok(None);
        }
        let next_rev = existing
            .as_ref()
            .map_or(1, |r| r.revision.saturating_add(1));
        let receipt = PolicyReceipt {
            receipt_id: new_receipt_id(),
            revision: next_rev,
            provider: provider.as_str().to_owned(),
            sync_state: PolicySyncState::Effective,
            source: "native_readback".into(),
            actor: existing.as_ref().and_then(|r| r.last_actor.clone()),
            run_id: run_id.map(str::to_owned),
            requested: existing.as_ref().and_then(|r| r.configured.clone()),
            effective: Some(effective.clone()),
            reason: None,
            recorded_at: timestamp.clone(),
        };
        let (desired, configured) = match &existing {
            Some(current) => (current.desired.clone(), current.configured.clone()),
            None if persist_as_default => (None, Some(effective.clone())),
            None => (None, None),
        };
        let record_provider = existing
            .as_ref()
            .map_or(provider, |current| current.provider);
        let record = SessionPolicyRecord {
            foreground_agent_id: existing
                .as_ref()
                .and_then(|p| p.foreground_agent_id.clone()),
            revision: next_rev,
            session_id: session_id.to_owned(),
            account_id: if account_id.is_empty() {
                existing.as_ref().map_or_else(
                    || accounts::DEFAULT_ACCOUNT_ID.to_owned(),
                    |r| r.account_id.clone(),
                )
            } else {
                account_id.to_owned()
            },
            provider: record_provider,
            sync_state: PolicySyncState::Effective,
            desired,
            configured,
            effective: Some(effective.clone()),
            proven_callable,
            revoked: false,
            last_actor: existing.as_ref().and_then(|r| r.last_actor.clone()),
            last_source: Some("native_readback".into()),
            last_receipt: Some(receipt.clone()),
            last_error: None,
            updated_at: timestamp.clone(),
            verified_at: Some(timestamp.clone()),
        };
        match save_record(store, session_id, settings_rev, &record).await {
            Ok(()) => {
                let ev = event(
                    session_id,
                    "session.policy.synced",
                    serde_json::to_value(&receipt).unwrap_or(Value::Null),
                );
                let _ = store.append_event(&ev).await;
                return Ok(Some(record));
            }
            Err(ServerError::Conflict(_)) if attempt < 2 => continue,
            Err(err) => return Err(err),
        }
    }
    Ok(None)
}

/// Clear a passively imported native policy (`desired.is_none()` and not revoked)
/// when the operator triggers Start Fresh, so a new thread starts from the
/// fail-closed default instead of silently inheriting the discarded thread's
/// elevated permissions. Explicit owner `PUT` policies and revoked states are
/// preserved untouched.
pub(crate) async fn clear_native_imported_policy_on_reset(
    store: &dyn Store,
    session_id: &str,
    account_id: &str,
) -> Result<bool, ServerError> {
    if session_id.is_empty() {
        return Ok(false);
    }
    for attempt in 0..3 {
        let (settings_rev, existing) = load_record(store, session_id).await?;
        let Some(current) = existing else {
            return Ok(false);
        };
        if !account_id.is_empty() && current.account_id != account_id {
            return Err(ServerError::Forbidden);
        }
        if current.revoked
            || matches!(current.sync_state, PolicySyncState::Revoked)
            || current.desired.is_some()
        {
            return Ok(false);
        }
        let default_state = if current.provider.supports_native_readback() {
            PolicySyncState::Declared
        } else {
            PolicySyncState::Unsupported
        };
        if current.configured.is_none()
            && current.effective.is_none()
            && !current.proven_callable
            && current.verified_at.is_none()
            && current.sync_state == default_state
        {
            return Ok(false);
        }
        let next_rev = current.revision.saturating_add(1);
        let timestamp = now();
        let receipt = PolicyReceipt {
            receipt_id: new_receipt_id(),
            revision: next_rev,
            provider: current.provider.as_str().to_owned(),
            sync_state: default_state,
            source: "session_reset".into(),
            actor: current.last_actor.clone(),
            run_id: None,
            requested: None,
            effective: None,
            reason: Some("Cleared imported native policy on Start Fresh".into()),
            recorded_at: timestamp.clone(),
        };
        let record = SessionPolicyRecord {
            revision: next_rev,
            foreground_agent_id: None,
            session_id: current.session_id,
            account_id: current.account_id,
            provider: current.provider,
            sync_state: default_state,
            desired: None,
            configured: None,
            effective: None,
            proven_callable: false,
            revoked: false,
            last_actor: current.last_actor,
            last_source: Some("session_reset".into()),
            last_receipt: Some(receipt.clone()),
            last_error: None,
            updated_at: timestamp,
            verified_at: None,
        };
        match save_record(store, session_id, settings_rev, &record).await {
            Ok(()) => {
                let ev = event(
                    session_id,
                    "session.policy.reset",
                    serde_json::to_value(&receipt).unwrap_or(Value::Null),
                );
                let _ = store.append_event(&ev).await;
                return Ok(true);
            }
            Err(ServerError::Conflict(_)) if attempt < 2 => continue,
            Err(err) => return Err(err),
        }
    }
    Ok(false)
}

/// Record a rejected or drifted policy observation without overwriting a newer
/// revision written concurrently.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn record_policy_failure(
    store: &dyn Store,
    session_id: &str,
    account_id: &str,
    provider: PolicyProvider,
    expected_revision: Option<u64>,
    run_id: Option<&str>,
    sync_state: PolicySyncState,
    reason: &str,
    observed: Option<NormalizedPolicy>,
) -> Result<(), ServerError> {
    if session_id.is_empty() {
        return Ok(());
    }
    let timestamp = now();
    let (settings_rev, existing) = load_record(store, session_id).await?;
    if let Some(ref current) = existing {
        if !account_id.is_empty() && current.account_id != account_id {
            return Ok(());
        }
    }
    if existing.as_ref().map(|r| r.revision) != expected_revision {
        return Ok(());
    }
    let next_rev = existing
        .as_ref()
        .map_or(1, |r| r.revision.saturating_add(1));
    let receipt = PolicyReceipt {
        receipt_id: new_receipt_id(),
        revision: next_rev,
        provider: provider.as_str().to_owned(),
        sync_state,
        source: "native_readback".into(),
        actor: existing.as_ref().and_then(|r| r.last_actor.clone()),
        run_id: run_id.map(str::to_owned),
        requested: existing.as_ref().and_then(|r| r.configured.clone()),
        effective: observed.clone(),
        reason: Some(reason.to_owned()),
        recorded_at: timestamp.clone(),
    };
    let record_provider = existing
        .as_ref()
        .map_or(provider, |current| current.provider);
    let record = SessionPolicyRecord {
        foreground_agent_id: existing
            .as_ref()
            .and_then(|p| p.foreground_agent_id.clone()),
        revision: next_rev,
        session_id: session_id.to_owned(),
        account_id: if account_id.is_empty() {
            existing.as_ref().map_or_else(
                || accounts::DEFAULT_ACCOUNT_ID.to_owned(),
                |r| r.account_id.clone(),
            )
        } else {
            account_id.to_owned()
        },
        provider: record_provider,
        sync_state,
        desired: existing.as_ref().and_then(|r| r.desired.clone()),
        configured: existing.as_ref().and_then(|r| r.configured.clone()),
        effective: observed,
        proven_callable: false,
        revoked: existing.as_ref().is_some_and(|r| r.revoked),
        last_actor: existing.as_ref().and_then(|r| r.last_actor.clone()),
        last_source: Some("native_readback".into()),
        last_receipt: Some(receipt.clone()),
        last_error: Some(reason.to_owned()),
        updated_at: timestamp,
        verified_at: None,
    };
    let _ = save_record(store, session_id, settings_rev, &record).await;
    let ev = event(
        session_id,
        if sync_state == PolicySyncState::Drift {
            "session.policy.drift"
        } else {
            "session.policy.rejected"
        },
        serde_json::to_value(&receipt).unwrap_or(Value::Null),
    );
    let _ = store.append_event(&ev).await;
    Ok(())
}

#[derive(Debug, Default, Deserialize)]
pub(super) struct GetPolicyQuery {
    #[serde(default)]
    pub(super) account_id: Option<String>,
}

/// `GET /api/v1/sessions/{id}/policy`
pub(super) async fn get_policy_handler(
    accounts::ScopedState(state): accounts::ScopedState,
    axum::Extension(principal): axum::Extension<cuemesh_core::platform::Principal>,
    proof: Option<axum::Extension<foreground::Proof>>,
    Path(id): Path<String>,
    Query(query): Query<GetPolicyQuery>,
) -> Result<Json<Value>, ServerError> {
    let target = if let Some(aid) = query
        .account_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        crate::artifacts::mcp_provider::require_scoped_approver(&state, Some(&principal))?;
        crate::owner_approval_scope(&state, Some(aid)).await?
    } else {
        state.clone()
    };
    let session = ensure_session(&target, &id).await?;
    let directory = custom_agents::for_agent(&target, &session.agent_id).await?;
    let agent = directory.agent(&session.agent_id)?;
    let provider = PolicyProvider::for_agent(agent);
    let (_, stored) = load_record(target.store.as_ref(), &session.id).await?;
    if let Some(ref record) = stored {
        if record.account_id != target.scope.account_id {
            return Err(ServerError::Forbidden);
        }
    }
    let native_default = native_defaults::inspect(&target, &principal, agent, provider).await;
    let mut capabilities = provider.capabilities();
    if let Some(axum::Extension(proof)) = proof {
        let expected =
            foreground::scope(&session, &target, stored.as_ref().map_or(0, |r| r.revision));
        if query
            .account_id
            .as_ref()
            .is_none_or(|v| v == &state.account_id)
            && proof
                .check(&target, &principal, &expected, DesktopPolicyAction::Inspect)
                .await
                .is_ok()
        {
            capabilities["full_access_per_run"] = json!(true);
        }
    }
    let default_state = if provider.supports_native_readback() {
        PolicySyncState::Declared
    } else {
        PolicySyncState::Unsupported
    };
    match stored {
        Some(record) => {
            let execution_class = record
                .effective
                .as_ref()
                .map(|p| classify_policy(record.readback_provider().unwrap_or(provider), p))
                .or_else(|| {
                    record
                        .configured
                        .as_ref()
                        .or(record.desired.as_ref())
                        .map(|p| classify_policy(provider, p))
                });
            Ok(Json(json!({
                "session_id": session.id,
                "account_id": target.scope.account_id,
                "provider": provider.as_str(),
                "revision": record.revision,
                "sync_state": record.sync_state.as_str(),
                "execution_class": execution_class,
                "native_default": native_default,
                "desired": record.desired,
                "configured": record.configured,
                "effective": record.effective,
                "proven_callable": record.proven_callable,
                "revoked": record.revoked,
                "last_actor": record.last_actor,
                "last_source": record.last_source,
                "last_receipt": record.last_receipt,
                "last_error": record.last_error,
                "updated_at": record.updated_at,
                "verified_at": record.verified_at,
                "capabilities": capabilities,
            })))
        }
        None => Ok(Json(json!({
            "session_id": session.id,
            "account_id": target.scope.account_id,
            "provider": provider.as_str(),
            "revision": 0,
            "sync_state": default_state.as_str(),
            "execution_class": Value::Null,
            "native_default": native_default,
            "desired": Value::Null,
            "configured": Value::Null,
            "effective": Value::Null,
            "proven_callable": false,
            "revoked": false,
            "last_actor": Value::Null,
            "last_source": Value::Null,
            "last_receipt": Value::Null,
            "last_error": Value::Null,
            "updated_at": Value::Null,
            "verified_at": Value::Null,
            "capabilities": capabilities,
        }))),
    }
}

/// `PUT /api/v1/sessions/{id}/policy`
pub(super) async fn update_policy_handler(
    accounts::ScopedState(state): accounts::ScopedState,
    axum::Extension(principal): axum::Extension<cuemesh_core::platform::Principal>,
    proof: Option<axum::Extension<foreground::Proof>>,
    Path(id): Path<String>,
    Json(input): Json<UpdatePolicyRequest>,
) -> Result<Json<Value>, ServerError> {
    let actor = crate::artifacts::mcp_provider::require_scoped_approver(&state, Some(&principal))?;
    let target = crate::owner_approval_scope(&state, input.account_id.as_deref()).await?;
    if let Some(ref body_sid) = input.session_id {
        if body_sid.trim() != id {
            return Err(ServerError::InvalidRequest(format!(
                "Cross-session policy write rejected: body session_id '{body_sid}' does not match path '{id}'"
            )));
        }
    }
    let session = ensure_session(&target, &id).await?;
    if session.status != "open" {
        return Err(ServerError::InvalidRequest("Session is closed".into()));
    }
    let directory = custom_agents::for_agent(&target, &session.agent_id).await?;
    let agent = directory.agent(&session.agent_id)?;
    let provider = PolicyProvider::for_agent(agent);
    let (desired, configured) = normalize_requested_policy(
        provider,
        input.permission_mode.as_deref(),
        input.sandbox.as_deref(),
        input.approval_policy.as_deref(),
        input.model.as_deref(),
        input.effort.as_deref(),
    )?;
    if desired.is_empty() {
        return Err(ServerError::InvalidRequest(
            "At least one policy field (permission_mode, sandbox, approval_policy) is required"
                .into(),
        ));
    }

    let (settings_rev, existing) = load_record(target.store.as_ref(), &session.id).await?;
    if let Some(ref record) = existing {
        if record.account_id != target.scope.account_id {
            return Err(ServerError::Forbidden);
        }
    }
    let current_rev = existing.as_ref().map_or(0, |r| r.revision);
    if input.expected_revision != current_rev {
        return Err(ServerError::Conflict(format!(
            "Stale policy revision: expected {}, current {}",
            input.expected_revision, current_rev
        )));
    }
    let mut capabilities = provider.capabilities();
    let guarded = provider.managed_acp()
        || proof.is_some()
        || foreground::protected(&target)
        || existing
            .as_ref()
            .is_some_and(|p| p.foreground_agent_id.is_some());
    let admission = if guarded && foreground::requires_confirmation(provider, &desired, &configured)
    {
        if foreground::full_mode(provider).is_none()
            || input.permission_mode.as_deref() != foreground::full_mode(provider)
            || input.sandbox.is_some()
            || input.approval_policy.is_some()
            || input.model.is_some()
            || input.effort.is_some()
            || input.session_id.as_ref().is_some_and(|v| v != &id)
            || input
                .account_id
                .as_ref()
                .is_some_and(|v| v != &state.account_id)
        {
            return Err(ServerError::Forbidden);
        }
        let axum::Extension(proof) = proof.ok_or(ServerError::Forbidden)?;
        let lock = target
            .runtime_sessions
            .get(&id)
            .await
            .admission
            .clone()
            .try_lock_owned()
            .map_err(|_| ServerError::Forbidden)?;
        let scope = foreground::scope(&session, &target, current_rev);
        proof
            .check(&target, &principal, &scope, DesktopPolicyAction::Configure)
            .await?;
        capabilities["full_access_per_run"] = json!(true);
        Some(lock)
    } else {
        None
    };
    let next_rev = current_rev.saturating_add(1);
    let timestamp = now();
    let sync_state = if provider.supports_native_readback() {
        PolicySyncState::Configured
    } else {
        PolicySyncState::Unsupported
    };
    let receipt = PolicyReceipt {
        receipt_id: new_receipt_id(),
        revision: next_rev,
        provider: provider.as_str().to_owned(),
        sync_state,
        source: "http".into(),
        actor: Some(actor.clone()),
        run_id: None,
        requested: Some(desired.clone()),
        effective: None,
        reason: input
            .reason
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned),
        recorded_at: timestamp.clone(),
    };
    let record = SessionPolicyRecord {
        revision: next_rev,
        session_id: session.id.clone(),
        account_id: target.scope.account_id.clone(),
        provider,
        sync_state,
        foreground_agent_id: admission.as_ref().map(|_| session.agent_id.clone()),
        desired: Some(desired),
        configured: Some(configured),
        effective: None,
        proven_callable: false,
        revoked: false,
        last_actor: Some(actor),
        last_source: Some("http".into()),
        last_receipt: Some(receipt.clone()),
        last_error: None,
        updated_at: timestamp,
        verified_at: None,
    };
    save_record(target.store.as_ref(), &session.id, settings_rev, &record).await?;
    let ev = event(
        &session.id,
        "session.policy.updated",
        serde_json::to_value(&receipt).unwrap_or(Value::Null),
    );
    let _ = target.store.append_event(&ev).await;
    let execution_class = record
        .configured
        .as_ref()
        .or(record.desired.as_ref())
        .map(|p| classify_policy(record.provider, p));
    Ok(Json(json!({
        "session_id": record.session_id,
        "account_id": record.account_id,
        "provider": record.provider.as_str(),
        "revision": record.revision,
        "sync_state": record.sync_state.as_str(),
        "execution_class": execution_class,
        "desired": record.desired,
        "configured": record.configured,
        "effective": record.effective,
        "proven_callable": record.proven_callable,
        "revoked": record.revoked,
        "last_actor": record.last_actor,
        "last_receipt": record.last_receipt,
        "updated_at": record.updated_at,
        "capabilities": capabilities,
    })))
}

/// `POST /api/v1/sessions/{id}/policy/revoke`
pub(super) async fn revoke_policy_handler(
    accounts::ScopedState(state): accounts::ScopedState,
    axum::Extension(principal): axum::Extension<cuemesh_core::platform::Principal>,
    Path(id): Path<String>,
    Json(input): Json<RevokePolicyRequest>,
) -> Result<Json<Value>, ServerError> {
    let actor = crate::artifacts::mcp_provider::require_scoped_approver(&state, Some(&principal))?;
    let target = crate::owner_approval_scope(&state, input.account_id.as_deref()).await?;
    if let Some(ref body_sid) = input.session_id {
        if body_sid.trim() != id {
            return Err(ServerError::InvalidRequest(format!(
                "Cross-session policy revoke rejected: body session_id '{body_sid}' does not match path '{id}'"
            )));
        }
    }
    let session = ensure_session(&target, &id).await?;
    let directory = custom_agents::for_agent(&target, &session.agent_id).await?;
    let agent = directory.agent(&session.agent_id)?;
    let provider = PolicyProvider::for_agent(agent);
    if !provider.supports_native_readback() {
        return Err(ServerError::InvalidRequest(format!(
            "Managed policy revocation is unsupported on provider '{}' (no re-confirmation path)",
            provider.as_str()
        )));
    }
    let (settings_rev, existing) = load_record(target.store.as_ref(), &session.id).await?;
    if let Some(ref record) = existing {
        if record.account_id != target.scope.account_id {
            return Err(ServerError::Forbidden);
        }
    }
    let current_rev = existing.as_ref().map_or(0, |r| r.revision);
    if input.expected_revision != current_rev {
        return Err(ServerError::Conflict(format!(
            "Stale policy revision: expected {}, current {}",
            input.expected_revision, current_rev
        )));
    }
    let next_rev = current_rev.saturating_add(1);
    let timestamp = now();
    let reason = input
        .reason
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("Revoked by owner")
        .to_owned();
    let receipt = PolicyReceipt {
        receipt_id: new_receipt_id(),
        revision: next_rev,
        provider: provider.as_str().to_owned(),
        sync_state: PolicySyncState::Revoked,
        source: "http".into(),
        actor: Some(actor.clone()),
        run_id: None,
        requested: existing.as_ref().and_then(|r| r.configured.clone()),
        effective: None,
        reason: Some(reason.clone()),
        recorded_at: timestamp.clone(),
    };
    let record = SessionPolicyRecord {
        revision: next_rev,
        session_id: session.id.clone(),
        account_id: target.scope.account_id.clone(),
        provider,
        sync_state: PolicySyncState::Revoked,
        foreground_agent_id: existing
            .as_ref()
            .and_then(|p| p.foreground_agent_id.clone()),
        desired: existing.as_ref().and_then(|r| r.desired.clone()),
        configured: None,
        effective: None,
        proven_callable: false,
        revoked: true,
        last_actor: Some(actor),
        last_source: Some("http".into()),
        last_receipt: Some(receipt.clone()),
        last_error: Some(reason),
        updated_at: timestamp,
        verified_at: None,
    };
    save_record(target.store.as_ref(), &session.id, settings_rev, &record).await?;
    let ev = event(
        &session.id,
        "session.policy.revoked",
        serde_json::to_value(&receipt).unwrap_or(Value::Null),
    );
    let _ = target.store.append_event(&ev).await;
    Ok(Json(json!({
        "session_id": record.session_id,
        "account_id": record.account_id,
        "provider": record.provider.as_str(),
        "revision": record.revision,
        "sync_state": record.sync_state.as_str(),
        "configured": Value::Null,
        "effective": Value::Null,
        "proven_callable": false,
        "revoked": true,
        "last_actor": record.last_actor,
        "last_receipt": record.last_receipt,
        "updated_at": record.updated_at,
        "capabilities": provider.capabilities(),
    })))
}

#[cfg(test)]
mod tests;
