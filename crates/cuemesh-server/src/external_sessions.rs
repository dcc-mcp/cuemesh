//! Standardized cross-client External Session Federation for CueMesh.
//!
//! All external coding-agent & assistant clients (Codex, Claude Code, Antigravity,
//! CodeBuddy, WorkBuddy, OpenMausBot, Grok Bot, DeepSeek Harness, and any future
//! runtime) implement `ExternalSessionProvider` and register in
//! `ExternalProviderRegistry`.
//!
//! See `docs/external-session-federation.md`, `AGENTS.md`, and
//! `skills/cuemesh-external-provider/SKILL.md` for the mandatory contract.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::fs::{self, File};
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};
use std::time::UNIX_EPOCH;

use axum::Json;
use axum::extract::{Path as AxumPath, Query};
use axum::http::StatusCode;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use super::*;

const MAX_LIST_BYTES: u64 = 256 * 1024;
const MAX_DETAIL_BYTES: u64 = 3 * 1024 * 1024;
const LIST_HEAD_BYTES: u64 = 192 * 1024;
const DETAIL_HEAD_BYTES: u64 = 96 * 1024;
const MAX_CODEX_INDEX_BYTES: u64 = 1024 * 1024;
const MAX_METADATA_FALLBACK_FILES: usize = 64;
const MAX_METADATA_FALLBACK_BYTES: u64 = 4 * 1024 * 1024;
const MAX_SEARCH_SCAN_PER_PROVIDER: usize = 200;
const DEFAULT_DIGEST_MAX_CHARS: usize = 4200;

/// Owner-only HTTP routes for host-home external session federation.
/// Mounted behind `collaboration::require_instance_owner` in `router`.
pub(super) fn routes() -> Router<AppState> {
    Router::new()
        .route(
            "/api/v1/external-sessions/providers",
            get(providers_handler),
        )
        .route("/api/v1/external-sessions", get(list_handler))
        .route(
            "/api/v1/external-sessions/{source}/{external_id}",
            get(read_handler),
        )
        .route(
            "/api/v1/external-sessions/{source}/{external_id}/digest",
            post(digest_handler),
        )
        .route(
            "/api/v1/external-sessions/{source}/{external_id}/continue",
            post(continue_handler),
        )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NativeResumeMode {
    AcpThreadResume,
    CliResume,
    ChildConversation,
    ForkOnly,
}

/// Native session origin used to negotiate capabilities by
/// `(provider, origin, transport)` rather than a provider-wide boolean.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionOrigin {
    CliAcp,
    AppIde,
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SupportStatus {
    Supported,
    SnapshotOnly,
    Blocked,
    Unsupported,
}

fn deserialize_owned_cow_str<'de, D>(deserializer: D) -> Result<Cow<'static, str>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    String::deserialize(deserializer).map(Cow::Owned)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OriginTransportCapability {
    pub origin: SessionOrigin,
    #[serde(deserialize_with = "deserialize_owned_cow_str")]
    pub transport: Cow<'static, str>,
    pub discover_read: SupportStatus,
    pub native_send_resume: SupportStatus,
    pub steer_while_running: SupportStatus,
    #[serde(deserialize_with = "deserialize_owned_cow_str")]
    pub cancel: Cow<'static, str>,
    pub stream_subscribe: SupportStatus,
    #[serde(deserialize_with = "deserialize_owned_cow_str")]
    pub attachments_model_approval: Cow<'static, str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_code: Option<i64>,
    #[serde(deserialize_with = "deserialize_owned_cow_str")]
    pub reason: Cow<'static, str>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProviderCapabilities {
    pub can_list: bool,
    pub can_read: bool,
    pub can_search: bool,
    pub can_digest: bool,
    pub can_native_resume: bool,
    pub can_fork: bool,
    pub native_resume_mode: NativeResumeMode,
}

#[derive(Debug, Clone, Serialize)]
pub struct ProviderDescriptor {
    pub id: &'static str,
    pub aliases: &'static [&'static str],
    pub display_name: &'static str,
    /// Official `@lobehub/icons` mark name rendered by desktop/web UIs.
    pub icon_id: &'static str,
    pub data_roots: &'static [&'static str],
    pub capabilities: ProviderCapabilities,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NativeResumeSpec {
    pub mode: NativeResumeMode,
    pub command: String,
    pub protocol: String,
    pub bidirectional: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FederatedSessionSummary {
    pub id: String,
    pub source: String,
    pub icon_id: String,
    pub external_id: String,
    pub title: String,
    pub preview: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project_dir: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub space_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub git_branch: Option<String>,
    pub updated_at: String,
    pub updated_epoch: u64,
    pub message_count: usize,
    pub file_path: String,
    pub can_native_resume: bool,
    pub native_resume_mode: NativeResumeMode,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resume_command: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin: Option<SessionOrigin>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transport: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FederatedAttachment {
    pub kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub media_type: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FederatedMessage {
    pub id: String,
    pub role: String,
    pub text: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timestamp: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attachments: Vec<FederatedAttachment>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionDigest {
    pub source: String,
    pub icon_id: String,
    pub external_id: String,
    pub title: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub space_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project_dir: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub git_branch: Option<String>,
    pub summary: String,
    pub recent_turns: Vec<FederatedMessage>,
    pub prompt_context: String,
    pub message_count: usize,
    pub estimated_tokens: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ContinueMode {
    Resume,
    Fork,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryStatus {
    ManagementServiceUnavailable,
    SessionNotVisible,
    NativeReadOnlyUnsupported,
    AuthorizedNativeWrite,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeliveryAssessment {
    pub status: DeliveryStatus,
    pub provider: String,
    pub origin: SessionOrigin,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub transport: Option<String>,
    pub native_thread_id: String,
    pub account_scope: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_code: Option<i64>,
    pub same_thread_verified: bool,
    pub actionable_reason: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub capability: Option<OriginTransportCapability>,
    /// Queued admission is not a native write. Only `true` after an authorized
    /// native readback confirms the exact thread received the marker.
    pub native_delivery_confirmed: bool,
}

/// Explicit dispatch input for an opt-in exact-native-thread provider.
///
/// Admission checks only the declared target identity, authorization scope,
/// supported transport and synthetic prompt. It never reads or mutates native
/// conversation storage and never invokes a model; `NativeDeliveryReceipt`
/// remains unverified until an authorized native readback confirms the turn.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeDispatchRequest {
    pub provider: String,
    pub origin: SessionOrigin,
    pub transport: String,
    pub account_scope: String,
    pub native_thread_id: String,
    pub prompt: String,
    pub authorization: DispatchAuthorization,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DispatchAuthorization {
    pub instance_owner: bool,
    pub explicit_target_grant: bool,
    pub disposable_test_target: bool,
    pub no_model_spend: bool,
}

/// Outcome of an admitted offline dispatch. `same_thread_verified` is always
/// `false` here: only a readback from the exact native thread can set it true.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeDeliveryReceipt {
    pub status: DeliveryStatus,
    pub provider: String,
    pub origin: SessionOrigin,
    pub transport: String,
    pub account_scope: String,
    pub native_thread_id: String,
    pub prompt_fingerprint: String,
    pub same_thread_verified: bool,
    pub native_delivery_confirmed: bool,
    pub readback_contract: &'static str,
    pub actionable_reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NativeDispatchError {
    UnsupportedProvider,
    UnsupportedOriginTransport {
        error_code: Option<i64>,
        reason: String,
    },
    MissingAuthorization,
    InvalidTargetIdentity,
    EmptyPrompt,
}

impl NativeDispatchError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::UnsupportedProvider => "unsupported_provider",
            Self::UnsupportedOriginTransport { .. } => "unsupported_origin_transport",
            Self::MissingAuthorization => "missing_authorization",
            Self::InvalidTargetIdentity => "invalid_target_identity",
            Self::EmptyPrompt => "empty_prompt",
        }
    }

    pub fn message(&self) -> String {
        match self {
            Self::UnsupportedProvider => {
                "No registered native writeback provider for this dispatch.".to_string()
            }
            Self::UnsupportedOriginTransport { error_code, reason } => {
                let suffix = error_code
                    .map(|code| format!(" (code {code})"))
                    .unwrap_or_default();
                format!("Unsupported origin/transport{suffix}: {reason}")
            }
            Self::MissingAuthorization => {
                "Explicit instance-owner, target-grant, disposable-target and no-model-spend authorization is required."
                    .to_string()
            }
            Self::InvalidTargetIdentity => {
                "Stable exact native thread ID and matching account scope are required; title fallback, fork and new-conversation substitution are rejected."
                    .to_string()
            }
            Self::EmptyPrompt => "Synthetic dispatch prompt must not be empty.".to_string(),
        }
    }
}

/// Admit an offline synthetic native-thread dispatch through the existing
/// `(provider, origin, transport)` capability matrix. Fail closed on every
/// unsupported or unverified path.
pub fn assess_native_dispatch(
    registry: &ExternalProviderRegistry,
    req: &NativeDispatchRequest,
) -> Result<NativeDeliveryReceipt, NativeDispatchError> {
    let provider = registry
        .resolve(&req.provider)
        .ok_or(NativeDispatchError::UnsupportedProvider)?;
    let descriptor = provider.descriptor();
    let capability = provider
        .capability_for(req.origin, Some(&req.transport))
        .ok_or_else(|| NativeDispatchError::UnsupportedOriginTransport {
            error_code: None,
            reason: "No capability row for the requested origin and transport.".to_string(),
        })?;
    if capability.native_send_resume != SupportStatus::Supported
        || !descriptor.capabilities.can_native_resume
    {
        return Err(NativeDispatchError::UnsupportedOriginTransport {
            error_code: capability.error_code,
            reason: capability.reason.to_string(),
        });
    }
    let auth = &req.authorization;
    if !(auth.instance_owner
        && auth.explicit_target_grant
        && auth.disposable_test_target
        && auth.no_model_spend)
    {
        return Err(NativeDispatchError::MissingAuthorization);
    }
    if req.native_thread_id.trim().is_empty()
        || req.account_scope.trim().is_empty()
        || req.transport.trim().is_empty()
    {
        return Err(NativeDispatchError::InvalidTargetIdentity);
    }
    if req.prompt.trim().is_empty() {
        return Err(NativeDispatchError::EmptyPrompt);
    }
    let mut hasher = Sha256::new();
    hasher.update(descriptor.id.as_bytes());
    hasher.update(b"\0");
    hasher.update(req.account_scope.as_bytes());
    hasher.update(b"\0");
    hasher.update(req.native_thread_id.as_bytes());
    hasher.update(b"\0");
    hasher.update(req.prompt.as_bytes());
    let prompt_fingerprint = hex::encode(hasher.finalize());
    Ok(NativeDeliveryReceipt {
        status: DeliveryStatus::AuthorizedNativeWrite,
        provider: descriptor.id.to_string(),
        origin: req.origin,
        transport: capability.transport.to_string(),
        account_scope: req.account_scope.clone(),
        native_thread_id: req.native_thread_id.clone(),
        prompt_fingerprint,
        same_thread_verified: false,
        native_delivery_confirmed: false,
        readback_contract: "exact_native_thread_turn_marker_plus_no_new_conversation",
        actionable_reason: "Offline admission only; same-thread receipt requires an authorized readback of the exact native thread and an unchanged scoped conversation inventory."
            .to_string(),
    })
}

#[derive(Debug, Clone, Serialize)]
pub struct ResolvedContinuePlan {
    pub mode: ContinueMode,
    pub bidirectional: bool,
    pub source: String,
    pub target_backend: String,
    pub reason: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resume_spec: Option<NativeResumeSpec>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub origin: Option<SessionOrigin>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub transport: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub capability: Option<OriginTransportCapability>,
}

/// Mandatory contract implemented by every cross-client conversation provider.
pub trait ExternalSessionProvider: Send + Sync {
    fn descriptor(&self) -> ProviderDescriptor;

    /// Strictly read-only bounded session discovery.
    fn list_sessions(&self, home: &Path, limit: usize) -> Vec<FederatedSessionSummary>;

    /// Strictly read-only bounded transcript reading.
    fn read_session(
        &self,
        home: &Path,
        external_id: &str,
        file_path_hint: Option<&str>,
    ) -> Option<(FederatedSessionSummary, Vec<FederatedMessage>)>;

    /// Structured context compression for `@` mentions and cross-engine Fork.
    fn build_digest(
        &self,
        summary: &FederatedSessionSummary,
        messages: &[FederatedMessage],
        max_chars: usize,
    ) -> SessionDigest {
        default_build_digest(summary, messages, max_chars)
    }

    /// Upstream native resume spec when bidirectional same-engine continuation is supported.
    fn native_resume_spec(&self, _summary: &FederatedSessionSummary) -> Option<NativeResumeSpec> {
        None
    }

    /// Capability matrix keyed by `(provider, native session origin, transport)`.
    /// Defaults to an honest snapshot/fork-only row derived from `descriptor()` so
    /// new providers cannot silently skip matrix coverage.
    fn capability_matrix(&self) -> Vec<OriginTransportCapability> {
        let d = self.descriptor();
        let native_status = if d.capabilities.can_native_resume {
            SupportStatus::Supported
        } else {
            SupportStatus::Unsupported
        };
        vec![OriginTransportCapability {
            origin: SessionOrigin::Unknown,
            transport: Cow::Borrowed("local-snapshot"),
            discover_read: if d.capabilities.can_read {
                SupportStatus::SnapshotOnly
            } else {
                SupportStatus::Unsupported
            },
            native_send_resume: native_status,
            steer_while_running: SupportStatus::Unsupported,
            cancel: Cow::Borrowed("unsupported"),
            stream_subscribe: SupportStatus::Unsupported,
            attachments_model_approval: Cow::Borrowed("unsupported"),
            error_code: None,
            reason: Cow::Borrowed(
                "Snapshot-only discovery; no verified upstream native writeback transport.",
            ),
        }]
    }

    /// Look up the capability row matching a concrete `(origin, transport)` pair.
    /// Never falls back across origins or transports silently.
    fn capability_for(
        &self,
        origin: SessionOrigin,
        transport: Option<&str>,
    ) -> Option<OriginTransportCapability> {
        let requested_transport = transport.map(str::trim).filter(|s| !s.is_empty());
        self.capability_matrix().into_iter().find(|row| {
            row.origin == origin
                && match requested_transport {
                    Some(req_t) => row.transport.eq_ignore_ascii_case(req_t),
                    None => true,
                }
        })
    }

    fn is_available(&self, home: &Path) -> bool {
        self.descriptor()
            .data_roots
            .iter()
            .any(|rel| home.join(rel).exists())
    }
}

pub struct ExternalProviderRegistry {
    providers: Vec<Arc<dyn ExternalSessionProvider>>,
}

impl ExternalProviderRegistry {
    pub fn default_registry() -> &'static Self {
        static REGISTRY: OnceLock<ExternalProviderRegistry> = OnceLock::new();
        REGISTRY.get_or_init(|| Self {
            providers: vec![
                Arc::new(CodexProvider),
                Arc::new(ClaudeCodeProvider),
                Arc::new(AntigravityProvider),
                Arc::new(CodeBuddyProvider),
                Arc::new(WorkBuddyProvider),
                Arc::new(OpenMausBotProvider),
                Arc::new(GrokBotProvider),
                Arc::new(DshProvider),
            ],
        })
    }

    pub fn all(&self) -> &[Arc<dyn ExternalSessionProvider>] {
        &self.providers
    }

    pub fn resolve(&self, raw: &str) -> Option<Arc<dyn ExternalSessionProvider>> {
        let key = raw.trim().to_ascii_lowercase();
        if key.is_empty() {
            return None;
        }
        for p in &self.providers {
            let d = p.descriptor();
            if d.id == key
                || d.aliases
                    .iter()
                    .any(|a| a.to_ascii_lowercase() == key || *a == raw.trim())
            {
                return Some(Arc::clone(p));
            }
        }
        None
    }

    pub fn resolve_continue_plan_checked(
        &self,
        source: &str,
        target_backend: &str,
        requested_mode: Option<&str>,
        summary: &FederatedSessionSummary,
    ) -> Result<ResolvedContinuePlan, String> {
        self.resolve_continue_plan_checked_for_transport(
            source,
            target_backend,
            requested_mode,
            None,
            summary,
        )
    }

    pub fn resolve_continue_plan_checked_for_transport(
        &self,
        source: &str,
        target_backend: &str,
        requested_mode: Option<&str>,
        requested_transport: Option<&str>,
        summary: &FederatedSessionSummary,
    ) -> Result<ResolvedContinuePlan, String> {
        let requested_transport = requested_transport.map(str::trim).filter(|s| !s.is_empty());
        let plan = self.resolve_continue_plan_for_transport(
            source,
            target_backend,
            requested_mode,
            requested_transport,
            summary,
        );
        let forced_fork = matches!(requested_mode, Some("fork"));
        if !forced_fork {
            if let Some(req_t) = requested_transport {
                let provider = self.resolve(source);
                let canonical_source = provider
                    .as_ref()
                    .map(|p| p.descriptor().id)
                    .unwrap_or(source);
                if let Some(sess_t) = summary.transport.as_deref() {
                    if !req_t.eq_ignore_ascii_case(sess_t) {
                        return Err(format!(
                            "transport mismatch for '{canonical_source}' session '{}': requested transport '{req_t}' does not match session transport '{sess_t}'; refusing silent transport switch or fork",
                            summary.external_id
                        ));
                    }
                }
                if plan.capability.is_none() {
                    return Err(format!(
                        "unsupported transport '{req_t}' for '{canonical_source}' origin '{:?}'; refusing silent transport switch or fork",
                        summary.origin.unwrap_or(SessionOrigin::Unknown)
                    ));
                }
            }
        }
        if matches!(requested_mode, Some("resume")) && plan.mode != ContinueMode::Resume {
            let provider = self.resolve(source);
            let canonical_source = provider
                .as_ref()
                .map(|p| p.descriptor().id)
                .unwrap_or(source);
            let target_norm = target_backend.trim().to_ascii_lowercase();
            let target_id = self
                .resolve(&target_norm)
                .map(|p| p.descriptor().id.to_string())
                .unwrap_or(target_norm);
            if target_id != canonical_source {
                return Err(format!(
                    "provider mismatch: cannot natively resume '{canonical_source}' session on target backend '{target_id}'; refusing silent fork (source remains read-only)"
                ));
            }
            if let (Some(req_t), Some(sess_t)) = (requested_transport, summary.transport.as_deref())
            {
                if !req_t.eq_ignore_ascii_case(sess_t) {
                    return Err(format!(
                        "transport mismatch for '{canonical_source}' session '{}': requested transport '{req_t}' does not match session transport '{sess_t}'; refusing silent transport switch or fork",
                        summary.external_id
                    ));
                }
            }
            if let Some(ref cap) = plan.capability {
                if cap.native_send_resume == SupportStatus::Blocked {
                    let code_suffix = cap
                        .error_code
                        .map(|code| format!(" (code {code})"))
                        .unwrap_or_default();
                    return Err(format!(
                        "native resume blocked for '{canonical_source}' origin '{:?}' on transport '{}'{code_suffix}: {}; refusing silent fork or transport switch",
                        cap.origin, cap.transport, cap.reason
                    ));
                }
            }
            if let Some(req_t) = requested_transport {
                if plan.capability.is_none() {
                    return Err(format!(
                        "unsupported transport '{req_t}' for '{canonical_source}' origin '{:?}'; refusing silent transport switch or fork",
                        summary.origin.unwrap_or(SessionOrigin::Unknown)
                    ));
                }
            }
            return Err(format!(
                "native resume unsupported for '{canonical_source}'; refusing silent fork (source remains read-only)"
            ));
        }
        Ok(plan)
    }

    pub fn assess_delivery(
        &self,
        source: &str,
        summary: &FederatedSessionSummary,
        requested_transport: Option<&str>,
        account_scope: &str,
    ) -> DeliveryAssessment {
        let provider = self.resolve(source);
        let canonical_source = provider
            .as_ref()
            .map(|p| p.descriptor().id.to_string())
            .unwrap_or_else(|| source.to_string());
        let origin = summary.origin.unwrap_or(SessionOrigin::Unknown);
        let effective_transport = requested_transport
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or(summary.transport.as_deref())
            .map(ToString::to_string);
        let capability = provider
            .as_ref()
            .and_then(|p| p.capability_for(origin, effective_transport.as_deref()));
        let resume_spec = provider
            .as_ref()
            .and_then(|p| p.native_resume_spec(summary));
        let transport_matches = match (
            requested_transport.map(str::trim).filter(|s| !s.is_empty()),
            summary.transport.as_deref(),
        ) {
            (Some(req_t), Some(sess_t)) => req_t.eq_ignore_ascii_case(sess_t),
            _ => true,
        };
        let authorized = provider
            .as_ref()
            .is_some_and(|p| p.descriptor().capabilities.can_native_resume)
            && capability
                .as_ref()
                .is_some_and(|c| c.native_send_resume == SupportStatus::Supported)
            && transport_matches
            && resume_spec.is_some();
        let (status, error_code, actionable_reason) = if authorized {
            (
                DeliveryStatus::AuthorizedNativeWrite,
                None,
                "Authorized native transport is available for this exact provider, origin, and thread ID; same-thread receipt must still be verified after dispatch.".to_string(),
            )
        } else if !transport_matches {
            (
                DeliveryStatus::NativeReadOnlyUnsupported,
                None,
                "Requested transport does not match the session transport; refusing silent transport switch or fork.".to_string(),
            )
        } else if let Some(ref cap) = capability {
            (
                DeliveryStatus::NativeReadOnlyUnsupported,
                cap.error_code,
                cap.reason.to_string(),
            )
        } else {
            (
                DeliveryStatus::NativeReadOnlyUnsupported,
                None,
                "No supported native writeback transport is registered for this provider, origin, and transport; refusing silent fork or storage mutation.".to_string(),
            )
        };
        DeliveryAssessment {
            status,
            provider: canonical_source,
            origin,
            transport: effective_transport,
            native_thread_id: summary.external_id.clone(),
            account_scope: account_scope.to_string(),
            error_code,
            same_thread_verified: false,
            actionable_reason,
            capability,
            native_delivery_confirmed: false,
        }
    }

    pub fn assess_session_not_visible(
        &self,
        source: &str,
        external_id: &str,
        account_scope: &str,
    ) -> DeliveryAssessment {
        let canonical_source = self
            .resolve(source)
            .map(|p| p.descriptor().id.to_string())
            .unwrap_or_else(|| source.to_string());
        DeliveryAssessment {
            status: DeliveryStatus::SessionNotVisible,
            provider: canonical_source,
            origin: SessionOrigin::Unknown,
            transport: None,
            native_thread_id: external_id.to_string(),
            account_scope: account_scope.to_string(),
            error_code: None,
            same_thread_verified: false,
            actionable_reason:
                "Exact native thread ID is not visible in the registered provider roots; title-based fallback is disabled."
                    .to_string(),
            capability: None,
            native_delivery_confirmed: false,
        }
    }

    pub fn resolve_continue_plan(
        &self,
        source: &str,
        target_backend: &str,
        requested_mode: Option<&str>,
        summary: &FederatedSessionSummary,
    ) -> ResolvedContinuePlan {
        self.resolve_continue_plan_for_transport(
            source,
            target_backend,
            requested_mode,
            None,
            summary,
        )
    }

    pub fn resolve_continue_plan_for_transport(
        &self,
        source: &str,
        target_backend: &str,
        requested_mode: Option<&str>,
        requested_transport: Option<&str>,
        summary: &FederatedSessionSummary,
    ) -> ResolvedContinuePlan {
        let provider = self.resolve(source);
        let canonical_source = provider
            .as_ref()
            .map(|p| p.descriptor().id.to_string())
            .unwrap_or_else(|| source.to_string());
        let target_norm = target_backend.trim().to_ascii_lowercase();
        let target_provider_id = self
            .resolve(&target_norm)
            .map(|p| p.descriptor().id.to_string());

        let same_engine = target_provider_id.as_deref() == Some(canonical_source.as_str())
            || target_norm == canonical_source;
        let summary_origin = summary.origin.unwrap_or(SessionOrigin::Unknown);
        let effective_transport = requested_transport
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or(summary.transport.as_deref());
        let transport_matches = match (
            requested_transport.map(str::trim).filter(|s| !s.is_empty()),
            summary.transport.as_deref(),
        ) {
            (Some(req_t), Some(sess_t)) => req_t.eq_ignore_ascii_case(sess_t),
            _ => true,
        };
        let capability = provider
            .as_ref()
            .and_then(|p| p.capability_for(summary_origin, effective_transport));
        let origin_allows_resume = capability
            .as_ref()
            .is_some_and(|c| c.native_send_resume == SupportStatus::Supported);
        let resume_spec = provider
            .as_ref()
            .and_then(|p| p.native_resume_spec(summary));
        let can_resume = provider
            .as_ref()
            .is_some_and(|p| p.descriptor().capabilities.can_native_resume)
            && origin_allows_resume
            && transport_matches
            && resume_spec.is_some();

        let forced_fork = matches!(requested_mode, Some("fork"));
        if !forced_fork && same_engine && can_resume {
            let spec = resume_spec.unwrap();
            ResolvedContinuePlan {
                mode: ContinueMode::Resume,
                bidirectional: spec.bidirectional,
                source: canonical_source,
                target_backend: target_backend.to_string(),
                reason: "同源引擎支持原生恢复，对话将双向同步回原客户端".to_string(),
                resume_spec: Some(spec),
                origin: Some(summary_origin),
                transport: effective_transport.map(ToString::to_string),
                capability,
            }
        } else {
            let reason = if !same_engine {
                "已切换至不同引擎，将以分叉（Fork）方式在 CueMesh 继续，不修改原端记录".to_string()
            } else if capability
                .as_ref()
                .is_some_and(|c| c.native_send_resume == SupportStatus::Blocked)
            {
                "当前来源会话（如 App/IDE 起源）在该传输协议下被上游阻断，无法原生续写".to_string()
            } else {
                "该来源暂为只读或仅支持分叉，将以压缩上下文在 CueMesh 新建分支继续".to_string()
            };
            ResolvedContinuePlan {
                mode: ContinueMode::Fork,
                bidirectional: false,
                source: canonical_source,
                target_backend: target_backend.to_string(),
                reason,
                resume_spec: None,
                origin: Some(summary_origin),
                transport: effective_transport.map(ToString::to_string),
                capability,
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Shared Read-Only Helpers
// ---------------------------------------------------------------------------

fn classify_session_origin(raw: Option<&str>, default: SessionOrigin) -> SessionOrigin {
    let Some(s) = raw
        .map(|v| v.trim().to_ascii_lowercase())
        .filter(|v| !v.is_empty())
    else {
        return default;
    };
    let tokens: Vec<&str> = s
        .split(|c: char| !c.is_ascii_alphanumeric())
        .filter(|t| !t.is_empty())
        .collect();
    let is_app_server = tokens.windows(2).any(|w| w == ["app", "server"]);
    if is_app_server
        || tokens
            .iter()
            .any(|t| matches!(*t, "cli" | "acp" | "exec" | "headless" | "terminal"))
    {
        SessionOrigin::CliAcp
    } else if tokens.windows(2).any(|w| w == ["app", "ide"])
        || tokens
            .iter()
            .any(|t| matches!(*t, "desktop" | "ide" | "vscode" | "cursor" | "app" | "gui"))
    {
        SessionOrigin::AppIde
    } else {
        default
    }
}

fn user_home_dir() -> Option<PathBuf> {
    std::env::var_os("USERPROFILE")
        .or_else(|| std::env::var_os("HOME"))
        .map(PathBuf::from)
        .filter(|p| !p.as_os_str().is_empty())
}

fn file_mtime_epoch(path: &Path) -> u64 {
    fs::metadata(path)
        .and_then(|m| m.modified())
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn epoch_to_iso(secs: u64) -> String {
    chrono::DateTime::from_timestamp(secs as i64, 0)
        .map(|dt| dt.to_rfc3339())
        .unwrap_or_default()
}

fn folder_basename(p: &str) -> String {
    let trimmed = p.trim().trim_end_matches(['/', '\\']);
    trimmed
        .rsplit(['/', '\\'])
        .next()
        .filter(|s| !s.is_empty())
        .unwrap_or(trimmed)
        .to_string()
}

fn clean_title(raw: &str, max_chars: usize) -> String {
    let single: String = raw
        .replace(['\r', '\n'], " ")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    let trimmed = single.trim();
    if trimmed.chars().count() <= max_chars {
        trimmed.to_string()
    } else {
        let head: String = trimmed.chars().take(max_chars).collect();
        format!("{head}…")
    }
}

fn short_id_prefix(id: &str, max_chars: usize) -> String {
    id.chars().take(max_chars).collect()
}

fn fallback_session_title(label: &str, preview: &str, session_id: &str) -> String {
    let preview_title = clean_title(preview, 56);
    if !preview_title.is_empty() {
        return preview_title;
    }
    let short = short_id_prefix(session_id, 8);
    if short.is_empty() {
        label.to_string()
    } else {
        format!("{label} {short}")
    }
}

const INJECTED_REMINDER_TAGS_LOWER: &[&str] = &[
    "system-reminder",
    "app-context",
    "environment_context",
    "developer_instructions",
    "instructions",
    "context_summary",
];

fn strip_system_reminders(raw: &str) -> String {
    // Single-pass scan over one ASCII-lowercased copy (`to_ascii_lowercase`
    // preserves UTF-8 byte indices 1:1).
    let lower = raw.to_ascii_lowercase();
    let bytes = lower.as_bytes();
    let mut out = String::with_capacity(raw.len());
    let mut pos = 0usize;

    while pos < raw.len() {
        let Some(rel_lt) = lower[pos..].find('<') else {
            out.push_str(&raw[pos..]);
            break;
        };
        let lt = pos + rel_lt;
        let rest_after_lt = &lower[lt + 1..];
        let matched_tag = INJECTED_REMINDER_TAGS_LOWER.iter().copied().find(|tag| {
            rest_after_lt.starts_with(tag)
                && matches!(
                    bytes.get(lt + 1 + tag.len()).copied(),
                    Some(b'>' | b' ' | b'\t' | b'\n' | b'\r' | b'/')
                )
        });
        let Some(tag) = matched_tag else {
            out.push_str(&raw[pos..lt + 1]);
            pos = lt + 1;
            continue;
        };

        out.push_str(&raw[pos..lt]);
        let after_name = lt + 1 + tag.len();
        let Some(rel_gt) = lower[after_name..].find('>') else {
            break;
        };
        let open_end = after_name + rel_gt + 1;
        let attrs_trimmed =
            lower[after_name..open_end - 1].trim_end_matches(|c: char| c.is_ascii_whitespace());
        let mut block_end = if attrs_trimmed.ends_with('/') {
            // Self-closing tag (e.g. `<system-reminder/>`): remove only this element.
            open_end
        } else {
            let close_tag = format!("</{tag}>");
            if let Some(rel_close) = lower[open_end..].find(&close_tag) {
                open_end + rel_close + close_tag.len()
            } else {
                // Unclosed block: drop trailing reminder fragment.
                break;
            }
        };

        if out.ends_with(' ') && raw[block_end..].starts_with(' ') {
            block_end += 1;
        } else {
            let prev_non_ws = out.chars().next_back().is_some_and(|c| !c.is_whitespace());
            let next_non_ws = raw[block_end..]
                .chars()
                .next()
                .is_some_and(|c| !c.is_whitespace());
            if prev_non_ws && next_non_ws {
                out.push(' ');
            }
        }
        pos = block_end;
    }

    let mut cleaned = String::with_capacity(out.len());
    let mut newline_run = 0usize;
    for ch in out.trim().chars() {
        if ch == '\n' {
            newline_run += 1;
            if newline_run <= 2 {
                cleaned.push(ch);
            }
        } else {
            newline_run = 0;
            cleaned.push(ch);
        }
    }
    cleaned.trim().to_string()
}

fn is_secret_key_name(key: &str) -> bool {
    let k = key
        .trim_matches(|c: char| !c.is_ascii_alphanumeric() && c != '_' && c != '-')
        .to_ascii_lowercase();
    if k.is_empty() {
        return false;
    }
    stream_privacy::KEYS.iter().any(|name| k == *name)
        || k.ends_with("_token")
        || k.ends_with("-token")
        || k.ends_with("_secret")
        || k.ends_with("-secret")
        || k.ends_with("_password")
        || k.ends_with("-password")
        || k.ends_with("_api_key")
        || k.ends_with("-api-key")
        || k.ends_with("_apikey")
        || k.ends_with("_access_key")
        || k.ends_with("_private_key")
        || k == "apikey"
        || k == "api-key"
        || k == "access-token"
        || k == "refresh-token"
}

fn looks_like_secret_token(word: &str) -> bool {
    let cleaned = word.trim_matches(|c: char| {
        matches!(
            c,
            '"' | '\'' | ',' | ';' | ')' | '(' | '[' | ']' | '{' | '}' | '`'
        )
    });
    if cleaned.len() < 16 {
        return false;
    }
    const PREFIXES: &[&str] = &[
        "sk-",
        "ghp_",
        "gho_",
        "ghu_",
        "ghs_",
        "github_pat_",
        "xoxb-",
        "xoxp-",
        "xoxa-",
        "AIza",
        "cm_acct_",
        "AKIA",
    ];
    PREFIXES.iter().any(|p| cleaned.starts_with(p))
}

fn sanitize_external_text(raw: &str) -> String {
    let base = redact_secrets(raw);
    let mut out = String::with_capacity(base.len());
    let mut redact_next_word = false;
    let mut pending_secret_key = false;

    for part in base.split_inclusive(char::is_whitespace) {
        let word = part.trim_end_matches(char::is_whitespace);
        let ws = &part[word.len()..];

        if redact_next_word && !word.is_empty() {
            let lower = word.to_ascii_lowercase();
            if matches!(lower.as_str(), "bearer" | "basic" | "token") {
                out.push_str(word);
                out.push_str(ws);
                continue;
            }
            out.push_str("[REDACTED]");
            out.push_str(ws);
            redact_next_word = false;
            pending_secret_key = false;
            continue;
        }

        if pending_secret_key && !word.is_empty() {
            pending_secret_key = false;
            if word == "=" || word == ":" {
                out.push_str(word);
                out.push_str(ws);
                redact_next_word = true;
                continue;
            }
            if let Some(val) = word.strip_prefix('=') {
                if !val.is_empty() {
                    out.push_str("=[REDACTED]");
                    out.push_str(ws);
                    continue;
                }
            }
            if let Some(val) = word.strip_prefix(':') {
                if !val.is_empty() {
                    out.push_str(":[REDACTED]");
                    out.push_str(ws);
                    continue;
                }
            }
        }

        if word.eq_ignore_ascii_case("bearer") {
            out.push_str(word);
            out.push_str(ws);
            redact_next_word = true;
            continue;
        }

        if let Some((key, val)) = word.split_once('=') {
            if is_secret_key_name(key) {
                if val.trim().is_empty() {
                    out.push_str(word);
                    out.push_str(ws);
                    redact_next_word = true;
                    continue;
                } else if !val.eq_ignore_ascii_case("[REDACTED]") {
                    out.push_str(key);
                    out.push_str("=[REDACTED]");
                    out.push_str(ws);
                    continue;
                }
            }
        }

        if let Some((key, val)) = word.split_once(':') {
            if is_secret_key_name(key) {
                if val.trim().is_empty() {
                    out.push_str(word);
                    out.push_str(ws);
                    redact_next_word = true;
                    continue;
                } else if !val.eq_ignore_ascii_case("[REDACTED]") {
                    out.push_str(key);
                    out.push_str(":[REDACTED]");
                    out.push_str(ws);
                    continue;
                }
            }
        }

        if looks_like_secret_token(word) {
            out.push_str("[REDACTED]");
            out.push_str(ws);
            continue;
        }

        if !word.is_empty()
            && !word.contains('=')
            && !word.contains(':')
            && is_secret_key_name(word)
        {
            pending_secret_key = true;
        }

        out.push_str(part);
    }
    out
}

fn extract_user_request_block(content: &str) -> String {
    let inner = if let Some(start) = content.find("<USER_REQUEST>") {
        let after = &content[start + "<USER_REQUEST>".len()..];
        match after.find("</USER_REQUEST>") {
            Some(end) => &after[..end],
            None => after,
        }
    } else {
        content
    };
    strip_system_reminders(inner)
}

fn is_boilerplate(text: &str) -> bool {
    let t = text.trim();
    if t.is_empty() {
        return true;
    }
    t.starts_with("<app-context>")
        || t.starts_with("<developer_instructions>")
        || t.starts_with("<environment_context>")
        || t.starts_with("<INSTRUCTIONS>")
        || t.starts_with("# AGENTS.md")
        || t.starts_with("The following is a <SYSTEM_MESSAGE>")
        || t.starts_with("<CONTEXT_SUMMARY>")
}

fn extract_content_with_attachments(val: &Value) -> (String, Vec<FederatedAttachment>) {
    if let Some(s) = val.as_str() {
        return (strip_system_reminders(s), Vec::new());
    }
    if let Some(arr) = val.as_array() {
        let mut parts: Vec<String> = Vec::new();
        let mut attachments: Vec<FederatedAttachment> = Vec::new();
        for item in arr {
            let kind = item.get("type").and_then(Value::as_str).unwrap_or("");
            if matches!(kind, "text" | "input_text" | "output_text") {
                if let Some(t) = item.get("text").and_then(Value::as_str) {
                    let cleaned = strip_system_reminders(t);
                    if !cleaned.is_empty() {
                        parts.push(cleaned);
                    }
                }
            } else if matches!(kind, "image" | "input_image") {
                let media_type = item
                    .pointer("/source/media_type")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
                    .or_else(|| {
                        item.get("image_url")
                            .or_else(|| item.get("url"))
                            .and_then(Value::as_str)
                            .and_then(|u| u.strip_prefix("data:"))
                            .and_then(|rest| rest.split(';').next())
                            .filter(|m| !m.is_empty())
                            .map(str::to_owned)
                    });
                attachments.push(FederatedAttachment {
                    kind: "image".to_string(),
                    media_type,
                });
            }
        }
        return (parts.join("\n\n"), attachments);
    }
    (String::new(), Vec::new())
}

fn extract_text_from_content_val(val: &Value) -> String {
    extract_content_with_attachments(val).0
}

fn is_valid_fs_external_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 256
        && id.trim() == id
        && !matches!(id, "." | "..")
        && !id.contains("..")
        && !id
            .chars()
            .any(|c| c.is_control() || matches!(c, '/' | '\\' | '\0'))
}

fn is_safe_path_segment(id: &str) -> bool {
    use std::ffi::OsStr;
    use std::path::Component;
    is_valid_fs_external_id(id) && id.len() <= 128 && !id.contains(':') && {
        let mut comps = Path::new(id).components();
        matches!(
            (comps.next(), comps.next()),
            (Some(Component::Normal(seg)), None) if seg == OsStr::new(id)
        )
    }
}

fn canonical_contained_file(
    allowed_roots: &[PathBuf],
    candidate: &Path,
    required_extension: Option<&str>,
) -> Option<PathBuf> {
    let canon_file = fs::canonicalize(candidate).ok()?;
    if !canon_file.is_file() {
        return None;
    }
    if let Some(ext) = required_extension {
        if canon_file.extension().and_then(|e| e.to_str()) != Some(ext) {
            return None;
        }
    }
    for root in allowed_roots {
        if let Ok(canon_root) = fs::canonicalize(root) {
            if canon_file.starts_with(&canon_root) {
                return Some(canon_file);
            }
        }
    }
    None
}

fn read_bounded_file(file: &mut File, max_bytes: u64, head_bytes: u64) -> Option<(String, usize)> {
    let meta = file.metadata().ok()?;
    if !meta.is_file() {
        return None;
    }
    let size = meta.len();
    if size <= max_bytes {
        let mut buf = Vec::with_capacity((size as usize).min(max_bytes as usize));
        (&mut *file).take(max_bytes).read_to_end(&mut buf).ok()?;
        let bytes_read = buf.len();
        return Some((String::from_utf8_lossy(&buf).into_owned(), bytes_read));
    }
    let capped_head = head_bytes.min(max_bytes);
    let mut head_buf = Vec::with_capacity(capped_head as usize);
    (&mut *file)
        .take(capped_head)
        .read_to_end(&mut head_buf)
        .ok()?;
    let head_read = head_buf.len() as u64;
    let mut head_str = String::from_utf8_lossy(&head_buf).into_owned();
    if let Some(last_nl) = head_str.rfind('\n') {
        head_str.truncate(last_nl);
    }

    let tail_budget = max_bytes.saturating_sub(head_read);
    if tail_budget == 0 {
        return Some((head_str, head_buf.len()));
    }
    let tail_offset = size.saturating_sub(tail_budget).max(head_read);
    file.seek(SeekFrom::Start(tail_offset)).ok()?;
    let mut tail_buf = Vec::with_capacity(tail_budget as usize);
    (&mut *file)
        .take(tail_budget)
        .read_to_end(&mut tail_buf)
        .ok()?;
    let total_read = head_buf.len() + tail_buf.len();
    let mut tail_str = String::from_utf8_lossy(&tail_buf).into_owned();
    if tail_offset > head_read {
        if let Some(first_nl) = tail_str.find('\n') {
            tail_str = tail_str[first_nl + 1..].to_string();
        }
    }
    Some((format!("{head_str}\n{tail_str}"), total_read))
}

fn read_bounded_tail_file(file: &mut File, max_bytes: u64) -> Option<(String, usize)> {
    let meta = file.metadata().ok()?;
    if !meta.is_file() {
        return None;
    }
    let size = meta.len();
    let offset = size.saturating_sub(max_bytes);
    if offset > 0 {
        file.seek(SeekFrom::Start(offset)).ok()?;
    }
    let mut buf = Vec::with_capacity(size.min(max_bytes) as usize);
    (&mut *file).take(max_bytes).read_to_end(&mut buf).ok()?;
    let bytes_read = buf.len();
    let mut text = String::from_utf8_lossy(&buf).into_owned();
    if offset > 0 {
        if let Some(first_nl) = text.find('\n') {
            text = text[first_nl + 1..].to_string();
        }
    }
    Some((text, bytes_read))
}

fn read_bounded_jsonl_contained(
    allowed_roots: &[PathBuf],
    candidate: &Path,
    load_messages: bool,
) -> Option<(PathBuf, String)> {
    let canon = canonical_contained_file(allowed_roots, candidate, Some("jsonl"))?;
    let mut file = File::open(&canon).ok()?;
    let (max_bytes, head_bytes) = if load_messages {
        (MAX_DETAIL_BYTES, DETAIL_HEAD_BYTES)
    } else {
        (MAX_LIST_BYTES, LIST_HEAD_BYTES)
    };
    let (raw, _) = read_bounded_file(&mut file, max_bytes, head_bytes)?;
    Some((canon, raw))
}

fn collect_recent_jsonl(root: &Path, max_depth: usize, out: &mut Vec<(u64, PathBuf)>) {
    if max_depth == 0 || !root.is_dir() {
        return;
    }
    let Ok(entries) = fs::read_dir(root) else {
        return;
    };
    for entry in entries.flatten() {
        let Ok(ft) = entry.file_type() else {
            continue;
        };
        if ft.is_symlink() {
            continue;
        }
        let p = entry.path();
        if ft.is_dir() {
            collect_recent_jsonl(&p, max_depth - 1, out);
        } else if ft.is_file() && p.extension().and_then(|e| e.to_str()) == Some("jsonl") {
            let mtime = file_mtime_epoch(&p);
            out.push((mtime, p));
        }
    }
}

fn filename_matches_id_candidate(path: &Path, external_id: &str) -> bool {
    let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
        return false;
    };
    stem == external_id
        || stem.ends_with(&format!("-{external_id}"))
        || stem.ends_with(&format!("_{external_id}"))
}

fn canonical_contained_sqlite(root: &Path, filename: &str) -> Option<PathBuf> {
    let candidate = root.join(filename);
    canonical_contained_file(&[root.to_path_buf()], &candidate, Some("db"))
}

fn resolve_jsonl_session<F>(
    allowed_roots: &[PathBuf],
    max_depth: usize,
    external_id: &str,
    file_path_hint: Option<&str>,
    allow_metadata_fallback: bool,
    mut parse_fn: F,
) -> Option<(FederatedSessionSummary, Vec<FederatedMessage>)>
where
    F: FnMut(&Path, bool) -> Option<(FederatedSessionSummary, Vec<FederatedMessage>)>,
{
    if !is_valid_fs_external_id(external_id) {
        return None;
    }
    if let Some(hint) = file_path_hint.map(str::trim).filter(|s| !s.is_empty()) {
        let canon = canonical_contained_file(allowed_roots, Path::new(hint), Some("jsonl"))?;
        let (summary, messages) = parse_fn(&canon, true)?;
        return (summary.external_id == external_id).then_some((summary, messages));
    }

    let mut files = Vec::new();
    for root in allowed_roots {
        collect_recent_jsonl(root, max_depth, &mut files);
    }
    files.sort_by_key(|a| std::cmp::Reverse(a.0));

    // Pass 1: fast lookup for filenames matching or ending with the exact external_id.
    let mut checked = HashSet::new();
    for (_, p) in &files {
        if !filename_matches_id_candidate(p, external_id) {
            continue;
        }
        let Some(canon) = canonical_contained_file(allowed_roots, p, Some("jsonl")) else {
            continue;
        };
        checked.insert(canon.clone());
        if let Some((summary, messages)) = parse_fn(&canon, true) {
            if summary.external_id == external_id {
                return Some((summary, messages));
            }
        }
    }

    if !allow_metadata_fallback {
        return None;
    }

    // Pass 2: bounded exact parsed-identity lookup across remaining files (supports sessions
    // whose external_id comes from JSONL metadata rather than the filename without scanning
    // an unbounded archive on a missing session ID).
    let mut scanned_files = 0usize;
    let mut scanned_bytes = 0u64;
    for (_, p) in &files {
        if scanned_files >= MAX_METADATA_FALLBACK_FILES
            || scanned_bytes >= MAX_METADATA_FALLBACK_BYTES
        {
            break;
        }
        let Some(canon) = canonical_contained_file(allowed_roots, p, Some("jsonl")) else {
            continue;
        };
        if !checked.insert(canon.clone()) {
            continue;
        }
        scanned_files += 1;
        scanned_bytes = scanned_bytes.saturating_add(
            fs::metadata(&canon)
                .map(|m| m.len().min(MAX_LIST_BYTES))
                .unwrap_or(MAX_LIST_BYTES),
        );
        if let Some((summary, _)) = parse_fn(&canon, false) {
            if summary.external_id == external_id {
                return parse_fn(&canon, true)
                    .filter(|(full_summary, _)| full_summary.external_id == external_id);
            }
        }
    }

    None
}

pub fn default_build_digest(
    summary: &FederatedSessionSummary,
    messages: &[FederatedMessage],
    max_chars: usize,
) -> SessionDigest {
    let budget = max_chars.clamp(400, 12_000);
    let safe_title = clean_title(&sanitize_external_text(&summary.title), 120);
    let safe_preview = clean_title(&sanitize_external_text(&summary.preview), 160);
    let safe_space = summary.space_name.as_deref().map(sanitize_external_text);
    let safe_project_dir = summary.project_dir.as_deref().map(sanitize_external_text);
    let safe_branch = summary.git_branch.as_deref().map(sanitize_external_text);

    let recent_slice = if messages.len() > 6 {
        &messages[messages.len() - 6..]
    } else {
        messages
    };
    let recent_turns: Vec<FederatedMessage> = recent_slice
        .iter()
        .map(|m| FederatedMessage {
            id: m.id.clone(),
            role: m.role.clone(),
            text: clean_title(
                &sanitize_external_text(&strip_system_reminders(&m.text)),
                360,
            ),
            timestamp: m.timestamp.clone(),
            model: m.model.clone(),
            attachments: m.attachments.clone(),
        })
        .collect();

    let mut header = format!(
        "[外部会话上下文 · 来源: {} | 标题: {}",
        summary.source, safe_title
    );
    if let Some(space) = &safe_space {
        header.push_str(&format!(" | 空间: {space}"));
    }
    if let Some(branch) = &safe_branch {
        header.push_str(&format!(" ({branch})"));
    }
    header.push_str("]\n");
    if let Some(dir) = &safe_project_dir {
        header.push_str(&format!("项目路径: {dir}\n"));
    }

    let mut body = String::new();
    for m in &recent_turns {
        let speaker = if m.role == "user" { "用户" } else { "助手" };
        if m.attachments.is_empty() {
            body.push_str(&format!("- {speaker}: {}\n", m.text));
        } else {
            let tag = format!("[附件: image x{}]", m.attachments.len());
            if m.text.is_empty() {
                body.push_str(&format!("- {speaker}: {tag}\n"));
            } else {
                body.push_str(&format!("- {speaker}: {} {tag}\n", m.text));
            }
        }
    }

    let mut prompt_context = sanitize_external_text(&format!("{header}{body}"));
    if prompt_context.chars().count() > budget {
        prompt_context = prompt_context.chars().take(budget).collect();
        prompt_context.push('…');
    }
    let estimated_tokens = (prompt_context.chars().count() / 2).max(1);
    let short_summary = if !safe_preview.is_empty() {
        safe_preview
    } else {
        safe_title.clone()
    };

    SessionDigest {
        source: summary.source.clone(),
        icon_id: summary.icon_id.clone(),
        external_id: summary.external_id.clone(),
        title: safe_title,
        space_name: safe_space,
        project_dir: safe_project_dir,
        git_branch: safe_branch,
        summary: short_summary,
        recent_turns,
        prompt_context,
        message_count: summary.message_count.max(messages.len()),
        estimated_tokens,
    }
}

// ---------------------------------------------------------------------------
// 1. Codex Provider (`~/.codex`)
// ---------------------------------------------------------------------------

struct CodexProvider;

fn load_codex_index(codex_root: &Path) -> HashMap<String, String> {
    let mut map = HashMap::new();
    let idx_path = codex_root.join("session_index.jsonl");
    let Some(canon) =
        canonical_contained_file(&[codex_root.to_path_buf()], &idx_path, Some("jsonl"))
    else {
        return map;
    };
    let Ok(mut file) = File::open(&canon) else {
        return map;
    };
    if let Some((raw, _)) = read_bounded_tail_file(&mut file, MAX_CODEX_INDEX_BYTES) {
        for line in raw.lines() {
            if let Ok(v) = serde_json::from_str::<Value>(line) {
                if let (Some(id), Some(name)) = (
                    v.get("id").and_then(Value::as_str),
                    v.get("thread_name").and_then(Value::as_str),
                ) {
                    let clean_name = sanitize_external_text(name.trim());
                    if !clean_name.is_empty() {
                        map.insert(id.to_string(), clean_name);
                    }
                }
            }
        }
    }
    map
}

fn parse_codex_file(
    allowed_roots: &[PathBuf],
    path: &Path,
    index_titles: &HashMap<String, String>,
    load_messages: bool,
) -> Option<(FederatedSessionSummary, Vec<FederatedMessage>)> {
    let (canon_path, raw) = read_bounded_jsonl_contained(allowed_roots, path, load_messages)?;
    let mtime = file_mtime_epoch(&canon_path);
    let mut session_id = canon_path
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("codex")
        .to_string();
    let mut cwd: Option<String> = None;
    let mut git_branch: Option<String> = None;
    let mut session_origin = SessionOrigin::CliAcp;
    let mut title = String::new();
    let mut preview = String::new();
    let mut messages = Vec::new();
    let mut msg_count = 0usize;

    for (idx, line) in raw.lines().enumerate() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(v) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };
        let kind = v.get("type").and_then(Value::as_str).unwrap_or("");
        if kind == "session_meta" {
            if let Some(sid) = v
                .pointer("/payload/session_id")
                .or_else(|| v.pointer("/payload/id"))
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())
            {
                session_id = sid.trim().to_string();
            }
            if cwd.is_none() {
                cwd = v
                    .pointer("/payload/cwd")
                    .and_then(Value::as_str)
                    .map(sanitize_external_text);
            }
            if git_branch.is_none() {
                git_branch = v
                    .pointer("/payload/git/branch")
                    .and_then(Value::as_str)
                    .map(sanitize_external_text);
            }
            if let Some(origin_raw) = v
                .pointer("/payload/origin")
                .or_else(|| v.pointer("/payload/originator"))
                .or_else(|| v.pointer("/payload/source"))
                .and_then(Value::as_str)
            {
                session_origin = classify_session_origin(Some(origin_raw), session_origin);
            }
        } else if kind == "response_item"
            && v.pointer("/payload/type").and_then(Value::as_str) == Some("message")
        {
            let role = v
                .pointer("/payload/role")
                .and_then(Value::as_str)
                .unwrap_or("");
            if role != "user" && role != "assistant" {
                continue;
            }
            let Some(content_val) = v.pointer("/payload/content") else {
                continue;
            };
            let (stripped, attachments) = extract_content_with_attachments(content_val);
            if attachments.is_empty() && is_boilerplate(&stripped) {
                continue;
            }
            if !stripped.is_empty() && is_boilerplate(&stripped) {
                continue;
            }
            let text = sanitize_external_text(&stripped);
            msg_count += 1;
            if role == "user" && title.is_empty() {
                title = clean_title(&text, 56);
            }
            preview = if text.is_empty() && !attachments.is_empty() {
                format!("[image x{}]", attachments.len())
            } else {
                clean_title(&text, 96)
            };
            if load_messages {
                messages.push(FederatedMessage {
                    id: format!("codex-{idx}"),
                    role: role.to_string(),
                    text,
                    timestamp: v
                        .get("timestamp")
                        .and_then(Value::as_str)
                        .map(ToString::to_string),
                    model: None,
                    attachments,
                });
            }
        }
    }
    if let Some(indexed) = index_titles.get(&session_id) {
        title = clean_title(&sanitize_external_text(indexed), 56);
    }
    if msg_count == 0 {
        return None;
    }
    if title.is_empty() {
        title = fallback_session_title("Codex", &preview, &session_id);
    }
    let space_name = cwd.as_deref().map(folder_basename);
    Some((
        FederatedSessionSummary {
            id: format!("ext:codex:{session_id}"),
            source: "codex".to_string(),
            icon_id: "Codex".to_string(),
            external_id: session_id.clone(),
            title,
            preview,
            project_dir: cwd,
            space_name,
            git_branch,
            updated_at: epoch_to_iso(mtime),
            updated_epoch: mtime,
            message_count: msg_count,
            file_path: canon_path.to_string_lossy().into_owned(),
            can_native_resume: session_origin == SessionOrigin::CliAcp,
            native_resume_mode: NativeResumeMode::AcpThreadResume,
            resume_command: (session_origin == SessionOrigin::CliAcp)
                .then(|| format!("codex resume {session_id}")),
            origin: Some(session_origin),
            transport: Some("codex-app-server".to_string()),
        },
        messages,
    ))
}

impl ExternalSessionProvider for CodexProvider {
    fn descriptor(&self) -> ProviderDescriptor {
        ProviderDescriptor {
            id: "codex",
            aliases: &["openai-codex"],
            display_name: "Codex",
            icon_id: "Codex",
            data_roots: &[".codex/sessions", ".codex"],
            capabilities: ProviderCapabilities {
                can_list: true,
                can_read: true,
                can_search: true,
                can_digest: true,
                can_native_resume: true,
                can_fork: true,
                native_resume_mode: NativeResumeMode::AcpThreadResume,
            },
        }
    }

    fn list_sessions(&self, home: &Path, limit: usize) -> Vec<FederatedSessionSummary> {
        let root = home.join(".codex");
        let sessions_root = root.join("sessions");
        let allowed_roots = [sessions_root.clone()];
        let index = load_codex_index(&root);
        let mut files = Vec::new();
        collect_recent_jsonl(&sessions_root, 4, &mut files);
        files.sort_by_key(|a| std::cmp::Reverse(a.0));
        let mut out = Vec::new();
        for (_, p) in files.into_iter().take(limit.saturating_mul(2)) {
            if let Some((s, _)) = parse_codex_file(&allowed_roots, &p, &index, false) {
                out.push(s);
                if out.len() >= limit {
                    break;
                }
            }
        }
        out
    }

    fn read_session(
        &self,
        home: &Path,
        external_id: &str,
        file_path_hint: Option<&str>,
    ) -> Option<(FederatedSessionSummary, Vec<FederatedMessage>)> {
        let root = home.join(".codex");
        let sessions_root = root.join("sessions");
        let allowed_roots = [sessions_root];
        let index = load_codex_index(&root);
        resolve_jsonl_session(
            &allowed_roots,
            4,
            external_id,
            file_path_hint,
            true,
            |p, load_messages| parse_codex_file(&allowed_roots, p, &index, load_messages),
        )
    }

    fn native_resume_spec(&self, summary: &FederatedSessionSummary) -> Option<NativeResumeSpec> {
        if summary.origin == Some(SessionOrigin::AppIde) {
            return None;
        }
        Some(NativeResumeSpec {
            mode: NativeResumeMode::AcpThreadResume,
            command: format!("codex resume {}", summary.external_id),
            protocol: "codex-app-server:thread/resume".to_string(),
            bidirectional: true,
        })
    }

    fn capability_matrix(&self) -> Vec<OriginTransportCapability> {
        vec![
            OriginTransportCapability {
                origin: SessionOrigin::CliAcp,
                transport: Cow::Borrowed("codex-app-server"),
                discover_read: SupportStatus::Supported,
                native_send_resume: SupportStatus::Supported,
                steer_while_running: SupportStatus::Supported,
                cancel: Cow::Borrowed("run_level"),
                stream_subscribe: SupportStatus::Unsupported,
                attachments_model_approval: Cow::Borrowed("partial_run_only"),
                error_code: None,
                reason: Cow::Borrowed(
                    "CLI/app-server sessions support thread/resume and run-scoped turn/steer; external client live updates are not subscribed.",
                ),
            },
            OriginTransportCapability {
                origin: SessionOrigin::AppIde,
                transport: Cow::Borrowed("codex-app-server"),
                discover_read: SupportStatus::SnapshotOnly,
                native_send_resume: SupportStatus::Blocked,
                steer_while_running: SupportStatus::Unsupported,
                cancel: Cow::Borrowed("unsupported"),
                stream_subscribe: SupportStatus::Unsupported,
                attachments_model_approval: Cow::Borrowed("unsupported"),
                error_code: Some(-32002),
                reason: Cow::Borrowed(
                    "App/IDE-origin conversations are not guaranteed enumerable or resumable over app-server/ACP (-32002).",
                ),
            },
        ]
    }
}

// ---------------------------------------------------------------------------
// 2. Claude Code Provider (`~/.claude`)
// ---------------------------------------------------------------------------

struct ClaudeCodeProvider;

fn parse_claude_file(
    allowed_roots: &[PathBuf],
    path: &Path,
    load_messages: bool,
) -> Option<(FederatedSessionSummary, Vec<FederatedMessage>)> {
    let (canon_path, raw) = read_bounded_jsonl_contained(allowed_roots, path, load_messages)?;
    let mtime = file_mtime_epoch(&canon_path);
    let mut session_id = canon_path
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("claude")
        .to_string();
    let mut cwd: Option<String> = None;
    let mut git_branch: Option<String> = None;
    let mut session_origin = SessionOrigin::CliAcp;
    let mut title = String::new();
    let mut preview = String::new();
    let mut messages = Vec::new();
    let mut msg_count = 0usize;

    for (idx, line) in raw.lines().enumerate() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(v) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };
        if let Some(sid) = v
            .get("sessionId")
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
        {
            session_id = sid.trim().to_string();
        }
        if let Some(origin_raw) = v
            .get("origin")
            .or_else(|| v.get("entrypoint"))
            .and_then(Value::as_str)
        {
            session_origin = classify_session_origin(Some(origin_raw), session_origin);
        }
        if cwd.is_none() {
            cwd = v
                .get("cwd")
                .or_else(|| v.pointer("/attachment/snapshot/workingDirectory"))
                .and_then(Value::as_str)
                .map(sanitize_external_text);
        }
        if git_branch.is_none() {
            git_branch = v
                .get("gitBranch")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(sanitize_external_text);
        }
        let kind = v.get("type").and_then(Value::as_str).unwrap_or("");
        if kind == "user" || kind == "assistant" {
            let Some(content_val) = v.pointer("/message/content") else {
                continue;
            };
            let (stripped, attachments) = extract_content_with_attachments(content_val);
            if attachments.is_empty() && is_boilerplate(&stripped) {
                continue;
            }
            if !stripped.is_empty() && is_boilerplate(&stripped) {
                continue;
            }
            let text = sanitize_external_text(&stripped);
            msg_count += 1;
            if kind == "user" && title.is_empty() {
                title = clean_title(&text, 56);
            }
            preview = if text.is_empty() && !attachments.is_empty() {
                format!("[image x{}]", attachments.len())
            } else {
                clean_title(&text, 96)
            };
            if load_messages {
                messages.push(FederatedMessage {
                    id: format!("claude-{idx}"),
                    role: kind.to_string(),
                    text,
                    timestamp: v
                        .get("timestamp")
                        .and_then(Value::as_str)
                        .map(ToString::to_string),
                    model: v
                        .pointer("/message/model")
                        .and_then(Value::as_str)
                        .map(ToString::to_string),
                    attachments,
                });
            }
        }
    }
    if msg_count == 0 {
        return None;
    }
    if title.is_empty() {
        title = fallback_session_title("Claude Code", &preview, &session_id);
    }
    let space_name = cwd.as_deref().map(folder_basename);
    Some((
        FederatedSessionSummary {
            id: format!("ext:claude-code:{session_id}"),
            source: "claude-code".to_string(),
            icon_id: "ClaudeCode".to_string(),
            external_id: session_id.clone(),
            title,
            preview,
            project_dir: cwd,
            space_name,
            git_branch,
            updated_at: epoch_to_iso(mtime),
            updated_epoch: mtime,
            message_count: msg_count,
            file_path: canon_path.to_string_lossy().into_owned(),
            can_native_resume: session_origin == SessionOrigin::CliAcp,
            native_resume_mode: NativeResumeMode::CliResume,
            resume_command: (session_origin == SessionOrigin::CliAcp)
                .then(|| format!("claude --resume {session_id}")),
            origin: Some(session_origin),
            transport: Some("claude-cli".to_string()),
        },
        messages,
    ))
}

impl ExternalSessionProvider for ClaudeCodeProvider {
    fn descriptor(&self) -> ProviderDescriptor {
        ProviderDescriptor {
            id: "claude-code",
            aliases: &["claude"],
            display_name: "Claude Code",
            icon_id: "ClaudeCode",
            data_roots: &[".claude/projects", ".claude"],
            capabilities: ProviderCapabilities {
                can_list: true,
                can_read: true,
                can_search: true,
                can_digest: true,
                can_native_resume: true,
                can_fork: true,
                native_resume_mode: NativeResumeMode::CliResume,
            },
        }
    }

    fn list_sessions(&self, home: &Path, limit: usize) -> Vec<FederatedSessionSummary> {
        let projects_root = home.join(".claude").join("projects");
        let allowed_roots = [projects_root.clone()];
        let mut files = Vec::new();
        collect_recent_jsonl(&projects_root, 3, &mut files);
        files.sort_by_key(|a| std::cmp::Reverse(a.0));
        let mut out = Vec::new();
        for (_, p) in files.into_iter().take(limit.saturating_mul(2)) {
            if let Some((s, _)) = parse_claude_file(&allowed_roots, &p, false) {
                out.push(s);
                if out.len() >= limit {
                    break;
                }
            }
        }
        out
    }

    fn read_session(
        &self,
        home: &Path,
        external_id: &str,
        file_path_hint: Option<&str>,
    ) -> Option<(FederatedSessionSummary, Vec<FederatedMessage>)> {
        let allowed_roots = [home.join(".claude").join("projects")];
        resolve_jsonl_session(
            &allowed_roots,
            3,
            external_id,
            file_path_hint,
            true,
            |p, load_messages| parse_claude_file(&allowed_roots, p, load_messages),
        )
    }

    fn native_resume_spec(&self, summary: &FederatedSessionSummary) -> Option<NativeResumeSpec> {
        if summary.origin == Some(SessionOrigin::AppIde) {
            return None;
        }
        Some(NativeResumeSpec {
            mode: NativeResumeMode::CliResume,
            command: format!("claude --resume {}", summary.external_id),
            protocol: "claude-cli:--resume".to_string(),
            bidirectional: true,
        })
    }

    fn capability_matrix(&self) -> Vec<OriginTransportCapability> {
        vec![
            OriginTransportCapability {
                origin: SessionOrigin::CliAcp,
                transport: Cow::Borrowed("claude-cli"),
                discover_read: SupportStatus::Supported,
                native_send_resume: SupportStatus::Supported,
                steer_while_running: SupportStatus::Supported,
                cancel: Cow::Borrowed("process_terminate"),
                stream_subscribe: SupportStatus::Unsupported,
                attachments_model_approval: Cow::Borrowed("partial_run_only"),
                error_code: None,
                reason: Cow::Borrowed(
                    "CLI sessions support --resume with persistence and next-step UUID input; external client live updates are not subscribed.",
                ),
            },
            OriginTransportCapability {
                origin: SessionOrigin::AppIde,
                transport: Cow::Borrowed("claude-cli"),
                discover_read: SupportStatus::SnapshotOnly,
                native_send_resume: SupportStatus::Blocked,
                steer_while_running: SupportStatus::Unsupported,
                cancel: Cow::Borrowed("unsupported"),
                stream_subscribe: SupportStatus::Unsupported,
                attachments_model_approval: Cow::Borrowed("unsupported"),
                error_code: Some(-32002),
                reason: Cow::Borrowed(
                    "App/IDE-origin conversations are not guaranteed enumerable or resumable over CLI/ACP (-32002).",
                ),
            },
        ]
    }
}

// ---------------------------------------------------------------------------
// 3. Antigravity Provider (`~/.gemini/antigravity/brain`)
// ---------------------------------------------------------------------------

struct AntigravityProvider;

fn parse_antigravity_file(
    allowed_roots: &[PathBuf],
    path: &Path,
    conv_id: &str,
    load_messages: bool,
) -> Option<(FederatedSessionSummary, Vec<FederatedMessage>)> {
    let (canon_path, raw) = read_bounded_jsonl_contained(allowed_roots, path, load_messages)?;
    let mtime = file_mtime_epoch(&canon_path);
    let mut title = String::new();
    let mut preview = String::new();
    let mut messages = Vec::new();
    let mut msg_count = 0usize;

    for (idx, line) in raw.lines().enumerate() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(v) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };
        let kind = v.get("type").and_then(Value::as_str).unwrap_or("");
        if kind == "USER_INPUT" {
            let content = v.get("content").and_then(Value::as_str).unwrap_or("");
            let stripped = extract_user_request_block(content);
            if is_boilerplate(&stripped) {
                continue;
            }
            let cleaned = sanitize_external_text(&stripped);
            msg_count += 1;
            if title.is_empty() {
                title = clean_title(&cleaned, 56);
            }
            preview = clean_title(&cleaned, 96);
            if load_messages {
                messages.push(FederatedMessage {
                    id: format!("agy-{idx}"),
                    role: "user".to_string(),
                    text: cleaned,
                    timestamp: v
                        .get("created_at")
                        .and_then(Value::as_str)
                        .map(ToString::to_string),
                    model: None,
                    attachments: Vec::new(),
                });
            }
        } else if kind == "PLANNER_RESPONSE" {
            let Some(content) = v.get("content").and_then(Value::as_str) else {
                continue;
            };
            let stripped = strip_system_reminders(content);
            if stripped.is_empty() {
                continue;
            }
            let reply = sanitize_external_text(&stripped);
            msg_count += 1;
            preview = clean_title(&reply, 96);
            if load_messages {
                messages.push(FederatedMessage {
                    id: format!("agy-{idx}"),
                    role: "assistant".to_string(),
                    text: reply,
                    timestamp: v
                        .get("created_at")
                        .and_then(Value::as_str)
                        .map(ToString::to_string),
                    model: v
                        .get("model")
                        .and_then(Value::as_str)
                        .map(ToString::to_string),
                    attachments: Vec::new(),
                });
            }
        }
    }
    if msg_count == 0 {
        return None;
    }
    if title.is_empty() {
        title = fallback_session_title("Antigravity", &preview, conv_id);
    }
    Some((
        FederatedSessionSummary {
            id: format!("ext:antigravity:{conv_id}"),
            source: "antigravity".to_string(),
            icon_id: "Antigravity".to_string(),
            external_id: conv_id.to_string(),
            title,
            preview,
            project_dir: None,
            space_name: None,
            git_branch: None,
            updated_at: epoch_to_iso(mtime),
            updated_epoch: mtime,
            message_count: msg_count,
            file_path: canon_path.to_string_lossy().into_owned(),
            can_native_resume: false,
            native_resume_mode: NativeResumeMode::ChildConversation,
            resume_command: Some(format!("conversation://{conv_id}")),
            origin: Some(SessionOrigin::AppIde),
            transport: Some("acp".to_string()),
        },
        messages,
    ))
}

impl ExternalSessionProvider for AntigravityProvider {
    fn descriptor(&self) -> ProviderDescriptor {
        ProviderDescriptor {
            id: "antigravity",
            aliases: &["agy", "反重力"],
            display_name: "Antigravity",
            icon_id: "Antigravity",
            data_roots: &[".gemini/antigravity/brain"],
            capabilities: ProviderCapabilities {
                can_list: true,
                can_read: true,
                can_search: true,
                can_digest: true,
                can_native_resume: false,
                can_fork: true,
                native_resume_mode: NativeResumeMode::ChildConversation,
            },
        }
    }

    fn capability_matrix(&self) -> Vec<OriginTransportCapability> {
        vec![
            OriginTransportCapability {
                origin: SessionOrigin::CliAcp,
                transport: Cow::Borrowed("acp"),
                discover_read: SupportStatus::SnapshotOnly,
                native_send_resume: SupportStatus::Unsupported,
                steer_while_running: SupportStatus::Unsupported,
                cancel: Cow::Borrowed("unsupported"),
                stream_subscribe: SupportStatus::Unsupported,
                attachments_model_approval: Cow::Borrowed("unsupported"),
                error_code: None,
                reason: Cow::Borrowed(
                    "CLI/ACP session resume is documented upstream but not yet wired in CueMesh runtime; explicit fork only.",
                ),
            },
            OriginTransportCapability {
                origin: SessionOrigin::AppIde,
                transport: Cow::Borrowed("acp"),
                discover_read: SupportStatus::SnapshotOnly,
                native_send_resume: SupportStatus::Blocked,
                steer_while_running: SupportStatus::Unsupported,
                cancel: Cow::Borrowed("unsupported"),
                stream_subscribe: SupportStatus::Unsupported,
                attachments_model_approval: Cow::Borrowed("unsupported"),
                error_code: Some(-32002),
                reason: Cow::Borrowed(
                    "App/IDE-origin conversations are not enumerated and load/resume/fork returns -32002 per official ACP session contract.",
                ),
            },
        ]
    }

    fn list_sessions(&self, home: &Path, limit: usize) -> Vec<FederatedSessionSummary> {
        let root = home.join(".gemini").join("antigravity").join("brain");
        let allowed_roots = [root.clone()];
        let Ok(entries) = fs::read_dir(&root) else {
            return Vec::new();
        };
        let mut files: Vec<(u64, String, PathBuf)> = Vec::new();
        for entry in entries.flatten() {
            let Ok(ft) = entry.file_type() else {
                continue;
            };
            if ft.is_symlink() || !ft.is_dir() {
                continue;
            }
            let id = entry.file_name().to_string_lossy().into_owned();
            if !is_safe_path_segment(&id) {
                continue;
            }
            let transcript = entry
                .path()
                .join(".system_generated")
                .join("logs")
                .join("transcript.jsonl");
            if transcript.is_file() {
                files.push((file_mtime_epoch(&transcript), id, transcript));
            }
        }
        files.sort_by_key(|a| std::cmp::Reverse(a.0));
        let mut out = Vec::new();
        for (_, id, p) in files.into_iter().take(limit.saturating_mul(2)) {
            if let Some((s, _)) = parse_antigravity_file(&allowed_roots, &p, &id, false) {
                out.push(s);
                if out.len() >= limit {
                    break;
                }
            }
        }
        out
    }

    fn read_session(
        &self,
        home: &Path,
        external_id: &str,
        file_path_hint: Option<&str>,
    ) -> Option<(FederatedSessionSummary, Vec<FederatedMessage>)> {
        if !is_safe_path_segment(external_id) {
            return None;
        }
        let brain_root = home.join(".gemini").join("antigravity").join("brain");
        let canon_brain = fs::canonicalize(&brain_root).ok()?;
        let expected = canon_brain
            .join(external_id)
            .join(".system_generated")
            .join("logs")
            .join("transcript.jsonl");
        let canon_expected = fs::canonicalize(&expected).ok()?;
        if canon_expected != expected || !canon_expected.starts_with(&canon_brain) {
            return None;
        }
        if let Some(hint) = file_path_hint.map(str::trim).filter(|s| !s.is_empty()) {
            let canon_hint = fs::canonicalize(hint).ok()?;
            if canon_hint != canon_expected {
                return None;
            }
        }
        parse_antigravity_file(&[canon_brain], &canon_expected, external_id, true)
    }
}

// ---------------------------------------------------------------------------
// 4 & 5. CodeBuddy & WorkBuddy Providers (`~/.codebuddy`, `~/.workbuddy`)
// ---------------------------------------------------------------------------

struct CodeBuddyProvider;
struct WorkBuddyProvider;

fn load_workbuddy_db_titles(home: &Path) -> HashMap<String, (String, Option<String>)> {
    let mut map = HashMap::new();
    let Some(canon_db) = canonical_contained_sqlite(&home.join(".workbuddy"), "workbuddy.db")
    else {
        return map;
    };
    let Some((conn, _tmp)) = external_import::open_sqlite_readonly(&canon_db) else {
        return map;
    };
    let Ok(mut stmt) = conn.prepare(
        "SELECT id, COALESCE(NULLIF(custom_title, ''), title), cwd \
         FROM sessions WHERE deleted_at IS NULL ORDER BY updated_at DESC LIMIT 600",
    ) else {
        return map;
    };
    let Ok(rows) = stmt.query_map([], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, Option<String>>(1)?,
            row.get::<_, Option<String>>(2)?,
        ))
    }) else {
        return map;
    };
    for r in rows.flatten() {
        if let Some(title) = r.1.filter(|t| !t.trim().is_empty()) {
            map.insert(
                r.0,
                (
                    sanitize_external_text(&title),
                    r.2.filter(|c| !c.trim().is_empty())
                        .map(|c| sanitize_external_text(&c)),
                ),
            );
        }
    }
    map
}

fn parse_buddy_jsonl(
    allowed_roots: &[PathBuf],
    path: &Path,
    source: &str,
    icon_id: &str,
    title_index: Option<&HashMap<String, (String, Option<String>)>>,
    load_messages: bool,
) -> Option<(FederatedSessionSummary, Vec<FederatedMessage>)> {
    let (canon_path, raw) = read_bounded_jsonl_contained(allowed_roots, path, load_messages)?;
    let mtime = file_mtime_epoch(&canon_path);
    let mut session_id = canon_path
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or(source)
        .to_string();
    let mut cwd: Option<String> = None;
    let mut title = String::new();
    let mut preview = String::new();
    let mut messages = Vec::new();
    let mut msg_count = 0usize;

    for (idx, line) in raw.lines().enumerate() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(v) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };
        let kind = v.get("type").and_then(Value::as_str).unwrap_or("");
        if kind == "session-meta" {
            if let Some(sid) = v
                .get("sessionId")
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())
            {
                session_id = sid.trim().to_string();
            }
        } else if kind == "file-history-snapshot" && cwd.is_none() {
            cwd = v
                .get("cwd")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(sanitize_external_text);
        } else if kind == "message" {
            let role = v.get("role").and_then(Value::as_str).unwrap_or("");
            if role != "user" && role != "assistant" {
                continue;
            }
            let Some(content_val) = v.get("content") else {
                continue;
            };
            let stripped = extract_text_from_content_val(content_val);
            if is_boilerplate(&stripped) {
                continue;
            }
            let text = sanitize_external_text(&stripped);
            msg_count += 1;
            if role == "user" && title.is_empty() {
                title = clean_title(&text, 56);
            }
            preview = clean_title(&text, 96);
            if load_messages {
                let ts = v.get("timestamp").and_then(|t| {
                    t.as_str()
                        .map(ToString::to_string)
                        .or_else(|| t.as_i64().map(|ms| epoch_to_iso((ms / 1000).max(0) as u64)))
                });
                messages.push(FederatedMessage {
                    id: format!("{source}-{idx}"),
                    role: role.to_string(),
                    text,
                    timestamp: ts,
                    model: None,
                    attachments: Vec::new(),
                });
            }
        }
    }
    if let Some(idx_map) = title_index {
        if let Some((db_title, db_cwd)) = idx_map.get(&session_id) {
            title = clean_title(&sanitize_external_text(db_title), 56);
            if cwd.is_none() {
                cwd = db_cwd.clone();
            }
        }
    }
    if msg_count == 0 {
        return None;
    }
    if title.is_empty() {
        title = fallback_session_title(source, &preview, &session_id);
    }
    let space_name = cwd.as_deref().map(folder_basename);
    Some((
        FederatedSessionSummary {
            id: format!("ext:{source}:{session_id}"),
            source: source.to_string(),
            icon_id: icon_id.to_string(),
            external_id: session_id,
            title,
            preview,
            project_dir: cwd,
            space_name,
            git_branch: None,
            updated_at: epoch_to_iso(mtime),
            updated_epoch: mtime,
            message_count: msg_count,
            file_path: canon_path.to_string_lossy().into_owned(),
            can_native_resume: false,
            native_resume_mode: NativeResumeMode::ForkOnly,
            resume_command: None,
            origin: Some(SessionOrigin::Unknown),
            transport: Some("local-snapshot".to_string()),
        },
        messages,
    ))
}

impl ExternalSessionProvider for CodeBuddyProvider {
    fn descriptor(&self) -> ProviderDescriptor {
        ProviderDescriptor {
            id: "codebuddy",
            aliases: &["codebuddy-code"],
            display_name: "CodeBuddy",
            icon_id: "CodeBuddy",
            data_roots: &[".codebuddy/projects", ".codebuddy"],
            capabilities: ProviderCapabilities {
                can_list: true,
                can_read: true,
                can_search: true,
                can_digest: true,
                can_native_resume: false,
                can_fork: true,
                native_resume_mode: NativeResumeMode::ForkOnly,
            },
        }
    }

    fn list_sessions(&self, home: &Path, limit: usize) -> Vec<FederatedSessionSummary> {
        let projects_root = home.join(".codebuddy").join("projects");
        let allowed_roots = [projects_root.clone()];
        let mut files = Vec::new();
        collect_recent_jsonl(&projects_root, 3, &mut files);
        files.sort_by_key(|a| std::cmp::Reverse(a.0));
        let mut out = Vec::new();
        for (_, p) in files.into_iter().take(limit.saturating_mul(3)) {
            if let Some((s, _)) =
                parse_buddy_jsonl(&allowed_roots, &p, "codebuddy", "CodeBuddy", None, false)
            {
                out.push(s);
                if out.len() >= limit {
                    break;
                }
            }
        }
        out
    }

    fn read_session(
        &self,
        home: &Path,
        external_id: &str,
        file_path_hint: Option<&str>,
    ) -> Option<(FederatedSessionSummary, Vec<FederatedMessage>)> {
        let allowed_roots = [home.join(".codebuddy").join("projects")];
        resolve_jsonl_session(
            &allowed_roots,
            3,
            external_id,
            file_path_hint,
            true,
            |p, load_messages| {
                parse_buddy_jsonl(
                    &allowed_roots,
                    p,
                    "codebuddy",
                    "CodeBuddy",
                    None,
                    load_messages,
                )
            },
        )
    }
}

impl ExternalSessionProvider for WorkBuddyProvider {
    fn descriptor(&self) -> ProviderDescriptor {
        ProviderDescriptor {
            id: "workbuddy",
            aliases: &["workbuddy-code"],
            display_name: "WorkBuddy",
            icon_id: "WorkBuddy",
            data_roots: &[".workbuddy/projects", ".workbuddy/workbuddy.db"],
            capabilities: ProviderCapabilities {
                can_list: true,
                can_read: true,
                can_search: true,
                can_digest: true,
                can_native_resume: false,
                can_fork: true,
                native_resume_mode: NativeResumeMode::ForkOnly,
            },
        }
    }

    fn list_sessions(&self, home: &Path, limit: usize) -> Vec<FederatedSessionSummary> {
        let projects_root = home.join(".workbuddy").join("projects");
        let allowed_roots = [projects_root.clone()];
        let index = load_workbuddy_db_titles(home);
        let mut files = Vec::new();
        collect_recent_jsonl(&projects_root, 3, &mut files);
        files.sort_by_key(|a| std::cmp::Reverse(a.0));
        let mut out = Vec::new();
        for (_, p) in files.into_iter().take(limit.saturating_mul(3)) {
            if let Some((s, _)) = parse_buddy_jsonl(
                &allowed_roots,
                &p,
                "workbuddy",
                "WorkBuddy",
                Some(&index),
                false,
            ) {
                out.push(s);
                if out.len() >= limit {
                    break;
                }
            }
        }
        out
    }

    fn read_session(
        &self,
        home: &Path,
        external_id: &str,
        file_path_hint: Option<&str>,
    ) -> Option<(FederatedSessionSummary, Vec<FederatedMessage>)> {
        let allowed_roots = [home.join(".workbuddy").join("projects")];
        let index = load_workbuddy_db_titles(home);
        resolve_jsonl_session(
            &allowed_roots,
            3,
            external_id,
            file_path_hint,
            true,
            |p, load_messages| {
                parse_buddy_jsonl(
                    &allowed_roots,
                    p,
                    "workbuddy",
                    "WorkBuddy",
                    Some(&index),
                    load_messages,
                )
            },
        )
    }
}

// ---------------------------------------------------------------------------
// 6. OpenMausBot Provider (`~/.openmausbot/registry.db`)
// ---------------------------------------------------------------------------

struct OpenMausBotProvider;

fn openmausbot_summary_from_row(
    db_path: &Path,
    mtime: u64,
    thread_id: String,
    owner_kind: Option<String>,
    record_str: &str,
) -> Option<FederatedSessionSummary> {
    let v = serde_json::from_str::<Value>(record_str).ok()?;
    let title = v
        .get("title")
        .and_then(Value::as_str)
        .map(|s| clean_title(&sanitize_external_text(s), 56))
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| format!("Bot Thread {}", short_id_prefix(&thread_id, 8)));
    let updated_epoch = v
        .get("updatedAt")
        .or_else(|| v.get("createdAt"))
        .and_then(Value::as_i64)
        .map(|ms| {
            if ms > 10_000_000_000 {
                (ms / 1000) as u64
            } else {
                ms.max(0) as u64
            }
        })
        .unwrap_or(mtime);
    let safe_owner_kind = owner_kind.map(|k| sanitize_external_text(&k));
    Some(FederatedSessionSummary {
        id: format!("ext:openmausbot:{thread_id}"),
        source: "openmausbot".to_string(),
        icon_id: "OpenClaw".to_string(),
        external_id: thread_id,
        title: title.clone(),
        preview: safe_owner_kind
            .map(|k| format!("{k} · {title}"))
            .unwrap_or(title),
        project_dir: None,
        space_name: None,
        git_branch: None,
        updated_at: epoch_to_iso(updated_epoch),
        updated_epoch,
        message_count: 1,
        file_path: db_path.to_string_lossy().into_owned(),
        can_native_resume: false,
        native_resume_mode: NativeResumeMode::ForkOnly,
        resume_command: None,
        origin: Some(SessionOrigin::Unknown),
        transport: Some("sqlite-readonly".to_string()),
    })
}

impl ExternalSessionProvider for OpenMausBotProvider {
    fn capability_matrix(&self) -> Vec<OriginTransportCapability> {
        vec![OriginTransportCapability {
            origin: SessionOrigin::Unknown,
            transport: Cow::Borrowed("sqlite-readonly"),
            discover_read: SupportStatus::SnapshotOnly,
            native_send_resume: SupportStatus::Unsupported,
            steer_while_running: SupportStatus::Unsupported,
            cancel: Cow::Borrowed("unsupported"),
            stream_subscribe: SupportStatus::Unsupported,
            attachments_model_approval: Cow::Borrowed("unsupported"),
            error_code: None,
            reason: Cow::Borrowed(
                "Read-only SQLite registry index only; no verified upstream native writeback transport.",
            ),
        }]
    }

    fn descriptor(&self) -> ProviderDescriptor {
        ProviderDescriptor {
            id: "openmausbot",
            aliases: &["mausbot"],
            display_name: "OpenMausBot",
            icon_id: "OpenClaw",
            data_roots: &[".openmausbot/registry.db", ".openmausbot"],
            capabilities: ProviderCapabilities {
                can_list: true,
                can_read: true,
                can_search: true,
                can_digest: true,
                can_native_resume: false,
                can_fork: true,
                native_resume_mode: NativeResumeMode::ForkOnly,
            },
        }
    }

    fn list_sessions(&self, home: &Path, limit: usize) -> Vec<FederatedSessionSummary> {
        let Some(canon_db) = canonical_contained_sqlite(&home.join(".openmausbot"), "registry.db")
        else {
            return Vec::new();
        };
        let Some((conn, _tmp)) = external_import::open_sqlite_readonly(&canon_db) else {
            return Vec::new();
        };
        let mtime = file_mtime_epoch(&canon_db);
        let Ok(mut stmt) = conn.prepare(
            "SELECT thread_id, owner_kind, owner_id, record FROM threads ORDER BY rowid DESC LIMIT ?1",
        ) else {
            return Vec::new();
        };
        let Ok(rows) = stmt.query_map([limit as i64], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, Option<String>>(1)?,
                row.get::<_, Option<String>>(2)?,
                row.get::<_, String>(3)?,
            ))
        }) else {
            return Vec::new();
        };
        let mut out = Vec::new();
        for (thread_id, owner_kind, _owner_id, record_str) in rows.flatten() {
            if let Some(summary) =
                openmausbot_summary_from_row(&canon_db, mtime, thread_id, owner_kind, &record_str)
            {
                out.push(summary);
            }
        }
        out
    }

    fn read_session(
        &self,
        home: &Path,
        external_id: &str,
        file_path_hint: Option<&str>,
    ) -> Option<(FederatedSessionSummary, Vec<FederatedMessage>)> {
        if external_id.is_empty()
            || external_id.len() > 256
            || external_id.trim() != external_id
            || external_id.chars().any(char::is_control)
        {
            return None;
        }
        let canon_db = canonical_contained_sqlite(&home.join(".openmausbot"), "registry.db")?;
        if let Some(hint) = file_path_hint.map(str::trim).filter(|s| !s.is_empty()) {
            let canon_hint = fs::canonicalize(hint).ok()?;
            if canon_hint != canon_db {
                return None;
            }
        }
        let (conn, _tmp) = external_import::open_sqlite_readonly(&canon_db)?;
        let mtime = file_mtime_epoch(&canon_db);
        let mut stmt = conn
            .prepare(
                "SELECT thread_id, owner_kind, owner_id, record FROM threads WHERE thread_id = ?1 LIMIT 1",
            )
            .ok()?;
        let row = stmt
            .query_row([external_id], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, Option<String>>(1)?,
                    row.get::<_, Option<String>>(2)?,
                    row.get::<_, String>(3)?,
                ))
            })
            .ok()?;
        let summary = openmausbot_summary_from_row(&canon_db, mtime, row.0, row.1, &row.3)?;
        let msgs = vec![FederatedMessage {
            id: format!("openmausbot-meta-{external_id}"),
            role: "assistant".to_string(),
            text: format!(
                "OpenMausBot 线程：**{}**\n\n（只读索引自本地 `registry.db`，可直接分叉到 CueMesh 继续或通过 Bot API 协作。）",
                summary.title
            ),
            timestamp: Some(summary.updated_at.clone()),
            model: Some("openmausbot".to_string()),
            attachments: Vec::new(),
        }];
        Some((summary, msgs))
    }
}

// ---------------------------------------------------------------------------
// 7 & 8. Grok Bot (`~/.grokbot`) & DeepSeek Harness (`~/.dsh/sessions`)
// ---------------------------------------------------------------------------

struct GrokBotProvider;
struct DshProvider;

#[allow(clippy::too_many_arguments)]
fn parse_generic_jsonl(
    allowed_roots: &[PathBuf],
    path: &Path,
    source: &str,
    icon_id: &str,
    can_native_resume: bool,
    resume_mode: NativeResumeMode,
    resume_prefix: Option<&str>,
    load_messages: bool,
) -> Option<(FederatedSessionSummary, Vec<FederatedMessage>)> {
    let (canon_path, raw) = read_bounded_jsonl_contained(allowed_roots, path, load_messages)?;
    let mtime = file_mtime_epoch(&canon_path);
    let session_id = canon_path
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or(source)
        .to_string();
    let mut title = String::new();
    let mut preview = String::new();
    let mut messages = Vec::new();
    let mut msg_count = 0usize;

    for (idx, line) in raw.lines().enumerate() {
        let Ok(v) = serde_json::from_str::<Value>(line.trim()) else {
            continue;
        };
        let role = v
            .get("role")
            .or_else(|| v.pointer("/message/role"))
            .and_then(Value::as_str)
            .unwrap_or("");
        if role != "user" && role != "assistant" {
            continue;
        }
        let Some(content_val) = v.get("content").or_else(|| v.pointer("/message/content")) else {
            continue;
        };
        let stripped = extract_text_from_content_val(content_val);
        if is_boilerplate(&stripped) {
            continue;
        }
        let text = sanitize_external_text(&stripped);
        msg_count += 1;
        if role == "user" && title.is_empty() {
            title = clean_title(&text, 56);
        }
        preview = clean_title(&text, 96);
        if load_messages {
            messages.push(FederatedMessage {
                id: format!("{source}-{idx}"),
                role: role.to_string(),
                text,
                timestamp: v
                    .get("timestamp")
                    .and_then(Value::as_str)
                    .map(ToString::to_string),
                model: None,
                attachments: Vec::new(),
            });
        }
    }
    if msg_count == 0 {
        return None;
    }
    if title.is_empty() {
        title = fallback_session_title(source, &preview, &session_id);
    }
    Some((
        FederatedSessionSummary {
            id: format!("ext:{source}:{session_id}"),
            source: source.to_string(),
            icon_id: icon_id.to_string(),
            external_id: session_id.clone(),
            title,
            preview,
            project_dir: None,
            space_name: None,
            git_branch: None,
            updated_at: epoch_to_iso(mtime),
            updated_epoch: mtime,
            message_count: msg_count,
            file_path: canon_path.to_string_lossy().into_owned(),
            can_native_resume,
            native_resume_mode: resume_mode,
            resume_command: resume_prefix.map(|p| format!("{p} {session_id}")),
            origin: Some(SessionOrigin::Unknown),
            transport: Some("local-snapshot".to_string()),
        },
        messages,
    ))
}

impl ExternalSessionProvider for GrokBotProvider {
    fn descriptor(&self) -> ProviderDescriptor {
        ProviderDescriptor {
            id: "grok-bot",
            aliases: &["grok", "grokbot"],
            display_name: "Grok Bot",
            icon_id: "GrokBot",
            data_roots: &[".grokbot", ".grok"],
            capabilities: ProviderCapabilities {
                can_list: true,
                can_read: true,
                can_search: true,
                can_digest: true,
                can_native_resume: false,
                can_fork: true,
                native_resume_mode: NativeResumeMode::ForkOnly,
            },
        }
    }

    fn list_sessions(&self, home: &Path, limit: usize) -> Vec<FederatedSessionSummary> {
        let allowed_roots = [home.join(".grokbot"), home.join(".grok")];
        let mut files = Vec::new();
        for root in &allowed_roots {
            collect_recent_jsonl(root, 3, &mut files);
        }
        files.sort_by_key(|a| std::cmp::Reverse(a.0));
        let mut out = Vec::new();
        for (_, p) in files.into_iter().take(limit.saturating_mul(2)) {
            if let Some((s, _)) = parse_generic_jsonl(
                &allowed_roots,
                &p,
                "grok-bot",
                "GrokBot",
                false,
                NativeResumeMode::ForkOnly,
                None,
                false,
            ) {
                out.push(s);
                if out.len() >= limit {
                    break;
                }
            }
        }
        out
    }

    fn read_session(
        &self,
        home: &Path,
        external_id: &str,
        file_path_hint: Option<&str>,
    ) -> Option<(FederatedSessionSummary, Vec<FederatedMessage>)> {
        let allowed_roots = [home.join(".grokbot"), home.join(".grok")];
        resolve_jsonl_session(
            &allowed_roots,
            3,
            external_id,
            file_path_hint,
            false,
            |p, load_messages| {
                parse_generic_jsonl(
                    &allowed_roots,
                    p,
                    "grok-bot",
                    "GrokBot",
                    false,
                    NativeResumeMode::ForkOnly,
                    None,
                    load_messages,
                )
            },
        )
    }
}

impl ExternalSessionProvider for DshProvider {
    fn descriptor(&self) -> ProviderDescriptor {
        ProviderDescriptor {
            id: "dsh",
            aliases: &["deepseek-harness"],
            display_name: "DeepSeek Harness",
            icon_id: "DeepSeek",
            data_roots: &[".dsh/sessions", ".dsh"],
            capabilities: ProviderCapabilities {
                can_list: true,
                can_read: true,
                can_search: true,
                can_digest: true,
                can_native_resume: false,
                can_fork: true,
                native_resume_mode: NativeResumeMode::ForkOnly,
            },
        }
    }

    fn list_sessions(&self, home: &Path, limit: usize) -> Vec<FederatedSessionSummary> {
        let sessions_root = home.join(".dsh").join("sessions");
        let allowed_roots = [sessions_root.clone()];
        let mut files = Vec::new();
        collect_recent_jsonl(&sessions_root, 4, &mut files);
        files.sort_by_key(|a| std::cmp::Reverse(a.0));
        let mut out = Vec::new();
        for (_, p) in files.into_iter().take(limit.saturating_mul(2)) {
            if let Some((s, _)) = parse_generic_jsonl(
                &allowed_roots,
                &p,
                "dsh",
                "DeepSeek",
                false,
                NativeResumeMode::ForkOnly,
                None,
                false,
            ) {
                out.push(s);
                if out.len() >= limit {
                    break;
                }
            }
        }
        out
    }

    fn read_session(
        &self,
        home: &Path,
        external_id: &str,
        file_path_hint: Option<&str>,
    ) -> Option<(FederatedSessionSummary, Vec<FederatedMessage>)> {
        let allowed_roots = [home.join(".dsh").join("sessions")];
        resolve_jsonl_session(
            &allowed_roots,
            4,
            external_id,
            file_path_hint,
            false,
            |p, load_messages| {
                parse_generic_jsonl(
                    &allowed_roots,
                    p,
                    "dsh",
                    "DeepSeek",
                    false,
                    NativeResumeMode::ForkOnly,
                    None,
                    load_messages,
                )
            },
        )
    }
}

// ---------------------------------------------------------------------------
// Unified Query Helpers (Shared by HTTP API + Built-in Agent MCP Tools)
// ---------------------------------------------------------------------------

pub(crate) fn list_providers_payload() -> Value {
    let reg = ExternalProviderRegistry::default_registry();
    let home = user_home_dir();
    let providers: Vec<Value> = reg
        .all()
        .iter()
        .map(|p| {
            let d = p.descriptor();
            let available = home.as_deref().is_some_and(|h| p.is_available(h));
            json!({
                "id": d.id,
                "aliases": d.aliases,
                "display_name": d.display_name,
                "icon_id": d.icon_id,
                "data_roots": d.data_roots,
                "available": available,
                "capabilities": d.capabilities,
                "capability_matrix": p.capability_matrix(),
            })
        })
        .collect();
    json!({
        "contract_version": "cuemesh.external-sessions.v1",
        "providers": providers,
    })
}

pub(crate) fn query_sessions_payload_in_home(
    home: &Path,
    source_filter: Option<&str>,
    query: Option<&str>,
    space_filter: Option<&str>,
    limit: usize,
) -> Value {
    let reg = ExternalProviderRegistry::default_registry();
    let max_items = limit.clamp(1, 80);
    let q_low = query
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty());
    let space_low = space_filter
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty());

    let selected_providers: Vec<Arc<dyn ExternalSessionProvider>> = match source_filter
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"))
    {
        Some(src) => reg.resolve(src).into_iter().collect(),
        None => reg.all().to_vec(),
    };
    let has_filter = q_low.is_some() || space_low.is_some();
    // Apply keyword and workspace filters BEFORE truncating to `max_items` by
    // scanning a bounded wider window per provider whenever filters are active.
    let per_source = if has_filter {
        MAX_SEARCH_SCAN_PER_PROVIDER
    } else {
        max_items
    };

    let mut sessions = Vec::new();
    let mut scan_capped = false;
    for p in selected_providers {
        if !p.is_available(home) {
            continue;
        }
        let listed = p.list_sessions(home, per_source);
        if listed.len() >= per_source {
            scan_capped = true;
        }
        sessions.extend(listed);
    }

    if let Some(ref q) = q_low {
        sessions.retain(|s| {
            s.title.to_ascii_lowercase().contains(q)
                || s.preview.to_ascii_lowercase().contains(q)
                || s.space_name
                    .as_deref()
                    .unwrap_or_default()
                    .to_ascii_lowercase()
                    .contains(q)
                || s.source.to_ascii_lowercase().contains(q)
        });
    }
    if let Some(ref sp) = space_low {
        sessions.retain(|s| {
            s.space_name
                .as_deref()
                .unwrap_or_default()
                .to_ascii_lowercase()
                .contains(sp)
        });
    }

    sessions.sort_by_key(|a| std::cmp::Reverse(a.updated_epoch));
    let truncated = sessions.len() > max_items || scan_capped;
    sessions.truncate(max_items);

    let mut counts: HashMap<String, usize> = HashMap::new();
    for s in &sessions {
        *counts.entry(s.source.clone()).or_insert(0) += 1;
    }

    json!({
        "generated_at": now(),
        "sessions": sessions,
        "counts": counts,
        "truncated": truncated,
        "scanned_per_provider": per_source,
    })
}

pub(crate) fn query_sessions_payload(
    source_filter: Option<&str>,
    query: Option<&str>,
    space_filter: Option<&str>,
    limit: usize,
) -> Value {
    let Some(home) = user_home_dir() else {
        return json!({
            "sessions": [],
            "counts": {},
            "truncated": false,
            "generated_at": now(),
        });
    };
    query_sessions_payload_in_home(&home, source_filter, query, space_filter, limit)
}

pub(crate) fn read_session_payload(
    source: &str,
    external_id: &str,
    file_path_hint: Option<&str>,
    mode: &str,
    max_chars: usize,
) -> Result<Value, String> {
    read_session_payload_in_scope(
        source,
        external_id,
        file_path_hint,
        mode,
        max_chars,
        accounts::DEFAULT_ACCOUNT_ID,
    )
}

#[derive(Debug)]
enum ExternalSessionReadError {
    NotVisible {
        message: String,
        assessment: Box<DeliveryAssessment>,
    },
    Message(String),
}

impl From<ExternalSessionReadError> for String {
    fn from(err: ExternalSessionReadError) -> Self {
        match err {
            ExternalSessionReadError::NotVisible { message, .. } => message,
            ExternalSessionReadError::Message(message) => message,
        }
    }
}

pub(super) enum ExternalHttpError {
    Server(ServerError),
    NotVisible {
        message: String,
        assessment: Box<DeliveryAssessment>,
    },
}

impl From<ServerError> for ExternalHttpError {
    fn from(err: ServerError) -> Self {
        Self::Server(err)
    }
}

impl From<cuemesh_persist::PersistError> for ExternalHttpError {
    fn from(err: cuemesh_persist::PersistError) -> Self {
        Self::Server(err.into())
    }
}

impl From<ExternalSessionReadError> for ExternalHttpError {
    fn from(err: ExternalSessionReadError) -> Self {
        match err {
            ExternalSessionReadError::NotVisible {
                message,
                assessment,
            } => Self::NotVisible {
                message,
                assessment,
            },
            ExternalSessionReadError::Message(message) => {
                Self::Server(ServerError::InvalidRequest(message))
            }
        }
    }
}

impl From<ExternalHttpError> for ServerError {
    fn from(err: ExternalHttpError) -> Self {
        match err {
            ExternalHttpError::Server(server_err) => server_err,
            ExternalHttpError::NotVisible { message, .. } => ServerError::InvalidRequest(message),
        }
    }
}

impl axum::response::IntoResponse for ExternalHttpError {
    fn into_response(self) -> axum::response::Response {
        match self {
            Self::Server(err) => err.into_response(),
            Self::NotVisible {
                message,
                assessment,
            } => (
                StatusCode::BAD_REQUEST,
                Json(json!({
                    "error": message,
                    "delivery_assessment": assessment,
                })),
            )
                .into_response(),
        }
    }
}

pub(crate) fn read_session_payload_in_scope(
    source: &str,
    external_id: &str,
    file_path_hint: Option<&str>,
    mode: &str,
    max_chars: usize,
    account_scope: &str,
) -> Result<Value, String> {
    read_session_payload_in_scope_typed(
        source,
        external_id,
        file_path_hint,
        mode,
        max_chars,
        account_scope,
    )
    .map_err(String::from)
}

fn read_session_payload_in_scope_typed(
    source: &str,
    external_id: &str,
    file_path_hint: Option<&str>,
    mode: &str,
    max_chars: usize,
    account_scope: &str,
) -> Result<Value, ExternalSessionReadError> {
    let reg = ExternalProviderRegistry::default_registry();
    let provider = reg.resolve(source).ok_or_else(|| {
        ExternalSessionReadError::Message(format!("unknown external session provider: {source}"))
    })?;
    let home = user_home_dir().ok_or_else(|| {
        ExternalSessionReadError::Message("unable to resolve home directory".to_string())
    })?;
    let (summary, mut messages) = provider
        .read_session(&home, external_id, file_path_hint)
        .ok_or_else(|| {
            let miss = reg.assess_session_not_visible(source, external_id, account_scope);
            let message = format!(
                "session_not_visible: external session {}/{} not found in account scope '{}' (exact native ID required; title lookup is disabled)",
                miss.provider, miss.native_thread_id, miss.account_scope
            );
            ExternalSessionReadError::NotVisible {
                message,
                assessment: Box::new(miss),
            }
        })?;
    let resume_spec = provider.native_resume_spec(&summary);
    let delivery_assessment = reg.assess_delivery(source, &summary, None, account_scope);

    match mode {
        "digest" => {
            let digest = provider.build_digest(&summary, &messages, max_chars);
            Ok(json!({
                "mode": "digest",
                "account_scope": account_scope,
                "session": summary,
                "digest": digest,
                "resume_spec": resume_spec,
                "delivery_assessment": delivery_assessment,
            }))
        }
        "recent" => {
            if messages.len() > 20 {
                messages = messages.split_off(messages.len() - 20);
            }
            Ok(json!({
                "mode": "recent",
                "account_scope": account_scope,
                "session": summary,
                "messages": messages,
                "resume_spec": resume_spec,
                "delivery_assessment": delivery_assessment,
            }))
        }
        _ => {
            if messages.len() > 80 {
                messages = messages.split_off(messages.len() - 80);
            }
            Ok(json!({
                "mode": "full",
                "account_scope": account_scope,
                "session": summary,
                "messages": messages,
                "resume_spec": resume_spec,
                "delivery_assessment": delivery_assessment,
            }))
        }
    }
}

// ---------------------------------------------------------------------------
// Axum HTTP Route Handlers
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize, Default)]
pub(super) struct ListSessionsQuery {
    pub source: Option<String>,
    pub q: Option<String>,
    pub space: Option<String>,
    pub limit: Option<usize>,
}

#[derive(Debug, Deserialize, Default)]
pub(super) struct ReadSessionQuery {
    pub file_path: Option<String>,
    pub mode: Option<String>,
    pub max_chars: Option<usize>,
}

#[derive(Debug, Deserialize, Default)]
pub(super) struct DigestRequest {
    pub file_path: Option<String>,
    pub max_chars: Option<usize>,
}

#[derive(Debug, Deserialize)]
pub(super) struct ContinueRequest {
    pub prompt: String,
    #[serde(default)]
    pub target_backend: Option<String>,
    #[serde(default)]
    pub mode: Option<String>,
    #[serde(default)]
    pub transport: Option<String>,
    #[serde(default)]
    pub file_path: Option<String>,
    #[serde(default)]
    pub agent_id: Option<String>,
    #[serde(default)]
    pub plan_only: bool,
}

fn require_owner_account(state: &AppState) -> Result<(), ServerError> {
    if state.isolation.is_some() || state.account_id != accounts::DEFAULT_ACCOUNT_ID {
        return Err(ServerError::Forbidden);
    }
    Ok(())
}

fn normalize_backend_name(raw: &str) -> String {
    let norm = raw.trim().to_ascii_lowercase();
    if let Some(provider) = ExternalProviderRegistry::default_registry().resolve(&norm) {
        return provider.descriptor().id.to_string();
    }
    norm
}

pub(super) fn detect_agent_backend(agent: &cuemesh_manifest::AgentManifest) -> Option<String> {
    if model_api::is_model_api_agent(agent) {
        return Some("model-api".to_string());
    }
    let ep = agent.entrypoints.get("acp")?;
    if codex_app_server::matches(ep) {
        return Some("codex".to_string());
    }
    if is_claude_cli(ep) {
        return Some("claude-code".to_string());
    }
    if openmausbot::matches(ep) {
        return Some("openmausbot".to_string());
    }
    if let Some(proto) = ep.extra.get("protocol").and_then(Value::as_str) {
        let norm = normalize_backend_name(proto);
        if !norm.is_empty() && norm != "codex" {
            return Some(norm);
        }
    }
    Some("acp".to_string())
}

fn agent_chat_available(
    state: &AppState,
    directory: &Directory,
    discovery: Option<&runtime_discovery::LocalDiscovery>,
    agent: &cuemesh_manifest::AgentManifest,
) -> bool {
    if model_api::is_model_api_agent(agent) {
        return model_api::is_available(directory.team(), agent, &state.scope);
    }
    if let Some(ep) = agent.entrypoints.get("acp") {
        return entrypoint_availability(state, directory, discovery, agent, "acp", ep).available;
    }
    false
}

fn resolve_executable_agent(
    state: &AppState,
    directory: &Directory,
    discovery: Option<&runtime_discovery::LocalDiscovery>,
    canonical_source: &str,
    requested_agent_id: Option<&str>,
    requested_backend: Option<&str>,
) -> Result<(String, String), ServerError> {
    let wanted_agent = requested_agent_id.map(str::trim).filter(|s| !s.is_empty());
    let wanted_backend = requested_backend
        .map(normalize_backend_name)
        .filter(|s| !s.is_empty());

    if let Some(agent_id) = wanted_agent {
        let agent = directory.agent(agent_id)?;
        let actual_backend = detect_agent_backend(agent).ok_or_else(|| {
            ServerError::InvalidRequest(format!(
                "agent '{agent_id}' is not an executable chat agent"
            ))
        })?;
        if let Some(ref wanted) = wanted_backend {
            if wanted != &actual_backend {
                return Err(ServerError::InvalidRequest(format!(
                    "target_backend '{wanted}' conflicts with agent '{agent_id}' backend '{actual_backend}'"
                )));
            }
        }
        if !agent_chat_available(state, directory, discovery, agent) {
            return Err(ServerError::InvalidRequest(format!(
                "agent '{agent_id}' runtime is not currently available"
            )));
        }
        return Ok((agent.id.clone(), actual_backend));
    }

    let executable: Vec<(String, String, bool)> = directory
        .team()
        .agents
        .iter()
        .filter_map(|a| {
            detect_agent_backend(a).map(|backend| {
                let avail = agent_chat_available(state, directory, discovery, a);
                (a.id.clone(), backend, avail)
            })
        })
        .collect();

    if let Some(wanted) = wanted_backend {
        let matching: Vec<_> = executable
            .into_iter()
            .filter(|(_, backend, _)| backend == &wanted)
            .collect();
        if matching.is_empty() {
            return Err(ServerError::InvalidRequest(format!(
                "no executable chat agent configured for target_backend '{wanted}'"
            )));
        }
        return matching
            .into_iter()
            .find(|(_, _, avail)| *avail)
            .map(|(id, backend, _)| (id, backend))
            .ok_or_else(|| {
                ServerError::InvalidRequest(format!(
                    "configured agent(s) for target_backend '{wanted}' are not currently available"
                ))
            });
    }

    // Automatic selection: consider only currently available executable runtimes,
    // preferring the matching backend when available and falling back cleanly otherwise.
    let available: Vec<(String, String)> = executable
        .into_iter()
        .filter(|(_, _, avail)| *avail)
        .map(|(id, backend, _)| (id, backend))
        .collect();

    if let Some(matched) = available
        .iter()
        .find(|(_, backend)| backend == canonical_source)
        .cloned()
    {
        return Ok(matched);
    }

    available.into_iter().next().ok_or_else(|| {
        ServerError::InvalidRequest("no available executable chat agent configured".into())
    })
}

fn continuation_idem_setting_key(key: &str) -> String {
    format!("external_continue_idem:{key}")
}

async fn hide_orphaned_session(state: &AppState, session_id: &str) {
    if let Ok((revision, current_map)) = load_session_threads_meta(state).await {
        let mut entry = current_map
            .get(session_id)
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default();
        entry.insert("deleted".into(), json!(true));
        entry.insert("is_default_inbox".into(), json!(false));
        let mut patch = serde_json::Map::new();
        patch.insert(session_id.to_string(), Value::Object(entry));
        let _ = state
            .store
            .merge_settings(SESSION_THREADS_SETTINGS_KEY, revision, Value::Object(patch))
            .await;
    }
}

pub(super) async fn providers_handler(
    accounts::ScopedState(state): accounts::ScopedState,
) -> Result<Json<Value>, ServerError> {
    require_owner_account(&state)?;
    let payload = tokio::task::spawn_blocking(list_providers_payload)
        .await
        .map_err(|e| ServerError::InvalidRequest(format!("external providers join error: {e}")))?;
    Ok(Json(payload))
}

pub(super) async fn list_handler(
    accounts::ScopedState(state): accounts::ScopedState,
    Query(q): Query<ListSessionsQuery>,
) -> Result<Json<Value>, ServerError> {
    require_owner_account(&state)?;
    let payload = tokio::task::spawn_blocking(move || {
        query_sessions_payload(
            q.source.as_deref(),
            q.q.as_deref(),
            q.space.as_deref(),
            q.limit.unwrap_or(32),
        )
    })
    .await
    .map_err(|e| ServerError::InvalidRequest(format!("external sessions list join error: {e}")))?;
    Ok(Json(payload))
}

pub(super) async fn read_handler(
    accounts::ScopedState(state): accounts::ScopedState,
    AxumPath((source, external_id)): AxumPath<(String, String)>,
    Query(q): Query<ReadSessionQuery>,
) -> Result<Json<Value>, ExternalHttpError> {
    require_owner_account(&state)?;
    let mode = q.mode.unwrap_or_else(|| "full".to_string());
    let max_chars = q.max_chars.unwrap_or(DEFAULT_DIGEST_MAX_CHARS);
    let account_scope = state.account_id.clone();
    let payload = tokio::task::spawn_blocking(move || {
        read_session_payload_in_scope_typed(
            &source,
            &external_id,
            q.file_path.as_deref(),
            &mode,
            max_chars,
            &account_scope,
        )
    })
    .await
    .map_err(|e| ServerError::InvalidRequest(format!("external session join error: {e}")))??;
    Ok(Json(payload))
}

pub(super) async fn digest_handler(
    accounts::ScopedState(state): accounts::ScopedState,
    AxumPath((source, external_id)): AxumPath<(String, String)>,
    Json(body): Json<DigestRequest>,
) -> Result<Json<Value>, ExternalHttpError> {
    require_owner_account(&state)?;
    let max_chars = body.max_chars.unwrap_or(DEFAULT_DIGEST_MAX_CHARS);
    let account_scope = state.account_id.clone();
    let payload = tokio::task::spawn_blocking(move || {
        read_session_payload_in_scope_typed(
            &source,
            &external_id,
            body.file_path.as_deref(),
            "digest",
            max_chars,
            &account_scope,
        )
    })
    .await
    .map_err(|e| ServerError::InvalidRequest(format!("digest join error: {e}")))??;
    Ok(Json(payload))
}

#[cfg(test)]
async fn continue_session_in_home(
    state: &AppState,
    headers: &HeaderMap,
    home: PathBuf,
    source: &str,
    external_id: &str,
    req: ContinueRequest,
) -> Result<(StatusCode, Json<Value>), ServerError> {
    continue_session_in_home_typed(state, headers, home, source, external_id, req)
        .await
        .map_err(Into::into)
}

async fn continue_session_in_home_typed(
    state: &AppState,
    headers: &HeaderMap,
    home: PathBuf,
    source: &str,
    external_id: &str,
    req: ContinueRequest,
) -> Result<(StatusCode, Json<Value>), ExternalHttpError> {
    require_owner_account(state)?;
    conversations::validate_prompt(&req.prompt)?;
    let requested_mode = req
        .mode
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_ascii_lowercase);
    if let Some(ref mode) = requested_mode {
        if !matches!(mode.as_str(), "auto" | "resume" | "fork") {
            return Err(ServerError::InvalidRequest(
                "mode must be one of auto, resume, or fork".into(),
            )
            .into());
        }
    }
    let idempotency_key = conversations::request_key(headers)?.map(str::to_owned);

    let reg = ExternalProviderRegistry::default_registry();
    let canonical_source = reg
        .resolve(source)
        .ok_or_else(|| ServerError::InvalidRequest(format!("unknown external provider: {source}")))?
        .descriptor()
        .id
        .to_string();

    // Resolve the executable agent, its availability, and its real backend BEFORE planning.
    let directory = custom_agents::directory(state).await?;
    let discovery = local_runtime_discovery(state, false).await;
    let (agent_id, actual_backend) = resolve_executable_agent(
        state,
        &directory,
        discovery.as_ref(),
        &canonical_source,
        req.agent_id.as_deref(),
        req.target_backend.as_deref(),
    )?;

    let src_clone = canonical_source.clone();
    let ext_clone = external_id.to_string();
    let hint_clone = req.file_path.clone();
    let backend_clone = actual_backend.clone();
    let mode_clone = requested_mode.clone();
    let transport_clone = req.transport.clone();
    let account_scope_clone = state.account_id.clone();

    let (summary, digest, plan, delivery_assessment) = tokio::task::spawn_blocking(move || {
        let reg = ExternalProviderRegistry::default_registry();
        let provider = reg
            .resolve(&src_clone)
            .ok_or_else(|| ExternalSessionReadError::Message(format!("unknown external provider: {src_clone}")))?;
        let (summary, messages) = provider
            .read_session(&home, &ext_clone, hint_clone.as_deref())
            .ok_or_else(|| {
                let miss =
                    reg.assess_session_not_visible(&src_clone, &ext_clone, &account_scope_clone);
                let message = format!(
                    "session_not_visible: external session {}/{} not found in account scope '{}' (exact native ID required; title lookup is disabled)",
                    miss.provider, miss.native_thread_id, miss.account_scope
                );
                ExternalSessionReadError::NotVisible {
                    message,
                    assessment: Box::new(miss),
                }
            })?;
        let digest = provider.build_digest(&summary, &messages, DEFAULT_DIGEST_MAX_CHARS);
        let plan = reg
            .resolve_continue_plan_checked_for_transport(
                &src_clone,
                &backend_clone,
                mode_clone.as_deref(),
                transport_clone.as_deref(),
                &summary,
            )
            .map_err(ExternalSessionReadError::Message)?;
        let delivery_assessment = reg.assess_delivery(
            &src_clone,
            &summary,
            transport_clone.as_deref(),
            &account_scope_clone,
        );
        Ok::<_, ExternalSessionReadError>((summary, digest, plan, delivery_assessment))
    })
    .await
    .map_err(|e| ServerError::InvalidRequest(format!("continue join error: {e}")))??;

    let mut context_payload = match plan.mode {
        ContinueMode::Resume => json!({
            "kind": "runtime",
            "app": summary.source,
            "external_resume": {
                "source": summary.source,
                "external_id": summary.external_id,
                "bidirectional": plan.bidirectional,
                "protocol": plan.resume_spec.as_ref().map(|r| r.protocol.as_str()).unwrap_or("native"),
                "project_dir": summary.project_dir,
            }
        }),
        ContinueMode::Fork => json!({
            "kind": "runtime",
            "app": "cuemesh",
            "forked_from": {
                "source": summary.source,
                "icon_id": summary.icon_id,
                "external_id": summary.external_id,
                "title": summary.title,
                "project_dir": summary.project_dir,
                "git_branch": summary.git_branch,
            }
        }),
    };

    let composed_prompt = match plan.mode {
        ContinueMode::Resume => req.prompt.clone(),
        ContinueMode::Fork => format!("{}\n\n{}", digest.prompt_context, req.prompt),
    };
    conversations::validate_prompt(&composed_prompt)?;
    conversations::validate_context(Some(&context_payload))?;

    if req.plan_only {
        return Ok((
            StatusCode::OK,
            Json(json!({
                "executed": false,
                "planned_only": true,
                "plan": plan,
                "delivery_assessment": delivery_assessment,
                "account_scope": state.account_id,
                "agent_id": agent_id,
                "session": summary,
                "digest": digest,
                "composed_prompt": composed_prompt,
                "run_context": context_payload,
            })),
        ));
    }

    // Deduplicate continuation retries by Idempotency-Key BEFORE creating a new session.
    let idem_lock = if let Some(ref key) = idempotency_key {
        let mut locks = state.identity_locks.lock().await;
        Some(
            locks
                .entry(format!("ext_continue:{key}"))
                .or_insert_with(|| Arc::new(Mutex::new(())))
                .clone(),
        )
    } else {
        None
    };
    let _idem_guard = match idem_lock {
        Some(ref lock) => Some(lock.lock().await),
        None => None,
    };

    let continuation_idem = idempotency_key.as_ref().map(|key| {
        let fp = conversations::digest(&json!({
            "source": canonical_source,
            "external_id": summary.external_id,
            "agent_id": agent_id,
            "mode": plan.mode,
            "prompt": req.prompt,
            "target_backend": req.target_backend,
            "file_path": req.file_path,
        }));
        (key.clone(), fp)
    });

    if let Some((ref key, ref fp)) = continuation_idem {
        let setting_key = continuation_idem_setting_key(key);
        let (_, stored) = state.store.settings(&setting_key).await?;
        if let Some(existing_fp) = stored.get("fingerprint").and_then(Value::as_str) {
            if existing_fp != fp {
                return Err(ServerError::Conflict(
                    "Idempotency-Key was already used with a different continuation request".into(),
                )
                .into());
            }
            if let (Some(existing_sid), Some(existing_rid)) = (
                stored.get("session_id").and_then(Value::as_str),
                stored.get("run_id").and_then(Value::as_str),
            ) {
                if let (Some(existing_session), Some(existing_task)) = (
                    state.store.get_session(existing_sid).await?,
                    state.store.get_task(existing_rid).await?,
                ) {
                    let titles = state.store.session_titles().await.unwrap_or_default();
                    let (_, meta_map) = load_session_threads_meta(state)
                        .await
                        .unwrap_or_else(|_| (0, json!({})));
                    let projected = project_session_with_meta(
                        &existing_session,
                        titles.get(&existing_session.id),
                        meta_map.get(&existing_session.id),
                    );
                    return Ok((
                        StatusCode::ACCEPTED,
                        Json(json!({
                            "executed": true,
                            "planned_only": false,
                            "replayed": true,
                            "plan": plan,
                            "delivery_assessment": delivery_assessment,
                            "account_scope": state.account_id,
                            "agent_id": existing_session.agent_id,
                            "cuemesh_session": projected,
                            "run": conversations::prompt_run(&existing_task),
                            "session": summary,
                            "digest": digest,
                            "composed_prompt": composed_prompt,
                            "run_context": existing_task.context.unwrap_or(context_payload),
                        })),
                    ));
                }
            }
        }
    }

    let created_session = open_session_for_agent(state, &agent_id).await?;
    let forked_from_meta =
        (plan.mode == ContinueMode::Fork).then(|| context_payload["forked_from"].clone());
    let projected_session = match apply_session_meta_patch(
        state,
        &created_session,
        UpdateSessionRequest {
            title: Some(summary.title.clone()),
            archived: Some(false),
            project_dir: summary.project_dir.clone(),
            git_branch: summary.git_branch.clone(),
            source: Some(summary.source.clone()),
            external_id: Some(summary.external_id.clone()),
            thread_kind: Some(match plan.mode {
                ContinueMode::Resume => "external_resume".to_string(),
                ContinueMode::Fork => "external_fork".to_string(),
            }),
            forked_from: forked_from_meta,
            ..Default::default()
        },
    )
    .await
    {
        Ok(projected) => projected,
        Err(err) => {
            hide_orphaned_session(state, &created_session.id).await;
            return Err(err.into());
        }
    };

    if plan.mode == ContinueMode::Resume && plan.bidirectional {
        let binding_gen = match codex_app_server::save_external_session_binding(
            state.store.as_ref(),
            &created_session.id,
            &summary.source,
            &summary.external_id,
        )
        .await
        {
            Ok(gen_val) => gen_val,
            Err(err) => {
                hide_orphaned_session(state, &created_session.id).await;
                return Err(err.into());
            }
        };
        context_payload["external_resume"]["binding_generation"] = json!(binding_gen);
    }

    let admission = cuemesh_persist::Admission::default();
    let prepared = match conversations::prepare_turn(
        state,
        &created_session,
        conversations::TurnRequest {
            content: &composed_prompt,
            context: Some(context_payload.clone()),
            source: "web",
            key: idempotency_key.as_deref(),
            options: Default::default(),
            thread_id: None,
            max_attempts: 1,
            run_after: None,
            runtime_fallback: None,
        },
        &admission,
    )
    .await
    {
        Ok(prepared) => prepared,
        Err(err) => {
            hide_orphaned_session(state, &created_session.id).await;
            return Err(err.into());
        }
    };

    let task_idempotency = idempotency_key
        .as_deref()
        .map(|k| (k, prepared.fingerprint.as_str()));
    let (task, _) = match state
        .store
        .enqueue_task(&prepared.task, task_idempotency)
        .await
    {
        Ok(pair) => pair,
        Err(err) => {
            hide_orphaned_session(state, &created_session.id).await;
            return Err(err.into());
        }
    };

    // Run is now durably committed: never turn post-commit bookkeeping errors into
    // a failed continuation response, and always wake the scheduler.
    let mut provenance = prepared.provenance;
    provenance.bound_at = task.created_at.clone();
    provenance.project_dir = task.execution_dir.clone();
    if let Err(err) = session_provenance::record_provenance_if_absent(state, provenance).await {
        eprintln!(
            "CueMesh external continuation provenance warning for session {} run {}: {err}",
            created_session.id, task.id
        );
    }
    state.scheduler_notify.notify_one();

    if let Some((ref key, ref fp)) = continuation_idem {
        let setting_key = continuation_idem_setting_key(key);
        match state.store.settings(&setting_key).await {
            Ok((rev, _)) => {
                if let Err(err) = state
                    .store
                    .merge_settings(
                        &setting_key,
                        rev,
                        json!({
                            "fingerprint": fp,
                            "session_id": created_session.id,
                            "run_id": task.id,
                            "created_at": now(),
                        }),
                    )
                    .await
                {
                    eprintln!(
                        "CueMesh external continuation idempotency warning for key {key}: {err}"
                    );
                }
            }
            Err(err) => {
                eprintln!("CueMesh external continuation idempotency read warning: {err}");
            }
        }
    }

    Ok((
        StatusCode::ACCEPTED,
        Json(json!({
            "executed": true,
            "planned_only": false,
            "replayed": false,
            "plan": plan,
            "delivery_assessment": delivery_assessment,
            "account_scope": state.account_id,
            "agent_id": agent_id,
            "cuemesh_session": projected_session,
            "run": conversations::prompt_run(&task),
            "session": summary,
            "digest": digest,
            "composed_prompt": composed_prompt,
            "run_context": context_payload,
        })),
    ))
}

pub(super) async fn continue_handler(
    accounts::ScopedState(state): accounts::ScopedState,
    headers: HeaderMap,
    AxumPath((source, external_id)): AxumPath<(String, String)>,
    Json(req): Json<ContinueRequest>,
) -> Result<(StatusCode, Json<Value>), ExternalHttpError> {
    let home = user_home_dir()
        .ok_or_else(|| ServerError::InvalidRequest("unable to resolve home dir".into()))?;
    continue_session_in_home_typed(&state, &headers, home, &source, &external_id, req).await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_summary(
        source: &str,
        icon_id: &str,
        can_native_resume: bool,
    ) -> FederatedSessionSummary {
        FederatedSessionSummary {
            id: format!("ext:{source}:thr-1"),
            source: source.into(),
            icon_id: icon_id.into(),
            external_id: "thr-1".into(),
            title: "Test Session".into(),
            preview: "preview".into(),
            project_dir: Some("/repo".into()),
            space_name: Some("repo".into()),
            git_branch: Some("main".into()),
            updated_at: "2026-12-16T00:00:00Z".into(),
            updated_epoch: 1797379200,
            message_count: 4,
            file_path: "/tmp/session.jsonl".into(),
            can_native_resume,
            native_resume_mode: if can_native_resume && source == "claude-code" {
                NativeResumeMode::CliResume
            } else if can_native_resume {
                NativeResumeMode::AcpThreadResume
            } else {
                NativeResumeMode::ForkOnly
            },
            resume_command: can_native_resume.then(|| {
                if source == "claude-code" {
                    "claude --resume thr-1".into()
                } else {
                    "codex resume thr-1".into()
                }
            }),
            origin: Some(if can_native_resume {
                SessionOrigin::CliAcp
            } else {
                SessionOrigin::Unknown
            }),
            transport: Some(if can_native_resume && source == "claude-code" {
                "claude-cli".into()
            } else if can_native_resume {
                "codex-app-server".into()
            } else {
                "local-snapshot".into()
            }),
        }
    }

    #[test]
    fn registry_contract_enforces_unique_ids_icons_capabilities_and_safe_empty_home() {
        let reg = ExternalProviderRegistry::default_registry();
        assert!(
            reg.all().len() >= 8,
            "expected Codex, Claude Code, Antigravity, CodeBuddy, WorkBuddy, OpenMausBot, Grok Bot, DSH"
        );
        let tmp = tempfile::tempdir().expect("tempdir");
        let mut ids = HashSet::new();
        let mut all_keys = HashSet::new();

        for p in reg.all() {
            let d = p.descriptor();
            assert!(!d.id.is_empty(), "provider id must be non-empty");
            assert!(!d.display_name.is_empty(), "display_name must be non-empty");
            assert!(
                !d.icon_id.is_empty(),
                "icon_id must be non-empty for {}",
                d.id
            );
            assert!(
                !d.data_roots.is_empty(),
                "data_roots must be non-empty for {}",
                d.id
            );
            assert!(ids.insert(d.id), "duplicate provider id {}", d.id);
            assert!(
                all_keys.insert(d.id.to_ascii_lowercase()),
                "key collision {}",
                d.id
            );
            for alias in d.aliases {
                assert!(
                    all_keys.insert(alias.to_ascii_lowercase()),
                    "alias collision {alias} on {}",
                    d.id
                );
            }
            // Codex (`thread/resume`) and Claude Code (`--resume`) wire native resume execution.
            let expected_native = matches!(d.id, "codex" | "claude-code");
            assert_eq!(
                d.capabilities.can_native_resume, expected_native,
                "provider {} can_native_resume must match wired runtime execution",
                d.id
            );
            let probe_summary = sample_summary(d.id, d.icon_id, d.capabilities.can_native_resume);
            assert_eq!(
                p.native_resume_spec(&probe_summary).is_some(),
                expected_native,
                "provider {} native_resume_spec must match descriptor capability",
                d.id
            );
            assert!(
                !p.is_available(tmp.path()),
                "provider {} must report unavailable on empty home",
                d.id
            );
            assert!(
                p.list_sessions(tmp.path(), 10).is_empty(),
                "provider {} must return empty list safely on empty home",
                d.id
            );
        }
    }

    #[test]
    fn dual_semantic_continue_routes_same_engine_to_resume_and_cross_engine_to_fork() {
        let reg = ExternalProviderRegistry::default_registry();

        // Cover EVERY registered provider (including OpenMausBot and Grok Bot).
        for p in reg.all() {
            let d = p.descriptor();
            let summary = sample_summary(d.id, d.icon_id, d.capabilities.can_native_resume);

            // Same-engine routing matches wired native resume capability.
            let same = reg.resolve_continue_plan(d.id, d.id, None, &summary);
            if d.capabilities.can_native_resume {
                assert_eq!(same.mode, ContinueMode::Resume, "{} should resume", d.id);
                assert!(same.bidirectional, "{} resume must be bidirectional", d.id);
                assert!(same.resume_spec.is_some(), "{} needs resume_spec", d.id);
            } else {
                assert_eq!(
                    same.mode,
                    ContinueMode::Fork,
                    "{} should use digest-backed fork until native resume is wired",
                    d.id
                );
                assert!(!same.bidirectional);
                assert!(same.resume_spec.is_none());
            }

            // Explicit mode="fork" always forks.
            let forced_fork = reg.resolve_continue_plan(d.id, d.id, Some("fork"), &summary);
            assert_eq!(forced_fork.mode, ContinueMode::Fork);
            assert!(!forced_fork.bidirectional);
            assert!(forced_fork.resume_spec.is_none());

            // Cross-engine routing always forks.
            let other_backend = if d.id == "codex" {
                "claude-code"
            } else {
                "codex"
            };
            let cross = reg.resolve_continue_plan(d.id, other_backend, None, &summary);
            assert_eq!(cross.mode, ContinueMode::Fork);
            assert!(!cross.bidirectional);
            assert!(cross.resume_spec.is_none());
        }
    }

    #[test]
    fn digest_respects_budget_and_strips_mixed_content_system_reminders() {
        let cleaned = strip_system_reminders(
            "<system-reminder data-role=\"user-context\">secret</system-reminder>\nReal user question",
        );
        assert_eq!(cleaned, "Real user question");

        // Self-closing reminder tags must remove ONLY that element and preserve trailing text.
        assert_eq!(
            strip_system_reminders("Before <system-reminder/> After"),
            "Before After"
        );
        assert_eq!(
            strip_system_reminders("Before<system-reminder data-x=\"1\" />After"),
            "Before After"
        );
        assert_eq!(
            strip_system_reminders("Line 1\n<environment_context cwd=\"/tmp\" />\nLine 2"),
            "Line 1\n\nLine 2"
        );

        // Mixed-content user turn: preserve real question outside injected reminder blocks.
        let mixed = strip_system_reminders(
            "Fix the shader UV seam\n<environment_context>cwd=/private/repo</environment_context>\n<INSTRUCTIONS>do not echo</INSTRUCTIONS>\n<app-context>internal</app-context>\n<developer_instructions>hidden</developer_instructions>\nCheck tangent space too",
        );
        assert!(mixed.contains("Fix the shader UV seam"), "{mixed}");
        assert!(mixed.contains("Check tangent space too"), "{mixed}");
        for forbidden in [
            "environment_context",
            "/private/repo",
            "INSTRUCTIONS",
            "do not echo",
            "app-context",
            "developer_instructions",
        ] {
            assert!(!mixed.contains(forbidden), "leaked {forbidden} in: {mixed}");
        }

        // Antigravity `<USER_REQUEST>` must also strip embedded reminder blocks.
        let agy_user = extract_user_request_block(
            "<USER_REQUEST>\nAudit the mesh normals\n<system-reminder>hidden guidance</system-reminder>\n<environment_context>secret=1</environment_context>\n</USER_REQUEST>",
        );
        assert_eq!(agy_user, "Audit the mesh normals");

        // Verify digest budget enforcement across EVERY registered provider.
        let reg = ExternalProviderRegistry::default_registry();
        let msgs = vec![
            FederatedMessage {
                id: "1".into(),
                role: "user".into(),
                text: "a".repeat(2000),
                timestamp: None,
                model: None,
                attachments: Vec::new(),
            },
            FederatedMessage {
                id: "2".into(),
                role: "assistant".into(),
                text: "b".repeat(2000),
                timestamp: None,
                model: None,
                attachments: Vec::new(),
            },
        ];
        for p in reg.all() {
            let d = p.descriptor();
            let summary = sample_summary(d.id, d.icon_id, d.capabilities.can_native_resume);
            let digest = p.build_digest(&summary, &msgs, 500);
            assert!(
                digest.prompt_context.chars().count() <= 501,
                "digest exceeded budget for {}",
                d.id
            );
            assert!(
                digest.prompt_context.contains("repo"),
                "digest missing workspace context for {}",
                d.id
            );
            assert!(digest.estimated_tokens >= 1);
        }
    }

    #[test]
    fn path_traversal_and_mismatched_hints_are_rejected_across_providers() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let home = tmp.path();

        // Create an outside-root file shaped like a valid Codex/Claude/Antigravity transcript.
        let outside_dir = tmp.path().join("outside");
        fs::create_dir_all(&outside_dir).unwrap();
        let outside_codex = outside_dir.join("rollout-escape.jsonl");
        fs::write(
            &outside_codex,
            concat!(
                "{\"type\":\"session_meta\",\"payload\":{\"id\":\"escape-1\",\"cwd\":\"/secret\"}}\n",
                "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"user\",\"content\":\"leaked outside codex\"}}\n"
            ),
        )
        .unwrap();
        let outside_agy = outside_dir.join("transcript.jsonl");
        fs::write(
            &outside_agy,
            "{\"type\":\"USER_INPUT\",\"content\":\"<USER_REQUEST>leaked outside agy</USER_REQUEST>\"}\n",
        )
        .unwrap();

        // Legitimate sessions A and B under Codex and Antigravity.
        let codex_dir = home.join(".codex").join("sessions").join("2026").join("12");
        fs::create_dir_all(&codex_dir).unwrap();
        let codex_a = codex_dir.join("rollout-a.jsonl");
        let codex_b = codex_dir.join("rollout-b.jsonl");
        fs::write(
            &codex_a,
            concat!(
                "{\"type\":\"session_meta\",\"payload\":{\"id\":\"thr-a\"}}\n",
                "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"user\",\"content\":\"hello from A\"}}\n"
            ),
        )
        .unwrap();
        fs::write(
            &codex_b,
            concat!(
                "{\"type\":\"session_meta\",\"payload\":{\"id\":\"thr-b\"}}\n",
                "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"user\",\"content\":\"hello from B\"}}\n"
            ),
        )
        .unwrap();

        let agy_a_dir = home
            .join(".gemini")
            .join("antigravity")
            .join("brain")
            .join("conv-a")
            .join(".system_generated")
            .join("logs");
        let agy_b_dir = home
            .join(".gemini")
            .join("antigravity")
            .join("brain")
            .join("conv-b")
            .join(".system_generated")
            .join("logs");
        fs::create_dir_all(&agy_a_dir).unwrap();
        fs::create_dir_all(&agy_b_dir).unwrap();
        let agy_a = agy_a_dir.join("transcript.jsonl");
        let agy_b = agy_b_dir.join("transcript.jsonl");
        fs::write(
            &agy_a,
            "{\"type\":\"USER_INPUT\",\"content\":\"<USER_REQUEST>agy session A</USER_REQUEST>\"}\n",
        )
        .unwrap();
        fs::write(
            &agy_b,
            "{\"type\":\"USER_INPUT\",\"content\":\"<USER_REQUEST>agy session B</USER_REQUEST>\"}\n",
        )
        .unwrap();

        let codex = CodexProvider;
        let agy = AntigravityProvider;

        // Outside-root file_path hint must be rejected.
        assert!(
            codex
                .read_session(home, "escape-1", Some(outside_codex.to_str().unwrap()))
                .is_none()
        );
        assert!(
            agy.read_session(home, "conv-a", Some(outside_agy.to_str().unwrap()))
                .is_none()
        );

        // Traversal external_id must be rejected.
        for bad_id in ["../outside", "..\\outside", "a/b", "a\\b", "..", "."] {
            assert!(
                codex.read_session(home, bad_id, None).is_none(),
                "codex must reject traversal id {bad_id}"
            );
            assert!(
                agy.read_session(home, bad_id, None).is_none(),
                "antigravity must reject traversal id {bad_id}"
            );
        }

        // Stale/wrong file_path hint pointing to session B while requesting session A must be rejected.
        assert!(
            codex
                .read_session(home, "thr-a", Some(codex_b.to_str().unwrap()))
                .is_none()
        );
        assert!(
            agy.read_session(home, "conv-a", Some(agy_b.to_str().unwrap()))
                .is_none()
        );

        // Valid exact hints succeed and return the exact requested identity.
        let (sa, _) = codex
            .read_session(home, "thr-a", Some(codex_a.to_str().unwrap()))
            .expect("valid codex hint");
        assert_eq!(sa.external_id, "thr-a");
        let (ag_s, _) = agy
            .read_session(home, "conv-a", Some(agy_a.to_str().unwrap()))
            .expect("valid agy hint");
        assert_eq!(ag_s.external_id, "conv-a");
    }

    #[test]
    fn exact_identity_resolution_rejects_substrings_and_finds_metadata_ids() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let home = tmp.path();

        let claude_dir = home.join(".claude").join("projects").join("proj-2026");
        fs::create_dir_all(&claude_dir).unwrap();
        // Filename does NOT contain the metadata sessionId (typical for MCP read without hint).
        fs::write(
            claude_dir.join("opaque-log.jsonl"),
            concat!(
                "{\"type\":\"user\",\"sessionId\":\"meta-uuid-999\",\"cwd\":\"/repo\",\"message\":{\"content\":\"check metadata lookup\"}}\n",
                "{\"type\":\"assistant\",\"sessionId\":\"meta-uuid-999\",\"message\":{\"content\":\"resolved cleanly\"}}\n"
            ),
        )
        .unwrap();

        let claude = ClaudeCodeProvider;
        // Substring of parent directory ("2026") or prefix of ID ("meta-uuid") must NOT match.
        assert!(claude.read_session(home, "2026", None).is_none());
        assert!(claude.read_session(home, "meta-uuid", None).is_none());
        assert!(claude.read_session(home, "opaque", None).is_none());

        // Exact metadata ID resolves without a file_path hint.
        let (summary, msgs) = claude
            .read_session(home, "meta-uuid-999", None)
            .expect("exact metadata id lookup");
        assert_eq!(summary.external_id, "meta-uuid-999");
        assert_eq!(msgs.len(), 2);
        assert!(summary.can_native_resume);
        assert_eq!(summary.native_resume_mode, NativeResumeMode::CliResume);
    }

    #[test]
    fn credentials_are_redacted_before_titles_previews_messages_and_digests() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let home = tmp.path();
        let codex_root = home.join(".codex");
        let sessions_dir = codex_root.join("sessions").join("2026");
        fs::create_dir_all(&sessions_dir).unwrap();

        let fake_sk = format!("{}-{}", "sk", "proj-1234567890abcdef");
        let fake_gh = format!("{}_{}", "ghp", "1234567890abcdef1234567890abcdef1234");
        let spaced_opaque_a = concat!("opaque_", "spaced_", "key_111");
        let spaced_opaque_b = concat!("opaque_", "spaced_", "tok_222");
        let spaced_sanitized = sanitize_external_text(&format!(
            "api_key = {spaced_opaque_a} and token : {spaced_opaque_b} while my token is fine"
        ));
        assert!(
            !spaced_sanitized.contains(spaced_opaque_a),
            "{spaced_sanitized}"
        );
        assert!(
            !spaced_sanitized.contains(spaced_opaque_b),
            "{spaced_sanitized}"
        );
        assert!(
            spaced_sanitized.contains("while my token is fine"),
            "normal prose mentioning 'token' must stay intact: {spaced_sanitized}"
        );

        fs::write(
            codex_root.join("session_index.jsonl"),
            format!(
                "{{\"id\":\"thr-sec\",\"thread_name\":\"Debug token=topsecret999 and api_key={fake_sk}\"}}\n"
            ),
        )
        .unwrap();
        fs::write(
            sessions_dir.join("rollout-thr-sec.jsonl"),
            format!(
                "{{\"type\":\"session_meta\",\"payload\":{{\"id\":\"thr-sec\",\"cwd\":\"/work/app\"}}}}\n\
                 {{\"type\":\"response_item\",\"payload\":{{\"type\":\"message\",\"role\":\"user\",\"content\":\"Use Authorization: Bearer eyJsecretTokenValue12345 and OPENAI_API_KEY={fake_sk} with {fake_gh}\"}}}}\n\
                 {{\"type\":\"response_item\",\"payload\":{{\"type\":\"message\",\"role\":\"assistant\",\"content\":\"Rotated password=myPassWord123! cleanly\"}}}}\n"
            ),
        )
        .unwrap();

        let codex = CodexProvider;
        let listed = codex.list_sessions(home, 10);
        assert_eq!(listed.len(), 1);
        let (summary, messages) = codex
            .read_session(home, "thr-sec", None)
            .expect("read redacted codex session");
        let digest = codex.build_digest(&summary, &messages, 4000);

        let all_projected = format!(
            "{} | {} | {} | {} | {} | {} | {}",
            listed[0].title,
            listed[0].preview,
            summary.title,
            summary.preview,
            messages
                .iter()
                .map(|m| m.text.as_str())
                .collect::<Vec<_>>()
                .join("\n"),
            digest.summary,
            digest.prompt_context
        );
        for leaked in [
            "topsecret999",
            fake_sk.as_str(),
            "eyJsecretTokenValue12345",
            fake_gh.as_str(),
            "myPassWord123!",
        ] {
            assert!(
                !all_projected.contains(leaked),
                "secret '{leaked}' leaked into projected output: {all_projected}"
            );
        }
        assert!(all_projected.contains("[REDACTED]"), "{all_projected}");
    }

    #[test]
    fn bounded_jsonl_reads_enforce_list_detail_and_index_byte_budgets() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let large_file = tmp.path().join("huge.jsonl");
        let line = "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"user\",\"content\":\"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef\"}}\n";
        let mut content = String::with_capacity(4 * 1024 * 1024 + 4096);
        while content.len() < 4 * 1024 * 1024 {
            content.push_str(line);
        }
        fs::write(&large_file, &content).unwrap();

        let mut f_list = File::open(&large_file).unwrap();
        let (_, list_bytes) =
            read_bounded_file(&mut f_list, MAX_LIST_BYTES, LIST_HEAD_BYTES).unwrap();
        assert!(
            list_bytes as u64 <= MAX_LIST_BYTES,
            "list read {list_bytes} exceeded {MAX_LIST_BYTES}"
        );

        let mut f_detail = File::open(&large_file).unwrap();
        let (_, detail_bytes) =
            read_bounded_file(&mut f_detail, MAX_DETAIL_BYTES, DETAIL_HEAD_BYTES).unwrap();
        assert!(
            detail_bytes as u64 <= MAX_DETAIL_BYTES,
            "detail read {detail_bytes} exceeded {MAX_DETAIL_BYTES}"
        );

        // Codex session_index.jsonl read is also strictly bounded and retains newest entries.
        let codex_root = tmp.path().join(".codex");
        fs::create_dir_all(&codex_root).unwrap();
        let mut idx_content = String::with_capacity(1_500_000);
        for i in 0..16_000 {
            idx_content.push_str(&format!(
                "{{\"id\":\"old-{i:05}\",\"thread_name\":\"padding padding padding padding padding padding padding {i:05}\"}}\n"
            ));
        }
        idx_content.push_str("{\"id\":\"latest-id\",\"thread_name\":\"Latest Session Title\"}\n");
        let idx_path = codex_root.join("session_index.jsonl");
        fs::write(&idx_path, &idx_content).unwrap();

        let mut f_idx = File::open(&idx_path).unwrap();
        let (_, idx_bytes) = read_bounded_tail_file(&mut f_idx, MAX_CODEX_INDEX_BYTES).unwrap();
        assert!(
            idx_bytes as u64 <= MAX_CODEX_INDEX_BYTES,
            "index read {idx_bytes} exceeded {MAX_CODEX_INDEX_BYTES}"
        );
        let loaded = load_codex_index(&codex_root);
        assert_eq!(
            loaded.get("latest-id").map(String::as_str),
            Some("Latest Session Title")
        );
    }

    #[test]
    fn assistant_only_sampled_window_contentless_records_utf8_ids_and_search_window() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let home = tmp.path();

        // 1. Assistant-only sampled window (e.g. first user turn fell between head & tail)
        // must still produce a readable session with a fallback title.
        let codex_dir = home.join(".codex").join("sessions").join("2026");
        fs::create_dir_all(&codex_dir).unwrap();
        fs::write(
            codex_dir.join("rollout-assist-only.jsonl"),
            concat!(
                "{\"type\":\"session_meta\",\"payload\":{\"id\":\"assist-only-1\",\"cwd\":\"/repo\"}}\n",
                "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"assistant\",\"content\":\"Completed lighting pass\"}}\n"
            ),
        )
        .unwrap();
        let codex = CodexProvider;
        let (summary, msgs) = codex
            .read_session(home, "assist-only-1", None)
            .expect("assistant-only window must remain readable");
        assert_eq!(summary.title, "Completed lighting pass");
        assert_eq!(msgs.len(), 1);

        // 2. Grok Bot / DSH contentless records (e.g. tool_calls-only turns) must be skipped
        // with `continue` rather than dropping the entire transcript.
        let dsh_dir = home.join(".dsh").join("sessions");
        fs::create_dir_all(&dsh_dir).unwrap();
        fs::write(
            dsh_dir.join("dsh-tool-session.jsonl"),
            concat!(
                "{\"role\":\"assistant\",\"tool_calls\":[{\"name\":\"inspect\"}]}\n",
                "{\"role\":\"user\",\"content\":\"Check rig constraints\"}\n",
                "{\"role\":\"assistant\",\"content\":\"Constraints look clean\"}\n"
            ),
        )
        .unwrap();
        let dsh = DshProvider;
        let (dsh_summary, dsh_msgs) = dsh
            .read_session(home, "dsh-tool-session", None)
            .expect("contentless record must not drop transcript");
        assert_eq!(dsh_summary.title, "Check rig constraints");
        assert_eq!(dsh_msgs.len(), 2);
        // Missing ID on filename-only provider returns None cleanly.
        assert!(dsh.read_session(home, "missing-id", None).is_none());

        // 3. OpenMausBot multi-byte UTF-8 thread_id fallback title must never panic on byte slicing.
        let omb_dir = home.join(".openmausbot");
        fs::create_dir_all(&omb_dir).unwrap();
        let db_path = omb_dir.join("registry.db");
        {
            let conn = rusqlite::Connection::open(&db_path).unwrap();
            conn.execute(
                "CREATE TABLE threads (thread_id TEXT PRIMARY KEY, owner_kind TEXT, owner_id TEXT, record TEXT)",
                [],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO threads (thread_id, owner_kind, owner_id, record) VALUES (?1, ?2, ?3, ?4)",
                rusqlite::params!["1234567é-tail", "feishu", "u1", "{}"],
            )
            .unwrap();
        }
        let omb = OpenMausBotProvider;
        let omb_list = omb.list_sessions(home, 10);
        assert_eq!(omb_list.len(), 1);
        assert_eq!(omb_list[0].external_id, "1234567é-tail");
        assert_eq!(omb_list[0].title, "Bot Thread 1234567é");
        let (omb_read, _) = omb
            .read_session(home, "1234567é-tail", None)
            .expect("UTF-8 thread_id lookup");
        assert_eq!(omb_read.external_id, "1234567é-tail");

        // 4. Search filters must run BEFORE applying the limit cap.
        for i in 0..14 {
            let title = if i == 0 {
                "Rare needle-target conversation"
            } else {
                "Ordinary daily chat"
            };
            fs::write(
                codex_dir.join(format!("rollout-search-{i:02}.jsonl")),
                format!(
                    "{{\"type\":\"session_meta\",\"payload\":{{\"id\":\"search-{i:02}\",\"cwd\":\"/repo\"}}}}\n\
                     {{\"type\":\"response_item\",\"payload\":{{\"type\":\"message\",\"role\":\"user\",\"content\":\"{title}\"}}}}\n"
                ),
            )
            .unwrap();
        }
        let found =
            query_sessions_payload_in_home(home, Some("codex"), Some("needle-target"), None, 5);
        let hits = found["sessions"].as_array().unwrap();
        assert_eq!(
            hits.len(),
            1,
            "filtered search must find older matching session: {found}"
        );
        assert_eq!(hits[0]["external_id"], "search-00");
    }

    #[test]
    fn six_provider_matrix_keeps_external_identity_and_cursor_gap_honest() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let home = tmp.path();
        let project = home.join("AuroraView");
        fs::create_dir_all(&project).unwrap();
        let project_json = project.to_string_lossy().replace('\\', "/");

        let codex_path = home.join(".codex/sessions/2026/12/rollout-codex-thread.jsonl");
        fs::create_dir_all(codex_path.parent().unwrap()).unwrap();
        fs::write(
            &codex_path,
            format!(
                "{{\"type\":\"session_meta\",\"payload\":{{\"id\":\"codex-thread\",\"cwd\":\"{}\",\"git\":{{\"branch\":\"main\"}}}}}}\n{{\"type\":\"response_item\",\"payload\":{{\"type\":\"message\",\"role\":\"user\",\"content\":\"Inspect AuroraView\"}}}}\n{{\"type\":\"response_item\",\"payload\":{{\"type\":\"message\",\"role\":\"assistant\",\"content\":\"Progress recorded\"}}}}\n",
                project_json
            ),
        )
        .unwrap();

        let claude_path = home.join(".claude/projects/aurora/opaque-claude.jsonl");
        fs::create_dir_all(claude_path.parent().unwrap()).unwrap();
        fs::write(
            &claude_path,
            format!(
                "{{\"type\":\"user\",\"sessionId\":\"claude-thread\",\"cwd\":\"{}\",\"gitBranch\":\"main\",\"message\":{{\"content\":\"Inspect AuroraView\"}}}}\n{{\"type\":\"assistant\",\"sessionId\":\"claude-thread\",\"message\":{{\"content\":\"Progress recorded\",\"model\":\"fixture\"}}}}\n",
                project_json
            ),
        )
        .unwrap();

        let antigravity_path = home
            .join(".gemini/antigravity/brain/agy-thread/.system_generated/logs/transcript.jsonl");
        fs::create_dir_all(antigravity_path.parent().unwrap()).unwrap();
        fs::write(
            &antigravity_path,
            concat!(
                "{\"type\":\"USER_INPUT\",\"content\":\"<USER_REQUEST>Inspect AuroraView</USER_REQUEST>\"}\n",
                "{\"type\":\"PLANNER_RESPONSE\",\"content\":\"Progress recorded\",\"model\":\"fixture\"}\n"
            ),
        )
        .unwrap();

        let codebuddy_path = home.join(".codebuddy/projects/aurora/codebuddy-thread.jsonl");
        fs::create_dir_all(codebuddy_path.parent().unwrap()).unwrap();
        fs::write(
            &codebuddy_path,
            format!(
                "{{\"type\":\"session-meta\",\"sessionId\":\"codebuddy-thread\"}}\n{{\"type\":\"file-history-snapshot\",\"cwd\":\"{}\"}}\n{{\"type\":\"message\",\"role\":\"user\",\"content\":\"Inspect AuroraView\"}}\n{{\"type\":\"message\",\"role\":\"assistant\",\"content\":\"Progress recorded\"}}\n",
                project_json
            ),
        )
        .unwrap();

        let workbuddy_path = home.join(".workbuddy/projects/aurora/workbuddy-thread.jsonl");
        fs::create_dir_all(workbuddy_path.parent().unwrap()).unwrap();
        fs::write(
            &workbuddy_path,
            format!(
                "{{\"type\":\"session-meta\",\"sessionId\":\"workbuddy-thread\"}}\n{{\"type\":\"file-history-snapshot\",\"cwd\":\"{}\"}}\n{{\"type\":\"message\",\"role\":\"user\",\"content\":\"Inspect AuroraView\"}}\n{{\"type\":\"message\",\"role\":\"assistant\",\"content\":\"Progress recorded\"}}\n",
                project_json
            ),
        )
        .unwrap();

        let paths = [
            codex_path,
            claude_path,
            antigravity_path,
            codebuddy_path,
            workbuddy_path,
        ];
        let before: Vec<Vec<u8>> = paths.iter().map(|path| fs::read(path).unwrap()).collect();
        let cases = [
            ("codex", "codex-thread"),
            ("claude-code", "claude-thread"),
            ("antigravity", "agy-thread"),
            ("codebuddy", "codebuddy-thread"),
            ("workbuddy", "workbuddy-thread"),
        ];
        let registry = ExternalProviderRegistry::default_registry();

        for (source, external_id) in cases {
            let provider = registry.resolve(source).expect("provider in matrix");
            let listed = provider.list_sessions(home, 10);
            assert_eq!(listed.len(), 1, "{source} discovery");
            assert_eq!(listed[0].external_id, external_id, "{source} listed ID");

            let (summary, messages) = provider
                .read_session(home, external_id, None)
                .expect("exact external identity");
            assert_eq!(summary.source, source);
            assert_eq!(summary.external_id, external_id);
            assert_eq!(messages.len(), 2, "{source} normalized turns");
            assert!(
                messages
                    .iter()
                    .any(|message| message.text == "Inspect AuroraView")
            );

            let digest = provider.build_digest(&summary, &messages, 1200);
            assert_eq!(digest.external_id, external_id);
            assert!(digest.prompt_context.contains("AuroraView"));

            let plan = registry.resolve_continue_plan(source, source, None, &summary);
            if matches!(source, "codex" | "claude-code") {
                assert_eq!(plan.mode, ContinueMode::Resume, "{source} should resume");
                assert!(plan.bidirectional);
                assert!(plan.resume_spec.is_some());
            } else {
                assert_eq!(plan.mode, ContinueMode::Fork);
                assert!(!plan.bidirectional);
                assert!(plan.resume_spec.is_none());
            }
        }

        // Cursor is an installed/runtime integration surface in this repository,
        // but has no verified external transcript storage contract yet. Keep it
        // out of the external-session registry instead of guessing a directory.
        assert!(registry.resolve("cursor").is_none());
        assert_eq!(
            before,
            paths
                .iter()
                .map(|path| fs::read(path).unwrap())
                .collect::<Vec<_>>()
        );
    }

    #[tokio::test]
    async fn continue_resolves_agent_backend_rejects_conflicts_and_executes_session_and_run() {
        use cuemesh_manifest::ManifestSet;
        use cuemesh_persist::SqliteStore;

        let available_cmd = std::env::current_exe()
            .expect("current_exe")
            .to_string_lossy()
            .into_owned();
        let tmp = tempfile::tempdir().expect("tempdir");
        let home = tmp.path().join("home");
        let codex_dir = home.join(".codex").join("sessions").join("2026");
        fs::create_dir_all(&codex_dir).unwrap();
        let project = tmp.path().join("source project");
        fs::create_dir(&project).unwrap();
        let header = json!({"type":"session_meta","payload":{"id":"thr-1","cwd":project,"git":{"branch":"main"}}});
        fs::write(
            codex_dir.join("rollout-thr-1.jsonl"),
            [
                header,
                json!({"type":"response_item","payload":{"type":"message","role":"user","content":"Inspect UV layout"}}),
                json!({"type":"response_item","payload":{"type":"message","role":"assistant","content":"Checked UV shells"}}),
            ].map(|row| format!("{row}\n")).concat(),
        )
        .unwrap();

        // Case 1: Team has an unavailable Codex agent and an available Claude agent.
        // Auto-selection must skip the unavailable Codex agent and pick Claude (Fork);
        // explicitly requesting the unavailable Codex agent must return a clear error.
        let claude_only_dir = tmp.path().join("manifests-claude-only");
        fs::create_dir_all(&claude_only_dir).unwrap();
        fs::write(
            claude_only_dir.join("cuemesh.json"),
            serde_json::to_string(&json!({
                "apiVersion": "cuemesh.dev/v1",
                "kind": "Team",
                "metadata": {"name": "claude-only"},
                "agents": [
                    {
                        "id": "codex-missing",
                        "type": "generic",
                        "entrypoints": {"acp": {"protocol": "codex-app-server", "command": ["cuemesh-missing-codex-9f3a"]}}
                    },
                    {
                        "id": "claude-dev",
                        "type": "generic",
                        "entrypoints": {"acp": {"protocol": "claude-cli", "command": [available_cmd]}}
                    }
                ]
            }))
            .unwrap(),
        )
        .unwrap();
        let store1 = Arc::new(SqliteStore::open_memory().unwrap());
        store1.migrate().await.unwrap();
        let state_claude_only = AppState::new(
            Directory::new(ManifestSet::load(&claude_only_dir).unwrap()),
            store1.clone(),
            "local",
            "127.0.0.1:0",
            Some("owner-token".into()),
        )
        .unwrap()
        .with_manifest_directory(claude_only_dir);

        // Explicit request for unavailable agent returns clear availability error.
        let unavail = continue_session_in_home(
            &state_claude_only,
            &HeaderMap::new(),
            home.clone(),
            "codex",
            "thr-1",
            ContinueRequest {
                prompt: "Continue UV fix".into(),
                target_backend: None,
                mode: None,
                transport: None,
                file_path: None,
                agent_id: Some("codex-missing".into()),
                plan_only: false,
            },
        )
        .await
        .unwrap_err();
        assert!(
            unavail.to_string().contains("not currently available"),
            "expected unavailable runtime error, got {unavail}"
        );

        // Explicit conflicting backend must be rejected.
        let conflict = continue_session_in_home(
            &state_claude_only,
            &HeaderMap::new(),
            home.clone(),
            "codex",
            "thr-1",
            ContinueRequest {
                prompt: "Continue UV fix".into(),
                target_backend: Some("codex".into()),
                mode: None,
                transport: None,
                file_path: None,
                agent_id: Some("claude-dev".into()),
                plan_only: false,
            },
        )
        .await
        .unwrap_err();
        assert!(
            conflict.to_string().contains("conflicts"),
            "expected backend conflict error, got {conflict}"
        );

        // Omitting agent_id & target_backend skips unavailable codex-missing, picks claude-dev,
        // plans Fork, creates session + run, AND deduplicates retries by Idempotency-Key.
        let mut idem_headers = HeaderMap::new();
        idem_headers.insert(
            "idempotency-key",
            http::HeaderValue::from_static("ext-cont-key-1"),
        );
        let (status, Json(fork_resp)) = continue_session_in_home(
            &state_claude_only,
            &idem_headers,
            home.clone(),
            "codex",
            "thr-1",
            ContinueRequest {
                prompt: "Continue UV fix".into(),
                target_backend: None,
                mode: None,
                transport: None,
                file_path: None,
                agent_id: None,
                plan_only: false,
            },
        )
        .await
        .expect("fork continuation");
        assert_eq!(status, StatusCode::ACCEPTED);
        assert_eq!(fork_resp["executed"], true);
        assert_eq!(fork_resp["replayed"], false);
        assert_eq!(fork_resp["agent_id"], "claude-dev");
        assert_eq!(fork_resp["plan"]["mode"], "fork");
        assert_eq!(fork_resp["plan"]["bidirectional"], false);
        assert!(
            fork_resp["composed_prompt"]
                .as_str()
                .unwrap()
                .contains("Inspect UV layout")
        );
        let created_sid = fork_resp["cuemesh_session"]["id"]
            .as_str()
            .unwrap()
            .to_owned();
        let run_id = fork_resp["run"]["id"].as_str().unwrap().to_owned();
        let admitted = store1.get_task(&run_id).await.unwrap().unwrap();
        assert_eq!(admitted.execution_dir.as_deref(), project.to_str());
        assert_eq!(
            fork_resp["cuemesh_session"]["forked_from"]["external_id"],
            "thr-1"
        );
        assert!(store1.get_session(&created_sid).await.unwrap().is_some());
        assert_eq!(
            store1.get_task(&run_id).await.unwrap().unwrap().status,
            "queued"
        );

        // Retrying with the SAME Idempotency-Key and identical payload replays the existing
        // session and run without creating a duplicate session.
        let count_before_replay = store1.list_sessions().await.unwrap().len();
        let (replay_status, Json(replay_resp)) = continue_session_in_home(
            &state_claude_only,
            &idem_headers,
            home.clone(),
            "codex",
            "thr-1",
            ContinueRequest {
                prompt: "Continue UV fix".into(),
                target_backend: None,
                mode: None,
                transport: None,
                file_path: None,
                agent_id: None,
                plan_only: false,
            },
        )
        .await
        .expect("idempotent replay");
        assert_eq!(replay_status, StatusCode::ACCEPTED);
        assert_eq!(replay_resp["replayed"], true);
        assert_eq!(replay_resp["cuemesh_session"]["id"], created_sid);
        assert_eq!(replay_resp["run"]["id"], run_id);
        assert_eq!(
            store1.list_sessions().await.unwrap().len(),
            count_before_replay
        );

        // Reusing the SAME Idempotency-Key with a DIFFERENT prompt returns 409 Conflict
        // without creating a new session.
        let mismatch_err = continue_session_in_home(
            &state_claude_only,
            &idem_headers,
            home.clone(),
            "codex",
            "thr-1",
            ContinueRequest {
                prompt: "Different prompt payload".into(),
                target_backend: None,
                mode: None,
                transport: None,
                file_path: None,
                agent_id: None,
                plan_only: false,
            },
        )
        .await
        .unwrap_err();
        assert!(
            matches!(mismatch_err, ServerError::Conflict(_)),
            "expected Conflict for mismatched Idempotency-Key reuse, got {mismatch_err:?}"
        );
        assert_eq!(
            store1.list_sessions().await.unwrap().len(),
            count_before_replay
        );

        // plan_only: true does not create a session or task.
        let before_sessions = store1.list_sessions().await.unwrap().len();
        let (plan_status, Json(plan_resp)) = continue_session_in_home(
            &state_claude_only,
            &HeaderMap::new(),
            home.clone(),
            "codex",
            "thr-1",
            ContinueRequest {
                prompt: "Preview only".into(),
                target_backend: None,
                mode: None,
                transport: None,
                file_path: None,
                agent_id: None,
                plan_only: true,
            },
        )
        .await
        .expect("plan_only continuation");
        assert_eq!(plan_status, StatusCode::OK);
        assert_eq!(plan_resp["executed"], false);
        assert_eq!(plan_resp["planned_only"], true);
        assert_eq!(store1.list_sessions().await.unwrap().len(), before_sessions);

        // Case 2: Team has both available Claude and available Codex agents -> Codex session
        // auto-picks Codex agent, plans native Resume, persists authorized thread binding +
        // binding_generation, and enqueues the run.
        let dual_dir = tmp.path().join("manifests-dual");
        fs::create_dir_all(&dual_dir).unwrap();
        fs::write(
            dual_dir.join("cuemesh.json"),
            serde_json::to_string(&json!({
                "apiVersion": "cuemesh.dev/v1",
                "kind": "Team",
                "metadata": {"name": "dual"},
                "agents": [
                    {
                        "id": "claude-dev",
                        "type": "generic",
                        "entrypoints": {"acp": {"protocol": "claude-cli", "command": [available_cmd]}}
                    },
                    {
                        "id": "codex-dev",
                        "type": "generic",
                        "entrypoints": {"acp": {"protocol": "codex-app-server", "command": [available_cmd]}}
                    }
                ]
            }))
            .unwrap(),
        )
        .unwrap();
        let store2 = Arc::new(SqliteStore::open_memory().unwrap());
        store2.migrate().await.unwrap();
        let state_dual = AppState::new(
            Directory::new(ManifestSet::load(&dual_dir).unwrap()),
            store2.clone(),
            "local",
            "127.0.0.1:0",
            Some("owner-token".into()),
        )
        .unwrap()
        .with_manifest_directory(dual_dir);

        let (resume_status, Json(resume_resp)) = continue_session_in_home(
            &state_dual,
            &HeaderMap::new(),
            home,
            "codex",
            "thr-1",
            ContinueRequest {
                prompt: "Next step".into(),
                target_backend: None,
                mode: None,
                transport: None,
                file_path: None,
                agent_id: None,
                plan_only: false,
            },
        )
        .await
        .expect("native codex resume");
        assert_eq!(resume_status, StatusCode::ACCEPTED);
        assert_eq!(resume_resp["executed"], true);
        assert_eq!(resume_resp["agent_id"], "codex-dev");
        assert_eq!(resume_resp["plan"]["mode"], "resume");
        assert_eq!(resume_resp["plan"]["bidirectional"], true);
        assert_eq!(resume_resp["composed_prompt"], "Next step");
        assert_eq!(
            resume_resp["run_context"]["external_resume"]["binding_generation"],
            1
        );
        let resumed_sid = resume_resp["cuemesh_session"]["id"].as_str().unwrap();
        assert_eq!(
            codex_app_server::load_external_thread_binding(store2.as_ref(), resumed_sid)
                .await
                .unwrap()
                .as_deref(),
            Some("thr-1")
        );
    }

    #[tokio::test]
    async fn rest_external_session_routes_require_instance_owner() {
        use axum::body::Body;
        use axum::http::Request;
        use cuemesh_manifest::ManifestSet;
        use cuemesh_persist::SqliteStore;
        use tower::ServiceExt;

        let tmp = tempfile::tempdir().expect("tempdir");
        let manifests = tmp.path().join("manifests");
        fs::create_dir_all(&manifests).unwrap();
        fs::write(
            manifests.join("cuemesh.json"),
            serde_json::to_string(&json!({
                "apiVersion": "cuemesh.dev/v1",
                "kind": "Team",
                "metadata": {"name": "auth-test"},
                "agents": [{
                    "id": "codex-dev",
                    "type": "generic",
                    "entrypoints": {"acp": {"protocol": "codex-app-server", "command": ["echo"]}}
                }]
            }))
            .unwrap(),
        )
        .unwrap();
        let store = Arc::new(SqliteStore::open_memory().unwrap());
        store.migrate().await.unwrap();
        let mut state = AppState::new(
            Directory::new(ManifestSet::load(&manifests).unwrap()),
            store,
            "local",
            "127.0.0.1:0",
            Some("owner-secret-token".into()),
        )
        .unwrap()
        .with_manifest_directory(manifests);
        state.accounts = Arc::new(accounts::AccountRegistry::new(
            Some(tmp.path().join("accounts")),
            Uuid::new_v4(),
        ));
        let (_, isolated_token) = state
            .accounts
            .create_account("work", None, Default::default(), false)
            .unwrap();

        let app = router(state);

        // Isolated account tokens must be rejected on all 5 external-session routes.
        for (method, uri, body) in [
            ("GET", "/api/v1/external-sessions/providers", ""),
            ("GET", "/api/v1/external-sessions", ""),
            ("GET", "/api/v1/external-sessions/codex/thr-1", ""),
            ("POST", "/api/v1/external-sessions/codex/thr-1/digest", "{}"),
            (
                "POST",
                "/api/v1/external-sessions/codex/thr-1/continue",
                r#"{"prompt":"hi"}"#,
            ),
        ] {
            let req = Request::builder()
                .method(method)
                .uri(uri)
                .header(header::AUTHORIZATION, format!("Bearer {isolated_token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(body))
                .unwrap();
            let resp = app.clone().oneshot(req).await.unwrap();
            assert_eq!(
                resp.status(),
                StatusCode::UNAUTHORIZED,
                "isolated account must not access {method} {uri}"
            );
        }

        // Instance owner token succeeds.
        let owner_req = Request::builder()
            .method("GET")
            .uri("/api/v1/external-sessions/providers")
            .header(header::AUTHORIZATION, "Bearer owner-secret-token")
            .body(Body::empty())
            .unwrap();
        let owner_resp = app.oneshot(owner_req).await.unwrap();
        assert_eq!(owner_resp.status(), StatusCode::OK);
    }

    #[test]
    fn read_only_image_attachments_preserve_metadata_without_leaking_base64() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let home = tmp.path();
        let fake_b64 = "QUJDREVGR0hJSktMTU5PUFFSU1RVVldYWVo=";

        let codex_file = home.join(".codex/sessions/2026/12/rollout-img-1.jsonl");
        fs::create_dir_all(codex_file.parent().unwrap()).unwrap();
        let codex_content = format!(
            "{{\"type\":\"session_meta\",\"payload\":{{\"id\":\"img-1\",\"cwd\":\"/repo\"}}}}\n\
             {{\"type\":\"response_item\",\"payload\":{{\"type\":\"message\",\"role\":\"user\",\"content\":[{{\"type\":\"input_text\",\"text\":\"Check UV seam\"}},{{\"type\":\"input_image\",\"image_url\":\"data:image/png;base64,{fake_b64}\"}}]}}}}\n\
             {{\"type\":\"response_item\",\"payload\":{{\"type\":\"message\",\"role\":\"user\",\"content\":[{{\"type\":\"input_image\",\"image_url\":\"data:image/jpeg;base64,{fake_b64}\"}}]}}}}\n"
        );
        fs::write(&codex_file, &codex_content).unwrap();

        let claude_file = home.join(".claude/projects/repo/claude-img-1.jsonl");
        fs::create_dir_all(claude_file.parent().unwrap()).unwrap();
        let claude_content = format!(
            "{{\"type\":\"user\",\"sessionId\":\"claude-img-1\",\"cwd\":\"/repo\",\"message\":{{\"content\":[{{\"type\":\"text\",\"text\":\"Inspect render\"}},{{\"type\":\"image\",\"source\":{{\"type\":\"base64\",\"media_type\":\"image/png\",\"data\":\"{fake_b64}\"}}}}]}}}}\n\
             {{\"type\":\"user\",\"sessionId\":\"claude-img-1\",\"cwd\":\"/repo\",\"message\":{{\"content\":[{{\"type\":\"image\",\"source\":{{\"type\":\"base64\",\"media_type\":\"image/webp\",\"data\":\"{fake_b64}\"}}}}]}}}}\n"
        );
        fs::write(&claude_file, &claude_content).unwrap();

        let reg = ExternalProviderRegistry::default_registry();
        for (source, id, expected_mimes) in [
            ("codex", "img-1", ["image/png", "image/jpeg"]),
            ("claude-code", "claude-img-1", ["image/png", "image/webp"]),
        ] {
            let provider = reg.resolve(source).unwrap();
            let (summary, msgs) = provider
                .read_session(home, id, None)
                .expect("image session");
            assert_eq!(msgs.len(), 2, "{source} must keep image-only turn");
            assert_eq!(msgs[0].attachments.len(), 1);
            assert_eq!(msgs[0].attachments[0].kind, "image");
            assert_eq!(
                msgs[0].attachments[0].media_type.as_deref(),
                Some(expected_mimes[0])
            );
            assert_eq!(
                msgs[1].attachments[0].media_type.as_deref(),
                Some(expected_mimes[1])
            );
            assert!(!msgs[0].text.contains(fake_b64));
            assert!(!msgs[1].text.contains(fake_b64));
            let digest = provider.build_digest(&summary, &msgs, 1200);
            assert!(digest.prompt_context.contains("image x1"));
            assert!(!digest.prompt_context.contains(fake_b64));
        }

        // Source transcripts stay byte-for-byte unmodified.
        assert_eq!(fs::read_to_string(&codex_file).unwrap(), codex_content);
        assert_eq!(fs::read_to_string(&claude_file).unwrap(), claude_content);
    }

    #[tokio::test]
    async fn provider_mismatch_rejects_resume_and_claude_resume_binding_is_idempotent() {
        use cuemesh_manifest::ManifestSet;
        use cuemesh_persist::SqliteStore;

        let available_cmd = std::env::current_exe()
            .expect("current_exe")
            .to_string_lossy()
            .into_owned();
        let tmp = tempfile::tempdir().expect("tempdir");
        let home = tmp.path().join("home");
        let codex_dir = home.join(".codex/sessions/2026");
        let claude_dir = home.join(".claude/projects/repo");
        fs::create_dir_all(&codex_dir).unwrap();
        fs::create_dir_all(&claude_dir).unwrap();
        let project = tmp.path().join("source project");
        fs::create_dir(&project).unwrap();
        let codex_file = codex_dir.join("rollout-codex-1.jsonl");
        let codex_raw = [
            json!({"type":"session_meta","payload":{"id":"codex-1","cwd":project}}),
            json!({"type":"response_item","payload":{"type":"message","role":"user","content":"Hello codex"}}),
        ].map(|row| format!("{row}\n")).concat();
        fs::write(&codex_file, &codex_raw).unwrap();
        let claude_file = claude_dir.join("claude-uuid-42.jsonl");
        let claude_raw = [
            json!({"type":"user","sessionId":"claude-uuid-42","cwd":project,"message":{"content":"Hello claude"}}),
            json!({"type":"assistant","sessionId":"claude-uuid-42","message":{"content":"Hi there","model":"claude-sonnet"}}),
        ].map(|row| format!("{row}\n")).concat();
        fs::write(&claude_file, &claude_raw).unwrap();

        let reg = ExternalProviderRegistry::default_registry();
        let codex_sum = sample_summary("codex", "Codex", true);
        let mismatch_err = reg
            .resolve_continue_plan_checked("codex", "claude-code", Some("resume"), &codex_sum)
            .unwrap_err();
        assert!(mismatch_err.contains("provider mismatch"));
        assert!(mismatch_err.contains("refusing silent fork"));

        let agy_sum = sample_summary("antigravity", "Antigravity", false);
        let unsupported_err = reg
            .resolve_continue_plan_checked("antigravity", "antigravity", Some("resume"), &agy_sum)
            .unwrap_err();
        assert!(unsupported_err.contains("unsupported"));
        assert!(unsupported_err.contains("refusing silent fork"));

        let manifests = tmp.path().join("manifests");
        fs::create_dir_all(&manifests).unwrap();
        fs::write(
            manifests.join("cuemesh.json"),
            serde_json::to_string(&json!({
                "apiVersion": "cuemesh.dev/v1",
                "kind": "Team",
                "metadata": {"name": "parity"},
                "agents": [
                    {
                        "id": "codex-dev",
                        "type": "generic",
                        "entrypoints": {"acp": {"protocol": "codex-app-server", "command": [available_cmd]}}
                    },
                    {
                        "id": "claude-dev",
                        "type": "generic",
                        "entrypoints": {"acp": {"protocol": "claude-cli", "command": [available_cmd]}}
                    }
                ]
            }))
            .unwrap(),
        )
        .unwrap();
        let store = Arc::new(SqliteStore::open_memory().unwrap());
        store.migrate().await.unwrap();
        let state = AppState::new(
            Directory::new(ManifestSet::load(&manifests).unwrap()),
            store.clone(),
            "local",
            "127.0.0.1:0",
            Some("owner-token".into()),
        )
        .unwrap()
        .with_manifest_directory(manifests);

        // Explicit mode="resume" with mismatched target_backend rejects without creating session/task.
        for plan_only in [true, false] {
            let err = continue_session_in_home(
                &state,
                &HeaderMap::new(),
                home.clone(),
                "codex",
                "codex-1",
                ContinueRequest {
                    prompt: "Attempt mismatch".into(),
                    target_backend: Some("claude-code".into()),
                    mode: Some("resume".into()),
                    transport: None,
                    file_path: None,
                    agent_id: Some("claude-dev".into()),
                    plan_only,
                },
            )
            .await
            .unwrap_err();
            assert!(
                err.to_string().contains("provider mismatch"),
                "expected mismatch rejection (plan_only={plan_only}), got {err}"
            );
        }
        assert!(store.list_sessions().await.unwrap().is_empty());

        // Claude runtime guard rejects codex external_resume context.
        let claude_guard_err = codex_app_server::requested_external_resume_id(
            "claude-code",
            Some(&json!({"external_resume": {"source": "codex", "external_id": "codex-1"}})),
        )
        .unwrap_err();
        assert!(claude_guard_err.to_string().contains("provider mismatch"));

        // Native Claude resume persists source-tagged binding and deduplicates retries by Idempotency-Key.
        let mut idem_headers = HeaderMap::new();
        idem_headers.insert(
            "idempotency-key",
            http::HeaderValue::from_static("claude-resume-idem-1"),
        );
        let (status, Json(resp1)) = continue_session_in_home(
            &state,
            &idem_headers,
            home.clone(),
            "claude-code",
            "claude-uuid-42",
            ContinueRequest {
                prompt: "Continue Claude session".into(),
                target_backend: None,
                mode: Some("resume".into()),
                transport: None,
                file_path: None,
                agent_id: None,
                plan_only: false,
            },
        )
        .await
        .expect("native claude resume");
        assert_eq!(status, StatusCode::ACCEPTED);
        assert_eq!(resp1["agent_id"], "claude-dev");
        let admitted = store
            .get_task(resp1["run"]["id"].as_str().unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(admitted.execution_dir.as_deref(), project.to_str());
        assert_eq!(resp1["plan"]["mode"], "resume");
        assert_eq!(resp1["plan"]["bidirectional"], true);
        assert_eq!(
            resp1["run_context"]["external_resume"]["source"],
            "claude-code"
        );
        assert_eq!(
            resp1["run_context"]["external_resume"]["external_id"],
            "claude-uuid-42"
        );
        assert_eq!(
            resp1["run_context"]["external_resume"]["binding_generation"],
            1
        );
        let claude_sid = resp1["cuemesh_session"]["id"].as_str().unwrap();
        let binding =
            codex_app_server::load_external_thread_binding_state(store.as_ref(), claude_sid)
                .await
                .unwrap();
        assert_eq!(binding.source.as_deref(), Some("claude-code"));
        assert_eq!(binding.thread_id.as_deref(), Some("claude-uuid-42"));

        // Lost-ACK retry with same Idempotency-Key replays the same session and run.
        let (replay_status, Json(resp2)) = continue_session_in_home(
            &state,
            &idem_headers,
            home,
            "claude-code",
            "claude-uuid-42",
            ContinueRequest {
                prompt: "Continue Claude session".into(),
                target_backend: None,
                mode: Some("resume".into()),
                transport: None,
                file_path: None,
                agent_id: None,
                plan_only: false,
            },
        )
        .await
        .expect("claude resume idempotent replay");
        assert_eq!(replay_status, StatusCode::ACCEPTED);
        assert_eq!(resp2["replayed"], true);
        assert_eq!(resp2["cuemesh_session"]["id"], claude_sid);
        assert_eq!(resp2["run"]["id"], resp1["run"]["id"]);
        assert_eq!(store.list_sessions().await.unwrap().len(), 1);

        // SSE cursor reconnect delivers strictly newer events with zero duplicates.
        let mut cursor_headers = HeaderMap::new();
        let initial_events = store.event_page(claude_sid, None, -1).await.unwrap();
        let cursor = initial_events.last().map(|e| e.seq).unwrap_or(-1);
        cursor_headers.insert(
            "last-event-id",
            http::HeaderValue::from_str(&cursor.to_string()).unwrap(),
        );
        let empty_query: conversations::EventQuery = serde_json::from_value(json!({})).unwrap();
        let parsed_after = conversations::cursor(empty_query, &cursor_headers).unwrap();
        assert_eq!(parsed_after, cursor);
        assert!(
            store
                .event_page(claude_sid, None, parsed_after)
                .await
                .unwrap()
                .is_empty()
        );

        // Source transcripts remain completely untouched.
        assert_eq!(fs::read_to_string(&codex_file).unwrap(), codex_raw);
        assert_eq!(fs::read_to_string(&claude_file).unwrap(), claude_raw);
    }

    #[test]
    fn registry_origin_transport_capability_matrix_prevents_false_parity() {
        let reg = ExternalProviderRegistry::default_registry();
        let mut seen_providers = HashSet::new();

        for provider in reg.all() {
            let desc = provider.descriptor();
            seen_providers.insert(desc.id);
            let matrix = provider.capability_matrix();
            assert!(
                !matrix.is_empty(),
                "provider {} must declare at least one (origin, transport) capability row",
                desc.id
            );
            let mut seen_pairs = HashSet::new();
            for row in &matrix {
                assert!(
                    !row.transport.trim().is_empty(),
                    "provider {} capability row transport must be non-empty",
                    desc.id
                );
                assert!(
                    !row.reason.trim().is_empty(),
                    "provider {} capability row reason must be non-empty",
                    desc.id
                );
                assert!(
                    seen_pairs.insert((
                        format!("{:?}", row.origin),
                        row.transport.to_ascii_lowercase()
                    )),
                    "provider {} has duplicate (origin, transport) row: {:?}/{}",
                    desc.id,
                    row.origin,
                    row.transport
                );
                // No provider may claim live external client subscription right now.
                assert_eq!(
                    row.stream_subscribe,
                    SupportStatus::Unsupported,
                    "provider {} {:?}/{} must not claim live external stream subscription",
                    desc.id,
                    row.origin,
                    row.transport
                );
                // App/IDE-origin conversations must never claim native writeback/resume.
                if row.origin == SessionOrigin::AppIde {
                    assert_eq!(
                        row.native_send_resume,
                        SupportStatus::Blocked,
                        "provider {} App/IDE row must be explicitly blocked until verified",
                        desc.id
                    );
                    assert_eq!(row.error_code, Some(-32002));
                    assert_eq!(row.steer_while_running, SupportStatus::Unsupported);
                }
                // Any row advertising native_send_resume=Supported must have a wired provider spec.
                if row.native_send_resume == SupportStatus::Supported {
                    assert!(
                        desc.capabilities.can_native_resume,
                        "provider {} advertises Supported row without can_native_resume",
                        desc.id
                    );
                    let mut probe = sample_summary(desc.id, desc.icon_id, true);
                    probe.origin = Some(row.origin);
                    probe.transport = Some(row.transport.to_string());
                    assert!(
                        provider.native_resume_spec(&probe).is_some(),
                        "provider {} {:?}/{} advertises Supported without native_resume_spec",
                        desc.id,
                        row.origin,
                        row.transport
                    );
                }
            }
        }

        for expected in [
            "codex",
            "claude-code",
            "antigravity",
            "codebuddy",
            "workbuddy",
            "openmausbot",
            "grok-bot",
            "dsh",
        ] {
            assert!(
                seen_providers.contains(expected),
                "missing expected registered provider {expected}"
            );
        }
    }

    #[test]
    fn origin_and_transport_negotiation_blocks_app_ide_and_refuses_silent_switch() {
        let reg = ExternalProviderRegistry::default_registry();

        // Codex CLI/app-server origin is supported.
        let mut codex_cli = sample_summary("codex", "Codex", true);
        codex_cli.origin = Some(SessionOrigin::CliAcp);
        codex_cli.transport = Some("codex-app-server".into());
        let ok_plan = reg
            .resolve_continue_plan_checked_for_transport(
                "codex",
                "codex",
                Some("resume"),
                Some("codex-app-server"),
                &codex_cli,
            )
            .expect("codex cli_acp resume should succeed");
        assert_eq!(ok_plan.mode, ContinueMode::Resume);
        assert!(ok_plan.bidirectional);
        assert_eq!(ok_plan.origin, Some(SessionOrigin::CliAcp));
        assert_eq!(ok_plan.transport.as_deref(), Some("codex-app-server"));

        // Requesting a different transport must fail instead of silently switching.
        let transport_err = reg
            .resolve_continue_plan_checked_for_transport(
                "codex",
                "codex",
                Some("resume"),
                Some("acp"),
                &codex_cli,
            )
            .expect_err("transport mismatch must fail");
        assert!(transport_err.contains("transport mismatch"));
        assert!(transport_err.contains("refusing silent transport switch"));

        // Omitting mode with a mismatched or unsupported transport must also fail (no silent fork).
        let auto_mismatch_err = reg
            .resolve_continue_plan_checked_for_transport(
                "codex",
                "codex",
                None,
                Some("acp"),
                &codex_cli,
            )
            .expect_err("omitted mode with mismatched transport must fail");
        assert!(auto_mismatch_err.contains("transport mismatch"));
        assert!(auto_mismatch_err.contains("refusing silent transport switch"));

        let mut codex_no_transport = codex_cli.clone();
        codex_no_transport.transport = None;
        let auto_unsupported_err = reg
            .resolve_continue_plan_checked_for_transport(
                "codex",
                "codex",
                None,
                Some("unknown-wire"),
                &codex_no_transport,
            )
            .expect_err("omitted mode with unsupported transport must fail");
        assert!(auto_unsupported_err.contains("unsupported transport"));

        // Explicit mode="fork" remains allowed even when a transport is supplied.
        let explicit_fork = reg
            .resolve_continue_plan_checked_for_transport(
                "codex",
                "codex",
                Some("fork"),
                Some("acp"),
                &codex_cli,
            )
            .expect("explicit fork should be allowed");
        assert_eq!(explicit_fork.mode, ContinueMode::Fork);

        // OriginTransportCapability must deserialize cleanly from JSON without 'static lifetime errors.
        let cap = ok_plan
            .capability
            .as_ref()
            .expect("ok_plan should include capability");
        let round_trip_json = serde_json::to_value(cap).expect("serialize capability");
        let round_trip: OriginTransportCapability =
            serde_json::from_value(round_trip_json).expect("deserialize capability");
        assert_eq!(&round_trip, cap);

        // Same provider with App/IDE origin must be explicitly blocked (-32002), never forked.
        let mut codex_ide = sample_summary("codex", "Codex", false);
        codex_ide.origin = Some(SessionOrigin::AppIde);
        codex_ide.transport = Some("codex-app-server".into());
        let ide_err = reg
            .resolve_continue_plan_checked_for_transport(
                "codex",
                "codex",
                Some("resume"),
                None,
                &codex_ide,
            )
            .expect_err("app_ide origin resume must be blocked");
        assert!(ide_err.contains("blocked"));
        assert!(ide_err.contains("-32002"));
        assert!(ide_err.contains("refusing silent fork"));

        // Antigravity App/IDE origin explicitly reports blocked (-32002).
        let mut agy_ide = sample_summary("antigravity", "Antigravity", false);
        agy_ide.origin = Some(SessionOrigin::AppIde);
        agy_ide.transport = Some("acp".into());
        let agy_err = reg
            .resolve_continue_plan_checked_for_transport(
                "antigravity",
                "antigravity",
                Some("resume"),
                Some("acp"),
                &agy_ide,
            )
            .expect_err("antigravity app_ide resume must be blocked");
        assert!(agy_err.contains("blocked"));
        assert!(agy_err.contains("-32002"));
    }

    #[test]
    fn matching_titles_with_distinct_native_ids_route_by_id_not_title() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let home = tmp.path();
        let codex_dir = home.join(".codex").join("sessions");
        fs::create_dir_all(&codex_dir).expect("mkdir codex");

        // Two disposable Codex sessions sharing the exact same human-readable title
        // but distinct native IDs and distinct origins (CLI/ACP vs App/IDE).
        let cli_file = codex_dir.join("rollout-cli.jsonl");
        let ide_file = codex_dir.join("rollout-ide.jsonl");
        fs::write(
            &cli_file,
            [
                json!({"type":"session_meta","payload":{"id":"codex-cli-a","origin":"cli"}}),
                json!({"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"Shared Disposable Title"}]}}),
            ]
            .iter()
            .map(Value::to_string)
            .collect::<Vec<_>>()
            .join("\n")
                + "\n",
        )
        .expect("write cli fixture");
        fs::write(
            &ide_file,
            [
                json!({"type":"session_meta","payload":{"id":"codex-ide-b","origin":"vscode-desktop"}}),
                json!({"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"Shared Disposable Title"}]}}),
            ]
            .iter()
            .map(Value::to_string)
            .collect::<Vec<_>>()
            .join("\n")
                + "\n",
        )
        .expect("write ide fixture");

        let reg = ExternalProviderRegistry::default_registry();
        let codex = reg.resolve("codex").expect("codex provider");
        let (sum_a, msgs_a) = codex
            .read_session(home, "codex-cli-a", None)
            .expect("read codex-cli-a");
        let (sum_b, msgs_b) = codex
            .read_session(home, "codex-ide-b", None)
            .expect("read codex-ide-b");

        assert_eq!(sum_a.title, sum_b.title);
        assert_ne!(sum_a.external_id, sum_b.external_id);
        assert_eq!(sum_a.origin, Some(SessionOrigin::CliAcp));
        assert_eq!(sum_b.origin, Some(SessionOrigin::AppIde));
        assert!(sum_a.can_native_resume);
        assert!(!sum_b.can_native_resume);
        assert_eq!(msgs_a.len(), 1);
        assert_eq!(msgs_b.len(), 1);

        let plan_a = reg
            .resolve_continue_plan_checked("codex", "codex", Some("resume"), &sum_a)
            .expect("cli row resumes");
        assert_eq!(plan_a.mode, ContinueMode::Resume);
        assert_eq!(
            plan_a.resume_spec.as_ref().unwrap().command,
            "codex resume codex-cli-a"
        );

        let err_b = reg
            .resolve_continue_plan_checked("codex", "codex", Some("resume"), &sum_b)
            .expect_err("ide row must be blocked");
        assert!(err_b.contains("-32002"));

        // Stale/non-existent native ID must never resolve by title.
        assert!(
            codex
                .read_session(home, "Shared Disposable Title", None)
                .is_none()
        );
        assert!(codex.read_session(home, "stale-native-id", None).is_none());
    }

    #[tokio::test]
    async fn forked_threads_under_shared_session_family_stay_isolated() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let home = tmp.path().to_path_buf();
        let codex_dir = home.join(".codex").join("sessions");
        let project = home.join("repo");
        fs::create_dir_all(&codex_dir).expect("mkdir codex");
        fs::create_dir_all(&project).expect("mkdir project");
        let codex_file = codex_dir.join("rollout-family.jsonl");
        let raw = [
            json!({"type":"session_meta","payload":{"id":"family-root","cwd":project,"origin":"cli"}}),
            json!({"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"Shared family prompt"}]}}),
        ]
        .iter()
        .map(Value::to_string)
        .collect::<Vec<_>>()
        .join("\n")
            + "\n";
        fs::write(&codex_file, &raw).expect("write codex family");

        let db_path = tmp.path().join("cuemesh.db");
        let store = Arc::new(cuemesh_persist::SqliteStore::open(&db_path).expect("open db"));
        store.migrate().await.expect("migrate");
        let exe = std::env::current_exe().expect("current exe");
        let manifest_json = json!({
            "apiVersion": "cuemesh.dev/v1",
            "kind": "Team",
            "metadata": {"name": "fork-control-test"},
            "agents": [{
                "id": "claude-dev",
                "type": "generic",
                "entrypoints": {
                    "acp": {
                        "protocol": "claude-cli",
                        "command": [exe]
                    }
                }
            }]
        });
        let manifests_dir = tmp.path().join("manifests");
        fs::create_dir_all(&manifests_dir).expect("mkdir manifests");
        fs::write(
            manifests_dir.join("cuemesh.json"),
            manifest_json.to_string(),
        )
        .expect("write manifest");
        let state = AppState::new(
            Directory::new(
                cuemesh_manifest::ManifestSet::load(&manifests_dir).expect("load manifests"),
            ),
            store.clone(),
            "local",
            "127.0.0.1:0",
            Some("owner-token".into()),
        )
        .expect("app state")
        .with_manifest_directory(manifests_dir);

        let headers = HeaderMap::new();
        let (_, Json(fork_a)) = continue_session_in_home(
            &state,
            &headers,
            home.clone(),
            "codex",
            "family-root",
            ContinueRequest {
                prompt: "Branch A unique turn".into(),
                target_backend: Some("claude-code".into()),
                mode: Some("fork".into()),
                transport: None,
                file_path: None,
                agent_id: None,
                plan_only: false,
            },
        )
        .await
        .expect("fork A");
        let (_, Json(fork_b)) = continue_session_in_home(
            &state,
            &headers,
            home,
            "codex",
            "family-root",
            ContinueRequest {
                prompt: "Branch B unique turn".into(),
                target_backend: Some("claude-code".into()),
                mode: Some("fork".into()),
                transport: None,
                file_path: None,
                agent_id: None,
                plan_only: false,
            },
        )
        .await
        .expect("fork B");

        let sid_a = fork_a["cuemesh_session"]["id"].as_str().unwrap();
        let sid_b = fork_b["cuemesh_session"]["id"].as_str().unwrap();
        assert_ne!(
            sid_a, sid_b,
            "forked branches must have distinct session/thread IDs"
        );
        assert_eq!(fork_a["plan"]["mode"], "fork");
        assert_eq!(fork_b["plan"]["mode"], "fork");
        assert_eq!(
            fork_a["run_context"]["forked_from"]["external_id"],
            "family-root"
        );
        assert_eq!(
            fork_b["run_context"]["forked_from"]["external_id"],
            "family-root"
        );

        // Source transcript remains untouched by both forks.
        assert_eq!(fs::read_to_string(&codex_file).unwrap(), raw);
    }

    #[test]
    fn classify_session_origin_distinguishes_app_server_and_avoids_substrings() {
        for raw in [
            "cli",
            "acp",
            "exec",
            "headless",
            "terminal",
            "app-server",
            "app_server",
            "codex_app_server",
            "codex-app-server",
            "vscode-cli",
        ] {
            assert_eq!(
                classify_session_origin(Some(raw), SessionOrigin::Unknown),
                SessionOrigin::CliAcp,
                "expected CliAcp for origin={raw}"
            );
        }

        for raw in [
            "desktop",
            "ide",
            "vscode",
            "vscode-desktop",
            "cursor",
            "app",
            "gui",
            "app_ide",
            "app-ide",
            "codex-app",
            "antigravity-ide",
        ] {
            assert_eq!(
                classify_session_origin(Some(raw), SessionOrigin::Unknown),
                SessionOrigin::AppIde,
                "expected AppIde for origin={raw}"
            );
        }

        for raw in ["wrapper", "override", "sidecar", "applied", "custom"] {
            assert_eq!(
                classify_session_origin(Some(raw), SessionOrigin::Unknown),
                SessionOrigin::Unknown,
                "substring should not misclassify origin={raw}"
            );
            assert_eq!(
                classify_session_origin(Some(raw), SessionOrigin::CliAcp),
                SessionOrigin::CliAcp,
                "substring should preserve default for origin={raw}"
            );
        }
    }

    #[test]
    fn delivery_assessment_distinguishes_all_required_states() {
        let reg = ExternalProviderRegistry::default_registry();

        // 1. Authorized native write (Codex CLI/ACP and Claude Code CLI/ACP).
        for (source, transport) in [("codex", "codex-app-server"), ("claude-code", "claude-cli")] {
            let mut cli = sample_summary(source, source, true);
            cli.origin = Some(SessionOrigin::CliAcp);
            cli.transport = Some(transport.into());
            let assessment = reg.assess_delivery(source, &cli, Some(transport), "local");
            assert_eq!(assessment.status, DeliveryStatus::AuthorizedNativeWrite);
            assert_eq!(assessment.provider, source);
            assert_eq!(assessment.origin, SessionOrigin::CliAcp);
            assert_eq!(assessment.transport.as_deref(), Some(transport));
            assert_eq!(assessment.native_thread_id, cli.external_id);
            assert_eq!(assessment.account_scope, "local");
            assert!(!assessment.same_thread_verified);
            assert_eq!(assessment.error_code, None);
        }

        // 2. Native read-only / unsupported (Antigravity App/IDE returns -32002, never verified).
        let mut agy_ide = sample_summary("antigravity", "Antigravity", false);
        agy_ide.origin = Some(SessionOrigin::AppIde);
        agy_ide.transport = Some("acp".into());
        let agy_assessment = reg.assess_delivery("antigravity", &agy_ide, Some("acp"), "local");
        assert_eq!(
            agy_assessment.status,
            DeliveryStatus::NativeReadOnlyUnsupported
        );
        assert_eq!(agy_assessment.provider, "antigravity");
        assert_eq!(agy_assessment.origin, SessionOrigin::AppIde);
        assert_eq!(agy_assessment.error_code, Some(-32002));
        assert!(!agy_assessment.same_thread_verified);
        assert!(agy_assessment.actionable_reason.contains("-32002"));

        // Transport mismatch is reported as native_read_only_unsupported without switching.
        let mut codex_cli = sample_summary("codex", "Codex", true);
        codex_cli.origin = Some(SessionOrigin::CliAcp);
        codex_cli.transport = Some("codex-app-server".into());
        let mismatch = reg.assess_delivery("codex", &codex_cli, Some("acp"), "local");
        assert_eq!(mismatch.status, DeliveryStatus::NativeReadOnlyUnsupported);
        assert!(!mismatch.same_thread_verified);
        assert!(
            mismatch
                .actionable_reason
                .contains("refusing silent transport switch")
        );

        // 3. Session not visible (exact native ID required; never falls back to title).
        let missing = reg.assess_session_not_visible("antigravity", "missing-id", "local");
        assert_eq!(missing.status, DeliveryStatus::SessionNotVisible);
        assert_eq!(missing.provider, "antigravity");
        assert_eq!(missing.native_thread_id, "missing-id");
        assert_eq!(missing.account_scope, "local");
        assert!(!missing.same_thread_verified);
        assert!(missing.actionable_reason.contains("title-based fallback"));

        // 4. Management service unavailable enum serializes stably for CLI/API consumers.
        assert_eq!(
            serde_json::to_value(DeliveryStatus::ManagementServiceUnavailable).unwrap(),
            json!("management_service_unavailable")
        );
    }

    #[tokio::test]
    async fn revoked_non_owner_account_cannot_assess_or_continue_external_sessions() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let db_path = tmp.path().join("cuemesh.db");
        let store = Arc::new(cuemesh_persist::SqliteStore::open(&db_path).expect("open db"));
        store.migrate().await.expect("migrate");
        let manifests_dir = tmp.path().join("manifests");
        fs::create_dir_all(&manifests_dir).expect("mkdir manifests");
        fs::write(
            manifests_dir.join("cuemesh.json"),
            json!({
                "apiVersion": "cuemesh.dev/v1",
                "kind": "Team",
                "metadata": {"name": "auth-check"},
                "agents": []
            })
            .to_string(),
        )
        .expect("write manifest");
        let state = AppState::new(
            Directory::new(
                cuemesh_manifest::ManifestSet::load(&manifests_dir).expect("load manifests"),
            ),
            store,
            "local",
            "127.0.0.1:0",
            Some("owner-token".into()),
        )
        .expect("app state")
        .with_accounts_directory(tmp.path().join("accounts"));
        state
            .accounts
            .create_account(
                "revoked-guest",
                None,
                std::collections::BTreeMap::new(),
                false,
            )
            .expect("create non-owner account");
        let guest_state = state
            .for_account_id("revoked-guest")
            .await
            .expect("scope to non-owner account");

        let err = continue_session_in_home(
            &guest_state,
            &HeaderMap::new(),
            tmp.path().to_path_buf(),
            "antigravity",
            "disposable-thread",
            ContinueRequest {
                prompt: "marker".into(),
                target_backend: Some("antigravity".into()),
                mode: Some("resume".into()),
                transport: Some("acp".into()),
                file_path: None,
                agent_id: None,
                plan_only: true,
            },
        )
        .await
        .expect_err("non-owner account must be rejected");
        assert!(matches!(err, ServerError::Forbidden));
    }

    #[tokio::test]
    async fn missing_native_session_http_error_preserves_delivery_assessment() {
        use axum::body::to_bytes;
        use axum::response::IntoResponse;

        let reg = ExternalProviderRegistry::default_registry();
        let miss = reg.assess_session_not_visible("antigravity", "missing-native-id", "local");
        let resp = ExternalHttpError::NotVisible {
            message: "session_not_visible: missing".into(),
            assessment: Box::new(miss),
        }
        .into_response();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
        let bytes = to_bytes(resp.into_body(), 16 * 1024)
            .await
            .expect("read error body");
        let body: Value = serde_json::from_slice(&bytes).expect("parse json");
        assert_eq!(body["delivery_assessment"]["status"], "session_not_visible");
        assert_eq!(
            body["delivery_assessment"]["native_thread_id"],
            "missing-native-id"
        );
        assert_eq!(body["delivery_assessment"]["account_scope"], "local");
        assert_eq!(body["delivery_assessment"]["same_thread_verified"], false);
    }

    fn authorized_dispatch() -> NativeDispatchRequest {
        NativeDispatchRequest {
            provider: "codex".into(),
            origin: SessionOrigin::CliAcp,
            transport: "codex-app-server".into(),
            account_scope: "disposable-test-account".into(),
            native_thread_id: "disposable-native-thread".into(),
            prompt: "SYNTHETIC-FIXTURE-MARKER".into(),
            authorization: DispatchAuthorization {
                instance_owner: true,
                explicit_target_grant: true,
                disposable_test_target: true,
                no_model_spend: true,
            },
        }
    }

    #[test]
    fn native_dispatch_admission_requires_supported_transport_authorization_and_identity() {
        let reg = ExternalProviderRegistry::default_registry();
        let req = authorized_dispatch();
        let receipt = assess_native_dispatch(&reg, &req).expect("admit offline fixture");
        assert_eq!(receipt.status, DeliveryStatus::AuthorizedNativeWrite);
        assert_eq!(receipt.provider, "codex");
        assert_eq!(receipt.native_thread_id, req.native_thread_id);
        assert_eq!(receipt.account_scope, req.account_scope);
        assert!(!receipt.same_thread_verified);
        assert_eq!(
            receipt.readback_contract,
            "exact_native_thread_turn_marker_plus_no_new_conversation"
        );
        assert_eq!(receipt.prompt_fingerprint.len(), 64);
        // Stable identity binding: any target, scope, or prompt change changes the fingerprint.
        let mut changed = req.clone();
        changed.native_thread_id = "other-thread".into();
        assert_ne!(
            receipt.prompt_fingerprint,
            assess_native_dispatch(&reg, &changed)
                .expect("admit")
                .prompt_fingerprint
        );

        let mut no_owner = req.clone();
        no_owner.authorization.instance_owner = false;
        assert_eq!(
            assess_native_dispatch(&reg, &no_owner)
                .expect_err("owner required")
                .code(),
            "missing_authorization"
        );
        let mut no_grant = req.clone();
        no_grant.authorization.explicit_target_grant = false;
        assert_eq!(
            assess_native_dispatch(&reg, &no_grant)
                .expect_err("target grant required")
                .code(),
            "missing_authorization"
        );
        let mut no_disposable = req.clone();
        no_disposable.authorization.disposable_test_target = false;
        assert_eq!(
            assess_native_dispatch(&reg, &no_disposable)
                .expect_err("disposable target required")
                .code(),
            "missing_authorization"
        );
        let mut with_spend = req.clone();
        with_spend.authorization.no_model_spend = false;
        assert_eq!(
            assess_native_dispatch(&reg, &with_spend)
                .expect_err("no model spend required")
                .code(),
            "missing_authorization"
        );
        let mut blank_target = req.clone();
        blank_target.native_thread_id = "  ".into();
        assert_eq!(
            assess_native_dispatch(&reg, &blank_target)
                .expect_err("stable target ID required")
                .code(),
            "invalid_target_identity"
        );
        let mut blank_prompt = req.clone();
        blank_prompt.prompt = String::new();
        assert_eq!(
            assess_native_dispatch(&reg, &blank_prompt)
                .expect_err("synthetic prompt required")
                .code(),
            "empty_prompt"
        );
    }

    #[test]
    fn native_dispatch_rejects_app_ide_sidecar_and_unknown_paths() {
        let reg = ExternalProviderRegistry::default_registry();
        let mut req = authorized_dispatch();
        req.origin = SessionOrigin::AppIde;
        let err = assess_native_dispatch(&reg, &req).expect_err("app/ide blocked");
        assert_eq!(err.code(), "unsupported_origin_transport");
        assert!(err.message().contains("code -32002"));

        let mut agy = authorized_dispatch();
        agy.provider = "antigravity".into();
        agy.origin = SessionOrigin::AppIde;
        agy.transport = "agentapi".into();
        let err = assess_native_dispatch(&reg, &agy).expect_err("sidecar not wired");
        assert_eq!(err.code(), "unsupported_origin_transport");
        assert!(err.message().contains("No capability row"));

        let mut workbuddy = authorized_dispatch();
        workbuddy.provider = "workbuddy".into();
        workbuddy.transport = "local-snapshot".into();
        assert_eq!(
            assess_native_dispatch(&reg, &workbuddy)
                .expect_err("fork-only rejected")
                .code(),
            "unsupported_origin_transport"
        );

        let mut unknown = authorized_dispatch();
        unknown.provider = "unknown-runtime".into();
        assert_eq!(
            assess_native_dispatch(&reg, &unknown)
                .expect_err("unknown provider rejected")
                .code(),
            "unsupported_provider"
        );
    }
}
