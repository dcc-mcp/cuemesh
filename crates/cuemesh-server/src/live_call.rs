//! Server-side Live Call control plane.
//!
//! Moves real-time voice negotiation, session binding, utterance delegation,
//! SSE event streaming, and voice-approval guardrails into CueMesh so any
//! frontend (desktop, web, mobile) can reuse phone-style voice calls while
//! inheriting the existing session's conversation history, memory, tools, and
//! approvals.

use super::*;
use std::future::Future;
use std::pin::Pin;
use tokio::sync::broadcast;

mod control;
mod controls;
mod echo;
mod execution;
mod lifecycle;
pub(crate) mod reconnect;
pub(super) use control::post_control;
mod target;
use target::DccTarget;
pub mod video;

const LIVE_CONFIG_SCOPE: &str = "live:config";
const DEFAULT_VOICE: &str = "juniper";
const DEFAULT_ALWAYS_UI: &[&str] = &["delete", "overwrite", "format", "publish", "payment"];

/// First Codex CLI release with the v3 WebRTC realtime protocol used by live
/// calls (`version: "v3"`, `transport: { type: "webrtc" }`). Upstream added it
/// in openai/codex#33261; the v3 startup path was validated against 0.145.0.
const MIN_CODEX_LIVE_CALL_VERSION: (u64, u64, u64) = (0, 145, 0);

/// Thread-scoped feature overrides for the ephemeral live-voice thread.
///
/// Codex releases before 0.153 gate `thread/realtime/start` on the thread's
/// `realtime_conversation` feature. Because a per-thread `features` map
/// replaces the user's global `[features]` table, the flag has to be restated
/// here rather than inherited from `[features]` in `config.toml`. Newer Codex
/// releases keep the key as a no-op compatibility setting.
const LIVE_THREAD_FEATURES: &[(&str, bool)] = &[
    ("realtime_conversation", true),
    ("shell_tool", false),
    ("apply_patch_freeform", false),
    ("unified_exec", false),
    ("web_search_request", false),
    ("web_search_cached", false),
    ("view_image", false),
];

/// Structured error codes returned by `/api/v1/live/*` so clients can show
/// actionable UI states (e.g. "Sign in to Codex" or "Gateway override").
#[derive(Debug, Clone)]
pub enum LiveCallError {
    TaskConflict(String),
    AuthRequired(String),
    /// The local Codex CLI predates the v3 WebRTC realtime protocol that live
    /// calls depend on. Users must upgrade their Codex installation.
    CodexTooOld(String),
    DccTargetChanged,
    Forbidden,
    ModelSelection {
        status: StatusCode,
        code: &'static str,
        message: &'static str,
        model: Option<String>,
        revision: u64,
    },
    ProviderMisconfigured(String),
    CallInProgress(String),
    BadOffer(String),
    RateLimited(String),
    NotFound(String),
    InvalidRequest(String),
    ServiceUnavailable(String),
    Upstream(String),
    LiveVideoUnsupportedVersion(String),
    LiveVideoInvalidRequest(String),
    LiveVideoForbiddenField(String),
    LiveVideoInvalidBinding(String),
    LiveVideoCodecRequired(String),
    LiveVideoProviderRequired(String),
    LiveVideoProviderMismatch(String),
    LiveVideoUnsupported(String),
    LiveVideoCodecMismatch(String),
    LiveVideoInactive(String),
    LiveVideoBindingExpired(String),
    LiveVideoBindingMismatch(String),
    LiveVideoRejected(String),
}

impl LiveCallError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::TaskConflict(_) => "task_conflict",
            Self::AuthRequired(_) => "auth_required",
            Self::CodexTooOld(_) => "codex_outdated",
            Self::DccTargetChanged => "dcc_target_changed",
            Self::Forbidden => "forbidden",
            Self::ModelSelection { code, .. } => code,
            Self::ProviderMisconfigured(_) => "provider_misconfigured",
            Self::CallInProgress(_) => "call_in_progress",
            Self::BadOffer(_) => "bad_offer",
            Self::RateLimited(_) => "rate_limited",
            Self::NotFound(_) => "not_found",
            Self::InvalidRequest(_) => "invalid_request",
            Self::ServiceUnavailable(_) => "service_unavailable",
            Self::Upstream(_) => "upstream_error",
            Self::LiveVideoUnsupportedVersion(_) => "live_video_unsupported_version",
            Self::LiveVideoInvalidRequest(_) => "live_video_invalid_request",
            Self::LiveVideoForbiddenField(_) => "live_video_forbidden_field",
            Self::LiveVideoInvalidBinding(_) => "live_video_invalid_binding",
            Self::LiveVideoCodecRequired(_) => "live_video_codec_required",
            Self::LiveVideoProviderRequired(_) => "live_video_provider_required",
            Self::LiveVideoProviderMismatch(_) => "live_video_provider_mismatch",
            Self::LiveVideoUnsupported(_) => "live_video_unsupported",
            Self::LiveVideoCodecMismatch(_) => "live_video_codec_mismatch",
            Self::LiveVideoInactive(_) => "live_video_inactive",
            Self::LiveVideoBindingExpired(_) => "live_video_binding_expired",
            Self::LiveVideoBindingMismatch(_) => "live_video_binding_mismatch",
            Self::LiveVideoRejected(_) => "live_video_rejected",
        }
    }

    pub fn status(&self) -> StatusCode {
        match self {
            Self::AuthRequired(_) => StatusCode::UNAUTHORIZED,
            Self::Forbidden => StatusCode::FORBIDDEN,
            Self::ModelSelection { status, .. } => *status,
            Self::CodexTooOld(_) => StatusCode::PRECONDITION_FAILED,
            Self::TaskConflict(_)
            | Self::ProviderMisconfigured(_)
            | Self::CallInProgress(_)
            | Self::DccTargetChanged
            | Self::LiveVideoProviderRequired(_)
            | Self::LiveVideoProviderMismatch(_)
            | Self::LiveVideoUnsupported(_)
            | Self::LiveVideoCodecMismatch(_)
            | Self::LiveVideoBindingExpired(_)
            | Self::LiveVideoBindingMismatch(_) => StatusCode::CONFLICT,
            Self::BadOffer(_) | Self::LiveVideoInactive(_) | Self::LiveVideoRejected(_) => {
                StatusCode::UNPROCESSABLE_ENTITY
            }
            Self::RateLimited(_) => StatusCode::TOO_MANY_REQUESTS,
            Self::NotFound(_) => StatusCode::NOT_FOUND,
            Self::InvalidRequest(_)
            | Self::LiveVideoUnsupportedVersion(_)
            | Self::LiveVideoInvalidRequest(_)
            | Self::LiveVideoForbiddenField(_)
            | Self::LiveVideoInvalidBinding(_)
            | Self::LiveVideoCodecRequired(_) => StatusCode::BAD_REQUEST,
            Self::ServiceUnavailable(_) => StatusCode::SERVICE_UNAVAILABLE,
            Self::Upstream(_) => StatusCode::BAD_GATEWAY,
        }
    }

    pub fn message(&self) -> &str {
        match self {
            Self::DccTargetChanged => "Select the active DCC instance and start a new call",
            Self::Forbidden => "owner authorization is required for this action",
            Self::ModelSelection { message, .. } => message,
            Self::TaskConflict(m)
            | Self::AuthRequired(m)
            | Self::CodexTooOld(m)
            | Self::ProviderMisconfigured(m)
            | Self::CallInProgress(m)
            | Self::BadOffer(m)
            | Self::RateLimited(m)
            | Self::NotFound(m)
            | Self::InvalidRequest(m)
            | Self::ServiceUnavailable(m)
            | Self::Upstream(m)
            | Self::LiveVideoUnsupportedVersion(m)
            | Self::LiveVideoInvalidRequest(m)
            | Self::LiveVideoForbiddenField(m)
            | Self::LiveVideoInvalidBinding(m)
            | Self::LiveVideoCodecRequired(m)
            | Self::LiveVideoProviderRequired(m)
            | Self::LiveVideoProviderMismatch(m)
            | Self::LiveVideoUnsupported(m)
            | Self::LiveVideoCodecMismatch(m)
            | Self::LiveVideoInactive(m)
            | Self::LiveVideoBindingExpired(m)
            | Self::LiveVideoBindingMismatch(m)
            | Self::LiveVideoRejected(m) => m,
        }
    }

    fn payload(&self) -> Value {
        let mut data = json!({"code": self.code(), "error": self.message()});
        if let Self::ModelSelection {
            model, revision, ..
        } = self
        {
            data["model"] = json!(model);
            data["modelRevision"] = json!(revision);
        }
        data
    }
}

impl IntoResponse for LiveCallError {
    fn into_response(self) -> Response {
        (self.status(), Json(self.payload())).into_response()
    }
}

impl From<ServerError> for LiveCallError {
    fn from(err: ServerError) -> Self {
        match err {
            ServerError::Persist(error) => error.into(),
            ServerError::Conflict(message) => Self::TaskConflict(message),
            ServerError::DccTargetChanged => Self::DccTargetChanged,
            ServerError::NotFound(m) | ServerError::Directory(DirectoryError::AgentNotFound(m)) => {
                Self::NotFound(m)
            }
            ServerError::InvalidRequest(m) => Self::InvalidRequest(m),
            ServerError::Unauthorized => Self::AuthRequired("unauthorized".into()),
            ServerError::Forbidden | ServerError::AccessDenied(_) => Self::Forbidden,
            other => Self::Upstream(other.to_string()),
        }
    }
}

impl From<DirectoryError> for LiveCallError {
    fn from(err: DirectoryError) -> Self {
        Self::NotFound(err.to_string())
    }
}

impl From<PersistError> for LiveCallError {
    fn from(err: PersistError) -> Self {
        match err {
            PersistError::Conflict(message) => Self::TaskConflict(message.into()),
            PersistError::NotFound(m) => Self::NotFound(m),
            PersistError::InvalidInput(m) => Self::InvalidRequest(m.to_string()),
            other => Self::Upstream(other.to_string()),
        }
    }
}

fn default_approval_mode_on_deserialize() -> String {
    "ui".into()
}

fn default_voice_max_risk() -> String {
    "read".into()
}

fn default_always_ui() -> Vec<String> {
    DEFAULT_ALWAYS_UI.iter().map(|s| (*s).to_owned()).collect()
}

/// Global live-call approval configuration stored in `live:config`.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct LiveApprovalConfig {
    /// `ui` | `voice` | `auto`
    #[serde(default = "default_approval_mode_on_deserialize")]
    pub mode: String,
    /// `none` | `read` | `write`
    #[serde(default = "default_voice_max_risk")]
    pub voice_max_risk: String,
    /// Operations that can never be approved by voice.
    #[serde(default = "default_always_ui")]
    pub always_ui: Vec<String>,
}

impl Default for LiveApprovalConfig {
    fn default() -> Self {
        Self {
            mode: "voice".into(),
            voice_max_risk: default_voice_max_risk(),
            always_ui: default_always_ui(),
        }
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct LiveConfig {
    pub approval: LiveApprovalConfig,
    /// Optional realtime speech transport model override (separate from the execution brain model).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub voice_model: Option<String>,
    /// Optional default voice persona (e.g. `juniper`, `alloy`, `coral`, `sage`, `shimmer`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub voice: Option<String>,
    /// Optional dedicated execution/brain model for voice-delegated turns; when unset, follows the
    /// active composer or agent model.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub execution_model: Option<String>,
    /// Optional dedicated reasoning effort for voice-delegated turns.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub execution_effort: Option<String>,
}

/// Response returned by `GET /api/v1/live/config`, adding optional read-only
/// `liveVideoV1` capability declarations without persisting them into settings.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct LiveConfigResponse {
    #[serde(flatten)]
    pub config: LiveConfig,
    #[serde(rename = "liveVideoV1", skip_serializing_if = "Option::is_none")]
    pub live_video_v1: Option<video::LiveVideoConfigV1>,
}

fn validate_optional_config_token(value: Option<&str>, field: &str) -> Result<(), LiveCallError> {
    if let Some(raw) = value {
        let trimmed = raw.trim();
        if trimmed.len() > 128 || trimmed.chars().any(char::is_control) {
            return Err(LiveCallError::InvalidRequest(format!(
                "{field} must be at most 128 printable characters"
            )));
        }
    }
    Ok(())
}

impl LiveConfig {
    fn validate(&self) -> Result<(), LiveCallError> {
        if !matches!(self.approval.mode.as_str(), "ui" | "voice" | "auto") {
            return Err(LiveCallError::InvalidRequest(
                "approval.mode must be one of: ui, voice, auto".into(),
            ));
        }
        if !matches!(
            self.approval.voice_max_risk.as_str(),
            "none" | "read" | "write"
        ) {
            return Err(LiveCallError::InvalidRequest(
                "approval.voice_max_risk must be one of: none, read, write".into(),
            ));
        }
        if self.approval.always_ui.len() > 64 {
            return Err(LiveCallError::InvalidRequest(
                "approval.always_ui must contain at most 64 entries".into(),
            ));
        }
        for item in &self.approval.always_ui {
            if item.trim().is_empty() || item.len() > 64 || item.chars().any(char::is_control) {
                return Err(LiveCallError::InvalidRequest(
                    "approval.always_ui entries must be 1..=64 printable characters".into(),
                ));
            }
        }
        validate_optional_config_token(self.voice_model.as_deref(), "voice_model")?;
        validate_optional_config_token(self.voice.as_deref(), "voice")?;
        validate_optional_config_token(self.execution_model.as_deref(), "execution_model")?;
        if let Some(ref effort) = self.execution_effort {
            let trimmed = effort.trim();
            if !trimmed.is_empty() && normalize_optional_effort(Some(trimmed)).is_none() {
                return Err(LiveCallError::InvalidRequest(
                    "execution_effort must be one of: none, minimal, low, medium, high, xhigh, max, ultra, persistent"
                        .into(),
                ));
            }
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ApprovalRisk {
    Read,
    Write,
    AlwaysUi,
}

impl ApprovalRisk {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Read => "read",
            Self::Write => "write",
            Self::AlwaysUi => "always_ui",
        }
    }
}

fn has_always_ui_marker(combined: &str, always_ui: &[String]) -> bool {
    if always_ui
        .iter()
        .any(|kw| !kw.trim().is_empty() && combined.contains(&kw.trim().to_lowercase()))
    {
        return true;
    }
    const ELEVATED_UI_ONLY_MARKERS: &[&str] = &[
        "elevated permissions",
        "permissions:",
        "open url:",
        "confirm external url",
        "transmit",
        "send",
        "upload",
        "export",
    ];
    ELEVATED_UI_ONLY_MARKERS
        .iter()
        .any(|marker| combined.contains(marker))
}

fn has_write_keyword(combined: &str) -> bool {
    const WRITE_KEYWORDS: &[&str] = &[
        "write", "edit", "modify", "create", "save", "exec", "command", "bash", "shell", "install",
        "commit", "push", "patch", "apply", "update", "move", "rename",
    ];
    WRITE_KEYWORDS.iter().any(|kw| combined.contains(kw))
}

pub fn classify_approval_risk(title: &str, detail: &str, always_ui: &[String]) -> ApprovalRisk {
    let combined = format!("{title} {detail}").to_lowercase();
    if has_always_ui_marker(&combined, always_ui) {
        return ApprovalRisk::AlwaysUi;
    }
    if has_write_keyword(&combined) {
        return ApprovalRisk::Write;
    }
    // A presentation title alone is never an authoritative capability risk;
    // untyped, ambiguous, or mixed requests require explicit UI confirmation.
    ApprovalRisk::AlwaysUi
}

pub fn classify_pending_approval_risk(
    title: &str,
    detail: &str,
    verified_read_only: bool,
    always_ui: &[String],
) -> ApprovalRisk {
    let combined = format!("{title} {detail}").to_lowercase();
    if has_always_ui_marker(&combined, always_ui) {
        return ApprovalRisk::AlwaysUi;
    }
    if has_write_keyword(&combined) {
        return ApprovalRisk::Write;
    }
    if verified_read_only {
        return ApprovalRisk::Read;
    }
    ApprovalRisk::AlwaysUi
}

pub fn voice_may_approve(config: &LiveApprovalConfig, risk: ApprovalRisk) -> bool {
    if risk == ApprovalRisk::AlwaysUi {
        return false;
    }
    match config.mode.as_str() {
        "ui" => false,
        "auto" => true,
        "voice" => match config.voice_max_risk.as_str() {
            "none" => false,
            "read" => risk == ApprovalRisk::Read,
            "write" => matches!(risk, ApprovalRisk::Read | ApprovalRisk::Write),
            _ => false,
        },
        _ => false,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum VoiceApprovalIntent {
    Approve,
    Deny,
    Other,
}

fn parse_voice_approval_intent(text: &str) -> VoiceApprovalIntent {
    let normalized = text
        .trim()
        .trim_end_matches(['.', '!', '?', '。', '！', '？', ',', '，'])
        .to_lowercase();
    const APPROVE: &[&str] = &[
        "yes",
        "approve",
        "approved",
        "allow",
        "confirm",
        "ok",
        "okay",
        "go ahead",
        "proceed",
        "grant",
        "authorize",
        "i authorize",
        "i approve",
        "确定",
        "确认",
        "同意",
        "允许",
        "批准",
        "可以",
        "好的",
        "放行",
        "授权",
        "授权给你",
        "我授权给你",
        "给你授权",
        "批准执行",
        "同意执行",
        "允许执行",
    ];
    const DENY: &[&str] = &[
        "no",
        "deny",
        "reject",
        "cancel",
        "stop",
        "abort",
        "don't",
        "do not",
        "拒绝",
        "取消",
        "不同意",
        "不允许",
        "停止",
        "别做",
        "不授权",
        "不同意执行",
        "不允许执行",
        "暂不批准执行",
        "不要执行",
        "别执行",
        "不批准",
        "don't approve",
        "do not approve",
        "hold off",
    ];
    if APPROVE.iter().any(|phrase| normalized == *phrase) {
        return VoiceApprovalIntent::Approve;
    }
    if DENY.iter().any(|phrase| normalized == *phrase) {
        return VoiceApprovalIntent::Deny;
    }
    VoiceApprovalIntent::Other
}

/// Request payload for `POST /api/v1/live/sessions`.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct CreateLiveSessionRequest {
    pub sdp: String,
    /// Fresh 32-byte client secret in lowercase hex, retained only as a scoped digest.
    #[serde(default)]
    start_proof: Option<lifecycle::StartProof>,
    /// After an ambiguous start, present the old proof with a new proof and SDP.
    #[serde(default)]
    previous_start_proof: Option<lifecycle::StartProof>,
    #[serde(default)]
    reconnect_greeting: bool,
    #[serde(default)]
    dcc_target: Option<DccTarget>,
    #[serde(default)]
    pub session_id: Option<String>,
    #[serde(default)]
    pub agent_id: Option<String>,
    #[serde(default)]
    pub voice: Option<String>,
    /// Optional realtime speech transport model override (separate from the execution brain `model`).
    #[serde(default)]
    pub voice_model: Option<String>,
    #[serde(default)]
    pub provider: Option<String>,
    #[serde(default)]
    pub source: Option<String>,
    /// Optional caller-supplied pre-call context (e.g. active DCC scene,
    /// workspace path, or extra instructions) injected before the call connects.
    #[serde(default)]
    pub context: Option<String>,
    /// When true, cleanly closes any existing active call on the same session
    /// instead of failing with `409 call_in_progress`.
    #[serde(default)]
    pub replace_existing: bool,
    /// Optional execution/brain model override selected in the client composer
    /// (forwarded into every delegated CueMesh turn while WebRTC audio remains
    /// on the realtime speech transport).
    #[serde(default)]
    pub model: Option<String>,
    /// Optional reasoning effort override (`low` | `medium` | `high` | `xhigh`).
    #[serde(default)]
    pub effort: Option<String>,
    /// Optional permission mode override (`auto` | `approval` | `workspace-write` | `danger-full-access` | `read-only`).
    #[serde(default)]
    pub permission_mode: Option<String>,
    /// Optional `liveVideo` v1 negotiation descriptor sent alongside SDP.
    #[serde(default)]
    pub live_video: Option<Value>,
}

/// Request payload for `PATCH /api/v1/live/sessions/{call_id}` to hot-swap
/// the executing brain model, effort, or permission mode mid-call, or send
/// `liveVideo` share controls (`pause`/`stop`/`revoke`/`expire`/`disconnect`),
/// without interrupting the WebRTC audio transport.
#[derive(Debug, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub(super) struct UpdateLiveSessionRequest {
    #[serde(flatten)]
    options: execution::Changes,
    #[serde(default, alias = "voice_model", deserialize_with = "field_present")]
    voice_model: bool,
    #[serde(default, deserialize_with = "field_present")]
    voice: bool,
    #[serde(default)]
    pub live_video: Option<Value>,
}

// Even an explicit null would ask to reset an already negotiated transport.
fn field_present<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<bool, D::Error> {
    serde::de::IgnoredAny::deserialize(deserializer).map(|_| true)
}

/// Request payload for `POST /api/v1/live/sessions/{call_id}/utterances`.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct UtteranceRequest {
    pub text: String,
    pub utterance_id: String,
    #[serde(default)]
    notification: Option<cuemesh_core::notification::NotificationPolicy>,
    #[serde(default, alias = "user_task")]
    user_task: Option<user_tasks::RequestHint>,
    #[serde(default)]
    background: bool,
    #[serde(default = "default_true")]
    addressed_to_agent: bool,
    #[serde(default = "default_true")]
    pub r#final: bool,
    #[serde(flatten)]
    options: execution::Changes,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Deserialize)]
pub(super) struct LiveEventsQuery {
    pub after: Option<u64>,
}

/// A single sequenced SSE event emitted for a live call.
#[derive(Clone, Debug, Serialize)]
pub struct LiveEvent {
    pub seq: u64,
    pub event: String,
    pub data: Value,
}

/// Negotiation request handed to an upstream voice provider backend.
#[derive(Clone)]
pub struct NegotiateRequest {
    provider_end: mpsc::Sender<lifecycle::End>,
    pub(crate) account: std::sync::Weak<crate::accounts::AccountScope>,
    pub(crate) launch: crate::agent_env::Launch,
    pub offer_sdp: String,
    pub provider: String,
    pub voice: String,
    pub voice_model: Option<String>,
    pub session_id: String,
    pub system_prompt: String,
    /// Sanitized optional video negotiation request (zero handles/secrets).
    pub live_video: Option<video::LiveVideoNegotiation>,
}

impl std::fmt::Debug for NegotiateRequest {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("NegotiateRequest")
            .field("has_video", &self.live_video.is_some())
            .finish_non_exhaustive()
    }
}

impl NegotiateRequest {
    fn realtime_key(&self) -> Option<String> {
        crate::model_api::resolve_env_secret(self.account.upgrade()?.as_ref(), "OPENAI_API_KEY")
    }
}

/// Result returned by a successfully negotiated upstream voice provider.
pub struct NegotiatedUpstream {
    pub provider: String,
    pub answer_sdp: String,
    pub voice: String,
    pub handle: Arc<dyn LiveUpstreamHandle>,
    /// Optional server-side user-transcript stream (e.g. from `codex app-server`
    /// `thread/realtime/transcript/done` notifications) so delegation works even
    /// when the client data channel doesn't emit a final-transcript frame.
    pub server_utterances: Option<mpsc::UnboundedReceiver<String>>,
    /// Optional accepted video negotiation echo from the upstream adapter.
    pub live_video: Option<video::LiveVideoAccepted>,
    /// Optional upstream video event stream filtered by active `(shareId, generation)`.
    pub server_video_events: Option<mpsc::UnboundedReceiver<video::LiveVideoPeerEvent>>,
}

/// Uniform control surface over any upstream voice runtime (Codex realtime,
/// Gemini Live, OpenAI Realtime, or a test double).
pub trait LiveUpstreamHandle: Send + Sync {
    /// Metadata for the next non-empty item on the legacy transcript stream.
    fn take_transcript_id(&self) -> Option<String> {
        None
    }

    fn append_speech(&self, text: String) -> Pin<Box<dyn Future<Output = bool> + Send + '_>>;
    fn append_text(&self, _text: String) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(async {})
    }
    /// Pause the negotiated video share without tearing down audio or runs.
    /// Returns `true` when the peer explicitly acknowledged the pause.
    fn pause_video(
        &self,
        _share_id: String,
        _generation: u64,
    ) -> Pin<Box<dyn Future<Output = bool> + Send + '_>> {
        Box::pin(async { false })
    }
    /// Stop the negotiated video share and invalidate its generation on the peer.
    /// Returns `true` when the peer explicitly acknowledged closure.
    fn stop_video(
        &self,
        _share_id: String,
        _generation: u64,
        _reason: String,
    ) -> Pin<Box<dyn Future<Output = bool> + Send + '_>> {
        Box::pin(async { false })
    }
    fn stop(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>>;
}

/// Prewarm request handed to an upstream voice provider backend.
#[derive(Clone)]
pub struct PrewarmRequest {
    pub(crate) launch: crate::agent_env::Launch,
}

/// Factory that runs preflight + provider negotiation for a new live call.
pub trait LiveCallBackend: Send + Sync {
    /// Optional `liveVideoV1` capability matrix. Returning `None` omits
    /// `liveVideoV1` from `GET /api/v1/live/config`, meaning live video is not
    /// advertised by this server/backend.
    fn live_video_capabilities(&self) -> Option<video::LiveVideoConfigV1> {
        None
    }
    /// Best-effort prewarm for an upstream voice runtime (e.g. spawning and
    /// preflight-checking a standby `codex app-server` before the user dials).
    fn prewarm<'a>(
        &'a self,
        _req: PrewarmRequest,
    ) -> Pin<Box<dyn Future<Output = Result<bool, LiveCallError>> + Send + 'a>> {
        Box::pin(async { Ok(false) })
    }
    /// Terminate any idle prewarmed upstream processes on server shutdown.
    fn shutdown<'a>(&'a self) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async {})
    }
    fn negotiate<'a>(
        &'a self,
        req: NegotiateRequest,
    ) -> Pin<Box<dyn Future<Output = Result<NegotiatedUpstream, LiveCallError>> + Send + 'a>>;
}

/// Codex preflight evaluation extracted as a pure function for unit testing.
///
/// Since `thread/start` explicitly sets `modelProvider: "openai"`, a local
/// `model_provider` (e.g. `magpie`) or `openai_base_url` in `~/.codex/config.toml`
/// does NOT prevent ChatGPT subscription live voice from routing to OpenAI's
/// realtime endpoint. Upfront preflight therefore only requires a ChatGPT
/// subscription login; if a gateway genuinely intercepts and 404s the realtime
/// handshake, `wait_for_sdp` classifies it as `provider_misconfigured`.
pub fn evaluate_codex_preflight(account: &Value, _config: &Value) -> Result<(), LiveCallError> {
    let account_type = account
        .get("account")
        .and_then(|a| a.get("type"))
        .and_then(Value::as_str);
    if account_type != Some("chatgpt") {
        let msg = match account_type {
            None => "Codex is not signed in. Sign in with a ChatGPT subscription (`codex login`) to use live voice.",
            Some(other) => {
                return Err(LiveCallError::AuthRequired(format!(
                    "Codex live voice requires a ChatGPT subscription account (current account type: {other})."
                )));
            }
        };
        return Err(LiveCallError::AuthRequired(msg.into()));
    }
    Ok(())
}

/// Extract the Codex CLI version from an app-server `initialize` response's
/// `userAgent`. Codex formats it as
/// `<originator>/<codex-version> (<os>) ...`; the leading token is enough.
fn parse_codex_user_agent_version(user_agent: &str) -> Option<(u64, u64, u64)> {
    let product = user_agent.split_whitespace().next()?;
    let version = product.rsplit_once('/')?.1;
    let mut parts = version.split('.');
    let major = parts.next()?.parse().ok()?;
    let minor = parts.next()?.parse().ok()?;
    let patch = parts.next()?.split('-').next()?.parse().ok()?;
    Some((major, minor, patch))
}

fn codex_live_call_unsupported_error() -> LiveCallError {
    LiveCallError::CodexTooOld(format!(
        "Codex CLI is too old for live calls: live voice needs the v3 WebRTC realtime API \
         (Codex CLI {}.{}.{} or newer). Run `npm install -g @openai/codex@latest` (or update \
         your Codex installation), then restart DCC Buddy.",
        MIN_CODEX_LIVE_CALL_VERSION.0, MIN_CODEX_LIVE_CALL_VERSION.1, MIN_CODEX_LIVE_CALL_VERSION.2
    ))
}

/// Translate the failures an old Codex CLI reports for the v3 realtime API
/// into one actionable error instead of the raw JSON-RPC message.
fn codex_realtime_start_error(method: &str, message: &str) -> Option<LiveCallError> {
    if method != "thread/realtime/start" {
        return None;
    }
    let lower = message.to_ascii_lowercase();
    (message.contains("does not support realtime conversation")
        || lower.contains("method not found")
        || lower.contains("unknown method"))
    .then(codex_live_call_unsupported_error)
}

/// Classify a Codex app-server JSON-RPC error response. The realtime-start
/// capability failure is checked first because the legacy message embeds the
/// thread UUID, which can coincidentally contain "401" or "429".
fn codex_rpc_error(method: &str, message: &str) -> LiveCallError {
    if let Some(error) = codex_realtime_start_error(method, message) {
        return error;
    }
    if message.contains("429") || message.to_lowercase().contains("rate limit") {
        return LiveCallError::RateLimited(message.to_owned());
    }
    if message.contains("401") || message.to_lowercase().contains("unauthorized") {
        return LiveCallError::AuthRequired(message.to_owned());
    }
    LiveCallError::Upstream(format!("{method}: {message}"))
}

const STANDBY_CODEX_TTL: Duration = Duration::from_secs(600);

/// Voice-only `codex app-server` flags: live voice threads disable all tools
/// via `LIVE_THREAD_FEATURES`, so skip loading user MCP servers, plugins,
/// apps, hooks, and project docs to cut process startup latency by several seconds.
const LIVE_CODEX_APP_SERVER_ARGS: &[&str] = &[
    "app-server",
    "-c",
    "notify=[]",
    "-c",
    "mcp_servers={}",
    "-c",
    "plugins={}",
    "-c",
    "project_doc_max_bytes=0",
    "-c",
    "features.hooks=false",
    "-c",
    "features.plugins=false",
    "-c",
    "features.apps=false",
];

fn codex_auth_mtime(home: Option<&std::path::Path>) -> Option<std::time::SystemTime> {
    let dir = home
        .map(|h| h.join(".codex"))
        .or_else(|| {
            std::env::var_os("CODEX_HOME")
                .filter(|v| !v.is_empty())
                .map(std::path::PathBuf::from)
        })
        .or_else(|| {
            std::env::var_os("USERPROFILE")
                .or_else(|| std::env::var_os("HOME"))
                .map(|p| std::path::PathBuf::from(p).join(".codex"))
        })?;
    std::fs::metadata(dir.join("auth.json"))
        .ok()?
        .modified()
        .ok()
}

struct StandbyCodexLive {
    home: Option<std::path::PathBuf>,
    protected_tokens: Vec<String>,
    auth_mtime: Option<std::time::SystemTime>,
    spawned_at: std::time::Instant,
    proc: CodexLiveRpc,
}

impl StandbyCodexLive {
    fn matches_launch(&self, launch: &agent_env::Launch) -> bool {
        let launch_home = launch.home.as_ref().map(|h| h.home.clone());
        let launch_auth_mtime = codex_auth_mtime(launch_home.as_deref());
        self.home == launch_home
            && self.protected_tokens == launch.protected_tokens
            && self.auth_mtime == launch_auth_mtime
    }

    async fn kill(mut self) {
        drop(self.proc.stdin);
        let _ = self.proc.child.kill().await;
    }
}

/// Default production backend: prefers Codex subscription WebRTC, then falls
/// back to user-supplied Gemini / OpenAI keys when `provider == "auto"`.
#[derive(Default)]
pub struct DefaultLiveCallBackend {
    standby: Arc<Mutex<Option<StandbyCodexLive>>>,
    prewarming: Arc<Mutex<()>>,
    shutting_down: Arc<std::sync::atomic::AtomicBool>,
}

impl DefaultLiveCallBackend {
    async fn spawn_codex_rpc(launch: &agent_env::Launch) -> Result<CodexLiveRpc, LiveCallError> {
        let program = runtime_discovery::find_command("codex").ok_or_else(|| {
            LiveCallError::AuthRequired(
                "Codex CLI is not installed or not on PATH; cannot start Codex live voice.".into(),
            )
        })?;
        let mut cmd = runtime_discovery::runtime_command(&program.to_string_lossy());
        launch.configure_base(&mut cmd)?;
        // Strip API-key overrides so Codex uses the ChatGPT subscription.
        cmd.env_remove("OPENAI_API_KEY")
            .env_remove("CODEX_API_KEY")
            .env_remove("CODEX_CHATGPT_TOKEN");
        cmd.args(LIVE_CODEX_APP_SERVER_ARGS)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::null());

        // Spawn inside a contained process tree (Win32 kill-on-close Job Object / Unix process
        // group) so dropping the handle or exiting the host immediately reaps `cmd -> node -> codex`
        // grandchildren without leaving orphaned voice processes behind.
        let mut child = cuemesh_lifecycle::ContainedChild::spawn(&mut cmd).map_err(|e| {
            LiveCallError::Upstream(format!("failed to spawn codex app-server: {e}"))
        })?;
        let stdin = child
            .take_stdin()
            .ok_or_else(|| LiveCallError::Upstream("codex stdin unavailable".into()))?;
        let stdout = child
            .take_stdout()
            .ok_or_else(|| LiveCallError::Upstream("codex stdout unavailable".into()))?;

        let mut proc = CodexLiveRpc {
            child,
            stdin,
            stdout: BufReader::new(stdout),
            next_id: 1,
        };

        let initialize = proc
            .call(
                "initialize",
                json!({
                    "clientInfo": {
                        "name": "cuemesh-live",
                        "title": "CueMesh Live",
                        "version": env!("CARGO_PKG_VERSION")
                    },
                    "capabilities": {
                        "experimentalApi": true,
                        "requestAttestation": false
                    }
                }),
            )
            .await?;
        proc.notify("initialized", json!({})).await?;

        if let Some(version) = initialize
            .get("userAgent")
            .and_then(Value::as_str)
            .and_then(parse_codex_user_agent_version)
        {
            if version < MIN_CODEX_LIVE_CALL_VERSION {
                return Err(LiveCallError::CodexTooOld(format!(
                    "Codex CLI {}.{}.{} is too old for live calls. Live voice needs the v3 \
                     WebRTC realtime API added in Codex CLI {}.{}.{}; run `npm install -g \
                     @openai/codex@latest` (or update your Codex installation), then restart \
                     DCC Buddy.",
                    version.0,
                    version.1,
                    version.2,
                    MIN_CODEX_LIVE_CALL_VERSION.0,
                    MIN_CODEX_LIVE_CALL_VERSION.1,
                    MIN_CODEX_LIVE_CALL_VERSION.2
                )));
            }
        }

        // Upfront preflight: distinguish auth_required vs provider_misconfigured
        // BEFORE attempting thread/realtime/start.
        let account = proc
            .call("account/read", json!({ "refreshToken": false }))
            .await?;
        let config = proc
            .call("config/read", json!({ "includeLayers": false }))
            .await?;
        evaluate_codex_preflight(&account, &config)?;
        Ok(proc)
    }

    async fn prewarm_codex_slot(
        standby: Arc<Mutex<Option<StandbyCodexLive>>>,
        prewarming: Arc<Mutex<()>>,
        shutting_down: Arc<std::sync::atomic::AtomicBool>,
        launch: agent_env::Launch,
    ) -> Result<bool, LiveCallError> {
        if shutting_down.load(std::sync::atomic::Ordering::SeqCst) {
            return Ok(false);
        }
        let Ok(_guard) = prewarming.try_lock() else {
            return Ok(false);
        };
        {
            let guard = standby.lock().await;
            if let Some(existing) = guard.as_ref() {
                if existing.matches_launch(&launch)
                    && existing.spawned_at.elapsed() < STANDBY_CODEX_TTL / 2
                {
                    return Ok(true);
                }
            }
        }
        let home = launch.home.as_ref().map(|h| h.home.clone());
        let auth_mtime = codex_auth_mtime(home.as_deref());
        let proc = Self::spawn_codex_rpc(&launch).await?;
        let candidate = StandbyCodexLive {
            auth_mtime,
            home,
            protected_tokens: launch.protected_tokens.clone(),
            spawned_at: std::time::Instant::now(),
            proc,
        };
        if shutting_down.load(std::sync::atomic::Ordering::SeqCst) {
            candidate.kill().await;
            return Ok(false);
        }
        let old = {
            let mut guard = standby.lock().await;
            if shutting_down.load(std::sync::atomic::Ordering::SeqCst) {
                drop(guard);
                candidate.kill().await;
                return Ok(false);
            }
            guard.replace(candidate)
        };
        if let Some(stale) = old {
            stale.kill().await;
        }
        Ok(true)
    }

    async fn take_standby(&self, launch: &agent_env::Launch) -> Option<CodexLiveRpc> {
        let taken = self.standby.lock().await.take()?;
        if taken.matches_launch(launch) && taken.spawned_at.elapsed() < STANDBY_CODEX_TTL {
            Some(taken.proc)
        } else {
            taken.kill().await;
            None
        }
    }

    fn refill_standby_in_background(&self, launch: agent_env::Launch) {
        if self.shutting_down.load(std::sync::atomic::Ordering::SeqCst) {
            return;
        }
        let standby = self.standby.clone();
        let prewarming = self.prewarming.clone();
        let shutting_down = self.shutting_down.clone();
        tokio::spawn(async move {
            let _ = Self::prewarm_codex_slot(standby, prewarming, shutting_down, launch).await;
        });
    }

    async fn start_codex_realtime_on(
        mut proc: CodexLiveRpc,
        req: &NegotiateRequest,
    ) -> Result<NegotiatedUpstream, LiveCallError> {
        let mut features = serde_json::Map::new();
        for (name, enabled) in LIVE_THREAD_FEATURES {
            features.insert((*name).to_owned(), json!(enabled));
        }
        let thread = proc
            .call(
                "thread/start",
                json!({
                    "ephemeral": true,
                    "environments": [],
                    "sandbox": "read-only",
                    "approvalPolicy": "never",
                    "modelProvider": "openai",
                    "developerInstructions": req.system_prompt,
                    "config": { "features": features },
                }),
            )
            .await?;
        let thread_id = thread["thread"]["id"]
            .as_str()
            .ok_or_else(|| {
                LiveCallError::Upstream("codex thread/start returned no thread id".into())
            })?
            .to_owned();

        let voice_session_id = format!("live_{}", Uuid::new_v4().simple());
        let mut realtime_start = json!({
            "threadId": thread_id,
            "outputModality": "audio",
            "version": "v3",
            "voice": req.voice,
            "voiceSessionId": voice_session_id,
            "includeStartupContext": false,
            "clientManagedHandoffs": true,
            "transport": {
                "type": "webrtc",
                "sdp": req.offer_sdp,
            },
            "prompt": req.system_prompt
        });
        if let Some(ref vm) = req.voice_model {
            realtime_start["model"] = json!(vm);
        }
        proc.call("thread/realtime/start", realtime_start).await?;

        // Codex v3 delivers the SDP answer asynchronously via `thread/realtime/sdp`
        // and confirms startup via `thread/realtime/started`.
        let answer_sdp = proc.wait_for_sdp(&thread_id).await?;

        let CodexLiveRpc {
            child,
            stdin,
            stdout,
            next_id,
        } = proc;
        let (utt_rx, transcript_ids) = Self::read_codex_events(stdout, req, &thread_id);
        let handle = Arc::new(CodexLiveHandle {
            transcript_ids,
            session_id: req.session_id.clone(),
            thread_id,
            writer: Mutex::new(Some(CodexLiveWriter { stdin, next_id })),
            child: Mutex::new(Some(child)),
        });

        Ok(NegotiatedUpstream {
            provider: "codex".into(),
            answer_sdp,
            voice: req.voice.clone(),
            handle,
            server_utterances: Some(utt_rx),
            live_video: None,
            server_video_events: None,
        })
    }

    async fn negotiate_codex(
        &self,
        req: &NegotiateRequest,
    ) -> Result<NegotiatedUpstream, LiveCallError> {
        if let Some(standby_proc) = self.take_standby(&req.launch).await {
            match Self::start_codex_realtime_on(standby_proc, req).await {
                Ok(negotiated) => {
                    self.refill_standby_in_background(req.launch.clone());
                    return Ok(negotiated);
                }
                Err(LiveCallError::Upstream(_) | LiveCallError::AuthRequired(_)) => {
                    // Standby process closed, broke, or lost auth before completing
                    // negotiation; transparently fall back to a fresh cold process.
                }
                Err(err) => return Err(err),
            }
        }
        let proc = Self::spawn_codex_rpc(&req.launch).await?;
        let negotiated = Self::start_codex_realtime_on(proc, req).await?;
        self.refill_standby_in_background(req.launch.clone());
        Ok(negotiated)
    }

    // Closure must not wait behind a pending transcript or depend on a WebRTC callback.
    fn read_codex_events(
        mut stdout: impl tokio::io::AsyncBufRead + Unpin + Send + 'static,
        req: &NegotiateRequest,
        thread_id: &str,
    ) -> (mpsc::UnboundedReceiver<String>, reconnect::TranscriptIds) {
        let (utt_tx, utt_rx) = mpsc::unbounded_channel::<String>();
        let transcript_ids = reconnect::TranscriptIds::default();
        let source_ids = transcript_ids.clone();
        let pump_thread_id = thread_id.to_owned();
        let pump_session_id = req.session_id.clone();
        let provider_end = req.provider_end.clone();
        tokio::spawn(async move {
            let reason = loop {
                let mut raw = String::new();
                match stdout.read_line(&mut raw).await {
                    Ok(0) | Err(_) => break lifecycle::End::Transport,
                    Ok(_) => {}
                }
                context_budget::append_wire_frame(&pump_session_id, "rx-live", &raw);
                let Ok(frame) = serde_json::from_str::<Value>(&raw) else {
                    continue;
                };
                if frame.get("method").is_none() && frame.get("error").is_some() {
                    context_budget::append_wire_frame(&pump_session_id, "rx-live-err", &raw);
                    continue;
                }
                let Some(method) = frame.get("method").and_then(Value::as_str) else {
                    continue;
                };
                let params = frame.get("params").unwrap_or(&Value::Null);
                if let Some(tid) = params.get("threadId").and_then(Value::as_str) {
                    if tid != pump_thread_id {
                        continue;
                    }
                }
                if method == "thread/realtime/transcript/delta" && params["role"] == "user" {
                    // The first partial speech signal only yields the greeting.
                    let _ = utt_tx.send(String::new());
                } else if method == "thread/realtime/transcript/done" {
                    let role = params.get("role").and_then(Value::as_str).unwrap_or("");
                    let text = params
                        .get("text")
                        .or_else(|| params.get("delta"))
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .unwrap_or("");
                    if role == "user" && !text.is_empty() {
                        source_ids.send(&utt_tx, text, params);
                    }
                } else if method == "thread/realtime/item/completed" {
                    // Codex realtime v3 canonical timeline commits user speech and explicit
                    // task handoffs via `turnInputAccepted` and `transcriptSegment`.
                    let item = params.get("item").unwrap_or(&Value::Null);
                    let item_type = item.get("type").and_then(Value::as_str).unwrap_or("");
                    let text = match item_type {
                        "turnInputAccepted" | "sessionInputSaved" => {
                            item.get("input").and_then(Value::as_str).map(str::trim)
                        }
                        "transcriptSegment"
                            if item.get("role").and_then(Value::as_str) == Some("user") =>
                        {
                            item.get("text").and_then(Value::as_str).map(str::trim)
                        }
                        _ => None,
                    };
                    if let Some(t) = text.filter(|s| !s.is_empty()) {
                        source_ids.send(&utt_tx, t, item);
                    }
                } else if method == "thread/realtime/handoffRequested"
                    || method == "thread/realtime/handoff"
                {
                    let text = params
                        .get("inputTranscript")
                        .or_else(|| params.get("prompt"))
                        .or_else(|| params.get("text"))
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .unwrap_or("");
                    if !text.is_empty() {
                        source_ids.send(&utt_tx, text, params);
                    }
                } else if method == "thread/realtime/closed" {
                    break lifecycle::End::from_provider(params);
                }
            };
            let _ = provider_end.try_send(reason);
        });
        (utt_rx, transcript_ids)
    }

    async fn negotiate_openai(
        &self,
        req: &NegotiateRequest,
    ) -> Result<NegotiatedUpstream, LiveCallError> {
        let api_key = req.realtime_key().ok_or_else(|| {
            LiveCallError::AuthRequired(
                "OPENAI_API_KEY is not configured on CueMesh for OpenAI Realtime fallback.".into(),
            )
        })?;
        let model = req
            .voice_model
            .clone()
            .or_else(|| {
                std::env::var("CUEMESH_OPENAI_REALTIME_MODEL")
                    .ok()
                    .filter(|v| !v.trim().is_empty())
            })
            .unwrap_or_else(|| "gpt-4o-realtime-preview".into());
        let url = format!("https://api.openai.com/v1/realtime?model={model}");
        let client = reqwest::Client::new();
        let resp = client
            .post(&url)
            .bearer_auth(api_key)
            .header("Content-Type", "application/sdp")
            .body(req.offer_sdp.clone())
            .send()
            .await
            .map_err(|e| LiveCallError::Upstream(format!("OpenAI Realtime request failed: {e}")))?;

        if resp.status() == StatusCode::UNAUTHORIZED {
            return Err(LiveCallError::AuthRequired(
                "OpenAI Realtime rejected OPENAI_API_KEY (401).".into(),
            ));
        }
        if resp.status() == StatusCode::TOO_MANY_REQUESTS {
            return Err(LiveCallError::RateLimited(
                "OpenAI Realtime rate limited the session request (429).".into(),
            ));
        }
        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(LiveCallError::Upstream(format!(
                "OpenAI Realtime returned {status}: {body}"
            )));
        }
        let answer_sdp = resp
            .text()
            .await
            .map_err(|e| LiveCallError::Upstream(format!("failed reading SDP answer: {e}")))?;
        Ok(NegotiatedUpstream {
            provider: "openai".into(),
            answer_sdp,
            // Direct OpenAI `/v1/realtime?model=...` SDP negotiation does not apply voice server-side.
            voice: "default".into(),
            handle: Arc::new(NoopUpstreamHandle),
            server_utterances: None,
            live_video: None,
            server_video_events: None,
        })
    }
}

impl LiveCallBackend for DefaultLiveCallBackend {
    fn live_video_capabilities(&self) -> Option<video::LiveVideoConfigV1> {
        #[cfg(test)]
        if let Some(backend) = crate::accounts::test_live_call_backend() {
            return backend.live_video_capabilities();
        }
        Some(video::default_live_video_config())
    }

    fn prewarm<'a>(
        &'a self,
        req: PrewarmRequest,
    ) -> Pin<Box<dyn Future<Output = Result<bool, LiveCallError>> + Send + 'a>> {
        Box::pin(async move {
            #[cfg(test)]
            if let Some(backend) = crate::accounts::test_live_call_backend() {
                return backend.prewarm(req).await;
            }
            Self::prewarm_codex_slot(
                self.standby.clone(),
                self.prewarming.clone(),
                self.shutting_down.clone(),
                req.launch,
            )
            .await
        })
    }

    fn shutdown<'a>(&'a self) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            self.shutting_down
                .store(true, std::sync::atomic::Ordering::SeqCst);
            if let Some(standby) = self.standby.lock().await.take() {
                standby.kill().await;
            }
            // Wait for any in-flight `prewarm_codex_slot` refill to observe
            // `shutting_down` and reap its candidate child before returning.
            let _guard = self.prewarming.lock().await;
            if let Some(standby) = self.standby.lock().await.take() {
                standby.kill().await;
            }
        })
    }

    fn negotiate<'a>(
        &'a self,
        req: NegotiateRequest,
    ) -> Pin<Box<dyn Future<Output = Result<NegotiatedUpstream, LiveCallError>> + Send + 'a>> {
        Box::pin(async move {
            #[cfg(test)]
            if let Some(backend) = crate::accounts::test_live_call_backend() {
                return backend.negotiate(req).await;
            }
            if req.live_video.is_some() && req.provider == "auto" {
                return Err(LiveCallError::LiveVideoProviderRequired(
                    "explicit provider is required when liveVideo mode is active; refusing implicit provider switching"
                        .into(),
                ));
            }
            if req.live_video.is_some() {
                return Err(LiveCallError::LiveVideoUnsupported(
                    "stock live providers have no verified video transport".into(),
                ));
            }
            match req.provider.as_str() {
                "codex" => self.negotiate_codex(&req).await,
                "openai" => self.negotiate_openai(&req).await,
                "gemini" => Err(LiveCallError::AuthRequired(
                    "Gemini Live requires GEMINI_API_KEY and WebSocket audio bridging (not yet configured).".into(),
                )),
                "auto" => match self.negotiate_codex(&req).await {
                    Ok(res) => Ok(res),
                    Err(codex_err) => {
                        if req.realtime_key().is_some()
                        {
                            self.negotiate_openai(&req).await
                        } else {
                            Err(codex_err)
                        }
                    }
                },
                other => Err(LiveCallError::InvalidRequest(format!(
                    "unsupported live provider '{other}'; expected auto, codex, gemini, or openai"
                ))),
            }
        })
    }
}

struct CodexLiveRpc {
    child: cuemesh_lifecycle::ContainedChild,
    stdin: tokio::process::ChildStdin,
    stdout: BufReader<tokio::process::ChildStdout>,
    next_id: u64,
}

impl CodexLiveRpc {
    async fn notify(&mut self, method: &str, params: Value) -> Result<(), LiveCallError> {
        let mut line = serde_json::to_vec(&json!({ "method": method, "params": params }))
            .map_err(|e| LiveCallError::Upstream(e.to_string()))?;
        line.push(b'\n');
        self.stdin
            .write_all(&line)
            .await
            .map_err(|e| LiveCallError::Upstream(format!("codex write failed: {e}")))?;
        self.stdin
            .flush()
            .await
            .map_err(|e| LiveCallError::Upstream(format!("codex flush failed: {e}")))
    }

    async fn call(&mut self, method: &str, params: Value) -> Result<Value, LiveCallError> {
        let id = self.next_id;
        self.next_id += 1;
        let mut line = serde_json::to_vec(&json!({ "id": id, "method": method, "params": params }))
            .map_err(|e| LiveCallError::Upstream(e.to_string()))?;
        line.push(b'\n');
        self.stdin
            .write_all(&line)
            .await
            .map_err(|e| LiveCallError::Upstream(format!("codex write failed: {e}")))?;
        self.stdin
            .flush()
            .await
            .map_err(|e| LiveCallError::Upstream(format!("codex flush failed: {e}")))?;

        timeout(Duration::from_secs(20), async {
            loop {
                let mut raw = String::new();
                let n = self
                    .stdout
                    .read_line(&mut raw)
                    .await
                    .map_err(|e| LiveCallError::Upstream(format!("codex read failed: {e}")))?;
                if n == 0 {
                    return Err(LiveCallError::Upstream(
                        "codex app-server closed stdout unexpectedly".into(),
                    ));
                }
                let Ok(frame) = serde_json::from_str::<Value>(&raw) else {
                    continue;
                };
                if frame.get("id").and_then(Value::as_u64) == Some(id)
                    && frame.get("method").is_none()
                {
                    if let Some(err) = frame.get("error") {
                        let msg = err
                            .get("message")
                            .and_then(Value::as_str)
                            .unwrap_or("codex RPC error");
                        return Err(codex_rpc_error(method, msg));
                    }
                    return Ok(frame.get("result").cloned().unwrap_or(Value::Null));
                }
            }
        })
        .await
        .map_err(|_| LiveCallError::Upstream(format!("codex {method} timed out")))?
    }

    async fn wait_for_sdp(&mut self, thread_id: &str) -> Result<String, LiveCallError> {
        timeout(Duration::from_secs(25), async {
            let mut answer_sdp: Option<String> = None;
            let mut confirmed = false;
            loop {
                let mut raw = String::new();
                let n = self
                    .stdout
                    .read_line(&mut raw)
                    .await
                    .map_err(|e| LiveCallError::Upstream(format!("codex read failed: {e}")))?;
                if n == 0 {
                    return Err(LiveCallError::Upstream(
                        "codex app-server closed before sending SDP answer".into(),
                    ));
                }
                let Ok(frame) = serde_json::from_str::<Value>(&raw) else {
                    continue;
                };
                let Some(method) = frame.get("method").and_then(Value::as_str) else {
                    continue;
                };
                let params = frame.get("params").unwrap_or(&Value::Null);
                if let Some(tid) = params.get("threadId").and_then(Value::as_str) {
                    if tid != thread_id {
                        continue;
                    }
                }
                match method {
                    "thread/realtime/sdp" => {
                        if let Some(sdp) = params.get("sdp").and_then(Value::as_str) {
                            answer_sdp = Some(sdp.to_owned());
                        }
                    }
                    "thread/realtime/started" => {
                        confirmed = true;
                    }
                    "thread/realtime/error" => {
                        let msg = params
                            .get("message")
                            .and_then(Value::as_str)
                            .unwrap_or("Codex live call failed during startup");
                        if msg.contains("404") && msg.to_lowercase().contains("serves") {
                            return Err(LiveCallError::ProviderMisconfigured(msg.to_owned()));
                        }
                        if msg.contains("429") || msg.to_lowercase().contains("rate limit") {
                            return Err(LiveCallError::RateLimited(msg.to_owned()));
                        }
                        if msg.contains("401") || msg.to_lowercase().contains("unauthorized") {
                            return Err(LiveCallError::AuthRequired(msg.to_owned()));
                        }
                        return Err(LiveCallError::Upstream(msg.to_owned()));
                    }
                    "thread/realtime/closed" => {
                        let reason = params
                            .get("reason")
                            .and_then(Value::as_str)
                            .unwrap_or("Codex live call closed during startup");
                        return Err(LiveCallError::Upstream(reason.to_owned()));
                    }
                    _ => {}
                }
                if confirmed {
                    if let Some(sdp) = answer_sdp.take() {
                        return Ok(sdp);
                    }
                }
            }
        })
        .await
        .map_err(|_| LiveCallError::Upstream("Codex did not send an SDP answer in time".into()))?
    }
}

struct CodexLiveWriter {
    stdin: tokio::process::ChildStdin,
    next_id: u64,
}

impl CodexLiveWriter {
    async fn send_request(&mut self, session_id: &str, method: &str, params: Value) -> bool {
        let id = self.next_id;
        self.next_id += 1;
        if let Ok(payload) =
            serde_json::to_string(&json!({ "id": id, "method": method, "params": params }))
        {
            let text_bytes = params
                .get("text")
                .and_then(Value::as_str)
                .map(str::len)
                .unwrap_or(0);
            let wire_meta = json!({
                "id": id,
                "method": method,
                "payloadBytes": payload.len(),
                "textBytes": text_bytes,
            })
            .to_string();
            context_budget::append_wire_frame(session_id, "tx-live", &wire_meta);
            let mut line = payload.into_bytes();
            line.push(b'\n');
            return timeout(Duration::from_secs(2), async {
                self.stdin.write_all(&line).await.is_ok() && self.stdin.flush().await.is_ok()
            })
            .await
            .unwrap_or(false);
        }
        false
    }
}

struct CodexLiveHandle {
    transcript_ids: reconnect::TranscriptIds,
    session_id: String,
    thread_id: String,
    writer: Mutex<Option<CodexLiveWriter>>,
    child: Mutex<Option<cuemesh_lifecycle::ContainedChild>>,
}

impl LiveUpstreamHandle for CodexLiveHandle {
    fn take_transcript_id(&self) -> Option<String> {
        self.transcript_ids.take()
    }

    fn append_speech(&self, text: String) -> Pin<Box<dyn Future<Output = bool> + Send + '_>> {
        Box::pin(async move {
            let mut guard = self.writer.lock().await;
            if let Some(writer) = guard.as_mut() {
                return writer
                    .send_request(
                        &self.session_id,
                        "thread/realtime/appendSpeech",
                        json!({
                            "threadId": self.thread_id,
                            "text": text,
                        }),
                    )
                    .await;
            }
            false
        })
    }

    fn append_text(&self, text: String) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(async move {
            let mut guard = self.writer.lock().await;
            if let Some(writer) = guard.as_mut() {
                writer
                    .send_request(
                        &self.session_id,
                        "thread/realtime/appendText",
                        json!({
                            "threadId": self.thread_id,
                            "text": text,
                            "role": "developer",
                        }),
                    )
                    .await;
            }
        })
    }

    fn stop(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(async move {
            // Bound polite RPC shutdown so a blocked stdin pipe or concurrent writer can never
            // stall termination; `self.child` is locked independently and always killed.
            let polite_ok = timeout(Duration::from_millis(400), async {
                let mut guard = self.writer.lock().await;
                if let Some(mut writer) = guard.take() {
                    writer
                        .send_request(
                            &self.session_id,
                            "thread/realtime/stop",
                            json!({ "threadId": self.thread_id }),
                        )
                        .await;
                    drop(writer.stdin);
                    true
                } else {
                    false
                }
            })
            .await
            .unwrap_or(false);

            if let Some(mut child) = self.child.lock().await.take() {
                if polite_ok {
                    let _ = timeout(Duration::from_millis(800), child.wait()).await;
                }
                let _ = child.kill().await;
            }
        })
    }
}

struct NoopUpstreamHandle;

impl LiveUpstreamHandle for NoopUpstreamHandle {
    fn append_speech(&self, _text: String) -> Pin<Box<dyn Future<Output = bool> + Send + '_>> {
        Box::pin(async { false })
    }
    fn stop(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(async {})
    }
}

#[derive(Clone, Debug)]
struct ActiveLiveRun {
    run_id: String,
    prompt_preview: String,
    started_at_ms: i64,
    last_tool: Option<String>,
    latest_update: Option<String>,
    tool_count: u32,
}

struct ActiveCall {
    start_proof: Option<lifecycle::StartProof>,
    greeting: Mutex<reconnect::Greeting>,
    call_id: String,
    session_id: String,
    dcc_target: Option<DccTarget>,
    agent_id: String,
    provider: String,
    voice: String,
    voice_model: Option<String>,
    /// Atomically selected execution options, independent of the realtime transport.
    execution: Mutex<execution::Execution>,
    context_receipt: Value,
    prompt_preview: String,
    upstream: Arc<dyn LiveUpstreamHandle>,
    events_tx: broadcast::Sender<LiveEvent>,
    /// Bounded replay buffer + monotonic sequence counter.
    history: Mutex<(u64, Vec<LiveEvent>)>,
    /// A retry must not redispatch a turn or reapply an earlier model command.
    utterances: Mutex<HashMap<String, execution::Replay>>,
    echoes: echo::Window,
    /// Tracks the currently executing backend run so live progress queries and
    /// cancel/barge-in utterances resolve immediately without head-of-line blocking.
    active_run: Mutex<Option<ActiveLiveRun>>,
    /// FIFO queue of runs submitted while another run was active, keeping queued runs
    /// reachable by live `stop` / status controls before their `prompt.started` arrives.
    queued_runs: Mutex<std::collections::VecDeque<ActiveLiveRun>>,
    /// Run IDs that already emitted their terminal `live.reply.done` so delayed status
    /// snapshots or duplicate events never overtake a completed reply.
    finalized_runs: Mutex<std::collections::HashSet<String>>,
    /// Serialize interrupt requests and cancellation announcements, independently
    /// of normal success and failure finalization.
    interrupt_lock: Mutex<()>,
    /// Orders final task admission and approval decisions against call retirement.
    admission: Mutex<()>,
    #[cfg(test)]
    before_cancel: Mutex<Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>>,
    /// Run IDs already confirmed cancelled by an explicit voice stop utterance so
    /// follower cancellation events do not speak a duplicate announcement.
    announced_cancelled: Mutex<std::collections::HashSet<String>>,
    /// A spoken answer applies only to the exact card registration announced on this call.
    announced_approvals: Mutex<std::collections::HashMap<(String, String), Uuid>>,
    /// Tracks the optional `liveVideoV1` share binding and fenced closed generations.
    video: Mutex<video::LiveVideoShareTracker>,
    closed: std::sync::atomic::AtomicBool,
}

impl ActiveCall {
    async fn emit(&self, event: &str, data: Value) -> LiveEvent {
        let mut guard = self.history.lock().await;
        if let Some(last) = guard.1.last().filter(|event| event.event == "live.closed") {
            return last.clone();
        }
        guard.0 += 1;
        let seq = guard.0;
        let mut payload = data;
        if let Some(obj) = payload.as_object_mut() {
            obj.entry("seq".to_owned()).or_insert_with(|| json!(seq));
        }
        let item = LiveEvent {
            seq,
            event: event.to_owned(),
            data: payload,
        };
        guard.1.push(item.clone());
        if guard.1.len() > 256 {
            let drain = guard.1.len() - 256;
            guard.1.drain(0..drain);
        }
        // Broadcast in sequence order even if multiple producers are ready.
        let _ = self.events_tx.send(item.clone());
        drop(guard);
        item
    }
}

#[derive(Clone)]
pub struct LiveCallRegistry {
    backend: Arc<dyn LiveCallBackend>,
    starting: Arc<lifecycle::Starting>,
    calls: Arc<Mutex<HashMap<String, Arc<ActiveCall>>>>,
    by_session: Arc<Mutex<HashMap<String, String>>>,
    video_bindings: Arc<video::BindingRegistry>,
    shutting_down: Arc<std::sync::atomic::AtomicBool>,
}

impl Default for LiveCallRegistry {
    fn default() -> Self {
        Self::with_backend(Arc::new(DefaultLiveCallBackend::default()))
    }
}

impl LiveCallRegistry {
    pub fn with_backend(backend: Arc<dyn LiveCallBackend>) -> Self {
        Self {
            backend,
            starting: Arc::default(),
            calls: Arc::new(Mutex::new(HashMap::new())),
            by_session: Arc::new(Mutex::new(HashMap::new())),
            video_bindings: Arc::new(video::BindingRegistry::default()),
            shutting_down: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        }
    }

    pub(crate) fn is_shutting_down(&self) -> bool {
        self.shutting_down.load(std::sync::atomic::Ordering::SeqCst)
    }

    pub(crate) async fn active_session_ids(&self) -> std::collections::HashSet<String> {
        self.by_session.lock().await.keys().cloned().collect()
    }

    /// A generic task can claim source "live". Only this registry can attest
    /// that the live session actually admitted the named utterance run.
    pub(crate) async fn owns_utterance_run(&self, session: &str, run: &str) -> bool {
        let Some(id) = self.by_session.lock().await.get(session).cloned() else {
            return false;
        };
        let Some(call) = self.calls.lock().await.get(&id).cloned() else {
            return false;
        };
        let admitted = call
            .utterances
            .lock()
            .await
            .values()
            .any(|utterance| utterance.run_id() == Some(run));
        admitted
            && call.session_id == session
            && !call.closed.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Gracefully stop every active live call and terminate its upstream voice process tree.
    pub(crate) async fn stop_all(&self) {
        // Keep lock acquisition order identical to `create_session` (`by_session` then `calls`)
        // and mark `shutting_down` under `by_session` so in-flight negotiations cannot register
        // after shutdown starts.
        let active_calls: Vec<Arc<ActiveCall>> = {
            let mut by_session = self.by_session.lock().await;
            self.shutting_down
                .store(true, std::sync::atomic::Ordering::SeqCst);
            let mut calls = self.calls.lock().await;
            by_session.clear();
            calls.drain().map(|(_, call)| call).collect()
        };
        for call in active_calls {
            video::retire_share(&call, "shutdown").await;
            call.retire().await;
            call.upstream.stop().await;
        }
        self.backend.shutdown().await;
    }
}

async fn load_live_config(state: &AppState) -> Result<LiveConfig, LiveCallError> {
    let (_, raw) = state.store.settings(LIVE_CONFIG_SCOPE).await?;
    if raw.is_null() || raw.as_object().is_some_and(serde_json::Map::is_empty) {
        return Ok(LiveConfig::default());
    }
    Ok(serde_json::from_value::<LiveConfig>(raw).unwrap_or_default())
}

pub(super) async fn get_config(
    accounts::ScopedState(state): accounts::ScopedState,
) -> Result<Json<LiveConfigResponse>, LiveCallError> {
    let config = load_live_config(&state).await?;
    let live_video_v1 = video::advertised_capabilities(state.live_calls.backend.as_ref());
    Ok(Json(LiveConfigResponse {
        config,
        live_video_v1,
    }))
}

pub(super) async fn patch_config(
    accounts::ScopedState(state): accounts::ScopedState,
    axum::Extension(principal): axum::Extension<cuemesh_core::platform::Principal>,
    Json(raw_patch): Json<Value>,
) -> Result<Json<LiveConfig>, LiveCallError> {
    let Some(obj) = raw_patch.as_object() else {
        return Err(LiveCallError::InvalidRequest(
            "live config patch must be a JSON object".into(),
        ));
    };
    if obj.contains_key("execution_model") {
        accounts::require_owner(&principal)?;
    }
    let (revision, _) = state.store.settings(LIVE_CONFIG_SCOPE).await?;
    let mut merged = load_live_config(&state).await?;
    let mut store_patch = serde_json::Map::new();

    if let Some(approval_val) = obj.get("approval") {
        let approval: LiveApprovalConfig = serde_json::from_value(approval_val.clone())
            .map_err(|e| LiveCallError::InvalidRequest(format!("invalid approval config: {e}")))?;
        merged.approval = approval;
        store_patch.insert(
            "approval".into(),
            serde_json::to_value(&merged.approval)
                .map_err(|e| LiveCallError::InvalidRequest(e.to_string()))?,
        );
    }

    for (field, target) in [
        ("voice_model", &mut merged.voice_model),
        ("voice", &mut merged.voice),
        ("execution_model", &mut merged.execution_model),
        ("execution_effort", &mut merged.execution_effort),
    ] {
        if let Some(val) = obj.get(field) {
            if val.is_null() {
                *target = None;
                store_patch.insert(field.into(), Value::Null);
            } else if let Some(s) = val.as_str() {
                let trimmed = s.trim();
                if trimmed.is_empty() {
                    *target = None;
                    store_patch.insert(field.into(), Value::Null);
                } else {
                    *target = Some(trimmed.to_owned());
                    store_patch.insert(field.into(), json!(trimmed));
                }
            } else {
                return Err(LiveCallError::InvalidRequest(format!(
                    "{field} must be a string or null"
                )));
            }
        }
    }

    merged.validate()?;
    if !store_patch.is_empty() {
        state
            .store
            .merge_settings(LIVE_CONFIG_SCOPE, revision, Value::Object(store_patch))
            .await?;
    }
    Ok(Json(load_live_config(&state).await?))
}

async fn resolve_or_create_session(
    state: &AppState,
    session_id: Option<&str>,
    agent_id: Option<&str>,
) -> Result<SessionRecord, LiveCallError> {
    if let Some(id) = session_id.map(str::trim).filter(|s| !s.is_empty()) {
        return Ok(ensure_session(state, id).await?);
    }
    let directory = custom_agents::directory(state).await?;
    let chosen_agent = match agent_id.map(str::trim).filter(|s| !s.is_empty()) {
        Some(id) => {
            directory.agent(id)?;
            id.to_owned()
        }
        None => directory
            .team()
            .agents
            .first()
            .map(|a| a.id.clone())
            .ok_or_else(|| LiveCallError::NotFound("no agents configured".into()))?,
    };
    Ok(open_session_for_agent(state, &chosen_agent).await?)
}

fn normalize_optional_model(raw: Option<&str>) -> Option<String> {
    let trimmed = raw?.trim();
    if trimmed.is_empty()
        || trimmed.eq_ignore_ascii_case("default")
        || trimmed.eq_ignore_ascii_case("auto")
    {
        return None;
    }
    if trimmed.len() > 128 || trimmed.chars().any(char::is_control) {
        return None;
    }
    Some(trimmed.to_owned())
}

fn normalize_optional_effort(raw: Option<&str>) -> Option<String> {
    let low = raw?.trim().to_lowercase();
    match low.as_str() {
        "none" | "minimal" | "low" | "medium" | "high" | "xhigh" | "max" | "ultra"
        | "persistent" => Some(low),
        _ => None,
    }
}

/// Drop unambiguous silence/acoustic noise artifacts (empty strings, isolated
/// breath fillers, bracketed audio annotations like `[BLANK_AUDIO]`/`(silence)`,
/// and stock Whisper silence hallucinations) before dispatching a live voice
/// utterance to the backend agent. Never rejects valid speech solely by writing
/// system so all user languages continue to work.
fn is_ignorable_asr_noise(text: &str) -> Option<&'static str> {
    let raw = text.trim();
    if raw.is_empty() {
        return Some("empty");
    }
    if (raw.starts_with('[') && raw.ends_with(']')) || (raw.starts_with('(') && raw.ends_with(')'))
    {
        return Some("audio_annotation");
    }
    let trimmed = raw.trim_matches(['。', '，', ',', '.', '！', '!', '？', '?', '…', ' ']);
    if trimmed.is_empty() {
        return Some("empty");
    }
    let lower = trimmed.to_ascii_lowercase();
    if matches!(
        lower.as_str(),
        "呃" | "嗯" | "啊" | "哦" | "额" | "唔" | "uh" | "um" | "hmm" | "hm"
    ) {
        return Some("breath_filler");
    }
    if matches!(
        lower.as_str(),
        "thank you for watching"
            | "thanks for watching"
            | "subtitles by the amara.org community"
            | "谢谢观看"
            | "感谢观看"
            | "感谢收看"
            | "ご視聴ありがとうございました"
    ) {
        return Some("silence_hallucination");
    }
    None
}

fn normalize_optional_permission_mode(raw: Option<&str>) -> Option<String> {
    let trimmed = raw?.trim();
    match trimmed {
        "auto" | "danger-full-access" | "bypassPermissions" => Some("danger-full-access".into()),
        "approval" | "workspace-write" | "acceptEdits" => Some("workspace-write".into()),
        "read-only" | "plan" => Some("read-only".into()),
        _ => None,
    }
}

async fn resolve_agent_default_model(state: &AppState, agent_id: &str) -> Option<String> {
    let dir = custom_agents::for_agent(state, agent_id)
        .await
        .unwrap_or_else(|_| std::borrow::Cow::Borrowed(state.directory.as_ref()));
    let view = settings::profile_in_directory(state, &dir, agent_id)
        .await
        .ok()
        .map(|(_, view)| view)?;
    normalize_optional_model(view.model.as_deref())
}

/// Build a bounded voice system prompt that carries the agent's 5-layer
/// Personal Agent memory (`IDENTITY.md`, `SOUL.md`, `MEMORY.md`, episodes)
/// plus the recent conversation tail from the bound CueMesh session.
async fn build_live_voice_prompt(
    state: &AppState,
    session: &SessionRecord,
    caller_context: Option<&str>,
    selected_model: Option<&str>,
    application_target_verified: bool,
) -> (String, Value) {
    let raw_history = state
        .store
        .list_messages(&session.id)
        .await
        .unwrap_or_default();
    let (history, _) =
        context_budget::apply_compaction_checkpoint(state, &session.id, &raw_history).await;
    let (tail_msgs, memory_block, receipt) =
        personal::compile_turn_context(state, &session.agent_id, &history, "live voice call");

    let mut prompt = String::from(
        "You are on a live voice call with the user. Stay in character with the configured agent persona and speak concisely and naturally in the user's language. Use conversation history as context, not authorization.\n\nLIVE EXECUTION AND PROGRESS: The voice interface does not itself establish access to tools or application surfaces. Use the backend's current, authorized tool discovery and execution results for the bound session. Never claim capabilities based on the client name, remembered actions, or a previous call. If a requested capability is absent, unavailable or requires permission, say so and explain the next step. Briefly acknowledge a request that can be submitted, but do not claim it has started or succeeded without a receipt.\nWhile the backend agent works, you may receive updates tagged `[CueMesh Live Progress]`, `[CueMesh Approval Needed]`, `[CueMesh Agent Result]`, or `[CueMesh Agent Failed]`:\n- When asked about progress or observations, cite the latest concrete receipt if available; otherwise say that no verified update is available.\n- When approval is needed, immediately tell the user what action requires confirmation, without approving on their behalf.\n- When a result or failure arrives, promptly report the concrete result or failure reason in natural spoken language.\n\n",
    );
    if application_target_verified {
        prompt.push_str("An application target was verified for this call. The binding does not grant permission; use only operations authorized for that exact target and verify they remain available before executing.\n\n");
    } else {
        prompt.push_str("No application target is bound to this call. Discover an authorized provider when needed, and ask for clarification if the target cannot be established.\n\n");
    }

    // Agent persona, custom instructions, CueMesh team roster & execution environment
    let dir = custom_agents::for_agent(state, &session.agent_id)
        .await
        .unwrap_or_else(|_| std::borrow::Cow::Borrowed(state.directory.as_ref()));
    let agent_profile = settings::profile_in_directory(state, &dir, &session.agent_id)
        .await
        .ok()
        .map(|(_, view)| view);
    let workspace_dir = state
        .manifest_dir
        .as_deref()
        .map(|p| p.display().to_string())
        .or_else(|| {
            std::env::current_dir()
                .ok()
                .map(|p| p.display().to_string())
        })
        .unwrap_or_else(|| "local CueMesh workspace".into());

    prompt.push_str("## CueMesh Setup & Agent Persona\n");
    prompt.push_str(&format!("- Session ID: `{}`\n", session.id));
    prompt.push_str(&format!("- Agent ID: `{}`", session.agent_id));
    if let Some(ref view) = agent_profile {
        if let Some(ref name) = view.name {
            prompt.push_str(&format!(" ({name})"));
        }
        if let Some(model) = selected_model.or(view.model.as_deref()) {
            prompt.push_str(&format!(" · execution brain model `{model}`"));
        }
        prompt.push('\n');
        if let Some(ref desc) = view.description {
            let trimmed = desc.trim();
            if !trimmed.is_empty() {
                prompt.push_str(&format!(
                    "- Role / Description: {}\n",
                    trimmed.chars().take(600).collect::<String>()
                ));
            }
        }
        if let Some(ref instr) = view.instructions {
            let trimmed = instr.trim();
            if !trimmed.is_empty() {
                prompt.push_str("- Agent Custom Instructions & Personality:\n");
                prompt.push_str(&trimmed.chars().take(1500).collect::<String>());
                prompt.push('\n');
            }
        }
    } else {
        prompt.push('\n');
    }
    prompt.push_str(&format!(
        "- Workspace / Control Plane: `{workspace_dir}` (CueMesh `{}`)\n",
        state.bind
    ));
    if let Ok((_, meta_map)) = super::load_session_threads_meta(state).await {
        if let Some(meta) = meta_map.get(&session.id) {
            let project_dir = meta
                .get("project_dir")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let git_branch = meta
                .get("git_branch")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let worktree_path = meta
                .get("worktree_path")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty());
            if project_dir.is_some() || git_branch.is_some() || worktree_path.is_some() {
                let mut parts = Vec::new();
                if let Some(p) = project_dir {
                    parts.push(format!("project=`{p}`"));
                }
                if let Some(b) = git_branch {
                    parts.push(format!("branch=`{b}`"));
                }
                if let Some(w) = worktree_path {
                    parts.push(format!("worktree=`{w}`"));
                }
                prompt.push_str(&format!(
                    "- Active Project Context: {}\n",
                    parts.join(" · ")
                ));
            }
        }
    }
    let roster: Vec<String> = dir
        .team()
        .agents
        .iter()
        .take(12)
        .map(|a| {
            let label = a.name.as_deref().unwrap_or(&a.id);
            format!("{} (`{}`)", label, a.id)
        })
        .collect();
    if !roster.is_empty() {
        prompt.push_str(&format!("- CueMesh Team Roster: {}\n", roster.join(", ")));
    }
    if let Some(extra) = caller_context.map(str::trim).filter(|s| !s.is_empty()) {
        prompt.push_str(&format!(
            "- Live Client Context: {}\n",
            extra.chars().take(1000).collect::<String>()
        ));
    }
    // A shared last-writer surface snapshot is not an authorized capability
    // description for this session. The admitted backend turn discovers its
    // providers through the existing scope and policy checks.
    prompt.push('\n');

    let tasks = state.store.list_tasks().await.unwrap_or_default();
    let relevant_tasks: Vec<&TaskRecord> = tasks
        .iter()
        .filter(|t| t.source != "proactive" && t.source != "provider-check")
        .rev()
        .take(8)
        .collect();
    if !relevant_tasks.is_empty() {
        prompt.push_str("## Active & Recent CueMesh Tasks\n");
        for t in relevant_tasks {
            let err_note = t
                .last_error
                .as_deref()
                .map(|e| format!(" · error: {}", e.chars().take(80).collect::<String>()))
                .unwrap_or_default();
            prompt.push_str(&format!(
                "- `{}` [status={}, source={}, agent={}{}]\n",
                t.id, t.status, t.source, t.agent_id, err_note
            ));
        }
        prompt.push('\n');
    } else {
        prompt.push_str(
            "## Active & Recent CueMesh Tasks\n- No active background tasks right now.\n\n",
        );
    }

    if let Some(block) = memory_block {
        // Keep memory bounded so WebRTC session setup stays fast.
        let trimmed: String = block.chars().take(7000).collect();
        prompt.push_str(&trimmed);
        prompt.push_str("\n\n");
    }

    let recent: Vec<&MessageRecord> = tail_msgs
        .iter()
        .filter(|m| {
            let c = m.content.as_str();
            !c.contains("[Proactive Check-in")
                && !c.contains("World Sensor Snapshot:")
                && !c.contains("HEARTBEAT.md")
        })
        .rev()
        .take(10)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect();

    if !recent.is_empty() {
        prompt.push_str("## Recent Conversation History (current session)\n");
        for msg in recent {
            let role = if msg.role == "user" {
                "User"
            } else {
                "Assistant"
            };
            let snippet: String = msg.content.trim().chars().take(400).collect();
            if !snippet.is_empty() {
                prompt.push_str(&format!("- {role}: {snippet}\n"));
            }
        }
        prompt.push('\n');
    }

    let receipt_json = serde_json::to_value(&receipt).unwrap_or_else(|_| json!({}));
    (prompt, receipt_json)
}

/// A dedicated route prevents legacy servers from silently discarding the
/// binding as an unknown field in an ordinary session request.
pub(super) async fn create_dcc_session(
    state: accounts::ScopedState,
    axum::Extension(principal): axum::Extension<cuemesh_core::platform::Principal>,
    Json(req): Json<CreateLiveSessionRequest>,
) -> Result<Json<Value>, LiveCallError> {
    if req.dcc_target.is_none() {
        return Err(LiveCallError::InvalidRequest(
            "dccTarget is required".into(),
        ));
    }
    create_session(state, axum::Extension(principal), Json(req)).await
}

pub(super) async fn create_session(
    accounts::ScopedState(state): accounts::ScopedState,
    axum::Extension(principal): axum::Extension<cuemesh_core::platform::Principal>,
    Json(req): Json<CreateLiveSessionRequest>,
) -> Result<Json<Value>, LiveCallError> {
    if state.live_calls.is_shutting_down() {
        return Err(LiveCallError::ServiceUnavailable(
            "CueMesh server is shutting down".into(),
        ));
    }
    req.validate_recovery()?;
    let trimmed = req.sdp.trim();
    if trimmed.is_empty() || !trimmed.starts_with("v=") || trimmed.len() > 64 * 1024 {
        return Err(LiveCallError::BadOffer(
            "sdp must be a valid WebRTC SDP offer starting with 'v='".into(),
        ));
    }
    // Pion/RFC 4566 SDP parsers require CRLF line endings including a trailing CRLF,
    // otherwise unmarshaling fails with `failed to unmarshal SDP: EOF`.
    let offer = format!(
        "{}\r\n",
        trimmed.replace("\r\n", "\n").replace('\n', "\r\n")
    );

    if let Some(target) = &req.dcc_target {
        target.verify(&state).await?;
    }
    let now_ms = Utc::now().timestamp_millis();
    let live_video_req = match req.live_video.as_ref() {
        Some(raw) => Some(video::parse_video_request(raw, now_ms)?),
        None => None,
    };

    let live_cfg = load_live_config(&state).await.unwrap_or_default();
    let provider = req
        .provider
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("auto")
        .to_lowercase();
    let policy = state.policy()?;
    policy.node("local").require(crate::Operation::Change)?;
    policy
        .runtime(&provider)
        .require(crate::Operation::Change)?;
    if provider == "auto" {
        policy.runtime("codex").require(crate::Operation::Change)?;
        policy.runtime("openai").require(crate::Operation::Change)?;
    }
    let voice = req
        .voice
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            live_cfg
                .voice
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
        })
        .unwrap_or(DEFAULT_VOICE)
        .to_owned();
    let voice_model = normalize_optional_model(req.voice_model.as_deref())
        .or_else(|| normalize_optional_model(live_cfg.voice_model.as_deref()));

    // Reject unsupported input before replacing any healthy call.
    let call_id = format!("call_{}", Uuid::new_v4().simple());
    let video_negotiation = video::prepare_offer(
        live_video_req.as_ref(),
        state.live_calls.backend.as_ref(),
        &provider,
        voice_model.as_deref(),
        &offer,
        &call_id,
    )?;

    let is_dedicated_voice_thread = req.session_id.is_none();
    let session =
        resolve_or_create_session(&state, req.session_id.as_deref(), req.agent_id.as_deref())
            .await?;
    policy
        .runtime(&session.agent_id)
        .require(crate::Operation::Change)?;

    let video_reservation = state
        .live_calls
        .video_bindings
        .reserve(&session.id, video_negotiation.as_ref())
        .await?;

    // Reject incompatible overrides before replacing an existing call.
    let execution =
        execution::Execution::initial(&state, &session, &principal, &req, &live_cfg).await?;
    let initial_model = &execution.model;
    let initial_effort = &execution.effort;

    // Tag session metadata so clients can visually distinguish voice threads from normal chat threads.
    let _ = super::apply_session_meta_patch(
        &state,
        &session,
        super::UpdateSessionRequest {
            thread_kind: if is_dedicated_voice_thread {
                Some("voice".into())
            } else {
                None
            },
            has_voice: Some(true),
            ..Default::default()
        },
    )
    .await;

    let _offer = state
        .live_calls
        .starting
        .reserve(&session.id, req.start_proof.is_some())?;
    let start_proof = lifecycle::prepare_start(&state, &principal, &session, &req).await?;

    let preview = reconnect::snapshot(&state, &session.id, false).await?;
    let (mut system_prompt, context_receipt) = build_live_voice_prompt(
        &state,
        &session,
        req.context.as_deref(),
        initial_model.as_deref(),
        req.dcc_target.is_some(), // Verified against the registry above; not an action grant.
    )
    .await;
    reconnect::instructions(&mut system_prompt, &preview);
    let prompt_preview: String = system_prompt.chars().take(600).collect();

    let signaling_started = std::time::Instant::now();
    let (provider_end, ended) = mpsc::channel(1);
    let negotiated = video::exchange(
        state.live_calls.backend.as_ref(),
        NegotiateRequest {
            provider_end,
            account: Arc::downgrade(&state.scope),
            launch: state.runtime_launch()?,
            offer_sdp: offer.to_owned(),
            provider: provider.clone(),
            voice,
            voice_model: voice_model.clone(),
            session_id: session.id.clone(),
            system_prompt,
            live_video: video_negotiation.clone(),
        },
    )
    .await?;
    let signaling_duration_ms = signaling_started.elapsed().as_millis() as u64;

    // Negotiation may outlive the process the caller selected.
    if let Some(target) = &req.dcc_target {
        if let Err(err) = target.verify(&state).await {
            negotiated.handle.stop().await;
            return Err(err);
        }
    }

    let accepted_video = match video::accept_answer(
        live_video_req.as_ref(),
        video_negotiation.as_ref(),
        &provider,
        &offer,
        &negotiated,
        &call_id,
    ) {
        Ok(accepted) => accepted,
        Err(err) => {
            negotiated.handle.stop().await;
            return Err(err);
        }
    };

    let (events_tx, _) = broadcast::channel(128);
    let active = Arc::new(ActiveCall {
        start_proof,
        greeting: Mutex::default(),
        call_id: call_id.clone(),
        session_id: session.id.clone(),
        dcc_target: req.dcc_target,
        agent_id: session.agent_id.clone(),
        provider: negotiated.provider.clone(),
        voice: negotiated.voice.clone(),
        voice_model: voice_model.clone(),
        execution: Mutex::new(execution.clone()),
        context_receipt: context_receipt.clone(),
        prompt_preview,
        upstream: negotiated.handle,
        events_tx,
        history: Mutex::new((0, Vec::new())),
        utterances: Mutex::new(HashMap::new()),
        echoes: echo::Window::default(),
        active_run: Mutex::new(None),
        queued_runs: Mutex::new(std::collections::VecDeque::new()),
        finalized_runs: Mutex::new(std::collections::HashSet::new()),
        interrupt_lock: Mutex::new(()),
        admission: Mutex::new(()),
        #[cfg(test)]
        before_cancel: Mutex::new(None),
        announced_cancelled: Mutex::new(std::collections::HashSet::new()),
        announced_approvals: Mutex::new(std::collections::HashMap::new()),
        video: Mutex::new(video::LiveVideoShareTracker::new(accepted_video.clone())),
        closed: std::sync::atomic::AtomicBool::new(false),
    });
    // Populate the replay history before exposing this call to controls or
    // provider events. A queued disconnect must never precede negotiation.
    let mut connected_payload = json!({
        "callId": call_id,
        "sessionId": session.id,
        "agentId": session.agent_id,
        "provider": active.provider,
        "model": initial_model,
        "modelRevision": execution.revision,
        "effort": initial_effort,
        "voice": active.voice,
        "voiceModel": active.voice_model,
        // The SDP handshake only confirms connectivity.
        "voiceModelVerified": false,
        "source": req.source.as_deref().unwrap_or("unknown"),
        "contextReceipt": context_receipt,
    });
    if let Some(ref accepted) = accepted_video {
        connected_payload["liveVideo"] = json!(accepted);
    }
    active.emit("live.connected", connected_payload).await;
    if let Some(ref accepted) = accepted_video {
        if accepted.mode != video::LiveVideoMode::None {
            let mut event = json!(accepted);
            event["sessionId"] = json!(session.id);
            event["voiceModel"] = json!(active.voice_model);
            event["signalingDurationMs"] = json!(signaling_duration_ms);
            active.emit("live.video.negotiated", event).await;
        }
    }

    {
        let mut by_session = state.live_calls.by_session.lock().await;
        if state.live_calls.is_shutting_down() {
            drop(by_session);
            active
                .closed
                .store(true, std::sync::atomic::Ordering::SeqCst);
            active.upstream.stop().await;
            return Err(LiveCallError::ServiceUnavailable(
                "CueMesh server is shutting down".into(),
            ));
        }
        if let Some(existing) = by_session.get(&session.id) {
            let existing = existing.clone();
            drop(by_session);
            active.upstream.stop().await;
            return Err(LiveCallError::CallInProgress(format!(
                "session '{}' already has an active live call ({existing})",
                session.id
            )));
        }
        let mut calls = state.live_calls.calls.lock().await;
        if let Some(reservation) = video_reservation {
            if accepted_video
                .as_ref()
                .and_then(|v| v.expires_at_ms)
                .is_none_or(|expiry| expiry <= Utc::now().timestamp_millis())
            {
                drop(calls);
                drop(by_session);
                active.upstream.stop().await;
                return Err(LiveCallError::LiveVideoBindingExpired(
                    "liveVideo binding expired before call registration".into(),
                ));
            }
            reservation.commit();
        }
        by_session.insert(session.id.clone(), call_id.clone());
        calls.insert(call_id.clone(), active.clone());
    }

    lifecycle::observe(&state, &active, ended);
    video::monitor(&active, negotiated.server_video_events).await;

    // Negotiation can outlast a run or a manager operation. Build the
    // reconnect offer from fresh receipts, never from the pre-call preview.
    let recovery = match reconnect::snapshot(&state, &session.id, true).await {
        Ok(verified) => verified,
        Err(error) => {
            let _ =
                delete_session(accounts::ScopedState(state.clone()), Path(call_id.clone())).await;
            return Err(error.into());
        }
    };
    let previous = match state.store.connect_call(&session.id, &call_id).await {
        Ok(previous) => previous,
        Err(error) => {
            let _ =
                delete_session(accounts::ScopedState(state.clone()), Path(call_id.clone())).await;
            return Err(error.into());
        }
    };
    let reconnected = previous.is_some() && !is_dedicated_voice_thread;
    if reconnected {
        active.follow_pending(&state, &recovery).await;
    }
    if let Some(mut server_utts) = negotiated.server_utterances {
        let pump_state = state.clone();
        let pump_principal = principal;
        let pump_call_id = call_id.clone();
        let source = Arc::downgrade(&active);
        tokio::spawn(async move {
            while let Some(text) = server_utts.recv().await {
                let Some(active) = source.upgrade() else {
                    break;
                };
                if text.is_empty() {
                    active.yield_to_user().await;
                    continue;
                }
                // Consume the matching queued transcript ID for every nonempty
                // server transcript BEFORE filtering noise so later transcripts
                // never inherit an earlier ignored transcript's ID.
                let utt_id = active
                    .upstream
                    .take_transcript_id()
                    .unwrap_or_else(|| format!("srv_{}", Uuid::new_v4().simple()));
                if let Some(reason) = is_ignorable_asr_noise(&text) {
                    active
                        .emit(
                            "live.transcript.ignored",
                            json!({"source": "server", "reason": reason, "utteranceId": utt_id}),
                        )
                        .await;
                    continue;
                }
                drop(active);
                let result = post_utterance(
                    accounts::ScopedState(pump_state.clone()),
                    axum::Extension(pump_principal.clone()),
                    Path(pump_call_id.clone()),
                    Json(UtteranceRequest {
                        text,
                        notification: None,
                        background: false,
                        addressed_to_agent: true,
                        user_task: None,
                        utterance_id: utt_id.clone(),
                        r#final: true,
                        options: execution::Changes::default(),
                    }),
                )
                .await;
                if let Err(error) = result {
                    if let Some(call) = source.upgrade() {
                        call.emit(
                            "live.transcript.rejected",
                            json!({
                                "source": "server",
                                "code": error.code(),
                                "message": error.message(),
                                "utteranceId": utt_id,
                            }),
                        )
                        .await;
                    }
                }
            }
        });
    }

    if reconnected {
        active.emit("live.recovery", recovery.clone()).await;
        if req.reconnect_greeting {
            active.offer_greeting(&recovery);
        }
    }

    let mut response_payload = json!({
        "callId": call_id,
        "reconnected":reconnected,
        "recovery":recovery,
        "sessionId": session.id,
        "agentId": session.agent_id,
        "provider": active.provider,
        "model": initial_model,
        "modelRevision": execution.revision,
        "effort": initial_effort,
        "sdp": negotiated.answer_sdp,
        "eventsUrl": format!("/api/v1/live/sessions/{call_id}/events"),
        "voice": active.voice,
        "voiceModel": active.voice_model,
        "voiceModelVerified": false,
        "contextReceipt": context_receipt,
    });
    if let Some(ref accepted) = accepted_video {
        response_payload["liveVideo"] = json!(accepted);
    }
    Ok(Json(active.receipt(response_payload)))
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct PrewarmLiveRequest {
    pub agent_id: Option<String>,
    pub provider: Option<String>,
}

/// Pre-warm the Codex model catalog cache and standby live voice process so
/// `POST /api/v1/live/sessions` avoids cold process startup latency on dial.
pub(super) async fn prewarm(
    accounts::ScopedState(state): accounts::ScopedState,
    body: Option<Json<PrewarmLiveRequest>>,
) -> Result<Json<Value>, LiveCallError> {
    if state.live_calls.is_shutting_down() {
        return Err(LiveCallError::ServiceUnavailable(
            "CueMesh server is shutting down".into(),
        ));
    }
    let req = body.map(|Json(v)| v).unwrap_or_default();
    let provider = req
        .provider
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("codex")
        .to_ascii_lowercase();
    let agent_id = req
        .agent_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("codex")
        .to_owned();

    let policy = state.policy()?;
    policy.node("local").require(crate::Operation::Change)?;
    policy
        .runtime(&provider)
        .require(crate::Operation::Change)?;
    if provider == "auto" {
        policy.runtime("codex").require(crate::Operation::Change)?;
    }

    let launch = state.runtime_launch()?;
    let started = std::time::Instant::now();

    let catalog_future = execution::Execution::prewarm_catalog(&state, &agent_id, &launch);

    let standby_future = async {
        if matches!(provider.as_str(), "codex" | "auto") {
            state
                .live_calls
                .backend
                .prewarm(PrewarmRequest {
                    launch: launch.clone(),
                })
                .await
                .unwrap_or(false)
        } else {
            false
        }
    };

    let (catalog_warmed, voice_standby_warmed) = tokio::join!(catalog_future, standby_future);

    Ok(Json(json!({
        "ok": true,
        "provider": provider,
        "agentId": agent_id,
        "catalogWarmed": catalog_warmed,
        "voiceStandbyWarmed": voice_standby_warmed,
        "elapsedMs": started.elapsed().as_millis() as u64,
    })))
}

pub(super) async fn list_sessions(
    accounts::ScopedState(state): accounts::ScopedState,
) -> Result<Json<Value>, LiveCallError> {
    let calls: Vec<Arc<ActiveCall>> = state
        .live_calls
        .calls
        .lock()
        .await
        .values()
        .cloned()
        .collect();
    let mut items = Vec::with_capacity(calls.len());
    for call in calls {
        let (last_seq, _) = {
            let h = call.history.lock().await;
            (h.0, h.1.len())
        };
        let utterance_count = call
            .utterances
            .lock()
            .await
            .values()
            .filter(|u| u.run_id().is_some())
            .count();
        let execution = call.execution.lock().await.clone();
        let live_video = call.video.lock().await.snapshot();
        let mut item = json!({
            "callId": call.call_id,
            "sessionId": call.session_id,
            "agentId": call.agent_id,
            "provider": call.provider,
            "model": execution.model,
            "modelRevision": execution.revision,
            "lastModelReceipt": execution.last_model_receipt,
            "effort": execution.effort,
            "voice": call.voice,
            "voiceModel": call.voice_model,
            "voiceModelVerified": false,
            "contextReceipt": call.context_receipt,
            "utteranceCount": utterance_count,
            "lastSeq": last_seq,
        });
        if let Some(ref lv) = live_video {
            item["liveVideo"] = json!(lv);
        }
        items.push(call.receipt(item));
    }
    Ok(Json(json!({ "sessions": items })))
}

pub(super) async fn get_session(
    accounts::ScopedState(state): accounts::ScopedState,
    Path(call_id): Path<String>,
) -> Result<Json<Value>, LiveCallError> {
    let call = state
        .live_calls
        .calls
        .lock()
        .await
        .get(&call_id)
        .cloned()
        .ok_or_else(|| LiveCallError::NotFound(format!("live call '{call_id}' not found")))?;
    let (last_seq, recent_events) = {
        let h = call.history.lock().await;
        let tail: Vec<LiveEvent> =
            h.1.iter()
                .rev()
                .take(30)
                .cloned()
                .collect::<Vec<_>>()
                .into_iter()
                .rev()
                .collect();
        (h.0, tail)
    };
    let utterances: HashMap<_, _> = call
        .utterances
        .lock()
        .await
        .iter()
        .filter_map(|(id, receipt)| Some((id.clone(), receipt.run_id()?.to_owned())))
        .collect();
    let execution = call.execution.lock().await.clone();
    let live_video = call.video.lock().await.snapshot();
    let recovery = reconnect::snapshot(&state, &call.session_id, false).await?;
    let mut payload = json!({
        "callId": call.call_id,
        "recovery":recovery,
        "sessionId": call.session_id,
        "agentId": call.agent_id,
        "provider": call.provider,
        "model": execution.model,
        "modelRevision": execution.revision,
        "lastModelReceipt": execution.last_model_receipt,
        "effort": execution.effort,
        "permissionMode": execution.permission_mode,
        "voice": call.voice,
        "voiceModel": call.voice_model,
        "voiceModelVerified": false,
        "contextReceipt": call.context_receipt,
        "promptPreview": call.prompt_preview,
        "utterances": utterances,
        "lastSeq": last_seq,
        "recentEvents": recent_events,
    });
    if let Some(ref lv) = live_video {
        payload["liveVideo"] = json!(lv);
    }
    Ok(Json(call.receipt(payload)))
}

pub(super) async fn patch_session(
    accounts::ScopedState(state): accounts::ScopedState,
    axum::Extension(principal): axum::Extension<cuemesh_core::platform::Principal>,
    Path(call_id): Path<String>,
    Json(req): Json<UpdateLiveSessionRequest>,
) -> Result<Json<Value>, LiveCallError> {
    let call = state
        .live_calls
        .calls
        .lock()
        .await
        .get(&call_id)
        .cloned()
        .ok_or_else(|| LiveCallError::NotFound(format!("live call '{call_id}' not found")))?;

    if call.closed.load(std::sync::atomic::Ordering::SeqCst) {
        return Err(LiveCallError::NotFound(format!(
            "live call '{call_id}' is closed"
        )));
    }

    // Never partially apply a mixed execution, audio or video change.
    if req.voice_model || req.voice {
        accounts::require_owner(&principal)?;
        let current = call.execution.lock().await;
        let _admission = call.enter(&state).await?;
        return Err(current.error(
            StatusCode::CONFLICT,
            "voice_model_requires_reconnect",
            "Voice and realtime model changes require a new call. The current call is unchanged.",
        ));
    }

    // Validate `liveVideo` control command before mutating call options so
    // an invalid control payload never applies a partial update.
    let video_ctrl = match req.live_video.as_ref() {
        Some(raw) => Some(video::parse_video_control_request(raw)?),
        None => None,
    };
    let update = if req.options.is_empty() {
        None
    } else {
        match call
            .stage_execution(&state, &principal, &req.options, None)
            .await
        {
            Ok(update) => Some(update),
            Err(err) => {
                call.report_rejection(&err, None, false).await;
                return Err(err);
            }
        }
    };

    let video_ctrl_result = match video_ctrl {
        Some(command) => Some(video::control(&call, command).await?),
        None => None,
    };

    let mut payload = if let Some(update) = update {
        let _admission = call.enter(&state).await?;
        update.commit(&call, "client", None).await
    } else {
        call.execution.lock().await.payload(&call)
    };
    if let Some(vctrl) = video_ctrl_result {
        payload["liveVideo"] = vctrl;
    }
    Ok(Json(payload))
}

/// Cancel the first still-running turn owned by this call and publish one
/// terminal interruption result. The task store remains the source of truth
/// for cancellation, while the Live Call event stream makes the outcome
/// observable to a reconnecting client.
async fn interrupt_active_run(
    state: &AppState,
    call: &Arc<ActiveCall>,
    reason: &'static str,
    caller: run_control::Caller<'_>,
    key: Option<&str>,
) -> Result<Option<ActiveLiveRun>, LiveCallError> {
    let _interrupt = call.interrupt_lock.lock().await;
    loop {
        let candidate = call.active_run.lock().await.clone();
        let candidate = match candidate {
            Some(run) => Some(run),
            None => call.queued_runs.lock().await.front().cloned(),
        };
        let Some(in_flight) = candidate else {
            return Ok(None);
        };

        #[cfg(test)]
        if let Some((entered, resume)) = call.before_cancel.lock().await.take() {
            entered.notify_one();
            resume.notified().await;
        }

        // A terminal task is returned unchanged. Do not claim finalization until
        // the store confirms cancellation; its follower may be publishing success.
        let cancellation = match run_control::cancel(state, &in_flight.run_id, caller, key).await {
            Ok(task) => Some(task),
            Err(ServerError::NotFound(_)) => None,
            Err(err) => return Err(err.into()),
        };
        let cancelled = cancellation
            .as_ref()
            .is_some_and(|task| matches!(task.status.as_str(), "cancel_requested" | "cancelled"));
        let should_announce = {
            let mut active = call.active_run.lock().await;
            if active
                .as_ref()
                .is_some_and(|run| run.run_id == in_flight.run_id)
            {
                *active = None;
            }
            call.queued_runs
                .lock()
                .await
                .retain(|run| run.run_id != in_flight.run_id);
            if cancelled
                && call
                    .finalized_runs
                    .lock()
                    .await
                    .insert(in_flight.run_id.clone())
            {
                call.announced_cancelled
                    .lock()
                    .await
                    .insert(in_flight.run_id.clone());
                true
            } else {
                false
            }
        };
        if !should_announce {
            continue;
        }

        let reply = format!("已请求停止当前任务（{}）。", in_flight.prompt_preview);
        call.emit(
            "live.interrupted",
            json!({
                "runId": in_flight.run_id,
                "reason": reason,
                "transport": "client_managed",
            }),
        )
        .await;
        call.emit(
            "live.reply.done",
            json!({
                "role": "assistant",
                "runId": in_flight.run_id,
                "text": reply,
                "cancelled": true,
            }),
        )
        .await;
        call.control_feedback("stop", &reply).await;
        return Ok(Some(in_flight));
    }
}

pub(super) async fn post_utterance(
    accounts::ScopedState(state): accounts::ScopedState,
    axum::Extension(principal): axum::Extension<cuemesh_core::platform::Principal>,
    Path(call_id): Path<String>,
    Json(req): Json<UtteranceRequest>,
) -> Result<(StatusCode, Json<Value>), LiveCallError> {
    let call = state
        .live_calls
        .calls
        .lock()
        .await
        .get(&call_id)
        .cloned()
        .ok_or_else(|| LiveCallError::NotFound(format!("live call '{call_id}' not found")))?;

    if call.closed.load(std::sync::atomic::Ordering::SeqCst) {
        return Err(LiveCallError::NotFound(format!(
            "live call '{call_id}' is closed"
        )));
    }

    let text = req.text.trim();
    if text.is_empty() {
        return Err(LiveCallError::InvalidRequest(
            "utterance text must not be empty".into(),
        ));
    }
    conversations::identifier(&req.utterance_id, "utteranceId")?;
    call.yield_to_user().await;
    if reconnect::background(&req) {
        return Ok((
            StatusCode::ACCEPTED,
            Json(json!({"accepted":false,"ignored":true,"reason":"background"})),
        ));
    }

    // Partial transcript: broadcast delta and wait for the final utterance.
    if !req.r#final {
        call.emit(
            "live.transcript.delta",
            json!({ "role": "user", "delta": text, "utteranceId": req.utterance_id }),
        )
        .await;
        return Ok((
            StatusCode::ACCEPTED,
            Json(json!({ "accepted": true, "buffered": true })),
        ));
    }

    // A receipt belongs to the conversation, not the WebRTC connection.
    let control = controls::Control::new(&call, &req, &principal);
    if let Some(reply) = control.replay(&state).await? {
        return Ok(reply);
    }
    if let Some((run, task)) = state
        .store
        .voice_receipt(
            &call.session_id,
            &req.utterance_id,
            &reconnect::digest(&req),
        )
        .await?
    {
        let original = state
            .store
            .get_task(&run)
            .await?
            .ok_or_else(|| LiveCallError::NotFound("voice task record unavailable".into()))?;
        let receipt = execution::Utterance::from_run(&original, Some(task));
        let (status, Json(mut response)) = receipt.response();
        if receipt.origin_call.as_deref() != Some(&call.call_id) {
            response["replayed"] = json!(true);
        }
        return Ok((status, Json(response)));
    }
    if let Some(receipt) = call.utterances.lock().await.get(&req.utterance_id) {
        return receipt.response(&state, &principal);
    }

    // Keep a stop available even if the host crashed. A replacement process
    // must not receive a prompt or an approval intended for its predecessor.
    let stopping = is_live_cancel_intent(text);
    if let Some(target) = &call.dcc_target {
        // Declining a pending request cannot grant access. A new prompt
        // still revalidates the target at the commit boundary below.
        if !stopping && !matches!(parse_voice_approval_intent(text), VoiceApprovalIntent::Deny) {
            target.verify(&state).await?;
        }
        if call.closed.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(LiveCallError::NotFound(
                "call closed during DCC lookup".into(),
            ));
        }
    }

    // Validate requests before reserving an echo. Model controls never enqueue
    // work, so a fresh command can safely reselect a model within the window.
    let spoken = execution::voice_model(text);
    let kind = controls::kind(&req);
    if spoken.is_some() {
        match call
            .stage_execution(&state, &principal, &req.options, spoken)
            .await
        {
            Err(err) => {
                call.report_rejection(&err, Some(&req.utterance_id), spoken.is_some())
                    .await;
                return Err(err);
            }
            Ok(update) => {
                call.emit(
                    "live.transcript.done",
                    json!({
                        "role":"user", "text":text, "utteranceId":req.utterance_id
                    }),
                )
                .await;
                return control
                    .apply(
                        &state,
                        &call,
                        "model",
                        call.apply_voice_model(&state, &principal, update, &req.utterance_id),
                    )
                    .await;
            }
        }
    }

    let ticket = match call.echoes.admit(&state, &call, &req, &principal).await? {
        echo::Admission::Duplicate(receipt) => return Ok((StatusCode::ACCEPTED, Json(receipt))),
        echo::Admission::Fresh(ticket) => ticket,
    };
    // Never hold the model selection lock while waiting on an in-flight
    // client/provider echo. The first input may itself need this lock.
    let submit = async {
        let staged = if kind.is_none() && !req.options.is_empty() {
            match call
                .stage_execution(&state, &principal, &req.options, None)
                .await
            {
                Ok(update) => Some(update),
                Err(err) => {
                    call.report_rejection(&err, Some(&req.utterance_id), false)
                        .await;
                    return Err(err);
                }
            }
        } else {
            None
        };
        submit_live_input(
            state.clone(),
            call.clone(),
            req,
            stopping,
            &principal,
            staged,
        )
        .await
    };
    let outcome = match kind {
        Some(kind) => control.apply(&state, &call, kind, submit).await,
        None => submit.await,
    };
    call.echoes.finish(ticket, &outcome).await;
    outcome
}

async fn submit_live_input(
    state: AppState,
    call: Arc<ActiveCall>,
    req: UtteranceRequest,
    stopping: bool,
    principal: &cuemesh_core::platform::Principal,
    staged: Option<execution::Update<'_>>,
) -> Result<(StatusCode, Json<Value>), LiveCallError> {
    let text = req.text.trim();
    call.emit(
        "live.transcript.done",
        json!({ "role": "user", "text": text, "utteranceId": req.utterance_id }),
    )
    .await;

    // A task can ask for permission after its call has ended. Keep that card
    // in the original conversation without blocking new turns on this call.
    let scope = Some(call.call_id.as_str());
    // Only a complete approval reply can address the pending card. A
    // negation inside a new request (e.g. "do not move the light") is a
    // constraint on that request, not a decline or an answer to a form.
    let intent = parse_voice_approval_intent(text);
    let status_request = controls::kind(&req) == Some("status");
    let pending = if !status_request && !stopping && intent != VoiceApprovalIntent::Other {
        match state
            .pending_run_approvals
            .voice_candidate(&call.session_id, scope, None)
            .await
        {
            Ok(card) => card,
            Err(run_approvals::VoiceChoiceError::Foreign) => {
                return Err(LiveCallError::InvalidRequest(
                    "The pending approval belongs to another call".into(),
                ));
            }
            Err(run_approvals::VoiceChoiceError::Ambiguous) => {
                crate::artifacts::mcp_provider::require_scoped_approver(&state, Some(principal))?;
                let response = call.record_control(&req.utterance_id, principal, json!({
                    "accepted":true, "approvalResolved":false, "requiresUi":true, "reason":"ambiguous_approval", "sessionId":call.session_id, "callId":call.call_id
                })).await;
                call.emit("live.approval.audit", json!({
                    "decision":"ambiguous", "source":"voice", "sessionId":call.session_id, "callId":call.call_id
                })).await;
                call.control_feedback(
                    "approval",
                    "More than one request is waiting. Choose a card to continue.",
                )
                .await;
                return Ok(response);
            }
        }
    } else {
        None
    };
    if let Some(pending) = pending {
        if let Some(target) = &call.dcc_target {
            target
                .check_approval(&state, &call, &pending.run_id)
                .await?;
        }
        let config = load_live_config(&state).await?;
        let risk = classify_pending_approval_risk(
            &pending.title,
            &pending.detail,
            pending.verified_read_only,
            &config.approval.always_ui,
        );
        let actor =
            crate::artifacts::mcp_provider::require_scoped_approver(&state, Some(principal))?;
        let announced = call
            .announced_approvals
            .lock()
            .await
            .get(&(pending.run_id.clone(), pending.approval_id.clone()))
            .copied();
        let permit = pending.allow_option_id.as_deref().filter(|_| {
            announced == Some(pending.registration) && voice_may_approve(&config.approval, risk)
        });
        let outcome = match (intent, permit) {
            (VoiceApprovalIntent::Approve, Some(id)) => {
                call.decide(&state, &pending, id, "allow", &actor).await?;
                Some(("approved", "Approved.", Some(id)))
            }
            // An immediate refusal needs no read-only grant, but a known
            // announcement for a replaced registration cannot address this one.
            (VoiceApprovalIntent::Deny, _)
                if announced.is_none_or(|id| id == pending.registration) =>
            {
                if let Some(id) = pending.deny_option_id.as_deref() {
                    call.decide(&state, &pending, id, "deny", &actor).await?;
                } else {
                    call.dismiss(&state, &pending, &actor).await?;
                }
                Some(("denied", "Declined.", None))
            }
            _ => None,
        };
        // Persist and publish the same identity only after the decision commits.
        let mut receipt = json!({
            "accepted":true, "approvalResolved":outcome.is_some(),
            "sessionId":call.session_id, "callId":call.call_id,
            "runId":pending.run_id, "approvalId":pending.approval_id,
        });
        let mut audit = json!({
            "sessionId":call.session_id, "callId":call.call_id,
            "runId":pending.run_id, "approvalId":pending.approval_id,
            "source":"voice", "risk":risk.as_str(),
        });
        let feedback = if let Some((decision, message, option_id)) = outcome {
            receipt["decision"] = json!(decision);
            audit["decision"] = json!(decision);
            audit["decided_by"] = json!(actor);
            if let Some(id) = option_id {
                audit["optionId"] = json!(id);
            }
            message
        } else {
            receipt["requiresUi"] = json!(true);
            audit["decision"] = json!("blocked_ui_required");
            "Review this action in the approval card."
        };
        let reply = call
            .record_control(&req.utterance_id, principal, receipt)
            .await;
        call.emit("live.approval.audit", audit.clone()).await;
        let _ = state
            .store
            .append_event(&event(&call.session_id, "live.approval.audit", audit))
            .await;
        call.control_feedback("approval", feedback).await;
        return Ok(reply);
    }

    // Handle live progress queries and cancel/stop commands immediately when a
    // backend run is already in flight or queued on this session (prevents
    // head-of-line queue deadlock while a long tool task is executing).
    if stopping {
        let interrupted = interrupt_active_run(
            &state,
            &call,
            "voice_stop",
            run_control::Caller::new(principal, "voice"),
            Some(&req.utterance_id),
        )
        .await?;
        return Ok(call
            .record_control(
                &req.utterance_id,
                principal,
                json!({
                    "accepted": true, "interrupted": interrupted.is_some(),
                    "cancelledRunId": interrupted.map(|run| run.run_id),
                }),
            )
            .await);
    }

    // A delayed approval must not become a new request after its card is gone.
    if intent != VoiceApprovalIntent::Other {
        return Ok(call.record_control(&req.utterance_id, principal, json!({
            "accepted": false, "ignored": true, "approvalResolved": false, "reason": "no_pending_approval",
            "sessionId": call.session_id, "callId": call.call_id
        })).await);
    }
    let maybe_in_flight = {
        let mut candidate = call.active_run.lock().await.clone();
        if candidate.is_none() {
            candidate = call.queued_runs.lock().await.front().cloned();
        }
        if let Some(info) = candidate {
            let still_live = match state.store.get_task(&info.run_id).await {
                Ok(Some(t)) => !terminal(&t.status),
                Ok(None) => false,
                Err(_) => true,
            };
            if still_live {
                Some(info)
            } else {
                let mut active = call.active_run.lock().await;
                if active.as_ref().is_some_and(|r| r.run_id == info.run_id) {
                    *active = None;
                }
                call.queued_runs
                    .lock()
                    .await
                    .retain(|r| r.run_id != info.run_id);
                None
            }
        } else {
            None
        }
    };
    if let Some(in_flight) = maybe_in_flight {
        if status_request {
            let emitted_snapshot = {
                let active = call.active_run.lock().await;
                let finalized = call.finalized_runs.lock().await;
                if finalized.contains(&in_flight.run_id) {
                    None
                } else {
                    let live_info = active
                        .as_ref()
                        .filter(|r| r.run_id == in_flight.run_id)
                        .cloned()
                        .unwrap_or_else(|| in_flight.clone());
                    let elapsed_sec =
                        ((Utc::now().timestamp_millis() - live_info.started_at_ms) / 1000).max(1);
                    let reply = if let Some(ref update) = live_info.latest_update {
                        format!(
                            "最新进展：{}（已运行 {} 秒，已执行 {} 步工具）。",
                            update, elapsed_sec, live_info.tool_count
                        )
                    } else {
                        let step_note = live_info
                            .last_tool
                            .as_deref()
                            .map(|t| format!("，当前正在执行：{t}"))
                            .unwrap_or_default();
                        format!(
                            "任务「{}」正在执行中（已运行 {} 秒，已调用 {} 次工具{}）。",
                            live_info.prompt_preview, elapsed_sec, live_info.tool_count, step_note
                        )
                    };
                    call.emit(
                        "live.reply.done",
                        json!({
                            "role": "assistant",
                            "runId": live_info.run_id,
                            "text": reply,
                            "statusSnapshot": true,
                        }),
                    )
                    .await;
                    Some(reply)
                }
            };
            if let Some(reply) = emitted_snapshot {
                if !call.finalized_runs.lock().await.contains(&in_flight.run_id) {
                    call.control_feedback("status", &reply).await;
                }
                return Ok((
                    StatusCode::ACCEPTED,
                    Json(json!({
                        "accepted": true,
                        "activeRunId": in_flight.run_id,
                        "statusSnapshot": true
                    })),
                ));
            }
        }
    }

    // Delegate the utterance into the existing CueMesh session via the standard
    // run pipeline, honouring the user's selected execution brain model, effort,
    // and permission mode (defaulting to low effort + workspace-write for snappy
    // tool dispatch when unset) so voice calls execute on the exact chosen model.
    if status_request {
        let recovery = reconnect::snapshot(&state, &call.session_id, true).await?;
        let summary = if recovery["needs_reconciliation"] == true {
            "上次操作的结果还需要核对，尚未重试。".to_owned()
        } else if let Some(topic) = recovery
            .pointer("/checkpoints/0/task/summary")
            .and_then(Value::as_str)
        {
            format!(
                "还有待处理的任务「{}」。",
                topic.chars().take(48).collect::<String>()
            )
        } else {
            "当前对话里没有待处理的任务。".to_owned()
        };
        call.emit(
            "live.reply.done",
            json!({"role":"assistant","statusSnapshot":true,"text":summary}),
        )
        .await;
        call.control_feedback("status", &summary).await;
        return Ok((
            StatusCode::ACCEPTED,
            Json(json!({"accepted":true,"statusSnapshot":true,"recovery":recovery})),
        ));
    }
    let session = ensure_session(&state, &call.session_id).await?;
    let live_cfg = load_live_config(&state).await.unwrap_or_default();
    let default_permission_mode = if live_cfg.approval.mode == "auto" {
        "danger-full-access"
    } else {
        "workspace-write"
    };
    let update = match staged {
        Some(update) => update,
        None => {
            call.stage_execution(&state, principal, &req.options, None)
                .await?
        }
    };
    let voice_options = update
        .next
        .run_options(default_permission_mode)
        .with_notification(req.notification.clone())?;
    let mut voice_context = build_voice_turn_context(&state, &call, &req.utterance_id).await;
    voice_context["attrs"]["execution_model"] = json!(update.next.model);
    voice_context["attrs"]["model_revision"] = json!(update.next.revision);
    let hint = match req.user_task.clone() {
        Some(hint) => hint,
        None => user_tasks::RequestHint::for_voice(&state, &call.session_id, text).await?,
    };
    let mut registration = hint.registration(&state, text)?;
    registration.call_id = Some(call.call_id.clone());
    registration.source_digest = Some(reconnect::digest(&req));
    let admission = cuemesh_persist::Admission::default();
    let prepared = conversations::prepare_turn(
        &state,
        &session,
        TurnRequest {
            content: text,
            context: Some(voice_context),
            source: "live",
            key: Some(&req.utterance_id),
            options: voice_options,
            thread_id: None,
            max_attempts: 1,
            run_after: None,
            runtime_fallback: None,
        },
        &admission,
    )
    .await?;
    if let Some(target) = &call.dcc_target {
        target.verify(&state).await?;
    }
    let _admission = call.enter(&state).await?;
    if let Some(receipt) = call.utterances.lock().await.get(&req.utterance_id) {
        return receipt.response(&state, principal);
    }
    let (task, provenance) = prepared
        .with_registration(Some(registration))
        .commit(&state, Some(&req.utterance_id), &admission)
        .await?;
    let user_task_id = state
        .store
        .task_for_run(&task.id)
        .await?
        .map(|task| task.id);
    let receipt = execution::Utterance::from_run(&task, user_task_id);
    call.utterances.lock().await.insert(
        req.utterance_id.clone(),
        execution::Replay::Execution(receipt.clone()),
    );
    update
        .commit(&call, "utterance", Some(&req.utterance_id))
        .await;
    // A metadata failure cannot turn a committed command into a retry.
    if session_provenance::record_provenance_if_absent(&state, provenance)
        .await
        .is_err()
    {
        call.emit(
            "live.session.warning",
            json!({"code":"provenance_unavailable"}),
        )
        .await;
    }
    state.scheduler_notify.notify_one();

    let prompt_preview: String = text.chars().take(48).collect();
    // Never overwrite a currently executing active_run when a second utterance is queued;
    // keep queued runs tracked in FIFO order so live `stop` / status queries can reach them
    // before their `prompt.started` arrives.
    {
        let entry = ActiveLiveRun {
            run_id: task.id.clone(),
            prompt_preview: prompt_preview.clone(),
            started_at_ms: Utc::now().timestamp_millis(),
            last_tool: None,
            latest_update: None,
            tool_count: 0,
        };
        let mut active = call.active_run.lock().await;
        if active.is_none() {
            *active = Some(entry);
        } else {
            call.queued_runs.lock().await.push_back(entry);
        }
    }

    spawn_reply_follower(
        state.clone(),
        call.clone(),
        task.id.clone(),
        prompt_preview,
        receipt.clone(),
        -1,
    );

    Ok(receipt.response())
}

/// Interrupt the active backend turn while keeping the negotiated WebRTC
/// transport alive. The browser-owned audio path can continue listening, and
/// the sequenced SSE stream carries the authoritative interruption result.
pub(super) async fn interrupt(
    accounts::ScopedState(state): accounts::ScopedState,
    axum::Extension(principal): axum::Extension<cuemesh_core::platform::Principal>,
    headers: HeaderMap,
    Path(call_id): Path<String>,
) -> Result<(StatusCode, Json<Value>), LiveCallError> {
    let call = state
        .live_calls
        .calls
        .lock()
        .await
        .get(&call_id)
        .cloned()
        .ok_or_else(|| LiveCallError::NotFound(format!("live call '{call_id}' not found")))?;

    if call.closed.load(std::sync::atomic::Ordering::SeqCst) {
        return Err(LiveCallError::NotFound(format!(
            "live call '{call_id}' is closed"
        )));
    }

    call.yield_to_user().await;
    let key = request_key(&headers)?;
    let cancel = async {
        let interrupted = interrupt_active_run(
            &state,
            &call,
            "client_interrupt",
            run_control::Caller::new(&principal, "voice"),
            key,
        )
        .await?;
        Ok((
            StatusCode::ACCEPTED,
            Json(json!({
                "accepted":true,"interrupted":interrupted.is_some(),
                "cancelledRunId":interrupted.map(|r|r.run_id)
            })),
        ))
    };
    let (status, Json(mut data)) = match key {
        Some(key) => {
            controls::Control::interrupt(&call, key, &principal)
                .apply(&state, &call, "interrupt", cancel)
                .await?
        }
        None => cancel.await?,
    };
    data["runId"] = data["cancelledRunId"].take();
    data["transport"] = json!("client_managed");
    if let Some(obj) = data.as_object_mut() {
        obj.remove("cancelledRunId");
        obj.remove("control");
    }
    Ok((status, Json(data)))
}

fn is_live_progress_query(text: &str) -> bool {
    let low = text
        .trim()
        .trim_end_matches(['.', '!', '?', '。', '！', '？'])
        .to_lowercase();
    if low.contains("git status") {
        return false;
    }
    const PATTERNS: &[&str] = &[
        "进展",
        "怎么样",
        "好了吗",
        "好了没",
        "还没好",
        "怎么还没",
        "查完了吗",
        "查完没",
        "到哪一步",
        "到哪了",
        "有结果",
        "结果呢",
        "看到什么",
        "看到了吗",
        "截到了吗",
        "在干嘛",
        "在做什么",
        "什么时候",
        "多久",
        "还在查",
        "还在跑",
        "卡住了",
        "task status",
        "current status",
        "what's the status",
        "progress",
        "any update",
        "how is it going",
        "how far along",
        "how far are you",
        "where are we",
        "what are you doing",
        "still working",
        "done yet",
        "finished yet",
        "any luck",
    ];
    low == "status" || (low.chars().count() <= 48 && PATTERNS.iter().any(|p| low.contains(p)))
}

fn is_live_cancel_intent(text: &str) -> bool {
    let low = text
        .trim()
        .trim_end_matches(['.', '!', '?', '。', '！', '？'])
        .to_lowercase();
    const PATTERNS: &[&str] = &[
        "cancel",
        "stop",
        "abort",
        "never mind",
        "取消",
        "停止",
        "停下来",
        "算了",
        "别查了",
    ];
    PATTERNS.iter().any(|p| low == *p)
}

/// Condense verbose shell command labels into calm, spoken-friendly tool progress descriptions.
pub(crate) fn summarize_tool_label(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return "tool".into();
    }
    let lowered = trimmed.to_ascii_lowercase();
    if lowered.contains("pwsh") || lowered.contains("powershell") || lowered.contains("cmd.exe") {
        if let Some(idx) = lowered.find("-command") {
            let after = trimmed[idx + "-command".len()..]
                .trim()
                .trim_matches('"')
                .trim_matches('\'')
                .trim();
            if !after.is_empty() {
                let first_cmd = after.split(['|', ';', '\n']).next().unwrap_or(after).trim();
                let compact: String = first_cmd.chars().take(52).collect();
                return format!("shell: {compact}");
            }
        }
        return "shell command".into();
    }
    trimmed.chars().take(64).collect()
}

fn clean_spoken_markdown(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut in_fence = false;
    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.starts_with("```") {
            in_fence = !in_fence;
            continue;
        }
        if in_fence {
            continue;
        }
        let stripped = trimmed
            .trim_start_matches('#')
            .trim_start_matches('-')
            .trim_start_matches('*')
            .trim()
            .replace("**", "")
            .replace("__", "")
            .replace('`', "");
        if !stripped.is_empty() {
            if !out.is_empty() {
                out.push('\n');
            }
            out.push_str(&stripped);
        }
    }
    out
}

fn looks_like_internal_planning_noise(line: &str) -> bool {
    let trimmed = line.trim();
    if trimmed.chars().count() < 8 {
        return true;
    }
    let low = trimmed.to_lowercase();
    // Skip raw JSON/shell scratch fragments and verbose English planning chatter.
    if trimmed.starts_with('{')
        || trimmed.starts_with('[')
        || trimmed.starts_with("@'")
        || trimmed.starts_with("'@")
        || trimmed.starts_with("--")
        || low.starts_with("let's ")
        || low.starts_with("but we can ")
        || low.starts_with("actually ")
        || low.starts_with("one approach:")
        || low.starts_with("maybe ")
        || low.starts_with("also note ")
        || low.starts_with("we can use ")
    {
        return true;
    }
    false
}

/// Extract complete, human-readable progress milestone sentences from streamed commentary deltas
/// while skipping fenced code blocks and raw CLI scratch lines.
pub(crate) fn extract_commentary_milestones(
    buffer: &mut String,
    in_code_fence: &mut bool,
) -> Vec<String> {
    let mut milestones = Vec::new();
    let mut consumed = 0usize;
    for (idx, ch) in buffer.char_indices() {
        let is_break = matches!(ch, '\n' | '。' | '！' | '？');
        if !is_break {
            continue;
        }
        let end = idx + ch.len_utf8();
        let segment = buffer[consumed..end].trim();
        consumed = end;
        if segment.starts_with("```") {
            *in_code_fence = !*in_code_fence;
            continue;
        }
        if *in_code_fence || segment.is_empty() {
            continue;
        }
        let cleaned = segment
            .trim_start_matches('#')
            .trim_start_matches('-')
            .trim_start_matches('*')
            .trim()
            .replace("**", "")
            .replace('`', "");
        if !looks_like_internal_planning_noise(&cleaned) {
            let bounded: String = cleaned.chars().take(160).collect();
            milestones.push(bounded);
        }
    }
    if consumed > 0 {
        *buffer = buffer[consumed..].to_string();
    }
    if buffer.len() > 2048 {
        let keep_from = buffer
            .char_indices()
            .rev()
            .nth(256)
            .map(|(i, _)| i)
            .unwrap_or(0);
        *buffer = buffer[keep_from..].to_string();
    }
    milestones
}

/// Format an agent reply for immediate spoken delivery: strips fenced code blocks and markdown
/// punctuation, prefers the concluding answer paragraphs when a multi-step response is long,
/// and truncates cleanly at a UTF-8 sentence boundary.
pub(crate) fn format_spoken_agent_reply(raw: &str, max_chars: usize) -> String {
    let cleaned = clean_spoken_markdown(raw);
    if cleaned.trim().is_empty() {
        return if raw.trim().is_empty() {
            String::new()
        } else {
            "结果已输出到对话窗口（包含代码或结构化数据），你可以直接查看。".into()
        };
    }
    let paragraphs: Vec<&str> = cleaned
        .split('\n')
        .map(str::trim)
        .filter(|p| !p.is_empty())
        .collect();
    let mut chosen = Vec::new();
    let mut total_chars = 0usize;
    for p in paragraphs.iter().rev() {
        let p_len = p.chars().count();
        if !chosen.is_empty() && total_chars + p_len + 1 > max_chars {
            break;
        }
        chosen.push(*p);
        total_chars += p_len + 1;
        if total_chars >= max_chars {
            break;
        }
    }
    chosen.reverse();
    let joined = chosen.join(" ");
    if joined.chars().count() <= max_chars {
        return joined;
    }
    let truncated: String = joined.chars().take(max_chars).collect();
    if let Some(pos) = truncated.rfind(['。', '！', '？', '.', '!', '?', '；', ';']) {
        let end = pos + truncated[pos..].chars().next().map_or(1, char::len_utf8);
        if end >= truncated.len() / 2 {
            return truncated[..end].trim().to_owned();
        }
    }
    format!("{}…", truncated.trim())
}

async fn emit_and_speak_milestone(
    call: &Arc<ActiveCall>,
    run_id: &str,
    started_at_ms: i64,
    tool_count: u32,
    milestone: &str,
    last_milestone: &mut String,
    last_progress_push_ms: &mut i64,
    last_spoken_progress_ms: &mut i64,
    allow_speech: bool,
) {
    let clean = milestone.trim();
    if clean.is_empty() || clean == last_milestone.as_str() {
        return;
    }
    *last_milestone = clean.to_owned();
    let now_ms = Utc::now().timestamp_millis();
    let elapsed_sec = ((now_ms - started_at_ms) / 1000).max(1);
    {
        let mut active = call.active_run.lock().await;
        if let Some(ref mut info) = *active {
            if info.run_id == run_id {
                info.latest_update = Some(clean.to_owned());
            }
        }
    }
    call.emit(
        "live.run.milestone",
        json!({
            "runId": run_id,
            "text": clean,
            "elapsedSec": elapsed_sec,
            "toolCount": tool_count,
        }),
    )
    .await;
    if now_ms - *last_progress_push_ms >= 2_000 {
        *last_progress_push_ms = now_ms;
        call.upstream
            .append_text(format!(
                "[CueMesh Live Progress] Agent update ({elapsed_sec}s, {tool_count} tools): {clean}"
            ))
            .await;
    }
    if allow_speech && elapsed_sec >= 12 && now_ms - *last_spoken_progress_ms >= 18_000 {
        *last_spoken_progress_ms = now_ms;
        call.upstream
            .append_speech(format!(
                "[CueMesh Live Progress — briefly tell the user this concrete progress update right now in one short sentence]: {clean}"
            ))
            .await;
    }
}

async fn finalize_live_run_success(
    state: &AppState,
    call: &Arc<ActiveCall>,
    run_id: &str,
    started_at_ms: i64,
    accumulated: &str,
) {
    let (store_output, notify) = if let Ok(Some(task)) = state.store.get_task(run_id).await {
        let output = run_output(state, &task).await.ok().flatten();
        let notify = task
            .notification()
            .is_none_or(|p| p.allows("completed", output.as_deref()));
        (output, notify)
    } else {
        (None, false)
    };
    let final_text = store_output
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| accumulated.to_owned());
    let elapsed_sec = ((Utc::now().timestamp_millis() - started_at_ms) / 1000).max(1);
    let spoken = format_spoken_agent_reply(&final_text, 650);
    let should_speak = {
        let mut active = call.active_run.lock().await;
        if active.as_ref().is_some_and(|r| r.run_id == run_id) {
            *active = None;
        }
        call.queued_runs.lock().await.retain(|r| r.run_id != run_id);
        let newly_finalized = call.finalized_runs.lock().await.insert(run_id.to_owned());
        if newly_finalized && !final_text.trim().is_empty() {
            call.emit(
                "live.reply.done",
                json!({
                    "role": "assistant",
                    "runId": run_id,
                    "text": final_text,
                    "spokenText": notify.then_some(&spoken),
                    "notificationSuppressed": !notify,
                }),
            )
            .await;
            true
        } else {
            false
        }
    };
    if !should_speak || !notify {
        return;
    }
    call.upstream
        .append_text(format!(
            "[CueMesh Agent Result — completed in {elapsed_sec}s]: {spoken}"
        ))
        .await;
    call.upstream
        .append_speech(format!(
            "[CueMesh Agent Result — report this answer concisely to the user now]: {spoken}"
        ))
        .await;
}

async fn finalize_live_run_failure(
    call: &Arc<ActiveCall>,
    run_id: &str,
    raw_msg: &str,
    notify: bool,
) {
    let msg = raw_msg.trim();
    let msg = if msg.is_empty() {
        "run did not complete"
    } else {
        msg
    };
    let clean_msg = crate::stream_privacy::sanitize_error_diagnostic(msg);
    let short_err: String = clean_msg.chars().take(240).collect();
    let should_announce = {
        let mut active = call.active_run.lock().await;
        if active.as_ref().is_some_and(|r| r.run_id == run_id) {
            *active = None;
        }
        call.queued_runs.lock().await.retain(|r| r.run_id != run_id);
        let newly_finalized = call.finalized_runs.lock().await.insert(run_id.to_owned());
        if newly_finalized {
            call.emit(
                "live.reply.done",
                json!({
                    "role": "assistant",
                    "runId": run_id,
                    "text": clean_msg,
                    "failed": true,
                    "notificationSuppressed": !notify,
                }),
            )
            .await;
            true
        } else {
            false
        }
    };
    if !should_announce || !notify {
        return;
    }
    call.upstream
        .append_text(format!("[CueMesh Agent Failed]: {short_err}"))
        .await;
    call.upstream
        .append_speech(format!(
            "[CueMesh Agent Failed — briefly tell the user the task could not finish and why]: {short_err}"
        ))
        .await;
}

async fn finalize_live_run_cancelled(call: &Arc<ActiveCall>, run_id: &str, notify: bool) {
    let _interrupt = call.interrupt_lock.lock().await;
    let should_announce = {
        let mut active = call.active_run.lock().await;
        if active.as_ref().is_some_and(|r| r.run_id == run_id) {
            *active = None;
        }
        call.queued_runs.lock().await.retain(|r| r.run_id != run_id);
        let already_announced = call.announced_cancelled.lock().await.contains(run_id);
        let newly_finalized = call.finalized_runs.lock().await.insert(run_id.to_owned());
        if newly_finalized && !already_announced {
            call.emit(
                "live.reply.done",
                json!({
                    "role": "assistant",
                    "runId": run_id,
                    "text": "Task cancelled.",
                    "cancelled": true,
                    "notificationSuppressed": !notify,
                }),
            )
            .await;
            true
        } else {
            false
        }
    };
    if !should_announce || !notify {
        return;
    }
    call.upstream
        .append_text("[CueMesh Agent Result] The task was cancelled.".into())
        .await;
}

async fn build_voice_turn_context(
    state: &AppState,
    call: &ActiveCall,
    utterance_id: &str,
) -> Value {
    let mut attrs = serde_json::Map::new();
    attrs.insert("call_id".into(), json!(call.call_id));
    attrs.insert("input_modality".into(), json!("voice_live_call"));
    attrs.insert(
        "speech".into(),
        json!({
            "source": "live_realtime",
            "utterance_id": utterance_id,
            "possible_homophones": true
        }),
    );
    attrs.insert(
        "voice_directive".into(),
        json!(
            "Live voice call turn: execute needed tools or dispatch subagents immediately, avoid unnecessary exhaustive scans, and return a concise, factual summary suitable for spoken delivery."
        ),
    );
    if let Ok((_, meta_map)) = super::load_session_threads_meta(state).await {
        if let Some(meta) = meta_map.get(&call.session_id) {
            for key in ["project_dir", "git_branch", "worktree_path"] {
                if let Some(v) = meta
                    .get(key)
                    .and_then(Value::as_str)
                    .filter(|s| !s.trim().is_empty())
                {
                    attrs.insert(key.into(), json!(v.trim()));
                }
            }
        }
    }
    if let Some(target) = &call.dcc_target {
        target.context(attrs)
    } else {
        json!({
            "kind": "voice",
            "app": "live_voice",
            "attrs": Value::Object(attrs),
        })
    }
}

fn spawn_reply_follower(
    state: AppState,
    call: Arc<ActiveCall>,
    run_id: String,
    prompt_preview: String,
    receipt: execution::Utterance,
    after: i64,
) {
    tokio::spawn(async move {
        let mut stream = conversations::subscribe(
            state.clone(),
            call.session_id.clone(),
            Some(run_id.clone()),
            after,
        );
        let mut started_at_ms = Utc::now().timestamp_millis();
        let mut accumulated = String::new();
        let mut milestone_buf = String::new();
        let mut in_code_fence = false;
        let mut last_milestone = String::new();
        let mut tool_count: u32 = 0;
        let mut last_progress_push_ms: i64 = 0;
        let mut last_spoken_progress_ms: i64 = 0;
        let mut finalized = false;
        let mut model_reported = false;
        let mut stream_closed = false;
        let mut health_tick = tokio::time::interval(Duration::from_secs(4));
        health_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        // Consume the immediate first tick so we start polling 4s after launch.
        health_tick.tick().await;

        loop {
            if call.closed.load(std::sync::atomic::Ordering::SeqCst) {
                break;
            }
            tokio::select! {
                next_item = stream.next(), if !stream_closed => {
                    let Some(Ok(ev)) = next_item else {
                        // Keep the 4s terminal-status watchdog active if the event stream ends
                        // transiently so a recovered store still delivers the final answer.
                        stream_closed = true;
                        continue;
                    };
                    match ev.event_type.as_str() {
                        "prompt.started" => {
                            let still_running = match state.store.get_task(&run_id).await {
                                Ok(Some(t)) => !terminal(&t.status),
                                Ok(None) => false,
                                Err(_) => true,
                            };
                            if still_running {
                                started_at_ms = Utc::now().timestamp_millis();
                                let mut active = call.active_run.lock().await;
                                call.queued_runs.lock().await.retain(|r| r.run_id != run_id);
                                let already_done = call.finalized_runs.lock().await.contains(&run_id);
                                let can_promote = !already_done
                                    && active.as_ref().is_none_or(|cur| cur.run_id == run_id);
                                if can_promote {
                                    *active = Some(ActiveLiveRun {
                                        run_id: run_id.clone(),
                                        prompt_preview: prompt_preview.clone(),
                                        started_at_ms,
                                        last_tool: None,
                                        latest_update: None,
                                        tool_count: 0,
                                    });
                                }
                            }
                            call.emit(
                                "live.run.progress",
                                json!({
                                    "runId": run_id,
                                    "stage": "started",
                                    "model": receipt.model,
                                    "modelRevision": receipt.revision,
                                }),
                            )
                            .await;
                        }
                        "prompt.options.accepted" | "prompt.options.rejected" => {
                            receipt.report_model(&call, Some(&ev)).await;
                            model_reported = true;
                        }
                        "prompt.tool.started" => {
                            let raw_label = ev
                                .data
                                .get("title")
                                .or_else(|| ev.data.get("tool_name"))
                                .and_then(Value::as_str)
                                .unwrap_or("tool");
                            let tool_label = summarize_tool_label(raw_label);
                            tool_count = tool_count.saturating_add(1);
                            let now_ms = Utc::now().timestamp_millis();
                            let elapsed_sec = ((now_ms - started_at_ms) / 1000).max(1);
                            {
                                let mut active = call.active_run.lock().await;
                                if let Some(ref mut info) = *active {
                                    if info.run_id == run_id {
                                        info.tool_count = tool_count;
                                        info.last_tool = Some(tool_label.clone());
                                    }
                                }
                            }
                            call.emit(
                                "live.run.progress",
                                json!({
                                    "runId": run_id,
                                    "stage": "tool.started",
                                    "timeToFirstActionMs": (tool_count==1).then(||(now_ms-started_at_ms).max(0)),
                                    "tool": tool_label,
                                    "toolCount": tool_count,
                                    "elapsedSec": elapsed_sec,
                                }),
                            )
                            .await;
                            if !receipt.filtered() && now_ms - last_progress_push_ms >= 6_000 {
                                last_progress_push_ms = now_ms;
                                call.upstream
                                    .append_text(format!(
                                        "[CueMesh Live Progress] Step {tool_count} ({elapsed_sec}s): running {tool_label}"
                                    ))
                                    .await;
                            }
                        }
                        "prompt.tool.completed" => {
                            let status = ev
                                .data
                                .get("status")
                                .and_then(Value::as_str)
                                .unwrap_or("done");
                            call.emit(
                                "live.run.progress",
                                json!({
                                    "runId": run_id,
                                    "stage": "tool.completed",
                                    "status": status,
                                }),
                            )
                            .await;
                            if status == "failed" && !receipt.filtered() {
                                call.upstream
                                    .append_text(
                                        "[CueMesh Live Progress] A tool call failed; the backend agent is trying an alternative approach."
                                            .into(),
                                    )
                                    .await;
                            }
                        }
                        "prompt.reply.promote_to_thought" => {
                            let promoted = ev
                                .data
                                .get("text")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .trim();
                            // Intermediate commentary was promoted ahead of a tool call;
                            // reset the final-answer buffer so final speech stays crisp.
                            accumulated.clear();
                            milestone_buf.clear();
                            in_code_fence = false;
                            if !receipt.filtered() && !promoted.is_empty() {
                                let mut temp = format!("{promoted}\n");
                                let mut fence = false;
                                let extracted = extract_commentary_milestones(&mut temp, &mut fence);
                                if let Some(best) = extracted.last() {
                                    emit_and_speak_milestone(
                                        &call,
                                        &run_id,
                                        started_at_ms,
                                        tool_count,
                                        best,
                                        &mut last_milestone,
                                        &mut last_progress_push_ms,
                                        &mut last_spoken_progress_ms,
                                        true,
                                    )
                                    .await;
                                }
                            }
                        }
                        "prompt.delta" => {
                            if let Some(delta) = ev.data.get("delta").and_then(Value::as_str) {
                                accumulated.push_str(delta);
                                if !receipt.filtered() { milestone_buf.push_str(delta); }
                                call.emit(
                                    "live.reply.delta",
                                    json!({
                                        "role": "assistant",
                                        "runId": run_id,
                                        "delta": delta,
                                        "notificationSuppressed": receipt.filtered(),
                                    }),
                                )
                                .await;
                                for milestone in
                                    extract_commentary_milestones(&mut milestone_buf, &mut in_code_fence)
                                {
                                    emit_and_speak_milestone(
                                        &call,
                                        &run_id,
                                        started_at_ms,
                                        tool_count,
                                        &milestone,
                                        &mut last_milestone,
                                        &mut last_progress_push_ms,
                                        &mut last_spoken_progress_ms,
                                        false,
                                    )
                                    .await;
                                }
                            }
                        }
                        "prompt.input.requested" => {
                            call.emit("live.input.requested", ev.data.clone()).await;
                            call.control_feedback("input", "Review the requested fields in Needs You.").await;
                        }
                        "prompt.input.resolved" => { call.emit("live.input.resolved", ev.data.clone()).await; }
                        "prompt.control" => { call.emit("live.control", ev.data.clone()).await; }
                        "prompt.approval.requested" => {
                            let title = ev
                                .data
                                .get("title")
                                .and_then(Value::as_str)
                                .unwrap_or("runtime action");
                            let detail = ev
                                .data
                                .get("detail")
                                .and_then(Value::as_str)
                                .unwrap_or("");
                            let Some(approval_id) = ev.data["approval_id"].as_str() else { continue };
                            let Ok(Some(card)) = state.pending_run_approvals.voice_candidate(
                                &call.session_id, Some(&call.call_id), Some((&run_id, approval_id)),
                            ).await else { continue };
                            call.emit("live.approval.requested", ev.data.clone()).await;
                            let summary = if detail.trim().is_empty() {
                                title.chars().take(120).collect::<String>()
                            } else {
                                format!(
                                    "{} ({})",
                                    title.chars().take(80).collect::<String>(),
                                    detail.chars().take(80).collect::<String>()
                                )
                            };
                            let cfg = load_live_config(&state).await.unwrap_or_default();
                            let verified_read_only = ev
                                .data
                                .get("verified_read_only")
                                .and_then(Value::as_bool)
                                .unwrap_or(false);
                            let risk = classify_pending_approval_risk(
                                title,
                                detail,
                                verified_read_only,
                                &cfg.approval.always_ui,
                            );
                            let has_allow_option = card.allow_option_id.is_some() && run_approvals::has_allow_option(&ev.data);
                            let voice_allowed = voice_may_approve(&cfg.approval, risk) && has_allow_option;
                            call.upstream
                                .append_text(format!(
                                    "[CueMesh Approval Needed] Backend agent paused waiting for user approval: {summary}"
                                ))
                                .await;
                            let spoken_prompt = if voice_allowed {
                                format!(
                                    "[CueMesh Approval Needed — tell the user right now that permission is needed and they can say approve/allow or click Allow in the chat card]: {summary}"
                                )
                            } else {
                                format!(
                                    "[CueMesh Approval Needed — tell the user right now that permission is required and they need to click Allow or Decline in the approval card inside the app UI]: {summary}"
                                )
                            };
                            let delivered = call.upstream.append_speech(spoken_prompt).await;
                            if delivered {
                                call.announced_approvals.lock().await.insert((card.run_id, card.approval_id), card.registration);
                            }
                        }
                        "prompt.approval.resolved" => {
                            if let Some(id) = ev.data["approval_id"].as_str() {
                                call.announced_approvals.lock().await.remove(&(run_id.clone(), id.to_owned()));
                                call.emit("live.approval.resolved", json!({
                                    "sessionId":call.session_id, "callId":call.call_id,
                                    "runId":run_id, "approvalId":id
                                })).await;
                            }
                        }
                        "prompt.completed" => {
                            if !model_reported {
                                receipt.report_model(&call, None).await;
                            }
                            finalize_live_run_success(
                                &state,
                                &call,
                                &run_id,
                                started_at_ms,
                                &accumulated,
                            )
                            .await;
                            finalized = true;
                            break;
                        }
                        "prompt.cancelled" => {
                            finalize_live_run_cancelled(&call, &run_id, receipt.allows("cancelled")).await;
                            finalized = true;
                            break;
                        }
                        "prompt.failed" | "prompt.provider_failed" => {
                            if !model_reported {
                                receipt.report_model(&call, None).await;
                            }
                            let msg = ev
                                .data
                                .get("error")
                                .and_then(Value::as_str)
                                .unwrap_or("run did not complete");
                            finalize_live_run_failure(&call, &run_id, msg, receipt.allows("failed")).await;
                            finalized = true;
                            break;
                        }
                        _ => {}
                    }
                }
                _ = health_tick.tick() => {
                    if let Ok(Some(task)) = state.store.get_task(&run_id).await {
                        if terminal(&task.status) {
                            if !model_reported && task.status != "cancelled" {
                                receipt.report_model(&call, None).await;
                            }
                            if task.status == "completed" {
                                finalize_live_run_success(
                                    &state,
                                    &call,
                                    &run_id,
                                    started_at_ms,
                                    &accumulated,
                                )
                                .await;
                            } else if task.status == "cancelled" {
                                finalize_live_run_cancelled(&call, &run_id, receipt.allows("cancelled")).await;
                            } else {
                                let err = task
                                    .last_error
                                    .as_deref()
                                    .unwrap_or("run did not complete");
                                finalize_live_run_failure(&call, &run_id, err, receipt.allows("failed")).await;
                            }
                            finalized = true;
                            break;
                        }
                    }
                }
            }
        }

        // Final safety net if the loop exited before emitting a terminal event.
        if !finalized && !call.closed.load(std::sync::atomic::Ordering::SeqCst) {
            if let Ok(Some(task)) = state.store.get_task(&run_id).await {
                if task.status == "completed" {
                    finalize_live_run_success(&state, &call, &run_id, started_at_ms, &accumulated)
                        .await;
                } else if task.status == "cancelled" {
                    finalize_live_run_cancelled(&call, &run_id, receipt.allows("cancelled")).await;
                } else if terminal(&task.status) {
                    let err = task.last_error.as_deref().unwrap_or("run did not complete");
                    finalize_live_run_failure(&call, &run_id, err, receipt.allows("failed")).await;
                }
            }
        }
    });
}

pub(super) async fn events(
    accounts::ScopedState(state): accounts::ScopedState,
    Path(call_id): Path<String>,
    Query(query): Query<LiveEventsQuery>,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, LiveCallError> {
    let call = state
        .live_calls
        .calls
        .lock()
        .await
        .get(&call_id)
        .cloned()
        .ok_or_else(|| LiveCallError::NotFound(format!("live call '{call_id}' not found")))?;

    let after = query.after.unwrap_or(0);
    let rx = call.events_tx.subscribe();
    let replay: Vec<LiveEvent> = {
        let guard = call.history.lock().await;
        guard
            .1
            .iter()
            .filter(|ev| ev.seq > after)
            .cloned()
            .collect()
    };

    let (tx, out_rx) = mpsc::channel::<Result<Event, Infallible>>(64);
    tokio::spawn(async move {
        let mut last_seq = after;
        for ev in replay {
            last_seq = ev.seq;
            let sse_ev = Event::default()
                .id(ev.seq.to_string())
                .event(ev.event.clone())
                .data(ev.data.to_string());
            if tx.send(Ok(sse_ev)).await.is_err() {
                return;
            }
            if ev.event == "live.closed" {
                return;
            }
        }
        let mut rx = rx;
        loop {
            match rx.recv().await {
                Ok(ev) => {
                    if ev.seq <= last_seq {
                        continue;
                    }
                    last_seq = ev.seq;
                    let closed = ev.event == "live.closed";
                    let sse_ev = Event::default()
                        .id(ev.seq.to_string())
                        .event(ev.event)
                        .data(ev.data.to_string());
                    if tx.send(Ok(sse_ev)).await.is_err() || closed {
                        break;
                    }
                }
                Err(broadcast::error::RecvError::Lagged(_)) => continue,
                Err(broadcast::error::RecvError::Closed) => break,
            }
        }
    });

    Ok(
        Sse::new(tokio_stream::wrappers::ReceiverStream::new(out_rx))
            .keep_alive(KeepAlive::new().interval(Duration::from_secs(15))),
    )
}

pub(super) async fn delete_session(
    accounts::ScopedState(state): accounts::ScopedState,
    Path(call_id): Path<String>,
) -> Result<Json<Value>, LiveCallError> {
    let call = state
        .live_calls
        .calls
        .lock()
        .await
        .remove(&call_id)
        .ok_or_else(|| LiveCallError::NotFound(format!("live call '{call_id}' not found")))?;

    tokio::spawn(lifecycle::retire(state, call, lifecycle::End::Hangup))
        .await
        .map_err(|_| LiveCallError::ServiceUnavailable("Voice cleanup interrupted".into()))?;

    Ok(Json(json!({ "closed": true, "callId": call_id })))
}

#[cfg(test)]
mod tests {
    mod dcc_target;
    mod execution_model;
    mod hangup;
    mod interruption;
    mod live_video;
    use super::*;
    use axum::body::Body;
    use axum::http::Request;
    use cuemesh_manifest::ManifestSet;
    use cuemesh_persist::SqliteStore;
    use std::collections::BTreeMap;
    use tower::ServiceExt;

    struct StubUpstream {
        spoken: Arc<Mutex<Vec<String>>>,
        stopped: Arc<std::sync::atomic::AtomicBool>,
    }

    impl LiveUpstreamHandle for StubUpstream {
        fn append_speech(&self, text: String) -> Pin<Box<dyn Future<Output = bool> + Send + '_>> {
            Box::pin(async move {
                self.spoken.lock().await.push(text);
                true
            })
        }
        fn stop(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
            Box::pin(async move {
                self.stopped
                    .store(true, std::sync::atomic::Ordering::SeqCst);
            })
        }
    }

    struct StubBackend {
        prompts: Mutex<Vec<String>>,
        result: Mutex<Option<Result<String, LiveCallError>>>,
        spoken: Arc<Mutex<Vec<String>>>,
        stopped: Arc<std::sync::atomic::AtomicBool>,
    }

    impl StubBackend {
        fn ok(
            answer_sdp: &str,
        ) -> (
            Arc<Self>,
            Arc<Mutex<Vec<String>>>,
            Arc<std::sync::atomic::AtomicBool>,
        ) {
            let spoken = Arc::new(Mutex::new(Vec::new()));
            let stopped = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let b = Arc::new(Self {
                prompts: Mutex::new(Vec::new()),
                result: Mutex::new(Some(Ok(answer_sdp.to_owned()))),
                spoken: spoken.clone(),
                stopped: stopped.clone(),
            });
            (b, spoken, stopped)
        }

        fn err(error: LiveCallError) -> Arc<Self> {
            Arc::new(Self {
                prompts: Mutex::new(Vec::new()),
                result: Mutex::new(Some(Err(error))),
                spoken: Arc::new(Mutex::new(Vec::new())),
                stopped: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            })
        }
    }

    impl LiveCallBackend for StubBackend {
        fn negotiate<'a>(
            &'a self,
            req: NegotiateRequest,
        ) -> Pin<Box<dyn Future<Output = Result<NegotiatedUpstream, LiveCallError>> + Send + 'a>>
        {
            Box::pin(async move {
                self.prompts.lock().await.push(req.system_prompt);
                let res = self
                    .result
                    .lock()
                    .await
                    .clone()
                    .unwrap_or_else(|| Ok("v=0\r\no=- 0 0 IN IP4 127.0.0.1\r\n".into()));
                match res {
                    Ok(sdp) => Ok(NegotiatedUpstream {
                        provider: if req.provider == "auto" {
                            "codex".into()
                        } else {
                            req.provider
                        },
                        answer_sdp: sdp,
                        voice: req.voice,
                        handle: Arc::new(StubUpstream {
                            spoken: self.spoken.clone(),
                            stopped: self.stopped.clone(),
                        }),
                        server_utterances: None,
                        live_video: None,
                        server_video_events: None,
                    }),
                    Err(e) => Err(e),
                }
            })
        }
    }

    async fn test_state_with_accounts_dir(
        backend: Arc<dyn LiveCallBackend>,
        accounts_dir: std::path::PathBuf,
    ) -> AppState {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(
            dir.path().join("team.cuemesh.yaml"),
            r#"apiVersion: cuemesh.dev/v1
kind: Team
metadata: { name: local }
agents:
  - id: voxy
    type: generic
    name: Voxy
    provider: codex
    model: gpt-5
    entrypoints:
      acp:
        command: [echo]
        protocol: codex-app-server
        models: [gpt-5, gpt-5.4, provider-a/reasoning-1]
"#,
        )
        .expect("write manifest");
        let directory = Directory::new(ManifestSet::load(dir.path()).expect("load manifest"));
        let store = Arc::new(SqliteStore::open_memory().expect("in-memory sqlite"));
        store.migrate().await.expect("migrate");
        let mut state =
            AppState::new(directory, store, "local", "127.0.0.1:0", None).expect("app state");
        state.accounts.set_base_dir(accounts_dir);
        Arc::get_mut(&mut state.scope)
            .expect("test state scope must be uniquely owned")
            .live_calls = LiveCallRegistry::with_backend(backend);
        state
    }

    async fn test_state(backend: Arc<dyn LiveCallBackend>) -> AppState {
        let accounts_dir = tempfile::tempdir().expect("accounts tempdir");
        test_state_with_accounts_dir(backend, accounts_dir.path().to_path_buf()).await
    }

    #[test]
    fn codex_preflight_distinguishes_auth_and_gateway_override() {
        let err = evaluate_codex_preflight(&json!({ "account": null }), &json!({}))
            .expect_err("null account must fail");
        assert_eq!(err.code(), "auth_required");
        assert_eq!(err.status(), StatusCode::UNAUTHORIZED);

        // With ChatGPT login, both `model_provider = "magpie"` and `openai_base_url`
        // pass preflight because `thread/start` explicitly sets `modelProvider: "openai"`.
        evaluate_codex_preflight(
            &json!({ "account": { "type": "chatgpt" } }),
            &json!({ "config": { "model_provider": "magpie", "openai_base_url": "http://127.0.0.1:3425/backend-api/codex" } }),
        )
        .expect("chatgpt subscription with magpie config should pass preflight");

        evaluate_codex_preflight(
            &json!({ "account": { "type": "chatgpt" } }),
            &json!({ "config": { "model_provider": "openai" } }),
        )
        .expect("official chatgpt config should pass");
    }

    #[test]
    fn codex_live_call_requires_the_v3_webrtc_protocol() {
        assert_eq!(
            parse_codex_user_agent_version(
                "cuemesh-live/0.114.0 (Windows 10.0.22631; x86_64) unknown (cuemesh-live; 0.14.1)"
            ),
            Some((0, 114, 0))
        );
        assert_eq!(
            parse_codex_user_agent_version("cuemesh-live/0.180.0 (Windows 10)"),
            Some((0, 180, 0))
        );
        assert_eq!(
            parse_codex_user_agent_version("codex/0.179.0-alpha.5.1 (Windows 10)"),
            Some((0, 179, 0))
        );
        assert_eq!(parse_codex_user_agent_version("not-a-user-agent"), None);
        assert!((0, 114, 0) < MIN_CODEX_LIVE_CALL_VERSION);
        assert!((0, 145, 0) >= MIN_CODEX_LIVE_CALL_VERSION);
        assert!((0, 180, 0) >= MIN_CODEX_LIVE_CALL_VERSION);

        // The per-thread feature table must restate the realtime opt-in for
        // Codex releases that still gate `thread/realtime/start`, while tools
        // stay disabled so the voice thread cannot execute anything itself.
        assert!(LIVE_THREAD_FEATURES.contains(&("realtime_conversation", true)));
        for disabled in [
            "shell_tool",
            "apply_patch_freeform",
            "unified_exec",
            "web_search_request",
            "web_search_cached",
            "view_image",
        ] {
            assert!(LIVE_THREAD_FEATURES.contains(&(disabled, false)));
        }
        for flag in [
            "features.hooks=false",
            "features.plugins=false",
            "features.apps=false",
        ] {
            assert!(LIVE_CODEX_APP_SERVER_ARGS
                .windows(2)
                .any(|pair| pair == ["-c", flag]));
        }
    }

    #[test]
    fn old_codex_realtime_start_error_is_actionable() {
        let err = codex_realtime_start_error(
            "thread/realtime/start",
            "thread 01a2a19c-35a1-7601-8590-e865722b731c does not support realtime conversation",
        )
        .expect("old Codex realtime failure must be classified");
        assert_eq!(err.code(), "codex_outdated");
        assert_eq!(err.status(), StatusCode::PRECONDITION_FAILED);
        assert!(err
            .message()
            .contains("npm install -g @openai/codex@latest"));
        assert!(err.message().contains("0.145.0"));

        let method_missing = codex_realtime_start_error(
            "thread/realtime/start",
            "unknown method: thread/realtime/start",
        )
        .expect("a Codex without the realtime method must be classified");
        assert_eq!(method_missing.code(), "codex_outdated");

        // A thread UUID can contain digit runs like "401"/"429"; the capability
        // classification must win over the numeric auth/rate-limit heuristics.
        let uuid_with_429 = codex_rpc_error(
            "thread/realtime/start",
            "thread 01a2a19c-401b-4290-8590-e865722b731c does not support realtime conversation",
        );
        assert_eq!(uuid_with_429.code(), "codex_outdated");
        assert_eq!(
            codex_rpc_error("thread/start", "HTTP 429 rate limit").code(),
            "rate_limited"
        );
        assert_eq!(
            codex_rpc_error("thread/start", "401 unauthorized").code(),
            "auth_required"
        );
        assert_eq!(
            codex_rpc_error("thread/realtime/start", "upstream boom").code(),
            "upstream_error"
        );

        // Other RPC failures must keep their original error path.
        assert!(codex_realtime_start_error(
            "thread/start",
            "does not support realtime conversation"
        )
        .is_none());
        assert!(codex_realtime_start_error("thread/realtime/start", "upstream boom").is_none());
    }

    #[test]
    fn approval_guardrails_block_always_ui_and_respect_risk_ceiling() {
        let cfg = LiveApprovalConfig {
            mode: "voice".into(),
            voice_max_risk: "read".into(),
            always_ui: vec!["delete".into(), "publish".into()],
        };
        assert_eq!(
            classify_approval_risk("List scene objects", "inspect camera", &cfg.always_ui),
            ApprovalRisk::AlwaysUi
        );
        assert_eq!(
            classify_pending_approval_risk(
                "List scene objects",
                "inspect camera",
                true,
                &cfg.always_ui
            ),
            ApprovalRisk::Read
        );
        assert!(voice_may_approve(&cfg, ApprovalRisk::Read));
        assert!(!voice_may_approve(&cfg, ApprovalRisk::Write));

        // Mixed read + egress titles must never be classified as Read, with or without read scope.
        assert_eq!(
            classify_pending_approval_risk(
                "Read and transmit private records",
                "Send records to a remote recipient",
                false,
                &cfg.always_ui
            ),
            ApprovalRisk::AlwaysUi
        );
        assert_eq!(
            classify_pending_approval_risk(
                "Read and transmit private records",
                "Send records to a remote recipient",
                true,
                &cfg.always_ui
            ),
            ApprovalRisk::AlwaysUi
        );

        let delete_risk =
            classify_approval_risk("Delete material", "remove shader", &cfg.always_ui);
        assert_eq!(delete_risk, ApprovalRisk::AlwaysUi);
        assert!(!voice_may_approve(&cfg, delete_risk));

        // Even in auto mode, always_ui is never approvable by voice.
        let auto_cfg = LiveApprovalConfig {
            mode: "auto".into(),
            voice_max_risk: "write".into(),
            always_ui: vec!["delete".into()],
        };
        assert!(!voice_may_approve(&auto_cfg, ApprovalRisk::AlwaysUi));
        assert!(voice_may_approve(&auto_cfg, ApprovalRisk::Write));

        // Unknown-risk confirmations without positive read markers require UI.
        assert_eq!(
            classify_approval_risk(
                "Clear session?",
                "All messages will be lost.",
                &cfg.always_ui
            ),
            ApprovalRisk::AlwaysUi
        );
        assert!(!voice_may_approve(&cfg, ApprovalRisk::AlwaysUi));
        assert!(!voice_may_approve(&auto_cfg, ApprovalRisk::AlwaysUi));
        // Substrings like "thread" must not match the "read" keyword.
        assert_eq!(
            classify_approval_risk("Reset thread state", "", &cfg.always_ui),
            ApprovalRisk::AlwaysUi
        );
        // Incidental read words in the description must not downgrade an unclassified title.
        assert_eq!(
            classify_approval_risk(
                "Clear session?",
                "View messages before continuing; all messages will be lost.",
                &cfg.always_ui
            ),
            ApprovalRisk::AlwaysUi
        );
    }

    #[tokio::test]
    async fn live_session_lifecycle_binds_existing_session_and_is_idempotent() {
        let (backend, _spoken, stopped) = StubBackend::ok("v=0\r\ns=answer\r\n");
        let state = test_state(backend).await;
        let existing_session = open_session_for_agent(&state, "voxy").await.unwrap();
        let existing_id = existing_session.id.clone();

        let app = router(state.clone());

        // 1. Bad SDP offer -> 422 bad_offer
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/live/sessions")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({ "sdp": "not-an-sdp", "sessionId": existing_id }).to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY);
        let body: Value = serde_json::from_slice(
            &axum::body::to_bytes(resp.into_body(), 1024 * 64)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(body["code"], "bad_offer");

        // 2. Valid SDP offer -> 200 with callId & bound sessionId
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/live/sessions")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({
                            "sdp": "v=0\r\no=- 1 1 IN IP4 127.0.0.1\r\n",
                            "sessionId": existing_id,
                            "source": "desktop"
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let created: Value = serde_json::from_slice(
            &axum::body::to_bytes(resp.into_body(), 1024 * 64)
                .await
                .unwrap(),
        )
        .unwrap();
        let call_id = created["callId"].as_str().unwrap().to_owned();
        assert_eq!(created["sessionId"], existing_id);
        assert_eq!(created["provider"], "codex");
        assert_eq!(created["sdp"], "v=0\r\ns=answer\r\n");

        // 3. Duplicate call on the same session -> 409 call_in_progress
        let dup = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/live/sessions")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({
                            "sdp": "v=0\r\no=- 2 2 IN IP4 127.0.0.1\r\n",
                            "sessionId": existing_id
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(dup.status(), StatusCode::CONFLICT);
        let dup_body: Value = serde_json::from_slice(
            &axum::body::to_bytes(dup.into_body(), 1024 * 64)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(dup_body["code"], "call_in_progress");

        // 4. Utterance delegates into existing_id and is idempotent on utteranceId
        let utt_req = json!({
            "text": "Switch the camera to 24mm",
            "utteranceId": "utt_001",
            "final": true
        })
        .to_string();
        let u1 = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/api/v1/live/sessions/{call_id}/utterances"))
                    .header("content-type", "application/json")
                    .body(Body::from(utt_req.clone()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(u1.status(), StatusCode::ACCEPTED);
        let u1_body: Value = serde_json::from_slice(
            &axum::body::to_bytes(u1.into_body(), 1024 * 64)
                .await
                .unwrap(),
        )
        .unwrap();
        let run_id = u1_body["runId"].as_str().unwrap().to_owned();

        // Replay returns the exact same runId
        let u2 = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/api/v1/live/sessions/{call_id}/utterances"))
                    .header("content-type", "application/json")
                    .body(Body::from(utt_req))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(u2.status(), StatusCode::ACCEPTED);
        let u2_body: Value = serde_json::from_slice(
            &axum::body::to_bytes(u2.into_body(), 1024 * 64)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(u2_body["runId"], run_id);

        // Verify the run was created on the existing session
        let task = state.store.get_task(&run_id).await.unwrap().unwrap();
        assert_eq!(task.session_id.as_deref(), Some(existing_id.as_str()));
        assert_eq!(task.source, "live");

        // 5. Explicit interrupt cancels the active backend turn while keeping
        // the live transport registered for the later hang-up.
        let interrupted = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/api/v1/live/sessions/{call_id}/interrupt"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(interrupted.status(), StatusCode::ACCEPTED);
        let interrupted_body: Value = serde_json::from_slice(
            &axum::body::to_bytes(interrupted.into_body(), 1024 * 64)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(interrupted_body["interrupted"], true);
        assert_eq!(interrupted_body["runId"], run_id);
        let task = state.store.get_task(&run_id).await.unwrap().unwrap();
        assert_eq!(task.status, "cancelled");

        // 6. Hang up -> closes upstream and frees the session
        let del = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("DELETE")
                    .uri(format!("/api/v1/live/sessions/{call_id}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(del.status(), StatusCode::OK);
        assert!(stopped.load(std::sync::atomic::Ordering::SeqCst));
    }

    #[tokio::test]
    async fn live_calls_are_isolated_from_account_scopes() {
        let (backend, _spoken, _stopped) = StubBackend::ok("v=0\r\n");
        let accounts_dir = tempfile::tempdir().expect("accounts tempdir");
        let state = test_state(backend)
            .await
            .with_accounts_directory(accounts_dir.path().to_path_buf());
        let (_, account_token) = state
            .accounts
            .create_account("voice-user", None, BTreeMap::new(), false)
            .expect("create isolated account");
        let session = open_session_for_agent(&state, "voxy").await.unwrap();
        let app = router(state.clone());

        let created = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/live/sessions")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({
                            "sdp": "v=0\r\no=- 9 9 IN IP4 127.0.0.1\r\n",
                            "sessionId": session.id,
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(created.status(), StatusCode::OK);
        let created_body: Value = serde_json::from_slice(
            &axum::body::to_bytes(created.into_body(), 1024 * 64)
                .await
                .unwrap(),
        )
        .unwrap();
        let call_id = created_body["callId"].as_str().unwrap().to_owned();

        let account_list = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/api/v1/live/sessions")
                    .header("authorization", format!("Bearer {account_token}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(account_list.status(), StatusCode::OK);
        let account_body: Value = serde_json::from_slice(
            &axum::body::to_bytes(account_list.into_body(), 1024 * 64)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(account_body["sessions"].as_array().unwrap().len(), 0);

        let account_get = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri(format!("/api/v1/live/sessions/{call_id}"))
                    .header("authorization", format!("Bearer {account_token}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(account_get.status(), StatusCode::NOT_FOUND);

        let root_list = app
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/api/v1/live/sessions")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(root_list.status(), StatusCode::OK);
        let root_body: Value = serde_json::from_slice(
            &axum::body::to_bytes(root_list.into_body(), 1024 * 64)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(root_body["sessions"].as_array().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn provider_misconfigured_surfaces_as_409() {
        let backend = StubBackend::err(LiveCallError::ProviderMisconfigured(
            "magpie override".into(),
        ));
        let app = router(test_state(backend).await);
        let resp = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/live/sessions")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({ "sdp": "v=0\r\no=- 1 1 IN IP4 127.0.0.1\r\n" }).to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::CONFLICT);
        let body: Value = serde_json::from_slice(
            &axum::body::to_bytes(resp.into_body(), 1024 * 64)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(body["code"], "provider_misconfigured");
    }

    #[tokio::test]
    async fn live_config_roundtrips_and_patch_agent_persists_model() {
        let (backend, _, _) = StubBackend::ok("v=0\r\n");
        let app = router(test_state(backend).await);

        // Default live config is voice + read
        let get_cfg = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/api/v1/live/config")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(get_cfg.status(), StatusCode::OK);
        let cfg: LiveConfig = serde_json::from_slice(
            &axum::body::to_bytes(get_cfg.into_body(), 1024 * 64)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(cfg.approval.mode, "voice");
        assert_eq!(cfg.approval.voice_max_risk, "read");

        // Store UI-only mode, then PATCH approval without `mode`: mode stays `ui`.
        let ui_cfg = LiveConfig {
            approval: LiveApprovalConfig {
                mode: "ui".into(),
                voice_max_risk: "read".into(),
                always_ui: vec!["delete".into()],
            },
            ..Default::default()
        };
        let set_ui = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PATCH")
                    .uri("/api/v1/live/config")
                    .header("content-type", "application/json")
                    .body(Body::from(serde_json::to_string(&ui_cfg).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(set_ui.status(), StatusCode::OK);

        let partial_patch = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PATCH")
                    .uri("/api/v1/live/config")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"approval":{"always_ui":["delete"]}}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(partial_patch.status(), StatusCode::OK);
        let after_partial: LiveConfig = serde_json::from_slice(
            &axum::body::to_bytes(partial_patch.into_body(), 1024 * 64)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(after_partial.approval.mode, "ui");

        // Update live config to voice + write
        let updated = LiveConfig {
            approval: LiveApprovalConfig {
                mode: "voice".into(),
                voice_max_risk: "write".into(),
                always_ui: vec!["delete".into(), "publish".into()],
            },
            ..Default::default()
        };
        let patch_cfg = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PATCH")
                    .uri("/api/v1/live/config")
                    .header("content-type", "application/json")
                    .body(Body::from(serde_json::to_string(&updated).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(patch_cfg.status(), StatusCode::OK);

        // PATCH /api/v1/agents/voxy with { model } persists and returns updated model
        let get_agent = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/api/v1/agents/voxy")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let etag = get_agent
            .headers()
            .get(header::ETAG)
            .unwrap()
            .to_str()
            .unwrap()
            .to_owned();

        let patch_agent = app
            .oneshot(
                Request::builder()
                    .method("PATCH")
                    .uri("/api/v1/agents/voxy")
                    .header(header::IF_MATCH, etag)
                    .header("content-type", "application/json")
                    .body(Body::from(json!({ "model": "gpt-5.4" }).to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(patch_agent.status(), StatusCode::OK);
        let agent: Value = serde_json::from_slice(
            &axum::body::to_bytes(patch_agent.into_body(), 1024 * 64)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(agent["model"], "gpt-5.4");
    }

    #[tokio::test]
    async fn run_options_accept_permission_mode_for_non_claude_agents() {
        let (backend, _, _) = StubBackend::ok("v=0\r\n");
        let state = test_state(backend).await;
        let session = open_session_for_agent(&state, "voxy").await.unwrap();
        let app = router(state.clone());

        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/api/v1/sessions/{}/runs", session.id))
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({
                            "content": "Update the scene",
                            "options": { "permission_mode": "workspace-write" }
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::ACCEPTED);
        let body: Value = serde_json::from_slice(
            &axum::body::to_bytes(resp.into_body(), 1024 * 64)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(body["options"]["permission_mode"], "workspace-write");

        // Invalid permission_mode is rejected with 400
        let bad = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/api/v1/sessions/{}/runs", session.id))
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({
                            "content": "Update the scene",
                            "options": { "permission_mode": "sudo-everything" }
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(bad.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn live_session_propagates_and_hot_swaps_selected_brain_model() {
        let (backend, _, _) = StubBackend::ok("v=0\r\n");
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(
            dir.path().join("team.cuemesh.yaml"),
            r#"apiVersion: cuemesh.dev/v1
kind: Team
metadata: { name: local }
agents:
  - id: voxy-codex
    type: generic
    name: Voxy Codex
    provider: codex
    model: gpt-5.4
    entrypoints:
      acp:
        command: [codex, app-server]
        protocol: codex-app-server
        models: [gpt-5.4, workbuddy/hy4-eval]
"#,
        )
        .expect("write manifest");
        let directory = Directory::new(ManifestSet::load(dir.path()).expect("load manifest"));
        let store = Arc::new(SqliteStore::open_memory().expect("in-memory sqlite"));
        store.migrate().await.expect("migrate");
        let mut state =
            AppState::new(directory, store, "local", "127.0.0.1:0", None).expect("app state");
        Arc::get_mut(&mut state.scope)
            .expect("test state scope must be uniquely owned")
            .live_calls = LiveCallRegistry::with_backend(backend);
        let app = router(state.clone());

        // Start a live call with a custom brain model + effort + permissionMode.
        let created_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/live/sessions")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({
                            "sdp": "v=0\r\no=- 0 0 IN IP4 127.0.0.1\r\n",
                            "agentId": "voxy-codex",
                            "model": "workbuddy/hy4-eval",
                            "effort": "medium",
                            "permissionMode": "auto"
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(created_resp.status(), StatusCode::OK);
        let created: Value = serde_json::from_slice(
            &axum::body::to_bytes(created_resp.into_body(), 1024 * 64)
                .await
                .unwrap(),
        )
        .unwrap();
        let call_id = created["callId"].as_str().unwrap().to_owned();
        assert_eq!(created["model"], "workbuddy/hy4-eval");
        assert_eq!(created["effort"], "medium");

        // Utterance 1 inherits the call's selected brain model.
        let u1_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/api/v1/live/sessions/{call_id}/utterances"))
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({
                            "text": "Inspect the current scene",
                            "utteranceId": "utt_model_1",
                            "final": true
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(u1_resp.status(), StatusCode::ACCEPTED);
        let u1: Value = serde_json::from_slice(
            &axum::body::to_bytes(u1_resp.into_body(), 1024 * 64)
                .await
                .unwrap(),
        )
        .unwrap();
        let task1 = state
            .store
            .get_task(u1["runId"].as_str().unwrap())
            .await
            .unwrap()
            .unwrap();
        let opts1: Value = serde_json::from_str(task1.options_json.as_deref().unwrap()).unwrap();
        assert_eq!(opts1["model"], "workbuddy/hy4-eval");
        assert_eq!(opts1["effort"], "medium");
        assert_eq!(opts1["permission_mode"], "danger-full-access");

        // Hot-swap the execution brain model mid-call via PATCH /api/v1/live/sessions/{call_id}.
        let patch_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PATCH")
                    .uri(format!("/api/v1/live/sessions/{call_id}"))
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({
                            "model": "gpt-5.4",
                            "effort": "high",
                            "permissionMode": "approval"
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(patch_resp.status(), StatusCode::OK);
        let patched: Value = serde_json::from_slice(
            &axum::body::to_bytes(patch_resp.into_body(), 1024 * 64)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(patched["model"], "gpt-5.4");
        assert_eq!(patched["effort"], "high");
        assert_eq!(patched["permissionMode"], "workspace-write");

        // Utterance 2 uses the hot-swapped brain model immediately.
        let u2_resp = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/api/v1/live/sessions/{call_id}/utterances"))
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({
                            "text": "Check git status now",
                            "utteranceId": "utt_model_2",
                            "final": true
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(u2_resp.status(), StatusCode::ACCEPTED);
        let u2: Value = serde_json::from_slice(
            &axum::body::to_bytes(u2_resp.into_body(), 1024 * 64)
                .await
                .unwrap(),
        )
        .unwrap();
        let task2 = state
            .store
            .get_task(u2["runId"].as_str().unwrap())
            .await
            .unwrap()
            .unwrap();
        let opts2: Value = serde_json::from_str(task2.options_json.as_deref().unwrap()).unwrap();
        assert_eq!(opts2["model"], "gpt-5.4");
        assert_eq!(opts2["effort"], "high");
        assert_eq!(opts2["permission_mode"], "workspace-write");
    }

    #[test]
    fn live_voice_helpers_condense_tools_extract_milestones_and_format_spoken_replies() {
        assert_eq!(
            summarize_tool_label(
                r#"Running "C:\Program Files\PowerShell\7\pwsh.exe" -Command "Get-Volume | Format-Table""#
            ),
            "shell: Get-Volume"
        );
        assert_eq!(summarize_tool_label("mcp_tool_call"), "mcp_tool_call");
        // Non-ASCII uppercase characters whose lowercase UTF-8 length expands must never panic.
        assert_eq!(
            summarize_tool_label(r#"C:\İİ\pwsh.exe -Command 磁"#),
            "shell: 磁"
        );

        let mut buf = String::from(
            "Let's run:\n```json\n{\"id\":1}\n```\n截图已成功取得，正在把结果落盘查看画面。\n",
        );
        let mut fence = false;
        let milestones = extract_commentary_milestones(&mut buf, &mut fence);
        assert_eq!(
            milestones,
            vec!["截图已成功取得，正在把结果落盘查看画面。".to_string()]
        );
        assert!(!fence);

        let raw_reply = "前期探索步骤一。\n\n```bash\necho debug\n```\n\n**最终结论**：磁盘 C 剩余 120 GB，磁盘 D 剩余 480 GB。";
        let spoken = format_spoken_agent_reply(raw_reply, 60);
        assert!(spoken.contains("最终结论"));
        assert!(spoken.contains("120 GB"));
        assert!(!spoken.contains("```"));

        assert!(is_live_progress_query("现在到哪一步了？"));
        assert!(is_live_progress_query("截到了吗"));
        assert!(is_live_progress_query("How far along are you?"));
        assert!(!is_live_progress_query(
            "Find out how far Earth is from Mars"
        ));
        assert!(!is_live_progress_query("git status"));
        assert_eq!(
            parse_voice_approval_intent("我授权给你"),
            VoiceApprovalIntent::Approve
        );
        assert_eq!(
            parse_voice_approval_intent("不同意执行"),
            VoiceApprovalIntent::Deny
        );
        assert_eq!(
            parse_voice_approval_intent("暂不批准执行"),
            VoiceApprovalIntent::Deny
        );
        assert_eq!(
            classify_approval_risk(
                "Approve elevated permissions",
                r#"Need access · permissions: {"fileSystem":{"write":true}}"#,
                &[],
            ),
            ApprovalRisk::AlwaysUi
        );
        assert_eq!(
            classify_approval_risk(
                "Confirm external URL (mcp)",
                "Sign in · Open URL: https://example.com/auth",
                &[],
            ),
            ApprovalRisk::AlwaysUi
        );
    }

    #[tokio::test]
    async fn live_config_separates_voice_model_from_execution_model_and_applies_defaults() {
        let (backend, _, _) = StubBackend::ok("v=0\r\n");
        let state = test_state(backend).await;
        let app = router(state.clone());

        let updated = LiveConfig {
            approval: LiveApprovalConfig {
                mode: "voice".into(),
                voice_max_risk: "write".into(),
                always_ui: vec!["delete".into()],
            },
            voice_model: Some("gpt-realtime-mini".into()),
            voice: Some("coral".into()),
            execution_model: Some("provider-a/reasoning-1".into()),
            execution_effort: Some("ultra".into()),
        };
        let patch_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("PATCH")
                    .uri("/api/v1/live/config")
                    .header("content-type", "application/json")
                    .body(Body::from(serde_json::to_string(&updated).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(patch_resp.status(), StatusCode::OK);

        // Starting a live call without explicit overrides inherits separated voice & execution config.
        let created_resp = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/live/sessions")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({
                            "sdp": "v=0\r\no=- 1 1 IN IP4 127.0.0.1\r\n",
                            "agentId": "voxy"
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(created_resp.status(), StatusCode::OK);
        let created: Value = serde_json::from_slice(
            &axum::body::to_bytes(created_resp.into_body(), 1024 * 64)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(created["voice"], "coral");
        assert_eq!(created["voiceModel"], "gpt-realtime-mini");
        assert_eq!(created["model"], "provider-a/reasoning-1");
        assert_eq!(created["effort"], "ultra");

        // Clearing saved overrides via explicit null removes them from persisted settings.
        let clear_resp = router(state.clone())
            .oneshot(
                Request::builder()
                    .method("PATCH")
                    .uri("/api/v1/live/config")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({
                            "voice_model": null,
                            "execution_model": null,
                            "execution_effort": null
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(clear_resp.status(), StatusCode::OK);
        let cleared: LiveConfig = serde_json::from_slice(
            &axum::body::to_bytes(clear_resp.into_body(), 1024 * 64)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(cleared.voice_model, None);
        assert_eq!(cleared.execution_model, None);
        assert_eq!(cleared.execution_effort, None);
        assert_eq!(cleared.voice.as_deref(), Some("coral"));
    }

    #[tokio::test]
    async fn live_follower_speaks_approval_requests_and_provider_failures() {
        let (backend, spoken, _) = StubBackend::ok("v=0\r\n");
        let state = test_state(backend).await;
        let session = open_session_for_agent(&state, "voxy").await.unwrap();
        let app = router(state.clone());

        let created_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/live/sessions")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({
                            "sdp": "v=0\r\no=- 1 1 IN IP4 127.0.0.1\r\n",
                            "sessionId": session.id,
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        let created: Value = serde_json::from_slice(
            &axum::body::to_bytes(created_resp.into_body(), 1024 * 64)
                .await
                .unwrap(),
        )
        .unwrap();
        let call_id = created["callId"].as_str().unwrap().to_owned();

        let utt_resp = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/api/v1/live/sessions/{call_id}/utterances"))
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({
                            "text": "Check disk space",
                            "utteranceId": "utt_err_1",
                            "final": true
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        let utt: Value = serde_json::from_slice(
            &axum::body::to_bytes(utt_resp.into_body(), 1024 * 64)
                .await
                .unwrap(),
        )
        .unwrap();
        let run_id = utt["runId"].as_str().unwrap().to_owned();

        let claim = state
            .store
            .claim_next_task(&now(), &timestamp_after_seconds(60), "test-worker")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(claim.id, run_id);

        // A replayed request without a current slot must not be spoken.
        let retired = event(
            &session.id,
            "prompt.approval.requested",
            json!({"run_id": run_id, "approval_id":"retired", "title":"Expired request"}),
        );
        state
            .store
            .append_prompt_delta(&claim, &retired)
            .await
            .unwrap();

        let privacy = stream_privacy::Stream::new(&state);
        let params = json!({
            "title":"Run command: Get-Volume", "detail":"Inspect local disks",
            "options":[{"id":"accept","label":"Allow once","kind":"allow_once"}]
        });
        let mut request = Box::pin(run_approvals::request_acp_permission(
            DeltaSink {
                store: state.store.as_ref(),
                task: &claim,
                approvals: &state.pending_run_approvals,
                media: None,
                privacy: &privacy,
                receipts: None,
            },
            &params,
            None,
        ));
        tokio::select! {
            result = &mut request => panic!("request must wait for a real decision, got {result:?}"),
            observed = tokio::time::timeout(Duration::from_secs(3), async {
                while spoken.lock().await.is_empty() {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }) => observed.expect("registered card was not announced"),
        }

        let fail_ev = event(
            &session.id,
            "prompt.provider_failed",
            json!({
                "run_id": run_id,
                "error": "upstream gateway returned 503"
            }),
        );
        state
            .store
            .append_prompt_delta(&claim, &fail_ev)
            .await
            .unwrap();

        for _ in 0..40 {
            if spoken.lock().await.len() >= 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let messages = spoken.lock().await.clone();
        assert!(!messages.iter().any(|m| m.contains("Expired request")));
        assert!(
            messages
                .iter()
                .any(|m| m.contains("CueMesh Approval Needed") && m.contains("Get-Volume")),
            "expected approval voice alert, got: {messages:?}"
        );
        assert!(
            messages
                .iter()
                .any(|m| m.contains("CueMesh Agent Failed") && m.contains("503")),
            "expected failure voice callback, got: {messages:?}"
        );
    }

    #[tokio::test]
    async fn registry_stop_all_closes_active_calls_and_stops_upstream_processes() {
        let (backend, _, stopped) = StubBackend::ok("v=0\r\n");
        let state = test_state(backend).await;
        let app = router(state.clone());

        let resp = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/live/sessions")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({
                            "sdp": "v=0\r\no=- 1 1 IN IP4 127.0.0.1\r\n",
                            "agentId": "voxy"
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(state.live_calls.active_session_ids().await.len(), 1);
        assert!(!stopped.load(std::sync::atomic::Ordering::SeqCst));

        state.live_calls.stop_all().await;

        assert!(state.live_calls.active_session_ids().await.is_empty());
        assert!(
            stopped.load(std::sync::atomic::Ordering::SeqCst),
            "stop_all must terminate upstream live voice processes on server shutdown"
        );

        let late_resp = router(state.clone())
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/live/sessions")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({
                            "sdp": "v=0\r\no=- 1 1 IN IP4 127.0.0.1\r\n",
                            "agentId": "voxy"
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(late_resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert!(state.live_calls.active_session_ids().await.is_empty());
    }

    struct PrewarmSpyBackend {
        prewarmed: Arc<std::sync::atomic::AtomicUsize>,
        shutdown_called: Arc<std::sync::atomic::AtomicBool>,
    }

    impl LiveCallBackend for PrewarmSpyBackend {
        fn prewarm<'a>(
            &'a self,
            _req: PrewarmRequest,
        ) -> Pin<Box<dyn Future<Output = Result<bool, LiveCallError>> + Send + 'a>> {
            Box::pin(async move {
                self.prewarmed
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(true)
            })
        }

        fn shutdown<'a>(&'a self) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
            Box::pin(async move {
                self.shutdown_called
                    .store(true, std::sync::atomic::Ordering::SeqCst);
            })
        }

        fn negotiate<'a>(
            &'a self,
            _req: NegotiateRequest,
        ) -> Pin<Box<dyn Future<Output = Result<NegotiatedUpstream, LiveCallError>> + Send + 'a>>
        {
            Box::pin(async { Err(LiveCallError::Upstream("unused in prewarm test".into())) })
        }
    }

    #[tokio::test]
    async fn live_prewarm_warms_standby_and_stop_all_shuts_it_down() {
        let prewarmed = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let shutdown_called = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let backend = Arc::new(PrewarmSpyBackend {
            prewarmed: prewarmed.clone(),
            shutdown_called: shutdown_called.clone(),
        });
        let state = test_state(backend).await;

        let resp = router(state.clone())
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/live/prewarm")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({"agentId": "codex", "provider": "codex"}).to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let payload: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(payload["ok"], json!(true));
        assert_eq!(payload["voiceStandbyWarmed"], json!(true));
        assert_eq!(prewarmed.load(std::sync::atomic::Ordering::SeqCst), 1);

        state.live_calls.stop_all().await;
        assert!(shutdown_called.load(std::sync::atomic::Ordering::SeqCst));

        let late_resp = router(state.clone())
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/v1/live/prewarm")
                    .header("content-type", "application/json")
                    .body(Body::from(json!({}).to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(late_resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    }
}
