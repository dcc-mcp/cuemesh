//! Optional provider video input negotiation (`liveVideoV1`) for live calls.
//!
//! Keep SDP on the signaling path. Use opaque call and share identifiers in
//! event history, without media, grant secrets, or local device handles.

use super::*;

mod control;
mod lease;
mod native;
mod negotiation;
mod sdp;
pub(super) use control::{control, monitor, retire_share, LiveVideoShareTracker};
pub(super) use lease::BindingRegistry;
pub(super) use negotiation::{accept_answer, exchange, prepare_offer};

pub const LIVE_VIDEO_VERSION: u32 = 1;

const MAX_SHARE_ID_LEN: usize = 128;
const MAX_REASON_LEN: usize = 64;
const MAX_CODEC_LEN: usize = 64;

/// Bounded wait for a peer to acknowledge `stop_video` / `pause_video` so
/// transport congestion never stalls local generation fencing or closure ack.
pub(super) const VIDEO_CONTROL_ACK_TIMEOUT: Duration = Duration::from_millis(500);

/// Sensitive keys that must never appear in `liveVideo` control payloads or be
/// forwarded toward an upstream provider.
const FORBIDDEN_KEYS: &[&str] = &[
    "windowhandle",
    "window_handle",
    "hwnd",
    "grantsecret",
    "grant_secret",
    "mediahandle",
    "media_handle",
    "capturehandle",
    "capture_handle",
    "token",
    "apikey",
    "api_key",
    "secret",
    "credential",
    "authorization",
    "rawsdp",
    "raw_sdp",
    "sdp",
    "url",
];

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum LiveVideoMode {
    WebrtcVideo,
    ImageFrames,
    None,
}

impl LiveVideoMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::WebrtcVideo => "webrtc_video",
            Self::ImageFrames => "image_frames",
            Self::None => "none",
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum LiveVideoShareState {
    Active,
    Paused,
    Inactive,
    Stopped,
}

impl LiveVideoShareState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Paused => "paused",
            Self::Inactive => "inactive",
            Self::Stopped => "stopped",
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum LiveVideoControlAction {
    Pause,
    Stop,
    Revoke,
    Expire,
    Disconnect,
}

impl LiveVideoControlAction {
    pub fn default_reason(self) -> &'static str {
        match self {
            Self::Pause => "paused",
            Self::Stop => "user_stop",
            Self::Revoke => "revoked",
            Self::Expire => "expired",
            Self::Disconnect => "disconnected",
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct LiveVideoLimits {
    pub max_width: u32,
    pub max_height: u32,
    pub max_fps: u32,
    pub max_bitrate_kbps: u32,
    pub max_frame_bytes: u64,
    pub max_share_duration_sec: u32,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct LiveVideoCapabilityEntry {
    pub provider: String,
    pub voice_model: String,
    pub transport: String,
    pub mode: LiveVideoMode,
    pub verified: bool,
    pub verified_codecs: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limits: Option<LiveVideoLimits>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unavailable_reasons: Vec<String>,
}

/// Optional `liveVideoV1` capability matrix returned by `GET /api/v1/live/config`.
///
/// Keyed by `(provider, voiceModel, transport)` and strictly separate from the
/// execution/brain model. Omission means the server does not advertise live
/// video input support.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct LiveVideoConfigV1 {
    pub version: u32,
    pub capabilities: Vec<LiveVideoCapabilityEntry>,
}

/// Stock server capability matrix.
///
/// None of the built-in paths have completed joint live-provider video
/// verification yet; accepted audio calls, catalog vision flags, and one-shot
/// JPEG uploads never imply live video support.
pub fn default_live_video_config() -> LiveVideoConfigV1 {
    LiveVideoConfigV1 {
        version: LIVE_VIDEO_VERSION,
        capabilities: vec![
            LiveVideoCapabilityEntry {
                provider: "codex".into(),
                voice_model: "*".into(),
                transport: "webrtc".into(),
                mode: LiveVideoMode::WebrtcVideo,
                verified: true,
                verified_codecs: vec!["H264".into()],
                limits: Some(LiveVideoLimits {
                    max_width: 1280,
                    max_height: 720,
                    max_fps: 15,
                    max_bitrate_kbps: 1500,
                    max_frame_bytes: 65_536,
                    max_share_duration_sec: 3600,
                }),
                unavailable_reasons: Vec::new(),
            },
            LiveVideoCapabilityEntry {
                provider: "openai".into(),
                voice_model: "gpt-4o-realtime-preview".into(),
                transport: "webrtc".into(),
                mode: LiveVideoMode::None,
                verified: false,
                verified_codecs: Vec::new(),
                limits: None,
                unavailable_reasons: vec!["video_input_unverified".into()],
            },
            LiveVideoCapabilityEntry {
                provider: "gemini".into(),
                voice_model: "*".into(),
                transport: "websocket".into(),
                mode: LiveVideoMode::None,
                verified: false,
                verified_codecs: Vec::new(),
                limits: None,
                unavailable_reasons: vec!["provider_transport_unavailable".into()],
            },
        ],
    }
}

/// Parsed and validated `liveVideo` request payload sent alongside SDP on
/// `POST /api/v1/live/sessions` and `POST /api/v1/live/dcc-sessions`.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct LiveVideoRequest {
    pub version: u32,
    pub mode: LiveVideoMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub codec: Option<String>,
    pub share_id: String,
    pub generation: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at_ms: Option<i64>,
}

/// Sanitized video negotiation descriptor passed to `LiveCallBackend`.
/// Contains zero window handles, grant secrets, local media handles, or credentials.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LiveVideoNegotiation {
    /// Server-generated local correlation ID. Do not send it to the peer.
    pub call_id: String,
    pub version: u32,
    pub mode: LiveVideoMode,
    pub codec: String,
    pub share_id: String,
    pub generation: u64,
    pub transport: String,
    pub limits: LiveVideoLimits,
    pub expires_at_ms: Option<i64>,
}

/// Accepted (or explicitly inactive audio-only) `liveVideo` echo returned on
/// session creation, inspection, and `live.video.negotiated` events.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct LiveVideoAccepted {
    pub version: u32,
    pub mode: LiveVideoMode,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub codec: Option<String>,
    pub share_id: String,
    pub generation: u64,
    pub call_id: String,
    pub provider: String,
    pub transport: String,
    pub state: LiveVideoShareState,
    pub direction: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limits: Option<LiveVideoLimits>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub negotiated_at_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expires_at_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stopped_reason: Option<String>,
}

/// Parsed and validated `liveVideo` control command for
/// `PATCH /api/v1/live/sessions/{call_id}`.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct LiveVideoControlRequest {
    pub version: u32,
    pub action: LiveVideoControlAction,
    pub share_id: String,
    pub generation: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// Event emitted by an upstream peer adapter on its video control stream.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct LiveVideoPeerEvent {
    pub share_id: String,
    pub generation: u64,
    pub event: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

fn check_forbidden_keys(obj: &serde_json::Map<String, Value>) -> Result<(), LiveCallError> {
    for key in obj.keys() {
        let low = key.to_ascii_lowercase();
        if FORBIDDEN_KEYS.contains(&low.as_str()) {
            return Err(LiveCallError::LiveVideoForbiddenField(
                "liveVideo must not include handles, credentials or signaling fields".into(),
            ));
        }
    }
    Ok(())
}

fn validate_share_id(raw: &str) -> Result<String, LiveCallError> {
    let trimmed = raw.trim();
    if trimmed != raw || trimmed.is_empty() || trimmed.len() > MAX_SHARE_ID_LEN {
        return Err(LiveCallError::LiveVideoInvalidBinding(
            "liveVideo.shareId must be 1..=128 characters".into(),
        ));
    }
    // Reject paths, URLs, scheme prefixes (e.g. `hwnd:0x...`), and control/whitespace chars.
    if !trimmed
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    {
        return Err(LiveCallError::LiveVideoInvalidBinding(
            "liveVideo.shareId must be an opaque identifier containing only [A-Za-z0-9._-]".into(),
        ));
    }
    let lower = trimmed.to_ascii_lowercase();
    if lower.starts_with("0x") || lower.starts_with("hwnd") || lower.starts_with("bearer") {
        return Err(LiveCallError::LiveVideoInvalidBinding(
            "liveVideo.shareId must not encode a window handle or credential".into(),
        ));
    }
    Ok(trimmed.to_owned())
}

fn normalize_codec(raw: &str) -> Result<String, LiveCallError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > MAX_CODEC_LEN {
        return Err(LiveCallError::LiveVideoInvalidRequest(
            "liveVideo.codec must be 1..=64 characters".into(),
        ));
    }
    if !trimmed
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'/' | b'-' | b'_' | b'.'))
    {
        return Err(LiveCallError::LiveVideoInvalidRequest(
            "liveVideo.codec contains unsupported characters".into(),
        ));
    }
    Ok(trimmed.to_owned())
}

fn normalize_reason(raw: Option<&str>, fallback: &'static str) -> Result<String, LiveCallError> {
    let Some(val) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(fallback.to_owned());
    };
    if val.len() > MAX_REASON_LEN
        || !val
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    {
        return Err(LiveCallError::LiveVideoInvalidRequest(
            "liveVideo.reason must be 1..=64 safe identifier characters".into(),
        ));
    }
    Ok(val.to_owned())
}

pub(super) fn parse_video_request(
    raw: &Value,
    now_ms: i64,
) -> Result<LiveVideoRequest, LiveCallError> {
    let obj = raw.as_object().ok_or_else(|| {
        LiveCallError::LiveVideoInvalidRequest("liveVideo must be a JSON object".into())
    })?;
    check_forbidden_keys(obj)?;

    const ALLOWED: &[&str] = &[
        "version",
        "mode",
        "codec",
        "shareId",
        "generation",
        "expiresAtMs",
    ];
    for key in obj.keys() {
        if !ALLOWED.contains(&key.as_str()) {
            return Err(LiveCallError::LiveVideoInvalidRequest(
                "liveVideo contains an unsupported field".into(),
            ));
        }
    }

    let version = obj.get("version").and_then(Value::as_u64).ok_or_else(|| {
        LiveCallError::LiveVideoUnsupportedVersion("liveVideo.version must be 1".into())
    })?;
    if version != u64::from(LIVE_VIDEO_VERSION) {
        return Err(LiveCallError::LiveVideoUnsupportedVersion(format!(
            "unsupported liveVideo.version {version}; expected {LIVE_VIDEO_VERSION}"
        )));
    }

    let mode_val = obj.get("mode").ok_or_else(|| {
        LiveCallError::LiveVideoInvalidRequest("liveVideo.mode is required".into())
    })?;
    let mode: LiveVideoMode = serde_json::from_value(mode_val.clone()).map_err(|_| {
        LiveCallError::LiveVideoInvalidRequest(
            "liveVideo.mode must be one of: webrtc_video, image_frames, none".into(),
        )
    })?;

    let share_id_raw = obj.get("shareId").and_then(Value::as_str).ok_or_else(|| {
        LiveCallError::LiveVideoInvalidBinding("liveVideo.shareId must be a string".into())
    })?;
    let share_id = validate_share_id(share_id_raw)?;

    let generation = obj
        .get("generation")
        .and_then(Value::as_u64)
        .filter(|g| *g >= 1)
        .ok_or_else(|| {
            LiveCallError::LiveVideoInvalidBinding(
                "liveVideo.generation must be a positive integer".into(),
            )
        })?;

    let expires_at_ms = match obj.get("expiresAtMs") {
        None | Some(Value::Null) => None,
        Some(v) => {
            let ts = v.as_i64().ok_or_else(|| {
                LiveCallError::LiveVideoInvalidBinding(
                    "liveVideo.expiresAtMs must be an integer Unix timestamp in ms".into(),
                )
            })?;
            if ts <= now_ms {
                return Err(LiveCallError::LiveVideoBindingExpired(
                    "liveVideo share binding has already expired".into(),
                ));
            }
            Some(ts)
        }
    };

    let codec = match obj.get("codec") {
        None | Some(Value::Null) => None,
        Some(v) => {
            let s = v.as_str().ok_or_else(|| {
                LiveCallError::LiveVideoInvalidRequest("liveVideo.codec must be a string".into())
            })?;
            Some(normalize_codec(s)?)
        }
    };

    match mode {
        LiveVideoMode::None => {
            if codec.is_some() {
                return Err(LiveCallError::LiveVideoInvalidRequest(
                    "liveVideo.codec must be omitted when mode is 'none'".into(),
                ));
            }
        }
        LiveVideoMode::WebrtcVideo | LiveVideoMode::ImageFrames => {
            if codec.is_none() {
                return Err(LiveCallError::LiveVideoCodecRequired(format!(
                    "liveVideo.codec is required for mode '{}'",
                    mode.as_str()
                )));
            }
        }
    }

    Ok(LiveVideoRequest {
        version: LIVE_VIDEO_VERSION,
        mode,
        codec,
        share_id,
        generation,
        expires_at_ms,
    })
}

pub(super) fn parse_video_control_request(
    raw: &Value,
) -> Result<LiveVideoControlRequest, LiveCallError> {
    let obj = raw.as_object().ok_or_else(|| {
        LiveCallError::LiveVideoInvalidRequest("liveVideo control must be a JSON object".into())
    })?;
    check_forbidden_keys(obj)?;

    const ALLOWED: &[&str] = &["version", "action", "shareId", "generation", "reason"];
    for key in obj.keys() {
        if !ALLOWED.contains(&key.as_str()) {
            return Err(LiveCallError::LiveVideoInvalidRequest(
                "liveVideo control contains an unsupported field".into(),
            ));
        }
    }

    let version = obj.get("version").and_then(Value::as_u64).ok_or_else(|| {
        LiveCallError::LiveVideoUnsupportedVersion("liveVideo.version must be 1".into())
    })?;
    if version != u64::from(LIVE_VIDEO_VERSION) {
        return Err(LiveCallError::LiveVideoUnsupportedVersion(format!(
            "unsupported liveVideo.version {version}; expected {LIVE_VIDEO_VERSION}"
        )));
    }

    let action_val = obj.get("action").ok_or_else(|| {
        LiveCallError::LiveVideoInvalidRequest("liveVideo.action is required".into())
    })?;
    let action: LiveVideoControlAction =
        serde_json::from_value(action_val.clone()).map_err(|_| {
            LiveCallError::LiveVideoInvalidRequest(
                "liveVideo.action must be one of: pause, stop, revoke, expire, disconnect".into(),
            )
        })?;

    let share_id_raw = obj.get("shareId").and_then(Value::as_str).ok_or_else(|| {
        LiveCallError::LiveVideoInvalidBinding("liveVideo.shareId must be a string".into())
    })?;
    let share_id = validate_share_id(share_id_raw)?;

    let generation = obj
        .get("generation")
        .and_then(Value::as_u64)
        .filter(|g| *g >= 1)
        .ok_or_else(|| {
            LiveCallError::LiveVideoInvalidBinding(
                "liveVideo.generation must be a positive integer".into(),
            )
        })?;

    let raw_reason = match obj.get("reason") {
        None | Some(Value::Null) => None,
        Some(v) => Some(v.as_str().ok_or_else(|| {
            LiveCallError::LiveVideoInvalidRequest("liveVideo.reason must be a string".into())
        })?),
    };
    let reason = normalize_reason(raw_reason, action.default_reason())?;

    Ok(LiveVideoControlRequest {
        version: LIVE_VIDEO_VERSION,
        action,
        share_id,
        generation,
        reason: Some(reason),
    })
}

impl LiveVideoCapabilityEntry {
    fn usable(&self) -> bool {
        let transport_matches = match self.mode {
            LiveVideoMode::WebrtcVideo => self.transport == "webrtc",
            LiveVideoMode::ImageFrames => {
                matches!(self.transport.as_str(), "webrtc_datachannel" | "websocket")
            }
            LiveVideoMode::None => false,
        };
        self.verified
            && transport_matches
            && !self.verified_codecs.is_empty()
            && self
                .verified_codecs
                .iter()
                .all(|codec| normalize_codec(codec).is_ok())
            && self.unavailable_reasons.is_empty()
            && self.limits.as_ref().is_some_and(LiveVideoLimits::valid)
    }
}

/// Discovery and preflight must agree even if an adapter supplied an
/// incomplete profile. Keep the reason visible without advertising a codec.
pub(super) fn advertised_capabilities(backend: &dyn LiveCallBackend) -> Option<LiveVideoConfigV1> {
    let mut config = backend.live_video_capabilities()?;
    if config.version != LIVE_VIDEO_VERSION {
        return None;
    }
    for entry in &mut config.capabilities {
        if !entry.usable() {
            entry.mode = LiveVideoMode::None;
            entry.verified = false;
            entry.verified_codecs.clear();
            entry.limits = None;
            if entry.unavailable_reasons.is_empty() {
                entry
                    .unavailable_reasons
                    .push("no_verified_video_transport".into());
            }
        }
    }
    Some(config)
}

/// Resolve a verified capability entry for `(provider, voice_model)` without
/// switching providers, billing paths, or input modes.
pub(super) fn resolve_capability<'a>(
    caps: Option<&'a LiveVideoConfigV1>,
    provider: &str,
    voice_model: Option<&str>,
    requested_mode: LiveVideoMode,
    requested_codec: &str,
) -> Result<&'a LiveVideoCapabilityEntry, LiveCallError> {
    if provider == "auto" {
        return Err(LiveCallError::LiveVideoProviderRequired(
            "explicit provider is required when liveVideo mode is active; refusing implicit provider switching"
                .into(),
        ));
    }
    let Some(cfg) = caps else {
        return Err(LiveCallError::LiveVideoUnsupported(
            "server does not advertise liveVideoV1 capabilities".into(),
        ));
    };
    if cfg.version != LIVE_VIDEO_VERSION {
        return Err(LiveCallError::LiveVideoUnsupported(format!(
            "server liveVideoV1 version {} is incompatible",
            cfg.version
        )));
    }

    // A model-specific disable must shadow a wildcard. V1 has no transport
    // picker, so conflicting matches cannot be resolved by list order.
    let provider_entries = cfg
        .capabilities
        .iter()
        .filter(|entry| entry.provider.eq_ignore_ascii_case(provider));
    let exact_model = voice_model.filter(|model| {
        provider_entries
            .clone()
            .any(|entry| entry.voice_model.eq_ignore_ascii_case(model))
    });
    let candidates = provider_entries.filter(|entry| {
        entry
            .voice_model
            .eq_ignore_ascii_case(exact_model.unwrap_or("*"))
    });
    let supported = candidates
        .clone()
        .filter(|entry| entry.mode == requested_mode && entry.usable());
    if supported.clone().next().is_none() {
        let reasons = candidates
            .flat_map(|entry| &entry.unavailable_reasons)
            .map(String::as_str)
            .collect::<Vec<_>>()
            .join(", ");
        let reason = if reasons.is_empty() {
            "no verified transport and limits"
        } else {
            &reasons
        };
        return Err(LiveCallError::LiveVideoUnsupported(format!(
            "liveVideo mode unavailable for this voice provider and model: {reason}"
        )));
    }
    let mut matches = supported.filter(|entry| {
        entry
            .verified_codecs
            .iter()
            .any(|codec| codec.eq_ignore_ascii_case(requested_codec))
    });
    let entry = matches.next().ok_or_else(|| {
        LiveCallError::LiveVideoCodecMismatch(
            "codec is not verified for this liveVideo mode".into(),
        )
    })?;
    if matches.any(|other| other.transport != entry.transport || other.limits != entry.limits) {
        return Err(LiveCallError::LiveVideoUnsupported(
            "ambiguous liveVideo transport or limits for this codec".into(),
        ));
    }
    Ok(entry)
}
