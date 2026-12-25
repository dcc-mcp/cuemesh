//! Optional provider video input negotiation (`liveVideoV1`) for live calls.
//!
//! This module stays strictly in the control plane: it declares verified
//! capability entries, validates opaque call-scoped share bindings, checks SDP
//! receive direction and codec agreement, fences closed generations against
//! late events or replay, and guarantees no raw SDP, window handles, media
//! handles, or credentials are forwarded to providers or echoed in responses.

use super::*;

pub const LIVE_VIDEO_VERSION: u32 = 1;

const MAX_SHARE_ID_LEN: usize = 128;
const MAX_REASON_LEN: usize = 64;
const MAX_CODEC_LEN: usize = 64;
const MAX_CLOSED_BINDINGS: usize = 64;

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
                mode: LiveVideoMode::None,
                verified: false,
                verified_codecs: Vec::new(),
                limits: None,
                unavailable_reasons: vec!["codex_realtime_audio_only".into()],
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
            return Err(LiveCallError::LiveVideoForbiddenField(format!(
                "liveVideo must not include forbidden field '{key}'"
            )));
        }
    }
    Ok(())
}

fn validate_share_id(raw: &str) -> Result<String, LiveCallError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > MAX_SHARE_ID_LEN {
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
            return Err(LiveCallError::LiveVideoInvalidRequest(format!(
                "liveVideo contains unsupported field '{key}'"
            )));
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
            return Err(LiveCallError::LiveVideoInvalidRequest(format!(
                "liveVideo control contains unsupported field '{key}'"
            )));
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

    let vm_lower = voice_model.map(|m| m.trim().to_ascii_lowercase());
    // Collect candidates preferring exact voiceModel matches over provider wildcards.
    let exact: Vec<&LiveVideoCapabilityEntry> = cfg
        .capabilities
        .iter()
        .filter(|entry| {
            entry.provider.eq_ignore_ascii_case(provider)
                && vm_lower
                    .as_deref()
                    .is_some_and(|m| entry.voice_model.eq_ignore_ascii_case(m))
        })
        .collect();
    let candidates: Vec<&LiveVideoCapabilityEntry> = if !exact.is_empty() {
        exact
    } else {
        cfg.capabilities
            .iter()
            .filter(|entry| {
                entry.provider.eq_ignore_ascii_case(provider) && entry.voice_model == "*"
            })
            .collect()
    };
    let Some(&fallback) = candidates.first() else {
        return Err(LiveCallError::LiveVideoUnsupported(format!(
            "provider '{provider}' has no liveVideoV1 capability entry"
        )));
    };
    let entry = candidates
        .iter()
        .copied()
        .find(|e| {
            e.verified
                && e.mode == requested_mode
                && e.limits.is_some()
                && e.verified_codecs
                    .iter()
                    .any(|c| c.eq_ignore_ascii_case(requested_codec))
        })
        .or_else(|| {
            candidates
                .iter()
                .copied()
                .find(|e| e.verified && e.mode == requested_mode)
        })
        .or_else(|| {
            candidates
                .iter()
                .copied()
                .find(|e| e.mode == requested_mode)
        })
        .unwrap_or(fallback);
    if !entry.verified || entry.mode != requested_mode {
        let detail = if entry.unavailable_reasons.is_empty() {
            format!(
                "mode '{}' is unsupported for provider '{provider}' (advertised: '{}', verified: {})",
                requested_mode.as_str(),
                entry.mode.as_str(),
                entry.verified
            )
        } else {
            format!(
                "mode '{}' is unavailable for provider '{provider}': {}",
                requested_mode.as_str(),
                entry.unavailable_reasons.join(", ")
            )
        };
        return Err(LiveCallError::LiveVideoUnsupported(detail));
    }

    let codec_ok = entry
        .verified_codecs
        .iter()
        .any(|c| c.eq_ignore_ascii_case(requested_codec));
    if !codec_ok {
        return Err(LiveCallError::LiveVideoCodecMismatch(format!(
            "codec '{requested_codec}' is not in verified codecs for provider '{provider}'"
        )));
    }

    if entry.limits.is_none() {
        return Err(LiveCallError::LiveVideoUnsupported(format!(
            "provider '{provider}' is missing verified liveVideo limits"
        )));
    }
    Ok(entry)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum VideoDirection {
    SendOnly,
    RecvOnly,
    SendRecv,
    Inactive,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct SdpVideoSection {
    pub port: u16,
    pub direction: VideoDirection,
    pub codecs: Vec<String>,
}

/// Inspect video media sections in an SDP offer or answer without returning or
/// logging raw SDP lines.
pub(super) fn parse_sdp_video_section(sdp: &str) -> Option<SdpVideoSection> {
    let mut in_video = false;
    let mut seen_any_media = false;
    let mut found: Option<SdpVideoSection> = None;
    let mut session_direction = VideoDirection::SendRecv;
    let mut section_direction: Option<VideoDirection> = None;
    let mut allowed_pts: Vec<String> = Vec::new();

    for raw_line in sdp.replace("\r\n", "\n").lines() {
        let line = raw_line.trim();
        if let Some(rest) = line.strip_prefix("m=") {
            seen_any_media = true;
            if let Some(ref mut sec) = found {
                if in_video {
                    sec.direction = section_direction.unwrap_or(session_direction);
                }
            }
            let parts: Vec<&str> = rest.split_whitespace().collect();
            if parts.first().copied() == Some("video") {
                in_video = true;
                section_direction = None;
                let port = parts
                    .get(1)
                    .and_then(|p| p.parse::<u16>().ok())
                    .unwrap_or(0);
                allowed_pts = parts.iter().skip(3).map(|s| (*s).to_owned()).collect();
                found = Some(SdpVideoSection {
                    port,
                    direction: session_direction,
                    codecs: Vec::new(),
                });
            } else {
                in_video = false;
            }
            continue;
        }

        let dir = match line {
            "a=sendonly" => Some(VideoDirection::SendOnly),
            "a=recvonly" => Some(VideoDirection::RecvOnly),
            "a=sendrecv" => Some(VideoDirection::SendRecv),
            "a=inactive" => Some(VideoDirection::Inactive),
            _ => None,
        };
        if let Some(d) = dir {
            if in_video {
                section_direction = Some(d);
            } else if !seen_any_media {
                session_direction = d;
            }
            continue;
        }

        if in_video {
            if let Some(rtpmap) = line.strip_prefix("a=rtpmap:") {
                let mut parts = rtpmap.split_whitespace();
                let Some(pt) = parts.next() else { continue };
                let Some(encoding) = parts.next() else {
                    continue;
                };
                if allowed_pts.is_empty() || allowed_pts.iter().any(|p| p == pt) {
                    let codec = encoding.split('/').next().unwrap_or(encoding).trim();
                    if !codec.is_empty() {
                        if let Some(ref mut sec) = found {
                            sec.codecs.push(codec.to_owned());
                        }
                    }
                }
            }
        }
    }

    if in_video {
        if let Some(ref mut sec) = found {
            sec.direction = section_direction.unwrap_or(session_direction);
        }
    }
    found
}

fn direction_label(dir: VideoDirection) -> &'static str {
    match dir {
        VideoDirection::SendOnly => "sendonly",
        VideoDirection::RecvOnly => "recvonly",
        VideoDirection::SendRecv => "sendrecv",
        VideoDirection::Inactive => "inactive",
    }
}

pub(super) fn validate_offer_sdp_for_video(
    offer_sdp: &str,
    requested_codec: &str,
) -> Result<(), LiveCallError> {
    let Some(section) = parse_sdp_video_section(offer_sdp) else {
        return Err(LiveCallError::LiveVideoInactive(
            "SDP offer does not include an active video media section".into(),
        ));
    };
    if section.port == 0 {
        return Err(LiveCallError::LiveVideoInactive(
            "SDP offer video media section is rejected (port 0)".into(),
        ));
    }
    if !matches!(
        section.direction,
        VideoDirection::SendOnly | VideoDirection::SendRecv
    ) {
        return Err(LiveCallError::LiveVideoInactive(format!(
            "SDP offer video direction '{}' does not send media",
            direction_label(section.direction)
        )));
    }
    if !section
        .codecs
        .iter()
        .any(|c| c.eq_ignore_ascii_case(requested_codec))
    {
        return Err(LiveCallError::LiveVideoCodecMismatch(format!(
            "SDP offer does not advertise requested codec '{requested_codec}'"
        )));
    }
    Ok(())
}

pub(super) fn validate_answer_sdp_for_video(
    answer_sdp: &str,
    requested_codec: &str,
) -> Result<&'static str, LiveCallError> {
    let Some(section) = parse_sdp_video_section(answer_sdp) else {
        return Err(LiveCallError::LiveVideoInactive(
            "provider SDP answer omitted the video media section".into(),
        ));
    };
    if section.port == 0 {
        return Err(LiveCallError::LiveVideoRejected(
            "provider rejected the video media section (port 0)".into(),
        ));
    }
    if !matches!(
        section.direction,
        VideoDirection::RecvOnly | VideoDirection::SendRecv
    ) {
        return Err(LiveCallError::LiveVideoInactive(format!(
            "provider SDP answer video direction '{}' cannot receive video",
            direction_label(section.direction)
        )));
    }
    if !section
        .codecs
        .iter()
        .any(|c| c.eq_ignore_ascii_case(requested_codec))
    {
        return Err(LiveCallError::LiveVideoCodecMismatch(format!(
            "provider SDP answer did not negotiate requested codec '{requested_codec}'"
        )));
    }
    Ok(direction_label(section.direction))
}

/// Per-call video share lifecycle tracker that fences invalidated generations
/// and ignores late events.
#[derive(Default)]
pub(super) struct LiveVideoShareTracker {
    pub current: Option<LiveVideoAccepted>,
    closed: HashMap<String, u64>,
}

impl LiveVideoShareTracker {
    pub fn set_current(&mut self, accepted: LiveVideoAccepted) {
        self.current = Some(accepted);
    }

    pub fn is_closed(&self, share_id: &str, generation: u64) -> bool {
        self.closed
            .get(share_id)
            .is_some_and(|max_gen| generation <= *max_gen)
    }

    pub fn mark_closed(&mut self, share_id: &str, generation: u64) {
        let entry = self.closed.entry(share_id.to_owned()).or_insert(0);
        if generation > *entry {
            *entry = generation;
        }
        if self.closed.len() > MAX_CLOSED_BINDINGS {
            if let Some(evict) = self.closed.keys().find(|k| k.as_str() != share_id).cloned() {
                self.closed.remove(&evict);
            }
        }
    }

    pub fn current_active_or_paused(&self) -> Option<&LiveVideoAccepted> {
        self.current.as_ref().filter(|v| {
            matches!(
                v.state,
                LiveVideoShareState::Active | LiveVideoShareState::Paused
            )
        })
    }

    pub fn accept_peer_event(&self, ev: &LiveVideoPeerEvent) -> bool {
        let Some(cur) = self.current_active_or_paused() else {
            return false;
        };
        cur.share_id == ev.share_id && cur.generation == ev.generation
    }

    pub fn snapshot(&self) -> Option<LiveVideoAccepted> {
        self.current.clone()
    }
}

/// Session-scoped registry tracking closed `(shareId, generation)` pairs across
/// reconnect / `replaceExisting` calls so an expired or stopped binding can
/// never be resurrected on the same session.
#[derive(Default)]
pub(super) struct ClosedVideoBindings {
    by_session: HashMap<String, HashMap<String, u64>>,
}

impl ClosedVideoBindings {
    pub fn is_closed(&self, session_id: &str, share_id: &str, generation: u64) -> bool {
        self.by_session
            .get(session_id)
            .and_then(|m| m.get(share_id))
            .is_some_and(|max_gen| generation <= *max_gen)
    }

    pub fn mark_closed(&mut self, session_id: &str, share_id: &str, generation: u64) {
        let per_session = self.by_session.entry(session_id.to_owned()).or_default();
        let entry = per_session.entry(share_id.to_owned()).or_insert(0);
        if generation > *entry {
            *entry = generation;
        }
        if per_session.len() > MAX_CLOSED_BINDINGS {
            if let Some(evict) = per_session.keys().find(|k| k.as_str() != share_id).cloned() {
                per_session.remove(&evict);
            }
        }
    }
}
