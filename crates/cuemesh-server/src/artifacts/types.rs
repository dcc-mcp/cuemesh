//! Data transfer types for CueMesh Magpie-compatible interactive artifacts,
//! capability runtime tokens, viewer comments, and Gateway `#3069` review overlays.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

/// Default maximum HTML size for a single interactive artifact page (2 MiB).
pub const MAX_ARTIFACT_HTML_BYTES: usize = 2 * 1024 * 1024;
/// Default maximum single supporting asset size (64 MiB; larger files stream via `/api/v1/files/stream`).
pub const MAX_ARTIFACT_FILE_BYTES: usize = 64 * 1024 * 1024;
/// Maximum supporting files per artifact revision.
pub const MAX_ARTIFACT_FILES: usize = 64;

/// Capabilities declared by an interactive artifact page, matching Magpie's
/// `capabilities` object (`{"db": {}, "user": {}, "comments": {}, "mcp": {...}}`).
pub type ArtifactCapabilities = BTreeMap<String, Value>;

/// Input format for a supporting file inside `publish_artifact.files`.
/// Supports local path string, inline `{ "text": "..." }`, or `{ "base64": "..." }`.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(untagged)]
pub enum ArtifactFileInput {
    LocalPath(String),
    Text { text: String },
    Base64 { base64: String },
}

/// Request payload for `publish_artifact` (both REST `POST /api/v1/artifacts` and MCP `publish_artifact`).
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct PublishArtifactRequest {
    #[serde(default)]
    pub id: Option<String>,
    /// Expected base version when updating an existing artifact; refuses clobbering newer heads.
    #[serde(default)]
    pub version: Option<i64>,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub label: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub html: Option<String>,
    #[serde(default)]
    pub file_path: Option<String>,
    #[serde(default)]
    pub files: BTreeMap<String, Option<ArtifactFileInput>>,
    #[serde(default)]
    pub capabilities: Option<ArtifactCapabilities>,
    #[serde(default)]
    pub author_agent: Option<String>,
    #[serde(default)]
    pub project_id: Option<String>,
    #[serde(default)]
    pub job_id: Option<String>,
    /// Optional link to an immutable `dcc-mcp-core#3069` Gateway publication ID.
    #[serde(default)]
    pub gateway_review_id: Option<String>,
}

/// Content-addressed metadata for a stored file in an artifact version.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct StoredArtifactFile {
    pub sha256: String,
    pub size_bytes: usize,
    pub mime: String,
}

/// Compact summary returned by `list_artifacts`.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ArtifactSummary {
    pub id: String,
    pub version: i64,
    pub head_version: i64,
    pub title: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    pub capabilities: ArtifactCapabilities,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub author_agent: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub job_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gateway_review_id: Option<String>,
    pub comment_count: usize,
    pub created_at: String,
    pub updated_at: String,
    pub path: String,
    pub version_path: String,
    pub url: String,
    pub version_url: String,
}

/// Full manifest returned by `publish_artifact` and `read_artifact`.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ArtifactManifest {
    #[serde(flatten)]
    pub summary: ArtifactSummary,
    pub files: BTreeMap<String, StoredArtifactFile>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub html: Option<String>,
}

/// Viewer comment or sign-off annotation attached either to a CueMesh interactive
/// artifact (`target_kind = "artifact"`) or overlaid non-destructively onto an
/// immutable `dcc-mcp-core#3069` Gateway review (`target_kind = "gateway_review"`).
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ArtifactComment {
    pub id: String,
    pub target_kind: String,
    pub target_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<i64>,
    pub author: String,
    pub surface: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub anchor: Option<Value>,
    pub body: String,
    pub status: String,
    pub created_at: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct CreateCommentRequest {
    #[serde(default)]
    pub version: Option<i64>,
    #[serde(default)]
    pub author: Option<String>,
    #[serde(default)]
    pub surface: Option<String>,
    #[serde(default)]
    pub anchor: Option<Value>,
    pub body: String,
    #[serde(default)]
    pub status: Option<String>,
}

/// Operation payload for `artifact_data` and runtime `db` capability.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ArtifactDataRequest {
    /// `"get"` | `"set"` | `"update"` | `"delete"` | `"list"` | `"seed"`
    pub op: String,
    #[serde(default = "default_collection")]
    pub collection: String,
    #[serde(default)]
    pub doc_id: Option<String>,
    #[serde(default)]
    pub data: Option<Value>,
}

fn default_collection() -> String {
    "default".to_string()
}

pub fn valid_artifact_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 64
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
}

pub fn valid_relative_file_path(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 200
        && !value.starts_with('/')
        && !value.contains('\\')
        && value.split('/').all(|seg| {
            !seg.is_empty()
                && seg != "."
                && seg != ".."
                && !seg.starts_with('.')
                && seg
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        })
}

pub fn guess_mime_from_path(name: &str) -> &'static str {
    let ext = name
        .rsplit('.')
        .next()
        .unwrap_or_default()
        .to_ascii_lowercase();
    match ext.as_str() {
        "html" | "htm" => "text/html; charset=utf-8",
        "js" | "mjs" => "text/javascript; charset=utf-8",
        "css" => "text/css; charset=utf-8",
        "json" => "application/json",
        "webmanifest" => "application/manifest+json",
        "svg" => "image/svg+xml",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "webp" => "image/webp",
        "gif" => "image/gif",
        "ico" => "image/x-icon",
        "mp4" => "video/mp4",
        "webm" => "video/webm",
        "mov" => "video/quicktime",
        "mp3" => "audio/mpeg",
        "wav" => "audio/wav",
        "ogg" => "audio/ogg",
        "glb" => "model/gltf-binary",
        "gltf" => "model/gltf+json",
        "obj" => "model/obj",
        "fbx" => "application/octet-stream",
        "hdr" => "image/vnd.radiance",
        "exr" => "image/x-exr",
        "wasm" => "application/wasm",
        "woff2" => "font/woff2",
        "woff" => "font/woff",
        "ttf" => "font/ttf",
        "md" | "txt" => "text/plain; charset=utf-8",
        "pdf" => "application/pdf",
        _ => "application/octet-stream",
    }
}
