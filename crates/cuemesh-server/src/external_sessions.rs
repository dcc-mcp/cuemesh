//! Standardized cross-client External Session Federation for CueMesh.
//!
//! All external coding-agent & assistant clients (Codex, Claude Code, Antigravity,
//! CodeBuddy, WorkBuddy, OpenMausBot, Grok Bot, DeepSeek Harness, and any future
//! runtime) implement `ExternalSessionProvider` and register in
//! `ExternalProviderRegistry`.
//!
//! See `docs/external-session-federation.md`, `AGENTS.md`, and
//! `skills/cuemesh-external-provider/SKILL.md` for the mandatory contract.

use std::collections::{HashMap, HashSet};
use std::fs::{self, File};
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};
use std::time::UNIX_EPOCH;

use axum::extract::{Path as AxumPath, Query};
use axum::http::StatusCode;
use axum::Json;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::*;

const MAX_LIST_BYTES: u64 = 256 * 1024;
const MAX_DETAIL_BYTES: u64 = 3 * 1024 * 1024;
const LIST_HEAD_BYTES: u64 = 192 * 1024;
const DETAIL_HEAD_BYTES: u64 = 96 * 1024;
const MAX_CODEX_INDEX_BYTES: u64 = 1024 * 1024;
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

#[derive(Debug, Clone, Serialize)]
pub struct ResolvedContinuePlan {
    pub mode: ContinueMode,
    pub bidirectional: bool,
    pub source: String,
    pub target_backend: String,
    pub reason: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resume_spec: Option<NativeResumeSpec>,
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

    pub fn resolve_continue_plan(
        &self,
        source: &str,
        target_backend: &str,
        requested_mode: Option<&str>,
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
        let resume_spec = provider
            .as_ref()
            .and_then(|p| p.native_resume_spec(summary));
        let can_resume = provider
            .as_ref()
            .is_some_and(|p| p.descriptor().capabilities.can_native_resume)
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
            }
        } else {
            let reason = if !same_engine {
                "已切换至不同引擎，将以分叉（Fork）方式在 CueMesh 继续，不修改原端记录".to_string()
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
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Shared Read-Only Helpers
// ---------------------------------------------------------------------------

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

const INJECTED_REMINDER_TAGS: &[&str] = &[
    "system-reminder",
    "app-context",
    "environment_context",
    "developer_instructions",
    "INSTRUCTIONS",
    "CONTEXT_SUMMARY",
];

fn strip_tag_blocks(mut cur: String, tag: &str) -> String {
    let open_lower = format!("<{}", tag.to_ascii_lowercase());
    let close_lower = format!("</{}>", tag.to_ascii_lowercase());

    loop {
        // `to_ascii_lowercase` preserves UTF-8 byte indices 1:1.
        let lower = cur.to_ascii_lowercase();
        let mut search_from = 0usize;
        let mut found_start = None;
        while let Some(rel) = lower[search_from..].find(&open_lower) {
            let start = search_from + rel;
            let after_name = start + open_lower.len();
            let next_byte = lower.as_bytes().get(after_name).copied();
            if matches!(next_byte, Some(b'>' | b' ' | b'\t' | b'\n' | b'\r' | b'/')) {
                found_start = Some(start);
                break;
            }
            search_from = after_name;
        }
        let Some(start) = found_start else {
            break;
        };
        if let Some(end_rel) = lower[start..].find(&close_lower) {
            let end = start + end_rel + close_lower.len();
            let prev_non_ws = cur[..start]
                .chars()
                .next_back()
                .is_some_and(|c| !c.is_whitespace());
            let next_non_ws = cur[end..]
                .chars()
                .next()
                .is_some_and(|c| !c.is_whitespace());
            let replacement = if prev_non_ws && next_non_ws { " " } else { "" };
            cur.replace_range(start..end, replacement);
        } else {
            cur.truncate(start);
            break;
        }
    }
    cur
}

fn strip_system_reminders(raw: &str) -> String {
    let mut cur = raw.to_string();
    for tag in INJECTED_REMINDER_TAGS {
        cur = strip_tag_blocks(cur, tag);
    }
    let mut cleaned = String::with_capacity(cur.len());
    let mut newline_run = 0usize;
    for ch in cur.trim().chars() {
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
            continue;
        }

        if word.eq_ignore_ascii_case("bearer") {
            out.push_str(word);
            out.push_str(ws);
            redact_next_word = true;
            continue;
        }

        if let Some((key, val)) = word.split_once('=') {
            if !val.is_empty() && is_secret_key_name(key) {
                out.push_str(key);
                out.push_str("=[REDACTED]");
                out.push_str(ws);
                continue;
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

fn extract_text_from_content_val(val: &Value) -> String {
    if let Some(s) = val.as_str() {
        return strip_system_reminders(s);
    }
    if let Some(arr) = val.as_array() {
        let mut parts: Vec<String> = Vec::new();
        for item in arr {
            let kind = item.get("type").and_then(Value::as_str).unwrap_or("");
            if matches!(kind, "text" | "input_text" | "output_text") {
                if let Some(t) = item.get("text").and_then(Value::as_str) {
                    let cleaned = strip_system_reminders(t);
                    if !cleaned.is_empty() {
                        parts.push(cleaned);
                    }
                }
            }
        }
        return parts.join("\n\n");
    }
    String::new()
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

fn resolve_jsonl_session<F>(
    allowed_roots: &[PathBuf],
    max_depth: usize,
    external_id: &str,
    file_path_hint: Option<&str>,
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

    // Pass 2: exact parsed-identity lookup across remaining files (supports sessions
    // whose external_id comes from JSONL metadata rather than the filename).
    for (_, p) in &files {
        let Some(canon) = canonical_contained_file(allowed_roots, p, Some("jsonl")) else {
            continue;
        };
        if !checked.insert(canon.clone()) {
            continue;
        }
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
        body.push_str(&format!("- {speaker}: {}\n", m.text));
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
                    id: format!("codex-{idx}"),
                    role: role.to_string(),
                    text,
                    timestamp: v
                        .get("timestamp")
                        .and_then(Value::as_str)
                        .map(ToString::to_string),
                    model: None,
                });
            }
        }
    }
    if let Some(indexed) = index_titles.get(&session_id) {
        title = clean_title(&sanitize_external_text(indexed), 56);
    }
    if msg_count == 0 || title.is_empty() {
        return None;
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
            can_native_resume: true,
            native_resume_mode: NativeResumeMode::AcpThreadResume,
            resume_command: Some(format!("codex resume {session_id}")),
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
            |p, load_messages| parse_codex_file(&allowed_roots, p, &index, load_messages),
        )
    }

    fn native_resume_spec(&self, summary: &FederatedSessionSummary) -> Option<NativeResumeSpec> {
        Some(NativeResumeSpec {
            mode: NativeResumeMode::AcpThreadResume,
            command: format!("codex resume {}", summary.external_id),
            protocol: "codex-app-server:thread/resume".to_string(),
            bidirectional: true,
        })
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
            let stripped = extract_text_from_content_val(content_val);
            if is_boilerplate(&stripped) {
                continue;
            }
            let text = sanitize_external_text(&stripped);
            msg_count += 1;
            if kind == "user" && title.is_empty() {
                title = clean_title(&text, 56);
            }
            preview = clean_title(&text, 96);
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
                });
            }
        }
    }
    if msg_count == 0 || title.is_empty() {
        return None;
    }
    let space_name = cwd.as_deref().map(folder_basename);
    Some((
        FederatedSessionSummary {
            id: format!("ext:claude-code:{session_id}"),
            source: "claude-code".to_string(),
            icon_id: "ClaudeCode".to_string(),
            external_id: session_id,
            title,
            preview,
            project_dir: cwd,
            space_name,
            git_branch,
            updated_at: epoch_to_iso(mtime),
            updated_epoch: mtime,
            message_count: msg_count,
            file_path: canon_path.to_string_lossy().into_owned(),
            can_native_resume: false,
            native_resume_mode: NativeResumeMode::ForkOnly,
            resume_command: None,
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
                can_native_resume: false,
                can_fork: true,
                native_resume_mode: NativeResumeMode::ForkOnly,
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
            |p, load_messages| parse_claude_file(&allowed_roots, p, load_messages),
        )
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
                });
            }
        }
    }
    if title.is_empty() && !preview.is_empty() {
        title = clean_title(&preview, 56);
    }
    if msg_count == 0 || title.is_empty() {
        return None;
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
    let db_path = home.join(".workbuddy").join("workbuddy.db");
    let Some((conn, _tmp)) = external_import::open_sqlite_readonly(&db_path) else {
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
    if msg_count == 0 || title.is_empty() {
        return None;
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
        .unwrap_or_else(|| format!("Bot Thread {}", &thread_id[..thread_id.len().min(8)]));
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
    })
}

impl ExternalSessionProvider for OpenMausBotProvider {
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
        let db_path = home.join(".openmausbot").join("registry.db");
        let Some((conn, _tmp)) = external_import::open_sqlite_readonly(&db_path) else {
            return Vec::new();
        };
        let mtime = file_mtime_epoch(&db_path);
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
                openmausbot_summary_from_row(&db_path, mtime, thread_id, owner_kind, &record_str)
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
        let db_path = home.join(".openmausbot").join("registry.db");
        let canon_db = fs::canonicalize(&db_path).ok()?;
        let canon_root = fs::canonicalize(home.join(".openmausbot")).ok()?;
        if !canon_db.starts_with(&canon_root) || !canon_db.is_file() {
            return None;
        }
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
        let content_val = v.get("content").or_else(|| v.pointer("/message/content"))?;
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
            });
        }
    }
    if msg_count == 0 || title.is_empty() {
        return None;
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
            })
        })
        .collect();
    json!({
        "contract_version": "cuemesh.external-sessions.v1",
        "providers": providers,
    })
}

pub(crate) fn query_sessions_payload(
    source_filter: Option<&str>,
    query: Option<&str>,
    space_filter: Option<&str>,
    limit: usize,
) -> Value {
    let reg = ExternalProviderRegistry::default_registry();
    let Some(home) = user_home_dir() else {
        return json!({ "sessions": [], "counts": {}, "generated_at": now() });
    };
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
    let per_source = if selected_providers.len() == 1 {
        max_items
    } else {
        (max_items / 2).max(10)
    };

    let mut sessions = Vec::new();
    for p in selected_providers {
        if !p.is_available(&home) {
            continue;
        }
        sessions.extend(p.list_sessions(&home, per_source));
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
    sessions.truncate(max_items);

    let mut counts: HashMap<String, usize> = HashMap::new();
    for s in &sessions {
        *counts.entry(s.source.clone()).or_insert(0) += 1;
    }

    json!({
        "generated_at": now(),
        "sessions": sessions,
        "counts": counts,
    })
}

pub(crate) fn read_session_payload(
    source: &str,
    external_id: &str,
    file_path_hint: Option<&str>,
    mode: &str,
    max_chars: usize,
) -> Result<Value, String> {
    let reg = ExternalProviderRegistry::default_registry();
    let provider = reg
        .resolve(source)
        .ok_or_else(|| format!("unknown external session provider: {source}"))?;
    let home = user_home_dir().ok_or_else(|| "unable to resolve home directory".to_string())?;
    let (summary, mut messages) = provider
        .read_session(&home, external_id, file_path_hint)
        .ok_or_else(|| format!("external session {source}/{external_id} not found"))?;
    let resume_spec = provider.native_resume_spec(&summary);

    match mode {
        "digest" => {
            let digest = provider.build_digest(&summary, &messages, max_chars);
            Ok(json!({
                "mode": "digest",
                "session": summary,
                "digest": digest,
                "resume_spec": resume_spec,
            }))
        }
        "recent" => {
            if messages.len() > 20 {
                messages = messages.split_off(messages.len() - 20);
            }
            Ok(json!({
                "mode": "recent",
                "session": summary,
                "messages": messages,
                "resume_spec": resume_spec,
            }))
        }
        _ => {
            if messages.len() > 80 {
                messages = messages.split_off(messages.len() - 80);
            }
            Ok(json!({
                "mode": "full",
                "session": summary,
                "messages": messages,
                "resume_spec": resume_spec,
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
    pub file_path: Option<String>,
    #[serde(default)]
    pub agent_id: Option<String>,
    #[serde(default)]
    pub plan_only: bool,
}

fn require_owner_account(state: &AppState) -> Result<(), ServerError> {
    if state.account_id != accounts::DEFAULT_ACCOUNT_ID {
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

fn detect_agent_backend(agent: &cuemesh_manifest::AgentManifest) -> Option<String> {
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

fn resolve_executable_agent(
    directory: &Directory,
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
        return Ok((agent.id.clone(), actual_backend));
    }

    let executable: Vec<(String, String)> = directory
        .team()
        .agents
        .iter()
        .filter_map(|a| detect_agent_backend(a).map(|backend| (a.id.clone(), backend)))
        .collect();

    if let Some(wanted) = wanted_backend {
        return executable
            .into_iter()
            .find(|(_, backend)| backend == &wanted)
            .ok_or_else(|| {
                ServerError::InvalidRequest(format!(
                    "no executable chat agent configured for target_backend '{wanted}'"
                ))
            });
    }

    if let Some(matched) = executable
        .iter()
        .find(|(_, backend)| backend == canonical_source)
        .cloned()
    {
        return Ok(matched);
    }

    executable
        .into_iter()
        .next()
        .ok_or_else(|| ServerError::InvalidRequest("no executable chat agent configured".into()))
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
) -> Result<Json<Value>, ServerError> {
    require_owner_account(&state)?;
    let mode = q.mode.unwrap_or_else(|| "full".to_string());
    let max_chars = q.max_chars.unwrap_or(DEFAULT_DIGEST_MAX_CHARS);
    let payload = tokio::task::spawn_blocking(move || {
        read_session_payload(
            &source,
            &external_id,
            q.file_path.as_deref(),
            &mode,
            max_chars,
        )
    })
    .await
    .map_err(|e| ServerError::InvalidRequest(format!("external session join error: {e}")))?
    .map_err(ServerError::InvalidRequest)?;
    Ok(Json(payload))
}

pub(super) async fn digest_handler(
    accounts::ScopedState(state): accounts::ScopedState,
    AxumPath((source, external_id)): AxumPath<(String, String)>,
    Json(body): Json<DigestRequest>,
) -> Result<Json<Value>, ServerError> {
    require_owner_account(&state)?;
    let max_chars = body.max_chars.unwrap_or(DEFAULT_DIGEST_MAX_CHARS);
    let payload = tokio::task::spawn_blocking(move || {
        read_session_payload(
            &source,
            &external_id,
            body.file_path.as_deref(),
            "digest",
            max_chars,
        )
    })
    .await
    .map_err(|e| ServerError::InvalidRequest(format!("digest join error: {e}")))?
    .map_err(ServerError::InvalidRequest)?;
    Ok(Json(payload))
}

async fn continue_session_in_home(
    state: &AppState,
    headers: &HeaderMap,
    home: PathBuf,
    source: &str,
    external_id: &str,
    req: ContinueRequest,
) -> Result<(StatusCode, Json<Value>), ServerError> {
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
            ));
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

    // Resolve the executable agent and its real backend BEFORE computing the plan.
    let directory = custom_agents::directory(state).await?;
    let (agent_id, actual_backend) = resolve_executable_agent(
        &directory,
        &canonical_source,
        req.agent_id.as_deref(),
        req.target_backend.as_deref(),
    )?;

    let src_clone = canonical_source.clone();
    let ext_clone = external_id.to_string();
    let hint_clone = req.file_path.clone();
    let backend_clone = actual_backend.clone();
    let mode_clone = requested_mode.clone();

    let (summary, digest, plan) = tokio::task::spawn_blocking(move || {
        let reg = ExternalProviderRegistry::default_registry();
        let provider = reg
            .resolve(&src_clone)
            .ok_or_else(|| format!("unknown external provider: {src_clone}"))?;
        let (summary, messages) = provider
            .read_session(&home, &ext_clone, hint_clone.as_deref())
            .ok_or_else(|| format!("external session {src_clone}/{ext_clone} not found"))?;
        let digest = provider.build_digest(&summary, &messages, DEFAULT_DIGEST_MAX_CHARS);
        let plan =
            reg.resolve_continue_plan(&src_clone, &backend_clone, mode_clone.as_deref(), &summary);
        Ok::<_, String>((summary, digest, plan))
    })
    .await
    .map_err(|e| ServerError::InvalidRequest(format!("continue join error: {e}")))?
    .map_err(ServerError::InvalidRequest)?;

    if requested_mode.as_deref() == Some("resume") && plan.mode != ContinueMode::Resume {
        return Err(ServerError::InvalidRequest(plan.reason));
    }

    let context_payload = match plan.mode {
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
                "agent_id": agent_id,
                "session": summary,
                "digest": digest,
                "composed_prompt": composed_prompt,
                "run_context": context_payload,
            })),
        ));
    }

    let created_session = open_session_for_agent(state, &agent_id).await?;
    let forked_from_meta =
        (plan.mode == ContinueMode::Fork).then(|| context_payload["forked_from"].clone());
    let projected_session = apply_session_meta_patch(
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
    .await?;

    if plan.mode == ContinueMode::Resume && summary.source == "codex" {
        codex_app_server::save_external_thread_binding(
            state.store.as_ref(),
            &created_session.id,
            &summary.external_id,
        )
        .await?;
    }

    let task = conversations::enqueue_admitted_turn(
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
        },
        &cuemesh_persist::Admission::default(),
    )
    .await?;

    Ok((
        StatusCode::ACCEPTED,
        Json(json!({
            "executed": true,
            "planned_only": false,
            "plan": plan,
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
) -> Result<(StatusCode, Json<Value>), ServerError> {
    let home = user_home_dir()
        .ok_or_else(|| ServerError::InvalidRequest("unable to resolve home dir".into()))?;
    continue_session_in_home(&state, &headers, home, &source, &external_id, req).await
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
            native_resume_mode: if can_native_resume {
                NativeResumeMode::AcpThreadResume
            } else {
                NativeResumeMode::ForkOnly
            },
            resume_command: can_native_resume.then(|| "codex resume thr-1".into()),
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
            // Only Codex currently wires native resume execution (`thread/resume`).
            let expected_native = d.id == "codex";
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
        let codex_summary = sample_summary("codex", "Codex", true);

        // Same engine (Codex) -> bidirectional native resume
        let same = reg.resolve_continue_plan("codex", "codex", None, &codex_summary);
        assert_eq!(same.mode, ContinueMode::Resume);
        assert!(same.bidirectional);
        assert!(same.resume_spec.is_some());

        // Cross engine -> one-way fork
        let cross = reg.resolve_continue_plan("codex", "claude-code", None, &codex_summary);
        assert_eq!(cross.mode, ContinueMode::Fork);
        assert!(!cross.bidirectional);
        assert!(cross.resume_spec.is_none());

        // Providers without wired native resume execution must route to digest-backed fork
        for (source, icon) in [
            ("claude-code", "ClaudeCode"),
            ("codebuddy", "CodeBuddy"),
            ("workbuddy", "WorkBuddy"),
            ("dsh", "DeepSeek"),
            ("antigravity", "Antigravity"),
        ] {
            let summary = sample_summary(source, icon, false);
            let plan = reg.resolve_continue_plan(source, source, None, &summary);
            assert_eq!(
                plan.mode,
                ContinueMode::Fork,
                "{source} should use digest-backed fork until native resume is wired"
            );
            assert!(!plan.bidirectional);
            assert!(plan.resume_spec.is_none());
        }
    }

    #[test]
    fn digest_respects_budget_and_strips_mixed_content_system_reminders() {
        let cleaned = strip_system_reminders(
            "<system-reminder data-role=\"user-context\">secret</system-reminder>\nReal user question",
        );
        assert_eq!(cleaned, "Real user question");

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

        let summary = sample_summary("workbuddy", "WorkBuddy", false);
        let msgs = vec![
            FederatedMessage {
                id: "1".into(),
                role: "user".into(),
                text: "a".repeat(2000),
                timestamp: None,
                model: None,
            },
            FederatedMessage {
                id: "2".into(),
                role: "assistant".into(),
                text: "b".repeat(2000),
                timestamp: None,
                model: None,
            },
        ];
        let digest = default_build_digest(&summary, &msgs, 500);
        assert!(digest.prompt_context.chars().count() <= 501);
        assert!(digest.prompt_context.contains("repo"));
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
        assert!(codex
            .read_session(home, "escape-1", Some(outside_codex.to_str().unwrap()))
            .is_none());
        assert!(agy
            .read_session(home, "conv-a", Some(outside_agy.to_str().unwrap()))
            .is_none());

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
        assert!(codex
            .read_session(home, "thr-a", Some(codex_b.to_str().unwrap()))
            .is_none());
        assert!(agy
            .read_session(home, "conv-a", Some(agy_b.to_str().unwrap()))
            .is_none());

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
        assert!(!summary.can_native_resume);
        assert_eq!(summary.native_resume_mode, NativeResumeMode::ForkOnly);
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

    #[tokio::test]
    async fn continue_resolves_agent_backend_rejects_conflicts_and_executes_session_and_run() {
        use cuemesh_manifest::ManifestSet;
        use cuemesh_persist::SqliteStore;

        let tmp = tempfile::tempdir().expect("tempdir");
        let home = tmp.path().join("home");
        let codex_dir = home.join(".codex").join("sessions").join("2026");
        fs::create_dir_all(&codex_dir).unwrap();
        fs::write(
            codex_dir.join("rollout-thr-1.jsonl"),
            concat!(
                "{\"type\":\"session_meta\",\"payload\":{\"id\":\"thr-1\",\"cwd\":\"/repo\",\"git\":{\"branch\":\"main\"}}}\n",
                "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"user\",\"content\":\"Inspect UV layout\"}}\n",
                "{\"type\":\"response_item\",\"payload\":{\"type\":\"message\",\"role\":\"assistant\",\"content\":\"Checked UV shells\"}}\n"
            ),
        )
        .unwrap();

        // Case 1: Team has ONLY a Claude agent. Requesting continuation on a Codex session
        // without specifying agent_id/target_backend must plan a Fork (with digest), NOT Codex resume,
        // AND must create the CueMesh session + enqueue a queued run.
        let claude_only_dir = tmp.path().join("manifests-claude-only");
        fs::create_dir_all(&claude_only_dir).unwrap();
        fs::write(
            claude_only_dir.join("cuemesh.json"),
            serde_json::to_string(&json!({
                "apiVersion": "cuemesh.dev/v1",
                "kind": "Team",
                "metadata": {"name": "claude-only"},
                "agents": [{
                    "id": "claude-dev",
                    "type": "generic",
                    "entrypoints": {"acp": {"protocol": "claude-cli", "command": ["echo"]}}
                }]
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

        // Omitting agent_id & target_backend picks claude-dev, plans Fork, creates session + run.
        let (status, Json(fork_resp)) = continue_session_in_home(
            &state_claude_only,
            &HeaderMap::new(),
            home.clone(),
            "codex",
            "thr-1",
            ContinueRequest {
                prompt: "Continue UV fix".into(),
                target_backend: None,
                mode: None,
                file_path: None,
                agent_id: None,
                plan_only: false,
            },
        )
        .await
        .expect("fork continuation");
        assert_eq!(status, StatusCode::ACCEPTED);
        assert_eq!(fork_resp["executed"], true);
        assert_eq!(fork_resp["agent_id"], "claude-dev");
        assert_eq!(fork_resp["plan"]["mode"], "fork");
        assert_eq!(fork_resp["plan"]["bidirectional"], false);
        assert!(fork_resp["composed_prompt"]
            .as_str()
            .unwrap()
            .contains("Inspect UV layout"));
        let created_sid = fork_resp["cuemesh_session"]["id"].as_str().unwrap();
        let run_id = fork_resp["run"]["id"].as_str().unwrap();
        assert_eq!(
            fork_resp["cuemesh_session"]["forked_from"]["external_id"],
            "thr-1"
        );
        assert!(store1.get_session(created_sid).await.unwrap().is_some());
        assert_eq!(
            store1.get_task(run_id).await.unwrap().unwrap().status,
            "queued"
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

        // Case 2: Team has both Claude and Codex agents -> Codex session auto-picks Codex agent,
        // plans native Resume, persists the authorized external thread binding, and enqueues the run.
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
                        "entrypoints": {"acp": {"protocol": "claude-cli", "command": ["echo"]}}
                    },
                    {
                        "id": "codex-dev",
                        "type": "generic",
                        "entrypoints": {"acp": {"protocol": "codex-app-server", "command": ["echo"]}}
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
}
