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

use axum::extract::{Path as AxumPath, Query, State};
use axum::http::StatusCode;
use axum::Json;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::*;

const MAX_LIST_WHOLE_BYTES: u64 = 256 * 1024;
const MAX_DETAIL_WHOLE_BYTES: u64 = 3 * 1024 * 1024;
const LIST_HEAD_BYTES: usize = 192 * 1024;
const LIST_TAIL_BYTES: u64 = 64 * 1024;
const DETAIL_HEAD_BYTES: usize = 96 * 1024;
const DETAIL_TAIL_BYTES: u64 = 3 * 1024 * 1024;
const DEFAULT_DIGEST_MAX_CHARS: usize = 4200;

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
        .replace('\r', " ")
        .replace('\n', " ")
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

fn strip_system_reminders(raw: &str) -> String {
    let mut cur = raw.to_string();
    loop {
        let Some(start) = cur.find("<system-reminder") else {
            break;
        };
        if let Some(end_rel) = cur[start..].find("</system-reminder>") {
            let end = start + end_rel + "</system-reminder>".len();
            cur.replace_range(start..end, "");
        } else {
            cur.truncate(start);
            break;
        }
    }
    cur.trim().to_string()
}

fn extract_user_request_block(content: &str) -> String {
    if let Some(start) = content.find("<USER_REQUEST>") {
        let after = &content[start + "<USER_REQUEST>".len()..];
        if let Some(end) = after.find("</USER_REQUEST>") {
            return after[..end].trim().to_string();
        }
        return after.trim().to_string();
    }
    strip_system_reminders(content)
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

fn read_bounded_jsonl(path: &Path, load_messages: bool) -> Option<String> {
    let meta = fs::metadata(path).ok()?;
    let size = meta.len();
    let max_whole = if load_messages {
        MAX_DETAIL_WHOLE_BYTES
    } else {
        MAX_LIST_WHOLE_BYTES
    };
    if size <= max_whole {
        return fs::read_to_string(path).ok();
    }
    let head_len = if load_messages {
        DETAIL_HEAD_BYTES
    } else {
        LIST_HEAD_BYTES
    };
    let tail_len = if load_messages {
        DETAIL_TAIL_BYTES
    } else {
        LIST_TAIL_BYTES
    };
    let mut file = File::open(path).ok()?;
    let mut head_buf = vec![0u8; head_len.min(size as usize)];
    let h_read = file.read(&mut head_buf).ok()?;
    head_buf.truncate(h_read);
    let mut head_str = String::from_utf8_lossy(&head_buf).into_owned();
    if let Some(last_nl) = head_str.rfind('\n') {
        head_str.truncate(last_nl);
    }

    let tail_offset = size.saturating_sub(tail_len);
    file.seek(SeekFrom::Start(tail_offset)).ok()?;
    let mut tail_buf = Vec::with_capacity((size - tail_offset) as usize);
    file.read_to_end(&mut tail_buf).ok()?;
    let mut tail_str = String::from_utf8_lossy(&tail_buf).into_owned();
    if let Some(first_nl) = tail_str.find('\n') {
        tail_str = tail_str[first_nl + 1..].to_string();
    }
    Some(format!("{head_str}\n{tail_str}"))
}

fn collect_recent_jsonl(root: &Path, max_depth: usize, out: &mut Vec<(u64, PathBuf)>) {
    if max_depth == 0 || !root.is_dir() {
        return;
    }
    let Ok(entries) = fs::read_dir(root) else {
        return;
    };
    for entry in entries.flatten() {
        let p = entry.path();
        if p.is_dir() {
            collect_recent_jsonl(&p, max_depth - 1, out);
        } else if p.extension().and_then(|e| e.to_str()) == Some("jsonl") {
            let mtime = file_mtime_epoch(&p);
            out.push((mtime, p));
        }
    }
}

pub fn default_build_digest(
    summary: &FederatedSessionSummary,
    messages: &[FederatedMessage],
    max_chars: usize,
) -> SessionDigest {
    let budget = max_chars.clamp(400, 12_000);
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
            text: clean_title(&m.text, 360),
            timestamp: m.timestamp.clone(),
            model: m.model.clone(),
        })
        .collect();

    let mut header = format!(
        "[外部会话上下文 · 来源: {} | 标题: {}",
        summary.source, summary.title
    );
    if let Some(space) = &summary.space_name {
        header.push_str(&format!(" | 空间: {space}"));
    }
    if let Some(branch) = &summary.git_branch {
        header.push_str(&format!(" ({branch})"));
    }
    header.push_str("]\n");
    if let Some(dir) = &summary.project_dir {
        header.push_str(&format!("项目路径: {dir}\n"));
    }

    let mut body = String::new();
    for m in &recent_turns {
        let speaker = if m.role == "user" { "用户" } else { "助手" };
        body.push_str(&format!("- {speaker}: {}\n", m.text));
    }

    let mut prompt_context = format!("{header}{body}");
    if prompt_context.chars().count() > budget {
        prompt_context = prompt_context.chars().take(budget).collect();
        prompt_context.push('…');
    }
    let estimated_tokens = (prompt_context.chars().count() / 2).max(1);
    let short_summary = if !summary.preview.is_empty() {
        summary.preview.clone()
    } else {
        summary.title.clone()
    };

    SessionDigest {
        source: summary.source.clone(),
        icon_id: summary.icon_id.clone(),
        external_id: summary.external_id.clone(),
        title: summary.title.clone(),
        space_name: summary.space_name.clone(),
        project_dir: summary.project_dir.clone(),
        git_branch: summary.git_branch.clone(),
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
    if let Ok(raw) = fs::read_to_string(idx_path) {
        for line in raw.lines() {
            if let Ok(v) = serde_json::from_str::<Value>(line) {
                if let (Some(id), Some(name)) = (
                    v.get("id").and_then(Value::as_str),
                    v.get("thread_name").and_then(Value::as_str),
                ) {
                    if !name.trim().is_empty() {
                        map.insert(id.to_string(), name.trim().to_string());
                    }
                }
            }
        }
    }
    map
}

fn parse_codex_file(
    path: &Path,
    index_titles: &HashMap<String, String>,
    load_messages: bool,
) -> Option<(FederatedSessionSummary, Vec<FederatedMessage>)> {
    let raw = read_bounded_jsonl(path, load_messages)?;
    let mtime = file_mtime_epoch(path);
    let mut session_id = path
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
            {
                session_id = sid.to_string();
            }
            if cwd.is_none() {
                cwd = v
                    .pointer("/payload/cwd")
                    .and_then(Value::as_str)
                    .map(ToString::to_string);
            }
            if git_branch.is_none() {
                git_branch = v
                    .pointer("/payload/git/branch")
                    .and_then(Value::as_str)
                    .map(ToString::to_string);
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
            let text = extract_text_from_content_val(content_val);
            if is_boilerplate(&text) {
                continue;
            }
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
        title = clean_title(indexed, 56);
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
            file_path: path.to_string_lossy().into_owned(),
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
        let index = load_codex_index(&root);
        let mut files = Vec::new();
        collect_recent_jsonl(&root.join("sessions"), 4, &mut files);
        files.sort_by(|a, b| b.0.cmp(&a.0));
        let mut out = Vec::new();
        for (_, p) in files.into_iter().take(limit.saturating_mul(2)) {
            if let Some((s, _)) = parse_codex_file(&p, &index, false) {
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
        let index = load_codex_index(&root);
        if let Some(hint) = file_path_hint {
            let p = PathBuf::from(hint);
            if p.is_file() {
                return parse_codex_file(&p, &index, true);
            }
        }
        let mut files = Vec::new();
        collect_recent_jsonl(&root.join("sessions"), 4, &mut files);
        files.sort_by(|a, b| b.0.cmp(&a.0));
        for (_, p) in files {
            if p.to_string_lossy().contains(external_id) {
                return parse_codex_file(&p, &index, true);
            }
        }
        None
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
    path: &Path,
    load_messages: bool,
) -> Option<(FederatedSessionSummary, Vec<FederatedMessage>)> {
    let raw = read_bounded_jsonl(path, load_messages)?;
    let mtime = file_mtime_epoch(path);
    let mut session_id = path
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
        if let Some(sid) = v.get("sessionId").and_then(Value::as_str) {
            if !sid.is_empty() {
                session_id = sid.to_string();
            }
        }
        if cwd.is_none() {
            cwd = v
                .get("cwd")
                .or_else(|| v.pointer("/attachment/snapshot/workingDirectory"))
                .and_then(Value::as_str)
                .map(ToString::to_string);
        }
        if git_branch.is_none() {
            git_branch = v
                .get("gitBranch")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string);
        }
        let kind = v.get("type").and_then(Value::as_str).unwrap_or("");
        if kind == "user" || kind == "assistant" {
            let Some(content_val) = v.pointer("/message/content") else {
                continue;
            };
            let text = extract_text_from_content_val(content_val);
            if is_boilerplate(&text) {
                continue;
            }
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
            external_id: session_id.clone(),
            title,
            preview,
            project_dir: cwd,
            space_name,
            git_branch,
            updated_at: epoch_to_iso(mtime),
            updated_epoch: mtime,
            message_count: msg_count,
            file_path: path.to_string_lossy().into_owned(),
            can_native_resume: true,
            native_resume_mode: NativeResumeMode::CliResume,
            resume_command: Some(format!("claude --resume {session_id}")),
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
        let mut files = Vec::new();
        collect_recent_jsonl(&home.join(".claude").join("projects"), 3, &mut files);
        files.sort_by(|a, b| b.0.cmp(&a.0));
        let mut out = Vec::new();
        for (_, p) in files.into_iter().take(limit.saturating_mul(2)) {
            if let Some((s, _)) = parse_claude_file(&p, false) {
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
        if let Some(hint) = file_path_hint {
            let p = PathBuf::from(hint);
            if p.is_file() {
                return parse_claude_file(&p, true);
            }
        }
        let mut files = Vec::new();
        collect_recent_jsonl(&home.join(".claude").join("projects"), 3, &mut files);
        for (_, p) in files {
            if p.to_string_lossy().contains(external_id) {
                return parse_claude_file(&p, true);
            }
        }
        None
    }

    fn native_resume_spec(&self, summary: &FederatedSessionSummary) -> Option<NativeResumeSpec> {
        Some(NativeResumeSpec {
            mode: NativeResumeMode::CliResume,
            command: format!("claude --resume {}", summary.external_id),
            protocol: "claude-cli:resume".to_string(),
            bidirectional: true,
        })
    }
}

// ---------------------------------------------------------------------------
// 3. Antigravity Provider (`~/.gemini/antigravity/brain`)
// ---------------------------------------------------------------------------

struct AntigravityProvider;

fn parse_antigravity_file(
    path: &Path,
    conv_id: &str,
    load_messages: bool,
) -> Option<(FederatedSessionSummary, Vec<FederatedMessage>)> {
    let raw = read_bounded_jsonl(path, load_messages)?;
    let mtime = file_mtime_epoch(path);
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
            let cleaned = extract_user_request_block(content);
            if is_boilerplate(&cleaned) {
                continue;
            }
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
            let reply = content.trim();
            if reply.is_empty() {
                continue;
            }
            msg_count += 1;
            preview = clean_title(reply, 96);
            if load_messages {
                messages.push(FederatedMessage {
                    id: format!("agy-{idx}"),
                    role: "assistant".to_string(),
                    text: reply.to_string(),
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
            file_path: path.to_string_lossy().into_owned(),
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
        let Ok(entries) = fs::read_dir(&root) else {
            return Vec::new();
        };
        let mut files: Vec<(u64, String, PathBuf)> = Vec::new();
        for entry in entries.flatten() {
            let p = entry.path();
            if p.is_dir() {
                let transcript = p
                    .join(".system_generated")
                    .join("logs")
                    .join("transcript.jsonl");
                if transcript.is_file() {
                    let id = entry.file_name().to_string_lossy().into_owned();
                    files.push((file_mtime_epoch(&transcript), id, transcript));
                }
            }
        }
        files.sort_by(|a, b| b.0.cmp(&a.0));
        let mut out = Vec::new();
        for (_, id, p) in files.into_iter().take(limit.saturating_mul(2)) {
            if let Some((s, _)) = parse_antigravity_file(&p, &id, false) {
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
        let p = file_path_hint
            .map(PathBuf::from)
            .filter(|x| x.is_file())
            .unwrap_or_else(|| {
                home.join(".gemini")
                    .join("antigravity")
                    .join("brain")
                    .join(external_id)
                    .join(".system_generated")
                    .join("logs")
                    .join("transcript.jsonl")
            });
        parse_antigravity_file(&p, external_id, true)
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
            map.insert(r.0, (title, r.2.filter(|c| !c.trim().is_empty())));
        }
    }
    map
}

fn parse_buddy_jsonl(
    path: &Path,
    source: &str,
    icon_id: &str,
    title_index: Option<&HashMap<String, (String, Option<String>)>>,
    load_messages: bool,
) -> Option<(FederatedSessionSummary, Vec<FederatedMessage>)> {
    let raw = read_bounded_jsonl(path, load_messages)?;
    let mtime = file_mtime_epoch(path);
    let mut session_id = path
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
            if let Some(sid) = v.get("sessionId").and_then(Value::as_str) {
                if !sid.is_empty() {
                    session_id = sid.to_string();
                }
            }
        } else if kind == "file-history-snapshot" && cwd.is_none() {
            cwd = v
                .get("cwd")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string);
        } else if kind == "message" {
            let role = v.get("role").and_then(Value::as_str).unwrap_or("");
            if role != "user" && role != "assistant" {
                continue;
            }
            let Some(content_val) = v.get("content") else {
                continue;
            };
            let text = extract_text_from_content_val(content_val);
            if is_boilerplate(&text) {
                continue;
            }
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
            title = clean_title(db_title, 56);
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
            external_id: session_id.clone(),
            title,
            preview,
            project_dir: cwd,
            space_name,
            git_branch: None,
            updated_at: epoch_to_iso(mtime),
            updated_epoch: mtime,
            message_count: msg_count,
            file_path: path.to_string_lossy().into_owned(),
            can_native_resume: true,
            native_resume_mode: NativeResumeMode::CliResume,
            resume_command: Some(format!("codebuddy --resume {session_id}")),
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
                can_native_resume: true,
                can_fork: true,
                native_resume_mode: NativeResumeMode::CliResume,
            },
        }
    }

    fn list_sessions(&self, home: &Path, limit: usize) -> Vec<FederatedSessionSummary> {
        let mut files = Vec::new();
        collect_recent_jsonl(&home.join(".codebuddy").join("projects"), 3, &mut files);
        files.sort_by(|a, b| b.0.cmp(&a.0));
        let mut out = Vec::new();
        for (_, p) in files.into_iter().take(limit.saturating_mul(3)) {
            if let Some((s, _)) = parse_buddy_jsonl(&p, "codebuddy", "CodeBuddy", None, false) {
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
        if let Some(hint) = file_path_hint {
            let p = PathBuf::from(hint);
            if p.is_file() {
                return parse_buddy_jsonl(&p, "codebuddy", "CodeBuddy", None, true);
            }
        }
        let mut files = Vec::new();
        collect_recent_jsonl(&home.join(".codebuddy").join("projects"), 3, &mut files);
        for (_, p) in files {
            if p.to_string_lossy().contains(external_id) {
                return parse_buddy_jsonl(&p, "codebuddy", "CodeBuddy", None, true);
            }
        }
        None
    }

    fn native_resume_spec(&self, summary: &FederatedSessionSummary) -> Option<NativeResumeSpec> {
        Some(NativeResumeSpec {
            mode: NativeResumeMode::CliResume,
            command: format!("codebuddy --resume {}", summary.external_id),
            protocol: "codebuddy-cli:resume".to_string(),
            bidirectional: true,
        })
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
                can_native_resume: true,
                can_fork: true,
                native_resume_mode: NativeResumeMode::CliResume,
            },
        }
    }

    fn list_sessions(&self, home: &Path, limit: usize) -> Vec<FederatedSessionSummary> {
        let index = load_workbuddy_db_titles(home);
        let mut files = Vec::new();
        collect_recent_jsonl(&home.join(".workbuddy").join("projects"), 3, &mut files);
        files.sort_by(|a, b| b.0.cmp(&a.0));
        let mut out = Vec::new();
        for (_, p) in files.into_iter().take(limit.saturating_mul(3)) {
            if let Some((s, _)) =
                parse_buddy_jsonl(&p, "workbuddy", "WorkBuddy", Some(&index), false)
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
        let index = load_workbuddy_db_titles(home);
        if let Some(hint) = file_path_hint {
            let p = PathBuf::from(hint);
            if p.is_file() {
                return parse_buddy_jsonl(&p, "workbuddy", "WorkBuddy", Some(&index), true);
            }
        }
        let mut files = Vec::new();
        collect_recent_jsonl(&home.join(".workbuddy").join("projects"), 3, &mut files);
        for (_, p) in files {
            if p.to_string_lossy().contains(external_id) {
                return parse_buddy_jsonl(&p, "workbuddy", "WorkBuddy", Some(&index), true);
            }
        }
        None
    }

    fn native_resume_spec(&self, summary: &FederatedSessionSummary) -> Option<NativeResumeSpec> {
        Some(NativeResumeSpec {
            mode: NativeResumeMode::CliResume,
            command: format!("codebuddy --resume {}", summary.external_id),
            protocol: "workbuddy-cli:resume".to_string(),
            bidirectional: true,
        })
    }
}

// ---------------------------------------------------------------------------
// 6. OpenMausBot Provider (`~/.openmausbot/registry.db`)
// ---------------------------------------------------------------------------

struct OpenMausBotProvider;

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
            let Ok(v) = serde_json::from_str::<Value>(&record_str) else {
                continue;
            };
            let title = v
                .get("title")
                .and_then(Value::as_str)
                .map(|s| clean_title(s, 56))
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
            out.push(FederatedSessionSummary {
                id: format!("ext:openmausbot:{thread_id}"),
                source: "openmausbot".to_string(),
                icon_id: "OpenClaw".to_string(),
                external_id: thread_id,
                title: title.clone(),
                preview: owner_kind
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
            });
        }
        out
    }

    fn read_session(
        &self,
        home: &Path,
        external_id: &str,
        _file_path_hint: Option<&str>,
    ) -> Option<(FederatedSessionSummary, Vec<FederatedMessage>)> {
        let sessions = self.list_sessions(home, 80);
        let summary = sessions
            .into_iter()
            .find(|s| s.external_id == external_id)?;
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

fn parse_generic_jsonl(
    path: &Path,
    source: &str,
    icon_id: &str,
    can_native_resume: bool,
    resume_mode: NativeResumeMode,
    resume_prefix: Option<&str>,
    load_messages: bool,
) -> Option<(FederatedSessionSummary, Vec<FederatedMessage>)> {
    let raw = read_bounded_jsonl(path, load_messages)?;
    let mtime = file_mtime_epoch(path);
    let session_id = path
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
        let text = extract_text_from_content_val(content_val);
        if is_boilerplate(&text) {
            continue;
        }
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
            file_path: path.to_string_lossy().into_owned(),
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
        let mut files = Vec::new();
        collect_recent_jsonl(&home.join(".grokbot"), 3, &mut files);
        collect_recent_jsonl(&home.join(".grok"), 3, &mut files);
        files.sort_by(|a, b| b.0.cmp(&a.0));
        let mut out = Vec::new();
        for (_, p) in files.into_iter().take(limit.saturating_mul(2)) {
            if let Some((s, _)) = parse_generic_jsonl(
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
        if let Some(hint) = file_path_hint {
            let p = PathBuf::from(hint);
            if p.is_file() {
                return parse_generic_jsonl(
                    &p,
                    "grok-bot",
                    "GrokBot",
                    false,
                    NativeResumeMode::ForkOnly,
                    None,
                    true,
                );
            }
        }
        let mut files = Vec::new();
        collect_recent_jsonl(&home.join(".grokbot"), 3, &mut files);
        collect_recent_jsonl(&home.join(".grok"), 3, &mut files);
        for (_, p) in files {
            if p.to_string_lossy().contains(external_id) {
                return parse_generic_jsonl(
                    &p,
                    "grok-bot",
                    "GrokBot",
                    false,
                    NativeResumeMode::ForkOnly,
                    None,
                    true,
                );
            }
        }
        None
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
                can_native_resume: true,
                can_fork: true,
                native_resume_mode: NativeResumeMode::CliResume,
            },
        }
    }

    fn list_sessions(&self, home: &Path, limit: usize) -> Vec<FederatedSessionSummary> {
        let mut files = Vec::new();
        collect_recent_jsonl(&home.join(".dsh").join("sessions"), 4, &mut files);
        files.sort_by(|a, b| b.0.cmp(&a.0));
        let mut out = Vec::new();
        for (_, p) in files.into_iter().take(limit.saturating_mul(2)) {
            if let Some((s, _)) = parse_generic_jsonl(
                &p,
                "dsh",
                "DeepSeek",
                true,
                NativeResumeMode::CliResume,
                Some("dsh --resume"),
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
        if let Some(hint) = file_path_hint {
            let p = PathBuf::from(hint);
            if p.is_file() {
                return parse_generic_jsonl(
                    &p,
                    "dsh",
                    "DeepSeek",
                    true,
                    NativeResumeMode::CliResume,
                    Some("dsh --resume"),
                    true,
                );
            }
        }
        let mut files = Vec::new();
        collect_recent_jsonl(&home.join(".dsh").join("sessions"), 4, &mut files);
        for (_, p) in files {
            if p.to_string_lossy().contains(external_id) {
                return parse_generic_jsonl(
                    &p,
                    "dsh",
                    "DeepSeek",
                    true,
                    NativeResumeMode::CliResume,
                    Some("dsh --resume"),
                    true,
                );
            }
        }
        None
    }

    fn native_resume_spec(&self, summary: &FederatedSessionSummary) -> Option<NativeResumeSpec> {
        Some(NativeResumeSpec {
            mode: NativeResumeMode::CliResume,
            command: format!("dsh --resume {}", summary.external_id),
            protocol: "dsh-cli:resume".to_string(),
            bidirectional: true,
        })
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

    sessions.sort_by(|a, b| b.updated_epoch.cmp(&a.updated_epoch));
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
}

pub(super) async fn providers_handler() -> Json<Value> {
    let payload = tokio::task::spawn_blocking(list_providers_payload)
        .await
        .unwrap_or_else(|_| json!({ "providers": [] }));
    Json(payload)
}

pub(super) async fn list_handler(Query(q): Query<ListSessionsQuery>) -> Json<Value> {
    let payload = tokio::task::spawn_blocking(move || {
        query_sessions_payload(
            q.source.as_deref(),
            q.q.as_deref(),
            q.space.as_deref(),
            q.limit.unwrap_or(32),
        )
    })
    .await
    .unwrap_or_else(|_| json!({ "sessions": [], "counts": {} }));
    Json(payload)
}

pub(super) async fn read_handler(
    AxumPath((source, external_id)): AxumPath<(String, String)>,
    Query(q): Query<ReadSessionQuery>,
) -> Result<Json<Value>, ServerError> {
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
    AxumPath((source, external_id)): AxumPath<(String, String)>,
    Json(body): Json<DigestRequest>,
) -> Result<Json<Value>, ServerError> {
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

pub(super) async fn continue_handler(
    State(state): State<AppState>,
    AxumPath((source, external_id)): AxumPath<(String, String)>,
    Json(req): Json<ContinueRequest>,
) -> Result<(StatusCode, Json<Value>), ServerError> {
    if req.prompt.trim().is_empty() {
        return Err(ServerError::InvalidRequest(
            "prompt must not be empty".into(),
        ));
    }
    let src_clone = source.clone();
    let ext_clone = external_id.clone();
    let hint_clone = req.file_path.clone();
    let target_backend = req.target_backend.clone().unwrap_or_else(|| source.clone());
    let requested_mode = req.mode.clone();

    let (summary, digest, plan) = tokio::task::spawn_blocking(move || {
        let reg = ExternalProviderRegistry::default_registry();
        let provider = reg
            .resolve(&src_clone)
            .ok_or_else(|| format!("unknown external provider: {src_clone}"))?;
        let home = user_home_dir().ok_or_else(|| "unable to resolve home dir".to_string())?;
        let (summary, messages) = provider
            .read_session(&home, &ext_clone, hint_clone.as_deref())
            .ok_or_else(|| format!("external session {src_clone}/{ext_clone} not found"))?;
        let digest = provider.build_digest(&summary, &messages, DEFAULT_DIGEST_MAX_CHARS);
        let plan = reg.resolve_continue_plan(
            &src_clone,
            &target_backend,
            requested_mode.as_deref(),
            &summary,
        );
        Ok::<_, String>((summary, digest, plan))
    })
    .await
    .map_err(|e| ServerError::InvalidRequest(format!("continue join error: {e}")))?
    .map_err(ServerError::InvalidRequest)?;

    let agent_id = req
        .agent_id
        .filter(|s| !s.trim().is_empty())
        .or_else(|| state.directory.team().agents.first().map(|a| a.id.clone()))
        .unwrap_or_else(|| "default".to_string());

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

    Ok((
        StatusCode::OK,
        Json(json!({
            "plan": plan,
            "agent_id": agent_id,
            "session": summary,
            "digest": digest,
            "composed_prompt": composed_prompt,
            "run_context": context_payload,
        })),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registry_contract_enforces_unique_ids_icons_and_safe_empty_home() {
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
        let codex_summary = FederatedSessionSummary {
            id: "ext:codex:thr-1".into(),
            source: "codex".into(),
            icon_id: "Codex".into(),
            external_id: "thr-1".into(),
            title: "Test Codex".into(),
            preview: "preview".into(),
            project_dir: Some("/repo".into()),
            space_name: Some("repo".into()),
            git_branch: Some("main".into()),
            updated_at: "2026-12-16T00:00:00Z".into(),
            updated_epoch: 1797379200,
            message_count: 4,
            file_path: "/tmp/codex.jsonl".into(),
            can_native_resume: true,
            native_resume_mode: NativeResumeMode::AcpThreadResume,
            resume_command: Some("codex resume thr-1".into()),
        };

        // Same engine -> bidirectional native resume
        let same = reg.resolve_continue_plan("codex", "codex", None, &codex_summary);
        assert_eq!(same.mode, ContinueMode::Resume);
        assert!(same.bidirectional);
        assert!(same.resume_spec.is_some());

        // Cross engine -> one-way fork
        let cross = reg.resolve_continue_plan("codex", "claude-code", None, &codex_summary);
        assert_eq!(cross.mode, ContinueMode::Fork);
        assert!(!cross.bidirectional);
        assert!(cross.resume_spec.is_none());

        // Read-only source (antigravity) -> always fork even with matching label
        let agy_summary = FederatedSessionSummary {
            source: "antigravity".into(),
            icon_id: "Antigravity".into(),
            can_native_resume: false,
            native_resume_mode: NativeResumeMode::ChildConversation,
            ..codex_summary.clone()
        };
        let agy_plan = reg.resolve_continue_plan("antigravity", "antigravity", None, &agy_summary);
        assert_eq!(agy_plan.mode, ContinueMode::Fork);
        assert!(!agy_plan.bidirectional);
    }

    #[test]
    fn digest_respects_budget_and_strips_system_reminders() {
        let cleaned = strip_system_reminders(
            "<system-reminder data-role=\"user-context\">secret</system-reminder>\nReal user question",
        );
        assert_eq!(cleaned, "Real user question");

        let summary = FederatedSessionSummary {
            id: "ext:workbuddy:wb-1".into(),
            source: "workbuddy".into(),
            icon_id: "WorkBuddy".into(),
            external_id: "wb-1".into(),
            title: "WorkBuddy Task".into(),
            preview: "Done".into(),
            project_dir: Some("F:/github/cuemesh".into()),
            space_name: Some("cuemesh".into()),
            git_branch: Some("main".into()),
            updated_at: "2026-12-16T00:00:00Z".into(),
            updated_epoch: 1797379200,
            message_count: 2,
            file_path: "/tmp/wb.jsonl".into(),
            can_native_resume: true,
            native_resume_mode: NativeResumeMode::CliResume,
            resume_command: Some("codebuddy --resume wb-1".into()),
        };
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
        assert!(digest.prompt_context.contains("cuemesh"));
    }
}
