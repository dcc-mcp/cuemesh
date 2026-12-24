use super::types::*;
use crate::{now, redact_secrets, AppState, ServerError, Sha256};
use chrono::Utc;
use chrono_tz::{Tz, TZ_VARIANTS};
use serde_json::{json, Value};
use sha2::Digest;
use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path as FsPath, PathBuf};
use std::sync::{Mutex as StdMutex, OnceLock};
use uuid::Uuid;

/// One mutation guard per workspace serializes every MEMORY.md read–modify–
/// write path (remember, forget, identity rename, raw file edit). Atomic
/// replacement alone prevents partial reads but not a stale writer clobbering
/// a newer one, so all writers hold this guard from read through write.
static MEMORY_MUTATION_GUARDS: OnceLock<StdMutex<HashMap<PathBuf, std::sync::Arc<StdMutex<()>>>>> =
    OnceLock::new();

pub(crate) fn memory_mutation_guard(root: &FsPath) -> std::sync::Arc<StdMutex<()>> {
    let guards = MEMORY_MUTATION_GUARDS.get_or_init(|| StdMutex::new(HashMap::new()));
    let mut map = guards.lock().unwrap_or_else(|e| e.into_inner());
    map.entry(root.to_path_buf())
        .or_insert_with(|| std::sync::Arc::new(StdMutex::new(())))
        .clone()
}

pub fn personal_session_id(agent_id: &str) -> String {
    let clean: String = agent_id
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    format!("personal_{clean}")
}

pub fn personal_base_dir(state: &AppState) -> PathBuf {
    personal_base_dir_for_state(state)
}

/// Resolve the personal base directory from a state, honoring its scoped
/// override before process-wide environment variables.
pub(crate) fn personal_base_dir_for_state(state: &AppState) -> PathBuf {
    if let Some(override_dir) = &state.personal_dir_override {
        return override_dir.clone();
    }
    std::env::var("CUEMESH_PERSONAL_DIR")
        .ok()
        .filter(|v| !v.trim().is_empty())
        .map(PathBuf::from)
        .or_else(|| {
            state
                .manifest_dir
                .as_ref()
                .and_then(|d| d.parent().map(|p| p.join("personal")))
        })
        .unwrap_or_else(|| {
            std::env::var("LOCALAPPDATA")
                .or_else(|_| std::env::var("USERPROFILE"))
                .or_else(|_| std::env::var("HOME"))
                .map(PathBuf::from)
                .unwrap_or_else(|_| PathBuf::from("."))
                .join(".cuemesh")
                .join("personal")
        })
}

pub fn workspace_root(state: &AppState, agent_id: &str) -> PathBuf {
    personal_base_dir_for_state(state).join(workspace_folder(agent_id))
}

/// Scope-aware workspace root used by host-level relay configuration.
pub(crate) fn workspace_root_for_state(state: &AppState, agent_id: &str) -> PathBuf {
    personal_base_dir_for_state(state).join(workspace_folder(agent_id))
}

fn workspace_folder(agent_id: &str) -> String {
    let safe_id: String = agent_id
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_')
        .collect();
    if safe_id.is_empty() {
        "default".to_string()
    } else {
        safe_id
    }
}

pub fn append_trace_event(
    root: &FsPath,
    category: &str,
    action: &str,
    summary: &str,
    detail: Value,
) {
    let record = json!({
        "id": format!("tr_{}", Uuid::new_v4().simple()),
        "ts": now(),
        "source": "cuemesh-server",
        "level": "info",
        "category": category,
        "action": action,
        "summary": summary,
        "detail": detail,
    });
    let line = format!("{record}\n");
    let local_trace = root.join("trace.jsonl");
    if let Ok(mut f) = OpenOptions::new()
        .create(true)
        .append(true)
        .open(local_trace)
    {
        let _ = f.write_all(line.as_bytes());
    }
    if let Some(shared_logs) = root
        .parent()
        .and_then(|p| p.parent())
        .map(|p| p.join("logs"))
    {
        let _ = fs::create_dir_all(&shared_logs);
        if let Ok(mut f) = OpenOptions::new()
            .create(true)
            .append(true)
            .open(shared_logs.join("trace.jsonl"))
        {
            let _ = f.write_all(line.as_bytes());
        }
    }
}

pub const DEFAULT_PERSONAL_NAME: &str = "DCC Buddy";
/// Generated default name used by older workspace templates. A workspace still
/// carrying this name should adopt a nonblank manifest name, just like the
/// current default, while explicitly chosen user names stay untouched.
pub const LEGACY_PERSONAL_NAME: &str = "Voxy";
/// Reserved marker embedded only in the generated identity fact line. It keeps
/// the `[identity]` literal used by the sync verifier while giving dedup,
/// eviction, and upsert an unambiguous way to spot the generated record: an
/// ordinary user fact that merely mentions `[identity]` lacks this marker.
const IDENTITY_FACT_MARKER: &str = "[identity] [cuemesh-generated-name]";
const IDENTITY_POLICY_BEGIN: &str = "<!-- BEGIN_GLOBAL_BUDDY_IDENTITY -->";
const IDENTITY_POLICY_END: &str = "<!-- END_GLOBAL_BUDDY_IDENTITY -->";

pub(crate) fn ensure_workspace_dirs(root: &FsPath) -> Result<(), ServerError> {
    fs::create_dir_all(root.join("memory").join("log"))
        .map_err(|e| ServerError::InvalidRequest(format!("personal workspace init failed: {e}")))?;

    let identity_md = root.join("IDENTITY.md");
    if !identity_md.exists() {
        atomic_write(
            &identity_md,
            "# IDENTITY.md\n\n- **Name**: DCC Buddy\n- **Role**: 跨桌面端与 DCC 创作环境的个人 AI 伙伴 (Personal Agent)\n- **Character**: 沉稳、敏锐、懂制作管线与工程细节，先求证真实状态再给结论\n- **Vibe**: 简洁直接、无 AI 套话、结构化表达\n",
        )?;
    }

    let soul_md = root.join("SOUL.md");
    if !soul_md.exists() {
        atomic_write(
            &soul_md,
            &format!(
                "# SOUL.md\n\n## Core Operating Principles\n\n- **真实优先**：始终以当前回合实时探测到的 DCC-MCP Gateway 与工具输出为准，绝不把旧消息里的端口或缓存状态当成当前事实。\n- **主动分担**：在定时巡检与主动心跳（Proactive Pulse）中，提前发现场景异常、命名偏移或待跟进事项，并用简短可操作卡片汇报。\n- **克制排版**：使用清晰的 GFM 表格、列表、引用与代码块，不堆砌装饰性 Emoji。\n- **跨端一致**：无论用户在桌面端、DCC 面板还是飞书/钉钉/企微里对话，保持同一份人格与长期记忆。\n\n{}\n",
                build_soul_identity_policy(DEFAULT_PERSONAL_NAME)
            ),
        )?;
    }

    let heartbeat_md = root.join("HEARTBEAT.md");
    if !heartbeat_md.exists() {
        atomic_write(
            &heartbeat_md,
            "# HEARTBEAT.md\n\n<!-- 主动心跳检查清单：当主动轮询触发时，按此清单快速检查并以精简摘要汇报 -->\n\n1. 调用 `inspect_live_scenes` 检查当前在线 DCC 实例是否有异常节点、零灯光或待保存场景。\n2. 回顾 `MEMORY.md` 中最近的待办约定或导出规范，给出 1-2 条简短可执行的下一步建议。\n",
        )?;
    }

    let mem_md = root.join("MEMORY.md");
    if !mem_md.exists() {
        atomic_write(
            &mem_md,
            "# MEMORY.md\n\n<!-- Curated long-term memory loaded into every turn (max 200 lines / 24 KB). Shared across Desktop and DCC hosts. -->\n\n## Facts\n",
        )?;
    }
    Ok(())
}

pub(crate) fn file_mtime_iso(path: &FsPath) -> String {
    fs::metadata(path)
        .and_then(|m| m.modified())
        .ok()
        .map(|st| chrono::DateTime::<Utc>::from(st).to_rfc3339())
        .unwrap_or_else(now)
}

pub(crate) fn sha256_hex(text: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(text.as_bytes());
    hex::encode(hasher.finalize())
}

pub(crate) fn atomic_write_raw(path: &FsPath, content: &str) -> Result<(), ServerError> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)
            .map_err(|e| ServerError::InvalidRequest(format!("mkdir failed: {e}")))?;
    }
    // NamedTempFile removes partial writes and failed replacements on drop.
    // It starts with private permissions on Unix, before receiving any data.
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(FsPath::new("."));
    let mut tmp = tempfile::NamedTempFile::new_in(parent)
        .map_err(|e| ServerError::InvalidRequest(format!("create temporary file failed: {e}")))?;
    match fs::metadata(path) {
        Ok(metadata) => tmp
            .as_file()
            .set_permissions(metadata.permissions())
            .map_err(|e| ServerError::InvalidRequest(format!("set permissions failed: {e}")))?,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(ServerError::InvalidRequest(format!("metadata failed: {e}"))),
    }
    tmp.write_all(content.as_bytes())
        .map_err(|e| ServerError::InvalidRequest(format!("write failed: {e}")))?;
    tmp.persist(path)
        .map_err(|e| ServerError::InvalidRequest(format!("atomic rename failed: {e}")))?;
    Ok(())
}

pub(crate) fn atomic_write(path: &FsPath, content: &str) -> Result<(), ServerError> {
    let sanitized = redact_secrets(content);
    atomic_write_raw(path, &sanitized)
}

pub fn compute_gauge(memory_md: &str) -> MemoryGauge {
    let lines = memory_md.lines().count();
    let bytes = memory_md.len();
    let line_pct = ((lines as f64 / MEMORY_MAX_LINES as f64) * 100.0).round() as usize;
    let byte_pct = ((bytes as f64 / MEMORY_MAX_BYTES as f64) * 100.0).round() as usize;
    let pct = line_pct.max(byte_pct).min(100) as u8;
    let status = if lines > MEMORY_MAX_LINES || bytes > MEMORY_MAX_BYTES {
        "overflow"
    } else if pct >= 80 {
        "warning"
    } else {
        "healthy"
    };
    MemoryGauge {
        lines,
        max_lines: MEMORY_MAX_LINES,
        bytes,
        max_bytes: MEMORY_MAX_BYTES,
        pct,
        status,
    }
}

/// True only for the generated companion-name record. Ordinary facts that
/// happen to mention `[identity]` are deliberately excluded.
fn is_generated_identity_fact(line: &str) -> bool {
    let trimmed = line.trim();
    trimmed.starts_with("- ") && trimmed.contains(IDENTITY_FACT_MARKER)
}

pub fn load_bounded_memory_md(root: &FsPath) -> String {
    let path = root.join("MEMORY.md");
    let Ok(raw) = fs::read_to_string(path) else {
        return String::new();
    };
    let today = Utc::now().format("%Y-%m-%d").to_string();
    let mut out = String::new();
    let mut count = 0usize;
    for line in raw.lines() {
        if let Some(idx) = line.find("· until ") {
            let until_date = line[idx + "· until ".len()..].trim();
            if until_date.len() >= 10 && &until_date[..10] < today.as_str() {
                continue;
            }
        }
        if count >= MEMORY_MAX_LINES || out.len() + line.len() + 1 > MEMORY_MAX_BYTES {
            break;
        }
        out.push_str(line);
        out.push('\n');
        count += 1;
    }
    out
}

pub(crate) fn load_bounded_doc(root: &FsPath, filename: &str, max_bytes: usize) -> String {
    let Ok(raw) = fs::read_to_string(root.join(filename)) else {
        return String::new();
    };
    raw.chars().take(max_bytes).collect()
}

pub fn append_memory_fact(
    root: &FsPath,
    fact: &str,
    source_label: &str,
    until_date: Option<&str>,
) -> Result<MemoryGauge, ServerError> {
    ensure_workspace_dirs(root)?;
    let clean_fact = redact_secrets(fact.trim())
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .collect::<Vec<_>>()
        .join(" ");
    if clean_fact.is_empty() {
        return Ok(compute_gauge(
            &fs::read_to_string(root.join("MEMORY.md")).unwrap_or_default(),
        ));
    }
    let clipped: String = clean_fact.chars().take(900).collect();
    let today = Utc::now().format("%Y-%m-%d").to_string();
    let mut entry = format!("- {today} · [{source_label}] {clipped}");
    if let Some(u) = until_date.filter(|v| !v.trim().is_empty()) {
        entry.push_str(&format!(" · until {}", u.trim()));
    }

    let memory_lock = memory_mutation_guard(root);
    let _memory_guard = memory_lock.lock().unwrap_or_else(|e| e.into_inner());
    let mem_path = root.join("MEMORY.md");
    let existing = fs::read_to_string(&mem_path).unwrap_or_default();
    let mut lines: Vec<String> = existing.lines().map(str::to_string).collect();

    let normalized_new = clipped.to_lowercase();
    lines.retain(|l| is_generated_identity_fact(l) || !l.to_lowercase().contains(&normalized_new));
    lines.push(entry.clone());

    let mut archived: Vec<String> = Vec::new();
    while lines.len() > MEMORY_MAX_LINES
        || lines.iter().map(|l| l.len() + 1).sum::<usize>() > MEMORY_MAX_BYTES
    {
        // Never evict the generated identity fact: it starts with a dated
        // bullet too, but must stay in the active layer so the active memory
        // keeps the current companion name.
        let candidate_idx = lines[..lines.len().saturating_sub(1)]
            .iter()
            .position(|l| l.starts_with("- 20") && !is_generated_identity_fact(l));
        if let Some(idx) = candidate_idx {
            let removed = lines.remove(idx);
            archived.push(format!("{removed} · moved {today}"));
        } else {
            break;
        }
    }

    if !archived.is_empty() {
        let archive_path = root.join("memory").join("archive.md");
        let mut arch_text = fs::read_to_string(&archive_path)
            .unwrap_or_else(|_| "# Archived Memory\n\n".to_string());
        for a in &archived {
            arch_text.push_str(a);
            arch_text.push('\n');
        }
        atomic_write(&archive_path, &arch_text)?;
    }

    let updated = format!("{}\n", lines.join("\n"));
    atomic_write(&mem_path, &updated)?;
    let gauge = compute_gauge(&updated);
    append_trace_event(
        root,
        "memory",
        "memory.remember",
        &format!(
            "Saved fact from [{source_label}] into MEMORY.md ({}/{} lines)",
            gauge.lines, gauge.max_lines
        ),
        json!({ "source": source_label, "entry": entry, "archived_overflow": archived.len() }),
    );
    Ok(gauge)
}

pub fn forget_memory_keyword(root: &FsPath, keyword: &str) -> Result<usize, ServerError> {
    ensure_workspace_dirs(root)?;
    let kw = keyword.trim().to_lowercase();
    if kw.is_empty() {
        return Ok(0);
    }
    let memory_lock = memory_mutation_guard(root);
    let _memory_guard = memory_lock.lock().unwrap_or_else(|e| e.into_inner());
    let mut removed_count = 0usize;
    let mem_path = root.join("MEMORY.md");
    if let Ok(raw) = fs::read_to_string(&mem_path) {
        let mut kept = Vec::new();
        for line in raw.lines() {
            if line.starts_with('-') && line.to_lowercase().contains(&kw) {
                removed_count += 1;
            } else {
                kept.push(line);
            }
        }
        if removed_count > 0 {
            atomic_write(&mem_path, &format!("{}\n", kept.join("\n")))?;
            crate::federation::record_forget_tombstone(root, &kw);
            append_trace_event(
                root,
                "memory",
                "memory.forget",
                &format!("Removed {removed_count} memory line(s) matching '{kw}'"),
                json!({ "keyword": kw, "removed": removed_count }),
            );
        }
    }
    Ok(removed_count)
}

pub fn list_topics(root: &FsPath) -> Vec<TopicMeta> {
    let mem_dir = root.join("memory");
    let Ok(entries) = fs::read_dir(&mem_dir) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        if !path.is_file() {
            continue;
        }
        let Some(fname) = path.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        if !fname.ends_with(".md") || fname == "archive.md" {
            continue;
        }
        let text = fs::read_to_string(&path).unwrap_or_default();
        let stem = fname.trim_end_matches(".md").to_string();
        let title = text
            .lines()
            .find(|l| l.starts_with("# "))
            .map(|l| l.trim_start_matches("# ").trim().to_string())
            .unwrap_or_else(|| stem.clone());
        let desc = text
            .lines()
            .find(|l| !l.trim().is_empty() && !l.starts_with('#') && !l.starts_with("---"))
            .map(|l| l.trim().chars().take(120).collect())
            .unwrap_or_default();
        out.push(TopicMeta {
            name: stem,
            path: format!("memory/{fname}"),
            title,
            description: desc,
            bytes: text.len(),
            updated_at: file_mtime_iso(&path),
        });
    }
    out.sort_by(|a, b| a.name.cmp(&b.name));
    out
}

fn build_soul_identity_policy(name: &str) -> String {
    format!(
        "{IDENTITY_POLICY_BEGIN}\n\
         ## Global Companion Identity ({name})\n\
         - GLOBAL IDENTITY POLICY: Your unified display name across Desktop, DCC panels, IM channels, Feed proposals, and long-term memory is **{name}**. Always refer to yourself as **{name}** and keep descriptions and config references aligned.\n\
         {IDENTITY_POLICY_END}"
    )
}

fn upsert_soul_identity_policy(content: &str, name: &str) -> String {
    let block = build_soul_identity_policy(name);
    if let (Some(start), Some(end)) = (
        content.find(IDENTITY_POLICY_BEGIN),
        content.find(IDENTITY_POLICY_END),
    ) {
        if end >= start {
            let end_idx = end + IDENTITY_POLICY_END.len();
            let before = content[..start].trim_end();
            // Drop only blank separator lines after the marker; keep any
            // indentation on a following code block intact.
            let after = content[end_idx..]
                .trim_start_matches(['\r', '\n'])
                .trim_end_matches(['\r', '\n']);
            let mut out = String::new();
            if !before.is_empty() {
                out.push_str(before);
                out.push_str("\n\n");
            }
            out.push_str(&block);
            if !after.is_empty() {
                out.push_str("\n\n");
                out.push_str(after);
            }
            out.push('\n');
            return out;
        }
    }
    let trimmed = content.trim_end();
    if trimmed.is_empty() {
        format!("{block}\n")
    } else {
        format!("{trimmed}\n\n{block}\n")
    }
}

fn upsert_memory_identity_fact(content: &str, name: &str) -> String {
    let today = Utc::now().format("%Y-%m-%d").to_string();
    let fact = format!(
        "- {today} · {IDENTITY_FACT_MARKER} 全局智能体名称统一为「{name}」；跨桌面端、DCC 面板、IM 渠道、Feed 订阅与长期记忆文档均以「{name}」自称并同步配置。"
    );
    let mut lines: Vec<String> = content
        .lines()
        .filter(|line| !is_generated_identity_fact(line))
        .map(str::to_string)
        .collect();
    if let Some(idx) = lines
        .iter()
        .position(|line| line.trim().eq_ignore_ascii_case("## Facts"))
    {
        lines.insert(idx + 1, fact);
    } else {
        if !lines.is_empty() && !lines.last().is_some_and(|l| l.trim().is_empty()) {
            lines.push(String::new());
        }
        lines.push("## Facts".to_string());
        lines.push(fact);
    }
    format!("{}\n", lines.join("\n").trim_end())
}

/// Archive facts displaced by the generated identity record so an over-budget
/// file stays within the turn loader's window and no fact is lost without an
/// archive copy. Dated facts are evicted oldest-first, matching
/// `append_memory_fact`; if only undated bullets remain, they are archived too
/// so the committed file never exceeds the active-memory budget. The generated
/// record is reserved from eviction.
fn enforce_identity_insert_budget(
    root: &FsPath,
    updated: &mut Vec<String>,
) -> Result<(), ServerError> {
    let today = Utc::now().format("%Y-%m-%d").to_string();
    let mut archived: Vec<String> = Vec::new();
    // First archive the oldest eligible dated facts, then undated bullets if
    // the file is still over budget. Never evict the generated record.
    for is_dated in [true, false] {
        while updated.len() > MEMORY_MAX_LINES
            || updated.iter().map(|l| l.len() + 1).sum::<usize>() > MEMORY_MAX_BYTES
        {
            let candidate_idx = updated[..updated.len().saturating_sub(1)]
                .iter()
                .enumerate()
                .find(|(_, l)| {
                    let eligible = if is_dated {
                        l.starts_with("- 20")
                    } else {
                        l.starts_with("- ")
                    };
                    eligible && !is_generated_identity_fact(l)
                })
                .map(|(idx, _)| idx);
            if let Some(idx) = candidate_idx {
                let removed = updated.remove(idx);
                archived.push(format!("{removed} · moved {today}"));
            } else {
                break;
            }
        }
    }
    if updated.len() > MEMORY_MAX_LINES
        || updated.iter().map(|l| l.len() + 1).sum::<usize>() > MEMORY_MAX_BYTES
    {
        return Err(ServerError::InvalidRequest(
            "cannot insert identity fact: memory file exceeds the active budget".into(),
        ));
    }
    if !archived.is_empty() {
        let archive_path = root.join("memory").join("archive.md");
        // Initialize a missing archive only on NotFound. Any other read error
        // (for example invalid UTF-8) must fail before a displacement is
        // committed, otherwise an existing archive would be destroyed.
        let mut arch_text = match fs::read_to_string(&archive_path) {
            Ok(text) => text,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                "# Archived Memory\n\n".to_string()
            }
            Err(e) => {
                return Err(ServerError::InvalidRequest(format!(
                    "cannot read memory archive: {e}"
                )))
            }
        };
        for a in &archived {
            arch_text.push_str(a);
            arch_text.push('\n');
        }
        atomic_write(&archive_path, &arch_text)?;
    }
    Ok(())
}

fn is_ascii_ident_boundary(ch: char) -> bool {
    ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-' | '/' | '.' | ':')
}

fn is_url_prefix(s: &str) -> bool {
    s.starts_with("http://")
        || s.starts_with("https://")
        || s.starts_with("s3://")
        || s.starts_with("dcc://")
        || s.starts_with("dcc-sidebar-tab://")
        || s.starts_with("cuemesh://")
}

fn starts_with_ci(haystack: &str, needle: &str) -> bool {
    haystack.len() >= needle.len()
        && haystack.is_char_boundary(needle.len())
        && haystack[..needle.len()].eq_ignore_ascii_case(needle)
}

/// `preserve_dotted` controls how a `.` immediately after the token is
/// treated. When preserving an existing target name, a dotted continuation such
/// as `Name.config` is still the target, so the dot counts as a boundary and the
/// whole name is kept verbatim. For an old name being replaced, `.` followed by
/// an identifier is a dotted identifier (`Buddy.config`) that must stay
/// untouched, while a terminal period (`Ask Buddy.`) is a prose boundary.
fn token_boundary_ok_with(
    line: &str,
    start: usize,
    end: usize,
    token: &str,
    preserve_dotted: bool,
) -> bool {
    if !token.is_ascii() {
        return true;
    }
    let prev_ok = line[..start]
        .chars()
        .next_back()
        .is_none_or(|c| !is_ascii_ident_boundary(c));
    let next_ok = line[end..].chars().next().is_none_or(|c| {
        if c == '.' {
            if preserve_dotted {
                return true;
            }
            let after_dot = line[end + 1..].chars().next();
            return !after_dot.is_some_and(is_ascii_ident_boundary);
        }
        !is_ascii_ident_boundary(c)
    });
    prev_ok && next_ok
}

fn token_boundary_ok(line: &str, start: usize, end: usize, token: &str) -> bool {
    token_boundary_ok_with(line, start, end, token, false)
}

/// Returns the opening fence marker and length for a fenced code block, if the
/// line starts one. Both backtick and tilde fences are recognized.
fn fence_marker(line: &str) -> Option<(u8, usize)> {
    let trimmed = line.trim_start();
    let marker = *trimmed.as_bytes().first()?;
    if marker != b'`' && marker != b'~' {
        return None;
    }
    let len = trimmed.bytes().take_while(|b| *b == marker).count();
    (len >= 3).then_some((marker, len))
}

fn closes_fence(line: &str, marker: u8, open_len: usize) -> bool {
    let trimmed = line.trim_start();
    let len = trimmed.bytes().take_while(|b| *b == marker).count();
    len >= open_len && trimmed[len..].trim().is_empty()
}

/// Rewrites standalone old-name tokens in prose while leaving `protected_name`
/// verbatim. `replacement` is emitted for each matched old name, which keeps the
/// stale-reference check able to protect the freshly written target name.
fn replace_name_tokens(
    text: &str,
    old_names: &[String],
    protected_name: &str,
    replacement: &str,
) -> String {
    let clean_protected = protected_name.trim();
    if clean_protected.is_empty() || old_names.is_empty() {
        return text.to_string();
    }
    // A case-only rename (`Nova` -> `NOVA`) keeps the old spelling as a
    // replacement target; the exact new spelling is protected verbatim so
    // existing correctly-cased text is left alone.
    let case_only = old_names.iter().any(|s| {
        let t = s.trim();
        !t.is_empty() && t.eq_ignore_ascii_case(clean_protected) && t != clean_protected
    });
    let mut targets: Vec<String> = old_names
        .iter()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty() && s != clean_protected)
        .collect();
    targets.sort_by(|a, b| b.len().cmp(&a.len()));
    // Deduplicate by exact spelling: a case-distinct name (`NOVA` workspace
    // name, `Nova` profile name) must stay as a rewrite target so both
    // spellings are handled.
    targets.dedup_by(|a, b| a == b);
    if targets.is_empty() {
        return text.to_string();
    }

    let mut out_lines = Vec::new();
    let mut open_fence: Option<(u8, usize)> = None;
    let mut in_indented_code = false;
    let mut prev_blank = true;
    for line in text.split('\n') {
        if let Some((marker, len)) = open_fence {
            out_lines.push(line.to_string());
            if closes_fence(line, marker, len) {
                open_fence = None;
            }
            prev_blank = line.trim().is_empty();
            continue;
        }
        if let Some(fence) = fence_marker(line) {
            open_fence = Some(fence);
            in_indented_code = false;
            out_lines.push(line.to_string());
            prev_blank = false;
            continue;
        }
        let blank = line.trim().is_empty();
        let indented = line.starts_with("    ") || line.starts_with('\t');
        if in_indented_code && (blank || indented) {
            out_lines.push(line.to_string());
            prev_blank = blank;
            continue;
        }
        if in_indented_code {
            in_indented_code = false;
        } else if indented && !blank && prev_blank {
            // Markdown indented code block: four spaces (or a tab) after a
            // blank line. Keep its contents verbatim like fenced blocks.
            out_lines.push(line.to_string());
            in_indented_code = true;
            prev_blank = false;
            continue;
        }
        prev_blank = blank;
        let mut out = String::with_capacity(line.len() + 16);
        let mut i = 0usize;
        let bytes = line.as_bytes();
        // Length of the currently open inline-code backtick run; 0 means prose.
        let mut code_run = 0usize;
        while i < bytes.len() {
            if bytes[i] == b'`' {
                let run = bytes[i..].iter().take_while(|b| **b == b'`').count();
                if code_run == 0 {
                    code_run = run;
                } else if run == code_run {
                    code_run = 0;
                }
                out.push_str(&line[i..i + run]);
                i += run;
                continue;
            }
            if code_run > 0 {
                let ch = line[i..].chars().next().unwrap();
                out.push(ch);
                i += ch.len_utf8();
                continue;
            }
            let rest = &line[i..];
            if is_url_prefix(rest) {
                let mut end = i;
                while end < bytes.len() {
                    let ch = line[end..].chars().next().unwrap();
                    if ch.is_whitespace() || matches!(ch, ')' | ']' | '>' | '"' | '\'') {
                        break;
                    }
                    end += ch.len_utf8();
                }
                out.push_str(&line[i..end]);
                i = end;
                continue;
            }
            // Compare every complete match at this position before advancing.
            // A longer old name must win over a shorter protected/target name
            // so a reverse rename (`Nova Studio` -> `Nova`) still rewrites the
            // longer text while preserving existing `Nova` references.
            enum Hit {
                Protected(usize),
                Target(usize),
            }
            let protected_valid = starts_with_ci(rest, clean_protected)
                && token_boundary_ok_with(
                    line,
                    i,
                    i + clean_protected.len(),
                    clean_protected,
                    true,
                );
            let mut best: Option<Hit> = if protected_valid {
                Some(Hit::Protected(clean_protected.len()))
            } else {
                None
            };
            // For case-only renames, only an exact-cased protected match is
            // kept verbatim; a differently-cased old spelling is rewritten
            // only when it passes the old-name boundary check. This keeps a
            // dotted identifier such as `Nova.config` intact while updating
            // prose such as `Ask Nova.`.
            let protect_is_exact = !case_only
                || !protected_valid
                || line[i..i + clean_protected.len()] == *clean_protected;
            let mut target_len = 0usize;
            let mut old_boundary_ok = false;
            for target in &targets {
                if starts_with_ci(rest, target) {
                    let boundary_ok = token_boundary_ok(line, i, i + target.len(), target);
                    old_boundary_ok |= boundary_ok;
                    if boundary_ok && target.len() > target_len {
                        target_len = target.len();
                    }
                }
            }
            if target_len > 0 {
                match &best {
                    Some(Hit::Protected(plen)) if *plen >= target_len => {}
                    _ => best = Some(Hit::Target(target_len)),
                }
            }
            // Resolve the decision before moving out of `best`.
            let decision = match best {
                Some(Hit::Protected(len)) if protect_is_exact || !old_boundary_ok => {
                    Some((true, len))
                }
                Some(Hit::Protected(len)) => Some((false, len)),
                Some(Hit::Target(len)) => Some((false, len)),
                None => None,
            };
            match decision {
                Some((keep_verbatim, len)) if keep_verbatim => {
                    out.push_str(&line[i..i + len]);
                    i += len;
                }
                Some((_, len)) => {
                    out.push_str(replacement);
                    i += len;
                }
                None => {
                    let ch = rest.chars().next().unwrap();
                    out.push(ch);
                    i += ch.len_utf8();
                }
            }
        }
        out_lines.push(out);
    }
    out_lines.join("\n")
}

pub fn replace_self_name_in_prose(text: &str, old_names: &[String], new_name: &str) -> String {
    replace_name_tokens(text, old_names, new_name, new_name.trim())
}

pub fn parse_identity_name(identity_md: &str) -> String {
    for line in identity_md.lines() {
        let trimmed = line.trim();
        for prefix in ["- **Name**:", "- Name:", "**Name**:", "Name:"] {
            if let Some(rest) = trimmed.strip_prefix(prefix) {
                let clean = rest.trim();
                if !clean.is_empty() {
                    return clean.to_string();
                }
            }
        }
    }
    DEFAULT_PERSONAL_NAME.to_string()
}

pub fn sync_identity_name(root: &FsPath, desired_name: &str) -> Result<String, ServerError> {
    let (synced, _) = sync_identity_across_memory(root, desired_name)?;
    Ok(synced)
}

/// Reads a core document that `ensure_workspace_dirs` has already created.
/// An unreadable existing file is an error: never treat it as empty, or a later
/// atomic rename would replace the original content with only the generated
/// identity policy.
fn read_existing_doc(path: &FsPath) -> Result<String, ServerError> {
    fs::read_to_string(path)
        .map_err(|e| ServerError::InvalidRequest(format!("cannot read {}: {e}", path.display())))
}

pub fn sync_identity_across_memory(
    root: &FsPath,
    desired_name: &str,
) -> Result<(String, Value), ServerError> {
    // Hold the shared mutation guard for the whole cascade: every document is
    // read and rewritten while no other writer (remember, raw edit, topic
    // append) can interleave, so no stale snapshot can clobber a newer write.
    let memory_lock = memory_mutation_guard(root);
    let _memory_guard = memory_lock.lock().unwrap_or_else(|e| e.into_inner());
    ensure_workspace_dirs(root)?;
    let identity_path = root.join("IDENTITY.md");
    let current_identity = read_existing_doc(&identity_path)?;
    let previous_name = parse_identity_name(&current_identity);
    let clean_name = desired_name.trim();
    // Validate at the shared write boundary so every caller (PUT and manifest
    // adoption) rejects multiline names before any document is written.
    if clean_name.chars().any(|c| c == '\n' || c == '\r') {
        return Err(ServerError::InvalidRequest(
            "identity name must be a single line".into(),
        ));
    }
    let target_name = if clean_name.is_empty() {
        previous_name.clone()
    } else {
        clean_name.to_string()
    };

    let mut old_names: Vec<String> = Vec::new();
    // Include case-only renames (`Nova` -> `NOVA`): the scanner protects the
    // exact new spelling while rewriting the old spelling in prose.
    if !previous_name.trim().is_empty() && previous_name != target_name {
        old_names.push(previous_name.clone());
    }

    // Read every document that will be touched BEFORE writing any of them. This
    // makes a failed read (for example an unreadable topic) a no-op: no partial
    // intermediate name can be left in an earlier document for a later rename
    // with a different target to misreport as verified.
    let soul_path = root.join("SOUL.md");
    let current_soul = read_existing_doc(&soul_path)?;
    let hb_path = root.join("HEARTBEAT.md");
    let current_hb = read_existing_doc(&hb_path)?;
    let mem_path = root.join("MEMORY.md");
    let current_mem = read_existing_doc(&mem_path)?;

    // Curated topic notes (`memory/*.md`, excluding `archive.md` and
    // `memory/log/*.md`). Enumerate and read every topic up front; any error
    // fails before a single document is changed.
    let mem_dir = root.join("memory");
    let entries = fs::read_dir(&mem_dir)
        .map_err(|e| ServerError::InvalidRequest(format!("cannot read memory dir: {e}")))?;
    let mut topics: Vec<(PathBuf, String)> = Vec::new();
    for entry in entries {
        let entry = entry
            .map_err(|e| ServerError::InvalidRequest(format!("cannot read memory entry: {e}")))?;
        let p = entry.path();
        if !p.is_file() {
            continue;
        }
        let Some(fname) = p.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        if !fname.ends_with(".md") || fname.eq_ignore_ascii_case("archive.md") {
            continue;
        }
        let raw = fs::read_to_string(&p).map_err(|e| {
            ServerError::InvalidRequest(format!("cannot rewrite identity in memory/{fname}: {e}"))
        })?;
        topics.push((p, raw));
    }

    // Compute all replacement contents from the pre-read snapshots.
    // IDENTITY.md is committed LAST: it holds the source name, so a failure
    // anywhere above leaves every retry starting from the original name.
    let rewritten_identity =
        replace_self_name_in_prose(&current_identity, &old_names, &target_name);
    let mut replaced = false;
    let mut lines: Vec<String> = rewritten_identity
        .lines()
        .map(|line| {
            if !replaced && line.trim_start().starts_with("- **Name**:") {
                replaced = true;
                format!("- **Name**: {target_name}")
            } else {
                line.to_string()
            }
        })
        .collect();
    if !replaced {
        let insert_at = usize::from(
            lines
                .first()
                .is_some_and(|first| first.trim_start().starts_with('#')),
        );
        lines.insert(insert_at, format!("- **Name**: {target_name}"));
    }
    let next_identity = format!("{}\n", lines.join("\n").trim_end());

    let next_soul = upsert_soul_identity_policy(
        &replace_self_name_in_prose(&current_soul, &old_names, &target_name),
        &target_name,
    );
    let next_hb = format!(
        "{}\n",
        replace_self_name_in_prose(&current_hb, &old_names, &target_name).trim_end()
    );
    // Drop the previous generated fact from the original text before rewriting
    // prose. Otherwise the rename rewrites `[identity]`'s body first, and the
    // upsert can no longer recognize the record by its marker, leaving a
    // duplicate generated fact behind.
    let without_old_fact: String = current_mem
        .lines()
        .filter(|line| !is_generated_identity_fact(line))
        .collect::<Vec<_>>()
        .join("\n");
    let upserted = upsert_memory_identity_fact(
        &replace_self_name_in_prose(&without_old_fact, &old_names, &target_name),
        &target_name,
    );
    let mut mem_lines: Vec<String> = upserted.lines().map(str::to_string).collect();
    enforce_identity_insert_budget(root, &mut mem_lines)?;
    let next_mem = format!("{}\n", mem_lines.join("\n").trim_end());

    let mut updated_files = Vec::new();
    // 1. SOUL.md
    if next_soul != current_soul {
        atomic_write(&soul_path, &next_soul)?;
        updated_files.push("SOUL.md".to_string());
    }
    // 2. HEARTBEAT.md
    if next_hb != current_hb {
        atomic_write(&hb_path, &next_hb)?;
        updated_files.push("HEARTBEAT.md".to_string());
    }
    // 3. MEMORY.md
    if next_mem != current_mem {
        atomic_write(&mem_path, &next_mem)?;
        updated_files.push("MEMORY.md".to_string());
    }
    // 4. Curated topic notes
    for (p, raw) in topics {
        let rewritten = replace_self_name_in_prose(&raw, &old_names, &target_name);
        if rewritten != raw {
            atomic_write(&p, &rewritten)?;
            updated_files.push(format!(
                "memory/{}",
                p.file_name().unwrap().to_string_lossy()
            ));
        }
    }

    // 5. IDENTITY.md — committed last so a failed earlier step leaves the old
    // name in place for a retry (see the note above).
    if next_identity != current_identity {
        atomic_write(&identity_path, &next_identity)?;
        updated_files.push("IDENTITY.md".to_string());
    }

    // Verify all core memory docs after write
    let verify_id = fs::read_to_string(&identity_path).unwrap_or_default();
    let verify_soul = fs::read_to_string(&soul_path).unwrap_or_default();
    let verify_mem = fs::read_to_string(&mem_path).unwrap_or_default();
    let verify_hb = fs::read_to_string(&hb_path).unwrap_or_default();
    let sentinel = "__CUEMESH_STALE_REF__";
    let stale_refs = [&verify_id, &verify_soul, &verify_mem, &verify_hb]
        .iter()
        .map(|doc| {
            replace_name_tokens(doc, &old_names, &target_name, sentinel)
                .matches(sentinel)
                .count()
        })
        .sum::<usize>();
    let parsed_after = parse_identity_name(&verify_id);
    let soul_synced = verify_soul.contains(IDENTITY_POLICY_BEGIN)
        && verify_soul.contains(&format!("**{target_name}**"));
    let mem_synced = verify_mem.contains("[identity]") && verify_mem.contains(&target_name);
    // Every topic was read successfully before any write; an unreadable topic
    // fails the whole cascade up front, so verification never sees one.
    let verified = parsed_after == target_name && soul_synced && mem_synced && stale_refs == 0;

    let report = json!({
        "verified": verified,
        "previous_name": previous_name,
        "identity_md_name": parsed_after,
        "soul_md_synced": soul_synced,
        "memory_md_synced": mem_synced,
        "stale_references_remaining": stale_refs,
        "unreadable_topics": [],
        "updated_files": updated_files,
    });

    if previous_name != target_name || !updated_files.is_empty() {
        append_trace_event(
            root,
            "identity",
            "identity.renamed",
            &format!("Synchronized Personal Agent identity name to '{target_name}'"),
            report.clone(),
        );
    }

    Ok((target_name, report))
}

pub(crate) fn load_episodes(root: &FsPath) -> Vec<EpisodeSummary> {
    let p = root.join("memory").join("episodes.json");
    fs::read_to_string(p)
        .ok()
        .and_then(|s| serde_json::from_str::<Vec<EpisodeSummary>>(&s).ok())
        .unwrap_or_default()
}

pub(crate) fn save_episodes(root: &FsPath, episodes: &[EpisodeSummary]) -> Result<(), ServerError> {
    let p = root.join("memory").join("episodes.json");
    let body = serde_json::to_string_pretty(episodes)?;
    atomic_write(&p, &body)
}

pub(crate) fn load_autonomy_tasks(root: &FsPath) -> Vec<AutonomousTaskItem> {
    let p = root.join("autonomy_tasks.json");
    fs::read_to_string(p)
        .ok()
        .and_then(|s| serde_json::from_str::<Vec<AutonomousTaskItem>>(&s).ok())
        .unwrap_or_default()
}

pub(crate) fn save_autonomy_tasks(
    root: &FsPath,
    items: &[AutonomousTaskItem],
) -> Result<(), ServerError> {
    let p = root.join("autonomy_tasks.json");
    let body = serde_json::to_string_pretty(items)?;
    atomic_write(&p, &body)
}

/// Keep sensor updates, check-in receipts and quiet-reply counters from
/// overwriting one another. Only hold this across synchronous file updates.
pub(super) fn proactive_write_guard() -> std::sync::MutexGuard<'static, ()> {
    static WRITES: StdMutex<()> = StdMutex::new(());
    WRITES
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

pub(crate) fn load_sensor_state(root: &FsPath) -> WorldSensorState {
    let p = root.join("heartbeat_state.json");
    fs::read_to_string(p)
        .ok()
        .and_then(|s| serde_json::from_str::<WorldSensorState>(&s).ok())
        .unwrap_or_default()
}

pub(crate) fn save_sensor_state(
    root: &FsPath,
    sensor: &WorldSensorState,
) -> Result<(), ServerError> {
    let p = root.join("heartbeat_state.json");
    let body = serde_json::to_string_pretty(sensor)?;
    atomic_write(&p, &body)
}

pub fn is_silent_heartbeat_reply(text: &str) -> bool {
    let trimmed = text.trim();
    trimmed.starts_with("[HEARTBEAT_OK]")
        || trimmed.starts_with("HEARTBEAT_OK")
        || trimmed.starts_with("[NO_ACTION]")
}

/// Serializes read-modify-write updates to `schedules.json` between the HTTP
/// API, the agent automation MCP server, and the scheduler tick.
pub(crate) fn schedules_lock() -> &'static tokio::sync::Mutex<()> {
    static LOCK: std::sync::OnceLock<tokio::sync::Mutex<()>> = std::sync::OnceLock::new();
    LOCK.get_or_init(|| tokio::sync::Mutex::new(()))
}

/// Validate an optional IANA timezone for a personal schedule and return its
/// canonical name. Blank means "keep the host's local time".
pub(crate) fn parse_schedule_timezone(value: Option<&str>) -> Result<Option<String>, ServerError> {
    let Some(raw) = value.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    let tz: Tz = raw
        .parse()
        .or_else(|_| {
            // `chrono-tz` parses canonical names case-sensitively; accept a
            // case-insensitive IANA name and normalize it.
            TZ_VARIANTS
                .iter()
                .copied()
                .find(|variant| variant.name().eq_ignore_ascii_case(raw))
                .ok_or(())
        })
        .map_err(|_| ServerError::InvalidRequest(format!("Unknown IANA timezone '{raw}'")))?;
    Ok(Some(tz.name().to_string()))
}

pub(crate) fn load_schedules(root: &FsPath) -> Vec<PersonalScheduleItem> {
    let p = root.join("schedules.json");
    fs::read_to_string(p)
        .ok()
        .and_then(|s| serde_json::from_str::<Vec<PersonalScheduleItem>>(&s).ok())
        .unwrap_or_default()
}

pub(crate) fn save_schedules(
    root: &FsPath,
    items: &[PersonalScheduleItem],
) -> Result<(), ServerError> {
    // Redact string fields *before* JSON serialization: running a whitespace-based
    // redactor over raw JSON would strip closing quotes/commas after `token=...`.
    let sanitized: Vec<PersonalScheduleItem> = items
        .iter()
        .cloned()
        .map(|mut item| {
            item.name = redact_secrets(&item.name);
            item.prompt = redact_secrets(&item.prompt);
            item.target_dcc = item.target_dcc.map(|dcc| redact_secrets(&dcc));
            item
        })
        .collect();
    let p = root.join("schedules.json");
    let body = serde_json::to_string_pretty(&sanitized)?;
    atomic_write_raw(&p, &body)
}

pub(crate) fn load_proactive_config(root: &FsPath) -> ProactiveConfig {
    let p = root.join("proactive.json");
    fs::read_to_string(p)
        .ok()
        .and_then(|s| serde_json::from_str::<ProactiveConfig>(&s).ok())
        .unwrap_or_default()
}

pub(crate) fn save_proactive_config(
    root: &FsPath,
    cfg: &ProactiveConfig,
) -> Result<(), ServerError> {
    let p = root.join("proactive.json");
    let body = serde_json::to_string_pretty(cfg)?;
    atomic_write(&p, &body)
}

pub(crate) fn resolve_safe_memory_file(root: &FsPath, rel: &str) -> Result<PathBuf, ServerError> {
    let trimmed = rel.trim().replace('\\', "/");
    if matches!(
        trimmed.as_str(),
        "MEMORY.md" | "IDENTITY.md" | "SOUL.md" | "HEARTBEAT.md" | "memory/archive.md"
    ) {
        return Ok(root.join(trimmed));
    }
    if let Some(topic) = trimmed.strip_prefix("memory/log/") {
        if !topic.contains('/') && !topic.starts_with('.') && topic.ends_with(".md") {
            return Ok(root.join("memory").join("log").join(topic));
        }
    }
    if let Some(topic) = trimmed.strip_prefix("memory/") {
        if !topic.contains('/') && !topic.starts_with('.') && topic.ends_with(".md") {
            return Ok(root.join("memory").join(topic));
        }
    }
    Err(ServerError::InvalidRequest(
        "invalid memory file path (must be IDENTITY.md, SOUL.md, HEARTBEAT.md, MEMORY.md, memory/<topic>.md, or memory/log/<date>.md)"
            .into(),
    ))
}
