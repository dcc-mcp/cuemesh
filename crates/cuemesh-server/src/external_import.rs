//! Read-only importers for local coding-agent ecosystems:
//! - Codex (`~/.codex/`)
//! - Claude Code (`~/.claude/`)
//! - Antigravity (`~/.gemini/antigravity/`)
//!
//! All source databases and files are opened strictly read-only. Re-importing
//! the same external thread is idempotent via CueMesh's `(source, external_id)`
//! deduplication key.

use std::collections::{HashMap, HashSet};
use std::ffi::{c_char, c_int, CStr};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use rusqlite::{ffi, Connection, OpenFlags};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::*;

const MAX_SCANNED_SESSIONS_PER_SOURCE: usize = 80;
const MAX_IMPORT_MESSAGES: usize = 200;
const MAX_IMPORT_BYTES: usize = 900 * 1024;

#[derive(Debug, Clone, Deserialize, Default)]
pub(super) struct ImportScanRequest {
    #[serde(default)]
    pub sources: Option<Vec<String>>,
    #[serde(default)]
    pub limit: Option<usize>,
}

#[derive(Debug, Clone, Deserialize)]
pub(super) struct ImportExecuteRequest {
    pub agent_id: String,
    pub source: String,
    #[serde(default)]
    pub session_ids: Vec<String>,
    #[serde(default)]
    pub memory_ids: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
pub(super) struct ScannedSession {
    pub external_id: String,
    pub title: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project_dir: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub git_branch: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<String>,
    pub message_count: usize,
    pub already_imported: bool,
    #[serde(skip_serializing)]
    pub backing_path: PathBuf,
}

#[derive(Debug, Clone, Serialize)]
pub(super) struct ScannedMemory {
    pub id: String,
    pub label: String,
    pub path: String,
    pub preview: String,
    pub bytes: usize,
    #[serde(skip_serializing)]
    pub backing_path: PathBuf,
}

#[derive(Debug, Clone, Serialize)]
pub(super) struct ScannedSource {
    pub source: String,
    pub available: bool,
    pub root_dir: String,
    pub sessions: Vec<ScannedSession>,
    pub memories: Vec<ScannedMemory>,
}

#[derive(Debug, Clone)]
struct ParsedTurn {
    role: String,
    content: String,
    created_at: Option<String>,
}

fn user_home_dir() -> Option<PathBuf> {
    std::env::var_os("USERPROFILE")
        .or_else(|| std::env::var_os("HOME"))
        .map(PathBuf::from)
        .filter(|p| !p.as_os_str().is_empty())
}

fn source_root_dir(source: &str, home: &Path) -> Option<PathBuf> {
    match source {
        "codex" => Some(home.join(".codex")),
        "claude-code" => Some(home.join(".claude")),
        "antigravity" => Some(home.join(".gemini").join("antigravity")),
        _ => None,
    }
}

const READONLY_VFS_NAME: &CStr = c"cuemesh-readonly";
static BASE_SQLITE_VFS: OnceLock<usize> = OnceLock::new();

fn path_exists_cstr(name: &CStr) -> bool {
    name.to_str().is_ok_and(|p| Path::new(p).is_file())
}

unsafe extern "C" fn readonly_vfs_open(
    _vfs: *mut ffi::sqlite3_vfs,
    name: ffi::sqlite3_filename,
    file: *mut ffi::sqlite3_file,
    mut flags: c_int,
    out_flags: *mut c_int,
) -> c_int {
    let Some(base_ptr) = BASE_SQLITE_VFS.get().copied() else {
        return ffi::SQLITE_CANTOPEN;
    };
    let base = base_ptr as *mut ffi::sqlite3_vfs;
    if !name.is_null() && flags & ffi::SQLITE_OPEN_DELETEONCLOSE == 0 {
        let path = unsafe { CStr::from_ptr(name) };
        if !path_exists_cstr(path) {
            return ffi::SQLITE_CANTOPEN;
        }
        if flags & ffi::SQLITE_OPEN_WAL != 0 {
            let Some(shm) = path
                .to_str()
                .ok()
                .and_then(|p| p.strip_suffix("-wal"))
                .map(|p| format!("{p}-shm"))
            else {
                return ffi::SQLITE_CANTOPEN;
            };
            if !Path::new(&shm).is_file() {
                return ffi::SQLITE_CANTOPEN;
            }
        }
        flags &=
            !(ffi::SQLITE_OPEN_READWRITE | ffi::SQLITE_OPEN_CREATE | ffi::SQLITE_OPEN_EXCLUSIVE);
        flags |= ffi::SQLITE_OPEN_READONLY;
    }
    unsafe {
        match (*base).xOpen {
            Some(open) => open(base, name, file, flags, out_flags),
            None => ffi::SQLITE_CANTOPEN,
        }
    }
}

unsafe extern "C" fn readonly_vfs_delete(
    _vfs: *mut ffi::sqlite3_vfs,
    _name: *const c_char,
    _sync: c_int,
) -> c_int {
    ffi::SQLITE_IOERR_DELETE
}

fn ensure_readonly_vfs() -> bool {
    static REGISTERED: OnceLock<c_int> = OnceLock::new();
    let rc = *REGISTERED.get_or_init(|| unsafe {
        let rc = ffi::sqlite3_initialize();
        if rc != ffi::SQLITE_OK {
            return rc;
        }
        let base = ffi::sqlite3_vfs_find(std::ptr::null());
        if base.is_null() {
            return ffi::SQLITE_ERROR;
        }
        let _ = BASE_SQLITE_VFS.set(base as usize);
        let mut vfs = *base;
        vfs.pNext = std::ptr::null_mut();
        vfs.zName = READONLY_VFS_NAME.as_ptr();
        vfs.xOpen = Some(readonly_vfs_open);
        vfs.xDelete = Some(readonly_vfs_delete);
        ffi::sqlite3_vfs_register(Box::into_raw(Box::new(vfs)), 0)
    });
    rc == ffi::SQLITE_OK
}

fn sqlite_file_uri(path: &Path, query: &str) -> String {
    let abs = std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf());
    let raw = abs.to_string_lossy().replace('\\', "/");
    let mut out = String::from("file:");
    if !raw.starts_with('/') {
        out.push_str("///");
    }
    for b in raw.bytes() {
        if b.is_ascii_alphanumeric() || b"/:-_.~".contains(&b) {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out.push('?');
    out.push_str(query);
    out
}

/// Open a SQLite database with zero footprint (custom read-only VFS that never
/// creates `-wal` or `-shm` sidecar files next to live external tool databases).
/// Falls back to an isolated temporary snapshot if the live DB is locked.
pub(crate) fn open_sqlite_readonly(path: &Path) -> Option<(Connection, Option<tempfile::TempDir>)> {
    if !path.is_file() {
        return None;
    }
    let flags = OpenFlags::SQLITE_OPEN_READ_ONLY
        | OpenFlags::SQLITE_OPEN_NO_MUTEX
        | OpenFlags::SQLITE_OPEN_URI;
    if ensure_readonly_vfs() {
        let uri = sqlite_file_uri(path, "mode=ro&readonly_shm=1");
        if let Ok(conn) = Connection::open_with_flags_and_vfs(&uri, flags, "cuemesh-readonly") {
            let _ = conn.busy_timeout(std::time::Duration::from_millis(500));
            return Some((conn, None));
        }
    }
    let plain_flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    let tmp = tempfile::tempdir().ok()?;
    let copy = tmp.path().join("snapshot.sqlite");
    fs::copy(path, &copy).ok()?;
    let conn = Connection::open_with_flags(&copy, plain_flags).ok()?;
    Some((conn, Some(tmp)))
}

fn sanitize_external_id(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len().min(64));
    for ch in raw.chars() {
        if ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | '.') {
            out.push(ch);
        } else {
            out.push('_');
        }
        if out.len() >= 64 {
            break;
        }
    }
    if out.is_empty() {
        "imported".to_string()
    } else {
        out
    }
}

fn truncate_preview(text: &str, max_chars: usize) -> String {
    let single: String = text
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .collect::<Vec<_>>()
        .join(" ");
    let mut out: String = single.chars().take(max_chars).collect();
    if single.chars().count() > max_chars {
        out.push_str("...");
    }
    out
}

fn unix_secs_to_iso(secs: i64) -> String {
    chrono::DateTime::<chrono::Utc>::from_timestamp(secs, 0)
        .map(|dt| dt.to_rfc3339())
        .unwrap_or_else(|| secs.to_string())
}

fn extract_text_from_content_value(val: &Value) -> String {
    if let Some(s) = val.as_str() {
        return s.trim().to_string();
    }
    if let Some(arr) = val.as_array() {
        let mut parts = Vec::new();
        for item in arr {
            if let Some(s) = item.as_str() {
                let t = s.trim();
                if !t.is_empty() {
                    parts.push(t.to_string());
                }
            } else if let Some(text) = item
                .get("text")
                .or_else(|| item.get("input_text"))
                .or_else(|| item.get("output_text"))
                .and_then(Value::as_str)
            {
                let t = text.trim();
                if !t.is_empty() {
                    parts.push(t.to_string());
                }
            }
        }
        return parts.join("\n");
    }
    String::new()
}

// ---------------------------------------------------------------------------
// Codex scanner & parser (`~/.codex/`)
// ---------------------------------------------------------------------------

fn scan_codex(root: &Path, limit: usize, imported_ids: &HashSet<String>) -> ScannedSource {
    let available = root.is_dir();
    let mut sessions = Vec::new();
    let mut memories = Vec::new();

    if available {
        // 1. Threads from `sqlite/state_5.sqlite`
        let state_db = root.join("sqlite").join("state_5.sqlite");
        if let Some((conn, _guard)) = open_sqlite_readonly(&state_db) {
            let query = "SELECT id, rollout_path, updated_at, title, cwd, git_branch \
                         FROM threads ORDER BY updated_at DESC LIMIT ?1";
            if let Ok(mut stmt) = conn.prepare(query) {
                let rows = stmt.query_map([limit as i64], |row| {
                    let id: String = row.get(0)?;
                    let rollout_path: Option<String> = row.get(1).ok();
                    let updated_at: Option<i64> = row.get(2).ok();
                    let title: Option<String> = row.get(3).ok();
                    let cwd: Option<String> = row.get(4).ok();
                    let git_branch: Option<String> = row.get(5).ok();
                    Ok((id, rollout_path, updated_at, title, cwd, git_branch))
                });
                if let Ok(iter) = rows {
                    for item in iter.flatten() {
                        let (id, rollout_path, updated_at, title, cwd, git_branch) = item;
                        let ext_id = sanitize_external_id(&id);
                        let backing = rollout_path.map(PathBuf::from).unwrap_or_default();
                        let display_title = title
                            .filter(|t| !t.trim().is_empty())
                            .unwrap_or_else(|| format!("Codex {ext_id}"));
                        sessions.push(ScannedSession {
                            external_id: ext_id.clone(),
                            title: truncate_preview(&display_title, 96),
                            project_dir: cwd.filter(|s| !s.trim().is_empty()),
                            git_branch: git_branch.filter(|s| !s.trim().is_empty()),
                            updated_at: updated_at.map(unix_secs_to_iso),
                            message_count: 0,
                            already_imported: imported_ids.contains(&ext_id),
                            backing_path: backing,
                        });
                    }
                }
            } else {
                // Fallback for older schemas without title/cwd/git_branch columns.
                let fallback = "SELECT id, rollout_path, updated_at FROM threads ORDER BY updated_at DESC LIMIT ?1";
                if let Ok(mut stmt) = conn.prepare(fallback) {
                    if let Ok(iter) = stmt.query_map([limit as i64], |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, Option<String>>(1).ok().flatten(),
                            row.get::<_, Option<i64>>(2).ok().flatten(),
                        ))
                    }) {
                        for (id, rollout_path, updated_at) in iter.flatten() {
                            let ext_id = sanitize_external_id(&id);
                            let backing = rollout_path.map(PathBuf::from).unwrap_or_default();
                            sessions.push(ScannedSession {
                                external_id: ext_id.clone(),
                                title: format!("Codex {ext_id}"),
                                project_dir: None,
                                git_branch: None,
                                updated_at: updated_at.map(unix_secs_to_iso),
                                message_count: 0,
                                already_imported: imported_ids.contains(&ext_id),
                                backing_path: backing,
                            });
                        }
                    }
                }
            }
        }

        // 2. Memories under `~/.codex/memories/*.md`
        let mem_dir = root.join("memories");
        for file_name in ["MEMORY.md", "memory_summary.md"] {
            let p = mem_dir.join(file_name);
            if let Ok(text) = fs::read_to_string(&p) {
                let trimmed = text.trim();
                if !trimmed.is_empty() {
                    memories.push(ScannedMemory {
                        id: format!("codex-mem-{file_name}"),
                        label: format!("Codex · {file_name}"),
                        path: p.to_string_lossy().to_string(),
                        preview: truncate_preview(trimmed, 180),
                        bytes: trimmed.len(),
                        backing_path: p,
                    });
                }
            }
        }
    }

    ScannedSource {
        source: "codex".to_string(),
        available,
        root_dir: root.to_string_lossy().to_string(),
        sessions,
        memories,
    }
}

fn parse_codex_rollout(path: &Path) -> Vec<ParsedTurn> {
    let Ok(raw) = fs::read_to_string(path) else {
        return Vec::new();
    };
    let mut turns = Vec::new();
    for line in raw.lines() {
        let Ok(val) = serde_json::from_str::<Value>(line) else {
            continue;
        };
        let ts = val
            .get("timestamp")
            .and_then(Value::as_str)
            .map(str::to_string);
        // Handle both rollout `response_item` (`payload.type == "message"`) and flat message records.
        let payload = val.get("payload").unwrap_or(&val);
        let role = payload.get("role").and_then(Value::as_str).unwrap_or("");
        if !matches!(role, "user" | "assistant") {
            continue;
        }
        let content = payload
            .get("content")
            .map(extract_text_from_content_value)
            .unwrap_or_default();
        if content.is_empty() {
            continue;
        }
        turns.push(ParsedTurn {
            role: role.to_string(),
            content,
            created_at: ts,
        });
    }
    turns
}

// ---------------------------------------------------------------------------
// Claude Code scanner & parser (`~/.claude/`)
// ---------------------------------------------------------------------------

fn scan_claude_code(root: &Path, limit: usize, imported_ids: &HashSet<String>) -> ScannedSource {
    let available = root.is_dir();
    let mut sessions = Vec::new();
    let mut memories = Vec::new();

    if available {
        // Global CLAUDE.md
        let global_md = root.join("CLAUDE.md");
        if let Ok(text) = fs::read_to_string(&global_md) {
            let trimmed = text.trim();
            if !trimmed.is_empty() {
                memories.push(ScannedMemory {
                    id: "claude-global-CLAUDE.md".to_string(),
                    label: "Claude Code · Global CLAUDE.md".to_string(),
                    path: global_md.to_string_lossy().to_string(),
                    preview: truncate_preview(trimmed, 180),
                    bytes: trimmed.len(),
                    backing_path: global_md,
                });
            }
        }

        let projects_dir = root.join("projects");
        if let Ok(project_entries) = fs::read_dir(&projects_dir) {
            let mut candidates: Vec<(std::time::SystemTime, ScannedSession)> = Vec::new();
            for proj in project_entries.flatten() {
                let proj_path = proj.path();
                if !proj_path.is_dir() {
                    continue;
                }
                let proj_name = proj.file_name().to_string_lossy().to_string();

                // Project memory files
                let proj_mem_dir = proj_path.join("memory");
                if let Ok(mem_files) = fs::read_dir(&proj_mem_dir) {
                    for mf in mem_files.flatten() {
                        let mp = mf.path();
                        if mp.extension().and_then(|e| e.to_str()) != Some("md") {
                            continue;
                        }
                        if let Ok(text) = fs::read_to_string(&mp) {
                            let trimmed = text.trim();
                            if !trimmed.is_empty() {
                                let fname = mf.file_name().to_string_lossy().to_string();
                                memories.push(ScannedMemory {
                                    id: format!(
                                        "claude-mem-{}",
                                        sanitize_external_id(&format!("{proj_name}_{fname}"))
                                    ),
                                    label: format!("Claude · {proj_name}/{fname}"),
                                    path: mp.to_string_lossy().to_string(),
                                    preview: truncate_preview(trimmed, 180),
                                    bytes: trimmed.len(),
                                    backing_path: mp,
                                });
                            }
                        }
                    }
                }

                // Project session JSONL files
                if let Ok(files) = fs::read_dir(&proj_path) {
                    for entry in files.flatten() {
                        let p = entry.path();
                        if p.extension().and_then(|e| e.to_str()) != Some("jsonl") {
                            continue;
                        }
                        let Some(stem) = p.file_stem().and_then(|s| s.to_str()) else {
                            continue;
                        };
                        let ext_id = sanitize_external_id(stem);
                        let mtime = entry
                            .metadata()
                            .and_then(|m| m.modified())
                            .unwrap_or(std::time::UNIX_EPOCH);
                        let (title, cwd, git_branch, count, updated_at) =
                            peek_claude_jsonl(&p, &ext_id);
                        if count == 0 {
                            continue;
                        }
                        candidates.push((
                            mtime,
                            ScannedSession {
                                external_id: ext_id.clone(),
                                title,
                                project_dir: cwd,
                                git_branch,
                                updated_at,
                                message_count: count,
                                already_imported: imported_ids.contains(&ext_id),
                                backing_path: p,
                            },
                        ));
                    }
                }
            }
            candidates.sort_by_key(|a| std::cmp::Reverse(a.0));
            sessions = candidates.into_iter().take(limit).map(|(_, s)| s).collect();
        }
    }

    ScannedSource {
        source: "claude-code".to_string(),
        available,
        root_dir: root.to_string_lossy().to_string(),
        sessions,
        memories,
    }
}

fn peek_claude_jsonl(
    path: &Path,
    fallback_id: &str,
) -> (
    String,
    Option<String>,
    Option<String>,
    usize,
    Option<String>,
) {
    let Ok(raw) = fs::read_to_string(path) else {
        return (fallback_id.to_string(), None, None, 0, None);
    };
    let mut title = None;
    let mut cwd = None;
    let mut branch = None;
    let mut last_ts = None;
    let mut count = 0usize;
    for line in raw.lines() {
        let Ok(val) = serde_json::from_str::<Value>(line) else {
            continue;
        };
        if cwd.is_none() {
            cwd = val
                .get("cwd")
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())
                .map(str::to_string);
        }
        if branch.is_none() {
            branch = val
                .get("gitBranch")
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())
                .map(str::to_string);
        }
        if let Some(ts) = val.get("timestamp").and_then(Value::as_str) {
            last_ts = Some(ts.to_string());
        }
        if let Some(msg) = val.get("message") {
            let role = msg.get("role").and_then(Value::as_str).unwrap_or("");
            if matches!(role, "user" | "assistant") {
                let text = msg
                    .get("content")
                    .map(extract_text_from_content_value)
                    .unwrap_or_default();
                if !text.is_empty() {
                    count += 1;
                    if title.is_none() && role == "user" {
                        title = Some(truncate_preview(&text, 96));
                    }
                }
            }
        }
    }
    (
        title.unwrap_or_else(|| format!("Claude {fallback_id}")),
        cwd,
        branch,
        count,
        last_ts,
    )
}

fn parse_claude_jsonl(path: &Path) -> Vec<ParsedTurn> {
    let Ok(raw) = fs::read_to_string(path) else {
        return Vec::new();
    };
    let mut turns = Vec::new();
    for line in raw.lines() {
        let Ok(val) = serde_json::from_str::<Value>(line) else {
            continue;
        };
        let ts = val
            .get("timestamp")
            .and_then(Value::as_str)
            .map(str::to_string);
        let Some(msg) = val.get("message") else {
            continue;
        };
        let role = msg.get("role").and_then(Value::as_str).unwrap_or("");
        if !matches!(role, "user" | "assistant") {
            continue;
        }
        let content = msg
            .get("content")
            .map(extract_text_from_content_value)
            .unwrap_or_default();
        if content.is_empty() {
            continue;
        }
        turns.push(ParsedTurn {
            role: role.to_string(),
            content,
            created_at: ts,
        });
    }
    turns
}

// ---------------------------------------------------------------------------
// Antigravity scanner & parser (`~/.gemini/antigravity/`)
// ---------------------------------------------------------------------------

fn scan_antigravity(root: &Path, limit: usize, imported_ids: &HashSet<String>) -> ScannedSource {
    let available = root.is_dir();
    let mut sessions = Vec::new();
    let mut memories = Vec::new();

    if available {
        let brain_dir = root.join("brain");
        let db_path = root.join("conversation_summaries.db");
        let mut seen_ids = HashSet::new();

        if let Some((conn, _guard)) = open_sqlite_readonly(&db_path) {
            let query = "SELECT conversation_id, title, step_count, updated_at \
                         FROM conversation_summaries ORDER BY rowid DESC LIMIT ?1";
            if let Ok(mut stmt) = conn.prepare(query) {
                if let Ok(iter) = stmt.query_map([limit as i64], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, Option<String>>(1).ok().flatten(),
                        row.get::<_, Option<i64>>(2).ok().flatten(),
                        row.get::<_, Option<String>>(3).ok().flatten(),
                    ))
                }) {
                    for (conv_id, title, step_count, updated_at) in iter.flatten() {
                        let ext_id = sanitize_external_id(&conv_id);
                        if !seen_ids.insert(ext_id.clone()) {
                            continue;
                        }
                        let transcript = brain_dir
                            .join(&conv_id)
                            .join(".system_generated")
                            .join("logs")
                            .join("transcript.jsonl");
                        let display_title = title
                            .filter(|t| !t.trim().is_empty())
                            .unwrap_or_else(|| format!("Antigravity {ext_id}"));
                        sessions.push(ScannedSession {
                            external_id: ext_id.clone(),
                            title: truncate_preview(&display_title, 96),
                            project_dir: None,
                            git_branch: None,
                            updated_at,
                            message_count: step_count.unwrap_or(0).max(0) as usize,
                            already_imported: imported_ids.contains(&ext_id),
                            backing_path: transcript,
                        });
                    }
                }
            }
        }

        // Scan brain/<id>/*.md artifacts as importable memory/knowledge notes (most recent 25).
        if let Ok(entries) = fs::read_dir(&brain_dir) {
            let mut md_files: Vec<(std::time::SystemTime, PathBuf, String)> = Vec::new();
            for conv in entries.flatten() {
                let cp = conv.path();
                if !cp.is_dir() {
                    continue;
                }
                let conv_id = conv.file_name().to_string_lossy().to_string();
                if let Ok(files) = fs::read_dir(&cp) {
                    for f in files.flatten() {
                        let fp = f.path();
                        if fp.extension().and_then(|e| e.to_str()) != Some("md") {
                            continue;
                        }
                        let mtime = f
                            .metadata()
                            .and_then(|m| m.modified())
                            .unwrap_or(std::time::UNIX_EPOCH);
                        let fname = f.file_name().to_string_lossy().to_string();
                        md_files.push((mtime, fp, format!("{conv_id}/{fname}")));
                    }
                }
            }
            md_files.sort_by_key(|a| std::cmp::Reverse(a.0));
            for (_, fp, rel) in md_files.into_iter().take(25) {
                if let Ok(text) = fs::read_to_string(&fp) {
                    let trimmed = text.trim();
                    if !trimmed.is_empty() {
                        memories.push(ScannedMemory {
                            id: format!("ag-mem-{}", sanitize_external_id(&rel)),
                            label: format!("Antigravity · {rel}"),
                            path: fp.to_string_lossy().to_string(),
                            preview: truncate_preview(trimmed, 180),
                            bytes: trimmed.len(),
                            backing_path: fp,
                        });
                    }
                }
            }
        }
    }

    ScannedSource {
        source: "antigravity".to_string(),
        available,
        root_dir: root.to_string_lossy().to_string(),
        sessions,
        memories,
    }
}

fn parse_antigravity_transcript(path: &Path) -> Vec<ParsedTurn> {
    let Ok(raw) = fs::read_to_string(path) else {
        return Vec::new();
    };
    let mut turns = Vec::new();
    for line in raw.lines() {
        let Ok(val) = serde_json::from_str::<Value>(line) else {
            continue;
        };
        let ts = val
            .get("timestamp")
            .and_then(Value::as_str)
            .map(str::to_string);
        let role_raw = val
            .get("role")
            .or_else(|| val.get("type"))
            .and_then(Value::as_str)
            .unwrap_or("");
        let role = match role_raw {
            "user" | "human" | "USER" => "user",
            "assistant" | "model" | "ASSISTANT" | "MODEL" => "assistant",
            _ => continue,
        };
        let content = val
            .get("content")
            .or_else(|| val.get("text"))
            .or_else(|| val.get("message"))
            .map(extract_text_from_content_value)
            .unwrap_or_default();
        if content.is_empty() {
            continue;
        }
        turns.push(ParsedTurn {
            role: role.to_string(),
            content,
            created_at: ts,
        });
    }
    turns
}

fn extract_memory_facts(raw: &str, max_facts: usize) -> Vec<String> {
    let mut facts = Vec::new();
    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty()
            || trimmed.starts_with('#')
            || trimmed.starts_with("<!--")
            || trimmed.starts_with("```")
        {
            continue;
        }
        let cleaned = trimmed
            .trim_start_matches("- ")
            .trim_start_matches("* ")
            .trim();
        if cleaned.len() < 8 {
            continue;
        }
        facts.push(redact_secrets(cleaned));
        if facts.len() >= max_facts {
            break;
        }
    }
    facts
}

async fn existing_imported_ids_by_source(state: &AppState) -> HashMap<String, HashSet<String>> {
    let mut by_source: HashMap<String, HashSet<String>> = HashMap::new();
    if let Ok((_, meta_map)) = load_session_threads_meta(state).await {
        if let Some(obj) = meta_map.as_object() {
            for entry in obj.values() {
                if entry
                    .get("deleted")
                    .and_then(Value::as_bool)
                    .unwrap_or(false)
                {
                    continue;
                }
                if let (Some(src), Some(ext)) = (
                    entry.get("source").and_then(Value::as_str),
                    entry.get("external_id").and_then(Value::as_str),
                ) {
                    by_source
                        .entry(src.to_string())
                        .or_default()
                        .insert(ext.to_string());
                }
            }
        }
    }
    by_source
}

fn scan_source_with_home(
    source: &str,
    home: &Path,
    limit: usize,
    imported_ids: &HashSet<String>,
) -> Option<ScannedSource> {
    let root = source_root_dir(source, home)?;
    Some(match source {
        "codex" => scan_codex(&root, limit, imported_ids),
        "claude-code" => scan_claude_code(&root, limit, imported_ids),
        "antigravity" => scan_antigravity(&root, limit, imported_ids),
        _ => return None,
    })
}

pub(super) async fn scan(
    accounts::ScopedState(state): accounts::ScopedState,
    Json(request): Json<ImportScanRequest>,
) -> Result<Json<Value>, ServerError> {
    let Some(home) = user_home_dir() else {
        return Ok(Json(json!({ "sources": [] })));
    };
    let limit = request
        .limit
        .unwrap_or(MAX_SCANNED_SESSIONS_PER_SOURCE)
        .clamp(1, 200);
    let requested = request.sources.unwrap_or_else(|| {
        vec![
            "codex".to_string(),
            "claude-code".to_string(),
            "antigravity".to_string(),
        ]
    });
    let imported = existing_imported_ids_by_source(&state).await;
    let empty = HashSet::new();
    let mut results = Vec::new();
    for src in requested {
        let key = src.trim().to_lowercase();
        let imported_set = imported.get(&key).unwrap_or(&empty);
        if let Some(scanned) = scan_source_with_home(&key, &home, limit, imported_set) {
            results.push(scanned);
        }
    }
    Ok(Json(json!({ "sources": results })))
}

pub(super) async fn execute(
    accounts::ScopedState(state): accounts::ScopedState,
    Json(request): Json<ImportExecuteRequest>,
) -> Result<Json<Value>, ServerError> {
    custom_agents::for_agent(&state, &request.agent_id)
        .await?
        .agent(&request.agent_id)?;
    let source = request.source.trim().to_lowercase();
    if !matches!(source.as_str(), "codex" | "claude-code" | "antigravity") {
        return Err(ServerError::InvalidRequest(format!(
            "Unsupported import source '{}'",
            request.source
        )));
    }
    let Some(home) = user_home_dir() else {
        return Err(ServerError::InvalidRequest(
            "Unable to resolve user home directory".into(),
        ));
    };
    let imported = existing_imported_ids_by_source(&state).await;
    let empty = HashSet::new();
    let scanned =
        scan_source_with_home(&source, &home, 200, imported.get(&source).unwrap_or(&empty))
            .ok_or_else(|| ServerError::InvalidRequest("Unsupported import source".into()))?;

    let mut imported_sessions = Vec::new();
    let mut skipped_sessions = Vec::new();
    let mut imported_memories = 0usize;
    let mut errors = Vec::new();

    // 1. Import selected sessions
    let session_map: HashMap<&str, &ScannedSession> = scanned
        .sessions
        .iter()
        .map(|s| (s.external_id.as_str(), s))
        .collect();

    for ext_id in &request.session_ids {
        let Some(meta) = session_map.get(ext_id.as_str()) else {
            errors.push(format!("Session '{ext_id}' not found in {source}"));
            continue;
        };
        let mut turns = match source.as_str() {
            "codex" => parse_codex_rollout(&meta.backing_path),
            "claude-code" => parse_claude_jsonl(&meta.backing_path),
            "antigravity" => parse_antigravity_transcript(&meta.backing_path),
            _ => Vec::new(),
        };
        if turns.is_empty() {
            // Fallback single summary turn if the transcript file is unavailable.
            turns.push(ParsedTurn {
                role: "user".to_string(),
                content: format!("[Imported from {source}] {}", meta.title),
                created_at: meta.updated_at.clone(),
            });
        }
        // Keep the most recent turns within CueMesh import limits.
        if turns.len() > MAX_IMPORT_MESSAGES {
            turns = turns.split_off(turns.len() - MAX_IMPORT_MESSAGES);
        }

        let mut session = new_session(&request.agent_id);
        let mut records = Vec::new();
        let mut total_bytes = 0usize;
        for turn in turns {
            let content = redact_secrets(&turn.content);
            if content.trim().is_empty() {
                continue;
            }
            if total_bytes + content.len() > MAX_IMPORT_BYTES {
                break;
            }
            total_bytes += content.len();
            let mut rec = conversations::message_record(&session.id, &turn.role, &content);
            if let Some(ts) = turn
                .created_at
                .as_deref()
                .and_then(|v| conversations::utc_timestamp(v).ok())
            {
                rec.created_at = ts;
            }
            records.push(rec);
        }
        if records.is_empty() {
            skipped_sessions.push(ext_id.clone());
            continue;
        }
        session.created_at = records[0].created_at.clone();
        let fingerprint = conversations::digest(&json!(records
            .iter()
            .map(|r| (&r.role, &r.content))
            .collect::<Vec<_>>()));
        let identity = Some((
            source.as_str(),
            meta.external_id.as_str(),
            fingerprint.as_str(),
        ));
        match state
            .store
            .import_session(&session, &records, identity)
            .await
        {
            Ok((saved, created)) => {
                let _ = apply_session_meta_patch(
                    &state,
                    &saved,
                    UpdateSessionRequest {
                        title: Some(meta.title.clone()),
                        pinned: None,
                        archived: Some(false),
                        is_default_inbox: None,
                        project_dir: meta.project_dir.clone(),
                        git_branch: meta.git_branch.clone(),
                        worktree_path: None,
                        source: Some(source.clone()),
                        external_id: Some(meta.external_id.clone()),
                        ..Default::default()
                    },
                )
                .await;
                if created {
                    imported_sessions.push(json!({
                        "session_id": saved.id,
                        "external_id": meta.external_id,
                        "title": meta.title,
                        "messages": records.len(),
                    }));
                } else {
                    skipped_sessions.push(meta.external_id.clone());
                }
            }
            Err(err) => {
                errors.push(format!("Failed to import '{ext_id}': {err}"));
            }
        }
    }

    // 2. Import selected memory files into the agent's Personal Agent MEMORY.md
    if !request.memory_ids.is_empty() {
        let mem_map: HashMap<&str, &ScannedMemory> = scanned
            .memories
            .iter()
            .map(|m| (m.id.as_str(), m))
            .collect();
        let root = personal::workspace_root(&state, &request.agent_id);
        let source_label = format!("imported:{source}");
        for mem_id in &request.memory_ids {
            let Some(mem) = mem_map.get(mem_id.as_str()) else {
                errors.push(format!("Memory '{mem_id}' not found in {source}"));
                continue;
            };
            match fs::read_to_string(&mem.backing_path) {
                Ok(raw) => {
                    let facts = extract_memory_facts(&raw, 12);
                    for fact in facts {
                        if personal::workspace::append_memory_fact(
                            &root,
                            &fact,
                            &source_label,
                            None,
                        )
                        .is_ok()
                        {
                            imported_memories += 1;
                        }
                    }
                }
                Err(err) => {
                    errors.push(format!("Failed to read '{}': {err}", mem.label));
                }
            }
        }
    }

    Ok(Json(json!({
        "source": source,
        "imported_sessions": imported_sessions,
        "skipped_sessions": skipped_sessions,
        "imported_memories": imported_memories,
        "errors": errors,
    })))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scans_synthetic_codex_claude_and_antigravity_sources_readonly() {
        let tmp = tempfile::tempdir().unwrap();
        let home = tmp.path();

        // Synthetic Codex fixture
        let codex_sqlite = home.join(".codex").join("sqlite");
        let codex_mem = home.join(".codex").join("memories");
        fs::create_dir_all(&codex_sqlite).unwrap();
        fs::create_dir_all(&codex_mem).unwrap();
        let rollout = home.join(".codex").join("rollout-1.jsonl");
        fs::write(
            &rollout,
            concat!(
                r#"{"timestamp":"2026-12-01T10:00:00Z","payload":{"role":"user","content":[{"text":"Hello Codex"}]}}"#,
                "\n",
                r#"{"timestamp":"2026-12-01T10:00:02Z","payload":{"role":"assistant","content":[{"text":"Hi there"}]}}"#,
                "\n"
            ),
        )
        .unwrap();
        {
            let conn = Connection::open(codex_sqlite.join("state_5.sqlite")).unwrap();
            conn.execute(
                "CREATE TABLE threads (id TEXT PRIMARY KEY, rollout_path TEXT, updated_at INTEGER, title TEXT, cwd TEXT, git_branch TEXT)",
                [],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO threads VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                rusqlite::params![
                    "thr_001",
                    rollout.to_string_lossy().to_string(),
                    1796000000i64,
                    "Build shader pipeline",
                    "/workspace/demo-project",
                    "main"
                ],
            )
            .unwrap();
        }
        fs::write(
            codex_mem.join("MEMORY.md"),
            "# Codex Memory\n- Always export USD in centimeters.\n",
        )
        .unwrap();

        // Synthetic Claude Code fixture
        let claude_proj = home.join(".claude").join("projects").join("demo-proj");
        let claude_mem = claude_proj.join("memory");
        fs::create_dir_all(&claude_mem).unwrap();
        fs::write(
            claude_proj.join("sess-abc.jsonl"),
            concat!(
                r#"{"cwd":"/workspace/demo-proj","gitBranch":"feat/rig","timestamp":"2026-12-02T12:00:00Z","message":{"role":"user","content":"Check rig joints"}}"#,
                "\n",
                r#"{"cwd":"/workspace/demo-proj","gitBranch":"feat/rig","timestamp":"2026-12-02T12:00:05Z","message":{"role":"assistant","content":"All 24 joints verified."}}"#,
                "\n"
            ),
        )
        .unwrap();
        fs::write(
            claude_mem.join("MEMORY.md"),
            "# Project Memory\n- Use Y-up coordinate space for exports.\n",
        )
        .unwrap();

        // Synthetic Antigravity fixture
        let ag_root = home.join(".gemini").join("antigravity");
        let ag_logs = ag_root
            .join("brain")
            .join("conv-123")
            .join(".system_generated")
            .join("logs");
        fs::create_dir_all(&ag_logs).unwrap();
        fs::write(
            ag_logs.join("transcript.jsonl"),
            r#"{"role":"user","content":"Design voice pill","timestamp":"2026-12-03T09:00:00Z"}"#,
        )
        .unwrap();
        fs::write(
            ag_root.join("brain").join("conv-123").join("notes.md"),
            "# Notes\n- Keep matte dark surface tokens consistent.\n",
        )
        .unwrap();
        {
            let conn = Connection::open(ag_root.join("conversation_summaries.db")).unwrap();
            conn.execute(
                "CREATE TABLE conversation_summaries (conversation_id TEXT, title TEXT, step_count INTEGER, updated_at TEXT)",
                [],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO conversation_summaries VALUES ('conv-123', 'Voice UX Design', 4, '2026-12-03T09:05:00Z')",
                [],
            )
            .unwrap();
        }

        let empty = HashSet::new();
        let codex = scan_source_with_home("codex", home, 20, &empty).unwrap();
        assert!(codex.available);
        assert_eq!(codex.sessions.len(), 1);
        assert_eq!(
            codex.sessions[0].project_dir.as_deref(),
            Some("/workspace/demo-project")
        );
        assert_eq!(codex.memories.len(), 1);
        assert_eq!(
            parse_codex_rollout(&codex.sessions[0].backing_path).len(),
            2
        );

        let claude = scan_source_with_home("claude-code", home, 20, &empty).unwrap();
        assert!(claude.available);
        assert_eq!(claude.sessions.len(), 1);
        assert_eq!(claude.sessions[0].git_branch.as_deref(), Some("feat/rig"));
        assert_eq!(claude.memories.len(), 1);
        assert_eq!(
            parse_claude_jsonl(&claude.sessions[0].backing_path).len(),
            2
        );

        let ag = scan_source_with_home("antigravity", home, 20, &empty).unwrap();
        assert!(ag.available);
        assert_eq!(ag.sessions.len(), 1);
        assert_eq!(ag.sessions[0].title, "Voice UX Design");
        assert_eq!(ag.memories.len(), 1);
        assert_eq!(
            parse_antigravity_transcript(&ag.sessions[0].backing_path).len(),
            1
        );
    }
}
