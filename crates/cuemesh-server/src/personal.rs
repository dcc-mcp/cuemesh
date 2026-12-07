use super::*;
use axum::routing::delete;
use chrono::{Datelike, Local, Timelike};
use sha2::Digest;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path as FsPath, PathBuf};
use std::sync::OnceLock;

pub const MEMORY_MAX_LINES: usize = 200;
pub const MEMORY_MAX_BYTES: usize = 24 * 1024;
pub const TAIL_WINDOW_MESSAGES: usize = 18;
pub const TAIL_WINDOW_MAX_BYTES: usize = 28 * 1024;
pub const RECALL_MAX_CHARS: usize = 6_500;
pub const IDLE_EPISODE_GAP_SECONDS: i64 = 30 * 60;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EpisodeSummary {
    pub id: String,
    pub start_seq: i64,
    pub end_seq: i64,
    pub created_at: String,
    pub reason: String,
    pub summary: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct MemoryGauge {
    pub lines: usize,
    pub max_lines: usize,
    pub bytes: usize,
    pub max_bytes: usize,
    pub pct: u8,
    pub status: &'static str,
}

#[derive(Debug, Clone, Serialize)]
pub struct TopicMeta {
    pub name: String,
    pub path: String,
    pub title: String,
    pub description: String,
    pub bytes: usize,
    pub updated_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ContextAssemblyReceipt {
    pub identity_bytes: usize,
    pub soul_bytes: usize,
    pub memory_lines: usize,
    pub memory_bytes: usize,
    pub topics_indexed: usize,
    pub recalled_passages: usize,
    pub episodes_injected: usize,
    pub tail_messages: usize,
    pub tail_bytes: usize,
    pub idle_compacted: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PersonalScheduleItem {
    pub id: String,
    pub name: String,
    pub schedule_expr: String,
    pub prompt: String,
    pub target_dcc: Option<String>,
    pub enabled: bool,
    pub created_at: String,
    pub last_run_at: Option<String>,
    pub last_run_id: Option<String>,
    pub last_minute_key: Option<String>,
    pub run_count: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProactiveConfig {
    pub enabled: bool,
    #[serde(default = "default_true")]
    pub auto_on_delta: bool,
    #[serde(default = "default_true")]
    pub silent_when_ok: bool,
    pub interval_minutes: u64,
    pub quiet_start_hour: Option<u8>,
    pub quiet_end_hour: Option<u8>,
    pub last_pulse_at: Option<String>,
    pub last_run_id: Option<String>,
    #[serde(default)]
    pub last_delta: Option<String>,
    pub pulse_count: u64,
    #[serde(default)]
    pub silent_ok_count: u64,
}

impl Default for ProactiveConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            auto_on_delta: true,
            silent_when_ok: true,
            interval_minutes: 30,
            quiet_start_hour: Some(23),
            quiet_end_hour: Some(8),
            last_pulse_at: None,
            last_run_id: None,
            last_delta: None,
            pulse_count: 0,
            silent_ok_count: 0,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AutonomousTaskItem {
    pub id: String,
    pub title: String,
    pub goal: String,
    #[serde(default = "default_trigger_kind")]
    pub trigger_kind: String,
    #[serde(default = "default_pending_status")]
    pub status: String,
    #[serde(default = "default_normal_priority")]
    pub priority: String,
    #[serde(default)]
    pub origin_node_id: String,
    pub created_at: String,
    #[serde(default)]
    pub due_at: Option<String>,
    #[serde(default)]
    pub completed_at: Option<String>,
    #[serde(default)]
    pub last_run_id: Option<String>,
    #[serde(default)]
    pub last_result: Option<String>,
}

fn default_trigger_kind() -> String {
    "idle".to_string()
}

fn default_pending_status() -> String {
    "pending".to_string()
}

fn default_normal_priority() -> String {
    "normal".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct WorldSensorState {
    pub checked_at: String,
    pub live_dcc_signature: String,
    pub live_dcc_count: usize,
    pub memory_lines: usize,
    pub pending_autonomy_tasks: usize,
    pub last_delta: Option<String>,
    pub silent_heartbeat_count: u64,
}

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/api/v1/personal/{id}/timeline", get(get_timeline))
        .route("/api/v1/personal/{id}/runs", post(start_personal_run))
        .route(
            "/api/v1/personal/{id}/runs/{run_id}/steer",
            post(steer_personal_run),
        )
        .route("/api/v1/personal/{id}/lanes", get(list_personal_lanes))
        .route("/api/v1/personal/{id}/identity", put(put_personal_identity))
        .route("/api/v1/personal/{id}/memory", get(get_memory_overview))
        .route(
            "/api/v1/personal/{id}/memory/file",
            get(read_memory_file)
                .put(write_memory_file)
                .delete(delete_memory_file),
        )
        .route("/api/v1/personal/{id}/memory/update", post(update_memory))
        .route("/api/v1/personal/{id}/memory/recall", get(recall_endpoint))
        .route("/api/v1/personal/{id}/compact", post(compact_now))
        .route("/api/v1/personal/{id}/episodes/{ep_id}", delete(delete_episode))
        .route(
            "/api/v1/personal/{id}/schedules",
            get(list_personal_schedules).post(save_personal_schedule),
        )
        .route(
            "/api/v1/personal/{id}/schedules/{sched_id}/run",
            post(run_personal_schedule_now),
        )
        .route(
            "/api/v1/personal/{id}/schedules/{sched_id}",
            delete(delete_personal_schedule),
        )
        .route(
            "/api/v1/personal/{id}/autonomy/tasks",
            get(list_autonomy_tasks).post(save_autonomy_task),
        )
        .route(
            "/api/v1/personal/{id}/autonomy/tasks/{task_id}/run",
            post(run_autonomy_task_now),
        )
        .route(
            "/api/v1/personal/{id}/autonomy/tasks/{task_id}",
            delete(delete_autonomy_task),
        )
        .route(
            "/api/v1/personal/{id}/proactive",
            get(get_proactive_config).put(put_proactive_config),
        )
        .route(
            "/api/v1/personal/{id}/proactive/pulse",
            post(trigger_proactive_pulse),
        )
        .route("/api/v1/personal/{id}/traces", get(get_personal_traces))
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
    let base = personal_base_dir(state);
    let safe_id: String = agent_id
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_')
        .collect();
    let folder = if safe_id.is_empty() {
        "default".to_string()
    } else {
        safe_id
    };
    base.join(folder)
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
    if let Ok(mut f) = OpenOptions::new().create(true).append(true).open(local_trace) {
        let _ = f.write_all(line.as_bytes());
    }
    // Also mirror into shared parent `logs/trace.jsonl` so Studio Bridge & Agent debug tools read one unified stream
    if let Some(shared_logs) = root.parent().and_then(|p| p.parent()).map(|p| p.join("logs")) {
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

pub(crate) fn ensure_workspace_dirs(root: &FsPath) -> Result<(), ServerError> {
    fs::create_dir_all(root.join("memory").join("log"))
        .map_err(|e| ServerError::InvalidRequest(format!("personal workspace init failed: {e}")))?;

    let identity_md = root.join("IDENTITY.md");
    if !identity_md.exists() {
        atomic_write(
            &identity_md,
            "# IDENTITY.md\n\n- **Name**: Voxy\n- **Role**: 跨桌面端与 DCC 创作环境的个人 AI 伙伴 (Personal Agent)\n- **Character**: 沉稳、敏锐、懂制作管线与工程细节，先求证真实状态再给结论\n- **Vibe**: 简洁直接、无 AI 套话、结构化表达\n",
        )?;
    }

    let soul_md = root.join("SOUL.md");
    if !soul_md.exists() {
        atomic_write(
            &soul_md,
            "# SOUL.md\n\n## Core Operating Principles\n\n- **真实优先**：始终以当前回合实时探测到的 DCC-MCP Gateway 与工具输出为准，绝不把旧消息里的端口或缓存状态当成当前事实。\n- **主动分担**：在定时巡检与主动心跳（Proactive Pulse）中，提前发现场景异常、命名偏移或待跟进事项，并用简短可操作卡片汇报。\n- **克制排版**：使用清晰的 GFM 表格、列表、引用与代码块，不堆砌装饰性 Emoji。\n- **跨端一致**：无论用户在桌面端、Maya/Houdini 面板还是飞书/钉钉里对话，保持同一份人格与长期记忆。\n",
        )?;
    }

    let heartbeat_md = root.join("HEARTBEAT.md");
    if !heartbeat_md.exists() {
        atomic_write(
            &heartbeat_md,
            "# HEARTBEAT.md\n\n<!-- Voxy 主动心跳检查清单：当主动轮询触发时，按此清单快速检查并以精简摘要汇报 -->\n\n1. 调用 `inspect_live_scenes` 检查当前在线 DCC 实例是否有异常节点、零灯光或待保存场景。\n2. 回顾 `MEMORY.md` 中最近的待办约定或导出规范，给出 1-2 条简短可执行的下一步建议。\n",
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

pub(crate) fn atomic_write(path: &FsPath, content: &str) -> Result<(), ServerError> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)
            .map_err(|e| ServerError::InvalidRequest(format!("mkdir failed: {e}")))?;
    }
    let sanitized = redact_secrets(content);
    let tmp = path.with_extension(format!("tmp.{}", Uuid::new_v4().simple()));
    fs::write(&tmp, sanitized.as_bytes())
        .map_err(|e| ServerError::InvalidRequest(format!("write failed: {e}")))?;
    fs::rename(&tmp, path).map_err(|e| {
        let _ = fs::remove_file(&tmp);
        ServerError::InvalidRequest(format!("atomic rename failed: {e}"))
    })?;
    Ok(())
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

fn load_bounded_doc(root: &FsPath, filename: &str, max_bytes: usize) -> String {
    let Ok(raw) = fs::read_to_string(root.join(filename)) else {
        return String::new();
    };
    raw.chars().take(max_bytes).collect()
}

/// Append a dated note to `MEMORY.md` while strictly enforcing `MEMORY_MAX_LINES` & `MEMORY_MAX_BYTES`.
/// Oldest dated entries move to `memory/archive.md` BEFORE `MEMORY.md` is trimmed (zero loss).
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

    let mem_path = root.join("MEMORY.md");
    let existing = fs::read_to_string(&mem_path).unwrap_or_default();
    let mut lines: Vec<String> = existing.lines().map(str::to_string).collect();

    let normalized_new = clipped.to_lowercase();
    lines.retain(|l| !l.to_lowercase().contains(&normalized_new));
    lines.push(entry.clone());

    let mut archived: Vec<String> = Vec::new();
    while lines.len() > MEMORY_MAX_LINES
        || lines.iter().map(|l| l.len() + 1).sum::<usize>() > MEMORY_MAX_BYTES
    {
        let candidate_idx = lines[..lines.len().saturating_sub(1)]
            .iter()
            .position(|l| l.starts_with("- 20"));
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
        &format!("Saved fact from [{source_label}] into MEMORY.md ({}/{} lines)", gauge.lines, gauge.max_lines),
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
            super::federation::record_forget_tombstone(root, &kw);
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
    "Voxy".to_string()
}

pub fn sync_identity_name(root: &FsPath, desired_name: &str) -> Result<String, ServerError> {
    ensure_workspace_dirs(root)?;
    let clean_name = desired_name.trim();
    if clean_name.is_empty() {
        let current = fs::read_to_string(root.join("IDENTITY.md")).unwrap_or_default();
        return Ok(parse_identity_name(&current));
    }
    let path = root.join("IDENTITY.md");
    let current = fs::read_to_string(&path).unwrap_or_default();
    if parse_identity_name(&current) == clean_name {
        return Ok(clean_name.to_string());
    }
    let mut replaced = false;
    let mut lines: Vec<String> = current
        .lines()
        .map(|line| {
            if !replaced && line.trim_start().starts_with("- **Name**:") {
                replaced = true;
                format!("- **Name**: {clean_name}")
            } else {
                line.to_string()
            }
        })
        .collect();
    if !replaced {
        lines.insert(0, format!("- **Name**: {clean_name}"));
    }
    let updated = format!("{}\n", lines.join("\n").trim_end());
    atomic_write(&path, &updated)?;
    append_trace_event(
        root,
        "identity",
        "identity.renamed",
        &format!("Synchronized Personal Agent identity name to '{clean_name}'"),
        json!({ "name": clean_name }),
    );
    Ok(clean_name.to_string())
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

pub(crate) fn load_sensor_state(root: &FsPath) -> WorldSensorState {
    let p = root.join("heartbeat_state.json");
    fs::read_to_string(p)
        .ok()
        .and_then(|s| serde_json::from_str::<WorldSensorState>(&s).ok())
        .unwrap_or_default()
}

fn save_sensor_state(root: &FsPath, sensor: &WorldSensorState) -> Result<(), ServerError> {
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

fn load_schedules(root: &FsPath) -> Vec<PersonalScheduleItem> {
    let p = root.join("schedules.json");
    fs::read_to_string(p)
        .ok()
        .and_then(|s| serde_json::from_str::<Vec<PersonalScheduleItem>>(&s).ok())
        .unwrap_or_default()
}

fn save_schedules(root: &FsPath, items: &[PersonalScheduleItem]) -> Result<(), ServerError> {
    let p = root.join("schedules.json");
    let body = serde_json::to_string_pretty(items)?;
    atomic_write(&p, &body)
}

fn load_proactive_config(root: &FsPath) -> ProactiveConfig {
    let p = root.join("proactive.json");
    fs::read_to_string(p)
        .ok()
        .and_then(|s| serde_json::from_str::<ProactiveConfig>(&s).ok())
        .unwrap_or_default()
}

fn save_proactive_config(root: &FsPath, cfg: &ProactiveConfig) -> Result<(), ServerError> {
    let p = root.join("proactive.json");
    let body = serde_json::to_string_pretty(cfg)?;
    atomic_write(&p, &body)
}

fn extract_search_terms(query: &str) -> Vec<String> {
    let mut terms = Vec::new();
    for tok in query
        .split(|c: char| !c.is_alphanumeric() && c != '_' && c != '-' && c != '.')
        .filter(|s| s.chars().count() >= 2)
    {
        let low = tok.to_lowercase();
        if low.is_ascii() && low.len() >= 3 {
            terms.push(low);
        } else if !low.is_ascii() {
            let chars: Vec<char> = low.chars().collect();
            if chars.len() <= 6 {
                terms.push(low);
            } else {
                for win in chars.windows(2).take(14) {
                    terms.push(win.iter().collect());
                }
            }
        }
    }
    terms.sort();
    terms.dedup();
    terms
}

pub fn recall_passages(
    root: &FsPath,
    older_messages: &[MessageRecord],
    query: &str,
) -> Vec<String> {
    let terms = extract_search_terms(query);
    if terms.is_empty() {
        return Vec::new();
    }
    let mut scored: Vec<(usize, String)> = Vec::new();

    // 1. Search topic files (`memory/<topic>.md`) — including direct topic slug/title match!
    let q_low = query.to_lowercase();
    for topic in list_topics(root) {
        let full = root.join(&topic.path);
        let direct_topic_hit = q_low.contains(&topic.name.to_lowercase())
            || (!topic.title.is_empty() && q_low.contains(&topic.title.to_lowercase()));
        if let Ok(txt) = fs::read_to_string(full) {
            if direct_topic_hit {
                let snippet: String = txt.trim().chars().take(900).collect();
                scored.push((10, format!("[Topic {}] {}", topic.name, snippet)));
                continue;
            }
            for para in txt.split("\n\n") {
                let low = para.to_lowercase();
                let hits = terms.iter().filter(|t| low.contains(t.as_str())).count();
                if hits > 0 {
                    let snippet: String = para.trim().chars().take(650).collect();
                    scored.push((hits + 2, format!("[Topic {}] {}", topic.name, snippet)));
                }
            }
        }
    }

    // 2. Search `memory/archive.md` (guarantees overflow facts moved out of MEMORY.md are NEVER lost!)
    let archive_path = root.join("memory").join("archive.md");
    if let Ok(arch_txt) = fs::read_to_string(archive_path) {
        for line in arch_txt.lines().filter(|l| l.starts_with('-')) {
            let low = line.to_lowercase();
            let hits = terms.iter().filter(|t| low.contains(t.as_str())).count();
            if hits > 0 {
                scored.push((hits + 1, format!("[Archived Fact] {}", line.trim())));
            }
        }
    }

    // 3. Search recent Daily Episodic Logs (`memory/log/YYYY-MM-DD.md`, last 14 days)
    let log_dir = root.join("memory").join("log");
    if let Ok(entries) = fs::read_dir(&log_dir) {
        let mut log_files: Vec<PathBuf> = entries
            .flatten()
            .map(|e| e.path())
            .filter(|p| p.extension().and_then(|s| s.to_str()) == Some("md"))
            .collect();
        log_files.sort();
        log_files.reverse();
        for log_file in log_files.into_iter().take(14) {
            let day_stem = log_file
                .file_stem()
                .and_then(|s| s.to_str())
                .unwrap_or("log")
                .to_string();
            if let Ok(log_txt) = fs::read_to_string(&log_file) {
                for line in log_txt.lines().filter(|l| l.starts_with('-')) {
                    if line.contains("[HEARTBEAT_OK]") {
                        continue;
                    }
                    let low = line.to_lowercase();
                    let hits = terms.iter().filter(|t| low.contains(t.as_str())).count();
                    if hits >= 2 || (terms.len() == 1 && hits == 1) {
                        let snippet: String = line.trim().chars().take(420).collect();
                        scored.push((hits + 1, format!("[DailyLog {day_stem}] {snippet}")));
                    }
                }
            }
        }
    }

    // 4. Search compacted episodes
    for ep in load_episodes(root) {
        let low = ep.summary.to_lowercase();
        let hits = terms.iter().filter(|t| low.contains(t.as_str())).count();
        if hits > 0 {
            scored.push((
                hits,
                format!(
                    "[Episode {}] {}",
                    &ep.created_at[..10.min(ep.created_at.len())],
                    ep.summary
                ),
            ));
        }
    }

    // 5. Search older messages outside the active rolling tail window
    //    (with Recall-Loop Provenance Guard skipping silent proactive/autonomy ticks!)
    for (recency_rank, msg) in older_messages.iter().rev().take(400).enumerate() {
        let msg_app = msg
            .context
            .as_ref()
            .and_then(|c| c.get("app"))
            .and_then(Value::as_str)
            .unwrap_or("");
        if matches!(msg_app, "proactive" | "autonomy")
            || is_silent_heartbeat_reply(&msg.content)
            || msg.content.starts_with("[Proactive Check-in")
            || msg.content.starts_with("[Autonomous Task")
        {
            continue;
        }
        let low = msg.content.to_lowercase();
        let hits = terms.iter().filter(|t| low.contains(t.as_str())).count();
        if hits >= 2 || (terms.len() == 1 && hits == 1) {
            let recency_bonus = usize::from(recency_rank < 40);
            let snippet: String = msg.content.trim().chars().take(500).collect();
            let ts = msg.created_at.get(..16).unwrap_or(&msg.created_at);
            let origin_tag = msg
                .context
                .as_ref()
                .and_then(|c| c.pointer("/attrs/origin_node_label"))
                .and_then(Value::as_str)
                .map(|lbl| format!(" · node={lbl}"))
                .unwrap_or_default();
            scored.push((
                hits + recency_bonus,
                format!("[History {ts} · {}{origin_tag}] {snippet}", msg.role),
            ));
        }
    }

    scored.sort_by(|a, b| b.0.cmp(&a.0));
    let mut results = Vec::new();
    let mut used_chars = 0usize;
    for (_, text) in scored.into_iter().take(10) {
        if used_chars + text.len() > RECALL_MAX_CHARS {
            break;
        }
        used_chars += text.len();
        results.push(text);
    }
    results
}

fn summarize_slice_to_episode(slice: &[MessageRecord], reason: &str) -> EpisodeSummary {
    let start_seq = slice.first().map(|m| m.seq).unwrap_or(0);
    let end_seq = slice.last().map(|m| m.seq).unwrap_or(0);
    let mut highlights = Vec::new();
    for msg in slice.iter().rev().take(8).rev() {
        let clean = msg
            .content
            .lines()
            .map(str::trim)
            .filter(|l| {
                !l.is_empty()
                    && !l.starts_with("[Enabled Plugins")
                    && !l.starts_with("[Target Live DCC")
            })
            .collect::<Vec<_>>()
            .join(" ");
        if !clean.is_empty() {
            let clipped: String = clean.chars().take(160).collect();
            highlights.push(format!("{}: {}", msg.role, clipped));
        }
    }
    EpisodeSummary {
        id: format!("ep_{}_{}", start_seq, end_seq),
        start_seq,
        end_seq,
        created_at: now(),
        reason: reason.to_string(),
        summary: highlights.join(" | "),
    }
}

/// 5-Layer Personal-Agent Context Compiler (`IDENTITY.md` + `SOUL.md` + `MEMORY.md` + `Topic/Archive Recall` + `Episodes` + `Bounded Tail`).
pub fn compile_turn_context<'a>(
    state: &AppState,
    agent_id: &str,
    full_history: &'a [MessageRecord],
    user_prompt: &str,
) -> (&'a [MessageRecord], Option<String>, ContextAssemblyReceipt) {
    let root = workspace_root(state, agent_id);
    let _ = ensure_workspace_dirs(&root);

    let mut tail_start = full_history.len().saturating_sub(TAIL_WINDOW_MESSAGES);
    let mut acc_bytes = 0usize;
    for idx in (tail_start..full_history.len()).rev() {
        acc_bytes += full_history[idx].content.len();
        if acc_bytes > TAIL_WINDOW_MAX_BYTES && idx + 2 < full_history.len() {
            tail_start = idx + 1;
            break;
        }
    }

    let mut idle_boundary = false;
    if let Some(last_msg) = full_history.last() {
        if let Ok(last_dt) = chrono::DateTime::parse_from_rfc3339(&last_msg.created_at) {
            let elapsed = Utc::now().signed_duration_since(last_dt.with_timezone(&Utc));
            if elapsed.num_seconds() >= IDLE_EPISODE_GAP_SECONDS && full_history.len() > 6 {
                tail_start = full_history.len().saturating_sub(6);
                idle_boundary = true;
            }
        }
    }

    let older_slice = &full_history[..tail_start];
    let tail_slice = &full_history[tail_start..];
    let tail_bytes: usize = tail_slice.iter().map(|m| m.content.len()).sum();

    // Persist Stage-1 episode compaction summary if older messages rolled past the tail window
    let mut episodes = load_episodes(&root);
    let mut did_compact = false;
    if let Some(last_older) = older_slice.last() {
        let last_compacted_seq = episodes.last().map(|e| e.end_seq).unwrap_or(-1);
        if last_older.seq > last_compacted_seq {
            let uncompacted: Vec<MessageRecord> = older_slice
                .iter()
                .filter(|m| m.seq > last_compacted_seq)
                .cloned()
                .collect();
            if !uncompacted.is_empty() {
                let ep = summarize_slice_to_episode(
                    &uncompacted,
                    if idle_boundary {
                        "idle_sleep"
                    } else {
                        "window_roll"
                    },
                );
                episodes.push(ep);
                if episodes.len() > 40 {
                    episodes.drain(0..episodes.len() - 40);
                }
                let _ = save_episodes(&root, &episodes);
                did_compact = true;
            }
        }
    }

    let identity_md = load_bounded_doc(&root, "IDENTITY.md", 4_000);
    let soul_md = load_bounded_doc(&root, "SOUL.md", 6_000);
    let mem_md = load_bounded_memory_md(&root);
    let topics = list_topics(&root);
    let recalled = recall_passages(&root, older_slice, user_prompt);
    let recent_eps: Vec<&EpisodeSummary> = episodes.iter().rev().take(4).collect();

    let receipt = ContextAssemblyReceipt {
        identity_bytes: identity_md.len(),
        soul_bytes: soul_md.len(),
        memory_lines: mem_md.lines().count(),
        memory_bytes: mem_md.len(),
        topics_indexed: topics.len(),
        recalled_passages: recalled.len(),
        episodes_injected: recent_eps.len(),
        tail_messages: tail_slice.len(),
        tail_bytes,
        idle_compacted: did_compact,
    };

    append_trace_event(
        &root,
        "context",
        "personal.context.assembled",
        &format!(
            "Assembled 5-layer context: IDENTITY({}B) + SOUL({}B) + MEMORY({} lines) + Recall({} hits) + Episodes({}) + Tail({} msgs)",
            receipt.identity_bytes,
            receipt.soul_bytes,
            receipt.memory_lines,
            receipt.recalled_passages,
            receipt.episodes_injected,
            receipt.tail_messages
        ),
        serde_json::to_value(&receipt).unwrap_or(Value::Null),
    );

    let mut block = String::from(
        "[CueMesh 5-Layer Personal Agent Context — Shared Across Desktop, DCC Hosts, IM & Cloud Nodes]\n",
    );
    block.push_str(
        "CONTINUITY & LIVE-STATE GUARDRAIL: Historical conversation messages reflect past turns only. NEVER assume an old port/instance mentioned in history (such as a closed Blender :51091) is still online; ALWAYS rely on current-turn DCC-MCP Gateway tools (`inspect_live_scenes` / `list_live_dcc_sessions`) for live endpoints.\n",
    );
    block.push_str(
        "AUTONOMOUS PERSONAL AGENT CAPABILITY: Whenever you identify a concrete follow-up action you should monitor or complete autonomously later, you may append `[AUTONOMY_TASK: <concise title> | <concrete goal>]` at the end of your reply, or `[MEMORY_REMEMBER: <durable project fact>]` to persist a new long-term convention into MEMORY.md.\n\n",
    );

    let display_name = parse_identity_name(&identity_md);
    block.push_str(&super::federation::compile_continuity_layer(
        state,
        agent_id,
        &display_name,
    ));

    if !identity_md.trim().is_empty() {
        block.push_str("## Layer 0A · Identity (IDENTITY.md)\n");
        block.push_str(identity_md.trim());
        block.push_str("\n\n");
    }
    if !soul_md.trim().is_empty() {
        block.push_str("## Layer 0B · Soul & Principles (SOUL.md)\n");
        block.push_str(soul_md.trim());
        block.push_str("\n\n");
    }
    if !mem_md.trim().is_empty() {
        block.push_str("## Layer 1A · Curated Core Memory (MEMORY.md · <=200 lines)\n");
        block.push_str(mem_md.trim());
        block.push_str("\n\n");
    }

    let pending_tasks: Vec<AutonomousTaskItem> = load_autonomy_tasks(&root)
        .into_iter()
        .filter(|t| t.status == "pending" || t.status == "running")
        .take(10)
        .collect();
    if !pending_tasks.is_empty() {
        block.push_str("## Layer 1B · Active Self-Directed Autonomous Tasks\n");
        for at in &pending_tasks {
            block.push_str(&format!(
                "- `{}` [{}] **{}**: {}\n",
                at.id, at.trigger_kind, at.title, at.goal
            ));
        }
        block.push('\n');
    }
    if !topics.is_empty() {
        block.push_str("## Layer 2A · Topic Memory Files Index\n");
        for t in topics.iter().take(30) {
            block.push_str(&format!("- `{}`: {} — {}\n", t.path, t.title, t.description));
        }
        block.push('\n');
    }
    if !recalled.is_empty() {
        block.push_str("## Layer 2B · Auto-Recalled Topic, Archive & Historical Passages\n");
        for (i, r) in recalled.iter().enumerate() {
            block.push_str(&format!("{}. {}\n", i + 1, r));
        }
        block.push('\n');
    }
    if !recent_eps.is_empty() {
        block.push_str("## Layer 3 · Earlier Episode Rollouts\n");
        for ep in recent_eps.into_iter().rev() {
            block.push_str(&format!("- [{}] {}\n", ep.reason, ep.summary));
        }
        block.push('\n');
    }
    block.push_str("[End CueMesh 5-Layer Personal Agent Context]");

    (tail_slice, Some(block), receipt)
}

fn extract_bracket_directives(text: &str, tag: &str) -> Vec<String> {
    let prefix = format!("[{tag}:");
    let mut out = Vec::new();
    for line in text.lines() {
        let mut cursor = line;
        while let Some(idx) = cursor.find(&prefix) {
            let after = &cursor[idx + prefix.len()..];
            if let Some(end_idx) = after.find(']') {
                let payload = after[..end_idx].trim();
                if !payload.is_empty() {
                    out.push(payload.to_string());
                }
                cursor = &after[end_idx + 1..];
            } else {
                break;
            }
        }
    }
    out
}

pub fn record_turn_diary(
    state: &AppState,
    task: &TaskRecord,
    assistant_output: Option<&MessageRecord>,
) {
    let root = workspace_root(state, &task.agent_id);
    if ensure_workspace_dirs(&root).is_err() {
        return;
    }

    for line in task.prompt.lines() {
        let trimmed = line.trim();
        for prefix in [
            "记住：",
            "记住:",
            "请记住：",
            "请记住:",
            "Remember:",
            "remember:",
        ] {
            if let Some(rest) = trimmed.strip_prefix(prefix) {
                let _ = append_memory_fact(&root, rest, &task.source, None);
            }
        }
        for prefix in [
            "忘掉：",
            "忘掉:",
            "忘记：",
            "忘记:",
            "Forget:",
            "forget:",
        ] {
            if let Some(rest) = trimmed.strip_prefix(prefix) {
                let _ = forget_memory_keyword(&root, rest);
            }
        }
    }

    // Extract self-curated memory & autonomous follow-up directives emitted by the Personal Agent
    let mut created_autonomy_in_turn = false;
    let mut silent_heartbeat = false;
    if let Some(out_msg) = assistant_output {
        if (task.source == "proactive" || task.source == "autonomy")
            && is_silent_heartbeat_reply(&out_msg.content)
        {
            silent_heartbeat = true;
            let mut proactive = load_proactive_config(&root);
            proactive.silent_ok_count += 1;
            let _ = save_proactive_config(&root, &proactive);
            let mut sensor = load_sensor_state(&root);
            sensor.silent_heartbeat_count += 1;
            let _ = save_sensor_state(&root, &sensor);
            append_trace_event(
                &root,
                "proactive",
                "proactive.silent_heartbeat_ok",
                &format!("Silent [HEARTBEAT_OK] suppressed chat noise for run {}", task.id),
                json!({ "run_id": task.id, "source": task.source }),
            );
        }

        for fact in extract_bracket_directives(&out_msg.content, "MEMORY_REMEMBER") {
            let _ = append_memory_fact(&root, &fact, &format!("auto:{}", task.source), None);
        }

        let new_task_specs = extract_bracket_directives(&out_msg.content, "AUTONOMY_TASK");
        let done_task_specs = extract_bracket_directives(&out_msg.content, "AUTONOMY_DONE");
        if !new_task_specs.is_empty() || !done_task_specs.is_empty() || task.source == "autonomy" {
            let (node_id, _) = super::federation::local_node_identity(state, &task.agent_id);
            let mut items = load_autonomy_tasks(&root);
            let mut dirty = false;

            for spec in new_task_specs {
                let (title, goal) = match spec.split_once('|') {
                    Some((t, g)) => (t.trim(), g.trim()),
                    None => (spec.trim(), spec.trim()),
                };
                if title.is_empty() {
                    continue;
                }
                let dup = items.iter().any(|it| {
                    it.status == "pending" && it.title.eq_ignore_ascii_case(title)
                });
                if !dup {
                    let id = format!("auto_{}", &Uuid::new_v4().simple().to_string()[..10]);
                    items.insert(
                        0,
                        AutonomousTaskItem {
                            id: id.clone(),
                            title: title.chars().take(120).collect(),
                            goal: goal.chars().take(500).collect(),
                            trigger_kind: "idle".to_string(),
                            status: "pending".to_string(),
                            priority: "normal".to_string(),
                            origin_node_id: node_id.clone(),
                            created_at: now(),
                            due_at: None,
                            completed_at: None,
                            last_run_id: Some(task.id.clone()),
                            last_result: None,
                        },
                    );
                    created_autonomy_in_turn = true;
                    dirty = true;
                    append_trace_event(
                        &root,
                        "autonomy",
                        "autonomy.task_self_scheduled",
                        &format!("Personal Agent self-scheduled autonomous task '{title}'"),
                        json!({ "id": id, "title": title, "goal": goal }),
                    );
                }
            }

            for done_key in done_task_specs {
                let needle = done_key.to_lowercase();
                for it in &mut items {
                    if it.status != "completed"
                        && (it.id.to_lowercase() == needle
                            || it.title.to_lowercase().contains(&needle))
                    {
                        it.status = "completed".to_string();
                        it.completed_at = Some(now());
                        it.last_run_id = Some(task.id.clone());
                        dirty = true;
                    }
                }
            }

            if task.source == "autonomy" {
                let first_line: String = out_msg
                    .content
                    .lines()
                    .find(|l| !l.trim().is_empty())
                    .unwrap_or("completed")
                    .chars()
                    .take(180)
                    .collect();
                for it in &mut items {
                    if it.last_run_id.as_deref() == Some(task.id.as_str())
                        && it.status == "running"
                    {
                        it.status = "completed".to_string();
                        it.completed_at = Some(now());
                        it.last_result = Some(first_line.clone());
                        dirty = true;
                    }
                }
            }

            if dirty {
                let _ = save_autonomy_tasks(&root, &items);
            }
        }
    }

    // Auto-capture deferred follow-up cues from user messages when no explicit AUTONOMY_TASK was emitted
    if !created_autonomy_in_turn
        && !matches!(task.source.as_str(), "proactive" | "autonomy" | "schedule")
    {
        let prompt_low = task.prompt.to_lowercase();
        let has_deferred_cue = [
            "稍后帮我",
            "回头帮我",
            "晚点帮我",
            "空闲时帮我",
            "自动跟进",
            "follow up later",
            "when idle",
        ]
        .iter()
        .any(|cue| prompt_low.contains(cue));
        if has_deferred_cue {
            let (node_id, _) = super::federation::local_node_identity(state, &task.agent_id);
            let mut items = load_autonomy_tasks(&root);
            let clean_line = task
                .prompt
                .lines()
                .rev()
                .find(|l| !l.trim().is_empty())
                .unwrap_or(task.prompt.as_str())
                .trim();
            let title: String = clean_line.chars().take(72).collect();
            if !title.is_empty()
                && !items
                    .iter()
                    .any(|it| it.status == "pending" && it.title == title)
            {
                let id = format!("auto_{}", &Uuid::new_v4().simple().to_string()[..10]);
                items.insert(
                    0,
                    AutonomousTaskItem {
                        id: id.clone(),
                        title: title.clone(),
                        goal: clean_line.chars().take(360).collect(),
                        trigger_kind: "follow_up".to_string(),
                        status: "pending".to_string(),
                        priority: "normal".to_string(),
                        origin_node_id: node_id,
                        created_at: now(),
                        due_at: None,
                        completed_at: None,
                        last_run_id: None,
                        last_result: None,
                    },
                );
                let _ = save_autonomy_tasks(&root, &items);
                append_trace_event(
                    &root,
                    "autonomy",
                    "autonomy.follow_up_captured",
                    &format!("Captured deferred user follow-up task '{title}'"),
                    json!({ "id": id, "title": title }),
                );
            }
        }
    }

    if silent_heartbeat {
        return;
    }

    let day = Utc::now().format("%Y-%m-%d").to_string();
    let clock = Utc::now().format("%H:%M:%S").to_string();
    let log_path = root.join("memory").join("log").join(format!("{day}.md"));
    let mut log_text =
        fs::read_to_string(&log_path).unwrap_or_else(|_| format!("# Daily Log · {day}\n\n"));

    let summary_text = assistant_output
        .map(|m| {
            m.content
                .lines()
                .find(|l| !l.trim().is_empty() && !l.trim().starts_with('!'))
                .unwrap_or("completed")
                .chars()
                .take(180)
                .collect::<String>()
        })
        .unwrap_or_else(|| {
            task.last_error
                .clone()
                .unwrap_or_else(|| task.status.clone())
        });

    log_text.push_str(&format!(
        "- `{clock}` · source=`{}` · status=`{}` · {}\n",
        task.source,
        task.status,
        redact_secrets(&summary_text)
    ));
    let _ = atomic_write(&log_path, &log_text);

    append_trace_event(
        &root,
        "run",
        "personal.turn.completed",
        &format!("Turn {} finished with status={}", task.id, task.status),
        json!({
            "run_id": task.id,
            "source": task.source,
            "status": task.status,
            "summary": redact_secrets(&summary_text),
        }),
    );
}

// ============================================================================
// Native CueMesh Personal Agent Scheduler & Proactive Worker Loop
// ============================================================================

fn cron_field_matches(field: &str, value: u32) -> bool {
    let f = field.trim();
    if f == "*" {
        return true;
    }
    for part in f.split(',') {
        let part = part.trim();
        if let Some(step_str) = part.strip_prefix("*/") {
            if let Ok(step) = step_str.parse::<u32>() {
                if step > 0 && value % step == 0 {
                    return true;
                }
            }
            continue;
        }
        if let Some((start_s, end_s)) = part.split_once('-') {
            if let (Ok(s), Ok(e)) = (start_s.parse::<u32>(), end_s.parse::<u32>()) {
                if value >= s && value <= e {
                    return true;
                }
            }
            continue;
        }
        if let Ok(exact) = part.parse::<u32>() {
            if exact == value {
                return true;
            }
        }
    }
    false
}

pub fn matches_cron_5field(expr: &str, dt: &chrono::DateTime<Local>) -> bool {
    let parts: Vec<&str> = expr.split_whitespace().collect();
    if parts.len() != 5 {
        return false;
    }
    let minute = dt.minute();
    let hour = dt.hour();
    let dom = dt.day();
    let month = dt.month();
    let dow = dt.weekday().num_days_from_sunday();
    let dow_iso = if dow == 0 { 7 } else { dow };

    cron_field_matches(parts[0], minute)
        && cron_field_matches(parts[1], hour)
        && cron_field_matches(parts[2], dom)
        && cron_field_matches(parts[3], month)
        && (cron_field_matches(parts[4], dow) || cron_field_matches(parts[4], dow_iso))
}

fn is_in_quiet_hours(hour: u32, start: Option<u8>, end: Option<u8>) -> bool {
    let (Some(s), Some(e)) = (start, end) else {
        return false;
    };
    let s = s as u32;
    let e = e as u32;
    if s == e {
        return false;
    }
    if s < e {
        hour >= s && hour < e
    } else {
        hour >= s || hour < e
    }
}

static LAST_PERSONAL_TICK_MS: OnceLock<std::sync::Mutex<u128>> = OnceLock::new();

fn summarize_live_dcc_topology(instances: &[Value]) -> (String, usize) {
    if instances.is_empty() {
        return ("none".to_string(), 0);
    }
    let mut parts: Vec<String> = instances
        .iter()
        .filter_map(|inst| {
            let app = inst["dcc_type"].as_str()?;
            let docs: Vec<&str> = inst["documents"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .filter_map(|p| p.rsplit(['/', '\\']).next())
                .filter(|n| !n.is_empty())
                .collect();
            if docs.is_empty() {
                Some(format!("{app}:untitled"))
            } else {
                Some(format!("{app}:{}", docs.join(",")))
            }
        })
        .collect();
    parts.sort();
    (parts.join(" | "), instances.len())
}

pub async fn tick_scheduler(state: &AppState) {
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0);
    {
        let mtx = LAST_PERSONAL_TICK_MS.get_or_init(|| std::sync::Mutex::new(0));
        let mut guard = mtx.lock().unwrap();
        // Throttle personal scheduler evaluation to once every 10 seconds inside the 500ms task loop
        if now_ms.saturating_sub(*guard) < 10_000 {
            return;
        }
        *guard = now_ms;
    }

    let base = personal_base_dir(state);
    let Ok(entries) = fs::read_dir(&base) else {
        return;
    };

    // Zero-LLM World-Sensor Probe (parameterized across all DCC-MCP hosts)
    let live_dccs = state
        .dcc_mcp_adapter
        .live_instances()
        .await
        .unwrap_or_default();
    let (live_dcc_signature, live_dcc_count) = summarize_live_dcc_topology(&live_dccs);
    let all_tasks = state.store.list_tasks().await.unwrap_or_default();

    let local_now = Local::now();
    let minute_key = local_now.format("%Y-%m-%d %H:%M").to_string();

    for entry in entries.flatten() {
        let root = entry.path();
        if !root.is_dir() {
            continue;
        }
        let Some(agent_id) = root.file_name().and_then(|s| s.to_str()).map(str::to_string) else {
            continue;
        };
        if agent_id == "logs" {
            continue;
        }
        // Only tick agents currently registered in CueMesh directory
        let Ok(dir) = custom_agents::for_agent(state, &agent_id).await else {
            continue;
        };
        if dir.agent(&agent_id).is_err() {
            continue;
        }

        let sid = personal_session_id(&agent_id);
        let mut session_busy = all_tasks.iter().any(|t| {
            t.session_id.as_deref() == Some(sid.as_str())
                && matches!(t.status.as_str(), "queued" | "running")
        });

        // 0. Update World-Sensor state (`heartbeat_state.json`) & detect genuine environment deltas
        let prev_sensor = load_sensor_state(&root);
        let autonomy_items = load_autonomy_tasks(&root);
        let pending_autonomy = autonomy_items
            .iter()
            .filter(|t| t.status == "pending")
            .count();
        let mem_lines = fs::read_to_string(root.join("MEMORY.md"))
            .map(|s| s.lines().count())
            .unwrap_or(0);
        let detected_delta = if !prev_sensor.checked_at.is_empty()
            && prev_sensor.live_dcc_signature != live_dcc_signature
        {
            Some(format!(
                "dcc_topology: {} -> {}",
                prev_sensor.live_dcc_signature, live_dcc_signature
            ))
        } else {
            None
        };
        let next_sensor = WorldSensorState {
            checked_at: now(),
            live_dcc_signature: live_dcc_signature.clone(),
            live_dcc_count,
            memory_lines: mem_lines,
            pending_autonomy_tasks: pending_autonomy,
            last_delta: detected_delta.clone().or(prev_sensor.last_delta),
            silent_heartbeat_count: prev_sensor.silent_heartbeat_count,
        };
        let _ = save_sensor_state(&root, &next_sensor);

        // 1. Evaluate native Personal Cron schedules (`schedules.json`)
        let mut schedules = load_schedules(&root);
        let mut schedules_dirty = false;
        for sched in &mut schedules {
            if !sched.enabled {
                continue;
            }
            if sched.last_minute_key.as_deref() == Some(minute_key.as_str()) {
                continue;
            }
            if matches_cron_5field(&sched.schedule_expr, &local_now) {
                sched.last_minute_key = Some(minute_key.clone());
                if let Ok(session) = ensure_personal_session(state, &agent_id).await {
                    let prompt = format!(
                        "[Scheduled Task · {} ({})]\n{}",
                        sched.name, sched.schedule_expr, sched.prompt
                    );
                    if let Ok(task) = enqueue_turn(
                        state,
                        &session,
                        TurnRequest {
                            content: &prompt,
                            context: Some(json!({
                                "kind": "runtime",
                                "app": "schedule",
                                "attrs": { "schedule_id": sched.id, "schedule_name": sched.name }
                            })),
                            source: "schedule",
                            key: None,
                            options: Default::default(),
                            thread_id: None,
                            max_attempts: 1,
                            run_after: None,
                        },
                    )
                    .await
                    {
                        sched.last_run_at = Some(now());
                        sched.last_run_id = Some(task.id.clone());
                        sched.run_count += 1;
                        schedules_dirty = true;
                        session_busy = true;
                        append_trace_event(
                            &root,
                            "scheduler",
                            "schedule.dispatched",
                            &format!("Dispatched scheduled task '{}' -> run {}", sched.name, task.id),
                            json!({ "schedule_id": sched.id, "run_id": task.id }),
                        );
                    }
                }
            }
        }
        if schedules_dirty {
            let _ = save_schedules(&root, &schedules);
        }

        // 2. Measure session idle duration & evaluate Background Idle Sleep-Consolidation (`>= 30 min` idle)
        let mut session_idle_secs: i64 = 3600;
        if let Ok(messages) = state.store.list_messages(&sid).await {
            if let Some(last_msg) = messages.last() {
                if let Ok(last_dt) = chrono::DateTime::parse_from_rfc3339(&last_msg.created_at) {
                    session_idle_secs = Utc::now()
                        .signed_duration_since(last_dt.with_timezone(&Utc))
                        .num_seconds();
                }
            }
            if messages.len() > 6 && session_idle_secs >= IDLE_EPISODE_GAP_SECONDS {
                let mut episodes = load_episodes(&root);
                let cutoff = messages.len().saturating_sub(6);
                let last_seq = episodes.last().map(|e| e.end_seq).unwrap_or(-1);
                let uncompacted: Vec<MessageRecord> = messages[..cutoff]
                    .iter()
                    .filter(|m| m.seq > last_seq)
                    .cloned()
                    .collect();
                if !uncompacted.is_empty() {
                    let ep = summarize_slice_to_episode(&uncompacted, "idle_sleep_worker");
                    episodes.push(ep.clone());
                    let _ = save_episodes(&root, &episodes);
                    append_trace_event(
                        &root,
                        "memory",
                        "memory.idle_sleep_compacted",
                        &format!(
                            "Background worker compacted {} idle messages into {}",
                            uncompacted.len(),
                            ep.id
                        ),
                        json!({ "episode_id": ep.id, "messages": uncompacted.len() }),
                    );
                }
            }
        }

        let mut proactive = load_proactive_config(&root);
        let in_quiet = is_in_quiet_hours(
            local_now.hour(),
            proactive.quiet_start_hour,
            proactive.quiet_end_hour,
        );

        // 3. Self-Directed Autonomous Task Execution (`autonomy_tasks.json`)
        if !session_busy && !in_quiet && session_idle_secs >= 45 {
            let now_utc = Utc::now();
            if let Some(due_task) = autonomy_items.iter().find(|it| {
                if it.status != "pending" {
                    return false;
                }
                if it.trigger_kind == "dcc_online" && live_dcc_count == 0 {
                    return false;
                }
                match it.due_at.as_deref() {
                    Some(ts) => chrono::DateTime::parse_from_rfc3339(ts)
                        .map(|dt| now_utc >= dt.with_timezone(&Utc))
                        .unwrap_or(true),
                    None => true,
                }
            }) {
                if dispatch_autonomy_task_inner(state, &agent_id, &due_task.id)
                    .await
                    .is_ok()
                {
                    session_busy = true;
                }
            }
        }

        // 4. Evaluate Proactive Heartbeat & World-Delta Trigger (`proactive.json` + `HEARTBEAT.md`)
        if !session_busy && proactive.enabled && !in_quiet {
            let mins_since_last = proactive
                .last_pulse_at
                .as_deref()
                .and_then(|ts| chrono::DateTime::parse_from_rfc3339(ts).ok())
                .map(|dt| {
                    Utc::now()
                        .signed_duration_since(dt.with_timezone(&Utc))
                        .num_minutes()
                });

            if let Some(ref delta_desc) = detected_delta {
                proactive.last_delta = Some(delta_desc.clone());
                let _ = save_proactive_config(&root, &proactive);
                if proactive.auto_on_delta
                    && session_idle_secs >= 90
                    && mins_since_last.unwrap_or(999) >= 3
                {
                    let _ =
                        dispatch_proactive_pulse_inner(state, &agent_id, &format!("world_delta:{delta_desc}"))
                            .await;
                    session_busy = true;
                }
            }

            if !session_busy && proactive.interval_minutes >= 5 {
                let due = match mins_since_last {
                    Some(mins) => mins >= proactive.interval_minutes as i64,
                    None => {
                        proactive.last_pulse_at = Some(now());
                        let _ = save_proactive_config(&root, &proactive);
                        false
                    }
                };
                if due && session_idle_secs >= 60 {
                    let _ = dispatch_proactive_pulse_inner(state, &agent_id, "auto_heartbeat").await;
                }
            }
        }

        // 5. Background Local-First <-> Cloud Federation Auto-Sync
        super::federation::tick_auto_sync(state, &agent_id).await;
    }
}

async fn dispatch_autonomy_task_inner(
    state: &AppState,
    agent_id: &str,
    task_id: &str,
) -> Result<TaskRecord, ServerError> {
    let root = workspace_root(state, agent_id);
    ensure_workspace_dirs(&root)?;
    let mut items = load_autonomy_tasks(&root);
    let Some(idx) = items.iter().position(|t| t.id == task_id) else {
        return Err(ServerError::NotFound(task_id.to_string()));
    };
    let item = items[idx].clone();
    let session = ensure_personal_session(state, agent_id).await?;
    let sensor = load_sensor_state(&root);
    let prompt = format!(
        "[Self-Directed Autonomous Execution · {}]\n\
- Task ID: `{}`\n\
- Goal: {}\n\
- Live DCC Environment: {} ({} host(s) online)\n\n\
请作为用户的 Personal Agent 自主推进该待办目标（先通过只读探测确认当前真实环境或记忆，不执行未经授权的破坏性写操作）。\n\
完成后给出精简可操作的进展汇报，并在末尾附上 `[AUTONOMY_DONE: {}]`；若当前条件尚不具备无需打扰用户，仅回复 `[HEARTBEAT_OK]`。",
        item.title, item.id, item.goal, sensor.live_dcc_signature, sensor.live_dcc_count, item.id
    );
    let run_task = enqueue_turn(
        state,
        &session,
        TurnRequest {
            content: &prompt,
            context: Some(json!({
                "kind": "runtime",
                "app": "autonomy",
                "attrs": { "autonomy_task_id": item.id, "autonomy_title": item.title }
            })),
            source: "autonomy",
            key: None,
            options: Default::default(),
            thread_id: Some(format!("{}:lane:bg_autonomy", session.id)),
            max_attempts: 1,
            run_after: None,
        },
    )
    .await?;

    items[idx].status = "running".to_string();
    items[idx].last_run_id = Some(run_task.id.clone());
    save_autonomy_tasks(&root, &items)?;
    append_trace_event(
        &root,
        "autonomy",
        "autonomy.task_dispatched",
        &format!("Dispatched autonomous task '{}' -> run {}", item.title, run_task.id),
        json!({ "autonomy_task_id": item.id, "run_id": run_task.id }),
    );
    Ok(run_task)
}

async fn dispatch_proactive_pulse_inner(
    state: &AppState,
    agent_id: &str,
    trigger_reason: &str,
) -> Result<TaskRecord, ServerError> {
    let session = ensure_personal_session(state, agent_id).await?;
    let root = workspace_root(state, agent_id);
    ensure_workspace_dirs(&root)?;
    let heartbeat = load_bounded_doc(&root, "HEARTBEAT.md", 3_500);
    let sensor = load_sensor_state(&root);
    let proactive_cfg = load_proactive_config(&root);
    let pending_tasks: Vec<String> = load_autonomy_tasks(&root)
        .into_iter()
        .filter(|t| t.status == "pending")
        .take(5)
        .map(|t| format!("- `{}`: {} ({})", t.id, t.title, t.goal))
        .collect();
    let pending_block = if pending_tasks.is_empty() {
        "（当前无挂起的自主待办）".to_string()
    } else {
        pending_tasks.join("\n")
    };
    let is_manual = trigger_reason.contains("manual");
    let silent_instruction = if !is_manual && proactive_cfg.silent_when_ok {
        "重要静默规则：如果当前没有任何新变化、异常或值得打扰用户的价值事项，请**仅回复 `[HEARTBEAT_OK]`**（系统会自动静默折叠，绝不刷屏打扰用户）；只有在确实发现环境新变化、异常或有价值建议时，才输出不超过 120 字的精简状态简报。若发现值得后续空闲跟进的子事项，可在末尾附 `[AUTONOMY_TASK: 标题 | 目标]`。"
    } else {
        "请向用户发送一条精简、温暖且言之有物的主动状态简报（不超过 120 字，附 1-2 个关键真实指标或下一步建议）。若发现值得后续空闲跟进的子事项，可在末尾附 `[AUTONOMY_TASK: 标题 | 目标]`。"
    };

    let prompt = format!(
        "[Proactive Check-in · {trigger_reason}]\n\
- World Sensor Snapshot: live_dcc=`{}` ({} online), memory_lines={}\n\
- Pending Autonomous Tasks:\n{pending_block}\n\n\
{silent_instruction}\n\n\
{heartbeat}",
        sensor.live_dcc_signature, sensor.live_dcc_count, sensor.memory_lines
    );
    let task = enqueue_turn(
        state,
        &session,
        TurnRequest {
            content: &prompt,
            context: Some(json!({
                "kind": "runtime",
                "app": "proactive",
                "attrs": { "reason": trigger_reason }
            })),
            source: "proactive",
            key: None,
            options: Default::default(),
            thread_id: Some(format!("{}:lane:bg_proactive", session.id)),
            max_attempts: 1,
            run_after: None,
        },
    )
    .await?;

    let mut proactive = load_proactive_config(&root);
    proactive.last_pulse_at = Some(now());
    proactive.last_run_id = Some(task.id.clone());
    proactive.pulse_count += 1;
    let _ = save_proactive_config(&root, &proactive);

    append_trace_event(
        &root,
        "proactive",
        "proactive.pulse_dispatched",
        &format!("Dispatched proactive check-in ({trigger_reason}) -> run {}", task.id),
        json!({ "reason": trigger_reason, "run_id": task.id }),
    );
    Ok(task)
}

// ============================================================================
// HTTP Handlers for `/api/v1/personal/{id}/...`
// ============================================================================

pub(crate) async fn ensure_personal_session(
    state: &AppState,
    agent_id: &str,
) -> Result<SessionRecord, ServerError> {
    let directory = custom_agents::for_agent(state, agent_id).await?;
    directory.agent(agent_id)?;
    let sid = personal_session_id(agent_id);
    if let Some(existing) = state.store.get_session(&sid).await? {
        return Ok(existing);
    }
    let timestamp = now();
    let session = SessionRecord {
        id: sid,
        agent_id: agent_id.to_string(),
        status: "open".to_string(),
        created_at: timestamp.clone(),
        updated_at: timestamp,
        closed_at: None,
    };
    state.store.upsert_session(&session).await?;
    Ok(session)
}

#[derive(Deserialize, Default)]
struct TimelineQuery {
    limit: Option<usize>,
    before_seq: Option<i64>,
}

async fn get_timeline(
    State(state): State<AppState>,
    Path(agent_id): Path<String>,
    Query(query): Query<TimelineQuery>,
) -> Result<Json<Value>, ServerError> {
    let session = ensure_personal_session(&state, &agent_id).await?;
    let event_cursor = state.store.event_cursor(&session.id).await?;
    let all_messages = state.store.list_messages(&session.id).await?;

    // Hide silent `[HEARTBEAT_OK]` background turn pairs AND in-flight background sensor prompts
    // (before assistant decides whether to reply `[HEARTBEAT_OK]` or surface an actionable alert)
    let all_ids: std::collections::HashSet<&str> =
        all_messages.iter().map(|m| m.id.as_str()).collect();
    let mut silent_ids = std::collections::HashSet::new();
    for m in &all_messages {
        if m.role == "assistant" && is_silent_heartbeat_reply(&m.content) {
            silent_ids.insert(m.id.clone());
            if let Some(run_id) = m
                .id
                .strip_prefix("msg_")
                .and_then(|s| s.strip_suffix("_assistant"))
            {
                silent_ids.insert(format!("msg_{run_id}_user"));
            }
        } else if m.role == "user" {
            let app = m
                .context
                .as_ref()
                .and_then(|c| c.get("app"))
                .and_then(Value::as_str)
                .unwrap_or("");
            if matches!(app, "proactive" | "autonomy") {
                if let Some(run_id) = m
                    .id
                    .strip_prefix("msg_")
                    .and_then(|s| s.strip_suffix("_user"))
                {
                    let assistant_msg_id = format!("msg_{run_id}_assistant");
                    if !all_ids.contains(assistant_msg_id.as_str()) {
                        silent_ids.insert(m.id.clone());
                    }
                }
            }
        }
    }

    let visible: Vec<&MessageRecord> = all_messages
        .iter()
        .filter(|m| !silent_ids.contains(&m.id))
        .collect();

    let filtered: Vec<&MessageRecord> = match query.before_seq {
        Some(before) => visible.into_iter().filter(|m| m.seq < before).collect(),
        None => visible,
    };
    let limit = query.limit.unwrap_or(60).clamp(1, 300);
    let start = filtered.len().saturating_sub(limit);
    let page: Vec<&MessageRecord> = filtered[start..].to_vec();
    let has_more = start > 0;
    let earliest_seq = page.first().map(|m| m.seq);

    let root = workspace_root(&state, &agent_id);
    let _ = ensure_workspace_dirs(&root);
    let raw_mem = fs::read_to_string(root.join("MEMORY.md")).unwrap_or_default();
    let identity_md = fs::read_to_string(root.join("IDENTITY.md")).unwrap_or_default();
    let gauge = compute_gauge(&raw_mem);
    let episodes = load_episodes(&root);

    Ok(Json(json!({
        "agent_id": agent_id,
        "identity_name": parse_identity_name(&identity_md),
        "session": session,
        "messages": page,
        "total_messages": all_messages.len().saturating_sub(silent_ids.len()),
        "has_more": has_more,
        "earliest_seq": earliest_seq,
        "event_cursor": event_cursor,
        "episodes": episodes,
        "memory_gauge": gauge,
    })))
}

#[derive(Deserialize)]
struct PersonalRunRequest {
    content: String,
    #[serde(default = "default_personal_source")]
    source: String,
    /// Optional lane hint: `"auto"` (default — auto-promotes to parallel lane if current surface is busy),
    /// `"parallel"` / `"worker"` (explicit background worker lane), or `"serial"` (strict queue on surface).
    lane: Option<String>,
    /// Optional DCC instance lock key (e.g. `"maya"` or `"maya:pid-1234"`) so concurrent workers never mutate the same DCC host simultaneously.
    dcc_lock: Option<String>,
    parent_run_id: Option<String>,
    context: Option<Value>,
    #[serde(default)]
    options: run_options::RunOptions,
}

fn default_personal_source() -> String {
    "desktop".to_string()
}

fn infer_dcc_lock(source: &str, context: Option<&Value>, explicit: Option<&str>) -> Option<String> {
    if let Some(exp) = explicit.map(str::trim).filter(|s| !s.is_empty()) {
        return Some(exp.to_lowercase());
    }
    if let Some(ctx) = context {
        if let Some(lock) = ctx
            .pointer("/attrs/dcc_lock")
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
        {
            return Some(lock.trim().to_lowercase());
        }
        if let Some(refs) = ctx.pointer("/attrs/dcc_refs").and_then(Value::as_array) {
            if let Some(first_dcc) = refs.first().and_then(Value::as_str).filter(|s| !s.is_empty())
            {
                return Some(first_dcc.trim().to_lowercase());
            }
        }
        if ctx.get("kind").and_then(Value::as_str) == Some("dcc") {
            if let Some(gw) = ctx
                .pointer("/attrs/gateway_session")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
            {
                return Some(format!("dcc:{gw}"));
            }
            if let Some(app) = ctx.get("app").and_then(Value::as_str).filter(|s| !s.is_empty()) {
                return Some(app.trim().to_lowercase());
            }
        }
    }
    if matches!(
        source,
        "maya" | "houdini" | "blender" | "unreal" | "3dsmax" | "nuke" | "krita" | "photoshop"
    ) {
        return Some(source.to_string());
    }
    None
}

async fn start_personal_run(
    State(state): State<AppState>,
    Path(agent_id): Path<String>,
    headers: HeaderMap,
    Json(req): Json<PersonalRunRequest>,
) -> Result<(StatusCode, Json<Value>), ServerError> {
    let session = ensure_personal_session(&state, &agent_id).await?;
    let source_clean: String = req
        .source
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_')
        .take(32)
        .collect();
    let effective_source = if source_clean.is_empty() {
        "desktop"
    } else {
        source_clean.as_str()
    };

    let root = workspace_root(&state, &agent_id);
    let _ = ensure_workspace_dirs(&root);
    for line in req.content.lines() {
        let trimmed = line.trim();
        for prefix in [
            "记住：",
            "记住:",
            "请记住：",
            "请记住:",
            "Remember:",
            "remember:",
        ] {
            if let Some(rest) = trimmed.strip_prefix(prefix) {
                let _ = append_memory_fact(&root, rest, effective_source, None);
            }
        }
        for prefix in [
            "忘掉：",
            "忘掉:",
            "忘记：",
            "忘记:",
            "Forget:",
            "forget:",
        ] {
            if let Some(rest) = trimmed.strip_prefix(prefix) {
                let _ = forget_memory_keyword(&root, rest);
            }
        }
    }

    let default_kind = match effective_source {
        "maya" | "houdini" | "blender" | "unreal" | "3dsmax" | "nuke" => "dcc",
        "feishu" | "dingtalk" | "wecom" | "im" => "channel",
        "schedule" | "proactive" | "autonomy" => "runtime",
        _ => "other",
    };

    // Multi-Lane Shared-Brain Allocation:
    // 1. Different surfaces (`maya` AuroraView vs `desktop` vs `feishu` vs `autonomy`) ALWAYS get separate default lanes (`personal_<id>:lane:<source>`) so Maya & Desktop never block each other!
    // 2. When a user sends a new message on the SAME surface while a task is already active (`lane != "serial"`), auto-promote to a fresh concurrent interactive/worker lane so Front-Desk interaction stays sub-second and never deadlocks behind a 2-minute research task!
    let lane_mode = req.lane.as_deref().unwrap_or("auto").trim();
    let base_surface_lane = format!("{}:lane:{effective_source}", session.id);
    let resolved_lane_id = if matches!(lane_mode, "parallel" | "worker" | "frontdesk") {
        format!(
            "{}:lane:{}_{}",
            session.id,
            lane_mode,
            &Uuid::new_v4().simple().to_string()[..8]
        )
    } else if lane_mode == "serial" {
        base_surface_lane
    } else {
        let surface_busy = state
            .store
            .list_tasks()
            .await
            .unwrap_or_default()
            .iter()
            .any(|t| {
                t.session_id.as_deref() == Some(session.id.as_str())
                    && t.thread_id.as_deref() == Some(base_surface_lane.as_str())
                    && matches!(t.status.as_str(), "queued" | "running")
            });
        if surface_busy {
            format!(
                "{}:lane:live_{}",
                session.id,
                &Uuid::new_v4().simple().to_string()[..8]
            )
        } else {
            base_surface_lane
        }
    };

    let computed_dcc_lock =
        infer_dcc_lock(effective_source, req.context.as_ref(), req.dcc_lock.as_deref());
    let (local_node_id, local_node_label) =
        super::federation::local_node_identity(&state, &agent_id);
    let enriched_context = match req.context {
        Some(Value::Object(mut map)) => {
            let valid_kind = matches!(
                map.get("kind").and_then(Value::as_str),
                Some("dcc" | "channel" | "runtime" | "browser" | "shell" | "other")
            );
            if !valid_kind {
                map.insert("kind".to_string(), json!(default_kind));
            }
            if map
                .get("app")
                .and_then(Value::as_str)
                .is_none_or(|s| s.trim().is_empty())
            {
                map.insert("app".to_string(), json!(effective_source));
            }
            let attrs = map
                .entry("attrs".to_string())
                .or_insert_with(|| json!({}));
            if let Some(attr_obj) = attrs.as_object_mut() {
                attr_obj
                    .entry("origin_node_id".to_string())
                    .or_insert_with(|| json!(local_node_id));
                attr_obj
                    .entry("origin_node_label".to_string())
                    .or_insert_with(|| json!(local_node_label));
                attr_obj.insert("lane_id".to_string(), json!(resolved_lane_id));
                if let Some(ref lock_key) = computed_dcc_lock {
                    attr_obj.insert("dcc_lock".to_string(), json!(lock_key));
                }
                if let Some(ref parent) = req.parent_run_id {
                    attr_obj.insert("parent_run_id".to_string(), json!(parent));
                }
            }
            Some(Value::Object(map))
        }
        _ => {
            let mut attrs = serde_json::Map::new();
            attrs.insert("origin_node_id".to_string(), json!(local_node_id));
            attrs.insert("origin_node_label".to_string(), json!(local_node_label));
            attrs.insert("lane_id".to_string(), json!(resolved_lane_id));
            if let Some(ref lock_key) = computed_dcc_lock {
                attrs.insert("dcc_lock".to_string(), json!(lock_key));
            }
            if let Some(ref parent) = req.parent_run_id {
                attrs.insert("parent_run_id".to_string(), json!(parent));
            }
            Some(json!({
                "kind": default_kind,
                "app": effective_source,
                "attrs": Value::Object(attrs),
            }))
        }
    };

    let task = enqueue_turn(
        &state,
        &session,
        TurnRequest {
            content: &req.content,
            context: enriched_context,
            source: effective_source,
            key: conversations::request_key(&headers)?,
            options: req.options,
            thread_id: Some(resolved_lane_id.clone()),
            max_attempts: 1,
            run_after: None,
        },
    )
    .await?;

    append_trace_event(
        &root,
        "run",
        "personal.run.started",
        &format!(
            "Started personal run {} (source={effective_source}, lane={resolved_lane_id})",
            task.id
        ),
        json!({
            "run_id": task.id,
            "source": effective_source,
            "lane_id": resolved_lane_id,
            "dcc_lock": computed_dcc_lock,
        }),
    );

    let mut run_val = conversations::prompt_run(&task);
    run_val["personal_session_id"] = json!(session.id);
    run_val["lane_id"] = json!(resolved_lane_id);
    run_val["dcc_lock"] = json!(computed_dcc_lock);
    Ok((StatusCode::ACCEPTED, Json(run_val)))
}

async fn list_personal_lanes(
    State(state): State<AppState>,
    Path(agent_id): Path<String>,
) -> Result<Json<Value>, ServerError> {
    let session = ensure_personal_session(&state, &agent_id).await?;
    let all_tasks = state.store.list_tasks().await?;
    let mut active_lanes = Vec::new();
    let mut recent_lanes = Vec::new();

    for t in all_tasks
        .into_iter()
        .filter(|t| t.session_id.as_deref() == Some(session.id.as_str()))
    {
        let preview: String = t
            .prompt
            .lines()
            .find(|l| !l.trim().is_empty())
            .unwrap_or("")
            .chars()
            .take(88)
            .collect();
        let dcc_lock = t
            .context
            .as_ref()
            .and_then(|c| c.pointer("/attrs/dcc_lock"))
            .and_then(Value::as_str)
            .map(str::to_string);
        let item = json!({
            "run_id": t.id,
            "lane_id": t.thread_id.clone().unwrap_or_else(|| session.id.clone()),
            "source": t.source,
            "status": t.status,
            "prompt_preview": preview,
            "dcc_lock": dcc_lock,
            "created_at": t.created_at,
            "updated_at": t.updated_at,
            "completed_at": t.completed_at,
        });
        if matches!(t.status.as_str(), "queued" | "running" | "retry_wait") {
            active_lanes.push(item);
        } else if recent_lanes.len() < 12 {
            recent_lanes.push(item);
        }
    }

    Ok(Json(json!({
        "agent_id": agent_id,
        "session_id": session.id,
        "active": active_lanes,
        "recent": recent_lanes,
    })))
}

#[derive(Deserialize)]
struct SteerPersonalRunRequest {
    note: String,
    /// `"steer"` keeps the background worker running while spawning an immediate interactive steering/adjustment response;
    /// `"preempt"` cancels the running lane and immediately restarts with the updated course-corrected goal.
    #[serde(default = "default_steer_mode")]
    mode: String,
    #[serde(default = "default_personal_source")]
    source: String,
    #[serde(default)]
    options: run_options::RunOptions,
}

fn default_steer_mode() -> String {
    "preempt".to_string()
}

async fn steer_personal_run(
    State(state): State<AppState>,
    Path((agent_id, run_id)): Path<(String, String)>,
    Json(req): Json<SteerPersonalRunRequest>,
) -> Result<(StatusCode, Json<Value>), ServerError> {
    if req.note.trim().is_empty() {
        return Err(ServerError::InvalidRequest(
            "steer note cannot be empty".into(),
        ));
    }
    let session = ensure_personal_session(&state, &agent_id).await?;
    let target_task = state
        .store
        .get_task(&run_id)
        .await?
        .ok_or_else(|| ServerError::NotFound(run_id.clone()))?;
    let original_preview: String = target_task.prompt.chars().take(360).collect();

    let mut cancelled_previous = false;
    if req.mode == "preempt" && !terminal(&target_task.status) {
        let _ = request_cancel(&state, &run_id).await;
        cancelled_previous = true;
    }

    let steered_prompt = if cancelled_previous {
        format!(
            "[实时插话纠偏 · 接续已中断任务 {run_id}]\n原任务目标：{original_preview}\n\n用户最新实时调整指令：{}\n\n请立即按最新调整后的方向推进，并先给出一句简明的纠偏反馈与建议。",
            req.note.trim()
        )
    } else {
        format!(
            "[并行实时沟通 · 后台任务 {run_id} 仍在运行]\n后台正在执行：{original_preview}\n\n用户实时插话：{}\n\n请在不阻塞后台任务的前提下，立即回应用户的最新想法并提供可操作建议。",
            req.note.trim()
        )
    };

    let new_lane = format!(
        "{}:lane:steer_{}",
        session.id,
        &Uuid::new_v4().simple().to_string()[..8]
    );
    let (local_node_id, local_node_label) =
        super::federation::local_node_identity(&state, &agent_id);
    let task = enqueue_turn(
        &state,
        &session,
        TurnRequest {
            content: &steered_prompt,
            context: Some(json!({
                "kind": "other",
                "app": req.source,
                "attrs": {
                    "origin_node_id": local_node_id,
                    "origin_node_label": local_node_label,
                    "lane_id": new_lane,
                    "parent_run_id": run_id,
                    "steer_mode": req.mode,
                }
            })),
            source: &req.source,
            key: None,
            options: req.options,
            thread_id: Some(new_lane.clone()),
            max_attempts: 1,
            run_after: None,
        },
    )
    .await?;

    let root = workspace_root(&state, &agent_id);
    append_trace_event(
        &root,
        "run",
        "personal.run.steered",
        &format!(
            "Mid-flight steer ({}) on {} -> spawned {}",
            req.mode, run_id, task.id
        ),
        json!({
            "target_run_id": run_id,
            "new_run_id": task.id,
            "mode": req.mode,
            "cancelled_previous": cancelled_previous,
        }),
    );

    let mut run_val = conversations::prompt_run(&task);
    run_val["personal_session_id"] = json!(session.id);
    run_val["lane_id"] = json!(new_lane);
    run_val["steered_from_run_id"] = json!(run_id);
    run_val["cancelled_previous"] = json!(cancelled_previous);
    Ok((StatusCode::ACCEPTED, Json(run_val)))
}

#[derive(Deserialize)]
struct PutPersonalIdentityRequest {
    name: String,
    role: Option<String>,
    character: Option<String>,
    vibe: Option<String>,
}

async fn put_personal_identity(
    State(state): State<AppState>,
    Path(agent_id): Path<String>,
    Json(req): Json<PutPersonalIdentityRequest>,
) -> Result<Json<Value>, ServerError> {
    let root = workspace_root(&state, &agent_id);
    ensure_workspace_dirs(&root)?;
    let synced_name = sync_identity_name(&root, &req.name)?;
    let identity_path = root.join("IDENTITY.md");
    if req.role.is_some() || req.character.is_some() || req.vibe.is_some() {
        let current = fs::read_to_string(&identity_path).unwrap_or_default();
        let mut lines: Vec<String> = current.lines().map(str::to_string).collect();
        for (label, val_opt) in [
            ("Role", req.role.as_deref()),
            ("Character", req.character.as_deref()),
            ("Vibe", req.vibe.as_deref()),
        ] {
            if let Some(val) = val_opt.map(str::trim).filter(|s| !s.is_empty()) {
                let prefix = format!("- **{label}**:");
                if let Some(existing) = lines.iter_mut().find(|l| l.trim_start().starts_with(&prefix))
                {
                    *existing = format!("{prefix} {val}");
                } else {
                    lines.push(format!("{prefix} {val}"));
                }
            }
        }
        atomic_write(&identity_path, &format!("{}\n", lines.join("\n").trim_end()))?;
    }
    let identity_md = fs::read_to_string(&identity_path).unwrap_or_default();
    Ok(Json(json!({
        "ok": true,
        "agent_id": agent_id,
        "identity_name": synced_name,
        "identity_md": identity_md,
        "identity_updated_at": file_mtime_iso(&identity_path),
    })))
}

async fn get_memory_overview(
    State(state): State<AppState>,
    Path(agent_id): Path<String>,
) -> Result<Json<Value>, ServerError> {
    let root = workspace_root(&state, &agent_id);
    ensure_workspace_dirs(&root)?;

    // Auto-heal IDENTITY.md name if the manifest agent has already been renamed from default "Voxy"
    if let Ok(dir) = custom_agents::for_agent(&state, &agent_id).await {
        if let Ok(manifest_agent) = dir.agent(&agent_id) {
            let manifest_name = manifest_agent.name.as_deref().unwrap_or_default().trim();
            if !manifest_name.is_empty() && !manifest_name.eq_ignore_ascii_case("Voxy") {
                let cur_id = fs::read_to_string(root.join("IDENTITY.md")).unwrap_or_default();
                if parse_identity_name(&cur_id).eq_ignore_ascii_case("Voxy") {
                    let _ = sync_identity_name(&root, manifest_name);
                }
            }
        }
    }

    let mem_path = root.join("MEMORY.md");
    let identity_path = root.join("IDENTITY.md");
    let soul_path = root.join("SOUL.md");
    let heartbeat_path = root.join("HEARTBEAT.md");

    let raw_mem = fs::read_to_string(&mem_path).unwrap_or_default();
    let identity_md = fs::read_to_string(&identity_path).unwrap_or_default();
    let soul_md = fs::read_to_string(&soul_path).unwrap_or_default();
    let heartbeat_md = fs::read_to_string(&heartbeat_path).unwrap_or_default();

    let gauge = compute_gauge(&raw_mem);
    let topics = list_topics(&root);
    let episodes = load_episodes(&root);
    let proactive = load_proactive_config(&root);
    let schedules = load_schedules(&root);
    let autonomy_tasks = load_autonomy_tasks(&root);
    let sensor_state = load_sensor_state(&root);
    let federation = super::federation::get_status_value(&state, &agent_id).await;

    let mut logs = Vec::new();
    if let Ok(entries) = fs::read_dir(root.join("memory").join("log")) {
        for e in entries.flatten() {
            if let Some(name) = e.path().file_name().and_then(|s| s.to_str()) {
                if name.ends_with(".md") {
                    logs.push(format!("memory/log/{name}"));
                }
            }
        }
    }
    logs.sort();
    logs.reverse();

    Ok(Json(json!({
        "agent_id": agent_id,
        "identity_name": parse_identity_name(&identity_md),
        "workspace_path": root.display().to_string(),
        "gauge": gauge,
        "memory_md": raw_mem,
        "memory_updated_at": file_mtime_iso(&mem_path),
        "identity_md": identity_md,
        "identity_updated_at": file_mtime_iso(&identity_path),
        "soul_md": soul_md,
        "soul_updated_at": file_mtime_iso(&soul_path),
        "heartbeat_md": heartbeat_md,
        "heartbeat_updated_at": file_mtime_iso(&heartbeat_path),
        "hash": sha256_hex(&raw_mem),
        "topics": topics,
        "logs": logs,
        "episodes": episodes,
        "proactive": proactive,
        "schedules": schedules,
        "autonomy_tasks": autonomy_tasks,
        "sensor_state": sensor_state,
        "federation": federation,
    })))
}

#[derive(Deserialize)]
struct MemoryFileQuery {
    path: String,
}

fn resolve_safe_memory_file(root: &FsPath, rel: &str) -> Result<PathBuf, ServerError> {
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

async fn read_memory_file(
    State(state): State<AppState>,
    Path(agent_id): Path<String>,
    Query(query): Query<MemoryFileQuery>,
) -> Result<Json<Value>, ServerError> {
    let root = workspace_root(&state, &agent_id);
    ensure_workspace_dirs(&root)?;
    let full = resolve_safe_memory_file(&root, &query.path)?;
    let text = fs::read_to_string(&full).unwrap_or_default();
    Ok(Json(json!({
        "path": query.path,
        "text": text,
        "hash": sha256_hex(&text),
        "bytes": text.len(),
        "updated_at": file_mtime_iso(&full),
    })))
}

#[derive(Deserialize)]
struct WriteMemoryFileRequest {
    path: String,
    text: String,
    expected_hash: Option<String>,
}

async fn write_memory_file(
    State(state): State<AppState>,
    Path(agent_id): Path<String>,
    Json(req): Json<WriteMemoryFileRequest>,
) -> Result<(StatusCode, Json<Value>), ServerError> {
    let root = workspace_root(&state, &agent_id);
    ensure_workspace_dirs(&root)?;
    let full = resolve_safe_memory_file(&root, &req.path)?;
    if let Some(expected) = req.expected_hash.as_deref().filter(|s| !s.is_empty()) {
        if full.exists() {
            let current = fs::read_to_string(&full).unwrap_or_default();
            let curr_hash = sha256_hex(&current);
            if curr_hash != expected {
                return Ok((
                    StatusCode::CONFLICT,
                    Json(json!({
                        "error": "Memory file changed concurrently while you were editing",
                        "current_text": current,
                        "current_hash": curr_hash,
                    })),
                ));
            }
        }
    }
    atomic_write(&full, &req.text)?;
    let saved = fs::read_to_string(&full).unwrap_or_default();
    append_trace_event(
        &root,
        "memory",
        "memory.file_edited",
        &format!("Edited {} ({} bytes)", req.path, saved.len()),
        json!({ "path": req.path, "bytes": saved.len() }),
    );
    Ok((
        StatusCode::OK,
        Json(json!({
            "ok": true,
            "path": req.path,
            "hash": sha256_hex(&saved),
            "updated_at": file_mtime_iso(&full),
            "gauge": compute_gauge(&fs::read_to_string(root.join("MEMORY.md")).unwrap_or_default()),
        })),
    ))
}

async fn delete_memory_file(
    State(state): State<AppState>,
    Path(agent_id): Path<String>,
    Query(query): Query<MemoryFileQuery>,
) -> Result<Json<Value>, ServerError> {
    if matches!(
        query.path.trim(),
        "MEMORY.md" | "IDENTITY.md" | "SOUL.md" | "HEARTBEAT.md"
    ) {
        return Err(ServerError::InvalidRequest(
            "Core identity/soul/memory files cannot be deleted; edit their contents instead".into(),
        ));
    }
    let root = workspace_root(&state, &agent_id);
    let full = resolve_safe_memory_file(&root, &query.path)?;
    if full.exists() {
        let _ = fs::remove_file(&full);
        append_trace_event(
            &root,
            "memory",
            "memory.file_deleted",
            &format!("Deleted {}", query.path),
            json!({ "path": query.path }),
        );
    }
    Ok(Json(json!({ "ok": true, "deleted": query.path })))
}

#[derive(Deserialize)]
struct UpdateMemoryRequest {
    action: String,
    content: String,
    #[serde(default = "default_personal_source")]
    source: String,
    topic: Option<String>,
    until: Option<String>,
}

async fn update_memory(
    State(state): State<AppState>,
    Path(agent_id): Path<String>,
    Json(req): Json<UpdateMemoryRequest>,
) -> Result<Json<Value>, ServerError> {
    let root = workspace_root(&state, &agent_id);
    ensure_workspace_dirs(&root)?;
    match req.action.as_str() {
        "remember" => {
            let gauge =
                append_memory_fact(&root, &req.content, &req.source, req.until.as_deref())?;
            Ok(Json(
                json!({ "ok": true, "action": "remember", "gauge": gauge }),
            ))
        }
        "forget" => {
            let removed = forget_memory_keyword(&root, &req.content)?;
            Ok(Json(
                json!({ "ok": true, "action": "forget", "removed": removed }),
            ))
        }
        "topic" => {
            let slug: String = req
                .topic
                .unwrap_or_else(|| "notes".to_string())
                .chars()
                .filter(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_')
                .take(48)
                .collect();
            let rel = format!("memory/{}.md", if slug.is_empty() { "notes" } else { &slug });
            let full = resolve_safe_memory_file(&root, &rel)?;
            let mut txt = fs::read_to_string(&full)
                .unwrap_or_else(|_| format!("# {}\n\n", if slug.is_empty() { "notes" } else { &slug }));
            txt.push_str(&format!(
                "- {} · [{}] {}\n",
                Utc::now().format("%Y-%m-%d"),
                req.source,
                redact_secrets(req.content.trim())
            ));
            atomic_write(&full, &txt)?;
            append_trace_event(
                &root,
                "memory",
                "memory.topic_appended",
                &format!("Appended note to {rel} from [{}]", req.source),
                json!({ "path": rel, "source": req.source }),
            );
            Ok(Json(json!({ "ok": true, "action": "topic", "path": rel })))
        }
        other => Err(ServerError::InvalidRequest(format!(
            "unsupported memory action: {other}"
        ))),
    }
}

#[derive(Deserialize)]
struct RecallQuery {
    q: String,
}

async fn recall_endpoint(
    State(state): State<AppState>,
    Path(agent_id): Path<String>,
    Query(query): Query<RecallQuery>,
) -> Result<Json<Value>, ServerError> {
    let root = workspace_root(&state, &agent_id);
    ensure_workspace_dirs(&root)?;
    let sid = personal_session_id(&agent_id);
    let history = state.store.list_messages(&sid).await.unwrap_or_default();
    let hits = recall_passages(&root, &history, &query.q);
    append_trace_event(
        &root,
        "memory",
        "memory.recall",
        &format!("Recall query '{}' returned {} passage(s)", query.q, hits.len()),
        json!({ "query": query.q, "hits_count": hits.len() }),
    );
    Ok(Json(json!({ "query": query.q, "hits": hits })))
}

async fn compact_now(
    State(state): State<AppState>,
    Path(agent_id): Path<String>,
) -> Result<Json<Value>, ServerError> {
    let session = ensure_personal_session(&state, &agent_id).await?;
    let messages = state.store.list_messages(&session.id).await?;
    let root = workspace_root(&state, &agent_id);
    ensure_workspace_dirs(&root)?;
    let mut episodes = load_episodes(&root);
    let cutoff = messages.len().saturating_sub(6);
    let mut compacted = 0usize;
    if cutoff > 0 {
        let last_seq = episodes.last().map(|e| e.end_seq).unwrap_or(-1);
        let slice: Vec<MessageRecord> = messages[..cutoff]
            .iter()
            .filter(|m| m.seq > last_seq)
            .cloned()
            .collect();
        compacted = slice.len();
        if !slice.is_empty() {
            episodes.push(summarize_slice_to_episode(&slice, "manual_compact"));
            save_episodes(&root, &episodes)?;
        }
    }
    let runtime = state.runtime_sessions.get(&session.id).await;
    runtime
        .session
        .lock()
        .await
        .disconnect(&state, &agent_id, &session.id)
        .await;
    append_trace_event(
        &root,
        "memory",
        "memory.manual_compact",
        &format!("Compacted {compacted} message(s); total episodes={}", episodes.len()),
        json!({ "compacted": compacted, "episodes_total": episodes.len() }),
    );
    Ok(Json(
        json!({ "ok": true, "compacted": compacted, "episodes": episodes }),
    ))
}

async fn delete_episode(
    State(state): State<AppState>,
    Path((agent_id, ep_id)): Path<(String, String)>,
) -> Result<Json<Value>, ServerError> {
    let root = workspace_root(&state, &agent_id);
    let mut episodes = load_episodes(&root);
    episodes.retain(|e| e.id != ep_id);
    save_episodes(&root, &episodes)?;
    Ok(Json(json!({ "ok": true, "episodes": episodes })))
}

async fn list_personal_schedules(
    State(state): State<AppState>,
    Path(agent_id): Path<String>,
) -> Result<Json<Value>, ServerError> {
    let root = workspace_root(&state, &agent_id);
    ensure_workspace_dirs(&root)?;
    Ok(Json(json!({ "schedules": load_schedules(&root) })))
}

#[derive(Deserialize)]
struct SavePersonalScheduleRequest {
    id: Option<String>,
    name: String,
    schedule_expr: String,
    prompt: String,
    target_dcc: Option<String>,
    #[serde(default = "default_true")]
    enabled: bool,
}

fn default_true() -> bool {
    true
}

async fn save_personal_schedule(
    State(state): State<AppState>,
    Path(agent_id): Path<String>,
    Json(req): Json<SavePersonalScheduleRequest>,
) -> Result<Json<Value>, ServerError> {
    if req.schedule_expr.split_whitespace().count() != 5 {
        return Err(ServerError::InvalidRequest(
            "schedule_expr must be a standard 5-field cron expression".into(),
        ));
    }
    let root = workspace_root(&state, &agent_id);
    ensure_workspace_dirs(&root)?;
    let mut items = load_schedules(&root);
    let id = req
        .id
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| format!("sched_{}", Uuid::new_v4().simple()));
    if let Some(existing) = items.iter_mut().find(|s| s.id == id) {
        existing.name = req.name.trim().to_string();
        existing.schedule_expr = req.schedule_expr.trim().to_string();
        existing.prompt = req.prompt.trim().to_string();
        existing.target_dcc = req.target_dcc;
        existing.enabled = req.enabled;
    } else {
        items.insert(
            0,
            PersonalScheduleItem {
                id: id.clone(),
                name: req.name.trim().to_string(),
                schedule_expr: req.schedule_expr.trim().to_string(),
                prompt: req.prompt.trim().to_string(),
                target_dcc: req.target_dcc,
                enabled: req.enabled,
                created_at: now(),
                last_run_at: None,
                last_run_id: None,
                last_minute_key: None,
                run_count: 0,
            },
        );
    }
    save_schedules(&root, &items)?;
    state.scheduler_notify.notify_one();
    append_trace_event(
        &root,
        "scheduler",
        "schedule.saved",
        &format!("Saved native CueMesh schedule '{}' ({})", req.name, req.schedule_expr),
        json!({ "id": id, "schedule_expr": req.schedule_expr }),
    );
    Ok(Json(json!({ "ok": true, "schedules": items })))
}

async fn run_personal_schedule_now(
    State(state): State<AppState>,
    Path((agent_id, sched_id)): Path<(String, String)>,
) -> Result<Json<Value>, ServerError> {
    let root = workspace_root(&state, &agent_id);
    let mut items = load_schedules(&root);
    let Some(sched) = items.iter_mut().find(|s| s.id == sched_id) else {
        return Err(ServerError::NotFound(sched_id));
    };
    let session = ensure_personal_session(&state, &agent_id).await?;
    let prompt = format!(
        "[Scheduled Task · {} ({})]\n{}",
        sched.name, sched.schedule_expr, sched.prompt
    );
    let task = enqueue_turn(
        &state,
        &session,
        TurnRequest {
            content: &prompt,
            context: Some(json!({ "kind": "runtime", "app": "schedule", "attrs": { "schedule_id": sched.id } })),
            source: "schedule",
            key: None,
            options: Default::default(),
            thread_id: None,
            max_attempts: 1,
            run_after: None,
        },
    )
    .await?;
    sched.last_run_at = Some(now());
    sched.last_run_id = Some(task.id.clone());
    sched.run_count += 1;
    let sched_name = sched.name.clone();
    save_schedules(&root, &items)?;
    append_trace_event(
        &root,
        "scheduler",
        "schedule.manual_run",
        &format!("Manually triggered schedule '{}' -> run {}", sched_name, task.id),
        json!({ "schedule_id": sched_id, "run_id": task.id }),
    );
    Ok(Json(json!({
        "ok": true,
        "run_id": task.id,
        "session_id": session.id,
        "schedules": items
    })))
}

async fn delete_personal_schedule(
    State(state): State<AppState>,
    Path((agent_id, sched_id)): Path<(String, String)>,
) -> Result<Json<Value>, ServerError> {
    let root = workspace_root(&state, &agent_id);
    let mut items = load_schedules(&root);
    items.retain(|s| s.id != sched_id);
    save_schedules(&root, &items)?;
    Ok(Json(json!({ "ok": true, "schedules": items })))
}

async fn list_autonomy_tasks(
    State(state): State<AppState>,
    Path(agent_id): Path<String>,
) -> Result<Json<Value>, ServerError> {
    let root = workspace_root(&state, &agent_id);
    ensure_workspace_dirs(&root)?;
    Ok(Json(json!({
        "tasks": load_autonomy_tasks(&root),
        "sensor_state": load_sensor_state(&root),
    })))
}

#[derive(Deserialize)]
struct SaveAutonomyTaskRequest {
    id: Option<String>,
    title: String,
    goal: String,
    trigger_kind: Option<String>,
    status: Option<String>,
    priority: Option<String>,
    due_at: Option<String>,
}

async fn save_autonomy_task(
    State(state): State<AppState>,
    Path(agent_id): Path<String>,
    Json(req): Json<SaveAutonomyTaskRequest>,
) -> Result<Json<Value>, ServerError> {
    if req.title.trim().is_empty() {
        return Err(ServerError::InvalidRequest(
            "autonomy task title cannot be empty".into(),
        ));
    }
    let root = workspace_root(&state, &agent_id);
    ensure_workspace_dirs(&root)?;
    let (node_id, _) = super::federation::local_node_identity(&state, &agent_id);
    let mut items = load_autonomy_tasks(&root);
    let id = req
        .id
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| format!("auto_{}", &Uuid::new_v4().simple().to_string()[..10]));
    if let Some(existing) = items.iter_mut().find(|t| t.id == id) {
        existing.title = req.title.trim().to_string();
        existing.goal = req.goal.trim().to_string();
        if let Some(tk) = req.trigger_kind {
            existing.trigger_kind = tk;
        }
        if let Some(st) = req.status {
            if st == "completed" && existing.completed_at.is_none() {
                existing.completed_at = Some(now());
            }
            existing.status = st;
        }
        if let Some(pr) = req.priority {
            existing.priority = pr;
        }
        if req.due_at.is_some() {
            existing.due_at = req.due_at;
        }
    } else {
        items.insert(
            0,
            AutonomousTaskItem {
                id: id.clone(),
                title: req.title.trim().to_string(),
                goal: if req.goal.trim().is_empty() {
                    req.title.trim().to_string()
                } else {
                    req.goal.trim().to_string()
                },
                trigger_kind: req.trigger_kind.unwrap_or_else(default_trigger_kind),
                status: req.status.unwrap_or_else(default_pending_status),
                priority: req.priority.unwrap_or_else(default_normal_priority),
                origin_node_id: node_id,
                created_at: now(),
                due_at: req.due_at,
                completed_at: None,
                last_run_id: None,
                last_result: None,
            },
        );
    }
    save_autonomy_tasks(&root, &items)?;
    append_trace_event(
        &root,
        "autonomy",
        "autonomy.task_saved",
        &format!("Saved autonomous task '{}'", req.title.trim()),
        json!({ "id": id, "title": req.title.trim() }),
    );
    Ok(Json(json!({ "ok": true, "tasks": items })))
}

async fn run_autonomy_task_now(
    State(state): State<AppState>,
    Path((agent_id, task_id)): Path<(String, String)>,
) -> Result<Json<Value>, ServerError> {
    let run_task = dispatch_autonomy_task_inner(&state, &agent_id, &task_id).await?;
    let root = workspace_root(&state, &agent_id);
    Ok(Json(json!({
        "ok": true,
        "run_id": run_task.id,
        "session_id": run_task.session_id,
        "tasks": load_autonomy_tasks(&root),
    })))
}

async fn delete_autonomy_task(
    State(state): State<AppState>,
    Path((agent_id, task_id)): Path<(String, String)>,
) -> Result<Json<Value>, ServerError> {
    let root = workspace_root(&state, &agent_id);
    let mut items = load_autonomy_tasks(&root);
    items.retain(|t| t.id != task_id);
    save_autonomy_tasks(&root, &items)?;
    Ok(Json(json!({ "ok": true, "tasks": items })))
}

async fn get_proactive_config(
    State(state): State<AppState>,
    Path(agent_id): Path<String>,
) -> Result<Json<Value>, ServerError> {
    let root = workspace_root(&state, &agent_id);
    ensure_workspace_dirs(&root)?;
    Ok(Json(json!({
        "proactive": load_proactive_config(&root),
        "sensor_state": load_sensor_state(&root),
        "heartbeat_md": fs::read_to_string(root.join("HEARTBEAT.md")).unwrap_or_default(),
    })))
}

#[derive(Deserialize)]
struct PutProactiveRequest {
    enabled: Option<bool>,
    auto_on_delta: Option<bool>,
    silent_when_ok: Option<bool>,
    interval_minutes: Option<u64>,
    quiet_start_hour: Option<u8>,
    quiet_end_hour: Option<u8>,
}

async fn put_proactive_config(
    State(state): State<AppState>,
    Path(agent_id): Path<String>,
    Json(req): Json<PutProactiveRequest>,
) -> Result<Json<Value>, ServerError> {
    let root = workspace_root(&state, &agent_id);
    ensure_workspace_dirs(&root)?;
    let mut cfg = load_proactive_config(&root);
    if let Some(en) = req.enabled {
        cfg.enabled = en;
    }
    if let Some(ad) = req.auto_on_delta {
        cfg.auto_on_delta = ad;
    }
    if let Some(sw) = req.silent_when_ok {
        cfg.silent_when_ok = sw;
    }
    if let Some(iv) = req.interval_minutes {
        cfg.interval_minutes = iv.clamp(5, 1440);
    }
    if req.quiet_start_hour.is_some() {
        cfg.quiet_start_hour = req.quiet_start_hour;
    }
    if req.quiet_end_hour.is_some() {
        cfg.quiet_end_hour = req.quiet_end_hour;
    }
    save_proactive_config(&root, &cfg)?;
    append_trace_event(
        &root,
        "proactive",
        "proactive.config_updated",
        &format!(
            "Updated proactive heartbeat: enabled={}, auto_on_delta={}, silent_when_ok={}, interval={}m",
            cfg.enabled, cfg.auto_on_delta, cfg.silent_when_ok, cfg.interval_minutes
        ),
        serde_json::to_value(&cfg).unwrap_or(Value::Null),
    );
    Ok(Json(json!({ "ok": true, "proactive": cfg })))
}

#[derive(Deserialize, Default)]
struct PulseRequest {
    reason: Option<String>,
}

async fn trigger_proactive_pulse(
    State(state): State<AppState>,
    Path(agent_id): Path<String>,
    body: Option<Json<PulseRequest>>,
) -> Result<(StatusCode, Json<Value>), ServerError> {
    let reason = body
        .and_then(|b| b.0.reason)
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "manual_check_in".to_string());
    let task = dispatch_proactive_pulse_inner(&state, &agent_id, &reason).await?;
    Ok((
        StatusCode::ACCEPTED,
        Json(json!({
            "ok": true,
            "run_id": task.id,
            "session_id": task.session_id,
            "status": task.status,
        })),
    ))
}

#[derive(Deserialize, Default)]
struct TracesQuery {
    limit: Option<usize>,
}

async fn get_personal_traces(
    State(state): State<AppState>,
    Path(agent_id): Path<String>,
    Query(q): Query<TracesQuery>,
) -> Result<Json<Value>, ServerError> {
    let root = workspace_root(&state, &agent_id);
    let trace_path = root.join("trace.jsonl");
    let limit = q.limit.unwrap_or(120).clamp(1, 500);
    let mut items: Vec<Value> = Vec::new();
    if let Ok(raw) = fs::read_to_string(&trace_path) {
        for line in raw.lines().rev().take(limit) {
            if let Ok(v) = serde_json::from_str::<Value>(line) {
                items.push(v);
            }
        }
    }
    Ok(Json(json!({
        "agent_id": agent_id,
        "trace_file": trace_path.display().to_string(),
        "items": items,
    })))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn memory_budget_archives_oldest_and_recalls_from_archive() {
        let dir =
            std::env::temp_dir().join(format!("cuemesh_personal_test_{}", Uuid::new_v4().simple()));
        ensure_workspace_dirs(&dir).unwrap();
        assert!(dir.join("IDENTITY.md").exists());
        assert!(dir.join("SOUL.md").exists());
        assert!(dir.join("HEARTBEAT.md").exists());
        for i in 0..205 {
            append_memory_fact(
                &dir,
                &format!("Fact number {i} for studio pipelinecape"),
                "maya",
                None,
            )
            .unwrap();
        }
        let mem = fs::read_to_string(dir.join("MEMORY.md")).unwrap();
        let archive = fs::read_to_string(dir.join("memory").join("archive.md")).unwrap();
        assert!(mem.lines().count() <= MEMORY_MAX_LINES);
        assert!(archive.contains("Fact number 0"));
        assert!(mem.contains("Fact number 204"));
        // Verify archived overflow facts are STILL recalled!
        let recalled = recall_passages(&dir, &[], "Fact number 0 pipelinecape");
        assert!(recalled.iter().any(|r| r.contains("Fact number 0")));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn recall_finds_cjk_and_ascii_facts_across_topics_and_history() {
        let dir =
            std::env::temp_dir().join(format!("cuemesh_recall_test_{}", Uuid::new_v4().simple()));
        ensure_workspace_dirs(&dir).unwrap();
        atomic_write(
            &dir.join("memory").join("cloth.md"),
            "# 布料解算规范\n\n角色披风使用 40x40 细分平面，导出路径为 P:/proj/cape.obj。\n",
        )
        .unwrap();
        let hits = recall_passages(&dir, &[], "上次那个披风布料的导出路径是什么");
        assert!(!hits.is_empty());
        assert!(hits[0].contains("P:/proj/cape.obj"));
        let _ = fs::remove_dir_all(&dir);
    }
}
