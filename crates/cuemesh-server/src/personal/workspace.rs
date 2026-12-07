use super::types::*;
use crate::{now, redact_secrets, AppState, ServerError, Sha256};
use chrono::Utc;
use serde_json::{json, Value};
use sha2::Digest;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path as FsPath, PathBuf};
use uuid::Uuid;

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
            "# SOUL.md\n\n## Core Operating Principles\n\n- **真实优先**：始终以当前回合实时探测到的 DCC-MCP Gateway 与工具输出为准，绝不把旧消息里的端口或缓存状态当成当前事实。\n- **主动分担**：在定时巡检与主动心跳（Proactive Pulse）中，提前发现场景异常、命名偏移或待跟进事项，并用简短可操作卡片汇报。\n- **克制排版**：使用清晰的 GFM 表格、列表、引用与代码块，不堆砌装饰性 Emoji。\n- **跨端一致**：无论用户在桌面端、Maya/Houdini 面板还是飞书/钉钉/企微里对话，保持同一份人格与长期记忆。\n",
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
    let p = root.join("schedules.json");
    let body = serde_json::to_string_pretty(items)?;
    atomic_write(&p, &body)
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
