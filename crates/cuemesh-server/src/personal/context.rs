use super::lanes::ensure_personal_session;
use super::types::*;
use super::workspace::*;
use crate::{now, redact_secrets, AppState, MessageRecord, ServerError, TaskRecord};
use axum::extract::{Path, Query};
use axum::response::{IntoResponse, Response};
use axum::Json;
use chrono::Utc;
use serde::Deserialize;
use serde_json::{json, Value};
use std::fs;
use std::path::{Path as FsPath, PathBuf};
use uuid::Uuid;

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

pub(crate) fn summarize_slice_to_episode(slice: &[MessageRecord], reason: &str) -> EpisodeSummary {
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
        "CONTINUITY & LIVE-STATE GUARDRAIL: Historical conversation messages reflect past turns only. NEVER assume an old port/instance mentioned in history is still online; ALWAYS rely on current-turn DCC-MCP Gateway tools (`inspect_live_scenes` / `list_live_dcc_sessions`) for live endpoints.\n",
    );
    block.push_str(
        "AUTONOMOUS PERSONAL AGENT CAPABILITY: Whenever you identify a concrete follow-up action you should monitor or complete autonomously later, you may append `[AUTONOMY_TASK: <concise title> | <concrete goal>]` at the end of your reply, or `[MEMORY_REMEMBER: <durable project fact>]` to persist a new long-term convention into MEMORY.md.\n",
    );
    block.push_str(
        "CLOSED-LOOP MEMORY SEARCH (L1/L2): Do NOT guess past details from truncated summaries. Use `memory_search` (SQLite FTS5), `memory_read(session_id, from_seq, to_seq)` (verbatim event log window), and `memory_query` (read-only SQL over sessions/messages/events/runs/tasks) whenever you need exact historical recall.\n",
    );
    block.push_str(&crate::relay::mesh::compile_mesh_roster_context_sync(state));
    block.push('\n');

    let display_name = parse_identity_name(&identity_md);
    block.push_str(&crate::federation::compile_continuity_layer(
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
            block.push_str(&format!(
                "- `{}`: {} — {}\n",
                t.path, t.title, t.description
            ));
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
        block.push_str("## Layer 3 · L1 Episode Index (use `memory_read` with seq range for verbatim L2 log)\n");
        for ep in recent_eps.into_iter().rev() {
            block.push_str(&format!(
                "- [{} · seq {}..{} · {}] {}\n",
                ep.id, ep.start_seq, ep.end_seq, ep.reason, ep.summary
            ));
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

// The session endpoint assigns the source. The client hint is an opt-out
// from inferred work only. It never confers authority or changes run policy.
fn is_voice_planning(task: &TaskRecord) -> bool {
    let Some(ctx) = &task.context else {
        return false;
    };
    task.source == "web"
        && ctx["kind"] == "voice"
        && ctx["app"] == "dcc-buddy"
        && matches!(
            ctx["attrs"]["purpose"].as_str(),
            Some("classify" | "plan_only")
        )
        && task
            .options_json
            .as_deref()
            .and_then(|s| serde_json::from_str::<Value>(s).ok())
            .is_some_and(|opts| opts["permission_mode"] == "read-only")
}

fn is_automatic_check_in(task: &TaskRecord) -> bool {
    task.source == "proactive"
        && task.context.as_ref().is_some_and(|ctx| {
            let attrs = &ctx["attrs"];
            // Older queued turns predate the explicit flag. A manual request's
            // explicit false always wins, even if the caller chose the same reason.
            attrs["automatic"].as_bool().unwrap_or_else(|| {
                attrs["reason"].as_str().is_some_and(|reason| {
                    reason == "auto_heartbeat" || reason.starts_with("world_delta:")
                })
            })
        })
}

pub fn record_turn_diary(
    state: &AppState,
    task: &TaskRecord,
    assistant_output: Option<&MessageRecord>,
) {
    // A confirmed text turn has no authority to persist memory, schedule work,
    // or feed a quoted reply into a later automatic check-in.
    if !matches!(crate::engine_selection::selection(task), Ok(None)) {
        return;
    }
    let root = workspace_root(state, &task.agent_id);
    if ensure_workspace_dirs(&root).is_err() {
        return;
    }

    let silent_heartbeat = matches!(task.source.as_str(), "proactive" | "autonomy")
        && assistant_output.is_some_and(|msg| is_silent_heartbeat_reply(&msg.content));
    if silent_heartbeat {
        let _guard = proactive_write_guard();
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
            &format!(
                "Silent [HEARTBEAT_OK] suppressed chat noise for run {}",
                task.id
            ),
            json!({ "run_id": task.id, "source": task.source }),
        );
    }

    // A generated snapshot is data, not user instructions. Its reply stays
    // in the session and must not feed commands or the recallable daily log.
    if is_automatic_check_in(task) {
        if !silent_heartbeat {
            append_trace_event(
                &root,
                "run",
                "personal.turn.completed",
                &format!("Turn {} finished with status={}", task.id, task.status),
                json!({ "run_id": task.id, "source": task.source, "status": task.status }),
            );
        }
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
        for prefix in ["忘掉：", "忘掉:", "忘记：", "忘记:", "Forget:", "forget:"] {
            if let Some(rest) = trimmed.strip_prefix(prefix) {
                let _ = forget_memory_keyword(&root, rest);
            }
        }
    }

    let infer_work = !is_voice_planning(task);
    let mut created_autonomy_in_turn = false;
    if let Some(out_msg) = assistant_output {
        for fact in extract_bracket_directives(&out_msg.content, "MEMORY_REMEMBER") {
            let _ = append_memory_fact(&root, &fact, &format!("auto:{}", task.source), None);
        }
    }
    if let Some(out_msg) = assistant_output.filter(|_| infer_work) {
        let new_task_specs = extract_bracket_directives(&out_msg.content, "AUTONOMY_TASK");
        let done_task_specs = extract_bracket_directives(&out_msg.content, "AUTONOMY_DONE");
        if !new_task_specs.is_empty() || !done_task_specs.is_empty() || task.source == "autonomy" {
            let (node_id, _) = crate::federation::local_node_identity(state, &task.agent_id);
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
                let dup = items
                    .iter()
                    .any(|it| it.status == "pending" && it.title.eq_ignore_ascii_case(title));
                if !dup {
                    let id = format!("auto_{}", &Uuid::new_v4().simple().to_string()[..10]);
                    items.insert(
                        0,
                        AutonomousTaskItem {
                            id: id.clone(),
                            notification: None,
                            title: title.chars().take(120).collect(),
                            goal: goal.chars().take(500).collect(),
                            trigger_kind: "idle".to_string(),
                            target_dcc: None,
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
                    if it.last_run_id.as_deref() == Some(task.id.as_str()) && it.status == "running"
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

    if infer_work
        && !created_autonomy_in_turn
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
            let (node_id, _) = crate::federation::local_node_identity(state, &task.agent_id);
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
                        notification: None,
                        title: title.clone(),
                        goal: clean_line.chars().take(360).collect(),
                        trigger_kind: "follow_up".to_string(),
                        target_dcc: None,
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

#[derive(Deserialize)]
pub(crate) struct RecallQuery {
    q: String,
    #[serde(flatten)]
    extra: std::collections::BTreeMap<String, serde::de::IgnoredAny>,
}

pub(crate) async fn recall_endpoint(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    principal: Option<axum::Extension<cuemesh_core::platform::Principal>>,
    headers: axum::http::HeaderMap,
    Path(agent_id): Path<String>,
    Query(query): Query<RecallQuery>,
) -> Result<Response, ServerError> {
    if let Some(provider) = crate::memory_provider::ScopedMemory::desktop_agent(
        &state,
        principal.as_deref(),
        &headers,
        &agent_id,
        false,
    )? {
        if !query.extra.is_empty() {
            return Err(ServerError::InvalidRequest(
                "unexpected memory recall parameters".into(),
            ));
        }
        return super::memory_api::desktop::recall(&provider, &query.q).await;
    }
    let root = workspace_root(&state, &agent_id);
    ensure_workspace_dirs(&root)?;
    let sid = personal_session_id(&agent_id);
    let history = state.store.list_messages(&sid).await.unwrap_or_default();
    let hits = recall_passages(&root, &history, &query.q);
    append_trace_event(
        &root,
        "memory",
        "memory.recall",
        &format!(
            "Recall query '{}' returned {} passage(s)",
            query.q,
            hits.len()
        ),
        json!({ "query": query.q, "hits_count": hits.len() }),
    );
    Ok(Json(json!({ "query": query.q, "hits": hits })).into_response())
}

pub(crate) async fn compact_now(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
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
        &format!(
            "Compacted {compacted} message(s); total episodes={}",
            episodes.len()
        ),
        json!({ "compacted": compacted, "episodes_total": episodes.len() }),
    );
    Ok(Json(
        json!({ "ok": true, "compacted": compacted, "episodes": episodes }),
    ))
}

pub(crate) async fn delete_episode(
    crate::accounts::ScopedState(state): crate::accounts::ScopedState,
    Path((agent_id, ep_id)): Path<(String, String)>,
) -> Result<Json<Value>, ServerError> {
    let root = workspace_root(&state, &agent_id);
    let mut episodes = load_episodes(&root);
    episodes.retain(|e| e.id != ep_id);
    save_episodes(&root, &episodes)?;
    Ok(Json(json!({ "ok": true, "episodes": episodes })))
}
