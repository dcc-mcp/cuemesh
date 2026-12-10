//! Cross-session conversation search, compact transcript digest, and empty-thread cleanup.
//!
//! Combines Claude's `conversation_search` / `recent_chats` RAG-style recall ergonomics
//! with Codex App-Server's deterministic thread/rollout reconstruction so both desktop
//! clients (`@thread` references, sidebar search, batch cleanup) and running agents
//! (via `cuemesh_automation` MCP tools) can locate and read past conversations safely.

use super::*;
use axum::extract::{Path, Query};

const DEFAULT_SEARCH_LIMIT: usize = 15;
const MAX_SEARCH_LIMIT: usize = 50;
const DEFAULT_CONTEXT_LIMIT: usize = 24;
const MAX_CONTEXT_LIMIT: usize = 60;
const DEFAULT_CONTEXT_MAX_CHARS: usize = 8_000;
const MAX_CONTEXT_MAX_CHARS: usize = 16_000;

#[derive(Debug, Deserialize, Default)]
pub(crate) struct SearchSessionsQuery {
    #[serde(default)]
    pub q: Option<String>,
    #[serde(default)]
    pub agent_id: Option<String>,
    #[serde(default)]
    pub limit: Option<usize>,
    #[serde(default)]
    pub include_archived: Option<bool>,
}

#[derive(Debug, Deserialize, Default)]
pub(crate) struct SessionContextQuery {
    #[serde(default)]
    pub limit: Option<usize>,
    #[serde(default)]
    pub max_chars: Option<usize>,
}

fn is_patrol_or_heartbeat(content: &str) -> bool {
    let trimmed = content.trim();
    trimmed.is_empty()
        || trimmed.contains("[Proactive Check-in")
        || trimmed.contains("World Sensor Snapshot:")
        || trimmed.contains("HEARTBEAT.md")
        || trimmed.contains("auto_heartbeat")
        || trimmed.eq_ignore_ascii_case("[HEARTBEAT_OK]")
        || trimmed.eq_ignore_ascii_case("assistant: [HEARTBEAT_OK]")
}

fn build_snippet(content: &str, needle_lower: &str) -> String {
    let collapsed: String = content.split_whitespace().collect::<Vec<_>>().join(" ");
    if needle_lower.is_empty() {
        return collapsed.chars().take(180).collect();
    }
    let lower = collapsed.to_lowercase();
    if let Some(byte_pos) = lower.find(needle_lower) {
        let char_pos = lower[..byte_pos].chars().count();
        let start = char_pos.saturating_sub(48);
        let snippet: String = collapsed.chars().skip(start).take(180).collect();
        if start > 0 {
            format!("...{snippet}")
        } else {
            snippet
        }
    } else {
        collapsed.chars().take(180).collect()
    }
}

pub(crate) async fn search_sessions_core(
    state: &AppState,
    query: Option<&str>,
    agent_id: Option<&str>,
    limit: usize,
    include_archived: bool,
) -> Result<Value, ServerError> {
    let sessions = state.store.list_sessions().await?;
    let titles = state.store.session_titles().await?;
    let (_, meta_map) = super::load_session_threads_meta(state).await?;

    let needle = query.unwrap_or("").trim().to_lowercase();
    let terms: Vec<&str> = needle
        .split_whitespace()
        .filter(|t| !t.is_empty())
        .collect();
    let cap = limit.clamp(1, MAX_SEARCH_LIMIT);

    let mut ranked: Vec<(i32, String, Value)> = Vec::new();

    for session in sessions {
        if let Some(aid) = agent_id.map(str::trim).filter(|s| !s.is_empty()) {
            if session.agent_id != aid {
                continue;
            }
        }
        let meta = meta_map.get(&session.id);
        if meta
            .and_then(|m| m.get("deleted"))
            .and_then(Value::as_bool)
            .unwrap_or(false)
        {
            continue;
        }
        let archived = meta
            .and_then(|m| m.get("archived"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
        if archived && !include_archived {
            continue;
        }

        let projected = super::project_session_with_meta(&session, titles.get(&session.id), meta);
        let title = projected["title"]
            .as_str()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(session.id.as_str())
            .to_owned();
        let title_low = title.to_lowercase();
        let project_low = projected["project_dir"]
            .as_str()
            .unwrap_or("")
            .to_lowercase();

        let messages = state
            .store
            .list_messages(&session.id)
            .await
            .unwrap_or_default();
        let visible_msgs: Vec<&MessageRecord> = messages
            .iter()
            .filter(|m| !is_patrol_or_heartbeat(&m.content))
            .collect();

        let mut score = 0i32;
        let mut snippets: Vec<Value> = Vec::new();

        if terms.is_empty() {
            // Empty query -> `recent_chats` semantics: return recent threads with latest visible excerpt.
            score = 1;
            if let Some(last) = visible_msgs.last() {
                snippets.push(json!({
                    "message_id": last.id,
                    "seq": last.seq,
                    "role": last.role,
                    "snippet": build_snippet(&last.content, ""),
                    "created_at": last.created_at,
                }));
            }
        } else {
            if terms.iter().all(|t| title_low.contains(t)) {
                score += 6;
            } else if terms.iter().any(|t| title_low.contains(t)) {
                score += 3;
            }
            if !project_low.is_empty() && terms.iter().any(|t| project_low.contains(t)) {
                score += 2;
            }
            for msg in visible_msgs.iter().rev() {
                let low = msg.content.to_lowercase();
                let all_hit = terms.iter().all(|t| low.contains(t));
                let any_hit = all_hit || terms.iter().any(|t| low.contains(t));
                if any_hit {
                    score += if all_hit { 4 } else { 1 };
                    if snippets.len() < 3 {
                        let first_hit = terms
                            .iter()
                            .find(|t| low.contains(**t))
                            .copied()
                            .unwrap_or("");
                        snippets.push(json!({
                            "message_id": msg.id,
                            "seq": msg.seq,
                            "role": msg.role,
                            "snippet": build_snippet(&msg.content, first_hit),
                            "created_at": msg.created_at,
                        }));
                    }
                }
            }
            if score == 0 {
                continue;
            }
        }

        ranked.push((
            score,
            session.updated_at.clone(),
            json!({
                "session_id": session.id,
                "agent_id": session.agent_id,
                "title": title,
                "pinned": projected["pinned"],
                "archived": archived,
                "thread_kind": projected.get("thread_kind").cloned().unwrap_or(Value::Null),
                "has_voice": projected["has_voice"],
                "project_dir": projected.get("project_dir").cloned().unwrap_or(Value::Null),
                "git_branch": projected.get("git_branch").cloned().unwrap_or(Value::Null),
                "updated_at": session.updated_at,
                "message_count": visible_msgs.len(),
                "matched_snippets": snippets,
            }),
        ));
    }

    ranked.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| b.1.cmp(&a.1)));
    ranked.truncate(cap);
    let results: Vec<Value> = ranked.into_iter().map(|(_, _, v)| v).collect();
    Ok(json!({
        "query": needle,
        "count": results.len(),
        "sessions": results,
    }))
}

pub(crate) async fn session_context_core(
    state: &AppState,
    session_id: &str,
    limit: usize,
    max_chars: usize,
) -> Result<Value, ServerError> {
    let session = state
        .store
        .get_session(session_id)
        .await?
        .ok_or_else(|| ServerError::NotFound(session_id.to_owned()))?;
    let titles = state.store.session_titles().await?;
    let (_, meta_map) = super::load_session_threads_meta(state).await?;
    let meta = meta_map.get(session_id);
    if meta
        .and_then(|m| m.get("deleted"))
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        return Err(ServerError::NotFound(session_id.to_owned()));
    }

    let projected = super::project_session_with_meta(&session, titles.get(session_id), meta);
    let title = projected["title"]
        .as_str()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or(session_id)
        .to_owned();

    let raw_messages = state.store.list_messages(session_id).await?;
    let (effective_messages, checkpoint) =
        context_budget::apply_compaction_checkpoint(state, session_id, &raw_messages).await;
    let keep = limit.clamp(1, MAX_CONTEXT_LIMIT);
    let char_budget = max_chars.clamp(512, MAX_CONTEXT_MAX_CHARS);

    let filtered: Vec<&MessageRecord> = effective_messages
        .iter()
        .filter(|m| !m.id.starts_with("compact_cp_") && !is_patrol_or_heartbeat(&m.content))
        .collect();
    let start_idx = filtered.len().saturating_sub(keep);
    let slice = &filtered[start_idx..];

    let mut digest = String::new();
    if let Some(cp) = checkpoint {
        let trimmed: String = cp.summary.trim().chars().take(char_budget / 3).collect();
        if !trimmed.is_empty() {
            digest.push_str("## Earlier Compacted Summary\n");
            digest.push_str(&trimmed);
            digest.push_str("\n\n");
        }
    }

    let mut out_messages = Vec::with_capacity(slice.len());
    for msg in slice {
        let clean = redact_secrets(msg.content.trim());
        let role_label = if msg.role == "user" {
            "User"
        } else {
            "Assistant"
        };
        let snippet: String = clean.chars().take(600).collect();
        let line = format!("- {role_label}: {snippet}\n");
        if digest.len() + line.len() <= char_budget {
            digest.push_str(&line);
        }
        out_messages.push(json!({
            "id": msg.id,
            "seq": msg.seq,
            "role": msg.role,
            "content": snippet,
            "created_at": msg.created_at,
        }));
    }

    Ok(json!({
        "session_id": session.id,
        "agent_id": session.agent_id,
        "title": title,
        "thread_kind": projected.get("thread_kind").cloned().unwrap_or(Value::Null),
        "has_voice": projected["has_voice"],
        "project_dir": projected.get("project_dir").cloned().unwrap_or(Value::Null),
        "git_branch": projected.get("git_branch").cloned().unwrap_or(Value::Null),
        "message_count": filtered.len(),
        "messages": out_messages,
        "formatted_digest": digest.trim_end(),
    }))
}

pub(super) async fn search_sessions_handler(
    accounts::ScopedState(state): accounts::ScopedState,
    Query(query): Query<SearchSessionsQuery>,
) -> Result<Json<Value>, ServerError> {
    let result = search_sessions_core(
        &state,
        query.q.as_deref(),
        query.agent_id.as_deref(),
        query.limit.unwrap_or(DEFAULT_SEARCH_LIMIT),
        query.include_archived.unwrap_or(false),
    )
    .await?;
    Ok(Json(result))
}

pub(super) async fn session_context_handler(
    accounts::ScopedState(state): accounts::ScopedState,
    Path(id): Path<String>,
    Query(query): Query<SessionContextQuery>,
) -> Result<Json<Value>, ServerError> {
    let result = session_context_core(
        &state,
        &id,
        query.limit.unwrap_or(DEFAULT_CONTEXT_LIMIT),
        query.max_chars.unwrap_or(DEFAULT_CONTEXT_MAX_CHARS),
    )
    .await?;
    Ok(Json(result))
}

pub(super) async fn cleanup_empty_sessions_handler(
    accounts::ScopedState(state): accounts::ScopedState,
) -> Result<Json<Value>, ServerError> {
    let sessions = state.store.list_sessions().await?;
    let (revision, current_map) = super::load_session_threads_meta(&state).await?;
    let active_calls = state.live_calls.active_session_ids().await;

    let mut patch = serde_json::Map::new();
    let mut deleted_ids = Vec::new();

    for session in sessions {
        if session.id.starts_with("personal_") || active_calls.contains(&session.id) {
            continue;
        }
        let meta = current_map.get(&session.id);
        let already_deleted = meta
            .and_then(|m| m.get("deleted"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let pinned = meta
            .and_then(|m| m.get("pinned"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let is_default = meta
            .and_then(|m| m.get("is_default_inbox"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
        if already_deleted || pinned || is_default {
            continue;
        }

        let messages = state
            .store
            .list_messages(&session.id)
            .await
            .unwrap_or_default();
        let has_real_messages = messages.iter().any(|m| !is_patrol_or_heartbeat(&m.content));
        if has_real_messages {
            continue;
        }

        let mut entry = meta.and_then(Value::as_object).cloned().unwrap_or_default();
        entry.insert("deleted".into(), json!(true));
        entry.insert("is_default_inbox".into(), json!(false));
        patch.insert(session.id.clone(), Value::Object(entry));
        deleted_ids.push(session.id);
    }

    if !patch.is_empty() {
        state
            .store
            .merge_settings(
                super::SESSION_THREADS_SETTINGS_KEY,
                revision,
                Value::Object(patch),
            )
            .await?;
    }

    Ok(Json(json!({
        "deleted_count": deleted_ids.len(),
        "deleted_ids": deleted_ids,
    })))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn search_filters_patrols_and_reads_compact_context_digest() {
        use cuemesh_manifest::ManifestSet;
        use cuemesh_persist::SqliteStore;

        let dir = tempfile::tempdir().unwrap();
        let manifests = dir.path().join("manifests");
        std::fs::create_dir_all(&manifests).unwrap();
        std::fs::write(
            manifests.join("cuemesh.json"),
            serde_json::to_string(&json!({
                "apiVersion": "cuemesh.dev/v1",
                "kind": "Team",
                "metadata": {"name": "recall-test"},
                "agents": [{
                    "id": "voxy-lead",
                    "type": "generic",
                    "entrypoints": {"acp": {"command": ["echo"]}}
                }]
            }))
            .unwrap(),
        )
        .unwrap();
        let directory = Directory::new(ManifestSet::load(&manifests).unwrap());
        let store = Arc::new(SqliteStore::open_memory().unwrap());
        store.migrate().await.unwrap();
        let state = AppState::new(directory, store.clone(), "local", "127.0.0.1:0", None)
            .unwrap()
            .with_manifest_directory(manifests);

        let s1 = SessionRecord {
            id: "ses_lighting".into(),
            agent_id: "voxy-lead".into(),
            status: "open".into(),
            created_at: now(),
            updated_at: now(),
            closed_at: None,
        };
        let s2 = SessionRecord {
            id: "ses_empty_stub".into(),
            agent_id: "voxy-lead".into(),
            status: "open".into(),
            created_at: now(),
            updated_at: now(),
            closed_at: None,
        };
        store.upsert_session(&s1).await.unwrap();
        store.upsert_session(&s2).await.unwrap();
        store
            .append_message(&message_record(
                &s1.id,
                "user",
                "[Proactive Check-in · auto_heartbeat] World Sensor Snapshot: idle",
            ))
            .await
            .unwrap();
        store
            .append_message(&message_record(
                &s1.id,
                "user",
                "Check Arnold keylight exposure on shot 040",
            ))
            .await
            .unwrap();
        store
            .append_message(&message_record(
                &s1.id,
                "assistant",
                "Adjusted Arnold keylight exposure to 2.2 EV and verified shadows.",
            ))
            .await
            .unwrap();

        let search = search_sessions_core(&state, Some("Arnold keylight"), None, 10, false)
            .await
            .unwrap();
        assert_eq!(search["count"], 1);
        assert_eq!(search["sessions"][0]["session_id"], "ses_lighting");
        assert!(search["sessions"][0]["matched_snippets"][0]["snippet"]
            .as_str()
            .unwrap()
            .contains("Arnold keylight"));

        let ctx = session_context_core(&state, &s1.id, 10, 4000)
            .await
            .unwrap();
        assert_eq!(ctx["message_count"], 2);
        let digest = ctx["formatted_digest"].as_str().unwrap();
        assert!(digest.contains("Arnold keylight"));
        assert!(!digest.contains("Proactive Check-in"));

        // Cleanup removes only empty stub session, preserving non-empty ses_lighting.
        let cleaned = cleanup_empty_sessions_handler(accounts::ScopedState(state.clone()))
            .await
            .unwrap()
            .0;
        assert_eq!(cleaned["deleted_count"], 1);
        assert_eq!(cleaned["deleted_ids"][0], "ses_empty_stub");
    }
}
