//! Bitter-Lesson L1/L2 memory persistence:
//! - L1 local SQLite FTS5 full-text index (`messages_fts`) maintained by triggers
//! - L2 lossless verbatim window reads (`read_message_window`)
//! - Strict read-only SQL query execution over memory/event tables (`query_memory_readonly`)

use crate::{db, PersistError};
use cuemesh_core::mesh::MemorySearchHit;
use cuemesh_core::MessageRecord;
use rusqlite::params;
use serde_json::{json, Value};

const MAX_READ_LIMIT: usize = 200;
const MAX_SQL_ROWS: usize = 200;
const MAX_CELL_BYTES: usize = 4096;

/// Create the local SQLite FTS5 virtual table, maintenance triggers, and backfill any
/// pre-existing rows from `messages`.
pub(crate) fn migrate_sqlite_fts(connection: &rusqlite::Connection) -> Result<(), PersistError> {
    connection.execute_batch(
        r#"
        CREATE VIRTUAL TABLE IF NOT EXISTS messages_fts USING fts5(
            message_id UNINDEXED,
            session_id UNINDEXED,
            role UNINDEXED,
            content,
            tokenize = 'unicode61'
        );

        CREATE TRIGGER IF NOT EXISTS messages_fts_ai AFTER INSERT ON messages BEGIN
            INSERT INTO messages_fts(message_id, session_id, role, content)
            VALUES (new.id, new.session_id, new.role, new.content);
        END;

        CREATE TRIGGER IF NOT EXISTS messages_fts_ad AFTER DELETE ON messages BEGIN
            DELETE FROM messages_fts WHERE message_id = old.id;
        END;

        CREATE TRIGGER IF NOT EXISTS messages_fts_au AFTER UPDATE OF content ON messages BEGIN
            DELETE FROM messages_fts WHERE message_id = old.id;
            INSERT INTO messages_fts(message_id, session_id, role, content)
            VALUES (new.id, new.session_id, new.role, new.content);
        END;

        INSERT INTO messages_fts(message_id, session_id, role, content)
        SELECT m.id, m.session_id, m.role, m.content
        FROM messages m
        WHERE NOT EXISTS (
            SELECT 1 FROM messages_fts f WHERE f.message_id = m.id
        );
        "#,
    )?;
    Ok(())
}

/// Convert an arbitrary user/agent search string into a safe SQLite FTS5 `MATCH` expression.
fn build_fts5_query(raw: &str) -> Option<String> {
    let mut terms = Vec::new();
    for tok in raw.split(|c: char| !c.is_alphanumeric() && c != '_') {
        let trimmed = tok.trim();
        if trimmed.is_empty() {
            continue;
        }
        let escaped = trimmed.replace('"', "\"\"");
        terms.push(format!("\"{escaped}\""));
        if terms.len() >= 12 {
            break;
        }
    }
    if terms.is_empty() {
        None
    } else {
        Some(terms.join(" AND "))
    }
}

fn extract_origin_node_id(context_json: Option<String>) -> Option<String> {
    let raw = context_json?;
    let val: Value = serde_json::from_str(&raw).ok()?;
    val.pointer("/attrs/origin_node_id")
        .or_else(|| val.pointer("/origin_node_id"))
        .and_then(Value::as_str)
        .map(str::to_string)
}

fn clip_snippet(content: &str, query: &str) -> String {
    let trimmed = content.trim();
    if trimmed.chars().count() <= 260 {
        return trimmed.to_string();
    }
    let q_low = query.trim().to_lowercase();
    if !q_low.is_empty() {
        let low = trimmed.to_lowercase();
        if let Some(byte_pos) = low.find(&q_low) {
            let char_idx = trimmed[..byte_pos].chars().count();
            let start = char_idx.saturating_sub(60);
            let snippet: String = trimmed.chars().skip(start).take(240).collect();
            return if start > 0 {
                format!("…{snippet}…")
            } else {
                format!("{snippet}…")
            };
        }
    }
    let head: String = trimmed.chars().take(240).collect();
    format!("{head}…")
}

/// Closed-loop L1/L2 full-text search across immutable `messages`.
pub(crate) fn search_messages_fts(
    connection: &db::Connection,
    session_id: Option<&str>,
    query: &str,
    limit: usize,
) -> Result<Vec<MemorySearchHit>, PersistError> {
    let trimmed = query.trim();
    if trimmed.is_empty() {
        return Ok(Vec::new());
    }
    let limit = limit.clamp(1, MAX_READ_LIMIT) as i64;

    if let Some(sqlite) = connection.sqlite() {
        if let Some(fts_expr) = build_fts5_query(trimmed) {
            let hits = if let Some(sid) = session_id {
                let mut stmt = sqlite.prepare(
                    "SELECT m.id, m.session_id, m.seq, m.role,
                            snippet(messages_fts, 3, '«', '»', '…', 24),
                            m.created_at, bm25(messages_fts), m.context_json
                     FROM messages_fts
                     JOIN messages m ON m.id = messages_fts.message_id
                     WHERE messages_fts MATCH ?1 AND m.session_id = ?2
                     ORDER BY bm25(messages_fts) ASC, m.seq DESC
                     LIMIT ?3",
                )?;
                let rows = stmt.query_map(params![fts_expr, sid, limit], |row| {
                    let rank: f64 = row.get(6)?;
                    let ctx: Option<String> = row.get(7)?;
                    Ok(MemorySearchHit {
                        message_id: row.get(0)?,
                        session_id: row.get(1)?,
                        seq: row.get(2)?,
                        role: row.get(3)?,
                        snippet: row.get(4)?,
                        created_at: row.get(5)?,
                        score: (-rank).max(0.0),
                        origin_node_id: extract_origin_node_id(ctx),
                    })
                })?;
                rows.collect::<Result<Vec<_>, _>>()?
            } else {
                let mut stmt = sqlite.prepare(
                    "SELECT m.id, m.session_id, m.seq, m.role,
                            snippet(messages_fts, 3, '«', '»', '…', 24),
                            m.created_at, bm25(messages_fts), m.context_json
                     FROM messages_fts
                     JOIN messages m ON m.id = messages_fts.message_id
                     WHERE messages_fts MATCH ?1
                     ORDER BY bm25(messages_fts) ASC, m.created_at DESC
                     LIMIT ?2",
                )?;
                let rows = stmt.query_map(params![fts_expr, limit], |row| {
                    let rank: f64 = row.get(6)?;
                    let ctx: Option<String> = row.get(7)?;
                    Ok(MemorySearchHit {
                        message_id: row.get(0)?,
                        session_id: row.get(1)?,
                        seq: row.get(2)?,
                        role: row.get(3)?,
                        snippet: row.get(4)?,
                        created_at: row.get(5)?,
                        score: (-rank).max(0.0),
                        origin_node_id: extract_origin_node_id(ctx),
                    })
                })?;
                rows.collect::<Result<Vec<_>, _>>()?
            };
            if !hits.is_empty() {
                return Ok(hits);
            }
        }

        // Graceful fallback for CJK substrings or punctuation-heavy identifiers.
        let like_pattern = format!("%{}%", trimmed.replace('%', "\\%").replace('_', "\\_"));
        let hits = if let Some(sid) = session_id {
            let mut stmt = sqlite.prepare(
                "SELECT id, session_id, seq, role, content, created_at, context_json
                 FROM messages
                 WHERE session_id = ?1 AND content LIKE ?2 ESCAPE '\\'
                 ORDER BY seq DESC
                 LIMIT ?3",
            )?;
            let rows = stmt.query_map(params![sid, like_pattern, limit], |row| {
                let content: String = row.get(4)?;
                let ctx: Option<String> = row.get(6)?;
                Ok(MemorySearchHit {
                    message_id: row.get(0)?,
                    session_id: row.get(1)?,
                    seq: row.get(2)?,
                    role: row.get(3)?,
                    snippet: clip_snippet(&content, trimmed),
                    created_at: row.get(5)?,
                    score: 1.0,
                    origin_node_id: extract_origin_node_id(ctx),
                })
            })?;
            rows.collect::<Result<Vec<_>, _>>()?
        } else {
            let mut stmt = sqlite.prepare(
                "SELECT id, session_id, seq, role, content, created_at, context_json
                 FROM messages
                 WHERE content LIKE ?1 ESCAPE '\\'
                 ORDER BY created_at DESC, seq DESC
                 LIMIT ?2",
            )?;
            let rows = stmt.query_map(params![like_pattern, limit], |row| {
                let content: String = row.get(4)?;
                let ctx: Option<String> = row.get(6)?;
                Ok(MemorySearchHit {
                    message_id: row.get(0)?,
                    session_id: row.get(1)?,
                    seq: row.get(2)?,
                    role: row.get(3)?,
                    snippet: clip_snippet(&content, trimmed),
                    created_at: row.get(5)?,
                    score: 1.0,
                    origin_node_id: extract_origin_node_id(ctx),
                })
            })?;
            rows.collect::<Result<Vec<_>, _>>()?
        };
        return Ok(hits);
    }

    // PostgreSQL backend: use ILIKE search (universal for ASCII + CJK).
    let pattern = format!("%{trimmed}%");
    let rows = if let Some(sid) = session_id {
        let mut stmt = connection.prepare(
            "SELECT id, session_id, seq, role, content, created_at, context_json
             FROM messages
             WHERE session_id = ?1 AND content ILIKE ?2
             ORDER BY seq DESC
             LIMIT ?3",
        )?;
        stmt.query_map(params![sid, pattern, limit], |row| {
            let content: String = row.get(4)?;
            let ctx: Option<String> = row.get(6)?;
            Ok(MemorySearchHit {
                message_id: row.get(0)?,
                session_id: row.get(1)?,
                seq: row.get(2)?,
                role: row.get(3)?,
                snippet: clip_snippet(&content, trimmed),
                created_at: row.get(5)?,
                score: 1.0,
                origin_node_id: extract_origin_node_id(ctx),
            })
        })?
        .collect::<Result<Vec<_>, _>>()?
    } else {
        let mut stmt = connection.prepare(
            "SELECT id, session_id, seq, role, content, created_at, context_json
             FROM messages
             WHERE content ILIKE ?1
             ORDER BY created_at DESC, seq DESC
             LIMIT ?2",
        )?;
        stmt.query_map(params![pattern, limit], |row| {
            let content: String = row.get(4)?;
            let ctx: Option<String> = row.get(6)?;
            Ok(MemorySearchHit {
                message_id: row.get(0)?,
                session_id: row.get(1)?,
                seq: row.get(2)?,
                role: row.get(3)?,
                snippet: clip_snippet(&content, trimmed),
                created_at: row.get(5)?,
                score: 1.0,
                origin_node_id: extract_origin_node_id(ctx),
            })
        })?
        .collect::<Result<Vec<_>, _>>()?
    };
    Ok(rows)
}

/// Closed-loop L2 verbatim window read (`from_seq..=to_seq`) from a single session.
pub(crate) fn read_message_window(
    connection: &db::Connection,
    session_id: &str,
    from_seq: i64,
    to_seq: i64,
    limit: usize,
) -> Result<Vec<MessageRecord>, PersistError> {
    let low = from_seq.min(to_seq).max(0);
    let high = from_seq.max(to_seq).max(0);
    let cap = limit.clamp(1, MAX_READ_LIMIT) as i64;
    let mut stmt = connection.prepare(
        "SELECT id, session_id, role, content, seq, created_at, context_json
         FROM messages
         WHERE session_id = ?1 AND seq >= ?2 AND seq <= ?3
         ORDER BY seq ASC
         LIMIT ?4",
    )?;
    let rows = stmt
        .query_map(params![session_id, low, high, cap], |row| {
            let ctx: Option<String> = row.get(6)?;
            Ok(MessageRecord {
                id: row.get(0)?,
                session_id: row.get(1)?,
                role: row.get(2)?,
                content: row.get(3)?,
                seq: row.get(4)?,
                created_at: row.get(5)?,
                context: ctx.and_then(|raw| serde_json::from_str(&raw).ok()),
            })
        })?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(rows)
}

/// Validate that an agent-authored SQL query is strictly read-only and targets only
/// safe memory/event tables.
pub fn validate_readonly_memory_sql(raw: &str) -> Result<String, &'static str> {
    let trimmed = raw.trim().trim_end_matches(';').trim();
    if trimmed.is_empty() {
        return Err("SQL query cannot be empty");
    }
    if trimmed.contains(';') {
        return Err("Multiple SQL statements are not allowed");
    }
    if trimmed.contains("--") || trimmed.contains("/*") {
        return Err("SQL comments are not allowed in read-only memory queries");
    }
    let tokens: Vec<String> = trimmed
        .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .filter(|s| !s.is_empty())
        .map(|s| s.to_ascii_uppercase())
        .collect();
    let Some(first) = tokens.first() else {
        return Err("SQL query cannot be empty");
    };
    if first != "SELECT" && first != "WITH" {
        return Err("Only read-only SELECT or WITH queries are permitted");
    }
    const FORBIDDEN_KEYWORDS: &[&str] = &[
        "INSERT",
        "UPDATE",
        "DELETE",
        "DROP",
        "ALTER",
        "CREATE",
        "REPLACE",
        "PRAGMA",
        "ATTACH",
        "DETACH",
        "VACUUM",
        "REINDEX",
        "TRIGGER",
        "GRANT",
        "REVOKE",
        "LOAD_EXTENSION",
    ];
    for tok in &tokens {
        if FORBIDDEN_KEYWORDS.contains(&tok.as_str()) {
            return Err("Write, DDL, and administrative SQL keywords are forbidden");
        }
    }
    const FORBIDDEN_TABLES: &[&str] = &[
        "WORKSPACE_SETTINGS",
        "GRANTS",
        "WORK_GRANTS",
        "TRIGGERS",
        "CHANNEL_INBOX",
        "SQLITE_MASTER",
        "SQLITE_SCHEMA",
    ];
    for tok in &tokens {
        if FORBIDDEN_TABLES.contains(&tok.as_str()) {
            return Err("Query references a restricted table outside the memory event log");
        }
    }
    Ok(trimmed.to_string())
}

/// Execute a validated read-only SQL query against the local SQLite memory event log.
pub(crate) fn query_memory_readonly(
    connection: &db::Connection,
    sql: &str,
    limit: usize,
) -> Result<Value, PersistError> {
    let clean_sql = validate_readonly_memory_sql(sql).map_err(PersistError::Conflict)?;
    let max_rows = limit.clamp(1, MAX_SQL_ROWS);
    let Some(sqlite) = connection.sqlite() else {
        return Err(PersistError::Conflict(
            "Ad-hoc read-only SQL memory queries are currently supported on the local SQLite store; use memory_search or memory_read on PostgreSQL.",
        ));
    };

    let mut stmt = sqlite.prepare(&clean_sql)?;
    if !stmt.readonly() {
        return Err(PersistError::Conflict(
            "SQLite rejected query because it is not strictly read-only",
        ));
    }
    let columns: Vec<String> = stmt
        .column_names()
        .into_iter()
        .map(str::to_string)
        .collect();
    let col_count = columns.len();
    let mut rows_iter = stmt.query([])?;
    let mut rows_out: Vec<Value> = Vec::new();
    let mut truncated = false;

    while let Some(row) = rows_iter.next()? {
        if rows_out.len() >= max_rows {
            truncated = true;
            break;
        }
        let mut obj = serde_json::Map::with_capacity(col_count);
        for (idx, col_name) in columns.iter().enumerate().take(col_count) {
            let val = match row.get_ref(idx)? {
                rusqlite::types::ValueRef::Null => Value::Null,
                rusqlite::types::ValueRef::Integer(i) => json!(i),
                rusqlite::types::ValueRef::Real(f) => json!(f),
                rusqlite::types::ValueRef::Text(bytes) => {
                    let s = String::from_utf8_lossy(bytes);
                    if s.len() > MAX_CELL_BYTES {
                        let clipped: String = s.chars().take(1024).collect();
                        json!(format!("{clipped}…"))
                    } else {
                        json!(s.as_ref())
                    }
                }
                rusqlite::types::ValueRef::Blob(bytes) => {
                    json!(format!("<blob {} bytes>", bytes.len()))
                }
            };
            obj.insert(col_name.clone(), val);
        }
        rows_out.push(Value::Object(obj));
    }

    Ok(json!({
        "columns": columns,
        "rows": rows_out,
        "row_count": rows_out.len(),
        "truncated": truncated,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{SqliteStore, Store};
    use cuemesh_core::SessionRecord;

    #[tokio::test]
    async fn fts5_search_cjk_fallback_window_read_and_readonly_sql_guard() {
        let store = SqliteStore::open_memory().unwrap();
        store.migrate().await.unwrap();

        store
            .upsert_session(&SessionRecord {
                id: "personal_default".into(),
                agent_id: "default".into(),
                status: "active".into(),
                created_at: "2026-12-08T00:00:00Z".into(),
                updated_at: "2026-12-08T00:00:00Z".into(),
                closed_at: None,
            })
            .await
            .unwrap();

        let msgs = [
            (
                "m0",
                "user",
                "Remember we migrated inventory prices to prc_v2 column in items_g2",
            ),
            (
                "m1",
                "assistant",
                "Noted. Post-migration queries use prc_v2 on items_g2.",
            ),
            ("m2", "user", "请帮我去 PC8 上打开 Blender 渲染主镜头"),
            ("m3", "assistant", "已在 PC8 上触发 Blender 渲染任务。"),
        ];
        for (idx, (id, role, content)) in msgs.iter().enumerate() {
            store
                .append_message(&MessageRecord {
                    id: (*id).into(),
                    session_id: "personal_default".into(),
                    role: (*role).into(),
                    content: (*content).into(),
                    seq: idx as i64,
                    created_at: format!("2026-12-08T00:0{idx}:00Z"),
                    context: Some(json!({ "attrs": { "origin_node_id": "node_pc8" } })),
                })
                .await
                .unwrap();
        }

        // 1. FTS5 search finds exact technical identifier
        let hits = store
            .search_messages_fts(Some("personal_default"), "prc_v2 items_g2", 10)
            .await
            .unwrap();
        assert_eq!(hits.len(), 2);
        assert_eq!(hits[0].origin_node_id.as_deref(), Some("node_pc8"));

        // 2. CJK substring search works cleanly
        let cjk_hits = store
            .search_messages_fts(Some("personal_default"), "渲染主镜头", 10)
            .await
            .unwrap();
        assert_eq!(cjk_hits.len(), 1);
        assert_eq!(cjk_hits[0].seq, 2);

        // 3. Verbatim window read returns exact range
        let window = store
            .read_message_window("personal_default", 1, 2, 10)
            .await
            .unwrap();
        assert_eq!(window.len(), 2);
        assert_eq!(window[0].seq, 1);
        assert_eq!(window[1].seq, 2);

        // 4. Read-only SQL succeeds for SELECT and rejects mutations / restricted tables
        let res = store
            .query_memory_readonly(
                "SELECT seq, role FROM messages WHERE session_id = 'personal_default' ORDER BY seq ASC",
                10,
            )
            .await
            .unwrap();
        assert_eq!(res["row_count"], 4);
        assert_eq!(res["truncated"], false);

        assert!(store
            .query_memory_readonly("DROP TABLE messages", 10)
            .await
            .is_err());
        assert!(store
            .query_memory_readonly("SELECT * FROM workspace_settings", 10)
            .await
            .is_err());
        assert!(store
            .query_memory_readonly("PRAGMA table_info(messages)", 10)
            .await
            .is_err());
    }
}
