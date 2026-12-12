//! Bitter-Lesson L1/L2 memory persistence:
//! - L1 local SQLite FTS5 full-text index (`messages_fts`) maintained by triggers
//! - L2 lossless verbatim window reads (`read_message_window`)
//! - Strict read-only SQL query execution over memory/event tables (`query_memory_readonly`)

use crate::{db, db::OptionalExtension, PersistError};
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
    // All four objects are installed in the same transaction. Once present,
    // triggers maintain the index, so a service restart needs no transcript
    // scan. In particular, message_id is an UNINDEXED FTS5 column.
    let installed: bool = connection.query_row(
        "SELECT count(*)=4 FROM sqlite_schema
         WHERE (type='table' AND name='messages_fts')
            OR (type='trigger' AND tbl_name='messages'
                AND name IN ('messages_fts_ai','messages_fts_ad','messages_fts_au'))",
        [],
        |row| row.get(0),
    )?;
    if installed {
        return migrate_context_fts(connection);
    }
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

        -- First install or repair an incomplete trigger set in one pass.
        DELETE FROM messages_fts;
        INSERT INTO messages_fts(message_id, session_id, role, content)
        SELECT m.id, m.session_id, m.role, m.content
        FROM messages m;
        "#,
    )?;
    migrate_context_fts(connection)
}

// Only these projections may influence context search. Event titles, raw
// tool responses, command arguments, task options and errors stay unindexed.
const TOOL_EVENTS: &str = "event_type IN ('prompt.tool.completed','prompt.tool.failed')";
const TOOL_RUNS: &str = "kind = 'mcp-tool' AND finished_at IS NOT NULL";
const EVENT_TEXT: &str = "coalesce(json_extract(e.data_json,'$.tool_name'),'') || ' ' || coalesce(json_extract(e.data_json,'$.status'),'')";
const RUN_TEXT: &str = "coalesce(r.tool,'') || ' ' || r.status";

// Never stringify nested payloads supplied in place of tool labels. Legacy
// events may omit either label, but their run identity must be a string.
fn scalar_event_fields(sqlite: bool) -> &'static str {
    if sqlite {
        "json_type(data_json,'$.run_id')='text'
         AND coalesce(json_type(data_json,'$.tool_name'),'text') IN ('text','null')
         AND coalesce(json_type(data_json,'$.status'),'text') IN ('text','null')"
    } else {
        "jsonb_typeof(data_json::jsonb->'run_id')='string'
         AND coalesce(jsonb_typeof(data_json::jsonb->'tool_name'),'string') IN ('string','null')
         AND coalesce(jsonb_typeof(data_json::jsonb->'status'),'string') IN ('string','null')"
    }
}

/// Runs inside the same IMMEDIATE transaction as messages_fts. FTS5 stores
/// postings only. Stable INTEGER keys keep text primary keys (including event
/// IDs) distinct across sources and survive VACUUM of the source tables.
fn migrate_context_fts(db: &rusqlite::Connection) -> Result<(), PersistError> {
    let installed: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='context_text_fts')",
        [],
        |row| row.get(0),
    )?;
    if installed {
        return Ok(());
    }
    db.execute_batch(
        "CREATE TABLE context_text_keys (
            docid INTEGER PRIMARY KEY, source TEXT NOT NULL, source_id TEXT NOT NULL,
            UNIQUE(source, source_id)
         );
         CREATE VIRTUAL TABLE context_text_fts USING fts5(
            terms, content='', contentless_delete=1, tokenize='unicode61'
         );
         CREATE INDEX context_receipts_by_run
            ON events(session_id,json_extract(data_json,'$.run_id'),seq)
            WHERE event_type IN ('prompt.tool.completed','prompt.tool.failed');",
    )?;

    // The SQL fragments are all private constants. Use the same projection
    // for existing rows and subsequent writes. Updating a lease costs no FTS work.
    let receipts = format!("{TOOL_EVENTS} AND {}", scalar_event_fields(true));
    for (table, alias, fields, condition, terms) in [
        ("tasks", "t", "id,session_id,prompt", "1", "t.prompt"),
        (
            "runs",
            "r",
            "id,session_id,kind,tool,status,finished_at",
            TOOL_RUNS,
            RUN_TEXT,
        ),
        (
            "events",
            "e",
            "id,session_id,event_type,data_json",
            receipts.as_str(),
            EVENT_TEXT,
        ),
    ] {
        let insert = |one: bool| {
            let scope = if one { "AND id = new.id" } else { "" };
            let key = if one { "AND k.source_id = new.id" } else { "" };
            format!(
                "INSERT INTO context_text_keys(source,source_id)
                   SELECT '{table}',id FROM {table}
                   WHERE session_id IS NOT NULL AND {condition} {scope};
                 INSERT INTO context_text_fts(rowid,terms)
                   SELECT k.docid, {terms} FROM context_text_keys k
                   JOIN {table} {alias} ON {alias}.id=k.source_id
                   WHERE k.source='{table}' {key};"
            )
        };
        let delete = format!(
            "DELETE FROM context_text_fts WHERE rowid = (
                 SELECT docid FROM context_text_keys WHERE source='{table}' AND source_id=old.id
             );
             DELETE FROM context_text_keys WHERE source='{table}' AND source_id=old.id;"
        );
        let guard = if table == "events" {
            "WHEN new.event_type IN ('prompt.tool.completed','prompt.tool.failed')"
        } else {
            ""
        };
        let backfill = insert(false);
        let add = insert(true);
        db.execute_batch(&format!(
            "{backfill}
             CREATE TRIGGER context_{table}_ai AFTER INSERT ON {table} {guard} BEGIN
                {add}
             END;
             CREATE TRIGGER context_{table}_ad AFTER DELETE ON {table} BEGIN
                {delete}
             END;
             CREATE TRIGGER context_{table}_au AFTER UPDATE OF {fields} ON {table} BEGIN
                {delete}
                {add}
             END;"
        ))?;
    }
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

/// The authorized context search projection contains no raw context or event data.
#[derive(Debug)]
pub struct ContextHit {
    pub agent_id: String,
    pub session_id: String,
    pub record_id: String,
    pub created_at: String,
    pub summary: String,
    pub source: ContextSource,
}

#[derive(Debug)]
pub enum ContextSource {
    Message {
        role: String,
        seq: i64,
        run_id: Option<String>,
    },
    Task,
    ToolRun,
    ToolEvent,
}

#[derive(Debug)]
pub struct ToolReceipt {
    pub seq: i64,
    pub event_type: String,
    pub tool: String,
    pub status: String,
}

/// Parameter-free WITH prefix defining visible(id, agent_id) for the active
/// account's connection. Append a SELECT or a comma and further CTEs.
/// Treat non-object entries and non-boolean visibility flags as hidden. Iterate
/// keys as data, so quotes and dots in session IDs cannot select a JSON path.
pub(crate) fn visible_sessions(sqlite: bool) -> String {
    let (metadata, root) = if sqlite {
        (
            "SELECT j.key FROM settings, json_each(doc) j
          WHERE CASE WHEN j.type <> 'object' THEN 1 ELSE
             coalesce(json_type(j.value,'$.deleted'),'false') <> 'false'
          OR coalesce(json_type(j.value,'$.archived'),'false') <> 'false'
          OR coalesce(json_type(j.value,'$.private'),'false') <> 'false'
          OR coalesce(json_type(j.value,'$.hidden'),'false') <> 'false' END",
            "json_type(doc) = 'object'",
        )
    } else {
        (
            "SELECT j.key FROM settings, jsonb_each(doc::jsonb) j
          WHERE jsonb_typeof(j.value) <> 'object'
             OR coalesce(j.value->'deleted','false'::jsonb) <> 'false'::jsonb
             OR coalesce(j.value->'archived','false'::jsonb) <> 'false'::jsonb
             OR coalesce(j.value->'private','false'::jsonb) <> 'false'::jsonb
             OR coalesce(j.value->'hidden','false'::jsonb) <> 'false'::jsonb",
            "jsonb_typeof(doc::jsonb) = 'object'",
        )
    };
    format!(
        "WITH settings(doc) AS (
             SELECT coalesce((SELECT value FROM workspace_settings WHERE key='session_threads'),'{{}}')
         ), hidden(id) AS ({metadata}),
         visible AS NOT MATERIALIZED (
             SELECT id,agent_id FROM sessions
             WHERE status NOT IN ('archived','deleted')
               AND (SELECT {root} FROM settings) AND id NOT IN (SELECT id FROM hidden)
         )"
    )
}

pub(crate) fn visible_context_client(
    db: &db::Connection,
    session_id: &str,
) -> Result<Option<String>, PersistError> {
    let visible = visible_sessions(db.sqlite().is_some());
    Ok(db
        .query_row(
            &format!("{visible} SELECT agent_id FROM visible WHERE id=?1"),
            [session_id],
            |r| r.get(0),
        )
        .optional()?)
}

/// The receipt index matches only terminal events, even after thousands of deltas.
pub(crate) fn context_tool_receipts(
    db: &db::Connection,
    session_id: &str,
    run_id: &str,
    limit: usize,
) -> Result<Vec<ToolReceipt>, PersistError> {
    let fields = scalar_event_fields(db.sqlite().is_some());
    let mut stmt = db.prepare(&format!(
        "SELECT seq,event_type,substr(json_extract(data_json,'$.tool_name'),1,192),
             substr(json_extract(data_json,'$.status'),1,96)
         FROM events WHERE session_id=?1 AND json_extract(data_json,'$.run_id')=?2
             AND {TOOL_EVENTS} AND {fields} ORDER BY seq ASC LIMIT ?3"
    ))?;
    let rows = stmt
        .query_map(
            params![session_id, run_id, limit.clamp(1, MAX_READ_LIMIT) as i64],
            |row| {
                Ok(ToolReceipt {
                    seq: row.get(0)?,
                    event_type: row.get(1)?,
                    tool: row.get::<Option<String>>(2)?.unwrap_or_default(),
                    status: row.get::<Option<String>>(3)?.unwrap_or_default(),
                })
            },
        )?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(rows)
}

fn context_hit(row: &db::Row<'_, '_>) -> rusqlite::Result<ContextHit> {
    let source = match row.get::<String>(0)?.as_str() {
        "messages" => ContextSource::Message {
            role: row.get(6)?,
            seq: row.get(7)?,
            run_id: row.get(8)?,
        },
        "tasks" => ContextSource::Task,
        "runs" => ContextSource::ToolRun,
        "events" => ContextSource::ToolEvent,
        _ => return Err(rusqlite::Error::InvalidQuery),
    };
    Ok(ContextHit {
        agent_id: row.get(1)?,
        session_id: row.get(2)?,
        record_id: row.get(3)?,
        created_at: row.get(4)?,
        summary: row.get(5)?,
        source,
    })
}

/// All fragments come from this module. The four inputs are always parameters.
/// FTS and literal lookup share the same joins, eligibility checks and final limit.
fn context_sql(sqlite: bool, fts: bool) -> String {
    let visible = visible_sessions(sqlite);
    let literal = |text: &str| {
        if sqlite {
            format!("instr(lower({text}), lower(?1)) > 0")
        } else {
            format!("strpos(lower({text}), lower(?1)) > 0")
        }
    };
    let (message_join, message_filter, message_summary, message_rank, indexed, rank) = if fts {
        (
            "JOIN messages_fts ON messages_fts.message_id=m.id",
            "messages_fts MATCH ?1".to_owned(),
            "substr(snippet(messages_fts,3,'','','…',24),1,512)",
            "messages_fts.rank",
            ", matched AS NOT MATERIALIZED (
                SELECT k.source,k.source_id,context_text_fts.rank AS relevance
                FROM context_text_fts JOIN context_text_keys k ON k.docid=context_text_fts.rowid
                WHERE context_text_fts MATCH ?1
             )",
            "hit.relevance",
        )
    } else {
        (
            "",
            literal("m.content"),
            "substr(m.content,1,512)",
            "0",
            "",
            "0",
        )
    };
    let matching = |source: &str, id: &str, text: &str| {
        if fts {
            format!("JOIN matched hit ON hit.source='{source}' AND hit.source_id={id}")
        } else {
            format!("AND {}", literal(text))
        }
    };
    let tasks = matching("tasks", "t.id", "t.prompt");
    let runs = matching("runs", "r.id", RUN_TEXT);
    let events = matching("events", "e.id", EVENT_TEXT);
    let fields = scalar_event_fields(sqlite);
    // Project a run reference only if a real prompt with the canonical ID
    // agrees on both the session and the agent. Imported IDs alone prove nothing.
    format!(
        "{visible},
         allowed AS NOT MATERIALIZED (
            SELECT * FROM visible
            WHERE (CAST(?2 AS TEXT) IS NULL OR agent_id=?2)
              AND (CAST(?3 AS TEXT) IS NULL OR id=?3)
         ) {indexed},
         receipts AS (
            SELECT s.agent_id, s.id AS session_id, t.id AS run_id, e.created_at,
                   substr({EVENT_TEXT},1,192) AS summary, {rank} AS relevance,
                   row_number() OVER (PARTITION BY t.id ORDER BY e.seq DESC) AS pos
            FROM events e
            JOIN tasks t ON t.id=json_extract(e.data_json,'$.run_id') AND t.session_id=e.session_id
            JOIN allowed s ON s.id=e.session_id AND s.agent_id=t.agent_id {events}
            WHERE e.event_type IN ('prompt.tool.completed','prompt.tool.failed') AND {fields}
         )
         SELECT 'messages' AS source,s.agent_id,m.session_id,m.id AS record_id,m.created_at,
                {message_summary} AS summary,m.role,m.seq,t.id AS run_id,{message_rank} AS relevance
         FROM messages m {message_join}
         JOIN allowed s ON s.id=m.session_id
         LEFT JOIN tasks t ON t.id=CASE WHEN length(m.id)>5+length(m.role)
                THEN substr(m.id,5,length(m.id)-5-length(m.role)) END
             AND t.agent_id=s.agent_id AND t.session_id=m.session_id AND t.kind='prompt'
             AND m.id='msg_' || t.id || '_' || m.role
         WHERE m.role IN ('user','assistant') AND m.seq>=0
           AND substr(m.id,1,11)<>'compact_cp_' AND {message_filter}
         UNION ALL
         SELECT 'tasks',s.agent_id,t.session_id,t.id,t.created_at,
                substr(t.prompt,1,512),NULL,NULL,NULL,{rank}
         FROM tasks t JOIN allowed s ON s.id=t.session_id AND s.agent_id=t.agent_id {tasks}
         WHERE NOT EXISTS (
             SELECT 1 FROM messages u WHERE u.id='msg_' || t.id || '_user'
               AND u.role='user' AND u.session_id=t.session_id AND u.content=t.prompt
               AND t.kind='prompt'
         )
         UNION ALL
         SELECT 'runs',s.agent_id,r.session_id,r.id,r.created_at,
                substr({RUN_TEXT},1,192),NULL,NULL,NULL,{rank}
         FROM runs r JOIN allowed s ON s.id=r.session_id AND s.agent_id=r.agent_id {runs}
         WHERE r.kind='mcp-tool' AND r.finished_at IS NOT NULL
         UNION ALL
         SELECT 'events',agent_id,session_id,run_id,created_at,summary,NULL,NULL,NULL,relevance
         FROM receipts WHERE pos=1
         ORDER BY relevance ASC,created_at DESC,record_id ASC,source ASC LIMIT ?4"
    )
}

pub(crate) fn search_context_history(
    db: &db::Connection,
    agent: Option<&str>,
    session: Option<&str>,
    query: &str,
    limit: usize,
) -> Result<Vec<ContextHit>, PersistError> {
    let query = query.trim();
    if query.is_empty() || query.len() > 256 {
        return Err(PersistError::InvalidInput("invalid context search text"));
    }
    let sqlite = db.sqlite().is_some();
    let limit = limit.clamp(1, MAX_READ_LIMIT) as i64;
    let search = |terms: &str, fts: bool| -> Result<Vec<ContextHit>, PersistError> {
        let mut stmt = db.prepare(&context_sql(sqlite, fts))?;
        Ok(stmt
            .query_map(params![terms, agent, session, limit], context_hit)?
            .collect::<Result<Vec<_>, _>>()?)
    };
    if let Some(terms) = build_fts5_query(query).filter(|_| sqlite) {
        let hits = search(&terms, true)?;
        if !hits.is_empty() {
            return Ok(hits);
        }
    }
    // PostgreSQL uses real, parameterized substring matching. No FTS5
    // emulation, wildcard interpretation, or conversion of database errors to misses.
    search(query, false)
}

pub(crate) fn message_from_row(row: &db::Row<'_, '_>) -> rusqlite::Result<MessageRecord> {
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
        .query_map(params![session_id, low, high, cap], message_from_row)?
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
        if FORBIDDEN_TABLES.contains(&tok.as_str())
            || tok.starts_with("RECALL_")
            || tok.starts_with("CONTEXT_TEXT_")
        {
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

    #[test]
    fn agent_sql_cannot_read_derived_term_queues_or_vector_storage() {
        for table in [
            "recall_term_keys",
            "recall_terms_fts_data",
            "recall_term_progress",
            "recall_vectors",
            "recall_memory_fts",
            "context_text_keys",
            "context_text_fts_idx",
        ] {
            let statement = format!("SELECT * FROM {table}");
            assert!(validate_readonly_memory_sql(&statement).is_err(), "{table}");
        }
    }

    #[tokio::test]
    async fn reopening_skips_backfill_but_repairs_a_missing_trigger() {
        let store = SqliteStore::open_memory().unwrap();
        store.migrate().await.unwrap();
        let guard = store.connection().unwrap();
        let db = guard.sqlite().unwrap();
        db.execute_batch(
            "INSERT INTO sessions(id,agent_id,status,created_at,updated_at)
                          VALUES ('one','maya','open','0','0');
                          INSERT INTO messages(id,session_id,role,content,seq,created_at)
                          VALUES('a','one','user','existing',0,'0')",
        )
        .unwrap();
        // A read-only migration with an intact schema must never touch FTS.
        db.execute_batch("PRAGMA query_only=ON").unwrap();
        migrate_sqlite_fts(db).unwrap();
        db.execute_batch(
            "PRAGMA query_only=OFF; DROP TRIGGER messages_fts_ai;
                          INSERT INTO messages(id,session_id,role,content,seq,created_at)
                          VALUES('b','one','user','missed',1,'1')",
        )
        .unwrap();
        migrate_sqlite_fts(db).unwrap();
        let count: i64 = db
            .query_row("SELECT count(*) FROM messages_fts", [], |row| row.get(0))
            .unwrap();
        assert_eq!(count, 2);
    }

    #[tokio::test]
    async fn context_history_backfills_old_rows_and_tracks_transactional_changes() {
        let store = SqliteStore::open_memory().unwrap();
        {
            let guard = store.connection().unwrap();
            let db = guard.sqlite().unwrap();
            // A database from before context indexing, with no new writes
            // between migration and the first read.
            db.execute_batch(
                r#"
                CREATE TABLE sessions(id TEXT PRIMARY KEY,agent_id TEXT,status TEXT);
                CREATE TABLE workspace_settings(key TEXT PRIMARY KEY,value TEXT);
                CREATE TABLE messages(id TEXT PRIMARY KEY,session_id TEXT,role TEXT,content TEXT,
                    seq INTEGER,created_at TEXT,context_json TEXT);
                CREATE TABLE tasks(id TEXT PRIMARY KEY,session_id TEXT,agent_id TEXT,kind TEXT,
                    prompt TEXT,created_at TEXT);
                CREATE TABLE runs(id TEXT PRIMARY KEY,session_id TEXT,agent_id TEXT,kind TEXT,
                    tool TEXT,status TEXT,finished_at TEXT,created_at TEXT);
                CREATE TABLE events(id TEXT PRIMARY KEY,session_id TEXT,seq INTEGER,event_type TEXT,
                    data_json TEXT,created_at TEXT);
                INSERT INTO sessions VALUES ('s1','maya','open'),('s2','other','open');
                INSERT INTO messages VALUES ('old','s1','user','oldmessage',37,'1','{"app":"maya"}');
                INSERT INTO tasks VALUES ('t1','s1','maya','prompt','oldtask 渲染主镜头 storyboard','1');
                INSERT INTO runs VALUES ('r1','s1','maya','mcp-tool','oldtool','succeeded','3','2');
                INSERT INTO events VALUES ('e1','s1',0,'prompt.tool.completed',
                    '{"run_id":"t1","tool_name":"oldreceipt","status":"done","args":"privatevalue"}','4');
                "#,
            ).unwrap();
            for _ in 0..2 {
                let tx = db.unchecked_transaction().unwrap();
                migrate_sqlite_fts(&tx).unwrap();
                tx.commit().unwrap();
            }
            assert_eq!(
                db.query_row("SELECT count(*) FROM context_text_keys", [], |r| r
                    .get::<_, i64>(0))
                    .unwrap(),
                3
            );
            let copies: i64 = db
                .query_row(
                    "SELECT count(*) FROM sqlite_master WHERE name='context_text_fts_content'",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(copies, 0, "contentless FTS must not store another copy");
            let tx = db.unchecked_transaction().unwrap();
            tx.execute("UPDATE tasks SET prompt='rolledback' WHERE id='t1'", [])
                .unwrap();
            tx.rollback().unwrap();
        }
        let lookup =
            |q: &'static str| store.search_context_history(Some("maya"), Some("s1"), q, 10);
        for (q, id) in [
            ("oldmessage", "old"),
            ("oldtask", "t1"),
            // A literal substring fallback cannot satisfy this token pair.
            ("oldtask storyboard", "t1"),
            ("渲染主", "t1"),
            ("oldtool", "r1"),
            ("oldreceipt", "t1"),
        ] {
            let hits = lookup(q).await.unwrap();
            assert_eq!(hits.len(), 1, "{q}");
            assert_eq!(hits[0].record_id, id);
        }
        assert!(lookup("privatevalue").await.unwrap().is_empty());
        assert!(lookup("rolledback").await.unwrap().is_empty());
        assert!(store.get_message("s2", "old").await.unwrap().is_none());
        assert!(store.get_message("s1", "ol").await.unwrap().is_none());
        let old = store.get_message("s1", "old").await.unwrap().unwrap();
        assert_eq!(old.seq, 37);
        assert_eq!(old.context.unwrap()["app"], "maya");
        {
            let guard = store.connection().unwrap();
            guard.sqlite().unwrap().execute_batch(
                r#"
                UPDATE tasks SET prompt='changedtask' WHERE id='t1';
                UPDATE runs SET tool='changedtool' WHERE id='r1';
                UPDATE events SET data_json='{"run_id":"t1","tool_name":"changedreceipt"}' WHERE id='e1';
                "#,
            ).unwrap();
        }
        for suffix in ["task", "tool", "receipt"] {
            assert!(store
                .search_context_history(None, None, &format!("old{suffix}"), 10)
                .await
                .unwrap()
                .is_empty());
            assert_eq!(
                store
                    .search_context_history(None, None, &format!("changed{suffix}"), 10)
                    .await
                    .unwrap()
                    .len(),
                1
            );
        }
        {
            let guard = store.connection().unwrap();
            let db = guard.sqlite().unwrap();
            db.execute_batch("DELETE FROM tasks; DELETE FROM events; DELETE FROM runs;")
                .unwrap();
            assert_eq!(
                db.query_row("SELECT count(*) FROM context_text_keys", [], |r| r
                    .get::<_, i64>(0))
                    .unwrap(),
                0
            );
        }
        assert!(lookup("changedreceipt").await.unwrap().is_empty());
    }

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
