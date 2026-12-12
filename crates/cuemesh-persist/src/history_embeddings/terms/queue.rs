//! Bound text processing per request. The steady state needs only a cursor
//! probe, an indexed dirty-queue probe and the query's actual posting lists.
use super::{tokens, Connection, OptionalExtension, PersistError, Selection};
use rusqlite::params;

const INDEX_BATCH: usize = 128;

enum Cursor {
    Discover(Option<String>),
    Complete,
}

fn cursor(db: &Connection, scope: &Selection) -> Result<Cursor, PersistError> {
    let (agent, session) = scope.filters();
    // A completed broader scope also covers any narrower selection. A
    // partially built scope owns its cursor exclusively.
    let mut stmt = db.prepare_cached(
        "SELECT next_id FROM recall_term_progress
         WHERE source=?1 AND agent IN ('',?2) AND session IN ('',?3)
           AND (next_id IS NULL OR (agent=?2 AND session=?3))
         ORDER BY next_id IS NULL DESC LIMIT 1",
    )?;
    let row: Option<Option<String>> = stmt
        .query_row(
            params![scope.source(), agent.unwrap_or(""), session.unwrap_or("")],
            |r| r.get(0),
        )
        .optional()?;
    Ok(match row {
        Some(None) => Cursor::Complete,
        other => Cursor::Discover(other.flatten()),
    })
}

fn queued(db: &Connection, scope: &Selection, limit: usize) -> Result<Vec<String>, PersistError> {
    let (agent, session) = scope.filters();
    let bucket = match scope {
        Selection::Messages { .. } => session,
        Selection::Memories { .. } => agent,
    };
    let clause = if bucket.is_some() {
        "AND k.bucket=?4"
    } else {
        ""
    };
    let sql = format!(
        "{} SELECT k.record_id FROM recall_term_keys k INDEXED BY recall_terms_dirty
         CROSS JOIN eligible e ON e.id=k.record_id
         WHERE k.dirty=1 AND k.source=?3 {clause}
         ORDER BY k.bucket,k.docid LIMIT ?5",
        super::eligible(scope)
    );
    let mut stmt = db.prepare_cached(&sql)?;
    let ids = stmt
        .query_map(
            params![agent, session, scope.source(), bucket, limit as i64],
            |r| r.get(0),
        )?
        .collect::<Result<_, _>>()?;
    Ok(ids)
}

pub(super) fn ready(db: &Connection, scope: &Selection) -> Result<bool, PersistError> {
    let installed: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='recall_term_progress' AND type='table')",
        [], |r| r.get(0),
    )?;
    Ok(installed
        && matches!(cursor(db, scope)?, Cursor::Complete)
        && queued(db, scope, 1)?.is_empty())
}

/// Keyset discovery never copies a table of old IDs into the queue. The
/// extra eligible ID is the next inclusive cursor and proves there is work.
fn discover(
    db: &Connection,
    scope: &Selection,
    ids: &mut Vec<String>,
) -> Result<bool, PersistError> {
    let Cursor::Discover(before) = cursor(db, scope)? else {
        return Ok(false);
    };
    let (agent, session) = scope.filters();
    let range = if before.is_some() { "AND e.id<=?4" } else { "" };
    let sql = format!(
        "{} SELECT CAST(e.id AS TEXT) FROM eligible e
         WHERE NOT EXISTS (SELECT 1 FROM recall_term_keys k
                            WHERE k.source=?3 AND k.record_id=CAST(e.id AS TEXT))
           {range} ORDER BY e.id DESC LIMIT ?5",
        super::eligible(scope)
    );
    let count = (INDEX_BATCH + 1 - ids.len()) as i64;
    let mut stmt = db.prepare_cached(&sql)?;
    let rows = stmt.query_map(
        params![agent, session, scope.source(), before, count],
        |r| r.get(0),
    )?;
    for row in rows {
        ids.push(row?);
    }
    let next = if ids.len() > INDEX_BATCH {
        ids.pop()
    } else {
        None
    };
    db.execute(
        "INSERT INTO recall_term_progress(source,agent,session,next_id)
         VALUES (?1,?2,?3,?4) ON CONFLICT(source,agent,session)
         DO UPDATE SET next_id=excluded.next_id",
        params![
            scope.source(),
            agent.unwrap_or(""),
            session.unwrap_or(""),
            next
        ],
    )?;
    Ok(next.is_some())
}

pub(super) fn advance(db: &Connection, scope: &Selection) -> Result<bool, PersistError> {
    db.execute_batch(include_str!("schema.sql"))?;
    let mut ids = queued(db, scope, INDEX_BATCH + 1)?;
    let pending = ids.len() > INDEX_BATCH || discover(db, scope, &mut ids)?;
    let mut assign = db.prepare_cached(
        "INSERT INTO recall_term_keys(source,record_id,bucket,dirty) VALUES (?1,?2,?3,0)
         ON CONFLICT(source,record_id) DO UPDATE SET dirty=0,bucket=excluded.bucket
         RETURNING docid",
    )?;
    let mut index = db.prepare_cached(
        "INSERT INTO recall_terms_fts(rowid,words,identifiers) VALUES (?1,?2,?3)",
    )?;
    for id in ids.into_iter().take(INDEX_BATCH) {
        if let Some(passage) = scope.lookup(db, &id)? {
            let bucket = match scope {
                Selection::Messages { .. } => &passage.session,
                Selection::Memories { .. } => &passage.agent,
            };
            // This record was just authorized by lookup in this transaction.
            // A bounded lookahead prevents a clipped ticket becoming exact.
            let mut lookahead = String::new();
            if passage.text.chars().count() == 1024 {
                let sql = match scope {
                    Selection::Messages { .. } => {
                        "SELECT substr(content,1025,2) FROM messages WHERE id=?1"
                    }
                    Selection::Memories { .. } => {
                        "SELECT substr(content,1025,2) FROM agent_memories WHERE id=?1"
                    }
                };
                lookahead = db.prepare_cached(sql)?.query_row([&id], |r| r.get(0))?;
            }
            let (words, ids) = tokens::document(&passage.text, &lookahead);
            let key: i64 = assign.query_row(params![scope.source(), id, bucket], |r| r.get(0))?;
            index.execute(params![key, words, ids])?;
        }
    }
    Ok(pending)
}
