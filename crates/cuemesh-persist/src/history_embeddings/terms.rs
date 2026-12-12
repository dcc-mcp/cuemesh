//! On-demand lexical recall over the same scoped passages as local vectors.
//! Indexed text comes only from Selection::lookup (the first 1,024 characters).
//! No history context, tool arguments or second plaintext body is persisted.
use super::{
    visible_sessions, Connection, HistoryEmbeddings, OptionalExtension, Passage, PersistError,
    Selection,
};
use rusqlite::params;
use tokens::Query;

mod queue;
mod tokens;

#[derive(Debug)]
pub struct TextPage {
    pub hits: Vec<Passage>,
    /// A unique complete identifier match or decisive top-five term coverage.
    /// Always false while the current selection still has pending work.
    pub strong: bool,
    pub exact_id: bool,
    pub pending: bool,
}

/// Shared by discovery, the change queue, exact ID matching and BM25. Join
/// eligible records before LIMIT, then use the canonical lookup for projection.
fn eligible(scope: &Selection) -> String {
    match scope {
        Selection::Messages { .. } => format!(
            "{}, eligible AS NOT MATERIALIZED (
              SELECT m.id FROM messages m JOIN visible s ON s.id=m.session_id
              WHERE (?1 IS NULL OR s.agent_id=?1) AND (?2 IS NULL OR m.session_id=?2)
                AND m.role IN ('user','assistant') AND m.seq>=0
                AND substr(m.id,1,11)<>'compact_cp_'
            )", visible_sessions(true)
        ),
        Selection::Memories { .. } =>
            "WITH eligible AS NOT MATERIALIZED (
               SELECT id FROM agent_memories WHERE agent_id=?1 AND ?2 IS NULL AND content IS NOT NULL
             )".to_owned(),
    }
}

fn matches(
    db: &Connection,
    scope: &Selection,
    expression: &str,
    limit: usize,
    ranked: bool,
) -> Result<Vec<String>, PersistError> {
    let (agent, session) = scope.filters();
    // CROSS JOIN keeps the FTS posting list as the driving input. The ID
    // probe only needs two authorized rows to distinguish uniqueness.
    let order = if ranked {
        "ORDER BY bm25(recall_terms_fts,1.0,0.0), k.record_id"
    } else {
        ""
    };
    let sql = format!(
        "{} SELECT k.record_id FROM recall_terms_fts
         CROSS JOIN recall_term_keys k ON k.docid=recall_terms_fts.rowid
         CROSS JOIN eligible e ON e.id=k.record_id
         WHERE recall_terms_fts MATCH ?4 AND k.source=?3 AND k.dirty=0
         {order} LIMIT ?5",
        eligible(scope)
    );
    let mut stmt = db.prepare_cached(&sql)?;
    let ids = stmt
        .query_map(
            params![agent, session, scope.source(), expression, limit as i64],
            |row| row.get(0),
        )?
        .collect::<Result<Vec<String>, _>>()?;
    Ok(ids)
}

fn rank(
    db: &Connection,
    scope: &Selection,
    query: &Query,
    limit: usize,
    pending: bool,
) -> Result<TextPage, PersistError> {
    let mut ids = matches(db, scope, &query.words, limit.max(5), true)?;
    let mut exact_id = false;
    if let Some(complete) = &query.ids {
        let full = matches(db, scope, complete, 2, false)?;
        if let [first] = full.as_slice() {
            ids.retain(|id| id != first);
            ids.insert(0, first.clone());
            exact_id = !pending;
        }
    }
    let mut hits = Vec::new();
    for id in ids.into_iter().take(limit.max(5)) {
        if let Some(passage) = scope.lookup(db, &id)? {
            hits.push(passage);
        }
    }
    let strong = !pending && (exact_id || query.strong_text(&hits));
    hits.truncate(limit);
    // Non-adjacent CJK characters can help a sparse page (断骨 versus
    // 骨骼…断开). They cannot displace a word hit or close the semantic gate.
    if !strong && hits.len() < limit {
        if let Some(chars) = &query.characters {
            for id in matches(db, scope, chars, limit, true)? {
                if hits.iter().any(|p| p.id == id) {
                    continue;
                }
                if let Some(item) = scope.lookup(db, &id)? {
                    hits.push(item);
                }
                if hits.len() == limit {
                    break;
                }
            }
        }
    }
    Ok(TextPage {
        hits,
        strong,
        exact_id,
        pending,
    })
}

impl HistoryEmbeddings {
    /// Continue an existing scoped terms backfill without repeating the
    /// search or retaining the caller's query in a background job.
    pub async fn advance_terms(&self, scope: &Selection) -> Result<bool, PersistError> {
        let scope = scope.clone();
        self.run(true, move |db| {
            if queue::ready(db, &scope)? {
                return Ok(false);
            }
            queue::advance(db, &scope)
        })
        .await
    }

    /// Advance a bounded batch for this authorized selection, if necessary,
    /// and return at most 50 matches. A warm call uses only the read pool.
    pub async fn ranked_terms(
        &self,
        scope: &Selection,
        q: &str,
        limit: usize,
    ) -> Result<TextPage, PersistError> {
        let q = q.trim();
        let (agent, session) = scope.filters();
        if q.len() > 256
            || q.contains('\0')
            || !q.chars().any(char::is_alphanumeric)
            || [agent, session]
                .into_iter()
                .flatten()
                .any(|v| v.trim().is_empty() || v.contains('\0') || v.len() > 256)
        {
            return Err(PersistError::InvalidInput("invalid lexical recall request"));
        }
        let limit = limit.clamp(1, 50);
        let query = Query::new(q);
        let scope = scope.clone();
        let check_scope = scope.clone();
        let check_query = query.clone();
        if let Some(page) = self
            .run(false, move |db| {
                if queue::ready(db, &check_scope)? {
                    rank(db, &check_scope, &check_query, limit, false).map(Some)
                } else {
                    Ok(None)
                }
            })
            .await?
        {
            return Ok(page);
        }
        self.run(true, move |db| {
            let pending = queue::advance(db, &scope)?;
            rank(db, &scope, &query, limit, pending)
        })
        .await
    }
}
