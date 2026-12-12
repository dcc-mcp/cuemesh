//! Derived local vectors for the canonical dialogue and agent memory tables.
//! Scope is applied in SQLite before scoring. No token, raw text, message
//! context, private metadata or second copy of the transcript is stored here.
use crate::{
    context_index::semantic::normalized, memory_fts::visible_sessions, PersistError,
    RelationalStore,
};
use rusqlite::{params, Connection, OptionalExtension};
mod memories;
pub mod terms;
const WINDOW: usize = 4096;
const BATCH: usize = 32;

#[derive(Clone)]
pub struct HistoryEmbeddings(pub(crate) RelationalStore);

#[derive(Clone, Debug)]
pub enum Selection {
    Messages {
        agent: Option<String>,
        session: Option<String>,
    },
    Memories {
        agent: String,
    },
}

#[derive(Debug, PartialEq, Eq)]
pub struct Passage {
    pub agent: String,
    pub session: String,
    pub id: String,
    pub seq: Option<i64>,
    pub role: String,
    pub created_at: String,
    /// A bounded plain text prefix from the source. Redact before encoding.
    pub text: String,
}

pub struct Neighbors {
    pub hits: Vec<(Passage, f32)>,
    pub scored: usize,
    pub truncated: bool,
    pub pending: usize,
}

impl Selection {
    fn source(&self) -> &'static str {
        match self {
            Self::Messages { .. } => "message",
            Self::Memories { .. } => "memory",
        }
    }

    fn filters(&self) -> (Option<&str>, Option<&str>) {
        match self {
            Self::Messages { agent, session } => (agent.as_deref(), session.as_deref()),
            Self::Memories { agent } => (Some(agent), None),
        }
    }

    /// Choose only eligible IDs. Pull text only for a bounded encoding batch
    /// or the final top hits. The extra row provides an honest truncation bit.
    fn window(&self) -> String {
        match self {
            Self::Messages { .. } => format!(
                "{}, recent AS MATERIALIZED (
                  SELECT m.id, m.rowid AS ordinal FROM messages m
                  JOIN visible s ON s.id=m.session_id
                  WHERE (?1 IS NULL OR s.agent_id=?1) AND (?2 IS NULL OR m.session_id=?2)
                    AND m.seq>=0 AND m.role IN ('assistant','user')
                    AND substr(m.id,1,11)<>'compact_cp_'
                  ORDER BY m.rowid DESC LIMIT ?3
                )",
                visible_sessions(true)
            ),
            Self::Memories { .. } => "WITH recent AS MATERIALIZED (
                  SELECT CAST(id AS TEXT) AS id, id AS ordinal FROM agent_memories
                  WHERE agent_id=?1 AND ?2 IS NULL AND content IS NOT NULL
                  ORDER BY id DESC LIMIT ?3
                )"
            .to_owned(),
        }
    }

    fn lookup(&self, db: &Connection, id: &str) -> Result<Option<Passage>, PersistError> {
        let (agent, session) = self.filters();
        let sql = match self {
            Self::Messages { .. } => format!(
                "{} SELECT s.agent_id,m.session_id,m.id,m.seq,m.role,m.created_at,substr(m.content,1,1024)
                 FROM messages m JOIN visible s ON m.session_id=s.id
                 WHERE m.id=?3 AND (?1 IS NULL OR s.agent_id=?1)
                   AND (?2 IS NULL OR m.session_id=?2) AND m.role IN ('user','assistant')
                   AND m.seq>=0 AND substr(m.id,1,11)<>'compact_cp_'", visible_sessions(true)),
            Self::Memories { .. } =>
                "SELECT agent_id,'memory',CAST(id AS TEXT),NULL,'memory',created_at,substr(content,1,1024)
                 FROM agent_memories WHERE agent_id=?1 AND ?2 IS NULL AND id=?3
                 AND CAST(id AS TEXT)=?3 AND content IS NOT NULL".to_owned(),
        };
        let mut stmt = db.prepare_cached(&sql)?;
        Ok(stmt
            .query_row(params![agent, session, id], passage)
            .optional()?)
    }
}

fn passage(row: &rusqlite::Row<'_>) -> rusqlite::Result<Passage> {
    Ok(Passage {
        agent: row.get(0)?,
        session: row.get(1)?,
        id: row.get(2)?,
        seq: row.get(3)?,
        role: row.get(4)?,
        created_at: row.get(5)?,
        text: row.get(6)?,
    })
}

fn validate(model: &str) -> Result<(), PersistError> {
    if model.trim().is_empty() || model.len() > 256 || model.contains('\0') {
        return Err(PersistError::InvalidInput("invalid model key"));
    }
    Ok(())
}

impl HistoryEmbeddings {
    async fn run<T: Send + 'static>(
        &self,
        write: bool,
        operation: impl FnOnce(&Connection) -> Result<T, PersistError> + Send + 'static,
    ) -> Result<T, PersistError> {
        let store = self.0.clone();
        tokio::task::spawn_blocking(move || {
            let guard = if write {
                store.connection()?
            } else {
                store.read_connection()?
            };
            let db = guard
                .sqlite()
                .ok_or(PersistError::InvalidInput("local index requires SQLite"))?;
            let tx = db.unchecked_transaction()?;
            let result = operation(&tx)?;
            tx.commit()?;
            Ok(result)
        })
        .await
        .map_err(std::io::Error::other)?
    }

    /// Request-side initialization. Existing deployments without an encoder
    /// perform no boot migrations or writes for the vector index.
    pub async fn prepare(&self) -> Result<(), PersistError> {
        if self
            .run(false, |db| {
                Ok(db.query_row(
                    "SELECT count(*)=7 FROM sqlite_schema
               WHERE (type='table' AND name='recall_vectors')
                  OR (type='trigger' AND name IN (
                    'recall_message_insert','recall_message_update','recall_message_delete',
                    'recall_memory_insert','recall_memory_update','recall_memory_delete'))",
                    [],
                    |row| row.get::<_, bool>(0),
                )?)
            })
            .await?
        {
            return Ok(());
        }
        self.run(true, |db| {
            db.execute_batch(include_str!("history_embeddings/schema.sql"))?;
            Ok(())
        })
        .await
    }

    pub async fn pending(
        &self,
        scope: &Selection,
        model: &str,
        limit: usize,
    ) -> Result<Vec<Passage>, PersistError> {
        validate(model)?;
        let scope = scope.clone();
        let model = model.to_owned();
        self.run(false, move |db| {
            let sql = format!(
                "{} SELECT r.id FROM recent r
                WHERE NOT EXISTS(SELECT 1 FROM recall_vectors v
                    WHERE v.source=?4 AND v.record_id=r.id AND v.model=?5)
                ORDER BY r.ordinal DESC LIMIT ?6",
                scope.window()
            );
            let (agent, session) = scope.filters();
            let mut stmt = db.prepare_cached(&sql)?;
            let ids = stmt
                .query_map(
                    params![
                        agent,
                        session,
                        WINDOW as i64,
                        scope.source(),
                        model,
                        limit.clamp(1, BATCH) as i64
                    ],
                    |r| r.get(0),
                )?
                .collect::<Result<Vec<String>, _>>()?;
            let mut items = Vec::new();
            for id in ids {
                if let Some(item) = scope.lookup(db, &id)? {
                    items.push(item);
                }
            }
            Ok(items)
        })
        .await
    }

    /// Called only after inference has released all DB locks. Re-read every
    /// source under its original scope so forgetting, edits and revocation win.
    pub async fn store_batch(
        &self,
        scope: &Selection,
        model: &str,
        batch: Vec<(Passage, Option<Vec<f32>>)>,
    ) -> Result<usize, PersistError> {
        validate(model)?;
        if batch.is_empty() || batch.len() > BATCH {
            return Err(PersistError::InvalidInput("invalid passage batch"));
        }
        let scope = scope.clone();
        let model = model.to_owned();
        self.run(true, move |db| {
            let mut stored = 0;
            for (source, vector) in batch {
                if scope.lookup(db, &source.id)?.as_ref() != Some(&source) {
                    continue;
                }
                let bytes = vector.as_deref().map(normalized).transpose()?.map(|v| {
                    v.into_iter()
                        .flat_map(f32::to_le_bytes)
                        .collect::<Vec<u8>>()
                });
                stored += db.execute(
                    "INSERT INTO recall_vectors(source,record_id,model,vector)
                   VALUES (?1,?2,?3,?4) ON CONFLICT(source,record_id,model) DO NOTHING",
                    params![scope.source(), source.id, model, bytes],
                )?;
            }
            Ok(stored)
        })
        .await
    }

    pub async fn has_vectors(&self, scope: &Selection, model: &str) -> Result<bool, PersistError> {
        validate(model)?;
        let scope = scope.clone();
        let model = model.to_owned();
        self.run(false, move |db| {
            let sql = format!(
                "{} SELECT EXISTS(SELECT 1 FROM recent r JOIN recall_vectors v
                ON v.source=?4 AND v.record_id=r.id AND v.model=?5 WHERE v.vector IS NOT NULL)",
                scope.window()
            );
            let (agent, session) = scope.filters();
            Ok(db.query_row(
                &sql,
                params![agent, session, WINDOW as i64, scope.source(), model],
                |r| r.get(0),
            )?)
        })
        .await
    }

    pub async fn nearest(
        &self,
        scope: &Selection,
        model: &str,
        vector: &[f32],
        limit: usize,
    ) -> Result<Neighbors, PersistError> {
        validate(model)?;
        let vector = normalized(vector)?;
        let scope = scope.clone();
        let model = model.to_owned();
        self.run(false, move |db| {
            let sql = format!(
                "{} SELECT r.id,v.model,v.vector FROM recent r LEFT JOIN recall_vectors v
                ON v.record_id=r.id AND v.source=?4 AND v.model=?5 ORDER BY r.ordinal DESC",
                scope.window()
            );
            let (agent, session) = scope.filters();
            let mut stmt = db.prepare_cached(&sql)?;
            let mut rows = stmt.query(params![
                agent,
                session,
                (WINDOW + 1) as i64,
                scope.source(),
                model
            ])?;
            let mut scores = Vec::new();
            let mut seen = 0;
            let mut pending = 0;
            while let Some(row) = rows.next()? {
                seen += 1;
                if seen > WINDOW {
                    break;
                }
                if matches!(row.get_ref(1)?, rusqlite::types::ValueRef::Null) {
                    pending += 1;
                    continue;
                }
                let rusqlite::types::ValueRef::Blob(bytes) = row.get_ref(2)? else {
                    continue;
                };
                if bytes.len() != vector.len() * 4 {
                    continue;
                }
                let score = bytes
                    .as_chunks::<4>()
                    .0
                    .iter()
                    .zip(&vector)
                    .map(|(word, q)| f32::from_le_bytes(*word) * q)
                    .sum::<f32>();
                if score.is_finite() {
                    scores.push((row.get::<_, String>(0)?, score));
                }
            }
            // Stable sort preserves the most recent record on a tie.
            scores.sort_by(|(_, a), (_, b)| b.total_cmp(a));
            let scored = scores.len();
            let mut hits = Vec::new();
            for (id, score) in scores.into_iter().take(limit.clamp(1, 50)) {
                if let Some(item) = scope.lookup(db, &id)? {
                    hits.push((item, score));
                }
            }
            Ok(Neighbors {
                hits,
                scored,
                pending,
                truncated: seen > WINDOW,
            })
        })
        .await
    }
}
