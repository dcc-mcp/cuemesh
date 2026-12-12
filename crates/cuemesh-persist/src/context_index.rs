//! Local reference index. The caller authenticates the owner and enforces
//! instance grants before reading, forwarding or acting on a reference.

mod query;
pub mod semantic;

use crate::PersistError;
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{path::Path, sync::Arc, time::Duration};
use tokio::sync::Mutex;

const MAX_ID_BYTES: usize = 256;
const MAX_KIND_BYTES: usize = 64;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ContextRecord {
    pub client_id: String,
    pub context_id: String,
    pub record_id: String,
    pub kind: String,
    pub summary: String,
    pub payload: Value,
    pub created_at: String,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ContextQuery {
    pub client_id: Option<String>,
    pub context_id: Option<String>,
    pub kind: Option<String>,
    /// Literal, case-insensitive substring of the summary.
    pub q: Option<String>,
    /// Exclusive sequence cursor, independent of the producer's clock.
    pub before: Option<i64>,
    pub limit: Option<usize>,
}

#[derive(Clone)]
pub struct ContextIndex {
    connection: Arc<Mutex<Connection>>,
}

impl ContextIndex {
    /// Open a dedicated local SQLite file, creating its parent if necessary.
    pub fn open(path: &Path) -> Result<Self, PersistError> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        Self::init(Connection::open(path)?)
    }

    pub fn open_memory() -> Result<Self, PersistError> {
        Self::init(Connection::open_in_memory()?)
    }

    fn init(mut db: Connection) -> Result<Self, PersistError> {
        db.busy_timeout(Duration::from_secs(5))?;
        // Check the file before changing its journal mode or creating tables.
        let unrelated: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type = 'table'
                           AND name NOT GLOB 'sqlite_*' AND name NOT GLOB 'context_*')",
            [],
            |row| row.get(0),
        )?;
        if unrelated {
            return Err(PersistError::InvalidInput(
                "expected a dedicated context index",
            ));
        }
        db.execute_batch("PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL;")?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute_batch(include_str!("context_index/schema.sql"))?;
        tx.commit()?;
        Ok(Self {
            connection: Arc::new(Mutex::new(db)),
        })
    }

    // Queue clones asynchronously before taking a blocking thread for SQLite.
    async fn run<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&mut Connection) -> Result<T, PersistError> + Send + 'static,
    ) -> Result<T, PersistError> {
        let mut db = self.connection.clone().lock_owned().await;
        tokio::task::spawn_blocking(move || operation(&mut db))
            .await
            .map_err(std::io::Error::other)?
    }

    /// Replaying the same record preserves its sequence. The key is immutable.
    pub async fn put(&self, owner: &str, record: &ContextRecord) -> Result<(), PersistError> {
        validate_key(
            owner,
            &record.client_id,
            &record.context_id,
            &record.record_id,
        )?;
        validate_text(&record.kind, MAX_KIND_BYTES, "invalid kind")?;
        validate_text(&record.summary, 4096, "invalid summary")?;
        if record.created_at.len() > 64
            || chrono::DateTime::parse_from_rfc3339(&record.created_at).is_err()
        {
            return Err(PersistError::InvalidInput("invalid RFC3339 createdAt"));
        }
        let payload = serde_json::to_string(&record.payload)?;
        if payload.len() > 64 * 1024 {
            return Err(PersistError::InvalidInput("payload exceeds 64 KiB"));
        }
        let owner = owner.to_owned();
        let record = record.clone();
        self.run(move |db| {
            let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            if let Some(existing) = lookup(
                &tx,
                &owner,
                &record.client_id,
                &record.context_id,
                &record.record_id,
            )? {
                return if existing == record {
                    Ok(())
                } else {
                    Err(PersistError::Conflict(
                        "context record already has different content",
                    ))
                };
            }
            tx.execute(
                "INSERT INTO context_records
                 (owner, client_id, context_id, record_id, kind, summary, created_at, payload_json)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                params![
                    owner,
                    record.client_id,
                    record.context_id,
                    record.record_id,
                    record.kind,
                    record.summary,
                    record.created_at,
                    payload
                ],
            )?;
            tx.execute(
                "INSERT INTO context_fts(rowid, terms) VALUES (?1, ?2)",
                params![tx.last_insert_rowid(), query::terms(&owner, &record)],
            )?;
            tx.commit()?;
            Ok(())
        })
        .await
    }

    pub async fn get(
        &self,
        owner: &str,
        client_id: &str,
        context_id: &str,
        record_id: &str,
    ) -> Result<Option<ContextRecord>, PersistError> {
        validate_key(owner, client_id, context_id, record_id)?;
        let [owner, client, context, id] =
            [owner, client_id, context_id, record_id].map(str::to_owned);
        self.run(move |db| lookup(db, &owner, &client, &context, &id))
            .await
    }

    /// Return only references and summaries, with an exclusive nextBefore.
    pub async fn search(&self, owner: &str, query: &ContextQuery) -> Result<Value, PersistError> {
        let page = query::Page::new(owner, query)?;
        self.run(move |db| page.search(db)).await
    }

    pub async fn remove(
        &self,
        owner: &str,
        client_id: &str,
        context_id: &str,
        record_id: &str,
    ) -> Result<bool, PersistError> {
        validate_key(owner, client_id, context_id, record_id)?;
        let key = [owner, client_id, context_id, record_id].map(str::to_owned);
        self.run(move |db| {
            Ok(db.execute(
                "DELETE FROM context_records
                 WHERE owner = ?1 AND client_id = ?2 AND context_id = ?3 AND record_id = ?4",
                key,
            )? == 1)
        })
        .await
    }
}

fn lookup(
    db: &Connection,
    owner: &str,
    client: &str,
    context: &str,
    id: &str,
) -> Result<Option<ContextRecord>, PersistError> {
    Ok(db
        .prepare_cached(
            "SELECT client_id, context_id, record_id, kind, summary, created_at, payload_json
         FROM context_records
         WHERE owner = ?1 AND client_id = ?2 AND context_id = ?3 AND record_id = ?4",
        )?
        .query_row([owner, client, context, id], record_row)
        .optional()?)
}

fn record_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<ContextRecord> {
    Ok(ContextRecord {
        client_id: row.get(0)?,
        context_id: row.get(1)?,
        record_id: row.get(2)?,
        kind: row.get(3)?,
        summary: row.get(4)?,
        created_at: row.get(5)?,
        payload: row.get(6)?,
    })
}

fn validate_key(owner: &str, client: &str, context: &str, id: &str) -> Result<(), PersistError> {
    validate_text(owner, MAX_ID_BYTES, "invalid owner")?;
    validate_text(client, MAX_ID_BYTES, "invalid clientId")?;
    validate_text(context, MAX_ID_BYTES, "invalid contextId")?;
    validate_text(id, MAX_ID_BYTES, "invalid recordId")
}

fn validate_text(text: &str, max: usize, error: &'static str) -> Result<(), PersistError> {
    if text.len() > max || text.trim().is_empty() || text.contains('\0') {
        return Err(PersistError::InvalidInput(error));
    }
    Ok(())
}
