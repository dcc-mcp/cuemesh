//! Optional, local vector side index for authorized CueMesh context records.
//! Embedding is performed once by the configured provider, outside the DB lock.
//! Changing encoders requires a distinct model key (revision + pooling + dimension).

use super::{validate_text, ContextIndex, ContextQuery, ContextRecord, PersistError};
use rusqlite::{params, params_from_iter, types::Value as Sql, Connection, OptionalExtension};
use serde_json::{json, Value};
use std::collections::HashMap;

const MAX_DIM: usize = 2048;
const MAX_CANDIDATES: usize = 4096;
const MAX_RESULTS: usize = 50;
const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS context_vectors(
    record_seq INTEGER NOT NULL,
    model TEXT NOT NULL,
    dimension INTEGER NOT NULL CHECK (dimension BETWEEN 1 AND 2048),
    embedding BLOB NOT NULL CHECK (length(embedding) = dimension * 4),
    PRIMARY KEY(record_seq, model)
) STRICT, WITHOUT ROWID;
CREATE TRIGGER IF NOT EXISTS context_vector_removed AFTER DELETE ON context_records
BEGIN DELETE FROM context_vectors WHERE record_seq = OLD.seq; END;";

pub(crate) fn normalized(input: &[f32]) -> Result<Vec<f32>, PersistError> {
    if input.is_empty() || input.len() > MAX_DIM || !input.iter().all(|v| v.is_finite()) {
        return Err(PersistError::InvalidInput("invalid embedding"));
    }
    let norm = input
        .iter()
        .map(|x| f64::from(*x).powi(2))
        .sum::<f64>()
        .sqrt();
    if norm <= f64::EPSILON {
        return Err(PersistError::InvalidInput("zero embedding"));
    }
    Ok(input
        .iter()
        .map(|x| (f64::from(*x) / norm) as f32)
        .collect())
}

impl ContextIndex {
    /// Index a vector for precisely the immutable record read by this owner.
    /// Checking the whole source rejects an outdated embedding after a delete/reinsert.
    pub async fn put_embedding(
        &self,
        owner: &str,
        record: &ContextRecord,
        model: &str,
        vector: &[f32],
    ) -> Result<(), PersistError> {
        super::validate_key(
            owner,
            &record.client_id,
            &record.context_id,
            &record.record_id,
        )?;
        validate_text(model, 256, "invalid embedding model")?;
        let data: Vec<u8> = normalized(vector)?
            .into_iter()
            .flat_map(f32::to_le_bytes)
            .collect();
        let owner = owner.to_owned();
        let record = record.clone();
        let model = model.to_owned();
        self.run(move |db| {
            let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            let stored = super::lookup(
                &tx,
                &owner,
                &record.client_id,
                &record.context_id,
                &record.record_id,
            )?;
            if stored.as_ref() != Some(&record) {
                return Err(PersistError::Conflict("source record has changed"));
            }
            tx.execute_batch(SCHEMA)?;
            tx.execute(
                "INSERT INTO context_vectors(record_seq,model,dimension,embedding)
                 SELECT seq,?5,?6,?7 FROM context_records
                 WHERE owner=?1 AND client_id=?2 AND context_id=?3 AND record_id=?4
                 ON CONFLICT(record_seq,model) DO UPDATE SET
                    dimension=excluded.dimension, embedding=excluded.embedding",
                params![
                    owner,
                    record.client_id,
                    record.context_id,
                    record.record_id,
                    model,
                    (data.len() / 4) as i64,
                    data
                ],
            )?;
            tx.commit()?;
            Ok(())
        })
        .await
    }

    /// Fuse literal results and semantic neighbors. This is top-k, not a paged
    /// listing. A literal cursor cannot paginate a similarity ordering.
    /// The lexical path is complete. Only the newest authorized window is
    /// scored semantically. The result says whether the window was truncated.
    pub async fn recall(
        &self,
        owner: &str,
        query: &ContextQuery,
        model: &str,
        vector: &[f32],
    ) -> Result<Value, PersistError> {
        if query.before.is_some() || query.q.as_deref().unwrap_or_default().trim().is_empty() {
            return Err(PersistError::InvalidInput(
                "recall requires text and no cursor",
            ));
        }
        let limit = query.limit.unwrap_or(10).clamp(1, MAX_RESULTS);
        let mut query = query.clone();
        query.limit = Some(MAX_RESULTS);
        let page = super::query::Page::new(owner, &query)?;
        validate_text(model, 256, "invalid embedding model")?;
        let embedding = normalized(vector)?;
        let owner = owner.to_owned();
        let model = model.to_owned();
        self.run(move |db| {
            let tx=db.transaction()?;
            let literal=page.search(&tx)?;
            let mut ranked: HashMap<i64,(f64,Value)> = HashMap::new();
            for (rank,item) in literal["items"].as_array().into_iter().flatten().enumerate() {
                if let Some(seq)=item["seq"].as_i64(){
                    ranked.insert(seq,(weight(rank),item.clone()));
                }
            }
            let (neighbors,scored,truncated)=neighbors(&tx,&owner,&query,&model,&embedding)?;
            for (rank,(seq,_)) in neighbors.into_iter().take(MAX_RESULTS).enumerate(){
                if let Some(entry)=ranked.get_mut(&seq) {
                    entry.0+=weight(rank);
                    continue;
                }
                let mut stmt=tx.prepare_cached("SELECT client_id,context_id,record_id,kind,summary,created_at
                    FROM context_records WHERE owner=?1 AND seq=?2")?;
                let item=stmt.query_row(params![owner,seq],|row| Ok(json!({
                    "seq":seq,"clientId":row.get::<_,String>(0)?,"contextId":row.get::<_,String>(1)?,
                    "recordId":row.get::<_,String>(2)?,"kind":row.get::<_,String>(3)?,
                    "summary":row.get::<_,String>(4)?,"createdAt":row.get::<_,String>(5)?
                })))?;
                ranked.insert(seq,(weight(rank),item));
            }
            let mut ranked=ranked.into_iter().collect::<Vec<_>>();
            ranked.sort_by(|(a,(x,_)),(b,(y,_))|y.total_cmp(x).then_with(||b.cmp(a)));
            let items=ranked.into_iter().take(limit).map(|(_,(_,item))|item).collect::<Vec<_>>();
            tx.commit()?;
            Ok(json!({"items":items,"nextBefore":null,
                "retrieval":if scored>0 {"hybrid"}else{"lexical"},
                "vectorsScored":scored,"semanticWindowTruncated":truncated}))
        }).await
    }
}

fn weight(rank: usize) -> f64 {
    1.0 / (61.0 + rank as f64)
}

type Neighbors = (Vec<(i64, f32)>, usize, bool);

fn neighbors(
    db: &Connection,
    owner: &str,
    query: &ContextQuery,
    model: &str,
    vector: &[f32],
) -> Result<Neighbors, PersistError> {
    if db
        .query_row(
            "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='context_vectors'",
            [],
            |r| r.get::<_, i64>(0),
        )
        .optional()?
        .is_none()
    {
        return Ok((Vec::new(), 0, false));
    }
    // Apply ownership and metadata filters before touching any vector. The
    // bounded primary-key join reads neither raw payloads nor excluded rows.
    let mut where_clause = String::from("owner=?");
    let mut args = vec![Sql::Text(owner.to_owned())];
    for (field, input) in [
        ("client_id", &query.client_id),
        ("context_id", &query.context_id),
        ("kind", &query.kind),
    ] {
        if let Some(value) = input {
            where_clause.push_str(&format!(" AND {field}=?"));
            args.push(Sql::Text(value.clone()));
        }
    }
    let sql = format!(
        "WITH eligible AS MATERIALIZED (
        SELECT seq FROM context_records WHERE {where_clause} ORDER BY seq DESC LIMIT ?
    ) SELECT e.seq,v.embedding FROM eligible e
       LEFT JOIN context_vectors v ON v.record_seq=e.seq AND v.model=? AND v.dimension=?
       ORDER BY e.seq DESC"
    );
    args.push(Sql::Integer((MAX_CANDIDATES + 1) as i64));
    args.push(Sql::Text(model.to_owned()));
    args.push(Sql::Integer(vector.len() as i64));
    let mut stmt = db.prepare_cached(&sql)?;
    let mut rows = stmt.query(params_from_iter(args))?;
    let mut seen = 0;
    let mut results = Vec::new();
    while let Some(row) = rows.next()? {
        seen += 1;
        if seen > MAX_CANDIDATES {
            break;
        }
        let rusqlite::types::ValueRef::Blob(bytes) = row.get_ref(1)? else {
            continue;
        };
        if bytes.len() != vector.len() * 4 {
            continue;
        }
        let score = bytes
            .as_chunks::<4>()
            .0
            .iter()
            .zip(vector)
            .map(|(bytes, q)| f32::from_le_bytes(*bytes) * q)
            .sum::<f32>();
        if score.is_finite() {
            results.push((row.get::<_, i64>(0)?, score));
        }
    }
    results.sort_by(|(a, x), (b, y)| y.total_cmp(x).then_with(|| b.cmp(a)));
    let count = results.len();
    Ok((results, count, seen > MAX_CANDIDATES))
}
