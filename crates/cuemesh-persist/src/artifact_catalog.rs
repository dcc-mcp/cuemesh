//! The artifact catalog stores metadata only. Blobs remain in the account's
//! content-addressed volume. Both databases share the same domain operations.
pub mod library;

use super::{db, params, Connection, OptionalExtension, PersistError, PostgresStore};
use serde_json::Value;
use std::path::PathBuf;

type Result<T> = std::result::Result<T, PersistError>;

#[derive(Clone)]
enum Backend {
    Local(PathBuf),
    Shared(PostgresStore, Space),
}

/// Never mix capability-protected logs with the public artifact list.
#[derive(Copy, Clone)]
pub enum Space {
    Workspace,
    ToolOutputs,
}

impl Space {
    fn prefix(self) -> &'static str {
        match self {
            Self::Workspace => "",
            Self::ToolOutputs => "tool_",
        }
    }
}

#[derive(Clone)]
pub struct Catalog(Backend);

/// A version joined to its current head and comment count.
#[derive(Debug)]
pub struct Entry {
    pub id: String,
    pub head: i64,
    pub version: i64,
    pub title: String,
    pub label: Option<String>,
    pub description: Option<String>,
    pub capabilities: String,
    pub files: String,
    pub agent: Option<String>,
    pub project: Option<String>,
    pub job: Option<String>,
    pub review: Option<String>,
    pub created: String,
    pub updated: String,
    pub comments: usize,
}

impl Entry {
    fn parse(row: &db::Row<'_, '_>) -> rusqlite::Result<Self> {
        Ok(Self {
            id: row.get(0)?,
            head: row.get(1)?,
            version: row.get(2)?,
            title: row.get(3)?,
            label: row.get(4)?,
            description: row.get(5)?,
            capabilities: row.get(6)?,
            files: row.get(7)?,
            agent: row.get(8)?,
            project: row.get(9)?,
            job: row.get(10)?,
            review: row.get(11)?,
            created: row.get(12)?,
            updated: row.get(13)?,
            comments: row.get::<i64>(14)?.max(0) as usize,
        })
    }
}

fn entries(prefix: &str) -> String {
    format!("SELECT a.id,a.head_version,v.version,v.title,v.label,a.description,
    v.capabilities_json,v.files_json,a.author_agent,a.project_id,a.job_id,a.gateway_review_id,
    a.created_at,CASE WHEN a.head_version=v.version THEN a.updated_at ELSE v.created_at END,
    (SELECT COUNT(*) FROM {prefix}artifact_comments c WHERE c.target_kind='artifact' AND c.target_id=a.id)
    FROM {prefix}artifacts a JOIN {prefix}artifact_versions v ON v.id=a.id WHERE a.deleted=0")
}

#[derive(Debug, serde::Serialize, serde::Deserialize, Clone)]
pub struct Comment {
    pub id: String,
    pub target_kind: String,
    pub target_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<i64>,
    pub author: String,
    pub surface: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub anchor: Option<Value>,
    pub body: String,
    pub status: String,
    pub created_at: String,
}

pub struct Document {
    pub id: String,
    pub data: Value,
    pub updated_at: String,
}

impl Catalog {
    pub fn local(path: PathBuf) -> Result<Self> {
        let catalog = Self(Backend::Local(path));
        catalog.run(|conn, _| {
            conn.execute_batch("PRAGMA journal_mode=WAL;")?;
            conn.execute_batch(include_str!("artifact_catalog.sql"))?;
            Ok(())
        })?;
        Ok(catalog)
    }

    pub(crate) fn shared(store: PostgresStore, space: Space) -> Self {
        Self(Backend::Shared(store, space))
    }

    // The existing artifact API is synchronous. PostgreSQL work always runs
    // on the owning pool worker, never on the request's Tokio runtime thread.
    fn run<T: Send + 'static>(
        &self,
        f: impl FnOnce(&Connection, &'static str) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        match &self.0 {
            Backend::Local(path) => {
                let sqlite = rusqlite::Connection::open(path)?;
                sqlite.busy_timeout(std::time::Duration::from_secs(5))?;
                f(&Connection::sqlite_connection(sqlite), "")
            }
            Backend::Shared(store, space) => {
                let prefix = space.prefix();
                store.execute_blocking(move |engine| f(&*engine.connection()?, prefix))
            }
        }
    }

    pub fn get(&self, id: &str, version: Option<i64>) -> Result<Option<Entry>> {
        let id = id.to_owned();
        self.run(move |conn, prefix| {
            Ok(conn
                .query_row(
                    &format!(
                        "{} AND a.id=?1 AND v.version=COALESCE(?2,a.head_version)",
                        entries(prefix)
                    ),
                    params![id, version],
                    Entry::parse,
                )
                .optional()?)
        })
    }

    pub fn versions(&self, id: &str) -> Result<Vec<Entry>> {
        let id = id.to_owned();
        self.run(move |conn, prefix| {
            let mut query = conn.prepare(&format!(
                "{} AND a.id=?1 ORDER BY v.version DESC",
                entries(prefix)
            ))?;
            Ok(query
                .query_map([id], Entry::parse)?
                .collect::<rusqlite::Result<_>>()?)
        })
    }

    pub fn list(&self, project: Option<&str>, limit: usize) -> Result<Vec<Entry>> {
        let project = project.map(str::to_owned);
        self.run(move |conn, prefix| {
            let mut query = conn.prepare(&format!(
                "{} AND v.version=a.head_version
                AND (CAST(?1 AS TEXT) IS NULL OR a.project_id=?1)
                ORDER BY a.updated_at DESC,a.id LIMIT ?2",
                entries(prefix)
            ))?;
            Ok(query
                .query_map(params![project, limit.clamp(1, 200) as i64], Entry::parse)?
                .collect::<rusqlite::Result<_>>()?)
        })
    }

    pub fn job_files(&self, job: &str) -> Result<Vec<String>> {
        let job = job.to_owned();
        self.run(move |conn, prefix| {
            let mut query = conn.prepare(&format!(
                "SELECT v.files_json FROM {prefix}artifact_versions v JOIN {prefix}artifacts a
                 ON a.id=v.id AND a.head_version=v.version WHERE a.job_id=?1 AND a.deleted=0"
            ))?;
            Ok(query
                .query_map([job], |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?)
        })
    }

    /// Build files outside the transaction; compare the previous head again
    /// under the write reservation. A competing publisher cannot lose a version.
    pub fn publish(&self, entry: Entry) -> Result<std::result::Result<Entry, i64>> {
        self.run(move |conn,prefix| {
            let tx = conn.begin(true)?;
            let actual = tx.query_row(
                &format!("SELECT head_version FROM {prefix}artifacts WHERE id=?1 AND deleted=0"),
                [&entry.id], |r| r.get::<i64>(0),
            ).optional()?.unwrap_or(0);
            if actual.checked_add(1) != Some(entry.version) {
                return Ok(Err(actual));
            }
            let mut entry = entry;
            tx.execute(
                &format!("INSERT INTO {prefix}artifacts (id,head_version,title,description,author_agent,project_id,
                 job_id,gateway_review_id,deleted,created_at,updated_at)
                 VALUES (?1,?2,?3,?4,?5,?6,?7,?8,0,?9,?10)
                 ON CONFLICT(id) DO UPDATE SET head_version=excluded.head_version,title=excluded.title,
                 description=excluded.description,author_agent=excluded.author_agent,project_id=excluded.project_id,
                 job_id=excluded.job_id,gateway_review_id=excluded.gateway_review_id,deleted=0,updated_at=excluded.updated_at"),
                params![entry.id,entry.version,entry.title,entry.description,entry.agent,
                    entry.project,entry.job,entry.review,entry.created,entry.updated],
            )?;
            tx.execute(
                &format!("INSERT INTO {prefix}artifact_versions(id,version,title,label,capabilities_json,files_json,created_at)
                 VALUES (?1,?2,?3,?4,?5,?6,?7)"),
                params![entry.id,entry.version,entry.title,entry.label,entry.capabilities,entry.files,entry.updated],
            )?;
            entry.comments = count(&tx,prefix,"artifact",&entry.id)?;
            entry.head = entry.version;
            tx.commit()?;
            Ok(Ok(entry))
        })
    }

    pub fn delete(&self, id: String, updated: String) -> Result<bool> {
        self.run(move |conn,prefix| Ok(conn.execute(
            &format!("UPDATE {prefix}artifacts SET deleted=1,updated_at=?2 WHERE id=?1 AND deleted=0"),
            params![id,updated],
        )? > 0))
    }

    pub fn documents(
        &self,
        id: &str,
        collection: &str,
        doc: Option<&str>,
    ) -> Result<Vec<Document>> {
        let (id, collection, doc) = (id.to_owned(), collection.to_owned(), doc.map(str::to_owned));
        self.run(move |conn, prefix| {
            let mut stmt = conn.prepare(&format!(
                "SELECT doc_id,value_json,updated_at FROM {prefix}artifact_kv
                 WHERE artifact_id=?1 AND collection=?2 AND (CAST(?3 AS TEXT) IS NULL OR doc_id=?3)
                 ORDER BY updated_at ASC,doc_id"
            ))?;
            Ok(stmt
                .query_map(params![id, collection, doc], |r| {
                    Ok(Document {
                        id: r.get(0)?,
                        data: r.get(1)?,
                        updated_at: r.get(2)?,
                    })
                })?
                .collect::<rusqlite::Result<_>>()?)
        })
    }

    /// Apply one update or an entire seed atomically.
    pub fn save_documents(
        &self,
        id: String,
        collection: String,
        entries: Vec<(String, Option<Value>)>,
        merge: bool,
        updated_at: String,
    ) -> Result<Option<Value>> {
        self.run(move |conn,prefix| {
            let tx = conn.begin(true)?;
            let mut result = None;
            for (key,patch) in entries {
                let data = if merge {
                    let mut base: Value = tx.query_row(
                        &format!("SELECT value_json FROM {prefix}artifact_kv WHERE artifact_id=?1 AND collection=?2 AND doc_id=?3"),
                        params![id,collection,key],|r| r.get(0),
                    ).optional()?.unwrap_or_else(|| serde_json::json!({}));
                    match patch {
                        Some(Value::Object(changes)) if base.is_object() => {
                            if let Some(obj) = base.as_object_mut() {
                                obj.extend(changes);
                            }
                            base
                        }
                        Some(value) => value,
                        None => base,
                    }
                } else {
                    patch.unwrap_or_else(|| serde_json::json!({}))
                };
                tx.execute(
                    &format!("INSERT INTO {prefix}artifact_kv (artifact_id,collection,doc_id,value_json,updated_at)
                     VALUES (?1,?2,?3,?4,?5) ON CONFLICT(artifact_id,collection,doc_id)
                     DO UPDATE SET value_json=excluded.value_json,updated_at=excluded.updated_at"),
                    params![id,collection,key,data.to_string(),updated_at],
                )?;
                result = Some(data);
            }
            tx.commit()?;
            Ok(result)
        })
    }

    pub fn delete_document(&self, id: String, collection: String, doc: String) -> Result<bool> {
        self.run(move |conn,prefix| Ok(conn.execute(
            &format!("DELETE FROM {prefix}artifact_kv WHERE artifact_id=?1 AND collection=?2 AND doc_id=?3"),
            params![id,collection,doc],
        )? > 0))
    }

    pub fn add_comment(&self, comment: Comment) -> Result<Comment> {
        self.run(move |conn,prefix| {
            conn.execute(
                &format!("INSERT INTO {prefix}artifact_comments (id,target_kind,target_id,version,author,surface,
                    anchor_json,body,status,created_at) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)"),
                params![comment.id,comment.target_kind,comment.target_id,comment.version,comment.author,
                    comment.surface,comment.anchor.as_ref().map(Value::to_string),comment.body,
                    comment.status,comment.created_at],
            )?;
            Ok(comment)
        })
    }

    pub fn comments(&self, kind: String, id: String) -> Result<Vec<Comment>> {
        self.run(move |conn,prefix| {
            let mut stmt = conn.prepare(
                &format!("SELECT id,target_kind,target_id,version,author,surface,anchor_json,body,status,created_at
                 FROM {prefix}artifact_comments WHERE target_kind=?1 AND target_id=?2 ORDER BY created_at"))?;
            Ok(stmt.query_map(params![kind,id], |r| Ok(Comment {
                id:r.get(0)?,target_kind:r.get(1)?,target_id:r.get(2)?,version:r.get(3)?,
                author:r.get(4)?,surface:r.get(5)?,anchor:r.get(6)?,body:r.get(7)?,
                status:r.get(8)?,created_at:r.get(9)?,
            }))?.collect::<rusqlite::Result<_>>()?)
        })
    }

    pub fn count(&self, kind: String, id: String) -> Result<usize> {
        self.run(move |conn, prefix| count(conn, prefix, &kind, &id))
    }
}

fn count(conn: &Connection, prefix: &str, kind: &str, id: &str) -> Result<usize> {
    Ok(conn.query_row(
        &format!("SELECT COUNT(*) FROM {prefix}artifact_comments WHERE target_kind=?1 AND target_id=?2"),
        params![kind,id], |r| r.get::<i64>(0),
    )?.max(0) as usize)
}
