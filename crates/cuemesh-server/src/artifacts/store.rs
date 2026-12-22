//! SQLite metadata store and SHA-256 content-addressable blob storage for
//! versioned interactive Magpie-compatible artifacts, `db` collections, and comments.

use super::types::*;
use base64::{engine::general_purpose::STANDARD as BASE64, Engine};
use chrono::Utc;
use rusqlite::{params, Connection, OptionalExtension};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use thiserror::Error;
use uuid::Uuid;

#[derive(Debug, Error)]
pub enum ArtifactStoreError {
    #[error("artifact not found: {0}")]
    NotFound(String),
    #[error("version conflict: expected v{expected}, current head is v{actual}")]
    VersionConflict { expected: i64, actual: i64 },
    #[error("invalid request: {0}")]
    InvalidRequest(String),
    #[error("storage failure: {0}")]
    Storage(String),
}

#[derive(Clone)]
pub struct ArtifactStore {
    root: PathBuf,
    db_path: PathBuf,
    blobs_dir: PathBuf,
}

impl ArtifactStore {
    pub fn resolve_default(manifest_dir: Option<&Path>) -> Result<Self, ArtifactStoreError> {
        let root = if let Ok(custom) = std::env::var("CUEMESH_ARTIFACTS_DIR") {
            let trimmed = custom.trim();
            if !trimmed.is_empty() {
                PathBuf::from(trimmed)
            } else {
                Self::fallback_dir(manifest_dir)
            }
        } else {
            Self::fallback_dir(manifest_dir)
        };
        Self::open(root)
    }

    fn fallback_dir(manifest_dir: Option<&Path>) -> PathBuf {
        if let Ok(home) = std::env::var("CUEMESH_HOME") {
            if !home.trim().is_empty() {
                return PathBuf::from(home).join("artifacts");
            }
        }
        if let Some(dir) = manifest_dir {
            if let Some(parent) = dir.parent() {
                return parent.join("artifacts");
            }
        }
        let base = std::env::var("USERPROFILE")
            .or_else(|_| std::env::var("HOME"))
            .map(PathBuf::from)
            .unwrap_or_else(|_| std::env::temp_dir());
        base.join(".cuemesh").join("artifacts")
    }

    pub fn open(root: PathBuf) -> Result<Self, ArtifactStoreError> {
        let blobs_dir = root.join("blobs");
        fs::create_dir_all(&blobs_dir)
            .map_err(|err| ArtifactStoreError::Storage(format!("create blobs dir: {err}")))?;
        let db_path = root.join("artifacts.sqlite3");
        let store = Self {
            root,
            db_path,
            blobs_dir,
        };
        store.migrate()?;
        Ok(store)
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    fn connect(&self) -> Result<Connection, ArtifactStoreError> {
        let conn = Connection::open(&self.db_path)
            .map_err(|err| ArtifactStoreError::Storage(format!("open sqlite: {err}")))?;
        conn.busy_timeout(std::time::Duration::from_secs(5))
            .map_err(|err| ArtifactStoreError::Storage(format!("busy timeout: {err}")))?;
        Ok(conn)
    }

    fn migrate(&self) -> Result<(), ArtifactStoreError> {
        let conn = self.connect()?;
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             CREATE TABLE IF NOT EXISTS artifacts (
                 id TEXT PRIMARY KEY,
                 head_version INTEGER NOT NULL,
                 title TEXT NOT NULL,
                 description TEXT,
                 author_agent TEXT,
                 project_id TEXT,
                 job_id TEXT,
                 gateway_review_id TEXT,
                 deleted INTEGER NOT NULL DEFAULT 0,
                 created_at TEXT NOT NULL,
                 updated_at TEXT NOT NULL
             );
             CREATE TABLE IF NOT EXISTS artifact_versions (
                 id TEXT NOT NULL,
                 version INTEGER NOT NULL,
                 title TEXT NOT NULL,
                 label TEXT,
                 capabilities_json TEXT NOT NULL,
                 files_json TEXT NOT NULL,
                 created_at TEXT NOT NULL,
                 PRIMARY KEY (id, version)
             );
             CREATE TABLE IF NOT EXISTS artifact_kv (
                 artifact_id TEXT NOT NULL,
                 collection TEXT NOT NULL,
                 doc_id TEXT NOT NULL,
                 value_json TEXT NOT NULL,
                 updated_at TEXT NOT NULL,
                 PRIMARY KEY (artifact_id, collection, doc_id)
             );
             CREATE TABLE IF NOT EXISTS artifact_comments (
                 id TEXT PRIMARY KEY,
                 target_kind TEXT NOT NULL,
                 target_id TEXT NOT NULL,
                 version INTEGER,
                 author TEXT NOT NULL,
                 surface TEXT NOT NULL,
                 anchor_json TEXT,
                 body TEXT NOT NULL,
                 status TEXT NOT NULL,
                 created_at TEXT NOT NULL
             );
             CREATE INDEX IF NOT EXISTS idx_comments_target
                 ON artifact_comments(target_kind, target_id, created_at);",
        )
        .map_err(|err| ArtifactStoreError::Storage(format!("migrate artifacts db: {err}")))?;
        Ok(())
    }

    pub fn write_blob(&self, bytes: &[u8]) -> Result<String, ArtifactStoreError> {
        let digest = hex::encode(Sha256::digest(bytes));
        let shard = self.blobs_dir.join(&digest[0..2]);
        let target = shard.join(&digest);
        if !target.is_file() {
            fs::create_dir_all(&shard)
                .map_err(|err| ArtifactStoreError::Storage(format!("create shard: {err}")))?;
            let tmp = shard.join(format!("{digest}.tmp.{}", Uuid::new_v4().simple()));
            fs::write(&tmp, bytes)
                .map_err(|err| ArtifactStoreError::Storage(format!("write blob: {err}")))?;
            let _ = fs::rename(&tmp, &target);
            if !target.is_file() {
                let _ = fs::remove_file(&tmp);
                return Err(ArtifactStoreError::Storage(
                    "failed to finalize content-addressed blob".into(),
                ));
            }
        }
        Ok(digest)
    }

    pub fn blob_path(&self, sha256: &str) -> Option<PathBuf> {
        if sha256.len() != 64
            || !sha256
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return None;
        }
        let path = self.blobs_dir.join(&sha256[0..2]).join(sha256);
        path.is_file().then_some(path)
    }

    pub fn read_blob(&self, sha256: &str) -> Result<Vec<u8>, ArtifactStoreError> {
        let path = self
            .blob_path(sha256)
            .ok_or_else(|| ArtifactStoreError::NotFound(format!("blob {sha256}")))?;
        fs::read(path).map_err(|err| ArtifactStoreError::Storage(format!("read blob: {err}")))
    }

    /// Whether an exact job's current head artifact contains the given blob.
    /// Used to prove that a designated report is durable outside a task checkout.
    pub fn job_owns_blob(&self, job_id: &str, sha256: &str) -> Result<bool, ArtifactStoreError> {
        let conn = self.connect()?;
        let mut stmt = conn
            .prepare(
                "SELECT v.files_json
                 FROM artifact_versions v
                 JOIN artifacts a ON a.id = v.id AND a.head_version = v.version
                 WHERE a.job_id = ?1 AND a.deleted = 0",
            )
            .map_err(|err| ArtifactStoreError::Storage(format!("query artifact job: {err}")))?;
        let rows = stmt
            .query_map([job_id], |row| row.get::<_, String>(0))
            .map_err(|err| ArtifactStoreError::Storage(format!("query artifact job: {err}")))?;
        for row in rows {
            let files: BTreeMap<String, StoredArtifactFile> = serde_json::from_str(
                &row.map_err(|err| ArtifactStoreError::Storage(format!("read artifact files: {err}")))?,
            )
            .unwrap_or_default();
            if files.values().any(|file| file.sha256 == sha256) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub fn publish(
        &self,
        req: PublishArtifactRequest,
        base_url: &str,
    ) -> Result<ArtifactManifest, ArtifactStoreError> {
        let id = match req.id.as_deref() {
            Some(raw) => {
                let cleaned = extract_id_from_address(raw);
                if !valid_artifact_id(&cleaned) {
                    return Err(ArtifactStoreError::InvalidRequest(
                        "artifact id must contain 1..64 ASCII alphanumeric, '-' or '_' characters"
                            .into(),
                    ));
                }
                cleaned
            }
            None => format!("art_{}", &Uuid::new_v4().simple().to_string()[0..16]),
        };

        let page_bytes = match (&req.html, &req.file_path) {
            (Some(html), _) => Some(html.as_bytes().to_vec()),
            (None, Some(file_path)) => {
                let bytes = fs::read(file_path).map_err(|err| {
                    ArtifactStoreError::InvalidRequest(format!(
                        "could not read file_path {file_path}: {err}"
                    ))
                })?;
                Some(bytes)
            }
            (None, None) => None,
        };

        if let Some(ref bytes) = page_bytes {
            if bytes.is_empty() || bytes.len() > MAX_ARTIFACT_HTML_BYTES {
                return Err(ArtifactStoreError::InvalidRequest(format!(
                    "artifact HTML must be between 1 byte and {} bytes",
                    MAX_ARTIFACT_HTML_BYTES
                )));
            }
        }

        let mut conn = self.connect()?;
        let tx = conn
            .transaction()
            .map_err(|err| ArtifactStoreError::Storage(format!("begin tx: {err}")))?;

        let existing: Option<(
            i64,
            String,
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
            String,
        )> = tx
            .query_row(
                "SELECT head_version, title, description, author_agent, project_id, job_id, gateway_review_id, created_at
                 FROM artifacts WHERE id = ?1 AND deleted = 0",
                params![id],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                        row.get(5)?,
                        row.get(6)?,
                        row.get(7)?,
                    ))
                },
            )
            .optional()
            .map_err(|err| ArtifactStoreError::Storage(format!("query head: {err}")))?;

        let (
            next_version,
            prev_title,
            prev_desc,
            prev_agent,
            prev_project,
            prev_job,
            prev_review,
            created_at,
            mut files,
            prev_caps,
        ) = if let Some((head, title, desc, agent, project, job, review, created)) = existing {
            if let Some(expected) = req.version {
                if expected != head {
                    return Err(ArtifactStoreError::VersionConflict {
                        expected,
                        actual: head,
                    });
                }
            }
            let (caps_raw, files_raw): (String, String) = tx
                .query_row(
                    "SELECT capabilities_json, files_json FROM artifact_versions WHERE id = ?1 AND version = ?2",
                    params![id, head],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .map_err(|err| ArtifactStoreError::Storage(format!("load previous version: {err}")))?;
            let files_map: BTreeMap<String, StoredArtifactFile> =
                serde_json::from_str(&files_raw).unwrap_or_default();
            let caps_map: ArtifactCapabilities =
                serde_json::from_str(&caps_raw).unwrap_or_default();
            (
                head + 1,
                Some(title),
                desc,
                agent,
                project,
                job,
                review,
                created,
                files_map,
                caps_map,
            )
        } else {
            if let Some(expected) = req.version {
                if expected != 0 {
                    return Err(ArtifactStoreError::VersionConflict {
                        expected,
                        actual: 0,
                    });
                }
            }
            (
                1,
                None,
                None,
                None,
                None,
                None,
                None,
                Utc::now().to_rfc3339(),
                BTreeMap::new(),
                BTreeMap::new(),
            )
        };

        if let Some(bytes) = page_bytes {
            let sha256 = self.write_blob(&bytes)?;
            files.insert(
                "index.html".to_string(),
                StoredArtifactFile {
                    sha256,
                    size_bytes: bytes.len(),
                    mime: "text/html; charset=utf-8".to_string(),
                },
            );
        }

        for (rel_path, entry_opt) in req.files {
            if !valid_relative_file_path(&rel_path) {
                return Err(ArtifactStoreError::InvalidRequest(format!(
                    "invalid relative file path: {rel_path}"
                )));
            }
            match entry_opt {
                None => {
                    files.remove(&rel_path);
                }
                Some(input) => {
                    let bytes = resolve_file_input(input)?;
                    if bytes.len() > MAX_ARTIFACT_FILE_BYTES {
                        return Err(ArtifactStoreError::InvalidRequest(format!(
                            "file {rel_path} exceeds {} MiB; use /api/v1/files/stream for large scene streams",
                            MAX_ARTIFACT_FILE_BYTES / (1024 * 1024)
                        )));
                    }
                    let sha256 = self.write_blob(&bytes)?;
                    files.insert(
                        rel_path.clone(),
                        StoredArtifactFile {
                            sha256,
                            size_bytes: bytes.len(),
                            mime: guess_mime_from_path(&rel_path).to_string(),
                        },
                    );
                }
            }
        }

        if !files.contains_key("index.html") {
            return Err(ArtifactStoreError::InvalidRequest(
                "artifact must include html, file_path, or files[\"index.html\"]".into(),
            ));
        }
        if files.len() > MAX_ARTIFACT_FILES {
            return Err(ArtifactStoreError::InvalidRequest(format!(
                "artifact supports at most {} files",
                MAX_ARTIFACT_FILES
            )));
        }

        let index_entry = files.get("index.html").expect("checked index.html");
        let index_html =
            String::from_utf8_lossy(&self.read_blob(&index_entry.sha256)?).into_owned();
        let resolved_title = req
            .title
            .filter(|s| !s.trim().is_empty())
            .or_else(|| extract_html_title(&index_html))
            .or(prev_title)
            .unwrap_or_else(|| "Interactive Artifact".to_string());

        let capabilities = req.capabilities.unwrap_or(prev_caps);
        let description = req.description.or(prev_desc);
        let author_agent = req.author_agent.or(prev_agent);
        let project_id = req.project_id.or(prev_project);
        let job_id = req.job_id.or(prev_job);
        let gateway_review_id = req.gateway_review_id.or(prev_review);
        let now_str = Utc::now().to_rfc3339();

        let caps_json = serde_json::to_string(&capabilities)
            .map_err(|err| ArtifactStoreError::Storage(err.to_string()))?;
        let files_json = serde_json::to_string(&files)
            .map_err(|err| ArtifactStoreError::Storage(err.to_string()))?;

        tx.execute(
            "INSERT INTO artifacts (id, head_version, title, description, author_agent, project_id, job_id, gateway_review_id, deleted, created_at, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 0, ?9, ?10)
             ON CONFLICT(id) DO UPDATE SET
                 head_version = excluded.head_version,
                 title = excluded.title,
                 description = excluded.description,
                 author_agent = excluded.author_agent,
                 project_id = excluded.project_id,
                 job_id = excluded.job_id,
                 gateway_review_id = excluded.gateway_review_id,
                 deleted = 0,
                 updated_at = excluded.updated_at",
            params![
                id,
                next_version,
                resolved_title,
                description,
                author_agent,
                project_id,
                job_id,
                gateway_review_id,
                created_at,
                now_str,
            ],
        )
        .map_err(|err| ArtifactStoreError::Storage(format!("upsert artifact: {err}")))?;

        tx.execute(
            "INSERT INTO artifact_versions (id, version, title, label, capabilities_json, files_json, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                id,
                next_version,
                resolved_title,
                req.label,
                caps_json,
                files_json,
                now_str,
            ],
        )
        .map_err(|err| ArtifactStoreError::Storage(format!("insert version: {err}")))?;

        let comment_count: usize = tx
            .query_row(
                "SELECT COUNT(*) FROM artifact_comments WHERE target_kind = 'artifact' AND target_id = ?1",
                params![id],
                |row| row.get::<_, i64>(0),
            )
            .unwrap_or(0) as usize;

        tx.commit()
            .map_err(|err| ArtifactStoreError::Storage(format!("commit artifact: {err}")))?;

        let summary = build_summary(
            base_url,
            &id,
            next_version,
            next_version,
            resolved_title,
            req.label,
            description,
            capabilities,
            author_agent,
            project_id,
            job_id,
            gateway_review_id,
            comment_count,
            created_at,
            now_str,
        );

        Ok(ArtifactManifest {
            summary,
            files,
            html: Some(index_html),
        })
    }

    pub fn read(
        &self,
        id_or_addr: &str,
        version: Option<i64>,
        include_html: bool,
        base_url: &str,
    ) -> Result<ArtifactManifest, ArtifactStoreError> {
        let id = extract_id_from_address(id_or_addr);
        let conn = self.connect()?;
        let (head_version, desc, agent, project, job, review, created_at, updated_at): (
            i64,
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
            String,
            String,
        ) = conn
            .query_row(
                "SELECT head_version, description, author_agent, project_id, job_id, gateway_review_id, created_at, updated_at
                 FROM artifacts WHERE id = ?1 AND deleted = 0",
                params![id],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                        row.get(5)?,
                        row.get(6)?,
                        row.get(7)?,
                    ))
                },
            )
            .optional()
            .map_err(|err| ArtifactStoreError::Storage(err.to_string()))?
            .ok_or_else(|| ArtifactStoreError::NotFound(id.clone()))?;

        let target_ver = version.unwrap_or(head_version);
        let (title, label, caps_raw, files_raw, ver_created): (
            String,
            Option<String>,
            String,
            String,
            String,
        ) = conn
            .query_row(
                "SELECT title, label, capabilities_json, files_json, created_at
                 FROM artifact_versions WHERE id = ?1 AND version = ?2",
                params![id, target_ver],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                    ))
                },
            )
            .optional()
            .map_err(|err| ArtifactStoreError::Storage(err.to_string()))?
            .ok_or_else(|| ArtifactStoreError::NotFound(format!("{id}@v{target_ver}")))?;

        let capabilities: ArtifactCapabilities =
            serde_json::from_str(&caps_raw).unwrap_or_default();
        let files: BTreeMap<String, StoredArtifactFile> =
            serde_json::from_str(&files_raw).unwrap_or_default();
        let comment_count: usize = conn
            .query_row(
                "SELECT COUNT(*) FROM artifact_comments WHERE target_kind = 'artifact' AND target_id = ?1",
                params![id],
                |row| row.get::<_, i64>(0),
            )
            .unwrap_or(0) as usize;

        let html = if include_html {
            files
                .get("index.html")
                .and_then(|f| self.read_blob(&f.sha256).ok())
                .map(|bytes| String::from_utf8_lossy(&bytes).into_owned())
        } else {
            None
        };

        let summary = build_summary(
            base_url,
            &id,
            target_ver,
            head_version,
            title,
            label,
            desc,
            capabilities,
            agent,
            project,
            job,
            review,
            comment_count,
            created_at,
            if target_ver == head_version {
                updated_at
            } else {
                ver_created
            },
        );

        Ok(ArtifactManifest {
            summary,
            files,
            html,
        })
    }

    pub fn list_versions(
        &self,
        id_or_addr: &str,
        base_url: &str,
    ) -> Result<Vec<ArtifactSummary>, ArtifactStoreError> {
        let id = extract_id_from_address(id_or_addr);
        let conn = self.connect()?;
        let (head_version, desc, agent, project, job, review, created_at): (
            i64,
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
            String,
        ) = conn
            .query_row(
                "SELECT head_version, description, author_agent, project_id, job_id, gateway_review_id, created_at
                 FROM artifacts WHERE id = ?1 AND deleted = 0",
                params![id],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                        row.get(5)?,
                        row.get(6)?,
                    ))
                },
            )
            .optional()
            .map_err(|err| ArtifactStoreError::Storage(err.to_string()))?
            .ok_or_else(|| ArtifactStoreError::NotFound(id.clone()))?;

        let comment_count: usize = conn
            .query_row(
                "SELECT COUNT(*) FROM artifact_comments WHERE target_kind = 'artifact' AND target_id = ?1",
                params![id],
                |row| row.get::<_, i64>(0),
            )
            .unwrap_or(0) as usize;

        let mut stmt = conn
            .prepare(
                "SELECT version, title, label, capabilities_json, created_at
                 FROM artifact_versions WHERE id = ?1 ORDER BY version DESC",
            )
            .map_err(|err| ArtifactStoreError::Storage(err.to_string()))?;
        let rows = stmt
            .query_map(params![id], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, Option<String>>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, String>(4)?,
                ))
            })
            .map_err(|err| ArtifactStoreError::Storage(err.to_string()))?;

        let mut out = Vec::new();
        for item in rows {
            let (ver, title, label, caps_raw, ver_created) =
                item.map_err(|err| ArtifactStoreError::Storage(err.to_string()))?;
            let caps: ArtifactCapabilities = serde_json::from_str(&caps_raw).unwrap_or_default();
            out.push(build_summary(
                base_url,
                &id,
                ver,
                head_version,
                title,
                label,
                desc.clone(),
                caps,
                agent.clone(),
                project.clone(),
                job.clone(),
                review.clone(),
                comment_count,
                created_at.clone(),
                ver_created,
            ));
        }
        Ok(out)
    }

    pub fn list(
        &self,
        project_id: Option<&str>,
        limit: usize,
        base_url: &str,
    ) -> Result<Vec<ArtifactSummary>, ArtifactStoreError> {
        let conn = self.connect()?;
        let capped = limit.clamp(1, 200) as i64;
        let mut stmt = conn
            .prepare(
                "SELECT a.id, a.head_version, v.title, v.label, a.description, v.capabilities_json,
                        a.author_agent, a.project_id, a.job_id, a.gateway_review_id,
                        a.created_at, a.updated_at,
                        (SELECT COUNT(*) FROM artifact_comments c WHERE c.target_kind = 'artifact' AND c.target_id = a.id)
                 FROM artifacts a
                 JOIN artifact_versions v ON v.id = a.id AND v.version = a.head_version
                 WHERE a.deleted = 0 AND (?1 IS NULL OR a.project_id = ?1)
                 ORDER BY a.updated_at DESC
                 LIMIT ?2",
            )
            .map_err(|err| ArtifactStoreError::Storage(err.to_string()))?;

        let rows = stmt
            .query_map(params![project_id, capped], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, Option<String>>(3)?,
                    row.get::<_, Option<String>>(4)?,
                    row.get::<_, String>(5)?,
                    row.get::<_, Option<String>>(6)?,
                    row.get::<_, Option<String>>(7)?,
                    row.get::<_, Option<String>>(8)?,
                    row.get::<_, Option<String>>(9)?,
                    row.get::<_, String>(10)?,
                    row.get::<_, String>(11)?,
                    row.get::<_, i64>(12)?,
                ))
            })
            .map_err(|err| ArtifactStoreError::Storage(err.to_string()))?;

        let mut list = Vec::new();
        for item in rows {
            let (
                id,
                ver,
                title,
                label,
                desc,
                caps_raw,
                agent,
                project,
                job,
                review,
                created,
                updated,
                comments,
            ) = item.map_err(|err| ArtifactStoreError::Storage(err.to_string()))?;
            let caps: ArtifactCapabilities = serde_json::from_str(&caps_raw).unwrap_or_default();
            list.push(build_summary(
                base_url,
                &id,
                ver,
                ver,
                title,
                label,
                desc,
                caps,
                agent,
                project,
                job,
                review,
                comments.max(0) as usize,
                created,
                updated,
            ));
        }
        Ok(list)
    }

    pub fn delete(&self, id_or_addr: &str) -> Result<bool, ArtifactStoreError> {
        let id = extract_id_from_address(id_or_addr);
        let conn = self.connect()?;
        let changed = conn
            .execute(
                "UPDATE artifacts SET deleted = 1, updated_at = ?2 WHERE id = ?1 AND deleted = 0",
                params![id, Utc::now().to_rfc3339()],
            )
            .map_err(|err| ArtifactStoreError::Storage(err.to_string()))?;
        Ok(changed > 0)
    }

    pub fn mutate_data(
        &self,
        artifact_id: &str,
        req: ArtifactDataRequest,
    ) -> Result<Value, ArtifactStoreError> {
        let id = extract_id_from_address(artifact_id);
        let conn = self.connect()?;
        let now_str = Utc::now().to_rfc3339();
        let collection = if req.collection.trim().is_empty() {
            "default"
        } else {
            req.collection.trim()
        };

        match req.op.as_str() {
            "get" => {
                let doc_id = req.doc_id.as_deref().unwrap_or("root");
                let raw: Option<String> = conn
                    .query_row(
                        "SELECT value_json FROM artifact_kv WHERE artifact_id = ?1 AND collection = ?2 AND doc_id = ?3",
                        params![id, collection, doc_id],
                        |row| row.get(0),
                    )
                    .optional()
                    .map_err(|err| ArtifactStoreError::Storage(err.to_string()))?;
                let val = raw
                    .and_then(|s| serde_json::from_str::<Value>(&s).ok())
                    .unwrap_or(Value::Null);
                Ok(json!({ "collection": collection, "doc_id": doc_id, "data": val }))
            }
            "list" => {
                let mut stmt = conn
                    .prepare(
                        "SELECT doc_id, value_json, updated_at FROM artifact_kv
                         WHERE artifact_id = ?1 AND collection = ?2 ORDER BY updated_at ASC",
                    )
                    .map_err(|err| ArtifactStoreError::Storage(err.to_string()))?;
                let rows = stmt
                    .query_map(params![id, collection], |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, String>(1)?,
                            row.get::<_, String>(2)?,
                        ))
                    })
                    .map_err(|err| ArtifactStoreError::Storage(err.to_string()))?;
                let mut items = Vec::new();
                for r in rows {
                    let (doc_id, raw, updated_at) =
                        r.map_err(|err| ArtifactStoreError::Storage(err.to_string()))?;
                    let data = serde_json::from_str::<Value>(&raw).unwrap_or(Value::Null);
                    items.push(json!({ "id": doc_id, "data": data, "updated_at": updated_at }));
                }
                Ok(json!({ "collection": collection, "documents": items }))
            }
            "set" => {
                let doc_id = req.doc_id.unwrap_or_else(|| {
                    format!("doc_{}", &Uuid::new_v4().simple().to_string()[..12])
                });
                let data = req.data.unwrap_or_else(|| json!({}));
                let serialized = serde_json::to_string(&data)
                    .map_err(|err| ArtifactStoreError::InvalidRequest(err.to_string()))?;
                conn.execute(
                    "INSERT INTO artifact_kv (artifact_id, collection, doc_id, value_json, updated_at)
                     VALUES (?1, ?2, ?3, ?4, ?5)
                     ON CONFLICT(artifact_id, collection, doc_id)
                     DO UPDATE SET value_json = excluded.value_json, updated_at = excluded.updated_at",
                    params![id, collection, doc_id, serialized, now_str],
                )
                .map_err(|err| ArtifactStoreError::Storage(err.to_string()))?;
                Ok(
                    json!({ "collection": collection, "doc_id": doc_id, "data": data, "updated_at": now_str }),
                )
            }
            "update" => {
                let doc_id = req.doc_id.unwrap_or_else(|| "root".to_string());
                let existing_raw: Option<String> = conn
                    .query_row(
                        "SELECT value_json FROM artifact_kv WHERE artifact_id = ?1 AND collection = ?2 AND doc_id = ?3",
                        params![id, collection, doc_id],
                        |row| row.get(0),
                    )
                    .optional()
                    .map_err(|err| ArtifactStoreError::Storage(err.to_string()))?;
                let mut base = existing_raw
                    .and_then(|s| serde_json::from_str::<Value>(&s).ok())
                    .unwrap_or_else(|| json!({}));
                match req.data {
                    Some(Value::Object(patch)) if base.is_object() => {
                        if let Some(base_obj) = base.as_object_mut() {
                            for (k, v) in patch {
                                base_obj.insert(k, v);
                            }
                        }
                    }
                    Some(replacement) => {
                        base = replacement;
                    }
                    None => {}
                }
                let serialized = serde_json::to_string(&base)
                    .map_err(|err| ArtifactStoreError::InvalidRequest(err.to_string()))?;
                conn.execute(
                    "INSERT INTO artifact_kv (artifact_id, collection, doc_id, value_json, updated_at)
                     VALUES (?1, ?2, ?3, ?4, ?5)
                     ON CONFLICT(artifact_id, collection, doc_id)
                     DO UPDATE SET value_json = excluded.value_json, updated_at = excluded.updated_at",
                    params![id, collection, doc_id, serialized, now_str],
                )
                .map_err(|err| ArtifactStoreError::Storage(err.to_string()))?;
                Ok(
                    json!({ "collection": collection, "doc_id": doc_id, "data": base, "updated_at": now_str }),
                )
            }
            "seed" => {
                let Some(Value::Object(entries)) = req.data else {
                    return Err(ArtifactStoreError::InvalidRequest(
                        "seed requires data to be a JSON object mapping doc_id -> value".into(),
                    ));
                };
                let mut count = 0usize;
                for (doc_id, val) in entries {
                    let serialized = serde_json::to_string(&val)
                        .map_err(|err| ArtifactStoreError::InvalidRequest(err.to_string()))?;
                    conn.execute(
                        "INSERT INTO artifact_kv (artifact_id, collection, doc_id, value_json, updated_at)
                         VALUES (?1, ?2, ?3, ?4, ?5)
                         ON CONFLICT(artifact_id, collection, doc_id)
                         DO UPDATE SET value_json = excluded.value_json, updated_at = excluded.updated_at",
                        params![id, collection, doc_id, serialized, now_str],
                    )
                    .map_err(|err| ArtifactStoreError::Storage(err.to_string()))?;
                    count += 1;
                }
                Ok(json!({ "collection": collection, "seeded": count }))
            }
            "delete" => {
                let doc_id = req.doc_id.as_deref().unwrap_or("root");
                let removed = conn
                    .execute(
                        "DELETE FROM artifact_kv WHERE artifact_id = ?1 AND collection = ?2 AND doc_id = ?3",
                        params![id, collection, doc_id],
                    )
                    .map_err(|err| ArtifactStoreError::Storage(err.to_string()))?;
                Ok(json!({ "collection": collection, "doc_id": doc_id, "deleted": removed > 0 }))
            }
            other => Err(ArtifactStoreError::InvalidRequest(format!(
                "unsupported artifact_data op: {other}"
            ))),
        }
    }

    pub fn add_comment(
        &self,
        target_kind: &str,
        target_id: &str,
        req: CreateCommentRequest,
    ) -> Result<ArtifactComment, ArtifactStoreError> {
        let trimmed = req.body.trim();
        if trimmed.is_empty() {
            return Err(ArtifactStoreError::InvalidRequest(
                "comment body must not be empty".into(),
            ));
        }
        let comment = ArtifactComment {
            id: format!("cmt_{}", &Uuid::new_v4().simple().to_string()[..14]),
            target_kind: target_kind.to_string(),
            target_id: extract_id_from_address(target_id),
            version: req.version,
            author: req
                .author
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| "Studio Reviewer".to_string()),
            surface: req
                .surface
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| "web".to_string()),
            anchor: req.anchor,
            body: trimmed.to_string(),
            status: req
                .status
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| "open".to_string()),
            created_at: Utc::now().to_rfc3339(),
        };
        let anchor_json = comment
            .anchor
            .as_ref()
            .and_then(|val| serde_json::to_string(val).ok());
        let conn = self.connect()?;
        conn.execute(
            "INSERT INTO artifact_comments (id, target_kind, target_id, version, author, surface, anchor_json, body, status, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
            params![
                comment.id,
                comment.target_kind,
                comment.target_id,
                comment.version,
                comment.author,
                comment.surface,
                anchor_json,
                comment.body,
                comment.status,
                comment.created_at,
            ],
        )
        .map_err(|err| ArtifactStoreError::Storage(err.to_string()))?;
        Ok(comment)
    }

    pub fn list_comments(
        &self,
        target_kind: &str,
        target_id: &str,
    ) -> Result<Vec<ArtifactComment>, ArtifactStoreError> {
        let clean_id = extract_id_from_address(target_id);
        let conn = self.connect()?;
        let mut stmt = conn
            .prepare(
                "SELECT id, target_kind, target_id, version, author, surface, anchor_json, body, status, created_at
                 FROM artifact_comments
                 WHERE target_kind = ?1 AND target_id = ?2
                 ORDER BY created_at ASC",
            )
            .map_err(|err| ArtifactStoreError::Storage(err.to_string()))?;
        let rows = stmt
            .query_map(params![target_kind, clean_id], |row| {
                let anchor_raw: Option<String> = row.get(6)?;
                Ok(ArtifactComment {
                    id: row.get(0)?,
                    target_kind: row.get(1)?,
                    target_id: row.get(2)?,
                    version: row.get(3)?,
                    author: row.get(4)?,
                    surface: row.get(5)?,
                    anchor: anchor_raw.and_then(|s| serde_json::from_str(&s).ok()),
                    body: row.get(7)?,
                    status: row.get(8)?,
                    created_at: row.get(9)?,
                })
            })
            .map_err(|err| ArtifactStoreError::Storage(err.to_string()))?;

        let mut list = Vec::new();
        for item in rows {
            list.push(item.map_err(|err| ArtifactStoreError::Storage(err.to_string()))?);
        }
        Ok(list)
    }

    pub fn count_comments(&self, target_kind: &str, target_id: &str) -> usize {
        let Ok(conn) = self.connect() else {
            return 0;
        };
        conn.query_row(
            "SELECT COUNT(*) FROM artifact_comments WHERE target_kind = ?1 AND target_id = ?2",
            params![target_kind, target_id],
            |row| row.get::<_, i64>(0),
        )
        .unwrap_or(0)
        .max(0) as usize
    }
}

pub fn extract_id_from_address(raw: &str) -> String {
    let trimmed = raw.trim().trim_end_matches('/');
    if let Some((_, tail)) = trimmed.rsplit_once("/a/") {
        return tail.split('/').next().unwrap_or(tail).to_string();
    }
    trimmed.to_string()
}

fn resolve_file_input(input: ArtifactFileInput) -> Result<Vec<u8>, ArtifactStoreError> {
    match input {
        ArtifactFileInput::LocalPath(path) => fs::read(&path).map_err(|err| {
            ArtifactStoreError::InvalidRequest(format!("could not read local file {path}: {err}"))
        }),
        ArtifactFileInput::Text { text } => Ok(text.into_bytes()),
        ArtifactFileInput::Base64 { base64 } => BASE64.decode(base64.trim()).map_err(|err| {
            ArtifactStoreError::InvalidRequest(format!("invalid base64 attachment: {err}"))
        }),
    }
}

fn extract_html_title(html: &str) -> Option<String> {
    let lower = html.to_ascii_lowercase();
    let start = lower.find("<title")?;
    let open_end = html[start..].find('>')? + start + 1;
    let close_start = lower[open_end..].find("</title>")? + open_end;
    let raw = html[open_end..close_start].trim();
    (!raw.is_empty()).then(|| raw.chars().take(120).collect())
}

#[allow(clippy::too_many_arguments)]
fn build_summary(
    base_url: &str,
    id: &str,
    version: i64,
    head_version: i64,
    title: String,
    label: Option<String>,
    description: Option<String>,
    capabilities: ArtifactCapabilities,
    author_agent: Option<String>,
    project_id: Option<String>,
    job_id: Option<String>,
    gateway_review_id: Option<String>,
    comment_count: usize,
    created_at: String,
    updated_at: String,
) -> ArtifactSummary {
    let clean_base = base_url.trim_end_matches('/');
    let path = format!("/a/{id}/");
    let version_path = format!("/a/{id}/v/{version}/");
    ArtifactSummary {
        id: id.to_string(),
        version,
        head_version,
        title,
        label,
        description,
        capabilities,
        author_agent,
        project_id,
        job_id,
        gateway_review_id,
        comment_count,
        created_at,
        updated_at,
        url: format!("{clean_base}{path}"),
        version_url: format!("{clean_base}{version_path}"),
        path,
        version_path,
    }
}
