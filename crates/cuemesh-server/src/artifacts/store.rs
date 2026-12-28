//! Tenant-scoped metadata and SHA-256 content-addressable blob storage for
//! versioned interactive Magpie-compatible artifacts, `db` collections, and comments.

use super::types::*;
use base64::{engine::general_purpose::STANDARD as BASE64, Engine};
use chrono::Utc;
use cuemesh_persist::artifact_catalog::{Catalog, Entry};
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

impl From<cuemesh_persist::PersistError> for ArtifactStoreError {
    fn from(error: cuemesh_persist::PersistError) -> Self {
        Self::Storage(error.to_string())
    }
}

#[derive(Clone)]
pub struct ArtifactStore {
    root: PathBuf,
    catalog: Catalog,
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

    pub(crate) fn fallback_dir(manifest_dir: Option<&Path>) -> PathBuf {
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
        Self::open_scoped(root, None)
    }

    pub(crate) fn open_scoped(
        root: PathBuf,
        shared: Option<Catalog>,
    ) -> Result<Self, ArtifactStoreError> {
        let blobs_dir = root.join("blobs");
        fs::create_dir_all(&blobs_dir)
            .map_err(|err| ArtifactStoreError::Storage(format!("create blobs dir: {err}")))?;
        let catalog = match shared {
            Some(catalog) => catalog,
            None => Catalog::local(root.join("artifacts.sqlite3"))?,
        };
        Ok(Self {
            root,
            catalog,
            blobs_dir,
        })
    }

    pub fn root(&self) -> &Path {
        &self.root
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
        for raw in self.catalog.job_files(job_id)? {
            let files: BTreeMap<String, StoredArtifactFile> =
                serde_json::from_str(&raw).unwrap_or_default();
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

        let existing = self.catalog.get(&id, None)?;
        let head = existing.as_ref().map_or(0, |entry| entry.head);
        if let Some(expected) = req.version {
            if expected != head {
                return Err(ArtifactStoreError::VersionConflict {
                    expected,
                    actual: head,
                });
            }
        }
        let next_version = head
            .checked_add(1)
            .ok_or_else(|| ArtifactStoreError::Storage("artifact version exhausted".into()))?;
        let mut files: BTreeMap<String, StoredArtifactFile> = existing
            .as_ref()
            .and_then(|entry| serde_json::from_str(&entry.files).ok())
            .unwrap_or_default();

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
            .or_else(|| existing.as_ref().map(|entry| entry.title.clone()))
            .unwrap_or_else(|| "Interactive Artifact".to_string());

        let capabilities = req.capabilities.unwrap_or_else(|| {
            existing
                .as_ref()
                .and_then(|entry| serde_json::from_str(&entry.capabilities).ok())
                .unwrap_or_default()
        });
        let previous = existing.as_ref();
        let created_at = previous
            .map(|entry| entry.created.clone())
            .unwrap_or_else(|| Utc::now().to_rfc3339());
        let now_str = Utc::now().to_rfc3339();

        let caps_json = serde_json::to_string(&capabilities)
            .map_err(|err| ArtifactStoreError::Storage(err.to_string()))?;
        let files_json = serde_json::to_string(&files)
            .map_err(|err| ArtifactStoreError::Storage(err.to_string()))?;

        let entry = self
            .catalog
            .publish(Entry {
                id,
                head: next_version,
                version: next_version,
                title: resolved_title,
                label: req.label,
                description: req
                    .description
                    .or_else(|| previous.and_then(|e| e.description.clone())),
                capabilities: caps_json,
                files: files_json,
                agent: req
                    .author_agent
                    .or_else(|| previous.and_then(|e| e.agent.clone())),
                project: req
                    .project_id
                    .or_else(|| previous.and_then(|e| e.project.clone())),
                job: req.job_id.or_else(|| previous.and_then(|e| e.job.clone())),
                review: req
                    .gateway_review_id
                    .or_else(|| previous.and_then(|e| e.review.clone())),
                created: created_at,
                updated: now_str,
                comments: 0,
            })?
            .map_err(|actual| ArtifactStoreError::VersionConflict {
                expected: head,
                actual,
            })?;

        Ok(ArtifactManifest {
            summary: build_summary(base_url, entry),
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
        let entry = self.catalog.get(&id, version)?.ok_or_else(|| {
            ArtifactStoreError::NotFound(
                version.map_or_else(|| id.clone(), |v| format!("{id}@v{v}")),
            )
        })?;
        let files: BTreeMap<String, StoredArtifactFile> =
            serde_json::from_str(&entry.files).unwrap_or_default();

        let html = if include_html {
            files
                .get("index.html")
                .and_then(|f| self.read_blob(&f.sha256).ok())
                .map(|bytes| String::from_utf8_lossy(&bytes).into_owned())
        } else {
            None
        };

        let summary = build_summary(base_url, entry);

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
        let entries = self.catalog.versions(&id)?;
        if entries.is_empty() {
            return Err(ArtifactStoreError::NotFound(id));
        }
        Ok(entries
            .into_iter()
            .map(|entry| build_summary(base_url, entry))
            .collect())
    }

    pub fn list(
        &self,
        project_id: Option<&str>,
        limit: usize,
        base_url: &str,
    ) -> Result<Vec<ArtifactSummary>, ArtifactStoreError> {
        Ok(self
            .catalog
            .list(project_id, limit)?
            .into_iter()
            .map(|entry| build_summary(base_url, entry))
            .collect())
    }

    /// Read only the current workspace heads. Never materialize HTML, files or capabilities.
    pub(crate) fn library_heads(
        &self,
        id: Option<String>,
        offset: usize,
    ) -> Result<Vec<cuemesh_persist::artifact_catalog::library::Head>, ArtifactStoreError> {
        Ok(self.catalog.library_heads(id, offset)?)
    }

    pub fn delete(&self, id_or_addr: &str) -> Result<bool, ArtifactStoreError> {
        let id = extract_id_from_address(id_or_addr);
        Ok(self.catalog.delete(id, Utc::now().to_rfc3339())?)
    }

    pub fn mutate_data(
        &self,
        artifact_id: &str,
        req: ArtifactDataRequest,
    ) -> Result<Value, ArtifactStoreError> {
        let id = extract_id_from_address(artifact_id);
        let now_str = Utc::now().to_rfc3339();
        let collection = if req.collection.trim().is_empty() {
            "default"
        } else {
            req.collection.trim()
        };

        match req.op.as_str() {
            "get" => {
                let doc_id = req.doc_id.as_deref().unwrap_or("root");
                let val = self
                    .catalog
                    .documents(&id, collection, Some(doc_id))?
                    .into_iter()
                    .next()
                    .map_or(Value::Null, |d| d.data);
                Ok(json!({ "collection": collection, "doc_id": doc_id, "data": val }))
            }
            "list" => {
                let items: Vec<_> = self
                    .catalog
                    .documents(&id, collection, None)?
                    .into_iter()
                    .map(|doc| json!({"id":doc.id,"data":doc.data,"updated_at":doc.updated_at}))
                    .collect();
                Ok(json!({ "collection": collection, "documents": items }))
            }
            "set" | "update" => {
                let merge = req.op == "update";
                let doc_id = req.doc_id.unwrap_or_else(|| {
                    if merge {
                        "root".to_owned()
                    } else {
                        format!("doc_{}", &Uuid::new_v4().simple().to_string()[..12])
                    }
                });
                let data = self.catalog.save_documents(
                    id,
                    collection.into(),
                    vec![(doc_id.clone(), req.data)],
                    merge,
                    now_str.clone(),
                )?;
                Ok(
                    json!({ "collection": collection, "doc_id":doc_id, "data":data, "updated_at":now_str }),
                )
            }
            "seed" => {
                let Some(Value::Object(entries)) = req.data else {
                    return Err(ArtifactStoreError::InvalidRequest(
                        "seed requires data to be a JSON object mapping doc_id -> value".into(),
                    ));
                };
                let count = entries.len();
                self.catalog.save_documents(
                    id,
                    collection.into(),
                    entries
                        .into_iter()
                        .map(|(key, data)| (key, Some(data)))
                        .collect(),
                    false,
                    now_str,
                )?;
                Ok(json!({ "collection": collection, "seeded": count }))
            }
            "delete" => {
                let doc_id = req.doc_id.as_deref().unwrap_or("root");
                let removed = self
                    .catalog
                    .delete_document(id, collection.into(), doc_id.into())?;
                Ok(json!({ "collection": collection, "doc_id": doc_id, "deleted": removed }))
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
        Ok(self.catalog.add_comment(comment)?)
    }

    pub fn list_comments(
        &self,
        target_kind: &str,
        target_id: &str,
    ) -> Result<Vec<ArtifactComment>, ArtifactStoreError> {
        Ok(self
            .catalog
            .comments(target_kind.to_owned(), extract_id_from_address(target_id))?)
    }

    pub fn count_comments(&self, target_kind: &str, target_id: &str) -> usize {
        self.catalog
            .count(target_kind.to_owned(), target_id.to_owned())
            .unwrap_or(0)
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

fn build_summary(base_url: &str, entry: Entry) -> ArtifactSummary {
    let clean_base = base_url.trim_end_matches('/');
    let path = format!("/a/{}/", entry.id);
    let version_path = format!("/a/{}/v/{}/", entry.id, entry.version);
    ArtifactSummary {
        id: entry.id,
        version: entry.version,
        head_version: entry.head,
        title: entry.title,
        label: entry.label,
        description: entry.description,
        capabilities: serde_json::from_str(&entry.capabilities).unwrap_or_default(),
        author_agent: entry.agent,
        project_id: entry.project,
        job_id: entry.job,
        gateway_review_id: entry.review,
        comment_count: entry.comments,
        created_at: entry.created,
        updated_at: entry.updated,
        url: format!("{clean_base}{path}"),
        version_url: format!("{clean_base}{version_path}"),
        path,
        version_path,
    }
}
