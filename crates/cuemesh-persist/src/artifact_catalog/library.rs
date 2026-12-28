//! Bounded workspace metadata for the authenticated Library. The legacy list
//! still returns full summaries and retains its original limit.
pub mod registration;

use super::{params, Catalog, Result};

/// One extra row tells the caller whether another window exists.
pub const WINDOW: usize = 512;

pub struct Head {
    pub id: String,
    pub version: i64,
    pub title: String,
    pub agent: Option<String>,
    pub project: Option<String>,
    pub job: Option<String>,
    pub created: String,
    pub updated: String,
}

impl Catalog {
    pub fn library_heads(&self, id: Option<String>, offset: usize) -> Result<Vec<Head>> {
        self.run(move |conn, prefix| {
            // Avoid selecting blobs, manifests, user descriptions, job metadata or
            // arbitrary JSON. Oversized identifiers cannot become unscoped rows.
            let mut query = conn.prepare(&format!(
                "SELECT a.id,a.head_version,
                        CASE WHEN length(v.title)<=160 THEN v.title ELSE '' END,
                        a.author_agent,a.project_id,a.created_at,a.updated_at,
                        CASE WHEN length(a.job_id)>128 THEN '' ELSE a.job_id END
                 FROM {prefix}artifacts a JOIN {prefix}artifact_versions v
                   ON v.id=a.id AND v.version=a.head_version
                 WHERE a.deleted=0 AND (CAST(?1 AS TEXT) IS NULL OR a.id=?1)
                   AND length(a.id)<=64 AND length(coalesce(a.author_agent,''))<=128
                   AND length(coalesce(a.project_id,''))<=128
                 ORDER BY a.updated_at DESC,a.id LIMIT ?2 OFFSET ?3"
            ))?;
            let limit = if id.is_some() { 1 } else { WINDOW + 1 };
            Ok(query
                .query_map(params![id, limit as i64, offset as i64], |row| {
                    Ok(Head {
                        id: row.get(0)?,
                        version: row.get(1)?,
                        title: row.get(2)?,
                        agent: row.get(3)?,
                        project: row.get(4)?,
                        created: row.get(5)?,
                        updated: row.get(6)?,
                        job: row.get(7)?,
                    })
                })?
                .collect::<rusqlite::Result<_>>()?)
        })
    }
}
