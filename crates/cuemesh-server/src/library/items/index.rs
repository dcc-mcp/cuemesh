//! Project registered outputs and workspace heads onto one public read model.
//! Each output belongs to one exact conversation. A Space's identity belongs
//! to the account catalog, even when a session also registered its address.
use super::{access::Session, missing, Access, Content, Filter, Item, Page, ServerError};
use crate::artifacts::types::valid_artifact_id;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use cuemesh_core::library::{OutputAssetKind, OutputAssetRecord};
use cuemesh_persist::artifact_catalog::library::{registration::SOURCE, Head, WINDOW};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};

struct Origin {
    session: Session,
    row: OutputAssetRecord,
}

struct Candidate {
    item: Item,
    origin: Option<Origin>,
}

impl Candidate {
    async fn finish(mut self, access: &mut Access<'_>) -> Item {
        // Only hydrate provenance for the returned page.
        if let Some(Origin { session, row }) = self.origin {
            self.item.parent_session_id = access
                .parent(&session, row.parent_session_id.as_deref())
                .await;
            if row.metadata.get("source").and_then(Value::as_str) == Some(SOURCE) {
                self.item.message_id = row.message_id;
                self.item.turn_index = row.turn_index;
            } else if let Some((id, seq)) = access.anchor(&session, &row).await {
                self.item.message_id = Some(id);
                self.item.turn_index = Some(seq);
            }
        }
        self.item
    }
}

#[derive(Default)]
struct Registrations {
    files: Vec<Candidate>,
    links: HashMap<String, Vec<Origin>>,
}

fn space_address(path: &str) -> Option<&str> {
    let id = path
        .strip_prefix("/a/")
        .or_else(|| path.strip_prefix("/api/v1/artifacts/"))
        .map(|p| p.strip_suffix('/').unwrap_or(p))
        .or_else(|| path.strip_prefix("artifact://"))?;
    valid_artifact_id(id).then_some(id)
}

// These digests identify a binding, not a capability. A lookup always rebuilds
// the item through the same grant checks and compares the complete locator.
pub(super) fn digest(fields: &[&str]) -> String {
    let mut hash = Sha256::new();
    for field in fields {
        hash.update((field.len() as u64).to_be_bytes());
        hash.update(field.as_bytes());
    }
    hex::encode(hash.finalize())
}

fn lookup(id: &str) -> Result<Option<String>, ServerError> {
    if id.len() > 160 {
        return Err(missing());
    }
    if let Some(hash) = id.strip_prefix("o_") {
        if hash.len() == 64 && hash.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Ok(None);
        }
    }
    let (_, encoded) = id
        .strip_prefix("a_")
        .and_then(|s| s.split_once('_'))
        .ok_or_else(missing)?;
    let raw = URL_SAFE_NO_PAD.decode(encoded).map_err(|_| missing())?;
    let key = String::from_utf8(raw).map_err(|_| missing())?;
    valid_artifact_id(&key)
        .then_some(Some(key))
        .ok_or_else(missing)
}

async fn records(access: &mut Access<'_>) -> Vec<OutputAssetRecord> {
    use super::super::{LIBRARY_OUTPUTS_KEY, MAX_OUTPUTS};
    let Ok((revision, mut value)) = access.state.store.settings(LIBRARY_OUTPUTS_KEY).await else {
        access.partial = true;
        return vec![];
    };
    if revision == 0 {
        return vec![];
    }
    let Some(Value::Array(rows)) = value.get_mut("items").map(Value::take) else {
        access.partial = true;
        return vec![];
    };
    // The legacy writer discards older registrations at this threshold. A
    // full array cannot distinguish exactly-full from previously evicted.
    access.truncated |= rows.len() >= MAX_OUTPUTS;
    let mut rows: Vec<OutputAssetRecord> = rows
        .into_iter()
        .take(MAX_OUTPUTS)
        .filter_map(|raw| match serde_json::from_value(raw) {
            Ok(row) => Some(row),
            Err(_) => {
                access.partial = true;
                None
            }
        })
        .collect();
    rows.sort_by(|a, b| {
        b.created_at
            .cmp(&a.created_at)
            .then_with(|| a.id.cmp(&b.id))
    });
    rows
}

async fn registrations(access: &mut Access<'_>, filter: &Filter) -> Registrations {
    let mut found = Registrations::default();
    let mut seen = HashSet::new();
    for row in records(access).await {
        let Some(sid) = row.session_id.as_deref() else {
            continue;
        };
        if !row.id.starts_with("out_")
            || !access.labels.id(&row.id)
            || chrono::DateTime::parse_from_rfc3339(&row.created_at).is_err()
            || filter.session_id.as_deref().is_some_and(|s| s != sid)
        {
            continue;
        }
        let Some(session) = access.session(sid).await else {
            continue;
        };
        // Optional publisher metadata may only narrow a grant. In particular,
        // never resolve an arbitrary project ID or a metadata artifact URL.
        if row.agent_id.as_ref().is_some_and(|a| a != &session.agent)
            || row
                .metadata
                .get("account_id")
                .is_some_and(|v| v.as_str() != Some(access.state.account_id.as_str()))
            || row
                .metadata
                .get("project_id")
                .is_some_and(|v| match session.project.as_ref() {
                    Some(p) => v.as_str() != Some(p.project_id.as_str()),
                    None => !v.is_null(),
                })
            || row
                .metadata
                .get("source")
                .is_some_and(|v| v == "message_scan")
        {
            continue;
        }
        // A stale or forged registration cannot displace another allowed
        // producer of the same output during deduplication.
        if row.metadata.get("source").and_then(Value::as_str) == Some(SOURCE)
            && access.anchor(&session, &row).await.is_none()
        {
            continue;
        }
        if let Some(id) = space_address(&row.path) {
            found
                .links
                .entry(id.to_owned())
                .or_default()
                .push(Origin { session, row });
            continue;
        }
        let root = session.project.as_ref().map(|p| p.project.as_str());
        let Some(path) = access.labels.output(&row.path, root) else {
            continue;
        };
        if !seen.insert((session.id.clone(), path.clone())) {
            continue;
        }
        let account = &access.state.account_id;
        let key = digest(&[
            account,
            &session.id,
            &session.agent,
            root.unwrap_or_default(),
            &row.id,
            &path,
        ]);
        let item = Item {
            id: format!("o_{key}"),
            account_id: account.clone(),
            title: access
                .labels
                .title(&row.title, path.rsplit('/').next().unwrap_or("Output")),
            kind: row.kind,
            created_at: row.created_at.clone(),
            updated_at: row.created_at.clone(),
            project: session.project.clone(),
            agent_id: Some(session.agent.clone()),
            session_id: Some(session.id.clone()),
            parent_session_id: None,
            message_id: None,
            turn_index: None,
            content: Content::Output {
                path,
                size_bytes: row.size_bytes,
                duration_ms: row.duration_ms,
            },
        };
        if filter.matches(&item) {
            found.files.push(Candidate {
                item,
                origin: Some(Origin { session, row }),
            });
        }
    }
    found
}

fn space_id(account: &str, head: &Head, session: Option<&Session>) -> String {
    let key = digest(&[
        account,
        &head.id,
        &head.created,
        head.project.as_deref().unwrap_or_default(),
        head.agent.as_deref().unwrap_or_default(),
        session.map_or("", |s| s.id.as_str()),
        session.map_or("", |s| s.agent.as_str()),
    ]);
    format!("a_{key}_{}", URL_SAFE_NO_PAD.encode(&head.id))
}

fn space(
    access: &Access<'_>,
    filter: &Filter,
    locator: Option<&str>,
    head: Head,
    projects: &[Session],
    registrations: &mut Registrations,
) -> Option<Candidate> {
    if head.id.starts_with("worktree_receipt_")
        || !valid_artifact_id(&head.id)
        || !access.labels.id(&head.id)
        || head
            .agent
            .as_deref()
            .is_some_and(|id| !access.agent_allowed(id))
        || chrono::DateTime::parse_from_rfc3339(&head.created).is_err()
        || chrono::DateTime::parse_from_rfc3339(&head.updated).is_err()
    {
        return None;
    }
    let matches = |s: &Session| {
        s.project.as_ref().map(|p| &p.project_id) == head.project.as_ref()
            && head.agent.as_ref().is_none_or(|a| a == &s.agent)
    };
    let account = &access.state.account_id;
    let origin = registrations
        .links
        .remove(&head.id)
        .unwrap_or_default()
        .into_iter()
        .find(|o| {
            matches(&o.session)
                && (o.row.metadata.get("source").and_then(Value::as_str) != Some(SOURCE)
                    || (head.agent.as_ref() == Some(&o.session.agent)
                        && head.job.as_deref().is_some_and(|job| {
                            o.row.metadata.get("run_id").and_then(Value::as_str) == Some(job)
                        })))
                && filter
                    .agent_id
                    .as_ref()
                    .is_none_or(|agent| agent == &o.session.agent)
                && locator.is_none_or(|id| id == space_id(account, &head, Some(&o.session)))
        });
    // An account-owned head has an independent read grant. A project-scoped
    // head additionally needs a current, authorized binding for that project.
    let project = if head.project.is_some() {
        let session = origin
            .as_ref()
            .map(|o| &o.session)
            .or_else(|| projects.iter().find(|s| matches(s)))?;
        Some(session.project.clone()?)
    } else {
        None
    };
    let item = Item {
        id: space_id(account, &head, origin.as_ref().map(|o| &o.session)),
        account_id: account.clone(),
        title: access.labels.title(&head.title, "Interactive Artifact"),
        kind: OutputAssetKind::Space,
        created_at: head.created,
        updated_at: head.updated,
        project,
        agent_id: head
            .agent
            .or_else(|| origin.as_ref().map(|o| o.session.agent.clone())),
        session_id: origin.as_ref().map(|o| o.session.id.clone()),
        parent_session_id: None,
        message_id: None,
        turn_index: None,
        content: Content::Artifact {
            artifact_id: head.id,
            version: head.version,
        },
    };
    Some(Candidate { item, origin })
}

pub(super) async fn page(
    mut access: Access<'_>,
    filter: Filter,
    id: Option<&str>,
) -> Result<Page, ServerError> {
    let artifact_id = id.map(lookup).transpose()?.flatten();
    let mut registrations = registrations(&mut access, &filter).await;
    let limit = filter.limit.unwrap_or(50);
    let mut items = Vec::new();
    let mut next_offset = None;
    // Offset is a continuation through two deterministic partitions. All
    // registrations fit in the retained set. Catalog pages have no lifetime
    // cap and advance past nonmatching rows even on an empty search page.
    let files = std::mem::take(&mut registrations.files);
    let head_offset = filter.offset.saturating_sub(files.len());
    let start = files.len() + head_offset;
    for (position, file) in files.into_iter().enumerate().skip(filter.offset) {
        if id.is_some_and(|key| key != file.item.id) {
            continue;
        }
        if items.len() == limit {
            next_offset = Some(position);
            break;
        }
        items.push(file.finish(&mut access).await);
    }
    let include_spaces = filter
        .kind
        .as_deref()
        .is_none_or(|k| matches!(k, "all" | "space"))
        && (filter.session_id.is_none() || !registrations.links.is_empty());
    if next_offset.is_none() && include_spaces && (id.is_none() || artifact_id.is_some()) {
        let heads = access
            .state
            .artifact_store()
            .and_then(|store| store.library_heads(artifact_id, head_offset));
        match heads {
            Ok(heads) => {
                let wanted = heads
                    .iter()
                    .take(WINDOW)
                    .filter_map(|h| h.project.clone())
                    .collect();
                let projects = access.projects(&wanted).await;
                for (position, head) in heads.into_iter().enumerate() {
                    if position == WINDOW {
                        next_offset = Some(start + position);
                        break;
                    }
                    let Some(candidate) =
                        space(&access, &filter, id, head, &projects, &mut registrations)
                    else {
                        continue;
                    };
                    if !filter.matches(&candidate.item)
                        || id.is_some_and(|key| key != candidate.item.id)
                    {
                        continue;
                    }
                    if items.len() == limit {
                        next_offset = Some(start + position);
                        break;
                    }
                    items.push(candidate.finish(&mut access).await);
                }
            }
            Err(_) => access.partial = true,
        }
    }
    if !access.state.accounts.owns_scope(&access.state.scope).await {
        return Err(ServerError::Forbidden);
    }
    Ok(Page {
        count: items.len(),
        items,
        has_more: next_offset.is_some(),
        next_offset,
        partial: access.partial,
        truncated: access.truncated,
    })
}
