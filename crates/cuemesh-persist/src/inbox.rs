use super::*;
use serde_json::{json, Value};

#[derive(Debug, Default)]
pub struct InboxFilter {
    pub view: Option<String>,
    pub kind: Option<String>,
    pub agent_id: Option<String>,
    pub limit: usize,
    pub before: Option<(bool, i64)>,
}

#[derive(Debug)]
pub enum InboxEdit {
    Read(i64),
    Preferences {
        revision: i64,
        pinned: Option<bool>,
        archived: Option<bool>,
    },
}

pub(super) fn migrate(connection: &rusqlite::Connection) -> Result<(), PersistError> {
    connection.execute_batch(include_str!("inbox.sql"))?;
    connection.execute_batch(include_str!("inbox_seed.sql"))?;
    Ok(())
}

fn decode(row: &db::Row<'_, '_>) -> rusqlite::Result<String> {
    row.get(0)
}

pub(super) fn page(
    connection: &mut Connection,
    filter: InboxFilter,
) -> Result<Value, PersistError> {
    let transaction = connection.transaction()?;
    let (pinned, before) = filter
        .before
        .map_or((None, None), |(p, rev)| (Some(p), Some(rev)));
    let mut query = transaction.prepare(
        "SELECT payload FROM inbox_payload
         WHERE archived = CASE WHEN ?1 = 'archived' THEN 1 ELSE 0 END
           AND (?1 <> 'unread' OR read_through < activity_revision)
           AND (CAST(?2 AS TEXT) IS NULL OR kind = ?2) AND (CAST(?3 AS TEXT) IS NULL OR agent_id = ?3)
           AND (CAST(?4 AS BIGINT) IS NULL OR (pinned, activity_revision) < (?4, ?5))
         ORDER BY pinned DESC, activity_revision DESC LIMIT ?6",
    )?;
    let limit = i64::try_from(filter.limit.saturating_add(1)).unwrap_or(i64::MAX);
    let records = query.query_map(
        params![
            filter.view.as_deref().unwrap_or("all"),
            filter.kind,
            filter.agent_id,
            pinned,
            before,
            limit
        ],
        decode,
    )?;
    let mut items = Vec::new();
    for record in records {
        items.push(serde_json::from_str::<Value>(&record?)?);
    }
    let next = if items.len() > filter.limit {
        items.pop();
        items.last().map(|item| {
            format!(
                "{}.{}",
                u8::from(item["pinned"].as_bool().unwrap_or(false)),
                item["activity_revision"],
            )
        })
    } else {
        None
    };
    let counts = transaction.query_row("SELECT payload FROM inbox_counts", params![], decode)?;
    let revision: i64 =
        transaction.query_row("SELECT n - 1 FROM inbox_next_revision", params![], |row| {
            row.get(0)
        })?;
    Ok(json!({
        "items": items, "next_cursor": next, "sync_cursor": revision,
        "counts": serde_json::from_str::<Value>(&counts)?,
    }))
}

pub(super) fn item(connection: &Connection, id: &str) -> Result<Value, PersistError> {
    let payload = connection
        .query_row(
            "SELECT payload FROM inbox_payload WHERE id = ?1",
            [id],
            decode,
        )
        .optional()?
        .ok_or_else(|| PersistError::NotFound(id.into()))?;
    Ok(serde_json::from_str(&payload)?)
}

pub(super) fn edit(
    connection: &mut Connection,
    id: &str,
    edit: InboxEdit,
) -> Result<Value, PersistError> {
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let current = item(&transaction, id)?;
    match edit {
        InboxEdit::Read(through) => {
            let recent = current["activity_revision"].as_i64().unwrap_or_default();
            if through < 0 || through > recent {
                return Err(PersistError::Conflict(
                    "read revision is outside the item history",
                ));
            }
            transaction.execute(
                "UPDATE inbox_items SET read_through = ?2, revision = (SELECT n FROM inbox_next_revision)
                 WHERE id = ?1 AND read_through < ?2",
                params![id, through],
            )?;
        }
        InboxEdit::Preferences {
            revision,
            pinned,
            archived,
        } => {
            if current["revision"].as_i64() != Some(revision) {
                return Err(PersistError::StaleRevision);
            }
            transaction.execute(
                "UPDATE inbox_items SET pinned = COALESCE(?2, pinned), archived = COALESCE(?3, archived),
                     revision = (SELECT n FROM inbox_next_revision)
                 WHERE id = ?1 AND (pinned <> COALESCE(?2, pinned) OR archived <> COALESCE(?3, archived))",
                params![id, pinned, archived],
            )?;
        }
    }
    let updated = item(&transaction, id)?;
    transaction.commit()?;
    Ok(updated)
}

pub(super) fn changes(
    connection: &Connection,
    after: i64,
) -> Result<Vec<(i64, String)>, PersistError> {
    let mut query = connection
        .prepare("SELECT seq, payload FROM inbox_changes WHERE seq > ?1 ORDER BY seq LIMIT 100")?;
    let rows = query.query_map([after], |row| Ok((row.get(0)?, row.get(1)?)))?;
    Ok(rows.collect::<Result<_, _>>()?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn approval_changes_keep_pending_and_unread_counts_independent() {
        let store = SqliteStore::open_memory().unwrap();
        store.migrate().await.unwrap();
        let mut approval = ApprovalRecord {
            id: "review".into(),
            session_id: None,
            run_id: None,
            status: "pending".into(),
            summary: "Review output".into(),
            created_at: now(),
            decided_at: None,
            decided_by: None,
        };
        store.upsert_approval(&approval).await.unwrap();
        let current = store.inbox_item("approval:review").await.unwrap();
        let read = store
            .edit_inbox(
                "approval:review",
                InboxEdit::Read(current["activity_revision"].as_i64().unwrap()),
            )
            .await
            .unwrap();
        assert_eq!(read["unread"], false);
        let page = store
            .inbox_page(InboxFilter {
                limit: 1,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(
            page["counts"],
            json!({"active_unread":0,"pending_approvals":1})
        );
        approval.status = "approved".into();
        approval.decided_at = Some(now());
        store.upsert_approval(&approval).await.unwrap();
        let page = store
            .inbox_page(InboxFilter {
                limit: 1,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(
            page["counts"],
            json!({"active_unread":1,"pending_approvals":0})
        );
        let changes = store.inbox_changes(0).await.unwrap();
        assert_eq!(changes.len(), 3);
    }
}
