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

/// Recompute the materialized counters from `inbox_items` and return the
/// rebuilt `(active_unread, pending_approvals)` pair. Used by tests to assert
/// the maintained counters match the authoritative item rows; it is
/// intentionally O(n) and never called on the read path. The equivalent
/// migration-time backfill lives in SQL (see `inbox.sql` / `008_inbox_counters.sql`).
#[cfg(test)]
pub(super) fn rebuild_counters(
    connection: &rusqlite::Connection,
) -> Result<(i64, i64), PersistError> {
    let (active_unread, pending_approvals): (i64, i64) = connection.query_row(
        "SELECT
            COUNT(*) FILTER (WHERE archived = 0 AND read_through < activity_revision),
            COUNT(*) FILTER (WHERE kind = 'approval' AND pending = 1)
         FROM inbox_items",
        params![],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    connection.execute(
        "UPDATE inbox_counters SET active_unread = ?1, pending_approvals = ?2 WHERE id = 1",
        params![active_unread, pending_approvals],
    )?;
    Ok((active_unread, pending_approvals))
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
    // O(1) primary-key read of the maintained row. No scan of inbox_items.
    let (active_unread, pending_approvals): (i64, i64) = transaction.query_row(
        "SELECT active_unread, pending_approvals FROM inbox_counters WHERE id = 1",
        params![],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    let revision: i64 =
        transaction.query_row("SELECT n - 1 FROM inbox_next_revision", params![], |row| {
            row.get(0)
        })?;
    Ok(json!({
        "items": items, "next_cursor": next, "sync_cursor": revision,
        "counts": json!({"active_unread": active_unread, "pending_approvals": pending_approvals}),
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

    fn live_counters(store: &SqliteStore) -> (i64, i64) {
        let connection = store.connection().unwrap();
        live_counters_from(&connection)
    }

    fn live_counters_from(connection: &db::Connection) -> (i64, i64) {
        connection
            .query_row(
                "SELECT active_unread, pending_approvals FROM inbox_counters WHERE id = 1",
                params![],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap()
    }

    /// Return `(live, rebuilt)` from a single locked connection.
    fn live_and_rebuilt(store: &SqliteStore) -> ((i64, i64), (i64, i64)) {
        let connection = store.connection().unwrap();
        let live = live_counters_from(&connection);
        let rebuilt = rebuild_counters(connection.sqlite().unwrap()).unwrap();
        (live, rebuilt)
    }

    /// Insert a large fixture directly, bypassing the source triggers. Each
    /// item gets a unique revision so the change-log PK stays unique.
    fn seed_items(store: &SqliteStore, count: i64) {
        let connection = store.connection().unwrap();
        let sqlite = connection.sqlite().unwrap();
        let mut statement = sqlite
            .prepare(
                "INSERT INTO inbox_items
                    (id, kind, source, title, preview, updated_at, target,
                     activity_revision, revision, read_through, archived, pending)
                 VALUES (?1, 'conversation', 'import', 't', 'p', '2026-01-01T00:00:00Z',
                         '{}', ?2, ?2, ?3, ?4, 0)",
            )
            .unwrap();
        for i in 1..=count {
            // Every 3rd item is read; every 5th is archived.
            let read_through = if i % 3 == 0 { i } else { 0 };
            let archived = i64::from(i % 5 == 0);
            statement
                .execute(params![format!("conversation:s{i}"), i, read_through, archived])
                .unwrap();
        }
    }

    #[tokio::test]
    async fn counts_follow_every_edit_kind_and_match_rebuild() {
        let store = SqliteStore::open_memory().unwrap();
        store.migrate().await.unwrap();
        seed_items(&store, 60);
        let expected = {
            let connection = store.connection().unwrap();
            rebuild_counters(connection.sqlite().unwrap()).unwrap()
        };
        assert_eq!(live_counters(&store), expected);
        assert_eq!(expected.0, 32); // 60 items: unread = not(read every 3rd) and not(archived every 5th)
        assert!(expected.1 >= 0);

        // Read one unread item -> active_unread drops by one.
        let page = store
            .inbox_page(InboxFilter {
                limit: 5,
                ..Default::default()
            })
            .await
            .unwrap();
        let first = &page["items"][0];
        let before = live_counters(&store);
        store
            .edit_inbox(
                first["id"].as_str().unwrap(),
                InboxEdit::Read(first["activity_revision"].as_i64().unwrap()),
            )
            .await
            .unwrap();
        assert_eq!(live_counters(&store).0, before.0 - 1);
        let (live, rebuilt) = live_and_rebuilt(&store);
        assert_eq!(live, rebuilt);

        // Archive one item -> active_unread drops by one if it was unread.
        let page = store
            .inbox_page(InboxFilter {
                limit: 5,
                ..Default::default()
            })
            .await
            .unwrap();
        let target = &page["items"][0];
        let was_unread = target["unread"].as_bool().unwrap_or(false);
        let before = live_counters(&store);
        store
            .edit_inbox(
                target["id"].as_str().unwrap(),
                InboxEdit::Preferences {
                    revision: target["revision"].as_i64().unwrap(),
                    pinned: None,
                    archived: Some(true),
                },
            )
            .await
            .unwrap();
        if was_unread {
            assert_eq!(live_counters(&store).0, before.0 - 1);
        }
        let (live, rebuilt) = live_and_rebuilt(&store);
        assert_eq!(live, rebuilt);
    }

    #[tokio::test]
    async fn page_reads_counter_row_without_full_recount() {
        let store = SqliteStore::open_memory().unwrap();
        store.migrate().await.unwrap();
        seed_items(&store, 2000);

        // Poison the maintained row with sentinel values. If the page read
        // recomputed counts from inbox_items it would return the real values;
        // returning the sentinels proves the O(1) row is the source.
        {
            let connection = store.connection().unwrap();
            connection
                .execute(
                    "UPDATE inbox_counters SET active_unread = 111, pending_approvals = 222 WHERE id = 1",
                    params![],
                )
                .unwrap();
        }
        let page = store
            .inbox_page(InboxFilter {
                limit: 5,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(page["items"].as_array().unwrap().len(), 5);
        assert_eq!(
            page["counts"],
            json!({"active_unread": 111, "pending_approvals": 222})
        );

        // A rebuild recomputes the authoritative values from the fixture.
        let expected = {
            let connection = store.connection().unwrap();
            rebuild_counters(connection.sqlite().unwrap()).unwrap()
        };
        assert_ne!(expected, (111, 222));
        assert_eq!(live_counters(&store), expected);
        let page = store
            .inbox_page(InboxFilter {
                limit: 5,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(
            page["counts"],
            json!({"active_unread": expected.0, "pending_approvals": expected.1})
        );
    }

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

    #[tokio::test]
    async fn delete_maintains_counters() {
        let store = SqliteStore::open_memory().unwrap();
        store.migrate().await.unwrap();
        seed_items(&store, 9);
        // Also add a pending approval item so pending_approvals is exercised.
        {
            let connection = store.connection().unwrap();
            connection.execute(
                "INSERT INTO inbox_items
                    (id, kind, source, title, preview, updated_at, target,
                     activity_revision, revision, read_through, archived, pending)
                 VALUES ('approval:del', 'approval', 'approval', 't', 'p',
                         '2026-01-01T00:00:00Z', '{}', 100, 100, 100, 0, 1)",
                params![],
            ).unwrap();
        }
        let (live, rebuilt) = live_and_rebuilt(&store);
        assert_eq!(live, rebuilt);
        assert_eq!(live.1, 1);

        {
            let connection = store.connection().unwrap();
            connection.execute("DELETE FROM inbox_items WHERE id = 'approval:del'", params![]).unwrap();
            connection.execute("DELETE FROM inbox_items WHERE id = 'conversation:s1'", params![]).unwrap();
        }
        let (live, rebuilt) = live_and_rebuilt(&store);
        assert_eq!(live, rebuilt);
        assert_eq!(live.1, 0);
        assert_eq!(live.0, rebuilt.0);
    }

    #[tokio::test]
    async fn reimport_upsert_does_not_double_count() {
        let store = SqliteStore::open_memory().unwrap();
        store.migrate().await.unwrap();
        seed_items(&store, 9);
        let before = live_counters(&store);
        {
            let connection = store.connection().unwrap();
            // Simulate the upsert path used by inbox_conversation: a conflict
            // update that refreshes an existing active unread item.
            connection.execute(
                "INSERT INTO inbox_items
                    (id, kind, source, title, preview, updated_at, target,
                     activity_revision, revision, read_through, archived, pending)
                 VALUES ('conversation:s1', 'conversation', 'import', 't2', 'p2',
                         '2026-01-02T00:00:00Z', '{}', 1, 50, 0, 0, 0)
                 ON CONFLICT(id) DO UPDATE SET
                    source=excluded.source, preview=excluded.preview,
                    updated_at=excluded.updated_at, target=excluded.target,
                    activity_revision=excluded.activity_revision,
                    revision=excluded.revision, archived=0",
                params![],
            ).unwrap();
        }
        let (live, rebuilt) = live_and_rebuilt(&store);
        assert_eq!(live, rebuilt);
        assert_eq!(live, before); // item stayed active-unread: no net change
    }
}
