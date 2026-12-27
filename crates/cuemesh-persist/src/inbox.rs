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
                .execute(params![
                    format!("conversation:s{i}"),
                    i,
                    read_through,
                    archived
                ])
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
            connection
                .execute(
                    "INSERT INTO inbox_items
                    (id, kind, source, title, preview, updated_at, target,
                     activity_revision, revision, read_through, archived, pending)
                 VALUES ('approval:del', 'approval', 'approval', 't', 'p',
                         '2026-01-01T00:00:00Z', '{}', 100, 100, 100, 0, 1)",
                    params![],
                )
                .unwrap();
        }
        let (live, rebuilt) = live_and_rebuilt(&store);
        assert_eq!(live, rebuilt);
        assert_eq!(live.1, 1);

        {
            let connection = store.connection().unwrap();
            connection
                .execute(
                    "DELETE FROM inbox_items WHERE id = 'approval:del'",
                    params![],
                )
                .unwrap();
            connection
                .execute(
                    "DELETE FROM inbox_items WHERE id = 'conversation:s1'",
                    params![],
                )
                .unwrap();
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
            connection
                .execute(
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
                )
                .unwrap();
        }
        let (live, rebuilt) = live_and_rebuilt(&store);
        assert_eq!(live, rebuilt);
        assert_eq!(live, before); // item stayed active-unread: no net change
    }

    #[tokio::test]
    async fn silent_scheduled_clean_success_suppresses_inbox_and_preserves_history() {
        let store = SqliteStore::open_memory().unwrap();
        store.migrate().await.unwrap();
        let ts = "2026-06-01T00:00:00Z";
        let session = SessionRecord {
            id: "s-sched".into(),
            agent_id: "agent-a".into(),
            status: "open".into(),
            created_at: ts.into(),
            updated_at: ts.into(),
            closed_at: None,
        };
        store.upsert_session(&session).await.unwrap();

        let make_task = |id: &str, source: &str, notification: Option<&str>| TaskRecord {
            id: id.into(),
            session_id: Some("s-sched".into()),
            agent_id: "agent-a".into(),
            kind: "prompt".into(),
            source: source.into(),
            thread_id: Some("s-sched".into()),
            worker_id: None,
            execution_dir: None,
            prompt: format!("prompt for {id}"),
            options_json: None,
            context: None,
            status: "queued".into(),
            attempts: 0,
            max_attempts: 1,
            run_after: ts.into(),
            lease_until: None,
            lease_owner: None,
            lease_generation: 0,
            waiting_reason: None,
            notification: notification.map(str::to_owned),
            last_error: None,
            created_at: ts.into(),
            updated_at: ts.into(),
            completed_at: None,
        };

        let finish_ok = |task: &TaskRecord, msg_id: &str, text: &str| {
            let mut done = task.clone();
            done.status = "completed".into();
            done.attempts = 1;
            done.completed_at = Some(ts.into());
            let msg = MessageRecord {
                id: msg_id.into(),
                session_id: "s-sched".into(),
                role: "assistant".into(),
                content: text.into(),
                seq: 0,
                context: None,
                created_at: ts.into(),
            };
            (done, msg)
        };
        let claim = |store: &SqliteStore, id: &str| {
            let conn = store.connection().unwrap();
            conn.execute(
                "UPDATE tasks SET status='running', attempts=1, lease_owner='w', lease_until='2099-01-01T00:00:00Z', lease_generation=1 WHERE id=?1",
                params![id],
            )
            .unwrap();
        };

        // Seed an existing archived + pinned conversation so we can verify silent runs
        // never reopen archived conversations, touch pinned state, or bump unread/changes.
        let seed_task = make_task("run_seed", "web", None);
        store.upsert_task(&seed_task).await.unwrap();
        claim(&store, "run_seed");
        let (mut seed_done, seed_msg) = finish_ok(&seed_task, "msg_seed", "Initial reply");
        seed_done.lease_owner = Some("w".into());
        seed_done.lease_generation = 1;
        assert!(store
            .finish_claimed_task(&seed_done, Some(&seed_msg), None)
            .await
            .unwrap());
        let conv = store.inbox_item("conversation:s-sched").await.unwrap();
        let conv = store
            .edit_inbox(
                "conversation:s-sched",
                InboxEdit::Read(conv["activity_revision"].as_i64().unwrap()),
            )
            .await
            .unwrap();
        let conv = store
            .edit_inbox(
                "conversation:s-sched",
                InboxEdit::Preferences {
                    revision: conv["revision"].as_i64().unwrap(),
                    pinned: Some(true),
                    archived: Some(true),
                },
            )
            .await
            .unwrap();
        assert_eq!(conv["archived"], true);
        assert_eq!(conv["pinned"], true);
        assert_eq!(conv["unread"], false);
        let changes_before = store.inbox_changes(0).await.unwrap().len();

        // 1. Clean successful silent scheduled run: zero inbox churn, full history preserved.
        let silent = make_task("run_silent_ok", "schedule", Some("silent"));
        store.upsert_task(&silent).await.unwrap();
        claim(&store, "run_silent_ok");
        let (mut silent_done, silent_msg) = finish_ok(&silent, "msg_silent", "All healthy");
        silent_done.lease_owner = Some("w".into());
        silent_done.lease_generation = 1;
        assert!(store
            .finish_claimed_task(&silent_done, Some(&silent_msg), None)
            .await
            .unwrap());
        assert!(store.inbox_item("run_outcome:run_silent_ok").await.is_err());
        assert_eq!(store.inbox_changes(0).await.unwrap().len(), changes_before);
        let conv_after = store.inbox_item("conversation:s-sched").await.unwrap();
        assert_eq!(conv_after["archived"], true);
        assert_eq!(conv_after["pinned"], true);
        assert_eq!(conv_after["unread"], false);
        assert_eq!(conv_after["revision"], conv["revision"]);
        // History and events are fully retained.
        let stored_task = store.get_task("run_silent_ok").await.unwrap().unwrap();
        assert_eq!(stored_task.status, "completed");
        assert_eq!(stored_task.notification.as_deref(), Some("silent"));
        let messages = store.list_messages("s-sched").await.unwrap();
        assert!(messages.iter().any(|m| m.id == "msg_silent"));
        let events = store.list_events("s-sched", 0).await.unwrap();
        assert!(events
            .iter()
            .any(|e| e.event_type == "prompt.completed" && e.data["run_id"] == "run_silent_ok"));

        // 2. Manual/default scheduled run (`notification = None`) still notifies normally.
        let normal_sched = make_task("run_sched_default", "schedule", None);
        store.upsert_task(&normal_sched).await.unwrap();
        claim(&store, "run_sched_default");
        let (mut ns_done, ns_msg) = finish_ok(&normal_sched, "msg_sched_default", "Manual check");
        ns_done.lease_owner = Some("w".into());
        ns_done.lease_generation = 1;
        assert!(store
            .finish_claimed_task(&ns_done, Some(&ns_msg), None)
            .await
            .unwrap());
        assert!(store
            .inbox_item("run_outcome:run_sched_default")
            .await
            .is_ok());
        let conv_reopened = store.inbox_item("conversation:s-sched").await.unwrap();
        assert_eq!(conv_reopened["archived"], false);
        assert_eq!(conv_reopened["unread"], true);

        // 3. Silent scheduled failure still produces a `run_outcome` item.
        let failed = make_task("run_silent_fail", "schedule", Some("silent"));
        store.upsert_task(&failed).await.unwrap();
        claim(&store, "run_silent_fail");
        let mut failed_done = failed.clone();
        failed_done.status = "failed".into();
        failed_done.attempts = 1;
        failed_done.lease_owner = Some("w".into());
        failed_done.lease_generation = 1;
        failed_done.last_error = Some("disk full".into());
        failed_done.completed_at = Some(ts.into());
        assert!(store
            .finish_claimed_task(&failed_done, None, None)
            .await
            .unwrap());
        let fail_item = store
            .inbox_item("run_outcome:run_silent_fail")
            .await
            .unwrap();
        assert_eq!(fail_item["title"], "Run failed");

        // 4. Channel delivery failure always produces a `delivery_issue` item.
        let delivery_evt = EventRecord {
            id: "evt_delivery_fail".into(),
            session_id: "s-sched".into(),
            event_type: "channel.reply.failed".into(),
            data: json!({"run_id": "run_silent_ok", "channel_id": "wecom", "error": "timeout"}),
            seq: 0,
            created_at: ts.into(),
        };
        store.append_event(&delivery_evt).await.unwrap();
        let del_item = store
            .inbox_item("delivery_issue:evt_delivery_fail")
            .await
            .unwrap();
        assert_eq!(del_item["kind"], "delivery_issue");

        // 5. Runtime approval request becomes immediately visible and idempotent on replay,
        //    and resolving/expiring clears pending state without duplicates.
        let running = make_task("run_rt_appr", "schedule", Some("silent"));
        store.upsert_task(&running).await.unwrap();
        let req_evt = EventRecord {
            id: "evt_rt_req_1".into(),
            session_id: "s-sched".into(),
            event_type: "prompt.approval.requested".into(),
            data: json!({"run_id": "run_rt_appr", "approval_id": "appr_rt_1", "title": "Confirm action", "detail": "Need input"}),
            seq: 0,
            created_at: ts.into(),
        };
        store.append_event(&req_evt).await.unwrap();
        let rt_item = store
            .inbox_item("runtime_approval:run_rt_appr:appr_rt_1")
            .await
            .unwrap();
        assert_eq!(rt_item["kind"], "approval");
        assert_eq!(rt_item["pending"], true);
        assert_eq!(rt_item["target"]["run_id"], "run_rt_appr");
        assert_eq!(live_counters(&store).1, 1);

        // Replay of the same request does not duplicate or reopen.
        let req_replay = EventRecord {
            id: "evt_rt_req_1_replay".into(),
            ..req_evt.clone()
        };
        store.append_event(&req_replay).await.unwrap();
        assert_eq!(live_counters(&store).1, 1);

        // Resolve clears pending.
        let res_evt = EventRecord {
            id: "evt_rt_res_1".into(),
            session_id: "s-sched".into(),
            event_type: "prompt.approval.resolved".into(),
            data: json!({"run_id": "run_rt_appr", "approval_id": "appr_rt_1", "option_id": "allow"}),
            seq: 0,
            created_at: ts.into(),
        };
        store.append_event(&res_evt).await.unwrap();
        let rt_resolved = store
            .inbox_item("runtime_approval:run_rt_appr:appr_rt_1")
            .await
            .unwrap();
        assert_eq!(rt_resolved["pending"], false);
        assert_eq!(live_counters(&store).1, 0);

        // Cancelling a run clears any still-pending runtime approval.
        let cancel_run = make_task("run_rt_cancel", "schedule", Some("silent"));
        store.upsert_task(&cancel_run).await.unwrap();
        let req_cancel = EventRecord {
            id: "evt_rt_req_cancel".into(),
            session_id: "s-sched".into(),
            event_type: "prompt.approval.requested".into(),
            data: json!({"run_id": "run_rt_cancel", "approval_id": "appr_rt_c", "title": "Wait"}),
            seq: 0,
            created_at: ts.into(),
        };
        store.append_event(&req_cancel).await.unwrap();
        assert_eq!(live_counters(&store).1, 1);
        store.cancel_task("run_rt_cancel", ts).await.unwrap();
        let rt_cancelled = store
            .inbox_item("runtime_approval:run_rt_cancel:appr_rt_c")
            .await
            .unwrap();
        assert_eq!(rt_cancelled["pending"], false);
        assert_eq!(live_counters(&store).1, 0);
        let (live, rebuilt) = live_and_rebuilt(&store);
        assert_eq!(live, rebuilt);
    }

    #[tokio::test]
    async fn terminal_task_clears_multiple_pending_runtime_approvals_with_distinct_seqs() {
        let store = SqliteStore::open_memory().unwrap();
        store.migrate().await.unwrap();
        let ts = "2026-12-27T12:00:00Z";
        store
            .upsert_session(&SessionRecord {
                id: "s-multi".into(),
                agent_id: "agent-1".into(),
                status: "open".into(),
                created_at: ts.into(),
                updated_at: ts.into(),
                closed_at: None,
            })
            .await
            .unwrap();

        let make_run = |id: &str| TaskRecord {
            id: id.into(),
            session_id: Some("s-multi".into()),
            agent_id: "agent-1".into(),
            kind: "prompt".into(),
            source: "schedule".into(),
            thread_id: Some("s-multi".into()),
            worker_id: None,
            execution_dir: None,
            prompt: "check".into(),
            options_json: None,
            context: None,
            status: "running".into(),
            attempts: 1,
            max_attempts: 1,
            run_after: ts.into(),
            lease_until: None,
            lease_owner: None,
            lease_generation: 0,
            waiting_reason: None,
            notification: Some("silent".into()),
            last_error: None,
            created_at: ts.into(),
            updated_at: ts.into(),
            completed_at: None,
        };

        for (run_id, terminal_status) in [
            ("run_multi_fail", "failed"),
            ("run_multi_cancel", "cancelled"),
            ("run_multi_complete", "completed"),
        ] {
            let run = make_run(run_id);
            store.upsert_task(&run).await.unwrap();
            for appr in ["appr_1", "appr_2"] {
                store
                    .append_event(&EventRecord {
                        id: format!("evt_{run_id}_{appr}"),
                        session_id: "s-multi".into(),
                        event_type: "prompt.approval.requested".into(),
                        data: json!({
                            "run_id": run_id,
                            "approval_id": appr,
                            "title": format!("Confirm {appr}"),
                        }),
                        seq: 0,
                        created_at: ts.into(),
                    })
                    .await
                    .unwrap();
            }
            assert_eq!(live_counters(&store).1, 2);

            let max_seq_before: i64 = {
                let conn = store.connection().unwrap();
                conn.query_row(
                    "SELECT COALESCE(MAX(seq), 0) FROM inbox_changes",
                    params![],
                    |r: &db::Row<'_, '_>| r.get(0),
                )
                .unwrap()
            };

            let updated = TaskRecord {
                status: terminal_status.into(),
                updated_at: "2026-12-27T12:01:00Z".into(),
                ..run
            };
            store.upsert_task(&updated).await.unwrap();

            let stored = store.get_task(run_id).await.unwrap().unwrap();
            assert_eq!(stored.status, terminal_status);
            for appr in ["appr_1", "appr_2"] {
                let item = store
                    .inbox_item(&format!("runtime_approval:{run_id}:{appr}"))
                    .await
                    .unwrap();
                assert_eq!(item["pending"], false);
            }
            assert_eq!(live_counters(&store).1, 0);

            let seqs_after: Vec<i64> = {
                let conn = store.connection().unwrap();
                let mut stmt = conn
                    .prepare("SELECT seq FROM inbox_changes WHERE seq > ?1 ORDER BY seq")
                    .unwrap();
                stmt.query_map([max_seq_before], |r: &db::Row<'_, '_>| r.get(0))
                    .unwrap()
                    .map(|r| r.unwrap())
                    .collect()
            };
            assert_eq!(seqs_after.len(), 2);
            assert_ne!(seqs_after[0], seqs_after[1]);
        }

        let (live, rebuilt) = live_and_rebuilt(&store);
        assert_eq!(live, rebuilt);
    }

    #[tokio::test]
    async fn expired_runtime_approval_event_is_not_inserted_as_pending() {
        let store = SqliteStore::open_memory().unwrap();
        store.migrate().await.unwrap();
        let ts = "2026-12-27T12:00:00Z";
        store
            .upsert_session(&SessionRecord {
                id: "s-exp".into(),
                agent_id: "agent-1".into(),
                status: "open".into(),
                created_at: ts.into(),
                updated_at: ts.into(),
                closed_at: None,
            })
            .await
            .unwrap();
        store
            .upsert_task(&TaskRecord {
                id: "run_exp".into(),
                session_id: Some("s-exp".into()),
                agent_id: "agent-1".into(),
                kind: "prompt".into(),
                source: "schedule".into(),
                thread_id: Some("s-exp".into()),
                worker_id: None,
                execution_dir: None,
                prompt: "check".into(),
                options_json: None,
                context: None,
                status: "running".into(),
                attempts: 1,
                max_attempts: 1,
                run_after: ts.into(),
                lease_until: None,
                lease_owner: None,
                lease_generation: 0,
                waiting_reason: None,
                notification: Some("silent".into()),
                last_error: None,
                created_at: ts.into(),
                updated_at: ts.into(),
                completed_at: None,
            })
            .await
            .unwrap();

        store
            .append_event(&EventRecord {
                id: "evt_exp".into(),
                session_id: "s-exp".into(),
                event_type: "prompt.approval.requested".into(),
                data: json!({
                    "run_id": "run_exp",
                    "approval_id": "appr_exp",
                    "title": "Expired request",
                    "expires_at": "2020-01-01T00:00:00Z"
                }),
                seq: 0,
                created_at: ts.into(),
            })
            .await
            .unwrap();

        assert!(store
            .inbox_item("runtime_approval:run_exp:appr_exp")
            .await
            .is_err());
        assert_eq!(live_counters(&store).1, 0);
    }
}
