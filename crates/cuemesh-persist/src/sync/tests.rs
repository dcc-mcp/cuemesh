use super::*;
use crate::{NewMemory, SqliteStore, Store};

async fn store(role: SyncRole) -> SqliteStore {
    let store = SqliteStore::open_memory().unwrap();
    store.migrate().await.unwrap();
    let origin = (role == SyncRole::Node).then_some("https://hub.example");
    store.set_sync_role(role, origin).await.unwrap();
    store
}

fn logged(store: &SqliteStore) -> i64 {
    store
        .connection()
        .unwrap()
        .query_row("SELECT COUNT(*) FROM sync_log", params![], |r| r.get(0))
        .unwrap()
}

fn session(id: &str) -> SessionRecord {
    SessionRecord {
        id: id.into(),
        agent_id: "agent".into(),
        status: "open".into(),
        created_at: "2026-01-01T00:00:00Z".into(),
        updated_at: "2026-01-01T00:00:00Z".into(),
        closed_at: None,
    }
}

fn entry(key: &str) -> NewFeedEntry {
    NewFeedEntry {
        agent_id: Some("agent".into()),
        source: "desk".into(),
        event_key: key.into(),
        kind: "note".into(),
        style: None,
        title: "title".into(),
        body: String::new(),
    }
}

#[tokio::test]
async fn role_off_captures_nothing_and_backfill_is_noop() {
    let store = store(SyncRole::Off).await;
    store.upsert_session(&session("s")).await.unwrap();
    store.append_feed(entry("e")).await.unwrap();
    store
        .add_memory(
            "agent",
            NewMemory {
                source: "n".into(),
                event_key: "k".into(),
                content: "c".into(),
                priority: 0,
            },
        )
        .await
        .unwrap();
    store
        .put_subscription("sub", None, SubscriptionConfig::default())
        .await
        .unwrap();
    assert_eq!(logged(&store), 0);
    assert!(store.backfill_step(10).await.unwrap());
    let status = store.sync_status().await.unwrap();
    assert_eq!((status.role, status.pending), (SyncRole::Off, 0));
    // The identity survives role changes; only the role and cursors move.
    let before = store.sync_identity().await.unwrap().node_id;
    store.set_sync_role(SyncRole::Hub, None).await.unwrap();
    assert_eq!(store.sync_identity().await.unwrap().node_id, before);
    assert_eq!(before.len(), 36);
}

#[tokio::test]
async fn capture_commits_or_rolls_back_with_the_business_write() {
    let store = store(SyncRole::Node).await;
    {
        let db = store.connection().unwrap();
        let tx = db.begin(true).unwrap();
        tx.execute(
            "INSERT INTO sessions(id, agent_id, status, created_at, updated_at) VALUES ('gone','agent','open','t','t')",
            params![],
        )
        .unwrap();
        capture_session(&tx, "gone").unwrap();
        assert_eq!(
            tx.query_row("SELECT COUNT(*) FROM sync_log", params![], |r| r
                .get::<i64>(0))
                .unwrap(),
            1
        );
        // Dropped without commit.
    }
    assert_eq!(logged(&store), 0);
    assert!(store.get_session("gone").await.unwrap().is_none());
    store.upsert_session(&session("kept")).await.unwrap();
    assert_eq!(logged(&store), 1);
    // A rejected business write (duplicate feed key, other content) logs nothing.
    store.append_feed(entry("e")).await.unwrap();
    let mut other = entry("e");
    other.title = "changed".into();
    assert!(store.append_feed(other).await.is_err());
    assert!(store.append_feed(entry("e")).await.is_ok());
    assert_eq!(logged(&store), 2);
}

#[tokio::test]
async fn hub_captures_only_pullable_kinds() {
    let store = store(SyncRole::Hub).await;
    store.upsert_session(&session("s")).await.unwrap();
    assert_eq!(logged(&store), 0);
    store.append_feed(entry("e")).await.unwrap();
    assert_eq!(logged(&store), 1);
    let page = store.hub_changes(0, 10, "someone").await.unwrap();
    assert_eq!(page.changes.len(), 1);
    assert_eq!(page.changes[0].kind, "feed.append");
    assert_eq!(
        page.changes[0].payload["observed_at_ms"].as_i64().is_some(),
        true
    );
    // Records that originated from the requesting node are skipped, cursor still moves.
    let push = store
        .hub_apply_push(
            "node-1",
            &[SyncRecord {
                origin_seq: 1,
                kind: "feed.append".into(),
                key: "k".into(),
                payload: json!({"agent_id":"agent","source":"desk","event_key":"f","kind":"note","title":"t","body":"","observed_at_ms":5,"created_at":"x"}),
            }],
        )
        .await
        .unwrap();
    assert_eq!(push.results[0].status, APPLIED);
    let own = store
        .hub_changes(page.next_after, 10, "node-1")
        .await
        .unwrap();
    assert!(own.changes.is_empty());
    assert!(own.next_after > page.next_after);
    let other = store
        .hub_changes(page.next_after, 10, "node-2")
        .await
        .unwrap();
    assert_eq!(other.changes.len(), 1);
}

#[tokio::test]
async fn second_subscription_edit_waits_for_the_first_hub_revision() {
    let store = store(SyncRole::Node).await;
    let first = store
        .put_subscription("sub", None, SubscriptionConfig::default())
        .await
        .unwrap();
    let config = SubscriptionConfig {
        label: Some("two".into()),
        ..Default::default()
    };
    store
        .put_subscription("sub", Some(first.revision), config)
        .await
        .unwrap();
    let batch = store.outbox_batch(0, 100).await.unwrap();
    assert_eq!(batch.len(), 1);
    assert_eq!(batch[0].payload["base_revision"], Value::Null);
    let ack = SyncResult {
        hub_revision: Some(41),
        ..result(batch[0].origin_seq, APPLIED, None)
    };
    store.ack_outbox(batch[0].origin_seq, &[ack]).await.unwrap();
    let next = store
        .outbox_batch(store.sync_status().await.unwrap().pushed_through, 100)
        .await
        .unwrap();
    assert_eq!(next.len(), 1);
    assert_eq!(next[0].payload["base_revision"], json!(41));
}

#[tokio::test]
async fn invalid_pulled_change_becomes_a_conflict_and_advances() {
    let store = store(SyncRole::Node).await;
    let changes = [
        SyncChange {
            seq: 3,
            kind: "feed.append".into(),
            key: "k".into(),
            payload: json!({"nonsense": true}),
        },
        SyncChange {
            seq: 4,
            kind: "unknown.kind".into(),
            key: "k".into(),
            payload: json!({}),
        },
    ];
    store.node_apply_changes(&changes, 4).await.unwrap();
    let status = store.sync_status().await.unwrap();
    assert_eq!(
        (status.pull_after, status.open_conflicts, status.pending),
        (4, 2, 0)
    );
    let open = store.list_conflicts(true).await.unwrap();
    assert!(open.iter().all(|c| c.code == "invalid_change"));
    store
        .resolve_conflict(open[0].id, ConflictResolution::Acknowledge)
        .await
        .unwrap();
    assert_eq!(store.sync_status().await.unwrap().open_conflicts, 1);
    // The cursor never moves backwards.
    store.node_apply_changes(&[], 2).await.unwrap();
    assert_eq!(store.sync_status().await.unwrap().pull_after, 4);
}

#[test]
fn digest_is_stable_and_content_sensitive() {
    assert_eq!(digest("a", "b", "c"), digest("a", "b", "c"));
    assert_ne!(digest("a", "b", "c"), digest("a", "bc", ""));
    assert_eq!(digest("a", "b", "c").len(), 32);
}
