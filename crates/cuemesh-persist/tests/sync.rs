//! ADR 0005 storage contract. The hub is SQLite (always) or PostgreSQL (opt-in,
//! `CUEMESH_TEST_POSTGRES_DSN`); nodes are temporary SQLite files. Identifiers are
//! unique per run so the PostgreSQL contract may run against a shared database.
use cuemesh_core::{MessageRecord, SessionRecord, TaskRecord, UsageRecord};
use cuemesh_persist::{
    ConflictResolution, NewFeedEntry, NewMemory, PersistError, PostgresStore, SqliteStore, Store,
    SubscriptionConfig, SyncChange, SyncRecord, SyncResult, SyncRole,
};
use serde_json::json;
use std::path::Path;

const AT: &str = "2026-12-08T10:00:00Z";
const ORIGIN: &str = "https://hub.example";

async fn node(dir: &Path, name: &str) -> SqliteStore {
    let store = SqliteStore::open(&dir.join(format!("{name}.db"))).unwrap();
    store.migrate().await.unwrap();
    store
        .set_sync_role(SyncRole::Node, Some(ORIGIN))
        .await
        .unwrap();
    // Empty database: complete backfill so later assertions see only live capture.
    while !store.backfill_step(100).await.unwrap() {}
    store
}

async fn id(store: &dyn Store) -> String {
    store.sync_identity().await.unwrap().node_id
}

async fn pull(node: &dyn Store, hub: &dyn Store) {
    let node_id = id(node).await;
    loop {
        let after = node.sync_status().await.unwrap().pull_after;
        let page = hub.hub_changes(after, 100, &node_id).await.unwrap();
        node.node_apply_changes(&page.changes, page.next_after)
            .await
            .unwrap();
        if !page.has_more {
            return;
        }
    }
}

async fn push(node: &dyn Store, hub: &dyn Store) -> Vec<(SyncRecord, SyncResult)> {
    push_in_batches(node, hub, 100).await
}

async fn push_in_batches(
    node: &dyn Store,
    hub: &dyn Store,
    size: usize,
) -> Vec<(SyncRecord, SyncResult)> {
    let node_id = id(node).await;
    while !node.backfill_step(7).await.unwrap() {}
    let mut out = Vec::new();
    loop {
        let after = node.sync_status().await.unwrap().pushed_through;
        let batch = node.outbox_batch(after, size).await.unwrap();
        if batch.is_empty() {
            return out;
        }
        let outcome = hub.hub_apply_push(&node_id, &batch).await.unwrap();
        node.ack_outbox(outcome.acked_through, &outcome.results)
            .await
            .unwrap();
        out.extend(batch.into_iter().zip(outcome.results));
    }
}

async fn sync(node: &dyn Store, hub: &dyn Store) -> Vec<(SyncRecord, SyncResult)> {
    let results = push(node, hub).await;
    pull(node, hub).await;
    results
}

fn session(id: &str, agent: &str) -> SessionRecord {
    SessionRecord {
        id: id.into(),
        agent_id: agent.into(),
        status: "open".into(),
        created_at: AT.into(),
        updated_at: AT.into(),
        closed_at: None,
    }
}

fn message(id: &str, session: &str, content: &str) -> MessageRecord {
    MessageRecord {
        id: id.into(),
        session_id: session.into(),
        role: "user".into(),
        content: content.into(),
        context: None,
        seq: 0,
        created_at: AT.into(),
    }
}

fn usage(id: &str, session: &str, agent: &str) -> UsageRecord {
    UsageRecord {
        measurement: Default::default(),
        id: id.into(),
        session_id: Some(session.into()),
        agent_id: agent.into(),
        provider: "test".into(),
        model: "m".into(),
        source: "api".into(),
        input_tokens: 3,
        output_tokens: 4,
        input_bytes: 5,
        output_bytes: 6,
        cost_micros: 7,
        created_at: AT.into(),
    }
}

fn feed(agent: &str, key: &str, title: &str) -> NewFeedEntry {
    NewFeedEntry {
        agent_id: Some(agent.into()),
        source: "desk".into(),
        event_key: key.into(),
        kind: "note".into(),
        style: None,
        title: title.into(),
        body: String::new(),
    }
}

fn memory(key: &str, content: &str) -> NewMemory {
    NewMemory {
        source: "notes".into(),
        event_key: key.into(),
        content: content.into(),
        priority: 1,
    }
}

fn config(label: &str) -> SubscriptionConfig {
    SubscriptionConfig {
        label: Some(label.into()),
        ..Default::default()
    }
}

fn record(seq: i64, kind: &str, key: &str, payload: serde_json::Value) -> SyncRecord {
    SyncRecord {
        origin_seq: seq,
        kind: kind.into(),
        key: key.into(),
        payload,
    }
}

fn statuses(results: &[SyncResult]) -> Vec<(&str, Option<&str>)> {
    results
        .iter()
        .map(|r| (r.status.as_str(), r.code.as_deref()))
        .collect()
}

async fn open_conflicts(store: &dyn Store, key: &str) -> Vec<cuemesh_persist::SyncConflict> {
    store
        .list_conflicts(true)
        .await
        .unwrap()
        .into_iter()
        .filter(|c| c.entity_key == key)
        .collect()
}

async fn feed_keys(store: &dyn Store, agent: &str) -> Vec<String> {
    store
        .list_feed(Some(agent), None, 100)
        .await
        .unwrap()
        .items
        .into_iter()
        .map(|e| e.entry.event_key)
        .collect()
}

async fn contract(hub: &dyn Store, dir: &Path) {
    let run = format!(
        "{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let agent = format!("sync-agent-{run}");
    hub.set_sync_role(SyncRole::Hub, None).await.unwrap();
    let lineage = id(hub).await;
    let a = node(dir, "a").await;
    let b = node(dir, "b").await;
    let (a_id, b_id) = (id(&a).await, id(&b).await);
    assert_ne!(a_id, b_id);
    // Wrong-role calls never mutate.
    assert!(matches!(
        a.hub_changes(0, 10, "x").await,
        Err(PersistError::Conflict("sync_role_mismatch"))
    ));
    assert!(matches!(
        hub.outbox_batch(0, 10).await,
        Err(PersistError::Conflict("sync_role_mismatch"))
    ));

    // Hub lineage: learned once; a different lineage stops the node.
    a.bind_hub_lineage(&lineage).await.unwrap();
    a.bind_hub_lineage(&lineage).await.unwrap();
    b.bind_hub_lineage(&lineage).await.unwrap();
    assert!(matches!(
        b.bind_hub_lineage("replaced-hub").await,
        Err(PersistError::Conflict("hub_lineage_changed"))
    ));
    let status = b.sync_status().await.unwrap();
    assert_eq!(
        status.last_error_code.as_deref(),
        Some("hub_lineage_changed")
    );
    assert_eq!(status.hub_lineage.as_deref(), Some(lineage.as_str()));
    b.set_sync_success(AT).await.unwrap();
    assert_eq!(b.sync_status().await.unwrap().last_error_code, None);

    // Node-homed session, transcript, usage and a terminal run receipt.
    let s = format!("s-{run}");
    a.upsert_session(&session(&s, &agent)).await.unwrap();
    a.append_message(&message(&format!("m1-{run}"), &s, "hello"))
        .await
        .unwrap();
    a.append_usage(&usage(&format!("u-{run}"), &s, &agent))
        .await
        .unwrap();
    let run_id = format!("run-{run}");
    let task: TaskRecord = serde_json::from_value(json!({"id":run_id,"agent_id":agent,"kind":"prompt","source":"test","session_id":s,"prompt":"p","status":"queued","attempts":0,"max_attempts":1,"run_after":AT,"created_at":AT,"updated_at":AT})).unwrap();
    a.enqueue_task(&task, None).await.unwrap();
    a.cancel_task(&run_id, AT).await.unwrap();
    let f1 = format!("f1-{run}");
    let local_feed = a.append_feed(feed(&agent, &f1, "first")).await.unwrap();
    let pushed = sync(&a, hub).await;
    assert!(pushed
        .iter()
        .all(|(_, r)| matches!(r.status.as_str(), "applied" | "duplicate")));
    for kind in [
        "session.upsert",
        "session.message",
        "usage.record",
        "run.receipt",
        "feed.append",
    ] {
        assert!(
            pushed.iter().any(|(rec, _)| rec.kind == kind),
            "missing {kind}"
        );
    }
    assert_eq!(a.sync_status().await.unwrap().pending, 0);
    assert_eq!(hub.session_home(&s).await.unwrap(), Some(a_id.clone()));
    assert_eq!(hub.list_messages(&s).await.unwrap().len(), 1);
    assert!(hub
        .list_usage()
        .await
        .unwrap()
        .iter()
        .any(|u| u.id == format!("u-{run}")));
    // Receipts are visibility records only, never hub scheduler work.
    assert!(hub.get_task(&run_id).await.unwrap().is_none());
    let hub_feed = hub.list_feed(Some(&agent), None, 10).await.unwrap().items;
    let mirrored = hub_feed.iter().find(|e| e.entry.event_key == f1).unwrap();
    assert_eq!(mirrored.observed_at_ms, local_feed.observed_at_ms);
    assert_eq!(mirrored.created_at, local_feed.created_at);

    // A later reconciliation-free receipt update (same run) is a later origin_seq.
    // Foreign sessions: homed elsewhere or hub-native are rejected, not retried.
    let native = format!("hub-native-{run}");
    hub.upsert_session(&session(&native, &agent)).await.unwrap();
    assert_eq!(hub.session_home(&native).await.unwrap(), None);
    b.upsert_session(&session(&s, &agent)).await.unwrap();
    b.upsert_session(&session(&native, &agent)).await.unwrap();
    let rejected = sync(&b, hub).await;
    assert_eq!(
        statuses(&rejected.into_iter().map(|(_, r)| r).collect::<Vec<_>>()),
        vec![
            ("rejected", Some("foreign_session")),
            ("rejected", Some("foreign_session"))
        ]
    );
    let foreign = open_conflicts(&b, &s).await;
    assert_eq!(foreign.len(), 1);
    assert!(matches!(
        b.resolve_conflict(foreign[0].id, ConflictResolution::KeepServer)
            .await,
        Err(PersistError::InvalidInput(_))
    ));
    let closed = b
        .resolve_conflict(foreign[0].id, ConflictResolution::Acknowledge)
        .await
        .unwrap();
    assert_eq!(closed.resolution.as_deref(), Some("acknowledge"));
    assert!(matches!(
        b.resolve_conflict(foreign[0].id, ConflictResolution::Acknowledge)
            .await,
        Err(PersistError::Conflict(_))
    ));
    assert_eq!(hub.session_home(&s).await.unwrap(), Some(a_id.clone()));

    // Pulled rows are never re-captured; feed keeps the original observation.
    assert_eq!(b.sync_status().await.unwrap().pending, 0);
    let pulled = b.list_feed(Some(&agent), None, 10).await.unwrap().items;
    let copy = pulled.iter().find(|e| e.entry.event_key == f1).unwrap();
    assert_eq!(copy.observed_at_ms, local_feed.observed_at_ms);
    let before = b.list_conflicts(true).await.unwrap().len();
    let replay: Vec<SyncChange> = hub
        .hub_changes(0, 1000, &b_id)
        .await
        .unwrap()
        .changes
        .into_iter()
        .filter(|c| c.kind == "feed.append")
        .collect();
    let cursor = b.sync_status().await.unwrap().pull_after;
    b.node_apply_changes(&replay, cursor).await.unwrap();
    assert_eq!(b.list_conflicts(true).await.unwrap().len(), before);
    assert_eq!(b.sync_status().await.unwrap().pending, 0);

    // Idempotent re-push after a lost response: stored results, no new rows.
    a.append_message(&message(&format!("m2-{run}"), &s, "again"))
        .await
        .unwrap();
    let batch = a
        .outbox_batch(a.sync_status().await.unwrap().pushed_through, 100)
        .await
        .unwrap();
    let first = hub.hub_apply_push(&a_id, &batch).await.unwrap();
    let second = hub.hub_apply_push(&a_id, &batch).await.unwrap();
    assert_eq!(first, second);
    assert_eq!(hub.list_messages(&s).await.unwrap().len(), 2);
    a.ack_outbox(second.acked_through, &second.results)
        .await
        .unwrap();

    // Out-of-order, self-contained records from another lineage.
    let fake = format!("fake-{run}");
    let t = format!("t-{run}");
    let snapshot = session(&t, &agent);
    let m9 = format!("m9-{run}");
    let ordered = vec![
        record(
            1,
            "session.message",
            &format!("tm-{run}"),
            json!({"session": snapshot, "message": message(&format!("tm-{run}"), &t, "x")}),
        ),
        record(
            2,
            "memory.retire",
            &m9,
            json!({"agent_id": agent, "source": "notes", "event_key": m9}),
        ),
        record(
            3,
            "memory.add",
            &m9,
            json!({"agent_id": agent, "source": "notes", "event_key": m9, "content": "late", "priority": 1, "created_at": AT}),
        ),
        record(4, "session.upsert", &t, json!(snapshot)),
        record(
            5,
            "usage.record",
            &format!("tu-{run}"),
            json!(usage(&format!("tu-{run}"), &t, &agent)),
        ),
        record(
            6,
            "run.receipt",
            &format!("tr-{run}"),
            json!({"id": format!("tr-{run}"), "session_id": t, "status": "failed"}),
        ),
        record(
            7,
            "run.receipt",
            &format!("tr-{run}"),
            json!({"id": format!("tr-{run}"), "session_id": t, "status": "failed", "reconciled": true}),
        ),
        record(8, "mystery.kind", "k", json!({})),
        record(
            9,
            "session.message",
            &format!("tm-{run}"),
            json!({"session": snapshot, "message": message(&format!("tm-{run}"), &t, "different")}),
        ),
    ];
    let outcome = hub.hub_apply_push(&fake, &ordered).await.unwrap();
    assert_eq!(outcome.acked_through, 9);
    assert_eq!(
        statuses(&outcome.results),
        vec![
            ("applied", None),
            ("applied", None),
            ("duplicate", Some("retired")),
            ("duplicate", None),
            ("applied", None),
            ("applied", None),
            ("applied", None),
            ("rejected", Some("unknown_kind")),
            ("rejected", Some("content_mismatch")),
        ]
    );
    assert_eq!(hub.session_home(&t).await.unwrap(), Some(fake.clone()));
    assert!(hub.get_task(&format!("tr-{run}")).await.unwrap().is_none());
    assert_eq!(hub.hub_apply_push(&fake, &ordered).await.unwrap(), outcome);

    // Restored node lineage: a reused origin_seq with a different digest fails
    // the whole batch and leaves no partial writes.
    let g1 = format!("g1-{run}");
    let g2 = format!("g2-{run}");
    let fresh = |key: &str, title: &str| json!({"agent_id": agent, "source": "desk", "event_key": key, "kind": "note", "title": title, "body": "", "observed_at_ms": 1_700_000_000_000_i64, "created_at": AT});
    hub.hub_apply_push(&fake, &[record(20, "feed.append", &g1, fresh(&g1, "one"))])
        .await
        .unwrap();
    let restored = vec![
        record(15, "feed.append", &g2, fresh(&g2, "never")),
        record(20, "feed.append", &g1, fresh(&g1, "other")),
    ];
    assert!(matches!(
        hub.hub_apply_push(&fake, &restored).await,
        Err(PersistError::Conflict("node_lineage_mismatch"))
    ));
    let keys = feed_keys(hub, &agent).await;
    assert!(keys.contains(&g1) && !keys.contains(&g2));
    assert!(matches!(
        hub.hub_apply_push(
            &fake,
            &[
                record(30, "feed.append", &g2, fresh(&g2, "a")),
                record(30, "feed.append", &g2, fresh(&g2, "a"))
            ]
        )
        .await,
        Err(PersistError::InvalidInput(_))
    ));

    // Subscription edits race: keep_local re-sends on top of the hub revision.
    let x = format!("x-{run}");
    a.put_subscription(&x, None, config("one")).await.unwrap();
    sync(&a, hub).await;
    let h1 = hub.subscription(&x).await.unwrap().revision;
    hub.put_subscription(&x, Some(h1), config("hub-two"))
        .await
        .unwrap();
    let local = a.subscription(&x).await.unwrap().revision;
    a.put_subscription(&x, Some(local), config("node-three"))
        .await
        .unwrap();
    let raced = sync(&a, hub).await;
    assert_eq!(raced.len(), 1);
    assert_eq!(raced[0].1.status, "conflict");
    assert_eq!(raced[0].1.code.as_deref(), Some("revision_mismatch"));
    let conflicts = open_conflicts(&a, &x).await;
    assert_eq!(conflicts.len(), 1);
    assert!(matches!(
        a.resolve_conflict(conflicts[0].id, ConflictResolution::Acknowledge)
            .await,
        Err(PersistError::InvalidInput(_))
    ));
    // The node keeps its own value until the owner decides.
    assert_eq!(
        a.subscription(&x).await.unwrap().config.label.as_deref(),
        Some("node-three")
    );
    a.resolve_conflict(conflicts[0].id, ConflictResolution::KeepLocal)
        .await
        .unwrap();
    let resent = sync(&a, hub).await;
    assert_eq!(
        statuses(&resent.into_iter().map(|(_, r)| r).collect::<Vec<_>>()),
        vec![("applied", None)]
    );
    assert_eq!(
        hub.subscription(&x).await.unwrap().config.label.as_deref(),
        Some("node-three")
    );
    assert!(open_conflicts(&a, &x).await.is_empty());

    // keep_server: a pulled change with an unpushed local edit is not applied.
    sync(&b, hub).await;
    assert_eq!(
        b.subscription(&x).await.unwrap().config.label.as_deref(),
        Some("node-three")
    );
    let local = b.subscription(&x).await.unwrap().revision;
    b.put_subscription(&x, Some(local), config("b-local"))
        .await
        .unwrap();
    let h = hub.subscription(&x).await.unwrap().revision;
    hub.put_subscription(&x, Some(h), config("hub-five"))
        .await
        .unwrap();
    pull(&b, hub).await;
    assert_eq!(
        b.subscription(&x).await.unwrap().config.label.as_deref(),
        Some("b-local")
    );
    let pending = open_conflicts(&b, &x).await;
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].code, "local_pending");
    b.resolve_conflict(pending[0].id, ConflictResolution::KeepServer)
        .await
        .unwrap();
    assert_eq!(
        b.subscription(&x).await.unwrap().config.label.as_deref(),
        Some("hub-five")
    );
    let after = b.sync_status().await.unwrap().pushed_through;
    assert!(b
        .outbox_batch(after, 1000)
        .await
        .unwrap()
        .iter()
        .all(|r| r.key != x));
    assert!(sync(&b, hub).await.is_empty());
    sync(&a, hub).await;
    assert_eq!(
        a.subscription(&x).await.unwrap().config.label.as_deref(),
        Some("hub-five")
    );

    // Memory retire wins in both directions.
    a.add_memory(&agent, memory("k1", "keep")).await.unwrap();
    a.add_memory(&agent, memory("k2", "keep")).await.unwrap();
    sync(&a, hub).await;
    let hub_items = hub.hot_memories(&agent, 32).await.unwrap().items;
    let k1 = hub_items
        .iter()
        .find(|m| m.memory.event_key == "k1")
        .unwrap();
    assert!(hub.remove_memory(&agent, k1.id).await.unwrap());
    sync(&a, hub).await;
    sync(&b, hub).await;
    let on_a = a.hot_memories(&agent, 32).await.unwrap().items;
    assert!(on_a.iter().all(|m| m.memory.event_key != "k1"));
    assert!(matches!(
        a.add_memory(&agent, memory("k1", "keep")).await,
        Err(PersistError::Conflict(_))
    ));
    let on_b = b.hot_memories(&agent, 32).await.unwrap().items;
    let k2 = on_b.iter().find(|m| m.memory.event_key == "k2").unwrap();
    assert!(b.remove_memory(&agent, k2.id).await.unwrap());
    sync(&b, hub).await;
    sync(&a, hub).await;
    for store in [hub, &a as &dyn Store, &b] {
        assert!(store
            .hot_memories(&agent, 32)
            .await
            .unwrap()
            .items
            .is_empty());
    }

    // Backfill of pre-existing data overlaps live capture idempotently.
    let c = SqliteStore::open(&dir.join("c.db")).unwrap();
    c.migrate().await.unwrap();
    let cs = format!("cs-{run}");
    c.upsert_session(&session(&cs, &agent)).await.unwrap();
    c.append_message(&message(&format!("cm-{run}"), &cs, "before"))
        .await
        .unwrap();
    let c1 = format!("c1-{run}");
    c.append_feed(feed(&agent, &c1, "old")).await.unwrap();
    c.add_memory(&agent, memory("c-mem", "old")).await.unwrap();
    assert!(c.backfill_step(5).await.unwrap()); // role off: nothing to do
    c.set_sync_role(SyncRole::Node, Some(ORIGIN)).await.unwrap();
    assert!(!c.backfill_step(1).await.unwrap());
    let c2 = format!("c2-{run}");
    c.append_feed(feed(&agent, &c2, "live")).await.unwrap();
    let backfilled = sync(&c, hub).await;
    assert!(c.sync_status().await.unwrap().backfill_done);
    assert!(backfilled
        .iter()
        .all(|(_, r)| matches!(r.status.as_str(), "applied" | "duplicate")));
    assert!(backfilled
        .iter()
        .any(|(rec, r)| rec.key.contains(&c2) && r.status == "duplicate"));
    assert_eq!(hub.session_home(&cs).await.unwrap(), Some(id(&c).await));
    let keys = feed_keys(hub, &agent).await;
    assert!(keys.contains(&c1) && keys.contains(&c2));
    assert_eq!(c.sync_status().await.unwrap().pending, 0);

    let status = hub.sync_status().await.unwrap();
    assert_eq!(status.role, SyncRole::Hub);
    let x_rev = hub.subscription(&x).await.unwrap().revision;
    hub.remove_subscription(&x, x_rev).await.unwrap();
}

/// Concurrent edits that leave both sides with the same value converge without
/// a conflict. Different values and delete-versus-update still conflict.
async fn identical_outcomes(hub: &dyn Store, dir: &Path) {
    let run = format!(
        "{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    hub.set_sync_role(SyncRole::Hub, None).await.unwrap();
    let n = node(dir, "identical").await;
    let label = |store_label: Option<String>| store_label.unwrap_or_default();
    async fn edit(store: &dyn Store, id: &str, value: &str) {
        let revision = store.subscription(id).await.unwrap().revision;
        store
            .put_subscription(id, Some(revision), config(value))
            .await
            .unwrap();
    }
    async fn remove(store: &dyn Store, id: &str) {
        let revision = store.subscription(id).await.unwrap().revision;
        store.remove_subscription(id, revision).await.unwrap();
    }

    // The same edit on both sides while disconnected: the push is a duplicate.
    let same = format!("same-{run}");
    n.put_subscription(&same, None, config("one"))
        .await
        .unwrap();
    sync(&n, hub).await;
    edit(hub, &same, "two").await;
    edit(&n, &same, "two").await;
    let merged = sync(&n, hub).await;
    assert_eq!(
        statuses(&merged.iter().map(|(_, r)| r.clone()).collect::<Vec<_>>()),
        vec![("duplicate", None)]
    );
    let shared = hub.subscription(&same).await.unwrap().revision;
    assert_eq!(merged[0].1.hub_revision, Some(shared));
    assert!(open_conflicts(&n, &same).await.is_empty());
    // Later edits build on the shared hub revision.
    edit(&n, &same, "three").await;
    let next = sync(&n, hub).await;
    assert_eq!(
        statuses(&next.iter().map(|(_, r)| r.clone()).collect::<Vec<_>>()),
        vec![("applied", None)]
    );
    assert_eq!(
        label(hub.subscription(&same).await.unwrap().config.label),
        "three"
    );

    // A pulled value equal to an unpushed local edit is not a conflict.
    let pulled = format!("pulled-{run}");
    n.put_subscription(&pulled, None, config("one"))
        .await
        .unwrap();
    sync(&n, hub).await;
    edit(hub, &pulled, "two").await;
    edit(&n, &pulled, "two").await;
    pull(&n, hub).await;
    assert!(open_conflicts(&n, &pulled).await.is_empty());
    let settled = push(&n, hub).await;
    assert_eq!(
        statuses(&settled.iter().map(|(_, r)| r.clone()).collect::<Vec<_>>()),
        vec![("duplicate", None)]
    );
    assert!(open_conflicts(&n, &pulled).await.is_empty());
    assert_eq!(n.sync_status().await.unwrap().pending, 0);

    // Deleted on both sides: the push is a duplicate.
    let gone = format!("gone-{run}");
    n.put_subscription(&gone, None, config("one"))
        .await
        .unwrap();
    sync(&n, hub).await;
    remove(hub, &gone).await;
    remove(&n, &gone).await;
    let deleted = sync(&n, hub).await;
    assert_eq!(
        statuses(&deleted.iter().map(|(_, r)| r.clone()).collect::<Vec<_>>()),
        vec![("duplicate", None)]
    );
    assert!(open_conflicts(&n, &gone).await.is_empty());
    assert!(hub.subscription(&gone).await.is_err());
    assert!(n.subscription(&gone).await.is_err());

    // Different values on the same subscription still conflict, and each side
    // keeps its own value until the owner decides.
    let differ = format!("differ-{run}");
    n.put_subscription(&differ, None, config("one"))
        .await
        .unwrap();
    sync(&n, hub).await;
    edit(hub, &differ, "hub").await;
    edit(&n, &differ, "node").await;
    let raced = sync(&n, hub).await;
    assert_eq!(
        statuses(&raced.iter().map(|(_, r)| r.clone()).collect::<Vec<_>>()),
        vec![("conflict", Some("revision_mismatch"))]
    );
    assert_eq!(open_conflicts(&n, &differ).await.len(), 1);
    assert_eq!(
        label(n.subscription(&differ).await.unwrap().config.label),
        "node"
    );
    assert_eq!(
        label(hub.subscription(&differ).await.unwrap().config.label),
        "hub"
    );

    // Delete on one side and update on the other still conflict.
    let mixed = format!("mixed-{run}");
    n.put_subscription(&mixed, None, config("one"))
        .await
        .unwrap();
    sync(&n, hub).await;
    remove(hub, &mixed).await;
    edit(&n, &mixed, "node").await;
    let raced = sync(&n, hub).await;
    assert_eq!(
        statuses(&raced.iter().map(|(_, r)| r.clone()).collect::<Vec<_>>()),
        vec![("conflict", Some("revision_mismatch"))]
    );
    assert_eq!(open_conflicts(&n, &mixed).await.len(), 1);
    assert_eq!(
        label(n.subscription(&mixed).await.unwrap().config.label),
        "node"
    );
    assert!(hub.subscription(&mixed).await.is_err());

    // A later edit queued on the same old base still conflicts once the first
    // edit settles as a duplicate, even when it reaches the hub in a later batch.
    let queued = format!("queued-{run}");
    n.put_subscription(&queued, None, config("one"))
        .await
        .unwrap();
    sync(&n, hub).await;
    edit(hub, &queued, "two").await;
    edit(&n, &queued, "two").await;
    edit(&n, &queued, "three").await;
    let split = push_in_batches(&n, hub, 1).await;
    assert_eq!(
        statuses(&split.iter().map(|(_, r)| r.clone()).collect::<Vec<_>>()),
        vec![("duplicate", None), ("conflict", Some("revision_mismatch"))]
    );
    pull(&n, hub).await;
    assert_eq!(open_conflicts(&n, &queued).await.len(), 1);
    assert_eq!(
        label(n.subscription(&queued).await.unwrap().config.label),
        "three"
    );
    assert_eq!(
        label(hub.subscription(&queued).await.unwrap().config.label),
        "two"
    );
}

#[tokio::test]
async fn the_widest_legal_feed_key_still_fits_the_hub_bound() {
    // A review flagged that a 256-byte event key could expand past the hub's
    // 1,024-byte record key bound. It cannot: serde_json writes UTF-8 as-is
    // instead of \u-escaping it, so the widest legal agent, source and event key
    // together stay well inside the bound. Pin that headroom, because raising any
    // field limit silently starts queueing records the hub will reject forever.
    let dir = tempfile::tempdir().unwrap();
    let node = node(dir.path(), "keys").await;
    let widest = |bytes: usize| "键".repeat(bytes / 3);
    node.append_feed(NewFeedEntry {
        agent_id: Some(widest(255)),
        source: widest(126),
        event_key: widest(255),
        kind: "note".into(),
        style: None,
        title: "Widest legal key".into(),
        body: String::new(),
    })
    .await
    .unwrap();
    let records = node.outbox_batch(0, 10).await.unwrap();
    assert_eq!(records.len(), 1);
    assert!(
        records[0].key.len() <= 1024,
        "natural key grew to {} bytes",
        records[0].key.len()
    );
}

#[tokio::test]
async fn sqlite_sync_contract() {
    let dir = tempfile::tempdir().unwrap();
    let hub = SqliteStore::open(&dir.path().join("hub.db")).unwrap();
    hub.migrate().await.unwrap();
    contract(&hub, dir.path()).await;
    identical_outcomes(&hub, dir.path()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires a disposable PostgreSQL database"]
async fn postgres_sync_contract() {
    let dsn = std::env::var("CUEMESH_TEST_POSTGRES_DSN").expect("set a disposable test database");
    let hub = PostgresStore::open_with_pool_size(&dsn, 2).await.unwrap();
    hub.migrate().await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    contract(&hub, dir.path()).await;
    identical_outcomes(&hub, dir.path()).await;
}
