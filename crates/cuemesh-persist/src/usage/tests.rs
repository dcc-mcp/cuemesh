use super::*;
use crate::{SqliteStore, Store};

fn sample(i: usize) -> UsageRecord {
    UsageRecord {
        id: format!("u_{i:04}"),
        session_id: None,
        agent_id: "agent".into(),
        provider: "test".into(),
        model: format!("m{}", i % 3),
        source: "prompt".into(),
        input_tokens: 2,
        output_tokens: 3,
        input_bytes: 8,
        output_bytes: 9,
        cost_micros: 1,
        created_at: if i % 2 == 0 {
            "2026-01-02T11:15:00.100+08:00"
        } else {
            "2026-01-02T03:15:00.1Z"
        }
        .into(),
        measurement: Measurement {
            tokens: "estimated",
            cost_known: true,
        },
    }
}

#[tokio::test]
async fn migration_keysets_and_totals_preserve_offset_and_tie_order() {
    let store = SqliteStore::open_memory().unwrap();
    store.migrate().await.unwrap();
    {
        let db = store.connection().unwrap();
        db.execute_batch("PRAGMA user_version=0; DROP TABLE usage_details")
            .unwrap();
        let tx = db.begin(true).unwrap();
        for i in 0..513 {
            insert_counters(&tx, &sample(i)).unwrap();
        }
        tx.commit().unwrap();
    }
    store.migrate().await.unwrap();
    store.migrate().await.unwrap();
    let mut f = UsageFilter {
        from: Some("2026-01-02T03:15:00.1Z".into()),
        until: Some("2026-01-02T03:15:00.100000001Z".into()),
        group_by: Some(UsageGroup::Model),
        bucket: Some(UsageBucket::Hour),
        limit: 2000,
        ..Default::default()
    };
    let page = store.usage_page(f.clone()).await.unwrap();
    let totals = page.summary.unwrap();
    assert_eq!(
        (totals.requests, totals.total_tokens, totals.total_bytes),
        (513, 2565, 8721)
    );
    assert_eq!(page.groups["2026-01-02T03|m1"].requests, 171);
    assert_eq!(page.records.len(), 500);
    assert_eq!(page.records[0].record.id, "u_0512");
    assert_eq!(page.records[0].details.origin, "legacy");
    f.before = page.next;
    f.skip_summary = true;
    let tail = store.usage_page(f.clone()).await.unwrap();
    assert_eq!(tail.records.len(), 13);
    assert_eq!(tail.records[0].record.id, "u_0012");
    assert!(tail.next.is_none() && tail.summary.is_none());
    f.before = None;
    f.from = None;
    f.until = Some("2026-01-02T03:15:00.1Z".into());
    assert!(store.usage_page(f).await.unwrap().records.is_empty());
}

#[tokio::test]
async fn attribution_and_group_cursor_are_independent_of_records() {
    let store = SqliteStore::open_memory().unwrap();
    store.migrate().await.unwrap();
    for i in 0..6 {
        store.append_usage(&sample(i)).await.unwrap();
    }
    let mut f = UsageFilter {
        group_by: Some(UsageGroup::Model),
        limit: 2,
        token_basis: Some("estimated".into()),
        ..Default::default()
    };
    let first = store.usage_page(f.clone()).await.unwrap();
    assert_eq!(first.groups.len(), 2);
    assert_eq!(first.groups["m1"].requests, 2);
    f.after_group = first.next_group;
    let second = store.usage_page(f.clone()).await.unwrap();
    assert_eq!(second.groups.len(), 1);
    assert_eq!(second.groups["m2"].cost_micros, 2);
    assert!(second.next_group.is_none());
    assert_eq!(first.records[0].record.id, second.records[0].record.id);
    assert_eq!(second.summary.unwrap().requests, 6);
    f.agent_id = Some("agent' OR 1=1 --".into());
    assert!(store.usage_page(f).await.unwrap().records.is_empty());
}

#[tokio::test]
async fn external_key_survives_restart_and_serializes_concurrent_writers() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("usage.db");
    let mut tasks = vec![];
    let entry = UsageEntry {
        record: sample(0),
        details: UsageDetails {
            origin: "external".into(),
            token_basis: "reported".into(),
            outcome: "unknown".into(),
            cost_known: true,
            ..Default::default()
        },
    };
    for _ in 0..8 {
        let store = SqliteStore::open(&path).unwrap();
        store.migrate().await.unwrap();
        let e = entry.clone();
        tasks.push(tokio::task::spawn_blocking(move || {
            futures_executor::block_on(store.record_usage(e)).unwrap().1
        }));
    }
    let mut created = 0;
    for task in tasks {
        created += usize::from(task.await.unwrap());
    }
    assert_eq!(created, 1);
    let reopened = SqliteStore::open(&path).unwrap();
    reopened.migrate().await.unwrap();
    let mut replay = entry.clone();
    replay.record.created_at = crate::now();
    let (stored, created) = reopened.record_usage(replay).await.unwrap();
    assert!(!created);
    assert_eq!(stored.created_at, entry.record.created_at);
    let mut conflict = entry;
    conflict.record.cost_micros += 1;
    assert!(matches!(
        reopened.record_usage(conflict).await,
        Err(PersistError::Conflict(_))
    ));
    assert_eq!(reopened.list_usage().await.unwrap().len(), 1);
}
