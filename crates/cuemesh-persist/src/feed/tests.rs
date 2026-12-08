use super::*;
use crate::{PostgresStore, SqliteStore, Store};

fn entry(scope: Option<&str>, key: &str) -> NewFeedEntry {
    NewFeedEntry {
        agent_id: scope.map(str::to_owned),
        source: "studio".into(),
        event_key: key.into(),
        kind: "note".into(),
        style: None,
        title: "Daily note".into(),
        body: "Approved for feed".into(),
    }
}
#[tokio::test]
async fn editorial_style_is_optional_but_part_of_the_immutable_observation() {
    let store = SqliteStore::open_memory().unwrap();
    store.migrate().await.unwrap();
    let raw =
        serde_json::json!({"source":"desk","event_key":"old","kind":"release","title":"Version 3"});
    let legacy: NewFeedEntry = serde_json::from_value(raw).unwrap();
    let observed = store.append_feed(legacy.clone()).await.unwrap();
    assert!(observed.observed_at_ms > 0);
    assert!(serde_json::to_value(&observed)
        .unwrap()
        .get("style")
        .is_none());
    let brief = NewFeedEntry {
        style: Some("brief".into()),
        ..legacy
    };
    assert!(matches!(
        store.append_feed(brief.clone()).await,
        Err(PersistError::Conflict(_))
    ));
    let styled = NewFeedEntry {
        event_key: "new".into(),
        ..brief
    };
    let first = store.append_feed(styled.clone()).await.unwrap();
    assert_eq!(serde_json::to_value(&first).unwrap()["style"], "brief");
    assert_eq!(store.append_feed(styled.clone()).await.unwrap(), first);
    for invalid in ["", "Story", "blog/post", "brief summary", "<script>"] {
        assert!(matches!(
            store
                .append_feed(NewFeedEntry {
                    style: Some(invalid.into()),
                    ..styled.clone()
                })
                .await,
            Err(PersistError::InvalidInput(_))
        ));
    }
}

fn memory(key: &str, priority: i32) -> NewMemory {
    NewMemory {
        source: "operator".into(),
        event_key: key.into(),
        content: format!("Remember {key}"),
        priority,
    }
}

/// Shared backend contract. A fresh database is required because the operator
/// view deliberately includes every agent and entries without an agent.
async fn verify_contract(store: &dyn Store, peer: &dyn Store) {
    let a = "feed-contract-a";
    let b = "feed-contract-b";
    // Reconnect/peer uses a distinct database connection, not an in-process cache.
    let first = store.append_feed(entry(Some(a), "shared")).await.unwrap();
    let replay = peer.append_feed(entry(Some(a), "shared")).await.unwrap();
    assert_eq!(replay, first);
    let changed = NewFeedEntry {
        body: "different".into(),
        ..replay.entry.clone()
    };
    assert!(matches!(
        peer.append_feed(changed).await,
        Err(PersistError::Conflict(_))
    ));
    let middle = peer.append_feed(entry(Some(b), "shared")).await.unwrap();
    let third = store.append_feed(entry(None, "shared")).await.unwrap();
    let page = peer.list_feed(None, None, 2).await.unwrap();
    assert_eq!(page.items, [third, middle.clone()]);
    assert_eq!(page.next_before, Some(middle.seq));
    // Newer insert while paging does not duplicate or displace older entries.
    store.append_feed(entry(Some(b), "later")).await.unwrap();
    let last = peer.list_feed(None, page.next_before, 2).await.unwrap();
    assert_eq!(last.items.as_slice(), std::slice::from_ref(&first));
    assert_eq!(last.next_before, None);
    assert_eq!(
        peer.list_feed(Some(a), None, 10).await.unwrap().items,
        [first]
    );
    assert!(matches!(
        store.list_feed(None, None, 101).await,
        Err(PersistError::InvalidInput(_))
    ));
    assert!(matches!(
        store.list_feed(None, Some(0), 1).await,
        Err(PersistError::InvalidInput(_))
    ));
    assert!(matches!(
        store
            .append_feed(NewFeedEntry {
                source: RUN_SOURCE.into(),
                ..entry(None, "nope")
            })
            .await,
        Err(PersistError::InvalidInput(_))
    ));
    assert!(matches!(
        store.append_feed(entry(Some(""), "invalid")).await,
        Err(PersistError::InvalidInput(_))
    ));

    assert_eq!(store.memory_revision(a).await.unwrap(), 0);
    let low = store.add_memory(a, memory("low", -2)).await.unwrap();
    let high = store.add_memory(a, memory("high", 7)).await.unwrap();
    let recent = store.add_memory(a, memory("new", 7)).await.unwrap();
    let separate = store.add_memory(b, memory("high", 8)).await.unwrap();
    let hot = peer.hot_memories(a, 2).await.unwrap();
    assert_eq!(hot.revision, 3);
    assert_eq!(hot.items, [recent.clone(), high.clone()]);
    assert_eq!(peer.add_memory(a, memory("high", 7)).await.unwrap(), high);
    assert!(matches!(
        peer.add_memory(a, memory("high", 8)).await,
        Err(PersistError::Conflict(_))
    ));
    assert_eq!(peer.memory_revision(a).await.unwrap(), 3);
    assert!(!peer.remove_memory(b, high.id).await.unwrap());
    assert!(peer.remove_memory(a, high.id).await.unwrap());
    assert!(!peer.remove_memory(a, high.id).await.unwrap());
    assert!(matches!(
        peer.add_memory(a, memory("high", 7)).await,
        Err(PersistError::Conflict(_))
    ));
    let current = store.hot_memories(a, 32).await.unwrap();
    assert_eq!(current.revision, 4);
    assert_eq!(current.items, [recent, low]);
    assert_eq!(
        store.hot_memories(b, 1).await.unwrap(),
        MemoryPage {
            revision: 1,
            items: vec![separate]
        }
    );
    assert!(matches!(
        store.hot_memories(b, 33).await,
        Err(PersistError::InvalidInput(_))
    ));
    assert!(matches!(
        store
            .add_memory(
                a,
                NewMemory {
                    content: "x".repeat(4097),
                    ..memory("large", 0)
                }
            )
            .await,
        Err(PersistError::InvalidInput(_))
    ));
}

#[tokio::test]
async fn sqlite_feed_memory_contract_and_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("feed.sqlite3");
    {
        let store = SqliteStore::open(&path).unwrap();
        store.migrate().await.unwrap();
        verify_contract(&store, &SqliteStore::open(&path).unwrap()).await;
    }
    let reopened = SqliteStore::open(&path).unwrap();
    reopened.migrate().await.unwrap();
    assert_eq!(
        reopened.memory_revision("feed-contract-a").await.unwrap(),
        4
    );
    assert_eq!(
        reopened
            .list_feed(None, None, 100)
            .await
            .unwrap()
            .items
            .len(),
        4
    );
    assert!(matches!(
        reopened
            .add_memory("feed-contract-a", memory("high", 7))
            .await,
        Err(PersistError::Conflict(_))
    ));
    let content = reopened.connection().unwrap().query_row("SELECT content FROM agent_memories WHERE agent_id=?1 AND source='operator' AND event_key='high'", ["feed-contract-a"], |r| r.get::<Option<String>>(0)).unwrap();
    assert!(
        content.is_none(),
        "the retirement record must not keep the payload"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires a fresh disposable PostgreSQL database"]
async fn postgres_feed_memory_contract() {
    let dsn = std::env::var("CUEMESH_TEST_POSTGRES_DSN").unwrap();
    let store = PostgresStore::open_with_pool_size(&dsn, 2).await.unwrap();
    let peer = PostgresStore::open_with_pool_size(&dsn, 2).await.unwrap();
    store.migrate().await.unwrap();
    peer.migrate().await.unwrap();
    verify_contract(&store, &peer).await;
}

#[tokio::test]
async fn terminal_task_projects_only_status_and_ids() {
    let store = SqliteStore::open_memory().unwrap();
    store.migrate().await.unwrap();
    let at = "2026-01-01T00:00:00Z";
    let task:TaskRecord = serde_json::from_value(serde_json::json!({
        "id":"run_abc", "agent_id":"test-agent", "source":"secret-source", "kind":"prompt", "prompt":"secret-prompt", "last_error":"secret-error", "context":{"key":"secret-context"},
        "status":"queued", "attempts":0, "max_attempts":1, "run_after":at,"created_at":at,"updated_at":at
    })).unwrap();
    store.enqueue_task(&task, None).await.unwrap();
    assert!(store
        .list_feed(None, None, 2)
        .await
        .unwrap()
        .items
        .is_empty());
    store.cancel_task(&task.id, at).await.unwrap();
    store.cancel_task(&task.id, at).await.unwrap();
    let page = store.list_feed(Some("test-agent"), None, 2).await.unwrap();
    assert_eq!(page.items.len(), 1);
    let row = &page.items[0];
    assert_eq!(row.entry.kind, "run.cancelled");
    assert_eq!(row.entry.source, RUN_SOURCE);
    assert_eq!(row.entry.event_key, "run_abc:0:cancelled");
    assert!(row.entry.body.is_empty());
    assert!(!serde_json::to_string(row).unwrap().contains("secret"));
    assert_eq!(store.memory_revision("test-agent").await.unwrap(), 0);
}
