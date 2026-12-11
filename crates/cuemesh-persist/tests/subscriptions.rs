//! Shared store contract. PostgreSQL is opt-in against a disposable database;
//! SQLite additionally exercises a real file upgrade from the original feed.
use cuemesh_persist::{
    NewFeedEntry, PersistError, PostgresStore, SqliteStore, Store, SubscriptionConfig,
    SubscriptionFilter, SubscriptionView,
};
use std::sync::Arc;

fn event(i: usize, agent: &str, source: &str, kind: &str, style: Option<&str>) -> NewFeedEntry {
    NewFeedEntry {
        agent_id: Some(agent.into()),
        source: source.into(),
        event_key: format!("sub-fixture-{i}"),
        kind: kind.into(),
        style: style.map(str::to_owned),
        title: format!("sample {i}"),
        body: String::new(),
    }
}
fn config() -> SubscriptionConfig {
    SubscriptionConfig {
        filter: SubscriptionFilter {
            sources: vec!["wire-a".into(), "wire-b".into()],
            kinds: vec!["released".into()],
            styles: vec!["brief".into(), "alert".into()],
            agent_id: Some("subscription-tests".into()),
            ..Default::default()
        },
        label: Some("Editorial brief".into()),
        view: SubscriptionView::Digest,
        ..Default::default()
    }
}
async fn contract(a: Arc<dyn Store>, b: Arc<dyn Store>) {
    let id = "news-contract";
    let sub = a.put_subscription(id, None, config()).await.unwrap();
    let rev = sub.revision;
    assert_eq!(b.subscription(id).await.unwrap(), sub);
    assert!(a.subscriptions().await.unwrap().contains(&sub));
    assert!(matches!(
        a.put_subscription(id, None, config()).await,
        Err(PersistError::Conflict(_))
    ));
    let mut seqs = Vec::new();
    for (i, (agent, source, kind, style)) in [
        ("subscription-tests", "wire-a", "released", Some("alert")), // first
        ("subscription-tests", "unrelated", "released", Some("alert")),
        ("another-agent", "wire-b", "released", Some("brief")),
        ("subscription-tests", "wire-b", "released", None),
        ("subscription-tests", "wire-b", "draft", Some("brief")),
        ("subscription-tests", "wire-b", "released", Some("story")),
        ("subscription-tests", "wire-b", "released", Some("brief")), // second
        ("subscription-tests", "wire-a", "released", Some("brief")), // third
    ]
    .into_iter()
    .enumerate()
    {
        seqs.push(
            a.append_feed(event(i, agent, source, kind, style))
                .await
                .unwrap()
                .seq,
        );
    }
    let history = b.subscription_history(id, rev, None, 2).await.unwrap();
    assert_eq!(
        history.items.iter().map(|i| i.seq).collect::<Vec<_>>(),
        [seqs[7], seqs[6]]
    );
    assert_eq!(history.cursor, Some(seqs[6]));
    assert!(history.has_more);
    assert!(history.high_water >= seqs[7]);
    let old = a
        .subscription_history(id, rev, history.cursor, 2)
        .await
        .unwrap();
    assert_eq!(old.items[0].seq, seqs[0]);
    assert!(!old.has_more);
    assert_eq!(old.cursor, Some(seqs[0]));
    let bot = "subscriber";
    let page = b.subscription_events(id, rev, bot, None, 1).await.unwrap();
    assert_eq!(page.cursor, Some(seqs[0]));
    assert!(page.has_more);
    assert_eq!(page.high_water, seqs[0]);
    // Reading is NOT acknowledging. A fresh replica resumes the same first item
    // on a dropped response / failed external delivery, not the next page.
    assert_eq!(
        a.subscription_checkpoint(id, rev, bot).await.unwrap().seq,
        0
    );
    assert_eq!(
        a.subscription_events(id, rev, bot, None, 1).await.unwrap(),
        page
    );
    assert!(matches!(
        a.subscription_events(id, rev, bot, Some(seqs[7]), 1).await,
        Err(PersistError::Conflict(_))
    ));
    assert!(matches!(
        a.ack_subscription(id, rev, bot, seqs[7]).await,
        Err(PersistError::Conflict(_))
    ));
    let second = b
        .subscription_events(id, rev, bot, page.cursor, 2)
        .await
        .unwrap();
    assert_eq!(
        second.items.iter().map(|i| i.seq).collect::<Vec<_>>(),
        [seqs[6], seqs[7]]
    );
    assert!(!second.has_more);
    // A previous Last-Event-ID can be retried, even though a different replica
    // already offered the newer page. It neither regresses offered nor skips it.
    let retry = a
        .subscription_events(id, rev, bot, page.cursor, 1)
        .await
        .unwrap();
    assert_eq!(retry.items[0].seq, seqs[6]);
    assert_eq!(retry.high_water, seqs[7]);
    assert!(retry.has_more);
    assert!(matches!(
        a.bootstrap_subscription(id, rev, bot, 1).await,
        Err(PersistError::Conflict(_))
    ));
    assert!(matches!(
        a.ack_subscription(id, rev, bot, seqs[1]).await,
        Err(PersistError::Conflict(_))
    ));
    // Concurrent writers may finish in either order but can never regress ACK.
    let first = a.clone();
    let later = b.clone();
    let older = seqs[0];
    let newest = seqs[7];
    let l = tokio::spawn(async move { first.ack_subscription(id, rev, bot, older).await });
    let r = tokio::spawn(async move { later.ack_subscription(id, rev, bot, newest).await });
    l.await.unwrap().unwrap();
    r.await.unwrap().unwrap();
    assert_eq!(
        b.subscription_checkpoint(id, rev, bot).await.unwrap().seq,
        newest
    );
    let unrelated = a
        .append_feed(event(
            31,
            "subscription-tests",
            "unrelated",
            "released",
            Some("brief"),
        ))
        .await
        .unwrap();
    let empty = a.subscription_events(id, rev, bot, None, 1).await.unwrap();
    assert!(empty.items.is_empty());
    assert_eq!(empty.cursor, Some(newest));
    assert!(!empty.has_more);
    assert_eq!(empty.high_water, newest);
    assert!(unrelated.seq > empty.high_water);
    // Inspecting an unused consumer is read-only, unlike requesting events.
    assert_eq!(
        a.subscription_checkpoint(id, rev, "renderer")
            .await
            .unwrap()
            .seq,
        0
    );
    let tail = a
        .bootstrap_subscription(id, rev, "renderer", 1)
        .await
        .unwrap();
    assert_eq!(tail.items[0].seq, newest);
    assert!(tail.high_water >= unrelated.seq);
    assert_eq!(
        b.subscription_checkpoint(id, rev, "renderer")
            .await
            .unwrap()
            .seq,
        tail.high_water
    );
    assert!(matches!(
        b.bootstrap_subscription(id, rev, "renderer", 1).await,
        Err(PersistError::Conflict(_))
    ));
    let next = b
        .append_feed(event(
            32,
            "subscription-tests",
            "wire-b",
            "released",
            Some("brief"),
        ))
        .await
        .unwrap();
    for consumer in [bot, "renderer"] {
        let p = b
            .subscription_events(id, rev, consumer, None, 1)
            .await
            .unwrap();
        assert_eq!(p.items, [next.clone()]);
    }
    // Only one configuration writer can replace a revision; activation is also
    // a generation change. Deletion/recreation cannot revive old bot cursors.
    let paused = SubscriptionConfig {
        active: false,
        ..config()
    };
    let paused2 = paused.clone();
    let first = a.clone();
    let later = b.clone();
    let l = tokio::spawn(async move { first.put_subscription(id, Some(rev), paused).await });
    let r = tokio::spawn(async move { later.put_subscription(id, Some(rev), paused2).await });
    let (paused, stale) = match (l.await.unwrap(), r.await.unwrap()) {
        (Ok(s), Err(e)) | (Err(e), Ok(s)) => (s, e),
        other => panic!("expected exactly one winner: {other:?}"),
    };
    assert!(matches!(stale, PersistError::StaleRevision));
    assert!(paused.revision > rev);
    assert!(matches!(
        a.subscription_events(id, rev, bot, None, 1).await,
        Err(PersistError::StaleRevision)
    ));
    assert!(matches!(
        b.ack_subscription(id, rev, bot, newest).await,
        Err(PersistError::StaleRevision)
    ));
    assert!(matches!(
        b.remove_subscription(id, rev).await,
        Err(PersistError::StaleRevision)
    ));
    assert!(matches!(
        a.subscription_history(id, paused.revision, None, 1).await,
        Err(PersistError::Conflict(_))
    ));
    let active = b
        .put_subscription(id, Some(paused.revision), config())
        .await
        .unwrap();
    assert_eq!(
        a.subscription_checkpoint(id, active.revision, bot)
            .await
            .unwrap()
            .seq,
        0
    );
    b.remove_subscription(id, active.revision).await.unwrap();
    assert!(matches!(
        a.subscription(id).await,
        Err(PersistError::NotFound(_))
    ));
    let new = a.put_subscription(id, None, config()).await.unwrap();
    assert!(new.revision > active.revision);
    assert!(matches!(
        b.ack_subscription(id, active.revision, bot, newest).await,
        Err(PersistError::StaleRevision)
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn sqlite_subscription_contract() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sqlite.db");
    let a = SqliteStore::open(&path).unwrap();
    a.migrate().await.unwrap();
    let b = SqliteStore::open(&path).unwrap();
    b.migrate().await.unwrap();
    contract(Arc::new(a), Arc::new(b)).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
#[ignore = "requires a disposable PostgreSQL database"]
async fn postgres_subscription_contract() {
    let dsn = std::env::var("CUEMESH_TEST_POSTGRES_DSN").expect("use disposable database runner");
    let a = PostgresStore::open_with_pool_size(&dsn, 1).await.unwrap();
    let b = PostgresStore::open_with_pool_size(&dsn, 1).await.unwrap();
    a.migrate().await.unwrap();
    contract(Arc::new(a), Arc::new(b)).await;
}

#[tokio::test]
async fn sqlite_legacy_offsets_millisecond_bounds_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("upgrade.db");
    let raw = rusqlite::Connection::open(&path).unwrap();
    raw.execute_batch(include_str!("../src/feed.sql")).unwrap();
    for (key, at) in [
        ("a", "2025-06-01T09:00:00.0009999+09:00"),
        ("b", "2025-06-01T00:00:00.001+00:00"),
        ("c", "2025-06-01T00:00:00.001999999Z"),
        ("d", "2025-05-31T17:00:00.002-07:00"),
    ] {
        raw.execute("INSERT INTO feed_entries (agent_id,source,event_key,kind,title,body,created_at) VALUES('scope','a',?1,'post','legacy','',?2)",[key,at]).unwrap();
    }
    drop(raw);
    let store = SqliteStore::open(&path).unwrap();
    store.migrate().await.unwrap();
    let mut c = SubscriptionConfig::default();
    c.filter.since = Some("2025-06-01T00:00:00.001Z".into());
    c.filter.until = Some("2025-06-01T00:00:00.002Z".into());
    let sub = store
        .put_subscription("range", None, c.clone())
        .await
        .unwrap();
    let rev = sub.revision;
    let p = store
        .subscription_events("range", rev, "app", None, 10)
        .await
        .unwrap();
    assert_eq!(
        p.items
            .iter()
            .map(|e| e.entry.event_key.as_str())
            .collect::<Vec<_>>(),
        ["b", "c"]
    );
    assert_eq!(p.items[0].observed_at_ms, p.items[1].observed_at_ms);
    assert_eq!(p.items[0].entry.style, None);
    assert_eq!(p.items[0].created_at, "2025-06-01T00:00:00.001+00:00");
    store
        .ack_subscription("range", rev, "app", p.items[0].seq)
        .await
        .unwrap();
    drop(store);
    let reopened = SqliteStore::open(&path).unwrap();
    reopened.migrate().await.unwrap();
    assert_eq!(reopened.subscription("range").await.unwrap(), sub);
    let replay = reopened
        .subscription_events("range", rev, "app", None, 1)
        .await
        .unwrap();
    assert_eq!(replay.items, [p.items[1].clone()]);
    let late = reopened
        .append_feed(event(13, "scope", "a", "post", None))
        .await
        .unwrap();
    assert!(late.observed_at_ms > p.items[1].observed_at_ms);
    assert!(reopened
        .subscription_events("range", rev, "app", replay.cursor, 10)
        .await
        .unwrap()
        .items
        .is_empty());
    // Verify invalid ranges, offset/noncanonical forms and leap seconds are not
    // silently broadened by parser normalization and do not rotate revisions.
    for s in [
        "2025-06-01T00:00:00Z",
        "2025-06-01T01:00:00.001+01:00",
        "2025-06-01T00:00:00.001z",
        "2025-06-01T00:00:60.001Z",
        "2025-06-01T00:00:00.002Z",
    ] {
        c.filter.since = Some(s.into());
        assert!(matches!(
            reopened
                .put_subscription("range", Some(rev), c.clone())
                .await,
            Err(PersistError::InvalidInput(_))
        ));
    }
    assert_eq!(reopened.subscription("range").await.unwrap().revision, rev);
}

/// Consumer checkpoints are advanced by `subscription_events` on its write
/// pass. Many concurrent first polls each register a new progress row, so these
/// writes must stay serialized on the single writer connection. A read-pool
/// regression would run several connections writing at once and can surface as
/// `database is locked` or a lost checkpoint.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn sqlite_concurrent_subscription_events_serialize_writes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sqlite.db");
    let store = SqliteStore::open(&path).unwrap();
    store.migrate().await.unwrap();
    let sub = store.put_subscription("news", None, config()).await.unwrap();
    let rev = sub.revision;
    store
        .append_feed(event(0, "subscription-tests", "wire-a", "released", Some("alert")))
        .await
        .unwrap();

    let consumers: Vec<String> = (0..16).map(|i| format!("consumer-{i}")).collect();
    let mut tasks = Vec::new();
    for consumer in &consumers {
        let store: Arc<dyn Store> = Arc::new(SqliteStore::open(&path).unwrap());
        let consumer = consumer.clone();
        tasks.push(tokio::spawn(async move {
            store
                .subscription_events("news", rev, &consumer, None, 8)
                .await
        }));
    }
    for (task, consumer) in tasks.into_iter().zip(&consumers) {
        let page = task.await.expect("task panicked").expect("event read/write");
        assert_eq!(page.items.len(), 1);
        // Every consumer must have its own registered checkpoint after the poll.
        // Reading is not acknowledging, so the ACK cursor stays at zero; the
        // important contract is that the checkpoint row exists and the call
        // succeeds without a lock/lost-write error under concurrency.
        let checkpoint = store
            .subscription_checkpoint("news", rev, consumer)
            .await
            .unwrap();
        assert_eq!(checkpoint.seq, 0);
        assert_eq!(checkpoint.revision, rev);
    }
}
