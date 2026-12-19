use cuemesh_persist::{PersistError, SqliteStore, Store};
use rusqlite::Connection;

fn number(db: &Connection, query: &str) -> i64 {
    db.query_row(query, [], |r| r.get(0)).unwrap()
}

#[tokio::test]
async fn sqlite_legacy_upgrade_rolls_back_and_retries_in_order() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("legacy.db");
    let raw = Connection::open(&path).unwrap();
    raw.execute_batch(include_str!("../src/feed.sql")).unwrap();
    raw.execute_batch(
        "CREATE TABLE sessions(id TEXT PRIMARY KEY, agent_id TEXT, status TEXT,
             created_at TEXT, updated_at TEXT, closed_at TEXT);
         INSERT INTO sessions VALUES ('s','a','open','1','2',NULL);
         CREATE TABLE messages(id TEXT PRIMARY KEY, session_id TEXT, role TEXT,
             content TEXT, seq INTEGER, created_at TEXT);
         INSERT INTO messages VALUES ('a','s','user','first',9,'1'),('b','s','user','second',9,'2');
         INSERT INTO feed_entries(agent_id,source,event_key,kind,title,body,created_at)
             VALUES ('a','test','old','post','kept','','1970-01-01T00:00:01.234Z');
         CREATE TRIGGER fault BEFORE UPDATE ON feed_entries
             BEGIN SELECT RAISE(ABORT,'injected backfill failure'); END;",
    )
    .unwrap();
    let store = SqliteStore::open(&path).unwrap();
    let error = store.migrate().await.unwrap_err();
    assert!(
        error.to_string().contains("injected backfill failure"),
        "{error}"
    );
    assert_eq!(number(&raw, "PRAGMA user_version"), 0);
    assert_eq!(number(&raw, "SELECT sum(seq) FROM messages"), 18);
    assert_eq!(
        number(
            &raw,
            "SELECT count(*) FROM sqlite_schema WHERE name='usage_details'"
        ),
        0
    );

    raw.execute_batch("DROP TRIGGER fault").unwrap();
    store.migrate().await.unwrap();
    assert!(number(&raw, "PRAGMA user_version") > 0);
    assert_eq!(
        number(&raw, "SELECT seq FROM messages WHERE content='second'"),
        1
    );
    assert_eq!(
        number(
            &raw,
            "SELECT observed_ms FROM feed_entries WHERE title='kept'"
        ),
        1234
    );
    let schema = number(&raw, "PRAGMA schema_version");
    drop(store);
    SqliteStore::open(&path).unwrap().migrate().await.unwrap();
    assert_eq!(number(&raw, "PRAGMA schema_version"), schema);
    assert_eq!(number(&raw, "SELECT count(*) FROM messages_fts"), 2);
}

#[tokio::test]
async fn sqlite_rejects_a_future_schema_before_wal_and_rechecks_under_lock() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("future.db");
    let raw = Connection::open(&path).unwrap();
    raw.execute_batch("PRAGMA journal_mode=DELETE; PRAGMA user_version=2147483647")
        .unwrap();
    assert!(matches!(
        SqliteStore::open(&path),
        Err(PersistError::Conflict(_))
    ));
    let mode: String = raw
        .query_row("PRAGMA journal_mode", [], |r| r.get(0))
        .unwrap();
    assert_eq!(mode, "delete");

    raw.execute_batch("PRAGMA user_version=0").unwrap();
    let store = SqliteStore::open(&path).unwrap();
    raw.execute_batch("PRAGMA user_version=2147483647").unwrap();
    assert!(matches!(
        store.migrate().await,
        Err(PersistError::Conflict(_))
    ));
    assert_eq!(number(&raw, "SELECT count(*) FROM sqlite_schema"), 0);
    assert_eq!(number(&raw, "PRAGMA user_version"), i32::MAX as i64);
}

#[tokio::test]
async fn sqlite_checks_subscription_state_on_current_schema_without_resetting_it() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("subscriptions.db");
    let store = SqliteStore::open(&path).unwrap();
    store.migrate().await.unwrap();
    let raw = Connection::open(&path).unwrap();
    let version = number(&raw, "PRAGMA user_version");
    raw.execute_batch(
        "INSERT INTO feed_subscriptions(id, revision, config) VALUES ('existing', 7, '{}');
         UPDATE feed_subscription_clock SET revision=6;",
    )
    .unwrap();
    assert!(matches!(
        store.migrate().await,
        Err(PersistError::Conflict(_))
    ));
    raw.execute_batch("DELETE FROM feed_subscription_clock; DROP TRIGGER messages_fts_ai")
        .unwrap();
    assert!(matches!(
        store.migrate().await,
        Err(PersistError::Conflict(_))
    ));
    assert_eq!(
        number(&raw, "SELECT count(*) FROM feed_subscription_clock"),
        0
    );
    let trigger = "SELECT count(*) FROM sqlite_schema WHERE name='messages_fts_ai'";
    assert_eq!(
        number(&raw, trigger),
        0,
        "invalid clock must block FTS repair"
    );
    assert_eq!(number(&raw, "PRAGMA user_version"), version);

    raw.execute_batch("INSERT INTO feed_subscription_clock VALUES(1, 9)")
        .unwrap();
    store.migrate().await.unwrap();
    assert_eq!(
        number(&raw, "SELECT revision FROM feed_subscription_clock"),
        9
    );
    assert_eq!(number(&raw, "SELECT revision FROM feed_subscriptions"), 7);
    assert_eq!(number(&raw, trigger), 1);
}

#[test]
fn sqlite_concurrent_startup_serializes_migrations() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("shared.db");
    let barrier = std::sync::Barrier::new(2);
    std::thread::scope(|scope| {
        for _ in 0..2 {
            scope.spawn(|| {
                barrier.wait();
                let store = SqliteStore::open(&path).unwrap();
                futures_executor::block_on(store.migrate()).unwrap();
            });
        }
    });
    let db = Connection::open(path).unwrap();
    assert!(number(&db, "PRAGMA user_version") > 0);
    assert_eq!(number(&db, "SELECT count(*) FROM sync_identity"), 1);
}

#[test]
#[ignore = "requires a disposable PostgreSQL database"]
fn postgres_checks_history_and_retries_the_entire_pending_range() {
    let dsn = std::env::var("CUEMESH_TEST_POSTGRES_DSN").unwrap();
    let mut raw = postgres::Client::connect(&dsn, postgres::NoTls).unwrap();
    let schema = format!("upgrade_{}", std::process::id());
    raw.batch_execute(&format!(
        "CREATE SCHEMA {schema}; SET search_path TO {schema}"
    ))
    .unwrap();
    raw.batch_execute(include_str!("../src/postgres/001_initial.sql"))
        .unwrap();
    raw.batch_execute(
        "CREATE TABLE cuemesh_schema_migrations(version BIGINT PRIMARY KEY);
         INSERT INTO cuemesh_schema_migrations VALUES (1);
         INSERT INTO usage_records VALUES ('old',NULL,'a','p','m','prompt',1,2,3,4,5,'2025-01-01T00:00:00Z');
         CREATE VIEW sync_identity AS SELECT 1 AS blocker;",
    )
    .unwrap();
    let mut url = url::Url::parse(&dsn).unwrap();
    url.query_pairs_mut()
        .append_pair("options", &format!("-csearch_path={schema}"));
    let open = || {
        futures_executor::block_on(cuemesh_persist::PostgresStore::open_with_pool_size(
            url.as_str(),
            1,
        ))
        .unwrap()
    };
    let store = open();
    let migrate = || futures_executor::block_on(store.migrate());
    assert!(migrate().is_err());
    let count = |raw: &mut postgres::Client| {
        raw.query_one("SELECT count(*) FROM cuemesh_schema_migrations", &[])
            .unwrap()
            .get::<_, i64>(0)
    };
    assert_eq!(count(&mut raw), 1);
    raw.batch_execute("DROP VIEW sync_identity").unwrap();
    let peer = open();
    std::thread::scope(|scope| {
        scope.spawn(|| futures_executor::block_on(peer.migrate()).unwrap());
        migrate().unwrap();
    });
    let latest = count(&mut raw);
    assert!(latest >= 15);
    migrate().unwrap();
    assert_eq!(count(&mut raw), latest);
    let origin: String = raw
        .query_one("SELECT origin FROM usage_details WHERE usage_id='old'", &[])
        .unwrap()
        .get(0);
    assert_eq!(origin, "legacy");

    raw.batch_execute("DELETE FROM cuemesh_schema_migrations WHERE version=2")
        .unwrap();
    assert!(matches!(migrate(), Err(PersistError::Conflict(_))));
    assert_eq!(count(&mut raw), latest - 1);
    raw.batch_execute("INSERT INTO cuemesh_schema_migrations VALUES (2),(2147483647)")
        .unwrap();
    assert!(matches!(migrate(), Err(PersistError::Conflict(_))));
    assert_eq!(count(&mut raw), latest + 1);
}
