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

#[tokio::test]
async fn sqlite_upgrades_existing_v2_database_to_add_waiting_reason() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("v2.db");
    {
        let store = SqliteStore::open(&path).unwrap();
        store.migrate().await.unwrap();
    }
    // Simulate a pre-0.15.1 database at user_version = 2 prior to waiting_reason.
    let raw = Connection::open(&path).unwrap();
    raw.execute_batch(
        "DROP TRIGGER IF EXISTS inbox_conversation;
         DROP TRIGGER IF EXISTS inbox_run_outcome;
         ALTER TABLE tasks DROP COLUMN waiting_reason;
         PRAGMA user_version = 2;",
    )
    .unwrap();
    assert_eq!(
        number(
            &raw,
            "SELECT count(*) FROM pragma_table_info('tasks') WHERE name = 'waiting_reason'"
        ),
        0
    );
    drop(raw);

    let upgraded = SqliteStore::open(&path).unwrap();
    upgraded.migrate().await.unwrap();
    let raw = Connection::open(&path).unwrap();
    assert_eq!(number(&raw, "PRAGMA user_version"), 4);
    assert_eq!(
        number(
            &raw,
            "SELECT count(*) FROM pragma_table_info('tasks') WHERE name = 'waiting_reason'"
        ),
        1
    );
    assert_eq!(
        number(
            &raw,
            "SELECT count(*) FROM pragma_table_info('tasks') WHERE name = 'notification'"
        ),
        1
    );
}

#[tokio::test]
async fn sqlite_upgrades_existing_v3_database_for_silent_schedule_and_runtime_approvals() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("v3.db");
    {
        let store = SqliteStore::open(&path).unwrap();
        store.migrate().await.unwrap();
    }
    // Simulate a pre-v4 database: remove tasks.notification, remove the new triggers,
    // seed one unresolved and one resolved runtime approval event, and drop user_version to 3.
    let raw = Connection::open(&path).unwrap();
    raw.execute_batch(
        "DROP TRIGGER IF EXISTS inbox_conversation;
         DROP TRIGGER IF EXISTS inbox_run_outcome;
         DROP TRIGGER IF EXISTS inbox_runtime_approval_insert;
         DROP TRIGGER IF EXISTS inbox_runtime_approval_resolve;
         DROP TRIGGER IF EXISTS inbox_runtime_approval_terminal;
         ALTER TABLE tasks DROP COLUMN notification;
         INSERT INTO sessions(id, agent_id, status, created_at, updated_at)
             VALUES ('s-upg', 'agent-1', 'open', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z');
         INSERT INTO tasks(id, session_id, agent_id, kind, source, prompt, status, attempts, max_attempts, run_after, created_at, updated_at)
             VALUES ('run_open', 's-upg', 'agent-1', 'prompt', 'schedule', 'check', 'running', 1, 1, '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z');
         INSERT INTO tasks(id, session_id, agent_id, kind, source, prompt, status, attempts, max_attempts, run_after, created_at, updated_at)
             VALUES ('run_completed', 's-upg', 'agent-1', 'prompt', 'schedule', 'check', 'completed', 1, 1, '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z');
         INSERT INTO events(id, session_id, event_type, data_json, seq, created_at)
             VALUES ('ev_req_open', 's-upg', 'prompt.approval.requested', '{\"run_id\":\"run_open\",\"approval_id\":\"appr_open\",\"title\":\"Approve deploy\",\"detail\":\"Confirm\"}', 1, '2026-01-01T00:00:01Z');
         INSERT INTO events(id, session_id, event_type, data_json, seq, created_at)
             VALUES ('ev_req_done', 's-upg', 'prompt.approval.requested', '{\"run_id\":\"run_open\",\"approval_id\":\"appr_done\",\"title\":\"Old prompt\"}', 2, '2026-01-01T00:00:02Z');
         INSERT INTO events(id, session_id, event_type, data_json, seq, created_at)
             VALUES ('ev_res_done', 's-upg', 'prompt.approval.resolved', '{\"run_id\":\"run_open\",\"approval_id\":\"appr_done\",\"option_id\":\"allow\"}', 3, '2026-01-01T00:00:03Z');
         INSERT INTO events(id, session_id, event_type, data_json, seq, created_at)
             VALUES ('ev_req_expired', 's-upg', 'prompt.approval.requested', '{\"run_id\":\"run_open\",\"approval_id\":\"appr_expired\",\"title\":\"Expired prompt\",\"expires_at\":\"2020-01-01T00:00:00Z\"}', 4, '2026-01-01T00:00:04Z');
         INSERT INTO events(id, session_id, event_type, data_json, seq, created_at)
             VALUES ('ev_req_completed', 's-upg', 'prompt.approval.requested', '{\"run_id\":\"run_completed\",\"approval_id\":\"appr_completed\",\"title\":\"Completed run prompt\"}', 5, '2026-01-01T00:00:05Z');
         INSERT INTO events(id, session_id, event_type, data_json, seq, created_at)
             VALUES ('ev_req_orphan', 's-upg', 'prompt.approval.requested', '{\"run_id\":\"run_missing\",\"approval_id\":\"appr_orphan\",\"title\":\"Missing run prompt\"}', 6, '2026-01-01T00:00:06Z');
         PRAGMA user_version = 3;",
    )
    .unwrap();
    drop(raw);

    let upgraded = SqliteStore::open(&path).unwrap();
    upgraded.migrate().await.unwrap();
    let item = upgraded
        .inbox_item("runtime_approval:run_open:appr_open")
        .await
        .unwrap();
    assert_eq!(item["kind"], "approval");
    assert_eq!(item["pending"], true);
    assert_eq!(item["target"]["run_id"], "run_open");
    assert_eq!(item["target"]["approval_id"], "appr_open");
    assert!(upgraded
        .inbox_item("runtime_approval:run_open:appr_done")
        .await
        .is_err());
    assert!(upgraded
        .inbox_item("runtime_approval:run_open:appr_expired")
        .await
        .is_err());
    assert!(upgraded
        .inbox_item("runtime_approval:run_completed:appr_completed")
        .await
        .is_err());
    assert!(upgraded
        .inbox_item("runtime_approval:run_missing:appr_orphan")
        .await
        .is_err());

    let raw = Connection::open(&path).unwrap();
    assert_eq!(number(&raw, "PRAGMA user_version"), 4);
    assert_eq!(
        number(
            &raw,
            "SELECT count(*) FROM pragma_table_info('tasks') WHERE name = 'notification'"
        ),
        1
    );
}

#[test]
#[ignore = "requires a disposable PostgreSQL database"]
fn postgres_runtime_capacity_claim_waiting_reason_and_cancel_contract() {
    use cuemesh_core::{TaskRecord, WAITING_FOR_RUNTIME_CAPACITY};
    use serde_json::json;

    let dsn = std::env::var("CUEMESH_TEST_POSTGRES_DSN").unwrap();
    let mut raw = postgres::Client::connect(&dsn, postgres::NoTls).unwrap();
    let schema = format!("capacity_{}", std::process::id());
    raw.batch_execute(&format!(
        "CREATE SCHEMA {schema}; SET search_path TO {schema}"
    ))
    .unwrap();
    // Start from schema version 1 (before waiting_reason existed) to verify
    // incremental migration adds tasks.waiting_reason cleanly.
    raw.batch_execute(include_str!("../src/postgres/001_initial.sql"))
        .unwrap();
    raw.batch_execute(
        "CREATE TABLE cuemesh_schema_migrations(version BIGINT PRIMARY KEY);
         INSERT INTO cuemesh_schema_migrations VALUES (1);",
    )
    .unwrap();
    drop(raw);

    let mut url = url::Url::parse(&dsn).unwrap();
    url.query_pairs_mut()
        .append_pair("options", &format!("-csearch_path={schema}"));
    futures_executor::block_on(async move {
        let store = cuemesh_persist::PostgresStore::open_with_pool_size(url.as_str(), 2)
            .await
            .unwrap();
        store.migrate().await.unwrap();

        let start = "2026-01-01T00:00:00Z";
        let expires = "2099-01-01T00:02:00Z";
        for (id, agent, ctx) in [
            ("t-slow-1", "slow", None),
            ("t-ctx-slow", "fast", Some(json!({"runtime": "slow"}))),
            ("t-fast", "fast", None),
            ("t-slow-2", "slow", None),
        ] {
            let mut task: TaskRecord = serde_json::from_value(json!({
                "id": id,
                "agent_id": agent,
                "kind": "prompt",
                "source": "api",
                "prompt": "work",
                "status": "queued",
                "attempts": 0,
                "max_attempts": 1,
                "run_after": start,
                "created_at": start,
                "updated_at": start
            }))
            .unwrap();
            task.context = ctx;
            store.enqueue_task(&task, None).await.unwrap();
        }

        let claimed = store
            .claim_next_task_excluding(start, expires, "pg-worker", &["slow".to_owned()])
            .await
            .unwrap()
            .unwrap();
        assert_eq!(claimed.id, "t-fast");
        assert_eq!(claimed.status, "running");

        // Skipped tasks remain queued (attempts == 0) with waiting_for_runtime_capacity.
        for id in ["t-ctx-slow", "t-slow-1", "t-slow-2"] {
            let skipped = store.get_task(id).await.unwrap().unwrap();
            assert_eq!(skipped.status, "queued");
            assert_eq!(skipped.attempts, 0);
            assert_eq!(
                skipped.waiting_reason.as_deref(),
                Some(WAITING_FOR_RUNTIME_CAPACITY)
            );
        }
        assert_eq!(
            store.waiting_for_runtime_capacity_ids().await.unwrap(),
            vec![
                "t-ctx-slow".to_owned(),
                "t-slow-1".to_owned(),
                "t-slow-2".to_owned()
            ]
        );

        // Direct set_task_waiting_reason handles both NULL and non-NULL transitions on PostgreSQL.
        assert!(store
            .set_task_waiting_reason("t-slow-1", None)
            .await
            .unwrap());
        assert!(!store
            .set_task_waiting_reason("t-slow-1", None)
            .await
            .unwrap());
        assert!(store
            .set_task_waiting_reason("t-slow-1", Some(WAITING_FOR_RUNTIME_CAPACITY))
            .await
            .unwrap());
        assert!(!store
            .set_task_waiting_reason("t-slow-1", Some(WAITING_FOR_RUNTIME_CAPACITY))
            .await
            .unwrap());

        // Cancelling a waiting task clears waiting_reason.
        let cancelled = store
            .cancel_task("t-slow-2", "2026-01-01T00:00:05Z")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(cancelled.status, "cancelled");
        assert_eq!(cancelled.waiting_reason, None);
        assert_eq!(
            store
                .get_task("t-slow-2")
                .await
                .unwrap()
                .unwrap()
                .waiting_reason,
            None
        );

        // Clearing saturation clears waiting_for_runtime_capacity on remaining queued runs.
        assert!(store
            .sync_waiting_for_runtime_capacity(start, &[])
            .await
            .unwrap()
            .is_empty());
        assert!(store
            .waiting_for_runtime_capacity_ids()
            .await
            .unwrap()
            .is_empty());
    });
}
