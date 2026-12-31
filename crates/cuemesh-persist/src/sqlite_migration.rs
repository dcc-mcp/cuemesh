//! SQLite upgrades use the same write reservation as normal store transactions.
use crate::{bots, db::Connection, inbox, memory_fts, subscription_migration, usage, PersistError};
use rusqlite::{params, OptionalExtension};
use std::time::{Duration, Instant};

// Append only. The two existing phases adopt every unversioned database,
// including files left between phases by an earlier binary.
type Step = fn(&Connection) -> Result<(), PersistError>;
const STEPS: &[Step] = &[
    baseline,
    subscription_migration::upgrade_sqlite,
    task_waiting_reason,
    notification_policy,
    external_wakes,
    task_checkpoints,
    user_tasks,
    run_control,
    hybrid_memory,
    task_quotas,
    app_registry,
    connector_receipts,
];

pub(super) const SCHEMA_VERSION: usize = STEPS.len();

fn external_wakes(db: &Connection) -> Result<(), PersistError> {
    db.execute_batch(include_str!("external_wakes.sql"))?;
    Ok(())
}

fn task_checkpoints(db: &Connection) -> Result<(), PersistError> {
    db.execute_batch(include_str!("task_checkpoints.sql"))?;
    Ok(())
}

fn run_control(db: &Connection) -> Result<(), PersistError> {
    db.execute_batch(include_str!("run_control.sql"))?;
    Ok(())
}

fn hybrid_memory(db: &Connection) -> Result<(), PersistError> {
    db.execute_batch(include_str!("hybrid.sql"))?;
    Ok(())
}

fn app_registry(db: &Connection) -> Result<(), PersistError> {
    db.execute_batch(include_str!("app_registry.sql"))?;
    Ok(())
}

fn connector_receipts(db: &Connection) -> Result<(), PersistError> {
    db.execute_batch(include_str!("connector_receipts.sql"))?;
    Ok(())
}

fn task_quotas(db: &Connection) -> Result<(), PersistError> {
    let connection = db.sqlite().expect("SQLite migration");
    for table in ["tasks", "steer_inputs", "bot_schedules"] {
        ensure_column(
            connection,
            table,
            "quota_subject",
            "TEXT NOT NULL DEFAULT 'system'",
        )?;
    }
    db.execute_batch("CREATE INDEX IF NOT EXISTS tasks_by_subject ON tasks(status, quota_subject, created_at, id)")?;
    db.execute_batch(include_str!("quota.sql"))?;
    Ok(())
}

fn version(connection: &rusqlite::Connection) -> Result<usize, PersistError> {
    let version: i32 = connection.pragma_query_value(None, "user_version", |r| r.get(0))?;
    if version < 0 || version as usize > STEPS.len() {
        return Err(PersistError::Conflict(
            "SQLite schema requires a newer CueMesh version",
        ));
    }
    Ok(version as usize)
}

use std::sync::atomic::{AtomicBool, Ordering};

static EMBEDDED_NORMAL_SYNC: AtomicBool = AtomicBool::new(false);

/// Opt an embedded in-process SDK host into WAL `PRAGMA synchronous = NORMAL`,
/// avoiding per-delta NTFS `FlushFileBuffers` barriers (~80 ms each) while
/// preserving full WAL crash consistency. Standalone servers keep `FULL`.
pub fn set_embedded_normal_synchronous(enabled: bool) {
    EMBEDDED_NORMAL_SYNC.store(enabled, Ordering::Relaxed);
}

fn use_normal_synchronous() -> bool {
    EMBEDDED_NORMAL_SYNC.load(Ordering::Relaxed)
        || std::env::var("CUEMESH_SQLITE_SYNCHRONOUS")
            .ok()
            .is_some_and(|v| v.trim().eq_ignore_ascii_case("normal"))
}

pub(super) fn configure(connection: &rusqlite::Connection) -> Result<(), PersistError> {
    let timeout = Duration::from_secs(5);
    connection.busy_timeout(timeout)?;
    // Concurrent first opens can race on the journal mode switch. SQLite
    // may return BUSY without invoking the busy handler for a lock upgrade.
    let start = Instant::now();
    loop {
        version(connection)?;
        match connection.execute_batch("PRAGMA journal_mode = WAL;") {
            Err(e)
                if e.sqlite_error_code() == Some(rusqlite::ErrorCode::DatabaseBusy)
                    && start.elapsed() < timeout =>
            {
                std::thread::sleep(Duration::from_millis(10))
            }
            Ok(()) => break,
            Err(e) => return Err(e.into()),
        }
    }
    // A dispatch receipt must survive loss of power after the runtime acts;
    // embedded in-process SDK hosts opt into WAL `NORMAL` for sub-ms commits.
    let sync_pragma = if use_normal_synchronous() {
        "PRAGMA synchronous = NORMAL;"
    } else {
        "PRAGMA synchronous = FULL;"
    };
    connection.execute_batch(sync_pragma)?;
    Ok(())
}

pub(super) fn migrate(
    db: &Connection,
    connection: &rusqlite::Connection,
) -> Result<(), PersistError> {
    connection.execute_batch("PRAGMA foreign_keys = ON;")?;
    let tx = db.begin(true)?;
    // Another process may have upgraded between open and BEGIN IMMEDIATE.
    let applied = version(connection)?;
    for step in &STEPS[applied..] {
        step(&tx)?;
    }
    // Validate under the write reservation before repairing a current database
    // or committing a newly upgraded one.
    subscription_migration::sqlite(&tx)?;
    // Keep repairing incomplete FTS triggers even on a current database.
    memory_fts::migrate_sqlite_fts(connection)?;
    if applied < STEPS.len() {
        connection.pragma_update(None, "user_version", STEPS.len() as i32)?;
    }
    tx.commit()?;
    Ok(())
}

fn baseline(db: &Connection) -> Result<(), PersistError> {
    let connection = db.sqlite().expect("SQLite migration");
    connection.execute_batch(
        r#"
        CREATE TABLE IF NOT EXISTS sessions (
            id TEXT PRIMARY KEY,
            agent_id TEXT NOT NULL,
            status TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            closed_at TEXT
        );
        CREATE TABLE IF NOT EXISTS messages (
            id TEXT PRIMARY KEY,
            session_id TEXT NOT NULL REFERENCES sessions(id),
            role TEXT NOT NULL,
            content TEXT NOT NULL,
            seq INTEGER NOT NULL,
            created_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS tasks (
            id TEXT PRIMARY KEY,
            session_id TEXT REFERENCES sessions(id),
            agent_id TEXT NOT NULL,
            kind TEXT NOT NULL,
            source TEXT NOT NULL DEFAULT 'api',
            thread_id TEXT,
            worker_id TEXT,
            execution_dir TEXT,
            prompt TEXT NOT NULL,
            status TEXT NOT NULL,
            attempts INTEGER NOT NULL,
            max_attempts INTEGER NOT NULL,
            run_after TEXT NOT NULL,
            lease_until TEXT,
            last_error TEXT,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            completed_at TEXT
        );
        CREATE INDEX IF NOT EXISTS tasks_due_idx ON tasks(status, run_after, lease_until);
        CREATE TABLE IF NOT EXISTS usage_records (
            id TEXT PRIMARY KEY,
            session_id TEXT REFERENCES sessions(id),
            agent_id TEXT NOT NULL,
            provider TEXT NOT NULL,
            model TEXT NOT NULL,
            source TEXT NOT NULL,
            input_tokens INTEGER NOT NULL,
            output_tokens INTEGER NOT NULL,
            input_bytes INTEGER NOT NULL,
            output_bytes INTEGER NOT NULL,
            cost_micros INTEGER NOT NULL,
            created_at TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS usage_created_idx ON usage_records(created_at);
        CREATE INDEX IF NOT EXISTS usage_agent_idx ON usage_records(agent_id, created_at);
        CREATE TABLE IF NOT EXISTS runs (
            id TEXT PRIMARY KEY,
            session_id TEXT REFERENCES sessions(id),
            agent_id TEXT NOT NULL,
            kind TEXT NOT NULL,
            status TEXT NOT NULL,
            skill_id TEXT,
            server_id TEXT,
            tool TEXT,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            finished_at TEXT
        );
        CREATE TABLE IF NOT EXISTS events (
            id TEXT PRIMARY KEY,
            session_id TEXT NOT NULL REFERENCES sessions(id),
            seq INTEGER NOT NULL,
            event_type TEXT NOT NULL,
            data_json TEXT NOT NULL,
            created_at TEXT NOT NULL,
            UNIQUE(session_id, seq)
        );
        CREATE TABLE IF NOT EXISTS approvals (
            id TEXT PRIMARY KEY,
            session_id TEXT REFERENCES sessions(id),
            run_id TEXT REFERENCES runs(id),
            status TEXT NOT NULL,
            summary TEXT NOT NULL,
            created_at TEXT NOT NULL,
            decided_at TEXT,
            decided_by TEXT
        );
        CREATE TABLE IF NOT EXISTS prompt_requests (
            session_id TEXT NOT NULL REFERENCES sessions(id),
            key TEXT NOT NULL,
            fingerprint TEXT NOT NULL,
            task_id TEXT NOT NULL REFERENCES tasks(id),
            PRIMARY KEY(session_id, key)
        );
        CREATE TABLE IF NOT EXISTS session_imports (
            agent_id TEXT NOT NULL,
            source TEXT NOT NULL,
            external_id TEXT NOT NULL,
            digest TEXT NOT NULL,
            session_id TEXT NOT NULL REFERENCES sessions(id),
            PRIMARY KEY(agent_id, source, external_id)
        );
        CREATE INDEX IF NOT EXISTS tasks_session_status ON tasks(session_id, status);
        CREATE TABLE IF NOT EXISTS agent_plugin_overrides (
            agent_id TEXT NOT NULL,
            plugin_id TEXT NOT NULL,
            enabled INTEGER NOT NULL CHECK (enabled IN (0, 1)),
            PRIMARY KEY(agent_id, plugin_id)
        );
        CREATE TABLE IF NOT EXISTS channel_inbox (
            channel_id TEXT NOT NULL,
            platform_event_id TEXT NOT NULL,
            processed_at TEXT NOT NULL,
            PRIMARY KEY(channel_id, platform_event_id)
        );
        CREATE TABLE IF NOT EXISTS channel_sessions (
            channel_id TEXT NOT NULL,
            conversation_id TEXT NOT NULL,
            agent_id TEXT NOT NULL,
            session_id TEXT NOT NULL REFERENCES sessions(id),
            PRIMARY KEY(channel_id, conversation_id, agent_id)
        );
        "#,
    )?;
    // Earlier local databases could contain tied message sequences.
    connection.execute_batch(
        "WITH ranked AS (
            SELECT id, ROW_NUMBER() OVER (PARTITION BY session_id ORDER BY seq, created_at, id) - 1 AS next_seq
            FROM messages
            WHERE session_id IN (SELECT session_id FROM messages GROUP BY session_id, seq HAVING COUNT(*) > 1)
         )
         UPDATE messages SET seq = (SELECT next_seq FROM ranked WHERE ranked.id = messages.id)
         WHERE id IN (SELECT id FROM ranked);
         CREATE UNIQUE INDEX IF NOT EXISTS messages_session_seq ON messages(session_id, seq);"
    )?;
    for (table, name, definition) in [
        ("tasks", "lease_owner", "TEXT"),
        ("tasks", "lease_generation", "INTEGER NOT NULL DEFAULT 0"),
        ("tasks", "source", "TEXT NOT NULL DEFAULT 'api'"),
        ("tasks", "thread_id", "TEXT"),
        ("tasks", "worker_id", "TEXT"),
        ("tasks", "execution_dir", "TEXT"),
        ("tasks", "options_json", "TEXT"),
        ("tasks", "context_json", "TEXT"),
        ("tasks", "waiting_reason", "TEXT"),
        ("tasks", "notify_outcome", "INTEGER"),
        ("messages", "context_json", "TEXT"),
    ] {
        ensure_column(connection, table, name, definition)?;
    }
    inbox::migrate(connection)?;
    bots::migrate(connection)?;
    connection.execute_batch(include_str!("work.sql"))?;
    connection.execute_batch(include_str!("feed.sql"))?;
    connection.execute_batch(include_str!("resume.sql"))?;
    connection.execute_batch(include_str!("prompt_dispatch.sql"))?;
    connection.execute_batch(include_str!("sync.sql"))?;
    connection.execute_batch(include_str!("lineage.sql"))?;
    connection.execute_batch(include_str!("steer.sql"))?;
    connection.execute_batch(include_str!("goals.sql"))?;
    connection.execute_batch(include_str!("handoff.sql"))?;
    connection.execute_batch(include_str!("handoff_returns.sql"))?;
    connection.execute_batch(include_str!("handoff_sender.sql"))?;
    let has_usage_details: bool = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='usage_details')",
        [],
        |row| row.get(0),
    )?;
    if !has_usage_details {
        connection.execute_batch(include_str!("usage.sql"))?;
        usage::backfill(db)?;
    }
    Ok(())
}

fn task_waiting_reason(db: &Connection) -> Result<(), PersistError> {
    let connection = db.sqlite().expect("SQLite migration");
    ensure_column(connection, "tasks", "waiting_reason", "TEXT")
}

fn notification_policy(db: &Connection) -> Result<(), PersistError> {
    let connection = db.sqlite().expect("SQLite migration");
    ensure_column(connection, "tasks", "notify_outcome", "INTEGER")?;
    ensure_column(connection, "bot_schedules", "notification_json", "TEXT")?;
    connection.execute_batch(include_str!("inbox_notifications.sql"))?;
    Ok(())
}

fn user_tasks(db: &Connection) -> Result<(), PersistError> {
    db.execute_batch(include_str!("user_tasks.sql"))?;
    Ok(())
}

#[test]
fn user_tasks_upgrade_preserves_the_notification_database() {
    let db = Connection::sqlite_connection(rusqlite::Connection::open_in_memory().unwrap());
    let conn = db.sqlite().unwrap();
    let tx = db.begin(true).unwrap();
    for step in &STEPS[..4] {
        step(&tx).unwrap();
    }
    conn.pragma_update(None, "user_version", 4).unwrap();
    tx.commit().unwrap();
    let table_exists = |name: &str| {
        conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?1)",
            [name],
            |r| r.get::<_, bool>(0),
        )
        .unwrap()
    };
    assert!(!table_exists("user_tasks"));
    conn.execute_batch(
        "INSERT INTO sessions(id,agent_id,status,created_at,updated_at)
        VALUES ('old','buddy','open','2026-01-01','2026-01-01');
        INSERT INTO tasks(id,session_id,agent_id,kind,source,prompt,status,attempts,max_attempts,
            run_after,created_at,updated_at,notify_outcome)
        VALUES ('before','old','buddy','prompt','web','first','queued',0,1,
            '2026-01-01','2026-01-01','2026-01-01',0);",
    )
    .unwrap();
    migrate(&db, conn).unwrap();
    assert_eq!(version(conn).unwrap(), STEPS.len());
    assert!(table_exists("user_tasks") && table_exists("user_task_actions"));
    assert_eq!(
        conn.query_row(
            "SELECT notify_outcome FROM tasks WHERE id='before'",
            [],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        0
    );
    let schema = || {
        conn.pragma_query_value(None, "schema_version", |r| r.get::<_, i64>(0))
            .unwrap()
    };
    let current = schema();
    migrate(&db, conn).unwrap();
    assert_eq!(current, schema());
}

fn ensure_column(
    connection: &rusqlite::Connection,
    table: &str,
    name: &str,
    definition: &str,
) -> Result<(), PersistError> {
    let present = connection
        .query_row(
            "SELECT 1 FROM pragma_table_info(?1) WHERE name = ?2 LIMIT 1",
            [table, name],
            |_| Ok(()),
        )
        .optional()?
        .is_some();
    if !present {
        connection.execute(
            &format!("ALTER TABLE {table} ADD COLUMN {name} {definition}"),
            params![],
        )?;
    }
    Ok(())
}
