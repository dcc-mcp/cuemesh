use super::*;
use crate::{PostgresStore, SqliteStore, Store};
use cuemesh_core::{
    ApprovalRecord, EventRecord, MessageRecord, RunRecord, SessionRecord, TaskRecord,
    RECONCILIATION_REQUIRED_ERROR,
};

const ID: &str = "contract-resume";
const OTHER: &str = "contract-unrelated";
const AT: &str = "2026-12-01T00:00:00Z";

async fn verify(store: &dyn Store) -> Value {
    assert!(matches!(
        store.session_resume("missing").await,
        Err(PersistError::NotFound(_))
    ));
    for id in [ID, OTHER] {
        store
            .upsert_session(&SessionRecord {
                id: id.into(),
                agent_id: "studio".into(),
                status: "open".into(),
                created_at: AT.into(),
                updated_at: AT.into(),
                closed_at: None,
            })
            .await
            .unwrap();
    }
    let empty = store.session_resume(ID).await.unwrap();
    assert_eq!(empty["event_cursor"], -1);
    assert_eq!(empty["active_tasks"], json!([]));
    assert_eq!(empty["needs_reconciliation"], false);
    for (id, count) in [(OTHER, 1), (ID, 17)] {
        for i in 0..count {
            store
                .append_message(&MessageRecord {
                    id: format!("{id}-msg-{i:02}"),
                    session_id: id.into(),
                    role: "assistant".into(),
                    content: format!("{}hidden-tail", "🌿".repeat(256)),
                    seq: 0,
                    created_at: AT.into(),
                    context: Some(json!({"secret":"hidden-context"})),
                })
                .await
                .unwrap();
            store
                .upsert_approval(&ApprovalRecord {
                    id: format!("{id}-approval-{i:02}"),
                    session_id: Some(id.into()),
                    run_id: None,
                    status: "pending".into(),
                    summary: "hidden-summary".into(),
                    created_at: AT.into(),
                    decided_at: None,
                    decided_by: None,
                })
                .await
                .unwrap();
        }
        store
            .append_event(&EventRecord {
                id: format!("{id}-delta"),
                session_id: id.into(),
                seq: 0,
                event_type: "prompt.delta".into(),
                data: json!({"delta":"hidden-partial"}),
                created_at: AT.into(),
            })
            .await
            .unwrap();
        for i in 0..9 {
            for (group, status) in [
                (
                    "active",
                    ["queued", "running", "retry_wait", "cancel_requested"][i % 4],
                ),
                ("terminal", "failed"),
            ] {
                let task: TaskRecord=serde_json::from_value(json!({"id":format!("{id}-{group}-{i}"),"session_id":id,"agent_id":"studio","kind":"prompt","source":"api","prompt":"hidden-prompt","status":status,"attempts":1,"max_attempts":2,"run_after":AT,"created_at":AT,"updated_at":AT,"last_error":if i==8 {RECONCILIATION_REQUIRED_ERROR} else {"hidden-error"}})).unwrap();
                store.upsert_task(&task).await.unwrap();
            }
            store
                .upsert_run(&RunRecord {
                    id: format!("{id}-tool-{i}"),
                    session_id: Some(id.into()),
                    agent_id: "studio".into(),
                    kind: "mcp-tool".into(),
                    status: "succeeded".into(),
                    skill_id: None,
                    server_id: None,
                    tool: Some("hidden-tool".into()),
                    created_at: AT.into(),
                    updated_at: AT.into(),
                    finished_at: Some(AT.into()),
                })
                .await
                .unwrap();
        }
    }
    let snapshot = store.session_resume(ID).await.unwrap();
    assert_eq!(snapshot["session"]["id"], ID);
    assert_eq!(
        snapshot["event_cursor"],
        store.event_cursor(ID).await.unwrap()
    );
    assert_eq!(snapshot["messages"].as_array().unwrap().len(), 16);
    assert_eq!(snapshot["messages"][0]["seq"], 1);
    assert_eq!(snapshot["messages"][15]["seq"], 16);
    assert_eq!(
        snapshot["messages"][15]["excerpt"]
            .as_str()
            .unwrap()
            .chars()
            .count(),
        256
    );
    assert_eq!(snapshot["messages"][15]["truncated"], true);
    for (bucket, size) in [
        ("active_tasks", 8),
        ("recent_terminal_tasks", 8),
        ("recent_tool_runs", 8),
        ("pending_approval_ids", 16),
    ] {
        assert_eq!(snapshot[bucket].as_array().unwrap().len(), size);
        assert_eq!(snapshot["truncated"][bucket], true);
    }
    assert_eq!(snapshot["truncated"]["messages"], true);
    assert_eq!(
        snapshot["recent_terminal_tasks"][0]["recovery_code"],
        "needs_reconciliation"
    );
    assert_eq!(
        snapshot["recent_terminal_tasks"][1]["needs_reconciliation"],
        false
    );
    assert_eq!(snapshot["active_tasks"][0]["recovery_code"], Value::Null);
    assert!(!snapshot.to_string().contains("hidden-"));
    assert!(!snapshot.to_string().contains(OTHER));
    assert_eq!(snapshot["partial_output_included"], false);
    assert_eq!(snapshot["needs_reconciliation"], true);
    assert_eq!(
        snapshot["recent_terminal_tasks"][0]["reconciliation_acknowledged"],
        false
    );
    assert_eq!(snapshot, store.session_resume(ID).await.unwrap());
    // Using the returned cursor skips events already covered by the snapshot.
    let seq = snapshot["event_cursor"].as_i64().unwrap();
    assert!(store.event_page(ID, None, seq).await.unwrap().is_empty());
    snapshot
}

#[tokio::test]
async fn sqlite_resume_is_bounded_and_survives_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("resume.sqlite3");
    let snapshot = {
        let db = SqliteStore::open(&path).unwrap();
        db.migrate().await.unwrap();
        verify(&db).await
    };
    let reopened = SqliteStore::open(&path).unwrap();
    reopened.migrate().await.unwrap();
    assert_eq!(snapshot, reopened.session_resume(ID).await.unwrap());
    reopened
        .append_event(&EventRecord {
            id: "after-reopen".into(),
            session_id: ID.into(),
            event_type: "session.test".into(),
            data: json!({}),
            seq: 0,
            created_at: AT.into(),
        })
        .await
        .unwrap();
    let seq = snapshot["event_cursor"].as_i64().unwrap();
    let events = reopened.event_page(ID, None, seq).await.unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].seq, seq + 1);

    // An old uncertain receipt still fences the session outside its display
    // window. Acknowledgement is recorded separately, never rewriting failures.
    let db = reopened.connection().unwrap();
    db.execute(
        "UPDATE tasks SET last_error=?1 WHERE id='contract-resume-terminal-0'",
        [RECONCILIATION_REQUIRED_ERROR],
    )
    .unwrap();
    let ack = "INSERT INTO prompt_reconciliations(run_id,session_id,note,acknowledged_at) VALUES(?1,?2,'hidden-audit',?3)";
    db.execute(ack, params!["contract-resume-terminal-8", ID, AT])
        .unwrap();
    let after = super::snapshot(&db, ID).unwrap();
    assert_eq!(after["needs_reconciliation"], true);
    assert_eq!(
        after["unresolved_run_ids"],
        json!(["contract-resume-terminal-0"])
    );
    assert_eq!(after["truncated"]["unresolved_run_ids"], false);
    assert_eq!(after["recent_terminal_tasks"][0]["status"], "failed");
    assert_eq!(
        after["recent_terminal_tasks"][0]["needs_reconciliation"],
        false
    );
    assert_eq!(
        after["recent_terminal_tasks"][0]["reconciliation_acknowledged"],
        true
    );
    assert!(!after.to_string().contains("hidden-audit"));
    db.execute(ack, params!["contract-resume-terminal-0", ID, AT])
        .unwrap();
    assert_eq!(
        super::snapshot(&db, ID).unwrap()["needs_reconciliation"],
        false
    );
    assert!(include_str!("../resume.sql")
        .contains(&format!("last_error='{RECONCILIATION_REQUIRED_ERROR}'")));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires a fresh disposable PostgreSQL database"]
async fn postgres_resume_contract() {
    let dsn = std::env::var("CUEMESH_TEST_POSTGRES_DSN").unwrap();
    let db = PostgresStore::open_with_pool_size(&dsn, 2).await.unwrap();
    db.migrate().await.unwrap();
    verify(&db).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cursor_and_message_window_share_one_snapshot_during_writes() {
    use std::sync::{Arc, Barrier};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("active.sqlite3");
    let reader = SqliteStore::open(&path).unwrap();
    let writer = SqliteStore::open(&path).unwrap();
    reader.migrate().await.unwrap();
    reader
        .upsert_session(&SessionRecord {
            id: ID.into(),
            agent_id: "studio".into(),
            status: "open".into(),
            created_at: AT.into(),
            updated_at: AT.into(),
            closed_at: None,
        })
        .await
        .unwrap();
    let start = Arc::new(Barrier::new(2));
    let go = Arc::clone(&start);
    let writes = std::thread::spawn(move || {
        go.wait();
        // In this session each committed message creates exactly one event.
        for i in 0..64 {
            futures_executor::block_on(writer.append_message(&MessageRecord {
                id: format!("m{i}"),
                session_id: ID.into(),
                role: "assistant".into(),
                content: i.to_string(),
                seq: 0,
                created_at: AT.into(),
                context: None,
            }))
            .unwrap();
        }
    });
    start.wait();
    for _ in 0..128 {
        let s = reader.session_resume(ID).await.unwrap();
        let top = s["messages"]
            .as_array()
            .unwrap()
            .last()
            .map_or(-1, |m| m["seq"].as_i64().unwrap());
        assert_eq!(s["event_cursor"], top);
    }
    writes.join().unwrap();
    assert_eq!(reader.session_resume(ID).await.unwrap()["event_cursor"], 63);
}
