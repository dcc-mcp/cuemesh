use super::*;
use rusqlite::trace::{TraceEvent, TraceEventCodes};
use serde_json::json;
use std::cell::RefCell;

thread_local! { static STATEMENTS: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) }; }

fn setup() -> Connection {
    let connection = Connection::sqlite_connection(rusqlite::Connection::open_in_memory().unwrap());
    connection.execute_batch("PRAGMA foreign_keys=ON;
        CREATE TABLE workspace_settings(key TEXT PRIMARY KEY,revision INTEGER,value TEXT);
        CREATE TABLE approvals(id TEXT PRIMARY KEY,session_id TEXT,run_id TEXT,status TEXT,summary TEXT,created_at TEXT,decided_at TEXT,decided_by TEXT);").unwrap();
    migrate(&connection).unwrap();
    connection
}

fn record(n: usize) -> IssueRecord {
    serde_json::from_value(json!({
        "id":format!("issue-{n}"),"key":format!("CM-{}",100+n),"kind":"issue",
        "title":format!("Issue {n}"),"description":"body","raw_status":"todo","status_state":"not_started",
        "created_at":"2026-01-01","updated_at":"2026-01-01"
    })).unwrap()
}

fn approval(connection: &Connection, id: &str, session: Option<&str>, summary: &str, status: &str) {
    connection.execute("INSERT INTO approvals(id,session_id,summary,status,created_at) VALUES (?1,?2,?3,?4,'2026-01-01')",params![id,session,summary,status]).unwrap();
    approval_links(connection, id).unwrap();
}

#[test]
fn migration_is_atomic_idempotent_and_preserves_nested_payloads() {
    let db = setup();
    db.execute("DELETE FROM issue_state", params![]).unwrap();
    let mut original = record(1);
    original.comments.push(
        serde_json::from_value(
            json!({"id":"comment-1","author":"tester","body":"hello","created_at":"2026-01-01"}),
        )
        .unwrap(),
    );
    let legacy = json!({"next_seq":150,"records":{original.id.clone():original.clone()}});
    db.execute(
        "INSERT INTO workspace_settings(key,revision,value) VALUES ('issues:v1:records',2,?1)",
        [legacy.to_string()],
    )
    .unwrap();
    migrate(&db).unwrap();
    assert_eq!(detail(&db, "cm-101").unwrap().issue, original);
    assert_eq!(
        snapshot(&db, &IssueSelection::Ids(vec![]))
            .unwrap()
            .next_seq,
        150
    );
    let mut changed = original.clone();
    changed.title = "Changed".into();
    commit(&db, 0, 150, &[changed.clone()]).unwrap();
    migrate(&db).unwrap();
    assert_eq!(detail(&db, &original.id).unwrap().issue, changed);
    assert!(matches!(
        commit(&db, 0, 150, &[original]),
        Err(PersistError::StaleRevision)
    ));

    let bad = setup();
    bad.execute("DELETE FROM issue_state", params![]).unwrap();
    bad.execute("INSERT INTO workspace_settings(key,revision,value) VALUES ('issues:v1:records',1,'{\"records\":42}')",params![]).unwrap();
    assert!(migrate(&bad).is_err());
    assert_eq!(
        bad.query_row("SELECT COUNT(*) FROM issue_state", params![], |r| r
            .get::<i64>(0))
            .unwrap(),
        0
    );
}

#[test]
fn sql_filters_counts_and_keyset_pages_agree() {
    let db = setup();
    for n in 1..=23 {
        let mut item = record(n);
        item.metadata.insert(
            "project".into(),
            json!(if n % 2 == 0 { "Engine" } else { "Art" }),
        );
        if n % 2 == 0 {
            item.status_state = WorkStatusState::Done;
            item.raw_status = "closed".into();
        }
        item.labels = vec!["100%_done".into()];
        item.assignee = Some("Alice".into());
        put(&db, &item).unwrap();
    }
    let mut filter = IssueFilter {
        project: Some("ENGINE".into()),
        status: Some("closed".into()),
        limit: Some(3),
        q: Some("label:100%_done assignee:ali is:done".into()),
        ..Default::default()
    };
    let mut seen = std::collections::BTreeSet::new();
    loop {
        let result = page(&db, &filter).unwrap();
        assert_eq!(result.counts.total, 11);
        assert_eq!(result.counts.by_status["done"], 11);
        assert_eq!(result.counts.projects["Art"], 12);
        for item in result.items {
            assert!(seen.insert(item.id));
        }
        filter.cursor = result.next_cursor;
        if filter.cursor.is_none() {
            break;
        }
    }
    assert_eq!(seen.len(), 11);
    assert_eq!(counts(&db).unwrap().total, 23);
    filter.cursor = Some("invalid".into());
    assert!(page(&db, &filter).is_err());
    let literal = IssueFilter {
        q: Some("100%_done".into()),
        ..Default::default()
    };
    assert_eq!(page(&db, &literal).unwrap().counts.total, 23);
    let missing = IssueFilter {
        q: Some("100X_done".into()),
        ..Default::default()
    };
    assert_eq!(page(&db, &missing).unwrap().counts.total, 0);
    let boundary = IssueFilter {
        q: Some(
            std::iter::repeat("term")
                .take(64)
                .collect::<Vec<_>>()
                .join(" "),
        ),
        ..Default::default()
    };
    assert!(page(&db, &boundary).is_ok());
}

#[test]
fn detail_scopes_approvals_deduplicates_and_caps_results() {
    let db = setup();
    let mut root = record(1);
    root.bound_sessions.push(serde_json::from_value(json!({"session_id":"session-a","parent_session_id":"parent","agent_id":"tester","relation":"main","state":"working","bound_at":"2026-01-01"})).unwrap());
    root.external_bindings.push(serde_json::from_value(json!({"tracker_id":"tracker","driver":"generic","external_id":"ITEM-1","sync_direction":"bidirectional","sync_state":"synced"})).unwrap());
    put(&db, &root).unwrap();
    let mut child = record(2);
    child.parent_key = Some(root.key.clone());
    put(&db, &child).unwrap();
    approval(&db, "external", None, "update tracker:ITEM-1", "pending");
    approval(&db, "wrong-case", None, "update TRACKER:ITEM-1", "pending");
    approval(&db, "both", Some("session-a"), "tracker:ITEM-1", "pending");
    approval(&db, "unrelated", Some("session-b"), "other", "pending");
    approval(&db, "parent-only", Some("parent"), "other", "pending");
    approval(&db, "finished", Some("session-a"), "other", "approved");
    let result = detail(&db, &root.id).unwrap();
    assert_eq!(result.subtasks, vec![child]);
    assert_eq!(result.approvals.len(), 2);
    assert!(result
        .approvals
        .iter()
        .all(|a| a.id == "external" || a.id == "both"));
    // Binding added after the approval must also be indexed.
    approval(&db, "before-binding", None, "tracker:ITEM-2", "pending");
    root.external_bindings[0].external_id = "ITEM-2".into();
    put(&db, &root).unwrap();
    let result = detail(&db, &root.id).unwrap();
    assert_eq!(result.approvals.len(), 2);
    assert!(result.approvals.iter().any(|a| a.id == "before-binding"));
    for n in 0..110 {
        approval(
            &db,
            &format!("pending-{n}"),
            Some("session-a"),
            "other",
            "pending",
        );
    }
    assert_eq!(detail(&db, &root.id).unwrap().approvals.len(), 100);
    let selected = snapshot(
        &db,
        &IssueSelection::External {
            tracker: "tracker".into(),
            keys: vec!["ITEM-2".into()],
        },
    )
    .unwrap();
    assert_eq!(selected.records.len(), 1);
    assert!(snapshot(&db, &IssueSelection::Ids(vec!["missing".into()]))
        .unwrap()
        .records
        .is_empty());
    assert!(snapshot(
        &db,
        &IssueSelection::External {
            tracker: "tracker".into(),
            keys: vec![],
        }
    )
    .unwrap()
    .records
    .is_empty());
}

#[test]
fn long_descriptions_are_stored_outside_indexed_terms_and_searchable() {
    let db = setup();
    let mut item = record(1);
    item.description = "x".repeat(16 * 1024);
    put(&db, &item).unwrap();
    assert_eq!(
        db.query_row(
            "SELECT COUNT(*) FROM issue_terms WHERE issue_id=?1 AND value=?2",
            params![item.id, item.description.to_ascii_lowercase()],
            |row| row.get::<i64>(0),
        )
        .unwrap(),
        0
    );
    assert_eq!(
        page(
            &db,
            &IssueFilter {
                q: Some("xxxx".into()),
                ..Default::default()
            }
        )
        .unwrap()
        .items
        .len(),
        1
    );
}

#[test]
fn external_ids_and_keys_are_searchable_without_text_terms() {
    let db = setup();
    let mut item = record(1);
    item.external_bindings.push(
        serde_json::from_value(json!({
            "tracker_id":"jira", "driver":"generic", "external_id":"JIRA-402",
            "external_key":"402", "sync_direction":"bidirectional", "sync_state":"synced"
        }))
        .unwrap(),
    );
    put(&db, &item).unwrap();
    for query in ["JIRA-402", "402"] {
        assert_eq!(
            page(
                &db,
                &IssueFilter {
                    q: Some(query.into()),
                    ..Default::default()
                }
            )
            .unwrap()
            .items
            .len(),
            1
        );
    }
    assert_eq!(
        db.query_row(
            "SELECT COUNT(*) FROM issue_terms WHERE issue_id=?1 AND kind='text'",
            [&item.id],
            |row| row.get::<i64>(0)
        )
        .unwrap(),
        0
    );
}

#[tokio::test]
async fn deciding_approval_removes_issue_link() {
    use crate::Store;
    let store = crate::SqliteStore::open_memory().unwrap();
    store.migrate().await.unwrap();
    let mut item = record(1);
    item.external_bindings.push(
        serde_json::from_value(json!({
            "tracker_id":"tracker", "driver":"generic", "external_id":"ITEM-1",
            "sync_direction":"bidirectional", "sync_state":"synced"
        }))
        .unwrap(),
    );
    store.commit_issues(0, 101, vec![item]).await.unwrap();
    let approval = ApprovalRecord {
        id: "approval-1".into(),
        session_id: None,
        run_id: None,
        status: "pending".into(),
        summary: "tracker:ITEM-1".into(),
        created_at: "2026-01-01".into(),
        decided_at: None,
        decided_by: None,
    };
    store.upsert_approval(&approval).await.unwrap();
    let links = store
        .connection()
        .unwrap()
        .query_row(
            "SELECT COUNT(*) FROM issue_approval_links WHERE approval_id=?1",
            [&approval.id],
            |row| row.get::<i64>(0),
        )
        .unwrap();
    assert_eq!(links, 1);
    let mut decided = approval.clone();
    decided.status = "approved".into();
    assert!(store.decide_pending_approval(&decided).await.unwrap());
    let links = store
        .connection()
        .unwrap()
        .query_row(
            "SELECT COUNT(*) FROM issue_approval_links WHERE approval_id=?1",
            [&approval.id],
            |row| row.get::<i64>(0),
        )
        .unwrap();
    assert_eq!(links, 0);
}

#[test]
fn issue_query_rejects_unbounded_term_lists() {
    let db = setup();
    let query = std::iter::repeat("term")
        .take(65)
        .collect::<Vec<_>>()
        .join(" ");
    assert!(matches!(
        page(
            &db,
            &IssueFilter {
                q: Some(query),
                ..Default::default()
            }
        ),
        Err(PersistError::InvalidInput("issue query has too many terms"))
    ));
}

#[test]
fn retention_preserves_newest_ids_for_tied_timestamps() {
    let db = setup();
    let mut records = (1..=499).map(record).collect::<Vec<_>>();
    for (index, item) in records.iter_mut().enumerate() {
        item.id = format!("issue-m{index:03}");
    }
    let mut low_id = record(500);
    low_id.id = "issue-aa".into();
    low_id.key = "CM-999".into();
    let mut high_id = record(501);
    high_id.id = "issue-zz".into();
    high_id.key = "CM-001".into();
    records.extend([low_id, high_id]);
    commit(&db, 0, 601, &records).unwrap();
    commit(&db, 1, 601, &[]).unwrap();
    assert_eq!(counts(&db).unwrap().total, 500);
    assert!(snapshot(&db, &IssueSelection::Ids(vec!["issue-aa".into()]))
        .unwrap()
        .records
        .is_empty());
    assert_eq!(
        snapshot(&db, &IssueSelection::Ids(vec!["issue-zz".into()]))
            .unwrap()
            .records
            .len(),
        1
    );
}

fn record_trace(event: TraceEvent<'_>) {
    if let TraceEvent::Stmt(_, sql) = event {
        STATEMENTS.with(|v| v.borrow_mut().push(sql.to_owned()));
    }
}

fn traced<T>(db: &mut Connection, operation: impl FnOnce(&Connection) -> T) -> (T, Vec<String>) {
    STATEMENTS.with(|v| v.borrow_mut().clear());
    if let Some(sqlite) = db.sqlite_mut() {
        let _ = sqlite.trace_v2(TraceEventCodes::SQLITE_TRACE_STMT, Some(record_trace));
    }
    let value = operation(db);
    if let Some(sqlite) = db.sqlite_mut() {
        let _ = sqlite.trace_v2(TraceEventCodes::empty(), None::<fn(TraceEvent<'_>)>);
    }
    let statements = STATEMENTS.with(|v| std::mem::take(&mut *v.borrow_mut()));
    (value, statements)
}

#[test]
fn read_statement_counts_are_bounded_as_history_grows() {
    let mut baseline = None;
    for size in [10, 1000] {
        let mut db = setup();
        let tx = db.begin(true).unwrap();
        for n in 1..=size {
            put(&tx, &record(n)).unwrap();
            approval(&tx, &format!("unrelated-{n}"), None, "unrelated", "pending");
        }
        tx.commit().unwrap();
        // Corrupt an unrelated payload and the historical blob: no read below
        // may hydrate either, even when every projected row is aggregated.
        db.execute(
            "UPDATE issue_records SET payload='invalid' WHERE id='issue-2'",
            params![],
        )
        .unwrap();
        db.execute("INSERT INTO workspace_settings(key,revision,value) VALUES ('issues:v1:records',1,'invalid')",params![]).unwrap();
        let (_, detail_sql) = traced(&mut db, |db| detail(db, "CM-101").unwrap());
        let (_, page_sql) = traced(&mut db, |db| {
            page(
                db,
                &IssueFilter {
                    q: Some("Issue 1".into()),
                    limit: Some(1),
                    ..Default::default()
                },
            )
            .unwrap()
        });
        let (_, count_sql) = traced(&mut db, |db| counts(db).unwrap());
        let measured = (detail_sql.len(), page_sql.len(), count_sql.len());
        assert_eq!(measured, (5, 5, 1));
        if let Some(expected) = baseline {
            assert_eq!(measured, expected);
        } else {
            baseline = Some(measured);
        }
        assert!(!detail_sql
            .iter()
            .chain(&page_sql)
            .chain(&count_sql)
            .any(|s| s.contains("workspace_settings")));
        assert!(detail_sql.iter().any(|s| s.contains("LIMIT 100")));
    }
}

async fn verify_store_contract(store: &dyn crate::Store) {
    let empty = store
        .issue_snapshot(IssueSelection::Ids(vec![]))
        .await
        .unwrap();
    let first = record(1);
    let second = record(2);
    let mut long = record(3);
    long.description = (0..16_384)
        .map(|i| char::from(b'a' + ((i * 31 + i / 7) % 26) as u8))
        .collect();
    store
        .commit_issues(
            empty.revision,
            103,
            vec![first.clone(), second.clone(), long],
        )
        .await
        .unwrap();
    let snapshot = store
        .issue_snapshot(IssueSelection::Ids(vec![first.key.to_ascii_lowercase()]))
        .await
        .unwrap();
    assert_eq!(snapshot.records.len(), 1);
    let mut changed = first.clone();
    changed.title = "Updated independently".into();
    store
        .commit_issues(snapshot.revision, 102, vec![changed.clone()])
        .await
        .unwrap();
    assert!(matches!(
        store
            .commit_issues(snapshot.revision, 102, vec![first.clone()])
            .await,
        Err(PersistError::StaleRevision)
    ));
    assert_eq!(store.issue_detail(&second.id).await.unwrap().issue, second);
    let current = store
        .issue_snapshot(IssueSelection::Ids(vec![first.id.clone()]))
        .await
        .unwrap();
    let mut duplicate = record(3);
    duplicate.key = second.key.clone();
    assert!(store
        .commit_issues(current.revision, 103, vec![duplicate])
        .await
        .is_err());
    assert_eq!(
        store
            .issue_snapshot(IssueSelection::Ids(vec![]))
            .await
            .unwrap()
            .revision,
        current.revision
    );
    assert_eq!(store.issue_detail(&first.id).await.unwrap().issue, changed);
    assert_eq!(store.issue_counts().await.unwrap().total, 3);
    assert_eq!(
        store
            .issue_page(IssueFilter::default())
            .await
            .unwrap()
            .items
            .len(),
        3
    );
}

#[tokio::test]
async fn sqlite_store_revisions_and_restart_preserve_independent_records() {
    use crate::Store;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("issues.db");
    let store = crate::SqliteStore::open(&path).unwrap();
    store.migrate().await.unwrap();
    verify_store_contract(&store).await;
    drop(store);
    let reopened = crate::SqliteStore::open(&path).unwrap();
    reopened.migrate().await.unwrap();
    assert_eq!(reopened.issue_counts().await.unwrap().total, 3);
    assert_eq!(
        reopened.issue_detail("CM-101").await.unwrap().issue.title,
        "Updated independently"
    );
}

#[tokio::test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
async fn postgres_issue_store_contract() {
    use crate::Store;
    let dsn = std::env::var("CUEMESH_TEST_POSTGRES_DSN").unwrap();
    let store = crate::PostgresStore::open_with_pool_size(&dsn, 2)
        .await
        .unwrap();
    store.migrate().await.unwrap();
    verify_store_contract(&store).await;
}
