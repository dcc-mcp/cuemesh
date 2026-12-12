use cuemesh_persist::{
    context_index::{ContextIndex, ContextQuery, ContextRecord},
    PersistError,
};
use rusqlite::Connection;
use serde_json::{json, Value};
use tempfile::tempdir;

const OWNER: &str = "native:甲";
const CLIENT: &str = "客户-001";
const CONTEXT: &str = "context-a";
const CREATED: &str = "2026-12-12T17:10:00.125+08:00";

fn record(id: &str, kind: &str, summary: &str) -> ContextRecord {
    ContextRecord {
        client_id: CLIENT.into(),
        context_id: CONTEXT.into(),
        record_id: id.into(),
        kind: kind.into(),
        summary: summary.into(),
        payload: json!({"private": "payload-only", "steps": [1, false, null]}),
        created_at: CREATED.into(),
    }
}

fn text_query(text: &str) -> ContextQuery {
    ContextQuery {
        q: Some(text.into()),
        ..Default::default()
    }
}

fn ids(page: &Value) -> Vec<&str> {
    page["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["recordId"].as_str().unwrap())
        .collect()
}

#[test]
fn public_contract_uses_camel_case_and_rejects_injected_scope() {
    fn shared<T: Clone + Send + Sync>() {}
    shared::<ContextIndex>();
    let entry = record("r1", "message", "hello");
    let mut wire = serde_json::to_value(&entry).unwrap();
    assert_eq!(
        wire,
        json!({
            "clientId": CLIENT, "contextId": CONTEXT, "recordId": "r1",
            "kind": "message", "summary": "hello", "createdAt": CREATED, "payload": entry.payload
        })
    );
    assert_eq!(
        serde_json::from_value::<ContextRecord>(wire.clone()).unwrap(),
        entry
    );
    wire["owner"] = json!("untrusted");
    assert!(serde_json::from_value::<ContextRecord>(wire).is_err());
    let query: ContextQuery =
        serde_json::from_value(json!({"clientId":CLIENT,"contextId":CONTEXT})).unwrap();
    assert_eq!(query.client_id.as_deref(), Some(CLIENT));
    assert_eq!(serde_json::to_value(query).unwrap()["contextId"], CONTEXT);
    for key in ["owner", "client_id", "extra"] {
        assert!(serde_json::from_value::<ContextQuery>(json!({(key): "injected"})).is_err());
    }
}

#[tokio::test]
async fn file_reopens_replays_and_deletes_atomically_without_reusing_sequence() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("index/context.sqlite");
    let entry = record("r1", "handoff", "交接任务");
    let query = text_query("交接");
    {
        let index = ContextIndex::open(&path).unwrap();
        index.put(OWNER, &entry).await.unwrap();
        index.put(OWNER, &entry).await.unwrap();
    }
    let index = ContextIndex::open(&path).unwrap();
    index.put(OWNER, &entry).await.unwrap();
    assert_eq!(
        index.get(OWNER, CLIENT, CONTEXT, "r1").await.unwrap(),
        Some(entry.clone())
    );
    let page = index.search(OWNER, &query).await.unwrap();
    assert_eq!(
        page,
        json!({"items":[{
        "seq":1, "clientId":CLIENT, "contextId":CONTEXT, "recordId":"r1",
        "kind":"handoff", "summary":"交接任务", "createdAt":CREATED
    }], "nextBefore":null})
    );
    for changed in [
        ContextRecord {
            summary: "changed".into(),
            ..entry.clone()
        },
        ContextRecord {
            kind: "task".into(),
            ..entry.clone()
        },
        ContextRecord {
            payload: json!(null),
            ..entry.clone()
        },
        ContextRecord {
            created_at: "2026-01-01T00:00:00Z".into(),
            ..entry.clone()
        },
    ] {
        assert!(matches!(
            index.put(OWNER, &changed).await,
            Err(PersistError::Conflict(_))
        ));
    }
    assert_eq!(
        index.get(OWNER, CLIENT, CONTEXT, "r1").await.unwrap(),
        Some(entry.clone())
    );
    assert!(index.remove(OWNER, CLIENT, CONTEXT, "r1").await.unwrap());
    assert!(!index.remove(OWNER, CLIENT, CONTEXT, "r1").await.unwrap());
    drop(index);
    let db = Connection::open(&path).unwrap();
    assert_eq!(
        db.query_row("PRAGMA journal_mode", [], |r| r.get::<_, String>(0))
            .unwrap(),
        "wal"
    );
    assert_eq!(
        db.query_row("SELECT count(*) FROM context_fts", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        0
    );
    let index = ContextIndex::open(&path).unwrap();
    assert!(index
        .get(OWNER, CLIENT, CONTEXT, "r1")
        .await
        .unwrap()
        .is_none());
    index.put(OWNER, &entry).await.unwrap();
    let page = index.search(OWNER, &query).await.unwrap();
    assert!(page["items"][0]["seq"].as_i64().unwrap() > 1);
}

#[tokio::test]
async fn owner_and_all_reference_components_remain_exact_for_every_operation() {
    let dir = tempdir().unwrap();
    let index = ContextIndex::open(&dir.path().join("scope.sqlite")).unwrap();
    let entry = record("shared", "receipt", "渲染完成");
    index.put(OWNER, &entry).await.unwrap();
    let query = text_query("渲染");
    for (owner, client, context, id) in [
        ("other", CLIENT, CONTEXT, "shared"),
        (OWNER, "客户-002", CONTEXT, "shared"),
        (OWNER, CLIENT, "context-b", "shared"),
        (OWNER, CLIENT, CONTEXT, "different"),
    ] {
        assert!(index
            .get(owner, client, context, id)
            .await
            .unwrap()
            .is_none());
        assert!(!index.remove(owner, client, context, id).await.unwrap());
    }
    for q in [&query, &ContextQuery::default()] {
        assert_eq!(
            index.search("other", q).await.unwrap(),
            json!({"items":[],"nextBefore":null})
        );
    }
    let other = ContextRecord {
        payload: json!("different"),
        ..entry.clone()
    };
    index.put("other", &other).await.unwrap();
    index
        .put(
            OWNER,
            &ContextRecord {
                client_id: "客户-002".into(),
                ..entry.clone()
            },
        )
        .await
        .unwrap();
    index
        .put(
            OWNER,
            &ContextRecord {
                context_id: "context-b".into(),
                ..entry.clone()
            },
        )
        .await
        .unwrap();
    index
        .put(
            OWNER,
            &ContextRecord {
                kind: "plan".into(),
                record_id: "plan".into(),
                ..entry.clone()
            },
        )
        .await
        .unwrap();
    let mut scoped = ContextQuery {
        client_id: Some(CLIENT.into()),
        context_id: Some(CONTEXT.into()),
        kind: Some("receipt".into()),
        ..query
    };
    assert_eq!(
        ids(&index.search(OWNER, &scoped).await.unwrap()),
        ["shared"]
    );
    scoped.q = None;
    assert_eq!(
        ids(&index.search(OWNER, &scoped).await.unwrap()),
        ["shared"]
    );
    scoped.client_id = None;
    let across_clients = index.search(OWNER, &scoped).await.unwrap();
    assert_eq!(ids(&across_clients), ["shared", "shared"]);
    assert_eq!(across_clients["items"][0]["clientId"], "客户-002");
    assert_eq!(across_clients["items"][1]["clientId"], CLIENT);
    assert_eq!(
        index.get(OWNER, CLIENT, CONTEXT, "shared").await.unwrap(),
        Some(entry)
    );
    assert_eq!(
        index.get("other", CLIENT, CONTEXT, "shared").await.unwrap(),
        Some(other)
    );
    assert!(index
        .remove("other", CLIENT, CONTEXT, "shared")
        .await
        .unwrap());
    assert!(index
        .get(OWNER, CLIENT, CONTEXT, "shared")
        .await
        .unwrap()
        .is_some());
}

#[tokio::test]
async fn failed_writes_roll_back_the_record_and_leave_no_search_result() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("rollback.sqlite");
    let index = ContextIndex::open(&path).unwrap();
    let db = Connection::open(&path).unwrap();
    // RAISE(FAIL) preserves prior changes in the statement. The enclosing
    // transaction is what must undo the just-inserted record here.
    db.execute_batch(
        "CREATE TRIGGER context_test_fault AFTER INSERT ON context_records
         BEGIN SELECT RAISE(FAIL, 'injected failure'); END;",
    )
    .unwrap();
    let entry = record("r1", "receipt", "工具回执");
    assert!(matches!(
        index.put(OWNER, &entry).await,
        Err(PersistError::Database(_))
    ));
    assert!(index
        .get(OWNER, CLIENT, CONTEXT, "r1")
        .await
        .unwrap()
        .is_none());
    assert!(ids(&index.search(OWNER, &text_query("回执")).await.unwrap()).is_empty());
    db.execute_batch("DROP TRIGGER context_test_fault").unwrap();
    index.put(OWNER, &entry).await.unwrap();
    assert_eq!(
        ids(&index.search(OWNER, &text_query("回执")).await.unwrap()),
        ["r1"]
    );
}

#[tokio::test]
async fn literal_unicode_fts_includes_short_old_matches_and_excludes_payloads() {
    let dir = tempdir().unwrap();
    let index = ContextIndex::open(&dir.path().join("text.sqlite")).unwrap();
    let entry = record("old", "message", "准备中文交接🧩 ÉTÉ %_ \"OR\" - *");
    index.put(OWNER, &entry).await.unwrap();
    for n in 0..30 {
        index
            .put(OWNER, &record(&n.to_string(), "task", "unrelated"))
            .await
            .unwrap();
    }
    for q in [
        "交",
        "交接",
        "中文交接",
        "文交接🧩",
        "🧩",
        "été",
        "%_",
        "\"OR\" - *",
    ] {
        let query = ContextQuery {
            limit: Some(1),
            ..text_query(q)
        };
        assert_eq!(
            ids(&index.search(OWNER, &query).await.unwrap()),
            ["old"],
            "{q}"
        );
    }
    for q in [
        "payload-only",
        "接交",
        "unrelated OR 中文",
        "' OR 1=1 --",
        "中文*",
    ] {
        assert!(
            ids(&index.search(OWNER, &text_query(q)).await.unwrap()).is_empty(),
            "{q}"
        );
    }
}

#[tokio::test]
async fn exclusive_pages_stay_stable_across_inserts_and_deletes() {
    let dir = tempdir().unwrap();
    let index = ContextIndex::open(&dir.path().join("pages.sqlite")).unwrap();
    for (n, kind) in ["handoff", "message", "plan", "run", "receipt"]
        .iter()
        .enumerate()
    {
        index
            .put(OWNER, &record(&n.to_string(), kind, "共享上下文"))
            .await
            .unwrap();
    }
    let mut query = ContextQuery {
        limit: Some(2),
        ..text_query("上下文")
    };
    let page = index.search(OWNER, &query).await.unwrap();
    assert_eq!(ids(&page), ["4", "3"]);
    assert_eq!(page["nextBefore"], page["items"][1]["seq"]);
    query.before = page["nextBefore"].as_i64();
    index
        .put(OWNER, &record("new", "memory", "共享上下文"))
        .await
        .unwrap();
    index.remove(OWNER, CLIENT, CONTEXT, "3").await.unwrap();
    let page = index.search(OWNER, &query).await.unwrap();
    assert_eq!(ids(&page), ["2", "1"]);
    query.before = page["nextBefore"].as_i64();
    query.q = None;
    let page = index.search(OWNER, &query).await.unwrap();
    assert_eq!(ids(&page), ["0"]);
    assert_eq!(page["nextBefore"], Value::Null);
    query.before = Some(1);
    assert!(ids(&index.search(OWNER, &query).await.unwrap()).is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn independent_connections_and_clones_serialize_competing_writes() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("race.sqlite");
    let first = ContextIndex::open(&path).unwrap();
    let second = ContextIndex::open(&path).unwrap();
    let mut tasks = tokio::task::JoinSet::new();
    for n in 0..12 {
        let index = if n % 2 == 0 {
            first.clone()
        } else {
            second.clone()
        };
        tasks.spawn(async move {
            index
                .put(OWNER, &record("same", "run", "same content"))
                .await
                .unwrap();
            let own = record(&format!("run-{n}"), "run", "unique");
            index.put(OWNER, &own).await.unwrap();
            assert_eq!(
                index
                    .get(OWNER, CLIENT, CONTEXT, &own.record_id)
                    .await
                    .unwrap(),
                Some(own)
            );
        });
    }
    while let Some(task) = tasks.join_next().await {
        task.unwrap();
    }
    assert_eq!(
        ids(&first.search(OWNER, &ContextQuery::default()).await.unwrap()).len(),
        13
    );
    assert_eq!(
        ids(&second.search(OWNER, &text_query("same")).await.unwrap()),
        ["same"]
    );

    let a = record("race", "plan", "first writer");
    let b = record("race", "plan", "second writer");
    let result = tokio::join!(first.put(OWNER, &a), second.put(OWNER, &b));
    let winner = match result {
        (Ok(()), Err(PersistError::Conflict(_))) => a,
        (Err(PersistError::Conflict(_)), Ok(())) => b,
        other => panic!("expected one insert and one conflict, got {other:?}"),
    };
    assert_eq!(
        second.get(OWNER, CLIENT, CONTEXT, "race").await.unwrap(),
        Some(winner)
    );
    assert_eq!(
        ids(&first.search(OWNER, &text_query("writer")).await.unwrap()),
        ["race"]
    );
}

#[tokio::test]
async fn in_memory_clones_enforce_page_limits_and_exact_last_page() {
    let index = ContextIndex::open_memory().unwrap();
    let reader = index.clone();
    for n in 0..101 {
        index
            .put(OWNER, &record(&n.to_string(), "memory", "记忆"))
            .await
            .unwrap();
    }
    let mut query = text_query("记");
    assert_eq!(ids(&reader.search(OWNER, &query).await.unwrap()).len(), 25);
    query.limit = Some(usize::MAX);
    let page = reader.search(OWNER, &query).await.unwrap();
    assert_eq!(ids(&page).len(), 100);
    assert_eq!(page["nextBefore"], 2);
    query.limit = Some(0);
    query.before = Some(2);
    let last = reader.search(OWNER, &query).await.unwrap();
    assert_eq!(ids(&last), ["0"]);
    assert_eq!(last["nextBefore"], Value::Null);
    assert!(ids(&ContextIndex::open_memory()
        .unwrap()
        .search(OWNER, &query)
        .await
        .unwrap())
    .is_empty());
}

#[tokio::test]
async fn validation_bounds_utf8_and_rejects_invalid_filters_before_querying() {
    let index = ContextIndex::open_memory().unwrap();
    let entry = record("r", "plan", "计划");
    let mut boundary = entry.clone();
    boundary.record_id = "🚦".repeat(64);
    boundary.kind = "a".repeat(64);
    boundary.summary = "📋".repeat(1024);
    boundary.payload = Value::String("x".repeat(65534));
    index.put(OWNER, &boundary).await.unwrap();
    assert_eq!(
        ids(&index
            .search(OWNER, &text_query(&"📋".repeat(128)))
            .await
            .unwrap())
        .len(),
        1
    );
    let invalid = [
        ContextRecord {
            client_id: "  ".into(),
            ..entry.clone()
        },
        ContextRecord {
            context_id: "\0bad".into(),
            ..entry.clone()
        },
        ContextRecord {
            record_id: "🚦".repeat(65),
            ..entry.clone()
        },
        ContextRecord {
            kind: "a".repeat(65),
            ..entry.clone()
        },
        ContextRecord {
            summary: "📋".repeat(1025),
            ..entry.clone()
        },
        ContextRecord {
            payload: Value::String("x".repeat(65535)),
            ..entry.clone()
        },
        ContextRecord {
            created_at: "2026-01-01".into(),
            ..entry.clone()
        },
    ];
    for record in invalid {
        assert!(matches!(
            index.put(OWNER, &record).await,
            Err(PersistError::InvalidInput(_))
        ));
    }
    for bad in ["", "   ", "a\0b", &"a".repeat(257)] {
        assert!(index.put(bad, &entry).await.is_err());
        assert!(index.get(bad, CLIENT, CONTEXT, "r").await.is_err());
        assert!(index.remove(bad, CLIENT, CONTEXT, "r").await.is_err());
        assert!(index.search(bad, &ContextQuery::default()).await.is_err());
        assert!(index
            .search(
                OWNER,
                &ContextQuery {
                    client_id: Some(bad.into()),
                    ..text_query("x")
                }
            )
            .await
            .is_err());
    }
    for query in [
        text_query(""),
        text_query("a\0b"),
        text_query(&"a".repeat(513)),
    ] {
        assert!(matches!(
            index.search(OWNER, &query).await,
            Err(PersistError::InvalidInput(_))
        ));
    }
}

#[test]
fn only_context_databases_are_accepted_and_reference_lookup_uses_the_unique_index() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("unrelated.db");
    let db = Connection::open(&path).unwrap();
    db.execute_batch("CREATE TABLE unrelated(value TEXT)")
        .unwrap();
    assert!(matches!(
        ContextIndex::open(&path),
        Err(PersistError::InvalidInput(_))
    ));
    assert_eq!(
        db.query_row("PRAGMA journal_mode", [], |r| r.get::<_, String>(0))
            .unwrap(),
        "delete"
    );
    assert_eq!(
        db.query_row(
            "SELECT count(*) FROM sqlite_schema WHERE name GLOB 'context_*'",
            [],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        0
    );

    let path = dir.path().join("context.db");
    let db = Connection::open(&path).unwrap();
    db.execute_batch("CREATE TABLE context_vectors(seq INTEGER PRIMARY KEY)")
        .unwrap();
    let _index = ContextIndex::open(&path).unwrap();
    let plan: String = db
        .query_row(
            "EXPLAIN QUERY PLAN SELECT payload_json FROM context_records
         WHERE owner = ?1 AND client_id = ?2 AND context_id = ?3 AND record_id = ?4",
            [OWNER, CLIENT, CONTEXT, "r"],
            |r| r.get(3),
        )
        .unwrap();
    assert!(
        plan.contains("SEARCH context_records USING INDEX")
            && plan.contains("owner=? AND client_id=? AND context_id=? AND record_id=?"),
        "{plan}"
    );
}
