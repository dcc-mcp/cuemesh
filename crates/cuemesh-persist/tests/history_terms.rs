//! All fixtures are local and synthetic. No model, runtime or listener is used.
use cuemesh_core::{MessageRecord, SessionRecord};
use cuemesh_persist::{history_embeddings::Selection, NewMemory, SqliteStore, Store};
use rusqlite::Connection;
use serde_json::json;

const TIME: &str = "2026-01-01T00:00:00Z";

fn messages(agent: &str, session: Option<&str>) -> Selection {
    Selection::Messages {
        agent: Some(agent.into()),
        session: session.map(str::to_owned),
    }
}

async fn session(db: &SqliteStore, id: &str, agent: &str) {
    db.upsert_session(&SessionRecord {
        id: id.into(),
        agent_id: agent.into(),
        status: "open".into(),
        created_at: TIME.into(),
        updated_at: TIME.into(),
        closed_at: None,
    })
    .await
    .unwrap();
}

async fn add(db: &SqliteStore, sid: &str, id: &str, text: &str) {
    db.append_message(&MessageRecord {
        id: id.into(),
        session_id: sid.into(),
        role: "user".into(),
        seq: 0,
        created_at: TIME.into(),
        content: text.into(),
        context: Some(json!({"args":{"token":"privateargument"},"instance":"privateinstance"})),
    })
    .await
    .unwrap();
}

async fn remember(db: &SqliteStore, agent: &str, key: &str, text: &str) -> String {
    db.add_memory(
        agent,
        NewMemory {
            source: "manual".into(),
            event_key: key.into(),
            content: text.into(),
            priority: 1,
        },
    )
    .await
    .unwrap()
    .id
    .to_string()
}

fn postings(raw: &Connection, token: &str) -> i64 {
    raw.query_row(
        "SELECT count(*) FROM recall_terms_fts WHERE recall_terms_fts MATCH ?1",
        [token],
        |r| r.get(0),
    )
    .unwrap()
}

#[tokio::test]
async fn mixed_terms_pin_only_complete_unique_identifiers_before_limit() {
    let db = SqliteStore::open_memory().unwrap();
    db.migrate().await.unwrap();
    session(&db, "s", "a").await;
    session(&db, "elsewhere", "a").await;
    session(&db, "foreign", "b").await;
    let old = format!(
        "{} RIG_0619 FX-2074 2.14.7 v103 v104 穿模修复",
        "noise ".repeat(90)
    );
    add(&db, "s", "gold", &old).await;
    add(
        &db,
        "s",
        "distractor",
        "Maya 眼皮修复 FX-20740 RIG_06190 2.14.70 v103",
    )
    .await;
    add(&db, "s", "different", "FX_2074 v104").await;
    for sid in ["elsewhere", "foreign"] {
        add(&db, sid, sid, "RIG_0619 FX-2074 2.14.7 v103 v104 穿模修复").await;
    }
    let index = db.history_embeddings().unwrap();
    let scope = messages("a", Some("s"));
    for q in [
        "找 rig_0619 眼皮修复",
        "谁接走了 ＦＸ－２０７４ 的夜班",
        "客户说的包版本 2.14.7",
        "v103 和 v104 的取舍",
    ] {
        let page = index.ranked_terms(&scope, q, 1).await.unwrap();
        assert!(
            page.exact_id && page.strong && !page.pending,
            "{q}: {page:?}"
        );
        assert_eq!(page.hits[0].id, "gold");
    }
    for q in ["v103", "v103 v99999", "FX-207", "2074", "2.14"] {
        let page = index.ranked_terms(&scope, q, 1).await.unwrap();
        assert!(!page.exact_id, "{q}");
        if q != "2074" {
            assert!(!page.strong, "{q}");
        }
    }
    let exact = index.ranked_terms(&scope, "FX_2074", 1).await.unwrap();
    assert_eq!(exact.hits[0].id, "different");
    assert!(exact.exact_id);
    let broad = index
        .ranked_terms(&messages("a", None), "FX-2074", 1)
        .await
        .unwrap();
    assert!(!broad.exact_id && !broad.strong);
    let denied = messages("b", Some("s"));
    let page = index.ranked_terms(&denied, "FX-2074", 5).await.unwrap();
    assert!(page.hits.is_empty() && !page.pending && !page.exact_id);
    assert!(index
        .ranked_terms(&scope, "privateargument", 5)
        .await
        .unwrap()
        .hits
        .is_empty());
}

#[tokio::test]
async fn weak_or_recall_uses_bigrams_and_checks_competitors_even_for_limit_one() {
    let db = SqliteStore::open_memory().unwrap();
    db.migrate().await.unwrap();
    session(&db, "s", "a").await;
    add(&db, "s", "fix", "服装穿模修复 Blender").await;
    add(&db, "s", "cam", "Maya camera track").await;
    let index = db.history_embeddings().unwrap();
    let scope = messages("a", Some("s"));
    let page = index.ranked_terms(&scope, "穿模", 1).await.unwrap();
    assert!(page.strong && !page.exact_id);
    assert_eq!(page.hits[0].id, "fix");
    let page = index.ranked_terms(&scope, "服", 1).await.unwrap();
    assert_eq!(page.hits[0].id, "fix");
    assert!(!page.strong);
    let page = index
        .ranked_terms(&scope, "MAYA camera 烟雾", 1)
        .await
        .unwrap();
    assert_eq!(page.hits[0].id, "cam");
    assert!(page.strong);
    let weak = index
        .ranked_terms(&scope, "camera unknown missing", 1)
        .await
        .unwrap();
    assert_eq!(weak.hits[0].id, "cam");
    assert!(!weak.strong);
    add(&db, "s", "repair", "骨骼在手腕处断开").await;
    let separated = index.ranked_terms(&scope, "断骨", 1).await.unwrap();
    assert_eq!(separated.hits[0].id, "repair");
    assert!(!separated.strong);
    add(&db, "s", "also", "another maya CAMERA").await;
    let tied = index.ranked_terms(&scope, "maya camera", 1).await.unwrap();
    assert_eq!(tied.hits.len(), 1);
    assert!(!tied.strong);
    assert!(index
        .ranked_terms(&scope, "\" OR * (Maya)", 1)
        .await
        .is_ok());
    assert!(index.ranked_terms(&scope, "  ", 5).await.is_err());
    assert!(index
        .ranked_terms(&scope, &"a".repeat(257), 5)
        .await
        .is_err());
    assert!(index
        .ranked_terms(&messages("", None), "maya", 1)
        .await
        .is_err());
}

#[tokio::test]
async fn clipped_identifiers_and_another_account_cannot_create_an_exact_match() {
    let db = SqliteStore::open_memory().unwrap();
    let other = SqliteStore::open_memory().unwrap();
    for store in [&db, &other] {
        store.migrate().await.unwrap();
        session(store, "s", "a").await;
    }
    let head = format!("{}FX-2074", " ".repeat(1017));
    add(&db, "s", "same", &format!("{head}.7")).await;
    add(&other, "s", "same", &head).await;
    let scope = messages("a", Some("s"));
    let isolated = other.history_embeddings().unwrap();
    assert!(
        isolated
            .ranked_terms(&scope, "FX-2074", 1)
            .await
            .unwrap()
            .exact_id
    );
    let page = db
        .history_embeddings()
        .unwrap()
        .ranked_terms(&scope, "FX-2074", 1)
        .await
        .unwrap();
    assert!(!page.exact_id && !page.strong);
}

#[tokio::test]
async fn updates_retire_terms_immediately_and_visibility_is_checked_on_every_read() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fixture.db");
    let db = SqliteStore::open(&path).unwrap();
    db.migrate().await.unwrap();
    session(&db, "s.1", "a").await;
    add(&db, "s.1", "m", "oldterm FX-908").await;
    add(&db, "s.1", "compact_cp_ignore", "oldterm").await;
    let raw = Connection::open(&path).unwrap();
    let index = db.history_embeddings().unwrap();
    let scope = messages("a", None);
    let count: i64 = raw
        .query_row(
            "SELECT count(*) FROM sqlite_schema WHERE name LIKE 'recall_term%'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(count, 0, "no lexical boot migration");
    let page = index.ranked_terms(&scope, "oldterm", 10).await.unwrap();
    assert_eq!(page.hits.len(), 1);
    assert_eq!(postings(&raw, "oldterm"), 1);
    assert_eq!(postings(&raw, "privateargument"), 0);
    let key = || {
        raw.query_row(
            "SELECT docid FROM recall_term_keys WHERE source='message' AND record_id='m'",
            [],
            |r| r.get::<_, i64>(0),
        )
        .unwrap()
    };
    let before = key();
    raw.execute(
        "UPDATE messages SET content='newterm SIM-850' WHERE id='m'",
        [],
    )
    .unwrap();
    assert_eq!(postings(&raw, "oldterm"), 0);
    assert_eq!(postings(&raw, "newterm"), 0, "writer queues IDs only");
    assert_eq!(
        index.ranked_terms(&scope, "newterm", 1).await.unwrap().hits[0].id,
        "m"
    );
    assert_eq!(key(), before);
    assert!(index
        .ranked_terms(&scope, "FX-908", 1)
        .await
        .unwrap()
        .hits
        .is_empty());
    raw.execute("UPDATE sessions SET status='archived' WHERE id='s.1'", [])
        .unwrap();
    assert!(index
        .ranked_terms(&scope, "newterm", 1)
        .await
        .unwrap()
        .hits
        .is_empty());
    raw.execute("UPDATE sessions SET status='open' WHERE id='s.1'", [])
        .unwrap();
    let (rev, _) = db
        .merge_settings("session_threads", 0, json!({"s.1":{"private":true}}))
        .await
        .unwrap();
    let page = index.ranked_terms(&scope, "SIM-850", 1).await.unwrap();
    assert!(page.hits.is_empty() && !page.exact_id && !page.pending);
    db.merge_settings("session_threads", rev, json!({"s.1":{"private":false}}))
        .await
        .unwrap();
    assert!(
        index
            .ranked_terms(&scope, "SIM-850", 1)
            .await
            .unwrap()
            .exact_id
    );
    raw.execute("UPDATE messages SET role='tool' WHERE id='m'", [])
        .unwrap();
    assert_eq!(postings(&raw, "newterm"), 0);
    raw.execute("UPDATE messages SET role='assistant' WHERE id='m'", [])
        .unwrap();
    assert_eq!(
        index
            .ranked_terms(&scope, "newterm", 1)
            .await
            .unwrap()
            .hits
            .len(),
        1
    );
    raw.execute("DELETE FROM messages WHERE id='m'", [])
        .unwrap();
    assert_eq!(postings(&raw, "newterm"), 0);
    assert!(index
        .ranked_terms(&scope, "SIM-850", 1)
        .await
        .unwrap()
        .hits
        .is_empty());
}

#[tokio::test]
async fn memory_forget_and_cross_source_id_collisions_cannot_resurrect_terms() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("terms.db");
    let db = SqliteStore::open(&path).unwrap();
    db.migrate().await.unwrap();
    let id = remember(&db, "artist", "a1", "缓存重建 retainedword PUB-9901").await;
    let other = remember(&db, "other", "b1", "缓存重建 PUB-9901").await;
    session(&db, "s", "artist").await;
    add(&db, "s", &id, "dialogue PUB-9901").await;
    let scope = Selection::Memories {
        agent: "artist".into(),
    };
    let raw = Connection::open(&path).unwrap();
    let index = db.history_embeddings().unwrap();
    let found = index
        .ranked_terms(&scope, "找 PUB-9901 的缓存", 5)
        .await
        .unwrap();
    assert!(found.exact_id);
    assert_eq!(found.hits[0].id, id);
    assert_eq!(found.hits[0].seq, None);
    assert_eq!(
        index
            .ranked_terms(&messages("artist", None), "dialogue", 1)
            .await
            .unwrap()
            .hits[0]
            .id,
        id
    );
    let foreign = Selection::Memories {
        agent: "other".into(),
    };
    assert_eq!(
        index
            .ranked_terms(&foreign, "PUB-9901", 1)
            .await
            .unwrap()
            .hits[0]
            .id,
        other
    );
    raw.execute(
        "UPDATE agent_memories SET content='changedword FX-777' WHERE id=?1",
        [&id],
    )
    .unwrap();
    assert_eq!(postings(&raw, "retainedword"), 0);
    assert!(
        index
            .ranked_terms(&scope, "FX-777", 1)
            .await
            .unwrap()
            .exact_id
    );
    assert!(db
        .remove_memory("artist", id.parse().unwrap())
        .await
        .unwrap());
    assert_eq!(postings(&raw, "changedword"), 0);
    let page = index.ranked_terms(&scope, "FX-777", 5).await.unwrap();
    assert!(page.hits.is_empty() && !page.exact_id && !page.pending);
    let dialog = index
        .ranked_terms(&messages("artist", None), "PUB-9901", 1)
        .await
        .unwrap();
    assert_eq!(dialog.hits[0].id, id);
    assert!(dialog.exact_id);
    assert_eq!(
        index
            .ranked_terms(&foreign, "缓存", 5)
            .await
            .unwrap()
            .hits
            .len(),
        1
    );
    assert!(index
        .ranked_terms(&Selection::Memories { agent: "".into() }, "word", 1)
        .await
        .is_err());
}

#[tokio::test]
async fn bounded_backfill_reports_real_remaining_work_and_hot_search_is_read_only() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pages.db");
    let db = SqliteStore::open(&path).unwrap();
    db.migrate().await.unwrap();
    session(&db, "s", "a").await;
    session(&db, "s2", "other").await;
    for i in 0..256 {
        let text = if i == 255 {
            "common FX-1234"
        } else {
            "common words"
        };
        add(&db, "s", &format!("m{i:04}"), text).await;
    }
    let index = db.history_embeddings().unwrap();
    let scope = messages("a", Some("s"));
    let first = index.ranked_terms(&scope, "FX-1234", 1).await.unwrap();
    assert!(first.pending && !first.strong && !first.exact_id);
    let raw = Connection::open(&path).unwrap();
    assert_eq!(postings(&raw, "common"), 128);
    let second = index.ranked_terms(&scope, "FX-1234", 1).await.unwrap();
    assert!(
        !second.pending && second.exact_id,
        "an exact multiple needs no empty batch"
    );
    assert_eq!(postings(&raw, "common"), 256);
    for i in 0..130 {
        add(&db, "s2", &format!("f{i}"), "foreign common FX-1234").await;
    }
    // A warm query must not need a writer or process other agents' queue.
    raw.execute_batch("BEGIN IMMEDIATE").unwrap();
    let hot = index.ranked_terms(&scope, "common", 1000).await.unwrap();
    raw.execute_batch("ROLLBACK").unwrap();
    assert_eq!(hot.hits.len(), 50);
    assert!(!hot.pending && hot.hits.iter().all(|h| h.agent == "a"));
    assert_eq!(postings(&raw, "foreign"), 0);
    let other = messages("other", None);
    assert!(
        index
            .ranked_terms(&other, "foreign", 1)
            .await
            .unwrap()
            .pending
    );
    assert!(
        !index
            .ranked_terms(&other, "foreign", 1)
            .await
            .unwrap()
            .pending
    );
    assert_eq!(postings(&raw, "foreign"), 130);
    let copies: i64 = raw
        .query_row(
            "SELECT count(*) FROM sqlite_schema WHERE name='recall_terms_fts_content'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(copies, 0);
    drop(raw);
    drop(index);
    drop(db);
    let reopened = SqliteStore::open(&path).unwrap();
    let page = reopened
        .history_embeddings()
        .unwrap()
        .ranked_terms(&scope, "FX-1234", 1)
        .await
        .unwrap();
    assert!(page.exact_id && !page.pending);
}
