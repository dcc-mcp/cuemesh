//! The external journal is intentionally outside the store: a runtime can act and
//! disappear before returning text, usage, or any provider-side receipt to CueMesh.
use cuemesh_core::{MessageRecord, SessionRecord, TaskRecord};
use cuemesh_persist::provenance::{
    extract_binding, provenance_key, SessionProvenance, PROVENANCE_SCHEMA_VERSION,
};
use cuemesh_persist::{PersistError, PostgresStore, SqliteStore, Store};
use serde_json::json;
use std::path::Path;

const START: &str = "2011-01-01T00:00:00Z";
const LIVE: &str = "2011-01-01T00:00:05Z";
const EXPIRE: &str = "2011-01-01T00:01:00Z";
const LATER: &str = "2011-01-01T00:02:00Z";
const END: &str = "2011-01-01T00:03:00Z";

fn task(id: &str, session: &str) -> TaskRecord {
    serde_json::from_value(json!({"id":id,"agent_id":"recovery-agent","kind":"prompt","source":"test","session_id":session,"prompt":"perform the test action","status":"queued","attempts":0,"max_attempts":3,"run_after":START,"created_at":START,"updated_at":START})).unwrap()
}

async fn session(store: &dyn Store, id: &str) {
    store
        .upsert_session(&SessionRecord {
            id: id.into(),
            agent_id: "recovery-agent".into(),
            status: "open".into(),
            created_at: START.into(),
            updated_at: START.into(),
            closed_at: None,
        })
        .await
        .unwrap();
}

fn msg(task: &TaskRecord, at: &str) -> MessageRecord {
    MessageRecord {
        id: format!("msg_{}_user", task.id),
        session_id: task.session_id.clone().unwrap(),
        role: "user".into(),
        content: task.prompt.clone(),
        context: None,
        seq: 0,
        created_at: at.into(),
    }
}

async fn claim(store: &dyn Store, at: &str, expires: &str) -> TaskRecord {
    store
        .claim_next_task(at, expires, "same-worker-name")
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn channel_admission_rolls_back_the_inbox_and_replays_only_once_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("incoming.sqlite");
    verify_channel_recovery(|| async { SqliteStore::open(&path).unwrap() }).await;
}

#[tokio::test]
#[ignore = "requires an isolated disposable PostgreSQL database"]
async fn postgres_channel_admission_recovery() {
    let dsn = std::env::var("CUEMESH_TEST_POSTGRES_DSN").unwrap();
    verify_channel_recovery(|| async {
        PostgresStore::open_with_pool_size(&dsn, 1).await.unwrap()
    })
    .await;
}

async fn verify_channel_recovery<S, F>(open: impl Fn() -> F)
where
    S: Store,
    F: std::future::Future<Output = S>,
{
    let db = open().await;
    db.migrate().await.unwrap();
    session(&db, "personal").await;
    let mut incoming = task("blocked", "personal");
    db.enqueue_task(&incoming, None).await.unwrap();
    let key = ("request", "sample");
    let binding = SessionProvenance {
        schema_version: PROVENANCE_SCHEMA_VERSION,
        session_id: "personal".into(),
        agent_id: incoming.agent_id.clone(),
        harness_id: Some("fixture".into()),
        model: Some("first".into()),
        effort: None,
        permission_mode: None,
        project_dir: incoming.execution_dir.clone(),
        bound_at: incoming.created_at.clone(),
    };
    let setting = provenance_key("personal");
    assert!(!db.channel_event_exists("install", "event").await.unwrap());
    // The task ID collision fails after the inbox insert.
    assert!(db
        .enqueue_channel_task("install", "event", &incoming, key, &binding)
        .await
        .is_err());
    assert!(!db.channel_event_exists("install", "event").await.unwrap());
    assert_eq!(db.settings(&setting).await.unwrap().0, 0);
    drop(db);

    let db = open().await;
    db.migrate().await.unwrap();
    incoming.id = "admitted".into();
    // Even a failure after the prompt insert must leave the delivery retryable.
    let wrong = SessionProvenance {
        session_id: "another".into(),
        ..binding.clone()
    };
    assert!(matches!(
        db.enqueue_channel_task("install", "event", &incoming, key, &wrong)
            .await,
        Err(PersistError::InvalidInput(_))
    ));
    assert!(!db.channel_event_exists("install", "event").await.unwrap());
    assert!(db.get_task("admitted").await.unwrap().is_none());
    let admitted = db
        .enqueue_channel_task("install", "event", &incoming, key, &binding)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(admitted.id, "admitted");
    drop(db);

    let db = open().await;
    db.migrate().await.unwrap();
    incoming.id = "duplicate".into();
    assert!(db.channel_event_exists("install", "event").await.unwrap());
    assert!(!db.channel_event_exists("other", "event").await.unwrap());
    let current = db.settings(&setting).await.unwrap();
    assert_eq!(extract_binding(&current.1), Some(binding.clone()));
    assert!(db
        .enqueue_channel_task("install", "event", &incoming, ("new", "changed"), &binding)
        .await
        .unwrap()
        .is_none());
    assert!(db
        .enqueue_channel_task("install", "new-event", &incoming, key, &binding)
        .await
        .unwrap()
        .is_none());
    assert!(db.get_task("duplicate").await.unwrap().is_none());
    incoming.id = "another-turn".into();
    let changed = SessionProvenance {
        model: Some("second".into()),
        ..binding
    };
    assert!(db
        .enqueue_channel_task("install", "next", &incoming, ("next", "next"), &changed)
        .await
        .unwrap()
        .is_some());
    assert_eq!(db.settings(&setting).await.unwrap(), current);
    assert!(!db.remember_channel_event("install", "event").await.unwrap());
    assert!(db.remember_channel_event("other", "event").await.unwrap());
}

async fn seed(store: &dyn Store, external: &Path) -> (TaskRecord, TaskRecord) {
    session(store, "crash-session").await;
    session(store, "healthy-session").await;
    store
        .enqueue_task(
            &task("a-crash", "crash-session"),
            Some(("original", "fingerprint")),
        )
        .await
        .unwrap();
    let original = claim(store, START, EXPIRE).await;
    assert_eq!(original.id, "a-crash");
    store
        .enqueue_task(&task("b-dependent", "crash-session"), None)
        .await
        .unwrap();
    store
        .enqueue_task(&task("c-healthy", "healthy-session"), None)
        .await
        .unwrap();
    let healthy = claim(store, START, LATER).await;
    assert_eq!(healthy.id, "c-healthy");
    assert!(store
        .prepare_prompt_attempt(&original, &msg(&original, START))
        .await
        .unwrap());
    assert!(store
        .start_prompt_attempt(&original, &msg(&original, START))
        .await
        .unwrap());
    assert!(!store
        .start_prompt_attempt(&original, &msg(&original, START))
        .await
        .unwrap());
    std::fs::write(external, "one external effect; no receipt").unwrap();
    (original, healthy)
}

async fn verify_restart(
    store: &dyn Store,
    external: &Path,
    mut original: TaskRecord,
    mut healthy: TaskRecord,
) {
    assert_eq!(store.recover_running_tasks(LIVE).await.unwrap(), 0);
    assert!(store
        .claim_next_task(LIVE, END, "other-worker")
        .await
        .unwrap()
        .is_none());
    assert_eq!(store.recover_running_tasks(EXPIRE).await.unwrap(), 1);
    assert_eq!(store.recover_running_tasks(EXPIRE).await.unwrap(), 0);
    let result = store.get_task(&original.id).await.unwrap().unwrap();
    assert!(result.needs_reconciliation());
    assert_eq!((result.status.as_str(), result.attempts), ("failed", 1));
    assert_eq!((result.lease_owner, result.lease_until), (None, None));
    let dependent = store.get_task("b-dependent").await.unwrap().unwrap();
    assert_eq!(dependent.status, "cancelled");
    assert!(dependent
        .last_error
        .unwrap()
        .starts_with("blocked_by_uncertain_predecessor:"));
    assert_eq!(store.list_messages("crash-session").await.unwrap().len(), 1);
    assert!(store
        .list_usage()
        .await
        .unwrap()
        .iter()
        .all(|u| u.session_id.as_deref() != Some("crash-session")));
    let events = store
        .event_page("crash-session", Some(&original.id), -1)
        .await
        .unwrap();
    assert_eq!(
        events
            .iter()
            .filter(|e| e.event_type == "prompt.started")
            .count(),
        1
    );
    assert_eq!(
        events
            .iter()
            .filter(|e| e.event_type == "prompt.failed" && e.data["needs_reconciliation"] == true)
            .count(),
        1
    );
    assert!(!store
        .renew_task_lease(&original, EXPIRE, END)
        .await
        .unwrap());
    original.status = "completed".into();
    original.updated_at = EXPIRE.into();
    original.completed_at = Some(EXPIRE.into());
    assert!(!store
        .finish_claimed_task(&original, None, None)
        .await
        .unwrap());
    assert!(!store
        .start_prompt_attempt(&original, &msg(&original, EXPIRE))
        .await
        .unwrap());
    assert!(store.renew_task_lease(&healthy, EXPIRE, END).await.unwrap());
    healthy.status = "completed".into();
    healthy.updated_at = EXPIRE.into();
    healthy.completed_at = Some(EXPIRE.into());
    assert!(store
        .finish_claimed_task(&healthy, None, None)
        .await
        .unwrap());
    assert_eq!(
        std::fs::read_to_string(external).unwrap(),
        "one external effect; no receipt"
    );
    assert!(store
        .claim_next_task(EXPIRE, END, "other")
        .await
        .unwrap()
        .is_none());
    let fresh = task("d-new", "crash-session");
    assert!(matches!(
        store.enqueue_task(&fresh, None).await,
        Err(PersistError::Conflict(_))
    ));
    let (replay, inserted) = store
        .enqueue_task(&fresh, Some(("original", "fingerprint")))
        .await
        .unwrap();
    assert!(!inserted && replay.id == original.id && replay.needs_reconciliation());
    store
        .acknowledge_uncertain(
            "crash-session",
            &original.id,
            "Verified the single external effect and stopped the old worker.",
        )
        .await
        .unwrap();
    assert!(store
        .claim_next_task(EXPIRE, END, "other")
        .await
        .unwrap()
        .is_none());
    assert_eq!(
        store.get_task("b-dependent").await.unwrap().unwrap().status,
        "cancelled"
    );
    assert!(store
        .get_task(&original.id)
        .await
        .unwrap()
        .unwrap()
        .needs_reconciliation());
    assert!(store.enqueue_task(&fresh, None).await.unwrap().1);
    assert_eq!(claim(store, EXPIRE, END).await.id, fresh.id);
}

#[tokio::test]
async fn sqlite_uncertain_prompt_restart() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("queue.sqlite");
    let external = dir.path().join("external-effect");
    let first = SqliteStore::open(&db).unwrap();
    first.migrate().await.unwrap();
    let (original, healthy) = seed(&first, &external).await;
    drop(first);
    let reopened = SqliteStore::open(&db).unwrap();
    reopened.migrate().await.unwrap();
    verify_restart(&reopened, &external, original, healthy).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires an isolated disposable PostgreSQL database"]
async fn postgres_uncertain_prompt_restart() {
    let dir = tempfile::tempdir().unwrap();
    let external = dir.path().join("external-effect");
    let dsn = std::env::var("CUEMESH_TEST_POSTGRES_DSN").unwrap();
    let first = PostgresStore::open_with_pool_size(&dsn, 1).await.unwrap();
    first.migrate().await.unwrap();
    let (original, healthy) = seed(&first, &external).await;
    drop(first);
    let reopened = PostgresStore::open_with_pool_size(&dsn, 1).await.unwrap();
    reopened.migrate().await.unwrap();
    verify_restart(&reopened, &external, original, healthy).await;
}

#[tokio::test]
async fn prepared_single_attempt_reclaims_once_and_fences_previous_generation() {
    let db = SqliteStore::open_memory().unwrap();
    db.migrate().await.unwrap();
    session(&db, "preflight").await;
    let mut initial = task("setup", "preflight");
    initial.max_attempts = 1;
    db.enqueue_task(&initial, None).await.unwrap();
    let first = claim(&db, START, EXPIRE).await;
    assert!(db
        .prepare_prompt_attempt(&first, &msg(&first, START))
        .await
        .unwrap());
    let second = claim(&db, EXPIRE, LATER).await;
    assert_eq!(first.attempts, second.attempts);
    assert_eq!(first.lease_owner, second.lease_owner);
    assert_eq!(first.lease_generation + 1, second.lease_generation);
    assert!(!db
        .start_prompt_attempt(&first, &msg(&first, EXPIRE))
        .await
        .unwrap());
    assert!(db
        .prepare_prompt_attempt(&second, &msg(&second, EXPIRE))
        .await
        .unwrap());
    assert_eq!(db.list_messages("preflight").await.unwrap().len(), 1);
    assert!(db
        .claim_next_task(LATER, END, "third")
        .await
        .unwrap()
        .is_none());
    let final_task = db.get_task(&initial.id).await.unwrap().unwrap();
    assert_eq!(final_task.status, "failed");
    assert!(!final_task.needs_reconciliation());
}

#[tokio::test]
async fn only_known_preflight_errors_retry_and_cancellation_is_not_remote_confirmation() {
    for cancel in [false, true] {
        let db = SqliteStore::open_memory().unwrap();
        db.migrate().await.unwrap();
        session(&db, "s").await;
        db.enqueue_task(&task("run", "s"), None).await.unwrap();
        let mut first = claim(&db, START, EXPIRE).await;
        assert!(db
            .prepare_prompt_attempt(&first, &msg(&first, START))
            .await
            .unwrap());
        first.status = "retry_wait".into();
        first.last_error = Some("preflight unavailable".into());
        first.updated_at = LIVE.into();
        first.run_after = EXPIRE.into();
        assert!(db.finish_claimed_task(&first, None, None).await.unwrap());
        assert_eq!(
            db.get_task("run").await.unwrap().unwrap().last_error,
            first.last_error
        );
        let mut next = claim(&db, EXPIRE, END).await;
        assert!(db
            .start_prompt_attempt(&next, &msg(&next, EXPIRE))
            .await
            .unwrap());
        if cancel {
            db.cancel_task(&next.id, LATER).await.unwrap();
        }
        next.status = "retry_wait".into();
        next.updated_at = LATER.into();
        next.last_error = Some("connection lost after send".into());
        assert!(db.finish_claimed_task(&next, None, None).await.unwrap());
        let result = db.get_task("run").await.unwrap().unwrap();
        assert!(result.needs_reconciliation());
        assert_eq!(result.status, if cancel { "cancelled" } else { "failed" });
        assert_eq!(result.attempts, 2);
        assert!(db
            .claim_next_task(LATER, END, "other")
            .await
            .unwrap()
            .is_none());
    }
}

#[tokio::test]
async fn legacy_retry_wait_with_started_event_is_not_replayed_on_upgrade() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("legacy.sqlite");
    let db = SqliteStore::open(&file).unwrap();
    db.migrate().await.unwrap();
    session(&db, "s").await;
    db.enqueue_task(&task("legacy", "s"), None).await.unwrap();
    let first = claim(&db, START, EXPIRE).await;
    assert!(db
        .start_prompt_attempt(&first, &msg(&first, START))
        .await
        .unwrap());
    drop(db);
    // Simulate the previous release's error handler after the provider accepted work.
    let legacy = rusqlite::Connection::open(&file).unwrap();
    legacy.execute("UPDATE tasks SET status='retry_wait', lease_until=NULL, lease_owner=NULL, run_after=?1 WHERE id='legacy'",[END]).unwrap();
    drop(legacy);
    let db = SqliteStore::open(&file).unwrap();
    db.migrate().await.unwrap();
    assert!(db
        .claim_next_task(EXPIRE, LATER, "peer")
        .await
        .unwrap()
        .is_none());
    let after = db.get_task("legacy").await.unwrap().unwrap();
    assert!(after.needs_reconciliation());
    assert_eq!(after.attempts, 1);
}

#[tokio::test]
async fn reclaimed_team_preserves_checkpoint_and_does_not_recreate_uncertain_child() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("team.sqlite");
    let db = SqliteStore::open(&file).unwrap();
    db.migrate().await.unwrap();
    let mut team = task("team", "unused");
    team.kind = "team".into();
    team.session_id = None;
    team.context = Some(json!({"instance_id":"demo"}));
    db.enqueue_task(&team, None).await.unwrap();
    let claim_team = claim(&db, START, EXPIRE).await;
    session(&db, "child-session").await;
    db.enqueue_task(&task("child", "child-session"), Some(("step", "fp")))
        .await
        .unwrap();
    let child = claim(&db, START, EXPIRE).await;
    let checkpoint = json!({"active":true,"child_run":"child","results":[{"id":"earlier"}]});
    assert_eq!(
        db.checkpoint_team_task(&claim_team, START, 0, checkpoint.clone())
            .await
            .unwrap(),
        1
    );
    assert!(db
        .start_prompt_attempt(&child, &msg(&child, START))
        .await
        .unwrap());
    drop(db);
    let db = SqliteStore::open(&file).unwrap();
    db.migrate().await.unwrap();
    let resumed = claim(&db, EXPIRE, LATER).await;
    assert_eq!(resumed.id, team.id);
    assert_ne!(resumed.lease_generation, claim_team.lease_generation);
    assert_eq!(db.settings("team-run:team").await.unwrap(), (1, checkpoint));
    let (known, created) = db
        .enqueue_task(&task("different-id", "child-session"), Some(("step", "fp")))
        .await
        .unwrap();
    assert!(!created && known.id == child.id && known.needs_reconciliation());
    assert!(db
        .claim_next_task(EXPIRE, LATER, "other")
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn prior_dispatch_survives_upgrade_with_second_claim_not_yet_sent() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("prior-attempt.sqlite");
    let db = SqliteStore::open(&file).unwrap();
    db.migrate().await.unwrap();
    session(&db, "s").await;
    db.enqueue_task(&task("old-runtime-job", "s"), None)
        .await
        .unwrap();
    let first = claim(&db, START, EXPIRE).await;
    assert!(db
        .start_prompt_attempt(&first, &msg(&first, START))
        .await
        .unwrap());
    drop(db);
    // The old scheduler retried a lost response and claimed attempt #2. It crashed
    // before writing that attempt's prompt.started. There is only the first receipt.
    let legacy = rusqlite::Connection::open(&file).unwrap();
    legacy.execute("UPDATE tasks SET attempts=2,lease_generation=2,lease_until=?1 WHERE id='old-runtime-job'",[LATER]).unwrap();
    drop(legacy);
    let db = SqliteStore::open(&file).unwrap();
    db.migrate().await.unwrap();
    let second = db.get_task(&first.id).await.unwrap().unwrap();
    assert_eq!(db.recover_running_tasks(LIVE).await.unwrap(), 0);
    assert!(db
        .claim_next_task(EXPIRE, LATER, "peer")
        .await
        .unwrap()
        .is_none());
    assert_eq!(
        db.get_task(&first.id).await.unwrap().unwrap().status,
        "running"
    );
    assert!(!db
        .start_prompt_attempt(&second, &msg(&second, EXPIRE))
        .await
        .unwrap());
    assert!(db
        .claim_next_task(LATER, END, "peer")
        .await
        .unwrap()
        .is_none());
    let result = db.get_task(&first.id).await.unwrap().unwrap();
    assert_eq!(result.attempts, 2);
    assert!(result.needs_reconciliation());
    assert_eq!(
        db.event_page("s", Some(&first.id), -1)
            .await
            .unwrap()
            .iter()
            .filter(|e| e.event_type == "prompt.started")
            .count(),
        1
    );
}

/// Two runs in one session can be claimed together when they use different
/// threads (parallel lanes). If one becomes uncertain, the other must not be
/// allowed to send its prompt into a session the operator has not reconciled.
#[tokio::test]
async fn a_claimed_lane_does_not_dispatch_once_the_session_needs_reconciliation() {
    let store = SqliteStore::open_memory().unwrap();
    store.migrate().await.unwrap();
    session(&store, "lanes").await;
    for (id, thread) in [("lane-a", "thread-a"), ("lane-b", "thread-b")] {
        let mut task = task(id, "lanes");
        task.thread_id = Some(thread.into());
        store.enqueue_task(&task, None).await.unwrap();
    }
    let first = claim(&store, START, EXPIRE).await;
    assert_eq!(first.id, "lane-a");
    let second = claim(&store, START, EXPIRE).await;
    assert_eq!(second.id, "lane-b");
    assert!(store
        .start_prompt_attempt(&first, &msg(&first, START))
        .await
        .unwrap());

    // The dispatched lane times out with an unprovable external outcome.
    let mut failed = first.clone();
    failed.status = "failed".into();
    failed.last_error = Some("runtime timed out: Codex turn made no progress".into());
    failed.updated_at = LIVE.into();
    failed.completed_at = Some(LIVE.into());
    assert!(store
        .finish_claimed_task(&failed, None, None)
        .await
        .unwrap());
    assert!(store
        .get_task(&first.id)
        .await
        .unwrap()
        .unwrap()
        .needs_reconciliation());

    // The already-claimed lane keeps its lease but must not dispatch.
    assert!(!store
        .prepare_prompt_attempt(&second, &msg(&second, LIVE))
        .await
        .unwrap());
    assert_eq!(
        store.list_messages("lanes").await.unwrap().len(),
        1,
        "only the dispatched lane wrote a user message"
    );
    assert_eq!(
        store.get_task(&second.id).await.unwrap().unwrap().status,
        "running"
    );

    // And a new submission in the fenced session is refused outright.
    let later = task("lane-c", "lanes");
    assert!(matches!(
        store.enqueue_task(&later, None).await.unwrap_err(),
        PersistError::Conflict(_)
    ));
}

#[tokio::test]
async fn confirmed_provider_failure_preserves_error_and_does_not_fence_session() {
    let store = SqliteStore::open_memory().unwrap();
    store.migrate().await.unwrap();
    session(&store, "confirmed-fail").await;
    store
        .enqueue_task(&task("run-fail", "confirmed-fail"), None)
        .await
        .unwrap();
    let queued_followup = task("run-followup", "confirmed-fail");
    store.enqueue_task(&queued_followup, None).await.unwrap();

    let first = claim(&store, START, EXPIRE).await;
    assert_eq!(first.id, "run-fail");
    assert!(store
        .prepare_prompt_attempt(&first, &msg(&first, START))
        .await
        .unwrap());
    assert!(store
        .start_prompt_attempt(&first, &msg(&first, START))
        .await
        .unwrap());

    // Provider explicitly confirmed turn failure (e.g., Codex turn/completed status=failed).
    let provider_ev = cuemesh_core::EventRecord {
        id: "evt_provider_failed_1".into(),
        session_id: "confirmed-fail".into(),
        seq: 0,
        event_type: "prompt.provider_failed".into(),
        data: json!({
            "run_id": first.id,
            "provider": "codex-app-server",
            "status": "failed",
            "error": "model quota exceeded",
        }),
        created_at: LIVE.into(),
    };
    assert!(store
        .append_prompt_delta(&first, &provider_ev)
        .await
        .unwrap());

    let mut failed = first.clone();
    failed.status = "failed".into();
    failed.last_error = Some("model quota exceeded".into());
    failed.updated_at = LIVE.into();
    failed.completed_at = Some(LIVE.into());
    assert!(store
        .finish_claimed_task(&failed, None, None)
        .await
        .unwrap());

    let settled = store.get_task("run-fail").await.unwrap().unwrap();
    assert_eq!(settled.status, "failed");
    assert!(!settled.needs_reconciliation());
    assert_eq!(settled.last_error.as_deref(), Some("model quota exceeded"));

    // Queued follow-up must NOT be cancelled with blocked_by_uncertain_predecessor,
    // and new submissions must remain unblocked.
    let followup = store.get_task("run-followup").await.unwrap().unwrap();
    assert_eq!(followup.status, "queued");
    assert!(
        store
            .enqueue_task(&task("run-next", "confirmed-fail"), None)
            .await
            .unwrap()
            .1
    );
}

async fn verify_runtime_fallback_contract(store: &dyn Store) {
    session(store, "fb-clean").await;
    let mut first_run = task("run-fb-clean", "fb-clean");
    first_run.context = Some(json!({"runtime_fallback": {"runtimes": ["backup-a", "backup-b"]}}));
    store.enqueue_task(&first_run, None).await.unwrap();

    // Attempt 1 dispatches, then receives an explicit clean provider rejection
    // (zero tool/delta activity). Requeue onto backup-a must succeed, bump
    // lease_generation, fence the old worker, and let backup-a dispatch cleanly.
    let mut attempt1 = claim(store, START, EXPIRE).await;
    assert_eq!(attempt1.attempts, 1);
    assert!(store
        .start_prompt_attempt(&attempt1, &msg(&attempt1, START))
        .await
        .unwrap());
    let clean_reject = cuemesh_core::EventRecord {
        id: "evt_fb_clean_reject_1".into(),
        session_id: "fb-clean".into(),
        seq: 0,
        event_type: "prompt.provider_failed".into(),
        data: json!({
            "run_id": attempt1.id,
            "attempt": attempt1.attempts,
            "provider": "codex-app-server",
            "status": "rejected",
            "error": "quota exhausted"
        }),
        created_at: LIVE.into(),
    };
    assert!(store
        .append_prompt_delta(&attempt1, &clean_reject)
        .await
        .unwrap());

    let fallback_ctx = json!({
        "runtime_fallback": {"runtimes": ["backup-a", "backup-b"]},
        "original_runtime": "studio",
        "fallback_runtime": "backup-a",
        "runtime_fallback_reason": "quota_exhausted"
    });
    assert!(store
        .requeue_claimed_task(&attempt1, "backup-a", &fallback_ctx, None, LIVE)
        .await
        .unwrap());
    // Old lease generation is fenced immediately.
    assert!(!store.renew_task_lease(&attempt1, LIVE, END).await.unwrap());
    attempt1.status = "failed".into();
    attempt1.updated_at = LIVE.into();
    attempt1.completed_at = Some(LIVE.into());
    assert!(!store
        .finish_claimed_task(&attempt1, None, None)
        .await
        .unwrap());

    // Backup-a claims attempt 2 without recover_expired false-fencing attempt 1.
    let mut attempt2 = claim(store, LIVE, END).await;
    assert_eq!(attempt2.id, "run-fb-clean");
    assert_eq!(attempt2.agent_id, "backup-a");
    assert_eq!(attempt2.attempts, 2);
    assert_eq!(attempt2.lease_generation, attempt1.lease_generation + 2);
    assert!(store
        .prepare_prompt_attempt(&attempt2, &msg(&attempt2, LIVE))
        .await
        .unwrap());
    assert!(store
        .start_prompt_attempt(&attempt2, &msg(&attempt2, LIVE))
        .await
        .unwrap());
    let mut reply = msg(&attempt2, LATER);
    reply.id = "msg_run-fb-clean_assistant".into();
    reply.role = "assistant".into();
    attempt2.status = "completed".into();
    attempt2.updated_at = LATER.into();
    attempt2.completed_at = Some(LATER.into());
    assert!(store
        .finish_claimed_task(&attempt2, Some(&reply), None)
        .await
        .unwrap());
    let done = store.get_task("run-fb-clean").await.unwrap().unwrap();
    assert_eq!(done.status, "completed");
    assert_eq!(done.agent_id, "backup-a");
    assert_eq!(done.context.as_ref().unwrap()["original_runtime"], "studio");

    // Side-effecting attempt: once a tool event is recorded, requeue_claimed_task
    // refuses at the persistence boundary and parking preserves context + fence.
    session(store, "fb-parked").await;
    let mut dirty_run = task("run-fb-dirty", "fb-parked");
    dirty_run.context = Some(json!({"runtime_fallback": {"runtimes": ["backup-a"]}}));
    store.enqueue_task(&dirty_run, None).await.unwrap();
    let mut dirty = claim(store, START, EXPIRE).await;
    assert!(store
        .start_prompt_attempt(&dirty, &msg(&dirty, START))
        .await
        .unwrap());
    let tool_ev = cuemesh_core::EventRecord {
        id: "evt_fb_tool_1".into(),
        session_id: "fb-parked".into(),
        seq: 0,
        event_type: "prompt.tool.started".into(),
        data: json!({"run_id": dirty.id, "attempt": dirty.attempts, "tool_id": "t1"}),
        created_at: LIVE.into(),
    };
    let fail_ev = cuemesh_core::EventRecord {
        id: "evt_fb_fail_1".into(),
        session_id: "fb-parked".into(),
        seq: 0,
        event_type: "prompt.provider_failed".into(),
        data: json!({"run_id": dirty.id, "attempt": dirty.attempts, "error": "failed after tool"}),
        created_at: LIVE.into(),
    };
    assert!(store.append_prompt_delta(&dirty, &tool_ev).await.unwrap());
    assert!(store.append_prompt_delta(&dirty, &fail_ev).await.unwrap());
    assert!(!store
        .requeue_claimed_task(&dirty, "backup-a", &fallback_ctx, None, LIVE)
        .await
        .unwrap());

    dirty.status = "failed".into();
    dirty.last_error = Some(cuemesh_core::RECONCILIATION_REQUIRED_ERROR.into());
    dirty.context = Some(json!({
        "runtime_fallback": {"runtimes": ["backup-a"]},
        "original_runtime": "studio",
        "runtime_fallback_reason": "turn_failed",
        "runtime_fallback_status": "parked_for_reconciliation"
    }));
    dirty.updated_at = LIVE.into();
    dirty.completed_at = Some(LIVE.into());
    assert!(store.finish_claimed_task(&dirty, None, None).await.unwrap());
    let parked = store.get_task("run-fb-dirty").await.unwrap().unwrap();
    assert!(parked.needs_reconciliation());
    assert_eq!(
        parked.context.as_ref().unwrap()["runtime_fallback_status"],
        "parked_for_reconciliation"
    );
    assert_eq!(
        parked.context.as_ref().unwrap()["runtime_fallback_reason"],
        "turn_failed"
    );

    // `dcc.mcp.tool` side effect must also block requeue_claimed_task.
    session(store, "fb-dcc").await;
    let mut dcc_run = task("run-fb-dcc", "fb-dcc");
    dcc_run.context = Some(json!({"runtime_fallback": {"runtimes": ["backup-a"]}}));
    store.enqueue_task(&dcc_run, None).await.unwrap();
    let mut dcc_task = claim(store, START, EXPIRE).await;
    assert!(store
        .start_prompt_attempt(&dcc_task, &msg(&dcc_task, START))
        .await
        .unwrap());
    let dcc_ev = cuemesh_core::EventRecord {
        id: "evt_fb_dcc_1".into(),
        session_id: "fb-dcc".into(),
        seq: 0,
        event_type: "dcc.mcp.tool".into(),
        data: json!({"run_id": dcc_task.id, "tool": "create_node", "success": true}),
        created_at: LIVE.into(),
    };
    let dcc_fail = cuemesh_core::EventRecord {
        id: "evt_fb_dcc_fail".into(),
        session_id: "fb-dcc".into(),
        seq: 0,
        event_type: "prompt.provider_failed".into(),
        data: json!({"run_id": dcc_task.id, "attempt": dcc_task.attempts, "error": "after dcc"}),
        created_at: LIVE.into(),
    };
    assert!(store.append_prompt_delta(&dcc_task, &dcc_ev).await.unwrap());
    assert!(store
        .append_prompt_delta(&dcc_task, &dcc_fail)
        .await
        .unwrap());
    assert!(!store
        .requeue_claimed_task(&dcc_task, "backup-a", &fallback_ctx, None, LIVE)
        .await
        .unwrap());

    // Concurrent patch_task_context writes must survive finish_claimed_task.
    let reclaim = json!({"status": "deferred", "reason": "dirty"});
    store
        .patch_task_context(&dcc_task.id, "worktree_reclamation", &reclaim)
        .await
        .unwrap();
    dcc_task.status = "failed".into();
    dcc_task.last_error = Some(cuemesh_core::RECONCILIATION_REQUIRED_ERROR.into());
    dcc_task.updated_at = LIVE.into();
    dcc_task.completed_at = Some(LIVE.into());
    assert!(store
        .finish_claimed_task(&dcc_task, None, None)
        .await
        .unwrap());
    let finished_dcc = store.get_task("run-fb-dcc").await.unwrap().unwrap();
    assert_eq!(
        finished_dcc.context.as_ref().unwrap()["worktree_reclamation"],
        reclaim
    );
}

#[tokio::test]
async fn sqlite_runtime_fallback_requeue_and_side_effect_guard() {
    let store = SqliteStore::open_memory().unwrap();
    store.migrate().await.unwrap();
    verify_runtime_fallback_contract(&store).await;
}

#[tokio::test]
async fn undispatched_worktree_and_concurrent_existing_key_updates_are_preserved() {
    let store = SqliteStore::open_memory().unwrap();
    store.migrate().await.unwrap();

    // 1. Undispatched task owning a registered worktree must be rejected by requeue_claimed_task.
    session(&store, "fb-wt").await;
    let mut wt_run = task("run-fb-wt", "fb-wt");
    wt_run.context = Some(json!({"runtime_fallback": {"runtimes": ["backup-a"]}}));
    store.enqueue_task(&wt_run, None).await.unwrap();
    let wt_claimed = claim(&store, START, EXPIRE).await;
    let fallback_ctx = json!({
        "runtime_fallback": {"runtimes": ["backup-a"]},
        "original_runtime": "studio",
        "fallback_runtime": "backup-a",
        "runtime_fallback_reason": "offline",
        "runtime_fallback_status": "fallback_dispatched"
    });
    store
        .replace_settings(
            "task_worktrees",
            0,
            json!({
                "wt-1": { "task_id": wt_claimed.id, "checkout": "c", "worktree": "w", "delivery": "commit" }
            }),
        )
        .await
        .unwrap();
    assert!(
        !store
            .requeue_claimed_task(&wt_claimed, "backup-a", &fallback_ctx, None, LIVE)
            .await
            .unwrap(),
        "undispatched task owning a worktree must not requeue onto a fallback runtime"
    );

    // 2. Corrupted (non-object) or malformed-entry task_worktrees registry must fail closed.
    let (rev, _) = store.settings("task_worktrees").await.unwrap();
    store
        .replace_settings("task_worktrees", rev, json!(["corrupted"]))
        .await
        .unwrap();
    assert!(
        !store
            .requeue_claimed_task(&wt_claimed, "backup-a", &fallback_ctx, None, LIVE)
            .await
            .unwrap(),
        "corrupted task_worktrees registry must fail closed"
    );
    for malformed in [
        json!({ "wt-null": { "task_id": null } }),
        json!({ "wt-empty": { "task_id": "   " } }),
    ] {
        let (rev, _) = store.settings("task_worktrees").await.unwrap();
        store
            .replace_settings("task_worktrees", rev, malformed)
            .await
            .unwrap();
        assert!(
            !store
                .requeue_claimed_task(&wt_claimed, "backup-a", &fallback_ctx, None, LIVE)
                .await
                .unwrap(),
            "malformed task_worktrees entry must fail closed"
        );
    }

    // Restore valid empty ownership registry for the merge test.
    let (rev, _) = store.settings("task_worktrees").await.unwrap();
    store
        .replace_settings("task_worktrees", rev, json!({}))
        .await
        .unwrap();

    // 3. Concurrent patch updating an EXISTING key must survive both requeue and finish.
    session(&store, "fb-merge").await;
    let mut merge_run = task("run-fb-merge", "fb-merge");
    merge_run.context = Some(json!({
        "runtime_fallback": {"runtimes": ["backup-a"]},
        "worktree_reclamation": {"status": "deferred", "reason": "v1"},
        "external_resume": {"thread_id": "orig-1"}
    }));
    store.enqueue_task(&merge_run, None).await.unwrap();
    let mut claimed_merge = claim(&store, START, EXPIRE).await;
    let v2 = json!({"status": "deferred", "reason": "v2"});
    store
        .patch_task_context(&claimed_merge.id, "worktree_reclamation", &v2)
        .await
        .unwrap();
    let mut req_ctx = claimed_merge.context.clone().unwrap();
    let obj = req_ctx.as_object_mut().unwrap();
    obj.remove("external_resume");
    obj.insert("original_runtime".into(), json!("studio"));
    obj.insert("fallback_runtime".into(), json!("backup-a"));
    obj.insert("runtime_fallback_reason".into(), json!("offline"));
    obj.insert(
        "runtime_fallback_status".into(),
        json!("fallback_dispatched"),
    );
    assert!(store
        .requeue_claimed_task(&claimed_merge, "backup-a", &req_ctx, None, LIVE)
        .await
        .unwrap());
    let after_requeue = store.get_task("run-fb-merge").await.unwrap().unwrap();
    let after_requeue_ctx = after_requeue.context.as_ref().unwrap();
    assert_eq!(after_requeue_ctx["worktree_reclamation"], v2);
    assert!(
        after_requeue_ctx.get("external_resume").is_none(),
        "external_resume must be removed when switching away from original runtime"
    );

    // Worker finishes with a stale v1 snapshot after a concurrent v3 update.
    claimed_merge = claim(&store, LIVE, END).await;
    let v3 = json!({"status": "removed", "reason": "v3"});
    store
        .patch_task_context(&claimed_merge.id, "worktree_reclamation", &v3)
        .await
        .unwrap();
    claimed_merge.context.as_mut().unwrap()["worktree_reclamation"] =
        json!({"status": "deferred", "reason": "v1"});
    claimed_merge.context.as_mut().unwrap()["runtime_fallback_status"] =
        json!("parked_for_reconciliation");
    claimed_merge.status = "failed".into();
    claimed_merge.last_error = Some(cuemesh_core::RECONCILIATION_REQUIRED_ERROR.into());
    claimed_merge.updated_at = LATER.into();
    claimed_merge.completed_at = Some(LATER.into());
    assert!(store
        .finish_claimed_task(&claimed_merge, None, None)
        .await
        .unwrap());
    let after_finish = store.get_task("run-fb-merge").await.unwrap().unwrap();
    let after_finish_ctx = after_finish.context.as_ref().unwrap();
    assert_eq!(after_finish_ctx["worktree_reclamation"], v3);
    assert_eq!(
        after_finish_ctx["runtime_fallback_status"],
        "parked_for_reconciliation"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires an isolated disposable PostgreSQL database"]
async fn postgres_runtime_fallback_requeue_and_side_effect_guard() {
    let dsn = std::env::var("CUEMESH_TEST_POSTGRES_DSN").unwrap();
    let store = PostgresStore::open_with_pool_size(&dsn, 2).await.unwrap();
    store.migrate().await.unwrap();
    verify_runtime_fallback_contract(&store).await;
}
