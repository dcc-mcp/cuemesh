use super::*;
use cuemesh_core::Directory;
use cuemesh_core::SessionRecord;
use cuemesh_manifest::{ManifestSet, TeamManifest};
use cuemesh_persist::{SqliteStore, Store};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

async fn fixture() -> AppState {
    let store = Arc::new(SqliteStore::open_memory().unwrap());
    store.migrate().await.unwrap();
    store
        .upsert_session(&SessionRecord {
            id: "session".into(),
            agent_id: "agent".into(),
            status: "active".into(),
            created_at: now(),
            updated_at: now(),
            closed_at: None,
        })
        .await
        .unwrap();
    AppState::new(
        Directory::new(ManifestSet {
            team: TeamManifest::default(),
            files: vec![],
        }),
        store,
        "local",
        "127.0.0.1:7474",
        None,
    )
    .unwrap()
}

#[tokio::test]
async fn live_idle_sse_reads_once_then_wakes_on_commit_and_releases_on_disconnect() {
    let state = fixture().await;
    let topics = state.store.event_topics().unwrap();
    let reads = Arc::new(AtomicUsize::new(0));
    let counter = reads.clone();
    let mut stream = subscribe_with_reads(state.clone(), "session".into(), None, -1, move || {
        counter.fetch_add(1, Ordering::SeqCst);
    });
    assert!(
        tokio::time::timeout(Duration::from_millis(650), stream.next())
            .await
            .is_err()
    );
    // The old 200 ms loop performed at least four reads over the same idle window.
    assert_eq!(reads.load(Ordering::SeqCst), 1);
    assert_eq!(topics.viewers(), 1);
    state
        .store
        .append_event(&EventRecord {
            id: "event".into(),
            session_id: "session".into(),
            seq: 0,
            event_type: "prompt.delta".into(),
            data: json!({"run_id": "run", "delta": "hello"}),
            created_at: now(),
        })
        .await
        .unwrap();
    let event = tokio::time::timeout(Duration::from_secs(1), stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(event.id, "event");
    assert_eq!(event.seq, 0);
    drop(stream);
    tokio::time::timeout(Duration::from_secs(1), async {
        while topics.viewers() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    // Reconnect from the durable cursor without depending on a previous viewer.
    let mut replay = subscribe(state, "session".into(), None, -1);
    assert_eq!(replay.next().await.unwrap().unwrap().id, "event");
}

#[tokio::test]
async fn live_artifact_runtime_never_fans_out_to_other_subjects_or_catalog() {
    let state = fixture().await;
    let mut first = state.subscribe_artifact_runtime_events("one");
    let mut other = state.subscribe_artifact_runtime_events("two");
    let mut catalog = state.subscribe_artifact_events(None);
    state.broadcast_artifact_runtime_event("one", json!({"kind": "log"}));
    assert_eq!(first.recv().await.unwrap()["kind"], "log");
    assert!(
        tokio::time::timeout(Duration::from_millis(20), other.recv())
            .await
            .is_err()
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(20), catalog.recv())
            .await
            .is_err()
    );
    state.broadcast_artifact_event(json!({"artifact_id": "two", "kind": "artifact_updated"}));
    assert_eq!(other.recv().await.unwrap()["kind"], "artifact_updated");
    assert_eq!(catalog.recv().await.unwrap()["kind"], "artifact_updated");
    assert!(
        tokio::time::timeout(Duration::from_millis(20), first.recv())
            .await
            .is_err()
    );
    drop((first, other, catalog));
    assert_eq!(state.artifact_topics.viewers(), 0);
}
