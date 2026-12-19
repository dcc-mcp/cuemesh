use super::*;
use crate::{turns, RelationalStore, Store};
use cuemesh_core::{EventRecord, SessionRecord};
use serde_json::json;

#[tokio::test]
async fn live_topics_retain_release_and_isolate_viewers() {
    let topics = Topics::default();
    let mut first = topics.subscribe("one".into());
    let second = topics.subscribe("one".into());
    let mut other = topics.subscribe("two".into());
    assert_eq!(topics.viewers(), 3);
    topics.publish("one", 7);
    assert_eq!(first.recv().await.unwrap(), 7);
    assert!(other.receiver.try_recv().is_err());
    drop(first);
    assert_eq!(topics.viewers(), 2);
    drop(second);
    assert!(!topics.inner.lock().unwrap().contains_key("one"));
    drop(other);
    topics.publish("unobserved", 9);
    assert!(topics.inner.lock().unwrap().is_empty());
}

#[tokio::test]
async fn live_notifications_only_follow_commits_and_target_the_matching_run() {
    let store = RelationalStore::open_memory().unwrap();
    store.migrate().await.unwrap();
    store
        .upsert_session(&SessionRecord {
            id: "session".into(),
            agent_id: "agent".into(),
            status: "active".into(),
            created_at: "2026-01-01T00:00:00Z".into(),
            updated_at: "2026-01-01T00:00:00Z".into(),
            closed_at: None,
        })
        .await
        .unwrap();
    let topics = store.event_topics().unwrap();
    let mut session = topics.subscribe(event_topic("session", None));
    let mut run = topics.subscribe(event_topic("session", Some("run")));
    let mut other = topics.subscribe(event_topic("session", Some("other")));
    let event = EventRecord {
        id: "event".into(),
        session_id: "session".into(),
        seq: 0,
        event_type: "prompt.delta".into(),
        data: json!({"run_id": "run", "delta": "hello"}),
        created_at: "2026-01-01T00:00:00Z".into(),
    };
    {
        let connection = store.connection().unwrap();
        let transaction = connection.begin(true).unwrap();
        turns::write_event(&transaction, &event).unwrap();
        assert!(session.receiver.try_recv().is_err());
        // Dropping the transaction rolls it back and discards its notifications.
    }
    assert!(session.receiver.try_recv().is_err());
    {
        let connection = store.connection().unwrap();
        let transaction = connection.begin(true).unwrap();
        turns::write_event(&transaction, &event).unwrap();
        assert!(session.receiver.try_recv().is_err());
        transaction.commit().unwrap();
    }
    session.recv().await.unwrap();
    run.recv().await.unwrap();
    assert!(other.receiver.try_recv().is_err());
    assert_eq!(
        store
            .event_page("session", Some("run"), -1)
            .await
            .unwrap()
            .len(),
        1
    );
    assert!(store
        .event_page("session", Some("other"), -1)
        .await
        .unwrap()
        .is_empty());
    // A failed append cannot manufacture a wakeup.
    assert!(store.append_event(&event).await.is_err());
    assert!(session.receiver.try_recv().is_err());
}

#[test]
fn live_keepalive_backs_off_under_viewer_load() {
    let topics = Topics::<()>::default();
    let mut subscriptions = Vec::new();
    assert_eq!(topics.keepalive().as_secs(), 15);
    for _ in 0..256 {
        subscriptions.push(topics.subscribe("busy".into()));
    }
    assert_eq!(topics.keepalive().as_secs(), 60);
    subscriptions.truncate(64);
    assert_eq!(topics.keepalive().as_secs(), 30);
    subscriptions.clear();
    assert_eq!(topics.keepalive().as_secs(), 15);
}
