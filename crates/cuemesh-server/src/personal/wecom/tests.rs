use super::*;

#[tokio::test]
async fn disconnected_socket_cannot_queue_a_late_reply_during_backoff() {
    let (_owner, shutdown) = tokio::sync::watch::channel(false);
    let window = ReplyWindow::new();
    let old = window.lease(&shutdown);
    let (sender, mut queue) = mpsc::unbounded_channel();
    let (release, result) = tokio::sync::oneshot::channel::<String>();
    let mut pending = Box::pin(queue_final_reply(&old, &sender, "req", "stream", async {
        result.await.unwrap()
    }));
    assert!(futures_util::poll!(&mut pending).is_pending());

    // Keep the old queue open deliberately. The lease must prevent admission.
    drop(window);
    let next = ReplyWindow::new();
    let current = next.lease(&shutdown);
    release.send("late".into()).unwrap();
    assert!(futures_util::poll!(&mut pending).is_ready());
    assert!(matches!(
        queue.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));

    queue_final_reply(&current, &sender, "req", "stream", async { "fresh".into() }).await;
    let frame = queue.try_recv().unwrap();
    assert_eq!(
        frame,
        wecom_stream_response_frame("req", "stream", "fresh", true)
    );
}

#[tokio::test]
async fn queued_final_frame_cannot_be_written_after_replacement() {
    let (stop, shutdown) = tokio::sync::watch::channel(false);
    let window = ReplyWindow::new();
    let lease = window.lease(&shutdown);
    let writes = std::cell::Cell::new(0);
    let mut writer = Box::pin(futures_util::sink::unfold((), |(), _frame: Message| {
        writes.set(writes.get() + 1);
        std::future::ready(Ok::<(), ()>(()))
    }));
    let progress = wecom_stream_response_frame("req", "stream", "working", false);
    let result = wecom_stream_response_frame("req", "stream", "complete", true);
    assert_eq!(write_reply(&lease, &mut writer, &progress).await, Ok(false));
    assert_eq!(write_reply(&lease, &mut writer, &result).await, Ok(true));
    stop.send_replace(true);
    assert_eq!(write_reply(&lease, &mut writer, &result).await, Err(()));
    assert_eq!(writes.get(), 2);
}

#[tokio::test]
async fn revocation_inside_ready_prevents_start_send() {
    use std::pin::Pin;
    use std::task::{Context, Poll};

    struct RevokeOnReady {
        stop: tokio::sync::watch::Sender<bool>,
        starts: usize,
    }

    impl futures_util::Sink<Message> for RevokeOnReady {
        type Error = ();

        fn poll_ready(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), ()>> {
            self.stop.send_replace(true);
            Poll::Ready(Ok(()))
        }

        fn start_send(mut self: Pin<&mut Self>, _: Message) -> Result<(), ()> {
            self.starts += 1;
            Ok(())
        }

        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), ()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_close(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), ()>> {
            Poll::Ready(Ok(()))
        }
    }

    let (stop, shutdown) = tokio::sync::watch::channel(false);
    let window = ReplyWindow::new();
    let lease = window.lease(&shutdown);
    let mut writer = RevokeOnReady { stop, starts: 0 };
    let frame = wecom_stream_response_frame("req", "stream", "late", true);
    assert_eq!(write_reply(&lease, &mut writer, &frame).await, Err(()));
    assert_eq!(writer.starts, 0);
}

#[tokio::test]
async fn failed_deletion_keeps_wecom_connector_running() {
    let (_tmp, state) = crate::personal::tests::pairing_test_state().await;
    let root = workspace_root(&state, "lead");
    ensure_workspace_dirs(&root).unwrap();
    fs::write(root.join("wecom_installations.json"), "[").unwrap();
    let id = Uuid::new_v4().to_string();
    let key = runtime_key("lead", &id);
    let registry = &state.personal_connectors.wecom;
    registry.with(|rows| {
        rows.insert(
            key.clone(),
            LiveWecomEntry {
                handle: tokio::spawn(std::future::pending()),
                status: WecomRuntimeStatus::default(),
                shutdown_tx: tokio::sync::watch::channel(false).0,
            },
        )
    });
    let result = delete_wecom_installation(State(state.clone()), Path(("lead".into(), id))).await;
    let entry = registry.with(|rows| rows.remove(&key).unwrap()).unwrap();
    assert!(result.is_err());
    assert!(!entry.handle.is_finished());
    assert_eq!(
        fs::read_to_string(root.join("wecom_installations.json")).unwrap(),
        "["
    );
    entry.handle.abort();
}
