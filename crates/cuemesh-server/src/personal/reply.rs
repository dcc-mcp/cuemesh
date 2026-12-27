//! A reply belongs to one installation and one uninterrupted transport session.
use crate::{conversations, AppState, ServerError, TaskRecord};
use std::future::Future;
use tokio::sync::watch;

pub(super) type Shutdown = watch::Receiver<bool>;

pub(super) fn stopped(shutdown: &Shutdown) -> bool {
    *shutdown.borrow() || shutdown.has_changed().is_err()
}

/// Only the connector owns this sender. Dropping it invalidates every copy of
/// the lease, even when the same installation is immediately reconnected.
pub(super) struct ReplyWindow(watch::Sender<bool>);

impl ReplyWindow {
    pub(super) fn new() -> Self {
        Self(watch::channel(false).0)
    }

    pub(super) fn lease(&self, shutdown: &Shutdown) -> ReplyLease {
        ReplyLease {
            shutdown: shutdown.clone(),
            connection: self.0.subscribe(),
        }
    }
}

impl Drop for ReplyWindow {
    fn drop(&mut self) {
        self.0.send_replace(true);
    }
}

#[derive(Clone)]
pub(super) struct ReplyLease {
    pub(super) shutdown: Shutdown,
    connection: Shutdown,
}

impl ReplyLease {
    pub(super) fn active(&self) -> bool {
        !stopped(&self.shutdown) && !stopped(&self.connection)
    }

    /// No inbox marker exists during preparation. From the store call onward
    /// the task and its marker either commit together or both stay retryable.
    pub(super) async fn admit(
        &self,
        state: &AppState,
        agent: &str,
        install: &str,
        source: &str,
        event: &str,
        text: &str,
    ) -> Result<Option<TaskRecord>, ServerError> {
        let channel = format!("personal_{source}:{agent}:{install}");
        // Old deliveries must not depend on today's agent or session settings.
        // The write transaction still arbitrates concurrent first deliveries.
        if !self.active() || state.store.channel_event_exists(&channel, event).await? {
            return Ok(None);
        }
        let session = super::lanes::ensure_personal_session(state, agent).await?;
        let key = format!("personal-{source}:{install}:{event}");
        let request = conversations::prompt_request(text, source, Some(&key));
        let mut prepared =
            conversations::prepare_turn(state, &session, request, &Default::default()).await?;
        if !self.active() {
            return Ok(None);
        }
        prepared
            .bind_project_if_pending(state, Some(&key), &Default::default())
            .await?;
        let Some(task) = state
            .store
            .enqueue_channel_task(
                &channel,
                event,
                &prepared.task,
                (&key, &prepared.fingerprint),
                &prepared.provenance,
            )
            .await?
        else {
            return Ok(None);
        };
        state.scheduler_notify.notify_one();
        Ok(Some(task))
    }

    /// Linearize queue admission with both revocations. The callback must
    /// only enqueue or construct a future. Never hold watch guards over await.
    pub(super) fn start<T>(&self, handoff: impl FnOnce() -> T) -> Option<T> {
        let installation = self.shutdown.borrow();
        let connection = self.connection.borrow();
        if *installation || *connection || self.shutdown.has_changed().is_err() {
            return None;
        }
        Some(handoff())
    }

    /// Prefer revocation when it and the output are ready on the same poll.
    /// A fresh check between phases also covers revocation inside the first
    /// future's final poll. Do not even construct the delivery in that case.
    pub(super) async fn deliver<T, R>(
        &self,
        pending: impl Future<Output = T>,
        send: impl FnOnce(T) -> R,
    ) -> Option<R::Output>
    where
        R: Future,
    {
        let mut shutdown = self.shutdown.clone();
        let mut connection = self.connection.clone();
        tokio::select! {
            biased;
            _ = shutdown.wait_for(|stop| *stop) => None,
            _ = connection.changed() => None,
            result = async {
                let output = pending.await;
                let delivery = self.start(|| send(output))?;
                let result = delivery.await;
                self.active().then_some(result)
            } => result,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;
    use std::future::{pending, ready};
    use std::task::Poll;
    use tokio::sync::oneshot;

    #[tokio::test]
    async fn a_failed_provenance_write_leaves_the_event_and_task_retryable() {
        let home = tempfile::tempdir().unwrap();
        let path = home.path().join("admission.db");
        let store = cuemesh_persist::SqliteStore::open(&path).unwrap();
        let state = crate::personal::tests::pairing_state_with_store(home.path(), store).await;
        let raw = rusqlite::Connection::open(&path).unwrap();
        raw.execute_batch(
            "CREATE TRIGGER reject_binding BEFORE INSERT ON workspace_settings
             WHEN NEW.key = 'session_provenance:personal_lead'
             BEGIN SELECT RAISE(ABORT, 'binding unavailable'); END;",
        )
        .unwrap();
        let (_owner, shutdown) = watch::channel(false);
        let window = ReplyWindow::new();
        let lease = window.lease(&shutdown);
        let admit = || lease.admit(&state, "lead", "sample", "wechat", "one", "check");
        assert!(admit().await.is_err());
        assert!(state.store.list_tasks().await.unwrap().is_empty());
        raw.execute_batch("DROP TRIGGER reject_binding").unwrap();
        let task = admit().await.unwrap().unwrap();
        let binding = crate::session_provenance::get_provenance(&state, "personal_lead")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(binding.bound_at, task.created_at);
        assert!(admit().await.unwrap().is_none());
        assert_eq!(state.store.list_tasks().await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn duplicate_events_skip_closed_sessions_and_removed_agents() {
        let (_home, state) = crate::personal::tests::pairing_test_state().await;
        let (_owner, shutdown) = watch::channel(false);
        let window = ReplyWindow::new();
        let lease = window.lease(&shutdown);
        let mut session = crate::personal::lanes::ensure_personal_session(&state, "lead")
            .await
            .unwrap();
        session.status = "closed".into();
        session.closed_at = Some(crate::now());
        state.store.upsert_session(&session).await.unwrap();
        for (source, agent) in [("wechat", "lead"), ("wecom", "removed")] {
            let channel = format!("personal_{source}:{agent}:sample");
            assert!(state
                .store
                .remember_channel_event(&channel, "old")
                .await
                .unwrap());
            assert!(lease
                .admit(&state, agent, "sample", source, "old", "redelivery")
                .await
                .unwrap()
                .is_none());
            // A new delivery must still fail and remain retryable.
            assert!(lease
                .admit(&state, agent, "sample", source, "new", "fresh")
                .await
                .is_err());
            assert!(!state
                .store
                .channel_event_exists(&channel, "new")
                .await
                .unwrap());
        }
        assert!(state.store.list_tasks().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn replacing_the_poller_does_not_consume_an_unadmitted_event_or_duplicate_a_run() {
        let (_home, state) = crate::personal::tests::pairing_test_state().await;
        let (_owner, shutdown) = watch::channel(false);
        for source in ["wechat", "wecom"] {
            let first = ReplyWindow::new();
            let old = first.lease(&shutdown);
            assert!(old
                .admit(&state, "lead", "sample", source, "one", " ")
                .await
                .is_err());
            drop(first);
            assert!(old
                .admit(&state, "lead", "sample", source, "one", "old")
                .await
                .unwrap()
                .is_none());

            let second = ReplyWindow::new();
            let current = second.lease(&shutdown);
            let run = current
                .admit(&state, "lead", "sample", source, "one", "check")
                .await
                .unwrap()
                .unwrap();
            assert_eq!(run.source, source);
            assert_eq!(run.session_id.as_deref(), Some("personal_lead"));
            drop(second);

            let third = ReplyWindow::new();
            let retry = third.lease(&shutdown);
            assert!(retry
                .admit(&state, "lead", "sample", source, "one", "replay")
                .await
                .unwrap()
                .is_none());
            assert!(state.store.get_task(&run.id).await.unwrap().is_some());
        }
        assert_eq!(state.store.list_tasks().await.unwrap().len(), 2);
    }

    #[tokio::test]
    async fn stop_wins_when_the_result_and_revocation_are_both_ready() {
        let (stop, shutdown) = watch::channel(false);
        let window = ReplyWindow::new();
        let lease = window.lease(&shutdown);
        let (release, result) = oneshot::channel();
        let attempts = Cell::new(0);
        let mut reply = Box::pin(lease.deliver(result, |_| {
            attempts.set(attempts.get() + 1);
            ready(())
        }));
        assert!(futures_util::poll!(&mut reply).is_pending());
        stop.send_replace(true);
        release.send("late").unwrap();
        assert_eq!(futures_util::poll!(&mut reply), Poll::Ready(None));
        assert_eq!(attempts.get(), 0);
    }

    #[tokio::test]
    async fn dropped_owner_cancels_a_waiter_even_if_the_last_flag_was_false() {
        let (owner, shutdown) = watch::channel(false);
        let window = ReplyWindow::new();
        let lease = window.lease(&shutdown);
        let mut reply = Box::pin(lease.deliver(pending::<()>(), ready));
        assert!(futures_util::poll!(&mut reply).is_pending());
        drop(owner);
        assert_eq!(futures_util::poll!(&mut reply), Poll::Ready(None));
        assert!(!lease.active());
    }

    #[tokio::test]
    async fn revoke_inside_last_output_poll_prevents_handoff() {
        let (stop, shutdown) = watch::channel(false);
        let window = ReplyWindow::new();
        let lease = window.lease(&shutdown);
        let pending = async {
            stop.send_replace(true);
            "late"
        };
        let result = lease
            .deliver(pending, |_| -> std::future::Ready<()> {
                panic!("revoked output reached the sender")
            })
            .await;
        assert_eq!(result, None);
    }

    #[tokio::test]
    async fn disconnect_drops_an_in_flight_wait_without_crediting_success() {
        let (_owner, shutdown) = watch::channel(false);
        let window = ReplyWindow::new();
        let lease = window.lease(&shutdown);
        let (ack, result) = oneshot::channel::<()>();
        let mut reply = Box::pin(lease.deliver(ready(()), |_| result));
        assert!(futures_util::poll!(&mut reply).is_pending());
        drop(window);
        assert!(matches!(futures_util::poll!(&mut reply), Poll::Ready(None)));
        assert!(ack.is_closed());
    }
}
