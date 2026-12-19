//! Each live attempt owns one slot until its terminal record is handed to the
//! writer. The same slot is used for success, failure and cancellation.
use super::{counter, AttemptMeta};
use crate::AppState;
use axum::http::StatusCode;
use cuemesh_core::{
    usage::{UsageDetails, UsageEntry},
    UsageRecord,
};
use cuemesh_persist::{now, Store};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, MutexGuard},
    time::Instant,
};
use tokio::sync::{mpsc, oneshot, watch};
use uuid::Uuid;

const CAPACITY: usize = 1024;
const UNAVAILABLE: StatusCode = StatusCode::SERVICE_UNAVAILABLE;
type Ack = oneshot::Sender<()>;
type PendingWrite = (Arc<dyn Store>, UsageEntry, Option<Ack>);

/// Admission happens before the network operation (including before consuming
/// a write approval). An unused reservation has no accounting side effect.
pub(crate) struct Reservation(mpsc::OwnedPermit<PendingWrite>);

struct Live {
    start: Instant,
    store: Arc<dyn Store>,
    entry: UsageEntry,
    slot: Reservation,
}

impl Live {
    fn submit(mut self, outcome: &str, ack: Option<Ack>) {
        self.entry.details.outcome = outcome.into();
        self.entry.details.latency_ms =
            Some(self.start.elapsed().as_millis().min(i64::MAX as u128) as i64);
        self.slot.0.send((self.store, self.entry, ack));
    }
}

struct Worker {
    sender: mpsc::Sender<PendingWrite>,
    drained: watch::Receiver<bool>,
}

impl Worker {
    fn spawn() -> Result<Self, StatusCode> {
        let (sender, rx) = mpsc::channel(CAPACITY);
        let (done, drained) = watch::channel(false);
        Self::run(rx, done)?;
        Ok(Self { sender, drained })
    }

    fn run(
        mut rx: mpsc::Receiver<PendingWrite>,
        done: watch::Sender<bool>,
    ) -> Result<(), StatusCode> {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|_| UNAVAILABLE)?;
        std::thread::Builder::new()
            .name("cuemesh-usage".into())
            .spawn(move || {
                let mut healthy = true;
                while let Some((store, entry, ack)) = rx.blocking_recv() {
                    // Runtime SQLite writes are synchronous. Keep them off Tokio's
                    // request workers, with no detached task per disconnect.
                    if rt.block_on(store.record_usage(entry)).is_err() {
                        healthy = false;
                        eprintln!("CueMesh usage persistence failed");
                    }
                    if let Some(ack) = ack {
                        let _ = ack.send(());
                    }
                }
                if healthy {
                    done.send_replace(true);
                }
            })
            .map_err(|_| UNAVAILABLE)?;
        Ok(())
    }
}

#[derive(Default)]
struct State {
    worker: Option<Worker>,
    closed: bool,
    drain: Option<watch::Receiver<bool>>,
    active: HashMap<Uuid, Live>,
}

#[derive(Default, Clone)]
pub(crate) struct Journal(Arc<Mutex<State>>);

impl Journal {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(|p| p.into_inner())
    }
    pub(crate) fn reserve(&self) -> Result<Reservation, StatusCode> {
        let mut state = self.lock();
        if state.closed {
            return Err(UNAVAILABLE);
        }
        if state.worker.is_none() {
            state.worker = Some(Worker::spawn()?);
        }
        let sender = state.worker.as_ref().expect("initialized").sender.clone();
        sender
            .try_reserve_owned()
            .map(Reservation)
            .map_err(|_| UNAVAILABLE)
    }

    /// Seal admission, finalize abandoned requests (even unpolled SSE bodies)
    /// and wait for the exact writer that received the terminal records.
    pub(crate) async fn shutdown(&self) -> std::io::Result<()> {
        let drain = {
            let mut state = self.lock();
            state.closed = true;
            if let Some(worker) = state.worker.take() {
                state.drain = Some(worker.drained);
                for (_, live) in state.active.drain() {
                    live.submit("cancelled", None);
                }
                drop(worker.sender);
            }
            state.drain.clone()
        };
        if let Some(mut rx) = drain {
            rx.wait_for(|done| *done)
                .await
                .map_err(|_| std::io::Error::other("usage writer failed before drain"))?;
        }
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn paused(capacity: usize) -> (Self, impl FnOnce()) {
        let (sender, rx) = mpsc::channel(capacity);
        let (done, drained) = watch::channel(false);
        let journal = Self::default();
        journal.lock().worker = Some(Worker { sender, drained });
        (journal, move || Worker::run(rx, done).unwrap())
    }
}

pub(crate) struct Attempt {
    journal: Journal,
    key: Uuid,
    id: String,
    active: bool,
}

impl Attempt {
    pub(crate) fn start(state: &AppState, m: AttemptMeta) -> Result<Self, StatusCode> {
        let slot = state.gateway.journal.reserve()?;
        Self::admit(state, m, slot)
    }
    pub(crate) fn admit(
        state: &AppState,
        m: AttemptMeta,
        slot: Reservation,
    ) -> Result<Self, StatusCode> {
        let journal = state.gateway.journal.clone();
        let key = Uuid::new_v4();
        let id = format!("attempt_{}", key.simple());
        let record = UsageRecord {
            id: id.clone(),
            session_id: m.session_id,
            agent_id: m.agent_id,
            provider: m.service.clone(),
            model: m.model,
            source: m.source,
            input_tokens: 0,
            output_tokens: 0,
            input_bytes: 0,
            output_bytes: 0,
            cost_micros: 0,
            created_at: now(),
            measurement: Default::default(),
        };
        let details = UsageDetails {
            app: m.app,
            tenant: m.tenant,
            workspace: m.workspace,
            route: m.route,
            service: m.service,
            run_id: m.run_id,
            origin: "gateway".into(),
            token_basis: "unavailable".into(),
            ..Default::default()
        };
        let live = Live {
            start: Instant::now(),
            store: state.store.clone(),
            entry: UsageEntry { record, details },
            slot,
        };
        {
            let mut inner = journal.lock();
            if inner.closed {
                return Err(UNAVAILABLE);
            }
            inner.active.insert(key, live);
        }
        Ok(Self {
            journal,
            key,
            id,
            active: true,
        })
    }
    pub(crate) fn id(&self) -> &str {
        &self.id
    }
    fn update(&mut self, f: impl FnOnce(&mut UsageEntry)) {
        if let Some(live) = self.journal.lock().active.get_mut(&self.key) {
            f(&mut live.entry)
        }
    }
    pub(crate) fn link(&mut self, session: &str, run: &str) {
        self.update(|entry| {
            entry.record.session_id = Some(session.to_owned());
            entry.details.run_id = Some(run.to_owned());
        });
    }
    fn take(&mut self) -> Option<Live> {
        if !std::mem::take(&mut self.active) {
            return None;
        }
        self.journal.lock().active.remove(&self.key)
    }
    pub(crate) fn discard(&mut self) {
        drop(self.take())
    }
    pub(crate) fn active(&self) -> bool {
        self.active
    }
    pub(crate) fn input_bytes(&mut self, n: usize) {
        self.update(|e| {
            e.record.input_bytes =
                (e.record.input_bytes + counter(n as u64)).min(super::MAX_COUNTER)
        });
    }
    pub(crate) fn output_bytes(&mut self, n: usize) {
        self.update(|e| {
            e.record.output_bytes =
                (e.record.output_bytes + counter(n as u64)).min(super::MAX_COUNTER)
        });
    }
    pub(crate) fn usage(&mut self, input: u64, output: u64, cost_micros: Option<u64>) {
        self.update(|e| {
            e.record.input_tokens = counter(input);
            e.record.output_tokens = counter(output);
            e.details.token_basis = "reported".into();
            if let Some(cost) = cost_micros {
                e.record.cost_micros = counter(cost);
                e.details.cost_known = true;
            }
        });
    }

    /// Submit synchronously. Dropping the acknowledgement cannot relabel a
    /// completed response as cancelled, or enqueue a second record.
    pub(crate) fn finish(mut self, success: bool) -> impl std::future::Future<Output = ()> {
        let (ack, rx) = oneshot::channel();
        if let Some(live) = self.take() {
            live.submit(if success { "success" } else { "error" }, Some(ack));
        }
        async move {
            let _ = rx.await;
        }
    }
}
impl Drop for Attempt {
    fn drop(&mut self) {
        if let Some(live) = self.take() {
            live.submit("cancelled", None);
        }
    }
}
