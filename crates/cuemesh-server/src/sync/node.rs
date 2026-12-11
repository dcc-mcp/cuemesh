//! The node loop: backfill step, push one batch, pull one batch. It runs
//! beside request handling and never blocks or fails a local write. Every
//! outcome is recorded as a stable code in the store; the credential is
//! never logged, and the client never follows redirects.
use super::config::{HubTarget, NodeToken};
use super::*;
use cuemesh_persist::{SyncChangePage, SyncPushOutcome, SyncRecord, SyncResult};
use serde::de::DeserializeOwned;
use std::collections::HashSet;

const BATCH: usize = 100;
const BACKFILL_STEP: usize = 200;
/// Request-body budget, below the hub's 1 MiB limit to leave room for framing.
const PUSH_BUDGET: usize = 1024 * 1024 - 4 * 1024;
const MAX_RESPONSE: usize = 8 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Fault {
    /// Transient: back off and retry the same batch.
    Retry(&'static str),
    /// Terminal: identity or lineage no longer matches; stop syncing.
    Stop(&'static str),
}

impl Fault {
    fn code(self) -> &'static str {
        match self {
            Self::Retry(code) | Self::Stop(code) => code,
        }
    }
}

fn store_fault(error: PersistError) -> Fault {
    match error {
        PersistError::Conflict("hub_lineage_changed") => Fault::Stop("hub_lineage_changed"),
        _ => Fault::Retry("store_failed"),
    }
}

pub(super) fn client(hub: &HubTarget) -> reqwest::Result<reqwest::Client> {
    let mut builder = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(10))
        .timeout(Duration::from_secs(30))
        .user_agent(concat!("cuemesh-sync/", env!("CARGO_PKG_VERSION")));
    if hub.is_loopback() {
        builder = builder.no_proxy();
    }
    builder.build()
}

pub(super) fn spawn(
    state: AppState,
    hub: HubTarget,
    token: NodeToken,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(run(state, hub, token))
}

async fn run(state: AppState, hub: HubTarget, token: NodeToken) {
    // Never fall back to a default client: it would follow redirects.
    let Ok(client) = client(&hub) else {
        let _ = state.store.set_sync_error("client_failed").await;
        eprintln!("CueMesh sync stopped: client_failed");
        return;
    };
    let notify = state.sync.notify();
    let (poll, max) = (state.sync.poll, state.sync.backoff_max);
    let mut backoff = poll;
    let mut last: Option<&'static str> = None;
    loop {
        match cycle(&state, &client, &hub, &token).await {
            Ok(more) => {
                let _ = state.store.set_sync_success(&now()).await;
                if last.take().is_some() {
                    eprintln!("CueMesh sync recovered");
                }
                backoff = poll;
                if more {
                    tokio::task::yield_now().await;
                    continue;
                }
                tokio::select! {
                    _ = notify.notified() => {}
                    _ = tokio::time::sleep(poll) => {}
                }
            }
            Err(fault) => {
                let _ = state.store.set_sync_error(fault.code()).await;
                if last != Some(fault.code()) {
                    eprintln!("CueMesh sync degraded: {}", fault.code());
                    last = Some(fault.code());
                }
                if let Fault::Stop(_) = fault {
                    eprintln!("CueMesh sync stopped: {}", fault.code());
                    return;
                }
                // Local writes do not shorten a backoff; they would hammer a
                // failing hub. The pending outbox is retried with the same seqs.
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(max);
            }
        }
    }
}

fn classify(status: reqwest::StatusCode) -> Fault {
    match status.as_u16() {
        401 | 403 => Fault::Retry("unauthorized"),
        500..=599 => Fault::Retry("hub_error"),
        _ => Fault::Retry("hub_rejected"),
    }
}

async fn read_json<T: DeserializeOwned>(mut response: reqwest::Response) -> Result<T, Fault> {
    if response
        .content_length()
        .is_some_and(|len| len > MAX_RESPONSE as u64)
    {
        return Err(Fault::Retry("invalid_response"));
    }
    let mut body = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| Fault::Retry("hub_unreachable"))?
    {
        if body.len() + chunk.len() > MAX_RESPONSE {
            return Err(Fault::Retry("invalid_response"));
        }
        body.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&body).map_err(|_| Fault::Retry("invalid_response"))
}

async fn send(request: reqwest::RequestBuilder) -> Result<reqwest::Response, Fault> {
    request
        .send()
        .await
        .map_err(|_| Fault::Retry("hub_unreachable"))
}

#[derive(Deserialize)]
struct Hello {
    node_id: String,
    hub_lineage: String,
}

/// One pass. Returns whether more work is immediately available.
pub(super) async fn cycle(
    state: &AppState,
    client: &reqwest::Client,
    hub: &HubTarget,
    token: &NodeToken,
) -> Result<bool, Fault> {
    let store = &state.store;
    let identity = store.sync_identity().await.map_err(store_fault)?;

    // Backfill is local-only (resumable; overlaps safely with live capture),
    // so pre-existing data reaches the outbox even while the hub is offline.
    let backfill_done = store
        .backfill_step(BACKFILL_STEP)
        .await
        .map_err(store_fault)?;

    // 1. Identity: the credential must be bound to this database's node ID,
    //    and the hub must still be the lineage we first learned.
    let response = send(
        client
            .get(hub.endpoint("/api/v1/sync/hub/hello"))
            .bearer_auth(token.expose()),
    )
    .await?;
    if !response.status().is_success() {
        return Err(classify(response.status()));
    }
    let hello: Hello = read_json(response).await?;
    if hello.hub_lineage.is_empty() || hello.hub_lineage.len() > 128 {
        return Err(Fault::Retry("invalid_response"));
    }
    if hello.node_id != identity.node_id {
        return Err(Fault::Stop("node_mismatch"));
    }
    store
        .bind_hub_lineage(&hello.hub_lineage)
        .await
        .map_err(store_fault)?;

    // 3. Push one batch.
    let status = store.sync_status().await.map_err(store_fault)?;
    let pending = store
        .outbox_batch(status.pushed_through, BATCH)
        .await
        .map_err(store_fault)?;
    let mut more_push = pending.len() == BATCH;
    let batch = budget(&pending);
    if batch.len() < pending.len() {
        more_push = true;
    }
    if batch.is_empty() {
        if let Some(first) = pending.first() {
            // Too large to ever send: acknowledge it as rejected so it is
            // visible locally and never wedges the outbox.
            let result = SyncResult {
                origin_seq: first.origin_seq,
                status: "rejected".into(),
                code: Some("record_too_large".into()),
                hub_revision: None,
                current: None,
            };
            store
                .ack_outbox(first.origin_seq, &[result])
                .await
                .map_err(store_fault)?;
            more_push = true;
        }
    } else {
        push(state, client, hub, token, batch).await?;
    }

    // 4. Pull one batch.
    let response = send(
        client
            .get(hub.endpoint("/api/v1/sync/hub/changes"))
            .query(&[
                ("after", status.pull_after.to_string()),
                ("limit", BATCH.to_string()),
            ])
            .bearer_auth(token.expose()),
    )
    .await?;
    if !response.status().is_success() {
        return Err(classify(response.status()));
    }
    let page: SyncChangePage = read_json(response).await?;
    if page.next_after < status.pull_after
        || page.changes.len() > BATCH
        || page
            .changes
            .iter()
            .any(|c| c.seq <= status.pull_after || c.seq > page.next_after)
    {
        return Err(Fault::Retry("invalid_response"));
    }
    store
        .node_apply_changes(&page.changes, page.next_after)
        .await
        .map_err(store_fault)?;
    Ok(!backfill_done || more_push || page.has_more)
}

/// The longest prefix whose JSON body fits the hub's request limit.
pub(super) fn budget(records: &[SyncRecord]) -> &[SyncRecord] {
    let mut size = r#"{"records":[]}"#.len();
    for (index, record) in records.iter().enumerate() {
        let len = serde_json::to_vec(record)
            .map(|v| v.len())
            .unwrap_or(usize::MAX);
        size = size.saturating_add(len).saturating_add(1);
        if size > PUSH_BUDGET {
            return &records[..index];
        }
    }
    records
}

async fn push(
    state: &AppState,
    client: &reqwest::Client,
    hub: &HubTarget,
    token: &NodeToken,
    batch: &[SyncRecord],
) -> Result<(), Fault> {
    let response = send(
        client
            .post(hub.endpoint("/api/v1/sync/hub/push"))
            .bearer_auth(token.expose())
            .json(&json!({ "records": batch })),
    )
    .await?;
    let status = response.status();
    if status == reqwest::StatusCode::CONFLICT {
        let body: Value = read_json(response).await.unwrap_or(Value::Null);
        if body["error"] == "node_lineage_mismatch" {
            return Err(Fault::Stop("node_lineage_mismatch"));
        }
        return Err(Fault::Retry("hub_rejected"));
    }
    if !status.is_success() {
        return Err(classify(status));
    }
    let mut outcome: SyncPushOutcome = read_json(response).await?;
    // Never let a response acknowledge rows that were not in this request:
    // ack_outbox deletes every local row up to acked_through.
    let first = batch.first().map_or(0, |r| r.origin_seq);
    let last = batch.last().map_or(0, |r| r.origin_seq);
    let sent: HashSet<i64> = batch.iter().map(|r| r.origin_seq).collect();
    // acked_through must advance into this batch (no silent no-progress loop).
    if outcome.acked_through > last
        || outcome.acked_through < first
        || outcome.results.iter().any(|r| {
            !sent.contains(&r.origin_seq) || r.code.as_ref().is_some_and(|c| c.len() > 128)
        })
    {
        return Err(Fault::Retry("invalid_response"));
    }
    // Results beyond the acknowledged prefix are retried later, not stored.
    let through = outcome.acked_through;
    outcome.results.retain(|r| r.origin_seq <= through);
    state
        .store
        .ack_outbox(through, &outcome.results)
        .await
        .map_err(store_fault)?;
    Ok(())
}
