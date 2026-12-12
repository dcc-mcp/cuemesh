//! Scope-specific lazy backfill, bounded to one service-wide background job.
//! The account and the source must both still exist at write and read time.
use super::{
    eligible_text,
    encoder::{configured, Encoder, BATCH, MODEL},
};
use crate::AppState;
use cuemesh_persist::history_embeddings::{HistoryEmbeddings, Neighbors, Selection};
use std::{sync::Arc, time::Duration};
use tokio::sync::Semaphore;

static BACKFILL: Semaphore = Semaphore::const_new(1);
static TERM_BACKFILL: Semaphore = Semaphore::const_new(1);

/// Limit concurrent index work across all accounts. Keep batches short so
/// a search never monopolizes the SQLite writer or keeps a closed store alive.
pub(crate) fn continue_terms(state: &AppState, scope: &Selection) {
    let Ok(permit) = TERM_BACKFILL.try_acquire() else {
        return;
    };
    let owner = Arc::downgrade(&state.scope);
    let registry = Arc::downgrade(&state.accounts);
    let scope = scope.clone();
    tokio::spawn(async move {
        let _permit = permit;
        for _ in 0..32 {
            tokio::time::sleep(Duration::from_millis(50)).await;
            let (Some(account), Some(registry)) = (owner.upgrade(), registry.upgrade()) else {
                break;
            };
            if account.account_id != crate::accounts::DEFAULT_ACCOUNT_ID
                && !registry.active_account_ids().contains(&account.account_id)
            {
                break;
            }
            let Some(index) = account.store.history_embeddings() else {
                break;
            };
            if !matches!(index.advance_terms(&scope).await, Ok(true)) {
                break;
            }
        }
    });
}

async fn index_once(
    index: &HistoryEmbeddings,
    scope: &Selection,
    encoder: &Encoder,
) -> Option<usize> {
    let rows = index.pending(scope, MODEL, BATCH).await.ok()?;
    if rows.is_empty() {
        return Some(0);
    }
    let texts = rows
        .iter()
        .filter_map(|row| eligible_text(&row.text))
        .collect::<Vec<_>>();
    let mut vectors = if texts.is_empty() {
        Vec::new()
    } else {
        encoder.passages(&texts).await?
    }
    .into_iter();
    let batch = rows
        .into_iter()
        .map(|row| {
            let vector = eligible_text(&row.text).and_then(|_| vectors.next());
            (row, vector)
        })
        .collect();
    index.store_batch(scope, MODEL, batch).await.ok()
}

/// An intentionally text-only scope has a complete lexical baseline. A worker
/// failure can fall back for live searches, but cannot establish that baseline
/// for an experiment.
pub(crate) enum Semantic {
    TextOnly,
    Page(Neighbors),
    Unavailable,
}

pub(crate) async fn neighbors(
    state: &AppState,
    scope: Selection,
    q: &str,
    limit: usize,
) -> Semantic {
    let (Some(encoder), Some(query), Some(index)) = (
        configured(),
        eligible_text(q),
        state.store.history_embeddings(),
    ) else {
        return Semantic::TextOnly;
    };
    lookup(state, scope, query, limit, encoder, index)
        .await
        .unwrap_or(Semantic::Unavailable)
}

async fn lookup(
    state: &AppState,
    scope: Selection,
    query: &str,
    limit: usize,
    encoder: &'static Encoder,
    index: HistoryEmbeddings,
) -> Option<Semantic> {
    index.prepare().await.ok()?;
    // An empty scope or one containing only suppressed records never starts
    // an encoder. This also lets a caller benefit from the current DB snapshot
    // while a previous backfill is still running.
    index_once(&index, &scope, encoder).await?;
    if !index.has_vectors(&scope, MODEL).await.ok()? {
        if index.pending(&scope, MODEL, 1).await.ok()?.is_empty() {
            return Some(Semantic::TextOnly);
        }
        return None;
    }
    let vector = encoder.query(query).await?;
    let page = index.nearest(&scope, MODEL, &vector, limit).await.ok()?;
    if page.pending > 0 {
        if let Ok(permit) = BACKFILL.try_acquire() {
            let owner = Arc::downgrade(&state.scope);
            let registry = Arc::downgrade(&state.accounts);
            let batches = page.pending.div_ceil(BATCH);
            tokio::spawn(async move {
                let _permit = permit;
                for _ in 0..batches {
                    tokio::time::sleep(Duration::from_millis(150)).await;
                    let (Some(account), Some(registry)) = (owner.upgrade(), registry.upgrade())
                    else {
                        break;
                    };
                    if account.account_id != crate::accounts::DEFAULT_ACCOUNT_ID
                        && !registry.active_account_ids().contains(&account.account_id)
                    {
                        break;
                    }
                    if !matches!(index_once(&index,&scope,encoder).await,Some(n) if n>0) {
                        break;
                    }
                }
            });
        }
    }
    Some(Semantic::Page(page))
}
