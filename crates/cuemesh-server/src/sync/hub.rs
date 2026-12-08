//! The hub side: three routes for node credentials only. A node presents one
//! random `cm_node_` bearer whose SHA-256 the operator pinned to exactly one
//! node ID in `CUEMESH_SYNC_NODES_FILE`. The file is re-read (bounded) on every
//! request; replacing it atomically revokes. A malformed file or duplicated
//! digest fails closed. Owner tokens, relay tokens and cookies grant nothing.
use super::*;
use axum::body::Body;
use axum::Extension;
use cuemesh_persist::{SyncChangePage, SyncPushOutcome, SyncRecord};
use sha2::Digest;
use std::collections::HashSet;
use subtle::ConstantTimeEq;
use tokio::io::AsyncReadExt;

pub(super) const MAX_PUSH_BODY: usize = 1024 * 1024;
pub(super) const MAX_RECORDS: usize = 100;
const MAX_NODES_FILE: usize = 256 * 1024;

fn bearer(value: &str) -> Option<&str> {
    let (scheme, token) = value.split_once(' ')?;
    scheme.eq_ignore_ascii_case("bearer").then(|| token.trim())
}

/// Reserve the node prefix on every route outside the hub routes (relay
/// tokens are reserved separately), including tokenless loopback and browser
/// auth. A second header or cookie cannot turn a node credential into an owner.
pub(crate) async fn reject_node_credentials(request: Request<Body>, next: Next) -> Response {
    let headers = request.headers();
    let scoped = headers
        .get_all(header::AUTHORIZATION)
        .iter()
        .filter_map(|v| v.to_str().ok().and_then(bearer))
        .chain(
            headers
                .get_all("x-cuemesh-token")
                .iter()
                .filter_map(|v| v.to_str().ok()),
        )
        .any(|t| t.starts_with(NODE_PREFIX));
    if scoped {
        ServerError::Unauthorized.into_response()
    } else {
        next.run(request).await
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Grant {
    node_id: String,
    token_sha256: String,
}

fn canonical_node_id(value: &str) -> bool {
    Uuid::parse_str(value).is_ok_and(|id| id.hyphenated().to_string() == value)
}

/// Resolve a digest to its bound node ID. Never logs or caches the document.
async fn bound_node(path: &std::path::Path, digest: &[u8; 32]) -> Result<String, ServerError> {
    let fail = || ServerError::Unauthorized;
    let metadata = tokio::fs::metadata(path).await.map_err(|_| fail())?;
    if !metadata.is_file() || metadata.len() > MAX_NODES_FILE as u64 {
        return Err(fail());
    }
    let mut data = Vec::with_capacity(metadata.len() as usize);
    tokio::fs::File::open(path)
        .await
        .map_err(|_| fail())?
        .take(MAX_NODES_FILE as u64 + 1)
        .read_to_end(&mut data)
        .await
        .map_err(|_| fail())?;
    if data.len() > MAX_NODES_FILE {
        return Err(fail());
    }
    let grants: Vec<Grant> = serde_json::from_slice(&data).map_err(|_| fail())?;
    let mut used = HashSet::new();
    let mut matched = None;
    for row in grants {
        let mut hash = [0u8; 32];
        if !canonical_node_id(&row.node_id)
            || row.token_sha256.len() != 64
            || row.token_sha256.bytes().any(|b| b.is_ascii_uppercase())
            || hex::decode_to_slice(&row.token_sha256, &mut hash).is_err()
            || !used.insert(hash)
        {
            return Err(fail());
        }
        if bool::from(hash.ct_eq(digest)) {
            matched = Some(row.node_id);
        }
    }
    matched.ok_or_else(fail)
}

/// The authenticated node, inserted by [`guard`].
#[derive(Clone)]
pub(super) struct NodeId(pub(super) String);

fn node_digest(headers: &HeaderMap) -> Result<[u8; 32], ServerError> {
    // Exactly one Authorization header, and no second credential channel.
    if headers.contains_key("x-cuemesh-token") {
        return Err(ServerError::Unauthorized);
    }
    let mut values = headers.get_all(header::AUTHORIZATION).iter();
    let value = values.next().ok_or(ServerError::Unauthorized)?;
    if values.next().is_some() {
        return Err(ServerError::Unauthorized);
    }
    let token = value
        .to_str()
        .ok()
        .and_then(bearer)
        .ok_or(ServerError::Unauthorized)?;
    if !super::config::well_formed_node_token(token) {
        return Err(ServerError::Unauthorized);
    }
    Ok(Sha256::digest(token.as_bytes()).into())
}

pub(super) async fn guard(
    State(state): State<AppState>,
    mut request: Request<Body>,
    next: Next,
) -> Response {
    let Some(path) = state.sync.nodes_file() else {
        // Not a hub: indistinguishable from an unknown route for a node.
        return ServerError::NotFound("sync hub is not enabled".into()).into_response();
    };
    let node = match node_digest(request.headers()) {
        Ok(digest) => bound_node(path, &digest).await,
        Err(error) => Err(error),
    };
    match node {
        Ok(node) => {
            request.extensions_mut().insert(NodeId(node));
            let response = next.run(request).await;
            no_store(response).await
        }
        Err(error) => no_store(error.into_response()).await,
    }
}

pub(super) async fn hello(
    State(state): State<AppState>,
    Extension(NodeId(node_id)): Extension<NodeId>,
) -> Result<Json<Value>, ServerError> {
    let identity = state.store.sync_identity().await?;
    Ok(Json(
        json!({ "node_id": node_id, "hub_lineage": identity.node_id }),
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PushBody {
    records: Vec<SyncRecord>,
}

pub(super) fn validate_batch(records: &[SyncRecord]) -> Result<(), ServerError> {
    if records.len() > MAX_RECORDS {
        return Err(ServerError::InvalidRequest(format!(
            "a push carries at most {MAX_RECORDS} records"
        )));
    }
    let mut previous = 0;
    for record in records {
        if record.origin_seq <= previous {
            return Err(ServerError::InvalidRequest(
                "origin_seq must be positive and strictly increasing".into(),
            ));
        }
        previous = record.origin_seq;
        if record.kind.is_empty()
            || record.kind.len() > 64
            || record.key.is_empty()
            || record.key.len() > 1024
            || record.key.contains('\0')
        {
            return Err(ServerError::InvalidRequest("invalid sync record".into()));
        }
    }
    Ok(())
}

pub(super) async fn push(
    State(state): State<AppState>,
    Extension(NodeId(node_id)): Extension<NodeId>,
    Json(PushBody { records }): Json<PushBody>,
) -> Result<Json<SyncPushOutcome>, ServerError> {
    validate_batch(&records)?;
    // Conflict("node_lineage_mismatch") becomes 409 for the whole batch.
    Ok(Json(state.store.hub_apply_push(&node_id, &records).await?))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ChangesQuery {
    after: Option<i64>,
    limit: Option<usize>,
}

pub(super) async fn changes(
    State(state): State<AppState>,
    Extension(NodeId(node_id)): Extension<NodeId>,
    Query(query): Query<ChangesQuery>,
) -> Result<Json<SyncChangePage>, ServerError> {
    let after = query.after.unwrap_or(0);
    let limit = query.limit.unwrap_or(MAX_RECORDS);
    if after < 0 || !(1..=MAX_RECORDS).contains(&limit) {
        return Err(ServerError::InvalidRequest(format!(
            "after must be non-negative and limit 1 to {MAX_RECORDS}"
        )));
    }
    Ok(Json(state.store.hub_changes(after, limit, &node_id).await?))
}
