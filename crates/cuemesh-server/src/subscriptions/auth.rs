//! The ordinary owner API never interprets relay grants. A relay presents one
//! random bearer whose digest the operator pinned to one immutable revision and
//! consumer. Only the local operator selects the file; requests name no secret,
//! filesystem location, endpoint or callback. Replace the file atomically to revoke.
use super::*;
use axum::body::Body;
use sha2::Digest;
use std::{collections::HashSet, path::Path as FilePath};
use subtle::ConstantTimeEq;
use tokio::io::AsyncReadExt;

pub(crate) const RELAY_PREFIX: &str = "cm_sub_";
const MAX_FILE: usize = 64 * 1024;

fn bearer(value: &str) -> Option<&str> {
    let (scheme, token) = value.split_once(' ')?;
    scheme.eq_ignore_ascii_case("bearer").then(|| token.trim())
}

/// Reserve the relay prefix on the entire *other* router, including tokenless
/// loopback and browser auth. Even a second header or cookie cannot elevate it.
pub(crate) async fn reject_relay_credentials(request: Request<Body>, next: Next) -> Response {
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
        .any(|t| t.starts_with(RELAY_PREFIX));
    if scoped {
        ServerError::Unauthorized.into_response()
    } else {
        next.run(request).await
    }
}

fn segment(value: &str) -> bool {
    (1..=64).contains(&value.len())
        && !matches!(value, "." | "..")
        && value
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_' | b'.'))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Grant {
    subscription_id: String,
    revision: i64,
    consumer: String,
    token_sha256: String,
}

/// Read a bounded regular file, on demand. Do not log malformed documents or
/// cache a grant after a failed read. A duplicated digest invalidates the file.
async fn grant_revision(
    path: &FilePath,
    digest: &[u8; 32],
    id: &str,
    consumer: &str,
) -> Result<i64, ServerError> {
    let fail = || ServerError::Unauthorized;
    let metadata = tokio::fs::metadata(path).await.map_err(|_| fail())?;
    if !metadata.is_file() || metadata.len() > MAX_FILE as u64 {
        return Err(fail());
    }
    let mut data = Vec::with_capacity(metadata.len() as usize);
    tokio::fs::File::open(path)
        .await
        .map_err(|_| fail())?
        .take(MAX_FILE as u64 + 1)
        .read_to_end(&mut data)
        .await
        .map_err(|_| fail())?;
    if data.len() > MAX_FILE {
        return Err(fail());
    }
    let grants: Vec<Grant> = serde_json::from_slice(&data).map_err(|_| fail())?;
    let mut used = HashSet::new();
    let mut matched = Err(fail());
    for row in grants {
        let mut hash = [0u8; 32];
        if !segment(&row.subscription_id)
            || !segment(&row.consumer)
            || row.revision <= 0
            || row.token_sha256.bytes().any(|b| b.is_ascii_uppercase())
            || hex::decode_to_slice(&row.token_sha256, &mut hash).is_err()
            || !used.insert(hash)
        {
            return Err(fail());
        }
        if bool::from(hash.ct_eq(digest)) {
            matched = if id == row.subscription_id && consumer == row.consumer {
                Ok(row.revision)
            } else {
                Err(ServerError::Forbidden)
            };
        }
    }
    matched
}

#[derive(Clone)]
pub(super) enum Identity {
    Owner(HeaderMap),
    Relay([u8; 32]),
}

fn single<'a>(headers: &'a HeaderMap, name: &str) -> Result<Option<&'a str>, ServerError> {
    let mut values = headers.get_all(name).iter();
    let first = values
        .next()
        .map(|v| v.to_str().map_err(|_| ServerError::Unauthorized))
        .transpose()?;
    if values.next().is_some() {
        return Err(ServerError::Unauthorized);
    }
    Ok(first)
}

impl Identity {
    fn from_headers(state: &AppState, headers: &HeaderMap) -> Result<Self, ServerError> {
        let owner = state
            .token
            .as_deref()
            .filter(|v| !v.trim().is_empty())
            .ok_or(ServerError::Unauthorized)?;
        let auth = single(headers, "authorization")?
            .map(|v| bearer(v).ok_or(ServerError::Unauthorized))
            .transpose()?;
        let x_token = single(headers, "x-cuemesh-token")?;
        if matches!((auth,x_token),(Some(a),Some(b)) if a != b) {
            return Err(ServerError::Unauthorized);
        }
        if let Some(token) = auth.or(x_token) {
            if let Some(tail) = token.strip_prefix(RELAY_PREFIX) {
                if auth.is_none()
                    || !(32..=128).contains(&tail.len())
                    || !tail
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
                {
                    return Err(ServerError::Unauthorized);
                }
                return Ok(Self::Relay(Sha256::digest(token.as_bytes()).into()));
            }
            if !bool::from(owner.as_bytes().ct_eq(token.as_bytes())) {
                return Err(ServerError::Unauthorized);
            }
        } else if !web_chat::browser_authorized(state, headers) {
            return Err(ServerError::Unauthorized);
        }
        Ok(Self::Owner(headers.clone()))
    }

    /// Re-check cookie expiry or the on-disk grant on long-lived streams. Never
    /// rebind a running stream to a newly granted revision under the same name.
    pub(super) async fn authorize(
        &self,
        state: &AppState,
        id: &str,
        consumer: &str,
    ) -> Result<Option<i64>, ServerError> {
        match self {
            Self::Owner(headers) => match Self::from_headers(state, headers)? {
                Self::Owner(_) => Ok(None),
                _ => Err(ServerError::Unauthorized),
            },
            Self::Relay(digest) => {
                let path = state
                    .subscription_grants_file
                    .as_deref()
                    .ok_or(ServerError::Unauthorized)?;
                grant_revision(path, digest, id, consumer).await.map(Some)
            }
        }
    }
}

pub(super) async fn owner_guard(
    State(state): State<AppState>,
    request: Request<Body>,
    next: Next,
) -> Response {
    match Identity::from_headers(&state, request.headers()) {
        Ok(Identity::Owner(_)) => next.run(request).await,
        _ => ServerError::Unauthorized.into_response(),
    }
}

#[derive(Clone)]
pub(super) struct ConsumerAccess {
    pub(super) identity: Identity,
    pub(super) grant_revision: Option<i64>,
}

pub(super) async fn consumer_guard(
    State(state): State<AppState>,
    Path((id, consumer)): Path<(String, String)>,
    mut request: Request<Body>,
    next: Next,
) -> Response {
    let identity = match Identity::from_headers(&state, request.headers()) {
        Ok(identity) => identity,
        Err(e) => return e.into_response(),
    };
    let grant_revision = match identity.authorize(&state, &id, &consumer).await {
        Ok(revision) => revision,
        Err(e) => return e.into_response(),
    };
    if !segment(&id) || !segment(&consumer) {
        return ServerError::InvalidRequest("invalid subscription or consumer id".into())
            .into_response();
    }
    request.extensions_mut().insert(ConsumerAccess {
        identity,
        grant_revision,
    });
    next.run(request).await
}
