//! Only account-scoped stores see usage. No raw request, response, URL, credential,
//! idempotency key or upstream error is part of the attempt interface.
#[cfg(test)]
mod tests;
#[cfg(test)]
use crate::AppState;
use crate::{accounts::ScopedState, custom_agents, ServerError};
use axum::{
    extract::Query,
    http::{HeaderMap, StatusCode},
    Json,
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
pub(crate) use cuemesh_core::usage::AttemptMeta;
use cuemesh_core::{usage::*, UsageRecord};
use cuemesh_persist::now;
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::sync::Semaphore;
use uuid::Uuid;

mod journal;
pub(crate) use journal::{Attempt, Journal, Reservation};

const MAX_COUNTER: i64 = 1_000_000_000_000;
static WRITES: Semaphore = Semaphore::const_new(64);
static READS: Semaphore = Semaphore::const_new(8);

fn counter(value: u64) -> i64 {
    value.min(MAX_COUNTER as u64) as i64
}

pub(crate) fn prompt_measurement(usage: Option<&Value>) -> Measurement {
    let known = |key: &str| {
        usage
            .and_then(|v| v.get(key))
            .and_then(Value::as_i64)
            .is_some()
    };
    Measurement {
        tokens: if known("input_tokens") && known("output_tokens") {
            "reported"
        } else {
            "estimated"
        },
        cost_known: known("cost_micros"),
    }
}

#[derive(Deserialize, Default)]
#[serde(default)]
pub(crate) struct UsageQuery {
    agent_id: Option<String>,
    source: Option<String>,
    app: Option<String>,
    tenant: Option<String>,
    workspace: Option<String>,
    route: Option<String>,
    service: Option<String>,
    model: Option<String>,
    provider: Option<String>,
    origin: Option<String>,
    outcome: Option<String>,
    token_basis: Option<String>,
    session_id: Option<String>,
    run_id: Option<String>,
    from: Option<String>,
    until: Option<String>,
    group_by: Option<UsageGroup>,
    bucket: Option<UsageBucket>,
    limit: Option<usize>,
    cursor: Option<String>,
    group_cursor: Option<String>,
    summary: Option<bool>,
}

fn decode<T: serde::de::DeserializeOwned>(v: String) -> Result<T, ServerError> {
    URL_SAFE_NO_PAD
        .decode(v)
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .ok_or_else(|| ServerError::InvalidRequest("invalid usage cursor".into()))
}
fn encode<T: serde::Serialize>(v: T) -> Result<String, ServerError> {
    Ok(URL_SAFE_NO_PAD.encode(serde_json::to_vec(&v)?))
}

/// Grants authorize a fixed aggregate, never the account's usage records or
/// arbitrary client-provided filters. Querying the aggregate is not an attempt.
pub(super) async fn app_summary(call: &super::Call<'_>) -> Result<Json<Value>, StatusCode> {
    let filter = UsageFilter {
        app: Some(call.app.id.clone()),
        tenant: Some(call.app.tenant.clone()),
        workspace: Some(call.app.workspace.clone()),
        service: Some(call.conn.id.clone()),
        route: Some(format!("{}/{}", call.alias, call.op)),
        origin: Some("gateway".into()),
        limit: 1,
        ..Default::default()
    };
    let store = call.state.store.clone();
    let permit = READS.acquire().await.expect("static semaphore");
    let page = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        tokio::runtime::Handle::current().block_on(store.usage_page(filter))
    })
    .await
    .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?
    .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    Ok(Json(
        json!({"connection":call.conn.id,"summary":page.summary}),
    ))
}

pub(crate) async fn get_usage(
    ScopedState(state): ScopedState,
    Query(q): Query<UsageQuery>,
) -> Result<Json<Value>, ServerError> {
    let filter = UsageFilter {
        agent_id: q.agent_id,
        source: q.source,
        app: q.app,
        tenant: q.tenant,
        workspace: q.workspace,
        route: q.route,
        service: q.service,
        model: q.model,
        provider: q.provider,
        origin: q.origin,
        outcome: q.outcome,
        token_basis: q.token_basis,
        session_id: q.session_id,
        run_id: q.run_id,
        from: q.from,
        until: q.until,
        group_by: q.group_by,
        bucket: q.bucket,
        limit: q.limit.unwrap_or(100),
        skip_summary: q.summary == Some(false),
        before: q.cursor.map(decode).transpose()?,
        after_group: q.group_cursor.map(decode).transpose()?,
    };
    let permit = READS.acquire().await.expect("static semaphore");
    let store = state.store.clone();
    let page = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        tokio::runtime::Handle::current().block_on(store.usage_page(filter))
    })
    .await
    .map_err(|_| ServerError::Unavailable("usage query unavailable".into()))??;
    Ok(Json(
        json!({"summary":page.summary,"records":page.records,"groups":page.groups,
        "next_cursor":page.next.map(encode).transpose()?,"next_group_cursor":page.next_group.map(encode).transpose()?}),
    ))
}

#[derive(Deserialize, Default)]
#[serde(default)]
pub(crate) struct UsageIngestRequest {
    agent_id: String,
    session_id: Option<String>,
    provider: String,
    model: String,
    source: Option<String>,
    input_tokens: Option<i64>,
    output_tokens: Option<i64>,
    input_bytes: i64,
    output_bytes: i64,
    cost_micros: Option<i64>,
    #[serde(alias = "event_id")]
    idempotency_key: Option<String>,
    #[serde(alias = "attempt_id")]
    gateway_attempt_id: Option<String>,
    origin: Option<String>,
    token_basis: Option<String>,
    id: Option<String>,
}

fn invalid(msg: &str) -> ServerError {
    ServerError::InvalidRequest(msg.into())
}

pub(crate) async fn ingest_usage(
    ScopedState(state): ScopedState,
    headers: HeaderMap,
    Json(req): Json<UsageIngestRequest>,
) -> Result<(StatusCode, Json<UsageRecord>), ServerError> {
    if req.gateway_attempt_id.is_some()
        || req
            .id
            .as_deref()
            .is_some_and(|id| id.starts_with("attempt_"))
    {
        return Err(ServerError::Conflict(
            "gateway attempts are already metered".into(),
        ));
    }
    let origin = req.origin.as_deref().unwrap_or("external");
    if !matches!(origin, "external" | "historical") {
        return Err(invalid("unsupported usage origin"));
    }
    let basis = req.token_basis.as_deref().unwrap_or(
        if req.input_tokens.is_some() || req.output_tokens.is_some() {
            "reported"
        } else {
            "unavailable"
        },
    );
    if !matches!(basis, "reported" | "estimated" | "unavailable") {
        return Err(invalid("unsupported token basis"));
    }
    let source = req.source.unwrap_or_else(|| "upstream".into());
    let unknown = |v: String| {
        if v.trim().is_empty() {
            "unknown".into()
        } else {
            v
        }
    };
    let provider = unknown(req.provider);
    let model = unknown(req.model);
    for label in [&req.agent_id, &provider, &model, &source] {
        if label.len() > 256 || label.chars().any(char::is_control) {
            return Err(invalid("invalid usage label"));
        }
    }
    let mut keys = headers.get_all("idempotency-key").iter();
    let header = keys
        .next()
        .map(|v| v.to_str().map_err(|_| invalid("invalid idempotency key")))
        .transpose()?;
    let key = req.idempotency_key.as_deref().or(req.id.as_deref());
    if keys.next().is_some() || matches!((header,key),(Some(a),Some(b)) if a!=b) {
        return Err(invalid("ambiguous idempotency key"));
    }
    let id = if let Some(key) = header.or(key) {
        if key.trim().is_empty() || key.len() > 256 || key.chars().any(char::is_control) {
            return Err(invalid("invalid idempotency key"));
        }
        if key.starts_with("attempt_") {
            return Err(ServerError::Conflict(
                "gateway attempts are already metered".into(),
            ));
        }
        let scoped = serde_json::to_vec(&(&state.scope.account_id, &req.agent_id, key))?;
        format!("usage_ext_{}", hex::encode(Sha256::digest(scoped)))
    } else {
        format!("usage_{}", Uuid::new_v4().simple())
    };
    let record = UsageRecord {
        id,
        agent_id: req.agent_id,
        session_id: req.session_id,
        provider,
        model,
        source,
        input_tokens: req.input_tokens.unwrap_or(0),
        output_tokens: req.output_tokens.unwrap_or(0),
        input_bytes: req.input_bytes,
        output_bytes: req.output_bytes,
        cost_micros: req.cost_micros.unwrap_or(0),
        created_at: now(),
        measurement: Default::default(),
    };
    if [
        record.input_tokens,
        record.output_tokens,
        record.input_bytes,
        record.output_bytes,
        record.cost_micros,
    ]
    .iter()
    .any(|v| !(0..=MAX_COUNTER).contains(v))
    {
        return Err(invalid("usage counter out of range"));
    }
    custom_agents::for_agent(&state, &record.agent_id)
        .await?
        .agent(&record.agent_id)?;
    if let Some(session) = &record.session_id {
        if !state
            .store
            .get_session(session)
            .await?
            .is_some_and(|s| s.agent_id == record.agent_id)
        {
            return Err(invalid("invalid usage session"));
        }
    }
    let details = UsageDetails {
        origin: origin.into(),
        token_basis: basis.into(),
        cost_known: req.cost_micros.is_some(),
        outcome: "unknown".into(),
        ..Default::default()
    };
    let store = state.store.clone();
    let permit = WRITES.acquire().await.expect("static semaphore");
    let (record, created) = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        tokio::runtime::Handle::current()
            .block_on(store.record_usage(UsageEntry { record, details }))
    })
    .await
    .map_err(|_| ServerError::Unavailable("usage ingestion unavailable".into()))??;
    Ok((
        if created {
            StatusCode::CREATED
        } else {
            StatusCode::OK
        },
        Json(record),
    ))
}
