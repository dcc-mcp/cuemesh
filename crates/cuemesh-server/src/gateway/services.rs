use super::*;
use cuemesh_core::platform::{PolicyDecision, PolicyRequest};
use reqwest::RequestBuilder;
use serde::Deserialize;

const BAD: StatusCode = StatusCode::BAD_REQUEST;
const UPSTREAM: StatusCode = StatusCode::BAD_GATEWAY;
const DOWN: StatusCode = StatusCode::SERVICE_UNAVAILABLE;
const LIMIT: usize = 2 * 1024 * 1024;

pub(super) async fn invoke(
    c: &Call<'_>,
    h: &HeaderMap,
    input: &Value,
    native: bool,
) -> Result<Response, StatusCode> {
    let value = match c.conn.protocol.as_str() {
        "openai" if c.op == "models.list" && input == &json!({}) => {
            let request = c.client()?.get(format!("{}/v1/models", c.conn.origin));
            exchange(c, request, |v| {
                let models = v["data"].as_array().ok_or(UPSTREAM)?;
                if !models.iter().any(|m| m["id"] == c.conn.model) {
                    return Err(StatusCode::NOT_FOUND);
                }
                Ok(json!({"data":[{"id":c.alias,"object":"model"}]}))
            })
            .await?
        }
        "github" if input == &json!({}) => {
            if !crate::personal::github::gateway_gh_installed() {
                return Err(DOWN);
            }
            c.pin().await?;
            let mut attempt = c.attempt()?;
            let result = crate::personal::github::gateway_pulls(c.state, &c.conn.target).await;
            if let Ok(v) = &result {
                attempt.output_bytes(v.to_string().len());
            }
            attempt.finish(result.is_ok()).await;
            result?
        }
        "github" | "openai" => return Err(BAD),
        "local" => {
            c.pin().await?;
            if c.op == "external.providers" {
                return Ok(Json(
                    local::invoke_metered(
                        c.state,
                        &c.conn.target,
                        c.op,
                        &c.scope,
                        input.clone(),
                        None,
                    )
                    .await?,
                )
                .into_response());
            }
            let mut a = c.attempt()?;
            a.input_bytes(input.to_string().len());
            let scope = c.scope.clone();
            let result = tokio::time::timeout(
                Duration::from_secs(120),
                local::invoke_metered(
                    c.state,
                    &c.conn.target,
                    c.op,
                    &scope,
                    input.clone(),
                    Some(&mut a),
                ),
            )
            .await
            .unwrap_or(Err(StatusCode::GATEWAY_TIMEOUT));
            if !a.active() {
                return Ok(Json(result?).into_response());
            }
            if let Ok(v) = &result {
                a.output_bytes(v.to_string().len())
            }
            a.finish(result.is_ok()).await;
            result?
        }
        "plugin" => {
            let slot = c.state.gateway.journal.reserve()?;
            let mut envelope = json!({"version":1,"capability":c.op,"scope":hash(format!("{}:{}",c.scope,c.fingerprint)),"session":c.session,"input":input});
            if c.conn.writes.iter().any(|op| op == c.op) {
                let key = header(h, "idempotency-key")?.ok_or(BAD)?;
                if header(h, "x-cuemesh-connection")? != Some(&c.conn.id) {
                    return Err(StatusCode::CONFLICT);
                }
                if let Some(pending) = approval(c, h, input).await? {
                    return Ok(pending);
                }
                envelope["idempotency_key"] = json!(hash(format!("{}:{key}", c.scope)));
            }
            let req = c
                .client()?
                .post(format!("{}/v1/invoke", c.conn.origin))
                .json(&envelope);
            exchange_reserved(c, req, slot, |v| {
                if v["version"] != 1 {
                    return Err(UPSTREAM);
                }
                v.get("result").cloned().ok_or(UPSTREAM)
            })
            .await?
        }
        "multica" => return multica(c, h, input, native).await,
        "shotgrid" => shotgrid(c, input, native).await?,
        _ => return Err(StatusCode::NOT_IMPLEMENTED),
    };
    Ok(Json(value).into_response())
}

async fn exchange(
    c: &Call<'_>,
    builder: RequestBuilder,
    decode: impl FnOnce(Value) -> Result<Value, StatusCode>,
) -> Result<Value, StatusCode> {
    exchange_reserved(c, builder, c.state.gateway.journal.reserve()?, decode).await
}

async fn exchange_reserved(
    c: &Call<'_>,
    builder: RequestBuilder,
    slot: usage::Reservation,
    decode: impl FnOnce(Value) -> Result<Value, StatusCode>,
) -> Result<Value, StatusCode> {
    let secret = c.secret()?;
    let request = builder
        .timeout(Duration::from_secs(20))
        .bearer_auth(&secret)
        .header("accept", "application/json")
        .build()
        .map_err(|_| DOWN)?;
    let client = c.client()?;
    c.pin().await?;
    let mut attempt = c.admit(slot)?;
    attempt.input_bytes(
        request
            .body()
            .and_then(|b| b.as_bytes())
            .map_or(0, <[u8]>::len),
    );
    let result = async {
        let mut resp = client.execute(request).await.map_err(|e| {
            if e.is_timeout() {
                StatusCode::GATEWAY_TIMEOUT
            } else {
                UPSTREAM
            }
        })?;
        if !resp.status().is_success() {
            return Err(match resp.status() {
                StatusCode::NOT_FOUND | StatusCode::TOO_MANY_REQUESTS => resp.status(),
                _ => UPSTREAM,
            });
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = resp.chunk().await.map_err(|_| UPSTREAM)? {
            attempt.output_bytes(chunk.len());
            if chunk.len() > LIMIT - bytes.len() {
                return Err(UPSTREAM);
            }
            bytes.extend_from_slice(&chunk)
        }
        let value: Value = serde_json::from_slice(&bytes).map_err(|_| UPSTREAM)?;
        if value.to_string().contains(&secret) {
            return Err(UPSTREAM);
        }
        decode(value)
    }
    .await;
    attempt.finish(result.is_ok()).await;
    result
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Lookup {
    id: String,
}

async fn shotgrid(c: &Call<'_>, input: &Value, native: bool) -> Result<Value, StatusCode> {
    let mut req = c
        .client()?
        .get(format!("{}/api/v1/entity/tasks", c.conn.origin))
        .query(&[
            ("filter[project.id]", c.conn.target.as_str()),
            ("fields", "content,sg_status_list,project"),
            ("page[size]", "50"),
        ]);
    let id = if c.op == "work.get" {
        let query: Lookup = serde_json::from_value(input.clone()).map_err(|_| BAD)?;
        let id = query.id.parse::<u64>().ok().filter(|v| *v > 0).ok_or(BAD)?;
        req = req.query(&[("filter[id]", id)]);
        Some(id)
    } else {
        if input != &json!({}) {
            return Err(BAD);
        }
        None
    };
    exchange(c,req,|raw|{
        let rows=raw["data"].as_array().ok_or(UPSTREAM)?;
        let mut items=Vec::new();
        for row in rows{
            let project=row.pointer("/relationships/project/data/id").and_then(Value::as_u64).ok_or(UPSTREAM)?;
            let actual=row["id"].as_u64().ok_or(UPSTREAM)?;
            if project.to_string()!=c.conn.target || id.is_some_and(|i|actual!=i){return Err(UPSTREAM)}
            items.push(json!({"connection":c.conn.id,"id":actual.to_string(),"title":row["attributes"]["content"],"status":row["attributes"]["sg_status_list"]}))
        }
        if native {return Ok(raw)}
        if id.is_some(){return items.pop().ok_or(StatusCode::NOT_FOUND)}
        Ok(json!({"items":items}))
    }).await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Comment {
    connection: String,
    id: String,
    content: String,
}

async fn multica(
    c: &Call<'_>,
    headers: &HeaderMap,
    input: &Value,
    native: bool,
) -> Result<Response, StatusCode> {
    let write = c.op == "work.comment";
    // Both the workspace check and the mutation need their own slot. Never
    // consume an approval if accounting pressure could prevent the second call.
    let lookup_slot = c.state.gateway.journal.reserve()?;
    let (id, comment) = if write {
        let body: Comment = serde_json::from_value(input.clone()).map_err(|_| BAD)?;
        if body.connection != c.conn.id
            || body.content.trim().is_empty()
            || body.content.len() > 65536
        {
            return Err(BAD);
        }
        let slot = c.state.gateway.journal.reserve()?;
        if let Some(pending) = approval(c, headers, input).await? {
            return Ok(pending);
        }
        (body.id, Some((body.content, slot)))
    } else {
        let query: Lookup = serde_json::from_value(input.clone()).map_err(|_| BAD)?;
        (query.id, None)
    };
    if !crate::multica_feed::issue_ref(&id) {
        return Err(BAD);
    }
    let url = format!("{}/v1/issues", c.conn.origin);
    let req = c.client()?.get(format!("{url}/{id}"));
    let row = exchange_reserved(c, req, lookup_slot, |row| {
        if row["workspace_id"] != c.conn.target
            || (row["identifier"] != id && row["id"] != id)
            || !row["id"]
                .as_str()
                .is_some_and(|s| uuid::Uuid::parse_str(s).is_ok())
        {
            return Err(UPSTREAM);
        }
        Ok(row)
    })
    .await?;
    if let Some((content, slot)) = comment {
        let uuid = row["id"].as_str().ok_or(UPSTREAM)?;
        let req = c
            .client()?
            .post(format!("{url}/{uuid}/comments"))
            .json(&json!({"content":content}));
        let result=exchange_reserved(c,req,slot,|v|Ok(json!({"connection":c.conn.id,"id":uuid,"comment_id":v["id"].as_str().ok_or(UPSTREAM)?}))).await?;
        return Ok(Json(result).into_response());
    }
    if native {
        return Ok(Json(row).into_response());
    }
    Ok(Json(json!({"connection":c.conn.id,"id":row["id"],"title":row["title"],"status":row["status"],"identifier":row["identifier"]})).into_response())
}

// A write always needs an account approval, even under a permissive policy.
// The permanent admission claim precedes I/O. Uncertain outcomes require reconciliation.
async fn approval(
    c: &Call<'_>,
    headers: &HeaderMap,
    input: &Value,
) -> Result<Option<Response>, StatusCode> {
    let key = header(headers, "idempotency-key")?
        .filter(|s| valid(s))
        .ok_or(BAD)?;
    let claim = format!("gateway.write.{}", hash(format!("{}:{key}", c.scope)));
    let fp = hash(json!([c.fingerprint, claim, c.op, c.session, input]).to_string());
    let (id, origin, category, action) = if c.conn.protocol == "plugin" {
        (c.alias, "gateway", "plugin", c.op)
    } else {
        (
            input["id"]
                .as_str()
                .filter(|id| crate::multica_feed::issue_ref(id))
                .ok_or(BAD)?,
            "work-tracker",
            "work_tracker",
            "comment",
        )
    };
    let summary = format!(
        "gateway {} {} {} {} {} #{}",
        c.app.id, c.app.workspace, c.conn.id, c.op, id, fp
    );
    let decision = c
        .state
        .harness
        .policy_engine
        .read()
        .map_err(|_| DOWN)?
        .evaluate(
            &PolicyRequest {
                app: Some(c.conn.id.clone()),
                origin: Some(origin.into()),
                title: Some(format!("{}:{id}", c.conn.id)),
                category: category.into(),
                action: action.into(),
            },
            chrono::Utc::now(),
        )
        .decision;
    if decision == PolicyDecision::Deny {
        return Err(StatusCode::FORBIDDEN);
    }
    let store = &c.state.store;
    if store.settings(&claim).await.map_err(|_| DOWN)?.0 != 0 {
        return Err(StatusCode::CONFLICT);
    }
    let Some(aid) = header(headers, "x-cuemesh-approval")? else {
        let rec = cuemesh_core::ApprovalRecord {
            id: format!("apr_{}", uuid::Uuid::new_v4().simple()),
            session_id: None,
            run_id: None,
            status: "pending".into(),
            summary,
            created_at: crate::now(),
            decided_at: None,
            decided_by: None,
        };
        store.upsert_approval(&rec).await.map_err(|_| DOWN)?;
        return Ok(Some(
            (
                StatusCode::ACCEPTED,
                Json(json!({"status":"requires_approval","approval_id":rec.id})),
            )
                .into_response(),
        ));
    };
    let mut rec = store
        .get_approval(aid)
        .await
        .map_err(|_| DOWN)?
        .ok_or(StatusCode::FORBIDDEN)?;
    if !matches!(rec.status.as_str(), "allow" | "approved") || rec.summary != summary {
        return Err(StatusCode::FORBIDDEN);
    }
    c.secret()?;
    c.pin().await?;
    store
        .replace_settings(&claim, 0, json!(fp))
        .await
        .map_err(|_| StatusCode::CONFLICT)?;
    rec.status = "consumed".into();
    store.upsert_approval(&rec).await.map_err(|_| DOWN)?;
    Ok(None)
}
