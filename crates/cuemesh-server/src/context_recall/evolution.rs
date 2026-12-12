//! Account-local review of vocabulary changes. Only an authenticated client can
//! evaluate or activate a revision. Personal Agent tools can only read results
//! through the normal scoped search path.
use super::retrieval::Corpus;
use super::*;
use axum::extract::{DefaultBodyLimit, FromRequestParts};
use cuemesh_core::platform::AuditOutcome;
use cuemesh_evolution::{Comparison, Decision, Playbook};
use sha2::Digest;
use std::collections::BTreeMap;
mod replay;
mod skills;
use replay::{evaluate, Experiment};
pub(crate) use skills::{suggestion, SuggestRequest};

const HISTORY: usize = 8;

pub(crate) fn routes() -> Router<AppState> {
    Router::new()
        .route("/api/v1/contexts/{client_id}/evolution", get(overview))
        .route(
            "/api/v1/contexts/{client_id}/evolution/evaluate",
            post(preview),
        )
        .route(
            "/api/v1/contexts/{client_id}/evolution/promote",
            post(promote),
        )
        .route(
            "/api/v1/contexts/{client_id}/evolution/rollback",
            post(rollback),
        )
        .route(
            "/api/v1/contexts/{client_id}/evolution/suggest",
            post(skills::suggest),
        )
        .layer(DefaultBodyLimit::max(128 * 1024))
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct Scope {
    #[serde(default)]
    scope: Domain,
}

#[derive(Clone, Copy, Deserialize, Default, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
enum Domain {
    #[default]
    History,
    Memory,
    Skills,
}

fn key(client: &str, domain: Domain) -> String {
    let namespace = match domain {
        Domain::History => "history",
        Domain::Memory => "memory",
        Domain::Skills => "skills",
    };
    format!("recall-evolution:v1:{namespace}:{client}")
}

pub(super) fn incomplete() -> ServerError {
    ServerError::Unavailable("recall index or encoder is not ready for a complete replay".into())
}

fn conflict(reason: &'static str) -> ServerError {
    PersistError::Conflict(reason).into()
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Version {
    revision: i64,
    created_at: String,
    playbook: Playbook,
    #[serde(flatten)]
    source: Source,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "camelCase")]
enum Source {
    Promote {
        digest: String,
        training: Comparison,
        holdout: Comparison,
    },
    Rollback {
        from: i64,
    },
}

#[derive(Default, Serialize, Deserialize)]
struct History {
    #[serde(default)]
    versions: Vec<Version>,
}

impl History {
    fn current(&self) -> Playbook {
        self.versions
            .first()
            .map(|v| v.playbook.clone())
            .unwrap_or_default()
    }

    fn response(&self, revision: i64) -> Response {
        response(
            revision,
            json!({"revision":revision, "playbook":self.current(), "versions":self.versions}),
        )
    }
}

async fn load(state: &AppState, name: &str) -> Result<(i64, History), ServerError> {
    let (revision, data) = state.store.settings(name).await?;
    let history: History = serde_json::from_value(data)?;
    if history
        .versions
        .first()
        .map_or(0, |version| version.revision)
        != revision
    {
        return Err(conflict("inconsistent recall policy history"));
    }
    Ok((revision, history))
}

pub(super) async fn active(
    state: &AppState,
    client: &str,
    scope: Corpus,
) -> Result<(i64, Playbook), ServerError> {
    let domain = match scope {
        Corpus::History => Domain::History,
        Corpus::Memory => Domain::Memory,
    };
    let (revision, history) = load(state, &key(client, domain)).await?;
    Ok((revision, history.current()))
}

fn response(revision: i64, value: Value) -> Response {
    let mut output = inbox::revision_response(revision, value);
    output.headers_mut().insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("private, no-store"),
    );
    output
}

struct Access {
    state: AppState,
    principal: Principal,
    client: String,
    domain: Domain,
    key: String,
}

impl FromRequestParts<AppState> for Access {
    type Rejection = Response;
    async fn from_request_parts(
        parts: &mut http::request::Parts,
        state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        let accounts::ScopedState(state) = accounts::ScopedState::from_request_parts(parts, state)
            .await
            .map_err(IntoResponse::into_response)?;
        let principal = parts
            .extensions
            .get::<Principal>()
            .cloned()
            .ok_or_else(|| ServerError::Unauthorized.into_response())?;
        Recall::http(&state, Some(Extension(principal.clone())), &parts.headers)
            .map_err(IntoResponse::into_response)?;
        let Path(client) = Path::<String>::from_request_parts(parts, &state)
            .await
            .map_err(IntoResponse::into_response)?;
        let Query(scope) = Query::<Scope>::from_request_parts(parts, &state)
            .await
            .map_err(IntoResponse::into_response)?;
        if !valid_id(&client) || !safe_text(&client) {
            return Err(ServerError::InvalidRequest("invalid recall client".into()).into_response());
        }
        let key = key(&client, scope.scope);
        Ok(Self {
            state,
            principal,
            client,
            domain: scope.scope,
            key,
        })
    }
}

fn safe_text(text: &str) -> bool {
    let (clean, truncated) = bounded(text, 256);
    !truncated && !text.contains("[REDACTED]") && clean == text
}

impl Access {
    fn require_write(&self) -> Result<(), ServerError> {
        if !self
            .principal
            .scopes
            .iter()
            .any(|s| matches!(s.as_str(), "*" | "account:write"))
        {
            return Err(ServerError::Forbidden);
        }
        Ok(())
    }

    fn recheck(&self, headers: &HeaderMap) -> Result<(), ServerError> {
        if self.state.account_id != accounts::DEFAULT_ACCOUNT_ID {
            let token = extract_account_credential(headers).ok_or(ServerError::Forbidden)?;
            let current = self
                .state
                .accounts
                .authenticate_token(token)
                .ok_or(ServerError::Unauthorized)?;
            if current != self.principal {
                return Err(ServerError::Forbidden);
            }
        }
        Ok(())
    }

    async fn reviewed(&self, headers: &HeaderMap) -> Result<(i64, History), ServerError> {
        self.require_write()?;
        let expected = inbox::revision_header(headers)?;
        let version = load(&self.state, &self.key).await?;
        if version.0 != expected {
            return Err(PersistError::StaleRevision.into());
        }
        Ok(version)
    }

    async fn save(
        &self,
        headers: &HeaderMap,
        revision: i64,
        mut history: History,
        playbook: Playbook,
        source: Source,
    ) -> Result<Response, ServerError> {
        let action = match source {
            Source::Promote { .. } => "evolution.promote",
            Source::Rollback { .. } => "evolution.rollback",
        };
        history.versions.insert(
            0,
            Version {
                revision: revision + 1,
                created_at: now(),
                playbook,
                source,
            },
        );
        history.versions.truncate(HISTORY);
        self.recheck(headers)?;
        let (next, _) = self
            .state
            .store
            .merge_settings(&self.key, revision, serde_json::to_value(&history)?)
            .await?;
        accounts::record_audit(
            &self.state,
            &self.principal,
            action,
            &self.key,
            AuditOutcome::Allowed,
            BTreeMap::from([("revision".into(), json!(next))]),
        )
        .await;
        Ok(history.response(next))
    }
}

async fn overview(access: Access) -> Result<Response, ServerError> {
    let (revision, history) = load(&access.state, &access.key).await?;
    Ok(history.response(revision))
}

async fn preview(
    access: Access,
    headers: HeaderMap,
    Json(experiment): Json<Experiment>,
) -> Result<Response, ServerError> {
    access.require_write()?;
    let (revision, history) = load(&access.state, &access.key).await?;
    let review = evaluate(&access, revision, &history.current(), &experiment).await?;
    access.recheck(&headers)?;
    Ok(response(revision, serde_json::to_value(review)?))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Approval {
    digest: String,
    experiment: Experiment,
}

async fn promote(
    access: Access,
    headers: HeaderMap,
    Json(approval): Json<Approval>,
) -> Result<Response, ServerError> {
    let (revision, history) = access.reviewed(&headers).await?;
    let review = evaluate(&access, revision, &history.current(), &approval.experiment).await?;
    if review.digest != approval.digest || review.report.decision != Decision::Improved {
        return Err(conflict("review changed or did not pass both comparisons"));
    }
    let source = Source::Promote {
        digest: review.digest,
        training: review.report.training,
        holdout: review
            .report
            .holdout
            .ok_or_else(|| conflict("no holdout evidence"))?,
    };
    access
        .save(&headers, revision, history, review.report.candidate, source)
        .await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Rollback {
    revision: i64,
}

async fn rollback(
    access: Access,
    headers: HeaderMap,
    Json(target): Json<Rollback>,
) -> Result<Response, ServerError> {
    let (revision, history) = access.reviewed(&headers).await?;
    if target.revision == revision {
        return Err(conflict("this revision is already active"));
    }
    let book = if target.revision == 0 {
        Playbook::default()
    } else {
        history
            .versions
            .iter()
            .find(|v| v.revision == target.revision)
            .ok_or_else(|| ServerError::NotFound("recall revision".into()))?
            .playbook
            .clone()
    };
    access
        .save(
            &headers,
            revision,
            history,
            book,
            Source::Rollback {
                from: target.revision,
            },
        )
        .await
}
