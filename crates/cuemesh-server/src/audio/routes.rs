use super::{wav, Entry, Format, Locality, ProviderError, Speech, Transcription, MAX_BYTES};
use crate::AppState;
use axum::{
    extract::{
        multipart::MultipartRejection, rejection::JsonRejection, DefaultBodyLimit,
        FromRequestParts, Multipart, Path, Query, Request, State,
    },
    http::{header, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
    Extension, Json, Router,
};
use cuemesh_core::platform::Principal;
use serde::Deserialize;
use serde_json::{json, Value};
use std::time::Duration;
use tokio::time::timeout;

pub(crate) fn routes(state: &AppState) -> Router<AppState> {
    if state.audio.entries.is_empty() {
        return Router::new();
    }
    let mut router = Router::new()
        .route("/api/v1/audio/providers", get(discover))
        .route("/api/v1/audio/providers/{id}/health", get(health));
    if state
        .audio
        .capabilities()
        .any(|caps| !caps.input_formats.is_empty())
    {
        router = router.route(
            "/v1/audio/transcriptions",
            post(transcribe).layer(DefaultBodyLimit::max(MAX_BYTES + 16 * 1024)),
        );
    }
    if state
        .audio
        .capabilities()
        .any(|caps| !caps.output_formats.is_empty())
    {
        router = router.route(
            "/v1/audio/speech",
            post(speech).layer(DefaultBodyLimit::max(32 * 1024)),
        );
    }
    router.route_layer(middleware::from_fn_with_state(state.clone(), protect))
}

// The normal authentication layer also permits anonymous loopback owners.
// This host-global resource requires a configured, explicitly presented owner token.
async fn protect(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    request: Request,
    next: Next,
) -> Response {
    if crate::accounts::require_owner(&principal).is_err()
        || state.token.as_deref().is_none_or(|s| s.trim().is_empty())
        || !crate::has_api_token(&state, request.headers())
    {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let mut response = timeout(Duration::from_secs(30), next.run(request))
        .await
        .unwrap_or_else(|_| backend(ProviderError::Timeout).into_response());
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("no-store"),
    );
    response
}

type Error = (StatusCode, Json<Value>);

fn error(status: StatusCode, code: &'static str) -> Error {
    (status, Json(json!({"error": {"code": code}})))
}

fn invalid() -> Error {
    error(StatusCode::BAD_REQUEST, "invalid_request")
}

fn body_error(status: StatusCode) -> Error {
    if status == StatusCode::PAYLOAD_TOO_LARGE {
        error(status, "size_limit")
    } else {
        invalid()
    }
}

fn backend(reason: ProviderError) -> Error {
    use ProviderError::*;
    let status = match reason {
        Unsupported | InvalidInput => StatusCode::UNPROCESSABLE_ENTITY,
        RateLimited => StatusCode::TOO_MANY_REQUESTS,
        Unavailable => StatusCode::SERVICE_UNAVAILABLE,
        Timeout => StatusCode::GATEWAY_TIMEOUT,
        InvalidResponse => StatusCode::BAD_GATEWAY,
    };
    (status, Json(json!({"error": {"code": reason}})))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Consent {
    #[serde(default)]
    allow_remote: bool,
}

impl FromRequestParts<AppState> for Consent {
    type Rejection = Error;

    async fn from_request_parts(
        parts: &mut http::request::Parts,
        _state: &AppState,
    ) -> Result<Self, Error> {
        Query::try_from_uri(&parts.uri)
            .map(|Query(consent)| consent)
            .map_err(|_| invalid())
    }
}

fn select<'a>(state: &'a AppState, id: &str, consent: Consent) -> Result<&'a Entry, Error> {
    if !super::public_id(id) {
        return Err(invalid());
    }
    let entry = state
        .audio
        .entries
        .get(id)
        .ok_or_else(|| error(StatusCode::NOT_FOUND, "unknown_provider"))?;
    if entry.caps.locality == Locality::Remote && !consent.allow_remote {
        return Err(error(StatusCode::FORBIDDEN, "remote_consent_required"));
    }
    Ok(entry)
}

async fn discover(State(state): State<AppState>) -> Json<Value> {
    let providers: Vec<_> = state.audio.capabilities().collect();
    Json(json!({"providers": providers}))
}

async fn health(
    State(state): State<AppState>,
    Path(id): Path<String>,
    consent: Consent,
) -> Result<Json<Value>, Error> {
    let entry = select(&state, &id, consent)?;
    timeout(Duration::from_secs(2), entry.provider.health())
        .await
        .map_err(|_| backend(ProviderError::Timeout))?
        .map_err(backend)?;
    Ok(Json(json!({"provider": id, "ready": true})))
}

async fn transcribe(
    State(state): State<AppState>,
    consent: Consent,
    form: Result<Multipart, MultipartRejection>,
) -> Result<Json<Value>, Error> {
    let mut form = form.map_err(|_| invalid())?;
    let (mut model, mut language, mut prompt, mut file) = (None, None, None, None);
    while let Some(field) = form
        .next_field()
        .await
        .map_err(|e| body_error(e.status()))?
    {
        let (target, limit) = match field.name() {
            Some("file") if file.is_none() => {
                file = Some(field.bytes().await.map_err(|e| body_error(e.status()))?);
                continue;
            }
            Some("model") if model.is_none() => (&mut model, 64),
            Some("language") if language.is_none() => (&mut language, 64),
            Some("prompt") if prompt.is_none() => (&mut prompt, 4096),
            _ => return Err(invalid()),
        };
        let raw = field.bytes().await.map_err(|e| body_error(e.status()))?;
        let value = std::str::from_utf8(&raw).map_err(|_| invalid())?;
        if value.trim().is_empty() || value.len() > limit {
            return Err(invalid());
        }
        *target = Some(value.to_owned());
    }
    let model = model.ok_or_else(invalid)?;
    let file = file.ok_or_else(invalid)?;
    let entry = select(&state, &model, consent)?;
    if !entry.caps.input_formats.contains(&Format::Wav)
        || language
            .as_ref()
            .is_some_and(|l| !entry.caps.languages.contains(l))
    {
        return Err(backend(ProviderError::Unsupported));
    }
    wav::validate(&file, &entry.caps).map_err(|reason| match reason {
        wav::InvalidWave::Malformed => error(StatusCode::UNSUPPORTED_MEDIA_TYPE, "invalid_wav"),
        wav::InvalidWave::TooLarge => error(StatusCode::PAYLOAD_TOO_LARGE, "size_limit"),
        wav::InvalidWave::TooLong => error(StatusCode::PAYLOAD_TOO_LARGE, "duration_limit"),
    })?;
    let text = entry
        .provider
        .transcribe(Transcription {
            file,
            language,
            prompt,
        })
        .await
        .map_err(backend)?;
    if text.len() > 64 * 1024 {
        return Err(backend(ProviderError::InvalidResponse));
    }
    Ok(Json(json!({"text": text, "provider": model})))
}

async fn speech(
    State(state): State<AppState>,
    consent: Consent,
    body: Result<Json<Speech>, JsonRejection>,
) -> Result<Response, Error> {
    let Json(request) = body.map_err(|e| body_error(e.status()))?;
    if !super::public_id(&request.voice)
        || request.input.trim().is_empty()
        || request.input.len() > 4096
    {
        return Err(invalid());
    }
    let entry = select(&state, &request.model, consent)?;
    if !entry.caps.output_formats.contains(&request.response_format) {
        return Err(backend(ProviderError::Unsupported));
    }
    let file = entry.provider.synthesize(request).await.map_err(backend)?;
    wav::validate(&file, &entry.caps).map_err(|_| backend(ProviderError::InvalidResponse))?;
    Ok(([(header::CONTENT_TYPE, "audio/wav")], file).into_response())
}
