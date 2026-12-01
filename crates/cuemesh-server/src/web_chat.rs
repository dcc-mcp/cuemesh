use super::*;
use axum::extract::OriginalUri;
use axum::http::HeaderValue;

#[cfg(feature = "web-chat")]
include!(concat!(env!("OUT_DIR"), "/web_chat.rs"));

const COOKIE_NAME: &str = "__Secure-cuemesh-browser";
const SESSION_SECONDS: i64 = 12 * 60 * 60;

pub(super) async fn console() -> Html<&'static str> {
    Html(include_str!("../../../web/index.html"))
}

pub(super) async fn index() -> Response {
    #[cfg(not(feature = "web-chat"))]
    return console().await.into_response();
    #[cfg(feature = "web-chat")]
    asset("index.html")
}

pub(super) async fn static_file(OriginalUri(uri): OriginalUri) -> Response {
    #[cfg(not(feature = "web-chat"))]
    {
        let _ = uri;
        StatusCode::NOT_FOUND.into_response()
    }
    #[cfg(feature = "web-chat")]
    asset(uri.path().trim_start_matches('/'))
}

#[cfg(feature = "web-chat")]
fn asset(name: &str) -> Response {
    let Some((_, bytes)) = WEB_CHAT.iter().find(|(key, _)| *key == name) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let mime = match name.rsplit('.').next().unwrap_or_default() {
        "html" => "text/html; charset=utf-8",
        "js" | "mjs" => "text/javascript; charset=utf-8",
        "css" => "text/css; charset=utf-8",
        "png" => "image/png",
        "svg" => "image/svg+xml",
        "ico" => "image/x-icon",
        "woff" => "font/woff",
        "woff2" => "font/woff2",
        "ttf" => "font/ttf",
        "jpg" | "jpeg" => "image/jpeg",
        "webp" => "image/webp",
        "gif" => "image/gif",
        "webmanifest" => "application/manifest+json",
        "json" => "application/json",
        "txt" => "text/plain; charset=utf-8",
        "wasm" => "application/wasm",
        _ => "application/octet-stream",
    };
    let cache = if name.starts_with("assets/") {
        "public, max-age=31536000, immutable"
    } else {
        "no-cache"
    };
    (
        [
            (header::CONTENT_TYPE, mime),
            (header::CACHE_CONTROL, cache),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        ],
        *bytes,
    )
        .into_response()
}

pub(super) fn same_origin(headers: &HeaderMap) -> bool {
    headers
        .get("sec-fetch-site")
        .is_some_and(|value| value == "same-origin")
}

pub(super) fn browser_authorized(state: &AppState, headers: &HeaderMap) -> bool {
    if !same_origin(headers) {
        return false;
    }
    let Some((expiry, proof)) = headers
        .get_all(header::COOKIE)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(';'))
        .filter_map(|item| item.trim().split_once('='))
        .find_map(|(name, value)| (name == COOKIE_NAME).then_some(value))
        .and_then(|value| value.split_once('.'))
    else {
        return false;
    };
    if expiry
        .parse::<i64>()
        .is_ok_and(|expiry| expiry > Utc::now().timestamp())
    {
        hex::decode(proof)
            .is_ok_and(|proof| session_mac(state, expiry).verify_slice(&proof).is_ok())
    } else {
        false
    }
}

fn session_mac(state: &AppState, expiry: &str) -> Hmac<Sha256> {
    let mut mac = Hmac::<Sha256>::new_from_slice(state.web_session_key.as_bytes())
        .expect("HMAC accepts a UUID key");
    mac.update(expiry.as_bytes());
    mac
}

pub(super) async fn status(State(state): State<AppState>, headers: HeaderMap) -> impl IntoResponse {
    let signed_in = browser_authorized(&state, &headers);
    (
        [(header::CACHE_CONTROL, "no-store")],
        Json(json!({
            "authorized": state.token.is_none() || signed_in || has_api_token(&state, &headers),
            "signed_in": signed_in
        })),
    )
}

pub(super) async fn sign_in(State(state): State<AppState>, headers: HeaderMap) -> Response {
    if !same_origin(&headers) {
        return StatusCode::FORBIDDEN.into_response();
    }
    if state.token.is_none() || !has_api_token(&state, &headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let expiry = (Utc::now().timestamp() + SESSION_SECONDS).to_string();
    let proof = hex::encode(session_mac(&state, &expiry).finalize().into_bytes());
    cookie_response(&format!("{expiry}.{proof}"), SESSION_SECONDS)
}

pub(super) async fn sign_out(headers: HeaderMap) -> Response {
    if !same_origin(&headers) {
        return StatusCode::FORBIDDEN.into_response();
    }
    cookie_response("", 0)
}

fn cookie_response(value: &str, max_age: i64) -> Response {
    let cookie = HeaderValue::from_str(&format!(
        "{COOKIE_NAME}={value}; Path=/api/v1; HttpOnly; Secure; SameSite=Strict; Max-Age={max_age}"
    ))
    .expect("cookie value has no special characters");
    (
        StatusCode::NO_CONTENT,
        [
            (header::SET_COOKIE, cookie),
            (header::CACHE_CONTROL, HeaderValue::from_static("no-store")),
        ],
    )
        .into_response()
}
