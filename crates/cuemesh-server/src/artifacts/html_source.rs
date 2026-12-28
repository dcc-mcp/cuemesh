//! Inert, owner-scoped source for explicit Desktop report previews.
//! This is separate from both the attachment streamer and the artifact runtime.
use crate::{
    accounts::ScopedState, engine_selection, has_api_token, stream_privacy, AppState, Operation,
};
use axum::body::Body;
use axum::extract::{Extension, Query};
use axum::http::{header, HeaderMap, Method, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use cuemesh_core::platform::{AuthMethod, Principal};
use serde::Deserialize;

#[cfg(test)]
mod tests;
#[cfg(windows)]
mod windows;

const LIMIT: u64 = 2 * 1024 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SourceQuery {
    path: String,
}

fn authorized(state: &AppState, principal: &Principal, headers: &HeaderMap, uri: &Uri) -> bool {
    if engine_selection::local(state).is_err()
        || state.owner_pid != Some(std::process::id())
        || state.identity.is_some()
        || state.gateway.configured()
        || !state.accounts.single_user()
        || uri
            .authority()
            .is_some_and(|host| host.as_str() != state.bind)
        || headers
            .get_all(header::HOST)
            .iter()
            .any(|host| host.as_bytes() != state.bind.as_bytes())
        || headers.keys().any(|name| {
            let name = name.as_str();
            matches!(
                name,
                "origin"
                    | "cookie"
                    | "forwarded"
                    | "x-cuemesh-relay-origin"
                    | "x-api-key"
                    | "proxy-authorization"
            ) || name.starts_with("x-forwarded-")
                || name.starts_with("sec-fetch-")
        })
    {
        return false;
    }
    // The general listener can also authenticate browser cookies, or accept
    // arbitrary headers on a tokenless loopback service. Neither is a grant here.
    let explicit = headers.get_all(header::AUTHORIZATION).iter().count()
        + headers.get_all("x-cuemesh-token").iter().count();
    let mut owner = Principal::local_owner();
    match explicit {
        0 if state.allows_anonymous_owner() => {}
        1 if state.token.as_ref().is_some_and(|t| !t.trim().is_empty())
            && has_api_token(state, headers) =>
        {
            owner.auth_method = AuthMethod::StaticToken;
        }
        _ => return false,
    }
    principal == &owner
}

fn can_read(state: &AppState) -> bool {
    state.accounts.single_user()
        && state
            .policy()
            .and_then(|policy| policy.node("local").require(Operation::Read))
            .is_ok()
}

#[cfg(windows)]
fn public_name(name: &str) -> bool {
    !name.starts_with('.')
        && !matches!(
            name.to_ascii_lowercase().as_str(),
            "private"
                | "credentials"
                | "credential"
                | "secrets"
                | "secret"
                | "tokens"
                | "token"
                | "password"
                | "passwords"
                | "keys"
                | "vault"
                | "appdata"
        )
}

#[cfg(windows)]
fn report_name(name: &str) -> bool {
    name.rsplit_once('.').is_some_and(|(stem, ext)| {
        !stem.is_empty()
            && public_name(stem)
            && (ext.eq_ignore_ascii_case("html") || ext.eq_ignore_ascii_case("htm"))
    })
}

fn source_query(uri: &Uri) -> Option<String> {
    let query = uri.query()?.strip_prefix("path=")?;
    if query.contains('&')
        || query.split('%').skip(1).any(|tail| {
            !tail
                .as_bytes()
                .get(..2)
                .is_some_and(|pair| pair.iter().all(u8::is_ascii_hexdigit))
        })
    {
        return None;
    }
    let Query(SourceQuery { path }) = Query::try_from_uri(uri).ok()?;
    // Form decoding is lossy for malformed UTF-8. Never select another file
    // by replacement characters or by decoding a nested escape a second time.
    if path.is_empty()
        || path.contains('\u{fffd}')
        || path
            .as_bytes()
            .windows(3)
            .any(|s| s[0] == b'%' && s[1..].iter().all(u8::is_ascii_hexdigit))
    {
        return None;
    }
    Some(path)
}

fn sensitive(state: &AppState, text: &str) -> bool {
    // Reject the whole report when it contains protected values. Never
    // silently rewrite the source or send a partly redacted document.
    let lower = text.to_ascii_lowercase();
    if [
        "bearer ",
        "-----begin ",
        "github_pat_",
        "cm_device_",
        crate::accounts::ACCOUNT_TOKEN_PREFIX,
        "cmgw_",
        "cm_sub_",
        "ghp_",
        "gho_",
        "ghu_",
        "ghs_",
    ]
    .iter()
    .any(|marker| lower.contains(marker))
    {
        return true;
    }
    if lower
        .split(|c: char| !c.is_ascii_alphanumeric() && !matches!(c, '-' | '_'))
        .any(|word| {
            word.len() >= 16
                && ["sk-", "xoxb-", "xoxp-", "xoxa-", "aiza", "akia"]
                    .iter()
                    .any(|prefix| word.starts_with(prefix))
        })
    {
        return true;
    }
    if lower.split("://").skip(1).any(|tail| {
        tail.split(['/', '?', '#', '"', '\'', ' ', '\n', '<', '>'])
            .next()
            .is_some_and(|host| host.contains('@'))
    }) {
        return true;
    }
    for key in stream_privacy::KEYS.iter().chain(
        [
            "apikey",
            "api-key",
            "passwd",
            "private_key",
            "access_key",
            "client_secret",
            "session_key",
            "cookie",
        ]
        .iter(),
    ) {
        if lower.match_indices(*key).any(|(at, _)| {
            lower[at + key.len()..]
                .trim_start_matches(['"', '\''])
                .trim_start()
                .starts_with(['=', ':'])
        }) {
            return true;
        }
    }
    stream_privacy::Stream::new(state).complete(text) != text
}

#[cfg(windows)]
use windows::read as read_pinned;

// Portable path prechecks followed by a pathname reopen are not sufficient.
#[cfg(not(windows))]
fn read_pinned(_root: &std::path::Path, _path: &str) -> Option<Vec<u8>> {
    None
}

fn read(state: &AppState, supplied: &str) -> Option<Vec<u8>> {
    let workspace = state.desktop_html_workspace.as_deref()?;
    if !can_read(state) {
        return None;
    }
    let bytes = read_pinned(workspace, supplied)?;
    let text = std::str::from_utf8(&bytes).ok()?;
    if bytes.is_empty()
        || bytes.len() as u64 > LIMIT
        || text.contains('\0')
        || sensitive(state, text)
        || !can_read(state)
    {
        return None;
    }
    Some(bytes)
}

pub(super) async fn get_source(
    ScopedState(state): ScopedState,
    principal: Option<Extension<Principal>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
) -> Response {
    if method != Method::GET {
        return StatusCode::METHOD_NOT_ALLOWED.into_response();
    }
    if !principal.is_some_and(|Extension(caller)| authorized(&state, &caller, &headers, &uri)) {
        return StatusCode::FORBIDDEN.into_response();
    }
    if state.desktop_html_workspace.is_none() {
        return StatusCode::NOT_FOUND.into_response();
    }
    let Some(path) = source_query(&uri) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let Ok(Some(bytes)) = tokio::task::spawn_blocking(move || read(&state, &path)).await else {
        return StatusCode::FORBIDDEN.into_response();
    };
    Response::builder()
        .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
        .header(header::CONTENT_LENGTH, bytes.len())
        .header(header::CACHE_CONTROL, "no-store")
        .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff")
        .header(header::CONTENT_DISPOSITION, "attachment")
        .header(
            header::CONTENT_SECURITY_POLICY,
            "default-src 'none'; sandbox",
        )
        .body(Body::from(bytes))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}
