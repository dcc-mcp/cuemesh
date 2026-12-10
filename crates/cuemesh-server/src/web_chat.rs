use super::*;
use crate::artifacts::types::guess_mime_from_path;
use axum::extract::{OriginalUri, Query};
use axum::http::HeaderValue;
use axum::response::Redirect;
use std::net::UdpSocket;
use std::path::{Component, Path as StdPath, PathBuf};

#[cfg(feature = "web-chat")]
include!(concat!(env!("OUT_DIR"), "/web_chat.rs"));

const COOKIE_NAME: &str = "__Secure-cuemesh-browser";
const MOBILE_COOKIE_NAME: &str = "cuemesh-mobile";
const SESSION_SECONDS: i64 = 12 * 60 * 60;
const PAIR_TICKET_SECONDS: i64 = 5 * 60;

#[derive(Clone, Debug)]
pub(crate) struct MobilePairTicket {
    pub expires_at: i64,
    pub label: String,
}

#[derive(Clone, Debug, Serialize)]
pub(crate) struct PairedMobileSession {
    pub id: String,
    pub label: String,
    pub user_agent: String,
    pub paired_at: String,
    pub expires_at: i64,
}

pub(super) async fn console() -> Html<&'static str> {
    Html(include_str!("../../../web/index.html"))
}

fn resolve_runtime_web_dir(state: &AppState) -> Option<PathBuf> {
    if let Some(ref dir) = state.web_dir {
        if dir.join("index.html").is_file() {
            return Some(dir.clone());
        }
    }
    let custom = std::env::var("CUEMESH_WEB_DIR").ok()?;
    let trimmed = custom.trim();
    if trimmed.is_empty() {
        return None;
    }
    let p = PathBuf::from(trimmed);
    p.join("index.html").is_file().then_some(p)
}

fn serve_runtime_web_file(root: &StdPath, rel: &str) -> Option<Response> {
    let clean = rel.trim_start_matches('/');
    let rel_path = if clean.is_empty() {
        "index.html"
    } else {
        clean
    };
    if rel_path == "api"
        || rel_path.starts_with("api/")
        || rel_path == ".well-known"
        || rel_path.starts_with(".well-known/")
    {
        return None;
    }
    let candidate_rel = StdPath::new(rel_path);
    if candidate_rel
        .components()
        .any(|c| matches!(c, Component::ParentDir))
    {
        return None;
    }
    let full = root.join(candidate_rel);
    let target = if full.is_file() {
        full
    } else if !rel_path.contains('.') {
        // SPA history-API route fallback to `index.html`
        root.join("index.html")
    } else {
        return None;
    };
    let bytes = std::fs::read(&target).ok()?;
    let target_name = target
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("index.html");
    let mime = guess_mime_from_path(target_name);
    let cache = if rel_path.starts_with("assets/") {
        "public, max-age=31536000, immutable"
    } else {
        "no-cache"
    };
    Some(
        (
            [
                (header::CONTENT_TYPE, mime),
                (header::CACHE_CONTROL, cache),
                (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
            ],
            bytes,
        )
            .into_response(),
    )
}

pub(super) async fn index(State(state): State<AppState>) -> Response {
    if let Some(dir) = resolve_runtime_web_dir(&state) {
        if let Some(resp) = serve_runtime_web_file(&dir, "index.html") {
            return resp;
        }
    }
    #[cfg(not(feature = "web-chat"))]
    return console().await.into_response();
    #[cfg(feature = "web-chat")]
    asset("index.html")
}

pub(super) async fn static_file(
    State(state): State<AppState>,
    OriginalUri(uri): OriginalUri,
) -> Response {
    let req_path = uri.path().trim_start_matches('/');
    if let Some(dir) = resolve_runtime_web_dir(&state) {
        if let Some(resp) = serve_runtime_web_file(&dir, req_path) {
            return resp;
        }
    }
    #[cfg(not(feature = "web-chat"))]
    {
        let _ = req_path;
        StatusCode::NOT_FOUND.into_response()
    }
    #[cfg(feature = "web-chat")]
    asset(req_path)
}

#[cfg(feature = "web-chat")]
fn asset(name: &str) -> Response {
    let Some((_, bytes)) = WEB_CHAT.iter().find(|(key, _)| *key == name) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let mime = guess_mime_from_path(name);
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

fn verify_cookie_token(state: &AppState, headers: &HeaderMap, target_name: &str) -> bool {
    let Some((expiry, proof)) = headers
        .get_all(header::COOKIE)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(';'))
        .filter_map(|item| item.trim().split_once('='))
        .find_map(|(name, value)| (name == target_name).then_some(value))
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

pub(crate) fn browser_cookie_valid(state: &AppState, headers: &HeaderMap) -> bool {
    verify_cookie_token(state, headers, COOKIE_NAME)
        || verify_cookie_token(state, headers, MOBILE_COOKIE_NAME)
}

pub(super) fn browser_authorized(state: &AppState, headers: &HeaderMap) -> bool {
    if same_origin(headers) && verify_cookie_token(state, headers, COOKIE_NAME) {
        return true;
    }
    let cross_site = headers
        .get("sec-fetch-site")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|site| site == "cross-site" || site == "same-site");
    !cross_site && verify_cookie_token(state, headers, MOBILE_COOKIE_NAME)
}

fn session_mac(state: &AppState, expiry: &str) -> Hmac<Sha256> {
    let mut mac = Hmac::<Sha256>::new_from_slice(state.web_session_key.as_bytes())
        .expect("HMAC accepts a UUID key");
    mac.update(expiry.as_bytes());
    mac
}

fn request_is_https(headers: &HeaderMap) -> bool {
    headers
        .get("x-forwarded-proto")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|proto| proto.eq_ignore_ascii_case("https"))
}

pub(super) async fn status(State(state): State<AppState>, headers: HeaderMap) -> impl IntoResponse {
    let signed_in = browser_authorized(&state, &headers);
    let authorized = state.allows_anonymous_owner() || signed_in || has_api_token(&state, &headers);
    (
        [(header::CACHE_CONTROL, "no-store")],
        Json(json!({
            "authorized": authorized,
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

#[derive(Default, Deserialize)]
pub(super) struct CreatePairRequest {
    pub label: Option<String>,
}

/// `POST /api/v1/web-auth/pair` (authenticated owner endpoint)
/// Issues a single-use 5-minute QR pairing ticket and discovers reachable LAN /
/// Tailscale HTTP origins so mobile phones can scan & sign in without typing tokens.
pub(super) async fn create_mobile_pair(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Option<Json<CreatePairRequest>>,
) -> Response {
    let label = body
        .and_then(|Json(b)| b.label)
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "Mobile Workbench".to_string());

    let ticket = format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());
    let now_ts = Utc::now().timestamp();
    let expires_at = now_ts + PAIR_TICKET_SECONDS;

    {
        let mut guard = state.mobile_pair_tickets.lock().await;
        guard.retain(|_, v| v.expires_at > now_ts);
        if guard.len() >= 32 {
            if let Some(oldest) = guard
                .iter()
                .min_by_key(|(_, v)| v.expires_at)
                .map(|(k, _)| k.clone())
            {
                guard.remove(&oldest);
            }
        }
        guard.insert(
            ticket.clone(),
            MobilePairTicket {
                expires_at,
                label: label.clone(),
            },
        );
    }

    let port = extract_bind_port(&state.bind);
    let lan_hosts = discover_reachable_hosts(&state.bind, &headers);
    let mut redeem_urls: Vec<String> = lan_hosts
        .iter()
        .map(|host| format!("http://{host}:{port}/api/v1/web-auth/pair/redeem?ticket={ticket}"))
        .collect();
    let relay_base = state.relay_active_public_base().await;
    let relay_redeem_url = relay_base.as_ref().map(|base| {
        let prefix = base.find("/r/").map(|idx| &base[idx..]).unwrap_or("");
        let redirect = format!("{prefix}/?mobile=1");
        format!("{base}/api/v1/web-auth/pair/redeem?ticket={ticket}&redirect={redirect}")
    });
    if let Some(ref r_url) = relay_redeem_url {
        redeem_urls.push(r_url.clone());
    }
    let primary_url = redeem_urls.first().cloned().unwrap_or_else(|| {
        format!("http://127.0.0.1:{port}/api/v1/web-auth/pair/redeem?ticket={ticket}")
    });

    (
        StatusCode::CREATED,
        [(header::CACHE_CONTROL, "no-store")],
        Json(json!({
            "ticket": ticket,
            "label": label,
            "expires_in": PAIR_TICKET_SECONDS,
            "expires_at": expires_at,
            "bind": state.bind,
            "loopback_only": state.bind.starts_with("127.0.0.1:") || state.bind.starts_with("[::1]:"),
            "primary_redeem_url": primary_url,
            "relay_connected": relay_base.is_some(),
            "relay_public_url": relay_base.as_ref().map(|b| format!("{b}/?mobile=1")),
            "relay_redeem_url": relay_redeem_url,
            "redeem_urls": redeem_urls,
            "lan_hosts": lan_hosts
        })),
    )
        .into_response()
}

#[derive(Deserialize)]
pub(super) struct RedeemPairQuery {
    pub ticket: String,
    pub redirect: Option<String>,
}

/// `GET /api/v1/web-auth/pair/redeem?ticket=...` (public single-use QR target)
/// Consumes the pairing ticket, issues an HttpOnly browser session cookie valid
/// on iOS Safari & Android Chrome over LAN/Tailscale HTTP or HTTPS, and redirects to `/`.
pub(super) async fn redeem_mobile_pair(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<RedeemPairQuery>,
) -> Response {
    let now_ts = Utc::now().timestamp();
    let entry = {
        let mut guard = state.mobile_pair_tickets.lock().await;
        guard.retain(|_, v| v.expires_at > now_ts);
        guard.remove(query.ticket.trim())
    };

    let Some(ticket_meta) = entry else {
        return (
            StatusCode::UNAUTHORIZED,
            Html("<!doctype html><html><meta charset='utf-8'><meta name='viewport' content='width=device-width,initial-scale=1'><body style='font-family:sans-serif;background:#141413;color:#ecebe6;padding:32px;text-align:center'><h3>二维码已过期或已被使用</h3><p>请在桌面端设置页重新生成手机扫码配对码。</p></body></html>"),
        )
            .into_response();
    };

    let session_exp = now_ts + SESSION_SECONDS;
    let expiry_str = session_exp.to_string();
    let proof = hex::encode(session_mac(&state, &expiry_str).finalize().into_bytes());

    let ua = headers
        .get(header::USER_AGENT)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("Mobile Browser")
        .chars()
        .take(140)
        .collect::<String>();

    {
        let mut sessions = state.paired_mobile_sessions.lock().await;
        sessions.retain(|s| s.expires_at > now_ts);
        sessions.push(PairedMobileSession {
            id: format!("mob_{}", &Uuid::new_v4().simple().to_string()[..10]),
            label: ticket_meta.label,
            user_agent: ua,
            paired_at: Utc::now().to_rfc3339(),
            expires_at: session_exp,
        });
    }

    let target = query
        .redirect
        .as_deref()
        .filter(|r| r.starts_with('/') && !r.starts_with("//"))
        .unwrap_or("/?mobile=1");

    let is_https = request_is_https(&headers);
    let cookie = build_mobile_cookie(&format!("{expiry_str}.{proof}"), SESSION_SECONDS, is_https);
    let mut resp = Redirect::to(target).into_response();
    resp.headers_mut().insert(header::SET_COOKIE, cookie);
    resp.headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    resp
}

/// `GET /api/v1/web-auth/network` (authenticated owner endpoint)
/// Reports HTTP listener reachability, LAN/Tailscale endpoints, Magpie `/mcp` URL,
/// and active paired mobile devices.
pub(super) async fn network_status(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> impl IntoResponse {
    let now_ts = Utc::now().timestamp();
    let paired = {
        let mut guard = state.paired_mobile_sessions.lock().await;
        guard.retain(|s| s.expires_at > now_ts);
        guard.clone()
    };
    let port = extract_bind_port(&state.bind);
    let lan_hosts = discover_reachable_hosts(&state.bind, &headers);
    let workbench_urls: Vec<String> = lan_hosts
        .iter()
        .map(|h| format!("http://{h}:{port}/"))
        .collect();
    let loopback_only = state.bind.starts_with("127.0.0.1:") || state.bind.starts_with("[::1]:");
    let relay_base = state.relay_active_public_base().await;

    (
        [(header::CACHE_CONTROL, "no-store")],
        Json(json!({
            "mode": state.mode,
            "bind": state.bind,
            "port": port,
            "loopback_only": loopback_only,
            "token_configured": state.token.is_some(),
            "web_bundle_hosted": resolve_runtime_web_dir(&state).is_some() || cfg!(feature = "web-chat"),
            "mcp_http_url": format!("http://127.0.0.1:{port}/mcp"),
            "lan_hosts": lan_hosts,
            "workbench_urls": workbench_urls,
            "relay_connected": relay_base.is_some(),
            "relay_public_url": relay_base.map(|b| format!("{b}/?mobile=1")),
            "paired_sessions": paired
        })),
    )
}

fn extract_bind_port(bind: &str) -> u16 {
    bind.rsplit_once(':')
        .and_then(|(_, p)| p.parse::<u16>().ok())
        .unwrap_or(7474)
}

fn discover_reachable_hosts(bind: &str, headers: &HeaderMap) -> Vec<String> {
    let mut hosts = Vec::new();
    // 1. Outbound UDP routing socket trick (discovers primary LAN/Wi-Fi IPv4 without sending packets)
    if let Ok(sock) = UdpSocket::bind("0.0.0.0:0") {
        for probe in ["100.100.100.100:80", "8.8.8.8:80", "192.168.1.1:80"] {
            if sock.connect(probe).is_ok() {
                if let Ok(local) = sock.local_addr() {
                    let ip = local.ip();
                    if !ip.is_loopback() && !ip.is_unspecified() {
                        let s = ip.to_string();
                        if !hosts.contains(&s) {
                            hosts.push(s);
                        }
                    }
                }
            }
        }
    }
    // 2. Host header if non-loopback
    if let Some(host_hdr) = headers.get(header::HOST).and_then(|v| v.to_str().ok()) {
        let host_only = host_hdr.split(':').next().unwrap_or(host_hdr).trim();
        if !host_only.is_empty()
            && !matches!(host_only, "localhost" | "127.0.0.1" | "::1" | "[::1]")
            && !hosts.iter().any(|h| h == host_only)
        {
            hosts.push(host_only.to_string());
        }
    }
    // 3. Explicit bind IP if non-wildcard and non-loopback
    if let Some((ip_part, _)) = bind.rsplit_once(':') {
        let cleaned = ip_part.trim_matches(['[', ']']);
        if !matches!(cleaned, "0.0.0.0" | "::" | "127.0.0.1" | "::1")
            && !hosts.iter().any(|h| h == cleaned)
        {
            hosts.push(cleaned.to_string());
        }
    }
    if hosts.is_empty() {
        hosts.push("127.0.0.1".to_string());
    }
    hosts
}

fn build_mobile_cookie(value: &str, max_age: i64, is_https: bool) -> HeaderValue {
    let secure_part = if is_https { "; Secure" } else { "" };
    let formatted = format!(
        "{MOBILE_COOKIE_NAME}={value}; Path=/; HttpOnly{secure_part}; SameSite=Lax; Max-Age={max_age}"
    );
    HeaderValue::from_str(&formatted).expect("cookie value has no invalid header characters")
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn runtime_web_dir_serves_spa_routes_but_never_api_fallbacks() {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(
            dir.path().join("index.html"),
            "<!doctype html><title>DCC Buddy</title>",
        )
        .expect("write index.html");
        assert!(serve_runtime_web_file(dir.path(), "").is_some());
        assert!(serve_runtime_web_file(dir.path(), "/workbench").is_some());
        assert!(serve_runtime_web_file(dir.path(), "/api/config").is_none());
        assert!(serve_runtime_web_file(dir.path(), "api/plugins").is_none());
        assert!(serve_runtime_web_file(dir.path(), "/.well-known/custom").is_none());
        assert!(serve_runtime_web_file(dir.path(), "../index.html").is_none());
    }
}
