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

pub(crate) fn parse_bool_str(raw: &str) -> Option<bool> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "on" => Some(true),
        "false" | "0" | "no" | "off" => Some(false),
        _ => None,
    }
}

pub(crate) fn parse_web_enabled_env() -> Option<bool> {
    let raw = std::env::var("CUEMESH_WEB_ENABLED").ok()?;
    parse_bool_str(&raw)
}

fn explicit_runtime_web_dir(state: &AppState) -> Option<PathBuf> {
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

fn profile_runtime_web_dir(state: &AppState) -> Option<PathBuf> {
    let plugin = state.harness.kernel.plugin("web-ui")?;
    let raw = plugin.config.get("dir")?.as_str()?.trim();
    if raw.is_empty() {
        return None;
    }
    let p = PathBuf::from(raw);
    p.join("index.html").is_file().then_some(p)
}

fn resolve_runtime_web_dir(state: &AppState) -> Option<PathBuf> {
    explicit_runtime_web_dir(state).or_else(|| profile_runtime_web_dir(state))
}

pub(crate) fn is_web_enabled(state: &AppState) -> bool {
    if let Some(explicit) = state.web_enabled_override {
        return explicit;
    }
    if explicit_runtime_web_dir(state).is_some() {
        return true;
    }
    state.harness.kernel.is_enabled("web-ui")
}

fn web_ui_disabled_response() -> Response {
    (
        StatusCode::NOT_FOUND,
        [(header::CACHE_CONTROL, "no-store")],
        Json(json!({
            "error": {
                "code": "web_ui_disabled",
                "message": "CueMesh default web UI is disabled. Enable it via config (web-ui plugin), CUEMESH_WEB_ENABLED=true, or --web-enabled true."
            }
        })),
    )
        .into_response()
}

pub(super) async fn console(State(state): State<AppState>) -> Response {
    if !is_web_enabled(&state) {
        return web_ui_disabled_response();
    }
    Html(include_str!("../../../web/index.html")).into_response()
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
    if !is_web_enabled(&state) {
        return web_ui_disabled_response();
    }
    if let Some(dir) = resolve_runtime_web_dir(&state) {
        if let Some(resp) = serve_runtime_web_file(&dir, "index.html") {
            return resp;
        }
    }
    #[cfg(not(feature = "web-chat"))]
    return Html(include_str!("../../../web/index.html")).into_response();
    #[cfg(feature = "web-chat")]
    asset("index.html")
}

pub(super) async fn static_file(
    State(state): State<AppState>,
    OriginalUri(uri): OriginalUri,
) -> Response {
    let req_path = uri.path().trim_start_matches('/');
    if req_path == "api"
        || req_path.starts_with("api/")
        || req_path == ".well-known"
        || req_path.starts_with(".well-known/")
    {
        return StatusCode::NOT_FOUND.into_response();
    }
    if !is_web_enabled(&state) {
        return web_ui_disabled_response();
    }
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
    let web_enabled = is_web_enabled(&state);
    let web_bundle_hosted =
        web_enabled && (resolve_runtime_web_dir(&state).is_some() || cfg!(feature = "web-chat"));

    (
        [(header::CACHE_CONTROL, "no-store")],
        Json(json!({
            "mode": state.mode,
            "bind": state.bind,
            "port": port,
            "loopback_only": loopback_only,
            "token_configured": state.token.is_some(),
            "web_enabled": web_enabled,
            "web_bundle_hosted": web_bundle_hosted,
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
    use axum::body::Body;
    use axum::http::Method;
    use cuemesh_manifest::profile::{parse_patch_str, resolve_profile};
    use cuemesh_manifest::ManifestSet;
    use cuemesh_persist::SqliteStore;
    use tower::ServiceExt;

    static ENV_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    struct EnvGuard {
        prev_enabled: Option<std::ffi::OsString>,
        prev_dir: Option<std::ffi::OsString>,
    }

    impl EnvGuard {
        fn set(enabled: Option<&str>, dir: Option<&str>) -> Self {
            let prev_enabled = std::env::var_os("CUEMESH_WEB_ENABLED");
            let prev_dir = std::env::var_os("CUEMESH_WEB_DIR");
            match enabled {
                Some(v) => std::env::set_var("CUEMESH_WEB_ENABLED", v),
                None => std::env::remove_var("CUEMESH_WEB_ENABLED"),
            }
            match dir {
                Some(v) => std::env::set_var("CUEMESH_WEB_DIR", v),
                None => std::env::remove_var("CUEMESH_WEB_DIR"),
            }
            Self {
                prev_enabled,
                prev_dir,
            }
        }
    }

    impl Drop for EnvGuard {
        fn drop(&mut self) {
            match &self.prev_enabled {
                Some(v) => std::env::set_var("CUEMESH_WEB_ENABLED", v),
                None => std::env::remove_var("CUEMESH_WEB_ENABLED"),
            }
            match &self.prev_dir {
                Some(v) => std::env::set_var("CUEMESH_WEB_DIR", v),
                None => std::env::remove_var("CUEMESH_WEB_DIR"),
            }
        }
    }

    async fn test_state() -> (AppState, tempfile::TempDir) {
        let dir = tempfile::tempdir().expect("tempdir");
        let manifest_dir = dir.path().join("manifests");
        std::fs::create_dir_all(&manifest_dir).unwrap();
        std::fs::write(
            manifest_dir.join("team.cuemesh.yaml"),
            "apiVersion: cuemesh.dev/v1\nkind: Team\nmetadata: { name: web-test }\nagents: []\n",
        )
        .unwrap();
        let directory = Directory::new(ManifestSet::load(&manifest_dir).unwrap());
        let store = Arc::new(SqliteStore::open_memory().unwrap());
        store.migrate().await.unwrap();
        let state = AppState::new(directory, store, "local", "127.0.0.1:7474", None)
            .unwrap()
            .with_manifest_directory(manifest_dir);
        (state, dir)
    }

    async fn call_raw(
        app: &Router,
        method: Method,
        uri: &str,
        body: Option<Value>,
    ) -> (StatusCode, HeaderMap, Vec<u8>) {
        let mut builder = axum::http::Request::builder().method(method).uri(uri);
        let req = if let Some(b) = body {
            builder = builder.header("content-type", "application/json");
            builder.body(Body::from(b.to_string())).unwrap()
        } else {
            builder.body(Body::empty()).unwrap()
        };
        let resp = app.clone().oneshot(req).await.unwrap();
        let status = resp.status();
        let headers = resp.headers().clone();
        let bytes = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
            .await
            .unwrap()
            .to_vec();
        (status, headers, bytes)
    }

    fn assert_web_ui_disabled(status: StatusCode, bytes: &[u8]) {
        assert_eq!(status, StatusCode::NOT_FOUND);
        let payload: Value = serde_json::from_slice(bytes).expect("json error payload");
        assert_eq!(payload["error"]["code"], "web_ui_disabled");
        assert_eq!(
            payload["error"]["message"],
            "CueMesh default web UI is disabled. Enable it via config (web-ui plugin), CUEMESH_WEB_ENABLED=true, or --web-enabled true."
        );
    }

    #[test]
    fn parse_bool_str_accepts_expected_values() {
        for raw in ["true", "TRUE", "1", "yes", "Yes", "on", " ON "] {
            assert_eq!(parse_bool_str(raw), Some(true), "raw={raw:?}");
        }
        for raw in ["false", "FALSE", "0", "no", "No", "off", " OFF "] {
            assert_eq!(parse_bool_str(raw), Some(false), "raw={raw:?}");
        }
        for raw in ["", "   ", "maybe", "2"] {
            assert_eq!(parse_bool_str(raw), None, "raw={raw:?}");
        }
    }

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

    #[tokio::test]
    async fn default_web_ui_is_disabled_while_api_routes_remain_operational() {
        let _lock = ENV_LOCK.lock().await;
        let _env = EnvGuard::set(None, None);
        let (state, _dir) = test_state().await;
        assert!(!state.is_web_enabled());
        let app = crate::router(state);

        for path in ["/", "/console", "/workbench", "/assets/index.js"] {
            let (status, _, bytes) = call_raw(&app, Method::GET, path, None).await;
            assert_web_ui_disabled(status, &bytes);
        }

        // Unknown API routes return standard 404 rather than web_ui_disabled.
        let (status, _, bytes) = call_raw(&app, Method::GET, "/api/v1/missing", None).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert!(bytes.is_empty());

        // Network status explicitly reports web_enabled: false and web_bundle_hosted: false.
        let (status, _, bytes) =
            call_raw(&app, Method::GET, "/api/v1/web-auth/network", None).await;
        assert_eq!(status, StatusCode::OK);
        let net: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(net["web_enabled"], false);
        assert_eq!(net["web_bundle_hosted"], false);

        // Core API, MCP, well-known, and artifacts endpoints remain 200 OK.
        let (status, _, bytes) = call_raw(&app, Method::GET, "/api/v1/runtime", None).await;
        assert_eq!(status, StatusCode::OK);
        let runtime: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(runtime["api_version"], "v1");
        assert_eq!(runtime["features"]["web_ui"], false);

        let (status, _, _) = call_raw(&app, Method::GET, "/api/v1/agents", None).await;
        assert_eq!(status, StatusCode::OK);

        let (status, _, _) =
            call_raw(&app, Method::GET, "/.well-known/agent-card.json", None).await;
        assert_eq!(status, StatusCode::OK);

        let (status, _, _) = call_raw(&app, Method::GET, "/api/v1/artifacts", None).await;
        assert_eq!(status, StatusCode::OK);

        let (status, _, _) = call_raw(
            &app,
            Method::POST,
            "/mcp",
            Some(json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": { "protocolVersion": "2025-03-26" }
            })),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
    }

    #[tokio::test]
    async fn with_web_enabled_true_serves_root_and_console() {
        let _lock = ENV_LOCK.lock().await;
        let _env = EnvGuard::set(None, None);
        let (state, _dir) = test_state().await;
        let state = state.with_web_enabled(true);
        assert!(state.is_web_enabled());
        let app = crate::router(state);

        let (status, headers, _) = call_raw(&app, Method::GET, "/", None).await;
        assert_eq!(status, StatusCode::OK);
        assert!(headers
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .contains("text/html"));

        let (status, headers, _) = call_raw(&app, Method::GET, "/console", None).await;
        assert_eq!(status, StatusCode::OK);
        assert!(headers
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .contains("text/html"));

        let (status, _, bytes) =
            call_raw(&app, Method::GET, "/api/v1/web-auth/network", None).await;
        assert_eq!(status, StatusCode::OK);
        let net: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(net["web_enabled"], true);
        assert_eq!(net["web_bundle_hosted"], cfg!(feature = "web-chat"));
    }

    #[tokio::test]
    async fn with_web_directory_hosts_custom_bundle_unless_explicitly_disabled() {
        let custom_dir = tempfile::tempdir().expect("custom web dir");
        std::fs::write(
            custom_dir.path().join("index.html"),
            "<!doctype html><title>Custom Embedded UI</title>",
        )
        .unwrap();
        std::fs::create_dir_all(custom_dir.path().join("assets")).unwrap();
        std::fs::write(
            custom_dir.path().join("assets").join("bundle.js"),
            "console.log('custom');",
        )
        .unwrap();

        let _lock = ENV_LOCK.lock().await;
        let _env = EnvGuard::set(None, None);
        let (base_state, _dir) = test_state().await;

        // 1. Custom directory automatically enables serving without requiring with_web_enabled(true).
        let hosted_state = base_state
            .clone()
            .with_web_directory(custom_dir.path().to_path_buf());
        assert!(hosted_state.is_web_enabled());
        let hosted_app = crate::router(hosted_state);

        let (status, _, bytes) = call_raw(&hosted_app, Method::GET, "/", None).await;
        assert_eq!(status, StatusCode::OK);
        assert!(String::from_utf8_lossy(&bytes).contains("Custom Embedded UI"));

        let (status, _, bytes) = call_raw(&hosted_app, Method::GET, "/workbench", None).await;
        assert_eq!(status, StatusCode::OK);
        assert!(String::from_utf8_lossy(&bytes).contains("Custom Embedded UI"));

        let (status, _, bytes) =
            call_raw(&hosted_app, Method::GET, "/assets/bundle.js", None).await;
        assert_eq!(status, StatusCode::OK);
        assert!(String::from_utf8_lossy(&bytes).contains("custom"));

        let (status, _, bytes) =
            call_raw(&hosted_app, Method::GET, "/api/v1/web-auth/network", None).await;
        assert_eq!(status, StatusCode::OK);
        let net: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(net["web_enabled"], true);
        assert_eq!(net["web_bundle_hosted"], true);

        // 2. Explicit with_web_enabled(false) overrides custom directory!
        let disabled_state = base_state
            .with_web_directory(custom_dir.path().to_path_buf())
            .with_web_enabled(false);
        assert!(!disabled_state.is_web_enabled());
        let disabled_app = crate::router(disabled_state);

        let (status, _, bytes) = call_raw(&disabled_app, Method::GET, "/", None).await;
        assert_web_ui_disabled(status, &bytes);
        let (status, _, bytes) = call_raw(&disabled_app, Method::GET, "/workbench", None).await;
        assert_web_ui_disabled(status, &bytes);
        let (status, _, bytes) =
            call_raw(&disabled_app, Method::GET, "/api/v1/web-auth/network", None).await;
        assert_eq!(status, StatusCode::OK);
        let net: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(net["web_enabled"], false);
        assert_eq!(net["web_bundle_hosted"], false);
    }

    #[tokio::test]
    async fn profile_patch_enables_web_ui_and_optional_dir_and_respects_override() {
        let custom_dir = tempfile::tempdir().expect("profile web dir");
        std::fs::write(
            custom_dir.path().join("index.html"),
            "<!doctype html><title>Profile Web UI</title>",
        )
        .unwrap();

        let _lock = ENV_LOCK.lock().await;
        let _env = EnvGuard::set(None, None);
        let (base_state, _dir) = test_state().await;

        // 1. Patch enabling web-ui with default dir: null
        let enable_directives =
            parse_patch_str("- id: web-ui\n  disabled: false\n", "enable").unwrap();
        let enabled_profile =
            resolve_profile("default", &[], &[], &[("test".into(), enable_directives)]).unwrap();
        let state = base_state.clone().with_resolved_profile(enabled_profile);
        assert!(state.is_web_enabled());
        let app = crate::router(state.clone());
        let (status, _, _) = call_raw(&app, Method::GET, "/", None).await;
        assert_eq!(status, StatusCode::OK);
        let (status, _, _) = call_raw(&app, Method::GET, "/console", None).await;
        assert_eq!(status, StatusCode::OK);

        // Explicit with_web_enabled(false) overrides profile patch.
        let forced_off_app = crate::router(state.with_web_enabled(false));
        let (status, _, bytes) = call_raw(&forced_off_app, Method::GET, "/", None).await;
        assert_web_ui_disabled(status, &bytes);

        // 2. Patch enabling web-ui with custom config.dir
        let patch_yaml = format!(
            "- id: web-ui\n  disabled: false\n  config:\n    dir: {}\n",
            serde_json::to_string(&custom_dir.path().to_string_lossy()).unwrap()
        );
        let custom_directives = parse_patch_str(&patch_yaml, "custom-dir").unwrap();
        let custom_profile =
            resolve_profile("default", &[], &[], &[("test".into(), custom_directives)]).unwrap();
        let custom_app = crate::router(base_state.clone().with_resolved_profile(custom_profile));
        let (status, _, bytes) = call_raw(&custom_app, Method::GET, "/", None).await;
        assert_eq!(status, StatusCode::OK);
        assert!(String::from_utf8_lossy(&bytes).contains("Profile Web UI"));

        // 3. Patch with config.dir but disabled: true stays disabled!
        let disabled_yaml = format!(
            "- id: web-ui\n  disabled: true\n  config:\n    dir: {}\n",
            serde_json::to_string(&custom_dir.path().to_string_lossy()).unwrap()
        );
        let disabled_directives = parse_patch_str(&disabled_yaml, "disabled-dir").unwrap();
        let disabled_profile =
            resolve_profile("default", &[], &[], &[("test".into(), disabled_directives)]).unwrap();
        let disabled_app = crate::router(base_state.with_resolved_profile(disabled_profile));
        let (status, _, bytes) = call_raw(&disabled_app, Method::GET, "/", None).await;
        assert_web_ui_disabled(status, &bytes);
    }

    #[tokio::test]
    async fn env_vars_control_web_enabled_and_custom_dir_precedence() {
        let _lock = ENV_LOCK.lock().await;
        let custom_dir = tempfile::tempdir().expect("env web dir");
        std::fs::write(
            custom_dir.path().join("index.html"),
            "<!doctype html><title>Env Custom UI</title>",
        )
        .unwrap();
        let dir_str = custom_dir.path().to_string_lossy().to_string();

        // CUEMESH_WEB_ENABLED=true enables web UI via AppState::new.
        {
            let _env = EnvGuard::set(Some("true"), None);
            let (state_enabled, _d1) = test_state().await;
            assert!(state_enabled.is_web_enabled());
        }

        // CUEMESH_WEB_ENABLED=false overrides .with_web_directory(dir).
        {
            let _env = EnvGuard::set(Some("false"), Some(&dir_str));
            let (s, _d2) = test_state().await;
            let state_disabled = s.with_web_directory(custom_dir.path().to_path_buf());
            assert!(!state_disabled.is_web_enabled());
        }

        // CUEMESH_WEB_DIR (with CUEMESH_WEB_ENABLED unset) enables and serves custom dir.
        {
            let _env = EnvGuard::set(None, Some(&dir_str));
            let (state, _d3) = test_state().await;
            assert!(state.is_web_enabled());
            let app = crate::router(state);
            let (status, _, bytes) = call_raw(&app, Method::GET, "/", None).await;
            assert_eq!(status, StatusCode::OK);
            assert!(String::from_utf8_lossy(&bytes).contains("Env Custom UI"));
        }
    }
}
