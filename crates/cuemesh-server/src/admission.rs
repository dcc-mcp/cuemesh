//! Admission rules that every HTTP request passes before routing.
//!
//! A loopback listener without a token answers only to loopback host names,
//! which defeats DNS rebinding. `CUEMESH_ALLOWED_HOSTS` names further hosts and
//! restricts any listener to them. A request from a browser must come from the
//! same origin, a loopback origin, or an origin listed in
//! `CUEMESH_CORS_ORIGINS`, which stops other sites from driving the service.
//! Native clients send no `Origin` header and are unaffected.

use axum::body::Body;
use axum::extract::State;
use axum::http::{header, Request, StatusCode, Uri};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde_json::json;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;

/// Browser origins allowed by `CUEMESH_CORS_ORIGINS`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Origins {
    Any,
    Listed(Vec<String>),
}

impl Origins {
    pub(crate) fn from_env() -> Self {
        let listed = env_list("CUEMESH_CORS_ORIGINS");
        if listed.iter().any(|origin| origin == "*") {
            Self::Any
        } else {
            Self::Listed(listed)
        }
    }

    fn lists(&self, origin: &str) -> bool {
        match self {
            Self::Any => true,
            Self::Listed(origins) => origins
                .iter()
                .any(|listed| listed.trim_end_matches('/').eq_ignore_ascii_case(origin)),
        }
    }
}

fn env_list(name: &str) -> Vec<String> {
    std::env::var(name)
        .ok()
        .map(|value| {
            value
                .split(',')
                .map(str::trim)
                .filter(|item| !item.is_empty())
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default()
}

#[derive(Clone)]
pub(crate) struct Admission(Arc<Policy>);

struct Policy {
    restrict_hosts: bool,
    hosts: Vec<String>,
    origins: Origins,
}

impl Admission {
    /// `hosts` lists accepted `Host` values, as names or `name:port`.
    ///
    /// A rebound name gains nothing against a listener that requires a token,
    /// so only an unauthenticated loopback listener restricts hosts by default.
    pub(crate) fn new(
        bind: &str,
        token_required: bool,
        hosts: Vec<String>,
        origins: Origins,
    ) -> Self {
        let loopback_listener = bind
            .parse::<SocketAddr>()
            .is_ok_and(|address| address.ip().is_loopback());
        let hosts: Vec<String> = hosts
            .into_iter()
            .map(|host| host.to_ascii_lowercase())
            .collect();
        Self(Arc::new(Policy {
            restrict_hosts: !hosts.is_empty() || (loopback_listener && !token_required),
            hosts,
            origins,
        }))
    }

    pub(crate) fn from_env(bind: &str, token_required: bool, origins: Origins) -> Self {
        Self::new(
            bind,
            token_required,
            env_list("CUEMESH_ALLOWED_HOSTS"),
            origins,
        )
    }

    fn admits_host(&self, host: Option<&str>) -> bool {
        let policy = &self.0;
        if !policy.restrict_hosts {
            return true;
        }
        let Some(host) = host else {
            // Browsers always send Host; its absence identifies a native client.
            return true;
        };
        let host = host.trim().to_ascii_lowercase();
        let name = host_name(&host);
        is_loopback_name(name)
            || policy
                .hosts
                .iter()
                .any(|allowed| *allowed == host || allowed == name)
    }

    fn admits_origin(&self, origin: &str, host: Option<&str>) -> bool {
        let origin = origin.trim().trim_end_matches('/');
        if self.0.origins.lists(origin) {
            return true;
        }
        let Ok(uri) = origin.parse::<Uri>() else {
            return false;
        };
        let Some(authority) = uri.authority() else {
            return false;
        };
        let origin_host = authority.host().to_ascii_lowercase();
        if is_loopback_name(origin_host.trim_matches(['[', ']'])) {
            return true;
        }
        let default_port = match uri.scheme_str() {
            Some("https") => 443,
            Some("http") => 80,
            _ => return false,
        };
        let Some(host) = host.map(|host| host.trim().to_ascii_lowercase()) else {
            return false;
        };
        let host_port = match host.rsplit_once(':') {
            Some((_, port)) if !host.ends_with(']') => port.parse().ok(),
            _ => Some(default_port),
        };
        host_name(&host) == origin_host.trim_matches(['[', ']'])
            && host_port == Some(authority.port_u16().unwrap_or(default_port))
    }
}

/// The host name of a `Host` value, without port or IPv6 brackets.
fn host_name(host: &str) -> &str {
    if let Some(rest) = host.strip_prefix('[') {
        return rest.split(']').next().unwrap_or(rest);
    }
    match host.rsplit_once(':') {
        Some((name, port)) if port.bytes().all(|byte| byte.is_ascii_digit()) => name,
        _ => host,
    }
}

/// Names that only ever resolve to this machine and cannot be rebound.
fn is_loopback_name(name: &str) -> bool {
    let name = name.strip_suffix('.').unwrap_or(name);
    name == "localhost"
        || name.ends_with(".localhost")
        || name.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
}

pub(crate) fn is_loopback_origin(origin: &str) -> bool {
    let Ok(uri) = origin.trim().trim_end_matches('/').parse::<Uri>() else {
        return false;
    };
    let Some(authority) = uri.authority() else {
        return false;
    };
    is_loopback_name(
        authority
            .host()
            .to_ascii_lowercase()
            .trim_matches(['[', ']']),
    )
}

fn rejected(status: StatusCode, message: &str) -> Response {
    (status, Json(json!({ "error": message }))).into_response()
}

pub(crate) async fn admit(
    State(admission): State<Admission>,
    request: Request<Body>,
    next: Next,
) -> Response {
    let headers = request.headers();
    let host = headers
        .get(header::HOST)
        .and_then(|value| value.to_str().ok())
        .or_else(|| {
            request
                .uri()
                .authority()
                .map(|authority| authority.as_str())
        });
    if !admission.admits_host(host) {
        return rejected(StatusCode::MISDIRECTED_REQUEST, "host not allowed");
    }
    // Browsers compute Sec-Fetch-Site themselves and pages cannot set it. It
    // identifies a same-origin request behind a proxy that rewrites Host.
    let same_origin = headers
        .get("sec-fetch-site")
        .is_some_and(|site| site == "same-origin");
    let sandboxed_artifact_runtime = request.uri().path().contains("/api/v1/artifact-runtime/")
        && headers.get(header::ORIGIN).is_some_and(|v| v == "null");
    if let Some(origin) = headers
        .get(header::ORIGIN)
        .filter(|_| !same_origin && !sandboxed_artifact_runtime)
    {
        let admitted = origin
            .to_str()
            .is_ok_and(|origin| admission.admits_origin(origin, host));
        if !admitted {
            return rejected(StatusCode::FORBIDDEN, "origin not allowed");
        }
    }
    next.run(request).await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn local(origins: Origins) -> Admission {
        Admission::new("127.0.0.1:7474", false, Vec::new(), origins)
    }

    #[test]
    fn an_unauthenticated_loopback_listener_rejects_rebound_host_names() {
        let admission = local(Origins::Listed(Vec::new()));
        for host in [
            "127.0.0.1:7474",
            "localhost:7474",
            "LOCALHOST",
            "[::1]:7474",
            "tauri.localhost",
            "127.0.0.2:9000",
        ] {
            assert!(admission.admits_host(Some(host)), "{host}");
        }
        for host in [
            "attacker.example:7474",
            "0.0.0.0:7474",
            "192.168.1.10:7474",
            "localhost.attacker.example",
        ] {
            assert!(!admission.admits_host(Some(host)), "{host}");
        }
        assert!(admission.admits_host(None));
    }

    #[test]
    fn a_token_protected_listener_admits_proxied_host_names() {
        let local = Admission::new("127.0.0.1:7474", true, Vec::new(), Origins::Any);
        assert!(local.admits_host(Some("cuemesh.example")));
        let open = Admission::new("0.0.0.0:7474", true, Vec::new(), Origins::Any);
        assert!(open.admits_host(Some("cuemesh.example")));
    }

    #[test]
    fn listed_hosts_restrict_any_listener() {
        let hosts = vec![
            "CueMesh.Example".to_owned(),
            "proxy.example:8443".to_owned(),
        ];
        let local = Admission::new("127.0.0.1:7474", false, hosts.clone(), Origins::Any);
        assert!(local.admits_host(Some("cuemesh.example:7474")));
        assert!(local.admits_host(Some("proxy.example:8443")));
        assert!(!local.admits_host(Some("proxy.example:9000")));
        let restricted = Admission::new("0.0.0.0:7474", true, hosts, Origins::Any);
        assert!(restricted.admits_host(Some("cuemesh.example")));
        assert!(restricted.admits_host(Some("127.0.0.1:7474")));
        assert!(!restricted.admits_host(Some("other.example")));
    }

    #[test]
    fn browser_origins_must_be_same_origin_loopback_or_listed() {
        let admission = local(Origins::Listed(vec!["https://studio.example".into()]));
        let host = Some("127.0.0.1:7474");
        for origin in [
            "http://127.0.0.1:7474",
            "http://127.0.0.1:7510",
            "http://localhost:5173",
            "tauri://localhost",
            "http://tauri.localhost",
            "https://studio.example",
            "https://STUDIO.example/",
        ] {
            assert!(admission.admits_origin(origin, host), "{origin}");
        }
        for origin in [
            "https://attacker.example",
            "null",
            "http://0.0.0.0:7474",
            "file://",
            "",
        ] {
            assert!(!admission.admits_origin(origin, host), "{origin}");
        }
    }

    #[test]
    fn a_remote_origin_matches_its_host_and_default_port() {
        let admission = Admission::new(
            "0.0.0.0:7474",
            true,
            Vec::new(),
            Origins::Listed(Vec::new()),
        );
        let host = Some("cuemesh.example");
        assert!(admission.admits_origin("https://cuemesh.example", host));
        assert!(admission.admits_origin("http://cuemesh.example", host));
        assert!(!admission.admits_origin("https://cuemesh.example:8443", host));
        assert!(
            admission.admits_origin("https://cuemesh.example:8443", Some("cuemesh.example:8443"))
        );
        assert!(!admission.admits_origin("https://other.example", host));
        let any = Admission::new("0.0.0.0:7474", true, Vec::new(), Origins::Any);
        assert!(any.admits_origin("null", host));
    }
}
