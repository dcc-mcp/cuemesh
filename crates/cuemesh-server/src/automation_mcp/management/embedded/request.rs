//! Accept only operations the native management bridge can perform.
//! Never forward extensions, cookies, proxy metadata or caller credentials.
use super::*;
use axum::body::to_bytes;
use axum::http::{Method, Uri};

#[derive(Clone, Copy)]
enum Target {
    Read,
    Project,
    Library,
    Personal,
    Session,
}

impl Target {
    fn resolve(method: &Method, uri: &Uri, leads: &BTreeSet<String>) -> Result<Self, ServerError> {
        if uri.scheme().is_some()
            || uri.authority().is_some()
            || uri
                .path_and_query()
                .is_none_or(|raw| raw.as_str().len() > 8192)
        {
            return Err(ServerError::Forbidden);
        }
        let path = uri
            .path()
            .strip_prefix("/api/v1/")
            .ok_or(ServerError::Forbidden)?;
        let parts = path.split('/').collect::<Vec<_>>();
        let mut allowed: &[&str] = &[];
        let target = match (method, parts.as_slice()) {
            (&Method::GET, ["accounts", "me"]) => Self::Read,
            (&Method::GET, ["library", "items"]) => {
                allowed = &[
                    "q",
                    "kind",
                    "project",
                    "project_id",
                    "session_id",
                    "agent_id",
                    "limit",
                    "offset",
                ];
                Self::Read
            }
            (&Method::GET, ["library", "items", id])
                if id.len() <= 160
                    && (id.starts_with("a_") || id.starts_with("o_"))
                    && id
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-')) =>
            {
                Self::Read
            }
            (&Method::POST, ["library", "items"]) => Self::Library,
            (&Method::GET, ["personal", agent, "projects"]) if leads.contains(*agent) => {
                allowed = &["limit", "offset"];
                Self::Read
            }
            (&Method::POST, ["personal", agent, "projects"]) if leads.contains(*agent) => {
                Self::Project
            }
            (&Method::POST, ["personal", agent, "runs"]) if leads.contains(*agent) => {
                Self::Personal
            }
            (&Method::POST, ["sessions", session, "runs"])
                if leads
                    .iter()
                    .any(|id| personal::personal_session_id(id) == *session) =>
            {
                Self::Session
            }
            _ => return Err(ServerError::Forbidden),
        };
        if let Some(query) = uri.query() {
            let mut seen = BTreeSet::new();
            for pair in query.split('&') {
                let (key, _) = pair.split_once('=').ok_or(ServerError::Forbidden)?;
                if !allowed.contains(&key) || !seen.insert(key) {
                    return Err(ServerError::Forbidden);
                }
            }
        }
        Ok(target)
    }

    fn limit(self) -> usize {
        match self {
            Self::Read => 0,
            Self::Project => 4096,
            Self::Library => 64 * 1024,
            Self::Personal | Self::Session => 512 * 1024,
        }
    }
}

fn plain_context(value: &Value) -> bool {
    value.as_object().is_some_and(|obj| {
        obj.keys().all(|key| {
            matches!(
                key.as_str(),
                "kind" | "app" | "origin_source" | "captured_at" | "attrs"
            )
        }) && matches!(value["kind"].as_str(), Some("other" | "runtime"))
            && matches!(value["app"].as_str(), Some("desktop" | "dcc-mcp-desktop"))
            && value.get("origin_source").is_none_or(|s| s == "desktop")
            && value.get("attrs").is_none_or(|attrs| {
                attrs.as_object().is_some_and(|fields| {
                    fields
                        .iter()
                        .all(|(k, v)| k == "input_modality" && v == "text")
                })
            })
    })
}

/// Validate the outer shape independently of provider-specific run decoding.
/// In particular, a management request cannot carry full-access proof.
fn direct(bytes: &[u8], personal: bool) -> Result<(), ServerError> {
    let value: Value = serde_json::from_slice(bytes).map_err(|_| ServerError::Forbidden)?;
    let fields = value.as_object().ok_or(ServerError::Forbidden)?;
    for (key, value) in fields {
        let valid = match key.as_str() {
            "content" => value.as_str().is_some_and(|s| !s.trim().is_empty()),
            "source" if personal => value == "desktop",
            "lane" if personal => matches!(value.as_str(), Some("serial" | "auto")),
            "context" => value.is_null() || plain_context(value),
            "options" => value.as_object().is_some_and(|options| {
                options.iter().all(|(key, option)| match key.as_str() {
                    "permission_mode" => {
                        option.is_null()
                            || matches!(
                                option.as_str(),
                                Some(
                                    "read-only"
                                        | "plan"
                                        | "workspace-write"
                                        | "default"
                                        | "approval"
                                        | "acceptEdits"
                                )
                            )
                    }
                    "model" | "effort" | "tier" => option.is_null() || option.is_string(),
                    _ => false,
                })
            }),
            _ => false,
        };
        if !valid {
            return Err(ServerError::Forbidden);
        }
    }
    if !fields.contains_key("content") {
        return Err(ServerError::Forbidden);
    }
    Ok(())
}

pub(super) async fn prepare(
    request: Request<Body>,
    binding: &Binding,
) -> Result<Request<Body>, ServerError> {
    let (parts, body) = request.into_parts();
    let target = Target::resolve(&parts.method, &parts.uri, &binding.leads)?;
    let is_turn = matches!(target, Target::Personal | Target::Session);
    if !parts.extensions.is_empty()
        || parts.headers.keys().any(|key| {
            parts.headers.get_all(key).iter().count() != 1
                || !(key.as_str() == "content-type"
                    || (is_turn && key.as_str() == "idempotency-key"))
        })
    {
        return Err(ServerError::Forbidden);
    }
    let mut builder = Request::builder()
        .method(parts.method)
        .uri(parts.uri.clone());
    if !matches!(target, Target::Read) {
        if !parts
            .headers
            .get(header::CONTENT_TYPE)
            .and_then(|h| h.to_str().ok())
            .is_some_and(|v| {
                v.split(';')
                    .next()
                    .is_some_and(|m| m.trim().eq_ignore_ascii_case("application/json"))
            })
        {
            return Err(ServerError::Forbidden);
        }
        builder = builder.header(header::CONTENT_TYPE, "application/json");
        if let Some(key) = parts.headers.get("idempotency-key") {
            builder = builder.header("idempotency-key", key);
        }
    }
    let bytes = to_bytes(body, target.limit())
        .await
        .map_err(|_| ServerError::Forbidden)?;
    if !matches!(target, Target::Read)
        && bytes.iter().find(|b| !b.is_ascii_whitespace()) != Some(&b'{')
    {
        return Err(ServerError::Forbidden);
    }
    if is_turn {
        direct(&bytes, matches!(target, Target::Personal))?;
        // Even an exact personal session name cannot designate a different
        // actor. Check before the personal handler can record memory commands.
        let id = parts
            .uri
            .path()
            .split('/')
            .nth(4)
            .ok_or(ServerError::Forbidden)?;
        let agent = if matches!(target, Target::Personal) {
            id
        } else {
            id.strip_prefix("personal_").ok_or(ServerError::Forbidden)?
        };
        let session = personal::personal_session_id(agent);
        let scope = binding.scope.upgrade().ok_or(ServerError::Forbidden)?;
        match scope.store.get_session(&session).await? {
            Some(current)
                if current.agent_id == agent
                    && current.status == "open"
                    && current.closed_at.is_none() => {}
            None if matches!(target, Target::Personal) => {}
            _ => return Err(ServerError::Forbidden),
        }
    }
    builder
        .body(Body::from(bytes))
        .map_err(|_| ServerError::Forbidden)
}
