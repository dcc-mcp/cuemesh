//! Startup-only sync configuration. The role comes from the operator's
//! environment; requests can never name a hub, a nodes file or a credential.
use super::*;
use cuemesh_persist::SyncRole;
use std::ffi::OsString;
use std::path::{Path as FilePath, PathBuf};

const DEFAULT_POLL_MS: u64 = 2_000;
const DEFAULT_BACKOFF_MAX_MS: u64 = 60_000;

/// A node credential. Never printed: `Debug` is redacted.
#[derive(Clone)]
pub(crate) struct NodeToken(Arc<str>);

impl NodeToken {
    pub(crate) fn parse(value: &str) -> Result<Self, String> {
        if !well_formed_node_token(value) {
            return Err(format!(
                "CUEMESH_SYNC_NODE_TOKEN must be {NODE_PREFIX} followed by 32 to 128 letters, digits, '-' or '_'"
            ));
        }
        Ok(Self(value.into()))
    }

    pub(crate) fn expose(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Debug for NodeToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("NodeToken(<redacted>)")
    }
}

pub(crate) fn well_formed_node_token(value: &str) -> bool {
    value.strip_prefix(NODE_PREFIX).is_some_and(|tail| {
        (32..=128).contains(&tail.len())
            && tail
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
    })
}

/// A validated hub origin: HTTPS, or plain HTTP to a literal loopback IP.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct HubTarget {
    origin: String,
    loopback: bool,
}

impl HubTarget {
    pub(crate) fn parse(value: &str) -> Result<Self, String> {
        let invalid = |why: &str| format!("CUEMESH_SYNC_HUB_URL {why}");
        let url = reqwest::Url::parse(value.trim()).map_err(|_| invalid("is not a URL"))?;
        if !url.username().is_empty() || url.password().is_some() {
            return Err(invalid("must not contain credentials"));
        }
        if url.query().is_some() || url.fragment().is_some() {
            return Err(invalid("must not contain a query or fragment"));
        }
        if !matches!(url.path(), "" | "/") {
            return Err(invalid("must be an origin without a path"));
        }
        let host = url
            .host_str()
            .filter(|h| !h.is_empty())
            .ok_or_else(|| invalid("must name a host"))?;
        // Names (including "localhost") can be re-pointed; only a literal
        // loopback address may use plain HTTP.
        let loopback_ip = host
            .trim_start_matches('[')
            .trim_end_matches(']')
            .parse::<IpAddr>()
            .is_ok_and(|ip| ip.is_loopback());
        match url.scheme() {
            "https" => {}
            "http" if loopback_ip => {}
            "http" => {
                return Err(invalid(
                    "must use https unless it is a literal loopback IP address",
                ))
            }
            _ => return Err(invalid("must use https")),
        }
        Ok(Self {
            origin: url.origin().ascii_serialization(),
            loopback: loopback_ip,
        })
    }

    pub(crate) fn origin(&self) -> &str {
        &self.origin
    }

    pub(crate) fn is_loopback(&self) -> bool {
        self.loopback
    }

    pub(crate) fn endpoint(&self, path: &str) -> String {
        format!("{}{path}", self.origin)
    }
}

#[derive(Clone, Debug)]
pub(crate) enum Role {
    Off,
    Node { hub: HubTarget, token: NodeToken },
    Hub { nodes_file: PathBuf },
}

/// Per-instance sync settings plus the cheap wake signal for the node loop.
#[derive(Clone)]
pub(crate) struct SyncRuntime {
    pub(crate) role: Role,
    pub(crate) poll: Duration,
    pub(crate) backoff_max: Duration,
    notify: Arc<Notify>,
}

fn present(value: Option<OsString>) -> Option<OsString> {
    value.filter(|v| !v.to_string_lossy().trim().is_empty())
}

fn millis(name: &str, value: Option<OsString>, default: u64, max: u64) -> Result<Duration, String> {
    let Some(value) = present(value) else {
        return Ok(Duration::from_millis(default));
    };
    value
        .to_str()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .filter(|v| (100..=max).contains(v))
        .map(Duration::from_millis)
        .ok_or_else(|| format!("{name} must be an integer from 100 to {max}"))
}

impl SyncRuntime {
    #[cfg(test)]
    pub(crate) fn off() -> Self {
        Self {
            role: Role::Off,
            poll: Duration::from_millis(DEFAULT_POLL_MS),
            backoff_max: Duration::from_millis(DEFAULT_BACKOFF_MAX_MS),
            notify: Arc::new(Notify::new()),
        }
    }

    pub(crate) fn from_env() -> Result<Self, String> {
        let var = |name: &str| std::env::var_os(name);
        Self::from_values(
            var("CUEMESH_SYNC_NODES_FILE"),
            var("CUEMESH_SYNC_HUB_URL"),
            var("CUEMESH_SYNC_NODE_TOKEN"),
            var("CUEMESH_SYNC_POLL_MS"),
            var("CUEMESH_SYNC_BACKOFF_MAX_MS"),
        )
    }

    /// Validate a complete configuration. Never echoes the token value.
    pub(crate) fn from_values(
        nodes_file: Option<OsString>,
        hub_url: Option<OsString>,
        token: Option<OsString>,
        poll: Option<OsString>,
        backoff_max: Option<OsString>,
    ) -> Result<Self, String> {
        let (nodes_file, hub_url, token) = (present(nodes_file), present(hub_url), present(token));
        let role = match (nodes_file, hub_url, token) {
            (Some(_), Some(_), _) | (Some(_), _, Some(_)) => {
                return Err("CUEMESH_SYNC_NODES_FILE (hub) cannot be combined with CUEMESH_SYNC_HUB_URL or CUEMESH_SYNC_NODE_TOKEN (node)".into())
            }
            (Some(file), None, None) => Role::Hub {
                nodes_file: file.into(),
            },
            (None, Some(url), Some(token)) => {
                let url = url
                    .to_str()
                    .ok_or("CUEMESH_SYNC_HUB_URL must be valid Unicode")?;
                let token = token
                    .to_str()
                    .ok_or("CUEMESH_SYNC_NODE_TOKEN must be valid Unicode")?;
                Role::Node {
                    hub: HubTarget::parse(url)?,
                    token: NodeToken::parse(token)?,
                }
            }
            (None, Some(_), None) => {
                return Err("CUEMESH_SYNC_HUB_URL requires CUEMESH_SYNC_NODE_TOKEN".into())
            }
            (None, None, Some(_)) => {
                return Err("CUEMESH_SYNC_NODE_TOKEN requires CUEMESH_SYNC_HUB_URL".into())
            }
            (None, None, None) => Role::Off,
        };
        let poll = millis("CUEMESH_SYNC_POLL_MS", poll, DEFAULT_POLL_MS, 60_000)?;
        let backoff_max = millis(
            "CUEMESH_SYNC_BACKOFF_MAX_MS",
            backoff_max,
            DEFAULT_BACKOFF_MAX_MS,
            600_000,
        )?
        .max(poll);
        Ok(Self {
            role,
            poll,
            backoff_max,
            notify: Arc::new(Notify::new()),
        })
    }

    pub(crate) fn store_role(&self) -> (SyncRole, Option<&str>) {
        match &self.role {
            Role::Off => (SyncRole::Off, None),
            Role::Node { hub, .. } => (SyncRole::Node, Some(hub.origin())),
            Role::Hub { .. } => (SyncRole::Hub, None),
        }
    }

    pub(crate) fn is_hub(&self) -> bool {
        matches!(self.role, Role::Hub { .. })
    }

    pub(crate) fn nodes_file(&self) -> Option<&FilePath> {
        match &self.role {
            Role::Hub { nodes_file } => Some(nodes_file),
            _ => None,
        }
    }

    /// Nudge the node loop; a no-op in every other role.
    pub(crate) fn wake(&self) {
        if matches!(self.role, Role::Node { .. }) {
            self.notify.notify_one();
        }
    }

    pub(crate) fn notify(&self) -> Arc<Notify> {
        self.notify.clone()
    }
}
