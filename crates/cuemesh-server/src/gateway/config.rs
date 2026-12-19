use super::*;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::path::PathBuf;
use tokio::io::AsyncReadExt;

#[derive(Clone)]
pub(crate) struct Gateway {
    pub(crate) journal: usage::Journal,
    pub(super) path: Option<PathBuf>,
    pub(super) client: Option<reqwest::Client>,
}

impl Gateway {
    pub(crate) fn configured(&self) -> bool {
        self.path.is_some()
    }

    pub(crate) fn from_env() -> Self {
        Self {
            journal: usage::Journal::default(),
            path: std::env::var_os("CUEMESH_GATEWAY_FILE").map(PathBuf::from),
            client: reqwest::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .retry(reqwest::retry::never())
                .connect_timeout(Duration::from_secs(5))
                .timeout(Duration::from_secs(120))
                .build()
                .ok(),
        }
    }
    pub(super) async fn load(&self) -> Result<Registry, StatusCode> {
        let path = self.path.as_ref().ok_or(StatusCode::NOT_FOUND)?;
        let mut bytes = Vec::new();
        let err = StatusCode::SERVICE_UNAVAILABLE;
        tokio::fs::File::open(path)
            .await
            .map_err(|_| err)?
            .take(262145)
            .read_to_end(&mut bytes)
            .await
            .map_err(|_| err)?;
        if bytes.len() > 262144 {
            return Err(err);
        }
        let r: Registry = serde_json::from_slice(&bytes).map_err(|_| err)?;
        r.validate().then_some(r).ok_or(err)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Registry {
    version: u32,
    pub apps: Vec<App>,
    pub connections: Vec<Connection>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct App {
    pub id: String,
    pub account: String,
    pub tenant: String,
    pub workspace: String,
    pub key_sha256: String,
    #[serde(default)]
    pub internal_chat: bool,
    pub bindings: Vec<Binding>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Binding {
    pub alias: String,
    pub connection: String,
    pub capabilities: Vec<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Connection {
    pub id: String,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub aliases: Vec<String>,
    pub protocol: String,
    pub version: String,
    #[serde(default)]
    pub origin: String,
    #[serde(default)]
    pub secret_ref: String,
    #[serde(default)]
    pub target: String,
    #[serde(default)]
    pub model: String,
    #[serde(default)]
    pub operations: Vec<String>,
    #[serde(default)]
    pub writes: Vec<String>,
}

pub(super) fn valid(s: &str) -> bool {
    (1..=128).contains(&s.len())
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        && !matches!(s, "." | "..")
}

fn safe_origin(s: &str) -> bool {
    let Ok(u) = reqwest::Url::parse(s) else {
        return false;
    };
    u.origin().ascii_serialization() == s
        && u.host_str().is_some()
        && (u.scheme() == "https"
            || (u.scheme() == "http" && matches!(u.host_str(), Some("127.0.0.1" | "[::1]"))))
}

impl Connection {
    fn valid(&self) -> bool {
        if !valid(&self.id)
            || self
                .name
                .iter()
                .chain(&self.aliases)
                .any(|s| s.trim().is_empty() || s.len() > 128 || s.chars().any(char::is_control))
        {
            return false;
        }
        if self.protocol == "github" {
            return self.version == "1"
                && self
                    .target
                    .split_once('/')
                    .is_some_and(|(owner, repo)| valid(owner) && valid(repo))
                && self.origin.is_empty()
                && self.secret_ref.is_empty();
        }
        if self.protocol == "local" {
            return self.version == "1"
                && valid(&self.target)
                && self.origin.is_empty()
                && self.secret_ref.is_empty();
        }
        if !safe_origin(&self.origin) || !self.secret_ref.strip_prefix("env:").is_some_and(valid) {
            return false;
        }
        match (self.protocol.as_str(), self.version.as_str()) {
            ("openai", "v1") | ("anthropic", "v1") => {
                !self.model.trim().is_empty() && self.model.len() <= 256
            }
            ("shotgrid", "v1") => self.target.parse::<u64>().is_ok_and(|v| v > 0),
            ("multica", "v1") => uuid::Uuid::parse_str(&self.target).is_ok_and(|v| !v.is_nil()),
            ("plugin", "1") => {
                let mut seen = HashSet::new();
                self.operations.iter().chain(&self.writes).all(|s| {
                    valid(s)
                        && seen.insert(s)
                        && s.split_once('.')
                            .is_some_and(|(n, op)| !n.is_empty() && !op.is_empty())
                }) && !seen.is_empty()
            }
            _ => false,
        }
    }
    fn supports(&self, cap: &str) -> bool {
        match self.protocol.as_str() {
            "openai" => matches!(cap, "chat.completions" | "responses" | "models.list"),
            "github" => cap == "github.pulls.list",
            "anthropic" => cap == "messages",
            "local" => matches!(
                cap,
                "agent.prompt" | "external.providers" | "tools.list" | "work.list"
            ),
            "shotgrid" => matches!(cap, "work.get" | "work.list"),
            "multica" => matches!(cap, "work.get" | "work.comment"),
            "plugin" => self.operations.iter().chain(&self.writes).any(|s| s == cap),
            _ => false,
        }
    }
    pub(super) fn is_model(&self) -> bool {
        matches!(self.protocol.as_str(), "openai" | "anthropic")
    }
}
impl Registry {
    pub(super) fn validate(&self) -> bool {
        let mut ids = HashSet::new();
        let mut keys = HashSet::new();
        let mut names = HashSet::new();
        self.version == 1
            && self
                .connections
                .iter()
                .all(|c| ids.insert(&c.id) && c.valid())
            && self.apps.iter().all(|a| {
                let mut aliases = HashSet::new();
                valid(&a.id)
                    && valid(&a.tenant)
                    && valid(&a.workspace)
                    && valid(&a.account)
                    && names.insert(&a.id)
                    && a.key_sha256.len() == 64
                    && a.key_sha256
                        .bytes()
                        .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
                    && keys.insert(&a.key_sha256)
                    && a.bindings.iter().all(|b| {
                        valid(&b.alias)
                            && aliases.insert(&b.alias)
                            && self
                                .connections
                                .iter()
                                .find(|c| c.id == b.connection)
                                .is_some_and(|c| {
                                    !b.capabilities.is_empty()
                                        && b.capabilities.iter().all(|op| c.supports(op))
                                        && (!matches!(c.protocol.as_str(), "local" | "github")
                                            || a.account == crate::accounts::DEFAULT_ACCOUNT_ID)
                                })
                    })
            })
    }
    pub(super) fn resolve<'a>(
        &'a self,
        app: &App,
        alias: &str,
        cap: &str,
    ) -> Result<&'a Connection, StatusCode> {
        let b = app
            .bindings
            .iter()
            .find(|b| b.alias == alias)
            .ok_or(StatusCode::NOT_FOUND)?;
        let c = self
            .connections
            .iter()
            .find(|c| c.id == b.connection)
            .ok_or(StatusCode::NOT_FOUND)?;
        if !c.supports(cap) {
            return Err(StatusCode::NOT_IMPLEMENTED);
        }
        if !b.capabilities.iter().any(|s| s == cap) {
            return Err(StatusCode::FORBIDDEN);
        }
        Ok(c)
    }
}
