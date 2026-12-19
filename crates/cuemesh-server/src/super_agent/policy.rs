use super::*;
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Policy {
    version: u8,
    bindings: Vec<Binding>,
}

#[derive(Deserialize, Serialize, Clone, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(super) enum Surface {
    Chatbot,
    Browser,
    Dcc,
    WecomGroup,
    WecomDirect,
}

#[derive(Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Target {
    pub instance: String,
    pub host: String,
    pub pid: u32,
    #[serde(default)]
    pub scene: bool,
}

#[derive(Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Binding {
    pub account: String,
    pub tenant: String,
    pub workspace: String,
    pub agent: String,
    pub app: String,
    pub speaker: String,
    pub thread: String,
    pub surface: Surface,
    pub token_sha256: Option<String>,
    pub channel: Option<String>,
    pub room: Option<String>,
    pub mention: Option<String>,
    pub target: Option<Target>,
    pub model: Option<String>,
    #[serde(default)]
    pub memory: bool,
    pub share: Option<String>,
    #[serde(default)]
    pub model_context: bool,
}

pub(super) fn digest(bytes: impl AsRef<[u8]>) -> String {
    hex::encode(Sha256::digest(bytes))
}

pub(super) fn valid(id: &str) -> bool {
    !id.trim().is_empty() && id.len() <= 192 && id.trim() == id && !id.chars().any(char::is_control)
}

impl Binding {
    pub fn wecom(&self) -> bool {
        matches!(self.surface, Surface::WecomDirect | Surface::WecomGroup)
    }

    fn valid(&self) -> bool {
        if ![
            &self.account,
            &self.tenant,
            &self.workspace,
            &self.agent,
            &self.app,
            &self.speaker,
            &self.thread,
        ]
        .iter()
        .all(|s| valid(s))
            || [
                &self.channel,
                &self.room,
                &self.mention,
                &self.share,
                &self.model,
            ]
            .iter()
            .any(|opt| opt.as_deref().is_some_and(|id| !valid(id)))
            || self
                .target
                .as_ref()
                .is_some_and(|t| !valid(&t.host) || !valid(&t.instance) || t.pid == 0)
            || (self.share.is_some() && !self.memory)
            || (self.model_context && self.model.is_none())
        {
            return false;
        }
        if self.wecom() {
            // No general agent execution or shared memory from chat callbacks.
            self.channel.is_some()
                && self.room.is_some()
                && self.token_sha256.is_none()
                && self.share.is_none()
                && self.model.is_none()
                && self.target.as_ref().is_some_and(|t| !t.scene)
                && match self.surface {
                    Surface::WecomGroup => self
                        .mention
                        .as_deref()
                        .is_some_and(|s| s.starts_with('@') && s.len() > 1),
                    _ => self.mention.is_none() && self.room.as_deref() == Some(&self.speaker),
                }
        } else {
            self.token_sha256.as_ref().is_some_and(|hash| {
                hash.len() == 64
                    && hash
                        .bytes()
                        .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
            }) && self.channel.is_none()
                && self.room.is_none()
                && self.mention.is_none()
                && (self.surface == Surface::Dcc) == self.target.is_some()
        }
    }

    pub fn scope(&self) -> String {
        digest(
            json!([
                "v1",
                self.account,
                self.tenant,
                self.workspace,
                self.agent,
                self.app,
                self.surface,
                self.channel,
                self.room,
                self.thread,
                self.speaker,
                self.target,
                self.model
            ])
            .to_string(),
        )
    }

    pub fn memory_scope(&self, shared: bool) -> Result<String, ServerError> {
        if !self.memory {
            return Err(ServerError::Forbidden);
        }
        if !shared {
            return Ok(self.scope());
        }
        let share = self.share.as_ref().ok_or(ServerError::Forbidden)?;
        Ok(digest(
            json!([
                "share:v1",
                self.account,
                self.tenant,
                self.workspace,
                self.agent,
                self.speaker,
                share
            ])
            .to_string(),
        ))
    }

    pub async fn current(&self, state: &AppState) -> bool {
        load(state)
            .await
            .is_ok_and(|entries| entries.contains(self))
    }
}

pub(super) async fn load(state: &AppState) -> Result<Vec<Binding>, ServerError> {
    let path = state
        .manifest_dir
        .as_ref()
        .ok_or(ServerError::Forbidden)?
        .join("super-agent.json");
    let bytes = tokio::fs::read(path)
        .await
        .map_err(|_| ServerError::Forbidden)?;
    let policy: Policy = serde_json::from_slice(&bytes).map_err(|_| ServerError::Forbidden)?;
    if policy.version != 1
        || policy.bindings.len() > 1024
        || !policy.bindings.iter().all(Binding::valid)
    {
        return Err(ServerError::Forbidden);
    }
    let mut secrets = std::collections::HashSet::new();
    let mut callbacks = std::collections::HashSet::new();
    for b in &policy.bindings {
        let unique = if b.wecom() {
            callbacks.insert((
                &b.channel,
                &b.room,
                &b.speaker,
                &b.thread,
                b.surface == Surface::WecomGroup,
            ))
        } else {
            secrets.insert(&b.token_sha256)
        };
        if !unique {
            return Err(ServerError::Forbidden);
        }
    }
    Ok(policy.bindings)
}

pub(super) async fn client(state: &AppState, headers: &HeaderMap) -> Result<Binding, ServerError> {
    let mut values = headers.get_all("x-cuemesh-endpoint").iter();
    // Existing CORS policy admits Authorization. The extension uses this
    // scheme only on loopback without a separate listener credential.
    let mut auth = headers.get_all(header::AUTHORIZATION).iter();
    let endpoint_auth = auth
        .next()
        .and_then(|v| v.as_bytes().strip_prefix(b"CueMeshEndpoint "));
    if auth.next().is_some() {
        return Err(ServerError::Forbidden);
    }
    let raw = match (values.next(), endpoint_auth) {
        (Some(value), None) => value.as_bytes(),
        (None, Some(raw)) => raw,
        _ => return Err(ServerError::Forbidden),
    };
    if values.next().is_some() || !(32..=256).contains(&raw.len()) {
        return Err(ServerError::Forbidden);
    }
    let hash = digest(raw);
    load(state)
        .await?
        .into_iter()
        .find(|b| {
            b.account == state.account_id
                && b.token_sha256
                    .as_ref()
                    .is_some_and(|h| bool::from(h.as_bytes().ct_eq(hash.as_bytes())))
        })
        .ok_or(ServerError::Forbidden)
}
