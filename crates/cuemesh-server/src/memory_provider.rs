//! Explicit retained facts. Historical messages, SQL and workspace files are never
//! provider input. Policy is read from the account's operator-owned directory.
use crate::{personal::workspace::personal_base_dir, AppState, ServerError};
use cuemesh_persist::NewMemory;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::path::PathBuf;

mod bridge;
mod ledger;
#[cfg(test)]
mod tests;

type Result<T> = std::result::Result<T, ServerError>;
fn invalid() -> ServerError {
    ServerError::InvalidRequest("invalid memory request".into())
}
fn unavailable() -> ServerError {
    ServerError::Unavailable("memory provider unavailable".into())
}
fn digest(data: impl AsRef<[u8]>) -> String {
    hex::encode(Sha256::digest(data))
}

#[derive(Debug, Serialize)]
pub(crate) struct MemoryHit {
    pub source: String,
    pub text: String,
    pub created_at: String,
}

#[derive(Deserialize, PartialEq, Eq, Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
enum Namespace {
    Agent,
    SuperAgent,
}

#[derive(Deserialize, PartialEq, Eq, Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
enum Op {
    Write,
    Read,
    Search,
    Forget,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Binding {
    kind: Namespace,
    scope: String,
    instance: String,
    port: u16,
    token_env: String,
    capabilities: Vec<Op>,
    allow: Vec<Op>,
    allow_egress: bool,
}

pub(crate) struct ScopedMemory<'a> {
    state: &'a AppState,
    scope: String,
    kind: Namespace,
    dir: PathBuf,
    binding: Result<Option<Binding>>,
}

impl<'a> ScopedMemory<'a> {
    pub(crate) fn super_agent(state: &'a AppState, scope: &str) -> Self {
        Self::new(state, Namespace::SuperAgent, scope)
    }

    pub(crate) fn agent(state: &'a AppState, agent: &str) -> Self {
        Self::new(state, Namespace::Agent, agent)
    }

    fn new(state: &'a AppState, kind: Namespace, scope: &str) -> Self {
        let dir = personal_base_dir(state);
        let binding = Self::resolve(&dir, kind, scope);
        Self {
            state,
            kind,
            scope: scope.to_owned(),
            dir,
            binding,
        }
    }

    fn resolve(dir: &std::path::Path, kind: Namespace, scope: &str) -> Result<Option<Binding>> {
        if scope.trim().is_empty() || scope.len() > 4096 {
            return Err(invalid());
        }
        let raw = match std::fs::read(dir.join(".memory-bindings.json")) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(_) => return Err(unavailable()),
        };
        let bindings: Vec<Binding> = serde_json::from_slice(&raw).map_err(|_| unavailable())?;
        let mut matched = bindings
            .into_iter()
            .filter(|b| b.kind == kind && b.scope == scope);
        let Some(binding) = matched.next() else {
            return Ok(None);
        };
        if matched.next().is_some()
            || binding.port == 0
            || binding.instance.is_empty()
            || binding.instance.len() > 80
            || !binding
                .instance
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
            || binding.token_env.is_empty()
            || !binding
                .token_env
                .bytes()
                .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
        {
            return Err(unavailable());
        }
        Ok(Some(binding))
    }

    fn selected(&self) -> Result<Option<&Binding>> {
        self.binding
            .as_ref()
            .map(Option::as_ref)
            .map_err(|_| unavailable())
    }

    pub(crate) fn external(&self) -> Result<bool> {
        Ok(self.selected()?.is_some())
    }

    fn authorize(&self, op: Op) -> Result<Option<&Binding>> {
        let target = self.selected()?;
        if let Some(b) = target {
            if !b.allow_egress || !b.allow.contains(&op) {
                return Err(ServerError::Forbidden);
            }
            if !b.capabilities.contains(&op) {
                return Err(ServerError::InvalidRequest(
                    "unsupported memory operation".into(),
                ));
            }
        }
        Ok(target)
    }

    // Agent memory IDs are native positive row numbers locally. Bridge IDs
    // carry a prefix so a stale reference cannot select an unrelated local row.
    async fn retain(&self, source: &str, text: &str) -> Result<String> {
        let target = self.authorize(Op::Write)?;
        if source.trim().is_empty()
            || source.len() > 256
            || source.chars().any(char::is_control)
            || text.trim().is_empty()
            || text.len() > 4096
            || text.contains('\0')
        {
            return Err(invalid());
        }
        let text = crate::redact_secrets(text);
        let ledger = self.ledger();
        let id = ledger.key(source);
        // A redelivery after a policy change must never export a local fact
        // or resurrect a retired external fact in the local corpus.
        if self.kind == Namespace::Agent {
            ledger.pin(&id).await?;
        }
        if target.is_none() && self.kind == Namespace::Agent {
            let saved = self
                .state
                .store
                .add_memory(
                    &self.scope,
                    NewMemory {
                        source: "memory.v1".into(),
                        event_key: source.to_owned(),
                        content: text,
                        priority: 0,
                    },
                )
                .await?;
            return Ok(saved.id.to_string());
        }
        let pending = ledger.reserve(source, &id, &text, target.is_some()).await?;
        if let Some(b) = target.filter(|_| pending) {
            self.call(b, Op::Write, json!({"id":id,"text":text}))
                .await?;
            ledger.activate(&id).await?;
        }
        Ok(if self.kind == Namespace::Agent {
            id
        } else {
            source.into()
        })
    }

    pub(crate) async fn write(&self, source: &str, text: &str) -> Result<()> {
        self.retain(source, text).await.map(|_| ())
    }

    pub(crate) async fn search(&self, query: &str, limit: usize) -> Result<Vec<MemoryHit>> {
        if query.len() > 256 || query.contains('\0') {
            return Err(invalid());
        }
        let limit = limit.clamp(1, 50);
        if let Some(b) = self.authorize(Op::Search)? {
            let hits = self
                .call(
                    b,
                    Op::Search,
                    json!({"query":crate::redact_secrets(query),"limit":limit}),
                )
                .await?;
            return self.ledger().verified(hits, limit, None, self.kind).await;
        }
        if self.kind == Namespace::SuperAgent {
            return self.ledger().local(query, limit, None).await;
        }
        let rows = self
            .state
            .store
            .history_embeddings()
            .ok_or_else(unavailable)?
            .search_memories(&self.scope, query, limit)
            .await?;
        Ok(rows
            .into_iter()
            .map(|row| MemoryHit {
                source: row.id,
                text: row.text,
                created_at: row.created_at,
            })
            .collect())
    }

    pub(crate) async fn read(&self, source: &str) -> Result<Option<MemoryHit>> {
        if let Some(b) = self.authorize(Op::Read)? {
            let ledger = self.ledger();
            let id = ledger.reference(source, self.kind)?;
            if !ledger.live(&id).await? {
                return Ok(None);
            }
            let hits = self.call(b, Op::Read, json!({"id":id})).await?;
            return Ok(ledger.verified(hits, 1, Some(id), self.kind).await?.pop());
        }
        if self.kind == Namespace::SuperAgent {
            let ledger = self.ledger();
            return Ok(ledger.local("", 1, Some(ledger.key(source))).await?.pop());
        }
        let row = self
            .state
            .store
            .history_embeddings()
            .ok_or_else(unavailable)?
            .read_memory(&self.scope, source)
            .await?;
        Ok(row.map(|row| MemoryHit {
            source: row.id,
            text: row.text,
            created_at: row.created_at,
        }))
    }

    pub(crate) async fn forget(&self, source: &str) -> Result<()> {
        let target = self.authorize(Op::Forget)?;
        if target.is_none() && self.kind == Namespace::Agent {
            let id = source.parse::<i64>().map_err(|_| invalid())?;
            if id <= 0 || id.to_string() != source {
                return Err(invalid());
            }
            self.state.store.remove_memory(&self.scope, id).await?;
            self.state.hot_memory.invalidate(&self.scope);
            return Ok(());
        }
        let ledger = self.ledger();
        let id = ledger.reference(source, self.kind)?;
        // Commit revocation before any I/O to the provider. A failed purge is
        // retryable, even if a stale backend continues returning the record.
        ledger.retire(&id).await?;
        if let Some(b) = target {
            self.call(b, Op::Forget, json!({"id":id})).await?;
        }
        Ok(())
    }
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Request {
    Write { source: String, text: String },
    Read { source: String },
    Search { query: String, limit: Option<usize> },
    Forget { source: String },
}

pub(crate) async fn execute(
    state: &AppState,
    principal: Option<&cuemesh_core::platform::Principal>,
    headers: &http::HeaderMap,
    agent: &str,
    req: Request,
) -> Result<Value> {
    let principal = principal.ok_or(ServerError::Unauthorized)?;
    crate::context_recall::Recall::http(state, Some(axum::Extension(principal.clone())), headers)?;
    if matches!(req, Request::Write { .. } | Request::Forget { .. })
        && !principal
            .scopes
            .iter()
            .any(|s| matches!(s.as_str(), "*" | "account:write"))
    {
        return Err(ServerError::Forbidden);
    }
    if !crate::context_recall::valid_id(agent) {
        return Err(invalid());
    }
    let provider = ScopedMemory::agent(state, agent);
    match req {
        Request::Write { source, text } => {
            Ok(json!({"source":provider.retain(&source,&text).await?}))
        }
        Request::Read { source } => Ok(
            json!({"hit":provider.read(&source).await?.ok_or_else(||ServerError::NotFound("memory".into()))?}),
        ),
        Request::Search { query, limit } => {
            Ok(json!({"hits":provider.search(&query,limit.unwrap_or(15)).await?}))
        }
        Request::Forget { source } => {
            provider.forget(&source).await?;
            Ok(json!({"ok":true}))
        }
    }
}
