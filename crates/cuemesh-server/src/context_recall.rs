//! Read-only references into the account's existing message log and runs.
//! Neither client-supplied identifiers nor historical DCC targets are capabilities.
use super::*;
use axum::Extension;
use cuemesh_core::platform::{AuthMethod, Principal};
use std::collections::hash_map::Entry;

const MAX_HITS: usize = 50;
const MAX_CANDIDATES: usize = 200; // Store::search_messages_fts hard limit.
const SUMMARY_CHARS: usize = 180;
const CONTENT_CHARS: usize = 4096;
const MAX_RECEIPTS: usize = 12;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct SearchQuery {
    q: String,
    client_id: Option<String>,
    context_id: Option<String>,
    limit: Option<usize>,
}

#[derive(Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
enum Kind {
    Message,
    Plan,
    Run,
    Receipt,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Reference {
    client_id: String,
    context_id: String,
    record_id: String,
    kind: Kind,
}

impl Reference {
    fn with_kind(&self, kind: Kind) -> Self {
        Self {
            kind,
            ..self.clone()
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ReadQuery {
    kind: Option<Kind>,
    seq: Option<i64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ReadRequest {
    reference: Reference,
    seq: Option<i64>,
}

pub(super) async fn search_handler(
    accounts::ScopedState(state): accounts::ScopedState,
    principal: Option<Extension<Principal>>,
    headers: HeaderMap,
    Query(query): Query<SearchQuery>,
) -> Result<impl IntoResponse, ServerError> {
    let recall = Recall::http(&state, principal, &headers)?;
    Ok((
        [(header::CACHE_CONTROL, "private, no-store")],
        Json(recall.search(query).await?),
    ))
}

pub(super) async fn read_handler(
    accounts::ScopedState(state): accounts::ScopedState,
    principal: Option<Extension<Principal>>,
    headers: HeaderMap,
    Path((client_id, context_id, record_id)): Path<(String, String, String)>,
    Query(query): Query<ReadQuery>,
) -> Result<impl IntoResponse, ServerError> {
    let recall = Recall::http(&state, principal, &headers)?;
    let kind = query.kind.unwrap_or(if query.seq.is_some() {
        Kind::Message
    } else {
        Kind::Run
    });
    let reference = Reference {
        client_id,
        context_id,
        record_id,
        kind,
    };
    let result = recall
        .read(ReadRequest {
            reference,
            seq: query.seq,
        })
        .await?;
    Ok(([(header::CACHE_CONTROL, "private, no-store")], Json(result)))
}

fn missing() -> ServerError {
    ServerError::NotFound("context record".into())
}

fn valid_id(id: &str) -> bool {
    identifier(id, "id").is_ok()
        && id == id.trim()
        && !matches!(id, "." | "..")
        && !id.contains(['/', '\\'])
}

fn visible(meta: &Value, id: &str) -> bool {
    meta.is_object()
        && meta.get(id).is_none_or(|entry| {
            entry.is_object()
                && ["deleted", "archived", "private", "hidden"]
                    .iter()
                    .all(|key| entry.get(*key).is_none_or(|value| value == false))
        })
}

fn public_message(id: &str, role: &str) -> bool {
    valid_id(id) && !id.starts_with("compact_cp_") && matches!(role, "user" | "assistant")
}

/// Constructed only from the authenticated HTTP principal or a live Personal Agent turn.
pub(super) struct Recall<'a>(&'a AppState);

impl<'a> Recall<'a> {
    fn http(
        state: &'a AppState,
        principal: Option<Extension<Principal>>,
        headers: &HeaderMap,
    ) -> Result<Self, ServerError> {
        let Extension(p) = principal.ok_or(ServerError::Unauthorized)?;
        // A browser cookie also maps to StaticToken. Require the actual owner
        // credential for the default store, never anonymous loopback ownership.
        let allowed = if state.account_id == accounts::DEFAULT_ACCOUNT_ID {
            accounts::require_owner(&p).is_ok()
                && state.token.as_deref().is_some_and(|t| !t.is_empty())
                && has_api_token(state, headers)
        } else {
            p.has_role("account-user")
        };
        if !allowed
            || p.auth_method != AuthMethod::StaticToken
            || p.tenant_id != state.account_id
            || !p
                .scopes
                .iter()
                .any(|s| matches!(s.as_str(), "*" | "account:read"))
        {
            return Err(ServerError::Forbidden);
        }
        Ok(Self(state))
    }

    pub(super) async fn for_turn(
        state: &'a AppState,
        agent: &str,
        session: Option<&str>,
        run: &str,
        generation: i64,
    ) -> Result<Self, ServerError> {
        let session = session.ok_or(ServerError::Forbidden)?;
        if !valid_id(agent)
            || !valid_id(run)
            || session != personal::personal_session_id(agent)
            || (state.account_id == accounts::DEFAULT_ACCOUNT_ID
                && state.token.as_deref().is_none_or(str::is_empty))
            || (state.account_id != accounts::DEFAULT_ACCOUNT_ID
                && !state
                    .accounts
                    .active_account_ids()
                    .contains(&state.account_id))
        {
            return Err(ServerError::Forbidden);
        }
        // Generic task submissions can choose a source and lane. Only the
        // scoped session-run route reserves "web" and uses the session itself
        // as the lane. A personal lane label alone is not proof of origin.
        let task = state
            .store
            .get_task(run)
            .await?
            .ok_or(ServerError::Forbidden)?;
        if task.source != "web"
            || task.kind != "prompt"
            || task.status != "running"
            || task.agent_id != agent
            || task.session_id.as_deref() != Some(session)
            || task.thread_id.as_deref() != Some(session)
            || task.lease_generation != generation
            || generation <= 0
            || task
                .lease_until
                .as_deref()
                .and_then(|until| chrono::DateTime::parse_from_rfc3339(until).ok())
                .is_none_or(|until| until <= Utc::now())
            || state.store.run_parent(run).await?.is_some()
        {
            return Err(ServerError::Forbidden);
        }
        let (_, meta) = load_session_threads_meta(state).await?;
        if Self(state).client(&meta, session).await?.as_deref() != Some(agent) {
            return Err(ServerError::Forbidden);
        }
        Ok(Self(state))
    }

    async fn client(&self, meta: &Value, id: &str) -> Result<Option<String>, ServerError> {
        if !valid_id(id) || !visible(meta, id) {
            return Ok(None);
        }
        Ok(self
            .0
            .store
            .get_session(id)
            .await?
            .filter(|s| {
                s.id == id
                    && valid_id(&s.agent_id)
                    && !matches!(s.status.as_str(), "deleted" | "archived")
            })
            .map(|s| s.agent_id))
    }

    pub(super) async fn search(&self, query: SearchQuery) -> Result<Value, ServerError> {
        let q = query.q.trim();
        if q.len() > 256
            || q.chars().any(char::is_control)
            || !q.chars().any(char::is_alphanumeric)
            || query
                .client_id
                .iter()
                .chain(&query.context_id)
                .any(|s| !valid_id(s))
        {
            return Err(ServerError::InvalidRequest(
                "invalid context search or identifier".into(),
            ));
        }
        let limit = query.limit.unwrap_or(15).clamp(1, MAX_HITS);
        let (_, meta) = load_session_threads_meta(self.0).await?;
        let mut clients = HashMap::new();
        if let Some(id) = &query.context_id {
            let client = self.client(&meta, id).await?.ok_or_else(missing)?;
            if query.client_id.as_ref().is_some_and(|c| c != &client) {
                return Err(missing());
            }
            clients.insert(id.clone(), Some(client));
        }

        let mut items = Vec::new();
        if valid_id(q) && (q.starts_with("run_") || q.starts_with("task_")) {
            if let Some(item) = self.exact_run(q, &query, &meta).await? {
                items.push(item);
                if items.len() == limit {
                    return Ok(json!({"count": items.len(), "items": items}));
                }
            }
        }

        // Push the session filter down. The Store cannot filter by agent or
        // thread metadata, so over-fetch a single bounded page, never a timeline.
        let candidates = if query.client_id.is_some() && query.context_id.is_none() {
            MAX_CANDIDATES
        } else {
            (limit * 4).min(MAX_CANDIDATES)
        };
        let hits = self
            .0
            .store
            .search_messages_fts(query.context_id.as_deref(), q, candidates)
            .await?;
        for hit in hits {
            if !public_message(&hit.message_id, &hit.role)
                || hit.seq < 0
                || query
                    .context_id
                    .as_ref()
                    .is_some_and(|id| id != &hit.session_id)
            {
                continue;
            }
            let owner = match clients.entry(hit.session_id.clone()) {
                Entry::Occupied(entry) => entry.into_mut(),
                Entry::Vacant(entry) => entry.insert(self.client(&meta, &hit.session_id).await?),
            };
            let Some(client) = owner.as_ref() else {
                continue;
            };
            if query.client_id.as_ref().is_some_and(|c| c != client) {
                continue;
            }
            // Remove FTS highlighting before redaction, including matches on
            // the key in a password/token assignment.
            let snippet = hit.snippet.replace(['«', '»'], "");
            let mut item = json!({
                "reference": Reference {
                    client_id: client.clone(), context_id: hit.session_id.clone(),
                    record_id: hit.message_id.clone(), kind: Kind::Message,
                },
                "seq": hit.seq, "source": "messages", "role": hit.role,
                "createdAt": bounded(&hit.created_at, 64).0,
                "summary": bounded(snippet.trim_start_matches('…'), SUMMARY_CHARS).0,
            });
            // The naming convention is a hint only. Imports can use arbitrary IDs.
            if let Some(id) = hit
                .message_id
                .strip_prefix("msg_")
                .and_then(|s| {
                    s.strip_suffix(if hit.role == "user" {
                        "_user"
                    } else {
                        "_assistant"
                    })
                })
                .filter(|id| valid_id(id))
            {
                if let Some(task) = self.0.store.get_task(id).await?.filter(|t| {
                    t.kind == "prompt"
                        && t.agent_id == *client
                        && t.session_id.as_ref() == Some(&hit.session_id)
                }) {
                    item["runReference"] = json!(Reference {
                        client_id: task.agent_id,
                        context_id: hit.session_id,
                        record_id: task.id,
                        kind: Kind::Run,
                    });
                }
            }
            items.push(item);
            if items.len() == limit {
                break;
            }
        }
        Ok(json!({"count": items.len(), "items": items}))
    }

    /// A known run ID can resolve even before a user message was persisted.
    /// Never enumerate all tasks/runs or fetch event payloads on the search path.
    async fn exact_run(
        &self,
        id: &str,
        query: &SearchQuery,
        meta: &Value,
    ) -> Result<Option<Value>, ServerError> {
        let store = &self.0.store;
        let (session, agent, source, kind, status) = if let Some(t) = store.get_task(id).await? {
            (t.session_id, t.agent_id, "tasks", Kind::Run, t.status)
        } else if let Some(r) = store.get_run(id).await? {
            let kind = if r.kind == "mcp-tool" && r.finished_at.is_some() {
                Kind::Receipt
            } else {
                Kind::Run
            };
            (r.session_id, r.agent_id, "runs", kind, r.status)
        } else {
            return Ok(None);
        };
        let Some(context_id) = session else {
            return Ok(None);
        };
        if query.context_id.as_ref().is_some_and(|s| s != &context_id)
            || query.client_id.as_ref().is_some_and(|s| s != &agent)
            || self.client(meta, &context_id).await?.as_ref() != Some(&agent)
        {
            return Ok(None);
        }
        Ok(Some(json!({
            "reference": Reference { client_id: agent, context_id, record_id: id.into(), kind },
            "source": source, "summary": bounded(&status, 48).0,
        })))
    }

    pub(super) async fn read(&self, request: ReadRequest) -> Result<Value, ServerError> {
        let r = request.reference;
        if ![&r.client_id, &r.context_id, &r.record_id]
            .iter()
            .all(|id| valid_id(id))
        {
            return Err(ServerError::InvalidRequest(
                "invalid context reference".into(),
            ));
        }
        let (_, meta) = load_session_threads_meta(self.0).await?;
        if self.client(&meta, &r.context_id).await?.as_ref() != Some(&r.client_id) {
            return Err(missing());
        }
        match (r.kind, request.seq) {
            (Kind::Message | Kind::Plan, Some(seq)) if seq >= 0 => {
                let message = self
                    .0
                    .store
                    .read_message_window(&r.context_id, seq, seq, 1)
                    .await?
                    .pop()
                    .filter(|m| {
                        m.id == r.record_id
                            && m.session_id == r.context_id
                            && m.seq == seq
                            && public_message(&m.id, &m.role)
                    })
                    .ok_or_else(missing)?;
                let (content, truncated) = bounded(&message.content, CONTENT_CHARS);
                let mut result = json!({
                    "reference": r, "source": "messages", "seq": seq, "role": message.role,
                    "createdAt": bounded(&message.created_at, 64).0, "content": content,
                    "truncated": truncated,
                });
                // Studio validates the fenced plan, historical target and completed
                // assistant task. Inspect only this message, never a different
                // instance's last plan or the live gateway. Omit raw receipts.
                if let Some(plan) = studio::history_receipt(
                    self.0,
                    std::slice::from_ref(&message),
                    &r.client_id,
                    message.context.as_ref(),
                )
                .await?
                {
                    result["plan"] = json!({
                        "status": plan["status"].as_str().map(|s| bounded(s, 64).0),
                        "completedSteps": plan["completed_steps"].as_u64(),
                    });
                    if r.kind == Kind::Message {
                        result["planReference"] = json!(r.with_kind(Kind::Plan));
                    }
                } else if r.kind == Kind::Plan {
                    return Err(missing());
                }
                Ok(result)
            }
            (Kind::Run | Kind::Receipt, None) => self.read_run(&r, &meta).await,
            _ => Err(ServerError::InvalidRequest(
                "supply a non-negative seq only for messages and plans".into(),
            )),
        }
    }

    async fn read_run(&self, r: &Reference, meta: &Value) -> Result<Value, ServerError> {
        let store = &self.0.store;
        if let Some(task) = store.get_task(&r.record_id).await? {
            if task.agent_id != r.client_id || task.session_id.as_ref() != Some(&r.context_id) {
                return Err(missing());
            }
            let events = store
                .event_page(&r.context_id, Some(&r.record_id), -1)
                .await?;
            let receipts: Vec<_> = events
                .iter()
                .filter(|e| {
                    e.session_id == r.context_id
                        && e.data["run_id"] == r.record_id
                        && matches!(
                            e.event_type.as_str(),
                            "prompt.tool.completed" | "prompt.tool.failed"
                        )
                })
                .take(MAX_RECEIPTS)
                .map(|e| {
                    json!({
                        "eventSeq": e.seq, "eventType": e.event_type,
                        "tool": bounded(e.data["tool_name"].as_str().unwrap_or_default(), 96).0,
                        "status": bounded(e.data["status"].as_str().unwrap_or_default(), 48).0,
                    })
                })
                .collect();
            if r.kind == Kind::Receipt && receipts.is_empty() {
                return Err(missing());
            }
            let mut result = json!({
                "reference": r, "source": "tasks", "status": bounded(&task.status, 48).0,
                "runKind": bounded(&task.kind, 64).0, "receipts": receipts,
                "createdAt": bounded(&task.created_at, 64).0,
            });
            if r.kind == Kind::Run {
                if !receipts.is_empty() {
                    result["receiptReference"] = json!(r.with_kind(Kind::Receipt));
                }
                let (content, truncated) = bounded(&task.prompt, CONTENT_CHARS);
                result["content"] = json!(content);
                result["truncated"] = json!(truncated);
                if let Some(parent) = self.parent_reference(&task.id, meta).await? {
                    result["parentReference"] = json!(parent);
                }
            }
            return Ok(result);
        }

        let run = store
            .get_run(&r.record_id)
            .await?
            .filter(|run| {
                run.agent_id == r.client_id && run.session_id.as_ref() == Some(&r.context_id)
            })
            .ok_or_else(missing)?;
        let has_receipt = run.kind == "mcp-tool" && run.finished_at.is_some();
        if r.kind == Kind::Receipt && !has_receipt {
            return Err(missing());
        }
        let mut result = json!({
            "reference": r, "source": "runs", "runKind": bounded(&run.kind, 64).0,
            "status": bounded(&run.status, 48).0, "createdAt": bounded(&run.created_at, 64).0,
            "tool": run.tool.as_deref().map(|name| bounded(name, 96).0),
        });
        if has_receipt && r.kind == Kind::Run {
            result["receiptReference"] = json!(r.with_kind(Kind::Receipt));
        }
        Ok(result)
    }

    async fn parent_reference(
        &self,
        id: &str,
        meta: &Value,
    ) -> Result<Option<Reference>, ServerError> {
        let Some(link) = self.0.store.run_parent(id).await? else {
            return Ok(None);
        };
        let Some(parent) = self.0.store.get_task(&link.parent_run_id).await? else {
            return Ok(None);
        };
        let Some(context_id) = parent.session_id else {
            return Ok(None);
        };
        if !valid_id(&parent.id)
            || self.client(meta, &context_id).await?.as_ref() != Some(&parent.agent_id)
        {
            return Ok(None);
        }
        Ok(Some(Reference {
            client_id: parent.agent_id,
            context_id,
            record_id: parent.id,
            kind: Kind::Run,
        }))
    }
}

fn bounded(text: &str, limit: usize) -> (String, bool) {
    // Historical imports can be much larger than the output budget. Bound the
    // scratch space as well, leaving some room for redaction to shorten words.
    let end = text.char_indices().nth(limit * 2).map(|(pos, _)| pos);
    let prefix = &text[..end.unwrap_or(text.len())];
    let clean = redact_secrets(prefix);
    // Imported messages may contain headers, credential URLs or JSON rather
    // than the key=value pairs understood by the standard redactor.
    let lower = clean.to_ascii_lowercase();
    let normalized: String = lower
        .chars()
        .filter(|c| !c.is_whitespace() && !matches!(c, '"' | '\''))
        .collect();
    if [
        accounts::ACCOUNT_TOKEN_PREFIX,
        subscriptions::RELAY_PREFIX,
        sync::NODE_PREFIX,
        "authorization:",
        "token:",
        "password:",
        "secret:",
        "api_key:",
        "apikey:",
        "access_token=",
        "privatekey-----",
    ]
    .iter()
    .any(|marker| normalized.contains(marker))
        || lower.contains("bearer ")
    {
        return ("[REDACTED]".into(), end.is_some());
    }
    let mut chars = clean.chars();
    let value = chars.by_ref().take(limit).collect();
    (value, end.is_some() || chars.next().is_some())
}

#[cfg(test)]
pub(super) mod tests;
