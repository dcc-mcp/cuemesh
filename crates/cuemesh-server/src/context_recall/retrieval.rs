//! Retrieval policy shared by the authenticated HTTP and Personal Agent tools.
//! Exact references always go straight to the source, outside this policy.
use super::*;
use crate::local_recall::{neighbors, Mode, Semantic};
use crate::memory_provider::ScopedMemory;
use cuemesh_persist::history_embeddings::{Passage, Selection};

#[derive(Clone, Copy)]
pub(super) enum Policy<'a> {
    Active,
    /// The evaluator supplies one literal term selected by a candidate.
    Replay(Option<&'a str>),
}

#[derive(Clone, Copy, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub(super) enum Corpus {
    #[default]
    History,
    Memory,
}

fn item(row: Passage) -> Option<Value> {
    if !valid_id(&row.agent) || !valid_id(&row.session) || !valid_id(&row.id) {
        return None;
    }
    let (kind, source) = match row.seq {
        Some(seq) if seq >= 0 && public_message(&row.id, &row.role) => (Kind::Message, "messages"),
        None if row.role == "memory" && row.session == "memory" => (Kind::Memory, "agent_memories"),
        _ => return None,
    };
    let reference = Reference {
        client_id: row.agent,
        context_id: row.session,
        record_id: row.id,
        kind,
    };
    let mut result = json!({
        "reference":reference,"source":source,"createdAt":bounded(&row.created_at,64).0,
        "summary":bounded(&row.text,SUMMARY_CHARS).0
    });
    if let Some(seq) = row.seq {
        result["seq"] = json!(seq);
        result["role"] = json!(row.role);
    }
    Some(result)
}

impl Recall<'_> {
    async fn lexical(
        &self,
        query: &SearchQuery,
        scope: &Selection,
        q: &str,
        limit: usize,
    ) -> Result<(Value, bool), ServerError> {
        let mut literal = match scope {
            Selection::Messages { .. } => self.search_text(query, q, limit).await?,
            Selection::Memories { agent } => self.memory_text(agent, q, limit).await?,
        };
        // Preserve canonical task/run references and exact message windows.
        // Identifiers and literal phrases always outrank loose term overlap.
        if literal["count"].as_u64().unwrap_or(0) > 0 {
            return Ok((literal, true));
        }
        let Some(index) = self.0.store.history_embeddings() else {
            return Ok((literal, false));
        };
        let page = index.ranked_terms(scope, q, limit).await?;
        if page.pending {
            crate::local_recall::continue_terms(self.0, scope);
        }
        let items = page.hits.into_iter().filter_map(item).collect::<Vec<_>>();
        literal["count"] = json!(items.len());
        literal["items"] = json!(items);
        literal["retrieval"] = json!({
            "used":if page.exact_id {"identifier"} else {"text"},
            "strong":page.strong,"lexicalPending":page.pending
        });
        Ok((literal, page.strong))
    }

    async fn memory_text(&self, agent: &str, q: &str, limit: usize) -> Result<Value, ServerError> {
        let provider = ScopedMemory::agent(self.0, agent);
        // Learned alternatives are local-only, including across a policy reload.
        if provider.external()? {
            return Err(ServerError::Forbidden);
        }
        self.provider_text(&provider, agent, q, limit).await
    }

    async fn provider_text(
        &self,
        provider: &ScopedMemory<'_>,
        agent: &str,
        q: &str,
        limit: usize,
    ) -> Result<Value, ServerError> {
        let external = provider.external()?;
        let items = provider
            .search(q, limit)
            .await?
            .into_iter()
            .map(|hit| Passage {
                agent: agent.into(),
                session: "memory".into(),
                role: "memory".into(),
                id: hit.source,
                seq: None,
                text: hit.text,
                created_at: hit.created_at,
            })
            .filter_map(item)
            .map(|mut v| {
                if external {
                    v["source"] = json!("memory.v1");
                }
                v
            })
            .collect::<Vec<_>>();
        Ok(json!({"count":items.len(),"items":items}))
    }

    pub(super) async fn read_memory(
        &self,
        reference: Reference,
        seq: Option<i64>,
    ) -> Result<Value, ServerError> {
        if seq.is_some() || reference.context_id != "memory" {
            return Err(ServerError::InvalidRequest(
                "invalid memory reference".into(),
            ));
        }
        let provider = ScopedMemory::agent(self.0, &reference.client_id);
        let source = if provider.external()? {
            "memory.v1"
        } else {
            "agent_memories"
        };
        let row = provider
            .read(&reference.record_id)
            .await?
            .ok_or_else(missing)?;
        let (content, truncated) = bounded(&row.text, CONTENT_CHARS);
        Ok(
            json!({"reference":reference, "source":source, "createdAt":bounded(&row.created_at,64).0,
            "content":content,"truncated":truncated}),
        )
    }

    pub(super) async fn retrieve(
        &self,
        query: &SearchQuery,
        q: &str,
        limit: usize,
        policy: Policy<'_>,
    ) -> Result<Value, ServerError> {
        let selection = match query.scope {
            Corpus::History => Selection::Messages {
                agent: query.client_id.clone(),
                session: query.context_id.clone(),
            },
            Corpus::Memory => {
                let agent = query.client_id.clone().ok_or_else(|| {
                    ServerError::InvalidRequest("memory recall requires clientId".into())
                })?;
                if query.context_id.as_deref().is_some_and(|s| s != "memory") {
                    return Err(ServerError::InvalidRequest("invalid memory context".into()));
                }
                let provider = ScopedMemory::agent(self.0, &agent);
                if provider.external()? {
                    // Neither replay samples nor local semantic fallbacks may cross this boundary.
                    if matches!(policy, Policy::Replay(_)) {
                        return Err(evolution::incomplete());
                    }
                    let mut result = self.provider_text(&provider, &agent, q, limit).await?;
                    result["retrieval"] = json!({"used":"provider"});
                    return Ok(result);
                }
                Selection::Memories { agent }
            }
        };
        let key = valid_id(q)
            && (q.starts_with("task_") || q.starts_with("run_") || q.starts_with("msg_"));
        if key {
            return match &selection {
                Selection::Messages { .. } => self.search_text(query, q, limit).await,
                Selection::Memories { agent } => self.memory_text(agent, q, limit).await,
            };
        }
        if query.retrieval != Mode::Semantic {
            let (mut result, strong) = self.lexical(query, &selection, q, limit).await?;
            if query.retrieval == Mode::Text || strong {
                if query.retrieval != Mode::Text && result["retrieval"].is_null() {
                    result["retrieval"] = json!({"used":"text"});
                }
                return Ok(result);
            }
            if result["retrieval"]["lexicalPending"] == true {
                if matches!(policy, Policy::Replay(_)) {
                    return Err(evolution::incomplete());
                }
            } else if let Some(client) = query.client_id.as_deref() {
                let active;
                let (revision, alternative) = match policy {
                    Policy::Active => {
                        active = evolution::active(self.0, client, query.scope).await?;
                        (active.0, active.1.alternative(q))
                    }
                    Policy::Replay(term) => (0, term),
                };
                if let Some(term) = alternative {
                    // Never forward learned text to an encoder, prompt or tool.
                    // Reuse the same scoped literal lookup, including revocation.
                    let mut secondary = match &selection {
                        Selection::Messages { .. } => self.search_text(query, term, limit).await?,
                        Selection::Memories { agent } => {
                            self.memory_text(agent, term, limit).await?
                        }
                    };
                    if secondary["count"].as_u64().unwrap_or(0) > 0 {
                        secondary["retrieval"] = json!({"used":"playbook","revision":revision});
                        return Ok(secondary);
                    }
                }
            }
        }
        // A long inference can outlive a session or memory. The database joins
        // the live source for both ranking and projection; never reuse a page
        // assembled before a fallback that may have crossed a revocation.
        let semantic = neighbors(self.0, selection.clone(), q, limit).await;
        if matches!(semantic, Semantic::Unavailable) && matches!(policy, Policy::Replay(_)) {
            return Err(evolution::incomplete());
        }
        if let Semantic::Page(result) = semantic {
            if matches!(policy, Policy::Replay(_)) && (result.pending != 0 || result.truncated) {
                return Err(evolution::incomplete());
            }
            let items = result
                .hits
                .into_iter()
                .filter_map(|(v, score)| {
                    let mut value = item(v)?;
                    value["similarity"] = json!(score);
                    Some(value)
                })
                .collect::<Vec<_>>();
            if !items.is_empty() {
                return Ok(json!({"count":items.len(),"items":items,"retrieval":{
                    "used":"semantic","vectorsScored":result.scored,"pending":result.pending,
                    "semanticWindowTruncated":result.truncated
                }}));
            }
        }
        let (mut results, _) = self.lexical(query, &selection, q, limit).await?;
        if results["retrieval"].is_null() {
            results["retrieval"] = json!({"used":"text"});
        }
        results["retrieval"]["semanticFallback"] = json!(true);
        Ok(results)
    }
}
