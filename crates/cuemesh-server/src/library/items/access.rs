//! Authentication picks the store. Only live, visible records in that store
//! can supply a session or a project, never a request filter or publisher hint.
use super::public::Labels;
use crate::{
    automation_mcp::{local_project_id, validated_directory},
    resource_access::{Operation, Policy},
    runtime_policy, AppState, ServerError,
};
use cuemesh_core::library::OutputAssetRecord;
use cuemesh_persist::artifact_catalog::library::registration::{Anchor, SOURCE};
use serde::Serialize;
use serde_json::Value;
use std::{
    collections::{HashMap, HashSet},
    path::Path,
};

fn project_id(directory: &str) -> String {
    // Match the canonical drive spelling used by the project registry while
    // preserving the exact session label used by Desktop filters.
    #[cfg(windows)]
    let path = directory.replace('/', "\\");
    #[cfg(windows)]
    let directory = path.as_str();
    local_project_id(directory.trim_end_matches(std::path::MAIN_SEPARATOR))
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(super) struct Project {
    pub project: String,
    pub project_id: String,
}

#[derive(Clone)]
pub(super) struct Session {
    pub id: String,
    pub agent: String,
    pub project: Option<Project>,
}

pub(super) struct Access<'a> {
    pub state: &'a AppState,
    pub labels: Labels<'a>,
    pub threads_revision: i64,
    pub partial: bool,
    pub truncated: bool,
    policy: Policy,
    threads: Value,
    sessions: HashMap<String, Option<Session>>,
}

impl<'a> Access<'a> {
    pub async fn new(state: &'a AppState) -> Result<Self, ServerError> {
        let policy = state.policy()?;
        policy.node("local").require(Operation::Read)?;
        let (threads_revision, threads) = crate::load_session_threads_meta(state)
            .await
            .unwrap_or_default();
        Ok(Self {
            state,
            labels: Labels::new(state),
            threads_revision,
            partial: !threads.is_object(),
            truncated: false,
            policy,
            threads,
            sessions: HashMap::new(),
        })
    }

    pub fn require_change(&self, agent: &str) -> Result<(), ServerError> {
        self.policy.node("local").require(Operation::Change)?;
        self.state
            .directory
            .agent(agent)
            .map(|entry| self.policy.agent(entry))
            .unwrap_or_else(|_| self.policy.runtime(agent))
            .require(Operation::Change)
    }

    pub fn agent_allowed(&self, agent: &str) -> bool {
        self.labels.id(agent)
            && self
                .state
                .directory
                .agent(agent)
                .map(|entry| self.policy.agent(entry))
                .unwrap_or_else(|_| self.policy.runtime(agent))
                .require(Operation::Read)
                .is_ok()
    }

    pub async fn session(&mut self, id: &str) -> Option<Session> {
        if !self.threads.is_object() || !self.labels.id(id) {
            return None;
        }
        if let Some(found) = self.sessions.get(id) {
            return found.clone();
        }
        let found = match self.lookup(id).await {
            Ok(found) => found,
            Err(_) => {
                self.partial = true;
                None
            }
        };
        self.sessions.insert(id.to_owned(), found.clone());
        found
    }

    async fn lookup(&self, id: &str) -> Result<Option<Session>, ServerError> {
        let store = self.state.store.as_ref();
        let Some(agent) = store.visible_context_client(id).await? else {
            return Ok(None);
        };
        if !self.agent_allowed(&agent) {
            return Ok(None);
        }
        match runtime_policy::ensure_session_not_revoked(store, id, &self.state.account_id).await {
            Ok(Some(policy)) if policy.session_id != id => return Ok(None),
            Err(ServerError::Forbidden | ServerError::Conflict(_)) => return Ok(None),
            Err(error) => return Err(error),
            _ => {}
        }
        let meta = &self.threads[id];
        if meta
            .get("account_id")
            .is_some_and(|v| v.as_str() != Some(self.state.account_id.as_str()))
            || meta
                .get("agent_id")
                .is_some_and(|v| v.as_str() != Some(agent.as_str()))
        {
            return Ok(None);
        }
        let project = self.project(&agent, meta)?;
        Ok(Some(Session {
            id: id.to_owned(),
            agent,
            project,
        }))
    }

    fn project(&self, agent: &str, meta: &Value) -> Result<Option<Project>, ServerError> {
        let directory = |field: &str| -> Result<Option<String>, ServerError> {
            if meta[field].is_null() {
                return Ok(None);
            }
            let path = meta[field]
                .as_str()
                .filter(|p| self.labels.project(p))
                .ok_or(ServerError::Forbidden)?;
            // Validate only the already-bound project directory. Never resolve
            // a query parameter, an output path, or the current active project.
            let checked = validated_directory(self.state, agent, path)?;
            if !crate::worktree_reclaim::same_path(Path::new(&checked), Path::new(path)) {
                return Err(ServerError::Forbidden);
            }
            Ok(Some(path.to_owned()))
        };
        let base = directory("project_dir")?;
        if !meta["project_id"].is_null()
            && !base
                .as_deref()
                .is_some_and(|dir| meta["project_id"] == project_id(dir))
        {
            return Err(ServerError::Forbidden);
        }
        Ok(directory("worktree_path")?.or(base).map(|project| Project {
            project_id: project_id(&project),
            project,
        }))
    }

    /// A Space may have a project but no thread. Validate a matching live
    /// project binding without attributing the Space to that conversation.
    pub async fn projects(&mut self, wanted: &HashSet<String>) -> Vec<Session> {
        if wanted.is_empty() {
            return vec![];
        }
        const MAX_BINDINGS: usize = 4096;
        let Some(threads) = self.threads.as_object() else {
            return vec![];
        };
        if threads.len() > MAX_BINDINGS {
            self.truncated = true;
        }
        let ids: Vec<_> = threads
            .iter()
            .take(MAX_BINDINGS)
            .filter_map(|(id, meta)| {
                let dir = meta["worktree_path"]
                    .as_str()
                    .or_else(|| meta["project_dir"].as_str())?;
                (dir.len() <= 1024 && wanted.contains(&project_id(dir))).then(|| id.clone())
            })
            .take(super::super::MAX_OUTPUTS + 1)
            .collect();
        if ids.len() > super::super::MAX_OUTPUTS {
            self.truncated = true;
        }
        let mut granted = Vec::new();
        for id in ids.into_iter().take(super::super::MAX_OUTPUTS) {
            if let Some(session) = self.session(&id).await {
                granted.push(session);
            }
        }
        granted
    }

    pub async fn parent(&mut self, child: &Session, hint: Option<&str>) -> Option<String> {
        let id = hint.filter(|id| *id != child.id.as_str() && self.labels.id(id))?;
        let (_, link) = self
            .state
            .store
            .settings(&format!("session:{}:subagent", child.id))
            .await
            .ok()?;
        if link["parent_session_id"] != id {
            return None;
        }
        let parent = self.session(id).await?;
        if parent.project != child.project {
            return None;
        }
        let (_, roster) = self
            .state
            .store
            .settings(&format!("session:{id}:subagents"))
            .await
            .ok()?;
        roster["children"]
            .as_array()?
            .iter()
            .any(|entry| {
                entry["session_id"] == child.id
                    && entry["agent_id"] == child.agent
                    && entry["proposal_id"].is_string()
                    && entry["proposal_id"] == link["proposal_id"]
            })
            .then_some(parent.id)
    }

    /// Resolve only public assistant identifiers. Do not read a message body,
    /// a user turn, a prompt or private context for Library discovery.
    pub async fn anchor(
        &mut self,
        session: &Session,
        row: &OutputAssetRecord,
    ) -> Option<(String, u64)> {
        if row.message_id.is_none() && row.turn_index.is_none() {
            return None;
        }
        if row
            .message_id
            .as_deref()
            .is_some_and(|s| !self.labels.id(s))
        {
            return None;
        }
        let run = if row.metadata.get("source").and_then(Value::as_str) == Some(SOURCE) {
            Some(
                row.metadata
                    .get("run_id")?
                    .as_str()
                    .filter(|s| self.labels.id(s))?
                    .to_owned(),
            )
        } else {
            None
        };
        let hint = Anchor {
            session: session.id.clone(),
            agent: session.agent.clone(),
            run,
            message: row.message_id.clone(),
            seq: row.turn_index.map(i64::try_from).transpose().ok()?,
        };
        let (id, seq) = match self.state.store.publication_anchor(hint).await {
            Ok(value) => value?,
            Err(_) => {
                self.partial = true;
                return None;
            }
        };
        let seq = u64::try_from(seq).ok()?;
        (self.labels.id(&id) && !id.starts_with("compact_cp_")).then_some((id, seq))
    }
}
