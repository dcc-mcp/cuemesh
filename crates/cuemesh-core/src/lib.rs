pub mod app_registry_contract;
pub mod bot_template_contract;
pub mod deployment;
pub mod harness;
pub mod library;
pub mod mesh;
pub mod notification;
pub mod platform;
pub mod runtime_registry;
pub mod surface_contract;
pub mod usage;
pub mod work_tracker;

use async_trait::async_trait;
use cuemesh_manifest::{
    AgentManifest, AgentType, Capabilities, Capability, ManifestRecord, ManifestSet,
    McpCatalogEntry,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::Arc;
use thiserror::Error;

#[derive(Debug, Clone, Serialize)]
pub struct AgentView {
    pub id: String,
    #[serde(rename = "type")]
    pub agent_type: AgentType,
    pub name: Option<String>,
    pub avatar: Option<String>,
    pub provider: Option<String>,
    pub model: Option<String>,
    pub description: Option<String>,
    pub instructions: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transport: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub available: Option<bool>,
    /// True while a local runtime probe is in flight. `available` still holds
    /// the last known answer during that window so callers can act in parallel.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub available_pending: Option<bool>,
    /// Whether the agent can serve chat turns. This follows the same rule as
    /// prompt admission (model-api transport or an ACP entrypoint) and stays
    /// independent of runtime availability: an MCP-only agent may be available
    /// yet still not be promptable.
    pub can_chat: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_concurrent_runs: Option<usize>,
    pub capabilities: Capabilities,
    pub manifests: Vec<ManifestView>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ManifestView {
    pub id: String,
    pub path: String,
    pub order: u32,
}

#[derive(Debug, Clone, Serialize)]
pub struct SkillView {
    pub id: String,
    pub name: String,
    pub description: Option<String>,
    pub version: Option<String>,
    pub source: String,
    pub drift: bool,
    pub invocable: bool,
    pub enabled: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct McpServerView {
    pub id: String,
    pub name: String,
    pub description: Option<String>,
    pub transport: Option<String>,
    pub enabled: bool,
    pub source: String,
    pub drift: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct ToolView {
    pub name: String,
    pub description: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ResourceList<T> {
    pub status: Capability,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub items: Option<Vec<T>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// Whether `items` is the complete inventory (`true`) or only a bounded
    /// result window (`false`). Absent when completeness is not determined.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub complete: Option<bool>,
}

impl<T> ResourceList<T> {
    pub fn supported(items: Vec<T>) -> Self {
        Self {
            status: Capability::Supported,
            items: Some(items),
            reason: None,
            complete: None,
        }
    }

    /// A listing proven to contain every resolvable item.
    pub fn supported_complete(items: Vec<T>) -> Self {
        Self {
            status: Capability::Supported,
            items: Some(items),
            reason: None,
            complete: Some(true),
        }
    }

    /// A listing that may omit items, for example a single Gateway search
    /// window or a keyword search. The reason explains the limitation.
    pub fn supported_bounded(items: Vec<T>, reason: impl Into<String>) -> Self {
        Self {
            status: Capability::Supported,
            items: Some(items),
            reason: Some(reason.into()),
            complete: Some(false),
        }
    }

    pub fn unknown(reason: impl Into<String>) -> Self {
        Self {
            status: Capability::Unknown,
            items: None,
            reason: Some(reason.into()),
            complete: None,
        }
    }

    pub fn unsupported(reason: impl Into<String>) -> Self {
        Self {
            status: Capability::Unsupported,
            items: None,
            reason: Some(reason.into()),
            complete: None,
        }
    }
}

#[derive(Debug, Error)]
pub enum DirectoryError {
    #[error("agent not found: {0}")]
    AgentNotFound(String),
    #[error("skill not found for agent {agent_id}: {skill_id}")]
    SkillNotFound { agent_id: String, skill_id: String },
    #[error("MCP server not found for agent {agent_id}: {server_id}")]
    McpServerNotFound { agent_id: String, server_id: String },
}

#[derive(Debug, Clone)]
pub struct Directory {
    set: Arc<ManifestSet>,
}

impl Directory {
    pub fn new(set: ManifestSet) -> Self {
        Self { set: Arc::new(set) }
    }

    pub fn set(&self) -> &ManifestSet {
        &self.set
    }

    pub fn team(&self) -> &cuemesh_manifest::TeamManifest {
        &self.set.team
    }

    pub fn agent(&self, id: &str) -> Result<&AgentManifest, DirectoryError> {
        self.set
            .agent(id)
            .ok_or_else(|| DirectoryError::AgentNotFound(id.to_string()))
    }

    pub fn agent_view(&self, id: &str) -> Result<AgentView, DirectoryError> {
        let agent = self.agent(id)?;
        let transport = if agent.agent_type == AgentType::ModelApi {
            Some("model-api".to_string())
        } else {
            None
        };
        Ok(AgentView {
            id: agent.id.clone(),
            agent_type: agent.agent_type,
            name: agent.name.clone(),
            avatar: agent.avatar.clone(),
            provider: agent.provider.clone(),
            model: agent.model.clone(),
            description: agent.description.clone(),
            instructions: agent.instructions.clone(),
            role: agent.role.clone(),
            tags: agent.tags.clone(),
            transport,
            available: None,
            available_pending: None,
            can_chat: agent.agent_type == AgentType::ModelApi
                || agent.entrypoints.contains_key("acp"),
            max_concurrent_runs: agent.max_concurrent_runs,
            capabilities: agent.capabilities.clone(),
            manifests: self
                .set
                .manifests_for(id)
                .into_iter()
                .map(manifest_view)
                .collect(),
        })
    }

    pub fn agent_views(&self) -> Vec<AgentView> {
        self.set
            .team
            .agents
            .iter()
            .filter_map(|agent| self.agent_view(&agent.id).ok())
            .collect()
    }

    pub fn manifest(&self, id: &str) -> Option<&ManifestRecord> {
        self.set.files.iter().find(|file| file.id == id)
    }

    pub fn manifests_for(&self, id: &str) -> Result<Vec<ManifestView>, DirectoryError> {
        self.agent(id)?;
        Ok(self
            .set
            .manifests_for(id)
            .into_iter()
            .map(manifest_view)
            .collect())
    }

    pub fn skills(&self, id: &str) -> Result<ResourceList<SkillView>, DirectoryError> {
        let agent = self.agent(id)?;
        if agent.capabilities.skills == Capability::Unsupported {
            return Ok(ResourceList::unsupported(
                "agent declares skills unsupported",
            ));
        }
        let items = agent
            .skills
            .items
            .iter()
            .filter(|binding| binding.enabled != Some(false))
            .filter_map(|binding| {
                let catalog = self.set.skill_catalog(&binding.reference);
                catalog.map(|entry| SkillView {
                    id: entry.id.clone(),
                    name: entry.name.clone().unwrap_or_else(|| entry.id.clone()),
                    description: entry.description.clone(),
                    version: binding.version.clone(),
                    source: "declared".to_string(),
                    drift: false,
                    invocable: false,
                    enabled: binding.enabled != Some(false),
                })
            })
            .collect::<Vec<_>>();
        if !items.is_empty() || agent.capabilities.skills == Capability::Supported {
            Ok(ResourceList::supported(items))
        } else {
            Ok(ResourceList::unknown(
                "skill support has not been confirmed",
            ))
        }
    }

    pub fn skill(&self, agent_id: &str, skill_id: &str) -> Result<SkillView, DirectoryError> {
        self.skills(agent_id)?
            .items
            .unwrap_or_default()
            .into_iter()
            .find(|skill| skill.id == skill_id)
            .ok_or_else(|| DirectoryError::SkillNotFound {
                agent_id: agent_id.to_string(),
                skill_id: skill_id.to_string(),
            })
    }

    pub fn mcp_servers(&self, id: &str) -> Result<ResourceList<McpServerView>, DirectoryError> {
        let agent = self.agent(id)?;
        if agent.capabilities.mcp == Capability::Unsupported {
            return Ok(ResourceList::unsupported("agent declares MCP unsupported"));
        }
        let items = agent
            .mcp_servers
            .items
            .iter()
            .filter_map(|binding| {
                self.set
                    .mcp_catalog(&binding.reference)
                    .map(|entry| mcp_view(entry, binding.enabled != Some(false)))
            })
            .collect::<Vec<_>>();
        if !items.is_empty() || agent.capabilities.mcp == Capability::Supported {
            Ok(ResourceList::supported(items))
        } else {
            Ok(ResourceList::unknown("MCP support has not been confirmed"))
        }
    }

    pub fn mcp_server(
        &self,
        agent_id: &str,
        server_id: &str,
    ) -> Result<McpServerView, DirectoryError> {
        self.mcp_servers(agent_id)?
            .items
            .unwrap_or_default()
            .into_iter()
            .find(|server| server.id == server_id)
            .ok_or_else(|| DirectoryError::McpServerNotFound {
                agent_id: agent_id.to_string(),
                server_id: server_id.to_string(),
            })
    }

    pub fn tools(
        &self,
        agent_id: &str,
        _server_id: &str,
    ) -> Result<ResourceList<ToolView>, DirectoryError> {
        let agent = self.agent(agent_id)?;
        if agent.capabilities.tools == Capability::Unsupported {
            Ok(ResourceList::unsupported(
                "agent declares tools unsupported",
            ))
        } else {
            Ok(ResourceList::unknown(
                "generic adapter does not discover MCP tools",
            ))
        }
    }
}

fn manifest_view(file: &ManifestRecord) -> ManifestView {
    ManifestView {
        id: file.id.clone(),
        path: file.path.clone(),
        order: file.order,
    }
}

fn mcp_view(entry: &McpCatalogEntry, enabled: bool) -> McpServerView {
    McpServerView {
        id: entry.id.clone(),
        name: entry.name.clone().unwrap_or_else(|| entry.id.clone()),
        description: entry.description.clone(),
        transport: entry.transport.clone(),
        enabled,
        source: "declared".to_string(),
        drift: false,
    }
}

#[async_trait]
pub trait Adapter: Send + Sync {
    fn agent_type(&self) -> AgentType;
    async fn list_skills(
        &self,
        _agent: &AgentManifest,
        declared: ResourceList<SkillView>,
    ) -> Result<ResourceList<SkillView>, AdapterError> {
        Ok(declared)
    }
    async fn list_mcp_servers(
        &self,
        _agent: &AgentManifest,
        declared: ResourceList<McpServerView>,
    ) -> Result<ResourceList<McpServerView>, AdapterError> {
        Ok(declared)
    }
    async fn list_tools(
        &self,
        _agent: &AgentManifest,
        _server_id: &str,
    ) -> Result<ResourceList<ToolView>, AdapterError>;
    /// Targeted discovery by keyword or partial name. Adapters that implement
    /// search override this with a bounded result set. The default reports
    /// `unsupported` so clients never mistake "not implemented" for a search
    /// that ran and found no matches.
    async fn search_tools(
        &self,
        _agent: &AgentManifest,
        query: &str,
    ) -> Result<ResourceList<ToolView>, AdapterError> {
        Ok(ResourceList::unsupported(format!(
            "targeted tool search is not supported by this adapter (query: {query})"
        )))
    }
    async fn invoke_skill(
        &self,
        _agent: &AgentManifest,
        _skill_id: &str,
        _prompt: &str,
    ) -> Result<InvokeResult, AdapterError>;
    async fn call_tool(
        &self,
        _agent: &AgentManifest,
        _server_id: &str,
        _tool: &str,
        _arguments: Value,
    ) -> Result<ToolCallResult, AdapterError>;

    /// Scheduled tool calls use the same admission as the receipt. Adapters
    /// with implicit follow-up actions must also constrain those actions.
    async fn call_admitted_tool(
        &self,
        agent: &AgentManifest,
        server_id: &str,
        tool: &str,
        arguments: Value,
        contract: &deployment::DeploymentContract,
        operation: deployment::Operation,
    ) -> Result<ToolCallResult, AdapterError> {
        contract.require_runtime(&agent.id)?;
        contract.require_mcp(server_id, operation)?;
        self.call_tool(agent, server_id, tool, arguments).await
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct InvokeResult {
    pub session_id: String,
    pub events_url: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct ToolCallResult {
    pub run_id: String,
    pub events_url: String,
    pub result: Value,
}

#[derive(Debug, Error)]
pub enum AdapterError {
    #[error("adapter capability is unsupported: {0}")]
    Unsupported(String),
    #[error("adapter authorization required: {0}")]
    AuthorizationRequired(String),
    #[error("adapter target changed: {0}")]
    TargetChanged(String),
    #[error("adapter is not implemented: {0}")]
    NotImplemented(String),
    #[error("adapter request failed: {0}")]
    Failed(String),
}

pub struct GenericAdapter;

#[async_trait]
impl Adapter for GenericAdapter {
    fn agent_type(&self) -> AgentType {
        AgentType::Generic
    }

    async fn list_tools(
        &self,
        _agent: &AgentManifest,
        _server_id: &str,
    ) -> Result<ResourceList<ToolView>, AdapterError> {
        Ok(ResourceList::unknown(
            "generic adapter does not discover MCP tools",
        ))
    }

    async fn invoke_skill(
        &self,
        _agent: &AgentManifest,
        _skill_id: &str,
        _prompt: &str,
    ) -> Result<InvokeResult, AdapterError> {
        Err(AdapterError::NotImplemented(
            "generic adapter does not execute skill bodies".to_string(),
        ))
    }

    async fn call_tool(
        &self,
        _agent: &AgentManifest,
        _server_id: &str,
        _tool: &str,
        _arguments: Value,
    ) -> Result<ToolCallResult, AdapterError> {
        Err(AdapterError::NotImplemented(
            "generic adapter does not call MCP tools".to_string(),
        ))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionRecord {
    pub id: String,
    pub agent_id: String,
    pub status: String,
    pub created_at: String,
    pub updated_at: String,
    pub closed_at: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MessageRecord {
    pub id: String,
    pub session_id: String,
    pub role: String,
    pub content: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context: Option<Value>,
    pub seq: i64,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunRecord {
    pub id: String,
    pub session_id: Option<String>,
    pub agent_id: String,
    pub kind: String,
    pub status: String,
    pub skill_id: Option<String>,
    pub server_id: Option<String>,
    pub tool: Option<String>,
    pub created_at: String,
    pub updated_at: String,
    pub finished_at: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskRecord {
    pub id: String,
    pub session_id: Option<String>,
    pub agent_id: String,
    pub kind: String,
    pub source: String,
    pub thread_id: Option<String>,
    pub worker_id: Option<String>,
    pub execution_dir: Option<String>,
    /// Trusted admission metadata written atomically beside a new task. It is
    /// never accepted from wire JSON or restored from caller-supplied context.
    /// Reads use the immutable, account-local deployment checkpoint.
    #[serde(skip)]
    pub deployment_admission: Option<Value>,
    pub prompt: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub options_json: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context: Option<Value>,
    pub status: String,
    pub attempts: i64,
    pub max_attempts: i64,
    pub run_after: String,
    pub lease_until: Option<String>,
    pub lease_owner: Option<String>,
    /// Monotonic identity of a claim within the store.
    #[serde(skip)]
    pub lease_generation: i64,
    /// Machine-readable reason a queued run cannot be dispatched yet.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waiting_reason: Option<String>,
    pub last_error: Option<String>,
    pub created_at: String,
    pub updated_at: String,
    pub completed_at: Option<String>,
}

/// Canonical terminal receipt when a dispatched prompt's external outcome cannot be proven.
/// This persisted value is also the durable fence against further work in that session.
pub const RECONCILIATION_REQUIRED_ERROR: &str =
    "needs_reconciliation: external prompt outcome unconfirmed; inspect before continuing";

/// Waiting reason for a queued run whose runtime or agent concurrency cap is full.
pub const WAITING_FOR_RUNTIME_CAPACITY: &str = "waiting_for_runtime_capacity";

impl TaskRecord {
    pub fn needs_reconciliation(&self) -> bool {
        matches!(self.status.as_str(), "failed" | "cancelled")
            && self.last_error.as_deref() == Some(RECONCILIATION_REQUIRED_ERROR)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UsageRecord {
    #[serde(skip)]
    pub measurement: usage::Measurement,
    pub id: String,
    pub session_id: Option<String>,
    pub agent_id: String,
    pub provider: String,
    pub model: String,
    pub source: String,
    pub input_tokens: i64,
    pub output_tokens: i64,
    pub input_bytes: i64,
    pub output_bytes: i64,
    pub cost_micros: i64,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EventRecord {
    pub id: String,
    pub session_id: String,
    pub seq: i64,
    pub event_type: String,
    pub data: Value,
    pub created_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApprovalRecord {
    pub id: String,
    pub session_id: Option<String>,
    pub run_id: Option<String>,
    pub status: String,
    pub summary: String,
    pub created_at: String,
    pub decided_at: Option<String>,
    pub decided_by: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use cuemesh_manifest::AgentManifest;

    /// The default `search_tools` reports `unsupported`: an adapter that never
    /// ran a search must not look like a successful search with zero matches.
    #[tokio::test]
    async fn default_search_tools_is_unsupported() {
        let adapter = GenericAdapter;
        let agent = AgentManifest::default();
        let result = adapter.search_tools(&agent, "anything").await.unwrap();
        assert_eq!(result.status, Capability::Unsupported);
        assert!(result.items.is_none());
        assert!(result
            .reason
            .as_deref()
            .unwrap_or("")
            .contains("not supported"));
    }
}
