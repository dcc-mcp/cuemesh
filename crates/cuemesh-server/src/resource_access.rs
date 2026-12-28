//! Operator-owned resource ceilings. A live policy may narrow an existing
//! admission. A caller, session preference or approval can never raise it.
use super::{accounts, AppState, ServerError};
use axum::Json;
use cuemesh_manifest::AgentManifest;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::io::Read;
use std::path::PathBuf;

pub(super) use cuemesh_core::deployment::{AccessMode as Mode, Operation};

#[derive(Clone, Debug, Serialize)]
pub(super) struct Decision {
    pub(super) access_mode: Mode,
    pub(super) access_source: String,
}

impl Default for Decision {
    fn default() -> Self {
        Self {
            access_mode: Mode::Allow,
            access_source: "default".into(),
        }
    }
}

impl Decision {
    pub(super) fn unavailable() -> Self {
        Self::configured(Mode::Disabled, "policy_unavailable".into())
    }

    pub(super) fn binding(self, id: &str, enabled: bool) -> Self {
        if enabled {
            self
        } else {
            self.restrict(Self::configured(
                Mode::Disabled,
                format!("binding.{id}.enabled"),
            ))
        }
    }

    fn configured(mode: Mode, source: String) -> Self {
        Self {
            access_mode: mode,
            access_source: source,
        }
    }

    pub(super) fn restrict(self, other: Self) -> Self {
        if other.access_mode > self.access_mode
            || (self.access_source == "default" && other.access_mode == self.access_mode)
        {
            other
        } else {
            self
        }
    }

    pub(super) fn require(&self, operation: Operation) -> Result<(), ServerError> {
        let reason = match (self.access_mode, operation) {
            (Mode::Disabled, _) => "disabled",
            (Mode::ReadOnly, Operation::Change) => "read_only",
            _ => return Ok(()),
        };
        Err(ServerError::AccessDenied(format!(
            "{} is {reason}",
            self.access_source
        )))
    }

    pub(super) fn annotate(&self, value: &mut Value) {
        value["access_mode"] = json!(self.access_mode);
        value["access_source"] = json!(self.access_source);
    }
}

#[derive(Clone, Default, Debug, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(super) struct Policy {
    runtimes: BTreeMap<String, Mode>,
    mcp_servers: BTreeMap<String, Mode>,
    tool_providers: BTreeMap<String, Mode>,
    execution_nodes: BTreeMap<String, Mode>,
    dcc_instances: BTreeMap<String, Mode>,
    /// Missing means the existing credential checks apply. An explicitly
    /// empty list admits no member of this class.
    allowed_devices: Option<BTreeSet<String>>,
    revoked_devices: BTreeSet<String>,
    allowed_execution_nodes: Option<BTreeSet<String>>,
    /// Exact names reviewed by the operator for external providers. Ignore
    /// request hints, name prefixes and provider-supplied MCP annotations.
    read_only_tools: BTreeMap<String, BTreeSet<String>>,
}

fn configured(map: &BTreeMap<String, Mode>, kind: &str, id: &str) -> Decision {
    map.get(id)
        .map(|mode| Decision::configured(*mode, format!("{kind}.{id}")))
        .unwrap_or_default()
}

impl Policy {
    pub(super) fn runtime(&self, id: &str) -> Decision {
        configured(&self.runtimes, "runtimes", id)
    }

    /// A cloned agent or a gateway-scoped runtime still uses its template.
    pub(super) fn agent(&self, agent: &AgentManifest) -> Decision {
        let mut decision = self
            .runtime(&agent.id)
            .binding(&agent.id, agent.enabled != Some(false));
        for tag in &agent.tags {
            if let Some(id) = tag.strip_prefix("cuemesh:runtime-source:") {
                decision = decision.restrict(self.runtime(id));
            }
        }
        decision
    }

    pub(super) fn provider(&self, id: &str) -> Decision {
        configured(&self.tool_providers, "tool_providers", id)
    }

    pub(super) fn provider_for(&self, agent: &AgentManifest) -> Decision {
        let decision = self
            .agent(agent)
            .restrict(self.node("local"))
            .restrict(self.provider(&agent.id));
        match agent.agent_type {
            cuemesh_manifest::AgentType::DccMcp => decision.restrict(self.dcc(None)),
            cuemesh_manifest::AgentType::Monica => decision.restrict(self.provider("monica")),
            _ => decision,
        }
    }

    pub(super) fn mcp(&self, id: &str) -> Decision {
        let declared =
            |key| configured(&self.mcp_servers, "mcp_servers", key).restrict(self.provider(key));
        // These names address the same DCC gateway through different APIs.
        if matches!(id, "dcc" | "dcc-mcp" | "dcc-mcp-gateway") {
            declared("dcc")
                .restrict(declared("dcc-mcp"))
                .restrict(declared("dcc-mcp-gateway"))
        } else {
            declared(id)
        }
    }

    pub(super) fn plugin(&self, agent: &AgentManifest, id: &str) -> Decision {
        self.mcp(id).restrict(self.provider_for(agent))
    }

    pub(super) fn dcc(&self, instance: Option<&str>) -> Decision {
        let decision = self.mcp("dcc");
        match instance {
            Some(id) => decision.restrict(configured(&self.dcc_instances, "dcc_instances", id)),
            None => decision,
        }
    }

    pub(super) fn tracker(&self, id: &str, driver: &str) -> Decision {
        let tracker = self
            .runtime(id)
            .restrict(self.provider(id))
            .restrict(self.node("local"));
        if driver == "dcc-mcp-fpt" {
            tracker.restrict(self.dcc(None))
        } else {
            tracker
        }
    }

    pub(super) fn node(&self, node: &str) -> Decision {
        if self
            .allowed_execution_nodes
            .as_ref()
            .is_some_and(|allowed| !allowed.contains(node))
        {
            return Decision::configured(Mode::Disabled, format!("allowed_execution_nodes.{node}"));
        }
        configured(&self.execution_nodes, "execution_nodes", node)
    }

    pub(super) fn device(&self, device: &str) -> Decision {
        if self.revoked_devices.contains(device) {
            Decision::configured(Mode::Disabled, format!("revoked_devices.{device}"))
        } else if let Some(allowed) = &self.allowed_devices {
            let mode = if allowed.contains(device) {
                Mode::Allow
            } else {
                Mode::Disabled
            };
            Decision::configured(mode, format!("allowed_devices.{device}"))
        } else {
            Decision::default()
        }
    }

    pub(super) fn relay(&self, tenant: &str, node: &str) -> Decision {
        self.device(&format!("relay:{tenant}/{node}"))
            .restrict(configured(&self.execution_nodes, "execution_nodes", node))
    }

    pub(super) fn custom_runtime(
        &self,
        spec: &cuemesh_core::runtime_registry::CustomRuntimeSpec,
    ) -> Decision {
        use cuemesh_core::runtime_registry::CustomRuntimeKind;
        let access = self
            .runtime(&spec.id)
            .restrict(self.node("local"))
            .binding(&spec.id, spec.enabled);
        match spec.kind {
            CustomRuntimeKind::McpRemote => access.restrict(self.mcp(&spec.id)),
            CustomRuntimeKind::WorkTracker => {
                let driver = spec.config["driver"]
                    .as_str()
                    .unwrap_or("generic")
                    .trim()
                    .to_ascii_lowercase();
                access.restrict(self.tracker(&spec.id, &driver))
            }
            _ => access,
        }
    }

    pub(super) fn operation(&self, server: &str, tool: &str) -> Operation {
        let read = match server {
            "cuemesh" => matches!(
                tool,
                "cuemesh_discover"
                    | "cuemesh_status"
                    | "mesh_list_nodes"
                    | "memory_search"
                    | "memory_read"
                    | "list_artifacts"
                    | "read_artifact"
            ),
            "cuemesh_automation" => matches!(
                tool,
                "list_schedules"
                    | "search_conversations"
                    | "read_conversation"
                    | "search_contexts"
                    | "read_context_record"
                    | "get_workspace_environment"
                    | "list_hotspots"
                    | "list_external_providers"
                    | "list_external_sessions"
                    | "read_external_session"
                    | "list_command_receipts"
                    | "read_command_output"
                    | "get_effective_capabilities"
                    | "list_plugins"
                    | "list_projects"
                    | "list_bot_runtimes"
                    | "get_coding_run"
                    | "list_external_bindings"
                    | "list_user_tasks"
                    | "read_user_task"
                    | "read_user_action"
                    | "inspect_application"
                    | "list_collaboration_providers"
                    | "preview_collaboration_connection"
                    | "verify_collaboration_connection"
                    | "list_collaboration_items"
                    | "get_collaboration_item"
            ),
            "super-agent" => matches!(tool, "sa_discover"),
            "dcc" => matches!(
                tool,
                "inspect_instance" | "list_skills" | "list_scene_objects" | "read_tool_output"
            ),
            _ => self
                .read_only_tools
                .get(server)
                .is_some_and(|names| names.contains(tool)),
        };
        if read {
            Operation::Read
        } else {
            Operation::Change
        }
    }

    pub(super) fn check_tool(&self, server: &str, tool: &str) -> Result<(), ServerError> {
        self.mcp(server).require(self.operation(server, tool))
    }

    pub(super) fn classified_reads(&self, server: &str) -> Option<&BTreeSet<String>> {
        self.read_only_tools.get(server)
    }

    fn validate(&self) -> Result<(), ServerError> {
        let invalid = |id: &String| {
            id.trim().is_empty() || id.trim() != id || id.chars().any(char::is_control)
        };
        if self
            .runtimes
            .keys()
            .chain(self.mcp_servers.keys())
            .chain(self.tool_providers.keys())
            .chain(self.execution_nodes.keys())
            .chain(self.dcc_instances.keys())
            .chain(self.allowed_devices.iter().flatten())
            .chain(&self.revoked_devices)
            .chain(self.allowed_execution_nodes.iter().flatten())
            .chain(self.read_only_tools.keys())
            .chain(self.read_only_tools.values().flatten())
            .any(invalid)
        {
            return Err(policy_error());
        }
        Ok(())
    }
}

fn policy_error() -> ServerError {
    // Parser diagnostics can include literal values from a misconfigured file.
    ServerError::Unavailable("resource access policy is missing, unreadable or invalid".into())
}

#[derive(Clone, Default, Debug)]
pub(super) struct Source(Option<PathBuf>);

impl Source {
    pub(super) fn new(path: Option<PathBuf>) -> Result<Self, ServerError> {
        let source = Self(path);
        source.load()?;
        Ok(source)
    }

    pub(super) fn configured(&self) -> bool {
        self.0.is_some()
    }

    pub(super) fn load(&self) -> Result<Policy, ServerError> {
        let Some(path) = &self.0 else {
            return Ok(Policy::default());
        };
        // Re-open rather than caching by timestamp. Atomic replacement must
        // revoke the very next call, including calls over an existing handle.
        const MAX_BYTES: u64 = 1024 * 1024;
        let mut data = Vec::new();
        let file = std::fs::File::open(path).map_err(|_| policy_error())?;
        if !file.metadata().is_ok_and(|m| m.is_file()) {
            return Err(policy_error());
        }
        file.take(MAX_BYTES + 1)
            .read_to_end(&mut data)
            .map_err(|_| policy_error())?;
        if data.len() > MAX_BYTES as usize || data.iter().all(u8::is_ascii_whitespace) {
            return Err(policy_error());
        }
        let document: serde_yaml::Value =
            serde_yaml::from_slice(&data).map_err(|_| policy_error())?;
        let fields = document.as_mapping().ok_or_else(policy_error)?;
        if fields.values().any(serde_yaml::Value::is_null) {
            return Err(policy_error());
        }
        let policy: Policy = serde_yaml::from_value(document).map_err(|_| policy_error())?;
        policy.validate()?;
        Ok(policy)
    }
}

impl AppState {
    /// Diagnostics and native mounts for a running turn must not advertise
    /// grants added after admission. Management requests have no run ceiling.
    pub(super) fn plugin_access(
        &self,
        policy: &Policy,
        agent: &AgentManifest,
        id: &str,
    ) -> Decision {
        let live = policy.plugin(agent, id);
        let Some(contract) = &self.deployment else {
            return live;
        };
        let permitted = contract
            .accessible_resources
            .mcp_servers
            .get(id)
            .copied()
            .unwrap_or(Mode::Disabled)
            .max(contract.permission_boundary.access_level);
        live.restrict(Decision::configured(
            permitted,
            "deployment_contract".into(),
        ))
    }

    pub fn with_resource_policy(mut self, path: PathBuf) -> Result<Self, ServerError> {
        self.resource_policy = Source::new(Some(path))?;
        Ok(self)
    }

    pub(super) fn policy(&self) -> Result<Policy, ServerError> {
        let policy = self.resource_policy.load()?;
        if let Some(device) = &self.device {
            policy.device(device).require(Operation::Read)?;
        }
        Ok(policy)
    }

    pub(super) fn require_runtime(
        &self,
        agent: &AgentManifest,
        op: Operation,
    ) -> Result<(), ServerError> {
        let policy = self.policy()?;
        policy.node("local").require(op)?;
        policy.agent(agent).require(op)
    }

    pub(super) fn require_provider(
        &self,
        agent: &AgentManifest,
        op: Operation,
    ) -> Result<(), ServerError> {
        self.policy()?.provider_for(agent).require(op)
    }

    pub(super) fn require_tracker(
        &self,
        id: &str,
        driver: &str,
        op: Operation,
    ) -> Result<(), ServerError> {
        self.policy()?.tracker(id, driver).require(op)
    }

    /// Read the live preference after applying the shared server ceiling.
    /// A disabled server must not trigger even dynamic provider discovery.
    pub(super) async fn require_mcp_binding(
        &self,
        directory: &cuemesh_core::Directory,
        agent: &AgentManifest,
        server: &str,
        tool: Option<&str>,
    ) -> Result<(), ServerError> {
        self.require_mcp(server, tool)?;
        let policy = self.policy()?;
        let op = tool
            .map(|name| policy.operation(server, name))
            .unwrap_or(Operation::Read);
        policy.provider_for(agent).require(op)?;
        let declared = if agent.agent_type == cuemesh_manifest::AgentType::Monica {
            self.adapter_for(agent.agent_type)
                .list_mcp_servers(agent, directory.mcp_servers(&agent.id)?)
                .await?
                .items
                .unwrap_or_default()
                .into_iter()
                .find(|s| s.id == server)
                .ok_or_else(|| cuemesh_core::DirectoryError::McpServerNotFound {
                    agent_id: agent.id.clone(),
                    server_id: server.to_owned(),
                })?
        } else {
            directory.mcp_server(&agent.id, server)?
        };
        let enabled = self
            .store
            .plugin_overrides(&agent.id)
            .await?
            .get(server)
            .copied()
            .unwrap_or(declared.enabled);
        policy.mcp(server).binding(server, enabled).require(op)
    }

    pub(super) fn require_mcp(&self, server: &str, tool: Option<&str>) -> Result<(), ServerError> {
        let policy = self.policy()?;
        let operation = tool
            .map(|name| policy.operation(server, name))
            .unwrap_or(Operation::Read);
        if let Some(contract) = &self.deployment {
            contract.require_mcp(server, operation)?;
        }
        policy.node("local").require(operation)?;
        policy.mcp(server).require(operation)
    }

    pub(super) fn require_dcc(
        &self,
        instance: Option<&str>,
        op: Operation,
    ) -> Result<(), ServerError> {
        let policy = self.policy()?;
        if let (Some(contract), Some(instance)) = (&self.deployment, instance) {
            contract.require_dcc(instance, op)?;
        }
        policy.node("local").require(op)?;
        policy.dcc(instance).require(op)
    }
}

pub(super) async fn get(
    accounts::ScopedState(state): accounts::ScopedState,
) -> Result<Json<Value>, ServerError> {
    let policy = state.policy()?;
    Ok(Json(json!({
        "default": Decision::default(),
        "source": if state.resource_policy.configured() { "policy_file" } else { "default" },
        "policy": policy,
    })))
}
