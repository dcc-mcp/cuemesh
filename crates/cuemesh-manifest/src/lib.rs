pub mod profile;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::path::{Component, Path, PathBuf};
use thiserror::Error;

pub const API_VERSION: &str = "cuemesh.dev/v1";
pub const TEAM_KIND: &str = "Team";
/// Default tool-step budget for the `model-api` v1 execution path. The v1 path
/// performs a single provider turn and does not run a tool loop, so a manifest
/// may only omit this field or declare this exact value.
pub const DEFAULT_MAX_TOOL_STEPS: u32 = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum Capability {
    Supported,
    Unsupported,
    #[default]
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "kebab-case")]
pub enum AgentType {
    #[serde(rename = "dcc-mcp")]
    DccMcp,
    #[serde(rename = "cloud-bot")]
    CloudBot,
    Openbot,
    Monica,
    Claude,
    #[serde(
        rename = "workbuddy",
        alias = "workbuddy-code",
        alias = "codebuddy",
        alias = "codebuddy-code"
    )]
    WorkBuddy,
    Cursor,
    #[serde(rename = "opencode")]
    OpenCode,
    #[serde(rename = "model-api")]
    ModelApi,
    #[default]
    Generic,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum ModelApiProtocol {
    #[default]
    Responses,
    Chat,
    Messages,
    Gemini,
}

impl ModelApiProtocol {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Responses => "responses",
            Self::Chat => "chat",
            Self::Messages => "messages",
            Self::Gemini => "gemini",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ModelEntrypoint {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gateway: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_env: Option<String>,
    #[serde(default)]
    pub protocol: ModelApiProtocol,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub models: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stream: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_tool_steps: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_output_tokens: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub temperature: Option<f32>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub headers_env: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proxy: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allow_private_base_url: Option<bool>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ResolvedModelApi {
    pub gateway_id: Option<String>,
    pub provider: Option<String>,
    pub base_url: String,
    pub token_env: Option<String>,
    pub protocol: ModelApiProtocol,
    pub model: Option<String>,
    pub allowed_models: Vec<String>,
    pub effort: Option<String>,
    pub stream: bool,
    pub timeout_ms: u64,
    pub max_tool_steps: u32,
    pub max_output_tokens: Option<u32>,
    pub temperature: Option<f32>,
    pub headers_env: BTreeMap<String, String>,
    pub proxy: Option<String>,
    pub allow_private_base_url: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct Capabilities {
    #[serde(default)]
    pub sessions: Capability,
    #[serde(default)]
    pub skills: Capability,
    #[serde(default)]
    pub mcp: Capability,
    #[serde(default)]
    pub tools: Capability,
    #[serde(default)]
    pub channels: Capability,
    #[serde(default)]
    pub computers: Capability,
    #[serde(default)]
    pub routines: Capability,
    #[serde(default)]
    pub approvals: Capability,
    #[serde(default)]
    pub agui: Capability,
    #[serde(default)]
    pub a2a: Capability,
    #[serde(default)]
    pub acp: Capability,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BindingList<T> {
    #[serde(default)]
    pub policy: BindingPolicy,
    #[serde(default)]
    pub items: Vec<T>,
}

impl<T> Default for BindingList<T> {
    fn default() -> Self {
        Self {
            policy: BindingPolicy::default(),
            items: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "kebab-case")]
pub enum BindingPolicy {
    #[default]
    DeclaredOnly,
    DeclaredAndDiscover,
    Discover,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct SkillBinding {
    #[serde(rename = "ref")]
    pub reference: String,
    #[serde(default)]
    pub version: Option<String>,
    #[serde(default)]
    pub enabled: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct McpBinding {
    #[serde(rename = "ref")]
    pub reference: String,
    #[serde(default)]
    pub enabled: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct Entrypoint {
    #[serde(default)]
    pub command: Option<Vec<String>>,
    #[serde(default)]
    pub endpoint: Option<String>,
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

pub const OPENMAUSBOT_PROTOCOL: &str = "openmausbot";
pub const OPENMAUSBOT_ENDPOINT: &str = "env:CUEMESH_OPENMAUSBOT_URL";

impl Entrypoint {
    fn equivalent(&self, other: &Self) -> bool {
        self.command == other.command
            && self.endpoint == other.endpoint
            && self.extra == other.extra
    }

    pub fn as_model_entrypoint(&self) -> Result<ModelEntrypoint, String> {
        let mut map = serde_json::Map::new();
        if let Some(command) = &self.command {
            map.insert(
                "command".into(),
                serde_json::to_value(command).unwrap_or(Value::Null),
            );
        }
        if let Some(endpoint) = &self.endpoint {
            map.insert("endpoint".into(), Value::String(endpoint.clone()));
        }
        for (key, value) in &self.extra {
            map.insert(key.clone(), value.clone());
        }
        serde_json::from_value::<ModelEntrypoint>(Value::Object(map))
            .map_err(|err| format!("invalid entrypoints.model: {err}"))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct SkillCatalogEntry {
    pub id: String,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub source: Option<String>,
    #[serde(default)]
    pub workspace: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt_guidance: Option<String>,
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct McpCatalogEntry {
    pub id: String,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub transport: Option<String>,
    #[serde(default)]
    pub source: Option<String>,
    #[serde(default)]
    pub workspace: Option<String>,
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct Channel {
    pub id: String,
    #[serde(rename = "type")]
    pub channel_type: String,
    #[serde(default)]
    pub route: BTreeMap<String, Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct AgentManifest {
    pub id: String,
    #[serde(rename = "type")]
    pub agent_type: AgentType,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub avatar: Option<String>,
    #[serde(default)]
    pub provider: Option<String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub instructions: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<String>,
    #[serde(default)]
    pub entrypoints: BTreeMap<String, Entrypoint>,
    #[serde(default)]
    pub skills: BindingList<SkillBinding>,
    #[serde(rename = "mcpServers", default)]
    pub mcp_servers: BindingList<McpBinding>,
    #[serde(default)]
    pub capabilities: Capabilities,
    /// Optional cap on concurrent scheduler runs targeting this runtime (agent).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_concurrent_runs: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct TeamMetadata {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub version: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub manifest: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct TeamManifest {
    #[serde(rename = "apiVersion")]
    pub api_version: String,
    pub kind: String,
    pub metadata: TeamMetadata,
    #[serde(default)]
    pub catalogs: Catalogs,
    #[serde(default)]
    pub channels: Vec<Channel>,
    #[serde(default)]
    pub agents: Vec<AgentManifest>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub workflows: Vec<TeamWorkflow>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub gateways: Vec<GatewayManifest>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub plugins: Vec<profile::PatchDirective>,
}

/// A model gateway CueMesh may read a catalog from. The manifest carries the
/// address and the name of an environment variable; it never carries the secret.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct GatewayManifest {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Base URL of an OpenAI-compatible gateway, for example https://gw.example/v1
    pub base_url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_env: Option<String>,
    /// Optional allowlist of model identifiers the caller may select.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub models: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TeamWorkflow {
    pub id: String,
    pub name: String,
    pub app: String,
    pub max_steps: usize,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub example_input: BTreeMap<String, Value>,
    pub steps: Vec<TeamStep>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TeamStep {
    pub id: String,
    pub agent_id: String,
    pub label: String,
    #[serde(flatten)]
    pub action: TeamAction,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum TeamAction {
    Tool {
        server_id: String,
        tool: String,
        arguments: Value,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        expect: BTreeMap<String, Value>,
    },
    Prompt {
        instruction: String,
        #[serde(default)]
        context: Value,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct Catalogs {
    #[serde(default)]
    pub skills: Vec<SkillCatalogEntry>,
    #[serde(rename = "mcpServers", default)]
    pub mcp_servers: Vec<McpCatalogEntry>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ManifestRecord {
    pub id: String,
    pub path: String,
    pub team: Option<String>,
    pub order: u32,
    pub agent_ids: Vec<String>,
    pub raw: Value,
}

#[derive(Debug, Clone)]
pub struct ManifestSet {
    pub team: TeamManifest,
    pub files: Vec<ManifestRecord>,
}

impl ManifestSet {
    pub fn load(dir: &Path) -> Result<Self, ComposeError> {
        Self::load_inner(dir, None)
    }

    /// Compose the same includes with one declared file's prospective contents.
    pub fn load_with_replacement(
        dir: &Path,
        path: &Path,
        value: &Value,
    ) -> Result<Self, ComposeError> {
        Self::load_inner(dir, Some((path, value)))
    }

    fn load_inner(dir: &Path, replacement: Option<(&Path, &Value)>) -> Result<Self, ComposeError> {
        if !dir.is_dir() {
            return Err(ComposeError::DirectoryMissing(dir.display().to_string()));
        }

        let mut paths = discover_paths(dir)?;
        if paths.is_empty() {
            return Err(ComposeError::NoManifests(dir.display().to_string()));
        }

        let mut documents = Vec::new();
        let mut active = HashSet::new();
        for path in paths.drain(..) {
            collect_documents(dir, &path, 0, &mut active, &mut documents, replacement)?;
        }

        compose(dir, documents)
    }

    pub fn manifests_for(&self, agent_id: &str) -> Vec<&ManifestRecord> {
        self.files
            .iter()
            .filter(|file| file.agent_ids.iter().any(|id| id == agent_id))
            .collect()
    }

    pub fn agent(&self, id: &str) -> Option<&AgentManifest> {
        self.team.agents.iter().find(|agent| agent.id == id)
    }

    pub fn skill_catalog(&self, id: &str) -> Option<&SkillCatalogEntry> {
        self.team
            .catalogs
            .skills
            .iter()
            .find(|skill| skill.id == id)
    }

    pub fn mcp_catalog(&self, id: &str) -> Option<&McpCatalogEntry> {
        self.team
            .catalogs
            .mcp_servers
            .iter()
            .find(|server| server.id == id)
    }

    pub fn resolve_model_api(&self, agent: &AgentManifest) -> Result<ResolvedModelApi, String> {
        self.team.resolve_model_api(agent)
    }
}

impl TeamManifest {
    pub fn gateway(&self, id: &str) -> Option<&GatewayManifest> {
        self.gateways.iter().find(|gateway| gateway.id == id)
    }

    pub fn resolve_model_api(&self, agent: &AgentManifest) -> Result<ResolvedModelApi, String> {
        resolve_model_api_from_gateways(agent, &self.gateways)
    }
}

#[derive(Debug, Error)]
pub enum ComposeError {
    #[error("cuemesh directory does not exist: {0}")]
    DirectoryMissing(String),
    #[error("no CueMesh documents found in {0}")]
    NoManifests(String),
    #[error("failed to read {path}: {source}")]
    Read {
        path: String,
        source: std::io::Error,
    },
    #[error("failed to parse {path}: {message}")]
    Parse { path: String, message: String },
    #[error("include path must be relative: {0}")]
    AbsoluteInclude(String),
    #[error("include escapes the CueMesh directory: {0}")]
    IncludeEscapesDirectory(String),
    #[error("include depth exceeds 8 at {0}")]
    IncludeDepth(String),
    #[error("cyclic CueMesh include: {0}")]
    IncludeCycle(String),
    #[error("duplicate CueMesh id: {0}")]
    DuplicateCueMeshId(String),
    #[error("invalid document {path}: {message}")]
    InvalidDocument { path: String, message: String },
    #[error("team metadata.name conflicts: {first} vs {second}")]
    TeamNameConflict { first: String, second: String },
    #[error("catalog {kind} {id} has conflicting {field}")]
    CatalogConflict {
        kind: String,
        id: String,
        field: String,
    },
    #[error("channel {id} has conflicting type")]
    ChannelTypeConflict { id: String },
    #[error("agent {id} has conflicting type")]
    AgentTypeConflict { id: String },
    #[error("agent {id} has conflicting entrypoint {protocol}")]
    EntrypointConflict { id: String, protocol: String },
    #[error("agent {id} entrypoint {protocol} cannot define both command and endpoint")]
    EntrypointShapeConflict { id: String, protocol: String },
    #[error("invalid model-api agent {id}: {message}")]
    InvalidModelAgent { id: String, message: String },
    #[error("duplicate agent id: {0}")]
    DuplicateAgentId(String),
    #[error("duplicate catalog {kind} id: {id}")]
    DuplicateCatalogId { kind: String, id: String },
    #[error("duplicate channel id: {0}")]
    DuplicateChannelId(String),
}

#[derive(Debug, Clone, Deserialize, Default)]
struct TeamDocument {
    #[serde(rename = "apiVersion")]
    api_version: Option<String>,
    kind: Option<String>,
    #[serde(default)]
    metadata: TeamMetadata,
    #[serde(default)]
    includes: Vec<String>,
    #[serde(default)]
    catalogs: Catalogs,
    #[serde(default)]
    channels: Vec<Channel>,
    #[serde(default)]
    agents: Vec<AgentDocument>,
    #[serde(default)]
    workflows: Vec<TeamWorkflow>,
    #[serde(default)]
    gateways: Vec<GatewayManifest>,
    #[serde(default)]
    plugins: Vec<profile::PatchDirective>,
}

#[derive(Debug, Clone, Deserialize, Default)]
struct AgentDocument {
    id: String,
    #[serde(rename = "type")]
    agent_type: Option<AgentType>,
    enabled: Option<bool>,
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    avatar: Option<String>,
    #[serde(default)]
    provider: Option<String>,
    #[serde(default)]
    model: Option<String>,
    #[serde(default)]
    description: Option<String>,
    #[serde(default)]
    instructions: Option<String>,
    #[serde(default)]
    role: Option<String>,
    #[serde(default)]
    tags: Option<Vec<String>>,
    #[serde(default)]
    max_concurrent_runs: Option<usize>,
    #[serde(default)]
    entrypoints: Option<BTreeMap<String, Entrypoint>>,
    #[serde(default)]
    skills: Option<BindingList<SkillBinding>>,
    #[serde(rename = "mcpServers", default)]
    mcp_servers: Option<BindingList<McpBinding>>,
    #[serde(default)]
    capabilities: Option<CapabilityDocument>,
}

#[derive(Debug, Clone, Deserialize, Default)]
struct CapabilityDocument {
    sessions: Option<Capability>,
    skills: Option<Capability>,
    mcp: Option<Capability>,
    tools: Option<Capability>,
    channels: Option<Capability>,
    computers: Option<Capability>,
    routines: Option<Capability>,
    approvals: Option<Capability>,
    agui: Option<Capability>,
    a2a: Option<Capability>,
    acp: Option<Capability>,
}

#[derive(Debug)]
struct LoadedDocument {
    path: PathBuf,
    document: TeamDocument,
    raw: Value,
}

fn discover_paths(dir: &Path) -> Result<Vec<PathBuf>, ComposeError> {
    // Access errors must propagate as Read instead of being collapsed into
    // NoManifests. Otherwise an unreadable directory is indistinguishable from
    // an empty one, and callers that start with an empty workspace would
    // silently fall back to built-in defaults.
    let index_names = ["cuemesh.yaml", "cuemesh.json"];
    for name in index_names {
        let candidate = dir.join(name);
        match fs::metadata(&candidate) {
            Ok(metadata) if metadata.is_file() => return Ok(vec![candidate]),
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                return Err(ComposeError::Read {
                    path: candidate.display().to_string(),
                    source: error,
                })
            }
        }
    }

    read_manifest_entries(|| fs::read_dir(dir), dir)
}

/// Collect manifest files from a directory, propagating any access error.
/// The `read_dir` closure is injected so error paths are testable on every
/// platform without relying on OS-specific permission semantics.
fn read_manifest_entries<F>(read_dir: F, dir: &Path) -> Result<Vec<PathBuf>, ComposeError>
where
    F: FnOnce() -> std::io::Result<fs::ReadDir>,
{
    let mut paths = Vec::new();
    for entry in read_dir().map_err(|source| ComposeError::Read {
        path: dir.display().to_string(),
        source,
    })? {
        let entry = entry.map_err(|source| ComposeError::Read {
            path: dir.display().to_string(),
            source,
        })?;
        let path = entry.path();
        let metadata = match fs::metadata(&path) {
            Ok(metadata) => metadata,
            // A file removed between read_dir and stat is simply not there.
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => {
                return Err(ComposeError::Read {
                    path: path.display().to_string(),
                    source: error,
                })
            }
        };
        if !metadata.is_file() {
            continue;
        }
        let is_manifest = path
            .file_name()
            .and_then(|name| name.to_str())
            .map(|name| name.ends_with(".cuemesh.yaml") || name.ends_with(".cuemesh.json"))
            .unwrap_or(false);
        if is_manifest {
            paths.push(path);
        }
    }
    paths.sort_by_key(|path| path.to_string_lossy().replace('\\', "/"));
    Ok(paths)
}

fn collect_documents(
    root: &Path,
    path: &Path,
    depth: usize,
    active: &mut HashSet<PathBuf>,
    output: &mut Vec<LoadedDocument>,
    replacement: Option<(&Path, &Value)>,
) -> Result<(), ComposeError> {
    if depth > 8 {
        return Err(ComposeError::IncludeDepth(path.display().to_string()));
    }
    let canonical = path.canonicalize().map_err(|source| ComposeError::Read {
        path: path.display().to_string(),
        source,
    })?;
    if !canonical.starts_with(root.canonicalize().map_err(|source| ComposeError::Read {
        path: root.display().to_string(),
        source,
    })?) {
        return Err(ComposeError::IncludeEscapesDirectory(
            path.display().to_string(),
        ));
    }
    if !active.insert(canonical.clone()) {
        return Err(ComposeError::IncludeCycle(path.display().to_string()));
    }

    let raw = if let Some((_, value)) = replacement.filter(|(path, _)| *path == canonical) {
        value.clone()
    } else {
        let bytes = fs::read(&canonical).map_err(|source| ComposeError::Read {
            path: canonical.display().to_string(),
            source,
        })?;
        if canonical.extension().and_then(|ext| ext.to_str()) == Some("json") {
            serde_json::from_slice(&bytes).map_err(|source| ComposeError::Parse {
                path: canonical.display().to_string(),
                message: source.to_string(),
            })?
        } else {
            serde_yaml::from_slice(&bytes).map_err(|source| ComposeError::Parse {
                path: canonical.display().to_string(),
                message: source.to_string(),
            })?
        }
    };
    let document: TeamDocument =
        serde_json::from_value(raw.clone()).map_err(|source| ComposeError::Parse {
            path: canonical.display().to_string(),
            message: source.to_string(),
        })?;
    validate_document(&canonical, &document)?;

    for include in &document.includes {
        let include_path = Path::new(include);
        if include_path.is_absolute() {
            return Err(ComposeError::AbsoluteInclude(include.clone()));
        }
        if include_path
            .components()
            .any(|component| component == Component::ParentDir)
        {
            return Err(ComposeError::IncludeEscapesDirectory(include.clone()));
        }
        let resolved = canonical.parent().unwrap_or(root).join(include_path);
        collect_documents(root, &resolved, depth + 1, active, output, replacement)?;
    }

    output.push(LoadedDocument {
        path: canonical.clone(),
        document,
        raw,
    });
    active.remove(&canonical);
    Ok(())
}

fn validate_document(path: &Path, document: &TeamDocument) -> Result<(), ComposeError> {
    if let Some(api_version) = &document.api_version {
        if api_version != API_VERSION {
            return Err(ComposeError::InvalidDocument {
                path: path.display().to_string(),
                message: format!("apiVersion must be {API_VERSION}"),
            });
        }
    }
    if let Some(kind) = &document.kind {
        if kind != TEAM_KIND {
            return Err(ComposeError::InvalidDocument {
                path: path.display().to_string(),
                message: format!("kind must be {TEAM_KIND}"),
            });
        }
    }
    for agent in &document.agents {
        if agent.max_concurrent_runs == Some(0) {
            return Err(ComposeError::InvalidDocument {
                path: path.display().to_string(),
                message: format!(
                    "agent {} max_concurrent_runs must be a positive integer",
                    agent.id
                ),
            });
        }
        for (protocol, entrypoint) in agent.entrypoints.iter().flat_map(|items| items.iter()) {
            if entrypoint.command.is_some() && entrypoint.endpoint.is_some() {
                return Err(ComposeError::EntrypointShapeConflict {
                    id: agent.id.clone(),
                    protocol: protocol.clone(),
                });
            }
            if entrypoint.extra.get("protocol").and_then(Value::as_str)
                == Some(OPENMAUSBOT_PROTOCOL)
                && (protocol != "acp"
                    || entrypoint.endpoint.as_deref() != Some(OPENMAUSBOT_ENDPOINT)
                    || entrypoint.extra.keys().any(|key| key != "protocol"))
            {
                return Err(ComposeError::InvalidDocument {
                    path: path.display().to_string(),
                    message: format!("{} must use entrypoints.acp with protocol openmausbot and endpoint {OPENMAUSBOT_ENDPOINT} only", agent.id),
                });
            }
        }
    }
    for gateway in &document.gateways {
        validate_gateway(path, gateway)?;
    }
    Ok(())
}

pub fn is_valid_env_var_name(name: &str) -> bool {
    let mut chars = name.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    if name.len() > 128 || !(first.is_ascii_alphabetic() || first == '_') {
        return false;
    }
    chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

pub fn is_loopback_host(host: &str) -> bool {
    let lowered = host.trim().to_ascii_lowercase();
    let unbracketed = lowered
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(&lowered);
    if unbracketed == "localhost" || unbracketed == "::1" {
        return true;
    }
    if let Ok(ip) = unbracketed.parse::<std::net::IpAddr>() {
        return ip.is_loopback();
    }
    false
}

fn extract_authority_host(authority: &str) -> &str {
    if let Some(rest) = authority.strip_prefix('[') {
        if let Some(end) = rest.find(']') {
            return &authority[..=end + 1];
        }
        return authority;
    }
    match authority.rsplit_once(':') {
        Some((host, port)) if !port.is_empty() && port.chars().all(|c| c.is_ascii_digit()) => host,
        _ => authority,
    }
}

fn validate_model_base_url(base_url: &str) -> Result<(), &'static str> {
    let base = base_url.trim();
    if base.is_empty() || base.chars().any(char::is_whitespace) {
        return Err("base_url must be an absolute URL without credentials");
    }
    let (is_http, rest) = if let Some(rest) = base.strip_prefix("https://") {
        (false, rest)
    } else if let Some(rest) = base.strip_prefix("http://") {
        (true, rest)
    } else {
        return Err("base_url must start with https:// or http://");
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
    if authority.is_empty() || authority.contains('@') {
        return Err("base_url must be an absolute URL without credentials");
    }
    let host = extract_authority_host(authority);
    if host.is_empty() {
        return Err("base_url must include a host");
    }
    if is_http && !is_loopback_host(host) {
        return Err("non-loopback base_url must use https://");
    }
    Ok(())
}

fn validate_proxy_url(proxy: &str) -> Result<(), &'static str> {
    let trimmed = proxy.trim();
    if trimmed.is_empty() || trimmed.chars().any(char::is_whitespace) {
        return Err("proxy must be a valid URL without whitespace");
    }
    let rest = trimmed
        .strip_prefix("https://")
        .or_else(|| trimmed.strip_prefix("http://"))
        .or_else(|| trimmed.strip_prefix("socks5://"))
        .or_else(|| trimmed.strip_prefix("socks5h://"))
        .ok_or("proxy must start with http://, https://, socks5://, or socks5h://")?;
    let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
    if authority.is_empty() {
        return Err("proxy must include a host");
    }
    Ok(())
}

fn is_valid_http_header_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
}

fn resolve_model_api_from_gateways(
    agent: &AgentManifest,
    gateways: &[GatewayManifest],
) -> Result<ResolvedModelApi, String> {
    if agent.agent_type != AgentType::ModelApi {
        return Err(format!("agent {} is not type model-api", agent.id));
    }
    if agent
        .entrypoints
        .get("acp")
        .and_then(|entry| entry.command.as_ref())
        .is_some()
    {
        return Err("a model-api agent must not declare an ACP command".into());
    }
    let raw_model_entrypoint = agent
        .entrypoints
        .get("model")
        .ok_or_else(|| "missing entrypoints.model".to_string())?;
    let model_ep = raw_model_entrypoint.as_model_entrypoint()?;

    let (gateway_id, gateway_ref) = match model_ep.gateway.as_deref().map(str::trim) {
        Some(id) if !id.is_empty() => {
            if model_ep.base_url.is_some() {
                return Err("entrypoints.model cannot set both gateway and inline base_url".into());
            }
            let gw = gateways
                .iter()
                .find(|g| g.id == id)
                .ok_or_else(|| format!("gateway '{id}' does not exist"))?;
            (Some(gw.id.clone()), Some(gw))
        }
        Some(_) => return Err("entrypoints.model.gateway cannot be empty".into()),
        None => (None, None),
    };

    let base_url = match gateway_ref {
        Some(gw) => gw.base_url.trim().to_string(),
        None => model_ep
            .base_url
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| "entrypoints.model must declare either gateway or base_url".to_string())?
            .to_string(),
    };
    validate_model_base_url(&base_url).map_err(str::to_string)?;

    let token_env = model_ep
        .token_env
        .as_deref()
        .or_else(|| gateway_ref.and_then(|gw| gw.token_env.as_deref()))
        .map(str::trim)
        .map(str::to_string);
    if let Some(ref var) = token_env {
        if !is_valid_env_var_name(var) {
            return Err(format!(
                "token_env '{var}' must be a valid environment variable name"
            ));
        }
    }

    for (header, env_name) in &model_ep.headers_env {
        if !is_valid_http_header_name(header) {
            return Err(format!(
                "headers_env contains invalid header name '{header}'"
            ));
        }
        if !is_valid_env_var_name(env_name) {
            return Err(format!(
                "headers_env['{header}'] '{env_name}' must be a valid environment variable name"
            ));
        }
    }

    if let Some(proxy) = model_ep.proxy.as_deref() {
        validate_proxy_url(proxy).map_err(str::to_string)?;
    }

    // `max_tool_steps` is accepted by the contract but no tool loop is executed
    // in v1, so a non-default value would silently do nothing.
    if model_ep
        .max_tool_steps
        .is_some_and(|steps| steps != DEFAULT_MAX_TOOL_STEPS)
    {
        return Err(format!(
            "entrypoints.model.max_tool_steps is not implemented in v1; omit it or set {DEFAULT_MAX_TOOL_STEPS}"
        ));
    }

    if let Some(timeout_ms) = model_ep.timeout_ms {
        if timeout_ms == 0 {
            return Err("timeout_ms must be greater than 0".into());
        }
    }
    if let Some(max_output_tokens) = model_ep.max_output_tokens {
        if max_output_tokens == 0 {
            return Err("max_output_tokens must be greater than 0".into());
        }
    }
    if let Some(temperature) = model_ep.temperature {
        if !temperature.is_finite() || !(0.0..=2.0).contains(&temperature) {
            return Err("temperature must be between 0.0 and 2.0".into());
        }
    }

    let gateway_models = gateway_ref.map(|gw| gw.models.as_slice()).unwrap_or(&[]);
    if !gateway_models.is_empty() && !model_ep.models.is_empty() {
        for m in &model_ep.models {
            if !gateway_models.iter().any(|allowed| allowed == m) {
                return Err(format!(
                    "model '{m}' in entrypoints.model.models is not in gateway allowlist"
                ));
            }
        }
    }

    let allowed_models = if !model_ep.models.is_empty() {
        model_ep.models.clone()
    } else {
        gateway_models.to_vec()
    };

    let effective_model = model_ep
        .model
        .as_deref()
        .or(agent.model.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    if !allowed_models.is_empty() {
        if let Some(ref m) = effective_model {
            if !allowed_models.iter().any(|allowed| allowed == m) {
                return Err(format!(
                    "model '{m}' is not in the declared allowlist [{}]",
                    allowed_models.join(", ")
                ));
            }
        }
    }

    let provider = agent.provider.clone().or_else(|| gateway_id.clone());

    Ok(ResolvedModelApi {
        gateway_id,
        provider,
        base_url,
        token_env,
        protocol: model_ep.protocol,
        model: effective_model,
        allowed_models,
        effort: model_ep.effort,
        stream: model_ep.stream.unwrap_or(true),
        timeout_ms: model_ep.timeout_ms.unwrap_or(300_000),
        max_tool_steps: model_ep.max_tool_steps.unwrap_or(DEFAULT_MAX_TOOL_STEPS),
        max_output_tokens: model_ep.max_output_tokens,
        temperature: model_ep.temperature,
        headers_env: model_ep.headers_env,
        proxy: model_ep.proxy,
        allow_private_base_url: model_ep.allow_private_base_url.unwrap_or(false),
    })
}

fn validate_gateway(path: &Path, gateway: &GatewayManifest) -> Result<(), ComposeError> {
    let invalid = |message: &str| ComposeError::InvalidDocument {
        path: path.display().to_string(),
        message: format!("gateway {}: {message}", gateway.id),
    };
    if gateway.id.is_empty()
        || gateway.id.len() > 64
        || !gateway
            .id
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, '-' | '_'))
    {
        return Err(invalid("id must be 1-64 lowercase letters, digits, - or _"));
    }
    let base = gateway.base_url.trim();
    let rest = base
        .strip_prefix("https://")
        .or_else(|| base.strip_prefix("http://"))
        .ok_or_else(|| invalid("base_url must start with https:// or http://"))?;
    let authority = rest.split('/').next().unwrap_or_default();
    if authority.is_empty() || authority.contains('@') || base.chars().any(char::is_whitespace) {
        return Err(invalid(
            "base_url must be an absolute URL without credentials",
        ));
    }
    if let Some(variable) = &gateway.token_env {
        if variable.is_empty()
            || variable.len() > 128
            || !variable
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_')
        {
            return Err(invalid("token_env must be an environment variable name"));
        }
    }
    Ok(())
}

fn compose(root: &Path, documents: Vec<LoadedDocument>) -> Result<ManifestSet, ComposeError> {
    let canonical_root = root.canonicalize().map_err(|source| ComposeError::Read {
        path: root.display().to_string(),
        source,
    })?;
    let mut metadata = TeamMetadata::default();
    let mut catalogs = Catalogs::default();
    let mut channels = Vec::<Channel>::new();
    let mut agents = Vec::<AgentManifest>::new();
    let mut workflows = Vec::<TeamWorkflow>::new();
    let mut gateways = Vec::<GatewayManifest>::new();
    let mut plugins = Vec::<profile::PatchDirective>::new();
    let mut records = Vec::new();
    let mut file_ids = HashSet::new();

    for (order, loaded) in documents.into_iter().enumerate() {
        let document = loaded.document;
        if let Some(name) = document.metadata.name.clone() {
            if let Some(existing) = &metadata.name {
                if existing != &name {
                    return Err(ComposeError::TeamNameConflict {
                        first: existing.clone(),
                        second: name,
                    });
                }
            } else {
                metadata.name = Some(name);
            }
        }
        if document.metadata.version.is_some() {
            metadata.version = document.metadata.version.clone();
        }
        if document.metadata.description.is_some() {
            metadata.description = document.metadata.description.clone();
        }
        for gateway in document.gateways {
            if gateways.iter().any(|existing| existing.id == gateway.id) {
                return Err(ComposeError::DuplicateCueMeshId(format!(
                    "gateway {}",
                    gateway.id
                )));
            }
            gateways.push(gateway);
        }

        let agent_ids = document
            .agents
            .iter()
            .map(|agent| agent.id.clone())
            .collect::<Vec<_>>();
        merge_catalogs(&mut catalogs, document.catalogs)?;
        merge_channels(&mut channels, document.channels)?;
        for agent in document.agents {
            merge_agent(&mut agents, agent)?;
        }
        for workflow in document.workflows {
            if workflows.iter().any(|item| item.id == workflow.id) {
                return Err(ComposeError::DuplicateCatalogId {
                    kind: "workflow".into(),
                    id: workflow.id,
                });
            }
            workflows.push(workflow);
        }
        plugins.extend(document.plugins);

        let relative = loaded
            .path
            .strip_prefix(&canonical_root)
            .unwrap_or(&loaded.path)
            .to_string_lossy()
            .replace('\\', "/");
        let id = document
            .metadata
            .manifest
            .clone()
            .unwrap_or_else(|| relative.clone());
        if !file_ids.insert(id.clone()) {
            return Err(ComposeError::DuplicateCueMeshId(id));
        }
        records.push(ManifestRecord {
            id,
            path: relative,
            team: document.metadata.name,
            order: order as u32,
            agent_ids,
            raw: loaded.raw,
        });
    }

    let api_version = API_VERSION.to_string();
    let kind = TEAM_KIND.to_string();
    agents.retain(|agent| agent.enabled != Some(false));
    for agent in &agents {
        if agent.agent_type == AgentType::ModelApi {
            resolve_model_api_from_gateways(agent, &gateways).map_err(|message| {
                ComposeError::InvalidModelAgent {
                    id: agent.id.clone(),
                    message,
                }
            })?;
        }
    }
    Ok(ManifestSet {
        team: TeamManifest {
            api_version,
            kind,
            metadata,
            catalogs,
            channels,
            agents,
            workflows,
            gateways,
            plugins,
        },
        files: records,
    })
}

fn merge_catalogs(target: &mut Catalogs, incoming: Catalogs) -> Result<(), ComposeError> {
    for entry in incoming.skills {
        if let Some(existing) = target.skills.iter_mut().find(|item| item.id == entry.id) {
            merge_optional(&mut existing.name, entry.name);
            merge_optional(&mut existing.description, entry.description);
            merge_optional_checked(
                &mut existing.source,
                entry.source,
                "skills",
                &entry.id,
                "source",
            )?;
            merge_optional_checked(
                &mut existing.workspace,
                entry.workspace,
                "skills",
                &entry.id,
                "workspace",
            )?;
            merge_optional(&mut existing.prompt_guidance, entry.prompt_guidance);
            for (key, value) in entry.extra {
                existing.extra.insert(key, value);
            }
        } else {
            target.skills.push(entry);
        }
    }
    for entry in incoming.mcp_servers {
        if let Some(existing) = target
            .mcp_servers
            .iter_mut()
            .find(|item| item.id == entry.id)
        {
            merge_optional(&mut existing.name, entry.name);
            merge_optional(&mut existing.description, entry.description);
            merge_optional_checked(
                &mut existing.transport,
                entry.transport,
                "mcpServers",
                &entry.id,
                "transport",
            )?;
            merge_optional_checked(
                &mut existing.source,
                entry.source,
                "mcpServers",
                &entry.id,
                "source",
            )?;
            merge_optional_checked(
                &mut existing.workspace,
                entry.workspace,
                "mcpServers",
                &entry.id,
                "workspace",
            )?;
            for (key, value) in entry.extra {
                existing.extra.insert(key, value);
            }
        } else {
            target.mcp_servers.push(entry);
        }
    }
    Ok(())
}

fn merge_channels(target: &mut Vec<Channel>, incoming: Vec<Channel>) -> Result<(), ComposeError> {
    for channel in incoming {
        if let Some(existing) = target.iter_mut().find(|item| item.id == channel.id) {
            if existing.channel_type != channel.channel_type {
                return Err(ComposeError::ChannelTypeConflict { id: channel.id });
            }
            for (key, value) in channel.route {
                existing.route.insert(key, value);
            }
        } else {
            target.push(channel);
        }
    }
    Ok(())
}

fn merge_agent(
    target: &mut Vec<AgentManifest>,
    incoming: AgentDocument,
) -> Result<(), ComposeError> {
    if let Some(existing) = target.iter_mut().find(|agent| agent.id == incoming.id) {
        if let Some(agent_type) = incoming.agent_type {
            if existing.agent_type != agent_type {
                return Err(ComposeError::AgentTypeConflict { id: incoming.id });
            }
        }
        merge_optional(&mut existing.name, incoming.name);
        merge_optional(&mut existing.enabled, incoming.enabled);
        merge_optional(&mut existing.avatar, incoming.avatar);
        merge_optional(&mut existing.provider, incoming.provider);
        merge_optional(&mut existing.model, incoming.model);
        merge_optional(&mut existing.description, incoming.description);
        merge_optional(&mut existing.instructions, incoming.instructions);
        merge_optional(&mut existing.role, incoming.role);
        merge_optional(
            &mut existing.max_concurrent_runs,
            incoming.max_concurrent_runs,
        );
        if let Some(tags) = incoming.tags {
            for tag in tags {
                if !existing.tags.iter().any(|item| item == &tag) {
                    existing.tags.push(tag);
                }
            }
        }
        if let Some(entrypoints) = incoming.entrypoints {
            for (protocol, entrypoint) in entrypoints {
                if let Some(existing_entrypoint) = existing.entrypoints.get(&protocol) {
                    if !existing_entrypoint.equivalent(&entrypoint) {
                        return Err(ComposeError::EntrypointConflict {
                            id: existing.id.clone(),
                            protocol,
                        });
                    }
                } else {
                    existing.entrypoints.insert(protocol, entrypoint);
                }
            }
        }
        if let Some(skills) = incoming.skills {
            merge_skill_bindings(&mut existing.skills, skills);
        }
        if let Some(mcp_servers) = incoming.mcp_servers {
            merge_mcp_bindings(&mut existing.mcp_servers, mcp_servers);
        }
        if let Some(capabilities) = incoming.capabilities {
            apply_capabilities(&mut existing.capabilities, capabilities);
        }
    } else {
        target.push(AgentManifest {
            id: incoming.id,
            agent_type: incoming.agent_type.unwrap_or_default(),
            enabled: incoming.enabled,
            name: incoming.name,
            avatar: incoming.avatar,
            provider: incoming.provider,
            model: incoming.model,
            description: incoming.description,
            instructions: incoming.instructions,
            role: incoming.role,
            max_concurrent_runs: incoming.max_concurrent_runs,
            tags: incoming.tags.unwrap_or_default(),
            entrypoints: incoming.entrypoints.unwrap_or_default(),
            skills: incoming.skills.unwrap_or_default(),
            mcp_servers: incoming.mcp_servers.unwrap_or_default(),
            capabilities: incoming
                .capabilities
                .map_or_else(Capabilities::default, into_capabilities),
        });
    }
    Ok(())
}

fn merge_skill_bindings(
    target: &mut BindingList<SkillBinding>,
    incoming: BindingList<SkillBinding>,
) {
    target.policy = incoming.policy;
    for binding in incoming.items {
        if let Some(existing) = target
            .items
            .iter_mut()
            .find(|item| item.reference == binding.reference)
        {
            merge_optional(&mut existing.version, binding.version);
            if binding.enabled.is_some() {
                existing.enabled = binding.enabled;
            }
        } else {
            target.items.push(binding);
        }
    }
}

fn merge_mcp_bindings(target: &mut BindingList<McpBinding>, incoming: BindingList<McpBinding>) {
    target.policy = incoming.policy;
    for binding in incoming.items {
        if let Some(existing) = target
            .items
            .iter_mut()
            .find(|item| item.reference == binding.reference)
        {
            if binding.enabled.is_some() {
                existing.enabled = binding.enabled;
            }
        } else {
            target.items.push(binding);
        }
    }
}

fn merge_optional<T>(target: &mut Option<T>, incoming: Option<T>) {
    if incoming.is_some() {
        *target = incoming;
    }
}

fn merge_optional_checked(
    target: &mut Option<String>,
    incoming: Option<String>,
    kind: &str,
    id: &str,
    field: &str,
) -> Result<(), ComposeError> {
    if let (Some(existing), Some(next)) = (target.as_ref(), incoming.as_ref()) {
        if existing != next {
            return Err(ComposeError::CatalogConflict {
                kind: kind.to_string(),
                id: id.to_string(),
                field: field.to_string(),
            });
        }
    } else if incoming.is_some() {
        *target = incoming;
    }
    Ok(())
}

fn into_capabilities(document: CapabilityDocument) -> Capabilities {
    let mut capabilities = Capabilities::default();
    apply_capabilities(&mut capabilities, document);
    capabilities
}

fn apply_capabilities(target: &mut Capabilities, incoming: CapabilityDocument) {
    if let Some(value) = incoming.sessions {
        target.sessions = value;
    }
    if let Some(value) = incoming.skills {
        target.skills = value;
    }
    if let Some(value) = incoming.mcp {
        target.mcp = value;
    }
    if let Some(value) = incoming.tools {
        target.tools = value;
    }
    if let Some(value) = incoming.channels {
        target.channels = value;
    }
    if let Some(value) = incoming.computers {
        target.computers = value;
    }
    if let Some(value) = incoming.routines {
        target.routines = value;
    }
    if let Some(value) = incoming.approvals {
        target.approvals = value;
    }
    if let Some(value) = incoming.agui {
        target.agui = value;
    }
    if let Some(value) = incoming.a2a {
        target.a2a = value;
    }
    if let Some(value) = incoming.acp {
        target.acp = value;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use tempfile::tempdir;

    #[test]
    fn empty_directory_yields_no_manifests() {
        let dir = tempdir().unwrap();
        match ManifestSet::load(dir.path()) {
            Err(ComposeError::NoManifests(_)) => {}
            other => panic!("expected NoManifests, got {other:?}"),
        }
    }

    #[test]
    fn unreadable_directory_yields_read_error_not_no_manifests() {
        // Permission handling differs across platforms (especially Windows), so
        // inject a PermissionDenied at the read_dir boundary to verify the
        // error is propagated instead of being collapsed into NoManifests.
        let error = std::io::Error::new(std::io::ErrorKind::PermissionDenied, "permission denied");
        let result: Result<Vec<PathBuf>, ComposeError> =
            read_manifest_entries(|| Err(error), Path::new("dir"));
        match result {
            Err(ComposeError::Read { .. }) => {}
            other => panic!("expected Read, got {other:?}"),
        }
    }

    #[test]
    fn composes_includes_in_declared_order_and_unions_agent_bindings() {
        let dir = tempdir().unwrap();
        fs::write(
            dir.path().join("cuemesh.yaml"),
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata:
  name: studio
includes:
  - base.cuemesh.yaml
  - tools.cuemesh.yaml
agents:
  - id: maya
    type: dcc-mcp
    capabilities:
      mcp: supported
"#,
        )
        .unwrap();
        fs::write(
            dir.path().join("base.cuemesh.yaml"),
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata:
  name: studio
  manifest: base
agents:
  - id: maya
    type: dcc-mcp
    name: Maya
    entrypoints:
      mcp:
        command: [dcc-mcp]
    skills:
      policy: declared-only
      items:
        - ref: dcc-mcp
"#,
        )
        .unwrap();
        fs::write(
            dir.path().join("tools.cuemesh.yaml"),
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata:
  name: studio
  manifest: tools
catalogs:
  skills:
    - id: dcc-mcp
      name: DCC-MCP
agents:
  - id: maya
    type: dcc-mcp
    skills:
      items:
        - ref: dcc-mcp
          version: "1"
"#,
        )
        .unwrap();

        let set = ManifestSet::load(dir.path()).unwrap();
        assert_eq!(
            set.files
                .iter()
                .map(|file| file.id.as_str())
                .collect::<Vec<_>>(),
            vec!["base", "tools", "cuemesh.yaml"]
        );
        let agent = set.agent("maya").unwrap();
        assert_eq!(agent.skills.items.len(), 1);
        assert_eq!(agent.skills.items[0].version.as_deref(), Some("1"));
        assert_eq!(set.team.agents.len(), 1);
    }

    #[test]
    fn rejects_conflicting_agent_types() {
        let dir = tempdir().unwrap();
        fs::write(
            dir.path().join("a.cuemesh.yaml"),
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata: { name: studio }
agents: [{ id: one, type: generic }]
"#,
        )
        .unwrap();
        fs::write(
            dir.path().join("b.cuemesh.yaml"),
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata: { name: studio }
agents: [{ id: one, type: monica }]
"#,
        )
        .unwrap();

        let error = ManifestSet::load(dir.path()).unwrap_err();
        assert!(matches!(error, ComposeError::AgentTypeConflict { .. }));
    }

    #[test]
    fn preserves_unknown_capabilities() {
        let dir = tempdir().unwrap();
        fs::write(
            dir.path().join("team.cuemesh.yaml"),
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata: { name: studio }
agents: [{ id: one, type: generic }]
"#,
        )
        .unwrap();

        let set = ManifestSet::load(dir.path()).unwrap();
        assert_eq!(
            set.agent("one").unwrap().capabilities.skills,
            Capability::Unknown
        );
    }
    #[test]
    fn gateways_are_declared_without_secrets_and_merged_by_id() {
        let dir = tempdir().unwrap();
        fs::write(
            dir.path().join("cuemesh.yaml"),
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata:
  name: studio
gateways:
  - id: magpie
    base_url: https://gateway.example/v1
    token_env: MAGPIE_TOKEN
    models: ["gpt-5-codex"]
"#,
        )
        .unwrap();
        let set = ManifestSet::load(dir.path()).unwrap();
        assert_eq!(set.team.gateways.len(), 1);
        assert_eq!(set.team.gateways[0].id, "magpie");
        assert!(set.team.gateways[0].token_env.is_some());
    }

    #[test]
    fn a_gateway_url_cannot_carry_credentials() {
        let dir = tempdir().unwrap();
        fs::write(
            dir.path().join("cuemesh.yaml"),
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
gateways:
  - id: magpie
    base_url: https://user:secret@gateway.example/v1
"#,
        )
        .unwrap();
        let error = ManifestSet::load(dir.path()).unwrap_err();
        assert!(error.to_string().contains("without credentials"), "{error}");
    }

    #[test]
    fn a_gateway_token_must_be_an_environment_variable_name() {
        let dir = tempdir().unwrap();
        fs::write(
            dir.path().join("cuemesh.yaml"),
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
gateways:
  - id: magpie
    base_url: https://gateway.example/v1
    token_env: sk-live-abcdef
"#,
        )
        .unwrap();
        let error = ManifestSet::load(dir.path()).unwrap_err();
        assert!(
            error.to_string().contains("environment variable name"),
            "{error}"
        );
    }

    #[test]
    fn model_api_manifest_with_gateway_validates_and_resolves() {
        let dir = tempdir().unwrap();
        fs::write(
            dir.path().join("cuemesh.yaml"),
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata:
  name: cloud
gateways:
  - id: meta
    name: Meta Model API
    base_url: https://api.meta.ai/v1
    token_env: MODEL_API_KEY
    models: ["muse-wonder-1.0", "muse-spark-1.3"]
agents:
  - id: muse
    type: model-api
    name: Muse Wonder
    provider: meta
    model: muse-wonder-1.0
    entrypoints:
      model:
        gateway: meta
        protocol: responses
        effort: high
        stream: true
        timeout_ms: 300000
        max_tool_steps: 16
    capabilities:
      sessions: supported
      tools: supported
      mcp: supported
"#,
        )
        .unwrap();

        let set = ManifestSet::load(dir.path()).unwrap();
        let agent = set.agent("muse").unwrap();
        assert_eq!(agent.agent_type, AgentType::ModelApi);
        let resolved = set.resolve_model_api(agent).unwrap();
        assert_eq!(resolved.gateway_id.as_deref(), Some("meta"));
        assert_eq!(resolved.base_url, "https://api.meta.ai/v1");
        assert_eq!(resolved.token_env.as_deref(), Some("MODEL_API_KEY"));
        assert_eq!(resolved.protocol, ModelApiProtocol::Responses);
        assert_eq!(resolved.model.as_deref(), Some("muse-wonder-1.0"));
        assert_eq!(
            resolved.allowed_models,
            vec!["muse-wonder-1.0", "muse-spark-1.3"]
        );
        assert_eq!(resolved.effort.as_deref(), Some("high"));
        assert!(resolved.stream);
        assert_eq!(resolved.timeout_ms, 300_000);
        assert_eq!(resolved.max_tool_steps, 16);
    }

    #[test]
    fn model_api_rejects_unknown_gateway_and_disallowed_model_and_unknown_field() {
        let dir = tempdir().unwrap();
        // 1. Unknown gateway
        fs::write(
            dir.path().join("cuemesh.yaml"),
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
agents:
  - id: muse
    type: model-api
    entrypoints:
      model:
        gateway: nonexistent
"#,
        )
        .unwrap();
        let err = ManifestSet::load(dir.path()).unwrap_err();
        assert!(err.to_string().contains("does not exist"), "{err}");

        // 2. Model outside allowlist
        fs::write(
            dir.path().join("cuemesh.yaml"),
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
gateways:
  - id: meta
    base_url: https://api.meta.ai/v1
    token_env: MODEL_API_KEY
    models: ["muse-wonder-1.0"]
agents:
  - id: muse
    type: model-api
    model: gpt-99
    entrypoints:
      model:
        gateway: meta
"#,
        )
        .unwrap();
        let err = ManifestSet::load(dir.path()).unwrap_err();
        assert!(err.to_string().contains("allowlist"), "{err}");

        // 3. Unknown field in entrypoints.model (deny_unknown_fields)
        fs::write(
            dir.path().join("cuemesh.yaml"),
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
agents:
  - id: muse
    type: model-api
    entrypoints:
      model:
        base_url: https://api.meta.ai/v1
        api_key: secret-inline-key
"#,
        )
        .unwrap();
        let err = ManifestSet::load(dir.path()).unwrap_err();
        assert!(err.to_string().contains("unknown field"), "{err}");

        // 4. Non-loopback http:// rejected
        fs::write(
            dir.path().join("cuemesh.yaml"),
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
agents:
  - id: muse
    type: model-api
    entrypoints:
      model:
        base_url: http://api.meta.ai/v1
        token_env: MODEL_API_KEY
"#,
        )
        .unwrap();
        let err = ManifestSet::load(dir.path()).unwrap_err();
        assert!(err.to_string().contains("https://"), "{err}");

        // 5. Loopback http:// allowed
        fs::write(
            dir.path().join("cuemesh.yaml"),
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
agents:
  - id: local-llm
    type: model-api
    entrypoints:
      model:
        base_url: http://127.0.0.1:8080/v1
        protocol: chat
        allow_private_base_url: true
"#,
        )
        .unwrap();
        assert!(ManifestSet::load(dir.path()).is_ok());

        // 6. ACP command forbidden on model-api agent
        fs::write(
            dir.path().join("cuemesh.yaml"),
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
agents:
  - id: muse
    type: model-api
    entrypoints:
      acp:
        command: [claude]
      model:
        base_url: https://api.meta.ai/v1
        token_env: MODEL_API_KEY
"#,
        )
        .unwrap();
        let err = ManifestSet::load(dir.path()).unwrap_err();
        assert!(err.to_string().contains("ACP command"), "{err}");

        // 7. Invalid token_env name rejected
        fs::write(
            dir.path().join("cuemesh.yaml"),
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
agents:
  - id: muse
    type: model-api
    entrypoints:
      model:
        base_url: https://api.meta.ai/v1
        token_env: 123-BAD
"#,
        )
        .unwrap();
        let err = ManifestSet::load(dir.path()).unwrap_err();
        assert!(
            err.to_string().contains("environment variable name"),
            "{err}"
        );
    }

    #[test]
    fn serializes_and_aliases_builtin_agent_types() {
        assert_eq!(
            serde_json::from_str::<AgentType>(r#""cursor""#).unwrap(),
            AgentType::Cursor
        );
        assert_eq!(
            serde_json::to_string(&AgentType::Cursor).unwrap(),
            r#""cursor""#
        );
        assert_eq!(
            serde_json::from_str::<AgentType>(r#""opencode""#).unwrap(),
            AgentType::OpenCode
        );
        assert_eq!(
            serde_json::to_string(&AgentType::OpenCode).unwrap(),
            r#""opencode""#
        );
        assert_eq!(
            serde_json::from_str::<AgentType>(r#""workbuddy""#).unwrap(),
            AgentType::WorkBuddy
        );
        for alias in ["workbuddy-code", "codebuddy", "codebuddy-code"] {
            assert_eq!(
                serde_json::from_value::<AgentType>(serde_json::json!(alias)).unwrap(),
                AgentType::WorkBuddy
            );
        }
        assert_eq!(
            serde_json::to_string(&AgentType::WorkBuddy).unwrap(),
            r#""workbuddy""#
        );
    }

    #[test]
    fn openmausbot_only_accepts_the_service_bot_api_binding() {
        let dir = tempdir().unwrap();
        for entry in [
            "protocol: openmausbot, command: [openmausbot]",
            "protocol: openmausbot, endpoint: 'https://example.org'",
            "protocol: openmausbot, endpoint: 'env:CUEMESH_OPENMAUSBOT_URL', token_env: OTHER_KEY",
        ] {
            fs::write(dir.path().join("cuemesh.yaml"), format!(
                "apiVersion: cuemesh.dev/v1\nkind: Team\nmetadata: {{name: test}}\nagents:\n- id: bot\n  type: cloud-bot\n  entrypoints:\n    acp: {{{entry}}}\n"
            )).unwrap();
            assert!(matches!(
                ManifestSet::load(dir.path()),
                Err(ComposeError::InvalidDocument { .. })
            ));
        }
    }

    #[test]
    fn composes_workbuddy_and_codebuddy_aliases_for_same_agent() {
        let dir = tempdir().unwrap();
        fs::write(
            dir.path().join("a.cuemesh.yaml"),
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata: { name: studio }
agents: [{ id: buddy, type: workbuddy }]
"#,
        )
        .unwrap();
        fs::write(
            dir.path().join("b.cuemesh.yaml"),
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata: { name: studio }
agents: [{ id: buddy, type: codebuddy, name: CodeBuddy }]
"#,
        )
        .unwrap();

        let set = ManifestSet::load(dir.path()).unwrap();
        let agent = set.agent("buddy").unwrap();
        assert_eq!(agent.agent_type, AgentType::WorkBuddy);
        assert_eq!(agent.name.as_deref(), Some("CodeBuddy"));
    }

    #[test]
    fn model_api_resolves_messages_and_gemini_protocols() {
        let dir = tempdir().unwrap();
        fs::write(
            dir.path().join("cuemesh.yaml"),
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
agents:
  - id: claude-http
    type: model-api
    model: claude-sonnet-4-5
    entrypoints:
      model:
        base_url: https://api.anthropic.com/v1
        token_env: ANTHROPIC_API_KEY
        protocol: messages
  - id: gemini-http
    type: model-api
    model: gemini-2.5-pro
    entrypoints:
      model:
        base_url: https://generativelanguage.googleapis.com/v1beta
        token_env: GEMINI_API_KEY
        protocol: gemini
"#,
        )
        .unwrap();

        let set = ManifestSet::load(dir.path()).unwrap();
        let anthropic = set
            .resolve_model_api(set.agent("claude-http").unwrap())
            .unwrap();
        assert_eq!(anthropic.protocol, ModelApiProtocol::Messages);
        assert_eq!(anthropic.protocol.as_str(), "messages");

        let gemini = set
            .resolve_model_api(set.agent("gemini-http").unwrap())
            .unwrap();
        assert_eq!(gemini.protocol, ModelApiProtocol::Gemini);
        assert_eq!(gemini.protocol.as_str(), "gemini");
    }

    #[test]
    fn max_concurrent_runs_validates_positive_integers_and_merges() {
        let dir = tempdir().unwrap();
        fs::write(
            dir.path().join("team.cuemesh.yaml"),
            "apiVersion: cuemesh.dev/v1\nkind: Team\nmetadata:\n  name: limits\nagents:\n  - id: claude\n    type: claude\n    max_concurrent_runs: 2\n",
        )
        .unwrap();
        let set = ManifestSet::load(dir.path()).unwrap();
        assert_eq!(set.agent("claude").unwrap().max_concurrent_runs, Some(2));
        fs::write(
            dir.path().join("team.cuemesh.yaml"),
            "apiVersion: cuemesh.dev/v1\nkind: Team\nmetadata:\n  name: limits\nagents:\n  - id: claude\n    type: claude\n    max_concurrent_runs: 0\n",
        )
        .unwrap();
        assert!(matches!(
            ManifestSet::load(dir.path()),
            Err(ComposeError::InvalidDocument { .. })
        ));
    }
}
