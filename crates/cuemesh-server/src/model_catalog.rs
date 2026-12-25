//! Unified model + runtime catalog.
//!
//! `GET /api/v1/models/catalog[?agent=<id>][&refresh=true]` merges every
//! source CueMesh knows about for an agent into one deduplicated list so all
//! frontends render the same picker:
//!
//! 1. the agent's advertised run-options (authoritative, `run_options`),
//! 2. host configuration (`~/.claude/settings.json`, `~/.codex/config.toml`,
//!    the configured Codex model catalog and `models_cache.json`),
//! 3. a loopback OpenAI/Anthropic-compatible proxy `/v1/models` when the host
//!    configuration points the agent at `127.0.0.1`/`localhost`,
//! 4. auto-discovered local model services.
//!
//! Results are cached for [`CACHE_TTL`]; a failing source is skipped and never
//! fails the whole response. Models surfaced from host configuration or the
//! loopback proxy are remembered per runtime so run validation accepts them.

use crate::{custom_agents, run_options, AppState, ServerError};
use axum::extract::{Query, State};
use axum::Json;
use cuemesh_manifest::{AgentManifest, AgentType, Entrypoint};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

const CACHE_TTL: Duration = Duration::from_secs(30);
const PROXY_BUDGET: Duration = Duration::from_millis(800);
const PROXY_REQUEST_TIMEOUT: Duration = Duration::from_millis(450);
const MAX_FILE_BYTES: u64 = 8 * 1024 * 1024;
const MAX_PROXY_BYTES: usize = 4 * 1024 * 1024;
const MAX_MODELS: usize = 512;

pub(crate) const SOURCE_RUN_OPTIONS: &str = "run_options";
pub(crate) const SOURCE_HOST_CONFIG: &str = "host_config";
pub(crate) const SOURCE_PROXY: &str = "proxy";
pub(crate) const SOURCE_LOCAL_SERVICE: &str = "local_service";

#[derive(Clone, Debug, PartialEq, Serialize)]
pub(crate) struct CatalogModel {
    pub value: String,
    pub label: String,
    pub provider: String,
    pub source: &'static str,
    pub vision: bool,
    pub default: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub(crate) struct CatalogEffort {
    pub value: String,
    pub label: String,
}

#[derive(Clone, Debug, Serialize)]
pub(crate) struct AgentCatalog {
    pub agent: String,
    pub default_model: Option<String>,
    pub models: Vec<CatalogModel>,
    pub efforts: Vec<CatalogEffort>,
    pub tiers: Vec<String>,
    pub sources: Vec<String>,
    pub generated_at: String,
}

/// One model as reported by a single source, before merging.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct Candidate {
    pub value: String,
    pub label: Option<String>,
    pub provider: Option<String>,
    /// Explicit vision metadata from the source; `None` falls back to the
    /// id/label heuristic.
    pub vision: Option<bool>,
}

impl Candidate {
    fn plain(value: impl Into<String>) -> Self {
        Self {
            value: value.into(),
            ..Self::default()
        }
    }

    fn labeled(value: impl Into<String>, label: Option<String>) -> Self {
        Self {
            value: value.into(),
            label,
            ..Self::default()
        }
    }
}

/// A group of candidates from one named source (e.g. `claude_settings`)
/// mapped to a public `source` kind (e.g. `host_config`).
pub(crate) struct SourceGroup {
    pub name: String,
    pub kind: &'static str,
    pub models: Vec<Candidate>,
}

// ---------------------------------------------------------------------------
// Validation helpers
// ---------------------------------------------------------------------------

pub(crate) fn valid_model_id(id: &str) -> bool {
    !id.is_empty()
        && id != "default"
        && !id.starts_with('-')
        && id.len() <= 128
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.:/@[]".contains(&b))
}

fn clean_label(label: Option<&str>) -> Option<String> {
    label
        .map(str::trim)
        .filter(|s| !s.is_empty() && s.len() <= 160 && !s.chars().any(char::is_control))
        .map(str::to_owned)
}

/// Heuristic vision capability from the model id and label.
pub(crate) fn looks_like_vision(value: &str, label: Option<&str>) -> bool {
    let id = value.to_ascii_lowercase();
    let text = format!("{id} {}", label.unwrap_or_default().to_ascii_lowercase());
    const NON_VISION: [&str; 6] = ["embed", "rerank", "tts", "whisper", "transcribe", "audio"];
    if NON_VISION.iter().any(|kw| id.contains(kw)) {
        return false;
    }
    const VISION: [&str; 12] = [
        "claude",
        "sonnet",
        "opus",
        "haiku",
        "gpt-4o",
        "gpt-4.1",
        "gpt-5",
        "gpt-6",
        "gpt-7",
        "gemini",
        "grok-4",
        "chatgpt-4o",
    ];
    if VISION.iter().any(|kw| text.contains(kw)) {
        return true;
    }
    // `o3` / `o4-mini` style reasoning models accept images.
    let tail = id.rsplit('/').next().unwrap_or(&id);
    if ["o3", "o4"]
        .iter()
        .any(|p| tail == *p || tail.starts_with(&format!("{p}-")))
    {
        return true;
    }
    if text.contains("qwen") && (text.contains("vl") || text.contains("omni")) {
        return true;
    }
    crate::local_services::looks_like_vision_model(&id)
}

/// Best-effort provider inference from a model id.
pub(crate) fn infer_provider(value: &str) -> Option<&'static str> {
    let id = value.to_ascii_lowercase();
    let tail = id.rsplit('/').next().unwrap_or(&id);
    let rules: [(&[&str], &str); 9] = [
        (&["claude", "sonnet", "opus", "haiku"], "anthropic"),
        (&["gpt", "codex", "chatgpt"], "openai"),
        (&["gemini", "gemma"], "google"),
        (&["qwen"], "qwen"),
        (&["deepseek"], "deepseek"),
        (&["glm"], "zhipu"),
        (&["minimax"], "minimax"),
        (&["grok"], "xai"),
        (&["llama", "llava"], "meta"),
    ];
    for (keys, provider) in rules {
        if keys.iter().any(|k| tail.contains(k)) {
            return Some(provider);
        }
    }
    if ["o1", "o3", "o4"]
        .iter()
        .any(|p| tail == *p || tail.starts_with(&format!("{p}-")))
    {
        return Some("openai");
    }
    None
}

fn effort_label(value: &str) -> String {
    match value {
        "xhigh" => "Extra High".into(),
        other => {
            let mut chars = other.chars();
            match chars.next() {
                Some(first) => first.to_uppercase().chain(chars).collect(),
                None => String::new(),
            }
        }
    }
}

fn explicit_vision(item: &Value) -> Option<bool> {
    if let Some(modalities) = item
        .get("input_modalities")
        .or_else(|| item.pointer("/modalities/input"))
        .or_else(|| item.pointer("/architecture/input_modalities"))
        .and_then(Value::as_array)
    {
        return Some(
            modalities
                .iter()
                .filter_map(Value::as_str)
                .any(|m| m.eq_ignore_ascii_case("image")),
        );
    }
    item.get("vision").and_then(Value::as_bool)
}

// ---------------------------------------------------------------------------
// Merge
// ---------------------------------------------------------------------------

/// Merge source groups in priority order. The first occurrence of a value
/// wins for label/source/provider; explicit vision metadata from any source
/// upgrades the flag. The default model is marked (and appended if absent).
pub(crate) fn merge(
    groups: &[SourceGroup],
    default_model: Option<&str>,
    fallback_provider: &str,
) -> Vec<CatalogModel> {
    let mut out: Vec<CatalogModel> = Vec::new();
    let mut index: HashMap<String, usize> = HashMap::new();
    for group in groups {
        for candidate in &group.models {
            let value = candidate.value.trim();
            if !valid_model_id(value) {
                continue;
            }
            if let Some(&at) = index.get(value) {
                if candidate.vision == Some(true) {
                    out[at].vision = true;
                }
                continue;
            }
            if out.len() >= MAX_MODELS {
                continue;
            }
            let label = clean_label(candidate.label.as_deref());
            let vision = candidate
                .vision
                .unwrap_or_else(|| looks_like_vision(value, label.as_deref()));
            let provider = candidate
                .provider
                .clone()
                .filter(|p| !p.trim().is_empty())
                .or_else(|| infer_provider(value).map(str::to_owned))
                .unwrap_or_else(|| fallback_provider.to_owned());
            index.insert(value.to_owned(), out.len());
            out.push(CatalogModel {
                value: value.to_owned(),
                label: label.unwrap_or_else(|| value.to_owned()),
                provider,
                source: group.kind,
                vision,
                default: false,
            });
        }
    }
    if let Some(default) = default_model.filter(|d| valid_model_id(d)) {
        if let Some(&at) = index.get(default) {
            out[at].default = true;
        }
    }
    out
}

// ---------------------------------------------------------------------------
// Host configuration parsing (pure, unit-testable)
// ---------------------------------------------------------------------------

#[derive(Debug, Default, PartialEq)]
pub(crate) struct ClaudeHostConfig {
    pub models: Vec<Candidate>,
    pub default_model: Option<String>,
    pub base_url: Option<String>,
    pub token: Option<String>,
}

const CLAUDE_ENV_MODEL_KEYS: [&str; 6] = [
    "ANTHROPIC_MODEL",
    "ANTHROPIC_DEFAULT_SONNET_MODEL",
    "ANTHROPIC_DEFAULT_OPUS_MODEL",
    "ANTHROPIC_DEFAULT_HAIKU_MODEL",
    "ANTHROPIC_SMALL_FAST_MODEL",
    "CLAUDE_CODE_SUBAGENT_MODEL",
];

fn model_entry(item: &Value) -> Option<Candidate> {
    if let Some(id) = item.as_str() {
        return Some(Candidate::plain(id.trim()));
    }
    let id = ["value", "model", "id", "slug", "name"]
        .iter()
        .find_map(|k| item.get(*k).and_then(Value::as_str))
        .map(str::trim)
        .filter(|s| !s.is_empty())?;
    let label = ["label", "display_name", "displayName", "name"]
        .iter()
        .find_map(|k| item.get(*k).and_then(Value::as_str))
        .filter(|s| s.trim() != id)
        .map(str::to_owned);
    Some(Candidate {
        value: id.to_owned(),
        label,
        provider: None,
        vision: explicit_vision(item),
    })
}

pub(crate) fn parse_claude_settings(bytes: &[u8]) -> ClaudeHostConfig {
    let mut cfg = ClaudeHostConfig::default();
    let Ok(root) = serde_json::from_slice::<Value>(bytes) else {
        return cfg;
    };
    let env = root.get("env").cloned().unwrap_or(Value::Null);
    let env_str = |key: &str| {
        env.get(key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
    };
    for pointer in ["/modelPicker/options", "/availableModels", "/models"] {
        if let Some(items) = root.pointer(pointer).and_then(Value::as_array) {
            cfg.models.extend(items.iter().filter_map(model_entry));
        }
    }
    let selected = root
        .get("model")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let env_model = env_str("ANTHROPIC_MODEL");
    cfg.default_model = selected.clone().or_else(|| env_model.clone());
    if let Some(model) = selected {
        cfg.models.push(Candidate::plain(model));
    }
    for key in CLAUDE_ENV_MODEL_KEYS {
        if let Some(model) = env_str(key) {
            cfg.models.push(Candidate::plain(model));
        }
    }
    cfg.base_url = env_str("ANTHROPIC_BASE_URL");
    cfg.token = env_str("ANTHROPIC_AUTH_TOKEN").or_else(|| env_str("ANTHROPIC_API_KEY"));
    cfg
}

#[derive(Debug, Default, PartialEq)]
pub(crate) struct CodexHostConfig {
    pub model: Option<String>,
    pub model_catalog_json: Option<String>,
    pub base_url: Option<String>,
}

fn toml_string_value(raw: &str) -> Option<String> {
    let raw = raw.trim();
    let quote = raw.chars().next().filter(|c| matches!(c, '"' | '\''))?;
    let rest = &raw[1..];
    let end = rest.find(quote)?;
    let value = &rest[..end];
    Some(if quote == '"' {
        value.replace("\\\\", "\\").replace("\\\"", "\"")
    } else {
        value.to_owned()
    })
}

/// Minimal line-based reader for the handful of string keys used here. It
/// only inspects top-level keys and `[model_providers.<id>]` tables.
pub(crate) fn parse_codex_config(text: &str) -> CodexHostConfig {
    let mut cfg = CodexHostConfig::default();
    let mut section = String::new();
    let mut provider: Option<String> = None;
    let mut provider_urls: HashMap<String, String> = HashMap::new();
    let mut in_multiline = false;
    for line in text.lines() {
        let trimmed = line.trim();
        if in_multiline {
            if trimmed.contains("\"\"\"") || trimmed.contains("'''") {
                in_multiline = false;
            }
            continue;
        }
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        if trimmed.starts_with('[') {
            section = trimmed
                .trim_start_matches('[')
                .trim_end_matches(']')
                .trim()
                .to_owned();
            continue;
        }
        let Some((key, value)) = trimmed.split_once('=') else {
            continue;
        };
        let value = value.trim();
        if value.starts_with("\"\"\"") || value.starts_with("'''") {
            let body = &value[3..];
            if !(body.contains("\"\"\"") || body.contains("'''")) {
                in_multiline = true;
            }
            continue;
        }
        let key = key.trim().trim_matches('"');
        let Some(parsed) = toml_string_value(value) else {
            continue;
        };
        if section.is_empty() {
            match key {
                "model" => cfg.model = Some(parsed),
                "model_catalog_json" => cfg.model_catalog_json = Some(parsed),
                "openai_base_url" => cfg.base_url = Some(parsed),
                "model_provider" => provider = Some(parsed),
                _ => {}
            }
        } else if let Some(id) = section.strip_prefix("model_providers.") {
            if key == "base_url" {
                provider_urls.insert(id.trim_matches('"').to_owned(), parsed);
            }
        }
    }
    if let Some(url) = provider.and_then(|p| provider_urls.remove(&p)) {
        cfg.base_url = Some(url);
    }
    cfg
}

/// Parse a Codex model list (`models_cache.json` or a configured catalog).
pub(crate) fn parse_codex_models_json(bytes: &[u8]) -> Vec<Candidate> {
    let Ok(root) = serde_json::from_slice::<Value>(bytes) else {
        return Vec::new();
    };
    let items = root
        .get("models")
        .or_else(|| root.get("data"))
        .and_then(Value::as_array)
        .or_else(|| root.as_array());
    items
        .into_iter()
        .flatten()
        .filter(|item| {
            item.get("visibility").and_then(Value::as_str) != Some("hide")
                && item.get("hidden").and_then(Value::as_bool) != Some(true)
        })
        .filter_map(model_entry)
        .collect()
}

/// Parse an OpenAI/Anthropic-compatible `/v1/models` response.
pub(crate) fn parse_proxy_models(bytes: &[u8]) -> Vec<Candidate> {
    let Ok(root) = serde_json::from_slice::<Value>(bytes) else {
        return Vec::new();
    };
    root.get("data")
        .or_else(|| root.get("models"))
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|item| {
            let id = item.get("id").and_then(Value::as_str)?.trim();
            let label = ["display_name", "name"]
                .iter()
                .find_map(|k| item.get(*k).and_then(Value::as_str))
                .filter(|s| s.trim() != id)
                .map(str::to_owned);
            Some(Candidate {
                value: id.to_owned(),
                label,
                provider: None,
                vision: explicit_vision(item),
            })
        })
        .collect()
}

pub(crate) fn is_loopback_url(url: &str) -> bool {
    reqwest::Url::parse(url).is_ok_and(|u| {
        matches!(u.scheme(), "http" | "https")
            && matches!(
                u.host_str(),
                Some("127.0.0.1" | "localhost" | "[::1]" | "::1")
            )
    })
}

/// Candidate `/v1/models` URLs for a configured base URL.
pub(crate) fn proxy_model_urls(base: &str) -> Vec<String> {
    let Ok(parsed) = reqwest::Url::parse(base.trim()) else {
        return Vec::new();
    };
    let trimmed = base.trim().trim_end_matches('/').to_owned();
    let mut urls = Vec::new();
    if trimmed.ends_with("/v1") {
        urls.push(format!("{trimmed}/models"));
    } else {
        urls.push(format!("{trimmed}/v1/models"));
    }
    let origin = parsed.origin().ascii_serialization();
    let origin_url = format!("{origin}/v1/models");
    if !urls.contains(&origin_url) {
        urls.push(origin_url);
    }
    urls
}

// ---------------------------------------------------------------------------
// Host IO
// ---------------------------------------------------------------------------

fn home_dir() -> Option<PathBuf> {
    let key = if cfg!(windows) { "USERPROFILE" } else { "HOME" };
    std::env::var_os(key)
        .filter(|p| !p.is_empty())
        .map(PathBuf::from)
}

fn claude_config_dir() -> Option<PathBuf> {
    std::env::var_os("CLAUDE_CONFIG_DIR")
        .filter(|p| !p.is_empty())
        .map(PathBuf::from)
        .or_else(|| home_dir().map(|h| h.join(".claude")))
}

fn codex_home() -> Option<PathBuf> {
    std::env::var_os("CODEX_HOME")
        .filter(|p| !p.is_empty())
        .map(PathBuf::from)
        .or_else(|| home_dir().map(|h| h.join(".codex")))
}

fn read_bounded(path: &Path) -> Option<Vec<u8>> {
    use std::io::Read;
    let file = std::fs::File::open(path).ok()?;
    let mut bytes = Vec::new();
    file.take(MAX_FILE_BYTES + 1).read_to_end(&mut bytes).ok()?;
    (bytes.len() as u64 <= MAX_FILE_BYTES).then_some(bytes)
}

fn env_nonempty(key: &str) -> Option<String> {
    std::env::var(key)
        .ok()
        .map(|v| v.trim().to_owned())
        .filter(|v| !v.is_empty())
}

/// Host-config discovery for an agent runtime. Returns successful source
/// groups, the configured default model, and loopback proxy settings.
struct HostDiscovery {
    groups: Vec<SourceGroup>,
    default_model: Option<String>,
    proxy: Option<(String, Option<String>, &'static str)>,
}

fn claude_host() -> HostDiscovery {
    let mut out = HostDiscovery {
        groups: Vec::new(),
        default_model: None,
        proxy: None,
    };
    let cfg = claude_config_dir()
        .and_then(|dir| read_bounded(&dir.join("settings.json")))
        .map(|bytes| parse_claude_settings(&bytes));
    let (base, token) = match cfg {
        Some(cfg) => {
            out.default_model = cfg.default_model.clone();
            out.groups.push(SourceGroup {
                name: "claude_settings".into(),
                kind: SOURCE_HOST_CONFIG,
                models: cfg.models,
            });
            (cfg.base_url, cfg.token)
        }
        None => (None, None),
    };
    let base = base.or_else(|| env_nonempty("ANTHROPIC_BASE_URL"));
    let token = token
        .or_else(|| env_nonempty("ANTHROPIC_AUTH_TOKEN"))
        .or_else(|| env_nonempty("ANTHROPIC_API_KEY"));
    if let Some(base) = base.filter(|b| is_loopback_url(b)) {
        out.proxy = Some((base, token, "anthropic_proxy"));
    }
    out
}

fn codex_host() -> HostDiscovery {
    let mut out = HostDiscovery {
        groups: Vec::new(),
        default_model: None,
        proxy: None,
    };
    let Some(home) = codex_home() else {
        return out;
    };
    let mut config_models = Vec::new();
    let mut base = None;
    if let Some(text) =
        read_bounded(&home.join("config.toml")).and_then(|bytes| String::from_utf8(bytes).ok())
    {
        let cfg = parse_codex_config(&text);
        if let Some(model) = cfg.model.clone() {
            config_models.push(Candidate::plain(model));
        }
        out.default_model = cfg.model;
        base = cfg.base_url;
        let catalog = cfg.model_catalog_json.and_then(|raw| {
            let trimmed = raw.trim();
            if trimmed.starts_with('{') || trimmed.starts_with('[') {
                return Some(parse_codex_models_json(trimmed.as_bytes()));
            }
            let path = PathBuf::from(trimmed);
            let path = if path.is_absolute() {
                path
            } else {
                home.join(path)
            };
            read_bounded(&path).map(|bytes| parse_codex_models_json(&bytes))
        });
        out.groups.push(SourceGroup {
            name: "codex_config".into(),
            kind: SOURCE_HOST_CONFIG,
            models: config_models,
        });
        if let Some(models) = catalog {
            out.groups.push(SourceGroup {
                name: "codex_model_catalog".into(),
                kind: SOURCE_HOST_CONFIG,
                models,
            });
        }
    }
    if let Some(bytes) = read_bounded(&home.join("models_cache.json")) {
        out.groups.push(SourceGroup {
            name: "codex_models_cache".into(),
            kind: SOURCE_HOST_CONFIG,
            models: parse_codex_models_json(&bytes),
        });
    }
    let base = base.or_else(|| env_nonempty("OPENAI_BASE_URL"));
    if let Some(base) = base.filter(|b| is_loopback_url(b)) {
        out.proxy = Some((base, env_nonempty("OPENAI_API_KEY"), "openai_proxy"));
    }
    out
}

fn host_discovery(runtime: &str) -> HostDiscovery {
    match runtime {
        "claude-code" => claude_host(),
        "codex" => codex_host(),
        _ => HostDiscovery {
            groups: Vec::new(),
            default_model: None,
            proxy: None,
        },
    }
}

type ProxyCache = Mutex<HashMap<String, (Instant, Vec<Candidate>)>>;

fn proxy_cache() -> &'static ProxyCache {
    static CACHE: OnceLock<ProxyCache> = OnceLock::new();
    CACHE.get_or_init(Default::default)
}

async fn fetch_proxy_models(
    base: &str,
    token: Option<&str>,
    refresh: bool,
) -> Option<Vec<Candidate>> {
    if !refresh {
        if let Some((at, models)) = proxy_cache().lock().ok()?.get(base) {
            if at.elapsed() < CACHE_TTL {
                return Some(models.clone());
            }
        }
    }
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(PROXY_REQUEST_TIMEOUT)
        .build()
        .ok()?;
    let attempt = async {
        for url in proxy_model_urls(base) {
            if !is_loopback_url(&url) {
                continue;
            }
            let mut request = client
                .get(&url)
                .header("anthropic-version", "2023-06-01")
                .header("accept", "application/json");
            if let Some(token) = token {
                request = request.bearer_auth(token).header("x-api-key", token);
            }
            let Ok(response) = request.send().await else {
                continue;
            };
            if !response.status().is_success() {
                continue;
            }
            let Ok(bytes) = response.bytes().await else {
                continue;
            };
            if bytes.len() > MAX_PROXY_BYTES {
                continue;
            }
            let models = parse_proxy_models(&bytes);
            if !models.is_empty() {
                return Some(models);
            }
        }
        None
    };
    let models = tokio::time::timeout(PROXY_BUDGET, attempt).await.ok()??;
    if let Ok(mut cache) = proxy_cache().lock() {
        cache.insert(base.to_owned(), (Instant::now(), models.clone()));
    }
    Some(models)
}

// ---------------------------------------------------------------------------
// Accepted extra models (run validation bridge)
// ---------------------------------------------------------------------------

type Accepted = Mutex<HashMap<String, HashSet<String>>>;

fn accepted() -> &'static Accepted {
    static ACCEPTED: OnceLock<Accepted> = OnceLock::new();
    ACCEPTED.get_or_init(Default::default)
}

/// Stable runtime key for an entrypoint: its `runtime_id`, otherwise its
/// command line, otherwise the agent id.
pub(crate) fn runtime_key(entry: &Entrypoint, agent_id: Option<&str>) -> Option<String> {
    entry
        .extra
        .get("runtime_id")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .or_else(|| {
            entry
                .command
                .as_ref()
                .filter(|c| !c.is_empty())
                .map(|c| c.join(" "))
        })
        .or_else(|| agent_id.map(str::to_owned))
}

pub(crate) fn remember_accepted(key: &str, models: impl IntoIterator<Item = String>) {
    if let Ok(mut map) = accepted().lock() {
        let set = map.entry(key.to_owned()).or_default();
        set.clear();
        set.extend(models.into_iter().filter(|m| valid_model_id(m)));
    }
}

/// Whether a model surfaced by host configuration or a loopback proxy for this
/// entrypoint's runtime should be accepted by run validation.
pub(crate) fn accepts(entry: &Entrypoint, model: &str) -> bool {
    if !valid_model_id(model) {
        return false;
    }
    let Some(key) = runtime_key(entry, None) else {
        return false;
    };
    if accepted()
        .lock()
        .ok()
        .is_some_and(|map| map.get(&key).is_some_and(|set| set.contains(model)))
    {
        return true;
    }
    // Host config is cheap to read synchronously, so runs work even before a
    // frontend has requested the catalog.
    host_discovery(&key)
        .groups
        .iter()
        .flat_map(|g| g.models.iter())
        .any(|c| c.value.trim() == model)
}

// ---------------------------------------------------------------------------
// Catalog assembly
// ---------------------------------------------------------------------------

type CatalogCache = Mutex<HashMap<String, (Instant, AgentCatalog)>>;

fn catalog_cache() -> &'static CatalogCache {
    static CACHE: OnceLock<CatalogCache> = OnceLock::new();
    CACHE.get_or_init(Default::default)
}

fn run_options_group(advertised: &Value) -> SourceGroup {
    let labels = advertised
        .get("model_labels")
        .cloned()
        .unwrap_or(Value::Null);
    let models = advertised
        .get("models")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(|id| {
            Candidate::labeled(
                id,
                labels.get(id).and_then(Value::as_str).map(str::to_owned),
            )
        })
        .collect();
    SourceGroup {
        name: SOURCE_RUN_OPTIONS.into(),
        kind: SOURCE_RUN_OPTIONS,
        models,
    }
}

fn agent_entrypoint(agent: &AgentManifest) -> Option<&Entrypoint> {
    agent
        .entrypoints
        .get("acp")
        .or_else(|| agent.entrypoints.get("model"))
}

fn fallback_provider(runtime: &str, agent: &AgentManifest) -> String {
    match runtime {
        "claude-code" => "anthropic".into(),
        "codex" => "openai".into(),
        _ => agent
            .provider
            .clone()
            .filter(|p| !p.trim().is_empty())
            .unwrap_or_else(|| "local".into()),
    }
}

pub(crate) async fn build(
    state: &AppState,
    team: &cuemesh_manifest::TeamManifest,
    agent: &AgentManifest,
    refresh: bool,
) -> AgentCatalog {
    if !refresh {
        if let Some((at, cached)) = catalog_cache()
            .lock()
            .ok()
            .and_then(|c| c.get(&agent.id).cloned())
        {
            if at.elapsed() < CACHE_TTL {
                return cached;
            }
        }
    }
    let entry = agent_entrypoint(agent);
    let key = entry.and_then(|e| runtime_key(e, Some(&agent.id)));
    let runtime = entry
        .and_then(|e| e.extra.get("runtime_id").and_then(Value::as_str))
        .unwrap_or(agent.id.as_str())
        .to_owned();

    let advertised = run_options::catalog_in_team(team, agent);
    let mut groups = Vec::new();
    let ro = run_options_group(&advertised);
    let mut sources: Vec<String> = Vec::new();
    if !ro.models.is_empty() {
        sources.push(SOURCE_RUN_OPTIONS.into());
    }
    groups.push(ro);

    let mut default_model = None;
    if agent.agent_type == AgentType::ModelApi {
        default_model = team
            .resolve_model_api(agent)
            .ok()
            .and_then(|r| r.model)
            .or_else(|| agent.model.clone());
    }

    let host = host_discovery(&runtime);
    default_model = default_model.or(host.default_model.clone());
    let mut extra_accepted: Vec<String> = Vec::new();
    for group in host.groups {
        if !sources.contains(&group.name) {
            sources.push(group.name.clone());
        }
        extra_accepted.extend(group.models.iter().map(|c| c.value.trim().to_owned()));
        groups.push(group);
    }
    if let Some((base, token, name)) = host.proxy {
        if let Some(models) = fetch_proxy_models(&base, token.as_deref(), refresh).await {
            sources.push(name.into());
            extra_accepted.extend(models.iter().map(|c| c.value.trim().to_owned()));
            groups.push(SourceGroup {
                name: name.into(),
                kind: SOURCE_PROXY,
                models,
            });
        }
    }

    if let Some(services) = state.local_services.as_ref() {
        let snapshot = services.cached();
        if let Some(server) = snapshot.llm_vlm.iter().find(|s| s.id == agent.id) {
            let vision: HashSet<&str> = server.vision_models.iter().map(String::as_str).collect();
            let models = server
                .models
                .iter()
                .map(|m| Candidate {
                    value: m.clone(),
                    label: server.model_labels.get(m).cloned(),
                    provider: Some(server.provider.clone()),
                    vision: Some(vision.contains(m.as_str())),
                })
                .collect::<Vec<_>>();
            if !models.is_empty() {
                sources.push("local_service".into());
                groups.push(SourceGroup {
                    name: "local_service".into(),
                    kind: SOURCE_LOCAL_SERVICE,
                    models,
                });
            }
        }
    }

    let mut models = merge(
        &groups,
        default_model.as_deref(),
        &fallback_provider(&runtime, agent),
    );
    if default_model
        .as_deref()
        .is_some_and(|d| !models.iter().any(|m| m.value == d))
    {
        default_model = None;
    }
    if let Some(key) = key.as_deref() {
        remember_accepted(key, extra_accepted);
    }
    let efforts = advertised
        .get("efforts")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(|value| CatalogEffort {
            value: value.to_owned(),
            label: effort_label(value),
        })
        .collect();
    let mut tiers: Vec<String> = advertised
        .get("tiers")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(str::to_owned)
        .collect();
    if tiers.is_empty() && !models.is_empty() {
        tiers.push("standard".into());
    }
    models.truncate(MAX_MODELS);
    let catalog = AgentCatalog {
        agent: agent.id.clone(),
        default_model,
        models,
        efforts,
        tiers,
        sources,
        generated_at: chrono::Utc::now().to_rfc3339(),
    };
    if let Ok(mut cache) = catalog_cache().lock() {
        cache.insert(agent.id.clone(), (Instant::now(), catalog.clone()));
    }
    catalog
}

#[derive(Debug, Default, Deserialize)]
pub(crate) struct CatalogQuery {
    #[serde(default)]
    agent: Option<String>,
    #[serde(default)]
    refresh: Option<bool>,
}

fn catalog_eligible(agent: &AgentManifest) -> bool {
    agent.entrypoints.contains_key("acp") || agent.agent_type == AgentType::ModelApi
}

pub(crate) async fn get(
    State(state): State<AppState>,
    Query(query): Query<CatalogQuery>,
) -> Result<Json<Value>, ServerError> {
    let refresh = query.refresh.unwrap_or(false);
    if let Some(id) = query
        .agent
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let directory = custom_agents::for_agent(&state, id).await?;
        let agent = directory.agent(id)?;
        let catalog = build(&state, directory.team(), agent, refresh).await;
        return Ok(Json(serde_json::to_value(catalog)?));
    }
    let directory = custom_agents::directory(&state).await?;
    let team = directory.team();
    let mut agents = Vec::new();
    for agent in team.agents.iter().filter(|a| catalog_eligible(a)) {
        let catalog = build(&state, team, agent, refresh).await;
        if !catalog.models.is_empty() {
            agents.push(catalog);
        }
    }
    Ok(Json(json!({
        "agents": agents,
        "generated_at": chrono::Utc::now().to_rfc3339(),
    })))
}

#[cfg(test)]
mod tests {
    use super::*;

    const CLAUDE_SETTINGS: &str = r#"{
        "model": "sonnet",
        "modelPicker": {"options": [
            {"model": "workbuddy/claude-sonnet-5-5[1m]", "label": "Claude Sonnet 5.5 · Proxy"},
            {"model": "hy-eval/hy4-flash", "label": "Hy4 flash"}
        ]},
        "availableModels": ["claude-opus-5-5", {"value": "deepseek/deepseek-v4-pro", "label": "DeepSeek V4 Pro"}],
        "env": {
            "ANTHROPIC_MODEL": "claude-sonnet-5-5",
            "ANTHROPIC_DEFAULT_HAIKU_MODEL": "hy-eval/hy4-flash",
            "ANTHROPIC_BASE_URL": "http://127.0.0.1:3425",
            "ANTHROPIC_AUTH_TOKEN": "tok"
        }
    }"#;

    #[test]
    fn parses_claude_settings_models_default_and_proxy() {
        let cfg = parse_claude_settings(CLAUDE_SETTINGS.as_bytes());
        let ids: Vec<_> = cfg.models.iter().map(|c| c.value.as_str()).collect();
        assert_eq!(
            ids,
            [
                "workbuddy/claude-sonnet-5-5[1m]",
                "hy-eval/hy4-flash",
                "claude-opus-5-5",
                "deepseek/deepseek-v4-pro",
                "sonnet",
                "claude-sonnet-5-5",
                "hy-eval/hy4-flash",
            ]
        );
        assert_eq!(cfg.default_model.as_deref(), Some("sonnet"));
        assert_eq!(cfg.base_url.as_deref(), Some("http://127.0.0.1:3425"));
        assert_eq!(cfg.token.as_deref(), Some("tok"));
        assert_eq!(cfg.models[3].label.as_deref(), Some("DeepSeek V4 Pro"));
        // Garbage input never panics.
        assert_eq!(
            parse_claude_settings(b"not json"),
            ClaudeHostConfig::default()
        );
    }

    #[test]
    fn parses_codex_config_and_models_cache() {
        let toml = r#"
model_reasoning_effort = "high"
model = "gpt-6.3-astra"
# comment
openai_base_url = "http://127.0.0.1:3425/backend-api/codex"
model_catalog_json = "catalog.json"
[desktop]
git-commit-instructions = """
model = "not-this"
"""
model = "nor-this"
"#;
        let cfg = parse_codex_config(toml);
        assert_eq!(cfg.model.as_deref(), Some("gpt-6.3-astra"));
        assert_eq!(cfg.model_catalog_json.as_deref(), Some("catalog.json"));
        assert_eq!(
            cfg.base_url.as_deref(),
            Some("http://127.0.0.1:3425/backend-api/codex")
        );

        let providers = r#"
model_provider = "local"
[model_providers.local]
base_url = 'http://localhost:4000/v1'
"#;
        assert_eq!(
            parse_codex_config(providers).base_url.as_deref(),
            Some("http://localhost:4000/v1")
        );

        let cache = r#"{"models":[
            {"slug":"gpt-6.2-sol","display_name":"GPT-6.2-Sol","visibility":"list","input_modalities":["text","image"]},
            {"slug":"secret-model","visibility":"hide"},
            {"slug":"text-only","display_name":"Text","input_modalities":["text"]}
        ]}"#;
        let models = parse_codex_models_json(cache.as_bytes());
        assert_eq!(models.len(), 2);
        assert_eq!(models[0].value, "gpt-6.2-sol");
        assert_eq!(models[0].label.as_deref(), Some("GPT-6.2-Sol"));
        assert_eq!(models[0].vision, Some(true));
        assert_eq!(models[1].vision, Some(false));
    }

    #[test]
    fn parses_proxy_models_with_modalities() {
        let body = r#"{"data":[
            {"id":"auto/gpt-6-astra","display_name":"GPT-6-Astra","modalities":{"input":["text","image"]}},
            {"id":"hy-eval/hy4","name":"Hy4"}
        ]}"#;
        let models = parse_proxy_models(body.as_bytes());
        assert_eq!(models.len(), 2);
        assert_eq!(models[0].vision, Some(true));
        assert_eq!(models[1].vision, None);
        assert_eq!(models[1].label.as_deref(), Some("Hy4"));
    }

    #[test]
    fn merge_dedupes_in_priority_order() {
        let groups = vec![
            SourceGroup {
                name: "run_options".into(),
                kind: SOURCE_RUN_OPTIONS,
                models: vec![
                    Candidate::labeled("sonnet", Some("Sonnet".into())),
                    Candidate::plain("hy-eval/hy4"),
                ],
            },
            SourceGroup {
                name: "claude_settings".into(),
                kind: SOURCE_HOST_CONFIG,
                models: vec![
                    Candidate::labeled("sonnet", Some("Other label".into())),
                    Candidate::labeled("claude-sonnet-5-5", Some("Claude Sonnet 5.5".into())),
                    Candidate::plain("--bad"),
                ],
            },
            SourceGroup {
                name: "anthropic_proxy".into(),
                kind: SOURCE_PROXY,
                models: vec![
                    Candidate {
                        value: "hy-eval/hy4".into(),
                        vision: Some(true),
                        ..Candidate::default()
                    },
                    Candidate::plain("qwen2.5-vl-7b"),
                ],
            },
        ];
        let merged = merge(&groups, Some("claude-sonnet-5-5"), "anthropic");
        let ids: Vec<_> = merged.iter().map(|m| m.value.as_str()).collect();
        assert_eq!(
            ids,
            [
                "sonnet",
                "hy-eval/hy4",
                "claude-sonnet-5-5",
                "qwen2.5-vl-7b"
            ]
        );
        assert_eq!(merged[0].label, "Sonnet");
        assert_eq!(merged[0].source, SOURCE_RUN_OPTIONS);
        // Explicit vision from a later source upgrades the flag, but the first
        // source keeps ownership of the entry.
        assert!(merged[1].vision);
        assert_eq!(merged[1].source, SOURCE_RUN_OPTIONS);
        assert_eq!(merged[2].source, SOURCE_HOST_CONFIG);
        assert!(merged[2].default);
        assert!(!merged[0].default);
        assert_eq!(merged[2].provider, "anthropic");
        assert_eq!(merged[3].source, SOURCE_PROXY);
        assert_eq!(merged[3].provider, "qwen");
        assert!(merged[3].vision);
    }

    #[test]
    fn vision_heuristic() {
        for id in [
            "claude-sonnet-5-5",
            "workbuddy/claude-opus-5-5[1m]",
            "sonnet",
            "gpt-4o",
            "gpt-5.5",
            "auto/gpt-6-astra",
            "gemini-3-pro",
            "qwen2.5-vl-7b",
            "qwen3-vl:8b",
            "llava:13b",
            "o4-mini",
        ] {
            assert!(looks_like_vision(id, None), "{id} should be vision");
        }
        for id in [
            "deepseek/deepseek-v4-pro",
            "hy-eval/hy4",
            "nomic-embed-text",
            "gpt-4o-mini-tts",
            "llama3.1:8b",
        ] {
            assert!(!looks_like_vision(id, None), "{id} should not be vision");
        }
    }

    #[test]
    fn loopback_detection_and_proxy_urls() {
        assert!(is_loopback_url("http://127.0.0.1:3425"));
        assert!(is_loopback_url("http://localhost:8080/v1"));
        assert!(!is_loopback_url("https://api.example.com"));
        assert!(!is_loopback_url("file:///etc/passwd"));
        assert_eq!(
            proxy_model_urls("http://127.0.0.1:3425"),
            ["http://127.0.0.1:3425/v1/models"]
        );
        assert_eq!(
            proxy_model_urls("http://localhost:4000/v1/"),
            ["http://localhost:4000/v1/models"]
        );
        assert_eq!(
            proxy_model_urls("http://127.0.0.1:3425/backend-api/codex"),
            [
                "http://127.0.0.1:3425/backend-api/codex/v1/models",
                "http://127.0.0.1:3425/v1/models"
            ]
        );
    }

    #[tokio::test]
    async fn catalog_route_serves_single_and_all_agents() {
        use axum::body::Body;
        use axum::http::{Request, StatusCode};
        use tower::ServiceExt;

        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("team.cuemesh.yaml"),
            r#"
apiVersion: cuemesh.dev/v1
kind: Team
metadata: { name: local }
agents:
  - id: catalog-agent
    type: generic
    entrypoints:
      acp:
        command: [catalog-route-agent-that-does-not-exist-41c2]
        models: [qwen2.5-vl-7b, plain-text-model]
    capabilities:
      sessions: supported
      acp: supported
"#,
        )
        .unwrap();
        let directory =
            cuemesh_core::Directory::new(cuemesh_manifest::ManifestSet::load(dir.path()).unwrap());
        let store = std::sync::Arc::new(cuemesh_persist::SqliteStore::open_memory().unwrap());
        cuemesh_persist::Store::migrate(store.as_ref())
            .await
            .unwrap();
        let app = crate::router(
            AppState::new(directory, store, "local", "127.0.0.1:7474", None).unwrap(),
        );
        async fn get_json(app: &axum::Router, uri: &str) -> (StatusCode, Value) {
            let response = app
                .clone()
                .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
                .await
                .unwrap();
            let status = response.status();
            let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap();
            (
                status,
                serde_json::from_slice(&bytes).unwrap_or(Value::Null),
            )
        }

        let (status, one) = get_json(
            &app,
            "/api/v1/models/catalog?agent=catalog-agent&refresh=true",
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(one["agent"], "catalog-agent");
        assert_eq!(one["default_model"], Value::Null);
        assert_eq!(one["sources"], json!(["run_options"]));
        assert_eq!(one["tiers"], json!(["standard"]));
        assert_eq!(one["models"][0]["value"], "qwen2.5-vl-7b");
        assert_eq!(one["models"][0]["source"], "run_options");
        assert_eq!(one["models"][0]["vision"], true);
        assert_eq!(one["models"][1]["vision"], false);
        assert!(one["generated_at"].as_str().is_some());

        let (status, all) = get_json(&app, "/api/v1/models/catalog").await;
        assert_eq!(status, StatusCode::OK);
        assert!(all["agents"]
            .as_array()
            .unwrap()
            .iter()
            .any(|a| a["agent"] == "catalog-agent"));

        let (status, _) = get_json(&app, "/api/v1/models/catalog?agent=no-such-agent").await;
        assert!(status.is_client_error());
    }

    #[test]
    fn accepted_models_extend_validation() {
        let mut entry = Entrypoint {
            command: Some(vec!["catalog-test-agent-7d1f".into()]),
            ..Entrypoint::default()
        };
        entry
            .extra
            .insert("runtime_id".into(), json!("catalog-test-runtime-7d1f"));
        assert!(!accepts(&entry, "proxy/model-a"));
        remember_accepted(
            "catalog-test-runtime-7d1f",
            ["proxy/model-a".to_owned(), "--bad".to_owned()],
        );
        assert!(accepts(&entry, "proxy/model-a"));
        assert!(!accepts(&entry, "--bad"));
        assert!(!accepts(&entry, "proxy/model-b"));

        let options = run_options::RunOptions {
            model: Some("proxy/model-a".into()),
            ..run_options::RunOptions::default()
        };
        assert!(options.encode_with_skills(&entry, &[]).is_ok());
        let unknown = run_options::RunOptions {
            model: Some("proxy/model-b".into()),
            ..run_options::RunOptions::default()
        };
        assert!(unknown.encode_with_skills(&entry, &[]).is_err());
    }
}
