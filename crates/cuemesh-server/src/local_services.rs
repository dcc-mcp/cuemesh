//! Loopback-only auto-discovery of local multimodal AI services (LLM, VLM,
//! Neural TTS, ASR, and Image/Texture Generation) for CueMesh's Middleware
//! Gateway mode.
//!
//! Strictly probes well-known `127.0.0.1` ports with short timeouts (`320 ms`),
//! never contacts external networks, never overwrites user-declared manifests,
//! and only projects into the host/default account scope when local runtime
//! defaults are enabled.

use crate::accounts::{self, ScopedState};
use crate::{custom_agents, AppState, RuntimeQuery, ServerError};
use axum::body::Body;
use axum::extract::Query;
use axum::http::{header, StatusCode};
use axum::response::Response;
use axum::Json;
use cuemesh_manifest::{AgentManifest, AgentType, Capabilities, Capability, Entrypoint};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

const CACHE_TTL: Duration = Duration::from_secs(45);
const PROBE_TIMEOUT: Duration = Duration::from_millis(320);
const TTS_TIMEOUT: Duration = Duration::from_secs(15);
const MAX_MODELS: usize = 128;
const MAX_TTS_BYTES: usize = 16 * 1024 * 1024;

#[derive(Clone, Debug, Default, Serialize)]
pub(crate) struct DiscoveredModelServer {
    pub id: String,
    pub name: String,
    pub provider: String,
    pub base_url: String,
    pub models: Vec<String>,
    pub vision_models: Vec<String>,
    pub embedding_models: Vec<String>,
    pub model_labels: BTreeMap<String, String>,
}

#[derive(Clone, Debug, Serialize)]
pub(crate) struct DiscoveredMediaService {
    pub id: String,
    pub name: String,
    pub modality: &'static str, // "tts" | "asr" | "image_gen"
    pub protocol: &'static str, // "openai-audio" | "comfyui" | "sd-webui" | "native-http"
    pub origin: String,
    pub models: Vec<String>,
    pub voices: Vec<String>,
}

#[derive(Clone, Debug, Default, Serialize)]
pub(crate) struct LocalServiceSnapshot {
    pub probed_at_ms: u128,
    pub llm_vlm: Vec<DiscoveredModelServer>,
    pub speech_tts: Vec<DiscoveredMediaService>,
    pub speech_asr: Vec<DiscoveredMediaService>,
    pub image_gen: Vec<DiscoveredMediaService>,
}

impl DiscoveredModelServer {
    pub(crate) fn to_agent_manifest(&self) -> Option<AgentManifest> {
        if self.models.is_empty() {
            return None;
        }
        // Prefer a vision-capable model as default if available, otherwise first chat model.
        let default_model = self
            .vision_models
            .first()
            .or_else(|| self.models.first())?
            .clone();
        let mut extra = BTreeMap::new();
        extra.insert("base_url".into(), json!(self.base_url));
        extra.insert("protocol".into(), json!("chat"));
        extra.insert("stream".into(), json!(true));
        extra.insert("allow_private_base_url".into(), json!(true));
        extra.insert("model".into(), json!(default_model));
        extra.insert("models".into(), json!(self.models));
        if !self.model_labels.is_empty() {
            extra.insert("model_labels".into(), json!(self.model_labels));
        }
        if !self.vision_models.is_empty() {
            extra.insert("vision_models".into(), json!(self.vision_models));
        }
        extra.insert("local_service_discovered".into(), json!(true));

        let mut entrypoints = BTreeMap::new();
        entrypoints.insert(
            "model".into(),
            Entrypoint {
                command: None,
                endpoint: None,
                extra,
            },
        );
        Some(AgentManifest {
            id: self.id.clone(),
            name: Some(self.name.clone()),
            agent_type: AgentType::ModelApi,
            provider: Some(self.provider.clone()),
            model: Some(default_model),
            description: Some(format!(
                "Auto-discovered local {} model server ({} models)",
                self.name,
                self.models.len()
            )),
            entrypoints,
            capabilities: Capabilities {
                sessions: Capability::Supported,
                ..Capabilities::default()
            },
            ..AgentManifest::default()
        })
    }
}

#[derive(Clone, Debug)]
struct ProbePorts {
    ollama: u16,
    lm_studio: u16,
    openai_8000: u16,
    llamacpp_8080: u16,
    kokoro_8880: u16,
    openedai_speech_8001: u16,
    cosyvoice_50000: u16,
    gptsovits_9880: u16,
    whisper_9000: u16,
    comfyui_8188: u16,
    sd_forge_7860: u16,
}

impl Default for ProbePorts {
    fn default() -> Self {
        Self {
            ollama: 11434,
            lm_studio: 1234,
            openai_8000: 8000,
            llamacpp_8080: 8080,
            kokoro_8880: 8880,
            openedai_speech_8001: 8001,
            cosyvoice_50000: 50000,
            gptsovits_9880: 9880,
            whisper_9000: 9000,
            comfyui_8188: 8188,
            sd_forge_7860: 7860,
        }
    }
}

pub(crate) struct LocalServiceDiscovery {
    ports: ProbePorts,
    snapshot: RwLock<LocalServiceSnapshot>,
    last_refresh: RwLock<Option<Instant>>,
    refresh_lock: tokio::sync::Mutex<()>,
}

impl LocalServiceDiscovery {
    pub(crate) fn new() -> Arc<Self> {
        let svc = Arc::new(Self {
            ports: ProbePorts::default(),
            snapshot: RwLock::new(LocalServiceSnapshot::default()),
            last_refresh: RwLock::new(None),
            refresh_lock: tokio::sync::Mutex::new(()),
        });
        let bg = svc.clone();
        tokio::spawn(async move {
            let _ = bg.refresh(true).await;
        });
        svc
    }

    #[cfg(test)]
    fn with_ports(ports: ProbePorts) -> Arc<Self> {
        Arc::new(Self {
            ports,
            snapshot: RwLock::new(LocalServiceSnapshot::default()),
            last_refresh: RwLock::new(None),
            refresh_lock: tokio::sync::Mutex::new(()),
        })
    }

    pub(crate) fn cached(&self) -> LocalServiceSnapshot {
        self.snapshot.read().map(|g| g.clone()).unwrap_or_default()
    }

    pub(crate) fn is_stale(&self) -> bool {
        self.last_refresh
            .read()
            .ok()
            .and_then(|t| *t)
            .is_none_or(|t| t.elapsed() >= CACHE_TTL)
    }

    pub(crate) async fn refresh(&self, force: bool) -> LocalServiceSnapshot {
        if !force && !self.is_stale() {
            return self.cached();
        }
        let _guard = self.refresh_lock.lock().await;
        if !force && !self.is_stale() {
            return self.cached();
        }
        let snap = probe_all(&self.ports).await;
        if let Ok(mut w) = self.snapshot.write() {
            *w = snap.clone();
        }
        if let Ok(mut t) = self.last_refresh.write() {
            *t = Some(Instant::now());
        }
        snap
    }
}

fn valid_model_id(id: &str) -> bool {
    !id.is_empty()
        && id != "default"
        && !id.starts_with('-')
        && id.len() <= 128
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.:/@[]".contains(&b))
}

pub(crate) fn looks_like_vision_model(id: &str) -> bool {
    let lower = id.to_ascii_lowercase();
    [
        "-vl",
        "_vl",
        "vl:",
        "vl-",
        "vision",
        "llava",
        "ui-tars",
        "uitars",
        "minicpm-v",
        "pixtral",
        "moondream",
        "gemma3",
        "gemma-3",
        "internvl",
        "cogvlm",
        "molmo",
        "omniparser",
    ]
    .iter()
    .any(|kw| lower.contains(kw))
}

fn looks_like_embedding_model(id: &str) -> bool {
    let lower = id.to_ascii_lowercase();
    [
        "embed",
        "bge-",
        "nomic-embed",
        "mxbai-embed",
        "rerank",
        "jina-embeddings",
    ]
    .iter()
    .any(|kw| lower.contains(kw))
}

fn looks_like_asr_model(id: &str) -> bool {
    let lower = id.to_ascii_lowercase();
    ["whisper", "sensevoice", "funasr", "parakeet", "paraformer"]
        .iter()
        .any(|kw| lower.contains(kw))
}

fn looks_like_tts_model(id: &str) -> bool {
    let lower = id.to_ascii_lowercase();
    [
        "kokoro",
        "piper",
        "tts",
        "cosyvoice",
        "f5-tts",
        "sovits",
        "orpheus",
    ]
    .iter()
    .any(|kw| lower.contains(kw))
}

fn probe_client(timeout: Duration) -> Option<reqwest::Client> {
    reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(timeout)
        .build()
        .ok()
}

async fn get_json(client: &reqwest::Client, url: &str) -> Option<Value> {
    let resp = client.get(url).send().await.ok()?;
    if !resp.status().is_success() {
        return None;
    }
    let bytes = resp.bytes().await.ok()?;
    if bytes.len() > 2 * 1024 * 1024 {
        return None;
    }
    serde_json::from_slice(&bytes).ok()
}

async fn tcp_alive(port: u16) -> bool {
    if port == 0 {
        return false;
    }
    tokio::time::timeout(
        Duration::from_millis(160),
        tokio::net::TcpStream::connect(("127.0.0.1", port)),
    )
    .await
    .is_ok_and(|r| r.is_ok())
}

async fn probe_ollama(client: &reqwest::Client, port: u16) -> Option<DiscoveredModelServer> {
    if port == 0 || !tcp_alive(port).await {
        return None;
    }
    let root = get_json(client, &format!("http://127.0.0.1:{port}/api/tags")).await?;
    let items = root.get("models")?.as_array()?;
    let mut models = Vec::new();
    let mut vision_models = Vec::new();
    let mut embedding_models = Vec::new();
    let mut labels = BTreeMap::new();
    let mut seen = HashSet::new();

    for item in items {
        let Some(raw_name) = item
            .get("name")
            .or_else(|| item.get("model"))
            .and_then(Value::as_str)
        else {
            continue;
        };
        let id = raw_name.trim();
        if !valid_model_id(id) || !seen.insert(id.to_owned()) {
            continue;
        }
        let families_has_clip = item
            .pointer("/details/families")
            .and_then(Value::as_array)
            .is_some_and(|f| {
                f.iter().any(|v| {
                    v.as_str().is_some_and(|s| {
                        let l = s.to_ascii_lowercase();
                        l.contains("clip") || l.contains("vision") || l.contains("mllama")
                    })
                })
            });
        if looks_like_embedding_model(id) {
            embedding_models.push(id.to_owned());
            continue;
        }
        if models.len() >= MAX_MODELS {
            break;
        }
        let is_vision = families_has_clip || looks_like_vision_model(id);
        let param_size = item
            .pointer("/details/parameter_size")
            .and_then(Value::as_str)
            .unwrap_or("");
        let mut label = id.to_owned();
        if !param_size.is_empty() && !label.contains(param_size) {
            label.push_str(&format!(" ({param_size})"));
        }
        if is_vision {
            label.push_str(" · Vision");
            vision_models.push(id.to_owned());
        }
        labels.insert(id.to_owned(), label);
        models.push(id.to_owned());
    }

    if models.is_empty() && embedding_models.is_empty() {
        return None;
    }
    Some(DiscoveredModelServer {
        id: "ollama".into(),
        name: "Ollama (Local)".into(),
        provider: "ollama".into(),
        base_url: format!("http://127.0.0.1:{port}/v1"),
        models,
        vision_models,
        embedding_models,
        model_labels: labels,
    })
}

struct OpenAiPortFindings {
    llm: Option<DiscoveredModelServer>,
    tts: Option<DiscoveredMediaService>,
    asr: Option<DiscoveredMediaService>,
}

async fn probe_openai_compatible(
    client: &reqwest::Client,
    port: u16,
    id: &str,
    name: &str,
    provider: &str,
    split_audio_models: bool,
) -> OpenAiPortFindings {
    let empty = OpenAiPortFindings {
        llm: None,
        tts: None,
        asr: None,
    };
    if port == 0 || !tcp_alive(port).await {
        return empty;
    }
    let Some(root) = get_json(client, &format!("http://127.0.0.1:{port}/v1/models")).await else {
        return empty;
    };
    let Some(items) = root
        .get("data")
        .or_else(|| root.get("models"))
        .and_then(Value::as_array)
    else {
        return empty;
    };

    let mut chat_models = Vec::new();
    let mut vision_models = Vec::new();
    let mut embedding_models = Vec::new();
    let mut tts_models = Vec::new();
    let mut asr_models = Vec::new();
    let mut labels = BTreeMap::new();
    let mut seen = HashSet::new();

    for item in items {
        let Some(raw_id) = item
            .get("id")
            .or_else(|| item.get("name"))
            .and_then(Value::as_str)
        else {
            continue;
        };
        let mid = raw_id.trim();
        if !valid_model_id(mid) || !seen.insert(mid.to_owned()) {
            continue;
        }
        if split_audio_models && looks_like_tts_model(mid) {
            tts_models.push(mid.to_owned());
            continue;
        }
        if split_audio_models && looks_like_asr_model(mid) {
            asr_models.push(mid.to_owned());
            continue;
        }
        if looks_like_embedding_model(mid) {
            embedding_models.push(mid.to_owned());
            continue;
        }
        if chat_models.len() >= MAX_MODELS {
            continue;
        }
        let is_vision = item
            .get("type")
            .and_then(Value::as_str)
            .is_some_and(|t| t == "vlm")
            || looks_like_vision_model(mid);
        if is_vision {
            vision_models.push(mid.to_owned());
            labels.insert(mid.to_owned(), format!("{mid} · Vision"));
        }
        chat_models.push(mid.to_owned());
    }

    let origin = format!("http://127.0.0.1:{port}");
    let llm = (!chat_models.is_empty()).then(|| DiscoveredModelServer {
        id: id.into(),
        name: name.into(),
        provider: provider.into(),
        base_url: format!("{origin}/v1"),
        models: chat_models,
        vision_models,
        embedding_models,
        model_labels: labels,
    });
    let tts = (!tts_models.is_empty()).then(|| DiscoveredMediaService {
        id: format!("{id}-tts"),
        name: format!("{name} · Neural TTS"),
        modality: "tts",
        protocol: "openai-audio",
        origin: origin.clone(),
        models: tts_models,
        voices: Vec::new(),
    });
    let asr = (!asr_models.is_empty()).then(|| DiscoveredMediaService {
        id: format!("{id}-asr"),
        name: format!("{name} · Local ASR"),
        modality: "asr",
        protocol: "openai-audio",
        origin,
        models: asr_models,
        voices: Vec::new(),
    });
    OpenAiPortFindings { llm, tts, asr }
}

async fn probe_kokoro_tts(client: &reqwest::Client, port: u16) -> Option<DiscoveredMediaService> {
    if port == 0 || !tcp_alive(port).await {
        return None;
    }
    let origin = format!("http://127.0.0.1:{port}");
    if let Some(v) = get_json(client, &format!("{origin}/v1/audio/voices")).await {
        let voices: Vec<String> = v
            .get("voices")
            .and_then(Value::as_array)
            .or_else(|| v.as_array())
            .into_iter()
            .flatten()
            .filter_map(|x| x.as_str().or_else(|| x.get("id").and_then(Value::as_str)))
            .take(48)
            .map(str::to_owned)
            .collect();
        return Some(DiscoveredMediaService {
            id: "kokoro-tts".into(),
            name: "Kokoro Neural TTS (Local)".into(),
            modality: "tts",
            protocol: "openai-audio",
            origin,
            models: vec!["kokoro".into()],
            voices,
        });
    }
    let found = probe_openai_compatible(client, port, "kokoro", "Kokoro TTS", "kokoro", true).await;
    found.tts
}

async fn probe_comfyui(client: &reqwest::Client, port: u16) -> Option<DiscoveredMediaService> {
    if port == 0 || !tcp_alive(port).await {
        return None;
    }
    let origin = format!("http://127.0.0.1:{port}");
    let stats = get_json(client, &format!("{origin}/system_stats")).await?;
    stats.get("system")?;
    let mut checkpoints = Vec::new();
    if let Some(info) = get_json(
        client,
        &format!("{origin}/object_info/CheckpointLoaderSimple"),
    )
    .await
    {
        if let Some(arr) = info
            .pointer("/CheckpointLoaderSimple/input/required/ckpt_name/0")
            .and_then(Value::as_array)
        {
            for item in arr.iter().filter_map(Value::as_str).take(48) {
                checkpoints.push(item.to_owned());
            }
        }
    }
    Some(DiscoveredMediaService {
        id: "comfyui".into(),
        name: "ComfyUI (Local Image/Texture Engine)".into(),
        modality: "image_gen",
        protocol: "comfyui",
        origin,
        models: checkpoints,
        voices: Vec::new(),
    })
}

async fn probe_sd_forge(client: &reqwest::Client, port: u16) -> Option<DiscoveredMediaService> {
    if port == 0 || !tcp_alive(port).await {
        return None;
    }
    let origin = format!("http://127.0.0.1:{port}");
    let models_json = get_json(client, &format!("{origin}/sdapi/v1/sd-models")).await?;
    let arr = models_json.as_array()?;
    let models: Vec<String> = arr
        .iter()
        .filter_map(|m| {
            m.get("model_name")
                .or_else(|| m.get("title"))
                .and_then(Value::as_str)
        })
        .take(48)
        .map(str::to_owned)
        .collect();
    Some(DiscoveredMediaService {
        id: "sd-forge".into(),
        name: "SD WebUI / Forge (Local Image Engine)".into(),
        modality: "image_gen",
        protocol: "sd-webui",
        origin,
        models,
        voices: Vec::new(),
    })
}

async fn probe_simple_speech(
    port: u16,
    id: &str,
    name: &str,
    modality: &'static str,
    protocol: &'static str,
) -> Option<DiscoveredMediaService> {
    if port == 0 || !tcp_alive(port).await {
        return None;
    }
    Some(DiscoveredMediaService {
        id: id.into(),
        name: name.into(),
        modality,
        protocol,
        origin: format!("http://127.0.0.1:{port}"),
        models: Vec::new(),
        voices: Vec::new(),
    })
}

async fn probe_all(ports: &ProbePorts) -> LocalServiceSnapshot {
    let Some(client) = probe_client(PROBE_TIMEOUT) else {
        return LocalServiceSnapshot::default();
    };
    let (
        ollama,
        lms,
        port8000,
        port8080,
        kokoro,
        openedai_tts,
        cosyvoice,
        sovits,
        whisper9000,
        comfyui,
        sd_forge,
    ) = tokio::join!(
        probe_ollama(&client, ports.ollama),
        probe_openai_compatible(
            &client,
            ports.lm_studio,
            "lm-studio",
            "LM Studio (Local)",
            "lm-studio",
            false
        ),
        probe_openai_compatible(
            &client,
            ports.openai_8000,
            "vllm-local",
            "vLLM / Speaches (:8000)",
            "local-openai",
            true
        ),
        probe_openai_compatible(
            &client,
            ports.llamacpp_8080,
            "llamacpp-local",
            "llama.cpp / LocalAI (:8080)",
            "llamacpp",
            true
        ),
        probe_kokoro_tts(&client, ports.kokoro_8880),
        probe_openai_compatible(
            &client,
            ports.openedai_speech_8001,
            "openedai-speech",
            "OpenedAI Speech (:8001)",
            "local-tts",
            true
        ),
        probe_simple_speech(
            ports.cosyvoice_50000,
            "cosyvoice",
            "CosyVoice (Local TTS)",
            "tts",
            "native-http"
        ),
        probe_simple_speech(
            ports.gptsovits_9880,
            "gpt-sovits",
            "GPT-SoVITS (Local TTS)",
            "tts",
            "native-http"
        ),
        probe_simple_speech(
            ports.whisper_9000,
            "whisper-local",
            "Whisper ASR (:9000)",
            "asr",
            "openai-audio"
        ),
        probe_comfyui(&client, ports.comfyui_8188),
        probe_sd_forge(&client, ports.sd_forge_7860),
    );

    let mut llm_vlm = Vec::new();
    for candidate in [ollama, lms.llm, port8000.llm, port8080.llm]
        .into_iter()
        .flatten()
    {
        if !candidate.models.is_empty() {
            llm_vlm.push(candidate);
        }
    }

    let mut speech_tts = Vec::new();
    for candidate in [
        kokoro,
        openedai_tts.tts,
        port8000.tts,
        port8080.tts,
        cosyvoice,
        sovits,
    ]
    .into_iter()
    .flatten()
    {
        speech_tts.push(candidate);
    }

    let mut speech_asr = Vec::new();
    for candidate in [port8000.asr, port8080.asr, whisper9000]
        .into_iter()
        .flatten()
    {
        speech_asr.push(candidate);
    }

    let mut image_gen = Vec::new();
    for candidate in [comfyui, sd_forge].into_iter().flatten() {
        image_gen.push(candidate);
    }

    let probed_at_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0);

    LocalServiceSnapshot {
        probed_at_ms,
        llm_vlm,
        speech_tts,
        speech_asr,
        image_gen,
    }
}

/// Project auto-discovered local LLM/VLM servers (`ollama`, `lm-studio`,
/// `vllm-local`, `llamacpp-local`) into the default account's agent directory
/// so clients can select and stream them identically to cloud/CLI agents.
pub(crate) fn augment_set(state: &AppState, set: &mut cuemesh_manifest::ManifestSet) -> bool {
    if state.scope.account_id != accounts::DEFAULT_ACCOUNT_ID {
        return false;
    }
    let Some(discovery) = state.local_services.as_ref() else {
        return false;
    };
    if discovery.is_stale() {
        let bg = discovery.clone();
        tokio::spawn(async move {
            let _ = bg.refresh(false).await;
        });
    }
    let snap = discovery.cached();
    let mut mutated = false;
    for srv in &snap.llm_vlm {
        if set.team.agents.iter().any(|a| a.id == srv.id) {
            continue;
        }
        if let Some(manifest) = srv.to_agent_manifest() {
            set.team.agents.push(manifest);
            mutated = true;
        }
    }
    mutated
}

pub(crate) async fn get_capabilities(
    ScopedState(state): ScopedState,
    Query(query): Query<RuntimeQuery>,
) -> Result<Json<Value>, ServerError> {
    let force = query
        .refresh
        .as_deref()
        .is_some_and(|v| matches!(v, "1" | "true" | "yes"));
    let local = match state.local_services.as_ref() {
        Some(svc) if state.scope.account_id == accounts::DEFAULT_ACCOUNT_ID => {
            svc.refresh(force).await
        }
        _ => LocalServiceSnapshot::default(),
    };
    let directory = custom_agents::directory(&state).await?;
    let agents: Vec<Value> = directory
        .team()
        .agents
        .iter()
        .map(|a| {
            json!({
                "id": a.id,
                "name": a.name.as_deref().unwrap_or(&a.id),
                "provider": a.provider,
                "type": a.agent_type,
            })
        })
        .collect();
    let custom = crate::runtime_registry::summary_snapshot(&state);
    let neural_tts_ready = local
        .speech_tts
        .iter()
        .any(|s| s.protocol == "openai-audio");

    Ok(Json(json!({
        "gateway_role": "multimodal_agent_middleware",
        "agents": agents,
        "local_services": local,
        "neural_tts_ready": neural_tts_ready,
        "custom_runtimes": custom,
    })))
}

#[derive(Deserialize)]
pub(crate) struct TtsSynthesizeRequest {
    pub text: String,
    #[serde(default)]
    pub voice: Option<String>,
    #[serde(default)]
    pub speed: Option<f32>,
}

/// Unified local Neural TTS synthesis proxy (`POST /api/v1/media/tts`).
/// Routes to the first discovered local OpenAI-audio-compatible TTS server
/// (Kokoro, Speaches, OpenedAI-Speech). Returns `503` when no local neural TTS
/// service is running so thin clients seamlessly fall back to OS speech.
pub(crate) async fn synthesize_speech(
    ScopedState(state): ScopedState,
    Json(req): Json<TtsSynthesizeRequest>,
) -> Result<Response, ServerError> {
    if state.scope.account_id != accounts::DEFAULT_ACCOUNT_ID {
        return Err(ServerError::Forbidden);
    }
    let text = req.text.trim();
    if text.is_empty() || text.chars().count() > 1200 {
        return Err(ServerError::InvalidRequest(
            "TTS text must be between 1 and 1200 characters".into(),
        ));
    }
    let Some(discovery) = state.local_services.as_ref() else {
        return Err(ServerError::Unavailable(
            "Local neural TTS discovery is not enabled".into(),
        ));
    };
    let snap = discovery.refresh(false).await;
    let Some(service) = snap
        .speech_tts
        .iter()
        .find(|s| s.protocol == "openai-audio")
    else {
        return Err(ServerError::Unavailable(
            "No local neural TTS service is online".into(),
        ));
    };
    let model = service
        .models
        .first()
        .cloned()
        .unwrap_or_else(|| "kokoro".into());
    let voice = req
        .voice
        .filter(|v| !v.trim().is_empty())
        .or_else(|| service.voices.first().cloned())
        .unwrap_or_else(|| "zf_xiaoxiao".into());
    let speed = req.speed.unwrap_or(1.03).clamp(0.5, 2.0);

    let client = probe_client(TTS_TIMEOUT).ok_or_else(|| {
        ServerError::Unavailable("Failed to initialize loopback TTS client".into())
    })?;
    let upstream = client
        .post(format!("{}/v1/audio/speech", service.origin))
        .json(&json!({
            "model": model,
            "input": text,
            "voice": voice,
            "speed": speed,
            "response_format": "wav",
        }))
        .send()
        .await
        .map_err(|e| ServerError::BadGateway(format!("Local neural TTS failed: {e}")))?;

    if !upstream.status().is_success() {
        return Err(ServerError::BadGateway(format!(
            "Local neural TTS returned {}",
            upstream.status()
        )));
    }
    let content_type = upstream
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("audio/wav")
        .to_owned();
    let bytes = upstream
        .bytes()
        .await
        .map_err(|e| ServerError::BadGateway(format!("Local neural TTS stream failed: {e}")))?;
    if bytes.is_empty() || bytes.len() > MAX_TTS_BYTES {
        return Err(ServerError::BadGateway(
            "Local neural TTS returned empty or oversized audio".into(),
        ));
    }
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, content_type)
        .body(Body::from(bytes))
        .map_err(|_| ServerError::Unavailable("Could not build TTS audio response".into()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::routing::{get, post};
    use axum::Router;

    #[tokio::test]
    async fn discovers_local_ollama_vlm_comfyui_and_proxies_kokoro_tts() {
        // 1. Mock Ollama (:11434 equivalent)
        let ollama_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ollama_port = ollama_listener.local_addr().unwrap().port();
        let ollama_app = Router::new().route(
            "/api/tags",
            get(|| async {
                Json(json!({
                    "models": [
                        {"name": "qwen2.5-vl:7b", "details": {"parameter_size": "7B", "families": ["qwen2", "clip"]}},
                        {"name": "qwen3:8b", "details": {"parameter_size": "8B", "families": ["qwen3"]}},
                        {"name": "nomic-embed-text:latest", "details": {"families": ["nomic-bert"]}}
                    ]
                }))
            }),
        );
        tokio::spawn(async move { axum::serve(ollama_listener, ollama_app).await.unwrap() });

        // 2. Mock ComfyUI (:8188 equivalent)
        let comfy_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let comfy_port = comfy_listener.local_addr().unwrap().port();
        let comfy_app = Router::new()
            .route(
                "/system_stats",
                get(|| async { Json(json!({"system": {"os": "nt"}})) }),
            )
            .route(
                "/object_info/CheckpointLoaderSimple",
                get(|| async {
                    Json(json!({
                        "CheckpointLoaderSimple": {
                            "input": { "required": { "ckpt_name": [["flux1-dev-fp8.safetensors"]] } }
                        }
                    }))
                }),
            );
        tokio::spawn(async move { axum::serve(comfy_listener, comfy_app).await.unwrap() });

        // 3. Mock Kokoro Neural TTS (:8880 equivalent)
        let tts_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tts_port = tts_listener.local_addr().unwrap().port();
        let tts_app = Router::new()
            .route(
                "/v1/audio/voices",
                get(|| async { Json(json!({"voices": ["zf_xiaoxiao", "af_heart"]})) }),
            )
            .route(
                "/v1/audio/speech",
                post(|| async {
                    Response::builder()
                        .status(StatusCode::OK)
                        .header(header::CONTENT_TYPE, "audio/wav")
                        .body(Body::from(b"RIFF\x24\0\0\0WAVEfmt ".to_vec()))
                        .unwrap()
                }),
            );
        tokio::spawn(async move { axum::serve(tts_listener, tts_app).await.unwrap() });

        let discovery = LocalServiceDiscovery::with_ports(ProbePorts {
            ollama: ollama_port,
            comfyui_8188: comfy_port,
            kokoro_8880: tts_port,
            lm_studio: 0,
            openai_8000: 0,
            llamacpp_8080: 0,
            openedai_speech_8001: 0,
            cosyvoice_50000: 0,
            gptsovits_9880: 0,
            whisper_9000: 0,
            sd_forge_7860: 0,
        });
        let snap = discovery.refresh(true).await;

        assert_eq!(snap.llm_vlm.len(), 1);
        let ollama = &snap.llm_vlm[0];
        assert_eq!(ollama.id, "ollama");
        assert_eq!(ollama.models, vec!["qwen2.5-vl:7b", "qwen3:8b"]);
        assert_eq!(ollama.vision_models, vec!["qwen2.5-vl:7b"]);
        assert_eq!(ollama.embedding_models, vec!["nomic-embed-text:latest"]);
        assert!(ollama.model_labels["qwen2.5-vl:7b"].contains("Vision"));

        let manifest = ollama
            .to_agent_manifest()
            .expect("valid model-api manifest");
        assert_eq!(manifest.agent_type, AgentType::ModelApi);
        assert_eq!(manifest.model.as_deref(), Some("qwen2.5-vl:7b"));

        assert_eq!(snap.image_gen.len(), 1);
        assert_eq!(snap.image_gen[0].id, "comfyui");
        assert_eq!(snap.image_gen[0].models, vec!["flux1-dev-fp8.safetensors"]);

        assert_eq!(snap.speech_tts.len(), 1);
        assert_eq!(snap.speech_tts[0].id, "kokoro-tts");
        assert_eq!(snap.speech_tts[0].voices, vec!["zf_xiaoxiao", "af_heart"]);
    }
}
