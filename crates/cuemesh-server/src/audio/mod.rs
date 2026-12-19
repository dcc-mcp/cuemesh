//! Opt-in batch speech adapters. No audio device, runtime or network client is installed.
mod routes;
#[cfg(test)]
mod tests;
mod wav;

use axum::body::Bytes;
use futures_util::future::BoxFuture;
pub(super) use routes::routes;
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, sync::Arc};

const MAX_BYTES: usize = 8 * 1024 * 1024;
const MAX_DURATION_MS: u32 = 120_000;

#[derive(Clone, Copy, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Locality {
    Local,
    Remote,
}

/// The batch proxy currently supports canonical PCM16 WAV only.
#[derive(Clone, Copy, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Format {
    #[default]
    Wav,
}

#[derive(Serialize)]
pub struct Capabilities {
    /// Public model alias used for routing. Never an upstream address or secret.
    pub id: String,
    pub locality: Locality,
    pub languages: Vec<String>,
    /// Empty for synthesis-only providers.
    pub input_formats: Vec<Format>,
    /// Empty for transcription-only providers.
    pub output_formats: Vec<Format>,
    pub max_bytes: usize,
    pub max_duration_ms: u32,
    /// Native provider capability. HTTP batch responses are always buffered.
    pub streaming: bool,
}

pub struct Transcription {
    pub file: Bytes,
    pub language: Option<String>,
    pub prompt: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Speech {
    pub model: String,
    pub input: String,
    pub voice: String,
    #[serde(default)]
    pub response_format: Format,
}

/// Only stable, non-sensitive failure classes may cross the provider boundary.
#[derive(Debug, Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ProviderError {
    Unsupported,
    InvalidInput,
    RateLimited,
    Unavailable,
    Timeout,
    InvalidResponse,
}

/// Implementations must be nonblocking and cancellation safe. Health probes must
/// not perform inference. Remote adapters require explicit per-request consent.
pub trait AudioProvider: Send + Sync {
    fn capabilities(&self) -> Capabilities;
    fn health(&self) -> BoxFuture<'_, Result<(), ProviderError>>;

    fn transcribe(&self, _request: Transcription) -> BoxFuture<'_, Result<String, ProviderError>> {
        Box::pin(async { Err(ProviderError::Unsupported) })
    }

    fn synthesize(&self, _request: Speech) -> BoxFuture<'_, Result<Bytes, ProviderError>> {
        Box::pin(async { Err(ProviderError::Unsupported) })
    }
}

struct Entry {
    caps: Capabilities,
    provider: Arc<dyn AudioProvider>,
}

/// Only the embedding host can install adapters. An empty registry disables all routes.
#[derive(Default)]
pub struct Registry {
    entries: BTreeMap<String, Entry>,
}

fn public_id(id: &str) -> bool {
    (1..=64).contains(&id.len())
        && id.as_bytes()[0].is_ascii_alphanumeric()
        && id
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"-_.".contains(&c))
}

impl Registry {
    /// List the registered capabilities without contacting any providers.
    pub fn capabilities(&self) -> impl Iterator<Item = &Capabilities> {
        self.entries.values().map(|entry| &entry.caps)
    }

    pub fn register(&mut self, provider: Arc<dyn AudioProvider>) -> Result<(), &'static str> {
        let caps = provider.capabilities();
        if !public_id(&caps.id)
            || caps.languages.is_empty()
            || caps.languages.iter().any(|lang| !public_id(lang))
            || (caps.input_formats.is_empty() && caps.output_formats.is_empty())
            || !(46..=MAX_BYTES).contains(&caps.max_bytes)
            || !(1..=MAX_DURATION_MS).contains(&caps.max_duration_ms)
        {
            return Err("invalid audio capabilities");
        }
        if self.entries.contains_key(&caps.id) {
            return Err("duplicate audio provider");
        }
        self.entries
            .insert(caps.id.clone(), Entry { caps, provider });
        Ok(())
    }
}

impl crate::AppState {
    pub fn with_audio_providers(mut self, registry: Registry) -> Self {
        self.audio = Arc::new(registry);
        self
    }
}
