//! Optional local semantic recall. No startup hook and no DCC SDK are required.
#[cfg(test)]
mod benchmark;
mod encoder;
mod history;

use crate::context_recall::bounded;
use serde::Deserialize;

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub(crate) enum Mode {
    #[default]
    Text,
    Auto,
    Semantic,
}

fn eligible_text(text: &str) -> Option<&str> {
    let text = text.trim();
    if text.is_empty() || text.contains('\0') || text.contains("[REDACTED]") {
        return None;
    }
    let (redacted, truncated) = bounded(text, 1024);
    (!truncated && redacted == text).then_some(text)
}

pub(crate) use history::{continue_terms, neighbors, Semantic};

#[cfg(test)]
pub(crate) use encoder::LIVE_MODEL;
