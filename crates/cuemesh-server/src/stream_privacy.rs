//! Redact at the producer, before event persistence. One instance belongs to
//! one prompt attempt; readers, reconnects and pagination never own any state.
use crate::AppState;
use std::sync::Mutex;

pub(super) const KEYS: [&str; 5] = ["token", "password", "secret", "api_key", "authorization"];

#[derive(Default)]
struct Channel {
    suffix: String,
    key: String,
    other: bool,
    masking: bool,
}

impl Channel {
    // Track only a possible key, never a credential value. This implements
    // the same whitespace-delimited key=value grammar as redact_secrets.
    fn push(&mut self, c: char, out: &mut String) {
        if c.is_whitespace() {
            self.key.clear();
            self.other = false;
            self.masking = false;
            out.push(c);
        } else if !self.masking {
            out.push(c);
            if self.other {
                return;
            }
            if c == '=' && KEYS.contains(&self.key.as_str()) {
                out.push_str("[REDACTED]");
                self.masking = true;
            } else {
                self.key.push(c.to_ascii_lowercase());
                self.other = !KEYS.iter().any(|k| k.starts_with(&self.key));
            }
        }
    }

    fn feed(&mut self, delta: &str, markers: [&str; 2]) -> String {
        // Do not retain arbitrary-length prefixes of a misconfigured token.
        // Complete history is sanitized independently.
        if markers.iter().any(|s| s.len() > 256) {
            return String::new();
        }
        let mut input = std::mem::take(&mut self.suffix);
        input.push_str(delta);
        let mut rest = input.as_str();
        let mut out = String::with_capacity(rest.len());
        while !rest.is_empty() {
            if markers
                .iter()
                .any(|key| key.len() > rest.len() && key.starts_with(rest))
            {
                self.suffix.push_str(rest);
                break;
            }
            if let Some(key) = markers
                .iter()
                .filter(|key| !key.is_empty() && rest.starts_with(**key))
                .max_by_key(|key| key.len())
            {
                for c in "[redacted]".chars() {
                    self.push(c, &mut out)
                }
                rest = &rest[key.len()..];
            } else {
                let c = rest.chars().next().unwrap();
                self.push(c, &mut out);
                rest = &rest[c.len_utf8()..];
            }
        }
        out
    }
}

#[derive(Default)]
pub(super) struct Stream<'a> {
    markers: [&'a str; 2],
    reply: Mutex<Channel>,
    thought: Mutex<Channel>,
}

impl<'a> Stream<'a> {
    pub(super) fn new(state: &'a AppState) -> Self {
        let gateway = state
            .dcc_mcp_adapter
            .base_url()
            .split_once("://")
            .and_then(|(_, authority)| authority.split_once('/'))
            .map(|(_, path)| {
                path.trim_end_matches('/')
                    .rsplit('/')
                    .next()
                    .unwrap_or_default()
            })
            .unwrap_or_default();
        // Ordinary versioned API paths are not capabilities.
        let capability = if matches!(gateway, "v1" | "api") {
            ""
        } else {
            gateway
        };
        Self {
            markers: [state.token.as_deref().unwrap_or_default(), capability],
            ..Self::default()
        }
    }

    pub(super) fn reply(&self, delta: &str) -> String {
        self.reply
            .lock()
            .map(|mut guard| guard.feed(delta, self.markers))
            .unwrap_or_default()
    }

    pub(super) fn thought(&self, delta: &str) -> String {
        self.thought
            .lock()
            .map(|mut guard| guard.feed(delta, self.markers))
            .unwrap_or_default()
    }

    pub(super) fn withdraw(&self) {
        if let Ok(mut guard) = self.reply.lock() {
            *guard = Channel::default();
        }
    }

    pub(super) fn complete(&self, text: &str) -> String {
        let mut result = crate::redact_secrets(text);
        for marker in self.markers {
            if !marker.is_empty() && result.contains(marker) {
                result = result.replace(marker, "[redacted]");
            }
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const OWNER: &str = "synthetic-owner-X";
    const GATEWAY: &str = "synthetic-gateway-Y";

    fn isolated() -> Stream<'static> {
        Stream {
            markers: [OWNER, GATEWAY],
            ..Stream::default()
        }
    }

    #[test]
    fn every_split_is_filtered_before_publication() {
        for secret in [
            OWNER,
            GATEWAY,
            "token=do_not_show",
            "API_KEY=do_not_show",
            "Password=do_not_show",
        ] {
            let text = format!("before {secret} after! 中文");
            for split in text.char_indices().map(|(index, _)| index) {
                let stream = isolated();
                let safe = stream.reply(&text[..split]) + &stream.reply(&text[split..]);
                assert_eq!(safe, stream.complete(&text));
                assert!(!safe.contains(secret));
            }
            let stream = isolated();
            let mut chars = String::new();
            for c in text.chars() {
                chars.push_str(&stream.thought(&c.to_string()));
            }
            assert_eq!(chars, stream.complete(&text));
        }
    }

    #[test]
    fn hidden_suffixes_cannot_escape_on_a_replacement_or_oversized_config() {
        let mut channel = Channel::default();
        let markers = ["prefix", "prefix-long"];
        assert_eq!(channel.feed("ok prefix", markers), "ok ");
        assert_eq!(channel.feed("-long!", markers), "[redacted]!");
        assert_eq!(channel.feed("test", [&"x".repeat(257), ""]), "");
        assert_eq!(isolated().reply("tokenizer=value "), "tokenizer=value ");
    }

    #[test]
    fn withdrawal_retries_and_parallel_streams_never_share_suffixes() {
        let first = isolated();
        let second = isolated();
        assert_eq!(first.reply("正文 synthetic-"), "正文 ");
        assert_eq!(first.thought("owner-X!"), "owner-X!");
        assert_eq!(second.reply("owner-X!"), "owner-X!");
        first.withdraw();
        assert_eq!(first.reply("owner-X!"), "owner-X!");
        assert_eq!(first.reply("synthetic-gateway"), "");
        drop(first);
        assert_eq!(isolated().reply("-Y!"), "-Y!");
        assert_eq!(second.reply(" token="), " token=[REDACTED]");
        assert!(second.reply(&"x".repeat(65536)).is_empty());
        assert_eq!(second.reply(" plain!"), " plain!");
        let held = second.reply.lock().unwrap();
        assert!(held.suffix.len() < GATEWAY.len() && held.key.len() <= 14);
    }
}
