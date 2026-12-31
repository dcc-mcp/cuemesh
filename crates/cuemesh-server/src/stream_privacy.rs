//! Redact at the producer, before event persistence. One instance belongs to
//! one prompt attempt; readers, reconnects and pagination never own any state.
use crate::AppState;
use std::sync::Mutex;

pub(super) mod failure;

pub(super) const KEYS: [&str; 5] = ["token", "password", "secret", "api_key", "authorization"];

/// Longest suffix of `input` that is a strict prefix of a marker. Held back so
/// a marker split across deltas is still recognized, but a complete marker at
/// the end is emitted immediately. Bounded by the marker length.
fn trailing_marker_prefix(input: &str, markers: [&str; 2]) -> usize {
    let mut hold = 0;
    for marker in markers.iter().filter(|key| !key.is_empty()) {
        let bytes = marker.as_bytes();
        let upper = bytes.len().saturating_sub(1).min(input.len());
        for len in (1..=upper).rev() {
            let start = input.len() - len;
            if input.is_char_boundary(start) && input.as_bytes()[start..] == bytes[..len] {
                hold = hold.max(len);
                break;
            }
        }
    }
    hold
}

#[derive(Default)]
struct Channel {
    // Stage 1: credential masking state. Mirrors the whitespace-delimited
    // key=value grammar of redact_secrets, tracked incrementally across deltas.
    key: String,
    other: bool,
    masking: bool,
    // Raw input held back as a possible marker prefix. Held before masking so
    // both stages see a consistent stream.
    suffix: String,
}

impl Channel {
    // Stage 1: mask credentials on the raw delta. Only a possible key is
    // retained across deltas, never a credential value.
    fn mask(&mut self, delta: &str, masked: &mut String) {
        for c in delta.chars() {
            if c.is_whitespace() {
                self.key.clear();
                self.other = false;
                self.masking = false;
                masked.push(c);
            } else if !self.masking {
                masked.push(c);
                if self.other {
                    continue;
                }
                if c == '=' && KEYS.contains(&self.key.as_str()) {
                    masked.push_str("[REDACTED]");
                    self.masking = true;
                } else {
                    self.key.push(c.to_ascii_lowercase());
                    self.other = !KEYS.iter().any(|k| k.starts_with(&self.key));
                }
            }
        }
    }

    // Stage 2: replace markers on the already-masked output. The replacement
    // bypasses key detection, matching `complete` where marker replacement
    // runs after credential masking.
    fn replace(masked: &str, markers: [&str; 2]) -> String {
        let mut rest = masked;
        let mut out = String::with_capacity(rest.len());
        while !rest.is_empty() {
            if let Some(key) = markers
                .iter()
                .filter(|key| !key.is_empty() && rest.starts_with(**key))
                .max_by_key(|key| key.len())
            {
                out.push_str("[redacted]");
                rest = &rest[key.len()..];
            } else {
                let c = rest.chars().next().unwrap();
                out.push(c);
                rest = &rest[c.len_utf8()..];
            }
        }
        out
    }

    fn feed(&mut self, delta: &str, markers: [&str; 2]) -> String {
        // Do not retain arbitrary-length prefixes of a misconfigured token.
        // Complete history is sanitized independently.
        if markers.iter().any(|s| s.len() > 256) {
            return String::new();
        }
        let mut input = std::mem::take(&mut self.suffix);
        input.push_str(delta);
        let hold = trailing_marker_prefix(&input, markers);
        let settle = input.len() - hold;
        self.suffix.push_str(&input[settle..]);
        let mut masked = String::with_capacity(settle);
        self.mask(&input[..settle], &mut masked);
        Self::replace(&masked, markers)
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

    pub(super) fn complete_error(&self, text: &str) -> String {
        if text == cuemesh_core::RECONCILIATION_REQUIRED_ERROR {
            return text.to_owned();
        }
        failure::diagnostic(text, None).to_owned()
    }
}

/// Fixed-string readback sanitizer: preserves only the `needs_reconciliation`
/// sentinel and audited static diagnostic literals. Never echoes arbitrary
/// input text from legacy rows, even when a local keyword appears as a substring.
pub(super) fn sanitize_error_diagnostic(text: &str) -> String {
    if text == cuemesh_core::RECONCILIATION_REQUIRED_ERROR {
        return text.to_owned();
    }
    failure::project_readback(text).to_owned()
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

    // Regression: a marker that is itself a credential key name must not leak
    // the value. Marker replacement must run on masked output, never feed
    // `[redacted]` into key detection (which sets `other` and hides `=`).
    // Covers a whole delta and every cross-delta split, including splits
    // inside the marker and the key name, for both reply and thought streams.
    #[test]
    fn sanitize_error_diagnostic_preserves_local_errors_and_redacts_upstream_text() {
        assert_eq!(
            sanitize_error_diagnostic("deployment contract: runtime is disabled"),
            "deployment contract: runtime is disabled"
        );
        assert_eq!(
            sanitize_error_diagnostic(
                "deployment contract: project location or repository changed after admission"
            ),
            "deployment contract: project location or repository changed after admission"
        );
        assert_eq!(
            sanitize_error_diagnostic(cuemesh_core::RECONCILIATION_REQUIRED_ERROR),
            cuemesh_core::RECONCILIATION_REQUIRED_ERROR
        );
        // Real legacy-style not_found_error / resource_missing with synthetic filename
        // must never echo the filename.
        let missing = "Resource not found: synthetic-missing-asset.ps1";
        let sanitized_missing = sanitize_error_diagnostic(missing);
        assert_eq!(sanitized_missing, "Resource not found");
        assert!(!sanitized_missing.contains("synthetic-missing-asset.ps1"));
        assert_eq!(
            sanitize_error_diagnostic(&sanitized_missing),
            sanitized_missing
        );
        // Bearer-token failures never echo credentials.
        let bearer = "Synthetic failure: Bearer sample-account-token";
        let sanitized_bearer = sanitize_error_diagnostic(bearer);
        assert_eq!(sanitized_bearer, "Provider turn failed");
        assert!(!sanitized_bearer.contains("sample-account-token"));
        // Dynamic suffixes on local category keywords are never echoed.
        assert_eq!(
            sanitize_error_diagnostic("deployment contract: leaked-file.ps1"),
            "deployment contract"
        );
        assert_eq!(
            sanitize_error_diagnostic("runtime is disabled for secret-host.txt"),
            "runtime is disabled"
        );
        assert_eq!(
            sanitize_error_diagnostic("selected project leaked-project-name"),
            "selected project is unavailable"
        );
        // Real legacy-style relative filename + PowerShell pipeline + validation error.
        let legacy_pipeline = "request_validation_error bad_request: relative-notes.txt via Get-ChildItem | Where-Object | Select-Object --marker=syn-42";
        let sanitized_legacy = sanitize_error_diagnostic(legacy_pipeline);
        assert_eq!(sanitized_legacy, "HTTP 400");
        assert_eq!(
            sanitize_error_diagnostic(&sanitized_legacy),
            sanitized_legacy
        );
        // Server error tags map to fixed HTTP categories.
        assert_eq!(
            failure::diagnostic("upstream", Some("serverOverloaded")),
            "HTTP 503"
        );
        assert_eq!(
            failure::diagnostic("upstream", Some("internalServerError")),
            "HTTP 500"
        );
        // Audited local categories stay idempotent across repeated projections.
        for canonical in [
            "goal_limit:deadline",
            "goal_limit:max_runs",
            "goal_limit:max_total_tokens",
            "goal_limit:max_cost_micros",
            "goal_limit:goal_closed",
            "goal_limit",
            "The selected DCC process changed. Please choose it again.",
            "Session policy revision changed before dispatch; retry with updated policy",
            "Session policy revision is stale; reload before retrying",
            "Stale policy revision; reload before retrying",
            "Coding runtime or originating policy changed before dispatch",
            "Provider did not confirm the requested model",
            "upstream redirect rejected by SSRF policy",
            "Resource not found",
            "Session not found",
            "deployment contract",
            "deployment contract: runtime is disabled",
            "deployment contract: project location or repository changed after admission",
            "deployment contract: missing admission for this attempt",
            "checkpoint runtime changed",
            "selected project is unavailable",
            "must be an existing directory inside the account workspace, without '..'",
            "needs_token",
            "429 user model-api",
            "target binding changed",
            "access revoked",
            "runtime is disabled",
            "Provider rate limit exceeded",
            "Provider authentication failed",
            "Provider request timed out",
            "Provider permission denied",
            "Provider turn failed",
            "HTTP 400",
            "HTTP 500",
            "HTTP 502",
            "HTTP 503",
            "HTTP 504",
            "invalid_request_error",
            "model_not_found",
        ] {
            assert_eq!(
                sanitize_error_diagnostic(canonical),
                canonical,
                "canonical diagnostic not idempotent: {canonical}"
            );
        }
        // Unknown legacy records, UNC paths, and standalone filenames fail closed.
        for unknown in [
            r"\\fileserver\share\project\scene.ma",
            "standalone-secret.txt",
            "unexpected upstream echo token-less-note",
            "The selected DCC process changed. Please choose it again. extra-secret.txt",
        ] {
            assert_eq!(sanitize_error_diagnostic(unknown), "Provider turn failed");
        }
        let upstream = r"Codex turn/start failed: HTTP 400 invalid_request_error: C:\Users\demo\notes.txt pwsh.exe";
        assert_eq!(sanitize_error_diagnostic(upstream), "invalid_request_error");
        assert_eq!(
            sanitize_error_diagnostic("goal_limit:secret-tail.ps1"),
            "goal_limit"
        );
        // Full production-to-readback order:
        // record_provider_failure -> failure::diagnostic -> Stream::complete_error -> sanitize_error_diagnostic
        let stream = Stream::default();
        for (raw, expected) in [
            (
                "conflict: Session policy revision changed before dispatch (expected Some(1), current Some(2)); retry with updated policy",
                "Session policy revision changed before dispatch; retry with updated policy",
            ),
            (
                "conflict: Session policy revision is stale; reload before retrying",
                "Session policy revision is stale; reload before retrying",
            ),
            (
                "conflict: Stale policy revision: expected 3, current 4",
                "Stale policy revision; reload before retrying",
            ),
            (
                "conflict: Coding runtime or originating policy changed before dispatch",
                "Coding runtime or originating policy changed before dispatch",
            ),
        ] {
            let produced = failure::diagnostic(raw, None);
            assert_eq!(produced, expected, "producer diagnostic for {raw}");
            let event_error = stream.complete_error(produced);
            assert_eq!(event_error, expected, "event complete_error for {raw}");
            let readback = sanitize_error_diagnostic(&event_error);
            assert_eq!(readback, expected, "readback for {raw}");
        }
        // Structured upstream error info tags still take precedence over policy text.
        assert_eq!(
            failure::diagnostic(
                "Session policy revision changed before dispatch (expected Some(1), current Some(2))",
                Some("badRequest")
            ),
            "HTTP 400"
        );
        assert_eq!(
            sanitize_error_diagnostic(&sanitize_error_diagnostic(upstream)),
            "invalid_request_error"
        );
    }

    #[test]
    fn marker_matching_a_credential_key_never_leaks_the_value() {
        let text = "before token=do_not_show after!";
        let stream = Stream {
            markers: ["token", GATEWAY],
            ..Stream::default()
        };
        let whole = stream.reply(text);
        assert_eq!(whole, stream.complete(text));
        assert!(!whole.contains("do_not_show"));

        for split in text.char_indices().map(|(index, _)| index) {
            let stream = Stream {
                markers: ["token", GATEWAY],
                ..Stream::default()
            };
            let safe = stream.reply(&text[..split]) + &stream.reply(&text[split..]);
            assert_eq!(safe, stream.complete(text), "split at {split}");
            assert!(!safe.contains("do_not_show"));
        }

        for thought in [false, true] {
            let stream = Stream {
                markers: ["token", GATEWAY],
                ..Stream::default()
            };
            let mut out = String::new();
            for c in text.chars() {
                if thought {
                    out.push_str(&stream.thought(&c.to_string()));
                } else {
                    out.push_str(&stream.reply(&c.to_string()));
                }
            }
            assert_eq!(out, stream.complete(text));
            assert!(!out.contains("do_not_show"));
        }
    }
}
