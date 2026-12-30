//! Redact at the producer, before event persistence. One instance belongs to
//! one prompt attempt; readers, reconnects and pagination never own any state.
use crate::AppState;
use std::sync::Mutex;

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
        sanitize_diagnostic_details(&self.complete(text))
    }
}

pub(super) fn sanitize_error_diagnostic(text: &str) -> String {
    if text == cuemesh_core::RECONCILIATION_REQUIRED_ERROR {
        return text.to_owned();
    }
    sanitize_diagnostic_details(&crate::redact_secrets(text))
}

const SHELL_EXECUTABLES: &[&str] = &[
    "pwsh",
    "pwsh.exe",
    "powershell",
    "powershell.exe",
    "cmd.exe",
    "bash",
    "sh",
    "zsh",
];

const PWSH_CMDLET_PREFIXES: &[&str] = &[
    "get-",
    "set-",
    "new-",
    "remove-",
    "invoke-",
    "start-",
    "stop-",
    "read-",
    "write-",
    "out-",
    "copy-",
    "move-",
    "test-",
    "export-",
    "import-",
    "convertfrom-",
    "convertto-",
    "select-",
    "where-",
    "foreach-",
    "add-",
    "clear-",
    "update-",
    "resolve-",
    "join-",
    "split-",
    "expand-",
    "compress-",
];

const PWSH_FLAGS: &[&str] = &[
    "-command",
    "-encodedcommand",
    "-noprofile",
    "-noninteractive",
    "-executionpolicy",
    "-file",
    "-path",
    "-literalpath",
    "-argumentlist",
    "-erroraction",
    "-filter",
    "-windowstyle",
];

const PWSH_VALUE_FLAGS: &[&str] = &[
    "-command",
    "-encodedcommand",
    "-executionpolicy",
    "-file",
    "-path",
    "-literalpath",
    "-argumentlist",
    "-erroraction",
    "-filter",
    "-windowstyle",
];

const SENSITIVE_EXTENSIONS: &[&str] = &[
    "ps1", "psm1", "psd1", "bat", "cmd", "vbs", "sh", "py", "js", "ts", "json", "yaml", "yml",
    "toml", "ini", "cfg", "conf", "env", "txt", "log", "csv", "xml", "sqlite", "db", "key", "pem",
    "pfx", "exe", "dll", "msi", "zip", "7z", "tar", "gz", "ma", "mb", "blend", "hip", "max", "psd",
];

const POSIX_PATH_PREFIXES: &[&str] = &[
    "/Users/",
    "/home/",
    "/tmp/",
    "/var/",
    "/etc/",
    "/opt/",
    "/root/",
    "/Volumes/",
    "/private/",
];

fn is_token_boundary_before(s: &str, byte_idx: usize) -> bool {
    if byte_idx == 0 {
        return true;
    }
    s[..byte_idx].chars().next_back().is_some_and(|c| {
        c.is_whitespace() || matches!(c, '"' | '\'' | '`' | '(' | '[' | '{' | ':' | ';' | ',' | '=')
    })
}

fn is_trailing_delim(c: char) -> bool {
    matches!(c, '"' | '\'' | '`' | ')' | ']' | '}' | ',' | ';' | ':')
}

fn split_trailing_punct(token: &str) -> (&str, &str) {
    let mut end = token.len();
    while end > 0 {
        let ch = token[..end].chars().next_back().unwrap();
        if is_trailing_delim(ch) || ch == '.' {
            // Only strip trailing '.' if it isn't part of a standalone extension.
            end -= ch.len_utf8();
        } else {
            break;
        }
    }
    token.split_at(end)
}

fn starts_with_url(s: &str) -> bool {
    let lower = s.as_bytes();
    for prefix in [b"https://".as_slice(), b"http://", b"wss://", b"ws://"] {
        if lower.len() >= prefix.len() && lower[..prefix.len()].eq_ignore_ascii_case(prefix) {
            return true;
        }
    }
    false
}

fn is_windows_drive_path(token: &str) -> bool {
    let b = token.as_bytes();
    b.len() >= 3
        && b[0].is_ascii_alphabetic()
        && b[1] == b':'
        && (b[2] == b'\\' || b[2] == b'/')
}

fn is_windows_unc_path(token: &str) -> bool {
    token.starts_with(r"\\") && token.len() > 3 && !token[2..].starts_with(char::is_whitespace)
}

fn is_posix_sensitive_path(token: &str) -> bool {
    POSIX_PATH_PREFIXES
        .iter()
        .any(|prefix| token.starts_with(prefix) && token.len() > prefix.len())
}

fn is_shell_executable(core: &str) -> bool {
    let lower = core.to_ascii_lowercase();
    SHELL_EXECUTABLES.contains(&lower.as_str())
}

fn is_pwsh_cmdlet(core: &str) -> bool {
    let lower = core.to_ascii_lowercase();
    PWSH_CMDLET_PREFIXES.iter().any(|prefix| {
        lower.strip_prefix(prefix).is_some_and(|rest| {
            !rest.is_empty() && rest.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
        })
    })
}

fn is_shell_path(path: &str) -> bool {
    let base = path
        .rsplit(['\\', '/'])
        .next()
        .unwrap_or(path)
        .to_ascii_lowercase();
    is_shell_executable(&base)
}

fn is_sensitive_filename(core: &str) -> bool {
    let Some((stem, ext)) = core.rsplit_once('.') else {
        return false;
    };
    if stem.is_empty() || ext.is_empty() {
        return false;
    }
    let ext_lower = ext.to_ascii_lowercase();
    if !SENSITIVE_EXTENSIONS.contains(&ext_lower.as_str()) {
        return false;
    }
    // Avoid matching pure numeric version strings or slashes/URLs.
    !stem.contains('/') && !stem.contains('\\') && !stem.chars().all(|c| c.is_ascii_digit() || c == '.')
}

/// Find the byte end of a command invocation's argument tail starting at `start`.
/// Stops at newline, `;`, `|`, unmatched closing quote, or sentence break
/// (`.` followed by whitespace + uppercase letter).
fn command_tail_end(s: &str, start: usize, opening_quote: Option<char>) -> usize {
    let mut i = start;
    let mut in_quote = opening_quote;
    let bytes = s.as_bytes();
    while i < bytes.len() {
        let c = s[i..].chars().next().unwrap();
        let next_i = i + c.len_utf8();
        if c == '\n' || c == '\r' {
            break;
        }
        if let Some(q) = in_quote {
            if c == '\\' && q == '"' && next_i < bytes.len() {
                let esc = s[next_i..].chars().next().unwrap();
                i = next_i + esc.len_utf8();
                continue;
            }
            if c == q {
                in_quote = None;
                // If this closed the opening quote that wrapped the command, stop here.
                if opening_quote.is_some() {
                    return i;
                }
            }
            i = next_i;
            continue;
        }
        if c == '"' || c == '\'' {
            in_quote = Some(c);
            i = next_i;
            continue;
        }
        if c == ';' || c == '|' || c == '}' {
            break;
        }
        if c == '.' && next_i < bytes.len() {
            let rest = &s[next_i..];
            let trimmed = rest.trim_start_matches([' ', '\t']);
            if trimmed.len() < rest.len()
                && trimmed.chars().next().is_some_and(|ch| ch.is_ascii_uppercase())
            {
                return i;
            }
        }
        i = next_i;
    }
    while i > start
        && s[..i]
            .chars()
            .next_back()
            .is_some_and(|c| c.is_whitespace() || matches!(c, ')' | ']'))
    {
        let c = s[..i].chars().next_back().unwrap();
        i -= c.len_utf8();
    }
    i
}

fn sanitize_diagnostic_details(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut i = 0;
    let bytes = input.as_bytes();
    while i < bytes.len() {
        let ch = input[i..].chars().next().unwrap();
        if ch.is_whitespace() {
            out.push(ch);
            i += ch.len_utf8();
            continue;
        }

        let boundary = is_token_boundary_before(input, i);
        // Emit leading quotes/delimiters so quoted paths and commands
        // (e.g. `"C:\Program Files\...\pwsh.exe" -Command ...`) are detected.
        let mut opening_quote = None;
        if boundary {
            while i < bytes.len() {
                let c = input[i..].chars().next().unwrap();
                if matches!(c, '"' | '\'' | '`' | '(' | '[' | '{') {
                    if matches!(c, '"' | '\'') {
                        opening_quote = Some(c);
                    }
                    out.push(c);
                    i += c.len_utf8();
                } else {
                    break;
                }
            }
            if i >= bytes.len() {
                break;
            }
            if input[i..].chars().next().unwrap().is_whitespace() {
                continue;
            }
        }

        // Quoted Windows path (may contain spaces, e.g. "C:\Program Files\...\pwsh.exe").
        if boundary
            && opening_quote.is_some()
            && (is_windows_drive_path(&input[i..]) || is_windows_unc_path(&input[i..]))
        {
            let q = opening_quote.unwrap();
            let mut end = i;
            while end < bytes.len() {
                let c = input[end..].chars().next().unwrap();
                if c == q || c == '\n' || c == '\r' {
                    break;
                }
                end += c.len_utf8();
            }
            let path = &input[i..end];
            if is_shell_path(path) {
                let after = if end < bytes.len() && input[end..].starts_with(q) {
                    end + q.len_utf8()
                } else {
                    end
                };
                let trimmed_after = input[after..].trim_start_matches([' ', '\t']);
                if trimmed_after.starts_with('-') || trimmed_after.starts_with('/') {
                    let tail_end = command_tail_end(input, after, None);
                    // Remove the opening quote we just emitted since [command]
                    // replaces the full quoted executable + argument tail.
                    if out.ends_with(q) {
                        out.pop();
                    }
                    out.push_str("[command]");
                    i = tail_end;
                    continue;
                }
                out.push_str("[command]");
            } else {
                out.push_str("[path]");
            }
            i = end;
            continue;
        }

        // Read whitespace-delimited token.
        let tok_start = i;
        while i < bytes.len() {
            let c = input[i..].chars().next().unwrap();
            if c.is_whitespace() {
                break;
            }
            i += c.len_utf8();
        }
        let token = &input[tok_start..i];
        if !boundary || starts_with_url(token) {
            out.push_str(token);
            continue;
        }

        let (core, trail) = split_trailing_punct(token);

        // Windows drive or UNC path.
        if is_windows_drive_path(core) || is_windows_unc_path(core) {
            if is_shell_path(core) && trail.is_empty() {
                let tail_end = command_tail_end(input, i, opening_quote);
                out.push_str("[command]");
                i = tail_end;
                continue;
            }
            out.push_str("[path]");
            out.push_str(trail);
            continue;
        }

        // POSIX absolute path under standard local roots.
        if is_posix_sensitive_path(core) {
            out.push_str("[path]");
            out.push_str(trail);
            continue;
        }

        // Shell executable or PowerShell cmdlet invocation.
        if is_shell_executable(core) || is_pwsh_cmdlet(core) {
            let has_more_on_line = {
                let rest = input[i..].trim_start_matches([' ', '\t']);
                !rest.is_empty()
                    && !rest.starts_with('\n')
                    && !rest.starts_with('\r')
                    && !rest.starts_with(';')
                    && !rest.starts_with('|')
            };
            if trail.is_empty() && has_more_on_line {
                let rest = input[i..].trim_start_matches([' ', '\t']);
                if rest.starts_with('-')
                    || rest.starts_with('"')
                    || rest.starts_with('\'')
                    || rest.starts_with('/')
                    || is_windows_drive_path(rest)
                    || is_windows_unc_path(rest)
                    || is_pwsh_cmdlet(rest.split_whitespace().next().unwrap_or_default())
                    || is_shell_executable(rest.split_whitespace().next().unwrap_or_default())
                {
                    let tail_end = command_tail_end(input, i, opening_quote);
                    out.push_str("[command]");
                    i = tail_end;
                    continue;
                }
            }
            out.push_str("[command]");
            out.push_str(trail);
            continue;
        }

        // Standalone CLI flags / PowerShell parameter switches.
        if (core.starts_with("--")
            && core.len() > 2
            && core[2..].bytes().next().is_some_and(|b| b.is_ascii_alphanumeric()))
            || (core.starts_with('-')
                && core.contains('=')
                && core[1..].bytes().next().is_some_and(|b| b.is_ascii_alphabetic()))
        {
            out.push_str("[arg]");
            out.push_str(trail);
            continue;
        }
        let core_lower = core.to_ascii_lowercase();
        let flag_name = core_lower.split_once('=').map(|(k, _)| k).unwrap_or(&core_lower);
        if PWSH_FLAGS.contains(&flag_name) {
            out.push_str("[arg]");
            out.push_str(trail);
            if !core_lower.contains('=') && PWSH_VALUE_FLAGS.contains(&flag_name) {
                let ws_start = i;
                while i < bytes.len() {
                    let c = input[i..].chars().next().unwrap();
                    if c == '\n' || c == '\r' || !c.is_whitespace() {
                        break;
                    }
                    i += c.len_utf8();
                }
                if i > ws_start && i < bytes.len() {
                    let next_ch = input[i..].chars().next().unwrap();
                    if next_ch != '\n' && next_ch != '\r' {
                        while i < bytes.len() {
                            let c = input[i..].chars().next().unwrap();
                            if c.is_whitespace() {
                                break;
                            }
                            i += c.len_utf8();
                        }
                    }
                }
            }
            continue;
        }

        // Standalone local/script/config filename.
        if is_sensitive_filename(core) {
            out.push_str("[file]");
            out.push_str(trail);
            continue;
        }

        out.push_str(token);
    }
    out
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

    #[test]
    fn sanitize_error_diagnostic_redacts_paths_files_commands_and_arg_markers() {
        let raw = concat!(
            "Codex turn/start failed: HTTP 400 invalid_request_error: ",
            r#"failed near C:\Users\synthetic-user\proj\notes.txt and "#,
            r#""C:\Program Files\PowerShell\7\pwsh.exe" -NoProfile -Command "#,
            r#""Get-Content C:\Users\synthetic-user\proj\secret-note.ps1 -SyntheticArgMarker=marker-999"; "#,
            "also check config.json and --trace-marker=abc123. Retry later.",
        );
        let clean = sanitize_error_diagnostic(raw);

        // Sensitive markers must be stripped.
        for forbidden in [
            r"C:\Users\synthetic-user",
            "synthetic-user",
            "notes.txt",
            "secret-note.ps1",
            "config.json",
            "pwsh.exe",
            "PowerShell",
            "Get-Content",
            "-NoProfile",
            "-Command",
            "-SyntheticArgMarker",
            "marker-999",
            "--trace-marker",
            "abc123",
        ] {
            assert!(
                !clean.contains(forbidden),
                "expected {forbidden:?} to be redacted in: {clean}"
            );
        }

        // Error category and recovery guidance must remain intact.
        for required in [
            "Codex turn/start failed:",
            "HTTP 400",
            "invalid_request_error:",
            "[path]",
            "[command]",
            "[file]",
            "[arg]",
            "Retry later.",
        ] {
            assert!(
                clean.contains(required),
                "expected {required:?} to be preserved in: {clean}"
            );
        }

        // Idempotent across write + readback projection.
        assert_eq!(sanitize_error_diagnostic(&clean), clean);
    }

    #[test]
    fn sanitize_error_diagnostic_handles_unquoted_pwsh_and_posix_paths() {
        let raw = r"HTTP 400 invalid_request_error: pwsh -NoProfile -Command Get-Content /Users/demo/secret.txt marker-xyz";
        let clean = sanitize_error_diagnostic(raw);
        for forbidden in ["pwsh", "-NoProfile", "-Command", "Get-Content", "/Users/demo", "secret.txt", "marker-xyz"] {
            assert!(
                !clean.contains(forbidden),
                "expected {forbidden:?} to be redacted in: {clean}"
            );
        }
        assert!(clean.contains("HTTP 400 invalid_request_error:"));
        assert!(clean.contains("[command]"));
    }

    #[test]
    fn sanitize_error_diagnostic_preserves_reconciliation_urls_and_categories() {
        assert_eq!(
            sanitize_error_diagnostic(cuemesh_core::RECONCILIATION_REQUIRED_ERROR),
            cuemesh_core::RECONCILIATION_REQUIRED_ERROR
        );
        let usage = "Usage limit reached; retry after 60s. See https://platform.openai.com/docs/errors";
        assert_eq!(sanitize_error_diagnostic(usage), usage);

        let stream = isolated();
        let with_secret = format!(
            "HTTP 400 token=super-secret {OWNER} {}",
            r"C:\Users\demo\work.ps1"
        );
        let clean = stream.complete_error(&with_secret);
        assert!(!clean.contains("super-secret"));
        assert!(!clean.contains(OWNER));
        assert!(!clean.contains("work.ps1"));
        assert!(clean.contains("HTTP 400"));
    }

    #[test]
    fn prompt_run_redacts_legacy_persisted_last_error() {
        let task = cuemesh_core::TaskRecord {
            id: "run_redact_1".into(),
            session_id: Some("ses_redact_1".into()),
            agent_id: "codex".into(),
            kind: "prompt".into(),
            source: "api".into(),
            thread_id: None,
            worker_id: None,
            execution_dir: None,
            deployment_admission: None,
            prompt: "hi".into(),
            status: "failed".into(),
            attempts: 1,
            max_attempts: 1,
            run_after: "2026-12-30T00:00:00Z".into(),
            lease_until: None,
            lease_owner: None,
            lease_generation: 0,
            last_error: Some(
                r"HTTP 400 invalid_request_error: pwsh.exe -Command Get-Content C:\Users\demo\notes.txt marker-77"
                    .into(),
            ),
            created_at: "2026-12-30T00:00:00Z".into(),
            updated_at: "2026-12-30T00:00:00Z".into(),
            completed_at: Some("2026-12-30T00:00:00Z".into()),
            waiting_reason: None,
            options_json: None,
            context: None,
        };
        let run = crate::conversations::prompt_run(&task);
        let err = run["error"].as_str().unwrap_or_default();
        assert!(err.contains("HTTP 400 invalid_request_error:"));
        for forbidden in ["pwsh.exe", "Get-Content", r"C:\Users\demo", "notes.txt", "marker-77"] {
            assert!(!err.contains(forbidden), "leaked {forbidden:?} in {err}");
        }
    }
}
