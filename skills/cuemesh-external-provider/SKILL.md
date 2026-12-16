---
name: cuemesh-external-provider
description: Use when adding, extending, or auditing a local external AI client conversation provider in CueMesh (such as Codex, Claude Code, Antigravity, CodeBuddy, WorkBuddy, OpenMausBot, Grok Bot, DeepSeek Harness, or a new coding agent) so listing, search, digest compression, @ mentions, Agent MCP recall, and Resume-vs-Fork continuation stay standardized.
---

# CueMesh External Session Provider Standard

Follow this checklist whenever adding or modifying an external conversation provider in
CueMesh (`crates/cuemesh-server/src/external_sessions.rs`). Every registered provider
automatically powers:

- `GET /api/v1/external-sessions/providers`
- `GET /api/v1/external-sessions`
- `GET /api/v1/external-sessions/{source}/{external_id}`
- `POST /api/v1/external-sessions/{source}/{external_id}/digest`
- `POST /api/v1/external-sessions/{source}/{external_id}/continue`
- Built-in turn MCP tools in `cuemesh_automation` (`list_external_providers`,
  `list_external_sessions`, `read_external_session`)
- Desktop icon-first sidebar filtering and `@` cross-app session mentions

## Mandatory Implementation Checklist

1. **Implement `ExternalSessionProvider`** in `crates/cuemesh-server/src/external_sessions.rs`:
   - `descriptor(&self) -> ProviderDescriptor`
     - `id`: lowercase kebab-case canonical ID (e.g., `"cursor"`, `"kimi-cli"`).
     - `aliases`: common shorthand or localized names users type after `@` (e.g., `["kimi"]`).
     - `display_name`: concise human-readable label.
     - `icon_id`: official `@lobehub/icons` component name (e.g., `"Cursor"`, `"Kimi"`,
       `"CodeBuddy"`, `"WorkBuddy"`, `"Codex"`, `"ClaudeCode"`, `"Antigravity"`).
     - `data_roots`: relative home-directory paths scanned read-only (never hardcode
       machine-specific usernames or absolute paths).
     - `capabilities`: declare accurate flags for `can_list`, `can_read`, `can_search`,
       `can_digest`, `can_native_resume`, `can_fork`, and `native_resume_mode`.
   - `list_sessions(&self, home: &Path, limit: usize) -> Vec<FederatedSessionSummary>`
     - Strictly **read-only**.
     - Use bounded head+tail reads (`<= 256 KB` per JSONL file) so multi-hundred-MB logs
       never block listing.
     - For SQLite stores, open exclusively via the zero-footprint read-only VFS helper
       (`open_sqlite_readonly`) so `-wal`/`-shm` sidecars are never created.
   - `read_session(&self, home: &Path, external_id: &str, file_path_hint: Option<&str>)`
     - Strictly **read-only**, bounded tail read (`<= 3 MB`).
     - Strip injected system reminders (`<system-reminder>`, `<app-context>`,
       `<environment_context>`, `<developer_instructions>`) before returning user turns.
   - `build_digest(&self, summary, messages, max_chars) -> SessionDigest`
     - Keep the default trait implementation unless the client provides richer native
       metadata (such as explicit task summaries or edited file lists).
   - `native_resume_spec(&self, summary) -> Option<NativeResumeSpec>`
     - Return `Some(...)` **only** if CueMesh natively executes resuming `external_id`
       through the upstream client's own CLI or ACP server.
     - Never write directly to third-party `.jsonl` or `.db` files.

2. **Register the provider** inside `ExternalProviderRegistry::default_registry()`:
   - Do not add provider-specific branches in HTTP route handlers or MCP tool handlers.

3. **Update Documentation & Desktop Icon Map**:
   - Add a row to the provider table in [External Session Federation](../../docs/external-session-federation.md).
   - Ensure the `icon_id` maps to a brand mark in the desktop client's `ExternalSourceIcon`
     component so the sidebar and `@` mention pills display the client's native logo.

4. **Verify Contract Tests**:
   ```bash
   cargo test -p cuemesh-server external_sessions::tests
   python scripts/check_skills.py
   ```
   All registered providers must pass the registry conformance tests:
   - Unique canonical `id` and non-overlapping `aliases`
   - Non-empty `display_name` and `icon_id`
   - Zero panics and empty results when scanning an empty temporary home directory
   - Bounded digest output within `max_chars`
   - Accurate `resolve_continue_mode` routing (`resume` only when target backend matches
     source and `can_native_resume` is true; `fork` otherwise)

## Example Provider Registration Skeleton

```rust
struct ExampleProvider;

impl ExternalSessionProvider for ExampleProvider {
    fn descriptor(&self) -> ProviderDescriptor {
        ProviderDescriptor {
            id: "example-cli",
            aliases: &["example"],
            display_name: "Example CLI",
            icon_id: "Example",
            data_roots: &[".example/sessions"],
            capabilities: ProviderCapabilities {
                can_list: true,
                can_read: true,
                can_search: true,
                can_digest: true,
                can_native_resume: true,
                can_fork: true,
                native_resume_mode: NativeResumeMode::CliResume,
            },
        }
    }

    fn list_sessions(&self, home: &Path, limit: usize) -> Vec<FederatedSessionSummary> {
        // Bounded head+tail read-only scan under home.join(".example/sessions")
        let _ = (home, limit);
        Vec::new()
    }

    fn read_session(
        &self,
        home: &Path,
        external_id: &str,
        file_path_hint: Option<&str>,
    ) -> Option<(FederatedSessionSummary, Vec<FederatedMessage>)> {
        let _ = (home, external_id, file_path_hint);
        None
    }

    fn native_resume_spec(&self, summary: &FederatedSessionSummary) -> Option<NativeResumeSpec> {
        Some(NativeResumeSpec {
            mode: NativeResumeMode::CliResume,
            command: format!("example --resume {}", summary.external_id),
            protocol: "cli-resume",
            bidirectional: true,
        })
    }
}
```
