# External Session Federation Standard

CueMesh unifies read-only discovery, search, structured context compression, and
dual-semantic continuation across local AI coding and personal-agent clients behind
one provider contract (`ExternalSessionProvider`).

## Why a Single Contract

Without a strict provider interface, desktop UIs, web consoles, mobile views, and
autonomous agents each reinvent ad-hoc file scanners and silently diverge whenever
a new client (such as WorkBuddy Code, CodeBuddy, OpenMausBot, Grok Bot, or DeepSeek
Harness) is added.

Putting the federation contract inside `cuemesh-server` gives every surface the same
capabilities automatically:

- **HTTP REST API** for Desktop / Web / Mobile / Embedded DCC panels
- **Built-in Turn MCP Tools** (`cuemesh_automation`: `list_external_providers`,
  `list_external_sessions`, `read_external_session`) so agents can recall prior
  discussions across other local tools autonomously
- **Compile-time & test-time conformance** via `ExternalSessionProvider` and
  `ExternalProviderRegistry`

## Registered Providers

| Canonical ID | Aliases | Icon ID (`@lobehub/icons`) | Local Read-Only Storage | Continuation Semantics |
| --- | --- | --- | --- | --- |
| `codex` | `openai-codex` | `Codex` | `~/.codex/sessions/**/*.jsonl`, `~/.codex/session_index.jsonl` | Same-source: bidirectional `thread/resume` (`codex app-server`); cross-engine: `fork` |
| `claude-code` | `claude` | `ClaudeCode` | `~/.claude/projects/**/*.jsonl` | Same-source: bidirectional `claude --resume <id>`; cross-engine: `fork` |
| `antigravity` | `agy`, `反重力` | `Antigravity` | `~/.gemini/antigravity/brain/*/.system_generated/logs/transcript.jsonl` | Child handoff / `fork` (never mutates `.pb` or transcript logs directly) |
| `codebuddy` | `codebuddy-code` | `CodeBuddy` | `~/.codebuddy/projects/**/*.jsonl` | Same-source: `codebuddy --resume <id>`; cross-engine: `fork` |
| `workbuddy` | `workbuddy-code` | `WorkBuddy` | `~/.workbuddy/projects/**/*.jsonl` + read-only `~/.workbuddy/workbuddy.db` titles | Same-source: `codebuddy --resume <id>` / WorkBuddy CLI; cross-engine: `fork` |
| `openmausbot` | `mausbot` | `OpenClaw` | Read-only `~/.openmausbot/registry.db` (`threads` table) | `fork` |
| `grok-bot` | `grok`, `grokbot` | `GrokBot` | `~/.grokbot/` / `~/.grok/` local session logs | `fork` |
| `dsh` | `deepseek-harness` | `DeepSeek` | `~/.dsh/sessions/**/*.jsonl` | Same-source: `dsh --resume <id>`; cross-engine: `fork` |

## Required Trait Methods

Every provider in `crates/cuemesh-server/src/external_sessions.rs` implements
`ExternalSessionProvider`:

1. `descriptor(&self) -> ProviderDescriptor` — canonical ID, aliases, display name,
   official `icon_id`, data roots, and explicit `ProviderCapabilities`.
2. `list_sessions(&self, home: &Path, limit: usize) -> Vec<FederatedSessionSummary>` —
   strictly read-only, bounded head+tail I/O (`<= 256 KB` per file) so large transcripts
   never stall listing.
3. `read_session(&self, home: &Path, external_id: &str, file_path_hint: Option<&str>)` —
   strictly read-only, bounded tail read (`<= 3 MB`), stripping boilerplate prompts.
4. `build_digest(&self, summary, messages, max_chars) -> SessionDigest` — compresses a
   session into goal/summary, key decisions, referenced repo/branch, and recent turns
   for `@` mentions and cross-engine forks.
5. `native_resume_spec(&self, summary) -> Option<NativeResumeSpec>` — declares how to
   bidirectionally resume via the upstream client's own runtime (never by direct file
   mutation).

## Dual-Semantic Continuation (`POST /api/v1/external-sessions/{source}/{external_id}/continue`)

- **Native Resume (`mode: "resume"`, `bidirectional: true`)**:
  Triggered automatically when `target_backend` matches the session's source provider
  and `capabilities.can_native_resume` is `true` (e.g., Codex session continued with
  Codex via `codex_app_server` `thread/resume`, or Claude Code session continued with
  Claude via `--resume`). Upstream client state stays synchronized so the user can
  switch back to the original app seamlessly.
- **Cross-Engine Fork (`mode: "fork"`, `bidirectional: false`)**:
  Triggered automatically whenever the user chooses a different engine/model or the
  source provider is read-only. CueMesh compresses the source session via `build_digest`,
  creates a clean native CueMesh session stamped with `forked_from` provenance, and
  continues without touching or polluting the source client.

## HTTP & MCP Surfaces

### HTTP Endpoints

- `GET /api/v1/external-sessions/providers` — catalog of all registered providers,
  live availability, icon IDs, and capabilities.
- `GET /api/v1/external-sessions?source=&q=&space=&limit=` — cached, searchable list
  across all registered providers.
- `GET /api/v1/external-sessions/{source}/{external_id}?file_path=` — normalized full
  transcript + resolved space/branch + continuation metadata.
- `POST /api/v1/external-sessions/{source}/{external_id}/digest` — compressed context
  payload for `@` mentions and forks.
- `POST /api/v1/external-sessions/{source}/{external_id}/continue` — auto-routed
  bidirectional `resume` or one-way `fork`.

### Built-In Turn MCP Tools (`cuemesh_automation`)

- `list_external_providers`
- `list_external_sessions(source?, q?, space?, limit?)`
- `read_external_session(source, external_id, mode="digest"|"recent"|"full")`

## Security & Read-Only Guarantees

- Discovery, listing, search, reading, and digesting are **100% read-only**.
- SQLite databases (`workbuddy.db`, `registry.db`) open exclusively via CueMesh's
  zero-footprint read-only VFS (`cuemesh-readonly`) with isolated temp-copy fallback,
  never creating `-wal`/`-shm` sidecars next to live third-party databases.
- External transcripts are untrusted historical data: agents must never infer execution
  approvals, credentials, or live DCC targets solely from recalled external text.
