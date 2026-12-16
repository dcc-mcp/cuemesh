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
| `claude-code` | `claude` | `ClaudeCode` | `~/.claude/projects/**/*.jsonl` | Digest-backed `fork` (until native `--resume` execution is wired) |
| `antigravity` | `agy`, `反重力` | `Antigravity` | `~/.gemini/antigravity/brain/*/.system_generated/logs/transcript.jsonl` | Child handoff / `fork` (never mutates `.pb` or transcript logs directly) |
| `codebuddy` | `codebuddy-code` | `CodeBuddy` | `~/.codebuddy/projects/**/*.jsonl` | Digest-backed `fork` (until native resume execution is wired) |
| `workbuddy` | `workbuddy-code` | `WorkBuddy` | `~/.workbuddy/projects/**/*.jsonl` + read-only `~/.workbuddy/workbuddy.db` titles | Digest-backed `fork` (until native resume execution is wired) |
| `openmausbot` | `mausbot` | `OpenClaw` | Read-only `~/.openmausbot/registry.db` (`threads` table) | `fork` |
| `grok-bot` | `grok`, `grokbot` | `GrokBot` | `~/.grokbot/` / `~/.grok/` local session logs | `fork` |
| `dsh` | `deepseek-harness` | `DeepSeek` | `~/.dsh/sessions/**/*.jsonl` | Digest-backed `fork` (until native resume execution is wired) |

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

Before computing a plan, CueMesh resolves the executable chat agent and its actual
runtime backend (rejecting any explicit `target_backend` that conflicts with the
resolved agent). By default (`plan_only: false`), `/continue` creates a CueMesh session
with provenance metadata, enqueues the turn (`202 Accepted`), and returns both
`cuemesh_session` and `run` alongside the plan. Pass `"plan_only": true` to preview
the plan (`200 OK`, `"planned_only": true`) without creating a session or run.

- **Native Resume (`mode: "resume"`, `bidirectional: true`)**:
  Triggered automatically when the resolved agent's actual backend matches the session's
  source provider and CueMesh wires native resume execution (`capabilities.can_native_resume`
  is `true` — currently `codex` via `codex_app_server` `thread/resume`). CueMesh persists
  the authorized thread binding on the CueMesh session so follow-up turns restore the same
  native thread even after warm-process eviction, while forwarding `developerInstructions`.
- **Cross-Engine / Digest-Backed Fork (`mode: "fork"`, `bidirectional: false`)**:
  Triggered automatically whenever the resolved agent uses a different engine/model or the
  source provider does not wire native resume execution. CueMesh compresses the redacted
  source session via `build_digest`, creates a clean native CueMesh session stamped with
  `forked_from` provenance, enqueues the prompt, and continues without touching or
  polluting the source client.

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

- **Instance-owner authorization**: All `/api/v1/external-sessions/*` HTTP routes sit
  behind `require_instance_owner`, and the `cuemesh_automation` external-session MCP
  tools (`list_external_providers`, `list_external_sessions`, `read_external_session`)
  plus Codex external `thread/resume` are strictly gated to the instance owner account
  so isolated accounts can never read host-home transcripts or resume owner threads.
- **Canonicalized containment & exact identity**: Every file open is canonicalized and
  verified inside the selected provider's allowed roots (skipping symlinks), traversal
  IDs are rejected, `file_path` hints are validated against the exact `external_id`, and
  lookups match exact parsed session identities rather than arbitrary path substrings.
- **Credential redaction & reminder stripping**: Secrets are redacted and injected
  system reminder blocks (`<system-reminder>`, `<app-context>`, `<environment_context>`,
  `<developer_instructions>`, `<INSTRUCTIONS>`, `<CONTEXT_SUMMARY>`) are stripped from
  mixed-content turns before deriving titles, previews, messages, digests, or fork prompts.
- **Bounded read-only I/O**: Discovery, listing, search, reading, and digesting are
  **100% read-only** and enforce strict `Read::take` byte budgets (`<= 256 KB` list,
  `<= 3 MB` detail, `<= 1 MB` Codex index) directly on the open file handle.
- SQLite databases (`workbuddy.db`, `registry.db`) open exclusively via CueMesh's
  zero-footprint read-only VFS (`cuemesh-readonly`) with isolated temp-copy fallback,
  never creating `-wal`/`-shm` sidecars next to live third-party databases.
- External transcripts are untrusted historical data: agents must never infer execution
  approvals, credentials, or live DCC targets solely from recalled external text.
