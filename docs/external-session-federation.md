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
| `claude-code` | `claude` | `ClaudeCode` | `~/.claude/projects/**/*.jsonl` | Same-source: bidirectional `--resume` (`claude-cli:--resume`); cross-engine: `fork` |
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
  is `true` — currently `codex` via `codex_app_server` `thread/resume` and `claude-code`
  via `claude --resume`). CueMesh persists the source-tagged, owner-scoped thread binding on
  the CueMesh session so follow-up turns restore the same native session even after
  warm-process eviction, omits unmodified `cwd`/`sandbox`/`approvalPolicy`/`model`/`effort`
  overrides so native defaults are preserved (except when an agent profile configures a
  default model or an explicit worktree/`cwd` override is bound), and rejects provider
  mismatches explicitly instead of silently forking.
- **Cross-Engine / Digest-Backed Fork (`mode: "fork"`, `bidirectional: false`)**:
  Triggered automatically whenever the resolved agent uses a different engine/model or the
  source provider does not wire native resume execution (unless `mode: "resume"` is
  explicitly requested, in which case CueMesh refuses the mismatch and leaves the source
  read-only). CueMesh compresses the redacted source session via `build_digest`, creates a
  clean native CueMesh session stamped with `forked_from` provenance, enqueues the prompt,
  and continues without touching or polluting the source client.

## Verified Protocol Capability Matrix (`codex-cli 0.179.0` vs `Claude Code 2.1.356`)

| Capability | Codex (`codex app-server`) | Claude Code (`claude` CLI) | Notes |
| --- | --- | --- | --- |
| Native session / turn IDs | `thread.id` + `turn.id` (from `thread/resume`, `turn/start`) | `session_id` (from `system/init`, `result`, `.jsonl` `sessionId`) | Preserved end-to-end; never synthesized on resume |
| Read-only discovery & cite | `~/.codex/sessions/**/*.jsonl` + `session_index.jsonl` (also RPC `thread/list`, `thread/read`, `thread/turns/list`) | `~/.claude/projects/**/*.jsonl` (no stateless read-only RPC without spawning CLI) | Strictly read-only, bounded I/O, zero model execution |
| Text + image input & read | `turn/start` `input`: `text`, `image` (`data:`/`url`/`fileId`), `localImage`; JSONL reads preserve image attachment metadata | `stream-json` `user` blocks: `text`, base64 `image`; JSONL reads preserve image attachment metadata | Base64 payloads are never echoed into digest text |
| Live streaming events | JSON-RPC notifications (`turn/*`, `thread/tokenUsage/updated`, approvals) -> CueMesh SSE (`seq` cursor) | `--input-format stream-json --output-format stream-json --include-partial-messages` -> CueMesh SSE (`seq` cursor) | Client reconnects via `after` / `Last-Event-ID` |
| Native bidirectional resume | `thread/resume` (`required: ["threadId"]`; optional override fields omitted when unset) | `--resume <session-id>` without `--no-session-persistence` (optional `--replay-user-messages` supported by CLI) | Mismatched `external_resume.source` fails closed |
| Parameter fidelity & readback | `thread/resume` returns effective `model`, `reasoningEffort`, `cwd`, `sandbox`, `approvalPolicy`; emitted via `prompt.options.accepted` | `system/init` returns effective `session_id`, `model`, `cwd`, `permissionMode`; emitted via `prompt.options.accepted` | Unmodified parameters are omitted on resume |
| Mid-turn steering & cancel | `turn/steer` + `turn/interrupt` | `priority: "next"` user frame on stdin + process termination | Scoped to active turn/session |
| Tool results / diffs / approvals | Streamed tool receipts, diffs, and interactive approval RPCs | Streamed `tool_use`/`tool_result` receipts and `--permission-mode` / `--permission-prompts` | Approvals remain owner-scoped |
| Reconnect idempotency | `Idempotency-Key` continuation ledger + SQLite `enqueue_task` fingerprint + SSE `seq` cursor | Same | Replayed requests return existing session & run when ledger commit succeeds; if a post-enqueue ledger write fails, a retry may create a new session and run |
| Known gaps | `localAudio` / realtime notifications exist in upstream schema but are out of scope for this slice | No separate read-only session-list daemon RPC; `session_id` verified against `system/init` & `result`; auto-discovered `claude-code` keeps `--tools ""` by default | `cursor` stays unregistered until a verified storage contract exists |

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
