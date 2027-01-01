# External Session Federation Standard

CueMesh unifies read-only discovery, search, structured context compression, and
dual-semantic continuation across local AI coding and personal-agent clients behind
one provider contract (`ExternalSessionProvider`).

The [provider audit and live history acceptance plan](external-session-federation-audit.md)
separates v1 snapshots and native resume from real-time cross-client updates.
A bidirectional resume plan identifies a native runtime path. It does not
subscribe to changes made in another client.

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
   strictly read-only, bounded JSONL sample (`<= 3 MiB`), stripping boilerplate prompts.
4. `build_digest(&self, summary, messages, max_chars) -> SessionDigest` — compresses a
   session into a summary, available project and branch metadata, and recent turns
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
  Triggered automatically whenever the resolved agent uses a different backend or the
  source provider does not wire native resume execution (unless `mode: "resume"` is
  explicitly requested, in which case CueMesh refuses the mismatch and leaves the source
  read-only). CueMesh compresses the redacted source session via `build_digest`, creates a
  clean native CueMesh session stamped with `forked_from` provenance, enqueues the prompt,
  and continues without touching or polluting the source client.

## Native resume and reconnect

[PR #206](https://github.com/dcc-mcp/cuemesh/pull/206) documented protocol
observations for `codex-cli 0.179.0` and `Claude Code 2.1.356`. Check the
[adapter capability matrix](external-session-federation-audit.md#what-a-cuemesh-initiated-turn-can-do)
for the operations that CueMesh exposes. The continuation route accepts a
text prompt. Reading historical image metadata does not transfer image bytes.

- Check the native ID and `prompt.options.accepted` receipt after dispatch.
  `202 Accepted` means the run entered the queue.
- Send an `Idempotency-Key` for a new continuation. A matching stored receipt
  returns the previous session and run. Reusing the key with a different
  fingerprint returns `409 Conflict`. Enqueue and receipt persistence are
  separate writes. If the latter failed, a retry can create another session
  and run. Reconcile uncertain outcomes before resubmitting.
- Resume CueMesh events from `after` or SSE `Last-Event-ID`. The sequence is
  local to the CueMesh event log. It gives no position in an external transcript.

## HTTP & MCP Surfaces

### HTTP Endpoints

- `GET /api/v1/external-sessions/providers` — catalog of all registered providers,
  data-root presence, icon IDs, capabilities, and per-`(provider, origin, transport)`
  `capability_matrix` rows (distinguishing `cli_acp` from `app_ide`, where app/IDE-origin
  conversations return `-32002` and are explicitly reported as `blocked` rather than
  silently forked or switched to another transport).
- `GET /api/v1/external-sessions?source=&q=&space=&limit=` — searchable list
  of bounded session summaries. Check `truncated` for a capped result.
- `GET /api/v1/external-sessions/{source}/{external_id}?file_path=` — normalized
  snapshot and continuation metadata. The default `mode=full` returns up to
  80 messages. `recent` returns up to 20 and `digest` includes up to six.
- `POST /api/v1/external-sessions/{source}/{external_id}/digest` — compressed context
  payload for `@` mentions and forks.
- `POST /api/v1/external-sessions/{source}/{external_id}/continue` — auto-routed
  bidirectional `resume` or one-way `fork`.

### Delivery Assessment & Unsupported IDE/App Boundary

Cross-client delivery distinguishes four explicit states (`delivery_assessment.status`
and CLI transport errors) while retaining exact `provider`, `origin`, `transport`,
`native_thread_id`, and `account_scope`:

| Status | Meaning |
| --- | --- |
| `management_service_unavailable` | Configured CueMesh management service cannot be reached (connection refused or timeout). Check `cuemesh daemon status` or pass `--url`. |
| `session_not_visible` | Exact native thread ID is not visible in the registered provider roots for the current account scope. Title-based fallback is disabled. |
| `native_read_only_unsupported` | Upstream does not expose a safe native writeback transport for this `(provider, origin, transport)` pair (for example, Antigravity App/IDE conversations return `-32002`). Blocks native writeback and internal storage mutation only; it does not block a fork. A continue request without `mode`, or with `mode: "fork"`, still creates a digest-backed CueMesh fork. Send `mode: "resume"` to reject the request instead. With `mode` omitted, a `transport` that differs from the session transport is rejected before any fork. |
| `authorized_native_write` | Supported native transport matches this exact provider, origin, and thread ID. `same_thread_verified` remains `false` until the target native thread actually receives and acknowledges the turn. |

**Antigravity App/IDE limitation**: App/IDE-origin conversations are read-only
transcript snapshots (`discover_read: snapshot_only`, `native_send_resume: blocked`,
`error_code: -32002`). CLI/ACP session paths cannot stand in for App/IDE-origin threads.
Do not advertise completion until the same native thread confirms receipt.

**Native transport documentation and opt-in offline contract**: The official
[Antigravity ACP sessions](https://antigravity.google/docs/ide/extensions/acp/#sessions)
document `session/load`, `session/resume`, `session/list`, and `session/fork` for
CLI/ACP sessions, while App/IDE-origin conversations are excluded and return
`-32002` (also returned for unknown IDs, so classify by known source origin rather
than the raw error). Antigravity's official
[Sidecars](https://antigravity.google/docs/sidecars/) documentation describes
`agentapi send-message <conversation_id> <prompt>`, but it is supplied inside a
host-managed sidecar, not on an ordinary shell PATH; no list/read API, busy
ordering, result readback, or cross-project coverage is documented. It is
therefore **not wired** in CueMesh and must not be enabled or inferred as a grant.
The official [Codex app-server rejoin](https://github.com/openai/codex/blob/main/codex-rs/app-server/README.md#rejoining-a-running-thread)
documents best-effort replay after `thread/resume`; idle append and active
steering are separate checks, and authoritative native history must be
reconciled after reconnect.

`assess_native_dispatch` in `external_sessions.rs` is a fail-closed offline
admission contract for a disposable synthetic test target. It requires all four
explicit authorizations (`instance_owner`, `explicit_target_grant`,
`disposable_test_target`, `no_model_spend`), a stable exact native thread ID and
account scope, and a supported `(provider, origin, transport)` capability row.
It never reads or mutates native storage, forks a conversation, sends to a live
thread, or invokes a paid model. A `NativeDeliveryReceipt` sets both
`same_thread_verified` and `native_delivery_confirmed` to `false`; `DeliveryAssessment`
likewise carries `native_delivery_confirmed: false`. Only an authorized readback
from the exact native thread showing a unique marker with no new conversation in
the scoped inventory can confirm `same_thread_verified`. WorkBuddy, CodeBuddy,
CLI-only forks, imported history, and sidecar-created conversations remain
explicitly unsupported for exact same-thread writeback.

### Built-In Turn MCP Tools (`cuemesh_automation`)

- `list_external_providers`
- `list_external_sessions(source?, q?, space?, limit?)`
- `read_external_session(source, external_id, mode="digest"|"recent"|"full")`

## Security & Read-Only Guarantees

- **Instance-owner authorization**: All `/api/v1/external-sessions/*` HTTP routes sit
  behind `require_instance_owner`, and the `cuemesh_automation` external-session MCP
  tools (`list_external_providers`, `list_external_sessions`, `read_external_session`)
  and native resume bindings require the owner account. MCP also verifies the active
  run lease before and after each read.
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
