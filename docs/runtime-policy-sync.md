# Bidirectional runtime policy synchronization

A UI toggle or saved option alone is never evidence that a runtime applied a
permission or approval policy. This document defines CueMesh's provider-aware
policy contract for mapping, verifying, reading back, and revoking session
policies across runtimes.

## Policy synchronization states

| State | Meaning |
| --- | --- |
| `declared` | No confirmed policy has been observed from the runtime yet. |
| `configured` | Validated and stored at a specific `revision`, awaiting runtime verification. |
| `effective` | Runtime reported an authoritative effective policy matching the request (or synced natively). `proven_callable` becomes `true` only after a clean turn completes under that revision. |
| `pending` | A change is awaiting confirmation. |
| `drift` | Runtime omitted an expected authoritative readback or returned a narrower/different value than explicitly requested. |
| `rejected` | Runtime broadened an explicitly requested policy, returned an unrecognized value, or rejected a write. |
| `revoked` | The grant was revoked by an owner; new execution is blocked (`409 Conflict`) until a fresh policy is explicitly confirmed. |
| `unsupported` | The provider does not expose verifiable native policy enforcement or readback. |

## Provider-aware mapping and fail-closed defaults

- **Codex app-server (`codex-app-server`)**:
  - `sandbox` allowlist: `read-only`, `workspace-write`, `danger-full-access`.
  - `approval_policy` allowlist: `untrusted`, `on-failure`, `on-request`, `never`.
  - Canonical `permission_mode` mapping: `read-only`/`plan` -> `("read-only", "on-request")`; `approval`/`default`/`workspace-write`/`acceptEdits` -> `("workspace-write", "on-request")`; `auto`/`danger-full-access`/`bypassPermissions` -> `("danger-full-access", "never")`.
  - Fail-closed defaults when omitted on fresh `thread/start`: `sandbox = "read-only"` and `approval_policy = "on-request"`.
  - Native readback normalizes both string and `{ "type": ... }` shapes from `thread/start` and `thread/resume`.
- **Claude CLI (`claude-cli`)**:
  - `permission_mode` allowlist: `default`, `acceptEdits`, `plan`, `bypassPermissions` (with canonical aliases `approval`, `workspace-write`, `read-only`, `auto`, `danger-full-access`).
  - Explicit `sandbox` and `approval_policy` overrides are rejected rather than silently ignored.
  - Native readback reads `permissionMode` and `model` from the `system/init` frame.
- **Generic ACP / Model API**:
  - Report `can_apply_sandbox: false`, `can_readback_native: false`, and `sync_state: "unsupported"` so clients never treat a generic setting as verified runtime enforcement.

## Local preferences and session decisions

An eligible local owner can read `native_default` on the session policy route.
It projects only permission values from the active Codex profile or Claude CLI
user settings. The states are `configured`, `unset`, `unsupported` and
`unavailable`. An absent projection gives no evidence about local settings.
Only `unset` indicates that no explicit preference was found. Clients may
initialize a fresh local chat after checking the revision and provider
capabilities. A saved session policy takes precedence over the preference.

Hosts enroll the exact native provider and executable for elevated turns.
Only the private foreground route can configure unrestricted access or submit
an individually confirmed text request on a guarded host. A preference,
public HTTP request, scheduled job or resumed thread cannot supply the proof.

Read pending actions from `GET /api/v1/sessions/{session_id}/approvals`.
Use the outer callback ID in `POST /api/v1/runs/{run_id}/approvals/{approval_id}`
with `session_id` and the advertised `option_id`. The nested native approval
ID identifies a provider callback and may be absent. Verify all four IDs,
`status = resolved` and `control.outcome = resolved` before clearing the card.
On an uncertain result, refresh the original session before another decision.

For native commands, offer `acceptForSession` only when the command is
identified, the option is present and `command_execution.session_scope` is
`native_thread`. A grant lasts only for that active native thread. A policy
save, idle eviction, restart or changed launch contract can require fresh
approval. Reusable interactive threads register the tool catalog through
the app-server dynamic tool protocol. Each invocation still checks the
current thread, turn, call ID, tool and active run lease.

When the provider offers a single approval without a native session choice,
a verified local chat can offer `allowCommandForSession` with
`session_scope = cuemesh_command`. Only a session-bound owner decision can
create this grant. The adapter keeps an in-memory fingerprint of the exact
command, directory, environment and request parameters. It sends a one-shot
approval each time and records `prompt.approval.reused` on a match. It never
applies a persistent policy amendment. Changes of command, directory, policy
or native thread invalidate the grant. Network requests, additional
permissions, retries, live calls and scheduled work are ineligible.

Local `agy acp` and WorkBuddy Code advertise `permission_provider` on their
command entrypoints. Keep the ACP transport and model controls separate from
this field. The respective edit modes are `accept-edits` and `acceptEdits`.
The `auto` mode belongs to that provider and does not attest a workspace
sandbox. Managed clients change permissions through the revisioned policy
route. CueMesh checks the live selector and the returned value before sending
the prompt. A rejected change blocks dispatch. Antigravity full access is
launch-only and never reported as a verified ACP mode. WorkBuddy HTTP,
enterprise and cloud connections do not inherit a local CLI grant.

Local owners can read `GET /api/v1/agents/{id}/model-catalog` for display.
An optional `refresh=true` requests fresh discovery. This route never
creates a CueMesh conversation. The session's own options and mutation
receipt remain authoritative. An idle session can refresh its option list
with `GET /api/v1/sessions/{id}/acp-options?refresh=true`. A preview must
never be used to send a prompt or transfer permissions between conversations.
Use `agent_id` on the agents and runtimes list routes to check just the
selected registration. A filtered response does not replace the full roster.

## Endpoints and invariants

All routes sit behind the existing authentication middleware and reuse
`require_human_approval_actor` for owner-scoped mutations:

- `GET /api/v1/sessions/{id}/policy`: return `desired`, `configured`, `effective`, `sync_state`, `proven_callable`, `revoked`, `revision`, `last_receipt`, and `capabilities`. Accepts optional `?account_id=<id>` for owner-authorized reads of isolated account sessions (resolved via `owner_approval_scope`); isolated account tokens stay locked to their own scope.
- `PUT /api/v1/sessions/{id}/policy`: requires owner principal, optional `account_id` to target an isolated account scope (resolved through `owner_approval_scope`), matching path/body `session_id` (if supplied), and `expected_revision` (returns `409 Conflict` on stale revision). Validates provider compatibility, replaces the stored snapshot atomically (clearing removed fields and prior errors), and writes a `session.policy.updated` receipt. `model` and `effort` are currently rejected on `/policy` until synchronized end-to-end (configure them via `/acp-options` or per-turn run options).
- `POST /api/v1/sessions/{id}/policy/revoke`: requires owner principal, optional `account_id`, and `expected_revision`. Rejected with `400 Bad Request` on providers without managed policy readback/re-confirmation (`generic-acp`, `model-api`) so sessions can never become permanently locked. On managed providers (`codex-app-server`, `claude-cli`), marks the session policy `revoked`, emits `session.policy.revoked`, allows existing idempotent key replay receipts while blocking new run creation, and fails queued tasks terminally at `work_attempt` (without entering `retry_wait`) until a fresh policy is confirmed.

## Readback verification and broadening guard

When an explicit policy is sent to Codex or Claude CLI:

1. A missing, unrecognized, or mismatched authoritative readback aborts the turn before execution proceeds (for Claude CLI `stream-json`, the prompt frame is sent before `system/init` is emitted, so CueMesh terminates the process immediately upon `system/init` mismatch/broadening or upon a successful `result` lacking `system/init`).
2. Any silent broadening (for example `read-only` -> `danger-full-access`, `on-request` -> `never`, or `plan` -> `bypassPermissions`) terminates the process, records `prompt.policy.rejected` and `session.policy.rejected`, and sets `proven_callable` to `false`.
3. On native resume/init without an explicit override, the runtime's reported policy is persisted back into the session policy store as the authoritative `effective` state (`session.policy.synced`) only when at least one authoritative permission field was actually reported (`sandbox`/`approvalPolicy` for Codex, `permissionMode` for Claude); empty readbacks never synthesize `effective` or `proven_callable`. Single-turn `RunOptions` overrides record `effective` evidence only and are never promoted into persistent session `configured` defaults.
4. Readback commits enforce strict optional revision matching (including `None` vs `Some(_)`) so a stale turn cannot adopt or mark `proven_callable` on a newer concurrent policy revision. Codex resolves its `EffectivePolicyPlan` once per turn and shares it between `ReceiptSink` and execution to prevent TOCTOU drift.

## Verification scope

Automated conformance tests in this repository cover provider mapping, fail-closed defaults, mock Codex/Claude bidirectional readback, broadening/missing-init rejection, stale-revision CAS, owner/isolated-account auth scoping, dispatch-time revocation blocking, and approval replay prevention. Embedded client SDK E2E and live isolated Windows Codex/Claude runtime QA are tracked separately from these deterministic mock-runtime tests.
