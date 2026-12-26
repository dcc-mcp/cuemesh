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

## Endpoints and invariants

All routes sit behind the existing authentication middleware and reuse
`require_human_approval_actor` for owner-scoped mutations:

- `GET /api/v1/sessions/{id}/policy`: return `desired`, `configured`, `effective`, `sync_state`, `proven_callable`, `revoked`, `revision`, `last_receipt`, and `capabilities`.
- `PUT /api/v1/sessions/{id}/policy`: requires owner principal, matching path/body `session_id` (if supplied), and `expected_revision` (returns `409 Conflict` on stale revision). Validates provider compatibility and writes a `session.policy.updated` receipt.
- `POST /api/v1/sessions/{id}/policy/revoke`: requires owner principal and `expected_revision`. Marks the session policy `revoked`, emits `session.policy.revoked`, and blocks new turn admission and execution until a fresh policy is confirmed.

## Readback verification and broadening guard

When an explicit policy is sent to Codex or Claude CLI:

1. A missing, unrecognized, or mismatched authoritative readback aborts the turn before execution proceeds.
2. Any silent broadening (for example `read-only` -> `danger-full-access`, `on-request` -> `never`, or `plan` -> `bypassPermissions`) terminates the process, records `prompt.policy.rejected` and `session.policy.rejected`, and sets `proven_callable` to `false`.
3. On native resume without an explicit override, the runtime's reported policy is persisted back into the session policy store as the authoritative `effective` state (`session.policy.synced`) so Desktop and other clients reflect the real native setting.
