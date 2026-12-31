# Personal Assistant Policy & Multi-Surface Service Contract (Phase 1)

This document defines the **Phase 1** design contract for reusing CueMesh's
personal assistant policy and multi-surface orchestration capabilities across
thin clients without duplicating execution state, schedulers, event buses, or
agent loops.

## Architecture Direction

- **Rust-first, zero mandatory Node.js**: Standalone personal deployments build
  directly on `cuemesh-core`, `cuemesh-server`, and `cuemesh-persist`. None of
  the Rust workspace crates invoke `node`, `npm`, or `npx`; Node.js tooling is
  confined to optional web UIs and end-to-end test harnesses.
- **No second agent loop**: CueMesh remains the single authority for runs,
  leases, idempotency receipts, user task journals, schedules, notifications,
  and memory provenance.
- **Optional policy extensions**: A policy extension may be implemented in
  another language behind the existing extension contract, while standalone
  deployments that do not connect cloud apps remain pure Rust.
- **Phase 1 boundary**: This phase delivers this specification and a local
  deterministic two-client contract fixture
  (`crates/cuemesh-server/tests/personal_service_contract.rs`). It does not
  modify existing `personal/`, `user_tasks/`, `notification.rs`,
  `scheduler.rs`, or `surface_bridge.rs` modules and does not extract a new
  repository.

## Ownership Audit & Reuse Inventory (`main` @ `715a593`)

Existing personal assistant capabilities are audited for ownership and reused
in place rather than copied:

| Capability | Existing Authoritative Module(s) | Contract Role |
| --- | --- | --- |
| Personal HTTP surface (owner-guarded) | `crates/cuemesh-server/src/personal/{mod,lanes,autonomy_api,scheduler,script_watcher,watcher_api,memory_api,context,types,workspace,vault,connectors,installation_store,github,wecom,wechat,ecosystem}.rs` | Entry points for runs, schedules, autonomy tasks, watchers, memory, and integrations behind `require_personal_owner`. |
| Unified text & voice task journal | `crates/cuemesh-server/src/user_tasks/{mod,api,admission,automation,recovery,buddy}.rs` | Shared `user_task_id` / `userTaskId`, aliases, revisioned edits, and atomic idempotency receipts across `POST /api/v1/personal/{id}/runs`, `POST /api/v1/sessions/{id}/runs`, `POST /api/v1/live/sessions/{call}/utterances`, and `/api/v1/user-tasks/*`. |
| Notification & quiet-hour policy | `crates/cuemesh-core/src/notification.rs`, `crates/cuemesh-server/src/notification.rs` | `NotificationPolicy` (`always`, `silent`, `on_condition`) paired with `ProactiveConfig` quiet hours; suppresses non-matching inbox noise without hiding transcripts or approval/input requests. |
| Memory scope & provenance | `crates/cuemesh-server/src/memory_provider.rs`, `crates/cuemesh-server/src/personal/memory_api.rs`, `crates/cuemesh-server/src/personal/memory_api/desktop.rs` | Supports L0 facts with `source_event_id` provenance, `supersedes` correction/invalidation, and `forget` deletion. |
| Local credential vault | `crates/cuemesh-server/src/personal/vault.rs` | Authenticated local AES-256-CBC + HMAC-SHA256 (`enc_v1:`) credential storage; never exposed to thin clients. |

### Layer & Boundary Constraints

- Within `crates/cuemesh-server`, `personal` is classified as `adapter` (see
  [Server Layer Boundaries](server-layer-boundaries.md)). Future service/SDK
  seams must not introduce undeclared `core -> adapter` or `adapter -> adapter`
  edges.
- Host-direct desktop trust boundaries (`user_tasks/buddy/`,
  `personal/memory_api/desktop.rs`, `surface_bridge.rs`), extension SDK
  contracts, node-level app registries, and shared connector/vault modules stay
  read-only during Phase 1 so parallel efforts remain conflict-free.

## Multi-Surface Service Contract

All paths below are relative to `/api/v1` and operate on the authenticated
owner/account store. Request bodies never select a target account.

### 1. Explicit Identity, Client Binding & Revocation

- Account-local personal routes (`timeline`, `runs`, `lanes`, `steer`,
  `schedules`, `autonomy/tasks`, `proactive`, `memory`, `identity`, `compact`,
  `episodes`, and `traces`) are protected by `require_personal_account` and
  extract `ScopedState` so every read, write, and background tick stays bound
  to the verified principal's `AccountScope` (ADR 0008).
  - Instance owner tokens (`roles` containing `"owner"`) continue to access
    the default local scope via `require_instance_owner`.
  - Isolated account bearer tokens (`cm_acct_<id>_<secret>`) are authorized
    for their own account only when `subject_id` and `tenant_id` match the
    resolved `AccountScope` and `scopes` include `account:read` (for `GET` /
    `HEAD`) or `account:write` (for mutations). Request bodies and path agent
    IDs never select a target account.
- Host-level personal routes (`projects`, `watchers`, `wecom`, `wechat`,
  `github`, `ecosystem`) and `/api/v1/accounts` administration endpoints remain
  strictly owner-only (`require_personal_owner` / `require_owner`).
- Missing, malformed, or revoked credentials are rejected with `401 Unauthorized`
  before mutating runs, schedules, or memory. Insufficient scope returns
  `403 Forbidden`.
- Thin clients authenticate independently and never share local vault secrets
  or bypass owner authorization.

### 2. Shared `user_task_id`, Disconnected Client & Resumed Receipt

- Client A submits a task via `POST /personal/{agent}/runs` with an
  `Idempotency-Key` and optional `user_task` hint (for example
  `{"intent":"new","alias":"A","summary":"Prepare handoff"}`).
- The response returns both `run_id` (or execution ID) and `user_task_id`.
  Registration, the queued run, the idempotency receipt, and the request link
  commit atomically.
- If Client A disconnects immediately after submission, Client B can connect
  with its own client handle and read the authoritative state via:
  - `GET /user-tasks/{user_task_id}` (task journal, status, revision, linked
    runs)
  - `GET /runs/{run_id}` (execution status and final output)
- Replaying the same `Idempotency-Key` from Client B returns the original
  receipt and does **not** enqueue a duplicate run.
- Submitting a follow-up with `user_task: {"intent":"resume","target_id":"..."}`
  and a fresh `Idempotency-Key` continues an **open** `user_task_id`. On an
  already-completed task, `intent: "resume"` returns `409 Conflict` and clients
  must send `intent: "reopen"` explicitly to continue the same `user_task_id`.

### 3. Policy vs. Execution Decoupling

- **Schedule pause / disable**: Saving a schedule via
  `POST /personal/{agent}/schedules` with `"enabled": false` persists the
  definition while ensuring scheduler ticks do not dispatch runs for it.
- **Silent notification policy**: Submitting a run with
  `"notification": "silent"` records messages, events, and receipts in history
  while keeping the inbox unread surface untouched on successful completion.
  Failures and explicit approval/input requests remain visible as defined in
  [Background Notification Policy](notification-policy.md).
- **Memory provenance, correction & deletion**:
  - `POST /personal/{agent}/memory/update` with `action: "remember"` and
    `source_event_id` attaches an immutable provenance reference (`ref:<id>`).
  - Updating a fact with `supersedes` invalidates the older matching entry and
    reports `invalidated > 0`.
  - Calling `action: "forget"` removes matching entries and reports
    `removed > 0`.

## Migration Plan & Repository Extraction Gate

1. **Phase 1 (Current)**: Publish this contract and verify all core invariants
   through a deterministic, credential-free, loopback two-client test fixture
   against the live CueMesh HTTP router.
2. **Phase 2 (Deferred until shared-module coordination)**: Serialize any
   refactoring inside shared `personal/` modules (vault, connectors,
   installation store) with ongoing neutral connector-provider work. Retire
   layer baseline exceptions incrementally when introducing narrower Rust
   service traits.
3. **Repository Extraction Gate**: Do **not** extract a standalone repository
   until **at least two real consumers** integrate against the Rust-first
   contract and validate that it stays decoupled from CueMesh internals.

## Local Verification

The Phase 1 contract fixture uses a disposable SQLite store, an ephemeral owner
bearer token, and a synthetic loopback chat-completions endpoint. It requires
no real personal data, credentials, paid model calls, or Node.js runtime:

```sh
vx cargo test --locked --offline -p cuemesh-server --test personal_service_contract
vx python scripts/check_server_layers.py
vx python scripts/check_crate_boundaries.py
```
