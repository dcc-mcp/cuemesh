# ADR 0010 — Scheduling boundaries inside the server

**Status** Proposed for #191

## Context

The scheduler, protocol implementations and routes ship in one process.
The crate dependency check allows the server to compose all libraries. It
cannot detect a queue decision that starts depending on one runtime or a
channel connector that imports its neighbor.

## Decision

Keep the single-process host and the current store. Make the scheduler the
owner of the decisions and define the interfaces it needs in
[`scheduling.rs`](../../crates/cuemesh-server/src/scheduling.rs). Register
implementations in [`scheduling_host.rs`](../../crates/cuemesh-server/src/scheduling_host.rs)
and at the service entry points in `lib.rs`.

```text
                 assembly (AppState, routes, registries)
                   | supplies ports and binds targets
                   v
     admission -> queue -> lease -> attempt -> durable outcome
                                     |                |
                              Runtime / Node    ReplyChannel
                                     ^                ^
                              implementations supplied by the host
```

The [module inventory](../../scripts/server_layers.toml) is authoritative.
Each module has one owner.

| Layer | Responsibilities |
| --- | --- |
| Core | `scheduler` owns lane capacity, claims and recovery. `conversations` owns admission, run state, lineage, cancellation, heartbeats and settlement. `turn_admission`, `steer`, `run_approvals`, `turn_timeouts`, `session_provenance`, `handoff`, `runtime_fallback` and `rate_limit_hold` define policy. `bots`, `workflows`, `user_schedules`, `personal::lanes` and `personal::reply` coordinate work. `task_workspace` and `worktree_reclaim` own task workspace lifecycle. `scheduling` defines the ports and delivery policy. |
| Adapters | One group per integration, including runtime protocols, execution nodes, DCC Buddy host integration, channels, sync and relay transports. An adapter can use its own helpers, core contracts and shared data. It cannot select another adapter. |
| Assembly | The host composes adapters and account-scoped services. This includes the HTTP entry points, discovery, runtime and option registries, feature coordinators and test hosts. Shared services such as `accounts` supply account-private resources. Memory, learning and UI execution remain outside scheduling. |

### What crosses a boundary

- `PromptTarget` describes manifest capabilities and validates the effective
  options used by both admission and fallback. It runs without launching a
  provider. `Runtime` supplies live-input capability, workspace preparation,
  prompt execution and invalidation. Each call receives the *current*
  account scope. The port table holds no account or session handles. For
  workspace-capable runtimes the session binding wins over an active project,
  which wins over the runtime default. The host rechecks the original coding
  grant and target before preparing a task worktree. The host-side
  `task_checkpoints::validation` binds the effective directory, runtime
  and policy on each claim. It validates an explicit rewind against those
  bindings before the first external effect.
- At admission the host records the [deployment contract](../deployment-contract.md)
  for each eligible runtime. On each claim, including a rewind, the host
  compares the selected snapshot with current grants and the live target.
  The attempt uses the admitted device and resource ceiling. The host
  checks resume and execution paths inside that account's workspace
  before runtime preparation. A resource policy denial ends the attempt
  without spending a retry or selecting a fallback. The `runtime_mcp`
  adapter owns runtime tool transport.
- `RuntimeFailure` and `RuntimeEvent` translate protocol errors and event
  payloads to retry hints, availability and evidence of side effects.
  The core owns the retry budget and decides whether a fallback is safe.
  An input request or answer is evidence of a side effect. A rewind
  cannot switch to a fallback runtime.
- The existing store contract remains the source of run status, cancellation
  and input delivery. A runtime must fence the final send with
  `start_prompt_attempt`. To consume live input it reserves a durable input
  and records the acknowledgement with `resolve_input`. The core polls the
  claimed attempt and renews its lease. Cancellation or lease loss drops the
  running future and invalidates the affected lane. An ambiguous upstream
  outcome can still require reconciliation.
- `ExecutionNode` supplies binding capabilities, live inventory, admission
  and approval checks, and the tool call for a specific target. The workflow
  persists the active checkpoint before a side effect. The adapter uses
  the claim carried by `ToolCall` to renew the lease and recheck MCP,
  instance, provider and runtime grants immediately before loading the
  skill and again before calling the tool. Revocation while the skill
  loads blocks the tool call. An unconfirmed tool
  operation cannot be replayed automatically. Separately, explicit Mesh
  commands use the [execution node controller](../execution-nodes.md). Its
  transport selects the worker. The worker adapter owns the mirrored
  identity in `execution_nodes::task`. Worker creation and recovery both
  use `task_workspace::node_worktree_path` under the node's root. This
  keeps the Windows path short without asking the core to identify a
  worker. The gate prevents prompt scheduling from calling the controller
  or the workers directly.
- For an HTTP reply the host binds the destination and provides a
  `ReplyChannel`. Default delivery waits for committed assistant output.
  For a filtered policy, subscribe to the durable run stream immediately.
  A question or approval can require a reply before the run finishes.
  Unacknowledged notifications reference the triggering event. The default
  path retains its per-run failure ID. Neither failure requeues execution.
  Personal connectors keep their per-connection reply leases.
- The host supplies the periodic schedule callback. The scheduler still
  controls shutdown, per-account ticks, lease admission and concurrency.

### Recovery and control

- `user_tasks::admission` associates an explicit request with the same
  transaction that admits the run. `user_tasks::recovery` uses the
  `ActionLifecycle` port to check outstanding actions within one bounded
  budget. The [user task](../user-tasks.md) adapter for DCC Buddy owns
  host receipts. Recovery never repeats a write or grants an approval.
  Cancellation fences the run before interrupting its actions.
  Session-wide reconciliation still covers legacy untracked prompts.
  A tracked request or a scoped coding run stays fenced until the owner
  records [evidence for that run](../activity-and-recall.md#desktop-restart-sequence).
  A session-wide acknowledgement lists these unresolved run IDs. The
  per-run receipt only clears the corresponding blocker. It cannot
  authorize a retry, replay work or restore a revoked grant.
- `run_control`, its decision and form handlers, and `personal::lanes::dispatch`
  coordinate [run control](../run-control.md) and dispatcher intake. The
  original control receipt remains immutable across HTTP and MCP retries.
  The legacy input route can also report current delivery progress.
  The scheduler keeps the lease while waiting for hand-back, including
  when a provider finishes during takeover. Protocol framing stays with
  the transport. The inbox reads a buffered stream, and the native
  continuation receives a single operation bound to its original process.
- `task_checkpoints` owns [rewind](../task-checkpoints.md) and the selected
  history. `external_wakes` admits [external job reports](../external-wakes.md)
  for the original account and lane. These reports keep the originating
  notification policy and cannot start a new delegation tree.

## Enforcement and migration

Run `vx just check-server-layers` beside `vx just check-crate-boundaries`.
The quality gate runs both on every change. The existing crate allowlist is
unchanged.

1. Add the Rust path to `core`, `assembly` or one named integration in
   `[adapters]`. Use `personal::example` for either `personal/example.rs`
   or `personal/example/mod.rs`. Register every helper explicitly. A
   separate test file belongs to assembly. Inline `#[cfg(test)]` modules
   are test hosts. For a `#[path]` alias, keep both the file and the
   declared path in the inventory when the declaration is scanned.
2. Use the existing port or extend its contract and the local fakes. Put
   concrete selection and registration in assembly. Prefer narrow imports.
3. Use fresh, private `CUEMESH_ACCOUNTS_DIR` and `CUEMESH_PERSONAL_DIR`
   paths per test invocation. Run the scheduling, live and delivery tests
   below and the affected protocol fixtures. They use the production
   scheduler, SQLite and local substitutes for external endpoints.

   ```sh
   vx cargo test --locked -p cuemesh-server --lib -- scheduling::tests conversations::live_tests notification::tests task_checkpoints::tests handoff::tests::external_wake_tests steer_tests:: node_contract_tests::run_control_owner_tests deployment::tests runtime_fallback_tests
   ```

4. Existing exceptions name a source, a target, an exact reference count
   and a reason. Remove or reduce the entry when migrating an edge.
   Increasing the count or leaving unused permission fails the gate.
   The shipping core has no exceptions. Keep every new module explicit.

The first migration moves runtime selection out of input admission, option
encoding and workspace preparation, and replaces direct DCC dispatch in
workflow and approval code. The lookup of account-scoped secrets now belongs
to the account and is shared by the adapters. The feed, gateway and tracker
connectors share only the pure syntax checks in `multica_issue`.
The remaining exceptions cover shared stdio process plumbing and legacy
parent imports. A parent import does not permit new explicit cross-adapter
paths.

## Consequences

The [source check](../../scripts/check_server_layers.py) runs without a Rust
build or extra Python dependencies. It checks qualified paths, grouped
imports, aliases, module declarations and selected concrete host symbols
across platform branches. It cannot infer arbitrary method receiver types,
expand macros, or discover a selector hidden in data. Review changes to
the inventory and the host composition code alongside the tests.

Splitting the server into new crates would provide stronger compiler
isolation but would also require moving many shared state and HTTP types at
once. This decision allows gradual migration while preserving the existing
store, wire formats, account ownership and recovery model. The ports are
private to the server crate.

See [runtime adapters](../runtime-adapters.md), [recovery](0004-recovery.md),
[run lineage](0006-event-fanout-and-run-lineage.md) and
[quality gates](../testing-and-gates.md).
