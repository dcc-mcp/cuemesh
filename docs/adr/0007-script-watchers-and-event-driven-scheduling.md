# ADR 0007: Zero-token script watchers and event-driven scheduling

- **Status:** Accepted
- **Scope:** Personal Agent scheduling and event fan-out. Builds on
  [automation](../automation.md) and [ADR 0006](0006-event-fanout-and-run-lineage.md).

## Context

Agent-driven polling wastes capacity in two ways:

1. A scheduled turn that merely checks "did anything change?" wakes an LLM,
   occupies a lane and produces no token-worthy output. With a limited number
   of lanes this creates head-of-line blocking for real work.
2. Deterministic checks — PR/CI status, mergeability, incremental backlogs —
   do not need reasoning. Running them on every poll is pure cost.

ADR 0006 added an event bus and per-trigger fan-out. What was missing was a
first-class way for a local, deterministic program to feed that bus without a
prompt, a session turn or a token.

## Decision

A **script watcher** is a durable, non-prompt automation owned by a personal
agent. It runs a local program on an interval (5–86400 s) or a 5-field cron
expression and reads one small JSON object from stdout:

```json
{"status":"no_change"}
```

or

```json
{"status":"events","events":[
  {"id":"pr-42","event_type":"pr.conflicting","title":"Needs rebase",
   "description":"PR 42 is CONFLICTING","wake_agent":true}
]}
```

`no_change` is a terminal outcome: nothing is enqueued, no lane is held, no
token is spent. The program runs in a detached task from the shared scheduler
tick so a slow script never delays agent dispatch.

### Fast path and slow path

- **Fast path (deterministic).** The script owns single-repo scope, locking and
  its own deduplication. CueMesh adds single-flight (one in-flight run per
  watcher on an instance), a bounded stdout cap (64 KiB), a timeout and
  exponential backoff capped by `max_backoff_seconds`. Emitted events are
  deduplicated by event id into a bounded per-watcher JSONL log, which the
  desktop client can read as a trace.
- **Slow path (Personal Agent).** An event wakes the agent **only** when it sets
  `wake_agent: true` (or the watcher-level default does). The wake is a single
  compact turn on the `lane:watcher` lane, keyed by `(watcher, event id)` so a
  retry cannot enqueue twice. The turn asks the agent to apply DAG unlocks,
  priority reshuffling and conflict-aware throttling using its own durable
  state. A watcher with all events silent never touches the LLM.

### Storage and ownership

Watchers are stored in `watchers.json` under the owning agent's personal
workspace, beside `schedules.json`. No database migration is required; a
restart recomputes due times from `last_run.ran_at` and releases single-flight
guards. The HTTP surface lives under `/api/v1/personal/{agent}/watchers` and
uses the same authentication as other Personal Agent routes, so the desktop
client mounts, starts, stops, runs and traces a watcher through one contract.

### Why not reuse bot schedules

Bot schedules always produce a prompt task and require an ACP session and
agent entrypoint. A watcher is deliberately not a task: it has no session, no
agent call and no usage record. Reusing that path would reintroduce exactly
the token cost this ADR removes.

## Consequences

- A 60-second `gh api` poll can run indefinitely at zero token cost.
- Only high-value events (`ci.failed`, `pr.conflicting`, `pr.merged`) enter the
  agent scheduler; silent runs are visible only as last-run receipts.
- Watchers are single-instance. A multi-node deployment runs each watcher on
  whichever node owns that personal workspace; cross-node leader election is
  out of scope.
- The script is trusted local code. CueMesh bounds its output and runtime but
  does not sandbox it; operators must supply a safe working directory and env.

## Remaining scope (explicit)

This ADR delivers the first vertical slice. The following are deliberately
**not** implemented here and remain follow-up work, stated so the acceptance
criteria are unambiguous:

- **Full event-bus integration.** Emitted events are recorded in the bounded
  per-watcher JSONL log and, when `wake_agent` is set, enqueue a deduplicated
  Personal Agent turn. Publishing them through the signed event-source fan-out
  of [ADR 0006](0006-event-fanout-and-run-lineage.md) as additional producers
  is a separate step; the wake path already exercises the same scheduler.
- **Deterministic prioritization engine.** Mix-score ranking, critical-path
  priority and anti-starvation aging are supplied as a compact prompt to the
  woken Personal Agent, which decides using its own durable task state. A
  scoring subsystem in the scheduler is out of scope.
- **Cross-watcher global scope locks and conflict-aware throttling.** These
  remain in the agent's decision prompt; the per-watcher single-flight guard
  only prevents one watcher from overlapping itself.
- **Desktop client linkage.** The HTTP contract is stable and the Python
  client exposes mount/start/stop/run/trace methods, but an actual
  `dcc-mcp-desktop` UI integration demo is not part of this change.

## Not decided here

A generalized `wake_agent` rule engine (mix-score scheduling, aging factors,
global scope locks shared across watchers) remains in the Personal Agent's
prompt/durable state rather than a new scheduler subsystem.
