# ADR 0007: Goals bound a run tree

- **Status:** Accepted
- **Scope:** Budgets and stop conditions for a tree of runs. Builds on the run
  lineage of [ADR 0006](0006-event-fanout-and-run-lineage.md).

## Context

ADR 0006 made delegation a tree: a run can start children, and cancelling the
root reaches them. Nothing yet bounds how much that tree may *do*. A leader that
keeps delegating, or a child that keeps retrying, spends tokens until an
operator notices.

## Prior art

| Project | Mechanism | What we take |
| --- | --- | --- |
| [Pydantic AI](https://ai.pydantic.dev/agents/#usage-limits) | `UsageLimits(request_limit, total_tokens_limit, …)`; exceeding raises `UsageLimitExceeded` | Limits are declared up front, counted from real usage, and stopping is a distinct, inspectable outcome |
| [OpenAI Agents SDK](https://openai.github.io/openai-agents-python/running_agents/) | `max_turns` → `MaxTurnsExceeded`; token budgets left to the caller | A run-count cap is the cheap, model-independent guard against loops |
| [LangGraph](https://langchain-ai.github.io/langgraph/concepts/low_level/#recursion-limit) | `recursion_limit` → `GraphRecursionError`, with `RemainingSteps` visible inside the graph | A limit is visible *before* it is hit, so work can wind down instead of being cut off |

All three bound **one agent loop in one process**. CueMesh runs are durable and
span processes, runtimes and restarts, so a goal must be stored, counted from
the same ledger that already records usage, and enforced by the scheduler.

## Decision

A **goal** is a durable object attached to the **root run** of a tree:

| Field | Meaning |
| --- | --- |
| `max_runs` | Total runs the tree may admit to execution, including the root |
| `max_total_tokens` | Input + output tokens recorded for runs in the tree |
| `max_cost_micros` | Recorded cost in micro-units, when the runtime reports cost |
| `deadline` | RFC 3339 instant after which no further run in the tree may start |

Every field is optional; a goal with none is a label. A run belongs to the goal
of the root it reaches by walking `run_lineage` upward (bounded, cycle-safe).

### Enforcement

- **At claim time.** Before the scheduler dispatches a run, it computes the
  tree's usage and run count. If a limit is already reached, the run is not
  dispatched: it becomes `cancelled` with `last_error = goal_limit:<which>`, and
  the goal becomes `exhausted` with the same reason. This runs in the claim
  transaction, so two workers cannot both slip under the limit.
- **On exhaustion, the tree is wound down**: runs reached through
  `request_cancel` edges that have not started are cancelled. Running runs are
  *not* sent `cancel_requested`, because a worker treats that as an abort and
  would discard the turn's output and usage. `abandon` subtrees are not
  touched — they were declared independent.
- **Counting is complete and monotonic.** The root and the tree are resolved
  with recursive queries, never a bounded walk, so no run escapes the budget
  and a deep leaf still finds its root's goal. A run is admitted once it has
  been claimed (`lease_generation > 0`), which a team run's deferral does not
  rewind; `max_runs` refuses a new admission, not an admitted run resuming.
- **Usage belongs to runs, not sessions.** Completing a run records which run
  produced each usage record (`run_usage`), so two roots in one session do not
  pay for each other.
- **A run is bounded before it is claimable.** `POST .../runs` stores the run,
  its parent link and its goal in one transaction (as do subagent and team
  workflow children), so no worker can claim an unlinked child as if it were an
  unbounded root. The goal is part of the idempotency fingerprint.
- **Running work is never killed mid-flight.** As in Pydantic AI, a limit is
  checked at the boundary between steps, not inside one. A run that is already
  executing finishes its current turn; its usage counts and the next claim
  stops the tree. A limit is therefore a *ceiling on admission*, and the
  overshoot is at most the work already in flight.
- **Usage is counted from `usage_records`**, which CueMesh already writes when a
  run completes. Estimated tokens count like reported ones; unreported cost
  counts as zero, so `max_cost_micros` only bounds runtimes that report cost.

### Visibility

`GET /api/v1/runs/{id}/goal` returns the goal for the tree the run belongs to,
with `used` (runs, tokens, cost) and `remaining` for each declared limit —
LangGraph's `RemainingSteps`, readable by a leader before it delegates more.

### States

`active` → `exhausted` (a limit was reached) or `completed` / `cancelled` (the
root finished or was cancelled). A terminal goal stops admitting runs; an
`exhausted` goal records which limit fired.

## Not decided here

- Graceful wrap-up (Pydantic AI's `WrapUpAtLimits`): injecting a "summarize now"
  turn near the limit. Needs a runtime-neutral prompt contract.
- Goals spanning several roots, or a goal on an existing tree after the fact
  beyond the root.

## Consequences

- An unattended delegation tree has a hard, durable ceiling that survives
  restarts and works the same for every runtime.
- PostgreSQL migration 009 adds `run_goals` and indexes `usage_records` by
  session; SQLite applies the same SQL. Goals are execution state and are not
  synchronized to a hub.
