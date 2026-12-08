# ADR 0006: Event fan-out and run lineage

- **Status:** Accepted
- **Scope:** Workspace automation ingress and parent/child runs. Builds on
  [automation](../automation.md) and [ADR 0004](0004-recovery.md).

## Context

Two gaps remained after the automation work:

1. A host event reached exactly one trigger. A DCC export that should start a
   review bot *and* a publish bot needed one signed request per trigger, each
   with its own secret.
2. Parent/child relationships existed only as private JSON (a team workflow's
   `child_run`, a subagent's `parent_session_id`). Nothing could list a run's
   children, and cancelling a parent left delegated work running.

## Prior art

| Project | What we take |
| --- | --- |
| [Inngest](https://www.inngest.com/docs/guides/fan-out-jobs) | One event is broadcast to every function whose trigger matches its name. Each target runs, retries and deduplicates **independently**, so one failing consumer cannot block another. Deduplication is keyed by the event id. |
| [Standard Webhooks](https://www.standardwebhooks.com/) | Headers `webhook-id`, `webhook-timestamp`, `webhook-signature`; the signed content is `id.timestamp.body`; the signature header is a space-separated list of `v1,<base64>` values so a sender can dual-sign during secret rotation. |
| [Temporal](https://docs.temporal.io/parent-close-policy) | A child's fate is an **explicit per-child policy** (`TERMINATE`, `REQUEST_CANCEL`, `ABANDON`), and explicit cancellation of a parent is distinct from the parent simply closing. |

## Decision

### Event sources fan out to triggers

A workspace owner creates an **event source**: an id plus the *name* of a
`CUEMESH_WEBHOOK_*` environment variable. Producers post to
`POST /api/v1/work/events/{source}` with Standard Webhooks headers. CueMesh
verifies once, then delivers to **every enabled trigger in that workspace whose
`event_type` matches**.

- Each delivery reuses the existing per-trigger path and its primary key
  `(trigger_id, event_id)`. That table already is Inngest's model: independent
  delivery and deduplication per consumer. Nothing about it changes.
- One trigger failing (disabled bot, invalid bot config) is reported for that
  trigger and does not prevent the others.
- `webhook-id` is the event id. A retry with the same id and bytes returns the
  original deliveries; the same id with different bytes is a conflict.
- The environment variable may hold several whitespace-separated secrets. Any
  match verifies, so an operator rotates by adding the new secret, switching
  producers, then removing the old one — the receiver-side half of Standard
  Webhooks' dual-signing.
- A secret written as `whsec_<base64>` is decoded, so secrets issued by Standard
  Webhooks tooling work unchanged; any other value is used as raw bytes and must
  be at least 32 bytes.

The existing per-trigger `/api/v1/work/ingress/{trigger}` stays as is.

**Why a source instead of a workspace-wide secret on every trigger:** a source
credential authorizes *events*, not owner actions, and can be revoked without
touching the triggers that consume it — the same separation Inngest draws
between event keys and signing keys.

### Run lineage with an explicit cancel policy

`run_lineage(run_id, parent_run_id, on_parent_cancel)` records that a run was
started on behalf of another run. `on_parent_cancel` is `request_cancel`
(default) or `abandon`.

- Cancelling a run cancels its descendants whose policy is `request_cancel`, in
  the **same transaction** as the parent, depth-first, bounded to 1,000 runs and
  cycle-safe. A running child becomes `cancel_requested` (cooperative, like
  Temporal's `REQUEST_CANCEL`); a queued child is cancelled outright. An
  `abandon` child and everything below it keep running.
- A parent that **completes or fails** does not touch its children. This
  deliberately differs from Temporal's `TERMINATE` default: in CueMesh a
  delegating turn normally ends *before* the work it delegated, so closing the
  parent must not kill the children.
- Re-cancelling a parent re-walks the tree, so an interrupted cancellation is
  repaired by repeating it; every transition is idempotent.
- Lineage is execution state. It is never synchronized to a hub
  ([ADR 0005](0005-hybrid-sync.md)).

Lineage is recorded by: `POST /api/v1/sessions/{id}/runs` with `parent_run_id`,
subagent assignment with `parent_run_id`, and team workflow child runs.
`GET /api/v1/runs/{id}/children` returns the parent and direct children.

## Not decided here

Goal objects, stop conditions and budgets aggregated over a tree. Lineage is the
prerequisite; a goal is a separate durable object and gets its own ADR.

## Consequences

- One signed request can start several automations, each with its own receipt.
- A client can render and cancel a delegation tree without parsing settings.
- PostgreSQL migration 008 adds the two tables; SQLite creates them idempotently.
