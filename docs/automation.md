# Automation: schedules, webhooks and host events

CueMesh already owns three trigger kinds. All of them admit work through the
same path — a **bot** produces a task, an **event trigger** produces a work item
and optionally dispatches a bot — so a trigger can never run anything by itself.

| Kind | Created with | Fires when |
| --- | --- | --- |
| Agent prompt schedule | `cuemesh_automation` MCP tool `create_schedule` (attached to native Codex and non-Studio Claude CLI turns) or `POST /api/v1/personal/{agent}/schedules` | Five-field cron (host local time by default, or an optional IANA `timezone`, down to 1 minute, e.g. `every_minutes: 5` → `*/5 * * * *`). |
| Bot workflow schedule | `PUT /api/v1/bots/{id}/schedules/{schedule_id}` | A time expression is due. `interval_seconds` accepts **5 to 31536000**, or a calendar with an IANA timezone and ISO weekdays. |
| Webhook / event | `POST /api/v1/workspaces/{workspace}/triggers` | Something posts to `/api/v1/work/ingress/{trigger}`. |
| Host event (file export, DCC event, Windows event) | The same trigger | A host-side watcher posts to the same ingress with the matching `event_type`. |

> [!IMPORTANT]
> A five-minute check belongs here. A Desktop "built-in automation" with a
> one-hour floor is a different feature; CueMesh prompt schedules start at 1
> minute and bot schedules start at 5 seconds. Native Codex (`codex-app-server`)
> and non-Studio Claude CLI turns executed through the CueMesh run scheduler
> (`session/prompt`) receive a per-run loopback MCP server (`cuemesh_automation`)
> scoped to the running agent with `create_schedule`, `list_schedules` and
> `delete_schedule` (opt out on an entrypoint with `automation_tools: false`).
> Studio Claude turns and long-lived STDIO ACP sessions do not mount this
> server; use the HTTP API (`POST /api/v1/personal/{agent}/schedules` or
> `PUT /api/v1/bots/{id}/schedules/{schedule_id}`) when tools are unavailable.
> The service token is never passed to the agent process.

## A five-minute check, end to end

1. Create (or reuse) a bot whose workflow runs the check with
   `PUT /api/v1/bots/{bot}`.
2. `PUT /api/v1/bots/{bot}/schedules/{schedule_id}` with
   `{"interval_seconds": 300, "enabled": true}`.
3. Read receipts at `GET /api/v1/runs` (or `GET /api/v1/runs/{id}`);
   `POST /api/v1/bots/{bot}/runs` starts a run on demand, it does not list them.

If the previous run is still active when the next occurrence is due, the
occurrence is **skipped**, not queued: the schedule advances and waits for the
following interval. Elapsed intervals after downtime coalesce into one.

The bot's schedule is durable: a restart resumes from `next_run_at_unix`, and a
long run cannot overlap itself.

## Ordered runtime fallback

Schedules, bots, delegations, and direct runs may declare an ordered
`runtime_fallback` list of up to 8 promptable agent runtimes (for example
`"runtime_fallback": ["codex", "claude-code"]` or
`{"runtimes": ["codex", "claude-code"]}`) on:

- Agent prompt schedules (`create_schedule` MCP tool or `POST /api/v1/personal/{agent}/schedules`)
- Bot configurations (`PUT /api/v1/bots/{bot}`)
- Managed subagent and Super Agent delegations (`POST /api/v1/sessions/{id}/subagents/assign`, `POST /api/v1/super/runs`, `cuemesh_subagent`, `cuemesh_delegate`)
- Scheduled or direct session runs (`POST /api/v1/sessions/{id}/runs`, `POST /api/v1/tasks`)

When the selected runtime cannot continue, CueMesh classifies the reason as
`offline`, `login_required`, `quota_exhausted`, or `turn_failed`:

- **Safe fallback**: When no prompt has been dispatched (`prompt.started` not
  yet written) or the provider explicitly rejected the turn before any tool
  call, approval, streamed output, or task worktree activity, CueMesh advances
  strictly forward to the next ready fallback runtime and records
  `original_runtime`, `fallback_runtime`, and `runtime_fallback_reason` on the
  run (`prompt.runtime_fallback`).
- **Parked for reconciliation**: When a dispatched turn's outcome is unknown or
  may already have changed external state, CueMesh never replays the turn on
  another runtime. Instead it parks the run with
  `needs_reconciliation: true`, records `runtime_fallback_status:
  "parked_for_reconciliation"` and `runtime_fallback_reason`, and fences the
  session until reconciled via `POST /api/v1/sessions/{session}/reconciliations/{run}`.

## Webhooks and host events

A trigger is bound to a workspace and declares `source`, `event_type`, and
optionally a `bot_id`. It keeps the **name** of an environment variable
(`secret_env`), never the secret. The name must start with `CUEMESH_WEBHOOK_`
and the variable must hold at least 32 bytes **when the trigger is created** —
the server validates it immediately, so a missing secret fails the call instead
of the first delivery. A new trigger starts enabled; disable it with
`DELETE /api/v1/workspaces/{workspace}/triggers/{id}`.

```http
POST /api/v1/work/ingress/{trigger_id}
Content-Type: application/json
x-cuemesh-timestamp: 1796750000
x-cuemesh-signature: sha256=<hex HMAC-SHA256("<timestamp>." + raw body)>

{"event_id":"export-001","event_type":"dcc.file.exported",
 "external_id":"shot_010.abc","title":"Maya exported shot_010.abc"}
```

The signed bytes are `timestamp + "." + body` — not the body alone. That binds
the signature to the timestamp, so a captured body cannot be replayed under a
fresh timestamp.

Rules the server enforces:

- the timestamp must be within 300 seconds;
- `event_id` is at most **180 characters**; derive a bounded id rather than a
  raw path, and include a revision (mtime, size) so a second export of the same
  path is a new event instead of a duplicate;
- reusing an `event_id` with different body bytes is a conflict, not an
  overwrite;
- a body over **32 KiB** is refused — send a summary and put large data behind a
  path or an artifact;
- `event_type` must equal the trigger's, otherwise the answer is
  `200 {"matched": false}` and nothing is admitted;
- a repeated `event_id` returns `202` with the **original** delivery and its
  `run_id`, so a watcher may retry safely;
- every accepted event becomes a durable work item in the trigger's workspace,
  visible with `GET .../triggers/{id}/deliveries`.

### Event vocabulary

`event_type` is a free string; these names keep producers and triggers in sync:

| Family | Examples |
| --- | --- |
| DCC file lifecycle | `dcc.file.opened`, `dcc.file.saved`, `dcc.file.exported`, `dcc.file.imported` |
| DCC scene | `dcc.scene.changed`, `dcc.selection.changed`, `dcc.render.finished` |
| DCC host | `dcc.instance.online`, `dcc.instance.offline` |
| Desktop / OS | `host.file.created`, `host.file.changed`, `host.window.focused`, `host.idle` |
| Windows | `windows.event.4624` (logon), `windows.event.4663` (object access), `windows.process.started` |

A DCC host (Maya, Houdini, Blender) is the best place to emit `dcc.*`: it knows
the scene, the selection and the export result, and it already has a CueMesh
gateway to call.

## Zero-token script watchers

When a check is deterministic — a PR/CI status poll, a conflict scan, an
incremental backlog — it does not need an LLM. A **script watcher** is a
per-agent automation that runs a local program on an interval or cron
expression and reads one JSON object from stdout
([ADR 0007](adr/0007-script-watchers-and-event-driven-scheduling.md)):

```json
{"status":"no_change"}
```

A `no_change` result costs **zero tokens**, holds **no agent lane** and emits
nothing. Only `{"status":"events","events":[...]}` with `wake_agent: true`
enters the Personal Agent scheduler, where it asks for DAG unlocks, priority
reshuffling or conflict-aware throttling.

```http
POST /api/v1/personal/{agent_id}/watchers
Content-Type: application/json

{"name":"PR/CI poll","command":"python",
 "args":["watchers/dcc_mcp_pr_watcher.py","--org","dcc-mcp"],
 "interval_seconds":60,"timeout_seconds":30,"single_flight":true,
 "max_backoff_seconds":600,"wake_agent":true,"enabled":true}
```

| Route | Purpose |
| --- | --- |
| `GET /api/v1/personal/{agent}/watchers` | List watchers and last-run receipts |
| `POST /api/v1/personal/{agent}/watchers` | Create or update a watcher |
| `PATCH /api/v1/personal/{agent}/watchers/{id}` | Enable or disable a watcher (`{"enabled": false}`) |
| `DELETE /api/v1/personal/{agent}/watchers/{id}` | Remove a watcher |
| `POST /api/v1/personal/{agent}/watchers/{id}/run` | Run once on demand |
| `GET /api/v1/personal/{agent}/watchers/{id}/events` | Read the bounded event log |
| `POST /api/v1/personal/watchers/validate` | Validate a script's stdout protocol |

Watchers are single-flight per instance, bounded in runtime and stdout, and
back off exponentially after failures. They run in detached tasks so a slow
script never blocks agent dispatch. The reference implementation for the
DCC-MCP multi-repo case is `examples/watchers/dcc_mcp_pr_watcher.py`.

## What CueMesh does not do

It does not read the Windows Event Log, watch a directory, or hook an OS
notifier itself. Those need a process on the host with the right privileges, and
a desktop app should not silently acquire them. The contract is the ingress
endpoint; `examples/triggers/watch_and_post.py` is a reference watcher for
directory and Windows-event sources.

## Related

- [Frontend contract](frontend-contract.md) for bot and schedule fields.
- [Extensions](extensions.md) for workspace triggers and grants.
- [Subscriptions](subscriptions.md) when a trigger should notify a person
  instead of starting a run.

## One event, many automations (event sources)

A per-trigger ingress needs one signed request per trigger. When one host event
should start several automations — a DCC export that triggers both a review bot
and a publish bot — create an **event source** and publish once
([ADR 0006](adr/0006-event-fanout-and-run-lineage.md)).

```http
POST /api/v1/workspaces/{workspace}/event-sources
Content-Type: application/json

{"secret_env": "CUEMESH_WEBHOOK_DCC_EVENTS"}
```

The response carries `publish_url` (`/api/v1/work/events/{source}`). The variable
must already be set when the source is created; it may hold up to four
whitespace-separated secrets for rotation, each at least 32 bytes, or
`whsec_<base64>` values issued by Standard Webhooks tooling.

Publish with [Standard Webhooks](https://www.standardwebhooks.com/) headers:

```http
POST /api/v1/work/events/{source}
Content-Type: application/json
webhook-id: export-shot_010-v3
webhook-timestamp: 1796750000
webhook-signature: v1,<base64 HMAC-SHA256("<id>.<timestamp>." + body)>

{"event_type":"dcc.file.exported","external_id":"shot_010.abc",
 "title":"Maya exported shot_010.abc"}
```

CueMesh verifies once and delivers to **every enabled trigger in the workspace
whose `event_type` matches**. Each delivery is independent and deduplicated by
`(trigger, webhook-id)`, exactly like the per-trigger ingress.

| Status | Meaning |
| --- | --- |
| 202 | At least one trigger matched and every delivery was admitted or already present |
| 200 | No enabled trigger matches this event type; nothing was admitted |
| 409 | `webhook-id` was reused with different bytes for some trigger |
| 503 | Some delivery failed transiently; retry with the same `webhook-id` — delivered triggers deduplicate and only the failures run |
| 202 with `failed: true` | Some trigger failed permanently (its bot is gone or its workflow is invalid). Retrying will not help; fix or disable that trigger |
| 400 | More than 64 enabled triggers match the event type; nothing was delivered |
| 401 | Missing headers, a stale timestamp (over 300 s), or no signature matches any configured secret |

The body lists `deliveries[]` with each `trigger_id` and either its delivery
receipt or its error.

**Rotating a secret without downtime:** add the new secret to the variable,
restart CueMesh, switch producers (or dual-sign with both, space-separated in
`webhook-signature`), then remove the old secret. Disable a source with
`DELETE /api/v1/workspaces/{workspace}/event-sources/{id}`; its triggers keep
working through their own ingress.
