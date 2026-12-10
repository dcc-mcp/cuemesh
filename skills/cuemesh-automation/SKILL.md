---
name: cuemesh-automation
description: Use when the user asks for a recurring check, a webhook, or a reaction to a file/DCC/Windows event in CueMesh. Creates a bot schedule (minimum 5 seconds, not one hour) or a signed trigger, then verifies the run receipt.
---

# CueMesh automation

CueMesh owns three trigger kinds. All of them admit work through the existing
scheduler, so a trigger never executes anything by itself and a restart cannot
silently drop it.

## Pick the right mechanism first

| The user wants | Create | Never |
| --- | --- | --- |
| "every 5 minutes" | Call the `cuemesh_automation` MCP tool `create_schedule` (1-minute minimum, attached to native Codex and non-Studio Claude CLI turns; otherwise use `POST /api/v1/personal/{agent}/schedules`), or a **bot schedule** with `interval_seconds: 300` for a workflow bot | A Desktop "built-in automation"; that feature has a one-hour floor and is not CueMesh |
| "when something calls this URL" | A **trigger** + `/api/v1/work/ingress/{trigger}` | A raw HTTP listener of your own |
| "when a file is exported / opened" | A trigger for `dcc.file.exported`, posted by the DCC host or the reference watcher | Polling the filesystem with a prompt |
| "when Windows logs an event" | A trigger for `windows.event.*`, posted by a host-side watcher that owns the privilege | Reading the Event Log from inside CueMesh |

If a user asks for minutes and you find yourself explaining a one-hour minimum,
you are on the wrong mechanism. CueMesh schedules accept **1 minute** via
`create_schedule` (`cuemesh_automation` MCP on native Codex and non-Studio
Claude CLI turns, or `POST /api/v1/personal/{agent}/schedules` when tools are
not attached, such as Studio Claude or long-lived STDIO ACP sessions) and **5
to 31536000** seconds for bot schedules.

## Create a five-minute check

**For a prompt check run by this agent** (no workflow required): call the
`cuemesh_automation` MCP tool `create_schedule` directly:

```json
{"name": "dcc-mcp-check", "every_minutes": 5,
 "prompt": "Check DCC-MCP status; stay quiet if normal, notify on anomaly."}
```

The tool returns the saved schedule id and five-field cron (`*/5 * * * *`).
Confirm with `list_schedules` or remove with `delete_schedule`. The tool is
scoped to the running agent and cannot schedule work for another agent.

**For a team workflow bot:**

1. Find an existing bot for the agent and workflow; create or update one with
   `PUT /api/v1/bots/{bot_id}`.
2. Add the schedule:

```http
PUT /api/v1/bots/{bot_id}/schedules/{schedule_id}
Content-Type: application/json

{"interval_seconds": 300, "enabled": true}
```

3. Confirm the next occurrence is roughly five minutes out, then read
   `GET /api/v1/runs` (or `GET /api/v1/runs/{id}`) for receipts.
   `POST /api/v1/bots/{bot}/runs` starts a run on demand — it does not list them.
   If the previous run is still active when the next occurrence is due, that
   occurrence is **skipped** and the schedule advances; it is not queued.

## Create a webhook or event trigger

```http
POST /api/v1/workspaces/{workspace}/triggers
Content-Type: application/json

{"source": "dcc", "event_type": "dcc.file.exported",
 "bot_id": "bot_123", "secret_env": "CUEMESH_WEBHOOK_DCC"}
```

`secret_env` must start with `CUEMESH_WEBHOOK_` and the variable must already
hold at least 32 bytes when the trigger is created. A new trigger starts
enabled; `DELETE /api/v1/workspaces/{workspace}/triggers/{id}` disables it.
Post an event with the timestamp and an HMAC that covers the raw body:

```http
POST /api/v1/work/ingress/{trigger_id}
Content-Type: application/json
x-cuemesh-timestamp: 1796750000
x-cuemesh-signature: sha256=<hex HMAC-SHA256("<timestamp>." + body)>

{"event_id":"export-001","event_type":"dcc.file.exported",
 "external_id":"shot_010.abc","title":"Maya exported shot_010.abc"}
```

The HMAC covers `timestamp + "." + body`, not the body alone.

- Body limit: 32 KiB. Send a summary, not the file.
- A timestamp outside 300 seconds is refused.
- `event_id` is at most 180 characters; include a revision (mtime, size) so a
  rewrite is a new event and a retry of the same bytes is deduplicated.
- A repeated `event_id` returns the original delivery and its `run_id`; retry
  with the same id instead of inventing a new one.
- `event_type` mismatch answers `{"matched": false}` and admits nothing.
- `GET .../triggers/{id}/deliveries` shows what arrived.

## One event, several automations

When one host event should start more than one trigger, do not post it once per
trigger. Create an event source and publish once with Standard Webhooks headers:

```http
POST /api/v1/workspaces/{workspace}/event-sources
Content-Type: application/json

{"secret_env": "CUEMESH_WEBHOOK_DCC_EVENTS"}
```

```http
POST /api/v1/work/events/{source_id}
webhook-id: export-shot_010-v3
webhook-timestamp: 1796750000
webhook-signature: v1,<base64 HMAC-SHA256("<id>.<timestamp>." + body)>

{"event_type":"dcc.file.exported","external_id":"shot_010.abc","title":"Maya exported shot_010.abc"}
```

Every enabled trigger in the workspace with that `event_type` receives it, each
deduplicated by `webhook-id`. A 503 means some delivery failed: retry with the
**same** `webhook-id`. A 200 with `matched: 0` means no trigger listens for that
type yet.

## Delegated runs

When a run starts work on behalf of another run, pass `parent_run_id` (and
`on_parent_cancel: "abandon"` only if the child must survive the parent being
cancelled). Cancelling the parent then cancels the child. Read the tree with
`GET /api/v1/runs/{id}/children`.

When the work is unattended (scheduled, triggered, or delegating), bound it with
a goal on the **root** run so a loop cannot spend without limit:

```json
{"content": "...", "goal": {"objective": "...", "max_runs": 20,
                            "max_total_tokens": 400000, "deadline": "<RFC 3339>"}}
```

Before delegating more, read `GET /api/v1/runs/{id}/goal` and stop when
`remaining` is near zero. A run refused by a limit ends `cancelled` with
`goal_limit:<limit>`; report it as a budget stop, not as a failure to retry.

## Reporting back

Tell the user three things: which mechanism you created, the exact interval or
event type, and how they can see results. Do not claim a schedule exists until
the schedule call returned and the first occurrence is visible; for a trigger,
confirm by reading `GET .../triggers/{id}/deliveries` after a real event, or say
plainly that it is configured and waiting for the first event.

A watcher for files and Windows events ships at
`examples/triggers/watch_and_post.py`; run it on the machine that has the files
or the event log, and point it at the ingress URL.
