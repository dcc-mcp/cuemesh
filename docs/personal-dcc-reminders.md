# Personal DCC reminders

For a notification when Blender comes online, send `PUT /api/v1/personal/{id}/proactive` with this JSON.

```json
{
  "enabled": true,
  "auto_on_delta": true,
  "target_dcc": "blender",
  "silent_when_ok": true
}
```

Both switches default to off. An empty `target_dcc` string clears the filter.
Omitting the field keeps the existing setting. A target matches the complete
gateway `dcc_type` ignoring case. A Maya window, a filename containing
“Blender”, or a change to documents in an already online Blender cannot
satisfy a Blender arrival. Without a filter, the sensor tracks changes to
live hosts and document basenames. It does not inspect scene contents.

## When a change produces a check-in

- The first successful poll establishes a baseline. A failed poll cannot
  confirm an arrival or disconnection.
- While the personal session is busy, quiet hours apply, or the cooldown is
  active, one pending change per workspace survives restart. Further changes
  update the latest snapshot. Returning to the original state cancels it.
- For an unfiltered subscription, pending `dcc_online` tasks narrow the
  check to arriving apps those tasks are waiting for. With an explicit
  filter, unrelated waits are ignored. Multiple arrivals can share a check-in.
- A change associated with pending work needs at least one matching task
  still pending. Starting, completing, withdrawing, deleting or retargeting
  that work can invalidate the reminder. The target must still be online.
  A manual check-in also covers the pending change.
- After 90 seconds of session inactivity and three minutes since the last
  check-in, the scheduler can enqueue one read-only `proactive` turn. A
  failed admission leaves the change pending. Queue retries reuse the same
  key. A silent `[HEARTBEAT_OK]` reply also counts as handled.
- Disabling either switch or changing the filter discards the pending change.
  The regular interval heartbeat has its own cadence under `enabled`. A
  pending change takes precedence over that interval.

`GET /api/v1/personal/{id}/proactive` returns the settings and the latest
`sensor_state`. The optional `pending_dcc_delta` is pending work.
`last_delta` is history and never causes a replay.

## Execution is separate

A DCC reminder needs no autonomy task. It uses the current snapshot and
only the pending tasks associated with this change. Regular interval and
manual check-ins still include up to 3,500 characters of `HEARTBEAT.md`.

Automatic check-ins keep the read-only permission request even if the
runtime rejects the low effort setting. Their prompts and replies cannot
issue memory or task directives through the turn diary. Silent replies
still count. Other replies remain in the session without entering the
searchable daily memory log. Manual conversations keep their usual commands.

On restart the scheduler checks the session queue for the same change key
before rebuilding a prompt. This recovers an admitted turn even if the
workspace receipt was lost and the current snapshot has changed. The queue
receipt confirms admission, not delivery by a model or client.

Only use `POST /api/v1/personal/{id}/autonomy/tasks` for independently
authorized work. A task with `trigger_kind` set to `dcc_online` may specify
its own `target_dcc`. Existing untargeted tasks still accept any available
DCC. The scheduler never infers a target from a title, goal or transcript.
Manual task runs and scheduled work retain their own execution semantics.
