# Integration API

`/api/v1/integrations` is a service-owner API, not a public proxy or a tool automatically granted to models. Requests must pass the same instance-owner and host/origin checks as the feed API. Use the configured API token or authorized owner browser session; tokenless access is limited to a local loopback service. A listed operation means **configured**, not installed, online, authenticated or authorized for every caller.

| Method and resource | Behavior |
| --- | --- |
| `GET /api/v1/integrations` | Returns `{"integrations":[...]}`. Each instance has `id`, `kind`, `name` and `capabilities` (operation names). No executable, command arguments, credentials, environment or probes are returned. |
| `GET /api/v1/integrations/{id}` | Returns one instance's metadata, or 404. |
| `POST /api/v1/integrations/{id}/tasks` | `tasks.create` on a local runtime: admit a prompt to the existing queue; returns 202 and a receipt, not an execution result. |
| `GET /api/v1/integrations/{id}/tasks/{task}` | `tasks.get`: refresh the receipt for an integration-source prompt on that same runtime. Returns 404 for a wrong target or unknown task. |

Local-runtime IDs are the enabled agent IDs in the service's runtime directory, including built-in local defaults when running without manifests. Entries must declare supported ACP, not explicitly disable sessions, and configure a local ACP command with a nonblank program and **no endpoint**. This catalog does not include user-created agent profiles or probe PATH. The command runs on the CueMesh **service** host, not necessarily the calling machine.

To dispatch, first open or select a session owned by the target agent using the normal sessions API. Send the usual owner authorization when configured and a fresh key for each distinct request. For example, when `workbuddy` is listed:

```http
POST /api/v1/integrations/workbuddy/tasks
Content-Type: application/json
Idempotency-Key: release-review-37

{"session_id":"ses_existing","content":"Summarize this release."}
```

The body accepts only `session_id` and `content`. An open session is required; no URL, executable, parent/worker claims or tenant selector is accepted. Content must be nonblank and at most 256 KiB. `Idempotency-Key` is required, nonblank, at most 200 bytes, without control characters. It shares the canonical prompt ledger's **per-session** namespace: retry the same input and key to recover the same ID; changing the input for a used key returns 409. Missing keys and closed sessions return 400; unknown or wrong-target sessions return 404. If the original session is closed later, retrieve the receipt by ID instead of resubmitting. These guarantees apply to local queue admission, not exactly-once external effects.

```json
{"id":"run_123","integration_id":"workbuddy","session_id":"ses_existing","status":"queued","needs_reconciliation":false,"run_url":"/api/v1/runs/run_123","events_url":"/api/v1/runs/run_123/events"}
```

Follow `run_url` for results and `events_url` for the canonical per-run SSE stream (`Last-Event-ID` or `?after=` to resume). The scheduler, task IDs, status transitions and event cursor are the ordinary CueMesh ones.

**Historical outcome vs. current block.** On this integration receipt, `needs_reconciliation: true` means CueMesh could not confirm the original external outcome. The canonical run also calls this `original_outcome_unconfirmed`. These values describe the original attempt and remain true after an owner acknowledges it. To decide whether the session **is still blocked**, read `GET /api/v1/sessions/{session_id}/resume` and check its top-level `needs_reconciliation` and `unresolved_run_ids`. Inspect the existing run and actual outcome rather than resubmitting it with a new key.

A pending task is bound to the agent ID on this service. At execution, CueMesh rechecks that the agent is still an eligible local runtime; removal, capability revocation, or switching to an endpoint fails that run before sending the prompt. This does not pin an executable or command digest: changing one local command to another under the same ID is operator reconfiguration. Use separate IDs when replacement should not inherit queued work. Admission uses source `integration`; a source label is not an authentication credential.

[Multica issue import](multica-feed.md) is a separate `issues.import` capability; the `multica-` prefix is reserved. A collision with a local agent hides both bindings from discovery and blocks dispatch through that ID. A Multica instance does **not** expose local task submission. This API does not implement Jules or Devin task dispatch, external run cancellation, or a generic upstream passthrough.
