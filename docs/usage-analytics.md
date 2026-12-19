# Account usage and gateway analytics

Both `/api/v1/usage` and `/api/v1/billing/usage` expose the same GET and POST handlers. Use the service's authenticated account scope. These endpoints are account-wide management APIs. Do not give a gateway application the account management credential. App, tenant and workspace filters narrow an authorized account's results and do not grant access.

## Reading usage

```sh
curl -G "$CUEMESH_URL/api/v1/usage" \
  -H "Authorization: Bearer $CUEMESH_TOKEN" \
  --data-urlencode "from=2026-12-01T00:00:00Z" \
  --data-urlencode "until=2027-01-01T00:00:00Z" \
  --data-urlencode "origin=gateway" --data-urlencode "group_by=service" \
  --data-urlencode "bucket=hour" --data-urlencode "limit=50"
```

- `from` is inclusive and `until` exclusive. Supply RFC3339 values. Gateway time is attempt start, external time is receipt, and migrated records retain their original timestamps. Bounds and buckets use UTC.
- Exact filters are `agent_id`, `source`, `provider`, `model`, `app`, `tenant`, `workspace`, `route`, `service`, `origin`, `outcome`, `token_basis`, `session_id` and `run_id`. The same names work for `group_by` except use `agent`, `session` and `run` for the three IDs.
- Optional `bucket=minute|hour|day` produces group keys such as `2026-12-01T03` or `2026-12-01T03|internal` with a dimension. Split on the first pipe. Empty dimensions represent absent labels.
- `records` is ordered by descending UTC time and ID. Pass `next_cursor` as `cursor`. `groups` is a map, paged separately with `next_group_cursor` as `group_cursor`. A null cursor ends that sequence. Both limits default to 100, clamped to 1–500. Keep filters and grouping fixed. Each page reads one database snapshot. Freeze `until` when exporting and allow for late-finishing attempts.
- `summary` and each group aggregate the whole matching range, independent of the record cursor. Do not add summaries across pages. For cheap record traversal use `summary=false` without grouping or buckets. Full-range aggregates run in SQL and still cost a scan of matching rows. Use bounded time windows on large stores.

## Interpreting counters

| Field | Meaning |
| --- | --- |
| `origin` | `gateway` for instrumented attempts, `runtime` for local completions, `external` for client reports, `historical` for imports or sync, `legacy` for pre-migration rows. Use `origin=gateway` for gateway traffic. |
| `id`, `service`, `route` | A gateway attempt has a unique `attempt_…` ID. Service identifies the configured connection, route identifies the business operation. Session and run IDs are optional. Scope session lookups by app, tenant, workspace and service. |
| `outcome` | `success`, `error`, `cancelled` or `unknown`. Dropped guards preserve partial byte and token counts. Cancellation does not prove that an upstream write was rolled back. |
| `token_basis` | `reported`, `estimated`, `unavailable` or `unknown`. A runtime record is estimated if either token count needed fallback. Stream usage snapshots replace earlier snapshots. |
| `input_bytes`, `output_bytes` | Payload bytes observed by the adapter. Excludes HTTP framing. Unread error bodies and missing counters contribute zero. |
| `cost_micros`, `cost_known` | Reported micro-units only. Unknown costs contribute zero. Use `cost_known_requests` to check coverage. CueMesh supplies no prices or currency conversion. |

Totals include requests, input/output/total bytes and tokens, cost, errors, cancellations, summed `latency_ms` and `timed_requests`. Divide latency by timed requests when nonzero. Each actual upstream retry gets a fresh attempt ID. Cached replays do not.

## Capacity and shutdown

The gateway reserves a slot **before dispatch**. One service instance shares 1,024 slots across active attempts and queued records. A dedicated worker may also be committing one record. A Multica comment needs two slots for the workspace check and mutation. The gateway reserves both before consuming approval. Unused reservations are released without counting a request.

If capacity is exhausted, admission returns HTTP 503 before contacting the upstream. This rejection has no usage record. Reduce concurrency and back off on safe reads. A 503 can also indicate a missing credential or another failure. Never replay a write solely because a client saw a 503. Reconcile the outcome and reuse its original idempotency key where appropriate.

Success, error and disconnect compete for the same terminal record. A disconnected stream keeps the bytes and token snapshots received so far. Dropping the final acknowledgement cannot change a completed attempt to cancelled. The HTTP admission event and native response header `X-CueMesh-Attempt` can be matched to the usage ID. Check the ledger for the final outcome after a stream ends.

On orderly shutdown the server stops admitting attempts, finalizes remaining live guards as cancelled and waits for the writer to drain. The CLI has a 10-second hard shutdown deadline. A forced kill, power loss, deadline expiry or database failure can still lose records. A write error is logged and the service reports a drain failure. Accounting never retries the upstream operation.

## External reports

```sh
curl "$CUEMESH_URL/api/v1/usage" \
  -H "Authorization: Bearer $CUEMESH_TOKEN" -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: run-41-attempt-1' \
  -d '{"agent_id":"helper","source":"desktop","provider":"local","model":"example","input_tokens":42,"output_tokens":8,"token_basis":"estimated"}'
```

Use an existing agent and, if supplied, its local session. Reuse a stable key for retries across either alias. The key is scoped by account and agent and stored only as a digest. A JSON `idempotency_key` or `event_id` also works. First receipt returns 201, identical replay 200 with original ID and timestamp, changed counters or labels 409. Without a key each report is a new event for compatibility. Omit unknown cost. Report counters must be integers from zero to 10¹². Keep labels to identifiers, free of content and secrets.

Do not report calls already metered by the gateway. A report with `attempt_id` or `gateway_attempt_id` is rejected, as is a gateway attempt ID used as a key. External reporters cannot set `origin=gateway`. A separately invented key without a correlation ID cannot be reliably deduplicated. Use `origin=historical` for imports. Legacy sync carries counters only, never trusted attribution.

## Verification

```sh
vx cargo test -p cuemesh-persist --lib usage
vx cargo test -p cuemesh-server --lib gateway::usage
vx cargo test -p cuemesh-server --lib gateway::usage::tests::pressure -- --nocapture
vx cargo test -p cuemesh-server --lib gateway::model
```
