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

Totals include requests, input/output/total bytes and tokens, cost, errors, cancelled, summed `latency_ms` and `timed_requests`. Divide latency by timed requests when nonzero. Each upstream retry gets a fresh guard, cached replays do not. There is no attempt ledger for a process killed before completion. Cancellation uses a bounded 1,024-item worker queue with backpressure. Shutdown or storage failure may lose telemetry. Accounting failure never triggers upstream replay.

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
vx cargo test -p cuemesh-server --lib gateway::model
```
