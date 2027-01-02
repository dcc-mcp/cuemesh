# Viewer-scoped live updates

## Subscription lifetime

Session and run SSE streams register process-local topics before the first
ledger read. Successful event writes wake the matching session and, when
present, the matching run within that session. A transaction publishes only
after commit. Rollback and idempotent replays produce no wake. The final
disconnect removes the topic and its channel.

The wake buffer holds 128 notifications. Each viewer reads the durable ledger
in sequence, so a burst can overflow the wake buffer without losing events.
Reconnect with `Last-Event-ID` or `?after=`. The server resumes strictly after
the greater of the two cursors. The initial control frame has no event ID.

Idle streams wait for a write notification or a slow reconciliation tick.
The tick also discovers writes from other server processes and custom stores
without local notifications. Those writes can take 15–60 seconds to appear.
SQLite clones and PostgreSQL workers within one store share the local registry.
Registries remain isolated by account/store.

The workspace stream at `/api/v1/artifacts/events` carries catalog updates
without runtime traffic. Supply `?artifact_id=<id>` to watch one artifact's
metadata and runtime events. Empty or invalid IDs return HTTP 400. Runtime
streams retain their existing capability checks. A slow runtime subscriber can
miss transient events when its buffer overflows.

## Server pacing

Session, run and artifact streams start with `live.config`. Its `keepalive_ms`
field describes the idle heartbeat at connection time. The SSE `retry` field
sets a shorter reconnect delay. Session and run viewers share a count within
one store. The artifact registry counts its viewers separately per account.

| Viewers | Heartbeat | Reconnect |
| --- | --- | --- |
| 1–63 | 15 s | 1 s |
| 64–255 | 30 s | 2 s |
| 256 or more | 60 s | 4 s |

Idle ledger reconciliation reevaluates load on each wait. A local commit
wakes its viewers immediately. Stores without a registry reconcile every 30 s.
The A2A and AG-UI adapters use the same idle pacing and retain their own wire
formats.

Both WeCom connectors accept an optional positive integer `keepalive_ms` in
the successful subscription acknowledgement, either in `body` or at the top
level. They clamp it to 5–60 s and default to 30 s. Missed ticks do not cause
a burst of pings. The scheduler renews task leases independently.

## Rust SDK readback and reconnect slice

`cuemesh_sdk::realtime` provides transport-neutral SSE frame parsing, bounded
`/events.json` readback, `Last-Event-ID` resume, and an idempotent `ReplayCursor`
for headless consumers. It reuses the existing session/run ledger, endpoints and
authorization; it adds no scheduler, broker, storage or publication path.

A consumer recovers from its last acknowledged durable `seq` using
`resume_from_cursor`. The readback window is bounded by `max_replay`; a ledger
gap or an oversized backlog returns `SnapshotRequired`, requiring the caller to
fetch an authoritative snapshot/history and reconcile without re-dispatching any
operation. Control frames (`live.config`) and keep-alive comments never advance
the durable cursor, and duplicate `id:` values are ignored.

The synthetic two-client acceptance test in
`crates/cuemesh-sdk/tests/realtime_reconnect.rs` drives one headless SDK client
and one HTTP/UI-style client against one isolated SQLite lineage: progress,
approval, final receipt and artifact events are observed, the headless client
disconnects and reconnects, server state is dropped and reopened, and both
clients finish with the same strictly increasing durable sequence and no
duplicates. Authorization and account boundary checks remain those of the
existing endpoints; no new side effect occurs on replay.

## Web Chat

Web Chat defers initial session loading until the document is visible. Hiding
the document detaches the session stream and pauses message, title and index
reads. An in-flight read can finish. A local run keeps its own stream until
completion. Returning to the tab coalesces visibility and focus changes over
50 ms into one active-thread snapshot and one index refresh. The active thread
also supplies its own title. Visible index polls follow the suggested cadence
and failed reads back off from 2 s to 32 s.

The session subscription opts into `?message_deltas=true`. For a
`message.created` event the server looks up the row in that session and applies
the [history privacy and media rules](assistant-media.md). The event ledger
stores the message reference without a second copy of the message body.
Published media and text larger than 64 KiB require a history read.

The client appends only the next message `seq` and ignores duplicate rows.
The separate SSE event ID also advances for tool calls and run events. Gaps in
message order, import events, incomplete payloads and reconnects invalidate the
snapshot. A permanently closed stream reopens from a fresh snapshot cursor.

## Headless checks

```sh
vx just test-web
vx cargo test --locked -p cuemesh-persist -p cuemesh-server --lib -- live::tests:: conversations::live_tests::
pwsh -NoProfile -File tests/e2e/feed-postgres.ps1 -SubscriptionsOnly -UseVx
```

The PostgreSQL command requires local PostgreSQL 16+ binaries. It starts a
disposable loopback cluster and removes it after the checks.
