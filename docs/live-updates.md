# Viewer-scoped live updates

Session and run SSE streams register process-local topics before reading their
durable event cursor. Successful event writes notify the matching session and,
when present, run topic. Transactional writes publish only after commit;
rollbacks discard notifications. A bounded notification queue can lag without
losing durable events: subscribers drain the ledger from their last cursor.
The final disconnect removes the topic and its channel.

Idle streams wait for a write notification or a slow reconciliation tick.
The tick also discovers writes from other server processes and custom stores
without local notifications; those writes can take 15–60 seconds to appear.
SQLite clones and PostgreSQL workers within one store share the local registry.
Registries remain isolated by account/store.

Artifact runtime events publish only to the registered artifact topic. The
workspace event stream retains an explicit catalog subscription for low-volume
artifact changes, never runtime logs. It also accepts `artifact_id` to watch one
artifact. Artifact runtime streams include that artifact's metadata changes.

SSE starts with a `live.config` control event containing `keepalive_ms`. The
suggestion and heartbeat use 15, 30 or 60 seconds according to active viewer
count at connection time. Conversation idle reconciliation reevaluates load on
each wait. Notification delivery remains immediate. EventSource reconnect
backoff follows the server's SSE `retry` suggestion.

Web Chat merges invalidations behind a visibility-aware, serialized refresh
queue. Hidden documents schedule no message or session-index snapshot reads.
Returning to a visible document merges focus and visibility invalidations into
one refresh. A read already in flight can finish; subsequent reads wait for
visibility. Message-created events carry complete message records and can be
applied directly when no snapshot or local run is in progress. Import events,
legacy payloads and reconnect errors invalidate the snapshot instead. Session
index refreshes use server pacing while visible and back off on failures.

Run the regression tests with `vx just test-web` and
`vx cargo test -p cuemesh-persist -p cuemesh-server --lib live_ --locked`.
They cover topic retention/release, isolation, commit/rollback notifications,
idle storage reads, hidden invalidation coalescing and message deltas.
