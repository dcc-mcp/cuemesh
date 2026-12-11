# Concurrent read latency

This note records the profiling, root cause, and before/after measurements for
reducing the latency of concurrent read queries against the local SQLite store.

## Baseline and methodology

Both measurements use release builds of the same revision of the project, on the
same host and against an equivalent freshly created database with 32 agent
profiles. Two complementary harnesses were used:

- an HTTP loopback harness hitting `GET /api/v1/agents` and other read endpoints
  with 20 concurrent clients, to observe end-to-end behaviour;
- an in-process store harness (`cargo run --release -p cuemesh-persist --example
  concurrency_bench -- <db-path>`) that issues 800 concurrent `settings()` reads
  from 20 Tokio tasks. This harness isolates store lock contention from HTTP,
  client and process-spawn overhead and is the controlled measurement below.

Each harness warms up before recording samples and reports the median of six
rounds.

## Profile / root cause

The HTTP profile showed a large gap between serial and concurrent latency even
for endpoints that perform a *single* `SELECT` (for example `/api/v1/tasks` and
`/api/v1/runs`): roughly 7-11 ms serial median versus about 32 ms concurrent
median per request. A fixed per-request cost that grew sharply under concurrency
pointed at the storage layer rather than response size.

The cause was the single `Arc<Mutex<Connection>>` in `RelationalStore`. Every
read acquired the same mutex as every write, so concurrent SELECTs were fully
serialized even though SQLite in WAL mode is capable of serving multiple readers
concurrently. The agent list amplified this: assembling one directory entry read
the `agent:<id>` profile with a separate `settings()` call per agent, each taking
the same lock.

## Change

- Added a small pool of independent read connections (8, round-robin) alongside
  the single writer connection. Read-only `Store` methods acquire a pool
  connection; writes keep using the writer connection. In-memory stores and
  PostgreSQL stores fall back to the existing single connection, so behaviour
  there is unchanged.
- Added `settings_many()` to the `Store` trait and used it in `agent_views()` so
  all agent profiles are fetched in one query instead of one query per agent.
  The single-key `settings()` fast path was kept unchanged for all other callers.

The public API is unchanged: responses for `/api/v1/agents`, `/api/v1/tasks`,
`/api/v1/runs` and `/api/v1/sessions` are byte-for-byte identical before and
after.

## Before / after

In-process store benchmark, 20 readers x 40 reads (800 total), median of six
rounds across three independent runs:

| Build | Median batch wall time | Samples (ms) |
| --- | --- | --- |
| Before | ~6.7 ms | 6.3 - 6.8 |
| After | ~1.7 ms | 1.6 - 1.8 |

That is approximately a **3.8x reduction** in wall time for concurrent settings
reads at the store layer.

End-to-end HTTP loopback measurements were also collected but were dominated by
host noise (client process spawn and concurrent builds on a shared machine),
so they are not used as the controlled figure. They were directionally
consistent with the store-level result. The HTTP path additionally benefits from
 collapsing the per-agent profile reads into one query on the agent-list route.

## Verification

- `cargo test --workspace --locked`: all tests pass (including new regression
  tests for `settings_many` ordering, missing keys, consistency with `settings`,
  and concurrent reads through the pool).
- `cargo build --release --locked`: succeeds.
- API responses for the main read endpoints are byte-identical before/after.
