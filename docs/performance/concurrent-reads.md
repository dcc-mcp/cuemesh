# Concurrent read latency

This note records the profiling, root cause, and before/after measurements for
reducing the latency of concurrent read queries against the local SQLite store.

## Baseline and methodology

Both builds are release builds of the same project, run on the same host against
an equivalent freshly created database. Two reproducible harnesses are included
in the repository:

- an HTTP loopback harness (`cargo run --release -p cuemesh-cli --example
  http_concurrency_bench -- <base-url> 20 8`) that sends 20 concurrent
  `GET /api/v1/agents` requests over a single pooled reqwest client for 8 rounds,
  verifies every response succeeds and is byte-identical, and reports serial,
  batch and per-request latency;
- an in-process store harness (`cargo run --release -p cuemesh-persist --example
  concurrency_bench -- <db-path>`) that issues 800 concurrent `settings()` reads
  from 20 Tokio tasks to isolate store lock contention.

Using a pooled in-process client (rather than spawning a process per request)
keeps client overhead out of the HTTP numbers. Each harness warms up before
recording samples and reports medians.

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

HTTP loopback benchmark, 20 concurrent `GET /api/v1/agents` requests x 6 rounds
(120 requests per round, all successful, identical 2411-byte response body).
Baseline and optimized servers were measured in an interleaved A/B, three rounds
each to cancel machine drift; values below are the median across rounds:

| Build | Serial median | Batch median | Request median |
| --- | --- | --- | --- |
| Before | 0.39 ms | 3.52 ms | 2.59 ms |
| After | 0.42 ms | 1.87 ms | 1.20 ms |

Concurrent per-request median latency drops by roughly **54%** and the whole
20-request batch by roughly **47%**, while serial latency is effectively
unchanged and every response is byte-identical. Tail latency (p90/max) was
noisy on the shared host because of occasional scheduling outliers, so the
median is used as the controlled figure.

In-process store benchmark, 20 readers x 40 reads (800 total), median of six
rounds across three independent runs:

| Build | Median batch wall time | Samples (ms) |
| --- | --- | --- |
| Before | ~6.7 ms | 6.3 - 6.8 |
| After | ~1.7 ms | 1.6 - 1.8 |

That is approximately a **3.8x reduction** in wall time for concurrent settings
reads at the store layer.

## Verification

- `cargo test --workspace --locked`: all tests pass (including new regression
  tests for `settings_many` ordering, missing keys, consistency with `settings`,
  and concurrent reads through the pool).
- `cargo build --release --locked`: succeeds.
- API responses for the main read endpoints are byte-identical before/after.
