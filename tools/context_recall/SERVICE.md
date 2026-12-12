# Local history and memory replay

This exercise drives the real CueMesh HTTP handlers in process. It needs no editor, open port, account data or remote inference service. Use the pinned CPU setup in [the lab instructions](README.md#reproduce-on-windows-x64).

## Reproduction

Run from a trusted CueMesh checkout. Keep the model directory private. The test creates fresh in-memory account stores, maps the 1,200 generated passages to messages, and queries a single visible session. The 192 distractors belong to another account, client or session. The instance distractors are represented by a separate session. The test checks those isolation boundaries. Editor ownership is covered by the separate Desktop broker tests.

```powershell
$env:CUEMESH_RECALL_HOME = $lab
$env:CUEMESH_RECALL_FIXTURE = Join-Path $lab ("history-" + [guid]::NewGuid().ToString("N") + ".json")
& $py -I -B tools/context_recall/export_service_fixture.py $env:CUEMESH_RECALL_FIXTURE
if ($LASTEXITCODE) { throw "Failed to export the generated fixture" }
cargo test --release --locked -p cuemesh-server --lib local_recall::benchmark::service_benchmark -- --ignored --nocapture --test-threads=1
```

## Initial service measurements

Windows x64, release build, one local E5 worker, 48 labelled queries, one measured request per query and mode. The lab used this same dataset while developing its routing strategy, so these numbers are descriptive. The test does not estimate real customer recall. The first semantic response arrived in 2.34 seconds, scored 16 passages and reported 992 pending. Background indexing completed in 18.60 seconds from the first request. The table measures subsequent searches, including the local worker and HTTP handler, without network transport. Text queries also cover the initial incremental lexical backfill.

| Requested retrieval | Top 1 | Top 5 | Query encodings | Median | P95 |
| --- | ---: | ---: | ---: | ---: | ---: |
| text | 26/48 | 28/48 | 0/48 | 6.01 ms | 12.61 ms |
| semantic | 28/48 | 31/48 | 48/48 | 17.60 ms | 22.65 ms |
| auto | 31/48 | 34/48 | 33/48 | 19.71 ms | 25.92 ms |

Exact identifier cases scored 8/8 for text and auto. Auto recovered just one of eight cross-language cases. A separate [Python experiment](ON_DEMAND.md) measures the retrieval strategies on prebuilt reference tables with five repetitions. Its absolute timings and full-text scores differ because it uses different tokenization, grouping, storage and projection paths.

For production tuning, measure a held-out local set with real query distributions. Record indexing backlog, first response, warm latency, top-k recall, storage per retained message and the proportion of requests that need encoding. Verify that a forgotten or hidden record can no longer be returned. Do not include raw user history in reports.

## Reviewed vocabulary experiment

The same test now adds a separate training session after measuring the original
three modes. Eight bilingual corrections each have two phrasings and one new
passage. The search algorithm can take up to eight rounds. It ranks candidates
using only those 16 training queries. The 48 public queries are used for final
acceptance and a second search through the normal HTTP route after promotion.
Training and evaluation are filtered to their respective sessions.

In the Windows x64 CPU run, six edits passed after 82 distinct evaluations.
The test compared the following results with one local E5 worker.

| Mode | Top 1 | Top 5 | Cross-language Top 5 | Identifier Top 5 | Query encodings |
| --- | ---: | ---: | ---: | ---: | ---: |
| Auto, empty playbook | 31/48 | 34/48 | 1/8 | 8/8 | 33/48 |
| Auto, approved playbook | 37/48 | 40/48 | 6/8 | 8/8 | 27/48 |

The corrections were chosen with knowledge of the public benchmark. These numbers
describe this fixture and the routing mechanism. They cannot predict accuracy on
new customer data. The test checks scope, strict overall improvement, retention
of the existing first-place and Top-5 hits and all eight identifier cases.
