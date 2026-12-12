# DCC Buddy on-demand context recall

[Measured report](on_demand_results.json) · [Routing code](on_demand.py) ·
[Original benchmark](README.md)

## Results on the existing synthetic snapshot

**ID first, then strong text, then cosine** found 34 of 48 targets in the
first five. The gate avoided 15 of 48 encodings (31.25%). Its warm p50 and
p95 both exceeded always-on cosine in this run. The main observed benefits
were fewer calls, higher Top-5 hit count and delaying model startup.

| Method | Real query encodings | Top-5 | Top-1 | Warm end-to-end p50 / p95 (ms) |
|---|---:|---:|---:|---:|
| FTS5 | 0/240 | 24/48 | 24/48 | 0.63 / 1.24 |
| Cosine | 240/240 | 31/48 | 28/48 | 13.24 / 16.17 |
| RRF + exact ID | 240/240 | 30/48 | 26/48 | 14.33 / 17.63 |
| On demand, cosine fallback | 165/240 | 34/48 | 31/48 | 13.47 / 17.58 |
| On demand, RRF fallback | 165/240 | 30/48 | 26/48 | 13.49 / 17.19 |

The two on-demand variants made identical routing decisions. Keeping RRF on
weak hits preserved the original RRF Top-5 count. Switching the weak branch to
cosine recovered four targets (r021, r028, r047, r048). Relative to always-on
cosine, the fast paths recovered r001, r007 and r016. This small fixture
was already available when designing the gate. It is not a held-out test.

| On-demand path | Queries | Top-5 with cosine fallback | Warm p50 / p95 (ms) |
|---|---:|---:|---:|
| Unique full ID match | 9 | 9/9 | 1.01 / 1.58 |
| Strong text | 6 | 6/6 | 0.50 / 1.27 |
| Semantic fallback | 33 | 19/33 | 14.54 / 18.00 |

Before warm-up, `RCPT-48271` and `穿模` returned in 2.22 ms and 0.40 ms
without starting a worker. The next request, `滑步`, started the only worker
and took **3.244 s** through ranking. This is a single cold-process observation
with ordinary OS file caching. Database opening and Python harness imports
are outside the timer. Passage embeddings already existed in the snapshot.

## Decision rule

1. Use a caller-authorized account, ClientID, ContextID and DCC instance set.
   No instances means no result. Resolve a literal record reference within
   that scope before any model call.
2. Check the original normalized whole IDs and FTS5 ranking. If exactly one
   scoped record contains **all** distinct IDs, rank that record first and
   fill from the exact and lexical candidates. Missing, partial or ambiguous
   IDs go to semantic fallback. A shared version alone cannot claim a hit.
3. With no IDs, form distinct query terms of at least two characters using
   the existing Han bigrams and ASCII words. Count their overlap with each
   of the first five BM25 summaries. The leader must cover at least half the
   terms, at least two terms (one for a single-term query), and strictly
   more than every runner-up. Only these scoped summaries are inspected.
4. Otherwise encode the query once. Rank by exact cosine over scoped SQLite
   vectors, retaining the existing whole-ID priority. The control variant
   uses the original RRF with the same lexical list and ID counts. Both
   variants return references only. The caller still owns authorization,
   payload resolution and scheduling.

## Language coverage and misses

The first four rows partition queries by script. Mixed includes DCC names
and alphanumeric tickets within Chinese questions. A standalone receipt ID
is counted separately. The last three rows overlap the script partition.

| Query slice | Encoded on demand | FTS5 hits | Cosine hits | RRF + ID hits | On demand cosine hits | On demand RRF hits |
|---|---:|---:|---:|---:|---:|---:|
| Chinese | 18/24 | 8 | 13 | 12 | 14 | 12 |
| English | 4/4 | 0 | 2 | 1 | 2 | 1 |
| Mixed | 11/19 | 15 | 16 | 16 | 17 | 16 |
| ID only | 0/1 | 1 | 0 | 1 | 1 | 1 |
| Original cross-language group | 8/8 | 0 | 1 | 0 | 1 | 0 |
| Chinese to English, including two short queries | 7/7 | 0 | 0 | 0 | 0 | 0 |
| English to Chinese | 3/3 | 0 | 1 | 0 | 1 | 0 |

Every cross-language case reached the encoder. The Chinese-to-English
misses were 黑帧, 漏光, 如何找回丢失的贴图路径, 谁负责清掉绿幕反色,
让布料稳定下来再开拍, 镜头边缘变形的校正回执 and 打包外部资源的结果.
English-to-Chinese queries missed “why does the glass look opaque” and
“where did the smoke vanish” (rank 19). Only “recover the broken facial
controls” hit, at rank 1 with cosine and 6 with RRF.

The other five misses were Blender 里应用缩放前的提醒 (32), Houdini 的 UV
展开计划 (8), 哪段需要重算落石 (6), 渲染队列卡住以后怎么恢复的 (32) and
镜头抖得厉害的补救方案 (14). The JSON report includes per-query ranks and
the on-demand Top-5 references. A null rank means absent from the 50 results.

## Reproduce offline

Point `$lab` at the existing lab containing `venv`, `model` and the original
synthetic `run-03` directory. Run from the repository root.

```powershell
$src = 'tools/context_recall'
$py = Join-Path $lab 'venv/Scripts/python.exe'
$env:RECALL_INDEX_DIR = Join-Path $lab 'run-03'
& $py -E -s -B "$src/test_on_demand.py" -v
& $py -E -s -B "$src/benchmark_on_demand.py" --index-dir $env:RECALL_INDEX_DIR --model-dir "$lab/model" --repeats 5
```

By default the benchmark prints JSON. Optional `--output` and `--samples`
take new filenames. The latter stores per-method triples of gold reference,
total milliseconds and worker milliseconds (null for skipped encoding).
Use only the closed synthetic databases generated by `benchmark.py`.
They are opened read-only and immutable. Both gated variants use the hybrid
database. The harness verifies the fixture, model revision, file pins and
the entire original three-method ranking digest. It checks scope, duplicate
references, call counts, stable rankings and identical gate decisions.

All five methods see the same 48 queries over five seeded, shuffled rounds.
Method order also varies per query. Each semantic method sends its own fresh
request over the same serial pipe. No query vectors are shared. Timing starts
before routing and stops after ranking, including any JSONL I/O, encoding,
response validation, SQLite reads and scoring. One warm-up per method and
the three startup probes are excluded. Accuracy counts each label once.
Worker errors fail the benchmark to avoid counting a degraded run as success.

## Rust worker contract

Launch the lab's Python with `-I -B tools/context_recall/embed.py --model-dir
<lab>/model --stdio`. The root contains `tokenizer.json` and
`onnx/model_quantized.onnx`. There is no handshake or request ID. Keep one
request in flight. Flush one UTF-8 JSON line, then read one response line.

- Send exactly `{"mode":"query","texts":["…"]}` or use `"passage"` for
  indexing. The worker adds E5 prefixes. A request accepts 0–64 nonblank
  strings of up to 16,384 Unicode characters each and at most 1 MiB total
  including LF. Tokenization truncates on the right at 512 tokens.
- Expect `{"vectors":[[...]]}` in input order. Validate row count, 384
  finite float32 values per row and near-unit length. Empty input yields
  an empty vector list.
- The per-line errors `invalid_request`, `line_too_long` and
  `inference_failed` arrive as `{"error":"..."}`. The worker continues.
  Initialization failure exits 1 with a generic diagnostic. Closing stdin
  ends a healthy worker. Keep stderr separate from protocol output.
- The caller can retain the scoped text results if encoding
  fails. Allow for cold startup separately. On timeout, unexpected EOF or
  malformed response, discard the pipe and reap the process before the
  next lazy launch. A late reply cannot be correlated safely. Never log
  request text or attach account, permission or scheduling data to the line.
