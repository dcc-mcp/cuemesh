# DCC Buddy context recall lab

This directory is standalone. It only benchmarks generated records and runs the
local encoder. It opens no listening sockets and needs no DCC, user history,
account credentials or CueMesh service.

## Measured example

Windows x64, CPython 3.12.13, SQLite 3.53.1, ONNX Runtime CPU 1.22.1,
tokenizers 0.21.4 and NumPy 2.2.6. See [results.json](results.json) for
the exact model, CPU, fixture digest and all 27 queries where at least one
method missed first place. Timing is machine-specific.

| 50-result search | Recall@1 | Recall@5 | MRR@50 | Search p50 / p95 (ms) | With encoding p50 / p95 (ms) |
|---|---:|---:|---:|---:|---:|
| FTS5 | 24/48 | 24/48 | 0.5035 | 0.71 / 1.45 | 0.71 / 1.45 |
| Cosine | 28/48 | 31/48 | 0.6296 | 3.95 / 6.93 | 9.79 / 17.52 |
| RRF + exact ID | 26/48 | 30/48 | 0.5836 | 4.66 / 9.18 | 10.57 / 21.53 |

With **untruncated** candidates, MRR was 0.5045, 0.6302 and 0.5776 in
the same order. Only hybrid Recall@5 changed, to 29/48. For example, the
Nuke tracking receipt (`r031`) moved from fourth to twentieth when RRF
included lower-ranked candidates.

Query encoding alone took 5.70 / 10.78 ms p50 / p95. Passage encoding
took 8.91 / 15.54 ms, 11.313 s for all 1,200 records. The three cold
worker replies arrived after 2.778, 1.977 and 2.062 s. Reopening SQLite
and searching with a prepared query took 0.97, 4.77 and 5.25 ms respectively.

| Method | Bulk DB / with encoding (ms) | 100 incremental DB / with encoding (ms) | Final KiB |
|---|---:|---:|---:|
| FTS5 | 74.7 / 74.7 | 955.2 / 955.2 | 596 |
| Cosine | 70.7 / 10,743.0 | 938.7 / 1,579.0 | 2,692 |
| RRF + exact ID | 664.0 / 11,336.4 | 1,370.4 / 2,010.7 | 3,048 |

One hybrid database commit took 469.6 ms, compared with a 12.4 ms p95.
No outliers were removed. Treat build timings as single-run observations.

All eight ID targets ranked first in FTS5 and hybrid. Cosine put
`RCPT-48271` seventh. Cosine performed best overall, but found only one
of eight cross-language targets in its top five. For “如何找回丢失的贴图路径”
the English repair note ranked 774th in the exhaustive cosine list.
The short query “黑帧” ranked its English receipt 981st. Repeated
topic-matched distractors, one relevant item per query and only eight
queries per group limit generalization to real project histories.

## Reproduce on Windows x64

Use CPython 3.12 with SQLite FTS5. Replace `py -3.12` with the path to your
3.12 interpreter if the Windows launcher does not list it. Run these PowerShell snippets from the repository
root. Only setup uses HTTPS. Pick a fresh directory outside the checkout for
`$lab`, or skip setup when reusing an already verified local cache.

```powershell
$lab = Join-Path $env:TEMP 'dcc-buddy-recall'
$src = 'tools/context_recall'
$model = Join-Path $lab 'model'
$py = Join-Path $lab 'venv/Scripts/python.exe'
$rev = '761b726dd34fb83930e26aab4e9ac3899aa1fa78'
New-Item -ItemType Directory -Path "$model/onnx" -ErrorAction Stop | Out-Null
py -3.12 -I -B -m venv "$lab/venv"
if ($LASTEXITCODE) { throw 'Python 3.12 venv failed' }
& $py -I -B -m pip install --no-cache-dir --no-compile --no-deps --only-binary=:all: -r "$src/requirements.txt"
if ($LASTEXITCODE) { throw 'CPU wheel installation failed' }
foreach ($name in @('tokenizer.json', 'onnx/model_quantized.onnx')) {
    curl.exe -q --proto '=https' --proto-redir '=https' --location --fail --silent --show-error --output "$model/$name" "https://huggingface.co/Xenova/multilingual-e5-small/resolve/$rev/$name"
    if ($LASTEXITCODE) { throw "Download failed for $name" }
}
```

Only the three wheel APIs in `requirements.txt` are used. The minimal
`--no-deps` environment deliberately omits package metadata dependencies for
other APIs, including Hub clients. This environment is dedicated to this tool.
`embed.py` checks the byte count and SHA-256 of both assets before parsing
the verified buffers. No downloaded Python, PyTorch, CUDA or model discovery
is involved. The exact pins are in `embed.py` and `results.json`.

```powershell
$env:RECALL_TEST_MODEL_DIR = $model
& $py -E -s -B "$src/test_recall.py" -v
if ($LASTEXITCODE) { throw 'Tests failed' }
$out = Join-Path $lab ("run-" + [guid]::NewGuid().ToString('N'))
& $py -E -s -B "$src/benchmark.py" --model-dir $model --output-dir $out --repeats 5
```

Each run creates a new directory containing three SQLite files, `samples.json`
(raw timings in ms and query order), `rankings.json` (all returned references),
`exhaustive_ranks.json` (all gold ranks without candidate truncation) and
`results.json` (conditions, per-group scores, timing distributions and failures).
The included report contains only synthetic data. The fixture hash covers
the ordered rows and labels. The ranking hash covers every returned reference.

## Offline worker

```powershell
& $py -I -B "$src/embed.py" --model-dir $model --stdio
```

Write one UTF-8 JSON object per line to the child process. Each accepted
request yields one flushed line with a single `vectors` array, one row of
384 finite floats per input in order. Close stdin to end the worker.

```jsonl
{"mode":"query","texts":["上次是谁在接手毛发？"]}
{"mode":"passage","texts":["毛发梳理转给云舟。","Review the groom before publishing."]}
```

- The caller supplies plain text. The worker prepends `query: ` or `passage: `
  and keeps up to 512 tokens including special tokens, truncating on the right.
  It pools the last hidden state over unmasked tokens and L2-normalizes in
  float32. Each text is inferred independently to keep dynamic quantization
  independent of its neighbours. CPU only, sequential execution, two intra-op
  threads, one inter-op thread, single-threaded BLAS and tokenizer.
- Exactly two fields, at most 64 texts, 16,384 Unicode characters per nonblank
  text, 1 MiB per UTF-8 line including LF. An empty array returns an empty
  array. Split longer histories upstream and retain the reference per chunk.
- A bad request returns `{"error":"invalid_request"}`, an oversized line
  returns `{"error":"line_too_long"}`, and an inference error returns
  `{"error":"inference_failed"}`. An invalid model exits nonzero. No request
  text is logged. The worker has no database access or scheduling authority.

## Retrieval protocol and measurements

- Seed 45023 generates 960 background records. The 48 hand-labelled items
  have one target each. Four extra copies per target include the query and
  differ in owner, ClientID, ContextID or DCC instance. This yields 1,200
  records, 1,008 eligible. Only summaries are encoded and indexed. The
  192 adversarial copies test filtering and are excluded from the rankings.
- The SQL predicates use a caller-authorized scope before the result limit.
  Only references leave the search functions. An empty instance grant returns
  nothing. Actual callers must authenticate the account, resolve the scoped
  reference on demand and recheck grants. Scheduling stays with the personal
  agent. This lab does not issue grants, invoke tools or implement a production
  auth boundary. FTS5 corpus statistics are shared within the synthetic file.
- FTS5 uses NFKC, case folding, ASCII alphanumeric terms, Han unigrams and
  adjacent bigrams, then `unicode61` and BM25. Quoted query terms are ORed.
  Multi-character Han runs use bigrams for queries. This is a local baseline,
  independent of the server's production tokenizer and query builder.
- Cosine search reads every authorized unit vector from SQLite on each query,
  packs the little-endian 384-dimensional float32 blobs and computes exact
  NumPy dot products. Memory and work scale with the eligible row count.
- Hybrid combines the first 50 results of each method with equal-weight
  reciprocal rank fusion, summing `1 / (60 + rank)` from rank one. A separate
  SQLite index admits exact whole identifiers even outside those lists.
  Sort by distinct matching ID count, then fused score, then reference.
  Mixed letter/digit tokens and dotted versions qualify. Bare frame numbers
  do not. There is no relevance tuning or model training in the harness.
- Each measured method returns up to 50 references. Recall@k is the fraction
  of queries whose target is in the first k. MRR is the mean reciprocal
  one-based target rank with zero for absence. The separate exhaustive pass
  removes both the input and output limits. That can change RRF order.
  Accuracy counts each query once. Repeated rankings must match exactly.
- Three fresh CPython children time process start through the first JSONL reply.
  OS file caches are left alone. Warm timings follow one initial query and one
  reopened search per method. Five shuffled passes give 240 observations per
  method, with method order shuffled per query. Percentiles use linear
  interpolation. Search includes SQLite access, allocation, ranking and
  reference extraction. Encoding includes prefix, tokenization, inference
  and pooling. Combined timings sum paired samples before computing
  percentiles. They exclude IPC, payload fetches and authorization logic.
- Each file uses DELETE journaling, synchronous FULL and an 8 MiB SQLite
  page-cache budget. Bulk cost includes schema creation and a single transaction
  of 1,100 records. The last 100 inserts commit separately. Both vector
  methods reuse the same measured passage embeddings. Combined costs add
  the corresponding encoding times. Disk figures include summaries and
  indexes after closing each file. The two shared model files total
  135,390,915 bytes, separate from database and virtual environment sizes.
