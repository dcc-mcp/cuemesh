"""Rebuild three independent SQLite indexes from synthetic history and measure them."""

import argparse
from collections import Counter
from contextlib import closing, ExitStack
from dataclasses import asdict
import hashlib
import json
import os
from pathlib import Path
import random
import sqlite3
import subprocess
import sys
import time

from corpus import CASES, SCOPE, SEED, Record, corpus
from embed import ASSETS, DIM, MAX_TOKENS, REVISION, Encoder, np, ort
from retrieval import CACHE_KIB, DEPTH, FTS, METHODS, RRF_K, Search, connect, create, insert
import tokenizers

INCREMENT = 100
COLD_RUNS = 3
HERE = Path(__file__).resolve().parent


def elapsed(start: float) -> float:
    return (time.perf_counter() - start) * 1000


def distribution(samples: list[float]) -> dict:
    p50, p95 = np.percentile(samples, [50, 95], method="linear")
    return {"n": len(samples), "p50_ms": round(float(p50), 4), "p95_ms": round(float(p95), 4)}


def cold_worker(model_dir: Path) -> float:
    """Fresh CPython process to first complete reply. Does not evict OS file cache."""
    line = json.dumps({"mode": "query", "texts": [CASES[8].query]}).encode() + b"\n"
    cmd = [sys.executable, "-I", "-B", str(HERE / "embed.py"), "--model-dir", str(model_dir), "--stdio"]
    start = time.perf_counter()
    with subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as child:
        child.stdin.write(line)
        child.stdin.close()
        result = child.stdout.readline()
        duration = elapsed(start)
        if child.wait(timeout=30) != 0 or len(json.loads(result)["vectors"][0]) != DIM:
            raise RuntimeError("cold encoder failed")
    return duration


def encode_history(encoder: Encoder, rows: list[Record]) -> tuple[list[np.ndarray], list[float]]:
    vectors, timings = [], []
    for doc in rows:
        start = time.perf_counter()
        vector = encoder.encode("passage", [doc.text])[0]
        timings.append(elapsed(start))
        vectors.append(vector)
    return vectors, timings


def build(path: Path, method: str, rows: list[Record], vectors: list[np.ndarray],
          passage_ms: list[float]) -> tuple[dict, list[float]]:
    start = time.perf_counter()
    with closing(connect(path)) as db:
        create(db, method)
        with db:
            for i, doc in enumerate(rows[:-INCREMENT]):
                insert(db, method, doc, vectors[i] if method != FTS else None)
        bulk_ms = elapsed(start)
        bulk_bytes = path.stat().st_size
        updates = []
        for i in range(len(rows) - INCREMENT, len(rows)):
            start = time.perf_counter()
            with db:
                insert(db, method, rows[i], vectors[i] if method != FTS else None)
            updates.append(elapsed(start))
        if db.execute("SELECT count(*) FROM docs").fetchone()[0] != len(rows):
            raise RuntimeError("incomplete index")
    encode = passage_ms if method != FTS else [0.0] * len(rows)
    costs = [a + b for a, b in zip(updates, encode[-INCREMENT:], strict=True)]
    return {
        "bulk_db_ms": round(bulk_ms, 3),
        "bulk_plus_encoding_ms": round(bulk_ms + sum(encode[:-INCREMENT]), 3),
        "bulk_bytes": bulk_bytes,
        "increment_db_ms": round(sum(updates), 3),
        "increment_plus_encoding_ms": round(sum(costs), 3),
        "per_insert_db": distribution(updates),
        "max_insert_db_ms": round(max(updates), 4),
        "per_insert_plus_encoding": distribution(costs),
        "final_bytes": path.stat().st_size,
    }, updates


def authorized(doc: Record) -> bool:
    return (doc.owner == SCOPE.owner and doc.client == SCOPE.client
            and doc.context == SCOPE.context and doc.instance in SCOPE.instances)


def check_refs(refs: list[str], allowed: set[str]) -> None:
    if not allowed.issuperset(refs) or len(refs) != len(set(refs)):
        raise RuntimeError("unauthorized or duplicate reference")


def rank_of(refs: list[str], gold: str) -> int | None:
    return refs.index(gold) + 1 if gold in refs else None


def exhaustive_ranks(indexes: dict[str, Search], vectors: dict[str, np.ndarray],
                     allowed: set[str]) -> dict:
    """Repeat the quality check without truncating either input list to RRF."""
    ranks = {method: {} for method in METHODS}
    for method, index in indexes.items():
        search = Search(index.db, SCOPE, depth=len(allowed))
        for case in CASES:
            gold = case.target.ref
            refs = search.rank(method, case.query, None if method == FTS else vectors[gold])
            check_refs(refs, allowed)
            if method != FTS and len(refs) != len(allowed):
                raise RuntimeError("incomplete dense ranking")
            ranks[method][gold] = rank_of(refs, gold)
    return ranks


def measure(encoder: Encoder, indexes: dict[str, Search], allowed: set[str],
            repeats: int) -> tuple[dict, dict, dict, dict]:
    rng = random.Random(SEED)
    vectors = {}
    rankings = {method: {} for method in METHODS}
    raw = {"case_order": [], "query_encoding": [], **{method: [] for method in METHODS}}
    order = list(range(len(CASES)))
    methods = list(METHODS)
    for _ in range(repeats):
        rng.shuffle(order)
        for i in order:
            case = CASES[i]
            raw["case_order"].append(case.target.ref)
            start = time.perf_counter()
            vector = encoder.encode("query", [case.query])[0]
            raw["query_encoding"].append(elapsed(start))
            vectors[case.target.ref] = vector
            rng.shuffle(methods)
            for method in methods:
                start = time.perf_counter()
                refs = indexes[method].rank(method, case.query, None if method == FTS else vector)
                raw[method].append(elapsed(start))
                check_refs(refs, allowed)
                previous = rankings[method].setdefault(case.target.ref, refs)
                if previous != refs:
                    raise RuntimeError("unstable ranking across repetitions")
    latency = {"query_encoding": distribution(raw["query_encoding"])}
    for method in METHODS:
        latency[method] = {"search": distribution(raw[method])}
        if method != FTS:
            paired = [a + b for a, b in zip(raw[method], raw["query_encoding"], strict=True)]
            latency[method]["search_plus_encoding"] = distribution(paired)
    return rankings, latency, raw, exhaustive_ranks(indexes, vectors, allowed)


def metrics(ranks: list[int | None]) -> dict:
    n = len(ranks)
    first = sum(rank == 1 for rank in ranks)
    five = sum(rank is not None and rank <= 5 for rank in ranks)
    return {"n": n, "hits_at_1": first, "hits_at_5": five,
            "recall_at_1": round(first / n, 6), "recall_at_5": round(five / n, 6),
            "mrr": round(sum(1 / rank for rank in ranks if rank) / n, 6)}


def evaluate(rankings: dict, rows: list[Record], full: dict) -> dict:
    texts = {doc.ref: doc.text for doc in rows if authorized(doc)}
    ranks = {method: {} for method in METHODS}
    failures = []
    for case in CASES:
        gold = case.target.ref
        misses = {}
        for method in METHODS:
            refs = rankings[method][gold]
            rank = rank_of(refs, gold)
            ranks[method][gold] = rank
            if rank != 1:
                misses[method] = {"rank": rank, "exhaustive_rank": full[method][gold],
                                  "top5": refs[:5], "first": texts[refs[0]] if refs else None}
        if misses:
            failures.append({"query": case.query, "gold": gold, "misses": misses})
    groups = sorted({case.group for case in CASES})
    return {
        "overall": {m: metrics(list(ranks[m].values())) for m in METHODS},
        "exhaustive": {m: metrics(list(full[m].values())) for m in METHODS},
        "groups": {g: {m: metrics([ranks[m][c.target.ref] for c in CASES if c.group == g])
                       for m in METHODS} for g in groups},
        "failures": failures,
    }


def conditions(rows: list[Record], repeats: int) -> dict:
    fixture = {"rows": [asdict(doc) for doc in rows], "cases": [asdict(c) for c in CASES]}
    digest = hashlib.sha256(json.dumps(fixture, sort_keys=True, ensure_ascii=False).encode()).hexdigest()
    return {
        "python": sys.version, "os": sys.platform,
        "os_release": list(sys.getwindowsversion()[:3]) if sys.platform == "win32" else os.uname().release,
        "cpu": os.environ.get("PROCESSOR_IDENTIFIER", "unspecified"),
        "sqlite": sqlite3.sqlite_version, "numpy": np.__version__, "tokenizers": tokenizers.__version__,
        "onnxruntime": ort.__version__, "provider": "CPUExecutionProvider",
        "intra_threads": 2, "inter_threads": 1, "batch": 1, "max_tokens": MAX_TOKENS,
        "model": "Xenova/multilingual-e5-small", "revision": REVISION,
        "assets": {key: {"bytes": size, "sha256": sha} for key, (size, sha) in ASSETS.items()},
        "seed": SEED, "fixture_sha256": digest, "rows": len(rows),
        "kinds": dict(Counter(doc.kind for doc in rows)), "authorized": sum(map(authorized, rows)),
        "scope": asdict(SCOPE), "increment": INCREMENT, "queries": len(CASES), "repeats": repeats,
        "depth": DEPTH, "rrf_k": RRF_K, "model_bytes": sum(size for size, _ in ASSETS.values()),
        "sqlite_cache_kib": CACHE_KIB, "journal": "DELETE", "synchronous": "FULL",
    }


def save(path: Path, obj: dict) -> None:
    path.write_text(json.dumps(obj, ensure_ascii=False, indent=2) + "\n", encoding="utf-8", newline="\n")


def run(model_dir: Path, output: Path, repeats: int) -> dict:
    rows = corpus()
    allowed = {doc.ref for doc in rows if authorized(doc)}
    if any(c.target.ref not in allowed for c in CASES):
        raise ValueError("inaccessible target")
    output.mkdir(parents=True, exist_ok=False)
    cold = [round(cold_worker(model_dir), 3) for _ in range(COLD_RUNS)]
    start = time.perf_counter()
    encoder = Encoder(model_dir)
    init_ms = elapsed(start)
    start = time.perf_counter()
    warm = encoder.encode("query", [CASES[8].query])[0]
    first_ms = elapsed(start)
    vectors, passage_ms = encode_history(encoder, rows)
    report = {
        "conditions": conditions(rows, repeats),
        "startup": {"worker_to_first_reply_ms": cold, "encoder_init_ms": round(init_ms, 3),
                    "first_query_ms": round(first_ms, 3)},
        "passage_encoding": {**distribution(passage_ms), "total_ms": round(sum(passage_ms), 3)},
        "indexes": {},
    }
    raw = {"passage_ms": passage_ms, "insert_ms": {}}
    for method in METHODS:
        stats, updates = build(output / f"{method}.sqlite", method, rows, vectors, passage_ms)
        report["indexes"][method] = stats
        raw["insert_ms"][method] = updates
    del vectors
    with ExitStack() as stack:
        indexes = {}
        for method in METHODS:
            start = time.perf_counter()
            db = stack.enter_context(closing(connect(output / f"{method}.sqlite")))
            indexes[method] = Search(db, SCOPE)
            indexes[method].rank(method, CASES[8].query, None if method == FTS else warm)
            report["indexes"][method]["reopen_first_search_ms"] = round(elapsed(start), 4)
        rankings, latency, raw["queries_ms"], full = measure(encoder, indexes, allowed, repeats)
    report["latency"] = latency
    report["rankings_sha256"] = hashlib.sha256(json.dumps(rankings, sort_keys=True).encode()).hexdigest()
    report.update(evaluate(rankings, rows, full))
    save(output / "exhaustive_ranks.json", full)
    save(output / "samples.json", raw)
    save(output / "rankings.json", rankings)
    save(output / "results.json", report)
    return report


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--model-dir", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True, help="new directory outside the checkout")
    parser.add_argument("--repeats", type=int, default=5)
    args = parser.parse_args()
    if args.repeats < 1 or args.output_dir.resolve().is_relative_to(HERE.parents[1]):
        parser.error("use positive repeats and a new output directory outside the checkout")
    report = run(args.model_dir, args.output_dir, args.repeats)
    print(json.dumps({k: v for k, v in report.items() if k not in ("failures", "conditions")}, indent=2))


if __name__ == "__main__":
    main()
