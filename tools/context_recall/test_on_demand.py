"""Gate and scope checks without starting a model or writing a database."""

from dataclasses import replace
import io
import json
import os
from pathlib import Path
import unittest

from benchmark_on_demand import HERE, STRATEGIES, in_top_five, open_snapshot, slices
from corpus import CASES, SCOPE, corpus
from embed import MAX_LINE, serve
from on_demand import ON_DEMAND, ON_DEMAND_RRF, OnDemandSearch, strong_text
from retrieval import HYBRID


class Rules(unittest.TestCase):
    def test_token_coverage_and_margin(self):
        self.assertTrue(strong_text("穿模", ["服装穿模修复"]))
        self.assertFalse(strong_text("穿模", ["服装穿模修复", "另一次穿模"]))
        self.assertFalse(strong_text("camera track", ["camera", "other"]))
        self.assertFalse(strong_text("Maya camera track smoke cache", ["Maya camera"]))
        self.assertTrue(strong_text("Maya camera track cache", ["MAYA Camera", "cache"]))
        self.assertFalse(strong_text("Maya camera track cache", ["Maya camera", "track cache"]))
        self.assertFalse(strong_text("的", ["的"]))
        self.assertFalse(strong_text("黑帧", []))

    def test_language_labels_are_reporting_only(self):
        groups = [slices(case) for case in CASES]
        for label, count in (("zh", 24), ("mixed", 19), ("en", 4), ("id_only", 1),
                             ("topic/cross_language", 8), ("zh_to_en", 7), ("en_to_zh", 3)):
            self.assertEqual(sum(label in group for group in groups), count)

    def test_error_lines_are_bounded_and_recoverable(self):
        class Failure:
            def encode(self, mode, texts):
                raise RuntimeError("synthetic_private_string")

        source = io.BytesIO(b"\xff\n" + b"x" * (MAX_LINE + 1) + b"\n"
                            b'{"mode":"query","texts":["synthetic_private_string"]}\n{}\n')
        out = io.BytesIO()
        serve(Failure(), source, out)
        self.assertNotIn(b"synthetic_private_string", out.getvalue())
        self.assertEqual([json.loads(line)["error"] for line in out.getvalue().splitlines()],
                         ["invalid_request", "line_too_long", "inference_failed", "invalid_request"])

    def test_example_matches_independent_counts(self):
        report = json.loads((HERE / "on_demand_results.json").read_text(encoding="utf-8"))
        baseline = json.loads((HERE / "results.json").read_text(encoding="utf-8"))
        self.assertEqual(report["conditions"]["baseline_rankings_sha256"], baseline["rankings_sha256"])
        self.assertEqual([p["worker_started"] for p in report["startup"]], [False, False, True])
        for method in STRATEGIES:
            stats = report["overall"][method]
            hits = sum(in_top_five(c["rank"][method]) for c in report["cases"])
            self.assertEqual(hits, stats["hits_at_5"])
            if method in baseline["overall"]:
                self.assertEqual(hits, baseline["overall"][method]["hits_at_5"])
        for method in (ON_DEMAND, ON_DEMAND_RRF):
            calls = sum(c["route"] == "semantic" for c in report["cases"])
            self.assertEqual(report["overall"][method]["semantic_calls"], calls * report["conditions"]["repeats"])


class NeedsEncoding(Exception):
    """Stop at the gate. These tests never invent a vector."""


def trace_query(_query):
    raise NeedsEncoding()


@unittest.skipUnless(os.environ.get("RECALL_INDEX_DIR"), "set RECALL_INDEX_DIR to the synthetic snapshot")
class SnapshotTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        root = Path(os.environ["RECALL_INDEX_DIR"])
        cls.db = open_snapshot(root / f"{HYBRID}.sqlite")
        cls.addClassCleanup(cls.db.close)
        cls.search = OnDemandSearch(cls.db, SCOPE)

    def test_reference_and_id_scope(self):
        for case in CASES:
            ref = case.target.ref
            self.assertEqual(self.search.recall(ref, trace_query), ("reference", [ref]))
            for boundary in ("owner", "client", "context", "instance"):
                with self.assertRaises(NeedsEncoding):
                    self.search.recall(f"{boundary}-{ref}", trace_query)
        denied = OnDemandSearch(self.db, replace(SCOPE, instances=("Blender-1",)))
        for query in ("r001", "RCPT-48271"):
            with self.assertRaises(NeedsEncoding):
                denied.recall(query, trace_query)
        empty = OnDemandSearch(self.db, replace(SCOPE, instances=()))
        self.assertEqual(empty.recall("r001", trace_query), ("empty", []))

    def test_partial_ambiguous_and_whole_ids(self):
        for query in ("v103", "RCPT-482710", "v103 v999999"):
            with self.assertRaises(NeedsEncoding):
                self.search.recall(query, trace_query)
        route, refs = self.search.recall("v103 v104", trace_query)
        self.assertEqual((route, refs[0]), ("id", "r004"))

    def test_all_routes_replay_without_model(self):
        report = json.loads((HERE / "on_demand_results.json").read_text(encoding="utf-8"))
        allowed = {doc.ref for doc in corpus() if doc.instance in SCOPE.instances and
                   (doc.owner, doc.client, doc.context) == (SCOPE.owner, SCOPE.client, SCOPE.context)}
        self.assertEqual(len(allowed), 1008)
        for case in report["cases"]:
            with self.subTest(ref=case["gold"]):
                if case["route"] == "semantic":
                    with self.assertRaises(NeedsEncoding):
                        self.search.recall(case["query"], trace_query)
                else:
                    route, refs = self.search.recall(case["query"], trace_query)
                    self.assertEqual(route, case["route"])
                    self.assertEqual(refs[:5], case["on_demand_top5"])
                    self.assertTrue(allowed.issuperset(refs))


if __name__ == "__main__":
    unittest.main()
