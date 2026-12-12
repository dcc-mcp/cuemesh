"""No GUI, service, downloads or user history. Pass the pinned local model directory."""

from dataclasses import replace
import json
import os
from pathlib import Path
import subprocess
import sys
import unittest
from unittest.mock import patch

from benchmark import authorized, metrics
from corpus import CASES, SCOPE, Record, corpus
from embed import ASSETS, DIM, MAX_CHARS, MAX_LINE, MAX_TEXTS, MAX_TOKENS, Encoder, np, verified_bytes
from retrieval import HYBRID, METHODS, Search, connect, create, fuse, identifiers, insert


class FixtureTests(unittest.TestCase):
    def test_fixture_and_labels(self):
        rows = corpus()
        self.assertEqual(rows, corpus())
        self.assertEqual(len({doc.ref for doc in rows}), 1200)
        self.assertEqual(sum(map(authorized, rows)), 1008)
        self.assertEqual(len({case.query for case in CASES}), 48)
        self.assertEqual({doc.kind for doc in rows}, {"chat", "plan", "task", "marker", "receipt", "handoff"})
        for case in CASES:
            self.assertIn(case.target, rows)
            self.assertTrue(authorized(case.target))
            traps = [doc for doc in rows if doc.ref.endswith("-" + case.target.ref)]
            self.assertEqual(len(traps), 4)
            self.assertFalse(any(map(authorized, traps)))

    def test_identifiers_are_whole_tokens(self):
        self.assertEqual(identifiers("找ＲＣＰＴ-48271, RCPT-48271，v103 与 2.14.7 第 10 帧"),
                         ["2.14.7", "rcpt-48271", "v103"])
        self.assertNotIn("sim-307", identifiers("SIM-3070"))
        self.assertEqual(identifiers("SQ08_SH025下雨"), ["sq08_sh025"])

    def test_fusion_and_metrics(self):
        self.assertEqual(fuse(["b", "a"], ["a", "b"], {}), ["a", "b"])
        self.assertEqual(fuse(["b"], ["b"], {"a": 2, "b": 1}), ["a", "b"])
        summary = metrics([1, 2, 5, 6, None])
        self.assertEqual(summary["recall_at_1"], .2)
        self.assertEqual(summary["recall_at_5"], .6)
        self.assertAlmostEqual(summary["mrr"], (1 + .5 + .2 + 1 / 6) / 5, places=6)


@unittest.skipUnless(os.environ.get("RECALL_TEST_MODEL_DIR"), "set RECALL_TEST_MODEL_DIR for real E5 tests")
class ModelTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.root = Path(os.environ["RECALL_TEST_MODEL_DIR"])
        cls.encoder = Encoder(cls.root)

    def test_cpu_prefix_pooling_and_request_independence(self):
        encoder = self.encoder
        self.assertEqual(encoder.session.get_providers(), ["CPUExecutionProvider"])
        self.assertEqual(encoder.session.get_session_options().intra_op_num_threads, 2)
        text = "重新导出 Maya cache"
        output = encoder.encode("query", [text, "另一条 unrelated message"])
        self.assertEqual(output.shape, (2, DIM))
        self.assertEqual(output.dtype, np.float32)
        np.testing.assert_allclose(np.linalg.norm(output, axis=1), 1, atol=1e-6)
        np.testing.assert_array_equal(encoder.encode("query", [text])[0], output[0])
        self.assertFalse(np.array_equal(encoder.encode("passage", [text])[0], output[0]))
        ids = np.array([encoder.tokenizer.encode("query: " + text).ids], dtype=np.int64)
        hidden, = encoder.session.run(None, {"input_ids": ids, "attention_mask": np.ones_like(ids),
                                            "token_type_ids": np.zeros_like(ids)})
        pooled = hidden[0].mean(axis=0)
        np.testing.assert_allclose(output[0], pooled / np.linalg.norm(pooled), atol=1e-6)
        self.assertEqual(len(encoder.tokenizer.encode("passage: " + "mesh " * 1000).ids), MAX_TOKENS)
        self.assertEqual(encoder.encode("passage", []).shape, (0, DIM))

    def test_digest_mismatch_rejected(self):
        size, _ = ASSETS["tokenizer.json"]
        with patch.dict(ASSETS, {"tokenizer.json": (size, "0" * 64)}):
            with self.assertRaisesRegex(ValueError, "digest"):
                verified_bytes(self.root, "tokenizer.json")

    def test_invalid_inputs(self):
        for mode, texts in (("chat", ["hello"]), ("query", ["  "]), ("query", ["\ud800"]),
                            ("query", [42]), ("passage", "str"), ("passage", ["x"] * (MAX_TEXTS + 1)),
                            ("passage", ["x" * (MAX_CHARS + 1)])):
            with self.assertRaises(ValueError):
                self.encoder.encode(mode, texts)

    def test_stdio_stays_alive_and_never_echoes_text(self):
        text = "合成样本_ONLY_夜班"
        lines = [b"not-json", b"\xff", b'{"mode":"query","texts":[null]}',
                 b"x" * (MAX_LINE + 30), b'{"mode":"query","texts":[],"extra":0}']
        for mode in ("query", "passage"):
            lines.append(json.dumps({"mode": mode, "texts": [text]}, ensure_ascii=False).encode())
        cmd = [sys.executable, "-I", "-B", str(Path(__file__).with_name("embed.py")),
               "--model-dir", str(self.root), "--stdio"]
        run = subprocess.run(cmd, input=b"\n".join(lines) + b"\n", capture_output=True, timeout=45, check=True)
        self.assertEqual(run.stderr, b"")
        self.assertNotIn(text.encode(), run.stdout)
        replies = [json.loads(line) for line in run.stdout.splitlines()]
        self.assertEqual(len(replies), len(lines))
        self.assertEqual([item["error"] for item in replies[:5]],
                         ["invalid_request"] * 3 + ["line_too_long", "invalid_request"])
        for mode, result in zip(("query", "passage"), replies[-2:], strict=True):
            self.assertEqual(result, {"vectors": self.encoder.encode(mode, [text]).tolist()})

    def test_scope_applies_before_ranking_and_to_exact_route(self):
        db = connect(":memory:")
        self.addCleanup(db.close)
        create(db, HYBRID)
        doc = Record("ok", "receipt", "SIM-307 模拟结果", "Maya-1")
        rows = [
            replace(doc, ref="denied-account", owner="studio-b"),
            replace(doc, ref="denied-client", client="client-other"),
            replace(doc, ref="denied-context", context="ctx-other"),
            replace(doc, ref="denied-instance", instance="Maya-2"),
            doc,
        ]
        vector = self.encoder.encode("passage", [doc.text])[0]
        with db:
            for row in rows:
                insert(db, HYBRID, row, vector)
        blob, = db.execute("SELECT embedding FROM vectors LIMIT 1").fetchone()
        self.assertEqual(len(blob), 4 * DIM)
        np.testing.assert_array_equal(np.frombuffer(blob, dtype="<f4"), vector)
        query = self.encoder.encode("query", ["SIM-307"])[0]
        for scope, expected in ((SCOPE, ["ok"]), (replace(SCOPE, instances=()), []),
                                (replace(SCOPE, instances=("Houdini-1",)), [])):
            search = Search(db, scope)
            self.assertEqual(list(search.exact("SIM-307")), expected)
            self.assertEqual(search.exact("SIM-3070"), {})
            for method in METHODS:
                self.assertEqual(search.rank(method, "SIM-307", query), expected)
        self.assertEqual(Search(db, SCOPE).lexical('"* ?'), [])


if __name__ == "__main__":
    unittest.main()
