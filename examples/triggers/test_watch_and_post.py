"""The relay must produce exactly what the ingress verifies.

The oracle is the server's own recipe: HMAC-SHA256 over `timestamp + "." + body`.
An earlier version of this file signed the body alone and the test agreed with
it, which is why the signed bytes are recomputed here from the header value
rather than by calling the function under test.
"""
import hashlib
import hmac
import json
import os
import sys
import threading
import unittest
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import watch_and_post as relay  # noqa: E402


def server_recipe(secret: str, timestamp: str, body: bytes) -> str:
    """Mirror of `verify()` in crates/cuemesh-server/src/work.rs."""
    message = timestamp.encode("utf-8") + b"." + body
    return "sha256=" + hmac.new(secret.encode("utf-8"), message, hashlib.sha256).hexdigest()


class Recorder(BaseHTTPRequestHandler):
    received = []

    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(length)
        Recorder.received.append(({k.lower(): v for k, v in self.headers.items()}, body))
        self.send_response(202)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps({"matched": True, "run_id": "run_test"}).encode())

    def log_message(self, *_args):
        return


class RelayTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = ThreadingHTTPServer(("127.0.0.1", 0), Recorder)
        threading.Thread(target=cls.server.serve_forever, daemon=True).start()
        cls.url = f"http://127.0.0.1:{cls.server.server_port}/api/v1/work/ingress/trg_1"

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()

    def test_the_signature_covers_the_timestamp_a_period_and_the_body(self):
        body = b'{"a":1}'
        self.assertEqual(relay.sign("s3cret", 1700000000, body),
                         server_recipe("s3cret", "1700000000", body))
        # A body-only signature is what the ingress rejects.
        body_only = "sha256=" + hmac.new(b"s3cret", body, hashlib.sha256).hexdigest()
        self.assertNotEqual(relay.sign("s3cret", 1700000000, body), body_only)
        # Reusing the body under another timestamp does not verify.
        self.assertNotEqual(relay.sign("s3cret", 1700000000, body),
                            server_recipe("s3cret", "1700000001", body))

    def test_the_event_id_fits_the_ingress_limit_and_tracks_a_rewrite(self):
        long_path = "C:/exports/" + "a" * 200 + ".abc"
        first = relay.event_id_for("dcc.file.exported", long_path, "1:10")
        again = relay.event_id_for("dcc.file.exported", long_path, "1:10")
        rewritten = relay.event_id_for("dcc.file.exported", long_path, "2:10")
        self.assertLessEqual(len(first), relay.MAX_EVENT_ID)
        self.assertEqual(first, again)
        self.assertNotEqual(first, rewritten, "a second export of the same path is a new event")

    def test_an_oversized_body_is_refused_before_it_is_sent(self):
        event = relay.envelope("x", "id", "t", "d" * 4000, event_id="big")
        with self.assertRaises(ValueError):
            relay.post(self.url, "s3cret", {**event, "description": "d" * 40000})

    def test_a_post_carries_the_headers_the_ingress_verifies(self):
        event = relay.envelope("dcc.file.exported", "/shots/a.abc", "a.abc changed", "size=1")
        result = relay.post(self.url, "s3cret", event)
        self.assertTrue(result["matched"])
        headers, body = Recorder.received[-1]
        self.assertEqual(json.loads(body)["event_type"], "dcc.file.exported")
        timestamp = headers["x-cuemesh-timestamp"]
        self.assertLess(abs(datetime.now(timezone.utc).timestamp() - int(timestamp)), 300)
        self.assertEqual(headers["x-cuemesh-signature"], server_recipe("s3cret", timestamp, body))

    def test_a_changing_file_is_reported_only_after_it_settles(self):
        directory = Path(self._testMethodName)
        directory.mkdir(exist_ok=True)
        try:
            target = directory / "export.abc"
            target.write_text("partial", encoding="utf-8")
            os.utime(target, (0, 0))
            pending: dict[str, str] = {}
            reported: dict[str, str] = {}
            # First scan only records the revision.
            self.assertEqual(relay.settled_files(directory, pending, reported), [])
            settled = relay.settled_files(directory, pending, reported)
            self.assertEqual([path for path, _ in settled], [target])
            # Delivered revisions are not reported again.
            reported[str(target)] = settled[0][1]
            self.assertEqual(relay.settled_files(directory, pending, reported), [])
            # A rewrite is a new revision and therefore a new event.
            target.write_text("final", encoding="utf-8")
            os.utime(target, (0, 0))
            self.assertEqual(relay.settled_files(directory, pending, reported), [])
            settled = relay.settled_files(directory, pending, reported)
            self.assertEqual([path for path, _ in settled], [target])
        finally:
            for child in directory.iterdir():
                child.unlink()
            directory.rmdir()

    def test_a_failed_post_keeps_the_file_pending(self):
        directory = Path(self._testMethodName)
        directory.mkdir(exist_ok=True)
        try:
            target = directory / "export.abc"
            target.write_text("final", encoding="utf-8")
            os.utime(target, (0, 0))
            pending: dict[str, str] = {}
            reported: dict[str, str] = {}
            relay.settled_files(directory, pending, reported)
            settled = relay.settled_files(directory, pending, reported)
            self.assertEqual(len(settled), 1)
            # The caller only records a delivery after the post succeeds, so the
            # same revision must still be offered next time.
            self.assertEqual(len(relay.settled_files(directory, pending, reported)), 1)
        finally:
            for child in directory.iterdir():
                child.unlink()
            directory.rmdir()


if __name__ == "__main__":
    unittest.main()
