"""The relay must produce exactly what the ingress verifies."""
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

    def test_the_signature_covers_the_raw_body_and_the_timestamp(self):
        body = b'{"a":1}'
        signature = relay.sign("s3cret", 1700000000, body)
        expected = hmac.new(b"s3cret", body, hashlib.sha256).hexdigest()
        self.assertEqual(signature, f"sha256={expected}")
        # The same body signed with another secret must not verify.
        self.assertNotEqual(signature, relay.sign("other", 1700000000, body))

    def test_the_dedupe_key_is_derived_from_the_source(self):
        first = relay.envelope("dcc.file.exported", "/shots/a.abc", "a.abc changed")
        again = relay.envelope("dcc.file.exported", "/shots/a.abc", "a.abc changed again")
        self.assertEqual(first["event_id"], again["event_id"])
        other = relay.envelope("dcc.file.exported", "/shots/b.abc", "b.abc changed")
        self.assertNotEqual(first["event_id"], other["event_id"])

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
        timestamp = int(headers["x-cuemesh-timestamp"])
        self.assertLess(abs(datetime.now(timezone.utc).timestamp() - timestamp), 300)
        self.assertEqual(headers["x-cuemesh-signature"], relay.sign("s3cret", timestamp, body))

    def test_a_streaming_export_is_reported_once_it_settles(self):
        directory = Path(self._testMethodName)
        directory.mkdir(exist_ok=True)
        try:
            target = directory / "export.abc"
            target.write_text("partial", encoding="utf-8")
            reported: dict[str, float] = {}
            self.assertEqual(relay.watched_files(directory, reported), [])
            os.utime(target, (0, 0))
            self.assertEqual(relay.watched_files(directory, reported), [target])
            # An unchanged file is not reported twice.
            self.assertEqual(relay.watched_files(directory, reported), [])
        finally:
            for child in directory.iterdir():
                child.unlink()
            directory.rmdir()


if __name__ == "__main__":
    unittest.main()
