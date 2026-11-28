import json
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from cuemesh import CueMeshClient, SseEvent


class Handler(BaseHTTPRequestHandler):
    calls = []

    def do_GET(self):
        Handler.calls.append((self.command, self.path, self.headers.get("Authorization")))
        if self.path.startswith("/api/v1/runtime"):
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(b'{"product":"CueMesh","storage":"localfs"}')
            return
        self.send_response(404)
        self.end_headers()

    def do_POST(self):
        Handler.calls.append((self.command, self.path, self.headers.get("Authorization")))
        length = int(self.headers.get("Content-Length", "0"))
        payload = json.loads(self.rfile.read(length))
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps(payload).encode("utf-8"))

    def log_message(self, *_args):
        return


class ClientTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()
        cls.client = CueMeshClient(
            f"http://127.0.0.1:{cls.server.server_port}", token="test-token"
        )

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.thread.join()

    def test_runtime_and_task_lineage(self):
        self.assertEqual(self.client.runtime()["storage"], "localfs")
        task = self.client.create_task(
            "agent", "hello", source="channel:wecom", thread_id="thread-1"
        )
        self.assertEqual(task["source"], "channel:wecom")
        self.assertEqual(task["thread_id"], "thread-1")
        self.assertEqual(Handler.calls[-1][2], "Bearer test-token")

    def test_sse_parser_shape(self):
        self.assertIsInstance(SseEvent("done", {"ok": True}), SseEvent)


if __name__ == "__main__":
    unittest.main()
