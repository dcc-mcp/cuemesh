import json
import secrets
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import MappingProxyType

from cuemesh import CueMeshError, ServiceGateway


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_GET(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        self.server.calls.append((self.command, self.path, self.headers, body))
        status, data = self.server.replies.pop(0)
        self.send_response(status)
        if status == 302:
            self.send_header("Location", "/other")
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps(data).encode())

    do_POST = do_GET


class GatewayTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        cls.base = f"http://127.0.0.1:{cls.server.server_port}"
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.thread.join()
        cls.server.server_close()

    def setUp(self):
        self.server.calls = []
        self.server.replies = []
        self.key = "cmgw_" + secrets.token_hex(32)
        self.gateway = ServiceGateway(self.base, app_key=self.key)
        self.row = dict(alias="issues", connection="lan", status="configured",
                        capabilities=["work.get", "sample.write", "agent.prompt"], writes=["sample.write"])
        self.page = dict(object="list", gateway_version=1, data=[self.row], has_more=False)

    def test_read_and_usage_are_pinned(self):
        self.server.replies.extend([(200, self.page), (200, {"id": "A"}),
                                    (200, {"connection": "lan", "summary": {"requests": 1}})])
        result = self.gateway.read("issues", "work.get", connection="lan",
                                   session="task-1", body=MappingProxyType({"id": "A"}))
        self.assertEqual(result["id"], "A")
        self.assertEqual(self.gateway.usage("issues", "work.get", connection="lan"), {"requests": 1})
        listing, read, usage = self.server.calls
        self.assertEqual(listing[:2], ("GET", "/v1/services?q=issues"))
        self.assertEqual(read[:2], ("POST", "/v1/services/issues/work.get"))
        self.assertEqual(usage[:2], ("GET", "/v1/services/issues/work.get/usage"))
        self.assertEqual(json.loads(read[3]), {"id": "A"})
        self.assertEqual(read[2]["X-CueMesh-Session"], "task-1")
        for call in self.server.calls:
            self.assertTrue(call[2]["Authorization"] == "Bearer " + self.key)
            self.assertNotIn("X-CueMesh-Token", call[2])
        for call in (read, usage):
            self.assertEqual(call[2]["X-CueMesh-Connection"], "lan")

    def test_no_dispatch_on_untrusted_or_changed_directory(self):
        for change in (dict(gateway_version=2), dict(gateway_version=True), dict(has_more=True),
                       dict(data=[]), dict(data=[self.row, self.row]),
                       dict(data=[dict(self.row, connection="cloud")]),
                       dict(data=[dict(self.row, status="authorization_required")]),
                       dict(data=[dict(self.row, capabilities=[])]),
                       dict(data=[dict(self.row, writes=None)])):
            self.server.replies.append((200, dict(self.page, **change)))
            with self.assertRaises(CueMeshError):
                self.gateway.read("issues", "work.get", connection="lan")
        for op in ("sample.write", "agent.prompt"):
            self.server.replies.append((200, self.page))
            with self.assertRaises(CueMeshError):
                self.gateway.read("issues", op, connection="lan")
        self.assertTrue(all(c[0] == "GET" for c in self.server.calls))

    def test_fail_closed_after_discovery(self):
        for status in (202, 302, 401, 403, 404, 409, 503):
            self.server.replies.extend([(200, self.page), (status, {"error": self.key})])
            with self.assertRaises(CueMeshError) as ctx:
                self.gateway.read("issues", "work.get", connection="lan")
            self.assertEqual(ctx.exception.status, status)
            self.assertIsNone(ctx.exception.payload)
            self.assertFalse(self.key in str(ctx.exception))
            self.assertEqual(len(self.server.calls), 2)
            self.server.calls.clear()
        self.server.replies.append((200, {"connection": "cloud", "summary": {}}))
        with self.assertRaises(CueMeshError):
            self.gateway.usage("issues", "work.get", connection="lan")

    def test_unsafe_inputs_do_not_reach_server(self):
        for base, key in (("http://example.org", self.key), (self.base, "owner"),
                          (self.base, self.key + "\r\nInjected: test")):
            with self.assertRaises(ValueError):
                ServiceGateway(base, app_key=key)
        for unsafe in ("", ".", "..", "a/b", "foo?bar", "a\nb", "a" * 129):
            with self.assertRaises(ValueError):
                self.gateway.read("issues", unsafe, connection="lan")
            with self.assertRaises(ValueError):
                self.gateway.read("issues", "work.get", connection="lan", session=unsafe)
            with self.assertRaises(ValueError):
                self.gateway.usage("issues", "work.get", connection=unsafe)
        self.assertFalse(self.server.calls)
