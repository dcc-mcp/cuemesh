import json
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.request import ProxyHandler

from cuemesh import CueMeshClient, SseEvent
from cuemesh.client import _jsonable
from types import MappingProxyType


class Handler(BaseHTTPRequestHandler):
    calls = []

    def do_GET(self):
        Handler.calls.append((self.command, self.path, self.headers.get("Authorization")))
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        if self.path.startswith("/api/v1/runtime"):
            self.wfile.write(b'{"product":"CueMesh","storage":"localfs"}')
        else:
            self.wfile.write(b'{"ok":true}')

    def do_POST(self):
        Handler.calls.append((self.command, self.path, self.headers.get("Authorization")))
        length = int(self.headers.get("Content-Length", "0"))
        raw = self.rfile.read(length) if length else b"{}"
        payload = json.loads(raw)
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps(payload).encode("utf-8"))

    def do_PATCH(self):
        Handler.calls.append((self.command, self.path, self.headers.get("Authorization")))
        length = int(self.headers.get("Content-Length", "0"))
        raw = self.rfile.read(length) if length else b"{}"
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(raw)

    def do_DELETE(self):
        Handler.calls.append((self.command, self.path, self.headers.get("Authorization")))
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(b'{"ok":true}')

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

    def test_watcher_routes(self):
        saved = self.client.save_watcher(
            "agent", name="PR poll", command="python", args=["w.py"],
            interval_seconds=60, wake_agent=True,
        )
        self.assertEqual(saved["name"], "PR poll")
        self.assertEqual(saved["wake_agent"], True)
        self.assertIn("/api/v1/personal/agent/watchers", Handler.calls[-1][1])
        disabled = self.client.set_watcher_enabled("agent", "watch_1", False)
        self.assertIn("/watchers/watch_1", Handler.calls[-1][1])
        self.client.delete_watcher("agent", "watch_1")
        self.assertIn("/watchers/watch_1", Handler.calls[-1][1])
        self.client.run_watcher("agent", "watch_1")
        self.assertIn("/watchers/watch_1/run", Handler.calls[-1][1])
        self.client.watcher_events("agent", "watch_1")
        self.assertIn("/watchers/watch_1/events", Handler.calls[-1][1])
        self.assertEqual(
            self.client.validate_watcher_result('{"status":"no_change"}')["stdout"],
            '{"status":"no_change"}',
        )

    def test_activity_and_memory_contracts(self):
        from unittest.mock import patch
        with patch.object(self.client, "request", return_value={}) as send:
            self.client.resume_snapshot("session #1")
            send.assert_called_with("GET", "/api/v1/sessions/session%20%231/resume")
            self.client.feed(agent_id="leader", before=42)
            send.assert_called_with("GET", "/api/v1/feed", query={"agent_id": "leader", "before": 42, "limit": 50})
            self.client.append_feed(source="example", event_key="i-1", kind="issue", title="Read report")
            send.assert_called_with("POST", "/api/v1/feed", body={"source": "example", "event_key": "i-1",
                                    "kind": "issue", "title": "Read report", "body": "", "agent_id": None})
            self.client.remember("my leader", "Use cm", source="owner", event_key="preference")
            send.assert_called_with("POST", "/api/v1/agents/my%20leader/memory", body={"source": "owner",
                                    "event_key": "preference", "content": "Use cm", "priority": 0})
            self.client.hot_memories("my leader", limit=4)
            send.assert_called_with("GET", "/api/v1/agents/my%20leader/memory/hot", query={"limit": 4})
            self.client.forget_memory("my leader", 3)
            send.assert_called_with("DELETE", "/api/v1/agents/my%20leader/memory/3")

    def test_evolution_requires_explicit_review_and_revision(self):
        from unittest.mock import patch
        path = "/api/v1/contexts/my%20agent/evolution"
        experiment = {"training": [], "holdout": []}
        with patch.object(self.client, "request", return_value={}) as send:
            self.client.evolution("my agent")
            send.assert_called_with("GET", path, query={"scope": "history"})
            self.client.evaluate_evolution("my agent", experiment, scope="memory")
            send.assert_called_with("POST", path + "/evaluate", query={"scope": "memory"}, body=experiment)
            self.client.promote_evolution("my agent", experiment, digest="abc", revision=2)
            send.assert_called_with("POST", path + "/promote", query={"scope": "history"},
                                    body={"experiment": experiment, "digest": "abc"}, if_match=2)
            self.client.rollback_evolution("my agent", revision=3, to=0)
            send.assert_called_with("POST", path + "/rollback", query={"scope": "history"},
                                    body={"revision": 0}, if_match=3)
            self.client.suggest_skill("my agent", "check seams")
            send.assert_called_with("POST", path + "/suggest", query={"scope": "skills"}, body={"q": "check seams"})

    def test_sync_status_and_conflict_contracts(self):
        from unittest.mock import patch
        with patch.object(self.client, "request", return_value={}) as send:
            self.client.sync_status()
            send.assert_called_with("GET", "/api/v1/sync/status")
            self.client.sync_conflicts()
            send.assert_called_with("GET", "/api/v1/sync/conflicts", query={"open": "true"})
            self.client.resolve_sync_conflict(7, "keep_local")
            send.assert_called_with("POST", "/api/v1/sync/conflicts/7", body={"resolution": "keep_local"})
        with self.assertRaises(ValueError):
            self.client.resolve_sync_conflict(7, "overwrite")

    def test_loopback_clients_bypass_environment_proxies(self):
        from unittest.mock import patch
        with patch.dict("os.environ", {"http_proxy": "http://proxy.example:3128",
                                       "https_proxy": "http://proxy.example:3128"}):
            local = CueMeshClient("http://127.0.0.1:7474", token="owner")
            remote = CueMeshClient("https://cuemesh.example.com", token="owner")
        local_proxy = [h for h in local._opener.handlers if isinstance(h, ProxyHandler)]
        remote_proxy = next(h for h in remote._opener.handlers if isinstance(h, ProxyHandler))
        # build_opener drops proxy support entirely when given an empty handler.
        self.assertEqual(local_proxy, [])
        self.assertIn("http", remote_proxy.proxies)

    def test_sse_parser_shape(self):
        self.assertIsInstance(SseEvent("done", {"ok": True}), SseEvent)

    def test_mapping_inputs_are_json_serializable(self):
        # Read-only mappings accepted by the SDK signatures must normalize to
        # plain JSON values, including mappings nested in lists/envelopes.
        payload = _jsonable({
            "experiment": MappingProxyType({"training": [MappingProxyType({"q": "a"})]}),
            "list": [MappingProxyType({"k": 1})],
        })
        self.assertEqual(
            payload,
            {"experiment": {"training": [{"q": "a"}]}, "list": [{"k": 1}]},
        )
        self.assertIsInstance(payload["experiment"], dict)
        self.assertIsInstance(payload["list"][0], dict)
        # Encoding must not raise TypeError for a mapping wrappee.
        self.assertIn("experiment", json.dumps(payload))

    def test_super_agent_and_gear_evolution_sdk_surface(self):
        from cuemesh import SuperAgentClient

        client = CueMeshClient("http://127.0.0.1:7474", token="owner")
        facade = SuperAgentClient(client)
        for name in (
            "evolution_evidence",
            "record_evolution_evidence",
            "diagnose_evolution",
            "evolution_strategies",
            "evaluate_evolution_strategies",
            "promote_evolution_strategies",
            "rollback_evolution_strategies",
            "suggest_strategy",
            "evolution_curriculum",
            "ingest_evolution_curriculum",
            "pass_evolution_curriculum",
            "evolution_opro",
            "record_evolution_opro",
            "screen_evolution_rrsi",
            "verify_evolution_darwinx",
            "harness_topology",
            "harness_config",
            "harness_plugins",
            "toggle_harness_plugin",
            "dcc_profiles",
            "super_discover",
            "delegate",
            "super_run",
            "cancel_super_run",
        ):
            self.assertTrue(callable(getattr(client, name)), f"missing CueMeshClient.{name}")
        for name in ("discover", "delegate", "status", "cancel", "topology", "diagnose", "strategies", "curriculum", "opro"):
            self.assertTrue(callable(getattr(facade, name)), f"missing SuperAgentClient.{name}")


if __name__ == "__main__":
    unittest.main()
