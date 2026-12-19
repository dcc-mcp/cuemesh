import sqlite3
import unittest
import json
from http.server import HTTPServer
from threading import Thread
from urllib.request import Request, build_opener, ProxyHandler
from urllib.error import HTTPError
from unittest.mock import Mock

from bridge import Bridge, Handler, HyMemory, Mem0


class Contract(unittest.TestCase):
    def test_loopback_contract(self):
        sdk = Mock()
        sdk.write.return_value = "42"
        db = sqlite3.connect(":memory:", check_same_thread=False)
        with HTTPServer(("127.0.0.1", 0), Handler) as server:
            server.auth = "Bearer fixture"
            server.bridge = Bridge(sdk, "private", db)
            worker = Thread(target=server.serve_forever, daemon=True)
            worker.start()
            try:
                scope = "a" * 64
                payload = dict(instance="private", scope=scope, op="write",
                               args=dict(id="m_"+"b"*64, text="tea"))
                request = Request(f"http://127.0.0.1:{server.server_port}/v1/memory",
                                  json.dumps(payload).encode())
                opener = build_opener(ProxyHandler({}))
                with self.assertRaises(HTTPError) as error:
                    opener.open(request, timeout=3)
                self.assertEqual(error.exception.code, 403)
                sdk.write.assert_not_called()
                request.add_header("Authorization", server.auth)
                with opener.open(request, timeout=3) as response:
                    self.assertEqual(json.load(response), dict(scope=scope, instance="private",
                                                               ok=True, hits=[]))
                sdk.write.assert_called_once_with(scope, "tea")
            finally:
                server.shutdown()
                worker.join()
                db.close()

    def test_adapters(self):
        scope = "a" * 64
        source = "m_" + "b" * 64
        for adapter in (HyMemory, Mem0):
            with self.subTest(adapter=adapter):
                sdk = Mock()
                sdk.add.return_value = {"results": [{"id": "42"}], "success": True, "memory_id": "42"}
                sdk.get.return_value = {"user_id": scope, "memory": "tea", "content": "tea"}
                sdk.search.return_value = {"results": [{"id": "42"}],
                                           "memories": {"normal": [{"memory_id": "42"}]}}
                sdk.delete.return_value = {"success": True}
                db = sqlite3.connect(":memory:")
                bridge = Bridge(adapter(sdk), "private", db)

                def call(op, namespace=scope, **args):
                    return bridge.handle(dict(instance="private", scope=namespace, op=op, args=args))

                call("write", id=source, text="tea")
                bridge = Bridge(adapter(sdk), "private", db)
                call("write", id=source, text="tea")
                sdk.add.assert_called_once()
                self.assertEqual(call("read", id=source), [{"id": source, "text": "tea"}])
                self.assertEqual(call("search", query="tea", limit=1), call("read", id=source))
                if adapter is Mem0:
                    sdk.search.assert_called_once_with("tea", filters={"user_id": scope}, top_k=1)
                    sdk.add.assert_called_once_with("tea", user_id=scope, infer=False)
                else:
                    sdk.search.assert_called_once_with("tea", user_ids=[scope], layers=["l1_raw"], limit=1)
                self.assertFalse(call("search", namespace="c"*64, query="tea", limit=1))
                call("forget", id=source)
                call("forget", id=source)
                sdk.delete.assert_called_once_with("42")
                self.assertFalse(call("search", query="tea", limit=1))
                with self.assertRaises(RuntimeError):
                    call("write", id=source, text="tea")
                db.close()

    def test_uncertain_attempt_does_not_repeat(self):
        sdk = Mock()
        sdk.write.side_effect = TimeoutError
        bridge = Bridge(sdk, "one", sqlite3.connect(":memory:"))
        request = dict(scope="a"*64, instance="one", op="write",
                       args=dict(id="m_"+"b"*64, text="x"))
        with self.assertRaises(TimeoutError):
            bridge.handle(request)
        with self.assertRaises(RuntimeError):
            bridge.handle(request)
        sdk.write.assert_called_once()


if __name__ == "__main__":
    unittest.main()
