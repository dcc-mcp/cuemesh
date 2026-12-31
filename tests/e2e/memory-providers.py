"""Headless HTTP -> separate cuemesh mcp process -> HTTP memory contracts.

Use --binary PATH for the default SQLite deployment. The optional provider
arguments point to disposable, locally installed runtimes (see the docs).
"""
import argparse
from contextlib import closing
from http.client import HTTPConnection
import json
from pathlib import Path
import secrets
import socket
import sys
import tempfile
import unittest
from urllib.parse import urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parent / "fixtures"))
from provider_service import HOST, ROOT, TIMEOUT, client, service, stdio_call  # noqa: E402
from cuemesh import CueMeshError  # noqa: E402

RECORDS = "/api/v1/personal/maya/memory/records"
ACCOUNTS = "/api/v1/accounts"
SAMPLE = "Use amber lighting 灯光"
SAVE = dict(op="write", source="lighting-1", text=SAMPLE)
SEARCH = dict(op="search", query="amber", limit=5)
OPS = ["write", "read", "search", "forget"]
MANIFEST = {"agents": [{"id": "maya", "type": "generic", "entrypoints": {
    "acp": {"command": [sys.executable, "-IB", str(ROOT / "tests/fixtures/distribution_acp.py")]}}}]}


def record(caller, **args):
    return caller.request("POST", RECORDS, body=args)


def create(owner, name):
    return client(owner, owner.request("POST", ACCOUNTS, body={"id": name})["token"])


class MemoryContracts(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory(prefix="memory contracts ")
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def denied(self, status, action, *pos, **kw):
        with self.assertRaises(CueMeshError) as error:
            action(*pos, **kw)
        self.assertEqual(error.exception.status, status)

    def stdio(self, caller, **args):
        return stdio_call(options.binary, self.root, caller, "memory_records",
                          {"agent_id": "maya", **args})

    def save(self, caller):
        # Exercise the bearer alone. The Python SDK also sends x-cuemesh-token.
        with closing(HTTPConnection(HOST, urlsplit(caller.base_url).port, timeout=TIMEOUT)) as conn:
            conn.request("POST", RECORDS, json.dumps(SAVE).encode(),
                         {"Content-Type": "application/json", "Authorization": "Bearer " + caller.token})
            response = conn.getresponse()
            self.assertEqual(response.status, 200)
            self.assertIn("no-store", response.getheader("Cache-Control", ""))
            return json.load(response)["source"]

    def share(self, owner, alice, bob):
        self.assertEqual(alice.request("GET", ACCOUNTS + "/me")["account_id"], "alice")
        session = alice.create_session("maya")["id"]
        self.denied(404, bob.request, "GET", "/api/v1/sessions/" + session)
        source = self.save(alice)
        self.assertEqual(record(alice, **SAVE)["source"], source)
        self.denied(409, record, alice, **dict(SAVE, text="changed"))
        for method, route in (("POST", "memory/query"), ("GET", "wecom/installations"),
                              ("GET", "watchers"), ("GET", "projects")):
            self.denied(401, alice.request, method, "/api/v1/personal/maya/" + route)
        self.denied(401, record, client(owner, None), **SEARCH)
        self.denied(422, record, bob, **SEARCH, scope="alice")
        self.assertTrue(self.stdio(bob, **SEARCH, workspace="alice")["isError"])
        self.denied(404, record, bob, op="read", source=source)
        self.assertFalse(record(bob, **SEARCH)["hits"])
        self.denied(404, record, bob, op="forget", source=source)
        rotated = owner.request("POST", ACCOUNTS + "/alice/rotate-token")["token"]
        self.denied(401, record, alice, **SEARCH)
        second = client(owner, rotated)
        remote = self.stdio(second, op="read", source=source)
        self.assertFalse(remote["isError"])
        self.assertEqual(remote["structuredContent"]["hit"]["text"], SAMPLE)
        first = client(owner, rotated)
        found = first.request("GET", "/api/v1/contexts/search",
                              query={"scope": "memory", "clientId": "maya", "q": "amber", "limit": 1})
        self.assertEqual(found["items"][0]["reference"]["recordId"], source)
        self.assertEqual(found["count"], 1)
        self.assertEqual(first.request("GET", f"/api/v1/contexts/maya/memory/records/{source}",
                                       query={"kind": "memory"})["content"], SAMPLE)
        return first, source

    def erase(self, alice, source):
        self.assertEqual(record(alice, op="read", source=source)["hit"]["text"], SAMPLE)
        self.assertEqual(self.stdio(alice, **SEARCH)["structuredContent"]["hits"][0]["source"], source)
        self.assertEqual(self.stdio(alice, op="forget", source=source)["structuredContent"], {"ok": True})
        self.assertFalse(record(alice, **SEARCH)["hits"])
        self.denied(404, record, alice, op="read", source=source)
        self.assertTrue(self.stdio(alice, op="read", source=source)["isError"])
        self.assertFalse(self.stdio(alice, **SEARCH)["structuredContent"]["hits"])
        self.denied(409, record, alice, **SAVE)

    def sqlite(self, mode):
        with service(options.binary, self.root, MANIFEST, mode) as owner:
            alice, source = self.share(owner, create(owner, "alice"), create(owner, "bob"))
            self.assertTrue(source.isdecimal())
            self.erase(alice, source)
            owner.request("DELETE", ACCOUNTS + "/alice")
            self.denied(401, record, alice, **SEARCH)

    def test_sqlite_local(self):
        self.sqlite("local")

    def test_sqlite_remote(self):
        self.sqlite("remote")

    def test_mem0(self):
        if not options.mem0_python:
            self.skipTest("pass --mem0-python to exercise the local OSS SDK")
        self.external("mem0", options.mem0_python)

    def test_hy_memory(self):
        if not options.hy_memory_python:
            self.skipTest("pass --hy-memory-python to exercise the local SDK")
        self.external("hy-memory", options.hy_memory_python)

    def test_tencentdb(self):
        if not options.memorycore:
            self.skipTest("pass --memorycore and --node to run TencentDB Agent Memory")
        self.external("tencentdb", Path(sys.executable))

    def external(self, provider, python):
        from memory_worker import provider_process
        token = secrets.token_hex(32)
        env = {"CUEMESH_ACCOUNT_ALICE_CUEMESH_MEMORY_TOKEN": token,
               "CUEMESH_ACCOUNT_BOB_CUEMESH_MEMORY_TOKEN": token,
               "CUEMESH_ACCOUNT_ALICE_BAD_TOKEN": secrets.token_hex(32)}

        def configure(account="alice", **changes):
            directory = self.root / "accounts" / account / "personal"
            directory.mkdir(exist_ok=True, parents=True)
            binding = dict(kind="agent", scope="maya", instance="fixture", port=port,
                           token_env="CUEMESH_MEMORY_TOKEN", capabilities=OPS, allow=OPS, allow_egress=True)
            tmp = directory / "bindings.tmp"
            tmp.write_text(json.dumps([{**binding, **changes}]), encoding="utf-8")
            tmp.replace(directory / ".memory-bindings.json")

        with provider_process(self.root, provider, python, token, options) as (port, calls):
            with service(options.binary, self.root, MANIFEST, **env) as owner:
                alice, bob = create(owner, "alice"), create(owner, "bob")
                configure("bob")
                configure(token_env="MISSING_TOKEN")
                self.denied(503, record, alice, **SEARCH)
                configure(capabilities=["read"])
                self.denied(400, record, alice, **SEARCH)
                configure(allow_egress=False)
                self.denied(403, record, alice, **SAVE)
                self.assertEqual(calls(), [])
                configure(token_env="BAD_TOKEN")
                self.denied(503, record, alice, **SEARCH)
                self.assertEqual(calls(), ["request"])
                configure()
                alice, source = self.share(owner, alice, bob)
                self.assertTrue(source.startswith("m_"))
                self.assertIn("write", calls())
                self.assertIn("read", calls())
                self.assertIn("search", calls())
                self.assertNotIn("forget", calls())
                # A sibling account can use the same provider and event key.
                peer = record(bob, **dict(SAVE, text="Blue lighting"))["source"]
                self.assertNotEqual(peer, source)
                before = calls()
                self.normal_chat(alice)
                self.assertEqual(calls(), before, "a normal chat reached the memory provider")
                configure(allow_egress=False)
                before = calls()
                self.denied(403, record, alice, op="read", source=source)
                self.assertTrue(self.stdio(alice, **SEARCH)["isError"])
                self.assertEqual(calls(), before)
            with service(options.binary, self.root, MANIFEST, **env) as restarted:
                alice, bob = client(restarted, alice.token), client(restarted, bob.token)
                self.denied(403, record, alice, **SEARCH)
                self.assertEqual(calls(), before)
                self.assertEqual(record(bob, op="read", source=peer)["hit"]["text"], "Blue lighting")
                with socket.socket() as unavailable:
                    unavailable.bind((HOST, 0))
                    configure(port=unavailable.getsockname()[1])
                    self.denied(503, record, alice, **SEARCH)
                    self.denied(503, record, alice, op="write", source="outage", text="must stay remote")
                    # Normal chat runs independently with the provider down.
                    self.normal_chat(alice)
                (self.root / "accounts/alice/personal/.memory-bindings.json").unlink()
                self.assertFalse(record(alice, op="search", query="remote")["hits"])
                configure()
                self.erase(alice, source)
                self.assertEqual(calls().count("forget"), 1)
                self.assertEqual(record(bob, op="read", source=peer)["hit"]["text"], "Blue lighting")

    def normal_chat(self, caller):
        session = caller.create_session("maya")["id"]
        run = caller.create_run(session, "CueMesh distribution smoke")
        result = caller.wait_for_run(run["id"], timeout=TIMEOUT)
        self.assertEqual(result["output"], "distribution-fixture-reply")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--mem0-python", type=Path)
    parser.add_argument("--hy-memory-python", type=Path)
    parser.add_argument("--memorycore", type=Path)
    parser.add_argument("--node", type=Path)
    options, tests = parser.parse_known_args()
    if options.memorycore and not options.node:
        parser.error("--memorycore requires --node")
    for arg, path in vars(options).items():
        if path:
            setattr(options, arg, path.absolute())
    unittest.main(argv=[sys.argv[0], *tests], verbosity=2)
