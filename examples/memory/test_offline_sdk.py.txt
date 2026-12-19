"""Opt-in real SDK tests. Run separately in disposable Python 3.12 environments.

    vx uv run --isolated --no-project --python 3.12 --with mem0ai==2.2.1 --with qdrant-client==1.20.1 python -IB examples/memory/test_offline_sdk.py mem0
    vx uv run --isolated --no-project --python 3.12 --with hy-memory==2.0.17 --with qdrant-client==1.20.1 python -IB examples/memory/test_offline_sdk.py hy-memory

Only dependency installation needs network access. The SDK workers use local
Qdrant and a loopback embedding fixture. No inference or model downloads.
"""

import argparse
from contextlib import closing, contextmanager
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, HTTPServer
from importlib.metadata import version
import json
import os
from pathlib import Path
import secrets
import socket
import sqlite3
import subprocess
import sys
import tempfile
from threading import Thread
from unittest import TestCase


HOST = "127.0.0.1"
SCOPE = "a" * 64
OTHER = "b" * 64
SOURCE = "m_" + "c" * 64
FACT = "Use amber lighting 灯光"
HIT = [{"id": SOURCE, "text": FACT}]
CHECK = TestCase()


def guard_network():
    """Restrict Python socket traffic before importing either SDK."""
    denied = []

    def check(host):
        if host not in (HOST, "::1"):
            denied.append("non-loopback")
            raise PermissionError("offline SDK worker")

    def audit(event, args):
        if event in {"socket.getaddrinfo", "socket.gethostbyname", "socket.gethostbyaddr"}:
            check(args[0])
        elif event in {"socket.connect", "socket.bind", "socket.sendto", "socket.sendmsg"}:
            check(args[-1][0])
        elif event in {"subprocess.Popen", "os.system", "os.posix_spawn"}:
            raise PermissionError("no child processes in SDK worker")

    # Direct connect(hostname) can resolve DNS before the connect audit event.
    class LocalSocket(socket.socket):
        def connect(self, address):
            check(address[0])
            return super().connect(address)

        def connect_ex(self, address):
            check(address[0])
            return super().connect_ex(address)

    socket.socket = LocalSocket
    sys.addaudithook(audit)
    with CHECK.assertRaises(PermissionError):
        socket.getaddrinfo("offline.invalid", 443)
    denied.clear()
    return denied


class Embeddings(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_POST(self):
        if self.path != "/v1/embeddings":
            self.server.unexpected.append(self.path)
            return self.send_error(400)
        req = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        texts = req["input"]
        if isinstance(texts, str):
            texts = [texts]
        self.server.embedded += len(texts)
        data = []
        for index, text in enumerate(texts):
            vector = [0.0] * 16
            vector[int("amber" in text)] = 1.0
            data.append(dict(index=index, object="embedding", embedding=vector))
        payload = json.dumps(dict(object="list", model=req["model"], data=data,
                                  usage=dict(prompt_tokens=1, total_tokens=1))).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)


@contextmanager
def serve(server):
    thread = Thread(target=server.serve_forever, args=(0.05,), daemon=True)
    thread.start()
    try:
        yield
    finally:
        server.shutdown()
        thread.join()


@contextmanager
def adapter(provider):
    from bridge import HyMemory, Mem0, mem0_config

    if provider == "mem0":
        from mem0 import Memory
        from mem0.memory.telemetry import MEM0_TELEMETRY

        CHECK.assertFalse(MEM0_TELEMETRY)
        config = mem0_config("receipts.sqlite")
        other = mem0_config("other.sqlite")
        CHECK.assertNotEqual(config["vector_store"], other["vector_store"])
        CHECK.assertNotEqual(config["history_db_path"], other["history_db_path"])
        config["vector_store"]["config"]["embedding_model_dims"] = 16
        config["embedder"] = {"provider": "openai", "config": {"embedding_dims": 16}}
        with closing(Memory.from_config(config)) as sdk, closing(sdk.vector_store.client):
            yield Mem0(sdk)
    else:
        # Force Hy-Memory's character-count fallback without fetching a BPE file.
        sys.modules["tiktoken"] = None
        from hy_memory import HyMemoryClient

        with closing(HyMemoryClient.from_config({"mode": "lite"})) as sdk:
            yield HyMemory(sdk)


def exercise(server, phase):
    def call(op, scope=SCOPE, status=200, auth=server.auth, **args):
        request = dict(instance="fixture", scope=scope, op=op, args=args)
        with closing(HTTPConnection(HOST, server.server_port, timeout=15)) as client:
            client.request("POST", "/v1/memory", json.dumps(request).encode(),
                           {"Content-Type": "application/json", "Authorization": auth})
            response = client.getresponse()
            CHECK.assertEqual(response.status, status, op)
            if status == 200:
                data = json.load(response)
                CHECK.assertEqual(data, dict(instance="fixture", scope=scope,
                                             ok=True, hits=data["hits"]))
                return data["hits"]

    bridge = server.bridge
    if phase == "seed":
        call("write", id=SOURCE, text=FACT, auth="", status=403)
        CHECK.assertEqual(call("write", id=SOURCE, text=FACT), [])
        CHECK.assertEqual(call("read", OTHER, id=SOURCE), [])
        CHECK.assertEqual(call("write", OTHER, id=SOURCE, text="Blue lighting"), [])
    if phase != "retired":
        CHECK.assertEqual(call("read", id=SOURCE), HIT)
        CHECK.assertEqual(call("write", id=SOURCE, text=FACT), [])
        call("write", id=SOURCE, text="conflict", status=502)
        CHECK.assertEqual(call("search", query="amber", limit=1), HIT)
        CHECK.assertEqual(call("search", query="", limit=1), HIT)
        native, = bridge.db.execute("SELECT native FROM receipt WHERE scope=?", (SCOPE,)).fetchone()
        CHECK.assertEqual(bridge.sdk.read(SCOPE, native), FACT)
        CHECK.assertIsNone(bridge.sdk.read(OTHER, native))
        CHECK.assertEqual(bridge.sdk.search(SCOPE, "amber", 5), [native])
        CHECK.assertNotIn(native, bridge.sdk.search(OTHER, "amber", 5))
        if phase == "seed":
            return
        call("forget", id=SOURCE)
        CHECK.assertIsNone(bridge.sdk.sdk.get(native))
        # A successful logical delete does not promise erasure of SDK history.
        history = bridge.sdk.sdk.history(native)
        retained = FACT in json.dumps(history, ensure_ascii=False, default=str)
        print(f"OBSERVE history_after_forget entries={len(history)} contains_text={retained}")
    call("forget", id=SOURCE)
    call("write", id=SOURCE, text=FACT, status=502)
    CHECK.assertEqual(call("read", id=SOURCE), [])
    CHECK.assertEqual(call("search", query="amber", limit=5), [])
    CHECK.assertEqual(bridge.sdk.search(SCOPE, "amber", 5), [])
    CHECK.assertEqual(call("read", OTHER, id=SOURCE), [{"id": SOURCE, "text": "Blue lighting"}])


def worker(provider, phase):
    denied = guard_network()
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    from bridge import Bridge, Handler

    with HTTPServer((HOST, 0), Embeddings) as model, serve(model):
        model.embedded, model.unexpected = 0, []
        endpoint = f"http://{HOST}:{model.server_port}/v1"
        os.environ.update(OPENAI_BASE_URL=endpoint, MEMORY_EMBEDDER_BASE_URL=endpoint,
                          MEMORY_LLM_BASE_URL=endpoint)
        with adapter(provider) as sdk, HTTPServer((HOST, 0), Handler) as server:
            with closing(sqlite3.connect("receipts.sqlite", check_same_thread=False)) as db:
                server.auth = "Bearer " + secrets.token_hex(32)
                server.bridge = Bridge(sdk, "fixture", db)
                with serve(server):
                    exercise(server, phase)
        CHECK.assertEqual(denied, [])
        CHECK.assertEqual(model.unexpected, [])
        if phase == "seed":
            CHECK.assertGreater(model.embedded, 0)
        print(f"PASS {provider} {phase} embeddings={model.embedded} unexpected_http=0 denied_network=0")


def run(provider):
    package = "mem0ai" if provider == "mem0" else "hy-memory"
    print(f"Python {sys.version.split()[0]} {package}={version(package)} "
          f"qdrant-client={version('qdrant-client')} openai={version('openai')}", flush=True)
    with tempfile.TemporaryDirectory(prefix="memory sdk ") as root:
        env = {key: os.environ[key] for key in ("SYSTEMROOT", "WINDIR") if key in os.environ}
        env.update(HOME=root, USERPROFILE=root, APPDATA=root, LOCALAPPDATA=root,
                   TMP=root, TEMP=root, TMPDIR=root, XDG_CACHE_HOME=root,
                   PATH=os.path.dirname(sys.executable),
                   MEM0_DIR=root, MEMORY_DATA_DIR=root, MEMORY_VECTOR_STORE="qdrant",
                   MEMORY_EMBEDDING_DIMS="16", MEM0_TELEMETRY="false", DO_NOT_TRACK="1",
                   MEMORY_LOG_LEVEL="ERROR", MEMORY_PIPELINE_LOG_ENABLED="false",
                   MEMORY_PIPELINE_TRACE_ENABLED="false", OTEL_SDK_DISABLED="true",
                   ANONYMIZED_TELEMETRY="false", HF_HUB_OFFLINE="1", OPENAI_API_KEY="offline",
                   NO_PROXY="*", PYTHON_DOTENV_DISABLED="1")
        for phase in ("seed", "restart", "retired"):
            result = subprocess.run(
                [sys.executable, "-IB", "-X", "utf8", "-c",
                 "import runpy,sys; runpy.run_path(sys.argv[1])['worker'](*sys.argv[2:])",
                 str(Path(__file__).resolve()), provider, phase],
                cwd=root, env=env, timeout=60, capture_output=True, encoding="utf-8",
                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
            if result.returncode:
                print(result.stderr, file=sys.stderr)
                raise SystemExit(result.returncode)
            for line in result.stdout.splitlines():
                if line.startswith(("PASS ", "OBSERVE ")):
                    print(line, flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("provider", choices=("mem0", "hy-memory"))
    run(parser.parse_args().provider)
