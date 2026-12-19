"""CueMesh Memory v1 loopback bridge. Run one process per private DB/SDK instance."""
import argparse
import hashlib
import hmac
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import os
import re
import sqlite3
from pathlib import Path


class Mem0:
    def __init__(self, sdk):
        self.sdk = sdk

    def write(self, scope, text):
        response = self.sdk.add(text, user_id=scope, infer=False)
        (row,) = response["results"]
        return row["id"]

    def search(self, scope, query, limit):
        response = self.sdk.search(query, filters={"user_id": scope}, top_k=limit)
        return [row["id"] for row in response["results"]]

    def read(self, scope, key):
        row = self.sdk.get(key)
        if row and row.get("user_id") == scope:
            return row["memory"]

    def forget(self, key):
        self.sdk.delete(key)


class HyMemory:
    def __init__(self, sdk):
        self.sdk = sdk

    def write(self, scope, text):
        row = self.sdk.add(text, user_id=scope, source="cuemesh")
        if not row["success"]:
            raise RuntimeError
        return row["memory_id"]

    def search(self, scope, query, limit):
        result = self.sdk.search(query, user_ids=[scope], layers=["l1_raw"], limit=limit)
        return [row["memory_id"] for row in result["memories"]["normal"]]

    def read(self, scope, key):
        row = self.sdk.get(key)
        if row and row.get("user_id") == scope:
            return row["content"]

    def forget(self, key):
        if not self.sdk.delete(key)["success"]:
            raise RuntimeError


class Bridge:
    def __init__(self, sdk, instance, db):
        self.sdk, self.instance, self.db = sdk, instance, db
        db.execute("""CREATE TABLE IF NOT EXISTS receipt (
            instance TEXT, scope TEXT, id TEXT, fingerprint TEXT, native TEXT, state TEXT,
            PRIMARY KEY(instance,scope,id), UNIQUE(instance,native))""")

    def handle(self, req):
        scope, op, args = req["scope"], req["op"], req["args"]
        if req["instance"] != self.instance or not re.fullmatch("[0-9a-f]{64}", scope):
            raise ValueError
        if op == "search":
            limit = args["limit"]
            if not 1 <= limit <= 50 or len(args["query"].encode()) > 256:
                raise ValueError
            if args["query"]:
                native = self.sdk.search(scope, args["query"], limit)[:limit]
            else:
                rows = self.db.execute("""SELECT native FROM receipt WHERE instance=? AND scope=?
                    AND state='live' ORDER BY rowid DESC LIMIT ?""", (self.instance, scope, limit))
                native = [row[0] for row in rows]
            hits = []
            for key in dict.fromkeys(native):
                row = self.db.execute("""SELECT id FROM receipt WHERE instance=? AND scope=?
                    AND native=? AND state='live'""", (self.instance, scope, key)).fetchone()
                if row:
                    hits.extend(self.read(scope, row[0], key))
            return hits

        source = args["id"]
        if not re.fullmatch("m_[0-9a-f]{64}", source):
            raise ValueError
        params = (self.instance, scope, source)
        where = " WHERE instance=? AND scope=? AND id=?"
        row = self.db.execute("SELECT state,native,fingerprint FROM receipt" + where, params).fetchone()
        if op == "read":
            return self.read(scope, source, row[1]) if row and row[0] == "live" else []
        if op == "write":
            text = args["text"]
            if not 0 < len(text.encode()) <= 4096:
                raise ValueError
            fingerprint = hashlib.sha256(text.encode()).hexdigest()
            if row:
                if row[0] == "live" and row[2] == fingerprint:
                    return []
                raise RuntimeError
            # Never repeat an SDK mutation after an ambiguous timeout or crash.
            with self.db:
                self.db.execute("INSERT INTO receipt VALUES(?,?,?,?,NULL,'pending')",
                                (*params, fingerprint))
            key = self.sdk.write(scope, text)
            if not isinstance(key, str) or not key:
                raise RuntimeError
            with self.db:
                self.db.execute("UPDATE receipt SET native=?,state='live'" + where, (key, *params))
        elif op == "forget":
            if row and row[0] == "pending":
                raise RuntimeError  # cannot attest purge of an unknown native ID
            with self.db:
                self.db.execute("INSERT OR IGNORE INTO receipt VALUES(?,?,?,NULL,NULL,'retired')", params)
                self.db.execute("UPDATE receipt SET state='retired',fingerprint=NULL" + where, params)
            if row and row[1]:
                if self.sdk.read(scope, row[1]) is None:
                    raise RuntimeError
                self.sdk.forget(row[1])
                with self.db:
                    self.db.execute("UPDATE receipt SET native=NULL" + where, params)
        else:
            raise ValueError
        return []

    def read(self, scope, source, native):
        text = self.sdk.read(scope, native)
        return [{"id": source, "text": text}] if text else []


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_POST(self):
        try:
            if self.path != "/v1/memory" or not hmac.compare_digest(
                self.headers.get("Authorization", ""), self.server.auth
            ):
                return self.send_error(403)
            length = int(self.headers["Content-Length"])
            if not 0 < length <= 32768:
                return self.send_error(400)
            data = json.loads(self.rfile.read(length))
            hits = self.server.bridge.handle(data)
            body = json.dumps(dict(scope=data["scope"], instance=data["instance"],
                                   ok=True, hits=hits), ensure_ascii=False).encode()
        except Exception:
            return self.send_error(502)
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def mem0_config(database):
    # Never share the SDK's default temporary vector directory across bridges.
    database = Path(database).resolve()
    private = database.with_name(database.name + ".mem0")
    private.mkdir(mode=0o700, exist_ok=True)
    return {
        "history_db_path": str(private / "history.sqlite"),
        "vector_store": {"provider": "qdrant", "config": {
            "path": str(private / "vectors"), "on_disk": True,
        }},
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("provider", choices=["mem0", "hy-memory"])
    parser.add_argument("--port", type=int, default=8129)
    parser.add_argument("--instance", required=True)
    parser.add_argument("--db", required=True)
    args = parser.parse_args()
    token = os.environ["CUEMESH_MEMORY_TOKEN"].strip()
    if not token:
        raise ValueError("missing bridge secret")
    if args.provider == "mem0":
        os.environ["MEM0_TELEMETRY"] = "false"
        from mem0 import Memory
        adapter = Mem0(Memory.from_config(mem0_config(args.db)))
    else:
        from hy_memory import HyMemoryClient
        adapter = HyMemory(HyMemoryClient.from_config({"mode": "lite"}))
    with HTTPServer(("127.0.0.1", args.port), Handler) as server:
        server.auth = "Bearer " + token
        server.bridge = Bridge(adapter, args.instance, sqlite3.connect(args.db))
        server.serve_forever()


if __name__ == "__main__":
    main()
