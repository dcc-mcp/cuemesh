"""Offline contract tests for passing a report between two agents."""

import hashlib
import json
import threading
import unittest
from dataclasses import FrozenInstanceError, replace
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import parse_qs, urlsplit

from cuemesh import CueMeshClient, CueMeshError
from cuemesh.artifacts import ArtifactRef, pin_artifact, read_artifact_html


HTML = "<p>合成报告 · v1</p>" * 128
ENTRY = {"sha256": hashlib.sha256(HTML.encode()).hexdigest(), "size_bytes": len(HTML.encode())}
PATH = "/api/v1/artifacts/scene_1-A"


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        url = urlsplit(self.path)
        query = parse_qs(url.query)
        self.server.calls.append((url.path, query))
        if self.headers.get("Authorization") != "Bearer fixture":
            return self.reply(401, {})
        if url.path == "/api/v1/accounts/me":
            if self.server.on_identity:
                self.server.on_identity()
            return self.reply(200, self.server.identity)
        if url.path != PATH:
            return self.reply(404, {})
        manifest = dict(self.server.manifest)
        if query.get("include_html") == ["false"]:
            manifest.pop("html", None)
        self.reply(self.server.status, manifest)

    def reply(self, status, body):
        self.send_response(status)
        if status == 302:
            self.send_header("Location", "/a/scene_1-A/")
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps(body).encode())

    def log_message(self, *_):
        pass


class ArtifactTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = HTTPServer(("127.0.0.1", 0), Handler)
        cls.addClassCleanup(cls.server.server_close)
        thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        thread.start()
        cls.addClassCleanup(thread.join)
        cls.addClassCleanup(cls.server.shutdown)
        cls.base = f"http://127.0.0.1:{cls.server.server_port}"

    def setUp(self):
        self.client = CueMeshClient(self.base, token="fixture", timeout=2)
        self.server.on_identity = None
        self.server.identity = {"account_id": "studio"}
        self.server.calls = []
        self.server.status = 200
        self.server.manifest = {
            "id": "scene_1-A", "version": 1, "head_version": 2, "html": HTML,
            "files": {"index.html": ENTRY}, "version_url": "https://example.invalid/untrusted",
        }
        self.ref = ArtifactRef("studio", "scene_1-A", 1, **ENTRY)

    def test_metadata_only_handoff_and_historical_read(self):
        ref = pin_artifact(self.client, "scene_1-A", version=1)
        self.assertEqual(ref, self.ref)
        with self.assertRaises(FrozenInstanceError):
            ref.version = 2
        wire = json.dumps(ref.to_dict())
        self.assertLess(len(wire), 512)
        self.assertEqual(json.loads(wire), {
            "schema": "cuemesh.artifact.html.v1", "account_id": "studio",
            "artifact_id": "scene_1-A", "version": 1, **ENTRY,
        })
        recipient = CueMeshClient(self.base, token="fixture", timeout=2)
        self.assertEqual(read_artifact_html(recipient, ArtifactRef.from_dict(json.loads(wire))), HTML)
        self.assertEqual(self.server.calls, [
            ("/api/v1/accounts/me", {}), (PATH, {"version": ["1"], "include_html": ["false"]}),
            ("/api/v1/accounts/me", {}), (PATH, {"version": ["1"], "include_html": ["true"]}),
        ])

    def test_invalid_reference_never_requests_a_url(self):
        for key, bad in [
            ("url", "https://example.invalid"), ("token", "fixture"), ("schema", "other"),
            ("account_id", ""), ("account_id", "../owner"), ("artifact_id", "/a/page"),
            ("artifact_id", "events"), ("artifact_id", "a%2fb"), ("version", True),
            ("version", 0), ("version", 2**63), ("version", 1.0), ("sha256", "x" * 64),
            ("size_bytes", False), ("size_bytes", 2**21 + 1),
        ]:
            with self.subTest(key=key, bad=bad), self.assertRaises(ValueError):
                ArtifactRef.from_dict({**self.ref.to_dict(), key: bad})
        for value in [None, {}, "https://example.invalid/", {"schema": "cuemesh.artifact.html.v1"}]:
            with self.subTest(value=value), self.assertRaises(ValueError):
                ArtifactRef.from_dict(value)
        for aid in ["https://example.invalid/a/page", "//host", "..", "events", "a?version=2", "a" * 65]:
            with self.subTest(aid=aid), self.assertRaises(ValueError):
                pin_artifact(self.client, aid, version=1)
        with self.assertRaises(ValueError):
            pin_artifact(self.client, "scene_1-A", version=None)
        self.assertEqual(self.server.calls, [])

    def test_identity_checked_before_fetch_even_after_success(self):
        self.assertEqual(read_artifact_html(self.client, self.ref), HTML)
        for identity in [{"account_id": "other"}, {"account_id": "default"}, {}, None]:
            self.server.identity = identity
            self.server.calls.clear()
            with self.subTest(identity=identity), self.assertRaises(CueMeshError):
                read_artifact_html(self.client, self.ref)
            self.assertEqual(self.server.calls, [("/api/v1/accounts/me", {})])

    def test_changed_or_incomplete_manifest_is_rejected(self):
        original = self.server.manifest
        for change in [
            {"id": "other"}, {"version": 2}, {"version": True}, {"version": None},
            {"files": None}, {"files": {}}, {"files": {"index.html": {"size_bytes": 1}}},
        ]:
            with self.subTest(change=change):
                self.server.manifest = {**original, **change}
                with self.assertRaises(CueMeshError):
                    pin_artifact(self.client, "scene_1-A", version=1)
                with self.assertRaises(CueMeshError):
                    read_artifact_html(self.client, self.ref)

    def test_verify_manifest_and_actual_utf8_bytes_independently(self):
        original = self.server.manifest
        for change in [
            {"html": None}, {"html": HTML.replace("v1", "v2")}, {"html": HTML[:-1]},
            {"files": {"index.html": {**ENTRY, "sha256": "0" * 64}}},
            {"files": {"index.html": {**ENTRY, "size_bytes": len(HTML)}}},
        ]:
            self.server.manifest = {**original, **change}
            with self.subTest(fields=list(change)), self.assertRaises(CueMeshError):
                read_artifact_html(self.client, self.ref)

        # Even a manifest agreeing with a bad reference cannot override the bytes.
        wrong_size = replace(self.ref, size_bytes=len(HTML))
        self.server.manifest = {**original, "files": {"index.html": {**ENTRY, "size_bytes": len(HTML)}}}
        with self.assertRaises(CueMeshError):
            read_artifact_html(self.client, wrong_size)

    def test_one_credential_snapshot_per_read(self):
        def switch_account():
            self.client.token = None

        self.server.on_identity = switch_account
        self.assertEqual(read_artifact_html(self.client, self.ref), HTML)
        with self.assertRaises(CueMeshError) as raised:
            read_artifact_html(self.client, self.ref)
        self.assertEqual(raised.exception.status, 401)

    def test_response_budget_depends_on_pinned_size(self):
        self.server.manifest["title"] = "x" * (300 * 1024)
        with self.assertRaises(CueMeshError):
            read_artifact_html(self.client, self.ref)
        with self.assertRaises(CueMeshError):
            pin_artifact(self.client, "scene_1-A", version=1)

    def test_no_cache_redirect_or_fallback_after_denial(self):
        self.assertEqual(read_artifact_html(self.client, self.ref), HTML)
        self.server.manifest["error"] = HTML
        for status in (302, 401, 403, 404):
            self.server.calls.clear()
            self.server.status = status
            with self.subTest(status=status), self.assertRaises(CueMeshError) as raised:
                read_artifact_html(self.client, self.ref)
            self.assertEqual(raised.exception.status, status)
            self.assertIsNone(raised.exception.payload)
            self.assertNotIn(HTML, str(raised.exception))
            self.assertEqual(len(self.server.calls), 2)
