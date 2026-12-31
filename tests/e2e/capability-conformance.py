#!/usr/bin/env python3
"""Reusable dual-client public capability conformance runner.

Starts a disposable loopback `cuemesh serve --mode local` instance with private
CUEMESH_HOME / CUEMESH_ACCOUNTS_DIR directories, zero billable model traffic,
and no external credentials. Exercises the same authorized operations and
negative/denial cases across two independent clients:

1. Raw HTTP client (Bearer-only Authorization header)
2. Official Python SDK client (`cuemesh.CueMeshClient`)

Validates the live `GET /api/v1/capabilities` inventory against
`tests/e2e/capability-conformance-manifest.json` using
`scripts/check_capability_coverage.py`, and optionally writes a structured JSON
report via `--json-out`.
"""
from __future__ import annotations

import argparse
from contextlib import closing
from http.client import HTTPConnection
import importlib.util
import json
from pathlib import Path
import sys
import tempfile
import unittest
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "python"))
sys.path.insert(0, str(Path(__file__).resolve().parent / "fixtures"))

from cuemesh import CueMeshError  # noqa: E402
from provider_service import HOST, TIMEOUT, client as sdk_client, service  # noqa: E402

_SPEC = importlib.util.spec_from_file_location(
    "check_capability_coverage", ROOT / "scripts" / "check_capability_coverage.py"
)
_COVERAGE = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(_COVERAGE)

MANIFEST = {
    "agents": [
        {
            "id": "maya",
            "type": "generic",
            "entrypoints": {
                "acp": {
                    "command": [
                        sys.executable,
                        "-IB",
                        str(ROOT / "tests/fixtures/distribution_acp.py"),
                    ]
                }
            },
        }
    ]
}

_BINARY: Path | None = None
_RESULTS: list[dict[str, object]] = []


def _raw_http(base_url: str, method: str, path: str, *, token: str | None = None, body: object = None):
    port = urlsplit(base_url).port
    headers: dict[str, str] = {}
    payload = None
    if token is not None:
        headers["Authorization"] = f"Bearer {token}"
    if body is not None:
        headers["Content-Type"] = "application/json"
        payload = json.dumps(body).encode("utf-8")
    with closing(HTTPConnection(HOST, port, timeout=TIMEOUT)) as conn:
        conn.request(method, path, payload, headers)
        response = conn.getresponse()
        raw = response.read().decode("utf-8", errors="replace")
        if raw.strip():
            try:
                parsed = json.loads(raw)
            except json.JSONDecodeError:
                parsed = raw
        else:
            parsed = None
        return response.status, parsed


class CapabilityConformance(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory(prefix="cuemesh-capability-conformance-")
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def _record(self, case_id: str, client_pair: str, status: str = "passed", **extra):
        _RESULTS.append(
            {
                "case": case_id,
                "clients": client_pair,
                "evidence_tier": "fixture_loopback",
                "status": status,
                **extra,
            }
        )

    def test_capabilities_discovery_dual_client(self):
        with service(_BINARY, self.root, MANIFEST, "local") as owner:
            status, raw_inv = _raw_http(
                owner.base_url, "GET", "/api/v1/capabilities", token=owner.token
            )
            self.assertEqual(status, 200)
            sdk_inv = owner.capabilities()
            self.assertEqual(raw_inv["tool_contract_version"], sdk_inv["tool_contract_version"])
            self.assertEqual(
                len(raw_inv["surfaces"]["automation_mcp"]["tools"]),
                len(sdk_inv["surfaces"]["automation_mcp"]["tools"]),
            )
            manifest_data = json.loads(
                (ROOT / "tests/e2e/capability-conformance-manifest.json").read_text(encoding="utf-8")
            )
            report = _COVERAGE.evaluate_coverage(sdk_inv, manifest_data)
            self.assertTrue(report["ok"], f"coverage gate failed: {report['violations']}")
            self._record(
                "capabilities_discovery_dual_client",
                "raw_http+python_sdk",
                discovered_tools=report["discovered_tools"],
                covered_tools=report["covered_tools"],
            )

    def test_isolated_account_capability_restrictions(self):
        with service(_BINARY, self.root, MANIFEST, "local") as owner:
            sdk_inv = owner.capabilities()
            alice_tok = owner.request("POST", "/api/v1/accounts", body={"id": "alice"})["token"]
            alice = sdk_client(owner, alice_tok)
            iso_inv = alice.capabilities()
            self.assertTrue(iso_inv["account_scoped"])

            manifest_data = json.loads(
                (ROOT / "tests/e2e/capability-conformance-manifest.json").read_text(encoding="utf-8")
            )
            report = _COVERAGE.evaluate_coverage(
                sdk_inv, manifest_data, isolated_inventory=iso_inv
            )
            self.assertTrue(report["ok"], f"coverage gate failed: {report['violations']}")
            self._record(
                "isolated_account_capability_restrictions",
                "python_sdk",
                restricted_checked=report["restricted_checked"],
            )

    def test_unauthenticated_requests_rejected(self):
        with service(_BINARY, self.root, MANIFEST, "local") as owner:
            status, _ = _raw_http(owner.base_url, "GET", "/api/v1/capabilities")
            self.assertEqual(status, 401)
            status, _ = _raw_http(owner.base_url, "GET", "/api/v1/schedules")
            self.assertEqual(status, 401)
            self._record(
                "unauthenticated_requests_rejected",
                "raw_http",
            )

    def test_schedule_roundtrip_dual_client(self):
        with service(_BINARY, self.root, MANIFEST, "local") as owner:
            # Positive: raw HTTP creates schedule, Python SDK reads it back.
            status, created = _raw_http(
                owner.base_url,
                "POST",
                "/api/v1/schedules",
                token=owner.token,
                body={
                    "title": "Conformance check",
                    "prompt": "Report status",
                    "delay_seconds": 3600,
                },
            )
            self.assertEqual(status, 201)
            self.assertTrue(created["ok"])
            sched_id = created["schedule"]["id"]

            listed = owner.request("GET", "/api/v1/schedules")["schedules"]
            match = [item for item in listed if item["id"] == sched_id]
            self.assertEqual(len(match), 1)
            self.assertEqual(match[0]["title"], "Conformance check")
            self.assertEqual(match[0]["status"], "pending")

            # Positive: Python SDK cancels schedule, raw HTTP verifies readback.
            cancelled = owner.request("DELETE", f"/api/v1/schedules/{sched_id}")
            self.assertTrue(cancelled["ok"])
            status, after = _raw_http(
                owner.base_url, "GET", "/api/v1/schedules", token=owner.token
            )
            self.assertEqual(status, 200)
            after_match = [item for item in after["schedules"] if item["id"] == sched_id]
            self.assertEqual(len(after_match), 1)
            self.assertEqual(after_match[0]["status"], "cancelled")

            self._record(
                "schedule_roundtrip_dual_client",
                "raw_http+python_sdk",
            )

    def test_schedule_denials_and_invalid_input(self):
        with service(_BINARY, self.root, MANIFEST, "local") as owner:
            # Negative: malformed schedule payload rejected.
            status, _ = _raw_http(
                owner.base_url,
                "POST",
                "/api/v1/schedules",
                token=owner.token,
                body={"title": "Missing prompt"},
            )
            self.assertIn(status, (400, 422))

            status, created = _raw_http(
                owner.base_url,
                "POST",
                "/api/v1/schedules",
                token=owner.token,
                body={
                    "title": "Isolation check",
                    "prompt": "Report status",
                    "delay_seconds": 3600,
                },
            )
            self.assertEqual(status, 201)
            sched_id = created["schedule"]["id"]

            # Negative: isolated account cannot delete owner's schedule.
            alice_tok = owner.request("POST", "/api/v1/accounts", body={"id": "alice"})["token"]
            alice = sdk_client(owner, alice_tok)
            with self.assertRaises(CueMeshError) as err:
                alice.request("DELETE", f"/api/v1/schedules/{sched_id}")
            self.assertEqual(err.exception.status, 404)

            # Negative: cancelling unknown schedule returns 404.
            with self.assertRaises(CueMeshError) as missing_err:
                owner.request("DELETE", "/api/v1/schedules/nonexistent-id")
            self.assertEqual(missing_err.exception.status, 404)

            self._record(
                "schedule_denials_and_invalid_input",
                "raw_http+python_sdk",
            )


def main() -> int:
    global _BINARY
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--json-out", type=Path, default=None)
    args, remaining = parser.parse_known_args()
    _BINARY = args.binary.resolve()

    suite = unittest.defaultTestLoader.loadTestsFromTestCase(CapabilityConformance)
    runner = unittest.TextTestRunner(verbosity=2)
    result = runner.run(suite)

    summary = {
        "evidence_tier": "fixture_loopback",
        "ok": result.wasSuccessful(),
        "cases": _RESULTS,
        "tests_run": result.testsRun,
        "failures": len(result.failures),
        "errors": len(result.errors),
    }
    text = json.dumps(summary, indent=2, sort_keys=True) + "\n"
    if args.json_out:
        args.json_out.parent.mkdir(parents=True, exist_ok=True)
        args.json_out.write_text(text, encoding="utf-8")
    print(text, end="")
    return 0 if result.wasSuccessful() else 1


if __name__ == "__main__":
    raise SystemExit(main())
