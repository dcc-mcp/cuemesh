"""Tests for the DCC-MCP PR/CI reference script watcher protocol."""
from __future__ import annotations

import importlib.util
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "examples" / "watchers" / "dcc_mcp_pr_watcher.py"


def load_module():
    spec = importlib.util.spec_from_file_location("dcc_mcp_pr_watcher", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class ClassifyTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.mod = load_module()

    def test_clean_pr_is_silent(self):
        events = self.mod.classify({
            "number": 7,
            "title": "Green PR",
            "url": "https://github.com/dcc-mcp/x/pull/7",
            "mergeable": "MERGEABLE",
            "statusCheckRollup": {"state": "SUCCESS"},
        })
        self.assertEqual(events, [])

    def test_failed_ci_emits_high_value_event(self):
        events = self.mod.classify({
            "number": 8,
            "title": "Red PR",
            "url": "https://github.com/dcc-mcp/x/pull/8",
            "mergeable": "MERGEABLE",
            "statusCheckRollup": {"state": "FAILURE"},
        })
        self.assertEqual([e["event_type"] for e in events], ["ci.failed"])
        self.assertTrue(events[0]["wake_agent"])
        self.assertEqual(events[0]["id"], "ci-failed-8")

    def test_conflicting_pr_emits_high_value_event(self):
        events = self.mod.classify({
            "number": 9,
            "title": "Conflict PR",
            "url": "https://github.com/dcc-mcp/x/pull/9",
            "mergeable": "CONFLICTING",
            "statusCheckRollup": {"state": "SUCCESS"},
        })
        self.assertEqual([e["event_type"] for e in events], ["pr.conflicting"])

    def test_main_emits_no_change_when_nothing_high_value(self):
        fake = mock.Mock(returncode=0, stdout=json.dumps({
            "data": {"search": {"nodes": [{
                "number": 10, "title": "Clean", "url": "u",
                "mergeable": "MERGEABLE", "statusCheckRollup": {"state": "SUCCESS"},
            }]}}
        }), stderr="")
        with tempfile.TemporaryDirectory() as tmp:
            state = Path(tmp) / "state.json"
            argv = ["prog", "--org", "dcc-mcp", "--state-file", str(state)]
            with mock.patch.object(self.mod.subprocess, "run", return_value=fake), \
                 mock.patch.object(sys, "argv", argv), \
                 mock.patch("builtins.print") as output:
                rc = self.mod.main()
            self.assertEqual(rc, 0)
            payload = json.loads(output.call_args.args[0])
            self.assertEqual(payload, {"status": "no_change"})
            self.assertEqual(json.loads(state.read_text()), {"10": "Clean"})

    def test_main_emits_events_for_conflicting_pr(self):
        fake = mock.Mock(returncode=0, stdout=json.dumps({
            "data": {"search": {"nodes": [{
                "number": 11, "title": "Broken", "url": "u",
                "mergeable": "CONFLICTING", "statusCheckRollup": {"state": "FAILURE"},
            }]}}
        }), stderr="")
        with tempfile.TemporaryDirectory() as tmp:
            argv = ["prog", "--org", "dcc-mcp", "--state-file", str(Path(tmp) / "s.json")]
            with mock.patch.object(self.mod.subprocess, "run", return_value=fake), \
                 mock.patch.object(sys, "argv", argv), \
                 mock.patch("builtins.print") as output:
                rc = self.mod.main()
            self.assertEqual(rc, 0)
            payload = json.loads(output.call_args.args[0])
            self.assertEqual(payload["status"], "events")
            types = {e["event_type"] for e in payload["events"]}
            self.assertEqual(types, {"ci.failed", "pr.conflicting"})


if __name__ == "__main__":
    unittest.main()
