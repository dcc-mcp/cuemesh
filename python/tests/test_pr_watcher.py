"""Tests for the DCC-MCP PR/CI reference script watcher protocol."""
from __future__ import annotations

import importlib.util
import json
import sys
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


MOD = load_module()


def _open_node(number, *, state="SUCCESS", mergeable="MERGEABLE"):
    return {
        "number": number, "title": f"PR #{number}",
        "url": f"https://github.com/dcc-mcp/x/pull/{number}",
        "mergeable": mergeable, "statusCheckRollup": {"state": state},
    }


def _response(open_nodes, merged_nodes=None, *, open_next=False, merged_next=False):
    return {"data": {
        "open": {"nodes": open_nodes, "pageInfo": {"hasNextPage": open_next}},
        "merged": {"nodes": merged_nodes or [], "pageInfo": {"hasNextPage": merged_next}},
    }}


class QueryContractTests(unittest.TestCase):
    """Finding 1: the GraphQL query must bind the owner/search as variables,
    never interpolate `$owner` inside a string literal."""

    def test_query_declares_and_uses_both_search_variables(self):
        q = MOD.QUERY
        self.assertIn("query Poll($openSearch: String!, $mergedSearch: String!)", q)
        self.assertIn("search(query: $openSearch", q)
        self.assertIn("search(query: $mergedSearch", q)
        # The broken form interpolated a declared variable inside a literal.
        self.assertNotIn('"org:$owner', q)
        self.assertNotIn("$owner: String!", q)

    def test_gh_graphql_uses_exactly_one_call_with_variable_values(self):
        fake = mock.Mock(returncode=0, stdout=json.dumps(_response([])), stderr="")
        with mock.patch.object(MOD.subprocess, "run", return_value=fake) as run:
            MOD.gh_graphql("dcc-mcp")
        self.assertEqual(run.call_count, 1)
        argv = run.call_args.args[0]
        self.assertEqual(argv[:3], ["gh", "api", "graphql"])
        self.assertIn("query=" + MOD.QUERY, argv)
        self.assertIn("openSearch=org:dcc-mcp is:pr is:open", argv)
        self.assertIn("mergedSearch=org:dcc-mcp is:pr is:merged sort:updated-desc", argv)

    def test_uses_custom_gh_binary(self):
        fake = mock.Mock(returncode=0, stdout=json.dumps(_response([])), stderr="")
        with mock.patch.object(MOD.subprocess, "run", return_value=fake) as run:
            MOD.gh_graphql("dcc-mcp", gh_bin="gh-stub")
        self.assertEqual(run.call_args.args[0][0], "gh-stub")


class ClassifyTests(unittest.TestCase):
    def test_clean_pr_is_silent(self):
        self.assertEqual(MOD.classify(_open_node(7)), [])

    def test_failed_ci_emits_high_value_event(self):
        events = MOD.classify(_open_node(8, state="FAILURE"))
        self.assertEqual([e["event_type"] for e in events], ["ci.failed"])
        self.assertTrue(events[0]["wake_agent"])
        self.assertEqual(events[0]["id"], "ci-failed-8")

    def test_conflicting_pr_emits_high_value_event(self):
        events = MOD.classify(_open_node(9, mergeable="CONFLICTING"))
        self.assertEqual([e["event_type"] for e in events], ["pr.conflicting"])


class MergedTests(unittest.TestCase):
    """Finding 2: merged must be explicit; absence from open list is not proof,
    and truncated pages must keep the watcher silent."""

    def test_absent_from_open_without_confirmation_is_silent(self):
        events = MOD.merged_events({"7": "PR #7"}, [], open_has_next_page=False,
                                   merged_has_next_page=False)
        self.assertEqual(events, [])

    def test_closed_unmerged_is_not_reported(self):
        events = MOD.merged_events(
            {"7": "PR #7"}, [{"number": 7, "merged": False, "url": "u"}],
            open_has_next_page=False, merged_has_next_page=False,
        )
        self.assertEqual(events, [])

    def test_explicit_merged_is_reported(self):
        events = MOD.merged_events(
            {"7": "PR #7"}, [{"number": 7, "merged": True, "url": "u"}],
            open_has_next_page=False, merged_has_next_page=False,
        )
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0]["event_type"], "pr.merged")
        self.assertEqual(events[0]["wake_agent"], True)

    def test_truncated_page_is_silent(self):
        confirmed = [{"number": 7, "merged": True, "url": "u"}]
        self.assertEqual(MOD.merged_events({"7": "PR #7"}, confirmed,
                                           open_has_next_page=True,
                                           merged_has_next_page=False), [])
        self.assertEqual(MOD.merged_events({"7": "PR #7"}, confirmed,
                                           open_has_next_page=False,
                                           merged_has_next_page=True), [])


class EndToEndTests(unittest.TestCase):
    def _run_main(self, response, tmp_path):
        fake = mock.Mock(returncode=0, stdout=json.dumps(response), stderr="")
        argv = ["prog", "--org", "dcc-mcp", "--state-file", str(tmp_path), "--gh-bin", "gh-stub"]
        with mock.patch.object(MOD.subprocess, "run", return_value=fake) as run, \
             mock.patch.object(sys, "argv", argv), \
             mock.patch("builtins.print") as out:
            rc = MOD.main()
        self.assertEqual(rc, 0)
        self.assertEqual(run.call_count, 1, "each poll must use a single GraphQL call")
        return json.loads(out.call_args.args[0])

    def test_no_change_when_nothing_high_value(self):
        import tempfile
        with tempfile.TemporaryDirectory() as tmp:
            state = Path(tmp) / "state.json"
            payload = self._run_main(_response([_open_node(10)]), state)
            self.assertEqual(payload, {"status": "no_change"})
            self.assertEqual(json.loads(state.read_text()), {"10": "PR #10"})

    def test_emits_events_for_conflicting_pr(self):
        import tempfile
        with tempfile.TemporaryDirectory() as tmp:
            state = Path(tmp) / "state.json"
            payload = self._run_main(_response([_open_node(11, mergeable="CONFLICTING", state="FAILURE")]), state)
            self.assertEqual(payload["status"], "events")
            types = {e["event_type"] for e in payload["events"]}
            self.assertEqual(types, {"ci.failed", "pr.conflicting"})

    def test_emits_merged_only_with_explicit_confirmation(self):
        import tempfile
        with tempfile.TemporaryDirectory() as tmp:
            state = Path(tmp) / "state.json"
            state.write_text(json.dumps({"7": "PR #7"}), encoding="utf-8")
            merged = [{"number": 7, "merged": True, "url": "u"}]
            payload = self._run_main(_response([], merged), state)
            self.assertEqual([e["event_type"] for e in payload["events"]], ["pr.merged"])
            # State is now empty: no re-emit on the next poll.
            self.assertEqual(json.loads(state.read_text()), {})


if __name__ == "__main__":
    unittest.main()
