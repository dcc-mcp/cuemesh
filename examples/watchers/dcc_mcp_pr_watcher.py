"""Zero-token CueMesh script watcher for DCC-MCP GitHub PR/CI state.

Emits the structured stdout protocol consumed by a CueMesh script watcher:

    {"status": "no_change"}
    {"status": "events", "events": [...]}

Only `ci.failed`, `pr.conflicting` and `pr.merged` are high-value; every other
poll is silent and costs no agent lane or LLM token. The watcher keeps a small
local state file so a repeated poll never re-emits the same transition.

Usage (configured as a CueMesh script watcher):
    command: python
    args:    [examples/watchers/dcc_mcp_pr_watcher.py]
    interval_seconds: 60

Requires `gh` on PATH and an authenticated GitHub CLI session. A single
GraphQL call scans all open PRs of the configured organization.
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Any

HIGH_VALUE = {"ci.failed", "pr.conflicting", "pr.merged"}

QUERY = """
query OpenPRs($owner: String!) {
  search(query: "org:$owner is:pr is:open", type: ISSUE, first: 50) {
    nodes {
      ... on PullRequest {
        number
        title
        url
        mergeable
        reviewDecision
        statusCheckRollup {
          state
        }
      }
    }
  }
}
"""


def gh_graphql(owner: str) -> dict[str, Any]:
    result = subprocess.run(
        ["gh", "api", "graphql", "-f", f"query={QUERY}", "-F", f"owner={owner}"],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    if result.returncode != 0:
        raise RuntimeError(result.stderr.strip() or "gh api graphql failed")
    return json.loads(result.stdout)


def classify(pr: dict[str, Any]) -> list[dict[str, str]]:
    number = pr.get("number")
    if not number:
        return []
    rollup = (pr.get("statusCheckRollup") or {}).get("state", "")
    url = pr.get("url", "")
    title = pr.get("title", f"PR #{number}")
    events: list[dict[str, str]] = []
    if rollup in {"FAILURE", "ERROR"}:
        events.append({
            "id": f"ci-failed-{number}",
            "event_type": "ci.failed",
            "title": f"CI failed: {title}",
            "description": url,
            "wake_agent": True,
        })
    if pr.get("mergeable") == "CONFLICTING":
        events.append({
            "id": f"conflicting-{number}",
            "event_type": "pr.conflicting",
            "title": f"Needs rebase: {title}",
            "description": url,
            "wake_agent": True,
        })
    return events


def merged_since(previous: dict[str, str], owner: str) -> list[dict[str, str]]:
    """Detect PRs that were open on the previous poll and closed (merged) now."""
    result = subprocess.run(
        ["gh", "api", "graphql", "-f", "query=" + QUERY, "-F", f"owner={owner}"],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    if result.returncode != 0:
        return []
    current = {
        str(node["number"])
        for node in json.loads(result.stdout)["data"]["search"]["nodes"]
        if isinstance(node, dict) and node.get("number")
    }
    events = []
    for number, title in previous.items():
        if number not in current:
            events.append({
                "id": f"merged-{number}",
                "event_type": "pr.merged",
                "title": f"Merged: {title}",
                "description": f"https://github.com/{owner}/pull/{number}",
                "wake_agent": True,
            })
    return events


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--org", default=os.environ.get("CUEMESH_WATCH_ORG", "dcc-mcp"))
    parser.add_argument("--state-file", default=os.environ.get("CUEMESH_WATCH_STATE"))
    args = parser.parse_args()

    try:
        response = gh_graphql(args.org)
        nodes = response["data"]["search"]["nodes"]
    except (RuntimeError, ValueError, KeyError) as exc:
        # A failed poll is a script error (non-zero exit), not a "no change".
        print(f"watcher error: {exc}", file=sys.stderr)
        return 1

    open_prs: dict[str, str] = {}
    events: list[dict[str, str]] = []
    for node in nodes:
        if not isinstance(node, dict) or not node.get("number"):
            continue
        number = str(node["number"])
        open_prs[number] = node.get("title", f"PR #{number}")
        events.extend(classify(node))

    state_path = Path(args.state_file) if args.state_file else None
    previous: dict[str, str] = {}
    if state_path and state_path.exists():
        try:
            previous = json.loads(state_path.read_text(encoding="utf-8"))
        except (ValueError, OSError):
            previous = {}
    if previous:
        events.extend(merged_since(previous, args.org))

    # Deduplicate by id within this poll; the server deduplicates across polls.
    seen: set[str] = set()
    unique = []
    for event in events:
        if event["event_type"] in HIGH_VALUE and event["id"] not in seen:
            seen.add(event["id"])
            unique.append(event)

    if state_path:
        state_path.parent.mkdir(parents=True, exist_ok=True)
        state_path.write_text(json.dumps(open_prs), encoding="utf-8")

    print(json.dumps({"status": "events", "events": unique} if unique else {"status": "no_change"}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
