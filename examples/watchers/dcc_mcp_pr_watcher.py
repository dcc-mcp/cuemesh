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

Requires `gh` on PATH and an authenticated GitHub CLI session. A **single**
`gh api graphql` call scans all open PRs of the configured organization and
cross-checks recently merged PRs through two aliased searches.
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
PAGE_SIZE = 50

# Both searches are passed as GraphQL *variables*. Previously the search string
# was written as "org:$owner is:pr is:open" inside a string literal, where
# `$owner` is plain text: GitHub rejects it with "Variable $owner is declared
# but not used". Using variables for the whole search string avoids that.
QUERY = """
query Poll($openSearch: String!, $mergedSearch: String!) {
  open: search(query: $openSearch, type: ISSUE, first: 50) {
    pageInfo { hasNextPage }
    nodes {
      ... on PullRequest {
        number
        title
        url
        mergeable
        statusCheckRollup { state }
      }
    }
  }
  merged: search(query: $mergedSearch, type: ISSUE, first: 50) {
    pageInfo { hasNextPage }
    nodes {
      ... on PullRequest {
        number
        title
        url
        merged
      }
    }
  }
}
"""


def build_search_queries(org: str) -> tuple[str, str]:
    """Return the two search strings passed as GraphQL variables."""
    return (
        f"org:{org} is:pr is:open",
        f"org:{org} is:pr is:merged sort:updated-desc",
    )


def gh_graphql(org: str, gh_bin: str = "gh") -> dict[str, Any]:
    """Run exactly one GraphQL call with both searches as bound variables."""
    open_search, merged_search = build_search_queries(org)
    result = subprocess.run(
        [
            gh_bin, "api", "graphql",
            "-f", "query=" + QUERY,
            "-f", "openSearch=" + open_search,
            "-f", "mergedSearch=" + merged_search,
        ],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    if result.returncode != 0:
        raise RuntimeError(result.stderr.strip() or "gh api graphql failed")
    return json.loads(result.stdout)


def _pr_number(node: Any) -> str | None:
    if isinstance(node, dict) and node.get("number"):
        return str(node["number"])
    return None


def classify(pr: dict[str, Any]) -> list[dict[str, str]]:
    """Emit events for a single open PR. Never infers merge from absence."""
    number = _pr_number(pr)
    if number is None:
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


def merged_events(
    previous: dict[str, str],
    merged_nodes: list[Any],
    *,
    open_has_next_page: bool,
    merged_has_next_page: bool,
) -> list[dict[str, str]]:
    """Emit pr.merged only for PRs explicitly confirmed merged in this scan.

    A PR missing from the open list is NOT proof of a merge: it may have been
    closed unmerged, or pushed past the first-page window. We require an
    explicit `merged: true` entry from the merged search, and stay silent when
    either page is truncated (incomplete evidence).
    """
    if open_has_next_page or merged_has_next_page:
        return []
    merged: dict[str, dict[str, Any]] = {}
    for node in merged_nodes:
        number = _pr_number(node)
        if number is not None and isinstance(node, dict) and node.get("merged") is True:
            merged[number] = node
    events: list[dict[str, str]] = []
    for number, title in previous.items():
        node = merged.get(number)
        if node is None:
            continue
        events.append({
            "id": f"merged-{number}",
            "event_type": "pr.merged",
            "title": f"Merged: {title}",
            "description": node.get("url") or "",
            "wake_agent": True,
        })
    return events


def scan(response: dict[str, Any]) -> tuple[dict[str, str], list[dict[str, str]], list[Any], bool, bool]:
    """Split a single GraphQL response into open state, events, merged nodes,
    and the two pagination flags. Raises on an unusable payload."""
    data = response["data"]
    open_page = data["open"]
    merged_page = data["merged"]
    open_nodes = open_page["nodes"]
    merged_nodes = merged_page["nodes"]
    open_prs: dict[str, str] = {}
    events: list[dict[str, str]] = []
    for node in open_nodes:
        number = _pr_number(node)
        if number is None:
            continue
        open_prs[number] = node.get("title", f"PR #{number}")
        events.extend(classify(node))
    return (
        open_prs,
        events,
        merged_nodes,
        bool(open_page["pageInfo"]["hasNextPage"]),
        bool(merged_page.get("pageInfo", {}).get("hasNextPage", False)),
    )


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--org", default=os.environ.get("CUEMESH_WATCH_ORG", "dcc-mcp"))
    parser.add_argument("--state-file", default=os.environ.get("CUEMESH_WATCH_STATE"))
    parser.add_argument("--gh-bin", default=os.environ.get("CUEMESH_GH_BIN", "gh"))
    args = parser.parse_args()

    try:
        response = gh_graphql(args.org, args.gh_bin)
        open_prs, events, merged_nodes, open_next, merged_next = scan(response)
    except (RuntimeError, ValueError, KeyError, TypeError) as exc:
        # A failed poll is a script error (non-zero exit), not a "no change".
        print(f"watcher error: {exc}", file=sys.stderr)
        return 1

    state_path = Path(args.state_file) if args.state_file else None
    previous: dict[str, str] = {}
    if state_path and state_path.exists():
        try:
            previous = json.loads(state_path.read_text(encoding="utf-8"))
        except (ValueError, OSError):
            previous = {}

    if previous:
        events.extend(merged_events(
            previous, merged_nodes,
            open_has_next_page=open_next,
            merged_has_next_page=merged_next,
        ))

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
