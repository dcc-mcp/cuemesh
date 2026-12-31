#!/usr/bin/env python3
"""Validate discovered public CueMesh capabilities against the conformance manifest.

Reads a live inventory JSON produced by `GET /api/v1/capabilities` (never a
hardcoded count) and verifies that every registered tool has:
- a discoverable contract (description, object input_schema, domain, scope)
- an explicit positive and negative/denial test mapping (via its domain or
  per-tool override in `tests/e2e/capability-conformance-manifest.json`)
- unchanged restriction reasons for declared restricted capabilities

Keep this script Python 3.7+ compatible and stdlib-only.
"""
from __future__ import annotations

import argparse
import json
import pathlib
import sys
from typing import Any, Dict, List, Set

DEFAULT_MANIFEST = (
    pathlib.Path(__file__).resolve().parents[1]
    / "tests"
    / "e2e"
    / "capability-conformance-manifest.json"
)


def evaluate_coverage(
    inventory: Dict[str, Any],
    manifest: Dict[str, Any],
    *,
    isolated_inventory: Dict[str, Any] | None = None,
) -> Dict[str, Any]:
    """Return a structured coverage report and list of contract violations."""
    violations: List[str] = []

    expected_contract = manifest.get("contract_version")
    actual_contract = inventory.get("tool_contract_version")
    if expected_contract and actual_contract != expected_contract:
        violations.append(
            f"contract version mismatch: inventory has {actual_contract!r}, "
            f"manifest expects {expected_contract!r}"
        )

    surfaces = inventory.get("surfaces") or {}
    automation = surfaces.get("automation_mcp") or {}
    tools = automation.get("tools")
    if not isinstance(tools, list) or not tools:
        return {
            "ok": False,
            "discovered_tools": 0,
            "covered_tools": 0,
            "restricted_tools": 0,
            "by_evidence_tier": {},
            "violations": ["inventory has no discovered automation_mcp tools"],
        }

    domain_map = manifest.get("domains") or {}
    tool_overrides = manifest.get("tools") or {}
    restricted_map = manifest.get("restricted") or {}

    seen: Set[str] = set()
    by_tier: Dict[str, int] = {}
    covered = 0

    for entry in tools:
        name = entry.get("name")
        if not isinstance(name, str) or not name.strip():
            violations.append("inventory entry missing non-empty tool name")
            continue
        if name in seen:
            violations.append(f"duplicate tool name in inventory: {name}")
            continue
        seen.add(name)

        if not isinstance(entry.get("description"), str) or not entry["description"].strip():
            violations.append(f"tool {name!r} missing description")
        if not isinstance(entry.get("input_schema"), dict):
            violations.append(f"tool {name!r} missing object input_schema")
        domain = entry.get("domain")
        if not isinstance(domain, str) or not domain.strip():
            violations.append(f"tool {name!r} missing domain")
            continue
        if not isinstance(entry.get("required_scope"), str) or not entry["required_scope"].strip():
            violations.append(f"tool {name!r} missing required_scope")

        mapping = tool_overrides.get(name) or domain_map.get(domain)
        if not isinstance(mapping, dict):
            violations.append(
                f"unmapped public capability: tool={name!r} domain={domain!r}"
            )
            continue

        positive = mapping.get("positive_test")
        negative = mapping.get("negative_test")
        tier = mapping.get("evidence_tier") or "unknown"
        if not isinstance(positive, str) or not positive.strip():
            violations.append(f"tool {name!r} missing positive_test mapping")
            continue
        if not isinstance(negative, str) or not negative.strip():
            violations.append(f"tool {name!r} missing negative_test mapping")
            continue

        covered += 1
        by_tier[tier] = by_tier.get(tier, 0) + 1

    for override_name in tool_overrides:
        if override_name not in seen:
            violations.append(f"stale tool override in manifest: {override_name!r}")

    for restricted_name in restricted_map:
        if restricted_name not in seen:
            violations.append(f"stale restricted declaration in manifest: {restricted_name!r}")

    restricted_checked = 0
    if isolated_inventory is not None:
        iso_tools = (
            (isolated_inventory.get("surfaces") or {})
            .get("automation_mcp", {})
            .get("tools")
            or []
        )
        iso_by_name = {
            item["name"]: item for item in iso_tools if isinstance(item.get("name"), str)
        }
        for name, spec in restricted_map.items():
            if spec.get("when") != "isolated_account":
                continue
            restricted_checked += 1
            iso_entry = iso_by_name.get(name)
            if iso_entry is None:
                violations.append(f"restricted tool missing in isolated inventory: {name!r}")
                continue
            if iso_entry.get("availability") != "restricted":
                violations.append(
                    f"restricted tool {name!r} changed availability in isolated inventory: "
                    f"{iso_entry.get('availability')!r}"
                )
            elif spec.get("reason") and iso_entry.get("availability_reason") != spec["reason"]:
                violations.append(
                    f"restricted tool {name!r} changed reason: "
                    f"{iso_entry.get('availability_reason')!r} != {spec['reason']!r}"
                )

    return {
        "ok": not violations,
        "contract_version": actual_contract,
        "discovered_tools": len(seen),
        "covered_tools": covered,
        "restricted_declared": len(restricted_map),
        "restricted_checked": restricted_checked,
        "by_evidence_tier": dict(sorted(by_tier.items())),
        "violations": violations,
    }


def main(argv: List[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inventory", required=True, type=pathlib.Path)
    parser.add_argument("--isolated-inventory", type=pathlib.Path, default=None)
    parser.add_argument("--manifest", type=pathlib.Path, default=DEFAULT_MANIFEST)
    parser.add_argument("--json-out", type=pathlib.Path, default=None)
    args = parser.parse_args(argv)

    inventory = json.loads(args.inventory.read_text(encoding="utf-8"))
    manifest = json.loads(args.manifest.read_text(encoding="utf-8"))
    isolated = (
        json.loads(args.isolated_inventory.read_text(encoding="utf-8"))
        if args.isolated_inventory
        else None
    )
    report = evaluate_coverage(inventory, manifest, isolated_inventory=isolated)
    payload = json.dumps(report, indent=2, sort_keys=True) + "\n"
    if args.json_out:
        args.json_out.parent.mkdir(parents=True, exist_ok=True)
        args.json_out.write_text(payload, encoding="utf-8")
    print(payload, end="")
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
