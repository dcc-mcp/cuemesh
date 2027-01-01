#!/usr/bin/env python3
"""Validate discovered public CueMesh capabilities against the conformance manifest.

Reads a live inventory JSON produced by `GET /api/v1/capabilities` (never a
hardcoded count) and verifies that every registered tool has:
- a discoverable contract (description, object input_schema, domain, scope)
- an explicit positive and negative/denial test mapping (via its domain or
  per-tool override in `tests/e2e/capability-conformance-manifest.json`)
- unchanged restriction reasons for declared restricted capabilities

The manifest distinguishes an inherited domain mapping from an executed
per-operation case. A domain mapping is only contract evidence; it never
counts as an executed test. Execution evidence comes from conformance case
reports (`--execution-report`), where each named case lists the operations
and outcomes actually observed. Skipped or failed cases never count as
executed coverage.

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

VALID_OUTCOMES = frozenset({"passed", "failed", "skipped", "error"})
VALID_TIERS = frozenset({"unit", "e2e_fixture", "e2e_dual_client", "unknown"})


def _case_operations(report: Dict[str, Any], violations: List[str]) -> Dict[str, Dict[str, Any]]:
    """Collect per-operation evidence from one or more conformance case reports."""
    evidence: Dict[str, Dict[str, Any]] = {}
    for case in report.get("cases") or []:
        if not isinstance(case, dict):
            violations.append("execution report contains a non-object case")
            continue
        case_id = case.get("case")
        status = case.get("status")
        if not isinstance(case_id, str) or not case_id.strip():
            violations.append("execution report case missing case id")
            continue
        if status not in VALID_OUTCOMES:
            violations.append(f"case {case_id!r} has invalid status {status!r}")
            continue
        ops = case.get("operations")
        if ops is None:
            ops = {}
        if not isinstance(ops, dict):
            violations.append(f"case {case_id!r} has invalid per-operation outcomes")
            continue
        for op, op_status in ops.items():
            if not isinstance(op, str) or not op.strip():
                violations.append(f"case {case_id!r} has invalid operation name")
                continue
            if op_status not in VALID_OUTCOMES:
                violations.append(
                    f"case {case_id!r} operation {op!r} has invalid outcome {op_status!r}"
                )
                continue
            # A non-passing case cannot contribute successful execution, even
            # when an operation within its payload claims to have passed.
            effective_status = op_status if status == "passed" else status
            record = evidence.setdefault(op, {"cases": [], "tiers": set(), "outcomes": set()})
            record["cases"].append(f"{case_id}:{effective_status}")
            record["tiers"].add(case.get("evidence_tier") or "unknown")
            record["outcomes"].add(effective_status)
    return evidence


def evaluate_coverage(
    inventory: Dict[str, Any],
    manifest: Dict[str, Any],
    *,
    isolated_inventory: Dict[str, Any] | None = None,
    execution_reports: List[Dict[str, Any]] | None = None,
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
            "executed_tools": 0,
            "restricted_declared": len(manifest.get("restricted") or {}),
            "restricted_checked": 0,
            "by_evidence_tier": {},
            "by_inheritance": {},
            "operations": {},
            "violations": ["inventory has no discovered automation_mcp tools"],
        }

    domain_map = manifest.get("domains") or {}
    tool_overrides = manifest.get("tools") or {}
    restricted_map = manifest.get("restricted") or {}
    if not isinstance(domain_map, dict) or not isinstance(tool_overrides, dict):
        violations.append("manifest domains and tools must be objects")
        return {
            "ok": False,
            "violations": violations,
            "discovered_tools": 0,
            "covered_tools": 0,
            "executed_tools": 0,
            "restricted_declared": len(restricted_map),
            "restricted_checked": 0,
            "by_evidence_tier": {},
            "by_inheritance": {},
            "operations": {},
        }

    for domain_name, mapping in domain_map.items():
        if not isinstance(mapping, dict):
            violations.append(f"domain {domain_name!r} mapping must be an object")
            continue
        if mapping.get("evidence_tier") not in VALID_TIERS:
            violations.append(f"domain {domain_name!r} has invalid evidence_tier")
        for key in ("positive_test", "negative_test"):
            if not isinstance(mapping.get(key), str) or not mapping[key].strip():
                violations.append(f"domain {domain_name!r} missing {key} mapping")
    for name, override in tool_overrides.items():
        if not isinstance(override, dict):
            violations.append(f"tool override {name!r} must be an object")
            continue
        if override.get("evidence_tier") not in VALID_TIERS:
            violations.append(f"tool override {name!r} has invalid evidence_tier")
        for key in ("positive_test", "negative_test"):
            if not isinstance(override.get(key), str) or not override[key].strip():
                violations.append(f"tool override {name!r} missing {key} mapping")

    case_evidence: Dict[str, Dict[str, Any]] = {}
    case_reports = [r for r in (execution_reports or []) if isinstance(r, dict)]
    if execution_reports is not None and len(case_reports) != len(execution_reports):
        violations.append("execution report must be an object")
    for report in case_reports:
        if not report.get("ok", True):
            violations.append("execution report is not ok; coverage cannot be trusted")
        for op, record in _case_operations(report, violations).items():
            merged = case_evidence.setdefault(op, {"cases": [], "tiers": set(), "outcomes": set()})
            merged["cases"].extend(record["cases"])
            merged["tiers"].update(record["tiers"])
            merged["outcomes"].update(record["outcomes"])

    seen: Set[str] = set()
    by_tier: Dict[str, int] = {}
    by_inheritance: Dict[str, int] = {"domain": 0, "operation": 0}
    operations: Dict[str, Dict[str, Any]] = {}
    covered = 0
    executed = 0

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

        specific = name in tool_overrides
        mapping = tool_overrides.get(name) if specific else domain_map.get(domain)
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
        inheritance = "operation" if specific else "domain"
        by_inheritance[inheritance] += 1

        observed = case_evidence.get(name)
        op_status = "inherited_domain_only"
        observed_cases: List[str] = []
        observed_tiers: List[str] = []
        if observed:
            observed_cases = sorted(observed["cases"])
            observed_tiers = sorted(observed["tiers"])
            if "passed" in observed["outcomes"] and "failed" not in observed["outcomes"] \
                    and "error" not in observed["outcomes"]:
                op_status = "executed"
                executed += 1
            else:
                op_status = "execution_failed_or_skipped"
                violations.append(
                    f"tool {name!r} has no successful named execution: {observed_cases}"
                )
        operations[name] = {
            "domain": domain,
            "mapping": inheritance,
            "status": op_status,
            "contract_tier": tier,
            "positive_test": positive,
            "negative_test": negative,
            "observed_cases": observed_cases,
            "observed_tiers": observed_tiers,
        }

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
        "executed_tools": executed,
        "restricted_declared": len(restricted_map),
        "restricted_checked": restricted_checked,
        "by_evidence_tier": dict(sorted(by_tier.items())),
        "by_inheritance": dict(sorted(by_inheritance.items())),
        "operations": dict(sorted(operations.items())),
        "violations": violations,
    }


def main(argv: List[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inventory", required=True, type=pathlib.Path)
    parser.add_argument("--isolated-inventory", type=pathlib.Path, default=None)
    parser.add_argument("--execution-report", type=pathlib.Path, action="append", default=[])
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
    reports = [
        json.loads(path.read_text(encoding="utf-8")) for path in args.execution_report
    ]
    report = evaluate_coverage(
        inventory,
        manifest,
        isolated_inventory=isolated,
        execution_reports=reports if reports else None,
    )
    payload = json.dumps(report, indent=2, sort_keys=True) + "\n"
    if args.json_out:
        args.json_out.parent.mkdir(parents=True, exist_ok=True)
        args.json_out.write_text(payload, encoding="utf-8")
    print(payload, end="")
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
