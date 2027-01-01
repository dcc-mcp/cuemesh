import importlib.util
import pathlib
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location(
    "check_capability_coverage", ROOT / "scripts" / "check_capability_coverage.py"
)
coverage = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(coverage)


def sample_inventory(tools):
    return {
        "tool_contract_version": "cuemesh-automation/v1",
        "surfaces": {"automation_mcp": {"tools": tools}},
    }


def sample_manifest():
    return {
        "contract_version": "cuemesh-automation/v1",
        "domains": {
            "schedules": {
                "evidence_tier": "unit",
                "positive_test": "test_pos",
                "negative_test": "test_neg",
            }
        },
        "tools": {},
        "restricted": {
            "create_schedule": {
                "when": "isolated_account",
                "reason": "restricted in fixture",
            }
        },
    }


class CapabilityCoverageTests(unittest.TestCase):
    def test_valid_inventory_and_restricted_check_pass(self):
        tool = {
            "name": "create_schedule",
            "description": "Create a schedule",
            "domain": "schedules",
            "required_scope": "agent_turn",
            "input_schema": {"type": "object"},
            "availability": "available",
        }
        iso_tool = dict(
            tool,
            availability="restricted",
            availability_reason="restricted in fixture",
        )
        report = coverage.evaluate_coverage(
            sample_inventory([tool]),
            sample_manifest(),
            isolated_inventory=sample_inventory([iso_tool]),
        )
        self.assertTrue(report["ok"], report["violations"])
        self.assertEqual(report["discovered_tools"], 1)
        self.assertEqual(report["covered_tools"], 1)
        self.assertEqual(report["executed_tools"], 0)
        self.assertEqual(report["by_inheritance"], {"domain": 1, "operation": 0})
        self.assertEqual(report["operations"]["create_schedule"]["status"], "inherited_domain_only")
        self.assertEqual(report["restricted_checked"], 1)

    def test_unmapped_tool_fails_closed(self):
        tool = {
            "name": "new_undocumented_tool",
            "description": "New tool",
            "domain": "new_domain",
            "required_scope": "agent_turn",
            "input_schema": {"type": "object"},
        }
        manifest = sample_manifest()
        manifest["restricted"] = {}
        report = coverage.evaluate_coverage(sample_inventory([tool]), manifest)
        self.assertFalse(report["ok"])
        self.assertTrue(any("unmapped public capability" in v for v in report["violations"]))

    def test_missing_negative_test_fails(self):
        tool = {
            "name": "create_schedule",
            "description": "Create a schedule",
            "domain": "schedules",
            "required_scope": "agent_turn",
            "input_schema": {"type": "object"},
        }
        manifest = sample_manifest()
        del manifest["domains"]["schedules"]["negative_test"]
        report = coverage.evaluate_coverage(sample_inventory([tool]), manifest)
        self.assertFalse(report["ok"])
        self.assertTrue(any("negative_test" in v for v in report["violations"]))

    def test_stale_manifest_entries_fail(self):
        tool = {
            "name": "create_schedule",
            "description": "Create a schedule",
            "domain": "schedules",
            "required_scope": "agent_turn",
            "input_schema": {"type": "object"},
        }
        manifest = sample_manifest()
        manifest["tools"]["ghost_tool"] = {
            "evidence_tier": "unit",
            "positive_test": "a",
            "negative_test": "b",
        }
        report = coverage.evaluate_coverage(sample_inventory([tool]), manifest)
        self.assertFalse(report["ok"])
        self.assertTrue(any("stale tool override" in v for v in report["violations"]))

    def test_changed_restriction_reason_fails(self):
        tool = {
            "name": "create_schedule",
            "description": "Create a schedule",
            "domain": "schedules",
            "required_scope": "agent_turn",
            "input_schema": {"type": "object"},
        }
        iso_tool = dict(
            tool,
            availability="restricted",
            availability_reason="different reason",
        )
        report = coverage.evaluate_coverage(
            sample_inventory([tool]),
            sample_manifest(),
            isolated_inventory=sample_inventory([iso_tool]),
        )
        self.assertFalse(report["ok"])
        self.assertTrue(any("changed reason" in v for v in report["violations"]))

    def test_named_operation_execution_distinguishes_inheritance(self):
        manifest = sample_manifest()
        manifest["restricted"] = {}
        manifest["tools"]["create_schedule"] = {
            "evidence_tier": "e2e_dual_client",
            "positive_test": "case::positive",
            "negative_test": "case::negative",
        }
        tool = {
            "name": "create_schedule",
            "description": "Create a schedule",
            "domain": "schedules",
            "required_scope": "agent_turn",
            "input_schema": {"type": "object"},
        }
        execution = {
            "ok": True,
            "cases": [
                {
                    "case": "create_roundtrip",
                    "status": "passed",
                    "evidence_tier": "fixture_loopback",
                    "operations": {"create_schedule": "passed"},
                }
            ],
        }
        report = coverage.evaluate_coverage(
            sample_inventory([tool]),
            manifest,
            execution_reports=[execution],
        )
        self.assertTrue(report["ok"], report["violations"])
        self.assertEqual(report["executed_tools"], 1)
        self.assertEqual(report["by_inheritance"], {"domain": 0, "operation": 1})
        self.assertEqual(
            report["operations"]["create_schedule"]["observed_cases"],
            ["create_roundtrip:passed"],
        )

    def test_skipped_or_failed_execution_never_counts_as_covered(self):
        manifest = sample_manifest()
        manifest["restricted"] = {}
        tool = {
            "name": "create_schedule",
            "description": "Create a schedule",
            "domain": "schedules",
            "required_scope": "agent_turn",
            "input_schema": {"type": "object"},
        }
        for status in ("skipped", "failed", "error"):
            # A non-passing case cannot contribute success even if its payload
            # claims that an operation passed.
            for operation_outcome in (status, "passed"):
                with self.subTest(status=status, operation_outcome=operation_outcome):
                    execution = {
                        "ok": status == "skipped",
                        "cases": [
                            {
                                "case": "create_roundtrip",
                                "status": status,
                                "evidence_tier": "fixture_loopback",
                                "operations": {"create_schedule": operation_outcome},
                            }
                        ],
                    }
                    report = coverage.evaluate_coverage(
                        sample_inventory([tool]),
                        manifest,
                        execution_reports=[execution],
                    )
                    self.assertFalse(report["ok"])
                    self.assertEqual(report["executed_tools"], 0)
                    self.assertEqual(
                        report["operations"]["create_schedule"]["status"],
                        "execution_failed_or_skipped",
                    )
                    self.assertEqual(
                        report["operations"]["create_schedule"]["observed_cases"],
                        [f"create_roundtrip:{status}"],
                    )
                    self.assertTrue(
                        any("no successful named execution" in v for v in report["violations"])
                    )

    def test_invalid_manifest_and_execution_reports_fail_closed(self):
        tool = {
            "name": "create_schedule",
            "description": "Create a schedule",
            "domain": "schedules",
            "required_scope": "agent_turn",
            "input_schema": {"type": "object"},
        }
        manifest = sample_manifest()
        manifest["domains"]["schedules"]["evidence_tier"] = "unproven"
        report = coverage.evaluate_coverage(sample_inventory([tool]), manifest)
        self.assertFalse(report["ok"])
        self.assertTrue(any("invalid evidence_tier" in v for v in report["violations"]))

        manifest = sample_manifest()
        report = coverage.evaluate_coverage(
            sample_inventory([tool]),
            manifest,
            execution_reports=[
                {"ok": True, "cases": [{"case": "c", "status": "passed", "operations": []}]}
            ],
        )
        self.assertFalse(report["ok"])
        self.assertTrue(any("invalid per-operation outcomes" in v for v in report["violations"]))

        report = coverage.evaluate_coverage(
            sample_inventory([tool]),
            manifest,
            execution_reports=[{"ok": False, "cases": []}],
        )
        self.assertFalse(report["ok"])
        self.assertTrue(any("not ok" in v for v in report["violations"]))


if __name__ == "__main__":
    unittest.main()
