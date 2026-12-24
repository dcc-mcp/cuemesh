import importlib.util
import pathlib
import subprocess
import tempfile
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("ci_plan", ROOT / "scripts" / "ci_plan.py")
ci_plan = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(ci_plan)


class ChangePlanTests(unittest.TestCase):
    def test_docs_only_runs_no_build_backed_gates(self):
        self.assertEqual(
            ci_plan.classify(["README.md", "docs/postgresql.md", ".github/CODEOWNERS"]),
            {"rust": False, "postgres": False},
        )

    def test_rust_change_requires_build_but_not_database_contracts(self):
        self.assertEqual(
            ci_plan.classify(["crates/cuemesh-manifest/src/lib.rs"]),
            {"rust": True, "postgres": False},
        )

    def test_persistence_change_requires_both_groups(self):
        self.assertEqual(
            ci_plan.classify(["crates/cuemesh-persist/src/work.rs"]),
            {"rust": True, "postgres": True},
        )

    def test_windows_separators_do_not_evade_planning(self):
        self.assertEqual(
            ci_plan.classify([r"crates\cuemesh-server\src\lib.rs"]),
            {"rust": True, "postgres": True},
        )

    def test_git_range_classifies_changed_file(self):
        with tempfile.TemporaryDirectory() as directory:
            repo = pathlib.Path(directory)
            git = lambda *args: subprocess.run(
                ["git", *args], cwd=repo, check=True, text=True, capture_output=True
            )
            git("init")
            git("config", "user.email", "ci@example.invalid")
            git("config", "user.name", "CI")
            (repo / "README.md").write_text("first\n", encoding="utf-8")
            git("add", "README.md")
            git("commit", "-m", "first")
            first = git("rev-parse", "HEAD").stdout.strip()
            (repo / "README.md").write_text("second\n", encoding="utf-8")
            git("add", "README.md")
            git("commit", "-m", "second")
            second = git("rev-parse", "HEAD").stdout.strip()
            self.assertEqual(
                ci_plan.changed_paths(first, second, str(repo)), ["README.md"]
            )
            # An explicit but unavailable base must fall back to head^ rather
            # than silently reporting an empty change set.
            self.assertEqual(
                ci_plan.changed_paths("deadbeef" * 5, second, str(repo)),
                ["README.md"],
            )
            (repo / "deleted.rs").write_text("removed later\n", encoding="utf-8")
            git("add", "deleted.rs")
            git("commit", "-m", "add removable file")
            third = git("rev-parse", "HEAD").stdout.strip()
            (repo / "deleted.rs").unlink()
            git("add", "-u")
            git("commit", "-m", "delete file")
            fourth = git("rev-parse", "HEAD").stdout.strip()
            # Deletions still select the gates that the removed code required.
            self.assertEqual(
                ci_plan.changed_paths(third, fourth, str(repo)), ["deleted.rs"]
            )


class GateVerdictTests(unittest.TestCase):
    def verdict(self, plan="success", static="success", postgres="success", required=False):
        return ci_plan.gate_verdict(plan, static, postgres, required)

    def test_all_planned_checks_pass(self):
        self.assertIsNone(self.verdict(required=True))

    def test_skipped_database_job_is_allowed_only_when_not_required(self):
        self.assertIsNone(self.verdict(postgres="skipped"))
        self.assertIn("required", self.verdict(postgres="skipped", required=True))

    def test_failed_or_cancelled_required_jobs_fail_the_gate(self):
        for result in ("failure", "cancelled", "skipped"):
            self.assertIsNotNone(self.verdict(static=result))
            self.assertIsNotNone(self.verdict(postgres=result, required=True))

    def test_plan_failure_cannot_be_hidden_by_skipped_dependants(self):
        self.assertIn("planning", self.verdict(plan="failure", postgres="skipped"))

    def test_unexpected_database_failure_is_not_ignored(self):
        self.assertIn("not planned", self.verdict(postgres="failure"))


if __name__ == "__main__":
    unittest.main()
