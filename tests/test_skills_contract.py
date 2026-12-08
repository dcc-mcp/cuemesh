"""The skill checker must fail for the reasons it claims, not only pass."""
import importlib.util
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("check_skills", ROOT / "scripts" / "check_skills.py")
check_skills = importlib.util.module_from_spec(SPEC)
sys.modules["check_skills"] = check_skills
SPEC.loader.exec_module(check_skills)

GOOD = """---
name: sample
description: Use when verifying that a skill follows the CueMesh contract in CI.
---

# Sample

See [details](references/details.md).
"""

DETAILS = "# Details\n\nBack to [the skill](../SKILL.md).\n"


class SkillContractTests(unittest.TestCase):
    def build(self, name="sample", body=GOOD, details=DETAILS):
        directory = Path(tempfile.mkdtemp())
        skill = directory / name
        (skill / "references").mkdir(parents=True)
        (skill / "SKILL.md").write_text(body, encoding="utf-8")
        if details is not None:
            (skill / "references" / "details.md").write_text(details, encoding="utf-8")
        return skill

    def errors(self, skill):
        found = []
        check_skills.check_skill(skill, found)
        return " ".join(found)

    def test_a_complete_skill_passes(self):
        self.assertEqual(self.errors(self.build()), "")

    def test_a_mismatched_name_is_rejected(self):
        skill = self.build(body=GOOD.replace("name: sample", "name: other"))
        self.assertIn("must match directory", self.errors(skill))

    def test_a_description_without_a_trigger_is_rejected(self):
        skill = self.build(body=GOOD.replace(
            "Use when verifying that a skill follows the CueMesh contract in CI.",
            "Explains skills.",
        ))
        self.assertIn("when to use", self.errors(skill))

    def test_a_broken_link_is_rejected(self):
        skill = self.build(details="# Details\n\nBack to [gone](missing.md).\n")
        self.assertIn("does not exist", self.errors(skill))

    def test_a_credential_in_an_asset_is_rejected(self):
        skill = self.build()
        (skill / "assets").mkdir()
        (skill / "assets" / "example.txt").write_text("token=cm_sub_0123456789abcdef", encoding="utf-8")
        self.assertIn("credential-shaped", self.errors(skill))

    def test_missing_frontmatter_is_rejected(self):
        skill = self.build(body="# Sample\n\nNo frontmatter.\n")
        self.assertIn("frontmatter", self.errors(skill))


if __name__ == "__main__":
    unittest.main()
