#!/usr/bin/env python3
"""Validate shipped agent skills against the CueMesh skill contract.

A skill is a directory under skills/ with a SKILL.md whose YAML frontmatter
names the skill exactly like its directory and describes when to use it. Every
relative link in the skill and in its references must resolve, because an agent
that follows a broken link cannot recover on its own. Assets must not contain
credential-shaped strings: examples ship placeholders, never real tokens.
"""
from __future__ import annotations

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SKILLS = ROOT / "skills"
MIN_DESCRIPTION = 40
MAX_DESCRIPTION = 600
SECRET = re.compile(
    r"(sk-[A-Za-z0-9]{20,}"          # OpenAI-shaped
    r"|cm_sub_[A-Za-z0-9_-]{16,}"    # CueMesh subscription credential
    r"|cm_node_[A-Za-z0-9_-]{16,}"   # CueMesh node credential
    r"|gh[pousr]_[A-Za-z0-9]{30,}"   # GitHub token
    r"|AKIA[0-9A-Z]{16})"            # AWS access key id
)
LINK = re.compile(r"\[[^\]]*\]\(([^)]+)\)")
SKIP_SCHEMES = ("http://", "https://", "mailto:", "#")


def fail(errors: list[str], path: Path, message: str) -> None:
    try:
        shown = path.relative_to(ROOT)
    except ValueError:
        shown = path
    errors.append(f"{shown}: {message}")


def frontmatter(text: str) -> tuple[dict[str, str], int, list[str]]:
    """Read the leading --- block. Returns fields, body offset and problems."""
    problems: list[str] = []
    if not text.startswith("---\n"):
        return {}, 0, ["SKILL.md must start with a --- frontmatter block"]
    end = text.find("\n---\n", 4)
    if end < 0:
        return {}, 0, ["frontmatter is not terminated by ---"]
    fields: dict[str, str] = {}
    for line in text[4:end].splitlines():
        if not line.strip():
            continue
        key, sep, value = line.partition(":")
        if not sep:
            problems.append(f"frontmatter line is not key: value: {line!r}")
            continue
        fields[key.strip()] = value.strip()
    return fields, end + len("\n---\n"), problems


def links(text: str) -> list[str]:
    found = []
    for target in LINK.findall(text):
        target = target.split(" ", 1)[0].strip()
        if target.startswith(SKIP_SCHEMES) or "://" in target:
            continue
        found.append(target.split("#", 1)[0])
    return [target for target in found if target]


def check_skill(directory: Path, errors: list[str]) -> None:
    skill = directory / "SKILL.md"
    if not skill.exists():
        fail(errors, directory, "missing SKILL.md")
        return
    text = skill.read_text(encoding="utf-8")
    fields, offset, problems = frontmatter(text)
    for problem in problems:
        fail(errors, skill, problem)

    name = fields.get("name", "")
    if name != directory.name:
        fail(errors, skill, f"frontmatter name {name!r} must match directory {directory.name!r}")
    description = fields.get("description", "")
    if not MIN_DESCRIPTION <= len(description) <= MAX_DESCRIPTION:
        fail(
            errors,
            skill,
            f"description must be {MIN_DESCRIPTION}-{MAX_DESCRIPTION} characters, got {len(description)}",
        )
    if "Use when" not in description and "Use for" not in description:
        fail(errors, skill, "description must say when to use the skill (Use when/Use for)")
    if not re.search(r"^# \S", text[offset:], re.MULTILINE):
        fail(errors, skill, "body needs a level-one heading")

    for target in links(text):
        if not (directory / target).exists():
            fail(errors, skill, f"link target does not exist: {target}")
    for reference in sorted((directory / "references").glob("*.md")) if (directory / "references").is_dir() else []:
        # Markdown links are relative to the file that contains them.
        for target in links(reference.read_text(encoding="utf-8")):
            if not (reference.parent / target).exists():
                fail(errors, reference, f"link target does not exist: {target}")

    for asset in sorted(directory.rglob("*")):
        if not asset.is_file() or asset == skill:
            continue
        try:
            content = asset.read_text(encoding="utf-8")
        except (UnicodeDecodeError, OSError):
            continue
        match = SECRET.search(content)
        if match:
            fail(errors, asset, f"credential-shaped string {match.group(0)[:12]}… in a shipped asset")


def main() -> int:
    if not SKILLS.is_dir():
        print("no skills directory; nothing to check")
        return 0
    errors: list[str] = []
    directories = sorted(path for path in SKILLS.iterdir() if path.is_dir())
    if not directories:
        errors.append("skills/ has no skill directories")
    for directory in directories:
        check_skill(directory, errors)
    for error in errors:
        print(f"error: {error}")
    if errors:
        print(f"{len(errors)} skill contract violation(s)")
        return 1
    print(f"{len(directories)} skill(s) match the contract")
    return 0


if __name__ == "__main__":
    sys.exit(main())
