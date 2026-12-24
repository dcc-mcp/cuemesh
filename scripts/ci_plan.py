#!/usr/bin/env python3
"""Choose the expensive CI gates that apply to a change set.

The workflow always runs the small static job and its aggregate verdict. This
script only selects the build-backed gates, so documentation-only changes do
not pay for compiling or provisioning an ephemeral database.
"""
from __future__ import annotations

import argparse
import subprocess
import sys
from collections.abc import Iterable

RUST_FILES = {
    "Cargo.toml",
    "Cargo.lock",
    "rust-toolchain.toml",
    "justfile",
    "vx.toml",
    "vx.lock",
    ".github/workflows/quality-gates.yml",
}
RUST_PREFIXES = ("crates/",)
POSTGRES_FILES = RUST_FILES | {"tests/e2e/feed-postgres.ps1"}
POSTGRES_PREFIXES = (
    "crates/cuemesh-core/",
    "crates/cuemesh-persist/",
    "crates/cuemesh-server/",
)


def classify(paths: Iterable[str]) -> dict[str, bool]:
    """Return the build-backed gate groups affected by repository paths."""
    changed = {path.replace("\\", "/") for path in paths}
    rust = any(path in RUST_FILES or path.startswith(RUST_PREFIXES) for path in changed)
    postgres = any(
        path in POSTGRES_FILES or path.startswith(POSTGRES_PREFIXES) for path in changed
    )
    return {"rust": rust, "postgres": postgres}


def gate_verdict(
    plan_result: str,
    static_result: str,
    postgres_result: str,
    postgres_required: bool,
) -> str | None:
    """Return why the aggregate cannot pass, or None when it is green."""
    if plan_result != "success":
        return f"planning did not succeed ({plan_result})"
    if static_result != "success":
        return f"static checks did not succeed ({static_result})"
    if postgres_required and postgres_result != "success":
        return f"PostgreSQL contracts were required but finished as {postgres_result}"
    if not postgres_required and postgres_result not in {"success", "skipped"}:
        return f"PostgreSQL contracts were not planned but finished as {postgres_result}"
    return None


def _git(cwd: str, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["git", *args], cwd=cwd, check=False, text=True, capture_output=True
    )


def changed_paths(base: str, head: str, cwd: str = ".") -> list[str]:
    """List paths changed between base and head, with bounded fallbacks.

    Pull requests compare against the merge base. A new branch or a manual run
    without a usable base falls back to the commit's first parent. A root
    commit falls back to git's root diff. An unavailable git range is an error,
    never an empty change set that silently skips required gates.
    """
    if not head:
        raise ValueError("head revision is required")
    explicit = bool(base) and set(base) != {"0"}
    if explicit:
        result = _git(cwd, "diff", "--name-only", f"{base}...{head}")
        if result.returncode == 0:
            return result.stdout.splitlines()
    result = _git(cwd, "diff", "--name-only", f"{head}^", head)
    if result.returncode == 0:
        return result.stdout.splitlines()
    result = _git(
        cwd, "diff-tree", "--root", "--no-commit-id", "--name-only", "-r", head
    )
    if result.returncode == 0:
        return result.stdout.splitlines()
    raise RuntimeError(result.stderr.strip() or "cannot determine changed paths")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", default="")
    parser.add_argument("--head", default="HEAD")
    parser.add_argument("--verdict", action="store_true")
    parser.add_argument("--plan-result", default="")
    parser.add_argument("--static-result", default="")
    parser.add_argument("--postgres-result", default="")
    parser.add_argument("--postgres-required", choices=("true", "false"), default="false")
    args = parser.parse_args()
    if args.verdict:
        failure = gate_verdict(
            args.plan_result,
            args.static_result,
            args.postgres_result,
            args.postgres_required == "true",
        )
        if failure is not None:
            print(f"quality gate: {failure}", file=sys.stderr)
            return 1
        print("quality gate: all planned checks passed")
        return 0
    paths = changed_paths(args.base, args.head)
    for name, required in classify(paths).items():
        print(f"{name}={'true' if required else 'false'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
