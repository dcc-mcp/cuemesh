#!/usr/bin/env python3
"""Check that protocol-neutral crates do not acquire host dependencies.

The allowlist is the current dependency direction, not a preference graph.
Changing it is an architecture decision: move the capability behind a seam or
explicitly update this table in the same change.
"""
from __future__ import annotations

import pathlib
import sys
import tomllib

ROOT = pathlib.Path(__file__).resolve().parents[1]

# The CLI and server compose the application. Lower layers stay reusable by
# adapters, tests and future process hosts without depending on those hosts.
ALLOWED_DEPENDENCIES: dict[str, frozenset[str]] = {
    "cuemesh-manifest": frozenset(),
    "cuemesh-lifecycle": frozenset(),
    "cuemesh-evolution": frozenset(),
    "cuemesh-core": frozenset({"cuemesh-manifest"}),
    "cuemesh-adapters": frozenset({"cuemesh-core", "cuemesh-manifest"}),
    "cuemesh-persist": frozenset({"cuemesh-core"}),
    "cuemesh-server": frozenset(
        {
            "cuemesh-adapters",
            "cuemesh-core",
            "cuemesh-evolution",
            "cuemesh-lifecycle",
            "cuemesh-manifest",
            "cuemesh-persist",
        }
    ),
    "cuemesh-sdk": frozenset(
        {
            "cuemesh-core",
            "cuemesh-lifecycle",
            "cuemesh-manifest",
            "cuemesh-persist",
            "cuemesh-server",
        }
    ),
    # Executable composition root: it may select any library crate.
    "cuemesh-cli": None,
}


def cuemesh_dependencies(manifest: dict) -> set[str]:
    """Read normal, build and dev dependencies, including target overrides."""
    sections = []
    for name in ("dependencies", "dev-dependencies", "build-dependencies"):
        table = manifest.get(name, {})
        if isinstance(table, dict):
            sections.append(table)
    for target in manifest.get("target", {}).values():
        if not isinstance(target, dict):
            continue
        for name in ("dependencies", "dev-dependencies", "build-dependencies"):
            table = target.get(name, {})
            if isinstance(table, dict):
                sections.append(table)
    return {
        dependency
        for table in sections
        for dependency in table
        if dependency.startswith("cuemesh-")
    }


def boundary_violations(manifests: dict[str, dict]) -> list[str]:
    """Return explicit violations instead of raising on the first bad edge."""
    problems: list[str] = []
    for package, manifest in sorted(manifests.items()):
        if package not in ALLOWED_DEPENDENCIES:
            problems.append(f"{package}: new workspace crate needs a declared boundary")
            continue
        allowed = ALLOWED_DEPENDENCIES[package]
        if allowed is None:
            continue
        for dependency in sorted(cuemesh_dependencies(manifest) - allowed):
            problems.append(f"{package} must not depend on {dependency}")
    return problems


def workspace_manifests(root: pathlib.Path = ROOT) -> dict[str, dict]:
    workspace = tomllib.loads((root / "Cargo.toml").read_text(encoding="utf-8"))
    manifests: dict[str, dict] = {}
    for member in workspace["workspace"]["members"]:
        manifest = tomllib.loads((root / member / "Cargo.toml").read_text(encoding="utf-8"))
        package = manifest["package"]["name"]
        manifests[package] = manifest
    return manifests


def main() -> int:
    problems = boundary_violations(workspace_manifests())
    if problems:
        for problem in problems:
            print(f"crate boundary: {problem}", file=sys.stderr)
        return 1
    print("crate boundaries: ok")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
