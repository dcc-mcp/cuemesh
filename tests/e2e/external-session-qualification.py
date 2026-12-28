"""Fail-closed evidence gate for real Codex/Claude federation qualification."""
from __future__ import annotations
import argparse
import json
import os
from pathlib import Path

REQUIRED_BINARY_ENV = ("CUE_CODEX_BIN", "CUE_CLAUDE_BIN")
FORBIDDEN_EVIDENCE_KEYS = {
    "raw_transcript",
    "raw_transcripts",
    "transcript",
    "transcripts",
    "credentials",
    "credential",
    "token",
    "api_key",
    "authorization",
}


def require_existing_absolute_directory(name: str) -> Path:
    raw = os.environ.get(name, "").strip()
    path = Path(raw)
    if not raw or not path.is_absolute() or not path.is_dir():
        raise SystemExit(f"{name} must be an existing absolute isolated directory")
    return path.resolve()


def require_existing_absolute_file(name: str) -> Path:
    raw = os.environ.get(name, "").strip()
    path = Path(raw)
    if not raw or not path.is_absolute() or not path.is_file():
        raise SystemExit(f"{name} must be an existing absolute binary path")
    return path.resolve()


def reject_default_home(name: str, path: Path, suffix: str) -> None:
    default = (Path.home() / suffix).resolve()
    if path == default:
        raise SystemExit(
            f"{name} points to the default {suffix} home. Use a disposable isolated directory"
        )


def contains_forbidden_key(value: object) -> bool:
    if isinstance(value, dict):
        if any(str(key).lower() in FORBIDDEN_EVIDENCE_KEYS for key in value):
            return True
        return any(contains_forbidden_key(item) for item in value.values())
    if isinstance(value, list):
        return any(contains_forbidden_key(item) for item in value)
    return False


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--evidence", type=Path)
    args = parser.parse_args()
    if os.environ.get("CUEMESH_EXTERNAL_SESSION_REAL_E2E") != "1":
        print("SKIP external-session qualification requires CUEMESH_EXTERNAL_SESSION_REAL_E2E=1")
        return 0
    raw_path = args.evidence or Path(os.environ.get("CUEMESH_EXTERNAL_SESSION_EVIDENCE", ""))
    if not raw_path or not raw_path.is_absolute() or not raw_path.is_file():
        raise SystemExit(
            "provide an existing absolute --evidence path or "
            "CUEMESH_EXTERNAL_SESSION_EVIDENCE"
        )
    codex_home = require_existing_absolute_directory("CODEX_HOME")
    claude_home = require_existing_absolute_directory("CLAUDE_CONFIG_DIR")
    if codex_home == claude_home:
        raise SystemExit("CODEX_HOME and CLAUDE_CONFIG_DIR must be different directories")
    reject_default_home("CODEX_HOME", codex_home, ".codex")
    reject_default_home("CLAUDE_CONFIG_DIR", claude_home, ".claude")
    for env_name in REQUIRED_BINARY_ENV:
        require_existing_absolute_file(env_name)
    evidence = json.loads(raw_path.read_text(encoding="utf-8"))
    if evidence.get("evidence_level") != "real_client_verified":
        raise SystemExit("evidence_level must be real_client_verified")
    providers = evidence.get("providers")
    if not isinstance(providers, list) or {row.get("provider") for row in providers} != {"codex", "claude"}:
        raise SystemExit("evidence must contain both Codex and Claude rows")
    for row in providers:
        for field in ("native_session_id", "native_turn_ids", "directions", "attachment_digests"):
            if field not in row:
                raise SystemExit(f"missing provider evidence field {field}")
        if row.get("duplicate_effects", 1) != 0 or row.get("ordered_after_reconnect") is not True:
            raise SystemExit("provider evidence contains duplicates or unordered reconnect history")
    if evidence.get("owner_signoffs") != ["#120", "#162", "#174", "#160", "#190"]:
        raise SystemExit("owner sign-offs are incomplete")
    if contains_forbidden_key(evidence):
        raise SystemExit(
            "raw transcripts, credentials, tokens, and authorization data must not be stored"
        )
    print(json.dumps({"status":"real_client_federation_evidence_validated",
                      "providers":["codex","claude"], "ordered_after_reconnect":True,
                      "duplicate_effects":0}, sort_keys=True))
    return 0

if __name__ == "__main__":
    raise SystemExit(main())
