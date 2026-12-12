"""Export only the generated baseline for the opt-in Rust service test."""

from dataclasses import asdict
import json
from pathlib import Path
import sys


def main() -> None:
    if len(sys.argv) != 2:
        raise SystemExit("Usage: export_service_fixture.py OUTPUT.json")
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    from corpus import CASES, corpus

    rows = [asdict(row) for row in corpus()]
    cases = [asdict(item) for item in CASES]
    if (len(rows), len(cases)) != (1200, 48):
        raise RuntimeError("Unexpected fixture revision")
    with Path(sys.argv[1]).open("x", encoding="utf-8") as stream:
        json.dump({"rows": rows, "cases": cases}, stream, ensure_ascii=False)


if __name__ == "__main__":
    main()
