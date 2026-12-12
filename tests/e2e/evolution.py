"""Exercise the evolution API against a disposable CueMesh home and a local CLI fixture."""

import argparse
import asyncio
import json
import os
import secrets
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "python"), str(ROOT / "scripts")]

from cuemesh import AsyncCueMeshClient, CueMeshClient, CueMeshError
from package_distribution import run_service


def worker(journal):
    """Only explicit session runs may start this process. Record one bit per call."""
    assert "CUEMESH_TOKEN" not in os.environ
    message = json.loads(sys.stdin.buffer.readline())
    assert message["type"] == "user"
    with journal.open("a", encoding="ascii") as stream:
        stream.write("1" if any("SEAM_FIXTURE" in arg for arg in sys.argv) else "0")
    print(json.dumps({"type": "result", "is_error": False, "result": "done"}), flush=True)


def exercise_skills(client, journal):
    selected = ["inspect seams on cloth", "review seams around eyes", "check seams before export"]
    rows = []
    for prompt in [*selected, "prepare the invoice"]:
        sid = client.create_session("artist")["id"]
        options = {"skill_ids": ["uv-check"] if prompt in selected else []}
        job = client.request(
            "POST", f"/api/v1/sessions/{sid}/runs", body={"content": prompt, "options": options}
        )
        assert client.wait_for_run(job["id"], timeout=20)["status"] == "completed"
        rows.append(
            {
                "q": prompt,
                "target": {"kind": "run", "recordId": job["id"], "clientId": "artist", "contextId": sid},
            }
        )
    assert journal.read_text() == "1110"
    data = {"training": rows[:2], "holdout": rows[2:]}
    preview = client.evaluate_evolution("artist", data, scope="skills")
    report = preview["report"]
    assert report["decision"] == "improved" and report["holdout"]["after"]["top1"] == 2, report
    assert "SEAM_FIXTURE" not in json.dumps(preview)
    assert client.suggest_skill("artist", "find seams")["skillId"] is None
    client.promote_evolution("artist", data, digest=preview["digest"], revision=0, scope="skills")
    assert client.suggest_skill("artist", "find seams")["skillId"] == "uv-check"
    assert client.suggest_skill("artist", "inspect seams on asset_04")["skillId"] == "uv-check"
    assert client.suggest_skill("artist", "list_seams_on_asset")["skillId"] is None
    assert client.suggest_skill("artist", "buy supplies")["skillId"] is None
    assert journal.read_text() == "1110"


async def exercise_memory(base, token):
    client = CueMeshClient(base, token=token)
    api = AsyncCueMeshClient(base, token=token)
    rows = []
    for i, q in enumerate(["请查漏光", "漏光问题", "上周的漏光"]):
        note = client.remember(
            "artist", f"Light leaking through door {i}", source="fixture", event_key=f"door-{i}"
        )
        target = {"clientId": "artist", "contextId": "memory", "kind": "memory", "recordId": str(note["id"])}
        rows.append({"q": q, "target": target})
    data = {"training": [dict(row, correction="light leaking") for row in rows[:2]], "holdout": rows[2:]}
    preview = await api.evaluate_evolution("artist", data, scope="memory")
    assert preview["report"]["decision"] == "improved"
    active = await api.promote_evolution("artist", data, scope="memory", revision=0, digest=preview["digest"])
    assert active["playbook"][0]["trigger"] == "漏光"
    query = {"clientId": "artist", "scope": "memory", "retrieval": "auto", "q": "漏光"}
    page = await api.request("GET", "/api/v1/contexts/search", query=query)
    assert page["count"] == 3 and page["retrieval"]["used"] == "playbook", page
    client.forget_memory("artist", note["id"])
    page = await api.request("GET", "/api/v1/contexts/search", query=query)
    assert len(page["items"]) == 2 and all(item["reference"] != target for item in page["items"])
    assert (await api.evolution("artist"))["revision"] == 0
    assert (await api.rollback_evolution("artist", scope="memory", revision=1, to=0))["revision"] == 2
    assert (await api.request("GET", "/api/v1/contexts/search", query=query))["count"] == 0
    try:
        await api.rollback_evolution("artist", revision=1, to=0, scope="memory")
    except CueMeshError as exc:
        assert exc.status == 412
    else:
        raise AssertionError("stale revision accepted")


def scenario(exe, root):
    env = {k: v for k, v in os.environ.items() if not k.upper().startswith(("CUEMESH_", "DCC_MCP_"))}
    env["CUEMESH_HOME"] = str(root / "home")
    token = secrets.token_hex(32)
    journal = root / "worker-calls"
    team = root / "manifests"
    team.mkdir()
    command = [sys.executable, str(Path(__file__).resolve()), "--worker", str(journal)]
    manifest = {
        "apiVersion": "cuemesh.dev/v1",
        "kind": "Team",
        "catalogs": {"skills": [{"id": "uv-check", "prompt_guidance": "SEAM_FIXTURE"}]},
        "agents": [
            {
                "id": "artist",
                "type": "claude",
                "skills": {"items": [{"ref": "uv-check"}]},
                "capabilities": {"sessions": "supported", "skills": "supported", "acp": "supported"},
                "entrypoints": {
                    "acp": {
                        "command": command,
                        "protocol": "claude-cli",
                        "cwd": str(root),
                        "automation_tools": False,
                    }
                },
            }
        ],
    }
    (team / "cuemesh.json").write_text(json.dumps(manifest), encoding="utf-8")
    with run_service(exe, root, env, team, token) as base:
        exercise_skills(CueMeshClient(base, token=token), journal)
        asyncio.run(exercise_memory(base, token))
    with run_service(exe, root, env, team, token) as base:
        advice = subprocess.check_output(
            [exe, "--url", base, "evolution", "suggest", "artist", "--prompt", "inspect seams"],
            env=env | {"CUEMESH_TOKEN": token},
        )
        assert json.loads(advice) == {"revision": 1, "skillId": "uv-check"}
        assert journal.read_text() == "1110"
    print("PASS reviewed skill suggestions, no redispatch, memory correction, forgetting and restart")


if __name__ == "__main__":
    if sys.argv[1:2] == ["--worker"]:
        worker(Path(sys.argv[2]))
    else:
        parser = argparse.ArgumentParser(description=__doc__)
        parser.add_argument("--binary", type=Path, required=True)
        args = parser.parse_args()
        with tempfile.TemporaryDirectory() as work:
            scenario(args.binary.resolve(strict=True), Path(work))
