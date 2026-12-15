"""End-to-end verification of CueMesh Super Agent Harness, SEP-2640 Skills over MCP,
and the complete Gear continuous evolution suite against a real `cuemesh` binary."""

from __future__ import annotations

import argparse
import json
import os
import secrets
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]


def worker_main(journal: Path) -> None:
    """Mock Claude CLI stream-json worker verifying env guards and Hyra retry behavior."""
    prompt = ""
    for raw in sys.stdin:
        raw = raw.strip()
        if not raw:
            continue
        try:
            msg = json.loads(raw)
        except json.JSONDecodeError:
            continue
        if msg.get("type") == "user":
            blocks = msg.get("message", {}).get("content", [])
            parts = []
            for b in blocks:
                if isinstance(b, dict) and b.get("type") == "text":
                    parts.append(b.get("text", ""))
                elif isinstance(b, str):
                    parts.append(b)
            prompt = "\n".join(parts)
            break

    call_depth = os.environ.get("CUEMESH_CALL_DEPTH", "")
    call_chain = os.environ.get("CUEMESH_CALL_CHAIN", "")
    token_leaked = bool(os.environ.get("CUEMESH_TOKEN"))
    role = os.environ.get("CUEMESH_MOCK_ROLE", "worker")

    count = 0
    if journal.exists():
        count = len(journal.read_text(encoding="utf-8").splitlines())
    with journal.open("a", encoding="utf-8") as fh:
        fh.write(
            json.dumps(
                {
                    "role": role,
                    "call_depth": call_depth,
                    "call_chain": call_chain,
                    "token_leaked": token_leaked,
                    "prompt_head": prompt[:120],
                }
            )
            + "\n"
        )

    if "HYRA_UNCONFIRMED" in prompt:
        sys.exit(1)  # No terminal result. Repeating this prompt would be unsafe.
    if "HYRA_FAIL_ONCE" in prompt and "[Hyra retry" not in prompt:
        reply = {
            "type": "result",
            "subtype": "error",
            "is_error": True,
            "result": "Simulated first-attempt scale mismatch error",
        }
        print(json.dumps(reply), flush=True)
        sys.exit(1)

    result_text = (
        f"OK role={role} depth={call_depth} chain={call_chain} "
        f"token_leaked={token_leaked} call_idx={count + 1}"
    )
    print(
        json.dumps(
            {
                "type": "assistant",
                "message": {"content": [{"type": "text", "text": result_text}]},
            }
        ),
        flush=True,
    )
    print(
        json.dumps(
            {
                "type": "result",
                "subtype": "success",
                "is_error": False,
                "result": result_text,
            }
        ),
        flush=True,
    )


def http_json(base: str, method: str, path: str, token: str, body=None, headers=None):
    url = f"{base}{path}"
    req_headers = {"Authorization": f"Bearer {token}", "Accept": "application/json"}
    if headers:
        req_headers.update(headers)
    data = None
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        req_headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=req_headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, json.loads(raw) if raw else None
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8")
        try:
            payload = json.loads(raw)
        except Exception:
            payload = {"raw": raw}
        return exc.code, payload


def run_cli(exe: Path, args: list[str], env: dict[str, str]) -> str:
    return subprocess.check_output(
        [str(exe), *args], env=env, text=True, stderr=subprocess.STDOUT
    ).strip()


def run_e2e(exe: Path) -> None:
    sys.path.insert(0, str(REPO_ROOT / "python"))
    from cuemesh import CueMeshClient, SuperAgentClient

    with tempfile.TemporaryDirectory(prefix="cuemesh-super-agent-gear-") as tmp:
        root = Path(tmp)
        home = root / "home"
        manifests = root / "manifests"
        skills_dir = root / "skills"
        manifests.mkdir(parents=True)
        sample_skill = skills_dir / "blender-fbx-audit"
        (sample_skill / "scripts").mkdir(parents=True)
        (sample_skill / "SKILL.md").write_text(
            "---\nname: blender-fbx-audit\ndescription: Audit Blender transforms before FBX export.\n---\n# Steps\n1. Apply scale.\n",
            encoding="utf-8",
        )
        (sample_skill / "scripts" / "check.py").write_text("print('fbx-ok')\n", encoding="utf-8")

        journal = root / "worker_journal.jsonl"
        worker_cmd = [sys.executable, str(Path(__file__).resolve()), "--worker", str(journal)]
        team = {
            "apiVersion": "cuemesh.dev/v1",
            "kind": "Team",
            "metadata": {"name": "unified-e2e-studio"},
            "agents": [
                {
                    "id": "generalist",
                    "type": "claude",
                    "role": "general-coder",
                    "tags": ["coding", "review"],
                    "capabilities": {"sessions": "supported", "acp": "supported", "skills": "supported"},
                    "entrypoints": {
                        "acp": {
                            "protocol": "claude-cli",
                            "command": worker_cmd,
                            "cwd": str(root),
                            "automation_tools": False,
                        }
                    },
                },
                {
                    "id": "blender-specialist",
                    "type": "claude",
                    "role": "blender-artist",
                    "tags": ["blender", "fbx", "export"],
                    "capabilities": {"sessions": "supported", "acp": "supported", "skills": "supported"},
                    "entrypoints": {
                        "acp": {
                            "protocol": "claude-cli",
                            "command": worker_cmd,
                            "cwd": str(root),
                            "automation_tools": False,
                        }
                    },
                },
            ],
        }
        (manifests / "team.cuemesh.json").write_text(json.dumps(team), encoding="utf-8")

        token = secrets.token_hex(24)
        base_env = {
            k: v
            for k, v in os.environ.items()
            if not k.upper().startswith(("CUEMESH_", "DCC_MCP_"))
        }
        base_env["CUEMESH_HOME"] = str(home)
        base_env["CUEMESH_TOKEN"] = token
        base_env["CUEMESH_MOCK_ROLE"] = "e2e-worker"

        patch_file = REPO_ROOT / "examples" / "profiles" / "superagent" / "cuemesh.patch.yaml"

        # 1. DSH config dump
        dumped = json.loads(
            run_cli(
                exe,
                ["config", "dump", "--profile", "superagent", "--dir", str(manifests), "--patch", str(patch_file)],
                base_env,
            )
        )
        assert dumped["profile"] == "superagent", dumped
        plugin_ids = [p["id"] for p in dumped["plugins"]]
        assert "evolution-engine" in plugin_ids and "studio-worker-preset" in plugin_ids, plugin_ids

        # 2. Start real daemon
        start_out = run_cli(
            exe,
            [
                "daemon", "start",
                "--bind", "127.0.0.1:0",
                "--dir", str(manifests),
                "--profile", "superagent",
                "--patch", str(patch_file),
                "--skills-dir", str(skills_dir),
            ],
            base_env,
        )
        base_url = None
        for line in start_out.splitlines():
            if "http://" in line:
                base_url = "http://" + line.split("http://", 1)[1].strip()
        assert base_url, f"Could not parse daemon URL from:\n{start_out}"

        try:
            client = CueMeshClient(base_url, token=token)
            sa = SuperAgentClient(client)

            # 3. Runtime features, Harness topology, and reversible plugin toggle
            rt = client.runtime()
            assert rt["profile"] == "superagent"
            assert rt["features"]["gear_evolution"] is True
            assert rt["features"]["skills_over_mcp"] is True
            assert sa.topology()["warnings"] == []
            client.toggle_harness_plugin("skills-provider", enabled=False)
            assert len(sa.topology()["warnings"]) > 0
            client.toggle_harness_plugin("skills-provider", enabled=True)
            assert sa.topology()["warnings"] == []

            # 4. Stdio MCP bridge + SEP-2640 3-tier skills + compact meta-tools
            mcp_proc = subprocess.Popen(
                [str(exe), "mcp", "--endpoint", f"{base_url}/mcp", "--caller", "codex"],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                env=base_env,
                text=True,
            )

            def mcp_call(msg_id: int, method: str, params=None):
                req = {"jsonrpc": "2.0", "id": msg_id, "method": method}
                if params is not None:
                    req["params"] = params
                assert mcp_proc.stdin and mcp_proc.stdout
                mcp_proc.stdin.write(json.dumps(req) + "\n")
                mcp_proc.stdin.flush()
                return json.loads(mcp_proc.stdout.readline())

            init_r = mcp_call(1, "initialize", {"protocolVersion": "2025-03-26"})
            assert init_r["result"]["capabilities"]["extensions"]["io.modelcontextprotocol/skills"]["directoryRead"] is True
            tools_r = mcp_call(2, "tools/list")
            tool_names = [t["name"] for t in tools_r["result"]["tools"]]
            for expected in (
                "mesh_list_nodes",
                "cuemesh_discover",
                "cuemesh_delegate",
                "cuemesh_evolution",
                "cuemesh_feed",
                "cuemesh_dcc",
                "cuemesh_surface",
            ):
                assert expected in tool_names, tool_names
            assert "publish_artifact" not in tool_names, tool_names
            skills_r = mcp_call(3, "skills/list")
            skill_uris = [s["uri"] for s in skills_r["result"]["skills"]]
            assert "skill://blender-fbx-audit/SKILL.md" in skill_uris
            assert "skill://cuemesh-evolution/SKILL.md" in skill_uris
            tier2 = mcp_call(4, "resources/read", {"uri": "skill://blender-fbx-audit/SKILL.md"})
            assert "Apply scale." in tier2["result"]["contents"][0]["text"]
            tier3 = mcp_call(5, "resources/directory/read", {"uri": "skill://blender-fbx-audit/scripts"})
            assert tier3["result"]["entries"][0]["name"] == "check.py"

            # 5. Hyra fail -> retry -> succeed + automatic Gear Curriculum ingestion
            hyra_receipt = sa.delegate(
                "HYRA_FAIL_ONCE export hero blender mesh",
                mode="hyra",
                agent_id="blender-specialist",
                intent_tag="blender-fbx-export",
                budget={"max_iterations": 3, "timeout_secs": 30},
                wait=True,
                caller="codex",
            )
            assert hyra_receipt["status"] == "completed", hyra_receipt
            assert hyra_receipt["iterations"] == 2, hyra_receipt
            assert hyra_receipt["evidence_recorded"] is True
            assert len(hyra_receipt["curriculum_case_ids"]) == 1, hyra_receipt

            # 6. Child env verification: lineage propagated, CUEMESH_TOKEN withheld
            entries = [json.loads(line) for line in journal.read_text(encoding="utf-8").splitlines()]
            assert len(entries) >= 2
            assert all(not e["token_leaked"] for e in entries), entries
            assert any(e["call_depth"] == "1" and "codex" in e["call_chain"] for e in entries), entries

            # 7. Complete Gear pipeline (Diagnose -> GEPA + DarwinX -> Promote -> Live MCP & A2A Routing -> OPRO -> RRSI -> Rollback)
            client.record_evolution_evidence(
                {
                    "runId": "e2e_fail_route",
                    "agentId": "generalist",
                    "mode": "fast",
                    "intentTag": "batch-fbx-pipeline",
                    "outcome": "failed",
                    "failureClass": "wrongRoute",
                    "durationMs": 400,
                    "iterations": 1,
                    "verified": True,
                },
                ingest_curriculum=True,
            )
            client.record_evolution_evidence(
                {
                    "runId": "e2e_win_route",
                    "agentId": "blender-specialist",
                    "mode": "fast",
                    "intentTag": "batch-fbx-pipeline",
                    "outcome": "succeeded",
                    "durationMs": 500,
                    "iterations": 1,
                    "verified": True,
                }
            )
            diag = sa.diagnose()
            assert len(diag["proposedEdits"]) >= 1, diag
            exp = {
                "training": [
                    {"q": "run batch-fbx-pipeline prop", "expectedAgent": "blender-specialist"},
                    {"q": "execute batch-fbx-pipeline scene", "expectedAgent": "blender-specialist"},
                ],
                "holdout": [
                    {"q": "check batch-fbx-pipeline output", "expectedAgent": "blender-specialist"},
                ],
                "fresh": [
                    {"q": "new batch-fbx-pipeline asset", "expectedAgent": "blender-specialist"},
                    {"q": "studio batch-fbx-pipeline render", "expectedAgent": "blender-specialist"},
                ],
                "edits": diag["proposedEdits"],
            }
            preview = client.evaluate_evolution_strategies(exp)
            assert preview["report"]["decision"] == "improved", preview
            assert preview["freshCheck"]["verdict"] == "confirmed", preview
            promoted = client.promote_evolution_strategies(exp, revision=0, digest=preview["digest"])
            assert promoted["revision"] == 1

            mcp_del = mcp_call(
                7,
                "tools/call",
                {
                    "name": "cuemesh_delegate",
                    "arguments": {
                        "goal": "please run batch-fbx-pipeline on character",
                        "mode": "auto",
                        "wait": True,
                    },
                },
            )
            assert mcp_del["result"]["isError"] is False, mcp_del
            del_payload = json.loads(mcp_del["result"]["content"][0]["text"])
            assert del_payload["primary_agent_id"] == "blender-specialist", del_payload
            assert del_payload["evolution_applied"]["strategy_revision"] == 1, del_payload
            assert del_payload["status"] == "completed", del_payload

            a2a_code, a2a_resp = http_json(
                base_url,
                "POST",
                "/a2a",
                token,
                body={
                    "jsonrpc": "2.0",
                    "id": 99,
                    "method": "message/send",
                    "params": {
                        "blocking": True,
                        "message": {
                            "role": "user",
                            "parts": [{"kind": "text", "text": "start batch-fbx-pipeline now"}],
                        },
                    },
                },
            )
            assert a2a_code == 200 and a2a_resp["result"]["status"]["state"] == "completed", a2a_resp

            opro = client.record_evolution_opro(
                {
                    "id": "fbx-v1",
                    "label": "Apply scale",
                    "guidance": "Apply transforms and check hidden collections before exporting FBX.",
                },
                {"total": 4, "before": {"top5": 2, "top1": 1}, "after": {"top5": 4, "top1": 4}, "regressions": 0},
            )
            assert opro["step"]["verdict"] == "accepted"
            rrsi = client.screen_evolution_rrsi(
                ["miss", "miss", "first", "first"],
                {"weak": ["miss", "miss", "first", "first"], "best": ["first", "first", "first", "first"]},
            )
            assert rrsi["winnerId"] == "best" and rrsi["exactMode"] is True
            dx = client.verify_evolution_darwinx(
                {
                    "base": [],
                    "candidate": [{"id": "zh-black", "trigger": "黑帧", "alternative": "black frame"}],
                    "priorQueries": ["查黑帧"],
                    "freshCases": [
                        {"q": "今天黑帧报错", "expectedAlternative": "black frame"},
                        {"q": "导出出现黑帧", "expectedAlternative": "black frame"},
                    ],
                    "holdout": {"total": 2, "before": {"top5": 0, "top1": 0}, "after": {"top5": 2, "top1": 2}, "regressions": 0},
                }
            )
            assert dx["verdict"] == "confirmed"
            rolled = client.rollback_evolution_strategies(revision=1, to=0)
            assert rolled["revision"] == 2 and rolled["playbook"] == []

            # 8. Anti-recursion 409 guard + Fanout parallel workers
            code409, _ = http_json(
                base_url,
                "POST",
                "/api/v1/super/runs",
                token,
                headers={"X-CueMesh-Call-Depth": "4", "X-CueMesh-Call-Chain": "codex,generalist"},
                body={"goal": "loop check", "agent_id": "generalist", "wait": False},
            )
            assert code409 == 409, code409

            fanout = sa.delegate(
                "Parallel studio verification",
                mode="fanout",
                workers=[
                    {"role": "code", "instruction": "Check export script", "agent_id": "generalist"},
                    {"role": "dcc", "instruction": "Check scene scale", "agent_id": "blender-specialist"},
                ],
                wait=True,
                caller="codex",
            )
            assert fanout["status"] == "completed" and len(fanout["runs"]) == 2, fanout

            # A detached Hyra run must retry without a status request driving it.
            before = len(journal.read_text(encoding="utf-8").splitlines())
            detached = sa.delegate(
                "HYRA_FAIL_ONCE detached", mode="hyra", agent_id="generalist",
                budget={"max_iterations": 2}, wait=False,
            )
            deadline = time.monotonic() + 30
            while len(journal.read_text(encoding="utf-8").splitlines()) < before + 2:
                assert time.monotonic() < deadline, "detached Hyra retry never started"
                time.sleep(0.1)
            while True:
                latest = sa.status(detached["id"])
                if latest["status"] == "completed":
                    break
                assert time.monotonic() < deadline, latest
                time.sleep(0.1)
            assert latest["iterations"] == 2 and latest["evidence_recorded"], latest

            unknown = sa.delegate(
                "HYRA_UNCONFIRMED", mode="hyra", agent_id="generalist",
                budget={"max_iterations": 2, "timeout_secs": 15}, wait=True,
            )
            assert unknown["status"] == "failed" and unknown["iterations"] == 1, unknown
            assert unknown["runs"][0]["needs_reconciliation"], unknown
            assert not unknown["evidence_recorded"] and not unknown["curriculum_case_ids"], unknown

            if mcp_proc.stdin:
                mcp_proc.stdin.close()
            mcp_proc.wait(timeout=10)
        finally:
            run_cli(exe, ["daemon", "stop"], base_env)

    print("PASS: DSH profiles, SEP-2640 MCP skills, SuperAgent Hyra/Fanout, Gear Evolution (GEPA/RRSI/OPRO/DarwinX/Curriculum) and anti-recursion")


if __name__ == "__main__":
    if sys.argv[1:2] == ["--worker"]:
        worker_main(Path(sys.argv[2]))
    else:
        parser = argparse.ArgumentParser(description=__doc__)
        parser.add_argument("--binary", type=Path, required=True)
        ns = parser.parse_args()
        run_e2e(ns.binary.resolve(strict=True))
