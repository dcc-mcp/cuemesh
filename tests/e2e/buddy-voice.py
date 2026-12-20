"""Exercise final speech transcripts against a real CueMesh and two loopback fixtures."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "python"))
from cuemesh import CueMeshClient, CueMeshError
from cuemesh.voice import DccVoiceSession

INSTANCE = "blender-test-instance"
QUESTION = "Count the meshes in this scene"
REVISION = "Count only selected meshes"


class Fixture(BaseHTTPRequestHandler):
    def log_message(self, *_args):
        pass

    def reply(self, data):
        payload = json.dumps(data).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def do_GET(self):
        assert self.path == "/v1/instances"
        self.reply({"instances": [{
            "instance_id": self.server.instance, "host_pid": self.server.pid, "host": "localhost",
            "display_id": "Test", "dcc_type": "blender", "instance_short": "abc123",
            "status": "available", "stale": False, "documents": ["fixture.blend"],
        }]})

    def do_POST(self):
        data = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if self.path == "/v1/load_skill":
            assert data["instance_id"] == INSTANCE and data["skill_name"] == "blender-scene"
            self.reply({"loaded": True})
        elif self.path == "/v1/call":
            slug = data["tool_slug"]
            assert slug in {"blender.abc123.dcc_diagnostics__get_instance_info",
                            "blender.abc123.blender_scene__list_objects"}
            self.server.calls.append(slug)
            self.reply({"_meta": {"dcc": {"instance_id": INSTANCE}}, "request_id": "fixture",
                        "output": {"success": True, "context": {"objects": [
                            {"type": "MESH", "selected": True}, {"type": "MESH", "selected": False},
                            {"type": "CAMERA", "selected": True},
                        ]}}})
        else:
            assert self.path == "/v1/chat/completions"
            prompt = data["messages"][-1]["content"]
            revised = REVISION in prompt
            assert revised or QUESTION in prompt
            if not revised:
                self.server.started.set()
                assert self.server.release.wait(15)
            # This deterministic model stand-in uses the actual Studio read path.
            scene = self.server.client.request(
                "GET", f"/api/v1/agents/voice/studio/instances/{INSTANCE}/scene",
            )
            count = sum(obj["type"] == "MESH" and (not revised or obj["selected"])
                        for obj in scene["objects"])
            if self.server.replace_after_read:
                self.server.pid = 5678
            self.reply({"model": "fixture", "choices": [{"message": {
                "role": "assistant", "content": f"Meshes: {count}",
            }}]})


def verify(client, fixture):
    session = client.create_session("voice")
    voice = DccVoiceSession(client, session["id"], "blender", 1234, INSTANCE)
    first = dict(utterance_id="speech-1", provider="fixture", locale="en-US")
    task = voice.start(QUESTION, **first)
    assert fixture.started.wait(10)
    assert voice.start(QUESTION, **first).run_id == task.run_id
    update = task.correct(REVISION, utterance_id="speech-2")
    assert update.outcome == "queued" and update.poll().text is None
    fixture.release.set()
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        answer = update.poll()
        if answer.text is not None:
            break
        time.sleep(0.1)
    assert answer.status == "completed" and answer.text == "Meshes: 1", answer
    assert task.run_id != answer.run_id and task.poll().text == "Meshes: 2"
    assert sum(name.endswith("__list_objects") for name in fixture.calls) == 2
    fixture.instance = "replacement"
    try:
        voice.start(QUESTION, **{**first, "utterance_id": "speech-3"})
    except CueMeshError as error:
        assert "target changed" in str(error)
    else:
        raise AssertionError("Replaced DCC accepted")
    print("PASS: one admission, two confirmed scene reads, corrected reply only, stale host refused")


def verify_queued_replacement(client, fixture):
    """Keep the registered ID but replace the process while a correction is waiting."""
    fixture.instance = INSTANCE
    fixture.started.clear()
    fixture.release.clear()
    fixture.calls.clear()
    fixture.replace_after_read = True
    session = client.create_session("voice")
    voice = DccVoiceSession(client, session["id"], "blender", 1234, INSTANCE)
    task = voice.start(QUESTION, utterance_id="waiting", provider="fixture", locale="en-US")
    assert fixture.started.wait(10)
    update = task.correct(REVISION, utterance_id="late")
    assert update.outcome == "queued"
    fixture.release.set()
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        answer = update.poll()
        if answer.status not in ("queued", "running", "retry_wait"):
            break
        time.sleep(0.1)
    assert task.poll().text == "Meshes: 2" and fixture.pid == 5678
    assert answer.status == "failed" and answer.text is None, answer
    assert fixture.calls == ["blender.abc123.dcc_diagnostics__get_instance_info",
                             "blender.abc123.blender_scene__list_objects"], fixture.calls
    print("PASS: queued correction rejected before contacting a replacement process")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", type=Path, required=True)
    args = parser.parse_args()
    if not __debug__:
        raise RuntimeError("This check requires assertions")
    with tempfile.TemporaryDirectory() as scratch, ThreadingHTTPServer(("127.0.0.1", 0), Fixture) as fixture:
        root = Path(scratch)
        base = f"http://127.0.0.1:{fixture.server_port}"
        fixture.instance = INSTANCE
        fixture.pid = 1234
        fixture.replace_after_read = False
        fixture.calls = []
        fixture.started = threading.Event()
        fixture.release = threading.Event()
        threading.Thread(target=fixture.serve_forever, daemon=True).start()
        manifests = root / "manifests"
        manifests.mkdir()
        (manifests / "team.cuemesh.yaml").write_text(f"""apiVersion: cuemesh.dev/v1
kind: Team
metadata: {{name: buddy-voice}}
agents:
  - id: voice
    type: model-api
    provider: fixture
    model: fixture
    entrypoints:
      acp:
        studio_dcc_agent: studio
      model:
        base_url: {base}/v1
        protocol: chat
        stream: false
        allow_private_base_url: true
    capabilities: {{sessions: supported}}
  - id: studio
    type: dcc-mcp
    entrypoints:
      mcp:
        endpoint: env:CUEMESH_DCC_MCP_URL
        dcc_type: blender
""", encoding="utf-8")
        token = secrets.token_hex(32)
        env = {key: scratch for key in ("CUEMESH_HOME", "HOME", "USERPROFILE", "LOCALAPPDATA",
                                        "APPDATA", "TMP", "TEMP", "TMPDIR")}
        env.update(CUEMESH_TOKEN=token, CUEMESH_DCC_MCP_URL=base, CUEMESH_AUTO_UPGRADE="off",
                   PATH="", TOKIO_WORKER_THREADS="2")
        if os.name == "nt":
            env["SystemRoot"] = os.environ["SystemRoot"]
            env["PATH"] = str(Path(env["SystemRoot"]) / "System32")
        proc = subprocess.Popen(
            [str(args.binary.resolve()), "serve", "--dir", "manifests", "--bind", "127.0.0.1:0",
             "--web-enabled", "false", "--owner-pid", str(os.getpid())],
            cwd=root, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
        try:
            for _ in range(200):
                if proc.poll() is not None:
                    raise RuntimeError("Fixture server exited before discovery")
                try:
                    fixture.client = CueMeshClient.discover(home=root, token=token, timeout=6)
                    break
                except CueMeshError:
                    time.sleep(0.05)
            else:
                raise TimeoutError("Missing fixture endpoint")
            verify(fixture.client, fixture)
            verify_queued_replacement(fixture.client, fixture)
        finally:
            fixture.release.set()
            if proc.poll() is None:
                proc.terminate()
            proc.wait(timeout=10)
            fixture.shutdown()


if __name__ == "__main__":
    main()
