"""Exercise two real CLI builds, one private home and a gated local model."""
import concurrent.futures
import http.client
import http.server
import json
import os
from pathlib import Path
import secrets
import shutil
import socket
import sqlite3
import subprocess
import tempfile
import threading
import time
import tomllib

ROOT = Path(__file__).resolve().parents[2]
FLAGS = getattr(subprocess, "CREATE_NO_WINDOW", 0)
BIND = "127.0.0.1:0"


def builds(work):
    # Give the old service a real prerelease version in both the CLI and HTTP
    # server. Never change the checkout or add a runtime version override.
    old = work / "old"
    shutil.copytree(ROOT / "crates", old / "crates")
    (old / "web").mkdir()
    shutil.copyfile(ROOT / "web/index.html", old / "web/index.html")
    version = tomllib.loads((ROOT / "Cargo.toml").read_text())["workspace"]["package"]["version"]
    prerelease = version + "-rc.1"
    manifest = (ROOT / "Cargo.toml").read_text()
    marker = f'version = "{version}" # x-release-please-version'
    assert marker in manifest
    (old / "Cargo.toml").write_text(manifest.replace(marker, marker.replace(version, prerelease)))
    # Cargo.lock repeats the workspace package versions with the same release
    # marker; rewrite those entries so --locked accepts the prerelease manifest.
    lockfile = (ROOT / "Cargo.lock").read_text()
    members = tomllib.loads(manifest)["workspace"]["members"]
    lock_marker = f'version = "{version}" # x-release-please-version'
    assert lockfile.count(lock_marker) == len(members)
    (old / "Cargo.lock").write_text(
        lockfile.replace(lock_marker, lock_marker.replace(version, prerelease)))
    target = Path(os.getenv("CARGO_TARGET_DIR", ROOT / "target")).resolve()
    exe = "cuemesh.exe" if os.name == "nt" else "cuemesh"
    # Cargo's unqualified debug executable is shared by packages of the
    # same name. Separate the two outputs even on a warm CI cache.
    for source, label, output in [(old, prerelease, target / "daemon-older"), (ROOT, version, target)]:
        subprocess.run(["vx", "cargo", "build", "--locked", "--bin", "cuemesh",
                        "--manifest-path", str(source / "Cargo.toml"), "--target-dir", str(output)],
                       cwd=ROOT, check=True, creationflags=FLAGS)
        dest = work / (label + Path(exe).suffix)
        shutil.copy2(output / "debug" / exe, dest)
        actual = subprocess.check_output([dest, "--version"], text=True, creationflags=FLAGS)
        assert actual.strip() == f"cuemesh {label}", actual
        yield dest, label


class Model(http.server.BaseHTTPRequestHandler):
    entered = threading.Event()
    release_reply = threading.Event()
    calls = 0

    def do_POST(self):
        self.rfile.read(int(self.headers["Content-Length"]))
        Model.calls += 1
        Model.entered.set()
        assert Model.release_reply.wait(30)
        response = json.dumps({"model": "fixture", "choices": [
            {"message": {"role": "assistant", "content": "completed before handoff"}}]}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(response)))
        self.end_headers()
        self.wfile.write(response)

    def log_message(self, *args):
        pass


def exercise(work, old, new, port):
    previous, older = old
    candidate, newer = new
    home = work / "home"
    manifests = home / "manifests"
    manifests.mkdir(parents=True)
    (manifests / "cuemesh.json").write_text(json.dumps({
        "apiVersion": "cuemesh.dev/v1", "kind": "Team", "metadata": {"name": "test"},
        "agents": [{"id": "probe", "type": "model-api", "model": "fixture", "provider": "fixture",
                    "entrypoints": {"model": {"base_url": f"http://127.0.0.1:{port}/v1",
                                              "protocol": "chat", "stream": False,
                                              "allow_private_base_url": True}},
                    "capabilities": {"sessions": "supported"}}]}))
    token = secrets.token_hex(32)
    env = {k: v for k, v in os.environ.items() if not k.startswith(("CUEMESH_", "DCC_MCP_"))}
    env.update(CUEMESH_HOME=str(home), CUEMESH_PERSONAL_DIR=str(home / "personal"),
               CUEMESH_ACCOUNTS_DIR=str(home / "accounts"), CUEMESH_TOKEN=token,
               TOKIO_WORKER_THREADS="2")

    def daemon(binary, *args, auth=token, expected=0):
        result = subprocess.run([binary, "daemon", *args], cwd=work,
                                env=dict(env, CUEMESH_TOKEN=auth), creationflags=FLAGS,
                                capture_output=True, timeout=70)
        assert result.returncode == expected, (args, result.returncode, result.stderr)
        return result.stdout

    def start(binary, bind=BIND, **kw):
        return daemon(binary, "start", "--bind", bind, **kw)

    def api(path, data=None):
        ep = json.loads((home / "run/cuemesh.endpoint.json").read_text())
        assert ep["bind"].startswith("127.0.0.1:")
        conn = http.client.HTTPConnection(ep["bind"], timeout=5)
        try:
            conn.request("GET" if data is None else "POST", "/api/v1/" + path,
                         None if data is None else json.dumps(data),
                         {"Authorization": "Bearer " + token, "Content-Type": "application/json"})
            res = conn.getresponse()
            assert 200 <= res.status < 300, res.status
            return json.load(res)
        finally:
            conn.close()

    def live(version):
        state = json.loads(daemon(candidate, "status"))
        ep = state["endpoint"]
        actual = api("daemon/status")
        assert state["running"] and state["worker_pid"] == actual["pid"] == ep["pid"]
        assert state["pid"] == actual["supervisor_pid"] == ep["supervisor_pid"]
        assert actual["version"] == version == ep["version"]
        assert ep["instance_id"] == actual["instance_id"] and ep["token_required"]
        return ep

    try:
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            list(pool.map(start, [previous, previous]))
            first = live(older)
            assert first == live(older)
            print("Concurrent same-version starts share a healthy peer", flush=True)
            for auth in ["", secrets.token_hex(32)]:
                start(candidate, auth=auth, expected=75)
                assert live(older) == first
            with socket.socket() as occupied:
                occupied.bind(("127.0.0.1", 0))
                occupied.listen()
                start(candidate, f"127.0.0.1:{occupied.getsockname()[1]}", expected=1)
                recovered = live(older)
                assert recovered["instance_id"] != first["instance_id"]
                assert json.loads(daemon(candidate, "status"))["bind"] == BIND
            print("Authentication preserved and failed bind restored original launch", flush=True)
            session = api("sessions", {"agent_id": "probe"})["id"]
            run = api(f"sessions/{session}/runs", {"content": "hold until released"})["id"]
            assert Model.entered.wait(15)
            promote = pool.submit(start, candidate)
            try:
                deadline = time.monotonic() + 10
                while api("daemon/status")["status"] != "draining":
                    assert time.monotonic() < deadline and not promote.done()
                    time.sleep(0.05)
                assert api("runs/" + run)["status"] == "running"
            finally:
                Model.release_reply.set()
            promote.result()
            final = live(newer)
            assert final["supervisor_pid"] != recovered["supervisor_pid"]
            assert final["instance_id"] != recovered["instance_id"]
            assert api("runs/" + run)["status"] == "completed"
            start(previous, expected=75)
            time.sleep(2)  # beyond the default first supervisor backoff
            assert live(newer) == final and Model.calls == 1
            print("Active run drained once, older candidate yielded, new peer retained ownership")

            daemon(candidate, "stop")
            start(previous)
            live(older)
            # Simulate a restored database that neither binary can open safely.
            db = home / "data" / "cuemesh.db"
            assert db.is_file()
            with sqlite3.connect(db) as connection:
                connection.execute("PRAGMA user_version = 2147483647")
            connection.close()
            start(candidate, expected=1)
            state = json.loads(daemon(candidate, "status"))
            assert not state["running"] and state["endpoint"] is None
            with sqlite3.connect(db) as connection:
                assert connection.execute("PRAGMA user_version").fetchone() == (2147483647,)
            connection.close()
            print("Future schema blocked both writers without downgrade")
    finally:
        Model.release_reply.set()
        daemon(candidate, "stop")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        old, new = builds(work)
        with http.server.HTTPServer(("127.0.0.1", 0), Model) as server:
            threading.Thread(target=server.serve_forever, daemon=True).start()
            try:
                exercise(work, old, new, server.server_port)
            finally:
                server.shutdown()
