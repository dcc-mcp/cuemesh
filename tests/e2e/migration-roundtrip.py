"""Exercise a pre-guard SQLite binary on restored copies only. No live homes or DSNs."""
import argparse
from contextlib import closing, contextmanager
import json
import os
from pathlib import Path
import secrets
import sqlite3
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "python"))
from cuemesh import CueMeshClient  # noqa: E402

FLAGS = getattr(subprocess, "CREATE_NO_WINDOW", 0)
DB = Path("data/cuemesh.db")
ENDPOINT = Path("run/cuemesh.endpoint.json")


def environment(home):
    keep = {"SYSTEMROOT", "WINDIR", "PATH", "TEMP", "TMP", "TMPDIR", "LANG", "LC_ALL"}
    env = {k: v for k, v in os.environ.items() if k.upper() in keep}
    env.update(CUEMESH_HOME=str(home), HOME=str(home), USERPROFILE=str(home),
               APPDATA=str(home / "roaming"), LOCALAPPDATA=str(home / "local"),
               CUEMESH_TOKEN=secrets.token_urlsafe(32))
    return env


@contextmanager
def serve(binary, home):
    env = environment(home)
    # Let --owner-pid trigger a clean shutdown before another binary opens the file.
    with subprocess.Popen([sys.executable, "-I", "-c", "import sys; sys.stdin.read()"],
                          env=env, stdin=subprocess.PIPE, creationflags=FLAGS) as owner:
        with subprocess.Popen([binary, "serve", "--bind", "127.0.0.1:0", "--owner-pid", str(owner.pid)],
                              env=env, cwd=home, creationflags=FLAGS) as proc:
            try:
                deadline = time.monotonic() + 20
                while time.monotonic() < deadline:
                    assert proc.poll() is None, "service exited during startup"
                    if (home / ENDPOINT).is_file():
                        record = json.loads((home / ENDPOINT).read_bytes())
                        assert record["pid"] == proc.pid and record["bind"].startswith("127.0.0.1:")
                        yield CueMeshClient("http://" + record["bind"], token=env["CUEMESH_TOKEN"])
                        return
                    time.sleep(.05)
                raise TimeoutError("service startup")
            finally:
                owner.stdin.close()
                try:
                    code = proc.wait(timeout=20)
                    if code:
                        raise RuntimeError(f"service exited with {code}")
                except subprocess.TimeoutExpired:
                    proc.kill()
                    raise


def restore(binary, snapshot, destination):
    subprocess.run([binary, "backup", "restore", "--from", snapshot, "--home", destination],
                   env=environment(destination), cwd=destination.parent, check=True,
                   timeout=20, creationflags=FLAGS)


def add_session(client, content):
    sid = client.create_session("local")["id"]
    client.post_message(sid, content)
    return {sid: content}


def snapshot(client, home):
    snapshot_id = client.create_backup()["id"]
    path = home / "backups" / f"{snapshot_id}.cuemesh.sqlite"
    return path, path.read_bytes()


def verify(client, sessions):
    rows = client.request("GET", "/api/v1/sessions")["sessions"]
    assert {row["id"] for row in rows} == sessions.keys()
    for sid, content in sessions.items():
        assert client.session(sid)["id"] == sid
        assert [m["content"] for m in client.messages(sid)["messages"]] == [content]


def verify_issue(client, issue, comments):
    restored = client.request("GET", f"/api/v1/issues/{issue['key']}")["issue"]
    assert restored["id"] == issue["id"]
    assert [comment["body"] for comment in restored["comments"]] == comments


def roundtrip(root, legacy, current, with_issues):
    home = root / "active"
    (home / "manifests").mkdir(parents=True)
    (home / "manifests/cuemesh.json").write_text(json.dumps({
        "apiVersion": "cuemesh.dev/v1", "kind": "Team", "metadata": {"name": "fixture"},
        "agents": [{"id": "local", "type": "generic", "capabilities": {"sessions": "supported"}}],
    }), encoding="utf-8")
    with serve(legacy, home) as client:
        original = add_session(client, "before upgrade")
        if with_issues:
            issue = client.request("POST", "/api/v1/issues", body={"title": "Legacy issue"})["issue"]
            comments = f"/api/v1/issues/{issue['key']}/comments"
            client.request("POST", comments, body={"body": "original"})
        before = snapshot(client, home)
    with serve(current, home) as client:
        verify(client, original)
        if with_issues:
            verify_issue(client, issue, ["original"])
            client.request("POST", comments, body={"body": "after upgrade"})
        upgraded = {**original, **add_session(client, "after upgrade")}
        after = snapshot(client, home)
    active = (home / DB).read_bytes()

    # Restoring the earlier snapshot recovers only the original conversation.
    recovered = root / "pre-upgrade"
    restore(current, before[0], recovered)
    with serve(legacy, recovered) as client:
        verify(client, original)
        if with_issues:
            verify_issue(client, issue, ["original"])

    # Unguarded binaries may write to a newer database. Test only on a copy.
    probe = root / "rollback-probe"
    restore(current, after[0], probe)
    with serve(legacy, probe) as client:
        verify(client, upgraded)
        extra = add_session(client, "legacy write on copy")
    with serve(current, probe) as client:
        verify(client, {**upgraded, **extra})
        if with_issues:
            # Reopening must not replace newer comments with the legacy document.
            verify_issue(client, issue, ["original", "after upgrade"])

    with closing(sqlite3.connect(probe / DB)) as db:
        db.execute("PRAGMA user_version=2147483647")
    future = (probe / DB).read_bytes()
    result = subprocess.run([current, "serve", "--bind", "127.0.0.1:0"], cwd=probe,
                            env=environment(probe), capture_output=True, timeout=15, creationflags=FLAGS)
    assert result.returncode and b"newer CueMesh" in result.stderr
    assert not (probe / ENDPOINT).exists() and (probe / DB).read_bytes() == future
    assert (home / DB).read_bytes() == active
    for path, saved in (before, after):
        assert path.read_bytes() == saved


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--legacy", required=True, type=Path, help="pre-guard CLI, e.g. v0.8.0")
    parser.add_argument("--current", required=True, type=Path)
    parser.add_argument("--with-issues", action="store_true", help="exercise a legacy CLI with Issues (v0.12.0)")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as temp:
        roundtrip(Path(temp), args.legacy.resolve(strict=True), args.current.resolve(strict=True),
                  args.with_issues)
    print("SQLite upgrade, isolated rollback and future-schema rejection passed")
