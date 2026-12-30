"""Package and smoke-test the shipped CueMesh executable, not the build tree."""
import argparse
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import platform
import secrets
import shutil
import struct
import subprocess
import sys
import tarfile
import tempfile
import time
import tomllib
import zipfile

from verify_distribution_web import browser_sign_in, expect_status, request, verify_web


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def write_checksum(archive):
    sidecar = archive.with_name(archive.name + ".sha256")
    sidecar.write_text(f"{digest(archive)}  {archive.name}\n", encoding="ascii", newline="\n")


def cleanup_workspace(workspace):
    # A terminated Windows process or a scanner may briefly keep the freshly
    # extracted executable mapped. Retry only cleanup, never the smoke test.
    for pause in (0.05, 0.1, 0.2, 0.4, 0.8, 1.6, 2.0):
        try:
            workspace.cleanup()
            return
        except PermissionError as error:
            if getattr(error, "winerror", None) not in (32, 33):
                raise
            time.sleep(pause)
    workspace.cleanup()


@contextmanager
def distribution_workspace():
    workspace = tempfile.TemporaryDirectory(prefix="cuemesh-distribution-")
    try:
        yield Path(workspace.name)
    finally:
        cleanup_workspace(workspace)


def verify_build_paths(binary):
    contents = binary.read_bytes().lower()
    for root in (Path.home(), Path.cwd()):
        for spelling in (str(root), root.as_posix()):
            for encoding in ("utf-8", "utf-16-le"):
                if spelling.lower().encode(encoding) in contents:
                    raise SystemExit("The executable contains a build-machine path; use the distribution build recipe")


def verify_windows_crt(binary):
    data = binary.read_bytes()
    pe = struct.unpack_from("<I", data, 0x3c)[0]
    optional = pe + 24
    if data[:2] != b"MZ" or data[pe:pe + 4] != b"PE\0\0" or struct.unpack_from("<H", data, optional)[0] != 0x20b:
        raise SystemExit("The Windows distribution requires a PE32+ executable")
    count = struct.unpack_from("<H", data, pe + 6)[0]
    size = struct.unpack_from("<H", data, pe + 20)[0]
    sections = [struct.unpack_from("<IIII", data, optional + size + 40 * index + 8)
                for index in range(count)]

    def offset(rva):
        for virtual_size, address, raw_size, raw in sections:
            if address <= rva < address + max(virtual_size, raw_size):
                return raw + rva - address
        raise SystemExit("The Windows executable has an invalid import table")

    cursor = offset(struct.unpack_from("<I", data, optional + 112 + 8)[0])
    imports = []
    while any(data[cursor:cursor + 20]):
        name = offset(struct.unpack_from("<I", data, cursor + 12)[0])
        imports.append(data[name:data.index(0, name)].decode("ascii").lower())
        cursor += 20
    if any(name.startswith(("vcruntime", "msvcp", "concrt")) for name in imports):
        raise SystemExit("The Windows executable requires a separate Visual C++ runtime; use the distribution build recipe")


@contextmanager
def run_service(exe, unpacked, env, directory, token=None, extra_args=()):
    endpoint = Path(env["CUEMESH_HOME"]) / "run" / "cuemesh.endpoint.json"
    endpoint.unlink(missing_ok=True)
    config = env | ({"CUEMESH_TOKEN": token} if token else {})
    with subprocess.Popen(
        [exe, "serve", "--mode", "local", "--dir", directory, "--bind", "127.0.0.1:0", *extra_args],
        cwd=unpacked, env=config, stdin=subprocess.DEVNULL,
    ) as service:
        try:
            deadline = time.monotonic() + 30
            while not endpoint.is_file() and service.poll() is None and time.monotonic() < deadline:
                time.sleep(0.1)
            if not endpoint.is_file():
                raise SystemExit("The extracted package did not start a fresh listener")
            yield "http://" + json.loads(endpoint.read_text(encoding="utf-8"))["bind"]
        finally:
            if service.poll() is None:
                service.terminate()
            service.wait(timeout=10)


def check_conversation(exe, unpacked, env, cli):
    fixture = unpacked / "fixture"
    fixture.mkdir()
    shutil.copy2("tests/fixtures/distribution_acp.py", fixture / "worker.py")
    # JSON is a supported manifest format and preserves paths with spaces and backslashes.
    (fixture / "cuemesh.json").write_text(json.dumps({
        "apiVersion": "cuemesh.dev/v1", "kind": "Team", "metadata": {"name": "release-smoke"},
        "agents": [{
            "id": "smoke", "type": "generic",
            "entrypoints": {"acp": {
                "command": [sys.executable, str(fixture / "worker.py")],
                "cwd": str(fixture),
            }},
        }],
    }), encoding="utf-8")
    token = secrets.token_urlsafe(24)
    with run_service(exe, unpacked, env, fixture, token) as base:
        headers = browser_sign_in(base, token)
        headers["Content-Type"] = "application/json"
        with request(base, "/api/v1/sessions", method="POST", headers=headers,
                     data=b'{"agent_id":"smoke"}') as response:
            session = json.load(response)["id"]
        with request(base, f"/api/v1/sessions/{session}/runs", method="POST", headers=headers,
                     data=b'{"content":"CueMesh distribution smoke"}') as response:
            run = json.load(response)["id"]
        with request(base, f"/api/v1/runs/{run}/events", headers=headers) as response:
            assert response.headers.get_content_type() == "text/event-stream"
            for line in response:
                if line.strip() == b"event: prompt.completed":
                    break
                assert line.strip() not in (b"event: prompt.failed", b"event: prompt.cancelled"), line
            else:
                raise AssertionError("Run stream ended without completion")
        with request(base, "/api/v1/web-auth", method="DELETE", headers=headers) as response:
            assert "Max-Age=0" in response.headers["Set-Cookie"]
    with run_service(exe, unpacked, env, fixture) as base:
        recovered = json.loads(cli("--url", base, "runs", "get", run))
        assert recovered["status"] == "completed", recovered
        assert recovered["session_id"] == session, recovered
        messages = json.loads(cli("--url", base, "sessions", "messages", session))["messages"]
        assert [(message["role"], message["content"]) for message in messages] == [
            ("user", "CueMesh distribution smoke"), ("assistant", "distribution-fixture-reply"),
        ], messages


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("target", choices=("windows-x86_64", "linux-x86_64", "macos-aarch64"))
    parser.add_argument("--binary", type=Path)
    args = parser.parse_args()
    system = {"win32": "windows", "linux": "linux", "darwin": "macos"}[sys.platform]
    machine = {"amd64": "x86_64", "x86_64": "x86_64", "arm64": "aarch64", "aarch64": "aarch64"}[platform.machine().lower()]
    if args.target != f"{system}-{machine}":
        raise SystemExit("Package smoke must run on the native target")
    version = Path("version.txt").read_text(encoding="ascii").strip()
    expected = json.loads(Path(".release-please-manifest.json").read_text(encoding="utf-8"))["."]
    if version != expected:
        raise SystemExit("version.txt and Release Please manifest disagree")
    manifest = Path("Cargo.toml").read_text(encoding="utf-8")
    lock = Path("Cargo.lock").read_text(encoding="utf-8")
    workspace = tomllib.loads(manifest)["workspace"]
    members = {tomllib.loads((Path(member) / "Cargo.toml").read_text(encoding="utf-8"))["package"]["name"]
               for member in workspace["members"]}
    versions = {package["name"]: package["version"] for package in tomllib.loads(lock)["package"]
                if package["name"] in members and "source" not in package}
    marker = "# x-release-please-version"
    if (workspace["package"]["version"] != version or versions != dict.fromkeys(members, version)
            or manifest.count(marker) != 1 or lock.count(marker) != len(members)):
        raise SystemExit("Cargo workspace versions or Release Please markers disagree")
    binary_name = "cuemesh.exe" if system == "windows" else "cuemesh"
    source = args.binary or Path("target/distribution/release") / binary_name
    verify_build_paths(source)
    if system == "windows":
        verify_windows_crt(source)
    output = Path("dist")
    output.mkdir(exist_ok=True)
    stem = f"cuemesh-v{version}-{args.target}"
    windows = system == "windows"
    archive = output / f"{stem}{'.zip' if windows else '.tar.gz'}"
    with distribution_workspace() as root:
        staged = root / "package"
        staged.mkdir()
        shutil.copy2(source, staged / binary_name)
        shutil.copy2("LICENSE", staged / "LICENSE")
        shutil.copy2("START-HERE.md", staged / "START-HERE.md")
        shutil.copytree("examples/cuemesh", staged / "examples")
        for kind in ("integrations", "channels"):
            shutil.copytree(Path("examples") / kind, staged / "examples" / kind)
        for skill in ("cuemesh-quickstart", "cuemesh-teams", "cuemesh-extensions"):
            shutil.copytree(Path("skills") / skill, staged / "skills" / skill)
        wheels = list(Path("python/dist").glob("cuemesh_client-*.whl"))
        if len(wheels) != 1:
            raise SystemExit("Build one CueMesh client wheel (vx just build-python-wheel)")
        (staged / "python").mkdir()
        shutil.copy2(wheels[0], staged / "python")
        (staged / "release.json").write_text(json.dumps({
            "binary": binary_name, "sha256": digest(staged / binary_name),
        }) + "\n", encoding="utf-8")
        unpacked = root / "download"
        if windows:
            with zipfile.ZipFile(archive, "w", compression=zipfile.ZIP_DEFLATED) as z:
                for entry in sorted(staged.rglob("*")):
                    if entry.is_file():
                        z.write(entry, entry.relative_to(staged))
            with zipfile.ZipFile(archive) as z:
                z.extractall(unpacked)
        else:
            with tarfile.open(archive, "w:gz") as tar:
                for entry in sorted(staged.iterdir()):
                    tar.add(entry, arcname=entry.name)
            with tarfile.open(archive) as tar:
                tar.extractall(unpacked, filter="data")
        exe = unpacked / binary_name
        env = {k: v for k, v in os.environ.items() if not k.startswith("CUEMESH_")}
        env["CUEMESH_HOME"] = str(root / "home")

        def cli(*argv):
            return subprocess.check_output([exe, *argv], cwd=unpacked, env=env,
                                           encoding="utf-8", timeout=30).strip()

        if cli("--version") != f"cuemesh {version}":
            raise SystemExit("The shipped binary does not match the release version")
        cli("check", "--dir", "examples")
        if json.loads(cli("update", "check", "--manifest", "release.json"))["verified"] is not True:
            raise SystemExit("The shipped binary failed its release manifest check")
        runtimes = sorted(p.parent.name for p in (unpacked / "examples/integrations").glob("*/cuemesh.yaml"))
        if not runtimes:
            raise SystemExit("No integration presets found under examples/integrations")
        for runtime in runtimes:
            cli("check", "--dir", f"examples/integrations/{runtime}")
        overlay_test = unpacked / "overlay-fixture"
        shutil.copytree(unpacked / "examples/integrations/claude-code", overlay_test)
        channels = ("wecom", "wechat", "feishu")
        for channel in channels:
            filename = f"{channel}.cuemesh.yaml"
            shutil.copy2(unpacked / "examples/channels" / filename, overlay_test)
        with (overlay_test / "cuemesh.yaml").open("a", encoding="utf-8") as index:
            index.write("\nincludes:\n" + "".join(f"  - {channel}.cuemesh.yaml\n" for channel in channels))
        cli("check", "--dir", str(overlay_test))
        with run_service(exe, unpacked, env, overlay_test) as base:
            with request(base, "/api/v1/channels") as response:
                configured = {item["id"]: item for item in json.load(response)["channels"]}
            assert set(configured) == set(channels)
            assert all(item["route"]["default_agent"] == "claude-code" for item in configured.values())
            assert configured["wecom"]["status"]["transport"] == "websocket"
            assert configured["wechat"]["status"]["configured"]
            assert configured["feishu"]["type"] == "feishu"
        with zipfile.ZipFile(unpacked / "python" / wheels[0].name) as wheel:
            assert {"cuemesh/wechat.py", "cuemesh/_ilink.py"} <= set(wheel.namelist())
        with run_service(exe, unpacked, env, "examples") as base:
            assert json.loads(cli("agents", "list"))["agents"]
            expect_status(base, "/", 404)
            expect_status(base, "/console", 404)
        with run_service(
            exe, unpacked, env, "examples", extra_args=("--web-enabled", "true")
        ) as base:
            verify_web(base, Path("web/chat/dist"))
        check_conversation(exe, unpacked, env, cli)
    write_checksum(archive)
    print(archive)


if __name__ == "__main__":
    main()
