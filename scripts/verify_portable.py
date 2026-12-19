"""Validate the actual extracted preview. Python drives the test, never the packaged service."""
import argparse
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import secrets
import subprocess
import tempfile
import threading
import time
from urllib.error import HTTPError
from urllib.request import Request, build_opener, ProxyHandler
import zipfile

from package_distribution import digest


class LocalPlugin(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        assert self.path == "/v1/invoke"
        assert self.headers["Authorization"] == "Bearer " + self.server.credential
        v = json.loads(self.rfile.read(int(self.headers["content-length"])))
        assert v["version"] == 1 and v["capability"] == "echo.read"
        assert v["input"] == {"text": "hello"}
        self.server.calls += 1
        body = b'{"version":1,"result":{"echo":"hello"}}'
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(body)


def test(folder, server):
    exe = folder / "cuemesh.exe"
    home = folder / "Clean home"
    home.mkdir()
    empty = folder / "Empty path"
    empty.mkdir()
    system = os.environ["SystemRoot"]
    env = dict(SystemRoot=system, WINDIR=system, PATH=str(empty))
    for k in ("TEMP","TMP","HOME","USERPROFILE","APPDATA","LOCALAPPDATA","CUEMESH_HOME"):
        env[k] = str(home)
    flags = getattr(subprocess, "CREATE_NO_WINDOW", 0)

    def cli(*args):
        result = subprocess.run([str(exe), *args], cwd=folder, env=env,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=30, creationflags=flags)
        if result.returncode:
            raise RuntimeError(f"CLI {args[0]} failed with exit {result.returncode}")
        return result.stdout.decode().strip()

    print(cli("--version"), "exit 0")
    assert json.loads(cli("update", "check", "--manifest", "release.json"))["verified"]
    cli("check", "--dir", "manifests")
    powershell = Path(system) / "System32/WindowsPowerShell/v1.0/powershell.exe"
    result = subprocess.run([str(powershell), "-NoProfile", "-NonInteractive", "-File",
        str(folder / "Start-CueMesh.ps1"), "-Check"], cwd=folder, env=env,
        capture_output=True, creationflags=flags, timeout=40)
    if result.returncode:
        raise RuntimeError(result.stderr.decode(errors="replace")[:1000])
    assert b"PASS isolated startup" in result.stdout
    print(result.stdout.decode().strip())
    key = "cmgw_" + secrets.token_hex(32)
    owner = secrets.token_hex(32)
    registry = json.loads((folder / "examples/directory.json").read_bytes())
    registry["apps"][0]["key_sha256"] = hashlib.sha256(key.encode()).hexdigest()
    config = home / "bindings.json"
    config.write_text(json.dumps(registry))
    env.update(CUEMESH_GATEWAY_FILE=str(config), CUEMESH_PACKAGE_TRUST=str(folder / "examples/trust.json"))

    def package(*args):
        return json.loads(cli("service-package", *args))

    def install(path):
        package("install", "example-echo", "1.0.0", "--file", str(path))
        package("enable", "example-echo", "1.0.0")
        assert package("doctor")["packages"][0]["enabled"]

    sample = folder / "examples/echo.json"
    install(sample)
    package("rollback", "example-echo")
    assert json.loads(config.read_bytes()) == registry
    print("PASS shipped offline descriptor, enable, doctor, rollback")
    descriptor = json.loads(sample.read_bytes())
    origin = f"http://127.0.0.1:{server.server_port}"
    descriptor["connection"]["origin"] = origin
    descriptor_file = home / "mock.json"
    descriptor_file.write_text(json.dumps(descriptor))
    trust = json.loads(Path(env["CUEMESH_PACKAGE_TRUST"]).read_bytes())
    trust["pins"][0].update(origin=origin, sha256=digest(descriptor_file))
    policy = home / "mock-trust.json"
    policy.write_text(json.dumps(trust))
    env["CUEMESH_PACKAGE_TRUST"] = str(policy)
    install(descriptor_file)
    registry = json.loads(config.read_bytes())
    registry["apps"][0]["bindings"].append(dict(alias="echo",connection="example-echo",capabilities=["echo.read"]))
    config.write_text(json.dumps(registry))
    endpoint = home / "run/cuemesh.endpoint.json"
    proc = subprocess.Popen([str(exe), "serve", "--dir", "manifests", "--bind",
        "127.0.0.1:0", "--web-enabled", "false"], cwd=folder, creationflags=flags,
        env=dict(env, CUEMESH_TOKEN=owner, SAMPLE_PLUGIN_KEY=server.credential),
        stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        for _ in range(300):
            if endpoint.exists() and json.loads(endpoint.read_bytes())["pid"] == proc.pid:
                break
            if proc.poll() is not None:
                raise RuntimeError("Service exited")
            time.sleep(.1)
        base = "http://" + json.loads(endpoint.read_bytes())["bind"]
        assert base.startswith("http://127.0.0.1:")
        opener = build_opener(ProxyHandler({}))

        def call(path, token, data=None, code=200):
            req = Request(base + path, None if data is None else json.dumps(data).encode(),
                          {"Authorization": "Bearer " + token, "Content-Type": "application/json"})
            try:
                with opener.open(req, timeout=10) as response:
                    assert response.status == code
                    return json.load(response)
            except HTTPError as exc:
                if exc.code != code:
                    raise

        assert call("/api/v1/runtime", owner)["product"] == "CueMesh"
        assert call("/api/v1/runtime", key, code=401) is None
        catalog = call("/v1/services", key)
        assert catalog["gateway_version"] == 1
        assert len(catalog["data"]) == 5
        assert len(call("/v1/services?q=multica", key)["data"]) == 2
        assert "origin" not in str(catalog) and "secret_ref" not in str(catalog)
        call("/v1/services/github/github.pulls.list", key, {}, 503)
        call("/v1/services/issues/work.get", key, {"id":"ART-1"}, 503)
        assert call("/v1/services/echo/echo.read", key, {"text":"hello"}) == {"echo":"hello"}
        page = call("/api/v1/usage?origin=gateway&group_by=service", owner)
        assert page["summary"]["requests"] == 1 and page["groups"]["example-echo"]["requests"] == 1
        assert "hello" not in str(page) and server.credential not in str(page)
        registry["apps"][0]["bindings"].pop()
        config.write_text(json.dumps(registry))
        package("rollback", "example-echo")
        call("/v1/services/echo/echo.read", key, {"text":"hello"}, 404)
        assert server.calls == 1
        print("PASS empty PATH, owner/app separation, dependency failure, scoped read, metering, live rollback")
    finally:
        proc.terminate()
        proc.wait(timeout=10)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("archive", type=Path)
    archive = parser.parse_args().archive
    assert digest(archive) == archive.with_name(archive.name + ".sha256").read_text().split()[0]
    with tempfile.TemporaryDirectory(prefix="CueMesh clean release ") as tmp:
        folder = Path(tmp) / "Windows x64 Preview"
        with zipfile.ZipFile(archive) as package:
            package.extractall(folder)
        with ThreadingHTTPServer(("127.0.0.1", 0), LocalPlugin) as server:
            server.credential = secrets.token_hex(32)
            server.calls = 0
            threading.Thread(target=server.serve_forever, daemon=True).start()
            try:
                test(folder, server)
            finally:
                server.shutdown()
    print("PASS ZIP extraction with spaces and cleanup")


if __name__ == "__main__":
    main()
