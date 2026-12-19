"""Run the cookbook against disposable CueMesh and loopback fixtures only."""
import argparse
from contextlib import contextmanager
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import secrets
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

from cookbook import directory, request
from plugin import Echo
from smoke import FLAGS, HERE, SUFFIX

PACKAGE = HERE.parent / "service-package"
ISSUE = "33333333-3333-4333-8333-333333333333"


def load(path):
    return json.loads(path.read_bytes())


def save(path, data):
    temp = path.with_suffix(".next")
    temp.write_bytes(json.dumps(data).encode())
    temp.replace(path)


class Vendor(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def authorized(self, name):
        return self.headers.get("Authorization") == "Bearer " + self.server.tokens[name]

    def reply(self, data):
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps(data).encode())

    def do_GET(self):
        url = urlsplit(self.path)
        if self.path == "/v1/models" and self.authorized("MAGPIE_API_KEY"):
            return self.reply({"data": [{"id": "gpt-4.1"}]})
        if self.path == "/v1/issues/ART-1":
            for token, workspace in self.server.workspaces.items():
                if self.authorized(token):
                    return self.reply(dict(id=ISSUE, identifier="ART-1", workspace_id=workspace))
        if url.path == "/api/v1/entity/tasks" and self.authorized("FPT_ACCESS_TOKEN"):
            q = parse_qs(url.query)
            if q.get("filter[project.id]") == ["42"] and q.get("filter[id]", ["7"]) == ["7"]:
                return self.reply({"data": [{"id": 7, "relationships": {"project": {"data": {"id": 42}}}}]})
        self.send_error(403)

    def do_POST(self):
        if (self.path == f"/v1/issues/{ISSUE}/comments" and self.authorized("MULTICA_INTERNAL_TOKEN")
                and json.loads(self.rfile.read(int(self.headers["Content-Length"]))) == {"content": "fixture"}):
            self.server.comments += 1
            return self.reply({"id": "comment-1"})
        self.send_error(403)


@contextmanager
def listen(handler):
    with ThreadingHTTPServer(("127.0.0.1", 0), handler) as server:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            yield server
        finally:
            server.shutdown()


@contextmanager
def serve(binary, root, env):
    args = [binary, "serve", "--bind", "127.0.0.1:0", "--web-enabled", "false"]
    proc = subprocess.Popen(args, cwd=root, env=env, creationflags=FLAGS,
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        endpoint = root / "run/cuemesh.endpoint.json"
        for _ in range(200):
            if proc.poll() is not None:
                raise RuntimeError("isolated server exited")
            if endpoint.is_file():
                host, port = load(endpoint)["bind"].split(":")
                assert host == "127.0.0.1"
                yield int(port)
                return
            time.sleep(.05)
        raise RuntimeError("isolated server timed out")
    finally:
        proc.terminate()
        proc.wait(timeout=10)


def check_write(port, key, owner, vendor):
    path = "/v1/services/issues/work.comment"
    headers = {"Idempotency-Key": "fixture-1", "X-CueMesh-Connection": "multica-lan",
               "X-CueMesh-Session": "task-17"}
    body = {"connection": "multica-lan", "id": "ART-1", "content": "fixture"}
    pending = request(port, key, path, body, headers, 202)
    assert pending["status"] == "requires_approval" and vendor.comments == 0
    approval = pending["approval_id"]
    decision = {"decision": "allow", "decided_by": "fixture-reviewer"}
    review = "/api/v1/approvals/" + approval
    request(port, key, review, decision, expected=401)
    # Simulate a separate reviewer only inside this throwaway home.
    request(port, owner, review, decision)
    headers["X-CueMesh-Approval"] = approval
    request(port, key, path, dict(body, content="changed"), headers, 403)
    assert request(port, key, path, body, headers)["comment_id"] == "comment-1"
    request(port, key, path, body, headers, 409)
    assert vendor.comments == 1
    print("write: pending 202, app review 401, changed 403, allowed 200, replay 409, comments=1")


def check_mcp(port, owner):
    path = "/mcp/super-agent"
    init = {"protocolVersion": "2025-03-26", "capabilities": {},
            "clientInfo": {"name": "cookbook", "version": "1"}}
    rpc = {"jsonrpc": "2.0"}
    response = {}
    result = request(port, owner, path, dict(rpc, id=1, method="initialize", params=init),
                     response_headers=response)
    assert result["result"]["serverInfo"]["name"] == "super-agent"
    headers = {"mcp-session-id": response["mcp-session-id"],
               "MCP-Protocol-Version": result["result"]["protocolVersion"]}
    request(port, owner, path, dict(rpc, method="notifications/initialized"), headers, 202)
    tools = request(port, owner, path, dict(rpc, id=2, method="tools/list", params={}), headers)
    assert "sa_discover" in [t["name"] for t in tools["result"]["tools"]]
    print("MCP: initialize, notifications/initialized, tools/list -> sa_discover")


def check_sdk(port, key, routes):
    with patch.object(sys, "path", [str(HERE.parents[1] / "python"), *sys.path]):
        from cuemesh import CueMeshError, ServiceGateway

    gateway = ServiceGateway(f"http://127.0.0.1:{port}", app_key=key)
    assert {r["connection"] for r in gateway.search("Multica")} == {"multica-lan", "multica-cloud"}
    assert gateway.read("echo", "echo.read", connection="example-echo", body={"text": "hello"})["echo"] == "hello"

    def read(connection):
        return gateway.read("issues", "work.get", connection=connection, session="sdk-1", body={"id": "ART-1"})

    assert read("multica-lan")["connection"] == "multica-lan"
    assert gateway.usage("issues", "work.get", connection="multica-lan")["requests"] >= 2
    changed = load(routes)
    binding = next(b for b in changed["apps"][0]["bindings"] if b["alias"] == "issues")
    binding.update(connection="multica-cloud", capabilities=["work.get"])
    save(routes, changed)
    try:
        read("multica-cloud")
    except CueMeshError as exc:
        assert exc.status == 409
    else:
        raise AssertionError("session followed a rebind")
    assert gateway.usage("issues", "work.get", connection="multica-cloud")["requests"] == 0
    print("Python SDK: app discovery, plugin read, scoped usage, session rebind 409")


def run(root, binary, github, vendor, echo):
    key, owner = "cmgw_" + secrets.token_hex(32), secrets.token_hex(32)
    routes, trust, bundle = root / "gateway.json", root / "trust.json", root / "echo.json"
    registry = load(HERE / "desktop.json")
    app = registry["apps"][0]
    app["key_sha256"] = hashlib.sha256(key.encode()).hexdigest()
    grants = {b["alias"]: b for b in app["bindings"]}
    grants["magpie"]["capabilities"] = ["models.list"]
    grants["issues"]["capabilities"].append("work.comment")
    sample = load(HERE / "routes.json")
    app["bindings"].append(next(b for b in sample["apps"][0]["bindings"] if b["alias"] == "production"))
    registry["connections"].append(next(c for c in sample["connections"]
                                        if c["id"] == "fpt-studio"))
    vendor.tokens, vendor.workspaces, vendor.comments = {}, {}, 0
    for conn in registry["connections"]:
        if conn["protocol"] == "github":
            continue
        conn["origin"] = f"http://127.0.0.1:{vendor.server_port}"
        token = conn["secret_ref"].removeprefix("env:")
        vendor.tokens[token] = secrets.token_hex(32)
        if conn["protocol"] == "multica":
            vendor.workspaces[token] = conn["target"]
    save(routes, registry)
    descriptor, policy = load(PACKAGE / "echo.json"), load(PACKAGE / "trust.json")
    origin = f"http://127.0.0.1:{echo.server_port}"
    descriptor["connection"]["origin"] = origin
    save(bundle, descriptor)
    policy["pins"][0].update(origin=origin, sha256=hashlib.sha256(bundle.read_bytes()).hexdigest())
    save(trust, policy)

    env = dict.fromkeys(("PATH", "HOME", "USERPROFILE", "TMP", "TEMP", "TMPDIR", "CUEMESH_HOME"), str(root))
    if os.name == "nt":
        env["SystemRoot"] = os.environ["SystemRoot"]
    client = dict(env, CUEMESH_APP_KEY=key)
    service = dict(env, **vendor.tokens, CUEMESH_GATEWAY_FILE=str(routes), CUEMESH_TOKEN=owner,
                   SAMPLE_PLUGIN_KEY=os.environ["SAMPLE_PLUGIN_KEY"])
    exe = shutil.copy2(binary, root / ("cuemesh" + SUFFIX))

    def cli(*args):
        result = subprocess.run(args, env=client, cwd=root, creationflags=FLAGS,
                                timeout=30, capture_output=True)
        if result.returncode or key.encode() in result.stdout + result.stderr:
            raise RuntimeError("check failed: " + str(args[1]))
        return json.loads(result.stdout)

    def package(*args):
        return cli(exe, "service-package", "--trust", trust, "--gateway", routes, *args)

    assert not package("doctor")["gh_on_path"]
    if github:
        subprocess.run(["rustc", "--edition", "2021", PACKAGE / "gh_fixture.rs",
                        "-o", root / ("gh" + SUFFIX)], cwd=root, creationflags=FLAGS, check=True)
        service["GH_TOKEN"] = secrets.token_hex(32)

    with serve(exe, root, service) as port:
        def check(*args):
            result = cli(sys.executable, "-B", HERE / "cookbook.py", "--port", str(port), *args)
            print(" ".join(args), json.dumps(result))
            return result

        assert len(check("directory")) == 5
        assert len(check("directory", "Multica")) == 2
        assert check("directory", "Monica")[0]["alias"] == "issues"
        assert check("read", "lan", "--session", "task-17") == {"connection": "multica-lan", "ids": ["ART-1"]}
        assert check("usage", "cloud")["requests"] == 0
        assert check("read", "cloud") == {"connection": "multica-cloud", "ids": ["ART-1"]}
        assert check("read", "models") == {"models": ["magpie"]}
        if github:
            assert check("read", "pulls") == {"pulls": [1]}
        else:
            assert check("directory", "github")[0]["status"] == "dependency_missing"
        for name in ("tasks", "task"):
            assert check("read", name) == {"connection": "fpt-studio", "ids": ["7"]}
        request(port, key, "/v1/services/issues/work.get", {"id": "ART-1"},
                {"X-CueMesh-Connection": "multica-cloud"}, 409)
        request(port, key, "/v1/services/issues/work.get/usage", expected=400)
        request(port, key, "/v1/services/cloud-issues/work.comment", {}, expected=403)
        print("guards: wrong connection 409, missing usage lock 400, no grant 403")
        for name in ("lan", "cloud", "lan"):
            assert check("usage", name)["requests"] == 1
        check_write(port, key, owner, vendor)
        check_mcp(port, owner)

        package("install", "example-echo", "1.0.0", "--file", bundle)
        package("enable", "example-echo", "1.0.0")
        assert directory(port, key, "echo") == []
        config = load(routes)
        grants = config["apps"][0]["bindings"]
        grants.append(dict(alias="echo", connection="example-echo", capabilities=["echo.read"]))
        save(routes, config)
        probe = root / "probe.json"
        save(probe, {"text": "hello"})
        report = package("doctor", "--probe", f"http://127.0.0.1:{port}",
                         "--alias", "echo", "--read", "echo.read", "--input", probe)
        assert report["verified_read"]["connection"] == "example-echo"
        assert check("read", "echo") == {"matched": True}
        check_sdk(port, key, routes)
        grants.pop()
        save(routes, config)
        request(port, key, "/v1/services/echo/echo.read", {"text": "hello"},
                {"X-CueMesh-Connection": "example-echo"}, 404)
        package("rollback", "example-echo")
        assert load(routes)["connections"] == registry["connections"]
        print("plugin: install, enable, grant, doctor, revoke 404, rollback OK")


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("run without -O")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--github-fixture", action="store_true", help="compile offline gh with rustc")
    options = parser.parse_args()
    with (tempfile.TemporaryDirectory() as folder,
          patch.dict(os.environ, SAMPLE_PLUGIN_KEY=secrets.token_hex(32), SAMPLE_OPERATION="echo.read"),
          listen(Vendor) as upstream, listen(Echo) as plugin):
        run(Path(folder).resolve(), options.binary.resolve(strict=True), options.github_fixture, upstream, plugin)
