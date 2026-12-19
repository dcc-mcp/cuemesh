"""Run isolated CueMesh + Python plugin + Python and Rust clients with no real upstream."""
import hashlib
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request

HERE = Path(__file__).resolve().parent
BIN = HERE.parents[1] / "target" / "debug"
SUFFIX = ".exe" if os.name == "nt" else ""
FLAGS = getattr(subprocess, "CREATE_NO_WINDOW", 0)


def port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def run(folder):
    host = "127.0.0.1"
    service, plugin = port(), port()
    alias = "sample"
    operation = "sandbox." + secrets.token_hex(12)
    key = "cmgw_" + secrets.token_hex(32)
    secret = secrets.token_hex(32)
    env = {k: v for k, v in os.environ.items() if not k.upper().startswith("CUEMESH_")}
    config = folder / "routes.json"
    manifests = folder / "manifests"
    manifests.mkdir()
    (manifests / "cuemesh.yaml").write_text(
        "apiVersion: cuemesh.dev/v1\nkind: Team\nmetadata: { name: sandbox }\nagents: []\n"
    )
    app = dict(id="test", account="default", workspace="demo", tenant="test",
               key_sha256=hashlib.sha256(key.encode()).hexdigest(), bindings=[])
    registry = dict(version=1, apps=[app], connections=[])
    config.write_text(json.dumps(registry))
    origin = f"http://{host}:{service}"
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def call(path="", data=None):
        request = urllib.request.Request(origin + "/v1/services" + path,
            data=json.dumps(data).encode() if data is not None else None,
            headers={"Authorization": "Bearer " + key, "Content-Type": "application/json"})
        with opener.open(request, timeout=5) as response:
            return json.load(response)

    args = [str(BIN / ("cuemesh" + SUFFIX)), "serve", "--bind", f"{host}:{service}",
            "--dir", str(manifests)]
    processes = []
    try:
        processes.append(subprocess.Popen(args, cwd=folder, creationflags=FLAGS,
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            env=dict(env, CUEMESH_HOME=str(folder / "home"), CUEMESH_TOKEN=secrets.token_hex(32),
                     CUEMESH_GATEWAY_FILE=str(config), SAMPLE_PLUGIN_KEY=secret)))
        for _ in range(100):
            if processes[0].poll() is not None:
                raise RuntimeError("Isolated CueMesh exited")
            try:
                assert call()["data"] == []
                break
            except urllib.error.URLError:
                time.sleep(.1)
        else:
            raise RuntimeError("Gateway did not start")
        processes.append(subprocess.Popen([sys.executable, str(HERE / "plugin.py")],
            cwd=folder, creationflags=FLAGS, env=dict(env, SAMPLE_PLUGIN_KEY=secret,
            SAMPLE_OPERATION=operation, SAMPLE_PORT=str(plugin))))
        for _ in range(100):
            try:
                socket.create_connection((host, plugin), timeout=1).close()
                break
            except OSError:
                time.sleep(.05)
        # A disposable publisher and an independent operator pin for this test.
        descriptor = json.loads((HERE.parent / "service-package" / "echo.json").read_text())
        descriptor["connection"].update(id="adhoc", origin=f"http://{host}:{plugin}", operations=[operation])
        bundle = folder / "descriptor.json"
        bundle.write_text(json.dumps(descriptor))
        pin = dict(id="adhoc", version=descriptor["version"], source=descriptor["source"],
                   origin=descriptor["connection"]["origin"], secret_ref="env:SAMPLE_PLUGIN_KEY",
                   sha256=hashlib.sha256(bundle.read_bytes()).hexdigest())
        policy = folder / "trust.json"
        policy.write_text(json.dumps(dict(version=1, pins=[pin])))

        def package(*command):
            result = subprocess.run([args[0], "service-package", "--trust", str(policy),
                "--gateway", str(config), *command], cwd=folder, creationflags=FLAGS,
                env=dict(env, CUEMESH_APP_KEY=key, CUEMESH_HOME=str(folder / "home")),
                check=True, timeout=20, stdout=subprocess.PIPE)
            return json.loads(result.stdout)

        package("install", "adhoc", "1.0.0", "--file", str(bundle))
        assert call()["data"] == []
        package("enable", "adhoc", "1.0.0")
        assert call()["data"] == []
        registry = json.loads(config.read_text())
        app = registry["apps"][0]
        app["bindings"].append(dict(alias=alias, connection="adhoc", capabilities=[operation]))
        replacement = config.with_suffix(".next")
        replacement.write_text(json.dumps(registry))
        replacement.replace(config)
        assert call()["data"][0]["capabilities"] == [operation]
        probe = folder / "read.json"
        probe.write_text(json.dumps({"text": "doctor"}))
        report = package("doctor", "--probe", origin, "--alias", alias, "--read", operation,
                         "--input", str(probe))
        assert report["verified_read"]["connection"] == "adhoc"
        assert call("/sample/" + operation, {"text": "hello"}) == {"echo": "hello"}
        subprocess.run([str(BIN / "examples" / ("gateway_client" + SUFFIX))],
            env=dict(env, CUEMESH_PORT=str(service), CUEMESH_APP_KEY=key, CUEMESH_OPERATION=operation),
            check=True, creationflags=FLAGS, timeout=40)
        app["bindings"].clear()
        replacement.write_text(json.dumps(registry))
        replacement.replace(config)
        try:
            call("/sample/" + operation, {})
            raise AssertionError("Revoked capability still callable")
        except urllib.error.HTTPError as e:
            assert e.code == 404
        package("rollback", "adhoc")
        assert json.loads(config.read_text())["connections"] == []
        print("Live package install, enable, doctor, Python, Rust, revocation and rollback passed")
    finally:
        for process in reversed(processes):
            process.terminate()
            process.wait(timeout=10)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        run(Path(tmp))
