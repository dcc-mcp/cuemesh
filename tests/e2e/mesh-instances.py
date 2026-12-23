"""Exercise real CueMesh processes, scoped accounts and relay links without a DCC or model."""

import argparse
import json
import os
import secrets
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "python"), str(ROOT / "scripts")]

from cuemesh import CueMeshClient, CueMeshError
from package_distribution import run_service


@contextmanager
def service(exe, home):
    team = home / "manifests"
    team.mkdir(parents=True, exist_ok=True)
    (team / "cuemesh.json").write_text(json.dumps({
        "apiVersion": "cuemesh.dev/v1", "kind": "Team",
        "metadata": {"name": "mesh-test"}, "agents": [],
    }), encoding="utf-8")
    env = {k: v for k, v in os.environ.items() if not k.upper().startswith(("CUEMESH_", "DCC_MCP_"))}
    env["CUEMESH_HOME"] = str(home)
    token = secrets.token_hex(32)
    with run_service(exe, home, env, team, token) as base:
        client = CueMeshClient.discover(home=home, token=token)
        assert client.base_url == base + "/"
        yield client


def wait_for(probe, message):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        if probe():
            return
        time.sleep(0.1)
    raise AssertionError(message)


def check_home(exe, root, client):
    path = root / "run" / "cuemesh.endpoint.json"
    record = json.loads(path.read_text(encoding="utf-8"))
    assert record["instance_id"] == client.runtime()["instance_id"]
    env = {k: v for k, v in os.environ.items() if not k.upper().startswith("CUEMESH_")}
    env.update(CUEMESH_HOME=str(root), CUEMESH_TOKEN=client.token)
    duplicate = subprocess.run([exe, "serve", "--bind", "127.0.0.1:0"], env=env,
                               cwd=root, capture_output=True, timeout=10)
    assert duplicate.returncode == 0, duplicate.stderr
    assert json.loads(path.read_text(encoding="utf-8")) == record
    stale_home = root / "stale"
    (stale_home / "run").mkdir(parents=True)
    (stale_home / "run" / path.name).write_text(
        json.dumps(dict(record, instance_id="instance_previous")), encoding="utf-8")
    try:
        CueMeshClient.discover(home=stale_home, token=client.token)
    except CueMeshError:
        pass
    else:
        raise AssertionError("SDK accepted a stale instance")
    stale = subprocess.run([exe, "agents", "list"], env=env | {"CUEMESH_HOME": str(stale_home)},
                           cwd=root, capture_output=True, timeout=10)
    assert stale.returncode and b"instance changed" in stale.stderr, stale.stderr
    # A real record from an older release only had the PID.
    legacy = dict(record)
    legacy.pop("instance_id")
    (stale_home / "run" / path.name).write_text(json.dumps(legacy), encoding="utf-8")
    assert CueMeshClient.discover(home=stale_home, token=client.token).base_url == client.base_url


def account(hub, name):
    data = hub.request("POST", "/api/v1/accounts", body={"id": name, "label": name})
    return CueMeshClient(hub.base_url, token=data["token"])


def connect(worker, hub, tenant):
    worker.request("PUT", "/api/v1/relay/config", body={
        "enabled": True, "relay_url": hub.base_url, "relay_token": hub.token,
        "tenant_id": tenant, "node_id_override": "render", "alias": "workstation",
    })


def remote(client):
    return [node for node in client.mesh_nodes()["nodes"] if not node["is_local"]]


def pinned(instance):
    return {"target_node": "node:render", "mode": "mcp_tool", "tool": "mesh_list_nodes",
            "goal": "Report the selected workstation", "expected_instance_id": instance}


def verify_route(client, worker, tenant):
    expected = worker.runtime()["instance_id"]
    wait_for(lambda: [n.get("instance_id") for n in remote(client)] == [expected],
             "tenant did not get the expected live node")
    via_mesh = client.mesh_dispatch(pinned(expected))
    assert via_mesh["ok"] and via_mesh["transport"] == "cloud_relay", via_mesh
    assert via_mesh["resolved_instance_id"] == expected
    assert via_mesh["output"]["nodes"][0]["instance_id"] == expected
    assert via_mesh["output"]["tenant_id"] == tenant
    link = worker.request("GET", "/api/v1/relay/status")["public_base_url"]
    assert link.endswith(f"/r/t/{tenant}/render")
    assert CueMeshClient(link, token=worker.token).runtime()["instance_id"] == expected
    return expected


def exercise(exe, root):
    with service(exe, root / "hub") as hub, service(exe, root / "b") as second:
        check_home(exe, root / "hub", hub)
        alice, bob = account(hub, "alice"), account(hub, "bob")
        connect(second, hub, "bob")
        with service(exe, root / "a") as first:
            connect(first, hub, "alice")
            old = verify_route(alice, first, "alice")
            other = verify_route(bob, second, "bob")
            assert old != other
            with service(exe, root / "duplicate") as duplicate:
                connect(duplicate, hub, "alice")
                wait_for(lambda: "409" in (duplicate.request("GET", "/api/v1/relay/status")["last_error"] or ""),
                         "two different live services claimed the same route")
                assert verify_route(alice, first, "alice") == old
        wait_for(lambda: not remote(alice), "disconnected node still listed")
        with service(exe, root / "a") as restarted:
            new = verify_route(alice, restarted, "alice")
            assert new != old
            try:
                restarted.request("POST", "/api/v1/mesh/local-execute", body=pinned(old))
            except CueMeshError as error:
                assert error.status == 409 and error.payload["status"] == "instance_changed"
            else:
                raise AssertionError("worker accepted an expired instance ID")
            batch = alice.mesh_batch([pinned(old), pinned(other), pinned(new)])
            assert [r["status"] for r in batch["results"]] == ["instance_changed", "instance_changed", "completed"]
            assert batch["succeeded"] == 1
            assert verify_route(bob, second, "bob") == other


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", type=Path, required=True)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="cuemesh-mesh-") as tmp:
        exercise(args.binary.resolve(strict=True), Path(tmp))
    print("PASS shared home, tenant isolation, duplicate node rejection, restart and pinned relay dispatch")
