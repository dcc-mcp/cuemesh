"""Exercise the production queue limit in a disposable, loopback-only preview."""
import argparse
import asyncio
import hashlib
import json
import os
from pathlib import Path
import secrets
import sqlite3
import subprocess
import sys
import tempfile
import time
import zipfile

HOST = "127.0.0.1"
CAPACITY = 1024
FLAGS = getattr(subprocess, "CREATE_NO_WINDOW", 0)


async def run(folder):
    count = 0
    outstanding = set()
    secret = secrets.token_hex(32)

    async def upstream(reader, writer):
        nonlocal count
        outstanding.add(writer)
        try:
            header = await reader.readuntil(b"\r\n\r\n")
            assert header.startswith(b"POST /v1/chat/completions ")
            assert ("authorization: bearer " + secret).encode() in header.lower()
            length = next(int(line.split(b":")[1]) for line in header.lower().splitlines()
                          if line.startswith(b"content-length:"))
            request = json.loads(await reader.readexactly(length))
            assert request["model"] == "fixture" and request["stream"]
            count += 1
            writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n"
                         b"Connection: close\r\n\r\ndata: {\"choices\":[],\"usage\":{\"prompt_tokens\":3}}\n\n")
            await writer.drain()
            await reader.read(1)
        except ConnectionError:
            pass
        finally:
            outstanding.discard(writer)
            writer.close()

    home = folder / "New isolated home"
    home.mkdir()
    key = "cmgw_" + secrets.token_hex(32)
    server = await asyncio.start_server(upstream, HOST, 0, backlog=128)
    port = server.sockets[0].getsockname()[1]
    config = home / "routes.json"
    config.write_text(json.dumps(dict(version=1, apps=[
        dict(id="test", account="default", tenant="a", workspace="fixture",
             key_sha256=hashlib.sha256(key.encode()).hexdigest(),
             bindings=[dict(alias="chat", connection="test", capabilities=["chat.completions"])])],
        connections=[dict(id="test", protocol="openai", version="v1", model="fixture",
                          origin=f"http://{HOST}:{port}", secret_ref="env:FIXTURE")])))
    env = dict(SystemRoot=os.environ["SystemRoot"], WINDIR=os.environ["SystemRoot"],
               CUEMESH_TOKEN=secrets.token_hex(32), CUEMESH_GATEWAY_FILE=str(config), FIXTURE=secret)
    for name in ("TEMP", "TMP", "HOME", "USERPROFILE", "APPDATA", "LOCALAPPDATA", "CUEMESH_HOME", "PATH"):
        env[name] = str(home)
    # An isolated process provides the same shutdown signal as a Desktop owner exiting.
    owner = subprocess.Popen([sys.executable, "-I", "-c", "import sys;sys.stdin.read()"],
                             stdin=subprocess.PIPE, creationflags=FLAGS, cwd=folder)
    service = subprocess.Popen([str(folder / "cuemesh.exe"), "serve", "--bind", HOST + ":0",
                                "--dir", "manifests", "--web-enabled", "false", "--owner-pid", str(owner.pid)],
                               env=env, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                               stderr=subprocess.PIPE, creationflags=FLAGS, cwd=folder)
    endpoint = home / "run/cuemesh.endpoint.json"
    clients = []
    ids = set()
    try:
        while not endpoint.exists():
            if service.poll() is not None:
                raise RuntimeError("Isolated server failed to start")
            await asyncio.sleep(.05)
        info = json.loads(endpoint.read_bytes())
        assert info["pid"] == service.pid and info["bind"].startswith(HOST + ":")
        address = int(info["bind"].split(":")[-1])

        async def request(expected):
            reader, writer = await asyncio.open_connection(HOST, address)
            try:
                body = b'{"model":"chat","messages":[{"role":"user","content":"hello"}],"stream":true}'
                writer.write((f"POST /v1/chat/completions HTTP/1.1\r\nHost: {HOST}:{address}\r\n"
                              f"Authorization: Bearer {key}\r\nContent-Type: application/json\r\n"
                              f"Content-Length: {len(body)}\r\n\r\n").encode() + body)
                await writer.drain()
                headers = await reader.readuntil(b"\r\n\r\n")
                status = int(headers.split(b" ", 2)[1])
                assert status == expected, (status, expected, count)
                if status == 200:
                    attempt = next(line.split(b":", 1)[1].strip().decode()
                                   for line in headers.splitlines() if line.lower().startswith(b"x-cuemesh-attempt:"))
                    assert b"prompt_tokens" in await reader.readuntil(b"\n\n")
                    ids.add(attempt)
                    clients.append((reader, writer))
                    return
            except BaseException:
                writer.close()
                raise
            writer.close()

        start = time.monotonic()
        for _ in range(CAPACITY // 32):
            await asyncio.gather(*(request(200) for _ in range(32)))
        elapsed = time.monotonic() - start
        await asyncio.gather(*(request(503) for _ in range(32)))
        assert count == len(ids) == CAPACITY
        print(f"active={len(ids)} upstream={count} rejected_before_dispatch=32 fill_seconds={elapsed:.3f}", flush=True)
        for _, writer in clients[:-16]:
            writer.transport.abort()
        # Keep 16 streams open until the server's graceful drain expires.
        closing = time.monotonic()
        owner.stdin.close()
        await asyncio.to_thread(service.wait, timeout=15)
        assert service.returncode == 0
        assert b"usage persistence failed" not in service.stderr.read()
        db = home / "data" / "cuemesh.db"
        assert db.exists()
        with sqlite3.connect(db.as_uri() + "?mode=ro", uri=True) as conn:
            records = conn.execute("""SELECT u.id,d.outcome,u.input_tokens FROM usage_records u
                JOIN usage_details d ON d.usage_id=u.id WHERE d.origin='gateway'""").fetchall()
        conn.close()
        assert len(records) == count and {r[0] for r in records} == ids
        assert all(r[1:] == ("cancelled", 3) for r in records)
        print(f"aborted=1008 held_at_shutdown=16 committed={len(records)} "
              f"unique={len(ids)} partial_tokens={sum(r[2] for r in records)} "
              f"shutdown_seconds={time.monotonic() - closing:.3f} exit={service.returncode}")
    finally:
        for _, writer in clients:
            writer.close()
        for writer in list(outstanding):
            writer.close()
        server.close()
        await server.wait_closed()
        if not owner.stdin.closed:
            owner.stdin.close()
        owner.wait(timeout=5)
        if service.poll() is None:
            service.terminate()
            service.wait(timeout=10)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("archive", type=Path)
    archive = parser.parse_args().archive
    assert hashlib.sha256(archive.read_bytes()).hexdigest() == archive.with_name(archive.name + ".sha256").read_text().split()[0]
    with tempfile.TemporaryDirectory(prefix="CueMesh metering ") as tmp:
        with zipfile.ZipFile(archive) as package:
            package.extractall(tmp)
        asyncio.run(asyncio.wait_for(run(Path(tmp)), timeout=100))
