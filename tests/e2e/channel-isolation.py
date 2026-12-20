"""Offline channel isolation test. Run with --binary PATH against a built CueMesh."""
import argparse
import base64
import hashlib
import hmac
import json
import os
from pathlib import Path
import secrets
import socket
import struct
import subprocess
import sys
import tempfile
import time
import unittest
from contextlib import contextmanager
from http.client import HTTPConnection
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "python"))
from cuemesh import CueMeshClient, CueMeshError  # noqa: E402
from cuemesh.wechat import BridgeError, bind_target, open_state  # noqa: E402

# A cold ACP worker running below normal priority can outlast a 30 s heartbeat.
TIMEOUT = 60


def read_frame(stream):
    """The loopback fixture only expects short, masked WebSocket text frames."""
    opcode, size = stream.read(2)
    assert opcode == 0x81 and size & 0x80
    size &= 0x7F
    if size == 126:
        size = struct.unpack(">H", stream.read(2))[0]
    assert size != 127
    mask = stream.read(4)
    return json.loads(bytes(b ^ mask[i % 4] for i, b in enumerate(stream.read(size))))


def receive(stream):
    deadline = time.monotonic() + TIMEOUT
    while time.monotonic() < deadline:
        frame = read_frame(stream)
        if frame.get("cmd") != "ping":
            return frame
    raise TimeoutError("no WeCom response before the deadline")


def send(sock, frame):
    data = json.dumps(frame).encode()
    prefix = bytes([0x81, len(data)]) if len(data) < 126 else b"\x81\x7e" + struct.pack(">H", len(data))
    sock.sendall(prefix + data)


def subscribe(sock, stream):
    request = stream.readline()
    assert request.startswith(b"GET / ")
    headers = {}
    while (line := stream.readline().strip()):
        key, value = line.split(b":", 1)
        headers[key.lower()] = value.strip()
    key = headers[b"sec-websocket-key"] + b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
    accept = base64.b64encode(hashlib.sha1(key).digest())
    sock.sendall(b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                 b"Sec-WebSocket-Accept: " + accept + b"\r\n\r\n")
    sub = receive(stream)
    assert sub["cmd"] == "aibot_subscribe" and sub["body"]["bot_id"] == "fixture-bot"
    send(sock, {"headers": sub["headers"], "errcode": 0})


@contextmanager
def connection(listener):
    with listener.accept()[0] as sock, sock.makefile("rb") as stream:
        sock.settimeout(TIMEOUT)
        subscribe(sock, stream)
        yield sock, stream


@contextmanager
def service(exe, root, port, bot_secret, *, require_token=True):
    manifests = root / "manifests"
    manifests.mkdir()
    worker = ROOT / "tests/fixtures/distribution_acp.py"
    assert worker.is_file()
    (manifests / "cuemesh.json").write_text(json.dumps({
        "apiVersion": "cuemesh.dev/v1", "kind": "Team", "metadata": {"name": "channel-fixture"},
        "agents": [{"id": "smoke", "type": "generic", "entrypoints": {"acp": {
            "command": [sys.executable, "-I", "-B", str(worker)], "cwd": str(worker.parent)}}}],
        "channels": [
            {"id": "work", "type": "wecom", "route": {"default_agent": "smoke",
                "transport": "websocket", "bot_id_env": "BOT", "secret_env": "BOT_SECRET",
                "ws_endpoint": f"ws://127.0.0.1:{port}"}},
            {"id": "wechat", "type": "bridge", "route": {"default_agent": "smoke"}},
        ],
    }), encoding="utf-8")
    token = secrets.token_urlsafe(32) if require_token else None
    env = {k: os.environ[k] for k in ("SystemRoot", "WINDIR", "COMSPEC", "PATHEXT") if k in os.environ}
    env.update({k: str(root) for k in ("HOME", "USERPROFILE", "LOCALAPPDATA", "APPDATA", "TEMP", "TMP", "TMPDIR")})
    env.update(CUEMESH_HOME=str(root / "home"), CUEMESH_PERSONAL_DIR=str(root / "personal"),
               BOT="fixture-bot", BOT_SECRET=bot_secret,
               TOKIO_WORKER_THREADS="1", RAYON_NUM_THREADS="1", CUEMESH_AUTO_UPGRADE="off",
               PATH=str(Path(sys.executable).parent), NO_PROXY="127.0.0.1,localhost",
               HTTP_PROXY="http://127.0.0.1:1", HTTPS_PROXY="http://127.0.0.1:1")
    if token:
        env["CUEMESH_TOKEN"] = token
    flags = getattr(subprocess, "CREATE_NO_WINDOW", 0) | getattr(subprocess, "BELOW_NORMAL_PRIORITY_CLASS", 0)
    with subprocess.Popen([exe, "serve", "--mode", "local", "--dir", manifests, "--bind", "127.0.0.1:0"],
                          cwd=root, env=env, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                          stderr=subprocess.DEVNULL, creationflags=flags) as proc:
        try:
            endpoint = root / "home/run/cuemesh.endpoint.json"
            deadline = time.monotonic() + TIMEOUT
            while not endpoint.is_file() and proc.poll() is None and time.monotonic() < deadline:
                time.sleep(0.1)
            assert endpoint.is_file(), f"fixture could not start (exit {proc.poll()})"
            info = json.loads(endpoint.read_text(encoding="utf-8"))
            host, port = info["bind"].rsplit(":", 1)
            if info["pid"] != proc.pid or host != "127.0.0.1" or not 0 < int(port) <= 65535:
                raise RuntimeError("unexpected service endpoint")
            yield CueMeshClient(f"http://127.0.0.1:{int(port)}", token=token, timeout=TIMEOUT)
        finally:
            if proc.poll() is None:
                proc.terminate()
            proc.wait(timeout=10)


def callback(user, request, event=None):
    return {
        "cmd": "aibot_msg_callback",
        "headers": {"req_id": request},
        "body": {
            "msgid": event or request, "msgtype": "text", "chattype": "single",
            "from": {"userid": user}, "text": {"content": "CueMesh distribution smoke " + request},
        },
    }


def sessions(client):
    return {s["id"] for s in client.request("GET", "/api/v1/sessions")["sessions"]}


def connected(client):
    channel = next(c for c in client.channels()["channels"] if c["id"] == "work")
    return channel["status"]["connected"]


class ChannelIsolation(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.bot_secret = secrets.token_urlsafe(20)
        self.credentials = [self.bot_secret]
        self.addCleanup(self.check_credentials)
        self.listener = socket.socket()
        self.addCleanup(self.listener.close)
        self.listener.bind(("127.0.0.1", 0))
        self.listener.listen(1)
        self.listener.settimeout(TIMEOUT)

    def check_credentials(self):
        # Inspect only the disposable service home after its databases close.
        patterns = [value.encode(codec) for value in self.credentials for codec in ("utf-8", "utf-16-le")]
        for path in self.root.rglob("*"):
            if path.is_file():
                data = path.read_bytes()
                self.assertFalse(any(pattern in data for pattern in patterns), "plaintext fixture credential on disk")

    def guest_client(self, owner, response):
        self.credentials.append(response["token"])
        return CueMeshClient(owner.base_url, token=response["token"], timeout=TIMEOUT)

    def test_channel_isolation(self):
        with service(binary, self.root, self.listener.getsockname()[1], self.bot_secret) as owner:
            self.credentials.append(owner.token)
            account = owner.request("POST", "/api/v1/accounts", body={"id": "guest"})
            guest = self.guest_client(owner, account)
            with connection(self.listener) as (sock, stream):
                ids, stream_id = self.check_callbacks(owner, guest, sock, stream)
                bridge_session = self.check_bridge(owner, guest)
                self.check_signed_events(owner, guest)
                guest = self.rotate_guest(owner, guest)
                self.check_replies(owner, guest, stream, ids, stream_id, bridge_session)

    def rotate_guest(self, owner, guest):
        path = self.root / "bridge.sqlite3"
        with open_state(path) as db:
            bind_target(db, guest, "wechat")
        rotated = owner.request("POST", "/api/v1/accounts/guest/rotate-token", body={})
        renewed = self.guest_client(owner, rotated)
        with open_state(path) as db:
            with self.assertRaises(CueMeshError) as denied:
                bind_target(db, guest, "wechat")
            self.assertEqual(denied.exception.status, 401)
            with self.assertRaises(BridgeError):
                bind_target(db, owner, "wechat")
            bind_target(db, renewed, "wechat")
        return renewed

    def test_single_owner_reconnect(self):
        port = self.listener.getsockname()[1]
        with service(binary, self.root, port, self.bot_secret, require_token=False) as owner:
            with open_state(self.root / "bridge.sqlite3") as db:
                bind_target(db, owner, "wechat")
            known = sessions(owner)
            with connection(self.listener) as (sock, stream):
                first = self.turn(sock, stream, "A", "before")
                session_id, = sessions(owner) - known
                self.manual_reply(owner, stream, session_id, "before", first)
            with connection(self.listener) as (sock, stream):
                deadline = time.monotonic() + TIMEOUT
                while not connected(owner):
                    self.assertLess(time.monotonic(), deadline, "connector did not resume")
                    time.sleep(0.1)
                with self.subTest(case="disconnected reply context"):
                    with self.assertRaises(CueMeshError) as stale:
                        owner.send_channel_message("work", "stale", session_id=session_id)
                    self.assertEqual(stale.exception.status, 409)
                second = self.turn(sock, stream, "A", "after")
                self.assertNotEqual(first, second)
                self.assertEqual(sessions(owner) - known, {session_id})
                self.check_history(owner, session_id, ["before", "after"])
                self.manual_reply(owner, stream, session_id, "after", second)
                event = ("wechat", "personal", "one", "CueMesh distribution smoke personal")
                run = owner.submit_channel_event(*event)
                self.assertEqual(owner.wait_for_run(run["id"], timeout=TIMEOUT)["output"], "distribution-fixture-reply")
                self.assertEqual(owner.submit_channel_event(*event)["id"], run["id"])

                # A revoked token must never fall through to the anonymous owner.
                guest = self.guest_client(owner, owner.request("POST", "/api/v1/accounts", body={"id": "guest"}))
                owner.request("DELETE", "/api/v1/accounts/guest")
                with self.assertRaises(CueMeshError) as denied:
                    guest.send_channel_message("work", "blocked", session_id=session_id)
                self.assertEqual(denied.exception.status, 401)
                self.manual_reply(owner, stream, session_id, "after", second)

    def turn(self, sock, stream, user, request):
        send(sock, callback(user, request))
        ack = receive(stream)
        self.assertEqual(ack["cmd"], "aibot_respond_msg")
        self.assertEqual(ack["headers"]["req_id"], request)
        self.assertFalse(ack["body"]["stream"]["finish"])
        stream_id = ack["body"]["stream"]["id"]
        self.assertTrue(stream_id)
        reply = receive(stream)
        self.assertEqual(reply["headers"]["req_id"], request)
        self.assertEqual(reply["body"]["stream"]["id"], stream_id)
        self.assertTrue(reply["body"]["stream"]["finish"])
        self.assertEqual(reply["body"]["stream"]["content"], "distribution-fixture-reply")
        return stream_id

    def check_history(self, owner, session_id, expected):
        messages = owner.messages(session_id)["messages"]
        prompts = [m["content"] for m in messages if m["role"] == "user"]
        self.assertEqual(prompts, ["CueMesh distribution smoke " + value for value in expected])

    def check_callbacks(self, owner, guest, sock, stream):
        # Send a duplicate before B. Its acknowledgement would otherwise displace B's.
        known = sessions(owner)
        ids = {}
        for name, request in (("A", "A"), ("B", "B"), ("A", "return-A"), ("B", "return-B")):
            stream_id = self.turn(sock, stream, name, request)
            if name not in ids:
                found, = sessions(owner) - known
                known.add(found)
                ids[name] = found
            else:
                self.assertEqual(sessions(owner), known)
            expected = [name] if request == name else [name, request]
            self.check_history(owner, ids[name], expected)
            if request == "A":
                send(sock, callback(name, "replay", event="A"))

        for client in (owner, guest):
            channels = client.channels()["channels"]
            self.assertTrue(client.request("GET", "/api/v1/connections")["channels"] == channels,
                            "channel and connection views disagree")
        self.assertTrue(connected(owner))
        with self.subTest(case="account-private connection"):
            self.assertFalse(connected(guest))
        return ids, stream_id

    def check_bridge(self, owner, guest):
        args = ("wechat", "conversation", "event", "CueMesh distribution smoke bridge")
        run = owner.submit_channel_event(*args)
        self.assertEqual(owner.wait_for_run(run["id"], timeout=TIMEOUT)["output"], "distribution-fixture-reply")
        second = owner.submit_channel_event("wechat", "second", "event", "CueMesh distribution smoke second")
        self.assertNotEqual(second["session_id"], run["session_id"])
        self.assertNotEqual(second["id"], run["id"])
        self.assertEqual(owner.wait_for_run(second["id"], timeout=TIMEOUT)["output"], "distribution-fixture-reply")
        self.assertEqual(owner.submit_channel_event(*args)["id"], run["id"])
        other = guest.submit_channel_event(*args)
        with self.subTest(case="bridge session"):
            self.assertNotEqual(other["session_id"], run["session_id"])
        with self.subTest(case="bridge run"):
            self.assertNotEqual(other["id"], run["id"])
            self.assertEqual(guest.wait_for_run(other["id"], timeout=TIMEOUT)["output"], "distribution-fixture-reply")
            self.assertEqual(guest.submit_channel_event(*args)["id"], other["id"])
        with self.assertRaises(CueMeshError) as denied:
            guest.run(run["id"])
        self.assertEqual(denied.exception.status, 404)
        return run["session_id"]

    def check_signed_events(self, owner, guest):
        # The signed HTTP adapter uses a different envelope from WebSocket callbacks.
        event = json.dumps({"event_id": "signed-event"}).encode()
        signature = hmac.digest(self.bot_secret.encode(), event, "sha256").hex()
        for client in (owner, guest):
            with self.subTest(case="signed event", account="owner" if client is owner else "guest"):
                headers = {
                    "Content-Type": "application/json",
                    "Authorization": "Bearer " + client.token,
                    "x-cuemesh-signature": signature,
                }
                conn = HTTPConnection(urlsplit(client.base_url).netloc, timeout=TIMEOUT)
                try:
                    conn.request("POST", "/api/v1/channels/wecom/events", event,
                                 {**headers, "x-cuemesh-signature": "invalid"})
                    with conn.getresponse() as result:
                        self.assertEqual(result.status, 400)
                        result.read()
                    for expected in ("accepted", "duplicate"):
                        conn.request("POST", "/api/v1/channels/wecom/events", event, headers)
                        with conn.getresponse() as result:
                            self.assertEqual(result.status, 200)
                            self.assertEqual(json.load(result)["status"], expected)
                finally:
                    conn.close()

    def check_replies(self, owner, guest, stream, ids, stream_id, bridge_session):
        def reject(client, case, session_id, status):
            with self.subTest(case=case):
                try:
                    client.send_channel_message("work", case, session_id=session_id)
                except CueMeshError as error:
                    self.assertEqual(error.status, status)
                else:
                    receive(stream)
                    self.fail("unexpected reply queued")

        reject(owner, "older conversation", ids["A"], 409)
        reject(owner, "missing session", None, 400)
        reject(owner, "personal WeChat session", bridge_session, 409)
        reject(guest, "foreign account", ids["B"], 400)
        owner.request("DELETE", "/api/v1/accounts/guest")
        reject(guest, "revoked account", ids["B"], 401)
        with self.assertRaises(CueMeshError) as revoked:
            guest.channels()
        self.assertEqual(revoked.exception.status, 401)
        with self.assertRaises(CueMeshError) as revoked:
            guest.submit_channel_event("wechat", "conversation", "revoked", "blocked")
        self.assertEqual(revoked.exception.status, 401)

        # A successful send is a barrier: none of the rejected sends may precede it.
        self.manual_reply(owner, stream, ids["B"], "return-B", stream_id)

    def manual_reply(self, owner, stream, session_id, request, stream_id):
        owner.send_channel_message("work", "current", session_id=session_id)
        manual = receive(stream)
        self.assertEqual(manual["headers"]["req_id"], request)
        self.assertEqual(manual["body"]["stream"]["id"], stream_id)
        self.assertTrue(manual["body"]["stream"]["finish"])
        self.assertEqual(manual["body"]["stream"]["content"], "current")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    args, test_args = parser.parse_known_args()
    binary = args.binary.resolve(strict=True)
    unittest.main(argv=[sys.argv[0], *test_args], verbosity=2)
