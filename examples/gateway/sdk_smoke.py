"""Native SDK smoke test against a disposable CueMesh and local HTTP fixture."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import hashlib
import json
import os
from pathlib import Path
import secrets
import subprocess
import tempfile
import threading
import time

import anthropic
import httpx
import openai
from smoke import HERE, BIN, SUFFIX, FLAGS, port


class Fixture(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        assert body["model"] == "private-model"
        stream = body.get("stream", False)
        data = []
        if self.path == "/v1/messages":
            assert self.headers["x-api-key"] == self.server.secret
            message = dict(id="msg_1", type="message", role="assistant", model="private-model",
                           content=[], stop_reason=None, stop_sequence=None,
                           usage=dict(input_tokens=2, output_tokens=0))
            data = [dict(type="message_start", message=message),
                    dict(type="content_block_start", index=0, content_block=dict(type="text", text="")),
                    dict(type="content_block_delta", index=0, delta=dict(type="text_delta", text="ok")),
                    dict(type="content_block_stop", index=0),
                    dict(type="message_delta", delta=dict(stop_reason="end_turn", stop_sequence=None),
                         usage=dict(output_tokens=1)), dict(type="message_stop")]
            reply = dict(message, content=[dict(type="text", text="ok")], stop_reason="end_turn")
        else:
            assert self.headers["Authorization"] == "Bearer " + self.server.secret
            if self.path == "/v1/responses":
                reply = dict(id="resp_1", object="response", model="private-model", status="completed",
                             output=[dict(type="message", role="assistant", id="msg_1", status="completed",
                                          content=[dict(type="output_text", text="ok", annotations=[])])],
                             usage=dict(input_tokens=2, output_tokens=1, total_tokens=3))
                data = [dict(type="response.output_text.delta", delta="ok", output_index=0,
                             content_index=0, item_id="msg_1", sequence_number=1),
                        dict(type="response.completed", response=reply, sequence_number=2)]
            else:
                assert self.path == "/v1/chat/completions"
                message = dict(role="assistant", content="ok")
                reply = dict(id="chatcmpl_1", model="private-model", object="chat.completion", created=1,
                             choices=[dict(index=0, message=message, finish_reason="stop")],
                             usage=dict(prompt_tokens=2, completion_tokens=1, total_tokens=3))
                data = [dict(reply, object="chat.completion.chunk",
                             choices=[dict(index=0, delta=message, finish_reason="stop")])]
        if stream:
            text = "".join(("event: " + e["type"] + "\n" if "type" in e else "") +
                           "data: " + json.dumps(e) + "\n\n" for e in data)
            if self.path == "/v1/chat/completions":
                text += "data: [DONE]\n\n"
        else:
            text = json.dumps(reply)
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream" if stream else "application/json")
        self.end_headers()
        self.wfile.write(text.encode())


def run(root, server):
    config = json.loads((HERE / "routes.json").read_text())
    app = config["apps"][0]
    key = "cmgw_" + secrets.token_hex(32)
    app["key_sha256"] = hashlib.sha256(key.encode()).hexdigest()
    config["apps"] = [app]
    app["bindings"] = [b for b in app["bindings"] if b["alias"] in ("writer", "assistant")]
    config["connections"] = [c for c in config["connections"] if c["protocol"] in ("openai", "anthropic")]
    for connection in config["connections"]:
        connection.update(origin=f"http://127.0.0.1:{server.server_port}", model="private-model")
    cfg = root / "routes.json"
    cfg.write_text(json.dumps(config))
    manifests = root / "manifests"
    manifests.mkdir()
    (manifests / "cuemesh.yaml").write_text(
        "apiVersion: cuemesh.dev/v1\nkind: Team\nmetadata: { name: sandbox }\nagents: []\n")
    local = f"127.0.0.1:{port()}"
    env = {k: v for k, v in os.environ.items() if not k.upper().startswith("CUEMESH_")}
    env.update(CUEMESH_HOME=str(root / "home"), CUEMESH_GATEWAY_FILE=str(cfg),
               CUEMESH_TOKEN=secrets.token_hex(32), STUDIO_OPENAI=server.secret,
               STUDIO_ANTHROPIC=server.secret)
    proc = subprocess.Popen([str(BIN / ("cuemesh" + SUFFIX)), "serve", "--dir", str(manifests),
                             "--bind", local], env=env, cwd=root, creationflags=FLAGS,
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        base = "http://" + local
        with httpx.Client(trust_env=False, timeout=5) as client:
            for _ in range(100):
                try:
                    client.get(base + "/v1/models")
                    break
                except httpx.ConnectError:
                    time.sleep(.05)
            params = dict(api_key=key, max_retries=0, http_client=client)
            oa = openai.OpenAI(base_url=base + "/v1", **params)
            ant = anthropic.Anthropic(base_url=base, **params)
            assert {m.id for m in oa.models.list()} == {"writer", "assistant"}
            chat = dict(model="writer", messages=[dict(role="user", content="test")])
            assert oa.chat.completions.create(**chat).choices[0].message.content == "ok"
            assert next(iter(oa.chat.completions.create(**chat, stream=True))).choices[0].delta.content == "ok"
            assert oa.responses.create(model="writer", input="test").output_text == "ok"
            events = oa.responses.create(model="writer", input="test", stream=True)
            assert [e.delta for e in events if e.type == "response.output_text.delta"] == ["ok"]
            message = dict(model="assistant", messages=chat["messages"], max_tokens=20)
            assert ant.messages.create(**message).content[0].text == "ok"
            with ant.messages.stream(**message) as stream:
                assert "".join(stream.text_stream) == "ok"
            print("Native SDK JSON + SSE passed", openai.__version__, anthropic.__version__)
    finally:
        proc.terminate()
        proc.wait(timeout=10)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as folder, ThreadingHTTPServer(("127.0.0.1", 0), Fixture) as upstream:
        upstream.secret = secrets.token_hex(32)
        threading.Thread(target=upstream.serve_forever, daemon=True).start()
        run(Path(folder), upstream)
        upstream.shutdown()
