"""Loopback only. Supply CueMesh credentials through the process environment."""
import json
import os
import uuid
from http.client import HTTPConnection


def request(path, data=None):
    headers = {"X-CueMesh-Endpoint": os.environ["CUEMESH_ENDPOINT_KEY"]}
    if os.environ.get("CUEMESH_TOKEN"):
        headers["Authorization"] = "Bearer " + os.environ["CUEMESH_TOKEN"]
    if data is not None:
        headers["Content-Type"] = "application/json"
    client = HTTPConnection("127.0.0.1", 7474, timeout=70)
    try:
        client.request("POST" if data is not None else "GET",
                       "/api/v1/super-agent/" + path,
                       json.dumps(data) if data is not None else None, headers)
        response = client.getresponse()
        if response.status != 200:
            raise RuntimeError(f"CueMesh HTTP {response.status}")
        return json.load(response)
    finally:
        client.close()


def turn(kind, **fields):
    return request("turns", {"event_id": uuid.uuid4().hex,
                             "action": {"kind": kind, **fields}})


def events(after=-1):
    return request(f"events?after={after}")
