"""Minimal deterministic stdio ACP worker for the native archive smoke test."""
import json
import sys

for line in sys.stdin:
    request = json.loads(line)
    method = request["method"]
    if method == "initialize":
        result = {"protocolVersion": 1, "agentCapabilities": {}}
    elif method == "session/new":
        result = {"sessionId": "distribution-fixture"}
    elif method == "session/prompt":
        assert "CueMesh distribution smoke" in json.dumps(request["params"])
        print(json.dumps({
            "jsonrpc": "2.0", "method": "session/update",
            "params": {"sessionId": "distribution-fixture", "update": {
                "sessionUpdate": "agent_message_chunk",
                "content": {"type": "text", "text": "distribution-fixture-reply"},
            }},
        }), flush=True)
        result = {"stopReason": "end_turn"}
    else:
        raise ValueError(method)
    print(json.dumps({"jsonrpc": "2.0", "id": request["id"], "result": result}), flush=True)
