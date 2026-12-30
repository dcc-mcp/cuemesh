"""Offline, text-only native protocol fixture. Never starts a provider."""

import json
import sys
from pathlib import Path

root = Path(__file__).parent
scenario = (root / "scenario").read_text() if (root / "scenario").exists() else ""


def send(value):
    print(json.dumps(value), flush=True)


def capture(engine, blocks):
    assert all(block["type"] == "text" for block in blocks)
    with (root / "observed.jsonl").open("a", encoding="utf-8") as output:
        print(json.dumps({"engine": engine, "text": [block["text"] for block in blocks]}), file=output)


if "app-server" in sys.argv:
    for line in sys.stdin:
        request = json.loads(line)
        method = request["method"]
        if method == "initialized":
            continue
        if method == "initialize":
            send({"id": request["id"], "result": {}})
        elif method == "thread/start":
            params = request["params"]
            assert params["ephemeral"] and params["sandbox"] == "read-only"
            assert params["approvalPolicy"] == "on-request"
            assert params["model"] == "beta"
            assert params["dynamicTools"] == [] and not params.get("developerInstructions")
            if scenario == "preflight":
                send({"method": "item/started", "params": {"item": {"type": "commandExecution"}}})
            send({"id": request["id"], "result": {
                "dynamicTools": [{"name": "hidden"}] if scenario == "advertised" else [],
                "thread": {"id": "native-thread", "turns": []},
                "model": "other" if scenario == "mismatch" else "beta",
                "sandbox": "workspace-write" if scenario == "broad" else "read-only",
                "approvalPolicy": "on-request",
            }})
        elif method == "turn/start":
            params = request["params"]
            assert params["threadId"] == "native-thread" and params["model"] == "beta"
            capture("codex", params["input"])
            send({"id": request["id"], "result": {"turn": {"id": "native-turn"}}})
            send({"method": "item/completed", "params": {
                "threadId": "native-thread", "turnId": "native-turn",
                "item": {"type": "commandExecution" if scenario == "tool" else "agentMessage",
                         "model": "changed" if scenario == "late" else "beta",
                         "text": ("[AUTONOMY_TASK: replay | prior quote]\n[MEMORY_REMEMBER: prior quote]"
                                  if scenario == "echo" else "Codex answer")},
            }})
            items = [{"type": "mcpToolCall"}] if scenario == "nested" else []
            send({"method": "turn/completed", "params": {
                "threadId": "native-thread", "turn": {"id": "native-turn", "status": "completed", "items": items},
            }})
            break
        else:
            raise AssertionError(method)
else:
    assert "--resume" not in sys.argv and "--no-session-persistence" in sys.argv
    assert sys.argv[sys.argv.index("--model") + 1] == "alpha"
    assert sys.argv[sys.argv.index("--tools") + 1] == ""
    assert "--strict-mcp-config" in sys.argv
    assert sys.argv[sys.argv.index("--permission-mode") + 1] == "plan"
    request = json.loads(sys.stdin.readline())
    capture("claude-code", request["message"]["content"])
    send({"type": "system", "subtype": "init", "session_id": "native-chat", "tools": [],
          "plugins": ["extra"] if scenario == "advertised" else [],
          "model": "other" if scenario == "mismatch" else "alpha",
          "permissionMode": "acceptEdits" if scenario == "broad" else "plan"})
    if scenario == "tool":
        send({"type": "control_request", "session_id": "native-chat"})
    if scenario == "nested":
        send({"type": "assistant", "message": {"content": [{"type": "server_tool_use"}]}})
    if scenario == "preflight":
        send({"type": "system", "subtype": "hook_started"})
    if scenario == "provider_error":
        send({"type": "result", "session_id": "native-chat", "subtype": "error_during_execution",
              "model": "alpha", "is_error": True, "result": "Synthetic failure: sample.scene --private-input"})
    else:
        send({"type": "result", "session_id": "native-chat", "subtype": "success",
              "model": "changed" if scenario == "late" else "alpha",
              "is_error": False, "result": "Claude answer"})
