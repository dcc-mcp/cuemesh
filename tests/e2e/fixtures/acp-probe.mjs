import { createInterface } from "node:readline";
import assert from "node:assert/strict";

const mode = process.argv[2] ?? "ready";
const args = process.argv.slice(3);
if (mode === "native-grok") assert.deepEqual(args, ["agent", "stdio"]);
if (mode === "grok-bridge") assert.deepEqual(args, ["--acp"]);
if (mode === "dsh") assert.deepEqual(args, ["--profile", "acp"]);
if (mode === "workbuddy") {
  assert.equal(args[0], "--acp");
  assert.ok(args.includes("--no-session-persistence"));
  assert.ok(args.includes("--strict-mcp-config"));
}
if (["native-grok", "grok-bridge", "workbuddy", "dsh"].includes(mode)) {
  assert.equal(process.env.CUEMESH_OPENMAUSBOT_KEY, undefined);
  assert.ok(!Object.keys(process.env).some(name => /^CUEMESH_ACCOUNT_.*_CUEMESH_OPENMAUSBOT_KEY$/i.test(name)));
}
let model = "opencode/default-model";
let sessionMode = "build";

const options = () => [
  {
    id: "model",
    category: "model",
    name: "Model",
    type: "select",
    currentValue: model,
    options: ["opencode/default-model", "opencode/test-model"].map((value) => ({ value, name: value })),
  },
  {
    id: "mode",
    category: "mode",
    name: "Session Mode",
    type: "select",
    currentValue: sessionMode,
    options: ["build", "plan"].map((value) => ({ value, name: value })),
  },
];

const send = (payload) => {
  const prefix = mode === "legacy-options" ? "\n" : "";
  process.stdout.write(prefix + JSON.stringify({ jsonrpc: "2.0", ...payload }) + "\n");
};

let pendingPrompt = null;

for await (const line of createInterface({ input: process.stdin })) {
  if (!line.trim()) continue;
  const { id, method, params, result } = JSON.parse(line);
  if (!method && id === "perm-1" && pendingPrompt) {
    const chosen = result?.outcome?.optionId ?? "missing";
    send({
      method: "session/update",
      params: {
        sessionId: pendingPrompt.sessionId,
        update: {
          sessionUpdate: "agent_message_chunk",
          content: { type: "text", text: `legacy:${model}:${sessionMode}:${chosen}` },
        },
      },
    });
    send({ id: pendingPrompt.id, result: { stopReason: "end_turn" } });
    pendingPrompt = null;
    continue;
  }
  switch (method) {
    case "initialize":
      send({ id, result: { protocolVersion: 1 } });
      break;
    case "session/new":
      if (mode === "auth-required") {
        send({ id, error: { code: -32000, message: "Authentication required" } });
      } else if (mode === "legacy-options") {
        send({
          id,
          result: {
            sessionId: "probe-session-1",
            models: {
              currentModelId: model,
              availableModels: ["opencode/default-model", "opencode/test-model"]
                .map((modelId) => ({ modelId, name: modelId })),
            },
            modes: {
              currentModeId: sessionMode,
              availableModes: ["build", "plan"].map((modeId) => ({ id: modeId, name: modeId })),
            },
          },
        });
      } else {
        send({ id, result: { sessionId: "probe-session-1", configOptions: options() } });
      }
      break;
    case "session/set_model":
      model = params?.modelId ?? model;
      send({ id, result: {} });
      break;
    case "session/set_mode":
      sessionMode = params?.modeId ?? sessionMode;
      send({
        method: "session/update",
        params: {
          sessionId: params?.sessionId ?? "probe-session-1",
          update: { sessionUpdate: "current_mode_update", currentModeId: sessionMode },
        },
      });
      send({ id, result: {} });
      break;
    case "session/prompt":
      pendingPrompt = { id, sessionId: params?.sessionId ?? "probe-session-1" };
      send({
        id: "perm-1",
        method: "session/request_permission",
        params: {
          sessionId: pendingPrompt.sessionId,
          options: [
            { optionId: "allow-once-id", kind: "allow_once" },
            { optionId: "allow-always-id", kind: "allow_always" },
          ],
        },
      });
      break;
    case "session/set_config_option":
      if (params?.configId === "model") model = params.value;
      if (params?.configId === "mode") sessionMode = params.value;
      send({ id, result: { configOptions: options() } });
      break;
    default:
      send({ id, error: { code: -32601, message: "Unknown method" } });
      break;
  }
}
