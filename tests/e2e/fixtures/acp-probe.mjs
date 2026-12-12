import { createInterface } from "node:readline";

const mode = process.argv[2] ?? "ready";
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

const send = (payload) => process.stdout.write(JSON.stringify({ jsonrpc: "2.0", ...payload }) + "\n");

for await (const line of createInterface({ input: process.stdin })) {
  if (!line.trim()) continue;
  const { id, method, params } = JSON.parse(line);
  switch (method) {
    case "initialize":
      send({ id, result: { protocolVersion: 1 } });
      break;
    case "session/new":
      if (mode === "auth-required") {
        send({ id, error: { code: -32000, message: "Authentication required" } });
      } else {
        send({ id, result: { sessionId: "probe-session-1", configOptions: options() } });
      }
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
