import { createInterface } from "node:readline";
import { setTimeout as delay } from "node:timers/promises";

let model = "alpha";
let effort = "normal";
const sessionId = "test-upstream-id";
const options = () => [
  { id: "model", category: "model", name: "Model", type: "select", currentValue: model,
    options: ["alpha", "beta"].map((value) => ({ value, name: value })) },
  { id: "thought_level", category: "thought_level", name: "Effort", type: "select", currentValue: effort,
    options: ["normal", "high"].map((value) => ({ value, name: value })) },
];
const send = (payload) => process.stdout.write(JSON.stringify({ jsonrpc: "2.0", ...payload }) + "\n");
const update = (id, payload) => send({ method: "session/update", params: { sessionId: id, update: payload } });
for await (const line of createInterface({ input: process.stdin })) {
  const { id, method, params } = JSON.parse(line);
  let result;
  switch (method) {
    case "initialize":
      result = { protocolVersion: 1 };
      break;
    case "session/new":
      result = { sessionId, configOptions: options() };
      break;
    case "session/set_config_option":
      if (params.configId === "model") model = params.value;
      if (params.configId === "thought_level") effort = params.value;
      update("other-session", { sessionUpdate: "config_option_update", configOptions: [] });
      result = { configOptions: options() };
      break;
    case "session/prompt": {
      if (params.prompt.at(-1).text === "slow-message") await delay(1800);
      update("other-session", { sessionUpdate: "config_option_update", configOptions: [] });
      const chunk = (text) => ({ sessionUpdate: "agent_message_chunk", content: { type: "text", text } });
      update("other-session", chunk("PRIVATE_OTHER_SESSION"));
      update(sessionId, chunk("fixture:" + model + ":" + effort + (params.prompt[0].text.includes("first-message") ? ":history" : "")));
      result = { stopReason: "end_turn" };
      break;
    }
    default:
      send({ id, error: { code: -32601, message: "Unknown method" } });
      continue;
  }
  send({ id, result });
}
