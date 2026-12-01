import { appendFileSync } from "node:fs";
import { createInterface } from "node:readline";

const [trace, profile] = process.argv.slice(2);
for await (const line of createInterface({ input: process.stdin })) {
  const { id, method } = JSON.parse(line);
  if (id === undefined) continue;
  let result;
  if (method === "initialize") {
    result = {};
  } else if (method === "model/list") {
    appendFileSync(trace, profile + "\n");
    result = { data: [0, 1].map((index) => ({
      model: profile + index, displayName: profile + index, isDefault: index === 0, hidden: false,
      defaultReasoningEffort: "low", supportedReasoningEfforts: [{ reasoningEffort: "low" }],
    })) };
  } else {
    process.stdout.write(JSON.stringify({ id, error: { code: -32601 } }) + "\n");
    continue;
  }
  process.stdout.write(JSON.stringify({ id, result }) + "\n");
}
