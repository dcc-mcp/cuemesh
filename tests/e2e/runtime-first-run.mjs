import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { mkdtemp, mkdir, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";

assert.ok(process.argv[2], "Pass the CueMesh executable path");
const executable = resolve(process.argv[2]);
const fixture = fileURLToPath(new URL("./fixtures/runtime-options.mjs", import.meta.url));
const codexFixture = fileURLToPath(new URL("./fixtures/codex-catalog.mjs", import.meta.url));
const root = await mkdtemp(join(tmpdir(), "cuemesh-runtime-test-"));
const env = { ...process.env, CUEMESH_HOME: root };
for (const key of ["CUEMESH_DATABASE_URL", "CUEMESH_TOKEN", "CUEMESH_DIR"]) delete env[key];

const until = async (fn, label) => {
  for (let attempt = 0; attempt < 200; attempt++) {
    const value = await fn();
    if (value) return value;
    await delay(100);
  }
  assert.fail("Timed out waiting for " + label);
};

const endpointFile = join(root, "run", "cuemesh.endpoint.json");

async function start(args = [], customEnv = env) {
  await rm(endpointFile, { force: true });
  const server = spawn(executable, ["serve", "--bind", "127.0.0.1:0", ...args], {
    cwd: root, env: customEnv, windowsHide: true, stdio: "inherit",
  });
  const exited = new Promise((result) => server.once("exit", result));
  server.on("error", (error) => { throw error; });
  const stop = async () => {
    if (server.exitCode === null) {
      server.kill();
      await exited;
    }
  };
  try {
    const endpoint = await until(async () => {
      if (server.exitCode !== null) assert.fail("CueMesh exited before binding");
      const raw = await readFile(endpointFile, "utf8").catch(() => null);
      const value = raw && JSON.parse(raw);
      return value && value.pid === server.pid && value;
    }, "isolated service");
    const request = async (path, method = "GET", body, options = {}) => {
      const response = await fetch("http://" + endpoint.bind + "/api/v1" + path, {
        method, headers: { "Content-Type": "application/json", ...options.headers },
        body: body === undefined ? undefined : JSON.stringify(body),
      });
      const data = await response.json();
      assert.equal(response.status, options.status ?? (method === "POST" ? 201 : 200), JSON.stringify(data));
      return { data, etag: response.headers.get("etag") };
    };
    return { request, stop };
  } catch (error) {
    await stop();
    throw error;
  }
}

const cleanPath = { ...env, PATH: "", Path: "" };
let service = await start([], cleanPath);
try {
  const { data: catalog } = await service.request("/runtimes");
  assert.equal(catalog.execution_host, "service");
  assert.equal(catalog.default_agent_id, null);
  assert.deepEqual(catalog.local_discovery.runtimes.map((runtime) => runtime.availability),
    ["missing", "missing", "missing", "missing"]);
  assert.deepEqual(catalog.local_discovery.runtimes.map((runtime) => runtime.id),
    ["claude-code", "codex", "workbuddy", "grok-bot"]);
  const { data: agents } = await service.request("/agents");
  assert.equal(agents.default_agent_id, null);
  // Local availability is reported by the dedicated probe fields, not by the
  // declared capabilities: with an empty PATH every runtime is missing, but the
  // built-in agents still declare ACP support.
  assert.ok(agents.agents.every((agent) => agent.available === false));
  assert.ok(agents.agents.every((agent) => agent.available_pending === false));
  assert.ok(agents.agents.every((agent) => agent.capabilities.acp === "supported"));
  // Chat eligibility is independent of availability: built-in ACP agents stay
  // promptable even when their runtime is missing on this host.
  assert.ok(agents.agents.every((agent) => agent.can_chat === true));
  const { data: runtimes } = await service.request("/runtimes");
  assert.deepEqual(
    agents.agents.map((agent) => agent.available),
    agents.agents.map((agent) => {
      const runtime = runtimes.runtimes.find((item) => item.agent_id === agent.id);
      return runtime.entrypoints.acp.available;
    }),
  );
  await service.request("/sessions", "POST", { agent_id: "claude-code" }, { status: 400 });
  const { etag } = await service.request("/settings/preferences");
  const path = "/settings/preferences";
  await service.request(path, "PATCH", { default_agent_id: "unknown" }, { status: 404, headers: { "If-Match": etag } });
  const newPrefs = await service.request(path, "PATCH", { default_agent_id: "workbuddy" }, { headers: { "If-Match": etag } });
  assert.equal((await service.request("/agents")).data.default_agent_id, "workbuddy");
  await service.request(path, "PATCH", { default_agent_id: null }, { status: 412, headers: { "If-Match": etag } });
  await service.request(path, "PATCH", { default_agent_id: null }, { headers: { "If-Match": newPrefs.etag } });
  assert.equal((await service.request("/agents")).data.default_agent_id, null);
} finally {
  await service.stop();
}

const dir = join(root, "declared");
await mkdir(dir);
const trace = join(root, "catalog-queries");
const codexAgent = (profile) => ({
  id: profile, type: "generic", capabilities: { sessions: "supported", acp: "supported" },
  entrypoints: { acp: { command: [process.execPath, codexFixture, trace, profile],
    protocol: "codex-app-server", cwd: root } },
});
await writeFile(join(dir, "cuemesh.json"), JSON.stringify({
  apiVersion: "cuemesh.dev/v1",
  kind: "Team",
  metadata: { manifest: "runtime-fixture" },
  agents: [{ id: "fixture", type: "generic", capabilities: { sessions: "supported", acp: "supported" },
    entrypoints: { acp: { command: [process.execPath, fixture], cwd: root } } },
    codexAgent("native-one"), codexAgent("native-two")],
}));
const run = async (service, id, content) => {
  const { data: task } = await service.request("/sessions/" + id + "/runs", "POST", { content }, { status: 202 });
  const result = await until(async () => {
    const { data } = await service.request("/runs/" + task.id);
    return ["completed", "failed", "cancelled"].includes(data.status) && data;
  }, "prompt completion");
  assert.equal(result.status, "completed", JSON.stringify(result));
  return task.id;
};
const path = (id) => "/sessions/" + id + "/acp-options";
const selected = async (id) => (await service.request(path(id))).data.configOptions.map((item) => item.currentValue);
const set = (id, configId, value, status = 200) =>
  service.request(path(id), "PUT", { configId, value }, { status });

service = await start(["--dir", dir]);
let first;
try {
  const { data: agents } = await service.request("/agents");
  assert.deepEqual(agents.agents.map((agent) => agent.id), ["fixture", "native-one", "native-two"]);
  assert.equal(agents.default_agent_id, undefined);
  // Declared agents backed by an existing command are available, and the agent
  // list agrees with the runtime list for every entrypoint.
  assert.ok(agents.agents.every((agent) => agent.available === true));
  assert.ok(agents.agents.every((agent) => agent.available_pending === false));
  const { data: declaredRuntimes } = await service.request("/runtimes");
  assert.deepEqual(
    agents.agents.map((agent) => agent.available),
    agents.agents.map((agent) => {
      const runtime = declaredRuntimes.runtimes.find((item) => item.agent_id === agent.id);
      return runtime.entrypoints.acp.available;
    }),
  );
  const open = async (agent_id) => (await service.request("/sessions", "POST", { agent_id })).data.id;
  const nativeFirst = await open("native-one");
  const nativeSecond = await open("native-one");
  const otherConfig = await open("native-two");
  assert.deepEqual(await Promise.all([selected(nativeFirst), selected(nativeSecond)]),
    [["native-one0", "low"], ["native-one0", "low"]]);
  await set(nativeFirst, "model", "native-one1");
  assert.deepEqual(await selected(nativeSecond), ["native-one0", "low"]);
  assert.deepEqual(await selected(otherConfig), ["native-two0", "low"]);
  assert.equal(await readFile(trace, "utf8"), "native-one\nnative-two\n");

  first = (await service.request("/sessions", "POST", { agent_id: "fixture" })).data.id;
  const second = (await service.request("/sessions", "POST", { agent_id: "fixture" })).data.id;
  assert.deepEqual(await selected(first), ["alpha", "normal"]);
  assert.deepEqual(await selected(second), ["alpha", "normal"]);
  await set(first, "model", "beta");
  await set(first, "thought_level", "high");
  await set(first, "model", "unadvertised", 400);
  assert.deepEqual(await selected(first), ["beta", "high"]);
  assert.deepEqual(await selected(second), ["alpha", "normal"]);
  await run(service, first, "first-message");
  const { data: pending } = await service.request("/sessions/" + first + "/runs", "POST",
    { content: "slow-message" }, { status: 202 });
  await until(async () => {
    const { data: { events } } = await service.request("/sessions/" + first + "/events.json?after=-1");
    return events.some((event) => event.event_type === "prompt.options.accepted" && event.data.run_id === pending.id);
  }, "the active run reading its ACP options");
  assert.deepEqual(await selected(first), ["beta", "high"]);
  assert.equal((await service.request("/runs/" + pending.id)).data.status, "running");
  await set(first, "model", "alpha", 400);
  await until(async () => {
    const { data } = await service.request("/runs/" + pending.id);
    return data.status === "completed";
  }, "the active run finishing");
  await run(service, second, "second-message");
} finally {
  await service.stop();
}

service = await start(["--dir", dir]);
try {
  assert.deepEqual(await selected(first), ["beta", "high"]);
  const task = await run(service, first, "message after restart");
  const route = "/sessions/" + first;
  const { data: { messages } } = await service.request(route + "/messages");
  assert.ok(messages.filter((item) => item.role === "assistant").every((item) => item.content.startsWith("fixture:beta:high")));
  assert.equal(messages.at(-1).content, "fixture:beta:high:history");
  const { data: { events } } = await service.request(route + "/events.json?after=-1");
  assert.ok(events.some((event) => event.event_type === "prompt.options.accepted" && event.data.run_id === task
    && event.data.model === "beta" && event.data.effort === "high"));
  assert.ok(!JSON.stringify(events).includes("PRIVATE_OTHER_SESSION"));
} finally {
  await service.stop();
}
console.log("First-run no-runtime handling, explicit preference CAS, ACP options, restart and session isolation passed.");
