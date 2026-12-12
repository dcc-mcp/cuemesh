import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { chmod, mkdtemp, mkdir, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";

assert.ok(process.argv[2], "Pass the CueMesh executable path");
const executable = resolve(process.argv[2]);
const fixture = fileURLToPath(new URL("./fixtures/runtime-options.mjs", import.meta.url));
const codexFixture = fileURLToPath(new URL("./fixtures/codex-catalog.mjs", import.meta.url));
const acpProbeFixture = fileURLToPath(new URL("./fixtures/acp-probe.mjs", import.meta.url));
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
  const expectedIds = [
    "claude-code", "codex", "workbuddy", "grok-bot",
    "cursor", "opencode", "gemini-cli", "github-copilot",
    "qwen-code", "kimi-cli", "goose", "kiro-cli",
    "hermes-agent", "openclaw", "cline", "qoder",
    "auggie", "mistral-vibe", "pi-acp",
  ];
  assert.deepEqual(catalog.local_discovery.runtimes.map((runtime) => runtime.availability),
    Array(expectedIds.length).fill("missing"));
  assert.deepEqual(catalog.local_discovery.runtimes.map((runtime) => runtime.id), expectedIds);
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
  let currentEtag = etag;
  for (const preferred of ["workbuddy", "cursor", "opencode"]) {
    const newPrefs = await service.request(path, "PATCH", { default_agent_id: preferred }, { headers: { "If-Match": currentEtag } });
    assert.equal((await service.request("/agents")).data.default_agent_id, preferred);
    await service.request(path, "PATCH", { default_agent_id: null }, { status: 412, headers: { "If-Match": etag } });
    currentEtag = newPrefs.etag;
  }
  await service.request(path, "PATCH", { default_agent_id: null }, { headers: { "If-Match": currentEtag } });
  assert.equal((await service.request("/agents")).data.default_agent_id, null);
} finally {
  await service.stop();
}

const shimDir = join(root, "shims");
await mkdir(shimDir);
const quote = (value) => "'" + value.replaceAll("'", "'\\''") + "'";
async function writeShim(name, mode) {
  const shim = join(shimDir, process.platform === "win32" ? `${name}.cmd` : name);
  await writeFile(
    shim,
    process.platform === "win32"
      ? `@"${process.execPath}" "${acpProbeFixture}" ${mode} %*\r\n`
      : `#!/bin/sh\nexec ${quote(process.execPath)} ${quote(acpProbeFixture)} ${mode} "$@"\n`,
  );
  if (process.platform !== "win32") await chmod(shim, 0o700);
}
await writeShim("agent", "auth-required");
await writeShim("gemini", "auth-required");
await writeShim("opencode", "ready");
const discoveredEnv = { ...env, PATH: shimDir };
if (process.platform === "win32") discoveredEnv.Path = shimDir;
service = await start([], discoveredEnv);
try {
  const catalog = await until(async () => {
    const { data } = await service.request("/runtimes");
    return !data.discovery_pending && data;
  }, "Cursor, Gemini and OpenCode discovery");
  const byId = Object.fromEntries(catalog.local_discovery.runtimes.map((runtime) => [runtime.id, runtime]));
  assert.equal(byId.cursor.installed, true);
  assert.equal(byId.cursor.availability, "needs_login");
  assert.equal(byId["gemini-cli"].installed, true);
  assert.equal(byId["gemini-cli"].availability, "needs_login");
  assert.equal(byId.opencode.installed, true);
  assert.equal(byId.opencode.availability, "available");
  assert.equal(catalog.default_agent_id, "opencode");
  assert.ok(catalog.installed_commands.some((item) => item.id === "cursor" && item.command === "cursor-agent"));
  assert.ok(catalog.installed_commands.some((item) => item.id === "gemini-cli" && item.command === "gemini"));
  assert.ok(catalog.installed_commands.some((item) => item.id === "opencode" && item.command === "opencode"));
  const { data: refreshed } = await service.request("/runtimes?refresh=true");
  assert.equal(refreshed.local_discovery.runtimes.length, 19);
  const settled = await until(async () => {
    const { data } = await service.request("/runtimes");
    return !data.discovery_pending && data;
  }, "explicit ?refresh=true discovery completion");
  assert.equal(settled.default_agent_id, "opencode");
  const { data: agents } = await service.request("/agents");
  assert.equal(agents.default_agent_id, "opencode");
  assert.equal(agents.agents.find((item) => item.id === "cursor").available, false);
  assert.equal(agents.agents.find((item) => item.id === "opencode").available, true);
  assert.equal(agents.agents.find((item) => item.id === "opencode").capabilities.acp, "supported");
  const session = (await service.request("/sessions", "POST", { agent_id: "opencode" })).data.id;
  const initialOptions = (await service.request(`/sessions/${session}/acp-options`)).data.configOptions;
  assert.deepEqual(initialOptions.map((item) => item.currentValue), ["opencode/default-model", "build"]);
  const updatedModel = (await service.request(`/sessions/${session}/acp-options`, "PUT",
    { configId: "model", value: "opencode/test-model" })).data.configOptions;
  assert.deepEqual(updatedModel.map((item) => item.currentValue), ["opencode/test-model", "build"]);
  const updatedMode = (await service.request(`/sessions/${session}/acp-options`, "PUT",
    { configId: "mode", value: "plan" })).data.configOptions;
  assert.deepEqual(updatedMode.map((item) => item.currentValue), ["opencode/test-model", "plan"]);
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
    { id: "legacy-acp", type: "generic", capabilities: { sessions: "supported", acp: "supported" },
      entrypoints: { acp: { command: [process.execPath, acpProbeFixture, "legacy-options"], cwd: root } } },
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
  assert.deepEqual(agents.agents.map((agent) => agent.id), ["fixture", "legacy-acp", "native-one", "native-two"]);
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

  const legacySession = await open("legacy-acp");
  assert.deepEqual(await selected(legacySession), ["opencode/default-model", "build"]);
  await set(legacySession, "model", "opencode/test-model");
  await set(legacySession, "mode", "plan");
  assert.deepEqual(await selected(legacySession), ["opencode/test-model", "plan"]);
  await run(service, legacySession, "legacy-message");
  const { data: { messages: legacyMessages } } = await service.request(`/sessions/${legacySession}/messages`);
  assert.equal(legacyMessages.at(-1).content, "legacy:opencode/test-model:plan:allow-always-id");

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
  await rm(root, { recursive: true, force: true, maxRetries: 10, retryDelay: 200 });
}
console.log("First-run no-runtime handling, 19-runtime discovery, explicit preference CAS, ACP options, restart and session isolation passed.");
