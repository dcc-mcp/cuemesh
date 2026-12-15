import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { createHash, randomBytes } from "node:crypto";
import { readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { chromium } from "playwright";
import { workFlow } from "./work-flow.mjs";

const here = fileURLToPath(new URL("./", import.meta.url));
const root = fileURLToPath(new URL("../../", import.meta.url));
const web = join(root, "web", "chat");
const engine = process.env.CONTAINER_ENGINE ?? "docker";
assert(["docker", "podman"].includes(engine));
const project = `cuemesh-e2e-${randomBytes(6).toString("hex")}`;
const fixtureImage = `${project}-fixture`;
const serverImage = process.env.CUEMESH_E2E_IMAGE ?? `${project}-server`;
const token = randomBytes(32).toString("hex");
const workSecret = randomBytes(32).toString("hex");
const containers = [];
const common = ["--network", project, "--cap-drop", "ALL", "--security-opt", "no-new-privileges"];

function cli(args, options) {
  try {
    return (execFileSync(engine, args, {
      cwd: root, encoding: "utf8", windowsHide: true, stdio: ["ignore", "pipe", "pipe"], ...options,
    }) ?? "").trim();
  } catch (error) {
    const details = String(error.stderr || error.code || "unknown failure")
      .replaceAll(token, "[redacted]").replaceAll(workSecret, "[redacted]").trim();
    throw new Error(engine + " " + args[0] + " failed (" + error.status + "): " + details);
  }
}

function cleanup(args) {
  try { cli(args); } catch { /* Only this run's resources are targeted. */ }
}

function create(role, port, args) {
  const name = `${project}-${role}`;
  containers.push(name);
  cli(["create", "--name", name, "--network-alias", role, ...common,
    "--publish", `127.0.0.1::${port}`, ...args]);
  return name;
}

async function ready(name, port, route, headers) {
  cli(["start", name]);
  const address = cli(["port", name, `${port}/tcp`]);
  assert.match(address, /^127\.0\.0\.1:\d+$/);
  const base = `http://${address}`;
  for (let attempt = 0; attempt < 80; attempt++) {
    try {
      const response = await fetch(base + route, {headers, signal: AbortSignal.timeout(1000)});
      if (response.ok) return base;
    } catch { /* Service is still starting. */ }
    await delay(250);
  }
  throw new Error(`${name} did not become ready`);
}

async function json(base, path, {method = "GET", body, headers, status} = {}) {
  const response = await fetch(base + path, {
    method, headers: {"Content-Type": "application/json", ...headers}, signal: AbortSignal.timeout(10000),
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  const data = response.status === 204 ? null : await response.json();
  assert(status === undefined ? response.ok : response.status === status,
    `${method} ${path}: HTTP ${response.status} ${JSON.stringify(data)}`);
  return data;
}

async function waitFor(read, done) {
  for (let attempt = 0; attempt < 100; attempt++) {
    const value = await read();
    if (done(value)) return value;
    await delay(200);
  }
  throw new Error("CueMesh did not reach the expected state");
}

async function streamEvents(base, path, headers, cursor, count) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), 10000);
  try {
    const response = await fetch(base + path, {
      headers: {...headers, "Last-Event-ID": String(cursor)}, signal: controller.signal,
    });
    assert.equal(response.status, 200);
    assert.match(response.headers.get("content-type"), /^text\/event-stream/);
    const reader = response.body.getReader();
    let buffer = "";
    const decoder = new TextDecoder();
    const events = [];
    while (events.length < count) {
      const {value, done} = await reader.read();
      if (done) throw new Error("Event stream closed before replay delivered an event");
      buffer = (buffer + decoder.decode(value, {stream: true})).replaceAll("\r\n", "\n");
      let separator;
      while (events.length < count && (separator = buffer.indexOf("\n\n")) !== -1) {
        const frame = buffer.slice(0, separator);
        buffer = buffer.slice(separator + 2);
        const eventId = /^id: (\d+)$/m.exec(frame);
        if (eventId) events.push(Number(eventId[1]));
      }
    }
    return events;
  } finally {
    clearTimeout(timer);
    controller.abort();
  }
}

const digest = (text) => createHash("sha256").update(text.replaceAll("\r\n", "\n")).digest("hex");
let browser;
let vite;
let networkCreated = false;
try {
  const lock = JSON.parse(await readFile(join(here, "fixture-lock.json"), "utf8"));
  for (const [file, sha] of Object.entries(lock.sha256)) {
    assert.equal(digest(await readFile(join(here, "fixtures", file), "utf8")), sha, file);
  }
  if (!process.env.CUEMESH_E2E_IMAGE) {
    cli(["build", "--tag", serverImage, "--file", "Containerfile", "."], {stdio: "inherit"});
  }
  cli(["build", "--tag", fixtureImage, "--file", join(here, "Containerfile"), here], {stdio: "inherit"});
  cli(["network", "create", project]);
  networkCreated = true;
  const apps = await ready(create("apps", 8090, [fixtureImage, "apps"]), 8090, "/health");
  const dcc = await ready(create("dcc", 8090, [fixtureImage, "dcc"]), 8090, "/health");
  const headers = {Authorization: `Bearer ${token}`};
  const server = create("cuemesh", 7474, ["-e", `CUEMESH_TOKEN=${token}`, "-e", `CUEMESH_WEBHOOK_E2E=${workSecret}`,
    "-e", "CUEMESH_DCC_MCP_URL=http://dcc:8090", "-e", "CUEMESH_WEB_ENABLED=true", serverImage,
    "serve", "--mode", "remote", "--bind", "0.0.0.0:7474", "--dir", "/tmp/fixtures"]);
  cli(["cp", join(here, "fixtures"), `${server}:/tmp/`]);
  let base = await ready(server, 7474, "/api/v1/runtime", headers);
  const api = (path, options) => json(base, `/api/v1${path}`, {headers, ...options});
  const getMessages = (path) => api(`${path}/messages`);

  const catalog = await (await fetch(apps + "/catalog")).text();
  assert.equal(digest(catalog), lock.sha256["catalog.json"]);
  const entry = JSON.parse(catalog).servers.find(({server, _meta}) =>
    server.name === lock.id && server.version === lock.version
    && _meta["io.modelcontextprotocol.registry/official"].status === "active");
  assert.deepEqual(entry?.server.remotes, [{type: "streamable-http", url: "http://apps:8090/mcp"}]);
  const appRoute = new URL(entry.server.remotes[0].url).pathname;

  const studio = "fixture-studio";
  const connection = await api("/connections", {method: "POST", body: {agent_id: studio, plugin_id: "fixture-app"}});
  assert.equal(connection.enabled, true);
  const {id: session} = await api("/sessions", {method: "POST", body: {agent_id: studio}});
  const path = `/sessions/${session}`;
  const {event_cursor: initial} = await getMessages(path);

  process.env.CUEMESH_API_URL = base;
  process.env.CUEMESH_API_TOKEN = token;
  const {createServer} = await import(new URL("../../web/chat/node_modules/vite/dist/node/index.js", import.meta.url));
  vite = await createServer({
    root: web,
    server: {
      host: "127.0.0.1", port: 0, hmr: false, watch: null,
      proxy: {"/mcp-fixture": {target: apps, rewrite: () => appRoute}},
    },
  });
  await vite.listen();
  browser = await chromium.launch();
  const packaged = await browser.newPage();
  assert.equal((await packaged.goto(base)).status(), 200);
  await packaged.getByLabel("CueMesh 访问令牌").fill(token);
  await packaged.getByRole("button", {name: "连接", exact: true}).click();
  await packaged.getByText("CueMesh 已连接", {exact: true}).waitFor();
  await packaged.reload();
  await packaged.getByText("CueMesh 已连接", {exact: true}).waitFor();
  await packaged.getByRole("button", {name: "退出登录"}).click();
  await packaged.getByLabel("CueMesh 访问令牌").waitFor();
  await packaged.close();
  const page = await browser.newPage();
  const failures = [];
  page.on("pageerror", (error) => failures.push(error.message));
  assert.equal((await page.goto(`http://127.0.0.1:${vite.httpServer.address().port}/tests/mcp-app-host.html?${new URLSearchParams({session, connection: connection.id})}`)).status(), 200);
  const view = page.frameLocator("iframe").frameLocator('iframe[title="MCP App"]');
  await view.getByText("Ready in sandbox", {exact: true}).waitFor({timeout: 30000});
  await view.getByRole("button", {name: "Call fixture tool"}).click();
  await view.getByText("fixture-app-result", {exact: true}).waitFor();
  assert.deepEqual(failures, []);
  assert.deepEqual(await json(apps, "/counts"), {reads: 1, calls: 1});
  const appMessages = await getMessages(path);
  assert.equal(appMessages.messages.at(-1).content, "fixture-app-result");
  assert.equal(appMessages.messages.at(-1).context.attrs.item, "ui://fixture/echo");
  const eventStream = "/api/v1" + path + "/events";
  const [disconnected] = await streamEvents(base, eventStream, headers, initial, 1);
  assert(disconnected > initial);
  console.log("PASS catalog digest → MCP tool metadata → resources/read → sandbox click → same CueMesh session");

  const {instances} = await api("/dcc/instances");
  assert.equal(instances.length, 1);
  const instance = instances[0].id;
  assert.equal(instances[0].instance_type, "gui");
  const context = await api(`/dcc/context?instance_id=${instance}`);
  assert.equal(context.attrs.instance_type, instances[0].instance_type);
  const run = (content, sourceContext) => api(`${path}/runs`, {
    method: "POST", body: {content, context: sourceContext},
    headers: {...headers, "Idempotency-Key": content}, status: 202,
  });
  async function completed(run) {
    const result = await waitFor(() => api(`/runs/${run.id}`),
      ({status}) => ["completed", "failed", "cancelled"].includes(status));
    assert.equal(result.status, "completed", JSON.stringify(result));
    assert.equal(result.session_id, session);
  }
  const proposal = await run("propose-fixture-cube", context);
  assert.equal((await run("propose-fixture-cube", context)).id, proposal.id);
  await completed(proposal);
  const plan = await api(`${path}/dcc-plan`);
  assert.equal(plan.context.attrs.gateway_session, instance);
  assert.equal(plan.plan.steps[0].name, "FixtureCube");
  assert.equal((await json(dcc, "/counts")).writes, 0);
  const approve = (id) => api(`${path}/dcc-plan`, {
    method: "POST", body: {message_id: plan.message_id, instance_id: id},
  });
  await assert.rejects(approve("wrong-instance"), /HTTP 400/);
  await Promise.all([approve(instance), approve(instance)]);
  const finished = await waitFor(() => api(`${path}/dcc-plan`),
    ({execution}) => ["completed", "failed"].includes(execution?.status));
  assert.equal(finished.execution.status, "completed", JSON.stringify(finished.execution));
  assert.equal(finished.execution.receipts.length, 1);
  assert.equal((await approve(instance)).status, "completed");
  assert.equal((await json(dcc, "/counts")).writes, 1);

  const replay = await api(`${path}/events.json?after=${disconnected}`);
  assert.equal(replay.session_id, session);
  assert(replay.events.some((event) => event.data.run_id === proposal.id && event.event_type === "message.created"));
  const expectedReplay = replay.events.map(({seq}) => seq);
  assert(expectedReplay.every((seq, index) => seq > (expectedReplay[index - 1] ?? disconnected)));
  assert.deepEqual(await streamEvents(base, eventStream, headers, disconnected, expectedReplay.length), expectedReplay);
  const continuation = await run("continue-ci", undefined);
  await completed(continuation);
  assert.equal((await getMessages(path)).messages.at(-1).content, "fixture-history-restored");
  assert.equal((await json(dcc, "/counts")).writes, 1);
  console.log("PASS sidebar submit → Desktop API approval → one simulated DCC write → cursor replay → same-session continuation");
  const work = await workFlow({
    api, waitFor, instance, secret:workSecret, ownerHeaders:headers, counts:()=>json(dcc,"/counts"),
    restart: async () => {
      cli(["stop", server]);
      base = await ready(server, 7474, "/api/v1/runtime", headers);
    },
  });
  await completed(continuation);
  assert.equal((await getMessages(path)).messages.at(-1).content, "fixture-history-restored");
  const evidence = {
    fixture: {id: lock.id, version: lock.version, catalogSha256: lock.sha256["catalog.json"]},
    sandboxToolCalls: 1, simulatedDccWrites: 1, approvalReceipts: 1,
    replayFrom: disconnected, replayThrough: replay.next_after,
    replayedEvents: expectedReplay.length, sameSessionContinuation: true, packagedChatSignIn: true,
    savedConversationAfterRestart: true, work,
  };
  console.log(JSON.stringify(evidence));
  if (process.env.CUEMESH_E2E_EVIDENCE) {
    await writeFile(process.env.CUEMESH_E2E_EVIDENCE, JSON.stringify(evidence, null, 2) + "\n");
  }
} catch (error) {
  for (const name of containers) {
    try { process.stderr.write(cli(["logs", "--tail", "25", name]) + "\n"); } catch { /* Container may not exist. */ }
  }
  throw error;
} finally {
  try {
    await browser?.close();
    await vite?.close();
  } finally {
    for (const name of containers.reverse()) {
      cleanup(["kill", name]);
      cleanup(["rm", "--force", "--volumes", name]);
    }
    if (networkCreated) cleanup(["network", "rm", project]);
    cleanup(["image", "rm", fixtureImage]);
    if (!process.env.CUEMESH_E2E_IMAGE) cleanup(["image", "rm", serverImage]);
  }
}
