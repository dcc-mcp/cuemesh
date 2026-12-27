import assert from "node:assert/strict";
import { execFileSync, spawn, spawnSync } from "node:child_process";
import { createHmac, randomBytes } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";

const root = fileURLToPath(new URL("../../", import.meta.url));
const fixture = fileURLToPath(new URL("./postgres-fixture", import.meta.url));
const engine = process.env.CONTAINER_ENGINE ?? "docker";
const cueImage = process.env.CUEMESH_E2E_IMAGE;
const pgImage = "docker.io/library/postgres@sha256:1a6ab3f5345eb6dbe04a1349529caabdb0ab09293a09590fad07b2246bfa4b54";
assert(["docker", "podman"].includes(engine), "Use Docker or Podman");
assert(cueImage, "Build the CueMesh image and set CUEMESH_E2E_IMAGE");

const runId = "cuemesh-pg-" + randomBytes(6).toString("hex");
const database = runId + "-db";
const appA = runId + "-a";
const appB = runId + "-b";
const replacement = runId + "-replacement";
const bad = runId + "-invalid";
const badPool = runId + "-invalid-pool";
const password = randomBytes(24).toString("hex");
const invalidPassword = randomBytes(24).toString("hex");
const token = randomBytes(24).toString("hex");
const webhookSecret = randomBytes(24).toString("hex");
const auth = { Authorization: "Bearer " + token };
const dsn = (secret, name) => "postgresql://cuemesh:" + secret
  + "@pg:5432/cuemesh?sslmode=disable&options=-c%20search_path%3Dpublic&application_name=" + name;
const owned = [];
let networkCreated = false;

function redact(output) {
  return String(output).replaceAll(password, "[redacted]")
    .replaceAll(invalidPassword, "[redacted]").replaceAll(token, "[redacted]")
    .replaceAll(webhookSecret, "[redacted]");
}

function cli(args) {
  try {
    return execFileSync(engine, args, {
      cwd: root, encoding: "utf8", timeout: 90000, windowsHide: true,
      stdio: ["ignore", "pipe", "pipe"],
      env: process.env,
    }).trim();
  } catch (error) {
    throw new Error(engine + " " + args[0] + " failed: " + redact(error.stderr ?? error.message));
  }
}

function create(name, args) {
  cli(["create", "--name", name, "--network", runId, "--cpus", "1", ...args]);
  owned.push(name);
}

function logs(name) {
  const result = spawnSync(engine, ["logs", name], {
    cwd: root, encoding: "utf8", timeout: 15000, windowsHide: true,
  });
  assert.equal(result.status, 0, "Could not read logs for " + name);
  return result.stdout + result.stderr;
}

async function waitFor(read, ready, label) {
  const until = Date.now() + 50000;
  let value;
  do {
    value = await read();
    if (ready(value)) return value;
    await delay(250);
  } while (Date.now() < until);
  throw new Error(label + " did not become ready: " + redact(JSON.stringify(value)));
}

async function request(base, path, { method = "GET", body, headers, status, timeout = 12000 } = {}) {
  const response = await fetch(base + "/api/v1" + path, {
    method, headers: { ...auth, "Content-Type": "application/json", ...headers },
    body: body === undefined ? undefined : JSON.stringify(body),
    signal: AbortSignal.timeout(timeout),
  });
  const result = response.status === 204 ? null : await response.json();
  assert(status === undefined ? response.ok : response.status === status,
    method + " " + path + ": " + response.status + " " + redact(JSON.stringify(result)));
  return result;
}

function createApp(name, secret, poolSize) {
  create(name, [
    "--memory", "256m", "--pids-limit", "128", "-p", "127.0.0.1::7474",
    "-e", "CUEMESH_TOKEN=" + token, "-e", "CUEMESH_DATABASE_URL=" + dsn(secret, name),
    "-e", "CUEMESH_WEBHOOK_POSTGRES_E2E=" + webhookSecret,
    ...(poolSize === undefined ? [] : ["-e", "CUEMESH_POSTGRES_POOL_SIZE=" + poolSize]),
    "-e", "TOKIO_WORKER_THREADS=2", cueImage,
    "serve", "--mode", "remote", "--bind", "0.0.0.0:7474", "--dir", "/tmp/postgres-fixture",
  ]);
  cli(["cp", fixture, name + ":/tmp/"]);
}

async function readyApp(name) {
  const bind = await waitFor(() => {
    try { return cli(["port", name, "7474/tcp"]); } catch { return null; }
  }, (value) => /^127\.0\.0\.1:\d+$/.test(value), name + " loopback port");
  const base = "http://" + bind;
  await waitFor(async () => {
    try { return await request(base, "/runtime"); } catch { return null; }
  }, (runtime) => runtime?.product === "CueMesh" && runtime?.database === "postgresql", name);
  return base;
}

async function expectStartupFailure(name, errorPattern) {
  cli(["start", name]);
  await waitFor(() => cli(["inspect", "--format", "{{.State.Status}}", name]), (state) => state === "exited", name);
  assert.notEqual(cli(["inspect", "--format", "{{.State.ExitCode}}", name]), "0");
  const failure = logs(name);
  assert(![password, invalidPassword, token].some((secret) => failure.includes(secret)), "Credentials leaked in startup logs");
  assert.match(redact(failure), errorPattern);
}

function countInvocations(name) {
  const output = cli(["exec", name, "sh", "-c",
    'if [ -f "$CUEMESH_HOME/data/postgres-dispatches" ]; then cat "$CUEMESH_HOME/data/postgres-dispatches"; fi']);
  return output ? output.split(/\r?\n/).length : 0;
}

const terminal = (run) => ["completed", "failed", "cancelled"].includes(run.status);
const psql = (sql) => cli(["exec", database, "psql", "-XAt", "--no-password", "-U", "cuemesh", "-d", "cuemesh", "-c", sql]);

function assertSchemaMigrations() {
  assert.equal(psql("SELECT array_agg(version ORDER BY version) FROM cuemesh_schema_migrations"), "{1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18}");
  for (const table of ["usage_details", "handoffs", "steer_inputs", "handoff_returns", "handoff_senders", "steer_receipts", "issue_records", "issue_terms", "issue_approval_links"]) {
    assert.equal(psql("SELECT to_regclass('" + table + "')::text"), table);
  }
}

function backendCount(name, predicate = "true") {
  return Number(psql("SELECT count(*) FROM pg_stat_activity WHERE application_name = '"
    + name + "' AND (" + predicate + ")"));
}

async function checkIndependentReads(base, sessionPath, expected) {
  const lockerName = runId + "-locker";
  const locker = spawn(engine, [
    "exec", "-i", "-e", "PGAPPNAME=" + lockerName, database,
    "psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-U", "cuemesh", "-d", "cuemesh",
  ], { cwd: root, windowsHide: true, timeout: 100000, stdio: ["pipe", "ignore", "inherit"] });
  const lockerClosed = new Promise((resolve) => {
    locker.once("error", resolve);
    locker.once("close", resolve);
  });
  locker.stdin.on("error", () => {});
  locker.stdin.write("BEGIN; LOCK TABLE sessions IN ACCESS EXCLUSIVE MODE;\n");
  let blocked;
  try {
    await waitFor(() => backendCount(lockerName, "state = 'idle in transaction'"), (count) => count === 1, "test table lock");
    blocked = request(base, sessionPath, { timeout: 90000 });
    blocked.catch(() => {});
    const waiting = "wait_event_type = 'Lock' AND query LIKE '%FROM sessions%'";
    await waitFor(() => backendCount(appA, waiting), (count) => count === 1, "blocked session read");
    assert.deepEqual(await request(base, "/tasks"), { tasks: [] });
    assert.equal(backendCount(appA, waiting), 1);
    assert.equal(backendCount(appA), 2);
  } finally {
    locker.stdin.end("ROLLBACK;\n\\q\n");
    await lockerClosed;
  }
  assert.deepEqual(await blocked, expected);
}

async function readyDatabase() {
  await waitFor(() => {
    try {
      return cli(["exec", database, "pg_isready", "-q", "-h", "127.0.0.1", "-U", "cuemesh", "-d", "cuemesh"]);
    } catch { return null; }
  }, (value) => value !== null, "PostgreSQL");
}

// ADR 0007 on PostgreSQL: usage sums must decode (SUM(bigint) is NUMERIC there).
async function checkGoal(a, b) {
  const session = await request(a, "/sessions", { method: "POST", body: { agent_id: "fixture" } });
  const runAfter = new Date(Date.now() + 3600000).toISOString();
  const root = await request(a, "/sessions/" + session.id + "/runs", {
    method: "POST", status: 202,
    body: { content: "bounded", run_after: runAfter, goal: { max_runs: 2, max_total_tokens: 1000 } },
  });
  const view = await request(b, "/runs/" + root.id + "/goal");
  assert.deepEqual(view.used, { runs: 0, total_tokens: 0, cost_micros: 0 });
  assert.deepEqual(view.remaining, { runs: 2, total_tokens: 1000, cost_micros: null });
  await request(a, "/runs/" + root.id + "/cancel", { method: "POST" });
}

async function checkWork(a, b) {
  const workspace = "/workspaces/postgres-fixture";
  await request(a, workspace, { method: "PUT", body: { name: "PostgreSQL fixture" } });
  const { id } = await request(b, workspace + "/triggers", {
    method: "POST", status: 201,
    body: { source: "plane", event_type: "workitem.created", secret_env: "CUEMESH_WEBHOOK_POSTGRES_E2E" },
  });
  const body = { event_id: "pg-delivery", event_type: "workitem.created", external_id: "PG-1", title: "Test the delivery receipt" };
  const at = String(Math.floor(Date.now() / 1000));
  const signature = createHmac("sha256", webhookSecret).update(at + "." + JSON.stringify(body)).digest("hex");
  const delivery = {
    method: "POST", status: 202, body,
    headers: { "x-cuemesh-timestamp": at, "x-cuemesh-signature": "sha256=" + signature },
  };
  const ingress = "/work/ingress/" + id;
  const [initial, duplicate] = await Promise.all([request(a, ingress, delivery), request(b, ingress, delivery)]);
  assert.deepEqual(duplicate, initial);
  assert.equal(initial.run_id, null);
  const item = workspace + "/work-items/" + initial.item_id;
  const before = await request(a, item);
  const ready = await request(b, item, { method: "PATCH", body: { revision: before.revision, status: "ready" } });
  assert.equal(ready.status, "ready");
  await request(a, item, { method: "PATCH", status: 412, body: { revision: before.revision, status: "ready" } });
  const payload = Buffer.from([0, 255, 7, 128]).toString("base64");
  const artifact = await request(b, item + "/artifacts", {
    method: "POST", status: 201, body: { name: "fixture.bin", data: payload },
  });
  const version = item + "/artifacts/" + artifact.artifact_id + "/versions/1";
  assert.equal((await request(a, version)).data, payload);
  return { item, version, payload };
}

async function checkIssues(base) {
  const description = Array.from({ length: 16_384 }, (_, index) =>
    String.fromCharCode(97 + ((index * 31 + Math.floor(index / 7)) % 26))).join("");
  const created = await request(base, "/issues", {
    method: "POST",
    status: 201,
    body: {
      title: "PostgreSQL indexed issue",
      description,
      external_binding: {
        tracker_id: "jira",
        driver: "generic",
        external_id: "JIRA-402",
        external_key: "402",
        sync_direction: "bidirectional",
        sync_state: "synced",
      },
    },
  });
  assert.equal(created.issue.title, "PostgreSQL indexed issue");
  for (const term of ["JIRA-402", "402"]) {
    const result = await request(base, "/issues?q=" + encodeURIComponent(term));
    assert(result.items.some((item) => item.id === created.issue.id), "missing external search term " + term);
  }
  console.log("PostgreSQL issue write and external ID/key search passed");
}

try {
  cli(["network", "create", runId]);
  networkCreated = true;
  create(database, [
    "--network-alias", "pg", "--memory", "256m", "--pids-limit", "128",
    "-e", "POSTGRES_USER=cuemesh", "-e", "POSTGRES_DB=cuemesh",
    "-e", "POSTGRES_PASSWORD=" + password, pgImage,
  ]);
  cli(["start", database]);
  await readyDatabase();

  createApp(bad, invalidPassword);
  await expectStartupFailure(bad, /PostgreSQL connection failed/);
  createApp(badPool, password, 33);
  await expectStartupFailure(badPool, /PostgreSQL pool size must be between 1 and 32/);

  createApp(appA, password, 2);
  createApp(appB, password);
  cli(["start", appA, appB]);
  const [a, b] = await Promise.all([readyApp(appA), readyApp(appB)]);
  assertSchemaMigrations();
  assert.equal(backendCount(appA), 2);
  assert.equal(backendCount(appB), 4);
  console.log("Two CueMesh instances are ready on the migrated PostgreSQL schema");

  const session = await request(a, "/sessions", { method: "POST", body: { agent_id: "fixture" } });
  const selected = await request(b, "/sessions/" + session.id);
  assert.equal(selected.id, session.id);
  const sessionPath = "/sessions/" + session.id;
  await checkIndependentReads(a, sessionPath, selected);
  console.log("Configured and default pool sizes verified; a blocked session read left room for an independent task read");
  const prompt = {
    method: "POST", body: { content: "postgres duplicate fixture" },
    headers: { "Idempotency-Key": "same-pg-request" },
  };
  const [first, duplicate] = await Promise.all([request(a, sessionPath + "/runs", prompt), request(b, sessionPath + "/runs", prompt)]);
  assert.equal(first.id, duplicate.id);
  const completed = await waitFor(() => request(b, "/runs/" + first.id), terminal, "duplicate run");
  assert.equal(completed.status, "completed", JSON.stringify(completed));
  assert.equal(countInvocations(appA) + countInvocations(appB), 1);

  const due = new Date(Date.now() + 4500).toISOString();
  const scheduled = await request(a, "/tasks", {
    method: "POST",
    body: { agent_id: "fixture", session_id: session.id, prompt: "postgres future fixture", run_after: due, max_attempts: 1 },
  });
  assert.equal(Date.parse(scheduled.run_after), Date.parse(due));
  assert.equal(scheduled.status, "queued");
  const scheduledResult = await waitFor(() => request(b, "/tasks/" + scheduled.id), terminal, "shared due task");
  assert.equal(scheduledResult.status, "completed", JSON.stringify(scheduledResult));
  assert.equal(scheduledResult.attempts, 1);
  assert.equal(countInvocations(appA) + countInvocations(appB), 2);
  console.log("Duplicate run admission and the shared due task each dispatched one invocation");

  const dropped = psql("SELECT pid FROM pg_stat_activity WHERE application_name = '" + appA + "'")
    .split(/\r?\n/).map(Number);
  assert.equal(dropped.length, 2);
  assert(dropped.every((pid) => Number.isSafeInteger(pid) && pid > 0));
  const terminated = psql("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE pid IN (" + dropped.join(",") + ")");
  assert.deepEqual(terminated.split(/\r?\n/), ["t", "t"]);
  await waitFor(async () => {
    try {
      return await request(a, "/tasks/" + scheduled.id);
    } catch {
      return null;
    }
  }, (task) => task?.status === "completed"
    && backendCount(appA, "pid NOT IN (" + dropped.join(",") + ")") === 2, "replacement database connections");
  assert.equal(countInvocations(appA) + countInvocations(appB), 2);
  console.log("Both ended database sessions were replaced without repeating the task");

  const original = await request(a, sessionPath + "/messages");
  assert(original.messages.some(({ role, content }) => role === "assistant" && content === "postgres-fixture-reply"));
  const events = await request(a, sessionPath + "/events.json?after=-1");
  const sequence = events.events.map(({ seq }) => seq);
  assert(sequence.length > 0 && sequence.every((seq, index) => index === 0 || seq > sequence[index - 1]));
  assert(events.events.some(({ event_type }) => event_type === "prompt.completed"));
  const since = await request(b, sessionPath + "/events.json?after=" + sequence[0]);
  assert.deepEqual(since.events.map(({ seq }) => seq), sequence.slice(1));

  const inbox = await request(b, "/inbox?kind=conversation");
  const conversation = inbox.items.find(({ target }) => target.session_id === session.id);
  assert(conversation, "The run messages must project into Inbox");
  const inboxItem = "/inbox/" + conversation.id;
  const edit = { method: "PATCH", body: { pinned: true }, headers: { "If-Match": '"' + conversation.revision + '"' } };
  const pinned = await request(a, inboxItem, edit);
  assert.equal(pinned.pinned, true);
  await request(b, inboxItem, { ...edit, status: 412 });
  const work = await checkWork(a, b);
  await checkIssues(a);
  await checkGoal(a, b);
  console.log("Inbox, signed webhook deduplication, and Work revision checks passed");

  cli(["stop", appA, appB]);
  cli(["restart", database]);
  await readyDatabase();
  createApp(replacement, password);
  cli(["start", replacement]);
  const restarted = await readyApp(replacement);
  assert.deepEqual(await request(restarted, sessionPath + "/messages"), original);
  assert.deepEqual(await request(restarted, sessionPath + "/events.json?after=-1"), events);
  assert.equal((await request(restarted, "/runs/" + first.id)).status, "completed");
  assert.equal((await request(restarted, "/tasks/" + scheduled.id)).status, "completed");
  assert.equal((await request(restarted, inboxItem)).pinned, true);
  assert.equal((await request(restarted, work.item)).status, "ready");
  assert.equal((await request(restarted, work.version)).data, work.payload);
  assertSchemaMigrations();
  await request(restarted, "/backups", { status: 501 });
  console.log("PASS PostgreSQL startup, migrations, due-task dispatch, run and webhook dedup, Inbox and Work revisions, restart recovery");
} catch (error) {
  console.error(redact(error.stack ?? error));
  process.exitCode = 1;
  for (const name of owned) {
    try { console.error(name + "\n" + redact(logs(name))); } catch { /* best effort */ }
  }
} finally {
  for (const name of owned.reverse()) {
    try { cli(["rm", "--force", "--volumes", name]); } catch { /* exact disposable test resources */ }
  }
  if (networkCreated) {
    try { cli(["network", "rm", runId]); } catch { /* exact disposable test network */ }
  }
}
