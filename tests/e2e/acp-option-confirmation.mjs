import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { mkdtemp, readFile, writeFile, rm, chmod } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve, relative, isAbsolute } from 'node:path';
import { fileURLToPath } from 'node:url';
import { setTimeout as delay } from 'node:timers/promises';

assert(process.argv[2], 'Pass the CueMesh executable');
const executable = resolve(process.argv[2]);
const fixture = fileURLToPath(new URL('./fixtures/option-confirmation.mjs', import.meta.url));
const root = await mkdtemp(join(tmpdir(), 'cuemesh-option-confirmation-'));
const scope = relative(tmpdir(), root);
assert(scope && !isAbsolute(scope) && !scope.startsWith('..'));
const trace = join(root, 'default-replay.jsonl');
const shim = join(root, process.platform === 'win32' ? 'codebuddy.cmd' : 'codebuddy');
const quote = (value) => "'" + value.replaceAll("'", "'\\''") + "'";
await writeFile(shim, process.platform === 'win32'
  ? `@"${process.execPath}" "${fixture}" %*\r\n`
  : `#!/bin/sh\nexec ${quote(process.execPath)} ${quote(fixture)} "$@"\n`);
if (process.platform !== 'win32') await chmod(shim, 0o700);
const scenarios = ['canonical', 'missing', 'foreign', 'unscoped', 'conflict', 'unknown', 'error',
  'malformed', 'wrong-category', 'wrong-id', 'concrete-mismatch', 'stale', 'model'];
const agents = scenarios.map((scenario) => ({ id: scenario, type: 'workbuddy',
  entrypoints: { acp: { command: [shim, scenario, ...(scenario === 'canonical' ? [trace] : [])], cwd: root } },
  capabilities: { sessions: 'supported', acp: 'supported' } }));
agents.push({ id: 'generic', type: 'generic', capabilities: { sessions: 'supported', acp: 'supported' },
  entrypoints: { acp: { command: [process.execPath, fixture, 'canonical'], cwd: root } } });
await writeFile(join(root, 'cuemesh.json'), JSON.stringify({ apiVersion: 'cuemesh.dev/v1', kind: 'Team', agents }));
const env = Object.fromEntries(Object.entries(process.env).filter(([key]) => !key.toUpperCase().startsWith('CUEMESH_')));
env.CUEMESH_HOME = root;
const endpointFile = join(root, 'run', 'cuemesh.endpoint.json');

async function start() {
  await rm(endpointFile, { force: true });
  const child = spawn(executable, ['serve', '--dir', root, '--bind', '127.0.0.1:0'], {
    cwd: root, env, windowsHide: true, stdio: 'ignore',
  });
  const exited = new Promise((done) => child.once('exit', done));
  let endpoint;
  try {
    for (let i = 0; i < 100; i++) {
      endpoint = await readFile(endpointFile, 'utf8').then(JSON.parse).catch(() => null);
      if (endpoint?.pid === child.pid) break;
      if (child.exitCode !== null) assert.fail('Isolated service exited');
      await delay(100);
    }
    assert.equal(endpoint?.pid, child.pid);
  } catch (error) {
    child.kill();
    await exited;
    throw error;
  }
  return {
    async request(path, method = 'GET', body, status = 200) {
      const response = await fetch('http://' + endpoint.bind + '/api/v1' + path, {
        method, headers: { 'Content-Type': 'application/json', 'Connection': 'close' },
        body: body === undefined ? undefined : JSON.stringify(body), signal: AbortSignal.timeout(15_000),
      });
      const data = await response.json();
      assert.equal(response.status, status,
        `${method} ${path.split('/').at(-1)} expected ${status}, received ${response.status}`);
      return data;
    },
    async stop() {
      if (child.exitCode === null) { child.kill(); await exited; }
    },
  };
}

let service;
try {
  service = await start();
  const open = async (agent) => (await service.request('/sessions', 'POST', { agent_id: agent }, 201)).id;
  const path = (session) => '/sessions/' + session + '/acp-options';
  const set = (session, value, status = 200) => service.request(path(session), 'PUT', { configId: 'thinking', value }, status);
  const first = await open('canonical');
  await service.request(path(first));
  assert.equal((await set(first, 'enabled')).configOptions[0].currentValue, 'high');
  for (const scenario of scenarios.filter((name) => name !== 'canonical')) {
    const id = await open(scenario);
    await service.request(path(id));
    if (scenario === 'stale') await set(id, 'high');
    await set(id, scenario === 'concrete-mismatch' ? 'disabled' : 'enabled', 400);
  }
  const generic = await open('generic');
  await service.request(path(generic));
  await set(generic, 'enabled', 400);
  await set(first, 'unadvertised', 400);
  await service.stop();
  service = await start();
  assert.equal((await service.request(path(first))).configOptions[0].currentValue, 'high');
  const replay = (await readFile(trace, 'utf8')).trim().split('\n').map(JSON.parse);
  assert.deepEqual(replay, [{ default_request: true }, { default_request: true }]);
  console.log('PASS: normalized CodeBuddy option, strict rejection guards and default-intent replay after restart.');
} finally {
  await service?.stop();
  await rm(root, { recursive: true, force: true, maxRetries: 10, retryDelay: 200 });
}
