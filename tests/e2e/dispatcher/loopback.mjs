import { spawn } from 'node:child_process'
import { randomBytes } from 'node:crypto'
import { once } from 'node:events'
import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises'
import { createServer, request } from 'node:http'
import { join } from 'node:path'
import { setTimeout as sleep } from 'node:timers/promises'
import { fileURLToPath } from 'node:url'

const host = '127.0.0.1'
const base = fileURLToPath(new URL('.', import.meta.url))

// Only these messages can be printed. Never relay server bodies, stderr or paths.
export class ProofError extends Error {}
export function check(ok, label) {
  if (!ok) throw new ProofError(label)
}

export async function until(label, probe) {
  const deadline = performance.now() + 20000
  do {
    const value = await probe()
    if (value) return value
    await sleep(80)
  } while (performance.now() < deadline)
  throw new ProofError('Timeout waiting for ' + label)
}

function manifest(port) {
  return `apiVersion: cuemesh.dev/v1
kind: Team
metadata:
  name: interaction-proof
agents:
  - id: local
    type: model-api
    provider: fixture
    model: fixture
    entrypoints:
      acp:
        delegation_parent: true
        delegation_target: true
      model:
        base_url: http://${host}:${port}/v1
        protocol: chat
        stream: false
        allow_private_base_url: true
    capabilities:
      sessions: supported
`
}

function environment(root, token) {
  const env = {
    CUEMESH_HOME: root, CUEMESH_TOKEN: token, CUEMESH_AUTO_UPGRADE: 'off',
    HOME: root, USERPROFILE: root, LOCALAPPDATA: root, APPDATA: root,
    TMP: root, TEMP: root, TMPDIR: root, PATH: '', TOKIO_WORKER_THREADS: '2',
  }
  if (process.platform === 'win32') {
    env.SystemRoot = process.env.SystemRoot
    env.PATH = join(env.SystemRoot, 'System32')
  }
  return env
}

function call(port, token, path, body) {
  // A direct socket to the owned endpoint. No proxy, redirects or client config.
  return new Promise((resolve, reject) => {
    const req = request({
      hostname: host, port, path: '/api/v1/' + path, agent: false,
      method: body === undefined ? 'GET' : 'POST',
      headers: { Authorization: 'Bearer ' + token, 'Content-Type': 'application/json' },
    }, async res => {
      try {
        check(res.statusCode >= 200 && res.statusCode < 300, 'CueMesh HTTP ' + res.statusCode)
        let data = ''
        for await (const chunk of res.setEncoding('utf8')) data += chunk
        resolve(JSON.parse(data))
      } catch (err) {
        res.destroy()
        reject(err)
      }
    })
    req.on('error', reject)
    req.setTimeout(5000, () => req.destroy(new ProofError('CueMesh HTTP timeout')))
    req.end(JSON.stringify(body))
  })
}

export async function withService(exe, model, demo) {
  const root = await mkdtemp(join(base, '.proof-'))
  const token = randomBytes(32).toString('hex')
  let child, closed, failure, stopped = false
  const fixture = createServer(async (req, res) => {
    try {
      check(req.method === 'POST' && req.url === '/v1/chat/completions', 'Unexpected model route')
      let data = ''
      for await (const chunk of req.setEncoding('utf8')) data += chunk
      const prompt = JSON.parse(data).messages.at(-1).content
      const content = await model(prompt)
      res.writeHead(200, { 'Content-Type': 'application/json' })
      res.end(JSON.stringify({ model: 'fixture', choices: [{ message: { role: 'assistant', content } }] }))
    } catch (err) {
      failure = err instanceof ProofError ? err : new ProofError('Invalid model request')
      res.writeHead(400).end()
    }
  })
  const stop = () => {
    stopped = true
    if (child?.pid && child.exitCode === null && !child.killed) child.kill()
  }
  const health = () => {
    if (failure) throw failure
    check(!stopped, 'Interrupted')
    check(child.exitCode === null && child.signalCode === null, 'CueMesh exited early')
  }
  process.on('SIGINT', stop)
  process.on('SIGTERM', stop)
  try {
    fixture.listen(0, host)
    await once(fixture, 'listening')
    await mkdir(join(root, 'manifests'))
    await mkdir(join(root, 'project'))
    await writeFile(join(root, 'manifests', 'team.cuemesh.yaml'), manifest(fixture.address().port))
    child = spawn(exe, ['serve', '--dir', 'manifests', '--bind', host + ':0',
      '--web-enabled', 'false', '--owner-pid', String(process.pid)],
      { cwd: root, env: environment(root, token), windowsHide: true, stdio: 'ignore' })
    closed = new Promise(resolve => child.once('close', resolve))
    child.on('error', () => { failure = new ProofError('Cannot start CueMesh. Check --exe.') })
    const port = await until('owned endpoint', async () => {
      health()
      const raw = await readFile(join(root, 'run', 'cuemesh.endpoint.json'), 'utf8')
        .catch(err => { if (err.code !== 'ENOENT') throw err })
      if (!raw) return
      const endpoint = JSON.parse(raw)
      check(endpoint.pid === child.pid && /^127\.0\.0\.1:\d+$/.test(endpoint.bind), 'Endpoint mismatch')
      return Number(endpoint.bind.split(':')[1])
    })
    const api = async (path, body) => {
      health()
      const value = await call(port, token, path, body)
      health()
      return value
    }
    await demo(api, join(root, 'project'))
    health()
  } finally {
    stop()
    fixture.close()
    fixture.closeAllConnections()
    if (closed) await closed
    process.off('SIGINT', stop)
    process.off('SIGTERM', stop)
    await rm(root, { recursive: true, force: true, maxRetries: 8, retryDelay: 150 })
  }
}
