import assert from 'node:assert/strict'
import { createHash, randomBytes } from 'node:crypto'
import { readFileSync, readdirSync, lstatSync } from 'node:fs'
import { once } from 'node:events'
import { parse } from 'parse5'
import Ajv from 'ajv'
import MiniSearch from 'minisearch'
import { base, pages, samples } from './catalog.mjs'
import { api } from './openapi.mjs'
import { echoServer } from './echo.mjs'

const dist = '.vitepress/dist/'
const read = path => readFileSync(dist + path, 'utf8')
const json = path => JSON.parse(read(path))
const files = readdirSync(dist, { recursive: true }).map(s => s.replaceAll('\\', '/'))
const manifest = json('manifest.json')
const published = new Set(['manifest.json', 'llms.txt', 'hashmap.json', 'vp-icons.css', '.nojekyll', '404.html'])
assert.deepEqual(manifest.guides.map(e => e.path), pages.map(([id]) => 'markdown/' + id + '.md'))
for (const entry of [...manifest.guides, ...manifest.downloads]) {
  published.add(entry.path)
  assert(read('llms.txt').includes('](' + entry.path + ')'))
  assert.equal(createHash('sha256').update(readFileSync(dist + entry.path)).digest('hex'), entry.sha256)
}
for (const [id] of pages) published.add(id + '.html')
for (const file of published) assert(files.includes(file), 'Missing ' + file)
for (const file of files) {
  const stat = lstatSync(dist + file)
  assert(!stat.isSymbolicLink())
  if (stat.isDirectory()) continue
  assert(published.has(file) || /^assets\/[\w@./-]+\.(js|css)$/.test(file), 'Unexpected output ' + file)
  assert(!/Draft preview\. Source pending|cmgw_[\w-]{32,}|-----BEGIN [\w ]*PRIVATE KEY-----|ghp_\w{36}/.test(read(file)), 'Review ' + file)
}
const anchors = new Map()
const refs = []
const chunk = files.find(f => f.startsWith('assets/chunks/@localSearchIndex') && f.endsWith('.js'))
assert(chunk, 'No local search index')
const { default: serialized } = await import('../' + dist + chunk)
const search = MiniSearch.loadJSON(serialized, {
  fields: ['title', 'titles', 'text'], storeFields: ['title', 'titles'],
})
for (const [query, page] of [['ShotGrid', 'connections'], ['plugin', 'plugin'], ['memory', 'memory-providers']]) {
  assert(search.search(query).some(r => r.id.startsWith(base + page + '.html#')), query)
}
for (const id of Object.values(JSON.parse(serialized).documentIds)) refs.push(['index.html', id])
for (const file of files.filter(f => f.endsWith('.html'))) {
  const ids = new Set()
  function inspect(node) {
    for (const { name, value } of node.attrs || []) {
      if (name === 'id') ids.add(value)
      if (name === 'href' || name === 'src') refs.push([file, value])
    }
    node.childNodes?.forEach(inspect)
  }
  inspect(parse(read(file)))
  anchors.set(file, ids)
}
for (const file of ['llms.txt', ...manifest.guides.map(e => e.path)]) {
  for (const [, target] of read(file).matchAll(/\]\(([^\s)]+)\)/g)) refs.push([file, target])
}
for (const [file, ref] of refs) {
  const url = new URL(ref, 'https://site.test' + base + file)
  if (url.origin !== 'https://site.test') continue
  const label = file + ' -> ' + ref
  assert(url.pathname.startsWith(base), label)
  const path = decodeURIComponent(url.pathname.slice(base.length)) || 'index.html'
  assert(files.includes(path), label)
  if (url.hash && anchors.has(path)) assert(anchors.get(path).has(decodeURIComponent(url.hash.slice(1))), label)
}

assert.deepEqual(json('gateway.openapi.json'), api)
const matrix = read('markdown/compatibility.md')
const routes = readFileSync('../crates/cuemesh-server/src/gateway/mod.rs', 'utf8').replace(/\s/g, '')
for (const [path, methods] of Object.entries(api.paths)) {
  const method = Object.keys(methods)[0]
  assert(matrix.includes(method.toUpperCase() + ' ' + path), path)
  assert(routes.includes('"' + path.replace('{issue_ref}', '{issue}') + '",' + method + '(') ||
    routes.includes('"' + path + '",' + method + '('), 'Missing server route ' + path)
}
const registry = json('routes.json')
assert.equal(registry.version, 1)
for (const app of registry.apps) {
  assert(/^([0-9a-f])\1{63}$/.test(app.key_sha256), 'Publish only placeholder key digests')
  assert.equal(new Set(app.bindings.map(b => b.alias)).size, app.bindings.length)
  for (const b of app.bindings) assert.equal(registry.connections.filter(c => c.id === b.connection).length, 1)
}
function binding(workspace, alias, capability, protocol) {
  const b = registry.apps.find(a => a.workspace === workspace).bindings.find(b => b.alias === alias)
  assert(b.capabilities.includes(capability))
  const conn = registry.connections.find(c => c.id === b.connection)
  assert.equal(conn.protocol, protocol)
  assert.match(conn.secret_ref, /^env:\w+$/)
  return conn
}
binding('studio', 'production', 'work.list', 'shotgrid')
binding('studio', 'sample', 'echo.read', 'plugin')
const lan = binding('studio', 'issues', 'work.get', 'multica')
const cloud = binding('cloud', 'issues', 'work.get', 'multica')
for (const field of ['id', 'origin', 'target', 'secret_ref']) assert.notEqual(lan[field], cloud[field])
for (const sample of samples.filter(f => f.endsWith('.json'))) json('examples/' + sample + '.txt')

const validate = new Ajv().compile(json('plugin.schema.json'))
const example = JSON.parse(read('markdown/plugin.md').match(/\n(\{"version":1,"capability":.*\})\n/)[1])
assert(validate(example))
assert(validate({ ...example, capability: 'test.write', idempotency_key: 'a'.repeat(64) }))
assert(!validate({ ...example, idempotency_key: 'invalid' }))
assert(!validate({ ...example, version: 2 }))
const secret = randomBytes(32).toString('hex')
const server = echoServer(secret).listen(0, '127.0.0.1')
await once(server, 'listening')
try {
  const call = (body, key = secret) => fetch('http://127.0.0.1:' + server.address().port + '/v1/invoke', {
    method: 'POST', headers: { Authorization: 'Bearer ' + key, 'Content-Type': 'application/json' },
    body: JSON.stringify(body), signal: AbortSignal.timeout(3000),
  })
  const result = await (await call(example)).json()
  assert(validate(result))
  assert.deepEqual(result, { version: 1, result: { text: 'ready' } })
  assert.equal((await call(example, 'wrong')).status, 401)
  assert.equal((await call({ ...example, capability: 'echo.write' })).status, 400)
  assert.equal((await call({ ...example, scope: 'invalid' })).status, 400)
} finally {
  server.close()
}
console.log('Verified', pages.length, 'guides,', refs.length, 'links and resources,', manifest.downloads.length, 'downloads, search, routes and loopback plugin.')
