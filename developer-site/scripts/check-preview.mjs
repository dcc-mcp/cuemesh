import assert from 'node:assert/strict'
import { readdirSync, readFileSync, statSync } from 'node:fs'
import { base } from './catalog.mjs'

const dist = '.vitepress/dist/'
const root = 'http://127.0.0.1:4187'
const request = path => fetch(root + path, { redirect: 'error', signal: AbortSignal.timeout(5000) })
let count = 0
for (const file of readdirSync(dist, { recursive: true })) {
  if (!statSync(dist + file).isFile() || file === '.nojekyll') continue
  const path = file === 'index.html' ? '' : file.replaceAll('\\', '/')
  const res = await request(base + path)
  assert.equal(res.status, 200, file)
  assert(readFileSync(dist + file).equals(Buffer.from(await res.arrayBuffer())), file)
  count++
}
for (const path of ['/', '/cuemesh/../package.json', '/cuemesh/missing.html']) {
  assert.equal((await request(path)).status, 404)
}
console.log('Local HTTP preview matches', count, 'static files under', base)
