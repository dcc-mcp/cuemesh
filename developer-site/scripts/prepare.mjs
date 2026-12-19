import assert from 'node:assert/strict'
import { createHash } from 'node:crypto'
import { mkdirSync, readFileSync, writeFileSync, rmSync, lstatSync } from 'node:fs'
import { posix } from 'node:path'
import { pages, downloads, samples } from './catalog.mjs'
import { api } from './openapi.mjs'

const read = path => readFileSync(path, 'utf8').replaceAll('\r\n', '\n')
const hash = bytes => createHash('sha256').update(bytes).digest('hex')
const tokens = readFileSync('.vitepress/theme/tokens.css')
const pin = JSON.parse(read('artwork.lock.json'))
assert.equal(hash(tokens), pin.sha256['studio/ui/tokens.css'], 'Artwork token digest changed')
assert(!lstatSync('generated', { throwIfNoEntry: false })?.isSymbolicLink())
rmSync('generated', { recursive: true, force: true })
mkdirSync('generated/public/markdown', { recursive: true })
writeFileSync('generated/tokens.css', tokens.toString().replace('[data-dcc-theme="dark"]', ':root.dark'))

const manifest = { version: 1, guides: [], downloads: [] }
const index = ['# CueMesh developers', '', '> App gateway, service adapters and Super Agent. Verify grants at runtime.', '', '## Guides', '']
function publish(group, title, path, bytes) {
  mkdirSync('generated/public/' + posix.dirname(path), { recursive: true })
  writeFileSync('generated/public/' + path, bytes)
  manifest[group].push({ title, path, sha256: hash(bytes) })
  index.push('- [' + title + '](' + path + ')')
}

// Relative links outside the public guide set point back to their repository file.
function links(text, file) {
  return text.replace(/\]\(([^\s)#]+)(#[^)]*)?\)/g, (match, path, anchor = '') => {
    if (/^(https?:|mailto:|\/)/.test(path)) return match
    const target = posix.join(posix.dirname(file), path)
    if (target === 'docs/desktop-integrations.md') return '](./compatibility.md#app-endpoints)'
    if (target === 'examples/super-agent' || target === 'examples/super-agent/browser')
      return '](./contracts.md#client-and-memory-examples)'
    if (samples.includes(target.slice('examples/'.length))) return '](./' + target + '.txt)'
    const page = pages.find(([id, , src]) => target === (src || 'guide') + '/' + id + '.md')
    if (page) return '](./' + page[0] + '.md' + anchor + ')'
    const name = posix.basename(path)
    if (name === 'plugin.py') return '](./plugin.py.txt)'
    if (downloads.includes(name) || ['llms.txt', 'manifest.json'].includes(name))
      return '](./' + name + anchor + ')'
    if (file.startsWith('guide/')) return match
    return '](https://github.com/dcc-mcp/cuemesh/' + (path.endsWith('/') ? 'tree' : 'blob') + '/main/' + target + anchor + ')'
  })
}

for (const [id, title, src] of pages) {
  const file = (src || 'guide') + '/' + id + '.md'
  const input = (src ? '../' : '') + file
  const source = read(input)
  const text = links(source, file).replace('<!-- ECHO_SOURCE -->', () => read('scripts/echo.mjs').trim())
  writeFileSync('generated/' + id + '.md', text)
  publish('guides', title, 'markdown/' + id + '.md',
    text.replace(/\]\(\.\/([^()\s]+\.(?:json|py|txt))\)/g, '](../$1)'))
}
index.push('', '## Contracts and examples', '')
publish('downloads', 'Rust client', 'gateway_client.rs.txt', readFileSync('../crates/cuemesh-server/examples/gateway_client.rs'))
for (const name of downloads) {
  const bytes = name === 'gateway.openapi.json'
    ? JSON.stringify(api, null, 2) + '\n'
    : readFileSync('../examples/gateway/' + name)
  publish('downloads', name, name === 'plugin.py' ? 'plugin.py.txt' : name, bytes)
}
for (const sample of samples)
  publish('downloads', sample, 'examples/' + sample + '.txt', readFileSync('../examples/' + sample))
writeFileSync('generated/public/manifest.json', JSON.stringify(manifest, null, 2) + '\n')
writeFileSync('generated/public/llms.txt', index.join('\n') + '\n')
writeFileSync('generated/public/.nojekyll', '')
