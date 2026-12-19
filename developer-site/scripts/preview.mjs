import { createServer } from 'node:http'
import { readFile } from 'node:fs/promises'
import { extname } from 'node:path'
import { base } from './catalog.mjs'

// VitePress 1.x preview listens on all interfaces. Keep the local review on loopback.
const types = {
  '.html': 'text/html', '.css': 'text/css', '.js': 'text/javascript',
  '.md': 'text/markdown', '.json': 'application/json', '.txt': 'text/plain',
}
const origin = 'http://127.0.0.1:4187'
createServer(async (req, res) => {
  try {
    if (req.headers.host !== '127.0.0.1:4187' || !['GET', 'HEAD'].includes(req.method))
      return res.writeHead(403).end()
    const { pathname } = new URL(req.url, origin)
    if (!pathname.startsWith(base)) return res.writeHead(404).end()
    const path = pathname.slice(base.length) || 'index.html'
    const type = types[extname(path)]
    if (!type || !/^[\w@./-]+$/.test(path) || path.includes('..')) return res.writeHead(404).end()
    const bytes = await readFile('.vitepress/dist/' + path)
    res.writeHead(200, {
      'Content-Type': type + '; charset=utf-8',
      'Cache-Control': 'no-store',
      'X-Content-Type-Options': 'nosniff',
    })
    res.end(bytes)
  } catch {
    res.writeHead(404).end()
  }
}).listen(4187, '127.0.0.1', () => console.log(origin + base))
