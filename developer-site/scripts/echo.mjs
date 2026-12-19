import { createServer } from 'node:http'
import { timingSafeEqual } from 'node:crypto'
import { pathToFileURL } from 'node:url'

export function echoServer(secret) {
  if (!secret || secret.length < 32) throw Error('Set ECHO_SECRET to a random secret')
  const expected = Buffer.from('Bearer ' + secret)
  return createServer(async (req, res) => {
    const reply = (status, value = {}) => {
      res.writeHead(status, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' })
      res.end(JSON.stringify(value))
    }
    if (req.url !== '/v1/invoke' || req.method !== 'POST') return reply(404)
    const auth = Buffer.from(req.headers.authorization ?? '')
    if (auth.length !== expected.length || !timingSafeEqual(auth, expected)) return reply(401)
    const chunks = []
    let size = 0
    try {
      for await (const chunk of req) {
        size += chunk.length
        if (size > 16384) return reply(413)
        chunks.push(chunk)
      }
      const { version, capability, scope, session, input } = JSON.parse(Buffer.concat(chunks))
      if (version !== 1 || capability !== 'echo.read' ||
          typeof scope !== 'string' || !/^[a-f0-9]{64}$/.test(scope) ||
          !(session === null || typeof session === 'string') ||
          !input || typeof input !== 'object' || Array.isArray(input) ||
          Object.keys(input).some(key => key !== 'text') ||
          ('text' in input && typeof input.text !== 'string')) return reply(400)
      reply(200, { version: 1, result: { text: input.text ?? 'ready' } })
    } catch {
      reply(400)
    }
  })
}

if (import.meta.url === pathToFileURL(process.argv[1]).href) {
  echoServer(process.env.ECHO_SECRET).listen(8791, '127.0.0.1')
}
