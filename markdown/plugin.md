# Write a service plugin

This read-only plugin receives a scoped request from CueMesh, checks the operation and returns a small JSON result. It runs in a separate Node.js 22 process with no dependency installation. It does not contact a vendor.

## Understand the wire format

The app calls `POST /v1/services/demo/echo.read` with `{}`. CueMesh selects a connection and sends `POST /v1/invoke` using a separate bearer credential. A request with no conversation pin looks like this.

```json
{"version":1,"capability":"echo.read","scope":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef","session":null,"input":{}}
```

Reply with HTTP 200 and `{"version":1,"result":{"text":"ready"}}`. The app receives `{"text":"ready"}`. Treat `scope` as an opaque partition key and `session` as a conversation identifier within that partition. Neither is a credential. Inspect the [plugin JSON Schema](./contracts.md) before changing the envelope.

## Implement the service

Save this as `echo.mjs`. Bind to loopback while developing. Accept only the named operation and bound the input before parsing.

```js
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
```

## Register a disposable app

Run these commands in a private POSIX shell with Node.js and a gateway-enabled CueMesh binary on PATH. Use a fresh test data directory and an unused default listener. Keep the two credentials distinct. The fixture stores only a digest and an environment reference.

```sh
umask 077
export ECHO_SECRET="$(node -p "require('node:crypto').randomBytes(32).toString('hex')")"
node echo.mjs &
ECHO_PID=$!
export CUEMESH_APP_KEY="cmgw_$(node -p "require('node:crypto').randomBytes(32).toString('hex')")"
export CUEMESH_GATEWAY_FILE="$(mktemp)"
node --input-type=module <<'JS'
import { createHash } from 'node:crypto'
import { writeFileSync } from 'node:fs'
const key_sha256 = createHash('sha256').update(process.env.CUEMESH_APP_KEY).digest('hex')
const registry = {
  version: 1,
  apps: [{ id: 'sandbox', account: 'default', tenant: 'test', workspace: 'demo', key_sha256,
    bindings: [{ alias: 'demo', connection: 'loopback', capabilities: ['echo.read'] }] }],
  connections: [{ id: 'loopback', protocol: 'plugin', version: '1',
    origin: 'http://127.0.0.1:8791', secret_ref: 'env:ECHO_SECRET', operations: ['echo.read'] }],
}
writeFileSync(process.env.CUEMESH_GATEWAY_FILE, JSON.stringify(registry))
JS
env -u CUEMESH_APP_KEY cuemesh serve &
CUE_PID=$!
```

## Test both paths

Once the gateway is listening, run in the same shell.

```sh
export CUE=http://127.0.0.1:7474
curl --fail-with-body -sS "$CUE/v1/services/demo/echo.read" \
  -H "Authorization: Bearer $CUEMESH_APP_KEY" \
  -H 'Content-Type: application/json' -d '{"text":"hello"}'
curl -sS -o /dev/null -w '%{http_code}\n' "$CUE/v1/services/demo/echo.write" \
  -H "Authorization: Bearer $CUEMESH_APP_KEY" \
  -H 'Content-Type: application/json' -d '{}'
```

Expect `{"text":"hello"}` followed by `501` for the undeclared operation. Direct requests to the plugin without its own credential should return `401`. The site build also runs the sample against a local HTTP fixture.

Stop only these test processes and delete the temporary registry.

```sh
kill "$CUE_PID" "$ECHO_PID"
rm -f -- "$CUEMESH_GATEWAY_FILE"
unset ECHO_SECRET CUEMESH_APP_KEY CUEMESH_GATEWAY_FILE
```

## Replace the fixture

Use HTTPS for remote services. Validate each operation's input, authorize the resolved scope, limit response size and never echo authorization headers or raw exceptions. Static connection configuration controls destinations. Keep any vendor access token inside the plugin. This example has no mutation approvals or deduplication. Keep operations read-only until your integration enforces those controls and handles uncertain outcomes.

Declare a mutation only in `writes`. The client must pin the intended instance with `X-CueMesh-Connection`, supply an `Idempotency-Key` and follow the [gateway approval process](./service-gateway.md). Before applying the effect, the plugin must durably claim the scoped `idempotency_key` sent in the envelope. Reconcile ambiguous outcomes instead of executing them again.

