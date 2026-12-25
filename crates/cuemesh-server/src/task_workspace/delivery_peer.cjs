// Offline managed stdio ACP peer used by task-scoped worktree delivery tests.
// It writes a non-empty durable deliverable into its own cwd and echoes its cwd
// as the assistant text, so each parallel run has an independently readable proof.
const {createInterface} = require('node:readline')
const fs = require('node:fs')
const path = require('node:path')
const send = value => console.log(JSON.stringify(value))
createInterface({input:process.stdin}).on('line', line => {
  const msg = JSON.parse(line)
  const {id, method} = msg
  if (method === 'initialize') return send({id, result:{protocolVersion:1, agentCapabilities:{}}})
  if (method === 'session/new') return send({id, result:{sessionId:'delivery-session'}})
  if (method === 'session/prompt') {
    const cwd = msg.params.cwd || process.cwd()
    const proof = process.env.CUEMESH_TEST_DELIVERY_NAME || 'delivery.txt'
    fs.writeFileSync(path.join(cwd, proof), `${JSON.stringify(msg.params.prompt)}\n`)
    const output = `${cwd}\n${fs.readFileSync(path.join(cwd, proof), 'utf8')}`
    send({jsonrpc:'2.0', method:'session/update', params:{sessionId:'delivery-session', update:{sessionUpdate:'agent_message_chunk', content:{type:'text', text:output}}}})
    return send({id, result:{stopReason:'end_turn'}})
  }
  if (method === 'initialized') return
  send({id, error:{message:`unexpected method: ${method}`}})
})
