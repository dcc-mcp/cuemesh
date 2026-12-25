// Offline managed stdio ACP peer used by task workspace tests.
const {createInterface} = require('node:readline')
const fs = require('node:fs')
const send = value => console.log(JSON.stringify(value))
createInterface({input:process.stdin}).on('line', line => {
  const msg = JSON.parse(line)
  const {id, method} = msg
  if (method === 'initialize') return send({id, result:{protocolVersion:1, agentCapabilities:{}}})
  if (method === 'session/new') {
    const target = process.env.CUEMESH_TEST_CWD_LOG || 'cwd.txt'
    fs.writeFileSync(target, `${msg.params.cwd}\n`)
    return send({id, result:{sessionId:'workspace-session'}})
  }
  if (method === 'session/prompt') {
    return send({id, result:{stopReason:'end_turn'}})
  }
  if (method === 'initialized') return
  send({id, error:{message:`unexpected method: ${method}`}})
})
