// Offline stream-json / app-server peer. Fails on interruption, a second
// initial prompt, or an input delivered before the tool result.
const assert = require('node:assert/strict')
const {createInterface} = require('node:readline')
const send = value => console.log(JSON.stringify(value))
const params = {threadId:'thread', turnId:'turn'}
const item = {id:'tool', type:'commandExecution', command:'fixture'}
const finish = () => send({method:'turn/completed', params:{...params,turn:{id:'turn',status:'completed'}}})
let busy = false
let started = false
let scenario
let delivered = false
createInterface({input:process.stdin}).on('line', line => {
  const msg = JSON.parse(line)
  const {id, method} = msg
  if (msg.type === 'user') {
    if (!started) {
      started = true
      busy = true
      send({type:'system',subtype:'init',session_id:'claude-steer',cwd:process.cwd(),permissionMode:'default'})
      send({type:'assistant',message:{content:[{type:'tool_use',name:'Read',id:'tool'}]}})
      setTimeout(() => {
        busy = false
        send({type:'user',message:{content:[{type:'tool_result',tool_use_id:'tool'}]}})
      }, 350)
      return
    }
    assert(!busy && !delivered)
    delivered = true
    assert.equal(msg.priority,'next')
    assert.equal(msg.message.content[0].text,'adjust')
    assert.match(msg.uuid,/^[a-f0-9-]{36}$/)
    send({type:'result',result:'earlier',user_message_uuids:['other']})
    send({type:'result',result:'adjusted',user_message_uuids:[msg.uuid]})
    return
  }
  if (method === 'initialize' || method === 'config/read') return send({id,result:{}})
  if (method === 'initialized') return
  if (method === 'thread/start') {
    const params = msg.params || {}
    return send({
      id,
      result: {
        thread: {id:'thread'},
        sandbox: params.sandbox ?? 'read-only',
        approvalPolicy: params.approvalPolicy ?? 'on-request',
      }
    })
  }
  if (method === 'turn/start') {
    assert(!started)
    started = true
    scenario = JSON.stringify(msg.params.input)
    send({id,result:{turn:{id:'turn'}}})
    if (scenario.includes('approval-fixture')) {
      send({id:80,method:'item/commandExecution/requestApproval',params:{...params,command:'fixture'}})
      return
    }
    busy = true
    send({method:'item/started',params:{...params,item}})
    setTimeout(() => {
      busy = false
      send({method:'item/completed',params:{...params,item}})
    }, 350)
    return
  }
  if (id === 80) {
    assert.equal(msg.result.decision,'decline')
    finish()
    return
  }
  assert.equal(method,'turn/steer')
  assert(started && !busy && !delivered)
  delivered = true
  assert.equal(msg.params.expectedTurnId,'turn')
  assert.equal(msg.params.threadId,'thread')
  assert(msg.params.input[0].text.includes('adjust'))
  send({method:'item/agentMessage/delta',params:{...params,delta:'adjusted'}})
  if (scenario.includes('reject-fixture')) send({id,error:{message:'turn mismatch'}})
  else send({id,result:{turnId:'turn'}})
  finish()
})
