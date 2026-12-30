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
let registered = false
let granted = false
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
    registered = params.dynamicTools?.some(tool => tool.name === 'cuemesh_automation__list_schedules')
    return send({
      id,
      result: {
        thread: {id:'thread'},
        sandbox: params.sandbox ?? 'read-only',
        approvalPolicy: params.approvalPolicy ?? 'on-request',
      }
    })
  }
  if (method === 'turn/interrupt') {
    assert.deepEqual(msg.params, params)
    if (!scenario.includes('confirmed-stop')) return process.exit(0)
    // The RPC acknowledgement and the terminal notification are independent.
    const result = {method:'turn/completed',params:{threadId:'thread',turn:{id:'turn',status:'interrupted'}}}
    if (scenario.includes('wrong-turn')) result.params.turn.id = 'other'
    if (scenario.includes('wrong-thread')) result.params.threadId = 'other'
    if (scenario.includes('no-ack')) return send(result)
    if (scenario.includes('notify-first')) send(result)
    send({id,result:{}})
    if (scenario.includes('ack-only')) return process.exit(0)
    if (!scenario.includes('notify-first')) setTimeout(() => {
      send(result)
      if (scenario.includes('gateway-fixture')) {
        send({method:'serverRequest/resolved',params:{threadId:'thread',requestId:scenario.includes('wrong-request') ? 91 : 92}})
      }
    }, scenario.includes('slow-stop') ? 2300 : 300)
    return
  }
  if (method === 'turn/start') {
    const prompt = JSON.stringify(msg.params.input.at(-1))
    if (prompt.includes('terminal-rejection') || prompt.includes('initial-rejection')) {
      const error = {message:'invalid_request_error sample.scene --private-input',
        codexErrorInfo:{badRequest:{detail:'untrusted-detail'}}}
      if (prompt.includes('initial-rejection')) return send({id,error})
      send({id,result:{turn:{id:'turn'}}})
      send({method:'error',params:{...params,error}})
      return send({method:'turn/completed',params:{...params,turn:{id:'turn',status:'failed',error}}})
    }
    if (prompt.includes('command-memory-probe')) {
      assert.equal(registered, true)
      send({id,result:{turn:{id:'turn'}}})
      return send({id:94,method:'item/commandExecution/requestApproval',params:{
        ...params,kind:'command',command:prompt.includes('alternate')?'fixture other':'fixture read',
        cwd:prompt.includes('directory')?require('node:path').join(__dirname,'manifests'):__dirname,
        itemId:'current-command',availableDecisions:['accept',{acceptWithExecpolicyAmendment:{execpolicy_amendment:['fixture']}},'cancel']
      }})
    }
    if (JSON.stringify(msg.params.input).includes('session-scope-probe')) {
      assert.equal(registered, true)
      const turnId = granted ? 'next' : 'turn'
      send({id,result:{turn:{id:turnId}}})
      if (granted) {
        send({method:'item/agentMessage/delta',params:{...params,turnId,delta:'reused'}})
        return send({method:'turn/completed',params:{...params,turnId,turn:{id:turnId,status:'completed'}}})
      }
      return send({id:93,method:'item/commandExecution/requestApproval',params:{
        ...params,kind:'command',command:'fixture',itemId:'permission',availableDecisions:['accept','acceptForSession','decline']
      }})
    }
    assert(!started)
    started = true
    scenario = JSON.stringify(msg.params.input)
    send({id,result:{turn:{id:'turn'}}})
    if (scenario.includes('stream-fixture')) {
      send({method:'item/agentMessage/delta',params:{...params,delta:'working'}})
      return
    }
    if (scenario.includes('gateway-fixture')) {
      const tool = {type:'mcpToolCall',id:'call',server:'dcc-mcp-gateway',tool:'call',arguments:{}}
      send({method:'item/started',params:{...params,item:tool}})
      if (scenario.includes('parallel gateway-fixture')) send({method:'item/started',params:{...params,item}})
      send({id:92,method:'mcpServer/elicitation/request',params:{
        ...params,mode:'form',serverName:tool.server,message:'Allow DCC operation?',
        requestedSchema:{type:'object',properties:{}},
        _meta:{codex_approval_kind:'mcp_tool_call',tool_name:'call',tool_params:scenario.includes('wrong-args') ? {other:true} : {}}
      }})
      return
    }
    if (scenario.includes('form-fixture')) {
      send({id:81,method:'mcpServer/elicitation/request',params:{
        ...params,mode:'form',serverName:'fixture',message:'Where should the result go?',
        timeoutMs:scenario.includes('expire') ? 250 : 30000,
        requestedSchema:{type:'object',required:['project','frames','overwrite'],
          properties:{
            project:{type:'string',minLength:2,default:'private-prefill'},
            frames:{type:'integer',minimum:1,maximum:20},
            overwrite:{type:'boolean'},
            quality:{type:'string',oneOf:[{const:'high',title:'High quality'},{const:'low',title:'Low quality'}]},
            views:{type:'array',items:{enum:['left','right'],type:'string'},uniqueItems:true}
          }
        }
      }})
      return
    }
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
  if (id === 94) {
    assert(['accept','decline'].includes(msg.result.decision))
    const item = {type:'agentMessage',id:'reply',text:msg.result.decision,phase:null}
    if(msg.result.decision==='decline'){
      send({method:'item/agentMessage/delta',params:{...params,itemId:item.id,delta:item.text}})
    }
    send({method:'item/completed',params:{...params,item}})
    return finish()
  }
  if (id === 93) {
    assert(['acceptForSession','decline'].includes(msg.result.decision))
    granted = msg.result.decision === 'acceptForSession'
    send({method:'item/agentMessage/delta',params:{...params,delta:granted ? 'granted' : 'declined'}})
    return finish()
  }
  if (id === 81) {
    if (scenario.includes('expire')) {
      assert.deepEqual(msg.result,{action:'decline',content:null,_meta:null})
      send({method:'item/agentMessage/delta',params:{...params,delta:'expired without an answer'}})
      finish()
      return
    }
    assert.deepEqual(msg.result,{action:'accept',content:{
      project:'private-project',frames:4,overwrite:false,quality:'high',views:['left','right']
    },_meta:null})
    if (scenario.includes('chain')) {
      send({id:82,method:'item/commandExecution/requestApproval',params:{...params,itemId:'after-form',kind:'command',command:'fixture'}})
      return
    }
    send({method:'item/agentMessage/delta',params:{...params,delta:'form accepted'}})
    finish()
    return
  }
  if (id === 82) {
    assert.equal(msg.result.decision,'accept')
    send({method:'item/agentMessage/delta',params:{...params,delta:'permission returned after hand-back'}})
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
