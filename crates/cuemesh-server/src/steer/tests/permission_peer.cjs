// Offline peer exercising the same ACP frames as the local permission selectors.
const {createInterface} = require('node:readline')
const assert = require('node:assert/strict')
const send = data => console.log(JSON.stringify({jsonrpc:'2.0',...data}))
const dialect = process.argv[2]
const edit = dialect === 'antigravity-acp' ? 'accept-edits' : 'acceptEdits'
let mode = 'default'
let turn = 0
let active
const sessionId = 'peer-session'
const options = () => [{id:'mode',type:'select',category:'mode',name:'Permission mode',currentValue:mode,
  options:['default','auto','plan',edit].map(value => ({value,name:value}))},
  {id:'model',type:'select',category:'model',name:'Model',currentValue:'first',
    options:[{value:'first',name:'First'},{value:'second',name:'Second'}]}]
function finish(text){
  send({method:'session/update',params:{sessionId,update:{
    sessionUpdate:'agent_message_chunk',content:{type:'text',text}
  }}})
  send({id:active,result:{stopReason:'end_turn'}})
}
createInterface({input:process.stdin}).on('line', line => {
  const msg=JSON.parse(line)
  const {id,method,params} = msg
  if (method==='initialize') return send({id,result:{protocolVersion:1,agentCapabilities:{}}})
  if (method==='session/new') return send({id,result:{sessionId,configOptions:options()}})
  if (method==='session/set_config_option') {
    assert.equal(params.sessionId,sessionId)
    assert.equal(params.configId,'mode')
    mode=params.value
    return send({id,result:{configOptions:options()}})
  }
  if (method==='session/prompt') {
    assert.equal(params.sessionId,sessionId)
    active=id
    if (JSON.stringify(params.prompt.at(-1)).includes('completion-drift') && mode === 'plan') {
      mode = 'default'
      send({method:'session/update',params:{sessionId,update:{
        sessionUpdate:'current_mode_update', currentModeId:mode
      }}})
      return finish('changed')
    }
    if (mode!=='default') return finish(mode)
    send({id:'permission-'+(++turn),method:'session/request_permission',params:{
      sessionId,toolCall:{toolCallId:'item-'+turn,kind:'execute',title:'Run fixture',
        rawInput:{command:'fixture read'}},
      options:[{optionId:'once',kind:'allow_once',name:'Allow once'},
        {optionId:'deny',kind:'reject_once',name:'Decline'}],
    }})
    return
  }
  if (id==='permission-'+turn) {
    const choice=msg.result.outcome
    assert.equal(choice.outcome,'selected')
    assert(['once','deny'].includes(choice.optionId))
    finish(choice.optionId)
  }
})
