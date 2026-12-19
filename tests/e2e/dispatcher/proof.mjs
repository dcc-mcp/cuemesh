import { fileURLToPath } from 'node:url'
import { parseArgs } from 'node:util'
import { resolve } from 'node:path'
import { setTimeout as sleep } from 'node:timers/promises'
import { check, ProofError, until, withService } from './loopback.mjs'

const { values: flags } = parseArgs({ options: {
  exe: { type: 'string' }, fast: { type: 'boolean' }, 'full-ids': { type: 'boolean' },
} })
const exe = flags.exe ? resolve(flags.exe) :
  fileURLToPath(new URL('../../../target/debug/cuemesh' + (process.platform === 'win32' ? '.exe' : ''), import.meta.url))
const pause = ms => sleep(flags.fast ? 0 : ms)
const id = value => {
  check(typeof value === 'string' && /^[a-zA-Z0-9_-]+$/.test(value), 'Missing or invalid ID')
  return flags['full-ids'] ? value : value.replace(/([a-f0-9]{8})[a-f0-9-]{20,}/i, '$1')
}
const describe = run => id(run.id) + ' ' + run.status
const note = 'What is still running?'
const correction = 'Use frames 1 through 8 instead.'
const assignment = 'Count odd frames from 1 through 8.'

// Block model replies, never the scheduler. Each gate opens only after an
// independent HTTP read verifies the live run and its associated receipt.
function gate() {
  let release
  const ready = new Promise(resolve => { release = resolve })
  let waiting = false
  return {
    hold() { waiting = true; return ready },
    waiting: () => waiting,
    release,
  }
}
const workerGate = gate(), projectGate = gate(), childGate = gate()
const prompts = new Set()
let reportRow
async function model(prompt) {
  check(typeof prompt === 'string', 'Expected text model input')
  check(!prompts.has(prompt), 'Duplicate model request')
  prompts.add(prompt)
  if (prompt.includes('CueMesh delegated work report')) {
    const line = prompt.split('\n').find(s => s.startsWith('{') && s.includes('"result_ref"'))
    check(line && !reportRow, 'Expected a single delegated result')
    reportRow = JSON.parse(line)
    check(reportRow.status === 'completed' && !!reportRow.excerpt, 'Missing child excerpt')
    return 'Verified: ' + reportRow.excerpt
  }
  if (prompt.includes('User message: ' + note)) {
    check(prompt.includes('"status":"running"'), 'Dispatcher lacks the live worker snapshot')
    return 'Frame scan is running.'
  }
  if (prompt.includes('Scan the frame list.')) {
    await workerGate.hold()
    return 'Frame scan finished.'
  }
  if (prompt.includes('Check frames 1 through 16.')) {
    await projectGate.hold()
    return '16 frames.'
  }
  if (prompt.includes(correction)) return '8 frames.'
  if (prompt.includes(assignment)) {
    await childGate.hold()
    const [, first, last] = prompt.match(/odd frames from (\d+) through (\d+)/)
    const odd = []
    for (let frame = Number(first); frame <= Number(last); frame++) if (frame % 2) odd.push(frame)
    return odd.length + ' odd frames (' + odd.join(', ') + ').'
  }
  throw new ProofError('Unexpected fixture prompt')
}

async function runAt(api, runId, state, output) {
  id(runId)
  return until('run ' + state, async () => {
    const run = await api('runs/' + runId)
    check(run.id === runId, 'Run identity changed')
    check(['queued', 'running', 'completed'].includes(run.status), 'Run failed or interrupted')
    if (run.status !== state) {
      check(run.status !== 'completed', 'Run ended before the live check')
      return
    }
    if (output !== undefined) check(run.output === output, 'Unexpected run output')
    return run
  })
}

async function liveRun(api, runId, gate) {
  return until('active model request', async () => {
    const run = await runAt(api, runId, 'running')
    return gate.waiting() && run
  })
}

async function personal(api) {
  console.log('\n01   Personal  |  ' + note)
  const worker = await api('personal/local/runs', { lane: 'worker', content: 'Scan the frame list.' })
  const before = await liveRun(api, worker.id, workerGate)
  console.log('     Worker      ' + describe(before))
  await pause(1000)
  const turn = await api('personal/local/runs/' + worker.id + '/steer', { note })
  check(turn.outcome === 'dispatcher_turn' && turn.cancelled_previous === false &&
    turn.steered_from_run_id === worker.id && turn.id !== worker.id &&
    turn.lane_id !== worker.lane_id && turn.session_id === before.session_id, 'Message was not dispatched independently')
  const after = await runAt(api, worker.id, 'running')
  console.log('     Message     ' + id(turn.id) + ' ' + turn.outcome)
  console.log('     Worker      ' + describe(after) + '  |  same run, no cancellation')
  const answer = await runAt(api, turn.id, 'completed', 'Frame scan is running.')
  check([...prompts].some(p => p.includes('Referenced run: ' + worker.id) && p.includes(note)),
    'Dispatcher did not receive the selected worker ID')
  console.log('     Dispatcher  ' + describe(answer) + '  |  ' + answer.output)
  await runAt(api, worker.id, 'running')
  await pause(1200)
  workerGate.release()
  const finished = await runAt(api, worker.id, 'completed', 'Frame scan finished.')
  console.log('     Worker      ' + describe(finished))
  await pause(1500)
}

async function project(api, dir) {
  console.log('\n02   Project   |  ' + correction)
  const session = await api('sessions', { agent_id: 'local', title: 'Frame review', project_dir: dir })
  check(session.project_dir === dir, 'Project directory was not retained')
  const task = await api('sessions/' + session.id + '/runs', { content: 'Check frames 1 through 16.' })
  const before = await liveRun(api, task.id, projectGate)
  check(before.session_id === session.id && before.steer === 'none', 'Expected a non-steerable project run')
  console.log('     Original    ' + describe(before) + '  |  steer=' + before.steer)
  await pause(1000)
  const submit = () => api('runs/' + task.id + '/inputs', {
    content: correction, idempotency_key: 'frames-v2',
  })
  const input = await submit()
  check(input.run_id === task.id && input.outcome === 'queued' && !input.next_run_id &&
    input.reason === 'runtime_has_no_steering', 'Project input was not queued')
  const after = await runAt(api, task.id, 'running')
  console.log('     Input       ' + id(input.input_id) + ' ' + input.outcome + '  |  after current run')
  console.log('     Original    ' + describe(after) + '  |  same run')
  await pause(1400)
  projectGate.release()
  const completed = await runAt(api, task.id, 'completed', '16 frames.')
  console.log('     Original    ' + describe(completed) + '  |  ' + completed.output)
  const nextId = await until('queue promotion', async () => {
    const receipt = await submit()
    check(receipt.input_id === input.input_id && receipt.run_id === task.id, 'Input receipt changed')
    if (receipt.next_run_id) check(receipt.reason === 'next_turn_scheduled', 'Missing promotion receipt')
    return receipt.next_run_id
  })
  const next = await runAt(api, nextId, 'completed', '8 frames.')
  check(next.id !== task.id && next.session_id === session.id &&
    next.context?.attrs?.parent_run_id === task.id && next.context.attrs.steer_input_id === input.input_id,
    'Promoted input has the wrong lineage')
  console.log('     Next run    ' + describe(next) + '  |  ' + next.output)
  await pause(1600)
  return session.id
}

async function handoff(api, parent) {
  console.log('\n03   Handoff   |  ' + assignment)
  const session = 'sessions/' + parent
  const { children } = await api(session + '/subagents/assign', {
    key: 'odd-frames', recipient: { agent_id: 'local', label: 'Count', task: assignment },
  })
  check(children?.length === 1, 'Expected one managed assignment')
  const child = await liveRun(api, children[0].run_id, childGate)
  const { handoffs } = await api(session + '/handoffs')
  check(handoffs?.length === 1, 'Expected one handoff')
  const ref = handoffs[0]
  check(ref.source_session_id === parent && ref.target_run_id === child.id &&
    ref.target_session_id === child.session_id && child.session_id !== parent &&
    ref.status === 'running' && !ref.wake_run_id, 'Invalid active handoff')
  console.log('     Parent      ' + id(parent) + '  |  ' + id(ref.handoff_id))
  console.log('     Child       ' + describe(child) + '  |  no wake yet')
  await pause(1500)
  childGate.release()
  // No more POSTs. The normal CueMesh scheduler must initiate the parent turn.
  const result = await runAt(api, child.id, 'completed', '4 odd frames (1, 3, 5, 7).')
  console.log('     Child       ' + describe(result) + '  |  ' + result.output)
  const item = await until('automatic parent wake', async () => {
    const record = await api('handoffs/' + ref.handoff_id)
    return record.wake_run_id && record
  })
  const states = item.audit.map(change => change.status)
  check(item.handoff_id === ref.handoff_id && item.target_run_id === child.id &&
    item.status === 'completed' && states.join(',') === 'queued,running,completed', 'Invalid audit trail')
  console.log('     Audit       ' + states.join(' -> '))
  await pause(1000)
  const wake = await runAt(api, item.wake_run_id, 'completed', 'Verified: ' + result.output)
  check(wake.source === 'handoff_wake' && wake.id !== child.id && wake.session_id === parent &&
    reportRow?.handoff_id === item.handoff_id && reportRow.target_run_id === child.id &&
    reportRow.result_ref === item.result_ref && reportRow.excerpt === result.output,
    'Parent run does not match the delegated result')
  const { events } = await api(session + '/events.json')
  const results = events.filter(e => e.event_type === 'subagent.result')
  check(results.length === 1 && results[0].data.run_id === child.id &&
    results[0].data.message_id === item.result_ref, 'Missing or duplicate result event')
  const { messages } = await api(session + '/messages')
  check(messages.filter(m => m.role === 'assistant' && m.content === wake.output).length === 1,
    'Parent summary missing or duplicated in history')
  console.log('     Result      ' + id(item.result_ref) + ' subagent.result')
  console.log('     Auto wake   ' + describe(wake) + '  |  ' + wake.source)
  console.log('     Parent      ' + id(wake.session_id) + '  |  ' + wake.output)
}

let stage = 'startup'
try {
  console.log('CueMesh  /  Loopback HTTP  /  Local model fixture' + (flags['full-ids'] ? '' : '  /  Short IDs'))
  await withService(exe, model, async (api, dir) => {
    stage = 'personal dispatcher'
    await personal(api)
    stage = 'project queue'
    const parent = await project(api, dir)
    stage = 'managed handoff'
    await handoff(api, parent)
    check(prompts.size === 6, 'Unexpected number of model requests')
    stage = 'cleanup'
  })
  console.log('\nPASS   3/3   Worker continued  |  Queue drained  |  Parent replied')
  await pause(2400)
} catch (err) {
  const reason = err instanceof ProofError ? err.message : 'Check executable and local API contract'
  console.error('FAIL   ' + stage + '  |  ' + reason)
  process.exitCode = 1
}
