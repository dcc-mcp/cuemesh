// Two real managed children. The local fixture cannot finish either one until
// the test sees both running in distinct sessions through the public HTTP API.
import { resolve } from 'node:path'
import { parseArgs } from 'node:util'
import { check, until, withService } from './loopback.mjs'

const { values } = parseArgs({ options: { exe: { type: 'string' } } })
check(values.exe, 'Pass --exe with a local CueMesh binary')
const workers = ['Count the camera objects.', 'Count the mesh objects.'].map(task => {
  let release
  const barrier = new Promise(done => { release = done })
  return { task, barrier, release, starts: 0 }
})
const finalText = 'Two meshes verified.'
const reported = []

async function model(prompt) {
  if (prompt.includes('CueMesh delegated work report')) {
    const rows = prompt.split('\n').filter(line => line.startsWith('{') && line.includes('"target_run_id"'))
      .map(line => JSON.parse(line))
    reported.push(...rows)
    return rows.some(row => row.excerpt === finalText) ? 'Review finished with two meshes.' : 'Stop acknowledged.'
  }
  const worker = workers.find(item => prompt.includes(item.task))
  check(worker && ++worker.starts === 1, 'Missing or duplicate child invocation')
  await worker.barrier
  return worker === workers[1] ? finalText : 'Late result from cancelled task.'
}

await withService(resolve(values.exe), model, async api => {
  const parent = (await api('sessions', { agent_id: 'local', title: 'Parallel review' })).id
  const session = 'sessions/' + parent
  const assign = async index => {
    const { children } = await api(session + '/subagents/assign', {
      key: 'review-' + index, recipient: { agent_id: 'local', label: ['Camera', 'Mesh'][index], task: workers[index].task },
    })
    check(children?.length === 1, 'Assignment returned wrong child count')
    return children[0]
  }
  const load = async child => {
    const run = await api('runs/' + child.run_id)
    check(run.id === child.run_id && run.session_id === child.session_id, 'Run identity changed')
    return run
  }
  try {
    const [stop, keep] = await Promise.all([assign(0), assign(1)])
    check(new Set([parent, stop.session_id, keep.session_id]).size === 3 && stop.run_id !== keep.run_id,
      'Expected two separate children')
    await until('concurrent execution', async () => {
      const runs = await Promise.all([load(stop), load(keep)])
      return workers.every(w => w.starts === 1) && runs.every(r => r.status === 'running')
    })
    check((await assign(1)).run_id === keep.run_id, 'Redelivery started another child')
    await api(session + '/subagents/' + stop.session_id + '/cancel', {})
    workers[0].release()
    await until('selected child cancellation', async () => (await load(stop)).status === 'cancelled')
    check((await load(keep)).status === 'running', 'Sibling did not keep running')
    workers[1].release()
    const finished = await until('sibling completion', async () => {
      const run = await load(keep)
      return run.status === 'completed' && run
    })
    check(finished.output === finalText, 'Unexpected sibling result')
    await until('automatic report to original parent', async () => {
      const { messages } = await api(session + '/messages')
      const answers = messages.filter(m => m.role === 'assistant').map(m => m.content)
      return answers.includes('Review finished with two meshes.')
    })
    const { events } = await api(session + '/events.json')
    const wins = events.filter(e => e.event_type === 'subagent.result' && e.data.run_id === keep.run_id)
    const successes = reported.filter(r => r.target_run_id === keep.run_id && r.excerpt === finalText)
    check(wins.length === 1 && successes.length === 1 && wins[0].data.message_id === successes[0].result_ref,
      'Missing, duplicate or mismatched parent receipt')
    check(!reported.some(r => r.target_run_id === stop.run_id && r.status === 'completed'),
      'A cancelled child was reported as successful')
    console.log('PASS: two concurrent children, one cancellation, one verified sibling result in the original parent')
  } finally {
    for (const worker of workers) worker.release()
  }
})
