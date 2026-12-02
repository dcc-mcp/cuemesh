import { createInterface } from 'node:readline';
import { appendFileSync } from 'node:fs';

const scenario = process.argv[2];
const trace = process.argv[3];
const sessionId = 'confirmation-fixture';
let current = 'low';
let writes = 0;
const options = (value, category = 'thought_level', id = 'thinking') => [{
  id, category, type: 'select', name: 'Synthetic selector', currentValue: value,
  options: ['enabled', 'disabled', 'low', 'high'].map((value) => ({ value, name: value })),
}];
const send = (value) => process.stdout.write(JSON.stringify({ jsonrpc: '2.0', ...value }) + '\n');

for await (const line of createInterface({ input: process.stdin })) {
  const { id, method, params } = JSON.parse(line);
  let result;
  if (method === 'initialize') result = { protocolVersion: 1 };
  else if (method === 'session/new') {
    result = { sessionId, configOptions: options(current, scenario === 'model' ? 'model' : 'thought_level') };
  } else if (method === 'session/set_config_option') {
    writes++;
    if (trace) appendFileSync(trace, JSON.stringify({ default_request: params.value === 'enabled' }) + '\n');
    current = params.value === 'enabled' ? 'high' : params.value;
    if (scenario === 'unknown') current = 'unrecognized';
    if (scenario === 'concrete-mismatch' && params.value !== 'enabled') current = 'high';
    const category = ['wrong-category', 'model'].includes(scenario) ? 'model' : 'thought_level';
    const reply = options(current, category);
    const missing = scenario === 'missing' || (scenario === 'stale' && writes > 1);
    if (!missing) {
      const scope = scenario === 'foreign' ? 'foreign-session' : scenario === 'unscoped' ? undefined : sessionId;
      const notification = options(scenario === 'conflict' ? 'disabled' : current, category,
        scenario === 'wrong-id' ? 'other-option' : 'thinking');
      send({ method: 'session/update', params: { sessionId: scope,
        update: { sessionUpdate: 'config_option_update', configOptions: notification } } });
    }
    if (scenario === 'error') {
      send({ id, error: { code: -32602, message: 'Synthetic rejection' } });
      continue;
    }
    result = scenario === 'malformed' ? null : { configOptions: reply };
  } else {
    send({ id, error: { code: -32601, message: 'Unsupported fixture method' } });
    continue;
  }
  send({ id, result });
}
