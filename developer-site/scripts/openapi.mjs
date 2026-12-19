const string = { type: 'string' }
const json = schema => ({ 'application/json': { schema } })
const names = ['alias', 'capability', 'issue_ref']
const parameter = (name, description) => ({ in: 'header', name, description, schema: string })
const session = parameter('X-CueMesh-Session', 'Pin this conversation to the resolved connection.')
const grant = {
  type: 'object',
  required: ['alias', 'connection', 'protocol', 'version', 'capabilities'],
  properties: {
    alias: string, connection: string, protocol: string, version: string, name: string, category: string,
    aliases: { type: 'array', items: string }, writes: { type: 'array', items: string },
    status: { enum: ['configured','dependency_missing','authorization_required'] },
    available: { type: ['boolean','null'] },
    capabilities: { type: 'array', items: string },
  },
}
const list = items => ({
  type: 'object', required: ['data'],
  properties: { data: { type: 'array', items }, gateway_version: { const: 1 } },
})

function operation(path, method, operationId, summary, options = {}) {
  const { body, result = {}, stream = false, headers = [], approval = false } = options
  const parameters = names.filter(name => path.includes('{' + name + '}'))
    .map(name => ({ name, in: 'path', required: true, schema: string }))
  const content = json(result)
  if (stream) content['text/event-stream'] = { schema: string }
  const responses = {
    200: { description: 'Success', content },
    default: { description: 'Rejected, unavailable or failed upstream request' },
  }
  if (approval) responses[202] = { description: 'Pending approval or queued task' }
  return [path, {
    [method]: {
      operationId, summary, parameters: [...parameters, ...headers],
      ...(body && { requestBody: { required: true, content: json(body) } }),
      responses,
    },
  }]
}

function model(path, id, title, required, headers = []) {
  return operation(path, 'post', id, title, {
    stream: true, headers: [session, ...headers],
    body: {
      type: 'object', required: ['model', ...required],
      properties: {
        model: { type: 'string', description: 'Bound alias' },
        stream: { type: 'boolean' }, tools: { type: 'array', items: { type: 'object' } },
        messages: { type: 'array', items: { type: 'object' } },
        input: { type: ['string', 'array'], items: { type: 'object' } },
        max_tokens: { type: 'integer', minimum: 1 },
      },
    },
  })
}

export const api = {
  openapi: '3.1.0',
  info: {
    title: 'CueMesh app gateway',
    version: '1.0.0',
    description: 'HTTP envelopes and common fields. Select one credential. Check grants and protocol-specific restrictions in the accompanying guides.',
  },
  servers: [{ url: 'http://127.0.0.1:7474' }],
  components: {
    securitySchemes: {
      bearer: { type: 'http', scheme: 'bearer' },
      appKey: { type: 'apiKey', name: 'x-api-key', in: 'header' },
    },
  },
  security: [{ bearer: [] }, { appKey: [] }],
  paths: Object.fromEntries([
    operation('/v1/services', 'get', 'listServices', 'List service grants', {
      result: list(grant), headers: [{ in: 'query', name: 'q', schema: string, description: 'Case-insensitive search, maximum 128 UTF-8 bytes.' }],
    }),
    operation('/v1/models', 'get', 'listModels', 'List bound model aliases', {
      result: list({ type: 'object', required: ['id'], properties: { id: string } }),
    }),
    operation('/v1/services/{alias}/{capability}', 'post', 'callService', 'Invoke a granted operation', {
      body: { type: 'object', examples: [{ id: 'MUL-1' }, {}] }, approval: true, stream: true,
      headers: [
        session, parameter('Idempotency-Key', 'Required for work.comment and plugin writes.'),
        parameter('X-CueMesh-Connection', 'Required for plugin writes. Use the discovered connection ID.'),
        parameter('X-CueMesh-Approval', 'Approved request ID for the identical write.'),
      ],
    }),
    operation('/native/{alias}/v1/issues/{issue_ref}', 'get', 'readIssue', 'Multica issue', { headers: [session] }),
    operation('/native/{alias}/api/v1/entity/tasks', 'get', 'listTasks', 'ShotGrid project tasks', { headers: [session] }),
    model('/v1/chat/completions', 'chatCompletions', 'OpenAI Chat Completions', ['messages']),
    model('/v1/responses', 'responses', 'OpenAI Responses with inline input', ['input']),
    model('/v1/messages', 'messages', 'Anthropic Messages', ['messages', 'max_tokens'], [
      parameter('anthropic-version', 'Anthropic API version'),
    ]),
  ]),
}
