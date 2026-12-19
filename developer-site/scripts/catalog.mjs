export const base = '/cuemesh/'

// Explicit publication list shared by navigation, Markdown export and link checks.
export const sections = [
  ['Connect an app', [
    ['index', 'First request'],
    ['compatibility', 'Compatibility matrix'],
    ['clients', 'Chat, DCC and browser'],
    ['zh', '中文快速接入'],
  ]],
  ['Route a request', [
    ['connections', 'Three tracker connections'],
    ['service-gateway', 'Service gateway', 'docs'],
    ['local-services', 'Local runtimes', 'docs'],
    ['model-gateway', 'Model protocols', 'docs'],
    ['memory-providers', 'Memory providers', 'docs'],
    ['super-agent', 'Super Agent', 'docs'],
    ['usage-analytics', 'Usage and reporting', 'docs'],
  ]],
  ['Extend and operate', [
    ['plugin', 'Write a service plugin'],
    ['plugin-packages', 'Install and verify packages', 'docs'],
    ['troubleshooting', 'Troubleshooting'],
    ['contracts', 'Contracts and Agent index'],
  ]],
]
export const pages = sections.flatMap(([, entries]) => entries)
export const downloads = ['gateway.openapi.json', 'plugin.schema.json', 'routes.json', 'plugin.py']
export const samples = [
  'gateway/smoke.py',
  'gateway/sdk_smoke.py',
  'service-package/echo.json', 'service-package/gateway.json', 'service-package/trust.json',
  'service-package/smoke.ps1', 'service-package/gh_fixture.rs',
  'memory/bindings.json', 'memory/bridge.py', 'memory/test_offline_sdk.py', 'memory/test_bridge.py',
  'super-agent/super-agent.json', 'super-agent/client.py', 'super-agent/chatbot.py',
  'super-agent/dcc.py', 'super-agent/browser/worker.js', 'super-agent/browser/manifest.json',
]
