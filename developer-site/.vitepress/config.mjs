import { defineConfig } from 'vitepress'
import { base, sections } from '../scripts/catalog.mjs'

export default defineConfig({
  base,
  srcDir: 'generated',
  srcExclude: ['public/**'],
  title: 'CueMesh Developers',
  description: 'Connect apps to CueMesh, route model and work requests and build service adapters.',
  lang: 'en-US',
  head: [['link', { rel: 'alternate', type: 'text/plain', href: base + 'llms.txt', title: 'Agent index' }]],
  themeConfig: {
    nav: [
      { text: 'Protocols', link: '/compatibility' },
      { text: 'Build a plugin', link: '/plugin' },
      { text: 'For Agents', link: '/contracts' },
    ],
    socialLinks: [{ icon: 'github', link: 'https://github.com/dcc-mcp/cuemesh' }],
    sidebar: sections.map(([text, entries]) => ({
      text,
      items: entries.map(([id, text]) => ({ text, link: id === 'index' ? '/' : '/' + id })),
    })),
    outline: { level: [2, 3], label: 'On this page' },
    search: { provider: 'local' },
  },
})
