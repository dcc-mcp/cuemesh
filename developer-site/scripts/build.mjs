import './prepare.mjs'
import { build } from 'vitepress'

await build()
await import('./verify.mjs')
