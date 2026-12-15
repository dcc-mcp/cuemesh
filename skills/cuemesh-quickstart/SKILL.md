---
name: cuemesh-quickstart
description: Set up and verify a shipped CueMesh executable or Docker image, connect local runtimes (Claude Code, Codex, WorkBuddy Code, Grok Bot, DSH, OpenMausBot, Cursor, OpenCode, Gemini CLI, Copilot, Qwen, Kimi, Goose, Kiro, Hermes, OpenClaw, Cline, Qoder, Auggie, Vibe, Pi), and recover the first saved conversation. Use for first-run setup, API integration, and opt-in WeCom, personal WeChat, or Feishu routing.
---

# CueMesh quickstart

Use the native archive for a local developer workspace. Use the image for a Linux host with a persistent volume and an authenticated API. Start with the [first-run walkthrough](references/first-run.md) to choose an upstream runtime, start the service, and verify the same conversation in Web Chat and the CLI after a restart.

An existing Codex or Claude Code session can act as a CueMesh client through the shipped CLI or the HTTP API. To run Codex as a worker behind CueMesh, use the supplied generic stdio ACP preset and the explicitly installed adapter. The Claude Code preset uses CueMesh's Claude CLI integration (with `claude-acp` available as an ACP alternative). WorkBuddy Code retains the `workbuddy` and `codebuddy` presets. The native Grok CLI uses `grok agent stdio`, DeepSeek Harness uses `dsh --profile acp` and OpenMausBot uses the local Bot API. Cursor, OpenCode, Gemini CLI, GitHub Copilot, Qwen Code, Kimi CLI, Goose, Kiro CLI, Hermes Agent, OpenClaw, Cline, Qoder, Auggie, Mistral Vibe, and Pi ACP use their official stdio ACP entrypoints.

Read [channel overlays](references/channels.md) when connecting enterprise WeChat (WeCom), personal WeChat (iLink), or Feishu. Use placeholder credentials in examples. Start a live provider session, pair a channel, or send a platform message only when the user has authorized that action.

For initialization without provider credentials, check the chosen manifest, start the service, open Web Chat, and verify the agent list using the CLI. Provider replies require the selected upstream's authentication and network access.
