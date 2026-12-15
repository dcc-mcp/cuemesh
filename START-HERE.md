# Start CueMesh

Read the [first-run walkthrough](skills/cuemesh-quickstart/references/first-run.md)
to launch the Windows executable or Docker image, choose a local runtime
(Claude Code, Codex, WorkBuddy Code, Grok Bot, Cursor, OpenCode, Gemini CLI,
GitHub Copilot, Qwen Code, Kimi CLI, Goose, Kiro CLI, Hermes Agent, OpenClaw,
Cline, Qoder, Auggie, Mistral Vibe, Pi ACP, DSH, OpenMausBot), and verify that CueMesh restores
the same conversation after restart.

- Run `.\cuemesh.exe serve` for the local API defaults, or add `--web-enabled true`
  (or `CUEMESH_WEB_ENABLED=true`) and open `http://127.0.0.1:7474/`. Web Chat
  runs from the executable or image when enabled, and the lightweight Console is
  at `/console`.
- Find the ACP runtime and `type: model-api` presets (`magpie`, `openai-responses`, `openai-api`, `anthropic-api`, `gemini-api`) in `examples/integrations/`.
- Add WeCom, personal WeChat, or Feishu from `examples/channels/` using the
  [channel instructions](skills/cuemesh-quickstart/references/channels.md).
- Install [the quickstart Skill](skills/cuemesh-quickstart/SKILL.md) in Codex
  or Claude Code if you want the coding agent to help you operate CueMesh.
