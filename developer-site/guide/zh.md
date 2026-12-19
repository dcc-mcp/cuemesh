# 中文快速接入

用同一个 CueMesh 服务接入聊天机器人、浏览器扩展和 DCC Buddy。管理员给每个应用分配独立密钥，绑定账号、工作区、服务别名和操作权限。服务端保管上游凭据。

## 先查权限

将应用密钥放在进程环境变量 `CUEMESH_APP_KEY` 中。以下命令只查询当前应用能看到的路由。

```sh
export CUE=http://127.0.0.1:7474
curl --fail-with-body -sS "$CUE/v1/services" \
  -H "Authorization: Bearer $CUEMESH_APP_KEY"
```

从 `data` 中找到目标 `alias`，再核对 `capabilities`。只要模型列表中出现某个名称，仍不足以判断它支持哪种对话协议。

## 选择入口

- 现有 OpenAI 或 Anthropic 客户端按[模型协议](./model-gateway.md)调整地址、密钥和模型别名。先查[兼容矩阵](./compatibility.md)，再决定是否启用流式和工具调用。
- 同厂商读取可以保留已支持的路径。跨厂商业务使用 `work.get`。参见 [ShotGrid 与两套 Multica 的绑定](./connections.md)。内网不可用时停止请求，禁止改投云端。
- [企微群聊与 DCC 宿主](./super-agent.md)需要验证当前身份、会话和目标实例。历史消息不能授权操作。使用[外部记忆](./memory-providers.md)前要核对出域授权和删除语义。
- 从零[编写插件](./plugin.md)，用本地回环测试请求和拒绝路径。Agent 可直接下载 [Markdown 索引和协议文件](./contracts.md)。

出现超时、授权失败或换绑冲突时，按[排查手册](./troubleshooting.md)核对原连接和[用量记录](./usage-analytics.md)，不要盲目重试写操作。
