# CueMesh 扩展接入手册

用同一个工单号 `ART-1`，分别读内网和云端 Multica，再看两边各产生了多少次请求。接入 DCC Buddy 或自己的脚本时，可以先跑下面的离线演练，再把只读客户端接到已核准的测试网关。

## 先跑通一遍

在 CueMesh 仓库根目录运行。需要 Python 3.10+ 标准库和包含网关、`service-package`、按连接用量的 CueMesh 可执行文件。下例使用 Windows 调试构建，macOS 和 Linux 去掉 `.exe`。也可把 `--binary` 换成已有构建的路径。只有需要从源码构建时才运行 `cargo build -p cuemesh-cli`。

```sh
python -B examples/gateway/cookbook_smoke.py --binary target/debug/cuemesh.exe
```

[演练脚本](../examples/gateway/cookbook_smoke.py)复制程序到临时目录，用随机端口、临时主目录、独立密钥和空的工具搜索路径启动 CueMesh。它在写入临时配置前把所有 HTTP 上游替换为 `127.0.0.1`，复用仓库的 [Echo 服务](../examples/gateway/plugin.py)和示例描述文件。无需登录或修改现有服务。脚本结束时关闭自己的进程并清理临时目录。请勿用 `-O` 禁用断言。

默认演练检查缺少 `gh` 时的行为。有本地 `rustc` 和链接器时再运行第二条，临时编译[离线 gh 替身](../examples/service-package/gh_fixture.rs)，校验固定的只读命令，返回一条虚构 PR。两种模式都不使用个人 GitHub 账号。

```sh
python -B examples/gateway/cookbook_smoke.py --binary target/debug/cuemesh.exe --github-fixture
```

成功时退出码为 0，末尾应包含以下几行。`comments=1` 是回环服务内存中的计数。若测试中断，检查构建版本和失败的断言，在新的临时目录重跑即可。

```text
guards: wrong connection 409, missing usage lock 400, no grant 403
write: pending 202, app review 401, changed 403, allowed 200, replay 409, comments=1
MCP: initialize, notifications/initialized, tools/list -> sa_discover
read echo {"matched": true}
plugin: install, enable, grant, doctor, revoke 404, rollback OK
```

## 把只读客户端接到自己的测试网关

[客户端 cookbook.py](../examples/gateway/cookbook.py)只连接本机指定端口，不走环境代理、不跟随重定向、不自动重试。它只提供 `directory`、`read`、`usage` 三种命令，输出必要字段，省略工单正文、PR 标题和原始错误体。即使监听在本机，网关也可能调用外部服务。运行前确认监听进程可信、目标属于测试环境；仅体验时只运行上面的演练。

1. 运维人员按[网关配置](service-gateway.md)准备私有 `CUEMESH_GATEWAY_FILE`，在启动前设置绝对路径。每个应用使用独立的高熵 `cmgw_` 密钥，注册表只保存密钥原始字节的 SHA-256 小写十六进制摘要。上游密钥由服务端解析 `secret_ref`，管理凭据单独保管。
2. [desktop.json](../examples/gateway/desktop.json) 包含两套 Multica、Magpie 和 GitHub。[routes.json](../examples/gateway/routes.json) 含 ShotGrid 和写入示例。演练只取后者的 `fpt-studio` 连接和 `production` 绑定补入前者，另在隔离环境给 `issues` 添加 `work.comment`。日常只读应用只授予所需读能力。不要整份拼接两个注册表，重复 ID、别名或密钥摘要会使配置失效。
3. 通过受信的密钥注入机制给客户端进程提供 `CUEMESH_APP_KEY`，不要把密钥写进命令、日志、源码或 MCP 参数。示例端口 `7474` 仅用于下列独立调用，演练的随机端口会随进程退出而失效。

```sh
python -B examples/gateway/cookbook.py --port 7474 directory Multica
python -B examples/gateway/cookbook.py --port 7474 read lan --session task-17
python -B examples/gateway/cookbook.py --port 7474 usage lan
```

### 01–11 · 发现、读取和用量

下表的命令都接在 `python -B examples/gateway/cookbook.py --port 7474` 后。输出来自全新演练，目录只摘录关键字段。实际值随授权和测试数据变化。

| 例 | 命令 | 请求 | 输出或检查点 |
| --- | --- | --- | --- |
| 01 | `directory` | `GET /v1/services` | 初始 5 行，未授权的 Echo 不可见 |
| 02 | `directory Multica` | `GET /v1/services?q=Multica` | `issues → multica-lan` 和 `cloud-issues → multica-cloud` |
| 03 | `directory Monica` | `GET /v1/services?q=Monica` | 只命中 `issues`，Monica 是该连接的检索别名 |
| 04 | `read lan --session task-17` | `issues/work.get`，`{"id":"ART-1"}` | `{"connection":"multica-lan","ids":["ART-1"]}` |
| 05 | `usage cloud` | `GET /v1/services/cloud-issues/work.get/usage` | `{"connection":"multica-cloud","requests":0}` |
| 06 | `read cloud` | `cloud-issues/work.get`，`{"id":"ART-1"}` | `{"connection":"multica-cloud","ids":["ART-1"]}` |
| 07 | `read models` | `magpie/models.list`，`{}` | `{"models":["magpie"]}`，仅核验模型列表，没有生成请求 |
| 08 | `read pulls` | `github/github.pulls.list`，`{}` | 启用离线替身时返回 `{"pulls":[1]}`，默认用 `directory github` 验证 `dependency_missing` |
| 09 | `read tasks` | `production/work.list`，`{}` | `{"connection":"fpt-studio","ids":["7"]}` |
| 10 | `read task` | `production/work.get`，`{"id":"7"}` | `{"connection":"fpt-studio","ids":["7"]}`，ID 为字符串 |
| 11 | `usage lan`、`usage cloud`、再 `usage lan` | 各自的 `work.get/usage` | `requests` 依次为 `1、1、1`，查用量不会增加次数 |

**接入规则**。读能力统一用 `POST /v1/services/{alias}/{capability}`，请求体为 JSON 对象。所有网关请求使用应用 Bearer 凭据。客户端先检查目录顶层 `gateway_version: 1`，再按 `READS` 中审核过的别名、连接 ID、协议、版本和能力精确匹配，拒绝 `writes` 中的操作。目录搜索只做筛选，不自动选第一条。`configured` 表示配置存在，`available: null` 表示尚未探测。更换测试项目时先核对目录，再改 `READS` 对应行。

- **两套 Multica**。用 `X-CueMesh-Connection` 指明实例，可加 `X-CueMesh-Session` 固定会话目的地。按应用身份、连接和对象 ID 区分缓存。即便标识相同，也不能用云端结果替代内网结果。网关会校验返回的工作区和工单身份。该接口支持按 ID 或标识读取，没有 Multica 列表操作。
- **Magpie 和 GitHub**。`models.list` 只有在上游列表包含绑定的模型时才返回公开别名。GitHub 只读固定仓库的前 20 条开放 PR，调用方不能指定仓库、拼接查询或写入。服务端缺少 `gh` 时先处理依赖，勿改用个人令牌绕过绑定。
- **ShotGrid**。`production` 是示例别名，演练仅查询回环项目 42。列表请求取第一页，最多 50 条，网关校验每条任务的项目关系。单条查询使用正整数的字符串形式。
- **按连接用量**。`GET /v1/services/{alias}/{capability}/usage` 必须带 `X-CueMesh-Connection`，无查询串、无请求体。响应仅含 `connection` 和 `summary`，客户端提取 `summary.requests`。统计限定在当前账号、租户、工作区、应用、别名、连接和能力，排除外部上报。请求次数并不等于令牌数或业务操作数，例如评论会先查工单再提交。详见[目录契约](desktop-integrations.md)。

## 12 · 用 CLI 安装插件，单独授权，再撤销

演练已自动执行以下步骤。复现时仅在临时副本中操作，由运维 CLI 持有 `--gateway` 和 `--trust` 文件路径。表中参数接在 `cuemesh service-package --gateway gateway.json --trust trust.json` 后。示例的 `echo.json`、`gateway.json` 和 `trust.json` 必须来自同一份隔离配置，`probe.json` 内容为 `{"text":"hello"}`。

| 步骤 | 输入 | 结果 |
| --- | --- | --- |
| 核对 | `doctor` | 确认主机平台、描述文件版本和 `gh_on_path` |
| 离线安装 | `install example-echo 1.0.0 --file echo.json` | 校验后暂存，未授权 |
| 启用 | `enable example-echo 1.0.0` | 添加连接，`directory echo` 仍为 `[]` |
| 授权 | 在指定应用的 `bindings` 中添加下方对象，同目录原子替换注册表 | 客户端可发现 `echo` |
| 验证 | `doctor --probe http://127.0.0.1:7474 --alias echo --read echo.read --input probe.json` | `verified_read.connection` 为 `example-echo`。此步需要测试应用密钥 |
| 调用 | 客户端 `read echo` 向 `echo/echo.read` 发送 `{"text":"hello"}` | 网关返回 `{"echo":"hello"}`，客户端输出 `{"matched":true}` |
| 撤销 | 移除该绑定并原子替换注册表 | 客户端发现不到绑定，直接请求旧地址返回 404 |
| 回滚 | `rollback example-echo` | 首次安装且已解绑时移除连接，其他连接保留 |

```json
{"alias":"echo","connection":"example-echo","capabilities":["echo.read"]}
```

插件服务实现 [`POST /v1/invoke`](../examples/gateway/plugin.schema.json)，校验独立的服务端凭据。读能力放在 `operations`，变更能力放在 `writes`，两者不能重叠。插件写入也必须锁定连接并审批，插件还应在产生副作用前持久化收到的作用域内 `idempotency_key`。

只有自建回环夹具会当场为随机端口重算摘要。接入外部包时，运维人员应通过独立可信渠道核对描述文件原始字节的 SHA-256、版本、来源、调用地址和密钥引用。摘要不符就停下。撤销在线访问需要移除绑定，仅删除信任条目不会关闭已启用连接。已发出的请求和远端副作用不随回滚撤销。详见[插件包管理](plugin-packages.md)。

## 13 · 在隔离环境验证审批和幂等

运行上面的演练即可执行 `check_write`。只读客户端没有写命令。以下为临时夹具中的协议记录，真实扩展应将申请和审核交给不同的授权主体。

```http
POST /v1/services/issues/work.comment HTTP/1.1
Content-Type: application/json
X-CueMesh-Connection: multica-lan
X-CueMesh-Session: task-17
Idempotency-Key: fixture-1

{"connection":"multica-lan","id":"ART-1","content":"fixture"}
```

1. 认证头已省略。首次返回 `202 {"status":"requires_approval","approval_id":"apr_…"}`，评论数仍为 0。保留原始请求、审批 ID 和幂等键。等待审核，不轮询重发写入。
2. 应用密钥调用 `POST /api/v1/approvals/{id}` 在夹具中返回 401。独立审核者核对目标、操作、内容和请求指纹后决定 `allow` 或 `deny`。夹具仅用临时管理身份模拟 `{"decision":"allow","decided_by":"fixture-reviewer"}`。不要把这项权限交给扩展。
3. 审批通过后，原请求只追加 `X-CueMesh-Approval`，值为返回的审批 ID。改动正文会得到 403。完全相同的已批准请求返回 200，含 `comment_id: "comment-1"`。夹具故意再发一次得到 409，回环服务累计只收到一条评论。
4. 网关会在上游 I/O 前占用一次性写入资格。超时、断连或进程崩溃后先由人工核对工单、审批和审计记录。禁止自动换新键补发。拒绝或授权撤销后停止操作。

## 14 · 用 MCP 发现工具

演练中的 `check_mcp` 使用隔离的管理身份访问 `POST /mcp/super-agent`。网关应用密钥只用于应用授权范围内的服务请求。请勿把管理凭据放进桌面插件。下面每行是一条独立 JSON-RPC 请求，后两次请求带回首次响应的 `mcp-session-id` 和协商的 `MCP-Protocol-Version`。

```jsonl
{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"cookbook","version":"1"}}}
{"jsonrpc":"2.0","method":"notifications/initialized"}
{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}
```

期望依次得到 `result.serverInfo.name = "super-agent"`、HTTP 202、`result.tools` 中含 `sa_discover`。仅发现工具，不执行工具、不派发任务。需要 stdio 的受信宿主可按 [MCP 契约](super-agent-mcp-contract.md)启动 `cuemesh mcp --mode super-agent`。若应用只需要已绑定 DCC Buddy 的工具元数据，也可按[本地服务](local-services.md)单独授权 `local` 协议的 `tools.list`，输入 `{"server_id":"scene"}`，读取 `tools.complete`；该能力没有执行权限。

## 失败后如何恢复

| 信号 | 下一步 |
| --- | --- |
| 400 | 检查 JSON 类型、重复请求头和查询参数。用量缺少连接头会返回 400 |
| 401 / `authorization_required` | 分别检查应用密钥是否轮换、服务端上游密钥引用是否可解析。不要打印密钥 |
| 403 | 刷新授权列表，确认能力和审批是否匹配。演练中云端 `work.comment` 未授权 |
| 404 | 重新读取目录，区分已撤销绑定、对象不存在和旧构建缺少用量路由。不要为了补统计重跑原操作 |
| 409 | 读取时核对连接和会话，确认新目的地后才开始新会话。写入时先查原请求结果，禁止自动重放 |
| 429 / 502 / 503 / 504 | 暂停调用。检查限流、工作区或项目匹配、依赖、计量容量和上游健康。MCP 503 还需核对插件是否启用。仅在确认安全后重试读取 |
| 501 | 核对连接协议、版本和支持的能力，勿自动切换到另一套连接 |
