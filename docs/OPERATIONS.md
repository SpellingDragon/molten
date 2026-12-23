# 运维、配置与接口手册

本文汇总 `molten` 的 CLI 子命令、环境变量、启动安全校验、全量配置字段默认值、HTTP/SSE 接口结构、结构化日志字典以及多后端生产运维排障指南。架构设计见 [ARCHITECTURE.md](ARCHITECTURE.md)，协议细节见 [PROTOCOLS.md](PROTOCOLS.md)，上游驱动细节见 [DRIVERS.md](DRIVERS.md)。

## 1. CLI 子命令与环境变量

`molten` 编译为单一静态自举 Rust 二进制，运行时零 Node.js 或外部脚本依赖（除非用户显式配置以 `node` 启动外部 `dsh` CLI）。

```sh
# 启动 HTTP/SSE 网关服务（默认子命令）
molten [serve] [--config <path>] [--dir <dir>] [--host <host>] [--port <port>]

# 查看服务运行态、已加载后端、归档统计与活跃 BranchBook 分支对账
molten status [--config <path>] [--dir <dir>] [--json]

# 生成高熵网关密钥（molten_<hex>）或写入上游 API Key（未传 --key 时从 stdin 读取）
molten set-key [--config <path>] [--dir <dir>] [--generate-gateway-key] [--key <value>]

# 离线自检配置文件、状态目录权限、主/副后端可执行文件与钩子写盘能力
molten doctor [--config <path>] [--dir <dir>] [--json]

# 将客户端 stdio JSON-RPC 2.0 桥接至南向统一控制面端点 POST /v1/mcp/control
molten control-mcp [--config <path>] [--dir <dir>] [--timeout-ms <ms>]

# 内网/容器零密钥主机出站向第四端中枢注册执行面，纯桥接本地 stdio 或 HTTP 标准 MCP 服务（二者必选其一且互斥）
molten plane-worker --hub <url> --plane <id> (--mcp-stdio <cmd...> | --mcp-url <url>) [--key <key>] [--worker-id <id>] [--config <path>] [--dir <dir>]

# 算力主机出站向第四端中枢注册有状态推理槽位（承载 registered-peer 模式推理与远程 MCP 回调）
molten reasoning-worker --hub <url> --slot <id> [--kind <acp|dsh|claude-code>] [--key <key>] [--worker-id <id>] [--config <path>] [--dir <dir>]
```

内部自举子命令（由 `molten` 主进程按需派生，运维无需手动执行）：
- `molten mcp-stdio <bridge_url> <token> [log_path] [--session-id <sid>] [--timeout-ms <ms>]`：启动回环 MCP stdio JSON-RPC 2.0 服务（`local_mcp` 或只读 `local_mcp_ro`）。
- `molten hook-gate [--url <internal_hook_url>]`：作为上游 `PreToolUse` 钩子进程读取工具调用并回连 `POST /internal/hook` 执行封锁裁决。

环境变量：

| 变量名 | 兼容别名 | 默认值 | 说明 |
|---|---|---|---|
| `MOLTEN_DIR` | `BRIDGE_DIR` | `~/.config/molten` | 状态目录（存放配置、分支索引、外置块、溢写文件、补丁与日志） |
| `MOLTEN_CONFIG` | `BRIDGE_CONFIG` | 自动发现 | 显式配置文件路径；缺省按 `<state-dir>/config.toml` -> `<state-dir>/config.json` 顺序查找 |
| `MOLTEN_LOG` | `BRIDGE_LOG` | `<state-dir>/molten.log` | 主进程结构化 JSON 日志路径 |
| `MOLTEN_TRACE_DIR` | `BRIDGE_TRACE_DIR` | `<state-dir>/traces` | 设置为非空路径时启用三阶段 trace 快照落盘 |
| `GEMINI_API_KEY` | - | 无 | `gemini-api` 驱动默认读取的 API Key 环境变量（可经 `gemini_api.api_key_env` 自定义） |
| `MOLTEN_FEATURE_MULTI_PLANE` | - | `false` | 覆盖 `features.multi_plane`（`1/true/yes/on` 开启北向多 `local_mcp_{plane}` 与南向执行面/会话控制工具） |
| `MOLTEN_FEATURE_SYSCALL_INTERCEPTORS` | - | `false` | 覆盖 `features.syscall_interceptors`（开启跨执行面 `InterceptorChain` 双向钩子） |
| `MOLTEN_FEATURE_VAULT_REDACTION` | - | `false` | 覆盖 `features.vault_redaction`（开启写 `spill/` 前 `$MOLTEN_VAULT_<16-hex>` 盲化还原与南向 Vault 控制工具） |
| `MOLTEN_FEATURE_DISTRIBUTED_FABRIC` | - | `false` | 覆盖 `features.distributed_fabric`（开启 `/v1/fabric/*` 四端执行面与推理面双向互联端点） |

## 2. 配置参考

配置文件同时支持 TOML 与 JSON 格式，所有字段均通过 serde alias 同时接受 `snake_case` 与 `camelCase`。完整示例模板见仓库根目录 [config.example.toml](../config.example.toml) 与 [config.example.json](../config.example.json)。

### 启动 Fail-Closed 校验

满足以下任一风险条件时，`molten` 直接拒绝启动并返回非零退出码：
- `key` 去除首尾空白后为空字符串。
- `host` 绑定在非回环地址（非 `localhost`、`127.x.x.x`、`::1`）且 `key` 仍为示例占位值 `"CHANGE_ME"`（仅绑定回环地址时允许 `"CHANGE_ME"` 并输出启动告警）。
- `acp` 驱动启用 `mcp_only = true` 时，`<state-dir>/workspace/.agents/hooks.json` 写入或权限设置失败。
- `dsh` 驱动作为主后端或启用 `[dsh] enabled = true` 且 `mcp_only = true` 时，`<state-dir>/dsh-molten.patch.yml` 或 `<state-dir>/workspace/hooks.json` 写入失败。
- `plane_endpoints`、`execution_planes`、`reasoning_slots` 或 `fallback_slots` 违反跨表引用完整性（如 `plane_id` 非法或未在已声明的 `execution_planes` 中定义、`reasoning_slots` ID 重复、`remote-peer` 缺少合法的 `http(s)://` `peer_url`、`fallback_slots` 自引用或指向不存在的槽位、`allowed_planes`/`default_planes` 引用未知平面）。

### 顶层配置字段

| 字段 | 默认值 | 说明 |
|---|---|---|
| `host` | `"127.0.0.1"` | HTTP 监听地址 |
| `port` | `8318` | HTTP 监听端口（与本机其他桥接器并存时可改为如 `8319`） |
| `key` | `"CHANGE_ME"` | 下游网关与 `/v1/fabric/*` 互联鉴权密钥（推荐通过 `molten set-key --generate-gateway-key` 生成 `molten_*` 密钥） |
| `min_interval_ms` | `500` | 上游请求出站最小间隔（ms） |
| `jitter_ms` | `250` | 出站间隔随机抖动上限（ms） |
| `queue_timeout_ms` | `30000` | 并发节流队列最大等待超时（ms） |
| `abort_wait_ms` | `10000` | 同会话前序断连请求释放门禁的最大等待超时（ms） |
| `max_inbound_bytes` | `268435456`（256 MiB） | 入站 HTTP JSON 请求体字节上限（超限返 `413`） |
| `max_body_bytes` | `4194304`（4 MiB） | `gemini-api` 出站请求体裁剪上限 |
| `max_contents` | `200` | `gemini-api` 最大保留历史消息条数 |
| `max_latest_images` | `4` | 单轮保留最新图片数量上限 |
| `max_image_bytes` | `8388608`（8 MiB） | 单张图片字节上限 |
| `max_turn_media_bytes` | `12582912`（12 MiB） | 单轮媒体总字节上限 |
| `upstream`（alias `driver`） | `"acp"` | 默认主推理驱动：`acp`（`agy`）、`dsh`（`deepseek-harness` / `deepseek`）、`claude-code`（`claude`）、`gemini-api`（`apikey` / `gemini`）；配置非空 `reasoning_slots` 时由槽位表优先接管 |
| `capabilities` | `null` | 顶层能力覆写（`image_direct`、`safe_shutdown`），优先级低于各驱动段内的 `capabilities` |
| `features` | 全 `false` | 按需特性开关段：`multi_plane`、`syscall_interceptors`、`vault_redaction`、`distributed_fabric`（默认全部 `false` 零行为扰动） |
| `execution_planes` | `[]` | 静态执行面模板列表（支持 `[[execution_planes]]` 数组或 `{ <id> = { ... } }` 映射表；含 `id`、`description`、`params`、`inject_plane_key`）；`[acp]`、`[dsh]`、`[claude]` 及各 `reasoning_slots` 均支持可选 `default_planes` 与 `allowed_planes` 白名单 |
| `plane_endpoints` | `[]` | 执行面直连远程 HTTP MCP 绑定列表（`[[plane_endpoints]]`：`plane_id`、`mcp_url`、可选 `auth_env` 或 `token`），与 `ExecutionPlaneSpec.params` 物理隔离以防传输层 URL 注入工具参数 |
| `reasoning_slots` | `[]` | 四端分布式推理槽位列表（`[[reasoning_slots]]`：`id`、`mode` 为 `local` / `remote-peer` / `registered-peer`、`kind`、`peer_url`、`peer_key` / `peer_key_env`、`models`、`fallback_slots`、`default_planes`、`allowed_planes`）；当全部槽位均为远端/注册节点时，`molten` 可作为零本地 CLI 依赖的纯第四端中枢运行 |

### `[acp]` 段（alias `[agy]`）

| 字段 | 默认值 | 说明 |
|---|---|---|
| `bin` | `"agy"` | ACP 可执行文件路径或命令名 |
| `subcommand` | `null` | `agy` profile 默认 `"acp"`，`generic` profile 默认无子命令 |
| `profile` | `null` | 自动按 `upstream` / `bin` 推断 `"agy"` 或 `"generic"` |
| `args` | `["--dangerously-skip-permissions"]` | 传给 ACP 子进程的附加参数 |
| `cwd` | `null` | 子进程工作目录（`mcp_only = true` 时强制切换到 `<state-dir>/workspace`） |
| `effort` | `"high"` | 默认思考档位 |
| `ephemeral_effort` | `null` | 非压缩旁路请求可选降档档位（如 `"low"`） |
| `ephemeral_model` | `null` | 非压缩旁路请求可选指定模型 |
| `mcp_only` | `true` | 是否挂载 `PreToolUse` `molten hook-gate` 封锁原生工具 |
| `max_live_mcp_sessions` | `16` | 同时保活带 `local_mcp` 子进程的会话数上限（超限按 LRU 淘汰闲置会话） |
| `mcp_ready_wait_ms` | `null` | `mcp_only = true` 时默认 `3000` ms，否则 `0` |
| `mcp_ready_retries` | `1` | MCP `tools/list` 就绪握手超时重试次数 |
| `mcp_notify_timeout_ms` | `5000` | 控制面变更 `POST /notify` 超时（ms） |
| `mcp_tool_window_ms` | `null` | 并行工具调用聚合窗固定值（缺省采用自适应 `50ms` 上限 / `25ms` 静默窗） |
| `interrupt_cancel_ms` | `1500` | `tool_interrupt` 等待在途工具收尾后发 `cancel` 的宽限时长（ms） |
| `compaction_max_block_reads` | `8` | 只读压缩 MCP 单次允许分页读取的 `cb-*` 块上限 |
| `sweep_every_minutes` | `60` | 后台定期归档与临时文件清理周期（分钟） |
| `archive_after_days` | `30` | `BranchBook` 空闲分支迁入 `sessions.archive.gz` 的天数阈值 |
| `spill_retention_hours` | `24` | `spill/` 溢写文件保留时长（小时） |
| `spill_max_files` | `500` | `spill/` 最大文件数 |
| `spill_max_bytes` | `67108864`（64 MiB） | `spill/` 最大总字节数 |
| `context_orphan_hours` | `1` | 无活跃分支引用的孤儿 `context/` 目录清理时长（小时） |
| `context_max_dirs` | `200` | 冷 `context/` 目录保留数量上限 |
| `context_max_bytes` | `67108864`（64 MiB） | 冷 `context/` 目录总字节上限 |
| `tmp_retention_minutes` | `60` | 异常中断残留 `.tmp` 文件回收时长（分钟） |
| `task_retention_days` | `7` | `tasks.json` 任务台账保留天数 |
| `task_max_entries` | `500` | `tasks.json` 最大记录条数 |
| `mcp_log_max_bytes` | `5242880`（5 MiB） | `mcp.log` 单文件轮转阈值 |
| `mcp_log_keep` | `3` | `mcp.log` 历史轮转保留份数 |
| `probe_on_start` | `false` | 启动时是否主动探测上游能力 |
| `probe_timeout_ms` | `null` | 启动能力探测超时（ms） |
| `probe_image_timeout_ms` | `null` | 图片直通能力探测超时（ms） |
| `capabilities` | `null` | 针对 `acp` 后端的能力覆写（`image_direct`、`safe_shutdown`） |
| `trace` / `trace_dir` | `null` | 三阶段 trace 配置（`enabled`、`dir`、`redact` 默认 `false`、`max_entries` 默认 `200`） |

### `[dsh]` 段（alias `[deepseek_harness]`）

| 字段 | 默认值 | 说明 |
|---|---|---|
| `enabled` | `false` | 当顶层 `upstream != "dsh"` 时，设为 `true` 启用单进程双后端并存（挂载 `dsh` 为副后端） |
| `bin` | `"dsh"` | `dsh` 可执行文件路径（或使用脚本模式时的 `node` 路径） |
| `entry_script`（alias `script`） | `null` | 可选：`@deepseek-ai/dsh/lib/bin.js` 路径，作为首参数置于 `--profile` 之前 |
| `dsh_profile` | `"acp"` | 传给 `--profile` 的 profile 名称 |
| `args` | `[]` | 附加 CLI 参数 |
| `env` | `{}` | 注入 `dsh` 子进程的环境变量键值表（如透传自定义凭据环境变量） |
| `cwd` | `null` | 子进程工作目录（`mcp_only = true` 时由 `<state-dir>/workspace` 接管） |
| `home` | `null` | 可选：覆盖子进程 `DSH_HOME` 目录 |
| `effort` | `"high"` | 默认思考档位（`off`、`low`、`high`、`max`） |
| `ephemeral_effort` | `null` | 非压缩旁路可选降档档位 |
| `ephemeral_model` | `null` | 非压缩旁路可选指定模型 |
| `provider` | `"deepseek-official"` | 写入 `dsh-molten.patch.yml` 的默认上游提供方 |
| `default_model` | `"deepseek-flash"` | 写入 `dsh-molten.patch.yml` 的默认模型 |
| `models` | `["deepseek-flash", "deepseek-v4-pro"]` | 静态种子模型清单（在首次会话返回动态 `configOptions` 前提供基础目录，并做去重合并） |
| `exclude_providers` | `["magpie"]` | 从 `configOptions` 暴露模型中剔除的提供方前缀族（同时匹配 `<p>`、`<p>-*`、`<p>_*`，并内置剔除 `molten/*` 自环模型） |
| `mcp_only` | `true` | 是否自动生成 `dsh-molten.patch.yml` 禁用 15 个原生 `tool-*` 插件并写入 `workspace/hooks.json` |
| `mcp_ready_wait_ms` | `null` | `mcp_only = true` 时默认 `3000` ms，否则 `0` |
| `mcp_ready_retries` | `1` | MCP 就绪握手超时重试次数 |
| `probe_on_start` | `false` | 启动时是否主动建临时会话探测 `dsh` 动态模型目录 |
| `capabilities` | `null` | 针对 `dsh` 后端的独立能力覆写 |

凭据解析口径：

- **API Key 路由**：默认 `provider = "deepseek-official"`，`dsh` 按自身规则从继承环境（如 `DEEPSEEK_API_KEY`）、`$DSH_HOME/.credentials.yaml` 与 `.env` 解析官方 API Key。
- **桌面端账号路由**：若本机 `dsh` 桌面端已登录 DeepSeek Account，可将 `home` 指向该桌面端使用的 `DSH_HOME` 并设置 `provider = "deepseek-account"`、`default_model = "deepseek-flash"`，直接复用桌面端已存储的账号凭据，无需配置 `DEEPSEEK_API_KEY`；`profiles/acp` 不存在时会按 `dsh` 内置模板自动初始化。

### `[claude]` 段（alias `[claude_code]`）

| 字段 | 默认值 | 说明 |
|---|---|---|
| `bin` | `"claude"` | Claude Code CLI 可执行文件路径 |
| `args` | `[]` | 附加 CLI 参数 |
| `cwd` | `null` | 子进程工作目录 |
| `effort` | `"high"` | 默认思考档位 |
| `ephemeral_model` | `"claude-haiku-4-5"` | 非压缩旁路默认模型 |
| `strict_mcp` | `true` | 是否强制传入 `--strict-mcp-config` |
| `disable_native_tools` | `true` | 是否强制传入 `--tools ""` 封锁原生工具 |
| `permission_mode` | `"bypassPermissions"` | 无头运行权限模式 |
| `models` | `["claude-sonnet-4-6", "claude-opus-4-7", "claude-haiku-4-5"]` | 暴露的模型清单 |

### `[gemini_api]` 段（alias `[geminiApi]`）

| 字段 | 默认值 | 说明 |
|---|---|---|
| `api_base` | `"https://generativelanguage.googleapis.com/v1beta"` | Google Generative Language API 基地址 |
| `api_key_env` | `"GEMINI_API_KEY"` | 读取 API Key 的环境变量名 |
| `timeout_ms` | `300000` | 单次 HTTP/SSE 请求超时（ms） |

## 3. HTTP/SSE 端点与响应结构

| 端点 | 访问边界 | 说明 |
|---|---|---|
| `POST /v1/chat/completions`（`/chat/completions`） | 网关密钥（`Bearer`） | OpenAI Chat Completions（流式与非流式；支持 `x-molten-session-id` 零前缀热接管，响应头恒带 `x-molten-session-id` 与 `x-molten-backend-slot`） |
| `POST /v1/responses`（`/responses`） | 网关密钥（`Bearer`） | OpenAI Responses API（同上返回 `x-molten-session-id` 与 `x-molten-backend-slot`） |
| `POST /v1/messages`（`/messages`） | 网关密钥（`x-api-key` 或 `Bearer`） | Anthropic Messages API（支持跨 OpenAI <-> Anthropic 方言零前缀热接管同一会话） |
| `POST /v1/messages/count_tokens` | 网关密钥（`x-api-key` 或 `Bearer`） | Anthropic Token 估算接口 |
| `GET /v1/models`（`/models`） | 网关密钥 | 聚合基础模型清单（`owned_by` 按模型/后端标记 `google`、`deepseek` 或 `anthropic`） |
| `GET /v1/quota` | 网关密钥 | 主有状态驱动订阅额度快照（`gemini-api` 返回 `404`） |
| `POST /v1/mcp/control` | 网关密钥（`Bearer` 或 `x-api-key`） | 南向统一控制面 MCP JSON-RPC 2.0 端点（仅在启用 `features.multi_plane` 或 `features.vault_redaction` 时激活，否则返回 `404`） |
| `POST /v1/fabric/planes/{register,unregister,poll,result}` | 网关密钥（`Bearer` 或 `x-api-key`） | 执行面 `molten plane-worker` 出站注册、注销、长轮询领单与 MCP 结果回传（需 `features.distributed_fabric = true`，否则返回 `404`） |
| `POST /v1/fabric/reasoning/{register,unregister,poll,respond,rpc,mcp-bridge,mcp-reply}` & `GET /v1/fabric/reasoning/mcp-poll` | 网关密钥（`Bearer` 或 `x-api-key`） | 推理面 `remote-peer` 直连 RPC、`molten reasoning-worker` 出站领单与跨节点 `local_mcp_<plane>` 回调桥接（需 `features.distributed_fabric = true`） |
| `GET /health` | 免鉴权诊断 | 存活、排空、`backends[]` 槽位、`features`、`executionPlanes`、`interceptors`、MCP 会话池与清理统计 |
| `POST /internal/mcp` | 仅限回环 IP + `x-molten-mcp-token` | 回环 MCP 工具调用挂起、恢复与控制通道 |
| `POST /internal/hook` | 仅限回环 IP | `molten hook-gate` `PreToolUse` 封锁裁决通道 |

### `GET /health` 响应示例（单进程双后端模式）

```json
{
  "ok": true,
  "draining": false,
  "mode": "acp",
  "driver": "acp",
  "backends": [
    {
      "id": "acp",
      "driver": "acp",
      "primary": true,
      "models": 6,
      "cooling": false,
      "mcpOnly": true,
      "capabilities": { "image_direct": false, "safe_shutdown": true }
    },
    {
      "id": "dsh",
      "driver": "dsh",
      "primary": false,
      "models": 4,
      "cooling": false,
      "mcpOnly": true,
      "capabilities": { "image_direct": false, "safe_shutdown": true }
    }
  ],
  "protocols": ["openai-chat", "openai-responses", "anthropic-messages"],
  "models": 10,
  "cooling": false,
  "features": {
    "multiPlane": false,
    "syscallInterceptors": false,
    "vaultRedaction": false,
    "distributedFabric": false
  },
  "executionPlanes": {
    "enabled": false,
    "allowedPlanes": null,
    "templates": [],
    "bindings": []
  },
  "interceptors": {
    "enabled": false,
    "interceptors": 0,
    "calls": 0,
    "shortCircuits": 0,
    "results": 0,
    "mutations": 0
  },
  "branches": 3,
  "live": ["sess-a1b2"],
  "liveCount": 1,
  "busySessions": 0,
  "mcpActiveCallbacks": 0,
  "mcpPools": 2,
  "mcpSessions": 1,
  "mcpCompactionTokens": 0,
  "maxLiveMcpSessions": 16,
  "mcpReadyGate": true,
  "mcpOnly": true,
  "sweep": null
}
```

当配置多后端时，顶层 `cooling` 仅在**全部** `backends[]` 同时处于冷却期时才为 `true`；单个后端限流可从 `backends[*].cooling` 精确观测。

## 4. 结构化日志字典

`<state-dir>/molten.log` 采用按行 JSON 记录，核心检索字段如下：

| 字段 | 常见取值与含义 |
|---|---|
| `rid` | 8 位十六进制单次 HTTP 请求追踪 ID（后台归档/系统事件记 `"-"`） |
| `backend` | 实际承接本轮推理的 `BackendSlot` ID（如 `"acp"`、`"dsh"`、`"claude-code"`） |
| `how` | 主链路：`branch` / `continue` / `replay` / `ephemeral` / `tool_suspend` / `tool_resume` / `tool_replay` / `tool_interrupt` / `tool_orphan`；内建工具：`mcp_list` / `mcp_call` / `mcp_control` / `mcp_runtime` / `mcp_context_block` / `mcp_task_result`；生命周期：`mcp_ready_delayed` / `hook_denied` / `session_discarded` / `archived` / `temp_cleaned` / `shutdown` / `models` / `quota` |
| `why` | 分支与分流原因：`new` / `fork` / `backend-switch` / `queued-user` / `tool-image` / `session-gone` / `session-title` / `compaction` / `timeline-report` / `auto-review` / `suggestion` / `skill-suggestion` / `session-recap` |
| `status` | HTTP 响应码（如 `200`、`424` 凭据缺失/账号拒绝、`429` 限流/忙锁、`499` 客户端断连、`502` 上游故障、`503` 就绪超时或重启排空、`504` 超时取消） |
| 诊断指标 | `session`、`model`、`start`、`sent`、`prompt_bytes`、`dropped_blocks`、`resumed_notices`、`loaded`（热恢复命中记 `1`）、`round`、`tool`、`bg`、`section`、`ms`、`err` |

## 5. 生产运维与故障排查

### 与既有桥接实例及 `magpie` 网关并存部署

1. 若本机 `127.0.0.1:8318` 已运行其他本地代理，可在 `~/.config/molten/config.toml` 将 `port` 设为 `8319`，并开启 `[dsh] enabled = true`、`exclude_providers = ["magpie"]`。
2. 启动后校验双后端健康与防环目录：
   ```sh
   molten doctor
   curl -s http://127.0.0.1:8319/health
   curl -s -H "Authorization: Bearer <key>" http://127.0.0.1:8319/v1/models
   ```
   确认返回的 `data[*].id` 中同时包含 `acp` 与 `dsh` 模型，且**不含**任何 `molten/*` 或 `magpie` 反向代理模型。

### 常见状态码排障

- **`424 Failed Dependency`（`upstream backend credential missing` / `upstream refused the account`）**：
  - 含义：目标后端未登录或缺少上游 API Key（例如 `dsh` 使用 `deepseek-official` 路由但运行环境中未设置 `DEEPSEEK_API_KEY`，或 `agy` 登录态失效）。
  - 处置：在 `[dsh.env]` 或服务启动环境中补齐上游凭据；若本机 `dsh` 桌面端已登录 DeepSeek Account，可改用上文 `provider = "deepseek-account"` 与对应桌面端 `home`。也可重新登录对应上游 CLI；若触发了 `401`/`403` 600 秒保护冷却，修复凭据后可删除 `<state-dir>/cooldown-<backend>.json` 立即恢复。
- **`503 Service Unavailable`（`Retry-After: 2`）**：
  - 含义：上游子进程首次拉起较慢，`local_mcp` 未在 `mcp_ready_wait_ms` 内完成 `tools/list` 握手。
  - 处置：冷启动机器可适当调大 `mcp_ready_wait_ms`（如 `5000`）或 `mcp_ready_retries`（如 `2`）。
- **`429 Too Many Requests`**：
  - 若错误消息为 `another request in the same session is still in flight`，检查下游客户端是否对未透传唯一 `X-Session-Id` 的并发子代理共用了完全相同的首条 `user` 消息。

### 优雅重启、隔离调试与 Trace 脱敏

- **优雅排空重启**：向 `molten` 发送 `SIGTERM` 后，服务自动置 `draining = true`（新请求返回 `503 Retry-After: 3`），把在途已发送轮次的最新 `v=2` 检查点持久化写入 `sessions.json`，取消上游在途调用并关闭全部 `local_mcp` 池；重启后下一轮请求将通过 `session/load` 或 `session/resume` 无缝热恢复。
- **隔离联调**：验证新配置或升级上游 CLI 时，务必使用独立 `MOLTEN_DIR=/tmp/molten-dev` 与 `--port` 启动临时实例，切勿直接覆盖正在承载活跃会话的状态目录。
- **Trace 隐私安全**：`[acp.trace]` 默认 `redact = false`，会在 `0600` 快照中保留原始请求头与会话正文。排查完毕后应立即关闭并清理 `<state-dir>/traces/`；向外部提交 Issue 或 PR 前必须设置 `redact = true`。
