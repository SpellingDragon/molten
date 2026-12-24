# 上游推理驱动规范

`molten` 在 `crates/molten-drivers` 中通过异步 `ReasoningDriver` trait 对接多类上游推理运行时。顶层配置字段 `upstream`（兼容别名 `driver`）指定主推理驱动；当主驱动不为 `dsh` 且 `[dsh] enabled = true` 时，`molten` 在同一进程内并存挂载 `dsh` 作为第二推理后端。

## 1. 内置驱动总览

| `upstream` 值 | 兼容别名 | 传输协议 | 有状态分支 / 回环 MCP | 原生工具封锁机制 | 配额查询 `/v1/quota` |
|---|---|---|---|---|---|
| `acp` | `agy` | ACP v1 stdio JSON-RPC | 支持（`session/load` + 共享 `_meta` 令牌池） | `mcp_only = true` + `.agents/hooks.json` + `molten hook-gate` | 支持（`agy` profile） |
| `dsh` | `deepseek-harness`、`deepseek` | `dsh --profile acp` stdio JSON-RPC | 支持（`session/resume` + 按会话 1:1 令牌池） | `mcp_only = true` + `dsh-molten.patch.yml` 禁用 15 个 `tool-*` 插件 + `workspace/hooks.json` | 不支持 |
| `claude-code` | `claude` | CLI `stream-json` | 支持（`--session-id` / `--resume` + 1:1 令牌池） | `--tools ""` + `--strict-mcp-config --mcp-config <loopback.json>` | 不支持 |
| `gemini-api` | `apikey`、`gemini` | HTTPS `v1beta` REST / SSE | 不支持（无状态直连） | 无上游原生工具 | 返回 `404` |

## 2. `acp` 驱动（别名 `agy`）

面向支持 Agent Client Protocol v1 的本地有状态 CLI（如 `agy acp`、`gemini --experimental-acp`、`codebuddy --acp`）。

### Profile 与命令行构造

- `profile` 缺省时：若 `upstream` 为 `"agy"` 或 `acp.bin` 可执行文件名包含 `"agy"`，自动推断为 `agy`；否则推断为 `generic`。
- `subcommand` 缺省时：`agy` profile 自动附带子命令 `"acp"`，`generic` profile 不附加子命令（显式设置 `subcommand = ""` 可强制关闭）。
- `args` 默认 `["--dangerously-skip-permissions"]`；对接非 `agy` 的通用 ACP 运行时时应按目标 CLI 参数覆写。

### 会话生命周期与进程组监管

驱动通过长连接 stdio JSON-RPC 调用以下 ACP 方法：
- `session/new`：新建上游会话并挂载 `local_mcp`（大型压缩旁路仅挂载只读 `local_mcp_ro`）。
- `session/load`：进程重启或空闲 MCP 子进程被 LRU 回收后，按原 `session_id` 热恢复持久化会话。
- `session/set_model`：按请求模型与思考档位动态切换模型。
- `session/prompt`：投递经 32 KiB 预算裁剪与行首 `/` 零宽转义后的 `PromptBlock` 序列。
- `session/cancel`：客户端断连、轮中打断（`tool_interrupt`）或历史回退（`rewind`）时取消在途推理（宽限时间由 `interrupt_cancel_ms` 控制，默认 `1,500 ms`）。
- `session/close`：销毁 `ephemeral` 旁路会话或已废弃分支。

Unix 平台通过 `setsid` 将上游 CLI 放入独立进程组，超时或服务退出时按 `SIGTERM -> 宽限等待 -> SIGKILL` 完整回收整棵子进程树。`mcp_only = true` 时：
- 启动前原子写入 `<state-dir>/workspace/.agents/hooks.json`，将 `PreToolUse` 指向 `<molten-bin> hook-gate --url http://127.0.0.1:<port>/internal/hook`。
- 发送首轮 `session/prompt` 前等待 `local_mcp` 完成 `tools/list` 握手（默认 `mcp_ready_wait_ms = 3,000`，重试 `mcp_ready_retries = 1`）。
- 活跃带 MCP 子进程的会话数超过 `max_live_mcp_sessions`（默认 `16`）时，按 LRU 向最久未用且非忙的池发送退出指令，同时保留 `BranchBook` 与 `context/` 外置块。

### 能力探测与覆写

`probe_on_start` 默认 `false`。可通过顶层 `[capabilities]` 或优先级更高的 `[acp.capabilities]` 显式覆写：
- `image_direct`（默认 `false`）：声明工具结果内联图片能否经 `tool_resume` 直通回传上游。
- `safe_shutdown`（默认 `true`）：声明回环 MCP 子进程是否支持优雅退出通知。

## 3. `dsh` 驱动（`dsh --profile acp`，别名 `deepseek-harness` / `deepseek`）

面向 DeepSeek Harness CLI 的 ACP 模式（`dsh --profile acp`），既可作为独立主驱动（`upstream = "dsh"`）运行，也可在 `upstream = "acp"` 下设置 `[dsh] enabled = true` 作为同进程第二推理后端运行。

### 启动参数、环境变量与原生插件封锁

驱动构造子进程命令的顺序为：

```sh
<dsh.bin> [<dsh.entry_script>] --profile <dsh.dsh_profile> [--patch <state-dir>/dsh-molten.patch.yml] [dsh.args...]
```

- 支持直接调用全局 `dsh` 二进制，或令 `bin = "node"` 并通过 `entry_script` 指定 `@deepseek-ai/dsh/lib/bin.js` 入口脚本。
- 默认注入环境变量 `DSH_PERMISSION_MODE=danger-full-access`（避免无头 stdio 子进程卡在交互式终端确认），可选通过 `dsh.home` 覆写 `DSH_HOME`，并合并 `dsh.env` 自定义环境变量。`provider` 支持 `deepseek-official`（官方 API Key 路由）与 `deepseek-account`（复用本机 `dsh` 桌面端已登录的 DeepSeek Account 凭据，无需 `DEEPSEEK_API_KEY`；配合 `home` 指向桌面端 `DSH_HOME`）。
- **双层原生工具封锁（`mcp_only = true`）**：
  1. 启动前在 `<state-dir>/dsh-molten.patch.yml` 原子生成 Cordis 补丁文件，显式禁用 `dsh` 内置的全部 15 个原生 `tool-*` 插件（文件读写、编辑、Shell、Glob/Grep、Web、子代理与工作流执行插件），并写入 `provider` 与 `default_model` 默认路由。
  2. 同时在隔离工作区写入 `<state-dir>/workspace/hooks.json`，挂载 `molten hook-gate` 作为纵深防御门禁。

### `configOptions` 模型/档位发现、防环过滤与会话回环

- **动态模型与档位协议**：`dsh --profile acp` 在 `session/new` 或 `session/resume` 响应的 `configOptions` 数组中返回可用模型（`value` 形如 JSON 二元组 `["deepseek-account", "deepseek-flash"]` 或 `["deepseek-official", "deepseek-v4-pro"]`）与思考档位选项（`off`、`low`、`high`、`max`）。切模与切档通过 ACP `session/set_config_option` 完成；若上游未返回动态目录则回退使用 `dsh.models` 静态种子列表。
- **防环过滤（Anti-Loop）**：当本机前置网关（如 `magpie`）将已注册的提供方与 `molten/*` 模型写回共享配置（如 `cordinate` / `dsh` 配置）时，`dsh` 的 `configOptions` 会重新上报这些条目。`molten` 在摄入模型目录时自动执行双重过滤：
  1. 剔除提供方名称匹配 `exclude_providers`（默认 `["magpie"]`）及其连字符/下划线前缀族（`magpie-*`、`magpie_*`）的全部条目。
  2. 无条件剔除模型 ID 以 `molten/` 开头的自引用条目。
- **按会话 1:1 回环令牌池与 `ping` 兼容**：与在每次 `tools/call` 中附带 `_meta` 路由令牌的 `agy` 不同，`dsh --profile acp` 发起的 MCP `tools/call` 不携带 `_meta` 且会发送 JSON-RPC `ping` 心跳。`dsh` 驱动启用 `uses_per_session_mcp_pool() = true`，为每个上游会话派生带 `--session-id <sid>` 与专属令牌的 `molten mcp-stdio` 实例，并在 `molten-mcp::stdio` 内原生响应 `ping`，实现零歧义的并发会话工具挂起与恢复。
- **热恢复与回退**：非 live 分支续接时优先调用 `session/resume`；若上游会话已被清理导致恢复失败，`TurnEngine` 自动回退为新建会话并重灌完整规范化历史（`resume_rebuild`）。

## 4. `claude-code` 驱动（别名 `claude`）

面向本机已登录或已配置凭据的 Claude Code CLI，以单轮无头流式 JSON 子进程结合会话续接参数运行：

```sh
claude -p \
  --output-format stream-json \
  --verbose \
  --include-partial-messages \
  --tools "" \
  --strict-mcp-config \
  --mcp-config <loopback.json> \
  [--session-id <id> | --resume <id>]
```

- **原生工具封锁**：默认 `disable_native_tools = true`（传入 `--tools ""`）且 `strict_mcp = true`（传入 `--strict-mcp-config` 仅加载每会话生成的 `<loopback.json>`），确保全部工具调用均经 `molten mcp-stdio` 回环至下游客户端。
- **有状态续接与中断恢复**：以 `session_started` 追踪子进程落盘状态——新会话首次 `spawn` 传入 `--session-id <uuid>` 并在进程拉起后立即标记已启动；后续无论是常规续轮还是 `tool_interrupt` 取消后重入，一律切换为 `--resume <uuid>`，消除 `--session-id` 重复占用冲突。若上游本地会话文件损坏导致单会话 RPC 失败，`TurnEngine` 在首包发出前自动于同槽位基于 `BranchBook` 历史与最新请求体静默重建一次新会话重试（不计入槽位级熔断冷却）。
- **默认参数**：`bin = "claude"`、`effort = "high"`、`ephemeral_model = "claude-haiku-4-5"`、`permission_mode = "bypassPermissions"`、`models = ["claude-sonnet-4-6", "claude-opus-4-7", "claude-haiku-4-5"]`。

## 5. `gemini-api` 驱动（别名 `apikey` / `gemini`）

直接通过 HTTPS 调用 Google Generative Language `v1beta` 接口（默认 `api_base = "https://generativelanguage.googleapis.com/v1beta"`，密钥环境变量默认 `GEMINI_API_KEY`，超时默认 `300,000 ms`）：

- 非流式请求调用 `generateContent`，流式请求调用 `streamGenerateContent?alt=sse`。
- 无状态直连模式：不维护 `BranchBook`、不派生 `local_mcp`、不写 `context/` 外置块与任务台账；`GET /v1/quota` 固定返回 `404`。
- 请求预算裁剪：先按 `max_contents`（默认 `200`）截断历史轮次，再按 `max_body_bytes`（默认 `4 MiB`）裁剪消息体（至少保留末尾 2 条），并按 `max_latest_images`（`4`）、`max_image_bytes`（`8 MiB`）、`max_turn_media_bytes`（`12 MiB`）限制内联与远程抓取图片体积。
- Schema 清洗与思考预算：将下游 `tools[].function` 转换为 `functionDeclarations`（递归剥离 `$schema`、`additionalProperties`、`strict`）；将 `reasoning_effort` 在 `gemini-2.5` / `gemini-3` 系列上映射为 `thinkingConfig.thinkingBudget`（`low = 1024`、`medium = 8192`、`high = 24576`、`xhigh = 32768`）。
- 停止原因映射：`STOP -> stop`、`MAX_TOKENS -> length`、`SAFETY` / `RECITATION` / `BLOCKLIST` / `PROHIBITED_CONTENT -> content_filter`。

## 6. 单进程双后端并存与跨后端迁移

当 `upstream = "acp"` 且 `[dsh] enabled = true` 时，`molten` 同时挂载 `acp`（主后端）与 `dsh`（副后端）两个 `BackendSlot`：

```mermaid
flowchart LR
  IN["Request: model + X-Session-Id"] --> P{"Explicit {backend}/{model}?"}
  P -- "acp/* or dsh/*" --> TARGET["Select named BackendSlot"]
  P -- "Bare model (with optional effort suffix)" --> CAT{"Match backend model catalog"}
  CAT -- "Matched dsh model" --> B_DSH["BackendSlot: dsh"]
  CAT -- "Matched acp model or fallback" --> B_ACP["BackendSlot: acp (primary)"]
  TARGET --> CHK{"Existing branch on other backend?"}
  B_DSH & B_ACP --> CHK
  CHK -- "Same backend" --> CONT["continue (incremental turn)"]
  CHK -- "Different backend" --> SW["branch (why = backend-switch, full history replay)"]
```

1. **模型路由优先级**：
   - 显式前缀优先：`dsh/<model>`（如 `dsh/deepseek-flash`、`dsh/deepseek-v4-pro-max`）路由至 `dsh` 槽位；`acp/<model>`（如 `acp/gemini-2.5-pro-high`）路由至 `acp` 槽位。
   - 目录匹配次之：剥离档位后缀 `-(none|low|medium|high|xhigh|max)` 后在各 `BackendSlot` 已发现的模型表中查找归属后端。
   - 未知模型兜底：若各后端目录均未命中，回退交由主后端（`primary = true`）尝试刷新或报错。
2. **跨后端平滑迁移（`why = "backend-switch"`）**：若当前会话此前在 `acp` 建立了活跃分支，下一轮用户将模型切换为 `deepseek-flash`，`TurnEngine` 会主动销毁旧 `acp` 分支句柄，在 `dsh` 槽位开启新会话并注入完整规范化历史，新生成的 `BranchRecord` 更新 `backend = Some("dsh")`。
3. **凭据缺失快速失败与冷却隔离**：若某后端缺少上游 API Key（如 `dsh` 未配置 `DEEPSEEK_API_KEY` 返回 `No API key` / `not authenticated`）或账号被上游 `401`/`403` 拒绝，`TurnEngine` 立即向客户端或前置网关返回 HTTP `424 Failed Dependency`（避免无意义重试等待），且冷却状态仅作用于故障后端槽位。

## 7. 扩展新 `ReasoningDriver`

1. 在 `crates/molten-core/src/config.rs` 的 `UpstreamKind` 与 `MoltenConfig` 中增加驱动枚举值、别名解析、配置结构体及 `validate` 校验。
2. 在 `crates/molten-drivers` 新建模块实现 `ReasoningDriver` trait：
   - 遵守工作区 `unsafe_code = "deny"`（仅 `molten-drivers` 内部 Unix 进程组信号模块 `proc_group` 受控封装 `setsid`/`kill`）。
   - 若支持 `features.multi_plane` 多执行面热改绑，优先实现 `session/load` / `session/resume` 重挂新 `mcpServers` 列表（不支持热加载的 CLI 驱动如 `claude-code` 由 `TurnEngine` 自动回退为规范化历史重放），并在驱动配置结构中接入 `default_planes` 与 `allowed_planes` 校验。
   - 若上游运行时具备原生宿主工具，必须实现默认开启的封锁策略（参数禁用、补丁禁用或 `PreToolUse` 钩子门禁）。
   - 根据上游 MCP 客户端是否在每次调用透传 `_meta`，正确设置 `uses_per_session_mcp_pool()`。
   - 准确上报能力快照（`image_direct`、`safe_shutdown`）与终局真实 token 用量（支撑 C6 与 C9）。
3. 在 `molten-server` 注册 `BackendSlot` 构造逻辑，并在 `molten-cli` 的 `doctor` 与 `status` 中加入二进制或凭据自检项。
4. 在 `crates/molten-cli/tests/driver_contracts.rs` 编写离线伪上游契约测试，覆盖会话创建、跨轮续接、流式增量、取消、`424`/`502` 错误映射及回环 MCP 工具挂起恢复，并在 `crates/molten-cli/tests/ci_guards.rs` 的 `DRIVER_SPECS` 与 `exhaustive_driver_probe` 登记驱动规范名、别名、文档、`doctor` 检查项与测试锚点。
5. 同步更新 [config.example.toml](../config.example.toml)、[config.example.json](../config.example.json)、[OPERATIONS.md](OPERATIONS.md)、[AGENTS.md](../AGENTS.md) 与本文；运行 `cargo test -p molten --test ci_guards` 与 `cargo test -p molten --test driver_contracts` 通过后提交。
