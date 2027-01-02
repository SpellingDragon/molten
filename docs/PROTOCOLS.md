# 协议与核心管线规范

本文定义 `molten` 的下游三协议归一化、模型与后端前缀解析、`BranchBook` `v=2` 状态机、32 KiB / 8 KiB 双守卫、回环 MCP 聚合与工具挂起恢复、4 个内建按需读取工具、默认开启的统一鉴权单总线 MCP 多执行面与重启安全 AEAD `$MOLTEN_VAULT` 拦截协议、双账本用量对账以及 HTTP 错误状态码契约。架构概览见 [ARCHITECTURE.md](ARCHITECTURE.md)，上游驱动细节见 [DRIVERS.md](DRIVERS.md)。

## 1. 下游多协议投影

三个下游 HTTP/SSE 入口均在 `molten-core::protocol` 归一化为同一内部轮次结构（`DownstreamProtocol`：`openai-chat` / `openai-responses` / `anthropic-messages`），协议方言差异仅存在于入站解析与出站流式/非流式编码层。

| 下游协议 | 路由（含兼容别名） | 鉴权与关键字段投影 |
|---|---|---|
| OpenAI Chat Completions | `POST /v1/chat/completions`（`/chat/completions`） | `Authorization: Bearer <key>`；`messages`、`tools`、`tool_choice`、`reasoning_effort` 直接进入规范化结构 |
| OpenAI Responses API | `POST /v1/responses`（`/responses`） | `Authorization: Bearer <key>`；`instructions -> system`、`input -> messages`（含 `function_call` / `function_call_output`）、`max_output_tokens -> max_tokens`、`previous_response_id -> prompt_cache_key`、`reasoning.effort -> reasoning_effort` |
| Anthropic Messages API | `POST /v1/messages`（`/messages`）、`POST /v1/messages/count_tokens` | 支持 `x-api-key` 与 `Authorization: Bearer`；顶层 `system`、多模态 `content`、`thinking`、`tool_use` / `tool_result` 双向无损投影为规范化消息与工具调用 |

### 模型名、后端前缀与思考档位解析

入站 `model` 支持以下确定性解析规则（绝不做跨厂商档位猜测）：
- **主槽位占位名**：`auto` 或 `default` 按槽位配置顺序命中首个可承接的推理槽位默认模型。
- **显式槽位前缀**：形如 `<slot_id>/<model>` 或 `<slot_id>:<model>`（例如 `acp/<model>`、`dsh/<model>`、`claude-code/<model>`、`codex/<model>`；多后端模式下直接定位目标 `BackendSlot`，随后剥离前缀继续解析模型与档位）。
- **网关/提供方前缀**：形如 `molten/<model>` 或 `<provider>/<model>`，解析基础模型名时提取末段，同时在 `dsh` 选择器映射表中保留 `<provider>/<model>` 精确匹配能力。
- **日期后缀剥离与同家族透传**：自动剥离 `-YYYYMMDD` 日期后缀（如 `claude-sonnet-4-6-20260115` -> `claude-sonnet-4-6`），并支持点号与连字符同家族透传（如 `claude-sonnet-4.6` <-> `claude-sonnet-4-6`）。
- **思考档位后缀**：识别并剥离后缀 `-(none|off|low|medium|high|xhigh|max)` 得到基础模型名。
- **防误漏至 `gemini-api`**：非 Gemini 命名的未知模型未命中任何后端目录时返回 `400`、绝不泄漏给无状态 `gemini-api` 槽位（已挂载 `gemini-api` 时，`gemini-*`/`auto` 等可路由模型由其正常兜底）。

目标思考档位优先级为：
1. 请求体显式 `reasoning_effort`（或 Responses `reasoning.effort`、Anthropic `thinking` 映射档位）。
2. 模型名尾缀（如 `deepseek-v4-pro-max` 提取 `max`，`gemini-2.5-pro-low` 提取 `low`）。
3. 目标驱动配置的默认 `effort`（默认 `high`）。

`acp` 模式按 `[目标档位, xhigh, high, medium, low, none]` 顺序回退匹配上游可用模型变体；`dsh` 模式通过 `session/set_config_option` 将档位映射至 `configOptions` 支持的档位项（`off` / `low` / `high` / `max`）。非压缩 `ephemeral` 旁路请求可通过 `ephemeral_effort` / `ephemeral_model` 主动降档，但 `compaction` 请求严格豁免降档以保障摘要质量。

## 2. 易变块剥离与 `BranchBook` 摘要链

### 显式会话作用域

优先按固定顺序读取以下来源构造 `client_session_fp`：
- `CLIENT_SESSION_HEADERS`：`x-magpie-session`、`x-session-id`、`session-id`、`session_id`、`x-conversation-id`、`x-opencode-session`、`x-claude-code-session-id`、`x-deepseek-harness-session-id`、`x-session-affinity`。
- 请求体字段：`prompt_cache_key`（及 Responses `previous_response_id`）与 `user`。

复合作用域定义为 `conversation_scope(opening, client_session_fp)`：当 `client_session_fp` 非空时拼接为 `{opening}:{client_session_fp}`；否则退化为 `opening`（首条 `user` 完整投影摘要，包含多模态 `sortKeys` 内容短哈希以防同文案换图碰撞；无 `user` 消息时散列完整消息表）。

### `x-molten-session-id` 零前缀跨协议热接管、多轮 `/activate` 与粘性 `fallback_slots` 容灾

- **统一会话与槽位响应头**：有状态 `TurnEngine` 会话的正常响应（`/v1/chat/completions`、`/v1/responses` 与 `/v1/messages` 的流式及非流式）返回 `x-molten-session-id`（内核 `BranchRecord` 权威会话 ID）与 `x-molten-backend-slot`（实际承接本轮的推理槽位 ID，非空时），有执行面时另带 `x-molten-execution-plane`；`/health`、模型列表、`gemini-api` 无状态直连/兜底及鉴权或参数早退错误响应不注入这些头。
- **零历史前缀跨协议热接管**：任何客户端在请求头携带合法的 `x-molten-session-id`（或经 `/s/:session_id/v1` 路径接管；未知或格式非法 ID 返回 `400`/`404`，在途显式会话冲突返回 `409 session_busy`（附 `Retry-After: 2`））时，可完全省略前序历史对话，仅提交最新增量 `user`（或 `tool_result`）消息；`TurnEngine` 直接定位热会话续接，或在发生跨协议/跨后端切换时从 `state.db` 的 `session_transcripts` 表自动重放完整规范化历史。
- **多轮窗口 `/activate` 夺回与首拉尾窗同步**：`molten_session_activate` 支持任意多轮对话窗口夺回活跃控制权（不再受历史 `dialogue_count <= 1` 限制），支持将当前 `client_scope` 嫁接至目标会话并在 `session_events` 追加 `SessionPreempted` 事件通知被顶替端；`molten_session_sync` 在省略 `since_seq` 或显式传入 `tail: true` 时默认返回最近 1 轮尾部窗口（一轮追平），并对冷会话从 `branch.opening` 回填 `openingSummary`。
- **首包前粘性故障自动转移**：当目标推理槽配置了 `fallback_slots` 且主槽位处于冷却期或在**首个输出块发出前**返回可转移错误（`DriverError::is_failover_eligible`）时，内核按序切换至健康备槽，将 `state.db`（`session_transcripts`）中的完整上下文经 `SessionVaultStore` 脱敏后重放至备槽；切换成功后，该会话在备槽健康期间保持粘性续接，不因主槽冷却到期而强行倒切毁坏暖上下文。一旦已向下游发送首包流式片段则禁止中途切槽以防撕裂输出。

### 易变 `<system-reminder>` 与环境块平衡剥离

`molten-core::history` 对入站消息执行平衡标签剥离（保留正文内联反引号示例代码，不破坏 Markdown 结构），从本体对话链中剥离并分类暂存：
- `environment`（`kind = "environment"`，`get_runtime_context` 的 `section="environment"` 对应段）：`RUNTIME_HEADS`（`As you answer the user's questions, you can use the following context:`、`SessionStart hook additional context:`）与匹配 `^#\s*(Environment|Environment update|gitStatus)\b` 的标题块。跨轮保留首轮基线与最新中间环境更新，并在满足条件时附带 `get_runtime_context` 按需读取指引。
- `memory`（`kind = "memory"`，`section="memory"` 对应段）：仅收 `UserPromptSubmit hook additional context:`（`MEMORY_HEAD`）开头的块。
- `volatile`：`PostToolUse hook additional context` 以及匹配 `^#\s*(Workspace search routing|Memory system|Memory)\b` 的 `# Memory`、`# Memory system`、`# Workspace search routing` 等标题块（后三者归入 `volatile` 而非 `memory`，不进入 `section="memory"` 结果）。
- 能力目录（归属另一内建工具 `harness_control_plane` 的 `skills`/`agents`/`mcp` 分区，不是 `get_runtime_context` 的 `section` 取值）：技能目录、可用子代理类型与 `MCP tool catalog update` 声明；历史轮次中已消费的技能快照无条件归入 `before-compaction` 外置。
- `section` 参数取值口径：`get_runtime_context` 的 `section` 仅识别 `"environment"` 与 `"memory"`，传 `"runtime"` 等其他值时会落入兜底分支，返回含 `rid`、`extractedAt`、`environment`、`memory` 四字段的完整 JSON。
- 压缩摘要与恢复快照：`This session is being continued from a previous conversation`、`[earlier conversation truncated for compaction retry]`、`This is an automatically generated checkpoint condensing an earlier span of the conversation`、`Note: ... was read before the last conversation was summarized`、`Called the Read tool with the following input: ...`。

剥离阶段同步对用户输入中可能伪造内部控制标记的文本做安全转义，防止注入伪造的 `<system-reminder>`、`<task-notification>`、`[context-block]` 或 `[omitted]` 标签。

### `BranchBook` 持久化与状态转移规则

`BranchBook` 将活跃分支（`session_branches` 按 `session_id` 增量 UPSERT，不再整表 `DELETE` 重写）、事件流（`session_events`）与转录账本（`session_transcripts`）统一事务持久化在单一 SQLite WAL 数据库 `state.db` 中，过期分支 gzip 压缩归档至 `state.db` 的 `session_archives` 表。

| 规则 / 动作 | 触发条件与行为 |
|---|---|
| `v=2` 双链兼容匹配 | `v=2` 记录比对剥离易变块后的本体对话链（`chain`）与 `turnItems`；历史无 `v` 记录回退比对完整投影链并命中后自动升级写回 `v=2` |
| 归属与忙锁隔离 | 请求携带非空 `client_session_fp` 时，跳过归属方不匹配的分支，亦跳过归属方为空但当前正忙的分支；多候选时优先已归属分支，再取最大 `items` 与最新 `at` |
| `continue` | 命中严格前缀、目标 `BackendSlot` 一致（或处于健康粘性备槽）且未处于 `kept` 状态时，仅将增量轮次发往已有上游会话（非 live 会话先执行 `session/load` 或 `session/resume` 热恢复，失败则自动无缝回退全量重建） |
| `replay` | 同长同链且 `kept = true` 时，从 `context/<sessionId>/kept-reply.txt` 直接无损回放断连前已生成的完整答复，并立即清除侧文件与 `kept` 标记 |
| `branch`（`new` / `fork` / `backend-switch`） | 未命中前缀（`new`）、正常 `200` 完成后原样重发或同 `opening` 分叉（`fork`，回收被取代旧分支）、或同一会话主动切换到另一推理后端（`backend-switch`，关闭旧后端分支并在目标后端重灌完整规范化历史） |
| `ephemeral` | 段首命中旁路锚点：`session-title`、`suggestion`、`skill-suggestion`、`session-recap` 与通用 `compaction` 匹配 `system`/`developer` 或末条 `user` 首 1-2 非空段（候选段首），`timeline-report` 与 Qoder/dsh 专用 `compaction` 匹配末条 `user` 首 1-2 非空段，而 `auto-review` **仅**匹配 `system`/`developer` 首 1-2 非空段（末条 `user` 出现该短语不触发）；或携带真值头 `x-deepseek-harness-compact` 时，在独立临时会话执行并在响应结束后立即销毁，绝不写入 `BranchBook`；同样响应客户端断连取消 |

`kept-reply.txt` 严格遵循四路径即清：单次 `replay` 消费完成、后续非 `kept` 增量续发、写盘异常回滚、`discard_session` 销毁会话。

## 3. 32 KiB 提示预算与前导 `/` 转义

单次发往上游有状态运行时的提示预算上限为 `PROMPT_SAFE_MAX_BYTES = 32_768`（32 KiB）。

```mermaid
flowchart TD
  S0["Contains compaction summary or restored file/skill snapshots?"] -- "Yes (ignore 32 KiB threshold)" --> S1["Unconditionally externalize Vault-redacted snapshots as before-compaction + emit === Compaction boundary ==="]
  S0 -- "No" --> S2{"Total prompt bytes > 32,768?"}
  S1 --> S2
  S2 -- "No" --> S5["escape_leading_slash (insert U+200B before bare leading '/')"]
  S2 -- "Yes" --> S3{"Are readable MCP tools enabled?"}
  S3 -- "No (tool_choice = none)" --> S4["Render [omitted ...] notice only; zero phantom cb-* IDs"]
  S3 -- "Yes" --> S6["Vault-redact & externalize older history / head -> [context-block id=cb-...], preserve live request tail"]
  S4 --> S5
  S6 --> S5
```

- **压缩边界标识**：固定输出 `=== Compaction boundary (above: earlier history summarized before last compaction; below: previous context window verbatim tail & current window) ===`，明确区分 `before-compaction` 与 `after-compaction` 块作用域。
- **外置块写盘前脱敏**：`ContextStore::persist_context_blocks_with_vault` 与 `write_kept_reply_with_vault` 在落盘 `cb-*.txt` 之前经过当前会话（或父会话共享）的 `SessionVaultStore` 执行凭据脱敏，确保磁盘外置块零明文泄露。
- **只读压缩 MCP（`local_mcp_ro`）**：大型压缩分叉请求仅挂载只读 `get_context_block` 工具（默认单次压缩最多允许读取 `compaction_max_block_reads = 8` 块），从根源阻断压缩任务触发宿主文件修改或命令执行。
- **`tool_choice = "none"` 零幽灵 ID（C8）**：当客户端要求禁用工具时，MCP 工具列表清空为 0 工具（含 4 个内建工具），超预算历史仅输出 `[omitted ...]` 说明，绝不生成模型无法调用 `get_context_block` 读取的幽灵 `cb-*` 指针。
- **前导 `/` 零宽转义**：`escape_leading_slash` 在行首裸 `/` 前插入零宽空格 `U+200B`，防止用户消息中的路径或命令（如 `/compact`、`/path/to/file`）误触上游 CLI 的内置斜杠命令。

## 4. 回环 MCP、4 个内建工具与 8 KiB 溢写

### 回环令牌鉴权与双路由模式

`molten mcp-stdio` 子进程通过 `POST http://127.0.0.1:<port>/internal/mcp` 与主进程通信，请求头主发 `x-bridge-mcp-token`（服务端优先读 `x-bridge-mcp-token`，回退兼容 `x-molten-mcp-token`），且服务端强制校验来源 IP 为回环地址：
- **共享池 + `_meta` 路由模式**（如 `acp` `agy` profile）：多个会话可复用同一控制面指纹下的 `molten mcp-stdio` 池，通过每次 `tools/call` 载荷中的 `_meta` 会话标识精确路由至对应挂起轮次。
- **按会话 1:1 令牌绑定模式**（如 `dsh --profile acp`、`claude-code`、`codex`）：针对不在 `tools/call` 中附带 `_meta` 的运行时，每个会话派生绑定 `--session-id <sid>` 的专属令牌池，并原生响应 JSON-RPC `ping` 心跳请求。

### 4 个内建 `local_mcp` 控制面工具

| 工具名 | 用途 |
|---|---|
| `harness_control_plane` | 按 `section`（`agents` / `skills` / `mcp` / `capabilities` / `rules` / `all`）按需拉取被剥离的动态控制面目录，消除每轮重复内联开销 |
| `get_runtime_context` | 按 `section`（`environment` / `memory` / `all`）按需读取当前生效的工作区规则、环境快照与召回记忆 |
| `get_context_block` | 按 `block_id`、`offset`、`limit` 分页读取外置 `[context-block id=cb-...]` 正文（单页上限 `8,192 B`，最小 `limit = 32 B`） |
| `task_result` | 查询 `state.db`（`tasks` 表）后台任务状态与落盘输出（默认等待 `15,000 ms`，上限 `30,000 ms`）；服务重启后遗留的 `running` 记录诚实返回 `unknown` |

### 并行工具聚合与挂起恢复状态机

```mermaid
stateDiagram-v2
  [*] --> Running: session/prompt dispatched
  Running --> Coalescing: first MCP tools/call arrives
  Coalescing --> Coalescing: concurrent calls within 50ms max / 25ms quiet
  Coalescing --> ToolSuspend: window flushes -> emit tool_calls to client
  ToolSuspend --> ToolReplay: identical request resent by client/gateway
  ToolReplay --> ToolSuspend: return cached suspend frame (zero upstream call)
  ToolSuspend --> ToolResume: matching tool_call_id results submitted
  ToolResume --> Running: deliver inline (<=8 KiB) or spill/ JSON ticket (+ task notices)
  ToolSuspend --> ToolInterrupt: new real user message or tool-image (image_direct=false)
  ToolSuspend --> ToolOrphan: upstream notifications/cancelled cancels all pending calls
  ToolSuspend --> Rewind: history prefix rewritten (superseded by rewind)
  Running --> [*]: final completion + dual-ledger usage reconciliation
```

- **自适应并行聚合窗**：默认 `50 ms` 总窗口上限 / `25 ms` 静默滑窗（可通过 `acp.mcp_tool_window_ms` 固定），将上游同轮并发发出的多个 `tools/call` 合并为单次下游响应。
- **`>8 KiB` 溢写小票（C5）与归属隔离**：`SPILL_INLINE_MAX_BYTES = 8,192`，头尾预览各 `PREVIEW_BYTES = 1,200`。超过内联阈值的工具结果（普通工具 `8 KiB`；`Read`/`Read_File`/`ReadFile`/`View_File`/`ViewFile` 为 `SPILL_READ_INLINE_MAX_BYTES = 32 KiB`，实际取工具阈值与 `max_inline_bytes` 的较小者）经 Vault 脱敏后原子写入 `spill/spill-<hash>.txt`，向 `local_mcp` 返回严格 `<= 8,192 B` 的 JSON 小票，包含 `status`、`output_file`、`bytes`、`total_lines`、`omitted_lines`、`head`、`tail` 以及扫描中段（上限 `4 MiB`）提取的错误/失败行 `diagnostics`。通过 `state_api` 读取 `spill-*` 时强制核验该文件归属当前 `session_id`（越权跨会话读取一律 fail-closed 返回 `404`）。
- **任务通知搭车送达**：入站请求中的 `<task-notification>` 先更新 `state.db` 的 `tasks` 表；若 `tool_resume` 请求仅额外携带纯 `<task-notification>` 而无真实新用户发言，绝不误判打断当前工具链，而是随首个存活工具结果附带独立有界通知块当轮单次送达（日志记 `resumed_notices`）。
- **工具读图分类（C6）**：识别 `read_image` / `read_file` 及客户端合成追问（如 `Attached image(s) from tool result:`）。当驱动 `image_direct = true` 时直接经 `tool_resume` 带图回传；当 `image_direct = false` 时分类为 `tool_interrupt`（`why = "tool-image"`），避免误归类为普通 `queued-user` 打断。
- **长耗时工具 120s 护栏（C7）**：`molten-core::anchors::async_tool_args` 按工具类型分别处理：`Agent`/`workflow` 在 schema 含 `run_in_background` 属性时置 `run_in_background: true`；大写 `Bash`（schema 含 `timeout`）在 `timeout` 缺失/非有限数/`<=0` 时补写 `120,000 ms`，`timeout > 120,000` 且含 `run_in_background` 属性时仅置 `run_in_background: true` 而保留原 `timeout` 数值，无该属性时原样透传不钳超时；`bash`/`pwsh` 仅在 schema 含 `timeoutMs` 且入参 `run_in_background != true` 时将缺省/非有限正数/`>120,000` 的 `timeoutMs` 写为 `120,000`（已设后台运行不改动）；`wait_agent` 仅在 schema 含 `timeout_ms` 且入参已传 `timeout_ms > 120,000` 时钳至 `120,000`，`job_output` 仅在 schema 含 `timeout_ms` 且入参 `wait == true` 且已传 `timeout_ms > 120,000` 时钳至 `120,000`（后两者缺省均不补）。只读与编辑工具位于 `NON_BG_TOOLS` 白名单（`Read`、`Read_Image`、`Grep`、`Glob`、`Edit`、`Write`、`Str_Replace_Editor`、`Apply_Patch`、`NotebookEdit`、`WebFetch`、`Web_Fetch`、`WebSearch`、`Web_Search`），绝不被篡改为后台任务。

## 5. 统一鉴权单总线 MCP 多执行面、`SyscallInterceptor` 与 AEAD `$MOLTEN_VAULT`（默认全开）

`[features]` 中的 `multi_plane`、`syscall_interceptors`、`vault_redaction` 与 `distributed_fabric` 默认均为 `true`（可通过配置文件或 `MOLTEN_FEATURE_*` 环境变量按项关闭）：

### 北向统一 `local_mcp` 多执行面路由、请求头约定与分离面约束

北向 MCP 服务名恒为 `local_mcp`（只读压缩 `local_mcp_ro`），多平面隔离在池内通过平面参数路由，不向客户端暴露多个 `local_mcp_{plane}` 服务名；`features.multi_plane` 在生产中仅控制 `/v1/models` 是否展开 `@plane` 模型变体，不是本节总线或请求头的开关。

- **执行面声明优先级**：单次请求头 `x-molten-planes-json`（内联 `ExecutionPlaneSpec` 数组）或 `x-molten-planes`（逗号分隔模板 ID，如 `local,gpu_linux`；`/p/:plane_id` 等效） -> 会话持久化绑定（`state.db` `plane_session_bindings` 表及子代理父会话继承） -> 工作区最长路径前缀绑定（`workspace_planes` 表） -> 全局 `default_plane`；所有平面 ID 必须匹配 `^[a-z0-9][a-z0-9_-]{0,31}$` 且命中已声明模板或已注册的活跃 Fabric 执行面（非法或未知平面返回 `400 Bad Request`；驱动段与 `reasoning_slots` 保留的 `default_planes` / `allowed_planes` 字段当前仅做 ID 格式校验，不作为运行时白名单上限）。
- **Schema 净化、参数锁定与子代理 `isolation` 剥离**：对每个绑定的 `ExecutionPlaneSpec { id, description, params, inject_plane_key }`（`inject_plane_key` 默认 `true`），`McpPoolManager` 从常规客户端工具 `inputSchema` 中剥离 `_molten_plane` 与锁定的 `params` 键；在工具分发或 `tool_suspend` 回传控制客户端时强制覆盖写入 `params`，并在 `inject_plane_key = true` 且原始 `inputSchema` 未以 `additionalProperties: false` 禁止未声明字段时注入 `"_molten_plane": "{id}"`。当会话处于分离执行面时，`McpPoolManager` 在运行时剥离子代理调用参数中的 `isolation` 字段，防止子代理脱离目标执行面。

### 南向统一鉴权单总线 MCP（`POST /v1/mcp` 与 `molten mcp`）

- **单总线鉴权与兼容路由**：`POST /v1/mcp`（以及共用同一鉴权与拦截器的兼容别名 `POST /v1/mcp/control` 与 `POST /v1/planes/:plane_id/mcp`）接受标准 JSON-RPC 2.0 请求（`initialize`、`ping`、`tools/list`、`tools/call`），严格遵循统一鉴权边界（本机回环接受网关 `key` 或 SSH `Bearer` 令牌，非本地强制 SSH 公钥认证；请求体上限 `1 MiB`）。客户端通过 `molten mcp [--plane <id>] [--session <sid>]` 单一入口接入；纯本地模式下 `/v1/mcp` 仅暴露控制面工具，不暴露冗余占位工作区工具；挂载冷远端 HTTP/worker 平面时，`tools/list` 自动按需异步刷新平面工具目录。
- **17 项 `molten_*` 状态与总线工具与零信任审批回弹**：
  - 控制面 `/v1/mcp` 与 `/v1/mcp/control` 的 `tools/list` 恒暴露全部 17 项工具（不按 `multi_plane` 或 `vault_redaction` 过滤）；其中 14 项执行面、会话、工作区路由与代理工具：`molten_plane_list`（仅返回去重后的 `planes` 数组且绝不回显 `params` 值）、`molten_plane_upsert`、`molten_plane_delete`、`molten_session_list`、`molten_session_bind_planes`（立即更新会话绑定表，返回 `"stagedForReload": false, "immediate": true`；上游 MCP 挂载在后续会话准备/装载对齐时刷新）、`molten_session_activate`（支持多轮窗口夺回、`client_scope` 嫁接与 `SessionPreempted` 事件记录）、`molten_session_sync`（省略 `since_seq` 或设 `tail: true` 默认返回 1 轮尾窗，冷会话回填 `openingSummary`）、`molten_state_get`、`molten_session_get`、`molten_session_context_get`、`molten_workspace_list`、`molten_workspace_bind`、`molten_workspace_unbind`、`molten_call`。
  - 其中 3 项保险箱策略工具（同样恒注册；`vault_redaction` 仅控制自动盲化/还原管线与默认 vault store 创建，关闭时工具仍列出并按运行时 fallback 行为工作）：`molten_vault_status`（仅返回句柄名、规则名与掩码 SHA-256 摘要，零秘密明文）、`molten_vault_add_pattern`（`1 MiB` 线性 DFA 上限）、`molten_vault_set_policy`（会话开关与 `exempt_tools`）。
  - 当客户端挂载 `molten mcp` 并将上述 `molten_*` 工具随 `body.tools` 发往北向推理模型时，内核识别 `is_molten_control_tool`：原样保留其 Schema、豁免注入 `_molten_plane` 与 `params`，并在模型调用时经 `tool_suspend` 原样退回客户端走人类审批 UI，绝不在网关内静默自执行。

### 单源 `SyscallInterceptor` 链与重启安全 AEAD `$MOLTEN_VAULT`（`features.syscall_interceptors` / `vault_redaction`）

- **单源双向拦截钩子**：全进程统一装配单一 `InterceptorChain` 与 `SessionVaultStore`。出站 `on_tool_call(&SyscallContext, &mut Value)` 在工具挂起或远端分发前运行（可改写参数，或返回 `InterceptDecision::ShortCircuit` 当轮直接以结构化 MCP 结果打回 `mcp-stdio`）；入站 `on_tool_result(&SyscallContext, &mut ToolResultMutation)` 在 `format_tool_output` 写 `spill/` 文件之前运行。
- **定长句柄盲化、父子代理共享与重启无损还原**：`VaultSyscallInterceptor` 与 `ContextStore` 对非豁免工具的入站 UTF-8 文本、`>32 KiB` 外置块 `cb-*.txt` 以及容灾重放正文扫描 9 类内置凭据格式（PEM 私钥、URL Basic Auth、`sk-*`、`AIza*`、AWS `AKIA*`、GitHub `ghp_*`/`github_pat_*`、Slack `xox*`、JWT、`Bearer`）及自定义线性正则，在落盘前置换为定长 16 位大写十六进制句柄 `$MOLTEN_VAULT_<16-hex>`（自定义正则单条长度上限 `4,096` 字节，句柄以 `ChaCha20-Poly1305` AEAD 加密持久化至 `state.db` `vault_handles` 表并由 `0600` `vault.key` 保护，重启后仍可无损还原），并在出站 `on_tool_call` 递归还原嵌套 JSON 字符串中的句柄。子代理通过 `ledger_parent_session` 自动解析并共享父会话 Vault 作用域，子会话销毁不清除父会话句柄。

## 6. 双账本用量对账（C9）

在 `molten-core::translate::window_usage` 中，每一帧响应同时满足下游客户端上下文仪表与前置计费网关（如 `magpie`）的不同语义需求：

- **客户端单窗上下文视图**：`prompt_tokens`、`completion_tokens` 与 `prompt_tokens_details.cached_tokens` 反映当前上下文窗口估算体量与前缀命中（图片按 `IMAGE_TOKEN_ESTIMATE = 1024` 计入），严格保证每帧 `prompt_tokens > 0`，防止客户端上下文占用率归零或错判压缩时机。
- **网关精确计费对账账本**：
  - 在 `tool_suspend` / `tool_replay` 等尚未取得上游终局真实用量的中间帧，估算值记入 `magpie_estimated`，延后结算额记入 `magpie_deferred`，使计费网关对中间挂起帧记零。
  - 在终局完成帧拿到上游上报的真实 token 用量后，按累计已记账差额精确冲抵，确保整条 `tool_suspend -> tool_replay -> tool_resume` 多轮工具链的账本总和严格等于上游真实消耗。

## 7. HTTP 状态码与错误语义契约

所有错误响应均按当前请求所属下游协议（OpenAI 或 Anthropic 错误信封结构）格式化返回：

| HTTP 状态码 | 触发条件 | 下游/网关处理语义 |
|---|---|---|
| `400 Bad Request` | 非法 JSON、缺少必填协议字段、请求 `n > 1` 或 `x-molten-planes*` 引用未知/越界执行面 | 客户端修正请求参数，不可原样重试 |
| `401 Unauthorized` | 缺失或错误的鉴权凭据（本机回环接受网关 `key` 或 SSH 令牌；非本地访问若使用静态 `key`、令牌过期或对应 SSH 公钥已被 `molten auth remove-key` 吊销则一律拒绝） | 本机检查网关 `key`；非本地请执行 `molten auth add-key` 登记公钥并通过 `POST /v1/auth/ssh/{challenge,verify}`（或 `molten auth login`）换取 SSH `Bearer` 令牌 |
| `403 Forbidden` | 非回环 IP 访问 `/internal/mcp` 或 `/internal/hook` | 内部端点仅限本机回环子进程调用 |
| `404 Not Found` | 在无状态 `gemini-api` 模式下请求 `GET /v1/quota`，`GET /v1/quota?backend=` 或 `?model=` 未命中任何已挂载后端槽位，跨会话越权读取 `spill-*` 文件，或 `features.distributed_fabric = false` 时请求 `/v1/fabric/*`（错误码 `distributed_fabric_disabled`；`/v1/mcp` 与 `/v1/mcp/control` 无条件注册，不受 `multi_plane`/`vault_redaction` 开关影响） | 当前驱动、槽位、会话归属或特性开关不允许访问该资源 |
| `409 Conflict` | ① 显式会话在途忙冲突（code `session_busy`，附 `Retry-After: 2`）；② 会话被另一活跃控制端点抢占（code `session_preempted`，SSE 流已开始时在流内发送含 `session_preempted` 的错误帧并结束流）；③ 存在未回传的工具调用却发送新输入（type `invalid_request_error`，消息 `a tool call is pending; send its result first`） | `session_busy` 按 `Retry-After: 2` 退避稍后重试；`session_preempted` 由当前控制端确认接管关系后再续接；工具挂起中先回传对应工具结果再发新输入 |
| `413 Payload Too Large` | 入站请求体超过 `max_inbound_bytes`（默认 `256 MiB`） | 缩减单次请求历史或媒体体积 |
| `424 Failed Dependency` | 上游运行时缺失 API Key / 未登录（`no api key`、`missing_credential`、`not authenticated`）或上游返回 `401`/`403` 账号拒绝 | **快速失败不盲目重试**；冷却时长按路径区分：无状态 `gemini-api` 路径 `401`/`403` 均冷却 `600s`；有状态无备槽路径 `401` 冷却 `60s`、`403` 冷却 `600s`；failover 切备槽路径原槽冷却 `30s`，前置网关应立即告警或切流至其他提供方 |
| `429 Too Many Requests` | 非显式会话作用域的并发门禁冲突（`another request in the same session is still in flight; retry shortly`，附 `Retry-After: 2`）、节流排队超过 `queue_timeout_ms`、槽位冷却中且无可用备槽（消息形如 `backend <id> cooling down (<reason>)`，附剩余秒数 `Retry-After`）或上游触发速率/配额限制（附 `Retry-After` 头） | 按 `Retry-After` 秒数退避重试或切换模型/后端 |
| `499`（仅日志记录） | 客户端在流式或排队期间主动断开连接（`client_gone`） | 服务端自动向在途上游发送 `cancel`（含 `ephemeral` 旁路与刚建好的会话；若上游已完成则转存 `kept-reply.txt`） |
| `502 Bad Gateway` | 上游子进程启动失败、JSON-RPC 异常中断或连续上游执行错误（连续 3 次触发该后端 `60s` 冷却） | 检查 `molten doctor` 与 `requests.jsonl` 中的 `err` 字段 |
| `503 Service Unavailable` | `local_mcp` 就绪握手超时（`Retry-After: 2`）或进程处于优雅重启排空阶段（`draining = true`，`Retry-After: 3`） | 短暂退避后安全重发 |
| `504 Gateway Timeout` | 上游推理超时或非客户端断连导致的 `cancelled` 终态 | 检查上游网络连通性或拆小单轮任务 |
