# 架构设计：本地有状态会话续接与 MCP 工具桥接

`molten` 是面向 AI 编码客户端与本地推理 CLI 的**轻量级有状态会话与本地 MCP 工具桥接网关**。围绕统一的会话前缀索引（`BranchBook` + `ContextStore`）与本地回环 MCP 通道，它将**前端编码客户端（IDE / CLI / SDK）**与**后端推理运行时（本机已登录的官方 CLI 或 HTTPS API）**解耦：文件读写、环境分发与权限确认 **100% 留在你的客户端**，模型推理循环与本地登录凭据 **100% 留在后端官方 CLI**，`molten` 仅负责协议互转、多轮历史去重、多环境工具路由约定与可逆密钥脱敏，绝不越权代管客户端策略。

传统编码工具往往把界面、本地读写工具与单一厂商模型绑死在单个进程内，而许多主力 Agent 后端是通过官方有状态 CLI（如 `agy acp`、`dsh --profile acp`、`claude` CLI）交付的。单纯靠“无状态 HTTP 转发 + 外挂 MCP”无法打通：无状态 HTTP 代理无法连接只走 stdio 登录态的 ACP 运行时，也无法拦截工具输出做写盘前脱敏；外挂 MCP 则接管不了客户端自带的 `Read`/`Edit`/`Bash`，也消不掉每轮重传的几十 KB 历史消息。`molten` 完全基于**官方公开的 ACP、stdio MCP 与 `PreToolUse` Hooks 接口**，衔接会话增量续接与本地工具挂起恢复（`tool_suspend` <-> `tool_resume`）。协议逐字段映射见 [PROTOCOLS.md](PROTOCOLS.md)，后端驱动细节见 [DRIVERS.md](DRIVERS.md)，运维配置见 [OPERATIONS.md](OPERATIONS.md)，564 场实测基准见 [BENCHMARK_OVERVIEW.zh-CN.md](BENCHMARK_OVERVIEW.zh-CN.md)。

## 1. 核心工程问题：为什么不能直接转发或裸开 `--yolo`

当前端编码客户端（持有工作区工具、Diff 视图与权限确认弹窗）需要调用后端有状态推理 CLI（持有长会话上下文与本地登录态）时，粗糙拼接会立刻遇到三类实际问题：

1. **执行权脑裂与越权风险**：上游推理 CLI 自带原生读写、Shell 与子代理执行栈。若以 `--yolo` / `--dangerously-skip-permissions` 放行，上游会绕过客户端沙箱私自改盘；若靠提示词拼接伪造 XML 模拟工具，则会破坏原生工具分布并在长流式输出中频发语法崩流。
2. **上下文漂移与有损压缩失忆**：下游客户端按无状态契约每轮重烘焙 `24-30 KiB` 的日期、技能目录与钩子提醒（`<system-reminder>`），直接击碎上游热会话前缀哈希并造成双重历史膨胀；一旦会话突破窗口阈值触发客户端单向有损压缩，早期精确接口签名、设计约束与报错栈即永久丢失。
3. **跨协议割裂与旁路会话污染**：不同控制外壳分别采用 OpenAI Chat Completions、OpenAI Responses 或 Anthropic Messages 协议，并在同一通道并发混发标题生成、输入建议、自动评审、进度报告与压缩检查点；若不经内核级结构锚点剥离，旁路请求会直接篡改或抢占唯一活跃的有状态主推理分支。

## 2. 分平面控制流反转

`molten` 将**推理平面**与**执行平面**彻底解耦：上游运行时被收口为纯推理引擎，一切宿主副作用均经回环 MCP 反转回下游客户端执行。

```mermaid
sequenceDiagram
  participant Client as Coding Harness / Gateway
  participant Server as molten-server (TurnEngine)
  participant Core as molten-core
  participant Driver as molten-drivers (BackendSlot)
  participant Runtime as Upstream Runtime
  participant MCP as molten mcp-stdio

  Client->>Server: POST /v1/chat/completions (/responses, /messages)
  Server->>Core: Normalize turn, strip volatile blocks & build v=2 digest chain
  Core->>Server: Resolve BranchBook (branch / continue / replay / ephemeral / backend-switch)
  Server->>Driver: Dispatch bounded prompt (<= 32 KiB) to target BackendSlot
  Driver->>Runtime: ACP stdio / stream-json / HTTPS request
  Runtime->>MCP: stdio JSON-RPC tools/call (1..N parallel calls)
  MCP->>Server: POST /internal/mcp (x-molten-mcp-token + 50ms/25ms coalesce)
  Server-->>Client: Return tool_calls frame (tool_suspend)
  Client->>Server: Resubmit conversation with tool results
  Server->>Core: Inline (<= 8 KiB) or write spill/ JSON ticket (> 8 KiB)
  Server-->>MCP: tool_resume payload (+ bounded task notifications)
  MCP-->>Runtime: JSON-RPC tool result
  Runtime->>Driver: Final response stream & upstream token usage
  Driver->>Server: Reconcile dual-ledger usage (window + magpie delta)
  Server-->>Client: Final completion frame
```

### 关键协同机制

- **单一规范化轮次表示**：所有下游 HTTP/SSE 协议在 `molten-core::protocol` 中统一投影为同一内部轮次结构；历史剥离、摘要链分叉检测、32 KiB 预算外置、8 KiB 溢写小票与双账本用量对账仅在规范化层实现一次。
- **零客户端名路由层**：客户端差异（如压缩分叉锚点、工具读图合成追问、长耗时工具参数钳制）全部提炼为 `molten-core::anchors` 与 `molten-core::history` 中的通用结构锚点，绝不依赖 `User-Agent` 或客户端品牌名硬编码分发。
- **三态驱动执行面收口**：
  - `acp` 驱动在 `mcp_only = true` 下写入 `<state-dir>/workspace/.agents/hooks.json`，由 `molten hook-gate` 拦截 `PreToolUse` 并回连 `POST /internal/hook`，仅放行 `call_mcp_tool`、`mcp_*` 与路径反穿越校验通过的 `/antigravity-cli/mcp/<server>/<file>` schema 读取。
  - `dsh` 驱动（`dsh --profile acp`）在 `mcp_only = true` 下自动生成 `<state-dir>/dsh-molten.patch.yml` 禁用全部 15 个内置 `tool-*` 插件并写入 `<state-dir>/workspace/hooks.json`，同时启用按会话 1:1 绑定的回环 MCP 令牌池以兼容不携带每次调用 `_meta` 的 `tools/call`。
  - `claude-code` 驱动在命令行参数中强制注入 `--tools ""`、`--strict-mcp-config` 与 `--mcp-config <loopback.json>`，从进程启动层关闭全部原生工具。
- **MCP 就绪门禁与 LRU 子进程回收**：`mcp_only = true` 下发送首轮 `session/prompt` 前等待 `local_mcp` 完成 `tools/list` 就绪（超时可重试，耗尽返回 `503 Retry-After: 2`）；当活跃带 MCP 子进程的会话数超出 `max_live_mcp_sessions`（默认 `16`）时，按 LRU 主动关闭最久未用且非忙的 `local_mcp` 子进程，同时保留 `BranchBook` 与 `context/` 目录供后续 `session/load` 或 `session/resume` 热恢复。

## 3. 单进程多后端并存与隔离模型（`BackendSlot`）

当配置 `upstream = "acp"` 且 `[dsh] enabled = true` 时，`TurnEngine` 在同一进程内初始化多个相互隔离的 `BackendSlot`：

```mermaid
flowchart TD
  REQ["Inbound Canonical Request"] --> MR["Model & Backend Resolver"]
  MR -->|"acp/{model} or ACP catalog hit"| B1["BackendSlot: acp (primary)"]
  MR -->|"dsh/{model} or DSH catalog hit"| B2["BackendSlot: dsh (secondary)"]

  B1 --> C1["Cooldown Ledger (cooldown-acp.json)"]
  B1 --> P1["MCP Pool (shared pool + _meta routing)"]
  B2 --> C2["Cooldown Ledger (cooldown-dsh.json)"]
  B2 --> P2["MCP Pool (1:1 per-session token binding)"]

  SW{"BranchRecord.backend != target?"}
  B1 & B2 --> SW
  SW -- "No (same backend)" --> CONT["Incremental continue / session resume"]
  SW -- "Yes (why = backend-switch)" --> MIG["Discard old backend branch & replay full canonical history onto target"]
```

- **目录聚合与防环过滤**：`GET /v1/models` 聚合所有已加载 `BackendSlot` 的基础模型清单。`dsh` 槽位在解析 `configOptions` 时自动剔除匹配 `exclude_providers` 前缀族（`magpie`、`magpie-*`、`magpie_*`）的提供方以及任何 `molten/*` 自引用模型，防止前置聚合网关（如 `magpie`）同步模型列表后形成反向自环。
- **跨后端会话迁移**：`BranchBook` 中的每条 `BranchRecord` 记录归属 `backend`。当同一 `X-Session-Id` 会话从 `acp` 模型切换至 `dsh` 模型（或反向切换）时，`TurnEngine` 检测到 `branch.backend != target_backend`，自动关闭旧后端会话并以 `how = "branch"`、`why = "backend-switch"` 将完整规范化历史迁移至新后端。
- **独立冷却与凭据快速失败**：某一路后端触发 `429` 限流、连续上游错误或缺失上游 API Key（立即映射为 HTTP `424 Failed Dependency`）时，仅更新该 `BackendSlot` 自身的冷却状态，不会阻塞同进程内另一健康后端的请求。

## 4. 5-Crate 单向依赖拓扑

```mermaid
flowchart TD
  CLI["molten-cli (bin: molten / control-mcp / mcp-stdio / hook-gate)"] --> SRV["molten-server (axum HTTP+SSE / TurnEngine / BackendSlot / control_mcp)"]
  CLI --> DRV["molten-drivers (ReasoningDriver: acp / dsh / claude-code / gemini-api)"]
  CLI --> MCP["molten-mcp (local_mcp_{plane} stdio / 50ms-25ms coalescing / SyscallInterceptor)"]
  SRV --> DRV
  SRV --> MCP
  DRV --> CORE["molten-core (config / protocol / history / anchors / BranchBook / planes / vault / spill / tasks)"]
  MCP --> CORE
  SRV --> CORE
```

| Crate | 核心模块 / 职责 | 边界约束 |
|---|---|---|
| `molten-core` | `config`（含 `FeaturesConfig`）、`protocol`、`history`、`anchors`、`session`（`BranchBook`）、`planes`（`ExecutionPlaneSpec` / `SessionPlaneBindings`）、`vault`（`SessionVaultStore`）、`context_store`、`spill`、`tasks`、`hook_gate`、`store`、`trace`、`translate` | 纯协议、策略与持久化内核；零 HTTP 监听与上游子进程耦合 |
| `molten-mcp` | `local_mcp` / `local_mcp_{plane}` 与只读 `local_mcp_ro` stdio JSON-RPC 2.0 服务（含 `ping`）、`50ms/25ms` 聚合窗、4 内建按需读取工具、`interceptor`（`SyscallInterceptor` / `VaultSyscallInterceptor`）、共享池与 1:1 会话令牌池 | 单次工具返回严格 `<= 8,192 B`；仅允许回环通信与令牌鉴权 |
| `molten-drivers` | `ReasoningDriver` 异步 trait、`acp`（含 `agy` / `generic` 与 `dsh --profile acp`）、`claude-code`、`gemini-api` 四类内置驱动、能力探测与 Unix `setsid` 进程组监管 | 工作区 `unsafe_code = "deny"`（仅 `proc_group` 受控封装信号调用）；绝不直接读写下游工作区 |
| `molten-server` | `axum` 多协议路由、鉴权、请求节流与队列超时、`TurnEngine` 挂起/重放/恢复状态机、多后端 `BackendSlot` 路由与跨后端迁移、`control_mcp`（`POST /v1/mcp/control` 南向 8 工具控制面）、`/internal/mcp` 与 `/internal/hook` 回环守卫 | 不包含按客户端品牌名硬编码的分发逻辑；绝不在网关内部静默自执行模型发起的控制面工具调用 |
| `molten-cli` | `serve`、`status`、`set-key`、`doctor`、`control-mcp`（stdio 转 `POST /v1/mcp/control` 代理）运维入口，以及内部自举子命令 `mcp-stdio` 与 `hook-gate` | 单一二进制自举，零外部脚本解释器依赖 |

## 5. 状态布局与持久化

状态目录默认为 `~/.config/molten`（可经 `MOLTEN_DIR` 或兼容别名 `BRIDGE_DIR` 覆盖），目录按 `0700` 创建，状态文件在 Unix 平台以临时文件原子重命名配合 `0600` 权限落盘：

| 路径 | 作用 | 回收与维护策略 |
|---|---|---|
| `config.toml` / `config.json` | 服务端网络、预算、主/副后端、`[features]` 开关与静态 `execution_planes` 配置 | 用户或 `molten set-key` 管理 |
| `sessions.json` | `BranchBook` 活跃分支索引（`v=2` 摘要链、`turnItems`、`backend`、`opening`、`clientSessionFp`、`kept` 等） | 空闲超 `archive_after_days`（默认 `30` 天）迁入归档；`SIGTERM` 排空时写入在途检查点 |
| `session_planes.json` | 南向 `control-mcp` 动态注册的执行面模板与会话级执行面绑定账本（不含敏感内存句柄） | 原子 `0600` 写盘；受服务端 `allowed_planes` 白名单上限校验约束 |
| `sessions.archive.gz` | 过期分支 gzip 压缩归档 | 随定期 `sweep_runtime` 追加 |
| `context/<sessionId>/` | 32 KiB 外置上下文块（`cb-*.txt`）与客户端断连全文留存 `kept-reply.txt` | 孤儿目录超 `context_orphan_hours`（默认 `1h`）清理；冷目录受 `200` 份 / `64 MiB` LRU 双上限约束 |
| `spill/spill-<hash>.txt` | 超过 `8,192 B` 的工具输出与后台任务完整原文 | 受 `spill_retention_hours`（`24h`）、`spill_max_files`（`500`）、`spill_max_bytes`（`64 MiB`）回收 |
| `tasks.json` | 后台任务句柄与终态台账（仅由 `<task-notification>` 驱动入账） | 受 `task_retention_days`（`7` 天）与 `task_max_entries`（`500`）修剪 |
| `workspace/.agents/hooks.json` | `acp` 驱动 `mcp_only = true` 时的 `PreToolUse` 钩子配置 | 服务启动与 `doctor` 时校验重写 |
| `workspace/hooks.json` & `dsh-molten.patch.yml` | `dsh` 驱动 `mcp_only = true` 时的 15 原生插件禁用补丁与钩子配置 | 服务启动时原子生成 |
| `cooldown.json` / `cooldown-<id>.json` | 单后端或多后端槽位限流/认证拒绝冷却截止时间戳 | 冷却到期后自动失效 |
| `molten.log` / `mcp.log` | 主进程结构化 JSON 行日志与回环 MCP 审计日志 | `mcp.log` 超 `mcp_log_max_bytes`（`5 MiB`）轮转，保留 `mcp_log_keep`（`3`）份 |
| `traces/trace-*.json` | 可选三阶段请求/归一化链/出站 blocks 快照（默认关闭） | 超 `max_entries`（默认 `200`）按时间轮转 |

## 6. 核心不变量

| 不变量 | 架构保证 |
|---|---|
| 1. 严格前缀与多模态无碰撞 | 增量续接仅在剥离易变块后的 `v=2` 严格前缀摘要链匹配（含多模态 `sortKeys` 内容短哈希）、复合会话作用域兼容且目标 `BackendSlot` 一致时命中；`200` 完成后原样重发、前缀改写或跨后端切模一律新建分支重灌完整历史 |
| 2. 输入保尾且陈旧快照不内联 | 压缩恢复文件快照与历史技能无视 `32,768 B` 门槛无条件外置为 `before-compaction`；超预算单轮请求保尾外置并标注 `scope`；`tool_choice="none"` 时绝不输出不可读的幽灵 `cb-*` ID |
| 3. 输出有界且不丢中段诊断 | `local_mcp` 单次工具响应严格 `<= 8,192 B`；超限输出原子落盘 `spill/` 并返回头尾预览、总行数与中段错误行 `diagnostics` |
| 4. 任务通知当轮单次送达 | 任务终态仅由 `<task-notification>` 更新；`tool_resume` 期间到达的纯通知随首个存活工具结果附带有界通知块送达，不误触发 `tool_interrupt` |
| 5. 就绪才发令与断连全文回放 | `mcp_only` 下等待 `tools/list` 就绪后才发送首轮提示；客户端中途断连但上游已完成推理时，完整答复原子写入 `kept-reply.txt` 供下次同链请求单次无损 `replay` 并即刻清理 |
| 6. 执行权严格归属客户端 | `molten` 只负责协议投影、超时钳制/后台化与钩子封锁，绝不代下游客户端直接读写业务工作区 |
| 7. 旁路隔离与资源有界 | 结构锚定的旁路请求一律走独立 `ephemeral` 会话且答完即销；活跃 MCP 子进程、磁盘外置产物与日志均受硬上限约束 |
| 8. 多后端隔离与防环 | 单进程多后端各自独立维护模型表、冷却状态与 MCP 会话令牌；自动剔除 `exclude_providers` 前缀族与 `molten/*` 自环条目；缺失上游凭据快速返回 `424 Failed Dependency` |

## 7. 双面 MCP、多执行面虚拟化与 `$MOLTEN_VAULT` 拦截管线（按需启用 `[features]`）

为满足单会话跨多执行环境路由与敏感输出零明文保护，同时保持单执行面默认部署 **100% 字节级向后兼容**，`molten` 通过默认全关的 `[features]`（`multi_plane`、`syscall_interceptors`、`vault_redaction`，支持环境变量 `MOLTEN_FEATURE_*` 覆盖）提供双面 MCP 与回环总线拦截架构：

```mermaid
flowchart LR
  subgraph Client["下游控制客户端 (h_down · 拥有工具与终审权)"]
    C_HTTP["OpenAI / Anthropic 请求<br/>(+ 可选 x-molten-planes 头)"]
    C_CMCP["molten control-mcp (stdio)<br/>-> POST /v1/mcp/control"]
    C_EXEC["客户端工具沙箱与权限审批 UI"]
  end

  subgraph Kernel["molten 微内核 (:8318)"]
    K_CTRL["ControlMcpState<br/>8 项状态工具 + allowed_planes 上限"]
    K_POOL["McpPoolManager<br/>local_mcp_{plane_1..N}"]
    K_INT["InterceptorChain + SessionVaultStore<br/>写 spill-* 前脱敏 / 出站 JSON 还原"]
  end

  subgraph Upstream["上游推理运行时 (h_up)"]
    U_RT["agy acp / dsh acp / claude<br/>(原生宿主工具已锁死)"]
  end

  C_CMCP -->|"注册模板 / 改绑会话 / Vault 规则"| K_CTRL
  C_HTTP -->|"v=2 摘要增量"| U_RT
  U_RT <-->|"纯净统一 Schema"| K_POOL
  K_POOL <--> K_INT
  K_INT -->|"tool_suspend: 锁定 params + _molten_plane<br/>(控制工具免注退回客户端审批)"| C_EXEC
  C_EXEC -->|"tool_resume: 原始输出先置换为 $MOLTEN_VAULT_<16-hex>"| K_INT
```

- **北向多 `local_mcp_{plane}` 共享纯净暴露面（`features.multi_plane`）**：可执行工具归属下游控制客户端所有，不同执行面的工具 Schema 一致，仅路由参数不同。`McpPoolManager` 按会话绑定的 `ExecutionPlaneSpec { id, description, params, inject_plane_key }` 派生独立 `local_mcp_{id}` 回环实例（拒绝 `N x M` 异名工具膨胀），向模型剥离 `_molten_plane` 与锁定的 `params` 键，并在 `tool_suspend` 回传客户端时锁定写入 `params` 及（当 `inject_plane_key = true` 时）`_molten_plane = "{id}"`；严格校验 Schema 的客户端可设 `inject_plane_key = false`。
- **南向统一控制面 MCP 与零信任审批回弹（`molten control-mcp` + `POST /v1/mcp/control`）**：统一暴露执行面约定管理（`molten_plane_{list,upsert,delete}`）、会话发现与热改绑（`molten_session_{list,bind_planes}`）及 Vault 规则策略（`molten_vault_{status,add_pattern,set_policy}`）8 项状态工具，受各驱动 `allowed_planes` 交集白名单约束。客户端挂载的控制面工具随 `body.tools` 透传给推理模型时豁免注入执行面参数，且**绝不在网关内部静默自执行**，一律经 `tool_suspend` 退回客户端走人类审批；若在途挂起期间发生改绑，先原子记账 `stagedForReload = true` 保当轮 `tool_resume` 不断链，待下一轮入口自动触发 `session/load`（或规范化历史重放）热重挂。
- **跨执行面 `SyscallInterceptor` 与写盘前对称 `$MOLTEN_VAULT`（`features.syscall_interceptors` / `vault_redaction`）**：所有回环调用统一流经 `on_tool_call`（支持 `Proceed` 或 `ShortCircuit` 当轮原路打回）与 `on_tool_result` 钩子。内建 `VaultSyscallInterceptor` 封装按会话隔离、跨执行面共享的纯内存 `SessionVaultStore`：基于 9 类内置凭据规则与自定义线性 DFA 正则（`1 MiB` 状态机上限防回溯 DoS），**在写入 `spill/` 磁盘文件之前**将敏感值置换为定长无前缀碰撞的 `$MOLTEN_VAULT_<16-hex>` 句柄，并在出站挂起前递归还原 JSON 参数；`molten_vault_status` 仅返回规则名与掩码 SHA-256 摘要，永不回流明文。

## 8. 已知设计边界与实测适用范围

结合代码契约与 564 场真机消融实测（[BENCHMARK_OVERVIEW.zh-CN.md](BENCHMARK_OVERVIEW.zh-CN.md)），`molten` 的明确工程边界如下：

- **单机裸 BYOK Key 直连成本/延迟下界**：在 `0.02x` 前缀缓存定价且固定用户目录不断裂（`95%–97%` 缓存命中）下，`Pure dsh`（`$0.81` / 50 题）与 `Qoder native`（`$0.83` / 50 题）单题成本已逐题 `25:25` 统计打平（`Wilcoxon p = 0.592`）。若在单台可信机器上已持有裸 API Key，且无需挂载 OAuth/钥匙串运行时、无需零凭据容器沙箱、多执行面路由、`$MOLTEN_VAULT` 脱敏或跨栈限流热备，直接原生运行即可免去 MCP 桥接带来的 `+2.6–4.4` 步交互与 `+0.09–0.52 美分/题` 中位开销。
- **只做参数约定与状态隔离，不内置远端 SSH/mTLS 命令执行器**：`molten` 在 `tool_suspend` 时锁定注入 `_molten_plane` 与 `params` 并交还下游客户端，微内核自身绝不改写业务文件，也不附带跨主机远程 Shell 执行守护进程（跨容器或远端分发由下游控制端负责）。
- **回合边界热重挂与多执行面本地管道开销**：挂起半途改绑执行面需待下一轮入口经 `session/load` 生效；绑定 `N` 个执行面会建立 `N` 条本地 `mcp-stdio` 管道，不支持 `session/load` 的驱动（如 `claude -p`）在改绑或 `backend-switch` 时回退为规范化历史重放。
- **模式匹配范围与纯内存 `$MOLTEN_VAULT`**：盲态保险箱仅扫描 UTF-8 文本工具输出（单会话上限 `4,096` 句柄，守护进程重启即清空以杜绝秘密落盘），不解析图片/二进制流，也无法自动推断未命中任何正则规则的非结构化口语秘密。
- **钩子进程容错、显式会话键与同步慢工具**：`hook-gate` 编译进单一静态二进制以避免外部脚本崩溃导致 fail-open；下游完全缺失会话标识头/`prompt_cache_key`/`user` 且两窗口首条 `user` 字节完全相同时协议层无法拆窗；未暴露后台参数的第三方同步慢工具仍受上游单次工具等待上限约束；本地状态库（`sessions.json`、`session_planes.json`、`ContextStore`）面向单节点回环部署（默认 `127.0.0.1`，跨机访问需前置 SSH 隧道、Tailscale 或 mTLS 反向代理）。

## 9. 生态架构范式深度对比

如同 LSP（Language Server Protocol）将代码编辑器与语言语义分析引擎解耦，Agent 工程设施正从“单一垂直烟囱”走向“工作区执行平面与有状态推理平面的正交解耦”。围绕多运行时协同，当前主流架构可分为四类范式：传统单体垂直 Agent、全栈多 Agent IDE 与工作树容器（如 [Orca](https://github.com/stablyai/orca)）、一体化本地 Agent 启动与路由网关（如 [Liftgate](https://github.com/acking-you/liftgate)），以及 `molten` 所定义的**无头分平面回环 MCP 互操作内核**。

### 拓扑模型差异：1-to-N 全栈容器 vs M-to-N 分平面正交解耦

```mermaid
flowchart LR
  subgraph ORCA["A. Agent IDE Container (e.g. Orca · 1-to-N Vertical Stack)"]
    direction TB
    O_UI["Orca Desktop / Mobile / Bot Shell (Structured Chat + PTY + Worktree Manager)"]
    O_A1["agy CLI (runs agy native tools in worktree)"]
    O_A2["dsh --profile acp (runs dsh native tool-* in worktree)"]
    O_A3["Qoder CLI / Claude Code (runs in PTY / Structured Chat)"]
    O_UI --> O_A1 & O_A2 & O_A3
  end

  subgraph XMLB["B. Prompt-Adapted Agent Gateway (e.g. Liftgate)"]
    direction TB
    L_H["Any Harness (Chat / Responses / Messages)"]
    L_G["Gateway + Launcher (route graphs + prompt-XML tool adaptation on ACP)"]
    L_U["agy acp / CLI Runtime"]
    L_H --> L_G --> L_U
  end

  subgraph MOLT["C. Split-Plane Interoperability Kernel (molten · M-to-N Orthogonal Planes)"]
    direction TB
    M_H["Any Harness (Qoder / dsh / Claude Code / Codex / magpie / CLI inside Orca)"]
    M_K["molten (v=2 prefix chain + 32K/8K guards + BackendSlot router)"]
    M_U["agy acp / dsh --profile acp / claude (native tools locked by hook-gate / patch)"]
    M_M["molten mcp-stdio (structured tools/call -> 50ms batch suspend / in-place resume)"]
    M_H -->|"Stateless HTTP/SSE"| M_K -->|"<= 32 KiB delta"| M_U
    M_U -->|"stdio JSON-RPC"| M_M -->|"100% client-owned execution"| M_H
  end
```

### 六维机制级对照（以一手实现为准）

| 机制维度 | 单体垂直编码 Agent（单一运行时 CLI / IDE） | [Orca](https://github.com/stablyai/orca)（全栈多 Agent IDE） | [Liftgate](https://github.com/acking-you/liftgate)（一体化 Agent 网关） | `molten`（分平面互操作内核） |
|---|---|---|---|---|
| **1. 推理与执行面解耦度** | 1-to-1 紧耦合，工具栈、记忆与单一推理循环不可拆分 | **1-to-N 容器化托管**：Orca 的 Structured Chat 直接对接 `agy`、`dsh --profile acp`、`claude`、`codex`，或以 PTY 托管 `Qoder CLI`；每个会话内推理与宿主工具仍由该上游 CLI 自身闭环执行 | **M-to-N 解耦**（下游保留原客户端，上游负责推理），并捆绑 CLI 启动器（`lg cx/cc/dsh`）与 Web 面板 | **M-to-N 正交解耦且零 UI 侵入**：下游保留任意客户端完整工具集、Skills、记忆与 Diff 审批，上游收束为纯有状态推理引擎 |
| **2. 工具调用保真度与权限防线** | 单进程本地直接执行 | 上游 CLI 直接读写 Git Worktree；新建会话默认预填各 CLI 绕权参数（`--dangerously-skip-permissions`、`--yolo` 等，可切回 Manual），依赖 Worktree 检出目录隔离 | 在 ACP 路径下常将 `mcpServers` 置空，依赖系统提示词注入 XML 协议模拟工具调用并做流式文本修补 | **物理封锁上游原生工具**（`PreToolUse` `hook-gate`、`dsh-molten.patch.yml` 禁用 15 个 `tool-*` 插件、`--tools ""`），通过真实 stdio `local_mcp` 完成原生结构化 `tools/call` 挂起与原位恢复 |
| **3. 跨运行时交接与分叉** | 绑定单一运行时，不支持跨引擎迁移 | **UI 显式编排**：提供 `Hand off to agent` 菜单、限流重置后自动续跑、`/fork` 历史拷贝建新标签页、`/btw` / `/side` 并行侧聊，以及 Terminal 与 Structured Chat 间的转录迁移 | **路由图故障转移**：按权重/配额在多实例间切流，会话粘滞于选定实例 | **HTTP 协议内透明收敛**：同一 `X-Session-Id` 切模自动触发 `why = "backend-switch"` 全量历史迁移；前缀改写自动分叉；标题/建议/评审/压缩凭结构锚点自动走即用即销 `ephemeral` 旁路（无需手工敲 `/btw`） |
| **4. 上下文体积与缓存治理** | 仅服务自身内置会话格式 | 由被托管的各 CLI 自身管理其原生会话与 `/compact` 指令（Orca 负责转录分页展示与跨重启恢复） | 系统提示词蒸馏、工具目录折叠为可搜索 Hub、Code Mode 脚本修补及 `@passthrough` 开关 | **平衡剥离 `~24-30 KiB` 易变提醒**转入 4 个 `0ms` 本地内建 MCP 工具，凭 `v=2` 摘要链实现跨天 `~200 B` 增量续接，配合 `32 KiB` 保尾 `cb-*` 外置与 `8 KiB` 带 `L{line}` 报错诊断的 `spill/` 小票 |
| **5. 配额感知与职责边界** | 单一服务内闭环 | 桌面状态栏后台执行 `agy -p /usage`、额度轮询与本地价格表估算；支持覆写本机 `agy` 凭证存储切换登录态（受限于 `agy` 单机单登录态，不支持多账号并发隔离） | 内置 `lg quota`、多实例路由图与定时额度预热任务 | **最小语义内核边界**：暴露标准 `GET /v1/quota`、C9 双账本精确结算（`window_usage` + `magpie_deferred`）、`~100ms` HTTP `424` 缺凭据快败与 `magpie*`/`molten/*` 防自环过滤，与上层聚合器正交协同 |
| **6. 适用场景与正交组合性** | 单机已持裸 BYOK Key 且无隔离/热备需求时的最低成本直连选择 | 迁入统一桌面+手机 Agent 工作台、并行管理多 Worktree 与远程 SSH/Bot Worker | 用单一命令行启动器加内置 Web 仪表盘接管多款 CLI | **将因果会话记忆与双面 MCP 系统调用总线抽离为工作站常驻微内核**；支撑全功能 IDE 挂载无裸 Key 登录态 CLI、零凭据容器隔离、多执行面 `local_mcp_{plane}`、`$MOLTEN_VAULT` 盲态脱敏与双槽热备，亦可位于 Orca 下层正交叠合 |

## 10. 后续演进路线图

> **范围声明（当前已发布版本 vs. 后续计划）**：第 1 至 9 节以及 [564 场实测评测总览](BENCHMARK_OVERVIEW.zh-CN.md) 严格对应当前已发布的 `v0.1` 单机静态二进制。以下五项能力属于建立在现有模块接口（`ExecutionPlaneSpec`、`BackendSlot`、`InterceptorChain`、`BranchBook` + `ContextStore`、`SessionVaultStore`）之上的**后续计划（Roadmap）**，始终遵循“工具与审批归客户端、推理归后端 CLI、协议与状态归 `molten`”的职责边界。

```mermaid
flowchart LR
  subgraph SHIPPED["当前已落地模块 (v0.1 Shipped)"]
    direction TB
    S1["1. ExecutionPlaneSpec + local_mcp_{plane}<br/>目标环境参数锁定 + allowed_planes + control-mcp"]
    S2["2. 单端口多 BackendSlot 并存<br/>agy acp / dsh acp / claude + 会话中途切换"]
    S3["3. 本地 MCP 请求/结果拦截链<br/>on_tool_call (ShortCircuit) + on_tool_result"]
    S4["4. BranchBook v=2 + ContextStore<br/>30 KB -> ~200 B 增量去重 + 32K/8K 文件分页"]
    S5["5. 写临时文件前可逆密钥脱敏<br/>正则匹配 -> 定长 MOLTEN_VAULT 占位符与参数还原"]
  end

  subgraph ROADMAP["后续演进计划 (Roadmap)"]
    direction TB
    R1["A. 零密钥远端工作节点<br/>10 MB 内轻量节点出站 mTLS 反向接入 · 远端磁盘零密钥"]
    R2["B. 多后端模型并行协作<br/>共享同一会话上下文并发执行规划、改码与交叉检查"]
    R3["C. 写盘前高危校验与卡死自动切换<br/>落盘前拦截高危操作自修 · 连续重复报错自动切备用后端"]
    R4["D. 结合 Git/jj 快照的回滚与跨终端接续<br/>对话回退同步对齐代码快照 · IDE 与终端随时接续会话"]
    R5["E. 防公网外泄增强版密钥保护<br/>按目标环境受控还原 · 自动拦截携带占位符的外联请求"]
  end

  S1 --> R1
  S2 --> R2
  S3 --> R3
  S4 --> R4
  S5 --> R5
```

### 五个演进方向与现有模块对应关系

| 演进方向 | 当前已落地的代码基础（`v0.1`） | 后续目标与工程机制（Roadmap） |
|---|---|---|
| **1. 零密钥远端工作节点** | 会话级 `ExecutionPlaneSpec` 绑定、独立 `local_mcp_{id}` 环境挂载、发回客户端时锁定注入 `params`/`_molten_plane` 以及 `allowed_planes` 白名单（当前由客户端执行分发） | 支持远端 Linux CUDA 机器、临时容器或内网开发机使用同一 `< 10 MB` 二进制发起**出站 mTLS 反向连接**；开发者在本地客户端统一审批 Diff，**远端节点磁盘不存任何 API Key 或登录凭据** |
| **2. 多后端模型并行协作** | 单端口并存挂载 `agy acp`、`dsh --profile acp`、`claude -p` 等多 `BackendSlot`，支持同一 `X-Session-Id` 串行切换后端与 `ContextStore`（`cb-*`）上下文共享 | 从串行切换扩展为围绕同一会话上下文的并行分工：规划后端、快速改码后端与复核后端并发协同，降低单模型盲区与单一账号限流瓶颈 |
| **3. 写盘前高危校验与卡死自动切换** | 覆盖全环境的 `InterceptorChain`（`on_tool_call` 支持 `InterceptDecision::ShortCircuit` 当轮原路打回，`on_tool_result` 记录输出与统计计数） | 在拦截链上提供可选的写前校验与循环卡死检测：高危 `Edit`/`Bash` 在落盘前触发快速校验并当轮打回修正；连续多轮命中同一测试失败特征时自动切换到备用后端 |
| **4. 结合 Git/jj 快照的回滚与跨终端接续** | `BranchBook v=2` 前缀去重（`30 KB -> ~200 B`）、`32 KiB cb-*` / `8 KiB spill-*` 文件分页、`kept-reply.txt` 断流重放与多协议转换 | 将多轮对话分叉回退与 `git`/`jj` 工作区快照联动（回退对话时同步恢复代码状态，多窗口改同一文件行时提前提示），并支持同一活跃会话在 IDE 与命令行终端之间像 `tmux` 一样随时接续（Attach / Detach） |
| **5. 防公网外泄增强版密钥保护** | `SessionVaultStore` 在写 `spill-*` 临时文件前按 9 类内置规则 + 自定义正则替换为定长 `$MOLTEN_VAULT_<16-hex>` 占位符，并在发回客户端前递归还原 JSON 参数 | 增加目标路径与网络出站策略限制：仅对受信任目标环境还原真实凭据，对携带 `$MOLTEN_VAULT_*` 占位符执行 `curl`/Webhook 等公网外发的命令直接由拦截器阻断 |



