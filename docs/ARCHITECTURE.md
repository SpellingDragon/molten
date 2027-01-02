# 架构设计：AI Agent 运行时内核——解耦控制端、原生推理与工具执行

`molten` 是面向 AI Agent 的**轻量级有状态会话与工具调用总线运行时内核**（单一 `< 15 MB` Rust 静态二进制，`unsafe_code = "deny"`）。它永久驻留在**“有状态会话记忆（`BranchBook` + `ContextStore`）”与“每一次工具系统调用（`local_mcp_<env>` + `SyscallInterceptor`）”的唯一闭环交汇点**上，将传统单机编码工具中 1:1 焊死在同一进程里的**控制端界面**、**原生推理运行时**与**工作区工具执行**彻底拆开：

- **单机共驻模式（60 秒接入）**：将任意 OpenAI / Anthropic 控制客户端（Claude Code、Codex、Qoder Desktop、`dsh`、SDK）通过一键 `molten connect` 与统一单总线 `molten mcp` 接入本机已登录的官方有状态推理运行时（`agy acp`、`dsh --profile acp`、`claude`、`codex` 以及 `gemini-api`）。每个模型都运行在它出厂原生的有状态推理循环内，而文件读写、多环境路由与权限确认弹窗 **100% 留在你的客户端**，登录凭据 **100% 留在官方 CLI**。
- **四端自由拓扑 · 双向自由互联（同一 `< 15 MB` 二进制）**：`molten` 既可与控制端、执行端或推理端任一节点同机共驻，也可作为独立的 **第四端会话中枢（Session Hub）** 部署——任意异构控制端可凭 `x-molten-session-id`、`/s/:id/v1`、多轮 `/activate` 或 `molten_session_sync` 尾窗追平跨协议热接管同一会话；执行端首选运行 `molten mcp-serve` 发布标准 HTTP(S) MCP 供中枢经 `plane_endpoints` 直连（兼容标准 JSON 与 SSE 响应），NAT/内网零大模型密钥主机亦可运行 `molten plane-worker` 出站注册（未挂载平面自动回退控制客户端，**绝不内置远程命令执行器**）；推理端支持 `reasoning_slots` 混合编排 `local`、`remote-peer` 与内网出站 `molten reasoning-worker` 节点，并在首包发出前按 `fallback_slots` 自动脱敏重放容灾且在备槽健康时保持槽位粘性。所有跨机非本地流量统一采用 **GitHub 风格 SSH 公钥认证**（纯 Rust `ssh-key` 进程内 SSHSIG 验签与签发，仅 `sk-*`/加密私钥/ssh-agent 客户端签名时回退系统 `ssh-keygen -Y sign`；默认持久 `Bearer` 令牌 `token_ttl_secs = 0`，吊销公钥即时失效，无需 SSH 隧道）。

`molten` 完全基于**官方公开的 ACP、stdio MCP 与 `PreToolUse` Hooks 接口**，衔接会话增量续接与本地工具挂起恢复（`tool_suspend` <-> `tool_resume`）。协议逐字段映射见 [PROTOCOLS.md](PROTOCOLS.md)，后端驱动细节见 [DRIVERS.md](DRIVERS.md)，运维配置见 [OPERATIONS.md](OPERATIONS.md)，564 场实测基准见 [BENCHMARK_OVERVIEW.zh-CN.md](BENCHMARK_OVERVIEW.zh-CN.md)。

## 1. 核心架构命题：为什么散装工具拼不出三端解耦？

前沿 Agent 能力早已不再只是“一个无状态 HTTP Token 接口”——各大实验室交付的是**模型与自家有状态推理循环（Harness）联合强化学习训练的整体**（如 `agy`、`dsh`、`claude`、`codex`）。然而当前主流工具仍把交互界面、会话记忆、本地工具与单一厂商模型焊死在单机单体窗口中。一旦开发者试图跨栈组合，无论是直接硬连还是用外部散装组件拼凑，都会撞上四道物理断裂墙：

1. **脱离原生循环的能力退化 vs. `--yolo` 越权脑裂**：若为了保留熟悉的 IDE 而退回调用无状态裸 HTTP API，模型便脱离了出厂联合训练的有状态推理循环，长程规划与工具步进稳定性明显折损，且无法复用桌面订阅登录态；反之，若直接拉起另一家官方 CLI 并以 `--yolo` / `--dangerously-skip-permissions` 放行其内置读写与 Shell 工具，后端进程就会绕过客户端 Diff 视图与权限弹窗直接改脏工作区；若用系统提示词伪造 XML 文本模拟工具，又会在长流式输出中频发格式崩流。
2. **无状态重传击穿缓存与单向压缩失忆**：无状态 HTTP 客户端每轮重发 `24-30 KiB` 的历史对话、动态时间戳与 `<system-reminder>` 块，直接打碎后端有状态会话的前缀缓存并造成双重历史膨胀；一旦会话突破窗口触发客户端单向有损摘要压缩，早期精确接口定义、设计约束与报错栈即永久丢失。
3. **跨协议割裂与后台杂项请求污染主会话**：不同客户端分别讲 OpenAI Chat Completions、OpenAI Responses 与 Anthropic Messages 方言，并在同一通道并发混发标题生成、输入建议、自动评审与上下文压缩请求；若无内核级结构锚点识别与临时旁路隔离，后台杂项调用会直接污染甚至打断唯一活跃的有状态主推理会话。
4. **外部散装工具（HTTP 网关 + 外挂 MCP + 多分支工作台）的边界断裂**：无状态 HTTP 网关（如 LiteLLM / CCR）只看得到单次请求包，触碰不到工具执行闭环，也连不上 stdio 登录态 CLI；外挂 MCP 只能新增扩展工具，接管不了客户端内置的 `Read`/`Edit`/`Bash` 与写盘前脱敏；多分支工作台（如 Orca）擅长管理多个 Git Worktree 终端标签页，却跨不过各家 CLI 封闭的私有会话记忆。唯有站在**会话记忆**与**每次工具调用**交汇点上的运行时内核，才能把三端真正闭环解耦。

## 2. 分平面控制流反转

`molten` 将**推理平面**与**执行平面**彻底解耦：上游运行时被收口为纯推理引擎，一切宿主副作用均经回环 MCP 反转回下游客户端或目标执行面执行。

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
  Server->>Driver: Dispatch bounded prompt (<= 32 KiB, Vault-redacted cb-*) to target BackendSlot
  Driver->>Runtime: ACP stdio / stream-json / JSONL / HTTPS request
  Runtime->>MCP: stdio JSON-RPC tools/call (1..N parallel calls)
  MCP->>Server: POST /internal/mcp (x-bridge-mcp-token + 50ms/25ms coalesce)
  Server-->>Client: Return tool_calls frame (tool_suspend)
  Client->>Server: Resubmit conversation with tool results
  Server->>Core: Vault-redact -> inline (<= 8 KiB) or write spill/ JSON ticket (> 8 KiB)
  Server-->>MCP: tool_resume payload (+ bounded task notifications)
  MCP-->>Runtime: JSON-RPC tool result
  Runtime->>Driver: Final response stream & upstream token usage
  Driver->>Server: Reconcile dual-ledger usage (window + magpie delta)
  Server-->>Client: Final completion frame
```

### 关键协同机制

- **单一规范化轮次表示**：所有下游 HTTP/SSE 协议在 `molten-core::protocol` 中统一投影为同一内部轮次结构；历史剥离、摘要链分叉检测、32 KiB 预算外置、8 KiB 溢写小票与双账本用量对账仅在规范化层实现一次。
- **零客户端名路由层**：客户端差异（如压缩分叉锚点、工具读图合成追问、长耗时工具参数钳制）全部提炼为 `molten-core::anchors` 与 `molten-core::history` 中的通用结构锚点，绝不依赖 `User-Agent` 或客户端品牌名硬编码分发。
- **四类有状态驱动执行面收口**：
  - `acp` 驱动在 `mcp_only = true` 下写入 `<state-dir>/workspace/.agents/hooks.json`，由 `molten hook-gate` 拦截 `PreToolUse` 并回连 `POST /internal/hook`，仅放行 `call_mcp_tool`、`mcp_*` 与路径反穿越校验通过的 `/antigravity-cli/mcp/<server>/<file>` schema 读取。
  - `dsh` 驱动（`dsh --profile acp`）在 `mcp_only = true` 下自动生成 `<state-dir>/dsh-molten.patch.yml` 禁用全部 15 个内置 `tool-*` 插件并写入 `<state-dir>/workspace/hooks.json`，同时启用按会话 1:1 绑定的回环 MCP 令牌池以兼容不携带每次调用 `_meta` 的 `tools/call`。
  - `claude-code` 驱动在命令行参数中强制注入 `--tools ""`、`--strict-mcp-config` 与 `--mcp-config <loopback.json>`，从进程启动层关闭全部原生工具，并通过统一 `CancelState` 互斥锁消除生成前与拉起窗口内的取消竞态。
  - `codex` 驱动保留本地 `config.toml` 加载（不传 `--ignore-user-config`/`--strict-config`），注入 29 项 `-c` 原生能力封锁覆盖、预置 `trusted_hash` 信任的 `PreToolUse` 门禁 hook（`molten hook-gate --dialect codex`）与 `mcp_servers.*` 回环 MCP 覆盖（`strict_mcp = false` 时放行所有 MCP 工具但仍拒原生工具），并将线程映射按 `slot_id` 持久化至 `state.db`（`driver_known_sessions` 表）且通过 `CancelState` 消除取消竞态。
- **MCP 就绪门禁、LRU 子进程回收与取消边界**：`mcp_only = true` 下发送首轮 `session/prompt` 前等待 `local_mcp` 完成 `tools/list` 就绪（超时可重试，耗尽返回 `503 Retry-After: 2`）；`acp` 对 `session/cancel` 施加有界超时（通知 `2,000 ms` + 宽限 `2,000 ms`）并在写帧中断时主动剔除损坏连接；`TurnEngine` 在 `open_stateful_session` 之后二次复检客户端 `aborted` 标记并在 `handle_ephemeral_turn` 中同样响应断连取消；活跃带 MCP 子进程的会话数超出 `max_live_mcp_sessions`（默认 `16`）时按 LRU 回收闲置池。

## 3. 多后端隔离、分布式推理互联与粘性首包前容灾（`BackendSlot` / `ReasoningSlotSpec`）

无论是单机共驻（`upstream = "acp"` 且 `[dsh] enabled = true`）还是四端分布式 `[[reasoning_slots]]` 拓扑，`TurnEngine` 均将各路推理运行时封装为相互隔离的 `BackendSlot`：

```mermaid
flowchart TD
  REQ["Inbound Canonical Request"] --> MR["Model & Backend Resolver"]
  MR -->|"acp/{model} or ACP catalog hit"| B1["BackendSlot: acp (primary)"]
  MR -->|"dsh/{model} or DSH catalog hit"| B2["BackendSlot: dsh (secondary)"]

  B1 --> C1["Cooldown Ledger (state.db: backend_cooldowns)"]
  B1 --> P1["MCP Pool (shared pool + _meta routing)"]
  B2 --> C2["Cooldown Ledger (state.db: backend_cooldowns)"]
  B2 --> P2["MCP Pool (1:1 per-session token binding)"]

  SW{"BranchRecord.backend != target?"}
  B1 & B2 --> SW
  SW -- "No (same backend / sticky failover)" --> CONT["Incremental continue / session resume"]
  SW -- "Yes (why = backend-switch)" --> MIG["Discard old backend branch & replay full canonical history onto target"]
```

- **确定性模型路由与防泄漏**：`GET /v1/models` 聚合所有已加载 `BackendSlot` 的基础模型清单。路由解析支持 `auto` / `default`（直达主槽位）、自动剥离 `-YYYYMMDD` 日期后缀、点号与连字符同家族透传（绝不做跨厂商档位猜测），并禁止未命中任何后端目录的模型泄漏进 `gemini-api`。`dsh` 槽位在解析 `configOptions` 时自动剔除匹配 `exclude_providers` 前缀族（`magpie`、`magpie-*`、`magpie_*`）的提供方以及任何 `molten/*` 自引用模型。
- **跨后端会话迁移与健康备槽粘性**：`BranchBook` 中的每条 `BranchRecord` 记录归属 `backend`。当同一会话主动跨后端切换模型时，`TurnEngine` 自动关闭旧后端会话并以 `how = "branch"`、`why = "backend-switch"` 将完整规范化历史迁移至新后端；当会话因主槽冷却或首包前故障已容灾至健康的 `fallback_slots` 备槽后，即使主槽冷却到期，同会话后续轮次仍保持在健康备槽上粘性续接，不强行切回摧毁暖上下文。
- **独立冷却与凭据快速失败**：某一路后端触发 `429` 限流、连续上游错误或缺失上游 API Key（立即映射为 HTTP `424 Failed Dependency`）时，仅更新该 `BackendSlot` 在 `state.db`（`backend_cooldowns` 表）中的冷却状态，不会阻塞同进程内另一健康后端的请求。
- **分布式推理三模态与远程 MCP 回调桥接（`features.distributed_fabric = true`）**：`[[reasoning_slots]]` 支持 `local`（同机驱动）、`remote-peer`（中枢经 `peer_url` 直连远端 `molten` 节点 `/v1/fabric/reasoning/rpc`）与 `registered-peer`（内网算力机以 `molten reasoning-worker --hub <url> --slot <id>` 出站长轮询领单）；远端推理循环内触发的 `local_mcp` 工具调用自动经 `/v1/fabric/reasoning/mcp-*` 跨网桥接回第四端中枢的工具总线。
- **首包前 `fallback_slots` 自动脱敏容灾**：当主槽位处于冷却期，或在**首个语义输出块下发下游之前**遇到可转移错误（`DriverError::is_failover_eligible`）时，`TurnEngine` 按序遍历 `fallback_slots`，从 `state.db` 的 `session_transcripts` 表加载完整历史并经 `SessionVaultStore` 脱敏后重放至健康备槽，更新响应头 `x-molten-backend-slot`；一旦已向下游写出流式内容则严禁中途切槽，杜绝半截响应撕裂。

## 4. 5-Crate 单向依赖拓扑

```mermaid
flowchart TD
  CLI["molten-cli (up / connect / serve / status / doctor / mcp / plane-worker / reasoning-worker)"] --> SRV["molten-server (axum HTTP+SSE / TurnEngine / BackendSlot / control_mcp / fabric_api)"]
  CLI --> DRV["molten-drivers (ReasoningDriver: acp / dsh / claude-code / gemini-api / codex / peer)"]
  CLI --> MCP["molten-mcp (local_mcp stdio / ExecutionFabricRegistry / SyscallInterceptor)"]
  SRV --> DRV
  SRV --> MCP
  DRV --> CORE["molten-core (config / protocol / history / anchors / store / BranchBook / planes / vault / spill / tasks)"]
  MCP --> CORE
  SRV --> CORE
  CLI --> CORE
```

| Crate | 核心模块 / 职责 | 边界约束 |
|---|---|---|
| `molten-core` | `config`（`FeaturesConfig` 默认全开、`ReasoningSlotSpec`、`validate_with_state_dir` 及跨表引用完整性校验）、`store`（单一 SQLite WAL `StateDb`）、`protocol`、`history`、`anchors`、`session`（`BranchBook` 增量 UPSERT、`session_events` 尾窗同步、`session_transcripts`）、`planes`（归一化执行面表与 `SessionPlaneBindings`）、`vault`（`SessionVaultStore` AEAD 加密落盘）、`context_store`（写 `cb-*.txt` 前脱敏）、`spill`、`tasks`、`hook_gate`、`trace`、`translate` | 纯协议、策略与持久化内核；零 HTTP 监听与上游子进程耦合 |
| `molten-mcp` | `local_mcp`（池内多平面路由）与只读压缩 `local_mcp_ro` stdio JSON-RPC 2.0 服务、`fabric`（`ExecutionFabricRegistry` 直连 HTTP MCP 与出站 `plane-worker` 队列分发、锁定参数剥离与注入）、父子代理 Vault 作用域继承与分离执行面子代理 `isolation` 参数运行时剥离、`50ms/25ms` 聚合窗、4 内建按需读取工具、`interceptor`（`SyscallInterceptor` / `VaultSyscallInterceptor`）、共享池与 1:1 会话令牌池 | 普通工具内联上限 `8,192 B`、Read 类文件读取工具内联上限 `32 KiB`（均受 `max_inline_bytes` 约束；超限溢写后的 JSON 小票严格 `<= 8,192 B`）；不内置任何自定义 Shell 命令执行器，仅桥接标准 MCP JSON-RPC 2.0 |
| `molten-drivers` | `ReasoningDriver` 异步 trait、`acp`（含 `agy` / `generic` 与 `dsh --profile acp` 及有界取消超时）、`claude-code`、`gemini-api`、`codex`（线程映射入 `StateDb::driver_known_sessions`）五类内置驱动、`peer`（`PeerReasoningDriver` / `ReasoningFabricRegistry` / `is_failover_eligible`）、能力探测与 Unix `setsid` 进程组监管 | 工作区 `unsafe_code = "deny"`（仅 `proc_group` 受控封装信号调用）；绝不直接读写下游工作区 |
| `molten-server` | `axum` 多协议路由、鉴权、请求节流、全进程单源 `vault_store` 与 `interceptor_chain` 装配、`TurnEngine` 挂起/重放/恢复与粘性 `fallback_slots` 容灾、`control_mcp`（统一鉴权 `POST /v1/mcp` 与兼容路由 `/v1/mcp/control`、`/v1/planes/:plane_id/mcp`）、`state_api`（含按会话归属校验的 `spill-*` 读取）、`fabric_api`（鉴权 `/v1/fabric/*` 互联端点）、`/internal/mcp` 与 `/internal/hook` 回环守卫 | 不包含按客户端品牌名硬编码的分发逻辑；无独立未鉴权平行平面 MCP 路由；绝不在网关内部静默自执行模型发起的控制面工具调用 |
| `molten-cli` | `up`（支持 `--upstream` 落盘）、`connect`（零 `401` 首次引导、`--mcp-only`、统一挂载 `molten mcp`、`claude` 写 `~/.claude.json` + `~/.claude/settings.json` `env`）、`serve`、`status`、`set-key`、`doctor`、`mcp`（统一单总线 stdio 桥）、`mcp-serve`、`plane-worker`、`reasoning-worker` 运维入口，以及内部自举子命令 `mcp-stdio` 与 `hook-gate` | 单一二进制自举，零外部脚本解释器依赖 |

## 5. 状态布局与持久化

状态目录默认为 `~/.config/molten`（可经 `MOLTEN_DIR` 或兼容别名 `BRIDGE_DIR` 覆盖），目录按 `0700` 创建。全部结构化运行态统一收敛至单一嵌入式 SQLite WAL 数据库 `state.db`（零外部数据库进程，不再产生多份分散 JSON 账本）：

| 路径 | 作用 | 回收与维护策略 |
|---|---|---|
| `config.toml` / `config.json` | 服务端网络、预算、主/副后端、`[features]`（默认全 `true`）、`execution_planes`、`plane_endpoints` 与 `reasoning_slots` 配置 | 用户、`molten set-key`、`molten up` 或 `molten connect` 管理 |
| `state.db`（含 `-wal` / `-shm`） | 单一权威 SQLite WAL 状态库，包含：`session_branches`（按 `session_id` 增量 UPSERT 的 `BranchBook v=2` 活跃分支索引）、`session_events`（事件游标与 `SessionPreempted` 审计）、`session_transcripts`（零前缀接管与容灾重放转录）、`plane_templates` / `workspace_planes` / `plane_router_meta` / `plane_session_bindings`（归一化执行面路由表）、`driver_known_sessions`（按 `slot_id` 隔离的 `claude`/`qoder`/`codex` 上游会话与 `external_id` 映射）、`vault_handles`（AEAD 加密句柄表）、`ssh_issued_tokens` / `ssh_client_tokens`、`backend_cooldowns` 与 `tasks` | 事务原子落盘；空闲分支超 `archive_after_days`（默认 `30` 天）迁入归档；`tasks` 按 `task_retention_days`（`7` 天）与 `task_max_entries`（`500`）修剪；`SIGTERM` 排空时增量写回在途检查点 |
| `vault.key` | `$MOLTEN_VAULT` 的 `ChaCha20-Poly1305` AEAD 32 字节本地主密钥（`0600` 权限） | 首次启动自动生成，支撑跨重启无损还原 |
| `authorized_keys` | 服务端受信任 OpenSSH 公钥列表（`molten auth add-key/list-keys/remove-key` 管理） | `validate_with_state_dir` 启动校验自动识别 |
| `state.db` 的 `session_archives` 表 | 过期分支 gzip 压缩归档记录（`record_gzip`，存于 SQLite 单库内，不再写独立 `.gz` 文件） | 随定期 `sweep_runtime` 迁入 |
| `context/<sessionId>/` | 经 `$MOLTEN_VAULT` 脱敏后再落盘的 32 KiB 外置上下文块（`cb-*.txt`）与客户端断连全文留存 `kept-reply.txt` | 孤儿目录超 `context_orphan_hours`（默认 `1h`）清理；冷目录受 `200` 份 / `64 MiB` LRU 双上限约束 |
| `spill/spill-<hash>.txt` | 超过内联阈值（普通工具 `8,192 B`；`Read`/`Read_File`/`ReadFile`/`View_File`/`ViewFile` 为 `32 KiB`，受 `max_inline_bytes` 约束）的工具输出与后台任务原文（写盘前经 `$MOLTEN_VAULT` 脱敏，经 `state_api` 读取时强制校验会话归属，跨会话返回 `404`） | 受 `spill_retention_hours`（`24h`）、`spill_max_files`（`500`）、`spill_max_bytes`（`64 MiB`）回收 |
| `workspace/.agents/hooks.json` | `acp` 驱动 `mcp_only = true` 时的 `PreToolUse` 钩子配置 | 服务启动与 `doctor` 时校验重写 |
| `workspace/hooks.json` & `dsh-molten.patch.yml` | `dsh` 驱动 `mcp_only = true` 时的 15 原生插件禁用补丁与钩子配置 | 服务启动时原子生成 |
| `autowake-serve.pid` / `autowake.flock` | 自动拉起本地守护进程时的 PID 记录与 flock 互斥锁文件 | 启动前探测进程存活，自动清理僵死 PID 并保留在活进程 |
| `requests.jsonl` / `mcp.log` | 主进程结构化 JSON 行请求日志（固定 `<state-dir>/requests.jsonl`）与回环 MCP 审计日志 | `requests.jsonl` 按内置 `LOG_MAX_BYTES`/`LOG_KEEP` 轮转（`MOLTEN_LOG`/`BRIDGE_LOG` 的 `default_log_file` 生产零调用）；`mcp.log` 超 `mcp_log_max_bytes`（默认 `5 MiB`）轮转，保留 `mcp_log_keep`（默认 `3`）份 |
| `traces/trace-*.json` | 可选三阶段请求/归一化链/出站 blocks 快照（默认关闭） | 超 `max_entries`（默认 `200`）按时间轮转 |

## 6. 核心不变量

| 不变量 | 架构保证 |
|---|---|
| 1. 严格前缀与多模态无碰撞 | 增量续接仅在剥离易变块后的 `v=2` 严格前缀摘要链匹配（含多模态 `sortKeys` 内容短哈希）、复合会话作用域兼容且目标 `BackendSlot` 一致时命中；`200` 完成后原样重发、前缀改写或主动跨后端切模一律新建分支重灌完整历史 |
| 2. 输入保尾、陈旧快照不内联且写盘前脱敏 | 压缩恢复文件快照与历史技能无视 `32,768 B` 门槛无条件外置为 `before-compaction`；超预算单轮请求保尾外置并标注 `scope`；`cb-*.txt` 与容灾重放消息在落盘/派发前经 `SessionVaultStore` 脱敏；`tool_choice="none"` 时绝不输出幽灵 `cb-*` ID |
| 3. 输出有界、归属隔离且不丢中段诊断 | 普通工具内联上限 `8,192 B`、Read 类文件读取工具内联上限 `32 KiB`（均受 `max_inline_bytes` 约束；溢写后返回的 JSON 小票严格 `<= 8,192 B`）；超限输出经 Vault 脱敏后原子落盘 `spill/` 并返回头尾预览、总行数与中段错误行 `diagnostics`；`state_api` 读取 `spill-*` 严格按会话归属隔离（跨会话 fail-closed `404`） |
| 4. 任务通知当轮单次送达 | 任务终态仅由 `<task-notification>` 更新至 `state.db`（`tasks` 表）；`tool_resume` 期间到达的纯通知随首个存活工具结果附带有界通知块送达，不误触发 `tool_interrupt` |
| 5. 就绪才发令、取消无竞态与断连回放 | `mcp_only` 下等待 `tools/list` 就绪后才发送首轮提示；全驱动统一取消状态机与 `acp` 有界取消超时消除取消竞态；客户端中途断连但上游已完成推理时，完整答复原子写入 `kept-reply.txt` 供下次同链请求单次无损 `replay` 并即刻清理 |
| 6. 执行权严格归属目标平面与客户端 | `molten` 只负责协议投影、超时钳制/后台化、分离平面子代理 `isolation` 剥离与钩子封锁，绝不代下游客户端直接读写业务工作区 |
| 7. 旁路隔离与资源有界 | 结构锚定的旁路请求一律走独立 `ephemeral` 会话且答完即销（同样支持断连取消）；活跃 MCP 子进程、磁盘外置产物与日志均受硬上限约束 |
| 8. 多后端隔离、防环与粘性容灾 | 单进程多后端各自独立维护模型表、`backend_cooldowns` 与 MCP 会话令牌；自动剔除 `exclude_providers` 前缀族与 `molten/*` 自环条目；禁止未匹配模型泄漏至 `gemini-api`；故障转移至健康备槽后保持槽位粘性；缺失上游凭据快速返回 `424 Failed Dependency` |

## 7. 统一单总线 MCP、四端双向互联与重启安全 `$MOLTEN_VAULT`（`[features]` 默认全开）

`molten` 默认开启全部四项核心特性开关（`multi_plane = true`、`syscall_interceptors = true`、`vault_redaction = true`、`distributed_fabric = true`，仍可按需在 `config.toml` 或经 `MOLTEN_FEATURE_*` 环境变量逐项关闭），开箱即提供统一单总线 MCP、四端互联与单源 `$MOLTEN_VAULT` 保护：

```mermaid
flowchart LR
  subgraph Client["控制端客户端 (意图、热接管与审批权)"]
    C_HTTP["OpenAI / Anthropic 请求<br/>(+ 可选 x-molten-session-id / /p/:plane / /s/:id)"]
    C_MCP["molten mcp (统一单总线 stdio)<br/>-> POST /v1/mcp"]
    C_EXEC["客户端工具沙箱与权限审批 UI"]
  end

  subgraph Kernel["molten 第四端会话中枢 / 共驻内核 (:8318)"]
    K_CTRL["统一鉴权 /v1/mcp 总线 + BranchBook v=2<br/>17 项 molten_* 工具 + state.db (SQLite WAL)"]
    K_POOL["McpPoolManager + ExecutionFabricRegistry<br/>local_mcp / local_mcp_ro + isolation 剥离"]
    K_INT["单源 InterceptorChain + AEAD SessionVaultStore<br/>写 spill/ & cb-* 前脱敏 / 父子代理共享作用域"]
  end

  subgraph ExecFabric["执行端纯 MCP 节点 (可选，零大模型密钥)"]
    E_NODE["molten mcp-serve + plane_endpoints (标准 HTTP/HTTPS MCP)<br/>或内网出站 molten plane-worker (自动 SSH 鉴权)"]
  end

  subgraph Upstream["推理端有状态运行时 (本机或跨网节点)"]
    U_RT["local / remote-peer / molten reasoning-worker<br/>(agy / dsh / claude / codex 宿主工具物理锁死 + 粘性 fallback_slots)"]
  end

  C_MCP -->|"管理平面 / 会话同步 / 夺回 / Vault / 代理调用"| K_CTRL
  C_HTTP -->|"v=2 增量或零前缀热接管"| U_RT
  U_RT <-->|"纯净统一 Schema (本地或 /v1/fabric 回调)"| K_POOL
  K_POOL <--> K_INT
  K_INT -->|"已挂载平面: 纯 MCP 分发 + 锁定 params"| E_NODE
  K_INT -->|"未挂载平面或控制工具: tool_suspend 回退审批"| C_EXEC
  C_EXEC -->|"tool_resume: 输出先置换 $MOLTEN_VAULT"| K_INT
```

- **北向统一 `local_mcp` 池内多平面路由与分离执行面约束**：北向 MCP 服务名恒为 `local_mcp`（只读压缩 `local_mcp_ro`），池内再按平面分发；`McpPoolManager` 按会话绑定的 `ExecutionPlaneSpec { id, description, params, inject_plane_key }` 净化工具 Schema（向模型隐藏 `_molten_plane` 与锁定的 `params` 键；若工具原始 `inputSchema` 声明 `additionalProperties: false` 且未列明 `_molten_plane`，自动省略注入）；当会话运行在分离执行面上时，运行时自动剥离子代理调用中的 `isolation` 参数，防止子代理越出绑定执行面。若目标平面在 `ExecutionFabricRegistry` 中已通过 `[[plane_endpoints]]` 直连或 `molten plane-worker` 出站挂载，工具调用经拦截链还原 `$MOLTEN_VAULT_*` 并注入锁定 `params` 后通过标准 MCP JSON-RPC 2.0 分发至该 MCP 宿主（冷远端端点在 `tools/list` 时按需异步刷新目录），否则平滑走 `tool_suspend` 交还控制客户端执行。
- **南向统一鉴权单总线 MCP（`molten mcp` + `POST /v1/mcp`）**：所有 `molten connect` 场景统一挂载单一 `molten mcp`（支持 `--plane` / `--session`），底层收敛至唯一经过统一鉴权的 `control_mcp` 路由（`/v1/mcp` 及兼容别名 `/v1/mcp/control`、`/v1/planes/:plane_id/mcp` 共用同一鉴权与单源拦截器，已彻底删除历史上平行存在的未鉴权独立平面路由）。纯本地模式下 `/v1/mcp` 仅暴露 17 项 `molten_*` 控制与会话工具，绝不暴露始终报错的占位工作区工具；模型发起的 `molten_*` 控制调用豁免注入执行面参数并原样经 `tool_suspend` 退回控制客户端走人类审批。
- **单源 `SyscallInterceptor` 与重启安全 AEAD `$MOLTEN_VAULT`**：`build_router`、`start_server` 与 `TurnEngine` 全局共享同一份 `SessionVaultStore` 与 `InterceptorChain`。`SessionVaultStore` 以 `0600` 权限的 `vault.key` 作为主密钥，通过 `ChaCha20-Poly1305` AEAD 加密存入 `state.db`（`vault_handles` 表），支持跨服务重启无损还原与父子代理共享 Vault 作用域（通过 `ledger_parent_session` 继承父会话作用域且子会话清理不破坏父会话保险箱）。`VaultSyscallInterceptor` 与 `ContextStore` 在写入 `spill/`、`> 32 KiB` `cb-*.txt` 以及故障转移重放消息之前完成 9 类内置凭据格式与自定义线性 DFA 正则盲化，在出站前递归还原 JSON 参数；`molten_vault_status` 仅返回规则名与掩码 SHA-256 摘要，永不回流明文。

## 8. 已知设计边界与实测适用范围

结合代码契约与 564 场单机基线消融实测（[BENCHMARK_OVERVIEW.zh-CN.md](BENCHMARK_OVERVIEW.zh-CN.md)），`molten` 的明确工程边界如下：

- **单机裸 BYOK Key 直连成本/延迟下界**：在 `0.02x` 前缀缓存定价且固定用户目录不断裂（`95%–97%` 缓存命中）下，`Pure dsh`（`$0.81` / 50 题）与 `Qoder native`（`$0.83` / 50 题）单题成本已逐题 `25:25` 统计打平（`Wilcoxon p = 0.592`）。若在单台可信机器上已持有裸 API Key，且无需挂载 OAuth/钥匙串运行时、无需零凭据容器沙箱、多执行面路由、`$MOLTEN_VAULT` 脱敏或跨栈限流热备，直接原生运行即可免去 MCP 桥接带来的 `+2.6–4.4` 步交互与 `+0.09–0.52 美分/题` 中位开销。
- **只管会话记忆与标准 MCP 桥接，绝不内置远程命令执行器**：`molten`（包括 `molten mcp-serve` 与 `molten plane-worker`）绝不内置任意远程 Shell 或文件改写执行器——它们仅将中枢的 `tools/call` 桥接至目标主机上已有的本地 `stdio` / HTTP 标准 MCP 服务或按需冷唤醒的本地编码 CLI（沙箱与权限规则完全留在该 MCP 宿主或未挂载回退的控制客户端内）。
- **首包前容灾边界与回合边界热重挂**：`fallback_slots` 仅在主槽位冷却或首个输出块发出前故障时脱敏重放切换，切换至健康备槽后保持粘性不中途倒切；已输出流式 token 后绝不中途切槽以免撕裂响应；回合中途改绑执行面立即更新绑定表并持久化（返回 `immediate: true`、`stagedForReload: false`），上游子进程的 MCP 挂载在后续会话准备/装载对齐平面指纹时刷新。
- **模式匹配范围与 AEAD `$MOLTEN_VAULT`**：盲态保险箱仅扫描 UTF-8 文本工具输出、外置块与容灾重放正文（自定义正则单条长度上限 1-4,096 字节而非句柄数上限，句柄以 `ChaCha20-Poly1305` AEAD 落盘 `state.db` 并由 `0600` `vault.key` 保护），不解析图片/二进制流，也无法自动推断未命中任何正则规则的非结构化口语秘密。
- **钩子进程容错、显式会话键与跨网 SSH 强鉴权**：`hook-gate` 编译进单一静态二进制以避免外部脚本崩溃导致 fail-open；下游既未传 `x-molten-session-id` 也缺失常规会话标识头且两窗口首条 `user` 字节完全相同时协议层无法拆窗；默认绑定 `127.0.0.1`，所有非本地流量（非回环监听、开启 `auth.require_ssh_auth`、非回环对端 IP 或携带非回环 `X-Forwarded-For` / `Forwarded` / `X-Real-IP` 头）一律拒绝静态 `key` 并强制要求 GitHub 风格 SSH 公钥认证（纯 Rust `ssh-key` 进程内 SSHSIG 验证，无需 SSH 隧道，跨公网建议配合 HTTPS 反向代理加密传输）。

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
    M_K["molten (v=2 prefix chain + 32K/8K guards + BackendSlot router + state.db)"]
    M_U["agy acp / dsh --profile acp / claude / codex (native tools locked)"]
    M_M["molten mcp-stdio (structured tools/call -> 50ms batch suspend / in-place resume)"]
    M_H -->|"Stateless HTTP/SSE"| M_K -->|"<= 32 KiB delta"| M_U
    M_U -->|"stdio JSON-RPC"| M_M -->|"100% client-owned execution"| M_H
  end
```

### 六维机制级对照（以一手实现为准）

| 机制维度 | 单体垂直编码 Agent（单一运行时 CLI / IDE） | [Orca](https://github.com/stablyai/orca)（全栈多 Agent IDE） | [Liftgate](https://github.com/acking-you/liftgate)（一体化 Agent 网关） | `molten`（分平面互操作内核） |
|---|---|---|---|---|
| **1. 推理与执行面解耦度** | 1-to-1 紧耦合，工具栈、记忆与单一推理循环不可拆分 | **1-to-N 容器化托管**：Orca 的 Structured Chat 直接对接 `agy`、`dsh --profile acp`、`claude`、`codex`，或以 PTY 托管 `Qoder CLI`；每个会话内推理与宿主工具仍由该上游 CLI 自身闭环执行 | **M-to-N 解耦**（下游保留原客户端，上游负责推理），并捆绑 CLI 启动器（`lg cx/cc/dsh`）与 Web 面板 | **M-to-N 正交解耦且零 UI 侵入**：下游保留任意客户端完整工具集、Skills、记忆与 Diff 审批，上游收束为纯有状态推理引擎 |
| **2. 工具调用保真度与权限防线** | 单进程本地直接执行 | 上游 CLI 直接读写 Git Worktree；新建会话默认预填各 CLI 绕权参数（`--dangerously-skip-permissions`、`--yolo` 等，可切回 Manual），依赖 Worktree 检出目录隔离 | 在 ACP 路径下常将 `mcpServers` 置空，依赖系统提示词注入 XML 协议模拟工具调用并做流式文本修补 | **物理封锁上游原生工具**（`PreToolUse` `hook-gate`、`dsh-molten.patch.yml`、`--tools ""`、`codex` 29 项 `-c` 配置覆盖封锁（不使用 `--strict-config`）），通过真实 stdio `local_mcp` 完成原生结构化 `tools/call` 挂起与原位恢复 |
| **3. 跨运行时交接与分叉** | 绑定单一运行时，不支持跨引擎迁移 | **UI 显式编排**：提供 `Hand off to agent` 菜单、限流重置后自动续跑、`/fork` 历史拷贝建新标签页、`/btw` / `/side` 并行侧聊，以及 Terminal 与 Structured Chat 间的转录迁移 | **路由图故障转移**：按权重/配额在多实例间切流，会话粘滞于选定实例 | **HTTP 协议内透明收敛**：同一 `X-Session-Id` 切模自动触发 `why = "backend-switch"` 全量历史迁移；粘性容灾不毁暖上下文；`molten_session_sync` 尾窗追平与多轮 `/activate` 夺回；标题/建议/评审/压缩凭结构锚点自动走即用即销 `ephemeral` 旁路 |
| **4. 上下文体积与缓存治理** | 仅服务自身内置会话格式 | 由被托管的各 CLI 自身管理其原生会话与 `/compact` 指令（Orca 负责转录分页展示与跨重启恢复） | 系统提示词蒸馏、工具目录折叠为可搜索 Hub、Code Mode 脚本修补及 `@passthrough` 开关 | **平衡剥离 `~24-30 KiB` 易变提醒**转入 4 个 `0ms` 本地内建 MCP 工具，凭 `v=2` 摘要链实现跨天 `~200 B` 增量续接，配合写盘前脱敏的 `32 KiB` 保尾 `cb-*` 外置与 `8 KiB` 带 `L{line}` 报错诊断的 `spill/` 小票 |
| **5. 配额感知与职责边界** | 单一服务内闭环 | 桌面状态栏后台执行 `agy -p /usage`、额度轮询与本地价格表估算；支持覆写本机 `agy` 凭证存储切换登录态 | 内置 `lg quota`、多实例路由图与定时额度预热任务 | **最小语义内核边界**：暴露标准 `GET /v1/quota`、C9 双账本精确结算（`window_usage` + `magpie_deferred`）、`~100ms` HTTP `424` 缺凭据快败与 `magpie*`/`molten/*` 防自环过滤，与上层聚合器正交协同 |
| **6. 适用场景与正交组合性** | 单机已持裸 BYOK Key 且无隔离/热备需求时的最低成本直连选择 | 迁入统一桌面+手机 Agent 工作台、并行管理多 Worktree 与远程 SSH/Bot Worker | 用单一命令行启动器加内置 Web 仪表盘接管多款 CLI | **将因果会话记忆与统一单总线 MCP 系统调用抽离为工作站常驻微内核**；支撑全功能 IDE 挂载无裸 Key 登录态 CLI、零凭据容器隔离、多执行面 `local_mcp` 池内路由、AEAD `$MOLTEN_VAULT` 盲态脱敏与粘性双槽热备，亦可位于 Orca 下层正交叠合 |

## 10. 顶层架构图谱：从四端自由拓扑底座走向五大系统级演进

> **范围声明（现已交付内核能力 vs. 实测基线 vs. 下一程演进）**：[564 场实测评测总览](BENCHMARK_OVERVIEW.zh-CN.md) 锁定评测单机 `v0.1` 基线（`commit 71be44fc`）的端到端保真度与回环开销；在此之上，当前单一 `< 15 MB` 静态二进制已完整交付 **“控制端 × 第四端会话中枢 × 分布式推理面 × 分布式零密钥执行面”四端自由拓扑与双向自由互联**（统一鉴权 `/v1/mcp` 单总线、单一 SQLite WAL `state.db`、`ExecutionFabricRegistry`、`PeerReasoningDriver` + `ReasoningFabricRegistry`、粘性 `fallback_slots`、AEAD `$MOLTEN_VAULT`、零前缀跨协议热接管），并始终严守“`molten` 绝不内置远程命令执行器、仅桥接标准 MCP”的职责红线。

```mermaid
flowchart LR
  subgraph SHIPPED["现已交付内核底座 (Shipped Kernel & 4-End Fabric)"]
    direction TB
    S1["1. 统一 /v1/mcp 单总线 + ExecutionFabricRegistry<br/>plane_endpoints 直连 + plane-worker 出站纯 MCP + 未挂载回退客户端"]
    S2["2. 多模态 ReasoningSlot 跨网互联与粘性容灾<br/>local / remote-peer / reasoning-worker + 首包前粘性 fallback_slots"]
    S3["3. 全进程单源双向 SyscallInterceptor 总线<br/>on_tool_call (ShortCircuit) + on_tool_result"]
    S4["4. BranchBook v=2 + state.db (SQLite WAL)<br/>30 KB -> ~200 B 续接 + 尾窗同步与多轮 /activate 跨协议热接管"]
    S5["5. 重启安全 AEAD MOLTEN_VAULT<br/>9 类凭据 + 线性正则写 spill/ & cb-* 前脱敏 + 父子代理共享还原"]
  end

  subgraph VISION["下一程高阶演进方向 (Next-Horizon Extensions)"]
    direction TB
    R1["A. 多审批人团队 RBAC 与硬件证明级 mTLS 节点轮换"]
    R2["B. 单回合内基于共享 cb-* 记忆块的多槽并发扇出与合流"]
    R3["C. 可插拔写盘前异构审查策略与连续相同报错死循环自动换脑"]
    R4["D. 会话分支回退与 git / jj 工作树快照原子绑定及同行改写预警"]
    R5["E. 按环境路径白名单受控还原与携占位符 curl 外联命令自动阻断"]
  end

  S1 --> R1
  S2 --> R2
  S3 --> R3
  S4 --> R4
  S5 --> R5
```

### 五大系统级图景：已交付能力与下一程扩展对照表

| 系统级架构愿景 | 现已交付的真实内核底座 | 下一程高阶演进方向 |
|---|---|---|
| **1. 四端自由拓扑与执行面双向纯 MCP 互联** | 支持同机共驻或独立部署为第四端会话中枢；默认全开的 `[features]`、统一鉴权 `/v1/mcp` 单总线（`molten mcp`）、归一化 `state.db` 平面表、`[[plane_endpoints]]` HTTP MCP 直连与按需目录刷新、`molten plane-worker` 出站桥接（未挂载平面自动回退控制客户端；**绝不内置远程命令执行器**） | 面向大规模集群的多审批人团队 RBAC 授权矩阵与硬件证明级 mTLS 节点身份自动轮换 |
| **2. 多专长模型在“各自出厂原生循环”内跨网协同与容灾** | 单机共驻与分布式 `[[reasoning_slots]]`（`local`、`remote-peer`、`molten reasoning-worker` 出站注册）、跨网 `local_mcp`（池内按平面路由）回调桥接、独立 `backend_cooldowns`、确定性路由（`auto`/`default`/日期剥离/同家族透传）、同会话 `backend-switch` 热迁移以及首包前粘性 `fallback_slots` 自动脱敏重放 | 从跨轮迁移与主备容灾升级为**单回合内并发协同**：规划模型、高吞吐并行改码模型与跨家族挑刺验证模型围绕同一 `ContextStore`（`cb-*`）在各自原生有状态循环内并发扇出与合流 |
| **3. 落盘与弹窗前的总线级跨模型自检与卡死自动换脑** | 覆盖本机与分布式执行面且无需修改闭源客户端代码的单源双向 `InterceptorChain`（`on_tool_call` 支持 `InterceptDecision::ShortCircuit` 当轮原路打回，`on_tool_result` 统一观测输出）与首包前粘性 `fallback_slots` 故障转移 | 当主模型发出高危 `Edit`/`Bash` 时，在磁盘未改脏、弹窗未打断前唤醒轻量异构审查模型做毫秒级核查，违规直接 `ShortCircuit` 当轮自修；连续多轮命中同一测试失败指纹时自动切换备用后端破局 |
| **4. `tmux` 式跨客户端零前缀热接管与 Git/jj 快照原子回滚** | 单一 SQLite WAL `state.db` 持久化的 `BranchBook v=2` 增量分支、`session_events` 与 `session_transcripts`、凭 `x-molten-session-id` / `/s/:id` / 多轮 `/activate` / `molten_session_sync` 尾窗追平跨 OpenAI <-> Anthropic 实时方言**零历史前缀热接管**、无损 `32 KiB cb-*` / `8 KiB spill-*` 分页、后台长任务台账与 `kept-reply.txt` 断流重放 | 对话分支分叉回退与 `git` / Jujutsu（`jj`）工作区快照哈希原子同步回滚，多分支并发修改同一文件行时在写盘前提前冲突预警 |
| **5. 零明文“盲态编码”与防公网外泄策略保险箱** | 全进程单源 `SessionVaultStore`（`ChaCha20-Poly1305` AEAD 落盘 `state.db` + `vault.key`、父子代理共享作用域），在写入 `spill-*`、`>32 KiB` `cb-*.txt` 或跨网/容灾投递前按 9 类内置凭据规则 + 自定义线性正则置换为定长 `$MOLTEN_VAULT_<16-hex>` 句柄，并在控制端挂起或 Fabric 分发前递归还原 JSON 参数 | 引入按目标执行面与文件路径白名单的细粒度受控还原策略，并对携带 `$MOLTEN_VAULT_*` 占位符执行 `curl` / Webhook 等向公网外泄的命令直接由总线 `ShortCircuit` 阻断 |
