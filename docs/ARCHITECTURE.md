# 架构设计：三平面认知与系统调用微内核

`molten` 是面向 AI Agent 的**三平面认知与系统调用微内核（Tri-Plane Cognitive & Syscall Microkernel）**。它将**控制平面（Control）**、**推理算力平面（Reasoning）**与**边缘执行平面（Edge Execution）**从传统单机单体架构中彻底解耦，围绕统一的因果共享内存与系统调用总线重新组织 AI 工程基础设施。

当前主流 AI Agent 仍停留在**“DOS 单任务单体时代”**：会话记忆、上下文压缩、工具执行与单一推理模型被 1:1 焊死在某一个前端窗口（如 Qoder、Claude Code、Codex 或 `dsh`）的私有进程内——切换客户端即断流、跑过百轮触发有损压缩即永久失忆、同仓库开多窗口即互相盲踩覆盖、本地真密钥随工具输出直通云端。同时，前沿模型能力已不再以单纯的“无状态裸模型 API”交付，而是以 **RL 端到端联合对齐的（模型 + 原生推理 Harness）有状态整体**（如 `agy acp`、`dsh --profile acp`、`claude` CLI）交付；强行通过无状态 API 把模型塞进异构客户端提示词循环，会引发显著的分布失配降智（Harness Mismatch）。

外部“客户端 + HTTP 网关 + 外挂 MCP + 工作树容器”的松散拼接在物理上无法突破这一死结：HTTP 网关触碰不到工具执行闭环，外挂 MCP 拦截不了客户端内置的 `Read`/`Edit`/`Bash` 与历史消息，工作树容器跨越不了各厂商私有的会话内存边界。`molten` 通过 **100% 官方公开的 ACP、stdio MCP 与 Hooks 标准扩展契约**，独占**规范化因果状态树（`BranchBook` + `ContextStore`）**与**同步工具系统调用总线（`tool_suspend` <-> `tool_resume`）**的唯一闭环交点，将上层控制外壳与底层原生推理运行时彻底解耦。协议逐字段映射见 [PROTOCOLS.md](PROTOCOLS.md)，上游驱动细节见 [DRIVERS.md](DRIVERS.md)，运维配置见 [OPERATIONS.md](OPERATIONS.md)。

## 1. 问题根源：双单体对撞与外部工具拼接的物理上限

当控制宿主（持有工作区工具集、Diff 视图与人类审批流）与原生推理运行时（持有 RL 对齐的长程推理循环与服务端有状态 KV 缓存）直接对接时，任何粗糙转发都会触发三类结构性冲突：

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
  CLI["molten-cli (bin: molten / mcp-stdio / hook-gate)"] --> SRV["molten-server (axum HTTP+SSE / TurnEngine / BackendSlot)"]
  CLI --> DRV["molten-drivers (ReasoningDriver: acp / dsh / claude-code / gemini-api)"]
  CLI --> MCP["molten-mcp (stdio JSON-RPC 2.0 / 50ms-25ms coalescing / 4 built-in tools)"]
  SRV --> DRV
  SRV --> MCP
  DRV --> CORE["molten-core (config / protocol / history / anchors / BranchBook / spill / tasks / hook_gate / trace)"]
  MCP --> CORE
  SRV --> CORE
```

| Crate | 核心模块 / 职责 | 边界约束 |
|---|---|---|
| `molten-core` | `config`、`protocol`、`history`、`anchors`、`session`（`BranchBook`）、`context_store`、`spill`、`tasks`、`hook_gate`、`store`、`trace`、`translate` | 纯协议、策略与持久化内核；零 HTTP 监听与上游子进程耦合 |
| `molten-mcp` | `local_mcp` 与只读 `local_mcp_ro` stdio JSON-RPC 2.0 服务（含 `ping`）、`50ms/25ms` 聚合窗、4 内建控制面工具、共享池与 1:1 会话令牌池、`POST /notify` 与 `POST /shutdown` 控制端 | 单次工具返回严格 `<= 8,192 B`；仅允许回环通信与令牌鉴权 |
| `molten-drivers` | `ReasoningDriver` 异步 trait、`acp`（含 `agy` / `generic` 与 `dsh --profile acp`）、`claude-code`、`gemini-api` 四类内置驱动、能力探测与 Unix `setsid` 进程组监管 | 工作区 `unsafe_code = "deny"`（仅 `proc_group` 受控封装信号调用）；绝不直接读写下游工作区 |
| `molten-server` | `axum` 多协议路由、鉴权、请求节流与队列超时、`TurnEngine` 挂起/重放/恢复状态机、多后端 `BackendSlot` 路由与跨后端迁移、`/internal/mcp` 与 `/internal/hook` 回环守卫、优雅排空检查点 | 不包含按客户端品牌名硬编码的分发逻辑 |
| `molten-cli` | `serve`、`status`、`set-key`、`doctor` 运维入口，以及自举子命令 `mcp-stdio` 与 `hook-gate` | 单一二进制自举，零外部脚本解释器依赖 |

## 5. 状态布局与持久化

状态目录默认为 `~/.config/molten`（可经 `MOLTEN_DIR` 或兼容别名 `BRIDGE_DIR` 覆盖），目录按 `0700` 创建，状态文件在 Unix 平台以临时文件原子重命名配合 `0600` 权限落盘：

| 路径 | 作用 | 回收与维护策略 |
|---|---|---|
| `config.toml` / `config.json` | 服务端网络、预算、主驱动与并存副后端配置 | 用户或 `molten set-key` 管理 |
| `sessions.json` | `BranchBook` 活跃分支索引（`v=2` 摘要链、`turnItems`、`backend`、`opening`、`clientSessionFp`、`kept` 等） | 空闲超 `archive_after_days`（默认 `30` 天）迁入归档；`SIGTERM` 排空时写入在途检查点 |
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

## 7. 已知设计边界

- **钩子进程异常容错**：若上游 CLI 对 `PreToolUse` 钩子进程崩溃采取 fail-open 策略，则封锁可靠性取决于钩子可执行文件自身稳定性；`molten` 将 `hook-gate` 直接编译进单一静态自举二进制，消除对外部脚本解释器或运行时的依赖。
- **显式会话键缺失**：当下游客户端未携带任何 `CLIENT_SESSION_HEADERS`、`prompt_cache_key` 或 `body.user`，且两个独立窗口的首条 `user` 消息字节完全一致时，协议层无法区分两者。
- **第三方同步慢工具**：除结构识别并自动后台化或钳制至 `120,000 ms` 的内置编排/命令工具外，未暴露后台执行参数的自定义同步慢工具仍受上游运行时单次工具等待上限约束。
- **单机个人开发定位**：设计目标为通过官方协议连接本机编码客户端与已登录的有状态推理运行时，不提供多租户公网隔离与跨节点分布式会话共享。

## 8. 生态架构范式深度对比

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
| **6. 适用场景与正交组合性** | 单一工具闭环开发 | 迁入统一桌面+手机 Agent 工作台、并行管理多 Worktree 与远程 SSH/Bot Worker | 用单一命令行启动器加内置 Web 仪表盘接管多款 CLI | **将 Agent 会话记忆与工具系统调用总线抽离为工作站常驻微内核**；既支撑任意成熟控制外壳与原生推理栈双向自由插拔，又可位于 Orca 下层正交叠合（在 Orca 的 Worktree 终端内运行接入 `molten` 的宿主，兼得并行工作树编排与内核级沙箱控制流反转） |

## 7. 微内核演进蓝图：控制 · 推理 · 边缘执行三端空间解耦与异构 Worker 织网

`v0.1` 在单机回环上跑通了“控制+执行宿主”与“推理运行时”的双平面反转；而当 `molten` 稳固占据“因果状态树（`BranchBook` + `ContextStore`）× 工具系统调用总线（`molten-mcp` `tool_suspend` / `tool_resume`）”这一闭环窄腰后，架构自然跃迁至更彻底的**三端空间解耦（Tri-Plane Spatial Disaggregation）**——**控制端（Control）、推理端（Reasoning）、执行端（Edge Execution）三者可以分布在不同物理机器与信任域上，且单一随身控制端即可统御并审批全域边缘 Agent**：

```mermaid
flowchart TB
  subgraph CTRL["第一端：控制平面 (Control Endpoints · 随身意图中心与全局人类审批)"]
    direction LR
    CT1["桌面图形化 IDE (Qoder Desktop 等)"]
    CT2["主力终端宿主 (Claude Code / Codex / dsh)"]
    CT3["移动 / IM 轻量控台与事件触发端 (随时 Attach / Detach)"]
  end

  subgraph KERNEL["molten 微内核中枢织网 (Tri-Plane Cognitive & Syscall Fabric)"]
    direction LR
    K_MMU["分层认知 MMU (L1-L3 cb-* 共享因果内存 + 状态-快照锁步)"]
    K_BUS["全域边缘命名空间总线 (linux_cuda.* / sandbox_N.* / k8s.*)"]
    K_INT["Syscall Interceptor (写前异构双脑自愈 + $VAULT 对称盲态脱敏)"]
  end

  subgraph COG["第二端：推理算力平面 (可信母机锁定凭据 + 异构原生 RL Worker 池)"]
    direction LR
    C1["架构规划 Worker (agy acp: Opus / Carbon)"]
    C2["高吞吐并发突击 Worker (dsh acp / codex)"]
    C3["跨家族验证 Worker (claude CLI) & 内网私有 GPU"]
  end

  subgraph EDGE["第三端：边缘执行平面 (<10MB 零凭据静态二进制边缘 Agent 集群)"]
    direction LR
    E1["远端 Linux CUDA 编译压测机"]
    E2["云端 Docker / Firecracker 弹性沙箱群"]
    E3["Windows 验证节点 / K8s 排障舱 / ARM64 边缘端"]
  end

  CT1 & CT2 & CT3 <-->|"三协议挂载 / Diff 汇总与集中审批"| KERNEL
  KERNEL <-->|"100% 官方 ACP / stream-json (凭据永不出推理母机)"| C1 & C2 & C3
  KERNEL <-->|"受控 mTLS 隧道反向挂载系统调用 (边缘节点零密钥落盘)"| E1 & E2 & E3
```

### 控制 · 推理 · 边缘执行三端异地解耦，一端统御全域边缘 Agent

传统单体 CLI 将“人在哪操作、大脑在哪推理、手脚在哪改盘”强行绑死在同一台机器上；即便部分远程工作树工具支持 SSH 连远端机器，也依然把“推理 CLI + 账号凭据 + `--yolo` 无沙箱改盘”一并塞进远端节点，既无法跨节点共享活跃因果记忆，又导致主账号凭据散落在高风险边缘环境中。
- **三端各司其职的空间自由**：
  1. **控制端（随身轻量）**：握在开发者手中的笔记本 IDE、SSH 终端或通勤途中的手机/IM 控台，只负责下达意图、查看汇总 Diff 与签发高危审批，无需本地持有重算力或目标环境。
  2. **推理端（可信算力母机）**：所有强绑定桌面登录态/钥匙串的一方运行时（`agy`、`dsh` 桌面账号、`claude`、`codex`）及内网私有 GPU 集中驻留于可信母机或推理堡垒机，账号凭据零外泄，热会话 KV 缓存持续保活。
  3. **边缘执行端（`< 10 MB` 零凭据边缘 Agent 矩阵）**：`molten` 单一零依赖 Rust 静态二进制可直接投放到任意 Linux GPU 服务器、云端临时容器、Windows 构建机、K8s 排障 Pod 乃至 ARM64/IoT 边缘设备上，无需安装 Node.js/Python、**不落盘任何 API Key 或 OAuth 令牌**，仅通过加密隧道向中枢注册命名空间化能力（如 `linux_cuda.*`、`win_msvc.*`、`k8s_ro.*`、`edge_nas.*`）。
- **一端统御全域边缘（One Console, All Edge Agents）**：开发者只需面对**一个控制端会话**，底层大脑即可在同一因果闭环内先读 `k8s_ro` 线上日志定位故障、再去 `linux_cuda` 修改内核并跑压测、同步在 `win_msvc` 验证跨平台编译，而所有边缘节点上的高危写盘或发布动作均统一汇回你手头的单一控制端集中预览与审批。

### 共享因果内存的异构原生 RL 推理 Worker 专长混编

现有的多智能体并发方案大多只是启动 N 个同质 CLI 副本，既共享同一家族模型的关联思维盲区（Correlated Blind Spots），又会瞬间撞穿单一订阅的 5 小时 / 周配额墙；而在单一客户端内靠无状态 API 调不同模型，异构模型又会因脱离各自出厂 RL 训练的原生 Harness 而显著降智。
- **各保原生循环的异构协同池**：在 `molten` 内核下，同一工程任务可拆解调度至**真正异构的原生推理 Worker 池**——由架构规划 Worker（如 `agy` Opus/Carbon）把控全局不变量，由多个高吞吐突击 Worker（如 `dsh` DeepSeek V4 Pro 或 `codex`）在各自出厂 RL 原生循环内并行推进不同边缘沙箱上的分片实现，由跨家族审查 Worker（如 `claude`）独立交叉核验，并将涉密模块定向分流至内网私有 GPU Worker。所有异构 Worker 无需靠有损纯文本摘要传话，直接通过内核共享同一套 `cb-*` 因果内存块与契约快照。

### 跨宿主 `tmux` 式会话热接管与同仓多窗口防脑裂协同

将会话生命周期的主权从单一前端进程下沉至 `molten-core::session` 与 `molten-server`：
- **多外壳无缝 `Attach / Detach`**：控制客户端退化为可随时插拔的视图与执行前端。开发者可在桌面端通过 Qoder Desktop（Chat Completions）完成前 40 轮图形化 Diff 推进，随后在终端通过 `dsh` / Claude Code（Anthropic Messages）或移动端轻量审批外壳挂载同一逻辑会话，直接复用底层热驻留推理进程、`cb-*` 虚拟内存页与运行中的 `TaskLedger`。
- **同仓并发写冲突前置治理**：当多个客户端窗口或异构并行 Worker 同时操作同一代码库时，所有文件写调用均汇聚至同一 `molten` 实例的系统调用总线。内核可在 `Edit` / `Write` 落盘前检测同行修改冲突并向推理端返回结构化协同提示，同时将兄弟会话最新确立的接口契约以轻量 `cb-*` 指针实时同步给关联 Worker。

### 下沉至系统调用总线的写前异构双脑内生自愈

在 `molten-mcp` 与 `TurnEngine` 之间引入可插拔的 **Syscall Interceptor** 拦截管线，在不改动任何闭源客户端代码的前提下把异构交叉验证下沉至系统调用层：
- **落盘前异构核验**：当主推理 Worker 经 `mcp-stdio` 发出高风险 `Edit` 或 `Bash` 调用时，下游客户端的当前 HTTP 请求仍处于挂起等待态、本地磁盘尚未被触碰、用户审批弹窗尚未触发。拦截器可直接将该拟议补丁连同关联 `cb-*` 上下文页调度至跨家族验证 Worker 执行毫秒级契约与并发缺陷核查；一旦检出隐患，直接以 `mcp-stdio` 工具错误帧原路打回主脑**在当轮热上下文内完成重写自愈**，仅让收敛后的干净调用穿过 `tool_suspend` 呈现给用户。
- **认知死循环自动破局**：拦截器监控系统调用因果流；当检测到单一推理栈连续多轮修改同一区域却重复触发相同编译/测试失败摘要时，直接在当前 `BranchBook` 节点将活跃工作集热迁移至另一异构原生推理栈破局。

### 抗压缩失忆的分层认知虚拟内存（Cognitive MMU）与零信任“盲态编码”

- **跨压缩、跨切脑无损寻址与磁盘锁步**：在现有 `ContextStore`（`cb-*`）与 `spill/` 小票机制上构建 L1（`<= 16-32 KiB` 高信噪比活跃窗）/ L2（结构化因果决策索引）/ L3（全量原始文件快照与长日志块）三级存储，跨越任意客户端有损压缩与异构 Worker 交接做毫秒级无损随机回读；同时将 `BranchBook` 分叉回退与工作区文件快照（Git tree / `jj` / CoW）原子绑定，实现认知与磁盘状态**同进同退**。
- **对称系统调用虚拟化与盲态编码（Symmetric Vault）**：在 `tool_resume` 入脑前将本地 `.env` 密钥、内网拓扑与敏感生产日志确定性置换为会话内不透明符号句柄（`$MOLTEN_VAULT_01`），使外部云端推理 Worker 全程零明文接触；在 `tool_suspend` 落盘前按目标路径与网络外发安全策略受控还原真实值，赋予现成闭源 IDE 与分布式执行节点硬件飞地级的机密隔离。

