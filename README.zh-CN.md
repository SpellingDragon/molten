# ![molten](assets/readme/icon-36.png) molten

[English](README.md) | **简体中文** | [官方网站](https://spellingdragon.github.io/molten/?lang=zh) | [三端解耦愿景](#超越工具拼接三平面微内核独占的五大前沿图景) | [标准契约与零信任架构](#官方标准扩展-abi-与零信任安全架构) | [60 秒接入](#60-秒安装与挂载) | [六臂 SWE-bench 实证](#swe-bench-verified-官方真题六臂正交消融实测累计-564-场) | [架构白皮书](docs/ARCHITECTURE.md) | [协议管线](docs/PROTOCOLS.md) | [上游驱动](docs/DRIVERS.md) | [运维配置](docs/OPERATIONS.md) | [客户端接入](docs/harnesses/README.md)

**基于 Rust 2024 的三平面认知与系统调用微内核（Tri-Plane Cognitive & Syscall Microkernel）**——围绕统一的**因果共享内存**与**系统调用总线**，将 **控制端（Control）· 推理端（Reasoning）· 边缘执行端（Edge Execution）** 彻底空间解耦，终结 AI Agent 的“单机 DOS 单体时代”。

> **手里握着一个控制端下达意图与集中审批，算力母机调度异构原生 RL 大脑池，`< 10 MB` 零凭据静态二进制边缘 Agent 撒向任意服务器、容器与设备——三端异地自由组合，一端统御全域边缘。**
>
> `< 10 MB` 单一自举静态二进制 · `unsafe_code = "deny"` · 100% 官方 **ACP + stdio MCP + Hooks** 标准契约 · `30 KB -> 200 B` 因果摘要增量续接

![molten 四阶段实时会话与系统调用遥测回放](assets/readme/live-demo.gif)

---

## 终结 AI Agent 的“DOS 单体时代”

![打破 AI 编码工具垂直单体烟囱](assets/readme/problem-pain-points.zh-CN.png)

当下的 AI 编码工具仍停留在 **1980 年代的“DOS 单任务程序”架构**：会话记忆、有损压缩、本地读写工具与某一家推理循环被 1:1 焊死在单个终端或 IDE 窗口的私有内存里。与此同时，顶尖 Agent 能力早已不再通过“无状态裸模型 API”交付——各实验室均在交付 **RL 端到端联合训练的（模型 + 原生推理 Harness）有状态整体**（`agy`、`claude`、`codex`、`dsh`）；用传统无状态 API 强行将异构模型塞进外部客户端提示词模板，会造成严重的原生分布失配（**Harness Mismatch**）。

| 单体时代的结构性死结 | 粗糙代理与工具拼接为何失效 | `molten` 微内核的系统级解法 |
|---|---|---|
| **外壳与大脑 1:1 焊死** | Diff 审查、自定义 Skills 与权限体系沉淀在 **Qoder**、**Claude Code**、**Codex** 或 **`dsh`** 中，而最强有状态推理栈锁在各厂商官方 CLI 内；换外壳丢工作流，调裸 API 则丢原生 RL 循环。 | **原生推理栈正交挂载**：100% 保留上层控制外壳交互与工具沙箱，底层让每个模型**运行在各自厂商出厂 RL 对齐的原生有状态运行时内**（`agy acp`、`dsh --profile acp`、`claude` CLI、Gemini `v1beta`）。 |
| **双主循环相撞与 `--yolo` 裸奔** | 直接调上游 Agent CLI 被迫开启 `--yolo` / `--dangerously-skip-permissions` 绕过 IDE 私自改盘；靠提示词注入伪造 XML 模拟工具则极易幻觉参数并中途崩流。 | **系统调用级控制流反转**：物理锁死上游全部内置宿主工具（`hook-gate` / 15 插件禁用补丁 / `--tools ""`），通过真 stdio MCP（`tool_suspend` <-> `tool_resume`）将 100% 副作用交回本地审批沙箱执行。 |
| **30 KB 重传税与压缩失忆症** | 客户端每轮 HTTP 请求均重传全量历史并夹带 `24-30 KiB` 易变 `<system-reminder>` 噪音，击碎热缓存并加速触发不可逆有损压缩，导致早期接口契约与报错栈永久丢失。 | **因果摘要链与 `cb-*` 虚拟内存分页**：将动态目录剥离为 4 个零延迟内核 MCP 工具，凭 `v=2` 前缀摘要链命中热会话仅发 `~200 B` 增量，超限历史与长日志无损外置为 `32 KiB` `cb-*` 页与 `8 KiB` `spill-*` 小票。 |
| **单厂商配额断电与状态撕裂** | 数小时的长周期重构或多角色团队任务极易撞上单一运行时的 5 小时 / 周配额冷却墙，在途上下文被困死在故障进程内。 | **多槽位隔离共驻与会话热迁移**：单进程单端口隔离托管多路异构有状态运行时，内置独立冷却账本、`~100ms` HTTP `424` 缺凭据快败，以及同一 `X-Session-Id` 下的 `backend-switch` 全量历史热迁移。 |

---

## 官方标准扩展 ABI 与零信任安全架构

`molten` 严格构建在厂商公开的扩展协议与最小权限隔离边界之上：

| 架构与安全基石 | 微内核工程落点 |
|---|---|
| **100% 官方公开扩展 ABI** | 完全基于公开的 **ACP over stdio**（`agy acp`、`dsh --profile acp`）、CLI **`stream-json`**（`claude -p`）、标准 **stdio MCP（`JSON-RPC 2.0`）** 与官方 **`PreToolUse` Hooks** 契约调度运行时。 |
| **凭据原生驻留与零密钥边缘** | 登录态始终保留在推理母机上的官方 CLI 内部；`molten` 默认仅绑定本地回环 `127.0.0.1` 并执行常量时间 `0600` 密钥鉴权，分布式边缘执行节点无需落盘任何 API Key 或账号令牌。 |
| **Fail-Closed 原生工具物理锁死** | 上游进程在空隔离目录 `<state-dir>/workspace` 内启动，并通过静态自举 `molten hook-gate`、自动禁用 15 个内置工具插件的 `dsh-molten.patch.yml` 或 `--tools "" --strict-mcp-config` 物理封锁原生宿主工具，100% 副作用经系统调用总线回受控沙箱执行。 |
| **内存安全与确定性契约验证** | 全 5-crate Rust 2024 工作区强制启用 `unsafe_code = "deny"`，由 `BranchBook` `v=2` 确定性因果摘要链、`C1-C10` 离线契约门禁、CI 推理端/客户端接入守护（`ci_guards`、`driver_contracts`、`harness_contracts`）与本地 `requests.jsonl` 逐轮审计台账保障状态一致性。 |

---

## 超越工具拼接：三平面微内核独占的五大前沿图景

![终结 AI Agent 的 DOS 单体时代：走向有状态认知与系统调用微内核](assets/readme/microkernel-vision.zh-CN.png)

为什么靠外部拼凑**“成熟客户端（如 `dsh` / Qoder）+ HTTP 路由网关（`magpie` / LiteLLM）+ 外挂 MCP 服务 + 工作树管理器（Orca）”**无法通向下一代 Agent 架构？

因为**外部工具之间的边界在物理上是断裂的**：HTTP 网关看得见报文却插手不了工具执行闭环；外挂 MCP 能增加新工具却接管不了客户端内置的 `Read`/`Edit`/`Bash` 与历史 `messages[]`；工作树容器管得住终端窗口却跨不过不同厂商私有的会话内存。

`molten` 永久驻留在**规范化因果状态树（`BranchBook` + `ContextStore`）**与**每一次工具系统调用（`tool_suspend` <-> `tool_resume`）**的唯一闭环交汇点上。从 `v0.1` 已跑通的单机分平面闭环出发，它将架构推向彻底的**“控制 · 推理 · 边缘执行”三端空间解耦（Tri-Plane Spatial Disaggregation）**，打开了五项任何松散工具拼接均无法企及的系统级图景：

- **控制 · 推理 · 边缘执行三端完全异地解耦，一端统御全域边缘 Agent** *(v0.1 已落地单机分平面闭环 -> 演进跨端 mTLS 三平面网格)*
  传统单体 CLI 把“人在哪控制、大脑在哪思考、手脚在哪改盘”强行焊死在同一台机器上；即便远程 SSH 工作树工具，也依然把完整 CLI、账号凭据与 `--yolo` 无沙箱写盘一并塞进远端机器。`molten` 让三者彻底分布在不同物理端点上：
  1. **控制端（随身轻量）**：握在手里的桌面 Qoder IDE、终端 `dsh` / Claude Code，或通勤途中的手机 / IM 控台，只管下发意图、审阅汇总 Diff 与签发权限。
  2. **推理端（可信算力母机）**：所有绑定桌面登录态或系统钥匙串的一方运行时（`agy`、`dsh` 桌面账号、`claude`、`codex`）与内网私有 GPU 安静驻留在可信母机/堡垒机，账号凭据零出境，热会话保持 `30 KB -> 200 B` 增量续接。
  3. **边缘执行端（`< 10 MB` 零凭据边缘 Agent 集群）**：`molten` 单一零依赖 Rust 静态二进制直接投放到远端 Linux CUDA 训练机、云端临时 Docker/Firecracker 沙箱集群、Windows 构建机、K8s 排障 Pod 乃至 ARM64/IoT 边缘设备，**边缘节点零 API Key、零账号令牌落盘**，经加密隧道注册命名空间系统调用（`linux_cuda.*`、`win_msvc.*`、`k8s_ro.*`、`sandbox_N.*`）——**让你坐在一个控制端前，即可在单一因果会话内跨全网边缘节点协同读日志、改代码、跑异构编译并集中审批一切高危动作**。
- **共享因果内存的“异构原生 RL 推理 Worker”专长混编** *(v0.1 已落地多槽位共驻 -> 演进并行分片异构 Worker 调度)*
  启动 N 个同质 CLI 副本只会放大同一家族模型的关联思维盲区（Correlated Blind Spots），并瞬间撞穿单一订阅的 5 小时 / 周配额墙；而在单一客户端内靠无状态 API 混调不同模型，又会让模型因脱离出厂 RL 原生循环而显著降智。`molten` 将**真正异构的原生推理 Worker 池**汇聚在同一套 `cb-*` 因果内存之上：由前沿规划 Worker（`agy` Opus / Carbon）把控跨模块契约，由多个高吞吐突击 Worker（`dsh` DeepSeek V4 Pro / `codex`）在各自原生 RL 循环内并行驱动多路边缘沙箱分片改码，由跨家族审查 Worker（`claude`）独立交叉挑刺，并将涉密模块定向分派至内网私有 GPU Worker。
- **把多脑对抗下沉到系统调用层（落盘前异构双脑内生自愈与死循环破局）** *(微内核演进路线)*
  无需修改 Qoder、Claude Code、Codex 等闭源客户端一行代码：当主推理 Worker 经 `mcp-stdio` 发出高危 `Edit` / `Bash` 时，**客户端当前 HTTP 请求尚未结束、本地或边缘磁盘尚未被改脏、用户审批窗尚未弹出**。内核直接在总线层挂起调用，调度共享同一份 `cb-*` 内存页的跨家族验证 Worker 做毫秒级并发与契约挑刺，发现漏洞直接从 `mcp-stdio` 原路打回主脑**在当轮热上下文内自愈重写**；遇到连续多轮重复同一编译/测试报错的认知死循环时，直接在当前分支节点将热工作集切给异构推理栈破局。
- **剥离会话与单一窗口的绑定（`tmux` 式跨宿主热接管与多窗口防冲突总线）** *(微内核演进路线)*
  将会话的权威生命体（`BranchBook`、`ContextStore`、热驻留 `BackendSlot` 与后台 `TaskLedger`）锚定在 `molten` 内核中，让上层客户端退化为可随时 `Attach / Detach` 的交互外壳。在工位 **Qoder Desktop** 审完前 40 轮图形化 Diff，出门切到手机控台或终端 **`dsh` / Claude Code**（跨 OpenAI <-> Anthropic 协议）即可毫秒续接同一热推理进程；多窗口或多边缘任务并发修改同一目标时，系统调用总线在落盘前直接拦截同行写冲突并实时广播接口契约。
- **终结压缩失忆症（`L1-L3` 认知虚拟内存 MMU）与零信任“盲态编码”（`$VAULT`）** *(v0.1 已落地初代分页 -> 演进完整三级存储、快照联动与对称保险箱)*
  在已落地的 `cb-*` / `spill-*` 外置寻址基础上构建分层 **Cognitive MMU**（极薄 L1 活跃窗 + L2 因果决策索引 + L3 全量无损原始快照，跨越任意客户端有损压缩与切脑边界做毫秒级随机回读），并与边缘工作区快照（`git` / `jj` / CoW）原子绑定实现认知-磁盘**同进同退**；同时在 `tool_resume` 入脑前将真密钥、内网拓扑与敏感数据置换为不透明句柄（`$MOLTEN_VAULT_01`），在 `tool_suspend` 落盘边缘前按策略原位还原并阻断公网外泄。

---

## 已落地内核架构与核心原语（`v0.1` Live）

![molten 分平面微内核架构](assets/readme/hero-architecture.png)

### 以真实回环 MCP 反转工具系统调用面

彻底摒弃以提示词拼接 XML 模拟工具或靠拒批权限强发 `session/cancel` 截流的脆弱做法，`molten` 通过官方 Hooks 与动态补丁封锁上游原生工具，挂载真实 stdio JSON-RPC 2.0 MCP 服务（`molten mcp-stdio`）。并发结构化 `tools/call` 在 `50ms` 窗口内聚合并挂起交还客户端沙箱执行（`tool_suspend`），执行完毕后原位唤醒（`tool_resume`），同时支持面向无 `_meta` 客户端的按会话 1:1 令牌绑定与 `ping` 心跳。完整状态机见 [docs/PROTOCOLS.md](docs/PROTOCOLS.md)。

![原生回环 MCP 系统调用反转](assets/readme/feature-loopback-mcp.png)

### 以因果摘要链与分页外置消除每轮重传税（`30 KB -> 200 B`）

无状态编码客户端每轮 HTTP 请求均会重发完整历史并夹带 `~24-30 KiB` 易变 `<system-reminder>` 包装块。`molten` 将动态目录剥离为 4 个零延迟按需读取的内建内核工具（`get_context_block`、`get_runtime_context`、`harness_control_plane`、`task_result`），凭 `v=2` 前缀摘要链匹配热会话仅发送百字节级增量，通过分页 `cb-*` 外置块将单次提示严格约束在 `32 KiB` 以内，并将超大工具输出转为带报错行号索引的 `8 KiB` 诊断溢写小票。完整双守卫规范见 [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)。

![有状态上下文瘦身与初代认知虚拟内存](assets/readme/feature-context-slim.png)

### 在单进程隔离槽位间热调度异构原生推理栈

单个 `< 10 MB` 的 `molten` 进程可在同一本地端口隔离共驻 `agy acp` 与 `dsh --profile acp`。同一 `X-Session-Id` 会话中途切换模型时自动完成全量规范化历史热迁移（`why = "backend-switch"`），各 `BackendSlot` 独立隔离冷却账本与会话令牌，自动剔除聚合网关反向自环路由（`magpie*` 与 `molten/*`），并在缺失上游凭据时以 `~100ms` 快速返回 HTTP `424`。驱动机制见 [docs/DRIVERS.md](docs/DRIVERS.md)。

![单进程多后端共驻与无损热切](assets/readme/feature-dual-backend.png)

### 内建生产级旁路隔离、长任务账本与双账本结算

- **结构锚定 `ephemeral` 旁路隔离**：标题生成、输入建议、自动评审、时间线报告与只读上下文压缩凭段首结构锚点自动分流至即用即销的 `ephemeral` 会话，零污染主因果分支。
- **超 `120s` 异步系统调用台账**：子代理（`Agent`、`workflow`）与长耗时编译测试自动晋升入持久化后台 `TaskLedger`，彻底避开上游 `180s` 同步 MCP 超时死线，并在后续轮次按预算搭车送达 `<task-notification>`。
- **断连无损重放与 `SIGTERM` 检查点排空**：客户端意外断连时已完成的上游答复自动留存供单次无损重放；收到 `SIGTERM` 排空前自动将最新在途检查点持久化入会话索引。
- **双账本 Token 精确冲抵**：每帧维持下游客户端单窗上下文水位正常显示，同时在终局帧与 `magpie` 等聚合层精确冲抵至上游真实消耗。

---

## 生态架构范式对比

| 对比维度 | 单体垂直编码 Agent（单一运行时 CLI / IDE） | 多工作树 Agent 工作台（[Orca](https://github.com/stablyai/orca)） | 一体化本地 Agent 网关（[Liftgate](https://github.com/acking-you/liftgate)） | **`molten`（有状态认知与系统调用微内核）** |
|---|---|---|---|---|
| **系统抽象层级** | 1-to-1 DOS 式垂直单体（UI、宿主工具与单一推理紧耦合） | **1-to-N 桌面/移动端工作台**：在 Structured Chat 或 PTY Git Worktree 内编排 30+ 自包含 CLI | **M-to-N 本地网关**（捆绑 CLI 启动器、路由图与内置 Web 仪表盘） | **无头单二进制 Rust 微内核**（`<10 MB`，同时执掌因果状态 DAG 与回环系统调用总线） |
| **协议与安全基石** | 单一厂商私有内置会话栈 | 本机官方 CLI 进程与登录态 | 本机官方 CLI 进程（`agy acp`、`codex app-server`、`pi --mode rpc`） | **100% 官方 ACP / CLI + 官方 stdio MCP / Hooks 扩展 ABI；边缘执行节点零密钥落盘** |
| **原生推理栈保真度** | 绑定单一推理栈 | 各标签页运行各自独立闭环（不跨宿主嫁接推理内核） | 支持多提供方接入 | **核心能力 — 让每个模型运行在出厂 RL 原生推理栈内，同时 100% 保留上层宿主 UI、Skills 与审批沙箱** |
| **系统调用与沙箱边界** | 单进程本地宿主工具直跑 | 上游 CLI 在工作树内直接跑原生读写/Shell（新建会话默认预填 `--yolo` / 跳过权限参数） | 归下游客户端，但 ACP 工具路由常退化为**提示词注入 XML 模拟** | **物理锁死上游原生工具（`hook-gate` / 15 插件补丁 / `--tools ""`）；100% 走真 stdio `local_mcp` `tool_suspend` / `tool_resume`** |
| **记忆治理与跨栈连续性** | 单一运行时；触发客户端有损压缩即失忆 | 显式 UI 动作（`Hand off to agent`、`/fork`、`/btw` 侧聊标签页） | 路由图故障转移与提示词/工具集蒸馏 | **协议透明 `backend-switch`、`v=2` 摘要增量（`30 KB -> 200 B`）、可寻址 `cb-*` / `spill-*` 认知内存页与 `ephemeral` 自动旁路** |

**生态正交叠合关系：**
- **[Orca](https://github.com/stablyai/orca)** 适合作为上层桌面/移动端可视化工作台，并行监管多 Git Worktree 分支与远端节点。
- **[Liftgate](https://github.com/acking-you/liftgate)** 适合需要一体化 CLI 启动器与内置 Web 路由监控面板的场景。
- **`molten`** 位于更底层的**无头认知与系统调用微内核层**——且可直接叠合在 [Orca](https://github.com/stablyai/orca) 下层运行（在 Orca 的并行 Worktree 终端内运行挂载 `molten` 的控制端，同时兼得 Orca 的多工作树视图编排与 `molten` 的零 `--yolo` 系统调用沙箱、`30 KB -> 200 B` 增量记忆及跨运行时热迁移）。

---

## 支持的控制外壳与原生推理运行时

| 上层控制外壳 / 聚合层 | 接入协议方言 | 已校准微内核能力 |
|---|---|---|
| **[Qoder Desktop](docs/harnesses/qoder.md)** | `POST /v1/chat/completions` | 多层嵌套提醒与历史技能外置、只读压缩分叉、`Agent` / 长 `Bash` 自动后台台账化 |
| **[DeepSeek Harness (`dsh`)](docs/harnesses/dsh.md)** | `POST /v1/chat/completions` | 原生 `x-deepseek-harness-session-id` 亲和、尾随提醒动态锚定、`workflow` 与 `read_image` 多模态分流 |
| **Claude Code 与 Anthropic SDK** | `POST /v1/messages` | `system`、`thinking`、`tool_use` / `tool_result` 与多模态图像无损投影（`x-api-key` 或 `Bearer`） |
| **Codex CLI 与 OpenAI Responses** | `POST /v1/responses` | `instructions`、`previous_response_id` 亲和、`reasoning.effort` 与函数调用归一化 |
| **`magpie` 聚合网关** | 三协议全兼容 + `/v1/quota` | 双账本精确结算、`~100ms` HTTP `424` 缺凭据快败、`exclude_providers` + `molten/*` 双向防自环 |

| 底层 `ReasoningDriver` | 官方原生推理运行时 | 原生工具物理封锁机制 |
|---|---|---|
| **`acp`**（别名 `agy`） | `agy acp`、`gemini --experimental-acp`、`codebuddy --acp` | 空隔离目录 `<state-dir>/workspace/.agents/hooks.json` 挂载 `PreToolUse` `molten hook-gate` |
| **`dsh`**（别名 `deepseek-harness`） | `dsh --profile acp`（独立主后端或 `[dsh] enabled = true` 同驻） | 自动生成 `dsh-molten.patch.yml` 禁用全部 15 个内置 `tool-*` 插件 + `hooks.json` + 1:1 会话令牌池 |
| **`claude-code`**（别名 `claude`） | `claude -p --output-format stream-json` | 进程启动参数强制 `--tools ""` + `--strict-mcp-config` |
| **`gemini-api`**（别名 `apikey`） | Google Generative Language `v1beta` REST / SSE | 无状态有界容灾通道，内建请求体与多模态媒体预算裁剪 |

---

## 60 秒安装与挂载

### 获取单文件二进制

**macOS / Linux（预编译归档 SHA-256 强制校验，无对应预编译包时自动回退 `cargo` 源码构建）：**

```sh
curl -fsSL https://raw.githubusercontent.com/SpellingDragon/molten/main/scripts/install.sh | sh
```

**Windows PowerShell：**

```powershell
irm https://raw.githubusercontent.com/SpellingDragon/molten/main/scripts/install.ps1 | iex
```

**通过 Cargo 或本地仓库构建（需 Rust `stable` 2024，MSRV `1.85`）：**

```sh
cargo install --git https://github.com/SpellingDragon/molten.git --locked molten
# 或在本地克隆目录执行：cargo build --release -p molten
```

### 初始化本地内核密钥与自检启动

```sh
mkdir -p ~/.config/molten
[ -f ~/.config/molten/config.toml ] || cp config.example.toml ~/.config/molten/config.toml

molten set-key --generate-gateway-key   # 以 0600 权限原子生成 molten_<hex> 密钥
molten doctor                           # 核验运行时二进制、0700/0600 权限与钩子封锁状态
molten serve                            # 默认仅绑定本地回环 127.0.0.1:8318
```

### 挂载上层控制外壳

**Claude Code（`POST /v1/messages`）：**

```sh
ANTHROPIC_BASE_URL="http://127.0.0.1:8318" \
ANTHROPIC_API_KEY="molten_CHANGE_ME" \
claude --model gemini-3.1-pro-high
```

**Codex CLI（`POST /v1/responses`）：**

```sh
OPENAI_BASE_URL="http://127.0.0.1:8318/v1" \
OPENAI_API_KEY="molten_CHANGE_ME" \
codex -m gemini-3.1-pro-high
```

**Qoder Desktop（`~/.qoder/settings.json` -> `POST /v1/chat/completions`）：**

```json
{
  "models": {
    "customModels": [
      {
        "name": "molten / Gemini 3.1 Pro (ACP)",
        "model": "gemini-3.1-pro-high",
        "protocol": "openai",
        "baseUrl": "http://127.0.0.1:8318/v1",
        "apiKey": "molten_CHANGE_ME"
      }
    ]
  }
}
```

**DeepSeek Harness（`~/.dsh/profiles/default/cordis.patch.yml`）：**

```yaml
providers:
  molten:
    api: openai-completions
    baseUrl: http://127.0.0.1:8318/v1
    apiKey: molten_CHANGE_ME
    models:
      - id: gemini-3.1-pro-high
```

### 单进程共驻异构原生推理栈（`acp` + `dsh --profile acp`）

在 `~/.config/molten/config.toml` 中开启 `[dsh]` 同驻槽位（例如监听 `8319` 端口）：

```toml
host = "127.0.0.1"
port = 8319
key = "molten_CHANGE_ME"
upstream = "acp"

[acp]
bin = "agy"
ephemeral_effort = "low"
mcp_only = true

[dsh]
enabled = true
bin = "dsh"
dsh_profile = "acp"
models = ["deepseek-flash", "deepseek-v4-pro"]
exclude_providers = ["magpie"]
mcp_only = true
```

---

## SWE-bench Verified 官方真题六臂正交消融实测（累计 564 场）

![SWE-bench Verified 官方真题六臂正交消融实测](assets/readme/swebench-6arm-ablation.zh-CN.png)

近期多项大规模跨 Harness 实证研究（*HarnessTax*, `arXiv:2612.05657`；*What Does a Harness Buy? Tokens, Mostly*, `arXiv:2610.04433`；*MiniMax Code*, `arXiv:2612.13801`）确立了一项关键共识：固定底层模型时，主流单体 Harness 间的解决率差距收敛在 `2 - 5 pp` 以内，但全功能开发环境的 Token 账单往往高出极简终端循环 `1.6x - 3.0x`——在无法改写闭源服务端推理引擎（如 *Portal*, `arXiv:2612.19499`）的现实商业 API 场景下，开发者看似只能在**人类注意力与团队杠杆生态**（IDE Diff 审批、项目规则、插件与技能）与**前缀缓存 Token 效率**之间二选一。为验证 `molten` 能否在未改动二进制上正交拆解这一两难，并彻底排除“借用上游 `dsh`”混淆变量，我们在严格锁定同一底层模型（**DeepSeek-Flash / DeepSeek-V4.1-Flash**，`reasoning_effort = high`，`max_tokens = 256000`，`1M` 上下文，全链路禁用联网工具）的前提下完成了累计 **564 场真机 Agent 实测**：

- **300 场官方 `SWE-bench/SWE-bench_Verified` 六臂正交实验（10 大仓库分层抽样 `N = 50` 题 x `6` 臂 + `296` 场二轮续接）**：同时涵盖 **2x 原生直连基线**（`Qoder native`、`Pure dsh`）、**2x 同源恒等控制组**（`Qoder -> molten -> Qoder`、`dsh -> molten -> dsh`，两端锁定同一 Harness，零运行时切换）与 **2x 跨端正交交叉组**（`Qoder + molten + dsh`、`dsh -> molten -> qodercli`），全部经官方未改动 `swebench 5.0.2` Docker 容器判分。
- **264 场多语言 3 轮稳定性实验（`22` 题 x `4` 臂 x `3` 轮 + `240` 场二轮续接）**：覆盖 **Aider Polyglot**（Rust/Go/Python）、**Terminal-Bench 2.1** 与 **Terminal-Bench Frontier v4** 官方 Docker 判分套件。

| 实验臂与实验角色（`N = 50` 官方 SWE-bench） | Pass@1 解决率 | 端到端耗时（中位 / 均值） | 单步推理中位 | 首步 `ctx0`（暴露工具数） | Turn-1 有效输入（单题中位） | Turn-2 未命中（缓存命中率） | MCP 调用 / `tool_resume` |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **`[同源] Qoder -> molten -> Qoder`** | **48/50 (96.0%)** | `70.9s` / `128.6s` | `1.48s` | **`15,601` (`3`)** | `4.80M` (`73.3K`) | `172.7K` (`91.7%`) | `1,201` / **`3.0 ms`** |
| **`[基线] Pure dsh`**（轻量单机基线） | **47/50 (94.0%)** | `45.0s` / `71.5s` | `1.30s` | `7,338` (`22`) | **`2.71M` (`32.7K`)** | **`9.8K` (`99.4%`)** | n/a（宿主原生绑定） |
| **`[同源] dsh -> molten -> dsh`** | **46/50 (92.0%)** | **`41.5s`** / `80.2s` | **`1.23s`** | `9,010` (`26`) | `3.29M` (`45.3K`) | **`10.0K` (`99.4%`)** | `1,195` / **`2.0 ms`** |
| **`[交叉] dsh -> molten -> qodercli`** | **46/50 (92.0%)** | `55.4s` / `80.1s` | `1.71s` | `11,983` (`3`) | `5.36M` (`72.4K`) | `177.7K` (`92.4%`) | `1,174` / **`1.0 ms`** |
| **`[交叉] Qoder + molten + dsh`**（日常推荐） | **45/50 (90.0%)** | `62.5s` / `110.8s` | `1.51s` | **`17,247` (`30`)** | **`4.13M` (`46.3K`)** | **`10.7K` (`99.4%`)** | `1,274` / **`3.0 ms`** |
| **`[基线] Qoder native`**（全功能开发基线） | **44/50 (88.0%)** | `43.8s` / `71.7s` | `1.34s` | `26,258` (`26`) | `4.76M` (`65.4K`) | `176.0K` (`92.9%`) | n/a（宿主原生绑定） |

### 核心科学结论与生产拓扑选型指南

> **评测职责边界**：基准报告严格限定于评估**已发布单机版 `molten` v0.1 内核的任务效果与系统效率**，不对远期跨机路线图做外推背书；两套独立原生 Harness（`Pure dsh` `94.0%`、`Qoder native` `88.0%`）在 `DeepSeek-Flash (high)` 上均展现出极高的基线成熟度。

- **排除“借用 `dsh`”混淆变量（同源 `Qoder -> molten -> Qoder` 达全场最高 `48/50 = 96.0%`）**：两端保留 Qoder 并通过 `--tools ""` 激活 Qoder CLI 内置的 `3` 工具按需 MCP 元接口（`mcp_list` / `mcp_get` / `mcp_call`），将首轮前置暴露的 `26` 项工具 Schema 收敛为 `3` 项（首步 `ctx0` 缩减 **`-40.6%`**），较 `Qoder native` 提升 `+8.0 pp`，且在 **20 道复杂 `x86_64` 环境题上实现 `20/20 (100%)` 全过**。全矩阵两两 `McNemar p >= 0.289`（跨协议解耦零能力退化）；在 264 场 3 轮套件中，严格 3/3 稳定性 `Pass^3` 由原生 `77.3%` 提升至 **`81.8%`**。
- **前缀缓存经济性的“3 对 3”因果归因（`Wilcoxon p = 0.0450`）**：Turn-2 续接未命中 Token 严格取决于**上游推理循环的上下文刷新策略**——3 组实时刷新工作区状态的 Qoder 上游为 `172.7K - 177.7K`（保持 `91.7% - 92.9%` 命中率），而 3 组只追加前缀的有状态 `dsh` 上游仅为 **`9.8K - 10.7K`（续接未命中减少 `-93.9%`，缓存命中率 `99.35% - 99.44%`）**。将全功能 Qoder 工作区与有状态 `dsh` 互补结合（`Qoder + molten + dsh`），单题中位有效输入（`uncached + 0.1 * cache_read`）下降 **`-29.2%`**（`65.4K -> 46.3K`，**37/50 题更省**），在 264 场多语言套件中有效输入更下降 **`-34.4%`**。
- **微内核带宽、延迟与零逃逸不变量（`4,844` 次真实 MCP 系统调用）**：跨越全部 `200` 场 `molten` 会话，Turn-1 入站 HTTP 载荷压降 **`-99.30% ~ -99.58%`**（`814.36 MB -> 4.19 MB`），Turn-2 `BranchBook v=2` 增量续接压降 **`-99.68% ~ -99.89%`**（`35.28 MB -> 81.2 KB`），回环 `tool_resume` 中位延迟仅 **`1.0 - 3.0 ms`**，动态载荷审计宿主越权逃逸为 **`0 / 200`**，联网工具暴露与调用为 **`0 / 300`**。
- **基于实证的生产拓扑选型（含诚实边界）**：
  1. **日常全功能 IDE 多轮开发（`Qoder / Claude Code / Codex -> molten -> dsh / agy`）**：100% 保留 IDE Diff 审批、规则库与插件生态，同时结合只追加有状态缓存循环节省 `-29.2%` 单题中位有效输入与 `-93.9%` 续接未命中（因平均 `25.5` 步深度自测，中位端到端耗时约为原生 `1.4x`）。
  2. **复杂存量巨石仓攻坚（`Client -> molten -> 同源 Client`，`--tools ""`）**：不更换厂商运行时，借助 `26 -> 3` 按需 MCP 元工具虚拟化缩减 `40.6%` 首步体积并获 `96.0%` 解决率（中位耗时约为 `1.6x`）。
  3. **零凭据容器/边缘沙箱、Orca 多工作树与多运行时热备（`dsh -> molten -> dsh` + 双槽共驻 `[acp]`）**：API Key/OAuth 永不进工作沙箱（`0` 逃逸、端到端中位 **`41.5s`** 快于裸跑），支持同会话 `backend-switch` 配额断电无损切流，仅付 **`+21.6%`** 透明微内核协议税。
  4. **单机裸跑边界（何时无需经过 `molten`）**：若仅在受信任单机跑一次性本地脚本，无需 IDE 审批流、零密钥沙箱隔离或跨厂商热备切换，直接运行 **`Pure dsh`** 即可获得最低原始 Token 开销（`2.71M`）。

> **双版本评测文档导航**：
> - **公众阅读版（直观图解与场景决策树）**：**[docs/BENCHMARK_OVERVIEW.zh-CN.md](docs/BENCHMARK_OVERVIEW.zh-CN.md)** ([English](docs/BENCHMARK_OVERVIEW.md))
> - **完整六臂技术报告（统计检验、10 大仓库与难度分层明细、分歧题复盘与复现指令）**：**[benches/results/SWEBENCH_6ARM_TECHNICAL_REPORT.zh-CN.md](benches/results/SWEBENCH_6ARM_TECHNICAL_REPORT.zh-CN.md)** ([English](benches/results/SWEBENCH_6ARM_TECHNICAL_REPORT.md)) · [聚合数据集 JSON](benches/results/swebench-6arm-summary.json) · [3 轮 264 场稳定性报告](benches/results/SIX_DIM_3RUN_REPORT.md) · [评测脚本目录](benches/README.md)

---

## 可复现系统调用与因果内存遥测

每一轮前缀摘要续接、旁路分流隔离、工具聚合挂起及同会话跨运行时热迁移，均可通过 `molten status` 与 `~/.config/molten/requests.jsonl` 在本机直接核验：

```json
{"turn":1,"sid":"sess_7f3","backend":"acp","model":"gemini-3.1-pro-high","how":"branch","inBytes":30318,"promptBytes":4306,"toolsCoalesced":2,"status":200}
{"turn":"aux","sid":"sess_7f3","backend":"acp","how":"ephemeral","why":"session-title","effort":"low","status":200}
{"turn":2,"sid":"sess_7f3","backend":"acp","model":"gemini-3.1-pro-high","how":"continue","inBytes":31940,"promptBytes":198,"savedPct":"99.4%","status":200}
{"turn":9,"sid":"sess_7f3","backend":"dsh","model":"deepseek-v4-pro","how":"branch","why":"backend-switch","fromBackend":"acp","status":200}
```

---

## 技术规范与离线契约门禁

- **[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)** — 微内核理论命题、分平面控制流反转、`BackendSlot` 隔离、5-crate 依赖拓扑、系统不变量、六维生态对照与四大前沿演进蓝图。
- **[docs/PROTOCOLS.md](docs/PROTOCOLS.md)** — 三协议规范化投影、`BranchBook` `v=2` 因果摘要链、`32 KiB / 8 KiB` 分页双守卫、MCP 状态机与 HTTP 状态码契约。
- **[docs/DRIVERS.md](docs/DRIVERS.md)** — `acp`、`dsh`、`claude-code`、`gemini-api` 驱动内部机制、跨后端热迁移与 `ReasoningDriver` 扩展契约。
- **[docs/OPERATIONS.md](docs/OPERATIONS.md)** — CLI 参数、全量 TOML/JSON 默认值、`/health` 诊断结构、审计日志字典与运维手册。
- **[docs/BENCHMARK_OVERVIEW.zh-CN.md](docs/BENCHMARK_OVERVIEW.zh-CN.md) · [benches/results/SWEBENCH_6ARM_TECHNICAL_REPORT.zh-CN.md](benches/results/SWEBENCH_6ARM_TECHNICAL_REPORT.zh-CN.md)** — 公众场景选型总览与 564 场完整基准消融技术报告（`300` 场六臂 `SWE-bench Verified` + `264` 场 3 轮多语言稳定性实测）。
- **[docs/harnesses/README.md](docs/harnesses/README.md)** — 上层控制客户端协议特征与结构锚点校准规范（[Qoder](docs/harnesses/qoder.md) · [dsh](docs/harnesses/dsh.md)）。
- **[AGENTS.md](AGENTS.md) · [CONTRIBUTING.md](CONTRIBUTING.md) · [SECURITY.md](SECURITY.md)** — 核心架构红线、`C1-C10` 离线契约测试集及 CI 接入守护（`cargo test --workspace && cargo test -p molten --test ci_guards --test driver_contracts --test harness_contracts --test contracts`）与本地零信任安全策略。

## 许可证

本项目采用 **MITNC-1.0**（MIT + NO CLAUDE License），`SPDX-License-Identifier: LicenseRef-MITNC-1.0`，详见 [LICENSE](LICENSE)。
