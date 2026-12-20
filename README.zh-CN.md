# ![molten](assets/readme/icon-36.png) molten

[English](README.md) | **简体中文** | [官方网站](https://spellingdragon.github.io/molten/?lang=zh) | [快速开始](#快速开始) | [信任与安全边界](#信任与安全合规边界) | [架构设计](docs/ARCHITECTURE.md) | [协议管线](docs/PROTOCOLS.md) | [上游驱动](docs/DRIVERS.md) | [运维配置](docs/OPERATIONS.md) | [客户端接入](docs/harnesses/README.md)

基于 Rust 2024 的分平面 Agent 互操作内核：如同 LSP 解耦了编辑器与语言分析器，将**工作区执行宿主（Coding Harness）**与**有状态推理运行时（Stateful Reasoning Runtime）**彻底正交解耦。

> **100% 保留你顺手的编码 IDE、自定义 Skills、项目记忆与本地审批沙箱——在底层自由接入、热切换并组合任意有状态推理运行时。**
>
> `< 10 MB` 单一自举 Rust 二进制 · 零 Node.js 运行时依赖 · 官方 **ACP + stdio MCP + Hooks** 标准契约 · `30 KB -> 200 B` 有状态前缀增量续接

![molten 四阶段实时会话与遥测回放](assets/readme/live-demo.gif)

---

## 为什么需要 `molten`？——直击 AI 编码四大日常痛点

![为什么需要 molten — 打破 AI 编码工具垂直烟囱](assets/readme/problem-pain-points.zh-CN.png)

| 开发者日常痛点 | 传统方案为何受阻 | `molten` 的分平面解法 |
|---|---|---|
| **1. 宿主与大脑 1:1 锁死** | 你在 **Qoder**、**Claude Code**、**Codex** 或 **`dsh`** 中沉淀了大量自定义 Skills、长期记忆、Diff 审查视图与权限规则；一旦想换其他有状态推理运行时，整套工作流就得推倒重来。 | **M-to-N 跨宿主无感“借脑”**：完整保留既有工作台 UI 与本地工具集，底层通过标准 HTTP 无缝对接 **`agy acp`**、**`dsh --profile acp`**、**`claude` CLI** 或 **Gemini `v1beta`**。 |
| **2. 双工具脑裂与脆弱伪造 XML** | 直接调用上游 Agent CLI 往往被迫开启 `--yolo` / `--dangerously-skip-permissions`，任由上游绕过 IDE 私自改盘；而粗糙桥接靠提示词拼接伪造 XML 模拟工具，极易幻觉参数并中途崩流。 | **100% 客户端沙箱工具反转**：通过官方 Hooks、动态补丁与启动参数物理锁死上游原生读写/Shell 工具，挂载真 stdio MCP（`molten mcp-stdio`）将全部 `tools/call` 原路交回本地 IDE 审批沙箱执行。 |
| **3. 每轮 30 KB 无状态重传税** | 编码客户端每轮 HTTP 请求都会重发全量对话历史并夹带 `24-30 KiB` 动态 `<system-reminder>` 噪音；同时后台起标题、输入补全与压缩请求会直接污染甚至冲毁上游有状态会话。 | **`30 KB -> 200 B` 状态化瘦身**：凭 `v=2` 前缀摘要链精准命中热会话并仅传百字节级增量；超大工具日志自动转为带报错定位的 `8 KiB` 诊断小票；旁路请求自动分流至即用即销的 `ephemeral` 会话。 |
| **4. 任务中途限流与切换死胡同** | 复杂问题调试到第 40 轮突遇配额冷却，或想从慢速深度规划模型切到高速编码模型批量改码，传统模式下切换模型即意味着上下文清零重来。 | **单端口多后端同驻与无损热切**：单进程同端口共驻 `agy acp` 与 `dsh --profile acp`，同一 `X-Session-Id` 下中途切换模型时自动完成全量规范化历史热迁移（`backend-switch`），零中断接力。 |

---

## 四大高频落地场景

![molten 四大高频落地场景](assets/readme/scenarios-showcase.zh-CN.png)

1. **场景 01 · 主力编码宿主无感“借脑”（`Qoder` / `Claude Code` / `Codex` <-> `agy acp` / `dsh`）**
   继续使用熟悉的 **Qoder Desktop**（保留完整 Diff 预览、`.qoder` Skills、记忆召回与交互式权限审批）或 **Claude Code / Codex**，同时将长上下文规划与多步推理委派给本机有状态 **`agy acp`** 或 **`dsh --profile acp`**。每一次 `Read`、`Edit`、`Bash` 与 `Agent` 调用均在上游安全挂起，回到你的本地工作区宿主内完成执行。
2. **场景 02 · 同会话“架构师 -> 突击手”热切接力与配额容灾**
   在同一连续会话（同一 `X-Session-Id`）的第 1-8 轮使用旗舰推理模型（`agy acp` Opus / Carbon / Orchestrator）完成跨模块架构拆解，第 9-40 轮直接在客户端下拉框切至高吞吐编码模型（`dsh --profile acp` DeepSeek V4 Pro / Flash 或 Helium）快速批量落地；遇到单一运行时配额冷却时亦可秒级无损切备。
3. **场景 03 · 本机多客户端与 `magpie` 统一控制面**
   以单个 `< 10 MB` 的 `launchd` / `systemd` `molten` 常驻进程同时暴露 **OpenAI Chat Completions**（`/v1/chat/completions`）、**OpenAI Responses**（`/v1/responses`）、**Anthropic Messages**（`/v1/messages`）与实时 **`/v1/quota`** 配额接口，一站式支撑工作站上的全部编码客户端与 `magpie` 网关，内置双账本 Token 精确冲抵与 `magpie*` / `molten/*` 双向防自环。
4. **场景 04 · 多 Worktree 并行编排安全底座（[Orca](https://github.com/stablyai/orca) + `molten`）**
   上层使用 [Orca](https://github.com/stablyai/orca) 桌面/移动端工作台并行监管 10+ 个 Git Worktree 分支，下层让各工作树内的编码客户端经由 `molten` 路由——既享受多分支并行推进体验，又通过客户端沙箱 MCP 反转彻底告别 `--yolo` 裸奔写盘与每轮 30 KB 重复提示词开销。

---

## 工作原理：分平面架构与三大核心机制

![molten 分平面架构](assets/readme/hero-architecture.png)

当前主流 AI 编码工具普遍将工作区工具链、审批交互与单一推理循环紧耦合为封闭垂直烟囱。`molten` 编译为单一自举静态二进制（零 Node.js 运行时依赖），通过**官方 ACP、stdio MCP 与 Hooks** 契约在任意下游编码宿主（**Qoder**、**`dsh`**、**Claude Code**、**Codex**、自定义 SDK 或 **`magpie`**）与任意有状态推理运行时（**`agy acp`**、**`dsh --profile acp`**、**`claude` CLI** 及 **Gemini `v1beta` API**）之间建立 **M-to-N 开放互操作平面**——让长上下文规划与会话状态留在上游运行时，同时将 100% 的文件修改、Shell 执行与权限审批反转回工作区宿主平面。

### 1. 原生回环 MCP 工具反转

不同于以提示词注入 XML 模拟工具或靠拒批权限强发 `session/cancel` 截流的桥接实现，`molten` 通过官方 Hooks/补丁封锁上游原生工具并挂载真实 stdio MCP 服务（`molten mcp-stdio`）。并发结构化 `tools/call` 在 `50ms` 窗口内聚合并挂起交还客户端执行（`tool_suspend`），执行完毕后原位唤醒（`tool_resume`），同时支持面向无 `_meta` 客户端的按会话 1:1 令牌绑定与 `ping` 心跳。详见 [协议管线 ->](docs/PROTOCOLS.md)。

![原生回环 MCP 工具反转](assets/readme/feature-loopback-mcp.png)

### 2. 有状态上下文瘦身（`30 KB -> 200 B`）

编码客户端在每轮无状态 HTTP 请求中均会重传完整历史并附带 `~24-30 KiB` 易变 `system-reminder` 包装块。`molten` 将动态目录剥离为 4 个零延迟按需读取的内建 MCP 工具，凭 `v=2` 前缀摘要链匹配热会话仅发送百字节级增量，通过分页 `cb-*` 外置块将单次提示严格约束在 `32 KiB` 以内，并将超大工具输出转为带报错行定位的 `8 KiB` 诊断溢写小票。详见 [架构与双守卫 ->](docs/ARCHITECTURE.md)。

![有状态上下文瘦身](assets/readme/feature-context-slim.png)

### 3. 单进程多后端同驻与会话热切

单个 `molten` 进程可在同一本地端口共驻托管 `agy acp` 与 `dsh --profile acp`。同一 `X-Session-Id` 会话中途切换模型时自动完成全量规范化历史热迁移（`backend-switch`），各后端独立隔离冷却池与会话令牌，自动剔除网关反向路由条目（`magpie*` 与 `molten/*`），并在缺失上游凭据时以 `~100ms` 快速返回 HTTP `424`。详见 [驱动与双后端指南 ->](docs/DRIVERS.md)。

![单进程多后端同驻与热切](assets/readme/feature-dual-backend.png)

### 其他运行时保障

- **旁路请求隔离**：标题生成、输入建议、自动评审与只读上下文压缩凭段首结构锚点自动分流至即用即销的 `ephemeral` 会话，零污染主对话分支。
- **长耗时任务护栏**：子代理与超 `120s` 命令自动转入持久化后台任务台账，避开上游 `180s` 同步 MCP 超时死线。
- **断连与排空韧性**：客户端断连时已完成的上游答复自动留存供单次无损重放；`SIGTERM` 排空前自动将最新在途检查点写入会话索引。
- **双账本 Token 结算**：每帧保持下游客户端单窗上下文水位正常显示，同时在终局帧与 `magpie` 等聚合网关精确冲抵至上游真实消耗。

---

## 生态架构范式对比

| 对比维度 | 单体垂直编码 Agent（传统单一运行时 CLI / IDE） | 多 Agent 工作台与工作树容器（[Orca](https://github.com/stablyai/orca)） | 多提供方本地 Agent 网关（[Liftgate](https://github.com/acking-you/liftgate)） | **`molten`（分平面 Agent 互操作内核）** |
|---|---|---|---|---|
| **架构范式** | 1-to-1 垂直烟囱（UI、宿主工具与单一推理循环紧耦合） | **1-to-N 桌面/移动端 Agent IDE**：在 Structured Chat 或 PTY Git Worktree 内编排 30+ 自包含 CLI（`Claude`、`Codex`、`agy`、`dsh --profile acp`、`Qoder CLI`） | **M-to-N 本地网关**（捆绑 CLI 启动器、路由图与内置 Web 仪表盘） | **M-to-N 无头单二进制 Rust 运行时平面**（`<10 MB`，执行平面与推理平面正交解耦） |
| **协议与凭据契约** | 单一厂商私有或内置会话栈 | 本机官方 CLI 进程与登录态（辅以状态栏配额轮询） | 本机官方 CLI 进程（`agy acp`、`codex app-server`、`pi --mode rpc`） | **官方 ACP / CLI + 官方 stdio MCP / Hooks 标准扩展契约** |
| **跨宿主“借脑”组合** | 不支持（绑定单一推理栈） | **非设计目标** — 各 CLI 在 Orca 内仍运行各自原生的完整 Agent 闭环，而非将一个运行时的推理引擎嫁接给另一宿主的工具/记忆栈 | 支持 | **核心能力 — 完整保留 Qoder、`dsh`、Claude Code、Codex 或自有 SDK 的工具、Skills、记忆与 UI，底层自由组合与切换推理运行时** |
| **执行平面与沙箱边界** | 单进程本地宿主工具直跑 | **上游 CLI 在工作树内直接运行原生读写/Shell 工具**（新建会话默认预填 `--dangerously-skip-permissions` / `--yolo`，依赖 Worktree 检出目录隔离） | 归下游客户端，但 ACP 工具路由常退化为**提示词注入 XML 模拟** | **物理锁死上游原生工具（`hook-gate` / `patch` / `--tools ""`）；100% 走真 stdio `local_mcp` `tool_suspend` / `tool_resume` 回客户端沙箱审批** |
| **跨运行时交接与旁路治理** | 仅单一运行时 | 显式 UI 操作（`Hand off to agent`、`/fork`、`/btw` 并行侧聊标签页） | 路由图故障转移与提示词/工具集蒸馏 | **HTTP 协议层透明跨后端热迁移（`backend-switch`）、`v=2` 前缀增量续接（`30 KB -> 200 B`）与结构锚定 `ephemeral` 自动旁路隔离** |

**定位边界与正交组合：**
- **[Orca](https://github.com/stablyai/orca)** 面向需要统一桌面/手机工作台来并行管理多 Git Worktree、远程主机与独立 CLI Worker 的场景。
- **[Liftgate](https://github.com/acking-you/liftgate)** 面向需要一体化 CLI 启动器、多实例路由图与内置 Web 面板的场景。
- **`molten`** 面向坚守既有编码宿主或网关管线、要求严格执行面反转与原生结构化 MCP 保真度的场景；且可位于 [Orca](https://github.com/stablyai/orca) 下层正交叠合（在 Orca 的 Worktree 终端内运行接入 `molten` 的编码客户端，同时获得 Orca 的工作树/移动端编排与 `molten` 的跨运行时借脑及增量上下文瘦身）。完整六维对照见 [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)。

---

## 支持的编码客户端与推理运行时

| 下游客户端 / 聚合网关 | 接入路由 | 已校准能力 |
|---|---|---|
| **[Qoder](docs/harnesses/qoder.md)** | `POST /v1/chat/completions` | 嵌套提醒与历史技能剥离、只读压缩分叉、`Agent` / 长 `Bash` 自动后台化 |
| **[DeepSeek Harness (`dsh`)](docs/harnesses/dsh.md)** | `POST /v1/chat/completions` | 原生 `x-deepseek-harness-session-id`、尾随提醒锚定、`workflow` 与 `read_image` 分流 |
| **Claude Code 与 Anthropic SDK** | `POST /v1/messages` | `system`、`thinking`、`tool_use` / `tool_result` 与多模态无损投影（`x-api-key` 或 `Bearer`） |
| **Codex 与 OpenAI Responses** | `POST /v1/responses` | `instructions`、`previous_response_id` 亲和、`reasoning.effort` 与函数调用归一化 |
| **`magpie` 聚合网关** | 三协议全兼容 + `/v1/quota` | 双账本精确结算、HTTP `424` 缺凭据快败、`exclude_providers` + `molten/*` 双向防自环 |

| 上游驱动（`upstream`） | 官方推理运行时 | 原生工具封锁机制 |
|---|---|---|
| **`acp`**（别名 `agy`） | `agy acp`、`gemini --experimental-acp`、`codebuddy --acp` | 隔离目录 `.agents/hooks.json` 挂载 `PreToolUse` `molten hook-gate` |
| **`dsh`**（别名 `deepseek-harness`） | `dsh --profile acp`（独立运行或 `[dsh] enabled = true` 同驻） | 自动生成 `dsh-molten.patch.yml` 禁用全部 15 个内置 `tool-*` 插件 + `hooks.json` |
| **`claude-code`**（别名 `claude`） | `claude -p --output-format stream-json` | 启动参数强制 `--tools ""` + `--strict-mcp-config` |
| **`gemini-api`**（别名 `apikey`） | Google Generative Language `v1beta` REST / SSE | 无状态直连回退通道，内置请求体与媒体预算裁剪 |

---

## 信任与安全合规边界

| 安全与合规承诺 | `molten` 的工程落点 |
|---|---|
| **零私有协议逆向** | 100% 基于官方公开的 **ACP stdio、stream-json、stdio MCP 与 Hooks** 标准接口驱动本机已安装的官方 CLI（`agy acp`、`dsh --profile acp`、`claude -p`、`gemini --experimental-acp`、`codebuddy --acp`），绝不伪造私有客户端指纹或逆向未公开鉴权端点。 |
| **凭据始终留在官方 CLI 内部** | 上游登录态与 OAuth 令牌完全由官方 CLI 自行管理；`molten` 绝不抓取或外传令牌，默认仅绑定本地回环 `127.0.0.1` 并强制常量时间 `0600` 网关密钥鉴权。 |
| **空隔离目录 + 原生工具物理锁死** | 上游进程在空隔离目录 `<state-dir>/workspace` 内启动，并通过 `PreToolUse` `molten hook-gate`、自动禁用 15 个内置工具插件的 `dsh-molten.patch.yml` 或 `--tools "" --strict-mcp-config` 物理封锁原生工具；彻底告别 `--yolo` 越权改盘，100% 副作用经回环 MCP 回到你的本地 IDE 沙箱审批执行。 |
| **内存安全与全链路本地可审计** | 全 5-crate Rust 2024 工作区强制启用 `unsafe_code = "deny"` 并通过 `C1-C10` 离线契约门禁；每一轮摘要命中、旁路分流与字节削减均实时记入本地 `~/.config/molten/requests.jsonl` 及可选 `traces/`。 |

---

## 快速开始

### 1. 安装 `molten`

**macOS / Linux（预编译二进制 SHA-256 校验安装，无对应预编译包时自动回退 `cargo` 构建）：**

```sh
curl -fsSL https://raw.githubusercontent.com/SpellingDragon/molten/main/scripts/install.sh | sh
```

**Windows PowerShell：**

```powershell
irm https://raw.githubusercontent.com/SpellingDragon/molten/main/scripts/install.ps1 | iex
```

**通过 Cargo 或本地源码构建（需 Rust `stable`，MSRV `1.85`）：**

```sh
cargo install --git https://github.com/SpellingDragon/molten.git --locked molten
# 或在本地克隆目录执行：cargo build --release -p molten
```

### 2. 初始化网关密钥、自检并启动守护进程

```sh
mkdir -p ~/.config/molten
[ -f ~/.config/molten/config.toml ] || cp config.example.toml ~/.config/molten/config.toml

molten set-key --generate-gateway-key   # 以 0600 权限原子生成 molten_<hex> 密钥
molten doctor                           # 校验主副后端二进制、配置与钩子写盘权限
molten serve                            # 默认监听本地回环 127.0.0.1:8318
```

### 3. 30 秒接入主力编码客户端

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

### 4. 单进程双后端同驻（`acp` + `dsh --profile acp`）与 `magpie` 接入

在 `~/.config/molten/config.toml` 中开启 `[dsh]`（例如绑定 `8319` 与既有 `8318` 服务并存）：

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

注册至 `magpie`：

```sh
magpie provider add molten \
  url=http://127.0.0.1:8319/v1 \
  responses=http://127.0.0.1:8319/v1 \
  anthropic=http://127.0.0.1:8319 \
  key=molten_CHANGE_ME \
  'header.X-Session-Id=${sessionId}' \
  balance=http://127.0.0.1:8319/v1/quota \
  'balance.path=(1 - geminiWeekly.used) %'
```

---

## 可复现实时会话遥测证据

每一轮前缀摘要命中、旁路分流隔离、工具聚合挂起与跨后端热迁移，均可通过 `molten status` 与 `~/.config/molten/requests.jsonl` 在本机直接核验：

```json
{"turn":1,"sid":"sess_7f3","backend":"acp","model":"gemini-3.1-pro-high","how":"branch","inBytes":30318,"promptBytes":4306,"toolsCoalesced":2,"status":200}
{"turn":"aux","sid":"sess_7f3","backend":"acp","how":"ephemeral","why":"session-title","effort":"low","status":200}
{"turn":2,"sid":"sess_7f3","backend":"acp","model":"gemini-3.1-pro-high","how":"continue","inBytes":31940,"promptBytes":198,"savedPct":"99.4%","status":200}
{"turn":9,"sid":"sess_7f3","backend":"dsh","model":"deepseek-v4-pro","how":"branch","why":"backend-switch","fromBackend":"acp","status":200}
```

---

## 文档索引与校验

- **[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)** — 分平面模型、`BackendSlot` 隔离、5-crate 拓扑、状态布局、核心不变量与竞品六维架构对比。
- **[docs/PROTOCOLS.md](docs/PROTOCOLS.md)** — 三协议投影、`BranchBook` `v=2` 摘要链、`32 KiB / 8 KiB` 双守卫、MCP 状态机与 HTTP 状态码契约。
- **[docs/DRIVERS.md](docs/DRIVERS.md)** — `acp`、`dsh`、`claude-code`、`gemini-api` 驱动内部机制、跨后端热迁移与驱动扩展契约。
- **[docs/OPERATIONS.md](docs/OPERATIONS.md)** — CLI 参数、全量 TOML/JSON 默认值、`/health` 结构、日志字典与故障排查。
- **[docs/harnesses/README.md](docs/harnesses/README.md)** — 下游编码客户端协议特征与结构锚点校准（[Qoder](docs/harnesses/qoder.md) · [dsh](docs/harnesses/dsh.md)）。
- **[AGENTS.md](AGENTS.md) · [CONTRIBUTING.md](CONTRIBUTING.md) · [SECURITY.md](SECURITY.md)** — 6 步客户端校准 PR 流程、`C1-C10` 离线契约测试集（`cargo test --workspace && cargo test --test contracts`）与安全策略。

## 许可证

本项目采用 **MITNC-1.0**（MIT + NO CLAUDE License），`SPDX-License-Identifier: LicenseRef-MITNC-1.0`，详见 [LICENSE](LICENSE)。
