# ![molten](assets/readme/icon-36.png) molten

[English](README.md) | **简体中文** | [官方网站](https://spellingdragon.github.io/molten/?lang=zh) | [用户指南与食谱](docs/USER_GUIDE.zh-CN.md) | [60 秒快速上手](#60-秒快速上手) | [支持的客户端与后端](#支持的客户端与后端) | [核心机制](#核心机制与默认开启能力) | [564 场实测](#564-场真机实测表现) | [同类项目对比](#与同类开源项目的定位对比) | [文档导航](#文档导航)

**面向 AI Agent 的轻量运行时内核（`< 15 MB` 单一 Rust 二进制）——把焊死在单一窗口里的“控制界面 · 原生推理 · 工具执行”彻底拆开，围绕统一的会话记忆与工具调用总线自由组合。**

> **单机即装即用（60 秒接入）**：把 Claude Code、Codex、Qoder、`dsh` 等任意客户端接入本机官方有状态推理运行时（`agy`、`dsh`、`claude`），让每个模型跑在它出厂原生的推理循环里，同时把文件读写、环境路由与权限审批 **100% 留在你自己的客户端**。
>
> **四端自由拓扑 · 双向自由互联（同一 `< 15 MB` 二进制）**：既可与任一端同机共驻，也可作为独立的 **第四端会话中枢（Session Hub）** 部署——自由互联任意控制端（凭 `x-molten-session-id` 零历史前缀跨协议热接管）、执行端双向标准 MCP 节点（远端零密钥主机以 `molten mcp-serve` 发布标准 HTTP(S) MCP 供 `plane_endpoints` 直连，或 NAT 主机以 `molten plane-worker` 出站注册，**绝不内置远程命令执行器**）以及推理端分布式槽位（`local` / `remote-peer` / `molten reasoning-worker` 出站注册，支持首包前 `fallback_slots` 自动容灾重放），所有跨机非本地流量统一采用 **GitHub 风格 SSH 公钥认证**（封装系统 `ssh-keygen -Y`，走普通 HTTP/HTTPS 换取短期 `Bearer` 令牌，无需 SSH 隧道）。

![molten 实时会话与工具调用总线演示](assets/readme/live-demo.gif)

---

## 为什么做 `molten`：从“单机单体”走向“三端解耦”

![打破 AI 编码工具垂直单体烟囱](assets/readme/problem-pain-points.zh-CN.png)

今天的 AI 编码工具大多还停留在 **“单机单体程序”阶段**：交互界面（Diff 审查、Skills、权限弹窗）、会话记忆、本地读写工具与某一家厂商的模型循环被 **1:1 焊死在同一个窗口进程里**。

与此同时，前沿 Agent 能力早已不再只是“一个无状态 HTTP Token 接口”——各实验室交付的是 **模型与自家推理循环（Harness）联合强化学习训练的有状态整体**（`agy`、`dsh`、`claude`、`codex`）：

- **如果为了保留熟悉的 IDE 而去调无状态裸 API**：模型脱离了出厂原生的有状态推理循环，长程规划与工具使用能力明显打折，且没法直接复用桌面登录态订阅；
- **如果直接拉起另一家的官方 CLI**：不仅丢掉了你沉淀在现有客户端里的工作流，还往往被迫开启 `--yolo` / `--dangerously-skip-permissions`，放任后端进程绕过你的审批弹窗直接改盘；
- **如果靠外部拼凑“客户端 + HTTP 路由网关（LiteLLM / CCR）+ 外挂 MCP + 多分支工作台（Orca）”**：外部工具之间的边界在物理上是断裂的——HTTP 网关只看得见请求包却插手不了工具执行闭环；外挂 MCP 只能多加几个新工具却接管不了客户端内置的 `Read`/`Edit`/`Bash` 与历史消息；多分支管理器管得住终端标签页却打不通不同厂商各自封闭的会话记忆。

`molten` **不是又一个无状态 HTTP API 转发器**。它用不到 `15 MB` 的纯内存安全 Rust 二进制（`unsafe_code = "deny"`），永久驻留在**“会话状态记忆”与“每一次工具调用”的唯一闭环交汇点**上：

1. **同一 `< 15 MB` 二进制现已完整交付——单机共驻或四端自由拓扑**：
   - **保留客户端工具主权，挂载原生有状态推理栈**：锁死后端 CLI 自带的读写与 Shell 工具（实测 `0 / 200` 越权逃逸），通过真实标准 MCP（本机中位 `2–3 ms`）调度每一次工具调用。
   - **多轮历史自动去重（`30 KB -> ~200 B`）与零前缀跨协议热接管**：自动剥离每轮重发的几十 KB 历史与动态提醒，保住 `99%+` 前缀缓存命中率，超长上下文（`> 32 KiB`）与大输出（`> 8 KiB`）无损分页；任意异构客户端（OpenAI <-> Anthropic）仅需携带响应头返回的 `x-molten-session-id` 与新消息即可零历史前缀无缝接管热会话。
   - **四端双向互联、首包前自动容灾与可逆密钥脱敏**：支持 `reasoning_slots` 混合编排 `local`、`remote-peer` 与内网出站 `molten reasoning-worker` 节点，并在首包发出前按 `fallback_slots` 自动容灾重放；支持 `plane_endpoints` 直连或内网零密钥主机以 `molten plane-worker` 出站桥接标准 MCP 工具面（未挂载平面平滑回退给控制客户端），配合写盘前 `$MOLTEN_VAULT` 可逆脱敏。
2. **沿着同一内核接缝演进的五大系统级图景（已交付底座与下一程扩展）**：

![molten 从单机分平面闭环走向四端自由拓扑全景图](assets/readme/microkernel-vision.zh-CN.png)

| 系统级愿景 | `molten` 现已交付的真实内核能力 | 下一程高阶演进方向 |
| :--- | :--- | :--- |
| **1. 四端自由拓扑与执行面双向纯 MCP 互联** | 支持同机共驻或独立部署为**第四端会话中枢**；`ExecutionPlaneSpec` + `local_mcp` + `plane_endpoints` 直连 HTTP MCP + 内网零密钥主机 `molten plane-worker` 出站桥接（未挂载平面自动回退控制端；**远端零大模型 API Key，绝不内置远程命令执行器**） | 面向大规模集群的多审批人团队 RBAC 策略与硬件证明级 mTLS 节点身份轮换 |
| **2. 多专长模型在“各自原生循环”内跨网协同与容灾** | 单机共驻与跨机 `reasoning_slots`（`local` / `remote-peer` / `molten reasoning-worker` 出站注册）、独立限流冷却账本、同会话 `backend-switch` 热迁移以及首包前 `fallback_slots` 自动容灾重放 | 单回合内基于共享 `cb-*` 记忆块的多槽并发扇出与合流（规划模型、高吞吐改码模型与异构挑刺模型在同一轮内并行分工） |
| **3. 落盘与弹窗前的总线级跨模型自检与卡死自动换脑** | 覆盖本机与分布式执行面的双向 `SyscallInterceptor` 拦截链（支持当轮直接原路打回 `ShortCircuit`）与首包前 `fallback_slots` 故障转移 | 可插拔的高危 `Edit`/`Bash` 写盘前异构快审策略，以及连续重复命中同一测试失败指纹时的自动换脑破局器 |
| **4. `tmux` 式跨客户端零前缀热接管与一轮尾部追平** | 统一 SQLite WAL 内核（`state.db` 按会话增量 `UPSERT` `session_branches` 与无限单调 `session_events`）、凭 `x-molten-session-id` 或多轮窗口 `/activate` 跨 OpenAI <-> Anthropic 方言**零历史前缀热接管**、`molten_session_sync` 首拉尾部窗口一轮追平与持久化后台任务台账 | 对话分支回退与 `git` / Jujutsu（`jj`）工作树代码快照原子同步回滚，以及多分支并发修改同一文件行时的写盘前冲突预警 |
| **5. 零明文“盲态编码”与重启安全的 AEAD 密钥保险箱** | 单源 `SessionVaultStore`（`state.db` + `0600` `vault.key` 的 `ChaCha20-Poly1305` AEAD 持久化）与 `InterceptorChain`，父子代理共享 Vault 作用域；`spill/`、外置 `>32 KiB` `cb-*.txt` 与 failover 重放消息写盘/转发前全脱敏，跨会话 `spill-*` 读取严格校验归属权 | 按目标环境与路径白名单的细粒度受控还原策略，直接 `ShortCircuit` 拦截携带 `$MOLTEN_VAULT_*` 占位符调用 `curl` / Webhook 等向公网外泄的命令 |

---

## 60 秒快速上手

### 1. 安装并一键接入（零配置、零 `401`）

```sh
# macOS / Linux（SHA-256 校验预编译二进制，无预编译包时自动回退 cargo 编译）
curl -fsSL https://raw.githubusercontent.com/SpellingDragon/molten/main/scripts/install.sh | sh

# Windows PowerShell
# irm https://raw.githubusercontent.com/SpellingDragon/molten/main/scripts/install.ps1 | iex

# 或使用 Cargo 从源码构建（需 Rust 1.85+）
# cargo install --git https://github.com/SpellingDragon/molten.git --locked molten

# 新机自动自举持久化 `molten_<hex>` 密钥（0600）并一次性接入统一 `molten mcp` 总线：
molten connect qoder     # 或：molten connect claude | molten connect dsh
# 若仅想挂载统一 `/v1/mcp` 总线并保留客户端原有模型供应商，可追加 `--mcp-only`。

molten doctor && molten serve   # 仅启动网关守护进程（molten up 会改写客户端配置并拉起本地 plane-worker）
```

### 2. 客户端接入落点与手动配置

`molten connect <client>` 会自动在 `~/.config/molten/config.toml` 生成并持久化一致密钥（四项核心 `[features]` 默认全开），全场景（含 `--plane <id>` 与 `--session <id>`）统一写入单总线 `molten mcp`，并落盘到各客户端真实读取路径：

- **Claude Code**：MCP 写入 `~/.claude.json` 顶层 `mcpServers`，Anthropic 环境变量写入 `~/.claude/settings.json` 的 `env`。
- **Qoder Desktop**：写入 `~/.qoder/settings.json` 与 `~/.qoder/mcp.json`（可选同步工作区 `.mcp.json`）。
- **DeepSeek Harness (`dsh`)**：写入 `~/.dsh/settings.json`（`providers["molten"]`，`--mcp-only` 时不写 provider）、`~/.dsh/molten.patch.yml` 与 `~/.dsh/mcp.json`。

如需手工或无头 SDK 接入（将 `molten_CHANGE_ME` 替换为 `~/.config/molten/config.toml` 中的本地密钥）：

**Claude Code**（Anthropic Messages 协议）：

```sh
export ANTHROPIC_BASE_URL="http://127.0.0.1:8318"
export ANTHROPIC_API_KEY="molten_CHANGE_ME"
claude --model auto   # 支持 auto / default、-YYYYMMDD 日期后缀与精确同族模型名
```

**OpenAI Codex CLI**（OpenAI Responses 协议）：

```sh
export OPENAI_BASE_URL="http://127.0.0.1:8318/v1"
export OPENAI_API_KEY="molten_CHANGE_ME"
codex -m gemini-3.1-pro-high
```

**Qoder Desktop**（`~/.qoder/settings.json`，OpenAI Chat Completions 协议；下方 `providers` 片段与 `molten connect qoder` 产物一致，`connect` 同时合并写入 `mcpServers`）：

```json
{
  "providers": {
    "qoder-custom-molten": {
      "id": "qoder-custom-molten",
      "displayName": "Molten",
      "protocol": "openai",
      "type": "openai-compatible",
      "authType": "bearer",
      "model": "gemini-3.1-pro-high",
      "baseUrl": "http://127.0.0.1:8318/v1",
      "apiKey": "molten_CHANGE_ME",
      "models": [
        {
          "id": "gemini-3.1-pro-high",
          "model": "gemini-3.1-pro-high",
          "name": "gemini-3.1-pro-high",
          "displayName": "gemini-3.1-pro-high",
          "contextWindow": 128000,
          "maxInputTokens": 128000,
          "maxOutputTokens": 16384
        }
      ]
    }
  }
}
```

**DeepSeek Harness (`dsh`)**（`~/.dsh/settings.json` 中的 `providers.molten` JSON 片段，与 `molten connect dsh` 产物一致；`~/.dsh/molten.patch.yml` 是 Cordis 补丁而非顶层 `providers:` 字典）：

```json
{
  "providers": {
    "molten": {
      "id": "molten",
      "displayName": "Molten",
      "protocol": "openai",
      "type": "openai-compatible",
      "authType": "bearer",
      "model": "gemini-3.1-pro-high",
      "baseUrl": "http://127.0.0.1:8318/v1",
      "apiKey": "molten_CHANGE_ME",
      "models": [
        {
          "id": "gemini-3.1-pro-high",
          "model": "gemini-3.1-pro-high",
          "name": "gemini-3.1-pro-high",
          "displayName": "gemini-3.1-pro-high",
          "contextWindow": 128000,
          "maxInputTokens": 128000,
          "maxOutputTokens": 16384
        }
      ]
    }
  }
}
```

### 3. 常见进阶场景一屏速览（复制即用食谱）

需要跨机无密钥开发、四端隔离或跨客户端接力会话？直接跳转 **[docs/USER_GUIDE.zh-CN.md](docs/USER_GUIDE.zh-CN.md)** 复制对应食谱：

| 常见场景 | 一句话实现方式 | 直达食谱 |
| :--- | :--- | :--- |
| **远端 Linux / GPU / 容器（零 API Key、空闲 0 驻留进程）** | 在远端执行 `molten plane-worker --hub https://<hub> --plane gpu_box --harness claude`（SSH 公钥鉴权，空闲自动回收到 0 进程），本地客户端 Base URL 指向 `https://<hub>/p/gpu_box` | **[食谱 2](docs/USER_GUIDE.zh-CN.md#食谱-2远端开发机与容器零-api-key零空闲驻留进程--harness)** |
| **四端分离执行（`控制端 A -> 中枢 -> 推理端 B -> 冷执行端 C`）** | 控制端通过统一单总线 `molten connect qoder --plane target_repo` 挂载 `molten mcp` 并走 `/p/target_repo/v1`：工作区读写命令在冷节点 `C` 执行，`AskUserQuestion` / `ExitPlanMode` 等交互工具自动回退给 `A` | **[食谱 3](docs/USER_GUIDE.zh-CN.md#食谱-3四端分离执行pplanev1--统一-molten-mcp)** |
| **`tmux` 式跨客户端、跨协议实时会话接力** | 任意第二客户端将 Base URL 指向 `http://127.0.0.1:8318/s/latest/v1`，或经 `molten_session_sync` 首拉尾部窗口一轮追平、多轮窗口 `/activate` 夺回，在 OpenAI <-> Anthropic 间零历史重传续接 | **[食谱 4](docs/USER_GUIDE.zh-CN.md#食谱-4tmux-式跨客户端跨协议实时会话接力)** |
| **粘性主备容灾、单会话自愈与重启安全 `$MOLTEN_VAULT`** | 单会话偶发中断在同槽位静默自愈；真实配额/连续超时故障切换至健康 `fallback_slots` 后保持槽位粘性不毁暖上下文；AEAD `$MOLTEN_VAULT_<16-hex>` 跨重启与父子代理无损还原 | **[食谱 5](docs/USER_GUIDE.zh-CN.md#食谱-5主备自动容灾单会话静默自愈与可逆密钥保险箱)** |

---

## 支持的客户端与后端

### 控制客户端（前端 IDE / 编码 CLI / SDK）

| 客户端 / SDK | 接入接口 | `molten` 自动处理的兼容与增强 |
| :--- | :--- | :--- |
| **[Claude Code](docs/harnesses/README.md)** | `POST /v1/messages` | 完整映射 `system`、`thinking`、`tool_use` / `tool_result` 与图片；支持 `x-api-key` 与 `Bearer`；自动把后台标题与压缩分流至临时会话 |
| **Codex CLI** | `POST /v1/responses` | 完整映射 `instructions`、`reasoning.effort`、`function_call_output` 与流式 SSE 事件；支持 `previous_response_id` 有状态续接 |
| **[Qoder Desktop](docs/harnesses/qoder.md)** | `POST /v1/chat/completions` | 自动剥离每轮变化的 `<system-reminder>`、只读保护上下文压缩请求，并将超过 `120s` 的长命令与子代理自动转为后台任务 |
| **[DeepSeek `dsh`](docs/harnesses/dsh.md)** | `POST /v1/chat/completions` | 识别 `x-deepseek-harness-session-id` 会话标识、处理尾随系统提醒、`workflow` 自动后台化以及 `read_image` 读图回传 |
| **OpenAI / Anthropic SDK** | `/v1/chat/completions`、`/v1/responses`、`/v1/messages`、`/v1/models` | 零代码改动兼容 Cursor、Cline、OpenCode、Orca 工作树终端及各类自定义脚本与 Agent 框架 |

### 后端推理运行时（`ReasoningDriver`）

| `upstream` 驱动名 | 底层有状态运行时 | 登录态 / 凭据来源 | 如何物理锁死后端自带的改盘工具 |
| :--- | :--- | :--- | :--- |
| **`acp`**（别名 `agy`） | `agy acp` 或任意支持 ACP v1 stdio 的官方 CLI | 复用本机 CLI 既有 OAuth / 登录态 | 在空隔离目录启动，并通过官方 `PreToolUse` `molten hook-gate` 拦截全部自带工具（`mcp_only = true`） |
| **`dsh`** | `dsh --profile acp`（可独立运行或与 `acp` 同端口并存） | 复用 `dsh` 桌面账号登录态或 `DEEPSEEK_API_KEY` | 自动生成 `dsh-molten.patch.yml` 禁用 15 个内置插件（14 个 `tool-*` 插件加 `mcp-resources`）并配合 `hooks.json` 双重锁定 |
| **`claude-code`** | `claude` CLI（`stream-json` 模式） | 复用本机 `claude` 登录态或密钥 | 启动参数强制注入 `--tools ""` 与 `--strict-mcp-config`，仅挂载 `molten` 本地 MCP |
| **`gemini-api`** | Google Gemini `v1beta` HTTPS / SSE | `GEMINI_API_KEY` 或 `<state-dir>/api_key` | 纯无状态 HTTPS 直连（无本地宿主工具） |
| **`codex`** | `codex exec --json` 子进程（`resume` 续接） | 复用 `codex login` ChatGPT 订阅登录态（`CODEX_HOME/auth.json`） | 保留本地 `config.toml`（不用 `--ignore-user-config`/`--strict-config`），29 项 `-c` 封锁覆盖 + 预置信任的 `PreToolUse` 门禁 hook + `strict_mcp` 用户 MCP 禁用，经 `-c mcp_servers.*` 挂载回环 MCP |

---

## 核心机制与默认开启能力

```mermaid
sequenceDiagram
    autonumber
    participant Client as 控制客户端<br/>Claude Code / Codex / Qoder / dsh
    participant Molten as molten 运行时内核 (:8318)<br/>会话记忆 + 工具拦截与多环境总线
    participant Backend as 原生推理运行时<br/>agy acp / dsh / claude-code / codex (内置工具已锁死)

    Client->>Molten: 发送标准 OpenAI 或 Anthropic 请求（带完整历史消息）
    Molten->>Backend: 仅投递本轮新增增量（~200 B）+ 按环境挂载纯净 local_mcp 服务
    Backend->>Molten: 在原生推理循环内通过 stdio MCP 发起工具调用
    Molten-->>Client: 还原 $MOLTEN_VAULT 占位符 + 锁定目标环境参数，返回标准 tool_calls
    Note over Client: 在你的受控工作区或目标环境中执行<br/>（完整保留你的 Diff 审查与权限确认弹窗）
    Client->>Molten: 回传工具执行结果
    Molten->>Backend: 在写入本地溢写文件前完成密钥脱敏，2-3 ms 内唤醒推理循环
    Backend-->>Client: 流式返回推理结果与精确 Token 对账
```

进阶开关**默认全部为 `true`**。如需调整或关闭多环境模型展开、工具拦截、可逆密钥脱敏或分布式互联，可在 `~/.config/molten/config.toml`（或 `MOLTEN_FEATURE_*` 环境变量）中显式覆盖：

```toml
host = "127.0.0.1"
port = 8318
key = "molten_CHANGE_ME"
upstream = "acp"

[features]
multi_plane = true              # 控制 /v1/models 是否展开 @plane 模型变体（北向 MCP 服务名恒为 local_mcp，池内多平面路由）
syscall_interceptors = true     # 开启覆盖全环境的工具调用/返回双向拦截管线
vault_redaction = true          # 开启写盘前 $MOLTEN_VAULT_xxxx 可逆密钥脱敏与参数自动还原
distributed_fabric = true       # 开启 /v1/fabric/* 四端双向执行面与推理面自由互联

[acp]
bin = "agy"
mcp_only = true
allowed_planes = ["local", "gpu_linux"]

[dsh]
enabled = true
bin = "dsh"
dsh_profile = "acp"
models = ["deepseek-flash", "deepseek-v4-pro"]
mcp_only = true
allowed_planes = ["local", "gpu_linux"]

[[execution_planes]]
id = "gpu_linux"
description = "远端 CUDA 沙箱环境（支持 plane_endpoints 直连、plane-worker 出站注册或回退控制客户端）"
inject_plane_key = true         # 若客户端严格校验 Schema 拒绝额外字段，设为 false 仅靠 params 路由
params = { target = "gpu-dev-01", workdir = "/workspace/repo" }

# 可选：直连远端标准 HTTP/HTTPS MCP 服务（远端执行机运行 `molten mcp-serve --host 0.0.0.0 --port 8320 --mcp-stdio ...` 发布）
# 非本地 URL 自动走 SSH 公钥认证（`molten auth add-key`）；NAT/内网主机可改用 `molten plane-worker` 出站连接中枢。
# [[plane_endpoints]]
# plane_id = "gpu_linux"
# mcp_url = "https://gpu.example.com:8320/mcp"

# 可选：混合编排本机、远程直连与出站注册的推理节点，并配置首包前自动容灾槽位
# [[reasoning_slots]]
# id = "agy_primary"
# mode = "local"
# kind = "acp"
# fallback_slots = ["dsh_peer"]
#
# [[reasoning_slots]]
# id = "dsh_peer"
# mode = "registered-peer"      # 由远端算力机执行 `molten reasoning-worker --hub <url> --slot dsh_peer` 出站承载
# kind = "dsh"
# models = ["deepseek-flash", "deepseek-v4-pro"]
```

- **四端自由拓扑、标准 `mcp-serve` 与纯 Rust SSH 强鉴权（`distributed_fabric = true`，默认开启）**：`molten` 既可与任一端同机共驻，也可独立部署为第四端会话中枢。网络可达的零密钥执行主机通过 `molten mcp-serve --host 0.0.0.0 --port 8320 --mcp-stdio <cmd...>` 发布标准 HTTP(S) MCP 并在中枢以 `[[plane_endpoints]]`（或零常驻 `ssh://`）直连，NAT/容器主机通过 `molten plane-worker --hub https://<hub> --plane gpu_linux --mcp-stdio <cmd...>` 主动出站注册；Hub、`mcp-serve`、各类 Worker 与控制面 CLI 的所有非本地请求均自动走 **GitHub 风格 SSH 公钥认证**（纯 Rust `ssh-key` 内存 SSHSIG 验签，默认 `token_ttl_secs = 0` 持久化于 `state.db`，删公钥即吊销）。推理节点支持 `local`、`remote-peer` 与 `molten reasoning-worker`，具备**健康 failover 槽位粘性**（主槽位冷却到期后仍沿用健康备用暖会话不毁上下文）、`auto`/`default` 与 `-YYYYMMDD` 日期后缀解析以及无竞态取消收敛。
- **零历史前缀跨协议热接管与一轮尾部追平（`x-molten-session-id`、`molten_session_sync`）**：每次流式或非流式响应均返回 `x-molten-session-id` 与 `x-molten-backend-slot` 响应头。任意第二客户端（即使在 OpenAI Chat/Responses 与 Anthropic Messages 间切换）可通过 `molten_session_sync` 省略 `since_seq` 一轮拉回最新尾部窗口与冷会话 `openingSummary`，或发 `/activate` 夺回多轮桌面窗口，实现零历史重传无缝续接。
- **纯本地零占位工具的多环境路由（`multi_plane = true`，默认开启）**：纯本地 `/v1/mcp` 仅暴露干净控制工具（不再吐出 8 个必报错占位工作区工具）。当会话绑定分离远端平面时，`molten` 按需自动刷新冷端点远端目录，并在运行期剥离模型误传的子代理 `isolation` 参数，同时把客户端专属交互工具原路回退给活跃控制端。
- **重启安全的 AEAD 可逆密钥脱敏（`vault_redaction = true`，默认开启）**：单向脱敏把密钥替换成 `<REDACTED>` 后，模型下一步改文件极易把 `<REDACTED>` 字面量写进源码造成损坏。`molten` 在引擎、工具池与统一总线间共享唯一 `SessionVaultStore`（`state.db` + `0600` `vault.key` 的 `ChaCha20-Poly1305` AEAD 加密存储）与 `InterceptorChain`，父子代理自动共享 Vault 作用域；`spill/`、外置 `>32 KiB` `cb-*.txt` 与 failover 重放消息写盘或转发前全部脱敏为 `$MOLTEN_VAULT_<16-hex>`，出站执行前再于内存精准还原。
- **统一自描述 MCP 总线（`molten mcp` / `POST /v1/mcp`）**：在客户端配置中挂载单一入口（`"command": "molten", "args": ["mcp"]`，由 `molten connect` 自动写入）即可使用全部 17 项控制工具、一轮 `molten_session_sync`、运行时上下文与远端平面工具调用（兼容路由 `/v1/planes/:plane_id/mcp` 同样强制走统一认证总线），并支持基于 `fs4` 内核文件锁按需自唤醒本机中枢。若**模型自己**尝试调用任何 `molten_*` 控制工具，`molten` 绝不静默自执行，一律原样退回客户端走你的权限审批弹窗。

---

## 564 场真机实测表现

![SWE-bench Verified 六组对比实测](assets/readme/swebench-6arm-ablation.zh-CN.png)

我们在严格锁定同一底层模型（**DeepSeek-Flash**，`high` 档位，`1M` 上下文，全程断网离线判分，按官方峰值 `$0.30` 缓存未命中 / `$0.006` 缓存命中 / `$1.20` 输出每百万 Token 计费）下，针对**当前已发布的 `v0.1` 单机二进制**完成了 **564 场真机编码实测**（**300 场官方 Docker 判分的 `SWE-bench Verified`** + **264 场 Rust/Go/Python 多语言系统测试**，累计审计 `6,665` 次本地 MCP 工具调用）：

| 连接方式（`N = 50` 官方 SWE-bench 真题） | 解决率 (`Pass@1`) | 单题 / 单步中位耗时 | 首轮上下文 (`ctx0`) | 50 题总花费（单题中位） | 本地 MCP 恢复延迟 / 越权改盘 |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **`dsh` 客户端 -> `molten` -> `qodercli` 后端** | **48/50 (96.0%)** | `59.9s` / `1.63s` | **`7,040` tokens** | `$1.00` (`$0.0144`) | **`2.0 ms`** / **`0`** |
| **原生 `dsh`（直连 API 基线）** | **47/50 (94.0%)** | `45.0s` / `1.30s` | `7,338` tokens | **`$0.81` (`$0.0116`)** | 原生直连 |
| **`dsh` 客户端 -> `molten` -> `dsh` 后端** | **46/50 (92.0%)** | **`41.5s` / `1.23s`** | `9,010` tokens | `$0.99` (`$0.0127`) | **`2.0 ms`** / **`0`** |
| **原生 Qoder（直连 API 基线）** | **45/50 (90.0%)** | `48.8s` / `1.38s` | `21,159` tokens | **`$0.83` (`$0.0117`)** | 原生直连 |
| **Qoder 客户端 -> `molten` -> `dsh` 后端** | **45/50 (90.0%)** | `62.5s` / `1.51s` | `17,247` tokens | `$1.08` (`$0.0126`) | **`3.0 ms`** / **`0`** |
| **Qoder 客户端 -> `molten` -> Qoder 后端** | **44/50 (88.0%)** | `73.6s` / `1.72s` | **`10,876` tokens** | `$1.00` (`$0.0169`) | **`3.0 ms`** / **`0`** |

1. **编码解决率无损保留**：全部 4 组同客户端 `molten` 组合与原生直连基线的配对统计检验完全等效（Qoder 同栈组 `49/50` 题结果逐题一致；`dsh -> molten -> qodercli` 取得 `48/50 = 96.0%` 最高解决率；多语言三轮连续通过率 `Pass^3` 四组同为 `81.8%`）。
2. **单题中位额外开销不到半美分，多语言测试提速 `29.8%`**：得益于 `99.2%–99.4%` 的二轮前缀缓存命中率，SWE-bench 单题中位仅比直连多 `0.09–0.52` 美分（`Qoder -> molten -> dsh` 因多执行 `+80%` 仓库检索与测试工具调用，端到端中位为 `62.5s` vs. `48.8s`）；而在 264 场自包含多语言系统测试中，`Qoder -> molten -> dsh` 总成本与原生持平（`$0.741` vs. `$0.745/轮`），且中位完成速度**提速 `29.8%`**（`33.7s` vs. `48.0s`）。
3. **`2–3 ms` 本地调度、零宿主逃逸**：`6,665` 次真实工具调用中位挂起恢复仅 `2.0–3.0 ms`，后端越权调用本地工具次数为 `0`。

详细数据与复跑脚本：**[评测总览与选型指南](docs/BENCHMARK_OVERVIEW.zh-CN.md)** ([EN](docs/BENCHMARK_OVERVIEW.md)) · **[完整技术报告](benches/results/SWEBENCH_6ARM_TECHNICAL_REPORT.zh-CN.md)** ([EN](benches/results/SWEBENCH_6ARM_TECHNICAL_REPORT.md)) · **[原始 JSON 汇总](benches/results/swebench-6arm-summary.json)**

---

## 诚实边界：适用范围与工程约束

![何时使用 molten 与何时建议原生直连](assets/readme/topology-and-boundaries.zh-CN.png)

- **单机 + 已有裸 API Key + 单一工具**：如果你在一台可信机器上已持有直接可用的 API Key，且不需要挂载其他有状态 CLI 登录态、零密钥容器隔离、密钥脱敏或多后端切换，直接运行原生 CLI 是最简单省钱的（省去每题 `0.1–0.5` 美分及 `2–4` 轮工具发现交互）。
- **只管会话状态与标准 MCP 路由，绝不内置远程命令执行器**：`molten`（包括 `molten mcp-serve` 与 `molten plane-worker`）不内置任何远程 Shell 或文件执行器；实际工具始终由接入会话的控制客户端，或你在目标主机上自行选定并经 `plane_endpoints` / `molten plane-worker` 桥接的现成标准 MCP 服务承载（未在 Fabric 挂载的执行面自动回退控制客户端执行）。
- **首包前容灾边界与即时环境绑定**：`fallback_slots` 仅在主推理槽位处于冷却期或在**首个输出片段发出前**发生可转移故障时自动重放切换（绝不在半途截断撕裂流式输出）；回合中途调用 `molten_session_bind_planes` 会立即更新会话绑定（`immediate: true`、`stagedForReload: false`），上游子进程的 MCP 挂载在后续会话准备/装载对齐时刷新。
- **基于正则模式与 AEAD 加密落盘的 `$MOLTEN_VAULT`**：仅扫描 UTF-8 文本中的匹配规则（9 类内置凭据 + 自定义正则，单条自定义正则长度上限 `4,096` 字节而非句柄数量上限），句柄为 `$MOLTEN_VAULT_` 加 16 位大写十六进制，以 `ChaCha20-Poly1305` AEAD 加密持久化于 `state.db` 的 `vault_handles` 表（密钥为 `0600` 权限 `vault.key`），重启后持久保留（新会话还原取决于会话/作用域键），不覆盖图片/二进制流或无固定格式特征的口语秘密。
- **默认回环监听与非本地强制 SSH 公钥鉴权**：默认绑定 `127.0.0.1`（接受本地 `key` 或 SSH 令牌）。所有非本地访问（非回环监听、开启 `auth.require_ssh_auth = true`、非回环对端 IP 或携带非回环 `X-Forwarded-For` / `Forwarded` / `X-Real-IP` 代理头）一律拒绝静态 `key`（`401`），强制通过 GitHub 风格 SSH 公钥认证（`molten auth add-key` + 系统 `ssh-keygen -Y`，走标准 HTTP/HTTPS，无需 SSH 隧道；跨公网建议前置 HTTPS 反向代理加密传输，并确保承载推理槽位的主机已登录对应官方 CLI）。

---

## 与同类开源项目的定位对比

`molten` 与现有网关、MCP 工具箱及多工作树工作台并非零和替代关系，而是处在不同系统抽象层上，可直接上下叠合使用（完整逐项对比矩阵见 **[docs/USER_GUIDE.zh-CN.md](docs/USER_GUIDE.zh-CN.md#3-选型参考与主流同类项目对比)**）：

| 项目 | 所处系统层级 | 核心边界与与 `molten` 的关系 |
| :--- | :--- | :--- |
| **LiteLLM / OpenRouter / Claude Code Router / CLIProxyAPI** | **无状态 HTTP API 路由层** | 擅长统一转发上百家云端 HTTP 模型接口、Key 轮询与费用看板；但不掌握工具执行闭环，无法驱动只走本地 stdio ACP 的有状态运行时回调客户端工具，也无法消除每轮重传的 30 KB 历史载荷 |
| **Docker MCP Toolkit & Gateway** | **容器化 MCP 服务目录与聚合网关** | 一键运行容器化第三方 MCP 服务（数据库、Playwright、GitHub 等）；**可直接与 `molten` 组合**（`molten plane-worker --mcp-stdio docker mcp gateway run`），由 `molten` 补齐有状态 CLI 推理、`30 KB -> 200 B` 增量续接与远端零密钥 `--harness` 冷唤醒执行 |
| **[Liftgate](https://github.com/acking-you/liftgate)** | **一体化本地 Agent 网关 + 启动器** | 捆绑了 CLI 快捷启动器（`lg cc`、`lg cx`）、路由图与终端/Web 仪表盘，开箱即用；部分 ACP 路径通过提示词 XML 模拟工具适配 |
| **[Orca](https://github.com/stablyai/orca)** | **上层多 Git Worktree 可视化工作台** | 桌面与手机端并行编排多个分支会话与 Slack/GitHub Bot（其内部直接拉起各独立 CLI，多分支常配合 `--yolo`）；**`molten` 可直接垫在 Orca 下层**，为其补齐零 `--yolo` 工具沙箱、跨后端热切与 `$MOLTEN_VAULT` 脱敏 |
| **`molten`** | **无头有状态会话与工具调用运行时内核（`< 15 MB`）** | 不做 UI 外壳，专注扼守**“会话记忆（`30 KB -> 200 B` + `/s/:id/v1` 热接管）+ 真实标准 MCP 工具总线与槽位自愈”**的闭环中心：既可单机共驻，也可作为独立第四端会话中枢驱动四端自由互联 |

---

## 文档导航

| 文档 | 内容说明 |
| :--- | :--- |
| **[docs/USER_GUIDE.zh-CN.md](docs/USER_GUIDE.zh-CN.md)** | **推荐先读**：30 秒场景选型表、5 个复制即用食谱（单机即插即用、远端零密钥 `--harness`、四端 `/p/<plane>/v1` 分离、`tmux` 式 `/s/latest/v1` 接力、容灾与 `$MOLTEN_VAULT`）、同类项目选型矩阵与常见问题 FAQ |
| **[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)** | 四端自由拓扑设计、执行面与推理面双向互联、5-crate Rust 模块拓扑、MCP 总线生命周期与五大演进图景 |
| **[docs/OPERATIONS.md](docs/OPERATIONS.md)** | CLI 命令（`connect`、`up`、`mcp`、`serve`、`auth`、`mcp-serve`、`mcp-harness`、`state`/`session`/`workspace`/`plane`、`status`、`doctor`、`set-key`、`plane-worker`、`reasoning-worker`）、`[auth]` 与 `config.toml`、`state.db`、`/v1/mcp`、`/v1/auth/ssh/*` 与 `/v1/fabric/*` 参考、`/health` 及结构化日志 |
| **[docs/DRIVERS.md](docs/DRIVERS.md)** | `acp`（`agy`）、`dsh`、`claude-code`、`gemini-api`、`codex` 五大后端驱动机制、原生工具物理封锁与同端口多后端共驻 |
| **[docs/harnesses/README.md](docs/harnesses/README.md)** | 客户端协议锚点校准档案（[Qoder](docs/harnesses/qoder.md) · [`dsh`](docs/harnesses/dsh.md)） |
| **[docs/PROTOCOLS.md](docs/PROTOCOLS.md)** | OpenAI Chat / Responses 与 Anthropic Messages 归一化映射、会话前缀匹配状态机与 HTTP 状态码契约 |
| **[AGENTS.md](AGENTS.md) · [SECURITY.md](SECURITY.md)** | 贡献者开发流程、离线契约门禁（`cargo test --workspace`）与零信任安全边界 |

## 许可证

本项目采用 **MITNC-1.0**（MIT + NO CLAUDE License）许可证，`SPDX-License-Identifier: LicenseRef-MITNC-1.0`，详见 [LICENSE](LICENSE)。
