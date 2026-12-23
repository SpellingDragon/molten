# ![molten](assets/readme/icon-36.png) molten

[English](README.md) | **简体中文** | [官方网站](https://spellingdragon.github.io/molten/?lang=zh) | [快速上手](#快速上手) | [支持的客户端与后端](#支持的客户端与后端) | [工作原理](#工作原理) | [实测表现](#实测表现) | [同类项目对比](#与同类开源项目的对比) | [文档导航](#文档导航)

**单文件本地 AI 编码网关（`< 10 MB`，Rust 编写）：让 Claude Code、Codex、Qoder、`dsh` 等任意 OpenAI / Anthropic 客户端直接调用本机已登录的官方 CLI 与 API，同时把文件读写、命令执行与权限审批 100% 留在你自己的客户端。**

![molten 实时会话与本地工具回传演示](assets/readme/live-demo.gif)

---

## 为什么做 `molten`？

多数 AI 编码工具把界面、本地工具和单一厂商模型绑死在一起；与此同时，许多主力 Agent 后端是通过本机已登录的官方有状态 CLI（如 `agy`、`dsh`、`claude`）交付的，没法直接填进其他 IDE 或客户端的 API 地址栏。`molten` 在本机 `127.0.0.1:8318` 提供一层轻量桥接：

- **一个本地地址，连通本机已登录 CLI 与 API**：把 Claude Code、Codex、Qoder Desktop、`dsh` 或任意 OpenAI / Anthropic SDK 指向 `http://127.0.0.1:8318`，即可在底层调用 `acp`（`agy`）、`dsh`（`dsh --profile acp`）、`claude-code`（`claude`）或 `gemini-api`，且支持在同一段对话中途无缝切换后端模型。
- **工具和审批留在你的客户端，告别 `--yolo` 越权改盘**：`molten` 自动禁用后端 CLI 自带的文件读写与 Shell 工具（实测 `0 / 200` 越权执行）。模型需要读文件或跑命令时，请求通过本地 MCP 发回你的客户端执行（中位耗时仅 `2–3 ms`），你原有的 Diff 审查和权限弹窗完全保留。
- **有状态会话自动去重（`30 KB -> ~200 B`）**：普通 HTTP 客户端每轮都会把整段历史对话和系统提醒重发一遍；`molten` 自动匹配会话进度，只把新增的一两百字节发给后端有状态会话，保持 `99%+` 的前缀缓存命中率。
- **按需开启可逆密钥脱敏与多环境路由**：支持把工具输出中的 API Key / Token 自动替换成可逆占位符 `$MOLTEN_VAULT`（既不把明文发上云端，也不会像单向 `<REDACTED>` 那样把占位符写坏本地代码）；也支持把同一套客户端工具路由到不同执行环境（如本机、Docker 容器、远端开发机），无需把工具名复制改名成多份。

---

## 快速上手

### 1. 安装并启动（`< 60 秒`）

```sh
# macOS / Linux（下载 SHA-256 校验预编译包，无预编译包时自动回退 cargo 编译）
curl -fsSL https://raw.githubusercontent.com/SpellingDragon/molten/main/scripts/install.sh | sh

# Windows PowerShell
# irm https://raw.githubusercontent.com/SpellingDragon/molten/main/scripts/install.ps1 | iex

# 或使用 Cargo 从源码安装（需 Rust 1.85+）
# cargo install --git https://github.com/SpellingDragon/molten.git --locked molten

mkdir -p ~/.config/molten && [ -f ~/.config/molten/config.toml ] || cp config.example.toml ~/.config/molten/config.toml
molten set-key --generate-gateway-key && molten doctor && molten serve
```

### 2. 接入你的客户端

将下方示例中的 `molten_CHANGE_ME` 替换为 `molten set-key` 生成并写入 `~/.config/molten/config.toml` 的本地网关密钥。

**Claude Code**（Anthropic Messages 协议）：

```sh
export ANTHROPIC_BASE_URL="http://127.0.0.1:8318"
export ANTHROPIC_API_KEY="molten_CHANGE_ME"
claude --model gemini-3.1-pro-high
```

**OpenAI Codex CLI**（OpenAI Responses 协议）：

```sh
export OPENAI_BASE_URL="http://127.0.0.1:8318/v1"
export OPENAI_API_KEY="molten_CHANGE_ME"
codex -m gemini-3.1-pro-high
```

**Qoder Desktop**（`~/.qoder/settings.json`，OpenAI Chat Completions 协议）：

```json
{
  "models": {
    "customModels": [
      {
        "name": "molten / Gemini 3.1 Pro",
        "model": "gemini-3.1-pro-high",
        "protocol": "openai",
        "baseUrl": "http://127.0.0.1:8318/v1",
        "apiKey": "molten_CHANGE_ME"
      }
    ]
  }
}
```

**DeepSeek Harness (`dsh`)**（`~/.dsh/profiles/default/cordis.patch.yml`）：

```yaml
providers:
  molten:
    api: openai-completions
    baseUrl: http://127.0.0.1:8318/v1
    apiKey: molten_CHANGE_ME
    models:
      - id: gemini-3.1-pro-high
      - id: claude-opus-4-6-thinking
```

---

## 支持的客户端与后端

### 客户端（前端 IDE / 编码 CLI / SDK）

| 客户端 / SDK | 接入接口 | `molten` 自动处理的兼容细节 |
| :--- | :--- | :--- |
| **[Claude Code](docs/harnesses/README.md)** | `POST /v1/messages` | 完整映射 `system`、`thinking`、`tool_use` / `tool_result` 与图片；支持 `x-api-key` 与 `Bearer`；自动隔离后台标题与压缩请求 |
| **Codex CLI** | `POST /v1/responses` | 完整映射 `instructions`、`reasoning.effort`、`function_call_output` 与流式 SSE 事件；支持 `previous_response_id` 会话续接 |
| **[Qoder Desktop](docs/harnesses/qoder.md)** | `POST /v1/chat/completions` | 自动剥离每轮变化的 `<system-reminder>`、只读保护上下文压缩请求，并将超过 `120s` 的长命令与子代理自动转为后台任务 |
| **[DeepSeek `dsh`](docs/harnesses/dsh.md)** | `POST /v1/chat/completions` | 识别 `x-deepseek-harness-session-id` 会话标识、处理尾随系统提醒、`workflow` 自动后台化以及 `read_image` 读图回传 |
| **OpenAI / Anthropic SDK** | `/v1/chat/completions`、`/v1/responses`、`/v1/messages`、`/v1/models` | 零代码改动兼容 Cursor、Cline、OpenCode 及各类自定义脚本与 Agent 框架 |

### 后端驱动（推理运行时）

| `upstream` 驱动名 | 底层运行时 | 登录态 / 凭据来源 | 如何禁用后端自带的本地工具 |
| :--- | :--- | :--- | :--- |
| **`acp`**（别名 `agy`） | `agy acp` 或任意支持 ACP v1 的 CLI | 复用本机 CLI 既有 OAuth / 登录态 | 在空隔离目录启动，并通过 `PreToolUse` `molten hook-gate` 拦截自带工具（`mcp_only = true`） |
| **`dsh`** | `dsh --profile acp`（可独立运行或与 `acp` 同端口并存） | 复用 `dsh` 桌面登录态或 `DEEPSEEK_API_KEY` | 自动生成 `dsh-molten.patch.yml` 禁用全部 15 个内置 `tool-*` 插件并配合 `hooks.json` |
| **`claude-code`** | `claude` CLI（`stream-json` 模式） | 复用本机 `claude` 登录态或密钥 | 启动参数强制传入 `--tools ""` 与 `--strict-mcp-config`，仅挂载 `molten` 本地 MCP |
| **`gemini-api`** | Google Gemini `v1beta` HTTPS / SSE | `GEMINI_API_KEY` 或 `<state-dir>/api_key` | 纯无状态 HTTPS 直连（无本地宿主工具） |

> **单端口同时挂载多个后端**：在 `~/.config/molten/config.toml` 中保留 `upstream = "acp"` 并开启 `[dsh] enabled = true`，即可在同一端口同时提供 `agy` 与 `dsh` 的模型。两路后端各自独立处理限流冷却；在同一会话中途切换不同后端的模型时，`molten` 会自动把前序对话历史同步到新后端。

---

## 工作原理

![molten 架构示意](assets/readme/microkernel-vision.zh-CN.png)

```mermaid
sequenceDiagram
    autonumber
    participant Client as 你的客户端<br/>Claude Code / Codex / Qoder / dsh
    participant Molten as molten (:8318)<br/>会话增量续接 + 本地 MCP 桥接
    participant Backend as 后端运行时<br/>agy acp / dsh / claude-code

    Client->>Molten: 发送标准 OpenAI 或 Anthropic 请求（带完整历史消息）
    Molten->>Backend: 仅转发本轮新增内容（~200 B）+ 通过本地 MCP 暴露客户端工具
    Backend->>Molten: 通过本地 stdio MCP 发起工具调用
    Molten-->>Client: 转译为标准 tool_calls / tool_use 返回给客户端
    Note over Client: 在你的工作区本地执行工具<br/>（正常触发你的 Diff 审查与权限确认）
    Client->>Molten: 在下一轮 HTTP 请求中附带工具执行结果
    Molten->>Backend: 回传工具结果（开启脱敏时会先替换敏感凭据）
    Backend-->>Client: 流式返回最终回答
```

1. **历史消息自动去重与大输出分页**：客户端照常发送完整 HTTP 历史；`molten` 自动比对已有会话前缀，把每轮不断变化的动态提醒（如时间、目录快照）收纳为按需读取的辅助工具，只把本轮真正新增的内容发给后端。超长历史（`> 32 KiB`）与超大工具输出（`> 8 KiB`）会自动分页到本地临时文件按需读取，避免一次性撑爆上下文。
2. **工具调用原路发回客户端执行**：后端 CLI 自身的改盘和命令工具被完全锁死，只能调用客户端传过来的工具。`molten` 在 `50 ms` 窗口内合并并发工具调用，转成标准 OpenAI `tool_calls` 或 Anthropic `tool_use` 返回给客户端；等客户端执行完毕发回结果后，在 `2–3 ms` 内唤醒挂起的 MCP 调用继续推理。
3. **后台杂项请求自动隔离**：客户端自动发起的“生成会话标题”、“输入建议”、“上下文压缩”等后台请求会被自动识别并分流到一次性临时会话，绝不打断或污染你正在进行的主对话。

---

## 可选进阶功能（多环境路由与可逆密钥脱敏）

以下三项进阶开关**默认全部为 `false`**，不开启时保持最简行为。需要时可在 `~/.config/molten/config.toml`（或通过 `MOLTEN_FEATURE_*` 环境变量）按需打开：

```toml
host = "127.0.0.1"
port = 8318
key = "molten_CHANGE_ME"
upstream = "acp"

[features]
multi_plane = true              # 让同一套客户端工具按需路由到不同执行环境
syscall_interceptors = true     # 开启本地 MCP 调用与返回结果的拦截管线
vault_redaction = true          # 开启可逆密钥脱敏（$MOLTEN_VAULT_xxxx 占位符）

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
description = "由客户端路由执行的远端 CUDA 容器环境"
inject_plane_key = true         # 若客户端严格校验参数结构、不允许额外字段，可设为 false
params = { target = "gpu-dev-01", workdir = "/workspace/repo" }
```

- **可逆密钥脱敏（`vault_redaction = true`）**：普通的单向脱敏会把密钥硬替换成 `<REDACTED>`，结果模型下一步改文件时往往直接把 `<REDACTED>` 写进你的配置文件导致代码损坏。`molten` 在工具输出**写入本地临时文件或发给模型之前**，将 9 类常见密钥格式（及你自定义的正则规则）替换为固定长度的 `$MOLTEN_VAULT_<16位十六进制>` 占位符；当模型在后续工具参数里传回该占位符时，`molten` 再在本地内存中自动还原出真实值交给客户端执行。
- **多环境工具路由（`multi_plane = true`）**：无需把 25 个工具复制成 75 个带前缀的工具（`local_bash`、`docker_bash`、`gpu_bash`）。`molten` 为每个绑定的环境挂载独立的 `local_mcp_<环境名>` 服务，保持工具定义完全干净，并在工具发回客户端执行前自动注入锁定的目标环境参数（支持通过请求头 `x-molten-planes: local,gpu_linux` 按请求指定）。
- **必经客户端确认的 MCP 动态管理（`molten control-mcp`）**：在客户端的 MCP 列表中添加 `"command": "molten", "args": ["control-mcp"]`，即可通过标准 MCP 工具查看活跃会话、切换环境或添加脱敏规则。如果**模型自己**尝试调用任何 `molten_*` 管理工具，`molten` 绝不会在后台静默执行，而是原样退回你的客户端，必须由你在客户端权限弹窗中点击批准才会生效。

---

## 实测表现

![SWE-bench Verified 六组对比实测](assets/readme/swebench-6arm-ablation.zh-CN.png)

我们在严格锁定同一底层模型（**DeepSeek-Flash**，`high` 档位，`1M` 上下文，全程断网离线评测，按官方峰值 `$0.30` 缓存未命中 / `$0.006` 缓存命中 / `$1.20` 输出每百万 Token 计费）的条件下，完成了 **564 场真实编码测试**——包含 **300 场官方 Docker 判分的 `SWE-bench Verified` 测试**（`50` 道真题 x `6` 种连接方式）与 **264 场多语言系统编程测试**（Rust / Go / Python 与终端任务）：

| 连接方式（`N = 50` 官方 SWE-bench 真题） | 解决率 (`Pass@1`) | 单题 / 单步中位耗时 | 首轮上下文 (`ctx0`) | 50 题总花费（单题中位） | 本地 MCP 转发延迟 / 越权改盘 |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **`dsh` 客户端 -> `molten` -> `qodercli` 后端** | **48/50 (96.0%)** | `59.9s` / `1.63s` | **`7,040` tokens** | `$1.00` (`$0.0144`) | **`2.0 ms`** / **`0`** |
| **原生 `dsh`（直连 API 基线）** | **47/50 (94.0%)** | `45.0s` / `1.30s` | `7,338` tokens | **`$0.81` (`$0.0116`)** | 原生直连 |
| **`dsh` 客户端 -> `molten` -> `dsh` 后端** | **46/50 (92.0%)** | **`41.5s` / `1.23s`** | `9,010` tokens | `$0.99` (`$0.0127`) | **`2.0 ms`** / **`0`** |
| **原生 Qoder（直连 API 基线）** | **45/50 (90.0%)** | `48.8s` / `1.38s` | `21,159` tokens | **`$0.83` (`$0.0117`)** | 原生直连 |
| **Qoder 客户端 -> `molten` -> `dsh` 后端** | **45/50 (90.0%)** | `62.5s` / `1.51s` | `17,247` tokens | `$1.08` (`$0.0126`) | **`3.0 ms`** / **`0`** |
| **Qoder 客户端 -> `molten` -> Qoder 后端** | **44/50 (88.0%)** | `73.6s` / `1.72s` | **`10,876` tokens** | `$1.00` (`$0.0169`) | **`3.0 ms`** / **`0`** |

实测结论一目了然：

1. **不掉解决率**：接入 `molten` 后的任务通过率与原生直连处于同一水平（Qoder 同构对照组在 50 题中有 49 题结果逐题一致；将 `dsh` 的低报错补丁工具与 Qoder 的按需工具加载结合时取得全场最高的 `48/50 = 96.0%`）。
2. **每道题仅多花不到半美分**：由于 `molten` 保住了 `99.2%–99.4%` 的多轮前缀缓存命中率，SWE-bench 单题中位成本仅比裸跑多 **`0.09–0.52` 美分**；在 264 场多语言测试中，`Qoder -> molten -> dsh` 总成本与原生 Qoder 完全持平（`$0.741` vs. `$0.745`），中位完成速度反而**快了 `29.8%`**（`33.7s` vs. `48.0s`）。
3. **`2–3 ms` 本地转发、零越权执行**：在累计 `6,665` 次真实 MCP 工具调用中，本地挂起与恢复中位耗时仅 `2.0–3.0 ms`，后端越权调用本地工具次数为 `0`。

完整数据与复现脚本：**[评测总览与选型指南](docs/BENCHMARK_OVERVIEW.zh-CN.md)** ([EN](docs/BENCHMARK_OVERVIEW.md)) · **[完整技术报告](benches/results/SWEBENCH_6ARM_TECHNICAL_REPORT.zh-CN.md)** ([EN](benches/results/SWEBENCH_6ARM_TECHNICAL_REPORT.md)) · **[原始 JSON 汇总](benches/results/swebench-6arm-summary.json)**

---

## 什么时候不需要用 `molten`（适用边界与已知局限）

![何时使用 molten 与何时建议原生直连](assets/readme/topology-and-boundaries.zh-CN.png)

- **单机 + 已有裸 API Key + 只用单一工具**：如果你在一台可信开发机上已经有直接可用的 API Key，不需要复用其他官方 CLI 登录态、不需要容器零密钥隔离、密钥脱敏或多后端切换，直接运行原生 CLI 是最快最省的（可省去每题 `0.1–0.5` 美分及 `2–4` 轮工具发现开销）。
- **不内置远端 SSH 执行器**：`molten` 负责为工具调用打上锁定的目标环境参数并交还给客户端，真正的容器或远端命令执行仍由你的客户端（或其配置的本地脚本/MCP）完成。
- **中途切换环境在下一轮生效**：当某一轮工具调用正处于暂停等待客户端返回结果的半途中，修改会话绑定的环境会自动暂存到**下一轮对话开始时**生效，避免打断正在执行的工具。
- **基于正则模式与纯内存的密钥脱敏**：`$MOLTEN_VAULT` 仅扫描 UTF-8 文本中的匹配规则（内置 9 类常见凭据 + 用户自定义正则，单会话最多缓存 `4,096` 条映射且重启即清空，确保密钥不落盘），不会扫描图片/二进制文件，也无法凭空猜测无固定格式特征的口语化秘密。
- **单机本地守护进程**：默认仅监听 `127.0.0.1` 并使用本地文件保存会话索引，不内置集群同步或 TLS 证书终结。跨机访问请前置 SSH 端口转发、Tailscale 或 mTLS 反向代理，并确保运行 `molten` 的主机上已安装并登录所需官方 CLI（`agy`、`dsh`、`claude`）。

---

## 与同类开源项目的对比

| 项目 | 核心定位 | 最适合的场景 |
| :--- | :--- | :--- |
| **LiteLLM / Claude Code Router / CLIProxyAPI** | 多厂商 HTTP API 聚合代理、Key 轮询、账单统计或登录态转通用 HTTP 接口 | 需要统一接入上百家云端 HTTP 模型 API、配额轮转与团队费用看板 |
| **[Liftgate](https://github.com/acking-you/liftgate)** | 内置 CLI 快捷启动器（`lg cc`、`lg cx`）、终端/Web 监控面板与工具集折叠的 Rust 本地 Agent 网关 | 希望用一个带可视化面板的一体化命令行启动器直接拉起各类编码 CLI |
| **[Orca](https://github.com/stablyai/orca)** | 面向多 Git Worktree 并行开发与 Slack/GitHub 机器人的桌面/移动端可视化工作台 | 可视化并行管理几十个分支任务（Orca 可以直接架在 `molten` 上层配合使用） |
| **`molten`** | 无头 `< 10 MB` 本地有状态会话与 MCP 工具桥接器（`unsafe_code = "deny"`） | 需要把工具执行与权限弹窗严格留在客户端（`0` 越权改盘）、`30 KB -> 200 B` 多轮历史去重、`$MOLTEN_VAULT` 可逆密钥脱敏，以及多环境工具参数路由 |

---

## 后续路线图

基于当前已发布的 `v0.1` 架构继续演进，始终保持“工具执行与审批归客户端”的边界（详见 **[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)**）：

- **零密钥远端工作节点**：提供 `< 10 MB` 的轻量边缘连接端，通过出站 mTLS 反向接入，无需在容器或远端 GPU 机器磁盘上存放任何 API Key。
- **多后端模型并行协作**：支持在同一会话上下文中让不同专长的后端（如 `acp`、`dsh`、`claude-code`）并行分工规划、编码与交叉检查。
- **写盘前高危操作拦截与卡死自动切换**：在落盘前通过拦截规则校验高危修改，并在检测到模型反复卡在同一报错时自动切换到备用后端。
- **结合 Git / Jujutsu 快照的对话回滚与跨终端接续**：回退对话时同步对齐代码快照，并支持像 `tmux` 一样在桌面 IDE 与终端之间随时接续同一活跃会话。
- **防外泄增强版密钥保护**：自动拦截携带 `$MOLTEN_VAULT_*` 占位符向公网发请求（如 `curl`、Webhook）的外发命令。

---

## 文档导航

| 文档 | 内容说明 |
| :--- | :--- |
| **[docs/OPERATIONS.md](docs/OPERATIONS.md)** | CLI 命令说明（`serve`、`status`、`doctor`、`set-key`、`control-mcp`）、`config.toml` 全字段参考、`/health` 与 `requests.jsonl` 日志说明 |
| **[docs/DRIVERS.md](docs/DRIVERS.md)** | `acp`（`agy`）、`dsh`、`claude-code`、`gemini-api` 四个后端驱动的配置、原生工具禁用机制与多后端同端口并存指南 |
| **[docs/harnesses/README.md](docs/harnesses/README.md)** | 客户端接入与协议兼容详情（[Qoder](docs/harnesses/qoder.md) · [`dsh`](docs/harnesses/dsh.md)） |
| **[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)** | 系统架构设计、5-crate Rust 模块划分、本地 MCP 桥接生命周期与演进路线 |
| **[docs/PROTOCOLS.md](docs/PROTOCOLS.md)** | OpenAI Chat / Responses 与 Anthropic Messages 字段映射、会话前缀匹配规则与 HTTP 状态码说明 |
| **[AGENTS.md](AGENTS.md) · [SECURITY.md](SECURITY.md)** | 贡献者开发指南、离线契约测试集（`cargo test --workspace`）与安全模型 |

## 许可证

本项目采用 **MITNC-1.0**（MIT + NO CLAUDE License）许可证，`SPDX-License-Identifier: LicenseRef-MITNC-1.0`，详见 [LICENSE](LICENSE)。
