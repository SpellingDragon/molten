# Molten 用户指南与场景食谱

[English](USER_GUIDE.md) | **简体中文** | [返回首页 README](../README.zh-CN.md)

本指南不讲内核结构体名称，而是直接从**你手头的实际使用场景**出发，给出可直接复制粘贴的完整配置。所有场景均由同一个 `< 15 MB` 的 `molten` 单文件二进制完成。

---

## 1. 一句话看懂 `molten` 能帮你做什么

日常用的 AI 编码工具通常把三件事焊死在同一个窗口里：
1. **控制界面**（你顺手的 IDE 或 CLI、Diff 审查视图、Skills 与权限审批弹窗），
2. **推理循环**（某家厂商的有状态官方 CLI 或云端模型），
3. **工具执行**（在目标机器上读写文件、跑测试命令）。

`molten` 作为一个不到 `15 MB`、内嵌单一 SQLite WAL 状态库（`state.db`）的运行时中枢夹在三者之间，让你像搭积木一样**自由组合这三端**：
- 继续用 **Claude Code、Codex CLI、Qoder、`dsh`、Cursor 或 Cline** 做你的前端界面和权限审批——通过 `molten connect` 一键把 Qoder、`dsh`、Claude Code 接入统一单总线 `molten mcp`；Codex CLI、Cursor、Cline 需手动将 OpenAI `BASE_URL` 指向 `http://127.0.0.1:8318/v1`（API Key 填网关密钥），并按需配置 MCP 后接入；
- 把推理交给本机或远端算力机上已登录的**官方有状态 CLI**（`agy`、`dsh`、`claude`、`codex`）或 **Gemini API**，多轮对话每轮只发 `~200 B` 新增增量，不再每轮重传 30 KB 历史；
- 让文件读写和命令执行既可以留在本地客户端，也可以安全跑在**零大模型 API Key、空闲时零驻留进程**的远端开发机或容器里，跨机访问统一走标准 HTTP/HTTPS 上的 **GitHub 风格 SSH 公钥认证**。

### 30 秒选出适合你的配置食谱

| 你想解决的问题 | 上手耗时 | 部署形态 | 直达章节 |
| :--- | :---: | :--- | :--- |
| 不换顺手的 IDE/CLI，直接借用另一家官方有状态 CLI 的登录态与原生推理循环（且不开 `--yolo`） | 60 秒 | 单机 | [食谱 1](#食谱-1单机即插即用保留现有客户端借用任意官方有状态推理-cli) |
| 代码和测试跑在远端 Linux/GPU 开发机或容器里，但**远端不放任何大模型 API Key**，且**空闲时 0 驻留进程** | 3 分钟 | 笔记本 + 远端机器 | [食谱 2](#食谱-2远端开发机与容器零-api-key零空闲驻留进程--harness) |
| 将控制端（`A`）、会话中枢（`H`）、推理端（`B`）与冷执行端（`C`）彻底拆成四端——适合 Agent 自举升级或高隔离沙箱 | 5 分钟 | 四端分离（1–4 台机器） | [食谱 3](#食谱-3四端分离执行pplanev1--统一-molten-mcp) |
| 在桌面 Claude Code 开了一半的排障会话，切到终端 Codex CLI、`dsh` 或脚本里**零历史重传无缝接着聊**（Agent 版 `tmux`） | 1 分钟 | 多客户端接力 | [食谱 4](#食谱-4tmux-式跨客户端跨协议实时会话接力) |
| 给长耗时任务加上粘性主备推理槽位容灾、单会话崩溃自愈，并防止 `.env` 真密钥上云、落盘或被 `<REDACTED>` 写坏源码 | 2 分钟 | 任意拓扑 | [食谱 5](#食谱-5主备自动容灾单会话静默自愈与可逆密钥保险箱) |

```mermaid
flowchart LR
  subgraph Control["1. 控制客户端（交互界面与审批）"]
    CC["Claude Code / Codex CLI"]
    QD["Qoder / dsh / Cursor"]
  end
  subgraph Hub["2. molten 中枢 (< 15 MB, state.db)"]
    SB["会话记忆 + 增量去重\n+ 统一 /v1/mcp + AEAD $MOLTEN_VAULT + SSH 鉴权"]
  end
  subgraph Reasoning["3. 有状态推理槽位"]
    R1["本机或远端官方 CLI\n(agy / dsh / claude-code / codex)"]
    R2["粘性备用容灾槽位 / Gemini API"]
  end
  subgraph Exec["4. 执行平面（零大模型密钥）"]
    E1["客户端本地工作区"]
    E2["按需冷唤醒远端主机 / 容器\n(plane-worker 或 mcp-serve)"]
  end
  CC & QD <-->|"OpenAI 或 Anthropic 协议\n(/v1, /s/:id/v1, /p/:plane/v1) + molten mcp"| SB
  SB <-->|"~200 B 增量 + 回环 MCP"| R1 & R2
  SB <-->|"标准 HTTP(S) MCP"| E1 & E2
```

---

## 2. 五大常见场景复制即用食谱

### 先安装一次 `molten`

```sh
# macOS / Linux（SHA-256 校验预编译二进制，无预编译包时自动回退 cargo 编译）
curl -fsSL https://raw.githubusercontent.com/SpellingDragon/molten/main/scripts/install.sh | sh

# 或使用 Cargo 从源码安装（需 Rust 1.85+）
# cargo install --git https://github.com/SpellingDragon/molten.git --locked molten
```

---

### 食谱 1：单机即插即用——保留现有客户端，借用任意官方有状态推理 CLI

**目标**：保留你当前客户端的 Diff 视图与权限弹窗，把模型推理路由给本机已登录的 `agy`、`dsh`、`claude` 或 `codex`。`molten` 会自动物理锁死后端 CLI 自带的读写与 Shell 工具，杜绝后端绕过客户端偷偷改盘。

**最快方式 — 一键接入（`molten connect` / `molten up`）**：

在全新机器上，`molten connect` 自动生成强网关密钥（告别首次 `401`）并一次性挂载统一单总线 `molten mcp`（其中 `claude` 自动写入 `~/.claude.json` 与 `~/.claude/settings.json` 的 `env` 字段；若只想挂载 `molten mcp` 而不修改客户端当前模型提供商，追加 `--mcp-only`）：

```sh
# 初始化并持久化上游驱动选择，拉起本机中枢并接入客户端：
molten up --upstream acp --client claude

# 或单独接入某个客户端：
molten connect claude   # 写入 ~/.claude.json + ~/.claude/settings.json env
molten connect qoder    # 挂载统一 molten mcp + 提供商
molten connect dsh      # 挂载统一 molten mcp + 提供商
```

**手工配置与环境变量方式（适配任意 OpenAI/Anthropic 客户端）**：

```sh
mkdir -p ~/.config/molten
cat > ~/.config/molten/config.toml <<'EOF'
host = "127.0.0.1"
port = 8318
upstream = "acp"       # 可选: "acp" (agy), "dsh", "claude-code", "gemini-api", "codex"

[dsh]
enabled = true         # 同端口同时挂载 dsh 模型与 acp 模型
EOF

molten set-key --generate-gateway-key
molten doctor
molten serve
```

把客户端指向 `http://127.0.0.1:8318`（将 `molten_CHANGE_ME` 替换为 `~/.config/molten/config.toml` 中生成的 `key`）：

- **Claude Code**：
  ```sh
  export ANTHROPIC_BASE_URL="http://127.0.0.1:8318"
  export ANTHROPIC_API_KEY="molten_CHANGE_ME"
  claude --model gemini-3.1-pro-high
  ```
- **OpenAI Codex CLI**：
  ```sh
  export OPENAI_BASE_URL="http://127.0.0.1:8318/v1"
  export OPENAI_API_KEY="molten_CHANGE_ME"
  codex -m dsh/deepseek-flash
  ```
- **Cursor / Qoder / 任意 OpenAI 兼容客户端**：将 Base URL 设为 `http://127.0.0.1:8318/v1`，API Key 填 `molten_CHANGE_ME`。

**验证**：在另一个终端执行 `molten status` 查看网关运行模式（`mode`）与活跃会话分支（`live sessions`、`branches`）；查看各后端槽位列表与冷却详情请加 `--json` 并读取 `backends` 字段（或请求 `/health`）。

---

### 食谱 2：远端开发机与容器——零 API Key、零空闲驻留进程（`--harness`）

**目标**：让代码修改和测试运行在远端 Linux/GPU 服务器或 Docker 容器里，**不在远端存放任何大模型 API Key 或订阅登录态**，也**无需额外部署第三方 MCP 服务端**。只要远端装有 `qodercli`、`claude` 或 `dsh` 之一，`molten` 就能在收到工具调用时按需冷唤醒它、缓存工具目录，并在空闲超时后自动回收至 **0 个驻留进程**。

**第 1 步 — 在中枢声明执行平面**（`[features]` 四项开关 `multi_plane`、`syscall_interceptors`、`vault_redaction`、`distributed_fabric` 均已默认开启，无需手动覆写）：

```toml
# 中枢 ~/.config/molten/config.toml
host = "0.0.0.0"
port = 8318
upstream = "acp"

[[execution_planes]]
id = "gpu_box"
description = "远端 Linux GPU 开发环境"
```

像 GitHub 登记公钥一样添加客户端与远端执行机的 SSH 公钥（无需 SSH 隧道，也无需分发静态密码；`molten serve` 与 `molten doctor` 启动校验会自动识别磁盘上的 `authorized_keys`）：

```sh
molten auth add-key ~/.ssh/id_ed25519.pub --label my-laptop
molten auth add-key /path/to/gpu_box_id_ed25519.pub --label gpu-box
molten serve
```

**第 2 步 — 接入远端执行机（`gpu_box`）**：

- **方式 A — 远端位于 NAT / 内网 / 容器内（主动出站连接中枢）**：
  ```sh
  molten plane-worker \
    --hub https://hub.example.com:8318 \
    --plane gpu_box \
    --harness claude \
    --workspace /workspace/project \
    --idle-timeout-secs 120
  ```
- **方式 B — 远端有可达地址（暴露带 SSH 鉴权的明文 HTTP MCP，HTTPS 需前置 TLS 反代）**：
  ```sh
  # 在 gpu_box 上执行：
  molten auth add-key /path/to/hub_id_ed25519.pub --label hub
  molten mcp-serve --host 0.0.0.0 --port 8320 --harness claude --workspace /workspace/project
  ```
  随后在中枢 `config.toml` 增加 `[[plane_endpoints]]`（`plane_id = "gpu_box"`，`mcp_url = "http://gpu.example.com:8320/mcp"`）。`mcp-serve` 进程内部不做 TLS 终止，直连时须用明文 `http://` 并依赖 SSH/Bearer 鉴权；若网络要求 `https://`，须在 `mcp-serve` 前方放置 TLS 反向代理（如 Caddy/Nginx）后填写反代的 `https://` 地址，或使用受信隧道。

**第 3 步 — 客户端直接通过 URL 路径 `/p/gpu_box` 路由到远端环境（无需配置自定义请求头）**：

```sh
# 使用本机 SSH 私钥经 HTTP(S) 换取 Bearer 令牌（默认持久有效直至吊销公钥）
export MOLTEN_TOKEN="$(molten auth login --hub https://hub.example.com:8318 --json | jq -r .token)"

# 注意 Base URL 中的 /p/gpu_box：
export ANTHROPIC_BASE_URL="https://hub.example.com:8318/p/gpu_box"
export ANTHROPIC_API_KEY="$MOLTEN_TOKEN"
claude --model gemini-3.1-pro-high
```

---

### 食谱 3：四端分离执行（`/p/<plane>/v1` + 统一 `molten mcp`）

**目标**：把一次长程任务彻底拆到四个独立端点（`控制端 A -> 中枢 H -> 推理端 B -> 冷执行端 C`）：
- **控制端 `A`** 负责任务编排与交互式本地 UI 工具（如 `AskUserQuestion`、`ExitPlanMode`、`TodoWrite`）；
- **推理端 `B`** 独立承载有状态模型推理（只看得到目标执行面工具，且运行时自动剥离子代理 `isolation` 参数以防逃逸执行面）；
- **冷执行端 `C`** 在目标代码仓执行 `Read`/`Edit`/`Bash`/`Grep`。

由于 `A` 与 `C` 物理隔离，`A` 甚至可以安全指挥 `C` 对 `A` 自身所在仓库执行全量重编译与自升级，而不会把正在运行的控制进程自己打断。

```mermaid
sequenceDiagram
    autonumber
    participant A as 控制客户端 (A)
    participant H as molten 中枢 (H)
    participant B as 独立推理节点 (B)
    participant C as 冷唤醒执行节点 (C)

    A->>H: POST /p/target_repo/v1/chat/completions (+ 统一 molten mcp)
    H->>B: ~200 B 新增消息增量
    B->>H: MCP 工具调用（仓库 Bash / Edit）
    H->>C: 按需唤醒 C 端执行工具调用
    C-->>H: 工具输出（经 AEAD $MOLTEN_VAULT 自动脱敏）
    H-->>B: 2-3 ms 内恢复推理循环
    B->>H: 交互式 UI 工具（AskUserQuestion）
    H-->>A: 自动 ClientFallback -> 回退 A 端弹窗确认
```

**1. 启动中枢（`H`）**（`[features]` 默认全开）：

```toml
host = "127.0.0.1"
port = 8318
key = "molten_CHANGE_ME"
upstream = "claude-code"

[[reasoning_slots]]
id = "reasoning_b"
mode = "registered-peer"
kind = "claude-code"
```

```sh
molten serve
```

**2. 启动独立推理端（`B`）与冷执行端（`C`）**：

```sh
# B 端（推理节点）：
molten reasoning-worker --hub http://127.0.0.1:8318 --key molten_CHANGE_ME --slot reasoning_b --kind claude-code

# C 端（冷执行节点 —— 空闲时 0 进程，工具到达才唤醒）：
molten plane-worker --hub http://127.0.0.1:8318 --key molten_CHANGE_ME \
  --plane target_repo --harness dsh --workspace /workspace/target-repo
```

**3. 将控制端（`A`）接入 `/p/target_repo/v1` 并挂载统一单总线 `molten mcp`**：

执行 `molten connect qoder --plane target_repo`（或 `molten connect claude --plane target_repo`），或在 `A` 的 MCP 配置中加入单一 `molten mcp` 入口：

```json
{
  "mcpServers": {
    "molten": {
      "command": "molten",
      "args": [
        "mcp",
        "--hub", "http://127.0.0.1:8318",
        "--key", "molten_CHANGE_ME",
        "--plane", "target_repo"
      ]
    }
  }
}
```

将 `A` 的模型接口指向 `http://127.0.0.1:8318/p/target_repo/v1`（OpenAI 协议）或 `http://127.0.0.1:8318/p/target_repo`（Anthropic 协议）。工作区读写命令经统一鉴权 `/v1/mcp` 总线在 `C` 上执行，而提问/计划确认等客户端交互工具会自动回落给 `A`。

---

### 食谱 4：`tmux` 式跨客户端、跨协议实时会话接力

**目标**：在 **Claude Code**（Anthropic 协议）里定位完 Bug 根因，直接从 **Codex CLI**、**Cursor** 或命令行脚本（OpenAI 协议）接管**同一个热会话**继续写测试，无需重发任何历史消息。

有状态会话响应会返回 `x-molten-session-id`（以及非空时的 `x-molten-backend-slot`；无状态 `gemini-api` 直连/兜底、`/health`、模型列表与早退参数/鉴权错误响应不保证携带），供客户端保存会话标识并续接同一热会话（也可随时执行 `molten session list` 查看活跃会话）。

- **在任何只支持配置 `BASE_URL` 的客户端里通过 URL 路径 `/s/<选择器>` 直接接管**：
  ```sh
  # "latest" 自动匹配最近活跃会话，也可填会话 UUID 前缀：
  export OPENAI_BASE_URL="http://127.0.0.1:8318/s/latest/v1"
  export OPENAI_API_KEY="molten_CHANGE_ME"
  codex -m gemini-3.1-pro-high "基于刚才定位到的根因，补一个回归测试并跑通。"
  ```
- **在已挂载 `molten mcp` 的旁观端一轮尾窗追平与多轮窗口夺回**：
  - 省略 `since_seq`（或传 `tail: true`）调用 `molten_session_sync`，首拉即返回最近 1 轮尾部窗口及冷会话 `openingSummary`，无需从 0 翻页；
  - 任意多轮对话窗口均可调用 `molten_session_activate` 夺回活跃控制权、嫁接 `client_scope`，并向被顶替端追加 `SessionPreempted` 事件。
- **在脚本或 SDK 中通过 `x-molten-session-id` 请求头零历史前缀续聊**：
  ```sh
  SID="$(molten session list --json | jq -r '.sessions[0].sessionId')"
  curl -s http://127.0.0.1:8318/v1/chat/completions \
    -H "Authorization: Bearer molten_CHANGE_ME" \
    -H "Content-Type: application/json" \
    -H "x-molten-session-id: $SID" \
    -d '{
      "model": "gemini-3.1-pro-high",
      "messages": [{"role": "user", "content": "用三句话总结刚才完成的修改。"}]
    }'
  ```

---

### 食谱 5：主备自动容灾、单会话静默自愈与可逆密钥保险箱

**目标**：让动辄上百步的无人值守 Agent 任务在遇到 CLI 偶发中断、服务重启、账号额度触顶或读写含真实密钥的配置文件时依然稳健跑完。

```toml
[[reasoning_slots]]
id = "primary_slot"
mode = "local"
kind = "claude-code"
fallback_slots = ["backup_slot"]

[[reasoning_slots]]
id = "backup_slot"
mode = "local"
kind = "dsh"
```

`molten` 在内核里自动为你兜底两件事（`[features]` 默认全开）：
1. **单会话静默自愈与健康备槽粘性容灾**：
   - 若某个本地推理子进程在中断后续跑偶发退出或会话状态损坏，`molten` **不会**误把整条推理槽位打进全局冷却，而是在首个输出片段发出前，从 `state.db` 历史与最新请求体**在同槽位静默重建一次新会话重试**，对上游控制端完全透明；
   - 存在健康可切备槽（已配置 `fallback_slots`）且首包未发出（非工具挂起态）时：单次命中 `is_failover_eligible()`（Timeout/Spawn/401/403/408/429/5xx 等）即切换至 `backup_slot` 并将原槽冷却 `30s`（`FAILOVER_COOLDOWN_MS`），重放转录在 `features.vault_redaction` 开启时经 `$MOLTEN_VAULT` 脱敏；无备槽可切时：`429` 限流单次即冷却 `60s` 并返回 `429`（不做 failover），`401` 单次冷却 `60s` 返回 `424`，`403` 单次冷却 `600s` 返回 `424`，而 `Timeout` 走 `record_failure` 累计连续达到 `>=3` 次才冷却 `60s`（Timeout 当次返回 `504`）；
   - 会话切换至健康的 `backup_slot` 后，在请求未显式指定槽位前缀、当前绑定备槽仍位于本轮解析槽位的 failover 链上且未冷却、且该备槽能经 `resolve_model_for_slot` 解析当前请求模型（无 `fallback_model_for_slot` 兜底）的前提下**保持槽位粘性**（继续留在备槽），即便 `primary_slot` 冷却到期也不会自动倒回；不满足上述条件时则切到本轮解析出的槽位，避免反复重建上下文。
2. **重启安全、父子代理共享的可逆 AEAD `$MOLTEN_VAULT`**：
   - 传统单向脱敏把密钥替换成 `<REDACTED>` 后，模型下一步编辑文件极易把 `<REDACTED>` 字面量写回代码里导致配置损坏；
   - `molten` 在工具输出写 `spill/`、超 32 KiB 外置块写 `cb-*.txt` 以及容灾重放前，将 9 类常见凭据（AWS、GitHub、OpenAI/Anthropic Key、JWT、私钥块、Bearer Token 及自定义正则）置换为定长 `$MOLTEN_VAULT_<16位十六进制>` 句柄；
   - 句柄经 `0600` `vault.key` 与 `ChaCha20-Poly1305` AEAD 加密持久化在 `state.db` 中（服务重启后无损可用，且父子子代理共享 Vault 作用域），当模型在后续工具参数里传回该句柄时再精准还原真实值。

---

## 3. 选型参考：与主流同类项目对比

`molten` 与主流 AI 网关、MCP 工具箱及多工作树 IDE 处于不同层级，很多场景下可以直接上下组合使用：

| 对比维度 | LiteLLM / OpenRouter / Claude Code Router | Docker MCP Toolkit & Gateway | Liftgate | Orca（多 Worktree 可视化工作台） | `molten` |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **核心定位** | 无状态云端 LLM HTTP 代理、统一计费与配额看板 | 容器化第三方 MCP 服务目录与聚合网关 | 一体化本地 Agent 启动器、路由与 TUI/Web 面板 | 桌面/移动端并行多 Git Worktree 编排界面 | **无头有状态会话记忆与统一 MCP 工具总线运行时内核** |
| **驱动已登录的官方有状态 CLI（`agy`、`dsh`、`claude`、`codex`）** | 不支持（仅转发无状态 HTTP 接口） | 不支持（托管 MCP 工具，不承载推理循环） | 支持（部分 ACP 路径采用提示词 XML 模拟工具） | 在各 Worktree 内直接拉起独立 CLI（常需 `--yolo`） | **原生支持（stdio ACP / stream-json / JSONL，物理锁死后端自带改盘工具）** |
| **多轮历史增量去重（`30 KB -> ~200 B`）** | 不支持（每轮重传完整 `messages` 数组） | 不涉及 | 部分支持 | 由各独立 CLI 自行维护 | **原生支持（`BranchBook v=2` 前缀去重 + 动态提醒剥离）** |
| **跨客户端 / 跨协议实时会话接力** | 不支持 | 不支持 | 不支持 | 仅限 Orca 内部标签页 | **原生支持（`/s/:id/v1`、`x-molten-session-id`、尾窗同步与 `/activate`，OpenAI <-> Anthropic 互通）** |
| **远端零 API Key 执行与空闲 0 进程冷唤醒** | 不支持 | 以容器方式运行本地/远端 MCP 服务 | 偏重单机使用 | 本地或 SSH Worktree | **原生支持（`plane-worker` / `mcp-serve --harness` + SSH 公钥鉴权）** |
| **可逆密钥脱敏（`$MOLTEN_VAULT`）** | 单向掩码或日志脱敏 | 容器环境变量注入 | 不支持 | 不支持 | **原生支持（重启安全 AEAD `$MOLTEN_VAULT_<16-hex>`，父子代理共享无损还原）** |
| **部署体积与依赖** | Python 服务 + 外部数据库（团队/计费模式） | 依赖 Docker Desktop / Engine | 单二进制 + 内置面板 | Electron 桌面应用 | **`< 15 MB` 单一静态 Rust 二进制，内嵌 SQLite WAL `state.db`** |

### 快速选型建议
- **选 LiteLLM 或 OpenRouter**：当你需要用一个 API Key 统一管理上百家无状态云端大模型、做团队预算控制和费用统计时。*（你也可以让上游 CLI 走 LiteLLM，同时用 `molten` 管会话记忆与远端零密钥执行。）*
- **选 Docker MCP Toolkit**：当你需要一键拉起容器化的第三方 MCP 服务（数据库、浏览器、GitHub 等）时。*（可直接执行 `molten plane-worker --hub http://127.0.0.1:8318 --plane gpu_box --mcp-stdio docker mcp gateway run` 把 Docker MCP 工具箱无缝接入 `molten` 执行平面！其中 `--hub` 与 `--plane` 均为必填参数；本机 loopback 示例如上，非本机 Hub 地址走 SSH 公钥/Bearer 鉴权。）*
- **选 Orca**：当你需要图形化界面同时盯着十几个 Git Worktree 并行改代码时。*（把 Orca 里的 Agent 指向 `molten`，即可去掉 `--yolo` 裸奔风险并获得跨分支 `$MOLTEN_VAULT` 密钥保护。）*
- **直接用原生 CLI**：如果你只在一台个人电脑上用单一 API Key 和单一客户端写代码，不需要跨客户端接力、有状态 CLI 混搭、远端零密钥执行或密钥脱敏，直接用原生 CLI 最简单直接。

---

## 4. 日常运维速查表与常见问题（FAQ）

### 常用状态与诊断命令

```sh
molten doctor                          # 自检配置文件权限、SSH 公钥就绪度与后端 CLI 可执行文件
molten status                          # 查看运行模式与活跃会话分支（冷却状态加 --json 查看 backends）
molten state                           # 一屏查看全局会话、工作区路由绑定、执行平面与模型清单
molten session list                    # 列出当前活跃与持久化的会话 ID
molten session show latest             # 查看最近活跃会话绑定的模型、后端槽位、执行面、条目数 items 与最新序号 latestSeq
molten plane list                      # 查看已连接的执行平面（缓存工具数需加 --json 查看 cachedToolCount）
molten workspace bind /repo gpu_box    # 将 /repo 工作区的请求自动路由至 gpu_box 执行平面
molten auth whoami --hub https://...   # 验证当前机器对远端中枢的 SSH 公钥认证身份
```

### 常见问题排查（FAQ）

**Q1：收到 `429 Too Many Requests`（`backend <id> cooling down (rate_limited)`）和 `502 Bad Gateway` 有什么区别？**
- **`429 cooling down (rate_limited)`**：上游模型账号确实触发了速率限制或订阅额度（Credit / Usage Limit）耗尽。`molten` 会在 `state.db`（`backend_cooldowns` 表）中将该槽位按路径保护性冷却（限流 `60s`、failover 切换 `30s`、`403` 或 `gemini-api` `401`/`403` 为 `600s`，有状态无备槽 `401` 为 `60s`）（若配置了 `fallback_slots` 会自动切到健康备用槽位并保持粘性）。此时可切换模型或等待额度恢复。
- **`502 upstream harness failed`**：单次请求在同槽位自动静默重建会话重试 1 次后仍失败。非槽位级会话异常**不计入**冷却计数；但 `Timeout` 或 `is_slot_fault()` 类槽位失败会经 `record_failure` 累计，连续达到阈值（`>=3` 次）后仍会冷却该槽位。

**Q2：收到 `424 Failed Dependency` 怎么处理？**
- 说明承载推理槽位的机器上对应 CLI 尚未登录，或缺少上游 API Key（如 `GEMINI_API_KEY` 或未执行 `claude login`）。在推理机补齐登录态后，等待 `state.db` 中对应槽位的保护冷却到期（或在停服后清理 `backend_cooldowns` 记录）即可立即恢复。

**Q3：跨机 SSH 公钥认证需要开 SSH 端口转发或隧道吗？**
- 完全不需要。就像向 GitHub 添加公钥一样，在服务端执行 `molten auth add-key ~/.ssh/id_ed25519.pub` 即可。`plane-worker`、`reasoning-worker`、`mcp`（连接远端平面时）及 `auth login` 在连接非本机 Hub 地址时，都会经纯 Rust `ssh-key` 进程内完成 SSHSIG 挑战签名（仅硬件 `sk-*`/加密私钥/`ssh-agent` 回退系统 `ssh-keygen -Y sign`），并通过普通 HTTP/HTTPS 换取 `Bearer` 令牌（`molten_ssh_<hex>`，默认 `token_ttl_secs = 0` 持久有效，删除公钥即刻吊销）；非本机流量会自动拒绝静态密钥（`401`）。

**Q4：为什么 `molten plane-worker --harness` 空闲时看不到后台 CLI 进程？**
- 这是专门设计的按需冷唤醒机制（`COLD_ZERO_PROC`）。首次探活后，`molten` 会将工具 Schema 缓存到 `<state-dir>/harness-catalog/`，让控制客户端启动瞬间就能看到完整工具表，而远端机器无需常驻庞大的 Node/Electron 进程；只有真正执行工具时才唤醒进程，空闲超过 `--idle-timeout-secs`（默认 60 秒）后自动清理进程组回到 0 进程。

**Q5：为什么超长命令输出返回了一段带 `spill-...txt` 路径的预览摘要？**
- 把几百 KB 的编译日志原样塞进上下文会瞬间烧光 Token 并挤掉前文关键推理。超过 `8 KiB` 的工具输出会先经 `$MOLTEN_VAULT` 脱敏后原子写入 `<state-dir>/spill/`（经 API 读取时按会话归属严格隔离，跨会话返 `404`），只向模型返回头尾预览与自动提取的报错诊断行，模型可按需分段精准读取。

---

## 进阶参考手册

- **[docs/OPERATIONS.md](OPERATIONS.md)** — 全量 CLI 参数、`config.toml` 字段默认值、HTTP 接口与结构化日志字典。
- **[docs/DRIVERS.md](DRIVERS.md)** — `acp`、`dsh`、`claude-code`、`gemini-api`、`codex` 五大驱动与原生工具封锁细节。
- **[docs/ARCHITECTURE.md](ARCHITECTURE.md)** — 5-crate Rust 内核架构、`BranchBook` 状态机与设计取舍。
- **[docs/BENCHMARK_OVERVIEW.zh-CN.md](BENCHMARK_OVERVIEW.zh-CN.md)** — 564 场 SWE-bench Verified 与多语言真机实测报告。
