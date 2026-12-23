# ![molten](assets/readme/icon-36.png) molten

[English](README.md) | **简体中文** | [官方网站](https://spellingdragon.github.io/molten/?lang=zh) | [为什么与架构愿景](#为什么做-molten从单机单体走向三端解耦) | [60 秒快速上手](#60-秒快速上手) | [支持的客户端与后端](#支持的客户端与后端) | [核心机制](#核心机制与可选进阶能力) | [564 场实测](#564-场真机实测表现) | [同类项目对比](#与同类开源项目的定位对比) | [文档导航](#文档导航)

**面向 AI Agent 的轻量运行时内核（`< 10 MB` 单一 Rust 二进制）——把焊死在单一窗口里的“控制界面 · 原生推理 · 工具执行”彻底拆开，围绕统一的会话记忆与工具调用总线自由组合。**

> **今天在单机**：60 秒把 Claude Code、Codex、Qoder、`dsh` 等任意客户端接入本机官方有状态推理运行时（`agy`、`dsh`、`claude`），让每个模型跑在它出厂原生的推理循环里，同时把文件读写、环境路由与权限审批 **100% 留在你自己的客户端**。
>
> **走向的终局**：手握一个随身控制端下达意图与集中审批，可信算力母机调度多专长原生推理池，远端容器与 GPU 服务器直接运行现成编码客户端（零大模型 API Key）挂接到同一会话贡献执行面——**三端跨空间解耦，`molten` 始终只管会话记忆与标准 MCP 路由**。

![molten 实时会话与工具调用总线演示](assets/readme/live-demo.gif)

---

## 为什么做 `molten`：从“单机单体”走向“三端解耦”

![打破 AI 编码工具垂直单体烟囱](assets/readme/problem-pain-points.zh-CN.png)

今天的 AI 编码工具大多还停留在 **“单机单体程序”阶段**：交互界面（Diff 审查、Skills、权限弹窗）、会话记忆、本地读写工具与某一家厂商的模型循环被 **1:1 焊死在同一个窗口进程里**。

与此同时，前沿 Agent 能力早已不再只是“一个无状态 HTTP Token 接口”——各实验室交付的是 **模型与自家推理循环（Harness）联合强化学习训练的有状态整体**（`agy`、`dsh`、`claude`、`codex`）：

- **如果为了保留熟悉的 IDE 而去调无状态裸 API**：模型脱离了出厂原生的有状态推理循环，长程规划与工具使用能力明显打折，且没法直接复用桌面登录态订阅；
- **如果直接拉起另一家的官方 CLI**：不仅丢掉了你沉淀在现有客户端里的工作流，还往往被迫开启 `--yolo` / `--dangerously-skip-permissions`，放任后端进程绕过你的审批弹窗直接改盘；
- **如果靠外部拼凑“客户端 + HTTP 路由网关（LiteLLM / CCR）+ 外挂 MCP + 多分支工作台（Orca）”**：外部工具之间的边界在物理上是断裂的——HTTP 网关只看得见请求包却插手不了工具执行闭环；外挂 MCP 只能多加几个新工具却接管不了客户端内置的 `Read`/`Edit`/`Bash` 与历史消息；多分支管理器管得住终端标签页却打不通不同厂商各自封闭的会话记忆。

`molten` **不是又一个无状态 HTTP API 转发器**。它用不到 `10 MB` 的纯内存安全 Rust 二进制（`unsafe_code = "deny"`），永久驻留在**“会话状态记忆”与“每一次工具调用”的唯一闭环交汇点**上：

1. **今天立即可用的单机收益（`v0.1` 已发布）**：
   - **保留客户端工具主权，挂载原生有状态推理栈**：锁死后端 CLI 自带的读写与 Shell 工具（实测 `0 / 200` 越权逃逸），通过真实本地 stdio MCP（中位 `2–3 ms`）把所有工具调用原路发回你的客户端执行与弹窗审批。
   - **多轮历史自动去重（`30 KB -> ~200 B`）**：自动剥离客户端每轮重发的几十 KB 历史对话与动态系统提醒，只向后端有状态会话发送新增内容，保住 `99%+` 前缀缓存命中率，并将超长上下文（`> 32 KiB`）与大输出（`> 8 KiB`）无损分页到本地。
   - **同端口多后端热切、多环境路由与可逆密钥脱敏**：单端口并存托管 `acp` + `dsh` 并在同一会话中途无缝切换模型；支持零工具名膨胀的多环境路由（`local_mcp_<环境名>`）以及写盘前可逆密钥脱敏（`$MOLTEN_VAULT`，不泄密也不会把 `<REDACTED>` 写坏源码）。
2. **沿着同一底座生长的五大系统级图景（Architecture Vision）**：

![molten 从单机分平面闭环走向三端空间解耦全景图](assets/readme/microkernel-vision.zh-CN.png)

| 系统级愿景 | `v0.1` 已交付的真实内核底座 | 正在打开的下一代工程形态 |
| :--- | :--- | :--- |
| **1. 控制 · 推理 · 客户端执行面跨空间分离** | 会话级 `ExecutionPlaneSpec` 环境绑定、独立 `local_mcp_<env>` 纯净派生、参数锁定注入、`allowed_planes` 白名单与 `molten control-mcp` | 随身控制端统一审阅 Diff 与点批准；账号登录态与算力留在可信母机；远端 GPU 训练机、临时容器与内网主机直接运行现成编码客户端/工具宿主（**远端主机零大模型 API Key 留存，无需任何私有远程执行守护进程**）附着到同一会话贡献 `local_mcp_<env>` 执行面，一段对话跨多机协同改码编译 |
| **2. 多专长模型在“各自原生循环”内共享记忆并行协同** | 单端口隔离共驻 `acp`、`dsh`、`claude-code` 多 `BackendSlot`，独立冷却账本与同会话跨后端热迁移（`backend-switch`） | 告别同质 CLI 多开导致的思维盲区共振与单一账号限流断电：让规划模型、高吞吐并行改码模型、跨家族挑刺审查模型与内网涉密模型**全部跑在各自厂商出厂原生的有状态循环内**，围绕同一份共享会话记忆并行分工 |
| **3. 落盘与弹窗前的总线级跨模型自检与卡死自动换脑** | 覆盖全环境的双向 `SyscallInterceptor` 拦截链（无需改闭源客户端代码，支持在当轮直接原路打回 `ShortCircuit`） | 当主模型发出高危 `Edit`/`Bash` 时，在**磁盘尚未改脏、审批弹窗尚未打断开发者**前，由总线唤醒异构审查模型对照前序约束做毫秒级核查，违规直接打回主模型**当轮自修**；连续重复同一测试报错死循环时自动切备用后端破局 |
| **4. `tmux` 式跨客户端会话热接管与代码快照同步回滚** | 内核持久化 `BranchBook v=2` 会话树、无损 `cb-*` / `spill-*` 分页、后台长任务账本与 OpenAI / Anthropic 多协议实时互转 | 会话生命不再绑死在单个窗口：工位上用 Qoder Desktop 审完前 40 轮图形 Diff，出门切到终端 `claude` / `codex` 或移动控台即可无缝 `Attach` 同一热推理会话；对话回退与 `git`/`jj` 代码快照原子同步，多窗口改同行提前预警 |
| **5. 零明文“盲态编码”与防外泄策略保险箱** | 在写入本地临时文件或发上云端前完成 `$MOLTEN_VAULT_<16-hex>` 定长句柄置换，并在发回客户端前递归还原 JSON 参数 | 让云端大模型在**全程看不见真实密钥与内网敏感拓扑**的前提下安全修改生产配置；按目标环境与网络出站策略受控还原，直接拦截携带 `$MOLTEN_VAULT_*` 占位符调用 `curl` / Webhook 等向公网外泄的命令 |

---

## 60 秒快速上手

### 1. 安装并启动本地内核

```sh
# macOS / Linux（SHA-256 校验预编译二进制，无预编译包时自动回退 cargo 编译）
curl -fsSL https://raw.githubusercontent.com/SpellingDragon/molten/main/scripts/install.sh | sh

# Windows PowerShell
# irm https://raw.githubusercontent.com/SpellingDragon/molten/main/scripts/install.ps1 | iex

# 或使用 Cargo 从源码构建（需 Rust 1.85+）
# cargo install --git https://github.com/SpellingDragon/molten.git --locked molten

mkdir -p ~/.config/molten && [ -f ~/.config/molten/config.toml ] || cp config.example.toml ~/.config/molten/config.toml
molten set-key --generate-gateway-key && molten doctor && molten serve
```

### 2. 接入你的客户端

将下方示例中的 `molten_CHANGE_ME` 替换为 `molten set-key` 生成在 `~/.config/molten/config.toml` 中的本地密钥。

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
| **`dsh`** | `dsh --profile acp`（可独立运行或与 `acp` 同端口并存） | 复用 `dsh` 桌面账号登录态或 `DEEPSEEK_API_KEY` | 自动生成 `dsh-molten.patch.yml` 禁用全部 15 个内置 `tool-*` 插件并配合 `hooks.json` 双重锁定 |
| **`claude-code`** | `claude` CLI（`stream-json` 模式） | 复用本机 `claude` 登录态或密钥 | 启动参数强制注入 `--tools ""` 与 `--strict-mcp-config`，仅挂载 `molten` 本地 MCP |
| **`gemini-api`** | Google Gemini `v1beta` HTTPS / SSE | `GEMINI_API_KEY` 或 `<state-dir>/api_key` | 纯无状态 HTTPS 直连（无本地宿主工具） |

---

## 核心机制与可选进阶能力

```mermaid
sequenceDiagram
    autonumber
    participant Client as 控制客户端<br/>Claude Code / Codex / Qoder / dsh
    participant Molten as molten 运行时内核 (:8318)<br/>会话记忆 + 工具拦截与多环境总线
    participant Backend as 原生推理运行时<br/>agy acp / dsh / claude-code (内置工具已锁死)

    Client->>Molten: 发送标准 OpenAI 或 Anthropic 请求（带完整历史消息）
    Molten->>Backend: 仅投递本轮新增增量（~200 B）+ 按环境挂载纯净 local_mcp 服务
    Backend->>Molten: 在原生推理循环内通过 stdio MCP 发起工具调用
    Molten-->>Client: 还原 $MOLTEN_VAULT 占位符 + 锁定目标环境参数，返回标准 tool_calls
    Note over Client: 在你的受控工作区或目标环境中执行<br/>（完整保留你的 Diff 审查与权限确认弹窗）
    Client->>Molten: 回传工具执行结果
    Molten->>Backend: 在写入本地溢写文件前完成密钥脱敏，2-3 ms 内唤醒推理循环
    Backend-->>Client: 流式返回推理结果与精确 Token 对账
```

进阶开关**默认全部为 `false`**（默认行为零额外开销）。需要多后端共驻、多环境工具路由或可逆密钥脱敏时，在 `~/.config/molten/config.toml`（或 `MOLTEN_FEATURE_*` 环境变量）中按需开启：

```toml
host = "127.0.0.1"
port = 8318
key = "molten_CHANGE_ME"
upstream = "acp"

[features]
multi_plane = true              # 按会话派生多个 local_mcp_<环境名>，一套工具路由多套环境
syscall_interceptors = true     # 开启覆盖全环境的工具调用/返回双向拦截管线
vault_redaction = true          # 开启写盘前 $MOLTEN_VAULT_xxxx 可逆密钥脱敏与参数自动还原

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
inject_plane_key = true         # 若客户端严格校验 Schema 拒绝额外字段，设为 false 仅靠 params 路由
params = { target = "gpu-dev-01", workdir = "/workspace/repo" }
```

- **零工具膨胀的多环境路由（`multi_plane = true`）**：无需把 25 个工具复制成 75 个改名工具（`local_bash`、`docker_bash`、`gpu_bash`）。`molten` 为每个环境挂载独立的 `local_mcp_<环境名>`，工具定义保持 100% 原样，发回客户端执行前自动注入锁定的目标环境参数（支持 `x-molten-planes: local,gpu_linux` 请求头或 MCP 动态改绑）。
- **可逆密钥脱敏（`vault_redaction = true`）**：单向脱敏把密钥替换成 `<REDACTED>` 后，模型下一步改文件极易把 `<REDACTED>` 字面量写进源码造成损坏。`molten` 在输出写入本地临时文件或发上云端前将其替换为定长 `$MOLTEN_VAULT_<16位十六进制>` 占位符，模型在后续工具参数中传回占位符时再于本地内存中精准还原。
- **必经客户端批准的动态管理（`molten control-mcp`）**：在客户端 MCP 配置中挂载 `"command": "molten", "args": ["control-mcp"]` 即可查询活跃会话、切换环境或增补脱敏正则。若**模型自己**尝试调用任何 `molten_*` 控制工具，`molten` 绝不静默自执行，一律原样退回客户端走你的权限审批弹窗。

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

## 诚实边界：当前版本的适用范围与已知局限

![何时使用 molten 与何时建议原生直连](assets/readme/topology-and-boundaries.zh-CN.png)

- **单机 + 已有裸 API Key + 单一工具**：如果你在一台可信机器上已持有直接可用的 API Key，且不需要挂载其他有状态 CLI 登录态、零密钥容器隔离、密钥脱敏或多后端切换，直接运行原生 CLI 是最简单省钱的（省去每题 `0.1–0.5` 美分及 `2–4` 轮工具发现交互）。
- **只管会话状态与 MCP 路由，绝不内置远程命令执行器**：工具始终由接入会话的客户端宿主拥有和执行；当前 `v0.1` 由单客户端按锁定注入的目标环境参数分发执行，多客户端（随身审批控台 + 远端零大模型密钥的现成客户端执行端）跨机附着同一会话属于下一阶段演进。
- **回合中途切换环境在下一轮生效**：在工具挂起等待返回结果的半途改绑环境会自动暂存，待下一轮入口经 `session/load` 热重挂生效，确保不打断在途工具。
- **基于正则模式与纯内存的 `$MOLTEN_VAULT`**：仅扫描 UTF-8 文本中的匹配规则（9 类内置凭据 + 自定义正则，单会话上限 `4,096` 条且重启即清空以杜绝落盘），不覆盖图片/二进制流或无固定格式特征的口语秘密。
- **单节点本地存储**：默认绑定 `127.0.0.1` 并使用本地文件保存会话索引；跨机客户端连接请前置 SSH 隧道、Tailscale 或 TLS 反向代理，并确保推理母机已安装并登录所需官方 CLI（`agy`、`dsh`、`claude`）。

---

## 与同类开源项目的定位对比

`molten` 与现有网关及工作台并非零和替代关系，而是处在不同系统抽象层上（甚至可直接上下叠合使用）：

| 项目 | 所处系统层级 | 核心边界与与 `molten` 的关系 |
| :--- | :--- | :--- |
| **LiteLLM / Claude Code Router / CLIProxyAPI** | **无状态 HTTP API 路由层** | 擅长统一转发上百家云端 HTTP 模型接口、Key 轮询与费用看板；但不掌握工具执行闭环，无法驱动只走本地 stdio ACP 的有状态运行时回调客户端工具，也无法消除每轮重传的 30 KB 历史载荷 |
| **[Liftgate](https://github.com/acking-you/liftgate)** | **一体化本地 Agent 网关 + 启动器** | 捆绑了 CLI 快捷启动器（`lg cc`、`lg cx`）、路由图与终端/Web 仪表盘，开箱即用；部分 ACP 路径通过提示词 XML 模拟工具适配 |
| **[Orca](https://github.com/stablyai/orca)** | **上层多 Git Worktree 可视化工作台** | 桌面与手机端并行编排多个分支会话与 Slack/GitHub Bot（其内部直接拉起各独立 CLI，多分支常配合 `--yolo`）；**`molten` 可直接垫在 Orca 下层**，为其补齐零 `--yolo` 工具沙箱、跨后端热切与 `$MOLTEN_VAULT` 脱敏 |
| **`molten`** | **无头有状态会话与工具调用运行时内核（`< 10 MB`）** | 不做 UI 外壳，专注扼守**“会话记忆（`30 KB -> 200 B`）+ 真实 stdio MCP 工具调用总线”**的闭环中心：让任意外壳无损挂载出厂原生有状态推理运行时，支撑多环境路由、写盘前可逆脱敏，并向三端跨空间解耦演进 |

---

## 文档导航

| 文档 | 内容说明 |
| :--- | :--- |
| **[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)** | 三端解耦愿景、系统架构设计、5-crate Rust 模块拓扑、本地 MCP 总线生命周期与五大演进方向 |
| **[docs/OPERATIONS.md](docs/OPERATIONS.md)** | CLI 命令（`serve`、`status`、`doctor`、`set-key`、`control-mcp`）、`config.toml` 全字段参考、`/health` 与 `requests.jsonl` 审计日志 |
| **[docs/DRIVERS.md](docs/DRIVERS.md)** | `acp`（`agy`）、`dsh`、`claude-code`、`gemini-api` 四大后端驱动机制、原生工具物理封锁与同端口多后端共驻 |
| **[docs/harnesses/README.md](docs/harnesses/README.md)** | 客户端协议锚点校准档案（[Qoder](docs/harnesses/qoder.md) · [`dsh`](docs/harnesses/dsh.md)） |
| **[docs/PROTOCOLS.md](docs/PROTOCOLS.md)** | OpenAI Chat / Responses 与 Anthropic Messages 归一化映射、会话前缀匹配状态机与 HTTP 状态码契约 |
| **[AGENTS.md](AGENTS.md) · [SECURITY.md](SECURITY.md)** | 贡献者开发流程、离线契约门禁（`cargo test --workspace`）与零信任安全边界 |

## 许可证

本项目采用 **MITNC-1.0**（MIT + NO CLAUDE License）许可证，`SPDX-License-Identifier: LicenseRef-MITNC-1.0`，详见 [LICENSE](LICENSE)。
