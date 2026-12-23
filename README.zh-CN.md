# ![molten](assets/readme/icon-36.png) molten

[English](README.md) | **简体中文** | [官方网站](https://spellingdragon.github.io/molten/?lang=zh) | [双面 MCP 架构](#双面-mcp-与多执行面微内核架构) | [564 场实测](#564-场六臂正交消融实证) | [优势与局限](#核心优势选型决策树与已知局限) | [演进路线](#微内核演进路线图) | [60 秒接入](#60-秒安装与双面-mcp-配置) | [文档与门禁](#技术规范与契约门禁)

**基于 Rust 2024 的分平面因果状态与双面 MCP 系统调用微内核**（`< 10 MB` 单一静态二进制 · `unsafe_code = "deny"` · 100% 官方 **ACP + stdio MCP + Hooks** 扩展契约）。

> **核心职责边界**：工具实现、环境路由与权限审批 **100% 归属下游控制客户端（`h_down`）**；原生 RL 循环与登录凭据 **100% 留在上游官方运行时（`h_up`）**。`molten` 专注规范化因果记忆（`30 KB -> ~200 B`）、多执行面回环虚拟化（`local_mcp_{plane}`）与写盘前 `$MOLTEN_VAULT` 盲态脱敏——**做好标准约定与状态隔离，绝不越界代管客户端策略**。

![molten 四阶段实时会话与系统调用遥测回放](assets/readme/live-demo.gif)

---

## 双面 MCP 与多执行面微内核架构

![molten 双面 MCP、多执行面虚拟化与 $MOLTEN_VAULT 盲态总线架构](assets/readme/microkernel-vision.zh-CN.png)

```mermaid
sequenceDiagram
    autonumber
    participant C as 下游控制客户端 (h_down)<br/>Qoder / Claude Code / Codex / dsh
    participant K as molten 微内核 (:8318)<br/>BranchBook v=2 + Interceptors + $VAULT
    participant R as 上游有状态推理运行时 (h_up)<br/>agy acp / dsh acp / claude (原生工具已锁死)

    opt 南向统一控制面 MCP (molten control-mcp -> POST /v1/mcp/control)
        C->>K: 注册 ExecutionPlaneSpec 模板 / 热改绑会话执行面 / 增补 $VAULT 规则
    end
    C->>K: OpenAI 或 Anthropic 请求 (+ 可选 x-molten-planes 头)
    K->>R: ~200 B v=2 摘要增量 + 纯净 local_mcp_{plane} 工具表
    R->>K: 并发调用 local_mcp_{plane} (50ms 窗口聚合)
    K->>K: 递归还原 $MOLTEN_VAULT_<16-hex> + 锁定注入 params 与 _molten_plane
    K-->>C: tool_suspend (控制面工具免注参数 -> 原样退回客户端走权限审批)
    C->>K: tool_resume (客户端沙箱执行结果)
    K->>K: 在写 spill-* 磁盘文件前置换秘密为 $MOLTEN_VAULT_<16-hex>
    K->>R: 盲态脱敏后的 MCP 结果 (中位 2-3 ms 回环延迟)
    R-->>C: 流式推理输出 + 双账本 Token 精确冲抵
```

### 已落地微内核能力矩阵

| 核心子系统 | 微内核标准约定与状态机制 | 启用方式 | 实测指标与门禁保证 |
| :--- | :--- | :--- | :--- |
| **三协议因果 IR 与 `v=2` 分页** | 统一投影 OpenAI Chat/Responses 与 Anthropic Messages；剥离 `24–30 KiB` 易变 `<system-reminder>` 为 4 个内建按需工具；`32 KiB cb-*` 与 `8 KiB spill-*` 双守卫 | 默认常驻 | `30 KB -> ~200 B`（线上载荷压降 `-99.3% ~ -99.9%`） |
| **Fail-Closed 回环 MCP 反转** | 物理锁死上游原生宿主工具（`PreToolUse hook-gate`、15 插件禁用补丁 `dsh-molten.patch.yml`、`--tools ""`）；`50ms` 聚合 `tool_suspend <-> tool_resume` | `mcp_only = true` | `2.0–3.0 ms` 中位恢复 · **`0 / 200` 宿主逃逸** |
| **多槽位共驻与后台韧性** | 单端口隔离共驻 `agy acp` + `dsh --profile acp`，内置独立冷却账本、`~100ms` HTTP `424` 快败、`ephemeral` 旁路隔离与 `>120s` 异步 `TaskLedger` | `[dsh] enabled = true` | 同一 `X-Session-Id` 跨栈无损 `backend-switch` |
| **北向多执行面池 (`local_mcp_{plane}`)** | 按绑定的 `ExecutionPlaneSpec` 派生独立纯净 `local_mcp_{id}`（拒绝 `N x M` 异名工具膨胀）；挂起时在 `allowed_planes` 上限内锁定注入 `params` 与可选 `_molten_plane`（支持 `inject_plane_key = false`） | `[features] multi_plane = true` | 半途改绑暂存，下一轮自动 `session/load` 热重挂 |
| **南向统一控制面 MCP** | `molten control-mcp` stdio + `POST /v1/mcp/control` + `x-molten-planes` 请求头，统一暴露 8 项工具（`molten_plane_*`、`molten_session_*`、`molten_vault_*`）；模型调用一律退回客户端审批 | 随 `multi_plane` 或 `vault_redaction` 自动激活 | 开关全关时平滑退化为空 `tools/list` 永不报错 |
| **双向 `SyscallInterceptor` 拦截链** | 全执行面共享 `on_tool_call`（支持 `Proceed` / `ShortCircuit` 当轮打回）与 `on_tool_result` 钩子；原子观测计数直出 `molten status` 与 `/health` | `[features] syscall_interceptors = true` | 跨 `1..N` 执行面统一零拷贝总线拦截 |
| **写盘前对称 `$MOLTEN_VAULT` 盲态脱敏** | 9 类内置规则 + 自定义线性 DFA 正则，**在写入 `spill-*` 磁盘文件前**置换为定长 `$MOLTEN_VAULT_<16-hex>` 句柄，并在出站挂起前递归还原 JSON 参数 | `[features] vault_redaction = true` | 云端提示词、`spill-*` 磁盘与状态审计三端零明文 |

---

## 564 场六臂正交消融实证

![SWE-bench Verified 官方真题六臂正交消融实测](assets/readme/swebench-6arm-ablation.zh-CN.png)

严格锁定 **DeepSeek-Flash（`DeepSeek-V4.1-Flash`，`high` 推理强度，`1M` 上下文，直连 `api.deepseek.com`，全链路禁网，官方峰值 `$0.30` 未命中 / `$0.006` 缓存命中 / `$1.20` 输出每百万 Token）**，完成 **`300` 场官方 Docker 判分 `SWE-bench Verified` 六臂实验**（`N = 50` x `6` 臂）+ **`264` 场三轮 `Six-Dim` 多语言系统实验**（累计 `6,665` 次 MCP 系统调用审计）：

| 六臂实验拓扑（`N = 50` 官方 SWE-bench） | Pass@1 | 端到端 / 单步中位 | 首步 `ctx0`（工具数） | 50 题峰值总账单（闲时 / 中位） | Turn-2 中位未命中（命中） | MCP / 恢复 / 逃逸 |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **`[交叉] dsh -> molten -> qodercli`** | **48/50 (96.0%)** | `59.9s` / `1.63s` | **`7,040` (`3`)** | `$1.00` (`$0.50` / `$0.0144`) | `210` (`99.25%`) | `1,146` / **`2.0 ms`** / **`0`** |
| **`[基线] Pure dsh`** | **47/50 (94.0%)** | `45.0s` / `1.30s` | `7,338` (`22`) | **`$0.81` (`$0.40` / `$0.0116`)** | **`192` (`99.22%`)** | 原生宿主绑定 |
| **`[同源] dsh -> molten -> dsh`** | **46/50 (92.0%)** | **`41.5s` / `1.23s`** | `9,010` (`26`) | `$0.99` (`$0.49` / `$0.0127`) | `206` (`99.24%`) | `1,195` / **`2.0 ms`** / **`0`** |
| **`[基线] Qoder native`** | **45/50 (90.0%)** | `48.8s` / `1.38s` | `21,159` (`26`) | **`$0.83` (`$0.42` / `$0.0117`)** | `210` (**`99.44%`**) | 原生宿主绑定 |
| **`[交叉] Qoder + molten + dsh`** | **45/50 (90.0%)** | `62.5s` / `1.51s` | `17,247` (`30`) | `$1.08` (`$0.54` / `$0.0126`) | `215` (`99.37%`) | `1,274` / **`3.0 ms`** / **`0`** |
| **`[同源] Qoder -> molten -> Qoder`** | **44/50 (88.0%)** | `73.6s` / `1.72s` | **`10,876` (`3`)** | `$1.00` (`$0.50` / `$0.0169`) | `223` (`99.16%`) | `1,183` / **`3.0 ms`** / **`0`** |

- **下游工具面 1:1 无损透传（`CONFIDENT_PARITY`）**：3 组核心同下游 `molten` vs. 原生配对严格满足 `|95% CI| <= 8%` `CONFIDENT_PARITY`（`McNemar p = 1.0000`；全矩阵 9 组两两 `McNemar p >= 0.1250`，三轮 `Pass^3 = 81.8%` 四臂持平）。解决率与报错率严格跟随 `h_down`（存量补丁题 `dsh` `apply_patch` 达 `96.0%`；`Six-Dim Tier-2` 多文件高难系统题 `Qoder` 下游反超 `+11.1 pp`；`Qoder -> molten -> Qoder` 与原生 `49/50` 题逐题一致）。
- **`0.02x` 前缀缓存成本平权**：跨会话缓存不断裂时（首轮命中 `94.9%–96.9%`，二轮中位命中 `99.2%–99.4%`），`Pure dsh`（`$0.81`）与 `Qoder native`（`$0.83`）静态提示词税彻底消失（逐题 `25:25` 打平，`p = 0.592`）；`4.00x` 输出占总账单 `50%–85%`，`molten` 单题中位税仅 **`+0.09–0.52` 美分**（`Six-Dim` 总费 `$0.741 vs $0.745` 打平，单题中位低 `-22.2%`）。
- **统一 `molten-mcp` 暴露 × 上游客户端消费折中**：`dsh` 上游（**Eager 1:1 扁平注入**，`1.38x` 并发批处理）获 **`41.5s` 最快 SWE 中位**并使 `Six-Dim` **中位提速 `-29.8%`**（`33.7s vs 48.0s`）；`qodercli` 上游（**Lazy 3-Tool 按需网关**）将首步 `ctx0` 削减 **`-48.6%`**（`21.2K -> 10.9K`，最低 `7.0K`）。

> 报告与数据：**[公众选型总览](docs/BENCHMARK_OVERVIEW.zh-CN.md)** ([EN](docs/BENCHMARK_OVERVIEW.md)) · **[六臂完整技术报告](benches/results/SWEBENCH_6ARM_TECHNICAL_REPORT.zh-CN.md)** ([EN](benches/results/SWEBENCH_6ARM_TECHNICAL_REPORT.md)) · **[聚合 JSON 数据集](benches/results/swebench-6arm-summary.json)** · **[3 轮 264 场报告](benches/results/SIX_DIM_3RUN_REPORT.md)**

---

## 核心优势、选型决策树与已知局限

![何时接入 molten 获得核心架构杠杆 vs 已知技术局限与建议原生直连的边界](assets/readme/topology-and-boundaries.zh-CN.png)

```mermaid
flowchart LR
    Q0{"单机可信环境 + 已持裸 BYOK Key<br/>且无需容器隔离/脱敏/热备？"}
    Q0 -->|"是"| NATIVE["直接运行 Pure dsh ($0.81)<br/>或 Qoder native ($0.83)"]
    Q0 -->|"否：需跨栈挂载 / 多执行面 / 安全治理"| GOAL{"核心工程诉求？"}
    GOAL -->|"全功能 IDE 挂载登录态 CLI<br/>或多语言开发提速"| T1["Qoder / Claude / Codex -> molten -> dsh / agy<br/>(Six-Dim 快 -29.8% · SWE 中位 +0.09 美分)"]
    GOAL -->|"存量仓精确补丁 + 极小 ctx0"| T2["dsh -> molten -> qodercli<br/>(48/50 = 96.0% 最高通过率 · 7.0K ctx0)"]
    GOAL -->|"零凭据容器、多执行面、<br/>$VAULT 盲态或跨栈限流热备"| T3["molten + [acp]/[dsh] + [features]<br/>(41.5s 最快中位 · 0 逃逸 · backend-switch)"]
```

### 架构边界与已知局限（接入前必读）

| 边界维度 | 当前工程约束与推荐实践 |
| :--- | :--- |
| **1. 单机 BYOK 直连下界** | 若在单台可信机器上已持有裸 API Key，且无需挂载 OAuth/钥匙串运行时、零密钥容器隔离、多执行面、`$MOLTEN_VAULT` 或跨栈热备，请直接运行原生 CLI/IDE，免去 `+0.09–0.52 美分/题` 与 `+2.6–4.4` 步虚拟化开销。 |
| **2. 参数约定层而非远端 SSH/mTLS 执行器** | `molten` 仅派生 `local_mcp_{plane}`、在 `tool_suspend` 锁定注入 `params`/`_molten_plane` 并交还控制端；微内核自身绝不改写业务文件，也不内置远端命令传输守护进程。 |
| **3. 回合边界热重挂与 `N` 管道开销** | 在途 `tool_suspend` 期间调用 `molten_session_bind_planes` 会暂存（`stagedForReload = true`）至**下一轮入口**经 `session/load` 生效以防断链；绑定 `N` 个执行面建立 `N` 条本地 `mcp-stdio` 管道，无 `session/load` 的驱动（`claude -p`）回退为历史重放。 |
| **4. 文本模式匹配与纯内存 `$MOLTEN_VAULT`** | 仅对 UTF-8 文本输出执行线性 DFA 正则扫描（`9` 类内置规则 + 自定义正则，单会话上限 `4,096` 句柄，进程重启即清空以杜绝秘密落盘）；不解析图片/二进制流，无固定特征的口语秘密需经 `molten_vault_add_pattern` 显式增补。 |
| **5. 单节点本地存储与官方 CLI 依赖** | `sessions.json`、`session_planes.json` 与 `ContextStore` 为单机文件（默认绑 `127.0.0.1`，无内置分布式共识或原生 TLS 终结，跨机请前置 SSH 隧道、Tailscale 或 mTLS 反代），且依赖推理主机已安装并登录官方 CLI（`agy`、`dsh`、`claude`）。 |

---

## 微内核演进路线图

> **已落地接缝 -> 演进方向**：上文实测数据严格对应当前 `v0.1` 单机静态二进制；以下五大方向均直接生长在已落地的 Rust 微内核接缝之上，且严守“控制权归客户端”边界（完整架构推导见 **[docs/ARCHITECTURE.md §10](docs/ARCHITECTURE.md)**）。

```mermaid
flowchart LR
    S1["已落地: ExecutionPlaneSpec<br/>+ local_mcp_{plane}"] --> R1["演进: 零凭据异地边缘网格<br/>10 MB 内节点出站 mTLS 反向挂载"]
    S2["已落地: 多 BackendSlot 共驻<br/>+ 串行 backend-switch"] --> R2["演进: 异构原生 RL 并行协同池<br/>共享 cb-* 跨 agy / dsh / claude 并发"]
    S3["已落地: SyscallInterceptor<br/>+ ShortCircuit 当轮打回"] --> R3["演进: 写盘前跨脑门禁与死锁切脑<br/>落盘前异构复核 + 重复报错自动切栈"]
    S4["已落地: BranchBook v=2<br/>+ 32K cb-* / 8K spill-*"] --> R4["演进: L1-L3 认知 MMU 与锁步快照<br/>绑定 git/jj 快照回滚 + 跨端 Attach"]
    S5["已落地: 写盘前 SessionVaultStore<br/>+ DFA MOLTEN_VAULT 句柄"] --> R5["演进: 出站策略感知 $VAULT v2<br/>按沙箱受控还原 + 阻断携柄公网外泄"]
```

| 当前已落地内核接缝（`v0.1` Shipped） | 下一阶段演进方向（`Roadmap`） | 目标工程保证 |
| :--- | :--- | :--- |
| **`ExecutionPlaneSpec` + `local_mcp_{plane}`** | **零凭据异地边缘执行网格** | `< 10 MB` 边缘节点经出站 mTLS 反向注册接入总线；单一随身控制端跨机统御 CUDA 机器与容器，**边缘磁盘零 API Key 留存** |
| **同进程多 `BackendSlot`（`acp + dsh`）** | **共享 `cb-*` 异构原生 RL 并行池** | 架构规划槽、多路快改槽与异构复核槽围绕同一 `cb-*` 因果内存并发协同，**100% 运行于各厂商原生 RL 循环** |
| **`InterceptorChain`（`ShortCircuit`）** | **写盘前跨脑门禁与死锁自动切脑** | 高危 `Edit`/`Bash` 落盘前对照 `cb-*` 不变量异构复核并当轮打回自修；连续命中同一失败签名时自动触发 `backend-switch` |
| **`BranchBook v=2` + `cb-*` / `spill-*`** | **`L1-L3` 认知 MMU 与快照锁步** | 三级认知分页与 `git`/`jj`/CoW 快照锁步回滚、多窗口重叠行写前预警，以及跨 IDE / CLI / 移动端的 `tmux` 式 `Attach / Detach` |
| **写盘前 `SessionVaultStore`** | **策略感知的第二代 `$MOLTEN_VAULT`** | 按目标沙箱路径与网络出站策略受控还原（直接 `ShortCircuit` 阻断携带 `$MOLTEN_VAULT_*` 的公网外联命令）与结构化符号盲态 |

---

## 60 秒安装与双面 MCP 配置

### 1. 安装与初始化（`< 60s`）

```sh
# macOS / Linux（预编译包 SHA-256 校验，自动回退 cargo 源码构建）
curl -fsSL https://raw.githubusercontent.com/SpellingDragon/molten/main/scripts/install.sh | sh
# Windows PowerShell: irm https://raw.githubusercontent.com/SpellingDragon/molten/main/scripts/install.ps1 | iex
# Cargo (Rust 1.85+): cargo install --git https://github.com/SpellingDragon/molten.git --locked molten

mkdir -p ~/.config/molten && [ -f ~/.config/molten/config.toml ] || cp config.example.toml ~/.config/molten/config.toml
molten set-key --generate-gateway-key && molten doctor && molten serve
```

### 2. 挂载控制客户端与控制面 MCP

| 客户端 / 接口 | 协议方言 | 一行挂载配置 |
| :--- | :--- | :--- |
| **[Claude Code](docs/harnesses/README.md)** | `POST /v1/messages` | `ANTHROPIC_BASE_URL=http://127.0.0.1:8318 ANTHROPIC_API_KEY=molten_CHANGE_ME claude --model gemini-3.1-pro-high` |
| **Codex CLI** | `POST /v1/responses` | `OPENAI_BASE_URL=http://127.0.0.1:8318/v1 OPENAI_API_KEY=molten_CHANGE_ME codex -m deepseek-v4-pro` |
| **[Qoder Desktop](docs/harnesses/qoder.md)** | `POST /v1/chat/completions` | 将 `~/.qoder/settings.json` 中 `customModels[].baseUrl` 指向 `http://127.0.0.1:8318/v1` |
| **[DeepSeek `dsh`](docs/harnesses/dsh.md)** | `POST /v1/chat/completions` | 将 `~/.dsh/profiles/default/cordis.patch.yml` 中 `providers.molten.baseUrl` 指向 `http://127.0.0.1:8318/v1` |
| **南向控制面 MCP** | `stdio` -> `POST /v1/mcp/control` | 在客户端 MCP 配置中挂载 `"command": "molten", "args": ["control-mcp"]`（或请求头传 `x-molten-planes: local,gpu_linux`） |

### 3. 双槽共驻 + 多执行面 + `$MOLTEN_VAULT` 示例（`~/.config/molten/config.toml`）

```toml
host = "127.0.0.1"
port = 8319
key = "molten_CHANGE_ME"
upstream = "acp"

[features]                      # 默认全 false 零扰动（支持环境变量 MOLTEN_FEATURE_* 覆盖）
multi_plane = true              # 派生 local_mcp_{plane} 并开放 molten_plane_* / molten_session_*
syscall_interceptors = true     # 启用跨执行面统一 on_tool_call / on_tool_result 拦截链
vault_redaction = true          # 写 spill-* 前 $MOLTEN_VAULT_<16-hex> 脱敏 + 出站递归 JSON 还原

[acp]
bin = "agy"
mcp_only = true
allowed_planes = ["local", "gpu_linux"]

[dsh]
enabled = true
bin = "dsh"
dsh_profile = "acp"
models = ["deepseek-flash", "deepseek-v4-pro"]
exclude_providers = ["magpie"]
mcp_only = true
allowed_planes = ["local", "gpu_linux"]

[[execution_planes]]
id = "gpu_linux"
description = "由下游控制客户端路由执行的远端 CUDA 编译沙箱"
inject_plane_key = true         # 严格校验 Schema 的客户端可设 false 免注 _molten_plane
params = { target = "gpu-dev-01", workdir = "/workspace/repo" }
```

---

## 技术规范与契约门禁

| 文档入口 | 覆盖范围 |
| :--- | :--- |
| **[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)** | 分平面微内核命题、5-crate 依赖、双面 MCP 多执行面总线、生态对比与五维演进路线图 |
| **[docs/PROTOCOLS.md](docs/PROTOCOLS.md)** | 三协议因果 IR、`BranchBook v=2` 摘要链、回环 MCP 状态机与 HTTP 状态码契约 |
| **[docs/DRIVERS.md](docs/DRIVERS.md)** | `acp`（`agy`）、`dsh`、`claude-code`、`gemini-api` 驱动机制、原生工具封锁与 `backend-switch` 热迁移 |
| **[docs/OPERATIONS.md](docs/OPERATIONS.md)** | CLI（`serve`、`status`、`doctor`、`set-key`、`control-mcp`）、TOML/JSON 配置、`/health` 与 `requests.jsonl` |
| **[docs/harnesses/README.md](docs/harnesses/README.md)** | 下游控制端结构锚点校准档案（[Qoder](docs/harnesses/qoder.md) · [`dsh`](docs/harnesses/dsh.md)） |
| **[AGENTS.md](AGENTS.md) · [SECURITY.md](SECURITY.md)** | `C1-C10` 离线契约测试门禁（`cargo test --workspace && cargo test -p molten --test ci_guards --test driver_contracts --test harness_contracts --test contracts`）与零信任策略 |

## 许可证

本项目采用 **MITNC-1.0**（MIT + NO CLAUDE License），`SPDX-License-Identifier: LicenseRef-MITNC-1.0`，详见 [LICENSE](LICENSE)。
