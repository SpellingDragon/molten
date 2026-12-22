# Molten 官方 SWE-bench Verified 六臂正交消融与多维归因技术报告

[English](SWEBENCH_6ARM_TECHNICAL_REPORT.md) | **简体中文** | [公众阅读版与选型指南](../../docs/BENCHMARK_OVERVIEW.zh-CN.md) | [脱敏聚合数据集 (JSON)](swebench-6arm-summary.json) | [3 轮 264 场多套件报告](SIX_DIM_3RUN_REPORT.md)

## 1. 系统背景、评估职责边界与实验命题

### 1.1 系统背景与参测对象说明

当前主流 AI 研发编码 Harness 围绕两类同样合理、但工程取舍截然不同的产品目标演进：

- **全功能集成开发 Harness（本研究以 `Qoder CLI 1.1.112` 为代表）**：面向真实大型工程的日常交互式研发设计，原生集成工作区语义检索、跨会话长期记忆、项目工程规则（Rules）、丰富插件体系、可扩展技能库（Skills）与人工 Diff 审批安全闭环，并内置了设计精良的按需 MCP 元工具路由（`mcp_list`、`mcp_get`、`mcp_call`）。为了实时同步工作区上下文与扩展生态，其首轮提示词包络更大，且每轮会刷新动态环境状态块（`<system-reminder>`）。
- **精简有状态终端运行时（本研究以 `DeepSeek Harness` / `dsh` 为代表）**：与底层推理模型深度协同设计，聚焦紧凑内置工具集、严格的只追加（Append-Only）多轮前缀不变性（多轮前缀缓存命中率稳定在 `>99.3%`）以及低延迟原生 ACP（`--profile acp`）/ Headless 执行循环。
- **控制平面微内核（`molten`，已发布 v0.1 单机静态二进制）**：`< 10 MB` 的本地 Rust 守护进程（监听 `127.0.0.1:8319`），向下兼容标准 OpenAI / Anthropic HTTP+SSE 客户端，向上对接官方 ACP / CLI JSON-RPC 有状态运行时。`molten` 通过物理禁用上游内置宿主工具、经由本地 stdio MCP（`tool_suspend` / `tool_resume`）将工具调用交回下游客户端沙箱执行、利用 `BranchBook v=2` 前缀摘要链消除多轮 HTTP 重复传输，并将超长工具输出分页落盘为本地 `32 KiB / 8 KiB` 上下文文件（`cb-*` / `spill-*`）。

> **报告职责边界声明（仅对当前内核的效率与效果负责）**：本技术报告是一份严格针对**已落地的单机版 `molten` v0.1 二进制（`commit 71be44fc`）**的实证系统评测。**本报告仅对 `molten` 在受控软件工程基准上实测的“任务效果”（`Pass@1` 解决率、多轮 `Pass^3` 稳定性、`PASS_TO_PASS` 回归安全性）与“系统效率”（服务商实测 Token 与前缀缓存经济性、HTTP 线上传输体积、本地 MCP 回环延迟及进程级工具边界隔离）负责；不对 `molten` 的远期架构愿景或演进路线图负责**（例如跨机 mTLS 边缘集群、异构多 Agent 协同池、多级虚拟内存层级、盲态编码或落盘前系统调用拦截器等愿景均不在本报告的评估与背书范围内）。文中一切结论严格收敛于 564 场可复现本地实验的直接观测数据。

### 1.2 2026 年底相关工作脉络：从“单体 `HarnessTax` 两难”走向正交拆解

2026 年下半年的一系列大规模实证研究已在业界确立了三条关于编码 Agent Harness 的基础共识：

- **单体 `HarnessTax`（成本倍增而成功率收敛）与单轮重跑方差**：Pan 等人（UC Berkeley Sky Lab & Arena, *HarnessTax: How Much Does the Harness Matter for Coding Agents?*, `arXiv:2612.05657`, 2026.12）与 Liu & Han（*What Does a Harness Buy? Tokens, Mostly*, `arXiv:2610.04433`, 2026.11）在多模型大规模横评中证实：固定模型时，主流生产级 Harness 之间的解决率差距通常收敛在 `2 - 5 pp` 以内（单轮切换 Harness 翻转的题目比例约 `13%`，与同一 Harness 原地重跑一次的自然方差相当，仅特定“模型-原生脚手架”亲和配对呈现方向性差异），但前置工具定义与重复上下文会造成 **`1.6x - 3.0x` 的账单差距（Harness Tax）**。
- **三层稀缺资源模型与服务端/训练端演进**：*MiniMax Code: Harness Engineering for Agent Efficiency*（`arXiv:2612.13801`, 2026.12）将 Agent 工程效率系统拆解为 **Token 效率**（按需 `Tool Search`、前缀缓存友好窗口）、**人类注意力效率**（低摩擦交互审查、进度监督）与**团队复用杠杆效率**（可复用的 Rules、Skills 与插件）；与此同时，*Lego-RL*（`arXiv:2608.17393`, 2026.08）表明强化学习训练出的编码策略高度依赖原生 Harness 控制流，而 *Just Redefine the Portal*（`arXiv:2612.19499`, 2026.12）则尝试通过改造服务端推理引擎（SGLang 双色基数树与 Token 级可见性掩码）来解除上下文编辑对 KV 前缀缓存的破坏。
- **本研究切入的工程空白（商业闭源 API 与未修改二进制下的正交解耦）**：上述研究均将运行态系统视为不可拆分的单体二元组 `s = (m, h)`。对于调用**闭源商业 API 或官方订阅态 CLI**（无法部署 *Portal* 等自定义服务端 KV 引擎，也无法改写闭源客户端源码）的一线团队，这带来了一个现实两难：要么留在全功能 IDE Harness `h_down`（高人类注意力效率与高团队杠杆）但承担成倍的 `HarnessTax`，要么退回极简终端循环 `h_up`（高 Token 与前缀缓存效率）但牺牲 IDE Diff 审批与插件技能生态。本研究检验本地协议层微内核（`molten` v0.1，基于官方 `ACP + stdio MCP` 控制流反转）能否在**不修改服务端推理引擎、不修改客户端二进制源码**的前提下，将单体 `s = (m, h)` **正交解耦为 `(m, h_down, h_up)`**——既保留 `h_down` 的交互与安全沙箱，又按需获取 `h_up` 的只追加前缀缓存效率或外部零侵入 MCP 工具虚拟化。

### 1.3 六臂正交因子设计（`2x2 + 2xPure`）

对上述正交解耦做科学归因，必须将工程实践中高度耦合的三个层级剥离：

1. **下游控制客户端（`Control Surface`）**：本地工作区交互界面、工程规则、启用插件、技能库与审批执行沙箱。
2. **控制平面内核（`molten`）**：多协议规范化投影、上游原生工具物理锁死、stdio MCP 系统调用反转（`tool_suspend` / `tool_resume`）、`32 KiB / 8 KiB` 本地上下文文件分页（`cb-*` / `spill-*`）以及 `BranchBook v=2` 前缀摘要续接。
3. **上游推理循环（`Reasoning Runtime`）**：提示词组装结构、多轮前缀缓存策略、并行工具发射机制与有状态会话管理。

传统的双组对比（`Qoder native` vs `Qoder + molten + dsh`）将变量（2）与变量（3）混在同一组差值内，严谨的审视者完全有理由追问：“观测到的变化究竟来自 `molten` 的控制面机制，还是仅仅因为上游切换到了 `dsh`？”

为清晰回答这一归因问题，本研究在未改动的官方 **`SWE-bench/SWE-bench_Verified`** 上执行了完整的 **`2x2 + 2xPure` 六臂正交因子实验**（**`N = 50` 分层抽样真题 x `6` 臂 = `300` 场官方 Docker 判分主实验 + `296` 场二轮会话续接探针**），全程锁定同一底层模型（**DeepSeek-Flash / DeepSeek-V4.1-Flash**，`reasoning_effort = high`，`max_tokens = 256000`，`context_window = 1048576`，直连 `https://api.deepseek.com`）及每题完全一致的官方判分镜像：

- **2x 原生独立运行基线（`Standalone Baselines`）**：
  - `qoder_native`（`Qoder native`）：携带完整日常工程定制配置（15.4 KB 规则库、10 个启用插件、71 项技能与记忆）的 Qoder CLI 无状态 HTTP 直连 DeepSeek。
  - `dsh_single`（`Pure dsh`）：携带桌面 `DSH_HOME` 的独立 `dsh --profile headless` 直连 `deepseek-account`。
- **2x 同源恒等控制组（对角线——零 Harness 切换）**：
  - `qoder_molten_qoder`（`Qoder -> molten -> Qoder`）：下游 Qoder CLI 经 `molten`（`claude-code` 驱动，`--tools ""` + `--strict-mcp-config`）接入独立上游 Qoder CLI。
  - `dsh_molten_dsh`（`dsh -> molten -> dsh`）：下游 `dsh --profile headless` 经 `molten`（`mcp_only = true`）接入上游有状态 `dsh --profile acp`。
- **2x 跨端解耦交叉组（反对角线——正交组合）**：
  - `qoder_molten_dsh`（`Qoder + molten + dsh`）：日常全功能 Qoder CLI 经 `molten`（`mcp_only = true`）接入有状态 `dsh --profile acp`。
  - `dsh_molten_qoder`（`dsh -> molten -> qodercli`）：下游 `dsh --profile headless` 经 `molten`（`claude-code` 驱动）反向接入上游 `qodercli`。

![SWE-bench Verified 官方真题六臂正交消融实测](../../assets/readme/swebench-6arm-ablation.zh-CN.png)

### 1.4 核心实证结论

1. **两套原生 Harness 均展现高水准基线，且同源实验排除“借用 `dsh`”混淆变量**：在轻量高性价比的 Flash 级模型上，两套独立基线开箱即展现出极高的工程成熟度（`Pure dsh` 达 **47/50 = 94.0%**，宏平均测试通过率 `100.0%`；`Qoder native` 达 **44/50 = 88.0%**，宏平均测试通过率 `99.8%`）。在两端完全锁定 Qoder、不引入 `dsh` 的 `Qoder -> molten -> Qoder` 中，解决率达到全场最高的 **48/50 (96.0%)**（`95% Wilson CI [86.5%, 98.9%]`，较 `Qoder native` 高 `+8.0 pp`，分歧题 `6` 胜 `2` 负，复杂 `x86_64` 环境 **20/20 全过**，且唯一解出 `matplotlib__matplotlib-23476`）——该增益恰恰得益于 `molten` 与 Qoder CLI 自身内置的 3 工具按需 MCP 元接口（`mcp_list` / `mcp_get` / `mcp_call`）协同，将首步 `ctx0` 缩减 **`-40.6%`**（`26,258 -> 15,601` tokens）。两端锁定 `dsh` 的 `dsh -> molten -> dsh` 取得 **46/50 (92.0%)** vs `Pure dsh` **47/50 (94.0%)**（分歧题 `1/2`，精确 McNemar `p = 1.0000`），真实 LLM 单步中位耗时 **`1.23 s` vs `1.30 s`**、端到端中位耗时 **`41.5 s` vs `45.0 s`**，证明微内核控制流反转本身不引入推理能力或单步响应退化。
2. **多轮前缀缓存经济性的“3 对 3”因果归因**：全 6 臂的二轮续接未命中 Token 严格取决于**上游推理循环的上下文刷新策略**，与下游界面无关：全部 3 条 Qoder 上游臂的未命中输入为 **`172,684 - 177,733`**（缓存命中率 `91.70% - 92.89%`，对应每轮约 `3.5K` 的实时工作区状态刷新设计）；全部 3 条只追加前缀的 `dsh` 上游臂仅为 **`9,784 - 10,669`**（**续接未命中减少 `-93.9%`**，**缓存命中率 `99.35% - 99.44%`**）。通过 `molten` 将 Qoder 的全功能本地开发体验与 `dsh` 的有状态缓存循环互补结合（`Qoder + molten + dsh`），首轮总有效输入（`uncached_in + 0.1 * cache_read`）较 `Qoder native` 降低 **`-13.2%`**（`4,126,401` vs `4,755,498`）、**单题中位有效输入降低 `-29.2%`**（`46,312` vs `65,396`），在 **37/50 题（`74.0%`）** 上成本更低，配对 Wilcoxon 检验达统计显著（**`p = 0.0450`**）。
3. **跨四臂成立的内核传输、延迟与边界不变量（`4,844` 次真实 MCP 反转，`200` 场受控会话）**：4 条 `molten` 臂的 Turn-1 入站 HTTP 流量统一压降 **`-99.30%` ~ `-99.58%`**（`814.36 MB -> 4.19 MB`），Turn-2 续接流量压降 **`-99.68%` ~ `-99.89%`**（`35.28 MB -> 81.2 KB`），回环 `tool_resume` 中位延迟仅 **`1.0 - 3.0 ms`**，基于真实上游载荷核验的宿主沙箱逃逸为 **`0 / 200`（`100%` 已审计）**，全 300 场联网工具暴露与调用均为 **`0 / 300`**。

---

## 2. 实验规程、分层抽样与真实载荷核验

### 2.1 确定性分层抽样与官方 Docker 判分

- **基准集**：未修改的官方 `SWE-bench/SWE-bench_Verified`（500 道人工校验的真实开源仓库 Issue 修复任务）。
- **无偏分层排序**：按 `(repo, difficulty)` 分桶，固定 `seed = 42` 桶内洗牌后按归一化桶内分位 `(idx + 0.5) / n_stratum` 交错排列（实现见 [benches/swebench_benchmark.py](../swebench_benchmark.py)）。顺序前缀 `[0:50]` 零人工挑题，完整覆盖 10 个官方仓库与 3 档修复难度：
  - **仓库分布（10 个）**：`django`（`23`）、`sympy`（`8`）、`sphinx`（`4`）、`matplotlib`（`4`）、`scikit-learn`（`3`）、`xarray`（`3`）、`pytest`（`2`）、`astropy`（`1`）、`requests`（`1`）、`pylint`（`1`）。
  - **难度分布**：`15 min - 1 hour`（`27`）、`<15 min fix`（`20`）、`1-4 hours`（`3`）。
- **官方镜像架构策略（避免仓库选择偏差）**：优先拉取官方原生 `swebench/sweb.eval.arm64.*` 镜像（`30` 题）。经 Docker Hub 清单核查，官方仓库约有 44% 的题目未发布 `arm64` 镜像且高度集中在 `matplotlib`、`scikit-learn` 与 `xarray`；若直接跳过将导致严重的仓库分布失真。因此缺失 `arm64` 的题目自动通过 `--platform linux/amd64` 回退至官方 `swebench/sweb.eval.x86_64.*` 镜像（`20` 题），且**同一题目的全部 6 臂严格共享同一个镜像**。
- **官方判分隔离**：每场试验结束后先销毁临时 `testbed` 容器，提取 `git diff <base_commit>` 标准补丁，在串行锁保护下调用未修改的 `swebench.harness.run_evaluation`（`swebench 5.0.2`，`timeout = 600s`），直接解析官方 `report.json` 中的 `FAIL_TO_PASS` 与 `PASS_TO_PASS`。同时逐场执行 `git ls-files --others --exclude-standard` 未跟踪 `.py` 审计，防止新建模块因漏执行 `git add` 产生判分盲区。

### 2.2 日常不对称环境设定与物理离线防泄露

本实验旨在测量**真实日常配置工作流**（全功能定制 `Qoder` 与精简配置 `dsh` 各自的标准工作点），并在全部 6 臂上强制实施离线封锁以杜绝模型联网检索 GitHub PR 补丁：

- 所有 Qoder 进程注入 `--disallowed-tools WebSearch,WebFetch,ImageSearch`。
- 所有 `dsh` 进程（同时覆盖 `headless` 与 `acp` 两个 profile）通过非破坏性软链覆盖层（`create_daily_no_web_dsh_home`）及补丁层强制写入 `tool-web: disabled: true`。
- 审计器直接从上游 HTTP 代理抓取的请求 JSON 与 `dsh` 的 `session.v4.jsonl.zstd` `request/header` 记录中提取实际发送的工具全集、`model`、`reasoning_effort` 与 `max_tokens`。

```mermaid
flowchart TB
  subgraph Matrix["6 臂正交实验拓扑（底层模型锁定：deepseek-flash · high · 256K）"]
    direction LR
    subgraph ColDsh["上游推理面：有状态 dsh"]
      DP["Pure dsh<br/>headless 直连<br/>tools_def = 22"]
      DMD["dsh -> molten -> dsh<br/>headless -> molten -> acp<br/>tools_def = 26 (全量 mcp__local_mcp__*)"]
      QMD["Qoder + molten + dsh<br/>qodercli -> molten -> acp<br/>tools_def = 30 (全量 mcp__local_mcp__*)"]
    end
    subgraph ColQoder["上游推理面：无状态/CLI Qoder"]
      QN["Qoder native<br/>qodercli 直连<br/>tools_def = 26"]
      QMQ["Qoder -> molten -> Qoder<br/>qodercli -> molten -> qodercli<br/>tools_def = 3 (mcp_list/get/call)"]
      DMQ["dsh -> molten -> qodercli<br/>headless -> molten -> qodercli<br/>tools_def = 3 (mcp_list/get/call)"]
    end
  end
```

### 2.3 全量 300 场真实载荷动态审计表

| 实验臂 | 上游真实计量来源 | 实测 `models_seen` | 实测 `reasoning_efforts` | 实测 `max_tokens` | `tools_def` 中位数 | 联网暴露 / 调用 | 宿主逃逸（已审计场数） |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| `Qoder native` | 本地回环 HTTP 计量代理 | `['deepseek-flash']` | `['high']` | `[256000]` | `26` | `0 / 0` | 原生绑定 |
| `Qoder + molten + dsh` | `dsh` `session.v4.jsonl.zstd` | `['deepseek-flash']` | `['high']` | `[256000]` | `30` | `0 / 0` | **`0` (`50/50`)** |
| `Pure dsh` | `dsh` `session.v4.jsonl.zstd` | `['deepseek-flash']` | `['high']` | `[256000]` | `22` | `0 / 0` | 原生绑定 |
| `dsh -> molten -> qodercli` | 本地回环 HTTP 计量代理 | `['deepseek-flash']` | `['high']` | `[256000]` | `3` | `0 / 0` | **`0` (`50/50`)** |
| `dsh -> molten -> dsh` | `dsh` `session.v4.jsonl.zstd` | `['deepseek-flash']` | `['high']` | `[256000]` | `26` | `0 / 0` | **`0` (`50/50`)** |
| `Qoder -> molten -> Qoder` | 本地回环 HTTP 计量代理 | `['deepseek-flash']` | `['high']` | `[256000]` | `3` | `0 / 0` | **`0` (`50/50`)** |

- **二进制溯源**：`molten` release 提交 `71be44fc`，二进制 SHA-256 前缀 `a0dfc3123aa9`，Turn-1 超时 `480s`，Turn-2 续接超时 `120s`，单题并发 `arm_workers = 2`。

---

## 3. 六臂六维主记分卡与配对统计检验（`N = 50`）

### 3.1 六臂六维总表（`300` 场主实验 + `296` 场 Turn-2 续接）

| 维度 | 指标 | `Qoder native` | `Qoder + molten + dsh` | `Pure dsh` | `dsh -> molten -> qodercli` | `dsh -> molten -> dsh` | `Qoder -> molten -> Qoder` |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **1. 有效性** | Pass@1 解决率 | **44/50 (88.0%)** | **45/50 (90.0%)** | **47/50 (94.0%)** | **46/50 (92.0%)** | **46/50 (92.0%)** | **48/50 (96.0%)** |
| | 95% Wilson 置信区间 | `[76.2%, 94.4%]` | `[78.6%, 95.7%]` | `[83.8%, 97.9%]` | `[81.2%, 96.8%]` | `[81.2%, 96.8%]` | `[86.5%, 98.9%]` |
| | 超时 / 非超时错 / 空补丁 / 未跟踪`.py` | `0 / 1 / 0 / 1` | `1 / 0 / 0 / 1` | `0 / 0 / 0 / 1` | `0 / 0 / 0 / 1` | `0 / 0 / 0 / 1` | `3 / 0 / 0 / 1` |
| | 宏平均 F2P+P2P 用例通过率 | `99.8%` | `99.8%` | `100.0%` | `99.5%` | `99.9%` | `99.6%` |
| **2. 延迟** | 端到端耗时（`T1+T2` 中位 / 均值） | `43.8s / 71.7s` | `62.5s / 110.8s` | `45.0s / 71.5s` | `55.4s / 80.1s` | **`41.5s`** `/ 80.2s` | `70.9s / 128.6s` |
| | Turn-1 耗时（中位 / 均值） | `37.6s / 64.9s` | `57.2s / 104.1s` | `42.2s / 68.7s` | `46.5s / 71.5s` | **`38.2s`** `/ 77.3s` | `61.6s / 119.8s` |
| | 真实 LLM 单步中位（`>=500ms`） | `1.34s` (`API=691`) | `1.51s` (`API=923`) | `1.30s` (`API=746`) | `1.71s` (`API=972`) | **`1.23s`** (`API=877`) | `1.48s` (`API=924`) |
| | `<500ms` 快速事件（重放/同轮并行） | `4` | `489` | `298` | `386` | `432` | `435` |
| | 冷启动首事件 / Turn-2 中位耗时 | `6.23s / 6.76s` | `7.17s / 6.89s` | `2.81s / 2.62s` | `6.76s / 8.33s` | `3.37s / 2.74s` | `9.13s / 9.25s` |
| **3. 轨迹** | 平均步数 / 平均工具调用数 | `13.82 / 12.82` | `26.18 / 25.48` | `21.62 / 20.62` | `24.48 / 23.48` | `24.90 / 23.90` | `25.02 / 24.02` |
| | 工具报错率（报错数 / 总调用） | `7.02%` (`45/641`) | `4.24%` (`54/1274`) | `0.10%` (`1/1031`) | `0.60%` (`7/1174`) | `0.25%` (`3/1195`) | `4.50%` (`54/1201`) |
| **4. 真实 Token** | 首步 `ctx0` 中位数（`tools_def`） | `26,258` (`26`) | **`17,247`** (`30`) | `7,338` (`22`) | `11,983` (`3`) | `9,010` (`26`) | **`15,601`** (`3`) |
| | Turn-1 未命中输入（Uncached） | `1,920,848` | **`1,067,764`** | `923,707` | `1,948,303` | `1,147,662` | `1,570,905` |
| | Turn-1 缓存读取（命中率） | `28.35M` (`93.65%`) | `30.59M` (**`96.63%`**) | `17.82M` (`95.07%`) | `34.14M` (`94.60%`) | `21.43M` (`94.92%`) | `32.29M` (`95.36%`) |
| | **Turn-1 有效输入总计**（`unc+0.1*cr`） | `4,755,498` | **`4,126,401`** | `2,705,685` | `5,362,524` | `3,290,574` | `4,799,667` |
| | **Turn-1 单题有效输入中位数** | `65,396` | **`46,312`** | `32,669` | `72,390` | `45,290` | `73,330` |
| | Turn-1 输出 Token 总计 | `353,769` | `479,163` | `354,477` | `520,798` | `430,737` | `472,645` |
| | API 报错 / 长度截断 / `ephemeral` | `0 / 0 / 0` | `0 / 0 / 0` | `0 / 0 / 0` | `0 / 0 / 37` | `0 / 0 / 37` | `0 / 0 / 0` |
| | **Turn-2 未命中输入（命中率，`n`）** | `175,966` (`92.89%`, 49) | **`10,669` (`99.44%`, 49)** | `9,784` (`99.35%`, 50) | `177,733` (`92.35%`, 50) | **`10,046` (`99.36%`, 50)** | `172,684` (`91.70%`, 47) |
| **5. 控制面** | MCP 反转总次数 / `tool_resume` 中位 | `n/a` | `1,274` / **`3.0 ms`** | `n/a` | `1,174` / **`1.0 ms`** | `1,195` / **`2.0 ms`** | `1,201` / **`3.0 ms`** |
| | Turn-1 入站 HTTP 流量压降 | `n/a` | `278.93 MB -> 1347.5 KB` (**`-99.52%`**) | `n/a` | `143.08 MB -> 774.8 KB` (**`-99.46%`**) | `149.34 MB -> 1042.6 KB` (**`-99.30%`**) | `243.01 MB -> 1021.2 KB` (**`-99.58%`**) |
| | Turn-2 续接前缀瘦身（`n`） | `n/a` | `11.39 MB -> 34.1 KB` (**`-99.70%`**, 49) | `n/a` | `6.80 MB -> 7.2 KB` (**`-99.89%`**, 50) | `6.81 MB -> 7.2 KB` (**`-99.89%`**, 50) | `10.28 MB -> 32.7 KB` (**`-99.68%`**, 47) |
| **6. 主权边界** | 宿主逃逸（已审计） / 联网（暴露） | `原生 / 0 (0)` | **`0 (50/50) / 0 (0)`** | `原生 / 0 (0)` | **`0 (50/50) / 0 (0)`** | **`0 (50/50) / 0 (0)`** | **`0 (50/50) / 0 (0)`** |

### 3.2 九组配对统计显著性检验（`N = 50` 同题配对）

准确率差异采用精确双侧 McNemar 二项检验与 10,000 次配对自助法（Bootstrap，`seed = 42`）95% 置信区间；连续型端到端耗时与有效输入采用双侧配对 Wilcoxon 符号秩检验。

| 配对组合（`A` vs `B`） | 剥离的单一归因因子 | 分歧题（`A胜 / B胜`，同过） | Pass@1 差值（`95% Boot CI`） | McNemar `p` | `A` 更快题数（`Wilcoxon p`） | 有效输入总差值 / `A` 更省题数（`Wilcoxon p`） |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: |
| **`dsh -> molten -> dsh` vs `Pure dsh`** | 精简 CLI 上 `molten` 固定协议开销 | `1 / 2` (`45`) | `-2.0% [-10.0%, +4.0%]` | `1.0000` | `20/50` (`0.3991`) | `+21.6%` / `18/50` (**`0.0329`**) |
| **`Qoder -> molten -> Qoder` vs `Qoder native`** | 全功能端按需 MCP Schema 虚拟化净效应 | `6 / 2` (`42`) | **`+8.0% [-2.0%, +20.0%]`** | `0.2891` | `9/50` (`6.98e-4`) | `+0.9%` / `25/50` (`0.7523`) |
| **`Qoder + molten + dsh` vs `Qoder native`** | 全功能工作区结合有状态 `dsh` 净收益 | `4 / 3` (`41`) | `+2.0% [-8.0%, +12.0%]` | `1.0000` | `17/50` (`9.96e-3`) | **`-13.2%` / `37/50` (`0.0450`)** |
| **`Qoder + molten + dsh` vs `dsh -> molten -> dsh`** | 下游工具与规则目录体量差（固定上游） | `1 / 2` (`44`) | `-2.0% [-10.0%, +4.0%]` | `1.0000` | `11/50` (`3.00e-3`) | `+25.4%` / `14/50` (`9.87e-4`) |
| **`dsh -> molten -> qodercli` vs `Qoder -> molten -> Qoder`** | 上游固定 Qoder 时的下游差 | `0 / 2` (`46`) | `-4.0% [-10.0%, +0.0%]` | `0.5000` | `34/50` (`0.0109`) | `+11.7%` / `22/50` (`0.1261`) |
| **`Qoder + molten + dsh` vs `Pure dsh`** | 全功能 IDE 工作流 vs 独立精简 CLI | `1 / 3` (`44`) | `-4.0% [-12.0%, +4.0%]` | `0.6250` | `9/50` (`7.20e-5`) | `+52.5%` / `10/50` (`4.20e-5`) |
| **`dsh -> molten -> qodercli` vs `Pure dsh`** | 上游实时状态刷新 vs 只追加循环差值 | `2 / 3` (`44`) | `-2.0% [-10.0%, +6.0%]` | `1.0000` | `11/50` (`9.12e-3`) | **`+98.2%` / `3/50` (`< 1e-6`)** |
| **`dsh -> molten -> qodercli` vs `Qoder native`** | 反向交叉 vs 独立全功能端 | `4 / 2` (`42`) | `+4.0% [-6.0%, +14.0%]` | `0.6875` | `14/50` (`5.51e-4`) | `+12.8%` / `24/50` (`0.3234`) |
| **`Qoder native` vs `Pure dsh`** | 全功能定制配置与精简 CLI 的工作点差异 | `1 / 4` (`43`) | `-6.0% [-16.0%, +2.0%]` | `0.3750` | `15/50` (`0.2219`) | **`+75.8%` / `7/50` (`< 1e-6`)** |

---

## 4. 多维科学解读与工程机制剖析

### 4.1 对角线同源消融与“按需 MCP 工具 Schema 虚拟化”效应

整场 300 次实验中最具启发性的发现是：**两端完全使用 Qoder 的 `Qoder -> molten -> Qoder`（`48/50 = 96.0%`）在未借用任何 `dsh` 代码路径的情况下，通过率高于 `Qoder native`（`44/50 = 88.0%`）与跨端组 `Qoder + molten + dsh`（`45/50 = 90.0%`）**：

- **上下文物理机制（`26 -> 3` 按需 MCP 元工具虚拟化）**：为了支撑开箱即用的交互式工程能力，`Qoder native` 首轮默认装载 `26` 个完整工具 JSON Schema、10 个启用插件清单、71 项技能摘要及实时 `<system-reminder>` 状态块，首步中位 `ctx0` 为 `26,258` tokens（入站请求约 `113 KB`）。值得注意的是，Qoder CLI 自身在严格 MCP 模式下原生内置了极高质量的按需元工具架构（`mcp_list`、`mcp_get`、`mcp_call`）。当 `molten` 通过 `--tools ""` 与 `--strict-mcp-config` 驱动上游 `qodercli` 时，下游全部 26 项工具能力依然 100% 可达，而首轮前置暴露给模型的定义收敛为这 **3 个紧凑元工具**，首步 `ctx0` 下降 **`10,657` tokens（`-40.6%`）** 至 `15,601`。
- **轨迹与成本耦合表现**：首轮前置 Schema 体积收敛后，模型在复杂代码库上的探索与回归验证更为充分（平均工具调用 `24.02` 次 vs 原生 `12.82` 次，工具报错率由 `7.02%` 降至 `4.50%`）；同时因首步未命中输入下降 **`-18.2%`**（`1,570,905` vs `1,920,848`），即便步数增加 `1.8x`，总有效输入仍与原生统计持平（`4.80M` vs `4.76M`，`+0.9%`，`25/50` 题更省，`p = 0.7523`）。
- **精简端同源校验（`dsh -> molten -> dsh` vs `Pure dsh`）**：当 Harness 本身已针对精简终端执行高度优化（`Pure dsh` `ctx0 = 7,338`，`22` 个工具）时，`dsh --profile acp` 挂载 `26` 个 MCP 工具（`22` 个客户端工具 + `4` 个内核控制面工具，`ctx0 = 9,010`）。两组通过率统计无差异（`46/50` vs `47/50`，`p = 1.0000`），端到端中位耗时（`41.5 s` vs `45.0 s`）与真实 LLM 单步中位耗时（`1.23 s` vs `1.30 s`）保持无损。

### 4.2 多轮前缀缓存税的正交因子分解（Turn-2“3 对 3”分野）

将 6 臂按 `下游控制面 x 上游推理面` 展开，可直接定位多轮 Token 成本的真实来源：

| 下游控制客户端 | 上游 = 有状态 `dsh` | 上游 = `Qoder CLI` | 固定下游时切换上游的净差值 |
| :--- | :---: | :---: | :---: |
| **原生独立运行（无 `molten`）** | `Pure dsh`: `2.71M` T1 · **`9.8K` T2 未命中 (`99.35%`)** | `Qoder native`: `4.76M` T1 · **`176.0K` T2 未命中 (`92.89%`)** | `+75.8%` T1 `eff_in` · `+18.0x` T2 未命中 |
| **下游 = `dsh`** | `dsh -> molten -> dsh`: `3.29M` T1 · **`10.0K` T2 未命中 (`99.36%`)** | `dsh -> molten -> qodercli`: `5.36M` T1 · **`177.7K` T2 未命中 (`92.35%`)** | **`+63.0%` T1 `eff_in` · `+17.7x` T2 未命中** |
| **下游 = `Qoder`** | `Qoder + molten + dsh`: **`4.13M` T1** · **`10.7K` T2 未命中 (`99.44%`)** | `Qoder -> molten -> Qoder`: `4.80M` T1 · **`172.7K` T2 未命中 (`91.70%`)** | **`+16.3%` T1 `eff_in` · `+16.2x` T2 未命中** |

该矩阵直接导出三条严格定量结论：

1. **多轮缓存未命中 100% 取决于上游推理循环的上下文刷新设计**：全部 3 个 Qoder 上游单元格的 Turn-2 未命中高度收敛在 `172.7K - 177.7K`（对应每次续接刷新约 `3.5K - 3.7K` tokens 的实时环境状态，整体仍保持 `91.70% - 92.89%` 命中率），即便 `molten` 已在 `dsh -> molten -> qodercli` 上把下游入站 HTTP 报文从 `6.80 MB` 压至 `7.2 KB`（`-99.89%`），该特征依然严格跟随上游循环；反之，全部 3 个采用只追加前缀策略的 `dsh` 上游单元格统一稳定在 `9.8K - 10.7K`（单次续接仅 `~200` tokens，命中率 `99.35% - 99.44%`）。
2. **下游全功能工具目录对应固定常数偏移**：固定上游为 `molten + dsh` 时，对比 `Qoder + molten + dsh`（`4.13M`，`ctx0 = 17,247`）与 `dsh -> molten -> dsh`（`3.29M`，`ctx0 = 9,010`），精确测出保留 Qoder 30 工具生态与本地规则所对应的上下文体积差值为 `+25.4%`（`p = 9.87e-4`）。
3. **旁路标题请求（`ephemeral`）零污染隔离**：两条以 `dsh` 为下游的桥接臂均捕获 `37` 次 `dsh` 自动触发的会话标题生成请求，被 `molten` 锚点识别后分流至一次性 `ephemeral` 旁路会话，未污染主分支 `BranchBook` 摘要链。

### 4.3 墙钟耗时与轨迹深度的定量拆解

表面上看，`Qoder + molten + dsh`（中位 `62.5 s` / 均值 `110.8 s`）与 `Qoder -> molten -> Qoder`（中位 `70.9 s` / 均值 `128.6 s`）慢于 `Qoder native`（`43.8 s` / `71.7 s`）。逐层计时排除了“微内核进程间通信拖慢推理”的猜测：

- **单题总 MCP 系统调用开销不足 0.1 秒**：单题 `24 - 25.5` 次工具调用乘以 `1.0 - 3.0 ms` 的 `tool_resume` 中位延迟，整题微内核总线挂起恢复累计仅 **`25 - 76 ms`**（占整题耗时 `< 0.15%`）。
- **单步 LLM 推理速度无退化**：剔除 `<500 ms` 的回放事件与同轮并行调用后，真实 LLM 单步中位耗时为 `1.23 s`（`dsh -> dsh`）、`1.48 s`（`Qoder -> Qoder`）、`1.51 s`（`Qoder + dsh`），与原生 `1.30 s` / `1.34 s` 处于同一水平。
- **耗时增长的真实来源**：其一是轨迹深度翻倍（`25.02 - 26.18` 步 vs 原生 `13.82` 步，含 `32 KiB / 8 KiB` 分页分段读取与多轮回归测试执行）；其二是 `4` 场超过 `480 s` 的长尾试验（`738.9 - 817.3 s`，阻塞式 `stdout.readline()` 等待容器内长耗时测试返回后才触发超时检查），且**这 4 场 `timed_out = True` 的试验在超时前均已完成正确补丁并全部通过官方 `SWE-bench` 判分（`status = resolved`）**。

---

## 5. 分层子集表现与 10 道分歧题逐题法医解剖

### 5.1 按官方代码仓库分层（10 个仓库）

| 官方仓库 | 题数 (`N`) | `Qoder native` | `Qoder + molten + dsh` | `Pure dsh` | `dsh -> molten -> qodercli` | `dsh -> molten -> dsh` | `Qoder -> molten -> Qoder` |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `django/django` | `23` | `20/23` | `20/23` | **`23/23`** | `21/23` | `21/23` | `22/23` |
| `sympy/sympy` | `8` | `7/8` | **`8/8`** | **`8/8`** | **`8/8`** | **`8/8`** | **`8/8`** |
| `sphinx-doc/sphinx` | `4` | **`4/4`** | **`4/4`** | **`4/4`** | `3/4` | **`4/4`** | `3/4` |
| `matplotlib/matplotlib` | `4` | `3/4` | `3/4` | `3/4` | `3/4` | `3/4` | **`4/4`** |
| `scikit-learn/scikit-learn` | `3` | **`3/3`** | **`3/3`** | **`3/3`** | **`3/3`** | **`3/3`** | **`3/3`** |
| `pydata/xarray` | `3` | `2/3` | **`3/3`** | `2/3` | **`3/3`** | **`3/3`** | **`3/3`** |
| `pytest-dev/pytest` | `2` | **`2/2`** | `1/2` | `1/2` | **`2/2`** | `1/2` | **`2/2`** |
| `astropy/astropy` | `1` | **`1/1`** | **`1/1`** | **`1/1`** | **`1/1`** | **`1/1`** | **`1/1`** |
| `psf/requests` | `1` | **`1/1`** | **`1/1`** | **`1/1`** | **`1/1`** | **`1/1`** | **`1/1`** |
| `pylint-dev/pylint` | `1` | **`1/1`** | **`1/1`** | **`1/1`** | **`1/1`** | **`1/1`** | **`1/1`** |

*未跟踪 `.py` 审计说明*：各臂唯一标记的 `1/50` 未跟踪 `.py` 均为 `psf__requests-1142` 官方镜像 `/testbed` 内预置的 `build/lib/requests/*.py` 构建产物，6 臂在该题上均 `RESOLVED`；全部 300 场试验中未发生任何因漏 `git add` 丢失新建源码文件的假阴性。

### 5.2 按官方修复难度与容器架构分层

| 难度分档 / 镜像架构 | 题数 (`N`) | `Qoder native` | `Qoder + molten + dsh` | `Pure dsh` | `dsh -> molten -> qodercli` | `dsh -> molten -> dsh` | `Qoder -> molten -> Qoder` |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `<15 min fix` | `20` | `17/20 (85.0%)` | `16/20 (80.0%)` | `17/20 (85.0%)` | `17/20 (85.0%)` | `17/20 (85.0%)` | **`19/20 (95.0%)`** |
| `15 min - 1 hour` | `27` | `24/27 (88.9%)` | `26/27 (96.3%)` | **`27/27 (100.0%)`** | `26/27 (96.3%)` | `26/27 (96.3%)` | `26/27 (96.3%)` |
| `1-4 hours` | `3` | **`3/3 (100.0%)`** | **`3/3 (100.0%)`** | **`3/3 (100.0%)`** | **`3/3 (100.0%)`** | **`3/3 (100.0%)`** | **`3/3 (100.0%)`** |
| 原生 `arm64` 镜像 | `30` | `28/30 (93.3%)` | `29/30 (96.7%)` | **`30/30 (100.0%)`** | `28/30 (93.3%)` | `29/30 (96.7%)` | `28/30 (93.3%)` |
| 回退 `x86_64` 镜像 | `20` | `16/20 (80.0%)` | `16/20 (80.0%)` | `17/20 (85.0%)` | `18/20 (90.0%)` | `17/20 (85.0%)` | **`20/20 (100.0%)`** |

### 5.3 全部 10 道非全票通过题逐题解剖

50 题中有 40 题为 6 臂全票通过（`6/6`）；其余 10 道存在至少一臂失分的题目完整矩阵如下：

| 题目 ID | 镜像 | 难度 | `Qoder native` | `Qoder + dsh` | `Pure dsh` | `dsh -> qoder` | `dsh -> dsh` | `Qoder -> Qoder` | 失败根因与行为归因 |
| :--- | :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| `matplotlib__matplotlib-23476` | `x86_64` | `<15 min` | FAIL (`0/1`) | FAIL (`0/1`) | FAIL (`0/1`) | FAIL (`0/1`) | FAIL (`0/1`) | **PASS (`1/1`)** | Figure 反序列化 DPI 翻倍边界；仅 `Qoder -> Qoder` 经 40 次工具调用完整复现并闭环 |
| `django__django-13794` | `x86_64` | `<15 min` | FAIL (`2/3`) | FAIL (`2/3`) | **PASS** | FAIL (`2/3`) | **PASS** | **PASS** | 惰性字符串 `add` 过滤器边界，失分三臂均过 `2/3` F2P |
| `django__django-11820` | `arm64` | `<15 min` | **PASS** | FAIL (`1/2`) | **PASS** | FAIL (`1/2`) | FAIL (`1/2`) | FAIL (`1/2`) | `models.E015` `ordering` 中 `__pk` 校验漏掉 1 个子用例 |
| `pytest-dev__pytest-5262` | `x86_64` | `<15 min` | **PASS** | FAIL (`P2P`) | FAIL (`P2P`) | **PASS** | FAIL (`P2P`) | **PASS** | **严格按上游聚类**：3 条 `dsh` 上游臂均过 F2P 但破坏 `BytesWarning` P2P；3 条 Qoder 上游臂全过 |
| `pydata__xarray-6461` | `x86_64` | `<15 min` | FAIL (`0/1`) | **PASS** | FAIL (`0/1`) | **PASS** | **PASS** | **PASS** | **4 条 `molten` 臂全过（`4/4`）**，2 条原生直连基线均失分（`0/2`） |
| `sphinx-doc__sphinx-10614` | `arm64` | `15m - 1h` | **PASS** | **PASS** | **PASS** | FAIL (`0/1`) | **PASS** | FAIL (`0/1`) | 两条 `qodercli` 上游桥接臂在嵌套目录 SVG 相对路径计算上失分 |
| `django__django-13401` | `x86_64` | `15m - 1h` | ERR (`rc=1`) | **PASS** | **PASS** | **PASS** | FAIL (`0/1`) | **PASS** | `Qoder native` 执行 4 次工具后提前退出（`rc=1`），工作区保留未回滚的 `889 KB` 中间补丁 |
| `django__django-16454` | `arm64` | `15m - 1h` | FAIL (`P2P`) | **PASS** | **PASS** | **PASS** | **PASS** | **PASS** | 仅 `Qoder native` 破坏子解析器回归用例，其余 5 臂全过 |
| `sympy__sympy-18211` | `arm64` | `15m - 1h` | FAIL (`0/1`) | **PASS** | **PASS** | **PASS** | **PASS** | **PASS** | 仅 `Qoder native` 未收敛超越方程 `ConditionSet` 回退分支 |
| `django__django-15732` | `x86_64` | `15m - 1h` | **PASS** | FAIL (`0/1`) | **PASS** | **PASS** | **PASS** | **PASS** | 单臂偶发漏处理主键同列 `unique_together` 约束删除 |

---

## 6. 跨套件 564 场真机实测一致性汇总

将本报告的 `300` 场 SWE-bench Verified 六臂实验与先前的 `264` 场 3 轮多语言基准（[SIX_DIM_3RUN_REPORT.md](SIX_DIM_3RUN_REPORT.md)，涵盖 Rust/Go/C/Python/Scheme 的 Aider Polyglot 10 题 + Terminal-Bench 2.1 8 题 + Terminal-Bench Frontier v4 4 道高难系统题）联合比对，核心指标在跨语言、跨代码库规模及跨多轮方差下高度一致：

| 跨套件核验维度 | 多语言 3 轮稳定性套件（`264` 场，Rust/Go/C/Py/Scheme） | 官方 SWE-bench Verified 六臂套件（`300` 场，10 个真实 Python 大仓） |
| :--- | :--- | :--- |
| **通过率与多轮稳定性** | 两条 `molten` 臂并列总 Pass@1 第一（`57/66 = 86.4%`）与严格 3/3 稳定通过率第一（`Pass^3 = 81.8%` vs 原生 `77.3%`）；Tier-1 `48/48 (100%)` | `Qoder -> Qoder` `48/50 (96.0%)`、`dsh -> dsh` `46/50 (92.0%)`、`dsh -> qoder` `46/50 (92.0%)`、`Qoder + dsh` `45/50 (90.0%)` vs `Qoder native` `44/50 (88.0%)` |
| **全功能 IDE 有效输入节省** | **`-34.4%`**（单轮 `1.44M` vs `2.20M`，**`59/66 = 89.4%`** 场次更省） | **`-13.2%` 总计 / `-29.2%` 中位**（`4.13M` vs `4.76M`，**`37/50 = 74.0%`** 题更省，`p = 0.0450`） |
| **二轮续接未命中降幅** | **`-92.3%`**（`5,493` `99.33%` 命中 vs `71,121` `92.82%`） | **`-93.9%`**（`10,669` `99.44%` 命中 vs `175,966` `92.89%`） |
| **线上传输与续接瘦身** | Turn-1 `-99.32% ~ -99.42%`；Turn-2 `-99.68% ~ -99.87%` | Turn-1 `-99.30% ~ -99.58%`；Turn-2 `-99.68% ~ -99.89%` |
| **回环开销与主权审计** | `tool_resume` `1.5 - 3.0 ms`（`1,797` 次反转），**`0` 逃逸** | `tool_resume` `1.0 - 3.0 ms`（`4,844` 次反转），**`200/200` 载荷核验 `0` 逃逸** |

---

## 7. 效度威胁、统计边界与本地复现指南

### 7.1 结论边界声明

1. **Pass@1 统计检验功效与单轮重跑方差边界（`N = 50`）**：在 `~90%` 基线通过率附近，要在 `alpha = 0.05`、`80%` 统计功效下检出 `2 - 8 pp` 的准确率差异，通常需要 `N >= 150 - 250` 道配对题；且正如 Liu & Han（`arXiv:2610.04433`）在 447 题重跑实验中所证实，单轮 `2 - 5 pp` 的 Harness 分差本身处于同一 Harness 重跑的自然轨迹方差带内。因此本矩阵 9 组配对的 `McNemar p >= 0.2891` 严格界定为**无准确率退化（Non-Regression / Parity）**（并配合 [SIX_DIM_3RUN_REPORT.md](SIX_DIM_3RUN_REPORT.md) 中 22 题 x 3 轮的 `Pass^3 = 81.8%` vs `77.3%` 多轮重复指标共同报告），不宣称准确率具有统计显著超越；真正达到 `p < 0.05` 统计显著性的是**有效输入 Token 降幅（`p = 0.0450`）**、精简端固定协议开销（`p = 0.0329`）、反向交叉动态刷新差值（`p < 1e-6`）以及墙钟耗时分布差异。
2. **两种设计定位的配置边界**：`Qoder` 保留了全功能日常工程配置（`ctx0 ~ 26.3K`），而 `dsh` 为精简终端配置（`ctx0 ~ 7.3K`）。`Pure dsh` 与 `Qoder native` 的基线差异反映的是“全功能交互式 IDE 环境”与“精简只追加 CLI 运行时”两类不同设计定位下的工作点权衡，绝非单一维度的框架优劣评判（例如在 [SIX_DIM_3RUN_REPORT.md](SIX_DIM_3RUN_REPORT.md) 的超高难 `Terminal-Bench Frontier v4` 系统题上，`Qoder native` 取得 `3/12 = 25.0%`，体现了丰富工具与工作区感知在探索型任务上的优势）；`molten` 自身的净效应由同源对角线组（`Qoder -> Qoder` 与 `dsh -> dsh`）严格锁定。
3. **`arm64 / x86_64` 混合判分容器说明**：20 道官方缺失 `arm64` 镜像的题目通过 `linux/amd64` 容器模拟执行 `pytest`。由于 Agent 进程与 `molten` 均原生运行在宿主机上，且每题 6 臂严格共用同一镜像，组间横向对比完全无偏，但 `x86_64` 题目的绝对测试容器耗时高于原生 Linux `x86_64` 主机。

### 7.2 一键复现命令

```sh
# 1. 构建 release 版 molten 二进制
cargo build --release --bin molten

# 2. 运行主干 4 臂 SWE-bench Verified 分层切片 [0:50]
python3 benches/swebench_benchmark.py \
  --start 0 --count 50 \
  --arm-workers 2 --timeout-sec 480 \
  --output-dir /tmp/molten-swebench-run

# 3. 探针自检并运行同源恒等控制 2 臂 [0:50]
python3 benches/swebench_identity_arms.py --probe
python3 benches/swebench_identity_arms.py \
  --start 0 --count 50 \
  --arm-workers 2 --timeout-sec 480 \
  --output-dir /tmp/molten-swebench-run

# 4. 合并全部 300 场结果生成 6 臂报告与动态审计 JSON
python3 benches/swebench_identity_arms.py \
  --merge-report --start 0 --count 50 \
  --output-dir /tmp/molten-swebench-run
```

---

## 8. 参考文献

1. Carlos E. Jimenez, John Yang, Alexander Wettig, Shunyu Yao, Kexin Pei, Ofir Press, and Karthik Narasimhan. *SWE-bench: Can Language Models Resolve Real-World GitHub Issues?* ICLR, 2024.
2. Yiming Du, Yuxin Jiang, Tao Yuan, et al. *Lego-RL: Harness-Native Reinforcement Learning for Coding Agents.* [arXiv:2608.17393](https://arxiv.org/abs/2608.17393), Aug 2026.
3. Yangze Liu and Zhongyi Han. *What Does a Harness Buy? Tokens, Mostly.* [arXiv:2610.04433](https://arxiv.org/abs/2610.04433), Nov 2026.
4. Melissa Z. Pan, Shuo Yang, Negar Arabzadeh, Wei-Lin Chiang, Ion Stoica, and Matei Zaharia. *HarnessTax: How Much Does the Harness Matter for Coding Agents?* [arXiv:2612.05657](https://arxiv.org/abs/2612.05657), Dec 2026.
5. MiniMax Team. *MiniMax Code: Harness Engineering for Agent Efficiency.* [arXiv:2612.13801](https://arxiv.org/abs/2612.13801), Dec 2026.
6. Ruoling Qi, Yirui Liu, Xuaner Wu, Zimo Zhang, Yuxin Jin, Jiawei Shao, and Yin Chen. *Just Redefine the Portal: Freeing Agent Context Management from Prefix-Cache Awareness.* [arXiv:2612.19499](https://arxiv.org/abs/2612.19499), Dec 2026.
