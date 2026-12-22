# Molten 基准评测总览与拓扑选型指南（公众阅读版）

[English](BENCHMARK_OVERVIEW.md) | **简体中文** | [6 臂完整技术报告](../benches/results/SWEBENCH_6ARM_TECHNICAL_REPORT.zh-CN.md) | [3 轮多套件报告](../benches/results/SIX_DIM_3RUN_REPORT.md)

![SWE-bench Verified 官方真题六臂正交消融实测](../assets/readme/swebench-6arm-ablation.zh-CN.png)

## 1. 系统背景、评估边界与“2x2 + 2xPure”六臂实验设计

### 参测系统背景说明

当前主流 AI 研发编码 Harness 围绕两类互补的工程设计哲学演进：

- **全功能集成开发 Harness（`Qoder CLI 1.1.112`）**：面向真实大型工程的日常交互式研发构建，提供工作区语义索引、跨会话长期记忆、工程规则库（Rules）、丰富插件体系、可扩展技能库（Skills）、人工 Diff 审批闭环，并内置了按需 MCP 元工具路由（`mcp_list`、`mcp_get`、`mcp_call`）。实时工作区感知与丰富扩展生态自然对应更大的首轮提示词包络与每轮动态环境刷新。
- **精简有状态终端运行时（`DeepSeek Harness` / `dsh`）**：与底层推理模型深度协同设计，聚焦紧凑工具表面、严格的只追加（Append-Only）多轮前缀不变性（前缀缓存命中率稳定在 `>99.3%`）及低延迟原生 ACP（`--profile acp`）/ Headless 执行循环。
- **本地分平面控制微内核（`molten`，已发布 v0.1 二进制）**：`< 10 MB` 的本地 Rust 守护进程（`:8319`），向下兼容标准 OpenAI / Anthropic HTTP 客户端，向上连接官方 ACP / CLI 有状态运行时，通过本地 stdio MCP（`tool_suspend` / `tool_resume`）将工具调用交回下游沙箱，并凭 `BranchBook v=2` 前缀摘要链消除多轮 HTTP 重复传输。

> **评估职责边界**：本文与 **[6 臂完整技术报告](../benches/results/SWEBENCH_6ARM_TECHNICAL_REPORT.zh-CN.md)** 严格限定于评测**已发布单机版 `molten` v0.1 内核的任务效果与系统效率**，不对任何超出 564 场本地实测范围的远期架构愿景做背书或外推。

### 2026 年底业界背景：打破“单体 `HarnessTax` 二选一困境”

近期多项大规模实证研究——包括 UC Berkeley Sky Lab 与 Arena 的 *HarnessTax*（[arXiv:2612.05657](https://arxiv.org/abs/2612.05657)）、Liu & Han 的 *What Does a Harness Buy? Tokens, Mostly*（[arXiv:2610.04433](https://arxiv.org/abs/2610.04433)）以及 *MiniMax Code: Harness Engineering for Agent Efficiency*（[arXiv:2612.13801](https://arxiv.org/abs/2612.13801)）——已确立了一项清晰共识：固定底层模型时，极简 CLI 循环与全功能 IDE Harness 的解决率通常收敛在 `2 - 5 pp` 以内，但全功能 Harness 的 Token 账单往往高出 `1.6x - 3.0x`（即 `HarnessTax`）；与此同时，依赖改造服务端推理引擎（如 SGLang 双色基数树 *Portal*，[arXiv:2612.19499](https://arxiv.org/abs/2612.19499)）的方案无法直接用于闭源商业 API 或官方订阅态 CLI。

由于既有评测均将 Harness 视为不可拆分的黑盒单体，开发者看似被迫在**人类注意力与团队杠杆效率**（留在全功能 IDE 中使用 Diff 审批、项目规则库、插件与技能）与 **Token / 前缀缓存效率**（退回仅 4 个工具的极简终端循环）之间二选一。`molten` 验证了第三条工程路径：在**不改服务端引擎、不改客户端二进制源码**的前提下，通过 `1 - 3 ms` 官方 `ACP + stdio MCP` 控制流反转，将**下游交互控制面（`h_down`）与上游有状态缓存推理面（`h_up`）正交解耦组合**。

### 为什么需要六臂实验来排除混淆变量

常规 Agent 控制面评测大多只对比两组（`客户端 A 直连` vs `客户端 A + 控制面 + 运行时 B`）。这种双组设计存在归因盲区：当准确率或 Token 成本变化时，读者无法区分该变化来自**控制平面的正交解耦**，还是来自**上游切换到了另一套优秀的 Harness**。

为公平、严谨地拆解归因，并遵循 Liu & Han（`arXiv:2610.04433`）关于多轮重跑（Rerun）的评测方法学建议，我们在严格锁定同一底层模型（**DeepSeek-Flash / DeepSeek-V4.1-Flash**，`reasoning_effort = high`，`max_tokens = 256000`，`context_window = 1048576`，直连 `api.deepseek.com`，全链路物理禁用联网工具）的前提下，对 `molten`（提交 `71be44fc`）完成了跨两大套件共 **564 场真机 Agent 实测**：

1. **官方 `SWE-bench/SWE-bench_Verified` 六臂正交消融矩阵（`N = 50` 分层抽样真题 x `6` 臂 = `300` 场主实验 + `296` 场二轮续接）**：
   - **2x 原生独立基线**：`Qoder native`（全功能日常配置：规则库、10 个启用插件、71 项技能与记忆）与 `Pure dsh`（精简有状态 CLI 运行时）。
   - **2x 同源恒等控制组（对角线，零 Harness 切换）**：`Qoder -> molten -> Qoder` 与 `dsh -> molten -> dsh`——两端完全固定同一套 Harness，单独剥离 `molten` 内核自身的净效应与净开销。
   - **2x 跨端互补交叉组（反对角线）**：`Qoder + molten + dsh` 与 `dsh -> molten -> qodercli`——检验全功能客户端与精简有状态运行时双向组合的成本与缓存归因。
2. **多语言 3 轮稳定性套件（`22` 题 x `4` 臂 x `3` 轮 = `264` 场主实验 + `240` 场二轮续接）**：
   - 覆盖 **Aider Polyglot**（10 道 Rust/Go/Python 题）、**Terminal-Bench 2.1**（6 道常规 + 2 道高难题）与 **Terminal-Bench Frontier v4**（4 道官方 Docker 多子项判分系统题）。

```mermaid
flowchart LR
  subgraph Pure["2x 原生独立基线"]
    QN["Qoder native<br/>44/50 (88.0%) · 4.76M eff_in"]
    DP["Pure dsh<br/>47/50 (94.0%) · 2.71M eff_in"]
  end

  subgraph Identity["2x 同源恒等消融（零 Harness 切换）"]
    QMQ["Qoder -> molten -> Qoder<br/>48/50 (96.0%) · ctx0 -40.6%"]
    DMD["dsh -> molten -> dsh<br/>46/50 (92.0%) · 单步中位 1.23s"]
  end

  subgraph Cross["2x 跨端正交组合"]
    QMD["Qoder + molten + dsh<br/>45/50 (90.0%) · eff_in -13.2% (p=0.045)"]
    DMQ["dsh -> molten -> qodercli<br/>46/50 (92.0%) · T2 未命中 177.7K"]
  end

  QN -->|"外部零侵入 MCP 工具按需虚拟化"| QMQ
  DP -->|"剥离微内核固定协议开销"| DMD
  QN -->|"全功能端交互生态 + 只追加热缓存"| QMD
  DP -->|"反向证实缓存特征跟随上游循环"| DMQ
```

---

## 2. 实验数据回答的四个核心工程问题

### 问题一：插入 `molten` 会不会损失准确率？优势是不是只靠借用 `dsh`？

**都不会。** 在两端完全锁定 Qoder、不切换至 `dsh` 的 `Qoder -> molten -> Qoder` 同源组中，Pass@1 达到全场最高的 **48/50 (96.0%)**（`95% Wilson CI [86.5%, 98.9%]`），高于 `Qoder native` 的 **44/50 (88.0%)**（`+8.0 pp`，分歧题 `6` 胜 `2` 负；复杂 `x86_64` 环境 **20/20 全过**，且是全 6 臂中唯一解出 `matplotlib__matplotlib-23476` 的拓扑）。在两端锁定 `dsh` 的 `dsh -> molten -> dsh` 同源组中，Pass@1 为 **46/50 (92.0%)** vs `Pure dsh` **47/50 (94.0%)**（分歧题仅 `1` vs `2`，精确 McNemar `p = 1.0000`）。在 264 场 3 轮稳定性评测中，两条 `molten` 臂同样并列综合 Pass@1 第一（**57/66 = 86.4%**）与严格 3/3 零波动通过率第一（**`Pass^3` = 18/22 = 81.8%** vs 原生 `77.3%`）。

**同源 `Qoder -> molten -> Qoder` 不换端实现提分的协同机制**：两套独立原生基线开箱均表现优异（`Pure dsh` `47/50 = 94.0%`，`Qoder native` `44/50 = 88.0%`）。为支撑全功能交互式研发，`Qoder native` 首步默认装载 `26` 个完整工具定义、插件目录与实时 `<system-reminder>` 状态块（首步 `ctx0 = 26,258` tokens）。当 `molten` 以严格 MCP 模式（`--tools ""`）驱动上游 `qodercli` 时，直接激活了 Qoder CLI 自身内置的 `3` 个按需 MCP 元工具接口（`mcp_list`、`mcp_get`、`mcp_call`），首步 `ctx0` 缩减 **`-40.6%`**（`15,601` tokens），在保留下游全部工具按需可达的同时降低了首轮前置上下文体积。

### 问题二：真实 API Token 与费用节省来自哪里？

按 DeepSeek 官方前缀缓存计费权重（`effective_input = uncached_input + 0.1 * cache_read`）计量：

- **全功能 IDE 互补省费（`Qoder + molten + dsh` vs `Qoder native`）**：50 题总有效输入下降 **`-13.2%`**（`4.13M` vs `4.76M`），**单题中位有效输入下降 `-29.2%`**（`46.3K` vs `65.4K`），在 **37/50 题（`74%`）** 上成本更低，配对 Wilcoxon 检验达统计显著（**`p = 0.0450`**）；在 3 轮 Polyglot + Terminal-Bench 套件上有效输入更下降 **`-34.4%`**（`59/66` 场更省）。
- **二轮续接缓存行为的“3 对 3”因果归因**：
  - 凡是**上游推理循环为 Qoder** 的三组（`Qoder native`、`dsh -> molten -> qodercli`、`Qoder -> molten -> Qoder`），Turn-2 续接产生 **`172.7K - 177.7K` 未命中输入**（对应每轮约 `3.5K` 的实时工作区状态刷新设计，整体仍保持 `91.70% - 92.89%` 缓存命中率）。
  - 凡是**上游推理循环为只追加有状态 `dsh`** 的三组（`Pure dsh`、`Qoder + molten + dsh`、`dsh -> molten -> dsh`），Turn-2 续接仅产生 **`9.8K - 10.7K` 未命中输入**（**续接未命中减少 `-93.9%`**，**缓存命中率稳定在 `99.35% - 99.44%`**）。
  - 这一整齐的 3 对 3 分野证明：多轮前缀缓存行为严格取决于上游运行时的上下文刷新策略，`molten` 使开发者能够将全功能 IDE 的本地交互生态与只追加运行时的 `99.44%` 缓存命中率自由组合。

### 问题三：`molten` 微内核自身的带宽、延迟与安全边界表现如何？

跨越全部 **4 条 `molten` 臂**（**200** 场 SWE-bench 会话、**4,844** 次真实 MCP 系统调用反转）：

| 微内核架构不变量 | 四条 `molten` 臂实测区间 | 工程含义 |
| :--- | :---: | :--- |
| **Turn-1 入站 HTTP 载荷压降** | **`-99.30%` ~ `-99.58%`**（`814.36 MB -> 4.19 MB`） | 剥离每步无状态全量重传与易变提醒块 |
| **Turn-2 续接前缀增量瘦身** | **`-99.68%` ~ `-99.89%`**（`35.28 MB -> 81.2 KB`） | `BranchBook v=2` 摘要链命中热会话仅发百字节增量 |
| **回环 `tool_resume` 中位延迟** | **`1.0 ms` ~ `3.0 ms`** | 不足单步 LLM 推理耗时（`1.23 - 1.71 s`）的 `0.25%` |
| **上游宿主沙箱逃逸次数** | **`0 / 200` 场已审计会话**（`100%` 载荷核验） | 上游工具列表被物理限制在 `mcp__local_mcp__*` 或 `mcp_*` |
| **离线防泄露完整性** | **`0 / 300` 场联网暴露或调用** | 请求头级核验 `WebSearch`、`WebFetch`、`ImageSearch`、`tool-web` 全部剔除 |

### 问题四：客观存在的工程代价与统计边界是什么？

1. **重客户端侧的墙钟耗时与验证深度权衡**：在轻量端 `dsh -> molten -> dsh` 上，端到端中位耗时（`41.5 s`）与单步中位耗时（`1.23 s`）均略快于 `Pure dsh`（`45.0 s` / `1.30 s`）；但在 Qoder 相关组（`Qoder + molten + dsh` 中位 `62.5 s`、`Qoder -> molten -> Qoder` 中位 `70.9 s` vs `Qoder native` `43.8 s`），端到端耗时上升。分解轨迹可见，单次 MCP 恢复仅 `1-3 ms`，额外耗时主要来自更充分的测试与分段读取轨迹（平均工具调用 `24.0 - 25.5` 次 vs 原生 `12.8` 次）。
2. **极简 CLI 上的微内核固定 Token 税**：在两端均为极简 `dsh` 的 `dsh -> molten -> dsh` 中，有效输入较 `Pure dsh` 增加 **`+21.6%`**（`3.29M` vs `2.71M`，`p = 0.0329`），对应 4 个内核控制面工具带来的 `+1.67K` `ctx0`、`37` 次 `ephemeral` 标题旁路调用及 `+3.3` 平均步数——这是物理隔离凭据与宿主执行权限的显式成本。
3. **`N = 50` 样本下的统计口径**：各臂在 `88.0% - 96.0%` 之间的 Pass@1 差异均落在重叠的 95% Wilson 置信区间内（`McNemar p >= 0.2891`），科学结论应表述为**控制流反转不引入准确率退化**；达到统计显著性（`p < 0.05`）的是有效输入节省（`-13.2%`，`p = 0.0450`）与耗时分布差异。

---

## 3. 六臂核心指标速查表（`SWE-bench Verified`，`N = 50`）

| 指标 | `Qoder native` | `Qoder + molten + dsh` | `Pure dsh` | `dsh -> molten -> qodercli` | `dsh -> molten -> dsh` | `Qoder -> molten -> Qoder` |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **实验角色** | 原生基线 | 跨端解耦 | 原生基线 | 反向交叉 | 同源控制 | 同源控制 |
| **Pass@1 通过率** | 44/50 (88.0%) | **45/50 (90.0%)** | 47/50 (94.0%) | 46/50 (92.0%) | **46/50 (92.0%)** | **48/50 (96.0%)** |
| **端到端耗时（中位 / 均值）** | 43.8s / 71.7s | 62.5s / 110.8s | 45.0s / 71.5s | 55.4s / 80.1s | **41.5s** / 80.2s | 70.9s / 128.6s |
| **真实 LLM 单步中位** | 1.34s | 1.51s | 1.30s | 1.71s | **1.23s** | 1.48s |
| **首步 `ctx0`（`tools_def`）** | 26,258 (26) | **17,247 (30)** | 7,338 (22) | 11,983 (3) | 9,010 (26) | **15,601 (3)** |
| **Turn-1 `eff_in` 总计（中位）** | 4.76M (65.4K) | **4.13M (46.3K)** | 2.71M (32.7K) | 5.36M (72.4K) | 3.29M (45.3K) | 4.80M (73.3K) |
| **Turn-2 未命中（命中率）** | 176.0K (92.9%) | **10.7K (99.4%)** | 9.8K (99.4%) | 177.7K (92.4%) | **10.0K (99.4%)** | 172.7K (91.7%) |
| **MCP 反转数 / `tool_resume`** | n/a | 1,274 / **3.0 ms** | n/a | 1,174 / **1.0 ms** | 1,195 / **2.0 ms** | 1,201 / **3.0 ms** |
| **宿主逃逸（已审计场次）** | 原生绑定 | **0 (50/50)** | 原生绑定 | **0 (50/50)** | **0 (50/50)** | **0 (50/50)** |

---

## 4. 面向生产的场景与拓扑选型建议

```mermaid
flowchart TD
  Start["选择部署拓扑"] --> Q1{"日常主力是否为全功能 IDE / CLI<br/>（Qoder、Claude Code、Codex）<br/>且依赖本地规则与 Diff 审批？"}
  Q1 -->|"是：兼顾全功能交互与多轮前缀缓存效率"| S1["场景 1：全功能 IDE -> molten -> dsh / agy acp<br/>单题中位 eff_in -29.2% · 二轮未命中 -93.9% · 0 逃逸"]
  Q1 -->|"是：不换厂商运行时攻坚复杂老仓"| S2["场景 2：客户端 -> molten -> 同源客户端 (--tools '')<br/>26 -> 3 MCP 元工具 · ctx0 -40.6% · Pass@1 96.0%"]
  Q1 -->|"否：终端 CLI 或自动化流水线"| Q2{"是否需要零凭据容器/远端沙箱、<br/>Orca 并行工作树或多厂商配额热切？"}
  Q2 -->|"是：物理隔离密钥与宿主 Shell"| S3["场景 3 & 4：dsh -> molten -> dsh + 双槽位共驻<br/>41.5s 中位耗时 · 0 逃逸 · backend-switch 热迁移"]
  Q2 -->|"否：单机一次性本地脚本"| S0["直连基线：直接运行 Pure dsh<br/>原始 Token 占用最低（较桥接省 21.6%）"]
```

| 推荐应用场景 | 对应拓扑配置 | 核心实测收益 | 需纳入预算的取舍 |
| :--- | :--- | :--- | :--- |
| **1. 日常全功能 IDE 多轮主力开发** | `Qoder / Claude Code -> molten -> dsh --profile acp`（或 `agy acp`） | 100% 保留 IDE 审批流、自定义规则与技能，单题中位有效输入降 **`-29.2%`**（多语言套件降 `-34.4%`），二轮未命中降 **`-93.9%`**。 | 因验证步数更深（均值 `25.5` 次工具调用），中位耗时由 `43.8 s` 升至 `62.5 s`。 |
| **2. 复杂遗留仓库疑难 Bug 攻坚（同厂商）** | `Qoder -> molten -> Qoder`（或 `claude-code` 驱动开启 `disable_native_tools = true`） | 将 26+ 插件与工具定义折叠为 3 个 MCP 元工具（`ctx0` **`-40.6%`**），不换运行时取得 **`48/50 (96.0%)`** 通过率（`x86_64` `20/20`）。 | Token 总量与原生持平（`+0.9%`）；中位耗时升至 `70.9 s`。 |
| **3. 零凭据容器 / 远端沙箱与 Orca 多工作树** | `dsh / Orca 工作树 -> molten -> dsh --profile acp` | 边缘容器与远端主机零 API Key 落盘、拒绝 `--yolo` 越权改盘（**`0 / 200`** 逃逸），同时保持 **`41.5 s`** 中位耗时与 **`1.23 s`** 单步响应。 | 较无隔离的 `Pure dsh` 增加 `+21.6%` 有效输入开销。 |
| **4. 异构多运行时共驻与配额防断电接力** | 单端口同时启用 `[acp]`（`agy`）+ `[dsh]`（`deepseek-flash` / `deepseek-v4-pro`） | 同一 `X-Session-Id` 下从架构规划模型平滑热切至高频实现模型（`why = "backend-switch"`），缺凭据 `~100 ms` 返回 HTTP `424`。 | 发生跨后端热切换的当轮执行一次规范化历史迁移。 |
| **5. 直连适用边界（无需引入 `molten` 的情形）** | `Pure dsh` 独立运行 | 单机本地脚本、无需 IDE 权限沙箱、无需跨端挂接或配额热切时，原生直连拥有最低原始 Token 消耗（50 题 `2.71M`）。 | 无跨客户端解耦、无同会话跨厂商热迁移、无进程级工具总线隔离。 |

如需查阅完整的配对统计检验矩阵、10 个仓库与 3 档难度的分层拆解、全部 10 道非全票通过题的逐题失败归因及本地复现命令，请阅读 **[6 臂完整技术报告](../benches/results/SWEBENCH_6ARM_TECHNICAL_REPORT.zh-CN.md)** 与脱敏聚合数据集 **[benches/results/swebench-6arm-summary.json](../benches/results/swebench-6arm-summary.json)**。
