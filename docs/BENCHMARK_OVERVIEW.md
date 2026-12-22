# Molten Benchmark Overview & Scenario Guide (Public Edition)

**English** | [简体中文](BENCHMARK_OVERVIEW.zh-CN.md) | [Full 6-Arm Technical Report](../benches/results/SWEBENCH_6ARM_TECHNICAL_REPORT.md) | [3-Run Multi-Suite Report](../benches/results/SIX_DIM_3RUN_REPORT.md)

![Official SWE-bench Verified 6-Arm Factorial Ablation](../assets/readme/swebench-6arm-ablation.png)

## 1. Background, Scope & Why Six Arms Are Required

### System Background

Modern AI coding harnesses are engineered around two distinct, complementary design philosophies:

- **Full-Featured Interactive Engineering Harnesses (`Qoder CLI 1.1.112`)**: Built to support full-lifecycle workspace workflows — semantic indexing, persistent cross-session memory, custom project rules, active plugin ecosystems, extensible skill libraries, human-in-the-loop diff approvals, and built-in lazy MCP meta-tool routing (`mcp_list`, `mcp_get`, `mcp_call`). Rich workspace awareness naturally carries a larger initial context envelope and per-turn live state refreshes.
- **Streamlined Stateful Terminal Harnesses (`DeepSeek Harness` / `dsh`)**: Co-designed tightly with the underlying model around a compact tool catalog, strict append-only multi-turn prefix invariance (`>99.3%` prefix-cache hit rates), and rapid native ACP (`--profile acp`) / headless execution loops.
- **Local Split-Plane Microkernel (`molten`, shipped v0.1 binary)**: A `< 10 MB` local Rust daemon (`:8319`) connecting OpenAI/Anthropic-compatible downstream clients with stateful upstream ACP/CLI runtimes, routing tool execution back to the downstream client sandbox via loopback stdio MCP (`tool_suspend` / `tool_resume`) and deduplicating multi-turn HTTP payloads via `BranchBook v=2` prefix digests.

> **Evaluation Scope**: Both this overview and the [Full 6-Arm Technical Report](../benches/results/SWEBENCH_6ARM_TECHNICAL_REPORT.md) evaluate **strictly the task effectiveness and systems efficiency of the shipped local `molten` v0.1 kernel**, and make zero claims regarding `molten`'s broader long-term roadmap beyond what the 564 audited local trials directly measure.

### Industry Context (Late 2026): Breaking the Monolithic `HarnessTax` Tradeoff

Recent cross-harness studies — including UC Berkeley Sky Lab & Arena's *HarnessTax* ([arXiv:2612.05657](https://arxiv.org/abs/2612.05657)), Liu & Han's *What Does a Harness Buy? Tokens, Mostly* ([arXiv:2610.04433](https://arxiv.org/abs/2610.04433)), and *MiniMax Code: Harness Engineering for Agent Efficiency* ([arXiv:2612.13801](https://arxiv.org/abs/2612.13801)) — established a clear industry consensus: for a fixed model, minimalist CLI loops and full-featured IDE harnesses achieve comparable pass rates (`within 2 - 5 pp`), yet full-featured harnesses cost `1.6x - 3.0x` more in tokens ("harness tax"). Meanwhile, server-side KV-cache modifications such as *Portal* ([arXiv:2612.19499](https://arxiv.org/abs/2612.19499)) cannot be deployed by teams calling closed commercial APIs or official subscription CLIs.

Because prior studies treat an agent harness as an **indivisible monolith**, developers appear forced to choose between **Human Attention & Team Leverage Efficiency** (staying in a full-featured IDE with diff review, rules, plugins, and skills) and **Token & Prefix-Cache Efficiency** (dropping to a bare 4-tool terminal loop). `molten` tests a third path: **orthogonally disaggregating the downstream workspace control plane (`h_down`) from the upstream stateful cache/reasoning loop (`h_up`) across unmodified production binaries** over `1 - 3 ms` official ACP + stdio MCP syscall inversion.

### Why Six Arms Eliminate the "Borrowed Harness" Confounder

Most agent proxy evaluations compare only two configurations (`Client A` vs. `Client A + Proxy + Runtime B`). That design leaves a central methodological gap: when accuracy or token cost changes, readers cannot tell whether the effect comes from the **control-plane disaggregation** or simply from **delegating reasoning to Runtime B**.

To resolve that question fairly — and following Liu & Han's (`arXiv:2610.04433`) multi-run repetition discipline — `molten` (`commit 71be44fc`) was evaluated across **564 live agent trials** spanning two complementary suites under the exact same base model (**DeepSeek-Flash / DeepSeek-V4.1-Flash**, `reasoning_effort = high`, `max_tokens = 256000`, `context_window = 1048576`, direct `api.deepseek.com` endpoint, zero web tools):

1. **Official `SWE-bench/SWE-bench_Verified` 6-Arm Factorial Matrix (`N = 50` stratified tasks x `6` arms = `300` full trials + `296` Turn-2 continuations)**:
   - **2x Standalone Native Baselines**: `Qoder native` (full daily IDE configuration: rules, 10 plugins, 71 skills, memory) and `Pure dsh` (streamlined stateful CLI runtime).
   - **2x Same-Harness Identity Controls (Diagonal)**: `Qoder -> molten -> Qoder` and `dsh -> molten -> dsh` — identical harness on both ends to isolate pure `molten` mechanics with zero harness swap.
   - **2x Cross-Harness Topologies (Off-Diagonal)**: `Qoder + molten + dsh` and `dsh -> molten -> qodercli` — bidirectional composition across full-featured and streamlined harnesses.
2. **Multi-Language 3-Run Stability Suite (`22` tasks x `4` arms x `3` runs = `264` trials + `240` continuations)**:
   - **Aider Polyglot** (10 Rust/Go/Python tasks), **Terminal-Bench 2.1** (6 standard + 2 hard tasks), and **Terminal-Bench Frontier v4** (4 Docker-verified multi-test systems tasks).

```mermaid
flowchart LR
  subgraph Pure["2x Direct Baselines"]
    QN["Qoder native<br/>44/50 (88.0%) · 4.76M eff_in"]
    DP["Pure dsh<br/>47/50 (94.0%) · 2.71M eff_in"]
  end

  subgraph Identity["2x Same-Harness Identity Controls (Zero Harness Swap)"]
    QMQ["Qoder -> molten -> Qoder<br/>48/50 (96.0%) · ctx0 -40.6%"]
    DMD["dsh -> molten -> dsh<br/>46/50 (92.0%) · 1.23s step med"]
  end

  subgraph Cross["2x Cross-Harness Disaggregation"]
    QMD["Qoder + molten + dsh<br/>45/50 (90.0%) · eff_in -13.2% (p=0.045)"]
    DMQ["dsh -> molten -> qodercli<br/>46/50 (92.0%) · T2 miss 177.7K"]
  end

  QN -->|"Zero-rewrite lazy MCP schema projection"| QMQ
  DP -->|"Isolates pure molten protocol overhead"| DMD
  QN -->|"Full IDE UX + append-only stateful cache"| QMD
  DP -->|"Confirms cache profile follows upstream loop"| DMQ
```

---

## 2. Four Core Questions Answered by the Data

### Question 1: Does inserting `molten` degrade coding accuracy, or only work by borrowing `dsh`?

**Neither.** Holding Qoder constant on both ends (`Qoder -> molten -> Qoder`), Pass@1 reached **48/50 (96.0%)** (`95% Wilson CI [86.5%, 98.9%]`) compared to **44/50 (88.0%)** on `Qoder native` (`+8.0 pp`, `6` wins vs. `2` losses; `20/20` on complex `x86_64` environments, and the only topology across all 6 arms to resolve `matplotlib__matplotlib-23476`). Holding `dsh` constant on both ends (`dsh -> molten -> dsh`), Pass@1 reached **46/50 (92.0%)** vs. **47/50 (94.0%)** on `Pure dsh` (`1` vs. `2` discordant tasks, exact McNemar `p = 1.0000`). Across the 3-run 264-trial suite, both `molten` arms tied for highest pooled Pass@1 (**57/66 = 86.4%**) and strict 3/3 consistency (**`Pass^3` = 18/22 = 81.8%** vs. `77.3%` native).

**Why `Qoder -> molten -> Qoder` improved without changing the harness**: Out of the box, both standalone baselines already perform strongly (`Pure dsh` `47/50 = 94.0%`; `Qoder native` `44/50 = 88.0%`). To support rich interactive IDE workflows, `Qoder native` eagerly loads `26` full tool schemas, plugin manifests, and live `<system-reminder>` blocks in Turn 1 (`ctx0 = 26,258` tokens). When `molten` runs upstream `qodercli` in strict MCP mode (`--tools ""`), it activates Qoder CLI's own built-in 3-tool lazy MCP meta-interface (`mcp_list`, `mcp_get`, `mcp_call`), shrinking upfront `ctx0` by **`-40.6%`** (`15,601` tokens) while keeping every downstream IDE tool reachable on demand.

### Question 2: Where do real API token savings come from?

Using standard DeepSeek prefix-cache pricing weight (`effective_input = uncached_input + 0.1 * cache_read`):

- **Full-Featured IDE Cost Reduction (`Qoder + molten + dsh` vs. `Qoder native`)**: Effective input dropped **`-13.2%` overall** (`4.13M` vs. `4.76M`) and **`-29.2%` per-task median** (`46.3K` vs. `65.4K`), lowering cost on **37 of 50 tasks (`74%`, paired Wilcoxon `p = 0.0450`)** — and by **`-34.4%`** (`59/66` trials cheaper) on the 3-run Polyglot + Terminal-Bench suite.
- **3-vs-3 Causal Proof on Turn-2 Cache Economics**:
  - Whenever **Qoder** ran as the upstream loop (`Qoder native`, `dsh -> molten -> qodercli`, `Qoder -> molten -> Qoder`), Turn-2 continuation recorded **`172.7K - 177.7K` uncached tokens** (`91.70% - 92.89%` cache hit, reflecting `~3.5K` tokens/turn of live workspace state refreshes).
  - Whenever **append-only stateful `dsh`** ran as the upstream loop (`Pure dsh`, `Qoder + molten + dsh`, `dsh -> molten -> dsh`), Turn-2 continuation recorded only **`9.8K - 10.7K` uncached tokens** (**`-93.9%` fewer uncached tokens**, **`99.35% - 99.44%` cache hit**).
  - This 3-vs-3 split demonstrates that multi-turn prefix-cache behavior follows the upstream loop's context refresh design rather than the downstream UI or `molten`.

### Question 3: What is `molten`'s own wire, latency, and security footprint?

Across all **4 `molten` arms** (**200** SWE-bench sessions and **4,844** live MCP tool inversions):

| Microkernel Invariant | Measured Range Across All 4 `molten` Arms | Operational Meaning |
| :--- | :---: | :--- |
| **Turn-1 Inbound HTTP Compression** | **`-99.30%` to `-99.58%`** (`814.36 MB -> 4.19 MB`) | Strips repeated stateless history & volatile reminder payloads |
| **Turn-2 Continuation Prefix Diet** | **`-99.68%` to `-99.89%`** (`35.28 MB -> 81.2 KB`) | `BranchBook v=2` digest match transmits only incremental deltas |
| **Loopback `tool_resume` Median** | **`1.0 ms` to `3.0 ms`** | Under `0.25%` of a `1.23 - 1.71 s` real LLM reasoning step |
| **Upstream Host Sandbox Escapes** | **`0 / 200` audited sessions** (`100%` verified) | Upstream tool manifests restricted to `mcp__local_mcp__*` / `mcp_*` |
| **Offline Benchmark Integrity** | **`0 / 300` web exposures or calls** | Payload-verified removal of `WebSearch`, `WebFetch`, `ImageSearch`, `tool-web` |

### Question 4: What are the honest tradeoffs?

1. **Wall-Clock Duration vs. Verification Depth on Heavy Clients**: While `dsh -> molten -> dsh` achieved a slightly faster median E2E time than `Pure dsh` (`41.5 s` vs. `45.0 s`, real LLM step median `1.23 s` vs. `1.30 s`), `Qoder + molten + dsh` (`62.5 s` median / `110.8 s` mean) and `Qoder -> molten -> Qoder` (`70.9 s` median / `128.6 s` mean) ran longer than `Qoder native` (`43.8 s` / `71.7 s`). Per-step syscall overhead is only `1-3 ms`; the extra wall time comes from deeper trajectories (`24.0 - 25.5` tool calls vs. `12.8`) and `32 KiB / 8 KiB` paged reads.
2. **Pure Microkernel Token Tax on Minimal CLIs**: Inserting `molten` between two already-lean `dsh` processes (`dsh -> molten -> dsh` vs. `Pure dsh`) adds **`+21.6%` effective input** (`3.29M` vs. `2.71M`, `p = 0.0329`), reflecting `+1.67K` `ctx0` for the 4 kernel MCP tools, `37` `ephemeral` title side-calls, and `+3.3` average steps.
3. **Statistical Resolution at `N = 50`**: All pairwise Pass@1 differences between `88.0%` and `96.0%` sit within overlapping 95% Wilson intervals (`McNemar p >= 0.2891`), demonstrating **non-regression across topologies** rather than statistically significant accuracy superiority at `N = 50`; token savings (`-13.2%`, `p = 0.0450`) and E2E latency differences are statistically significant.

---

## 3. Concise 6-Arm Scorecard (`SWE-bench Verified`, `N = 50`)

| Metric | `Qoder native` | `Qoder + molten + dsh` | `Pure dsh` | `dsh -> molten -> qodercli` | `dsh -> molten -> dsh` | `Qoder -> molten -> Qoder` |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **Role** | Direct Baseline | Cross-Harness | Direct Baseline | Reverse Crossover | Identity Control | Identity Control |
| **Resolved Pass@1** | 44/50 (88.0%) | **45/50 (90.0%)** | 47/50 (94.0%) | 46/50 (92.0%) | **46/50 (92.0%)** | **48/50 (96.0%)** |
| **E2E Wall (Med / Mean)** | 43.8s / 71.7s | 62.5s / 110.8s | 45.0s / 71.5s | 55.4s / 80.1s | **41.5s** / 80.2s | 70.9s / 128.6s |
| **Real LLM Step Med** | 1.34s | 1.51s | 1.30s | 1.71s | **1.23s** | 1.48s |
| **Initial `ctx0` (`tools_def`)** | 26,258 (26) | **17,247 (30)** | 7,338 (22) | 11,983 (3) | 9,010 (26) | **15,601 (3)** |
| **Turn-1 `eff_in` Total (Med)** | 4.76M (65.4K) | **4.13M (46.3K)** | 2.71M (32.7K) | 5.36M (72.4K) | 3.29M (45.3K) | 4.80M (73.3K) |
| **Turn-2 Uncached (Hit %)** | 176.0K (92.9%) | **10.7K (99.4%)** | 9.8K (99.4%) | 177.7K (92.4%) | **10.0K (99.4%)** | 172.7K (91.7%) |
| **MCP Calls / `tool_resume`** | n/a | 1,274 / **3.0 ms** | n/a | 1,174 / **1.0 ms** | 1,195 / **2.0 ms** | 1,201 / **3.0 ms** |
| **Host Escapes (Audited)** | Native bound | **0 (50/50)** | Native bound | **0 (50/50)** | **0 (50/50)** | **0 (50/50)** |

---

## 4. Practical Scenario & Topology Selection Guide

```mermaid
flowchart TD
  Start["Select Deployment Topology"] --> Q1{"Using a full-featured IDE / CLI<br/>(Qoder, Claude Code, Codex)<br/>with custom rules & diff approvals?"}
  Q1 -->|"Yes: optimize daily multi-turn cost & cache"| S1["Scenario 1: Full-Featured IDE -> molten -> dsh / agy acp<br/>-29.2% median eff_in · -93.9% Turn-2 miss · 0 escapes"]
  Q1 -->|"Yes: stay on same vendor runtime for hard repos"| S2["Scenario 2: Client -> molten -> Same Client (--tools '')<br/>26 -> 3 MCP meta-tools · -40.6% ctx0 · 96.0% Pass@1"]
  Q1 -->|"No: streamlined CLI / automated pipelines"| Q2{"Need zero-credential sandboxes,<br/>Orca multi-worktree, or multi-vendor failover?"}
  Q2 -->|"Yes: isolate credentials & host shell"| S3["Scenario 3 & 4: dsh -> molten -> dsh + Co-Hosted Slots<br/>41.5s median E2E · 0 escapes · live backend-switch"]
  Q2 -->|"No: single-host disposable local script"| S0["Direct Baseline: Run Pure dsh directly<br/>Lowest raw token footprint (-21.6% vs bridged)"]
```

| Recommended Scenario | Target Topology | Primary Engineering Gain | Tradeoff to Budget |
| :--- | :--- | :--- | :--- |
| **1. Daily Full-Featured IDE Multi-Turn Development** | `Qoder / Claude Code -> molten -> dsh --profile acp` (or `agy acp`) | Preserves 100% of IDE diff review, rules, skills, and permissions while cutting median effective input **`-29.2%`** (`-34.4%` on polyglot/TB) and Turn-2 uncached tokens **`-93.9%`**. | Median E2E rises from `43.8 s` to `62.5 s` due to deeper `25.5`-tool trajectories. |
| **2. Complex Legacy Repo Debugging (Same Vendor)** | `Qoder -> molten -> Qoder` (or `claude` via `claude-code` driver with `disable_native_tools = true`) | Collapses 26+ built-in/plugin schemas into 3 MCP meta-tools (`ctx0` **`-40.6%`**), achieving **`48/50 (96.0%)`** Pass@1 (`20/20` on `x86_64`) without changing vendor runtime. | Token cost stays neutral (`+0.9%`); median E2E rises to `70.9 s`. |
| **3. Zero-Credential Container / Edge & Orca Worktrees** | `dsh / Orca tab -> molten -> dsh --profile acp` | Keeps OAuth/API keys off container/remote disks and blocks `--yolo` host escapes (**`0 / 200`** escapes) while matching `Pure dsh` speed (**`41.5 s`** median E2E, **`1.23 s`** step). | Adds `+21.6%` effective input over unisolated `Pure dsh`. |
| **4. Multi-Runtime Quota Resilience & Architect -> Sprinter Relay** | Single `molten` port co-hosting `[acp]` (`agy`) + `[dsh]` (`deepseek-flash` / `deepseek-v4-pro`) | Hot-swaps models mid-conversation under one `X-Session-Id` (`why = "backend-switch"`) when 5-hour/weekly cooldowns hit, with `~100 ms` HTTP `424` credential fast-fail. | Full canonical history replay occurs once on the `backend-switch` turn. |
| **5. Direct Baseline Boundary (When Not to Bridge)** | `Pure dsh` standalone | Lowest raw token total (`2.71M` across 50 tasks) when running single-machine scripts that need no IDE approval loop, cross-client attach, or process sandbox. | No cross-harness UX decoupling, multi-runtime hot-swap, or syscall isolation. |

For complete statistical tables, per-repository and per-difficulty breakdowns, forensic failure post-mortems across all 10 non-unanimous tasks, and reproduction commands, read the **[Full 6-Arm Technical Report](../benches/results/SWEBENCH_6ARM_TECHNICAL_REPORT.md)** and aggregated data in **[benches/results/swebench-6arm-summary.json](../benches/results/swebench-6arm-summary.json)**.
