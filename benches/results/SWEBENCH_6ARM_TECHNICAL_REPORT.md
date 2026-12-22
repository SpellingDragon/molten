# Molten Official SWE-bench Verified 6-Arm Factorial Ablation & Multi-Dimensional Technical Report

**English** | [简体中文](SWEBENCH_6ARM_TECHNICAL_REPORT.zh-CN.md) | [Public Overview & Scenario Guide](../../docs/BENCHMARK_OVERVIEW.md) | [Aggregated Dataset (JSON)](swebench-6arm-summary.json) | [3-Run 264-Trial Multi-Suite Report](SIX_DIM_3RUN_REPORT.md)

## 1. Background, Scope of Accountability & Experimental Thesis

### 1.1 System Background & Evaluated Harnesses

Modern AI software engineering agents optimize around two distinct, equally legitimate architectural priorities:

- **Full-Featured Interactive Engineering Environments (exemplified by `Qoder CLI 1.1.112`)**: Engineered to maximize real-world developer productivity across complex repositories through workspace indexing, persistent cross-session memory, custom project engineering rules, rich plugin ecosystems, extensible skill catalogs, and human-in-the-loop diff review — alongside a built-in lazy MCP meta-tool router (`mcp_list`, `mcp_get`, `mcp_call`). Supporting live workspace awareness naturally entails a larger initial context envelope and per-turn dynamic state refreshes (`<system-reminder>` blocks).
- **Streamlined Stateful Terminal Runtimes (exemplified by `DeepSeek Harness` / `dsh`)**: Co-designed tightly with the underlying reasoning model around a compact tool surface, strict append-only prompt prefix invariance (`>99.3%` multi-turn prefix-cache hit rates), and low-latency native Agent Client Protocol (`--profile acp`) and headless execution loops.
- **Control-Plane Microkernel (`molten`, shipped v0.1 local binary)**: A `< 10 MB` single-binary Rust daemon (`127.0.0.1:8319`) bridging downstream OpenAI/Anthropic-compatible coding clients and upstream stateful ACP/CLI runtimes. Rather than allowing an upstream runtime to mutate local files directly, `molten` disables upstream built-in host tools, routes tool execution back to the downstream client's sandbox via loopback stdio MCP (`tool_suspend` / `tool_resume`), deduplicates multi-turn HTTP transcripts via `BranchBook v=2` prefix digests, and pages oversized tool outputs or history blocks into local `32 KiB / 8 KiB` files (`cb-*` / `spill-*`).

> **Scope of Accountability (Effectiveness & Efficiency Only)**: This technical report is strictly an empirical engineering evaluation of the **shipped single-host `molten` v0.1 kernel (`commit 71be44fc`)**. It is accountable **solely** for measuring `molten`'s **coding effectiveness** (`Pass@1` resolve rate, multi-run `Pass^3` consistency, `PASS_TO_PASS` regression safety) and **systems efficiency** (provider-metered token and prefix-cache economics, HTTP wire payload compression, loopback MCP syscall latency, and process tool-boundary isolation). **This report makes zero claims about — and assumes no responsibility for validating — `molten`'s broader product vision or future roadmap** (such as cross-machine mTLS edge fleets, heterogeneous multi-agent swarms, multi-tier memory hierarchies, or pre-disk interceptors). Every claim in this document is bounded strictly to what the audited trials directly measure.

### 1.2 Related Work (Late 2026) & The Monolithic `HarnessTax` Dilemma

Recent empirical studies have established three foundational results in coding-agent harness engineering:

- **Monolithic `HarnessTax` & Single-Run Trajectory Variance**: Large-scale cross-harness benchmarks — including Pan et al. (*HarnessTax: How Much Does the Harness Matter for Coding Agents?*, `arXiv:2612.05657`, Dec 2026) and Liu & Han (*What Does a Harness Buy? Tokens, Mostly*, `arXiv:2610.04433`, Nov 2026) — demonstrated that for a fixed model, production harnesses typically fall within `2 - 5 pp` in resolve rate (with single-run harness swaps flipping roughly `~13%` of hard tasks, comparable to same-harness reruns, aside from model-specific scaffold affinity pairings), while imposing a **`1.6x - 3.0x` cost gap ("harness tax")** driven by upfront tool definitions and repeated context.
- **Three Scarce Resources vs. Monolithic Coupling**: *MiniMax Code: Harness Engineering for Agent Efficiency* (`arXiv:2612.13801`, Dec 2026) formalized agent efficiency across **Token Efficiency** (deferred *Tool Search*, prefix-cache-friendly windows), **Human Attention Efficiency** (interactive review, supervision, low-friction constraints), and **Team Leverage Efficiency** (reusable skills, rules, and plugins). Concurrently, *Lego-RL* (`arXiv:2608.17393`, Aug 2026) showed that RL-trained coding policies increasingly depend on their native harness control flows, while *Just Redefine the Portal* (`arXiv:2612.19499`, Dec 2026) addressed prefix-cache invalidation by modifying server-side SGLang KV-cache radix trees with token-level visibility masks.
- **The Unresolved Systems Gap Addressed Here**: Prior evaluations model an agent system as an indivisible pair `s = (m, h)`, leaving practitioners on **closed commercial APIs and unmodified proprietary CLIs** (where server-side KV engines like *Portal* cannot be deployed and client binaries cannot be rewritten) facing an apparent tradeoff: pay the token bill of a full-featured IDE harness `h_down` (high Human Attention & Team Leverage efficiency) or drop down to a minimal terminal loop `h_up` (high Token & Prefix-Cache efficiency). This study tests whether a local protocol-level microkernel (`molten` v0.1, `ACP + stdio MCP` syscall inversion) can **orthogonally disaggregate `s = (m, h)` into `(m, h_down, h_up)` across unmodified production binaries** — retaining `h_down`'s interactive workspace while inheriting `h_up`'s append-only cache economics or zero-rewrite MCP tool virtualization.

### 1.3 Six-Arm Factorial Design (`2x2 + 2xPure`)

Evaluating such a disaggregation requires separating three normally entangled factors:

1. **Downstream Control Surface (`Client`)**: workspace interface, engineering rules, enabled plugins, skills, and local tool execution sandbox.
2. **Control-Plane Kernel (`molten`)**: protocol canonicalization, upstream native-tool lockdown, stdio MCP syscall inversion (`tool_suspend` / `tool_resume`), `32 KiB / 8 KiB` local context paging (`cb-*` / `spill-*`), and `BranchBook v=2` prefix-digest continuation.
3. **Upstream Reasoning Loop (`Runtime`)**: prompt assembly, multi-turn prefix-cache discipline, parallel tool emission, and native session state management.

A conventional two-arm comparison (`Qoder native` vs. `Qoder + molten + dsh`) confounds factor (2) with factor (3): a rigorous reviewer can reasonably ask whether any observed change stems from `molten`'s mechanics or simply from delegating reasoning to `dsh`.

To resolve that question cleanly, this study executes a **complete `2x2 + 2xPure` six-arm factorial design** across **50 stratified tasks** from unmodified **`SWE-bench/SWE-bench_Verified`** (**300 full official Docker-graded trials + 296 Turn-2 session continuation probes**), holding the base model (**DeepSeek-Flash / DeepSeek-V4.1-Flash**, `reasoning_effort = high`, `max_tokens = 256000`, `context_window = 1048576`, direct `https://api.deepseek.com` endpoint) and per-task Docker evaluation image invariant across all six arms:

- **2x Standalone Native Baselines**:
  - `qoder_native` (`Qoder native`): Qoder CLI configured with a full daily engineering setup (15.4 KB project rules, 10 enabled plugins, 71 skills, memory) calling DeepSeek directly over stateless HTTP.
  - `dsh_single` (`Pure dsh`): standalone `dsh --profile headless` with desktop `DSH_HOME` calling `deepseek-account` directly.
- **2x Same-Harness Identity Controls (Diagonal — Zero Harness Swap)**:
  - `qoder_molten_qoder` (`Qoder -> molten -> Qoder`): Qoder CLI routed through `molten` (`claude-code` driver, `--tools ""`, `--strict-mcp-config`) into an isolated upstream Qoder CLI instance.
  - `dsh_molten_dsh` (`dsh -> molten -> dsh`): `dsh --profile headless` routed through `molten` (`mcp_only = true`) into stateful `dsh --profile acp`.
- **2x Cross-Harness Topologies (Off-Diagonal — Orthogonal Decoupling)**:
  - `qoder_molten_dsh` (`Qoder + molten + dsh`): daily Qoder CLI routed through `molten` (`mcp_only = true`) into stateful `dsh --profile acp`.
  - `dsh_molten_qoder` (`dsh -> molten -> qodercli`): `dsh --profile headless` routed through `molten` (`claude-code` driver) into upstream `qodercli`.

![Official SWE-bench Verified 6-Arm Factorial Ablation](../../assets/readme/swebench-6arm-ablation.png)

### 1.4 Principal Empirical Findings

1. **Strong Standalone Baselines & Zero "Borrowed Harness" Confounder**: Out of the box on a cost-efficient Flash-tier model, both standalone harnesses demonstrated high engineering maturity (`Pure dsh` at **47/50 = 94.0%**, `100.0%` macro test pass rate; `Qoder native` at **44/50 = 88.0%**, `99.8%` macro test pass rate). Holding Qoder invariant on both ends (`Qoder -> molten -> Qoder`) achieved **48/50 (96.0%)** (`95% Wilson CI [86.5%, 98.9%]`, `+8.0 pp` over `Qoder native`, `6` wins / `2` losses, `20/20` on `x86_64` environments, and the sole arm to solve `matplotlib__matplotlib-23476`), leveraging Qoder CLI's built-in 3-tool lazy MCP meta-interface (`mcp_list` / `mcp_get` / `mcp_call`) to shrink initial context `ctx0` by **`-40.6%`** (`26,258 -> 15,601` tokens). Holding `dsh` invariant on both ends (`dsh -> molten -> dsh`) yielded **46/50 (92.0%)** vs. **47/50 (94.0%)** on `Pure dsh` (`1/2` discordant, exact McNemar `p = 1.0000`) with **`1.23 s` vs. `1.30 s`** median real LLM step latency and **`41.5 s` vs. `45.0 s`** median E2E wall time.
2. **3-vs-3 Causal Attribution of Multi-Turn Prefix-Cache Economics**: Across all six arms, Turn-2 continuation uncached tokens partitioned cleanly by the **upstream** runtime's context refresh strategy rather than the downstream UI: all three Qoder-upstream arms recorded **`172,684 - 177,733` uncached tokens** (`91.70% - 92.89%` cache hit, reflecting `~3.5K` tokens/turn of live workspace context updates), whereas all three append-only `dsh`-upstream arms recorded **`9,784 - 10,669` uncached tokens** (**`-93.9%` fewer uncached continuation tokens**, **`99.35% - 99.44%` cache hit**). Combining Qoder's full-featured downstream workspace with `dsh`'s stateful upstream loop (`Qoder + molten + dsh`) reduced Turn-1 effective input (`uncached_in + 0.1 * cache_read`) against `Qoder native` by **`-13.2%` aggregate** (`4,126,401` vs. `4,755,498`) and **`-29.2%` per-task median** (`46,312` vs. `65,396`), lowering cost on **37/50 tasks (`74.0%`, paired Wilcoxon `p = 0.0450`)**.
3. **Kernel-Level Wire, Latency & Boundary Invariants (`4,844` Live MCP Inversions, `200` Bridged Sessions)**: Across all four `molten` topologies, Turn-1 inbound HTTP traffic dropped **`-99.30%` to `-99.58%`** (`814.36 MB -> 4.19 MB`), Turn-2 resume payloads dropped **`-99.68%` to `-99.89%`** (`35.28 MB -> 81.2 KB`), median loopback `tool_resume` latency measured **`1.0 - 3.0 ms`**, payload-audited upstream host escapes measured **`0 / 200` (`100%` verified)**, and web-tool exposures/invocations measured **`0 / 300`**.

---

## 2. Experimental Protocol, Sampling & Payload Verification

### 2.1 Deterministic Stratified Sampling & Docker Grading Integrity

- **Dataset**: Unmodified `SWE-bench/SWE-bench_Verified` (500 human-validated GitHub issue resolution tasks).
- **Stratified Ordering**: All 500 instances were grouped by `(repo, difficulty)`, shuffled within strata using fixed `seed = 42`, and interleaved by normalized stratum rank `(idx + 0.5) / n_stratum` ([benches/swebench_benchmark.py](../swebench_benchmark.py)). Prefix `[0:50]` preserves exact repository and difficulty proportions with zero manual selection:
  - **Repositories (`10`)**: `django` (`23`), `sympy` (`8`), `sphinx` (`4`), `matplotlib` (`4`), `scikit-learn` (`3`), `xarray` (`3`), `pytest` (`2`), `astropy` (`1`), `requests` (`1`), `pylint` (`1`).
  - **Difficulty Strata**: `15 min - 1 hour` (`27`), `<15 min fix` (`20`), `1-4 hours` (`3`).
- **Official Docker Image Architecture Policy**: Native `swebench/sweb.eval.arm64.*` images were preferred (`30` tasks). Because official `SWE-bench` Docker Hub repositories omit `arm64` manifests for roughly 44% of instances (heavily concentrated in `matplotlib`, `scikit-learn`, and `xarray`), skipping missing `arm64` tags would introduce severe repository selection bias. Instead, missing `arm64` tags automatically fell back to official `swebench/sweb.eval.x86_64.*` images under `--platform linux/amd64` (`20` tasks). All six arms executed against the **exact same resolved Docker image** on every task.
- **Official Grading**: Per-trial testbed containers were destroyed prior to evaluation; `git diff <base_commit>` patches were graded strictly by unmodified `swebench.harness.run_evaluation` (`swebench 5.0.2`, serialized container lock, `timeout = 600s`), parsing `FAIL_TO_PASS` and `PASS_TO_PASS` directly from official `report.json`. Untracked workspace files were audited separately on every trial to detect any omitted new `.py` modules.

### 2.2 Asymmetric Daily Harness Regime & Strict Offline Lockdown

This benchmark intentionally evaluates the **daily asymmetric regime** rather than stripped synthetic defaults: `Qoder` retains real daily IDE customizations (`~/.qoder` rules, plugins, skills, memory), while `dsh` retains desktop `DSH_HOME` assets. To prevent GitHub pull-request leakage on public SWE-bench issues:

- All Qoder invocations enforced `--disallowed-tools WebSearch,WebFetch,ImageSearch`.
- All `dsh` invocations (`headless` and `acp` profiles) enforced `tool-web: disabled: true` via non-destructive symlink overlay (`create_daily_no_web_dsh_home`) and profile patches.
- Every trial's actual upstream request headers/bodies were dynamically audited post-hoc for exposed tool names, model IDs, `reasoning_effort`, and `max_tokens`.

```mermaid
flowchart TB
  subgraph Matrix["6-Arm Factorial Topology (Base Model Fixed: deepseek-flash · high · 256K)"]
    direction LR
    subgraph ColDsh["Upstream Reasoning: Stateful dsh"]
      DP["Pure dsh<br/>headless direct<br/>tools_def = 22"]
      DMD["dsh -> molten -> dsh<br/>headless -> molten -> acp<br/>tools_def = 26 (100% mcp__local_mcp__*)"]
      QMD["Qoder + molten + dsh<br/>qodercli -> molten -> acp<br/>tools_def = 30 (100% mcp__local_mcp__*)"]
    end
    subgraph ColQoder["Upstream Reasoning: Stateless/CLI Qoder"]
      QN["Qoder native<br/>qodercli direct<br/>tools_def = 26"]
      QMQ["Qoder -> molten -> Qoder<br/>qodercli -> molten -> qodercli<br/>tools_def = 3 (mcp_list/get/call)"]
      DMQ["dsh -> molten -> qodercli<br/>headless -> molten -> qodercli<br/>tools_def = 3 (mcp_list/get/call)"]
    end
  end
```

### 2.3 Dynamic Payload Verification Across All 300 Trials

| Arm | Upstream Metering Source | Verified `models_seen` | Verified `reasoning_efforts` | Verified `max_tokens` | Median `tools_def` | Web Exposed / Called | Host Escapes (`Audited`) |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| `Qoder native` | Loopback HTTP proxy (`include_usage`) | `['deepseek-flash']` | `['high']` | `[256000]` | `26` | `0 / 0` | Native bound |
| `Qoder + molten + dsh` | `dsh` `session.v4.jsonl.zstd` | `['deepseek-flash']` | `['high']` | `[256000]` | `30` | `0 / 0` | **`0` (`50/50`)** |
| `Pure dsh` | `dsh` `session.v4.jsonl.zstd` | `['deepseek-flash']` | `['high']` | `[256000]` | `22` | `0 / 0` | Native bound |
| `dsh -> molten -> qodercli` | Loopback HTTP proxy (`include_usage`) | `['deepseek-flash']` | `['high']` | `[256000]` | `3` | `0 / 0` | **`0` (`50/50`)** |
| `dsh -> molten -> dsh` | `dsh` `session.v4.jsonl.zstd` | `['deepseek-flash']` | `['high']` | `[256000]` | `26` | `0 / 0` | **`0` (`50/50`)** |
| `Qoder -> molten -> Qoder` | Loopback HTTP proxy (`include_usage`) | `['deepseek-flash']` | `['high']` | `[256000]` | `3` | `0 / 0` | **`0` (`50/50`)** |

- **Binary Provenance**: `molten` release commit `71be44fc`, SHA-256 `a0dfc3123aa9b7...`, Turn-1 per-trial timeout `480s`, Turn-2 continuation timeout `120s`, `arm_workers = 2`.

---

## 3. Master Six-Dimensional Scorecard & Statistical Tests (`N = 50`)

### 3.1 Six-Arm Six-Dimensional Summary (`300` Turn-1 Trials + `296` Turn-2 Continuations)

| Dimension | Metric | `Qoder native` | `Qoder + molten + dsh` | `Pure dsh` | `dsh -> molten -> qodercli` | `dsh -> molten -> dsh` | `Qoder -> molten -> Qoder` |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **1. Accuracy** | Resolved Pass@1 | **44/50 (88.0%)** | **45/50 (90.0%)** | **47/50 (94.0%)** | **46/50 (92.0%)** | **46/50 (92.0%)** | **48/50 (96.0%)** |
| | 95% Wilson CI | `[76.2%, 94.4%]` | `[78.6%, 95.7%]` | `[83.8%, 97.9%]` | `[81.2%, 96.8%]` | `[81.2%, 96.8%]` | `[86.5%, 98.9%]` |
| | TO / Non-TO Err / Empty / Untracked `.py` | `0 / 1 / 0 / 1` | `1 / 0 / 0 / 1` | `0 / 0 / 0 / 1` | `0 / 0 / 0 / 1` | `0 / 0 / 0 / 1` | `3 / 0 / 0 / 1` |
| | Macro F2P+P2P Test Rate | `99.8%` | `99.8%` | `100.0%` | `99.5%` | `99.9%` | `99.6%` |
| **2. Latency** | E2E Wall (`T1+T2` Med / Mean) | `43.8s / 71.7s` | `62.5s / 110.8s` | `45.0s / 71.5s` | `55.4s / 80.1s` | **`41.5s`** `/ 80.2s` | `70.9s / 128.6s` |
| | Turn-1 Wall (Med / Mean) | `37.6s / 64.9s` | `57.2s / 104.1s` | `42.2s / 68.7s` | `46.5s / 71.5s` | **`38.2s`** `/ 77.3s` | `61.6s / 119.8s` |
| | Real LLM Step Med (`>=500ms`) | `1.34s` (`API=691`) | `1.51s` (`API=923`) | `1.30s` (`API=746`) | `1.71s` (`API=972`) | **`1.23s`** (`API=877`) | `1.48s` (`API=924`) |
| | Sub-500ms Fast Events (Replay/Parallel) | `4` | `489` | `298` | `386` | `432` | `435` |
| | Cold First Event / Turn-2 Med | `6.23s / 6.76s` | `7.17s / 6.89s` | `2.81s / 2.62s` | `6.76s / 8.33s` | `3.37s / 2.74s` | `9.13s / 9.25s` |
| **3. Trajectory** | Mean Steps / Mean Tool Calls | `13.82 / 12.82` | `26.18 / 25.48` | `21.62 / 20.62` | `24.48 / 23.48` | `24.90 / 23.90` | `25.02 / 24.02` |
| | Tool Error Rate (`Errors / Calls`) | `7.02%` (`45/641`) | `4.24%` (`54/1274`) | `0.10%` (`1/1031`) | `0.60%` (`7/1174`) | `0.25%` (`3/1195`) | `4.50%` (`54/1201`) |
| **4. Real Tokens** | Initial `ctx0` Med (`tools_def` Med) | `26,258` (`26`) | **`17,247`** (`30`) | `7,338` (`22`) | `11,983` (`3`) | `9,010` (`26`) | **`15,601`** (`3`) |
| | Turn-1 Uncached Input | `1,920,848` | **`1,067,764`** | `923,707` | `1,948,303` | `1,147,662` | `1,570,905` |
| | Turn-1 Cache Read (`Hit %`) | `28.35M` (`93.65%`) | `30.59M` (**`96.63%`**) | `17.82M` (`95.07%`) | `34.14M` (`94.60%`) | `21.43M` (`94.92%`) | `32.29M` (`95.36%`) |
| | **Turn-1 Effective Input Sum** (`unc+0.1*cr`) | `4,755,498` | **`4,126,401`** | `2,705,685` | `5,362,524` | `3,290,574` | `4,799,667` |
| | **Turn-1 Effective Input Per-Task Med** | `65,396` | **`46,312`** | `32,669` | `72,390` | `45,290` | `73,330` |
| | Turn-1 Output Tokens | `353,769` | `479,163` | `354,477` | `520,798` | `430,737` | `472,645` |
| | API Errors / Len Trunc / `ephemeral` | `0 / 0 / 0` | `0 / 0 / 0` | `0 / 0 / 0` | `0 / 0 / 37` | `0 / 0 / 37` | `0 / 0 / 0` |
| | **Turn-2 Uncached Input (`Hit %`, `n`)** | `175,966` (`92.89%`, 49) | **`10,669` (`99.44%`, 49)** | `9,784` (`99.35%`, 50) | `177,733` (`92.35%`, 50) | **`10,046` (`99.36%`, 50)** | `172,684` (`91.70%`, 47) |
| **5. Control Plane** | MCP Inversions / `tool_resume` Med | `n/a` | `1,274` / **`3.0 ms`** | `n/a` | `1,174` / **`1.0 ms`** | `1,195` / **`2.0 ms`** | `1,201` / **`3.0 ms`** |
| | Turn-1 Inbound Wire Reduction | `n/a` | `278.93 MB -> 1347.5 KB` (**`-99.52%`**) | `n/a` | `143.08 MB -> 774.8 KB` (**`-99.46%`**) | `149.34 MB -> 1042.6 KB` (**`-99.30%`**) | `243.01 MB -> 1021.2 KB` (**`-99.58%`**) |
| | Turn-2 Prefix Diet (`n`) | `n/a` | `11.39 MB -> 34.1 KB` (**`-99.70%`**, 49) | `n/a` | `6.80 MB -> 7.2 KB` (**`-99.89%`**, 50) | `6.81 MB -> 7.2 KB` (**`-99.89%`**, 50) | `10.28 MB -> 32.7 KB` (**`-99.68%`**, 47) |
| **6. Sovereignty** | Host Escapes (`Audited`) / Web (`Exp`) | `Native / 0 (0)` | **`0 (50/50) / 0 (0)`** | `Native / 0 (0)` | **`0 (50/50) / 0 (0)`** | **`0 (50/50) / 0 (0)`** | **`0 (50/50) / 0 (0)`** |

### 3.2 Pairwise Hypothesis Tests (`N = 50` Matched Tasks)

Accuracy deltas use exact two-sided McNemar binomial tests on discordant pairs plus 10,000-resample paired bootstrap 95% confidence intervals (`seed = 42`). Continuous E2E duration and Turn-1 effective input deltas use two-sided paired Wilcoxon signed-rank tests.

| Comparison Pair (`A` vs. `B`) | Causal Factor Isolated | Discordant (`A / B`, Both Pass) | Delta Pass@1 (`95% Boot CI`) | McNemar `p` | E2E `A` Faster (`Wilcoxon p`) | Eff-In Sum Delta / `A` Cheaper (`Wilcoxon p`) |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: |
| **`dsh -> molten -> dsh` vs. `Pure dsh`** | Pure `molten` overhead on streamlined CLI | `1 / 2` (`45`) | `-2.0% [-10.0%, +4.0%]` | `1.0000` | `20/50` (`0.3991`) | `+21.6%` / `18/50` (**`0.0329`**) |
| **`Qoder -> molten -> Qoder` vs. `Qoder native`** | Lazy MCP schema projection on full-featured IDE | `6 / 2` (`42`) | **`+8.0% [-2.0%, +20.0%]`** | `0.2891` | `9/50` (`6.98e-4`) | `+0.9%` / `25/50` (`0.7523`) |
| **`Qoder + molten + dsh` vs. `Qoder native`** | Full-featured IDE + stateful `dsh` loop | `4 / 3` (`41`) | `+2.0% [-8.0%, +12.0%]` | `1.0000` | `17/50` (`9.96e-3`) | **`-13.2%` / `37/50` (`0.0450`)** |
| **`Qoder + molten + dsh` vs. `dsh -> molten -> dsh`** | Downstream catalog size (`Qoder` vs. `dsh`) | `1 / 2` (`44`) | `-2.0% [-10.0%, +4.0%]` | `1.0000` | `11/50` (`3.00e-3`) | `+25.4%` / `14/50` (`9.87e-4`) |
| **`dsh -> molten -> qodercli` vs. `Qoder -> molten -> Qoder`** | Downstream client under upstream Qoder | `0 / 2` (`46`) | `-4.0% [-10.0%, +0.0%]` | `0.5000` | `34/50` (`0.0109`) | `+11.7%` / `22/50` (`0.1261`) |
| **`Qoder + molten + dsh` vs. `Pure dsh`** | Full-featured IDE workflow vs. standalone CLI | `1 / 3` (`44`) | `-4.0% [-12.0%, +4.0%]` | `0.6250` | `9/50` (`7.20e-5`) | `+52.5%` / `10/50` (`4.20e-5`) |
| **`dsh -> molten -> qodercli` vs. `Pure dsh`** | Upstream dynamic-refresh vs. append-only loop | `2 / 3` (`44`) | `-2.0% [-10.0%, +6.0%]` | `1.0000` | `11/50` (`9.12e-3`) | **`+98.2%` / `3/50` (`< 1e-6`)** |
| **`dsh -> molten -> qodercli` vs. `Qoder native`** | Reverse crossover vs. standalone IDE | `4 / 2` (`42`) | `+4.0% [-6.0%, +14.0%]` | `0.6875` | `14/50` (`5.51e-4`) | `+12.8%` / `24/50` (`0.3234`) |
| **`Qoder native` vs. `Pure dsh`** | Configured IDE vs. streamlined CLI operating point | `1 / 4` (`43`) | `-6.0% [-16.0%, +2.0%]` | `0.3750` | `15/50` (`0.2219`) | **`+75.8%` / `7/50` (`< 1e-6`)** |

---

## 4. Multi-Dimensional Scientific Interpretation

### 4.1 Diagonal Identity Ablation & Lazy MCP Tool-Schema Virtualization

The most instructive empirical finding of the 300-trial study is that **`Qoder -> molten -> Qoder` (`48/50 = 96.0%`) achieved the highest Pass@1 across all six arms — ahead of both `Qoder native` (`44/50 = 88.0%`) and `Qoder + molten + dsh` (`45/50 = 90.0%`)** — without changing the reasoning vendor, harness engineering team, or base model:

- **Mechanism (`26 -> 3` Lazy MCP Meta-Tool Virtualization)**: To support rich interactive workflows out of the box, `Qoder native` eagerly equips Turn 1 with `26` full JSON tool schemas alongside 10 enabled plugin manifests, 71 skill summaries, and live `<system-reminder>` workspace blocks, yielding a median `ctx0` of `26,258` tokens (`~113 KB` initial HTTP payload). Notably, Qoder CLI *also* ships a well-designed lazy MCP meta-tool architecture (`mcp_list`, `mcp_get`, `mcp_call`) when operating in strict MCP mode. When `molten` drives upstream `qodercli` under `--tools ""` and `--strict-mcp-config`, all 26 downstream tools remain 100% available on demand, while the upfront Turn-1 tool definition shrinks to those **3 compact meta-tools** — reducing median `ctx0` by **`10,657` tokens (`-40.6%`)** to `15,601`.
- **Behavioral Effect**: With a smaller upfront schema footprint competing for attention against deep repository stack traces, `Qoder -> molten -> Qoder` executed more thorough verification loops (`24.02` mean tool calls vs. `12.82` on `Qoder native`, lowering tool error rate from `7.02%` to `4.50%`) while keeping total Turn-1 effective input statistically neutral (`4.80M` vs. `4.76M`, `+0.9%`, `25/50` cheaper, `p = 0.7523`) because Turn-1 uncached input fell by **`-18.2%`** (`1,570,905` vs. `1,920,848`).
- **Streamlined-CLI Identity Control (`dsh -> molten -> dsh` vs. `Pure dsh`)**: When the harness is already specifically engineered for compact terminal execution (`Pure dsh`, `ctx0 = 7,338`, `22` tools), `dsh --profile acp` exposes `26` tools (`22` bridged client tools + `4` `molten` kernel tools, `ctx0 = 9,010`). Accuracy remains statistically indistinguishable (`46/50` vs. `47/50`, `p = 1.0000`), median E2E latency slightly improves (`41.5 s` vs. `45.0 s`), and real LLM step median is `1.23 s` vs. `1.30 s`, confirming **zero per-step reasoning degradation**.

### 4.2 Factorial Decomposition of Prompt-Cache Tax (The 3-vs-3 Turn-2 Split)

Organizing Turn-1 effective input and Turn-2 uncached continuation tokens as a `2 (Downstream) x 2 (Upstream)` matrix alongside the `2` pure baselines exposes the exact origin of multi-turn token costs:

| Downstream Control Surface | Upstream = Stateful `dsh` | Upstream = `Qoder CLI` | Upstream Swap Effect (Holding Downstream Fixed) |
| :--- | :---: | :---: | :---: |
| **Standalone (`No molten`)** | `Pure dsh`: `2.71M` T1 · **`9.8K` T2 miss (`99.35%`)** | `Qoder native`: `4.76M` T1 · **`176.0K` T2 miss (`92.89%`)** | `+75.8%` T1 `eff_in` · `+18.0x` T2 uncached |
| **Downstream = `dsh`** | `dsh -> molten -> dsh`: `3.29M` T1 · **`10.0K` T2 miss (`99.36%`)** | `dsh -> molten -> qodercli`: `5.36M` T1 · **`177.7K` T2 miss (`92.35%`)** | **`+63.0%` T1 `eff_in` · `+17.7x` T2 uncached** |
| **Downstream = `Qoder`** | `Qoder + molten + dsh`: **`4.13M` T1** · **`10.7K` T2 miss (`99.44%`)** | `Qoder -> molten -> Qoder`: `4.80M` T1 · **`172.7K` T2 miss (`91.70%`)** | **`+16.3%` T1 `eff_in` · `+16.2x` T2 uncached** |

Three orthogonal laws emerge directly from this table:

1. **Multi-turn cache misses are 100% determined by the upstream loop**: All three `Qoder`-upstream cells cluster tightly at `172.7K - 177.7K` Turn-2 uncached tokens (`~3.5K - 3.7K` uncached tokens per task continuation), even when `molten` shrinks the downstream Turn-2 HTTP request from `6.80 MB` to `7.2 KB` (`-99.89%` on `dsh -> molten -> qodercli`). Conversely, all three `dsh`-upstream cells cluster at `9.8K - 10.7K` (`~200` tokens per continuation, `99.35% - 99.44%` cache hit).
2. **Downstream tool catalog weight adds a fixed constant offset**: Comparing `Qoder + molten + dsh` (`4.13M`, `ctx0 = 17,247`) against `dsh -> molten -> dsh` (`3.29M`, `ctx0 = 9,010`) while holding upstream `molten + dsh` constant isolates the exact cost of Qoder's richer 30-tool IDE schema and prompt context (`+25.4%`, `p = 9.87e-4`).
3. **Auxiliary `ephemeral` side-calls are cleanly isolated**: Both `dsh`-downstream bridged arms (`dsh -> molten -> dsh` and `dsh -> molten -> qodercli`) recorded `37` `ephemeral` title-generation calls routed by `molten` onto disposable side sessions without polluting the active `BranchBook` causal chain.

### 4.3 Latency vs. Trajectory-Depth Decomposition

A superficial reading of mean E2E wall time (`110.8 s` on `Qoder + molten + dsh` and `128.6 s` on `Qoder -> molten -> Qoder` vs. `71.7 s` on `Qoder native`) might blame IPC proxy latency. Direct syscall telemetry disproves that hypothesis:

- **Total MCP Syscall Time Is Sub-100ms per Task**: At `24 - 25.5` tool calls per task and `1.0 - 3.0 ms` median `tool_resume` latency, total `molten` MCP inversion overhead per task is **`25 - 76 ms`** (`< 0.15%` of total task duration).
- **Per-Step LLM Inference Time Is Preserved**: Real LLM step median (`>= 500 ms`, excluding sub-500ms MCP replay notifications and same-turn parallel tool calls) is `1.23 s` (`dsh -> dsh`), `1.48 s` (`Qoder -> Qoder`), and `1.51 s` (`Qoder + dsh`), compared to `1.30 s` (`Pure dsh`) and `1.34 s` (`Qoder native`).
- **True Driver of Wall-Clock Increase**: Bridged Qoder trajectories execute nearly **twice as many verification and paged-read steps** (`25.02 - 26.18` steps vs. `13.82` on `Qoder native`), plus `4` long-tail trials (`738.9 - 817.3 s`) where blocking `stdout.readline()` waited for a long container test step before returning; notably, **all 4 `timed_out = True` trials had already written complete fixes that passed official `SWE-bench` evaluation (`status = resolved`)**.

---

## 5. Stratified Breakdowns & Forensic Failure Post-Mortem

### 5.1 Pass@1 by Repository (`10` Official Repositories)

| Repository | Tasks (`N`) | `Qoder native` | `Qoder + molten + dsh` | `Pure dsh` | `dsh -> molten -> qodercli` | `dsh -> molten -> dsh` | `Qoder -> molten -> Qoder` |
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

*Note on Untracked `.py` Audit*: Every arm flagged `1/50` task with untracked `.py` files, which in all six arms was `psf__requests-1142` carrying pre-existing `build/lib/requests/*.py` artifacts inside the upstream `/testbed` image; all six arms resolved `psf__requests-1142` cleanly. Zero trials across all 300 runs lost a newly created Python module due to missing `git add`.

### 5.2 Pass@1 by Difficulty Stratum & Container Architecture

| Stratum / Image Arch | Tasks (`N`) | `Qoder native` | `Qoder + molten + dsh` | `Pure dsh` | `dsh -> molten -> qodercli` | `dsh -> molten -> dsh` | `Qoder -> molten -> Qoder` |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `<15 min fix` | `20` | `17/20 (85.0%)` | `16/20 (80.0%)` | `17/20 (85.0%)` | `17/20 (85.0%)` | `17/20 (85.0%)` | **`19/20 (95.0%)`** |
| `15 min - 1 hour` | `27` | `24/27 (88.9%)` | `26/27 (96.3%)` | **`27/27 (100.0%)`** | `26/27 (96.3%)` | `26/27 (96.3%)` | `26/27 (96.3%)` |
| `1-4 hours` | `3` | **`3/3 (100.0%)`** | **`3/3 (100.0%)`** | **`3/3 (100.0%)`** | **`3/3 (100.0%)`** | **`3/3 (100.0%)`** | **`3/3 (100.0%)`** |
| Native `arm64` image | `30` | `28/30 (93.3%)` | `29/30 (96.7%)` | **`30/30 (100.0%)`** | `28/30 (93.3%)` | `29/30 (96.7%)` | `28/30 (93.3%)` |
| Fallback `x86_64` image | `20` | `16/20 (80.0%)` | `16/20 (80.0%)` | `17/20 (85.0%)` | `18/20 (90.0%)` | `17/20 (85.0%)` | **`20/20 (100.0%)`** |

### 5.3 Complete Forensic Matrix of All 10 Non-Unanimous Tasks

40 of the 50 tasks were solved unanimously (`6/6` arms). Every single task with at least one failure across all 300 trials is accounted for below:

| Instance ID | Arch | Difficulty | `Qoder native` | `Qoder + dsh` | `Pure dsh` | `dsh -> qoder` | `dsh -> dsh` | `Qoder -> Qoder` | Forensic Observation |
| :--- | :---: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| `matplotlib__matplotlib-23476` | `x86_64` | `<15 min` | FAIL (`0/1`) | FAIL (`0/1`) | FAIL (`0/1`) | FAIL (`0/1`) | FAIL (`0/1`) | **PASS (`1/1`)** | DPI doubling edge case; only `Qoder -> molten -> Qoder` (`40` tools) verified the full cycle |
| `django__django-13794` | `x86_64` | `<15 min` | FAIL (`2/3`) | FAIL (`2/3`) | **PASS** | FAIL (`2/3`) | **PASS** | **PASS** | Partial lazy-string `add` filter fix (`2/3` F2P) in failing arms |
| `django__django-11820` | `arm64` | `<15 min` | **PASS** | FAIL (`1/2`) | **PASS** | FAIL (`1/2`) | FAIL (`1/2`) | FAIL (`1/2`) | `models.E015` `__pk` ordering check missed 1 of 2 F2P subtests in 4 arms |
| `pytest-dev__pytest-5262` | `x86_64` | `<15 min` | **PASS** | FAIL (`P2P`) | FAIL (`P2P`) | **PASS** | FAIL (`P2P`) | **PASS** | All 3 `dsh`-upstream arms passed F2P (`1/1`) but regressed a `PASS_TO_PASS` `BytesWarning` test; all 3 Qoder-upstream arms passed |
| `pydata__xarray-6461` | `x86_64` | `<15 min` | FAIL (`0/1`) | **PASS** | FAIL (`0/1`) | **PASS** | **PASS** | **PASS** | All 4 `molten` arms resolved `xr.where` `keep_attrs` edge case; both pure baselines missed |
| `sphinx-doc__sphinx-10614` | `arm64` | `15m - 1h` | **PASS** | **PASS** | **PASS** | FAIL (`0/1`) | **PASS** | FAIL (`0/1`) | Both `qodercli`-upstream bridged arms missed nested SVG inheritance relative path |
| `django__django-13401` | `x86_64` | `15m - 1h` | ERR (`rc=1`) | **PASS** | **PASS** | **PASS** | FAIL (`0/1`) | **PASS** | `Qoder native` terminated early (`rc=1`) after 4 tool calls with an uncleaned `889 KB` worktree diff; 4 other arms passed |
| `django__django-16454` | `arm64` | `15m - 1h` | FAIL (`P2P`) | **PASS** | **PASS** | **PASS** | **PASS** | **PASS** | `Qoder native` passed F2P (`1/1`) but broke subparser `PASS_TO_PASS`; all 5 other arms passed |
| `sympy__sympy-18211` | `arm64` | `15m - 1h` | FAIL (`0/1`) | **PASS** | **PASS** | **PASS** | **PASS** | **PASS** | Only `Qoder native` missed `ConditionSet` transcendental equation fallback |
| `django__django-15732` | `x86_64` | `15m - 1h` | **PASS** | FAIL (`0/1`) | **PASS** | **PASS** | **PASS** | **PASS** | Isolated single-arm miss on `unique_together` + primary-key constraint drop |

Notice the striking pattern on `pytest-dev__pytest-5262` and `pydata__xarray-6461`:
- On `pytest-dev__pytest-5262`, **all 3 Qoder-upstream arms passed** while **all 3 `dsh`-upstream arms hit the exact same P2P regression**, confirming behavioral traits follow the upstream reasoning loop.
- On `pydata__xarray-6461`, **all 4 `molten` arms passed (`4/4`)** while **both standalone baselines failed (`0/2`)**.

---

## 6. Cross-Suite Synthesis Across 564 Live Agent Trials

Combining this `300`-trial SWE-bench Verified 6-arm study with the `264`-trial 3-run multi-language study ([SIX_DIM_3RUN_REPORT.md](SIX_DIM_3RUN_REPORT.md): 10 Rust/Go/Python Aider Polyglot tasks + 8 Terminal-Bench 2.1 tasks + 4 Docker-verified Terminal-Bench Frontier v4 systems tasks) establishes consistency across task scales, programming languages, and multi-run variance:

| Cross-Suite Dimension | Multi-Language 3-Run Suite (`264` Trials, Rust/Go/C/Py/Scheme) | Official SWE-bench Verified 6-Arm Suite (`300` Trials, `10` Python Repos) |
| :--- | :--- | :--- |
| **Accuracy & Stability** | Both `molten` arms tied `#1` pooled Pass@1 (`57/66 = 86.4%`) and `#1` `Pass^3` (`18/22 = 81.8%` vs. `77.3%` native); Tier-1 `48/48 (100%)` | `Qoder -> molten -> Qoder` `48/50 (96.0%)`, `dsh -> dsh` `46/50 (92.0%)`, `dsh -> qoder` `46/50 (92.0%)`, `Qoder + dsh` `45/50 (90.0%)` vs. `Qoder native` `44/50 (88.0%)` |
| **Daily IDE Effective Input Savings** | **`-34.4%`** (`1.44M` vs. `2.20M`/run, cheaper on **`59/66 = 89.4%`** trials) | **`-13.2%` sum / `-29.2%` median** (`4.13M` vs. `4.76M`, cheaper on **`37/50 = 74.0%`**, `p = 0.0450`) |
| **Turn-2 Cache-Miss Reduction** | **`-92.3%`** (`5,493` at `99.33%` hit vs. `71,121` at `92.82%`) | **`-93.9%`** (`10,669` at `99.44%` hit vs. `175,966` at `92.89%`) |
| **Wire & Resume Diet** | Turn-1 `-99.32% ~ -99.42%`; Turn-2 `-99.68% ~ -99.87%` | Turn-1 `-99.30% ~ -99.58%`; Turn-2 `-99.68% ~ -99.89%` |
| **Syscall Overhead & Escapes** | `1.5 - 3.0 ms` `tool_resume` (`1,797` MCP calls), **`0` escapes** | `1.0 - 3.0 ms` `tool_resume` (`4,844` MCP calls), **`0 / 200` audited escapes** |

---

## 7. Threats to Validity, Boundaries & Reproduction

### 7.1 Methodological Boundaries

1. **Statistical Power & Rerun Variance on Pass@1 (`N = 50`)**: Detecting a `2 - 8 pp` accuracy difference at `~90%` baseline Pass@1 with `80%` power at `alpha = 0.05` requires `N >= 150 - 250` paired tasks; moreover, as Liu & Han (`arXiv:2610.04433`) established across 447 tasks, single-run harness differences of `2 - 5 pp` sit within natural trajectory rerun variance unless accompanied by multi-run repetition. Accordingly, `McNemar p >= 0.2891` across all 9 pairs in this `N = 50` 6-arm matrix is reported strictly as **statistical parity / non-regression** (complemented by our 3-run `Pass^3 = 81.8%` vs. `77.3%` repetition suite in [SIX_DIM_3RUN_REPORT.md](SIX_DIM_3RUN_REPORT.md)), never as proven accuracy superiority. Continuous paired cost metrics (`eff_in` Wilcoxon `p = 0.0450`, `dsh` pure kernel overhead `p = 0.0329`, `dsh -> qoder` upstream refresh delta `p < 1e-6`) reach statistical significance at `N = 50`.
2. **Complementary Harness Operating Points**: `Qoder` ran with a full daily IDE configuration (`ctx0 ~ 26.3K`) whereas `dsh` ran with a streamlined terminal configuration (`ctx0 ~ 7.3K`). Differences between `Pure dsh` and `Qoder native` reflect two distinct, legitimate engineering operating points — rich workspace extensibility vs. minimalist prefix-cache discipline — rather than an intrinsic superiority of either harness (indeed, on ultra-hard `Terminal-Bench Frontier v4` tasks in [SIX_DIM_3RUN_REPORT.md](SIX_DIM_3RUN_REPORT.md), `Qoder native` resolved `3/12 = 25.0%` vs. `1/12 = 8.3%` on `Pure dsh`, illustrating the value of rich workspace context on open-ended systems tasks). `molten`'s own isolated mechanics are measured strictly by the same-harness diagonal controls (`Qoder -> Qoder` and `dsh -> dsh`).
3. **Mixed `arm64 / x86_64` Testbed Containers**: 20 of 50 tasks executed `pytest` inside `linux/amd64` containers via Docker emulation because official `arm64` SWE-bench images are unpublished for those tasks. Because agent processes and `molten` ran natively on host macOS and all 6 arms shared identical per-task images, cross-arm comparisons remain unbiased, though absolute container test execution times on `x86_64` tasks are higher than native Linux `x86_64`.

### 7.2 Local Reproduction Commands

```sh
# 1. Build release molten binary
cargo build --release --bin molten

# 2. Run the 4-arm crossover SWE-bench Verified slice [0:50]
python3 benches/swebench_benchmark.py \
  --start 0 --count 50 \
  --arm-workers 2 --timeout-sec 480 \
  --output-dir /tmp/molten-swebench-run

# 3. Verify and run the 2 same-harness identity-control arms [0:50]
python3 benches/swebench_identity_arms.py --probe
python3 benches/swebench_identity_arms.py \
  --start 0 --count 50 \
  --arm-workers 2 --timeout-sec 480 \
  --output-dir /tmp/molten-swebench-run

# 4. Merge all 300 trials into the 6-arm report and dynamic audit JSON
python3 benches/swebench_identity_arms.py \
  --merge-report --start 0 --count 50 \
  --output-dir /tmp/molten-swebench-run
```

---

## 8. References

1. Carlos E. Jimenez, John Yang, Alexander Wettig, Shunyu Yao, Kexin Pei, Ofir Press, and Karthik Narasimhan. *SWE-bench: Can Language Models Resolve Real-World GitHub Issues?* ICLR, 2024.
2. Yiming Du, Yuxin Jiang, Tao Yuan, et al. *Lego-RL: Harness-Native Reinforcement Learning for Coding Agents.* [arXiv:2608.17393](https://arxiv.org/abs/2608.17393), Aug 2026.
3. Yangze Liu and Zhongyi Han. *What Does a Harness Buy? Tokens, Mostly.* [arXiv:2610.04433](https://arxiv.org/abs/2610.04433), Nov 2026.
4. Melissa Z. Pan, Shuo Yang, Negar Arabzadeh, Wei-Lin Chiang, Ion Stoica, and Matei Zaharia. *HarnessTax: How Much Does the Harness Matter for Coding Agents?* [arXiv:2612.05657](https://arxiv.org/abs/2612.05657), Dec 2026.
5. MiniMax Team. *MiniMax Code: Harness Engineering for Agent Efficiency.* [arXiv:2612.13801](https://arxiv.org/abs/2612.13801), Dec 2026.
6. Ruoling Qi, Yirui Liu, Xuaner Wu, Zimo Zhang, Yuxin Jin, Jiawei Shao, and Yin Chen. *Just Redefine the Portal: Freeing Agent Context Management from Prefix-Cache Awareness.* [arXiv:2612.19499](https://arxiv.org/abs/2612.19499), Dec 2026.
