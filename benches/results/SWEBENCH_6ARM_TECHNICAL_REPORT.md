# Molten Official SWE-bench Verified 6-Arm Factorial Ablation & Multi-Dimensional Technical Report

**English** | [简体中文](SWEBENCH_6ARM_TECHNICAL_REPORT.zh-CN.md) | [Public Overview & Topology Guide](../../docs/BENCHMARK_OVERVIEW.md) | [Sanitized Dataset (JSON)](swebench-6arm-summary.json) | [3-Run 264-Trial Stability Report](SIX_DIM_3RUN_REPORT.md)

![Official SWE-bench Verified 6-Arm Factorial Ablation](../../assets/readme/swebench-6arm-ablation.png)

## 1. Background, Scope of Accountability & Experimental Thesis

### 1.1 System Background & Evaluated Harnesses

Modern AI software engineering harnesses cluster around two distinct, complementary architectural designs:

- **Full-Featured Interactive Engineering Harnesses (`Qoder CLI 1.1.112`)**: Engineered for full-lifecycle workspace workflows — semantic repository indexing, persistent cross-session memory, project rules, active plugin ecosystems, extensible skill libraries (`71` skills, `10` plugins), human-in-the-loop diff approvals, and a built-in **Lazy 3-Meta-Tool MCP Client Gateway** (`mcp_list`, `mcp_get`, `mcp_call`) that virtualizes external MCP servers on demand while binding built-in native tools directly (`26` non-web tools, `ctx0 = 21,159` tokens).
- **Streamlined Stateful Terminal Harnesses (`DeepSeek Harness` / `dsh`)**: Co-designed tightly with the underlying model around a compact native toolset (`22` non-web tools including `apply_patch`, `ctx0 = 7,338` tokens), strict append-only session state, aggressive parallel tool batching (`1.38` tool calls per LLM API call), and an **Eager 1:1 MCP Client** (`mcp__local_mcp__*`) under native ACP (`--profile acp`) and headless execution modes.
- **Local Split-Plane Microkernel (`molten`, shipped v0.1 single-host Rust binary)**: A `< 15 MB` local daemon (`127.0.0.1:8319`) connecting OpenAI/Anthropic-compatible downstream clients (`h_down`) with stateful upstream ACP/CLI runtimes (`h_up`). `molten` physically disables upstream native host tools, uniformly exposes downstream client tools through a single loopback stdio MCP server (`molten mcp-stdio`, `tools/list` + `tools/call`), deduplicates multi-turn HTTP payloads via `BranchBook v=2` prefix digests, and externalizes oversized payloads into paginated local context blocks (`32 KiB` inline cap).

> **Scope of Accountability**: This report evaluates **strictly the empirical task effectiveness and systems efficiency of the shipped local `molten` v0.1 binary (`commit 71be44fc`, sha256 `a0dfc3123aa9`)** across 564 reproducible trials (`300` official `SWE-bench Verified` trials + `264` 3-run multi-language stability trials). It makes zero claims regarding future multi-host roadmap features outside single-host split-plane execution.

### 1.2 Related Work (Late 2026) & Re-Examining the `HarnessTax` Hypothesis

Late-2026 cross-harness evaluations — including *HarnessTax* ([arXiv:2612.05657](https://arxiv.org/abs/2612.05657)), Liu & Han's *What Does a Harness Buy? Tokens, Mostly* ([arXiv:2610.04433](https://arxiv.org/abs/2610.04433)), and *MiniMax Code* ([arXiv:2612.13801](https://arxiv.org/abs/2612.13801)) — observed that for a locked model, diverse harnesses converge within `2–6 pp` on `Pass@1` while full-featured environments often appear `1.6x–3.0x` more expensive than bare CLI loops. Prior monolithic studies, however, could not separate three confounded factors:

1. **Downstream execution tool surface (`h_down`)** — e.g., `apply_patch` vs. exact-string `Edit` and rich multi-tool workspace primitives;
2. **Upstream agent reasoning loop & MCP client strategy (`h_up`)** — parallel tool-call batching, streaming step pacing, and Eager 1:1 vs. Lazy Meta-Tool MCP schema binding;
3. **Cross-session prefix-cache discipline & modern `0.02x` cache-read pricing** — whether a fixed user configuration home (`~/.qoder` / `DSH_HOME`) amortizes static tool and skill catalogs across tasks when cached reads cost `$0.006 / 1M` (`0.02x`) against `$0.30 / 1M` (`1.00x`) uncached input and `$1.20 / 1M` (`4.00x`) output tokens.

### 1.3 Six-Arm Factorial Design (`2x2 Crossover + 2x Same-Harness Identity`)

By routing unmodified production binaries over loopback ACP and stdio MCP (`s = (m, h_down, h_up)`), we evaluate all six cells of the `2x2 + 2` factorial matrix under locked **DeepSeek-Flash (`DeepSeek-V4.1-Flash`, `reasoning_effort = high`, `max_tokens = 256,000`, `1M` context, direct `https://api.deepseek.com`, zero web tools)**:

| Arm ID | Topology (`h_down -> kernel -> h_up`) | Factorial Role | Upfront `tools_def` (`ctx0` Med) | Upstream MCP Consumption Mode |
| :--- | :--- | :--- | :---: | :--- |
| `qoder_native` | `Qoder CLI -> api.deepseek.com` | Full-Featured IDE Baseline | `26` (`21,159`) | N/A (built-in native tools) |
| `dsh_single` | `Pure dsh -> api.deepseek.com` | Streamlined CLI Baseline | `22` (`7,338`) | N/A (built-in native tools) |
| `qoder_molten_qoder` | `Qoder CLI -> molten -> qodercli (--tools "")` | Same-Harness Identity Control | `3` (`10,876`) | Qoder Lazy 3-Meta-Tool Gateway |
| `dsh_molten_dsh` | `dsh -> molten -> dsh (--profile acp)` | Same-Harness Identity Control | `26` (`9,010`) | `dsh` Eager 1:1 `mcp__local_mcp__*` |
| `qoder_molten_dsh` | `Qoder CLI -> molten -> dsh (--profile acp)` | Forward Cross-Harness Split-Plane | `30` (`17,247`) | `dsh` Eager 1:1 `mcp__local_mcp__*` |
| `dsh_molten_qoder` | `dsh -> molten -> qodercli (--tools "")` | Reverse Cross-Harness Split-Plane | `3` (`7,040`) | Qoder Lazy 3-Meta-Tool Gateway |

### 1.4 Five Principal Empirical Findings

1. **1:1 Downstream Tool-Surface Fidelity & Bidirectional Domain Crossover (Same-`h_down` `McNemar p = 1.0000`)**: Across 300 `SWE-bench Verified` trials, `dsh -> molten -> qodercli` resolved `48/50 (96.0%)` (`30/30` on `arm64`, `18/20` on `x86_64`), followed by `Pure dsh` (`47/50 = 94.0%`), `dsh -> molten -> dsh` (`46/50 = 92.0%`), `Qoder native` (`45/50 = 90.0%`), `Qoder + molten + dsh` (`45/50 = 90.0%`), and `Qoder -> molten -> Qoder` (`44/50 = 88.0%`, **49/50 tasks identical 1-for-1** to `Qoder native`). All 4 same-`h_down` `molten` vs. native pairs yield exact **`McNemar p = 1.0000`** (`3/4` pairs satisfy strict `|95% CI| <= 8%` `CONFIDENT_PARITY`, while `dsh -> molten -> dsh` vs. `Pure dsh` is `46/50` vs. `47/50`, `[-10.0%, +4.0%]`; all 9 pairwise `McNemar p >= 0.1250`). Both `Pass@1` and `tool_error_rate` follow `h_down` 1:1 across `molten`: `h_down = dsh` leads on surgical Python patches (`0.10%–0.61%` tool error rate), whereas `h_down = Qoder` reverses and leads by **`+11.1 pp`** across `Six-Dim Tier-2 Hard/Frontier` (`6` tasks x `3` runs = `18` trials/arm: `9/18 = 50.0%` on both `Qoder`-downstream arms vs. `7/18 = 38.9%` on both `dsh`-downstream arms; pooled 3-run `Pass^3 = 18/22 = 81.8%` across all four arms).
2. **Intact Cross-Session Prefix Caching Erases Static Prompt `HarnessTax` (`25/50` Exact Tie, `Wilcoxon p = 0.592`)**: Under official `deepseek-flash` pricing (`$0.30 / $0.006 / $1.20` per `1M` peak; `$0.15 / $0.003 / $0.60` off-peak) with persistent user config homes, **`Qoder native` (`ctx0 = 21,159`) and `Pure dsh` (`ctx0 = 7,338`) achieve statistically identical task cost**: **`$0.83` vs. `$0.81` total peak** (`$0.42` vs. `$0.40` off-peak), **`$0.0117` vs. `$0.0116` per-task median (`+0.7%`)**, and an exact **`25 vs. 25` head-to-head split (`Wilcoxon p = 0.592`)**. `Qoder native` actually consumed **`-8.1%` fewer uncached input tokens** (`849,307` at `96.93%` cache hit vs. `923,707` at `95.07%`), and all 6 arms achieved **`99.16%–99.44%` median Turn-2 continuation cache hit (`192–223` median uncached tokens)**.
3. **Output & Reasoning Tokens (`4.00x`) Drive `50.0%–81.5%` of Suite-Total Cost; `molten` Virtualization Tax Is `< 0.1–0.5¢ / Task`**: Output tokens (`51.5%–57.1%` reasoning) account for **`50.0%–54.9%`** of `SWE-bench` USD cost and **`77.4%–81.5%`** of `Six-Dim` overall cost (`81.4%–84.7%` on `Tier-2 Hard/Frontier`), whereas `0.02x` cached reads (`94.9%–96.9%` of volume) account for only `13.0%–19.4%`. On `Six-Dim` (`264` trials), `Qoder + molten + dsh` matched same-downstream `Qoder native` in total bill (`$0.741` vs. `$0.745/run`, `-0.5%`, `p = 0.1893`) with **`-22.2%` lower single-task median cost** (`$0.0084` vs. `$0.0108`; standalone `Pure dsh` cost `$0.594/run` and `dsh -> molten -> qodercli` cost `$0.770/run`). On `SWE-bench` (`50` tasks), the four `molten` topologies incurred a bounded **`+20.7% ~ +29.7%` total (`+$0.0009 ~ +$0.0052` = `+0.09¢ ~ +0.52¢` per-task median peak)** trajectory tax driven by `+2.6 ~ +4.4` extra verification/discovery API calls (`17.5–19.5` vs. `14.9–15.1` calls/task).
4. **Controlled Isolation of Eager 1:1 vs. Lazy 3-Meta-Tool MCP Client Architectures**: Although `molten` exposes every downstream toolset uniformly via one standard MCP `tools/list` endpoint (`crates/molten-mcp/src/stdio.rs:362`), externalizing native tools across `molten`'s MCP boundary cleanly activates and benchmarks two contrasting upstream MCP client paradigms:
   - **`dsh` Eager 1:1 MCP Binding** (`26–30` `mcp__local_mcp__*` schemas injected at Step 0): incurs `+22.8%` upfront `ctx0` (`7,338 -> 9,010` on `dsh -> molten -> dsh`), requires zero discovery turns, boosts Qoder's parallel tool density by **`+48%`** (`0.93 -> 1.38` tools/API call), delivers **`41.5s` E2E median and `1.23s` real LLM step** on `dsh -> molten -> dsh` (statistically tied with bare `Pure dsh` `45.0s`, `Wilcoxon p = 0.399`), and accelerates `Qoder + molten + dsh` vs. `Qoder native` E2E median by **`-29.8%` on self-contained `Six-Dim` tasks (`33.7s` vs. `48.0s`, `Wilcoxon p = 0.0419`; Tier-2 E2E `-18.3%`, `245.0s` vs. `299.8s`, `p = 0.0342`; Tier-2 pooled hot-step `-48.7%`, `2.54s` vs. `4.95s`, paired `p = 0.0304`)**, whereas on large-repository `SWE-bench` tasks `dsh` upstream executes `+80.2%` more search/test tool calls (`14.14 -> 25.48`), shifting E2E median to `62.5s` vs. `48.8s` (`+28.1%`, `p = 0.0052`).
   - **`Qoder` Lazy 3-Meta-Tool MCP Gateway** (`mcp_list`, `mcp_get`, `mcp_call`): cuts upfront `ctx0` by **`-48.6%`** (`21,159 -> 10,876` on `Qoder -> molten -> Qoder`; `7,040` on `dsh -> molten -> qodercli`) and keeps peak `ctx_max` lower (`30,288` vs. `34,131`) across 19-call trajectories, trading `+3.8–4.4` on-demand schema-fetch steps (`59.9s` / `73.6s` E2E median).
5. **Microkernel Wire, Latency & Zero-Escape Invariants (`6,665` Audited MCP Syscalls)**: Across `200` bridged `SWE-bench` sessions (`4,798` MCP calls) and `132` bridged `Six-Dim` sessions (`1,867` MCP calls: `918` on `Qoder + molten + dsh` + `949` on `dsh -> molten -> qodercli`), loopback `tool_resume` median latency measured **`2.0–3.0 ms`** (`< 0.2%` of LLM step duration), Turn-1 inbound HTTP bytes dropped **`-99.30% ~ -99.52%`** (`750.84 MB -> 4.15 MB`), Turn-2 `BranchBook v=2` continuations (`196` sessions) dropped **`-99.60% ~ -99.89%`** (`32.64 MB -> 81.2 KB`), payload-audited host escapes measured **`0 / 200`**, and web invocations/exposures measured **`0 / 300`**.

---

## 2. Experimental Protocol, Sampling & Payload Verification

### 2.1 Deterministic Stratified Sampling & Official Docker Grading

- **Benchmark**: Official unmodified `SWE-bench/SWE-bench_Verified` (`500` human-validated issues) graded strictly via `swebench.harness.run_evaluation` inside official `swebench/sweb.eval.*` Docker images (`30` native `arm64` + `20` `x86_64` images; all 6 arms share the exact same container image per task).
- **Zero Cherry-Picking**: All 500 instances are interleaved deterministically (`seed = 42`) across `(repo, difficulty)` strata (`benches/swebench_benchmark.py:138`), and the exact prefix `[0:50]` is evaluated:
  - **10 Official Repositories**: `django` (`23`), `sympy` (`8`), `sphinx` (`4`), `matplotlib` (`4`), `scikit-learn` (`3`), `xarray` (`3`), `pytest` (`2`), `astropy` (`1`), `requests` (`1`), `pylint` (`1`).
  - **3 Difficulty Strata**: `15 min - 1 hour` (`27`), `<15 min fix` (`20`), `1-4 hours` (`3`).

### 2.2 Symmetrical Persistent Harness Homes & Strict Offline Lockdown

- **Persistent Fixed Config Directories**: Mirroring authentic daily engineering usage where `~/.qoder` and `DSH_HOME` remain at fixed filesystem paths across tasks, each Qoder-upstream arm executes against a persistent per-arm `QoderUpstreamFixture` (`--config-dir` and fixed empty `molten` upstream scratch workspace invariant across all 50 tasks, with APFS-cloned user memories, `71` skills, `10` plugins, and rules, and parent Desktop IPC variables stripped to match clean standalone terminal execution), symmetrical with `dsh`'s persistent `daily_dsh_home` overlay.
- **Strict Offline Anti-Leakage Gate**: All web/search tools (`WebSearch`, `WebFetch`, `ImageSearch`, `tool-web`) are disabled across all 6 arms to prevent GitHub issue/PR leakage, verified across 100% of upstream request headers (`0 / 300` exposed or invoked).
- **Direct Provider-Side Metering & Official Pricing**: Token counts are captured directly from `api.deepseek.com` SSE usage chunks (`prompt_cache_miss_tokens`, `prompt_cache_hit_tokens`, `completion_tokens`, `reasoning_tokens`) and `dsh` `session.v4.jsonl.zstd` provider ledgers, priced at official Dec 2026 `deepseek-flash` (`V4.1-Flash`) rates:
  - **Peak**: `$0.30 / 1M` uncached input (`1.00x`), `$0.006 / 1M` cached input (`0.02x`, 98% discount), `$1.20 / 1M` output including reasoning (`4.00x`).
  - **Off-Peak**: `$0.15 / $0.003 / $0.60` per `1M` (uniform 50% discount; identical `1.00 : 0.02 : 4.00` relative weights).

---

## 3. Master Six-Dimensional Scorecard & Statistical Tests (`N = 50`)

### 3.1 Six-Arm Six-Dimensional Summary (`300` Turn-1 Trials + `296` Turn-2 Continuations)

| Dimension | Metric | `dsh -> molten -> qodercli` | `Pure dsh` | `dsh -> molten -> dsh` | `Qoder native` | `Qoder + molten + dsh` | `Qoder -> molten -> Qoder` |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **1. Accuracy** | **Resolved Pass@1 (95% Wilson CI)** | **48/50 (96.0%)** `[86.5%, 98.9%]` | **47/50 (94.0%)** `[83.8%, 97.9%]` | **46/50 (92.0%)** `[81.2%, 96.8%]` | **45/50 (90.0%)** `[78.6%, 95.7%]` | **45/50 (90.0%)** `[78.6%, 95.7%]` | **44/50 (88.0%)** `[76.2%, 94.4%]` |
| | TO / Non-TO Err / Empty / Untracked `.py` | `0 / 0 / 0 / 1` | `0 / 0 / 0 / 1` | `0 / 0 / 0 / 1` | `0 / 0 / 0 / 1` | `1 / 0 / 0 / 1` | `3 / 0 / 0 / 1` |
| | Macro `F2P + P2P` Test Rate | **100.0%** | **100.0%** | `99.9%` | `99.5%` | `99.8%` | `97.5%` |
| **2. Latency** | E2E Wall (Median / Mean) | `59.9s / 86.6s` | `45.0s / 71.5s` | **`41.5s` / `80.2s`** | `48.8s / 73.6s` | `62.5s / 110.8s` | `73.6s / 143.3s` |
| | Real LLM Step Med (`>=500ms`) | `1.63s` (`API=963`) | `1.30s` (`API=746`) | **`1.23s`** (`API=877`) | `1.38s` (`API=757`) | `1.51s` (`API=923`) | `1.72s` (`API=973`) |
| | Cold First Event / Turn-2 Med | `9.68s / 8.94s` | **`2.81s / 2.62s`** | `3.37s / 2.74s` | `8.16s / 5.42s` | `7.17s / 6.89s` | `11.22s / 9.28s` |
| **3. Trajectory** | API Calls/Task · Tools/API Call | `19.3` · `1.19` | `14.9` · **`1.38`** | `17.5` · `1.36` | `15.1` · `0.93` | `18.5` · **`1.38`** | `19.5` · `1.22` |
| | Mean Steps / Tools (`Tool Err %`) | `23.92 / 22.92` (`0.61%`) | `21.62 / 20.62` (**`0.10%`**) | `24.90 / 23.90` (`0.25%`) | `15.14 / 14.14` (`6.65%`) | `26.18 / 25.48` (`4.24%`) | `23.86 / 23.66` (`6.59%`) |
| **4. Tokens & USD** | Initial `ctx0` Med (`tools_def`) -> `ctx_max` | **`7,040` (`3`)** -> `26,947` | `7,338` (`22`) -> **`25,076`** | `9,010` (`26`) -> `27,265` | `21,159` (`26`) -> `34,131` | `17,247` (`30`) -> `31,883` | `10,876` (`3`) -> `30,288` |
| | Turn-1 Uncached / Cache Hit % | `987,151` / `96.32%` | `923,707` / `95.07%` | `1,147,662` / `94.92%` | **`849,307` / `96.93%`** | `1,067,764` / `96.63%` | `940,729` / `96.85%` |
| | Turn-1 Cache Read (`0.02x` Input Eq) | `25.84M` (`1,504,028`) | `17.82M` (**`1,280,102`**) | `21.43M` (`1,576,244`) | `26.83M` (`1,385,868`) | `30.59M` (`1,679,491`) | `28.97M` (`1,520,149`) |
| | Turn-1 Output Tokens (Reasoning %) | `457,143` (`53.4%`) | `354,477` (`n/a`) | `430,737` (`n/a`) | **`346,513`** (`57.1%`) | `479,163` (`n/a`) | `456,363` (`51.5%`) |
| | **Turn-1 Total USD Peak / Off-Peak** | **`$1.00` / `$0.50`** | **`$0.81` / `$0.40`** | **`$0.99` / `$0.49`** | **`$0.83` / `$0.42`** | **`$1.08` / `$0.54`** | **`$1.00` / `$0.50`** |
| | **Per-Task Median Peak USD (Bill Shares)** | `$0.0144` (`30/15/55%`) | **`$0.0116`** (`34/13/53%`) | `$0.0127` (`35/13/52%`) | **`$0.0117`** (`31/19/50%`) | `$0.0126` (`30/17/53%`) | `$0.0169` (`28/17/55%`) |
| | Turn-2 Med Miss / Med Hit % (Total `n`) | `210` / `99.25%` (`n=50`)* | **`192`** / `99.22%` (`n=50`) | `206` / `99.24%` (`n=50`) | `210` / **`99.44%`** (`n=50`)* | `215` / `99.37%` (`n=49`) | `223` / `99.16%` (`n=47`)* |
| | API Errors / Length Truncations | `0 / 0` | `0 / 0` | `0 / 0` | `0 / 0` | `0 / 0` | `0 / 0` |
| **5. Control Plane** | MCP Inversions / `tool_resume` Med | `1,146` / **`2.0 ms`** | N/A | `1,195` / **`2.0 ms`** | N/A | `1,274` / **`3.0 ms`** | `1,183` / **`3.0 ms`** |
| | Turn-1 Inbound Wire Reduction | `124.9MB -> 756.5KB` (**-99.39%**) | N/A | `149.3MB -> 1,043KB` (**-99.30%**) | N/A | `278.9MB -> 1,348KB` (**-99.52%**) | `197.7MB -> 1,001KB` (**-99.49%**) |
| | Turn-2 Prefix Diet (`BranchBook v=2`) | `6.26MB -> 7.25KB` (**-99.88%**) | N/A | `6.81MB -> 7.25KB` (**-99.89%**) | N/A | `11.39MB -> 34.08KB` (**-99.70%**) | `8.19MB -> 32.59KB` (**-99.60%**) |
| **6. Sovereignty** | Host Escapes (Audited) / Web Calls | **`0` (50/50)** / `0` | Native / `0` | **`0` (50/50)** / `0` | Native / `0` | **`0` (50/50)** / `0` | **`0` (50/50)** / `0` |

*\*Note on Turn-2 Aggregate vs. Median*: Across 49/50 tasks on Qoder-upstream arms, Turn-2 continuation hit `>99.1%` cache (`~210` uncached tokens). Exactly 1/50 task (`django__django-15554`) experienced a multi-minute `x86_64` Docker grading pause between Turn 1 and Turn 2 that exceeded provider-side KV TTL on the dynamic tail (`~74K` tokens), lifting the 50-task sum to `82.0K–103.1K` (`93.9%–95.8%` aggregate hit, `$0.037–$0.043` total peak across all 50 tasks) while median hit remained `99.16%–99.44%`.

### 3.2 Pairwise Hypothesis Tests (`N = 50` Matched Tasks)

| Pair (`Arm A` vs. `Arm B`) | Discordant (`A / B`, Both Pass) | `Delta Pass@1` (95% Boot CI) | Exact McNemar `p` | Equivalence Verdict | E2E `A` Faster (Wilcoxon `p`) | Total / Med Peak USD Delta (`A` Cheaper, Wilcoxon `p`) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| `Qoder + molten + dsh` vs. `Qoder native` | `1 / 1` (`44`) | **`+0.0% [-6.0%, +6.0%]`** | `1.0000` | **`CONFIDENT_PARITY`** | `17/50` (`0.0052`) | `+29.7%` / **med `+7.7%`** (`16/50`, `4.89e-04`) |
| `Qoder -> molten -> Qoder` vs. `Qoder native` | `0 / 1` (`44`) | **`-2.0% [-6.0%, +0.0%]`** | `1.0000` | **`CONFIDENT_PARITY`** | `6/50` (`<1e-06`) | `+20.7%` / med `+44.8%` (`17/50`, `0.0030`) |
| `dsh -> molten -> qodercli` vs. `Pure dsh` | `2 / 1` (`46`) | **`+2.0% [-4.0%, +8.0%]`** | `1.0000` | **`CONFIDENT_PARITY`** | `10/50` (`0.0029`) | `+23.5%` / med `+24.3%` (`11/50`, `9.50e-05`) |
| `dsh -> molten -> dsh` vs. `Pure dsh` | `1 / 2` (`45`) | `-2.0% [-10.0%, +4.0%]` | `1.0000` | Parity (`p = 1.00`) | `20/50` (`0.3989`) | `+22.3%` / **med `+9.3%`** (`12/50`, `0.0026`) |
| **`Qoder native` vs. `Pure dsh`** | `2 / 4` (`43`) | `-4.0% [-14.0%, +6.0%]` | `0.6875` | Baseline Parity | `16/50` (`0.2080`) | **`+2.7%` / med `+0.7%` (`25/50` tie, `p = 0.5918`)** |
| `dsh -> molten -> qodercli` vs. `Qoder native` | `3 / 0` (`45`) | `+6.0% [+0.0%, +14.0%]` | `0.2500` | Non-Inferior (`+6 pp`) | `13/50` (`0.0014`) | `+20.2%` / med `+23.4%` (`18/50`, `0.0016`) |
| `dsh -> molten -> qodercli` vs. `Qoder -> molten -> Qoder` | `4 / 0` (`44`) | `+8.0% [+2.0%, +16.0%]` | `0.1250` | `h_down = dsh` Patch Edge | **`34/50` (`0.0022`)** | **`-0.4%`** / med `-14.8%` (`28/50`, `0.9086`) |
| `Qoder + molten + dsh` vs. `dsh -> molten -> dsh` | `1 / 2` (`44`) | `-2.0% [-10.0%, +4.0%]` | `1.0000` | Parity (`p = 1.00`) | `11/50` (`0.0030`) | `+9.0%` / **med `-0.8%`** (`21/50`, `0.1185`) |
| `Qoder + molten + dsh` vs. `Pure dsh` | `1 / 3` (`44`) | `-4.0% [-12.0%, +4.0%]` | `0.6250` | Parity (`p = 0.63`) | `9/50` (`7.20e-05`) | `+33.3%` / **med `+8.4%`** (`16/50`, `0.0034`) |

---

## 4. Deep-Dive Multi-Dimensional Behavioral Interpretation

### 4.1 Orthogonal Main-Effect Separation: Downstream Tool Surface (`h_down`) vs. Upstream Loop (`h_up`)

Disaggregating `s = (m, h_down, h_up)` reveals a clean orthogonal split in agent mechanics:

1. **`h_down` Governs Tool Execution Friction (`tool_error_rate`) and Task-Domain Suitability**:
   - Every `h_down = dsh` topology maintains near-zero tool errors (`0.10%` on `Pure dsh`, `0.25%` on `dsh -> molten -> dsh`, `0.61%` on `dsh -> molten -> qodercli`) thanks to `apply_patch` unified diff semantics, yielding `92.0%–96.0%` on `SWE-bench` repository patches.
   - Every `h_down = Qoder` topology exhibits `4.24%–6.65%` tool errors from strict exact-string `Edit` pre-conditions (`45/50 = 90.0%` on `Qoder native` and `Qoder + molten + dsh`), yet on greenfield/multi-file systems tasks (`Six-Dim Tier-2 Hard/Frontier`), `h_down = Qoder` outperforms `h_down = dsh` by **`+11.1 pp` (`9/18 = 50.0%` on both Qoder-downstream cells vs. `7/18 = 38.9%` on both `dsh`-downstream cells)**. `molten` transmits `h_down` capability 1:1 in both directions.
2. **`h_up` Governs Parallel Tool-Call Batching (`tools / API_call`), Step Pacing & Verification Depth**:
   - `Qoder` upstream averages `0.93` tools/call natively (`1.19–1.22` via lazy MCP), whereas `dsh` upstream batches **`1.36–1.38` tools/call**. Routing Qoder through `dsh` (`Qoder + molten + dsh`) lifts Qoder's parallel tool density by **`+48.4%`** (`0.93 -> 1.38`) and lowers Qoder's tool error rate from `6.65% -> 4.24%`. On self-contained `Six-Dim` tasks where total steps grow by only `+21.6%` (`12.21 -> 14.85`), faster per-step pacing (`-30.2% ~ -48.7%`) dominates and cuts E2E median by **`-29.8%`** (`33.7s` vs. `48.0s`); on large-repository `SWE-bench` tasks, `dsh` upstream runs **`+80.2%` more workspace search and regression-test tool calls** (`14.14 -> 25.48`/task), outweighing per-call batching and shifting E2E median from `48.8s` to `62.5s` (`+28.1%`).

### 4.2 Why `molten`'s Uniform MCP Exposure Isolates Eager 1:1 vs. Lazy 3-Tool MCP Paradigms

`molten` itself exposes **one identical MCP server** (`crates/molten-mcp/src/pool.rs:904`, `crates/molten-mcp/src/stdio.rs:362`), returning the complete downstream `tools/list` schema array regardless of upstream driver (`acp.rs:1120` vs. `claude_code.rs:256-258`). The sharp `ctx0` vs. step-count divergence across the two diagonal identity controls comes entirely from how each upstream harness's MCP client consumes external `tools/list`:

- **`dsh` Eager 1:1 Schema Injection (`dsh -> molten -> dsh`)**: Flattens all 26 external MCP tools into the LLM `tools` array on Step 0 (`ctx0`: `7,338 -> 9,010`, `+22.8%`), eliminating discovery turns (`17.5` API calls/task) and achieving **`41.5s` E2E median and `1.23s` real step (statistically tied with bare `Pure dsh` `45.0s`, `20/50` faster, `Wilcoxon p = 0.3989`)**.
- **`qodercli` Lazy 3-Meta-Tool Gateway (`Qoder -> molten -> Qoder`, `dsh -> molten -> qodercli`)**: Passing `--tools ""` disables native tools while Qoder's MCP client keeps external MCP schemas behind `mcp_list`, `mcp_get`, and `mcp_call`. This slashes upfront `ctx0` by **`-48.6%`** (`21,159 -> 10,876`; `7,040` on `dsh -> molten -> qodercli`) and holds peak `ctx_max` below native (`30,288` vs. `34,131`), at the cost of `+3.8–4.4` on-demand schema lookup/call turns (`59.9s` / `73.6s` E2E median).

### 4.3 Cost Equation Under `0.02x` Cache Pricing: Output Tokens Dominate Static Prompt Size

Breaking down the exact 50-task USD bill into its three components (`$0.30/1M` uncached input, `$0.006/1M` cached input, `$1.20/1M` output) explains why static prompt size (`ctx0`) no longer dictates agent cost:

| Arm | Uncached Input USD (Share) | `0.02x` Cache Read USD (Share) | `4.00x` Output USD (Share) | 50-Task Peak Total (Off-Peak) | Per-Task Median Peak |
| :--- | :---: | :---: | :---: | :---: | :---: |
| `Pure dsh` | `$0.277` (`34.2%`) | `$0.107` (`13.2%`) | `$0.425` (**`52.6%`**) | **`$0.8094`** (`$0.4047`) | **`$0.0116`** |
| `Qoder native` | **`$0.255`** (`30.6%`) | `$0.161` (`19.4%`) | **`$0.416`** (**`50.0%`**) | **`$0.8316`** (`$0.4158`) | **`$0.0117`** |
| `dsh -> molten -> dsh` | `$0.344` (`34.8%`) | `$0.129` (`13.0%`) | `$0.517` (**`52.2%`**) | `$0.9898` (`$0.4949`) | `$0.0127` |
| `dsh -> molten -> qodercli` | `$0.296` (`29.6%`) | `$0.155` (`15.5%`) | `$0.549` (**`54.9%`**) | `$0.9998` (`$0.4999`) | `$0.0144` |
| `Qoder -> molten -> Qoder` | `$0.282` (`28.1%`) | `$0.174` (`17.3%`) | `$0.548` (**`54.6%`**) | `$1.0037` (`$0.5018`) | `$0.0169` |
| `Qoder + molten + dsh` | `$0.320` (`29.7%`) | `$0.184` (`17.0%`) | `$0.575` (**`53.3%`**) | `$1.0788` (`$0.5394`) | `$0.0126` |

Despite `Qoder native` carrying `2.88x` larger initial `ctx0` than `Pure dsh`, `26.83M` cached prompt tokens cost only **`$0.161` across all 50 tasks (`0.32¢/task`)**; meanwhile `4.00x` output tokens represent `50.0%–54.9%` of total cost (`77.4%–81.5%` on `Six-Dim`). Consequently, `molten`'s `+20.7% ~ +29.7%` SWE-bench cost overhead (`+0.09¢ ~ +0.52¢` per-task median) arises almost entirely from `+2.6 ~ +4.4` additional multi-step tool/verification turns (`+21% ~ +38%` output tokens), not prompt duplication.

---

## 5. Stratified Breakdowns & Forensic Task Matrix (`N = 50`)

### 5.1 Pass@1 by Repository (`10` Official Repositories)

| Repository | Tasks | `dsh -> molten -> qodercli` | `Pure dsh` | `dsh -> molten -> dsh` | `Qoder native` | `Qoder + molten + dsh` | `Qoder -> molten -> Qoder` |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `django/django` | `23` | `22/23` | **`23/23`** | `21/23` | `20/23` | `20/23` | `20/23` |
| `sympy/sympy` | `8` | **`8/8`** | **`8/8`** | **`8/8`** | **`8/8`** | **`8/8`** | **`8/8`** |
| `sphinx-doc/sphinx` | `4` | **`4/4`** | **`4/4`** | **`4/4`** | `3/4` | **`4/4`** | `2/4` |
| `matplotlib/matplotlib` | `4` | `3/4` | `3/4` | `3/4` | `3/4` | `3/4` | `3/4` |
| `scikit-learn/scikit-learn` | `3` | **`3/3`** | **`3/3`** | **`3/3`** | **`3/3`** | **`3/3`** | **`3/3`** |
| `pydata/xarray` | `3` | **`3/3`** | `2/3` | **`3/3`** | **`3/3`** | **`3/3`** | **`3/3`** |
| `pytest-dev/pytest` | `2` | **`2/2`** | `1/2` | `1/2` | **`2/2`** | `1/2` | **`2/2`** |
| `astropy/astropy` | `1` | **`1/1`** | **`1/1`** | **`1/1`** | **`1/1`** | **`1/1`** | **`1/1`** |
| `psf/requests` | `1` | **`1/1`** | **`1/1`** | **`1/1`** | **`1/1`** | **`1/1`** | **`1/1`** |
| `pylint-dev/pylint` | `1` | **`1/1`** | **`1/1`** | **`1/1`** | **`1/1`** | **`1/1`** | **`1/1`** |
| **Total (`N = 50`)** | **`50`** | **`48/50 (96.0%)`** | **`47/50 (94.0%)`** | **`46/50 (92.0%)`** | **`45/50 (90.0%)`** | **`45/50 (90.0%)`** | **`44/50 (88.0%)`** |

### 5.2 Pass@1 by Difficulty Stratum & Container Architecture

| Stratum | Tasks | `dsh -> molten -> qodercli` | `Pure dsh` | `dsh -> molten -> dsh` | `Qoder native` | `Qoder + molten + dsh` | `Qoder -> molten -> Qoder` |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `<15 min fix` | `20` | **`19/20 (95.0%)`** | `17/20 (85.0%)` | `17/20 (85.0%)` | `17/20 (85.0%)` | `16/20 (80.0%)` | `17/20 (85.0%)` |
| `15 min - 1 hour` | `27` | `26/27 (96.3%)` | **`27/27 (100.0%)`** | `26/27 (96.3%)` | `25/27 (92.6%)` | `26/27 (96.3%)` | `24/27 (88.9%)` |
| `1-4 hours` | `3` | **`3/3 (100.0%)`** | **`3/3 (100.0%)`** | **`3/3 (100.0%)`** | **`3/3 (100.0%)`** | **`3/3 (100.0%)`** | **`3/3 (100.0%)`** |
| `arm64` native images | `30` | **`30/30 (100.0%)`** | **`30/30 (100.0%)`** | `29/30 (96.7%)` | `28/30 (93.3%)` | `29/30 (96.7%)` | `28/30 (93.3%)` |
| `x86_64` emulated images | `20` | **`18/20 (90.0%)`** | `17/20 (85.0%)` | `17/20 (85.0%)` | `17/20 (85.0%)` | `16/20 (80.0%)` | `16/20 (80.0%)` |

### 5.3 Forensic Matrix of All 9 Non-Unanimous / Unresolved Tasks (`41/50` Unanimous Pass)

Across the 50 stratified issues, **41/50 (82.0%) were resolved unanimously by all 6 arms**, 1/50 (`matplotlib__matplotlib-23476`) failed across all 6 arms, and only **8/50** exhibited cross-arm divergence:

| Instance ID | Stratum / Arch | `dsh->qodercli` | `Pure dsh` | `dsh->dsh` | `Qoder native` | `Qoder+dsh` | `Qoder->Qoder` | Behavioral Root Cause |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| `matplotlib-23476` | `<15m` / `x86_64` | FAIL (`$0.027`) | FAIL (`$0.012`) | FAIL (`$0.040`) | FAIL (`$0.026`) | FAIL (`$0.030`) | FAIL (`$0.021`) | Unanimous failure: figure DPI doubling edge-case missed across all 6 arms |
| `django-13794` | `<15m` / `x86_64` | **PASS** (`$0.031`) | **PASS** (`$0.028`) | **PASS** (`$0.031`) | FAIL (`$0.011`) | FAIL (`$0.011`) | FAIL (`$0.007`) | All 3 `h_down=dsh` arms explored 25–40 steps to cover bidirectional lazy-str concat (`f2p 3/3`); 3 `h_down=Qoder` arms stopped at 11–15 steps (`f2p 2/3`) |
| `django-11820` | `<15m` / `arm64` | **PASS** (`$0.015`) | **PASS** (`$0.011`) | FAIL (`$0.017`) | FAIL (`$0.008`) | FAIL (`$0.010`) | FAIL (`$0.010`) | `Ordering` `__pk` lookup validation covered `f2p 2/2` on `Pure dsh` & `dsh -> molten -> qodercli` (`f2p 1/2` on other 4 arms) |
| `sphinx-10614` | `15m-1h` / `arm64` | **PASS** (`$0.037`) | **PASS** (`$0.020`) | **PASS** (`$0.042`) | FAIL (`$0.048`) | **PASS** (`$0.052`) | FAIL (`$0.066`) | 4/6 arms resolved nested SVG relative path depth (all 3 `dsh`-upstream arms + `dsh->qodercli` passed) |
| `pytest-5262` | `<15m` / `x86_64` | **PASS** (`$0.007`) | FAIL (`$0.005`) | FAIL (`$0.005`) | **PASS** (`$0.005`) | FAIL (`$0.009`) | **PASS** (`$0.008`) | All 3 `h_up=qodercli` arms ran full regression tests (`p2p 108/108`); all 3 `h_up=dsh` arms passed `f2p 1/1` but broke 1 existing capture test (`p2p 107/108`) |
| `xarray-6461` | `<15m` / `x86_64` | **PASS** (`$0.048`) | FAIL (`$0.051`) | **PASS** (`$0.039`) | **PASS** (`$0.021`) | **PASS** (`$0.025`) | **PASS** (`$0.019`) | 5/6 arms resolved scalar `where(..., keep_attrs=True)` indexing |
| `django-13401` | `15m-1h` / `x86_64` | **PASS** (`$0.020`) | **PASS** (`$0.017`) | FAIL (`$0.018`) | **PASS** (`$0.016`) | **PASS** (`$0.015`) | **PASS** (`$0.030`) | 5/6 arms implemented abstract model field `__eq__`/`__hash__`/`__lt__` ordering |
| `sphinx-10673` | `15m-1h` / `x86_64` | **PASS** (`$0.048`) | **PASS** (`$0.027`) | **PASS** (`$0.048`) | **PASS** (`$0.026`) | **PASS** (`$0.060`) | TO (`$0.026`) | 5/6 arms resolved builtin toctree directives; `Qoder->Qoder` hit Turn-1 wall-clock timeout leaving an incomplete patch |
| `django-15732` | `15m-1h` / `x86_64` | FAIL (`$0.022`) | **PASS** (`$0.027`) | **PASS** (`$0.055`) | FAIL (`$0.022`) | FAIL (`$0.010`) | FAIL (`$0.025`) | `unique_together` + primary-key migration constraint drop solved by `Pure dsh` & `dsh->dsh` |

Comparing `django-13794` (where the 3 `h_down = dsh` runs explored `25–40` steps to cover all `f2p 3/3` assertions — with `dsh -> molten -> dsh` using plain `edit` rather than `apply_patch`, confirming exploration depth rather than patch-tool syntax) and `pytest-5262` (where all 3 `h_up = qodercli` runs ran full regression verification to preserve `p2p 108/108`) illustrates how downstream trajectory depth and upstream system-prompt regression discipline act independently. Although `dsh -> molten -> qodercli` fell on the passing side of both while missing `django-15732`, its `48/50 (96.0%)` score is **statistically indistinguishable from `Pure dsh` `47/50 (94.0%)` (`+2.0% [-4.0%, +8.0%]`, `McNemar p = 1.0000`, `CONFIDENT_PARITY`)** — demonstrating capability preservation under disaggregation rather than single-run accuracy superiority.

---

## 6. Cross-Suite Synthesis Across 564 Live Agent Trials

Combining the `300`-trial `SWE-bench Verified` 6-arm matrix (`+296` Turn-2 continuation probes) with the `264`-trial 3-run `Six-Dim` stability suite (`+241` Turn-2 continuation probes; [SIX_DIM_3RUN_REPORT.md](SIX_DIM_3RUN_REPORT.md)) across all evaluated arms:

| Suite & Scope | Capability & Stability (All Arms) | Real API USD Cost (`1.00 : 0.02 : 4.00`, All Arms) | Wall-Clock & Control-Plane Overhead |
| :--- | :--- | :--- | :--- |
| **`SWE-bench Verified`** (`50` tasks x `6` arms = `300` trials) | `88.0%–96.0%` (`dsh->qodercli` `48/50`, `Pure dsh` `47/50`, `dsh->dsh` `46/50`, `Qoder native` & `Qoder+dsh` `45/50`, `Qoder->Qoder` `44/50`; **all 4 same-`h_down` pairs `McNemar p = 1.0000`**, `3/4` strict `CONFIDENT_PARITY` `\|95% CI\| <= 8%`, `dsh->dsh` `[-10%, +4%]`; all 9 pairs `p >= 0.1250`) | Native parity `$0.81` vs. `$0.83` (`25:25` tie, `Wilcoxon p = 0.592`); four `molten` arms `$0.99–$1.08` (`+0.09–0.52¢/task` med over same-`h_down` native) | `dsh->dsh` **#1 fastest E2E med `41.5s`** (`1.23s` step), `Pure dsh` `45.0s`, `Qoder native` `48.8s`, `dsh->qodercli` `59.9s`, `Qoder+dsh` `62.5s`, `Qoder->Qoder` `73.6s`; `4,798` MCP calls (`2.0–3.0 ms` resume, `0 / 200` escapes) |
| **`Six-Dim` 3-Run Suite** (`22` tasks x `4` arms x `3` runs = `264` trials) | `Qoder+molten+dsh` `57/66 (86.4%)`, `Qoder native` `56/66 (84.8%)`, `Pure dsh` & `dsh->qodercli` `55/66 (83.3%)`; **all 4 arms tied at `Pass^3 = 18/22 (81.8%)`**; `h_down=Qoder` `+11.1 pp` across `Tier-2 Hard/Frontier` (`9/18` vs. `7/18`) | 4-arm cost floor **`Pure dsh` `$0.594/run` (`$0.0082` med)**; `Qoder+molten+dsh` ties `Qoder native` (**`$0.741/run` vs. `$0.745/run`**, `p = 0.1893`, `-22.2%` lower med `$0.0084` vs. `$0.0108`); `dsh->qodercli` `$0.770/run` (`$0.0125` med, `+29.7%` vs. `Pure dsh`) | 4-arm E2E floor **`Pure dsh` `25.0s` med**; `Qoder+molten+dsh` **`-29.8%` faster E2E med vs. `Qoder native` (`33.7s` vs. `48.0s`, `p = 0.0419`; Tier-2 E2E `-18.3%`, `245.0s` vs. `299.8s`, `p = 0.0342`; Tier-2 pooled hot-step `-48.7%`, `2.54s` vs. `4.95s`, paired `p = 0.0304`)**; `dsh->qodercli` `59.8s`; `1,867` MCP calls (`1.5–3.0 ms` resume, `0 / 132` escapes) |

---

## 7. Methodological Boundaries & Local Reproduction

### 7.1 Honest Architectural Boundaries

1. **When Direct Native Execution Is Optimal**: If a developer runs on a single trusted workstation, already holds a raw BYOK API key for the target model, and requires neither non-API-key subscription attachment, zero-credential container isolation, nor mid-session multi-runtime failover, running `Pure dsh` (`$0.81`, `45.0s`) or `Qoder native` (`$0.83`, `48.8s`) directly is the physical cost floor.
2. **What `molten` Buys for `< 0.5¢ / Task`**: Capability-preserving disaggregation (`CONFIDENT_PARITY`, `Pass^3 = 81.8%`) that enables (a) mounting rich IDEs onto local OAuth/subscription runtimes (`agy acp`, desktop `dsh`, `claude`) that expose no raw API keys, (b) physically excluding credentials from untrusted Docker/worktree sandboxes (`0 / 200` host escapes), (c) mid-session `backend-switch` quota failover under a single `X-Session-Id`, and (d) `-29.8%` faster polyglot E2E responsiveness (`Qoder + molten + dsh`) or `-48.6%` upfront `ctx0` compression (`Qoder -> molten -> Qoder`).

### 7.2 Local Reproduction Commands

```sh
cargo build --release --bin molten

# 1. Run 4-arm 2x2 crossover matrix on stratified SWE-bench Verified [0:50]
python3 benches/swebench_benchmark.py \
  --start 0 --count 50 \
  --output-dir /tmp/molten-swebench-daily/batch1

# 2. Run same-harness identity controls & generate 6-arm merged report
python3 benches/swebench_identity_arms.py --probe
python3 benches/swebench_identity_arms.py \
  --start 0 --count 50 \
  --output-dir /tmp/molten-swebench-daily/batch1
python3 benches/swebench_identity_arms.py \
  --merge-report --start 0 --count 50 \
  --output-dir /tmp/molten-swebench-daily/batch1
```
