# Molten Benchmark Overview & Setup Selection Guide

**English** | [简体中文](BENCHMARK_OVERVIEW.zh-CN.md) | [Full 6-Setup Technical Report](../benches/results/SWEBENCH_6ARM_TECHNICAL_REPORT.md) | [3-Run 264-Trial Report](../benches/results/SIX_DIM_3RUN_REPORT.md)

![Official SWE-bench Verified 6-Setup Benchmark Summary](../assets/readme/swebench-6arm-ablation.png)

## 1. What We Tested & Why We Tested Six Setups

### Systems Under Test

Modern AI coding tools fall into two common styles:

- **Full-Featured IDE / CLI Clients (`Qoder CLI 1.1.112`)**: Includes workspace search, cross-session memory, custom rules, `10` active plugins, `71` skills, diff review prompts, and an **on-demand 3-tool MCP loader** (`mcp_list`, `mcp_get`, `mcp_call`) alongside `26` built-in local tools (`21,159` initial prompt tokens).
- **Compact Terminal Agents (`DeepSeek Harness` / `dsh`)**: Built around a smaller `22`-tool surface (`apply_patch`, `7,338` initial prompt tokens), append-only multi-turn sessions, `1.38`-tool/call parallel batching, and an **upfront 1:1 MCP loader** (`mcp__local_mcp__*`) in `--profile acp` mode.
- **Local Gateway (`molten`, shipped `v0.1` binary)**: A `< 10 MB` local Rust daemon (`:8319`) that connects OpenAI/Anthropic coding clients on the frontend to stateful ACP/CLI runtimes on the backend, forwards client tools over a single local stdio MCP server (`molten mcp-stdio`), and deduplicates repeated multi-turn HTTP chat history.

> **Evaluation Scope**: This overview and the [Full Technical Report](../benches/results/SWEBENCH_6ARM_TECHNICAL_REPORT.md) measure strictly the **shipped single-machine `molten` v0.1 binary (`commit 71be44fc`)** across 564 live runs.

### Why Six Setups Separate Gateway Overhead from Tool Differences

Comparing only `Client A` against `Client A -> molten -> Backend B` mixes together three different effects: **`molten`'s own gateway overhead**, **which frontend tools execute edits**, and **how the backend loads MCP tools**. To separate them cleanly, we ran all six combinations across **564 live coding runs** using the exact same model (**DeepSeek-Flash / `DeepSeek-V4.1-Flash`**, `high` effort, `max_tokens = 256,000`, `1M` context, direct `api.deepseek.com`, offline grading, official `$0.30 / $0.006 / $1.20` per `1M` peak pricing):

- **Suite 1 — Official `SWE-bench/SWE-bench_Verified` (`N = 50` stratified tasks x `6` arms = `300` trials + `296` Turn-2 continuations)**: graded strictly inside unmodified `swebench` Docker containers (`30` `arm64` + `20` `x86_64`).
- **Suite 2 — Multi-Language 3-Run Stability Suite (`22` tasks x `4` arms x `3` runs = `264` trials + `241` continuations)**: **Aider Polyglot** (Rust/Go/Python), **Terminal-Bench 2.1**, and **Terminal-Bench Frontier v4** Docker verifiers.

```mermaid
flowchart LR
  subgraph Pure["2x Direct Baselines ($0.81 vs $0.83 Parity, p=0.592)"]
    DP["Pure dsh<br/>47/50 (94.0%) · $0.81 ($0.0116 med)"]
    QN["Qoder native<br/>45/50 (90.0%) · $0.83 ($0.0117 med)"]
  end

  subgraph Identity["2x Same-Harness Identity Controls"]
    DMD["dsh -> molten -> dsh<br/>46/50 (92.0%) · 41.5s med (p=0.40) · $0.99"]
    QMQ["Qoder -> molten -> Qoder<br/>44/50 (88.0%) · ctx0 -48.6% · $1.00"]
  end

  subgraph Cross["2x Cross-Harness Split-Plane"]
    DMQ["dsh -> molten -> qodercli<br/>48/50 (96.0%, p=1.00 parity) · 7.0K ctx0"]
    QMD["Qoder + molten + dsh<br/>45/50 (90.0%) · Six-Dim -29.8% E2E"]
  end

  DP -->|"Eager 1:1 MCP (+0.11c/task med)"| DMD
  QN -->|"Lazy 3-Tool MCP (49/50 1:1 match)"| QMQ
  DP -->|"dsh tools + Qoder lazy MCP"| DMQ
  QN -->|"Qoder IDE UX + dsh 1.38x batching"| QMD
```

---

## 2. Four Core Questions Answered by the Data

### Question 1: Does inserting `molten` change coding capability?

**No — capability is statistically equivalent (`McNemar p = 1.0000` across all 4 same-`h_down` `molten`-vs-native pairs, with `3/4` pairs meeting strict `|95% CI| <= 8%` `CONFIDENT_PARITY` and `dsh -> molten -> dsh` at `[-10.0%, +4.0%]`; all 9 pairwise `McNemar p >= 0.1250`) and tracks the downstream tool surface (`h_down`) 1:1 across `molten`:**

- On `SWE-bench Verified` (`N = 50`), `dsh -> molten -> qodercli` resolved `48/50 (96.0%)` (`30/30` on `arm64`, `18/20` on `x86_64`, statistically equivalent to `Pure dsh` `47/50 = 94.0%` at `+2.0% [-4.0%, +8.0%]`, `McNemar p = 1.0000`), while `Qoder + molten + dsh` matched `Qoder native` at **`45/50 (90.0%)`** (`0.0% [-6.0%, +6.0%]`, `McNemar p = 1.0000`), `dsh -> molten -> dsh` matched `Pure dsh` within `46/50` vs. `47/50` (`McNemar p = 1.0000`), and `Qoder -> molten -> Qoder` matched `Qoder native` on **49 out of 50 tasks 1-for-1** (`44/50`, `-2.0% [-6.0%, +0.0%]`, `McNemar p = 1.0000`).
- Tool error rates and domain strengths follow `h_down` rather than `h_up`: `h_down = dsh` (`apply_patch`, `0.10%–0.61%` tool errors) leads on surgical Python patches, whereas `h_down = Qoder` (`4.24%–6.65%` tool errors) reverses and leads by **`+11.1 pp` across `Six-Dim Tier-2 Hard/Frontier` (`18` trials/arm)** (`9/18 = 50.0%` on both Qoder-downstream arms vs. `7/18 = 38.9%` on both `dsh`-downstream arms; 3-run `Pass^3 = 18/22 = 81.8%` across all 4 arms).

### Question 2: What actually drives API cost under modern `0.02x` prefix-cache pricing?

**Output & reasoning tokens (`4.00x`) drive `50.0%–81.5%` of suite-total bills (up to `84.7%` on `Tier-2` hard tasks); intact cross-session prefix caching completely erases static prompt `HarnessTax`, and `molten` adds `< 0.1–0.5¢ / task`:**

- **Direct Baseline Parity (`25:25` Tie, `Wilcoxon p = 0.592`)**: With persistent `~/.qoder` / `DSH_HOME` paths, `Qoder native` (`ctx0 = 21,159`, `96.93%` Turn-1 cache hit) and `Pure dsh` (`ctx0 = 7,338`, `95.07%` hit) cost **`$0.83` vs. `$0.81` peak across all 50 SWE-bench tasks** (`$0.0117` vs. `$0.0116` median, exact `25/50` head-to-head split), and all 6 arms hit **`99.16%–99.44%` median cache hit on Turn 2 (`~210` uncached tokens)**.
- **Bounded Sub-Cent Virtualization Tax**: Across `Six-Dim` (`264` trials), standalone `Pure dsh` set the 4-arm cost floor (`$0.594/run`, `$0.0082` med), `Qoder + molten + dsh` matched same-downstream `Qoder native` in total cost (`$0.741` vs. `$0.745/run`, `p = 0.1893`, `-22.2%` lower single-trial median `$0.0084` vs. `$0.0108`), and `dsh -> molten -> qodercli` totaled `$0.770/run` (`$0.0125` med). Across `SWE-bench` (`50` tasks), `molten` arms totaled `$0.99–$1.08` peak (`$0.49–$0.54` off-peak) — only **`+0.09¢ ~ +0.52¢` per-task median** over same-downstream native from `+2.6–4.4` extra verification/discovery turns.

### Question 3: Why do `dsh` and `Qoder` behave differently over `molten`'s uniform MCP server?

`molten` serves one uniform `tools/list` MCP catalog (`crates/molten-mcp/src/stdio.rs:362`), cleanly isolating the upstream client tradeoff:

- **`dsh` Eager 1:1 MCP Injection**: Binds all `26–30` schemas on Step 0 -> zero discovery turns, `+48%` higher parallel tool batching (`0.93 -> 1.38` tools/call), **`41.5s` SWE-bench E2E median** on `dsh -> molten -> dsh` (statistically tied with bare `Pure dsh` `45.0s`, `p = 0.399`), and **`-29.8%` faster `Qoder + molten + dsh` vs. `Qoder native` E2E median on self-contained `Six-Dim` tasks (`33.7s` vs. `48.0s`, `Wilcoxon p = 0.0419`; Tier-2 E2E `-18.3%`, `p = 0.0342`; Tier-2 pooled hot-step `-48.7%`, paired `p = 0.0304`; standalone `Pure dsh` is `25.0s`)**, whereas on large-repository `SWE-bench` tasks `+80%` extra workspace search/test tool calls (`14.1 -> 25.5`/task) shift E2E median to `62.5s` vs. `48.8s`.
- **`Qoder` Lazy 3-Meta-Tool Gateway (`mcp_list/mcp_get/mcp_call`)**: Keeps external MCP schemas off Step 0 -> cuts Qoder upfront `ctx0` by **`-48.6%`** (`21,159 -> 10,876`; `7,040` on `dsh -> molten -> qodercli`) and lowers peak `ctx_max` (`30.3K` vs. `34.1K`), trading `+3.8–4.4` lookup/call steps (`59.9s` / `73.6s` E2E median).

### Question 4: What is `molten`'s own wire, latency, and security footprint?

Across `6,665` live MCP syscalls (`4,798` SWE-bench + `1,867` Six-Dim), loopback `tool_resume` median measured **`2.0–3.0 ms`** (`< 0.2%` of LLM step duration), Turn-1 inbound HTTP bytes dropped **`-99.30% ~ -99.52%`** (`750.84 MB -> 4.15 MB`), Turn-2 continuations (`196` runs) dropped **`-99.60% ~ -99.89%`** (`32.64 MB -> 81.2 KB`), and audited host escapes measured **`0 / 200`**.

---

## 3. Concise 6-Arm Scorecard (`SWE-bench Verified`, `N = 50`)

| Factorial Arm | Pass@1 | E2E Med / Step Med | `ctx0` (`Tools`) | 50-Task Peak USD (Off-Peak / Task Med) | Turn-2 Med Miss (Med Hit) | MCP / `tool_resume` / Escapes |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **`[X-OVER] dsh -> molten -> qodercli`** | **48/50 (96.0%)** | `59.9s` / `1.63s` | **`7,040` (`3`)** | `$1.00` (`$0.50` / `$0.0144`) | `210` (`99.25%`) | `1,146` / `2.0 ms` / **`0`** |
| **`[BASE] Pure dsh`** | **47/50 (94.0%)** | `45.0s` / `1.30s` | `7,338` (`22`) | **`$0.81` (`$0.40` / `$0.0116`)** | **`192` (`99.22%`)** | Native bound |
| **`[ID] dsh -> molten -> dsh`** | **46/50 (92.0%)** | **`41.5s` / `1.23s`** | `9,010` (`26`) | `$0.99` (`$0.49` / `$0.0127`) | `206` (`99.24%`) | `1,195` / `2.0 ms` / **`0`** |
| **`[BASE] Qoder native`** | **45/50 (90.0%)** | `48.8s` / `1.38s` | `21,159` (`26`) | **`$0.83` (`$0.42` / `$0.0117`)** | `210` (**`99.44%`**) | Native bound |
| **`[X-OVER] Qoder + molten + dsh`** | **45/50 (90.0%)** | `62.5s` / `1.51s` | `17,247` (`30`) | `$1.08` (`$0.54` / `$0.0126`) | `215` (`99.37%`) | `1,274` / `3.0 ms` / **`0`** |
| **`[ID] Qoder -> molten -> Qoder`** | **44/50 (88.0%)** | `73.6s` / `1.72s` | **`10,876` (`3`)** | `$1.00` (`$0.50` / `$0.0169`) | `223` (`99.16%`) | `1,183` / `3.0 ms` / **`0`** |

---

## 4. Practical Scenario & Topology Selection Guide

| Scenario | Recommended Topology | Empirical Tradeoff |
| :--- | :--- | :--- |
| **Attach IDE UX to Non-API-Key Subscription Runtimes & Accelerate Polyglot Loops** | `Qoder / Claude Code / Codex -> molten -> dsh / agy` | Zero capability loss (`CONFIDENT_PARITY`, `86.4%` Six-Dim Pass@1); `-29.8%` faster Six-Dim E2E (`$0.74` cost tie), `+0.09¢/task` med SWE tax (`62.5s vs. 48.8s` from `+80%` extra search/test steps) |
| **Surgical Repository Patching with Minimal Upfront Context** | `dsh -> molten -> qodercli` | `48/50 (96.0%)` (`p = 1.00` parity vs. `Pure dsh` `47/50`, `30/30` `arm64`), `0.61%` tool error rate, `7,040` minimal `ctx0`, `+$0.19` over 50 tasks |
| **Zero-Credential Docker Sandboxes & Parallel Worktrees** | `dsh -> molten -> dsh` | **`41.5s` E2E median** (statistically tied with `45.0s` bare, `p = 0.399`), `0 / 200` escapes, zero credentials inside worker containers (`+0.11¢/task` med tax) |
| **Mid-Session Multi-Vendor Quota Failover** | Co-hosted `[acp] + [dsh]` slots | Seamless `backend-switch` under one `X-Session-Id` via `BranchBook v=2` causal digest |
| **Single Trusted Workstation with Raw BYOK API Key (No Isolation Needed)** | **`Pure dsh` or `Qoder native` directly** | Lowest raw cost (`$0.81–$0.83` / 50 tasks, `$0.0116–$0.0117` med) with zero proxy layer needed |
