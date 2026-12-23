# Molten Benchmark Overview & Topology Selection Guide (Public Edition)

**English** | [简体中文](BENCHMARK_OVERVIEW.zh-CN.md) | [Full 6-Arm Technical Report](../benches/results/SWEBENCH_6ARM_TECHNICAL_REPORT.md) | [3-Run 264-Trial Report](../benches/results/SIX_DIM_3RUN_REPORT.md)

![Official SWE-bench Verified 6-Arm Factorial Ablation](../assets/readme/swebench-6arm-ablation.png)

## 1. Background, Scope & Why Six Arms Are Required

### System Background

Modern AI coding harnesses optimize around two complementary engineering goals:

- **Full-Featured Interactive Engineering Harnesses (`Qoder CLI 1.1.112`)**: Built for full-lifecycle workspace workflows — semantic indexing, persistent cross-session memory, custom rules, `10` active plugins, `71` skills, human-in-the-loop diff approvals, and a built-in **Lazy 3-Tool MCP Client Gateway** (`mcp_list`, `mcp_get`, `mcp_call`) alongside `26` built-in native tools (`ctx0 = 21,159` tokens).
- **Streamlined Stateful Terminal Harnesses (`DeepSeek Harness` / `dsh`)**: Co-designed tightly with the underlying model around a compact `22`-tool surface (`apply_patch`, `ctx0 = 7,338` tokens), strict append-only multi-turn sessions, `1.38`-tool/call parallel batching, and an **Eager 1:1 MCP Client** (`mcp__local_mcp__*`) under native ACP (`--profile acp`) / headless loops.
- **Local Split-Plane Microkernel (`molten`, shipped v0.1 binary)**: A `< 10 MB` local Rust daemon (`:8319`) connecting OpenAI/Anthropic-compatible downstream clients (`h_down`) with stateful upstream ACP/CLI runtimes (`h_up`), uniformly exposing downstream tools via one loopback stdio MCP server (`molten mcp-stdio`) and deduplicating multi-turn HTTP payloads via `BranchBook v=2` prefix digests.

> **Evaluation Scope**: Both this overview and the [Full 6-Arm Technical Report](../benches/results/SWEBENCH_6ARM_TECHNICAL_REPORT.md) evaluate **strictly the task effectiveness and systems efficiency of the shipped local `molten` v0.1 kernel (`commit 71be44fc`)**, making zero claims regarding future multi-host roadmap features beyond what the 564 audited local trials directly measure.

### Why Six Arms Eliminate Confounders

Comparing only `Client A` vs. `Client A + Proxy + Runtime B` cannot separate **microkernel virtualization overhead**, **downstream execution tool friction (`h_down`)**, and **upstream reasoning/MCP client strategy (`h_up`)**. We therefore evaluated all six cells of the `2x2 + 2` factorial matrix across **564 live agent trials** under locked **DeepSeek-Flash (`DeepSeek-V4.1-Flash`, `high` effort, `max_tokens = 256,000`, `1M` context, direct `api.deepseek.com`, zero web tools, official `$0.30 / $0.006 / $1.20` per `1M` peak pricing)**:

- **Suite 1 — Official `SWE-bench/SWE-bench_Verified` (`N = 50` stratified tasks x `6` arms = `300` trials + `296` Turn-2 continuations)**: graded strictly inside unmodified `swebench` Docker containers (`30` `arm64` + `20` `x86_64`).
- **Suite 2 — Multi-Language 3-Run Stability Suite (`22` tasks x `4` arms x `3` runs = `264` trials + `241` continuations)**: **Aider Polyglot** (Rust/Go/Python), **Terminal-Bench 2.1**, and **Terminal-Bench Frontier v4** Docker verifiers.

```mermaid
flowchart LR
  subgraph Pure["2x Direct Baselines ($0.81 vs $0.83 Parity, p=0.592)"]
    DP["Pure dsh<br/>47/50 (94.0%) · $0.81 ($0.0116 med)"]
    QN["Qoder native<br/>45/50 (90.0%) · $0.83 ($0.0117 med)"]
  end

  subgraph Identity["2x Same-Harness Identity Controls"]
    DMD["dsh -> molten -> dsh<br/>46/50 (92.0%) · 41.5s #1 E2E · $0.99"]
    QMQ["Qoder -> molten -> Qoder<br/>44/50 (88.0%) · ctx0 -48.6% · $1.00"]
  end

  subgraph Cross["2x Cross-Harness Split-Plane"]
    DMQ["dsh -> molten -> qodercli<br/>48/50 (96.0%) #1 Pass@1 · 7.0K ctx0"]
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

**No — capability is statistically equivalent (`CONFIDENT_PARITY` across the 3 primary `molten`-vs-native `h_down` pairs with `|95% CI| <= 8%` and `McNemar p = 1.0000`; all 9 pairwise `McNemar p >= 0.1250`) and tracks the downstream tool surface (`h_down`) 1:1 across `molten`:**

- On `SWE-bench Verified` (`N = 50`), `dsh -> molten -> qodercli` achieved **#1 Pass@1 at `48/50 (96.0%)`** (`30/30` on `arm64`, `18/20` on `x86_64`, `+2.0% [-4.0%, +8.0%]` vs. `Pure dsh`), while `Qoder + molten + dsh` matched `Qoder native` at **`45/50 (90.0%)`** (`0.0% [-6.0%, +6.0%]`, `McNemar p = 1.0000`), `dsh -> molten -> dsh` matched `Pure dsh` within `46/50` vs. `47/50` (`McNemar p = 1.0000`), and `Qoder -> molten -> Qoder` matched `Qoder native` on **49 out of 50 tasks 1-for-1** (`44/50`, `-2.0% [-6.0%, +0.0%]`, `McNemar p = 1.0000`).
- Tool error rates and domain strengths follow `h_down` rather than `h_up`: `h_down = dsh` (`apply_patch`, `0.10%–0.61%` tool errors) leads on surgical Python patches, whereas `h_down = Qoder` (`4.24%–6.65%` tool errors) reverses and leads by **`+11.1 pp` on `Six-Dim Tier-2` hard multi-file systems tasks** (`9/18 = 50.0%` on both Qoder-downstream arms vs. `7/18 = 38.9%` on both `dsh`-downstream arms; 3-run `Pass^3 = 18/22 = 81.8%` across all 4 arms).

### Question 2: What actually drives API cost under modern `0.02x` prefix-cache pricing?

**Output & reasoning tokens (`4.00x`) drive `50%–85%` of the bill; intact cross-session prefix caching completely erases static prompt `HarnessTax`, and `molten` adds `< 0.1–0.5¢ / task`:**

- **Direct Baseline Parity (`25:25` Tie, `Wilcoxon p = 0.592`)**: With persistent `~/.qoder` / `DSH_HOME` paths, `Qoder native` (`ctx0 = 21,159`, `96.93%` Turn-1 cache hit) and `Pure dsh` (`ctx0 = 7,338`, `95.07%` hit) cost **`$0.83` vs. `$0.81` peak across all 50 SWE-bench tasks** (`$0.0117` vs. `$0.0116` median, exact `25/50` head-to-head split), and all 6 arms hit **`99.16%–99.44%` median cache hit on Turn 2 (`~210` uncached tokens)**.
- **Bounded Sub-Cent Virtualization Tax**: Across `Six-Dim` (`264` trials), `Qoder + molten + dsh` matched `Qoder native` in total cost (`$0.741` vs. `$0.745/run`, `-22.2%` lower single-trial median `$0.0084` vs. `$0.0108`). Across `SWE-bench` (`50` tasks), `molten` arms totaled `$0.99–$1.08` peak (`$0.49–$0.54` off-peak) — only **`+0.09¢ ~ +0.52¢` per-task median** from `+2.6–4.4` extra verification/discovery turns.

### Question 3: Why do `dsh` and `Qoder` behave differently over `molten`'s uniform MCP server?

`molten` serves one uniform `tools/list` MCP catalog (`crates/molten-mcp/src/stdio.rs:362`), cleanly isolating the upstream client tradeoff:

- **`dsh` Eager 1:1 MCP Injection**: Binds all `26–30` schemas on Step 0 -> zero discovery turns, `+48%` higher parallel tool batching (`0.93 -> 1.38` tools/call), **`41.5s` #1 fastest SWE-bench E2E median** (`dsh -> molten -> dsh`), and **`-29.8%` faster Qoder E2E median on `Six-Dim` (`33.7s` vs. `48.0s`, `Wilcoxon p = 0.0419`; Tier-2 hot-step `-48.7%`, `p = 0.0342`)**.
- **`Qoder` Lazy 3-Meta-Tool Gateway (`mcp_list/mcp_get/mcp_call`)**: Keeps external MCP schemas off Step 0 -> cuts upfront `ctx0` by **`-48.6%`** (`21,159 -> 10,876`; `7,040` on `dsh -> molten -> qodercli`) and lowers peak `ctx_max` (`30.3K` vs. `34.1K`), trading `+3.8–4.4` lookup/call steps (`59.9s` / `73.6s` E2E median).

### Question 4: What is `molten`'s own wire, latency, and security footprint?

Across `6,665` live MCP syscalls (`4,798` SWE-bench + `1,867` Six-Dim), loopback `tool_resume` median measured **`2.0–3.0 ms`** (`< 0.2%` of LLM step duration), Turn-1 inbound HTTP bytes dropped **`-99.30% ~ -99.52%`** (`750.84 MB -> 4.15 MB`), Turn-2 continuations dropped **`-99.60% ~ -99.89%`** (`32.65 MB -> 81.1 KB`), and audited host escapes measured **`0 / 200`**.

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
| **Attach IDE UX to Non-API-Key Subscription Runtimes & Accelerate Polyglot Loops** | `Qoder / Claude Code / Codex -> molten -> dsh / agy` | Zero capability loss (`CONFIDENT_PARITY`, `86.4%` Six-Dim Pass@1); `-29.8%` faster Six-Dim E2E (`$0.74` cost tie), `+0.09¢/task` med SWE tax |
| **Surgical Repository Patching with Minimal Upfront Context** | `dsh -> molten -> qodercli` | `48/50 (96.0%)` top Pass@1 (`30/30` `arm64`), `0.61%` tool error rate, `7,040` minimal `ctx0`, `+$0.19` over 50 tasks |
| **Zero-Credential Docker Sandboxes & Parallel Worktrees** | `dsh -> molten -> dsh` | **`41.5s` #1 fastest E2E median**, `0 / 200` escapes, zero credentials inside worker containers (`+0.11¢/task` med tax) |
| **Mid-Session Multi-Vendor Quota Failover** | Co-hosted `[acp] + [dsh]` slots | Seamless `backend-switch` under one `X-Session-Id` via `BranchBook v=2` causal digest |
| **Single Trusted Workstation with Raw BYOK API Key (No Isolation Needed)** | **`Pure dsh` or `Qoder native` directly** | Lowest raw cost (`$0.81–$0.83` / 50 tasks, `$0.0116–$0.0117` med) with zero proxy layer needed |
