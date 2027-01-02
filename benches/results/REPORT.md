# Molten Tier-1 16-Task Pairwise Smoke Baseline Report (Suite 3)

> **Suite Scope & Authoritative Reports**: This file records the fast 1-run, 16-task **Tier-1 standard smoke regression baseline** (`benches/harness_ablation.py`, `32` trials, without provider-side token/USD metering or Tier-2 Frontier systems tasks). For full statistical equivalence tests (`McNemar` / `Wilcoxon` / `Pass^3`), `0.02x` prefix-cache USD cost attribution, and 6-arm factorial disaggregation across **564 live trials**, see:
> - **Suite 1 (300 Official `SWE-bench Verified` 6-Arm Trials)**: [SWEBENCH_6ARM_TECHNICAL_REPORT.md](SWEBENCH_6ARM_TECHNICAL_REPORT.md) ([简体中文](SWEBENCH_6ARM_TECHNICAL_REPORT.zh-CN.md)) · [swebench-6arm-summary.json](swebench-6arm-summary.json)
> - **Suite 2 (264 Multi-Language 3-Run 6-Dim Stability Trials)**: [SIX_DIM_3RUN_REPORT.md](SIX_DIM_3RUN_REPORT.md)

## 1. Experimental Protocol

- **Run ID**: `ablation-20261220T164351Z` (`2026-12-20T17:04:07.906053+00:00`)
- **Controlled Harness**: `Qoder CLI 1.1.112` (`--dangerously-skip-permissions --reasoning-effort high`)
- **Controlled Base Model**: `DeepSeek-Flash` (`DeepSeek-V4.1-Flash`, fixed reasoning effort `high`)
- **Independent Ablation Variable**:
  - **Arm A (`native_dsh_model`)**: Qoder CLI invoking native `DeepSeek-Flash` (`dfmodel`) directly over stateless HTTP.
  - **Arm B (`molten_dsh_acp`)**: Qoder CLI routed through `molten serve` (`mcp_only = true`) into stateful `dsh --profile acp` (`deepseek-account/deepseek-flash`), with all 15 built-in plugins (14 `tool-*` plugins plus `mcp-resources`) disabled via `dsh-molten.patch.yml`, loopback `molten mcp-stdio` tool inversion, and `BranchBook v=2` prefix delta continuation.
- **Authoritative Benchmark Suites (16 Tasks, 32 Live Agent Runs)**:
  - **Aider Polyglot Coding Benchmark** (`Aider-AI/polyglot-benchmark@7e0611e77b54`, 10 tasks across Rust, Go, Python; graded by official un-ignored unit test suites).
  - **Terminal-Bench 2.1** (`harbor-framework/terminal-bench-2-1@12b7565679ce`, 6 software-engineering, Git forensics, security, and interpreter tasks from the Hugging Face Harness Leaderboard suite; graded by official `pytest` verifiers).

## 2. Headline Effectiveness & Efficiency Summary

| Metric | Qoder + Native DeepSeek-Flash | Qoder + Molten + `dsh --profile acp` | Delta / Observation |
| :--- | ---: | ---: | :--- |
| **Overall Resolve Rate (Pass@1)** | **16/16 (100.0%)** | **16/16 (100.0%)** | **+0.0 pp** |
| Aider Polyglot Pass@1 (10 tasks) | 10/10 (100.0%) | 10/10 (100.0%) | +0.0 pp |
| Terminal-Bench 2.1 Pass@1 (6 tasks) | 6/6 (100.0%) | 6/6 (100.0%) | +0.0 pp |
| Median Task Wall-Clock (Turn 1) | 24.02 s | 21.20 s | -2.82 s |
| Mean Task Wall-Clock (Turn 1) | 50.62 s | 58.35 s | +7.73 s |
| Median Hot Step Latency | 2.43 s | 1.49 s | -0.94 s |
| Median Turn-2 Follow-up (`-r` Resume) | 5.40 s | 5.65 s | +0.25 s |
| Avg Agent Rounds / Task | 6.75 | 11.50 | +4.75 |
| Avg Tool Calls / Task | 5.75 | 10.50 | +4.75 |

## 3. Molten Split-Plane Wire & Prefix-Diet Telemetry

| Split-Plane Audit Dimension | Measured Value | Mechanism |
| :--- | ---: | :--- |
| Turn-1 Downstream Harness HTTP Inbound | `42,639,125` B | Full stateless history + 32 tool schemas resent on every tool round by Qoder |
| Turn-1 Upstream ACP Prompt Sent by Molten | `327,334` B | **-99.2%** via MCP control-plane externalization + 0-byte `tool_resume` |
| Turn-2 Follow-up Downstream HTTP Inbound | `2,795,409` B | Full multi-turn transcript resent by Qoder on `-r <session_id>` |
| Turn-2 Follow-up Upstream ACP Delta (`how="continue"`) | `10,743` B | **-99.62%** via `BranchBook v=2` volatile-stripped prefix digest chain |
| Median `tool_resume` Bridge Overhead | `4.0` ms | Suspended `molten mcp-stdio` callback wake-up latency |
| Loopback MCP Tool Invocations | `168` calls | `0` upstream host sandbox escapes (`100%` `mcp_only` enforcement) |

## 4. Per-Task Pairwise Results

| # | Task ID | Suite | Lang / Domain | Native Pass | Native Time (s) | Native Tools | Molten Pass | Molten Time (s) | Molten Tools | Turn-2 Diet (In -> Prompt) |
| --: | :--- | :--- | :--- | :---: | ---: | ---: | :---: | ---: | ---: | ---: |
| 1 | `polyglot-rust-forth` | aider-polyglot | rust | PASS | 28.9 | 5 | PASS | 24.9 | 7 | `195 KB -> 715 B` |
| 2 | `polyglot-rust-dot-dsl` | aider-polyglot | rust | PASS | 11.3 | 3 | PASS | 12.8 | 6 | `156 KB -> 716 B` |
| 3 | `polyglot-rust-bowling` | aider-polyglot | rust | PASS | 29.3 | 4 | PASS | 26.2 | 10 | `205 KB -> 716 B` |
| 4 | `polyglot-rust-grep` | aider-polyglot | rust | PASS | 18.6 | 4 | PASS | 18.6 | 9 | `215 KB -> 713 B` |
| 5 | `polyglot-go-forth` | aider-polyglot | go | PASS | 24.3 | 5 | PASS | 23.7 | 9 | `175 KB -> 712 B` |
| 6 | `polyglot-go-connect` | aider-polyglot | go | PASS | 42.1 | 5 | PASS | 17.4 | 7 | `155 KB -> 714 B` |
| 7 | `polyglot-go-dominoes` | aider-polyglot | go | PASS | 33.2 | 5 | PASS | 18.7 | 5 | `152 KB -> 715 B` |
| 8 | `polyglot-python-grep` | aider-polyglot | python | PASS | 11.5 | 5 | PASS | 17.2 | 10 | `199 KB -> 715 B` |
| 9 | `polyglot-python-forth` | aider-polyglot | python | PASS | 17.8 | 5 | PASS | 33.0 | 10 | `213 KB -> 716 B` |
| 10 | `polyglot-python-book-store` | aider-polyglot | python | PASS | 11.5 | 5 | PASS | 11.2 | 5 | `153 KB -> 721 B` |
| 11 | `tbench-cancel-async-tasks` | terminal-bench-2.1 | python | PASS | 23.7 | 4 | PASS | 255.8 | 13 | `223 KB -> 720 B` |
| 12 | `tbench-git-leak-recovery` | terminal-bench-2.1 | git | PASS | 15.1 | 6 | PASS | 14.1 | 5 | `161 KB -> 719 B` |
| 13 | `tbench-log-summary-date-ranges` | terminal-bench-2.1 | python | PASS | 18.7 | 4 | PASS | 11.5 | 2 | `160 KB -> 725 B` |
| 14 | `tbench-regex-log` | terminal-bench-2.1 | regex | PASS | 100.5 | 6 | PASS | 54.4 | 5 | `200 KB -> 711 B` |
| 15 | `tbench-polyglot-c-py` | terminal-bench-2.1 | c+python | PASS | 34.3 | 5 | PASS | 30.5 | 5 | `161 KB -> 715 B` |
| 16 | `tbench-schemelike-metacircular-eval` | terminal-bench-2.1 | scheme | PASS | 389.1 | 21 | PASS | 363.6 | 60 | `n/a` |

