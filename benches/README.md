# Molten Empirical Benchmark Suites (564 Live Agent Trials)

This directory contains the reproducible evaluation harnesses and audited reports measuring how `molten` v0.1 orthogonally disaggregates monolithic coding harnesses (`s = (m, h)` -> `(m, h_down, h_up)`, cf. *HarnessTax* `arXiv:2612.05657`, *What Does a Harness Buy* `arXiv:2610.04433`, *MiniMax Code* `arXiv:2612.13801`) — evaluating task equivalence, `0.02x` prefix-cache & `4.00x` output economics, Eager vs. Lazy MCP client behavior, wire compression, loopback MCP latency, and zero-escape isolation on unmodified binaries under a locked base model (**DeepSeek-Flash / `DeepSeek-V4.1-Flash`**, `reasoning_effort = high`, `max_tokens = 256000`, `context_window = 1048576`, zero web tools, official `$0.30 / $0.006 / $1.20` per `1M` peak pricing).

> **Scope of Accountability**: All reports in `benches/results/` strictly evaluate the empirical coding effectiveness and systems efficiency of the single-host `molten` v0.1 release baseline; subsequent single-SQLite kernel, unified `/v1/mcp` bus, and AEAD vault convergence changes preserve the same loopback wire protocol and do not alter these recorded trial results.

## Published Reports & Datasets

- **Public Overview & Topology Selection Guide** (reader-friendly walkthrough):
  - English: [../docs/BENCHMARK_OVERVIEW.md](../docs/BENCHMARK_OVERVIEW.md)
  - 简体中文: [../docs/BENCHMARK_OVERVIEW.zh-CN.md](../docs/BENCHMARK_OVERVIEW.zh-CN.md)
- **Suite 1 — Official `SWE-bench/SWE-bench_Verified` 6-Arm Factorial Ablation (`N = 50` tasks x `6` arms = `300` trials + `296` Turn-2 continuations)**:
  - Technical Report (English): [results/SWEBENCH_6ARM_TECHNICAL_REPORT.md](results/SWEBENCH_6ARM_TECHNICAL_REPORT.md)
  - Technical Report (简体中文): [results/SWEBENCH_6ARM_TECHNICAL_REPORT.zh-CN.md](results/SWEBENCH_6ARM_TECHNICAL_REPORT.zh-CN.md)
  - Sanitized Aggregated Dataset: [results/swebench-6arm-summary.json](results/swebench-6arm-summary.json)
  - Harness Scripts: [swebench_benchmark.py](swebench_benchmark.py) and [swebench_identity_arms.py](swebench_identity_arms.py)
- **Suite 2 — Multi-Language 3-Run 6-Dimension Stability Benchmark (`22` tasks x `4` arms x `3` runs = `264` trials + `241` continuations)**:
  - Technical Report (`Pass@1`, `Pass^3`, `ctrf` sub-tests): [results/SIX_DIM_3RUN_REPORT.md](results/SIX_DIM_3RUN_REPORT.md)
  - Harness Script: [six_dim_benchmark.py](six_dim_benchmark.py)
- **Suite 3 — Fast 16-Task Pairwise Regression & Tier-2 Frontier Harness**:
  - Baseline Report & JSON: [results/REPORT.md](results/REPORT.md) · [results/latest-ablation.json](results/latest-ablation.json)
  - Harness Scripts: [harness_ablation.py](harness_ablation.py) · [frontier_hard_ablation.py](frontier_hard_ablation.py)

---

## 1. Official `SWE-bench Verified` 6-Arm Factorial Suite (`300` Trials)

Evaluates 50 deterministically stratified `SWE-bench/SWE-bench_Verified` tasks (`seed = 42` across 10 repositories and 3 difficulty tiers; 30 `arm64` + 20 `x86_64` official Docker evaluation images) with persistent per-arm `--config-dir` / `DSH_HOME` fixtures:

1. **2x Direct Baselines**: `dsh_single` / `Pure dsh` (`47/50 = 94.0%`, `$0.81` peak / `$0.40` off-peak, `$0.0116` med) and `qoder_native` (`45/50 = 90.0%`, `$0.83` peak / `$0.42` off-peak, `$0.0117` med — exact `25:25` head-to-head cost tie with `Pure dsh`, `Wilcoxon p = 0.592`, `96.93%` cache hit).
2. **2x Same-Harness Identity Controls**: `dsh_molten_dsh` (`46/50 = 92.0%` vs. `47/50` `Pure dsh`, `McNemar p = 1.0000`, **`41.5 s` #1 fastest E2E median**, `1.23 s` real step median, `$0.99` peak / `$0.0127` med = `+0.11c/task` tax) and `qoder_molten_qoder` (`44/50 = 88.0%`, `49/50` 1:1 match with `qoder_native`, `CONFIDENT_PARITY` `p = 1.0000`, `ctx0 -48.6%` via Qoder's 3-tool lazy MCP gateway, `$1.00` peak).
3. **2x Cross-Harness Topologies**: `dsh_molten_qoder` (`48/50 = 96.0%`, `30/30` on `arm64`, `7,040` minimal `ctx0`, `CONFIDENT_PARITY` `+2.0% [-4%, +8%]` `p = 1.0000` vs. `Pure dsh`, `$1.00` peak) and `qoder_molten_dsh` (`45/50 = 90.0%`, `CONFIDENT_PARITY` `0.0% [-6%, +6%]` `p = 1.0000` vs. `qoder_native`, `$1.08` peak / `$0.0126` med = `+0.09c/task` median delta).

```sh
cargo build --release --bin molten
python3 benches/swebench_benchmark.py --start 0 --count 50 --output-dir /tmp/molten-swebench-daily/batch1
python3 benches/swebench_identity_arms.py --start 0 --count 50 --output-dir /tmp/molten-swebench-daily/batch1
python3 benches/swebench_identity_arms.py --merge-report --start 0 --count 50 --output-dir /tmp/molten-swebench-daily/batch1
```

## 2. Multi-Language 3-Run Stability Suite (`264` Trials)

Evaluates 3 independent repetitions across **22 tasks** — **10 Aider Polyglot** (Rust/Go/Python), **8 Terminal-Bench 2.1** (6 standard + 2 hard), and **4 Terminal-Bench Frontier v4** Docker-verified systems tasks — demonstrating `86.4%` top pooled `Pass@1` (`Qoder + molten + dsh`), `18/22 (81.8%)` `Pass^3` across all 4 arms, `$0.741` vs. `$0.745/run` cost parity (`-22.2%` lower single-trial median), and **`-29.8%` faster E2E median (`33.7s` vs. `48.0s`, `Wilcoxon p = 0.0419`)**:

```sh
python3 benches/six_dim_benchmark.py --suite tier1 --output-dir /tmp/molten-six-dim-tier1
python3 benches/six_dim_benchmark.py --suite tier2 --output-dir /tmp/molten-six-dim-tier2
```

## 3. Fast 16-Task Smoke & Tier-2 Frontier Sanity Checks

```sh
python3 benches/harness_ablation.py --verify-harness
python3 benches/frontier_hard_ablation.py --verify-harness
```
