# Molten Empirical Benchmark Suites (564 Live Agent Trials)

This directory contains the reproducible evaluation harnesses and audited reports measuring how `molten` v0.1 orthogonally disaggregates monolithic coding harnesses (`s = (m, h)` -> `(m, h_down, h_up)`, cf. *HarnessTax* `arXiv:2612.05657`, *What Does a Harness Buy* `arXiv:2610.04433`, *MiniMax Code* `arXiv:2612.13801`) — evaluating task non-regression, prefix-cache economics, wire compression, loopback MCP latency, and zero-escape isolation on unmodified binaries under a locked base model (**DeepSeek-Flash / DeepSeek-V4.1-Flash**, `reasoning_effort = high`, `max_tokens = 256000`, `context_window = 1048576`, zero web tools).

> **Scope of Accountability**: All reports in `benches/results/` strictly evaluate the empirical coding effectiveness and systems efficiency of the shipped single-host `molten` v0.1 binary, making zero claims regarding future multi-host roadmap features.

## Published Reports & Datasets

- **Public Overview & Topology Selection Guide** (reader-friendly walkthrough):
  - English: [../docs/BENCHMARK_OVERVIEW.md](../docs/BENCHMARK_OVERVIEW.md)
  - 简体中文: [../docs/BENCHMARK_OVERVIEW.zh-CN.md](../docs/BENCHMARK_OVERVIEW.zh-CN.md)
- **Suite 1 — Official `SWE-bench/SWE-bench_Verified` 6-Arm Factorial Ablation (`N = 50` tasks x `6` arms = `300` trials + `296` Turn-2 continuations)**:
  - Technical Report (English): [results/SWEBENCH_6ARM_TECHNICAL_REPORT.md](results/SWEBENCH_6ARM_TECHNICAL_REPORT.md)
  - Technical Report (简体中文): [results/SWEBENCH_6ARM_TECHNICAL_REPORT.zh-CN.md](results/SWEBENCH_6ARM_TECHNICAL_REPORT.zh-CN.md)
  - Sanitized Aggregated Dataset: [results/swebench-6arm-summary.json](results/swebench-6arm-summary.json)
  - Harness Scripts: [swebench_benchmark.py](swebench_benchmark.py) (4-arm `2x2` crossover + official Docker grading) and [swebench_identity_arms.py](swebench_identity_arms.py) (2x same-harness diagonal identity controls: `Qoder -> molten -> Qoder` and `dsh -> molten -> dsh`)
- **Suite 2 — Multi-Language 3-Run 6-Dimension Stability Benchmark (`22` tasks x `4` arms x `3` runs = `264` trials + `240` continuations)**:
  - Technical Report (`Pass@1`, `Pass^3`, `ctrf` sub-tests): [results/SIX_DIM_3RUN_REPORT.md](results/SIX_DIM_3RUN_REPORT.md)
  - Harness Script: [six_dim_benchmark.py](six_dim_benchmark.py)
- **Suite 3 — Fast 16-Task Pairwise Regression & Tier-2 Frontier Harness**:
  - Baseline Report & JSON: [results/REPORT.md](results/REPORT.md) · [results/latest-ablation.json](results/latest-ablation.json)
  - Harness Scripts: [harness_ablation.py](harness_ablation.py) · [frontier_hard_ablation.py](frontier_hard_ablation.py)

---

## 1. Official `SWE-bench Verified` 6-Arm Factorial Suite (`300` Trials)

Eliminates the "borrowed upstream harness" confounder across 50 deterministically stratified `SWE-bench/SWE-bench_Verified` tasks (`seed = 42` across 10 repositories and 3 difficulty tiers; 30 `arm64` + 20 `x86_64` official Docker evaluation images):

1. **2x Direct Baselines**: `qoder_native` (`44/50 = 88.0%`) and `dsh_single` / `Pure dsh` (`47/50 = 94.0%`).
2. **2x Same-Harness Identity Controls**: `qoder_molten_qoder` (`48/50 = 96.0%`, `ctx0 -40.6%` via `26 -> 3` MCP meta-tool externalization, `20/20` on `x86_64`) and `dsh_molten_dsh` (`46/50 = 92.0%`, `1.23 s` real step median, `41.5 s` E2E median).
3. **2x Cross-Harness Topologies**: `qoder_molten_dsh` (`45/50 = 90.0%`, `-29.2%` median / `-13.2%` total effective input vs. `qoder_native`, paired Wilcoxon `p = 0.0450`, `-93.9%` Turn-2 uncached tokens) and `dsh_molten_qoder` (`46/50 = 92.0%`).

```sh
cargo build --release --bin molten
python3 benches/swebench_benchmark.py --start 0 --end 50
python3 benches/swebench_identity_arms.py --start 0 --end 50
```

## 2. Multi-Language 3-Run Stability Suite (`264` Trials)

Evaluates 3 independent repetitions across **22 tasks** — **10 Aider Polyglot** (Rust/Go/Python), **8 Terminal-Bench 2.1** (6 standard + 2 hard), and **4 Terminal-Bench Frontier v4** Docker-verified systems tasks — measuring pooled `Pass@1` (`86.4%` on both `molten` arms), strict 3/3 consistency (`Pass^3 = 81.8%` vs. `77.3%` native), and `-34.4%` effective input reduction (`59/66` trials cheaper):

```sh
python3 benches/six_dim_benchmark.py --runs 3
```

## 3. Fast 16-Task Smoke & Tier-2 Frontier Sanity Checks

For rapid local regression checks (including zero-LLM `nop = 0/16` and `oracle = 16/16` harness integrity gates):

```sh
python3 benches/harness_ablation.py --verify-harness
python3 benches/harness_ablation.py --output-dir benches/results

python3 benches/frontier_hard_ablation.py --verify-harness
python3 benches/frontier_hard_ablation.py --output-dir benches/results
```
