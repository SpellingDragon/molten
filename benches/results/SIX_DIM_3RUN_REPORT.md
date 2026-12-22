# Molten Six-Dimensional Four-Arm Benchmark Analysis Report (3 Runs, 264 Trials)

## 1. Executive Summary & Scope

> **Scope of Accountability**: This report evaluates **only** the empirical task effectiveness and systems efficiency of the shipped local `molten` v0.1 daemon (`mcp_only = true`) across 264 controlled trials. It does not evaluate or claim validation for future `molten` roadmap features beyond single-host split-plane execution.

This report evaluates four agent harness / control-plane topologies on the exact same base model (`DeepSeek-V4.1-Flash` / `deepseek-flash`, `high` reasoning effort, `max_tokens = 256000`, `context_window = 1048576`, direct `https://api.deepseek.com` endpoint, zero sampling overrides) across **22 unmodified open-source coding tasks** repeated **3 independent runs** (**264 full task trials + 240 Turn-2 continuation probes**):

1. **`Qoder native`**: Full-featured Qoder CLI calling `deepseek-flash-bench` directly over stateless HTTP.
2. **`Qoder + molten + dsh`**: Qoder CLI routed through isolated `molten` (`mcp_only = true`, 32 KiB file-read inline cap, commit `e258a35b` streaming keepalive) into stateful `dsh --profile acp`.
3. **`Pure dsh`**: Streamlined standalone `dsh --profile headless` calling `deepseek-account` directly.
4. **`dsh -> molten -> qodercli`**: Inverted-control topology routing `dsh --profile headless` through isolated `molten` (`claude-code` driver) into `qodercli` (`deepseek-flash-bench`).

### Headline Findings (3-Run Pooled, 66 Task-Runs per Arm)

- **Effectiveness & Reliability (`Pass@1` / `Pass^3`)**: Both `molten` bridged arms tied for **#1 overall Pass@1 at 57/66 (86.4%)** and tied alongside `Pure dsh` for **#1 strict 3/3 consistency (`Pass^3`) at 18/22 (81.8%)** (`Qoder native`: 56/66 = 84.8% Pass@1, `Pass^3` 17/22 = 77.3%; `Pure dsh`: 55/66 = 83.3% Pass@1, `Pass^3` 18/22 = 81.8%). On Tier-1 (16 tasks x 3 = 48 trials/arm), `Qoder + molten + dsh`, `Pure dsh`, and `dsh -> molten -> qodercli` all achieved **48/48 (100.0%)** (`Qoder native` 47/48, 97.9%). On ultra-hard Terminal-Bench Frontier v4 (4 tasks x 3 = 12 trials/arm), `Qoder native` and both `molten` arms achieved **3/12 (25.0%)** compared to `1/12 (8.3%)` on standalone `Pure dsh`.
- **Real DeepSeek API Token & Cost Efficiency (Direct Provider Metering)**: Compared against `Qoder native` on the exact same Qoder client and direct DeepSeek endpoint, `Qoder + molten + dsh` cut **Turn-1 effective input (`uncached_in + 0.1 * cache_read`) by -34.4%** (`1,444.7K` vs `2,202.3K` per run), cut **Turn-1 uncached input by -62.8%** (`271.7K` vs `730.1K`), raised **Turn-1 cache hit rate from 95.27% to 97.74%**, and cut **Turn-2 continuation uncached input by 12.9x** (`5,493` at 99.33% cache hit vs `71,121` at 92.82%). Head-to-head across all 66 paired trials, `Qoder + molten + dsh` had lower effective input than `Qoder native` on **59/66 (89.4%)** trials. `Pure dsh` remained the lowest absolute token baseline (`1,025.1K` effective input/run) solely because `dsh` itself declares a smaller client tool catalog (`21.2 KB` / 24 tools vs Qoder's `68.2 KB` / 32-36 tools).
- **End-to-End Duration & Step Responsiveness**: `Pure dsh` achieved the shortest absolute E2E duration (`25.0s` median / `97.0s` mean). Between Qoder-client arms, `Qoder + molten + dsh` delivered **-34.8% faster hot-step latency overall** (`1.80s` vs `2.76s`; **-49.1%** on Tier-2 hard tasks: `2.54s` vs `4.99s`), **-12.0% faster E2E median** (`33.7s` vs `38.3s`), and beat `Qoder native` E2E on exactly **33/66 (50.0%)** trials, while trailing slightly in E2E mean (`121.8s` vs `116.7s`, `+4.4%`) due to taking `+2.7` more average steps on long exploratory trajectories.
- **Control-Plane Overhead & Isolation**: Across 132 bridged trials (1,797 total MCP loopback inversions), `molten` incurred only **3.0 ms** median `tool_resume` latency (`Qoder + molten + dsh`) and **1.5 ms** (`dsh -> molten -> qodercli`), compressed Turn-1 inbound HTTP payloads by **-99.42% / -99.32%**, slimmed Turn-2 continuation payloads by **-99.68% / -99.87%**, and recorded **0 host sandbox escapes**, **0 API errors**, and **0 length truncations**.

---

## 2. Experimental Protocol & Parameter Alignment

### Benchmark Composition (22 Verified Tasks, 0/22 `nop` and 22/22 `oracle` Gate)

| Tier | Suite | Tasks | Verifier | Timeout |
| :--- | :--- | :---: | :--- | :---: |
| **Tier-1 (Standard)** | Aider Polyglot (`7e0611e77b54`) | 10 (Rust x4, Go x3, Python x3) | `cargo test` / `go test` / `unittest` | 300s |
| **Tier-1 (Standard)** | Terminal-Bench 2.1 (`12b7565679ce`) | 6 (`cancel-async-tasks`, `git-leak-recovery`, `log-summary-date-ranges`, `regex-log`, `polyglot-c-py`, `schemelike-metacircular-eval`) | Official `pytest` | 300s (480s `schemelike`) |
| **Tier-2 (Non-Saturated)** | Terminal-Bench Frontier v4 (`3bfa2d171614`) | 4 (`wal-recovery-ordering` 97t, `cargo-flight-dispatch` 40t, `session-window-debug` 10t, `interleaved-vigenere` 6t; 153 sub-tests) | Official Docker `tests/Dockerfile` + `ctrf.json` | 480s-540s |
| **Tier-2 (Non-Saturated)** | Terminal-Bench 2.1 Hard (`12b7565679ce`) | 2 (`circuit-fibsqrt` 3t, `polyglot-rust-c` 1t; 4 sub-tests) | Official `pytest` | 420s-480s |

Note: Two additional Frontier v4 tasks (`data-anonymization` exceeding 600s verifier runtime under Colima virtiofs, and `shadow-relay` requiring a Harbor collect-hook `/tmp/agent.patch`) were excluded at the zero-LLM oracle gate prior to all 3 runs.

### Strict Four-Arm Parameter Alignment

| Parameter | `Qoder native` | `Qoder + molten + dsh` | `Pure dsh` | `dsh -> molten -> qodercli` |
| :--- | :---: | :---: | :---: | :---: |
| Base Model | `deepseek-flash` (`DeepSeek-V4.1-Flash`) | `deepseek-flash` | `deepseek-flash` | `deepseek-flash` |
| Provider Endpoint | `https://api.deepseek.com` | `https://api.deepseek.com` | `https://api.deepseek.com` | `https://api.deepseek.com` |
| Reasoning Effort | `high` | `high` | `high` | `high` |
| Max Output Tokens | `256000` | `256000` | `256000` | `256000` |
| Context Window | `1048576` | `1048576` | `1048576` | `1048576` |
| Sampling Overrides | None (model default) | None (model default) | None (model default) | None (model default) |
| Real Token Source | Transparent loopback DeepSeek HTTP proxy (`stream_options.include_usage`) | `dsh` `session.v4.jsonl.zstd` provider usage | `dsh` `session.v4.jsonl.zstd` provider usage | Transparent loopback DeepSeek HTTP proxy |
| Concurrency | 2 arms/task, fresh workspace/config/daemon per trial | Same | Same | Same |

---

## 3. Master Six-Dimensional Scorecard

### 3.1 Combined All 22 Tasks (3 Runs = 66 Trials per Arm, 264 Total)

| Dimension | Metric | `Qoder native` | `Qoder + molten + dsh` | `Pure dsh` | `dsh -> molten -> qodercli` |
| :--- | :--- | :---: | :---: | :---: | :---: |
| **1. Effectiveness** | Pooled Pass@1 (`runs`) | 56/66 (84.8%) `[18,19,19]` | **57/66 (86.4%)** `[20,18,19]` | 55/66 (83.3%) `[18,19,18]` | **57/66 (86.4%)** `[19,18,20]` |
| | Per-Run Pass@1 (`mean +/- sd`) | 84.8 +/- 2.6% | **86.4 +/- 4.5%** | 83.3 +/- 2.6% | **86.4 +/- 4.5%** |
| | Pass@3 (>=1 pass in 3 runs) | **21/22 (95.5%)** | 20/22 (90.9%) | 19/22 (86.4%) | 20/22 (90.9%) |
| | Strict `Pass^3` (3/3 consistent) | 17/22 (77.3%) | **18/22 (81.8%)** | **18/22 (81.8%)** | **18/22 (81.8%)** |
| | Timeouts / Non-TO Crashes | 6 / 1 | 6 / **0** | **4** / **0** | 7 / **0** |
| **2. Latency** | Turn-1 Wall (Median / Mean) | 31.7s / 110.5s | 28.9s / 115.3s | **21.9s / 94.3s** | 28.3s / 115.6s |
| | E2E T1+T2 Wall (Median / Mean) | 38.3s / 116.7s | 33.7s / 121.8s | **25.0s / 97.0s** | 36.2s / 123.2s |
| | E2E Total per Run (`mean +/- sd`) | 2567.1 +/- 154.2s | 2679.2 +/- 56.8s | **2133.5 +/- 288.4s** | 2709.4 +/- 52.1s |
| | Cold First Event Median | 3.44s | 4.49s | **3.06s** | 8.23s |
| | Hot Step Median (samples) | 2.76s (794) | **1.80s (975)** | 2.75s (683) | 2.31s (872) |
| | Turn-2 Continuation Median (n) | 6.93s (59) | 7.20s (60) | **2.85s (62)** | 8.38s (59) |
| **3. Trajectory** | Steps Mean (3-Run Total) | **12.15 (802)** | 14.85 (980) | 12.48 (824) | 14.32 (945) |
| | Tool Calls Mean (3-Run Total) | **11.15 (736)** | 13.85 (914) | 11.48 (758) | 13.32 (879) |
| | Tool Errors Total (Error Rate) | 34 (4.62%) | 62 (6.78%) | **0 (0.00%)** | 1 (0.11%) |
| **4. Real Tokens** | Initial Context `ctx0` Median | 26,976 | 18,272 (-32.3%) | **7,310** | 11,683 |
| | Turn-1 Uncached In / Run (`mean +/- sd`) | 730,135 +/- 25,059 | 271,737 +/- 4,900 (**-62.8%**) | **221,831 +/- 11,440** | 636,085 +/- 18,218 |
| | Turn-1 Cache Read / Run (Hit %) | 14.72M (95.27%) | 11.73M (**97.74%**) | **8.03M** (97.31%) | 12.31M (95.09%) |
| | Turn-1 Output / Run (`mean +/- sd`) | 451,101 +/- 4,226 | 490,892 +/- 14,651 | **399,095 +/- 23,613** | 502,245 +/- 13,441 |
| | Turn-1 Raw Total Tokens / Run | 15.90M | 12.49M (-21.4%) | **8.65M** | 13.44M (-15.5%) |
| | **Turn-1 Effective Input / Run** (`in+0.1x cr`) | 2,202,251 +/- 128,481 | **1,444,712 +/- 305,535 (-34.4%)** | **1,025,052 +/- 37,685** | 1,866,720 +/- 33,013 (-15.2%) |
| | Turn-2 Uncached / Run (Cache Hit %) | 71,121 (92.82%) | **5,493 (99.33%)** | **3,950** (99.32%) | 69,635 (90.88%) |
| | Length Truncations / API Errors | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |
| **5. Control Plane** | MCP Inversions (3-Run Total) / `tool_resume` | N/A | 918 / **3.0 ms** | N/A | 879 / **1.5 ms** |
| | Turn-1 Inbound HTTP Reduction | N/A | `223.3 MB -> 1.29 MB` (**-99.42%**) | N/A | `125.7 MB -> 0.86 MB` (**-99.32%**) |
| | Turn-2 Prefix Diet (n) | N/A | `12.82 MB -> 41.5 KB` (**-99.68%**, n=60) | N/A | `6.39 MB -> 8.55 KB` (**-99.87%**, n=59) |
| **6. Authority** | Host Escapes / Downstream Sovereignty | Native bound | **0** / Qoder preserved | Native bound | **0** / `dsh` preserved |

---

### 3.2 Tier-1 Standard Coding Suite (16 Tasks x 3 Runs = 48 Trials per Arm)

| Metric | `Qoder native` | `Qoder + molten + dsh` | `Pure dsh` | `dsh -> molten -> qodercli` |
| :--- | :---: | :---: | :---: | :---: |
| Pass@1 (`runs`) / `Pass^3` | 47/48 (97.9%) `[15,16,16]` / 15/16 | **48/48 (100.0%)** `[16,16,16]` / **16/16** | **48/48 (100.0%)** `[16,16,16]` / **16/16** | **48/48 (100.0%)** `[16,16,16]` / **16/16** |
| Turn-1 Wall (Med / Mean / Run Sum) | 19.9s / 62.9s / 1007.1s | 19.5s / 64.5s / 1031.3s | **14.6s / 47.6s / 761.1s** | 23.4s / 67.4s / 1078.6s |
| E2E Wall (Med / Mean / Run Sum) | 26.0s / 68.8s / 1100.0s | 24.6s / 70.7s / 1130.6s | **17.5s / 50.2s / 802.7s** | 30.4s / 74.6s / 1193.1s |
| Cold / Hot Step / Turn-2 Medians | 3.41s / 1.75s / 5.94s | 4.45s / **1.56s** / 6.71s | **2.98s** / 1.63s / **2.61s** | 8.53s / 1.84s / 7.76s |
| Steps / Tools Mean (Tool Error Rate) | **8.04 / 7.04** (5.62%) | 10.44 / 9.44 (6.40%) | 8.88 / 7.88 (**0.00%**) | 10.04 / 9.04 (**0.00%**) |
| `ctx0` Median | 26,947 | 18,141 (-32.7%) | **7,164** | 11,602 |
| Turn-1 Uncached / Cache Hit % | 486.5K (90.40%) | 157.0K (**96.67%**) | **122.0K** (94.91%) | 421.9K (91.89%) |
| Turn-1 Output / Raw Total per Run | 128.0K / 5.19M | 152.4K / 4.87M | **108.1K / 2.50M** | 164.1K / 5.36M |
| **Turn-1 Effective Input / Run** | 944,506 +/- 103,474 | **612,661 +/- 101,812 (-35.1%)** | **349,390 +/- 28,010** | 899,803 +/- 94,418 (-4.7%) |
| Turn-2 Uncached / Run (Hit %) | 53,030 (90.75%) | 4,457 (**99.01%**) | **2,894** (98.89%) | 51,917 (87.09%) |
| MCP Inversions / `tool_resume` / T2 Diet | N/A | 454 / 3.0 ms / -99.59% | N/A | 434 / **1.0 ms** / **-99.77%** |

---

### 3.3 Tier-2 Non-Saturated Frontier & Hard Suite (6 Tasks x 3 Runs = 18 Trials per Arm)

| Metric | `Qoder native` | `Qoder + molten + dsh` | `Pure dsh` | `dsh -> molten -> qodercli` |
| :--- | :---: | :---: | :---: | :---: |
| Pass@1 (`runs`) | **9/18 (50.0%)** `[3,3,3]` | **9/18 (50.0%)** `[4,2,3]` | 7/18 (38.9%) `[2,3,2]` | **9/18 (50.0%)** `[3,2,4]` |
| Pass@3 / `Pass^3` | **5/6 (83.3%)** / 2/6 | 4/6 (66.7%) / 2/6 | 3/6 (50.0%) / 2/6 | 4/6 (66.7%) / 2/6 |
| Canonical Sub-tests (471 max, Macro) | 430/471 (91.3%, **86.3%**) | 336/471* (71.3%, 78.1%) | **436/471 (92.6%**, 85.8%) | 427/471 (90.7%, 82.1%) |
| Turn-1 Wall (Med / Mean / Run Sum) | 194.6s / 237.2s / 1423.0s | 236.3s / 250.8s / 1504.9s | **207.9s / 218.9s / 1313.4s** | 209.3s / 244.1s / 1464.5s |
| E2E Wall (Med / Mean / Run Sum) | 207.8s / 244.5s / 1467.0s | 245.0s / 258.1s / 1548.6s | **211.2s / 221.8s / 1330.8s** | 219.9s / 252.7s / 1516.3s |
| Cold / Hot Step / Turn-2 Medians | 4.67s / 4.99s / 7.90s | 6.32s / **2.54s (-49.1%)** / 7.58s | **3.18s** / 4.75s / **3.03s** | 7.64s / 3.49s / 9.30s |
| Steps / Tools Mean (Tool Error Rate) | 23.11 / 22.11 (3.77%) | 26.61 / 25.61 (7.16%) | **22.11 / 21.11 (0.00%)** | 25.72 / 24.72 (0.22%) |
| `ctx0` Median | 27,123 | 18,422 (-32.1%) | **7,462** | 11,945 |
| Turn-1 Uncached / Cache Hit % | 243.6K (97.65%) | 114.8K (**98.43%**) | **99.9K** (98.30%) | 214.2K (97.23%) |
| Turn-1 Output / Raw Total per Run | 323.1K / 10.71M | 338.5K / 7.63M | **291.0K / 6.15M** | 338.2K / 8.08M |
| **Turn-1 Effective Input / Run** | 1,257,744 +/- 113,693 | **832,051 +/- 234,897 (-33.8%)** | **675,662 +/- 21,411** | 966,917 +/- 66,885 (-23.1%) |
| Turn-2 Uncached / Run (Hit %) | 18,091 (95.66%) | **1,036 (99.72%)** | 1,056 (99.67%) | 17,718 (95.10%) |
| MCP Inversions / `tool_resume` / T2 Diet | N/A | 464 / 4.0 ms / -99.80% | N/A | 445 / **2.0 ms** / **-99.94%** |

*Note: On `tb4-wal-recovery-ordering` Run 2, `Qoder + molten + dsh` failed the early structural gate (`0/97` sub-tests counted in canonical micro total), which accounts for the entire micro-test gap relative to `Qoder native` (`145` and `144` in Runs 1 and 3, matching `Qoder native`'s `142-145`).*

---

### 3.4 Four-Suite Stratified Breakdown (3-Run Pooled)

| Sub-Suite (Trials/Arm) | Arm | Pass@1 | E2E Med / Mean | Hot Step | Eff. Input / Run | Output / Run |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: |
| **Aider Polyglot-10** (30) | `Qoder native` | 30/30 (100%) | 23.2s / 25.4s | 1.42s | 458.5K | 27.5K |
| | `Qoder + molten + dsh` | 30/30 (100%) | 23.3s / 24.1s | **1.05s** | 197.6K (**-56.9%**) | 24.4K (**-11.1%**) |
| | `Pure dsh` | 30/30 (100%) | **16.5s / 16.9s** | 1.10s | **117.4K** | **21.8K** |
| | `dsh -> molten -> qodercli` | 30/30 (100%) | 29.0s / 28.9s | 1.36s | 367.1K (-19.9%) | 30.5K |
| **Terminal-Bench 2.1-6** (18) | `Qoder native` | 17/18 (94.4%) | **48.7s** / 141.1s | 2.32s | 486.0K | 100.6K |
| | `Qoder + molten + dsh` | **18/18 (100%)** | 78.5s / 148.3s | **2.11s** | 415.1K (-14.6%) | 128.0K |
| | `Pure dsh` | **18/18 (100%)** | 50.8s / **105.6s** | 2.41s | **232.0K** | **86.3K** |
| | `dsh -> molten -> qodercli` | **18/18 (100%)** | 76.0s / 150.7s | 2.53s | 532.7K (+9.6%) | 133.6K |
| **TB-Frontier v4-4** (12) | `Qoder native` | **3/12 (25.0%)** | 249.8s / 297.7s | 5.33s | 1,102.7K | 267.6K |
| | `Qoder + molten + dsh` | **3/12 (25.0%)** | 268.1s / 309.8s | **2.68s** | 741.2K (**-32.8%**) | 282.4K |
| | `Pure dsh` | 1/12 (8.3%) | **226.7s / 263.6s** | 5.84s | **611.4K** | **241.1K** |
| | `dsh -> molten -> qodercli` | **3/12 (25.0%)** | 267.5s / 291.6s | 3.68s | 838.8K (-23.9%) | 267.3K |
| **TB-2.1 Hard-2** (6) | `Qoder native` | 6/6 (100%) | **135.7s / 138.2s** | 2.63s | 155.0K | 55.4K |
| | `Qoder + molten + dsh` | 6/6 (100%) | 137.7s / 154.7s | 2.11s | 90.8K (**-41.4%**) | 56.1K |
| | `Pure dsh` | 6/6 (100%) | 143.3s / **138.2s** | **2.08s** | **64.3K** | **49.9K** |
| | `dsh -> molten -> qodercli` | 6/6 (100%) | 179.5s / 175.0s | 2.60s | 128.1K (-17.3%) | 70.8K |

---

## 4. Deep-Dive Engineering Analysis Across All 6 Dimensions

### Dimension 1: Effectiveness & Flakiness (Why 3 Runs Mattered)

- **Tier-1 saturation vs real reliability edge**: Once `maxOutputTokens` was aligned to `256000`, `Qoder + molten + dsh`, `Pure dsh`, and `dsh -> molten -> qodercli` achieved **48/48 (100.0%)** with zero variance across 3 runs. `Qoder native` dropped 1 trial (`tbench-schemelike-metacircular-eval` Run 1 exited with `rc=143` at 334.1s).
- **Tier-2 single-run noise vs 3-run truth**: On the four ultra-hard Frontier v4 tasks, single-run variance swung Pass@1 by 1-2 tasks (`Qoder + molten + dsh` scored `[4, 2, 3]` / 6; `dsh -> molten -> qodercli` scored `[3, 2, 4]` / 6). Averaged across 3 runs, **both `molten` topologies tied `Qoder native` at 9/18 (50.0%)** and clearly outperformed standalone `Pure dsh` (7/18, 38.9% -- specifically `1/12` vs `3/12` on the four Frontier v4 tasks).
- **Hardest Frontier v4 tasks show complementary strengths**:
  - `tb4-wal-recovery-ordering` (6h-expert, 97 sub-tests): Both `molten` arms passed **2/3** runs (`97/97`), while both native single-harness arms passed only **1/3** (`95-96/97` on failed runs).
  - `tb4-cargo-flight-dispatch` (2.5h-expert, 40 sub-tests): All four arms saturated near `32-35/40` (`0/3` binary pass across all 12 trials) on the exact same weight/feasibility edge cases.
  - `tb4-session-window-debug` (8h-expert, 10 sub-tests): `Qoder native`, `Qoder + molten + dsh`, and `dsh -> molten -> qodercli` each solved `10/10` on **1/3** runs (with `7-9/10` on remaining runs), while `Pure dsh` scored `0/3` (`9, 8, 7 / 10`).
  - `tb4-interleaved-vigenere` (2h-expert, 6 sub-tests): Only `Qoder native` passed on Run 3 (`6/6`), while `Pure dsh` reached `5/6` on Run 2; all other runs hit the 480s timeout at `2/6`.

### Dimension 2: End-to-End Duration & Step Responsiveness

- **Why `Qoder + molten + dsh` wins hot-step latency (-34.8% overall, -49.1% on Tier-2) yet ties/trails slightly in mean E2E (+4.4%)**:
  - `Qoder + molten + dsh` keeps a stateful upstream ACP session warm and transmits only deltas, cutting per-step wait time to **`1.80s`** (`1.05s` on Polyglot, `2.54s` on Tier-2 vs `Qoder native`'s `4.99s`).
  - Its E2E **median** (`33.7s`) beats `Qoder native` (`38.3s`) by **-12.0%**, and on Aider Polyglot its E2E **mean** (`24.1s`) beats `Qoder native` (`25.4s`) by **-5.1%**.
  - However, `dsh --profile acp` tends to decompose long systems tasks into finer-grained tool calls (`+2.7` extra steps/task on average), which adds ~5s to the 22-task E2E mean (`121.8s` vs `116.7s`, head-to-head E2E split exactly `33/66` vs `33/66`).
- **Why `Pure dsh` has the lowest E2E latency (`25.0s` median / `97.0s` mean)**: Single process, `3.06s` cold start, `2.85s` Turn-2 continuation, and smaller `7.3K` initial context.
- **Why `dsh -> molten -> qodercli` has the highest cold start (`8.23s`)**: Upstream `qodercli` is a heavy Electron-as-Node runtime invoked via `claude-code` `stream-json` subprocess mode; once running, its hot-step latency (`2.31s`) is actually **faster than both `Qoder native` (`2.76s`) and `Pure dsh` (`2.75s`)**, and its `tool_resume` overhead is only **`1.5 ms`**.

### Dimension 3: Trajectory & Tool Execution Quality

- **Tool error rate tracks the downstream harness, not `molten`**:
  - Both `dsh`-downstream arms achieved near-zero tool errors across 1,637 tool calls: `Pure dsh` **`0/758 (0.00%)`** and `dsh -> molten -> qodercli` **`1/879 (0.11%)`**.
  - Both Qoder-downstream arms had higher tool error rates (`Qoder native` `34/736 = 4.62%`, `Qoder + molten + dsh` `62/914 = 6.78%`), primarily from Qoder's stricter `Edit` exact-match and `Read` diagnostic checks when the model probes files.

### Dimension 4: Real DeepSeek API Token & Cost Efficiency (Biggest Surprise of the Benchmark)

With all four arms metered directly at `https://api.deepseek.com` under identical `256000` / `high` parameters, the true token economics are unambiguous:

1. **`Qoder + molten + dsh` saves -34.4% effective input tokens vs `Qoder native` (winning 59/66 = 89.4% of paired trials)**:
   - On Polyglot-10: **-56.9%** effective input (`197.6K` vs `458.5K`) AND **-11.1%** output (`24.4K` vs `27.5K`).
   - On Tier-1 (16 tasks): **-35.1%** effective input (`612.7K` vs `944.5K`).
   - On Tier-2 Hard (6 tasks): **-33.8%** effective input (`832.1K` vs `1,257.7K`), with raw total tokens down **-28.8%** (`7.63M` vs `10.71M`).
   - On Turn-2 continuation (60 probes): **-92.3% uncached input** (`5,493` vs `71,121` per run; **99.33%** vs `92.82%` cache hit).
   - **Root cause**: `Qoder native` sends `26,976` median initial tokens (`~125 KB` JSON) and injects volatile per-turn reminders/hooks over stateless HTTP, dropping its Turn-1 cache hit rate to `90.40%` on Tier-1 (`95.27%` overall) and burning `730.1K` uncached input tokens/run. `molten` strips volatile scaffolding and externalizes oversized history blocks (`ctx0` drops to `18,272`, **-32.3%**), while holding the upstream ACP prefix rock-steady (`97.74%` Turn-1 / `99.33%` Turn-2 cache hit), cutting uncached input by **-62.8%** (`271.7K` vs `730.1K`).
   - **Combined Input + Output bill impact**: Even though `Qoder + molten + dsh` emits `+8.8%` more output tokens (`490.9K` vs `451.1K`), under standard DeepSeek pricing ratios (`1 : 0.1 : 1.5` to `1 : 0.1 : 4` for uncached-in : cache-read : output), `Qoder + molten + dsh` reduces total API spend by **-15% to -24%** compared to `Qoder native` (and by **-45% to -55%** on short/medium Polyglot tasks).
2. **`dsh -> molten -> qodercli` also beats `Qoder native` on effective input (-15.2%, `1,866.7K` vs `2,202.3K`)**: Downstream `dsh` exposes a leaner tool catalog (`ctx0 = 11,683`), though upstream `qodercli` still carries its own internal prompt overhead and resets its HTTP prefix slightly more often (`95.09%` Turn-1 / `90.88%` Turn-2 cache hit).
3. **Why `Pure dsh` stays lowest in absolute tokens (`1,025.1K` eff_in, `399.1K` output)**: `Pure dsh` starts at `ctx0 = 7,310` because `dsh` natively exposes only 24 compact tools (`21.2 KB`) and a `5.2 KB` system prompt. Because `molten` intentionally respects control-plane boundaries (forwarding downstream Qoder's 32-36 tools transparently without destructive prompt/schema surgery), `Qoder + molten + dsh` retains full Qoder capability while still eliminating one-third of Qoder's native token cost.

### Dimension 5 & 6: Control-Plane Reliability & Engineering Fixes Validated During Benchmarking

Three concrete engineering issues were discovered, diagnosed, fixed, and verified during this campaign:

1. **Custom model output cap mismatch (`8192` -> `256000`)**: Before parameter alignment, `deepseek-flash-bench`'s default `maxOutputTokens = 8192` caused 11 `finish_reason="length"` truncations on high-effort reasoning steps (crashing `tb4-wal-recovery-ordering` and `tbench-schemelike`). Aligning all four arms to `256000` / `1048576` eliminated **100%** of truncations (**0/264** across all 3 runs).
2. **Python 3.15 proxy SSE buffering (`read(4096)` -> `read1(4096)`)**: In Python 3.15, `HTTPResponse.read(4096)` buffered small SSE chunks until 4 KiB accumulated. Switching `MeteringRelay` and `DeepSeekMeteringProxy` to `read1(4096)` restored true sub-millisecond streaming passthrough.
3. **Slow upstream step keepalive (`molten` commit `e258a35b`)**: Because `dsh --profile acp` emits `agent_thought_chunk` only upon committing an entire `assistant/message` step, a >180s deep-thinking step on `tb4-session-window-debug` initially triggered Qoder CLI's 180s first-semantic-payload timeout (which ignored both SSE `: keepalive` comments and empty OpenAI `delta: {}` chunks). Commit `e258a35b` (15s transport keepalive + a single minimal reasoning payload after 30s without semantic output + downstream disconnect detection) resolved the disconnect completely on rerun (`240.0s`, `rc=0`, `0` tool errors, Turn-2 `-99.81%`).

---

## 5. Complete 22-Task x 3-Run Stability Matrix

Format per cell: `Pass/3` (with Tier-2 canonical sub-test counts `[r1,r2,r3/total]`), mean E2E wall time, mean Turn-1 effective input tokens.

| Task | Tier | `Qoder native` | `Qoder + molten + dsh` | `Pure dsh` | `dsh -> molten -> qodercli` |
| :--- | :---: | :---: | :---: | :---: | :---: |
| `polyglot-rust-forth` | T1 | 3/3 / 38.6s / 50.8K | 3/3 / 34.6s / 21.7K | 3/3 / 22.7s / 13.2K | 3/3 / 34.8s / 38.1K |
| `polyglot-rust-dot-dsl` | T1 | 3/3 / 19.5s / 39.7K | 3/3 / 20.3s / 17.3K | 3/3 / 14.9s / 9.9K | 3/3 / 23.6s / 32.1K |
| `polyglot-rust-bowling` | T1 | 3/3 / 32.7s / 43.1K | 3/3 / 28.9s / 20.1K | 3/3 / 18.4s / 14.1K | 3/3 / 28.8s / 35.8K |
| `polyglot-rust-grep` | T1 | 3/3 / 19.9s / 44.7K | 3/3 / 21.4s / 23.7K | 3/3 / 12.9s / 14.3K | 3/3 / 25.7s / 41.4K |
| `polyglot-go-forth` | T1 | 3/3 / 28.9s / 48.9K | 3/3 / 26.3s / 19.8K | 3/3 / 20.5s / 10.5K | 3/3 / 33.1s / 38.2K |
| `polyglot-go-connect` | T1 | 3/3 / 22.7s / 40.8K | 3/3 / 23.8s / 15.8K | 3/3 / 18.4s / 9.6K | 3/3 / 25.0s / 30.2K |
| `polyglot-go-dominoes` | T1 | 3/3 / 22.5s / 39.9K | 3/3 / 20.0s / 16.3K | 3/3 / 12.7s / 7.8K | 3/3 / 32.9s / 36.7K |
| `polyglot-python-grep` | T1 | 3/3 / 19.3s / 46.3K | 3/3 / 19.7s / 20.7K | 3/3 / 12.0s / 12.5K | 3/3 / 26.8s / 41.1K |
| `polyglot-python-forth` | T1 | 3/3 / 28.8s / 59.3K | 3/3 / 25.3s / 24.5K | 3/3 / 22.4s / 14.7K | 3/3 / 34.1s / 37.7K |
| `polyglot-python-book-store` | T1 | 3/3 / 20.7s / 45.0K | 3/3 / 21.0s / 17.7K | 3/3 / 14.0s / 10.9K | 3/3 / 23.9s / 35.8K |
| `tbench-cancel-async-tasks` | T1 | 3/3 / 178.3s / 130.5K | 3/3 / 158.8s / 94.6K | 3/3 / 131.9s / 39.2K | 3/3 / 206.5s / 94.2K |
| `tbench-git-leak-recovery` | T1 | 3/3 / 23.2s / 47.4K | 3/3 / 29.8s / 23.0K | 3/3 / 15.5s / 9.9K | 3/3 / 29.8s / 33.9K |
| `tbench-log-summary-date-ranges` | T1 | 3/3 / 18.0s / 41.1K | 3/3 / 18.2s / 14.5K | 3/3 / 10.3s / 13.6K | 3/3 / 25.5s / 31.8K |
| `tbench-regex-log` | T1 | 3/3 / 65.1s / 46.1K | 3/3 / 87.4s / 28.9K | 3/3 / 71.1s / 12.9K | 3/3 / 114.5s / 45.5K |
| `tbench-polyglot-c-py` | T1 | 3/3 / 51.1s / 45.8K | 3/3 / 59.8s / 19.9K | 3/3 / 40.3s / 13.5K | 3/3 / 48.1s / 32.2K |
| `tbench-schemelike-metacircular-eval` | T1 | 2/3 / 510.8s / 175.1K | 3/3 / 535.4s / 234.2K | 3/3 / 364.8s / 143.0K | 3/3 / 480.0s / 295.1K |
| `tb4-wal-recovery-ordering` | T2 | 1/3 `[95,97,95/97]` / 203.3s / 144.3K | **2/3** `[97,0,97/97]` / 284.1s / 156.2K | 1/3 `[95,97,96/97]` / 185.2s / 98.4K | **2/3** `[97,95,97/97]` / 225.8s / 158.2K |
| `tb4-cargo-flight-dispatch` | T2 | 0/3 `[32,32,32/40]` / 214.9s / 173.0K | 0/3 `[32,34,32/40]` / 181.3s / 110.6K | 0/3 `[34,35,34/40]` / 190.0s / 92.4K | 0/3 `[32,32,32/40]` / 169.0s / 107.3K |
| `tb4-session-window-debug` | T2 | 1/3 `[10,7,8/10]` / 286.6s / 161.4K | 1/3 `[10,7,9/10]` / 283.8s / 111.3K | 0/3 `[9,8,7/10]` / 238.2s / 59.9K | 1/3 `[7,7,10/10]` / 291.5s / 122.1K |
| `tb4-interleaved-vigenere` | T2 | **1/3** `[2,2,6/6]` / 485.8s / 624.0K | 0/3 `[2,2,2/6]` / 490.1s / 363.1K | 0/3 `[2,5,2/6]` / 441.1s / 360.7K | 0/3 `[2,2,2/6]` / 480.0s / 451.3K |
| `tb21-circuit-fibsqrt` | T2 | 3/3 `[3,3,3/3]` / 169.9s / 85.9K | 3/3 `[3,3,3/3]` / 214.7s / 51.9K | 3/3 `[3,3,3/3]` / 201.1s / 43.9K | 3/3 `[3,3,3/3]` / 225.5s / 70.7K |
| `tb21-polyglot-rust-c` | T2 | 3/3 `[1,1,1/1]` / 106.4s / 69.1K | 3/3 `[1,1,1/1]` / 94.6s / 39.0K | 3/3 `[1,1,1/1]` / 75.2s / 20.4K | 3/3 `[1,1,1/1]` / 124.5s / 57.5K |

---

## 6. Selection & Architectural Verdict

- **Qoder Users (`Qoder + molten + dsh` vs `Qoder native`)**: **Clear net win for `Qoder + molten + dsh`**. Across 3 independent runs (66 paired task-runs), inserting `molten` improved Pass@1 (`86.4%` vs `84.8%`) and `Pass^3` (`81.8%` vs `77.3%`), cut **real DeepSeek effective input tokens by -34.4%** (cheaper on **89.4%** of runs, **-56.9%** on Polyglot, **12.9x** lower Turn-2 uncached input), sped up **hot-step latency by -34.8%** (**-49.1%** on Tier-2) and **E2E median by -12.0%**, and unlocked pluggable multi-runtime routing -- at a modest cost of `+4.4%` mean E2E time (`+2.7` extra steps on long tasks) and `+1.0s` cold start.
- **Standalone Minimal Footprint (`Pure dsh`)**: Remains the fastest single-harness baseline (`25.0s` E2E median, `3.06s` cold start, `0.00%` tool error rate) and lowest absolute token spender (`1,025K` eff_in/run), but scored lower on ultra-hard Frontier v4 (`1/12` vs `3/12`) and is coupled to a single runtime.
- **Bidirectional Inversion Proof (`dsh -> molten -> qodercli`)**: Proves that `molten` is genuinely symmetric: inverting control onto `qodercli` tied **#1 overall Pass@1 (57/66, 86.4%)**, tripled `Pure dsh`'s Frontier v4 pass rate (`3/12` vs `1/12`), preserved `dsh`'s near-zero tool error rate (`0.11%`), held `tool_resume` at **1.5 ms**, and still spent **-15.2%** less effective input than `Qoder native`.
