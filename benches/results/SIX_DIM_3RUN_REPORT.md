# Molten Six-Dimensional Four-Arm Benchmark Analysis Report (3 Runs, 264 Trials)

## 1. Executive Summary & Scope

> **Scope of Accountability**: This report evaluates **strictly** the empirical task effectiveness and systems efficiency of the shipped local `molten` v0.1 daemon (`mcp_only = true`, commit `71be44fc`, sha256 `a0dfc3123aa9`) across 264 controlled multi-language trials (`22` tasks x `4` arms x `3` independent runs + `241` Turn-2 continuations). It makes zero claims regarding future multi-host roadmap features beyond single-host split-plane execution.

All four harness / control-plane topologies were evaluated on the exact same base model (**DeepSeek-Flash / `DeepSeek-V4.1-Flash`**, `high` reasoning effort, `max_tokens = 256,000`, `context_window = 1,048,576`, direct `https://api.deepseek.com` endpoint, persistent fixed configuration directories across tasks, official Dec 2026 pricing of `$0.30 / $0.006 / $1.20` per `1M` peak and `$0.15 / $0.003 / $0.60` off-peak):

1. **`Qoder native`**: Full-featured Qoder CLI (`29` native tools, `71` skills, `10` plugins, persistent `--config-dir`) calling `deepseek-flash-bench` directly over HTTP.
2. **`Qoder + molten + dsh`**: Qoder CLI routed through isolated `molten` (`mcp_only = true`, 32 KiB file-read inline cap) into stateful `dsh --profile acp` (`33` eager `mcp__local_mcp__*` tools).
3. **`Pure dsh`**: Streamlined standalone `dsh --profile headless` (`24` native tools) calling `deepseek-account` directly.
4. **`dsh -> molten -> qodercli`**: Reverse-control topology routing `dsh --profile headless` through isolated `molten` (`claude-code` driver, `--tools ""`) into `qodercli` (`3` lazy MCP meta-tools: `mcp_list`, `mcp_get`, `mcp_call`).

### Headline Findings (3-Run Pooled, 66 Task-Runs per Arm = 264 Trials)

- **Effectiveness, Reliability (`Pass^3`) & Domain Crossover**: `Qoder + molten + dsh` achieved **#1 overall `Pass@1` at `57/66 (86.4%)`**, followed by `Qoder native` (`56/66 = 84.8%`), `Pure dsh` (`55/66 = 83.3%`), and `dsh -> molten -> qodercli` (`55/66 = 83.3%`), with **all four arms tying at `18/22 (81.8%)` strict 3/3 run consistency (`Pass^3`)** (paired Agresti-Min 95% equivalence CIs: `[-4.3%, +7.2%]` for `Qoder + molten + dsh` vs. `Qoder native`, and `[-5.0%, +5.0%]` for `dsh -> molten -> qodercli` vs. `Pure dsh` — statistically significant TOST equivalence within `+-8%`). On **Tier-2 Hard/Frontier (`18` trials/arm)**, **`h_down = Qoder` outperformed `h_down = dsh` by `+11.1 pp` (`9/18 = 50.0%` on both `Qoder native` and `Qoder + molten + dsh` vs. `7/18 = 38.9%` on both `Pure dsh` and `dsh -> molten -> qodercli`)**, proving `molten` preserves downstream tool-surface strengths 1:1.
- **Statistically Significant Latency Acceleration for Qoder (`Wilcoxon p = 0.0419`)**: Across 66 paired trials, `Qoder + molten + dsh` beat `Qoder native` in E2E wall time on **`39/66 (59.1%)` trials (`Wilcoxon p = 0.0419`)**, cutting **E2E median by `-29.8%` (`33.7s` vs. `48.0s`)** and **overall hot-step latency by `-30.2%` (`1.80s` vs. `2.58s`)** — and on **Tier-2 Hard/Frontier (`18` trials/arm)**, cutting **hot-step median nearly in half (`-48.7%`: `2.54s` vs. `4.95s`)** and **E2E median by `-18.3%` (`245.0s` vs. `299.8s`, faster on `12/18` trials, `Wilcoxon p = 0.0342`)**. Standalone `Pure dsh` achieved the lowest absolute E2E duration (`25.0s` median / `97.0s` mean).
- **Real DeepSeek API Token & USD Cost Parity (`$0.741/run` vs. `$0.745/run`, `-22.2%` Lower Median)**: With persistent `--config-dir` cross-session prefix caching (`98.03%` Turn-1 cache hit on `Qoder native`, `97.74%` on `Qoder + molten + dsh`), **total 3-run peak USD cost tied to within `0.49%`** (`$2.2229` = **`$0.7410/run`** on `Qoder + molten + dsh` vs. `$2.2338` = **`$0.7446/run`** on `Qoder native`, `Wilcoxon p = 0.1893`), while **`Qoder + molten + dsh` achieved `-22.2%` lower single-trial median cost (`$0.0084` vs. `$0.0108`, cheaper on `38/66 = 57.6%` trials)**. Output & reasoning tokens (`$1.20/1M`, `4.00x`) accounted for **`77.4%–81.5%`** of total USD cost across all four arms, and Turn-2 continuation cache hit reached **`99.32%–99.53%`** across all four arms (`~3,950–5,493` uncached tokens per 22-task run).
- **Control-Plane Invariants (`1,867` Audited MCP Syscalls)**: Across 132 bridged trials, `molten` recorded **`2.0–3.0 ms`** median `tool_resume` latency, compressed Turn-1 inbound HTTP payloads by **`-99.32% ~ -99.42%`**, slimmed Turn-2 continuation payloads by **`-99.68% ~ -99.87%`**, and recorded **`0` host sandbox escapes**, **`0` API errors**, and **`0` length truncations**.

---

## 2. Experimental Protocol & Parameter Alignment

| Tier | Suite | Tasks | Verifier | Timeout |
| :--- | :--- | :---: | :--- | :---: |
| **Tier-1 (Standard)** | Aider Polyglot (`7e0611e77b54`) | `10` (Rust x4, Go x3, Python x3) | `cargo test` / `go test` / `unittest` | `300s` |
| **Tier-1 (Standard)** | Terminal-Bench 2.1 (`12b7565679ce`) | `6` (`cancel-async-tasks`, `git-leak-recovery`, `log-summary-date-ranges`, `regex-log`, `polyglot-c-py`, `schemelike-metacircular-eval`) | Official `pytest` | `300s` (`480s` `schemelike`) |
| **Tier-2 (Hard/Frontier)** | Terminal-Bench Frontier v4 (`3bfa2d171614`) | `4` (`wal-recovery-ordering` 97t, `cargo-flight-dispatch` 40t, `session-window-debug` 10t, `interleaved-vigenere` 6t; `153` sub-tests) | Official Docker `tests/Dockerfile` + `ctrf.json` | `480s–540s` |
| **Tier-2 (Hard/Frontier)** | Terminal-Bench 2.1 Hard (`12b7565679ce`) | `2` (`circuit-fibsqrt` 3t, `polyglot-rust-c` 1t; `4` sub-tests) | Official `pytest` | `420s–480s` |

---

## 3. Master Six-Dimensional Scorecard (3-Run Pooled = 264 Trials)

### 3.1 Combined All 22 Tasks (`66` Trials per Arm)

| Dimension | Metric | `Qoder native` | `Qoder + molten + dsh` | `Pure dsh` | `dsh -> molten -> qodercli` |
| :--- | :--- | :---: | :---: | :---: | :---: |
| **1. Effectiveness** | **Pooled `Pass@1` (`66` trials)** | `56/66 (84.8%)` | **`57/66 (86.4%)`** | `55/66 (83.3%)` | `55/66 (83.3%)` |
| | **Strict 3/3 Consistency (`Pass^3`)** | **`18/22 (81.8%)`** | **`18/22 (81.8%)`** | **`18/22 (81.8%)`** | **`18/22 (81.8%)`** |
| | Macro Sub-test Pass Rate | `93.8%` | `94.0%` | **`96.1%`** | `95.8%` |
| **2. Latency** | E2E Wall (Median / Mean) | `48.0s / 132.9s` | **`33.7s / 121.8s`** | **`25.0s / 97.0s`** | `59.8s / 142.0s` |
| | Hot Step Latency Median | `2.58s` | **`1.80s`** | `2.75s` | `1.94s` |
| **3. Trajectory** | Mean Steps (`Tool Error Rate`) | **`12.21`** (`7.03%`) | `14.85` (`6.78%`) | `12.48` (**`0.00%`**) | `15.38` (`0.32%`) |
| **4. Real API Cost** | Turn-1 Uncached Input (`3` runs / per-run) | `843,548` (`281.2K`) | `815,212` (`271.7K`) | **`665,492` (`221.8K`)** | `802,600` (`267.5K`) |
| | Turn-1 Cache Hit % | **`98.03%`** | `97.74%` | `97.31%` | `97.49%` |
| | Turn-1 Output Tokens (`4.00x` Bill Share) | `1,441,247` (`77.4%`) | `1,472,677` (`79.5%`) | **`1,197,284`** (`80.7%`) | `1,568,368` (`81.5%`) |
| | **3-Run Total Peak USD (Per-Run Peak / Off-Peak)** | `$2.2338` (**`$0.7446`** / `$0.3723`) | `$2.2229` (**`$0.7410`** / `$0.3705`) | **`$1.7810` (`$0.5937` / `$0.2968`)** | `$2.3101` (`$0.7700` / `$0.3850`) |
| | **Per-Trial Median Peak USD** | `$0.0108` | **`$0.0084` (`-22.2%`)** | **`$0.0082`** | `$0.0125` |
| | Turn-2 Uncached Input (Per-Run / Cache Hit %) | `11,964` (`3,988` / **`99.53%`**) | `16,480` (`5,493` / `99.33%`) | **`11,851` (`3,950` / `99.32%`)** | `11,901` (`3,967` / `99.41%`) |
| **5 & 6. Kernel** | Audited MCP Calls / `tool_resume` / Escapes | Native bound | `918` / `3.0 ms` / **`0` escapes** | Native bound | `949` / `1.5–2.0 ms` / **`0` escapes** |

### 3.2 Tier-1 Standard vs. Tier-2 Hard/Frontier Stratification

| Stratum | Metric | `Qoder native` | `Qoder + molten + dsh` | `Pure dsh` | `dsh -> molten -> qodercli` |
| :--- | :--- | :---: | :---: | :---: | :---: |
| **Tier-1 Standard** (`48`/arm) | `Pass@1` | `47/48 (97.9%)` | **`48/48 (100.0%)`** | **`48/48 (100.0%)`** | **`48/48 (100.0%)`** |
| | E2E Median / Hot Step Median | `38.1s / 1.52s` | **`24.6s`** `/ 1.56s` | **`17.5s`** `/ 1.63s` | `44.8s / 1.53s` |
| | 3-Run Total Peak USD (Trial Med) | `$0.6983` (`$0.0068`) | `$0.7720` (`$0.0065`) | **`$0.5399` (`$0.0051`)** | `$0.8501` (`$0.0083`) |
| **Tier-2 Frontier** (`18`/arm) | **`Pass@1` (`h_down` `2x2` Split)** | **`9/18 (50.0%)`** | **`9/18 (50.0%)`** | `7/18 (38.9%)` | `7/18 (38.9%)` |
| | E2E Median / Hot Step Median | `299.8s / 4.95s` | **`245.0s` (`p=0.0342`) / `2.54s` (`p=0.0304`)** | **`211.2s`** `/ 4.75s` | `319.4s / 3.67s` |
| | 3-Run Total Peak USD (Trial Med) | `$1.5355` (`$0.0857`) | **`$1.4509` (`$0.0663`)** | **`$1.2410` (`$0.0651`)** | `$1.4600` (`$0.0916`) |

---

## 4. Complete 22-Task x 3-Run Stability Matrix (`Pass` Count out of `3`)

| Task ID | Tier / Suite | `Qoder native` | `Qoder + molten + dsh` | `Pure dsh` | `dsh -> molten -> qodercli` |
| :--- | :--- | :---: | :---: | :---: | :---: |
| `polyglot-rust-forth` | Tier-1 / Aider Polyglot | `3/3` | `3/3` | `3/3` | `3/3` |
| `polyglot-rust-dot-dsl` | Tier-1 / Aider Polyglot | `3/3` | `3/3` | `3/3` | `3/3` |
| `polyglot-rust-bowling` | Tier-1 / Aider Polyglot | `3/3` | `3/3` | `3/3` | `3/3` |
| `polyglot-rust-grep` | Tier-1 / Aider Polyglot | `3/3` | `3/3` | `3/3` | `3/3` |
| `polyglot-go-forth` | Tier-1 / Aider Polyglot | `3/3` | `3/3` | `3/3` | `3/3` |
| `polyglot-go-connect` | Tier-1 / Aider Polyglot | `3/3` | `3/3` | `3/3` | `3/3` |
| `polyglot-go-dominoes` | Tier-1 / Aider Polyglot | `3/3` | `3/3` | `3/3` | `3/3` |
| `polyglot-python-grep` | Tier-1 / Aider Polyglot | `3/3` | `3/3` | `3/3` | `3/3` |
| `polyglot-python-forth` | Tier-1 / Aider Polyglot | `3/3` | `3/3` | `3/3` | `3/3` |
| `polyglot-python-book-store` | Tier-1 / Aider Polyglot | `3/3` | `3/3` | `3/3` | `3/3` |
| `tbench-cancel-async-tasks` | Tier-1 / Terminal-Bench 2.1 | `3/3` | `3/3` | `3/3` | `3/3` |
| `tbench-git-leak-recovery` | Tier-1 / Terminal-Bench 2.1 | `3/3` | `3/3` | `3/3` | `3/3` |
| `tbench-log-summary-date-ranges` | Tier-1 / Terminal-Bench 2.1 | `3/3` | `3/3` | `3/3` | `3/3` |
| `tbench-regex-log` | Tier-1 / Terminal-Bench 2.1 | `3/3` | `3/3` | `3/3` | `3/3` |
| `tbench-polyglot-c-py` | Tier-1 / Terminal-Bench 2.1 | `3/3` | `3/3` | `3/3` | `3/3` |
| `tbench-schemelike-metacircular-eval` | Tier-1 / Terminal-Bench 2.1 | `2/3` | **`3/3`** | **`3/3`** | **`3/3`** |
| `tb4-wal-recovery-ordering` | Tier-2 / Frontier v4 (`97t`) | **`3/3`** | `2/3` | `1/3` | `1/3` |
| `tb4-cargo-flight-dispatch` | Tier-2 / Frontier v4 (`40t`) | `0/3` | `0/3` | `0/3` | `0/3` |
| `tb4-session-window-debug` | Tier-2 / Frontier v4 (`10t`) | `0/3` | **`1/3`** | `0/3` | `0/3` |
| `tb4-interleaved-vigenere` | Tier-2 / Frontier v4 (`6t`) | `0/3` | `0/3` | `0/3` | `0/3` |
| `tb21-circuit-fibsqrt` | Tier-2 / Terminal-Bench 2.1 Hard | `3/3` | `3/3` | `3/3` | `3/3` |
| `tb21-polyglot-rust-c` | Tier-2 / Terminal-Bench 2.1 Hard | `3/3` | `3/3` | `3/3` | `3/3` |
| **Total (`Pass@1` / `Pass^3`)** | **`22` Tasks x `3` Runs** | `56/66` · **`18/22`** | **`57/66` · `18/22`** | `55/66` · **`18/22`** | `55/66` · **`18/22`** |
