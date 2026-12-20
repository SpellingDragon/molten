# Molten Harness Ablation Benchmark

This directory hosts a reproducible pairwise ablation harness comparing the exact same downstream coding harness (**Qoder CLI**) and base model (**DeepSeek-Flash** at `high` reasoning effort) across two execution topologies:

1. **Native (`native_dsh_model`)**: Qoder CLI invoking native `DeepSeek-Flash` (`dfmodel`) directly over stateless HTTP.
2. **Molten Split-Plane (`molten_dsh_acp`)**: Qoder CLI routed through an isolated `molten serve` kernel (`mcp_only = true`) into stateful `dsh --profile acp`, enforcing 15-plugin native tool lockdown (`dsh-molten.patch.yml`), loopback `molten mcp-stdio` tool inversion (`tool_suspend` / `tool_resume`), and `BranchBook v=2` prefix-digest continuation (`how="continue"`).

## Benchmark Task Composition (16 Tasks)

All tasks and acceptance verifiers are drawn unmodified from two community-standard open-source coding agent benchmarks:

- **Aider Polyglot Coding Benchmark** (`https://github.com/Aider-AI/polyglot-benchmark`, 10 tasks stratified across Rust, Go, and Python):
  - Rust (`cargo test` with all `#[ignore]` gates lifted): `forth`, `dot-dsl`, `bowling`, `grep`
  - Go (`go test ./...`): `forth`, `connect`, `dominoes`
  - Python (`python3 -m unittest`): `grep`, `forth`, `book-store`
- **Terminal-Bench 2.1** (`https://github.com/harbor-framework/terminal-bench-2-1`, 6 tasks from the Hugging Face Harness Leaderboard suite, graded by official `pytest` verifiers):
  - `cancel-async-tasks`, `git-leak-recovery`, `log-summary-date-ranges`, `regex-log`, `polyglot-c-py`, `schemelike-metacircular-eval`

Reference solutions (`.meta/` in Aider Polyglot and `solution/` + `tests/` in Terminal-Bench 2.1) are physically excluded from every trial workspace before the agent launches, and pristine upstream test suites are restored onto a separate post-run grading directory before evaluation.

## Reproducing Locally

1. **Build the release `molten` binary**:

```sh
cargo build --release --bin molten
```

2. **Run the zero-LLM `nop` + `oracle` sanity gate** (verifies `0/16` pass on untouched workspaces and `16/16` pass on upstream reference solutions):

```sh
python3 benches/harness_ablation.py --verify-harness
```

3. **Run the full 16-task pairwise ablation** (32 task runs + 32 Turn-2 `-r <session_id>` continuation probes):

```sh
python3 benches/harness_ablation.py --output-dir benches/results
```

Outputs are written to [results/REPORT.md](results/REPORT.md) and [results/latest-ablation.json](results/latest-ablation.json).

## Tier-2 Non-Saturated Frontier & Hard Suite (Ready on Demand)

Because `DeepSeek-V4.1-Flash (high)` saturates standard 16-task coding exercises at `16/16 (100%)` on both arms, [frontier_hard_ablation.py](frontier_hard_ablation.py) stages an 8-task non-saturated hard suite combining:

- **6 Terminal-Bench Frontier (v4, Dec 2026) tasks** (`wal-recovery-ordering`, `cargo-flight-dispatch`, `session-window-debug`, `interleaved-vigenere`, `data-anonymization`, `shadow-relay`), graded inside unmodified official `tests/Dockerfile` verifier containers with both strict binary `reward.txt` and granular `ctrf.json` sub-test pass rates.
- **2 Terminal-Bench 2.1 Hard tasks** (`circuit-fibsqrt`, `polyglot-rust-c`).

Run sanity checks and execute Tier-2 on demand (requires Docker / Colima):

```sh
python3 benches/frontier_hard_ablation.py --verify-harness
python3 benches/frontier_hard_ablation.py --output-dir benches/results
```
