# ![molten](assets/readme/icon-36.png) molten

**English** | [简体中文](README.zh-CN.md) | [Website](https://spellingdragon.github.io/molten/) | [Architecture](#architecture--dual-mcp-bus) | [564-Trial Benchmarks](#564-trial-6-arm-ablation) | [Advantages & Limitations](#advantages-decision-tree--limitations) | [Roadmap](#evolution-roadmap) | [Quick Start](#quick-start--dual-mcp-config) | [Docs](#documentation--verification)

**Split-Plane Causal State & Dual-MCP Syscall Microkernel for AI Coding Agents in Rust 2024** (`< 10 MB` static binary · `unsafe_code = "deny"` · 100% official **ACP + stdio MCP + Hooks** ABI).

> **Core Boundary**: Tools and approvals stay **100% owned by your downstream control client (`h_down`)**. Native RL loops and credentials stay **100% locked inside official upstream runtimes (`h_up`)**. `molten` mediates canonical causal memory (`30 KB -> ~200 B`), multi-plane loopback routing (`local_mcp_{plane}`), and pre-spill `$MOLTEN_VAULT` blindfolding — **enforcing standard conventions without ever usurping client policy**.

![molten 4-stage live session and syscall telemetry walkthrough](assets/readme/live-demo.gif)

---

## Architecture & Dual-MCP Bus

![molten Dual-MCP, Multi-Plane & $MOLTEN_VAULT Microkernel Architecture](assets/readme/microkernel-vision.png)

```mermaid
sequenceDiagram
    autonumber
    participant C as Control Client (h_down)<br/>Qoder / Claude Code / Codex / dsh
    participant K as molten Microkernel (:8318)<br/>BranchBook v=2 + Interceptors + $VAULT
    participant R as Reasoning Runtime (h_up)<br/>agy acp / dsh acp / claude (Tools Locked)

    opt Southbound Control Plane (molten control-mcp -> POST /v1/mcp/control)
        C->>K: Register ExecutionPlaneSpec / bind session planes / add $VAULT rules
    end
    C->>K: OpenAI or Anthropic turn (+ optional x-molten-planes)
    K->>R: ~200 B v=2 digest delta + clean local_mcp_{plane} schemas
    R->>K: tools/call on local_mcp_{plane} (50ms coalesced)
    K->>K: Rehydrate $MOLTEN_VAULT_<16-hex> + lock plane params & _molten_plane
    K-->>C: tool_suspend (control tools exempt from plane params -> client approval UI)
    C->>K: tool_resume (sandbox tool output)
    K->>K: Scrub secrets into $MOLTEN_VAULT_<16-hex> BEFORE spill-* disk write
    K->>R: Scrubbed MCP result (2-3 ms median loopback)
    R-->>C: Streamed reasoning & response + dual-ledger token settlement
```

### Shipped Kernel Capabilities

| Subsystem | What `molten` Enforces | Activation | Verified Signal |
| :--- | :--- | :--- | :--- |
| **Canonical IR & `v=2` Digest Paging** | Normalizes OpenAI Chat/Responses & Anthropic Messages into one IR; strips `24–30 KiB` volatile `<system-reminder>` blocks into 4 on-demand kernel MCP tools; enforces `32 KiB cb-*` & `8 KiB spill-*` guards | Always On | `30 KB -> ~200 B` (`-99.3% ~ -99.9%` wire diet) |
| **Fail-Closed Loopback MCP Inversion** | Locks upstream native host tools (`PreToolUse hook-gate`, 15-plugin `dsh-molten.patch.yml`, `--tools ""`); coalesces parallel `tools/call` in `50ms` (`tool_suspend <-> tool_resume`) | `mcp_only = true` | `2.0–3.0 ms` resume · **`0 / 200` host escapes** |
| **Multi-Slot Co-Hosting & Resilience** | Co-hosts `agy acp` + `dsh --profile acp` on one port with per-slot cooldowns, `~100ms` HTTP `424` fast-fail, `ephemeral` side-channels, and `>120s` async `TaskLedger` | `[dsh] enabled = true` | Live `backend-switch` under one `X-Session-Id` |
| **Northbound Multi-Plane Pool** | Spawns one clean `local_mcp_{id}` per bound `ExecutionPlaneSpec` (zero `N x M` tool-name bloat); locks `params` + optional `_molten_plane` (`inject_plane_key = false` for strict clients) within `allowed_planes` | `[features] multi_plane = true` | Safe staged next-turn `session/load` hot rebind |
| **Southbound Unified Control MCP** | `molten control-mcp` stdio + `POST /v1/mcp/control` + `x-molten-planes` header exposing 8 tools (`molten_plane_*`, `molten_session_*`, `molten_vault_*`); model calls bounce back to client UI for approval | Auto-active with `multi_plane` or `vault_redaction` | Graceful empty `tools/list` when flags are `false` |
| **Bi-Directional `SyscallInterceptor`** | Shared `on_tool_call` (`Proceed` / `ShortCircuit` same-turn bounce) & `on_tool_result` chain across all planes with atomic counters in `molten status` & `/health` | `[features] syscall_interceptors = true` | Zero-copy bus across `1..N` planes |
| **Pre-Spill Symmetric `$MOLTEN_VAULT`** | 9 built-in + custom linear-DFA rules scrub UTF-8 outputs into fixed-width `$MOLTEN_VAULT_<16-hex>` **before `spill-*` disk writes**, recursively rehydrating outbound JSON args | `[features] vault_redaction = true` | Zero plaintext in cloud prompts, `spill-*`, or status |

---

## 564-Trial 6-Arm Ablation

![Official SWE-bench Verified 6-Arm Factorial Ablation](assets/readme/swebench-6arm-ablation.png)

Locked to **DeepSeek-Flash (`DeepSeek-V4.1-Flash`, `high` effort, `1M` context, direct `api.deepseek.com`, zero web tools, official `$0.30` miss / `$0.006` cache read / `$1.20` output per `1M` peak)** across **`300` official Docker-graded `SWE-bench Verified` trials** (`N = 50` x `6` arms) + **`264` 3-run `Six-Dim` polyglot/systems trials** (`6,665` audited MCP syscalls):

| Factorial Arm (`N = 50` Official SWE-bench) | Pass@1 | E2E / Step Med | `ctx0` (`Tools`) | 50-Task Peak USD (Off-Peak / Med) | Turn-2 Med Miss (Hit) | MCP / Resume / Escapes |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **`[X-OVER] dsh -> molten -> qodercli`** | **48/50 (96.0%)** | `59.9s` / `1.63s` | **`7,040` (`3`)** | `$1.00` (`$0.50` / `$0.0144`) | `210` (`99.25%`) | `1,146` / **`2.0 ms`** / **`0`** |
| **`[BASE] Pure dsh`** | **47/50 (94.0%)** | `45.0s` / `1.30s` | `7,338` (`22`) | **`$0.81` (`$0.40` / `$0.0116`)** | **`192` (`99.22%`)** | Native bound |
| **`[ID] dsh -> molten -> dsh`** | **46/50 (92.0%)** | **`41.5s` / `1.23s`** | `9,010` (`26`) | `$0.99` (`$0.49` / `$0.0127`) | `206` (`99.24%`) | `1,195` / **`2.0 ms`** / **`0`** |
| **`[BASE] Qoder native`** | **45/50 (90.0%)** | `48.8s` / `1.38s` | `21,159` (`26`) | **`$0.83` (`$0.42` / `$0.0117`)** | `210` (**`99.44%`**) | Native bound |
| **`[X-OVER] Qoder + molten + dsh`** | **45/50 (90.0%)** | `62.5s` / `1.51s` | `17,247` (`30`) | `$1.08` (`$0.54` / `$0.0126`) | `215` (`99.37%`) | `1,274` / **`3.0 ms`** / **`0`** |
| **`[ID] Qoder -> molten -> Qoder`** | **44/50 (88.0%)** | `73.6s` / `1.72s` | **`10,876` (`3`)** | `$1.00` (`$0.50` / `$0.0169`) | `223` (`99.16%`) | `1,183` / **`3.0 ms`** / **`0`** |

- **1:1 Downstream Capability Inheritance (`CONFIDENT_PARITY`)**: The 3 primary same-`h_down` `molten`-vs-native pairs satisfy strict `|95% CI| <= 8%` `CONFIDENT_PARITY` (`McNemar p = 1.0000`; all 9 pairwise `McNemar p >= 0.1250`, and 3-run `Pass^3 = 81.8%` ties across all 4 arms). Capability and tool errors follow `h_down` (`dsh` `apply_patch` hits `96.0%` on SWE patches; `Qoder` leads `Six-Dim Tier-2` multi-file systems tasks by `+11.1 pp`; `Qoder -> molten -> Qoder` matches native `49/50` task-for-task).
- **`0.02x` Prefix-Cache Cost Parity**: Intact prefix caching (`94.9%–96.9%` T1 hit; `99.2%–99.4%` T2 med hit) erases static prompt `HarnessTax` (`Pure dsh` `$0.81` vs `Qoder native` `$0.83`, exact `25:25` tie, `p = 0.592`); `4.00x` output tokens drive `50%–85%` of bills, and `molten` adds only **`+0.09–0.52¢/task` median** (`Six-Dim` `$0.741 vs $0.745` tie, `-22.2%` med).
- **Uniform `molten-mcp` Server × Upstream Client Choice**: Over `molten`'s single `tools/list`, `dsh` upstream (**Eager 1:1 MCP**, `1.38x` batching) achieves **`41.5s` #1 SWE E2E** and **`-29.8%` faster `Six-Dim` E2E** (`33.7s vs 48.0s`); `qodercli` upstream (**Lazy 3-Tool MCP**) cuts upfront `ctx0` **`-48.6%`** (`21.2K -> 10.9K`, `7.0K` min).

> Reports & Data: **[Public Overview](docs/BENCHMARK_OVERVIEW.md)** ([中文](docs/BENCHMARK_OVERVIEW.zh-CN.md)) · **[Full 6-Arm Technical Report](benches/results/SWEBENCH_6ARM_TECHNICAL_REPORT.md)** ([中文](benches/results/SWEBENCH_6ARM_TECHNICAL_REPORT.zh-CN.md)) · **[JSON Dataset](benches/results/swebench-6arm-summary.json)** · **[3-Run Report](benches/results/SIX_DIM_3RUN_REPORT.md)**

---

## Advantages, Decision Tree & Limitations

![When molten Creates High Leverage vs Architectural Limitations](assets/readme/topology-and-boundaries.png)

```mermaid
flowchart LR
    Q0{"Single trusted host<br/>+ raw BYOK API key<br/>+ no isolation/failover?"}
    Q0 -->|"Yes"| NATIVE["Run Pure dsh ($0.81)<br/>or Qoder native ($0.83) directly"]
    Q0 -->|"No: need runtime / plane / security"| GOAL{"Primary workload?"}
    GOAL -->|"IDE UX + OAuth/CLI runtimes<br/>or polyglot acceleration"| T1["Qoder / Claude / Codex -> molten -> dsh / agy<br/>(-29.8% Six-Dim E2E · +0.09c SWE med)"]
    GOAL -->|"Repo patching + minimal ctx0"| T2["dsh -> molten -> qodercli<br/>(48/50 = 96.0% Pass@1 · 7.0K ctx0)"]
    GOAL -->|"Zero-key sandboxes, multi-plane,<br/>$VAULT or quota failover"| T3["molten + [acp]/[dsh] + [features]<br/>(41.5s E2E · 0 escapes · live backend-switch)"]
```

### Explicit Architectural Boundaries & Known Limitations

| Boundary | Current Scope & Mitigation |
| :--- | :--- |
| **1. Direct Single-Host BYOK Floor** | When you hold a raw API key on one trusted machine and need no login-state CLI grafting, zero-key containers, multi-plane routing, `$MOLTEN_VAULT`, or failover, run native CLIs directly to skip `+0.09–0.52¢/task` and `+2.6–4.4` extra turns. |
| **2. Convention Layer, Not a Remote SSH/mTLS Agent** | `molten` spawns `local_mcp_{plane}`, locks `params`/`_molten_plane` onto `tool_suspend`, and hands calls back to the control client; it never executes workspace mutations itself or ships a remote command daemon. |
| **3. Turn-Boundary Plane Rebind & `N`-Pipe Footprint** | Mid-turn `molten_session_bind_planes` stages (`stagedForReload = true`) until the next turn's `session/load` so active `tool_resume` calls never break. Binding `N` planes spawns `N` local `mcp-stdio` pipes; drivers lacking `session/load` (`claude -p`) replay canonical history. |
| **4. Pattern-Scoped, RAM-Only `$MOLTEN_VAULT`** | Linear-DFA regex over UTF-8 text (`9` built-in rules + custom patterns, `<= 4,096` handles/session, cleared on restart for zero disk persistence). Does not scan images/binaries or infer unpatterned prose secrets unless added via `molten_vault_add_pattern`. |
| **5. Single-Node Loopback Store & Local Vendor CLIs** | `sessions.json`, `session_planes.json`, and `ContextStore` are single-host files (`127.0.0.1` default, no built-in TLS/clustering — front with SSH/Tailscale/mTLS proxy across hosts) and require authenticated vendor CLIs (`agy`, `dsh`, `claude`) on the reasoning host. |

---

## Evolution Roadmap

> **Shipped `v0.1` Seams -> Next Horizons**: All metrics above audit the shipped single-binary `v0.1` baseline. Each roadmap horizon below extends an already-shipped Rust kernel seam without crossing the client-owned control boundary (full design in **[docs/ARCHITECTURE.md §10](docs/ARCHITECTURE.md)**).

```mermaid
flowchart LR
    S1["Shipped: ExecutionPlaneSpec<br/>+ local_mcp_{plane}"] --> R1["Roadmap: Zero-Credential Edge Mesh<br/>Outbound mTLS sub-10 MB edge workers"]
    S2["Shipped: Multi-Slot BackendSlot<br/>+ sequential backend-switch"] --> R2["Roadmap: Parallel Hetero Native-RL Pool<br/>Concurrent agy / dsh / claude on shared cb-*"]
    S3["Shipped: SyscallInterceptor<br/>+ ShortCircuit bounce"] --> R3["Roadmap: Pre-Disk Cross-Brain Gate<br/>Same-turn audit + deadlock auto-switch"]
    S4["Shipped: BranchBook v=2<br/>+ 32K cb-* / 8K spill-*"] --> R4["Roadmap: L1-L3 Cognitive MMU & Lockstep<br/>git/jj CoW rewind + cross-surface Attach"]
    S5["Shipped: Pre-Spill SessionVaultStore<br/>+ DFA MOLTEN_VAULT handles"] --> R5["Roadmap: Egress-Policy $VAULT v2<br/>Path-scoped rehydration + exfiltration block"]
```

| Shipped Kernel Seam (`v0.1`) | Evolution Direction (`Roadmap`) | Target Engineering Guarantee |
| :--- | :--- | :--- |
| **`ExecutionPlaneSpec` + `local_mcp_{plane}`** | **Zero-Credential Edge Mesh** | Sub-`10 MB` edge nodes reverse-register over outbound mTLS; one portable console approves diffs across CUDA rigs & containers with **zero API keys on edge disks** |
| **Co-Hosted `BackendSlot` (`acp + dsh`)** | **Parallel Hetero Native-RL Pool** | Architect, Sprinter, and Verifier slots collaborate concurrently over shared `cb-*` blocks inside **100% vendor-native RL loops** |
| **`InterceptorChain` (`ShortCircuit`)** | **Pre-Disk Cross-Brain Gate** | Cross-family verifier audits high-risk `Edit`/`Bash` against `cb-*` invariants before disk writes; repeated failure signatures trigger automatic `backend-switch` |
| **`BranchBook v=2` + `cb-*` / `spill-*`** | **`L1-L3` Cognitive MMU & Lockstep** | `L1/L2/L3` paging lockstepped with `git`/`jj`/CoW snapshots on rewind, pre-disk multi-window line-conflict alerts, and `tmux`-style cross-surface `Attach / Detach` |
| **Pre-Spill `SessionVaultStore`** | **Policy-Aware `$MOLTEN_VAULT` v2** | Path- and egress-aware rehydration (`ShortCircuit`-blocking outbound network commands carrying `$MOLTEN_VAULT_*` handles) + structured symbol blindfolding |

---

## Quick Start & Dual-MCP Config

### 1. Install & Bootstrap (`< 60s`)

```sh
# macOS / Linux (SHA-256 verified prebuilt binary, cargo fallback)
curl -fsSL https://raw.githubusercontent.com/SpellingDragon/molten/main/scripts/install.sh | sh
# Windows PowerShell: irm https://raw.githubusercontent.com/SpellingDragon/molten/main/scripts/install.ps1 | iex
# Cargo (Rust 1.85+): cargo install --git https://github.com/SpellingDragon/molten.git --locked molten

mkdir -p ~/.config/molten && [ -f ~/.config/molten/config.toml ] || cp config.example.toml ~/.config/molten/config.toml
molten set-key --generate-gateway-key && molten doctor && molten serve
```

### 2. Attach Any Control Client

| Client | Dialect | Quick Attach |
| :--- | :--- | :--- |
| **[Claude Code](docs/harnesses/README.md)** | `POST /v1/messages` | `ANTHROPIC_BASE_URL=http://127.0.0.1:8318 ANTHROPIC_API_KEY=molten_CHANGE_ME claude --model gemini-3.1-pro-high` |
| **Codex CLI** | `POST /v1/responses` | `OPENAI_BASE_URL=http://127.0.0.1:8318/v1 OPENAI_API_KEY=molten_CHANGE_ME codex -m deepseek-v4-pro` |
| **[Qoder Desktop](docs/harnesses/qoder.md)** | `POST /v1/chat/completions` | Point `customModels[].baseUrl` in `~/.qoder/settings.json` to `http://127.0.0.1:8318/v1` |
| **[DeepSeek `dsh`](docs/harnesses/dsh.md)** | `POST /v1/chat/completions` | Point `providers.molten.baseUrl` in `~/.dsh/profiles/default/cordis.patch.yml` to `http://127.0.0.1:8318/v1` |
| **Control-Plane MCP** | `stdio` -> `POST /v1/mcp/control` | Register `"command": "molten", "args": ["control-mcp"]` in your client's MCP servers (or pass `x-molten-planes: local,gpu_linux`) |

### 3. Co-Host `[acp] + [dsh]`, Multi-Plane & `$MOLTEN_VAULT` (`~/.config/molten/config.toml`)

```toml
host = "127.0.0.1"
port = 8319
key = "molten_CHANGE_ME"
upstream = "acp"

[features]                      # All default to false (env: MOLTEN_FEATURE_*)
multi_plane = true              # Spawns local_mcp_{plane} + enables molten_plane_* / molten_session_*
syscall_interceptors = true     # Activates shared on_tool_call / on_tool_result InterceptorChain
vault_redaction = true          # Pre-spill $MOLTEN_VAULT_<16-hex> scrubbing + outbound JSON rehydration

[acp]
bin = "agy"
mcp_only = true
allowed_planes = ["local", "gpu_linux"]

[dsh]
enabled = true
bin = "dsh"
dsh_profile = "acp"
models = ["deepseek-flash", "deepseek-v4-pro"]
exclude_providers = ["magpie"]
mcp_only = true
allowed_planes = ["local", "gpu_linux"]

[[execution_planes]]
id = "gpu_linux"
description = "CUDA sandbox routed by downstream control client"
inject_plane_key = true         # Set false for strict-schema clients that reject _molten_plane
params = { target = "gpu-dev-01", workdir = "/workspace/repo" }
```

---

## Documentation & Verification

| Resource | Coverage |
| :--- | :--- |
| **[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)** | Split-plane thesis, 5-crate DAG, Dual-MCP multi-plane bus, ecosystem matrix, and 5-pillar evolution roadmap |
| **[docs/PROTOCOLS.md](docs/PROTOCOLS.md)** | Tri-protocol IR, `BranchBook v=2` digests, loopback MCP state machine, and HTTP status contracts |
| **[docs/DRIVERS.md](docs/DRIVERS.md)** | `acp` (`agy`), `dsh`, `claude-code`, `gemini-api` lifecycles, native-tool lockdowns, and `backend-switch` |
| **[docs/OPERATIONS.md](docs/OPERATIONS.md)** | CLI (`serve`, `status`, `doctor`, `set-key`, `control-mcp`), TOML/JSON schemas, `/health`, and `requests.jsonl` |
| **[docs/harnesses/README.md](docs/harnesses/README.md)** | Downstream structural anchor profiles ([Qoder](docs/harnesses/qoder.md) · [`dsh`](docs/harnesses/dsh.md)) |
| **[AGENTS.md](AGENTS.md) · [SECURITY.md](SECURITY.md)** | Offline `C1-C10` contracts (`cargo test --workspace && cargo test -p molten --test ci_guards --test driver_contracts --test harness_contracts --test contracts`) & zero-trust policy |

## License

Licensed under **MITNC-1.0** (MIT + NO CLAUDE License), `SPDX-License-Identifier: LicenseRef-MITNC-1.0`. See [LICENSE](LICENSE).
