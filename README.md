# ![molten](assets/readme/icon-36.png) molten

**English** | [简体中文](README.zh-CN.md) | [Website](https://spellingdragon.github.io/molten/) | [Why & Vision](#why-molten--from-monolithic-agents-to-tri-plane-computing) | [Quick Start](#60-second-quick-start) | [Clients & Backends](#supported-clients--backends) | [How It Works](#core-mechanisms--opt-in-capabilities) | [Benchmarks](#benchmarks-564-live-runs) | [Comparison](#how-molten-compares) | [Docs](#documentation)

**A lightweight runtime kernel for AI agents (`< 10 MB` single Rust binary) — decoupling Control Surfaces, Native Reasoning Runtimes, and Tool Execution around one shared session memory and tool-call bus.**

> **Today on one machine**: Connect Claude Code, Codex, Qoder, `dsh`, or any OpenAI/Anthropic client to official stateful CLI runtimes (`agy`, `dsh`, `claude`) in 60 seconds — letting every model think inside its vendor's native reasoning loop while keeping **100% of file edits, environment routing, and permission prompts inside your own client**.
>
> **Where this leads**: Hold one portable control console in your hand to direct work and approve diffs, pool heterogeneous native reasoning runtimes on a trusted compute host, and attach existing coding clients inside containers, GPU boxes, and servers (with zero LLM API keys on remote hosts) to the exact same session — **three decoupled planes, while `molten` stays strictly focused on session memory and MCP routing**.

![molten live session and tool bus walkthrough](assets/readme/live-demo.gif)

---

## Why `molten` — From Monolithic Agents to Tri-Plane Computing

![Breaking Vertical AI Coding Silos](assets/readme/problem-pain-points.png)

Most AI coding agents today are built like **single-machine monoliths**: your interactive UI (diff views, skills, approval prompts), conversation memory, workspace tools, and a single vendor's reasoning loop are **welded 1:1 inside one process**.

At the same time, frontier agent capability is no longer shipped as a bare stateless HTTP token endpoint. Labs increasingly ship **end-to-end RL co-trained `(Model + Native Reasoning Runtime)` systems** (`agy`, `dsh`, `claude`, `codex`):

- **If you call bare stateless APIs just to keep your favorite IDE**: models lose the stateful native harness they were trained with, and you cannot use subscription/login-backed official CLIs.
- **If you spawn a vendor's CLI directly**: you give up your existing client workflow and are often forced into `--yolo` / `--dangerously-skip-permissions`, letting a background process modify files behind your IDE's back.
- **If you try bolting together "Client + HTTP Router (LiteLLM / CCR) + External MCP + Worktree Wrapper (Orca)"**: the boundaries between external tools are physically disconnected. An HTTP router sees packets but cannot intercept the tool execution loop; an external MCP server adds extra tools but cannot take over a client's built-in `Read`/`Edit`/`Bash` or deduplicate 30 KB of re-sent chat history; a worktree UI manages terminal tabs but cannot bridge private session memory across vendors.

`molten` is **not just another stateless HTTP API proxy**. Built as a `< 10 MB` memory-safe Rust binary (`unsafe_code = "deny"`), it sits permanently at the **single closed-loop intersection where stateful session memory meets every tool call**:

1. **Immediate leverage on a single workstation (`v0.1` shipped today)**:
   - **Keep your client's tools & approvals while running native stateful CLIs**: Locks off the backend CLI's own disk and shell tools (`0 / 200` host escapes in adversarial tests) and routes every tool call back to your client over real stdio MCP (`2–3 ms` median latency).
   - **Stateful delta continuation (`30 KB -> ~200 B`)**: Strips repeated chat history and volatile per-turn reminders into on-demand helper tools, forwarding only the new turn to warm backend sessions (`99%+` prompt-cache hit rates) while paging `> 32 KiB` context and `> 8 KiB` outputs losslessly to local files.
   - **Multi-backend hot-swap, multi-environment routing & reversible secret vault**: Co-hosts `acp` + `dsh` on one port with mid-session model switching, routes one clean toolset across multiple environments (`local_mcp_<env>`), and scrubs secrets into reversible `$MOLTEN_VAULT` placeholders before disk writes.
2. **Five system-level capabilities unlocked along this exact seam (Architecture Vision)**:

![From Monolithic Agents to Tri-Plane Spatial Disaggregation](assets/readme/microkernel-vision.png)

| Architectural Horizon | Shipped `v0.1` Kernel Foundation | Next-Generation Capability It Unlocks |
| :--- | :--- | :--- |
| **1. Spatial Disaggregation of Control, Reasoning & Client Execution Planes** | Session-scoped `ExecutionPlaneSpec`, clean per-plane `local_mcp_<env>` servers, locked routing params, `allowed_planes` whitelists, and `molten control-mcp` | Approve diffs from one portable console while login-bound reasoning CLIs stay on a trusted host and **existing coding clients / tool hosts** inside GPU servers, ephemeral containers, and staging environments attach to the same session to contribute execution planes (**zero LLM API keys on remote hosts, zero proprietary remote worker daemons**) |
| **2. Heterogeneous Native-Runtime Collaboration on Shared Memory** | Co-hosted `acp`, `dsh`, and `claude-code` `BackendSlot`s on one port with isolated rate-limit cooldowns and live mid-session `backend-switch` | Move beyond N identical CLI clones (correlated blind spots + single-vendor quota walls): let an architect model, parallel fast-patching models, a cross-family reviewer, and an intranet GPU model collaborate concurrently — **each inside 100% of its vendor's native stateful loop** |
| **3. Pre-Disk Cross-Model Verification & Deadlock Auto-Switch** | Bi-directional `SyscallInterceptor` pipeline across all environments (supports same-turn `ShortCircuit` bounce with zero client code changes) | Intercept high-risk `Edit`/`Bash` calls *before disk is touched or an approval dialog interrupts you*: challenge invariants with a cross-family verifier so the primary model **self-heals within the same turn**, or auto-switch backends after repeated identical test failures |
| **4. `tmux`-Style Cross-Client Live Attach & Snapshot Lockstep** | Kernel-persisted `BranchBook v=2` session tree, lossless `cb-*` / `spill-*` paging, persistent background `TaskLedger`, and live OpenAI <-> Anthropic translation | Decouple session life from a single window: run 40 turns in Qoder Desktop, close your laptop, and `Attach` to the exact warm session from `claude`, `codex`, or a mobile console — with conversation rewinds lockstepped to `git`/`jj` snapshots and pre-write conflict alerts |
| **5. Zero-Plaintext "Blindfold Coding" & Egress-Safe Vault** | Pre-disk `$MOLTEN_VAULT_<16-hex>` linear-DFA tokenization and recursive outbound JSON argument restoration | Let cloud models safely edit production configs **without ever seeing real secrets or private network topology**, enforcing path-scoped restoration and blocking outbound network commands (`curl`, webhooks) carrying `$MOLTEN_VAULT_*` tokens |

---

## 60-Second Quick Start

### 1. Install and start

```sh
# macOS / Linux (SHA-256 verified prebuilt binary, falls back to cargo)
curl -fsSL https://raw.githubusercontent.com/SpellingDragon/molten/main/scripts/install.sh | sh

# Windows PowerShell
# irm https://raw.githubusercontent.com/SpellingDragon/molten/main/scripts/install.ps1 | iex

# Or build from source with Cargo (Rust 1.85+)
# cargo install --git https://github.com/SpellingDragon/molten.git --locked molten

mkdir -p ~/.config/molten && [ -f ~/.config/molten/config.toml ] || cp config.example.toml ~/.config/molten/config.toml
molten set-key --generate-gateway-key && molten doctor && molten serve
```

### 2. Connect your client

Replace `molten_CHANGE_ME` with the gateway key generated by `molten set-key` in `~/.config/molten/config.toml`.

**Claude Code** (Anthropic Messages API):

```sh
export ANTHROPIC_BASE_URL="http://127.0.0.1:8318"
export ANTHROPIC_API_KEY="molten_CHANGE_ME"
claude --model gemini-3.1-pro-high
```

**OpenAI Codex CLI** (OpenAI Responses API):

```sh
export OPENAI_BASE_URL="http://127.0.0.1:8318/v1"
export OPENAI_API_KEY="molten_CHANGE_ME"
codex -m gemini-3.1-pro-high
```

**Qoder Desktop** (`~/.qoder/settings.json`, OpenAI Chat Completions API):

```json
{
  "models": {
    "customModels": [
      {
        "name": "molten / Gemini 3.1 Pro",
        "model": "gemini-3.1-pro-high",
        "protocol": "openai",
        "baseUrl": "http://127.0.0.1:8318/v1",
        "apiKey": "molten_CHANGE_ME"
      }
    ]
  }
}
```

**DeepSeek Harness (`dsh`)** (`~/.dsh/profiles/default/cordis.patch.yml`):

```yaml
providers:
  molten:
    api: openai-completions
    baseUrl: http://127.0.0.1:8318/v1
    apiKey: molten_CHANGE_ME
    models:
      - id: gemini-3.1-pro-high
      - id: claude-opus-4-6-thinking
```

---

## Supported Clients & Backends

### Control Clients (Frontend IDEs, CLIs & SDKs)

| Client / SDK | Endpoint | What `molten` Handles Automatically |
| :--- | :--- | :--- |
| **[Claude Code](docs/harnesses/README.md)** | `POST /v1/messages` | `system`, `thinking`, `tool_use` / `tool_result`, images, `x-api-key` or `Bearer` auth, and disposable side-sessions for auto-titles & compaction |
| **Codex CLI** | `POST /v1/responses` | `instructions`, `reasoning.effort`, `function_call_output`, SSE streaming, and stateful `previous_response_id` continuation |
| **[Qoder Desktop](docs/harnesses/qoder.md)** | `POST /v1/chat/completions` | Volatile `<system-reminder>` stripping, read-only compaction forks, and persistent backgrounding for `>120s` commands and sub-agents |
| **[DeepSeek `dsh`](docs/harnesses/dsh.md)** | `POST /v1/chat/completions` | `x-deepseek-harness-session-id` session affinity, trailing runtime reminders, `workflow` backgrounding, and `read_image` routing |
| **OpenAI / Anthropic SDKs** | `/v1/chat/completions`, `/v1/responses`, `/v1/messages`, `/v1/models` | Drop-in compatibility for Cursor, Cline, OpenCode, Orca worktree shells, and custom agent frameworks |

### Backend Reasoning Runtimes (`ReasoningDriver`)

| `upstream` Driver | Underlying Runtime | Auth Source | How Built-in Host Tools Are Physically Locked Off |
| :--- | :--- | :--- | :--- |
| **`acp`** (alias `agy`) | `agy acp` or any ACP v1 stdio CLI | Existing CLI login / OAuth | Empty isolated workspace + official `PreToolUse` `molten hook-gate` (`mcp_only = true`) |
| **`dsh`** | `dsh --profile acp` (primary or co-hosted alongside `acp`) | `dsh` desktop login or `DEEPSEEK_API_KEY` | Auto-generated `dsh-molten.patch.yml` disabling all 15 built-in `tool-*` plugins + `hooks.json` |
| **`claude-code`** | `claude` CLI (`stream-json` mode) | Existing `claude` CLI login or key | Launched with `--tools ""` and `--strict-mcp-config` pointing exclusively to `molten` loopback MCP |
| **`gemini-api`** | Google Gemini `v1beta` HTTPS / SSE | `GEMINI_API_KEY` or `<state-dir>/api_key` | Direct stateless HTTPS API (no local CLI tools) |

---

## Core Mechanisms & Opt-in Capabilities

```mermaid
sequenceDiagram
    autonumber
    participant Client as Control Client<br/>Claude Code / Codex / Qoder / dsh
    participant Molten as molten Runtime Kernel (:8318)<br/>Session Memory + Interceptor & Multi-Env Bus
    participant Backend as Native Reasoning Runtime<br/>agy acp / dsh / claude-code (Host Tools Locked)

    Client->>Molten: Standard OpenAI or Anthropic turn (full chat history)
    Molten->>Backend: Only the ~200 B new delta + clean per-environment local_mcp servers
    Backend->>Molten: Structured tools/call over stdio MCP inside native reasoning loop
    Molten-->>Client: Restore $MOLTEN_VAULT tokens + lock target env params -> return tool_calls
    Note over Client: Executes in your workspace or target env<br/>(preserving your diff view & approval prompt)
    Client->>Molten: Posts tool execution output
    Molten->>Backend: Scrub secrets before spill-* disk write -> resume loop in 2-3 ms
    Backend-->>Client: Streamed reasoning & dual-ledger token settlement
```

Advanced capabilities **default to `false`** for zero baseline overhead. Opt in via `~/.config/molten/config.toml` (or `MOLTEN_FEATURE_*` env vars):

```toml
host = "127.0.0.1"
port = 8318
key = "molten_CHANGE_ME"
upstream = "acp"

[features]
multi_plane = true              # Spawn clean local_mcp_<env> servers to route one toolset across environments
syscall_interceptors = true     # Enable bi-directional tool call/result interceptor chain
vault_redaction = true          # Scrub secrets into reversible $MOLTEN_VAULT_xxxx placeholders before disk writes

[acp]
bin = "agy"
mcp_only = true
allowed_planes = ["local", "gpu_linux"]

[dsh]
enabled = true
bin = "dsh"
dsh_profile = "acp"
models = ["deepseek-flash", "deepseek-v4-pro"]
mcp_only = true
allowed_planes = ["local", "gpu_linux"]

[[execution_planes]]
id = "gpu_linux"
description = "Remote CUDA container routed by your client"
inject_plane_key = true         # Set false for strict-schema clients to route via locked params only
params = { target = "gpu-dev-01", workdir = "/workspace/repo" }
```

- **Multi-Environment Routing Without Tool Bloat (`multi_plane = true`)**: Instead of duplicating 25 tools into 75 prefixed names (`local_bash`, `docker_bash`, `gpu_bash`), `molten` mounts one clean `local_mcp_<env>` server per bound environment and locks target parameters onto tool calls before returning them to your client (selectable per request via `x-molten-planes: local,gpu_linux` or dynamically over MCP).
- **Reversible Secret Vault (`vault_redaction = true`)**: One-way `<REDACTED>` filters break coding agents when the model writes literal `<REDACTED>` back into source files. `molten` tokenizes 9 built-in credential formats plus custom regexes into fixed-width `$MOLTEN_VAULT_<16-hex>` handles *before* temporary spill files hit disk, and restores real values in RAM when passed back in tool arguments.
- **Client-Approved Control MCP (`molten control-mcp`)**: Mount `"command": "molten", "args": ["control-mcp"]` in your client to inspect sessions, rebind environments, or add vault patterns. If the *model* calls any `molten_*` control tool, `molten` never self-executes it silently — it bounces back to your client's permission prompt.

---

## Benchmarks (564 Live Runs)

![SWE-bench Verified 6-setup benchmark summary](assets/readme/swebench-6arm-ablation.png)

Audited on the **shipped `v0.1` single-host binary** across **564 live coding trials** — **300 official Docker-graded `SWE-bench Verified` runs** (`50` tasks x `6` setups) plus **264 multi-language systems runs** (Rust, Go, Python, and terminal tasks; `6,665` audited MCP tool calls) — locked to **DeepSeek-Flash** (`high` effort, `1M` context, offline evaluation, official `$0.30` miss / `$0.006` cache hit / `$1.20` output per `1M` tokens):

| Setup (`N = 50` SWE-bench Verified) | Solved (`Pass@1`) | Median Task / Step Time | Initial Context (`ctx0`) | 50-Task Cost (Median/Task) | Local MCP Resume / Host Escapes |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **`dsh` client -> `molten` -> `qodercli` backend** | **48/50 (96.0%)** | `59.9s` / `1.63s` | **`7,040` tokens** | `$1.00` (`$0.0144`) | **`2.0 ms`** / **`0`** |
| **Native `dsh` (direct API baseline)** | **47/50 (94.0%)** | `45.0s` / `1.30s` | `7,338` tokens | **`$0.81` (`$0.0116`)** | Direct (no kernel) |
| **`dsh` client -> `molten` -> `dsh` backend** | **46/50 (92.0%)** | **`41.5s` / `1.23s`** | `9,010` tokens | `$0.99` (`$0.0127`) | **`2.0 ms`** / **`0`** |
| **Native Qoder (direct API baseline)** | **45/50 (90.0%)** | `48.8s` / `1.38s` | `21,159` tokens | **`$0.83` (`$0.0117`)** | Direct (no kernel) |
| **Qoder client -> `molten` -> `dsh` backend** | **45/50 (90.0%)** | `62.5s` / `1.51s` | `17,247` tokens | `$1.08` (`$0.0126`) | **`3.0 ms`** / **`0`** |
| **Qoder client -> `molten` -> Qoder backend** | **44/50 (88.0%)** | `73.6s` / `1.72s` | **`10,876` tokens** | `$1.00` (`$0.0169`) | **`3.0 ms`** / **`0`** |

1. **1:1 capability preservation**: All 4 same-client `molten` setups match their direct native baseline in paired statistical tests (`49/50` identical task outcomes on `Qoder -> molten -> Qoder`; `48/50 = 96.0%` top solve rate on `dsh -> molten -> qodercli`; 3-run `Pass^3 = 81.8%` across all 4 multi-language setups).
2. **Sub-cent median overhead & `29.8%` faster multi-language runs**: `99.2%–99.4%` Turn-2 cache hits keep SWE-bench median overhead at `+0.09–0.52` cents/task (`62.5s` vs. `48.8s` on `Qoder -> molten -> dsh` from `+80%` extra repository search/test tool calls), while on the 264-run self-contained multi-language suite (`+22%` steps) `Qoder -> molten -> dsh` ties native cost (`$0.741` vs. `$0.745/run`) and finishes **`29.8%` faster** (`33.7s` vs. `48.0s`).
3. **`2–3 ms` local tool bus, zero host escapes**: `6,665` live MCP tool calls resumed in `2.0–3.0 ms` median with `0` unauthorized backend host executions.

Full reports & data: **[Benchmark Overview](docs/BENCHMARK_OVERVIEW.md)** ([中文](docs/BENCHMARK_OVERVIEW.zh-CN.md)) · **[Full Technical Report](benches/results/SWEBENCH_6ARM_TECHNICAL_REPORT.md)** ([中文](benches/results/SWEBENCH_6ARM_TECHNICAL_REPORT.zh-CN.md)) · **[Raw JSON Summary](benches/results/swebench-6arm-summary.json)**

---

## Honest Scope & Current `v0.1` Limitations

![When to use molten vs direct native CLIs](assets/readme/topology-and-boundaries.png)

- **Single machine + raw API key + one client**: If you hold a raw API key on one trusted machine and need no login-bound CLI runtimes, zero-key containers, secret redaction, or multi-backend failover, run your native CLI directly to skip `~0.1–0.5` cents and `2–4` extra discovery turns per task.
- **Session & MCP routing only — never a custom remote shell daemon**: Tools stay 100% owned and executed by attached clients. In `v0.1`, a single client dispatches locked environment parameters onto local/container/remote runners; multi-client cross-host session attach (one portable approval console + remote zero-LLM-key coding clients contributing execution planes) is the next milestone.
- **Next-turn environment activation**: Mid-turn `molten_session_bind_planes` changes stage cleanly until the next turn's `session/load` so active tool calls never break.
- **Pattern-based, RAM-only `$MOLTEN_VAULT`**: Scans UTF-8 text against 9 built-in formats + custom regexes (`<= 4,096` mappings/session in RAM, cleared on restart); does not inspect images/binaries or unpatterned prose secrets.
- **Single-host daemon**: Binds `127.0.0.1` by default with local state files; front cross-host client connections with SSH tunnels, Tailscale, or TLS proxies and keep vendor CLIs (`agy`, `dsh`, `claude`) logged in on the reasoning host.

---

## How `molten` Compares

`molten` operates at a different architectural layer than stateless API proxies or multi-branch GUIs — and composes directly underneath them:

| Project | Architectural Layer | Scope & Relationship to `molten` |
| :--- | :--- | :--- |
| **LiteLLM / Claude Code Router / CLIProxyAPI** | **Stateless HTTP API Routers** | Great for unifying `100+` cloud HTTP endpoints, key rotation, and spend dashboards — but sit outside the tool execution loop, cannot let stdio-only ACP CLIs call back into your IDE's tools, and resend full 30 KB chat histories every turn |
| **[Liftgate](https://github.com/acking-you/liftgate)** | **All-in-One Local Agent Gateway + Launcher** | Bundles CLI launchers (`lg cc`, `lg cx`), routing graphs, and TUI/Web dashboards out of the box (using prompt-XML tool adaptation on some ACP paths) |
| **[Orca](https://github.com/stablyai/orca)** | **Multi-Worktree Visual Agent IDE** | Supervises parallel Git worktree tabs and Slack/GitHub bots across desktop & mobile (spawning standalone CLIs inside worktrees, often with `--yolo`); **`molten` stacks cleanly underneath Orca** to add zero-`--yolo` tool sandboxing, live backend hot-swap, and `$MOLTEN_VAULT` |
| **`molten`** | **Headless Session & Tool-Bus Runtime Kernel (`< 10 MB`)** | Ships no UI wrapper; owns the closed-loop intersection of **stateful session memory (`30 KB -> 200 B`) + real stdio MCP tool execution**, grafting any frontend onto native stateful runtimes today and scaling toward tri-plane spatial disaggregation |

---

## Documentation

| Guide | What's Inside |
| :--- | :--- |
| **[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)** | Tri-plane vision, internal architecture, 5-crate Rust DAG, local MCP bus lifecycle, and 5-horizon roadmap |
| **[docs/OPERATIONS.md](docs/OPERATIONS.md)** | CLI commands (`serve`, `status`, `doctor`, `set-key`, `control-mcp`), `config.toml` reference, `/health`, and `requests.jsonl` ledger |
| **[docs/DRIVERS.md](docs/DRIVERS.md)** | Setup and host-tool lockdowns for `acp` (`agy`), `dsh`, `claude-code`, and `gemini-api`, plus multi-backend co-hosting |
| **[docs/harnesses/README.md](docs/harnesses/README.md)** | Client integration profiles and structural anchors ([Qoder](docs/harnesses/qoder.md) · [`dsh`](docs/harnesses/dsh.md)) |
| **[docs/PROTOCOLS.md](docs/PROTOCOLS.md)** | OpenAI Chat / Responses & Anthropic Messages normalization, `BranchBook` prefix matching, and HTTP status contracts |
| **[AGENTS.md](AGENTS.md) · [SECURITY.md](SECURITY.md)** | Contributor guide, offline CI contract suites (`cargo test --workspace`), and zero-trust security model |

## License

Licensed under **MITNC-1.0** (MIT + NO CLAUDE License), `SPDX-License-Identifier: LicenseRef-MITNC-1.0`. See [LICENSE](LICENSE).
