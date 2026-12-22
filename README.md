# ![molten](assets/readme/icon-36.png) molten

**English** | [简体中文](README.zh-CN.md) | [Official Website](https://spellingdragon.github.io/molten/) | [Tri-Plane Vision](#beyond-tool-composition--the-tri-plane-microkernel-horizon) | [Official ABI & Zero-Trust](#official-extension-abi--zero-trust-architecture) | [Quick Start](#install-and-wire-in-60-seconds) | [6-Arm SWE-bench Proof](#official-swe-bench-verified-6-arm-factorial-ablation-564-total-trials) | [Architecture](docs/ARCHITECTURE.md) | [Protocols](docs/PROTOCOLS.md) | [Drivers](docs/DRIVERS.md) | [Operations](docs/OPERATIONS.md) | [Harnesses](docs/harnesses/README.md)

**Tri-Plane Cognitive & Syscall Microkernel for AI Agents in Rust 2024** — moving AI engineering out of the monolithic "DOS Single-Task Era" by disaggregating **Control**, **Reasoning**, and **Edge Execution** across independent endpoints around one shared causal memory and syscall bus.

> **Control from one console in your hand, reason on a trusted pool of heterogeneous native-RL runtimes, and execute across an entire fleet of `< 10 MB` zero-credential edge agents.**
>
> `< 10 MB` self-bootstrapping static Rust binary · `unsafe_code = "deny"` · 100% Official **ACP + stdio MCP + Hooks** ABI · `30 KB -> 200 B` causal digest continuation

![molten 4-stage live session and syscall telemetry walkthrough](assets/readme/live-demo.gif)

---

## Ending the "DOS Monolith Era" of AI Agents

![Ending Vertical AI Coding Silos](assets/readme/problem-pain-points.png)

Today's AI coding agents are architected like **1980s DOS programs**: an agent's working memory, lossy compaction logic, workspace tool execution, and a single vendor's reasoning loop are welded 1:1 inside one terminal or IDE window. Meanwhile, frontier capability is no longer delivered as raw stateless token APIs — labs now ship **end-to-end RL co-trained `(Model + Native Reasoning Harness)` systems** (`agy`, `claude`, `codex`, `dsh`), where stripping away the native harness via stateless API wrappers causes severe distribution mismatch (**Harness Mismatch**).

| Structural Deadlock in Today's Stack | Why Naive Proxies & Tool Glue Fail | How the `molten` Microkernel Resolves It |
|---|---|---|
| **Monolithic Session & Harness Lock-In** | Your diffs, skills, and permissions live inside **Qoder**, **Claude Code**, **Codex**, or **`dsh`**, while frontier stateful runtimes live inside vendor CLIs. Switching surfaces or forcing foreign models into one client's prompt template either abandons your workspace or lobotomizes native RL loops. | **Native-Harness Orthogonal Grafting**: Preserve 100% of your control surface while each upstream model executes inside **its own vendor's RL-aligned stateful runtime** (`agy acp`, `dsh --profile acp`, `claude` CLI, Gemini `v1beta`). |
| **Dual-Loop Collision & `--yolo` Escapes** | Spawning an upstream agent CLI directly demands `--yolo` / `--dangerously-skip-permissions` (letting it mutate disk behind your IDE's back); prompt-injected fake XML bridges hallucinate schemas and crash mid-stream. | **Syscall-Level Control-Flow Inversion**: Physically lock all upstream built-in host tools (`hook-gate` / 15-plugin runtime patch / `--tools ""`) and route 100% of side effects through real stdio MCP (`tool_suspend` <-> `tool_resume`) back into your local approval sandbox. |
| **Stateless Replay Tax & Compaction Amnesia** | Clients re-transmit `24-30 KiB` of volatile `<system-reminder>` wrappers plus full chat history every HTTP turn, shattering upstream session caches until irreversible client compaction wipes out early constraints and stack traces. | **Causal Digest Chains & Addressable `cb-*` Pages**: Strip volatile catalogs into 4 zero-latency kernel MCP tools, match warm branches via `v=2` prefix digests to send `~200 B` deltas, and page history/outputs into lossless `32 KiB` `cb-*` blocks and `8 KiB` `spill-*` tickets. |
| **Single-Vendor Quota Walls & Context Rupture** | Multi-hour autonomous sessions and multi-agent workflows hit 5-hour or weekly runtime cooldowns mid-refactor, stranding your in-flight context inside one dead process. | **Isolated `BackendSlot` Co-Hosting & Live Migration**: Co-host heterogeneous stateful runtimes on one local port with independent cooldown ledgers, `~100ms` HTTP `424` fast-fails, and transparent mid-session `backend-switch` history migration under the same `X-Session-Id`. |

---

## Official Extension ABI & Zero-Trust Architecture

`molten` is engineered from the ground up on documented, vendor-sanctioned extension protocols and strict process/capability isolation:

| Security & ABI Pillar | Kernel Enforcement Mechanism |
|---|---|
| **100% Official Extension Contracts** | Drives official runtime binaries (`agy acp`, `dsh --profile acp`, `claude -p`, `gemini --experimental-acp`, `codebuddy --acp`) exclusively through documented **ACP over stdio, CLI `stream-json`, stdio MCP (`JSON-RPC 2.0`), and `PreToolUse` Hooks**. |
| **Native Credential Isolation** | Upstream sessions and credentials remain strictly inside their official runtime CLIs on the reasoning host; `molten` binds loopback `127.0.0.1` by default with constant-time `0600` local key authentication, and distributed edge nodes require zero stored API keys. |
| **Fail-Closed Syscall Lockdown** | Upstream runtimes spawn inside an empty `<state-dir>/workspace` with built-in host tools physically disabled (`molten hook-gate`, auto-generated 15-plugin `dsh-molten.patch.yml`, or `--tools "" --strict-mcp-config`). 100% of file and shell mutations execute inside controlled sandboxes. |
| **Memory-Safe & Deterministically Verified** | Built across a 5-crate Rust 2024 workspace with `unsafe_code = "deny"`, deterministic `BranchBook` `v=2` digest DAG invariants, `C1-C10` offline contract suites plus CI driver/harness guards (`ci_guards`, `driver_contracts`, `harness_contracts`), and turn-by-turn `requests.jsonl` auditability. |

---

## Beyond Tool Composition — The Tri-Plane Microkernel Horizon

![From Monolithic DOS Agents to a Stateful Cognitive and Syscall Microkernel](assets/readme/microkernel-vision.png)

Why can't you assemble the future of AI engineering by combining **an existing client (`dsh` / Qoder) + an HTTP router (`magpie` / LiteLLM) + external MCP servers + a worktree manager (Orca)**?

Because **external tool boundaries are structurally severed**: an HTTP router sees packets but cannot intercept the tool execution loop; an external MCP server adds extra tools but cannot intercept a client's built-in `Read`/`Edit`/`Bash` or rewrite historical `messages[]`; a worktree wrapper manages terminal windows but cannot cross private vendor session memory.

By sitting permanently at the **single closed-loop choke point** where **Canonical Causal Memory (`BranchBook` + `ContextStore`)** meets **Every Tool Syscall (`tool_suspend` <-> `tool_resume`)**, `molten` transforms local split-plane inversion (`v0.1` shipped) into full **Tri-Plane Spatial Disaggregation (`Control × Reasoning × Edge Execution`)** — unlocking five capabilities that no external tool combination can physically build:

- **Disaggregate Control, Reasoning, and Edge Execution — Command Every Edge Agent from One Console** *(v0.1 Local Split-Plane Shipped -> Distributed mTLS Tri-Plane Mesh on Roadmap)*
  Monolithic CLIs weld human UI, credentials, reasoning, and disk access onto one machine; even remote-SSH worktree wrappers still install full CLIs, copy credentials, and run `--yolo` directly on every remote box. `molten` splits **Control**, **Reasoning**, and **Execution** onto three completely independent endpoints:
  1. **Control Endpoint (Anywhere in Your Hand)**: Issue intent and approve diffs from **one unified console** — Qoder Desktop at your desk, `dsh` / Claude Code in a terminal, or a thin mobile/IM controller on the go.
  2. **Reasoning Bastion (Trusted Compute Hub)**: Keep desktop-authenticated runtimes (`agy`, `dsh` desktop account, `claude`, `codex`) and crown-jewel OAuth credentials locked on one trusted workstation or inference server with warm `30 KB -> 200 B` sessions.
  3. **Edge Execution Fleet (`< 10 MB` Zero-Credential Edge Agents)**: Drop `molten`'s zero-dependency static Rust binary onto remote Linux CUDA servers, ephemeral Docker/Firecracker sandboxes, Windows MSVC build nodes, staging K8s pods, or ARM64/IoT edge hosts with **zero API keys on disk** — letting **one Control Endpoint orchestrate, cross-compile, and govern every Edge Agent simultaneously** across namespaced syscalls (`linux_cuda.*`, `win_msvc.*`, `k8s_ro.*`, `sandbox_N.*`).
- **Orchestrate Heterogeneous Native-RL Cognitive Workers on Shared Causal Memory** *(v0.1 Multi-Slot Shipped -> Parallel Sharded Worker Orchestration on Roadmap)*
  Spawning N homogeneous clones of one CLI multiplies correlated reasoning blind spots and slams straight into single-vendor 5-hour/weekly quota walls; calling multiple models via stateless APIs inside one client strips away their native RL loops. `molten` pools **genuinely heterogeneous native Reasoning Workers** onto one shared `cb-*` causal memory store — pairing Frontier Architect Workers (`agy` Opus / Carbon) for system invariants, High-Throughput Sprinter Workers (`dsh` DeepSeek V4 Pro / `codex`) for parallel multi-file implementation across edge sandboxes, Cross-Family Verifier Workers (`claude`) for independent critique, and Air-Gapped Intranet GPU Workers for confidential modules, with every worker thinking inside **100% of its vendor's native RL-aligned loop**.
- **Heal Faulty Patches Below the Syscall Horizon (Pre-Disk Multi-Brain Verification Gate)** *(Kernel Roadmap)*
  Without modifying a single line of closed-source client code (Qoder, Claude Code, Codex), intercept high-risk `Edit` / `Bash` syscalls on `molten`'s internal `mcp-stdio` bus *while the client's HTTP request is still open, before any local or edge disk is touched, and before an approval popup interrupts the developer*. Dispatch a cross-family Verifier Worker (sharing the exact `cb-*` working set) to challenge concurrency/contract invariants, returning defects directly over `mcp-stdio` so the primary brain **self-heals within the same turn** — or automatically transplant a deadlocked working set onto another runtime after repeated identical test failures.
- **Detach Session Life from Single UI Shells (`tmux`-Style Live Attach & Multi-Window Conflict Bus)** *(Kernel Roadmap)*
  Anchor authoritative session state (`BranchBook`, `ContextStore`, warm `BackendSlot`, and running `TaskLedger`) inside `molten` rather than inside one frontend window. Drive Turns 1-40 in **Qoder Desktop** with visual diff review, detach, and seamlessly `Attach` from **`dsh` CLI**, **Claude Code** (across OpenAI <-> Anthropic protocol dialects), or a mobile approval console without dropping the warm reasoning process — while preventing concurrent windows and edge workers on the same repo from clobbering overlapping lines pre-disk.
- **Eliminate Compaction Amnesia (`L1-L3` Cognitive MMU) & Code in Zero-Knowledge Blindfold Mode (`$VAULT`)** *(v0.1 Paging Shipped -> Full L1-L3, Snapshot Lockstep & Symmetric Vault on Roadmap)*
  Expand `molten`'s shipped `cb-*` / `spill-*` externalization into a hierarchical **Cognitive MMU** (lean L1 active window, L2 causal decision index, L3 lossless raw snapshots surviving arbitrary client compactions and brain switches) paired atomically with Git/`jj`/CoW workspace snapshots; and tokenize `.env` secrets, internal IPs, and PII on `tool_resume` (`$MOLTEN_VAULT_01`) while policy-rehydrating on `tool_suspend`, enabling zero-plaintext cloud reasoning across unmodified IDEs and distributed edge nodes.

---

## Shipped Kernel Architecture & Mechanisms (`v0.1` Live)

![molten split-plane microkernel architecture](assets/readme/hero-architecture.png)

### Invert the Execution Plane via Real Loopback MCP

Instead of prompt-injecting brittle XML tool simulations or aborting streams via permission denials, `molten` locks upstream native tools through official Hooks/patches and mounts a real stdio JSON-RPC 2.0 MCP server (`molten mcp-stdio`). Parallel structured `tools/call` requests coalesce within a `50ms` window (`tool_suspend`), execute inside the downstream workspace sandbox, and wake the suspended upstream turn in place (`tool_resume`) — including 1:1 per-session token binding and `ping` heartbeats for `_meta`-less clients. Full state machine: [docs/PROTOCOLS.md](docs/PROTOCOLS.md).

![Native loopback MCP syscall inversion](assets/readme/feature-loopback-mcp.png)

### Reclaim Context Bandwidth via Causal Digest Chains (`30 KB -> 200 B`)

Stateless coding harnesses re-send full history plus `~24-30 KiB` of volatile `<system-reminder>` wrappers every turn. `molten` extracts dynamic catalogs into 4 zero-latency kernel MCP tools (`get_context_block`, `get_runtime_context`, `harness_control_plane`, `task_result`), matches warm upstream sessions via `v=2` prefix digest chains to transmit hundred-byte incremental deltas, bounds prompts to `32 KiB` via paged `cb-*` blocks, and converts oversized tool logs into `8 KiB` line-indexed diagnostic spill tickets. Full invariants: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

![Stateful context diet and initial Cognitive MMU](assets/readme/feature-context-slim.png)

### Schedule Heterogeneous Native Runtimes in One Process

A single `< 10 MB` `molten` daemon co-hosts `agy acp` and `dsh --profile acp` across isolated `BackendSlot`s on one port. Switching models mid-conversation under the same `X-Session-Id` triggers automatic full-history canonical migration (`why = "backend-switch"`), while isolating per-backend cooldown ledgers and session tokens, filtering recursive aggregator routes (`magpie*` and `molten/*`), and returning `~100ms` HTTP `424` fast-fails on missing upstream credentials. Driver internals: [docs/DRIVERS.md](docs/DRIVERS.md).

![Single-process multi-backend hot-swap](assets/readme/feature-dual-backend.png)

### Enforce Production Resilience & Side-Channel Isolation

- **Anchor-driven `ephemeral` isolation**: Title generation, input suggestions, auto-reviews, timeline reports, and read-only compaction forks route automatically via structural head anchors to disposable `ephemeral` sessions without polluting active causal branches.
- **Asynchronous `>120s` syscall ledger**: Sub-agents (`Agent`, `workflow`) and long-running shell builds promote automatically into a persistent `TaskLedger`, eliminating upstream `180s` synchronous MCP timeouts and piggybacking bounded `<task-notification>` frames on subsequent turns.
- **Disconnect replay & graceful `SIGTERM` checkpointing**: Completed upstream replies persist for single-shot lossless replay across client disconnects, and `SIGTERM` checkpoints in-flight turns before draining.
- **Dual-ledger token reconciliation**: Preserves positive single-window context meters on every client frame while reconciling exact upstream token deltas on terminal frames for gateways such as `magpie`.

---

## Ecosystem Architecture Comparison

| Dimension | Monolithic Agent Silos (Single-Runtime CLIs / IDEs) | Multi-Agent Worktree IDEs ([Orca](https://github.com/stablyai/orca)) | Integrated Agent Gateways ([Liftgate](https://github.com/acking-you/liftgate)) | **`molten` (Stateful Cognitive & Syscall Microkernel)** |
|---|---|---|---|---|
| **System Abstraction** | 1-to-1 vertical DOS monolith fusing UI, local tools, and one runtime | **1-to-N Desktop/Mobile Workspace**: supervises 30+ standalone CLI processes across Structured Chat & PTY git worktrees | **M-to-N Local Gateway** bundled with CLI launcher, route graphs & web dashboard | **Headless Rust Microkernel** (`<10 MB` single binary) owning the causal state DAG and loopback syscall bus across orthogonal planes |
| **Protocol & Auth ABI** | Vendor-specific private session stack | Official CLI processes & machine logins | Official CLI processes (`agy acp`, `codex app-server`, `pi --mode rpc`) | **100% official ACP / CLI + official stdio MCP / Hooks extension ABI; zero credentials needed on edge nodes** |
| **Native-Harness Preservation** | Locked to one vendor runtime | Self-contained per tab (`agy` runs `agy` loop & tools; no cross-harness grafting) | Supported across providers | **First-class — runs each model inside its own RL-native runtime while preserving Qoder, `dsh`, Claude Code, or Codex UX, skills & sandbox** |
| **Syscall & Sandbox Boundary** | Single-process host tools | Upstream CLI executes native file/shell tools directly in worktree (pre-fills `--yolo` / skip-permissions) | Client-side, though ACP tool routing often degrades to **prompt-injected XML simulation** | **Upstream native tools physically locked (`hook-gate` / 15-plugin patch / `--tools ""`); 100% structured stdio `local_mcp` `tool_suspend` / `tool_resume`** |
| **Memory & Cross-Runtime Continuity** | Single runtime; lossy client compaction | Explicit UI actions (`Hand off to agent`, `/fork`, `/btw` side tabs) | Route-graph failover & prompt/tool-hub distillation | **Transparent `backend-switch`, `v=2` digest deltas (`30 KB -> 200 B`), addressable `cb-*` / `spill-*` memory pages, and `ephemeral` side-channels** |

**Orthogonal Stacking in Practice:**
- **[Orca](https://github.com/stablyai/orca)** excels as a visual desktop/mobile supervisor for parallel git worktrees and remote hosts.
- **[Liftgate](https://github.com/acking-you/liftgate)** excels when you want an all-in-one CLI launcher and built-in web dashboard.
- **`molten`** operates one layer deeper as the **headless cognitive and syscall microkernel** — and stacks cleanly *underneath* [Orca](https://github.com/stablyai/orca) (running `molten`-backed harnesses inside Orca worktree tabs combines Orca's multi-branch UI with `molten`'s zero-`--yolo` syscall sandbox, `30 KB -> 200 B` causal memory diet, and mid-session cross-runtime hot-swap).

---

## Supported Control Surfaces & Reasoning Runtimes

| Control Surface / Gateway | Ingress Dialect | Calibrated Microkernel Capabilities |
|---|---|---|
| **[Qoder Desktop](docs/harnesses/qoder.md)** | `POST /v1/chat/completions` | Nested reminder & historical skill externalization, read-only compaction fork, `Agent` / long `Bash` auto-backgrounding |
| **[DeepSeek Harness (`dsh`)](docs/harnesses/dsh.md)** | `POST /v1/chat/completions` | Native `x-deepseek-harness-session-id` affinity, trailing-reminder live anchoring, `workflow` & multimodal `read_image` routing |
| **Claude Code & Anthropic SDKs** | `POST /v1/messages` | Lossless `system`, `thinking`, `tool_use` / `tool_result`, and multimodal projection (`x-api-key` or `Bearer`) |
| **Codex CLI & OpenAI Responses** | `POST /v1/responses` | `instructions`, `previous_response_id` affinity, `reasoning.effort`, and function-call normalization |
| **`magpie` Aggregator** | All 3 protocols + `/v1/quota` | Dual-ledger token settlement, `~100ms` HTTP `424` credential fast-fail, `exclude_providers` + `molten/*` loop immunity |

| Upstream `ReasoningDriver` | Official Native Runtime | Physical Native-Tool Lockdown |
|---|---|---|
| **`acp`** (alias `agy`) | `agy acp`, `gemini --experimental-acp`, `codebuddy --acp` | `PreToolUse` `molten hook-gate` inside isolated `<state-dir>/workspace/.agents/hooks.json` |
| **`dsh`** (alias `deepseek-harness`) | `dsh --profile acp` (primary or co-hosted via `[dsh] enabled = true`) | Auto-generated `dsh-molten.patch.yml` disabling all 15 built-in `tool-*` plugins + `hooks.json` + 1:1 session MCP token pool |
| **`claude-code`** (alias `claude`) | `claude -p --output-format stream-json` | Process launch flags `--tools ""` + `--strict-mcp-config` |
| **`gemini-api`** (alias `apikey`) | Google Generative Language `v1beta` REST / SSE | Stateless bounded fallback channel with payload & media budget clipping |

---

## Install and Wire in 60 Seconds

### Install the Single Binary

**macOS / Linux (SHA-256 verified prebuilt binary, with automatic `cargo` source fallback):**

```sh
curl -fsSL https://raw.githubusercontent.com/SpellingDragon/molten/main/scripts/install.sh | sh
```

**Windows PowerShell:**

```powershell
irm https://raw.githubusercontent.com/SpellingDragon/molten/main/scripts/install.ps1 | iex
```

**Cargo / Local Source Checkout (Rust `stable` 2024, MSRV `1.85`):**

```sh
cargo install --git https://github.com/SpellingDragon/molten.git --locked molten
# Or inside a local clone: cargo build --release -p molten
```

### Bootstrap Local Kernel & Verify Readiness

```sh
mkdir -p ~/.config/molten
[ -f ~/.config/molten/config.toml ] || cp config.example.toml ~/.config/molten/config.toml

molten set-key --generate-gateway-key   # writes atomic 0600 molten_<hex> key
molten doctor                           # verifies runtimes, 0700/0600 permissions & hook lockdown
molten serve                            # binds loopback 127.0.0.1:8318 by default
```

### Attach Your Control Surface

**Claude Code (`POST /v1/messages`):**

```sh
ANTHROPIC_BASE_URL="http://127.0.0.1:8318" \
ANTHROPIC_API_KEY="molten_CHANGE_ME" \
claude --model gemini-3.1-pro-high
```

**Codex CLI (`POST /v1/responses`):**

```sh
OPENAI_BASE_URL="http://127.0.0.1:8318/v1" \
OPENAI_API_KEY="molten_CHANGE_ME" \
codex -m gemini-3.1-pro-high
```

**Qoder Desktop (`~/.qoder/settings.json` -> `POST /v1/chat/completions`):**

```json
{
  "models": {
    "customModels": [
      {
        "name": "molten / Gemini 3.1 Pro (ACP)",
        "model": "gemini-3.1-pro-high",
        "protocol": "openai",
        "baseUrl": "http://127.0.0.1:8318/v1",
        "apiKey": "molten_CHANGE_ME"
      }
    ]
  }
}
```

**DeepSeek Harness (`~/.dsh/profiles/default/cordis.patch.yml`):**

```yaml
providers:
  molten:
    api: openai-completions
    baseUrl: http://127.0.0.1:8318/v1
    apiKey: molten_CHANGE_ME
    models:
      - id: gemini-3.1-pro-high
```

### Co-Host Heterogeneous Runtimes (`acp` + `dsh --profile acp`)

Enable `[dsh]` alongside `upstream = "acp"` in `~/.config/molten/config.toml` (for example on port `8319`):

```toml
host = "127.0.0.1"
port = 8319
key = "molten_CHANGE_ME"
upstream = "acp"

[acp]
bin = "agy"
ephemeral_effort = "low"
mcp_only = true

[dsh]
enabled = true
bin = "dsh"
dsh_profile = "acp"
models = ["deepseek-flash", "deepseek-v4-pro"]
exclude_providers = ["magpie"]
mcp_only = true
```

---

## Official SWE-bench Verified 6-Arm Factorial Ablation (564 Total Trials)

![Official SWE-bench Verified 6-Arm Factorial Ablation](assets/readme/swebench-6arm-ablation.png)

Recent cross-harness studies (*HarnessTax*, `arXiv:2612.05657`; *What Does a Harness Buy? Tokens, Mostly*, `arXiv:2610.04433`; *MiniMax Code*, `arXiv:2612.13801`) show that monolithic coding harnesses achieve comparable resolve rates (`within 2 - 5 pp`) while full-featured interactive environments pay a `1.6x - 3.0x` token bill over minimalist CLI loops — seemingly forcing developers on closed commercial APIs to choose between **Human Attention / Team Leverage UX** (IDE diff approvals, rules, plugins, skills) and **Prefix-Cache Token Efficiency**. To prove `molten` breaks that binary tradeoff on unmodified binaries — and to eliminate the "borrowed upstream harness" confounder — we evaluated `molten` across **564 live agent trials** under the exact same base model (**DeepSeek-Flash / DeepSeek-V4.1-Flash**, `reasoning_effort = high`, `max_tokens = 256000`, `1M` context, zero web tools):

- **300 Official `SWE-bench/SWE-bench_Verified` Trials (`N = 50` stratified tasks across 10 repositories x `6` factorial arms + `296` Turn-2 continuations)**: combining **2x Direct Baselines** (`Qoder native`, `Pure dsh`), **2x Same-Harness Identity Controls** (`Qoder -> molten -> Qoder`, `dsh -> molten -> dsh` — identical harness on both ends, zero runtime swap), and **2x Cross-Harness Topologies** (`Qoder + molten + dsh`, `dsh -> molten -> qodercli`), graded strictly inside unmodified `swebench 5.0.2` Docker containers.
- **264 Multi-Language 3-Run Stability Trials (`22` tasks x `4` arms x `3` runs + `240` continuations)**: spanning **Aider Polyglot** (Rust/Go/Python), **Terminal-Bench 2.1**, and **Terminal-Bench Frontier v4** Docker verifiers.

| Arm & Factorial Role (`N = 50` Official SWE-bench) | Resolved Pass@1 | E2E Wall (Med / Mean) | Real Step Med | Initial `ctx0` (`tools_def`) | Turn-1 `eff_in` Total (Med) | Turn-2 Uncached (Cache Hit) | MCP Calls / `tool_resume` |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **`[ID] Qoder -> molten -> Qoder`** (Same-Harness) | **48/50 (96.0%)** | `70.9s` / `128.6s` | `1.48s` | **`15,601` (`3`)** | `4.80M` (`73.3K`) | `172.7K` (`91.7%`) | `1,201` / **`3.0 ms`** |
| **`[BASE] Pure dsh`** (Lean Standalone Baseline) | **47/50 (94.0%)** | `45.0s` / `71.5s` | `1.30s` | `7,338` (`22`) | **`2.71M` (`32.7K`)** | **`9.8K` (`99.4%`)** | n/a (native bound) |
| **`[ID] dsh -> molten -> dsh`** (Same-Harness) | **46/50 (92.0%)** | **`41.5s`** / `80.2s` | **`1.23s`** | `9,010` (`26`) | `3.29M` (`45.3K`) | **`10.0K` (`99.4%`)** | `1,195` / **`2.0 ms`** |
| **`[X-OVER] dsh -> molten -> qodercli`** (Reverse) | **46/50 (92.0%)** | `55.4s` / `80.1s` | `1.71s` | `11,983` (`3`) | `5.36M` (`72.4K`) | `177.7K` (`92.4%`) | `1,174` / **`1.0 ms`** |
| **`[X-OVER] Qoder + molten + dsh`** (Daily Split-Plane) | **45/50 (90.0%)** | `62.5s` / `110.8s` | `1.51s` | **`17,247` (`30`)** | **`4.13M` (`46.3K`)** | **`10.7K` (`99.4%`)** | `1,274` / **`3.0 ms`** |
| **`[BASE] Qoder native`** (Full-Featured IDE Baseline) | **44/50 (88.0%)** | `43.8s` / `71.7s` | `1.34s` | `26,258` (`26`) | `4.76M` (`65.4K`) | `176.0K` (`92.9%`) | n/a (native bound) |

### Key Scientific Takeaways & Topology Selection Guide

> **Evaluation Scope**: The benchmark reports strictly evaluate the task effectiveness and systems efficiency of the **shipped single-host `molten` v0.1 kernel**; they do not claim empirical validation for future multi-host roadmap horizons. Both standalone harnesses (`Pure dsh` at `94.0%`, `Qoder native` at `88.0%`) demonstrate remarkably high baseline maturity on `DeepSeek-Flash (high)`.

- **Zero "Borrowed Harness" Confounder (`48/50 = 96.0%` Same-Harness Pass@1)**: Keeping Qoder on both ends (`Qoder -> molten -> Qoder`, `--tools ""`) achieved the highest Pass@1 in the study (`+8.0 pp` over `Qoder native`, **`20/20 (100%)` on complex `x86_64` tasks**) by pairing `molten` with Qoder CLI's built-in 3-tool lazy MCP meta-interface (`mcp_list` / `mcp_get` / `mcp_call`) to shrink upfront `ctx0` by **`-40.6%`** (`26 -> 3` upfront schemas). All pairwise Pass@1 comparisons satisfy exact `McNemar p >= 0.289` (zero capability loss across protocol boundaries), and across the 3-run 264-trial suite `molten` improved strict 3/3 reliability (`Pass^3`) to **`81.8%` vs. `77.3%`** native.
- **3-vs-3 Causal Proof on Prefix-Cache Economics (`Wilcoxon p = 0.0450`)**: Turn-2 uncached tokens tracked the **upstream** loop's context refresh design (`172.7K - 177.7K` across all 3 live-refresh Qoder-upstream arms at `91.7% - 92.9%` hit vs. **`9.8K - 10.7K` (`99.35% - 99.44%` cache hit)** across all 3 append-only `dsh`-upstream arms, **`-93.9%`**). Pairing Qoder's full-featured workspace with stateful `dsh` via `molten` cut per-task median effective input (`uncached + 0.1 * cache_read`) by **`-29.2%`** (`65.4K -> 46.3K`, cheaper on **37/50 tasks**) and by **`-34.4%`** on the 264-trial multi-language suite.
- **Kernel-Wide Wire, Latency & Zero-Escape Invariants (`4,844` Live MCP Syscalls)**: Across all `200` bridged SWE-bench sessions, Turn-1 inbound HTTP payloads dropped **`-99.30% ~ -99.58%`** (`814.36 MB -> 4.19 MB`), Turn-2 `BranchBook v=2` continuations dropped **`-99.68% ~ -99.89%`** (`35.28 MB -> 81.2 KB`), median loopback `tool_resume` measured **`1.0 - 3.0 ms`**, payload-audited host escapes measured **`0 / 200`**, and external web calls measured **`0 / 300`**.
- **Evidence-Backed Topology Playbook (Including Honest Boundaries)**:
  1. **Full-Featured Daily IDE (`Qoder / Claude Code / Codex -> molten -> dsh / agy`)**: Best when keeping rich IDE diff review, rules, and skills while pairing with an append-only stateful cache loop (`-29.2%` median `eff_in`, `-93.9%` Turn-2 uncached tokens; budget `~1.4x` median E2E time from deeper `25.5`-call verification).
  2. **Complex Legacy Repo Focus (`Client -> molten -> Same Client` with `--tools ""`)**: Best when staying on one vendor runtime while using lazy `26 -> 3` MCP meta-tool projection (`ctx0 -40.6%`, `96.0%` Pass@1; budget `~1.6x` E2E wall time).
  3. **Zero-Credential Edge Containers, Orca Worktrees & Multi-Slot Failover (`dsh -> molten -> dsh` + co-hosted `[acp]`)**: Best when isolating OAuth/API keys off worker sandboxes (`0` host escapes, `41.5s` median E2E, live `backend-switch` failover), paying a transparent **`+21.6%`** protocol token tax over bare CLI.
  4. **Direct Standalone Boundary (`Pure dsh` without `molten`)**: For single-host disposable CLI scripts requiring no IDE diff review, zero-key container isolation, or cross-runtime failover, run `Pure dsh` directly for the lowest raw token footprint (`2.71M`).

> **Two Benchmark Editions Available**:
> - **Public Overview & Scenario Guide** (intuitive visual walkthrough & topology decision tree): **[docs/BENCHMARK_OVERVIEW.md](docs/BENCHMARK_OVERVIEW.md)** ([简体中文](docs/BENCHMARK_OVERVIEW.zh-CN.md))
> - **Full 6-Arm Forensic Technical Report** (statistical tests, 10-repository & difficulty breakdowns, failure post-mortems, reproduction): **[benches/results/SWEBENCH_6ARM_TECHNICAL_REPORT.md](benches/results/SWEBENCH_6ARM_TECHNICAL_REPORT.md)** ([简体中文](benches/results/SWEBENCH_6ARM_TECHNICAL_REPORT.zh-CN.md)) · [Aggregated JSON](benches/results/swebench-6arm-summary.json) · [3-Run 264-Trial Report](benches/results/SIX_DIM_3RUN_REPORT.md) · [Benchmark Suite](benches/README.md)

---

## Verifiable Syscall & Causal Memory Telemetry

Every digest continuation, side-channel isolation, coalesced syscall cycle, and mid-session runtime migration is auditable locally via `molten status` and `~/.config/molten/requests.jsonl`:

```json
{"turn":1,"sid":"sess_7f3","backend":"acp","model":"gemini-3.1-pro-high","how":"branch","inBytes":30318,"promptBytes":4306,"toolsCoalesced":2,"status":200}
{"turn":"aux","sid":"sess_7f3","backend":"acp","how":"ephemeral","why":"session-title","effort":"low","status":200}
{"turn":2,"sid":"sess_7f3","backend":"acp","model":"gemini-3.1-pro-high","how":"continue","inBytes":31940,"promptBytes":198,"savedPct":"99.4%","status":200}
{"turn":9,"sid":"sess_7f3","backend":"dsh","model":"deepseek-v4-pro","how":"branch","why":"backend-switch","fromBackend":"acp","status":200}
```

---

## Specifications & Offline Contract Verification

- **[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)** — Microkernel thesis, split-plane control-flow inversion, `BackendSlot` isolation, 5-crate DAG, invariants, 6-dimension ecosystem comparison, and the 4-pillar microkernel evolution blueprint.
- **[docs/PROTOCOLS.md](docs/PROTOCOLS.md)** — Tri-protocol canonical projection, `BranchBook` `v=2` digest chain, `32 KiB / 8 KiB` paging guards, MCP syscall state machine, and HTTP status contract.
- **[docs/DRIVERS.md](docs/DRIVERS.md)** — Lifecycle internals for `acp`, `dsh`, `claude-code`, `gemini-api`, cross-runtime migration, and `ReasoningDriver` extension contract.
- **[docs/OPERATIONS.md](docs/OPERATIONS.md)** — CLI reference, full TOML/JSON schema, `/health` telemetry, structured audit dictionary, and operational runbooks.
- **[docs/BENCHMARK_OVERVIEW.md](docs/BENCHMARK_OVERVIEW.md) · [benches/results/SWEBENCH_6ARM_TECHNICAL_REPORT.md](benches/results/SWEBENCH_6ARM_TECHNICAL_REPORT.md)** — Public scenario overview and full 564-trial forensic benchmark reports (`300` 6-arm `SWE-bench Verified` + `264` 3-run `Polyglot / Terminal-Bench Frontier` trials).
- **[docs/harnesses/README.md](docs/harnesses/README.md)** — Control-surface calibration profiles and structural anchor specifications ([Qoder](docs/harnesses/qoder.md) · [dsh](docs/harnesses/dsh.md)).
- **[AGENTS.md](AGENTS.md) · [CONTRIBUTING.md](CONTRIBUTING.md) · [SECURITY.md](SECURITY.md)** — Architectural invariants, `C1-C10` offline contract suite plus CI integration guards (`cargo test --workspace && cargo test -p molten --test ci_guards --test driver_contracts --test harness_contracts --test contracts`), and local zero-trust security policy.

## License

Licensed under **MITNC-1.0** (MIT + NO CLAUDE License), `SPDX-License-Identifier: LicenseRef-MITNC-1.0`. See [LICENSE](LICENSE).
