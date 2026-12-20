# ![molten](assets/readme/icon-36.png) molten

**English** | [简体中文](README.zh-CN.md) | [Website](https://spellingdragon.github.io/molten/) | [Quick Start](#quick-start) | [Trust Boundary](#trust--security-boundary) | [Architecture](docs/ARCHITECTURE.md) | [Protocols](docs/PROTOCOLS.md) | [Drivers](docs/DRIVERS.md) | [Operations](docs/OPERATIONS.md) | [Harnesses](docs/harnesses/README.md)

Split-plane agent runtime plane in Rust 2024: decouple **workspace execution harnesses** from **stateful reasoning runtimes** — just as LSP decoupled editors from language analyzers.

> **Keep your favorite coding IDE, skills, memory, and approval sandbox — plug in, hot-swap, and compose any stateful reasoning runtime underneath.**
>
> `< 10 MB` single Rust binary · Zero Node.js dependency · Official **ACP + stdio MCP + Hooks** contracts · `30 KB -> 200 B` stateful prefix continuation

![molten 4-stage live session and telemetry walkthrough](assets/readme/live-demo.gif)

---

## Why `molten`? — Four Daily Pain Points in AI Coding

![Why molten — Breaking Vertical AI Coding Silos](assets/readme/problem-pain-points.png)

| Daily Bottleneck | What Breaks Today | How `molten` Solves It |
|---|---|---|
| **1. 1:1 Silo Lock-In** | Your custom skills, project memory, diff review UI, and permission rules live inside **Qoder**, **Claude Code**, **Codex**, or **`dsh`** — switching to another stateful reasoning runtime forces you to abandon your entire workspace setup. | **M-to-N Brain Grafting**: Keep 100% of your daily harness UX and local toolset while routing reasoning over standard HTTP to **`agy acp`**, **`dsh --profile acp`**, **`claude` CLI**, or **Gemini `v1beta`**. |
| **2. Dual-Tool Split-Brain & Fake XML** | Running an upstream agent CLI directly often requires `--yolo` / `--dangerously-skip-permissions`, letting it edit disk behind your IDE's back; naive bridges instead inject fake XML tool prompts that hallucinate schemas and abort streams mid-turn. | **100% Sandboxed Loopback MCP**: Upstream native tools are physically locked (`hook-gate` / runtime patch / `--tools ""`), while `molten mcp-stdio` routes real structured `tools/call` requests back into your client's approval sandbox. |
| **3. 30 KB Stateless Replay Tax** | Coding clients resend full message history plus `24-30 KiB` of volatile `<system-reminder>` blocks on every HTTP turn, while background title, autocomplete, and compaction requests overwrite stateful upstream sessions. | **`30 KB -> 200 B` Stateful Diet**: `v=2` prefix digest chains match warm upstream sessions to send hundred-byte incremental deltas, convert huge tool logs into `8 KiB` spill tickets, and isolate background forks into disposable `ephemeral` sessions. |
| **4. Mid-Task Dead-Ends** | Hitting a quota cooldown at Turn 40 of a deep debugging session — or wanting to switch from a heavy architect model to a fast coding specialist — normally wipes your working context clean. | **Single-Port Multi-Backend Hot-Swap**: Co-host `agy acp` and `dsh --profile acp` in one process; switching models under the same `X-Session-Id` automatically migrates normalized conversation history with zero context loss. |

---

## Four Real-World Scenarios

![molten Real-World Workflows](assets/readme/scenarios-showcase.png)

1. **Daily IDE Brain Grafting (`Qoder` / `Claude Code` / `Codex` <-> `agy acp` / `dsh`)**
   Stay inside **Qoder Desktop** (with full diff previews, `.qoder` skills, recalled memory, and interactive tool approvals) or **Claude Code / Codex**, while delegating multi-step reasoning to local stateful **`agy acp`** or **`dsh --profile acp`** sessions. Every `Read`, `Edit`, `Bash`, and `Agent` call suspends upstream and executes locally inside your workspace harness.
2. **Mid-Conversation "Architect -> Sprinter" Relay & Live Quota Failover**
   Use a frontier reasoning model (`agy acp` Opus / Carbon / Orchestrator) for Turns 1-8 to map out a cross-crate refactor, then switch your model dropdown mid-chat under the same `X-Session-Id` to a high-throughput coder (`dsh --profile acp` DeepSeek V4 Pro / Flash or Helium) for Turns 9-40 — or seamlessly fail over when one runtime enters quota cooldown.
3. **Unified Local Control Plane Behind `magpie` & Multi-Client Setups**
   Run one `< 10 MB` `launchd` / `systemd` `molten` daemon exposing **OpenAI Chat Completions** (`/v1/chat/completions`), **OpenAI Responses** (`/v1/responses`), **Anthropic Messages** (`/v1/messages`), and real-time **`/v1/quota`** telemetry simultaneously to every coding client on your workstation, with dual-ledger token settlement and bidirectional `magpie*` / `molten/*` loop immunity.
4. **Safe Execution Layer Underneath Parallel Worktree IDEs ([Orca](https://github.com/stablyai/orca) + `molten`)**
   Supervise 10+ parallel git worktree branches from [Orca](https://github.com/stablyai/orca)'s desktop or mobile UI while routing each worktree's harness through `molten` — combining parallel branch orchestration with strict client-sandbox MCP governance (no `--yolo` host bypasses) and `30 KB -> 200 B` warm prefix continuation across every branch.

---

## How It Works — Split-Plane Architecture & Core Mechanisms

![molten split-plane architecture](assets/readme/hero-architecture.png)

Today's AI coding tools fuse workspace tools, approval UX, and reasoning loops into closed vertical silos. `molten` compiles to a single self-bootstrapping Rust binary (zero Node.js dependency) that establishes an open **M-to-N interoperability layer** between any coding harness (**Qoder**, **`dsh`**, **Claude Code**, **Codex**, custom SDKs, or **`magpie`**) and any stateful reasoning runtime (**`agy acp`**, **`dsh --profile acp`**, **`claude` CLI**, and **Gemini `v1beta` API**) over official **ACP, stdio MCP, and Hooks** contracts — keeping long-context reasoning state upstream while inverting 100% of file, shell, and approval execution back to the workspace plane.

### 1. Native Loopback-MCP Tool Inversion

Instead of simulating tool calls with prompt-injected XML or aborting streams via permission denials, `molten` locks upstream native tools through official Hooks/patches and mounts a real stdio MCP server (`molten mcp-stdio`). Parallel structured `tools/call` requests coalesce in a `50ms` window (`tool_suspend`), execute inside the downstream harness, and resume in place (`tool_resume`) — including 1:1 per-session token binding and `ping` support for `_meta`-less clients. See [protocol pipeline ->](docs/PROTOCOLS.md).

![Native loopback MCP tool inversion](assets/readme/feature-loopback-mcp.png)

### 2. Stateful Context Diet (`30 KB -> 200 B`)

Coding harnesses resend full history plus `~24-30 KiB` of volatile `system-reminder` wrappers on every stateless HTTP turn. `molten` extracts dynamic catalogs into 4 zero-latency built-in MCP tools, matches warm upstream sessions via `v=2` prefix digest chains to transmit hundred-byte incremental deltas, bounds prompts to `32 KiB` via paged `cb-*` blocks, and converts oversized tool logs into `8 KiB` diagnostic spill tickets. See [architecture & guards ->](docs/ARCHITECTURE.md).

![Stateful context diet](assets/readme/feature-context-slim.png)

### 3. Single-Process Multi-Backend Hot-Swap

A single `molten` process can co-host `agy acp` and `dsh --profile acp` on one local port. Switching models mid-conversation under the same `X-Session-Id` triggers automatic full-history migration (`backend-switch`), while isolating per-backend cooldowns and session tokens, filtering recursive gateway routes (`magpie*` and `molten/*`), and returning `~100ms` HTTP `424` fast-fails on missing upstream credentials. See [driver & co-hosting guide ->](docs/DRIVERS.md).

![Single-process multi-backend hot-swap](assets/readme/feature-dual-backend.png)

### Additional Runtime Guarantees

- **Side-channel isolation**: Title generation, input suggestions, auto-reviews, and read-only compaction forks route automatically via structural head anchors to disposable `ephemeral` sessions without polluting active conversation branches.
- **Long-task guardrails**: Sub-agents and `>120s` shell commands convert automatically into a persistent background task ledger, avoiding upstream `180s` synchronous MCP timeouts.
- **Disconnect & drain resilience**: Completed upstream replies persist for single-shot lossless replay across client disconnects, and `SIGTERM` checkpoints in-flight turns before draining.
- **Dual-ledger token settlement**: Preserves positive single-window context meters on every client frame while reconciling exact upstream token deltas on final frames for aggregators such as `magpie`.

---

## Ecosystem Architecture Comparison

| Dimension | Monolithic Agent Silos (Single-Runtime CLIs / IDEs) | Multi-Agent IDE & Worktree Containers ([Orca](https://github.com/stablyai/orca)) | Multi-Provider Agent Gateways ([Liftgate](https://github.com/acking-you/liftgate)) | **`molten` (Split-Plane Agent Interoperability Kernel)** |
|---|---|---|---|---|
| **Architectural Paradigm** | 1-to-1 vertical stack fusing UI, workspace tools, and one reasoning runtime | **1-to-N Desktop/Mobile Agent IDE**: supervises 30+ self-contained CLI agents (`Claude`, `Codex`, `agy`, `dsh --profile acp`, `Qoder CLI`) across Structured Chat & PTY git worktrees | **M-to-N Local Gateway** bundled with CLI launcher, route graphs & web dashboard | **M-to-N Headless Rust Runtime Plane** (`<10 MB` single binary; orthogonal execution & reasoning planes) |
| **Protocol & Auth Contract** | Vendor-specific native runtime | Official CLI processes & machine logins (with status-bar quota polling) | Official CLI processes (`agy acp`, `codex app-server`, `pi --mode rpc`) | **Official ACP / CLI + official stdio MCP / Hooks contracts** |
| **Cross-Harness Brain Grafting** | None (locked to one runtime) | **Not targeted** — each CLI runs its own self-contained agent loop (`agy` runs `agy` tools; `Qoder CLI` runs in PTY) rather than grafting one runtime's reasoning onto another harness's toolset | Supported | **First-class — preserves Qoder, `dsh`, Claude Code, Codex, or custom SDK tools, skills, memory, and UI while composing reasoning runtimes underneath** |
| **Execution Plane & Sandbox Boundary** | Single-process host tools | **Upstream CLI executes native file/shell tools directly** in the worktree (new launches pre-fill `--dangerously-skip-permissions` / `--yolo`; git worktree checkout isolation) | Client-side, though ACP tool routing often falls back to **prompt-injected XML simulation** | **Upstream native tools physically locked (`hook-gate` / `patch` / `--tools ""`); 100% structured stdio `local_mcp` `tool_suspend` / `tool_resume` in client sandbox** |
| **Cross-Runtime Handoff & Side-Channels** | Single runtime only | Explicit UI actions (`Hand off to agent`, `/fork`, `/btw` parallel side-chat tabs) | Route-graph failover & prompt/tool-hub distillation | **Protocol-transparent mid-session `backend-switch`, `v=2` prefix continuation (`30 KB -> 200 B`), and anchor-driven `ephemeral` side-channels** |

**Positioning & Composability:**
- **[Orca](https://github.com/stablyai/orca)** provides a full desktop/mobile Agent IDE for supervising parallel git worktrees, remote hosts, and standalone CLI workers.
- **[Liftgate](https://github.com/acking-you/liftgate)** provides an integrated CLI launcher, multi-instance route graph, and web dashboard across subscription CLIs.
- **`molten`** provides headless split-plane execution governance and native structured MCP tool inversion for any existing harness — and composes orthogonally *underneath* [Orca](https://github.com/stablyai/orca) (running a `molten`-backed harness inside an Orca worktree combines Orca's worktree/mobile supervision with `molten`'s cross-runtime brain grafting and incremental context diet). Full 6-dimension breakdown: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

---

## Supported Harnesses & Runtimes

| Downstream Harness / Gateway | Ingress Route | Calibrated Capabilities |
|---|---|---|
| **[Qoder](docs/harnesses/qoder.md)** | `POST /v1/chat/completions` | Nested reminder & historical skill stripping, read-only compaction fork, `Agent` / `Bash` backgrounding |
| **[DeepSeek Harness (`dsh`)](docs/harnesses/dsh.md)** | `POST /v1/chat/completions` | Native `x-deepseek-harness-session-id`, trailing-reminder live anchoring, `workflow` & `read_image` routing |
| **Claude Code & Anthropic SDKs** | `POST /v1/messages` | Lossless `system`, `thinking`, `tool_use` / `tool_result`, and multimodal projection (`x-api-key` or `Bearer`) |
| **Codex & OpenAI Responses** | `POST /v1/responses` | `instructions`, `previous_response_id` affinity, `reasoning.effort`, and function-call normalization |
| **`magpie` Gateway** | All 3 protocols + `/v1/quota` | Dual-ledger token settlement, HTTP `424` credential fast-fail, `exclude_providers` + `molten/*` loop immunity |

| Upstream Driver (`upstream`) | Official Runtime | Native Tool Lockdown |
|---|---|---|
| **`acp`** (alias `agy`) | `agy acp`, `gemini --experimental-acp`, `codebuddy --acp` | `PreToolUse` `molten hook-gate` via isolated `.agents/hooks.json` |
| **`dsh`** (alias `deepseek-harness`) | `dsh --profile acp` (standalone or co-hosted via `[dsh] enabled = true`) | Auto-generated `dsh-molten.patch.yml` disabling all 15 built-in `tool-*` plugins + `hooks.json` |
| **`claude-code`** (alias `claude`) | `claude -p --output-format stream-json` | Launch flags `--tools ""` + `--strict-mcp-config` |
| **`gemini-api`** (alias `apikey`) | Google Generative Language `v1beta` REST / SSE | Stateless direct API with payload and media budget clipping |

---

## Trust & Security Boundary

| Guarantee | How `molten` Enforces It |
|---|---|
| **Zero Reverse-Engineering** | Drives official local CLI binaries (`agy acp`, `dsh --profile acp`, `claude -p`, `gemini --experimental-acp`, `codebuddy --acp`) exclusively over documented **ACP stdio, stream-json, stdio MCP, and Hooks** interfaces — never spoofing private client fingerprints or undocumented endpoints. |
| **Credentials Stay in Official CLIs** | Upstream login sessions and OAuth tokens remain inside their vendor CLIs; `molten` never scrapes keychains or exfiltrates tokens, binds loopback `127.0.0.1` by default, and enforces constant-time `0600` gateway key authentication. |
| **Empty Workspace + Physical Tool Lockdown** | Upstream CLIs spawn inside an empty `<state-dir>/workspace` directory with built-in file/shell tools physically locked (`PreToolUse` `molten hook-gate`, auto-generated 15-plugin `dsh-molten.patch.yml`, or `--tools "" --strict-mcp-config`). Zero `--yolo` host bypasses; 100% of side effects return to your IDE sandbox. |
| **Memory-Safe & Locally Auditable** | Built across a 5-crate Rust 2024 workspace with `unsafe_code = "deny"`, verified by offline contract suites (`C1-C10`), and locally auditable turn-by-turn via `~/.config/molten/requests.jsonl` and optional `traces/`. |

---

## Quick Start

### 1. Install `molten`

**macOS / Linux (prebuilt SHA-256 verified archive, with automatic `cargo` fallback):**

```sh
curl -fsSL https://raw.githubusercontent.com/SpellingDragon/molten/main/scripts/install.sh | sh
```

**Windows PowerShell:**

```powershell
irm https://raw.githubusercontent.com/SpellingDragon/molten/main/scripts/install.ps1 | iex
```

**From Cargo or Local Checkout (Rust `stable`, MSRV `1.85`):**

```sh
cargo install --git https://github.com/SpellingDragon/molten.git --locked molten
# Or from a local clone: cargo build --release -p molten
```

### 2. Initialize Gateway Key, Verify Readiness & Start Server

```sh
mkdir -p ~/.config/molten
[ -f ~/.config/molten/config.toml ] || cp config.example.toml ~/.config/molten/config.toml

molten set-key --generate-gateway-key   # writes atomic 0600 molten_<hex> key
molten doctor                           # verifies binaries, config & hook permissions
molten serve                            # binds 127.0.0.1:8318 by default
```

### 3. Connect Your Coding Harness in 30 Seconds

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

### 4. Dual-Backend Co-Hosting (`acp` + `dsh --profile acp`) & `magpie` Wiring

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

Register with `magpie`:

```sh
magpie provider add molten \
  url=http://127.0.0.1:8319/v1 \
  responses=http://127.0.0.1:8319/v1 \
  anthropic=http://127.0.0.1:8319 \
  key=molten_CHANGE_ME \
  'header.X-Session-Id=${sessionId}' \
  balance=http://127.0.0.1:8319/v1/quota \
  'balance.path=(1 - geminiWeekly.used) %'
```

---

## Live Session Telemetry Proof

Every prefix match, side-channel isolation, tool cycle, and mid-session backend migration is observable locally via `molten status` and `~/.config/molten/requests.jsonl`:

```json
{"turn":1,"sid":"sess_7f3","backend":"acp","model":"gemini-3.1-pro-high","how":"branch","inBytes":30318,"promptBytes":4306,"toolsCoalesced":2,"status":200}
{"turn":"aux","sid":"sess_7f3","backend":"acp","how":"ephemeral","why":"session-title","effort":"low","status":200}
{"turn":2,"sid":"sess_7f3","backend":"acp","model":"gemini-3.1-pro-high","how":"continue","inBytes":31940,"promptBytes":198,"savedPct":"99.4%","status":200}
{"turn":9,"sid":"sess_7f3","backend":"dsh","model":"deepseek-v4-pro","how":"branch","why":"backend-switch","fromBackend":"acp","status":200}
```

---

## Documentation & Verification

- **[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)** — Split-plane model, `BackendSlot` isolation, 5-crate DAG, state layout, invariants, and 6-dimension competitor comparison.
- **[docs/PROTOCOLS.md](docs/PROTOCOLS.md)** — Tri-protocol projection, `BranchBook` `v=2` digest chain, `32 KiB / 8 KiB` guards, MCP state machine, and HTTP status contract.
- **[docs/DRIVERS.md](docs/DRIVERS.md)** — Lifecycle internals for `acp`, `dsh`, `claude-code`, `gemini-api`, cross-backend migration, and driver extension contract.
- **[docs/OPERATIONS.md](docs/OPERATIONS.md)** — CLI flags, full TOML/JSON defaults, `/health` schema, structured log dictionary, and troubleshooting.
- **[docs/harnesses/README.md](docs/harnesses/README.md)** — Downstream harness profiles and structural anchor calibration ([Qoder](docs/harnesses/qoder.md) · [dsh](docs/harnesses/dsh.md)).
- **[AGENTS.md](AGENTS.md) · [CONTRIBUTING.md](CONTRIBUTING.md) · [SECURITY.md](SECURITY.md)** — 6-step harness calibration PR workflow, `C1-C10` offline contract suite (`cargo test --workspace && cargo test --test contracts`), and security policy.

## License

Licensed under **MITNC-1.0** (MIT + NO CLAUDE License), `SPDX-License-Identifier: LicenseRef-MITNC-1.0`. See [LICENSE](LICENSE).
