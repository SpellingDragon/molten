# ![molten](assets/readme/icon-36.png) molten

**English** | [简体中文](README.zh-CN.md) | [Website](https://spellingdragon.github.io/molten/) | [User Guide & Recipes](docs/USER_GUIDE.md) | [Quick Start](#60-second-quick-start) | [Clients & Backends](#supported-clients--backends) | [How It Works](#core-mechanisms--default-on-capabilities) | [Benchmarks](#benchmarks-564-live-runs) | [Comparison](#how-molten-compares) | [Docs](#documentation)

**A lightweight runtime kernel for AI agents (`< 15 MB` single Rust binary) — decoupling Control Surfaces, Native Reasoning Runtimes, and Tool Execution around one shared session memory and tool-call bus.**

> **Single workstation (60-second drop-in)**: Connect Claude Code, Codex, Qoder, `dsh`, or any OpenAI/Anthropic client to official stateful CLI runtimes (`agy`, `dsh`, `claude`) — letting every model think inside its vendor's native reasoning loop while keeping **100% of file edits, environment routing, and permission prompts inside your own client**.
>
> **Four-end free distributed topology (same `< 15 MB` binary)**: Co-locate `molten` with any plane or run it standalone as a **4th-End Session Hub** — connecting any control client (with zero-history-prefix live takeover via `x-molten-session-id`), bidirectional execution-plane standard MCP nodes (`molten mcp-serve` + `plane_endpoints` or outbound `molten plane-worker` with zero LLM API keys and zero built-in shell executor), and distributed reasoning peers (`local` / `remote-peer` / outbound `molten reasoning-worker` with pre-first-token `fallback_slots` failover), secured across hosts by **GitHub-style SSH public-key authentication** (`ssh-keygen -Y` over standard HTTP/HTTPS — no SSH tunnels required).

![molten live session and tool bus walkthrough](assets/readme/live-demo.gif)

---

## Why `molten` — From Monolithic Agents to Tri-Plane Computing

![Breaking Vertical AI Coding Silos](assets/readme/problem-pain-points.png)

Most AI coding agents today are built like **single-machine monoliths**: your interactive UI (diff views, skills, approval prompts), conversation memory, workspace tools, and a single vendor's reasoning loop are **welded 1:1 inside one process**.

At the same time, frontier agent capability is no longer shipped as a bare stateless HTTP token endpoint. Labs increasingly ship **end-to-end RL co-trained `(Model + Native Reasoning Runtime)` systems** (`agy`, `dsh`, `claude`, `codex`):

- **If you call bare stateless APIs just to keep your favorite IDE**: models lose the stateful native harness they were trained with, and you cannot use subscription/login-backed official CLIs.
- **If you spawn a vendor's CLI directly**: you give up your existing client workflow and are often forced into `--yolo` / `--dangerously-skip-permissions`, letting a background process modify files behind your IDE's back.
- **If you try bolting together "Client + HTTP Router (LiteLLM / CCR) + External MCP + Worktree Wrapper (Orca)"**: the boundaries between external tools are physically disconnected. An HTTP router sees packets but cannot intercept the tool execution loop; an external MCP server adds extra tools but cannot take over a client's built-in `Read`/`Edit`/`Bash` or deduplicate 30 KB of re-sent chat history; a worktree UI manages terminal tabs but cannot bridge private session memory across vendors.

`molten` is **not just another stateless HTTP API proxy**. Built as a `< 15 MB` memory-safe Rust binary (`unsafe_code = "deny"`), it sits permanently at the **single closed-loop intersection where stateful session memory meets every tool call**:

1. **Shipped today in one `< 15 MB` binary — single-machine co-located OR four-end free topology**:
   - **Keep your client's tools & approvals while running native stateful CLIs**: Locks off the backend CLI's own disk and shell tools (`0 / 200` host escapes in adversarial tests) and routes tool calls over real MCP (`2–3 ms` local median latency).
   - **Stateful delta continuation (`30 KB -> ~200 B`) & zero-prefix live takeover**: Strips repeated chat history and volatile per-turn reminders into on-demand helper tools (`99%+` prompt-cache hit rates), pages `> 32 KiB` context and `> 8 KiB` outputs losslessly, and lets any second client across OpenAI <-> Anthropic dialects resume a live session by sending only `x-molten-session-id` + the new user turn.
   - **Bidirectional 4-end fabric, pre-first-token failover & reversible secret vault**: Co-hosts or distributes `reasoning_slots` (`local` / `remote-peer` / `registered-peer` via `molten reasoning-worker`) with automatic `fallback_slots` failover before the first output chunk; bridges distributed `local_mcp` execution planes via `plane_endpoints` or outbound `molten plane-worker` (falling back to the control client when unmounted); and scrubs secrets into reversible `$MOLTEN_VAULT` handles before disk writes.
2. **Five architectural capabilities along this exact seam (Shipped Foundations & Next Horizons)**:

![From Monolithic Agents to Four-End Spatial Disaggregation](assets/readme/microkernel-vision.png)

| Architectural Horizon | Shipped in `molten` Today | Next-Horizon Extension |
| :--- | :--- | :--- |
| **1. Four-End Spatial Disaggregation (Control, Session Hub, Reasoning & Zero-Key Execution)** | Standalone 4th-end hub or co-located deployment; `ExecutionPlaneSpec` + `local_mcp` + direct HTTP `plane_endpoints` + outbound `molten plane-worker` pure MCP bridge (unmounted planes fall back to control client; **zero LLM API keys on remote hosts, zero built-in remote shell executor**) | Multi-approver team RBAC policies and hardware-attested mTLS identity rotation across large-scale execution fleets |
| **2. Heterogeneous Native-Runtime Fabric on Shared Memory** | Co-hosted and distributed `reasoning_slots` (`local`, `remote-peer`, and outbound `molten reasoning-worker`), isolated cooldown ledgers, live mid-session `backend-switch`, and pre-first-token `fallback_slots` failover | Concurrent multi-slot fan-out and synthesis within a single turn (architect, parallel fast patchers, and cross-family auditor working simultaneously over shared `cb-*` memory blocks) |
| **3. Pre-Disk Cross-Model Verification & Deadlock Auto-Switch** | Bi-directional `SyscallInterceptor` pipeline across local and fabric execution planes (same-turn `ShortCircuit` bounce with zero client code changes) plus pre-first-token `fallback_slots` failover | Policy-driven pre-disk cross-family verifier for high-risk `Edit`/`Bash` calls and automatic backend switching on repeated identical test-failure fingerprints |
| **4. `tmux`-Style Cross-Client Live Takeover & 1-Round Tail Sync** | Unified SQLite WAL kernel (`state.db` with incremental per-session `session_branches` UPSERT and unlimited monotonic `session_events`), **zero-history-prefix live takeover** via `x-molten-session-id` or multi-turn `/activate` across OpenAI <-> Anthropic dialects, 1-round tail-window `molten_session_sync`, and persistent `TaskLedger` | Conversation branch rewinds atomically lockstepped with `git` / Jujutsu (`jj`) workspace tree snapshots and pre-write concurrent line-conflict alerts |
| **5. Zero-Plaintext "Blindfold Coding" & Restart-Safe AEAD Vault** | Single-source `SessionVaultStore` (`ChaCha20-Poly1305` AEAD in `state.db` + `0600` `vault.key`) & `InterceptorChain` with parent-child subagent scope sharing, pre-disk redaction of `spill/`, externalized `>32 KiB` `cb-*.txt`, and failover replay messages, plus session-owned `spill-*` reads | Path- and environment-scoped restoration policies plus automatic `ShortCircuit` blocking of public network egress commands (`curl`, webhooks) carrying `$MOLTEN_VAULT_*` tokens |

---

## 60-Second Quick Start

### 1. Install and connect (zero-config, zero `401`)

```sh
# macOS / Linux (SHA-256 verified prebuilt binary, falls back to cargo)
curl -fsSL https://raw.githubusercontent.com/SpellingDragon/molten/main/scripts/install.sh | sh

# Windows PowerShell
# irm https://raw.githubusercontent.com/SpellingDragon/molten/main/scripts/install.ps1 | iex

# Or build from source with Cargo (Rust 1.85+)
# cargo install --git https://github.com/SpellingDragon/molten.git --locked molten

# Auto-bootstrap a local `molten_<hex>` key (0600) and wire the unified `molten mcp` bus:
molten connect qoder     # or: molten connect claude | molten connect dsh
# Add `--mcp-only` to mount only the unified `/v1/mcp` bus while keeping your client's native LLM provider.

molten doctor && molten serve   # Gateway daemon only (molten up rewrites client config and launches a local plane-worker)
```

### 2. Client wiring details

`molten connect <client>` automatically bootstraps a persistent local gateway key in `~/.config/molten/config.toml` (all four core `[features]` enabled by default), wires the single unified `molten mcp` bus across all scenarios (including `--plane <id>` / `--session <id>`), and writes native client locations:

- **Claude Code**: writes top-level `mcpServers` to `~/.claude.json` and Anthropic env overrides to `~/.claude/settings.json` (`env`).
- **Qoder Desktop**: writes `~/.qoder/settings.json` and `~/.qoder/mcp.json` (plus optional workspace `.mcp.json`).
- **DeepSeek Harness (`dsh`)**: writes `~/.dsh/settings.json` (`providers["molten"]`, omitted under `--mcp-only`), `~/.dsh/molten.patch.yml`, and `~/.dsh/mcp.json`.

For manual or headless SDK wiring (replace `molten_CHANGE_ME` with your key in `~/.config/molten/config.toml`):

**Claude Code** (Anthropic Messages API):

```sh
export ANTHROPIC_BASE_URL="http://127.0.0.1:8318"
export ANTHROPIC_API_KEY="molten_CHANGE_ME"
claude --model auto   # supports `auto`, `default`, `-YYYYMMDD` date suffixes, and exact family names
```

**OpenAI Codex CLI** (OpenAI Responses API):

```sh
export OPENAI_BASE_URL="http://127.0.0.1:8318/v1"
export OPENAI_API_KEY="molten_CHANGE_ME"
codex -m gemini-3.1-pro-high
```

**Qoder Desktop** (`~/.qoder/settings.json`, OpenAI Chat Completions API; `providers` block matches `molten connect qoder`, which also merges `mcpServers`):

```json
{
  "providers": {
    "qoder-custom-molten": {
      "id": "qoder-custom-molten",
      "displayName": "Molten",
      "protocol": "openai",
      "type": "openai-compatible",
      "authType": "bearer",
      "model": "gemini-3.1-pro-high",
      "baseUrl": "http://127.0.0.1:8318/v1",
      "apiKey": "molten_CHANGE_ME",
      "models": [
        {
          "id": "gemini-3.1-pro-high",
          "model": "gemini-3.1-pro-high",
          "name": "gemini-3.1-pro-high",
          "displayName": "gemini-3.1-pro-high",
          "contextWindow": 128000,
          "maxInputTokens": 128000,
          "maxOutputTokens": 16384
        }
      ]
    }
  }
}
```

**DeepSeek Harness (`dsh`)** (`~/.dsh/settings.json` `providers.molten` JSON block matching `molten connect dsh`; `~/.dsh/molten.patch.yml` is a Cordis patch, not a top-level `providers:` map):

```json
{
  "providers": {
    "molten": {
      "id": "molten",
      "displayName": "Molten",
      "protocol": "openai",
      "type": "openai-compatible",
      "authType": "bearer",
      "model": "gemini-3.1-pro-high",
      "baseUrl": "http://127.0.0.1:8318/v1",
      "apiKey": "molten_CHANGE_ME",
      "models": [
        {
          "id": "gemini-3.1-pro-high",
          "model": "gemini-3.1-pro-high",
          "name": "gemini-3.1-pro-high",
          "displayName": "gemini-3.1-pro-high",
          "contextWindow": 128000,
          "maxInputTokens": 128000,
          "maxOutputTokens": 16384
        }
      ]
    }
  }
}
```

### 3. Common Setups at a Glance (Step-by-Step Recipes)

Looking for a specific multi-machine or multi-client workflow? Jump straight to a copy-paste recipe in **[docs/USER_GUIDE.md](docs/USER_GUIDE.md)**:

| Scenario | One-Line How It Works | Recipe |
| :--- | :--- | :--- |
| **Remote Linux / GPU / Container (0 API Keys, 0 Idle Processes)** | Run `molten plane-worker --hub https://<hub> --plane gpu_box --harness claude` on the remote box (SSH public-key auth, sleeps at 0 processes when idle) and point your client at `https://<hub>/p/gpu_box` | **[Recipe 2](docs/USER_GUIDE.md#recipe-2-remote-dev-box--container-with-zero-api-keys--zero-idle-processes)** |
| **Four-End Separated Execution (`A -> Hub -> B -> C`)** | Connect Control `A` via the single unified `molten mcp` bus (`molten connect qoder --plane target_repo`) and use `/p/target_repo/v1`: workspace edits & tests execute on Cold `C`, while interactive UI tools (`AskUserQuestion`, `ExitPlanMode`) fall back to `A` | **[Recipe 3](docs/USER_GUIDE.md#recipe-3-four-end-separated-execution-pplanev1--unified-molten-mcp)** |
| **`tmux`-Style Cross-Client Live Session Handoff** | Point any second CLI/IDE at `http://127.0.0.1:8318/s/latest/v1` (or pull a 1-round tail snapshot via `molten_session_sync` / reclaim multi-turn windows via `/activate`) to continue across OpenAI <-> Anthropic dialects with zero history resend | **[Recipe 4](docs/USER_GUIDE.md#recipe-4-tmux-style-live-session-handoff-across-clients--protocols)** |
| **Sticky Failover & Restart-Safe `$MOLTEN_VAULT`** | Single-session CLI glitches self-heal silently on the same slot; true quota/timeout faults fail over to `fallback_slots` and stay sticky while healthy; secrets round-trip via AEAD `$MOLTEN_VAULT_<16-hex>` across restarts and child subagents without plaintext `cb-*.txt` or `<REDACTED>` corruption | **[Recipe 5](docs/USER_GUIDE.md#recipe-5-automatic-failover-self-healing-sessions--reversible-secret-vault)** |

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
| **`dsh`** | `dsh --profile acp` (primary or co-hosted alongside `acp`) | `dsh` desktop login or `DEEPSEEK_API_KEY` | Auto-generated `dsh-molten.patch.yml` disabling 15 built-in plugins (14 `tool-*` plugins plus `mcp-resources`) + `hooks.json` |
| **`claude-code`** | `claude` CLI (`stream-json` mode) | Existing `claude` CLI login or key | Launched with `--tools ""` and `--strict-mcp-config` pointing exclusively to `molten` loopback MCP |
| **`gemini-api`** | Google Gemini `v1beta` HTTPS / SSE | `GEMINI_API_KEY` or `<state-dir>/api_key` | Direct stateless HTTPS API (no local CLI tools) |
| **`codex`** | `codex exec --json` subprocess (`resume` continuation) | Existing `codex login` ChatGPT subscription (`CODEX_HOME/auth.json`) | Keeps local `config.toml` (no `--ignore-user-config`/`--strict-config`); 29 `-c` lockdown overrides + pre-trusted `PreToolUse` gate hook + `strict_mcp` user-MCP disable; loopback MCP via `-c mcp_servers.*` |

---

## Core Mechanisms & Default-On Capabilities

```mermaid
sequenceDiagram
    autonumber
    participant Client as Control Client<br/>Claude Code / Codex / Qoder / dsh
    participant Molten as molten Runtime Kernel (:8318)<br/>Session Memory + Interceptor & Multi-Env Bus
    participant Backend as Native Reasoning Runtime<br/>agy acp / dsh / claude-code / codex (Host Tools Locked)

    Client->>Molten: Standard OpenAI or Anthropic turn (full chat history)
    Molten->>Backend: Only the ~200 B new delta + clean per-environment local_mcp servers
    Backend->>Molten: Structured tools/call over stdio MCP inside native reasoning loop
    Molten-->>Client: Restore $MOLTEN_VAULT tokens + lock target env params -> return tool_calls
    Note over Client: Executes in your workspace or target env<br/>(preserving your diff view & approval prompt)
    Client->>Molten: Posts tool execution output
    Molten->>Backend: Scrub secrets before spill-* disk write -> resume loop in 2-3 ms
    Backend-->>Client: Streamed reasoning & dual-ledger token settlement
```

Advanced capabilities **default to `true`**. Customize or opt out via `~/.config/molten/config.toml` (or `MOLTEN_FEATURE_*` env vars):

```toml
host = "127.0.0.1"
port = 8318
key = "molten_CHANGE_ME"
upstream = "acp"

[features]
multi_plane = true              # Control @plane model variant expansion in /v1/models (northbound MCP name stays local_mcp; pool routes across planes)
syscall_interceptors = true     # Enable bi-directional tool call/result interceptor chain
vault_redaction = true          # Scrub secrets into reversible $MOLTEN_VAULT_xxxx placeholders before disk writes
distributed_fabric = true       # Enable /v1/fabric/* for 4-end execution & reasoning interconnection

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
description = "Remote CUDA sandbox (bridged via plane_endpoints, plane-worker, or client fallback)"
inject_plane_key = true         # Set false for strict-schema clients to route via locked params only
params = { target = "gpu-dev-01", workdir = "/workspace/repo" }

# Optional: direct standard HTTP/HTTPS MCP endpoint (expose remote stdio MCP via `molten mcp-serve --host 0.0.0.0 --port 8320 --mcp-stdio ...`)
# Non-local URLs authenticate automatically via SSH (`molten auth add-key`); NAT hosts can dial outbound via `molten plane-worker`.
# [[plane_endpoints]]
# plane_id = "gpu_linux"
# mcp_url = "https://gpu.example.com:8320/mcp"

# Optional: mix local, remote-peer, and registered-peer reasoning slots with pre-first-token failover
# [[reasoning_slots]]
# id = "agy_primary"
# mode = "local"
# kind = "acp"
# fallback_slots = ["dsh_peer"]
#
# [[reasoning_slots]]
# id = "dsh_peer"
# mode = "registered-peer"      # Served outbound by `molten reasoning-worker --hub <url> --slot dsh_peer`
# kind = "dsh"
# models = ["deepseek-flash", "deepseek-v4-pro"]
```

- **Four-End Free Topology, Standard `mcp-serve` & Pure-Rust SSH Auth (`distributed_fabric = true`, default on)**: Deploy `molten` co-located on one workstation or standalone as a 4th-end hub. Reachable execution hosts expose standard HTTP(S) MCP via `molten mcp-serve --host 0.0.0.0 --port 8320 --mcp-stdio <cmd...>` and bind under `[[plane_endpoints]]` (or zero-resident `ssh://` URLs), while NAT/container zero-LLM-key hosts dial outbound via `molten plane-worker --hub https://<hub> --plane gpu_linux --mcp-stdio <cmd...>`. All non-local traffic across Hub, `mcp-serve`, workers, and control CLIs automatically enforces **GitHub-style SSH public-key authentication** (pure-Rust `ssh-key` in-memory SSHSIG verification over HTTP/HTTPS, persistent `token_ttl_secs = 0` tokens in `state.db` revoked immediately on `molten auth remove-key`). Reasoning hosts run `local`, `remote-peer`, or outbound `molten reasoning-worker` slots with **sticky failover** (staying on a healthy fallback slot after primary cooldown expiry so warm context is preserved), model aliases (`auto`/`default`, `-YYYYMMDD` date-suffix stripping), and race-free cancellation.
- **Zero-Prefix Cross-Protocol Live Takeover & 1-Round Tail Sync (`x-molten-session-id`, `molten_session_sync`)**: Every HTTP/SSE turn emits `x-molten-session-id` and `x-molten-backend-slot`. Any second client — even switching between OpenAI Chat/Responses and Anthropic Messages — can catch up in a single round via `molten_session_sync` (default tail window + cold `openingSummary`), reclaim multi-turn windows via `/activate`, or send `x-molten-session-id` with zero history resend.
- **Multi-Environment Routing Without Tool Bloat (`multi_plane = true`, default on)**: Pure-local `/v1/mcp` exposes only clean control tools (zero always-error placeholder workspace tools). When a detached execution plane is bound, `molten` routes remote workspace tools on demand (auto-refreshing cold endpoint catalogs), strips subagent `isolation` parameters at runtime, and transparently returns client-owned UI tools to the active control endpoint.
- **Restart-Safe AEAD Secret Vault (`vault_redaction = true`, default on)**: One-way `<REDACTED>` filters break coding agents when the model writes literal `<REDACTED>` back into source files. `molten` shares a single canonical `SessionVaultStore` (`ChaCha20-Poly1305` AEAD in `state.db` + `0600` `vault.key`) and `InterceptorChain` across engine, tool pool, and unified MCP bus — sharing parent Vault scope with child subagents, redacting `spill/`, externalized `>32 KiB` `cb-*.txt`, and failover replay messages before disk writes or upstream transit, and restoring real values in RAM on outbound execution.
- **Unified Self-Describing MCP Bus (`molten mcp` / `POST /v1/mcp`)**: Mount one entry (`"command": "molten", "args": ["mcp"]`, configured automatically by `molten connect`) for all 17 control tools, 1-round `molten_session_sync`, runtime context, and remote plane execution — with authenticated compatibility routing for `/v1/planes/:plane_id/mcp` and automatic local hub auto-wake via `fs4` kernel `flock`. If the *model* calls any `molten_*` control tool, `molten` never self-executes it silently — it bounces back to your client's permission prompt.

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

## Honest Scope & Engineering Boundaries

![When to use molten vs direct native CLIs](assets/readme/topology-and-boundaries.png)

- **Single machine + raw API key + one client**: If you hold a raw API key on one trusted machine and need no login-bound CLI runtimes, zero-key containers, secret redaction, or multi-backend failover, run your native CLI directly to skip `~0.1–0.5` cents and `2–4` extra discovery turns per task.
- **Pure session & MCP routing — never a built-in remote shell daemon**: `molten` (including `molten mcp-serve` and `molten plane-worker`) embeds zero arbitrary shell or file executors. Execution tools always live in your attached control client or your chosen standard MCP server bridged via `plane_endpoints` / `molten plane-worker` (with unmounted planes falling back to the control client).
- **Pre-first-token failover & immediate plane binding**: `fallback_slots` replays onto backup reasoning slots only when a primary slot is cooling down or fails *before* emitting the first output chunk (never tearing mid-stream replies); mid-turn `molten_session_bind_planes` updates bindings immediately (`immediate: true`, `stagedForReload: false`), with upstream MCP mounts aligned on subsequent session preparation/load.
- **Pattern-based, AEAD-persisted `$MOLTEN_VAULT`**: Scans UTF-8 text against 9 built-in credential formats + custom regexes (single custom pattern length limit `4,096` bytes, not a handle count cap); handles are `$MOLTEN_VAULT_` plus 16 uppercase hex digits, encrypted with ChaCha20-Poly1305 AEAD into `state.db` (`vault_handles` table) under a `0600` `vault.key` and survive restarts (rehydration into a new session depends on session/scope keys); does not inspect images/binaries or unpatterned prose secrets.
- **Loopback default & forced non-local SSH public-key auth**: Binds `127.0.0.1` by default (accepting local `key` or SSH tokens). Any non-local access (non-loopback bind host, `auth.require_ssh_auth = true`, non-loopback peer IP, or non-loopback `X-Forwarded-For` / `Forwarded` / `X-Real-IP` proxy headers) strictly rejects static keys (`401`) and requires GitHub-style SSH public-key auth (`molten auth add-key` + `ssh-keygen -Y` over HTTP/HTTPS; front public deployments with HTTPS reverse proxies for transport encryption, and keep vendor CLIs logged in on whichever node hosts each reasoning slot).

---

## How `molten` Compares

`molten` operates at a different architectural layer than stateless API proxies, MCP server toolkits, or multi-branch GUIs — and composes directly underneath them (full side-by-side matrix in **[docs/USER_GUIDE.md](docs/USER_GUIDE.md#3-choosing-the-right-tool--competitor-comparison)**):

| Project | Architectural Layer | Scope & Relationship to `molten` |
| :--- | :--- | :--- |
| **LiteLLM / OpenRouter / Claude Code Router / CLIProxyAPI** | **Stateless HTTP API Routers** | Great for unifying `100+` cloud HTTP endpoints, key rotation, and spend dashboards — but sit outside the tool execution loop, cannot let stdio-only ACP CLIs call back into your IDE's tools, and resend full 30 KB chat histories every turn |
| **Docker MCP Toolkit & Gateway** | **Containerized MCP Server Catalog & Aggregator** | One-click Dockerized third-party MCP servers (Postgres, Playwright, GitHub); **composes directly with `molten`** (`molten plane-worker --mcp-stdio docker mcp gateway run`), while `molten` adds stateful CLI reasoning, `30 KB -> 200 B` delta continuation, and zero-key remote `--harness` execution |
| **[Liftgate](https://github.com/acking-you/liftgate)** | **All-in-One Local Agent Gateway + Launcher** | Bundles CLI launchers (`lg cc`, `lg cx`), routing graphs, and TUI/Web dashboards out of the box (using prompt-XML tool adaptation on some ACP paths) |
| **[Orca](https://github.com/stablyai/orca)** | **Multi-Worktree Visual Agent IDE** | Supervises parallel Git worktree tabs and Slack/GitHub bots across desktop & mobile (spawning standalone CLIs inside worktrees, often with `--yolo`); **`molten` stacks cleanly underneath Orca** to add zero-`--yolo` tool sandboxing, live backend hot-swap, and `$MOLTEN_VAULT` |
| **`molten`** | **Headless Session & Tool-Bus Runtime Kernel (`< 15 MB`)** | Ships no UI wrapper; owns the closed-loop intersection of **stateful session memory (`30 KB -> 200 B` + `/s/:id/v1` live takeover) + real MCP tool routing & self-healing slots**, operating either co-located on one workstation or as a standalone 4th-end distributed session hub |

---

## Documentation

| Guide | What's Inside |
| :--- | :--- |
| **[docs/USER_GUIDE.md](docs/USER_GUIDE.md)** | **Start here**: 30-second scenario chooser, 5 copy-paste recipes (local drop-in, remote zero-key `--harness`, 4-end `/p/<plane>/v1`, `tmux`-style `/s/latest/v1` handoff, failover & `$MOLTEN_VAULT`), competitor decision guide, and FAQ |
| **[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)** | Four-end free topology, bidirectional MCP & reasoning fabric, 5-crate Rust DAG, local MCP bus lifecycle, and 5-horizon roadmap |
| **[docs/OPERATIONS.md](docs/OPERATIONS.md)** | CLI commands (`connect`, `up`, `mcp`, `serve`, `auth`, `mcp-serve`, `mcp-harness`, `state`/`session`/`workspace`/`plane`, `status`, `doctor`, `set-key`, `plane-worker`, `reasoning-worker`), `[auth]` & `config.toml`, `state.db`, `/v1/mcp`, `/v1/auth/ssh/*`, `/v1/fabric/*`, `/health`, and structured logs |
| **[docs/DRIVERS.md](docs/DRIVERS.md)** | Setup and host-tool lockdowns for `acp` (`agy`), `dsh`, `claude-code`, `gemini-api`, and `codex`, plus multi-backend co-hosting |
| **[docs/harnesses/README.md](docs/harnesses/README.md)** | Client integration profiles and structural anchors ([Qoder](docs/harnesses/qoder.md) · [`dsh`](docs/harnesses/dsh.md)) |
| **[docs/PROTOCOLS.md](docs/PROTOCOLS.md)** | OpenAI Chat / Responses & Anthropic Messages normalization, `BranchBook` prefix matching, and HTTP status contracts |
| **[AGENTS.md](AGENTS.md) · [SECURITY.md](SECURITY.md)** | Contributor guide, offline CI contract suites (`cargo test --workspace`), and zero-trust security model |

## License

Licensed under **MITNC-1.0** (MIT + NO CLAUDE License), `SPDX-License-Identifier: LicenseRef-MITNC-1.0`. See [LICENSE](LICENSE).
