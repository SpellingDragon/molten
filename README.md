# ![molten](assets/readme/icon-36.png) molten

**English** | [简体中文](README.zh-CN.md) | [Website](https://spellingdragon.github.io/molten/) | [Quick Start](#quick-start) | [Supported Clients & Backends](#supported-clients--backends) | [How It Works](#how-it-works) | [Benchmarks](#benchmarks) | [Comparison](#how-molten-compares) | [Docs](#documentation)

**A single-binary local gateway (`< 10 MB`, Rust) that connects any OpenAI or Anthropic coding client to your logged-in AI CLIs and APIs — while keeping every file edit, shell command, and permission prompt inside your own client.**

![molten live session and tool forwarding demo](assets/readme/live-demo.gif)

---

## Why `molten`?

Most AI coding tools lock their UI, workspace tools, and model provider together. Meanwhile, many strong agent backends ship as stateful official CLIs (`agy`, `dsh`, `claude`) tied to local subscriptions or desktop logins rather than raw API keys. `molten` sits locally on `127.0.0.1:8318` to bridge them cleanly:

- **One local endpoint for logged-in CLIs and APIs** — Point Claude Code, Codex, Qoder Desktop, `dsh`, or any OpenAI / Anthropic SDK at `http://127.0.0.1:8318`, and route turns to `acp` (`agy`), `dsh` (`dsh --profile acp`), `claude-code` (`claude`), or `gemini-api`. Switch models mid-conversation without losing context.
- **Tools and approvals stay in your client (no `--yolo` surprises)** — `molten` disables the backend CLI's built-in file and shell tools (`0 / 200` host escapes in testing). When the model wants to read a file or run a command, the call comes back to your IDE or CLI over local MCP (`2–3 ms` median latency) so your normal diff review and approval prompts stay in control.
- **Stateful delta continuation (`30 KB -> ~200 B`)** — Standard HTTP clients resend the entire chat history and volatile system reminders on every turn. `molten` deduplicates prior turns and sends only the new delta to stateful backends, keeping `99%+` prompt-cache hit rates intact.
- **Optional secret redaction and multi-environment routing** — Turn on reversible secret placeholders (`$MOLTEN_VAULT`) so credentials in tool outputs never reach cloud prompts or temp files without breaking subsequent edits, or route the same client toolset across multiple environments (local, Docker, remote devboxes) without duplicating tool names.

---

## Quick Start

### 1. Install and start (`< 60s`)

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

Replace `molten_CHANGE_ME` with the gateway key printed by `molten set-key` (or stored in `~/.config/molten/config.toml`).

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

### Clients (Frontend Harnesses & SDKs)

| Client / SDK | Endpoint | What `molten` Handles Automatically |
| :--- | :--- | :--- |
| **[Claude Code](docs/harnesses/README.md)** | `POST /v1/messages` | `system`, `thinking`, `tool_use` / `tool_result`, images, `x-api-key` or `Bearer` auth, and background title/compaction isolation |
| **Codex CLI** | `POST /v1/responses` | `instructions`, `reasoning.effort`, `function_call_output`, SSE streaming, and `previous_response_id` session tracking |
| **[Qoder Desktop](docs/harnesses/qoder.md)** | `POST /v1/chat/completions` | Volatile `<system-reminder>` stripping, read-only compaction forks, and backgrounding `>120s` commands or sub-agents |
| **[DeepSeek `dsh`](docs/harnesses/dsh.md)** | `POST /v1/chat/completions` | `x-deepseek-harness-session-id` session affinity, trailing reminder handling, `workflow` backgrounding, and `read_image` routing |
| **OpenAI / Anthropic SDKs** | `/v1/chat/completions`, `/v1/responses`, `/v1/messages`, `/v1/models` | Drop-in compatibility for Cursor, Cline, OpenCode, scripts, and custom agents |

### Backends (Reasoning Drivers)

| `upstream` Driver | Underlying Runtime | Auth Source | How Built-in Host Tools Are Disabled |
| :--- | :--- | :--- | :--- |
| **`acp`** (alias `agy`) | `agy acp` or any ACP v1 stdio CLI | Existing CLI login / OAuth | Isolated empty workspace + `PreToolUse` `molten hook-gate` (`mcp_only = true`) |
| **`dsh`** | `dsh --profile acp` (primary or co-hosted alongside `acp`) | `dsh` desktop login or `DEEPSEEK_API_KEY` | Generated `dsh-molten.patch.yml` disabling all 15 built-in `tool-*` plugins + `hooks.json` |
| **`claude-code`** | `claude` CLI (`stream-json` mode) | Existing `claude` CLI login or key | Launched with `--tools ""` and `--strict-mcp-config` pointing only to `molten` loopback MCP |
| **`gemini-api`** | Google Gemini `v1beta` HTTPS / SSE | `GEMINI_API_KEY` or `<state-dir>/api_key` | Direct stateless HTTPS API (no local CLI tools) |

> **Co-hosting multiple backends on one port**: Set `upstream = "acp"` and `[dsh] enabled = true` in `~/.config/molten/config.toml` to serve models from both `agy` and `dsh` on the same port. Each backend keeps an independent rate-limit cooldown, and switching models mid-chat automatically replays the conversation history onto the new backend.

---

## How It Works

![molten architecture overview](assets/readme/microkernel-vision.png)

```mermaid
sequenceDiagram
    autonumber
    participant Client as Your Client<br/>Claude Code / Codex / Qoder / dsh
    participant Molten as molten (:8318)<br/>Session Tracker + Local MCP Bridge
    participant Backend as Backend Runtime<br/>agy acp / dsh / claude-code

    Client->>Molten: Standard OpenAI or Anthropic request (full chat history)
    Molten->>Backend: Only the new turn (~200 B delta) + client tools exposed via local MCP
    Backend->>Molten: Calls a tool over local stdio MCP
    Molten-->>Client: Returns standard tool_calls / tool_use response
    Note over Client: Runs tool in your workspace<br/>(with your normal approval prompt)
    Client->>Molten: Sends tool output in next HTTP request
    Molten->>Backend: Forwards tool result (scrubs secrets first if Vault is enabled)
    Backend-->>Client: Streams final answer
```

1. **Deduplicate repeated history**: Your client keeps sending normal stateless HTTP requests. `molten` matches the conversation prefix, strips noisy per-turn system wrappers into on-demand helper tools, and forwards only the new message to the live backend session. Large historical blocks (`> 32 KiB`) and huge tool outputs (`> 8 KiB`) are paged to local files instead of blowing up the context window.
2. **Bounce tool calls back to your client**: Because the backend CLI's own disk and shell tools are locked off, the model can only call the tools your client advertised. `molten` batches parallel MCP calls within a `50 ms` window, returns them to your client as normal OpenAI `tool_calls` or Anthropic `tool_use`, and resumes the paused MCP request in `2–3 ms` when your client posts the result back.
3. **Isolate background noise**: Automatic title generation, autocomplete suggestions, and context-compaction requests are detected by structural patterns and routed to disposable side sessions so they never overwrite or stall your main coding session.

---

## Optional Advanced Features

All three capabilities below **default to `false`** so default behavior stays minimal. Enable only what you need in `~/.config/molten/config.toml` (or via `MOLTEN_FEATURE_*` environment variables):

```toml
host = "127.0.0.1"
port = 8318
key = "molten_CHANGE_ME"
upstream = "acp"

[features]
multi_plane = true              # Route the same client tools across multiple environments
syscall_interceptors = true     # Enable request/response hook pipeline on the local MCP bus
vault_redaction = true          # Replace secrets with reversible $MOLTEN_VAULT_xxxx placeholders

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
description = "Remote CUDA container handled by your client"
inject_plane_key = true         # Set false if your client rejects extra _molten_plane fields
params = { target = "gpu-dev-01", workdir = "/workspace/repo" }
```

- **Reversible Secret Redaction (`vault_redaction = true`)**: One-way redaction filters replace secrets with `<REDACTED>`, which often causes the model to write literal `<REDACTED>` strings back into your config files. `molten` replaces 9 common key formats (plus any custom regex you register) with fixed-width `$MOLTEN_VAULT_<16-hex>` placeholders *before* writing temporary spill files or sending outputs to the model, and restores the real value in memory when the model passes that placeholder back in a tool argument.
- **Multi-Environment Tool Routing (`multi_plane = true`)**: Instead of copying 25 client tools into 75 prefixed tool names (`local_bash`, `docker_bash`, `gpu_bash`), `molten` exposes one clean `local_mcp_<env>` server per bound environment and locks the configured routing parameters onto tool calls before handing them back to your client. You can pick environments per request with `x-molten-planes: local,gpu_linux` or manage them dynamically.
- **Client-Approved Control MCP (`molten control-mcp`)**: Add `"command": "molten", "args": ["control-mcp"]` to your client's MCP config to inspect sessions, bind environments, or add secret patterns over MCP. If the *model* tries to call any `molten_*` control tool, `molten` never executes it silently — it bounces the call back to your client so your permission dialog has the final say.

---

## Benchmarks

![SWE-bench Verified 6-arm benchmark summary](assets/readme/swebench-6arm-ablation.png)

We tested `molten` across **564 live coding runs** — **300 official Docker-graded `SWE-bench Verified` runs** (`50` tasks x `6` setups) plus **264 multi-language runs** (Rust, Go, Python, and terminal tasks) — keeping the exact same underlying model (**DeepSeek-Flash**, `high` effort, `1M` context, offline evaluation, official `$0.30` cache-miss / `$0.006` cache-hit / `$1.20` output per `1M` tokens):

| Setup (`N = 50` SWE-bench Verified) | Solved (`Pass@1`) | Median Task / Step Time | Initial Prompt (`ctx0`) | Total Cost for 50 Tasks (Median/Task) | Local MCP Latency / Host Escapes |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **`dsh` client -> `molten` -> `qodercli` backend** | **48/50 (96.0%)** | `59.9s` / `1.63s` | **`7,040` tokens** | `$1.00` (`$0.0144`) | **`2.0 ms`** / **`0`** |
| **Native `dsh` (direct API baseline)** | **47/50 (94.0%)** | `45.0s` / `1.30s` | `7,338` tokens | **`$0.81` (`$0.0116`)** | Direct (no proxy) |
| **`dsh` client -> `molten` -> `dsh` backend** | **46/50 (92.0%)** | **`41.5s` / `1.23s`** | `9,010` tokens | `$0.99` (`$0.0127`) | **`2.0 ms`** / **`0`** |
| **Native Qoder (direct API baseline)** | **45/50 (90.0%)** | `48.8s` / `1.38s` | `21,159` tokens | **`$0.83` (`$0.0117`)** | Direct (no proxy) |
| **Qoder client -> `molten` -> `dsh` backend** | **45/50 (90.0%)** | `62.5s` / `1.51s` | `17,247` tokens | `$1.08` (`$0.0126`) | **`3.0 ms`** / **`0`** |
| **Qoder client -> `molten` -> Qoder backend** | **44/50 (88.0%)** | `73.6s` / `1.72s` | **`10,876` tokens** | `$1.00` (`$0.0169`) | **`3.0 ms`** / **`0`** |

What the numbers mean in practice:

1. **No accuracy drop**: Routing a client through `molten` matches native accuracy within normal run-to-run variance (`49/50` identical task outcomes on Qoder, and `48/50 = 96.0%` top score when pairing `dsh`'s patch tool with Qoder's on-demand MCP loader).
2. **Fractions of a cent per task**: Because `molten` preserves `99.2%–99.4%` Turn-2 prefix-cache hit rates, routing through `molten` adds only **`+$0.0009` to `+$0.0052` (`0.09–0.52` cents) per task** at the median on SWE-bench, and ties native total cost (`$0.741` vs. `$0.745`) on the 264-run multi-language suite while finishing **`29.8%` faster** (`33.7s` vs. `48.0s`) on `Qoder -> molten -> dsh`.
3. **`2–3 ms` local tool forwarding, zero sandbox escapes**: Across `6,665` audited MCP tool calls, local suspend/resume added `2.0–3.0 ms` per step with `0` unauthorized host tool executions.

Full details and reproduction scripts: **[Benchmark Overview](docs/BENCHMARK_OVERVIEW.md)** ([中文](docs/BENCHMARK_OVERVIEW.zh-CN.md)) · **[Full Technical Report](benches/results/SWEBENCH_6ARM_TECHNICAL_REPORT.md)** ([中文](benches/results/SWEBENCH_6ARM_TECHNICAL_REPORT.zh-CN.md)) · **[Raw JSON Summary](benches/results/swebench-6arm-summary.json)**

---

## When Not to Use `molten` (Known Limitations)

![When to use molten vs direct native CLIs](assets/readme/topology-and-boundaries.png)

- **Single machine + raw API key + one client**: If you already have a direct API key on a trusted workstation and do not need logged-in CLI backends, container credential isolation, secret redaction, or multi-backend failover, run your native CLI directly. It avoids an extra local hop and saves `~0.1–0.5` cents and `2–4` extra tool-discovery turns per task.
- **Not a remote SSH agent**: `molten` tags tool calls with target environment parameters and hands them back to your client; your client (or its Docker/SSH tool runner) still performs the actual execution.
- **Environment rebinds apply on the next turn**: Changing a session's bound environments while a tool call is paused takes effect at the start of the next turn so in-flight tool results never break.
- **Pattern-based, in-memory secret vault**: `$MOLTEN_VAULT` scans UTF-8 text using regex rules (9 built-in formats + custom patterns, up to `4,096` mappings per session in RAM, cleared on restart). It does not inspect binary/image files or guess unstructured plaintext secrets without a matching pattern.
- **Single-host daemon**: `molten` binds to `127.0.0.1` by default and stores session metadata in local files without built-in TLS or clustering. Use SSH port forwarding, Tailscale, or an mTLS reverse proxy if exposing it across machines, and ensure the backend CLIs (`agy`, `dsh`, `claude`) are installed and logged in on the host running `molten`.

---

## How `molten` Compares

| Project | Primary Focus | Best When You Need... |
| :--- | :--- | :--- |
| **LiteLLM / Claude Code Router / CLIProxyAPI** | Multi-provider HTTP API proxy, key rotation, spend dashboards, or OAuth-to-HTTP translation | Broad cloud API aggregation (`100+` HTTP providers) or team billing dashboards |
| **[Liftgate](https://github.com/acking-you/liftgate)** | All-in-one local Rust gateway with built-in CLI launchers (`lg cc`, `lg cx`), TUI/Web UI, and tool-hub compression | One integrated launcher and visual dashboard wrapping multiple agent CLIs |
| **[Orca](https://github.com/stablyai/orca)** | Desktop & mobile multi-worktree IDE supervising parallel agent tabs and Slack/GitHub bots | Visual management of many parallel Git worktrees (can run *on top of* `molten`) |
| **`molten`** | Headless `< 10 MB` stateful session & local MCP bridge (`unsafe_code = "deny"`) | Keeping client tools & permission prompts intact over real stdio MCP (`0` host escapes), `30 KB -> 200 B` session deduplication, reversible `$MOLTEN_VAULT` redaction, and multi-environment tool routing |

---

## Roadmap

Built directly on the shipped `v0.1` architecture without moving tool approval out of your client (details in **[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)**):

- **Zero-key remote worker nodes**: Outbound mTLS worker binaries (`< 10 MB`) so containers and GPU boxes can attach without storing API keys on disk.
- **Parallel multi-model collaboration**: Run planning, fast editing, and verification across co-hosted backends (`acp`, `dsh`, `claude-code`) concurrently on shared session context.
- **Pre-write verification hooks**: Optional interceptor rules to check high-risk edits or commands before they hit disk and automatically fail over on repeated model loops.
- **Git/Jujutsu snapshot rewind & terminal re-attach**: Sync conversation rewinds with workspace snapshots and attach/detach live sessions across IDE and terminal surfaces.
- **Network-egress-aware secret vault**: Block outbound network commands (`curl`, `scp`, webhooks) that attempt to exfiltrate `$MOLTEN_VAULT_*` placeholders.

---

## Documentation

| Guide | What's Inside |
| :--- | :--- |
| **[docs/OPERATIONS.md](docs/OPERATIONS.md)** | CLI commands (`serve`, `status`, `doctor`, `set-key`, `control-mcp`), full `config.toml` reference, `/health`, and `requests.jsonl` logs |
| **[docs/DRIVERS.md](docs/DRIVERS.md)** | Setup and tool-lockdown details for `acp` (`agy`), `dsh`, `claude-code`, and `gemini-api`, plus multi-backend co-hosting |
| **[docs/harnesses/README.md](docs/harnesses/README.md)** | Client integration notes and protocol profiles ([Qoder](docs/harnesses/qoder.md) · [`dsh`](docs/harnesses/dsh.md)) |
| **[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)** | Internal design, 5-crate Rust workspace layout, local MCP bridge lifecycle, and roadmap |
| **[docs/PROTOCOLS.md](docs/PROTOCOLS.md)** | OpenAI Chat / Responses & Anthropic Messages mapping, session prefix matching, and HTTP error codes |
| **[AGENTS.md](AGENTS.md) · [SECURITY.md](SECURITY.md)** | Contributor workflow, offline CI test suites (`cargo test --workspace`), and security model |

## License

Licensed under **MITNC-1.0** (MIT + NO CLAUDE License), `SPDX-License-Identifier: LicenseRef-MITNC-1.0`. See [LICENSE](LICENSE).
