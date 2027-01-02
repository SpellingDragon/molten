# Molten User Guide & Cookbook

**English** | [简体中文](USER_GUIDE.zh-CN.md) | [Back to README](../README.md)

This guide gets you productive with `molten` by starting from **what you want to accomplish**, not internal architecture terms. Every recipe uses the same `< 15 MB` single binary (`molten`).

---

## 1. What `molten` Does in Plain English

Normally, an AI coding tool locks three things into one window:
1. **Your Control Surface** (your favorite IDE or CLI, diff viewer, skills, and permission prompts),
2. **The Reasoning Loop** (a vendor's stateful CLI or cloud model), and
3. **Tool Execution** (reading files and running shell commands on a machine).

`molten` sits between them as a tiny local or remote runtime hub backed by a single embedded SQLite WAL database (`state.db`) so you can **mix and match all three freely**:
- Keep **Claude Code, Codex CLI, Qoder, `dsh`, Cursor, or Cline** as your frontend and approval UI: `molten connect` auto-wires **Qoder, `dsh`, and Claude Code** onto the single unified `molten mcp` bus; **Codex CLI, Cursor, and Cline** connect manually by pointing their OpenAI Base URL at `http://127.0.0.1:8318/v1` (API key = gateway key) and configuring MCP as needed.
- Route reasoning to **official login-backed stateful CLIs** (`agy`, `dsh`, `claude`, `codex`) or **Gemini API**, sending only ~200 B incremental deltas per turn instead of re-uploading 30 KB of chat history.
- Execute workspace tools locally in your client, or remotely on **zero-API-key servers and containers** that sleep at **0 processes** when idle and authenticate via **GitHub-style SSH public keys** over standard HTTP/HTTPS.

### Which Recipe Fits Your Workflow?

| What You Want to Do | Time | Topology | Jump To |
| :--- | :---: | :--- | :--- |
| Use another vendor's stateful CLI login inside your current IDE/CLI without `--yolo` | 60 sec | 1 machine | [Recipe 1](#recipe-1-local-drop-in--keep-your-client-borrow-any-native-reasoning-cli) |
| Run edits & tests on a remote Linux/GPU box or container with **zero API keys** and **zero idle processes** | 3 min | Laptop + Remote Box | [Recipe 2](#recipe-2-remote-dev-box--container-with-zero-api-keys--zero-idle-processes) |
| Physically separate Control (`A`), Session Hub (`H`), Reasoning (`B`), and Execution (`C`) — e.g. self-upgrading repos or untrusted sandboxes | 5 min | 4 endpoints (1–4 hosts) | [Recipe 3](#recipe-3-four-end-separated-execution-pplanev1--unified-molten-mcp) |
| Start a task in Claude Code and continue the **exact live session** from Codex CLI, `dsh`, or a script (`tmux` for agents) | 1 min | Multi-client | [Recipe 4](#recipe-4-tmux-style-live-session-handoff-across-clients--protocols) |
| Add sticky backup-model failover and prevent secrets from leaking to cloud prompts, disk blocks, or breaking file edits | 2 min | Any topology | [Recipe 5](#recipe-5-automatic-failover-self-healing-sessions--reversible-secret-vault) |

```mermaid
flowchart LR
  subgraph Control["1. Control Clients (UI & Approvals)"]
    CC["Claude Code / Codex CLI"]
    QD["Qoder / dsh / Cursor"]
  end
  subgraph Hub["2. molten Hub (< 15 MB, state.db)"]
    SB["Session Memory + Delta Dedup\n+ Unified /v1/mcp + AEAD $MOLTEN_VAULT + SSH Auth"]
  end
  subgraph Reasoning["3. Stateful Reasoning Slots"]
    R1["Local or Remote CLI\n(agy / dsh / claude-code / codex)"]
    R2["Sticky Fallback Slot / Gemini API"]
  end
  subgraph Exec["4. Execution Planes (Zero API Keys)"]
    E1["Client Local Workspace"]
    E2["Cold-Wake Remote Host / Container\n(plane-worker or mcp-serve)"]
  end
  CC & QD <-->|"OpenAI or Anthropic\n(/v1, /s/:id/v1, /p/:plane/v1) + molten mcp"| SB
  SB <-->|"~200 B Delta + Loopback MCP"| R1 & R2
  SB <-->|"Standard MCP over HTTP(S)"| E1 & E2
```

---

## 2. Step-by-Step Copy-Paste Recipes

### Install `molten` Once

```sh
# macOS / Linux
curl -fsSL https://raw.githubusercontent.com/SpellingDragon/molten/main/scripts/install.sh | sh

# Or via Cargo (Rust 1.85+)
# cargo install --git https://github.com/SpellingDragon/molten.git --locked molten
```

---

### Recipe 1: Local Drop-in — Keep Your Client, Borrow Any Native Reasoning CLI

**Goal**: Keep your existing client's diff view and permission prompts while routing reasoning into a local stateful CLI (`agy`, `dsh`, `claude`, or `codex`). `molten` automatically disables the backend CLI's built-in file/shell tools so it cannot touch your disk behind your client's back.

**Fastest path — One-command wiring (`molten connect`)**:

On a fresh machine, `molten connect` automatically bootstraps a strong gateway key (zero `401` mismatch) and wires the unified `molten mcp` bus once (for Claude Code it writes `~/.claude.json` and `~/.claude/settings.json` `env`; add `--mcp-only` if you only want to mount the `molten mcp` bus without changing your client's model provider):

```sh
# Initialize hub & persist upstream choice if desired:
molten up --upstream acp --client claude

# Or connect an individual client directly:
molten connect claude   # writes ~/.claude.json + ~/.claude/settings.json env
molten connect qoder    # wires unified molten mcp + provider
molten connect dsh      # wires unified molten mcp + provider
```

**Manual config & env-var setup (for any OpenAI/Anthropic client)**:

```sh
mkdir -p ~/.config/molten
cat > ~/.config/molten/config.toml <<'EOF'
host = "127.0.0.1"
port = 8318
upstream = "acp"       # Options: "acp" (agy), "dsh", "claude-code", "gemini-api", "codex"

[dsh]
enabled = true         # Co-host dsh models on the same port alongside acp
EOF

molten set-key --generate-gateway-key
molten doctor
molten serve
```

Point your client at `http://127.0.0.1:8318` (use the `key` generated in `~/.config/molten/config.toml`):

- **Claude Code**:
  ```sh
  export ANTHROPIC_BASE_URL="http://127.0.0.1:8318"
  export ANTHROPIC_API_KEY="molten_CHANGE_ME"
  claude --model gemini-3.1-pro-high
  ```
- **OpenAI Codex CLI**:
  ```sh
  export OPENAI_BASE_URL="http://127.0.0.1:8318/v1"
  export OPENAI_API_KEY="molten_CHANGE_ME"
  codex -m dsh/deepseek-flash
  ```
- **Cursor / OpenAI-compatible IDEs**: Set Base URL to `http://127.0.0.1:8318/v1` and API Key to `molten_CHANGE_ME`.

**Verify**: Run `molten status` in another terminal to see gateway mode and active session branches (`mode`, `live sessions`, `branches`); pass `--json` and inspect `backends` (or query `/health`) for backend cooling details.

---

### Recipe 2: Remote Dev Box / Container with Zero API Keys & Zero Idle Processes

**Goal**: Edit and run tests on a remote Linux/GPU server or Docker container **without copying any LLM API keys or OAuth logins onto that server**, and **without installing extra third-party MCP servers**. `molten` can cold-wake an existing CLI (`qodercli`, `claude`, or `dsh`) on the remote host only when a tool call arrives, cache its tool schemas, and retire it back to **0 processes** after idle timeout.

**Step 1 — Declare your execution plane on your Hub** (`[features]` flags `multi_plane`, `syscall_interceptors`, `vault_redaction`, and `distributed_fabric` are all enabled by default):

```toml
# ~/.config/molten/config.toml on Hub
host = "0.0.0.0"
port = 8318
upstream = "acp"

[[execution_planes]]
id = "gpu_box"
description = "Remote Linux GPU workspace"
```

Register the remote box's SSH public key (and your laptop's SSH key if the Hub is remote) — no SSH port forwarding or static remote tokens needed (`molten serve` and `molten doctor` recognize on-disk `authorized_keys` automatically):

```sh
molten auth add-key ~/.ssh/id_ed25519.pub --label my-laptop
molten auth add-key /path/to/gpu_box_id_ed25519.pub --label gpu-box
molten serve
```

**Step 2 — Connect the remote execution box (`gpu_box`)**:

- **Option A — Remote box is behind NAT / firewall (dials outbound to Hub)**:
  ```sh
  molten plane-worker \
    --hub https://hub.example.com:8318 \
    --plane gpu_box \
    --harness claude \
    --workspace /workspace/project \
    --idle-timeout-secs 120
  ```
- **Option B — Remote box has a reachable IP/domain (plain-HTTP MCP endpoint, SSH/Bearer authenticated)**:
  ```sh
  # On gpu_box:
  molten auth add-key /path/to/hub_id_ed25519.pub --label hub
  molten mcp-serve --host 0.0.0.0 --port 8320 --harness claude --workspace /workspace/project
  ```
  Then add `[[plane_endpoints]]` (`plane_id = "gpu_box"`, `mcp_url = "http://gpu.example.com:8320/mcp"`) to the Hub's `config.toml`. `mcp-serve` serves plain HTTP (no TLS termination inside the process) and authenticates non-local peers via SSH/Bearer. For an `https://` `mcp_url`, place a TLS-terminating reverse proxy (e.g. Caddy/Nginx) in front of `mcp-serve` and point `mcp_url` at the proxy HTTPS address (or use a trusted tunnel).

**Step 3 — Route any client to `gpu_box` via URL path (zero custom header setup required)**:

```sh
# Authenticate once over HTTP(S) with your local SSH key (persistent while key remains authorized)
export MOLTEN_TOKEN="$(molten auth login --hub https://hub.example.com:8318 --json | jq -r .token)"

# Notice /p/gpu_box in the Base URL:
export ANTHROPIC_BASE_URL="https://hub.example.com:8318/p/gpu_box"
export ANTHROPIC_API_KEY="$MOLTEN_TOKEN"
claude --model gemini-3.1-pro-high
```

---

### Recipe 3: Four-End Separated Execution (`/p/<plane>/v1` + unified `molten mcp`)

**Goal**: Run a fully disaggregated 4-endpoint chain (`Control A -> Hub H -> Reasoning B -> Cold Execution C`):
- **Control `A`** coordinates the task and handles human-facing interactive tools (`AskUserQuestion`, `ExitPlanMode`, `TodoWrite`, plan reviews).
- **Reasoning `B`** runs on a dedicated inference node (`molten reasoning-worker`) seeing only plane tools (with subagent `isolation` stripped automatically so subagents cannot escape the bound plane).
- **Cold Execution `C`** executes `Read`/`Edit`/`Bash`/`Grep` on the target repository (`molten plane-worker --harness`).

Because `A` and `C` are separated, `A` can even safely orchestrate a full build and upgrade of its own codebase on `C` without disrupting its own running process.

```mermaid
sequenceDiagram
    autonumber
    participant A as Control Client (A)
    participant H as molten Hub (H)
    participant B as Reasoning Worker (B)
    participant C as Cold Execution Plane (C)

    A->>H: POST /p/target_repo/v1/chat/completions (+ unified molten mcp)
    H->>B: ~200 B incremental prompt delta
    B->>H: MCP tool call (workspace Bash / Edit)
    H->>C: Cold-wake harness on C & execute tool
    C-->>H: Tool output (scrubbed via AEAD $MOLTEN_VAULT)
    H-->>B: Resume reasoning in 2-3 ms
    B->>H: Interactive UI tool (AskUserQuestion)
    H-->>A: Automatic ClientFallback -> prompt user on A
```

**1. Start the Hub (`H`)** (all 4 `[features]` flags are enabled by default):

```toml
host = "127.0.0.1"
port = 8318
key = "molten_CHANGE_ME"
upstream = "claude-code"

[[reasoning_slots]]
id = "reasoning_b"
mode = "registered-peer"
kind = "claude-code"
```

```sh
molten serve
```

**2. Register Reasoning Worker (`B`) and Cold Execution Worker (`C`)**:

```sh
# Endpoint B (Reasoning):
molten reasoning-worker --hub http://127.0.0.1:8318 --key molten_CHANGE_ME --slot reasoning_b --kind claude-code

# Endpoint C (Cold Execution — 0 idle processes until a tool runs):
molten plane-worker --hub http://127.0.0.1:8318 --key molten_CHANGE_ME \
  --plane target_repo --harness dsh --workspace /workspace/target-repo
```

**3. Connect Control Client (`A`) to `/p/target_repo/v1` via the unified `molten mcp` bus**:

Run `molten connect qoder --plane target_repo` (or `molten connect claude --plane target_repo`), or add the single unified `molten mcp` entry to `A`'s MCP config:

```json
{
  "mcpServers": {
    "molten": {
      "command": "molten",
      "args": [
        "mcp",
        "--hub", "http://127.0.0.1:8318",
        "--key", "molten_CHANGE_ME",
        "--plane", "target_repo"
      ]
    }
  }
}
```

Point `A`'s model endpoint at `http://127.0.0.1:8318/p/target_repo/v1` (OpenAI) or `http://127.0.0.1:8318/p/target_repo` (Anthropic). Workspace catalog tools execute on `C` through the single authenticated `/v1/mcp` bus, while UI-only tools automatically fall back to `A`.

---

### Recipe 4: `tmux`-Style Live Session Handoff Across Clients & Protocols

**Goal**: Start debugging in **Claude Code** (Anthropic protocol), then seamlessly attach from **Codex CLI**, **Cursor**, or a shell script (OpenAI protocol) without losing context or re-sending prior messages.

Stateful session responses include `x-molten-session-id` (and `x-molten-backend-slot` when non-empty); stateless `gemini-api` direct/fallback responses, `/health`/model listings, and early error responses do not carry it. You can list active sessions anytime with `molten session list`.

- **From any CLI/IDE that only lets you set `BASE_URL` (URL-path takeover via `/s/<selector>`)**:
  ```sh
  # Attach directly to the most recent active session ("latest" or a session UUID prefix):
  export OPENAI_BASE_URL="http://127.0.0.1:8318/s/latest/v1"
  export OPENAI_API_KEY="molten_CHANGE_ME"
  codex -m gemini-3.1-pro-high "Now write a regression test for the root cause we just found."
  ```
- **From any MCP-connected standby client (1-round tail catch-up + multi-turn reclaim)**:
  - Call `molten_session_sync` without `since_seq` (or with `tail: true`) to catch up in a single pull (returns the recent 1-round tail window plus cold `openingSummary`).
  - Call `molten_session_activate` from any multi-turn window to reclaim active control, graft `client_scope`, and record a `SessionPreempted` event for the displaced endpoint.
- **From a script or SDK via `x-molten-session-id` header (zero history prefix needed)**:
  ```sh
  SID="$(molten session list --json | jq -r '.sessions[0].sessionId')"
  curl -s http://127.0.0.1:8318/v1/chat/completions \
    -H "Authorization: Bearer molten_CHANGE_ME" \
    -H "Content-Type: application/json" \
    -H "x-molten-session-id: $SID" \
    -d '{
      "model": "gemini-3.1-pro-high",
      "messages": [{"role": "user", "content": "Summarize our changes in 3 bullet points."}]
    }'
  ```

---

### Recipe 5: Automatic Failover, Self-Healing Sessions & Reversible Secret Vault

**Goal**: Keep long unattended agent runs stable across transient CLI glitches, quota limits, restarts, and `.env` files containing live credentials.

```toml
[[reasoning_slots]]
id = "primary_slot"
mode = "local"
kind = "claude-code"
fallback_slots = ["backup_slot"]

[[reasoning_slots]]
id = "backup_slot"
mode = "local"
kind = "dsh"
```

What `molten` does automatically under the hood (all `[features]` enabled by default):
1. **Single-Session Self-Healing & Sticky Slot Failover**:
   - If a local CLI subprocess exits unexpectedly or loses a single session after an interrupt, `molten` **does not** trip a global slot cooldown — before the first output chunk is sent, it silently rebuilds a fresh session on the **same slot** from its `state.db` transcript and retries once.
   - With healthy `fallback_slots` configured and available, a single `is_failover_eligible` failure (Timeout/Spawn/401/403/408/429/5xx, etc.) before the first output chunk fails over to `backup_slot` and cools the primary slot for `30s` (`FAILOVER_COOLDOWN_MS`), replaying a redacted transcript when `features.vault_redaction` is enabled. With no backup slot available to switch to: `429` rate limits cool for `60s` (returns `429`), `401` cools for `60s` (returns `424`), and `403` cools for `600s` (returns `424`); Timeout/`is_slot_fault()` failures accumulate via `record_failure` and cool for `60s` only after `>=3` consecutive failures (Timeout returns `504` on that failure), with no failover on this path. Non-slot session-level faults do not count toward slot cooldown.
   - Once a session has failed over to a healthy `backup_slot`, it **stays sticky** on that bound backup slot (keeps `backup_slot` instead of reverting) even after `primary_slot`'s cooldown expires **provided** the request did not explicitly specify a slot prefix, the bound backup slot remains in the failover chain of the resolved slot and is not cooling down, and `resolve_model_for_slot` resolves the requested model on it (no `fallback_model_for_slot` fallback); otherwise the session switches to this turn's resolved slot, avoiding blind thrashing.
2. **Restart-Safe AEAD `$MOLTEN_VAULT` Redaction**:
   - Traditional `<REDACTED>` filters break coding agents when the model writes literal `<REDACTED>` back into config files.
   - `molten` replaces 9 built-in secret formats (AWS, GitHub, OpenAI/Anthropic keys, JWTs, PEM blocks, Bearer tokens, plus custom regexes) with fixed-width `$MOLTEN_VAULT_<16-hex>` handles before writing `spill/` files, `> 32 KiB` `cb-*.txt` context blocks, or failover replay prompts.
   - Handles are encrypted with `ChaCha20-Poly1305` AEAD in `state.db` using a `0600` `vault.key` (surviving restarts) and shared across parent-child subagent scopes, then restored seamlessly when the model passes a handle back in a tool argument.

---

## 3. Choosing the Right Tool — Competitor Comparison

`molten` solves a specific problem — **decoupling stateful agent memory, native CLI reasoning loops, and MCP tool execution** — and often complements rather than replaces other tools in your stack.

| Dimension | LiteLLM / OpenRouter / Claude Code Router | Docker MCP Toolkit & Gateway | Liftgate | Orca (Multi-Worktree Agent IDE) | `molten` |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Primary Role** | Stateless cloud LLM HTTP proxy & spend management | Containerized MCP server catalog & aggregator | All-in-one local agent launcher, router & TUI/Web dashboard | Visual multi-worktree desktop/mobile supervisor | **Headless session memory & unified MCP tool-bus runtime kernel** |
| **Drives Login-Backed Stateful CLIs (`agy`, `dsh`, `claude`, `codex`)** | No (stateless HTTP APIs only) | No (hosts MCP tools, not reasoning loops) | Yes (includes prompt-XML adaptation on some ACP paths) | Spawns standalone CLIs per worktree (often with `--yolo`) | **Yes — native stdio ACP/stream-json/JSONL with host tools physically locked off** |
| **Multi-Turn History Deduplication (`30 KB -> ~200 B`)** | No (re-sends full message array every turn) | N/A | Partial | Handled inside each spawned CLI | **Yes (`BranchBook v=2` prefix delta + volatile reminder stripping)** |
| **Cross-Client / Cross-Protocol Live Session Handoff** | No | No | No | Within Orca UI tabs | **Yes (`/s/:id/v1`, `x-molten-session-id`, tail sync & `/activate`, OpenAI <-> Anthropic)** |
| **Remote Zero-API-Key Execution & Zero-Idle-Process Wake** | No | Runs containerized MCP servers locally/remotely | Local-first | SSH / local worktrees | **Yes (`plane-worker` / `mcp-serve --harness` + SSH public-key auth)** |
| **Reversible Secret Redaction (`$MOLTEN_VAULT`)** | One-way masking / logging guardrails | Container secret injection | No | No | **Yes (restart-safe AEAD `$MOLTEN_VAULT_<16-hex>` + parent-child subagent sharing)** |
| **Runtime Footprint** | Python service + external DB (for spend/teams) | Docker Desktop / Engine | Single Go/Rust binary + UI | Electron Desktop App | **`< 15 MB` single static Rust binary, embedded SQLite WAL `state.db`** |

### Quick Decision Guide
- **Choose LiteLLM or OpenRouter** when you want one API key, centralized team billing, and spend analytics across 100+ stateless cloud LLM providers. *(You can also point a backend CLI or client through LiteLLM while using `molten` for session memory and remote plane execution.)*
- **Choose Docker MCP Toolkit** when you want one-click containerized third-party MCP servers (Postgres, GitHub, Brave Search, Playwright). *(You can bridge Docker MCP Gateway directly into `molten` via `molten plane-worker --hub http://127.0.0.1:8318 --plane gpu_box --mcp-stdio docker mcp gateway run` — `--hub` and `--plane` are required; non-local Hub URLs authenticate with SSH keys.)*
- **Choose Orca** when you want a visual desktop/mobile GUI managing dozens of parallel Git worktrees. *(Point Orca's agents at `molten` to eliminate `--yolo` risks and share `$MOLTEN_VAULT` protection across worktrees.)*
- **Choose a native CLI directly** when you work on one trusted machine with a single API key and don't need cross-client handoff, login-backed CLI bridging, remote zero-key execution, or secret vaulting.

---

## 4. Day-2 Cheat Sheet & Troubleshooting FAQ

### Everyday Inspection Commands

```sh
molten doctor                          # Check config permissions, SSH keys, and backend CLI binaries
molten status                          # Show gateway mode, live sessions, and branches (use --json for backends/cooling)
molten state                           # Unified snapshot of sessions, workspace bindings, planes, and models
molten session list                    # List active/persisted sessions and their IDs
molten session show latest             # Inspect a session's model, backend slot, plane, items, and latestSeq
molten plane list                      # Check registered execution planes (cached tool counts via --json: cachedToolCount)
molten workspace bind /repo gpu_box    # Automatically route requests from /repo to execution plane gpu_box
molten auth whoami --hub https://...   # Verify your SSH public-key identity against a remote Hub
```

### Frequently Asked Questions

**Q1: Why did I get `429 Too Many Requests` (`backend <id> cooling down (rate_limited)`) vs. `502 Bad Gateway`?**
- **`429 cooling down (rate_limited)`**: Your upstream model account genuinely hit a rate limit or subscription credit/usage limit. `molten` puts that specific slot into a cooldown (`60s` for rate limits or stateful no-backup `401`, `30s` on failover switch, `600s` for `403` or `gemini-api` `401`/`403` rejects) in `state.db` (`backend_cooldowns`) and automatically routes new turns to healthy `fallback_slots` (staying sticky on the backup slot while healthy). Switch models/slots or wait for quota reset.
- **`502 upstream harness failed`**: A single request failed on the upstream CLI even after `molten`'s automatic 1x same-slot session rebuild. Non-slot session-level faults do not count toward slot cooldown; Timeout or `is_slot_fault()` failures do accumulate via `record_failure` and still cool the slot for `60s` once consecutive failures reach the threshold (`>=3`).

**Q2: Why did I get `424 Failed Dependency`?**
- The backend CLI on your reasoning host is not logged in or is missing its upstream API key (for example `GEMINI_API_KEY` or `claude login`). Log in on the reasoning host and either wait for the slot cooldown in `state.db` (`backend_cooldowns`) to expire or clear that slot's cooldown entry after stopping the hub.

**Q3: How does SSH public-key authentication work without SSH tunnels?**
- Just like `gh` or Git over SSH keys: you register `.pub` keys on the server with `molten auth add-key ~/.ssh/id_ed25519.pub`. When `plane-worker`, `reasoning-worker`, `mcp` (connecting to a remote plane), or `auth login` connects to a non-local Hub URL, it signs a one-time challenge locally (in-process pure-Rust `ssh-key` SSHSIG for unencrypted keys, falling back to system `ssh-keygen -Y sign` only for `sk-*`/encrypted/agent keys) and exchanges it over standard HTTP/HTTPS for a Bearer token (`molten_ssh_<hex>`). By default (`token_ttl_secs = 0`) the token stays valid until the public key is revoked via `molten auth remove-key`. Static keys from `config.toml` are automatically rejected (`401`) on all non-local connections.

**Q4: Why does `molten plane-worker --harness` show 0 background harness processes when idle?**
- By design (`COLD_ZERO_PROC`). After the first wake, `molten` caches the harness's MCP tool schemas under `<state-dir>/harness-catalog/` so control clients see all tools immediately at startup without keeping a heavy Node/Electron CLI resident in RAM. When a tool call arrives, `molten` wakes the CLI, runs the tool, keeps it warm for `--idle-timeout-secs` (default `60s`), and then cleanly reaps the process group back to zero.

**Q5: Why did a large command output return a JSON preview referencing `spill-...txt`?**
- Dumping 200 KB of raw build logs directly into a model's context blows up token costs and evicts earlier reasoning. Outputs over `8 KiB` are atomically saved to `<state-dir>/spill/` (after `$MOLTEN_VAULT` secret scrubbing, with strict session-ownership enforcement on API reads) and returned with head/tail previews plus extracted compiler error lines so the model can read specific line ranges on demand.

---

## Further Reference

- **[docs/OPERATIONS.md](OPERATIONS.md)** — Full `config.toml` schema, environment variables, HTTP endpoints, and log dictionary.
- **[docs/DRIVERS.md](DRIVERS.md)** — Per-driver host-tool lockdown details (`acp`, `dsh`, `claude-code`, `gemini-api`, `codex`).
- **[docs/ARCHITECTURE.md](ARCHITECTURE.md)** — Internal 5-crate Rust architecture, `BranchBook` state machine, and design trade-offs.
- **[docs/BENCHMARK_OVERVIEW.md](BENCHMARK_OVERVIEW.md)** — 564-run SWE-bench Verified & multi-language ablation data.
