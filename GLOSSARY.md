# Molten

Molten is a stateful middleman that projects off-the-shelf agent Harnesses into decoupled control, reasoning, and execution roles: a user pays a one-time setup tax to connect a client, after which Molten remains invisible to the human by explaining topology, state, and deployment recipes directly to Agents over MCP.

## Core Model and Roles

**Harness**:
An off-the-shelf agent client or CLI bundling human interaction UI, stateful model reasoning, and workspace tool execution, which Molten specializes into one or more decoupled roles; pure-local operation is simply the case where Control Endpoint and Execution Plane share the same Harness host.
_Avoid_: Wrapper binary, custom agent framework

**Role Adapter**:
The per-Harness specification declaring which native capabilities to disable, which Molten bus to mount, and how tool namespaces map when a Harness acts as a Control Endpoint, a Reasoning Slot, or an Execution Plane.
_Avoid_: String-prefix heuristic, manual config tutorial

**Control Endpoint**:
An unmodified Harness where a user converses in their habitual workflow, governs actions under client-owned approval rules, expresses topology intent, and observes native tool cards and results.
_Avoid_: Custom frontend, downstream UI shell

**Active Control Endpoint**:
The single Control Endpoint currently holding exclusive live streaming synchronization, interactive approvals, and Observable Projections on a Session; claiming activation preempts any in-flight turn on the displaced endpoint.
_Avoid_: Master client, broadcast subscriber

**Session Hub**:
The stateful middleman holding authoritative truth for Sessions, ordered Session Events, Execution State, Context Blocks, registered Execution Planes, and Topology Bindings, dual-writing every execution step to the authoritative Session ledger and as an Observable Projection to the Active Control Endpoint.
_Avoid_: Stateless reverse proxy, pass-through API gateway

**Reasoning Slot**:
A Harness adapted into a pure stateful model runtime with its native local tools disabled, remaining oblivious to which Control Endpoint is active or which Execution Plane fulfills workspace actions.
_Avoid_: Upstream wrapper, inference proxy

**Execution Plane**:
A Harness or MCP host bound to the Session Hub to execute native workspace tools on demand (including zero-idle cold wake via a synthetic loopback model) and supply the authoritative workspace environment and project rules.
_Avoid_: Always-on worker daemon, bespoke wrapper toolset

## Session, State, and Synchronization

**Self-Describing Bus**:
The unified authenticated MCP surface (`POST /v1/mcp`, mounted via `molten mcp`, with authenticated compatibility routing for `POST /v1/planes/:plane_id/mcp`) through which the Session Hub explains live topology, Execution State, 1-round tail-window Session Sync, workspace Runtime Context, and Role Adapter deployment blueprints to connected Agents while exposing zero placeholder workspace tools in pure-local mode.
_Avoid_: Undocumented CLI flags, split control/plane MCP silos

**Session**:
A persistent, monotonically numbered timeline of conversation events, redacted context blocks, and workspace executions maintained inside the Session Hub's unified SQLite WAL kernel (`state.db`, with incremental per-session `session_branches` upserts) that outlives individual client connections, host restarts, and device switches.
_Avoid_: Chat connection, HTTP request thread, scattered JSON sidecar ledgers

**Session Sync**:
Pull-mode catch-up initiated by a Control Endpoint over the Self-Describing Bus (`molten_session_sync`) that defaults on first pull (omitted `since_seq`) to a 1-round tail window with cold/warm `openingSummary` and cursor bounds, and supports forward incremental cursors before optionally claiming Active Control Endpoint authority (including multi-turn `/activate` reclaim).
_Avoid_: Unsolicited multi-client push, private session-file forgery

**Session Transcript**:
The ordered, secret-redacted sequence of user turns, assistant responses, and routed Execution Plane tool calls and outcomes stored in `state.db` (`session_transcripts` and `session_events`), used for pull-mode Session Sync and redacted cold-reasoning / failover replay.
_Avoid_: Local log file, raw wire dump, plaintext JSON sidecar

**Reversible Secret Vault**:
The single-source `SessionVaultStore` (`ChaCha20-Poly1305` AEAD encrypted in `state.db` + `0600` `vault.key`) and `InterceptorChain` shared across engine, tool pool, and unified MCP bus that tokenizes secrets into `$MOLTEN_VAULT_<16-hex>` before `spill/`, externalized `>32 KiB` `cb-*.txt`, or failover replay writes, shares parent scope with child subagents, and restores real values in memory on authorized outbound calls.
_Avoid_: Destructive `<REDACTED>` filter, split per-router vault instances

**Observable Projection**:
The live view of workspace tool and subagent execution steps dual-written to the Active Control Endpoint alongside the authoritative Session ledger, letting the user observe real-time progress and outcomes on their client while all side effects run strictly on the bound Execution Plane.
_Avoid_: Silent hub-internal execution, client-local side effect

**Execution State**:
The live runtime status of a Session (idle, reasoning, awaiting client approval, or executing on a plane with active tool and elapsed time) and of an Execution Plane (cold zero-process, waking, warm idle, or busy).
_Avoid_: Static boolean online flag

**Topology Binding**:
The dynamic mapping driven by user intent (per-turn, per-session, per-workspace, or default) that steers workspace tool calls and workspace environment context to a target Execution Plane without reconfiguring or restarting any Control Endpoint.
_Avoid_: Hardcoded client `--plane` flag, static `.mcp.json` server list

## Tool Ownership

**Client-Owned Tool**:
An interactive tool requiring the human sitting at the Active Control Endpoint (such as asking a clarifying question or confirming a plan) that always routes back to the Active Control Endpoint rather than any Execution Plane.
_Avoid_: Fallback tool, local helper
