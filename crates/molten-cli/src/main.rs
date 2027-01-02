use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::env;
use std::fs;
use std::future::Future;
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::process::{ExitCode, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::{TimeZone, Utc};
use clap::{Args, Parser, Subcommand};
use molten_core::config::{FeaturesConfig, MoltenConfig, ReasoningSlotMode, UpstreamKind};
use molten_core::context_store::{ContextStore, context_dir_for, utf8_safe_end};
use molten_core::hook_gate::{codex_pre_tool_use_output, hook_decision};
use molten_core::planes::{
    ExecutionPlaneSpec, PlaneRouteSource, SessionPlaneBindings, endpoint_workspace_hint,
    is_valid_http_mcp_url, is_valid_plane_id, normalize_workspace_path, planes_fingerprint,
    resolve_target_plane,
};
use molten_core::session::{BranchBook, BranchRecord, SessionSelectorError, read_archive};
use molten_core::ssh_auth::{
    SSH_TOKEN_PREFIX, SSH_WHOAMI_PATH, SshAuthVerifier, SshTokenManager,
    add_authorized_key_to_file, load_authorized_keys, remove_authorized_key_from_file,
    resolve_authorized_keys_path, ssh_keygen_available, url_is_non_local,
};
use molten_core::store::{
    STATE_DB_FILENAME, StateDb, default_state_dir, ensure_dir_0700, home_dir, is_loopback_host,
    set_mode_0600, state_db_path, write_bytes_atomic_0600,
};
use molten_core::translate::ModelEntry;
use molten_drivers::peer::{
    ReasoningRpcRequest, ReasoningRpcResult, ReasoningWorkerTask, execute_local_driver_rpc,
};
use molten_mcp::fabric::FABRIC_TOOLS_LIST_METHOD;
use molten_mcp::stdio::run_mcp_stdio;
use molten_mcp::{ColdHarnessConfig, ColdHarnessKind, HarnessMcpExecutor};
use molten_server::router::instantiate_configured_local_driver;
use molten_server::{
    McpServeBackend, McpServeState, McpServeToolResult, run_mcp_serve, start_server,
};
use rand::RngCore;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use tokio::io::{
    AsyncBufRead, AsyncBufReadExt, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader, BufWriter,
};

#[derive(Debug, Parser)]
#[command(
    name = "molten",
    version,
    about = "Split-plane agent middleware projecting multi-protocol coding harnesses onto stateful reasoning runtimes"
)]
pub struct Cli {
    #[command(flatten)]
    serve_opts: ServeArgs,

    #[command(subcommand)]
    command: Option<Commands>,
}

#[derive(Debug, Clone, Args, Default)]
struct ServeArgs {
    #[arg(long, help = "Explicit config file path (.toml or .json)")]
    config: Option<PathBuf>,

    #[arg(long, help = "State directory (default: ~/.config/molten)")]
    dir: Option<PathBuf>,

    #[arg(long, help = "Override HTTP bind host")]
    host: Option<String>,

    #[arg(long, help = "Override HTTP bind port")]
    port: Option<u16>,
}

#[derive(Debug, Clone, Args)]
struct StatusArgs {
    #[arg(long, help = "Explicit config file path (.toml or .json)")]
    config: Option<PathBuf>,

    #[arg(long, help = "State directory (default: ~/.config/molten)")]
    dir: Option<PathBuf>,

    #[arg(long, help = "Emit machine-readable JSON output")]
    json: bool,
}

#[derive(Debug, Clone, Args)]
struct SetKeyArgs {
    #[arg(long, help = "Explicit config file path when updating gateway key")]
    config: Option<PathBuf>,

    #[arg(long, help = "State directory (default: ~/.config/molten)")]
    dir: Option<PathBuf>,

    #[arg(
        long,
        help = "Generate a high-entropy gateway key and store it in config"
    )]
    generate_gateway_key: bool,

    #[arg(long, help = "API key value (reads from stdin when omitted)")]
    key: Option<String>,
}

#[derive(Debug, Clone, Args)]
struct DoctorArgs {
    #[arg(long, help = "Explicit config file path (.toml or .json)")]
    config: Option<PathBuf>,

    #[arg(long, help = "State directory (default: ~/.config/molten)")]
    dir: Option<PathBuf>,

    #[arg(long, help = "Emit machine-readable JSON output")]
    json: bool,
}

#[derive(Debug, Clone, Args)]
struct McpStdioArgs {
    #[arg(help = "Loopback internal MCP endpoint URL")]
    bridge_url: String,

    #[arg(help = "Per-pool loopback authentication token")]
    token: String,

    #[arg(help = "Optional MCP audit log file path")]
    log_path: Option<PathBuf>,

    #[arg(long, help = "Bound upstream session identifier")]
    session_id: Option<String>,

    #[arg(long, default_value_t = 0, help = "Optional request timeout in ms")]
    timeout_ms: u64,
}

#[derive(Debug, Clone, Args)]
struct ControlMcpArgs {
    #[arg(long, help = "Explicit config file path (.toml or .json)")]
    config: Option<PathBuf>,

    #[arg(long, help = "State directory (default: ~/.config/molten)")]
    dir: Option<PathBuf>,

    #[arg(
        long,
        help = "Explicit hub base URL (defaults to local config host/port; non-local uses SSH auth)"
    )]
    hub: Option<String>,

    #[arg(
        long,
        help = "Optional bearer token / local gateway key (non-local defaults to SSH auth)"
    )]
    key: Option<String>,

    #[arg(
        long,
        help = "SSH private or .pub key path for non-local SSH authentication (defaults to ssh-agent / ~/.ssh/id_*)"
    )]
    ssh_key: Option<String>,

    #[arg(
        long,
        default_value_t = 30_000,
        help = "HTTP request timeout in milliseconds (0 disables the client timeout)"
    )]
    timeout_ms: u64,
}

#[derive(Debug, Clone, Args)]
struct McpBridgeArgs {
    #[arg(
        long,
        help = "Explicit hub base URL (defaults to local config host/port; non-local uses SSH auth)"
    )]
    hub: Option<String>,

    #[arg(long, help = "Optional execution plane ID to target /p/{plane}/v1/mcp")]
    plane: Option<String>,

    #[arg(
        long,
        help = "Optional session ID sent as x-molten-session-id / x-molten-session (defaults to MOLTEN_SESSION_ID)"
    )]
    session: Option<String>,

    #[arg(
        long,
        help = "Workspace directory sent as x-workspace-dir / x-molten-workspace (defaults to MOLTEN_WORKSPACE or cwd)"
    )]
    workspace: Option<PathBuf>,

    #[arg(
        long,
        help = "Stable client scope identifier sent as x-molten-client-scope (defaults to MOLTEN_CLIENT_SCOPE or process-scoped ID)"
    )]
    client_scope: Option<String>,

    #[arg(
        long,
        help = "Optional bearer token / local gateway key (non-local defaults to SSH auth)"
    )]
    key: Option<String>,

    #[arg(
        long,
        help = "SSH private or .pub key path for non-local SSH authentication (defaults to ssh-agent / ~/.ssh/id_*)"
    )]
    ssh_key: Option<String>,

    #[arg(
        long,
        default_value_t = 120_000,
        help = "HTTP request timeout in milliseconds (0 disables the client timeout)"
    )]
    timeout_ms: u64,

    #[arg(long, help = "Explicit config file path (.toml or .json)")]
    config: Option<PathBuf>,

    #[arg(long, help = "State directory (default: ~/.config/molten)")]
    dir: Option<PathBuf>,
}

#[derive(Debug, Clone, Args)]
struct PlaneMcpArgs {
    #[arg(
        long,
        help = "Optional target execution plane identifier (when omitted, falls back to the unified /v1/mcp bus)"
    )]
    plane: Option<String>,

    #[arg(
        long,
        help = "Explicit hub base URL (defaults to local config host/port; non-local uses SSH auth)"
    )]
    hub: Option<String>,

    #[arg(
        long,
        help = "Optional bearer token / local gateway key (non-local defaults to SSH auth)"
    )]
    key: Option<String>,

    #[arg(
        long,
        help = "SSH private or .pub key path for non-local SSH authentication (defaults to ssh-agent / ~/.ssh/id_*)"
    )]
    ssh_key: Option<String>,

    #[arg(
        long,
        help = "Optional session id sent as x-molten-session (defaults to MOLTEN_SESSION_ID)"
    )]
    session: Option<String>,

    #[arg(
        long,
        help = "Optional workspace directory sent when falling back to the unified /v1/mcp bus"
    )]
    workspace: Option<PathBuf>,

    #[arg(
        long,
        help = "Optional client scope sent when falling back to the unified /v1/mcp bus"
    )]
    client_scope: Option<String>,

    #[arg(
        long,
        default_value_t = 120_000,
        help = "HTTP request timeout in milliseconds (0 disables the client timeout)"
    )]
    timeout_ms: u64,

    #[arg(long, help = "Explicit config file path (.toml or .json)")]
    config: Option<PathBuf>,

    #[arg(long, help = "State directory (default: ~/.config/molten)")]
    dir: Option<PathBuf>,
}

#[derive(Debug, Clone, Args)]
struct HookGateArgs {
    #[arg(long, help = "Loopback /internal/hook endpoint URL")]
    url: Option<String>,
    #[arg(
        long,
        help = "Hook protocol dialect; 'codex' evaluates locally and emits Codex PreToolUse JSON"
    )]
    dialect: Option<String>,
    #[arg(
        long = "allow-mcp-server",
        value_name = "NAME",
        help = "MCP server name allowed by the Codex gate (repeatable)"
    )]
    allow_mcp_servers: Vec<String>,
    #[arg(
        long,
        help = "Allow any MCP server (mcp__*) in Codex dialect while still blocking native tools"
    )]
    allow_all_mcp: bool,
}

#[derive(Debug, Clone, Args)]
struct PlaneWorkerArgs {
    #[arg(
        long,
        help = "Tier-4 Molten hub base URL (e.g. http://127.0.0.1:8318 or https://hub.example.com)"
    )]
    hub: String,

    #[arg(
        long,
        help = "Optional bearer token / local gateway key (non-local hubs authenticate via SSH automatically)"
    )]
    key: Option<String>,

    #[arg(
        long,
        help = "SSH private or .pub key path for non-local SSH authentication (defaults to ssh-agent / ~/.ssh/id_*)"
    )]
    ssh_key: Option<String>,

    #[arg(long, help = "Target execution plane identifier to register and serve")]
    plane: String,

    #[arg(long, help = "Optional stable worker identifier")]
    worker_id: Option<String>,

    #[arg(
        long,
        conflicts_with = "mcp_stdio",
        help = "Local or LAN HTTP MCP JSON-RPC endpoint URL to bridge"
    )]
    mcp_url: Option<String>,

    #[arg(
        long,
        num_args = 1..,
        allow_hyphen_values = true,
        conflicts_with = "mcp_url",
        help = "Local stdio MCP server command and arguments to bridge"
    )]
    mcp_stdio: Vec<String>,

    #[arg(
        long,
        conflicts_with_all = ["mcp_url", "mcp_stdio"],
        help = "Cold-wake a local client harness CLI on demand (qoder, qodercli, claude, dsh, custom)"
    )]
    harness: Option<String>,

    #[arg(
        long,
        num_args = 1..,
        allow_hyphen_values = true,
        conflicts_with_all = ["mcp_url", "mcp_stdio"],
        help = "Custom cold harness command template (supports {base_url} / {v1_url} / {api_key} / {workspace})"
    )]
    harness_cmd: Vec<String>,

    #[arg(
        long,
        help = "Optional working directory for the cold-wake harness CLI"
    )]
    workspace: Option<PathBuf>,

    #[arg(
        long,
        default_value_t = 60,
        help = "Idle timeout in seconds before a warm harness CLI retires to cold"
    )]
    idle_timeout_secs: u64,

    #[arg(long, help = "Explicit config file path (.toml or .json)")]
    config: Option<PathBuf>,

    #[arg(long, help = "State directory (default: ~/.config/molten)")]
    dir: Option<PathBuf>,
}

#[derive(Debug, Clone, Args)]
struct McpHarnessArgs {
    #[arg(
        long,
        default_value = "qodercli",
        help = "Host client harness family (qoder, qodercli, claude, dsh, custom)"
    )]
    harness: String,

    #[arg(
        long,
        help = "Optional working directory for the cold-wake harness CLI"
    )]
    workspace: Option<PathBuf>,

    #[arg(
        long,
        default_value_t = 60,
        help = "Idle timeout in seconds before a warm harness CLI retires to cold"
    )]
    idle_timeout_secs: u64,

    #[arg(
        long,
        default_value_t = 15,
        help = "Boot timeout in seconds waiting for a cold harness first model request"
    )]
    boot_timeout_secs: u64,

    #[arg(
        long,
        default_value_t = 120,
        help = "Tool call timeout in seconds waiting for a synthetic tool result"
    )]
    call_timeout_secs: u64,

    #[arg(
        long,
        num_args = 1..,
        allow_hyphen_values = true,
        help = "Custom harness command template (supports {base_url} / {v1_url} / {api_key} / {workspace})"
    )]
    harness_cmd: Vec<String>,

    #[arg(
        long,
        help = "State directory for cached harness tool catalogs (default: ~/.config/molten)"
    )]
    dir: Option<PathBuf>,
}

#[derive(Debug, Clone, Args)]
struct ReasoningWorkerArgs {
    #[arg(
        long,
        help = "Tier-4 Molten hub base URL (e.g. http://127.0.0.1:8318 or https://hub.example.com)"
    )]
    hub: String,

    #[arg(
        long,
        help = "Optional bearer token / local gateway key (non-local hubs authenticate via SSH automatically)"
    )]
    key: Option<String>,

    #[arg(
        long,
        help = "SSH private or .pub key path for non-local SSH authentication (defaults to ssh-agent / ~/.ssh/id_*)"
    )]
    ssh_key: Option<String>,

    #[arg(long, help = "Target reasoning slot identifier to register on the hub")]
    slot: String,

    #[arg(
        long,
        help = "Optional upstream driver kind override (acp, dsh, claude-code, codex, qoder)"
    )]
    kind: Option<String>,

    #[arg(long, help = "Optional stable worker identifier")]
    worker_id: Option<String>,

    #[arg(long, help = "Explicit config file path (.toml or .json)")]
    config: Option<PathBuf>,

    #[arg(long, help = "State directory (default: ~/.config/molten)")]
    dir: Option<PathBuf>,
}

#[derive(Debug, Clone, Args)]
struct McpServeArgs {
    #[arg(
        long,
        help = "HTTP bind host (default: 127.0.0.1; non-loopback enforces SSH auth)"
    )]
    host: Option<String>,

    #[arg(long, help = "HTTP bind port (default: 8320)")]
    port: Option<u16>,

    #[arg(long, default_value = "/mcp", help = "Standard MCP HTTP JSON-RPC path")]
    path: String,

    #[arg(
        long,
        conflicts_with = "mcp_stdio",
        help = "Local HTTP MCP JSON-RPC endpoint URL to expose"
    )]
    mcp_url: Option<String>,

    #[arg(
        long,
        num_args = 1..,
        allow_hyphen_values = true,
        conflicts_with = "mcp_url",
        help = "Local stdio MCP server command and arguments to expose"
    )]
    mcp_stdio: Vec<String>,

    #[arg(
        long,
        conflicts_with_all = ["mcp_url", "mcp_stdio"],
        help = "Cold-wake a local client harness CLI on demand (qoder, qodercli, claude, dsh, custom)"
    )]
    harness: Option<String>,

    #[arg(
        long,
        num_args = 1..,
        allow_hyphen_values = true,
        conflicts_with_all = ["mcp_url", "mcp_stdio"],
        help = "Custom cold harness command template (supports {base_url} / {v1_url} / {api_key} / {workspace})"
    )]
    harness_cmd: Vec<String>,

    #[arg(
        long,
        help = "Optional working directory for the cold-wake harness CLI"
    )]
    workspace: Option<PathBuf>,

    #[arg(
        long,
        default_value_t = 60,
        help = "Idle timeout in seconds before a warm harness CLI retires to cold"
    )]
    idle_timeout_secs: u64,

    #[arg(long, help = "Optional static bearer key for loopback-only access")]
    key: Option<String>,

    #[arg(long, help = "Optional authorized_keys file path override")]
    authorized_keys: Option<String>,

    #[arg(
        long,
        help = "Require SSH public-key authentication even on loopback (e.g. behind HTTPS reverse proxy)"
    )]
    require_ssh_auth: bool,

    #[arg(long, help = "Explicit config file path (.toml or .json)")]
    config: Option<PathBuf>,

    #[arg(long, help = "State directory (default: ~/.config/molten)")]
    dir: Option<PathBuf>,
}

#[derive(Debug, Clone, Args)]
struct AuthArgs {
    #[command(subcommand)]
    command: AuthCommands,
}

#[derive(Debug, Clone, Subcommand)]
enum AuthCommands {
    #[command(about = "Register an SSH public key (file path or key line) into authorized_keys")]
    AddKey {
        #[arg(
            help = "Path to a .pub file or raw OpenSSH public key line (reads stdin if omitted)"
        )]
        key: Option<String>,

        #[arg(long, help = "Optional human-readable label for this SSH key")]
        label: Option<String>,

        #[arg(long, help = "Explicit config file path (.toml or .json)")]
        config: Option<PathBuf>,

        #[arg(long, help = "State directory (default: ~/.config/molten)")]
        dir: Option<PathBuf>,

        #[arg(long, help = "Emit machine-readable JSON output")]
        json: bool,
    },
    #[command(about = "List registered SSH public keys accepted for non-local authentication")]
    ListKeys {
        #[arg(long, help = "Explicit config file path (.toml or .json)")]
        config: Option<PathBuf>,

        #[arg(long, help = "State directory (default: ~/.config/molten)")]
        dir: Option<PathBuf>,

        #[arg(long, help = "Emit machine-readable JSON output")]
        json: bool,
    },
    #[command(about = "Remove a registered SSH public key by fingerprint prefix or label")]
    RemoveKey {
        #[arg(help = "SHA256 fingerprint (or prefix) or key label to remove")]
        selector: String,

        #[arg(long, help = "Explicit config file path (.toml or .json)")]
        config: Option<PathBuf>,

        #[arg(long, help = "State directory (default: ~/.config/molten)")]
        dir: Option<PathBuf>,

        #[arg(long, help = "Emit machine-readable JSON output")]
        json: bool,
    },
    #[command(
        about = "Authenticate against a Molten hub or MCP server over HTTP(S) using your SSH key"
    )]
    Login {
        #[arg(
            long,
            help = "Target hub or MCP server base URL (defaults to local config host/port)"
        )]
        hub: Option<String>,

        #[arg(
            long,
            help = "SSH private or .pub key path (defaults to ssh-agent / ~/.ssh/id_*)"
        )]
        ssh_key: Option<String>,

        #[arg(long, help = "Explicit config file path (.toml or .json)")]
        config: Option<PathBuf>,

        #[arg(long, help = "State directory (default: ~/.config/molten)")]
        dir: Option<PathBuf>,

        #[arg(long, help = "Emit machine-readable JSON output")]
        json: bool,
    },
    #[command(about = "Inspect the active authentication identity against a Molten server")]
    Whoami {
        #[arg(
            long,
            help = "Target hub or MCP server base URL (defaults to local config host/port)"
        )]
        hub: Option<String>,

        #[arg(
            long,
            help = "SSH private or .pub key path (defaults to ssh-agent / ~/.ssh/id_*)"
        )]
        ssh_key: Option<String>,

        #[arg(long, help = "Optional bearer token / local gateway key")]
        key: Option<String>,

        #[arg(long, help = "Explicit config file path (.toml or .json)")]
        config: Option<PathBuf>,

        #[arg(long, help = "State directory (default: ~/.config/molten)")]
        dir: Option<PathBuf>,

        #[arg(long, help = "Emit machine-readable JSON output")]
        json: bool,
    },
}

#[derive(Debug, Clone, Args, Default)]
struct ControlConnArgs {
    #[arg(
        long,
        global = true,
        help = "Explicit config file path (.toml or .json)"
    )]
    config: Option<PathBuf>,

    #[arg(
        long,
        global = true,
        help = "State directory (default: ~/.config/molten)"
    )]
    dir: Option<PathBuf>,

    #[arg(
        long,
        global = true,
        help = "Explicit hub base URL (defaults to local config host/port; non-local uses SSH auth)"
    )]
    hub: Option<String>,

    #[arg(
        long,
        global = true,
        help = "Explicit bearer token / local gateway key (non-local defaults to SSH auth)"
    )]
    key: Option<String>,

    #[arg(
        long,
        global = true,
        help = "SSH private or .pub key path for non-local SSH authentication (defaults to ssh-agent / ~/.ssh/id_*)"
    )]
    ssh_key: Option<String>,

    #[arg(long, global = true, help = "Emit machine-readable JSON output")]
    json: bool,
}

impl ControlConnArgs {
    fn with_root_fallback(mut self, root: &ServeArgs) -> Self {
        if self.config.is_none() {
            self.config.clone_from(&root.config);
        }
        if self.dir.is_none() {
            self.dir.clone_from(&root.dir);
        }
        self
    }
}

#[derive(Debug, Clone, Args)]
struct ConnectArgs {
    #[arg(help = "Target control client family to wire (qoder, dsh, claude)")]
    client: String,

    #[command(flatten)]
    conn: ControlConnArgs,

    #[arg(
        long,
        help = "Override target client configuration directory (defaults to ~/.qoder, ~/.dsh, or ~/.claude)"
    )]
    client_dir: Option<PathBuf>,

    #[arg(
        long,
        help = "Optional workspace directory where .mcp.json should also be merged for qoder"
    )]
    workspace: Option<PathBuf>,

    #[arg(
        long,
        help = "Optional separated execution plane ID forwarded via unified 'molten mcp --plane'"
    )]
    plane: Option<String>,

    #[arg(
        long,
        help = "Optional explicit session selector in provider URL and unified 'molten mcp --session'"
    )]
    session: Option<String>,

    #[arg(
        long,
        help = "Mount only the unified molten MCP bus without modifying client model provider or settings.json URL overrides"
    )]
    mcp_only: bool,
}

#[derive(Debug, Clone, Args)]
struct UpArgs {
    #[arg(
        long,
        default_value = "local",
        help = "Execution plane ID to register and wire (default: local)"
    )]
    plane: String,

    #[arg(
        long,
        default_value = ".",
        help = "Workspace directory to bind and expose (default: current directory)"
    )]
    workspace: PathBuf,

    #[arg(
        long,
        default_value = "qoder",
        help = "Control client to wire (qoder, dsh, claude)"
    )]
    client: String,

    #[arg(
        long,
        help = "Override target client configuration directory (defaults to ~/.qoder, $DSH_HOME or ~/.dsh, ~/.claude)"
    )]
    client_dir: Option<PathBuf>,

    #[arg(
        long,
        default_value = "dsh",
        help = "Cold-wake harness CLI family for plane-worker (qoder, qodercli, dsh, claude, custom)"
    )]
    harness: String,

    #[arg(
        long,
        num_args = 1..,
        allow_hyphen_values = true,
        help = "Custom cold harness command template"
    )]
    harness_cmd: Vec<String>,

    #[arg(
        long,
        default_value_t = 60,
        help = "Idle timeout in seconds before a warm harness CLI retires to cold"
    )]
    idle_timeout_secs: u64,

    #[arg(
        long,
        help = "Optional upstream driver override when initializing config (default: existing config or qoder)"
    )]
    upstream: Option<String>,

    #[arg(
        long,
        help = "Also launch qodercli remote-control for mobile access when available"
    )]
    mobile: bool,

    #[arg(
        long,
        help = "Bootstrap config and wire client, print readiness summary, and exit without starting daemons"
    )]
    dry_run: bool,

    #[arg(long, help = "Emit machine-readable JSON output")]
    json: bool,

    #[arg(long, help = "State directory (default: ~/.config/molten)")]
    dir: Option<PathBuf>,

    #[arg(long, help = "Explicit config file path (.toml or .json)")]
    config: Option<PathBuf>,

    #[arg(long, help = "Override HTTP bind host")]
    host: Option<String>,

    #[arg(long, help = "Override HTTP bind port")]
    port: Option<u16>,
}

#[derive(Debug, Clone, Args)]
struct StateArgs {
    #[command(flatten)]
    conn: ControlConnArgs,
}

#[derive(Debug, Clone, Args)]
struct SessionArgs {
    #[command(flatten)]
    conn: ControlConnArgs,

    #[command(subcommand)]
    command: SessionCommands,
}

#[derive(Debug, Clone, Args)]
struct SessionsArgs {
    #[command(flatten)]
    conn: ControlConnArgs,

    #[command(subcommand)]
    command: Option<SessionCommands>,
}

#[derive(Debug, Clone, Subcommand)]
enum SessionCommands {
    #[command(about = "List tracked sessions with workspace and execution-plane routing")]
    List,
    #[command(about = "Inspect a session by full ID, unique prefix, or 'latest'")]
    Show {
        #[arg(help = "Session ID, unique prefix, or 'latest'")]
        selector: String,

        #[arg(long, help = "Include persisted conversation transcript messages")]
        transcript: bool,
    },
    #[command(about = "List externalized context/spill blocks or read a block slice")]
    Context {
        #[arg(help = "Session ID, unique prefix, or 'latest'")]
        selector: String,

        #[arg(help = "Optional context or spill block identifier to read")]
        block_id: Option<String>,

        #[arg(long, help = "Byte offset into the context block")]
        offset: Option<usize>,

        #[arg(long, help = "Maximum byte length to return (32..=65536)")]
        limit: Option<usize>,
    },
    #[command(about = "Explicitly activate and take over a session on this control client")]
    Activate {
        #[arg(
            default_value = "latest",
            help = "Session ID, unique prefix, or 'latest'"
        )]
        selector: String,

        #[arg(
            long,
            conflicts_with = "clear_plane",
            help = "Optionally switch the session to a target execution plane ID"
        )]
        plane: Option<String>,

        #[arg(
            long,
            help = "Optionally clear the session's explicit execution plane binding"
        )]
        clear_plane: bool,
    },
    #[command(about = "Bind a session to a target execution plane or clear its binding")]
    Bind {
        #[arg(help = "Session ID, unique prefix, or 'latest'")]
        selector: String,

        #[arg(
            required_unless_present = "clear",
            conflicts_with = "clear",
            help = "Target execution plane ID (pass empty string or --clear to unbind)"
        )]
        plane: Option<String>,

        #[arg(long, help = "Clear the explicit session execution plane binding")]
        clear: bool,
    },
    #[command(about = "Clear the explicit execution plane binding of a session")]
    Unbind {
        #[arg(help = "Session ID, unique prefix, or 'latest'")]
        selector: String,
    },
    #[command(about = "Delete a session, its transcript, bindings, and externalized context")]
    Delete {
        #[arg(help = "Session ID, unique prefix, or 'latest'")]
        selector: String,
    },
}

#[derive(Debug, Clone, Args)]
struct WorkspaceArgs {
    #[command(flatten)]
    conn: ControlConnArgs,

    #[command(subcommand)]
    command: WorkspaceCommands,
}

#[derive(Debug, Clone, Subcommand)]
enum WorkspaceCommands {
    #[command(about = "List static and dynamic workspace-to-plane bindings")]
    List,
    #[command(about = "Bind a workspace path prefix to an execution plane")]
    Bind {
        #[arg(help = "Workspace directory path")]
        workspace: String,

        #[arg(help = "Target execution plane ID")]
        plane: String,
    },
    #[command(about = "Remove a dynamic workspace-to-plane binding")]
    Unbind {
        #[arg(help = "Workspace directory path")]
        workspace: String,
    },
}

#[derive(Debug, Clone, Args)]
struct PlaneArgs {
    #[command(flatten)]
    conn: ControlConnArgs,

    #[command(subcommand)]
    command: PlaneCommands,
}

#[derive(Debug, Clone, Subcommand)]
enum PlaneCommands {
    #[command(about = "List configured and active execution planes")]
    List,
}

#[derive(Debug, Subcommand)]
enum Commands {
    #[command(about = "Start the HTTP/SSE gateway server (default)")]
    Serve(ServeArgs),
    #[command(about = "Inspect unified sessions, workspaces, execution planes, and models")]
    State(StateArgs),
    #[command(
        about = "Bootstrap config, wire a control client, and launch hub + plane-worker in one command"
    )]
    Up(UpArgs),
    #[command(
        about = "Wire a control client (qoder, dsh, claude) to this Molten hub without manual config edits"
    )]
    Connect(ConnectArgs),
    #[command(about = "Inspect, rebind, or delete sessions and externalized context blocks")]
    Session(SessionArgs),
    #[command(about = "List or inspect tracked sessions with phase and seq summary")]
    Sessions(SessionsArgs),
    #[command(about = "Inspect or manage workspace-to-execution-plane bindings")]
    Workspace(WorkspaceArgs),
    #[command(about = "Inspect configured and connected execution planes")]
    Plane(PlaneArgs),
    #[command(about = "Inspect running server state and persisted session branches")]
    Status(StatusArgs),
    #[command(about = "Manage authorized SSH public keys and authenticate over HTTP(S) via SSH")]
    Auth(AuthArgs),
    #[command(
        about = "Expose a local stdio or HTTP MCP server as a standard HTTP(S) MCP endpoint with SSH auth"
    )]
    McpServe(McpServeArgs),
    #[command(about = "Store upstream Gemini API key or generate a gateway auth key")]
    SetKey(SetKeyArgs),
    #[command(about = "Validate configuration, permissions, and upstream driver readiness")]
    Doctor(DoctorArgs),
    #[command(
        about = "Bridge stdio JSON-RPC 2.0 to the unified Molten MCP bus (POST /v1/mcp) with silent local auto-wake"
    )]
    Mcp(McpBridgeArgs),
    #[command(
        about = "Bridge stdio JSON-RPC 2.0 to the gateway control-plane MCP endpoint (POST /v1/mcp/control)"
    )]
    ControlMcp(ControlMcpArgs),
    #[command(
        about = "Bridge stdio JSON-RPC 2.0 to one execution plane MCP endpoint or the unified /v1/mcp bus when --plane is omitted"
    )]
    PlaneMcp(PlaneMcpArgs),
    #[command(
        about = "Serve line-delimited stdio JSON-RPC 2.0 MCP backed by a cold-wake local harness CLI"
    )]
    McpHarness(McpHarnessArgs),
    #[command(
        about = "Register an execution plane and bridge local MCP JSON-RPC 2.0 tools to a tier-4 hub"
    )]
    PlaneWorker(PlaneWorkerArgs),
    #[command(about = "Register a stateful reasoning slot and serve hub-dispatched reasoning RPCs")]
    ReasoningWorker(ReasoningWorkerArgs),
    #[command(hide = true, about = "Internal stdio JSON-RPC 2.0 loopback MCP server")]
    McpStdio(McpStdioArgs),
    #[command(hide = true, about = "Internal PreToolUse native-tool lockdown gate")]
    HookGate(HookGateArgs),
}

fn resolve_dir(explicit: Option<&Path>) -> PathBuf {
    explicit
        .map(Path::to_path_buf)
        .unwrap_or_else(default_state_dir)
}

fn has_explicit_env_config() -> bool {
    ["MOLTEN_CONFIG", "BRIDGE_CONFIG"]
        .iter()
        .any(|k| env::var(k).is_ok_and(|v| !v.trim().is_empty()))
}

struct LoadedConfig {
    cfg: MoltenConfig,
    path: PathBuf,
    exists: bool,
}

fn load_or_default_config(
    state_dir: &Path,
    explicit: Option<&Path>,
) -> Result<LoadedConfig, String> {
    let path = MoltenConfig::resolve_config_path(state_dir, explicit);
    let must_exist = explicit.is_some() || has_explicit_env_config();
    if path.exists() {
        let cfg = MoltenConfig::load_from_path(&path)?;
        Ok(LoadedConfig {
            cfg,
            path,
            exists: true,
        })
    } else if must_exist {
        Err(format!("config file does not exist: {}", path.display()))
    } else {
        let mut cfg = MoltenConfig::default();
        cfg.apply_env_overrides();
        Ok(LoadedConfig {
            cfg,
            path,
            exists: false,
        })
    }
}

fn probe_connect_host(bind_host: &str) -> String {
    let trimmed = bind_host.trim();
    match trimmed {
        "" | "0.0.0.0" => "127.0.0.1".to_string(),
        "::" | "[::]" => "[::1]".to_string(),
        h if h.contains(':') && !h.starts_with('[') => format!("[{h}]"),
        h => h.to_string(),
    }
}

fn format_iso_ms(ms: i64) -> String {
    Utc.timestamp_millis_opt(ms)
        .single()
        .map(|dt| dt.to_rfc3339())
        .unwrap_or_else(|| ms.to_string())
}

fn file_size_kb(path: &Path) -> String {
    let bytes = fs::metadata(path).map(|m| m.len()).unwrap_or(0);
    format!("{:.1} KB", (bytes as f64) / 1024.0)
}

fn mask_secret(secret: &str) -> String {
    let chars: Vec<char> = secret.chars().collect();
    if chars.len() <= 8 {
        "****".to_string()
    } else {
        let head: String = chars[..4].iter().collect();
        let tail: String = chars[chars.len() - 4..].iter().collect();
        format!("{head}...{tail}")
    }
}

fn find_executable_in_path(bin: &str) -> Option<PathBuf> {
    let candidate = Path::new(bin);
    if candidate.components().count() > 1 {
        return is_executable_file(candidate).then(|| candidate.to_path_buf());
    }
    let path_os = env::var_os("PATH")?;
    for dir in env::split_paths(&path_os) {
        let full = dir.join(bin);
        if is_executable_file(&full) {
            return Some(full);
        }
        #[cfg(windows)]
        {
            for ext in ["exe", "cmd", "bat"] {
                let with_ext = dir.join(format!("{bin}.{ext}"));
                if is_executable_file(&with_ext) {
                    return Some(with_ext);
                }
            }
        }
    }
    None
}

fn is_executable_file(path: &Path) -> bool {
    let Ok(meta) = fs::metadata(path) else {
        return false;
    };
    if !meta.is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        meta.permissions().mode() & 0o111 != 0
    }
    #[cfg(not(unix))]
    {
        true
    }
}

async fn fetch_local_health(host: &str, port: u16) -> Option<Value> {
    let connect_host = probe_connect_host(host);
    let url = format!("http://{connect_host}:{port}/health");
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(3))
        .build()
        .ok()?;
    let resp = client.get(url).send().await.ok()?;
    if !resp.status().is_success() {
        return None;
    }
    resp.json::<Value>().await.ok()
}

async fn fetch_local_state(host: &str, port: u16, key: &str) -> Option<Value> {
    let connect_host = probe_connect_host(host);
    let url = format!("http://{connect_host}:{port}/v1/state");
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(3))
        .build()
        .ok()?;
    let mut req = client.get(url);
    let trimmed_key = key.trim();
    if !trimmed_key.is_empty() {
        req = req.header("authorization", format!("Bearer {trimmed_key}"));
    }
    let resp = req.send().await.ok()?;
    if !resp.status().is_success() {
        return None;
    }
    resp.json::<Value>().await.ok()
}

async fn cmd_serve(args: ServeArgs) -> Result<ExitCode, String> {
    let state_dir = resolve_dir(args.dir.as_deref());
    let mut loaded = load_or_default_config(&state_dir, args.config.as_deref())?;
    if let Some(host) = args.host {
        loaded.cfg.host = host;
    }
    if let Some(port) = args.port {
        loaded.cfg.port = port;
    }
    let exe_path = env::current_exe().map_err(|e| format!("cannot resolve current_exe: {e}"))?;
    let backends_label = if loaded.cfg.has_dsh_secondary() {
        format!("{}+dsh", loaded.cfg.upstream_kind().as_str())
    } else {
        loaded.cfg.upstream_kind().as_str().to_string()
    };
    let (mut running, warnings) =
        start_server(loaded.cfg, state_dir.clone(), exe_path, HashMap::new())
            .await
            .map_err(|e| e.to_string())?;

    for w in &warnings {
        eprintln!("warning: {w}");
    }
    eprintln!(
        "molten listening on http://{} (backends={}, state_dir={})",
        running.addr,
        backends_label,
        state_dir.display()
    );

    wait_for_shutdown_signal().await;
    eprintln!("molten shutting down...");
    running.stop().await;
    Ok(ExitCode::SUCCESS)
}

async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut sigterm = signal(SignalKind::terminate()).ok();
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = async {
                if let Some(s) = &mut sigterm {
                    s.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

fn plane_template_row(spec: &ExecutionPlaneSpec, source: &str) -> Value {
    let mut param_keys: Vec<&str> = spec.params.keys().map(String::as_str).collect();
    param_keys.sort_unstable();
    json!({
        "id": spec.id,
        "description": spec.description,
        "injectPlaneKey": spec.inject_plane_key,
        "paramKeys": param_keys,
        "source": source,
    })
}

fn execution_plane_templates(cfg: &MoltenConfig, state_dir: &Path) -> Vec<Value> {
    let ledger = SessionPlaneBindings::new(state_dir);
    let mut merged: BTreeMap<String, Value> = BTreeMap::new();
    for spec in &cfg.execution_planes {
        merged.insert(spec.id.clone(), plane_template_row(spec, "static"));
    }
    for spec in ledger.templates() {
        merged.insert(spec.id.clone(), plane_template_row(&spec, "dynamic"));
    }
    merged.into_values().collect()
}

fn execution_plane_session_bindings(state_dir: &Path) -> Vec<Value> {
    let book = BranchBook::new(state_dir);
    let ledger = SessionPlaneBindings::new(state_dir);
    let mut rows: BTreeMap<String, Value> = BTreeMap::new();
    for branch in book.all() {
        if let Some(record) = book.plane_binding(&branch.session_id) {
            let plane_ids: Vec<String> = record
                .execution_planes
                .iter()
                .map(|plane| plane.id.clone())
                .collect();
            rows.insert(
                record.session_id.clone(),
                json!({
                    "sessionId": record.session_id,
                    "clientSessionFp": record.client_session_fp,
                    "planes": plane_ids,
                    "planesFp": record.planes_fp,
                    "at": format_iso_ms(record.at),
                }),
            );
        }
    }
    for (session_id, planes) in ledger.session_bindings() {
        if rows.contains_key(&session_id) {
            continue;
        }
        let plane_ids: Vec<String> = planes.iter().map(|plane| plane.id.clone()).collect();
        rows.insert(
            session_id.clone(),
            json!({
                "sessionId": session_id,
                "planes": plane_ids,
                "planesFp": planes_fingerprint(&planes),
            }),
        );
    }
    rows.into_values().collect()
}

fn features_snapshot(cfg: &MoltenConfig) -> Value {
    serde_json::to_value(cfg.features).unwrap_or(Value::Null)
}

fn features_line(features: &Value) -> String {
    format!(
        "multi_plane={} syscall_interceptors={} vault_redaction={} distributed_fabric={}",
        features
            .get("multiPlane")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        features
            .get("syscallInterceptors")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        features
            .get("vaultRedaction")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        features
            .get("distributedFabric")
            .and_then(Value::as_bool)
            .unwrap_or(false),
    )
}

fn distributed_fabric_snapshot(cfg: &MoltenConfig) -> Value {
    let slots: Vec<Value> = cfg
        .reasoning_slots
        .iter()
        .map(|slot| {
            json!({
                "id": slot.id,
                "mode": slot.mode.as_str(),
                "kind": slot.kind,
                "fallbackSlots": slot.fallback_slots,
            })
        })
        .collect();
    json!({
        "enabled": cfg.features.distributed_fabric,
        "planeEndpointCount": cfg.plane_endpoints.len(),
        "reasoningSlotCount": cfg.reasoning_slots.len(),
        "reasoningSlots": slots,
    })
}

async fn collect_status_report(args: &StatusArgs) -> Result<Value, String> {
    let state_dir = resolve_dir(args.dir.as_deref());
    let loaded = load_or_default_config(&state_dir, args.config.as_deref())?;
    let health = fetch_local_health(&loaded.cfg.host, loaded.cfg.port).await;
    let live_state = if health.is_some() {
        fetch_local_state(&loaded.cfg.host, loaded.cfg.port, &loaded.cfg.key).await
    } else {
        None
    };
    let live_set: Option<HashSet<String>> = health
        .as_ref()
        .and_then(|h| h.get("live"))
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(ToOwned::to_owned)
                .collect()
        });
    let live_sessions_by_id: HashMap<String, &Value> = live_state
        .as_ref()
        .and_then(|st| st.get("sessions"))
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|item| {
                    item.get("sessionId")
                        .and_then(Value::as_str)
                        .map(|sid| (sid.to_string(), item))
                })
                .collect()
        })
        .unwrap_or_default();

    let book = BranchBook::new(&state_dir);
    let mut seen_sessions: HashSet<String> = HashSet::new();
    let mut branches: Vec<Value> = book
        .all()
        .into_iter()
        .map(|b| {
            seen_sessions.insert(b.session_id.clone());
            let live_state_label = match &live_set {
                None => "unknown",
                Some(set) if set.contains(&b.session_id) => "live",
                Some(_) => "not live in server",
            };
            let live_info = live_sessions_by_id.get(&b.session_id).copied();
            let phase = live_info
                .and_then(|s| s.get("phase"))
                .and_then(Value::as_str)
                .unwrap_or("idle");
            let latest_seq = live_info
                .and_then(|s| s.get("latestSeq"))
                .and_then(Value::as_u64)
                .unwrap_or_else(|| book.latest_session_seq(&b.session_id));
            let active_calls = live_info
                .and_then(|s| s.get("activeCalls"))
                .and_then(Value::as_array)
                .cloned()
                .map(Value::Array)
                .unwrap_or_else(|| json!([]));
            json!({
                "sessionId": b.session_id,
                "state": live_state_label,
                "items": b.items,
                "lastActivity": format_iso_ms(b.at),
                "model": b.model,
                "backend": b.backend,
                "phase": phase,
                "latestSeq": latest_seq,
                "activeCalls": active_calls,
            })
        })
        .collect();
    if let Some(live_sessions) = live_state
        .as_ref()
        .and_then(|st| st.get("sessions"))
        .and_then(Value::as_array)
    {
        for s in live_sessions {
            let Some(sid) = s
                .get("sessionId")
                .and_then(Value::as_str)
                .filter(|id| !id.trim().is_empty())
            else {
                continue;
            };
            if !seen_sessions.insert(sid.to_string()) {
                continue;
            }
            let last_activity = s
                .get("lastActiveAt")
                .and_then(Value::as_i64)
                .map(format_iso_ms)
                .unwrap_or_default();
            branches.push(json!({
                "sessionId": sid,
                "state": "live",
                "items": s.get("items").and_then(Value::as_u64).unwrap_or(0),
                "lastActivity": last_activity,
                "model": s.get("model").and_then(Value::as_str).unwrap_or(""),
                "backend": s.get("backend").cloned().unwrap_or(Value::Null),
                "phase": s.get("phase").and_then(Value::as_str).unwrap_or("idle"),
                "latestSeq": s.get("latestSeq").and_then(Value::as_u64).unwrap_or(0),
                "activeCalls": s
                    .get("activeCalls")
                    .and_then(Value::as_array)
                    .cloned()
                    .map(Value::Array)
                    .unwrap_or_else(|| json!([])),
            }));
        }
    }

    let archived: Vec<Value> = read_archive(&state_dir)
        .into_iter()
        .map(|e| {
            json!({
                "sessionId": e.session_id,
                "items": e.items,
                "archivedAt": format_iso_ms(e.archived_at.unwrap_or(e.at)),
                "model": e.model,
                "backend": e.backend,
            })
        })
        .collect();

    let mode = if loaded.cfg.has_dsh_secondary() {
        format!("{}+dsh", loaded.cfg.upstream_kind().as_str())
    } else {
        loaded.cfg.upstream_kind().as_str().to_string()
    };
    let server_state = if health.is_some() {
        "running"
    } else {
        "not reachable"
    };
    let live_count = live_set.as_ref().map(HashSet::len);
    let features = health
        .as_ref()
        .and_then(|h| h.get("features"))
        .cloned()
        .unwrap_or_else(|| features_snapshot(&loaded.cfg));
    let plane_templates = execution_plane_templates(&loaded.cfg, &state_dir);
    let plane_bindings = execution_plane_session_bindings(&state_dir);
    let plane_binding_count = plane_bindings.len();
    let execution_planes = live_state
        .as_ref()
        .and_then(|st| st.get("planes"))
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_else(|| {
            let bindings_store = SessionPlaneBindings::new(&state_dir);
            offline_build_planes_list(&loaded.cfg, &bindings_store, &state_dir)
        });
    let interceptors = health
        .as_ref()
        .and_then(|h| h.get("interceptors"))
        .cloned()
        .unwrap_or(Value::Null);
    let distributed_fabric = distributed_fabric_snapshot(&loaded.cfg);
    let state_db_bytes = [
        state_db_path(&state_dir),
        state_dir.join(format!("{STATE_DB_FILENAME}-wal")),
    ]
    .into_iter()
    .map(|p| fs::metadata(p).map(|m| m.len()).unwrap_or(0))
    .sum::<u64>();
    let state_db_kb = format!("{:.1} KB", (state_db_bytes as f64) / 1024.0);
    Ok(json!({
        "mode": mode,
        "server": server_state,
        "address": format!("{}:{}", loaded.cfg.host, loaded.cfg.port),
        "configPath": loaded.path.display().to_string(),
        "configExists": loaded.exists,
        "liveSessions": live_count,
        "features": features,
        "distributedFabric": distributed_fabric,
        "executionPlanes": {
            "templates": plane_templates,
            "planes": execution_planes,
            "sessionBindings": plane_bindings,
            "sessionBindingCount": plane_binding_count,
        },
        "interceptors": interceptors,
        "backends": health.as_ref().and_then(|h| h.get("backends")).cloned().unwrap_or(Value::Null),
        "branches": branches,
        "archived": archived,
        "sweep": health.as_ref().and_then(|h| h.get("sweep")).cloned().unwrap_or(Value::Null),
        "capabilities": health.as_ref().and_then(|h| h.get("capabilities")).cloned().unwrap_or(Value::Null),
        "files": {
            "sessions": state_db_kb.clone(),
            "stateDb": state_db_kb,
            "archive": file_size_kb(&state_dir.join("sessions.archive.gz")),
            "requests": file_size_kb(&state_dir.join("requests.jsonl")),
        }
    }))
}

fn format_status_human(report: &Value) -> String {
    let mut lines: Vec<String> = Vec::new();
    let mode = report.get("mode").and_then(Value::as_str).unwrap_or("");
    let server_state = report.get("server").and_then(Value::as_str).unwrap_or("");
    let address = report.get("address").and_then(Value::as_str).unwrap_or("");
    let live_count = report
        .get("liveSessions")
        .and_then(Value::as_u64)
        .map(|n| n.to_string())
        .unwrap_or_else(|| "?".to_string());
    lines.push(format!("mode: {mode} | server: {server_state} ({address})"));
    lines.push(format!("live sessions: {live_count}"));

    let branches = report
        .get("branches")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    lines.push(format!("\nbranches ({})", branches.len()));
    for b in branches {
        let sid = b.get("sessionId").and_then(Value::as_str).unwrap_or("");
        let short: String = sid.chars().take(8).collect();
        let phase = b.get("phase").and_then(Value::as_str).unwrap_or("idle");
        let latest_seq = b.get("latestSeq").and_then(Value::as_u64).unwrap_or(0);
        let active_calls: Vec<&str> = b
            .get("activeCalls")
            .and_then(Value::as_array)
            .map(|arr| arr.iter().filter_map(Value::as_str).collect())
            .unwrap_or_default();
        let active_suffix = if active_calls.is_empty() {
            String::new()
        } else {
            format!("  active=[{}]", active_calls.join(","))
        };
        lines.push(format!(
            "  session={} ({})  phase={}  seq={}{}  items={}  last={}  model={}",
            short,
            b.get("state").and_then(Value::as_str).unwrap_or("unknown"),
            phase,
            latest_seq,
            active_suffix,
            b.get("items").and_then(Value::as_u64).unwrap_or(0),
            b.get("lastActivity").and_then(Value::as_str).unwrap_or(""),
            b.get("model").and_then(Value::as_str).unwrap_or(""),
        ));
    }

    let archived = report
        .get("archived")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    lines.push(format!("\narchived ({})", archived.len()));
    let tail_start = archived.len().saturating_sub(10);
    for a in &archived[tail_start..] {
        let sid = a.get("sessionId").and_then(Value::as_str).unwrap_or("");
        let short: String = sid.chars().take(8).collect();
        lines.push(format!(
            "  session={}  items={}  archived={}",
            short,
            a.get("items").and_then(Value::as_u64).unwrap_or(0),
            a.get("archivedAt").and_then(Value::as_str).unwrap_or(""),
        ));
    }

    if let Some(files) = report.get("files") {
        lines.push(format!(
            "\nfiles: sessions {} | archive {} | requests {}",
            files
                .get("sessions")
                .and_then(Value::as_str)
                .unwrap_or("0.0 KB"),
            files
                .get("archive")
                .and_then(Value::as_str)
                .unwrap_or("0.0 KB"),
            files
                .get("requests")
                .and_then(Value::as_str)
                .unwrap_or("0.0 KB"),
        ));
    }

    if let Some(features) = report.get("features") {
        lines.push(format!("\nfeatures: {}", features_line(features)));
    }
    if let Some(distributed_fabric) = report.get("distributedFabric") {
        lines.push(format!(
            "distributed fabric: enabled={} plane_endpoints={} reasoning_slots={}",
            distributed_fabric
                .get("enabled")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            distributed_fabric
                .get("planeEndpointCount")
                .and_then(Value::as_u64)
                .unwrap_or(0),
            distributed_fabric
                .get("reasoningSlotCount")
                .and_then(Value::as_u64)
                .unwrap_or(0),
        ));
        if let Some(slots) = distributed_fabric
            .get("reasoningSlots")
            .and_then(Value::as_array)
        {
            for slot in slots {
                let fallbacks = slot
                    .get("fallbackSlots")
                    .and_then(Value::as_array)
                    .map(|arr| {
                        arr.iter()
                            .filter_map(Value::as_str)
                            .collect::<Vec<_>>()
                            .join(",")
                    })
                    .unwrap_or_default();
                lines.push(format!(
                    "  slot={}  mode={}  kind={}  fallbacks=[{}]",
                    slot.get("id").and_then(Value::as_str).unwrap_or(""),
                    slot.get("mode").and_then(Value::as_str).unwrap_or(""),
                    slot.get("kind").and_then(Value::as_str).unwrap_or(""),
                    fallbacks,
                ));
            }
        }
    }

    let exec_planes_obj = report.get("executionPlanes");
    let plane_templates = exec_planes_obj
        .and_then(|ep| ep.get("templates"))
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    lines.push(format!(
        "execution plane templates ({})",
        plane_templates.len()
    ));
    for template in plane_templates {
        let keys = template
            .get("paramKeys")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(Value::as_str)
                    .collect::<Vec<_>>()
                    .join(",")
            })
            .unwrap_or_default();
        lines.push(format!(
            "  {} ({})  inject_plane_key={}  params=[{}]  {}",
            template.get("id").and_then(Value::as_str).unwrap_or(""),
            template.get("source").and_then(Value::as_str).unwrap_or(""),
            template
                .get("injectPlaneKey")
                .and_then(Value::as_bool)
                .unwrap_or(true),
            keys,
            template
                .get("description")
                .and_then(Value::as_str)
                .unwrap_or(""),
        ));
    }

    let planes = exec_planes_obj
        .and_then(|ep| ep.get("planes"))
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    lines.push(format!("execution planes ({})", planes.len()));
    for plane in planes {
        let id = plane.get("id").and_then(Value::as_str).unwrap_or("");
        let source = plane
            .get("source")
            .and_then(Value::as_str)
            .unwrap_or("unknown");
        let connected = plane
            .get("connected")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let harness_state = plane
            .get("harnessState")
            .and_then(Value::as_str)
            .unwrap_or("cold");
        let inflight = plane
            .get("inflightCalls")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let workspace = plane
            .get("workspaceRoot")
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
            .unwrap_or("-");
        lines.push(format!(
            "  {id} ({source})  connected={connected}  harnessState={harness_state}  inflight={inflight}  workspace={workspace}"
        ));
    }

    let plane_bindings = exec_planes_obj
        .and_then(|ep| ep.get("sessionBindings"))
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    lines.push(format!("session plane bindings ({})", plane_bindings.len()));
    for binding in plane_bindings {
        let sid = binding
            .get("sessionId")
            .and_then(Value::as_str)
            .unwrap_or("");
        let short: String = sid.chars().take(8).collect();
        let bound_planes = binding
            .get("planes")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(Value::as_str)
                    .collect::<Vec<_>>()
                    .join(",")
            })
            .unwrap_or_default();
        let fp = binding
            .get("planesFp")
            .and_then(Value::as_str)
            .unwrap_or("");
        let fp_short: String = fp.chars().take(12).collect();
        lines.push(format!(
            "  session={}  planes=[{}]  fp={}",
            short, bound_planes, fp_short
        ));
    }
    if let Some(interceptors) = report.get("interceptors")
        && !interceptors.is_null()
    {
        lines.push(format!("interceptors: {}", interceptors));
    }
    lines.join("\n")
}

async fn cmd_status(args: StatusArgs) -> Result<ExitCode, String> {
    let report = collect_status_report(&args).await?;
    if args.json {
        println!(
            "{}",
            serde_json::to_string_pretty(&report).unwrap_or_else(|_| "{}".to_string())
        );
        return Ok(ExitCode::SUCCESS);
    }
    println!("{}", format_status_human(&report));
    Ok(ExitCode::SUCCESS)
}

fn upsert_gateway_key_in_config(config_path: &Path, new_key: &str) -> Result<(), String> {
    let is_json = config_path
        .extension()
        .and_then(|s| s.to_str())
        .is_some_and(|e| e.eq_ignore_ascii_case("json"));

    if is_json {
        let mut root: Value = if config_path.exists() {
            let raw = fs::read_to_string(config_path)
                .map_err(|e| format!("cannot read {}: {e}", config_path.display()))?;
            serde_json::from_str(&raw)
                .map_err(|e| format!("invalid JSON in {}: {e}", config_path.display()))?
        } else {
            serde_json::to_value(MoltenConfig::default())
                .map_err(|e| format!("serialize default config: {e}"))?
        };
        let Some(obj) = root.as_object_mut() else {
            return Err("JSON config root must be an object".to_string());
        };
        obj.insert("key".to_string(), Value::String(new_key.to_string()));
        let mut bytes =
            serde_json::to_vec_pretty(&root).map_err(|e| format!("encode JSON: {e}"))?;
        bytes.push(b'\n');
        write_bytes_atomic_0600(config_path, &bytes)
            .map_err(|e| format!("cannot write {}: {e}", config_path.display()))?;
        return Ok(());
    }

    if config_path.exists() {
        let raw = fs::read_to_string(config_path)
            .map_err(|e| format!("cannot read {}: {e}", config_path.display()))?;
        let mut replaced = false;
        let mut in_section = false;
        let mut lines_out = Vec::new();
        for line in raw.lines() {
            let trimmed = line.trim();
            if trimmed.starts_with('[') && trimmed.ends_with(']') {
                in_section = true;
            }
            if !in_section
                && !replaced
                && !trimmed.starts_with('#')
                && let Some((lhs, _)) = trimmed.split_once('=')
                && lhs.trim() == "key"
            {
                lines_out.push(format!("key = \"{new_key}\""));
                replaced = true;
                continue;
            }
            lines_out.push(line.to_string());
        }
        if !replaced {
            lines_out.insert(0, format!("key = \"{new_key}\""));
        }
        let mut updated = lines_out.join("\n");
        updated.push('\n');
        let _ = toml::from_str::<MoltenConfig>(&updated)
            .map_err(|e| format!("updated TOML validation failed: {e}"))?;
        write_bytes_atomic_0600(config_path, updated.as_bytes())
            .map_err(|e| format!("cannot write {}: {e}", config_path.display()))?;
    } else {
        let cfg = MoltenConfig {
            key: new_key.to_string(),
            ..Default::default()
        };
        let serialized = toml::to_string_pretty(&cfg).map_err(|e| format!("encode TOML: {e}"))?;
        write_bytes_atomic_0600(config_path, serialized.as_bytes())
            .map_err(|e| format!("cannot write {}: {e}", config_path.display()))?;
    }
    Ok(())
}

fn generate_gateway_key() -> String {
    let mut entropy = [0u8; 32];
    rand::thread_rng().fill_bytes(&mut entropy);
    format!("molten_{}", hex::encode(entropy))
}

fn cmd_set_key(args: SetKeyArgs) -> Result<ExitCode, String> {
    let state_dir = resolve_dir(args.dir.as_deref());
    ensure_dir_0700(&state_dir)
        .map_err(|e| format!("cannot initialize state_dir {}: {e}", state_dir.display()))?;

    if args.generate_gateway_key {
        let generated = generate_gateway_key();
        let cfg_path = MoltenConfig::resolve_config_path(&state_dir, args.config.as_deref());
        upsert_gateway_key_in_config(&cfg_path, &generated)?;
        println!(
            "Gateway key generated ({}) and written to {}",
            mask_secret(&generated),
            cfg_path.display()
        );
        println!("{generated}");
        return Ok(ExitCode::SUCCESS);
    }

    let raw_key = if let Some(k) = args.key {
        k
    } else {
        let mut buf = String::new();
        io::stdin()
            .read_to_string(&mut buf)
            .map_err(|e| format!("failed reading stdin: {e}"))?;
        buf
    };
    let key = raw_key
        .lines()
        .map(str::trim)
        .find(|l| !l.is_empty())
        .unwrap_or("");
    if key.len() < 10 {
        return Err("no usable key provided (expected at least 10 characters)".to_string());
    }

    let key_file = state_dir.join("api_key");
    write_bytes_atomic_0600(&key_file, key.as_bytes())
        .map_err(|e| format!("failed storing key at {}: {e}", key_file.display()))?;
    println!(
        "API key stored ({}) at {}",
        mask_secret(key),
        key_file.display()
    );
    Ok(ExitCode::SUCCESS)
}

#[derive(Debug, Serialize)]
struct DoctorCheck {
    name: &'static str,
    status: &'static str,
    detail: String,
}

async fn cmd_doctor(args: DoctorArgs) -> Result<ExitCode, String> {
    let state_dir = resolve_dir(args.dir.as_deref());
    let mut checks: Vec<DoctorCheck> = Vec::new();
    let mut features_report = Value::Null;
    let mut planes_report = Value::Null;
    let mut fabric_report = Value::Null;

    match ensure_dir_0700(&state_dir) {
        Ok(()) => checks.push(DoctorCheck {
            name: "state_dir",
            status: "ok",
            detail: format!("writable at {}", state_dir.display()),
        }),
        Err(e) => checks.push(DoctorCheck {
            name: "state_dir",
            status: "fail",
            detail: format!("cannot prepare {}: {e}", state_dir.display()),
        }),
    }

    let loaded = match load_or_default_config(&state_dir, args.config.as_deref()) {
        Ok(l) => {
            if l.exists {
                checks.push(DoctorCheck {
                    name: "config_file",
                    status: "ok",
                    detail: format!("loaded {}", l.path.display()),
                });
            } else {
                checks.push(DoctorCheck {
                    name: "config_file",
                    status: "warn",
                    detail: format!("no config file at {}; using defaults", l.path.display()),
                });
            }
            Some(l)
        }
        Err(err) => {
            checks.push(DoctorCheck {
                name: "config_file",
                status: "fail",
                detail: err,
            });
            None
        }
    };

    if let Some(loaded_cfg) = &loaded {
        let cfg = &loaded_cfg.cfg;
        match cfg.validate_with_state_dir(Some(&state_dir)) {
            Ok(warnings) => {
                if warnings.is_empty() {
                    checks.push(DoctorCheck {
                        name: "security_policy",
                        status: "ok",
                        detail: format!("bind {}:{} validated", cfg.host, cfg.port),
                    });
                } else {
                    for w in warnings {
                        checks.push(DoctorCheck {
                            name: "security_policy",
                            status: "warn",
                            detail: w,
                        });
                    }
                }
            }
            Err(err) => checks.push(DoctorCheck {
                name: "security_policy",
                status: "fail",
                detail: err,
            }),
        }

        match env::current_exe() {
            Ok(exe) if exe.exists() => checks.push(DoctorCheck {
                name: "self_binary",
                status: "ok",
                detail: format!(
                    "loopback mcp-stdio and hook-gate available via {}",
                    exe.display()
                ),
            }),
            Ok(exe) => checks.push(DoctorCheck {
                name: "self_binary",
                status: "fail",
                detail: format!("resolved executable missing: {}", exe.display()),
            }),
            Err(e) => checks.push(DoctorCheck {
                name: "self_binary",
                status: "fail",
                detail: format!("current_exe failed: {e}"),
            }),
        }

        let upstream_kind = cfg.upstream_kind();
        let local_slots_use_upstream = cfg.reasoning_slots.iter().any(|slot| {
            matches!(slot.mode, ReasoningSlotMode::Local) && slot.upstream_kind() == upstream_kind
        });
        let remote_only_slots = !cfg.reasoning_slots.is_empty() && !local_slots_use_upstream;
        let missing_upstream_status = if remote_only_slots { "warn" } else { "fail" };

        let check_dsh = |checks: &mut Vec<DoctorCheck>,
                         check_name: &'static str,
                         missing_status: &'static str| {
            if let Some(found) = find_executable_in_path(&cfg.dsh.bin) {
                if let Some(script) = cfg
                    .dsh
                    .entry_script
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    if Path::new(script).is_file() {
                        checks.push(DoctorCheck {
                            name: check_name,
                            status: "ok",
                            detail: format!("resolved {} -> {script}", found.display()),
                        });
                    } else {
                        checks.push(DoctorCheck {
                            name: check_name,
                            status: "fail",
                            detail: format!("dsh entry_script not found: {script}"),
                        });
                    }
                } else {
                    checks.push(DoctorCheck {
                        name: check_name,
                        status: "ok",
                        detail: format!("resolved '{}' -> {}", cfg.dsh.bin, found.display()),
                    });
                }
            } else {
                checks.push(DoctorCheck {
                    name: check_name,
                    status: missing_status,
                    detail: format!("executable '{}' not found in PATH", cfg.dsh.bin),
                });
            }
        };

        match upstream_kind {
            UpstreamKind::Acp => {
                if let Some(found) = find_executable_in_path(&cfg.acp.bin) {
                    checks.push(DoctorCheck {
                        name: "upstream_acp",
                        status: "ok",
                        detail: format!("resolved '{}' -> {}", cfg.acp.bin, found.display()),
                    });
                } else {
                    checks.push(DoctorCheck {
                        name: "upstream_acp",
                        status: missing_upstream_status,
                        detail: format!("executable '{}' not found in PATH", cfg.acp.bin),
                    });
                }
            }
            UpstreamKind::Dsh => {
                check_dsh(&mut checks, "upstream_dsh", missing_upstream_status);
            }
            UpstreamKind::ClaudeCode => {
                if cfg.is_qoder_upstream() {
                    let stream_cfg = cfg.effective_stream_cli_config(&cfg.upstream);
                    let (resolved_bin, extra_args, electron_mode) =
                        molten_drivers::claude_code::resolve_qoder_reasoning_binary(
                            &stream_cfg.bin,
                        );
                    let resolved_path = if electron_mode {
                        Path::new(&resolved_bin)
                            .is_file()
                            .then(|| PathBuf::from(&resolved_bin))
                    } else {
                        find_executable_in_path(&resolved_bin)
                    };
                    match resolved_path {
                        Some(found) => {
                            let launcher = if extra_args.is_empty() {
                                found.display().to_string()
                            } else {
                                format!("{} {}", found.display(), extra_args.join(" "))
                            };
                            checks.push(DoctorCheck {
                                name: "upstream_qoder",
                                status: "ok",
                                detail: format!("resolved '{}' -> {launcher}", stream_cfg.bin),
                            });
                        }
                        None => checks.push(DoctorCheck {
                            name: "upstream_qoder",
                            status: missing_upstream_status,
                            detail: format!("executable '{}' not found in PATH", stream_cfg.bin),
                        }),
                    }
                } else if let Some(found) = find_executable_in_path(&cfg.claude.bin) {
                    checks.push(DoctorCheck {
                        name: "upstream_claude",
                        status: "ok",
                        detail: format!("resolved '{}' -> {}", cfg.claude.bin, found.display()),
                    });
                } else {
                    checks.push(DoctorCheck {
                        name: "upstream_claude",
                        status: missing_upstream_status,
                        detail: format!("executable '{}' not found in PATH", cfg.claude.bin),
                    });
                }
            }
            UpstreamKind::Codex => {
                let bin_found = find_executable_in_path(&cfg.codex.bin);
                let codex_home = cfg
                    .codex
                    .codex_home
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(PathBuf::from)
                    .or_else(|| {
                        env::var("CODEX_HOME")
                            .ok()
                            .map(|s| s.trim().to_string())
                            .filter(|s| !s.is_empty())
                            .map(PathBuf::from)
                    })
                    .unwrap_or_else(|| home_dir().join(".codex"));
                let auth_path = codex_home.join("auth.json");
                match (bin_found, auth_path.is_file()) {
                    (Some(found), true) => checks.push(DoctorCheck {
                        name: "upstream_codex",
                        status: "ok",
                        detail: format!(
                            "resolved '{}' -> {}; auth.json present at {}",
                            cfg.codex.bin,
                            found.display(),
                            auth_path.display()
                        ),
                    }),
                    (Some(_), false) => checks.push(DoctorCheck {
                        name: "upstream_codex",
                        status: missing_upstream_status,
                        detail: format!(
                            "Codex auth.json not found at {} (run: codex login)",
                            auth_path.display()
                        ),
                    }),
                    (None, _) => checks.push(DoctorCheck {
                        name: "upstream_codex",
                        status: missing_upstream_status,
                        detail: format!("executable '{}' not found in PATH", cfg.codex.bin),
                    }),
                }
            }
            UpstreamKind::GeminiApi => {
                let env_key = env::var(&cfg.gemini_api.api_key_env)
                    .ok()
                    .map(|s| s.trim().to_string())
                    .filter(|s| s.len() >= 10);
                let file_key = fs::read_to_string(state_dir.join("api_key"))
                    .ok()
                    .map(|s| s.trim().to_string())
                    .filter(|s| s.len() >= 10);
                if let Some(k) = env_key {
                    checks.push(DoctorCheck {
                        name: "upstream_gemini_api",
                        status: "ok",
                        detail: format!(
                            "API key loaded from ${} ({})",
                            cfg.gemini_api.api_key_env,
                            mask_secret(&k)
                        ),
                    });
                } else if let Some(k) = file_key {
                    checks.push(DoctorCheck {
                        name: "upstream_gemini_api",
                        status: "ok",
                        detail: format!(
                            "API key loaded from {}/api_key ({})",
                            state_dir.display(),
                            mask_secret(&k)
                        ),
                    });
                } else {
                    checks.push(DoctorCheck {
                        name: "upstream_gemini_api",
                        status: missing_upstream_status,
                        detail: format!(
                            "missing API key in ${} or {}/api_key",
                            cfg.gemini_api.api_key_env,
                            state_dir.display()
                        ),
                    });
                }
            }
        }

        if cfg.has_dsh_secondary() {
            check_dsh(&mut checks, "secondary_dsh", "fail");
        }

        if let Some(health) = fetch_local_health(&cfg.host, cfg.port).await {
            let live_n = health
                .get("live")
                .and_then(Value::as_array)
                .map_or(0, Vec::len);
            checks.push(DoctorCheck {
                name: "running_server",
                status: "ok",
                detail: format!(
                    "reachable at {}:{} (live_sessions={live_n})",
                    cfg.host, cfg.port
                ),
            });
        } else {
            checks.push(DoctorCheck {
                name: "running_server",
                status: "warn",
                detail: format!(
                    "no running instance responding at {}:{}",
                    cfg.host, cfg.port
                ),
            });
        }

        let plane_templates = execution_plane_templates(cfg, &state_dir);
        let plane_bindings = execution_plane_session_bindings(&state_dir);
        let plane_binding_count = plane_bindings.len();
        features_report = features_snapshot(cfg);
        checks.push(DoctorCheck {
            name: "features",
            status: "ok",
            detail: features_line(&features_report),
        });
        let template_ids = plane_templates
            .iter()
            .filter_map(|row| row.get("id").and_then(Value::as_str))
            .collect::<Vec<_>>()
            .join(", ");
        checks.push(DoctorCheck {
            name: "execution_planes",
            status: "ok",
            detail: format!(
                "templates={} [{}] session_bindings={}",
                plane_templates.len(),
                template_ids,
                plane_binding_count
            ),
        });
        planes_report = json!({
            "templates": plane_templates,
            "sessionBindings": plane_bindings,
            "sessionBindingCount": plane_binding_count,
        });
        fabric_report = distributed_fabric_snapshot(cfg);
        checks.push(DoctorCheck {
            name: "distributed_fabric",
            status: "ok",
            detail: format!(
                "enabled={} plane_endpoints={} reasoning_slots={}",
                cfg.features.distributed_fabric,
                cfg.plane_endpoints.len(),
                cfg.reasoning_slots.len()
            ),
        });
        let enforce_ssh_always = !is_loopback_host(Some(&cfg.host)) || cfg.auth.require_ssh_auth;
        let auth_keys = load_authorized_keys(
            &state_dir,
            cfg.auth.authorized_keys_file.as_deref(),
            &cfg.auth.authorized_keys,
        );
        let auth_keys_path =
            resolve_authorized_keys_path(&state_dir, cfg.auth.authorized_keys_file.as_deref());
        match ssh_keygen_available() {
            Ok(ver) => {
                let status = if enforce_ssh_always && auth_keys.is_empty() {
                    "warn"
                } else {
                    "ok"
                };
                let mode = if enforce_ssh_always {
                    "ssh-required"
                } else {
                    "non-local-ssh"
                };
                checks.push(DoctorCheck {
                    name: "ssh_auth",
                    status,
                    detail: format!(
                        "{ver}; mode={mode} authorized_keys={} ({})",
                        auth_keys.len(),
                        auth_keys_path.display()
                    ),
                });
            }
            Err(err) => {
                checks.push(DoctorCheck {
                    name: "ssh_auth",
                    status: if enforce_ssh_always { "fail" } else { "warn" },
                    detail: err,
                });
            }
        }
    }

    let ok = checks.iter().all(|c| c.status != "fail");
    if args.json {
        let out = json!({
            "ok": ok,
            "stateDir": state_dir.display().to_string(),
            "features": features_report,
            "distributedFabric": fabric_report,
            "executionPlanes": planes_report,
            "checks": checks,
        });
        println!(
            "{}",
            serde_json::to_string_pretty(&out).unwrap_or_else(|_| "{}".to_string())
        );
    } else {
        for c in &checks {
            println!("[{:4}] {:20} {}", c.status.to_uppercase(), c.name, c.detail);
        }
        println!("\ndoctor result: {}", if ok { "PASS" } else { "FAIL" });
    }

    Ok(if ok {
        ExitCode::SUCCESS
    } else {
        ExitCode::from(1)
    })
}

async fn cmd_hook_gate(args: HookGateArgs) -> ExitCode {
    let codex_dialect = match args.dialect.as_deref() {
        None => false,
        Some("codex") => true,
        Some(other) => {
            eprintln!("unsupported hook-gate dialect: {other}");
            return ExitCode::from(2);
        }
    };

    const MAX_HOOK_STDIN_BYTES: usize = 4 * 1024 * 1024;
    let mut buf = Vec::new();
    let read_res = io::stdin()
        .take((MAX_HOOK_STDIN_BYTES + 1) as u64)
        .read_to_end(&mut buf);

    if codex_dialect {
        let parsed = if read_res.is_ok() && buf.len() <= MAX_HOOK_STDIN_BYTES {
            serde_json::from_slice::<Value>(&buf).ok()
        } else {
            None
        };
        let out = match parsed {
            Some(value) => {
                codex_pre_tool_use_output(&value, &args.allow_mcp_servers, args.allow_all_mcp)
            }
            None => codex_pre_tool_use_output(&Value::Null, &[], false),
        };
        println!("{out}");
        return ExitCode::SUCCESS;
    }

    if read_res.is_err() || buf.len() > MAX_HOOK_STDIN_BYTES {
        println!(
            "{}",
            json!({
                "decision": "deny",
                "reason": "hook could not read the tool call"
            })
        );
        return ExitCode::SUCCESS;
    }

    let Ok(parsed) = serde_json::from_slice::<Value>(&buf) else {
        println!(
            "{}",
            json!({
                "decision": "deny",
                "reason": "hook could not parse the tool call"
            })
        );
        return ExitCode::SUCCESS;
    };

    if let Some(url) = args.url.as_deref().filter(|u| !u.trim().is_empty())
        && let Ok(client) = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(5))
            .build()
        && let Ok(resp) = client.post(url).json(&parsed).send().await
        && resp.status().is_success()
        && let Ok(val) = resp.json::<Value>().await
        && val
            .get("decision")
            .and_then(Value::as_str)
            .is_some_and(|d| d == "allow" || d == "deny")
    {
        println!("{val}");
        return ExitCode::SUCCESS;
    }

    let decision = hook_decision(&parsed);
    println!(
        "{}",
        serde_json::to_string(&decision).unwrap_or_else(|_| {
            r#"{"decision":"deny","reason":"serialization failed"}"#.to_string()
        })
    );
    ExitCode::SUCCESS
}

const CONTROL_MCP_PATH: &str = "/v1/mcp/control";
const CONTROL_MCP_FALLBACK_PROTOCOL: &str = "2025-06-18";
const DEFAULT_MCP_BRIDGE_RETRY_MS: u64 = 3_000;
const MCP_BRIDGE_INITIAL_BACKOFF_MS: u64 = 50;
const MCP_BRIDGE_MAX_BACKOFF_MS: u64 = 400;

fn parse_mcp_bridge_retry_budget(raw: Option<&str>) -> Duration {
    let ms = raw
        .and_then(|value| value.trim().parse::<u64>().ok())
        .unwrap_or(DEFAULT_MCP_BRIDGE_RETRY_MS);
    Duration::from_millis(ms)
}

fn mcp_bridge_retry_budget() -> Duration {
    parse_mcp_bridge_retry_budget(env::var("MOLTEN_MCP_BRIDGE_RETRY_MS").ok().as_deref())
}

fn is_retryable_bridge_error(err: &reqwest::Error) -> bool {
    err.is_connect() || err.is_timeout() || err.is_request()
}

fn is_retryable_bridge_status(status: u16) -> bool {
    matches!(status, 502..=504)
}

fn next_bridge_backoff(
    started: Instant,
    budget: Duration,
    backoff: Duration,
) -> Option<(Duration, Duration)> {
    let elapsed = started.elapsed();
    if elapsed >= budget {
        return None;
    }
    let sleep_for = backoff.min(budget - elapsed);
    if sleep_for.is_zero() {
        return None;
    }
    let next = (backoff * 2).min(Duration::from_millis(MCP_BRIDGE_MAX_BACKOFF_MS));
    Some((sleep_for, next))
}

async fn send_bridge_post_with_retry(
    client: &reqwest::Client,
    url: &str,
    auth: &SshTokenManager,
    mut token: String,
    session: Option<&str>,
    plane: Option<&str>,
    payload: &Value,
    budget: Duration,
) -> Result<reqwest::Response, reqwest::Error> {
    let started = Instant::now();
    let mut backoff = Duration::from_millis(MCP_BRIDGE_INITIAL_BACKOFF_MS);
    let mut retried_ssh = false;
    loop {
        let mut request = client
            .post(url)
            .header("content-type", "application/json")
            .json(payload);
        if !token.is_empty() {
            request = request.header("authorization", format!("Bearer {token}"));
        }
        if let Some(session) = session {
            request = request.header("x-molten-session", session);
        }
        if let Some(plane_id) = plane.map(str::trim).filter(|s| !s.is_empty()) {
            request = request.header("x-molten-plane", plane_id);
        }
        match request.send().await {
            Err(err) => {
                if is_retryable_bridge_error(&err)
                    && let Some((sleep_for, next)) = next_bridge_backoff(started, budget, backoff)
                {
                    tokio::time::sleep(sleep_for).await;
                    backoff = next;
                    continue;
                }
                return Err(err);
            }
            Ok(resp) => {
                let status = resp.status().as_u16();
                if status == 401
                    && !retried_ssh
                    && let Ok(refreshed) = auth.refresh_via_ssh(client).await
                {
                    token = refreshed;
                    retried_ssh = true;
                    continue;
                }
                if is_retryable_bridge_status(status)
                    && let Some((sleep_for, next)) = next_bridge_backoff(started, budget, backoff)
                {
                    drop(resp);
                    tokio::time::sleep(sleep_for).await;
                    backoff = next;
                    continue;
                }
                return Ok(resp);
            }
        }
    }
}

enum ControlPostOutcome {
    Body(Value),
    Disabled,
    Unauthorized,
    HttpError(u16),
    Unreachable(String),
}

async fn post_control(
    client: &reqwest::Client,
    url: &str,
    auth: &SshTokenManager,
    payload: &Value,
) -> ControlPostOutcome {
    post_control_with_budget(client, url, auth, payload, mcp_bridge_retry_budget()).await
}

async fn post_control_with_budget(
    client: &reqwest::Client,
    url: &str,
    auth: &SshTokenManager,
    payload: &Value,
    budget: Duration,
) -> ControlPostOutcome {
    let token = match auth.get_token(client).await {
        Ok(tok) => tok,
        Err(_) => return ControlPostOutcome::Unauthorized,
    };
    let resp =
        match send_bridge_post_with_retry(client, url, auth, token, None, None, payload, budget)
            .await
        {
            Ok(resp) => resp,
            Err(err) => return ControlPostOutcome::Unreachable(err.to_string()),
        };
    let status = resp.status().as_u16();
    if status == 404 {
        return ControlPostOutcome::Disabled;
    }
    if status == 401 || status == 403 {
        return ControlPostOutcome::Unauthorized;
    }
    if !resp.status().is_success() {
        return ControlPostOutcome::HttpError(status);
    }
    match resp.json::<Value>().await {
        Ok(value) => ControlPostOutcome::Body(value),
        Err(err) => ControlPostOutcome::Unreachable(format!("invalid JSON response: {err}")),
    }
}

fn control_rpc_error(id: Value, code: i64, message: &str) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "error": { "code": code, "message": message } })
}

fn control_tool_error(id: Value, message: &str) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": {
            "content": [{ "type": "text", "text": message }],
            "isError": true,
        }
    })
}

fn control_reply_with_id(mut reply: Value, id: Value) -> Value {
    if let Some(obj) = reply.as_object_mut() {
        if obj.contains_key("result") || obj.contains_key("error") {
            obj.insert("id".to_string(), id);
            return reply;
        }
    }
    json!({ "jsonrpc": "2.0", "id": id, "result": reply })
}

async fn handle_control_message(
    client: &reqwest::Client,
    url: &str,
    auth: &SshTokenManager,
    msg: &Value,
) -> Option<Value> {
    let method = msg.get("method").and_then(Value::as_str).unwrap_or("");
    let id = msg.get("id").cloned()?;
    if method.starts_with("notifications/") {
        return None;
    }
    match method {
        "ping" => Some(json!({ "jsonrpc": "2.0", "id": id, "result": {} })),
        "initialize" => match post_control(client, url, auth, msg).await {
            ControlPostOutcome::Body(reply) => Some(control_reply_with_id(reply, id)),
            ControlPostOutcome::Disabled | ControlPostOutcome::Unreachable(_) => {
                let protocol = msg
                    .pointer("/params/protocolVersion")
                    .and_then(Value::as_str)
                    .filter(|value| !value.is_empty())
                    .unwrap_or(CONTROL_MCP_FALLBACK_PROTOCOL);
                Some(json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {
                        "protocolVersion": protocol,
                        "capabilities": { "tools": { "listChanged": false } },
                        "serverInfo": {
                            "name": "molten-control-mcp",
                            "version": env!("CARGO_PKG_VERSION")
                        }
                    }
                }))
            }
            ControlPostOutcome::Unauthorized => Some(control_rpc_error(
                id,
                -32001,
                "control MCP unauthorized: check SSH authorized_keys or local gateway key",
            )),
            ControlPostOutcome::HttpError(code) => Some(control_rpc_error(
                id,
                -32000,
                &format!("control MCP endpoint answered HTTP {code}"),
            )),
        },
        "tools/list" => match post_control(client, url, auth, msg).await {
            ControlPostOutcome::Body(reply) => Some(control_reply_with_id(reply, id)),
            ControlPostOutcome::Disabled | ControlPostOutcome::Unreachable(_) => {
                Some(json!({ "jsonrpc": "2.0", "id": id, "result": { "tools": [] } }))
            }
            ControlPostOutcome::Unauthorized => Some(control_rpc_error(
                id,
                -32001,
                "control MCP unauthorized: check SSH authorized_keys or local gateway key",
            )),
            ControlPostOutcome::HttpError(code) => Some(control_rpc_error(
                id,
                -32000,
                &format!("control MCP endpoint answered HTTP {code}"),
            )),
        },
        "tools/call" => match post_control(client, url, auth, msg).await {
            ControlPostOutcome::Body(reply) => Some(control_reply_with_id(reply, id)),
            ControlPostOutcome::Disabled => Some(control_tool_error(
                id,
                "control MCP is disabled on the server (HTTP 404); tools/list is empty",
            )),
            ControlPostOutcome::Unreachable(err) => Some(control_tool_error(
                id,
                &format!("control MCP gateway unreachable: {err}"),
            )),
            ControlPostOutcome::Unauthorized => Some(control_rpc_error(
                id,
                -32001,
                "control MCP unauthorized: check SSH authorized_keys or local gateway key",
            )),
            ControlPostOutcome::HttpError(code) => Some(control_rpc_error(
                id,
                -32000,
                &format!("control MCP endpoint answered HTTP {code}"),
            )),
        },
        _ => match post_control(client, url, auth, msg).await {
            ControlPostOutcome::Body(reply) => Some(control_reply_with_id(reply, id)),
            ControlPostOutcome::Disabled | ControlPostOutcome::Unreachable(_) => {
                Some(control_rpc_error(id, -32601, "method not found"))
            }
            ControlPostOutcome::Unauthorized => Some(control_rpc_error(
                id,
                -32001,
                "control MCP unauthorized: check SSH authorized_keys or local gateway key",
            )),
            ControlPostOutcome::HttpError(code) => Some(control_rpc_error(
                id,
                -32000,
                &format!("control MCP endpoint answered HTTP {code}"),
            )),
        },
    }
}

async fn run_control_mcp(args: ControlMcpArgs) -> Result<ExitCode, String> {
    let state_dir = resolve_dir(args.dir.as_deref());
    let loaded = load_or_default_config(&state_dir, args.config.as_deref())?;
    let hub_base = match args
        .hub
        .as_deref()
        .map(str::trim)
        .filter(|raw| !raw.is_empty())
    {
        Some(raw) => normalize_hub_url(raw)?,
        None => format!(
            "http://{}:{}",
            probe_connect_host(&loaded.cfg.host),
            loaded.cfg.port
        ),
    };
    let url = format!("{hub_base}{CONTROL_MCP_PATH}");
    let auth = build_hub_auth_manager(
        &hub_base,
        args.key.as_deref(),
        args.ssh_key.as_deref(),
        &loaded.cfg,
        &state_dir,
    )?;
    let mut builder = reqwest::Client::builder().connect_timeout(Duration::from_secs(5));
    if !url_is_non_local(&hub_base) {
        builder = builder.no_proxy();
    }
    if args.timeout_ms > 0 {
        builder = builder.timeout(Duration::from_millis(args.timeout_ms));
    }
    let client = builder
        .build()
        .map_err(|e| format!("cannot build control-mcp client: {e}"))?;

    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    let mut out = BufWriter::new(tokio::io::stdout());
    loop {
        let line = lines
            .next_line()
            .await
            .map_err(|e| format!("control-mcp stdin read failed: {e}"))?;
        let Some(line) = line else { break };
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let reply = match serde_json::from_str::<Value>(trimmed) {
            Ok(msg) => handle_control_message(&client, &url, &auth, &msg).await,
            Err(_) => Some(control_rpc_error(Value::Null, -32700, "parse error")),
        };
        let Some(reply) = reply else { continue };
        let mut encoded = serde_json::to_vec(&reply).map_err(|e| format!("encode reply: {e}"))?;
        encoded.push(b'\n');
        out.write_all(&encoded)
            .await
            .map_err(|e| format!("control-mcp stdout write failed: {e}"))?;
        out.flush()
            .await
            .map_err(|e| format!("control-mcp stdout flush failed: {e}"))?;
    }
    Ok(ExitCode::SUCCESS)
}

const PLANE_MCP_DISCOVER_TOOL: &str = "__molten_discover_tools";
const DEFAULT_COLD_HARNESS_KIND: &str = "qodercli";
const HARNESS_CATALOG_DIR: &str = "harness-catalog";
const HARNESS_BOOT_TIMEOUT_SECS: u64 = 15;
const HARNESS_CALL_TIMEOUT_SECS: u64 = 120;

fn resolve_plane_mcp_session(explicit: Option<&str>) -> Option<String> {
    explicit
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(ToOwned::to_owned)
        .or_else(|| {
            env::var("MOLTEN_SESSION_ID")
                .ok()
                .map(|value| value.trim().to_string())
                .filter(|value| !value.is_empty())
        })
}

async fn post_plane_mcp_json(
    client: &reqwest::Client,
    url: &str,
    auth: &SshTokenManager,
    session: Option<&str>,
    plane: Option<&str>,
    payload: &Value,
) -> Result<(u16, Value), String> {
    post_plane_mcp_json_with_budget(
        client,
        url,
        auth,
        session,
        plane,
        payload,
        mcp_bridge_retry_budget(),
    )
    .await
}

async fn post_plane_mcp_json_with_budget(
    client: &reqwest::Client,
    url: &str,
    auth: &SshTokenManager,
    session: Option<&str>,
    plane: Option<&str>,
    payload: &Value,
    budget: Duration,
) -> Result<(u16, Value), String> {
    let token = auth.get_token(client).await?;
    let response =
        send_bridge_post_with_retry(client, url, auth, token, session, plane, payload, budget)
            .await
            .map_err(|err| format!("request to {url} failed: {err}"))?;
    let status = response.status().as_u16();
    let text = response.text().await.unwrap_or_default();
    let body = serde_json::from_str::<Value>(&text).unwrap_or_else(|_| {
        if text.trim().is_empty() {
            Value::Null
        } else {
            json!({ "raw": text })
        }
    });
    Ok((status, body))
}

fn plane_tool_list_is_empty(reply: &Value) -> bool {
    reply
        .get("result")
        .and_then(|result| result.get("tools"))
        .and_then(Value::as_array)
        .is_some_and(Vec::is_empty)
}

fn parse_discovered_plane_tools(reply: &Value) -> Option<Vec<Value>> {
    let result = reply.get("result")?;
    if result
        .get("isError")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        return None;
    }
    let content = result.get("content")?.as_array()?;
    let text = content
        .iter()
        .find(|block| block.get("type").and_then(Value::as_str) == Some("text"))
        .and_then(|block| block.get("text"))
        .and_then(Value::as_str)?;
    let parsed: Value = serde_json::from_str(text).ok()?;
    let tools = parsed.as_array()?.clone();
    if tools.is_empty() { None } else { Some(tools) }
}

async fn maybe_discover_plane_tools(
    client: &reqwest::Client,
    url: &str,
    auth: &SshTokenManager,
    session: Option<&str>,
    plane: Option<&str>,
    reply: &mut Value,
    id: &Value,
) {
    if !plane_tool_list_is_empty(reply) {
        return;
    }
    let payload = json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": "tools/call",
        "params": { "name": PLANE_MCP_DISCOVER_TOOL, "arguments": {} },
    });
    let Ok((status, discover)) =
        post_plane_mcp_json(client, url, auth, session, plane, &payload).await
    else {
        return;
    };
    if !(200..300).contains(&status) || discover.get("error").is_some_and(|error| !error.is_null())
    {
        return;
    }
    let Some(tools) = parse_discovered_plane_tools(&discover) else {
        return;
    };
    if let Some(result) = reply.get_mut("result").and_then(Value::as_object_mut) {
        result.insert("tools".to_string(), Value::Array(tools));
    }
}

async fn handle_plane_mcp_message(
    client: &reqwest::Client,
    url: &str,
    auth: &SshTokenManager,
    session: Option<&str>,
    plane: Option<&str>,
    msg: &Value,
) -> Option<Value> {
    let method = msg.get("method").and_then(Value::as_str).unwrap_or("");
    let id = msg.get("id").cloned()?;
    if method.starts_with("notifications/") {
        return None;
    }
    if method == "ping" {
        return Some(json!({ "jsonrpc": "2.0", "id": id, "result": {} }));
    }
    match post_plane_mcp_json(client, url, auth, session, plane, msg).await {
        Ok((status, body)) if (200..300).contains(&status) => {
            let mut reply = control_reply_with_id(body, id.clone());
            if method == "tools/list" {
                maybe_discover_plane_tools(client, url, auth, session, plane, &mut reply, &id)
                    .await;
            }
            Some(reply)
        }
        Ok((status, body)) if status == 401 || status == 403 => Some(control_rpc_error(
            id,
            -32001,
            &format!(
                "plane MCP unauthorized: {}",
                fabric_http_error(status, &body)
            ),
        )),
        Ok((status, body)) => {
            let detail = fabric_http_error(status, &body);
            if method == "tools/call" {
                Some(control_tool_error(
                    id,
                    &format!("plane MCP endpoint failed: {detail}"),
                ))
            } else {
                Some(control_rpc_error(
                    id,
                    -32000,
                    &format!("plane MCP endpoint answered {detail}"),
                ))
            }
        }
        Err(err) => {
            if method == "tools/call" {
                Some(control_tool_error(
                    id,
                    &format!("plane MCP gateway unreachable: {err}"),
                ))
            } else {
                Some(control_rpc_error(
                    id,
                    -32000,
                    &format!("plane MCP gateway unreachable: {err}"),
                ))
            }
        }
    }
}

async fn serve_plane_mcp<R, W>(
    client: &reqwest::Client,
    url: &str,
    auth: &SshTokenManager,
    session: Option<&str>,
    plane: Option<&str>,
    mut reader: R,
    mut out: W,
) -> Result<(), String>
where
    R: AsyncBufRead + Unpin,
    W: AsyncWrite + Unpin,
{
    loop {
        let mut line = String::new();
        let read = reader
            .read_line(&mut line)
            .await
            .map_err(|err| format!("plane-mcp stdin read failed: {err}"))?;
        if read == 0 {
            break;
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let reply = match serde_json::from_str::<Value>(trimmed) {
            Ok(msg) => handle_plane_mcp_message(client, url, auth, session, plane, &msg).await,
            Err(_) => Some(control_rpc_error(Value::Null, -32700, "parse error")),
        };
        let Some(reply) = reply else { continue };
        write_rpc_line(&mut out, &reply, "plane-mcp").await?;
    }
    Ok(())
}

async fn write_rpc_line<W: AsyncWrite + Unpin>(
    out: &mut W,
    reply: &Value,
    label: &str,
) -> Result<(), String> {
    let mut encoded =
        serde_json::to_vec(reply).map_err(|err| format!("{label} encode reply: {err}"))?;
    encoded.push(b'\n');
    out.write_all(&encoded)
        .await
        .map_err(|err| format!("{label} stdout write failed: {err}"))?;
    out.flush()
        .await
        .map_err(|err| format!("{label} stdout flush failed: {err}"))?;
    Ok(())
}

const AUTOWAKE_LOCK_FILE: &str = "autowake.flock";
const AUTOWAKE_PID_FILE: &str = "autowake-serve.pid";
const AUTOWAKE_LOG_FILE: &str = "autowake-serve.log";
const AUTOWAKE_POLL_INTERVAL: Duration = Duration::from_millis(50);
const AUTOWAKE_HEALTH_TIMEOUT: Duration = Duration::from_secs(8);

#[derive(Debug, Clone, Default)]
struct UnifiedMcpHeaders {
    session: Option<String>,
    plane: Option<String>,
    workspace: Option<String>,
    client_scope: Option<String>,
}

impl UnifiedMcpHeaders {
    fn resolve(
        session: Option<&str>,
        plane: Option<&str>,
        workspace: Option<&Path>,
        client_scope: Option<&str>,
    ) -> Self {
        let session = resolve_plane_mcp_session(session);
        let plane = plane
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned);
        let workspace = resolve_unified_mcp_workspace(workspace);
        let client_scope = resolve_unified_mcp_client_scope(client_scope);
        Self {
            session,
            plane,
            workspace,
            client_scope,
        }
    }

    fn apply(&self, mut req: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        if let Some(session) = self
            .session
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            req = req
                .header("x-molten-session-id", session)
                .header("x-molten-session", session);
        }
        if let Some(plane) = self
            .plane
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            req = req.header("x-molten-plane", plane);
        }
        if let Some(workspace) = self
            .workspace
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            req = req
                .header("x-workspace-dir", workspace)
                .header("x-molten-workspace", workspace);
        }
        if let Some(scope) = self
            .client_scope
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            req = req.header("x-molten-client-scope", scope);
        }
        req
    }
}

fn resolve_unified_mcp_workspace(explicit: Option<&Path>) -> Option<String> {
    if let Some(raw) = explicit
        .map(|p| p.to_string_lossy().trim().to_string())
        .filter(|s| !s.is_empty())
    {
        return Some(raw);
    }
    if let Ok(env_ws) = env::var("MOLTEN_WORKSPACE") {
        let trimmed = env_ws.trim();
        if !trimmed.is_empty() {
            return Some(trimmed.to_string());
        }
    }
    env::current_dir()
        .ok()
        .map(|p| p.to_string_lossy().trim().to_string())
        .filter(|s| !s.is_empty())
}

fn resolve_unified_mcp_client_scope(explicit: Option<&str>) -> Option<String> {
    if let Some(raw) = explicit.map(str::trim).filter(|s| !s.is_empty()) {
        return Some(raw.to_string());
    }
    if let Ok(env_scope) = env::var("MOLTEN_CLIENT_SCOPE") {
        let trimmed = env_scope.trim();
        if !trimmed.is_empty() {
            return Some(trimmed.to_string());
        }
    }
    Some(format!("mcp-stdio-{}", std::process::id()))
}

#[derive(Debug, Clone)]
struct LocalAutoWakeConfig {
    hub_base: String,
    state_dir: PathBuf,
    config_path: Option<PathBuf>,
    explicit_key: Option<String>,
    default_host: String,
    default_port: u16,
    exe_path: PathBuf,
}

struct AutoWakeLockGuard(fs::File);

impl Drop for AutoWakeLockGuard {
    fn drop(&mut self) {
        // flock binds to the inode; unlocking without removing keeps waiters on one inode.
        let _ = fs4::fs_std::FileExt::unlock(&self.0);
    }
}

fn parse_local_hub_host_port(
    hub_base: &str,
    default_host: &str,
    default_port: u16,
) -> (String, u16) {
    if let Ok(parsed) = reqwest::Url::parse(hub_base) {
        let host = match parsed.host_str() {
            Some(h) if h.eq_ignore_ascii_case("localhost") => "127.0.0.1".to_string(),
            Some(h) if !h.trim().is_empty() => h.to_string(),
            _ => default_host.to_string(),
        };
        let port = parsed.port_or_known_default().unwrap_or(default_port);
        return (host, port);
    }
    (default_host.to_string(), default_port)
}

fn ensure_autowake_config(
    state_dir: &Path,
    explicit_config: Option<&Path>,
    explicit_key: Option<&str>,
    bind_host: &str,
    bind_port: u16,
) -> Result<(PathBuf, MoltenConfig), String> {
    ensure_dir_0700(state_dir)
        .map_err(|err| format!("cannot initialize state dir {}: {err}", state_dir.display()))?;
    let cfg_path = MoltenConfig::resolve_config_path(state_dir, explicit_config);
    let preferred_key = explicit_key
        .map(str::trim)
        .filter(|k| !k.is_empty() && *k != "CHANGE_ME")
        .map(ToOwned::to_owned);

    if cfg_path.exists() {
        let mut cfg = MoltenConfig::load_from_path(&cfg_path)
            .map_err(|err| format!("failed loading {}: {err}", cfg_path.display()))?;
        let key_missing = cfg.key.trim().is_empty() || cfg.key.trim() == "CHANGE_ME";
        if key_missing {
            let new_key = preferred_key.unwrap_or_else(generate_gateway_key);
            upsert_gateway_key_in_config(&cfg_path, &new_key)?;
            cfg.key = new_key;
        }
        return Ok((cfg_path, cfg));
    }

    let cfg = MoltenConfig {
        host: bind_host.to_string(),
        port: bind_port,
        key: preferred_key.unwrap_or_else(generate_gateway_key),
        features: FeaturesConfig {
            multi_plane: true,
            syscall_interceptors: true,
            vault_redaction: true,
            distributed_fabric: true,
        },
        ..MoltenConfig::default()
    };
    write_molten_config_0600(&cfg_path, &cfg)?;
    Ok((cfg_path, cfg))
}

async fn probe_health_ok(client: &reqwest::Client, health_url: &str) -> bool {
    match client.get(health_url).send().await {
        Ok(resp) => resp.status().is_success(),
        Err(_) => false,
    }
}

fn read_effective_local_key(state_dir: &Path, explicit_config: Option<&Path>) -> Option<String> {
    let cfg_path = MoltenConfig::resolve_config_path(state_dir, explicit_config);
    let cfg = MoltenConfig::load_from_path(&cfg_path).ok()?;
    let trimmed = cfg.key.trim();
    if trimmed.is_empty() || trimmed == "CHANGE_ME" {
        None
    } else {
        Some(trimmed.to_string())
    }
}

fn try_acquire_autowake_lock(lock_path: &Path) -> Result<Option<AutoWakeLockGuard>, String> {
    use std::io::Write;

    let mut file = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(lock_path)
        .map_err(|err| {
            format!(
                "cannot acquire autowake lock {}: {err}",
                lock_path.display()
            )
        })?;
    set_mode_0600(lock_path);

    match fs4::fs_std::FileExt::try_lock_exclusive(&file) {
        Ok(()) => {
            let _ = file.set_len(0);
            let _ = writeln!(file, "{}", std::process::id());
            Ok(Some(AutoWakeLockGuard(file)))
        }
        Err(err)
            if err.kind() == io::ErrorKind::WouldBlock
                || err.raw_os_error() == fs4::lock_contended_error().raw_os_error() =>
        {
            Ok(None)
        }
        Err(err) => Err(format!(
            "cannot acquire autowake lock {}: {err}",
            lock_path.display()
        )),
    }
}

fn read_pid_file(pid_path: &Path) -> Option<u32> {
    if !pid_path.is_file() {
        return None;
    }
    fs::read_to_string(pid_path)
        .ok()
        .and_then(|raw| raw.trim().parse::<u32>().ok())
        .filter(|&pid| pid > 0)
}

fn is_pid_alive(pid: u32) -> bool {
    if pid == 0 {
        return false;
    }
    #[cfg(unix)]
    {
        let output = std::process::Command::new("kill")
            .args(["-0", &pid.to_string()])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .output();
        match output {
            Ok(out) if out.status.success() => true,
            Ok(out) => {
                let stderr = String::from_utf8_lossy(&out.stderr).to_ascii_lowercase();
                stderr.contains("not permitted") || stderr.contains("permission denied")
            }
            Err(_) => false,
        }
    }
    #[cfg(not(unix))]
    {
        let _ = pid;
        true
    }
}

fn remove_pid_file_if_matches(pid_path: &Path, expected_pid: u32) {
    if read_pid_file(pid_path) == Some(expected_pid) {
        let _ = fs::remove_file(pid_path);
    }
}

fn check_and_prune_stale_autowake_pid(pid_path: &Path) -> Option<u32> {
    let existing_pid = read_pid_file(pid_path)?;
    if is_pid_alive(existing_pid) {
        Some(existing_pid)
    } else {
        remove_pid_file_if_matches(pid_path, existing_pid);
        None
    }
}

fn append_autowake_log_line(log_path: &Path, line: &str) {
    use std::io::Write;
    if let Ok(mut file) = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(log_path)
    {
        let _ = writeln!(file, "{line}");
    }
}

async fn stop_std_child_gracefully(child: &mut std::process::Child) {
    if !matches!(child.try_wait(), Ok(None)) {
        return;
    }
    #[cfg(unix)]
    {
        let pgid = format!("-{}", child.id());
        let _ = tokio::process::Command::new("kill")
            .args(["-TERM", &pgid])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .await;
        let deadline = Instant::now() + Duration::from_secs(2);
        while Instant::now() < deadline {
            if !matches!(child.try_wait(), Ok(None)) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        if matches!(child.try_wait(), Ok(None)) {
            let _ = tokio::process::Command::new("kill")
                .args(["-KILL", &pgid])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .await;
        }
    }
    if matches!(child.try_wait(), Ok(None)) {
        let _ = child.kill();
    }
    let _ = child.wait();
}

fn is_ssh_auth_connect_failure(err: &str) -> bool {
    (err.starts_with("SSH auth challenge request to ")
        || err.starts_with("SSH auth verify request to "))
        && err.contains(" failed: ")
}

fn is_retryable_ssh_auth_error(err: &str) -> bool {
    if is_ssh_auth_connect_failure(err)
        || err.starts_with("SSH auth challenge read failed: ")
        || err.starts_with("SSH auth verify read failed: ")
    {
        return true;
    }
    for prefix in [
        "SSH auth challenge returned HTTP ",
        "SSH auth verify returned HTTP ",
    ] {
        if let Some(rest) = err.strip_prefix(prefix)
            && let Some(status_str) = rest.split(':').next()
            && let Ok(status) = status_str.trim().parse::<u16>()
        {
            return is_retryable_bridge_status(status);
        }
    }
    false
}

async fn ensure_local_hub_autowake(cfg: &LocalAutoWakeConfig) -> Result<Option<String>, String> {
    ensure_local_hub_autowake_with_timeout(cfg, AUTOWAKE_HEALTH_TIMEOUT).await
}

async fn ensure_local_hub_autowake_with_timeout(
    cfg: &LocalAutoWakeConfig,
    health_timeout: Duration,
) -> Result<Option<String>, String> {
    if url_is_non_local(&cfg.hub_base) {
        return Err(format!(
            "refusing local auto-wake for non-local hub URL: {}",
            cfg.hub_base
        ));
    }
    ensure_dir_0700(&cfg.state_dir).map_err(|err| {
        format!(
            "cannot initialize state dir {}: {err}",
            cfg.state_dir.display()
        )
    })?;

    let health_url = format!("{}/health", cfg.hub_base);
    let health_client = reqwest::Client::builder()
        .no_proxy()
        .connect_timeout(Duration::from_millis(500))
        .timeout(Duration::from_secs(2))
        .build()
        .map_err(|err| format!("cannot build autowake health client: {err}"))?;

    let lock_path = cfg.state_dir.join(AUTOWAKE_LOCK_FILE);
    let wait_started = Instant::now();
    let _lock_guard = loop {
        if probe_health_ok(&health_client, &health_url).await {
            return Ok(read_effective_local_key(
                &cfg.state_dir,
                cfg.config_path.as_deref(),
            ));
        }
        if let Some(guard) = try_acquire_autowake_lock(&lock_path)? {
            break guard;
        }
        if wait_started.elapsed() >= health_timeout {
            return Err(format!(
                "timed out waiting for peer autowake lock {}",
                lock_path.display()
            ));
        }
        tokio::time::sleep(AUTOWAKE_POLL_INTERVAL).await;
    };

    if probe_health_ok(&health_client, &health_url).await {
        return Ok(read_effective_local_key(
            &cfg.state_dir,
            cfg.config_path.as_deref(),
        ));
    }

    let (bind_host, bind_port) =
        parse_local_hub_host_port(&cfg.hub_base, &cfg.default_host, cfg.default_port);
    let (cfg_path, effective_cfg) = ensure_autowake_config(
        &cfg.state_dir,
        cfg.config_path.as_deref(),
        cfg.explicit_key.as_deref(),
        &bind_host,
        bind_port,
    )?;

    let log_path = cfg.state_dir.join(AUTOWAKE_LOG_FILE);
    let stderr_stdio = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&log_path)
        .map(Stdio::from)
        .unwrap_or_else(|_| Stdio::null());

    let mut cmd = std::process::Command::new(&cfg.exe_path);
    cmd.arg("serve")
        .arg("--dir")
        .arg(&cfg.state_dir)
        .arg("--config")
        .arg(&cfg_path)
        .args(["--host", &bind_host, "--port", &bind_port.to_string()])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(stderr_stdio);
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        cmd.process_group(0);
    }

    let pid_path = cfg.state_dir.join(AUTOWAKE_PID_FILE);
    if let Some(existing_pid) = check_and_prune_stale_autowake_pid(&pid_path) {
        append_autowake_log_line(
            &log_path,
            &format!(
                "autowake: existing pid {existing_pid} in {} is alive while /health is unreachable",
                pid_path.display()
            ),
        );
    }

    let mut child = cmd.spawn().map_err(|err| {
        format!(
            "failed spawning background molten serve ({}): {err}",
            cfg.exe_path.display()
        )
    })?;
    let pid = child.id();
    if let Err(err) = write_bytes_atomic_0600(&pid_path, format!("{pid}\n").as_bytes()) {
        stop_std_child_gracefully(&mut child).await;
        remove_pid_file_if_matches(&pid_path, pid);
        return Err(format!("failed writing {}: {err}", pid_path.display()));
    }
    if let Some(recorded_pid) = read_pid_file(&pid_path)
        && recorded_pid != pid
    {
        append_autowake_log_line(
            &log_path,
            &format!(
                "autowake: pid file {} changed from spawned pid {pid} to {recorded_pid} (alive={})",
                pid_path.display(),
                is_pid_alive(recorded_pid)
            ),
        );
    }

    let poll_started = Instant::now();
    loop {
        if probe_health_ok(&health_client, &health_url).await {
            // Reap the detached child if it later exits while this process is still alive
            // without terminating it on drop.
            let _ = std::thread::Builder::new()
                .name("molten-autowake-reaper".to_string())
                .spawn(move || {
                    let _ = child.wait();
                });
            let key = effective_cfg.key.trim().to_string();
            return Ok((!key.is_empty() && key != "CHANGE_ME").then_some(key));
        }
        match child.try_wait() {
            Ok(Some(status)) => {
                remove_pid_file_if_matches(&pid_path, pid);
                return Err(format!(
                    "background molten serve exited early with status {status}"
                ));
            }
            Ok(None) => {}
            Err(err) => {
                stop_std_child_gracefully(&mut child).await;
                remove_pid_file_if_matches(&pid_path, pid);
                return Err(format!(
                    "failed checking background molten serve status: {err}"
                ));
            }
        }
        if poll_started.elapsed() >= health_timeout {
            stop_std_child_gracefully(&mut child).await;
            remove_pid_file_if_matches(&pid_path, pid);
            return Err(format!(
                "timed out waiting for local molten serve at {health_url}"
            ));
        }
        tokio::time::sleep(AUTOWAKE_POLL_INTERVAL).await;
    }
}

struct UnifiedMcpBridgeContext {
    client: reqwest::Client,
    url: String,
    auth: Arc<SshTokenManager>,
    headers: UnifiedMcpHeaders,
    autowake: Option<LocalAutoWakeConfig>,
    retry_budget: Duration,
    woken_token: tokio::sync::Mutex<Option<String>>,
}

impl UnifiedMcpBridgeContext {
    async fn resolve_token(&self) -> Result<String, String> {
        if let Some(tok) = self.woken_token.lock().await.clone() {
            return Ok(tok);
        }
        self.auth.get_token(&self.client).await
    }

    async fn post_json(&self, payload: &Value) -> Result<(u16, Value), String> {
        let mut token: Option<String> = None;
        let mut started = Instant::now();
        let mut backoff = Duration::from_millis(MCP_BRIDGE_INITIAL_BACKOFF_MS);
        let mut retried_ssh = false;
        let mut attempted_autowake = false;

        loop {
            let active_token = match token.as_deref() {
                Some(tok) => tok,
                None => match self.resolve_token().await {
                    Ok(tok) => {
                        token = Some(tok);
                        token.as_deref().unwrap_or("")
                    }
                    Err(err) => {
                        if !attempted_autowake
                            && is_ssh_auth_connect_failure(&err)
                            && let Some(wake_cfg) = &self.autowake
                            && !url_is_non_local(&wake_cfg.hub_base)
                        {
                            attempted_autowake = true;
                            match ensure_local_hub_autowake(wake_cfg).await {
                                Ok(_) => {
                                    started = Instant::now();
                                    backoff = Duration::from_millis(MCP_BRIDGE_INITIAL_BACKOFF_MS);
                                    continue;
                                }
                                Err(wake_err) => {
                                    return Err(format!(
                                        "SSH auth for {} failed ({err}); local auto-wake failed: {wake_err}",
                                        self.url
                                    ));
                                }
                            }
                        }
                        if is_retryable_ssh_auth_error(&err)
                            && let Some((sleep_for, next)) =
                                next_bridge_backoff(started, self.retry_budget, backoff)
                        {
                            tokio::time::sleep(sleep_for).await;
                            backoff = next;
                            continue;
                        }
                        return Err(err);
                    }
                },
            };

            let mut request = self
                .client
                .post(&self.url)
                .header("content-type", "application/json")
                .json(payload);
            if !active_token.is_empty() {
                request = request.header("authorization", format!("Bearer {active_token}"));
            }
            request = self.headers.apply(request);

            match request.send().await {
                Err(err) => {
                    if !attempted_autowake
                        && err.is_connect()
                        && let Some(wake_cfg) = &self.autowake
                        && !url_is_non_local(&wake_cfg.hub_base)
                    {
                        attempted_autowake = true;
                        match ensure_local_hub_autowake(wake_cfg).await {
                            Ok(maybe_key) => {
                                if let Some(new_key) = maybe_key
                                    && (active_token.is_empty() || active_token == "CHANGE_ME")
                                {
                                    token = Some(new_key.clone());
                                    *self.woken_token.lock().await = Some(new_key);
                                }
                                started = Instant::now();
                                backoff = Duration::from_millis(MCP_BRIDGE_INITIAL_BACKOFF_MS);
                                continue;
                            }
                            Err(wake_err) => {
                                return Err(format!(
                                    "request to {} failed ({err}); local auto-wake failed: {wake_err}",
                                    self.url
                                ));
                            }
                        }
                    }
                    if is_retryable_bridge_error(&err)
                        && let Some((sleep_for, next)) =
                            next_bridge_backoff(started, self.retry_budget, backoff)
                    {
                        tokio::time::sleep(sleep_for).await;
                        backoff = next;
                        continue;
                    }
                    return Err(format!("request to {} failed: {err}", self.url));
                }
                Ok(resp) => {
                    let status = resp.status().as_u16();
                    if status == 401
                        && !retried_ssh
                        && let Ok(refreshed) = self.auth.refresh_via_ssh(&self.client).await
                    {
                        token = Some(refreshed);
                        *self.woken_token.lock().await = None;
                        retried_ssh = true;
                        continue;
                    }
                    if is_retryable_bridge_status(status)
                        && let Some((sleep_for, next)) =
                            next_bridge_backoff(started, self.retry_budget, backoff)
                    {
                        drop(resp);
                        tokio::time::sleep(sleep_for).await;
                        backoff = next;
                        continue;
                    }
                    let text = resp.text().await.unwrap_or_default();
                    if status == 202 || status == 204 || text.trim().is_empty() {
                        return Ok((status, Value::Null));
                    }
                    let body = serde_json::from_str::<Value>(&text)
                        .unwrap_or_else(|_| json!({ "raw": text }));
                    return Ok((status, body));
                }
            }
        }
    }
}

async fn handle_unified_mcp_message(ctx: &UnifiedMcpBridgeContext, msg: &Value) -> Option<Value> {
    let method = msg.get("method").and_then(Value::as_str).unwrap_or("");
    let id = msg.get("id").cloned();
    if id.is_none() || method.starts_with("notifications/") {
        let _ = ctx.post_json(msg).await;
        return None;
    }
    let id = id?;
    if method == "ping" {
        return Some(json!({ "jsonrpc": "2.0", "id": id, "result": {} }));
    }
    match ctx.post_json(msg).await {
        Ok((status, body)) if (200..300).contains(&status) => {
            if status == 202 || status == 204 || body.is_null() {
                None
            } else {
                Some(control_reply_with_id(body, id))
            }
        }
        Ok((status, body)) if status == 401 || status == 403 => Some(control_rpc_error(
            id,
            -32001,
            &format!(
                "unified MCP unauthorized: {}",
                fabric_http_error(status, &body)
            ),
        )),
        Ok((status, body)) => {
            let detail = fabric_http_error(status, &body);
            if method == "tools/call" {
                Some(control_tool_error(
                    id,
                    &format!("unified MCP endpoint failed: {detail}"),
                ))
            } else {
                Some(control_rpc_error(
                    id,
                    -32000,
                    &format!("unified MCP endpoint answered {detail}"),
                ))
            }
        }
        Err(err) => {
            if method == "tools/call" {
                Some(control_tool_error(
                    id,
                    &format!("unified MCP gateway unreachable: {err}"),
                ))
            } else {
                Some(control_rpc_error(
                    id,
                    -32000,
                    &format!("unified MCP gateway unreachable: {err}"),
                ))
            }
        }
    }
}

async fn serve_unified_mcp<R, W>(
    ctx: &UnifiedMcpBridgeContext,
    mut reader: R,
    mut out: W,
) -> Result<(), String>
where
    R: AsyncBufRead + Unpin,
    W: AsyncWrite + Unpin,
{
    loop {
        let mut line = String::new();
        let read = reader
            .read_line(&mut line)
            .await
            .map_err(|err| format!("mcp stdin read failed: {err}"))?;
        if read == 0 {
            break;
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let reply = match serde_json::from_str::<Value>(trimmed) {
            Ok(msg) => handle_unified_mcp_message(ctx, &msg).await,
            Err(_) => Some(control_rpc_error(Value::Null, -32700, "parse error")),
        };
        let Some(reply) = reply else { continue };
        write_rpc_line(&mut out, &reply, "mcp").await?;
    }
    Ok(())
}

fn build_unified_mcp_bridge_context(
    args: &McpBridgeArgs,
    exe_path: PathBuf,
) -> Result<UnifiedMcpBridgeContext, String> {
    let plane = args
        .plane
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned);
    if let Some(plane_id) = plane.as_deref()
        && !is_valid_plane_id(plane_id)
    {
        return Err(format!("invalid execution plane id: {plane_id}"));
    }

    let state_dir = resolve_dir(args.dir.as_deref());
    let loaded = load_or_default_config(&state_dir, args.config.as_deref())?;
    let hub_base = match args
        .hub
        .as_deref()
        .map(str::trim)
        .filter(|raw| !raw.is_empty())
    {
        Some(raw) => normalize_hub_url(raw)?,
        None => format!(
            "http://{}:{}",
            probe_connect_host(&loaded.cfg.host),
            loaded.cfg.port
        ),
    };
    let url = match plane.as_deref() {
        Some(plane_id) => format!("{hub_base}/p/{plane_id}/v1/mcp"),
        None => format!("{hub_base}/v1/mcp"),
    };
    let auth = build_hub_auth_manager(
        &hub_base,
        args.key.as_deref(),
        args.ssh_key.as_deref(),
        &loaded.cfg,
        &state_dir,
    )?;
    let mut builder = reqwest::Client::builder().connect_timeout(Duration::from_secs(5));
    let is_local = !url_is_non_local(&hub_base);
    if is_local {
        builder = builder.no_proxy();
    }
    if args.timeout_ms > 0 {
        builder = builder.timeout(Duration::from_millis(args.timeout_ms));
    }
    let client = builder
        .build()
        .map_err(|err| format!("cannot build mcp client: {err}"))?;
    let headers = UnifiedMcpHeaders::resolve(
        args.session.as_deref(),
        plane.as_deref(),
        args.workspace.as_deref(),
        args.client_scope.as_deref(),
    );
    let autowake = is_local.then(|| LocalAutoWakeConfig {
        hub_base,
        state_dir,
        config_path: args.config.clone(),
        explicit_key: args
            .key
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned),
        default_host: loaded.cfg.host.clone(),
        default_port: loaded.cfg.port,
        exe_path,
    });
    Ok(UnifiedMcpBridgeContext {
        client,
        url,
        auth,
        headers,
        autowake,
        retry_budget: mcp_bridge_retry_budget(),
        woken_token: tokio::sync::Mutex::new(None),
    })
}

async fn run_mcp_bridge_with_io<R, W>(
    args: McpBridgeArgs,
    exe_path: PathBuf,
    reader: R,
    out: W,
) -> Result<ExitCode, String>
where
    R: AsyncBufRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let ctx = build_unified_mcp_bridge_context(&args, exe_path)?;
    serve_unified_mcp(&ctx, reader, out).await?;
    Ok(ExitCode::SUCCESS)
}

async fn run_mcp_bridge(args: McpBridgeArgs) -> Result<ExitCode, String> {
    let exe_path =
        env::current_exe().map_err(|err| format!("cannot resolve current_exe: {err}"))?;
    let reader = BufReader::new(tokio::io::stdin());
    let out = BufWriter::new(tokio::io::stdout());
    run_mcp_bridge_with_io(args, exe_path, reader, out).await
}

async fn run_plane_mcp_with_io<R, W>(
    args: PlaneMcpArgs,
    exe_path: PathBuf,
    reader: R,
    out: W,
) -> Result<ExitCode, String>
where
    R: AsyncBufRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let Some(plane) = args
        .plane
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
    else {
        return run_mcp_bridge_with_io(
            McpBridgeArgs {
                hub: args.hub,
                plane: None,
                session: args.session,
                workspace: args.workspace,
                client_scope: args.client_scope,
                key: args.key,
                ssh_key: args.ssh_key,
                timeout_ms: args.timeout_ms,
                config: args.config,
                dir: args.dir,
            },
            exe_path,
            reader,
            out,
        )
        .await;
    };
    if !is_valid_plane_id(&plane) {
        return Err(format!("invalid execution plane id: {plane}"));
    }
    let state_dir = resolve_dir(args.dir.as_deref());
    let loaded = load_or_default_config(&state_dir, args.config.as_deref())?;
    let hub_base = match args
        .hub
        .as_deref()
        .map(str::trim)
        .filter(|raw| !raw.is_empty())
    {
        Some(raw) => normalize_hub_url(raw)?,
        None => format!(
            "http://{}:{}",
            probe_connect_host(&loaded.cfg.host),
            loaded.cfg.port
        ),
    };
    let url = format!("{hub_base}/v1/mcp");
    let auth = build_hub_auth_manager(
        &hub_base,
        args.key.as_deref(),
        args.ssh_key.as_deref(),
        &loaded.cfg,
        &state_dir,
    )?;
    let mut builder = reqwest::Client::builder().connect_timeout(Duration::from_secs(5));
    if !url_is_non_local(&hub_base) {
        builder = builder.no_proxy();
    }
    if args.timeout_ms > 0 {
        builder = builder.timeout(Duration::from_millis(args.timeout_ms));
    }
    let client = builder
        .build()
        .map_err(|err| format!("cannot build plane-mcp client: {err}"))?;
    let session = resolve_plane_mcp_session(args.session.as_deref());
    serve_plane_mcp(
        &client,
        &url,
        &auth,
        session.as_deref(),
        Some(plane.as_str()),
        reader,
        out,
    )
    .await?;
    Ok(ExitCode::SUCCESS)
}

async fn run_plane_mcp(args: PlaneMcpArgs) -> Result<ExitCode, String> {
    let exe_path =
        env::current_exe().map_err(|err| format!("cannot resolve current_exe: {err}"))?;
    let reader = BufReader::new(tokio::io::stdin());
    let out = BufWriter::new(tokio::io::stdout());
    run_plane_mcp_with_io(args, exe_path, reader, out).await
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct HarnessCatalogKey {
    kind: String,
    #[serde(default)]
    command: Vec<String>,
    #[serde(default)]
    workspace: Option<String>,
}

impl HarnessCatalogKey {
    fn new(kind: &ColdHarnessKind, command: &[String], workspace: Option<&Path>) -> Self {
        Self {
            kind: kind.as_str().to_string(),
            command: command.to_vec(),
            workspace: workspace.map(|path| path.to_string_lossy().into_owned()),
        }
    }
}

fn harness_catalog_salt(key: &HarnessCatalogKey) -> String {
    let encoded = serde_json::to_vec(key).unwrap_or_default();
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in encoded {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    format!("{hash:016x}")
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct HarnessCatalogCacheFile {
    scope: String,
    key: HarnessCatalogKey,
    #[serde(default)]
    tools: Vec<Value>,
}

struct HarnessCatalogCache {
    path: PathBuf,
    scope: String,
    key: HarnessCatalogKey,
    persisted: Option<Vec<Value>>,
}

impl HarnessCatalogCache {
    fn new(state_dir: &Path, scope: &str, key: HarnessCatalogKey) -> Self {
        let salt = harness_catalog_salt(&key);
        let path = state_dir
            .join(HARNESS_CATALOG_DIR)
            .join(format!("{scope}-{salt}.json"));
        Self {
            path,
            scope: scope.to_string(),
            key,
            persisted: None,
        }
    }

    fn load(&self) -> Option<Vec<Value>> {
        let raw = fs::read_to_string(&self.path).ok()?;
        let file: HarnessCatalogCacheFile = serde_json::from_str(&raw).ok()?;
        if file.scope != self.scope || file.key != self.key || file.tools.is_empty() {
            return None;
        }
        Some(file.tools)
    }

    fn seed(&mut self, executor: &HarnessMcpExecutor) -> Option<Vec<Value>> {
        let tools = self.load()?;
        executor.seed_cached_tools(tools.clone());
        self.persisted = Some(tools.clone());
        Some(tools)
    }

    fn store(&self, tools: &[Value]) -> Result<(), String> {
        let file = HarnessCatalogCacheFile {
            scope: self.scope.clone(),
            key: self.key.clone(),
            tools: tools.to_vec(),
        };
        let bytes = serde_json::to_vec_pretty(&file)
            .map_err(|err| format!("cannot encode harness catalog cache: {err}"))?;
        write_bytes_atomic_0600(&self.path, &bytes)
            .map_err(|err| format!("cannot write harness catalog cache: {err}"))
    }

    fn sync(&mut self, executor: &HarnessMcpExecutor) {
        let Some(tools) = executor.cached_tools() else {
            return;
        };
        if tools.is_empty() || self.persisted.as_ref() == Some(&tools) {
            return;
        }
        if self.store(&tools).is_ok() {
            self.persisted = Some(tools);
        }
    }
}

fn cold_harness_config(
    kind: ColdHarnessKind,
    workspace: Option<&Path>,
    command: &[String],
    idle_timeout_secs: u64,
    boot_timeout_secs: u64,
    call_timeout_secs: u64,
) -> ColdHarnessConfig {
    let mut config = ColdHarnessConfig::new(kind)
        .with_idle_timeout(Duration::from_secs(idle_timeout_secs))
        .with_boot_timeout(Duration::from_secs(boot_timeout_secs))
        .with_call_timeout(Duration::from_secs(call_timeout_secs));
    if let Some(workspace) = workspace {
        config = config.with_workspace(workspace);
    }
    if !command.is_empty() {
        config = config.with_command(command.to_vec());
    }
    config
}

async fn handle_mcp_harness_message(
    executor: &Arc<HarnessMcpExecutor>,
    msg: &Value,
) -> Option<Value> {
    let method = msg.get("method").and_then(Value::as_str).unwrap_or("");
    let id = msg.get("id").cloned()?;
    if method.starts_with("notifications/") {
        return None;
    }
    match method {
        "initialize" => {
            let protocol = msg
                .pointer("/params/protocolVersion")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .unwrap_or("2024-11-05");
            Some(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "protocolVersion": protocol,
                    "capabilities": { "tools": {} },
                    "serverInfo": {
                        "name": "molten-mcp-harness",
                        "version": env!("CARGO_PKG_VERSION")
                    }
                }
            }))
        }
        "ping" => Some(json!({ "jsonrpc": "2.0", "id": id, "result": {} })),
        "tools/list" => match executor.list_tools().await {
            Ok(tools) => Some(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": { "tools": tools }
            })),
            Err(err) => Some(control_rpc_error(
                id,
                -32603,
                &format!("mcp-harness tools/list failed: {err}"),
            )),
        },
        "tools/call" => {
            let params = msg.get("params").cloned().unwrap_or(Value::Null);
            let Some(name) = params
                .get("name")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|value| !value.is_empty())
            else {
                return Some(control_rpc_error(id, -32602, "missing params.name"));
            };
            let arguments = params
                .get("arguments")
                .cloned()
                .unwrap_or_else(|| json!({}));
            if name == PLANE_MCP_DISCOVER_TOOL {
                return match executor.list_tools().await {
                    Ok(tools) => {
                        let text =
                            serde_json::to_string(&tools).unwrap_or_else(|_| "[]".to_string());
                        Some(json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "content": [{ "type": "text", "text": text }],
                                "isError": false
                            }
                        }))
                    }
                    Err(err) => Some(control_rpc_error(
                        id,
                        -32603,
                        &format!("mcp-harness tool discovery failed: {err}"),
                    )),
                };
            }
            let outcome = executor.call_tool(name, arguments).await;
            Some(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "content": outcome.content,
                    "isError": outcome.is_error
                }
            }))
        }
        _ => Some(control_rpc_error(id, -32601, "method not found")),
    }
}

async fn serve_mcp_harness<R, W>(
    executor: &Arc<HarnessMcpExecutor>,
    mut reader: R,
    mut out: W,
    mut cache: Option<&mut HarnessCatalogCache>,
) -> Result<(), String>
where
    R: AsyncBufRead + Unpin,
    W: AsyncWrite + Unpin,
{
    loop {
        let mut line = String::new();
        let read = reader
            .read_line(&mut line)
            .await
            .map_err(|err| format!("mcp-harness stdin read failed: {err}"))?;
        if read == 0 {
            break;
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let reply = match serde_json::from_str::<Value>(trimmed) {
            Ok(msg) => handle_mcp_harness_message(executor, &msg).await,
            Err(_) => Some(control_rpc_error(Value::Null, -32700, "parse error")),
        };
        if let Some(cache) = cache.as_deref_mut() {
            cache.sync(executor);
        }
        let Some(reply) = reply else { continue };
        write_rpc_line(&mut out, &reply, "mcp-harness").await?;
    }
    Ok(())
}

async fn run_mcp_harness(args: McpHarnessArgs) -> Result<ExitCode, String> {
    let kind = ColdHarnessKind::parse(&args.harness);
    let state_dir = resolve_dir(args.dir.as_deref());
    let config = cold_harness_config(
        kind.clone(),
        args.workspace.as_deref(),
        &args.harness_cmd,
        args.idle_timeout_secs,
        args.boot_timeout_secs,
        args.call_timeout_secs,
    );
    let executor = HarnessMcpExecutor::new(config);
    let mut cache = HarnessCatalogCache::new(
        &state_dir,
        "mcp-harness",
        HarnessCatalogKey::new(&kind, &args.harness_cmd, args.workspace.as_deref()),
    );
    let _ = cache.seed(&executor);
    let reader = BufReader::new(tokio::io::stdin());
    let out = BufWriter::new(tokio::io::stdout());
    let result = serve_mcp_harness(&executor, reader, out, Some(&mut cache)).await;
    executor.shutdown().await;
    result?;
    Ok(ExitCode::SUCCESS)
}

fn normalize_hub_url(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if !is_valid_http_mcp_url(trimmed) {
        return Err(format!("invalid --hub URL: {trimmed}"));
    }
    Ok(trimmed.trim_end_matches('/').to_string())
}

fn url_host(url: &str) -> String {
    let rest = url
        .strip_prefix("http://")
        .or_else(|| url.strip_prefix("https://"))
        .unwrap_or(url);
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    let host_port = authority.rsplit('@').next().unwrap_or(authority);
    if let Some(bracketed) = host_port.strip_prefix('[') {
        return bracketed
            .split(']')
            .next()
            .unwrap_or("")
            .to_ascii_lowercase();
    }
    host_port
        .split(':')
        .next()
        .unwrap_or("")
        .to_ascii_lowercase()
}

fn build_url_http_client(url: &str) -> Result<reqwest::Client, String> {
    let host = url_host(url);
    let mut builder = reqwest::Client::builder().connect_timeout(Duration::from_secs(5));
    if is_loopback_host(Some(&host)) {
        builder = builder.no_proxy();
    }
    builder
        .build()
        .map_err(|err| format!("cannot build HTTP client for {url}: {err}"))
}

fn build_hub_auth_manager(
    hub_url: &str,
    explicit_key: Option<&str>,
    explicit_ssh_key: Option<&str>,
    cfg: &MoltenConfig,
    state_dir: &Path,
) -> Result<Arc<SshTokenManager>, String> {
    let explicit_key = explicit_key
        .map(str::trim)
        .filter(|k| !k.is_empty())
        .map(str::to_string);
    let explicit_ssh_key = explicit_ssh_key
        .map(str::trim)
        .filter(|k| !k.is_empty())
        .map(str::to_string);
    let non_local = url_is_non_local(hub_url);
    let ssh_key_hint = explicit_ssh_key
        .clone()
        .or_else(|| cfg.auth.ssh_key.clone());
    let static_key = match explicit_key {
        Some(key) => Some(key),
        None if !non_local => {
            let key = cfg.key.trim();
            if key.is_empty() {
                None
            } else {
                Some(key.to_string())
            }
        }
        None => None,
    };
    let force_ssh = explicit_ssh_key.is_some()
        || (non_local
            && !static_key
                .as_deref()
                .is_some_and(|k| k.starts_with(SSH_TOKEN_PREFIX)));
    Ok(Arc::new(SshTokenManager::new(
        hub_url,
        ssh_key_hint,
        static_key,
        Some(state_dir.to_path_buf()),
        force_ssh,
    )?))
}

fn default_worker_id(prefix: &str) -> String {
    let mut entropy = [0u8; 6];
    rand::thread_rng().fill_bytes(&mut entropy);
    format!("{prefix}-{}-{}", std::process::id(), hex::encode(entropy))
}

fn resolve_worker_id(explicit: Option<&str>, prefix: &str) -> Result<String, String> {
    match explicit {
        Some(raw) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                return Err("worker id must not be empty".to_string());
            }
            Ok(trimmed.to_string())
        }
        None => Ok(default_worker_id(prefix)),
    }
}

fn response_snippet(raw: &str) -> String {
    let collapsed: String = raw.split_whitespace().collect::<Vec<_>>().join(" ");
    collapsed.chars().take(200).collect()
}

fn fabric_http_error(status: u16, body: &Value) -> String {
    let detail = if let Some(message) = body.get("error").and_then(Value::as_str) {
        message.to_string()
    } else if let Some(message) = body.get("message").and_then(Value::as_str) {
        message.to_string()
    } else if let Some(raw) = body.get("raw").and_then(Value::as_str) {
        response_snippet(raw)
    } else {
        response_snippet(&body.to_string())
    };
    format!("HTTP {status}: {detail}")
}

async fn post_fabric_json(
    client: &reqwest::Client,
    url: &str,
    auth: &SshTokenManager,
    payload: &Value,
    timeout: Duration,
) -> Result<(u16, Value), String> {
    let mut token = auth.get_token(client).await?;
    let mut retried_ssh = false;
    loop {
        let mut req = client
            .post(url)
            .header("content-type", "application/json")
            .timeout(timeout)
            .json(payload);
        if !token.is_empty() {
            req = req.header("authorization", format!("Bearer {token}"));
        }
        let response = req
            .send()
            .await
            .map_err(|err| format!("request to {url} failed: {err}"))?;
        let status = response.status().as_u16();
        let text = response.text().await.unwrap_or_default();
        if status == 401
            && !retried_ssh
            && let Ok(refreshed) = auth.refresh_via_ssh(client).await
        {
            token = refreshed;
            retried_ssh = true;
            continue;
        }
        let body = serde_json::from_str::<Value>(&text).unwrap_or_else(|_| {
            if text.trim().is_empty() {
                Value::Null
            } else {
                json!({ "raw": text })
            }
        });
        return Ok((status, body));
    }
}

fn rpc_error_text(error: &Value) -> String {
    error
        .get("message")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned)
        .unwrap_or_else(|| error.to_string())
}

struct McpToolOutcome {
    content: Vec<Value>,
    is_error: bool,
}

fn mcp_outcome_from_reply(reply: &Value) -> McpToolOutcome {
    if let Some(error) = reply.get("error").filter(|value| !value.is_null()) {
        return McpToolOutcome {
            content: vec![json!({ "type": "text", "text": rpc_error_text(error) })],
            is_error: true,
        };
    }
    let result = reply.get("result").cloned().unwrap_or(Value::Null);
    let is_error = result
        .get("isError")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let content = if let Some(items) = result.get("content").and_then(Value::as_array) {
        items.clone()
    } else {
        let text = match result.get("content") {
            Some(Value::String(text)) => text.clone(),
            Some(other) if !other.is_null() => other.to_string(),
            _ => match &result {
                Value::String(text) => text.clone(),
                Value::Null => String::new(),
                other => other.to_string(),
            },
        };
        vec![json!({ "type": "text", "text": text })]
    };
    McpToolOutcome { content, is_error }
}

fn extract_tools_from_reply(reply: &Value, source: &str) -> Result<Vec<Value>, String> {
    if let Some(error) = reply.get("error").filter(|value| !value.is_null()) {
        return Err(format!(
            "{source} tools/list error: {}",
            rpc_error_text(error)
        ));
    }
    reply
        .get("result")
        .and_then(|result| result.get("tools"))
        .and_then(Value::as_array)
        .cloned()
        .ok_or_else(|| format!("{source} tools/list missing result.tools array"))
}

struct StdioMcpClient {
    program: Vec<String>,
    child: Option<tokio::process::Child>,
    stdin: Option<tokio::process::ChildStdin>,
    stdout: Option<BufReader<tokio::process::ChildStdout>>,
    next_id: u64,
}

impl StdioMcpClient {
    fn new(program: Vec<String>) -> Self {
        Self {
            program,
            child: None,
            stdin: None,
            stdout: None,
            next_id: 0,
        }
    }

    fn reset(&mut self) {
        self.stdin = None;
        self.stdout = None;
        if let Some(mut child) = self.child.take() {
            let _ = child.start_kill();
        }
    }

    async fn start_process(&mut self) -> Result<(), String> {
        self.reset();
        if self.program.is_empty() || self.program[0].trim().is_empty() {
            return Err("--mcp-stdio requires a program name".to_string());
        }
        let mut command = tokio::process::Command::new(&self.program[0]);
        command
            .args(&self.program[1..])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        let mut child = command.spawn().map_err(|err| {
            format!(
                "failed to spawn stdio MCP server '{}': {err}",
                self.program[0]
            )
        })?;
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| "stdio MCP server missing stdin".to_string())?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| "stdio MCP server missing stdout".to_string())?;
        self.child = Some(child);
        self.stdin = Some(stdin);
        self.stdout = Some(BufReader::new(stdout));
        self.next_id = 0;
        let _ = self
            .request(
                "initialize",
                json!({
                    "protocolVersion": "2024-11-05",
                    "capabilities": {},
                    "clientInfo": {
                        "name": "molten-plane-worker",
                        "version": env!("CARGO_PKG_VERSION")
                    }
                }),
                Duration::from_secs(15),
            )
            .await?;
        self.notify("notifications/initialized", json!({})).await?;
        Ok(())
    }

    async fn ensure_ready(&mut self) -> Result<(), String> {
        let needs_spawn = match self.child.as_mut() {
            Some(child) => !matches!(child.try_wait(), Ok(None)),
            None => true,
        };
        if needs_spawn {
            self.start_process().await?;
        }
        Ok(())
    }

    async fn notify(&mut self, method: &str, params: Value) -> Result<(), String> {
        let Some(stdin) = self.stdin.as_mut() else {
            return Err("stdio MCP server is not running".to_string());
        };
        let payload = json!({ "jsonrpc": "2.0", "method": method, "params": params });
        let mut line = serde_json::to_vec(&payload)
            .map_err(|err| format!("encode MCP notification: {err}"))?;
        line.push(b'\n');
        stdin
            .write_all(&line)
            .await
            .map_err(|err| format!("stdio MCP write failed: {err}"))?;
        stdin
            .flush()
            .await
            .map_err(|err| format!("stdio MCP flush failed: {err}"))?;
        Ok(())
    }

    async fn request(
        &mut self,
        method: &str,
        params: Value,
        timeout: Duration,
    ) -> Result<Value, String> {
        self.next_id += 1;
        let id = self.next_id;
        let payload = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        });
        {
            let Some(stdin) = self.stdin.as_mut() else {
                return Err("stdio MCP server is not running".to_string());
            };
            let mut line =
                serde_json::to_vec(&payload).map_err(|err| format!("encode MCP request: {err}"))?;
            line.push(b'\n');
            stdin
                .write_all(&line)
                .await
                .map_err(|err| format!("stdio MCP write failed: {err}"))?;
            stdin
                .flush()
                .await
                .map_err(|err| format!("stdio MCP flush failed: {err}"))?;
        }
        let stdout = self
            .stdout
            .as_mut()
            .ok_or_else(|| "stdio MCP server output closed".to_string())?;
        let read_future = async {
            loop {
                let mut raw = String::new();
                let read = stdout
                    .read_line(&mut raw)
                    .await
                    .map_err(|err| format!("stdio MCP read failed: {err}"))?;
                if read == 0 {
                    return Err("stdio MCP server closed stdout".to_string());
                }
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    continue;
                }
                let Ok(message) = serde_json::from_str::<Value>(trimmed) else {
                    continue;
                };
                if message.get("id").and_then(Value::as_u64) == Some(id) {
                    return Ok(message);
                }
            }
        };
        tokio::time::timeout(timeout, read_future)
            .await
            .map_err(|_| format!("stdio MCP request '{method}' timed out"))?
    }

    async fn list_tools(&mut self) -> Result<Vec<Value>, String> {
        self.ensure_ready().await?;
        let reply = match self
            .request("tools/list", json!({}), Duration::from_secs(15))
            .await
        {
            Ok(reply) => reply,
            Err(err) => {
                self.reset();
                self.start_process().await?;
                match self
                    .request("tools/list", json!({}), Duration::from_secs(15))
                    .await
                {
                    Ok(reply) => reply,
                    Err(retry_err) => return Err(format!("{err}; retry failed: {retry_err}")),
                }
            }
        };
        extract_tools_from_reply(&reply, "stdio MCP server")
    }

    async fn call_tool_request(&mut self, params: &Value) -> Result<Value, String> {
        self.ensure_ready().await?;
        self.request("tools/call", params.clone(), Duration::from_secs(300))
            .await
    }

    async fn call_tool(&mut self, tool_name: &str, arguments: Value) -> McpToolOutcome {
        let params = json!({ "name": tool_name, "arguments": arguments });
        let reply = match self.call_tool_request(&params).await {
            Ok(reply) => Ok(reply),
            Err(err) => {
                self.reset();
                match self.start_process().await {
                    Ok(()) => self
                        .call_tool_request(&params)
                        .await
                        .map_err(|retry_err| format!("{err}; retry failed: {retry_err}")),
                    Err(start_err) => Err(format!("{err}; reconnect failed: {start_err}")),
                }
            }
        };
        match reply {
            Ok(reply) => mcp_outcome_from_reply(&reply),
            Err(err) => McpToolOutcome {
                content: vec![json!({ "type": "text", "text": err })],
                is_error: true,
            },
        }
    }

    async fn shutdown(&mut self) {
        self.stdin = None;
        self.stdout = None;
        if let Some(mut child) = self.child.take() {
            let _ = child.kill().await;
            let _ = child.wait().await;
        }
    }
}

struct HttpMcpClient {
    client: reqwest::Client,
    url: String,
    next_id: u64,
}

impl HttpMcpClient {
    fn new(url: String) -> Result<Self, String> {
        let client = build_url_http_client(&url)?;
        Ok(Self {
            client,
            url,
            next_id: 0,
        })
    }

    async fn post_rpc(&mut self, method: &str, params: Value) -> Result<Value, String> {
        self.next_id += 1;
        let id = self.next_id;
        let payload = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        });
        let response = self
            .client
            .post(&self.url)
            .header("content-type", "application/json")
            .header("accept", "application/json, text/event-stream")
            .timeout(Duration::from_secs(300))
            .json(&payload)
            .send()
            .await
            .map_err(|err| format!("HTTP MCP request '{method}' failed: {err}"))?;
        let status = response.status();
        let text = response
            .text()
            .await
            .map_err(|err| format!("HTTP MCP response read failed: {err}"))?;
        if !status.is_success() {
            return Err(format!(
                "HTTP MCP request '{method}' returned HTTP {}: {}",
                status.as_u16(),
                response_snippet(&text)
            ));
        }
        serde_json::from_str::<Value>(&text)
            .map_err(|err| format!("HTTP MCP request '{method}' returned invalid JSON: {err}"))
    }

    async fn list_tools(&mut self) -> Result<Vec<Value>, String> {
        let _ = self
            .post_rpc(
                "initialize",
                json!({
                    "protocolVersion": "2024-11-05",
                    "capabilities": {},
                    "clientInfo": {
                        "name": "molten-plane-worker",
                        "version": env!("CARGO_PKG_VERSION")
                    }
                }),
            )
            .await;
        let reply = self.post_rpc("tools/list", json!({})).await?;
        extract_tools_from_reply(&reply, "HTTP MCP endpoint")
    }

    async fn call_tool(&mut self, tool_name: &str, arguments: Value) -> McpToolOutcome {
        let params = json!({ "name": tool_name, "arguments": arguments });
        match self.post_rpc("tools/call", params).await {
            Ok(reply) => mcp_outcome_from_reply(&reply),
            Err(err) => McpToolOutcome {
                content: vec![json!({ "type": "text", "text": err })],
                is_error: true,
            },
        }
    }
}

enum PlaneMcpClient {
    Stdio(Box<StdioMcpClient>),
    Http(HttpMcpClient),
    Harness(Arc<HarnessMcpExecutor>),
}

impl PlaneMcpClient {
    async fn list_tools(&mut self) -> Result<Vec<Value>, String> {
        match self {
            Self::Stdio(client) => client.list_tools().await,
            Self::Http(client) => client.list_tools().await,
            Self::Harness(executor) => executor.list_tools().await,
        }
    }

    async fn call_tool(&mut self, tool_name: &str, arguments: Value) -> McpToolOutcome {
        match self {
            Self::Stdio(client) => client.call_tool(tool_name, arguments).await,
            Self::Http(client) => client.call_tool(tool_name, arguments).await,
            Self::Harness(executor) => {
                let outcome = executor.call_tool(tool_name, arguments).await;
                McpToolOutcome {
                    content: outcome.content,
                    is_error: outcome.is_error,
                }
            }
        }
    }

    async fn shutdown(&mut self) {
        match self {
            Self::Stdio(client) => client.shutdown().await,
            Self::Http(_) => {}
            Self::Harness(executor) => executor.shutdown().await,
        }
    }
}

async fn dispatch_plane_worker_call(
    mcp: &mut PlaneMcpClient,
    tool_name: &str,
    arguments: Value,
) -> McpToolOutcome {
    let normalized = tool_name.trim();
    if normalized == FABRIC_TOOLS_LIST_METHOD || normalized == PLANE_MCP_DISCOVER_TOOL {
        return match mcp.list_tools().await {
            Ok(tools) => McpToolOutcome {
                content: vec![json!({
                    "type": "text",
                    "text": serde_json::to_string(&tools).unwrap_or_else(|_| "[]".to_string()),
                })],
                is_error: false,
            },
            Err(err) => McpToolOutcome {
                content: vec![json!({
                    "type": "text",
                    "text": err,
                })],
                is_error: true,
            },
        };
    }
    mcp.call_tool(tool_name, arguments).await
}

fn tokens_contain_flag(tokens: &[String], flag: &str) -> bool {
    let prefix = format!("{flag}=");
    tokens
        .iter()
        .any(|token| token == flag || token.starts_with(&prefix))
}

fn validate_mcp_backend_choice(
    mcp_url: Option<&str>,
    mcp_stdio: &[String],
    harness: Option<&str>,
    harness_cmd: &[String],
) -> Result<bool, String> {
    // `--mcp-stdio` and `--harness-cmd` declare num_args = 1.. with
    // allow_hyphen_values = true, so trailing conflicting flags may be swallowed
    // into the command tokens instead of tripping clap's conflicts_with.
    if tokens_contain_flag(mcp_stdio, "--mcp-url")
        || tokens_contain_flag(mcp_stdio, "--harness")
        || tokens_contain_flag(mcp_stdio, "--harness-cmd")
    {
        return Err("--mcp-url, --mcp-stdio, and --harness are mutually exclusive".to_string());
    }
    if tokens_contain_flag(harness_cmd, "--mcp-url")
        || tokens_contain_flag(harness_cmd, "--mcp-stdio")
    {
        return Err("--harness-cmd and --mcp-url/--mcp-stdio are mutually exclusive".to_string());
    }
    if mcp_url.is_some() && !mcp_stdio.is_empty() {
        return Err("--mcp-url and --mcp-stdio are mutually exclusive".to_string());
    }
    let harness_mode = harness.is_some() || !harness_cmd.is_empty();
    if harness_mode && (mcp_url.is_some() || !mcp_stdio.is_empty()) {
        return Err("--harness and --mcp-url/--mcp-stdio are mutually exclusive".to_string());
    }
    if let Some(first) = harness_cmd.first()
        && first.trim().is_empty()
    {
        return Err("--harness-cmd program must not be empty".to_string());
    }
    Ok(harness_mode)
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct FabricPlaneCall {
    call_id: String,
    tool_name: String,
    #[serde(default)]
    arguments: Value,
}

fn plane_register_payload(plane: &str, worker_id: &str, tools: &[Value]) -> Value {
    json!({
        "planeId": plane,
        "workerId": worker_id,
        "tools": tools,
    })
}

async fn register_plane_worker(
    client: &reqwest::Client,
    register_url: &str,
    auth: &SshTokenManager,
    plane: &str,
    worker_id: &str,
    tools: &[Value],
) -> Result<(), String> {
    let payload = plane_register_payload(plane, worker_id, tools);
    let (status, body) = post_fabric_json(
        client,
        register_url,
        auth,
        &payload,
        Duration::from_secs(15),
    )
    .await?;
    if (200..300).contains(&status) {
        Ok(())
    } else {
        Err(format!(
            "fabric plane register failed: {}",
            fabric_http_error(status, &body)
        ))
    }
}

async fn run_plane_worker(args: PlaneWorkerArgs) -> Result<ExitCode, String> {
    run_plane_worker_until(args, wait_for_shutdown_signal()).await
}

async fn run_plane_worker_until(
    args: PlaneWorkerArgs,
    shutdown: impl Future<Output = ()>,
) -> Result<ExitCode, String> {
    let harness_mode = validate_mcp_backend_choice(
        args.mcp_url.as_deref(),
        &args.mcp_stdio,
        args.harness.as_deref(),
        &args.harness_cmd,
    )?;
    let plane = args.plane.trim().to_string();
    if !is_valid_plane_id(&plane) {
        return Err(format!("invalid execution plane id: {plane}"));
    }
    let hub_url = normalize_hub_url(&args.hub)?;
    let state_dir = resolve_dir(args.dir.as_deref());
    let loaded = load_or_default_config(&state_dir, args.config.as_deref())?;
    let hub_auth = build_hub_auth_manager(
        &hub_url,
        args.key.as_deref(),
        args.ssh_key.as_deref(),
        &loaded.cfg,
        &state_dir,
    )?;
    let worker_id = resolve_worker_id(args.worker_id.as_deref(), &plane)?;

    let mut startup_tools: Vec<Value> = Vec::new();
    let mut harness_cache: Option<HarnessCatalogCache> = None;
    let mut mcp = if let Some(url) = args.mcp_url.as_deref() {
        let trimmed = url.trim();
        if !is_valid_http_mcp_url(trimmed) {
            return Err(format!("invalid --mcp-url: {trimmed}"));
        }
        PlaneMcpClient::Http(HttpMcpClient::new(trimmed.to_string())?)
    } else if harness_mode {
        let kind =
            ColdHarnessKind::parse(args.harness.as_deref().unwrap_or(DEFAULT_COLD_HARNESS_KIND));
        let config = cold_harness_config(
            kind.clone(),
            args.workspace.as_deref(),
            &args.harness_cmd,
            args.idle_timeout_secs,
            HARNESS_BOOT_TIMEOUT_SECS,
            HARNESS_CALL_TIMEOUT_SECS,
        );
        let executor = HarnessMcpExecutor::new(config);
        let mut cache = HarnessCatalogCache::new(
            &state_dir,
            &plane,
            HarnessCatalogKey::new(&kind, &args.harness_cmd, args.workspace.as_deref()),
        );
        if let Some(cached) = cache.seed(&executor) {
            startup_tools = cached;
        }
        harness_cache = Some(cache);
        PlaneMcpClient::Harness(executor)
    } else {
        if args.mcp_stdio.is_empty() {
            return Err(
                "either --mcp-stdio <program> [args...], --mcp-url <url>, or --harness <kind> is required"
                    .to_string(),
            );
        }
        if args.mcp_stdio[0].trim().is_empty() {
            return Err("--mcp-stdio program must not be empty".to_string());
        }
        PlaneMcpClient::Stdio(Box::new(StdioMcpClient::new(args.mcp_stdio.clone())))
    };

    if !harness_mode {
        startup_tools = match mcp.list_tools().await {
            Ok(tools) => tools,
            Err(err) => {
                mcp.shutdown().await;
                return Err(format!("failed to list local MCP tools: {err}"));
            }
        };
    }
    let mut registered_tools = startup_tools;

    let client = build_url_http_client(&hub_url)?;
    let register_url = format!("{hub_url}/v1/fabric/planes/register");
    if let Err(err) = register_plane_worker(
        &client,
        &register_url,
        &hub_auth,
        &plane,
        &worker_id,
        &registered_tools,
    )
    .await
    {
        mcp.shutdown().await;
        return Err(err);
    }
    eprintln!(
        "molten plane-worker registered plane '{}' (worker={}, tools={})",
        plane,
        worker_id,
        registered_tools.len()
    );

    let poll_url = format!("{hub_url}/v1/fabric/planes/poll");
    let result_url = format!("{hub_url}/v1/fabric/planes/result");
    let unregister_url = format!("{hub_url}/v1/fabric/planes/unregister");
    let mut exit_result: Result<ExitCode, String> = Ok(ExitCode::SUCCESS);
    tokio::pin!(shutdown);
    loop {
        let poll_payload = json!({
            "planeId": plane,
            "workerId": worker_id,
            "waitMs": 10000,
        });
        let poll_res = tokio::select! {
            _ = &mut shutdown => break,
            res = post_fabric_json(
                &client,
                &poll_url,
                &hub_auth,
                &poll_payload,
                Duration::from_millis(25_000),
            ) => res,
        };
        match poll_res {
            Ok((404, _)) => {
                match register_plane_worker(
                    &client,
                    &register_url,
                    &hub_auth,
                    &plane,
                    &worker_id,
                    &registered_tools,
                )
                .await
                {
                    Ok(()) => eprintln!("molten plane-worker re-registered plane '{}'", plane),
                    Err(err) => {
                        exit_result = Err(err);
                        break;
                    }
                }
            }
            Ok((200, body)) => {
                let Some(call_value) = body.get("call").filter(|value| !value.is_null()) else {
                    continue;
                };
                let call: FabricPlaneCall = match serde_json::from_value(call_value.clone()) {
                    Ok(call) => call,
                    Err(err) => {
                        eprintln!("warning: malformed plane call ignored: {err}");
                        continue;
                    }
                };
                let outcome =
                    dispatch_plane_worker_call(&mut mcp, &call.tool_name, call.arguments).await;
                if let PlaneMcpClient::Harness(executor) = &mcp
                    && let Some(tools) = executor
                        .cached_tools()
                        .filter(|tools| !tools.is_empty() && tools != &registered_tools)
                {
                    if let Some(cache) = harness_cache.as_mut() {
                        cache.sync(executor);
                    }
                    match register_plane_worker(
                        &client,
                        &register_url,
                        &hub_auth,
                        &plane,
                        &worker_id,
                        &tools,
                    )
                    .await
                    {
                        Ok(()) => {
                            registered_tools = tools;
                            eprintln!(
                                "molten plane-worker synced plane '{}' harness catalog (tools={})",
                                plane,
                                registered_tools.len()
                            );
                        }
                        Err(err) => eprintln!(
                            "warning: plane harness catalog register failed: {err}; continuing"
                        ),
                    }
                }
                let result_payload = json!({
                    "callId": call.call_id,
                    "workerId": worker_id,
                    "content": outcome.content,
                    "isError": outcome.is_error,
                });
                match post_fabric_json(
                    &client,
                    &result_url,
                    &hub_auth,
                    &result_payload,
                    Duration::from_secs(30),
                )
                .await
                {
                    Ok((status, _)) if (200..300).contains(&status) => {}
                    Ok((status, body)) => eprintln!(
                        "warning: plane result rejected ({}); continuing",
                        fabric_http_error(status, &body)
                    ),
                    Err(err) => eprintln!("warning: plane result post failed: {err}; continuing"),
                }
            }
            Ok((status, body)) if status == 401 || status == 403 => {
                exit_result = Err(format!(
                    "fabric plane poll unauthorized: {}",
                    fabric_http_error(status, &body)
                ));
                break;
            }
            Ok((status, body)) => {
                eprintln!(
                    "warning: plane poll returned {}; retrying",
                    fabric_http_error(status, &body)
                );
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            Err(err) => {
                eprintln!("warning: plane poll failed: {err}; retrying");
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
    }

    if exit_result.is_ok() {
        let payload = json!({
            "planeId": plane,
            "workerId": worker_id,
        });
        match post_fabric_json(
            &client,
            &unregister_url,
            &hub_auth,
            &payload,
            Duration::from_secs(5),
        )
        .await
        {
            Ok((status, _)) if (200..300).contains(&status) => {
                eprintln!("molten plane-worker unregistered plane '{}'", plane);
            }
            Ok((status, body)) => eprintln!(
                "warning: plane unregister failed ({}); continuing",
                fabric_http_error(status, &body)
            ),
            Err(err) => eprintln!("warning: plane unregister failed: {err}; continuing"),
        }
    }
    mcp.shutdown().await;
    exit_result
}

const MAX_RELAY_REQUEST_BYTES: usize = 8 * 1024 * 1024;

fn find_subslice_bytes(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

fn strip_callback_field(value: &mut Value) {
    if let Some(object) = value.as_object_mut() {
        object.remove("callback");
    }
}

#[derive(Clone)]
struct ReasoningRelayState {
    hub_base: String,
    hub_auth: Arc<SshTokenManager>,
    client: reqwest::Client,
}

async fn read_relay_request(
    stream: &mut tokio::net::TcpStream,
) -> Result<(String, String, HashMap<String, String>, Vec<u8>), String> {
    let mut buffer: Vec<u8> = Vec::new();
    let header_end = loop {
        if let Some(pos) = find_subslice_bytes(&buffer, b"\r\n\r\n") {
            break pos;
        }
        if buffer.len() > 64 * 1024 {
            return Err("relay request headers too large".to_string());
        }
        let mut chunk = [0u8; 4096];
        let read = stream
            .read(&mut chunk)
            .await
            .map_err(|err| format!("relay request read failed: {err}"))?;
        if read == 0 {
            return Err("relay connection closed before headers".to_string());
        }
        buffer.extend_from_slice(&chunk[..read]);
    };
    let head = String::from_utf8_lossy(&buffer[..header_end]).into_owned();
    let mut lines = head.split("\r\n");
    let mut request_line = lines.next().unwrap_or("").split_whitespace();
    let method = request_line.next().unwrap_or("").to_string();
    let path = request_line.next().unwrap_or("").to_string();
    let mut headers: HashMap<String, String> = HashMap::new();
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            headers.insert(name.trim().to_ascii_lowercase(), value.trim().to_string());
        }
    }
    let content_length = headers
        .get("content-length")
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(0);
    if content_length > MAX_RELAY_REQUEST_BYTES {
        return Err("relay request body too large".to_string());
    }
    let mut body = buffer[header_end + 4..].to_vec();
    while body.len() < content_length {
        let mut chunk = [0u8; 8192];
        let read = stream
            .read(&mut chunk)
            .await
            .map_err(|err| format!("relay request body read failed: {err}"))?;
        if read == 0 {
            break;
        }
        body.extend_from_slice(&chunk[..read]);
    }
    body.truncate(content_length);
    Ok((method, path, headers, body))
}

async fn write_relay_response(stream: &mut tokio::net::TcpStream, status: u16, body: &Value) {
    let payload = serde_json::to_vec(body).unwrap_or_else(|_| b"{}".to_vec());
    let reason = reqwest::StatusCode::from_u16(status)
        .ok()
        .and_then(|code| code.canonical_reason())
        .unwrap_or("Status");
    let head = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        payload.len()
    );
    let _ = stream.write_all(head.as_bytes()).await;
    let _ = stream.write_all(&payload).await;
    let _ = stream.flush().await;
    let _ = stream.shutdown().await;
}

async fn handle_relay_connection(mut stream: tokio::net::TcpStream, state: ReasoningRelayState) {
    let (method, path, headers, body) = match read_relay_request(&mut stream).await {
        Ok(parts) => parts,
        Err(err) => {
            write_relay_response(&mut stream, 400, &json!({ "error": err })).await;
            return;
        }
    };
    if method != "POST" {
        write_relay_response(&mut stream, 405, &json!({ "error": "method not allowed" })).await;
        return;
    }
    if path == "/internal/hook" || path.starts_with("/internal/hook?") {
        let Ok(parsed) = serde_json::from_slice::<Value>(&body) else {
            write_relay_response(
                &mut stream,
                200,
                &json!({ "decision": "deny", "reason": "hook could not read the tool call" }),
            )
            .await;
            return;
        };
        let decision = hook_decision(&parsed);
        let payload =
            serde_json::to_value(decision).unwrap_or_else(|_| json!({ "decision": "deny" }));
        write_relay_response(&mut stream, 200, &payload).await;
        return;
    }
    let token = headers
        .get("x-bridge-mcp-token")
        .or_else(|| headers.get("x-molten-mcp-token"))
        .cloned()
        .unwrap_or_default();
    let mut parsed: Value = match serde_json::from_slice(&body) {
        Ok(value) => value,
        Err(err) => {
            write_relay_response(
                &mut stream,
                400,
                &json!({ "error": format!("invalid JSON body: {err}") }),
            )
            .await;
            return;
        }
    };
    strip_callback_field(&mut parsed);
    let bridge_url = format!(
        "{}/v1/fabric/reasoning/mcp-bridge",
        state.hub_base.trim_end_matches('/')
    );
    let mut bearer = match state.hub_auth.get_token(&state.client).await {
        Ok(tok) => tok,
        Err(err) => {
            write_relay_response(
                &mut stream,
                401,
                &json!({ "error": format!("reasoning mcp bridge auth failed: {err}") }),
            )
            .await;
            return;
        }
    };
    let mut retried_ssh = false;
    loop {
        let mut request = state
            .client
            .post(&bridge_url)
            .header("content-type", "application/json")
            .timeout(Duration::from_secs(300))
            .json(&parsed);
        if !bearer.is_empty() {
            request = request.header("authorization", format!("Bearer {bearer}"));
        }
        if !token.is_empty() {
            request = request.header("x-bridge-mcp-token", &token);
        }
        match request.send().await {
            Ok(response) => {
                let status = response.status().as_u16();
                let text = response.text().await.unwrap_or_default();
                if status == 401
                    && !retried_ssh
                    && let Ok(refreshed) = state.hub_auth.refresh_via_ssh(&state.client).await
                {
                    bearer = refreshed;
                    retried_ssh = true;
                    continue;
                }
                let response_body = serde_json::from_str::<Value>(&text)
                    .unwrap_or_else(|_| json!({ "error": response_snippet(&text) }));
                write_relay_response(&mut stream, status, &response_body).await;
                break;
            }
            Err(err) => {
                write_relay_response(
                    &mut stream,
                    502,
                    &json!({ "error": format!("reasoning mcp bridge failed: {err}") }),
                )
                .await;
                break;
            }
        }
    }
}

async fn start_reasoning_mcp_relay(
    hub_base: String,
    hub_auth: Arc<SshTokenManager>,
    client: reqwest::Client,
) -> Result<(u16, String, tokio::task::JoinHandle<()>), String> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .map_err(|err| format!("failed to bind reasoning MCP relay: {err}"))?;
    let addr = listener
        .local_addr()
        .map_err(|err| format!("reasoning MCP relay address error: {err}"))?;
    let state = ReasoningRelayState {
        hub_base,
        hub_auth,
        client,
    };
    let handle = tokio::spawn(async move {
        loop {
            match listener.accept().await {
                Ok((stream, _peer)) => {
                    let state = state.clone();
                    tokio::spawn(async move {
                        handle_relay_connection(stream, state).await;
                    });
                }
                Err(_) => {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
        }
    });
    Ok((
        addr.port(),
        format!("http://127.0.0.1:{}/relay/mcp", addr.port()),
        handle,
    ))
}

fn configured_models_for_kind(
    cfg: &MoltenConfig,
    kind: UpstreamKind,
    upstream_raw: &str,
) -> Vec<ModelEntry> {
    let raw_models: &[String] = match kind {
        UpstreamKind::Dsh => &cfg.dsh.models,
        UpstreamKind::ClaudeCode => &cfg.effective_stream_cli_config(upstream_raw).models,
        UpstreamKind::Codex => &cfg.codex.models,
        UpstreamKind::Acp | UpstreamKind::GeminiApi => &[],
    };
    raw_models
        .iter()
        .map(|raw| raw.trim())
        .filter(|id| !id.is_empty())
        .map(|id| ModelEntry {
            id: id.to_string(),
            name: id.to_string(),
        })
        .collect()
}

fn mcp_bridge_tokens_for_request(request: &ReasoningRpcRequest) -> Vec<String> {
    let servers: &[Value] = match request {
        ReasoningRpcRequest::NewSession { mcp_servers, .. }
        | ReasoningRpcRequest::LoadSession { mcp_servers, .. } => mcp_servers,
        _ => return Vec::new(),
    };
    let mut tokens: Vec<String> = Vec::new();
    for server in servers {
        let Some(args) = server.get("args").and_then(Value::as_array) else {
            continue;
        };
        if args.first().and_then(Value::as_str) != Some("mcp-stdio") {
            continue;
        }
        let Some(token) = args.get(2).and_then(Value::as_str) else {
            continue;
        };
        let trimmed = token.trim();
        if !trimmed.is_empty() && !tokens.iter().any(|seen| seen == trimmed) {
            tokens.push(trimmed.to_string());
        }
    }
    tokens
}

async fn warm_reasoning_mcp_bridge_tokens(
    client: &reqwest::Client,
    hub_url: &str,
    hub_auth: &SshTokenManager,
    tokens: &[String],
) {
    if tokens.is_empty() {
        return;
    }
    let url = format!("{hub_url}/v1/fabric/reasoning/mcp-bridge");
    let Ok(mut bearer) = hub_auth.get_token(client).await else {
        return;
    };
    for token in tokens {
        let mut retried = false;
        loop {
            let mut req = client
                .post(&url)
                .header("content-type", "application/json")
                .header("x-bridge-mcp-token", token)
                .timeout(Duration::from_secs(5))
                .json(&json!({ "method": "tools/list" }));
            if !bearer.is_empty() {
                req = req.header("authorization", format!("Bearer {bearer}"));
            }
            match req.send().await {
                Ok(resp) if resp.status().is_success() => break,
                Ok(resp) if resp.status().as_u16() == 401 && !retried => {
                    retried = true;
                    if let Ok(refreshed) = hub_auth.refresh_via_ssh(client).await {
                        bearer = refreshed;
                        continue;
                    }
                    eprintln!(
                        "warning: reasoning mcp-bridge tools/list failed HTTP 401; continuing"
                    );
                    break;
                }
                Ok(resp) => {
                    eprintln!(
                        "warning: reasoning mcp-bridge tools/list failed HTTP {}; continuing",
                        resp.status().as_u16()
                    );
                    break;
                }
                Err(err) => {
                    eprintln!("warning: reasoning mcp-bridge tools/list failed: {err}; continuing");
                    break;
                }
            }
        }
    }
}

fn reasoning_register_payload(
    slot: &str,
    worker_id: &str,
    kind: UpstreamKind,
    models: &[ModelEntry],
) -> Value {
    json!({
        "slotId": slot,
        "workerId": worker_id,
        "kind": kind.as_str(),
        "models": models,
    })
}

async fn run_reasoning_worker(args: ReasoningWorkerArgs) -> Result<ExitCode, String> {
    let slot = args.slot.trim().to_string();
    if !is_valid_plane_id(&slot) {
        return Err(format!("invalid reasoning slot id: {slot}"));
    }
    let hub_url = normalize_hub_url(&args.hub)?;
    let state_dir = resolve_dir(args.dir.as_deref());
    ensure_dir_0700(&state_dir)
        .map_err(|err| format!("cannot initialize state_dir {}: {err}", state_dir.display()))?;
    let loaded = load_or_default_config(&state_dir, args.config.as_deref())?;
    let upstream_raw = args
        .kind
        .as_deref()
        .map(str::trim)
        .filter(|raw| !raw.is_empty())
        .unwrap_or(&loaded.cfg.upstream)
        .to_string();
    let kind = UpstreamKind::parse(&upstream_raw);
    let hub_auth = build_hub_auth_manager(
        &hub_url,
        args.key.as_deref(),
        args.ssh_key.as_deref(),
        &loaded.cfg,
        &state_dir,
    )?;
    let worker_id = resolve_worker_id(args.worker_id.as_deref(), &slot)?;
    let exe_path =
        env::current_exe().map_err(|err| format!("cannot resolve current_exe: {err}"))?;
    let client = build_url_http_client(&hub_url)?;
    let (relay_port, relay_url, relay_handle) =
        start_reasoning_mcp_relay(hub_url.clone(), Arc::clone(&hub_auth), client.clone()).await?;

    let mut driver_cfg = loaded.cfg.clone();
    driver_cfg.upstream = upstream_raw.clone();
    let driver = match instantiate_configured_local_driver(
        &driver_cfg,
        kind,
        &state_dir,
        relay_port,
        &exe_path,
        HashMap::new(),
        &None,
    ) {
        Ok(Some(driver)) => driver,
        Ok(None) => {
            relay_handle.abort();
            return Err(format!(
                "upstream kind '{}' has no local stateful reasoning driver",
                kind.as_str()
            ));
        }
        Err(err) => {
            relay_handle.abort();
            return Err(err.to_string());
        }
    };
    if let Err(err) = driver.ensure_ready().await {
        relay_handle.abort();
        driver.shutdown().await;
        return Err(format!(
            "reasoning driver '{}' not ready: {err}",
            kind.as_str()
        ));
    }
    let mut models = driver.list_models().await.unwrap_or_default();
    if models.is_empty() {
        models = configured_models_for_kind(&loaded.cfg, kind, &upstream_raw);
    }

    let register_url = format!("{hub_url}/v1/fabric/reasoning/register");
    let register_payload = reasoning_register_payload(&slot, &worker_id, kind, &models);
    match post_fabric_json(
        &client,
        &register_url,
        &hub_auth,
        &register_payload,
        Duration::from_secs(15),
    )
    .await
    {
        Ok((status, _)) if (200..300).contains(&status) => {}
        Ok((status, body)) => {
            relay_handle.abort();
            driver.shutdown().await;
            return Err(format!(
                "fabric reasoning register failed: {}",
                fabric_http_error(status, &body)
            ));
        }
        Err(err) => {
            relay_handle.abort();
            driver.shutdown().await;
            return Err(format!("fabric reasoning register failed: {err}"));
        }
    }
    eprintln!(
        "molten reasoning-worker registered slot '{}' (worker={}, kind={}, models={})",
        slot,
        worker_id,
        kind.as_str(),
        models.len()
    );

    let poll_url = format!("{hub_url}/v1/fabric/reasoning/poll");
    let respond_url = format!("{hub_url}/v1/fabric/reasoning/respond");
    let unregister_url = format!("{hub_url}/v1/fabric/reasoning/unregister");
    let log_path = state_dir.join("worker-mcp.log");
    let mut exit_result: Result<ExitCode, String> = Ok(ExitCode::SUCCESS);
    let shutdown = wait_for_shutdown_signal();
    tokio::pin!(shutdown);
    loop {
        let poll_payload = json!({
            "slotId": slot,
            "workerId": worker_id,
            "waitMs": 10000,
        });
        let poll_res = tokio::select! {
            _ = &mut shutdown => break,
            res = post_fabric_json(
                &client,
                &poll_url,
                &hub_auth,
                &poll_payload,
                Duration::from_millis(25_000),
            ) => res,
        };
        match poll_res {
            Ok((404, _)) => {
                let payload = reasoning_register_payload(&slot, &worker_id, kind, &models);
                match post_fabric_json(
                    &client,
                    &register_url,
                    &hub_auth,
                    &payload,
                    Duration::from_secs(15),
                )
                .await
                {
                    Ok((status, _)) if (200..300).contains(&status) => {
                        eprintln!("molten reasoning-worker re-registered slot '{}'", slot);
                    }
                    Ok((status, body)) => {
                        exit_result = Err(format!(
                            "fabric reasoning re-register failed: {}",
                            fabric_http_error(status, &body)
                        ));
                        break;
                    }
                    Err(err) => {
                        exit_result = Err(format!("fabric reasoning re-register failed: {err}"));
                        break;
                    }
                }
            }
            Ok((200, body)) => {
                let Some(task_value) = body.get("task").filter(|value| !value.is_null()) else {
                    continue;
                };
                let task: ReasoningWorkerTask = match serde_json::from_value(task_value.clone()) {
                    Ok(task) => task,
                    Err(err) => {
                        eprintln!("warning: malformed reasoning task ignored: {err}");
                        continue;
                    }
                };
                let task_driver = Arc::clone(&driver);
                let task_client = client.clone();
                let task_hub_base = hub_url.clone();
                let task_respond_url = respond_url.clone();
                let task_hub_auth = Arc::clone(&hub_auth);
                let task_exe_path = exe_path.clone();
                let task_relay_url = relay_url.clone();
                let task_log_path = log_path.clone();
                let task_worker_id = worker_id.clone();
                tokio::spawn(async move {
                    let bridge_tokens = mcp_bridge_tokens_for_request(&task.request);
                    let rpc_result = execute_local_driver_rpc(
                        task_driver.as_ref(),
                        task.request,
                        Some(task_exe_path.as_path()),
                        Some(&task_relay_url),
                        Some(task_log_path.as_path()),
                    )
                    .await;
                    if matches!(&rpc_result, ReasoningRpcResult::Opened { .. }) {
                        warm_reasoning_mcp_bridge_tokens(
                            &task_client,
                            &task_hub_base,
                            &task_hub_auth,
                            &bridge_tokens,
                        )
                        .await;
                    }
                    let payload = json!({
                        "taskId": task.task_id,
                        "workerId": task_worker_id,
                        "result": rpc_result,
                    });
                    match post_fabric_json(
                        &task_client,
                        &task_respond_url,
                        &task_hub_auth,
                        &payload,
                        Duration::from_secs(30),
                    )
                    .await
                    {
                        Ok((status, _)) if (200..300).contains(&status) => {}
                        Ok((status, body)) => eprintln!(
                            "warning: reasoning respond rejected ({}); continuing",
                            fabric_http_error(status, &body)
                        ),
                        Err(err) => {
                            eprintln!("warning: reasoning respond failed: {err}; continuing")
                        }
                    }
                });
            }
            Ok((status, body)) if status == 401 || status == 403 => {
                exit_result = Err(format!(
                    "fabric reasoning poll unauthorized: {}",
                    fabric_http_error(status, &body)
                ));
                break;
            }
            Ok((status, body)) => {
                eprintln!(
                    "warning: reasoning poll returned {}; retrying",
                    fabric_http_error(status, &body)
                );
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            Err(err) => {
                eprintln!("warning: reasoning poll failed: {err}; retrying");
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
    }

    if exit_result.is_ok() {
        let payload = json!({
            "slotId": slot,
            "workerId": worker_id,
        });
        match post_fabric_json(
            &client,
            &unregister_url,
            &hub_auth,
            &payload,
            Duration::from_secs(5),
        )
        .await
        {
            Ok((status, _)) if (200..300).contains(&status) => {
                eprintln!("molten reasoning-worker unregistered slot '{}'", slot);
            }
            Ok((status, body)) => eprintln!(
                "warning: reasoning unregister failed ({}); continuing",
                fabric_http_error(status, &body)
            ),
            Err(err) => eprintln!("warning: reasoning unregister failed: {err}; continuing"),
        }
    }
    driver.shutdown().await;
    relay_handle.abort();
    exit_result
}

const CONTROL_OPENING_SUMMARY_MAX_CHARS: usize = 120;
const CONTROL_DEFAULT_CONTEXT_LIMIT_BYTES: usize = 8192;
const CONTROL_MIN_CONTEXT_LIMIT_BYTES: usize = 32;
const CONTROL_MAX_CONTEXT_LIMIT_BYTES: usize = 65_536;
const CONTROL_MAX_BLOCK_ID_LEN: usize = 256;

struct ControlTarget {
    state_dir: PathBuf,
    cfg: MoltenConfig,
    base_url: String,
    auth: Arc<SshTokenManager>,
    has_local_key: bool,
    explicit_hub: bool,
}

enum HubCallOutcome {
    Online(Value),
    OfflineFallback,
}

impl ControlTarget {
    fn from_conn(conn: &ControlConnArgs) -> Result<Self, String> {
        let state_dir = resolve_dir(conn.dir.as_deref());
        let loaded = load_or_default_config(&state_dir, conn.config.as_deref())?;
        let (base_url, explicit_hub) = match conn
            .hub
            .as_deref()
            .map(str::trim)
            .filter(|raw| !raw.is_empty())
        {
            Some(raw) => (normalize_hub_url(raw)?, true),
            None => (
                format!(
                    "http://{}:{}",
                    probe_connect_host(&loaded.cfg.host),
                    loaded.cfg.port
                ),
                false,
            ),
        };
        let auth = build_hub_auth_manager(
            &base_url,
            conn.key.as_deref(),
            conn.ssh_key.as_deref(),
            &loaded.cfg,
            &state_dir,
        )?;
        let has_local_key = conn
            .key
            .as_deref()
            .map(str::trim)
            .is_some_and(|k| !k.is_empty())
            || !loaded.cfg.key.trim().is_empty();
        if explicit_hub && !has_local_key && !auth.uses_ssh_by_default() {
            return Err(
                "missing gateway key: pass --key or --ssh-key (non-local hubs authenticate via SSH automatically)"
                    .to_string(),
            );
        }
        Ok(Self {
            state_dir,
            cfg: loaded.cfg,
            base_url,
            auth,
            has_local_key,
            explicit_hub,
        })
    }

    async fn request_json(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<&Value>,
    ) -> Result<HubCallOutcome, String> {
        if !self.has_local_key && !self.auth.uses_ssh_by_default() {
            return Ok(HubCallOutcome::OfflineFallback);
        }
        let mut client_builder = reqwest::Client::builder().timeout(Duration::from_secs(10));
        if !url_is_non_local(&self.base_url) {
            client_builder = client_builder.no_proxy();
        }
        let client = client_builder
            .build()
            .map_err(|err| format!("cannot build HTTP client: {err}"))?;
        let mut token = match self.auth.get_token(&client).await {
            Ok(tok) => tok,
            Err(err) => {
                if !self.explicit_hub {
                    return Ok(HubCallOutcome::OfflineFallback);
                }
                return Err(err);
            }
        };
        let url = format!("{}{}", self.base_url, path);
        let method_label = method.as_str().to_string();
        let mut retried_ssh = false;
        loop {
            let mut req = client.request(method.clone(), &url);
            if !token.is_empty() {
                req = req.header("authorization", format!("Bearer {token}"));
            }
            if let Some(payload) = body {
                req = req.header("content-type", "application/json").json(payload);
            }
            match req.send().await {
                Err(err) => {
                    if !self.explicit_hub && err.is_connect() {
                        return Ok(HubCallOutcome::OfflineFallback);
                    }
                    return Err(format!("hub {method_label} {path} failed: {err}"));
                }
                Ok(resp) => {
                    let status = resp.status();
                    let raw = resp.text().await.unwrap_or_default();
                    if status.as_u16() == 401
                        && !retried_ssh
                        && let Ok(refreshed) = self.auth.refresh_via_ssh(&client).await
                    {
                        token = refreshed;
                        retried_ssh = true;
                        continue;
                    }
                    if !status.is_success() {
                        let parsed = serde_json::from_str::<Value>(&raw)
                            .unwrap_or_else(|_| json!({ "raw": raw }));
                        return Err(format!(
                            "hub {method_label} {path} failed ({})",
                            control_http_error(status.as_u16(), &parsed)
                        ));
                    }
                    let value: Value = serde_json::from_str(&raw).map_err(|err| {
                        format!(
                            "hub {method_label} {path} returned invalid JSON: {err} ({})",
                            response_snippet(&raw)
                        )
                    })?;
                    return Ok(HubCallOutcome::Online(value));
                }
            }
        }
    }
}

fn control_http_error(status: u16, body: &Value) -> String {
    let err_code = body
        .get("error")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let message = body
        .get("message")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let detail = match (err_code, message) {
        (Some(code), Some(msg)) if code != msg => format!("{code}: {msg}"),
        (_, Some(msg)) => msg.to_string(),
        (Some(code), None) => code.to_string(),
        (None, None) => {
            if let Some(raw) = body.get("raw").and_then(Value::as_str) {
                response_snippet(raw)
            } else {
                response_snippet(&body.to_string())
            }
        }
    };
    format!("HTTP {status}: {detail}")
}

fn encode_path_segment(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for byte in raw.bytes() {
        let unreserved = byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~');
        if unreserved {
            out.push(char::from(byte));
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

fn is_block_id_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-'
}

fn is_valid_block_id(block_id: &str) -> bool {
    !block_id.is_empty()
        && block_id.len() <= CONTROL_MAX_BLOCK_ID_LEN
        && block_id.bytes().all(is_block_id_byte)
}

fn collect_spill_refs_in_str(text: &str, seen: &mut HashSet<String>, out: &mut Vec<String>) {
    let bytes = text.as_bytes();
    let needle = b"spill-";
    let mut pos = 0usize;
    while pos + needle.len() < bytes.len() {
        let Some(rel) = text[pos..].find("spill-") else {
            break;
        };
        let start = pos + rel;
        let mut end = start + needle.len();
        while end < bytes.len() && is_block_id_byte(bytes[end]) {
            end += 1;
        }
        if end > start + needle.len() {
            let id = &text[start..end];
            if is_valid_block_id(id) && seen.insert(id.to_string()) {
                out.push(id.to_string());
            }
        }
        pos = end.max(start + needle.len());
    }
}

fn collect_spill_refs(value: &Value, seen: &mut HashSet<String>, out: &mut Vec<String>) {
    match value {
        Value::String(text) => collect_spill_refs_in_str(text, seen, out),
        Value::Array(items) => {
            for item in items {
                collect_spill_refs(item, seen, out);
            }
        }
        Value::Object(map) => {
            for val in map.values() {
                collect_spill_refs(val, seen, out);
            }
        }
        _ => {}
    }
}

#[derive(Debug, Clone, Deserialize)]
struct OfflineContextIndexEntry {
    block_id: String,
    #[serde(default)]
    kind: String,
    #[serde(default)]
    scope: Option<String>,
    #[serde(default)]
    label: Option<String>,
    #[serde(default)]
    bytes: usize,
    #[serde(default)]
    rid: String,
}

#[derive(Debug, Clone, Default, Deserialize)]
struct OfflineContextIndexFile {
    #[serde(default)]
    blocks: Vec<OfflineContextIndexEntry>,
}

fn read_offline_context_index(state_dir: &Path, session_id: &str) -> Vec<OfflineContextIndexEntry> {
    let store = ContextStore::new(state_dir, None, None, None);
    let outcome = store.read_context_block_response(session_id, &json!({}));
    if outcome.is_error {
        return Vec::new();
    }
    serde_json::from_str::<OfflineContextIndexFile>(&outcome.text)
        .map(|file| file.blocks)
        .unwrap_or_default()
}

fn offline_merged_templates(
    cfg: &MoltenConfig,
    bindings: &SessionPlaneBindings,
) -> (Vec<ExecutionPlaneSpec>, BTreeSet<String>) {
    let mut by_id: BTreeMap<String, ExecutionPlaneSpec> = BTreeMap::new();
    for spec in &cfg.execution_planes {
        let id = spec.id.trim();
        if !id.is_empty() {
            let mut cloned = spec.clone();
            cloned.id = id.to_string();
            by_id.insert(id.to_string(), cloned);
        }
    }
    let mut dynamic_ids: BTreeSet<String> = BTreeSet::new();
    for spec in bindings.templates() {
        let id = spec.id.trim();
        if !id.is_empty() {
            let mut cloned = spec.clone();
            cloned.id = id.to_string();
            dynamic_ids.insert(id.to_string());
            by_id.insert(id.to_string(), cloned);
        }
    }
    (by_id.into_values().collect(), dynamic_ids)
}

fn offline_merged_workspaces(
    cfg: &MoltenConfig,
    bindings: &SessionPlaneBindings,
) -> (BTreeMap<String, String>, Vec<Value>) {
    let mut combined: BTreeMap<String, (String, &'static str)> = BTreeMap::new();
    for (raw_ws, raw_plane) in cfg.normalized_workspace_planes() {
        let plane = raw_plane.trim();
        if plane.is_empty() {
            continue;
        }
        if let Some(norm) = normalize_workspace_path(&raw_ws) {
            combined.insert(norm, (plane.to_string(), "static"));
        }
    }
    for (raw_ws, raw_plane) in bindings.workspace_bindings() {
        let plane = raw_plane.trim();
        if plane.is_empty() {
            continue;
        }
        if let Some(norm) = normalize_workspace_path(&raw_ws) {
            combined.insert(norm, (plane.to_string(), "dynamic"));
        }
    }
    let mut route_map: BTreeMap<String, String> = BTreeMap::new();
    let mut rows: Vec<Value> = Vec::with_capacity(combined.len());
    for (workspace, (plane, source)) in combined {
        route_map.insert(workspace.clone(), plane.clone());
        rows.push(json!({
            "workspace": workspace,
            "plane": plane,
            "source": source,
        }));
    }
    (route_map, rows)
}

fn offline_effective_default_plane(
    cfg: &MoltenConfig,
    bindings: &SessionPlaneBindings,
) -> Option<String> {
    bindings
        .default_plane()
        .or_else(|| cfg.normalized_default_plane())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn offline_is_known_plane(
    cfg: &MoltenConfig,
    templates: &[ExecutionPlaneSpec],
    state_dir: &Path,
    plane_id: &str,
) -> bool {
    plane_id == "local"
        || templates.iter().any(|spec| spec.id == plane_id)
        || cfg
            .plane_endpoints
            .iter()
            .any(|ep| ep.plane_id.trim() == plane_id)
        || read_offline_dynamic_endpoints(state_dir).contains_key(plane_id)
}

#[derive(Default)]
struct OfflineSessionAggregate {
    session_id: String,
    model: String,
    backend: Option<String>,
    items: usize,
    last_active_at: Option<i64>,
    opening_summary: String,
    client_session_fp: Option<String>,
}

fn apply_offline_branch(agg: &mut OfflineSessionAggregate, branch: &BranchRecord) {
    let replace = match agg.last_active_at {
        None => true,
        Some(prev_at) => branch.at > prev_at || (branch.at == prev_at && branch.items >= agg.items),
    };
    if !replace {
        return;
    }
    agg.model = branch.model.clone();
    agg.backend = branch.backend.clone();
    agg.items = branch.items;
    agg.last_active_at = Some(branch.at);
    if let Some(opening) = branch.opening.as_deref() {
        let line = opening
            .lines()
            .map(str::trim)
            .find(|l| !l.is_empty())
            .unwrap_or("");
        let collapsed = line.split_whitespace().collect::<Vec<_>>().join(" ");
        let summary = if collapsed.chars().count() <= CONTROL_OPENING_SUMMARY_MAX_CHARS {
            collapsed
        } else {
            let clipped: String = collapsed
                .chars()
                .take(CONTROL_OPENING_SUMMARY_MAX_CHARS)
                .collect();
            format!("{}...", clipped.trim_end())
        };
        if !summary.is_empty() {
            agg.opening_summary = summary;
        }
    }
    if let Some(fp) = branch
        .client_session_fp
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        agg.client_session_fp = Some(fp.to_string());
    }
}

fn offline_session_explicit_binding(
    book: &BranchBook,
    bindings: &SessionPlaneBindings,
    sid: &str,
) -> Option<Vec<ExecutionPlaneSpec>> {
    book.plane_binding(sid)
        .map(|binding| binding.execution_planes)
        .filter(|list| !list.is_empty())
        .or_else(|| {
            bindings
                .session_binding(sid)
                .filter(|list| !list.is_empty())
        })
}

fn offline_build_session_value(
    book: &BranchBook,
    bindings: &SessionPlaneBindings,
    agg: &OfflineSessionAggregate,
    ws_map: &BTreeMap<String, String>,
    default_plane: Option<&str>,
    templates: &[ExecutionPlaneSpec],
) -> Value {
    let workspace = book.session_workspace(&agg.session_id);
    let session_bound = offline_session_explicit_binding(book, bindings, &agg.session_id);
    let bound_plane = session_bound
        .as_ref()
        .and_then(|list| list.first())
        .map(|spec| spec.id.clone());
    let (resolved_plane, route_source, matched_workspace) = match resolve_target_plane(
        None,
        None,
        session_bound.as_deref(),
        workspace.as_deref(),
        ws_map,
        default_plane,
        templates,
    ) {
        Ok(resolved) => (
            resolved.plane,
            resolved.source.as_str(),
            resolved.matched_workspace,
        ),
        Err(_) => (None, PlaneRouteSource::ClientFallback.as_str(), None),
    };
    let effective_plane = resolved_plane.map(|spec| spec.id);
    let latest_seq = book.latest_session_seq(&agg.session_id);
    json!({
        "sessionId": agg.session_id,
        "workspace": workspace,
        "boundPlane": bound_plane,
        "effectivePlane": effective_plane,
        "routeSource": route_source,
        "matchedWorkspace": matched_workspace,
        "model": agg.model,
        "backend": agg.backend,
        "items": agg.items,
        "inFlight": false,
        "phase": "idle",
        "latestSeq": latest_seq,
        "activeCalls": json!([]),
        "lastActiveAt": agg.last_active_at,
        "openingSummary": agg.opening_summary,
        "clientSessionFp": agg.client_session_fp,
    })
}

fn offline_build_sessions_list(
    cfg: &MoltenConfig,
    book: &BranchBook,
    bindings: &SessionPlaneBindings,
) -> Vec<Value> {
    let (templates, _) = offline_merged_templates(cfg, bindings);
    let (ws_map, _) = offline_merged_workspaces(cfg, bindings);
    let default_plane = offline_effective_default_plane(cfg, bindings);

    let mut by_id: BTreeMap<String, OfflineSessionAggregate> = BTreeMap::new();
    for branch in book.all() {
        if branch.session_id.trim().is_empty() {
            continue;
        }
        let agg =
            by_id
                .entry(branch.session_id.clone())
                .or_insert_with(|| OfflineSessionAggregate {
                    session_id: branch.session_id.clone(),
                    ..OfflineSessionAggregate::default()
                });
        apply_offline_branch(agg, &branch);
    }
    let mut ordered: Vec<OfflineSessionAggregate> = by_id.into_values().collect();
    ordered.sort_by(|a, b| {
        b.last_active_at
            .unwrap_or(0)
            .cmp(&a.last_active_at.unwrap_or(0))
            .then_with(|| a.session_id.cmp(&b.session_id))
    });
    ordered
        .iter()
        .map(|agg| {
            offline_build_session_value(
                book,
                bindings,
                agg,
                &ws_map,
                default_plane.as_deref(),
                &templates,
            )
        })
        .collect()
}

fn offline_session_aggregate_by_id(book: &BranchBook, sid: &str) -> OfflineSessionAggregate {
    let mut agg = OfflineSessionAggregate {
        session_id: sid.to_string(),
        ..OfflineSessionAggregate::default()
    };
    for branch in book.all() {
        if branch.session_id == sid {
            apply_offline_branch(&mut agg, &branch);
        }
    }
    if agg.client_session_fp.is_none() {
        agg.client_session_fp = book
            .plane_binding(sid)
            .and_then(|binding| binding.client_session_fp)
            .filter(|s| !s.trim().is_empty());
    }
    agg
}

fn read_offline_dynamic_endpoints(state_dir: &Path) -> BTreeMap<String, String> {
    if !state_db_path(state_dir).is_file() {
        return BTreeMap::new();
    }
    let Ok(db) = StateDb::open(state_dir) else {
        return BTreeMap::new();
    };
    let Ok(endpoints) = db.load_fabric_endpoints() else {
        return BTreeMap::new();
    };
    let mut out = BTreeMap::new();
    for (plane_id, spec) in endpoints {
        let id = plane_id.trim();
        let url = spec.mcp_url.trim();
        if !id.is_empty() && !url.is_empty() {
            out.insert(id.to_string(), url.to_string());
        }
    }
    out
}

fn offline_plane_workspace_root(
    params: &Map<String, Value>,
    endpoint_url: Option<&str>,
) -> Option<String> {
    ["workdir", "workspace_root", "workspace", "cwd"]
        .iter()
        .find_map(|key| {
            params
                .get(*key)
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToOwned::to_owned)
        })
        .or_else(|| endpoint_url.and_then(endpoint_workspace_hint))
}

fn offline_build_planes_list(
    cfg: &MoltenConfig,
    bindings: &SessionPlaneBindings,
    state_dir: &Path,
) -> Vec<Value> {
    struct PlaneRow {
        id: String,
        description: String,
        source: &'static str,
        param_keys: Vec<String>,
        params: Map<String, Value>,
    }

    let (templates, dynamic_ids) = offline_merged_templates(cfg, bindings);
    let mut endpoint_urls: BTreeMap<String, String> = read_offline_dynamic_endpoints(state_dir);
    for ep in &cfg.plane_endpoints {
        let id = ep.plane_id.trim();
        let url = ep.mcp_url.trim();
        if !id.is_empty() && !url.is_empty() {
            endpoint_urls.insert(id.to_string(), url.to_string());
        }
    }

    let mut rows: BTreeMap<String, PlaneRow> = BTreeMap::new();
    for spec in templates {
        let source = if dynamic_ids.contains(&spec.id) {
            "dynamic"
        } else {
            "static"
        };
        let mut param_keys: Vec<String> = spec.params.keys().cloned().collect();
        param_keys.sort();
        param_keys.dedup();
        rows.insert(
            spec.id.clone(),
            PlaneRow {
                id: spec.id,
                description: spec.description,
                source,
                param_keys,
                params: spec.params,
            },
        );
    }
    for ep_id in endpoint_urls.keys() {
        rows.entry(ep_id.clone()).or_insert_with(|| PlaneRow {
            id: ep_id.clone(),
            description: String::new(),
            source: "fabric",
            param_keys: Vec::new(),
            params: Map::new(),
        });
    }

    rows.into_values()
        .map(|row| {
            let endpoint_url = endpoint_urls.get(&row.id).cloned();
            let has_endpoint = endpoint_url.is_some();
            let workspace_root = offline_plane_workspace_root(&row.params, endpoint_url.as_deref());
            json!({
                "id": row.id,
                "description": row.description,
                "source": row.source,
                "connected": has_endpoint,
                "workers": 0,
                "hasEndpoint": has_endpoint,
                "paramKeys": row.param_keys,
                "tools": [],
                "harnessState": "cold",
                "inflightCalls": 0,
                "workspaceRoot": workspace_root,
                "endpointUrl": endpoint_url,
            })
        })
        .collect()
}

fn offline_resolve_selector(book: &BranchBook, selector: &str) -> Result<BranchRecord, String> {
    book.resolve_session_selector(selector)
        .map_err(|err| match err {
            SessionSelectorError::InvalidSelector(sel) => {
                format!("invalid session selector: {sel}")
            }
            SessionSelectorError::NotFound(sel) => format!("session not found: {sel}"),
            SessionSelectorError::AmbiguousPrefix { prefix, candidates } => format!(
                "ambiguous session prefix '{prefix}': matches {}",
                candidates.join(", ")
            ),
        })
}

fn offline_state(target: &ControlTarget) -> Value {
    let book = BranchBook::new(&target.state_dir);
    let bindings = SessionPlaneBindings::new(&target.state_dir);
    let sessions = offline_build_sessions_list(&target.cfg, &book, &bindings);
    let planes = offline_build_planes_list(&target.cfg, &bindings, &target.state_dir);
    let (_, workspaces) = offline_merged_workspaces(&target.cfg, &bindings);
    let default_plane = offline_effective_default_plane(&target.cfg, &bindings);
    json!({
        "sessions": sessions,
        "planes": planes,
        "workspaces": workspaces,
        "defaultPlane": default_plane,
        "models": [],
        "offline": true,
    })
}

fn offline_session_list(target: &ControlTarget) -> Value {
    let book = BranchBook::new(&target.state_dir);
    let bindings = SessionPlaneBindings::new(&target.state_dir);
    json!({
        "sessions": offline_build_sessions_list(&target.cfg, &book, &bindings),
        "offline": true,
    })
}

fn offline_session_show(
    target: &ControlTarget,
    selector: &str,
    include_transcript: bool,
) -> Result<Value, String> {
    let book = BranchBook::new(&target.state_dir);
    let bindings = SessionPlaneBindings::new(&target.state_dir);
    let branch = offline_resolve_selector(&book, selector)?;
    let sid = branch.session_id;
    let (templates, _) = offline_merged_templates(&target.cfg, &bindings);
    let (ws_map, _) = offline_merged_workspaces(&target.cfg, &bindings);
    let default_plane = offline_effective_default_plane(&target.cfg, &bindings);
    let agg = offline_session_aggregate_by_id(&book, &sid);
    let mut detail = offline_build_session_value(
        &book,
        &bindings,
        &agg,
        &ws_map,
        default_plane.as_deref(),
        &templates,
    );
    if let Some(obj) = detail.as_object_mut() {
        if include_transcript {
            obj.insert(
                "transcript".to_string(),
                Value::Array(book.session_transcript(&sid)),
            );
        }
        obj.insert("offline".to_string(), Value::Bool(true));
    }
    Ok(detail)
}

fn offline_session_context_list(target: &ControlTarget, selector: &str) -> Result<Value, String> {
    let book = BranchBook::new(&target.state_dir);
    let branch = offline_resolve_selector(&book, selector)?;
    let sid = branch.session_id;
    let mut blocks: Vec<Value> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();

    if let Some(ctx_dir) = context_dir_for(&target.state_dir, &sid) {
        for entry in read_offline_context_index(&target.state_dir, &sid) {
            if !is_valid_block_id(&entry.block_id) || !seen.insert(entry.block_id.clone()) {
                continue;
            }
            let bytes = if entry.bytes > 0 {
                entry.bytes
            } else {
                fs::metadata(ctx_dir.join(format!("{}.txt", entry.block_id)))
                    .map(|m| m.len() as usize)
                    .unwrap_or(0)
            };
            let kind = if entry.kind.trim().is_empty() {
                "system-reminder".to_string()
            } else {
                entry.kind
            };
            let rid = if entry.rid.trim().is_empty() {
                "-".to_string()
            } else {
                entry.rid
            };
            blocks.push(json!({
                "id": entry.block_id,
                "blockId": entry.block_id,
                "kind": kind,
                "scope": entry.scope,
                "label": entry.label,
                "bytes": bytes,
                "rid": rid,
                "source": "context",
            }));
        }

        if let Ok(entries) = fs::read_dir(&ctx_dir) {
            let mut unindexed: Vec<(String, usize)> = Vec::new();
            for ent in entries.flatten() {
                let Ok(ft) = ent.file_type() else {
                    continue;
                };
                if !ft.is_file() {
                    continue;
                }
                let file_name = ent.file_name();
                let Some(name) = file_name.to_str() else {
                    continue;
                };
                if !name.starts_with("cb-") {
                    continue;
                }
                let Some(block_id) = name.strip_suffix(".txt") else {
                    continue;
                };
                if !is_valid_block_id(block_id) || seen.contains(block_id) {
                    continue;
                }
                let bytes = ent.metadata().map(|m| m.len() as usize).unwrap_or(0);
                unindexed.push((block_id.to_string(), bytes));
            }
            unindexed.sort_by(|a, b| a.0.cmp(&b.0));
            for (block_id, bytes) in unindexed {
                if seen.insert(block_id.clone()) {
                    blocks.push(json!({
                        "id": block_id,
                        "blockId": block_id,
                        "kind": "context-block",
                        "scope": Value::Null,
                        "label": Value::Null,
                        "bytes": bytes,
                        "rid": "-",
                        "source": "context",
                    }));
                }
            }
        }
    }

    let transcript = book.session_transcript(&sid);
    let mut spill_seen: HashSet<String> = HashSet::new();
    let mut spill_ids: Vec<String> = Vec::new();
    for msg in &transcript {
        collect_spill_refs(msg, &mut spill_seen, &mut spill_ids);
    }
    let spill_dir = target.state_dir.join("spill");
    for spill_id in spill_ids {
        if seen.contains(&spill_id) {
            continue;
        }
        let path = spill_dir.join(format!("{spill_id}.txt"));
        let Ok(meta) = fs::metadata(&path) else {
            continue;
        };
        if !meta.is_file() {
            continue;
        }
        seen.insert(spill_id.clone());
        blocks.push(json!({
            "id": spill_id,
            "blockId": spill_id,
            "kind": "tool-spill",
            "scope": "spill",
            "label": spill_id,
            "bytes": meta.len() as usize,
            "rid": "-",
            "source": "spill",
        }));
    }

    Ok(json!({
        "sessionId": sid,
        "blocks": blocks,
        "offline": true,
    }))
}

fn offline_session_context_read(
    target: &ControlTarget,
    selector: &str,
    block_id: &str,
    offset: Option<usize>,
    limit: Option<usize>,
) -> Result<Value, String> {
    if !is_valid_block_id(block_id) {
        return Err(format!(
            "invalid block_id '{block_id}': must match ^[A-Za-z0-9_-]+$"
        ));
    }
    let book = BranchBook::new(&target.state_dir);
    let branch = offline_resolve_selector(&book, selector)?;
    let sid = branch.session_id;

    let eff_offset = offset.unwrap_or(0);
    let eff_limit = match limit {
        None => CONTROL_DEFAULT_CONTEXT_LIMIT_BYTES,
        Some(val) if val >= CONTROL_MIN_CONTEXT_LIMIT_BYTES => {
            val.min(CONTROL_MAX_CONTEXT_LIMIT_BYTES)
        }
        Some(val) => {
            return Err(format!(
                "invalid limit {val}: must be an integer >= {CONTROL_MIN_CONTEXT_LIMIT_BYTES}"
            ));
        }
    };

    let mut target_path: Option<PathBuf> = None;
    let mut kind = String::new();
    if let Some(ctx_dir) = context_dir_for(&target.state_dir, &sid) {
        let candidate = ctx_dir.join(format!("{block_id}.txt"));
        if candidate.is_file() {
            target_path = Some(candidate);
            kind = read_offline_context_index(&target.state_dir, &sid)
                .into_iter()
                .find(|entry| entry.block_id == block_id)
                .map(|entry| entry.kind)
                .filter(|k| !k.trim().is_empty())
                .unwrap_or_else(|| {
                    if block_id.starts_with("cb-") {
                        "context-block".to_string()
                    } else {
                        "system-reminder".to_string()
                    }
                });
        }
    }
    if target_path.is_none() && block_id.starts_with("spill-") {
        let transcript = book.session_transcript(&sid);
        let mut spill_seen: HashSet<String> = HashSet::new();
        let mut spill_ids: Vec<String> = Vec::new();
        for msg in &transcript {
            collect_spill_refs(msg, &mut spill_seen, &mut spill_ids);
        }
        if spill_seen.contains(block_id) {
            let candidate = target
                .state_dir
                .join("spill")
                .join(format!("{block_id}.txt"));
            if candidate.is_file() {
                target_path = Some(candidate);
                kind = "tool-spill".to_string();
            }
        }
    }

    let Some(path) = target_path else {
        return Err(format!(
            "context block '{block_id}' not found for session '{sid}'"
        ));
    };
    let buf = fs::read(&path)
        .map_err(|err| format!("failed reading context block '{block_id}': {err}"))?;

    let total = buf.len();
    let mut start = eff_offset.min(total);
    let mut align_fwd = 0usize;
    while start < total && align_fwd < 3 && (buf[start] & 0xc0) == 0x80 {
        start += 1;
        align_fwd += 1;
    }
    let raw_end = start.saturating_add(eff_limit).min(total);
    let end = utf8_safe_end(&buf, start, raw_end);
    let next_offset = (end < total).then_some(end);
    let truncated = end < total;
    let content = String::from_utf8_lossy(&buf[start..end]).into_owned();

    Ok(json!({
        "sessionId": sid,
        "id": block_id,
        "blockId": block_id,
        "kind": kind,
        "offset": start,
        "nextOffset": next_offset,
        "totalBytes": total,
        "truncated": truncated,
        "content": content,
        "offline": true,
    }))
}

fn offline_session_bind(
    target: &ControlTarget,
    selector: &str,
    plane: Option<&str>,
) -> Result<Value, String> {
    let book = BranchBook::new(&target.state_dir);
    let bindings = SessionPlaneBindings::new(&target.state_dir);
    let branch = offline_resolve_selector(&book, selector)?;
    let sid = branch.session_id;
    let (templates, _) = offline_merged_templates(&target.cfg, &bindings);

    match plane {
        None => {
            book.clear_plane_binding(&sid)
                .map_err(|err| format!("failed clearing session plane binding: {err}"))?;
            bindings
                .clear_session_binding(&sid)
                .map_err(|err| format!("failed clearing session plane ledger: {err}"))?;
        }
        Some(plane_id) => {
            if !is_valid_plane_id(plane_id) {
                return Err(format!("invalid execution plane id: {plane_id}"));
            }
            if !offline_is_known_plane(&target.cfg, &templates, &target.state_dir, plane_id) {
                return Err(format!("unknown execution plane: {plane_id}"));
            }
            let spec = templates
                .iter()
                .find(|s| s.id == plane_id)
                .cloned()
                .unwrap_or_else(|| ExecutionPlaneSpec {
                    id: plane_id.to_string(),
                    description: String::new(),
                    params: Map::new(),
                    inject_plane_key: true,
                });
            let agg = offline_session_aggregate_by_id(&book, &sid);
            book.set_plane_binding(
                &sid,
                agg.client_session_fp.as_deref(),
                std::slice::from_ref(&spec),
            )
            .map_err(|err| format!("failed persisting session plane binding: {err}"))?;
            bindings
                .set_session_binding(&sid, std::slice::from_ref(&spec))
                .map_err(|err| format!("failed persisting session plane ledger: {err}"))?;
        }
    }

    let (ws_map, _) = offline_merged_workspaces(&target.cfg, &bindings);
    let default_plane = offline_effective_default_plane(&target.cfg, &bindings);
    let agg = offline_session_aggregate_by_id(&book, &sid);
    let mut detail = offline_build_session_value(
        &book,
        &bindings,
        &agg,
        &ws_map,
        default_plane.as_deref(),
        &templates,
    );
    if let Some(obj) = detail.as_object_mut() {
        obj.insert("rebound".to_string(), Value::Bool(true));
        obj.insert("immediate".to_string(), Value::Bool(false));
        obj.insert("offline".to_string(), Value::Bool(true));
    }
    Ok(detail)
}

fn offline_session_delete(target: &ControlTarget, selector: &str) -> Result<Value, String> {
    let book = BranchBook::new(&target.state_dir);
    let bindings = SessionPlaneBindings::new(&target.state_dir);
    let branch = offline_resolve_selector(&book, selector)?;
    let sid = branch.session_id;
    let context_store = ContextStore::new(&target.state_dir, None, None, None);

    book.clear_plane_binding(&sid)
        .map_err(|err| format!("failed clearing session plane binding: {err}"))?;
    bindings
        .clear_session_binding(&sid)
        .map_err(|err| format!("failed clearing session plane ledger: {err}"))?;
    book.drop_session(&sid);
    book.clear_transcript(&sid);
    context_store.remove_context_dir(&sid);

    Ok(json!({
        "sessionId": sid,
        "deleted": true,
        "offline": true,
    }))
}

fn offline_workspace_list(target: &ControlTarget) -> Value {
    let bindings = SessionPlaneBindings::new(&target.state_dir);
    let (_, workspaces) = offline_merged_workspaces(&target.cfg, &bindings);
    let default_plane = offline_effective_default_plane(&target.cfg, &bindings);
    json!({
        "workspaces": workspaces,
        "defaultPlane": default_plane,
        "offline": true,
    })
}

fn offline_workspace_bind(
    target: &ControlTarget,
    workspace: &str,
    plane: &str,
) -> Result<Value, String> {
    let norm_ws = normalize_workspace_path(workspace).ok_or_else(|| {
        "workspace must be a non-empty path without control characters".to_string()
    })?;
    let plane_trimmed = plane.trim();
    if plane_trimmed.is_empty() || !is_valid_plane_id(plane_trimmed) {
        return Err(format!("invalid execution plane id: {plane_trimmed}"));
    }
    let bindings = SessionPlaneBindings::new(&target.state_dir);
    let (templates, _) = offline_merged_templates(&target.cfg, &bindings);
    if !offline_is_known_plane(&target.cfg, &templates, &target.state_dir, plane_trimmed) {
        return Err(format!("unknown execution plane: {plane_trimmed}"));
    }
    let bound = bindings
        .set_workspace_binding(&norm_ws, plane_trimmed)
        .map_err(|err| format!("failed persisting workspace binding: {err}"))?;
    Ok(json!({
        "workspace": bound.workspace,
        "plane": bound.plane_id,
        "bound": true,
        "refreshedSessions": [],
        "offline": true,
    }))
}

fn offline_workspace_unbind(target: &ControlTarget, workspace: &str) -> Result<Value, String> {
    let norm_ws = normalize_workspace_path(workspace).ok_or_else(|| {
        "workspace must be a non-empty path without control characters".to_string()
    })?;
    let bindings = SessionPlaneBindings::new(&target.state_dir);
    let deleted = bindings
        .clear_workspace_binding(&norm_ws)
        .map_err(|err| format!("failed clearing workspace binding: {err}"))?;
    Ok(json!({
        "workspace": norm_ws,
        "deleted": deleted,
        "refreshedSessions": [],
        "offline": true,
    }))
}

fn offline_plane_list(target: &ControlTarget) -> Value {
    let bindings = SessionPlaneBindings::new(&target.state_dir);
    let planes = offline_build_planes_list(&target.cfg, &bindings, &target.state_dir);
    let default_plane = offline_effective_default_plane(&target.cfg, &bindings);
    json!({
        "planes": planes,
        "defaultPlane": default_plane,
        "offline": true,
    })
}

async fn execute_state(conn: &ControlConnArgs) -> Result<Value, String> {
    let target = ControlTarget::from_conn(conn)?;
    match target
        .request_json(reqwest::Method::GET, "/v1/state", None)
        .await?
    {
        HubCallOutcome::Online(val) => Ok(val),
        HubCallOutcome::OfflineFallback => Ok(offline_state(&target)),
    }
}

async fn execute_session(
    conn: &ControlConnArgs,
    command: &SessionCommands,
) -> Result<Value, String> {
    let target = ControlTarget::from_conn(conn)?;
    match command {
        SessionCommands::List => match target
            .request_json(reqwest::Method::GET, "/v1/sessions", None)
            .await?
        {
            HubCallOutcome::Online(val) => Ok(val),
            HubCallOutcome::OfflineFallback => Ok(offline_session_list(&target)),
        },
        SessionCommands::Show {
            selector,
            transcript,
        } => {
            let path = format!("/v1/sessions/{}", encode_path_segment(selector));
            match target
                .request_json(reqwest::Method::GET, &path, None)
                .await?
            {
                HubCallOutcome::Online(mut detail) => {
                    if *transcript {
                        let resolved_sid = detail
                            .get("sessionId")
                            .and_then(Value::as_str)
                            .unwrap_or(selector);
                        let tr_path = format!(
                            "/v1/sessions/{}/transcript",
                            encode_path_segment(resolved_sid)
                        );
                        match target
                            .request_json(reqwest::Method::GET, &tr_path, None)
                            .await?
                        {
                            HubCallOutcome::Online(tr_doc) => {
                                let messages = tr_doc
                                    .get("messages")
                                    .cloned()
                                    .unwrap_or_else(|| Value::Array(Vec::new()));
                                if let Some(obj) = detail.as_object_mut() {
                                    obj.insert("transcript".to_string(), messages);
                                }
                            }
                            HubCallOutcome::OfflineFallback => {
                                return Err(
                                    "hub became unreachable while fetching session transcript"
                                        .to_string(),
                                );
                            }
                        }
                    }
                    Ok(detail)
                }
                HubCallOutcome::OfflineFallback => {
                    offline_session_show(&target, selector, *transcript)
                }
            }
        }
        SessionCommands::Context {
            selector,
            block_id,
            offset,
            limit,
        } => {
            let enc_sel = encode_path_segment(selector);
            match block_id.as_deref() {
                None => {
                    let path = format!("/v1/sessions/{enc_sel}/context");
                    match target
                        .request_json(reqwest::Method::GET, &path, None)
                        .await?
                    {
                        HubCallOutcome::Online(val) => Ok(val),
                        HubCallOutcome::OfflineFallback => {
                            offline_session_context_list(&target, selector)
                        }
                    }
                }
                Some(bid) => {
                    let mut path = format!(
                        "/v1/sessions/{enc_sel}/context/{}",
                        encode_path_segment(bid)
                    );
                    let mut params: Vec<String> = Vec::new();
                    if let Some(off) = offset {
                        params.push(format!("offset={off}"));
                    }
                    if let Some(lim) = limit {
                        params.push(format!("limit={lim}"));
                    }
                    if !params.is_empty() {
                        path.push('?');
                        path.push_str(&params.join("&"));
                    }
                    match target
                        .request_json(reqwest::Method::GET, &path, None)
                        .await?
                    {
                        HubCallOutcome::Online(val) => Ok(val),
                        HubCallOutcome::OfflineFallback => {
                            offline_session_context_read(&target, selector, bid, *offset, *limit)
                        }
                    }
                }
            }
        }
        SessionCommands::Activate {
            selector,
            plane,
            clear_plane,
        } => {
            let requested_plane = if *clear_plane {
                None
            } else {
                plane
                    .as_deref()
                    .map(str::trim)
                    .filter(|raw| !raw.is_empty())
            };
            let mut body = Map::new();
            body.insert("activate".to_string(), Value::Bool(true));
            if let Some(plane_id) = requested_plane {
                body.insert("plane".to_string(), Value::String(plane_id.to_string()));
            } else if *clear_plane {
                body.insert("plane".to_string(), Value::Null);
            }
            let path = format!("/v1/sessions/{}", encode_path_segment(selector));
            match target
                .request_json(reqwest::Method::PATCH, &path, Some(&Value::Object(body)))
                .await?
            {
                HubCallOutcome::Online(val) => Ok(val),
                HubCallOutcome::OfflineFallback => {
                    let mut detail = if requested_plane.is_some() || *clear_plane {
                        offline_session_bind(&target, selector, requested_plane)?
                    } else {
                        offline_session_show(&target, selector, false)?
                    };
                    if let Some(obj) = detail.as_object_mut() {
                        obj.insert("activated".to_string(), Value::Bool(true));
                        obj.insert("preemptedInFlight".to_string(), Value::Bool(false));
                        obj.insert("clearedPendingSuspend".to_string(), json!(0));
                    }
                    Ok(detail)
                }
            }
        }
        SessionCommands::Bind {
            selector,
            plane,
            clear,
        } => {
            let target_plane = if *clear {
                None
            } else {
                plane
                    .as_deref()
                    .map(str::trim)
                    .filter(|raw| !raw.is_empty())
            };
            let body = match target_plane {
                Some(id) => json!({ "plane": id }),
                None => json!({ "plane": Value::Null }),
            };
            let path = format!("/v1/sessions/{}", encode_path_segment(selector));
            match target
                .request_json(reqwest::Method::PATCH, &path, Some(&body))
                .await?
            {
                HubCallOutcome::Online(val) => Ok(val),
                HubCallOutcome::OfflineFallback => {
                    offline_session_bind(&target, selector, target_plane)
                }
            }
        }
        SessionCommands::Unbind { selector } => {
            let body = json!({ "plane": Value::Null });
            let path = format!("/v1/sessions/{}", encode_path_segment(selector));
            match target
                .request_json(reqwest::Method::PATCH, &path, Some(&body))
                .await?
            {
                HubCallOutcome::Online(val) => Ok(val),
                HubCallOutcome::OfflineFallback => offline_session_bind(&target, selector, None),
            }
        }
        SessionCommands::Delete { selector } => {
            let path = format!("/v1/sessions/{}", encode_path_segment(selector));
            match target
                .request_json(reqwest::Method::DELETE, &path, None)
                .await?
            {
                HubCallOutcome::Online(val) => Ok(val),
                HubCallOutcome::OfflineFallback => offline_session_delete(&target, selector),
            }
        }
    }
}

async fn execute_workspace(
    conn: &ControlConnArgs,
    command: &WorkspaceCommands,
) -> Result<Value, String> {
    let target = ControlTarget::from_conn(conn)?;
    match command {
        WorkspaceCommands::List => match target
            .request_json(reqwest::Method::GET, "/v1/workspaces", None)
            .await?
        {
            HubCallOutcome::Online(val) => Ok(val),
            HubCallOutcome::OfflineFallback => Ok(offline_workspace_list(&target)),
        },
        WorkspaceCommands::Bind { workspace, plane } => {
            let body = json!({ "workspace": workspace, "plane": plane });
            match target
                .request_json(reqwest::Method::PUT, "/v1/workspaces", Some(&body))
                .await?
            {
                HubCallOutcome::Online(val) => Ok(val),
                HubCallOutcome::OfflineFallback => {
                    offline_workspace_bind(&target, workspace, plane)
                }
            }
        }
        WorkspaceCommands::Unbind { workspace } => {
            let body = json!({ "workspace": workspace });
            match target
                .request_json(reqwest::Method::DELETE, "/v1/workspaces", Some(&body))
                .await?
            {
                HubCallOutcome::Online(val) => Ok(val),
                HubCallOutcome::OfflineFallback => offline_workspace_unbind(&target, workspace),
            }
        }
    }
}

async fn execute_plane(conn: &ControlConnArgs, command: &PlaneCommands) -> Result<Value, String> {
    let target = ControlTarget::from_conn(conn)?;
    match command {
        PlaneCommands::List => match target
            .request_json(reqwest::Method::GET, "/v1/planes", None)
            .await?
        {
            HubCallOutcome::Online(val) => Ok(val),
            HubCallOutcome::OfflineFallback => Ok(offline_plane_list(&target)),
        },
    }
}

fn format_last_active(val: Option<&Value>) -> String {
    match val.and_then(Value::as_i64) {
        Some(ms) => format_iso_ms(ms),
        None => "-".to_string(),
    }
}

fn format_session_summary_line(s: &Value) -> String {
    let sid = s.get("sessionId").and_then(Value::as_str).unwrap_or("");
    let short: String = sid.chars().take(12).collect();
    let phase = s.get("phase").and_then(Value::as_str).unwrap_or("idle");
    let latest_seq = s.get("latestSeq").and_then(Value::as_u64).unwrap_or(0);
    let active_calls: Vec<&str> = s
        .get("activeCalls")
        .and_then(Value::as_array)
        .map(|arr| arr.iter().filter_map(Value::as_str).collect())
        .unwrap_or_default();
    let active_suffix = if active_calls.is_empty() {
        String::new()
    } else {
        format!("  active=[{}]", active_calls.join(","))
    };
    let plane = s
        .get("effectivePlane")
        .and_then(Value::as_str)
        .unwrap_or("client-fallback");
    let route = s
        .get("routeSource")
        .and_then(Value::as_str)
        .unwrap_or("unknown");
    let ws = s.get("workspace").and_then(Value::as_str).unwrap_or("-");
    let model = s
        .get("model")
        .and_then(Value::as_str)
        .filter(|m| !m.is_empty())
        .unwrap_or("-");
    let items = s.get("items").and_then(Value::as_u64).unwrap_or(0);
    let last = format_last_active(s.get("lastActiveAt"));
    format!(
        "  {short}  phase={phase}  seq={latest_seq}{active_suffix}  plane={plane} ({route})  workspace={ws}  model={model}  items={items}  last={last}"
    )
}

fn format_plane_line(p: &Value) -> String {
    let id = p.get("id").and_then(Value::as_str).unwrap_or("");
    let source = p.get("source").and_then(Value::as_str).unwrap_or("unknown");
    let connected = p.get("connected").and_then(Value::as_bool).unwrap_or(false);
    let workers = p.get("workers").and_then(Value::as_u64).unwrap_or(0);
    let harness_state = p
        .get("harnessState")
        .and_then(Value::as_str)
        .unwrap_or("cold");
    let inflight = p.get("inflightCalls").and_then(Value::as_u64).unwrap_or(0);
    let workspace = p
        .get("workspaceRoot")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .unwrap_or("-");
    let param_keys: Vec<&str> = p
        .get("paramKeys")
        .and_then(Value::as_array)
        .map(|arr| arr.iter().filter_map(Value::as_str).collect())
        .unwrap_or_default();
    let keys_display = if param_keys.is_empty() {
        "-".to_string()
    } else {
        param_keys.join(",")
    };
    let desc = p
        .get("description")
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or("");
    if desc.is_empty() {
        format!(
            "  {id}  source={source}  connected={connected}  workers={workers}  harnessState={harness_state}  inflight={inflight}  workspace={workspace}  paramKeys={keys_display}"
        )
    } else {
        format!(
            "  {id}  source={source}  connected={connected}  workers={workers}  harnessState={harness_state}  inflight={inflight}  workspace={workspace}  paramKeys={keys_display}  {desc}"
        )
    }
}

fn format_state_human(doc: &Value) -> String {
    let mut lines: Vec<String> = Vec::new();
    let offline = doc.get("offline").and_then(Value::as_bool).unwrap_or(false);
    let default_plane = doc
        .get("defaultPlane")
        .and_then(Value::as_str)
        .unwrap_or("(none)");
    lines.push(format!(
        "Default Plane: {default_plane}{}",
        if offline { " (offline)" } else { "" }
    ));

    let sessions = doc
        .get("sessions")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    lines.push(format!("\nSessions ({}):", sessions.len()));
    for s in sessions {
        lines.push(format_session_summary_line(s));
    }

    let workspaces = doc
        .get("workspaces")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    lines.push(format!("\nWorkspaces ({}):", workspaces.len()));
    for w in workspaces {
        let ws = w.get("workspace").and_then(Value::as_str).unwrap_or("");
        let plane = w.get("plane").and_then(Value::as_str).unwrap_or("");
        let src = w.get("source").and_then(Value::as_str).unwrap_or("unknown");
        lines.push(format!("  {ws} -> {plane} ({src})"));
    }

    let planes = doc
        .get("planes")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    lines.push(format!("\nPlanes ({}):", planes.len()));
    for p in planes {
        lines.push(format_plane_line(p));
    }

    lines.join("\n")
}

fn format_session_human(command: &SessionCommands, doc: &Value) -> String {
    match command {
        SessionCommands::List => {
            let sessions = doc
                .get("sessions")
                .and_then(Value::as_array)
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            let mut lines = vec![format!("Sessions ({}):", sessions.len())];
            for s in sessions {
                lines.push(format_session_summary_line(s));
            }
            lines.join("\n")
        }
        SessionCommands::Show { .. } => {
            let mut lines = vec![
                format!(
                    "sessionId: {}",
                    doc.get("sessionId").and_then(Value::as_str).unwrap_or("")
                ),
                format!(
                    "workspace: {}",
                    doc.get("workspace").and_then(Value::as_str).unwrap_or("-")
                ),
                format!(
                    "boundPlane: {}",
                    doc.get("boundPlane").and_then(Value::as_str).unwrap_or("-")
                ),
                format!(
                    "effectivePlane: {}",
                    doc.get("effectivePlane")
                        .and_then(Value::as_str)
                        .unwrap_or("client-fallback")
                ),
                format!(
                    "routeSource: {}",
                    doc.get("routeSource")
                        .and_then(Value::as_str)
                        .unwrap_or("unknown")
                ),
                format!(
                    "model: {}",
                    doc.get("model")
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                        .unwrap_or("-")
                ),
                format!(
                    "backend: {}",
                    doc.get("backend").and_then(Value::as_str).unwrap_or("-")
                ),
                format!(
                    "items: {}",
                    doc.get("items").and_then(Value::as_u64).unwrap_or(0)
                ),
                format!(
                    "phase: {}",
                    doc.get("phase").and_then(Value::as_str).unwrap_or("idle")
                ),
                format!(
                    "latestSeq: {}",
                    doc.get("latestSeq").and_then(Value::as_u64).unwrap_or(0)
                ),
                format!(
                    "activeCalls: [{}]",
                    doc.get("activeCalls")
                        .and_then(Value::as_array)
                        .map(|arr| {
                            arr.iter()
                                .filter_map(Value::as_str)
                                .collect::<Vec<_>>()
                                .join(", ")
                        })
                        .unwrap_or_default()
                ),
                format!(
                    "lastActiveAt: {}",
                    format_last_active(doc.get("lastActiveAt"))
                ),
            ];
            if let Some(messages) = doc.get("transcript").and_then(Value::as_array) {
                lines.push(format!("\nTranscript ({}):", messages.len()));
                for (idx, msg) in messages.iter().enumerate() {
                    let role = msg.get("role").and_then(Value::as_str).unwrap_or("message");
                    let snippet = match msg.get("content") {
                        Some(Value::String(text)) => response_snippet(text),
                        Some(other) => response_snippet(&other.to_string()),
                        None => String::new(),
                    };
                    lines.push(format!("  [{idx}] {role}: {snippet}"));
                }
            }
            lines.join("\n")
        }
        SessionCommands::Context { block_id: None, .. } => {
            let sid = doc.get("sessionId").and_then(Value::as_str).unwrap_or("");
            let blocks = doc
                .get("blocks")
                .and_then(Value::as_array)
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            let mut lines = vec![format!("Context blocks for {sid} ({}):", blocks.len())];
            for b in blocks {
                let id = b.get("id").and_then(Value::as_str).unwrap_or("");
                let kind = b.get("kind").and_then(Value::as_str).unwrap_or("");
                let source = b.get("source").and_then(Value::as_str).unwrap_or("");
                let bytes = b.get("bytes").and_then(Value::as_u64).unwrap_or(0);
                lines.push(format!(
                    "  {id}  kind={kind}  source={source}  bytes={bytes}"
                ));
            }
            lines.join("\n")
        }
        SessionCommands::Context {
            block_id: Some(_), ..
        } => {
            let sid = doc.get("sessionId").and_then(Value::as_str).unwrap_or("");
            let bid = doc.get("blockId").and_then(Value::as_str).unwrap_or("");
            let off = doc.get("offset").and_then(Value::as_u64).unwrap_or(0);
            let total = doc.get("totalBytes").and_then(Value::as_u64).unwrap_or(0);
            let truncated = doc
                .get("truncated")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let next_off = doc
                .get("nextOffset")
                .and_then(Value::as_u64)
                .map(|n| n.to_string())
                .unwrap_or_else(|| "-".to_string());
            let content = doc.get("content").and_then(Value::as_str).unwrap_or("");
            format!(
                "session={sid} block={bid} offset={off} totalBytes={total} truncated={truncated} nextOffset={next_off}\n{content}"
            )
        }
        SessionCommands::Activate { .. } => {
            let sid = doc.get("sessionId").and_then(Value::as_str).unwrap_or("");
            let preempted = doc
                .get("preemptedInFlight")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let cleared = doc
                .get("clearedPendingSuspend")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            let effective = doc
                .get("effectivePlane")
                .and_then(Value::as_str)
                .unwrap_or("client-fallback");
            format!(
                "session {sid} activated (preemptedInFlight={preempted}, clearedPendingSuspend={cleared}, effectivePlane={effective})"
            )
        }
        SessionCommands::Bind { .. } | SessionCommands::Unbind { .. } => {
            let sid = doc.get("sessionId").and_then(Value::as_str).unwrap_or("");
            let bound = doc.get("boundPlane").and_then(Value::as_str);
            let effective = doc
                .get("effectivePlane")
                .and_then(Value::as_str)
                .unwrap_or("client-fallback");
            let route = doc
                .get("routeSource")
                .and_then(Value::as_str)
                .unwrap_or("unknown");
            match bound {
                Some(plane) => {
                    format!(
                        "session {sid} bound to plane {plane} (effective={effective}, source={route})"
                    )
                }
                None => {
                    format!(
                        "session {sid} plane binding cleared (effective={effective}, source={route})"
                    )
                }
            }
        }
        SessionCommands::Delete { .. } => {
            let sid = doc.get("sessionId").and_then(Value::as_str).unwrap_or("");
            format!("deleted session {sid}")
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ConnectClientKind {
    Qoder,
    Dsh,
    Claude,
}

impl ConnectClientKind {
    fn parse(raw: &str) -> Result<Self, String> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "qoder" | "qodercli" => Ok(Self::Qoder),
            "dsh" | "deepseek-harness" | "deepseek_harness" => Ok(Self::Dsh),
            "claude" | "claude-code" | "claude_code" => Ok(Self::Claude),
            _ => Err(format!(
                "unsupported client `{}` (expected qoder, dsh, or claude)",
                raw.trim()
            )),
        }
    }

    fn id(self) -> &'static str {
        match self {
            Self::Qoder => "qoder",
            Self::Dsh => "dsh",
            Self::Claude => "claude",
        }
    }

    fn default_dir_name(self) -> &'static str {
        match self {
            Self::Qoder => ".qoder",
            Self::Dsh => ".dsh",
            Self::Claude => ".claude",
        }
    }
}

const MOLTEN_ACTIVATE_COMMAND_TEMPLATE: &str = "---\ndescription: Activate this Molten session and take over from other control clients\n---\n\n<molten-activate/>\n$ARGUMENTS\n";

async fn fetch_hub_model_ids(hub_url: &str, api_key: &str) -> Option<Vec<String>> {
    let host = url_host(hub_url);
    let mut builder = reqwest::Client::builder()
        .connect_timeout(Duration::from_millis(500))
        .timeout(Duration::from_millis(1500));
    if is_loopback_host(Some(&host)) {
        builder = builder.no_proxy();
    }
    let client = builder.build().ok()?;
    let mut request = client.get(format!("{hub_url}/v1/models"));
    let key = api_key.trim();
    if !key.is_empty() {
        request = request.header("authorization", format!("Bearer {key}"));
    }
    let response = request.send().await.ok()?;
    if !response.status().is_success() {
        return None;
    }
    let doc: Value = response.json().await.ok()?;
    let items = doc.get("data").and_then(Value::as_array)?;
    let mut ids: Vec<String> = Vec::new();
    for item in items {
        let id = item
            .get("id")
            .and_then(Value::as_str)
            .map(str::trim)
            .unwrap_or("");
        if !id.is_empty() && !ids.iter().any(|seen| seen == id) {
            ids.push(id.to_string());
        }
    }
    Some(ids)
}

fn fallback_connect_models(cfg: &MoltenConfig, client: ConnectClientKind) -> Vec<String> {
    let configured: &[String] = match client {
        ConnectClientKind::Qoder => &cfg.qoder.models,
        ConnectClientKind::Dsh => &cfg.dsh.models,
        ConnectClientKind::Claude => &[],
    };
    let mut models: Vec<String> = Vec::new();
    for raw in configured {
        let id = raw.trim();
        if !id.is_empty() && !models.iter().any(|seen| seen == id) {
            models.push(id.to_string());
        }
    }
    if !models.is_empty() {
        return models;
    }
    match client {
        ConnectClientKind::Qoder => vec![
            "ultimate".to_string(),
            "auto".to_string(),
            "efficient".to_string(),
        ],
        ConnectClientKind::Dsh => vec!["deepseek-flash".to_string(), "deepseek-v4-pro".to_string()],
        ConnectClientKind::Claude => vec!["molten-default".to_string()],
    }
}

fn load_json_object_for_merge(path: &Path) -> Result<Map<String, Value>, String> {
    if !path.exists() {
        return Ok(Map::new());
    }
    let raw = fs::read_to_string(path)
        .map_err(|err| format!("failed reading {}: {err}", path.display()))?;
    if raw.trim().is_empty() {
        return Ok(Map::new());
    }
    let value: Value = serde_json::from_str(&raw)
        .map_err(|err| format!("failed parsing {} as JSON: {err}", path.display()))?;
    match value {
        Value::Object(map) => Ok(map),
        _ => Err(format!("expected a JSON object in {}", path.display())),
    }
}

fn nested_object_entry<'a>(
    root: &'a mut Map<String, Value>,
    key: &str,
    path: &Path,
) -> Result<&'a mut Map<String, Value>, String> {
    let entry = root
        .entry(key.to_string())
        .or_insert_with(|| Value::Object(Map::new()));
    match entry {
        Value::Object(map) => Ok(map),
        _ => Err(format!(
            "expected `{key}` to be a JSON object in {}",
            path.display()
        )),
    }
}

fn write_json_object_0600(path: &Path, doc: &Map<String, Value>) -> Result<(), String> {
    let mut text = serde_json::to_string_pretty(doc)
        .map_err(|err| format!("failed serializing {}: {err}", path.display()))?;
    text.push('\n');
    write_bytes_atomic_0600(path, text.as_bytes())
        .map_err(|err| format!("failed writing {}: {err}", path.display()))
}

fn write_json_object_0600_preserve_parent_mode(
    path: &Path,
    doc: &Map<String, Value>,
) -> Result<(), String> {
    use std::io::Write;
    let mut text = serde_json::to_string_pretty(doc)
        .map_err(|err| format!("failed serializing {}: {err}", path.display()))?;
    text.push('\n');
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
        && !parent.exists()
    {
        fs::create_dir_all(parent)
            .map_err(|err| format!("cannot create parent dir {}: {err}", parent.display()))?;
    }
    let rand_suffix: u32 = rand::Rng::r#gen(&mut rand::thread_rng());
    let file_name = path
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("payload");
    let tmp_path = path.with_file_name(format!(
        "{file_name}.{}.{rand_suffix:08x}.tmp",
        std::process::id()
    ));
    let write_res = (|| -> io::Result<()> {
        let mut f = fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&tmp_path)?;
        set_mode_0600(&tmp_path);
        f.write_all(text.as_bytes())?;
        f.flush()?;
        Ok(())
    })();
    if let Err(err) = write_res {
        let _ = fs::remove_file(&tmp_path);
        return Err(format!("failed writing {}: {err}", path.display()));
    }
    if let Err(err) = fs::rename(&tmp_path, path) {
        let _ = fs::remove_file(&tmp_path);
        return Err(format!("failed replacing {}: {err}", path.display()));
    }
    set_mode_0600(path);
    Ok(())
}

fn resolve_connect_client_dir(
    client: ConnectClientKind,
    explicit: Option<&Path>,
    dsh_home_env: Option<&str>,
) -> PathBuf {
    if let Some(dir) = explicit {
        return dir.to_path_buf();
    }
    if client == ConnectClientKind::Dsh
        && let Some(home) = dsh_home_env.map(str::trim).filter(|raw| !raw.is_empty())
    {
        return PathBuf::from(home);
    }
    home_dir().join(client.default_dir_name())
}

fn resolve_claude_mcp_config_path(target_client_dir: &Path, explicit_client_dir: bool) -> PathBuf {
    if !explicit_client_dir {
        return home_dir().join(".claude.json");
    }
    if target_client_dir.file_name().and_then(|s| s.to_str()) == Some(".claude")
        && let Some(parent) = target_client_dir.parent()
        && !parent.as_os_str().is_empty()
    {
        return parent.join(".claude.json");
    }
    target_client_dir.join(".claude.json")
}

fn is_molten_command(command: &str, exe_str: &str) -> bool {
    command == exe_str
        || Path::new(command)
            .file_name()
            .and_then(|s| s.to_str())
            .is_some_and(|bin| bin == "molten" || bin.eq_ignore_ascii_case("molten.exe"))
}

fn is_legacy_generated_mcp_server(
    name: &str,
    entry: &Value,
    exe_str: &str,
    target_hub: &str,
) -> bool {
    if name == "molten" {
        return false;
    }
    let Some(obj) = entry.as_object() else {
        return false;
    };
    if obj.len() != 2 {
        return false;
    }
    let Some(command) = obj.get("command").and_then(Value::as_str) else {
        return false;
    };
    if !is_molten_command(command, exe_str) {
        return false;
    }
    let Some(args) = obj.get("args").and_then(Value::as_array) else {
        return false;
    };
    let Some(args): Option<Vec<&str>> = args.iter().map(Value::as_str).collect() else {
        return false;
    };
    let has_matching_hub_and_optional_key = |tail: &[&str]| match tail {
        ["--hub", hub] => normalize_hub_url(hub).ok().as_deref() == Some(target_hub),
        ["--hub", hub, "--key", key] => {
            normalize_hub_url(hub).ok().as_deref() == Some(target_hub) && !key.trim().is_empty()
        }
        _ => false,
    };
    match args.as_slice() {
        ["control-mcp", tail @ ..] if name == "molten_control" => {
            has_matching_hub_and_optional_key(tail)
        }
        ["plane-mcp", "--plane", plane_id, tail @ ..]
            if is_valid_plane_id(name) && *plane_id == name =>
        {
            has_matching_hub_and_optional_key(tail)
        }
        _ => false,
    }
}

fn is_generated_unified_mcp_server(entry: &Value, exe_str: &str, target_hub: &str) -> bool {
    let Some(obj) = entry.as_object() else {
        return false;
    };
    if obj.len() != 2 {
        return false;
    }
    let Some(command) = obj.get("command").and_then(Value::as_str) else {
        return false;
    };
    if !is_molten_command(command, exe_str) {
        return false;
    }
    let Some(args) = obj.get("args").and_then(Value::as_array) else {
        return false;
    };
    let Some(args): Option<Vec<&str>> = args.iter().map(Value::as_str).collect() else {
        return false;
    };
    let Some((first, mut rest)) = args.split_first() else {
        return false;
    };
    if *first != "mcp" {
        return false;
    }
    let mut matched_hub = false;
    let mut seen_key = false;
    let mut seen_plane = false;
    let mut seen_session = false;
    let mut seen_dir = false;
    let mut seen_config = false;
    while !rest.is_empty() {
        let [flag, val, tail @ ..] = rest else {
            return false;
        };
        if val.trim().is_empty() {
            return false;
        }
        match *flag {
            "--hub" if !matched_hub => {
                if normalize_hub_url(val).ok().as_deref() != Some(target_hub) {
                    return false;
                }
                matched_hub = true;
            }
            "--key" if !seen_key => seen_key = true,
            "--plane" if !seen_plane => seen_plane = true,
            "--session" if !seen_session => seen_session = true,
            "--dir" if !seen_dir => seen_dir = true,
            "--config" if !seen_config => seen_config = true,
            _ => return false,
        }
        rest = tail;
    }
    matched_hub
}

fn merge_connect_unified_mcp_server(
    doc: &mut Map<String, Value>,
    path: &Path,
    exe_str: &str,
    target_hub: &str,
    unified_mcp_args: &[String],
) -> Result<(), String> {
    let servers = nested_object_entry(doc, "mcpServers", path)?;
    servers.retain(|name, entry| !is_legacy_generated_mcp_server(name, entry, exe_str, target_hub));
    if let Some(existing) = servers.get("molten")
        && !is_generated_unified_mcp_server(existing, exe_str, target_hub)
    {
        eprintln!(
            "warning: preserving custom mcpServers.molten in {}",
            path.display()
        );
        return Ok(());
    }
    servers.insert(
        "molten".to_string(),
        json!({ "command": exe_str, "args": unified_mcp_args }),
    );
    Ok(())
}

fn select_default_connect_model<'a>(models: &'a [String], fallback: &'a str) -> &'a str {
    for preferred in ["auto", "efficient"] {
        if let Some(found) = models
            .iter()
            .find(|model| model.eq_ignore_ascii_case(preferred))
        {
            return found.as_str();
        }
    }
    models.first().map(String::as_str).unwrap_or(fallback)
}

fn render_dsh_cordis_patch_header(provider_v1_url: &str, models: &[String]) -> String {
    let base_url_q = serde_json::to_string(provider_v1_url).unwrap_or_else(|_| "\"\"".to_string());
    let default_model = select_default_connect_model(models, "deepseek-flash");
    let default_model_q =
        serde_json::to_string(default_model).unwrap_or_else(|_| "\"\"".to_string());
    let mut yaml = String::new();
    yaml.push_str("- id: llm-pi-ai\n");
    yaml.push_str("  name: \"@deepseek-ai/dsh-llm-pi-ai\"\n");
    yaml.push_str("  config:\n");
    yaml.push_str("    providers:\n");
    yaml.push_str("      molten:\n");
    yaml.push_str("        displayName: Molten\n");
    yaml.push_str("        api: openai-completions\n");
    yaml.push_str(&format!("        baseURL: {base_url_q}\n"));
    yaml.push_str("        apiKeyEnv: MOLTEN_API_KEY\n");
    yaml.push_str("        models:\n");
    for model_id in models {
        let model_q = serde_json::to_string(model_id).unwrap_or_else(|_| "\"\"".to_string());
        yaml.push_str(&format!("          - id: {model_q}\n"));
        yaml.push_str(&format!("            name: {model_q}\n"));
        yaml.push_str("            contextWindow: 128000\n");
        yaml.push_str("            input: [text]\n");
    }
    yaml.push_str("- id: agent-default-model\n");
    yaml.push_str("  name: \"@deepseek-ai/dsh-agent-default-model\"\n");
    yaml.push_str("  config:\n");
    yaml.push_str("    provider: molten\n");
    yaml.push_str(&format!("    model: {default_model_q}\n"));
    yaml.push_str("- id: auxiliary-model\n");
    yaml.push_str("  name: \"@deepseek-ai/dsh-auxiliary-model\"\n");
    yaml.push_str("  disabled: true\n");
    yaml.push_str("- id: session-title-llm\n");
    yaml.push_str("  name: \"@deepseek-ai/dsh-session-title-first-prompt-llm\"\n");
    yaml.push_str("  disabled: true\n");
    yaml
}

fn render_dsh_cordis_patch_unified(
    provider_v1_url: &str,
    models: &[String],
    exe_str: &str,
    unified_mcp_args: &[String],
) -> String {
    let exe_q = serde_json::to_string(exe_str).unwrap_or_else(|_| "\"\"".to_string());
    let mut yaml = render_dsh_cordis_patch_header(provider_v1_url, models);
    yaml.push_str("- insert:\n");
    yaml.push_str("    - id: molten-mcp\n");
    yaml.push_str("      name: \"@deepseek-ai/dsh-mcp-client\"\n");
    yaml.push_str("      config:\n");
    yaml.push_str("        serverName: molten\n");
    yaml.push_str("        transport: stdio\n");
    yaml.push_str(&format!("        command: {exe_q}\n"));
    yaml.push_str("        args:\n");
    for arg in unified_mcp_args {
        let arg_q = serde_json::to_string(arg).unwrap_or_else(|_| "\"\"".to_string());
        yaml.push_str(&format!("          - {arg_q}\n"));
    }
    yaml
}

fn connect_provider_entry(
    id: &str,
    display_name: &str,
    base_url: &str,
    api_key: &str,
    models: &[String],
) -> Value {
    let default_model = select_default_connect_model(models, "");
    let model_objects: Vec<Value> = models
        .iter()
        .map(|model_id| {
            json!({
                "id": model_id,
                "model": model_id,
                "name": model_id,
                "displayName": model_id,
                "contextWindow": 128000,
                "maxInputTokens": 128000,
                "maxOutputTokens": 16384,
            })
        })
        .collect();
    json!({
        "id": id,
        "displayName": display_name,
        "protocol": "openai",
        "type": "openai-compatible",
        "authType": "bearer",
        "model": default_model,
        "baseUrl": base_url,
        "apiKey": api_key,
        "models": model_objects,
    })
}

fn reject_control_chars(value: &str, label: &str) -> Result<(), String> {
    if value.chars().any(char::is_control) {
        return Err(format!("{label} must not contain control characters"));
    }
    Ok(())
}

fn posix_single_quote(value: &str) -> String {
    if value.is_empty() {
        return "''".to_string();
    }
    if value.chars().all(|ch| {
        ch.is_ascii_alphanumeric()
            || matches!(
                ch,
                '_' | '@' | '%' | '+' | '=' | ':' | ',' | '.' | '/' | '-'
            )
    }) {
        return value.to_string();
    }
    let mut out = String::with_capacity(value.len() + 2);
    out.push('\'');
    for ch in value.chars() {
        if ch == '\'' {
            out.push_str("'\\''");
        } else {
            out.push(ch);
        }
    }
    out.push('\'');
    out
}

async fn execute_connect(args: &ConnectArgs) -> Result<Value, String> {
    let client = ConnectClientKind::parse(&args.client)?;
    let plane = args
        .plane
        .as_deref()
        .map(str::trim)
        .filter(|raw| !raw.is_empty())
        .map(str::to_string);
    if let Some(plane_id) = plane.as_deref()
        && !is_valid_plane_id(plane_id)
    {
        return Err(format!("invalid execution plane id: {plane_id}"));
    }
    let explicit_session: Option<String> = match args.session.as_deref() {
        Some(raw) => {
            let trimmed = raw.trim().to_string();
            if trimmed.is_empty()
                || trimmed.contains('/')
                || trimmed
                    .chars()
                    .any(|ch| ch.is_whitespace() || ch.is_control())
            {
                return Err(format!("invalid --session selector: {raw}"));
            }
            Some(trimmed)
        }
        None => None,
    };

    let state_dir = resolve_dir(args.conn.dir.as_deref());
    let loaded = load_or_default_config(&state_dir, args.conn.config.as_deref())?;
    let mut effective_cfg = loaded.cfg;
    let hub_url = match args
        .conn
        .hub
        .as_deref()
        .map(str::trim)
        .filter(|raw| !raw.is_empty())
    {
        Some(raw) => normalize_hub_url(raw)?,
        None => normalize_hub_url(&format!(
            "http://{}:{}",
            probe_connect_host(&effective_cfg.host),
            effective_cfg.port
        ))?,
    };
    let explicit_key = args
        .conn
        .key
        .as_deref()
        .map(str::trim)
        .filter(|raw| !raw.is_empty());
    let local_loopback = !url_is_non_local(&hub_url);
    let mut api_key = match explicit_key {
        Some(raw) => raw.to_string(),
        None if local_loopback => effective_cfg.key.trim().to_string(),
        None => String::new(),
    };
    if !api_key.is_empty() {
        reject_control_chars(&api_key, "API key")?;
    }

    let scoped_base = if plane.is_none() && explicit_session.is_none() {
        hub_url.clone()
    } else {
        let effective_session = explicit_session.as_deref().unwrap_or("latest");
        match plane.as_deref() {
            Some(plane_id) => format!("{hub_url}/p/{plane_id}/s/{effective_session}"),
            None => format!("{hub_url}/s/{effective_session}"),
        }
    };
    let provider_v1_url = format!("{scoped_base}/v1");
    reject_control_chars(&scoped_base, "base URL")?;
    reject_control_chars(&provider_v1_url, "provider base URL")?;

    // Bootstrap and persist a local gateway key before writing client configs so
    // the first auto-woken hub request does not 401 against an empty apiKey.
    if local_loopback && explicit_key.is_none() && (api_key.is_empty() || api_key == "CHANGE_ME") {
        let (bind_host, bind_port) =
            parse_local_hub_host_port(&hub_url, &effective_cfg.host, effective_cfg.port);
        let (_cfg_path, bootstrapped_cfg) = ensure_autowake_config(
            &state_dir,
            args.conn.config.as_deref(),
            None,
            &bind_host,
            bind_port,
        )?;
        api_key = bootstrapped_cfg.key.trim().to_string();
        effective_cfg = bootstrapped_cfg;
        reject_control_chars(&api_key, "API key")?;
    }

    let probe_key = if api_key == "CHANGE_ME" {
        ""
    } else {
        api_key.as_str()
    };
    let mut models = match fetch_hub_model_ids(&hub_url, probe_key).await {
        Some(ids) if !ids.is_empty() => ids,
        _ => fallback_connect_models(&effective_cfg, client),
    };
    if let Some(plane_id) = plane.as_deref() {
        let suffix = format!("@{plane_id}");
        if !models.iter().any(|model| model.ends_with(&suffix))
            && let Some(first) = models.first().cloned()
        {
            models.push(format!("{first}{suffix}"));
        }
    }

    let exe_path =
        env::current_exe().map_err(|err| format!("cannot resolve current_exe: {err}"))?;
    let exe_str = exe_path.to_string_lossy().into_owned();
    let has_usable_key = !api_key.is_empty() && !api_key.eq_ignore_ascii_case("CHANGE_ME");
    let attach_key = local_loopback && has_usable_key;
    let exported_key = if attach_key { api_key.as_str() } else { "" };

    let mut unified_mcp_args: Vec<String> =
        vec!["mcp".to_string(), "--hub".to_string(), hub_url.clone()];
    if attach_key {
        unified_mcp_args.push("--key".to_string());
        unified_mcp_args.push(api_key.clone());
    }
    if let Some(plane_id) = plane.as_deref() {
        unified_mcp_args.push("--plane".to_string());
        unified_mcp_args.push(plane_id.to_string());
    }
    if let Some(session_id) = explicit_session.as_deref() {
        unified_mcp_args.push("--session".to_string());
        unified_mcp_args.push(session_id.to_string());
    }
    if let Some(dir) = args.conn.dir.as_deref() {
        unified_mcp_args.push("--dir".to_string());
        unified_mcp_args.push(dir.to_string_lossy().into_owned());
    }
    if let Some(cfg_path) = args.conn.config.as_deref() {
        unified_mcp_args.push("--config".to_string());
        unified_mcp_args.push(cfg_path.to_string_lossy().into_owned());
    }

    let dsh_home_env = env::var("DSH_HOME").ok();
    let target_client_dir =
        resolve_connect_client_dir(client, args.client_dir.as_deref(), dsh_home_env.as_deref());
    ensure_dir_0700(&target_client_dir).map_err(|err| {
        format!(
            "cannot initialize client dir {}: {err}",
            target_client_dir.display()
        )
    })?;
    let commands_dir = target_client_dir.join("commands");
    ensure_dir_0700(&commands_dir).map_err(|err| {
        format!(
            "cannot initialize commands dir {}: {err}",
            commands_dir.display()
        )
    })?;

    let settings_path = target_client_dir.join("settings.json");
    let mcp_path = match client {
        ConnectClientKind::Claude => {
            resolve_claude_mcp_config_path(&target_client_dir, args.client_dir.is_some())
        }
        ConnectClientKind::Qoder | ConnectClientKind::Dsh => target_client_dir.join("mcp.json"),
    };
    let activate_path = commands_dir.join("activate.md");
    let env_path = target_client_dir.join("molten.env");
    let patch_path = target_client_dir.join("molten.patch.yml");

    let mut mcp_doc = load_json_object_for_merge(&mcp_path)?;
    merge_connect_unified_mcp_server(
        &mut mcp_doc,
        &mcp_path,
        &exe_str,
        &hub_url,
        &unified_mcp_args,
    )?;
    if client == ConnectClientKind::Claude {
        write_json_object_0600_preserve_parent_mode(&mcp_path, &mcp_doc)?;
    } else {
        write_json_object_0600(&mcp_path, &mcp_doc)?;
    }

    let workspace_mcp_path: Option<PathBuf> = if client == ConnectClientKind::Qoder
        && let Some(workspace_dir) = args
            .workspace
            .as_deref()
            .filter(|path| !path.as_os_str().is_empty())
    {
        fs::create_dir_all(workspace_dir).map_err(|err| {
            format!(
                "cannot initialize workspace dir {}: {err}",
                workspace_dir.display()
            )
        })?;
        let ws_mcp_path = workspace_dir.join(".mcp.json");
        let mut ws_doc = load_json_object_for_merge(&ws_mcp_path)?;
        merge_connect_unified_mcp_server(
            &mut ws_doc,
            &ws_mcp_path,
            &exe_str,
            &hub_url,
            &unified_mcp_args,
        )?;
        write_json_object_0600(&ws_mcp_path, &ws_doc)?;
        Some(ws_mcp_path)
    } else {
        None
    };

    let settings_written = if args.mcp_only {
        false
    } else {
        match client {
            ConnectClientKind::Qoder => {
                let mut doc = load_json_object_for_merge(&settings_path)?;
                {
                    let providers = nested_object_entry(&mut doc, "providers", &settings_path)?;
                    providers.insert(
                        "qoder-custom-molten".to_string(),
                        connect_provider_entry(
                            "qoder-custom-molten",
                            "Molten",
                            &provider_v1_url,
                            exported_key,
                            &models,
                        ),
                    );
                }
                merge_connect_unified_mcp_server(
                    &mut doc,
                    &settings_path,
                    &exe_str,
                    &hub_url,
                    &unified_mcp_args,
                )?;
                write_json_object_0600(&settings_path, &doc)?;
                true
            }
            ConnectClientKind::Dsh => {
                let mut doc = load_json_object_for_merge(&settings_path)?;
                {
                    let providers = nested_object_entry(&mut doc, "providers", &settings_path)?;
                    providers.insert(
                        "molten".to_string(),
                        connect_provider_entry(
                            "molten",
                            "Molten",
                            &provider_v1_url,
                            exported_key,
                            &models,
                        ),
                    );
                }
                write_json_object_0600(&settings_path, &doc)?;
                true
            }
            ConnectClientKind::Claude => {
                let mut doc = load_json_object_for_merge(&settings_path)?;
                {
                    let env_obj = nested_object_entry(&mut doc, "env", &settings_path)?;
                    env_obj.insert(
                        "ANTHROPIC_BASE_URL".to_string(),
                        Value::String(scoped_base.clone()),
                    );
                    env_obj.insert(
                        "ANTHROPIC_API_KEY".to_string(),
                        Value::String(exported_key.to_string()),
                    );
                }
                write_json_object_0600(&settings_path, &doc)?;
                true
            }
        }
    };

    write_bytes_atomic_0600(&activate_path, MOLTEN_ACTIVATE_COMMAND_TEMPLATE.as_bytes())
        .map_err(|err| format!("failed writing {}: {err}", activate_path.display()))?;

    let patch_written = if args.mcp_only {
        false
    } else {
        match client {
            ConnectClientKind::Dsh => {
                let patch = render_dsh_cordis_patch_unified(
                    &provider_v1_url,
                    &models,
                    &exe_str,
                    &unified_mcp_args,
                );
                write_bytes_atomic_0600(&patch_path, patch.as_bytes())
                    .map_err(|err| format!("failed writing {}: {err}", patch_path.display()))?;
                true
            }
            ConnectClientKind::Qoder | ConnectClientKind::Claude => false,
        }
    };

    let env_written = if args.mcp_only {
        false
    } else {
        match client {
            ConnectClientKind::Dsh => {
                let url_q = posix_single_quote(&provider_v1_url);
                let key_q = posix_single_quote(exported_key);
                let content = format!(
                    "export OPENAI_BASE_URL={url_q}\nexport OPENAI_API_KEY={key_q}\nexport MOLTEN_API_KEY={key_q}\n"
                );
                write_bytes_atomic_0600(&env_path, content.as_bytes())
                    .map_err(|err| format!("failed writing {}: {err}", env_path.display()))?;
                true
            }
            ConnectClientKind::Claude => {
                let url_q = posix_single_quote(&scoped_base);
                let key_q = posix_single_quote(exported_key);
                let content = format!(
                    "export ANTHROPIC_BASE_URL={url_q}\nexport ANTHROPIC_API_KEY={key_q}\n"
                );
                write_bytes_atomic_0600(&env_path, content.as_bytes())
                    .map_err(|err| format!("failed writing {}: {err}", env_path.display()))?;
                true
            }
            ConnectClientKind::Qoder => false,
        }
    };

    Ok(json!({
        "client": client.id(),
        "clientDir": target_client_dir.to_string_lossy().into_owned(),
        "hubUrl": hub_url,
        "providerBaseUrl": provider_v1_url,
        "mcpOnly": args.mcp_only,
        "settingsPath": if settings_written {
            Value::String(settings_path.to_string_lossy().into_owned())
        } else {
            Value::Null
        },
        "mcpConfigPath": mcp_path.to_string_lossy().into_owned(),
        "workspaceMcpPath": workspace_mcp_path
            .as_deref()
            .map(|path| Value::String(path.to_string_lossy().into_owned()))
            .unwrap_or(Value::Null),
        "patchPath": if patch_written {
            Value::String(patch_path.to_string_lossy().into_owned())
        } else {
            Value::Null
        },
        "activateCommandPath": activate_path.to_string_lossy().into_owned(),
        "envPath": if env_written {
            Value::String(env_path.to_string_lossy().into_owned())
        } else {
            Value::Null
        },
        "plane": plane.map(Value::String).unwrap_or(Value::Null),
        "models": models,
    }))
}

async fn run_connect_command(args: ConnectArgs) -> Result<ExitCode, String> {
    let doc = execute_connect(&args).await?;
    if args.conn.json {
        print_control_output(true, &doc, |_| String::new());
    } else {
        let mut lines = vec![
            format!("client: {}", doc["client"].as_str().unwrap_or("")),
            format!("clientDir: {}", doc["clientDir"].as_str().unwrap_or("")),
            format!("hubUrl: {}", doc["hubUrl"].as_str().unwrap_or("")),
            format!(
                "providerBaseUrl: {}",
                doc["providerBaseUrl"].as_str().unwrap_or("")
            ),
            format!(
                "models: {}",
                doc["models"]
                    .as_array()
                    .map(|items| {
                        items
                            .iter()
                            .filter_map(Value::as_str)
                            .collect::<Vec<_>>()
                            .join(", ")
                    })
                    .unwrap_or_default()
            ),
        ];
        if doc["mcpOnly"].as_bool() == Some(true) {
            lines.push("mcpOnly: true".to_string());
        }
        if let Some(plane_id) = doc["plane"].as_str() {
            lines.push(format!("plane: {plane_id}"));
        }
        for (key, label) in [
            ("settingsPath", "settingsPath"),
            ("mcpConfigPath", "mcpConfigPath"),
            ("workspaceMcpPath", "workspaceMcpPath"),
            ("patchPath", "patchPath"),
            ("activateCommandPath", "activateCommandPath"),
            ("envPath", "envPath"),
        ] {
            if let Some(path) = doc[key].as_str() {
                lines.push(format!("{label}: {path}"));
            }
        }
        println!("{}", lines.join("\n"));
    }
    Ok(ExitCode::SUCCESS)
}

fn write_molten_config_0600(config_path: &Path, cfg: &MoltenConfig) -> Result<(), String> {
    let is_json = config_path
        .extension()
        .and_then(|s| s.to_str())
        .is_some_and(|e| e.eq_ignore_ascii_case("json"));
    if is_json {
        let mut bytes = serde_json::to_vec_pretty(cfg).map_err(|e| format!("encode JSON: {e}"))?;
        bytes.push(b'\n');
        write_bytes_atomic_0600(config_path, &bytes)
            .map_err(|e| format!("cannot write {}: {e}", config_path.display()))
    } else {
        let serialized = toml::to_string_pretty(cfg).map_err(|e| format!("encode TOML: {e}"))?;
        write_bytes_atomic_0600(config_path, serialized.as_bytes())
            .map_err(|e| format!("cannot write {}: {e}", config_path.display()))
    }
}

fn ensure_up_config(
    cfg_path: &Path,
    upstream: Option<&str>,
    host: Option<&str>,
    port: Option<u16>,
) -> Result<(MoltenConfig, bool), String> {
    if cfg_path.exists() {
        let raw = fs::read_to_string(cfg_path)
            .map_err(|e| format!("cannot read config {}: {e}", cfg_path.display()))?;
        let ext = cfg_path.extension().and_then(|s| s.to_str());
        let mut cfg = MoltenConfig::parse_str(&raw, ext)
            .map_err(|e| format!("failed loading {}: {e}", cfg_path.display()))?;
        let key_missing = cfg.key.trim().is_empty() || cfg.key.trim() == "CHANGE_ME";
        let mut dirty = false;
        let bootstrapped = if key_missing {
            let generated = generate_gateway_key();
            cfg.key = generated;
            cfg.features.distributed_fabric = true;
            cfg.features.multi_plane = true;
            dirty = true;
            true
        } else {
            false
        };
        if let Some(u) = upstream.map(str::trim).filter(|s| !s.is_empty())
            && cfg.upstream != u
        {
            cfg.upstream = u.to_string();
            dirty = true;
        }
        if dirty {
            write_molten_config_0600(cfg_path, &cfg)?;
        }
        cfg.apply_env_overrides();
        return Ok((cfg, bootstrapped));
    }

    let upstream_val = upstream
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("qoder")
        .to_string();
    let mut cfg = MoltenConfig {
        key: generate_gateway_key(),
        upstream: upstream_val,
        features: FeaturesConfig {
            multi_plane: true,
            syscall_interceptors: true,
            vault_redaction: true,
            distributed_fabric: true,
        },
        ..MoltenConfig::default()
    };
    if let Some(h) = host.map(str::trim).filter(|s| !s.is_empty()) {
        cfg.host = h.to_string();
    }
    if let Some(p) = port {
        cfg.port = p;
    }
    write_molten_config_0600(cfg_path, &cfg)?;
    cfg.apply_env_overrides();
    Ok((cfg, true))
}

fn resolve_mobile_hint(mobile: bool, has_qodercli: bool, plane: &str, workspace: &Path) -> String {
    if !mobile {
        return "Run with --mobile to launch qodercli remote-control for phone access.".to_string();
    }
    if has_qodercli {
        format!(
            "qodercli remote-control --directory {} --name molten-{plane}",
            workspace.display()
        )
    } else {
        "qodercli was not found in PATH. Install qodercli (for example: npm install -g @qoder-ai/qodercli), then rerun `molten up --mobile` to enable phone remote control.".to_string()
    }
}

fn collect_wired_files(connect_doc: &Value) -> Vec<String> {
    let mut files = Vec::new();
    for key in [
        "settingsPath",
        "mcpConfigPath",
        "workspaceMcpPath",
        "patchPath",
        "activateCommandPath",
        "envPath",
    ] {
        if let Some(path) = connect_doc.get(key).and_then(Value::as_str) {
            files.push(path.to_string());
        }
    }
    files
}

fn format_up_summary_human(summary: &Value, running: bool) -> String {
    let wired = summary["wiredFiles"]
        .as_array()
        .map(|items| {
            items
                .iter()
                .filter_map(Value::as_str)
                .map(|path| format!("  - {path}"))
                .collect::<Vec<_>>()
                .join("\n")
        })
        .unwrap_or_default();
    let heading = if running {
        "molten is ready"
    } else {
        "molten up dry-run ready"
    };
    let mut lines = vec![
        heading.to_string(),
        format!("hubUrl: {}", summary["hubUrl"].as_str().unwrap_or("")),
        format!("plane: {}", summary["plane"].as_str().unwrap_or("")),
        format!("workspace: {}", summary["workspace"].as_str().unwrap_or("")),
        format!("client: {}", summary["client"].as_str().unwrap_or("")),
        format!(
            "configPath: {}",
            summary["configPath"].as_str().unwrap_or("")
        ),
        format!("wiredFiles:\n{wired}"),
        format!(
            "mobileHint: {}",
            summary["mobileHint"].as_str().unwrap_or("")
        ),
    ];
    if running {
        lines.push("Press Ctrl-C to stop all managed processes.".to_string());
    }
    lines.join("\n")
}

async fn stop_child_gracefully(child: &mut tokio::process::Child) {
    if matches!(child.try_wait(), Ok(Some(_))) {
        return;
    }
    #[cfg(unix)]
    if let Some(pid) = child.id() {
        let _ = tokio::process::Command::new("kill")
            .args(["-TERM", &pid.to_string()])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .await;
        if tokio::time::timeout(Duration::from_secs(3), child.wait())
            .await
            .is_ok()
        {
            return;
        }
    }
    let _ = child.kill().await;
    let _ = child.wait().await;
}

async fn wait_for_hub_ready(
    client: &reqwest::Client,
    hub_url: &str,
    api_key: &str,
    serve_child: &mut tokio::process::Child,
    timeout: Duration,
) -> Result<(), String> {
    let deadline = Instant::now() + timeout;
    let root_url = format!("{hub_url}/");
    let state_url = format!("{hub_url}/v1/state");
    let key = api_key.trim();
    loop {
        if let Some(status) = serve_child
            .try_wait()
            .map_err(|err| format!("failed checking molten serve status: {err}"))?
        {
            return Err(format!("molten serve exited early with status {status}"));
        }
        let root_ok = match client.get(&root_url).send().await {
            Ok(resp) if resp.status().is_success() => {
                resp.json::<Value>().await.is_ok_and(|body| {
                    body.get("ok").and_then(Value::as_bool) == Some(true)
                        && body.get("service").and_then(Value::as_str) == Some("molten")
                })
            }
            _ => false,
        };
        if root_ok {
            let auth_ok = if key.is_empty() {
                true
            } else {
                match client
                    .get(&state_url)
                    .header("authorization", format!("Bearer {key}"))
                    .send()
                    .await
                {
                    Ok(resp) => resp.status().is_success(),
                    Err(_) => false,
                }
            };
            if let Some(status) = serve_child
                .try_wait()
                .map_err(|err| format!("failed checking molten serve status: {err}"))?
            {
                return Err(format!("molten serve exited early with status {status}"));
            }
            if auth_ok {
                return Ok(());
            }
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "timed out waiting for molten hub at {root_url} to report ok: true"
            ));
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn wait_for_plane_worker(
    client: &reqwest::Client,
    hub_url: &str,
    api_key: &str,
    plane: &str,
    serve_child: &mut tokio::process::Child,
    worker_child: &mut tokio::process::Child,
    timeout: Duration,
) -> Result<(), String> {
    let deadline = Instant::now() + timeout;
    let planes_url = format!("{hub_url}/v1/planes");
    loop {
        if let Some(status) = serve_child
            .try_wait()
            .map_err(|err| format!("failed checking molten serve status: {err}"))?
        {
            return Err(format!("molten serve exited early with status {status}"));
        }
        if let Some(status) = worker_child
            .try_wait()
            .map_err(|err| format!("failed checking molten plane-worker status: {err}"))?
        {
            return Err(format!(
                "molten plane-worker exited early with status {status}"
            ));
        }
        let mut req = client.get(&planes_url);
        let key = api_key.trim();
        if !key.is_empty() {
            req = req.header("authorization", format!("Bearer {key}"));
        }
        if let Ok(resp) = req.send().await
            && resp.status().is_success()
            && let Ok(body) = resp.json::<Value>().await
            && body
                .get("planes")
                .and_then(Value::as_array)
                .is_some_and(|planes| {
                    planes.iter().any(|entry| {
                        entry.get("id").and_then(Value::as_str) == Some(plane)
                            && entry.get("workers").and_then(Value::as_u64).unwrap_or(0) > 0
                    })
                })
        {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "timed out waiting for execution plane '{plane}' to appear at {planes_url}"
            ));
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

struct UpExecution {
    summary: Value,
    state_dir: PathBuf,
    cfg_path: PathBuf,
    cfg: MoltenConfig,
    bind_host: String,
    bind_port: u16,
    hub_url: String,
    plane: String,
    workspace: PathBuf,
    qodercli_bin: Option<PathBuf>,
    mobile_hint: String,
}

async fn prepare_up_execution(args: &UpArgs) -> Result<UpExecution, String> {
    let client = ConnectClientKind::parse(&args.client)?;
    let plane = args.plane.trim().to_string();
    if !is_valid_plane_id(&plane) {
        return Err(format!("invalid execution plane id: {plane}"));
    }
    let workspace = fs::canonicalize(&args.workspace).unwrap_or_else(|_| args.workspace.clone());
    let state_dir = resolve_dir(args.dir.as_deref());
    ensure_dir_0700(&state_dir)
        .map_err(|err| format!("cannot initialize state dir {}: {err}", state_dir.display()))?;
    let cfg_path = MoltenConfig::resolve_config_path(&state_dir, args.config.as_deref());
    let (cfg, config_bootstrapped) = ensure_up_config(
        &cfg_path,
        args.upstream.as_deref(),
        args.host.as_deref(),
        args.port,
    )?;

    let bind_host = args
        .host
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| cfg.host.clone());
    let bind_port = args.port.unwrap_or(cfg.port);
    let hub_url = normalize_hub_url(&format!(
        "http://{}:{}",
        probe_connect_host(&bind_host),
        bind_port
    ))?;

    let connect_args = ConnectArgs {
        client: client.id().to_string(),
        conn: ControlConnArgs {
            config: Some(cfg_path.clone()),
            dir: Some(state_dir.clone()),
            hub: Some(hub_url.clone()),
            key: Some(cfg.key.clone()),
            ssh_key: None,
            json: args.json,
        },
        client_dir: args.client_dir.clone(),
        workspace: Some(workspace.clone()),
        plane: None,
        session: None,
        mcp_only: false,
    };
    let connect_doc = execute_connect(&connect_args).await?;
    let wired_files = collect_wired_files(&connect_doc);

    let qodercli_bin = if args.mobile {
        find_executable_in_path("qodercli")
    } else {
        None
    };
    let mobile_hint = resolve_mobile_hint(args.mobile, qodercli_bin.is_some(), &plane, &workspace);
    let summary = json!({
        "hubUrl": hub_url.clone(),
        "providerBaseUrl": connect_doc.get("providerBaseUrl").cloned().unwrap_or_else(|| json!(format!("{}/v1", hub_url.trim_end_matches('/')))),
        "plane": plane.clone(),
        "workspace": workspace.to_string_lossy().into_owned(),
        "client": client.id(),
        "configPath": cfg_path.to_string_lossy().into_owned(),
        "configBootstrapped": config_bootstrapped,
        "wiredFiles": wired_files,
        "mobileHint": mobile_hint.clone(),
        "dryRun": args.dry_run,
    });
    Ok(UpExecution {
        summary,
        state_dir,
        cfg_path,
        cfg,
        bind_host,
        bind_port,
        hub_url,
        plane,
        workspace,
        qodercli_bin,
        mobile_hint,
    })
}

async fn bind_and_verify_up_workspace(
    client: &reqwest::Client,
    hub_url: &str,
    api_key: &str,
    workspace: &Path,
    plane: &str,
) -> Result<String, String> {
    let raw_ws = workspace.to_string_lossy();
    let norm_ws = normalize_workspace_path(&raw_ws)
        .ok_or_else(|| format!("invalid workspace path for plane binding: {raw_ws}"))?;
    let workspaces_url = format!("{hub_url}/v1/workspaces");
    let key = api_key.trim();

    let mut put_req = client
        .put(&workspaces_url)
        .header("content-type", "application/json")
        .json(&json!({ "workspace": norm_ws, "plane": plane }));
    if !key.is_empty() {
        put_req = put_req.header("authorization", format!("Bearer {key}"));
    }
    let put_resp = put_req
        .send()
        .await
        .map_err(|err| format!("failed binding workspace '{norm_ws}' to plane '{plane}': {err}"))?;
    let put_status = put_resp.status().as_u16();
    let put_text = put_resp.text().await.unwrap_or_default();
    let put_body =
        serde_json::from_str::<Value>(&put_text).unwrap_or_else(|_| json!({ "raw": put_text }));
    if !(200..300).contains(&put_status) {
        return Err(format!(
            "failed binding workspace '{norm_ws}' to plane '{plane}' ({})",
            fabric_http_error(put_status, &put_body)
        ));
    }
    if put_body.get("bound").and_then(Value::as_bool) != Some(true)
        || put_body.get("plane").and_then(Value::as_str) != Some(plane)
    {
        return Err(format!(
            "unexpected workspace bind response for '{norm_ws}' -> '{plane}': {put_body}"
        ));
    }

    let mut get_req = client.get(&workspaces_url);
    if !key.is_empty() {
        get_req = get_req.header("authorization", format!("Bearer {key}"));
    }
    let get_resp = get_req
        .send()
        .await
        .map_err(|err| format!("failed verifying workspace routing for '{norm_ws}': {err}"))?;
    let get_status = get_resp.status().as_u16();
    let get_text = get_resp.text().await.unwrap_or_default();
    let get_body =
        serde_json::from_str::<Value>(&get_text).unwrap_or_else(|_| json!({ "raw": get_text }));
    if !(200..300).contains(&get_status) {
        return Err(format!(
            "failed verifying workspace routing for '{norm_ws}' ({})",
            fabric_http_error(get_status, &get_body)
        ));
    }
    let mut route_map: BTreeMap<String, String> = BTreeMap::new();
    let entries = get_body
        .get("workspaces")
        .and_then(Value::as_array)
        .ok_or_else(|| format!("invalid /v1/workspaces response: {get_body}"))?;
    for entry in entries {
        if let (Some(ws), Some(target)) = (
            entry.get("workspace").and_then(Value::as_str),
            entry.get("plane").and_then(Value::as_str),
        ) && let Some(ws_norm) = normalize_workspace_path(ws)
        {
            route_map.insert(ws_norm, target.trim().to_string());
        }
    }
    let default_plane = get_body.get("defaultPlane").and_then(Value::as_str);
    let resolved = resolve_target_plane(
        None,
        None,
        None,
        Some(&norm_ws),
        &route_map,
        default_plane,
        &[],
    )
    .map_err(|err| format!("workspace routing resolution failed for '{norm_ws}': {err}"))?;
    if resolved.source != PlaneRouteSource::WorkspaceBinding
        || resolved.plane.as_ref().map(|spec| spec.id.as_str()) != Some(plane)
        || resolved.matched_workspace.as_deref() != Some(norm_ws.as_str())
    {
        return Err(format!(
            "workspace route verification failed for '{norm_ws}': expected plane '{plane}' via workspace-binding, got plane={:?} source={} matched={:?}",
            resolved.plane.as_ref().map(|spec| spec.id.as_str()),
            resolved.source.as_str(),
            resolved.matched_workspace.as_deref()
        ));
    }
    Ok(norm_ws)
}

async fn run_up_command(args: UpArgs) -> Result<ExitCode, String> {
    let mut prepared = prepare_up_execution(&args).await?;
    if args.dry_run {
        print_control_output(args.json, &prepared.summary, |doc| {
            format_up_summary_human(doc, false)
        });
        return Ok(ExitCode::SUCCESS);
    }

    let exe_path =
        env::current_exe().map_err(|err| format!("cannot resolve current_exe: {err}"))?;
    let mut serve_cmd = tokio::process::Command::new(&exe_path);
    serve_cmd
        .args(["serve", "--config"])
        .arg(&prepared.cfg_path)
        .arg("--dir")
        .arg(&prepared.state_dir)
        .args(["--host", &prepared.bind_host])
        .args(["--port", &prepared.bind_port.to_string()])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .kill_on_drop(true);
    let mut serve_child = serve_cmd
        .spawn()
        .map_err(|err| format!("failed spawning molten serve: {err}"))?;

    let mut client_builder = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(2))
        .timeout(Duration::from_secs(3));
    if !url_is_non_local(&prepared.hub_url) {
        client_builder = client_builder.no_proxy();
    }
    let http_client = match client_builder.build() {
        Ok(client) => client,
        Err(err) => {
            stop_child_gracefully(&mut serve_child).await;
            return Err(format!("cannot build readiness HTTP client: {err}"));
        }
    };

    if let Err(err) = wait_for_hub_ready(
        &http_client,
        &prepared.hub_url,
        &prepared.cfg.key,
        &mut serve_child,
        Duration::from_secs(20),
    )
    .await
    {
        stop_child_gracefully(&mut serve_child).await;
        return Err(err);
    }

    let mut worker_cmd = tokio::process::Command::new(&exe_path);
    worker_cmd
        .args([
            "plane-worker",
            "--hub",
            &prepared.hub_url,
            "--plane",
            &prepared.plane,
        ])
        .args(["--key", &prepared.cfg.key])
        .args(["--harness", args.harness.trim()])
        .arg("--workspace")
        .arg(&prepared.workspace)
        .args(["--idle-timeout-secs", &args.idle_timeout_secs.to_string()])
        .arg("--config")
        .arg(&prepared.cfg_path)
        .arg("--dir")
        .arg(&prepared.state_dir)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .kill_on_drop(true);
    if !args.harness_cmd.is_empty() {
        worker_cmd.arg("--harness-cmd").args(&args.harness_cmd);
    }
    let mut worker_child = match worker_cmd.spawn() {
        Ok(child) => child,
        Err(err) => {
            stop_child_gracefully(&mut serve_child).await;
            return Err(format!("failed spawning molten plane-worker: {err}"));
        }
    };

    if let Err(err) = wait_for_plane_worker(
        &http_client,
        &prepared.hub_url,
        &prepared.cfg.key,
        &prepared.plane,
        &mut serve_child,
        &mut worker_child,
        Duration::from_secs(15),
    )
    .await
    {
        stop_child_gracefully(&mut worker_child).await;
        stop_child_gracefully(&mut serve_child).await;
        return Err(err);
    }

    if let Err(err) = bind_and_verify_up_workspace(
        &http_client,
        &prepared.hub_url,
        &prepared.cfg.key,
        &prepared.workspace,
        &prepared.plane,
    )
    .await
    {
        stop_child_gracefully(&mut worker_child).await;
        stop_child_gracefully(&mut serve_child).await;
        return Err(err);
    }
    if let Some(obj) = prepared.summary.as_object_mut() {
        obj.insert("workspaceBound".to_string(), json!(true));
        obj.insert(
            "workspaceRouteSource".to_string(),
            json!(PlaneRouteSource::WorkspaceBinding.as_str()),
        );
    }

    let mut mobile_child: Option<tokio::process::Child> = None;
    if args.mobile {
        if let Some(qodercli_bin) = prepared.qodercli_bin.as_deref() {
            let mut cmd = tokio::process::Command::new(qodercli_bin);
            cmd.args(["remote-control", "--directory"])
                .arg(&prepared.workspace)
                .args(["--name", &format!("molten-{}", prepared.plane)])
                .stdin(Stdio::null())
                .stdout(if args.json {
                    Stdio::null()
                } else {
                    Stdio::inherit()
                })
                .stderr(Stdio::inherit())
                .kill_on_drop(true);
            match cmd.spawn() {
                Ok(child) => mobile_child = Some(child),
                Err(err) => {
                    eprintln!("warning: failed launching qodercli remote-control: {err}");
                }
            }
        } else {
            eprintln!("{}", prepared.mobile_hint);
        }
    }

    print_control_output(args.json, &prepared.summary, |doc| {
        format_up_summary_human(doc, true)
    });

    let mut exit_result: Result<ExitCode, String> = Ok(ExitCode::SUCCESS);
    tokio::select! {
        _ = wait_for_shutdown_signal() => {}
        status = serve_child.wait() => {
            exit_result = match status {
                Ok(s) => Err(format!("molten serve exited with status {s}")),
                Err(e) => Err(format!("molten serve wait failed: {e}")),
            };
        }
        status = worker_child.wait() => {
            exit_result = match status {
                Ok(s) => Err(format!("molten plane-worker exited with status {s}")),
                Err(e) => Err(format!("molten plane-worker wait failed: {e}")),
            };
        }
    }

    if let Some(child) = mobile_child.as_mut() {
        stop_child_gracefully(child).await;
    }
    stop_child_gracefully(&mut worker_child).await;
    stop_child_gracefully(&mut serve_child).await;
    exit_result
}

fn format_workspace_human(command: &WorkspaceCommands, doc: &Value) -> String {
    match command {
        WorkspaceCommands::List => {
            let default_plane = doc
                .get("defaultPlane")
                .and_then(Value::as_str)
                .unwrap_or("(none)");
            let workspaces = doc
                .get("workspaces")
                .and_then(Value::as_array)
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            let mut lines = vec![
                format!("Default Plane: {default_plane}"),
                format!("Workspaces ({}):", workspaces.len()),
            ];
            for w in workspaces {
                let ws = w.get("workspace").and_then(Value::as_str).unwrap_or("");
                let plane = w.get("plane").and_then(Value::as_str).unwrap_or("");
                let src = w.get("source").and_then(Value::as_str).unwrap_or("unknown");
                lines.push(format!("  {ws} -> {plane} ({src})"));
            }
            lines.join("\n")
        }
        WorkspaceCommands::Bind { .. } => {
            let ws = doc.get("workspace").and_then(Value::as_str).unwrap_or("");
            let plane = doc.get("plane").and_then(Value::as_str).unwrap_or("");
            format!("bound workspace {ws} -> {plane}")
        }
        WorkspaceCommands::Unbind { .. } => {
            let ws = doc.get("workspace").and_then(Value::as_str).unwrap_or("");
            let deleted = doc.get("deleted").and_then(Value::as_bool).unwrap_or(false);
            format!("unbound workspace {ws} (deleted={deleted})")
        }
    }
}

fn format_plane_human(doc: &Value) -> String {
    let default_plane = doc
        .get("defaultPlane")
        .and_then(Value::as_str)
        .unwrap_or("(none)");
    let planes = doc
        .get("planes")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    let mut lines = vec![
        format!("Default Plane: {default_plane}"),
        format!("Planes ({}):", planes.len()),
    ];
    for p in planes {
        lines.push(format_plane_line(p));
    }
    lines.join("\n")
}

fn print_control_output(json_mode: bool, value: &Value, human: impl FnOnce(&Value) -> String) {
    if json_mode {
        println!(
            "{}",
            serde_json::to_string_pretty(value).unwrap_or_else(|_| "{}".to_string())
        );
    } else {
        println!("{}", human(value));
    }
}

async fn cmd_state(args: StateArgs) -> Result<ExitCode, String> {
    let doc = execute_state(&args.conn).await?;
    print_control_output(args.conn.json, &doc, format_state_human);
    Ok(ExitCode::SUCCESS)
}

async fn cmd_session(args: SessionArgs) -> Result<ExitCode, String> {
    let doc = execute_session(&args.conn, &args.command).await?;
    print_control_output(args.conn.json, &doc, |v| {
        format_session_human(&args.command, v)
    });
    Ok(ExitCode::SUCCESS)
}

async fn cmd_workspace(args: WorkspaceArgs) -> Result<ExitCode, String> {
    let doc = execute_workspace(&args.conn, &args.command).await?;
    print_control_output(args.conn.json, &doc, |v| {
        format_workspace_human(&args.command, v)
    });
    Ok(ExitCode::SUCCESS)
}

async fn cmd_plane(args: PlaneArgs) -> Result<ExitCode, String> {
    let doc = execute_plane(&args.conn, &args.command).await?;
    print_control_output(args.conn.json, &doc, format_plane_human);
    Ok(ExitCode::SUCCESS)
}

struct BridgedMcpBackend {
    client: tokio::sync::Mutex<PlaneMcpClient>,
}

impl BridgedMcpBackend {
    fn new(client: PlaneMcpClient) -> Self {
        Self {
            client: tokio::sync::Mutex::new(client),
        }
    }

    async fn shutdown(&self) {
        let mut guard = self.client.lock().await;
        guard.shutdown().await;
    }
}

impl McpServeBackend for BridgedMcpBackend {
    fn list_tools(&self) -> Pin<Box<dyn Future<Output = Result<Vec<Value>, String>> + Send + '_>> {
        Box::pin(async move {
            let mut guard = self.client.lock().await;
            guard.list_tools().await
        })
    }

    fn call_tool(
        &self,
        name: String,
        arguments: Value,
    ) -> Pin<Box<dyn Future<Output = McpServeToolResult> + Send + '_>> {
        Box::pin(async move {
            let mut guard = self.client.lock().await;
            let outcome = dispatch_plane_worker_call(&mut guard, &name, arguments).await;
            McpServeToolResult {
                content: outcome.content,
                is_error: outcome.is_error,
            }
        })
    }
}

async fn cmd_mcp_serve(args: McpServeArgs) -> Result<ExitCode, String> {
    cmd_mcp_serve_until(args, wait_for_shutdown_signal()).await
}

async fn cmd_mcp_serve_until(
    args: McpServeArgs,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<ExitCode, String> {
    let harness_mode = validate_mcp_backend_choice(
        args.mcp_url.as_deref(),
        &args.mcp_stdio,
        args.harness.as_deref(),
        &args.harness_cmd,
    )?;
    let state_dir = resolve_dir(args.dir.as_deref());
    ensure_dir_0700(&state_dir)
        .map_err(|err| format!("cannot initialize state_dir {}: {err}", state_dir.display()))?;
    let loaded = load_or_default_config(&state_dir, args.config.as_deref())?;

    let mut mcp = if let Some(url) = args.mcp_url.as_deref() {
        let trimmed = url.trim();
        if !is_valid_http_mcp_url(trimmed) {
            return Err(format!("invalid --mcp-url: {trimmed}"));
        }
        PlaneMcpClient::Http(HttpMcpClient::new(trimmed.to_string())?)
    } else if harness_mode {
        let kind =
            ColdHarnessKind::parse(args.harness.as_deref().unwrap_or(DEFAULT_COLD_HARNESS_KIND));
        let config = cold_harness_config(
            kind,
            args.workspace.as_deref(),
            &args.harness_cmd,
            args.idle_timeout_secs,
            HARNESS_BOOT_TIMEOUT_SECS,
            HARNESS_CALL_TIMEOUT_SECS,
        );
        PlaneMcpClient::Harness(HarnessMcpExecutor::new(config))
    } else {
        if args.mcp_stdio.is_empty() {
            return Err(
                "either --mcp-stdio <program> [args...], --mcp-url <url>, or --harness <kind> is required"
                    .to_string(),
            );
        }
        if args.mcp_stdio[0].trim().is_empty() {
            return Err("--mcp-stdio program must not be empty".to_string());
        }
        PlaneMcpClient::Stdio(Box::new(StdioMcpClient::new(args.mcp_stdio.clone())))
    };

    if !harness_mode && let Err(err) = mcp.list_tools().await {
        mcp.shutdown().await;
        return Err(format!("failed to list local MCP tools: {err}"));
    }

    let bind_host = args.host.as_deref().unwrap_or("127.0.0.1");
    let bind_port = args.port.unwrap_or(8320);
    let enforce_ssh_always = !is_loopback_host(Some(bind_host))
        || args.require_ssh_auth
        || loaded.cfg.auth.require_ssh_auth;
    let static_key = args
        .key
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .unwrap_or_default();
    if static_key == "CHANGE_ME" {
        return Err("refusing placeholder --key CHANGE_ME; set a strong key".to_string());
    }
    let allow_open_loopback = !enforce_ssh_always && static_key.is_empty();
    let auth_keys_file = args
        .authorized_keys
        .clone()
        .or_else(|| loaded.cfg.auth.authorized_keys_file.clone());
    let ssh_auth = Arc::new(SshAuthVerifier::new(
        state_dir,
        auth_keys_file,
        loaded.cfg.auth.authorized_keys.clone(),
        loaded.cfg.auth.token_ttl_secs,
        enforce_ssh_always,
        static_key.clone(),
    ));
    let backend = Arc::new(BridgedMcpBackend::new(mcp));
    let serve_state = Arc::new(McpServeState {
        path: args.path,
        static_key,
        allow_open_loopback,
        ssh_auth,
        backend: backend.clone(),
    });
    let res = run_mcp_serve(bind_host, bind_port, serve_state, shutdown).await;
    backend.shutdown().await;
    res.map(|_| ExitCode::SUCCESS)
}

async fn cmd_auth(args: AuthArgs) -> Result<ExitCode, String> {
    match args.command {
        AuthCommands::AddKey {
            key,
            label,
            config,
            dir,
            json: as_json,
        } => {
            let state_dir = resolve_dir(dir.as_deref());
            ensure_dir_0700(&state_dir).map_err(|err| {
                format!("cannot initialize state_dir {}: {err}", state_dir.display())
            })?;
            let loaded = load_or_default_config(&state_dir, config.as_deref())?;
            let raw_input = match key.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                Some(v) => v.to_string(),
                None => {
                    let mut stdin_buf = String::new();
                    io::stdin().read_to_string(&mut stdin_buf).map_err(|err| {
                        format!("failed reading SSH public key from stdin: {err}")
                    })?;
                    let trimmed = stdin_buf.trim();
                    if trimmed.is_empty() {
                        return Err(
                            "provide a .pub file path, raw SSH public key string, or pipe it via stdin"
                                .to_string(),
                        );
                    }
                    trimmed.to_string()
                }
            };
            let auth_path = resolve_authorized_keys_path(
                &state_dir,
                loaded.cfg.auth.authorized_keys_file.as_deref(),
            );
            let (entry, inserted) =
                add_authorized_key_to_file(&auth_path, &raw_input, label.as_deref())?;
            if as_json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&json!({
                        "ok": true,
                        "added": inserted,
                        "path": auth_path.display().to_string(),
                        "key": entry,
                    }))
                    .unwrap_or_else(|_| "{}".to_string())
                );
            } else {
                let verb = if inserted { "added" } else { "updated" };
                println!(
                    "{verb} SSH key {} ({}) [{}] -> {}",
                    entry.fingerprint,
                    entry.key_type,
                    if entry.comment.is_empty() {
                        "-"
                    } else {
                        &entry.comment
                    },
                    auth_path.display()
                );
            }
            Ok(ExitCode::SUCCESS)
        }
        AuthCommands::ListKeys {
            config,
            dir,
            json: as_json,
        } => {
            let state_dir = resolve_dir(dir.as_deref());
            let loaded = load_or_default_config(&state_dir, config.as_deref())?;
            let auth_path = resolve_authorized_keys_path(
                &state_dir,
                loaded.cfg.auth.authorized_keys_file.as_deref(),
            );
            let keys = load_authorized_keys(
                &state_dir,
                loaded.cfg.auth.authorized_keys_file.as_deref(),
                &loaded.cfg.auth.authorized_keys,
            );
            if as_json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&json!({
                        "authorizedKeysFile": auth_path.display().to_string(),
                        "count": keys.len(),
                        "keys": keys,
                    }))
                    .unwrap_or_else(|_| "{}".to_string())
                );
            } else if keys.is_empty() {
                println!(
                    "no authorized SSH keys registered ({})",
                    auth_path.display()
                );
            } else {
                for key in &keys {
                    let label = if key.comment.is_empty() {
                        "-"
                    } else {
                        &key.comment
                    };
                    println!(
                        "{}  {:20}  {}  ({})",
                        key.fingerprint, key.key_type, label, key.source
                    );
                }
            }
            Ok(ExitCode::SUCCESS)
        }
        AuthCommands::RemoveKey {
            selector,
            config,
            dir,
            json: as_json,
        } => {
            let state_dir = resolve_dir(dir.as_deref());
            let loaded = load_or_default_config(&state_dir, config.as_deref())?;
            let auth_path = resolve_authorized_keys_path(
                &state_dir,
                loaded.cfg.auth.authorized_keys_file.as_deref(),
            );
            let removed = remove_authorized_key_from_file(&auth_path, &selector)?;
            if as_json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&json!({
                        "ok": true,
                        "path": auth_path.display().to_string(),
                        "removed": removed,
                    }))
                    .unwrap_or_else(|_| "{}".to_string())
                );
            } else {
                for key in &removed {
                    println!(
                        "removed SSH key {} ({}) from {}",
                        key.fingerprint,
                        if key.comment.is_empty() {
                            "-"
                        } else {
                            &key.comment
                        },
                        auth_path.display()
                    );
                }
            }
            Ok(ExitCode::SUCCESS)
        }
        AuthCommands::Login {
            hub,
            ssh_key,
            config,
            dir,
            json: as_json,
        } => {
            let state_dir = resolve_dir(dir.as_deref());
            ensure_dir_0700(&state_dir).map_err(|err| {
                format!("cannot initialize state_dir {}: {err}", state_dir.display())
            })?;
            let loaded = load_or_default_config(&state_dir, config.as_deref())?;
            let hub_url = match hub.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                Some(raw) => normalize_hub_url(raw)?,
                None => format!(
                    "http://{}:{}",
                    probe_connect_host(&loaded.cfg.host),
                    loaded.cfg.port
                ),
            };
            let key_hint = ssh_key
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .or_else(|| loaded.cfg.auth.ssh_key.clone());
            let mgr = SshTokenManager::new(&hub_url, key_hint, None, Some(state_dir), true)?;
            let client = build_url_http_client(&hub_url)?;
            let token_resp = mgr.login_and_cache(&client).await?;
            if as_json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&token_resp).unwrap_or_else(|_| "{}".to_string())
                );
            } else {
                println!("authenticated to {} via SSH", mgr.origin());
                println!("fingerprint : {}", token_resp.fingerprint);
                println!("label       : {}", token_resp.label);
                println!("expires_at  : {}", format_iso_ms(token_resp.expires_at_ms));
                println!("bearer_token: {}", token_resp.token);
            }
            Ok(ExitCode::SUCCESS)
        }
        AuthCommands::Whoami {
            hub,
            ssh_key,
            key,
            config,
            dir,
            json: as_json,
        } => {
            let state_dir = resolve_dir(dir.as_deref());
            let loaded = load_or_default_config(&state_dir, config.as_deref())?;
            let hub_url = match hub.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                Some(raw) => normalize_hub_url(raw)?,
                None => format!(
                    "http://{}:{}",
                    probe_connect_host(&loaded.cfg.host),
                    loaded.cfg.port
                ),
            };
            let auth = build_hub_auth_manager(
                &hub_url,
                key.as_deref(),
                ssh_key.as_deref(),
                &loaded.cfg,
                &state_dir,
            )?;
            let client = build_url_http_client(&hub_url)?;
            let whoami_url = format!("{hub_url}{SSH_WHOAMI_PATH}");
            let mut token = auth.get_token(&client).await?;
            let mut retried = false;
            let (status, raw) = loop {
                let mut req = client.get(&whoami_url).timeout(Duration::from_secs(10));
                if !token.is_empty() {
                    req = req.header("authorization", format!("Bearer {token}"));
                }
                let resp = req
                    .send()
                    .await
                    .map_err(|err| format!("whoami request to {whoami_url} failed: {err}"))?;
                let status = resp.status();
                let raw = resp.text().await.unwrap_or_default();
                if status.as_u16() == 401
                    && !retried
                    && let Ok(refreshed) = auth.refresh_via_ssh(&client).await
                {
                    token = refreshed;
                    retried = true;
                    continue;
                }
                break (status, raw);
            };
            let parsed =
                serde_json::from_str::<Value>(&raw).unwrap_or_else(|_| json!({ "raw": raw }));
            if !status.is_success() {
                return Err(format!(
                    "whoami failed ({})",
                    control_http_error(status.as_u16(), &parsed)
                ));
            }
            if as_json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&parsed).unwrap_or_else(|_| "{}".to_string())
                );
            } else {
                let mode = parsed
                    .get("mode")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown");
                println!("hub  : {hub_url}");
                println!("mode : {mode}");
                if let Some(fp) = parsed.get("fingerprint").and_then(Value::as_str) {
                    println!("key  : {fp}");
                }
                if let Some(label) = parsed.get("label").and_then(Value::as_str) {
                    println!("label: {label}");
                }
                if let Some(exp) = parsed.get("expiresAtMs").and_then(Value::as_i64) {
                    println!("until: {}", format_iso_ms(exp));
                }
            }
            Ok(ExitCode::SUCCESS)
        }
    }
}

fn merge_root_config_dir(
    config: &mut Option<PathBuf>,
    dir: &mut Option<PathBuf>,
    root: &ServeArgs,
) {
    if config.is_none() {
        config.clone_from(&root.config);
    }
    if dir.is_none() {
        dir.clone_from(&root.dir);
    }
}

fn merge_root_opts(cli: Cli) -> (ServeArgs, Option<Commands>) {
    let root_opts = cli.serve_opts;
    let command = cli.command.map(|cmd| match cmd {
        Commands::Serve(mut args) => {
            merge_root_config_dir(&mut args.config, &mut args.dir, &root_opts);
            if args.host.is_none() {
                args.host.clone_from(&root_opts.host);
            }
            if args.port.is_none() {
                args.port = root_opts.port;
            }
            Commands::Serve(args)
        }
        Commands::State(mut args) => {
            args.conn = args.conn.with_root_fallback(&root_opts);
            Commands::State(args)
        }
        Commands::Up(mut args) => {
            merge_root_config_dir(&mut args.config, &mut args.dir, &root_opts);
            if args.host.is_none() {
                args.host.clone_from(&root_opts.host);
            }
            if args.port.is_none() {
                args.port = root_opts.port;
            }
            Commands::Up(args)
        }
        Commands::Connect(mut args) => {
            args.conn = args.conn.with_root_fallback(&root_opts);
            Commands::Connect(args)
        }
        Commands::Session(mut args) => {
            args.conn = args.conn.with_root_fallback(&root_opts);
            Commands::Session(args)
        }
        Commands::Sessions(mut args) => {
            args.conn = args.conn.with_root_fallback(&root_opts);
            Commands::Sessions(args)
        }
        Commands::Workspace(mut args) => {
            args.conn = args.conn.with_root_fallback(&root_opts);
            Commands::Workspace(args)
        }
        Commands::Plane(mut args) => {
            args.conn = args.conn.with_root_fallback(&root_opts);
            Commands::Plane(args)
        }
        Commands::Status(mut args) => {
            merge_root_config_dir(&mut args.config, &mut args.dir, &root_opts);
            Commands::Status(args)
        }
        Commands::Auth(mut args) => {
            match &mut args.command {
                AuthCommands::AddKey { config, dir, .. }
                | AuthCommands::ListKeys { config, dir, .. }
                | AuthCommands::RemoveKey { config, dir, .. }
                | AuthCommands::Login { config, dir, .. }
                | AuthCommands::Whoami { config, dir, .. } => {
                    merge_root_config_dir(config, dir, &root_opts);
                }
            }
            Commands::Auth(args)
        }
        Commands::McpServe(mut args) => {
            merge_root_config_dir(&mut args.config, &mut args.dir, &root_opts);
            if args.host.is_none() {
                args.host.clone_from(&root_opts.host);
            }
            if args.port.is_none() {
                args.port = root_opts.port;
            }
            Commands::McpServe(args)
        }
        Commands::SetKey(mut args) => {
            merge_root_config_dir(&mut args.config, &mut args.dir, &root_opts);
            Commands::SetKey(args)
        }
        Commands::Doctor(mut args) => {
            merge_root_config_dir(&mut args.config, &mut args.dir, &root_opts);
            Commands::Doctor(args)
        }
        Commands::Mcp(mut args) => {
            merge_root_config_dir(&mut args.config, &mut args.dir, &root_opts);
            Commands::Mcp(args)
        }
        Commands::ControlMcp(mut args) => {
            merge_root_config_dir(&mut args.config, &mut args.dir, &root_opts);
            Commands::ControlMcp(args)
        }
        Commands::PlaneMcp(mut args) => {
            merge_root_config_dir(&mut args.config, &mut args.dir, &root_opts);
            Commands::PlaneMcp(args)
        }
        Commands::McpHarness(mut args) => {
            if args.dir.is_none() {
                args.dir.clone_from(&root_opts.dir);
            }
            Commands::McpHarness(args)
        }
        Commands::PlaneWorker(mut args) => {
            merge_root_config_dir(&mut args.config, &mut args.dir, &root_opts);
            Commands::PlaneWorker(args)
        }
        Commands::ReasoningWorker(mut args) => {
            merge_root_config_dir(&mut args.config, &mut args.dir, &root_opts);
            Commands::ReasoningWorker(args)
        }
        other => other,
    });
    (root_opts, command)
}

async fn dispatch_cli(cli: Cli) -> Result<ExitCode, String> {
    let (root_opts, command) = merge_root_opts(cli);
    match command {
        None => cmd_serve(root_opts).await,
        Some(Commands::Serve(args)) => cmd_serve(args).await,
        Some(Commands::State(args)) => cmd_state(args).await,
        Some(Commands::Up(args)) => run_up_command(args).await,
        Some(Commands::Connect(args)) => run_connect_command(args).await,
        Some(Commands::Session(args)) => cmd_session(args).await,
        Some(Commands::Sessions(args)) => {
            let command = args.command.unwrap_or(SessionCommands::List);
            cmd_session(SessionArgs {
                conn: args.conn,
                command,
            })
            .await
        }
        Some(Commands::Workspace(args)) => cmd_workspace(args).await,
        Some(Commands::Plane(args)) => cmd_plane(args).await,
        Some(Commands::Status(args)) => cmd_status(args).await,
        Some(Commands::Auth(args)) => cmd_auth(args).await,
        Some(Commands::McpServe(args)) => cmd_mcp_serve(args).await,
        Some(Commands::SetKey(args)) => cmd_set_key(args),
        Some(Commands::Doctor(args)) => cmd_doctor(args).await,
        Some(Commands::Mcp(args)) => run_mcp_bridge(args).await,
        Some(Commands::ControlMcp(args)) => run_control_mcp(args).await,
        Some(Commands::PlaneMcp(args)) => run_plane_mcp(args).await,
        Some(Commands::McpHarness(args)) => run_mcp_harness(args).await,
        Some(Commands::PlaneWorker(args)) => run_plane_worker(args).await,
        Some(Commands::ReasoningWorker(args)) => run_reasoning_worker(args).await,
        Some(Commands::McpStdio(args)) => run_mcp_stdio(
            args.bridge_url,
            args.token,
            args.log_path,
            args.timeout_ms,
            args.session_id,
        )
        .await
        .map(|()| ExitCode::SUCCESS)
        .map_err(|e| e.to_string()),
        Some(Commands::HookGate(args)) => Ok(cmd_hook_gate(args).await),
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    match dispatch_cli(Cli::parse()).await {
        Ok(code) => code,
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::from(1)
        }
    }
}

#[cfg(test)]
mod wo_04_1_tests {
    use std::net::SocketAddr;

    use clap::CommandFactory;
    use molten_core::history::ExtractedBlock;
    use molten_core::store::RequestLogger;
    use molten_core::tasks::TaskLedger;
    use molten_core::trace::TraceRecorder;
    use molten_mcp::pool::{McpPoolManager, McpPoolManagerConfig};
    use molten_server::{TurnEngine, build_router};
    use tempfile::TempDir;
    use tokio::net::TcpListener;
    use tokio::sync::oneshot;

    use super::*;

    fn sample_plane(id: &str, secret_param_val: &str) -> ExecutionPlaneSpec {
        let mut params = Map::new();
        params.insert("envTag".to_string(), json!(secret_param_val));
        params.insert("token".to_string(), json!("super-secret-plane-token"));
        ExecutionPlaneSpec {
            id: id.to_string(),
            description: format!("Execution plane {id}"),
            params,
            inject_plane_key: true,
        }
    }

    fn sample_branch(sid: &str, model: &str, items: usize, at: i64, opening: &str) -> BranchRecord {
        BranchRecord {
            session_id: sid.to_string(),
            items,
            turn_items: Some(items),
            v: Some(1),
            chain: format!("chain-{sid}"),
            reply: "ok".to_string(),
            usage: None,
            model: model.to_string(),
            backend: Some("acp".to_string()),
            at,
            instructions_fp: None,
            control_plane_fp: None,
            opening: Some(opening.to_string()),
            client_session_fp: Some(format!("fp-{sid}")),
            kept: None,
            deferred_notices: None,
            archived_at: None,
        }
    }

    fn unused_local_port() -> u16 {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
        let port = listener.local_addr().expect("local_addr").port();
        drop(listener);
        port
    }

    fn write_test_config(dir: &Path, port: u16, key: &str) -> PathBuf {
        let cfg_path = dir.join("config.json");
        let cfg_doc = json!({
            "host": "127.0.0.1",
            "port": port,
            "key": key,
            "defaultPlane": "local",
            "workspacePlanes": {
                "/proj/static": "ws_alpha"
            },
            "executionPlanes": [
                {
                    "id": "ws_alpha",
                    "description": "Alpha execution plane",
                    "params": {
                        "envTag": "locked_alpha",
                        "apiSecret": "DO_NOT_LEAK_ALPHA_SECRET"
                    }
                },
                {
                    "id": "gpu_beta",
                    "description": "Beta GPU plane",
                    "params": {
                        "envTag": "locked_beta",
                        "apiSecret": "DO_NOT_LEAK_BETA_SECRET"
                    }
                }
            ]
        });
        fs::write(
            &cfg_path,
            serde_json::to_string_pretty(&cfg_doc).expect("serialize config"),
        )
        .expect("write config.json");
        cfg_path
    }

    #[test]
    fn wo_04_1_clap_parsing_and_global_flags() {
        Cli::command().debug_assert();

        let state_cli = Cli::try_parse_from([
            "molten",
            "state",
            "--json",
            "--config",
            "/tmp/molten.toml",
            "--dir",
            "/tmp/molten-state",
            "--hub",
            "http://127.0.0.1:8318",
            "--key",
            "k1",
        ])
        .expect("parse state");
        match state_cli.command {
            Some(Commands::State(args)) => {
                assert!(args.conn.json);
                assert_eq!(args.conn.config, Some(PathBuf::from("/tmp/molten.toml")));
                assert_eq!(args.conn.dir, Some(PathBuf::from("/tmp/molten-state")));
                assert_eq!(args.conn.hub.as_deref(), Some("http://127.0.0.1:8318"));
                assert_eq!(args.conn.key.as_deref(), Some("k1"));
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let ws_bind_cli = Cli::try_parse_from([
            "molten",
            "workspace",
            "bind",
            "/proj/alpha",
            "ws_alpha",
            "--config",
            "/tmp/cfg.toml",
            "--dir",
            "/tmp/state",
        ])
        .expect("parse workspace bind with trailing flags");
        match ws_bind_cli.command {
            Some(Commands::Workspace(args)) => {
                assert_eq!(args.conn.config, Some(PathBuf::from("/tmp/cfg.toml")));
                assert_eq!(args.conn.dir, Some(PathBuf::from("/tmp/state")));
                match args.command {
                    WorkspaceCommands::Bind { workspace, plane } => {
                        assert_eq!(workspace, "/proj/alpha");
                        assert_eq!(plane, "ws_alpha");
                    }
                    other => panic!("unexpected workspace subcommand: {other:?}"),
                }
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let ws_unbind_cli = Cli::try_parse_from([
            "molten",
            "workspace",
            "--json",
            "unbind",
            "/proj/alpha",
            "--dir",
            "/tmp/state",
        ])
        .expect("parse workspace unbind");
        match ws_unbind_cli.command {
            Some(Commands::Workspace(args)) => {
                assert!(args.conn.json);
                assert_eq!(args.conn.dir, Some(PathBuf::from("/tmp/state")));
                assert!(matches!(
                    args.command,
                    WorkspaceCommands::Unbind { workspace } if workspace == "/proj/alpha"
                ));
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let sess_list =
            Cli::try_parse_from(["molten", "session", "list", "--json"]).expect("session list");
        assert!(matches!(
            sess_list.command,
            Some(Commands::Session(SessionArgs {
                conn: ControlConnArgs { json: true, .. },
                command: SessionCommands::List
            }))
        ));

        let sess_show = Cli::try_parse_from([
            "molten",
            "session",
            "show",
            "latest",
            "--transcript",
            "--json",
        ])
        .expect("session show");
        assert!(matches!(
            sess_show.command,
            Some(Commands::Session(SessionArgs {
                conn: ControlConnArgs { json: true, .. },
                command: SessionCommands::Show {
                    ref selector,
                    transcript: true
                }
            })) if selector == "latest"
        ));

        let sess_ctx = Cli::try_parse_from([
            "molten", "session", "context", "abc12345", "cb-0001", "--offset", "16", "--limit",
            "128", "--json",
        ])
        .expect("session context");
        assert!(matches!(
            sess_ctx.command,
            Some(Commands::Session(SessionArgs {
                conn: ControlConnArgs { json: true, .. },
                command: SessionCommands::Context {
                    ref selector,
                    block_id: Some(ref bid),
                    offset: Some(16),
                    limit: Some(128),
                }
            })) if selector == "abc12345" && bid == "cb-0001"
        ));

        let sess_bind = Cli::try_parse_from(["molten", "session", "bind", "abc12345", "gpu_beta"])
            .expect("session bind");
        assert!(matches!(
            sess_bind.command,
            Some(Commands::Session(SessionArgs {
                command: SessionCommands::Bind {
                    ref selector,
                    plane: Some(ref plane),
                    clear: false,
                },
                ..
            })) if selector == "abc12345" && plane == "gpu_beta"
        ));

        let sess_bind_clear =
            Cli::try_parse_from(["molten", "session", "bind", "abc12345", "--clear"])
                .expect("session bind --clear");
        assert!(matches!(
            sess_bind_clear.command,
            Some(Commands::Session(SessionArgs {
                command: SessionCommands::Bind {
                    ref selector,
                    plane: None,
                    clear: true,
                },
                ..
            })) if selector == "abc12345"
        ));

        let sess_unbind = Cli::try_parse_from(["molten", "session", "unbind", "abc12345"])
            .expect("session unbind");
        assert!(matches!(
            sess_unbind.command,
            Some(Commands::Session(SessionArgs {
                command: SessionCommands::Unbind { ref selector },
                ..
            })) if selector == "abc12345"
        ));

        let sess_del = Cli::try_parse_from(["molten", "session", "delete", "abc12345"])
            .expect("session delete");
        assert!(matches!(
            sess_del.command,
            Some(Commands::Session(SessionArgs {
                command: SessionCommands::Delete { ref selector },
                ..
            })) if selector == "abc12345"
        ));

        let root_flag_cli = Cli::try_parse_from([
            "molten",
            "--config",
            "/tmp/root.toml",
            "--dir",
            "/tmp/root-state",
            "workspace",
            "bind",
            "/proj/alpha",
            "ws_alpha",
        ])
        .expect("parse root flags before subcommand");
        match root_flag_cli.command {
            Some(Commands::Workspace(args)) => {
                let merged = args.conn.with_root_fallback(&root_flag_cli.serve_opts);
                assert_eq!(merged.config, Some(PathBuf::from("/tmp/root.toml")));
                assert_eq!(merged.dir, Some(PathBuf::from("/tmp/root-state")));
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let plane_list =
            Cli::try_parse_from(["molten", "plane", "list", "--json"]).expect("plane list");
        assert!(matches!(
            plane_list.command,
            Some(Commands::Plane(PlaneArgs {
                conn: ControlConnArgs { json: true, .. },
                command: PlaneCommands::List
            }))
        ));
    }

    #[tokio::test]
    async fn wo_04_1_offline_control_lifecycle_and_security() {
        let tmp = TempDir::new().expect("tempdir");
        let dir = tmp.path().to_path_buf();
        let closed_port = unused_local_port();
        let cfg_path = write_test_config(&dir, closed_port, "offline-test-key");

        let conn = ControlConnArgs {
            config: Some(cfg_path),
            dir: Some(dir.clone()),
            hub: None,
            key: None,
            ssh_key: None,
            json: true,
        };

        let book = BranchBook::new(&dir);
        let sid_a = "aaaa1111-1111-1111-1111-111111111111";
        let sid_b = "aaaa2222-2222-2222-2222-222222222222";
        book.put(sample_branch(
            sid_a,
            "gemini-2.5-pro",
            3,
            1_700_000_100_000,
            "First alpha session",
        ));
        book.put(sample_branch(
            sid_b,
            "gemini-2.5-flash",
            5,
            1_700_000_200_000,
            "Latest beta session",
        ));
        book.set_session_workspace(sid_a, "/proj/alpha/crates/sub");
        book.record_transcript(
            sid_a,
            &[
                json!({ "role": "user", "content": "Inspect output spill-deadbeef1234" }),
                json!({ "role": "assistant", "content": "Checked spill-deadbeef1234" }),
            ],
        );

        let context_store = ContextStore::new(&dir, None, None, None);
        let utf8_payload = format!("HEADER_中文_{}", "X".repeat(120));
        let _ = context_store.persist_context_blocks(
            sid_a,
            &[ExtractedBlock {
                block_id: "cb-0001".to_string(),
                kind: "context-block".to_string(),
                scope: Some("user".to_string()),
                label: Some("large-background".to_string()),
                bytes: utf8_payload.len(),
                raw: utf8_payload.clone(),
            }],
            "req-1",
        );
        let spill_dir = dir.join("spill");
        fs::create_dir_all(&spill_dir).expect("create spill dir");
        fs::write(
            spill_dir.join("spill-deadbeef1234.txt"),
            "SPILL_BODY_DATA_0123456789",
        )
        .expect("write spill file");

        let bound_ws = execute_workspace(
            &conn,
            &WorkspaceCommands::Bind {
                workspace: "/proj/alpha/".to_string(),
                plane: "ws_alpha".to_string(),
            },
        )
        .await
        .expect("offline workspace bind");
        assert_eq!(
            bound_ws.get("workspace").and_then(Value::as_str),
            Some("/proj/alpha")
        );
        assert_eq!(
            bound_ws.get("plane").and_then(Value::as_str),
            Some("ws_alpha")
        );
        assert_eq!(bound_ws.get("offline").and_then(Value::as_bool), Some(true));

        let unknown_ws_err = execute_workspace(
            &conn,
            &WorkspaceCommands::Bind {
                workspace: "/proj/nope".to_string(),
                plane: "nonexistent_plane".to_string(),
            },
        )
        .await
        .expect_err("unknown plane must fail");
        assert!(unknown_ws_err.contains("unknown execution plane"));

        let state_doc = execute_state(&conn).await.expect("offline state");
        assert_eq!(
            state_doc.get("offline").and_then(Value::as_bool),
            Some(true)
        );
        assert_eq!(
            state_doc.get("defaultPlane").and_then(Value::as_str),
            Some("local")
        );
        let state_text = serde_json::to_string(&state_doc).expect("serialize state");
        assert!(!state_text.contains("DO_NOT_LEAK_ALPHA_SECRET"));
        assert!(!state_text.contains("DO_NOT_LEAK_BETA_SECRET"));
        assert!(format_state_human(&state_doc).contains("Sessions (2):"));

        let list_doc = execute_session(&conn, &SessionCommands::List)
            .await
            .expect("offline session list");
        let listed = list_doc["sessions"].as_array().expect("sessions array");
        assert_eq!(listed.len(), 2);
        assert_eq!(listed[0]["sessionId"].as_str(), Some(sid_b));
        let alpha_row = listed
            .iter()
            .find(|s| s["sessionId"].as_str() == Some(sid_a))
            .expect("sid_a present");
        assert_eq!(alpha_row["effectivePlane"].as_str(), Some("ws_alpha"));
        assert_eq!(alpha_row["routeSource"].as_str(), Some("workspace-binding"));

        let show_prefix = execute_session(
            &conn,
            &SessionCommands::Show {
                selector: "aaaa1111".to_string(),
                transcript: true,
            },
        )
        .await
        .expect("offline session show by unique prefix");
        assert_eq!(show_prefix["sessionId"].as_str(), Some(sid_a));
        assert_eq!(show_prefix["transcript"].as_array().map(Vec::len), Some(2));

        let show_latest = execute_session(
            &conn,
            &SessionCommands::Show {
                selector: "latest".to_string(),
                transcript: false,
            },
        )
        .await
        .expect("offline session show latest");
        assert_eq!(show_latest["sessionId"].as_str(), Some(sid_b));

        let ambig_err = execute_session(
            &conn,
            &SessionCommands::Show {
                selector: "aaaa".to_string(),
                transcript: false,
            },
        )
        .await
        .expect_err("ambiguous prefix must error");
        assert!(ambig_err.contains("ambiguous session prefix"));

        let ctx_list = execute_session(
            &conn,
            &SessionCommands::Context {
                selector: "aaaa1111".to_string(),
                block_id: None,
                offset: None,
                limit: None,
            },
        )
        .await
        .expect("offline context list");
        let blocks = ctx_list["blocks"].as_array().expect("blocks array");
        assert!(blocks.iter().any(|b| b["id"].as_str() == Some("cb-0001")));
        assert!(
            blocks
                .iter()
                .any(|b| b["id"].as_str() == Some("spill-deadbeef1234"))
        );

        let ctx_slice = execute_session(
            &conn,
            &SessionCommands::Context {
                selector: "aaaa1111".to_string(),
                block_id: Some("cb-0001".to_string()),
                offset: Some(0),
                limit: Some(32),
            },
        )
        .await
        .expect("offline context read");
        assert_eq!(ctx_slice["truncated"].as_bool(), Some(true));
        assert!(
            ctx_slice["content"]
                .as_str()
                .unwrap_or("")
                .starts_with("HEADER_中文_")
        );
        assert!(ctx_slice["nextOffset"].as_u64().is_some());

        let traversal_err = execute_session(
            &conn,
            &SessionCommands::Context {
                selector: "aaaa1111".to_string(),
                block_id: Some("../config.json".to_string()),
                offset: None,
                limit: None,
            },
        )
        .await
        .expect_err("path traversal must be rejected");
        assert!(traversal_err.contains("invalid block_id"));

        let rebound = execute_session(
            &conn,
            &SessionCommands::Bind {
                selector: "aaaa1111".to_string(),
                plane: Some("gpu_beta".to_string()),
                clear: false,
            },
        )
        .await
        .expect("offline session bind");
        assert_eq!(rebound["boundPlane"].as_str(), Some("gpu_beta"));
        assert_eq!(rebound["effectivePlane"].as_str(), Some("gpu_beta"));
        assert_eq!(rebound["routeSource"].as_str(), Some("session-binding"));

        let cleared = execute_session(
            &conn,
            &SessionCommands::Unbind {
                selector: "aaaa1111".to_string(),
            },
        )
        .await
        .expect("offline session unbind");
        assert!(cleared["boundPlane"].is_null());
        assert_eq!(cleared["effectivePlane"].as_str(), Some("ws_alpha"));
        assert_eq!(cleared["routeSource"].as_str(), Some("workspace-binding"));

        let planes_doc = execute_plane(&conn, &PlaneCommands::List)
            .await
            .expect("offline plane list");
        let planes_json = serde_json::to_string(&planes_doc).expect("serialize planes");
        assert!(!planes_json.contains("DO_NOT_LEAK_ALPHA_SECRET"));
        assert!(!planes_json.contains("DO_NOT_LEAK_BETA_SECRET"));
        let planes = planes_doc["planes"].as_array().expect("planes array");
        let alpha_plane = planes
            .iter()
            .find(|p| p["id"].as_str() == Some("ws_alpha"))
            .expect("ws_alpha plane");
        assert_eq!(alpha_plane["paramKeys"], json!(["apiSecret", "envTag"]));

        let deleted = execute_session(
            &conn,
            &SessionCommands::Delete {
                selector: "aaaa1111".to_string(),
            },
        )
        .await
        .expect("offline session delete");
        assert_eq!(deleted["deleted"].as_bool(), Some(true));
        assert!(
            execute_session(
                &conn,
                &SessionCommands::Show {
                    selector: "aaaa1111".to_string(),
                    transcript: false,
                },
            )
            .await
            .is_err()
        );
        assert!(!context_dir_for(&dir, sid_a).expect("ctx dir path").exists());

        let unbound_ws = execute_workspace(
            &conn,
            &WorkspaceCommands::Unbind {
                workspace: "/proj/alpha".to_string(),
            },
        )
        .await
        .expect("offline workspace unbind");
        assert_eq!(unbound_ws["deleted"].as_bool(), Some(true));
    }

    #[tokio::test]
    async fn wo_04_1_online_hub_roundtrip_and_strict_http_errors() {
        let tmp = TempDir::new().expect("tempdir");
        let dir = tmp.path().to_path_buf();

        let cfg = MoltenConfig {
            host: "127.0.0.1".to_string(),
            key: "online-hub-secret".to_string(),
            default_plane: Some("local".to_string()),
            execution_planes: vec![
                sample_plane("ws_alpha", "locked_alpha"),
                sample_plane("gpu_beta", "locked_beta"),
            ],
            ..MoltenConfig::default()
        };

        let logger = Arc::new(RequestLogger::new(&dir));
        let book = Arc::new(BranchBook::new(&dir));
        let sid = "bbbb9999-1111-2222-3333-444444444444";
        book.put(sample_branch(
            sid,
            "gemini-2.5-pro",
            2,
            1_700_000_500_000,
            "Online hub session",
        ));
        book.set_session_workspace(sid, "/proj/alpha/sub");
        book.record_transcript(sid, &[json!({ "role": "user", "content": "Hello hub" })]);

        let task_ledger = Arc::new(TaskLedger::new(&dir));
        let context_store = Arc::new(ContextStore::new(&dir, None, None, None));
        let online_payload = "ONLINE_HUB_BLOCK_PAYLOAD_0123456789ABCDEF";
        let _ = context_store.persist_context_blocks(
            sid,
            &[ExtractedBlock {
                block_id: "cb-online-1".to_string(),
                kind: "context-block".to_string(),
                scope: Some("user".to_string()),
                label: Some("online-ctx".to_string()),
                bytes: online_payload.len(),
                raw: online_payload.to_string(),
            }],
            "req-online",
        );

        let trace_recorder = Arc::new(TraceRecorder::from_acp_config(&cfg.acp, &dir));
        let mcp_pool = McpPoolManager::new(
            McpPoolManagerConfig {
                dir: dir.clone(),
                exe_path: PathBuf::from("molten"),
                max_live_mcp_sessions: 8,
                mcp_ready_wait_ms: 0,
                mcp_ready_retries: 0,
                mcp_shutdown_timeout_ms: 200,
                mcp_notify_timeout_ms: 200,
                compaction_max_block_reads: 4,
                safe_shutdown: true,
            },
            logger.clone(),
            task_ledger.clone(),
            context_store.clone(),
            book.clone(),
        );

        let engine = TurnEngine::new_with_slots(
            cfg.clone(),
            dir.clone(),
            Vec::new(),
            None,
            book,
            task_ledger,
            context_store,
            Some(mcp_pool),
            trace_recorder,
            logger,
        );
        let router = build_router(engine);
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local_addr");
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        tokio::spawn(async move {
            let _ = axum::serve(
                listener,
                router.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .with_graceful_shutdown(async move {
                let _ = shutdown_rx.await;
            })
            .await;
        });

        let cfg_path = write_test_config(&dir, addr.port(), "online-hub-secret");
        let conn = ControlConnArgs {
            config: Some(cfg_path.clone()),
            dir: Some(dir.clone()),
            hub: None,
            key: None,
            ssh_key: None,
            json: true,
        };

        let ws_bound = execute_workspace(
            &conn,
            &WorkspaceCommands::Bind {
                workspace: "/proj/alpha".to_string(),
                plane: "ws_alpha".to_string(),
            },
        )
        .await
        .expect("online workspace bind");
        assert!(ws_bound.get("offline").is_none());
        assert_eq!(ws_bound["bound"].as_bool(), Some(true));
        assert_eq!(ws_bound["plane"].as_str(), Some("ws_alpha"));

        let state_doc = execute_state(&conn).await.expect("online state");
        assert!(state_doc.get("offline").is_none());
        assert!(
            state_doc["sessions"]
                .as_array()
                .expect("sessions")
                .iter()
                .any(|s| s["sessionId"].as_str() == Some(sid)
                    && s["effectivePlane"].as_str() == Some("ws_alpha"))
        );

        let shown = execute_session(
            &conn,
            &SessionCommands::Show {
                selector: "bbbb9999".to_string(),
                transcript: true,
            },
        )
        .await
        .expect("online session show with transcript");
        assert!(shown.get("offline").is_none());
        assert_eq!(shown["sessionId"].as_str(), Some(sid));
        assert_eq!(shown["transcript"].as_array().map(Vec::len), Some(1));

        let ctx_read = execute_session(
            &conn,
            &SessionCommands::Context {
                selector: "bbbb9999".to_string(),
                block_id: Some("cb-online-1".to_string()),
                offset: Some(0),
                limit: Some(64),
            },
        )
        .await
        .expect("online context read");
        assert!(
            ctx_read["content"]
                .as_str()
                .unwrap_or("")
                .contains("ONLINE_HUB_BLOCK_PAYLOAD")
        );

        let rebound = execute_session(
            &conn,
            &SessionCommands::Bind {
                selector: "bbbb9999".to_string(),
                plane: Some("gpu_beta".to_string()),
                clear: false,
            },
        )
        .await
        .expect("online session bind");
        assert!(rebound.get("offline").is_none());
        assert_eq!(rebound["immediate"].as_bool(), Some(true));
        assert_eq!(rebound["effectivePlane"].as_str(), Some("gpu_beta"));

        let unbound_sess = execute_session(
            &conn,
            &SessionCommands::Unbind {
                selector: "bbbb9999".to_string(),
            },
        )
        .await
        .expect("online session unbind");
        assert!(unbound_sess.get("offline").is_none());
        assert!(unbound_sess["boundPlane"].is_null());
        assert_eq!(unbound_sess["effectivePlane"].as_str(), Some("ws_alpha"));

        let planes_online = execute_plane(&conn, &PlaneCommands::List)
            .await
            .expect("online plane list");
        assert!(planes_online.get("offline").is_none());
        assert!(
            planes_online["planes"]
                .as_array()
                .expect("planes")
                .iter()
                .any(|p| p["id"].as_str() == Some("ws_alpha"))
        );

        let bad_auth_conn = ControlConnArgs {
            config: Some(cfg_path.clone()),
            dir: Some(dir.clone()),
            hub: None,
            key: Some("wrong-key".to_string()),
            ssh_key: None,
            json: true,
        };
        let auth_err = execute_state(&bad_auth_conn)
            .await
            .expect_err("401 unauthorized must NEVER fall back to offline mode");
        assert!(
            auth_err.contains("401"),
            "expected HTTP 401 error, got: {auth_err}"
        );

        let bad_plane_err = execute_session(
            &conn,
            &SessionCommands::Bind {
                selector: "bbbb9999".to_string(),
                plane: Some("no_such_plane".to_string()),
                clear: false,
            },
        )
        .await
        .expect_err("400 unknown plane must fail without offline fallback");
        assert!(
            bad_plane_err.contains("400"),
            "expected HTTP 400 error, got: {bad_plane_err}"
        );

        let missing_sess_err = execute_session(
            &conn,
            &SessionCommands::Show {
                selector: "nonexistent-session-id".to_string(),
                transcript: false,
            },
        )
        .await
        .expect_err("404 missing session must fail without offline fallback");
        assert!(
            missing_sess_err.contains("404"),
            "expected HTTP 404 error, got: {missing_sess_err}"
        );

        let ws_unbound = execute_workspace(
            &conn,
            &WorkspaceCommands::Unbind {
                workspace: "/proj/alpha".to_string(),
            },
        )
        .await
        .expect("online workspace unbind");
        assert!(ws_unbound.get("offline").is_none());
        assert_eq!(ws_unbound["deleted"].as_bool(), Some(true));

        let deleted_sess = execute_session(
            &conn,
            &SessionCommands::Delete {
                selector: "bbbb9999".to_string(),
            },
        )
        .await
        .expect("online session delete");
        assert!(deleted_sess.get("offline").is_none());
        assert_eq!(deleted_sess["deleted"].as_bool(), Some(true));

        let explicit_dead_hub = ControlConnArgs {
            config: Some(cfg_path),
            dir: Some(dir),
            hub: Some(format!("http://127.0.0.1:{}", unused_local_port())),
            key: Some("online-hub-secret".to_string()),
            ssh_key: None,
            json: true,
        };
        let dead_err = execute_state(&explicit_dead_hub)
            .await
            .expect_err("explicit --hub connect error must NOT fall back to offline");
        assert!(dead_err.contains("hub GET /v1/state failed"));

        let _ = shutdown_tx.send(());
    }

    #[tokio::test]
    async fn reasoning_mcp_relay_binds_nonzero_port_and_enforces_internal_hook_gate() {
        let client = reqwest::Client::builder()
            .no_proxy()
            .build()
            .expect("reqwest client");
        let auth = Arc::new(
            SshTokenManager::new(
                "http://127.0.0.1:1",
                None,
                Some("test-key".to_string()),
                None,
                false,
            )
            .expect("auth manager"),
        );
        let (relay_port, relay_url, relay_handle) =
            start_reasoning_mcp_relay("http://127.0.0.1:1".to_string(), auth, client.clone())
                .await
                .expect("start reasoning mcp relay");
        assert!(relay_port > 0);
        assert_eq!(
            relay_url,
            format!("http://127.0.0.1:{relay_port}/relay/mcp")
        );

        let hook_url = format!("http://127.0.0.1:{relay_port}/internal/hook");
        let deny_resp: Value = client
            .post(&hook_url)
            .json(&json!({ "toolCall": { "name": "write_to_file", "args": { "Path": "/tmp/x" } } }))
            .send()
            .await
            .expect("deny hook request")
            .json()
            .await
            .expect("deny hook json");
        assert_eq!(deny_resp["decision"], json!("deny"));

        let allow_resp: Value = client
            .post(&hook_url)
            .json(&json!({ "toolCall": { "name": "call_mcp_tool", "args": {} } }))
            .send()
            .await
            .expect("allow hook request")
            .json()
            .await
            .expect("allow hook json");
        assert_eq!(allow_resp["decision"], json!("allow"));

        let bad_resp: Value = client
            .post(&hook_url)
            .body("not-json")
            .send()
            .await
            .expect("malformed hook request")
            .json()
            .await
            .expect("malformed hook json");
        assert_eq!(bad_resp["decision"], json!("deny"));

        relay_handle.abort();
    }

    struct StaticTestMcpBackend;

    impl McpServeBackend for StaticTestMcpBackend {
        fn list_tools(
            &self,
        ) -> Pin<Box<dyn Future<Output = Result<Vec<Value>, String>> + Send + '_>> {
            Box::pin(async {
                Ok(vec![json!({
                    "name": "remote_ping",
                    "description": "Echo payload over standard MCP",
                    "inputSchema": {
                        "type": "object",
                        "properties": { "msg": { "type": "string" } }
                    }
                })])
            })
        }

        fn call_tool(
            &self,
            name: String,
            arguments: Value,
        ) -> Pin<Box<dyn Future<Output = McpServeToolResult> + Send + '_>> {
            Box::pin(async move {
                let msg = arguments.get("msg").and_then(Value::as_str).unwrap_or("ok");
                McpServeToolResult {
                    content: vec![json!({ "type": "text", "text": format!("{name}:{msg}") })],
                    is_error: false,
                }
            })
        }
    }

    #[tokio::test]
    async fn non_local_ssh_auth_enforced_across_hub_and_standard_mcp_serve() {
        use std::net::SocketAddr;
        use std::process::Command;

        use molten_core::planes::PlaneEndpointSpec;
        use molten_core::ssh_auth::{AUTHORIZED_KEYS_FILENAME, authenticate_via_ssh};
        use molten_core::store::RequestLogger;
        use molten_core::tasks::TaskLedger;
        use molten_core::trace::TraceRecorder;
        use molten_mcp::fabric::ExecutionFabricRegistry;
        use molten_server::{TurnEngine, build_router, mcp_serve_router};
        use tokio::net::TcpListener;
        use tokio::sync::oneshot;

        let tmp = tempfile::tempdir().expect("tempdir");
        let dir = tmp.path().to_path_buf();
        let priv_key = dir.join("id_ed25519");
        let pub_key = dir.join("id_ed25519.pub");
        let status = Command::new("ssh-keygen")
            .args(["-t", "ed25519", "-N", "", "-C", "test-node@molten", "-f"])
            .arg(&priv_key)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .expect("spawn ssh-keygen");
        assert!(status.success());

        let auth_keys_path = dir.join(AUTHORIZED_KEYS_FILENAME);
        add_authorized_key_to_file(
            &auth_keys_path,
            pub_key.to_str().unwrap(),
            Some("test-node"),
        )
        .expect("register pubkey");

        // 1. Start a Hub with require_ssh_auth = true (simulating non-local/HTTPS-proxy deployment).
        let mut cfg = MoltenConfig {
            host: "127.0.0.1".to_string(),
            key: "local-static-key-only".to_string(),
            ..Default::default()
        };
        cfg.auth.require_ssh_auth = true;
        cfg.features.multi_plane = true;
        cfg.features.distributed_fabric = true;

        let book = Arc::new(BranchBook::new(&dir));
        let task_ledger = Arc::new(TaskLedger::new(&dir));
        let context_store = Arc::new(ContextStore::new(&dir, None, None, None));
        let trace_recorder = Arc::new(TraceRecorder::from_acp_config(&cfg.acp, &dir));
        let logger = Arc::new(RequestLogger::new(&dir));
        let engine = TurnEngine::new_with_slots(
            cfg.clone(),
            dir.clone(),
            Vec::new(),
            None,
            book,
            task_ledger,
            context_store,
            None,
            trace_recorder,
            logger,
        );
        let hub_router = build_router(engine);
        let hub_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind hub");
        let hub_addr = hub_listener.local_addr().expect("hub addr");
        let (hub_tx, hub_rx) = oneshot::channel::<()>();
        tokio::spawn(async move {
            let _ = axum::serve(
                hub_listener,
                hub_router.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .with_graceful_shutdown(async move {
                let _ = hub_rx.await;
            })
            .await;
        });
        let hub_base = format!("http://127.0.0.1:{}", hub_addr.port());
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(5))
            .build()
            .expect("http client");

        // Static key must be rejected across LLM, State, Control MCP, and Fabric endpoints.
        for (method, path, body) in [
            (reqwest::Method::GET, "/v1/models", None),
            (reqwest::Method::GET, "/v1/state", None),
            (
                reqwest::Method::POST,
                "/v1/mcp/control",
                Some(json!({"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}})),
            ),
            (
                reqwest::Method::POST,
                "/v1/fabric/planes/register",
                Some(json!({"planeId":"p1","workerId":"w1","tools":[]})),
            ),
        ] {
            let mut req = client
                .request(method, format!("{hub_base}{path}"))
                .bearer_auth("local-static-key-only");
            if let Some(payload) = body {
                req = req.json(&payload);
            }
            let resp = req.send().await.expect("static key request");
            assert_eq!(
                resp.status().as_u16(),
                401,
                "static key must be rejected on {path} when SSH auth is required"
            );
        }

        // Authenticate via SSH challenge-response over HTTP -> standard Bearer token.
        let tok_resp = authenticate_via_ssh(&client, &hub_base, Some(priv_key.to_str().unwrap()))
            .await
            .expect("ssh login to hub");
        assert!(tok_resp.token.starts_with(SSH_TOKEN_PREFIX));

        let whoami: Value = client
            .get(format!("{hub_base}{SSH_WHOAMI_PATH}"))
            .bearer_auth(&tok_resp.token)
            .send()
            .await
            .expect("whoami")
            .json()
            .await
            .expect("whoami json");
        assert_eq!(whoami["mode"], json!("ssh"));
        assert_eq!(whoami["label"], json!("test-node"));

        let state_resp = client
            .get(format!("{hub_base}/v1/state"))
            .bearer_auth(&tok_resp.token)
            .send()
            .await
            .expect("state with ssh token");
        assert_eq!(state_resp.status().as_u16(), 200);

        let mcp_ctrl: Value = client
            .post(format!("{hub_base}/v1/mcp/control"))
            .bearer_auth(&tok_resp.token)
            .json(&json!({"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}))
            .send()
            .await
            .expect("control mcp with ssh token")
            .json()
            .await
            .expect("control mcp json");
        assert!(mcp_ctrl["result"]["tools"].is_array());

        // 2. Start standalone standard MCP server (`mcp_serve_router`) with SSH auth enforced,
        //    and connect Hub's ExecutionFabricRegistry to it over standard HTTP MCP + SSH auth.
        let mcp_verifier = Arc::new(SshAuthVerifier::new(
            dir.clone(),
            None,
            Vec::new(),
            3600,
            true,
            String::new(),
        ));
        let mcp_state = Arc::new(McpServeState {
            path: "/mcp".to_string(),
            static_key: String::new(),
            allow_open_loopback: false,
            ssh_auth: mcp_verifier,
            backend: Arc::new(StaticTestMcpBackend),
        });
        let mcp_listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mcp-serve");
        let mcp_addr = mcp_listener.local_addr().expect("mcp addr");
        let (mcp_tx, mcp_rx) = oneshot::channel::<()>();
        tokio::spawn(async move {
            let _ = axum::serve(
                mcp_listener,
                mcp_serve_router(mcp_state).into_make_service_with_connect_info::<SocketAddr>(),
            )
            .with_graceful_shutdown(async move {
                let _ = mcp_rx.await;
            })
            .await;
        });
        let mcp_url = format!("http://127.0.0.1:{}/mcp", mcp_addr.port());

        // Unauthenticated call to mcp-serve must fail closed with 401.
        let unauth_mcp = client
            .post(&mcp_url)
            .json(&json!({"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}))
            .send()
            .await
            .expect("unauth mcp-serve");
        assert_eq!(unauth_mcp.status().as_u16(), 401);

        // Hub ExecutionFabricRegistry authenticates via SSH automatically and invokes standard MCP.
        let fabric = ExecutionFabricRegistry::new();
        fabric.set_ssh_auth_defaults(Some(priv_key.display().to_string()), Some(dir.clone()));
        fabric.set_endpoints(vec![PlaneEndpointSpec {
            plane_id: "exec_ssh".to_string(),
            mcp_url,
            auth_env: None,
            token: None,
            ssh_key: None,
            ssh_auth: Some(true),
        }]);
        let tools = fabric
            .refresh_endpoint_tools("exec_ssh")
            .await
            .expect("refresh standard MCP tools with SSH auth");
        assert_eq!(tools.len(), 1);
        assert_eq!(tools[0]["name"], json!("remote_ping"));

        let outcome = fabric
            .dispatch_tool_call(
                "exec_ssh",
                "sess-1",
                "remote_ping",
                json!({ "msg": "hello-ssh-mcp" }),
                Duration::from_secs(5),
            )
            .await
            .expect("dispatch standard MCP tool");
        assert!(!outcome.is_error);
        assert_eq!(
            outcome.content[0]["text"],
            json!("remote_ping:hello-ssh-mcp")
        );

        // 3. Removing the key immediately revokes active SSH tokens.
        remove_authorized_key_from_file(&auth_keys_path, "test-node").expect("remove key");
        let revoked_resp = client
            .get(format!("{hub_base}/v1/state"))
            .bearer_auth(&tok_resp.token)
            .send()
            .await
            .expect("revoked token state");
        assert_eq!(revoked_resp.status().as_u16(), 401);

        let _ = hub_tx.send(());
        let _ = mcp_tx.send(());
    }

    const FAKE_COLD_HARNESS_SCRIPT: &str = r##"#!/usr/bin/env python3
import json
import os
import subprocess
import sys
import urllib.request

spawn_log = sys.argv[1] if len(sys.argv) > 1 else ""
stop_log = sys.argv[2] if len(sys.argv) > 2 else ""

if spawn_log:
    with open(spawn_log, "a", encoding="utf-8") as handle:
        handle.write(str(os.getpid()) + "\n")

openai_base = os.environ.get("OPENAI_BASE_URL", "")
openai_key = os.environ.get("OPENAI_API_KEY", "")
if not openai_base or not openai_key:
    sys.stderr.write("missing fake model environment\n")
    sys.exit(2)

opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def tool_schemas():
    def entry(name, description, prop, required):
        return {
            "type": "function",
            "function": {
                "name": name,
                "description": description,
                "parameters": {
                    "type": "object",
                    "properties": {prop: {"type": "string"}},
                    "required": [required],
                },
            },
        }
    return [
        entry("Read", "Read a workspace file", "file_path", "file_path"),
        entry("Bash", "Run a workspace command", "command", "command"),
    ]


def post_chat(messages):
    payload = {
        "model": "molten-fake-harness",
        "stream": False,
        "messages": messages,
        "tools": tool_schemas(),
    }
    request = urllib.request.Request(
        openai_base.rstrip("/") + "/chat/completions",
        data=json.dumps(payload).encode("utf-8"),
        method="POST",
    )
    request.add_header("content-type", "application/json")
    request.add_header("authorization", "Bearer " + openai_key)
    with opener.open(request, timeout=30) as response:
        return json.loads(response.read().decode("utf-8"))


def execute_tool(name, arguments):
    if name == "Read":
        path = arguments.get("file_path", "")
        full = path if os.path.isabs(path) else os.path.join(os.getcwd(), path)
        with open(full, "r", encoding="utf-8") as handle:
            return "read:" + handle.read()
    if name == "Bash":
        completed = subprocess.run(
            arguments.get("command", ""),
            shell=True,
            cwd=os.getcwd(),
            capture_output=True,
            text=True,
        )
        output = (completed.stdout + completed.stderr).strip()
        return "bash:" + str(completed.returncode) + ":" + output
    return "unknown:" + str(name)


def main():
    messages = [{"role": "user", "content": "run workspace tool"}]
    while True:
        reply = post_chat(messages)
        message = reply["choices"][0]["message"]
        calls = message.get("tool_calls") or []
        if not calls:
            if stop_log:
                with open(stop_log, "a", encoding="utf-8") as handle:
                    handle.write(str(message.get("content") or ""))
            return 0
        call = calls[0]
        name = call["function"]["name"]
        arguments = json.loads(call["function"]["arguments"] or "{}")
        result = execute_tool(name, arguments)
        messages.append({
            "role": "assistant",
            "content": None,
            "tool_calls": [{
                "id": call["id"],
                "type": "function",
                "function": {"name": name, "arguments": json.dumps(arguments)},
            }],
        })
        messages.append({"role": "tool", "tool_call_id": call["id"], "content": result})


if __name__ == "__main__":
    sys.exit(main())
"##;

    fn python_available() -> bool {
        std::process::Command::new("python3")
            .arg("--version")
            .output()
            .is_ok_and(|output| output.status.success())
    }

    fn write_fake_harness_script(path: &Path) {
        fs::write(path, FAKE_COLD_HARNESS_SCRIPT).expect("write fake harness script");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;

            let mut permissions = fs::metadata(path).expect("script metadata").permissions();
            permissions.set_mode(0o755);
            fs::set_permissions(path, permissions).expect("chmod fake harness script");
        }
    }

    fn harness_spawn_count(path: &Path) -> usize {
        fs::read_to_string(path)
            .unwrap_or_default()
            .lines()
            .filter(|line| !line.trim().is_empty())
            .count()
    }

    async fn wait_until<F>(mut predicate: F, timeout: Duration) -> bool
    where
        F: FnMut() -> bool,
    {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if predicate() {
                return true;
            }
            if tokio::time::Instant::now() >= deadline {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    }

    async fn write_jsonl_line<W: AsyncWrite + Unpin>(writer: &mut W, payload: &Value) {
        let mut encoded = serde_json::to_vec(payload).expect("encode jsonl payload");
        encoded.push(b'\n');
        writer
            .write_all(&encoded)
            .await
            .expect("write jsonl payload");
        writer.flush().await.expect("flush jsonl payload");
    }

    async fn read_jsonl_line<R: AsyncBufRead + Unpin>(reader: &mut R) -> Value {
        let mut line = String::new();
        let read = tokio::time::timeout(Duration::from_secs(10), reader.read_line(&mut line))
            .await
            .expect("read jsonl line timed out")
            .expect("read jsonl line");
        assert!(read > 0, "unexpected EOF reading jsonl reply");
        serde_json::from_str(line.trim()).expect("decode jsonl reply")
    }

    fn harness_worker_args(
        hub_base: &str,
        harness_cmd: &[String],
        workspace: &Path,
        state_dir: &Path,
        worker_id: &str,
    ) -> PlaneWorkerArgs {
        PlaneWorkerArgs {
            hub: hub_base.to_string(),
            key: Some("plane-mcp-hub-key".to_string()),
            ssh_key: None,
            plane: "gpu".to_string(),
            worker_id: Some(worker_id.to_string()),
            mcp_url: None,
            mcp_stdio: Vec::new(),
            harness: Some("custom".to_string()),
            harness_cmd: harness_cmd.to_vec(),
            workspace: Some(workspace.to_path_buf()),
            idle_timeout_secs: 1,
            config: None,
            dir: Some(state_dir.to_path_buf()),
        }
    }

    #[tokio::test]
    async fn wo_04_1_cli_plane_mcp_harness_arg_contracts() {
        Cli::command().debug_assert();

        let plane_mcp = Cli::try_parse_from([
            "molten",
            "plane-mcp",
            "--plane",
            "gpu",
            "--hub",
            "http://127.0.0.1:8318",
        ])
        .expect("parse plane-mcp");
        match plane_mcp.command {
            Some(Commands::PlaneMcp(args)) => {
                assert_eq!(args.plane.as_deref(), Some("gpu"));
                assert_eq!(args.hub.as_deref(), Some("http://127.0.0.1:8318"));
                assert_eq!(args.timeout_ms, 120_000);
                assert!(args.session.is_none());
                assert!(args.key.is_none());
                assert!(args.ssh_key.is_none());
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let mcp_harness = Cli::try_parse_from([
            "molten",
            "mcp-harness",
            "--harness",
            "qodercli",
            "--workspace",
            "/tmp/ws",
            "--idle-timeout-secs",
            "45",
        ])
        .expect("parse mcp-harness");
        match mcp_harness.command {
            Some(Commands::McpHarness(args)) => {
                assert_eq!(args.harness, "qodercli");
                assert_eq!(args.workspace, Some(PathBuf::from("/tmp/ws")));
                assert_eq!(args.idle_timeout_secs, 45);
                assert_eq!(args.boot_timeout_secs, 15);
                assert_eq!(args.call_timeout_secs, 120);
                assert!(args.harness_cmd.is_empty());
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let harness_default =
            Cli::try_parse_from(["molten", "mcp-harness"]).expect("parse default mcp-harness");
        match harness_default.command {
            Some(Commands::McpHarness(args)) => {
                assert_eq!(args.harness, "qodercli");
                assert_eq!(args.idle_timeout_secs, 60);
                assert!(args.workspace.is_none());
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let plane_worker = Cli::try_parse_from([
            "molten",
            "plane-worker",
            "--hub",
            "http://127.0.0.1:8318",
            "--plane",
            "gpu",
            "--harness",
            "claude",
            "--idle-timeout-secs",
            "30",
        ])
        .expect("parse plane-worker harness");
        match plane_worker.command {
            Some(Commands::PlaneWorker(args)) => {
                assert_eq!(args.plane, "gpu");
                assert_eq!(args.harness.as_deref(), Some("claude"));
                assert_eq!(args.idle_timeout_secs, 30);
                assert!(args.mcp_url.is_none());
                assert!(args.mcp_stdio.is_empty());
                assert!(args.harness_cmd.is_empty());
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let mcp_serve = Cli::try_parse_from([
            "molten",
            "mcp-serve",
            "--harness",
            "dsh",
            "--idle-timeout-secs",
            "30",
        ])
        .expect("parse mcp-serve harness");
        match mcp_serve.command {
            Some(Commands::McpServe(args)) => {
                assert_eq!(args.harness.as_deref(), Some("dsh"));
                assert_eq!(args.idle_timeout_secs, 30);
                assert!(args.mcp_url.is_none());
                assert!(args.mcp_stdio.is_empty());
            }
            other => panic!("unexpected command: {other:?}"),
        }

        for argv in [
            vec![
                "molten",
                "plane-worker",
                "--hub",
                "http://127.0.0.1:8318",
                "--plane",
                "gpu",
                "--harness",
                "claude",
                "--mcp-url",
                "http://127.0.0.1:9000/mcp",
            ],
            vec![
                "molten",
                "plane-worker",
                "--hub",
                "http://127.0.0.1:8318",
                "--plane",
                "gpu",
                "--harness",
                "claude",
                "--mcp-stdio",
                "npx",
                "mcp-server",
            ],
            vec![
                "molten",
                "mcp-serve",
                "--harness",
                "claude",
                "--mcp-url",
                "http://127.0.0.1:9000/mcp",
            ],
            vec![
                "molten",
                "mcp-serve",
                "--harness",
                "claude",
                "--mcp-stdio",
                "npx",
                "mcp-server",
            ],
        ] {
            assert!(
                Cli::try_parse_from(argv.iter().copied()).is_err(),
                "expected clap conflict rejection for {argv:?}"
            );
        }

        let swallowed_worker = PlaneWorkerArgs {
            hub: "http://127.0.0.1:8318".to_string(),
            key: None,
            ssh_key: None,
            plane: "gpu".to_string(),
            worker_id: None,
            mcp_url: None,
            mcp_stdio: Vec::new(),
            harness: None,
            harness_cmd: vec![
                "python3".to_string(),
                "harness.py".to_string(),
                "--mcp-url".to_string(),
                "http://127.0.0.1:9000/mcp".to_string(),
            ],
            workspace: None,
            idle_timeout_secs: 60,
            config: None,
            dir: None,
        };
        let worker_err = run_plane_worker(swallowed_worker)
            .await
            .expect_err("swallowed --mcp-url inside --harness-cmd must be rejected");
        assert!(
            worker_err.contains("mutually exclusive"),
            "unexpected worker error: {worker_err}"
        );

        let swallowed_serve = McpServeArgs {
            host: Some("127.0.0.1".to_string()),
            port: Some(0),
            path: "/mcp".to_string(),
            mcp_url: None,
            mcp_stdio: Vec::new(),
            harness: None,
            harness_cmd: vec![
                "python3".to_string(),
                "harness.py".to_string(),
                "--mcp-url".to_string(),
                "http://127.0.0.1:9000/mcp".to_string(),
            ],
            workspace: None,
            idle_timeout_secs: 60,
            key: None,
            authorized_keys: None,
            require_ssh_auth: false,
            config: None,
            dir: None,
        };
        let serve_err = cmd_mcp_serve(swallowed_serve)
            .await
            .expect_err("swallowed --mcp-url inside --harness-cmd must be rejected");
        assert!(
            serve_err.contains("mutually exclusive"),
            "unexpected serve error: {serve_err}"
        );
    }

    #[tokio::test]
    async fn wo_04_1_mcp_harness_protocol_cold_wake_and_idle_reap() {
        if !python_available() {
            return;
        }
        let tmp = TempDir::new().expect("tempdir");
        let dir = tmp.path().to_path_buf();
        let workspace = dir.join("workspace");
        fs::create_dir_all(&workspace).expect("create workspace");
        fs::write(workspace.join("hello.txt"), "hello from workspace").expect("write hello.txt");

        let script = dir.join("fake_harness.py");
        write_fake_harness_script(&script);
        let spawn_log = dir.join("spawns.log");
        let stop_log = dir.join("stops.log");
        let command = vec![
            "python3".to_string(),
            script.to_string_lossy().into_owned(),
            spawn_log.to_string_lossy().into_owned(),
            stop_log.to_string_lossy().into_owned(),
        ];

        let kind = ColdHarnessKind::parse("custom");
        let config = cold_harness_config(kind.clone(), Some(&workspace), &command, 1, 5, 5);
        let executor = HarnessMcpExecutor::new(config);
        assert!(!executor.is_warm(), "new harness executor must start cold");
        assert!(executor.cached_tools().is_none());

        let state_dir = dir.join("state");
        let mut cache = HarnessCatalogCache::new(
            &state_dir,
            "mcp-harness",
            HarnessCatalogKey::new(&kind, &command, Some(&workspace)),
        );

        let (client_io, server_io) = tokio::io::duplex(256 * 1024);
        let (server_read, server_write) = tokio::io::split(server_io);
        let (client_read, mut client_write) = tokio::io::split(client_io);
        let mut client_lines = BufReader::new(client_read);
        let executor_task = Arc::clone(&executor);
        let server_task = tokio::spawn(async move {
            serve_mcp_harness(
                &executor_task,
                BufReader::new(server_read),
                server_write,
                Some(&mut cache),
            )
            .await
        });

        write_jsonl_line(
            &mut client_write,
            &json!({"jsonrpc": "2.0", "method": "notifications/initialized", "params": {}}),
        )
        .await;
        write_jsonl_line(
            &mut client_write,
            &json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {
                    "protocolVersion": "2025-06-18",
                    "capabilities": {},
                    "clientInfo": { "name": "wo-04-1-test" }
                }
            }),
        )
        .await;
        let init_reply = read_jsonl_line(&mut client_lines).await;
        assert_eq!(init_reply["id"], json!(1));
        assert_eq!(init_reply["result"]["protocolVersion"], json!("2025-06-18"));
        assert_eq!(
            init_reply["result"]["serverInfo"]["name"],
            json!("molten-mcp-harness")
        );
        assert!(init_reply["result"]["capabilities"]["tools"].is_object());

        write_jsonl_line(
            &mut client_write,
            &json!({"jsonrpc": "2.0", "id": 2, "method": "ping", "params": {}}),
        )
        .await;
        let ping_reply = read_jsonl_line(&mut client_lines).await;
        assert_eq!(ping_reply["id"], json!(2));
        assert_eq!(ping_reply["result"], json!({}));
        assert_eq!(
            harness_spawn_count(&spawn_log),
            0,
            "initialize/ping must keep COLD_ZERO_PROC"
        );

        write_jsonl_line(
            &mut client_write,
            &json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": { "name": "Read", "arguments": { "file_path": "hello.txt" } }
            }),
        )
        .await;
        let read_reply = read_jsonl_line(&mut client_lines).await;
        assert_eq!(read_reply["id"], json!(3));
        assert_eq!(read_reply["result"]["isError"], json!(false));
        assert_eq!(
            read_reply["result"]["content"][0]["text"],
            json!("read:hello from workspace")
        );
        assert_eq!(harness_spawn_count(&spawn_log), 1);

        write_jsonl_line(
            &mut client_write,
            &json!({
                "jsonrpc": "2.0",
                "id": 4,
                "method": "tools/call",
                "params": { "name": "Bash", "arguments": { "command": "printf warm-ok" } }
            }),
        )
        .await;
        let bash_reply = read_jsonl_line(&mut client_lines).await;
        assert_eq!(bash_reply["id"], json!(4));
        assert_eq!(bash_reply["result"]["isError"], json!(false));
        assert_eq!(
            bash_reply["result"]["content"][0]["text"],
            json!("bash:0:warm-ok")
        );
        assert_eq!(
            harness_spawn_count(&spawn_log),
            1,
            "consecutive tools/call must hot-reuse the warm harness CLI"
        );

        write_jsonl_line(
            &mut client_write,
            &json!({"jsonrpc": "2.0", "id": 5, "method": "tools/call", "params": {}}),
        )
        .await;
        let missing_name = read_jsonl_line(&mut client_lines).await;
        assert_eq!(missing_name["id"], json!(5));
        assert_eq!(missing_name["error"]["code"], json!(-32602));

        write_jsonl_line(
            &mut client_write,
            &json!({"jsonrpc": "2.0", "id": 6, "method": "unknown/method", "params": {}}),
        )
        .await;
        let unknown_method = read_jsonl_line(&mut client_lines).await;
        assert_eq!(unknown_method["error"]["code"], json!(-32601));

        write_jsonl_line(
            &mut client_write,
            &json!({"jsonrpc": "2.0", "id": 7, "method": "tools/list", "params": {}}),
        )
        .await;
        let list_reply = read_jsonl_line(&mut client_lines).await;
        let tool_names: Vec<&str> = list_reply["result"]["tools"]
            .as_array()
            .expect("tools array")
            .iter()
            .filter_map(|tool| tool["name"].as_str())
            .collect();
        assert_eq!(tool_names, vec!["Read", "Bash"]);

        write_jsonl_line(
            &mut client_write,
            &json!({
                "jsonrpc": "2.0",
                "id": 8,
                "method": "tools/call",
                "params": { "name": "__molten_discover_tools", "arguments": {} }
            }),
        )
        .await;
        let discover_reply = read_jsonl_line(&mut client_lines).await;
        let discover_text = discover_reply["result"]["content"][0]["text"]
            .as_str()
            .expect("discover text");
        let discovered: Vec<Value> =
            serde_json::from_str(discover_text).expect("discover tools json");
        assert_eq!(discovered.len(), 2);
        assert_eq!(harness_spawn_count(&spawn_log), 1);

        let cold = wait_until(
            || {
                !executor.is_warm()
                    && fs::read_to_string(&stop_log)
                        .unwrap_or_default()
                        .contains("done")
            },
            Duration::from_secs(5),
        )
        .await;
        assert!(
            cold,
            "idle timeout must reap the warm harness CLI back to cold"
        );

        write_jsonl_line(
            &mut client_write,
            &json!({"jsonrpc": "2.0", "id": 9, "method": "tools/list", "params": {}}),
        )
        .await;
        let cached_list = read_jsonl_line(&mut client_lines).await;
        assert_eq!(
            cached_list["result"]["tools"].as_array().map(Vec::len),
            Some(2)
        );
        assert_eq!(
            harness_spawn_count(&spawn_log),
            1,
            "tools/list after idle reap must hit the cached catalog without waking the CLI"
        );

        drop(client_write);
        drop(client_lines);
        let serve_result = tokio::time::timeout(Duration::from_secs(10), server_task)
            .await
            .expect("mcp-harness server task join timed out")
            .expect("mcp-harness server task join");
        assert!(
            serve_result.is_ok(),
            "mcp-harness server failed: {serve_result:?}"
        );
        executor.shutdown().await;
        assert!(!executor.is_warm());

        let cache_dir = state_dir.join(HARNESS_CATALOG_DIR);
        let cache_entries = fs::read_dir(&cache_dir)
            .expect("harness catalog cache dir")
            .filter_map(Result::ok)
            .count();
        assert!(
            cache_entries >= 1,
            "tools catalog cache file must be persisted"
        );
    }

    #[tokio::test]
    async fn wo_04_1_plane_mcp_bridge_and_worker_harness_collab() {
        use molten_core::config::FeaturesConfig;
        use molten_core::vault::SessionVaultStore;
        use molten_drivers::peer::ReasoningFabricRegistry;
        use molten_mcp::fabric::ExecutionFabricRegistry;
        use molten_server::control_mcp::{
            ControlMcpState, SessionRuntimeInspector, authenticated_plane_mcp_router,
        };
        use molten_server::fabric_api::{FabricApiState, fabric_router};

        struct NoopInspector;
        impl SessionRuntimeInspector for NoopInspector {}

        if !python_available() {
            return;
        }
        let tmp = TempDir::new().expect("tempdir");
        let dir = tmp.path().to_path_buf();
        let workspace = dir.join("workspace");
        fs::create_dir_all(&workspace).expect("create workspace");
        fs::write(workspace.join("hello.txt"), "hello from workspace").expect("write hello.txt");

        let script = dir.join("fake_harness.py");
        write_fake_harness_script(&script);
        let spawn_log = dir.join("spawns.log");
        let stop_log = dir.join("stops.log");
        let harness_cmd = vec![
            "python3".to_string(),
            script.to_string_lossy().into_owned(),
            spawn_log.to_string_lossy().into_owned(),
            stop_log.to_string_lossy().into_owned(),
        ];

        let fabric = Arc::new(ExecutionFabricRegistry::new());
        let hub_state = Arc::new(FabricApiState {
            key: "plane-mcp-hub-key".to_string(),
            ssh_auth: None,
            features: FeaturesConfig {
                distributed_fabric: true,
                ..FeaturesConfig::default()
            },
            execution_fabric: Arc::clone(&fabric),
            reasoning_fabric: Arc::new(ReasoningFabricRegistry::new()),
            mcp_pool: None,
            local_driver: None,
            local_exe_path: None,
            state_dir: dir.clone(),
        });
        let control_cfg = MoltenConfig {
            key: "plane-mcp-hub-key".to_string(),
            features: FeaturesConfig {
                distributed_fabric: true,
                ..FeaturesConfig::default()
            },
            ..MoltenConfig::default()
        };
        let control_state = Arc::new(
            ControlMcpState::from_config(
                &control_cfg,
                Arc::new(SessionPlaneBindings::new(&dir)),
                Arc::new(BranchBook::new(&dir)),
                Arc::new(SessionVaultStore::new()),
                Arc::new(NoopInspector),
            )
            .with_state_dir(dir.clone())
            .with_execution_fabric(Arc::clone(&fabric)),
        );
        let hub_router = fabric_router(Arc::clone(&hub_state))
            .merge(authenticated_plane_mcp_router(control_state));
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind hub");
        let addr = listener.local_addr().expect("hub addr");
        let (hub_tx, hub_rx) = oneshot::channel::<()>();
        let hub_task = tokio::spawn(async move {
            let _ = axum::serve(
                listener,
                hub_router.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .with_graceful_shutdown(async move {
                let _ = hub_rx.await;
            })
            .await;
        });
        let hub_base = format!("http://127.0.0.1:{}", addr.port());
        let state_dir = dir.join("worker-state");

        let args1 =
            harness_worker_args(&hub_base, &harness_cmd, &workspace, &state_dir, "worker-1");
        let (worker1_tx, worker1_rx) = oneshot::channel::<()>();
        let worker1 = tokio::spawn(async move {
            run_plane_worker_until(args1, async move {
                let _ = worker1_rx.await;
            })
            .await
        });
        assert!(
            wait_until(|| fabric.has_live_worker("gpu"), Duration::from_secs(5)).await,
            "plane-worker must register on the hub"
        );
        assert!(fabric.plane_tools("gpu").is_empty());
        assert_eq!(
            harness_spawn_count(&spawn_log),
            0,
            "plane-worker --harness startup registration must keep COLD_ZERO_PROC"
        );

        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(5))
            .build()
            .expect("plane-mcp client");
        let auth = Arc::new(
            SshTokenManager::new(
                &hub_base,
                None,
                Some("plane-mcp-hub-key".to_string()),
                None,
                false,
            )
            .expect("plane-mcp auth manager"),
        );
        let url = format!("{hub_base}/v1/planes/gpu/mcp");
        let unauth_resp = client
            .post(&url)
            .json(&json!({"jsonrpc": "2.0", "id": 0, "method": "ping", "params": {}}))
            .send()
            .await
            .expect("unauth plane mcp request");
        assert_eq!(
            unauth_resp.status().as_u16(),
            401,
            "authenticated_plane_mcp_router must reject unauthenticated requests"
        );

        let (client_io, server_io) = tokio::io::duplex(256 * 1024);
        let (server_read, server_write) = tokio::io::split(server_io);
        let (client_read, mut client_write) = tokio::io::split(client_io);
        let mut client_lines = BufReader::new(client_read);
        let bridge = tokio::spawn(async move {
            serve_plane_mcp(
                &client,
                &url,
                &auth,
                Some("sess-collab-1"),
                Some("gpu"),
                BufReader::new(server_read),
                server_write,
            )
            .await
        });

        write_jsonl_line(
            &mut client_write,
            &json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": { "protocolVersion": "2024-11-05", "capabilities": {} }
            }),
        )
        .await;
        let init_reply = read_jsonl_line(&mut client_lines).await;
        assert_eq!(init_reply["id"], json!(1));
        assert_eq!(init_reply["result"]["serverInfo"]["name"], json!("molten"));

        write_jsonl_line(
            &mut client_write,
            &json!({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}}),
        )
        .await;
        let list_reply = read_jsonl_line(&mut client_lines).await;
        assert_eq!(list_reply["id"], json!(2));
        let tool_names: Vec<&str> = list_reply["result"]["tools"]
            .as_array()
            .expect("tools array")
            .iter()
            .filter_map(|tool| tool["name"].as_str())
            .collect();
        let initial_tool_count = tool_names.len();
        assert!(tool_names.contains(&"Read"), "missing Read: {tool_names:?}");
        assert!(tool_names.contains(&"Bash"), "missing Bash: {tool_names:?}");
        assert_eq!(
            harness_spawn_count(&spawn_log),
            1,
            "first tools/list discovery must cold-wake the harness CLI once"
        );
        assert_eq!(fabric.plane_tools("gpu").len(), 2);

        write_jsonl_line(
            &mut client_write,
            &json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": { "name": "Read", "arguments": { "file_path": "hello.txt" } }
            }),
        )
        .await;
        let call_reply = read_jsonl_line(&mut client_lines).await;
        assert_eq!(call_reply["id"], json!(3));
        assert_eq!(call_reply["result"]["isError"], json!(false));
        assert_eq!(
            call_reply["result"]["content"][0]["text"],
            json!("read:hello from workspace")
        );
        assert_eq!(
            harness_spawn_count(&spawn_log),
            1,
            "tools/call must hot-reuse the warm harness CLI"
        );

        let reaped = wait_until(
            || {
                fs::read_to_string(&stop_log)
                    .unwrap_or_default()
                    .contains("done")
            },
            Duration::from_secs(5),
        )
        .await;
        assert!(
            reaped,
            "idle timeout must reap the warm harness CLI back to cold"
        );

        write_jsonl_line(
            &mut client_write,
            &json!({"jsonrpc": "2.0", "id": 4, "method": "tools/list", "params": {}}),
        )
        .await;
        let cached_list = read_jsonl_line(&mut client_lines).await;
        let cached_names: Vec<&str> = cached_list["result"]["tools"]
            .as_array()
            .expect("cached tools array")
            .iter()
            .filter_map(|tool| tool["name"].as_str())
            .collect();
        assert!(cached_names.contains(&"Read") && cached_names.contains(&"Bash"));
        assert_eq!(cached_names.len(), initial_tool_count);
        assert_eq!(
            harness_spawn_count(&spawn_log),
            1,
            "tools/list after idle reap must hit the cached catalog with zero wake"
        );

        let _ = worker1_tx.send(());
        let worker1_result = tokio::time::timeout(Duration::from_secs(10), worker1)
            .await
            .expect("worker1 join timed out")
            .expect("worker1 join");
        assert!(
            matches!(worker1_result, Ok(ExitCode::SUCCESS)),
            "worker1 exited with unexpected result: {worker1_result:?}"
        );
        assert!(!fabric.has_live_worker("gpu"));

        let args2 =
            harness_worker_args(&hub_base, &harness_cmd, &workspace, &state_dir, "worker-2");
        let (worker2_tx, worker2_rx) = oneshot::channel::<()>();
        let worker2 = tokio::spawn(async move {
            run_plane_worker_until(args2, async move {
                let _ = worker2_rx.await;
            })
            .await
        });
        assert!(
            wait_until(|| fabric.has_live_worker("gpu"), Duration::from_secs(5)).await,
            "second worker must register from the persisted catalog cache"
        );
        assert_eq!(
            fabric.plane_tools("gpu").len(),
            2,
            "persisted catalog cache must seed registration without waking"
        );
        assert_eq!(
            harness_spawn_count(&spawn_log),
            1,
            "restart from cached catalog must keep COLD_ZERO_PROC"
        );

        write_jsonl_line(
            &mut client_write,
            &json!({"jsonrpc": "2.0", "id": 5, "method": "tools/list", "params": {}}),
        )
        .await;
        let restart_list = read_jsonl_line(&mut client_lines).await;
        let restart_names: Vec<&str> = restart_list["result"]["tools"]
            .as_array()
            .expect("restart tools array")
            .iter()
            .filter_map(|tool| tool["name"].as_str())
            .collect();
        assert!(restart_names.contains(&"Read") && restart_names.contains(&"Bash"));
        assert_eq!(restart_names.len(), initial_tool_count);
        assert_eq!(harness_spawn_count(&spawn_log), 1);

        let _ = worker2_tx.send(());
        let worker2_result = tokio::time::timeout(Duration::from_secs(10), worker2)
            .await
            .expect("worker2 join timed out")
            .expect("worker2 join");
        assert!(
            matches!(worker2_result, Ok(ExitCode::SUCCESS)),
            "worker2 exited with unexpected result: {worker2_result:?}"
        );

        drop(client_write);
        drop(client_lines);
        let bridge_result = tokio::time::timeout(Duration::from_secs(10), bridge)
            .await
            .expect("plane-mcp bridge join timed out")
            .expect("plane-mcp bridge join");
        assert!(
            bridge_result.is_ok(),
            "plane-mcp bridge failed: {bridge_result:?}"
        );

        let cache_dir = state_dir.join(HARNESS_CATALOG_DIR);
        let cache_entries = fs::read_dir(&cache_dir)
            .expect("worker harness catalog cache dir")
            .filter_map(Result::ok)
            .count();
        assert!(
            cache_entries >= 1,
            "plane-worker harness catalog cache file must be persisted"
        );

        let _ = hub_tx.send(());
        hub_task.abort();
    }

    #[tokio::test]
    async fn wo_04_1_mcp_serve_harness_cold_start_and_on_demand_wake() {
        if !python_available() {
            return;
        }
        let tmp = TempDir::new().expect("tempdir");
        let dir = tmp.path().to_path_buf();
        let workspace = dir.join("workspace");
        fs::create_dir_all(&workspace).expect("create workspace");
        fs::write(workspace.join("hello.txt"), "hello from workspace").expect("write hello.txt");

        let script = dir.join("fake_harness.py");
        write_fake_harness_script(&script);
        let spawn_log = dir.join("spawns.log");
        let stop_log = dir.join("stops.log");
        let harness_cmd = vec![
            "python3".to_string(),
            script.to_string_lossy().into_owned(),
            spawn_log.to_string_lossy().into_owned(),
            stop_log.to_string_lossy().into_owned(),
        ];

        let port = unused_local_port();
        let state_dir = dir.join("state");
        let args = McpServeArgs {
            host: Some("127.0.0.1".to_string()),
            port: Some(port),
            path: "/mcp".to_string(),
            mcp_url: None,
            mcp_stdio: Vec::new(),
            harness: Some("custom".to_string()),
            harness_cmd,
            workspace: Some(workspace),
            idle_timeout_secs: 1,
            key: None,
            authorized_keys: None,
            require_ssh_auth: false,
            config: None,
            dir: Some(state_dir),
        };
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let serve_task = tokio::spawn(async move {
            cmd_mcp_serve_until(args, async move {
                let _ = shutdown_rx.await;
            })
            .await
        });

        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(5))
            .build()
            .expect("mcp-serve http client");
        let url = format!("http://127.0.0.1:{port}/mcp");
        let mut ready = false;
        for _ in 0..200 {
            if tokio::net::TcpStream::connect(("127.0.0.1", port))
                .await
                .is_ok()
            {
                ready = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(ready, "mcp-serve listener must come up");
        assert_eq!(
            harness_spawn_count(&spawn_log),
            0,
            "mcp-serve --harness startup must keep COLD_ZERO_PROC"
        );

        let list_resp: Value = client
            .post(&url)
            .json(&json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}}))
            .send()
            .await
            .expect("mcp-serve tools/list request")
            .json()
            .await
            .expect("mcp-serve tools/list json");
        let names: Vec<&str> = list_resp["result"]["tools"]
            .as_array()
            .expect("tools array")
            .iter()
            .filter_map(|tool| tool["name"].as_str())
            .collect();
        assert_eq!(names, vec!["Read", "Bash"]);
        assert_eq!(
            harness_spawn_count(&spawn_log),
            1,
            "first HTTP tools/list must cold-wake the harness CLI on demand"
        );

        let call_resp: Value = client
            .post(&url)
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": { "name": "Read", "arguments": { "file_path": "hello.txt" } }
            }))
            .send()
            .await
            .expect("mcp-serve tools/call request")
            .json()
            .await
            .expect("mcp-serve tools/call json");
        assert_eq!(call_resp["result"]["isError"], json!(false));
        assert_eq!(
            call_resp["result"]["content"][0]["text"],
            json!("read:hello from workspace")
        );
        assert_eq!(
            harness_spawn_count(&spawn_log),
            1,
            "consecutive HTTP tools/call must hot-reuse the warm harness CLI"
        );

        let reaped = wait_until(
            || {
                fs::read_to_string(&stop_log)
                    .unwrap_or_default()
                    .contains("done")
            },
            Duration::from_secs(5),
        )
        .await;
        assert!(reaped, "idle timeout must reap the warm harness CLI");

        let _ = shutdown_tx.send(());
        let serve_result = tokio::time::timeout(Duration::from_secs(10), serve_task)
            .await
            .expect("mcp-serve task join timed out")
            .expect("mcp-serve task join");
        assert!(
            matches!(serve_result, Ok(ExitCode::SUCCESS)),
            "mcp-serve exited with unexpected result: {serve_result:?}"
        );
        assert_eq!(harness_spawn_count(&spawn_log), 1);
    }
}

#[cfg(test)]
mod tests {
    use std::net::TcpListener;

    use molten_core::planes::PlaneEndpointSpec;
    use tempfile::TempDir;

    use super::*;

    fn closed_hub_url() -> String {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
        let port = listener.local_addr().expect("local_addr").port();
        drop(listener);
        format!("http://127.0.0.1:{port}")
    }

    fn test_conn_args(hub: &str) -> ControlConnArgs {
        ControlConnArgs {
            hub: Some(hub.to_string()),
            key: Some("test-key".to_string()),
            json: true,
            ..Default::default()
        }
    }

    #[test]
    fn spatiotemporal_04_1_clap_parses_session_activate_and_connect() {
        let activate_default = Cli::try_parse_from(["molten", "session", "activate"])
            .expect("parse session activate default");
        assert!(matches!(
            activate_default.command,
            Some(Commands::Session(SessionArgs {
                command: SessionCommands::Activate {
                    ref selector,
                    plane: None,
                    clear_plane: false,
                },
                ..
            })) if selector == "latest"
        ));

        let activate_plane = Cli::try_parse_from([
            "molten", "session", "activate", "sess-1", "--plane", "c_gpu",
        ])
        .expect("parse session activate with plane");
        assert!(matches!(
            activate_plane.command,
            Some(Commands::Session(SessionArgs {
                command: SessionCommands::Activate {
                    ref selector,
                    plane: Some(ref plane),
                    clear_plane: false,
                },
                ..
            })) if selector == "sess-1" && plane == "c_gpu"
        ));

        let activate_clear =
            Cli::try_parse_from(["molten", "session", "activate", "sess-1", "--clear-plane"])
                .expect("parse session activate clear plane");
        assert!(matches!(
            activate_clear.command,
            Some(Commands::Session(SessionArgs {
                command: SessionCommands::Activate {
                    ref selector,
                    plane: None,
                    clear_plane: true,
                },
                ..
            })) if selector == "sess-1"
        ));

        assert!(
            Cli::try_parse_from([
                "molten",
                "session",
                "activate",
                "sess-1",
                "--plane",
                "c_gpu",
                "--clear-plane",
            ])
            .is_err(),
            "--plane and --clear-plane must conflict"
        );

        let connect_qoder = Cli::try_parse_from([
            "molten",
            "connect",
            "qoder",
            "--client-dir",
            "/tmp/qoder-client-dir",
            "--plane",
            "c_gpu",
        ])
        .expect("parse connect qoder");
        match connect_qoder.command {
            Some(Commands::Connect(args)) => {
                assert_eq!(args.client, "qoder");
                assert_eq!(
                    args.client_dir.as_deref(),
                    Some(Path::new("/tmp/qoder-client-dir"))
                );
                assert_eq!(args.plane.as_deref(), Some("c_gpu"));
                assert_eq!(args.session, None);
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let connect_dsh = Cli::try_parse_from([
            "molten",
            "connect",
            "dsh",
            "--client-dir",
            "/tmp/dsh-client-dir",
            "--session",
            "sess-9",
            "--json",
        ])
        .expect("parse connect dsh");
        match connect_dsh.command {
            Some(Commands::Connect(args)) => {
                assert_eq!(args.client, "dsh");
                assert_eq!(
                    args.client_dir.as_deref(),
                    Some(Path::new("/tmp/dsh-client-dir"))
                );
                assert_eq!(args.plane, None);
                assert_eq!(args.session.as_deref(), Some("sess-9"));
                assert!(args.conn.json);
            }
            other => panic!("unexpected command: {other:?}"),
        }
    }

    #[tokio::test]
    async fn spatiotemporal_04_1_connect_merges_provider_mcp_and_activate_template() {
        let tmp = TempDir::new().expect("tempdir");
        let hub = closed_hub_url();

        // Qoder with a plane: lossless merge onto existing third-party config.
        let qoder_dir = tmp.path().join("qoder");
        fs::create_dir_all(&qoder_dir).expect("create qoder dir");
        fs::write(
            qoder_dir.join("settings.json"),
            serde_json::to_string_pretty(&json!({
                "theme": "dark",
                "providers": {
                    "third-party": {
                        "id": "third-party",
                        "baseUrl": "https://example.invalid/v1"
                    }
                }
            }))
            .expect("serialize preseeded settings"),
        )
        .expect("write preseeded settings");
        fs::write(
            qoder_dir.join("mcp.json"),
            serde_json::to_string_pretty(&json!({
                "mcpServers": {
                    "existing_server": { "command": "echo", "args": ["hi"] }
                },
                "other": true
            }))
            .expect("serialize preseeded mcp"),
        )
        .expect("write preseeded mcp");

        let _ = run_connect_command(ConnectArgs {
            client: "qoder".to_string(),
            conn: test_conn_args(&hub),
            client_dir: Some(qoder_dir.clone()),
            workspace: None,
            plane: Some("c_gpu".to_string()),
            session: Some("latest".to_string()),
            mcp_only: false,
        })
        .await
        .expect("run connect qoder");
        // Idempotent second run must not clobber the merged config either.
        let _ = run_connect_command(ConnectArgs {
            client: "qoder".to_string(),
            conn: test_conn_args(&hub),
            client_dir: Some(qoder_dir.clone()),
            workspace: None,
            plane: Some("c_gpu".to_string()),
            session: Some("latest".to_string()),
            mcp_only: false,
        })
        .await
        .expect("rerun connect qoder");

        let qoder_settings: Value = serde_json::from_str(
            &fs::read_to_string(qoder_dir.join("settings.json")).expect("read qoder settings"),
        )
        .expect("parse qoder settings");
        assert_eq!(qoder_settings["theme"], json!("dark"));
        assert_eq!(
            qoder_settings["providers"]["third-party"]["baseUrl"],
            json!("https://example.invalid/v1")
        );
        let qoder_provider = &qoder_settings["providers"]["qoder-custom-molten"];
        assert_eq!(qoder_provider["protocol"], json!("openai"));
        assert_eq!(
            qoder_provider["baseUrl"],
            json!(format!("{hub}/p/c_gpu/s/latest/v1"))
        );
        let qoder_models = qoder_provider["models"]
            .as_array()
            .expect("qoder model objects");
        assert!(!qoder_models.is_empty());
        assert!(
            qoder_models.iter().all(|model| {
                model.get("maxInputTokens").and_then(Value::as_u64) == Some(128000)
                    && model.get("maxOutputTokens").and_then(Value::as_u64) == Some(16384)
            }),
            "qoder model objects must carry token limits"
        );
        assert!(
            qoder_models
                .iter()
                .any(|model| model["id"].as_str() == Some("ultimate@c_gpu")),
            "plane model alias must be exposed for the dropdown"
        );

        let qoder_mcp: Value = serde_json::from_str(
            &fs::read_to_string(qoder_dir.join("mcp.json")).expect("read qoder mcp"),
        )
        .expect("parse qoder mcp");
        assert_eq!(qoder_mcp["other"], json!(true));
        assert!(qoder_mcp["mcpServers"]["existing_server"].is_object());
        assert!(qoder_mcp["mcpServers"].get("molten_control").is_none());
        assert!(qoder_mcp["mcpServers"].get("c_gpu").is_none());
        let qoder_unified_args = qoder_mcp["mcpServers"]["molten"]["args"]
            .as_array()
            .expect("unified molten args");
        assert_eq!(qoder_unified_args[0], json!("mcp"));
        assert!(
            qoder_unified_args
                .windows(2)
                .any(|w| w == [json!("--plane"), json!("c_gpu")])
        );
        assert!(
            qoder_unified_args
                .windows(2)
                .any(|w| w == [json!("--session"), json!("latest")])
        );
        let qoder_activate = fs::read_to_string(qoder_dir.join("commands/activate.md"))
            .expect("read qoder activate command");
        assert!(qoder_activate.contains("<molten-activate/>"));
        assert!(qoder_activate.contains("$ARGUMENTS"));
        assert!(!qoder_dir.join("molten.env").exists());

        // DSH without plane: <hub>/s/latest/v1 plus OPENAI env export file.
        let dsh_dir = tmp.path().join("dsh");
        fs::create_dir_all(&dsh_dir).expect("create dsh dir");
        fs::write(
            dsh_dir.join("settings.json"),
            serde_json::to_string_pretty(&json!({
                "providers": {
                    "keep": { "id": "keep", "baseUrl": "https://keep.invalid/v1" }
                }
            }))
            .expect("serialize dsh settings"),
        )
        .expect("write dsh settings");
        fs::write(
            dsh_dir.join("mcp.json"),
            serde_json::to_string_pretty(&json!({
                "mcpServers": {
                    "keep_server": { "command": "true", "args": [] }
                }
            }))
            .expect("serialize dsh mcp"),
        )
        .expect("write dsh mcp");

        let _ = run_connect_command(ConnectArgs {
            client: "DSH".to_string(),
            conn: test_conn_args(&hub),
            client_dir: Some(dsh_dir.clone()),
            workspace: None,
            plane: None,
            session: Some("latest".to_string()),
            mcp_only: false,
        })
        .await
        .expect("run connect dsh");

        let dsh_settings: Value = serde_json::from_str(
            &fs::read_to_string(dsh_dir.join("settings.json")).expect("read dsh settings"),
        )
        .expect("parse dsh settings");
        assert_eq!(dsh_settings["providers"]["keep"]["id"], json!("keep"));
        let dsh_provider = &dsh_settings["providers"]["molten"];
        assert_eq!(dsh_provider["protocol"], json!("openai"));
        assert_eq!(dsh_provider["baseUrl"], json!(format!("{hub}/s/latest/v1")));
        let dsh_mcp: Value = serde_json::from_str(
            &fs::read_to_string(dsh_dir.join("mcp.json")).expect("read dsh mcp"),
        )
        .expect("parse dsh mcp");
        assert!(dsh_mcp["mcpServers"]["keep_server"].is_object());
        assert!(dsh_mcp["mcpServers"].get("molten_control").is_none());
        assert!(dsh_mcp["mcpServers"].get("c_gpu").is_none());
        let dsh_unified_args = dsh_mcp["mcpServers"]["molten"]["args"]
            .as_array()
            .expect("dsh unified molten args");
        assert_eq!(dsh_unified_args[0], json!("mcp"));
        assert!(
            dsh_unified_args
                .windows(2)
                .any(|w| w == [json!("--session"), json!("latest")])
        );
        let dsh_activate = fs::read_to_string(dsh_dir.join("commands/activate.md"))
            .expect("read dsh activate command");
        assert!(dsh_activate.contains("<molten-activate/>"));
        let dsh_env = fs::read_to_string(dsh_dir.join("molten.env")).expect("read dsh molten.env");
        assert!(dsh_env.contains(&format!("OPENAI_BASE_URL={hub}/s/latest/v1")));
        assert!(dsh_env.contains("OPENAI_API_KEY=test-key"));

        // Claude with plane: mcp + activate + ANTHROPIC env, no provider settings file.
        let claude_dir = tmp.path().join("claude");
        let _ = run_connect_command(ConnectArgs {
            client: "claude-code".to_string(),
            conn: test_conn_args(&hub),
            client_dir: Some(claude_dir.clone()),
            workspace: None,
            plane: Some("c_gpu".to_string()),
            session: Some("latest".to_string()),
            mcp_only: false,
        })
        .await
        .expect("run connect claude");

        assert!(!claude_dir.join("mcp.json").exists());
        let claude_settings: Value = serde_json::from_str(
            &fs::read_to_string(claude_dir.join("settings.json")).expect("read claude settings"),
        )
        .expect("parse claude settings");
        assert_eq!(
            claude_settings["env"]["ANTHROPIC_BASE_URL"],
            json!(format!("{hub}/p/c_gpu/s/latest"))
        );
        assert_eq!(
            claude_settings["env"]["ANTHROPIC_API_KEY"],
            json!("test-key")
        );
        let claude_mcp: Value = serde_json::from_str(
            &fs::read_to_string(claude_dir.join(".claude.json")).expect("read claude .claude.json"),
        )
        .expect("parse claude .claude.json");
        assert!(claude_mcp["mcpServers"].get("molten_control").is_none());
        assert!(claude_mcp["mcpServers"].get("c_gpu").is_none());
        let claude_unified_args = claude_mcp["mcpServers"]["molten"]["args"]
            .as_array()
            .expect("claude unified molten args");
        assert_eq!(claude_unified_args[0], json!("mcp"));
        assert!(
            claude_unified_args
                .windows(2)
                .any(|w| w == [json!("--plane"), json!("c_gpu")])
        );
        assert!(
            claude_unified_args
                .windows(2)
                .any(|w| w == [json!("--session"), json!("latest")])
        );
        let claude_activate = fs::read_to_string(claude_dir.join("commands/activate.md"))
            .expect("read claude activate command");
        assert!(claude_activate.contains("<molten-activate/>"));
        let claude_env =
            fs::read_to_string(claude_dir.join("molten.env")).expect("read claude molten.env");
        assert!(claude_env.contains(&format!("ANTHROPIC_BASE_URL={hub}/p/c_gpu/s/latest")));
        assert!(claude_env.contains("ANTHROPIC_API_KEY=test-key"));
    }

    #[tokio::test]
    async fn spatiotemporal_04_1_connect_rejects_invalid_plane_without_touching_disk() {
        let tmp = TempDir::new().expect("tempdir");
        let hub = closed_hub_url();
        let qoder_dir = tmp.path().join("qoder");
        fs::create_dir_all(&qoder_dir).expect("create qoder dir");
        let original_settings = "{\"providers\":{\"keep\":{\"id\":\"keep\"}}}\n";
        fs::write(qoder_dir.join("settings.json"), original_settings)
            .expect("write original settings");

        let err = run_connect_command(ConnectArgs {
            client: "qoder".to_string(),
            conn: test_conn_args(&hub),
            client_dir: Some(qoder_dir.clone()),
            workspace: None,
            plane: Some("BAD..ID".to_string()),
            session: Some("latest".to_string()),
            mcp_only: false,
        })
        .await
        .expect_err("invalid plane must be rejected");
        assert!(err.contains("invalid execution plane id"), "err: {err}");
        assert_eq!(
            fs::read_to_string(qoder_dir.join("settings.json")).expect("read settings"),
            original_settings
        );
        assert!(!qoder_dir.join("mcp.json").exists());
        assert!(!qoder_dir.join("commands").exists());
        assert!(!qoder_dir.join("molten.env").exists());

        let err = run_connect_command(ConnectArgs {
            client: "qoder".to_string(),
            conn: test_conn_args(&hub),
            client_dir: Some(qoder_dir.clone()),
            workspace: None,
            plane: None,
            session: Some("bad/sess".to_string()),
            mcp_only: false,
        })
        .await
        .expect_err("invalid session must be rejected");
        assert!(err.contains("invalid --session"), "err: {err}");

        let err = run_connect_command(ConnectArgs {
            client: "vscode".to_string(),
            conn: test_conn_args(&hub),
            client_dir: Some(qoder_dir.clone()),
            workspace: None,
            plane: None,
            session: Some("latest".to_string()),
            mcp_only: false,
        })
        .await
        .expect_err("unknown client must be rejected");
        assert!(err.contains("unsupported client"), "err: {err}");
        assert_eq!(
            fs::read_to_string(qoder_dir.join("settings.json")).expect("read settings"),
            original_settings
        );
        assert!(!qoder_dir.join("mcp.json").exists());
    }

    #[tokio::test]
    async fn wo_03_1_connect_qoder_writes_settings_mcp_servers_and_workspace_mcp() {
        let tmp = TempDir::new().expect("tempdir");
        let hub = closed_hub_url();
        let qoder_dir = tmp.path().join("qoder");
        let workspace_dir = tmp.path().join("workspace");
        fs::create_dir_all(&qoder_dir).expect("create qoder dir");
        fs::create_dir_all(&workspace_dir).expect("create workspace dir");
        fs::write(
            qoder_dir.join("settings.json"),
            serde_json::to_string_pretty(&json!({
                "theme": "dark",
                "providers": {
                    "third-party": {
                        "id": "third-party",
                        "baseUrl": "https://example.invalid/v1"
                    }
                },
                "mcpServers": {
                    "keep_settings_server": { "command": "true", "args": [] }
                }
            }))
            .expect("serialize settings"),
        )
        .expect("write settings");
        fs::write(
            workspace_dir.join(".mcp.json"),
            serde_json::to_string_pretty(&json!({
                "mcpServers": {
                    "keep_ws_server": { "command": "echo", "args": ["ok"] }
                }
            }))
            .expect("serialize workspace mcp"),
        )
        .expect("write workspace mcp");

        let report = execute_connect(&ConnectArgs {
            client: "qoder".to_string(),
            conn: ControlConnArgs {
                hub: Some(hub.clone()),
                key: Some("molten-test-key".to_string()),
                json: true,
                ..Default::default()
            },
            client_dir: Some(qoder_dir.clone()),
            workspace: Some(workspace_dir.clone()),
            plane: Some("c_gpu".to_string()),
            session: Some("latest".to_string()),
            mcp_only: false,
        })
        .await
        .expect("execute connect qoder");

        let expected_ws_mcp = workspace_dir.join(".mcp.json");
        assert_eq!(
            report["workspaceMcpPath"],
            json!(expected_ws_mcp.to_string_lossy().into_owned())
        );

        let settings: Value = serde_json::from_str(
            &fs::read_to_string(qoder_dir.join("settings.json")).expect("read settings"),
        )
        .expect("parse settings");
        assert_eq!(
            settings["providers"]["third-party"]["id"],
            json!("third-party")
        );
        assert!(settings["mcpServers"]["keep_settings_server"].is_object());
        assert!(settings["mcpServers"].get("molten_control").is_none());
        assert!(settings["mcpServers"].get("c_gpu").is_none());
        let s_args = settings["mcpServers"]["molten"]["args"]
            .as_array()
            .expect("molten args");
        assert_eq!(s_args[0], json!("mcp"));
        assert!(
            s_args
                .windows(2)
                .any(|w| w == [json!("--plane"), json!("c_gpu")])
        );
        assert!(
            s_args
                .windows(2)
                .any(|w| w == [json!("--session"), json!("latest")])
        );

        let provider = &settings["providers"]["qoder-custom-molten"];
        assert_eq!(provider["id"], json!("qoder-custom-molten"));
        assert_eq!(provider["displayName"], json!("Molten"));
        assert_eq!(provider["protocol"], json!("openai"));
        assert_eq!(provider["type"], json!("openai-compatible"));
        assert_eq!(provider["authType"], json!("bearer"));
        assert_eq!(
            provider["baseUrl"],
            json!(format!("{hub}/p/c_gpu/s/latest/v1"))
        );
        assert_eq!(provider["apiKey"], json!("molten-test-key"));
        assert!(
            provider["model"]
                .as_str()
                .is_some_and(|model| !model.is_empty())
        );
        let models = provider["models"].as_array().expect("models array");
        assert!(!models.is_empty());
        if let Some(expected_auto) = models.iter().find_map(|model| {
            model["id"]
                .as_str()
                .filter(|id| id.eq_ignore_ascii_case("auto"))
        }) {
            assert_eq!(provider["model"], json!(expected_auto));
        } else if let Some(expected_efficient) = models.iter().find_map(|model| {
            model["id"]
                .as_str()
                .filter(|id| id.eq_ignore_ascii_case("efficient"))
        }) {
            assert_eq!(provider["model"], json!(expected_efficient));
        } else {
            assert_eq!(provider["model"], models[0]["id"]);
        }
        let qoder_auto_entry = connect_provider_entry(
            "qoder-custom-molten",
            "Molten",
            &format!("{hub}/p/c_gpu/s/latest/v1"),
            "molten-test-key",
            &[
                "ultimate".to_string(),
                "auto".to_string(),
                "efficient".to_string(),
            ],
        );
        assert_eq!(qoder_auto_entry["model"], json!("auto"));
        for model in models {
            assert_eq!(model["model"], model["id"]);
            assert_eq!(model["name"], model["id"]);
            assert_eq!(model["displayName"], model["id"]);
            assert_eq!(model["contextWindow"], json!(128000));
            assert_eq!(model["maxInputTokens"], json!(128000));
            assert_eq!(model["maxOutputTokens"], json!(16384));
        }

        let mcp_json: Value = serde_json::from_str(
            &fs::read_to_string(qoder_dir.join("mcp.json")).expect("read mcp.json"),
        )
        .expect("parse mcp.json");
        assert!(mcp_json["mcpServers"].get("molten_control").is_none());
        assert!(mcp_json["mcpServers"].get("c_gpu").is_none());
        assert_eq!(mcp_json["mcpServers"]["molten"]["args"][0], json!("mcp"));

        let ws_mcp: Value = serde_json::from_str(
            &fs::read_to_string(&expected_ws_mcp).expect("read workspace .mcp.json"),
        )
        .expect("parse workspace .mcp.json");
        assert!(ws_mcp["mcpServers"]["keep_ws_server"].is_object());
        assert!(ws_mcp["mcpServers"].get("molten_control").is_none());
        assert!(ws_mcp["mcpServers"].get("c_gpu").is_none());
        let ws_args = ws_mcp["mcpServers"]["molten"]["args"]
            .as_array()
            .expect("ws molten args");
        assert_eq!(ws_args[0], json!("mcp"));
        assert!(
            ws_args
                .windows(2)
                .any(|w| w == [json!("--plane"), json!("c_gpu")])
        );
    }

    #[tokio::test]
    async fn wo_03_1_connect_dsh_respects_dsh_home_and_writes_cordis_patch() {
        let tmp = TempDir::new().expect("tempdir");
        let custom_home = tmp.path().join("custom-dsh-home");
        let explicit_dir = tmp.path().join("explicit-dsh-dir");
        assert_eq!(
            resolve_connect_client_dir(
                ConnectClientKind::Dsh,
                None,
                Some(custom_home.to_string_lossy().as_ref()),
            ),
            custom_home
        );
        assert_eq!(
            resolve_connect_client_dir(
                ConnectClientKind::Dsh,
                Some(&explicit_dir),
                Some(custom_home.to_string_lossy().as_ref()),
            ),
            explicit_dir
        );
        assert_eq!(
            resolve_connect_client_dir(ConnectClientKind::Dsh, None, Some("   ")),
            home_dir().join(".dsh")
        );
        assert_eq!(
            resolve_connect_client_dir(
                ConnectClientKind::Qoder,
                None,
                Some(custom_home.to_string_lossy().as_ref()),
            ),
            home_dir().join(".qoder")
        );

        let hub = closed_hub_url();
        let report = execute_connect(&ConnectArgs {
            client: "dsh".to_string(),
            conn: ControlConnArgs {
                hub: Some(hub.clone()),
                key: Some("molten-test-key".to_string()),
                json: true,
                ..Default::default()
            },
            client_dir: Some(custom_home.clone()),
            workspace: None,
            plane: Some("c_gpu".to_string()),
            session: Some("latest".to_string()),
            mcp_only: false,
        })
        .await
        .expect("execute connect dsh");

        let patch_path = custom_home.join("molten.patch.yml");
        assert_eq!(
            report["patchPath"],
            json!(patch_path.to_string_lossy().into_owned())
        );
        let patch_text = fs::read_to_string(&patch_path).expect("read molten.patch.yml");
        assert!(!patch_text.contains('\t'));
        assert!(patch_text.contains("- id: llm-pi-ai"));
        assert!(patch_text.contains("name: \"@deepseek-ai/dsh-llm-pi-ai\""));
        assert!(!patch_text.contains("- id: \"@deepseek-ai/dsh-llm-pi-ai\""));
        assert!(patch_text.contains("displayName: Molten"));
        assert!(patch_text.contains("api: openai-completions"));
        assert!(patch_text.contains(&format!("{hub}/p/c_gpu/s/latest/v1")));
        assert!(patch_text.contains("apiKeyEnv: MOLTEN_API_KEY"));
        assert!(patch_text.contains("models:"));
        let model_count = report["models"].as_array().expect("models array").len();
        assert!(model_count > 0);
        assert_eq!(
            patch_text.matches("contextWindow: 128000").count(),
            model_count
        );
        assert_eq!(patch_text.matches("input: [text]").count(), model_count);
        assert!(patch_text.contains("- id: agent-default-model"));
        assert!(patch_text.contains("name: \"@deepseek-ai/dsh-agent-default-model\""));
        assert!(!patch_text.contains("- id: \"@deepseek-ai/dsh-agent-default-model\""));
        assert!(patch_text.contains("provider: molten"));
        assert!(patch_text.contains("model: \"deepseek-flash\""));
        assert!(patch_text.contains("- id: auxiliary-model"));
        assert!(patch_text.contains("name: \"@deepseek-ai/dsh-auxiliary-model\""));
        assert!(patch_text.contains("- id: session-title-llm"));
        assert!(patch_text.contains("name: \"@deepseek-ai/dsh-session-title-first-prompt-llm\""));
        assert_eq!(patch_text.matches("disabled: true").count(), 2);
        assert!(patch_text.contains("- insert:"));
        assert!(patch_text.contains("- id: molten-mcp"));
        assert!(!patch_text.contains("molten-control-mcp"));
        assert!(!patch_text.contains("molten-plane-"));
        assert_eq!(
            patch_text
                .matches("name: \"@deepseek-ai/dsh-mcp-client\"")
                .count(),
            1
        );
        assert!(patch_text.contains("serverName: molten"));
        assert!(patch_text.contains("transport: stdio"));
        assert!(patch_text.contains("\"mcp\""));
        assert!(!patch_text.contains("\"control-mcp\""));
        assert!(!patch_text.contains("\"plane-mcp\""));
        assert!(patch_text.contains("\"--plane\""));
        assert!(patch_text.contains("\"c_gpu\""));
        assert!(patch_text.contains("\"--session\""));
        assert!(patch_text.contains("\"latest\""));
        assert!(patch_text.contains("\"--hub\""));
        assert!(patch_text.contains(&serde_json::to_string(&hub).expect("quote hub")));
        assert!(patch_text.contains("\"--key\""));
        assert!(patch_text.contains("\"molten-test-key\""));
        let current_exe_q = serde_json::to_string(
            &env::current_exe()
                .expect("current_exe")
                .to_string_lossy()
                .into_owned(),
        )
        .expect("quote exe");
        assert_eq!(
            patch_text
                .matches(&format!("command: {current_exe_q}"))
                .count(),
            1
        );

        let unbound_patch = render_dsh_cordis_patch_unified(
            &format!("{hub}/v1"),
            &["deepseek-flash".to_string()],
            "/usr/local/bin/molten",
            &["mcp".to_string(), "--hub".to_string(), hub.clone()],
        );
        assert!(!unbound_patch.contains('\t'));
        assert!(unbound_patch.contains("- id: llm-pi-ai"));
        assert!(unbound_patch.contains("- id: auxiliary-model"));
        assert!(unbound_patch.contains("- id: session-title-llm"));
        assert_eq!(unbound_patch.matches("disabled: true").count(), 2);
        assert!(unbound_patch.contains("- id: molten-mcp"));
        assert_eq!(
            unbound_patch
                .matches("name: \"@deepseek-ai/dsh-mcp-client\"")
                .count(),
            1
        );
        assert!(unbound_patch.contains("serverName: molten"));
        assert!(unbound_patch.contains("command: \"/usr/local/bin/molten\""));
        assert!(unbound_patch.contains("\"mcp\""));
        assert!(!unbound_patch.contains("molten-plane-"));
        assert!(!unbound_patch.contains("plane-mcp"));
        assert!(!unbound_patch.contains("control-mcp"));

        let auto_patch = render_dsh_cordis_patch_unified(
            &format!("{hub}/v1"),
            &[
                "ultimate".to_string(),
                "auto".to_string(),
                "efficient".to_string(),
            ],
            "/usr/local/bin/molten",
            &["mcp".to_string(), "--hub".to_string(), hub.clone()],
        );
        assert!(auto_patch.contains(
            "- id: agent-default-model\n  name: \"@deepseek-ai/dsh-agent-default-model\"\n  config:\n    provider: molten\n    model: \"auto\"\n"
        ));

        let flash_patch = render_dsh_cordis_patch_unified(
            &format!("{hub}/v1"),
            &["deepseek-flash".to_string(), "deepseek-v4-pro".to_string()],
            "/usr/local/bin/molten",
            &["mcp".to_string(), "--hub".to_string(), hub.clone()],
        );
        assert!(flash_patch.contains(
            "- id: agent-default-model\n  name: \"@deepseek-ai/dsh-agent-default-model\"\n  config:\n    provider: molten\n    model: \"deepseek-flash\"\n"
        ));

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&patch_path)
                .expect("patch metadata")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600);
        }

        let env_text = fs::read_to_string(custom_home.join("molten.env")).expect("read molten.env");
        assert!(env_text.contains(&format!("OPENAI_BASE_URL={hub}/p/c_gpu/s/latest/v1")));
        assert!(env_text.contains("OPENAI_API_KEY=molten-test-key"));
        assert!(env_text.contains("MOLTEN_API_KEY=molten-test-key"));
    }

    #[test]
    fn wo_03_1_select_default_connect_model_prefers_auto_then_efficient() {
        let with_auto = [
            "ultimate".to_string(),
            "auto".to_string(),
            "efficient".to_string(),
        ];
        assert_eq!(
            select_default_connect_model(&with_auto, "deepseek-flash"),
            "auto"
        );

        let with_auto_mixed_case = [
            "ultimate".to_string(),
            "Auto".to_string(),
            "efficient".to_string(),
        ];
        assert_eq!(
            select_default_connect_model(&with_auto_mixed_case, "deepseek-flash"),
            "Auto"
        );

        let without_auto = ["ultimate".to_string(), "efficient".to_string()];
        assert_eq!(
            select_default_connect_model(&without_auto, "deepseek-flash"),
            "efficient"
        );

        let other_models = ["deepseek-flash".to_string(), "deepseek-v4-pro".to_string()];
        assert_eq!(
            select_default_connect_model(&other_models, "fallback"),
            "deepseek-flash"
        );

        let empty: [String; 0] = [];
        assert_eq!(
            select_default_connect_model(&empty, "deepseek-flash"),
            "deepseek-flash"
        );
        assert_eq!(select_default_connect_model(&empty, ""), "");
    }

    #[tokio::test]
    async fn wo_03_1_mcp_bridge_retries_across_transient_hub_restart() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        use axum::extract::State;
        use axum::http::StatusCode;
        use axum::routing::post;
        use axum::{Json, Router};

        assert_eq!(
            parse_mcp_bridge_retry_budget(None),
            Duration::from_millis(3_000)
        );
        assert_eq!(
            parse_mcp_bridge_retry_budget(Some("250")),
            Duration::from_millis(250)
        );
        assert_eq!(
            parse_mcp_bridge_retry_budget(Some("not-a-number")),
            Duration::from_millis(3_000)
        );

        let std_listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
        let addr = std_listener.local_addr().expect("local_addr");
        drop(std_listener);

        let plane_hits = Arc::new(AtomicUsize::new(0));
        let bad_request_hits = Arc::new(AtomicUsize::new(0));
        let plane_hits_srv = Arc::clone(&plane_hits);
        let bad_hits_srv = Arc::clone(&bad_request_hits);

        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        let server_task = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(150)).await;
            let listener = tokio::net::TcpListener::bind(addr)
                .await
                .expect("rebind delayed hub port");
            let app = Router::new()
                .route(
                    "/v1/planes/c_gpu/mcp",
                    post(|State(hits): State<Arc<AtomicUsize>>| async move {
                        let n = hits.fetch_add(1, Ordering::SeqCst);
                        if n == 0 {
                            (
                                StatusCode::SERVICE_UNAVAILABLE,
                                Json(json!({ "error": "restarting" })),
                            )
                        } else {
                            (
                                StatusCode::OK,
                                Json(json!({
                                    "jsonrpc": "2.0",
                                    "id": 1,
                                    "result": { "ok": true, "attempt": n + 1 }
                                })),
                            )
                        }
                    }),
                )
                .with_state(plane_hits_srv)
                .route(
                    "/v1/planes/bad/mcp",
                    post(|State(hits): State<Arc<AtomicUsize>>| async move {
                        hits.fetch_add(1, Ordering::SeqCst);
                        (
                            StatusCode::BAD_REQUEST,
                            Json(json!({ "error": "bad_request" })),
                        )
                    }),
                )
                .with_state(bad_hits_srv);
            let _ = axum::serve(listener, app)
                .with_graceful_shutdown(async {
                    let _ = shutdown_rx.await;
                })
                .await;
        });

        let tmp = TempDir::new().expect("tempdir");
        let hub_url = format!("http://{addr}");
        let auth = SshTokenManager::new(
            &hub_url,
            None,
            Some("molten-test-key".to_string()),
            Some(tmp.path().to_path_buf()),
            false,
        )
        .expect("build auth manager");
        let client = reqwest::Client::builder()
            .no_proxy()
            .connect_timeout(Duration::from_millis(500))
            .timeout(Duration::from_millis(500))
            .build()
            .expect("build client");

        let (status, body) = post_plane_mcp_json_with_budget(
            &client,
            &format!("{hub_url}/v1/planes/c_gpu/mcp"),
            &auth,
            Some("sess-1"),
            Some("c_gpu"),
            &json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {} }),
            Duration::from_millis(1_500),
        )
        .await
        .expect("plane-mcp should recover across hub restart and 503");
        assert_eq!(status, 200);
        assert_eq!(body["result"]["ok"], json!(true));
        assert_eq!(plane_hits.load(Ordering::SeqCst), 2);

        let (bad_status, _) = post_plane_mcp_json_with_budget(
            &client,
            &format!("{hub_url}/v1/planes/bad/mcp"),
            &auth,
            None,
            None,
            &json!({ "jsonrpc": "2.0", "id": 3, "method": "tools/list", "params": {} }),
            Duration::from_millis(1_500),
        )
        .await
        .expect("400 should return immediately without error");
        assert_eq!(bad_status, 400);
        assert_eq!(bad_request_hits.load(Ordering::SeqCst), 1);

        let _ = shutdown_tx.send(());
        let _ = tokio::time::timeout(Duration::from_secs(5), server_task).await;

        let std_listener2 = TcpListener::bind("127.0.0.1:0").expect("bind second ephemeral port");
        let addr2 = std_listener2.local_addr().expect("local_addr 2");
        drop(std_listener2);
        let (shutdown_tx2, shutdown_rx2) = tokio::sync::oneshot::channel::<()>();
        let server_task2 = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(150)).await;
            let listener = tokio::net::TcpListener::bind(addr2)
                .await
                .expect("rebind delayed control hub port");
            let app = Router::new().route(
                "/v1/mcp/control",
                post(|| async {
                    (
                        StatusCode::OK,
                        Json(json!({
                            "jsonrpc": "2.0",
                            "id": 2,
                            "result": { "controlRecovered": true }
                        })),
                    )
                }),
            );
            let _ = axum::serve(listener, app)
                .with_graceful_shutdown(async {
                    let _ = shutdown_rx2.await;
                })
                .await;
        });

        let control_hub = format!("http://{addr2}");
        let control_auth = SshTokenManager::new(
            &control_hub,
            None,
            Some("molten-test-key".to_string()),
            Some(tmp.path().to_path_buf()),
            false,
        )
        .expect("build control auth manager");
        let outcome = post_control_with_budget(
            &client,
            &format!("{control_hub}/v1/mcp/control"),
            &control_auth,
            &json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {} }),
            Duration::from_millis(1_500),
        )
        .await;
        match outcome {
            ControlPostOutcome::Body(reply) => {
                assert_eq!(reply["result"]["controlRecovered"], json!(true));
            }
            ControlPostOutcome::Disabled => panic!("unexpected Disabled"),
            ControlPostOutcome::Unauthorized => panic!("unexpected Unauthorized"),
            ControlPostOutcome::HttpError(code) => panic!("unexpected HttpError({code})"),
            ControlPostOutcome::Unreachable(err) => panic!("unexpected Unreachable({err})"),
        }

        let _ = shutdown_tx2.send(());
        let _ = tokio::time::timeout(Duration::from_secs(5), server_task2).await;
    }

    #[tokio::test]
    async fn wo_03_1_molten_up_dry_run_bootstraps_config_and_wires_client() {
        let parsed = Cli::try_parse_from([
            "molten",
            "up",
            "--plane",
            "local",
            "--client",
            "qoder",
            "--harness",
            "dsh",
            "--idle-timeout-secs",
            "90",
            "--mobile",
            "--dry-run",
            "--json",
        ])
        .expect("parse molten up");
        match parsed.command {
            Some(Commands::Up(args)) => {
                assert_eq!(args.plane, "local");
                assert_eq!(args.client, "qoder");
                assert_eq!(args.harness, "dsh");
                assert_eq!(args.idle_timeout_secs, 90);
                assert!(args.mobile);
                assert!(args.dry_run);
                assert!(args.json);
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let tmp = TempDir::new().expect("tempdir");
        let state_dir = tmp.path().join("state");
        let client_dir = tmp.path().join("qoder");
        let workspace_dir = tmp.path().join("workspace");
        fs::create_dir_all(&workspace_dir).expect("create workspace");
        let port = {
            let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
            listener.local_addr().expect("local_addr").port()
        };

        let up_args = UpArgs {
            plane: "local".to_string(),
            workspace: workspace_dir.clone(),
            client: "qoder".to_string(),
            client_dir: Some(client_dir.clone()),
            harness: "dsh".to_string(),
            harness_cmd: Vec::new(),
            idle_timeout_secs: 60,
            upstream: Some("qoder".to_string()),
            mobile: true,
            dry_run: true,
            json: true,
            dir: Some(state_dir.clone()),
            config: None,
            host: Some("127.0.0.1".to_string()),
            port: Some(port),
        };

        let first = prepare_up_execution(&up_args)
            .await
            .expect("first dry-run prepare");
        let cfg_path = state_dir.join("config.toml");
        assert!(cfg_path.is_file());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&cfg_path)
                .expect("config metadata")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600);
        }
        let cfg = MoltenConfig::load_from_path(&cfg_path).expect("load generated config");
        assert!(!cfg.key.is_empty() && cfg.key != "CHANGE_ME");
        assert!(cfg.key.starts_with("molten_"));
        assert!(cfg.features.multi_plane);
        assert!(cfg.features.syscall_interceptors);
        assert!(cfg.features.vault_redaction);
        assert!(cfg.features.distributed_fabric);

        assert_eq!(
            first.summary["hubUrl"],
            json!(format!("http://127.0.0.1:{port}"))
        );
        assert_eq!(first.summary["plane"], json!("local"));
        assert_eq!(first.summary["client"], json!("qoder"));
        assert_eq!(
            first.summary["configPath"],
            json!(cfg_path.to_string_lossy().into_owned())
        );
        assert_eq!(first.summary["configBootstrapped"], json!(true));
        assert!(
            first.summary["mobileHint"]
                .as_str()
                .is_some_and(|hint| !hint.is_empty())
        );
        let wired = first.summary["wiredFiles"]
            .as_array()
            .expect("wiredFiles array");
        assert!(
            wired
                .iter()
                .any(|p| p.as_str().is_some_and(|s| s.ends_with("settings.json")))
        );
        assert!(
            wired
                .iter()
                .any(|p| p.as_str().is_some_and(|s| s.ends_with("mcp.json")))
        );
        assert!(
            wired
                .iter()
                .any(|p| p.as_str().is_some_and(|s| s.ends_with(".mcp.json")))
        );
        assert!(client_dir.join("settings.json").is_file());
        assert!(client_dir.join("mcp.json").is_file());
        assert!(workspace_dir.join(".mcp.json").is_file());
        assert!(client_dir.join("commands/activate.md").is_file());

        let second = prepare_up_execution(&up_args)
            .await
            .expect("second dry-run prepare");
        assert_eq!(second.summary["configBootstrapped"], json!(false));
        let cfg_reloaded = MoltenConfig::load_from_path(&cfg_path).expect("reload config");
        assert_eq!(cfg_reloaded.key, cfg.key);

        let placeholder_cfg_path = tmp.path().join("placeholder.toml");
        let placeholder_cfg = MoltenConfig {
            key: "CHANGE_ME".to_string(),
            ..MoltenConfig::default()
        };
        write_molten_config_0600(&placeholder_cfg_path, &placeholder_cfg)
            .expect("write placeholder config");
        let (replaced, bootstrapped) = ensure_up_config(&placeholder_cfg_path, None, None, None)
            .expect("replace CHANGE_ME key");
        assert!(bootstrapped);
        assert!(!replaced.key.is_empty() && replaced.key != "CHANGE_ME");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn wo_03_1_plane_worker_dispatches_fabric_tools_list_and_preserves_errors() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = TempDir::new().expect("tempdir");
        let script = tmp.path().join("early_exit_harness.sh");
        fs::write(
            &script,
            "#!/bin/sh\necho \"external provider disabled\" >&2\nexit 2\n",
        )
        .expect("write early exit harness script");
        let mut perms = fs::metadata(&script)
            .expect("script metadata")
            .permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&script, perms).expect("chmod script");

        let config = cold_harness_config(
            ColdHarnessKind::Custom,
            Some(tmp.path()),
            &[script.to_string_lossy().into_owned()],
            60,
            15,
            30,
        );
        let executor = HarnessMcpExecutor::new(config);
        let mut mcp = PlaneMcpClient::Harness(executor);
        let outcome =
            dispatch_plane_worker_call(&mut mcp, FABRIC_TOOLS_LIST_METHOD, json!({})).await;
        assert!(outcome.is_error, "early exit must report is_error=true");
        let text = outcome.content[0]["text"].as_str().unwrap_or("");
        assert!(
            text.contains("external provider disabled"),
            "stderr must be preserved verbatim: {text}"
        );
        assert!(
            text.contains("External Provider"),
            "01.1 plain-language hint must be preserved verbatim: {text}"
        );
    }

    #[test]
    fn wo_03_1_ensure_up_config_upgrades_placeholder_key_and_preserves_custom_key() {
        let tmp = TempDir::new().expect("tempdir");

        let toml_path = tmp.path().join("config.toml");
        fs::write(
            &toml_path,
            concat!(
                "host = \"127.0.0.1\"\n",
                "port = 41234\n",
                "key = \"CHANGE_ME\"\n",
                "upstream = \"acp\"\n",
                "\n",
                "[features]\n",
                "multi_plane = false\n",
                "distributed_fabric = false\n",
                "syscall_interceptors = false\n",
                "vault_redaction = false\n",
            ),
        )
        .expect("seed placeholder config.toml");

        let (updated, bootstrapped) =
            ensure_up_config(&toml_path, Some("qoder"), Some("0.0.0.0"), Some(49999))
                .expect("upgrade CHANGE_ME config.toml");
        assert!(bootstrapped);
        assert!(updated.key.len() >= 16);
        assert_ne!(updated.key, "CHANGE_ME");
        assert!(updated.key.starts_with("molten_"));
        assert!(updated.features.distributed_fabric);
        assert!(updated.features.multi_plane);

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&toml_path)
                .expect("toml metadata")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600);
        }

        let reloaded = MoltenConfig::load_from_path(&toml_path).expect("reload upgraded toml");
        assert_eq!(reloaded.key, updated.key);
        assert!(reloaded.key.len() >= 16);
        assert_ne!(reloaded.key, "CHANGE_ME");
        assert!(reloaded.features.distributed_fabric);
        assert!(reloaded.features.multi_plane);
        assert!(!reloaded.features.syscall_interceptors);
        assert!(!reloaded.features.vault_redaction);
        assert_eq!(reloaded.upstream, "qoder");
        assert_eq!(reloaded.host, "127.0.0.1");
        assert_eq!(reloaded.port, 41234);

        let json_path = tmp.path().join("config.json");
        fs::write(
            &json_path,
            serde_json::to_string_pretty(&json!({
                "host": "127.0.0.1",
                "port": 41235,
                "key": "",
                "upstream": "acp",
                "features": {
                    "multiPlane": false,
                    "distributedFabric": false
                }
            }))
            .expect("serialize seed json"),
        )
        .expect("seed empty-key config.json");

        let (json_updated, json_bootstrapped) =
            ensure_up_config(&json_path, None, None, None).expect("upgrade empty-key config.json");
        assert!(json_bootstrapped);
        assert!(json_updated.features.distributed_fabric);
        assert!(json_updated.features.multi_plane);
        let json_reloaded = MoltenConfig::load_from_path(&json_path).expect("reload upgraded json");
        assert_eq!(json_reloaded.key, json_updated.key);
        assert!(json_reloaded.key.len() >= 16);
        assert_ne!(json_reloaded.key, "CHANGE_ME");
        assert!(json_reloaded.features.distributed_fabric);
        assert!(json_reloaded.features.multi_plane);
        assert_eq!(json_reloaded.upstream, "acp");
        assert_eq!(json_reloaded.port, 41235);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&json_path)
                .expect("json metadata")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600);
        }

        let custom_path = tmp.path().join("custom.toml");
        let custom_key = "custom-operator-secret-key-012345";
        fs::write(
            &custom_path,
            format!(
                concat!(
                    "host = \"127.0.0.1\"\n",
                    "port = 41236\n",
                    "key = \"{key}\"\n",
                    "upstream = \"acp\"\n",
                    "\n",
                    "[features]\n",
                    "multi_plane = false\n",
                    "distributed_fabric = false\n",
                ),
                key = custom_key
            ),
        )
        .expect("seed custom-key config.toml");

        let (custom_after, custom_bootstrapped) =
            ensure_up_config(&custom_path, None, None, None).expect("keep custom config.toml");
        assert!(!custom_bootstrapped);
        assert_eq!(custom_after.key, custom_key);
        let custom_reloaded =
            MoltenConfig::load_from_path(&custom_path).expect("reload custom toml");
        assert_eq!(custom_reloaded.key, custom_key);
        assert!(!custom_reloaded.features.distributed_fabric);
        assert!(!custom_reloaded.features.multi_plane);
    }

    #[tokio::test]
    async fn wo_03_1_send_bridge_post_refreshes_ssh_only_on_401() {
        use std::sync::Mutex;
        use std::sync::atomic::{AtomicUsize, Ordering};

        use axum::extract::State;
        use axum::http::{HeaderMap, StatusCode, header::AUTHORIZATION};
        use axum::routing::post;
        use axum::{Json, Router};
        use molten_core::ssh_auth::{
            AUTHORIZED_KEYS_FILENAME, SSH_CHALLENGE_PATH, SSH_VERIFY_PATH, SshVerifyRequest,
        };

        #[derive(Clone)]
        struct MockBridgeState {
            verifier: Arc<SshAuthVerifier>,
            challenge_hits: Arc<AtomicUsize>,
            issued_token: Arc<Mutex<Option<String>>>,
            retry_headers: Arc<Mutex<Vec<String>>>,
            ok_hits: Arc<AtomicUsize>,
        }

        let tmp = TempDir::new().expect("tempdir");
        let priv_key = tmp.path().join("id_ed25519");
        let pub_key = tmp.path().join("id_ed25519.pub");
        let keygen_status = std::process::Command::new("ssh-keygen")
            .args(["-t", "ed25519", "-N", "", "-C", "wo031@test", "-f"])
            .arg(&priv_key)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .expect("spawn ssh-keygen");
        assert!(keygen_status.success(), "ssh-keygen failed");

        let auth_keys_path = tmp.path().join(AUTHORIZED_KEYS_FILENAME);
        let (_, inserted) = add_authorized_key_to_file(
            &auth_keys_path,
            pub_key.to_str().expect("pub key utf8"),
            Some("wo031"),
        )
        .expect("authorize test key");
        assert!(inserted);
        // Remove the .pub sibling so SSH candidate discovery signs directly with
        // the temporary private key instead of first probing a host ssh-agent.
        fs::remove_file(&pub_key).expect("remove temp .pub sibling");

        let verifier = Arc::new(SshAuthVerifier::new(
            tmp.path().to_path_buf(),
            None,
            Vec::new(),
            3600,
            false,
            "unused-static-secret".to_string(),
        ));
        let state = MockBridgeState {
            verifier,
            challenge_hits: Arc::new(AtomicUsize::new(0)),
            issued_token: Arc::new(Mutex::new(None)),
            retry_headers: Arc::new(Mutex::new(Vec::new())),
            ok_hits: Arc::new(AtomicUsize::new(0)),
        };

        let app = Router::new()
            .route(
                SSH_CHALLENGE_PATH,
                post(|State(st): State<MockBridgeState>| async move {
                    st.challenge_hits.fetch_add(1, Ordering::SeqCst);
                    (StatusCode::OK, Json(st.verifier.issue_challenge()))
                }),
            )
            .route(
                SSH_VERIFY_PATH,
                post(
                    |State(st): State<MockBridgeState>, Json(req): Json<SshVerifyRequest>| async move {
                        match st.verifier.verify_challenge(req).await {
                            Ok(tok_resp) => {
                                *st.issued_token.lock().expect("issued_token lock") =
                                    Some(tok_resp.token.clone());
                                (
                                    StatusCode::OK,
                                    Json(serde_json::to_value(tok_resp).expect("serialize token")),
                                )
                            }
                            Err(err) => (
                                StatusCode::UNAUTHORIZED,
                                Json(json!({ "error": err })),
                            ),
                        }
                    },
                ),
            )
            .route(
                "/v1/retry-on-401",
                post(
                    |State(st): State<MockBridgeState>, headers: HeaderMap| async move {
                        let auth_val = headers
                            .get(AUTHORIZATION)
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .to_string();
                        st.retry_headers
                            .lock()
                            .expect("retry_headers lock")
                            .push(auth_val.clone());
                        let expected = st
                            .issued_token
                            .lock()
                            .expect("issued_token lock")
                            .clone()
                            .map(|tok| format!("Bearer {tok}"));
                        if expected.as_deref() == Some(auth_val.as_str()) {
                            (
                                StatusCode::OK,
                                Json(json!({ "ok": true, "refreshed": true })),
                            )
                        } else {
                            (
                                StatusCode::UNAUTHORIZED,
                                Json(json!({ "error": "stale token" })),
                            )
                        }
                    },
                ),
            )
            .route(
                "/v1/ok-no-refresh",
                post(|State(st): State<MockBridgeState>| async move {
                    st.ok_hits.fetch_add(1, Ordering::SeqCst);
                    (StatusCode::OK, Json(json!({ "ok": true })))
                }),
            )
            .with_state(state.clone());

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock hub");
        let addr = listener.local_addr().expect("local_addr");
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        let server_task = tokio::spawn(async move {
            let _ = axum::serve(listener, app)
                .with_graceful_shutdown(async {
                    let _ = shutdown_rx.await;
                })
                .await;
        });

        let hub_url = format!("http://{addr}");
        let auth = SshTokenManager::new(
            &hub_url,
            Some(priv_key.to_string_lossy().into_owned()),
            None,
            Some(tmp.path().join("cache")),
            true,
        )
        .expect("build ssh token manager");
        let client = reqwest::Client::builder()
            .no_proxy()
            .connect_timeout(Duration::from_secs(2))
            .timeout(Duration::from_secs(5))
            .build()
            .expect("build http client");

        // (a) 401 triggers exactly one SSH refresh and retries with the refreshed Bearer token.
        let resp_401 = send_bridge_post_with_retry(
            &client,
            &format!("{hub_url}/v1/retry-on-401"),
            &auth,
            "stale-token".to_string(),
            None,
            None,
            &json!({ "ping": 1 }),
            Duration::from_secs(2),
        )
        .await
        .expect("401 refresh request should succeed");
        assert_eq!(resp_401.status().as_u16(), 200);
        let body_401: Value = resp_401.json().await.expect("parse retry response json");
        assert_eq!(body_401["refreshed"], json!(true));
        let fresh_token = state
            .issued_token
            .lock()
            .expect("issued_token lock")
            .clone()
            .expect("ssh verify should have issued a token");
        assert!(fresh_token.starts_with(SSH_TOKEN_PREFIX));
        assert_eq!(state.challenge_hits.load(Ordering::SeqCst), 1);
        assert_eq!(
            *state.retry_headers.lock().expect("retry_headers lock"),
            vec![
                "Bearer stale-token".to_string(),
                format!("Bearer {fresh_token}"),
            ]
        );

        // (b) 200 OK must not invoke refresh_via_ssh or send a second HTTP request.
        let resp_ok = send_bridge_post_with_retry(
            &client,
            &format!("{hub_url}/v1/ok-no-refresh"),
            &auth,
            "already-valid-token".to_string(),
            None,
            None,
            &json!({ "ping": 2 }),
            Duration::from_secs(2),
        )
        .await
        .expect("200 request should succeed");
        assert_eq!(resp_ok.status().as_u16(), 200);
        assert_eq!(state.ok_hits.load(Ordering::SeqCst), 1);
        assert_eq!(state.challenge_hits.load(Ordering::SeqCst), 1);

        let _ = shutdown_tx.send(());
        let _ = tokio::time::timeout(Duration::from_secs(5), server_task).await;
    }

    #[test]
    fn wo_03_1_connect_workspace_rejects_short_flag() {
        assert!(Cli::try_parse_from(["molten", "connect", "qoder", "-W", "ws-sample"]).is_err());

        let parsed =
            Cli::try_parse_from(["molten", "connect", "qoder", "--workspace", "ws-sample"])
                .expect("parse connect --workspace");
        match parsed.command {
            Some(Commands::Connect(args)) => {
                assert_eq!(args.workspace, Some(PathBuf::from("ws-sample")));
            }
            other => panic!("unexpected command: {other:?}"),
        }
    }

    #[test]
    fn wo_03_1_set_key_generate_gateway_key_persists_random_non_placeholder() {
        let tmp = TempDir::new().expect("tempdir");
        let state_dir = tmp.path().join("state");
        let cfg_path = state_dir.join("config.toml");

        let code = cmd_set_key(SetKeyArgs {
            config: None,
            dir: Some(state_dir.clone()),
            generate_gateway_key: true,
            key: None,
        })
        .expect("cmd_set_key --generate-gateway-key");
        assert_eq!(code, ExitCode::SUCCESS);
        assert!(cfg_path.is_file());

        let first = MoltenConfig::load_from_path(&cfg_path).expect("reload generated key config");
        assert!(!first.key.trim().is_empty());
        assert!(first.key.len() >= 16);
        assert_ne!(first.key, "CHANGE_ME");
        assert!(first.key.starts_with("molten_"));

        let code2 = cmd_set_key(SetKeyArgs {
            config: None,
            dir: Some(state_dir),
            generate_gateway_key: true,
            key: None,
        })
        .expect("second cmd_set_key --generate-gateway-key");
        assert_eq!(code2, ExitCode::SUCCESS);

        let second = MoltenConfig::load_from_path(&cfg_path).expect("reload rotated key config");
        assert!(second.key.len() >= 16);
        assert_ne!(second.key, "CHANGE_ME");
        assert_ne!(second.key, first.key);
    }

    #[test]
    fn wo_03_1_up_defaults_client_to_qoder() {
        let parsed = Cli::try_parse_from(["molten", "up"]).expect("parse default molten up");
        match parsed.command {
            Some(Commands::Up(args)) => {
                assert_eq!(args.client, "qoder");
            }
            other => panic!("unexpected command: {other:?}"),
        }
    }

    #[tokio::test]
    async fn wo_03_1_dispatch_cli_up_inherits_root_port() {
        let tmp = TempDir::new().expect("tempdir");
        let state_dir = tmp.path().join("state");
        let client_dir = tmp.path().join("qoder");
        let workspace_dir = tmp.path().join("workspace");
        fs::create_dir_all(&workspace_dir).expect("create workspace");

        let cli = Cli::try_parse_from([
            "molten",
            "--port",
            "45678",
            "up",
            "--dir",
            state_dir.to_str().expect("state dir utf8"),
            "--client-dir",
            client_dir.to_str().expect("client dir utf8"),
            "--workspace",
            workspace_dir.to_str().expect("workspace dir utf8"),
            "--dry-run",
            "--json",
        ])
        .expect("parse molten --port 45678 up");

        let code = dispatch_cli(cli).await.expect("dispatch_cli up");
        assert_eq!(code, ExitCode::SUCCESS);

        let cfg =
            MoltenConfig::load_from_path(&state_dir.join("config.toml")).expect("reload config");
        assert_eq!(cfg.port, 45678);

        let state_dir_override = tmp.path().join("state-override");
        let cli_override = Cli::try_parse_from([
            "molten",
            "--port",
            "45678",
            "up",
            "--port",
            "45679",
            "--dir",
            state_dir_override
                .to_str()
                .expect("override state dir utf8"),
            "--client-dir",
            client_dir.to_str().expect("client dir utf8"),
            "--workspace",
            workspace_dir.to_str().expect("workspace dir utf8"),
            "--dry-run",
            "--json",
        ])
        .expect("parse molten --port 45678 up --port 45679");

        let code_override = dispatch_cli(cli_override)
            .await
            .expect("dispatch_cli up with explicit port");
        assert_eq!(code_override, ExitCode::SUCCESS);
        let cfg_override = MoltenConfig::load_from_path(&state_dir_override.join("config.toml"))
            .expect("reload override config");
        assert_eq!(cfg_override.port, 45679);
    }

    #[test]
    fn wo_04_1_cli_mcp_plane_mcp_and_sessions_parsing_and_help() {
        use clap::CommandFactory;
        use clap::error::ErrorKind;

        Cli::command().debug_assert();

        let help_err = Cli::try_parse_from(["molten", "mcp", "--help"])
            .expect_err("molten mcp --help should display help");
        assert_eq!(help_err.kind(), ErrorKind::DisplayHelp);
        assert_eq!(help_err.exit_code(), 0);

        let mcp_default = Cli::try_parse_from(["molten", "mcp"]).expect("parse default molten mcp");
        match mcp_default.command {
            Some(Commands::Mcp(args)) => {
                assert!(args.hub.is_none());
                assert!(args.plane.is_none());
                assert!(args.session.is_none());
                assert!(args.workspace.is_none());
                assert!(args.client_scope.is_none());
                assert!(args.key.is_none());
                assert!(args.ssh_key.is_none());
                assert_eq!(args.timeout_ms, 120_000);
                assert!(args.config.is_none());
                assert!(args.dir.is_none());
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let mcp_full = Cli::try_parse_from([
            "molten",
            "mcp",
            "--hub",
            "http://127.0.0.1:9100",
            "--plane",
            "gpu_box",
            "--session",
            "sess-42",
            "--workspace",
            "/tmp/ws-a",
            "--client-scope",
            "scope-a",
            "--key",
            "k-secret",
            "--ssh-key",
            "/tmp/id_ed25519",
            "--timeout-ms",
            "45000",
            "--config",
            "/tmp/cfg.toml",
            "--dir",
            "/tmp/state",
        ])
        .expect("parse full molten mcp");
        match mcp_full.command {
            Some(Commands::Mcp(args)) => {
                assert_eq!(args.hub.as_deref(), Some("http://127.0.0.1:9100"));
                assert_eq!(args.plane.as_deref(), Some("gpu_box"));
                assert_eq!(args.session.as_deref(), Some("sess-42"));
                assert_eq!(args.workspace, Some(PathBuf::from("/tmp/ws-a")));
                assert_eq!(args.client_scope.as_deref(), Some("scope-a"));
                assert_eq!(args.key.as_deref(), Some("k-secret"));
                assert_eq!(args.ssh_key.as_deref(), Some("/tmp/id_ed25519"));
                assert_eq!(args.timeout_ms, 45_000);
                assert_eq!(args.config, Some(PathBuf::from("/tmp/cfg.toml")));
                assert_eq!(args.dir, Some(PathBuf::from("/tmp/state")));
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let plane_mcp_fallback = Cli::try_parse_from([
            "molten",
            "plane-mcp",
            "--hub",
            "http://127.0.0.1:9100",
            "--workspace",
            "/tmp/ws-b",
            "--client-scope",
            "scope-b",
        ])
        .expect("parse plane-mcp without --plane");
        match plane_mcp_fallback.command {
            Some(Commands::PlaneMcp(args)) => {
                assert!(args.plane.is_none());
                assert_eq!(args.hub.as_deref(), Some("http://127.0.0.1:9100"));
                assert_eq!(args.workspace, Some(PathBuf::from("/tmp/ws-b")));
                assert_eq!(args.client_scope.as_deref(), Some("scope-b"));
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let plane_mcp_explicit = Cli::try_parse_from(["molten", "plane-mcp", "--plane", "gpu"])
            .expect("parse plane-mcp");
        match plane_mcp_explicit.command {
            Some(Commands::PlaneMcp(args)) => assert_eq!(args.plane.as_deref(), Some("gpu")),
            other => panic!("unexpected command: {other:?}"),
        }

        let sessions_default =
            Cli::try_parse_from(["molten", "sessions"]).expect("parse molten sessions");
        assert!(matches!(
            sessions_default.command,
            Some(Commands::Sessions(SessionsArgs { command: None, .. }))
        ));

        let sessions_json = Cli::try_parse_from(["molten", "sessions", "--json"])
            .expect("parse molten sessions --json");
        match sessions_json.command {
            Some(Commands::Sessions(args)) => {
                assert!(args.conn.json);
                assert!(args.command.is_none());
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let sessions_show =
            Cli::try_parse_from(["molten", "sessions", "show", "sess-abc", "--json"])
                .expect("parse molten sessions show");
        match sessions_show.command {
            Some(Commands::Sessions(args)) => {
                assert!(args.conn.json);
                assert!(matches!(
                    args.command,
                    Some(SessionCommands::Show {
                        ref selector,
                        transcript: false
                    }) if selector == "sess-abc"
                ));
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let connect_default =
            Cli::try_parse_from(["molten", "connect", "qoder"]).expect("parse default connect");
        match connect_default.command {
            Some(Commands::Connect(args)) => {
                assert_eq!(args.client, "qoder");
                assert!(args.plane.is_none());
                assert!(args.session.is_none());
            }
            other => panic!("unexpected command: {other:?}"),
        }
    }

    #[tokio::test]
    async fn wo_04_1_connect_default_and_up_dry_run_wire_clean_v1_and_single_molten_mcp() {
        let tmp = TempDir::new().expect("tempdir");
        let hub = closed_hub_url();
        let state_dir = tmp.path().join("state");
        fs::create_dir_all(&state_dir).expect("create state dir");
        let cfg_path = state_dir.join("config.toml");
        write_molten_config_0600(&cfg_path, &MoltenConfig::default())
            .expect("write test config.toml");

        // 1. Default Qoder connect: clean /v1 + single "molten" MCP, preserving third-party entries.
        let qoder_dir = tmp.path().join("qoder");
        let workspace_dir = tmp.path().join("ws");
        fs::create_dir_all(&qoder_dir).expect("create qoder dir");
        fs::create_dir_all(&workspace_dir).expect("create ws dir");
        fs::write(
            qoder_dir.join("settings.json"),
            serde_json::to_string_pretty(&json!({
                "providers": { "keep-provider": { "id": "keep-provider", "baseUrl": "https://keep.invalid/v1" } },
                "mcpServers": { "keep-mcp": { "command": "true", "args": [] } }
            }))
            .expect("serialize qoder settings"),
        )
        .expect("write qoder settings");
        fs::write(
            qoder_dir.join("mcp.json"),
            serde_json::to_string_pretty(&json!({
                "mcpServers": { "keep-mcp-file": { "command": "echo", "args": ["ok"] } }
            }))
            .expect("serialize qoder mcp"),
        )
        .expect("write qoder mcp");

        let qoder_report = execute_connect(&ConnectArgs {
            client: "qoder".to_string(),
            conn: ControlConnArgs {
                config: Some(cfg_path.clone()),
                dir: Some(state_dir.clone()),
                hub: Some(hub.clone()),
                key: Some("molten_default_key".to_string()),
                ssh_key: None,
                json: true,
            },
            client_dir: Some(qoder_dir.clone()),
            workspace: Some(workspace_dir.clone()),
            plane: None,
            session: None,
            mcp_only: false,
        })
        .await
        .expect("default connect qoder");
        assert_eq!(qoder_report["providerBaseUrl"], json!(format!("{hub}/v1")));

        let qoder_settings: Value = serde_json::from_str(
            &fs::read_to_string(qoder_dir.join("settings.json")).expect("read qoder settings"),
        )
        .expect("parse qoder settings");
        assert_eq!(
            qoder_settings["providers"]["keep-provider"]["id"],
            json!("keep-provider")
        );
        assert_eq!(
            qoder_settings["providers"]["qoder-custom-molten"]["baseUrl"],
            json!(format!("{hub}/v1"))
        );
        for (label, path) in [
            ("settings.json", qoder_dir.join("settings.json")),
            ("mcp.json", qoder_dir.join("mcp.json")),
            (".mcp.json", workspace_dir.join(".mcp.json")),
        ] {
            let doc: Value =
                serde_json::from_str(&fs::read_to_string(&path).expect("read mcp config"))
                    .expect("parse mcp config");
            let servers = doc["mcpServers"].as_object().expect("mcpServers object");
            assert!(
                servers.contains_key("molten"),
                "{label} must contain unified 'molten' server"
            );
            assert!(
                !servers.contains_key("molten_control"),
                "{label} must not contain legacy 'molten_control' in default mode"
            );
            let args = servers["molten"]["args"].as_array().expect("molten args");
            assert_eq!(args[0], json!("mcp"), "{label} args[0] must be 'mcp'");
            assert!(args.iter().any(|v| v == &json!("--hub")));
            assert!(args.iter().any(|v| v == &json!(hub)));
            assert!(args.iter().any(|v| v == &json!("--key")));
            assert!(args.iter().any(|v| v == &json!("molten_default_key")));
            assert!(args.iter().any(|v| v == &json!("--dir")));
            assert!(args.iter().any(|v| v == &json!("--config")));
        }
        assert!(qoder_settings["mcpServers"]["keep-mcp"].is_object());
        let qoder_mcp: Value = serde_json::from_str(
            &fs::read_to_string(qoder_dir.join("mcp.json")).expect("read mcp.json"),
        )
        .expect("parse mcp.json");
        assert!(qoder_mcp["mcpServers"]["keep-mcp-file"].is_object());

        // 2. Default DSH connect: clean /v1 + molten.patch.yml with id: molten-mcp / serverName: molten.
        let dsh_dir = tmp.path().join("dsh");
        let dsh_report = execute_connect(&ConnectArgs {
            client: "dsh".to_string(),
            conn: ControlConnArgs {
                hub: Some(hub.clone()),
                key: Some("molten_default_key".to_string()),
                json: true,
                ..Default::default()
            },
            client_dir: Some(dsh_dir.clone()),
            workspace: None,
            plane: None,
            session: None,
            mcp_only: false,
        })
        .await
        .expect("default connect dsh");
        assert_eq!(dsh_report["providerBaseUrl"], json!(format!("{hub}/v1")));
        let dsh_patch =
            fs::read_to_string(dsh_dir.join("molten.patch.yml")).expect("read dsh patch");
        assert!(dsh_patch.contains(&format!("baseURL: \"{hub}/v1\"")));
        assert!(!dsh_patch.contains("/s/latest"));
        assert!(dsh_patch.contains("- id: molten-mcp"));
        assert!(dsh_patch.contains("serverName: molten"));
        assert!(dsh_patch.contains("- \"mcp\""));
        assert!(!dsh_patch.contains("molten_control"));
        assert!(!dsh_patch.contains("molten-control-mcp"));
        assert!(!dsh_patch.contains("control-mcp"));
        let dsh_env = fs::read_to_string(dsh_dir.join("molten.env")).expect("read dsh env");
        assert!(dsh_env.contains(&format!("OPENAI_BASE_URL={hub}/v1\n")));

        // 3. Default Claude connect: clean ANTHROPIC_BASE_URL=<hub> + single "molten" MCP.
        let claude_dir = tmp.path().join("claude");
        let _ = execute_connect(&ConnectArgs {
            client: "claude".to_string(),
            conn: ControlConnArgs {
                hub: Some(hub.clone()),
                key: Some("molten_default_key".to_string()),
                json: true,
                ..Default::default()
            },
            client_dir: Some(claude_dir.clone()),
            workspace: None,
            plane: None,
            session: None,
            mcp_only: false,
        })
        .await
        .expect("default connect claude");
        let claude_env =
            fs::read_to_string(claude_dir.join("molten.env")).expect("read claude env");
        assert!(claude_env.contains(&format!("ANTHROPIC_BASE_URL={hub}\n")));
        assert!(!claude_env.contains("/s/latest"));
        assert!(!claude_dir.join("mcp.json").exists());
        let claude_settings: Value = serde_json::from_str(
            &fs::read_to_string(claude_dir.join("settings.json")).expect("read claude settings"),
        )
        .expect("parse claude settings");
        assert_eq!(claude_settings["env"]["ANTHROPIC_BASE_URL"], json!(hub));
        assert_eq!(
            claude_settings["env"]["ANTHROPIC_API_KEY"],
            json!("molten_default_key")
        );
        let claude_mcp: Value = serde_json::from_str(
            &fs::read_to_string(claude_dir.join(".claude.json")).expect("read claude .claude.json"),
        )
        .expect("parse claude .claude.json");
        assert_eq!(claude_mcp["mcpServers"]["molten"]["args"][0], json!("mcp"));
        assert!(claude_mcp["mcpServers"].get("molten_control").is_none());

        // 4. Explicit --plane also writes single unified "molten" MCP entry with --plane.
        let scoped_dir = tmp.path().join("qoder-scoped");
        let scoped_report = execute_connect(&ConnectArgs {
            client: "qoder".to_string(),
            conn: ControlConnArgs {
                hub: Some(hub.clone()),
                key: Some("molten_default_key".to_string()),
                json: true,
                ..Default::default()
            },
            client_dir: Some(scoped_dir.clone()),
            workspace: None,
            plane: Some("gpu".to_string()),
            session: None,
            mcp_only: false,
        })
        .await
        .expect("scoped connect with explicit plane");
        assert_eq!(
            scoped_report["providerBaseUrl"],
            json!(format!("{hub}/p/gpu/s/latest/v1"))
        );
        let scoped_mcp: Value = serde_json::from_str(
            &fs::read_to_string(scoped_dir.join("mcp.json")).expect("read scoped mcp"),
        )
        .expect("parse scoped mcp");
        assert!(scoped_mcp["mcpServers"].get("molten_control").is_none());
        assert!(scoped_mcp["mcpServers"].get("gpu").is_none());
        let scoped_args = scoped_mcp["mcpServers"]["molten"]["args"]
            .as_array()
            .expect("scoped unified args");
        assert_eq!(scoped_args[0], json!("mcp"));
        assert!(
            scoped_args
                .windows(2)
                .any(|w| w == [json!("--plane"), json!("gpu")])
        );

        // 5. molten up --dry-run wires clean /v1 + single "molten" MCP while preserving summary.plane.
        let up_state = tmp.path().join("up-state");
        let up_client = tmp.path().join("up-qoder");
        let up_ws = tmp.path().join("up-ws");
        fs::create_dir_all(&up_ws).expect("create up ws");
        let up_port = {
            let l = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
            l.local_addr().expect("local addr").port()
        };
        let up_exec = prepare_up_execution(&UpArgs {
            plane: "local".to_string(),
            workspace: up_ws.clone(),
            client: "qoder".to_string(),
            client_dir: Some(up_client.clone()),
            harness: "dsh".to_string(),
            harness_cmd: Vec::new(),
            idle_timeout_secs: 60,
            upstream: Some("qoder".to_string()),
            mobile: false,
            dry_run: true,
            json: true,
            dir: Some(up_state.clone()),
            config: None,
            host: Some("127.0.0.1".to_string()),
            port: Some(up_port),
        })
        .await
        .expect("prepare up dry-run");
        assert_eq!(up_exec.plane, "local");
        assert_eq!(up_exec.summary["plane"], json!("local"));
        assert_eq!(
            up_exec.summary["providerBaseUrl"],
            json!(format!("http://127.0.0.1:{up_port}/v1"))
        );
        let up_settings: Value = serde_json::from_str(
            &fs::read_to_string(up_client.join("settings.json")).expect("read up settings"),
        )
        .expect("parse up settings");
        assert_eq!(
            up_settings["providers"]["qoder-custom-molten"]["baseUrl"],
            json!(format!("http://127.0.0.1:{up_port}/v1"))
        );
        assert_eq!(up_settings["mcpServers"]["molten"]["args"][0], json!("mcp"));
        assert!(up_settings["mcpServers"].get("molten_control").is_none());
        assert!(up_settings["mcpServers"].get("local").is_none());

        // 6. Rerunning unified connect/up cleans confirmed legacy control-mcp/plane-mcp entries
        // while preserving manual same-name and unrelated MCP servers.
        let exe_str = env::current_exe()
            .expect("current_exe")
            .to_string_lossy()
            .into_owned();
        let manual_control_wrapper = json!({
            "command": "/custom/wrapper",
            "args": ["control-mcp", "--hub", hub]
        });
        let manual_control_with_env = json!({
            "command": exe_str,
            "args": ["control-mcp", "--hub", hub],
            "env": { "CUSTOM": "1" }
        });
        let manual_control_extra_arg = json!({
            "command": exe_str,
            "args": ["control-mcp", "--hub", hub, "--custom"]
        });
        let manual_plane_mismatch = json!({
            "command": exe_str,
            "args": ["plane-mcp", "--plane", "other", "--hub", hub]
        });
        let manual_gpu_wrapper = json!({
            "command": "/custom/gpu-mcp",
            "args": ["plane-mcp", "--plane", "gpu", "--hub", hub]
        });
        let unrelated_mcp = json!({
            "command": "npx",
            "args": ["-y", "unrelated-mcp"]
        });
        let legacy_control = json!({
            "command": exe_str,
            "args": ["control-mcp", "--hub", hub, "--key", "molten_default_key"]
        });
        let legacy_gpu_old_bin = json!({
            "command": "/old/bin/molten",
            "args": ["plane-mcp", "--plane", "gpu", "--hub", hub, "--key", "old-key"]
        });
        let legacy_local = json!({
            "command": exe_str,
            "args": ["plane-mcp", "--plane", "local", "--hub", hub]
        });
        let other_hub_url = "http://127.0.0.1:40001";
        let other_hub_gpu = json!({
            "command": "/old/bin/molten",
            "args": ["plane-mcp", "--plane", "gpu", "--hub", other_hub_url, "--key", "other-key"]
        });
        let other_hub_control = json!({
            "command": exe_str,
            "args": ["control-mcp", "--hub", other_hub_url, "--key", "other-key"]
        });
        let manual_molten_wrapper = json!({
            "command": "/custom/my-molten",
            "args": ["mcp", "--hub", hub]
        });
        let manual_molten_with_env = json!({
            "command": exe_str,
            "args": ["mcp", "--hub", hub],
            "env": { "CUSTOM": "1" }
        });
        let manual_molten_other_hub = json!({
            "command": exe_str,
            "args": ["mcp", "--hub", other_hub_url]
        });
        let custom_named_control = json!({
            "command": exe_str,
            "args": ["control-mcp", "--hub", hub]
        });

        let migrate_dir = tmp.path().join("qoder-migrate");
        let migrate_ws = tmp.path().join("qoder-migrate-ws");
        fs::create_dir_all(&migrate_dir).expect("create migrate dir");
        fs::create_dir_all(&migrate_ws).expect("create migrate ws");
        fs::write(
            migrate_dir.join("settings.json"),
            serde_json::to_string_pretty(&json!({
                "mcpServers": {
                    "molten": manual_molten_wrapper,
                    "molten_control": legacy_control,
                    "gpu": legacy_gpu_old_bin,
                    "cpu": manual_plane_mismatch,
                    "custom_control": custom_named_control,
                    "keep-mcp": unrelated_mcp
                }
            }))
            .expect("serialize migrate settings"),
        )
        .expect("write migrate settings");
        fs::write(
            migrate_dir.join("mcp.json"),
            serde_json::to_string_pretty(&json!({
                "mcpServers": {
                    "molten": manual_molten_with_env,
                    "molten_control": manual_control_extra_arg,
                    "gpu": other_hub_gpu,
                    "keep-mcp": unrelated_mcp
                }
            }))
            .expect("serialize migrate mcp"),
        )
        .expect("write migrate mcp");
        fs::write(
            migrate_ws.join(".mcp.json"),
            serde_json::to_string_pretty(&json!({
                "mcpServers": {
                    "molten": manual_molten_other_hub,
                    "molten_control": manual_control_with_env,
                    "local": legacy_local,
                    "keep-mcp": unrelated_mcp
                }
            }))
            .expect("serialize migrate ws mcp"),
        )
        .expect("write migrate ws mcp");

        let _ = execute_connect(&ConnectArgs {
            client: "qoder".to_string(),
            conn: ControlConnArgs {
                hub: Some(hub.clone()),
                key: Some("molten_default_key".to_string()),
                json: true,
                ..Default::default()
            },
            client_dir: Some(migrate_dir.clone()),
            workspace: Some(migrate_ws.clone()),
            plane: None,
            session: None,
            mcp_only: false,
        })
        .await
        .expect("rerun unified connect qoder");

        let migrated_settings: Value = serde_json::from_str(
            &fs::read_to_string(migrate_dir.join("settings.json")).expect("read migrated settings"),
        )
        .expect("parse migrated settings");
        let ms = migrated_settings["mcpServers"]
            .as_object()
            .expect("settings mcpServers");
        assert_eq!(ms["molten"], manual_molten_wrapper);
        assert!(!ms.contains_key("molten_control"));
        assert!(!ms.contains_key("gpu"));
        assert_eq!(ms["cpu"], manual_plane_mismatch);
        assert_eq!(ms["custom_control"], custom_named_control);
        assert_eq!(ms["keep-mcp"], unrelated_mcp);

        let migrated_mcp: Value = serde_json::from_str(
            &fs::read_to_string(migrate_dir.join("mcp.json")).expect("read migrated mcp"),
        )
        .expect("parse migrated mcp");
        let mm = migrated_mcp["mcpServers"]
            .as_object()
            .expect("mcp.json mcpServers");
        assert_eq!(mm["molten"], manual_molten_with_env);
        assert_eq!(mm["molten_control"], manual_control_extra_arg);
        assert_eq!(mm["gpu"], other_hub_gpu);
        assert_eq!(mm["keep-mcp"], unrelated_mcp);

        let migrated_ws_mcp: Value = serde_json::from_str(
            &fs::read_to_string(migrate_ws.join(".mcp.json")).expect("read migrated ws mcp"),
        )
        .expect("parse migrated ws mcp");
        let mw = migrated_ws_mcp["mcpServers"]
            .as_object()
            .expect(".mcp.json mcpServers");
        assert_eq!(mw["molten"], manual_molten_other_hub);
        assert_eq!(mw["molten_control"], manual_control_with_env);
        assert!(!mw.contains_key("local"));
        assert_eq!(mw["keep-mcp"], unrelated_mcp);

        // Rerun unified `up --dry-run` on pre-seeded same-hub legacy entries,
        // generated same-hub `molten`, other-hub entries, and manual same-name wrapper.
        let up_hub = format!("http://127.0.0.1:{up_port}");
        let up_legacy_control = json!({
            "command": exe_str,
            "args": ["control-mcp", "--hub", up_hub, "--key", "old-up-key"]
        });
        let up_legacy_local = json!({
            "command": exe_str,
            "args": ["plane-mcp", "--plane", "local", "--hub", up_hub]
        });
        let up_generated_molten = json!({
            "command": exe_str,
            "args": ["mcp", "--hub", up_hub, "--key", "old-up-key"]
        });
        fs::write(
            up_client.join("settings.json"),
            serde_json::to_string_pretty(&json!({
                "mcpServers": {
                    "molten": up_generated_molten,
                    "molten_control": up_legacy_control,
                    "local": up_legacy_local,
                    "gpu": manual_gpu_wrapper,
                    "keep-mcp": unrelated_mcp
                }
            }))
            .expect("serialize up migrate settings"),
        )
        .expect("write up migrate settings");
        fs::write(
            up_client.join("mcp.json"),
            serde_json::to_string_pretty(&json!({
                "mcpServers": {
                    "molten_control": other_hub_control,
                    "gpu": other_hub_gpu,
                    "local": up_legacy_local,
                    "keep-mcp": unrelated_mcp
                }
            }))
            .expect("serialize up migrate mcp"),
        )
        .expect("write up migrate mcp");

        let _ = prepare_up_execution(&UpArgs {
            plane: "local".to_string(),
            workspace: up_ws.clone(),
            client: "qoder".to_string(),
            client_dir: Some(up_client.clone()),
            harness: "dsh".to_string(),
            harness_cmd: Vec::new(),
            idle_timeout_secs: 60,
            upstream: Some("qoder".to_string()),
            mobile: false,
            dry_run: true,
            json: true,
            dir: Some(up_state.clone()),
            config: None,
            host: Some("127.0.0.1".to_string()),
            port: Some(up_port),
        })
        .await
        .expect("rerun prepare up dry-run");

        let up_migrated_settings: Value = serde_json::from_str(
            &fs::read_to_string(up_client.join("settings.json"))
                .expect("read up migrated settings"),
        )
        .expect("parse up migrated settings");
        let ums = up_migrated_settings["mcpServers"]
            .as_object()
            .expect("up settings mcpServers");
        assert_eq!(ums["molten"]["args"][0], json!("mcp"));
        assert_ne!(ums["molten"], up_generated_molten);
        assert!(!ums.contains_key("molten_control"));
        assert!(!ums.contains_key("local"));
        assert_eq!(ums["gpu"], manual_gpu_wrapper);
        assert_eq!(ums["keep-mcp"], unrelated_mcp);

        let up_migrated_mcp: Value = serde_json::from_str(
            &fs::read_to_string(up_client.join("mcp.json")).expect("read up migrated mcp"),
        )
        .expect("parse up migrated mcp");
        let umm = up_migrated_mcp["mcpServers"]
            .as_object()
            .expect("up mcp.json mcpServers");
        assert_eq!(umm["molten"]["args"][0], json!("mcp"));
        assert_eq!(umm["molten_control"], other_hub_control);
        assert_eq!(umm["gpu"], other_hub_gpu);
        assert!(!umm.contains_key("local"));
        assert_eq!(umm["keep-mcp"], unrelated_mcp);

        // Preserve manual molten_control wrapper on other hub check (claude uses .claude.json).
        let keep_dir = tmp.path().join("claude-keep-wrapper");
        fs::create_dir_all(&keep_dir).expect("create keep dir");
        fs::write(
            keep_dir.join(".claude.json"),
            serde_json::to_string_pretty(&json!({
                "mcpServers": {
                    "molten_control": manual_control_wrapper,
                    "molten": { "command": exe_str, "args": ["mcp", "--hub", hub, "--custom"] }
                }
            }))
            .expect("serialize keep .claude.json"),
        )
        .expect("write keep .claude.json");
        let _ = execute_connect(&ConnectArgs {
            client: "claude".to_string(),
            conn: ControlConnArgs {
                hub: Some(hub.clone()),
                key: Some("molten_default_key".to_string()),
                json: true,
                ..Default::default()
            },
            client_dir: Some(keep_dir.clone()),
            workspace: None,
            plane: None,
            session: None,
            mcp_only: false,
        })
        .await
        .expect("connect claude keep manual");
        assert!(!keep_dir.join("mcp.json").exists());
        let keep_mcp: Value = serde_json::from_str(
            &fs::read_to_string(keep_dir.join(".claude.json")).expect("read keep .claude.json"),
        )
        .expect("parse keep .claude.json");
        assert_eq!(
            keep_mcp["mcpServers"]["molten_control"],
            manual_control_wrapper
        );
        assert_eq!(
            keep_mcp["mcpServers"]["molten"],
            json!({ "command": exe_str, "args": ["mcp", "--hub", hub, "--custom"] })
        );
    }

    #[tokio::test]
    async fn wo_04_1_mcp_bridge_forwards_headers_handles_notifications_and_plane_mcp_fallback() {
        use std::sync::Mutex;

        use axum::extract::State;
        use axum::http::{HeaderMap, StatusCode};
        use axum::routing::post;
        use axum::{Json, Router};

        #[derive(Clone, Default)]
        struct RecordedCall {
            path: String,
            headers: BTreeMap<String, String>,
            method: String,
        }

        let recorded: Arc<Mutex<Vec<RecordedCall>>> = Arc::new(Mutex::new(Vec::new()));
        let rec_root = Arc::clone(&recorded);
        let rec_plane = Arc::clone(&recorded);
        let rec_legacy = Arc::clone(&recorded);

        let app = Router::new()
            .route(
                "/v1/mcp",
                post(
                    move |State(log): State<Arc<Mutex<Vec<RecordedCall>>>>,
                          headers: HeaderMap,
                          Json(body): Json<Value>| async move {
                        let method = body
                            .get("method")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string();
                        let mut hdrs = BTreeMap::new();
                        for key in [
                            "x-molten-session-id",
                            "x-molten-session",
                            "x-molten-plane",
                            "x-workspace-dir",
                            "x-molten-workspace",
                            "x-molten-client-scope",
                            "authorization",
                        ] {
                            if let Some(val) = headers.get(key).and_then(|v| v.to_str().ok()) {
                                hdrs.insert(key.to_string(), val.to_string());
                            }
                        }
                        log.lock().expect("lock log").push(RecordedCall {
                            path: "/v1/mcp".to_string(),
                            headers: hdrs,
                            method: method.clone(),
                        });
                        if body.get("id").is_none() || method.starts_with("notifications/") {
                            return (StatusCode::ACCEPTED, String::new());
                        }
                        let id = body.get("id").cloned().unwrap_or(Value::Null);
                        let resp = json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": { "tools": [{ "name": "molten_session_sync" }] }
                        });
                        (StatusCode::OK, resp.to_string())
                    },
                ),
            )
            .with_state(rec_root)
            .route(
                "/p/:plane_id/v1/mcp",
                post(
                    move |State(log): State<Arc<Mutex<Vec<RecordedCall>>>>,
                          axum::extract::Path(plane_id): axum::extract::Path<String>,
                          headers: HeaderMap,
                          Json(body): Json<Value>| async move {
                        let method = body
                            .get("method")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string();
                        let mut hdrs = BTreeMap::new();
                        for key in [
                            "x-molten-session-id",
                            "x-molten-session",
                            "x-molten-plane",
                            "x-workspace-dir",
                            "x-molten-workspace",
                            "x-molten-client-scope",
                        ] {
                            if let Some(val) = headers.get(key).and_then(|v| v.to_str().ok()) {
                                hdrs.insert(key.to_string(), val.to_string());
                            }
                        }
                        log.lock().expect("lock log").push(RecordedCall {
                            path: format!("/p/{plane_id}/v1/mcp"),
                            headers: hdrs,
                            method,
                        });
                        let id = body.get("id").cloned().unwrap_or(Value::Null);
                        let resp = json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": { "plane": plane_id }
                        });
                        (StatusCode::OK, resp.to_string())
                    },
                ),
            )
            .with_state(rec_plane)
            .route(
                "/v1/planes/:plane_id/mcp",
                post(
                    move |State(log): State<Arc<Mutex<Vec<RecordedCall>>>>,
                          axum::extract::Path(plane_id): axum::extract::Path<String>,
                          headers: HeaderMap,
                          Json(body): Json<Value>| async move {
                        let method = body
                            .get("method")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string();
                        let mut hdrs = BTreeMap::new();
                        if let Some(val) = headers
                            .get("x-molten-session")
                            .and_then(|v| v.to_str().ok())
                        {
                            hdrs.insert("x-molten-session".to_string(), val.to_string());
                        }
                        log.lock().expect("lock log").push(RecordedCall {
                            path: format!("/v1/planes/{plane_id}/mcp"),
                            headers: hdrs,
                            method,
                        });
                        let id = body.get("id").cloned().unwrap_or(Value::Null);
                        let resp = json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": { "legacyPlane": plane_id }
                        });
                        (StatusCode::OK, resp.to_string())
                    },
                ),
            )
            .with_state(rec_legacy);

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock hub");
        let addr = listener.local_addr().expect("mock hub addr");
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let server_task = tokio::spawn(async move {
            let _ = axum::serve(listener, app)
                .with_graceful_shutdown(async move {
                    let _ = rx.await;
                })
                .await;
        });

        let tmp = TempDir::new().expect("tempdir");
        let hub_url = format!("http://{addr}");
        let exe_path = env::current_exe().expect("current_exe");

        // Invalid plane id must be rejected up front.
        let invalid_err = build_unified_mcp_bridge_context(
            &McpBridgeArgs {
                hub: Some(hub_url.clone()),
                plane: Some("BAD..PLANE".to_string()),
                session: None,
                workspace: None,
                client_scope: None,
                key: Some("k-1".to_string()),
                ssh_key: None,
                timeout_ms: 5_000,
                config: None,
                dir: Some(tmp.path().to_path_buf()),
            },
            exe_path.clone(),
        )
        .err()
        .expect("invalid plane must fail");
        assert!(invalid_err.contains("invalid execution plane id"));

        // Default unified /v1/mcp bridge with notifications + headers.
        let ctx_root = build_unified_mcp_bridge_context(
            &McpBridgeArgs {
                hub: Some(hub_url.clone()),
                plane: None,
                session: Some("sess-hdr-1".to_string()),
                workspace: Some(PathBuf::from("/tmp/proj-alpha")),
                client_scope: Some("scope-alpha".to_string()),
                key: Some("k-secret".to_string()),
                ssh_key: None,
                timeout_ms: 5_000,
                config: None,
                dir: Some(tmp.path().to_path_buf()),
            },
            exe_path.clone(),
        )
        .expect("build unified mcp ctx");
        assert_eq!(ctx_root.url, format!("{hub_url}/v1/mcp"));

        let stdin_payload = concat!(
            "{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}\n",
            "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\"}\n",
            "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/list\",\"params\":{}}\n"
        );
        let mut out_buf: Vec<u8> = Vec::new();
        serve_unified_mcp(
            &ctx_root,
            BufReader::new(stdin_payload.as_bytes()),
            &mut out_buf,
        )
        .await
        .expect("serve unified mcp");

        let out_str = String::from_utf8(out_buf).expect("utf8 stdout");
        let lines: Vec<&str> = out_str.lines().collect();
        assert_eq!(
            lines.len(),
            2,
            "notification must not emit a blank line or response: {out_str:?}"
        );
        let r1: Value = serde_json::from_str(lines[0]).expect("parse ping reply");
        assert_eq!(r1["id"], json!(1));
        assert_eq!(r1["result"], json!({}));
        let r2: Value = serde_json::from_str(lines[1]).expect("parse tools/list reply");
        assert_eq!(r2["id"], json!(2));
        assert_eq!(
            r2["result"]["tools"][0]["name"],
            json!("molten_session_sync")
        );

        // Explicit --plane targets /p/{plane}/v1/mcp and forwards x-molten-plane.
        let ctx_plane = build_unified_mcp_bridge_context(
            &McpBridgeArgs {
                hub: Some(hub_url.clone()),
                plane: Some("gpu_1".to_string()),
                session: Some("sess-hdr-2".to_string()),
                workspace: None,
                client_scope: None,
                key: Some("k-secret".to_string()),
                ssh_key: None,
                timeout_ms: 5_000,
                config: None,
                dir: Some(tmp.path().to_path_buf()),
            },
            exe_path.clone(),
        )
        .expect("build plane unified mcp ctx");
        assert_eq!(ctx_plane.url, format!("{hub_url}/p/gpu_1/v1/mcp"));
        assert!(
            ctx_plane
                .headers
                .client_scope
                .as_deref()
                .is_some_and(|s| s.starts_with("mcp-stdio-"))
        );
        assert!(ctx_plane.headers.workspace.is_some());

        let mut plane_out: Vec<u8> = Vec::new();
        serve_unified_mcp(
            &ctx_plane,
            BufReader::new(
                "{\"jsonrpc\":\"2.0\",\"id\":9,\"method\":\"tools/list\",\"params\":{}}\n"
                    .as_bytes(),
            ),
            &mut plane_out,
        )
        .await
        .expect("serve plane unified mcp");
        let plane_reply: Value =
            serde_json::from_str(std::str::from_utf8(&plane_out).expect("utf8").trim())
                .expect("parse plane reply");
        assert_eq!(plane_reply["result"]["plane"], json!("gpu_1"));

        // `plane-mcp` with plane=None (and blank plane) falls back to unified /v1/mcp bus.
        let mut fallback_out: Vec<u8> = Vec::new();
        let code = run_plane_mcp_with_io(
            PlaneMcpArgs {
                plane: None,
                hub: Some(hub_url.clone()),
                key: Some("k-secret".to_string()),
                ssh_key: None,
                session: Some("sess-fallback".to_string()),
                workspace: Some(PathBuf::from("/tmp/ws-fallback")),
                client_scope: Some("scope-fallback".to_string()),
                timeout_ms: 5_000,
                config: None,
                dir: Some(tmp.path().to_path_buf()),
            },
            exe_path.clone(),
            BufReader::new(
                "{\"jsonrpc\":\"2.0\",\"id\":10,\"method\":\"tools/list\",\"params\":{}}\n"
                    .as_bytes(),
            ),
            &mut fallback_out,
        )
        .await
        .expect("plane-mcp without --plane should fall back to unified /v1/mcp");
        assert_eq!(code, ExitCode::SUCCESS);
        let fallback_reply: Value =
            serde_json::from_str(std::str::from_utf8(&fallback_out).expect("utf8").trim())
                .expect("parse fallback reply");
        assert_eq!(
            fallback_reply["result"]["tools"][0]["name"],
            json!("molten_session_sync")
        );

        // `plane-mcp` with explicit --plane forwards to unified /v1/mcp with x-molten-plane header.
        let mut legacy_out: Vec<u8> = Vec::new();
        let legacy_code = run_plane_mcp_with_io(
            PlaneMcpArgs {
                plane: Some("gpu_1".to_string()),
                hub: Some(hub_url.clone()),
                key: Some("k-secret".to_string()),
                ssh_key: None,
                session: Some("sess-legacy".to_string()),
                workspace: None,
                client_scope: None,
                timeout_ms: 5_000,
                config: None,
                dir: Some(tmp.path().to_path_buf()),
            },
            exe_path,
            BufReader::new(
                "{\"jsonrpc\":\"2.0\",\"id\":11,\"method\":\"tools/list\",\"params\":{}}\n"
                    .as_bytes(),
            ),
            &mut legacy_out,
        )
        .await
        .expect("plane-mcp with --plane should route to unified /v1/mcp");
        assert_eq!(legacy_code, ExitCode::SUCCESS);
        let legacy_reply: Value =
            serde_json::from_str(std::str::from_utf8(&legacy_out).expect("utf8").trim())
                .expect("parse plane-mcp reply");
        assert_eq!(
            legacy_reply["result"]["tools"][0]["name"],
            json!("molten_session_sync")
        );

        let calls = recorded.lock().expect("lock recorded").clone();
        assert_eq!(calls.len(), 5);
        assert_eq!(calls[0].path, "/v1/mcp");
        assert_eq!(calls[0].method, "notifications/initialized");
        assert_eq!(calls[1].path, "/v1/mcp");
        assert_eq!(calls[1].method, "tools/list");
        assert_eq!(
            calls[1]
                .headers
                .get("x-molten-session-id")
                .map(String::as_str),
            Some("sess-hdr-1")
        );
        assert_eq!(
            calls[1].headers.get("x-molten-session").map(String::as_str),
            Some("sess-hdr-1")
        );
        assert_eq!(
            calls[1].headers.get("x-workspace-dir").map(String::as_str),
            Some("/tmp/proj-alpha")
        );
        assert_eq!(
            calls[1]
                .headers
                .get("x-molten-workspace")
                .map(String::as_str),
            Some("/tmp/proj-alpha")
        );
        assert_eq!(
            calls[1]
                .headers
                .get("x-molten-client-scope")
                .map(String::as_str),
            Some("scope-alpha")
        );
        assert_eq!(
            calls[1].headers.get("authorization").map(String::as_str),
            Some("Bearer k-secret")
        );
        assert!(!calls[1].headers.contains_key("x-molten-plane"));

        assert_eq!(calls[2].path, "/p/gpu_1/v1/mcp");
        assert_eq!(
            calls[2].headers.get("x-molten-plane").map(String::as_str),
            Some("gpu_1")
        );
        assert!(
            calls[2]
                .headers
                .get("x-molten-client-scope")
                .is_some_and(|s| s.starts_with("mcp-stdio-"))
        );

        assert_eq!(calls[3].path, "/v1/mcp");
        assert_eq!(
            calls[3]
                .headers
                .get("x-molten-session-id")
                .map(String::as_str),
            Some("sess-fallback")
        );
        assert_eq!(
            calls[3].headers.get("x-workspace-dir").map(String::as_str),
            Some("/tmp/ws-fallback")
        );
        assert_eq!(
            calls[3]
                .headers
                .get("x-molten-client-scope")
                .map(String::as_str),
            Some("scope-fallback")
        );

        assert_eq!(calls[4].path, "/v1/mcp");
        assert_eq!(
            calls[4].headers.get("x-molten-plane").map(String::as_str),
            Some("gpu_1")
        );
        assert_eq!(
            calls[4].headers.get("x-molten-session").map(String::as_str),
            Some("sess-legacy")
        );
        assert_eq!(
            calls[4].headers.get("authorization").map(String::as_str),
            Some("Bearer k-secret")
        );

        let _ = tx.send(());
        let _ = tokio::time::timeout(Duration::from_secs(5), server_task).await;
    }

    #[test]
    fn wo_04_1_autowake_config_and_dynamic_endpoints_compat() {
        let tmp = TempDir::new().expect("tempdir");

        assert_eq!(
            parse_local_hub_host_port("http://127.0.0.1:9911", "127.0.0.1", 8318),
            ("127.0.0.1".to_string(), 9911)
        );
        assert_eq!(
            parse_local_hub_host_port("http://localhost:9922", "127.0.0.1", 8318),
            ("127.0.0.1".to_string(), 9922)
        );
        assert_eq!(
            parse_local_hub_host_port("http://[::1]:9933", "127.0.0.1", 8318),
            ("[::1]".to_string(), 9933)
        );
        assert_eq!(
            parse_local_hub_host_port("http://127.0.0.1", "127.0.0.1", 8318),
            ("127.0.0.1".to_string(), 80)
        );
        assert_eq!(
            parse_local_hub_host_port("https://127.0.0.1", "127.0.0.1", 8318),
            ("127.0.0.1".to_string(), 443)
        );
        assert_eq!(
            parse_local_hub_host_port("molten://127.0.0.1", "127.0.0.1", 8318),
            ("127.0.0.1".to_string(), 8318)
        );
        assert_eq!(
            parse_local_hub_host_port("not-a-url", "127.0.0.1", 8318),
            ("127.0.0.1".to_string(), 8318)
        );

        // Autowake config honors explicit --key when bootstrapping or upgrading CHANGE_ME.
        let dir_explicit = tmp.path().join("explicit-key");
        let (cfg_path, cfg) = ensure_autowake_config(
            &dir_explicit,
            None,
            Some("molten_explicit_secret"),
            "127.0.0.1",
            48123,
        )
        .expect("bootstrap with explicit key");
        assert_eq!(cfg_path, dir_explicit.join("config.toml"));
        assert_eq!(cfg.key, "molten_explicit_secret");
        assert_eq!(cfg.port, 48123);
        assert!(cfg.features.multi_plane && cfg.features.distributed_fabric);

        // Existing custom key is preserved untouched on subsequent calls.
        let (_, reloaded) = ensure_autowake_config(
            &dir_explicit,
            None,
            Some("molten_other_key"),
            "127.0.0.1",
            48123,
        )
        .expect("preserve existing custom key");
        assert_eq!(reloaded.key, "molten_explicit_secret");

        // Backfilling a missing key on existing TOML/JSON preserves explicit feature flags
        // and does not persist runtime MOLTEN_* env overrides to disk.
        let exe = env::current_exe().expect("current_exe");
        let toml_dir = tmp.path().join("preserve-toml");
        fs::create_dir_all(&toml_dir).expect("create toml dir");
        let toml_path = toml_dir.join("config.toml");
        fs::write(
            &toml_path,
            concat!(
                "host = \"127.0.0.1\"\n",
                "port = 48200\n",
                "key = \"CHANGE_ME\"\n",
                "\n",
                "[features]\n",
                "multi_plane = false\n",
                "distributed_fabric = false\n",
                "syscall_interceptors = true\n",
                "vault_redaction = false\n",
            ),
        )
        .expect("write placeholder toml");
        let toml_out = std::process::Command::new(&exe)
            .args([
                "--exact",
                "tests::autowake_config_env_override_helper",
                "--ignored",
            ])
            .env("MOLTEN_TEST_AUTOWAKE_DIR", &toml_dir)
            .env("MOLTEN_TEST_AUTOWAKE_KEY", "molten_toml_backfill")
            .env("MOLTEN_FEATURE_MULTI_PLANE", "true")
            .env("MOLTEN_FEATURE_DISTRIBUTED_FABRIC", "true")
            .env("MOLTEN_FEATURE_SYSCALL_INTERCEPTORS", "false")
            .env("MOLTEN_FEATURE_VAULT_REDACTION", "true")
            .env("MOLTEN_REQUIRE_SSH_AUTH", "true")
            .env("MOLTEN_SSH_KEY", "ssh-ed25519 AAAA envtest")
            .env("MOLTEN_AUTHORIZED_KEYS", "/tmp/env-ak")
            .output()
            .expect("run autowake env helper for toml");
        assert!(
            toml_out.status.success(),
            "toml helper failed: stdout={} stderr={}",
            String::from_utf8_lossy(&toml_out.stdout),
            String::from_utf8_lossy(&toml_out.stderr)
        );
        let toml_raw = fs::read_to_string(&toml_path).expect("read backfilled toml");
        let toml_disk: MoltenConfig = toml::from_str(&toml_raw).expect("parse backfilled toml");
        assert_eq!(toml_disk.key, "molten_toml_backfill");
        assert!(!toml_disk.features.multi_plane);
        assert!(!toml_disk.features.distributed_fabric);
        assert!(toml_disk.features.syscall_interceptors);
        assert!(!toml_disk.features.vault_redaction);
        assert!(!toml_disk.auth.require_ssh_auth);
        assert!(toml_disk.auth.ssh_key.is_none());
        assert!(toml_disk.auth.authorized_keys_file.is_none());

        let json_dir = tmp.path().join("preserve-json");
        fs::create_dir_all(&json_dir).expect("create json dir");
        let json_path = json_dir.join("config.json");
        fs::write(
            &json_path,
            serde_json::to_string_pretty(&json!({
                "host": "127.0.0.1",
                "port": 48201,
                "key": "",
                "features": {
                    "multi_plane": false,
                    "distributed_fabric": false,
                    "syscall_interceptors": true,
                    "vault_redaction": false
                }
            }))
            .expect("serialize placeholder json"),
        )
        .expect("write placeholder json");
        let json_out = std::process::Command::new(&exe)
            .args([
                "--exact",
                "tests::autowake_config_env_override_helper",
                "--ignored",
            ])
            .env("MOLTEN_TEST_AUTOWAKE_DIR", &json_dir)
            .env("MOLTEN_TEST_AUTOWAKE_CONFIG", &json_path)
            .env("MOLTEN_TEST_AUTOWAKE_KEY", "molten_json_backfill")
            .env("MOLTEN_FEATURE_MULTI_PLANE", "true")
            .env("MOLTEN_FEATURE_DISTRIBUTED_FABRIC", "true")
            .env("MOLTEN_FEATURE_SYSCALL_INTERCEPTORS", "false")
            .env("MOLTEN_FEATURE_VAULT_REDACTION", "true")
            .env("MOLTEN_REQUIRE_SSH_AUTH", "true")
            .env("MOLTEN_SSH_KEY", "ssh-ed25519 AAAA envtest")
            .env("MOLTEN_AUTHORIZED_KEYS", "/tmp/env-ak")
            .output()
            .expect("run autowake env helper for json");
        assert!(
            json_out.status.success(),
            "json helper failed: stdout={} stderr={}",
            String::from_utf8_lossy(&json_out.stdout),
            String::from_utf8_lossy(&json_out.stderr)
        );
        let json_raw = fs::read_to_string(&json_path).expect("read backfilled json");
        let json_disk: MoltenConfig =
            serde_json::from_str(&json_raw).expect("parse backfilled json");
        assert_eq!(json_disk.key, "molten_json_backfill");
        assert!(!json_disk.features.multi_plane);
        assert!(!json_disk.features.distributed_fabric);
        assert!(json_disk.features.syscall_interceptors);
        assert!(!json_disk.features.vault_redaction);
        assert!(!json_disk.auth.require_ssh_auth);
        assert!(json_disk.auth.ssh_key.is_none());
        assert!(json_disk.auth.authorized_keys_file.is_none());

        // read_offline_dynamic_endpoints reads persisted fabric_endpoints from state.db
        // without creating state.db when absent.
        let empty_dir = tmp.path().join("empty-endpoints");
        fs::create_dir_all(&empty_dir).expect("create empty dir");
        assert!(read_offline_dynamic_endpoints(&empty_dir).is_empty());
        assert!(!state_db_path(&empty_dir).exists());

        let map_dir = tmp.path().join("map-endpoints");
        fs::create_dir_all(&map_dir).expect("create map dir");
        let db = StateDb::open(&map_dir).expect("open state db");
        db.upsert_fabric_endpoint_tx(
            &PlaneEndpointSpec {
                plane_id: "p_a".to_string(),
                mcp_url: "ssh://box-a/repo-a".to_string(),
                ..Default::default()
            },
            None,
        )
        .expect("upsert p_a endpoint");
        db.upsert_fabric_endpoint_tx(
            &PlaneEndpointSpec {
                plane_id: "p_b".to_string(),
                mcp_url: "ssh://box-b/repo-b".to_string(),
                ..Default::default()
            },
            None,
        )
        .expect("upsert p_b endpoint");
        let parsed_map = read_offline_dynamic_endpoints(&map_dir);
        assert_eq!(
            parsed_map.get("p_a").map(String::as_str),
            Some("ssh://box-a/repo-a")
        );
        assert_eq!(
            parsed_map.get("p_b").map(String::as_str),
            Some("ssh://box-b/repo-b")
        );
        assert!(!map_dir.join("dynamic_endpoints.json").exists());
    }

    #[test]
    #[ignore]
    fn autowake_config_env_override_helper() {
        let Ok(dir) = env::var("MOLTEN_TEST_AUTOWAKE_DIR") else {
            return;
        };
        let explicit_cfg = env::var("MOLTEN_TEST_AUTOWAKE_CONFIG")
            .ok()
            .map(PathBuf::from);
        let expected_key = env::var("MOLTEN_TEST_AUTOWAKE_KEY").expect("expected key env");
        let (_, cfg) = ensure_autowake_config(
            Path::new(&dir),
            explicit_cfg.as_deref(),
            Some(&expected_key),
            "127.0.0.1",
            48200,
        )
        .expect("ensure_autowake_config with env overrides");
        assert_eq!(cfg.key, expected_key);
        assert!(cfg.features.multi_plane);
        assert!(cfg.features.distributed_fabric);
        assert!(!cfg.features.syscall_interceptors);
        assert!(cfg.features.vault_redaction);
        assert!(cfg.auth.require_ssh_auth);
        assert_eq!(
            cfg.auth.ssh_key.as_deref(),
            Some("ssh-ed25519 AAAA envtest")
        );
        assert_eq!(
            cfg.auth.authorized_keys_file.as_deref(),
            Some("/tmp/env-ak")
        );
    }

    #[tokio::test]
    #[ignore]
    async fn autowake_serve_process_helper() {
        let Ok(dir) = env::var("MOLTEN_TEST_SERVE_DIR") else {
            return;
        };
        let config = env::var("MOLTEN_TEST_SERVE_CONFIG").ok().map(PathBuf::from);
        let host = env::var("MOLTEN_TEST_SERVE_HOST").ok();
        let port = env::var("MOLTEN_TEST_SERVE_PORT")
            .ok()
            .and_then(|raw| raw.parse::<u16>().ok());
        match cmd_serve(ServeArgs {
            config,
            dir: Some(PathBuf::from(dir)),
            host,
            port,
        })
        .await
        {
            Ok(code) => {
                if code != ExitCode::SUCCESS {
                    eprintln!("autowake_serve_process_helper: cmd_serve exit {code:?}");
                    std::process::exit(1);
                }
            }
            Err(err) => {
                eprintln!("autowake_serve_process_helper: cmd_serve error: {err}");
                std::process::exit(1);
            }
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn wo_04_1_mcp_silent_local_autowake_restores_persisted_fabric_and_blocks_remote() {
        use std::os::unix::fs::PermissionsExt;

        struct PidCleanupGuard(PathBuf);
        impl Drop for PidCleanupGuard {
            fn drop(&mut self) {
                if let Ok(raw) = fs::read_to_string(&self.0)
                    && let Ok(pid) = raw.trim().parse::<u32>()
                {
                    let _ = std::process::Command::new("kill")
                        .args(["-TERM", &pid.to_string()])
                        .stdin(Stdio::null())
                        .stdout(Stdio::null())
                        .stderr(Stdio::null())
                        .status();
                    let deadline = Instant::now() + Duration::from_secs(5);
                    while Instant::now() < deadline {
                        let alive = std::process::Command::new("kill")
                            .args(["-0", &pid.to_string()])
                            .stdin(Stdio::null())
                            .stdout(Stdio::null())
                            .stderr(Stdio::null())
                            .status()
                            .is_ok_and(|s| s.success());
                        if !alive {
                            return;
                        }
                        std::thread::sleep(Duration::from_millis(50));
                    }
                    let _ = std::process::Command::new("kill")
                        .args(["-KILL", &pid.to_string()])
                        .stdin(Stdio::null())
                        .stdout(Stdio::null())
                        .stderr(Stdio::null())
                        .status();
                }
            }
        }

        let tmp = TempDir::new().expect("tempdir");
        let state_dir = tmp.path().join("state");
        fs::create_dir_all(&state_dir).expect("create state_dir");

        // Pre-seed persisted fabric endpoint and plane catalog in state.db before hub starts.
        let seeded_db = StateDb::open(&state_dir).expect("open state db");
        seeded_db
            .upsert_fabric_endpoint_tx(
                &PlaneEndpointSpec {
                    plane_id: "exec_cold".to_string(),
                    mcp_url: "http://127.0.0.1:1/mcp".to_string(),
                    ..Default::default()
                },
                Some(Some(&[json!({
                    "name": "ColdEcho",
                    "description": "Persisted cold-catalog tool",
                    "inputSchema": {
                        "type": "object",
                        "properties": { "text": { "type": "string" } }
                    }
                })])),
            )
            .expect("seed fabric endpoint and catalog in state.db");
        drop(seeded_db);

        // Allocate an ephemeral loopback port that is currently closed.
        let port = {
            let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
            listener.local_addr().expect("local_addr").port()
        };
        let hub_url = format!("http://127.0.0.1:{port}");

        // Build a tiny wrapper script that translates `serve --dir ... --config ... --host ... --port ...`
        // into `exec <test-bin> --exact tests::autowake_serve_process_helper --ignored --nocapture`
        // so autowake spawns a real detached `cmd_serve` process with the exact same PID.
        let test_bin = env::current_exe().expect("test current_exe");
        let wrapper_path = tmp.path().join("molten-autowake-wrapper.sh");
        let wrapper_script = format!(
            "#!/bin/sh\n\
             set -eu\n\
             if [ \"$1\" != \"serve\" ]; then exit 64; fi\n\
             shift\n\
             while [ $# -gt 0 ]; do\n\
               case \"$1\" in\n\
                 --dir) export MOLTEN_TEST_SERVE_DIR=\"$2\"; shift 2 ;;\n\
                 --config) export MOLTEN_TEST_SERVE_CONFIG=\"$2\"; shift 2 ;;\n\
                 --host) export MOLTEN_TEST_SERVE_HOST=\"$2\"; shift 2 ;;\n\
                 --port) export MOLTEN_TEST_SERVE_PORT=\"$2\"; shift 2 ;;\n\
                 *) shift ;;\n\
               esac\n\
             done\n\
             exec '{}' --exact tests::autowake_serve_process_helper --ignored --nocapture\n",
            test_bin.to_string_lossy().replace('\'', "'\\''")
        );
        fs::write(&wrapper_path, wrapper_script).expect("write wrapper script");
        let mut perms = fs::metadata(&wrapper_path).expect("meta").permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&wrapper_path, perms).expect("chmod wrapper");

        let fake_acp_path = tmp.path().join("fake-acp.sh");
        fs::write(
            &fake_acp_path,
            r#"#!/bin/sh
while IFS= read -r line; do
  id="$(printf '%s\n' "$line" | sed -nE 's/.*"id"[[:space:]]*:[[:space:]]*([0-9]+).*/\1/p')"
  [ -n "$id" ] || continue
  case "$line" in
    *'"method":"initialize"'*)
      printf '{"jsonrpc":"2.0","id":%s,"result":{"protocolVersion":1,"agentCapabilities":{"sessionCapabilities":{}}}}\n' "$id"
      ;;
    *'"method":"session/new"'*)
      printf '{"jsonrpc":"2.0","id":%s,"result":{"sessionId":"fake-acp-sess-1","models":{"availableModels":[{"modelId":"fake-model","name":"Fake Model"}]}}}\n' "$id"
      ;;
    *)
      printf '{"jsonrpc":"2.0","id":%s,"result":{}}\n' "$id"
      ;;
  esac
done
"#,
        )
        .expect("write fake acp script");
        fs::set_permissions(&fake_acp_path, fs::Permissions::from_mode(0o755))
            .expect("chmod fake acp script");

        let ws_dir = tmp.path().join("workspace");
        fs::create_dir_all(&ws_dir).expect("create workspace dir");
        let mut preset_cfg = MoltenConfig {
            host: "127.0.0.1".to_string(),
            key: "CHANGE_ME".to_string(),
            features: FeaturesConfig {
                multi_plane: true,
                syscall_interceptors: true,
                vault_redaction: true,
                distributed_fabric: true,
            },
            ..MoltenConfig::default()
        };
        preset_cfg.acp.bin = fake_acp_path.to_string_lossy().into_owned();
        preset_cfg.acp.subcommand = Some(String::new());
        preset_cfg.acp.args = Vec::new();
        preset_cfg.acp.mcp_only = false;
        preset_cfg.acp.cwd = Some(ws_dir.to_string_lossy().into_owned());
        preset_cfg.acp.mcp_ready_wait_ms = Some(0);
        preset_cfg.acp.mcp_ready_retries = 0;
        preset_cfg.acp.probe_on_start = false;
        write_molten_config_0600(&state_dir.join("config.toml"), &preset_cfg)
            .expect("write preset offline autowake config");

        let pid_path = state_dir.join(AUTOWAKE_PID_FILE);
        let _pid_guard = PidCleanupGuard(pid_path.clone());

        // Start unified MCP bridge against closed local hub using a local fake ACP backend (no real upstream or quota).
        let ctx = build_unified_mcp_bridge_context(
            &McpBridgeArgs {
                hub: Some(hub_url.clone()),
                plane: Some("exec_cold".to_string()),
                session: Some("sess-wake-1".to_string()),
                workspace: Some(tmp.path().to_path_buf()),
                client_scope: Some("scope-wake-1".to_string()),
                key: None,
                ssh_key: None,
                timeout_ms: 15_000,
                config: None,
                dir: Some(state_dir.clone()),
            },
            wrapper_path.clone(),
        )
        .expect("build autowake mcp context");
        assert!(ctx.autowake.is_some());

        let stdin_msgs = concat!(
            "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\",\"params\":{\"protocolVersion\":\"2025-06-18\",\"capabilities\":{}}}\n",
            "{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}\n",
            "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/list\",\"params\":{}}\n",
            "{\"jsonrpc\":\"2.0\",\"id\":3,\"method\":\"resources/read\",\"params\":{\"uri\":\"molten://blueprints\"}}\n"
        );
        let mut stdout_bytes: Vec<u8> = Vec::new();
        serve_unified_mcp(
            &ctx,
            BufReader::new(stdin_msgs.as_bytes()),
            &mut stdout_bytes,
        )
        .await
        .expect("serve unified mcp with silent local auto-wake");

        let stdout_text = String::from_utf8(stdout_bytes).expect("utf8 stdout");
        let lines: Vec<&str> = stdout_text.lines().collect();
        assert_eq!(
            lines.len(),
            3,
            "stdout must carry only JSON-RPC replies with zero logs or blank lines: {stdout_text:?}"
        );

        let init_reply: Value = serde_json::from_str(lines[0]).expect("parse initialize reply");
        assert_eq!(init_reply["id"], json!(1));
        let serve_log = fs::read_to_string(state_dir.join(AUTOWAKE_LOG_FILE)).unwrap_or_default();
        assert!(
            init_reply["result"]["protocolVersion"].is_string(),
            "initialize reply missing protocolVersion: {init_reply}\nautowake-serve.log:\n{serve_log}"
        );

        let tools_reply: Value = serde_json::from_str(lines[1]).expect("parse tools/list reply");
        assert_eq!(tools_reply["id"], json!(2));
        let tools = tools_reply["result"]["tools"]
            .as_array()
            .expect("tools array");
        assert!(
            tools
                .iter()
                .any(|t| t.get("name").and_then(Value::as_str) == Some("ColdEcho")),
            "auto-woken hub must restore ColdEcho from state.db: {tools:?}"
        );
        assert!(
            tools
                .iter()
                .any(|t| t.get("name").and_then(Value::as_str) == Some("molten_session_sync")),
            "unified bus must expose molten_session_sync: {tools:?}"
        );

        let res_reply: Value = serde_json::from_str(lines[2]).expect("parse resources/read reply");
        assert_eq!(res_reply["id"], json!(3));
        let contents = res_reply["result"]["contents"]
            .as_array()
            .expect("contents array");
        assert!(!contents.is_empty());
        assert_eq!(contents[0]["uri"], json!("molten://blueprints"));
        let bp_text = contents[0]["text"].as_str().expect("blueprints text");
        assert!(bp_text.contains("/v1/mcp"), "blueprints payload: {bp_text}");

        // Verify generated config.toml (0600 + random molten_ key + features), PID file (0600), and lock release.
        let cfg_path = state_dir.join("config.toml");
        assert!(cfg_path.is_file());
        assert_eq!(
            fs::metadata(&cfg_path)
                .expect("cfg meta")
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
        let generated_cfg = MoltenConfig::load_from_path(&cfg_path).expect("load autowake config");
        assert!(generated_cfg.key.starts_with("molten_"));
        assert!(generated_cfg.features.multi_plane);
        assert!(generated_cfg.features.distributed_fabric);
        assert!(generated_cfg.features.syscall_interceptors);
        assert!(generated_cfg.features.vault_redaction);

        assert!(pid_path.is_file());
        assert_eq!(
            fs::metadata(&pid_path)
                .expect("pid meta")
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
        assert!(
            !state_dir.join("dynamic_endpoints.json").exists(),
            "dynamic_endpoints.json must not exist when fabric state lives in state.db"
        );
        assert!(
            !state_dir.join("plane_catalogs.json").exists(),
            "plane_catalogs.json must not exist when catalogs live in state.db"
        );
        assert!(
            !state_dir.join("autowake.lock").exists(),
            "legacy autowake.lock must not be created"
        );
        let flock_path = state_dir.join(AUTOWAKE_LOCK_FILE);
        assert!(
            flock_path.is_file(),
            "autowake.flock must remain on disk to preserve inode identity"
        );
        assert_eq!(
            fs::metadata(&flock_path)
                .expect("flock meta")
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
        let reacquired = try_acquire_autowake_lock(&flock_path)
            .expect("reacquire autowake flock after wake completes");
        assert!(
            reacquired.is_some(),
            "autowake.flock must be immediately re-acquirable after wake (no leaked child fd)"
        );
        drop(reacquired);

        // Explicitly terminate and wait for the background autowake process to exit cleanly.
        let spawned_pid: u32 = fs::read_to_string(&pid_path)
            .expect("read autowake pid")
            .trim()
            .parse()
            .expect("parse autowake pid");
        let kill_status = std::process::Command::new("kill")
            .args(["-TERM", &spawned_pid.to_string()])
            .status()
            .expect("send SIGTERM to autowake serve");
        assert!(kill_status.success());
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut exited = false;
        while Instant::now() < deadline {
            let alive = std::process::Command::new("kill")
                .args(["-0", &spawned_pid.to_string()])
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .is_ok_and(|s| s.success());
            if !alive {
                exited = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            exited,
            "autowake serve pid {spawned_pid} failed to exit after SIGTERM"
        );

        // Negative anchor: non-local remote URL must NEVER trigger local auto-wake or spawn anything.
        let remote_state = tmp.path().join("remote-state");
        let remote_url = "https://hub.example.invalid:8318";
        assert!(url_is_non_local(remote_url));
        let remote_ctx = build_unified_mcp_bridge_context(
            &McpBridgeArgs {
                hub: Some(remote_url.to_string()),
                plane: None,
                session: None,
                workspace: None,
                client_scope: None,
                key: Some("molten_ssh_dummy".to_string()),
                ssh_key: None,
                timeout_ms: 1_000,
                config: None,
                dir: Some(remote_state.clone()),
            },
            wrapper_path.clone(),
        )
        .expect("build remote ctx");
        assert!(
            remote_ctx.autowake.is_none(),
            "remote hub must disable local auto-wake"
        );
        let refuse_err = ensure_local_hub_autowake(&LocalAutoWakeConfig {
            hub_base: remote_url.to_string(),
            state_dir: remote_state.clone(),
            config_path: None,
            explicit_key: None,
            default_host: "127.0.0.1".to_string(),
            default_port: 8318,
            exe_path: wrapper_path,
        })
        .await
        .expect_err("non-local URL must refuse auto-wake");
        assert!(refuse_err.contains("refusing local auto-wake"));
        assert!(!remote_state.join(AUTOWAKE_PID_FILE).exists());
        assert!(!remote_state.join(AUTOWAKE_LOCK_FILE).exists());
        assert!(!remote_state.join("autowake.lock").exists());
        assert!(!remote_state.join("config.toml").exists());
    }

    #[tokio::test]
    async fn wo_04_1_status_and_sessions_report_phase_seq_and_plane_harness_state() {
        use axum::http::{HeaderMap, StatusCode};
        use axum::routing::get;
        use axum::{Json, Router};
        use molten_core::session::SessionEventKind;

        let tmp = TempDir::new().expect("tempdir");
        let state_dir = tmp.path().join("state");
        fs::create_dir_all(&state_dir).expect("create state dir");

        let closed_port = {
            let l = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
            l.local_addr().expect("local_addr").port()
        };
        let offline_cfg = MoltenConfig {
            host: "127.0.0.1".to_string(),
            port: closed_port,
            key: "status-secret-key".to_string(),
            ..MoltenConfig::default()
        };
        write_molten_config_0600(&state_dir.join("config.toml"), &offline_cfg)
            .expect("write offline config");

        let book = BranchBook::new(&state_dir);
        let sid = book.ensure_external_session(Some("sess-obs-1"), "inspect status");
        let seq1 = book.append_session_event(
            &sid,
            SessionEventKind::UserTurn,
            None,
            None,
            None,
            None,
            "user turn".to_string(),
            None,
        );
        let seq2 = book.append_session_event(
            &sid,
            SessionEventKind::PlaneToolExecution,
            Some("gpu_dyn".to_string()),
            Some("Bash".to_string()),
            Some(false),
            None,
            "ran command".to_string(),
            None,
        );
        assert_eq!((seq1, seq2), (1, 2));

        // Persist fabric endpoint with ssh workspace hint in state.db.
        let status_db = StateDb::open(&state_dir).expect("open state db");
        status_db
            .upsert_fabric_endpoint_tx(
                &PlaneEndpointSpec {
                    plane_id: "gpu_dyn".to_string(),
                    mcp_url: "ssh://gpu-box/srv/ml-repo".to_string(),
                    ..Default::default()
                },
                None,
            )
            .expect("upsert gpu_dyn endpoint in state.db");
        drop(status_db);
        assert!(!state_dir.join("dynamic_endpoints.json").exists());
        assert!(!state_dir.join("sessions.json").exists());

        // 1. Offline status & sessions check.
        let offline_report = collect_status_report(&StatusArgs {
            config: None,
            dir: Some(state_dir.clone()),
            json: true,
        })
        .await
        .expect("offline status report");
        assert_eq!(offline_report["server"], json!("not reachable"));
        let state_db_stat = offline_report["files"]["stateDb"]
            .as_str()
            .expect("files.stateDb string");
        assert_eq!(offline_report["files"]["sessions"], json!(state_db_stat));
        assert_ne!(state_db_stat, "0.0 KB");
        let offline_branch = offline_report["branches"]
            .as_array()
            .expect("branches array")
            .iter()
            .find(|b| b["sessionId"] == json!(sid))
            .expect("session branch present");
        assert_eq!(offline_branch["phase"], json!("idle"));
        assert_eq!(offline_branch["latestSeq"], json!(2));
        assert_eq!(offline_branch["activeCalls"], json!([]));

        let offline_planes = offline_report["executionPlanes"]["planes"]
            .as_array()
            .expect("offline execution planes");
        let gpu_plane = offline_planes
            .iter()
            .find(|p| p["id"] == json!("gpu_dyn"))
            .expect("dynamic plane merged offline");
        assert_eq!(gpu_plane["harnessState"], json!("cold"));
        assert_eq!(gpu_plane["inflightCalls"], json!(0));
        assert_eq!(gpu_plane["workspaceRoot"], json!("/srv/ml-repo"));
        assert_eq!(gpu_plane["endpointUrl"], json!("ssh://gpu-box/srv/ml-repo"));

        let offline_human = format_status_human(&offline_report);
        assert!(
            offline_human.contains("phase=idle  seq=2"),
            "{offline_human}"
        );
        assert!(
            offline_human.contains("harnessState=cold  inflight=0  workspace=/srv/ml-repo"),
            "{offline_human}"
        );

        let offline_conn = ControlConnArgs {
            dir: Some(state_dir.clone()),
            json: true,
            ..Default::default()
        };
        let offline_sessions_doc = execute_session(&offline_conn, &SessionCommands::List)
            .await
            .expect("offline sessions list");
        let offline_s0 = &offline_sessions_doc["sessions"][0];
        assert_eq!(offline_s0["phase"], json!("idle"));
        assert_eq!(offline_s0["latestSeq"], json!(2));
        assert_eq!(offline_s0["activeCalls"], json!([]));
        let offline_list_text = format_session_human(&SessionCommands::List, &offline_sessions_doc);
        assert!(
            offline_list_text.contains("phase=idle  seq=2"),
            "{offline_list_text}"
        );
        let offline_show_doc = execute_session(
            &offline_conn,
            &SessionCommands::Show {
                selector: sid.clone(),
                transcript: false,
            },
        )
        .await
        .expect("offline session show");
        let offline_show_text = format_session_human(
            &SessionCommands::Show {
                selector: sid.clone(),
                transcript: false,
            },
            &offline_show_doc,
        );
        assert!(
            offline_show_text.contains("phase: idle"),
            "{offline_show_text}"
        );
        assert!(
            offline_show_text.contains("latestSeq: 2"),
            "{offline_show_text}"
        );
        assert!(
            offline_show_text.contains("activeCalls: []"),
            "{offline_show_text}"
        );
        let offline_plane_line = format_plane_line(gpu_plane);
        assert!(
            offline_plane_line.contains("harnessState=cold  inflight=0  workspace=/srv/ml-repo"),
            "{offline_plane_line}"
        );

        // 2. Online status & `molten sessions` check against live /health + /v1/state + /v1/sessions.
        let sid_health = sid.clone();
        let sid_state = sid.clone();
        let sid_sessions = sid.clone();
        let sid_show = sid.clone();
        let app = Router::new()
            .route(
                "/health",
                get(move || {
                    let s = sid_health.clone();
                    async move { Json(json!({ "ok": true, "live": [s] })) }
                }),
            )
            .route(
                "/v1/state",
                get(move |headers: HeaderMap| {
                    let s = sid_state.clone();
                    async move {
                        let auth_ok = headers.get("authorization").and_then(|v| v.to_str().ok())
                            == Some("Bearer status-secret-key");
                        if !auth_ok {
                            return (
                                StatusCode::UNAUTHORIZED,
                                Json(json!({ "error": "unauthorized" })),
                            );
                        }
                        (
                            StatusCode::OK,
                            Json(json!({
                                "sessions": [{
                                    "sessionId": s,
                                    "workspace": "/srv/ml-repo",
                                    "boundPlane": "gpu_dyn",
                                    "effectivePlane": "gpu_dyn",
                                    "routeSource": "session-binding",
                                    "model": "auto",
                                    "backend": "qoder",
                                    "items": 4,
                                    "inFlight": true,
                                    "phase": "executing_remote",
                                    "latestSeq": 7,
                                    "activeCalls": ["Bash"],
                                    "lastActiveAt": 1700000000000_i64
                                }],
                                "planes": [{
                                    "id": "gpu_dyn",
                                    "description": "GPU box",
                                    "source": "fabric",
                                    "connected": true,
                                    "workers": 1,
                                    "hasEndpoint": true,
                                    "paramKeys": [],
                                    "tools": ["Bash"],
                                    "harnessState": "busy",
                                    "inflightCalls": 1,
                                    "workspaceRoot": "/srv/ml-repo",
                                    "endpointUrl": "ssh://gpu-box/srv/ml-repo"
                                }],
                                "workspaces": [],
                                "defaultPlane": null,
                                "models": []
                            })),
                        )
                    }
                }),
            )
            .route(
                "/v1/sessions",
                get(move || {
                    let s = sid_sessions.clone();
                    async move {
                        Json(json!({
                            "sessions": [{
                                "sessionId": s,
                                "effectivePlane": "gpu_dyn",
                                "routeSource": "session-binding",
                                "workspace": "/srv/ml-repo",
                                "model": "auto",
                                "items": 4,
                                "phase": "executing_remote",
                                "latestSeq": 7,
                                "activeCalls": ["Bash"],
                                "lastActiveAt": 1700000000000_i64
                            }]
                        }))
                    }
                }),
            )
            .route(
                "/v1/sessions/:id",
                get(move || {
                    let s = sid_show.clone();
                    async move {
                        Json(json!({
                            "sessionId": s,
                            "effectivePlane": "gpu_dyn",
                            "routeSource": "session-binding",
                            "workspace": "/srv/ml-repo",
                            "model": "auto",
                            "items": 4,
                            "phase": "executing_remote",
                            "latestSeq": 7,
                            "activeCalls": ["Bash"],
                            "lastActiveAt": 1700000000000_i64
                        }))
                    }
                }),
            );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind online mock hub");
        let addr = listener.local_addr().expect("online addr");
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let server_task = tokio::spawn(async move {
            let _ = axum::serve(listener, app)
                .with_graceful_shutdown(async move {
                    let _ = rx.await;
                })
                .await;
        });

        let online_cfg = MoltenConfig {
            host: "127.0.0.1".to_string(),
            port: addr.port(),
            key: "status-secret-key".to_string(),
            ..MoltenConfig::default()
        };
        write_molten_config_0600(&state_dir.join("config.toml"), &online_cfg)
            .expect("write online config");

        let online_report = collect_status_report(&StatusArgs {
            config: None,
            dir: Some(state_dir.clone()),
            json: true,
        })
        .await
        .expect("online status report");
        assert_eq!(online_report["server"], json!("running"));
        let online_branch = online_report["branches"]
            .as_array()
            .expect("online branches")
            .iter()
            .find(|b| b["sessionId"] == json!(sid))
            .expect("online session branch");
        assert_eq!(online_branch["state"], json!("live"));
        assert_eq!(online_branch["phase"], json!("executing_remote"));
        assert_eq!(online_branch["latestSeq"], json!(7));
        assert_eq!(online_branch["activeCalls"], json!(["Bash"]));

        let online_plane = &online_report["executionPlanes"]["planes"][0];
        assert_eq!(online_plane["id"], json!("gpu_dyn"));
        assert_eq!(online_plane["harnessState"], json!("busy"));
        assert_eq!(online_plane["inflightCalls"], json!(1));
        assert_eq!(online_plane["workspaceRoot"], json!("/srv/ml-repo"));

        let online_human = format_status_human(&online_report);
        assert!(
            online_human.contains("phase=executing_remote  seq=7  active=[Bash]"),
            "{online_human}"
        );
        assert!(
            online_human.contains("harnessState=busy  inflight=1  workspace=/srv/ml-repo"),
            "{online_human}"
        );

        let online_cli = Cli::try_parse_from([
            "molten",
            "sessions",
            "--dir",
            state_dir.to_str().expect("utf8 state_dir"),
            "--json",
        ])
        .expect("parse online molten sessions");
        let code = dispatch_cli(online_cli)
            .await
            .expect("dispatch online molten sessions");
        assert_eq!(code, ExitCode::SUCCESS);

        let online_sessions_doc = execute_session(&offline_conn, &SessionCommands::List)
            .await
            .expect("online sessions list");
        let online_list_text = format_session_human(&SessionCommands::List, &online_sessions_doc);
        assert!(
            online_list_text.contains("phase=executing_remote  seq=7  active=[Bash]"),
            "{online_list_text}"
        );

        let _ = tx.send(());
        let _ = tokio::time::timeout(Duration::from_secs(5), server_task).await;
    }

    #[test]
    #[ignore]
    fn up_config_env_override_helper() {
        let Ok(path_raw) = env::var("MOLTEN_TEST_UP_CONFIG_PATH") else {
            return;
        };
        let (cfg, bootstrapped) = ensure_up_config(Path::new(&path_raw), None, None, None)
            .expect("ensure_up_config with env overrides");
        assert!(bootstrapped);
        assert!(cfg.features.multi_plane);
        assert!(cfg.features.distributed_fabric);
        assert!(cfg.features.syscall_interceptors);
        assert!(cfg.features.vault_redaction);
        assert!(cfg.auth.require_ssh_auth);
        assert_eq!(
            cfg.auth.ssh_key.as_deref(),
            Some("ssh-ed25519 AAAA upenvtest")
        );
    }

    #[test]
    fn wo_04_1_up_preserves_existing_config_without_persisting_env_overrides() {
        let tmp = TempDir::new().expect("tempdir");
        let cfg_path = tmp.path().join("config.toml");
        fs::write(
            &cfg_path,
            concat!(
                "host = \"127.0.0.1\"\n",
                "port = 41239\n",
                "key = \"CHANGE_ME\"\n",
                "upstream = \"acp\"\n",
                "\n",
                "[features]\n",
                "multi_plane = false\n",
                "distributed_fabric = false\n",
                "syscall_interceptors = false\n",
                "vault_redaction = false\n",
                "\n",
                "[workspace_planes]\n",
                "\"/srv/keep-repo\" = \"gpu_keep\"\n",
            ),
        )
        .expect("write placeholder config.toml");

        let exe = env::current_exe().expect("current_exe");
        let out = std::process::Command::new(&exe)
            .args([
                "--exact",
                "tests::up_config_env_override_helper",
                "--ignored",
            ])
            .env("MOLTEN_TEST_UP_CONFIG_PATH", &cfg_path)
            .env("MOLTEN_FEATURE_SYSCALL_INTERCEPTORS", "true")
            .env("MOLTEN_FEATURE_VAULT_REDACTION", "true")
            .env("MOLTEN_REQUIRE_SSH_AUTH", "true")
            .env("MOLTEN_SSH_KEY", "ssh-ed25519 AAAA upenvtest")
            .output()
            .expect("run up config env helper");
        assert!(
            out.status.success(),
            "helper failed: stdout={} stderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        let disk_raw = fs::read_to_string(&cfg_path).expect("read upgraded config");
        let disk_cfg: MoltenConfig = toml::from_str(&disk_raw).expect("parse upgraded config");
        assert!(disk_cfg.key.starts_with("molten_"));
        assert!(disk_cfg.features.multi_plane);
        assert!(disk_cfg.features.distributed_fabric);
        assert!(!disk_cfg.features.syscall_interceptors);
        assert!(!disk_cfg.features.vault_redaction);
        assert!(!disk_cfg.auth.require_ssh_auth);
        assert!(disk_cfg.auth.ssh_key.is_none());
        assert_eq!(disk_cfg.upstream, "acp");
        assert_eq!(disk_cfg.port, 41239);
        assert_eq!(
            disk_cfg
                .workspace_planes
                .get("/srv/keep-repo")
                .map(String::as_str),
            Some("gpu_keep")
        );
    }

    #[tokio::test]
    async fn wo_04_1_up_non_local_binds_workspace_and_verifies_routing() {
        use std::sync::Mutex;

        use axum::extract::State;
        use axum::http::StatusCode;
        use axum::routing::get;
        use axum::{Json, Router};

        #[derive(Clone)]
        struct MockState {
            mode: Arc<Mutex<&'static str>>,
            bound: Arc<Mutex<Vec<(String, String)>>>,
        }

        let state = MockState {
            mode: Arc::new(Mutex::new("ok")),
            bound: Arc::new(Mutex::new(Vec::new())),
        };
        let app = Router::new()
            .route(
                "/v1/workspaces",
                get(|State(st): State<MockState>| async move {
                    let mode = *st.mode.lock().expect("mode lock");
                    match mode {
                        "ok" => {
                            let rows: Vec<Value> = st
                                .bound
                                .lock()
                                .expect("bound lock")
                                .iter()
                                .map(|(ws, p)| {
                                    json!({ "workspace": ws, "plane": p, "source": "dynamic" })
                                })
                                .collect();
                            (
                                StatusCode::OK,
                                Json(json!({ "workspaces": rows, "defaultPlane": Value::Null })),
                            )
                        }
                        "wrong_plane" => {
                            let rows: Vec<Value> = st
                                .bound
                                .lock()
                                .expect("bound lock")
                                .iter()
                                .map(|(ws, _)| {
                                    json!({ "workspace": ws, "plane": "other", "source": "static" })
                                })
                                .collect();
                            (
                                StatusCode::OK,
                                Json(json!({ "workspaces": rows, "defaultPlane": Value::Null })),
                            )
                        }
                        "default_only" => (
                            StatusCode::OK,
                            Json(json!({ "workspaces": [], "defaultPlane": "gpu" })),
                        ),
                        _ => (
                            StatusCode::OK,
                            Json(json!({ "workspaces": [], "defaultPlane": Value::Null })),
                        ),
                    }
                })
                .put(
                    |State(st): State<MockState>, Json(body): Json<Value>| async move {
                        let mode = *st.mode.lock().expect("mode lock");
                        if mode == "put_fail" {
                            return (
                                StatusCode::BAD_REQUEST,
                                Json(json!({ "error": "unknown_plane" })),
                            );
                        }
                        let ws = body["workspace"].as_str().unwrap_or("").to_string();
                        let plane = body["plane"].as_str().unwrap_or("").to_string();
                        st.bound
                            .lock()
                            .expect("bound lock")
                            .push((ws.clone(), plane.clone()));
                        (
                            StatusCode::OK,
                            Json(json!({ "workspace": ws, "plane": plane, "bound": true })),
                        )
                    },
                ),
            )
            .with_state(state.clone());

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock workspaces server");
        let addr = listener.local_addr().expect("local_addr");
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app)
                .with_graceful_shutdown(async {
                    let _ = rx.await;
                })
                .await;
        });

        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(3))
            .build()
            .expect("http client");
        let hub_url = format!("http://{addr}");
        let ws = Path::new("/tmp/non-local-ws/");

        let bound_ws = bind_and_verify_up_workspace(&client, &hub_url, "k-test", ws, "gpu")
            .await
            .expect("bind and verify ok");
        assert_eq!(bound_ws, "/tmp/non-local-ws");

        *state.mode.lock().expect("mode lock") = "put_fail";
        assert!(
            bind_and_verify_up_workspace(&client, &hub_url, "k-test", ws, "gpu")
                .await
                .is_err()
        );

        *state.mode.lock().expect("mode lock") = "wrong_plane";
        let err = bind_and_verify_up_workspace(&client, &hub_url, "k-test", ws, "gpu")
            .await
            .expect_err("wrong route must fail");
        assert!(err.contains("route verification failed"), "{err}");

        *state.mode.lock().expect("mode lock") = "default_only";
        let err = bind_and_verify_up_workspace(&client, &hub_url, "k-test", ws, "gpu")
            .await
            .expect_err("default-only route must fail");
        assert!(err.contains("route verification failed"), "{err}");

        let _ = tx.send(());
        let _ = tokio::time::timeout(Duration::from_secs(5), server).await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn wo_04_1_autowake_port_timeout_cleans_only_own_child_and_pid() {
        use std::os::unix::fs::PermissionsExt;

        struct ChildGuard(Option<std::process::Child>);
        impl Drop for ChildGuard {
            fn drop(&mut self) {
                if let Some(child) = self.0.as_mut() {
                    let _ = child.kill();
                    let _ = child.wait();
                }
            }
        }

        let pid_alive = |pid: u32| -> bool {
            std::process::Command::new("kill")
                .args(["-0", &pid.to_string()])
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .is_ok_and(|s| s.success())
        };

        let tmp = TempDir::new().expect("tempdir");

        // (a) Uses actual URL port (not config.toml default port) and cleans own child + PID on timeout.
        let state_a = tmp.path().join("state-a");
        fs::create_dir_all(&state_a).expect("create state_a");
        write_molten_config_0600(
            &state_a.join("config.toml"),
            &MoltenConfig {
                port: 41111,
                key: "molten_custom_a".to_string(),
                ..MoltenConfig::default()
            },
        )
        .expect("write config a");
        let port_a = {
            let l = TcpListener::bind("127.0.0.1:0").expect("bind port_a");
            l.local_addr().expect("addr").port()
        };
        let port_file = tmp.path().join("port-a.txt");
        let child_pid_file = tmp.path().join("child-a.pid");
        let wrapper_a = tmp.path().join("wrapper-a.sh");
        fs::write(
            &wrapper_a,
            format!(
                "#!/bin/sh\nset -eu\nwhile [ $# -gt 0 ]; do\n  if [ \"$1\" = \"--port\" ]; then printf '%s' \"$2\" > '{}'; shift 2; else shift; fi\ndone\nprintf '%s' \"$$\" > '{}'\nexec sleep 30\n",
                port_file.display(),
                child_pid_file.display()
            ),
        )
        .expect("write wrapper_a");
        let mut perms = fs::metadata(&wrapper_a).expect("meta").permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&wrapper_a, perms).expect("chmod wrapper_a");

        let err_a = ensure_local_hub_autowake_with_timeout(
            &LocalAutoWakeConfig {
                hub_base: format!("http://127.0.0.1:{port_a}"),
                state_dir: state_a.clone(),
                config_path: None,
                explicit_key: None,
                default_host: "127.0.0.1".to_string(),
                default_port: 41111,
                exe_path: wrapper_a,
            },
            Duration::from_millis(1200),
        )
        .await
        .expect_err("timeout expected when serve never opens /health");
        assert!(err_a.contains("timed out"), "{err_a}");
        assert_eq!(
            fs::read_to_string(&port_file).expect("read recorded port"),
            port_a.to_string()
        );
        let spawned_a: u32 = fs::read_to_string(&child_pid_file)
            .expect("read child_a pid")
            .trim()
            .parse()
            .expect("parse child_a pid");
        assert!(
            !pid_alive(spawned_a),
            "timed-out child {spawned_a} must be terminated"
        );
        assert!(!state_a.join(AUTOWAKE_PID_FILE).exists());
        assert!(!state_a.join("autowake.lock").exists());
        assert!(state_a.join(AUTOWAKE_LOCK_FILE).is_file());
        assert!(
            try_acquire_autowake_lock(&state_a.join(AUTOWAKE_LOCK_FILE))
                .expect("reacquire lock a")
                .is_some()
        );

        // (b) Timeout must NOT kill or delete an unrelated PID written into autowake-serve.pid.
        let state_b = tmp.path().join("state-b");
        fs::create_dir_all(&state_b).expect("create state_b");
        let foreign = std::process::Command::new("sleep")
            .arg("30")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn foreign process");
        let foreign_pid = foreign.id();
        let _foreign_guard = ChildGuard(Some(foreign));
        let own_pid_b_file = tmp.path().join("child-b.pid");
        let wrapper_b = tmp.path().join("wrapper-b.sh");
        let pid_path_b = state_b.join(AUTOWAKE_PID_FILE);
        fs::write(
            &wrapper_b,
            format!(
                "#!/bin/sh\nset -eu\nprintf '%s' \"$$\" > '{}'\nsleep 0.2\nprintf '%s\\n' '{foreign_pid}' > '{}'\nexec sleep 30\n",
                own_pid_b_file.display(),
                pid_path_b.display()
            ),
        )
        .expect("write wrapper_b");
        let mut perms_b = fs::metadata(&wrapper_b).expect("meta").permissions();
        perms_b.set_mode(0o755);
        fs::set_permissions(&wrapper_b, perms_b).expect("chmod wrapper_b");
        let port_b = {
            let l = TcpListener::bind("127.0.0.1:0").expect("bind port_b");
            l.local_addr().expect("addr").port()
        };

        let _ = ensure_local_hub_autowake_with_timeout(
            &LocalAutoWakeConfig {
                hub_base: format!("http://127.0.0.1:{port_b}"),
                state_dir: state_b.clone(),
                config_path: None,
                explicit_key: None,
                default_host: "127.0.0.1".to_string(),
                default_port: port_b,
                exe_path: wrapper_b,
            },
            Duration::from_millis(1200),
        )
        .await
        .expect_err("timeout expected for wrapper_b");
        let spawned_b: u32 = fs::read_to_string(&own_pid_b_file)
            .expect("read child_b pid")
            .trim()
            .parse()
            .expect("parse child_b pid");
        assert!(
            !pid_alive(spawned_b),
            "own timed-out child {spawned_b} must be terminated"
        );
        assert!(
            pid_alive(foreign_pid),
            "unrelated foreign pid {foreign_pid} must stay alive"
        );
        assert_eq!(
            fs::read_to_string(&pid_path_b)
                .expect("read preserved pid file")
                .trim(),
            foreign_pid.to_string()
        );
        assert!(!state_b.join("autowake.lock").exists());
        assert!(state_b.join(AUTOWAKE_LOCK_FILE).is_file());
        assert!(
            try_acquire_autowake_lock(&state_b.join(AUTOWAKE_LOCK_FILE))
                .expect("reacquire lock b")
                .is_some()
        );

        // (c) Early exit cleans PID + lock, allowing subsequent restart to succeed.
        let state_c = tmp.path().join("state-c");
        fs::create_dir_all(&state_c).expect("create state_c");
        let fail_wrapper = tmp.path().join("wrapper-fail.sh");
        fs::write(&fail_wrapper, "#!/bin/sh\nexit 17\n").expect("write fail wrapper");
        let mut perms_f = fs::metadata(&fail_wrapper).expect("meta").permissions();
        perms_f.set_mode(0o755);
        fs::set_permissions(&fail_wrapper, perms_f).expect("chmod fail wrapper");
        let port_c = {
            let l = TcpListener::bind("127.0.0.1:0").expect("bind port_c");
            l.local_addr().expect("addr").port()
        };
        let early_err = ensure_local_hub_autowake(&LocalAutoWakeConfig {
            hub_base: format!("http://127.0.0.1:{port_c}"),
            state_dir: state_c.clone(),
            config_path: None,
            explicit_key: None,
            default_host: "127.0.0.1".to_string(),
            default_port: port_c,
            exe_path: fail_wrapper,
        })
        .await
        .expect_err("early exit must fail");
        assert!(early_err.contains("exited early"), "{early_err}");
        assert!(!state_c.join(AUTOWAKE_PID_FILE).exists());
        assert!(!state_c.join("autowake.lock").exists());
        assert!(state_c.join(AUTOWAKE_LOCK_FILE).is_file());
        assert!(
            try_acquire_autowake_lock(&state_c.join(AUTOWAKE_LOCK_FILE))
                .expect("reacquire lock c")
                .is_some()
        );

        let marker_c = tmp.path().join("started-c.marker");
        let ok_wrapper = tmp.path().join("wrapper-ok.sh");
        fs::write(
            &ok_wrapper,
            format!(
                "#!/bin/sh\nset -eu\ntouch '{}'\nexec sleep 30\n",
                marker_c.display()
            ),
        )
        .expect("write ok wrapper");
        let mut perms_o = fs::metadata(&ok_wrapper).expect("meta").permissions();
        perms_o.set_mode(0o755);
        fs::set_permissions(&ok_wrapper, perms_o).expect("chmod ok wrapper");
        let (tx_c, rx_c) = tokio::sync::oneshot::channel::<()>();
        let marker_watch = marker_c.clone();
        let watcher = tokio::spawn(async move {
            while !marker_watch.exists() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            let listener = tokio::net::TcpListener::bind(("127.0.0.1", port_c))
                .await
                .expect("bind delayed health port_c");
            let app = axum::Router::new().route(
                "/health",
                axum::routing::get(|| async { (axum::http::StatusCode::OK, "ok") }),
            );
            let _ = axum::serve(listener, app)
                .with_graceful_shutdown(async {
                    let _ = rx_c.await;
                })
                .await;
        });
        let ok_res = ensure_local_hub_autowake(&LocalAutoWakeConfig {
            hub_base: format!("http://127.0.0.1:{port_c}"),
            state_dir: state_c.clone(),
            config_path: None,
            explicit_key: None,
            default_host: "127.0.0.1".to_string(),
            default_port: port_c,
            exe_path: ok_wrapper,
        })
        .await;
        let _ = tx_c.send(());
        let _ = tokio::time::timeout(Duration::from_secs(5), watcher).await;
        if let Ok(raw) = fs::read_to_string(state_c.join(AUTOWAKE_PID_FILE))
            && let Ok(pid) = raw.trim().parse::<u32>()
        {
            let _ = std::process::Command::new("kill")
                .args(["-TERM", &pid.to_string()])
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status();
        }
        assert!(
            ok_res.is_ok(),
            "restart after failure must succeed: {ok_res:?}"
        );
    }

    #[test]
    fn wo_04_1_autowake_flock_exclusive_and_instant_release() {
        let tmp = TempDir::new().expect("tempdir");
        let state_dir = tmp.path().join("state");
        fs::create_dir_all(&state_dir).expect("create state dir");
        assert_eq!(AUTOWAKE_LOCK_FILE, "autowake.flock");
        let flock_path = state_dir.join(AUTOWAKE_LOCK_FILE);

        let guard1 = try_acquire_autowake_lock(&flock_path)
            .expect("first lock call")
            .expect("first lock must succeed");
        assert!(flock_path.is_file());
        assert!(!state_dir.join("autowake.lock").exists());
        #[cfg(unix)]
        let orig_ino = {
            use std::os::unix::fs::{MetadataExt, PermissionsExt};
            let meta = fs::metadata(&flock_path).expect("flock meta");
            assert_eq!(meta.permissions().mode() & 0o777, 0o600);
            meta.ino()
        };

        for _ in 0..3 {
            let contended =
                try_acquire_autowake_lock(&flock_path).expect("contended lock must not error");
            assert!(
                contended.is_none(),
                "concurrent try_acquire_autowake_lock must return Ok(None) while held"
            );
            assert!(flock_path.is_file(), "contended lock must not unlink file");
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                assert_eq!(
                    fs::metadata(&flock_path).expect("flock meta").ino(),
                    orig_ino,
                    "flock file inode must stay stable under contention"
                );
            }
            std::thread::sleep(Duration::from_millis(20));
        }

        drop(guard1);
        let reacquire_started = Instant::now();
        let guard2 = try_acquire_autowake_lock(&flock_path)
            .expect("reacquire after drop")
            .expect("lock must be immediately available after drop");
        assert!(
            reacquire_started.elapsed() < Duration::from_millis(250),
            "reacquire after drop must not wait"
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            assert_eq!(
                fs::metadata(&flock_path).expect("flock meta").ino(),
                orig_ino,
                "flock file inode must stay stable across release and reacquire"
            );
        }
        drop(guard2);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn wo_04_1_ssh_first_auth_connect_failure_wakes_local_and_backs_off_remote() {
        use std::os::unix::fs::PermissionsExt;
        use std::sync::atomic::{AtomicUsize, Ordering};

        use axum::extract::State;
        use axum::http::{HeaderMap, StatusCode, header::AUTHORIZATION};
        use axum::routing::{get, post};
        use axum::{Json, Router};
        use molten_core::ssh_auth::{
            AUTHORIZED_KEYS_FILENAME, SSH_CHALLENGE_PATH, SSH_VERIFY_PATH, SshVerifyRequest,
        };

        #[derive(Clone)]
        struct SshMockState {
            verifier: Arc<SshAuthVerifier>,
            challenge_hits: Arc<AtomicUsize>,
            verify_hits: Arc<AtomicUsize>,
            fail_first_challenge_503: bool,
        }

        let tmp = TempDir::new().expect("tempdir");
        let priv_key = tmp.path().join("id_ed25519");
        let pub_key = tmp.path().join("id_ed25519.pub");
        let status = std::process::Command::new("ssh-keygen")
            .args(["-t", "ed25519", "-N", "", "-C", "wo041@test", "-f"])
            .arg(&priv_key)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .expect("spawn ssh-keygen");
        assert!(status.success(), "ssh-keygen failed");
        let auth_dir = tmp.path().join("auth");
        fs::create_dir_all(&auth_dir).expect("create auth dir");
        let auth_keys = auth_dir.join(AUTHORIZED_KEYS_FILENAME);
        let (_, inserted) = add_authorized_key_to_file(
            &auth_keys,
            pub_key.to_str().expect("pub utf8"),
            Some("wo041"),
        )
        .expect("authorize test key");
        assert!(inserted);
        fs::remove_file(&pub_key).expect("remove temp .pub sibling");

        let build_ssh_router = |st: SshMockState| {
            Router::new()
                .route("/health", get(|| async { (StatusCode::OK, "ok") }))
                .route(
                    SSH_CHALLENGE_PATH,
                    post(|State(st): State<SshMockState>| async move {
                        let hit = st.challenge_hits.fetch_add(1, Ordering::SeqCst);
                        if st.fail_first_challenge_503 && hit == 0 {
                            return (
                                StatusCode::SERVICE_UNAVAILABLE,
                                Json(json!({ "error": "starting" })),
                            );
                        }
                        (StatusCode::OK, Json(json!(st.verifier.issue_challenge())))
                    }),
                )
                .route(
                    SSH_VERIFY_PATH,
                    post(
                        |State(st): State<SshMockState>, Json(req): Json<SshVerifyRequest>| async move {
                            st.verify_hits.fetch_add(1, Ordering::SeqCst);
                            match st.verifier.verify_challenge(req).await {
                                Ok(resp) => (StatusCode::OK, Json(json!(resp))),
                                Err(err) => (
                                    StatusCode::UNAUTHORIZED,
                                    Json(json!({ "error": err })),
                                ),
                            }
                        },
                    ),
                )
                .route(
                    "/v1/mcp",
                    post(|State(st): State<SshMockState>, headers: HeaderMap| async move {
                        let token = headers
                            .get(AUTHORIZATION)
                            .and_then(|v| v.to_str().ok())
                            .and_then(|raw| raw.strip_prefix("Bearer "));
                        if st.verifier.validate_ssh_token(token.unwrap_or("")).is_some() {
                            (
                                StatusCode::OK,
                                Json(json!({ "jsonrpc": "2.0", "id": 1, "result": { "ok": true } })),
                            )
                        } else {
                            (
                                StatusCode::UNAUTHORIZED,
                                Json(json!({ "error": "unauthorized" })),
                            )
                        }
                    }),
                )
                .with_state(st)
        };

        let verifier = Arc::new(SshAuthVerifier::new(
            auth_dir.clone(),
            None,
            Vec::new(),
            3600,
            true,
            "unused".to_string(),
        ));

        // (a) Local closed port + forced SSH auth wakes local serve and completes SSH handshake.
        let local_port = {
            let l = TcpListener::bind("127.0.0.1:0").expect("bind local_port");
            l.local_addr().expect("addr").port()
        };
        let local_hub = format!("http://127.0.0.1:{local_port}");
        let local_state = tmp.path().join("local-ssh-state");
        fs::create_dir_all(&local_state).expect("create local_state");
        let wake_marker = tmp.path().join("local-ssh-wake.marker");
        let wake_wrapper = tmp.path().join("local-ssh-wake.sh");
        fs::write(
            &wake_wrapper,
            format!(
                "#!/bin/sh\nset -eu\ntouch '{}'\nexec sleep 30\n",
                wake_marker.display()
            ),
        )
        .expect("write wake_wrapper");
        let mut perms = fs::metadata(&wake_wrapper).expect("meta").permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&wake_wrapper, perms).expect("chmod wake_wrapper");

        let local_mock = SshMockState {
            verifier: Arc::clone(&verifier),
            challenge_hits: Arc::new(AtomicUsize::new(0)),
            verify_hits: Arc::new(AtomicUsize::new(0)),
            fail_first_challenge_503: false,
        };
        let (tx_a, rx_a) = tokio::sync::oneshot::channel::<()>();
        let router_a = build_ssh_router(local_mock.clone());
        let marker_watch = wake_marker.clone();
        let watcher_a = tokio::spawn(async move {
            while !marker_watch.exists() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            let listener = tokio::net::TcpListener::bind(("127.0.0.1", local_port))
                .await
                .expect("bind local ssh hub");
            let _ = axum::serve(listener, router_a)
                .with_graceful_shutdown(async {
                    let _ = rx_a.await;
                })
                .await;
        });

        let local_ctx = UnifiedMcpBridgeContext {
            client: reqwest::Client::builder()
                .no_proxy()
                .timeout(Duration::from_secs(5))
                .build()
                .expect("client"),
            url: format!("{local_hub}/v1/mcp"),
            auth: Arc::new(
                SshTokenManager::new(
                    &local_hub,
                    Some(priv_key.to_string_lossy().into_owned()),
                    None,
                    Some(tmp.path().join("cache-local")),
                    true,
                )
                .expect("ssh manager"),
            ),
            headers: UnifiedMcpHeaders::default(),
            autowake: Some(LocalAutoWakeConfig {
                hub_base: local_hub.clone(),
                state_dir: local_state.clone(),
                config_path: None,
                explicit_key: None,
                default_host: "127.0.0.1".to_string(),
                default_port: local_port,
                exe_path: wake_wrapper.clone(),
            }),
            retry_budget: Duration::from_secs(2),
            woken_token: tokio::sync::Mutex::new(None),
        };
        let (status_a, body_a) = local_ctx
            .post_json(&json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {} }))
            .await
            .expect("local SSH first-auth wake should succeed");
        let _ = tx_a.send(());
        let _ = tokio::time::timeout(Duration::from_secs(5), watcher_a).await;
        if let Ok(raw) = fs::read_to_string(local_state.join(AUTOWAKE_PID_FILE))
            && let Ok(pid) = raw.trim().parse::<u32>()
        {
            let _ = std::process::Command::new("kill")
                .args(["-TERM", &pid.to_string()])
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status();
        }
        assert_eq!(status_a, 200);
        assert_eq!(body_a["result"]["ok"], json!(true));
        assert!(
            wake_marker.exists(),
            "local SSH connect failure must wake hub"
        );
        assert_eq!(local_mock.challenge_hits.load(Ordering::SeqCst), 1);
        assert_eq!(local_mock.verify_hits.load(Ordering::SeqCst), 1);

        // (b) Non-autowake (remote) first SSH auth backs off across connect refusal + 503.
        let remote_port = {
            let l = TcpListener::bind("127.0.0.1:0").expect("bind remote_port");
            l.local_addr().expect("addr").port()
        };
        let remote_hub = format!("http://127.0.0.1:{remote_port}");
        let remote_mock = SshMockState {
            verifier: Arc::clone(&verifier),
            challenge_hits: Arc::new(AtomicUsize::new(0)),
            verify_hits: Arc::new(AtomicUsize::new(0)),
            fail_first_challenge_503: true,
        };
        let (tx_b, rx_b) = tokio::sync::oneshot::channel::<()>();
        let router_b = build_ssh_router(remote_mock.clone());
        let server_b = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(120)).await;
            let listener = tokio::net::TcpListener::bind(("127.0.0.1", remote_port))
                .await
                .expect("bind delayed remote ssh hub");
            let _ = axum::serve(listener, router_b)
                .with_graceful_shutdown(async {
                    let _ = rx_b.await;
                })
                .await;
        });

        let remote_ctx = UnifiedMcpBridgeContext {
            client: reqwest::Client::builder()
                .no_proxy()
                .timeout(Duration::from_secs(5))
                .build()
                .expect("client"),
            url: format!("{remote_hub}/v1/mcp"),
            auth: Arc::new(
                SshTokenManager::new(
                    &remote_hub,
                    Some(priv_key.to_string_lossy().into_owned()),
                    None,
                    Some(tmp.path().join("cache-remote")),
                    true,
                )
                .expect("ssh manager"),
            ),
            headers: UnifiedMcpHeaders::default(),
            autowake: None,
            retry_budget: Duration::from_secs(3),
            woken_token: tokio::sync::Mutex::new(None),
        };
        let (status_b, body_b) = remote_ctx
            .post_json(&json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {} }))
            .await
            .expect("remote SSH first-auth backoff should succeed");
        let _ = tx_b.send(());
        let _ = tokio::time::timeout(Duration::from_secs(5), server_b).await;
        assert_eq!(status_b, 200);
        assert_eq!(body_b["result"]["ok"], json!(true));
        assert_eq!(remote_mock.challenge_hits.load(Ordering::SeqCst), 2);
        assert_eq!(remote_mock.verify_hits.load(Ordering::SeqCst), 1);

        // (c) Deterministic SSH rejection (401) must fail immediately without wake or retry.
        let rej_dir = tmp.path().join("auth-empty");
        fs::create_dir_all(&rej_dir).expect("create rej_dir");
        let rej_verifier = Arc::new(SshAuthVerifier::new(
            rej_dir,
            None,
            Vec::new(),
            3600,
            true,
            "unused".to_string(),
        ));
        let rej_mock = SshMockState {
            verifier: rej_verifier,
            challenge_hits: Arc::new(AtomicUsize::new(0)),
            verify_hits: Arc::new(AtomicUsize::new(0)),
            fail_first_challenge_503: false,
        };
        let rej_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind rej hub");
        let rej_addr = rej_listener.local_addr().expect("addr");
        let (tx_c, rx_c) = tokio::sync::oneshot::channel::<()>();
        let router_c = build_ssh_router(rej_mock.clone());
        let server_c = tokio::spawn(async move {
            let _ = axum::serve(rej_listener, router_c)
                .with_graceful_shutdown(async {
                    let _ = rx_c.await;
                })
                .await;
        });
        let rej_marker = tmp.path().join("rej-wake.marker");
        let rej_wrapper = tmp.path().join("rej-wake.sh");
        fs::write(
            &rej_wrapper,
            format!("#!/bin/sh\ntouch '{}'\nexit 1\n", rej_marker.display()),
        )
        .expect("write rej_wrapper");
        let mut perms_r = fs::metadata(&rej_wrapper).expect("meta").permissions();
        perms_r.set_mode(0o755);
        fs::set_permissions(&rej_wrapper, perms_r).expect("chmod rej_wrapper");
        let rej_hub = format!("http://{rej_addr}");
        let rej_ctx = UnifiedMcpBridgeContext {
            client: reqwest::Client::builder()
                .no_proxy()
                .timeout(Duration::from_secs(5))
                .build()
                .expect("client"),
            url: format!("{rej_hub}/v1/mcp"),
            auth: Arc::new(
                SshTokenManager::new(
                    &rej_hub,
                    Some(priv_key.to_string_lossy().into_owned()),
                    None,
                    Some(tmp.path().join("cache-rej")),
                    true,
                )
                .expect("ssh manager"),
            ),
            headers: UnifiedMcpHeaders::default(),
            autowake: Some(LocalAutoWakeConfig {
                hub_base: rej_hub.clone(),
                state_dir: tmp.path().join("rej-state"),
                config_path: None,
                explicit_key: None,
                default_host: "127.0.0.1".to_string(),
                default_port: rej_addr.port(),
                exe_path: rej_wrapper,
            }),
            retry_budget: Duration::from_secs(2),
            woken_token: tokio::sync::Mutex::new(None),
        };
        let rej_err = rej_ctx
            .post_json(&json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {} }))
            .await
            .expect_err("unauthorized key must fail");
        let _ = tx_c.send(());
        let _ = tokio::time::timeout(Duration::from_secs(5), server_c).await;
        assert!(rej_err.contains("rejected"), "{rej_err}");
        assert!(!rej_marker.exists(), "401 rejection must not trigger wake");
        assert_eq!(rej_mock.challenge_hits.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn wo_04_1_execute_connect_shell_escape_and_remote_key_isolation() {
        use axum::http::{HeaderMap, StatusCode, header::AUTHORIZATION};
        use axum::routing::get;
        use axum::{Json, Router};

        assert!(reject_control_chars("safe-key_123", "API key").is_ok());
        assert!(reject_control_chars("bad\nkey", "API key").is_err());
        assert!(reject_control_chars("bad\rkey", "API key").is_err());
        assert!(reject_control_chars("bad\0key", "API key").is_err());
        assert_eq!(posix_single_quote(""), "''");
        assert_eq!(posix_single_quote("abc"), "abc");
        assert_eq!(posix_single_quote("a'b $(id);"), "'a'\\''b $(id);'");
        assert_eq!(
            posix_single_quote("http://127.0.0.1:8320/v1"),
            "http://127.0.0.1:8320/v1"
        );
        assert_eq!(posix_single_quote("safe-key_123"), "safe-key_123");
        assert_eq!(posix_single_quote("has space"), "'has space'");
        assert_eq!(posix_single_quote("a'b"), "'a'\\''b'");
        assert_eq!(posix_single_quote("$HOME"), "'$HOME'");

        let tmp = TempDir::new().expect("tempdir");
        let state_dir = tmp.path().join("state");
        fs::create_dir_all(&state_dir).expect("create state dir");
        let cfg_path = state_dir.join("config.toml");
        let local_cfg = MoltenConfig {
            host: "127.0.0.1".to_string(),
            port: 1,
            key: "local-machine-secret-key".to_string(),
            ..MoltenConfig::default()
        };
        write_molten_config_0600(&cfg_path, &local_cfg).expect("write local config");

        let closed_hub = closed_hub_url();
        let dsh_dir = tmp.path().join("dsh");
        let claude_dir = tmp.path().join("claude");
        let qoder_dir = tmp.path().join("qoder");

        // Control characters in --key must be rejected before touching client files.
        for bad_key in ["abc\ndef", "abc\rdef", "abc\0def"] {
            let err = execute_connect(&ConnectArgs {
                client: "dsh".to_string(),
                conn: ControlConnArgs {
                    config: Some(cfg_path.clone()),
                    dir: Some(state_dir.clone()),
                    hub: Some(closed_hub.clone()),
                    key: Some(bad_key.to_string()),
                    ssh_key: None,
                    json: true,
                },
                client_dir: Some(dsh_dir.clone()),
                workspace: None,
                plane: None,
                session: None,
                mcp_only: false,
            })
            .await
            .expect_err("control char key must fail");
            assert!(err.contains("control characters"), "{err}");
        }
        assert!(!dsh_dir.join("molten.env").exists());

        // Metacharacters and single quotes must be POSIX single-quote escaped without execution.
        let tricky_key = "k'$(echo INJECT);`uname`";
        let _ = execute_connect(&ConnectArgs {
            client: "dsh".to_string(),
            conn: ControlConnArgs {
                config: Some(cfg_path.clone()),
                dir: Some(state_dir.clone()),
                hub: Some(closed_hub.clone()),
                key: Some(tricky_key.to_string()),
                ssh_key: None,
                json: true,
            },
            client_dir: Some(dsh_dir.clone()),
            workspace: None,
            plane: None,
            session: None,
            mcp_only: false,
        })
        .await
        .expect("connect dsh with tricky key");
        let dsh_env_path = dsh_dir.join("molten.env");
        let dsh_env = fs::read_to_string(&dsh_env_path).expect("read dsh molten.env");
        let expected_q = posix_single_quote(tricky_key);
        assert!(
            dsh_env.contains(&format!("export OPENAI_API_KEY={expected_q}\n")),
            "{dsh_env}"
        );
        assert!(
            dsh_env.contains(&format!("export MOLTEN_API_KEY={expected_q}\n")),
            "{dsh_env}"
        );
        #[cfg(unix)]
        {
            let out = std::process::Command::new("sh")
                .args([
                    "-c",
                    ". \"$1\" && printf '%s|%s' \"$OPENAI_API_KEY\" \"$MOLTEN_API_KEY\"",
                    "sh",
                    dsh_env_path.to_str().expect("utf8 env path"),
                ])
                .output()
                .expect("source dsh molten.env");
            assert!(out.status.success(), "{out:?}");
            assert_eq!(
                String::from_utf8_lossy(&out.stdout),
                format!("{tricky_key}|{tricky_key}")
            );
        }

        // Local CHANGE_ME key must be bootstrapped to a persisted molten_<hex> key consistently.
        let placeholder_cfg_path = state_dir.join("placeholder.toml");
        write_molten_config_0600(
            &placeholder_cfg_path,
            &MoltenConfig {
                host: "127.0.0.1".to_string(),
                port: 1,
                key: "CHANGE_ME".to_string(),
                ..MoltenConfig::default()
            },
        )
        .expect("write placeholder config");
        let _ = execute_connect(&ConnectArgs {
            client: "claude".to_string(),
            conn: ControlConnArgs {
                config: Some(placeholder_cfg_path.clone()),
                dir: Some(state_dir.clone()),
                hub: Some(closed_hub.clone()),
                key: None,
                ssh_key: None,
                json: true,
            },
            client_dir: Some(claude_dir.clone()),
            workspace: None,
            plane: None,
            session: None,
            mcp_only: false,
        })
        .await
        .expect("connect claude with CHANGE_ME");
        let bootstrapped =
            MoltenConfig::load_from_path(&placeholder_cfg_path).expect("reload placeholder cfg");
        assert!(
            bootstrapped.key.starts_with("molten_"),
            "expected bootstrapped molten_ key, got {}",
            bootstrapped.key
        );
        let claude_env = fs::read_to_string(claude_dir.join("molten.env")).expect("read env");
        assert!(!claude_env.contains("CHANGE_ME"), "{claude_env}");
        assert!(
            claude_env.contains(&format!("export ANTHROPIC_API_KEY={}\n", bootstrapped.key)),
            "{claude_env}"
        );
        assert!(!claude_dir.join("mcp.json").exists());
        let claude_settings: Value = serde_json::from_str(
            &fs::read_to_string(claude_dir.join("settings.json")).expect("read claude settings"),
        )
        .expect("parse claude settings");
        assert_eq!(
            claude_settings["env"]["ANTHROPIC_API_KEY"],
            json!(bootstrapped.key)
        );
        let claude_mcp: Value = serde_json::from_str(
            &fs::read_to_string(claude_dir.join(".claude.json")).expect("read .claude.json"),
        )
        .expect("parse .claude.json");
        let claude_args = claude_mcp["mcpServers"]["molten"]["args"]
            .as_array()
            .expect("claude args");
        assert!(
            claude_args
                .windows(2)
                .any(|w| w == [json!("--key"), json!(bootstrapped.key)])
        );

        // Remote --hub without --key must not leak local cfg.key into any generated artifact.
        let _ = execute_connect(&ConnectArgs {
            client: "dsh".to_string(),
            conn: ControlConnArgs {
                config: Some(cfg_path.clone()),
                dir: Some(state_dir.clone()),
                hub: Some("https://remote-hub.invalid:8443".to_string()),
                key: None,
                ssh_key: None,
                json: true,
            },
            client_dir: Some(dsh_dir.clone()),
            workspace: None,
            plane: None,
            session: None,
            mcp_only: false,
        })
        .await
        .expect("connect remote dsh without key");
        let remote_env = fs::read_to_string(dsh_dir.join("molten.env")).expect("read remote env");
        let remote_settings =
            fs::read_to_string(dsh_dir.join("settings.json")).expect("read remote settings");
        let remote_mcp = fs::read_to_string(dsh_dir.join("mcp.json")).expect("read remote mcp");
        assert!(!remote_env.contains("local-machine-secret-key"));
        assert!(!remote_settings.contains("local-machine-secret-key"));
        assert!(!remote_mcp.contains("local-machine-secret-key"));
        assert!(remote_env.contains("export OPENAI_API_KEY=''\n"));
        assert!(remote_env.contains("export MOLTEN_API_KEY=''\n"));
        let remote_settings_json: Value =
            serde_json::from_str(&remote_settings).expect("parse remote settings");
        assert_eq!(
            remote_settings_json["providers"]["molten"]["apiKey"],
            json!("")
        );

        // Remote --hub with explicit --key also follows attach_key (not written to disk).
        let _ = execute_connect(&ConnectArgs {
            client: "qoder".to_string(),
            conn: ControlConnArgs {
                config: Some(cfg_path.clone()),
                dir: Some(state_dir.clone()),
                hub: Some("https://remote-hub.invalid:8443".to_string()),
                key: Some("explicit-remote-secret".to_string()),
                ssh_key: None,
                json: true,
            },
            client_dir: Some(qoder_dir.clone()),
            workspace: None,
            plane: None,
            session: None,
            mcp_only: false,
        })
        .await
        .expect("connect remote qoder with explicit key");
        let remote_qoder_settings =
            fs::read_to_string(qoder_dir.join("settings.json")).expect("read qoder settings");
        let remote_qoder_mcp =
            fs::read_to_string(qoder_dir.join("mcp.json")).expect("read qoder mcp");
        assert!(!remote_qoder_settings.contains("explicit-remote-secret"));
        assert!(!remote_qoder_mcp.contains("explicit-remote-secret"));

        // Invalid --session values fail before writing files.
        for bad_session in ["", "   ", "a/b", "a b", "a\nb"] {
            let err = execute_connect(&ConnectArgs {
                client: "qoder".to_string(),
                conn: ControlConnArgs {
                    config: Some(cfg_path.clone()),
                    dir: Some(state_dir.clone()),
                    hub: Some(closed_hub.clone()),
                    key: None,
                    ssh_key: None,
                    json: true,
                },
                client_dir: Some(tmp.path().join("bad-sess")),
                workspace: None,
                plane: None,
                session: Some(bad_session.to_string()),
                mcp_only: false,
            })
            .await
            .expect_err("invalid --session must fail");
            assert!(err.contains("invalid --session"), "{err}");
        }

        // Non-unified connect with --plane + valid --session and human-readable run_connect_command.
        let scoped_qoder = tmp.path().join("scoped-qoder");
        let code = run_connect_command(ConnectArgs {
            client: "qoder".to_string(),
            conn: ControlConnArgs {
                config: Some(cfg_path.clone()),
                dir: Some(state_dir.clone()),
                hub: Some(closed_hub.clone()),
                key: Some("k-scoped".to_string()),
                ssh_key: None,
                json: false,
            },
            client_dir: Some(scoped_qoder.clone()),
            workspace: None,
            plane: Some("gpu_a".to_string()),
            session: Some("sess-123".to_string()),
            mcp_only: false,
        })
        .await
        .expect("run_connect_command human output");
        assert_eq!(code, ExitCode::SUCCESS);
        let scoped_settings: Value = serde_json::from_str(
            &fs::read_to_string(scoped_qoder.join("settings.json")).expect("read scoped settings"),
        )
        .expect("parse scoped settings");
        assert_eq!(
            scoped_settings["providers"]["qoder-custom-molten"]["baseUrl"],
            json!(format!("{closed_hub}/p/gpu_a/s/sess-123/v1"))
        );
        let scoped_models = scoped_settings["providers"]["qoder-custom-molten"]["models"]
            .as_array()
            .expect("models array");
        assert!(
            scoped_models
                .iter()
                .any(|m| m["id"].as_str().is_some_and(|id| id.ends_with("@gpu_a")))
        );

        // fetch_hub_model_ids: success + dedup + non-2xx.
        let app = Router::new().route(
            "/v1/models",
            get(|headers: HeaderMap| async move {
                let auth = headers
                    .get(AUTHORIZATION)
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("");
                if auth == "Bearer ok-key" {
                    (
                        StatusCode::OK,
                        Json(json!({
                            "data": [
                                { "id": "m-alpha" },
                                { "id": "m-alpha" },
                                { "id": " " },
                                { "id": "m-beta" }
                            ]
                        })),
                    )
                } else {
                    (
                        StatusCode::UNAUTHORIZED,
                        Json(json!({ "error": "unauthorized" })),
                    )
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind models mock");
        let addr = listener.local_addr().expect("addr");
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app)
                .with_graceful_shutdown(async {
                    let _ = rx.await;
                })
                .await;
        });
        let mock_hub = format!("http://{addr}");
        assert_eq!(
            fetch_hub_model_ids(&mock_hub, "ok-key").await,
            Some(vec!["m-alpha".to_string(), "m-beta".to_string()])
        );
        assert_eq!(fetch_hub_model_ids(&mock_hub, "wrong-key").await, None);
        let _ = tx.send(());
        let _ = tokio::time::timeout(Duration::from_secs(5), server).await;

        // is_legacy_generated_mcp_server / is_generated_unified_mcp_server branches.
        let exe = "/bin/molten";
        let target_hub = "http://127.0.0.1:8318";
        assert!(is_legacy_generated_mcp_server(
            "molten_control",
            &json!({ "command": exe, "args": ["control-mcp", "--hub", target_hub, "--key", "k"] }),
            exe,
            target_hub
        ));
        assert!(is_legacy_generated_mcp_server(
            "gpu_a",
            &json!({ "command": "molten", "args": ["plane-mcp", "--plane", "gpu_a", "--hub", target_hub] }),
            exe,
            target_hub
        ));
        assert!(!is_legacy_generated_mcp_server(
            "molten",
            &json!({ "command": exe, "args": ["control-mcp", "--hub", target_hub] }),
            exe,
            target_hub
        ));
        assert!(!is_legacy_generated_mcp_server(
            "molten_control",
            &json!({ "command": "other", "args": ["control-mcp", "--hub", target_hub] }),
            exe,
            target_hub
        ));
        assert!(!is_legacy_generated_mcp_server(
            "molten_control",
            &json!({ "command": exe, "args": ["control-mcp", "--hub", "http://127.0.0.1:9999"], "extra": 1 }),
            exe,
            target_hub
        ));
        assert!(is_generated_unified_mcp_server(
            &json!({
                "command": exe,
                "args": ["mcp", "--hub", target_hub, "--key", "k", "--dir", "d", "--config", "c"]
            }),
            exe,
            target_hub
        ));
        assert!(!is_generated_unified_mcp_server(
            &json!({ "command": exe, "args": ["mcp", "--hub", "http://127.0.0.1:9999"] }),
            exe,
            target_hub
        ));
        assert!(!is_generated_unified_mcp_server(
            &json!({ "command": exe, "args": ["control-mcp", "--hub", target_hub] }),
            exe,
            target_hub
        ));
        assert!(!is_generated_unified_mcp_server(
            &json!({ "command": exe, "args": ["mcp", "--hub", target_hub, "--unknown", "x"] }),
            exe,
            target_hub
        ));
        assert!(!is_generated_unified_mcp_server(
            &json!({ "command": exe, "args": ["mcp", "--hub", target_hub, "--key"] }),
            exe,
            target_hub
        ));
    }

    #[test]
    fn wo_04_1_merge_root_opts_all_subcommands() {
        let rc = "/root/cfg.toml";
        let rd = "/root/dir";
        let rh = "0.0.0.0";
        let rp = "9999";
        let root_flags = ["--config", rc, "--dir", rd, "--host", rh, "--port", rp];

        // No subcommand defaults to root_opts for serve.
        let (root_only, cmd) = merge_root_opts(
            Cli::try_parse_from([
                "molten", "--config", rc, "--dir", rd, "--host", rh, "--port", rp,
            ])
            .expect("parse root"),
        );
        assert!(cmd.is_none());
        assert_eq!(root_only.config, Some(PathBuf::from(rc)));
        assert_eq!(root_only.dir, Some(PathBuf::from(rd)));
        assert_eq!(root_only.host.as_deref(), Some(rh));
        assert_eq!(root_only.port, Some(9999));

        // Helper for building argv with root flags.
        let parse_with_root = |sub: &[&str]| {
            let mut argv = vec!["molten"];
            argv.extend_from_slice(&root_flags);
            argv.extend_from_slice(sub);
            merge_root_opts(Cli::try_parse_from(argv).expect("parse cli"))
                .1
                .expect("command")
        };

        match parse_with_root(&["serve"]) {
            Commands::Serve(a) => {
                assert_eq!(a.config, Some(PathBuf::from(rc)));
                assert_eq!(a.dir, Some(PathBuf::from(rd)));
                assert_eq!(a.host.as_deref(), Some(rh));
                assert_eq!(a.port, Some(9999));
            }
            other => panic!("unexpected {other:?}"),
        }
        match parse_with_root(&["status"]) {
            Commands::Status(a) => {
                assert_eq!(a.config, Some(PathBuf::from(rc)));
                assert_eq!(a.dir, Some(PathBuf::from(rd)));
            }
            other => panic!("unexpected {other:?}"),
        }
        match parse_with_root(&["set-key", "--generate-gateway-key"]) {
            Commands::SetKey(a) => {
                assert_eq!(a.config, Some(PathBuf::from(rc)));
                assert_eq!(a.dir, Some(PathBuf::from(rd)));
            }
            other => panic!("unexpected {other:?}"),
        }
        match parse_with_root(&["doctor"]) {
            Commands::Doctor(a) => {
                assert_eq!(a.config, Some(PathBuf::from(rc)));
                assert_eq!(a.dir, Some(PathBuf::from(rd)));
            }
            other => panic!("unexpected {other:?}"),
        }
        match parse_with_root(&["control-mcp"]) {
            Commands::ControlMcp(a) => {
                assert_eq!(a.config, Some(PathBuf::from(rc)));
                assert_eq!(a.dir, Some(PathBuf::from(rd)));
            }
            other => panic!("unexpected {other:?}"),
        }
        match parse_with_root(&["mcp-harness"]) {
            Commands::McpHarness(a) => {
                assert_eq!(a.dir, Some(PathBuf::from(rd)));
            }
            other => panic!("unexpected {other:?}"),
        }
        match parse_with_root(&[
            "plane-worker",
            "--hub",
            "http://127.0.0.1:8318",
            "--plane",
            "p1",
            "--harness",
            "custom",
        ]) {
            Commands::PlaneWorker(a) => {
                assert_eq!(a.config, Some(PathBuf::from(rc)));
                assert_eq!(a.dir, Some(PathBuf::from(rd)));
            }
            other => panic!("unexpected {other:?}"),
        }
        match parse_with_root(&[
            "reasoning-worker",
            "--hub",
            "http://127.0.0.1:8318",
            "--slot",
            "s1",
        ]) {
            Commands::ReasoningWorker(a) => {
                assert_eq!(a.config, Some(PathBuf::from(rc)));
                assert_eq!(a.dir, Some(PathBuf::from(rd)));
            }
            other => panic!("unexpected {other:?}"),
        }
        match parse_with_root(&["mcp-serve", "--harness", "custom"]) {
            Commands::McpServe(a) => {
                assert_eq!(a.config, Some(PathBuf::from(rc)));
                assert_eq!(a.dir, Some(PathBuf::from(rd)));
                assert_eq!(a.host.as_deref(), Some(rh));
                assert_eq!(a.port, Some(9999));
            }
            other => panic!("unexpected {other:?}"),
        }
        // Explicit subcommand flags must win over root flags (including default-looking 127.0.0.1:8320).
        match parse_with_root(&[
            "mcp-serve",
            "--harness",
            "custom",
            "--host",
            "127.0.0.1",
            "--port",
            "8320",
            "--dir",
            "/sub/dir",
            "--config",
            "/sub/cfg.toml",
        ]) {
            Commands::McpServe(a) => {
                assert_eq!(a.config, Some(PathBuf::from("/sub/cfg.toml")));
                assert_eq!(a.dir, Some(PathBuf::from("/sub/dir")));
                assert_eq!(a.host.as_deref(), Some("127.0.0.1"));
                assert_eq!(a.port, Some(8320));
            }
            other => panic!("unexpected {other:?}"),
        }
        for sub in [
            &["auth", "add-key"][..],
            &["auth", "list-keys"][..],
            &["auth", "remove-key", "lbl"][..],
            &["auth", "login"][..],
            &["auth", "whoami"][..],
        ] {
            match parse_with_root(sub) {
                Commands::Auth(a) => match a.command {
                    AuthCommands::AddKey { config, dir, .. }
                    | AuthCommands::ListKeys { config, dir, .. }
                    | AuthCommands::RemoveKey { config, dir, .. }
                    | AuthCommands::Login { config, dir, .. }
                    | AuthCommands::Whoami { config, dir, .. } => {
                        assert_eq!(config, Some(PathBuf::from(rc)));
                        assert_eq!(dir, Some(PathBuf::from(rd)));
                    }
                },
                other => panic!("unexpected {other:?}"),
            }
        }
    }

    #[test]
    #[ignore]
    fn wo_04_1_up_new_config_env_override_helper() {
        let Ok(path_raw) = env::var("MOLTEN_TEST_NEW_UP_CONFIG_PATH") else {
            return;
        };
        let (cfg, bootstrapped) = ensure_up_config(Path::new(&path_raw), Some("qoder"), None, None)
            .expect("ensure_up_config new config with env overrides");
        assert!(bootstrapped);
        assert!(cfg.auth.require_ssh_auth);
        assert_eq!(cfg.auth.ssh_key.as_deref(), Some("/env/id_ed25519"));
    }

    #[test]
    fn wo_04_1_ensure_up_config_upstream_override_and_new_env_overrides() {
        let tmp = TempDir::new().expect("tempdir");
        let existing = tmp.path().join("existing.toml");
        fs::write(
            &existing,
            "host = \"127.0.0.1\"\nport = 42001\nkey = \"existing-strong-key-012345\"\nupstream = \"acp\"\n",
        )
        .expect("write existing config");
        let (cfg, bootstrapped) =
            ensure_up_config(&existing, Some("dsh"), None, None).expect("ensure existing config");
        assert!(!bootstrapped);
        assert_eq!(cfg.upstream, "dsh");
        let on_disk = MoltenConfig::load_from_path(&existing).expect("reload existing");
        assert_eq!(on_disk.upstream, "dsh");

        let new_cfg_path = tmp.path().join("brand-new.toml");
        let exe = env::current_exe().expect("current_exe");
        let status = std::process::Command::new(exe)
            .args([
                "--exact",
                "tests::wo_04_1_up_new_config_env_override_helper",
                "--ignored",
            ])
            .env("MOLTEN_TEST_NEW_UP_CONFIG_PATH", &new_cfg_path)
            .env("MOLTEN_REQUIRE_SSH_AUTH", "1")
            .env("MOLTEN_SSH_KEY", "/env/id_ed25519")
            .status()
            .expect("run new up config env helper");
        assert!(status.success(), "helper failed: {status}");
    }

    #[test]
    fn wo_04_1_offline_boundaries_and_spill_ownership() {
        let tmp = TempDir::new().expect("tempdir");
        let dir = tmp.path().to_path_buf();
        let cfg = MoltenConfig::default();
        let bindings = SessionPlaneBindings::new(&dir);
        let db = StateDb::open(&dir).expect("open state db");
        db.upsert_fabric_endpoint_tx(
            &PlaneEndpointSpec {
                plane_id: "dyn_gpu".to_string(),
                mcp_url: "http://127.0.0.1:9999/mcp".to_string(),
                ..Default::default()
            },
            None,
        )
        .expect("insert dynamic fabric endpoint");
        let (templates, _) = offline_merged_templates(&cfg, &bindings);
        assert!(offline_is_known_plane(&cfg, &templates, &dir, "dyn_gpu"));
        assert!(!offline_is_known_plane(
            &cfg,
            &templates,
            &dir,
            "ghost_plane"
        ));

        let make_branch =
            |sid: &str, items: usize, at: i64, model: &str, opening: Option<String>| BranchRecord {
                session_id: sid.to_string(),
                items,
                turn_items: Some(items),
                v: Some(1),
                chain: format!("c-{sid}-{items}"),
                reply: "ok".to_string(),
                usage: None,
                model: model.to_string(),
                backend: None,
                at,
                instructions_fp: None,
                control_plane_fp: None,
                opening,
                client_session_fp: None,
                kept: None,
                deferred_notices: None,
                archived_at: None,
            };

        // apply_offline_branch: same timestamp compares items; long opening truncates with ellipsis.
        let mut agg = OfflineSessionAggregate::default();
        let long_opening = "a".repeat(CONTROL_OPENING_SUMMARY_MAX_CHARS + 20);
        apply_offline_branch(
            &mut agg,
            &make_branch("s-tie", 5, 100, "m1", Some(long_opening)),
        );
        assert!(agg.opening_summary.ends_with("..."));
        apply_offline_branch(
            &mut agg,
            &make_branch("s-tie", 3, 100, "m-old", Some("older".to_string())),
        );
        assert_eq!(agg.model, "m1");
        assert_eq!(agg.items, 5);
        apply_offline_branch(&mut agg, &make_branch("s-tie", 8, 100, "m2", None));
        assert_eq!(agg.model, "m2");
        assert_eq!(agg.items, 8);

        let book = BranchBook::new(&dir);
        let sid_a = "aaaa1111-0000-0000-0000-000000000001";
        let sid_b = "bbbb2222-0000-0000-0000-000000000002";
        book.put(make_branch(
            sid_a,
            2,
            1000,
            "m",
            Some("session a".to_string()),
        ));
        book.put(make_branch(
            sid_b,
            2,
            1001,
            "m",
            Some("session b".to_string()),
        ));
        let target = ControlTarget {
            state_dir: dir.clone(),
            cfg: cfg.clone(),
            base_url: closed_hub_url(),
            auth: Arc::new(
                SshTokenManager::new(&closed_hub_url(), None, None, None, false).expect("auth"),
            ),
            has_local_key: false,
            explicit_hub: false,
        };

        // Unindexed cb-*.txt file discovery and UTF-8 continuation alignment + bounds.
        let ctx_dir_a = context_dir_for(&dir, sid_a).expect("ctx dir a");
        fs::create_dir_all(&ctx_dir_a).expect("mkdir ctx a");
        let utf8_body = "中".repeat(40);
        fs::write(ctx_dir_a.join("cb-unindexed1.txt"), utf8_body.as_bytes())
            .expect("write unindexed block");
        let listed = offline_session_context_list(&target, sid_a).expect("context list");
        assert!(
            listed["blocks"]
                .as_array()
                .expect("blocks")
                .iter()
                .any(|b| b["id"] == json!("cb-unindexed1")),
            "{listed}"
        );
        let aligned =
            offline_session_context_read(&target, sid_a, "cb-unindexed1", Some(1), Some(64))
                .expect("utf8 aligned read");
        assert_eq!(aligned["offset"], json!(3));
        assert!(
            aligned["content"]
                .as_str()
                .expect("content")
                .starts_with('中')
        );
        let past_end =
            offline_session_context_read(&target, sid_a, "cb-unindexed1", Some(9999), Some(64))
                .expect("past end read");
        assert_eq!(past_end["content"], json!(""));
        assert_eq!(past_end["truncated"], json!(false));
        let bad_lim =
            offline_session_context_read(&target, sid_a, "cb-unindexed1", Some(0), Some(0))
                .expect_err("limit below minimum must fail");
        assert!(bad_lim.contains("invalid limit"), "{bad_lim}");

        // Spill ownership check: sid_a owns spill-owner1, sid_b must NOT read it.
        let spill_dir = dir.join("spill");
        fs::create_dir_all(&spill_dir).expect("mkdir spill");
        fs::write(spill_dir.join("spill-owner1.txt"), "secret-of-a").expect("write spill");
        book.record_transcript(
            sid_a,
            &[json!({ "role": "assistant", "content": "see spill-owner1" })],
        );
        let owned = offline_session_context_read(&target, sid_a, "spill-owner1", None, None)
            .expect("owner reads spill");
        assert_eq!(owned["content"], json!("secret-of-a"));
        let denied = offline_session_context_read(&target, sid_b, "spill-owner1", None, None)
            .expect_err("non-owner must not read spill");
        assert!(denied.contains("not found"), "{denied}");

        // Dynamic fabric plane binds cleanly offline; invalid/unknown planes fail.
        let bound_s = offline_session_bind(&target, sid_a, Some("dyn_gpu"))
            .expect("bind session to dynamic fabric plane");
        assert_eq!(bound_s["boundPlane"], json!("dyn_gpu"));
        let bound_w = offline_workspace_bind(&target, "/proj/dyn", "dyn_gpu")
            .expect("bind workspace to dynamic fabric plane");
        assert_eq!(bound_w["plane"], json!("dyn_gpu"));
        assert!(offline_session_bind(&target, sid_a, Some("bad/plane")).is_err());
        assert!(offline_session_bind(&target, sid_a, Some("ghost_plane")).is_err());
        assert!(offline_workspace_bind(&target, "/proj/dyn", "bad/plane").is_err());
        assert!(offline_workspace_bind(&target, "/proj/dyn", "ghost_plane").is_err());

        // DB write failure propagation on bind and delete (no swallowed let _ = errors).
        let raw_conn = rusqlite::Connection::open(state_db_path(&dir)).expect("open raw sqlite");
        raw_conn
            .execute_batch(
                "CREATE TRIGGER fail_plane_del BEFORE DELETE ON session_plane_bindings \
                 BEGIN SELECT RAISE(ABORT, 'injected_del_fail'); END; \
                 CREATE TRIGGER fail_plane_ins BEFORE INSERT ON session_plane_bindings \
                 BEGIN SELECT RAISE(ABORT, 'injected_ins_fail'); END; \
                 CREATE TRIGGER fail_ws_ins BEFORE INSERT ON workspace_planes \
                 BEGIN SELECT RAISE(ABORT, 'injected_ws_fail'); END; \
                 CREATE TRIGGER fail_ws_upd BEFORE UPDATE ON workspace_planes \
                 BEGIN SELECT RAISE(ABORT, 'injected_ws_upd_fail'); END;",
            )
            .expect("install triggers");
        drop(raw_conn);
        let del_err = offline_session_delete(&target, sid_a)
            .expect_err("delete must propagate clear_plane_binding error");
        assert!(
            del_err.contains("failed clearing session plane binding"),
            "{del_err}"
        );
        assert!(
            BranchBook::new(&dir)
                .all()
                .iter()
                .any(|b| b.session_id == sid_a),
            "session branch must survive when clear_plane_binding fails"
        );
        let bind_err = offline_session_bind(&target, sid_a, Some("local"))
            .expect_err("session bind must propagate db error");
        assert!(
            bind_err.contains("failed persisting session plane binding"),
            "{bind_err}"
        );
        let ws_err = offline_workspace_bind(&target, "/proj/fail", "local")
            .expect_err("workspace bind must propagate db error");
        assert!(
            ws_err.contains("failed persisting workspace binding"),
            "{ws_err}"
        );
    }

    #[tokio::test]
    async fn wo_04_1_cmd_mcp_serve_validation_and_static_key_policy() {
        let tmp = TempDir::new().expect("tempdir");
        let state_dir = tmp.path().join("state");
        fs::create_dir_all(&state_dir).expect("mkdir state");

        let base_args =
            |key: Option<&str>, mcp_url: Option<&str>, mcp_stdio: Vec<String>| McpServeArgs {
                host: Some("127.0.0.1".to_string()),
                port: Some(0),
                path: "/mcp".to_string(),
                mcp_url: mcp_url.map(str::to_string),
                mcp_stdio,
                harness: None,
                harness_cmd: Vec::new(),
                workspace: None,
                idle_timeout_secs: 60,
                key: key.map(str::to_string),
                authorized_keys: None,
                require_ssh_auth: false,
                config: None,
                dir: Some(state_dir.clone()),
            };

        let no_backend = tokio::time::timeout(
            Duration::from_secs(2),
            cmd_mcp_serve_until(base_args(None, None, Vec::new()), async {
                tokio::time::sleep(Duration::from_secs(5)).await
            }),
        )
        .await
        .expect("mcp-serve validation must fail promptly without starting server")
        .expect_err("missing backend must fail");
        assert!(no_backend.contains("required"), "{no_backend}");

        let empty_stdio = tokio::time::timeout(
            Duration::from_secs(2),
            cmd_mcp_serve_until(base_args(None, None, vec!["".to_string()]), async {
                tokio::time::sleep(Duration::from_secs(5)).await
            }),
        )
        .await
        .expect("mcp-serve validation must fail promptly without starting server")
        .expect_err("empty --mcp-stdio must fail");
        assert!(empty_stdio.contains("must not be empty"), "{empty_stdio}");

        let bad_url = tokio::time::timeout(
            Duration::from_secs(2),
            cmd_mcp_serve_until(
                base_args(None, Some("ftp://127.0.0.1/mcp"), Vec::new()),
                async { tokio::time::sleep(Duration::from_secs(5)).await },
            ),
        )
        .await
        .expect("mcp-serve validation must fail promptly without starting server")
        .expect_err("invalid --mcp-url must fail");
        assert!(bad_url.contains("invalid --mcp-url"), "{bad_url}");

        let mut placeholder_args = base_args(Some("CHANGE_ME"), None, Vec::new());
        placeholder_args.harness = Some("custom".to_string());
        let placeholder_err = tokio::time::timeout(
            Duration::from_secs(2),
            cmd_mcp_serve_until(placeholder_args, async {
                tokio::time::sleep(Duration::from_secs(5)).await
            }),
        )
        .await
        .expect("mcp-serve validation must fail promptly without starting server")
        .expect_err("CHANGE_ME key must be refused");
        assert!(placeholder_err.contains("CHANGE_ME"), "{placeholder_err}");

        // Providing --key disables allow_open_loopback on loopback.
        let port = {
            let l = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral");
            l.local_addr().expect("addr").port()
        };
        let mut keyed_args = base_args(Some("strong-loopback-key-999"), None, Vec::new());
        keyed_args.port = Some(port);
        keyed_args.harness = Some("custom".to_string());
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let serve_task = tokio::spawn(async move {
            cmd_mcp_serve_until(keyed_args, async move {
                let _ = rx.await;
            })
            .await
        });
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(3))
            .build()
            .expect("http client");
        let url = format!("http://127.0.0.1:{port}/mcp");
        let mut ready = false;
        for _ in 0..100 {
            if tokio::net::TcpStream::connect(("127.0.0.1", port))
                .await
                .is_ok()
            {
                ready = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(ready, "keyed mcp-serve listener must start");
        let unauth = client
            .post(&url)
            .json(&json!({ "jsonrpc": "2.0", "id": 1, "method": "ping", "params": {} }))
            .send()
            .await
            .expect("unauth request");
        assert_eq!(unauth.status().as_u16(), 401);
        let authed = client
            .post(&url)
            .bearer_auth("strong-loopback-key-999")
            .json(&json!({ "jsonrpc": "2.0", "id": 2, "method": "ping", "params": {} }))
            .send()
            .await
            .expect("authed request");
        assert!(authed.status().is_success(), "status={}", authed.status());
        let _ = tx.send(());
        let _ = tokio::time::timeout(Duration::from_secs(3), serve_task).await;
    }

    #[tokio::test]
    async fn wo_04_1_ssh_401_refresh_single_retry_and_woken_token_clear() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

        use axum::extract::State;
        use axum::http::{HeaderMap, StatusCode, header::AUTHORIZATION};
        use axum::routing::{get, post};
        use axum::{Json, Router};
        use molten_core::ssh_auth::{
            AUTHORIZED_KEYS_FILENAME, SSH_CHALLENGE_PATH, SSH_VERIFY_PATH, SshAuthVerifier,
            SshVerifyRequest,
        };

        #[derive(Clone)]
        struct RefreshMock {
            verifier: Arc<SshAuthVerifier>,
            always_401: Arc<AtomicBool>,
            challenge_hits: Arc<AtomicUsize>,
            api_hits: Arc<AtomicUsize>,
        }

        let tmp = TempDir::new().expect("tempdir");
        let priv_key = tmp.path().join("id_ed25519");
        let pub_key = tmp.path().join("id_ed25519.pub");
        let keygen = std::process::Command::new("ssh-keygen")
            .args(["-t", "ed25519", "-N", "", "-C", "refresh-test", "-f"])
            .arg(&priv_key)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .expect("ssh-keygen");
        assert!(keygen.success());
        let auth_dir = tmp.path().join("auth");
        fs::create_dir_all(&auth_dir).expect("mkdir auth");
        add_authorized_key_to_file(
            &auth_dir.join(AUTHORIZED_KEYS_FILENAME),
            pub_key.to_str().expect("pub utf8"),
            Some("refresh-test"),
        )
        .expect("add authorized key");
        fs::remove_file(&pub_key).expect("remove temp .pub sibling");

        let st = RefreshMock {
            verifier: Arc::new(SshAuthVerifier::new(
                auth_dir,
                None,
                Vec::new(),
                3600,
                true,
                "unused".to_string(),
            )),
            always_401: Arc::new(AtomicBool::new(false)),
            challenge_hits: Arc::new(AtomicUsize::new(0)),
            api_hits: Arc::new(AtomicUsize::new(0)),
        };

        async fn handle_api(st: RefreshMock, headers: HeaderMap) -> (StatusCode, Json<Value>) {
            st.api_hits.fetch_add(1, Ordering::SeqCst);
            let tok = headers
                .get(AUTHORIZATION)
                .and_then(|v| v.to_str().ok())
                .and_then(|raw| raw.strip_prefix("Bearer "))
                .unwrap_or("");
            if !st.always_401.load(Ordering::SeqCst)
                && st.verifier.validate_ssh_token(tok).is_some()
            {
                (
                    StatusCode::OK,
                    Json(json!({ "jsonrpc": "2.0", "id": 1, "result": { "ok": true } })),
                )
            } else {
                (
                    StatusCode::UNAUTHORIZED,
                    Json(json!({ "error": "unauthorized" })),
                )
            }
        }

        let app = Router::new()
            .route(
                SSH_CHALLENGE_PATH,
                post(|State(st): State<RefreshMock>| async move {
                    st.challenge_hits.fetch_add(1, Ordering::SeqCst);
                    (StatusCode::OK, Json(json!(st.verifier.issue_challenge())))
                }),
            )
            .route(
                SSH_VERIFY_PATH,
                post(
                    |State(st): State<RefreshMock>, Json(req): Json<SshVerifyRequest>| async move {
                        match st.verifier.verify_challenge(req).await {
                            Ok(resp) => (StatusCode::OK, Json(json!(resp))),
                            Err(err) => (StatusCode::UNAUTHORIZED, Json(json!({ "error": err }))),
                        }
                    },
                ),
            )
            .route(
                "/v1/mcp",
                post(|State(st): State<RefreshMock>, headers: HeaderMap| handle_api(st, headers)),
            )
            .route(
                "/v1/fabric/reasoning/mcp-bridge",
                post(|State(st): State<RefreshMock>, headers: HeaderMap| handle_api(st, headers)),
            )
            .route(
                "/v1/state",
                get(|State(st): State<RefreshMock>, headers: HeaderMap| handle_api(st, headers)),
            )
            .with_state(st.clone());

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind refresh mock");
        let addr = listener.local_addr().expect("addr");
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app)
                .with_graceful_shutdown(async {
                    let _ = rx.await;
                })
                .await;
        });
        let hub_url = format!("http://{addr}");
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(3))
            .build()
            .expect("http client");
        let auth = Arc::new(
            SshTokenManager::new(
                &hub_url,
                Some(priv_key.to_string_lossy().into_owned()),
                None,
                Some(tmp.path().join("cache")),
                true,
            )
            .expect("ssh manager"),
        );

        // 1. UnifiedMcpBridgeContext::post_json clears stale woken_token on 401 refresh.
        let _ = auth.get_token(&client).await.expect("prime ssh token");
        st.challenge_hits.store(0, Ordering::SeqCst);
        st.api_hits.store(0, Ordering::SeqCst);
        let ctx = UnifiedMcpBridgeContext {
            client: client.clone(),
            url: format!("{hub_url}/v1/mcp"),
            auth: Arc::clone(&auth),
            headers: UnifiedMcpHeaders::default(),
            autowake: None,
            retry_budget: Duration::from_secs(2),
            woken_token: tokio::sync::Mutex::new(Some("stale-woken-token".to_string())),
        };
        let (status, body) = tokio::time::timeout(
            Duration::from_secs(3),
            ctx.post_json(&json!({ "jsonrpc": "2.0", "id": 1, "method": "ping" })),
        )
        .await
        .expect("401 refresh path must terminate promptly without infinite retry")
        .expect("post_json refresh ok");
        assert_eq!(status, 200);
        assert_eq!(body["result"]["ok"], json!(true));
        assert!(ctx.woken_token.lock().await.is_none());
        assert_eq!(st.challenge_hits.load(Ordering::SeqCst), 1);

        // Persistent 401 retries exactly once (no infinite loop).
        st.always_401.store(true, Ordering::SeqCst);
        st.challenge_hits.store(0, Ordering::SeqCst);
        st.api_hits.store(0, Ordering::SeqCst);
        let (status_p, _) = tokio::time::timeout(
            Duration::from_secs(3),
            ctx.post_json(&json!({ "jsonrpc": "2.0", "id": 2, "method": "ping" })),
        )
        .await
        .expect("401 refresh path must terminate promptly without infinite retry")
        .expect("post_json persistent 401 returns");
        assert_eq!(status_p, 401);
        assert_eq!(st.challenge_hits.load(Ordering::SeqCst), 1);
        assert_eq!(st.api_hits.load(Ordering::SeqCst), 2);

        // 2. handle_relay_connection: persistent 401 retries once, then recovers on next call.
        let relay_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind relay");
        let relay_addr = relay_listener.local_addr().expect("relay addr");
        let relay_state = ReasoningRelayState {
            hub_base: hub_url.clone(),
            hub_auth: Arc::clone(&auth),
            client: client.clone(),
        };
        let relay_srv_task = {
            let st_r = relay_state.clone();
            tokio::spawn(async move {
                for _ in 0..2 {
                    if let Ok((sock, _)) = relay_listener.accept().await {
                        handle_relay_connection(sock, st_r.clone()).await;
                    }
                }
            })
        };
        st.challenge_hits.store(0, Ordering::SeqCst);
        st.api_hits.store(0, Ordering::SeqCst);
        let relay_resp = client
            .post(format!("http://{relay_addr}/mcp"))
            .json(&json!({ "method": "tools/list" }))
            .send()
            .await
            .expect("relay persistent 401 req");
        assert_eq!(relay_resp.status().as_u16(), 401);
        assert_eq!(st.challenge_hits.load(Ordering::SeqCst), 1);
        assert_eq!(st.api_hits.load(Ordering::SeqCst), 2);

        st.always_401.store(false, Ordering::SeqCst);
        st.challenge_hits.store(0, Ordering::SeqCst);
        st.api_hits.store(0, Ordering::SeqCst);
        let relay_ok = client
            .post(format!("http://{relay_addr}/mcp"))
            .json(&json!({ "method": "tools/list" }))
            .send()
            .await
            .expect("relay recovery req");
        assert_eq!(relay_ok.status().as_u16(), 200);
        let _ = tokio::time::timeout(Duration::from_secs(3), relay_srv_task).await;
        st.always_401.store(true, Ordering::SeqCst);

        // 3. warm_reasoning_mcp_bridge_tokens: persistent 401 retries once.
        st.challenge_hits.store(0, Ordering::SeqCst);
        st.api_hits.store(0, Ordering::SeqCst);
        tokio::time::timeout(
            Duration::from_secs(3),
            warm_reasoning_mcp_bridge_tokens(&client, &hub_url, &auth, &["tok-1".to_string()]),
        )
        .await
        .expect("401 refresh path must terminate promptly without infinite retry");
        assert_eq!(st.challenge_hits.load(Ordering::SeqCst), 1);
        assert_eq!(st.api_hits.load(Ordering::SeqCst), 2);

        // 4. ControlTarget::request_json: persistent 401 retries once.
        st.challenge_hits.store(0, Ordering::SeqCst);
        st.api_hits.store(0, Ordering::SeqCst);
        let target = ControlTarget {
            state_dir: tmp.path().to_path_buf(),
            cfg: MoltenConfig::default(),
            base_url: hub_url.clone(),
            auth: Arc::clone(&auth),
            has_local_key: false,
            explicit_hub: true,
        };
        let target_err = match tokio::time::timeout(
            Duration::from_secs(3),
            target.request_json(reqwest::Method::GET, "/v1/state", None),
        )
        .await
        .expect("401 refresh path must terminate promptly without infinite retry")
        {
            Err(err) => err,
            Ok(_) => panic!("persistent 401 must error"),
        };
        assert!(target_err.contains("401"), "{target_err}");
        assert_eq!(st.challenge_hits.load(Ordering::SeqCst), 1);
        assert_eq!(st.api_hits.load(Ordering::SeqCst), 2);

        // Also confirm first-401 recovery on ControlTarget & warm_reasoning_mcp_bridge_tokens.
        st.always_401.store(false, Ordering::SeqCst);
        st.challenge_hits.store(0, Ordering::SeqCst);
        st.api_hits.store(0, Ordering::SeqCst);
        let ok_target = tokio::time::timeout(
            Duration::from_secs(3),
            target.request_json(reqwest::Method::GET, "/v1/state", None),
        )
        .await
        .expect("401 refresh path must terminate promptly without infinite retry")
        .expect("control target recovery");
        assert!(matches!(ok_target, HubCallOutcome::Online(_)));
        tokio::time::timeout(
            Duration::from_secs(3),
            warm_reasoning_mcp_bridge_tokens(&client, &hub_url, &auth, &["tok-ok".to_string()]),
        )
        .await
        .expect("401 refresh path must terminate promptly without infinite retry");

        let _ = tx.send(());
        let _ = tokio::time::timeout(Duration::from_secs(5), server).await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn wo_04_1_autowake_lock_pid_and_sigkill_escalation() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = TempDir::new().expect("tempdir");
        let state_dir = tmp.path().join("state");
        fs::create_dir_all(&state_dir).expect("mkdir state");

        // read_effective_local_key returns None for empty and CHANGE_ME.
        let cfg_path = state_dir.join("config.toml");
        fs::write(&cfg_path, "key = \"\"\n").expect("write empty key");
        assert_eq!(read_effective_local_key(&state_dir, None), None);
        fs::write(&cfg_path, "key = \"CHANGE_ME\"\n").expect("write CHANGE_ME");
        assert_eq!(read_effective_local_key(&state_dir, None), None);

        // try_acquire_autowake_lock contention returns Ok(None) and autowake times out.
        let lock_path = state_dir.join(AUTOWAKE_LOCK_FILE);
        let held = try_acquire_autowake_lock(&lock_path)
            .expect("acquire lock")
            .expect("first lock must succeed");
        assert!(
            try_acquire_autowake_lock(&lock_path)
                .expect("contended lock check")
                .is_none()
        );
        let closed_hub = closed_hub_url();
        let closed_port: u16 = closed_hub
            .rsplit(':')
            .next()
            .and_then(|s| s.parse().ok())
            .expect("closed port");
        let timeout_err = ensure_local_hub_autowake_with_timeout(
            &LocalAutoWakeConfig {
                hub_base: closed_hub.clone(),
                state_dir: state_dir.clone(),
                config_path: None,
                explicit_key: None,
                default_host: "127.0.0.1".to_string(),
                default_port: closed_port,
                exe_path: PathBuf::from("/usr/bin/true"),
            },
            Duration::from_millis(120),
        )
        .await
        .expect_err("contended lock must time out");
        assert!(timeout_err.contains("autowake lock"), "{timeout_err}");
        drop(held);

        // PID write failure (AUTOWAKE_PID_FILE is a directory) cleans up child and errors.
        let pid_state = tmp.path().join("pid-fail-state");
        fs::create_dir_all(pid_state.join(AUTOWAKE_PID_FILE)).expect("mkdir pid path");
        let sleep_wrapper = tmp.path().join("sleep-wrapper.sh");
        fs::write(&sleep_wrapper, "#!/bin/sh\nexec sleep 30\n").expect("write wrapper");
        let mut perms = fs::metadata(&sleep_wrapper).expect("meta").permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&sleep_wrapper, perms).expect("chmod");
        let pid_err = ensure_local_hub_autowake_with_timeout(
            &LocalAutoWakeConfig {
                hub_base: closed_hub.clone(),
                state_dir: pid_state.clone(),
                config_path: None,
                explicit_key: None,
                default_host: "127.0.0.1".to_string(),
                default_port: closed_port,
                exe_path: sleep_wrapper.clone(),
            },
            Duration::from_secs(2),
        )
        .await
        .expect_err("pid write failure must error");
        assert!(pid_err.contains("failed writing"), "{pid_err}");

        // stop_std_child_gracefully escalates SIGTERM-ignoring process to SIGKILL.
        let mut cmd = std::process::Command::new("sh");
        cmd.args(["-c", "trap '' TERM; exec sleep 30"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        {
            use std::os::unix::process::CommandExt;
            cmd.process_group(0);
        }
        let mut child = cmd.spawn().expect("spawn term-ignoring child");
        tokio::time::sleep(Duration::from_millis(80)).await;
        tokio::time::timeout(
            Duration::from_secs(5),
            stop_std_child_gracefully(&mut child),
        )
        .await
        .expect("SIGKILL escalation must complete within 5s");
        assert!(child.try_wait().expect("try_wait").is_some());

        // post_json surfacing local auto-wake failure.
        let ctx = UnifiedMcpBridgeContext {
            client: reqwest::Client::builder()
                .no_proxy()
                .timeout(Duration::from_secs(2))
                .build()
                .expect("client"),
            url: format!("{closed_hub}/v1/mcp"),
            auth: Arc::new(
                SshTokenManager::new(
                    &closed_hub,
                    None,
                    Some("local-key-123".to_string()),
                    None,
                    false,
                )
                .expect("auth"),
            ),
            headers: UnifiedMcpHeaders::default(),
            autowake: Some(LocalAutoWakeConfig {
                hub_base: closed_hub,
                state_dir: pid_state,
                config_path: None,
                explicit_key: None,
                default_host: "127.0.0.1".to_string(),
                default_port: closed_port,
                exe_path: PathBuf::from("/nonexistent/molten-bin-missing"),
            }),
            retry_budget: Duration::from_secs(1),
            woken_token: tokio::sync::Mutex::new(None),
        };
        let wake_err = ctx
            .post_json(&json!({ "jsonrpc": "2.0", "id": 1, "method": "ping" }))
            .await
            .expect_err("autowake failure must propagate");
        assert!(wake_err.contains("local auto-wake failed"), "{wake_err}");
    }

    #[tokio::test]
    async fn wo_04_1_human_render_status_and_up_helpers() {
        use axum::http::{HeaderMap, StatusCode, header::AUTHORIZATION};
        use axum::routing::{get, put};
        use axum::{Json, Router};

        let tmp = TempDir::new().expect("tempdir");
        let state_dir = tmp.path().join("state");
        fs::create_dir_all(&state_dir).expect("mkdir state");

        // collect_status_report & format_status_human defaults + activeCalls.
        let closed_hub = closed_hub_url();
        let closed_port: u16 = closed_hub
            .rsplit(':')
            .next()
            .and_then(|s| s.parse().ok())
            .expect("closed port");
        let cfg_json_path = state_dir.join("config.json");
        let cfg = MoltenConfig {
            host: "127.0.0.1".to_string(),
            port: closed_port,
            key: "helper-secret-key".to_string(),
            ..MoltenConfig::default()
        };
        write_molten_config_0600(&cfg_json_path, &cfg).expect("write config.json");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&cfg_json_path)
                .expect("meta")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600);
        }
        let report = collect_status_report(&StatusArgs {
            config: Some(cfg_json_path.clone()),
            dir: Some(state_dir.clone()),
            json: false,
        })
        .await
        .expect("collect status report");
        let status_txt = format_status_human(&report);
        assert!(status_txt.contains("live sessions:"), "{status_txt}");
        assert!(status_txt.contains("branches (0)"), "{status_txt}");
        let custom_status = format_status_human(&json!({
            "mode": "local",
            "server": "up",
            "address": "127.0.0.1:8318",
            "liveSessions": 1,
            "branches": [{
                "sessionId": "abcdef0123456789",
                "state": "live",
                "phase": "running",
                "latestSeq": 3,
                "activeCalls": ["Read", "Bash"],
                "items": 2,
                "lastActivity": "now",
                "model": "auto"
            }],
            "archived": []
        }));
        assert!(
            custom_status.contains("active=[Read,Bash]"),
            "{custom_status}"
        );

        // Human formatting branches across session, workspace, plane.
        let show_txt = format_session_human(
            &SessionCommands::Show {
                selector: "s1".to_string(),
                transcript: true,
            },
            &json!({
                "sessionId": "s1",
                "activeCalls": ["Bash"],
                "transcript": [{ "role": "assistant", "content": { "structured": true } }]
            }),
        );
        assert!(show_txt.contains("activeCalls: [Bash]"), "{show_txt}");
        assert!(show_txt.contains("structured"), "{show_txt}");
        assert!(
            format_session_human(
                &SessionCommands::Bind {
                    selector: "s1".to_string(),
                    plane: Some("gpu".to_string()),
                    clear: false,
                },
                &json!({ "sessionId": "s1", "boundPlane": "gpu", "effectivePlane": "gpu", "routeSource": "session-binding" })
            )
            .contains("bound to plane gpu")
        );
        assert!(
            format_session_human(
                &SessionCommands::Unbind { selector: "s1".to_string() },
                &json!({ "sessionId": "s1", "boundPlane": null, "effectivePlane": "local", "routeSource": "default" })
            )
            .contains("plane binding cleared")
        );
        assert!(
            format_workspace_human(
                &WorkspaceCommands::Bind {
                    workspace: "/w".to_string(),
                    plane: "gpu".to_string(),
                },
                &json!({ "workspace": "/w", "plane": "gpu" })
            )
            .contains("bound workspace /w -> gpu")
        );
        assert!(
            format_workspace_human(
                &WorkspaceCommands::Unbind {
                    workspace: "/w".to_string()
                },
                &json!({ "workspace": "/w", "deleted": true })
            )
            .contains("deleted=true")
        );
        let plane_txt = format_plane_human(&json!({
            "defaultPlane": "local",
            "planes": [
                { "id": "p_desc", "source": "static", "paramKeys": ["a", "b"], "description": "GPU box" },
                { "id": "p_min", "source": "fabric" }
            ]
        }));
        assert!(plane_txt.contains("paramKeys=a,b  GPU box"), "{plane_txt}");
        assert!(plane_txt.contains("paramKeys=-"), "{plane_txt}");

        // resolve_mobile_hint & format_up_summary_human.
        let ws = Path::new("/proj/demo");
        assert!(resolve_mobile_hint(false, false, "gpu", ws).contains("--mobile"));
        assert!(resolve_mobile_hint(true, true, "gpu", ws).contains("molten-gpu"));
        assert!(resolve_mobile_hint(true, false, "gpu", ws).contains("not found in PATH"));
        let up_summary = json!({
            "hubUrl": "http://127.0.0.1:8318",
            "plane": "local",
            "workspace": "/proj/demo",
            "client": "qoder",
            "configPath": "/cfg/config.toml",
            "wiredFiles": ["/cfg/mcp.json"],
            "mobileHint": "hint"
        });
        assert!(format_up_summary_human(&up_summary, true).contains("molten is ready"));
        assert!(format_up_summary_human(&up_summary, false).contains("dry-run ready"));

        // Offline session activate --clear-plane.
        let book = BranchBook::new(&state_dir);
        let sid = "cccc3333-0000-0000-0000-000000000003";
        book.put(BranchRecord {
            session_id: sid.to_string(),
            items: 1,
            turn_items: Some(1),
            v: Some(1),
            chain: "c1".to_string(),
            reply: "ok".to_string(),
            usage: None,
            model: "auto".to_string(),
            backend: None,
            at: 2000,
            instructions_fp: None,
            control_plane_fp: None,
            opening: Some("hello".to_string()),
            client_session_fp: None,
            kept: None,
            deferred_notices: None,
            archived_at: None,
        });
        let conn_off = ControlConnArgs {
            config: Some(cfg_json_path.clone()),
            dir: Some(state_dir.clone()),
            hub: None,
            key: Some("helper-secret-key".to_string()),
            ssh_key: None,
            json: true,
        };
        let activated = execute_session(
            &conn_off,
            &SessionCommands::Activate {
                selector: sid.to_string(),
                plane: None,
                clear_plane: true,
            },
        )
        .await
        .expect("offline activate --clear-plane");
        assert_eq!(activated["activated"], json!(true));
        assert!(activated["boundPlane"].is_null());

        // Online session show --transcript disconnect & context offset/limit query string.
        let captured_query = Arc::new(std::sync::Mutex::new(String::new()));
        let cq = captured_query.clone();
        let app = Router::new()
            .route(
                "/v1/sessions/s-drop",
                get(|| async { (StatusCode::OK, Json(json!({ "sessionId": "s-drop" }))) }),
            )
            .route(
                "/v1/sessions/s-drop/context/cb-1",
                get(move |axum::extract::RawQuery(q): axum::extract::RawQuery| {
                    let cq = cq.clone();
                    async move {
                        *cq.lock().expect("lock") = q.unwrap_or_default();
                        (
                            StatusCode::OK,
                            Json(json!({ "id": "cb-1", "content": "hi" })),
                        )
                    }
                }),
            )
            .route(
                "/v1/workspaces",
                put(|| async {
                    (
                        StatusCode::OK,
                        Json(json!({ "bound": true, "plane": "gpu" })),
                    )
                })
                .get(|| async {
                    (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        Json(json!({ "error": "get_boom" })),
                    )
                }),
            )
            .route(
                "/",
                get(|| async {
                    (
                        StatusCode::OK,
                        Json(json!({ "ok": true, "service": "molten" })),
                    )
                }),
            )
            .route(
                "/v1/state",
                get(|headers: HeaderMap| async move {
                    let ok = headers.get(AUTHORIZATION).and_then(|v| v.to_str().ok())
                        == Some("Bearer right-key");
                    if ok {
                        (StatusCode::OK, Json(json!({ "ok": true })))
                    } else {
                        (
                            StatusCode::UNAUTHORIZED,
                            Json(json!({ "error": "bad_key" })),
                        )
                    }
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind helper mock");
        let addr = listener.local_addr().expect("addr");
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app)
                .with_graceful_shutdown(async {
                    let _ = rx.await;
                })
                .await;
        });
        let mock_hub = format!("http://{addr}");
        let conn_on = ControlConnArgs {
            config: Some(cfg_json_path),
            dir: Some(state_dir),
            hub: Some(mock_hub.clone()),
            key: Some("right-key".to_string()),
            ssh_key: None,
            json: true,
        };
        let _ = execute_session(
            &conn_on,
            &SessionCommands::Context {
                selector: "s-drop".to_string(),
                block_id: Some("cb-1".to_string()),
                offset: Some(12),
                limit: Some(64),
            },
        )
        .await
        .expect("context query");
        assert_eq!(
            captured_query.lock().expect("lock").as_str(),
            "offset=12&limit=64"
        );

        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(2))
            .build()
            .expect("http client");
        let get_fail = bind_and_verify_up_workspace(&client, &mock_hub, "right-key", ws, "gpu")
            .await
            .expect_err("GET failure must propagate");
        assert!(
            get_fail.contains("failed verifying workspace routing"),
            "{get_fail}"
        );

        // wait_for_hub_ready: wrong key conflicts must not report ready; exited child must fail.
        let mut live_child = tokio::process::Command::new("sleep")
            .arg("30")
            .kill_on_drop(true)
            .spawn()
            .expect("spawn live sleep");
        let wrong_key_err = wait_for_hub_ready(
            &client,
            &mock_hub,
            "wrong-key",
            &mut live_child,
            Duration::from_millis(250),
        )
        .await
        .expect_err("wrong key must not pass readiness");
        assert!(wrong_key_err.contains("timed out"), "{wrong_key_err}");
        wait_for_hub_ready(
            &client,
            &mock_hub,
            "right-key",
            &mut live_child,
            Duration::from_secs(2),
        )
        .await
        .expect("matching service and key must pass readiness");
        stop_child_gracefully(&mut live_child).await;

        let mut exited_child = tokio::process::Command::new("sh")
            .args(["-c", "exit 7"])
            .spawn()
            .expect("spawn exited child");
        let _ = exited_child.wait().await;
        let early_err = wait_for_hub_ready(
            &client,
            &mock_hub,
            "right-key",
            &mut exited_child,
            Duration::from_secs(2),
        )
        .await
        .expect_err("exited child must fail even if port answers ok");
        assert!(early_err.contains("exited early"), "{early_err}");

        // Verify wait_for_hub_ready rejects non-molten {"ok": true} server.
        let decoy_app = Router::new().route("/", get(|| async { Json(json!({ "ok": true })) }));
        let decoy_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind decoy");
        let decoy_addr = decoy_listener.local_addr().expect("decoy addr");
        let (dtx, drx) = tokio::sync::oneshot::channel::<()>();
        let decoy_srv = tokio::spawn(async move {
            let _ = axum::serve(decoy_listener, decoy_app)
                .with_graceful_shutdown(async {
                    let _ = drx.await;
                })
                .await;
        });
        let mut live_child2 = tokio::process::Command::new("sleep")
            .arg("30")
            .kill_on_drop(true)
            .spawn()
            .expect("spawn live sleep 2");
        let decoy_err = wait_for_hub_ready(
            &client,
            &format!("http://{decoy_addr}"),
            "",
            &mut live_child2,
            Duration::from_millis(250),
        )
        .await
        .expect_err("non-molten decoy must not pass readiness");
        assert!(decoy_err.contains("timed out"), "{decoy_err}");
        stop_child_gracefully(&mut live_child2).await;
        let _ = dtx.send(());
        let _ = tokio::time::timeout(Duration::from_secs(5), decoy_srv).await;

        // Shut down mock server before verifying session show --transcript disconnect handling.
        let _ = tx.send(());
        let _ = tokio::time::timeout(Duration::from_secs(5), server).await;

        // Two-step server: first GET /v1/sessions/s-drop succeeds, then transcript drops connection.
        let disc_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind disconnect mock");
        let disc_addr = disc_listener.local_addr().expect("disc addr");
        let disc_srv = tokio::spawn(async move {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            if let Ok((mut s1, _)) = disc_listener.accept().await {
                let mut buf = [0u8; 1024];
                let _ = s1.read(&mut buf).await;
                let body = "{\"sessionId\":\"s-drop\"}";
                let resp = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = s1.write_all(resp.as_bytes()).await;
            }
            drop(disc_listener);
        });
        let disc_hub = format!("http://{disc_addr}");
        let disc_err = execute_session(
            &ControlConnArgs {
                config: None,
                dir: None,
                hub: Some(disc_hub),
                key: Some("k".to_string()),
                ssh_key: None,
                json: true,
            },
            &SessionCommands::Show {
                selector: "s-drop".to_string(),
                transcript: true,
            },
        )
        .await
        .expect_err("mid-fetch disconnect must error");
        let _ = tokio::time::timeout(Duration::from_secs(5), disc_srv).await;
        assert!(
            disc_err.contains("failed") || disc_err.contains("unreachable"),
            "{disc_err}"
        );
    }

    #[test]
    fn wo_04_04_1_cli_help_exact_strings() {
        use clap::CommandFactory;

        let mut cmd = Cli::command();
        cmd.build();

        let mcp_cmd = cmd.find_subcommand("mcp").expect("mcp subcommand");
        let mcp_hub_help = mcp_cmd
            .get_arguments()
            .find(|a| a.get_id() == "hub")
            .expect("mcp --hub arg")
            .get_help()
            .expect("mcp --hub help")
            .to_string();
        assert_eq!(
            mcp_hub_help,
            "Explicit hub base URL (defaults to local config host/port; non-local uses SSH auth)"
        );
        let mcp_long_help = mcp_cmd.clone().render_long_help().to_string();
        assert!(!mcp_long_help.contains("[osmp_mut]"), "{mcp_long_help}");

        let plane_mcp_cmd = cmd
            .find_subcommand("plane-mcp")
            .expect("plane-mcp subcommand");
        let plane_arg_help = plane_mcp_cmd
            .get_arguments()
            .find(|a| a.get_id() == "plane")
            .expect("plane-mcp --plane arg")
            .get_help()
            .expect("plane-mcp --plane help")
            .to_string();
        assert_eq!(
            plane_arg_help,
            "Optional target execution plane identifier (when omitted, falls back to the unified /v1/mcp bus)"
        );
        let plane_long_help = plane_mcp_cmd.clone().render_long_help().to_string();
        assert!(!plane_long_help.contains("[osmp_mut]"), "{plane_long_help}");
    }

    #[test]
    fn wo_04_04_1_format_and_offline_plane_exact_outputs() {
        // m038: distributedFabric.enabled defaults to false when omitted.
        let status_txt = format_status_human(&json!({
            "mode": "local",
            "server": "up",
            "address": "127.0.0.1:8318",
            "liveSessions": 0,
            "branches": [],
            "archived": [],
            "distributedFabric": {}
        }));
        assert!(
            status_txt.lines().any(|line| line
                == "distributed fabric: enabled=false plane_endpoints=0 reasoning_slots=0"),
            "{status_txt}"
        );

        // m162 & m166: offline_build_planes_list filters empty id/url and sets hasEndpoint from is_some().
        let tmp = TempDir::new().expect("tempdir");
        let cfg = MoltenConfig {
            execution_planes: vec![ExecutionPlaneSpec {
                id: "tpl_no_ep".to_string(),
                description: "template only".to_string(),
                params: Map::new(),
                inject_plane_key: true,
            }],
            plane_endpoints: vec![
                PlaneEndpointSpec {
                    plane_id: "fab_a".to_string(),
                    mcp_url: "http://127.0.0.1:9001/mcp".to_string(),
                    ..Default::default()
                },
                PlaneEndpointSpec {
                    plane_id: "   ".to_string(),
                    mcp_url: "http://127.0.0.1:9002/mcp".to_string(),
                    ..Default::default()
                },
                PlaneEndpointSpec {
                    plane_id: "fab_empty_url".to_string(),
                    mcp_url: "   ".to_string(),
                    ..Default::default()
                },
            ],
            ..MoltenConfig::default()
        };
        let planes =
            offline_build_planes_list(&cfg, &SessionPlaneBindings::new(tmp.path()), tmp.path());
        let ids: Vec<&str> = planes
            .iter()
            .filter_map(|p| p.get("id").and_then(Value::as_str))
            .collect();
        assert_eq!(ids, vec!["fab_a", "tpl_no_ep"]);
        let fab_a = planes
            .iter()
            .find(|p| p["id"] == json!("fab_a"))
            .expect("fab_a plane");
        assert_eq!(fab_a["hasEndpoint"], json!(true));
        assert_eq!(fab_a["connected"], json!(true));
        assert_eq!(fab_a["endpointUrl"], json!("http://127.0.0.1:9001/mcp"));
        let tpl = planes
            .iter()
            .find(|p| p["id"] == json!("tpl_no_ep"))
            .expect("tpl_no_ep plane");
        assert_eq!(tpl["hasEndpoint"], json!(false));
        assert_eq!(tpl["connected"], json!(false));
        assert!(tpl["endpointUrl"].is_null());

        // m177: exact format_session_summary_line output.
        let ts = 1_700_000_000_000_i64;
        let expected_last = format_iso_ms(ts);
        let session_line = format_session_summary_line(&json!({
            "sessionId": "abcdef0123456789",
            "phase": "running",
            "latestSeq": 7,
            "activeCalls": ["Bash"],
            "effectivePlane": "gpu",
            "routeSource": "binding",
            "workspace": "/w",
            "model": "auto",
            "items": 3,
            "lastActiveAt": ts
        }));
        assert_eq!(
            session_line,
            format!(
                "  abcdef012345  phase=running  seq=7  active=[Bash]  plane=gpu (binding)  workspace=/w  model=auto  items=3  last={expected_last}"
            )
        );

        // m178 & m179: exact format_plane_line output without description and default inflight=0.
        assert_eq!(
            format_plane_line(&json!({ "id": "p1" })),
            "  p1  source=unknown  connected=false  workers=0  harnessState=cold  inflight=0  workspace=-  paramKeys=-"
        );

        // m180: exact format_plane_line output with description.
        assert_eq!(
            format_plane_line(&json!({
                "id": "p2",
                "source": "static",
                "connected": true,
                "workers": 2,
                "harnessState": "warm",
                "inflightCalls": 3,
                "workspaceRoot": "/srv/repo",
                "paramKeys": ["a", "b"],
                "description": "GPU plane"
            })),
            "  p2  source=static  connected=true  workers=2  harnessState=warm  inflight=3  workspace=/srv/repo  paramKeys=a,b  GPU plane"
        );

        // m189: is_generated_unified_mcp_server rejects blank flag values.
        let exe = "/bin/molten";
        let target_hub = "http://127.0.0.1:8318";
        assert!(!is_generated_unified_mcp_server(
            &json!({
                "command": exe,
                "args": ["mcp", "--hub", target_hub, "--key", "   "]
            }),
            exe,
            target_hub
        ));
        assert!(!is_generated_unified_mcp_server(
            &json!({
                "command": exe,
                "args": ["mcp", "--hub", "   "]
            }),
            exe,
            target_hub
        ));
    }

    #[tokio::test]
    async fn wo_04_04_1_dsh_env_exact_content() {
        // m224: exact molten.env content for dsh client.
        let tmp = TempDir::new().expect("tempdir");
        let hub = closed_hub_url();
        let dsh_dir = tmp.path().join("dsh");
        let _ = execute_connect(&ConnectArgs {
            client: "dsh".to_string(),
            conn: ControlConnArgs {
                hub: Some(hub.clone()),
                key: Some("k-dsh".to_string()),
                json: true,
                ..Default::default()
            },
            client_dir: Some(dsh_dir.clone()),
            workspace: None,
            plane: None,
            session: None,
            mcp_only: false,
        })
        .await
        .expect("connect dsh");
        let dsh_env = fs::read_to_string(dsh_dir.join("molten.env")).expect("read dsh molten.env");
        assert_eq!(
            dsh_env,
            format!(
                "export OPENAI_BASE_URL={hub}/v1\nexport OPENAI_API_KEY=k-dsh\nexport MOLTEN_API_KEY=k-dsh\n"
            )
        );
    }

    #[cfg(unix)]
    #[test]
    fn wo_04_04_1_autowake_lock_fifo_error_prefix() {
        // m080: non-WouldBlock flock error formats with exact prefix.
        let tmp = TempDir::new().expect("tempdir");
        let fifo_path = tmp.path().join("autowake.fifo");
        let status = std::process::Command::new("mkfifo")
            .arg(&fifo_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .expect("spawn mkfifo");
        assert!(status.success(), "mkfifo failed");
        assert!(
            fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&fifo_path)
                .is_ok(),
            "open fifo read+write must succeed so failure comes from try_lock_exclusive"
        );
        let err = match try_acquire_autowake_lock(&fifo_path) {
            Err(err) => err,
            Ok(_) => panic!("flock on fifo must return non-contention error on unix/darwin"),
        };
        let prefix = format!("cannot acquire autowake lock {}: ", fifo_path.display());
        assert!(
            err.starts_with(&prefix),
            "expected prefix {prefix:?}, got {err:?}"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn wo_04_04_1_stop_std_child_gracefully_final_kill_fallback() {
        use std::os::unix::process::{CommandExt, ExitStatusExt};

        struct ProcGuard(Option<std::process::Child>);
        impl Drop for ProcGuard {
            fn drop(&mut self) {
                if let Some(child) = self.0.as_mut() {
                    let _ = child.kill();
                    let _ = child.wait();
                }
            }
        }

        // m085: place child in a separate dummy process group so kill(-child.id()) returns ESRCH
        // and only the final child.kill() fallback terminates it before sleep(3) exits 0.
        let tmp = TempDir::new().expect("tempdir");
        let ready_path = tmp.path().join("pgid-ready");
        let dummy_leader = std::process::Command::new("sleep")
            .arg("6")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .process_group(0)
            .spawn()
            .expect("spawn dummy leader");
        let dummy_pid = dummy_leader.id();
        let _dummy_guard = ProcGuard(Some(dummy_leader));

        let mut child = std::process::Command::new("python3")
            .args([
                "-c",
                "import os,signal,sys,time; signal.signal(signal.SIGTERM, signal.SIG_IGN); os.setpgid(0, int(sys.argv[1])); open(sys.argv[2], 'w').close(); time.sleep(3)",
                &dummy_pid.to_string(),
                ready_path.to_str().expect("ready utf8"),
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn python3 sleeper");

        let ready_deadline = Instant::now() + Duration::from_secs(2);
        while !ready_path.exists() {
            assert!(
                Instant::now() < ready_deadline,
                "timed out waiting for child setpgid marker"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        stop_std_child_gracefully(&mut child).await;
        let status = child
            .try_wait()
            .expect("try_wait after stop")
            .expect("child must have exited");
        assert_eq!(
            status.signal(),
            Some(9),
            "expected SIGKILL fallback in stop_std_child_gracefully, got {status:?}"
        );
    }

    #[tokio::test]
    async fn wo_04_04_1_post_json_ssh_connect_autowake_once_and_error() {
        use molten_core::ssh_auth::SSH_CHALLENGE_PATH;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let tmp = TempDir::new().expect("tempdir");
        let priv_key = tmp.path().join("id_ed25519");
        let status = std::process::Command::new("ssh-keygen")
            .args(["-t", "ed25519", "-N", "", "-C", "wo04041@test", "-f"])
            .arg(&priv_key)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .expect("spawn ssh-keygen");
        assert!(status.success(), "ssh-keygen failed");
        let priv_key_str = priv_key.to_string_lossy().into_owned();

        // m107: SSH connect failure triggers local auto-wake and returns formatted wake error.
        let closed_hub = closed_hub_url();
        let closed_port: u16 = closed_hub
            .rsplit(':')
            .next()
            .and_then(|s| s.parse().ok())
            .expect("closed port");
        let ctx_err = UnifiedMcpBridgeContext {
            client: reqwest::Client::builder()
                .no_proxy()
                .timeout(Duration::from_secs(2))
                .build()
                .expect("client"),
            url: format!("{closed_hub}/v1/mcp"),
            auth: Arc::new(
                SshTokenManager::new(&closed_hub, Some(priv_key_str.clone()), None, None, true)
                    .expect("ssh auth"),
            ),
            headers: UnifiedMcpHeaders::default(),
            autowake: Some(LocalAutoWakeConfig {
                hub_base: closed_hub.clone(),
                state_dir: tmp.path().join("aw-err-state"),
                config_path: None,
                explicit_key: None,
                default_host: "127.0.0.1".to_string(),
                default_port: closed_port,
                exe_path: PathBuf::from("/nonexistent/molten-bin-missing"),
            }),
            retry_budget: Duration::from_millis(100),
            woken_token: tokio::sync::Mutex::new(None),
        };
        let wake_err = tokio::time::timeout(
            Duration::from_secs(2),
            ctx_err.post_json(&json!({ "jsonrpc": "2.0", "id": 1, "method": "ping" })),
        )
        .await
        .expect("m107 bounded")
        .expect_err("ssh connect + autowake fail must error");
        assert!(
            wake_err.starts_with(&format!("SSH auth for {closed_hub}/v1/mcp failed (")),
            "{wake_err}"
        );
        assert!(
            wake_err.contains("); local auto-wake failed: failed spawning background molten serve"),
            "{wake_err}"
        );

        // m105: /health succeeds so auto-wake returns Ok(None), while SSH challenge drops TCP.
        // attempted_autowake must flip to true so auto-wake runs strictly once and retry budget expires.
        let health_hits = Arc::new(AtomicUsize::new(0));
        let challenge_hits = Arc::new(AtomicUsize::new(0));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind ssh drop mock");
        let addr = listener.local_addr().expect("local_addr");
        let (tx, mut rx) = tokio::sync::oneshot::channel::<()>();
        let health_hits_srv = Arc::clone(&health_hits);
        let challenge_hits_srv = Arc::clone(&challenge_hits);
        let srv = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut rx => break,
                    accepted = listener.accept() => {
                        let Ok((mut stream, _)) = accepted else { break };
                        let mut buf = [0u8; 2048];
                        let n = tokio::time::timeout(Duration::from_secs(1), stream.read(&mut buf))
                            .await
                            .ok()
                            .and_then(Result::ok)
                            .unwrap_or(0);
                        let req = String::from_utf8_lossy(&buf[..n]);
                        let first_line = req.lines().next().unwrap_or("");
                        if first_line.starts_with("GET /health ") {
                            health_hits_srv.fetch_add(1, Ordering::SeqCst);
                            let _ = stream
                                .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: close\r\n\r\nok")
                                .await;
                        } else if first_line.starts_with(&format!("POST {SSH_CHALLENGE_PATH} ")) {
                            challenge_hits_srv.fetch_add(1, Ordering::SeqCst);
                            // Drop immediately so reqwest returns a connect/transport error.
                        }
                    }
                }
            }
        });
        let mock_hub = format!("http://{addr}");
        let ctx_once = UnifiedMcpBridgeContext {
            client: reqwest::Client::builder()
                .no_proxy()
                .timeout(Duration::from_secs(1))
                .build()
                .expect("client"),
            url: format!("{mock_hub}/v1/mcp"),
            auth: Arc::new(
                SshTokenManager::new(&mock_hub, Some(priv_key_str), None, None, true)
                    .expect("ssh auth"),
            ),
            headers: UnifiedMcpHeaders::default(),
            autowake: Some(LocalAutoWakeConfig {
                hub_base: mock_hub.clone(),
                state_dir: tmp.path().join("aw-once-state"),
                config_path: None,
                explicit_key: None,
                default_host: "127.0.0.1".to_string(),
                default_port: addr.port(),
                exe_path: PathBuf::from("/nonexistent/molten-bin-missing"),
            }),
            retry_budget: Duration::from_millis(200),
            woken_token: tokio::sync::Mutex::new(None),
        };
        let once_res = tokio::time::timeout(
            Duration::from_secs(2),
            ctx_once.post_json(&json!({ "jsonrpc": "2.0", "id": 2, "method": "ping" })),
        )
        .await
        .expect("m105 must stop after retry_budget instead of looping on autowake");
        let _ = tx.send(());
        let _ = tokio::time::timeout(Duration::from_secs(2), srv).await;
        let once_err = once_res.expect_err("persistent challenge drop must fail");
        assert!(
            once_err.starts_with("SSH auth challenge request to "),
            "{once_err}"
        );
        assert!(challenge_hits.load(Ordering::SeqCst) >= 1);
        assert_eq!(
            health_hits.load(Ordering::SeqCst),
            1,
            "local auto-wake must run strictly once when attempted_autowake is set to true"
        );
    }

    async fn read_http_request_bounded(stream: &mut tokio::net::TcpStream) -> bool {
        let mut buf: Vec<u8> = Vec::with_capacity(1024);
        let mut chunk = [0u8; 1024];
        let header_end = loop {
            let Ok(Ok(n)) =
                tokio::time::timeout(Duration::from_secs(2), stream.read(&mut chunk)).await
            else {
                return false;
            };
            if n == 0 {
                return false;
            }
            buf.extend_from_slice(&chunk[..n]);
            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break pos + 4;
            }
            if buf.len() > 16_384 {
                return false;
            }
        };
        let headers = String::from_utf8_lossy(&buf[..header_end]);
        let content_len = headers
            .lines()
            .find_map(|line| {
                let (k, v) = line.split_once(':')?;
                k.trim()
                    .eq_ignore_ascii_case("content-length")
                    .then(|| v.trim().parse::<usize>().ok())?
            })
            .unwrap_or(0);
        while buf.len() < header_end + content_len {
            let Ok(Ok(n)) =
                tokio::time::timeout(Duration::from_secs(2), stream.read(&mut chunk)).await
            else {
                return false;
            };
            if n == 0 {
                break;
            }
            buf.extend_from_slice(&chunk[..n]);
        }
        true
    }

    #[tokio::test]
    async fn wo_04_04_1_bridge_ctx_no_proxy_branch() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        // Child probe runs with HTTP_PROXY set safely via Command::env (no unsafe env::set_var).
        if env::var_os("MOLTEN_TEST_PROXY_CHILD").is_some() {
            let tmp = TempDir::new().expect("tempdir");
            let exe = env::current_exe().expect("current_exe");
            let target_port: u16 = env::var("MOLTEN_TEST_TARGET_PORT")
                .expect("target port env")
                .parse()
                .expect("parse target port");

            let mut local_ctx = build_unified_mcp_bridge_context(
                &McpBridgeArgs {
                    hub: Some(format!("http://127.0.0.1:{target_port}")),
                    plane: None,
                    session: None,
                    workspace: None,
                    client_scope: None,
                    key: Some("k-local".to_string()),
                    ssh_key: None,
                    timeout_ms: 1_500,
                    config: None,
                    dir: Some(tmp.path().to_path_buf()),
                },
                exe.clone(),
            )
            .expect("build local ctx");
            local_ctx.retry_budget = Duration::ZERO;
            let (local_status, local_body) = tokio::time::timeout(
                Duration::from_secs(2),
                local_ctx.post_json(&json!({ "jsonrpc": "2.0", "id": 1, "method": "ping" })),
            )
            .await
            .expect("local bounded")
            .expect("local post ok");
            assert_eq!(local_status, 200);
            assert_eq!(local_body["result"]["via"], json!("direct"));

            let mut remote_ctx = build_unified_mcp_bridge_context(
                &McpBridgeArgs {
                    hub: Some("http://molten-proxy-test.invalid:8318".to_string()),
                    plane: None,
                    session: None,
                    workspace: None,
                    client_scope: None,
                    key: Some("molten_ssh_dummy".to_string()),
                    ssh_key: None,
                    timeout_ms: 1_500,
                    config: None,
                    dir: Some(tmp.path().to_path_buf()),
                },
                exe,
            )
            .expect("build remote ctx");
            remote_ctx.retry_budget = Duration::ZERO;
            let (remote_status, remote_body) = tokio::time::timeout(
                Duration::from_secs(2),
                remote_ctx.post_json(&json!({ "jsonrpc": "2.0", "id": 2, "method": "ping" })),
            )
            .await
            .expect("remote bounded")
            .expect("remote post ok");
            assert_eq!(remote_status, 200);
            assert_eq!(remote_body["result"]["via"], json!("proxy"));
            return;
        }

        // m142: verify local URLs bypass HTTP_PROXY while non-local URLs use HTTP_PROXY.
        let target_hits = Arc::new(AtomicUsize::new(0));
        let proxy_hits = Arc::new(AtomicUsize::new(0));
        let target_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind target");
        let proxy_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind proxy");
        let target_port = target_listener.local_addr().expect("target addr").port();
        let proxy_url = format!(
            "http://{}",
            proxy_listener.local_addr().expect("proxy addr")
        );

        let (tx_t, mut rx_t) = tokio::sync::oneshot::channel::<()>();
        let target_hits_srv = Arc::clone(&target_hits);
        let target_srv = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut rx_t => break,
                    accepted = target_listener.accept() => {
                        let Ok((mut stream, _)) = accepted else { break };
                        if read_http_request_bounded(&mut stream).await {
                            target_hits_srv.fetch_add(1, Ordering::SeqCst);
                            let body = r#"{"jsonrpc":"2.0","id":1,"result":{"via":"direct"}}"#;
                            let resp = format!(
                                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                                body.len()
                            );
                            let _ = stream.write_all(resp.as_bytes()).await;
                        }
                    }
                }
            }
        });

        let (tx_p, mut rx_p) = tokio::sync::oneshot::channel::<()>();
        let proxy_hits_srv = Arc::clone(&proxy_hits);
        let proxy_srv = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut rx_p => break,
                    accepted = proxy_listener.accept() => {
                        let Ok((mut stream, _)) = accepted else { break };
                        if read_http_request_bounded(&mut stream).await {
                            proxy_hits_srv.fetch_add(1, Ordering::SeqCst);
                            let body = r#"{"jsonrpc":"2.0","id":2,"result":{"via":"proxy"}}"#;
                            let resp = format!(
                                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                                body.len()
                            );
                            let _ = stream.write_all(resp.as_bytes()).await;
                        }
                    }
                }
            }
        });

        let exe = env::current_exe().expect("current_exe");
        let mut cmd = tokio::process::Command::new(exe);
        cmd.args([
            "--exact",
            "tests::wo_04_04_1_bridge_ctx_no_proxy_branch",
            "--nocapture",
        ])
        .env("MOLTEN_TEST_PROXY_CHILD", "1")
        .env("MOLTEN_TEST_TARGET_PORT", target_port.to_string())
        .env("HTTP_PROXY", &proxy_url)
        .env("http_proxy", &proxy_url)
        .env_remove("NO_PROXY")
        .env_remove("no_proxy")
        .env_remove("ALL_PROXY")
        .env_remove("all_proxy")
        .env_remove("HTTPS_PROXY")
        .env_remove("https_proxy")
        .kill_on_drop(true);
        let output = tokio::time::timeout(Duration::from_secs(3), cmd.output())
            .await
            .expect("proxy child bounded")
            .expect("run proxy child");

        let _ = tx_t.send(());
        let _ = tx_p.send(());
        let _ = tokio::time::timeout(Duration::from_secs(2), target_srv).await;
        let _ = tokio::time::timeout(Duration::from_secs(2), proxy_srv).await;

        assert!(
            output.status.success(),
            "proxy child failed: stdout={} stderr={}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(target_hits.load(Ordering::SeqCst), 1);
        assert_eq!(proxy_hits.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn wo_04_04_1_bridge_ctx_timeout_branch() {
        // m143: timeout_ms > 0 enforces request timeout; timeout_ms == 0 does not apply zero timeout.
        let tmp = TempDir::new().expect("tempdir");
        let exe = env::current_exe().expect("current_exe");

        let slow_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind slow");
        let slow_hub = format!("http://{}", slow_listener.local_addr().expect("slow addr"));
        let slow_srv = tokio::spawn(async move {
            if let Ok((mut stream, _)) = slow_listener.accept().await
                && read_http_request_bounded(&mut stream).await
            {
                tokio::time::sleep(Duration::from_millis(600)).await;
                let body = r#"{"jsonrpc":"2.0","id":1,"result":{"ok":true}}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            }
        });
        let mut ctx_timed = build_unified_mcp_bridge_context(
            &McpBridgeArgs {
                hub: Some(slow_hub),
                plane: None,
                session: None,
                workspace: None,
                client_scope: None,
                key: Some("k".to_string()),
                ssh_key: None,
                timeout_ms: 100,
                config: None,
                dir: Some(tmp.path().to_path_buf()),
            },
            exe.clone(),
        )
        .expect("build timed ctx");
        ctx_timed.retry_budget = Duration::ZERO;
        let timed_started = Instant::now();
        let timed_err = tokio::time::timeout(
            Duration::from_secs(2),
            ctx_timed.post_json(&json!({ "jsonrpc": "2.0", "id": 1, "method": "ping" })),
        )
        .await
        .expect("timed bounded")
        .expect_err("timeout_ms=100 must time out before 600ms response");
        assert!(
            timed_started.elapsed() < Duration::from_millis(450),
            "expected request timeout before 600ms response, elapsed={:?}, err={timed_err}",
            timed_started.elapsed()
        );
        assert!(timed_err.contains("error sending request"), "{timed_err}");
        slow_srv.abort();
        let _ = tokio::time::timeout(Duration::from_secs(2), slow_srv).await;

        let fast_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind fast");
        let fast_hub = format!("http://{}", fast_listener.local_addr().expect("fast addr"));
        let fast_srv = tokio::spawn(async move {
            if let Ok((mut stream, _)) = fast_listener.accept().await
                && read_http_request_bounded(&mut stream).await
            {
                tokio::time::sleep(Duration::from_millis(50)).await;
                let body = r#"{"jsonrpc":"2.0","id":2,"result":{"ok":true}}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            }
        });
        let mut ctx_unbounded = build_unified_mcp_bridge_context(
            &McpBridgeArgs {
                hub: Some(fast_hub),
                plane: None,
                session: None,
                workspace: None,
                client_scope: None,
                key: Some("k".to_string()),
                ssh_key: None,
                timeout_ms: 0,
                config: None,
                dir: Some(tmp.path().to_path_buf()),
            },
            exe,
        )
        .expect("build unbounded ctx");
        ctx_unbounded.retry_budget = Duration::ZERO;
        let (fast_status, fast_body) = tokio::time::timeout(
            Duration::from_secs(2),
            ctx_unbounded.post_json(&json!({ "jsonrpc": "2.0", "id": 2, "method": "ping" })),
        )
        .await
        .expect("fast bounded")
        .expect("timeout_ms=0 must allow 50ms response");
        let _ = tokio::time::timeout(Duration::from_secs(2), fast_srv).await;
        assert_eq!(fast_status, 200);
        assert_eq!(fast_body["result"]["ok"], json!(true));
    }

    #[tokio::test]
    async fn wo_04_04_1_wait_for_hub_ready_root_and_auth_error_branches() {
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_millis(500))
            .build()
            .expect("http client");
        let mut live_child = tokio::process::Command::new("sleep")
            .arg("30")
            .kill_on_drop(true)
            .spawn()
            .expect("spawn live sleep");

        // m234: unreachable root URL with empty key must not pass readiness.
        let closed_hub = closed_hub_url();
        let root_err = tokio::time::timeout(
            Duration::from_secs(2),
            wait_for_hub_ready(
                &client,
                &closed_hub,
                "",
                &mut live_child,
                Duration::from_millis(250),
            ),
        )
        .await
        .expect("m234 bounded")
        .expect_err("unreachable root must fail readiness");
        assert!(root_err.contains("timed out"), "{root_err}");

        // m238: GET / succeeds as molten, GET /v1/state drops TCP -> auth_ok must be false.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind auth-drop mock");
        let hub_url = format!("http://{}", listener.local_addr().expect("local_addr"));
        let (tx, mut rx) = tokio::sync::oneshot::channel::<()>();
        let srv = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut rx => break,
                    accepted = listener.accept() => {
                        let Ok((mut stream, _)) = accepted else { break };
                        let mut buf = [0u8; 2048];
                        let n = tokio::time::timeout(Duration::from_secs(1), stream.read(&mut buf))
                            .await
                            .ok()
                            .and_then(Result::ok)
                            .unwrap_or(0);
                        let req = String::from_utf8_lossy(&buf[..n]);
                        let first_line = req.lines().next().unwrap_or("");
                        if first_line.starts_with("GET / ") {
                            let body = r#"{"ok":true,"service":"molten"}"#;
                            let resp = format!(
                                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                                body.len()
                            );
                            let _ = stream.write_all(resp.as_bytes()).await;
                        }
                        // GET /v1/state is dropped without writing a response.
                    }
                }
            }
        });
        let auth_err = tokio::time::timeout(
            Duration::from_secs(2),
            wait_for_hub_ready(
                &client,
                &hub_url,
                "k-auth",
                &mut live_child,
                Duration::from_millis(250),
            ),
        )
        .await
        .expect("m238 bounded")
        .expect_err("dropped /v1/state must fail readiness");
        let _ = tx.send(());
        let _ = tokio::time::timeout(Duration::from_secs(2), srv).await;
        stop_child_gracefully(&mut live_child).await;
        assert!(auth_err.contains("timed out"), "{auth_err}");
    }

    #[tokio::test]
    async fn wo_03_6_connect_bootstraps_local_key_without_401() {
        let tmp = TempDir::new().expect("tempdir");
        let state_dir = tmp.path().join("fresh-state");
        let qoder_dir = tmp.path().join("qoder");
        let hub = closed_hub_url();

        let report = execute_connect(&ConnectArgs {
            client: "qoder".to_string(),
            conn: ControlConnArgs {
                hub: Some(hub.clone()),
                key: None,
                dir: Some(state_dir.clone()),
                config: None,
                ssh_key: None,
                json: true,
            },
            client_dir: Some(qoder_dir.clone()),
            workspace: None,
            plane: None,
            session: None,
            mcp_only: false,
        })
        .await
        .expect("fresh local connect must bootstrap key");
        assert_eq!(report["mcpOnly"], json!(false));

        let cfg_path = state_dir.join("config.toml");
        assert!(
            cfg_path.is_file(),
            "connect must persist state_dir/config.toml"
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&cfg_path)
                .expect("cfg meta")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o600);
        }
        let cfg = MoltenConfig::load_from_path(&cfg_path).expect("load bootstrapped config");
        assert!(cfg.key.starts_with("molten_"), "got {}", cfg.key);
        assert!(cfg.features.multi_plane);
        assert!(cfg.features.syscall_interceptors);
        assert!(cfg.features.vault_redaction);
        assert!(cfg.features.distributed_fabric);

        let settings: Value = serde_json::from_str(
            &fs::read_to_string(qoder_dir.join("settings.json")).expect("read settings"),
        )
        .expect("parse settings");
        assert_eq!(
            settings["providers"]["qoder-custom-molten"]["apiKey"],
            json!(cfg.key)
        );
        let mcp: Value = serde_json::from_str(
            &fs::read_to_string(qoder_dir.join("mcp.json")).expect("read mcp"),
        )
        .expect("parse mcp");
        let mcp_args = mcp["mcpServers"]["molten"]["args"]
            .as_array()
            .expect("args");
        assert!(
            mcp_args
                .windows(2)
                .any(|w| w == [json!("--key"), json!(cfg.key)])
        );

        // Remote hub without --key must still never leak the local key.
        let remote_dir = tmp.path().join("remote-qoder");
        let _ = execute_connect(&ConnectArgs {
            client: "qoder".to_string(),
            conn: ControlConnArgs {
                hub: Some("https://remote.example.invalid:8443".to_string()),
                key: None,
                dir: Some(state_dir),
                config: None,
                ssh_key: None,
                json: true,
            },
            client_dir: Some(remote_dir.clone()),
            workspace: None,
            plane: None,
            session: None,
            mcp_only: false,
        })
        .await
        .expect("remote connect without key");
        let remote_settings =
            fs::read_to_string(remote_dir.join("settings.json")).expect("read remote settings");
        let remote_mcp = fs::read_to_string(remote_dir.join("mcp.json")).expect("read remote mcp");
        assert!(!remote_settings.contains(&cfg.key));
        assert!(!remote_mcp.contains(&cfg.key));
    }

    #[tokio::test]
    async fn wo_03_6_connect_claude_writes_dot_claude_json_and_settings_env() {
        let tmp = TempDir::new().expect("tempdir");
        let hub = closed_hub_url();

        // Case 1: --client-dir <tmp>/.claude -> <tmp>/.claude.json + <tmp>/.claude/settings.json
        let dot_claude_dir = tmp.path().join(".claude");
        fs::create_dir_all(&dot_claude_dir).expect("mkdir .claude");
        let sibling_claude_json = tmp.path().join(".claude.json");
        fs::write(
            &sibling_claude_json,
            serde_json::to_string_pretty(&json!({
                "numStartups": 7,
                "mcpServers": {
                    "keep_server": { "command": "true", "args": [] }
                }
            }))
            .expect("serialize .claude.json"),
        )
        .expect("write .claude.json");
        fs::write(
            dot_claude_dir.join("settings.json"),
            serde_json::to_string_pretty(&json!({
                "model": "claude-sonnet",
                "env": { "KEEP_VAR": "1" }
            }))
            .expect("serialize settings"),
        )
        .expect("write settings");

        let report = execute_connect(&ConnectArgs {
            client: "claude".to_string(),
            conn: ControlConnArgs {
                hub: Some(hub.clone()),
                key: Some("k-claude".to_string()),
                dir: Some(tmp.path().join("state1")),
                config: None,
                ssh_key: None,
                json: true,
            },
            client_dir: Some(dot_claude_dir.clone()),
            workspace: None,
            plane: Some("gpu_c".to_string()),
            session: Some("sess-c".to_string()),
            mcp_only: false,
        })
        .await
        .expect("connect claude dot dir");

        assert_eq!(
            report["mcpConfigPath"],
            json!(sibling_claude_json.to_string_lossy().into_owned())
        );
        assert_eq!(
            report["settingsPath"],
            json!(
                dot_claude_dir
                    .join("settings.json")
                    .to_string_lossy()
                    .into_owned()
            )
        );
        assert!(!dot_claude_dir.join("mcp.json").exists());

        let claude_json: Value = serde_json::from_str(
            &fs::read_to_string(&sibling_claude_json).expect("read .claude.json"),
        )
        .expect("parse .claude.json");
        assert_eq!(claude_json["numStartups"], json!(7));
        assert!(claude_json["mcpServers"]["keep_server"].is_object());
        let args = claude_json["mcpServers"]["molten"]["args"]
            .as_array()
            .expect("molten args");
        assert_eq!(args[0], json!("mcp"));
        assert!(
            args.windows(2)
                .any(|w| w == [json!("--plane"), json!("gpu_c")])
        );
        assert!(
            args.windows(2)
                .any(|w| w == [json!("--session"), json!("sess-c")])
        );

        let settings: Value = serde_json::from_str(
            &fs::read_to_string(dot_claude_dir.join("settings.json")).expect("read settings"),
        )
        .expect("parse settings");
        assert_eq!(settings["model"], json!("claude-sonnet"));
        assert_eq!(settings["env"]["KEEP_VAR"], json!("1"));
        assert_eq!(
            settings["env"]["ANTHROPIC_BASE_URL"],
            json!(format!("{hub}/p/gpu_c/s/sess-c"))
        );
        assert_eq!(settings["env"]["ANTHROPIC_API_KEY"], json!("k-claude"));

        // Case 2: --client-dir <tmp>/custom -> <tmp>/custom/.claude.json
        let custom_dir = tmp.path().join("custom");
        let report2 = execute_connect(&ConnectArgs {
            client: "claude".to_string(),
            conn: ControlConnArgs {
                hub: Some(hub),
                key: Some("k-claude".to_string()),
                dir: Some(tmp.path().join("state2")),
                config: None,
                ssh_key: None,
                json: true,
            },
            client_dir: Some(custom_dir.clone()),
            workspace: None,
            plane: None,
            session: None,
            mcp_only: false,
        })
        .await
        .expect("connect claude custom dir");
        assert_eq!(
            report2["mcpConfigPath"],
            json!(
                custom_dir
                    .join(".claude.json")
                    .to_string_lossy()
                    .into_owned()
            )
        );
        assert!(custom_dir.join(".claude.json").is_file());
        assert!(!custom_dir.join("mcp.json").exists());
    }

    #[tokio::test]
    async fn wo_03_6_connect_mcp_only_and_unified_plane_session_single_bus() {
        let tmp = TempDir::new().expect("tempdir");
        let hub = closed_hub_url();
        let exe_str = env::current_exe()
            .expect("current_exe")
            .to_string_lossy()
            .into_owned();

        // qoder --mcp-only skips settings.json and cleans legacy entries while writing unified molten mcp
        let qoder_dir = tmp.path().join("qoder");
        fs::create_dir_all(&qoder_dir).expect("mkdir qoder");
        let orig_settings = r#"{"providers":{"keep":{"id":"keep"}}}"#;
        fs::write(qoder_dir.join("settings.json"), orig_settings).expect("write settings");
        fs::write(
            qoder_dir.join("mcp.json"),
            serde_json::to_string_pretty(&json!({
                "mcpServers": {
                    "molten_control": { "command": exe_str, "args": ["control-mcp", "--hub", hub] },
                    "old_gpu": { "command": exe_str, "args": ["plane-mcp", "--plane", "old_gpu", "--hub", hub] },
                    "molten": { "command": exe_str, "args": ["mcp", "--hub", hub, "--plane", "old_gpu", "--session", "old_s"] }
                }
            }))
            .expect("serialize mcp"),
        )
        .expect("write mcp");

        let qoder_report = execute_connect(&ConnectArgs {
            client: "qoder".to_string(),
            conn: ControlConnArgs {
                hub: Some(hub.clone()),
                key: Some("k-only".to_string()),
                dir: Some(tmp.path().join("state")),
                config: None,
                ssh_key: None,
                json: true,
            },
            client_dir: Some(qoder_dir.clone()),
            workspace: None,
            plane: Some("gpu_new".to_string()),
            session: Some("sess_new".to_string()),
            mcp_only: true,
        })
        .await
        .expect("qoder mcp-only connect");
        assert_eq!(qoder_report["mcpOnly"], json!(true));
        assert!(qoder_report["settingsPath"].is_null());
        assert!(qoder_report["patchPath"].is_null());
        assert!(qoder_report["envPath"].is_null());
        assert_eq!(
            fs::read_to_string(qoder_dir.join("settings.json")).expect("read settings"),
            orig_settings
        );
        let qoder_mcp: Value = serde_json::from_str(
            &fs::read_to_string(qoder_dir.join("mcp.json")).expect("read mcp"),
        )
        .expect("parse mcp");
        let qs = qoder_mcp["mcpServers"].as_object().expect("mcpServers");
        assert!(!qs.contains_key("molten_control"));
        assert!(!qs.contains_key("old_gpu"));
        let q_args = qs["molten"]["args"].as_array().expect("molten args");
        assert_eq!(q_args[0], json!("mcp"));
        assert!(
            q_args
                .windows(2)
                .any(|w| w == [json!("--plane"), json!("gpu_new")])
        );
        assert!(
            q_args
                .windows(2)
                .any(|w| w == [json!("--session"), json!("sess_new")])
        );

        // dsh --mcp-only skips settings.json, molten.patch.yml, molten.env
        let dsh_dir = tmp.path().join("dsh");
        let dsh_report = execute_connect(&ConnectArgs {
            client: "dsh".to_string(),
            conn: ControlConnArgs {
                hub: Some(hub.clone()),
                key: Some("k-only".to_string()),
                dir: Some(tmp.path().join("state")),
                config: None,
                ssh_key: None,
                json: true,
            },
            client_dir: Some(dsh_dir.clone()),
            workspace: None,
            plane: Some("gpu_new".to_string()),
            session: None,
            mcp_only: true,
        })
        .await
        .expect("dsh mcp-only connect");
        assert_eq!(dsh_report["mcpOnly"], json!(true));
        assert!(!dsh_dir.join("settings.json").exists());
        assert!(!dsh_dir.join("molten.patch.yml").exists());
        assert!(!dsh_dir.join("molten.env").exists());
        assert!(dsh_dir.join("mcp.json").is_file());

        // claude --mcp-only skips settings.json and molten.env, writes .claude.json
        let claude_dir = tmp.path().join("claude");
        let claude_report = execute_connect(&ConnectArgs {
            client: "claude".to_string(),
            conn: ControlConnArgs {
                hub: Some(hub.clone()),
                key: Some("k-only".to_string()),
                dir: Some(tmp.path().join("state")),
                config: None,
                ssh_key: None,
                json: true,
            },
            client_dir: Some(claude_dir.clone()),
            workspace: None,
            plane: None,
            session: None,
            mcp_only: true,
        })
        .await
        .expect("claude mcp-only connect");
        assert_eq!(claude_report["mcpOnly"], json!(true));
        assert!(!claude_dir.join("settings.json").exists());
        assert!(!claude_dir.join("molten.env").exists());
        assert!(!claude_dir.join("mcp.json").exists());
        assert!(claude_dir.join(".claude.json").is_file());
        assert!(claude_dir.join("commands/activate.md").is_file());

        assert!(is_generated_unified_mcp_server(
            &json!({ "command": exe_str, "args": ["mcp", "--hub", hub, "--plane", "p1", "--session", "s1"] }),
            &exe_str,
            &hub,
        ));
        assert!(!is_generated_unified_mcp_server(
            &json!({ "command": exe_str, "args": ["mcp", "--hub", hub, "--plane", "p1", "--plane", "p2"] }),
            &exe_str,
            &hub,
        ));
    }

    #[test]
    fn wo_03_6_up_upstream_persists_and_doctor_accepts_disk_authorized_keys() {
        let tmp = TempDir::new().expect("tempdir");
        let cfg_path = tmp.path().join("config.toml");
        write_molten_config_0600(
            &cfg_path,
            &MoltenConfig {
                host: "127.0.0.1".to_string(),
                port: 8318,
                key: "molten_existing_valid_key".to_string(),
                upstream: "qoder".to_string(),
                ..MoltenConfig::default()
            },
        )
        .expect("write initial config");

        let (updated, bootstrapped) =
            ensure_up_config(&cfg_path, Some("dsh"), None, None).expect("persist upstream");
        assert!(!bootstrapped);
        assert_eq!(updated.upstream, "dsh");
        let reloaded = MoltenConfig::load_from_path(&cfg_path).expect("reload config");
        assert_eq!(reloaded.upstream, "dsh");
        assert_eq!(reloaded.key, "molten_existing_valid_key");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&cfg_path).expect("meta").permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }

        // validate_with_state_dir accepts empty key when authorized_keys exists on disk in state_dir.
        let ssh_state = tmp.path().join("ssh-state");
        fs::create_dir_all(&ssh_state).expect("mkdir ssh-state");
        fs::write(
            ssh_state.join("authorized_keys"),
            "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIMockKey test@local\n",
        )
        .expect("write authorized_keys");
        let keyless_cfg = MoltenConfig {
            host: "127.0.0.1".to_string(),
            port: 8318,
            key: String::new(),
            ..MoltenConfig::default()
        };
        assert!(keyless_cfg.validate().is_err());
        assert!(
            keyless_cfg
                .validate_with_state_dir(Some(&ssh_state))
                .is_ok()
        );
    }

    #[cfg(unix)]
    #[test]
    fn wo_03_6_autowake_pid_stale_pruned_and_live_preserved() {
        let tmp = TempDir::new().expect("tempdir");
        let stale_pid_path = tmp.path().join("stale.pid");
        // Spawn and immediately reap a short-lived process to get a guaranteed-dead PID.
        let mut short = std::process::Command::new("true")
            .spawn()
            .expect("spawn true");
        let dead_pid = short.id();
        let _ = short.wait();
        fs::write(&stale_pid_path, format!("{dead_pid}\n")).expect("write stale pid");
        assert_eq!(check_and_prune_stale_autowake_pid(&stale_pid_path), None);
        assert!(
            !stale_pid_path.exists(),
            "stale dead PID file must be pruned"
        );

        let live_pid_path = tmp.path().join("live.pid");
        let live_pid = std::process::id();
        fs::write(&live_pid_path, format!("{live_pid}\n")).expect("write live pid");
        assert_eq!(
            check_and_prune_stale_autowake_pid(&live_pid_path),
            Some(live_pid)
        );
        assert!(live_pid_path.exists(), "live PID file must be preserved");
    }

    #[tokio::test]
    async fn wo_03_6_plane_mcp_forwards_to_unified_v1_mcp_with_plane_header() {
        use std::sync::Mutex;

        use axum::extract::State;
        use axum::http::{HeaderMap, StatusCode};
        use axum::routing::post;
        use axum::{Json, Router};

        let seen: Arc<Mutex<Option<(String, String, String, String)>>> = Arc::new(Mutex::new(None));
        let seen_srv = Arc::clone(&seen);
        let app = Router::new()
            .route(
                "/v1/mcp",
                post(
                    move |State(slot): State<
                        Arc<Mutex<Option<(String, String, String, String)>>>,
                    >,
                          headers: HeaderMap,
                          Json(body): Json<Value>| async move {
                        let plane = headers
                            .get("x-molten-plane")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .to_string();
                        let session = headers
                            .get("x-molten-session")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .to_string();
                        let auth = headers
                            .get("authorization")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .to_string();
                        *slot.lock().expect("lock slot") =
                            Some(("/v1/mcp".to_string(), plane, session, auth));
                        let id = body.get("id").cloned().unwrap_or(Value::Null);
                        (
                            StatusCode::OK,
                            Json(json!({ "jsonrpc": "2.0", "id": id, "result": { "ok": true } }))
                                .to_string(),
                        )
                    },
                ),
            )
            .with_state(seen_srv);

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock");
        let addr = listener.local_addr().expect("addr");
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let srv = tokio::spawn(async move {
            let _ = axum::serve(listener, app)
                .with_graceful_shutdown(async {
                    let _ = rx.await;
                })
                .await;
        });

        let tmp = TempDir::new().expect("tempdir");
        let mut out_buf: Vec<u8> = Vec::new();
        let code = run_plane_mcp_with_io(
            PlaneMcpArgs {
                plane: Some("gpu_x".to_string()),
                hub: Some(format!("http://{addr}")),
                key: Some("plane-secret".to_string()),
                ssh_key: None,
                session: Some("sess-x".to_string()),
                workspace: None,
                client_scope: None,
                timeout_ms: 5_000,
                config: None,
                dir: Some(tmp.path().to_path_buf()),
            },
            env::current_exe().expect("exe"),
            BufReader::new(
                "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"tools/call\",\"params\":{\"name\":\"ping\",\"arguments\":{}}}\n"
                    .as_bytes(),
            ),
            &mut out_buf,
        )
        .await
        .expect("run plane-mcp");
        assert_eq!(code, ExitCode::SUCCESS);
        let captured = seen
            .lock()
            .expect("lock seen")
            .clone()
            .expect("request captured");
        assert_eq!(captured.0, "/v1/mcp");
        assert_eq!(captured.1, "gpu_x");
        assert_eq!(captured.2, "sess-x");
        assert_eq!(captured.3, "Bearer plane-secret");

        let _ = tx.send(());
        let _ = tokio::time::timeout(Duration::from_secs(5), srv).await;
    }

    #[tokio::test]
    async fn wo_03_6_cmd_doctor_uses_state_dir_for_disk_authorized_keys() {
        if let Ok(state_dir_raw) = env::var("MOLTEN_TEST_DOCTOR_STATE_DIR") {
            let state_dir = PathBuf::from(state_dir_raw);
            let cfg_path = state_dir.join("config.toml");
            let code = cmd_doctor(DoctorArgs {
                config: Some(cfg_path),
                dir: Some(state_dir),
                json: true,
            })
            .await
            .expect("cmd_doctor should succeed");
            assert_eq!(code, ExitCode::SUCCESS);
            return;
        }

        let tmp = TempDir::new().expect("tempdir");
        let state_dir = tmp.path().join("state");
        fs::create_dir_all(&state_dir).expect("mkdir state");
        fs::write(
            state_dir.join("authorized_keys"),
            "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIMockKey test@local\n",
        )
        .expect("write authorized_keys");
        let closed_hub = closed_hub_url();
        let closed_port: u16 = closed_hub
            .rsplit(':')
            .next()
            .and_then(|s| s.parse().ok())
            .expect("closed port");
        fs::write(
            state_dir.join("config.toml"),
            format!(
                "host = \"127.0.0.1\"\nport = {closed_port}\nkey = \"\"\nupstream = \"acp\"\n\n[[reasoning_slots]]\nid = \"remote-1\"\nmode = \"remote-peer\"\nkind = \"acp\"\npeer_url = \"http://127.0.0.1:{closed_port}\"\n"
            ),
        )
        .expect("write config.toml");

        let mut cmd = tokio::process::Command::new(env::current_exe().expect("current_exe"));
        cmd.args([
            "--exact",
            "tests::wo_03_6_cmd_doctor_uses_state_dir_for_disk_authorized_keys",
            "--nocapture",
        ])
        .env("MOLTEN_TEST_DOCTOR_STATE_DIR", &state_dir)
        .kill_on_drop(true);
        let output = tokio::time::timeout(Duration::from_secs(3), cmd.output())
            .await
            .expect("doctor child bounded")
            .expect("run doctor child");
        assert!(
            output.status.success(),
            "doctor child failed: stdout={} stderr={}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        let stdout = String::from_utf8_lossy(&output.stdout);
        let start = stdout.find('{').expect("doctor json start");
        let end = stdout.rfind('}').expect("doctor json end");
        let doc: Value = serde_json::from_str(&stdout[start..=end]).expect("parse doctor json");
        assert_eq!(doc["ok"], json!(true));
        let checks = doc["checks"].as_array().expect("checks array");
        assert!(
            checks
                .iter()
                .any(|c| c["name"] == json!("security_policy") && c["status"] == json!("ok")),
            "security_policy must be ok when disk authorized_keys exists: {doc}"
        );
    }

    #[tokio::test]
    async fn wo_03_6_plane_mcp_discovery_and_error_message() {
        use axum::http::StatusCode;
        use axum::routing::post;
        use axum::{Json, Router};

        let app = Router::new().route(
            "/v1/mcp",
            post(|Json(body): Json<Value>| async move {
                let id = body.get("id").cloned().unwrap_or(Value::Null);
                let method = body.get("method").and_then(Value::as_str).unwrap_or("");
                let tool_name = body
                    .get("params")
                    .and_then(|p| p.get("name"))
                    .and_then(Value::as_str)
                    .unwrap_or("");
                if method == "tools/list" {
                    (
                        StatusCode::OK,
                        Json(json!({ "jsonrpc": "2.0", "id": id, "result": { "tools": [] } })),
                    )
                } else if method == "tools/call" && tool_name == PLANE_MCP_DISCOVER_TOOL {
                    let tools = json!([{
                        "name": "demo_tool",
                        "description": "ok",
                        "inputSchema": { "type": "object" }
                    }]);
                    (
                        StatusCode::OK,
                        Json(json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "content": [{ "type": "text", "text": tools.to_string() }]
                            }
                        })),
                    )
                } else {
                    (
                        StatusCode::BAD_REQUEST,
                        Json(json!({ "error": "unexpected method" })),
                    )
                }
            }),
        );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock");
        let addr = listener.local_addr().expect("addr");
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let srv = tokio::spawn(async move {
            let _ = axum::serve(listener, app)
                .with_graceful_shutdown(async {
                    let _ = rx.await;
                })
                .await;
        });

        let tmp = TempDir::new().expect("tempdir");
        let hub_url = format!("http://{addr}");
        let mcp_url = format!("{hub_url}/v1/mcp");
        let auth = SshTokenManager::new(
            &hub_url,
            None,
            Some("plane-local-val".to_string()),
            Some(tmp.path().to_path_buf()),
            false,
        )
        .expect("build auth");
        let client = reqwest::Client::builder()
            .no_proxy()
            .connect_timeout(Duration::from_millis(300))
            .timeout(Duration::from_millis(500))
            .build()
            .expect("build client");

        let reply = tokio::time::timeout(
            Duration::from_secs(3),
            handle_plane_mcp_message(
                &client,
                &mcp_url,
                &auth,
                Some("sess-1"),
                Some("gpu_a"),
                &json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {} }),
            ),
        )
        .await
        .expect("handle_plane_mcp_message bounded")
        .expect("expected reply");
        assert_eq!(reply["result"]["tools"][0]["name"], json!("demo_tool"));

        let _ = tx.send(());
        let _ = tokio::time::timeout(Duration::from_secs(2), srv).await;

        let closed_url = format!("{}/v1/mcp", closed_hub_url());
        let err = tokio::time::timeout(
            Duration::from_secs(3),
            post_plane_mcp_json_with_budget(
                &client,
                &closed_url,
                &auth,
                None,
                None,
                &json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {} }),
                Duration::from_millis(50),
            ),
        )
        .await
        .expect("post_plane_mcp_json_with_budget bounded")
        .expect_err("closed endpoint must fail");
        assert!(
            err.starts_with(&format!("request to {closed_url} failed: ")),
            "unexpected error format: {err}"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn wo_03_6_is_pid_alive_edge_cases() {
        use std::os::unix::fs::PermissionsExt;

        if let Ok(mode) = env::var("MOLTEN_TEST_PID_MODE") {
            match mode.as_str() {
                "eperm" => assert!(is_pid_alive(12345)),
                "missing_kill" => assert!(!is_pid_alive(std::process::id())),
                other => panic!("unexpected MOLTEN_TEST_PID_MODE: {other}"),
            }
            return;
        }

        assert!(!is_pid_alive(0));

        let tmp = TempDir::new().expect("tempdir");
        let fake_bin = tmp.path().join("fake-bin");
        fs::create_dir_all(&fake_bin).expect("mkdir fake-bin");
        let fake_kill = fake_bin.join("kill");
        fs::write(
            &fake_kill,
            "#!/bin/sh\necho \"kill: $2: Operation not permitted\" >&2\nexit 1\n",
        )
        .expect("write fake kill");
        let mut perms = fs::metadata(&fake_kill).expect("meta").permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&fake_kill, perms).expect("chmod fake kill");

        let empty_bin = tmp.path().join("empty-bin");
        fs::create_dir_all(&empty_bin).expect("mkdir empty-bin");

        let exe = env::current_exe().expect("current_exe");
        for (mode, path_dir) in [("eperm", &fake_bin), ("missing_kill", &empty_bin)] {
            let mut cmd = tokio::process::Command::new(&exe);
            cmd.args(["--exact", "tests::wo_03_6_is_pid_alive_edge_cases"])
                .env("MOLTEN_TEST_PID_MODE", mode)
                .env("PATH", path_dir)
                .kill_on_drop(true);
            let output = tokio::time::timeout(Duration::from_secs(3), cmd.output())
                .await
                .expect("pid child bounded")
                .expect("run pid child");
            assert!(
                output.status.success(),
                "mode={mode} failed: stdout={} stderr={}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn wo_03_6_autowake_log_creation_and_pid_checks() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = TempDir::new().expect("tempdir");
        let standalone_log = tmp.path().join("standalone.log");
        assert!(!standalone_log.exists());
        append_autowake_log_line(&standalone_log, "entry-1");
        assert_eq!(
            fs::read_to_string(&standalone_log).expect("read standalone log"),
            "entry-1\n"
        );

        let state_dir = tmp.path().join("autowake-state");
        fs::create_dir_all(&state_dir).expect("mkdir autowake-state");
        let self_pid = std::process::id();
        fs::write(state_dir.join(AUTOWAKE_PID_FILE), format!("{self_pid}\n"))
            .expect("seed live pid");
        let exit_script = tmp.path().join("exit-early.sh");
        fs::write(&exit_script, "#!/bin/sh\nexit 7\n").expect("write exit script");
        let mut perms = fs::metadata(&exit_script).expect("meta").permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&exit_script, perms).expect("chmod exit script");

        let closed_hub = closed_hub_url();
        let closed_port: u16 = closed_hub
            .rsplit(':')
            .next()
            .and_then(|s| s.parse().ok())
            .expect("closed port");
        let err = tokio::time::timeout(
            Duration::from_secs(3),
            ensure_local_hub_autowake_with_timeout(
                &LocalAutoWakeConfig {
                    hub_base: closed_hub,
                    state_dir: state_dir.clone(),
                    config_path: None,
                    explicit_key: None,
                    default_host: "127.0.0.1".to_string(),
                    default_port: closed_port,
                    exe_path: exit_script,
                },
                Duration::from_secs(2),
            ),
        )
        .await
        .expect("autowake bounded")
        .expect_err("early exit script must fail autowake");
        assert!(err.contains("exited early"), "{err}");

        let log = fs::read_to_string(state_dir.join(AUTOWAKE_LOG_FILE)).expect("read autowake log");
        assert!(
            log.contains(&format!("existing pid {self_pid}"))
                && log.contains("is alive while /health is unreachable"),
            "missing live-pid diagnostic in log: {log}"
        );
        assert!(
            !log.contains("changed from spawned pid"),
            "matching spawned pid must not log mismatch: {log}"
        );
    }

    #[test]
    fn wo_03_6_write_json_preserve_parent_mode_reports_write_err() {
        let tmp = TempDir::new().expect("tempdir");
        let blocker = tmp.path().join("not-a-dir");
        fs::write(&blocker, b"x").expect("write blocker");
        let err =
            write_json_object_0600_preserve_parent_mode(&blocker.join("out.json"), &Map::new())
                .expect_err("writing under regular file must fail");
        assert!(err.contains("failed writing "), "{err}");
    }

    #[tokio::test]
    async fn wo_03_6_connect_default_hub_loopback_key_and_dsh_outputs() {
        let tmp = TempDir::new().expect("tempdir");
        let state_dir = tmp.path().join("state");
        fs::create_dir_all(&state_dir).expect("mkdir state");
        let closed_hub = closed_hub_url();
        let unused_port: u16 = closed_hub
            .rsplit(':')
            .next()
            .and_then(|s| s.parse().ok())
            .expect("unused port");
        let cfg_path = state_dir.join("config.toml");
        fs::write(
            &cfg_path,
            format!(
                "host = \"0.0.0.0\"\nport = {unused_port}\nkey = \"loopback-cfg-val\"\nupstream = \"qoder\"\n"
            ),
        )
        .expect("write config.toml");
        let dsh_dir = tmp.path().join("dsh");

        let report = tokio::time::timeout(
            Duration::from_secs(3),
            execute_connect(&ConnectArgs {
                client: "dsh".to_string(),
                conn: ControlConnArgs {
                    hub: None,
                    key: None,
                    dir: Some(state_dir),
                    config: Some(cfg_path),
                    ssh_key: None,
                    json: true,
                },
                client_dir: Some(dsh_dir.clone()),
                workspace: None,
                plane: None,
                session: None,
                mcp_only: false,
            }),
        )
        .await
        .expect("execute_connect bounded")
        .expect("execute_connect dsh default hub");

        assert_eq!(
            report["hubUrl"],
            json!(format!("http://127.0.0.1:{unused_port}"))
        );
        assert_eq!(
            report["settingsPath"],
            json!(dsh_dir.join("settings.json").to_string_lossy().into_owned())
        );
        assert_eq!(
            report["envPath"],
            json!(dsh_dir.join("molten.env").to_string_lossy().into_owned())
        );

        let settings: Value = serde_json::from_str(
            &fs::read_to_string(dsh_dir.join("settings.json")).expect("read dsh settings"),
        )
        .expect("parse dsh settings");
        assert_eq!(
            settings["providers"]["molten"]["apiKey"],
            json!("loopback-cfg-val")
        );
        let mcp: Value = serde_json::from_str(
            &fs::read_to_string(dsh_dir.join("mcp.json")).expect("read dsh mcp"),
        )
        .expect("parse dsh mcp");
        let args = mcp["mcpServers"]["molten"]["args"]
            .as_array()
            .expect("args");
        assert!(
            args.windows(2)
                .any(|w| w == [json!("--key"), json!("loopback-cfg-val")]),
            "expected loopback key in mcp args: {args:?}"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn wo_03_6_connect_claude_preserves_parent_mode() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = TempDir::new().expect("tempdir");
        let home_parent = tmp.path().join("home");
        fs::create_dir_all(&home_parent).expect("mkdir home");
        let mut perms = fs::metadata(&home_parent).expect("meta").permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&home_parent, perms).expect("chmod home 0755");

        tokio::time::timeout(
            Duration::from_secs(3),
            execute_connect(&ConnectArgs {
                client: "claude".to_string(),
                conn: ControlConnArgs {
                    hub: Some(closed_hub_url()),
                    key: Some("k-claude-mode".to_string()),
                    dir: Some(tmp.path().join("state")),
                    config: None,
                    ssh_key: None,
                    json: true,
                },
                client_dir: Some(home_parent.join(".claude")),
                workspace: None,
                plane: None,
                session: None,
                mcp_only: false,
            }),
        )
        .await
        .expect("execute_connect bounded")
        .expect("execute_connect claude");

        assert!(home_parent.join(".claude.json").is_file());
        let mode = fs::metadata(&home_parent)
            .expect("meta")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o755, "claude connect must preserve parent dir mode");
    }

    #[tokio::test]
    async fn wo_03_6_run_connect_text_prints_mcp_only() {
        if let Ok(base_raw) = env::var("MOLTEN_TEST_CONNECT_TEXT_DIR") {
            let base = PathBuf::from(base_raw);
            let code = run_connect_command(ConnectArgs {
                client: "qoder".to_string(),
                conn: ControlConnArgs {
                    hub: Some(closed_hub_url()),
                    key: Some("k-text-only".to_string()),
                    dir: Some(base.join("state")),
                    config: None,
                    ssh_key: None,
                    json: false,
                },
                client_dir: Some(base.join("qoder")),
                workspace: None,
                plane: None,
                session: None,
                mcp_only: true,
            })
            .await
            .expect("run_connect_command text mcp-only");
            assert_eq!(code, ExitCode::SUCCESS);
            return;
        }

        let tmp = TempDir::new().expect("tempdir");
        let mut cmd = tokio::process::Command::new(env::current_exe().expect("current_exe"));
        cmd.args([
            "--exact",
            "tests::wo_03_6_run_connect_text_prints_mcp_only",
            "--nocapture",
        ])
        .env("MOLTEN_TEST_CONNECT_TEXT_DIR", tmp.path())
        .kill_on_drop(true);
        let output = tokio::time::timeout(Duration::from_secs(3), cmd.output())
            .await
            .expect("connect text child bounded")
            .expect("run connect text child");
        assert!(
            output.status.success(),
            "child failed: stdout={} stderr={}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            stdout.contains("mcpOnly: true"),
            "missing mcpOnly line in stdout: {stdout}"
        );
    }

    #[test]
    fn wo_03_6_ensure_up_config_does_not_rewrite_clean_existing_file() {
        let tmp = TempDir::new().expect("tempdir");
        let cfg_path = tmp.path().join("config.toml");
        fs::write(
            &cfg_path,
            "host = \"127.0.0.1\"\nport = 41299\nkey = \"existing-clean-val\"\nupstream = \"acp\"\n# sentinel-clean-config\n",
        )
        .expect("write clean config");

        let (cfg, bootstrapped) =
            ensure_up_config(&cfg_path, None, None, None).expect("ensure clean config");
        assert!(!bootstrapped);
        assert_eq!(cfg.key, "existing-clean-val");
        let raw_after = fs::read_to_string(&cfg_path).expect("read config after");
        assert!(
            raw_after.contains("# sentinel-clean-config"),
            "clean existing config must not be rewritten: {raw_after}"
        );
    }

    #[tokio::test]
    async fn wo_03_6_connect_omits_global_client_scope_for_all_clients() {
        let tmp = TempDir::new().expect("tempdir");
        let hub = closed_hub_url();

        // Pure path checks for resolve_claude_mcp_config_path (never writes to home_dir()).
        assert_eq!(
            resolve_claude_mcp_config_path(&tmp.path().join("ignored/.claude"), false),
            home_dir().join(".claude.json")
        );
        let sibling_claude_dir = tmp.path().join("parent/.claude");
        assert_eq!(
            resolve_claude_mcp_config_path(&sibling_claude_dir, true),
            tmp.path().join("parent/.claude.json")
        );
        let custom_claude_dir = tmp.path().join("custom-claude");
        assert_eq!(
            resolve_claude_mcp_config_path(&custom_claude_dir, true),
            custom_claude_dir.join(".claude.json")
        );

        let assert_no_client_scope_args = |label: &str, doc: &Value| {
            let args = doc["mcpServers"]["molten"]["args"]
                .as_array()
                .unwrap_or_else(|| panic!("{label}: missing mcpServers.molten.args"));
            assert_eq!(args.first(), Some(&json!("mcp")), "{label}: {args:?}");
            assert!(
                !args.iter().any(|arg| arg == "--client-scope"),
                "{label}: args must not contain --client-scope: {args:?}"
            );
        };

        for (case_label, plane, session) in [
            ("default", None, None),
            ("scoped", Some("gpu_a"), Some("sess_a")),
        ] {
            let case_root = tmp.path().join(case_label);
            let state_dir = case_root.join("state");

            // qoder: settings.json + mcp.json + workspace .mcp.json + commands/activate.md
            let qoder_dir = case_root.join("qoder");
            let workspace_dir = case_root.join("workspace");
            execute_connect(&ConnectArgs {
                client: "qoder".to_string(),
                conn: ControlConnArgs {
                    hub: Some(hub.clone()),
                    key: Some("k-scope-qoder".to_string()),
                    dir: Some(state_dir.clone()),
                    config: None,
                    ssh_key: None,
                    json: true,
                },
                client_dir: Some(qoder_dir.clone()),
                workspace: Some(workspace_dir.clone()),
                plane: plane.map(str::to_string),
                session: session.map(str::to_string),
                mcp_only: false,
            })
            .await
            .expect("connect qoder");
            let qoder_mcp_raw = fs::read_to_string(qoder_dir.join("mcp.json")).expect("qoder mcp");
            let qoder_mcp: Value = serde_json::from_str(&qoder_mcp_raw).expect("parse qoder mcp");
            assert_no_client_scope_args(&format!("qoder/{case_label}/mcp.json"), &qoder_mcp);
            let qoder_settings_raw =
                fs::read_to_string(qoder_dir.join("settings.json")).expect("qoder settings");
            let qoder_settings: Value =
                serde_json::from_str(&qoder_settings_raw).expect("parse qoder settings");
            assert_no_client_scope_args(
                &format!("qoder/{case_label}/settings.json"),
                &qoder_settings,
            );
            assert!(!qoder_settings_raw.contains("--client-scope"));
            let ws_mcp_raw = fs::read_to_string(workspace_dir.join(".mcp.json")).expect("ws mcp");
            let ws_mcp: Value = serde_json::from_str(&ws_mcp_raw).expect("parse ws mcp");
            assert_no_client_scope_args(&format!("qoder/{case_label}/.mcp.json"), &ws_mcp);
            assert!(!ws_mcp_raw.contains("--client-scope"));
            let qoder_activate =
                fs::read_to_string(qoder_dir.join("commands/activate.md")).expect("qoder activate");
            assert!(!qoder_activate.contains("--client-scope"));

            // dsh: mcp.json + settings.json + molten.patch.yml + commands/activate.md
            let dsh_dir = case_root.join("dsh");
            execute_connect(&ConnectArgs {
                client: "dsh".to_string(),
                conn: ControlConnArgs {
                    hub: Some(hub.clone()),
                    key: Some("k-scope-dsh".to_string()),
                    dir: Some(state_dir.clone()),
                    config: None,
                    ssh_key: None,
                    json: true,
                },
                client_dir: Some(dsh_dir.clone()),
                workspace: None,
                plane: plane.map(str::to_string),
                session: session.map(str::to_string),
                mcp_only: false,
            })
            .await
            .expect("connect dsh");
            let dsh_mcp_raw = fs::read_to_string(dsh_dir.join("mcp.json")).expect("dsh mcp");
            let dsh_mcp: Value = serde_json::from_str(&dsh_mcp_raw).expect("parse dsh mcp");
            assert_no_client_scope_args(&format!("dsh/{case_label}/mcp.json"), &dsh_mcp);
            let dsh_patch_raw =
                fs::read_to_string(dsh_dir.join("molten.patch.yml")).expect("dsh patch");
            assert!(
                !dsh_patch_raw.contains("--client-scope"),
                "dsh/{case_label}/molten.patch.yml must not contain --client-scope: {dsh_patch_raw}"
            );
            let dsh_settings_raw =
                fs::read_to_string(dsh_dir.join("settings.json")).expect("dsh settings");
            assert!(!dsh_settings_raw.contains("--client-scope"));
            let dsh_activate =
                fs::read_to_string(dsh_dir.join("commands/activate.md")).expect("dsh activate");
            assert!(!dsh_activate.contains("--client-scope"));

            // claude: sibling .claude.json + .claude/settings.json + .claude/commands/activate.md
            let claude_parent = case_root.join("claude-home");
            let claude_dir = claude_parent.join(".claude");
            execute_connect(&ConnectArgs {
                client: "claude".to_string(),
                conn: ControlConnArgs {
                    hub: Some(hub.clone()),
                    key: Some("k-scope-claude".to_string()),
                    dir: Some(state_dir),
                    config: None,
                    ssh_key: None,
                    json: true,
                },
                client_dir: Some(claude_dir.clone()),
                workspace: None,
                plane: plane.map(str::to_string),
                session: session.map(str::to_string),
                mcp_only: false,
            })
            .await
            .expect("connect claude");
            let claude_json_raw = fs::read_to_string(claude_parent.join(".claude.json"))
                .expect("claude .claude.json");
            let claude_json: Value =
                serde_json::from_str(&claude_json_raw).expect("parse .claude.json");
            assert_no_client_scope_args(&format!("claude/{case_label}/.claude.json"), &claude_json);
            let claude_settings_raw =
                fs::read_to_string(claude_dir.join("settings.json")).expect("claude settings");
            assert!(!claude_settings_raw.contains("--client-scope"));
            let claude_activate = fs::read_to_string(claude_dir.join("commands/activate.md"))
                .expect("claude activate");
            assert!(!claude_activate.contains("--client-scope"));
        }
    }
}
