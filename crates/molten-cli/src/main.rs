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
use molten_core::hook_gate::hook_decision;
use molten_core::planes::{
    ExecutionPlaneSpec, PlaneRouteSource, SessionPlaneBindings, is_valid_http_mcp_url,
    is_valid_plane_id, normalize_workspace_path, planes_fingerprint, resolve_target_plane,
};
use molten_core::session::{BranchBook, BranchRecord, SessionSelectorError, read_archive};
use molten_core::ssh_auth::{
    SSH_TOKEN_PREFIX, SSH_WHOAMI_PATH, SshAuthVerifier, SshTokenManager,
    add_authorized_key_to_file, load_authorized_keys, remove_authorized_key_from_file,
    resolve_authorized_keys_path, ssh_keygen_available, url_is_non_local,
};
use molten_core::store::{
    default_state_dir, ensure_dir_0700, home_dir, is_loopback_host, write_bytes_atomic_0600,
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
struct PlaneMcpArgs {
    #[arg(long, help = "Target execution plane identifier")]
    plane: String,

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
        default_value = "127.0.0.1",
        help = "HTTP bind host (non-loopback enforces SSH auth)"
    )]
    host: String,

    #[arg(long, default_value_t = 8320, help = "HTTP bind port")]
    port: u16,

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
        help = "Optional separated execution plane ID to bind and mount via plane-mcp"
    )]
    plane: Option<String>,

    #[arg(
        long,
        default_value = "latest",
        help = "Default session selector in provider URL (default: latest)"
    )]
    session: String,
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
        about = "Bridge stdio JSON-RPC 2.0 to the gateway control-plane MCP endpoint (POST /v1/mcp/control)"
    )]
    ControlMcp(ControlMcpArgs),
    #[command(
        about = "Bridge stdio JSON-RPC 2.0 to one execution plane MCP endpoint (POST /v1/planes/:plane_id/mcp)"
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

async fn cmd_status(args: StatusArgs) -> Result<ExitCode, String> {
    let state_dir = resolve_dir(args.dir.as_deref());
    let loaded = load_or_default_config(&state_dir, args.config.as_deref())?;
    let health = fetch_local_health(&loaded.cfg.host, loaded.cfg.port).await;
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

    let book = BranchBook::new(&state_dir);
    let branches: Vec<Value> = book
        .all()
        .into_iter()
        .map(|b| {
            let live_state = match &live_set {
                None => "unknown",
                Some(set) if set.contains(&b.session_id) => "live",
                Some(_) => "not live in server",
            };
            json!({
                "sessionId": b.session_id,
                "state": live_state,
                "items": b.items,
                "lastActivity": format_iso_ms(b.at),
                "model": b.model,
                "backend": b.backend,
            })
        })
        .collect();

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
    let interceptors = health
        .as_ref()
        .and_then(|h| h.get("interceptors"))
        .cloned()
        .unwrap_or(Value::Null);
    let distributed_fabric = distributed_fabric_snapshot(&loaded.cfg);
    let report = json!({
        "mode": mode,
        "server": server_state,
        "address": format!("{}:{}", loaded.cfg.host, loaded.cfg.port),
        "configPath": loaded.path.display().to_string(),
        "configExists": loaded.exists,
        "liveSessions": live_count,
        "features": features.clone(),
        "distributedFabric": distributed_fabric.clone(),
        "executionPlanes": {
            "templates": plane_templates.clone(),
            "sessionBindings": plane_bindings.clone(),
            "sessionBindingCount": plane_binding_count,
        },
        "interceptors": interceptors.clone(),
        "backends": health.as_ref().and_then(|h| h.get("backends")).cloned().unwrap_or(Value::Null),
        "branches": branches,
        "archived": archived,
        "sweep": health.as_ref().and_then(|h| h.get("sweep")).cloned().unwrap_or(Value::Null),
        "capabilities": health.as_ref().and_then(|h| h.get("capabilities")).cloned().unwrap_or(Value::Null),
        "files": {
            "sessions": file_size_kb(&state_dir.join("sessions.json")),
            "archive": file_size_kb(&state_dir.join("sessions.archive.gz")),
            "requests": file_size_kb(&state_dir.join("requests.jsonl")),
        }
    });

    if args.json {
        println!(
            "{}",
            serde_json::to_string_pretty(&report).unwrap_or_else(|_| "{}".to_string())
        );
        return Ok(ExitCode::SUCCESS);
    }

    println!(
        "mode: {} | server: {} ({}:{})",
        mode, server_state, loaded.cfg.host, loaded.cfg.port
    );
    println!(
        "live sessions: {}",
        live_count
            .map(|n| n.to_string())
            .unwrap_or_else(|| "?".to_string())
    );
    println!("\nbranches ({})", branches.len());
    for b in &branches {
        let sid = b.get("sessionId").and_then(Value::as_str).unwrap_or("");
        let short: String = sid.chars().take(8).collect();
        println!(
            "  session={} ({})  items={}  last={}  model={}",
            short,
            b.get("state").and_then(Value::as_str).unwrap_or("unknown"),
            b.get("items").and_then(Value::as_u64).unwrap_or(0),
            b.get("lastActivity").and_then(Value::as_str).unwrap_or(""),
            b.get("model").and_then(Value::as_str).unwrap_or(""),
        );
    }
    println!("\narchived ({})", archived.len());
    let tail_start = archived.len().saturating_sub(10);
    for a in &archived[tail_start..] {
        let sid = a.get("sessionId").and_then(Value::as_str).unwrap_or("");
        let short: String = sid.chars().take(8).collect();
        println!(
            "  session={}  items={}  archived={}",
            short,
            a.get("items").and_then(Value::as_u64).unwrap_or(0),
            a.get("archivedAt").and_then(Value::as_str).unwrap_or(""),
        );
    }
    if let Some(files) = report.get("files") {
        println!(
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
        );
    }
    println!("\nfeatures: {}", features_line(&features));
    println!(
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
    );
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
            println!(
                "  slot={}  mode={}  kind={}  fallbacks=[{}]",
                slot.get("id").and_then(Value::as_str).unwrap_or(""),
                slot.get("mode").and_then(Value::as_str).unwrap_or(""),
                slot.get("kind").and_then(Value::as_str).unwrap_or(""),
                fallbacks,
            );
        }
    }
    println!("execution plane templates ({})", plane_templates.len());
    for template in &plane_templates {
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
        println!(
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
        );
    }
    println!("session plane bindings ({})", plane_binding_count);
    for binding in &plane_bindings {
        let sid = binding
            .get("sessionId")
            .and_then(Value::as_str)
            .unwrap_or("");
        let short: String = sid.chars().take(8).collect();
        let planes = binding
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
        println!("  session={}  planes=[{}]  fp={}", short, planes, fp_short);
    }
    if !interceptors.is_null() {
        println!("interceptors: {}", interceptors);
    }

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
        match cfg.validate() {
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
    const MAX_HOOK_STDIN_BYTES: usize = 4 * 1024 * 1024;
    let mut buf = Vec::new();
    let read_res = io::stdin()
        .take((MAX_HOOK_STDIN_BYTES + 1) as u64)
        .read_to_end(&mut buf);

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
    matches!(status, 502 | 503 | 504)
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
        match send_bridge_post_with_retry(client, url, auth, token, None, payload, budget).await {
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
    payload: &Value,
) -> Result<(u16, Value), String> {
    post_plane_mcp_json_with_budget(
        client,
        url,
        auth,
        session,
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
    payload: &Value,
    budget: Duration,
) -> Result<(u16, Value), String> {
    let token = auth.get_token(client).await?;
    let response = send_bridge_post_with_retry(client, url, auth, token, session, payload, budget)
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
    let Ok((status, discover)) = post_plane_mcp_json(client, url, auth, session, &payload).await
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
    match post_plane_mcp_json(client, url, auth, session, msg).await {
        Ok((status, body)) if (200..300).contains(&status) => {
            let mut reply = control_reply_with_id(body, id.clone());
            if method == "tools/list" {
                maybe_discover_plane_tools(client, url, auth, session, &mut reply, &id).await;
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
            Ok(msg) => handle_plane_mcp_message(client, url, auth, session, &msg).await,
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

async fn run_plane_mcp(args: PlaneMcpArgs) -> Result<ExitCode, String> {
    let plane = args.plane.trim().to_string();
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
    let url = format!("{hub_base}/v1/planes/{plane}/mcp");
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
    let reader = BufReader::new(tokio::io::stdin());
    let out = BufWriter::new(tokio::io::stdout());
    serve_plane_mcp(&client, &url, &auth, session.as_deref(), reader, out).await?;
    Ok(ExitCode::SUCCESS)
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

async fn harness_discover_tools_outcome(executor: &Arc<HarnessMcpExecutor>) -> McpToolOutcome {
    match executor.list_tools().await {
        Ok(tools) => {
            let text = serde_json::to_string(&tools).unwrap_or_else(|_| "[]".to_string());
            McpToolOutcome {
                content: vec![json!({ "type": "text", "text": text })],
                is_error: false,
            }
        }
        Err(err) => McpToolOutcome {
            content: vec![json!({
                "type": "text",
                "text": format!("cold harness tool discovery failed: {err}")
            })],
            is_error: true,
        },
    }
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
                if tool_name.trim() == PLANE_MCP_DISCOVER_TOOL {
                    return harness_discover_tools_outcome(executor).await;
                }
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

fn read_offline_context_index(ctx_dir: &Path) -> Vec<OfflineContextIndexEntry> {
    fs::read(ctx_dir.join("index.json"))
        .ok()
        .and_then(|bytes| serde_json::from_slice::<OfflineContextIndexFile>(&bytes).ok())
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
    plane_id: &str,
) -> bool {
    plane_id == "local"
        || templates.iter().any(|spec| spec.id == plane_id)
        || cfg
            .plane_endpoints
            .iter()
            .any(|ep| ep.plane_id.trim() == plane_id)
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

fn offline_build_planes_list(cfg: &MoltenConfig, bindings: &SessionPlaneBindings) -> Vec<Value> {
    struct PlaneRow {
        id: String,
        description: String,
        source: &'static str,
        param_keys: Vec<String>,
    }

    let (templates, dynamic_ids) = offline_merged_templates(cfg, bindings);
    let endpoint_ids: HashSet<String> = cfg
        .plane_endpoints
        .iter()
        .map(|ep| ep.plane_id.trim().to_string())
        .filter(|id| !id.is_empty())
        .collect();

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
            },
        );
    }
    for ep_id in &endpoint_ids {
        rows.entry(ep_id.clone()).or_insert_with(|| PlaneRow {
            id: ep_id.clone(),
            description: String::new(),
            source: "fabric",
            param_keys: Vec::new(),
        });
    }

    rows.into_values()
        .map(|row| {
            let has_endpoint = endpoint_ids.contains(&row.id);
            json!({
                "id": row.id,
                "description": row.description,
                "source": row.source,
                "connected": has_endpoint,
                "workers": 0,
                "hasEndpoint": has_endpoint,
                "paramKeys": row.param_keys,
                "tools": [],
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
    let planes = offline_build_planes_list(&target.cfg, &bindings);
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
        for entry in read_offline_context_index(&ctx_dir) {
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
            kind = read_offline_context_index(&ctx_dir)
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
        let candidate = target
            .state_dir
            .join("spill")
            .join(format!("{block_id}.txt"));
        if candidate.is_file() {
            target_path = Some(candidate);
            kind = "tool-spill".to_string();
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
            if !offline_is_known_plane(&target.cfg, &templates, plane_id) {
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

    book.drop_session(&sid);
    let _ = book.clear_plane_binding(&sid);
    book.clear_transcript(&sid);
    let _ = bindings.clear_session_binding(&sid);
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
    if !offline_is_known_plane(&target.cfg, &templates, plane_trimmed) {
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
    let planes = offline_build_planes_list(&target.cfg, &bindings);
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
        "  {short}  plane={plane} ({route})  workspace={ws}  model={model}  items={items}  last={last}"
    )
}

fn format_plane_line(p: &Value) -> String {
    let id = p.get("id").and_then(Value::as_str).unwrap_or("");
    let source = p.get("source").and_then(Value::as_str).unwrap_or("unknown");
    let connected = p.get("connected").and_then(Value::as_bool).unwrap_or(false);
    let workers = p.get("workers").and_then(Value::as_u64).unwrap_or(0);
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
            "  {id}  source={source}  connected={connected}  workers={workers}  paramKeys={keys_display}"
        )
    } else {
        format!(
            "  {id}  source={source}  connected={connected}  workers={workers}  paramKeys={keys_display}  {desc}"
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

fn merge_connect_mcp_servers(
    doc: &mut Map<String, Value>,
    path: &Path,
    exe_str: &str,
    control_mcp_args: &[String],
    plane: Option<&str>,
    plane_mcp_args: Option<&[String]>,
) -> Result<(), String> {
    let servers = nested_object_entry(doc, "mcpServers", path)?;
    servers.insert(
        "molten_control".to_string(),
        json!({ "command": exe_str, "args": control_mcp_args }),
    );
    if let (Some(plane_id), Some(plane_args)) = (plane, plane_mcp_args) {
        servers.insert(
            plane_id.to_string(),
            json!({ "command": exe_str, "args": plane_args }),
        );
    }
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

fn render_dsh_cordis_patch(
    provider_v1_url: &str,
    models: &[String],
    exe_str: &str,
    control_mcp_args: &[String],
    plane: Option<&str>,
    plane_mcp_args: Option<&[String]>,
) -> String {
    let base_url_q = serde_json::to_string(provider_v1_url).unwrap_or_else(|_| "\"\"".to_string());
    let default_model = select_default_connect_model(models, "deepseek-flash");
    let default_model_q =
        serde_json::to_string(default_model).unwrap_or_else(|_| "\"\"".to_string());
    let exe_q = serde_json::to_string(exe_str).unwrap_or_else(|_| "\"\"".to_string());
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
    yaml.push_str("- insert:\n");
    yaml.push_str("    - id: molten-control-mcp\n");
    yaml.push_str("      name: \"@deepseek-ai/dsh-mcp-client\"\n");
    yaml.push_str("      config:\n");
    yaml.push_str("        serverName: molten_control\n");
    yaml.push_str("        transport: stdio\n");
    yaml.push_str(&format!("        command: {exe_q}\n"));
    yaml.push_str("        args:\n");
    for arg in control_mcp_args {
        let arg_q = serde_json::to_string(arg).unwrap_or_else(|_| "\"\"".to_string());
        yaml.push_str(&format!("          - {arg_q}\n"));
    }
    if let (Some(plane_id), Some(plane_args)) = (plane, plane_mcp_args) {
        let plane_entry_id_q = serde_json::to_string(&format!("molten-plane-{plane_id}"))
            .unwrap_or_else(|_| "\"\"".to_string());
        let plane_id_q = serde_json::to_string(plane_id).unwrap_or_else(|_| "\"\"".to_string());
        yaml.push_str(&format!("    - id: {plane_entry_id_q}\n"));
        yaml.push_str("      name: \"@deepseek-ai/dsh-mcp-client\"\n");
        yaml.push_str("      config:\n");
        yaml.push_str(&format!("        serverName: {plane_id_q}\n"));
        yaml.push_str("        transport: stdio\n");
        yaml.push_str(&format!("        command: {exe_q}\n"));
        yaml.push_str("        args:\n");
        for arg in plane_args {
            let arg_q = serde_json::to_string(arg).unwrap_or_else(|_| "\"\"".to_string());
            yaml.push_str(&format!("          - {arg_q}\n"));
        }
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
    let session = args.session.trim().to_string();
    if session.is_empty()
        || session.contains('/')
        || session
            .chars()
            .any(|ch| ch.is_whitespace() || ch.is_control())
    {
        return Err(format!("invalid --session selector: {}", args.session));
    }

    let state_dir = resolve_dir(args.conn.dir.as_deref());
    let loaded = load_or_default_config(&state_dir, args.conn.config.as_deref())?;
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
            probe_connect_host(&loaded.cfg.host),
            loaded.cfg.port
        ))?,
    };
    let api_key = args
        .conn
        .key
        .as_deref()
        .map(str::trim)
        .filter(|raw| !raw.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| loaded.cfg.key.trim().to_string());

    let scoped_base = match plane.as_deref() {
        Some(plane_id) => format!("{hub_url}/p/{plane_id}/s/{session}"),
        None => format!("{hub_url}/s/{session}"),
    };
    let provider_v1_url = format!("{scoped_base}/v1");

    let mut models = match fetch_hub_model_ids(&hub_url, &api_key).await {
        Some(ids) if !ids.is_empty() => ids,
        _ => fallback_connect_models(&loaded.cfg, client),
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
    let local_loopback = !url_is_non_local(&hub_url);
    let attach_key = local_loopback && !api_key.is_empty() && api_key != "CHANGE_ME";
    let mut control_mcp_args: Vec<String> = vec![
        "control-mcp".to_string(),
        "--hub".to_string(),
        hub_url.clone(),
    ];
    if attach_key {
        control_mcp_args.push("--key".to_string());
        control_mcp_args.push(api_key.clone());
    }
    let plane_mcp_args: Option<Vec<String>> = plane.as_deref().map(|plane_id| {
        let mut out = vec![
            "plane-mcp".to_string(),
            "--plane".to_string(),
            plane_id.to_string(),
            "--hub".to_string(),
            hub_url.clone(),
        ];
        if attach_key {
            out.push("--key".to_string());
            out.push(api_key.clone());
        }
        out
    });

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
    let mcp_path = target_client_dir.join("mcp.json");
    let activate_path = commands_dir.join("activate.md");
    let env_path = target_client_dir.join("molten.env");
    let patch_path = target_client_dir.join("molten.patch.yml");

    let mut mcp_doc = load_json_object_for_merge(&mcp_path)?;
    merge_connect_mcp_servers(
        &mut mcp_doc,
        &mcp_path,
        &exe_str,
        &control_mcp_args,
        plane.as_deref(),
        plane_mcp_args.as_deref(),
    )?;
    write_json_object_0600(&mcp_path, &mcp_doc)?;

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
        merge_connect_mcp_servers(
            &mut ws_doc,
            &ws_mcp_path,
            &exe_str,
            &control_mcp_args,
            plane.as_deref(),
            plane_mcp_args.as_deref(),
        )?;
        write_json_object_0600(&ws_mcp_path, &ws_doc)?;
        Some(ws_mcp_path)
    } else {
        None
    };

    let settings_written = match client {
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
                        &api_key,
                        &models,
                    ),
                );
            }
            merge_connect_mcp_servers(
                &mut doc,
                &settings_path,
                &exe_str,
                &control_mcp_args,
                plane.as_deref(),
                plane_mcp_args.as_deref(),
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
                    connect_provider_entry("molten", "Molten", &provider_v1_url, &api_key, &models),
                );
            }
            write_json_object_0600(&settings_path, &doc)?;
            true
        }
        ConnectClientKind::Claude => false,
    };

    write_bytes_atomic_0600(&activate_path, MOLTEN_ACTIVATE_COMMAND_TEMPLATE.as_bytes())
        .map_err(|err| format!("failed writing {}: {err}", activate_path.display()))?;

    let patch_written = match client {
        ConnectClientKind::Dsh => {
            let patch = render_dsh_cordis_patch(
                &provider_v1_url,
                &models,
                &exe_str,
                &control_mcp_args,
                plane.as_deref(),
                plane_mcp_args.as_deref(),
            );
            write_bytes_atomic_0600(&patch_path, patch.as_bytes())
                .map_err(|err| format!("failed writing {}: {err}", patch_path.display()))?;
            true
        }
        ConnectClientKind::Qoder | ConnectClientKind::Claude => false,
    };

    let env_written = match client {
        ConnectClientKind::Dsh => {
            let content = format!(
                "export OPENAI_BASE_URL={provider_v1_url}\nexport OPENAI_API_KEY={api_key}\nexport MOLTEN_API_KEY={api_key}\n"
            );
            write_bytes_atomic_0600(&env_path, content.as_bytes())
                .map_err(|err| format!("failed writing {}: {err}", env_path.display()))?;
            true
        }
        ConnectClientKind::Claude => {
            let content = format!(
                "export ANTHROPIC_BASE_URL={scoped_base}\nexport ANTHROPIC_API_KEY={api_key}\n"
            );
            write_bytes_atomic_0600(&env_path, content.as_bytes())
                .map_err(|err| format!("failed writing {}: {err}", env_path.display()))?;
            true
        }
        ConnectClientKind::Qoder => false,
    };

    Ok(json!({
        "client": client.id(),
        "clientDir": target_client_dir.to_string_lossy().into_owned(),
        "hubUrl": hub_url,
        "providerBaseUrl": provider_v1_url,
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
        let mut cfg = MoltenConfig::load_from_path(cfg_path)
            .map_err(|e| format!("failed loading {}: {e}", cfg_path.display()))?;
        let key_missing = cfg.key.trim().is_empty() || cfg.key.trim() == "CHANGE_ME";
        if key_missing {
            let generated = generate_gateway_key();
            cfg.key = generated;
            cfg.features.distributed_fabric = true;
            cfg.features.multi_plane = true;
            write_molten_config_0600(cfg_path, &cfg)?;
            return Ok((cfg, true));
        }
        return Ok((cfg, false));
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
    serve_child: &mut tokio::process::Child,
    timeout: Duration,
) -> Result<(), String> {
    let deadline = Instant::now() + timeout;
    let root_url = format!("{hub_url}/");
    loop {
        if let Some(status) = serve_child
            .try_wait()
            .map_err(|err| format!("failed checking molten serve status: {err}"))?
        {
            return Err(format!("molten serve exited early with status {status}"));
        }
        if let Ok(resp) = client.get(&root_url).send().await
            && resp.status().is_success()
            && resp
                .json::<Value>()
                .await
                .is_ok_and(|body| body.get("ok").and_then(Value::as_bool) == Some(true))
        {
            return Ok(());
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
        plane: Some(plane.clone()),
        session: "latest".to_string(),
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

async fn run_up_command(args: UpArgs) -> Result<ExitCode, String> {
    let prepared = prepare_up_execution(&args).await?;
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
            let outcome = guard.call_tool(&name, arguments).await;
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

    let enforce_ssh_always = !is_loopback_host(Some(&args.host))
        || args.require_ssh_auth
        || loaded.cfg.auth.require_ssh_auth;
    let static_key = args
        .key
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .unwrap_or_default();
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
    let res = run_mcp_serve(&args.host, args.port, serve_state, shutdown).await;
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

async fn dispatch_cli(cli: Cli) -> Result<ExitCode, String> {
    let root_opts = cli.serve_opts;
    match cli.command {
        None => cmd_serve(root_opts).await,
        Some(Commands::Serve(args)) => cmd_serve(args).await,
        Some(Commands::State(mut args)) => {
            args.conn = args.conn.with_root_fallback(&root_opts);
            cmd_state(args).await
        }
        Some(Commands::Up(mut args)) => {
            if args.config.is_none() {
                args.config = root_opts.config.clone();
            }
            if args.dir.is_none() {
                args.dir = root_opts.dir.clone();
            }
            if args.host.is_none() {
                args.host = root_opts.host.clone();
            }
            if args.port.is_none() {
                args.port = root_opts.port;
            }
            run_up_command(args).await
        }
        Some(Commands::Connect(mut args)) => {
            args.conn = args.conn.with_root_fallback(&root_opts);
            run_connect_command(args).await
        }
        Some(Commands::Session(mut args)) => {
            args.conn = args.conn.with_root_fallback(&root_opts);
            cmd_session(args).await
        }
        Some(Commands::Workspace(mut args)) => {
            args.conn = args.conn.with_root_fallback(&root_opts);
            cmd_workspace(args).await
        }
        Some(Commands::Plane(mut args)) => {
            args.conn = args.conn.with_root_fallback(&root_opts);
            cmd_plane(args).await
        }
        Some(Commands::Status(args)) => cmd_status(args).await,
        Some(Commands::Auth(args)) => cmd_auth(args).await,
        Some(Commands::McpServe(args)) => cmd_mcp_serve(args).await,
        Some(Commands::SetKey(args)) => cmd_set_key(args),
        Some(Commands::Doctor(args)) => cmd_doctor(args).await,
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
        let read = reader.read_line(&mut line).await.expect("read jsonl line");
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
                assert_eq!(args.plane, "gpu");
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
            host: "127.0.0.1".to_string(),
            port: 0,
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
        let serve_result = server_task.await.expect("mcp-harness server task join");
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
        use molten_drivers::peer::ReasoningFabricRegistry;
        use molten_mcp::fabric::ExecutionFabricRegistry;
        use molten_server::fabric_api::{FabricApiState, fabric_router, plane_mcp_router};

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
        let hub_router =
            fabric_router(Arc::clone(&hub_state)).merge(plane_mcp_router(hub_state, None));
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
        assert_eq!(
            init_reply["result"]["serverInfo"]["name"],
            json!("molten-plane-gpu")
        );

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
        assert_eq!(tool_names, vec!["Read", "Bash"]);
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
        assert_eq!(
            cached_list["result"]["tools"].as_array().map(Vec::len),
            Some(2)
        );
        assert_eq!(
            harness_spawn_count(&spawn_log),
            1,
            "tools/list after idle reap must hit the cached catalog with zero wake"
        );

        let _ = worker1_tx.send(());
        let worker1_result = worker1.await.expect("worker1 join");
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
        assert_eq!(
            restart_list["result"]["tools"].as_array().map(Vec::len),
            Some(2)
        );
        assert_eq!(harness_spawn_count(&spawn_log), 1);

        let _ = worker2_tx.send(());
        let worker2_result = worker2.await.expect("worker2 join");
        assert!(
            matches!(worker2_result, Ok(ExitCode::SUCCESS)),
            "worker2 exited with unexpected result: {worker2_result:?}"
        );

        drop(client_write);
        drop(client_lines);
        let bridge_result = bridge.await.expect("plane-mcp bridge join");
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
            host: "127.0.0.1".to_string(),
            port,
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
        let serve_result = serve_task.await.expect("mcp-serve task join");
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
                assert_eq!(args.session, "latest");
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
                assert_eq!(args.session, "sess-9");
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
            session: "latest".to_string(),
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
            session: "latest".to_string(),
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
        assert_eq!(
            qoder_mcp["mcpServers"]["molten_control"]["args"][0],
            json!("control-mcp")
        );
        let qoder_plane_mcp = &qoder_mcp["mcpServers"]["c_gpu"];
        assert_eq!(qoder_plane_mcp["args"][0], json!("plane-mcp"));
        assert!(
            qoder_plane_mcp["args"]
                .as_array()
                .expect("plane args")
                .iter()
                .any(|arg| arg.as_str() == Some("c_gpu"))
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
            session: "latest".to_string(),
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
        assert_eq!(
            dsh_mcp["mcpServers"]["molten_control"]["args"][0],
            json!("control-mcp")
        );
        assert!(dsh_mcp["mcpServers"].get("c_gpu").is_none());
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
            session: "latest".to_string(),
        })
        .await
        .expect("run connect claude");

        assert!(!claude_dir.join("settings.json").exists());
        let claude_mcp: Value = serde_json::from_str(
            &fs::read_to_string(claude_dir.join("mcp.json")).expect("read claude mcp"),
        )
        .expect("parse claude mcp");
        assert_eq!(
            claude_mcp["mcpServers"]["molten_control"]["args"][0],
            json!("control-mcp")
        );
        assert_eq!(
            claude_mcp["mcpServers"]["c_gpu"]["args"][0],
            json!("plane-mcp")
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
            session: "latest".to_string(),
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
            session: "bad/sess".to_string(),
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
            session: "latest".to_string(),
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
            session: "latest".to_string(),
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
        assert_eq!(
            settings["mcpServers"]["molten_control"]["args"][0],
            json!("control-mcp")
        );
        assert_eq!(
            settings["mcpServers"]["c_gpu"]["args"][0],
            json!("plane-mcp")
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
        assert_eq!(
            mcp_json["mcpServers"]["molten_control"]["args"][0],
            json!("control-mcp")
        );
        assert_eq!(
            mcp_json["mcpServers"]["c_gpu"]["args"][0],
            json!("plane-mcp")
        );

        let ws_mcp: Value = serde_json::from_str(
            &fs::read_to_string(&expected_ws_mcp).expect("read workspace .mcp.json"),
        )
        .expect("parse workspace .mcp.json");
        assert!(ws_mcp["mcpServers"]["keep_ws_server"].is_object());
        assert_eq!(
            ws_mcp["mcpServers"]["molten_control"]["args"][0],
            json!("control-mcp")
        );
        assert_eq!(ws_mcp["mcpServers"]["c_gpu"]["args"][0], json!("plane-mcp"));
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
            session: "latest".to_string(),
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
        assert!(patch_text.contains("- id: molten-control-mcp"));
        assert_eq!(
            patch_text
                .matches("name: \"@deepseek-ai/dsh-mcp-client\"")
                .count(),
            2
        );
        assert!(patch_text.contains("serverName: molten_control"));
        assert!(patch_text.contains("transport: stdio"));
        assert!(patch_text.contains("\"control-mcp\""));
        assert!(patch_text.contains("- id: \"molten-plane-c_gpu\""));
        assert!(patch_text.contains("serverName: \"c_gpu\""));
        assert!(patch_text.contains("\"plane-mcp\""));
        assert!(patch_text.contains("\"--plane\""));
        assert!(patch_text.contains("\"c_gpu\""));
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
            2
        );

        let unbound_patch = render_dsh_cordis_patch(
            &format!("{hub}/s/latest/v1"),
            &["deepseek-flash".to_string()],
            "/usr/local/bin/molten",
            &["control-mcp".to_string(), "--hub".to_string(), hub.clone()],
            None,
            None,
        );
        assert!(!unbound_patch.contains('\t'));
        assert!(unbound_patch.contains("- id: llm-pi-ai"));
        assert!(unbound_patch.contains("- id: auxiliary-model"));
        assert!(unbound_patch.contains("- id: session-title-llm"));
        assert_eq!(unbound_patch.matches("disabled: true").count(), 2);
        assert!(unbound_patch.contains("- id: molten-control-mcp"));
        assert_eq!(
            unbound_patch
                .matches("name: \"@deepseek-ai/dsh-mcp-client\"")
                .count(),
            1
        );
        assert!(unbound_patch.contains("serverName: molten_control"));
        assert!(unbound_patch.contains("command: \"/usr/local/bin/molten\""));
        assert!(unbound_patch.contains("\"control-mcp\""));
        assert!(!unbound_patch.contains("molten-plane-"));
        assert!(!unbound_patch.contains("plane-mcp"));
        assert!(!unbound_patch.contains("serverName: \"c_gpu\""));

        let auto_patch = render_dsh_cordis_patch(
            &format!("{hub}/s/latest/v1"),
            &[
                "ultimate".to_string(),
                "auto".to_string(),
                "efficient".to_string(),
            ],
            "/usr/local/bin/molten",
            &["control-mcp".to_string(), "--hub".to_string(), hub.clone()],
            None,
            None,
        );
        assert!(auto_patch.contains(
            "- id: agent-default-model\n  name: \"@deepseek-ai/dsh-agent-default-model\"\n  config:\n    provider: molten\n    model: \"auto\"\n"
        ));

        let flash_patch = render_dsh_cordis_patch(
            &format!("{hub}/s/latest/v1"),
            &["deepseek-flash".to_string(), "deepseek-v4-pro".to_string()],
            "/usr/local/bin/molten",
            &["control-mcp".to_string(), "--hub".to_string(), hub.clone()],
            None,
            None,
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
            &json!({ "jsonrpc": "2.0", "id": 3, "method": "tools/list", "params": {} }),
            Duration::from_millis(1_500),
        )
        .await
        .expect("400 should return immediately without error");
        assert_eq!(bad_status, 400);
        assert_eq!(bad_request_hits.load(Ordering::SeqCst), 1);

        let _ = shutdown_tx.send(());
        let _ = server_task.await;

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
        let _ = server_task2.await;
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
        assert_eq!(reloaded.upstream, "acp");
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
            &json!({ "ping": 2 }),
            Duration::from_secs(2),
        )
        .await
        .expect("200 request should succeed");
        assert_eq!(resp_ok.status().as_u16(), 200);
        assert_eq!(state.ok_hits.load(Ordering::SeqCst), 1);
        assert_eq!(state.challenge_hits.load(Ordering::SeqCst), 1);

        let _ = shutdown_tx.send(());
        let _ = server_task.await;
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
}
