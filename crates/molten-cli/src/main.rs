use std::collections::{BTreeMap, HashMap, HashSet};
use std::env;
use std::fs;
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::process::{ExitCode, Stdio};
use std::sync::Arc;
use std::time::Duration;

use chrono::{TimeZone, Utc};
use clap::{Args, Parser, Subcommand};
use molten_core::config::{MoltenConfig, ReasoningSlotMode, UpstreamKind};
use molten_core::hook_gate::hook_decision;
use molten_core::planes::{
    ExecutionPlaneSpec, SessionPlaneBindings, is_valid_http_mcp_url, is_valid_plane_id,
    planes_fingerprint,
};
use molten_core::session::{BranchBook, read_archive};
use molten_core::store::{
    default_state_dir, ensure_dir_0700, is_loopback_host, write_bytes_atomic_0600,
};
use molten_core::translate::ModelEntry;
use molten_drivers::peer::{
    ReasoningRpcRequest, ReasoningRpcResult, ReasoningWorkerTask, execute_local_driver_rpc,
};
use molten_mcp::stdio::run_mcp_stdio;
use molten_server::router::instantiate_configured_local_driver;
use molten_server::start_server;
use rand::RngCore;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, BufWriter};

#[derive(Debug, Parser)]
#[command(
    name = "molten",
    version,
    about = "Split-plane agent middleware projecting multi-protocol coding harnesses onto stateful reasoning runtimes"
)]
struct Cli {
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
        default_value_t = 30_000,
        help = "HTTP request timeout in milliseconds (0 disables the client timeout)"
    )]
    timeout_ms: u64,
}

#[derive(Debug, Clone, Args)]
struct HookGateArgs {
    #[arg(long, help = "Loopback /internal/hook endpoint URL")]
    url: Option<String>,
}

#[derive(Debug, Clone, Args)]
struct PlaneWorkerArgs {
    #[arg(long, help = "Tier-4 Molten hub base URL (e.g. http://127.0.0.1:8318)")]
    hub: String,

    #[arg(
        long,
        help = "Hub gateway authentication key (falls back to config key)"
    )]
    key: Option<String>,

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

    #[arg(long, help = "Explicit config file path (.toml or .json)")]
    config: Option<PathBuf>,

    #[arg(long, help = "State directory (default: ~/.config/molten)")]
    dir: Option<PathBuf>,
}

#[derive(Debug, Clone, Args)]
struct ReasoningWorkerArgs {
    #[arg(long, help = "Tier-4 Molten hub base URL (e.g. http://127.0.0.1:8318)")]
    hub: String,

    #[arg(
        long,
        help = "Hub gateway authentication key (falls back to config key)"
    )]
    key: Option<String>,

    #[arg(long, help = "Target reasoning slot identifier to register on the hub")]
    slot: String,

    #[arg(
        long,
        help = "Optional upstream driver kind override (acp, dsh, claude-code)"
    )]
    kind: Option<String>,

    #[arg(long, help = "Optional stable worker identifier")]
    worker_id: Option<String>,

    #[arg(long, help = "Explicit config file path (.toml or .json)")]
    config: Option<PathBuf>,

    #[arg(long, help = "State directory (default: ~/.config/molten)")]
    dir: Option<PathBuf>,
}

#[derive(Debug, Subcommand)]
enum Commands {
    #[command(about = "Start the HTTP/SSE gateway server (default)")]
    Serve(ServeArgs),
    #[command(about = "Inspect running server state and persisted session branches")]
    Status(StatusArgs),
    #[command(about = "Store upstream Gemini API key or generate a gateway auth key")]
    SetKey(SetKeyArgs),
    #[command(about = "Validate configuration, permissions, and upstream driver readiness")]
    Doctor(DoctorArgs),
    #[command(
        about = "Bridge stdio JSON-RPC 2.0 to the gateway control-plane MCP endpoint (POST /v1/mcp/control)"
    )]
    ControlMcp(ControlMcpArgs),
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

fn cmd_set_key(args: SetKeyArgs) -> Result<ExitCode, String> {
    let state_dir = resolve_dir(args.dir.as_deref());
    ensure_dir_0700(&state_dir)
        .map_err(|e| format!("cannot initialize state_dir {}: {e}", state_dir.display()))?;

    if args.generate_gateway_key {
        let mut entropy = [0u8; 32];
        rand::thread_rng().fill_bytes(&mut entropy);
        let generated = format!("molten_{}", hex::encode(entropy));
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
                if let Some(found) = find_executable_in_path(&cfg.claude.bin) {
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
    key: &str,
    payload: &Value,
) -> ControlPostOutcome {
    let mut request = client
        .post(url)
        .header("content-type", "application/json")
        .json(payload);
    if !key.is_empty() {
        request = request.header("authorization", format!("Bearer {key}"));
    }
    match request.send().await {
        Err(err) => ControlPostOutcome::Unreachable(err.to_string()),
        Ok(resp) => {
            let status = resp.status();
            if status.as_u16() == 404 {
                return ControlPostOutcome::Disabled;
            }
            if status.as_u16() == 401 || status.as_u16() == 403 {
                return ControlPostOutcome::Unauthorized;
            }
            if !status.is_success() {
                return ControlPostOutcome::HttpError(status.as_u16());
            }
            match resp.json::<Value>().await {
                Ok(value) => ControlPostOutcome::Body(value),
                Err(err) => {
                    ControlPostOutcome::Unreachable(format!("invalid JSON response: {err}"))
                }
            }
        }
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
    key: &str,
    msg: &Value,
) -> Option<Value> {
    let method = msg.get("method").and_then(Value::as_str).unwrap_or("");
    let id = msg.get("id").cloned()?;
    if method.starts_with("notifications/") {
        return None;
    }
    match method {
        "ping" => Some(json!({ "jsonrpc": "2.0", "id": id, "result": {} })),
        "initialize" => match post_control(client, url, key, msg).await {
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
                "control MCP unauthorized: check the gateway key in config",
            )),
            ControlPostOutcome::HttpError(code) => Some(control_rpc_error(
                id,
                -32000,
                &format!("control MCP endpoint answered HTTP {code}"),
            )),
        },
        "tools/list" => match post_control(client, url, key, msg).await {
            ControlPostOutcome::Body(reply) => Some(control_reply_with_id(reply, id)),
            ControlPostOutcome::Disabled | ControlPostOutcome::Unreachable(_) => {
                Some(json!({ "jsonrpc": "2.0", "id": id, "result": { "tools": [] } }))
            }
            ControlPostOutcome::Unauthorized => Some(control_rpc_error(
                id,
                -32001,
                "control MCP unauthorized: check the gateway key in config",
            )),
            ControlPostOutcome::HttpError(code) => Some(control_rpc_error(
                id,
                -32000,
                &format!("control MCP endpoint answered HTTP {code}"),
            )),
        },
        "tools/call" => match post_control(client, url, key, msg).await {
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
                "control MCP unauthorized: check the gateway key in config",
            )),
            ControlPostOutcome::HttpError(code) => Some(control_rpc_error(
                id,
                -32000,
                &format!("control MCP endpoint answered HTTP {code}"),
            )),
        },
        _ => match post_control(client, url, key, msg).await {
            ControlPostOutcome::Body(reply) => Some(control_reply_with_id(reply, id)),
            ControlPostOutcome::Disabled | ControlPostOutcome::Unreachable(_) => {
                Some(control_rpc_error(id, -32601, "method not found"))
            }
            ControlPostOutcome::Unauthorized => Some(control_rpc_error(
                id,
                -32001,
                "control MCP unauthorized: check the gateway key in config",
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
    let connect_host = probe_connect_host(&loaded.cfg.host);
    let url = format!(
        "http://{connect_host}:{}{}",
        loaded.cfg.port, CONTROL_MCP_PATH
    );
    let key = loaded.cfg.key.clone();
    let mut builder = reqwest::Client::builder()
        .no_proxy()
        .connect_timeout(Duration::from_secs(2));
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
            Ok(msg) => handle_control_message(&client, &url, &key, &msg).await,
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

fn resolve_hub_key(
    explicit: Option<&str>,
    state_dir: &Path,
    config_path: Option<&Path>,
) -> Result<String, String> {
    if let Some(key) = explicit.map(str::trim).filter(|key| !key.is_empty()) {
        return Ok(key.to_string());
    }
    let loaded = load_or_default_config(state_dir, config_path)?;
    let key = loaded.cfg.key.trim();
    if key.is_empty() {
        return Err("missing gateway key: pass --key or configure key in config".to_string());
    }
    Ok(key.to_string())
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
    key: &str,
    payload: &Value,
    timeout: Duration,
) -> Result<(u16, Value), String> {
    let response = client
        .post(url)
        .header("content-type", "application/json")
        .header("authorization", format!("Bearer {key}"))
        .timeout(timeout)
        .json(payload)
        .send()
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
}

impl PlaneMcpClient {
    async fn list_tools(&mut self) -> Result<Vec<Value>, String> {
        match self {
            Self::Stdio(client) => client.list_tools().await,
            Self::Http(client) => client.list_tools().await,
        }
    }

    async fn call_tool(&mut self, tool_name: &str, arguments: Value) -> McpToolOutcome {
        match self {
            Self::Stdio(client) => client.call_tool(tool_name, arguments).await,
            Self::Http(client) => client.call_tool(tool_name, arguments).await,
        }
    }

    async fn shutdown(&mut self) {
        if let Self::Stdio(client) = self {
            client.shutdown().await;
        }
    }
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
    hub_key: &str,
    plane: &str,
    worker_id: &str,
    tools: &[Value],
) -> Result<(), String> {
    let payload = plane_register_payload(plane, worker_id, tools);
    let (status, body) = post_fabric_json(
        client,
        register_url,
        hub_key,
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
    // `--mcp-stdio` declares num_args = 1.. with allow_hyphen_values = true, so a
    // trailing `--mcp-url <url>` is swallowed into mcp_stdio as positional tokens
    // instead of tripping clap's conflicts_with. Reject that shape before any
    // subprocess spawn or hub network call.
    if args
        .mcp_stdio
        .iter()
        .any(|token| token == "--mcp-url" || token.starts_with("--mcp-url="))
    {
        return Err("--mcp-url and --mcp-stdio are mutually exclusive".to_string());
    }
    let plane = args.plane.trim().to_string();
    if !is_valid_plane_id(&plane) {
        return Err(format!("invalid execution plane id: {plane}"));
    }
    let hub_url = normalize_hub_url(&args.hub)?;
    let state_dir = resolve_dir(args.dir.as_deref());
    let hub_key = resolve_hub_key(args.key.as_deref(), &state_dir, args.config.as_deref())?;
    let worker_id = resolve_worker_id(args.worker_id.as_deref(), &plane)?;

    let mut mcp = if let Some(url) = args.mcp_url.as_deref() {
        if !args.mcp_stdio.is_empty() {
            return Err("--mcp-url and --mcp-stdio are mutually exclusive".to_string());
        }
        let trimmed = url.trim();
        if !is_valid_http_mcp_url(trimmed) {
            return Err(format!("invalid --mcp-url: {trimmed}"));
        }
        PlaneMcpClient::Http(HttpMcpClient::new(trimmed.to_string())?)
    } else {
        if args.mcp_stdio.is_empty() {
            return Err(
                "either --mcp-stdio <program> [args...] or --mcp-url <url> is required".to_string(),
            );
        }
        if args.mcp_stdio[0].trim().is_empty() {
            return Err("--mcp-stdio program must not be empty".to_string());
        }
        PlaneMcpClient::Stdio(Box::new(StdioMcpClient::new(args.mcp_stdio.clone())))
    };

    let tools = match mcp.list_tools().await {
        Ok(tools) => tools,
        Err(err) => {
            mcp.shutdown().await;
            return Err(format!("failed to list local MCP tools: {err}"));
        }
    };

    let client = build_url_http_client(&hub_url)?;
    let register_url = format!("{hub_url}/v1/fabric/planes/register");
    if let Err(err) =
        register_plane_worker(&client, &register_url, &hub_key, &plane, &worker_id, &tools).await
    {
        mcp.shutdown().await;
        return Err(err);
    }
    eprintln!(
        "molten plane-worker registered plane '{}' (worker={}, tools={})",
        plane,
        worker_id,
        tools.len()
    );

    let poll_url = format!("{hub_url}/v1/fabric/planes/poll");
    let result_url = format!("{hub_url}/v1/fabric/planes/result");
    let unregister_url = format!("{hub_url}/v1/fabric/planes/unregister");
    let mut exit_result: Result<ExitCode, String> = Ok(ExitCode::SUCCESS);
    let shutdown = wait_for_shutdown_signal();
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
                &hub_key,
                &poll_payload,
                Duration::from_millis(25_000),
            ) => res,
        };
        match poll_res {
            Ok((404, _)) => {
                match register_plane_worker(
                    &client,
                    &register_url,
                    &hub_key,
                    &plane,
                    &worker_id,
                    &tools,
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
                let outcome = mcp.call_tool(&call.tool_name, call.arguments).await;
                let result_payload = json!({
                    "callId": call.call_id,
                    "workerId": worker_id,
                    "content": outcome.content,
                    "isError": outcome.is_error,
                });
                match post_fabric_json(
                    &client,
                    &result_url,
                    &hub_key,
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
            &hub_key,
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
    hub_key: String,
    client: reqwest::Client,
}

async fn read_relay_request(
    stream: &mut tokio::net::TcpStream,
) -> Result<(String, HashMap<String, String>, Vec<u8>), String> {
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
    let method = lines
        .next()
        .and_then(|line| line.split_whitespace().next())
        .unwrap_or("")
        .to_string();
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
    Ok((method, headers, body))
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
    let (method, headers, body) = match read_relay_request(&mut stream).await {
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
    let mut request = state
        .client
        .post(&bridge_url)
        .header("content-type", "application/json")
        .header("authorization", format!("Bearer {}", state.hub_key))
        .timeout(Duration::from_secs(300))
        .json(&parsed);
    if !token.is_empty() {
        request = request.header("x-bridge-mcp-token", token);
    }
    match request.send().await {
        Ok(response) => {
            let status = response.status().as_u16();
            let text = response.text().await.unwrap_or_default();
            let response_body = serde_json::from_str::<Value>(&text)
                .unwrap_or_else(|_| json!({ "error": response_snippet(&text) }));
            write_relay_response(&mut stream, status, &response_body).await;
        }
        Err(err) => {
            write_relay_response(
                &mut stream,
                502,
                &json!({ "error": format!("reasoning mcp bridge failed: {err}") }),
            )
            .await;
        }
    }
}

async fn start_reasoning_mcp_relay(
    hub_base: String,
    hub_key: String,
    client: reqwest::Client,
) -> Result<(String, tokio::task::JoinHandle<()>), String> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .map_err(|err| format!("failed to bind reasoning MCP relay: {err}"))?;
    let addr = listener
        .local_addr()
        .map_err(|err| format!("reasoning MCP relay address error: {err}"))?;
    let state = ReasoningRelayState {
        hub_base,
        hub_key,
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
        format!("http://127.0.0.1:{}/relay/mcp", addr.port()),
        handle,
    ))
}

fn configured_models_for_kind(cfg: &MoltenConfig, kind: UpstreamKind) -> Vec<ModelEntry> {
    let raw_models: &[String] = match kind {
        UpstreamKind::Dsh => &cfg.dsh.models,
        UpstreamKind::ClaudeCode => &cfg.claude.models,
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
    hub_key: &str,
    tokens: &[String],
) {
    if tokens.is_empty() {
        return;
    }
    let url = format!("{hub_url}/v1/fabric/reasoning/mcp-bridge");
    for token in tokens {
        let response = client
            .post(&url)
            .header("content-type", "application/json")
            .header("authorization", format!("Bearer {hub_key}"))
            .header("x-bridge-mcp-token", token)
            .timeout(Duration::from_secs(5))
            .json(&json!({ "method": "tools/list" }))
            .send()
            .await;
        match response {
            Ok(resp) if resp.status().is_success() => {}
            Ok(resp) => eprintln!(
                "warning: reasoning mcp-bridge tools/list failed HTTP {}; continuing",
                resp.status().as_u16()
            ),
            Err(err) => {
                eprintln!("warning: reasoning mcp-bridge tools/list failed: {err}; continuing")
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
    let kind = args
        .kind
        .as_deref()
        .map(UpstreamKind::parse)
        .unwrap_or_else(|| loaded.cfg.upstream_kind());
    let hub_key = match args
        .key
        .as_deref()
        .map(str::trim)
        .filter(|key| !key.is_empty())
    {
        Some(key) => key.to_string(),
        None => {
            let key = loaded.cfg.key.trim();
            if key.is_empty() {
                return Err(
                    "missing gateway key: pass --key or configure key in config".to_string()
                );
            }
            key.to_string()
        }
    };
    let worker_id = resolve_worker_id(args.worker_id.as_deref(), &slot)?;
    let exe_path =
        env::current_exe().map_err(|err| format!("cannot resolve current_exe: {err}"))?;

    let driver = instantiate_configured_local_driver(
        &loaded.cfg,
        kind,
        &state_dir,
        0,
        &exe_path,
        HashMap::new(),
        &None,
    )
    .map_err(|err| err.to_string())?
    .ok_or_else(|| {
        format!(
            "upstream kind '{}' has no local stateful reasoning driver",
            kind.as_str()
        )
    })?;
    driver
        .ensure_ready()
        .await
        .map_err(|err| format!("reasoning driver '{}' not ready: {err}", kind.as_str()))?;
    let mut models = driver.list_models().await.unwrap_or_default();
    if models.is_empty() {
        models = configured_models_for_kind(&loaded.cfg, kind);
    }

    let client = build_url_http_client(&hub_url)?;
    let (relay_url, relay_handle) =
        start_reasoning_mcp_relay(hub_url.clone(), hub_key.clone(), client.clone()).await?;
    let register_url = format!("{hub_url}/v1/fabric/reasoning/register");
    let register_payload = reasoning_register_payload(&slot, &worker_id, kind, &models);
    match post_fabric_json(
        &client,
        &register_url,
        &hub_key,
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
                &hub_key,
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
                    &hub_key,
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
                let task_hub_key = hub_key.clone();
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
                            &task_hub_key,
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
                        &task_hub_key,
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
            &hub_key,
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

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    let result = match cli.command {
        None => cmd_serve(cli.serve_opts).await,
        Some(Commands::Serve(args)) => cmd_serve(args).await,
        Some(Commands::Status(args)) => cmd_status(args).await,
        Some(Commands::SetKey(args)) => cmd_set_key(args),
        Some(Commands::Doctor(args)) => cmd_doctor(args).await,
        Some(Commands::ControlMcp(args)) => run_control_mcp(args).await,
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
    };

    match result {
        Ok(code) => code,
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::from(1)
        }
    }
}
