//! Cold harness execution engine: a loopback fake model server that cold-starts a
//! local client CLI on demand, drives deterministic synthetic tool calls, harvests
//! native tool results, keeps the session warm across consecutive calls, and lets
//! every process retire cleanly after the idle timeout.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{ExitStatus, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use axum::Router;
use axum::body::Body;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use rand::RngCore;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use subtle::ConstantTimeEq;
use tokio::io::AsyncReadExt;
use tokio::net::TcpListener;
use tokio::process::{ChildStderr, Command};
use tokio::sync::{oneshot, watch};
use tokio::task::JoinHandle;

const DEFAULT_HARNESS_PROMPT: &str = "Execute requested workspace tools and stop.";
const STDERR_TAIL_MAX_BYTES: usize = 4096;
const STDERR_DRAIN_TIMEOUT: Duration = Duration::from_millis(200);

/// Provider id written into the ephemeral Qoder config for cold loopback wake.
pub const QODER_COLD_PROVIDER_ID: &str = "qoder-custom-molten-cold";
/// Model spec (`<provider>/<model>`) handed to the cold Qoder harness.
pub const QODER_COLD_MODEL_SPEC: &str = "qoder-custom-molten-cold/molten-exec";

/// Client harness family hosted by the cold execution engine.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ColdHarnessKind {
    Qodercli,
    Claude,
    Dsh,
    Custom,
}

impl ColdHarnessKind {
    pub fn parse(raw: &str) -> Self {
        let normalized = raw.trim().to_ascii_lowercase();
        match normalized.as_str() {
            "qoder" | "qodercli" | "qoder-cli" => Self::Qodercli,
            "claude" | "claude-code" | "claudecode" => Self::Claude,
            "dsh" | "deepseek" | "deepseek-harness" => Self::Dsh,
            _ => Self::Custom,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Qodercli => "qodercli",
            Self::Claude => "claude",
            Self::Dsh => "dsh",
            Self::Custom => "custom",
        }
    }
}

/// Configuration for [`HarnessMcpExecutor`].
#[derive(Debug, Clone)]
pub struct ColdHarnessConfig {
    pub kind: ColdHarnessKind,
    /// Optional explicit executable and argument template. Placeholders supported:
    /// `{base_url}`, `{v1_url}`, `{api_key}`, `{workspace}`, `{config_dir}`.
    pub command: Vec<String>,
    pub workspace: Option<PathBuf>,
    pub idle_timeout: Duration,
    pub boot_timeout: Duration,
    pub call_timeout: Duration,
}

impl Default for ColdHarnessConfig {
    fn default() -> Self {
        Self {
            kind: ColdHarnessKind::Qodercli,
            command: Vec::new(),
            workspace: None,
            idle_timeout: Duration::from_secs(60),
            boot_timeout: Duration::from_secs(15),
            call_timeout: Duration::from_secs(120),
        }
    }
}

impl ColdHarnessConfig {
    pub fn new(kind: ColdHarnessKind) -> Self {
        Self {
            kind,
            ..Self::default()
        }
    }

    pub fn with_kind(mut self, kind: ColdHarnessKind) -> Self {
        self.kind = kind;
        self
    }

    pub fn with_command(mut self, command: Vec<String>) -> Self {
        self.command = command;
        self
    }

    pub fn with_workspace(mut self, workspace: impl Into<PathBuf>) -> Self {
        self.workspace = Some(workspace.into());
        self
    }

    pub fn with_idle_timeout(mut self, idle_timeout: Duration) -> Self {
        self.idle_timeout = idle_timeout;
        self
    }

    pub fn with_boot_timeout(mut self, boot_timeout: Duration) -> Self {
        self.boot_timeout = boot_timeout;
        self
    }

    pub fn with_call_timeout(mut self, call_timeout: Duration) -> Self {
        self.call_timeout = call_timeout;
        self
    }

    #[cfg(test)]
    fn command_line(
        &self,
        base_url: &str,
        v1_url: &str,
        api_key: &str,
    ) -> Result<Vec<String>, String> {
        self.command_line_with_config_dir(base_url, v1_url, api_key, None)
    }

    fn command_line_with_config_dir(
        &self,
        base_url: &str,
        v1_url: &str,
        api_key: &str,
        config_dir: Option<&std::path::Path>,
    ) -> Result<Vec<String>, String> {
        let raw = if self.command.is_empty() {
            default_command(self.kind.clone(), self.workspace.as_deref())?
        } else {
            self.command.clone()
        };
        let workspace = self
            .workspace
            .as_ref()
            .map(|path| path.to_string_lossy().into_owned())
            .unwrap_or_default();
        let config_dir_text = config_dir
            .map(|path| path.to_string_lossy().into_owned())
            .unwrap_or_default();
        let tokens: Vec<String> = raw
            .into_iter()
            .map(|token| {
                token
                    .replace("{base_url}", base_url)
                    .replace("{v1_url}", v1_url)
                    .replace("{api_key}", api_key)
                    .replace("{workspace}", &workspace)
                    .replace("{config_dir}", &config_dir_text)
            })
            .collect();
        if tokens.is_empty() || tokens[0].trim().is_empty() {
            return Err("cold harness command must not be empty".to_string());
        }
        Ok(tokens)
    }
}

fn default_command(
    kind: ColdHarnessKind,
    workspace: Option<&std::path::Path>,
) -> Result<Vec<String>, String> {
    let command = match kind {
        ColdHarnessKind::Qodercli => {
            let mut args = vec![
                "qodercli".to_string(),
                "-p".to_string(),
                DEFAULT_HARNESS_PROMPT.to_string(),
                "--permission-mode".to_string(),
                "bypass_permissions".to_string(),
                "--allowed-mcp-server-names".to_string(),
                String::new(),
            ];
            if let Some(workspace) = workspace {
                args.push("-w".to_string());
                args.push(workspace.to_string_lossy().into_owned());
            }
            args
        }
        ColdHarnessKind::Claude => vec![
            "claude".to_string(),
            "-p".to_string(),
            DEFAULT_HARNESS_PROMPT.to_string(),
            "--dangerously-skip-permissions".to_string(),
            "--strict-mcp-config".to_string(),
        ],
        ColdHarnessKind::Dsh => vec![
            "dsh".to_string(),
            "-p".to_string(),
            DEFAULT_HARNESS_PROMPT.to_string(),
            "--provider".to_string(),
            "openai".to_string(),
            "--base-url".to_string(),
            "{v1_url}".to_string(),
            "--api-key".to_string(),
            "{api_key}".to_string(),
        ],
        ColdHarnessKind::Custom => {
            return Err("custom cold harness requires an explicit command".to_string());
        }
    };
    Ok(command)
}

fn random_uuid_v4() -> String {
    let mut bytes = [0u8; 16];
    rand::thread_rng().fill_bytes(&mut bytes);
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    let encoded = hex::encode(bytes);
    format!(
        "{}-{}-{}-{}-{}",
        &encoded[0..8],
        &encoded[8..12],
        &encoded[12..16],
        &encoded[16..20],
        &encoded[20..32]
    )
}

#[cfg(unix)]
fn set_path_mode(path: &Path, mode: u32) -> Result<(), String> {
    use std::os::unix::fs::PermissionsExt;

    let mut permissions = fs::metadata(path)
        .map_err(|err| format!("failed to stat {}: {err}", path.display()))?
        .permissions();
    permissions.set_mode(mode);
    fs::set_permissions(path, permissions)
        .map_err(|err| format!("failed to set permissions on {}: {err}", path.display()))
}

#[cfg(not(unix))]
fn set_path_mode(_path: &Path, _mode: u32) -> Result<(), String> {
    Ok(())
}

fn link_qoder_auth_files(config_dir: &Path, auth_source_dir: Option<&Path>) -> Result<(), String> {
    let source_dir = auth_source_dir
        .map(Path::to_path_buf)
        .or_else(|| std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".qoder")));
    let Some(source_dir) = source_dir else {
        return Ok(());
    };
    for name in [".auth", ".keychain-salt"] {
        let source = source_dir.join(name);
        if !source.exists() {
            continue;
        }
        let destination = config_dir.join(name);
        #[cfg(unix)]
        std::os::unix::fs::symlink(&source, &destination).map_err(|err| {
            format!(
                "failed to symlink qoder auth file {} -> {}: {err}",
                source.display(),
                destination.display()
            )
        })?;
        #[cfg(not(unix))]
        let _ = (&source, &destination);
    }
    Ok(())
}

fn fill_qoder_ephemeral_config_dir(
    config_dir: &Path,
    v1_url: &str,
    api_key: &str,
    auth_source_dir: Option<&Path>,
) -> Result<(), String> {
    set_path_mode(config_dir, 0o700)?;
    link_qoder_auth_files(config_dir, auth_source_dir)?;
    let provider = json!({
        "id": QODER_COLD_PROVIDER_ID,
        "displayName": "MoltenLoopback",
        "protocol": "openai",
        "baseUrl": v1_url,
        "apiKey": api_key,
        "models": [{
            "id": "molten-exec",
            "name": "MoltenExec",
            "maxInputTokens": 128000,
            "maxOutputTokens": 16384,
        }],
    });
    let mut providers = serde_json::Map::new();
    providers.insert(QODER_COLD_PROVIDER_ID.to_string(), provider);
    let settings = json!({"providers": Value::Object(providers)});
    let settings_json = serde_json::to_string_pretty(&settings)
        .map_err(|err| format!("failed to serialize qoder settings: {err}"))?;
    let settings_path = config_dir.join("settings.json");
    fs::write(&settings_path, settings_json)
        .map_err(|err| format!("failed to write {}: {err}", settings_path.display()))?;
    set_path_mode(&settings_path, 0o600)
}

/// Create a private, session-scoped Qoder config directory that points the
/// Qoder custom provider at the local loopback fake model endpoint.
pub fn prepare_qoder_ephemeral_config_dir(
    v1_url: &str,
    api_key: &str,
    auth_source_dir: Option<&Path>,
) -> Result<PathBuf, String> {
    let dir = std::env::temp_dir().join(format!("molten-qoder-cold-{}", random_uuid_v4()));
    fs::create_dir(&dir).map_err(|err| {
        format!(
            "failed to create qoder ephemeral config dir {}: {err}",
            dir.display()
        )
    })?;
    match fill_qoder_ephemeral_config_dir(&dir, v1_url, api_key, auth_source_dir) {
        Ok(()) => Ok(dir),
        Err(err) => {
            let _ = fs::remove_dir_all(&dir);
            Err(err)
        }
    }
}

fn qoder_electron_runtime() -> Option<(PathBuf, PathBuf)> {
    if let (Some(bin), Some(worker)) = (
        std::env::var_os("MOLTEN_QODER_ELECTRON_BIN").map(PathBuf::from),
        std::env::var_os("MOLTEN_QODER_WORKER_JS").map(PathBuf::from),
    ) && bin.is_file()
        && worker.is_file()
    {
        return Some((bin, worker));
    }
    let bin = PathBuf::from("/Applications/Qoder.app/Contents/MacOS/Qoder");
    let worker = PathBuf::from(
        "/Applications/Qoder.app/Contents/Resources/app/resources/bin/worker/dist/main.js",
    );
    if bin.is_file() && worker.is_file() {
        return Some((bin, worker));
    }
    None
}

/// Resolve the cold Qoder command line, preferring the bundled Electron worker
/// runtime when present and falling back to the standalone `qodercli`.
pub fn resolve_qoder_cold_command(
    config_dir: &Path,
    workspace: Option<&Path>,
) -> (Vec<String>, bool) {
    let (mut command, use_electron_node) = match qoder_electron_runtime() {
        Some((bin, worker)) => (
            vec![
                bin.to_string_lossy().into_owned(),
                worker.to_string_lossy().into_owned(),
            ],
            true,
        ),
        None => (vec!["qodercli".to_string()], false),
    };
    command.extend([
        "-p".to_string(),
        DEFAULT_HARNESS_PROMPT.to_string(),
        "-m".to_string(),
        QODER_COLD_MODEL_SPEC.to_string(),
        "-f".to_string(),
        "stream-json".to_string(),
        "--yolo".to_string(),
        "--max-turns".to_string(),
        "32".to_string(),
        "--allowed-mcp-server-names".to_string(),
        String::new(),
        "--disallowed-tools".to_string(),
        "WebSearch,WebFetch,ImageSearch".to_string(),
        "--config-dir".to_string(),
        config_dir.to_string_lossy().into_owned(),
    ]);
    if let Some(workspace) = workspace {
        command.push("-w".to_string());
        command.push(workspace.to_string_lossy().into_owned());
    }
    (command, use_electron_node)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ProtocolKind {
    Chat,
    Messages,
    Responses,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SessionPhase {
    Booting,
    Parked,
    Executing,
    Reaping,
    Closed,
}

#[derive(Debug, Clone)]
struct ToolOutput {
    call_id: Option<String>,
    output: String,
    is_error: bool,
}

struct ParkedRequest {
    tool_outputs: Vec<ToolOutput>,
    reply: oneshot::Sender<FakeAction>,
}

enum FakeAction {
    ToolCall {
        call_id: String,
        tool_name: String,
        arguments: Value,
    },
    Stop {
        text: String,
    },
}

struct ModelState {
    phase: SessionPhase,
    parked: Option<ParkedRequest>,
    last_activity: Instant,
}

struct FakeModelShared {
    local_key: String,
    tools_cache: Arc<Mutex<Option<Vec<Value>>>>,
    state: Mutex<ModelState>,
    change_tx: watch::Sender<u64>,
    child_exited: AtomicBool,
    exit_status: Mutex<Option<ExitStatus>>,
    stderr_tail: Mutex<String>,
    next_seq: AtomicU64,
}

impl FakeModelShared {
    fn lock_state(&self) -> MutexGuard<'_, ModelState> {
        self.state.lock().unwrap_or_else(|err| err.into_inner())
    }

    fn notify_change(&self) {
        self.change_tx.send_modify(|seq| *seq = seq.wrapping_add(1));
    }

    fn mark_child_exited(&self, status: Option<ExitStatus>) {
        *self
            .exit_status
            .lock()
            .unwrap_or_else(|err| err.into_inner()) = status;
        self.child_exited.store(true, Ordering::Release);
        self.notify_change();
    }

    fn exit_status(&self) -> Option<ExitStatus> {
        *self
            .exit_status
            .lock()
            .unwrap_or_else(|err| err.into_inner())
    }

    fn stderr_tail(&self) -> String {
        self.stderr_tail
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .clone()
    }

    fn next_call_id(&self) -> String {
        let seq = self.next_seq.fetch_add(1, Ordering::AcqRel) + 1;
        format!("call_molten_{seq}")
    }
}

struct WarmSession {
    generation: u64,
    shared: Arc<FakeModelShared>,
    closed: AtomicBool,
    kill_tx: Mutex<Option<oneshot::Sender<()>>>,
    server_shutdown: Mutex<Option<oneshot::Sender<()>>>,
    server_task: Mutex<Option<JoinHandle<()>>>,
    ephemeral_config_dir: Mutex<Option<PathBuf>>,
}

impl WarmSession {
    fn remove_ephemeral_config_dir(&self) {
        let dir = self
            .ephemeral_config_dir
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .take();
        if let Some(dir) = dir {
            let _ = fs::remove_dir_all(dir);
        }
    }
}

impl Drop for WarmSession {
    fn drop(&mut self) {
        let dir = self
            .ephemeral_config_dir
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .take();
        if let Some(dir) = dir {
            let _ = fs::remove_dir_all(dir);
        }
    }
}

struct ExecutorInner {
    config: ColdHarnessConfig,
    call_gate: tokio::sync::Mutex<()>,
    cached_tools: Arc<Mutex<Option<Vec<Value>>>>,
    current: Mutex<Option<Arc<WarmSession>>>,
    next_generation: AtomicU64,
}

impl Drop for ExecutorInner {
    fn drop(&mut self) {
        let session = self
            .current
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .take();
        if let Some(session) = session {
            session.closed.store(true, Ordering::Release);
            {
                let mut state = session.shared.lock_state();
                state.phase = SessionPhase::Closed;
                state.parked.take();
            }
            session.shared.notify_change();
            if let Some(kill_tx) = session
                .kill_tx
                .lock()
                .unwrap_or_else(|err| err.into_inner())
                .take()
            {
                let _ = kill_tx.send(());
            }
            if let Some(shutdown_tx) = session
                .server_shutdown
                .lock()
                .unwrap_or_else(|err| err.into_inner())
                .take()
            {
                let _ = shutdown_tx.send(());
            }
            if let Some(handle) = session
                .server_task
                .lock()
                .unwrap_or_else(|err| err.into_inner())
                .take()
            {
                handle.abort();
            }
            session.remove_ephemeral_config_dir();
        }
    }
}

/// Cold-start MCP executor that hosts a local harness CLI through a loopback
/// fake model endpoint (OpenAI Chat Completions, Anthropic Messages, OpenAI
/// Responses; JSON and SSE streaming).
pub struct HarnessMcpExecutor {
    inner: Arc<ExecutorInner>,
}

impl HarnessMcpExecutor {
    /// Construct a fully cold executor: zero child processes are started here.
    pub fn new(config: ColdHarnessConfig) -> Arc<Self> {
        Arc::new(Self {
            inner: Arc::new(ExecutorInner {
                config,
                call_gate: tokio::sync::Mutex::new(()),
                cached_tools: Arc::new(Mutex::new(None)),
                current: Mutex::new(None),
                next_generation: AtomicU64::new(0),
            }),
        })
    }

    /// Whether a live warm (parked or executing) CLI child process is held.
    pub fn is_warm(&self) -> bool {
        let session = self
            .inner
            .current
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .clone();
        let Some(session) = session else {
            return false;
        };
        !(session.closed.load(Ordering::Acquire)
            || session.shared.child_exited.load(Ordering::Acquire))
    }

    /// Cached MCP tool schemas captured from the harness first model request.
    pub fn cached_tools(&self) -> Option<Vec<Value>> {
        self.inner
            .cached_tools
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .clone()
    }

    /// Pre-seed the cached tool catalog so pure `tools/list` calls never wake a
    /// cold child process.
    pub fn seed_cached_tools(&self, tools: Vec<Value>) {
        *self
            .inner
            .cached_tools
            .lock()
            .unwrap_or_else(|err| err.into_inner()) = Some(tools);
    }

    /// Return the harness tool catalog. Uses the cached catalog immediately when
    /// present; otherwise performs a single cold boot handshake to capture the
    /// first request `body.tools` and leaves that request parked warm.
    pub async fn list_tools(self: &Arc<Self>) -> Result<Vec<Value>, String> {
        if let Some(tools) = self.cached_tools() {
            return Ok(tools);
        }
        let _gate = self.inner.call_gate.lock().await;
        if let Some(tools) = self.cached_tools() {
            return Ok(tools);
        }
        match self.ensure_parked_session().await {
            Ok(_session) => Ok(self.cached_tools().unwrap_or_default()),
            Err(err) => {
                self.reset_current().await;
                Err(err)
            }
        }
    }

    /// Execute one native harness tool through the loopback fake model. The CLI
    /// receives a deterministic synthetic tool call and its native tool result is
    /// extracted from the follow-up request, which stays parked for the next call.
    pub async fn call_tool(
        self: &Arc<Self>,
        name: &str,
        arguments: Value,
    ) -> crate::fabric::FabricToolOutcome {
        let _gate = self.inner.call_gate.lock().await;
        match self.call_tool_gated(name, arguments).await {
            Ok(outcome) => outcome,
            Err(err) => {
                self.reset_current().await;
                crate::fabric::FabricToolOutcome {
                    content: vec![json!({
                        "type": "text",
                        "text": format!("cold harness tool call failed: {err}"),
                    })],
                    is_error: true,
                }
            }
        }
    }

    /// Gracefully terminate the parked request, let the CLI exit naturally, and
    /// return the executor to zero-process cold state.
    pub async fn shutdown(&self) {
        let session = self
            .inner
            .current
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .take();
        let Some(session) = session else {
            return;
        };
        session.closed.store(true, Ordering::Release);
        let parked = {
            let mut state = session.shared.lock_state();
            if matches!(state.phase, SessionPhase::Closed | SessionPhase::Reaping) {
                None
            } else {
                state.phase = SessionPhase::Reaping;
                state.parked.take()
            }
        };
        if let Some(parked) = parked {
            let _ = parked.reply.send(FakeAction::Stop {
                text: "done".to_string(),
            });
        }
        session.shared.notify_change();
        if !wait_child_exit(&session.shared, Duration::from_secs(1)).await {
            kill_child(&session).await;
        }
        {
            let mut state = session.shared.lock_state();
            state.phase = SessionPhase::Closed;
            state.parked = None;
        }
        session.shared.notify_change();
        stop_server(&session);
        session.remove_ephemeral_config_dir();
        clear_current_if_same(&self.inner, session.generation);
    }

    async fn call_tool_gated(
        self: &Arc<Self>,
        name: &str,
        arguments: Value,
    ) -> Result<crate::fabric::FabricToolOutcome, String> {
        let name = name.trim();
        if name.is_empty() {
            return Err("tool name must not be empty".to_string());
        }
        let session = self.ensure_parked_session().await?;
        let parked = {
            let mut state = session.shared.lock_state();
            if state.phase != SessionPhase::Parked {
                return Err("harness session is not parked for a tool call".to_string());
            }
            match state.parked.take() {
                Some(parked) if !parked.reply.is_closed() => {
                    state.phase = SessionPhase::Executing;
                    state.last_activity = Instant::now();
                    parked
                }
                other => {
                    if let Some(stale) = other {
                        state.parked = Some(stale);
                    }
                    return Err("harness parked connection is no longer available".to_string());
                }
            }
        };
        let call_id = session.shared.next_call_id();
        let action = FakeAction::ToolCall {
            call_id: call_id.clone(),
            tool_name: name.to_string(),
            arguments: arguments.clone(),
        };
        if parked.reply.send(action).is_err() {
            return Err(
                "harness parked connection closed before dispatching synthetic tool call"
                    .to_string(),
            );
        }
        session.shared.notify_change();
        let deadline = tokio::time::Instant::now() + self.inner.config.call_timeout;
        let mut changes = session.shared.change_tx.subscribe();
        loop {
            if session.closed.load(Ordering::Acquire)
                || session.shared.child_exited.load(Ordering::Acquire)
            {
                return Err("harness process exited before returning tool output".to_string());
            }
            let found = {
                let mut state = session.shared.lock_state();
                if matches!(state.phase, SessionPhase::Closed | SessionPhase::Reaping) {
                    return Err("harness session closed before returning tool output".to_string());
                }
                let evaluated = match state.parked.as_ref() {
                    Some(parked) if parked.reply.is_closed() => Some(Err(
                        "harness connection closed before returning tool output".to_string(),
                    )),
                    Some(parked) => {
                        find_matching_tool_output(&parked.tool_outputs, &call_id).map(Ok)
                    }
                    None => None,
                };
                match evaluated {
                    Some(Ok(output)) => {
                        state.phase = SessionPhase::Parked;
                        state.last_activity = Instant::now();
                        Some(output)
                    }
                    Some(Err(err)) => return Err(err),
                    None => None,
                }
            };
            if let Some(output) = found {
                session.shared.notify_change();
                return Ok(crate::fabric::FabricToolOutcome {
                    content: vec![json!({"type": "text", "text": output.output})],
                    is_error: output.is_error,
                });
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Err(format!(
                    "timed out after {:?} waiting for harness tool output",
                    self.inner.config.call_timeout
                ));
            }
            match tokio::time::timeout(remaining, changes.changed()).await {
                Ok(Ok(())) => {}
                Ok(Err(_)) => return Err("harness model state channel closed".to_string()),
                Err(_) => {
                    return Err(format!(
                        "timed out after {:?} waiting for harness tool output",
                        self.inner.config.call_timeout
                    ));
                }
            }
        }
    }

    async fn ensure_parked_session(self: &Arc<Self>) -> Result<Arc<WarmSession>, String> {
        let existing = self
            .inner
            .current
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .clone();
        if let Some(session) = existing {
            let usable = if session.closed.load(Ordering::Acquire)
                || session.shared.child_exited.load(Ordering::Acquire)
            {
                false
            } else {
                let state = session.shared.lock_state();
                state.phase == SessionPhase::Parked
                    && state
                        .parked
                        .as_ref()
                        .is_some_and(|parked| !parked.reply.is_closed())
            };
            if usable {
                return Ok(session);
            }
            self.cleanup_session(&session).await;
        }
        let session = self.boot_session().await?;
        if let Err(err) = self
            .wait_for_parked(&session, self.inner.config.boot_timeout)
            .await
        {
            self.cleanup_session(&session).await;
            return Err(err);
        }
        Ok(session)
    }

    async fn wait_for_parked(
        &self,
        session: &Arc<WarmSession>,
        timeout: Duration,
    ) -> Result<(), String> {
        let deadline = tokio::time::Instant::now() + timeout;
        let mut changes = session.shared.change_tx.subscribe();
        loop {
            if session.shared.child_exited.load(Ordering::Acquire) {
                return Err(format_early_exit_error(
                    &session.shared,
                    "harness process exited before sending its first model request",
                ));
            }
            if session.closed.load(Ordering::Acquire) {
                return Err("harness session was closed before its first model request".to_string());
            }
            {
                let state = session.shared.lock_state();
                if matches!(state.phase, SessionPhase::Closed | SessionPhase::Reaping) {
                    return Err(
                        "harness session was closed before its first model request".to_string()
                    );
                }
                if let Some(parked) = state.parked.as_ref() {
                    if parked.reply.is_closed() {
                        return Err(
                            "harness model request connection closed during startup".to_string()
                        );
                    }
                    return Ok(());
                }
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Err(format!(
                    "timed out after {timeout:?} waiting for harness first model request"
                ));
            }
            match tokio::time::timeout(remaining, changes.changed()).await {
                Ok(Ok(())) => {}
                Ok(Err(_)) => return Err("harness model state channel closed".to_string()),
                Err(_) => {
                    return Err(format!(
                        "timed out after {timeout:?} waiting for harness first model request"
                    ));
                }
            }
        }
    }

    async fn boot_session(self: &Arc<Self>) -> Result<Arc<WarmSession>, String> {
        let generation = self.inner.next_generation.fetch_add(1, Ordering::AcqRel) + 1;
        let local_key = random_hex_key();
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .map_err(|err| format!("failed to bind fake model loopback listener: {err}"))?;
        let addr = listener
            .local_addr()
            .map_err(|err| format!("failed to read fake model loopback address: {err}"))?;
        let port = addr.port();
        let base_url = format!("http://127.0.0.1:{port}");
        let v1_url = format!("{base_url}/v1");
        let ephemeral_config_dir = if self.inner.config.kind == ColdHarnessKind::Qodercli {
            Some(prepare_qoder_ephemeral_config_dir(
                &v1_url, &local_key, None,
            )?)
        } else {
            None
        };
        let (change_tx, _) = watch::channel(0u64);
        let shared = Arc::new(FakeModelShared {
            local_key: local_key.clone(),
            tools_cache: Arc::clone(&self.inner.cached_tools),
            state: Mutex::new(ModelState {
                phase: SessionPhase::Booting,
                parked: None,
                last_activity: Instant::now(),
            }),
            change_tx,
            child_exited: AtomicBool::new(false),
            exit_status: Mutex::new(None),
            stderr_tail: Mutex::new(String::new()),
            next_seq: AtomicU64::new(0),
        });
        let app = build_fake_model_router(Arc::clone(&shared));
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let server_task = tokio::spawn(async move {
            let server = axum::serve(listener, app).with_graceful_shutdown(async move {
                let _ = shutdown_rx.await;
            });
            let _ = server.await;
        });
        let mut use_electron_node = false;
        let qoder_default = self.inner.config.kind == ColdHarnessKind::Qodercli
            && self.inner.config.command.is_empty();
        let command_line = if qoder_default {
            match ephemeral_config_dir.as_deref() {
                Some(config_dir) => {
                    let (tokens, electron) = resolve_qoder_cold_command(
                        config_dir,
                        self.inner.config.workspace.as_deref(),
                    );
                    use_electron_node = electron;
                    Ok(tokens)
                }
                None => Err("missing qoder ephemeral config dir".to_string()),
            }
        } else {
            self.inner.config.command_line_with_config_dir(
                &base_url,
                &v1_url,
                &local_key,
                ephemeral_config_dir.as_deref(),
            )
        };
        let command_line = match command_line {
            Ok(tokens) => tokens,
            Err(err) => {
                let _ = shutdown_tx.send(());
                server_task.abort();
                if let Some(dir) = ephemeral_config_dir.as_deref() {
                    let _ = fs::remove_dir_all(dir);
                }
                return Err(err);
            }
        };
        let mut command = Command::new(&command_line[0]);
        command.args(&command_line[1..]);
        command.env("OPENAI_BASE_URL", &v1_url);
        command.env("OPENAI_API_KEY", &local_key);
        command.env("ANTHROPIC_BASE_URL", &base_url);
        command.env("ANTHROPIC_API_KEY", &local_key);
        command.env("MOLTEN_FAKE_MODEL_URL", &base_url);
        command.env("MOLTEN_FAKE_MODEL_KEY", &local_key);
        if let Some(dir) = ephemeral_config_dir.as_deref() {
            command.env("MOLTEN_QODER_CONFIG_DIR", dir);
        }
        if self.inner.config.kind == ColdHarnessKind::Qodercli {
            for (key, _value) in std::env::vars_os() {
                let name = key.to_string_lossy();
                if name.starts_with("QODER") || name.starts_with("__QODER") {
                    command.env_remove(&key);
                }
            }
            if use_electron_node {
                command.env("ELECTRON_RUN_AS_NODE", "1");
            }
        }
        if let Some(workspace) = &self.inner.config.workspace {
            command.current_dir(workspace);
        }
        command.kill_on_drop(true);
        command.stdin(Stdio::null());
        command.stdout(Stdio::null());
        command.stderr(Stdio::piped());
        let mut child = match command.spawn() {
            Ok(child) => child,
            Err(err) => {
                let _ = shutdown_tx.send(());
                server_task.abort();
                if let Some(dir) = ephemeral_config_dir.as_deref() {
                    let _ = fs::remove_dir_all(dir);
                }
                let program = &command_line[0];
                return Err(format!("failed to spawn cold harness '{program}': {err}"));
            }
        };
        let stderr_task = child
            .stderr
            .take()
            .map(|stderr| spawn_stderr_collector(stderr, Arc::clone(&shared)));
        let (kill_tx, mut kill_rx) = oneshot::channel::<()>();
        let shared_for_child = Arc::clone(&shared);
        tokio::spawn(async move {
            let status = tokio::select! {
                status = child.wait() => status.ok(),
                _ = &mut kill_rx => {
                    let _ = child.kill().await;
                    child.wait().await.ok()
                }
            };
            if let Some(task) = stderr_task {
                // Bound the drain wait so an escaped grandchild holding stderr cannot block exit notification.
                let _ = tokio::time::timeout(STDERR_DRAIN_TIMEOUT, task).await;
            }
            shared_for_child.mark_child_exited(status);
        });
        let session = Arc::new(WarmSession {
            generation,
            shared: Arc::clone(&shared),
            closed: AtomicBool::new(false),
            kill_tx: Mutex::new(Some(kill_tx)),
            server_shutdown: Mutex::new(Some(shutdown_tx)),
            server_task: Mutex::new(Some(server_task)),
            ephemeral_config_dir: Mutex::new(ephemeral_config_dir),
        });
        {
            let mut current = self
                .inner
                .current
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            *current = Some(Arc::clone(&session));
        }
        tokio::spawn(idle_reaper_loop(
            Arc::downgrade(&self.inner),
            Arc::downgrade(&session),
        ));
        Ok(session)
    }

    async fn cleanup_session(&self, session: &Arc<WarmSession>) {
        session.closed.store(true, Ordering::Release);
        let parked = {
            let mut state = session.shared.lock_state();
            state.phase = SessionPhase::Closed;
            state.parked.take()
        };
        drop(parked);
        session.shared.notify_change();
        if !session.shared.child_exited.load(Ordering::Acquire) {
            if let Some(kill_tx) = session
                .kill_tx
                .lock()
                .unwrap_or_else(|err| err.into_inner())
                .take()
            {
                let _ = kill_tx.send(());
            }
            let _ = wait_child_exit(&session.shared, Duration::from_millis(500)).await;
        }
        stop_server(session);
        session.remove_ephemeral_config_dir();
        clear_current_if_same(&self.inner, session.generation);
    }

    async fn reset_current(&self) {
        let session = self
            .inner
            .current
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .take();
        if let Some(session) = session {
            self.cleanup_session(&session).await;
        }
    }
}

async fn idle_reaper_loop(inner: Weak<ExecutorInner>, session: Weak<WarmSession>) {
    loop {
        let Some(session) = session.upgrade() else {
            return;
        };
        if session.closed.load(Ordering::Acquire) {
            return;
        }
        let Some(inner) = inner.upgrade() else {
            session.closed.store(true, Ordering::Release);
            return;
        };
        if session.shared.child_exited.load(Ordering::Acquire) {
            cleanup_dead_session(&inner, &session);
            return;
        }
        let now = Instant::now();
        let (should_reap, sleep_for) = {
            let state = session.shared.lock_state();
            match state.phase {
                SessionPhase::Closed | SessionPhase::Reaping => return,
                SessionPhase::Parked => {
                    let deadline = state.last_activity + inner.config.idle_timeout;
                    if now >= deadline && state.parked.is_some() {
                        (true, Duration::ZERO)
                    } else {
                        let remaining = deadline.saturating_duration_since(now);
                        (false, remaining.min(Duration::from_millis(200)))
                    }
                }
                SessionPhase::Booting | SessionPhase::Executing => {
                    (false, Duration::from_millis(50))
                }
            }
        };
        if should_reap {
            let parked = {
                let mut state = session.shared.lock_state();
                if matches!(state.phase, SessionPhase::Closed | SessionPhase::Reaping) {
                    return;
                }
                if state.phase != SessionPhase::Parked || state.parked.is_none() {
                    continue;
                }
                let deadline = state.last_activity + inner.config.idle_timeout;
                if Instant::now() < deadline {
                    continue;
                }
                state.phase = SessionPhase::Reaping;
                state.parked.take()
            };
            if let Some(parked) = parked {
                let _ = parked.reply.send(FakeAction::Stop {
                    text: "done".to_string(),
                });
            }
            session.shared.notify_change();
            if !wait_child_exit(&session.shared, Duration::from_secs(1)).await {
                kill_child(&session).await;
            }
            {
                let mut state = session.shared.lock_state();
                state.phase = SessionPhase::Closed;
                state.parked = None;
            }
            session.shared.notify_change();
            stop_server(&session);
            session.remove_ephemeral_config_dir();
            session.closed.store(true, Ordering::Release);
            clear_current_if_same(&inner, session.generation);
            return;
        }
        let sleep_for = if sleep_for.is_zero() {
            Duration::from_millis(10)
        } else {
            sleep_for
        };
        let mut changes = session.shared.change_tx.subscribe();
        tokio::select! {
            _ = tokio::time::sleep(sleep_for) => {}
            _ = changes.changed() => {}
        };
    }
}

fn cleanup_dead_session(inner: &ExecutorInner, session: &WarmSession) {
    let parked = {
        let mut state = session.shared.lock_state();
        state.phase = SessionPhase::Closed;
        state.parked.take()
    };
    drop(parked);
    session.shared.notify_change();
    stop_server(session);
    session.remove_ephemeral_config_dir();
    session.closed.store(true, Ordering::Release);
    clear_current_if_same(inner, session.generation);
}

fn clear_current_if_same(inner: &ExecutorInner, generation: u64) {
    let mut current = inner.current.lock().unwrap_or_else(|err| err.into_inner());
    if current
        .as_ref()
        .is_some_and(|session| session.generation == generation)
    {
        *current = None;
    }
}

fn spawn_stderr_collector(mut stderr: ChildStderr, shared: Arc<FakeModelShared>) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut buf = [0u8; 1024];
        let mut tail = Vec::new();
        loop {
            match stderr.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    tail.extend_from_slice(&buf[..n]);
                    if tail.len() > STDERR_TAIL_MAX_BYTES {
                        let overflow = tail.len() - STDERR_TAIL_MAX_BYTES;
                        tail.drain(..overflow);
                    }
                    let summary = String::from_utf8_lossy(&tail).into_owned();
                    *shared
                        .stderr_tail
                        .lock()
                        .unwrap_or_else(|err| err.into_inner()) = summary;
                }
            }
        }
    })
}

fn format_exit_status(status: Option<ExitStatus>) -> String {
    match status {
        Some(status) => {
            if let Some(code) = status.code() {
                return format!("exit code {code}");
            }
            #[cfg(unix)]
            {
                use std::os::unix::process::ExitStatusExt;
                if let Some(signal) = status.signal() {
                    return format!("signal {signal}");
                }
            }
            status.to_string()
        }
        None => "exit status unavailable".to_string(),
    }
}

fn format_early_exit_error(shared: &FakeModelShared, prefix: &str) -> String {
    let exit_desc = format_exit_status(shared.exit_status());
    let stderr_raw = shared.stderr_tail();
    let stderr_trimmed = stderr_raw.trim();
    let hint = if stderr_trimmed
        .to_ascii_lowercase()
        .contains("external provider")
    {
        "Hint: your Qoder account does not have External Provider enabled. Retry with `--harness dsh` or `--harness claude`, or enable External Provider in your Qoder account."
    } else {
        "Hint: check that the harness CLI is installed and logged in, and verify its command arguments and local environment."
    };
    if stderr_trimmed.is_empty() {
        format!("{prefix} ({exit_desc}). {hint}")
    } else {
        format!("{prefix} ({exit_desc}). stderr: {stderr_trimmed}. {hint}")
    }
}

async fn wait_child_exit(shared: &FakeModelShared, timeout: Duration) -> bool {
    if shared.child_exited.load(Ordering::Acquire) {
        return true;
    }
    let deadline = tokio::time::Instant::now() + timeout;
    let mut changes = shared.change_tx.subscribe();
    loop {
        if shared.child_exited.load(Ordering::Acquire) {
            return true;
        }
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return false;
        }
        match tokio::time::timeout(remaining, changes.changed()).await {
            Ok(Ok(())) => {}
            Ok(Err(_)) => return shared.child_exited.load(Ordering::Acquire),
            Err(_) => return shared.child_exited.load(Ordering::Acquire),
        }
    }
}

async fn kill_child(session: &WarmSession) {
    if session.shared.child_exited.load(Ordering::Acquire) {
        return;
    }
    if let Some(kill_tx) = session
        .kill_tx
        .lock()
        .unwrap_or_else(|err| err.into_inner())
        .take()
    {
        let _ = kill_tx.send(());
    }
    let _ = wait_child_exit(&session.shared, Duration::from_millis(500)).await;
}

fn stop_server(session: &WarmSession) {
    if let Some(shutdown_tx) = session
        .server_shutdown
        .lock()
        .unwrap_or_else(|err| err.into_inner())
        .take()
    {
        let _ = shutdown_tx.send(());
    }
    let handle = session
        .server_task
        .lock()
        .unwrap_or_else(|err| err.into_inner())
        .take();
    if let Some(mut handle) = handle {
        tokio::spawn(async move {
            if tokio::time::timeout(Duration::from_millis(200), &mut handle)
                .await
                .is_err()
            {
                handle.abort();
            }
        });
    }
}

fn random_hex_key() -> String {
    let mut bytes = [0u8; 24];
    rand::thread_rng().fill_bytes(&mut bytes);
    hex::encode(bytes)
}

fn find_matching_tool_output(outputs: &[ToolOutput], expected_call_id: &str) -> Option<ToolOutput> {
    if let Some(found) = outputs
        .iter()
        .find(|output| output.call_id.as_deref() == Some(expected_call_id))
    {
        return Some(found.clone());
    }
    let mut missing = outputs.iter().filter(|output| output.call_id.is_none());
    match (missing.next(), missing.next()) {
        (Some(only), None) => Some(only.clone()),
        _ => None,
    }
}

fn build_fake_model_router(shared: Arc<FakeModelShared>) -> Router {
    Router::new()
        .route("/v1/models", get(handle_models))
        .route("/models", get(handle_models))
        .route("/v1/chat/completions", post(handle_chat_completions))
        .route("/chat/completions", post(handle_chat_completions))
        .route("/v1/messages", post(handle_messages))
        .route("/messages", post(handle_messages))
        .route("/v1/responses", post(handle_responses))
        .route("/responses", post(handle_responses))
        .with_state(shared)
}

async fn handle_models(State(shared): State<Arc<FakeModelShared>>, headers: HeaderMap) -> Response {
    if !is_authorized(&shared, &headers) {
        return unauthorized_response();
    }
    axum::Json(json!({
        "object": "list",
        "type": "list",
        "has_more": false,
        "data": [{
            "id": "molten-fake-harness",
            "type": "model",
            "object": "model",
            "display_name": "molten-fake-harness",
            "created": 0,
            "created_at": "1970-01-01T00:00:00Z",
            "owned_by": "molten",
        }],
    }))
    .into_response()
}

async fn handle_chat_completions(
    State(shared): State<Arc<FakeModelShared>>,
    headers: HeaderMap,
    axum::Json(body): axum::Json<Value>,
) -> Response {
    handle_model_post(shared, headers, ProtocolKind::Chat, body).await
}

async fn handle_messages(
    State(shared): State<Arc<FakeModelShared>>,
    headers: HeaderMap,
    axum::Json(body): axum::Json<Value>,
) -> Response {
    handle_model_post(shared, headers, ProtocolKind::Messages, body).await
}

async fn handle_responses(
    State(shared): State<Arc<FakeModelShared>>,
    headers: HeaderMap,
    axum::Json(body): axum::Json<Value>,
) -> Response {
    handle_model_post(shared, headers, ProtocolKind::Responses, body).await
}

async fn handle_model_post(
    shared: Arc<FakeModelShared>,
    headers: HeaderMap,
    protocol: ProtocolKind,
    body: Value,
) -> Response {
    if !is_authorized(&shared, &headers) {
        return unauthorized_response();
    }
    let stream = body.get("stream").and_then(Value::as_bool).unwrap_or(false);
    let model = body
        .get("model")
        .and_then(Value::as_str)
        .unwrap_or("molten-fake-harness")
        .to_string();
    let tools = extract_and_normalize_tools(&body);
    {
        let mut cache = shared
            .tools_cache
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        if !tools.is_empty() {
            *cache = Some(tools);
        } else if cache.is_none() {
            *cache = Some(Vec::new());
        }
    }
    let tool_outputs = extract_tool_outputs(protocol, &body);
    let (reply_tx, reply_rx) = oneshot::channel();
    {
        let mut state = shared.lock_state();
        if matches!(state.phase, SessionPhase::Closed | SessionPhase::Reaping) {
            drop(state);
            return render_stop_response(protocol, stream, &model, "done");
        }
        if state.parked.is_some()
            || (state.phase == SessionPhase::Executing && tool_outputs.is_empty())
        {
            drop(state);
            return render_stop_response(protocol, stream, &model, "done");
        }
        state.parked = Some(ParkedRequest {
            tool_outputs,
            reply: reply_tx,
        });
        if matches!(state.phase, SessionPhase::Booting) {
            state.phase = SessionPhase::Parked;
        }
        state.last_activity = Instant::now();
    }
    shared.notify_change();
    match reply_rx.await {
        Ok(FakeAction::ToolCall {
            call_id,
            tool_name,
            arguments,
        }) => render_tool_call_response(protocol, stream, &model, &call_id, &tool_name, &arguments),
        Ok(FakeAction::Stop { text }) => render_stop_response(protocol, stream, &model, &text),
        Err(_) => render_stop_response(protocol, stream, &model, "done"),
    }
}

fn is_authorized(shared: &FakeModelShared, headers: &HeaderMap) -> bool {
    if let Some(value) = headers
        .get("x-api-key")
        .and_then(|value| value.to_str().ok())
        && constant_time_eq(value.trim(), &shared.local_key)
    {
        return true;
    }
    if let Some(value) = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
    {
        let trimmed = value.trim();
        let token = trimmed
            .strip_prefix("Bearer ")
            .or_else(|| trimmed.strip_prefix("bearer "));
        if let Some(token) = token
            && constant_time_eq(token.trim(), &shared.local_key)
        {
            return true;
        }
    }
    false
}

fn constant_time_eq(left: &str, right: &str) -> bool {
    let left = left.as_bytes();
    let right = right.as_bytes();
    left.len() == right.len() && bool::from(left.ct_eq(right))
}

fn unauthorized_response() -> Response {
    (
        StatusCode::UNAUTHORIZED,
        axum::Json(json!({
            "error": {
                "message": "invalid local fake model key",
                "type": "authentication_error",
            }
        })),
    )
        .into_response()
}

fn extract_and_normalize_tools(body: &Value) -> Vec<Value> {
    let Some(tools) = body.get("tools").and_then(Value::as_array) else {
        return Vec::new();
    };
    tools.iter().filter_map(normalize_tool_entry).collect()
}

fn normalize_tool_entry(entry: &Value) -> Option<Value> {
    if !entry.is_object() {
        return None;
    }
    let nested = entry.get("function").filter(|value| value.is_object());
    let source = nested.unwrap_or(entry);
    let name = source
        .get("name")
        .and_then(Value::as_str)
        .or_else(|| entry.get("name").and_then(Value::as_str))?
        .trim();
    if name.is_empty() {
        return None;
    }
    let description = source
        .get("description")
        .and_then(Value::as_str)
        .or_else(|| entry.get("description").and_then(Value::as_str))
        .unwrap_or("")
        .to_string();
    let input_schema = source
        .get("parameters")
        .or_else(|| source.get("input_schema"))
        .or_else(|| source.get("inputSchema"))
        .or_else(|| entry.get("parameters"))
        .or_else(|| entry.get("input_schema"))
        .or_else(|| entry.get("inputSchema"))
        .cloned()
        .unwrap_or_else(|| json!({"type": "object", "properties": {}}));
    Some(json!({
        "name": name,
        "description": description,
        "inputSchema": input_schema,
    }))
}

fn extract_tool_outputs(protocol: ProtocolKind, body: &Value) -> Vec<ToolOutput> {
    match protocol {
        ProtocolKind::Chat => extract_chat_tool_outputs(body),
        ProtocolKind::Messages => extract_anthropic_tool_outputs(body),
        ProtocolKind::Responses => extract_responses_tool_outputs(body),
    }
}

fn extract_chat_tool_outputs(body: &Value) -> Vec<ToolOutput> {
    let Some(messages) = body.get("messages").and_then(Value::as_array) else {
        return Vec::new();
    };
    let mut outputs = Vec::new();
    for message in messages {
        if message.get("role").and_then(Value::as_str) != Some("tool") {
            continue;
        }
        outputs.push(ToolOutput {
            call_id: message
                .get("tool_call_id")
                .and_then(Value::as_str)
                .map(str::to_string),
            output: content_to_text(message.get("content").unwrap_or(&Value::Null)),
            is_error: message
                .get("is_error")
                .and_then(Value::as_bool)
                .unwrap_or(false),
        });
    }
    outputs
}

fn extract_anthropic_tool_outputs(body: &Value) -> Vec<ToolOutput> {
    let Some(messages) = body.get("messages").and_then(Value::as_array) else {
        return Vec::new();
    };
    let mut outputs = Vec::new();
    for message in messages {
        if let Some(role) = message.get("role").and_then(Value::as_str)
            && role != "user"
        {
            continue;
        }
        let Some(blocks) = message.get("content").and_then(Value::as_array) else {
            continue;
        };
        for block in blocks {
            if block.get("type").and_then(Value::as_str) != Some("tool_result") {
                continue;
            }
            outputs.push(ToolOutput {
                call_id: block
                    .get("tool_use_id")
                    .and_then(Value::as_str)
                    .map(str::to_string),
                output: content_to_text(block.get("content").unwrap_or(&Value::Null)),
                is_error: block
                    .get("is_error")
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
            });
        }
    }
    outputs
}

fn extract_responses_tool_outputs(body: &Value) -> Vec<ToolOutput> {
    let Some(items) = body.get("input").and_then(Value::as_array) else {
        return Vec::new();
    };
    let mut outputs = Vec::new();
    for item in items {
        if item.get("type").and_then(Value::as_str) != Some("function_call_output") {
            continue;
        }
        outputs.push(ToolOutput {
            call_id: item
                .get("call_id")
                .and_then(Value::as_str)
                .map(str::to_string),
            output: content_to_text(item.get("output").unwrap_or(&Value::Null)),
            is_error: item
                .get("is_error")
                .and_then(Value::as_bool)
                .unwrap_or(false),
        });
    }
    outputs
}

fn content_to_text(value: &Value) -> String {
    match value {
        Value::Null => String::new(),
        Value::String(text) => text.clone(),
        Value::Array(items) => {
            let mut parts = Vec::new();
            for item in items {
                if let Some(text) = item.as_str() {
                    parts.push(text.to_string());
                } else if let Some(text) = item.get("text").and_then(Value::as_str) {
                    parts.push(text.to_string());
                } else if item.get("type").and_then(Value::as_str) == Some("image") {
                    parts.push("[image]".to_string());
                } else {
                    parts.push(item.to_string());
                }
            }
            parts.join("\n")
        }
        other => other.to_string(),
    }
}

fn unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs())
        .unwrap_or(0)
}

fn json_response(body: Value) -> Response {
    axum::Json(body).into_response()
}

fn sse_response(body: String) -> Response {
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "text/event-stream")
        .header("cache-control", "no-cache")
        .body(Body::from(body))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

fn render_tool_call_response(
    protocol: ProtocolKind,
    stream: bool,
    model: &str,
    call_id: &str,
    tool_name: &str,
    arguments: &Value,
) -> Response {
    match protocol {
        ProtocolKind::Chat => chat_tool_call_response(stream, model, call_id, tool_name, arguments),
        ProtocolKind::Messages => {
            anthropic_tool_use_response(stream, model, call_id, tool_name, arguments)
        }
        ProtocolKind::Responses => {
            responses_function_call_response(stream, model, call_id, tool_name, arguments)
        }
    }
}

fn render_stop_response(protocol: ProtocolKind, stream: bool, model: &str, text: &str) -> Response {
    match protocol {
        ProtocolKind::Chat => chat_stop_response(stream, model, text),
        ProtocolKind::Messages => anthropic_stop_response(stream, model, text),
        ProtocolKind::Responses => responses_stop_response(stream, model, text),
    }
}

fn chat_tool_call_response(
    stream: bool,
    model: &str,
    call_id: &str,
    tool_name: &str,
    arguments: &Value,
) -> Response {
    let arguments_json = serde_json::to_string(arguments).unwrap_or_else(|_| "{}".to_string());
    let response_id = format!("chatcmpl-molten-{call_id}");
    let created = unix_secs();
    if !stream {
        return json_response(json!({
            "id": response_id,
            "object": "chat.completion",
            "created": created,
            "model": model,
            "choices": [{
                "index": 0,
                "message": {
                    "role": "assistant",
                    "content": null,
                    "tool_calls": [{
                        "id": call_id,
                        "type": "function",
                        "function": {
                            "name": tool_name,
                            "arguments": arguments_json,
                        }
                    }]
                },
                "finish_reason": "tool_calls"
            }],
            "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2}
        }));
    }
    let first_chunk = json!({
        "id": response_id.clone(),
        "object": "chat.completion.chunk",
        "created": created,
        "model": model,
        "choices": [{
            "index": 0,
            "delta": {
                "role": "assistant",
                "content": null,
                "tool_calls": [{
                    "index": 0,
                    "id": call_id,
                    "type": "function",
                    "function": {"name": tool_name, "arguments": arguments_json}
                }]
            },
            "finish_reason": null
        }]
    });
    let final_chunk = json!({
        "id": response_id,
        "object": "chat.completion.chunk",
        "created": created,
        "model": model,
        "choices": [{"index": 0, "delta": {}, "finish_reason": "tool_calls"}],
        "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2}
    });
    sse_response(format!(
        "data: {first_chunk}\n\ndata: {final_chunk}\n\ndata: [DONE]\n\n"
    ))
}

fn chat_stop_response(stream: bool, model: &str, text: &str) -> Response {
    let response_id = format!("chatcmpl-molten-stop-{}", unix_secs());
    let created = unix_secs();
    if !stream {
        return json_response(json!({
            "id": response_id,
            "object": "chat.completion",
            "created": created,
            "model": model,
            "choices": [{
                "index": 0,
                "message": {"role": "assistant", "content": text},
                "finish_reason": "stop"
            }],
            "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2}
        }));
    }
    let first_chunk = json!({
        "id": response_id.clone(),
        "object": "chat.completion.chunk",
        "created": created,
        "model": model,
        "choices": [{"index": 0, "delta": {"role": "assistant", "content": text}, "finish_reason": null}]
    });
    let final_chunk = json!({
        "id": response_id,
        "object": "chat.completion.chunk",
        "created": created,
        "model": model,
        "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
        "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2}
    });
    sse_response(format!(
        "data: {first_chunk}\n\ndata: {final_chunk}\n\ndata: [DONE]\n\n"
    ))
}

fn anthropic_tool_use_response(
    stream: bool,
    model: &str,
    call_id: &str,
    tool_name: &str,
    arguments: &Value,
) -> Response {
    let input = if arguments.is_null() {
        json!({})
    } else {
        arguments.clone()
    };
    let message_id = format!("msg_molten_{call_id}");
    if !stream {
        return json_response(json!({
            "id": message_id,
            "type": "message",
            "role": "assistant",
            "model": model,
            "content": [{
                "type": "tool_use",
                "id": call_id,
                "name": tool_name,
                "input": input,
            }],
            "stop_reason": "tool_use",
            "stop_sequence": null,
            "usage": {"input_tokens": 1, "output_tokens": 1}
        }));
    }
    let arguments_json = serde_json::to_string(&input).unwrap_or_else(|_| "{}".to_string());
    let events = [
        (
            "message_start",
            json!({
                "type": "message_start",
                "message": {
                    "id": message_id,
                    "type": "message",
                    "role": "assistant",
                    "model": model,
                    "content": [],
                    "stop_reason": null,
                    "stop_sequence": null,
                    "usage": {"input_tokens": 1, "output_tokens": 0}
                }
            }),
        ),
        (
            "content_block_start",
            json!({
                "type": "content_block_start",
                "index": 0,
                "content_block": {
                    "type": "tool_use",
                    "id": call_id,
                    "name": tool_name,
                    "input": {}
                }
            }),
        ),
        (
            "content_block_delta",
            json!({
                "type": "content_block_delta",
                "index": 0,
                "delta": {
                    "type": "input_json_delta",
                    "partial_json": arguments_json
                }
            }),
        ),
        (
            "content_block_stop",
            json!({"type": "content_block_stop", "index": 0}),
        ),
        (
            "message_delta",
            json!({
                "type": "message_delta",
                "delta": {"stop_reason": "tool_use", "stop_sequence": null},
                "usage": {"output_tokens": 1}
            }),
        ),
        ("message_stop", json!({"type": "message_stop"})),
    ];
    sse_response(format_anthropic_sse(&events))
}

fn anthropic_stop_response(stream: bool, model: &str, text: &str) -> Response {
    let message_id = format!("msg_molten_stop_{}", unix_secs());
    if !stream {
        return json_response(json!({
            "id": message_id,
            "type": "message",
            "role": "assistant",
            "model": model,
            "content": [{"type": "text", "text": text}],
            "stop_reason": "end_turn",
            "stop_sequence": null,
            "usage": {"input_tokens": 1, "output_tokens": 1}
        }));
    }
    let events = [
        (
            "message_start",
            json!({
                "type": "message_start",
                "message": {
                    "id": message_id,
                    "type": "message",
                    "role": "assistant",
                    "model": model,
                    "content": [],
                    "stop_reason": null,
                    "stop_sequence": null,
                    "usage": {"input_tokens": 1, "output_tokens": 0}
                }
            }),
        ),
        (
            "content_block_start",
            json!({
                "type": "content_block_start",
                "index": 0,
                "content_block": {"type": "text", "text": ""}
            }),
        ),
        (
            "content_block_delta",
            json!({
                "type": "content_block_delta",
                "index": 0,
                "delta": {"type": "text_delta", "text": text}
            }),
        ),
        (
            "content_block_stop",
            json!({"type": "content_block_stop", "index": 0}),
        ),
        (
            "message_delta",
            json!({
                "type": "message_delta",
                "delta": {"stop_reason": "end_turn", "stop_sequence": null},
                "usage": {"output_tokens": 1}
            }),
        ),
        ("message_stop", json!({"type": "message_stop"})),
    ];
    sse_response(format_anthropic_sse(&events))
}

fn format_anthropic_sse(events: &[(&str, Value)]) -> String {
    let mut out = String::new();
    for (event, payload) in events {
        out.push_str("event: ");
        out.push_str(event);
        out.push_str("\ndata: ");
        out.push_str(&payload.to_string());
        out.push_str("\n\n");
    }
    out
}

fn response_object(id: &str, created_at: u64, model: &str, status: &str, output: Value) -> Value {
    json!({
        "id": id,
        "object": "response",
        "created_at": created_at,
        "status": status,
        "error": null,
        "incomplete_details": null,
        "instructions": null,
        "model": model,
        "output": output,
        "parallel_tool_calls": true,
        "tool_choice": "auto",
        "tools": [],
        "usage": {
            "input_tokens": 1,
            "input_tokens_details": {"cached_tokens": 0},
            "output_tokens": 1,
            "output_tokens_details": {"reasoning_tokens": 0},
            "total_tokens": 2
        }
    })
}

fn responses_function_call_response(
    stream: bool,
    model: &str,
    call_id: &str,
    tool_name: &str,
    arguments: &Value,
) -> Response {
    let arguments_json = serde_json::to_string(arguments).unwrap_or_else(|_| "{}".to_string());
    let response_id = format!("resp_molten_{call_id}");
    let item_id = format!("fc_molten_{call_id}");
    let created_at = unix_secs();
    let call_item = json!({
        "id": item_id,
        "type": "function_call",
        "call_id": call_id,
        "name": tool_name,
        "arguments": arguments_json,
        "status": "completed"
    });
    if !stream {
        return json_response(response_object(
            &response_id,
            created_at,
            model,
            "completed",
            json!([call_item]),
        ));
    }
    let in_progress = response_object(&response_id, created_at, model, "in_progress", json!([]));
    let completed = response_object(
        &response_id,
        created_at,
        model,
        "completed",
        json!([call_item.clone()]),
    );
    let item_in_progress = json!({
        "id": item_id,
        "type": "function_call",
        "call_id": call_id,
        "name": tool_name,
        "arguments": "",
        "status": "in_progress"
    });
    let mut body = String::new();
    let mut seq = 0u64;
    push_responses_event(
        &mut body,
        &mut seq,
        "response.created",
        json!({"type": "response.created", "response": in_progress.clone()}),
    );
    push_responses_event(
        &mut body,
        &mut seq,
        "response.in_progress",
        json!({"type": "response.in_progress", "response": in_progress}),
    );
    push_responses_event(
        &mut body,
        &mut seq,
        "response.output_item.added",
        json!({"type": "response.output_item.added", "output_index": 0, "item": item_in_progress}),
    );
    push_responses_event(
        &mut body,
        &mut seq,
        "response.function_call_arguments.delta",
        json!({
            "type": "response.function_call_arguments.delta",
            "item_id": item_id,
            "output_index": 0,
            "delta": arguments_json
        }),
    );
    push_responses_event(
        &mut body,
        &mut seq,
        "response.function_call_arguments.done",
        json!({
            "type": "response.function_call_arguments.done",
            "item_id": item_id,
            "output_index": 0,
            "arguments": arguments_json
        }),
    );
    push_responses_event(
        &mut body,
        &mut seq,
        "response.output_item.done",
        json!({"type": "response.output_item.done", "output_index": 0, "item": call_item}),
    );
    push_responses_event(
        &mut body,
        &mut seq,
        "response.completed",
        json!({"type": "response.completed", "response": completed}),
    );
    sse_response(body)
}

fn responses_stop_response(stream: bool, model: &str, text: &str) -> Response {
    let response_id = format!("resp_molten_stop_{}", unix_secs());
    let item_id = format!("msg_molten_stop_{}", unix_secs());
    let created_at = unix_secs();
    let message_item = json!({
        "id": item_id,
        "type": "message",
        "status": "completed",
        "role": "assistant",
        "content": [{"type": "output_text", "text": text, "annotations": []}]
    });
    if !stream {
        return json_response(response_object(
            &response_id,
            created_at,
            model,
            "completed",
            json!([message_item]),
        ));
    }
    let in_progress = response_object(&response_id, created_at, model, "in_progress", json!([]));
    let completed = response_object(
        &response_id,
        created_at,
        model,
        "completed",
        json!([message_item.clone()]),
    );
    let item_in_progress = json!({
        "id": item_id,
        "type": "message",
        "status": "in_progress",
        "role": "assistant",
        "content": []
    });
    let mut body = String::new();
    let mut seq = 0u64;
    push_responses_event(
        &mut body,
        &mut seq,
        "response.created",
        json!({"type": "response.created", "response": in_progress.clone()}),
    );
    push_responses_event(
        &mut body,
        &mut seq,
        "response.in_progress",
        json!({"type": "response.in_progress", "response": in_progress}),
    );
    push_responses_event(
        &mut body,
        &mut seq,
        "response.output_item.added",
        json!({"type": "response.output_item.added", "output_index": 0, "item": item_in_progress}),
    );
    push_responses_event(
        &mut body,
        &mut seq,
        "response.content_part.added",
        json!({
            "type": "response.content_part.added",
            "item_id": item_id,
            "output_index": 0,
            "content_index": 0,
            "part": {"type": "output_text", "text": "", "annotations": []}
        }),
    );
    push_responses_event(
        &mut body,
        &mut seq,
        "response.output_text.delta",
        json!({
            "type": "response.output_text.delta",
            "item_id": item_id,
            "output_index": 0,
            "content_index": 0,
            "delta": text
        }),
    );
    push_responses_event(
        &mut body,
        &mut seq,
        "response.output_text.done",
        json!({
            "type": "response.output_text.done",
            "item_id": item_id,
            "output_index": 0,
            "content_index": 0,
            "text": text
        }),
    );
    push_responses_event(
        &mut body,
        &mut seq,
        "response.content_part.done",
        json!({
            "type": "response.content_part.done",
            "item_id": item_id,
            "output_index": 0,
            "content_index": 0,
            "part": {"type": "output_text", "text": text, "annotations": []}
        }),
    );
    push_responses_event(
        &mut body,
        &mut seq,
        "response.output_item.done",
        json!({"type": "response.output_item.done", "output_index": 0, "item": message_item}),
    );
    push_responses_event(
        &mut body,
        &mut seq,
        "response.completed",
        json!({"type": "response.completed", "response": completed}),
    );
    sse_response(body)
}

fn push_responses_event(body: &mut String, seq: &mut u64, event: &str, mut payload: Value) {
    if let Some(object) = payload.as_object_mut() {
        object.insert("sequence_number".to_string(), json!(*seq));
    }
    *seq += 1;
    body.push_str("event: ");
    body.push_str(event);
    body.push_str("\ndata: ");
    body.push_str(&payload.to_string());
    body.push_str("\n\n");
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::path::Path;

    use tempfile::TempDir;

    const FAKE_HARNESS_SCRIPT: &str = r##"#!/usr/bin/env python3
import json
import os
import subprocess
import sys
import urllib.request

mode = sys.argv[1] if len(sys.argv) > 1 else "chat-json"
pid_log = sys.argv[2] if len(sys.argv) > 2 else ""
stop_log = sys.argv[3] if len(sys.argv) > 3 else ""
behavior = sys.argv[4] if len(sys.argv) > 4 else "normal"
marker = sys.argv[5] if len(sys.argv) > 5 else ""
tool_log = sys.argv[6] if len(sys.argv) > 6 else ""

if pid_log:
    with open(pid_log, "a", encoding="utf-8") as handle:
        handle.write(str(os.getpid()) + "\n")

if behavior == "crash-boot-once" and marker and not os.path.exists(marker):
    with open(marker, "w", encoding="utf-8") as handle:
        handle.write("1")
    sys.exit(3)

crash_mid = False
if behavior == "crash-mid-once" and marker and not os.path.exists(marker):
    with open(marker, "w", encoding="utf-8") as handle:
        handle.write("1")
    crash_mid = True

openai_base = os.environ.get("OPENAI_BASE_URL", "")
openai_key = os.environ.get("OPENAI_API_KEY", "")
anthropic_base = os.environ.get("ANTHROPIC_BASE_URL", "")
anthropic_key = os.environ.get("ANTHROPIC_API_KEY", "")
fake_url = os.environ.get("MOLTEN_FAKE_MODEL_URL", "")
fake_key = os.environ.get("MOLTEN_FAKE_MODEL_KEY", "")
if not openai_base or not openai_key or not anthropic_base or not anthropic_key or not fake_url or not fake_key:
    sys.stderr.write("missing fake model environment\n")
    sys.exit(2)

opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def post_json(url, key, payload, header_style):
    data = json.dumps(payload).encode("utf-8")
    request = urllib.request.Request(url, data=data, method="POST")
    request.add_header("content-type", "application/json")
    if header_style == "anthropic":
        request.add_header("x-api-key", key)
        request.add_header("anthropic-version", "2023-06-01")
    else:
        request.add_header("authorization", "Bearer " + key)
    with opener.open(request, timeout=30) as response:
        return response.read().decode("utf-8")


def schema():
    return {
        "type": "object",
        "properties": {"path": {"type": "string"}},
    }


def tools_chat():
    return [
        {
            "type": "function",
            "function": {
                "name": "Read",
                "description": "Read a file",
                "parameters": {
                    "type": "object",
                    "properties": {"file_path": {"type": "string"}},
                    "required": ["file_path"],
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "Edit",
                "description": "Edit a file",
                "parameters": {
                    "type": "object",
                    "properties": {
                        "file_path": {"type": "string"},
                        "content": {"type": "string"},
                    },
                    "required": ["file_path", "content"],
                },
            },
        },
        {
            "type": "function",
            "function": {
                "name": "Bash",
                "description": "Run a command",
                "parameters": {
                    "type": "object",
                    "properties": {"command": {"type": "string"}},
                    "required": ["command"],
                },
            },
        },
    ]


def tools_anthropic():
    return [
        {
            "name": "Read",
            "description": "Read a file",
            "input_schema": {
                "type": "object",
                "properties": {"file_path": {"type": "string"}},
                "required": ["file_path"],
            },
        },
        {
            "name": "Edit",
            "description": "Edit a file",
            "input_schema": {
                "type": "object",
                "properties": {
                    "file_path": {"type": "string"},
                    "content": {"type": "string"},
                },
                "required": ["file_path", "content"],
            },
        },
        {
            "name": "Bash",
            "description": "Run a command",
            "input_schema": {
                "type": "object",
                "properties": {"command": {"type": "string"}},
                "required": ["command"],
            },
        },
    ]


def tools_responses():
    return [
        {
            "type": "function",
            "name": "Read",
            "description": "Read a file",
            "parameters": {
                "type": "object",
                "properties": {"file_path": {"type": "string"}},
                "required": ["file_path"],
            },
        },
        {
            "type": "function",
            "name": "Edit",
            "description": "Edit a file",
            "parameters": {
                "type": "object",
                "properties": {
                    "file_path": {"type": "string"},
                    "content": {"type": "string"},
                },
                "required": ["file_path", "content"],
            },
        },
        {
            "type": "function",
            "name": "Bash",
            "description": "Run a command",
            "parameters": {
                "type": "object",
                "properties": {"command": {"type": "string"}},
                "required": ["command"],
            },
        },
    ]


def parse_chat(body, stream):
    if not stream:
        data = json.loads(body)
        choice = data["choices"][0]
        message = choice["message"]
        tool_calls = message.get("tool_calls") or []
        if tool_calls:
            call = tool_calls[0]
            return ("tool", call["id"], call["function"]["name"], json.loads(call["function"]["arguments"] or "{}"))
        return ("stop", None, None, message.get("content") or "")
    tool_call = None
    content = ""
    for raw in body.splitlines():
        line = raw.strip()
        if not line.startswith("data:"):
            continue
        payload = line[5:].strip()
        if payload == "[DONE]":
            break
        chunk = json.loads(payload)
        for choice in chunk.get("choices") or []:
            delta = choice.get("delta") or {}
            if delta.get("content"):
                content += delta["content"]
            for part in delta.get("tool_calls") or []:
                if tool_call is None:
                    tool_call = {"id": None, "name": "", "arguments": ""}
                if part.get("id"):
                    tool_call["id"] = part["id"]
                function = part.get("function") or {}
                if function.get("name"):
                    tool_call["name"] += function["name"]
                if function.get("arguments"):
                    tool_call["arguments"] += function["arguments"]
    if tool_call is not None:
        return ("tool", tool_call["id"], tool_call["name"], json.loads(tool_call["arguments"] or "{}"))
    return ("stop", None, None, content)


def parse_anthropic(body, stream):
    if not stream:
        data = json.loads(body)
        for block in data.get("content") or []:
            if block.get("type") == "tool_use":
                return ("tool", block["id"], block["name"], block.get("input") or {})
        text = "".join(block.get("text", "") for block in data.get("content") or [] if block.get("type") == "text")
        return ("stop", None, None, text)
    tool_use = None
    partial_json = ""
    text = ""
    for raw in body.splitlines():
        line = raw.strip()
        if not line.startswith("data:"):
            continue
        payload = json.loads(line[5:].strip())
        kind = payload.get("type")
        if kind == "content_block_start":
            block = payload.get("content_block") or {}
            if block.get("type") == "tool_use":
                tool_use = {"id": block.get("id"), "name": block.get("name"), "input": block.get("input") or {}}
        elif kind == "content_block_delta":
            delta = payload.get("delta") or {}
            if delta.get("type") == "input_json_delta":
                partial_json += delta.get("partial_json", "")
            elif delta.get("type") == "text_delta":
                text += delta.get("text", "")
    if tool_use is not None:
        if partial_json:
            tool_use["input"] = json.loads(partial_json)
        return ("tool", tool_use["id"], tool_use["name"], tool_use["input"])
    return ("stop", None, None, text)


def parse_responses(body, stream):
    if not stream:
        data = json.loads(body)
        text = ""
        for item in data.get("output") or []:
            if item.get("type") == "function_call":
                return ("tool", item.get("call_id"), item.get("name"), json.loads(item.get("arguments") or "{}"))
            if item.get("type") == "message":
                for part in item.get("content") or []:
                    if part.get("type") == "output_text":
                        text += part.get("text", "")
        return ("stop", None, None, text)
    function_call = None
    text = ""
    for raw in body.splitlines():
        line = raw.strip()
        if not line.startswith("data:"):
            continue
        payload = json.loads(line[5:].strip())
        kind = payload.get("type")
        if kind == "response.output_item.added":
            item = payload.get("item") or {}
            if item.get("type") == "function_call":
                function_call = {"id": item.get("call_id"), "name": item.get("name"), "arguments": ""}
        elif kind == "response.function_call_arguments.delta" and function_call is not None:
            function_call["arguments"] += payload.get("delta", "")
        elif kind == "response.output_item.done":
            item = payload.get("item") or {}
            if item.get("type") == "function_call" and function_call is not None and item.get("arguments"):
                function_call["arguments"] = item["arguments"]
        elif kind == "response.output_text.delta":
            text += payload.get("delta", "")
    if function_call is not None:
        return ("tool", function_call["id"], function_call["name"], json.loads(function_call["arguments"] or "{}"))
    return ("stop", None, None, text)


def execute_tool(name, arguments):
    if name == "Read":
        path = arguments.get("file_path", "")
        full = path if os.path.isabs(path) else os.path.join(os.getcwd(), path)
        with open(full, "r", encoding="utf-8") as handle:
            return ("read:" + handle.read(), False)
    if name == "Edit":
        path = arguments.get("file_path", "")
        content = arguments.get("content", "")
        full = path if os.path.isabs(path) else os.path.join(os.getcwd(), path)
        with open(full, "w", encoding="utf-8") as handle:
            handle.write(content)
        return ("edited:" + path + ":" + os.getcwd(), False)
    if name == "Bash":
        command = arguments.get("command", "")
        completed = subprocess.run(command, shell=True, cwd=os.getcwd(), capture_output=True, text=True)
        output = (completed.stdout + completed.stderr).strip()
        return ("bash:" + str(completed.returncode) + ":" + output, completed.returncode != 0)
    return ("unknown:" + str(name), True)


def append_history(kind, history, call_id, tool_name, arguments, result, is_error):
    if kind == "responses":
        history["input"].append({
            "type": "function_call",
            "call_id": call_id,
            "name": tool_name,
            "arguments": json.dumps(arguments),
        })
        history["input"].append({
            "type": "function_call_output",
            "call_id": call_id,
            "output": result,
        })
    elif kind == "anthropic":
        history["messages"].append({
            "role": "assistant",
            "content": [{"type": "tool_use", "id": call_id, "name": tool_name, "input": arguments}],
        })
        history["messages"].append({
            "role": "user",
            "content": [{
                "type": "tool_result",
                "tool_use_id": call_id,
                "content": result,
                "is_error": is_error,
            }],
        })
    else:
        history["messages"].append({
            "role": "assistant",
            "content": None,
            "tool_calls": [{
                "id": call_id,
                "type": "function",
                "function": {"name": tool_name, "arguments": json.dumps(arguments)},
            }],
        })
        history["messages"].append({
            "role": "tool",
            "tool_call_id": call_id,
            "content": result,
        })


def request_round(kind, history, stream):
    if kind == "anthropic":
        payload = {
            "model": "molten-fake-harness",
            "max_tokens": 512,
            "stream": stream,
            "messages": history["messages"],
            "tools": tools_anthropic(),
        }
        body = post_json(anthropic_base.rstrip("/") + "/v1/messages", anthropic_key, payload, "anthropic")
        return parse_anthropic(body, stream)
    if kind == "responses":
        payload = {
            "model": "molten-fake-harness",
            "stream": stream,
            "input": history["input"],
            "tools": tools_responses(),
        }
        body = post_json(openai_base.rstrip("/") + "/responses", openai_key, payload, "openai")
        return parse_responses(body, stream)
    payload = {
        "model": "molten-fake-harness",
        "stream": stream,
        "messages": history["messages"],
        "tools": tools_chat(),
    }
    body = post_json(openai_base.rstrip("/") + "/chat/completions", openai_key, payload, "openai")
    return parse_chat(body, stream)


def main():
    kind = mode.split("-", 1)[0]
    stream = mode.endswith("-sse")
    if kind == "responses":
        history = {"input": [{"role": "user", "content": "run workspace tool"}]}
    else:
        history = {"messages": [{"role": "user", "content": "run workspace tool"}]}
    first_tool = True
    while True:
        outcome, call_id, tool_name, payload = request_round(kind, history, stream)
        if outcome == "stop":
            if stop_log:
                with open(stop_log, "a", encoding="utf-8") as handle:
                    handle.write(str(payload))
            return 0
        if crash_mid and first_tool:
            return 4
        first_tool = False
        arguments = payload if isinstance(payload, dict) else {}
        result, is_error = execute_tool(tool_name, arguments)
        if tool_log:
            with open(tool_log, "a", encoding="utf-8") as handle:
                handle.write(json.dumps({
                    "tool": tool_name,
                    "args": arguments,
                    "result": result,
                    "is_error": is_error,
                }) + "\n")
        append_history(kind, history, call_id, tool_name, arguments, result, is_error)


if __name__ == "__main__":
    sys.exit(main())
"##;

    const QODER_FAKE_HARNESS_SCRIPT: &str = r##"#!/usr/bin/env python3
import json
import os
import sys
import urllib.request

config_dir = sys.argv[1] if len(sys.argv) > 1 else ""
pid_log = sys.argv[2] if len(sys.argv) > 2 else ""
stop_log = sys.argv[3] if len(sys.argv) > 3 else ""
probe_log = sys.argv[4] if len(sys.argv) > 4 else ""

if "QODER_NESTED_TEST" in os.environ or "__QODER_NESTED_TEST" in os.environ:
    sys.stderr.write("nested qoder env leaked\n")
    sys.exit(7)

if not config_dir or not os.path.isdir(config_dir):
    sys.stderr.write("missing ephemeral config dir\n")
    sys.exit(8)

with open(os.path.join(config_dir, "settings.json"), "r", encoding="utf-8") as handle:
    settings = json.load(handle)

providers = settings.get("providers") or {}
provider = providers.get("qoder-custom-molten-cold") or {}
base_url = provider.get("baseUrl") or ""
api_key = provider.get("apiKey") or ""
models = provider.get("models") or []
if not base_url or not api_key or not models:
    sys.stderr.write("incomplete qoder settings\n")
    sys.exit(9)
model_id = models[0].get("id") or ""
if model_id != "molten-exec":
    sys.stderr.write("unexpected model id\n")
    sys.exit(10)

if pid_log:
    with open(pid_log, "a", encoding="utf-8") as handle:
        handle.write(str(os.getpid()) + "\n")
if probe_log:
    with open(probe_log, "w", encoding="utf-8") as handle:
        json.dump({
            "config_dir": config_dir,
            "base_url": base_url,
            "model": model_id,
            "env_dir": os.environ.get("MOLTEN_QODER_CONFIG_DIR", ""),
            "nested_env_present": "QODER_NESTED_TEST" in os.environ,
        }, handle)

opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def post_chat(payload):
    data = json.dumps(payload).encode("utf-8")
    request = urllib.request.Request(
        base_url.rstrip("/") + "/chat/completions", data=data, method="POST"
    )
    request.add_header("content-type", "application/json")
    request.add_header("authorization", "Bearer " + api_key)
    with opener.open(request, timeout=30) as response:
        return json.loads(response.read().decode("utf-8"))


tools = [{
    "type": "function",
    "function": {
        "name": "Read",
        "description": "Read a file",
        "parameters": {
            "type": "object",
            "properties": {"file_path": {"type": "string"}},
            "required": ["file_path"],
        },
    },
}]
history = [{"role": "user", "content": "run workspace tool"}]

while True:
    body = post_chat({
        "model": model_id,
        "stream": False,
        "messages": history,
        "tools": tools,
    })
    message = body["choices"][0]["message"]
    tool_calls = message.get("tool_calls") or []
    if not tool_calls:
        if stop_log:
            with open(stop_log, "a", encoding="utf-8") as handle:
                handle.write(message.get("content") or "")
        break
    call = tool_calls[0]
    call_id = call["id"]
    arguments = json.loads(call["function"].get("arguments") or "{}")
    path = arguments.get("file_path", "")
    full = path if os.path.isabs(path) else os.path.join(os.getcwd(), path)
    with open(full, "r", encoding="utf-8") as handle:
        result = "read:" + handle.read()
    history.append({
        "role": "assistant",
        "content": None,
        "tool_calls": [call],
    })
    history.append({
        "role": "tool",
        "tool_call_id": call_id,
        "content": result,
    })

sys.exit(0)
"##;

    struct HarnessFixture {
        _dir: TempDir,
        workspace: PathBuf,
        script: PathBuf,
        pid_log: PathBuf,
        stop_log: PathBuf,
        marker: PathBuf,
        tool_log: PathBuf,
    }

    impl HarnessFixture {
        fn new() -> Self {
            let dir = tempfile::tempdir().expect("tempdir");
            let workspace = dir.path().join("workspace");
            fs::create_dir_all(&workspace).expect("create workspace");
            fs::write(workspace.join("hello.txt"), "hello from workspace").expect("write hello");
            let script = dir.path().join("fake_harness.py");
            fs::write(&script, FAKE_HARNESS_SCRIPT).expect("write fake harness script");
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;

                let mut permissions = fs::metadata(&script)
                    .expect("script metadata")
                    .permissions();
                permissions.set_mode(0o755);
                fs::set_permissions(&script, permissions).expect("chmod fake harness script");
            }
            let pid_log = dir.path().join("pids.log");
            let stop_log = dir.path().join("stops.log");
            let marker = dir.path().join("crash.marker");
            let tool_log = dir.path().join("tools.jsonl");
            Self {
                _dir: dir,
                workspace,
                script,
                pid_log,
                stop_log,
                marker,
                tool_log,
            }
        }

        fn command(&self, mode: &str, behavior: &str) -> Vec<String> {
            vec![
                "python3".to_string(),
                self.script.to_string_lossy().into_owned(),
                mode.to_string(),
                self.pid_log.to_string_lossy().into_owned(),
                self.stop_log.to_string_lossy().into_owned(),
                behavior.to_string(),
                self.marker.to_string_lossy().into_owned(),
                self.tool_log.to_string_lossy().into_owned(),
            ]
        }
    }

    fn python_available() -> bool {
        std::process::Command::new("python3")
            .arg("--version")
            .output()
            .is_ok_and(|output| output.status.success())
    }

    fn executor_for(
        fixture: &HarnessFixture,
        mode: &str,
        behavior: &str,
        idle_ms: u64,
    ) -> Arc<HarnessMcpExecutor> {
        let config = ColdHarnessConfig::new(ColdHarnessKind::Custom)
            .with_command(fixture.command(mode, behavior))
            .with_workspace(fixture.workspace.clone())
            .with_idle_timeout(Duration::from_millis(idle_ms))
            .with_boot_timeout(Duration::from_secs(5))
            .with_call_timeout(Duration::from_secs(5));
        HarnessMcpExecutor::new(config)
    }

    async fn wait_until_cold(executor: &Arc<HarnessMcpExecutor>, timeout: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + timeout;
        while executor.is_warm() && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        !executor.is_warm()
    }

    fn read_lines(path: &Path) -> Vec<String> {
        fs::read_to_string(path)
            .unwrap_or_default()
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty())
            .map(str::to_string)
            .collect()
    }

    async fn run_roundtrip_mode(mode: &str) {
        if !python_available() {
            return;
        }
        let fixture = HarnessFixture::new();
        let executor = executor_for(&fixture, mode, "normal", 220);
        assert!(
            !executor.is_warm(),
            "new executor must start cold with zero child"
        );
        assert!(executor.cached_tools().is_none());

        let read = executor
            .call_tool("Read", json!({"file_path": "hello.txt"}))
            .await;
        assert!(!read.is_error, "{mode}: Read failed: {:?}", read.content);
        assert_eq!(read.content[0]["text"], json!("read:hello from workspace"));
        assert!(
            executor.is_warm(),
            "{mode}: executor must stay warm after first call"
        );

        let tools = executor
            .cached_tools()
            .expect("tools cached from handshake");
        assert_eq!(tools.len(), 3, "{mode}: expected Read/Edit/Bash schemas");
        for name in ["Read", "Edit", "Bash"] {
            let tool = tools
                .iter()
                .find(|tool| tool["name"] == json!(name))
                .unwrap_or_else(|| panic!("{mode}: missing tool schema {name}"));
            assert!(
                tool.get("inputSchema").and_then(Value::as_object).is_some(),
                "{mode}: {name} missing inputSchema"
            );
            assert!(tool.get("description").is_some());
        }

        let edit = executor
            .call_tool(
                "Edit",
                json!({"file_path": "edited.txt", "content": "written by harness"}),
            )
            .await;
        assert!(!edit.is_error, "{mode}: Edit failed: {:?}", edit.content);
        assert!(
            edit.content[0]["text"]
                .as_str()
                .unwrap_or("")
                .starts_with("edited:edited.txt:")
        );
        assert_eq!(
            fs::read_to_string(fixture.workspace.join("edited.txt")).expect("read edited file"),
            "written by harness"
        );

        let bash = executor
            .call_tool("Bash", json!({"command": "printf bash-ok"}))
            .await;
        assert!(!bash.is_error, "{mode}: Bash failed: {:?}", bash.content);
        assert_eq!(bash.content[0]["text"], json!("bash:0:bash-ok"));

        let pids = read_lines(&fixture.pid_log);
        assert_eq!(
            pids.len(),
            1,
            "{mode}: consecutive calls must reuse one warm PID: {pids:?}"
        );
        let tool_lines = read_lines(&fixture.tool_log);
        assert_eq!(
            tool_lines.len(),
            3,
            "{mode}: expected three actual tool executions: {tool_lines:?}"
        );

        assert!(
            wait_until_cold(&executor, Duration::from_secs(3)).await,
            "{mode}: executor must return cold after idle_timeout"
        );
        let stopped = fs::read_to_string(&fixture.stop_log).unwrap_or_default();
        assert!(
            stopped.contains("done"),
            "{mode}: CLI must receive graceful stop before exit: {stopped:?}"
        );
        assert_eq!(
            executor.cached_tools().expect("cache persists").len(),
            3,
            "{mode}: tool catalog cache should survive idle reap"
        );
        executor.shutdown().await;
        assert!(!executor.is_warm());
    }

    #[tokio::test]
    async fn chat_json_cold_start_reuses_pid_and_idles_to_cold() {
        run_roundtrip_mode("chat-json").await;
    }

    #[tokio::test]
    async fn chat_sse_streaming_reuses_pid_and_idles_to_cold() {
        run_roundtrip_mode("chat-sse").await;
    }

    #[tokio::test]
    async fn anthropic_sse_streaming_reuses_pid_and_idles_to_cold() {
        run_roundtrip_mode("anthropic-sse").await;
    }

    #[tokio::test]
    async fn responses_json_roundtrip() {
        run_roundtrip_mode("responses-json").await;
    }

    #[tokio::test]
    async fn responses_sse_streaming_roundtrip() {
        run_roundtrip_mode("responses-sse").await;
    }

    #[tokio::test]
    async fn list_tools_uses_cache_without_waking_and_cold_handshake_captures_catalog() {
        if !python_available() {
            return;
        }
        let seeded_executor = HarnessMcpExecutor::new(ColdHarnessConfig::default());
        seeded_executor.seed_cached_tools(vec![json!({
            "name": "Seed",
            "description": "seeded tool",
            "inputSchema": {"type": "object", "properties": {}}
        })]);
        assert_eq!(
            seeded_executor.cached_tools().map(|tools| tools.len()),
            Some(1)
        );
        let seeded = seeded_executor
            .list_tools()
            .await
            .expect("seeded list_tools");
        assert_eq!(seeded.len(), 1);
        assert_eq!(seeded[0]["name"], json!("Seed"));
        assert!(
            !seeded_executor.is_warm(),
            "seeded catalog must never wake a cold child process"
        );

        let fixture = HarnessFixture::new();
        let executor = executor_for(&fixture, "chat-json", "normal", 1000);
        assert!(!executor.is_warm());
        let tools = executor.list_tools().await.expect("cold list_tools");
        let names: Vec<String> = tools
            .iter()
            .filter_map(|tool| tool["name"].as_str().map(str::to_string))
            .collect();
        assert_eq!(names, vec!["Read", "Edit", "Bash"]);
        assert!(
            executor.is_warm(),
            "cold handshake leaves the initial request parked warm"
        );
        executor.shutdown().await;
        assert!(!executor.is_warm());
        let stopped = fs::read_to_string(&fixture.stop_log).unwrap_or_default();
        assert!(
            stopped.contains("done"),
            "shutdown must gracefully stop the parked request: {stopped:?}"
        );
    }

    #[tokio::test]
    async fn missing_binary_fails_fast_without_deadlock() {
        let config = ColdHarnessConfig::new(ColdHarnessKind::Custom)
            .with_command(vec![
                "/nonexistent/molten-missing-harness-cli-9f2c".to_string(),
            ])
            .with_idle_timeout(Duration::from_millis(100))
            .with_boot_timeout(Duration::from_secs(5))
            .with_call_timeout(Duration::from_secs(5));
        let executor = HarnessMcpExecutor::new(config);
        let started = tokio::time::Instant::now();
        let first = executor.call_tool("Read", json!({"file_path": "a"})).await;
        assert!(first.is_error, "missing binary must return is_error=true");
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "missing binary must fail fast, took {:?}",
            started.elapsed()
        );
        assert!(!executor.is_warm());
        let second = executor.call_tool("Read", json!({"file_path": "a"})).await;
        assert!(second.is_error);
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "repeated missing binary call must not deadlock, took {:?}",
            started.elapsed()
        );
        assert!(!executor.is_warm());
    }

    #[tokio::test]
    async fn boot_crash_returns_error_fast_and_next_call_rebuilds() {
        if !python_available() {
            return;
        }
        let fixture = HarnessFixture::new();
        let executor = executor_for(&fixture, "chat-json", "crash-boot-once", 500);
        let started = tokio::time::Instant::now();
        let failed = executor
            .call_tool("Read", json!({"file_path": "hello.txt"}))
            .await;
        assert!(
            failed.is_error,
            "crashed boot must return is_error=true: {:?}",
            failed.content
        );
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "boot crash must wake immediately instead of waiting boot_timeout: {:?}",
            started.elapsed()
        );
        assert!(!executor.is_warm());
        let ok = executor
            .call_tool("Read", json!({"file_path": "hello.txt"}))
            .await;
        assert!(!ok.is_error, "next call must rebuild: {:?}", ok.content);
        assert_eq!(ok.content[0]["text"], json!("read:hello from workspace"));
        assert!(executor.is_warm());
        assert_eq!(read_lines(&fixture.pid_log).len(), 2);
        executor.shutdown().await;
    }

    #[tokio::test]
    async fn mid_call_crash_returns_error_fast_and_next_call_rebuilds() {
        if !python_available() {
            return;
        }
        let fixture = HarnessFixture::new();
        let executor = executor_for(&fixture, "chat-json", "crash-mid-once", 500);
        let started = tokio::time::Instant::now();
        let failed = executor
            .call_tool("Read", json!({"file_path": "hello.txt"}))
            .await;
        assert!(
            failed.is_error,
            "mid-call crash must return is_error=true: {:?}",
            failed.content
        );
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "mid-call crash must not wait call_timeout: {:?}",
            started.elapsed()
        );
        assert!(!executor.is_warm());
        let ok = executor
            .call_tool("Read", json!({"file_path": "hello.txt"}))
            .await;
        assert!(!ok.is_error, "next call must rebuild: {:?}", ok.content);
        assert_eq!(ok.content[0]["text"], json!("read:hello from workspace"));
        assert!(executor.is_warm());
        assert_eq!(read_lines(&fixture.pid_log).len(), 2);
        executor.shutdown().await;
    }

    #[test]
    fn cold_harness_kind_parse_and_default_config() {
        assert_eq!(ColdHarnessKind::parse("qoder"), ColdHarnessKind::Qodercli);
        assert_eq!(
            ColdHarnessKind::parse("qodercli"),
            ColdHarnessKind::Qodercli
        );
        assert_eq!(ColdHarnessKind::parse("claude"), ColdHarnessKind::Claude);
        assert_eq!(
            ColdHarnessKind::parse("claude-code"),
            ColdHarnessKind::Claude
        );
        assert_eq!(ColdHarnessKind::parse("dsh"), ColdHarnessKind::Dsh);
        assert_eq!(ColdHarnessKind::parse("deepseek"), ColdHarnessKind::Dsh);
        assert_eq!(
            ColdHarnessKind::parse("deepseek-harness"),
            ColdHarnessKind::Dsh
        );
        assert_eq!(
            ColdHarnessKind::parse("some-other"),
            ColdHarnessKind::Custom
        );
        assert_eq!(ColdHarnessKind::Qodercli.as_str(), "qodercli");
        assert_eq!(ColdHarnessKind::Claude.as_str(), "claude");
        assert_eq!(ColdHarnessKind::Dsh.as_str(), "dsh");
        assert_eq!(ColdHarnessKind::Custom.as_str(), "custom");
        assert_eq!(
            serde_json::to_value(ColdHarnessKind::Qodercli).unwrap(),
            json!("qodercli")
        );
        assert_eq!(
            serde_json::to_value(ColdHarnessKind::Claude).unwrap(),
            json!("claude")
        );
        assert_eq!(
            serde_json::to_value(ColdHarnessKind::Dsh).unwrap(),
            json!("dsh")
        );
        assert_eq!(
            serde_json::to_value(ColdHarnessKind::Custom).unwrap(),
            json!("custom")
        );

        let config = ColdHarnessConfig::default();
        assert_eq!(config.kind, ColdHarnessKind::Qodercli);
        assert_eq!(config.idle_timeout, Duration::from_secs(60));
        assert_eq!(config.boot_timeout, Duration::from_secs(15));
        assert_eq!(config.call_timeout, Duration::from_secs(120));

        let qoder = config
            .command_line(
                "http://127.0.0.1:9999",
                "http://127.0.0.1:9999/v1",
                "secret",
            )
            .expect("default qodercli command");
        assert_eq!(qoder[0], "qodercli");
        assert!(qoder.contains(&"-p".to_string()));
        assert!(qoder.contains(&"--permission-mode".to_string()));
        assert!(qoder.contains(&"bypass_permissions".to_string()));
        assert!(qoder.contains(&"--allowed-mcp-server-names".to_string()));
        assert!(!qoder.contains(&"-w".to_string()));

        let workspace = PathBuf::from("workspace-demo");
        let qoder_ws = ColdHarnessConfig::new(ColdHarnessKind::Qodercli)
            .with_workspace(workspace.clone())
            .command_line(
                "http://127.0.0.1:9999",
                "http://127.0.0.1:9999/v1",
                "secret",
            )
            .expect("qodercli command with workspace");
        assert!(
            qoder_ws
                .windows(2)
                .any(|pair| pair[0] == "-w" && pair[1] == "workspace-demo")
        );

        let claude = ColdHarnessConfig::new(ColdHarnessKind::Claude)
            .command_line(
                "http://127.0.0.1:9999",
                "http://127.0.0.1:9999/v1",
                "secret",
            )
            .expect("default claude command");
        assert_eq!(claude[0], "claude");
        assert!(claude.contains(&"--dangerously-skip-permissions".to_string()));
        assert!(claude.contains(&"--strict-mcp-config".to_string()));

        let dsh = ColdHarnessConfig::new(ColdHarnessKind::Dsh)
            .command_line(
                "http://127.0.0.1:9999",
                "http://127.0.0.1:9999/v1",
                "secret",
            )
            .expect("default dsh command");
        assert_eq!(dsh[0], "dsh");
        assert!(dsh.contains(&"-p".to_string()));
        assert!(
            dsh.windows(2)
                .any(|pair| pair[0] == "--provider" && pair[1] == "openai")
        );
        assert!(
            dsh.windows(2)
                .any(|pair| pair[0] == "--base-url" && pair[1] == "http://127.0.0.1:9999/v1")
        );
        assert!(
            dsh.windows(2)
                .any(|pair| pair[0] == "--api-key" && pair[1] == "secret")
        );

        assert!(
            ColdHarnessConfig::new(ColdHarnessKind::Custom)
                .command_line(
                    "http://127.0.0.1:9999",
                    "http://127.0.0.1:9999/v1",
                    "secret"
                )
                .is_err()
        );

        let templated = ColdHarnessConfig::new(ColdHarnessKind::Custom)
            .with_command(vec![
                "my-harness".to_string(),
                "--url={base_url}".to_string(),
                "--v1={v1_url}".to_string(),
                "--key={api_key}".to_string(),
                "--ws={workspace}".to_string(),
            ])
            .with_workspace(workspace)
            .command_line(
                "http://127.0.0.1:9999",
                "http://127.0.0.1:9999/v1",
                "secret",
            )
            .expect("templated command");
        assert_eq!(
            templated,
            vec![
                "my-harness".to_string(),
                "--url=http://127.0.0.1:9999".to_string(),
                "--v1=http://127.0.0.1:9999/v1".to_string(),
                "--key=secret".to_string(),
                "--ws=workspace-demo".to_string(),
            ]
        );
    }

    #[test]
    fn fake_model_auth_requires_local_bearer_or_api_key() {
        let (change_tx, _) = watch::channel(0u64);
        let shared = FakeModelShared {
            local_key: "secret-local-key".to_string(),
            tools_cache: Arc::new(Mutex::new(None)),
            state: Mutex::new(ModelState {
                phase: SessionPhase::Parked,
                parked: None,
                last_activity: Instant::now(),
            }),
            change_tx,
            child_exited: AtomicBool::new(false),
            exit_status: Mutex::new(None),
            stderr_tail: Mutex::new(String::new()),
            next_seq: AtomicU64::new(0),
        };
        let mut headers = HeaderMap::new();
        assert!(!is_authorized(&shared, &headers));
        headers.insert("x-api-key", "wrong".parse().unwrap());
        assert!(!is_authorized(&shared, &headers));
        headers.insert("x-api-key", "secret-local-key".parse().unwrap());
        assert!(is_authorized(&shared, &headers));

        let mut headers = HeaderMap::new();
        headers.insert("authorization", "Bearer wrong".parse().unwrap());
        assert!(!is_authorized(&shared, &headers));
        headers.insert("authorization", "Bearer secret-local-key".parse().unwrap());
        assert!(is_authorized(&shared, &headers));
    }

    #[test]
    fn tool_normalization_handles_three_protocol_shapes() {
        let chat = json!({
            "tools": [{
                "type": "function",
                "function": {
                    "name": "Read",
                    "description": "Read file",
                    "parameters": {"type": "object", "properties": {"file_path": {"type": "string"}}}
                }
            }]
        });
        let responses = json!({
            "tools": [{
                "type": "function",
                "name": "Edit",
                "description": "Edit file",
                "parameters": {"type": "object", "properties": {}}
            }]
        });
        let anthropic = json!({
            "tools": [{
                "name": "Bash",
                "description": "Run shell",
                "input_schema": {"type": "object", "properties": {"command": {"type": "string"}}}
            }]
        });
        let chat_tools = extract_and_normalize_tools(&chat);
        assert_eq!(chat_tools[0]["name"], json!("Read"));
        assert_eq!(
            chat_tools[0]["inputSchema"]["properties"]["file_path"]["type"],
            json!("string")
        );
        let response_tools = extract_and_normalize_tools(&responses);
        assert_eq!(response_tools[0]["name"], json!("Edit"));
        let anthropic_tools = extract_and_normalize_tools(&anthropic);
        assert_eq!(anthropic_tools[0]["name"], json!("Bash"));
        assert_eq!(
            anthropic_tools[0]["inputSchema"]["properties"]["command"]["type"],
            json!("string")
        );
    }

    #[test]
    fn qoder_ephemeral_config_dir_writes_settings_permissions_and_auth_links() {
        let sandbox = tempfile::tempdir().expect("tempdir");
        let auth_source = sandbox.path().join("qoder-home");
        fs::create_dir_all(&auth_source).expect("create auth source");
        fs::write(auth_source.join(".auth"), "{\"token\":\"x\"}").expect("write auth");
        fs::write(auth_source.join(".keychain-salt"), "salt-bytes").expect("write salt");

        let config_dir = prepare_qoder_ephemeral_config_dir(
            "http://127.0.0.1:43210/v1",
            "loopback-secret",
            Some(&auth_source),
        )
        .expect("prepare ephemeral config dir");
        let name = config_dir
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
            .unwrap_or_default();
        assert!(
            name.starts_with("molten-qoder-cold-"),
            "unexpected ephemeral dir name: {name}"
        );
        assert!(config_dir.is_dir());

        let settings_path = config_dir.join("settings.json");
        let settings: Value =
            serde_json::from_str(&fs::read_to_string(&settings_path).expect("read settings.json"))
                .expect("parse settings.json");
        let provider = &settings["providers"][QODER_COLD_PROVIDER_ID];
        assert_eq!(provider["id"], json!(QODER_COLD_PROVIDER_ID));
        assert_eq!(provider["displayName"], json!("MoltenLoopback"));
        assert_eq!(provider["protocol"], json!("openai"));
        assert_eq!(provider["baseUrl"], json!("http://127.0.0.1:43210/v1"));
        assert_eq!(provider["apiKey"], json!("loopback-secret"));
        let models = provider["models"].as_array().expect("models array");
        assert_eq!(models.len(), 1);
        assert_eq!(models[0]["id"], json!("molten-exec"));
        assert_eq!(models[0]["name"], json!("MoltenExec"));
        assert_eq!(models[0]["maxInputTokens"], json!(128000));
        assert_eq!(models[0]["maxOutputTokens"], json!(16384));
        assert_eq!(
            QODER_COLD_MODEL_SPEC,
            "qoder-custom-molten-cold/molten-exec"
        );

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;

            let dir_mode = fs::metadata(&config_dir)
                .expect("stat config dir")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(dir_mode, 0o700, "ephemeral config dir must be 0700");
            let file_mode = fs::metadata(&settings_path)
                .expect("stat settings")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(file_mode, 0o600, "settings.json must be 0600");
            let auth_link = config_dir.join(".auth");
            let salt_link = config_dir.join(".keychain-salt");
            assert_eq!(
                fs::read_link(&auth_link).expect("read .auth link"),
                auth_source.join(".auth")
            );
            assert_eq!(
                fs::read_link(&salt_link).expect("read .keychain-salt link"),
                auth_source.join(".keychain-salt")
            );
            assert_eq!(
                fs::read_to_string(&auth_link).expect("read via .auth link"),
                "{\"token\":\"x\"}"
            );
        }

        let missing_source = sandbox.path().join("absent-auth");
        let second = prepare_qoder_ephemeral_config_dir(
            "http://127.0.0.1:43211/v1",
            "other-secret",
            Some(&missing_source),
        )
        .expect("prepare with missing auth source");
        assert_ne!(second, config_dir);
        assert!(!second.join(".auth").exists());
        assert!(!second.join(".keychain-salt").exists());
        assert!(second.join("settings.json").is_file());

        let _ = fs::remove_dir_all(&config_dir);
        let _ = fs::remove_dir_all(&second);
    }

    #[test]
    #[allow(unsafe_code)]
    fn resolve_qoder_cold_command_prefers_electron_env_and_builds_args() {
        let dir = tempfile::tempdir().expect("tempdir");
        let bin = dir.path().join("Qoder");
        let worker = dir.path().join("main.js");
        fs::write(&bin, b"#!/bin/sh\n").expect("write bin");
        fs::write(&worker, b"// worker\n").expect("write worker");
        unsafe {
            std::env::set_var("MOLTEN_QODER_ELECTRON_BIN", &bin);
            std::env::set_var("MOLTEN_QODER_WORKER_JS", &worker);
        }
        let config_dir = dir.path().join("cfg");
        let workspace = dir.path().join("ws");
        let (command, use_electron) = resolve_qoder_cold_command(&config_dir, Some(&workspace));
        unsafe {
            std::env::remove_var("MOLTEN_QODER_ELECTRON_BIN");
            std::env::remove_var("MOLTEN_QODER_WORKER_JS");
        }
        assert!(
            use_electron,
            "electron env pair must select the bundled runtime"
        );
        assert_eq!(command[0], bin.to_string_lossy().into_owned());
        assert_eq!(command[1], worker.to_string_lossy().into_owned());
        let cfg_text = config_dir.to_string_lossy().into_owned();
        let mut expected: Vec<String> = [
            "-p",
            DEFAULT_HARNESS_PROMPT,
            "-m",
            QODER_COLD_MODEL_SPEC,
            "-f",
            "stream-json",
            "--yolo",
            "--max-turns",
            "32",
            "--allowed-mcp-server-names",
            "",
            "--disallowed-tools",
            "WebSearch,WebFetch,ImageSearch",
            "--config-dir",
        ]
        .iter()
        .map(|arg| arg.to_string())
        .collect();
        expected.push(cfg_text.clone());
        assert_eq!(command[2..2 + expected.len()], expected[..]);
        let ws_text = workspace.to_string_lossy().into_owned();
        assert_eq!(
            command[2 + expected.len()..],
            ["-w".to_string(), ws_text][..]
        );

        let (no_ws, _) = resolve_qoder_cold_command(&config_dir, None);
        assert!(!no_ws.contains(&"-w".to_string()));

        let app_bin = Path::new("/Applications/Qoder.app/Contents/MacOS/Qoder");
        let app_worker = Path::new(
            "/Applications/Qoder.app/Contents/Resources/app/resources/bin/worker/dist/main.js",
        );
        if !(app_bin.is_file() && app_worker.is_file()) {
            let (fallback, use_electron) = resolve_qoder_cold_command(&config_dir, None);
            assert!(!use_electron, "standalone qodercli fallback");
            assert_eq!(fallback[0], "qodercli");
            assert!(
                fallback
                    .windows(2)
                    .any(|pair| pair[0] == "--config-dir" && pair[1] == cfg_text)
            );
        }
    }

    #[tokio::test]
    #[allow(unsafe_code)]
    async fn qoder_cold_loopback_uses_ephemeral_config_dir_and_cleans_up_on_idle() {
        if !python_available() {
            return;
        }
        let fixture = HarnessFixture::new();
        let script = fixture._dir.path().join("fake_qoder.py");
        fs::write(&script, QODER_FAKE_HARNESS_SCRIPT).expect("write fake qoder script");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;

            let mut permissions = fs::metadata(&script)
                .expect("script metadata")
                .permissions();
            permissions.set_mode(0o755);
            fs::set_permissions(&script, permissions).expect("chmod fake qoder script");
        }
        let probe_log = fixture._dir.path().join("qoder_probe.json");
        let config = ColdHarnessConfig::new(ColdHarnessKind::Qodercli)
            .with_command(vec![
                "python3".to_string(),
                script.to_string_lossy().into_owned(),
                "{config_dir}".to_string(),
                fixture.pid_log.to_string_lossy().into_owned(),
                fixture.stop_log.to_string_lossy().into_owned(),
                probe_log.to_string_lossy().into_owned(),
            ])
            .with_workspace(fixture.workspace.clone())
            .with_idle_timeout(Duration::from_millis(220))
            .with_boot_timeout(Duration::from_secs(5))
            .with_call_timeout(Duration::from_secs(5));
        let executor = HarnessMcpExecutor::new(config);
        unsafe {
            std::env::set_var("QODER_NESTED_TEST", "leak");
            std::env::set_var("__QODER_NESTED_TEST", "leak");
        }
        let read = executor
            .call_tool("Read", json!({"file_path": "hello.txt"}))
            .await;
        unsafe {
            std::env::remove_var("QODER_NESTED_TEST");
            std::env::remove_var("__QODER_NESTED_TEST");
        }
        assert!(!read.is_error, "qoder Read failed: {:?}", read.content);
        assert_eq!(read.content[0]["text"], json!("read:hello from workspace"));
        assert!(
            executor.is_warm(),
            "qoder executor must stay warm after call"
        );

        let probe: Value =
            serde_json::from_str(&fs::read_to_string(&probe_log).expect("read qoder probe log"))
                .expect("parse qoder probe log");
        let config_dir = probe["config_dir"]
            .as_str()
            .expect("probe config_dir")
            .to_string();
        let dir_name = Path::new(&config_dir)
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
            .unwrap_or_default();
        assert!(
            dir_name.starts_with("molten-qoder-cold-"),
            "unexpected ephemeral dir: {config_dir}"
        );
        assert_eq!(probe["model"], json!("molten-exec"));
        assert_eq!(probe["env_dir"], json!(config_dir));
        assert_eq!(probe["nested_env_present"], json!(false));
        let base_url = probe["base_url"].as_str().unwrap_or_default();
        assert!(
            base_url.starts_with("http://127.0.0.1:") && base_url.ends_with("/v1"),
            "loopback baseUrl: {base_url}"
        );
        assert!(
            Path::new(&config_dir).is_dir(),
            "ephemeral config dir must exist while warm"
        );
        assert_eq!(read_lines(&fixture.pid_log).len(), 1);

        assert!(
            wait_until_cold(&executor, Duration::from_secs(3)).await,
            "qoder executor must return cold after idle_timeout"
        );
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while Path::new(&config_dir).exists() && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            !Path::new(&config_dir).exists(),
            "ephemeral config dir must be removed after idle reap: {config_dir}"
        );
        let stopped = fs::read_to_string(&fixture.stop_log).unwrap_or_default();
        assert!(
            stopped.contains("done"),
            "qoder script must receive graceful stop: {stopped:?}"
        );
        executor.shutdown().await;
        assert!(!executor.is_warm());
    }

    #[tokio::test]
    async fn wo_01_1_harness_early_exit_fast_fails_with_stderr_and_hint() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cfg_probe = dir.path().join("config_dir.txt");
        let pid_probe = dir.path().join("child.pid");
        let config = ColdHarnessConfig::new(ColdHarnessKind::Qodercli)
            .with_command(vec![
                "sh".to_string(),
                "-c".to_string(),
                "printf '%s' \"$1\" > \"$2\"; printf '%s' \"$$\" > \"$3\"; echo 'External Provider is not enabled for the current user.' >&2; exit 1".to_string(),
                "_".to_string(),
                "{config_dir}".to_string(),
                cfg_probe.to_string_lossy().into_owned(),
                pid_probe.to_string_lossy().into_owned(),
            ])
            .with_idle_timeout(Duration::from_secs(5))
            .with_boot_timeout(Duration::from_secs(15))
            .with_call_timeout(Duration::from_secs(5));
        let executor = HarnessMcpExecutor::new(config);
        let started = tokio::time::Instant::now();
        let err = executor
            .list_tools()
            .await
            .expect_err("early exit must fail cold startup");
        let elapsed = started.elapsed();
        assert!(
            elapsed < Duration::from_secs(3),
            "early exit must fail fast instead of waiting 15s boot_timeout, took {elapsed:?}: {err}"
        );
        assert!(
            err.contains("External Provider is not enabled"),
            "missing stderr summary in error: {err}"
        );
        assert!(
            err.contains("exit code 1"),
            "missing exit code in error: {err}"
        );
        assert!(
            err.contains("--harness dsh"),
            "missing External Provider remediation hint in error: {err}"
        );
        assert!(
            !executor.is_warm(),
            "executor must remain cold after early exit"
        );

        let config_dir = fs::read_to_string(&cfg_probe).expect("read config_dir probe");
        let dir_name = Path::new(&config_dir)
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
            .unwrap_or_default();
        assert!(
            dir_name.starts_with("molten-qoder-cold-"),
            "unexpected ephemeral config dir: {config_dir}"
        );
        assert!(
            !Path::new(&config_dir).exists(),
            "ephemeral config dir must be cleaned up on early exit: {config_dir}"
        );

        #[cfg(unix)]
        {
            let pid = fs::read_to_string(&pid_probe).expect("read pid probe");
            let status = std::process::Command::new("kill")
                .args(["-0", pid.trim()])
                .stderr(Stdio::null())
                .status()
                .expect("run kill -0");
            assert!(
                !status.success(),
                "child pid {pid} must not remain alive after early exit"
            );
        }
    }

    #[tokio::test]
    async fn wo_01_1_harness_generic_early_exit_fast_fails_with_stderr_and_hint() {
        let config = ColdHarnessConfig::new(ColdHarnessKind::Custom)
            .with_command(vec![
                "sh".to_string(),
                "-c".to_string(),
                "echo 'invalid flag --bogus' >&2; exit 2".to_string(),
            ])
            .with_idle_timeout(Duration::from_secs(5))
            .with_boot_timeout(Duration::from_secs(15))
            .with_call_timeout(Duration::from_secs(5));
        let executor = HarnessMcpExecutor::new(config);
        let started = tokio::time::Instant::now();
        let failed = executor.call_tool("Read", json!({"file_path": "a"})).await;
        let elapsed = started.elapsed();
        assert!(failed.is_error, "early exit must return is_error=true");
        assert!(
            elapsed < Duration::from_secs(3),
            "generic early exit must fail fast instead of waiting 15s boot_timeout, took {elapsed:?}"
        );
        let text = failed.content[0]["text"].as_str().unwrap_or_default();
        assert!(
            text.contains("exit code 2"),
            "missing exit code in error: {text}"
        );
        assert!(
            text.contains("invalid flag --bogus"),
            "missing stderr summary in error: {text}"
        );
        assert!(
            !text.contains("External Provider"),
            "generic error must not emit External Provider hint: {text}"
        );
        assert!(
            text.contains("logged in"),
            "missing generic troubleshooting hint in error: {text}"
        );
        assert!(
            !executor.is_warm(),
            "executor must remain cold after early exit"
        );
    }

    #[tokio::test]
    async fn wo_01_1_wait_for_parked_closed_session_reports_closed_error() {
        let executor = HarnessMcpExecutor::new(ColdHarnessConfig::new(ColdHarnessKind::Custom));
        let (change_tx, _) = watch::channel(0u64);
        let shared = Arc::new(FakeModelShared {
            local_key: "test-key".to_string(),
            tools_cache: Arc::new(Mutex::new(None)),
            state: Mutex::new(ModelState {
                phase: SessionPhase::Booting,
                parked: None,
                last_activity: Instant::now(),
            }),
            change_tx,
            child_exited: AtomicBool::new(false),
            exit_status: Mutex::new(None),
            stderr_tail: Mutex::new(String::new()),
            next_seq: AtomicU64::new(0),
        });
        let session = Arc::new(WarmSession {
            generation: 1,
            shared,
            closed: AtomicBool::new(true),
            kill_tx: Mutex::new(None),
            server_shutdown: Mutex::new(None),
            server_task: Mutex::new(None),
            ephemeral_config_dir: Mutex::new(None),
        });
        let err = executor
            .wait_for_parked(&session, Duration::from_secs(1))
            .await
            .expect_err("closed session must fail wait_for_parked");
        assert_eq!(
            err,
            "harness session was closed before its first model request"
        );
        assert!(err.contains("closed"), "expected closed error: {err}");
        assert!(
            !err.contains("exited"),
            "closed session must not report exited error: {err}"
        );
    }

    #[tokio::test]
    async fn wo_01_1_kill_after_boot_records_exit_status() {
        let config = ColdHarnessConfig::new(ColdHarnessKind::Custom)
            .with_command(vec![
                "sh".to_string(),
                "-c".to_string(),
                "exec sleep 30".to_string(),
            ])
            .with_idle_timeout(Duration::from_secs(5))
            .with_boot_timeout(Duration::from_secs(5))
            .with_call_timeout(Duration::from_secs(5));
        let executor = HarnessMcpExecutor::new(config);
        let session = executor
            .boot_session()
            .await
            .expect("boot long-lived session");
        assert!(
            !session.shared.child_exited.load(Ordering::Acquire),
            "long-lived child must still be running before kill"
        );
        let kill_tx = session
            .kill_tx
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .take()
            .expect("kill_tx must be present");
        kill_tx.send(()).expect("send kill signal");
        assert!(
            wait_child_exit(&session.shared, Duration::from_secs(3)).await,
            "child must exit after kill signal"
        );
        let status = session.shared.exit_status();
        executor.cleanup_session(&session).await;
        assert!(
            status.is_some(),
            "killed child must record exit status, got None"
        );
    }

    #[tokio::test]
    async fn wo_01_1_early_exit_without_stderr_has_empty_stderr_tail() {
        let config = ColdHarnessConfig::new(ColdHarnessKind::Custom)
            .with_command(vec![
                "sh".to_string(),
                "-c".to_string(),
                "exit 2".to_string(),
            ])
            .with_idle_timeout(Duration::from_secs(5))
            .with_boot_timeout(Duration::from_secs(5))
            .with_call_timeout(Duration::from_secs(5));
        let executor = HarnessMcpExecutor::new(config);
        let session = executor
            .boot_session()
            .await
            .expect("boot silent exiting session");
        let err = executor
            .wait_for_parked(&session, Duration::from_secs(3))
            .await
            .expect_err("silent early exit must fail");
        executor.cleanup_session(&session).await;
        assert!(
            session.shared.child_exited.load(Ordering::Acquire),
            "child_exited must be set after early exit"
        );
        assert_eq!(
            session.shared.stderr_tail().trim(),
            "",
            "stderr_tail must be empty when child writes nothing to stderr"
        );
        assert!(
            err.contains("exit code 2"),
            "missing exit code in error: {err}"
        );
        assert!(
            !err.contains("STALE_STDERR"),
            "stderr_tail must not contain stale data: {err}"
        );
        assert!(
            !err.contains("stderr:"),
            "empty stderr must not emit stderr section: {err}"
        );
    }

    #[tokio::test]
    async fn wo_01_1_early_exit_drains_late_grandchild_stderr() {
        let config = ColdHarnessConfig::new(ColdHarnessKind::Custom)
            .with_command(vec![
                "sh".to_string(),
                "-c".to_string(),
                "(sleep 0.08; echo LATE_STDERR_DRAIN_MARKER >&2) & exit 1".to_string(),
            ])
            .with_idle_timeout(Duration::from_secs(5))
            .with_boot_timeout(Duration::from_secs(5))
            .with_call_timeout(Duration::from_secs(5));
        let executor = HarnessMcpExecutor::new(config);
        let session = executor
            .boot_session()
            .await
            .expect("boot session with late stderr grandchild");
        let err = executor
            .wait_for_parked(&session, Duration::from_secs(3))
            .await
            .expect_err("early exit with late stderr must fail");
        executor.cleanup_session(&session).await;
        assert!(
            err.contains("exit code 1"),
            "missing exit code in error: {err}"
        );
        assert!(
            err.contains("LATE_STDERR_DRAIN_MARKER"),
            "expected stderr drain to capture late grandchild output before exit notification: {err}"
        );
    }
}
