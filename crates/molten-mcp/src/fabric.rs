//! Execution fabric registry: reverse plane-worker registration with long-poll
//! dispatch and forward standard HTTP MCP endpoint calls.

use std::collections::{HashMap, HashSet, VecDeque};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use molten_core::planes::{
    PlaneEndpointSpec, SshPlaneTarget, is_valid_plane_id, parse_ssh_plane_url,
    resolve_plane_endpoint_token, validate_plane_endpoints,
};
use molten_core::ssh_auth::{SshTokenManager, url_is_non_local, url_origin};
use molten_core::store::now_ms;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};
use tokio::sync::{Notify, oneshot};

/// Default lease duration for registered plane workers.
pub const DEFAULT_WORKER_LEASE_MS: i64 = 60_000;

/// Error text returned to callers whose in-flight tool call was dispatched to a
/// plane worker instance that a newly registered worker on the same execution
/// plane superseded.
pub const ERR_WORKER_RECONNECTED: &str =
    "execution plane worker reconnected before returning a tool result";

/// Internal dispatch method used to probe a cold live plane worker's tool
/// catalog when it registered with an empty `tools` list.
pub const FABRIC_TOOLS_LIST_METHOD: &str = "__molten/tools_list";

/// Default idle timeout after which a warm `ssh://` stdio MCP session is reaped.
const DEFAULT_SSH_IDLE_TIMEOUT: Duration = Duration::from_secs(60);
/// Timeout for the line-delimited stdio MCP handshake and `tools/list` control requests.
const SSH_CONTROL_TIMEOUT: Duration = Duration::from_secs(10);
/// File name prefix for persisted `ssh://` endpoint tool catalogs under `ssh_cache_dir`.
const SSH_CATALOG_CACHE_PREFIX: &str = "ssh_plane_catalog_";

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PlaneWorkerRegistration {
    pub plane_id: String,
    pub worker_id: String,
    #[serde(default)]
    pub tools: Vec<Value>,
    pub registered_at_ms: i64,
    pub last_seen_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingFabricToolCall {
    pub call_id: String,
    pub plane_id: String,
    pub session_id: String,
    pub tool_name: String,
    pub arguments: Value,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FabricToolOutcome {
    pub content: Vec<Value>,
    #[serde(default, alias = "is_error")]
    pub is_error: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub enum FabricToolTarget {
    NotInFabric,
    ClientFallback,
    RemotePlane {
        remote_tool_name: String,
        tool_schema: Option<Value>,
    },
}

#[derive(Default)]
struct FabricState {
    workers: HashMap<String, PlaneWorkerRegistration>,
    endpoints: HashMap<String, PlaneEndpointSpec>,
    endpoint_tools: HashMap<String, Vec<Value>>,
    ssh_key_hint: Option<String>,
    ssh_cache_dir: Option<PathBuf>,
    ssh_managers: HashMap<String, Arc<SshTokenManager>>,
    ssh_program: Option<PathBuf>,
    ssh_idle_timeout: Option<Duration>,
    ssh_sessions: HashMap<String, Arc<SshWarmSession>>,
    pending: HashMap<String, VecDeque<PendingCall>>,
    inflight: HashMap<String, InflightCall>,
    notifies: HashMap<String, Arc<Notify>>,
    next_call_seq: u64,
}

struct PendingCall {
    call_id: String,
    session_id: String,
    tool_name: String,
    arguments: Value,
}

struct InflightCall {
    plane_id: String,
    claimed_by: Option<String>,
    sender: Option<oneshot::Sender<FabricToolOutcome>>,
}

enum DispatchPlan {
    Worker {
        call_id: String,
        receiver: oneshot::Receiver<FabricToolOutcome>,
        notify: Arc<Notify>,
    },
    Endpoint {
        call_id: String,
        endpoint: PlaneEndpointSpec,
        remote_tool_name: String,
    },
    None,
}

struct SshWarmSession {
    plane_id: String,
    endpoint_url: String,
    pipe: tokio::sync::Mutex<Option<SshPipe>>,
    last_used: Mutex<Instant>,
    closed: AtomicBool,
}

impl SshWarmSession {
    fn new(plane_id: &str, endpoint_url: &str) -> Self {
        Self {
            plane_id: plane_id.to_string(),
            endpoint_url: endpoint_url.to_string(),
            pipe: tokio::sync::Mutex::new(None),
            last_used: Mutex::new(Instant::now()),
            closed: AtomicBool::new(false),
        }
    }

    fn touch(&self) {
        *self.last_used.lock().unwrap_or_else(|err| err.into_inner()) = Instant::now();
    }

    fn idle_for(&self) -> Duration {
        self.last_used
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .elapsed()
    }

    fn mark_closed(&self) {
        self.closed.store(true, Ordering::Release);
    }

    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    async fn close(&self) {
        self.mark_closed();
        let mut guard = self.pipe.lock().await;
        if let Some(mut pipe) = guard.take() {
            pipe.shutdown().await;
        }
    }

    fn close_blocking(&self) {
        self.mark_closed();
        if let Ok(mut guard) = self.pipe.try_lock()
            && let Some(mut pipe) = guard.take()
        {
            pipe.stdin.take();
            let _ = pipe.child.start_kill();
        }
    }
}

struct SshPipe {
    child: Child,
    stdin: Option<ChildStdin>,
    stdout: BufReader<ChildStdout>,
    next_id: u64,
}

enum SshRpcError {
    Transport(String),
    Timeout(String),
}

impl SshRpcError {
    fn message(&self) -> &str {
        match self {
            Self::Transport(message) | Self::Timeout(message) => message,
        }
    }

    fn is_retryable(&self) -> bool {
        matches!(self, Self::Transport(_))
    }
}

impl SshPipe {
    async fn send_message(&mut self, message: &Value) -> Result<(), String> {
        let stdin = self
            .stdin
            .as_mut()
            .ok_or_else(|| "ssh stdin is closed".to_string())?;
        let mut line = serde_json::to_string(message)
            .map_err(|err| format!("ssh MCP request encode failed: {err}"))?;
        line.push('\n');
        stdin
            .write_all(line.as_bytes())
            .await
            .map_err(|err| format!("ssh stdin write failed: {err}"))?;
        stdin
            .flush()
            .await
            .map_err(|err| format!("ssh stdin flush failed: {err}"))
    }

    async fn read_response(
        &mut self,
        expected_id: &Value,
        timeout: Duration,
    ) -> Result<Value, SshRpcError> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Err(SshRpcError::Timeout(
                    "ssh MCP response timed out".to_string(),
                ));
            }
            let mut line = String::new();
            let read = tokio::time::timeout(remaining, self.stdout.read_line(&mut line)).await;
            let bytes = match read {
                Ok(Ok(bytes)) => bytes,
                Ok(Err(err)) => {
                    return Err(SshRpcError::Transport(format!(
                        "ssh stdout read failed: {err}"
                    )));
                }
                Err(_) => {
                    return Err(SshRpcError::Timeout(
                        "ssh MCP response timed out".to_string(),
                    ));
                }
            };
            if bytes == 0 {
                return Err(SshRpcError::Transport(
                    "ssh process closed stdout before responding".to_string(),
                ));
            }
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let value: Value = serde_json::from_str(trimmed).map_err(|err| {
                SshRpcError::Transport(format!("ssh MCP returned invalid JSON: {err}"))
            })?;
            if value.get("id") == Some(expected_id) {
                return Ok(value);
            }
        }
    }

    async fn shutdown(&mut self) {
        self.stdin.take();
        let _ = self.child.start_kill();
        let _ = self.child.wait().await;
    }
}

#[derive(Clone)]
pub struct ExecutionFabricRegistry {
    lease_ms: i64,
    state: Arc<Mutex<FabricState>>,
}

impl Default for ExecutionFabricRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl ExecutionFabricRegistry {
    pub fn new() -> Self {
        Self::with_worker_lease_ms(DEFAULT_WORKER_LEASE_MS)
    }

    pub fn with_worker_lease_ms(lease_ms: i64) -> Self {
        Self {
            lease_ms,
            state: Arc::new(Mutex::new(FabricState::default())),
        }
    }

    fn lock_state(&self) -> MutexGuard<'_, FabricState> {
        self.state.lock().unwrap_or_else(|err| err.into_inner())
    }

    pub fn set_endpoints(&self, endpoints: Vec<PlaneEndpointSpec>) {
        let mut stored: HashMap<String, PlaneEndpointSpec> = HashMap::new();
        for endpoint in endpoints {
            if let Ok(mut valid) = validate_plane_endpoints(vec![endpoint])
                && let Some(endpoint) = valid.pop()
            {
                stored.entry(endpoint.plane_id.clone()).or_insert(endpoint);
            }
        }
        let mut retired: Vec<Arc<SshWarmSession>> = Vec::new();
        {
            let mut state = self.lock_state();
            let previous = std::mem::replace(&mut state.endpoints, stored);
            let unchanged: HashSet<String> = state
                .endpoints
                .iter()
                .filter(|(plane_id, endpoint)| {
                    previous
                        .get(*plane_id)
                        .is_some_and(|old| old.mcp_url == endpoint.mcp_url)
                })
                .map(|(plane_id, _)| plane_id.clone())
                .collect();
            state
                .endpoint_tools
                .retain(|plane_id, _| unchanged.contains(plane_id));
            let stale_sessions: Vec<String> = state
                .ssh_sessions
                .iter()
                .filter(|(plane_id, session)| {
                    state
                        .endpoints
                        .get(*plane_id)
                        .is_none_or(|endpoint| endpoint.mcp_url != session.endpoint_url)
                })
                .map(|(plane_id, _)| plane_id.clone())
                .collect();
            for plane_id in stale_sessions {
                if let Some(session) = state.ssh_sessions.remove(&plane_id) {
                    session.mark_closed();
                    retired.push(session);
                }
            }
            load_cached_ssh_catalogs_locked(&mut state);
            state.ssh_managers.clear();
        }
        for session in retired {
            Self::spawn_session_close(session);
        }
    }

    pub fn set_ssh_auth_defaults(&self, ssh_key_hint: Option<String>, cache_dir: Option<PathBuf>) {
        let mut state = self.lock_state();
        state.ssh_key_hint = ssh_key_hint
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        state.ssh_cache_dir = cache_dir;
        state.ssh_managers.clear();
        load_cached_ssh_catalogs_locked(&mut state);
    }

    pub fn set_ssh_program(&self, program: impl Into<PathBuf>) {
        let program = program.into();
        let mut state = self.lock_state();
        state.ssh_program = if program.as_os_str().to_string_lossy().trim().is_empty() {
            None
        } else {
            Some(program)
        };
    }

    pub fn set_ssh_idle_timeout(&self, idle_timeout: Duration) {
        self.lock_state().ssh_idle_timeout = Some(idle_timeout);
    }

    pub fn has_warm_ssh_session(&self, plane_id: &str) -> bool {
        let plane = plane_id.trim();
        let session = {
            let state = self.lock_state();
            state.ssh_sessions.get(plane).cloned()
        };
        let Some(session) = session else {
            return false;
        };
        let exited = match session.pipe.try_lock() {
            Ok(mut guard) => match guard.as_mut() {
                Some(pipe) => match pipe.child.try_wait() {
                    Ok(None) => false,
                    Ok(Some(_)) | Err(_) => true,
                },
                None => return false,
            },
            Err(_) => return true,
        };
        if !exited {
            return true;
        }
        self.retire_ssh_session(plane, &session);
        false
    }

    pub fn seed_endpoint_tools(&self, plane_id: &str, tools: Vec<Value>) {
        let plane = plane_id.trim();
        let tools = sanitize_endpoint_tools(tools);
        self.store_endpoint_tools(plane, tools);
    }

    fn ssh_idle_timeout(&self) -> Duration {
        self.lock_state()
            .ssh_idle_timeout
            .unwrap_or(DEFAULT_SSH_IDLE_TIMEOUT)
    }

    fn ssh_program_path(&self) -> PathBuf {
        let configured = self.lock_state().ssh_program.clone();
        if let Some(program) = configured
            && !program.as_os_str().to_string_lossy().trim().is_empty()
        {
            return program;
        }
        std::env::var("MOLTEN_SSH_BIN")
            .ok()
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("ssh"))
    }

    fn ssh_command_args(
        &self,
        endpoint: &PlaneEndpointSpec,
        target: &SshPlaneTarget,
    ) -> Vec<String> {
        let mut args = vec![
            "-T".to_string(),
            "-o".to_string(),
            "BatchMode=yes".to_string(),
        ];
        if let Some(port) = target.port {
            args.push("-p".to_string());
            args.push(port.to_string());
        }
        let ssh_key = endpoint
            .ssh_key
            .clone()
            .filter(|key| !key.trim().is_empty())
            .or_else(|| self.lock_state().ssh_key_hint.clone());
        if let Some(key) = ssh_key {
            args.push("-i".to_string());
            args.push(key);
        }
        args.push("--".to_string());
        args.push(target.destination.clone());
        args.push(self.ssh_remote_command(target));
        args
    }

    fn ssh_remote_command(&self, target: &SshPlaneTarget) -> String {
        if let Some(cmd) = target
            .remote_cmd
            .as_deref()
            .map(str::trim)
            .filter(|cmd| !cmd.is_empty())
        {
            return cmd.to_string();
        }
        let bin = target
            .molten_bin
            .as_deref()
            .map(str::trim)
            .filter(|bin| !bin.is_empty())
            .unwrap_or("molten");
        let idle_secs = self.ssh_idle_timeout().as_secs().max(1);
        let mut parts = vec![shell_quote_arg(bin), "mcp-harness".to_string()];
        if let Some(harness) = target
            .harness
            .as_deref()
            .map(str::trim)
            .filter(|harness| !harness.is_empty())
        {
            parts.push("--harness".to_string());
            parts.push(shell_quote_arg(harness));
        }
        if let Some(workspace) = target
            .workspace
            .as_deref()
            .map(str::trim)
            .filter(|workspace| !workspace.is_empty())
        {
            parts.push("--workspace".to_string());
            parts.push(shell_quote_arg(workspace));
        }
        parts.push("--idle-timeout-secs".to_string());
        parts.push(idle_secs.to_string());
        parts.join(" ")
    }

    fn store_endpoint_tools(&self, plane_id: &str, tools: Vec<Value>) {
        let persist_target = {
            let mut state = self.lock_state();
            let Some(endpoint) = state.endpoints.get(plane_id) else {
                return;
            };
            let mcp_url = endpoint.mcp_url.clone();
            let is_ssh = is_ssh_plane_url(&mcp_url);
            state
                .endpoint_tools
                .insert(plane_id.to_string(), tools.clone());
            if is_ssh {
                state.ssh_cache_dir.clone().map(|dir| (dir, mcp_url))
            } else {
                None
            }
        };
        if let Some((cache_dir, mcp_url)) = persist_target {
            let _ = write_ssh_catalog_cache(&cache_dir, plane_id, &mcp_url, &tools);
        }
    }

    fn ssh_session_for(&self, plane_id: &str, endpoint_url: &str) -> Arc<SshWarmSession> {
        let mut replaced: Option<Arc<SshWarmSession>> = None;
        let mut created = false;
        let session = {
            let mut state = self.lock_state();
            let reusable = state
                .ssh_sessions
                .get(plane_id)
                .filter(|current| !current.is_closed() && current.endpoint_url == endpoint_url)
                .cloned();
            if let Some(current) = reusable {
                current
            } else {
                if let Some(old) = state.ssh_sessions.remove(plane_id) {
                    old.mark_closed();
                    replaced = Some(old);
                }
                let session = Arc::new(SshWarmSession::new(plane_id, endpoint_url));
                state
                    .ssh_sessions
                    .insert(plane_id.to_string(), Arc::clone(&session));
                created = true;
                session
            }
        };
        if let Some(old) = replaced {
            Self::spawn_session_close(old);
        }
        if created && let Ok(handle) = tokio::runtime::Handle::try_current() {
            let registry = self.clone();
            let watchdog_session = Arc::clone(&session);
            handle.spawn(async move {
                registry.run_ssh_idle_watchdog(watchdog_session).await;
            });
        }
        session
    }

    fn retire_ssh_session(&self, plane_id: &str, session: &Arc<SshWarmSession>) {
        session.mark_closed();
        let removed = {
            let mut state = self.lock_state();
            let current = state
                .ssh_sessions
                .get(plane_id)
                .is_some_and(|current| Arc::ptr_eq(current, session));
            if current {
                state.ssh_sessions.remove(plane_id);
            }
            current
        };
        if removed {
            Self::spawn_session_close(Arc::clone(session));
        }
    }

    fn spawn_session_close(session: Arc<SshWarmSession>) {
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                session.close().await;
            });
        } else {
            session.close_blocking();
        }
    }

    async fn run_ssh_idle_watchdog(&self, session: Arc<SshWarmSession>) {
        loop {
            if session.is_closed() {
                return;
            }
            let idle_timeout = self.ssh_idle_timeout();
            let elapsed = session.idle_for();
            if elapsed < idle_timeout {
                tokio::time::sleep(idle_timeout - elapsed).await;
                continue;
            }
            let mut guard = session.pipe.lock().await;
            if session.is_closed() {
                return;
            }
            if session.idle_for() < self.ssh_idle_timeout() {
                drop(guard);
                continue;
            }
            let plane_id = session.plane_id.clone();
            let current = {
                let mut state = self.lock_state();
                let current = state
                    .ssh_sessions
                    .get(&plane_id)
                    .is_some_and(|current| Arc::ptr_eq(current, &session));
                if current {
                    state.ssh_sessions.remove(&plane_id);
                }
                current
            };
            if !current {
                return;
            }
            session.mark_closed();
            if let Some(mut pipe) = guard.take() {
                pipe.shutdown().await;
            }
            return;
        }
    }

    async fn ssh_rpc_request(
        &self,
        plane_id: &str,
        endpoint: &PlaneEndpointSpec,
        method: &str,
        params: Value,
        timeout: Duration,
    ) -> Result<Value, String> {
        let target = parse_ssh_plane_url(&endpoint.mcp_url)
            .map_err(|err| format!("execution plane '{plane_id}' invalid ssh endpoint: {err}"))?;
        let program = self.ssh_program_path();
        let args = self.ssh_command_args(endpoint, &target);
        let mut retried = false;
        let mut iterations = 0;
        loop {
            iterations += 1;
            if iterations > 4 {
                return Err(format!(
                    "execution plane '{plane_id}' ssh MCP request aborted after reconnect attempts"
                ));
            }
            let session = self.ssh_session_for(plane_id, &endpoint.mcp_url);
            let mut guard = session.pipe.lock().await;
            if session.is_closed() {
                drop(guard);
                continue;
            }
            if guard.is_none() {
                match spawn_ssh_pipe(&program, &args).await {
                    Ok(pipe) => {
                        *guard = Some(pipe);
                    }
                    Err(err) => {
                        drop(guard);
                        self.retire_ssh_session(plane_id, &session);
                        return Err(format!(
                            "execution plane '{plane_id}' ssh wake failed: {err}"
                        ));
                    }
                }
            }
            session.touch();
            let result = match guard.as_mut() {
                Some(pipe) => send_ssh_rpc(pipe, method, params.clone(), timeout).await,
                None => Err(SshRpcError::Transport(
                    "ssh pipe is unavailable".to_string(),
                )),
            };
            match result {
                Ok(response) => {
                    session.touch();
                    return Ok(response);
                }
                Err(error) => {
                    let retryable = error.is_retryable();
                    let message = error.message().to_string();
                    if let Some(mut pipe) = guard.take() {
                        pipe.shutdown().await;
                    }
                    drop(guard);
                    if retryable && !retried {
                        retried = true;
                        continue;
                    }
                    self.retire_ssh_session(plane_id, &session);
                    return Err(format!(
                        "execution plane '{plane_id}' ssh MCP failed: {message}"
                    ));
                }
            }
        }
    }

    async fn refresh_ssh_endpoint_tools(
        &self,
        plane: &str,
        endpoint: &PlaneEndpointSpec,
    ) -> Result<Vec<Value>, String> {
        let response = self
            .ssh_rpc_request(
                plane,
                endpoint,
                "tools/list",
                json!({}),
                SSH_CONTROL_TIMEOUT,
            )
            .await?;
        if let Some(error) = response.get("error").filter(|value| !value.is_null()) {
            return Err(format!(
                "execution plane '{plane}' tools/list error: {}",
                jsonrpc_error_text(error)
            ));
        }
        let tools = response
            .get("result")
            .and_then(|result| result.get("tools"))
            .and_then(Value::as_array)
            .cloned()
            .ok_or_else(|| {
                format!("execution plane '{plane}' tools/list missing result.tools array")
            })?;
        let tools = sanitize_endpoint_tools(tools);
        self.store_endpoint_tools(plane, tools.clone());
        Ok(tools)
    }

    async fn call_ssh_endpoint_tool(
        &self,
        plane_id: &str,
        endpoint: &PlaneEndpointSpec,
        tool_name: &str,
        arguments: Value,
        timeout: Duration,
    ) -> FabricToolOutcome {
        let params = json!({
            "name": tool_name,
            "arguments": arguments,
        });
        let response = match self
            .ssh_rpc_request(plane_id, endpoint, "tools/call", params, timeout)
            .await
        {
            Ok(response) => response,
            Err(err) => return error_outcome(err),
        };
        if let Some(error) = response.get("error").filter(|value| !value.is_null()) {
            return error_outcome(format!(
                "execution plane '{plane_id}' remote MCP error: {}",
                jsonrpc_error_text(error)
            ));
        }
        let result = response.get("result").cloned().unwrap_or(Value::Null);
        fabric_outcome_from_result(&result)
    }

    fn endpoint_auth_manager(
        &self,
        endpoint: &PlaneEndpointSpec,
    ) -> Result<Option<Arc<SshTokenManager>>, String> {
        if endpoint.ssh_auth == Some(false) {
            return Ok(None);
        }
        let static_token = resolve_plane_endpoint_token(endpoint);
        let non_local = url_is_non_local(&endpoint.mcp_url);
        let force_ssh = endpoint.ssh_auth == Some(true)
            || endpoint.ssh_key.is_some()
            || (non_local && static_token.is_none());
        if static_token.is_some() && !force_ssh {
            return Ok(None);
        }
        let origin = url_origin(&endpoint.mcp_url)?;
        let mut state = self.lock_state();
        let key_hint = endpoint
            .ssh_key
            .clone()
            .or_else(|| state.ssh_key_hint.clone());
        let cache_key = format!(
            "{}::{}::{}",
            origin,
            key_hint.as_deref().unwrap_or(""),
            force_ssh
        );
        if let Some(existing) = state.ssh_managers.get(&cache_key) {
            return Ok(Some(Arc::clone(existing)));
        }
        let mgr = Arc::new(SshTokenManager::new(
            &origin,
            key_hint,
            static_token,
            state.ssh_cache_dir.clone(),
            force_ssh,
        )?);
        state.ssh_managers.insert(cache_key, Arc::clone(&mgr));
        Ok(Some(mgr))
    }

    pub fn endpoint(&self, plane_id: &str) -> Option<PlaneEndpointSpec> {
        let plane = plane_id.trim();
        let state = self.lock_state();
        state.endpoints.get(plane).cloned()
    }

    pub fn register_worker(
        &self,
        plane_id: &str,
        worker_id: &str,
        tools: Vec<Value>,
    ) -> Result<PlaneWorkerRegistration, String> {
        let plane = plane_id.trim();
        let worker = worker_id.trim();
        if !is_valid_plane_id(plane) {
            return Err(format!("invalid execution plane id: {plane}"));
        }
        if worker.is_empty() {
            return Err("worker_id must not be empty".to_string());
        }
        let now = now_ms();
        let mut orphaned_replies: Vec<(oneshot::Sender<FabricToolOutcome>, String)> = Vec::new();
        let registration = {
            let mut state = self.lock_state();
            let superseded_worker = state
                .workers
                .get(plane)
                .filter(|existing| existing.worker_id != worker)
                .map(|existing| existing.worker_id.clone());
            let registered_at = state
                .workers
                .get(plane)
                .filter(|existing| existing.worker_id == worker)
                .map(|existing| existing.registered_at_ms)
                .unwrap_or(now);
            let registration = PlaneWorkerRegistration {
                plane_id: plane.to_string(),
                worker_id: worker.to_string(),
                tools,
                registered_at_ms: registered_at,
                last_seen_ms: now,
            };
            state
                .workers
                .insert(plane.to_string(), registration.clone());
            if let Some(superseded_worker) = superseded_worker {
                let orphan_ids: Vec<String> = state
                    .inflight
                    .iter()
                    .filter(|(_, call)| {
                        call.plane_id == plane
                            && call.claimed_by.as_deref() == Some(superseded_worker.as_str())
                    })
                    .map(|(call_id, _)| call_id.clone())
                    .collect();
                if !orphan_ids.is_empty() {
                    let message = format!(
                        "{ERR_WORKER_RECONNECTED}: plane '{plane}' worker '{superseded_worker}' superseded by '{worker}'"
                    );
                    let orphan_set: HashSet<&str> = orphan_ids.iter().map(String::as_str).collect();
                    for call_id in &orphan_ids {
                        if let Some(call) = state.inflight.remove(call_id)
                            && let Some(sender) = call.sender
                        {
                            orphaned_replies.push((sender, message.clone()));
                        }
                    }
                    if let Some(queue) = state.pending.get_mut(plane) {
                        queue.retain(|call| !orphan_set.contains(call.call_id.as_str()));
                    }
                }
            }
            registration
        };
        for (sender, message) in orphaned_replies {
            let _ = sender.send(error_outcome(message));
        }
        Ok(registration)
    }

    pub fn unregister_worker(&self, plane_id: &str, worker_id: &str) -> bool {
        let plane = plane_id.trim();
        let worker = worker_id.trim();
        let mut canceled: Vec<oneshot::Sender<FabricToolOutcome>> = Vec::new();
        let mut notify: Option<Arc<Notify>> = None;
        let removed = {
            let mut state = self.lock_state();
            let matches = state
                .workers
                .get(plane)
                .is_some_and(|registration| registration.worker_id == worker);
            if !matches {
                false
            } else {
                state.workers.remove(plane);
                let mut canceled_ids: HashSet<String> = HashSet::new();
                let matching_ids: Vec<String> = state
                    .inflight
                    .iter()
                    .filter(|(_, call)| {
                        call.plane_id == plane
                            && (call.claimed_by.is_none()
                                || call.claimed_by.as_deref() == Some(worker))
                    })
                    .map(|(call_id, _)| call_id.clone())
                    .collect();
                for call_id in matching_ids {
                    if let Some(call) = state.inflight.remove(&call_id) {
                        if let Some(sender) = call.sender {
                            canceled.push(sender);
                        }
                        canceled_ids.insert(call_id);
                    }
                }
                if let Some(queue) = state.pending.get_mut(plane) {
                    queue.retain(|call| !canceled_ids.contains(&call.call_id));
                }
                notify = state.notifies.get(plane).cloned();
                true
            }
        };
        let outcome_text = worker_call_failed_text(plane);
        for sender in canceled {
            let _ = sender.send(error_outcome(outcome_text.clone()));
        }
        if let Some(notify) = notify {
            notify.notify_waiters();
        }
        removed
    }

    pub async fn poll_next_call(
        &self,
        plane_id: &str,
        worker_id: &str,
        wait_timeout: Duration,
    ) -> Result<Option<PendingFabricToolCall>, String> {
        let plane = plane_id.trim();
        let worker = worker_id.trim();
        let deadline = tokio::time::Instant::now() + wait_timeout;
        let notify = {
            let mut state = self.lock_state();
            state
                .notifies
                .entry(plane.to_string())
                .or_insert_with(|| Arc::new(Notify::new()))
                .clone()
        };
        loop {
            {
                let mut state = self.lock_state();
                let now = now_ms();
                let registered = match state.workers.get_mut(plane) {
                    Some(registration) if registration.worker_id == worker => {
                        registration.last_seen_ms = now;
                        true
                    }
                    _ => false,
                };
                if !registered {
                    return Err("unregistered plane worker".to_string());
                }
                let mut claimed = None;
                {
                    let FabricState {
                        pending, inflight, ..
                    } = &mut *state;
                    if let Some(queue) = pending.get_mut(plane) {
                        while let Some(call) = queue.pop_front() {
                            if let Some(entry) = inflight.get_mut(&call.call_id) {
                                if entry.claimed_by.is_none() {
                                    entry.claimed_by = Some(worker.to_string());
                                    claimed = Some(PendingFabricToolCall {
                                        call_id: call.call_id,
                                        plane_id: plane.to_string(),
                                        session_id: call.session_id,
                                        tool_name: call.tool_name,
                                        arguments: call.arguments,
                                    });
                                    break;
                                }
                            }
                        }
                    }
                }
                if claimed.is_some() {
                    return Ok(claimed);
                }
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Ok(None);
            }
            let _ = tokio::time::timeout(remaining, notify.notified()).await;
        }
    }

    pub fn complete_call(
        &self,
        call_id: &str,
        worker_id: &str,
        outcome: FabricToolOutcome,
    ) -> Result<(), String> {
        let call_key = call_id.trim();
        let worker = worker_id.trim();
        if call_key.is_empty() {
            return Err("fabric tool call id must not be empty".to_string());
        }
        if worker.is_empty() {
            return Err("worker_id must not be empty".to_string());
        }
        let sender = {
            let mut state = self.lock_state();
            let (claimed_by, plane_id) = match state.inflight.get(call_key) {
                Some(call) => (call.claimed_by.clone(), call.plane_id.clone()),
                None => return Err(format!("unknown fabric tool call: {call_key}")),
            };
            if let Some(claimer) = claimed_by {
                if claimer != worker {
                    return Err(format!(
                        "fabric tool call {call_key} is claimed by another worker"
                    ));
                }
            } else {
                let registered = state
                    .workers
                    .get(&plane_id)
                    .is_some_and(|registration| registration.worker_id == worker);
                if !registered {
                    return Err(format!(
                        "fabric tool call {call_key} does not belong to worker {worker}"
                    ));
                }
            }
            let Some(call) = state.inflight.remove(call_key) else {
                return Err(format!("unknown fabric tool call: {call_key}"));
            };
            if let Some(queue) = state.pending.get_mut(&plane_id) {
                queue.retain(|pending| pending.call_id != call_key);
            }
            if let Some(registration) = state.workers.get_mut(&plane_id)
                && registration.worker_id == worker
            {
                registration.last_seen_ms = now_ms();
            }
            call.sender
        };
        if let Some(sender) = sender {
            let _ = sender.send(outcome);
        }
        Ok(())
    }

    pub fn active_workers(&self) -> Vec<PlaneWorkerRegistration> {
        let now = now_ms();
        let state = self.lock_state();
        let mut workers: Vec<PlaneWorkerRegistration> = state
            .workers
            .values()
            .filter(|worker| worker_is_live(worker, self.lease_ms, now))
            .cloned()
            .collect();
        workers.sort_by(|left, right| left.plane_id.cmp(&right.plane_id));
        workers
    }

    pub fn has_fabric_target(&self, plane_id: &str) -> bool {
        let plane = plane_id.trim();
        let now = now_ms();
        let state = self.lock_state();
        let live_worker = state
            .workers
            .get(plane)
            .is_some_and(|worker| worker_is_live(worker, self.lease_ms, now));
        live_worker || state.endpoints.contains_key(plane)
    }

    pub fn plane_tools(&self, plane_id: &str) -> Vec<Value> {
        let plane = plane_id.trim();
        let now = now_ms();
        let state = self.lock_state();
        if let Some(worker) = state.workers.get(plane)
            && worker_is_live(worker, self.lease_ms, now)
        {
            return worker.tools.clone();
        }
        state.endpoint_tools.get(plane).cloned().unwrap_or_default()
    }

    pub fn has_live_worker(&self, plane_id: &str) -> bool {
        let plane = plane_id.trim();
        let now = now_ms();
        let state = self.lock_state();
        state
            .workers
            .get(plane)
            .is_some_and(|worker| worker_is_live(worker, self.lease_ms, now))
    }

    pub fn has_endpoint_catalog(&self, plane_id: &str) -> bool {
        let plane = plane_id.trim();
        let state = self.lock_state();
        state.endpoint_tools.contains_key(plane)
    }

    pub fn classify_tool_target(&self, plane_id: &str, tool_name: &str) -> FabricToolTarget {
        let plane = plane_id.trim();
        let now = now_ms();
        let state = self.lock_state();
        classify_tool_target_locked(&state, self.lease_ms, now, plane, tool_name)
    }

    pub async fn refresh_endpoint_tools(&self, plane_id: &str) -> Result<Vec<Value>, String> {
        let plane = plane_id.trim();
        let Some(endpoint) = self.endpoint(plane) else {
            return Err(format!(
                "no remote MCP endpoint configured for execution plane '{plane}'"
            ));
        };
        if is_ssh_plane_url(&endpoint.mcp_url) {
            return self.refresh_ssh_endpoint_tools(plane, &endpoint).await;
        }
        let auth_mgr = self.endpoint_auth_manager(&endpoint)?;
        let client = build_endpoint_http_client(&endpoint.mcp_url, Duration::from_secs(10))
            .map_err(|err| format!("failed to build http client for plane '{plane}': {err}"))?;
        let payload = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/list",
            "params": {}
        });
        let (status, body_text) = send_endpoint_jsonrpc(
            &client,
            &endpoint,
            auth_mgr.as_deref(),
            &payload,
            &format!("execution plane '{plane}' tools/list"),
        )
        .await?;
        if !status.is_success() {
            return Err(format!(
                "execution plane '{plane}' tools/list returned HTTP {}: {}",
                status.as_u16(),
                body_text.trim()
            ));
        }
        let response_json = parse_mcp_http_json(&body_text).map_err(|err| {
            format!("execution plane '{plane}' tools/list returned invalid JSON: {err}")
        })?;
        if let Some(error) = response_json.get("error").filter(|value| !value.is_null()) {
            return Err(format!(
                "execution plane '{plane}' tools/list error: {}",
                jsonrpc_error_text(error)
            ));
        }
        let tools = response_json
            .get("result")
            .and_then(|result| result.get("tools"))
            .and_then(Value::as_array)
            .cloned()
            .ok_or_else(|| {
                format!("execution plane '{plane}' tools/list missing result.tools array")
            })?;
        let tools = sanitize_endpoint_tools(tools);
        self.store_endpoint_tools(plane, tools.clone());
        Ok(tools)
    }

    pub async fn refresh_worker_tools(&self, plane_id: &str) -> Result<Vec<Value>, String> {
        let plane = plane_id.trim();
        let (call_id, receiver, notify) = {
            let mut state = self.lock_state();
            let now = now_ms();
            let Some(worker) = state
                .workers
                .get(plane)
                .filter(|worker| worker_is_live(worker, self.lease_ms, now))
            else {
                return Err(format!("no live execution plane worker for '{plane}'"));
            };
            if !worker.tools.is_empty() {
                return Ok(worker.tools.clone());
            }
            enqueue_worker_call_locked(
                &mut state,
                plane,
                "__fabric_tools_list__",
                FABRIC_TOOLS_LIST_METHOD.to_string(),
                json!({}),
            )
        };
        let outcome = self
            .await_worker_call(plane, call_id, receiver, notify, Duration::from_secs(10))
            .await;
        if outcome.is_error {
            return Err(outcome_error_text(&outcome, plane));
        }
        if let Some(tools) = parse_worker_tools_outcome(&outcome) {
            if !tools.is_empty() {
                let mut state = self.lock_state();
                let now = now_ms();
                if let Some(worker) = state
                    .workers
                    .get_mut(plane)
                    .filter(|worker| worker_is_live(worker, self.lease_ms, now))
                {
                    if !worker.tools.is_empty() {
                        return Ok(worker.tools.clone());
                    }
                    worker.tools = tools.clone();
                }
                return Ok(tools);
            }
            let current = self.plane_tools(plane);
            if !current.is_empty() {
                return Ok(current);
            }
            return Ok(tools);
        }
        let current = self.plane_tools(plane);
        if !current.is_empty() {
            return Ok(current);
        }
        Err(format!(
            "execution plane '{plane}' {FABRIC_TOOLS_LIST_METHOD} returned invalid tools payload"
        ))
    }

    pub async fn refresh_all_endpoints(&self) {
        let plane_ids: Vec<String> = {
            let state = self.lock_state();
            let mut ids: Vec<String> = state
                .endpoints
                .iter()
                .filter(|(_, endpoint)| !is_ssh_plane_url(&endpoint.mcp_url))
                .map(|(plane_id, _)| plane_id.clone())
                .collect();
            ids.sort();
            ids
        };
        for plane_id in plane_ids {
            let _ = self.refresh_endpoint_tools(&plane_id).await;
        }
    }

    pub async fn dispatch_tool_call(
        &self,
        plane_id: &str,
        session_id: &str,
        tool_name: &str,
        arguments: Value,
        timeout: Duration,
    ) -> Option<FabricToolOutcome> {
        let plane = plane_id.trim();
        if !self.has_live_worker(plane)
            && self.endpoint(plane).is_some()
            && !self.has_endpoint_catalog(plane)
        {
            let _ = self.refresh_endpoint_tools(plane).await;
        }
        let mut arguments = Some(arguments);
        let plan = {
            let mut state = self.lock_state();
            let now = now_ms();
            match classify_tool_target_locked(&state, self.lease_ms, now, plane, tool_name) {
                FabricToolTarget::NotInFabric | FabricToolTarget::ClientFallback => {
                    DispatchPlan::None
                }
                FabricToolTarget::RemotePlane {
                    remote_tool_name, ..
                } => {
                    let live_worker = state
                        .workers
                        .get(plane)
                        .is_some_and(|worker| worker_is_live(worker, self.lease_ms, now));
                    if live_worker {
                        let (call_id, receiver, notify) = enqueue_worker_call_locked(
                            &mut state,
                            plane,
                            session_id,
                            remote_tool_name,
                            arguments.take().unwrap_or(Value::Null),
                        );
                        DispatchPlan::Worker {
                            call_id,
                            receiver,
                            notify,
                        }
                    } else if let Some(endpoint) = state.endpoints.get(plane).cloned() {
                        state.next_call_seq += 1;
                        let call_id = format!("fcall-{}", state.next_call_seq);
                        DispatchPlan::Endpoint {
                            call_id,
                            endpoint,
                            remote_tool_name,
                        }
                    } else {
                        DispatchPlan::None
                    }
                }
            }
        };
        match plan {
            DispatchPlan::Worker {
                call_id,
                receiver,
                notify,
            } => Some(
                self.await_worker_call(plane, call_id, receiver, notify, timeout)
                    .await,
            ),
            DispatchPlan::Endpoint {
                call_id,
                endpoint,
                remote_tool_name,
            } => {
                let arguments = arguments.unwrap_or(Value::Null);
                if is_ssh_plane_url(&endpoint.mcp_url) {
                    return Some(
                        self.call_ssh_endpoint_tool(
                            plane,
                            &endpoint,
                            &remote_tool_name,
                            arguments,
                            timeout,
                        )
                        .await,
                    );
                }
                let auth_mgr = match self.endpoint_auth_manager(&endpoint) {
                    Ok(mgr) => mgr,
                    Err(err) => {
                        return Some(error_outcome(format!(
                            "execution plane '{plane}' auth setup error: {err}"
                        )));
                    }
                };
                Some(
                    call_endpoint_tool(
                        &call_id,
                        plane,
                        &endpoint,
                        auth_mgr.as_deref(),
                        &remote_tool_name,
                        arguments,
                        timeout,
                    )
                    .await,
                )
            }
            DispatchPlan::None => None,
        }
    }

    async fn await_worker_call(
        &self,
        plane: &str,
        call_id: String,
        receiver: oneshot::Receiver<FabricToolOutcome>,
        notify: Arc<Notify>,
        timeout: Duration,
    ) -> FabricToolOutcome {
        notify.notify_one();
        match tokio::time::timeout(timeout, receiver).await {
            Ok(Ok(outcome)) => outcome,
            Ok(Err(_)) | Err(_) => {
                self.cancel_inflight_call(&call_id);
                worker_call_failed_outcome(plane)
            }
        }
    }

    fn cancel_inflight_call(&self, call_id: &str) {
        let mut state = self.lock_state();
        state.inflight.remove(call_id);
        for queue in state.pending.values_mut() {
            queue.retain(|call| call.call_id != call_id);
        }
    }
}

fn worker_is_live(worker: &PlaneWorkerRegistration, lease_ms: i64, now: i64) -> bool {
    now - worker.last_seen_ms <= lease_ms
}

fn canonical_fabric_tool_name(name: &str) -> &str {
    name.strip_prefix("mcp__local_mcp__").unwrap_or(name)
}

fn find_catalog_tool<'a>(catalog: &'a [Value], tool_name: &str) -> Option<(&'a str, &'a Value)> {
    let canonical = canonical_fabric_tool_name(tool_name);
    catalog.iter().find_map(|entry| {
        let entry_name = entry.get("name").and_then(Value::as_str)?;
        if entry_name == tool_name || canonical_fabric_tool_name(entry_name) == canonical {
            Some((entry_name, entry))
        } else {
            None
        }
    })
}

fn is_client_interactive_tool(tool_name: &str) -> bool {
    matches!(
        canonical_fabric_tool_name(tool_name),
        "AskUserQuestion" | "ExitPlanMode" | "EnterPlanMode" | "TodoWrite"
    )
}

fn classify_tool_target_locked(
    state: &FabricState,
    lease_ms: i64,
    now: i64,
    plane: &str,
    tool_name: &str,
) -> FabricToolTarget {
    if let Some(worker) = state
        .workers
        .get(plane)
        .filter(|worker| worker_is_live(worker, lease_ms, now))
    {
        if worker.tools.is_empty() {
            if is_client_interactive_tool(tool_name) {
                return FabricToolTarget::ClientFallback;
            }
            return FabricToolTarget::RemotePlane {
                remote_tool_name: tool_name.to_string(),
                tool_schema: None,
            };
        }
        if let Some((matched_name, entry)) = find_catalog_tool(&worker.tools, tool_name) {
            return FabricToolTarget::RemotePlane {
                remote_tool_name: matched_name.to_string(),
                tool_schema: entry.get("inputSchema").cloned(),
            };
        }
        return FabricToolTarget::ClientFallback;
    }
    if state.endpoints.contains_key(plane) {
        return match state.endpoint_tools.get(plane) {
            Some(ep_tools) => {
                if let Some((matched_name, entry)) = find_catalog_tool(ep_tools, tool_name) {
                    FabricToolTarget::RemotePlane {
                        remote_tool_name: matched_name.to_string(),
                        tool_schema: entry.get("inputSchema").cloned(),
                    }
                } else {
                    FabricToolTarget::ClientFallback
                }
            }
            None => FabricToolTarget::RemotePlane {
                remote_tool_name: tool_name.to_string(),
                tool_schema: None,
            },
        };
    }
    FabricToolTarget::NotInFabric
}

fn worker_call_failed_text(plane_id: &str) -> String {
    format!("execution plane '{plane_id}' worker call timed out or disconnected")
}

fn worker_call_failed_outcome(plane_id: &str) -> FabricToolOutcome {
    error_outcome(worker_call_failed_text(plane_id))
}

fn enqueue_worker_call_locked(
    state: &mut FabricState,
    plane: &str,
    session_id: &str,
    tool_name: String,
    arguments: Value,
) -> (String, oneshot::Receiver<FabricToolOutcome>, Arc<Notify>) {
    state.next_call_seq += 1;
    let call_id = format!("fcall-{}", state.next_call_seq);
    let (sender, receiver) = oneshot::channel();
    let notify = state
        .notifies
        .entry(plane.to_string())
        .or_insert_with(|| Arc::new(Notify::new()))
        .clone();
    let call = PendingCall {
        call_id: call_id.clone(),
        session_id: session_id.to_string(),
        tool_name,
        arguments,
    };
    state
        .pending
        .entry(plane.to_string())
        .or_default()
        .push_back(call);
    state.inflight.insert(
        call_id.clone(),
        InflightCall {
            plane_id: plane.to_string(),
            claimed_by: None,
            sender: Some(sender),
        },
    );
    (call_id, receiver, notify)
}

fn outcome_error_text(outcome: &FabricToolOutcome, plane_id: &str) -> String {
    let parts: Vec<&str> = outcome
        .content
        .iter()
        .filter_map(|item| {
            let kind = item.get("type").and_then(Value::as_str);
            if kind.is_some() && kind != Some("text") {
                return None;
            }
            item.get("text")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|text| !text.is_empty())
        })
        .collect();
    if parts.is_empty() {
        format!("execution plane '{plane_id}' {FABRIC_TOOLS_LIST_METHOD} failed")
    } else {
        parts.join("\n")
    }
}

fn parse_worker_tools_outcome(outcome: &FabricToolOutcome) -> Option<Vec<Value>> {
    for item in &outcome.content {
        let kind = item.get("type").and_then(Value::as_str);
        if kind.is_some() && kind != Some("text") {
            continue;
        }
        let Some(text) = item.get("text").and_then(Value::as_str) else {
            continue;
        };
        let Ok(parsed) = serde_json::from_str::<Value>(text.trim()) else {
            continue;
        };
        match parsed {
            Value::Array(tools) => return Some(tools),
            Value::Object(mut obj) => {
                if let Some(Value::Array(tools)) = obj.remove("tools") {
                    return Some(tools);
                }
            }
            _ => {}
        }
    }
    None
}

fn error_outcome(message: String) -> FabricToolOutcome {
    FabricToolOutcome {
        content: vec![json!({"type": "text", "text": message})],
        is_error: true,
    }
}

fn jsonrpc_error_text(error: &Value) -> String {
    if let Some(text) = error.as_str() {
        return text.to_string();
    }
    if let Some(message) = error.get("message").and_then(Value::as_str) {
        return message.to_string();
    }
    error.to_string()
}

fn build_endpoint_http_client(
    url: &str,
    timeout: Duration,
) -> Result<reqwest::Client, reqwest::Error> {
    let mut builder = reqwest::Client::builder().timeout(timeout);
    if !url_is_non_local(url) {
        builder = builder.no_proxy();
    }
    builder.build()
}

fn parse_mcp_http_json(body_text: &str) -> Result<Value, String> {
    if let Ok(val) = serde_json::from_str::<Value>(body_text) {
        return Ok(val);
    }
    // Support standard Streamable HTTP MCP responses framed as SSE (`data: {...}`).
    let mut last_json = None;
    for line in body_text.lines() {
        let trimmed = line.trim();
        if let Some(payload) = trimmed.strip_prefix("data:") {
            let data = payload.trim();
            if data.is_empty() || data == "[DONE]" {
                continue;
            }
            if let Ok(val) = serde_json::from_str::<Value>(data) {
                last_json = Some(val);
            }
        }
    }
    last_json.ok_or_else(|| "expected JSON-RPC 2.0 response payload".to_string())
}

async fn send_endpoint_jsonrpc(
    client: &reqwest::Client,
    endpoint: &PlaneEndpointSpec,
    auth_mgr: Option<&SshTokenManager>,
    payload: &Value,
    label: &str,
) -> Result<(reqwest::StatusCode, String), String> {
    let initial_token = match auth_mgr {
        Some(mgr) => {
            let tok = mgr
                .get_token(client)
                .await
                .map_err(|err| format!("{label} SSH auth failed: {err}"))?;
            if tok.is_empty() { None } else { Some(tok) }
        }
        None => resolve_plane_endpoint_token(endpoint),
    };

    let mut request = client
        .post(&endpoint.mcp_url)
        .header("accept", "application/json, text/event-stream")
        .json(payload);
    if let Some(token) = &initial_token {
        request = request.bearer_auth(token);
    }
    let response = request
        .send()
        .await
        .map_err(|err| format!("{label} request failed: {err}"))?;
    let status = response.status();
    let body_text = response
        .text()
        .await
        .map_err(|err| format!("{label} response read failed: {err}"))?;

    if status.as_u16() == 401
        && let Some(mgr) = auth_mgr
        && let Ok(refreshed) = mgr.refresh_via_ssh(client).await
    {
        let retry_resp = client
            .post(&endpoint.mcp_url)
            .header("accept", "application/json, text/event-stream")
            .bearer_auth(&refreshed)
            .json(payload)
            .send()
            .await
            .map_err(|err| format!("{label} retry request failed: {err}"))?;
        let retry_status = retry_resp.status();
        let retry_body = retry_resp
            .text()
            .await
            .map_err(|err| format!("{label} retry response read failed: {err}"))?;
        return Ok((retry_status, retry_body));
    }

    Ok((status, body_text))
}

async fn call_endpoint_tool(
    call_id: &str,
    plane_id: &str,
    endpoint: &PlaneEndpointSpec,
    auth_mgr: Option<&SshTokenManager>,
    tool_name: &str,
    arguments: Value,
    timeout: Duration,
) -> FabricToolOutcome {
    let client = match build_endpoint_http_client(&endpoint.mcp_url, timeout) {
        Ok(client) => client,
        Err(err) => {
            return error_outcome(format!(
                "execution plane '{plane_id}' http client error: {err}"
            ));
        }
    };
    let payload = json!({
        "jsonrpc": "2.0",
        "id": call_id,
        "method": "tools/call",
        "params": {
            "name": tool_name,
            "arguments": arguments,
        }
    });
    let (status, body_text) = match send_endpoint_jsonrpc(
        &client,
        endpoint,
        auth_mgr,
        &payload,
        &format!("execution plane '{plane_id}'"),
    )
    .await
    {
        Ok(res) => res,
        Err(err) => return error_outcome(err),
    };
    if !status.is_success() {
        let trimmed = body_text.trim();
        let detail = if trimmed.is_empty() {
            status.as_u16().to_string()
        } else {
            format!("{}: {trimmed}", status.as_u16())
        };
        return error_outcome(format!(
            "execution plane '{plane_id}' remote MCP returned HTTP {detail}"
        ));
    }
    let response_json: Value = match parse_mcp_http_json(&body_text) {
        Ok(value) => value,
        Err(err) => {
            return error_outcome(format!(
                "execution plane '{plane_id}' remote MCP returned invalid JSON: {err}"
            ));
        }
    };
    if let Some(error) = response_json.get("error").filter(|value| !value.is_null()) {
        return error_outcome(format!(
            "execution plane '{plane_id}' remote MCP error: {}",
            jsonrpc_error_text(error)
        ));
    }
    let result = response_json.get("result").cloned().unwrap_or(Value::Null);
    fabric_outcome_from_result(&result)
}

fn fabric_outcome_from_result(result: &Value) -> FabricToolOutcome {
    let is_error = result
        .get("isError")
        .and_then(Value::as_bool)
        .or_else(|| result.get("is_error").and_then(Value::as_bool))
        .unwrap_or(false);
    let content = match result.get("content").and_then(Value::as_array) {
        Some(items) if !items.is_empty() => items.clone(),
        _ => vec![json!({"type": "text", "text": result.to_string()})],
    };
    FabricToolOutcome { content, is_error }
}

fn is_ssh_plane_url(mcp_url: &str) -> bool {
    mcp_url.trim().starts_with("ssh://")
}

fn sanitize_endpoint_tools(tools: Vec<Value>) -> Vec<Value> {
    tools
        .into_iter()
        .map(|tool| match tool {
            Value::Object(mut object) => {
                object.retain(|key, _| !key.starts_with("_molten_"));
                Value::Object(object)
            }
            other => other,
        })
        .collect()
}

fn shell_quote_arg(value: &str) -> String {
    if value == "~" {
        return "\"$HOME\"".to_string();
    }
    if let Some(rest) = value.strip_prefix("~/") {
        return format!("\"$HOME/\"{}", shell_single_quote(rest));
    }
    shell_single_quote(value)
}

fn shell_single_quote(value: &str) -> String {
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

#[derive(Debug, Serialize, Deserialize)]
struct SshCatalogCacheFile {
    plane_id: String,
    mcp_url: String,
    tools: Vec<Value>,
}

fn ssh_catalog_cache_path(cache_dir: &Path, plane_id: &str) -> PathBuf {
    cache_dir.join(format!("{SSH_CATALOG_CACHE_PREFIX}{plane_id}.json"))
}

fn write_ssh_catalog_cache(
    cache_dir: &Path,
    plane_id: &str,
    mcp_url: &str,
    tools: &[Value],
) -> std::io::Result<()> {
    fs::create_dir_all(cache_dir)?;
    let payload = SshCatalogCacheFile {
        plane_id: plane_id.to_string(),
        mcp_url: mcp_url.to_string(),
        tools: tools.to_vec(),
    };
    let bytes = serde_json::to_vec_pretty(&payload).map_err(std::io::Error::other)?;
    fs::write(ssh_catalog_cache_path(cache_dir, plane_id), bytes)
}

fn load_ssh_catalog_cache(cache_dir: &Path, plane_id: &str, mcp_url: &str) -> Option<Vec<Value>> {
    let bytes = fs::read(ssh_catalog_cache_path(cache_dir, plane_id)).ok()?;
    let cached: SshCatalogCacheFile = serde_json::from_slice(&bytes).ok()?;
    if cached.plane_id != plane_id || cached.mcp_url.trim() != mcp_url.trim() {
        return None;
    }
    Some(sanitize_endpoint_tools(cached.tools))
}

fn load_cached_ssh_catalogs_locked(state: &mut FabricState) {
    let Some(cache_dir) = state.ssh_cache_dir.clone() else {
        return;
    };
    let missing: Vec<(String, String)> = state
        .endpoints
        .iter()
        .filter(|(plane_id, endpoint)| {
            is_ssh_plane_url(&endpoint.mcp_url) && !state.endpoint_tools.contains_key(*plane_id)
        })
        .map(|(plane_id, endpoint)| (plane_id.clone(), endpoint.mcp_url.clone()))
        .collect();
    for (plane_id, mcp_url) in missing {
        if let Some(tools) = load_ssh_catalog_cache(&cache_dir, &plane_id, &mcp_url) {
            state.endpoint_tools.insert(plane_id, tools);
        }
    }
}

async fn spawn_ssh_pipe(program: &Path, args: &[String]) -> Result<SshPipe, String> {
    let mut command = Command::new(program);
    command
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    let mut child = command
        .spawn()
        .map_err(|err| format!("failed to spawn ssh program {}: {err}", program.display()))?;
    let stdin = child
        .stdin
        .take()
        .ok_or_else(|| "ssh stdin pipe is unavailable".to_string())?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| "ssh stdout pipe is unavailable".to_string())?;
    let mut pipe = SshPipe {
        child,
        stdin: Some(stdin),
        stdout: BufReader::new(stdout),
        next_id: 2,
    };
    let initialize = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": "2024-11-05",
            "capabilities": {},
            "clientInfo": {
                "name": "molten-fabric-ssh",
                "version": env!("CARGO_PKG_VERSION"),
            },
        },
    });
    if let Err(err) = pipe.send_message(&initialize).await {
        pipe.shutdown().await;
        return Err(format!("ssh MCP initialize write failed: {err}"));
    }
    let response = match pipe.read_response(&json!(1), SSH_CONTROL_TIMEOUT).await {
        Ok(response) => response,
        Err(err) => {
            let message = err.message().to_string();
            pipe.shutdown().await;
            return Err(format!("ssh MCP initialize failed: {message}"));
        }
    };
    if let Some(error) = response.get("error").filter(|value| !value.is_null()) {
        let message = jsonrpc_error_text(error);
        pipe.shutdown().await;
        return Err(format!("ssh MCP initialize error: {message}"));
    }
    let initialized = json!({
        "jsonrpc": "2.0",
        "method": "notifications/initialized",
        "params": {},
    });
    if let Err(err) = pipe.send_message(&initialized).await {
        pipe.shutdown().await;
        return Err(format!("ssh MCP initialized notification failed: {err}"));
    }
    Ok(pipe)
}

async fn send_ssh_rpc(
    pipe: &mut SshPipe,
    method: &str,
    params: Value,
    timeout: Duration,
) -> Result<Value, SshRpcError> {
    let id = pipe.next_id;
    pipe.next_id += 1;
    let request = json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": method,
        "params": params,
    });
    pipe.send_message(&request)
        .await
        .map_err(SshRpcError::Transport)?;
    pipe.read_response(&json!(id), timeout).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::Router;
    use axum::routing::post;
    use tokio::net::TcpListener;

    #[cfg(unix)]
    const FAKE_SSH_SCRIPT: &str = r#"#!/usr/bin/env python3
import json
import sys

LOG_PATH = __LOG_PATH__
CATALOG_PATH = __CATALOG_PATH__


def append_argv(argv):
    with open(LOG_PATH, "a", encoding="utf-8") as handle:
        handle.write(json.dumps({"argv": argv}) + "\n")


def main():
    append_argv(sys.argv[1:])
    with open(CATALOG_PATH, "r", encoding="utf-8") as handle:
        tools = json.load(handle)
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            message = json.loads(line)
        except Exception:
            continue
        message_id = message.get("id")
        if message_id is None:
            continue
        method = message.get("method")
        if method == "initialize":
            response = {
                "jsonrpc": "2.0",
                "id": message_id,
                "result": {
                    "protocolVersion": "2024-11-05",
                    "capabilities": {},
                    "serverInfo": {"name": "fake-ssh", "version": "0.1"},
                },
            }
        elif method == "tools/list":
            response = {"jsonrpc": "2.0", "id": message_id, "result": {"tools": tools}}
        elif method == "tools/call":
            params = message.get("params") or {}
            text = "ssh:" + str(params.get("name", "")) + ":" + json.dumps(
                params.get("arguments"), sort_keys=True
            )
            response = {
                "jsonrpc": "2.0",
                "id": message_id,
                "result": {"content": [{"type": "text", "text": text}], "isError": False},
            }
        else:
            response = {
                "jsonrpc": "2.0",
                "id": message_id,
                "error": {"code": -32601, "message": "unknown method"},
            }
        sys.stdout.write(json.dumps(response) + "\n")
        sys.stdout.flush()


if __name__ == "__main__":
    main()
"#;

    #[cfg(unix)]
    struct FakeSshProgram {
        _dir: tempfile::TempDir,
        program: PathBuf,
        log_path: PathBuf,
    }

    #[cfg(unix)]
    impl FakeSshProgram {
        fn new(tools: &Value) -> Self {
            let dir = tempfile::tempdir().expect("fake ssh tempdir");
            let program = dir.path().join("fake-ssh.py");
            let log_path = dir.path().join("spawns.jsonl");
            let catalog_path = dir.path().join("catalog.json");
            std::fs::write(
                &catalog_path,
                serde_json::to_vec(tools).expect("serialize catalog"),
            )
            .expect("write catalog");
            let log_literal = serde_json::to_string(&log_path.to_string_lossy().into_owned())
                .expect("log path literal");
            let catalog_literal =
                serde_json::to_string(&catalog_path.to_string_lossy().into_owned())
                    .expect("catalog path literal");
            let script = FAKE_SSH_SCRIPT
                .replace("__LOG_PATH__", &log_literal)
                .replace("__CATALOG_PATH__", &catalog_literal);
            std::fs::write(&program, script).expect("write fake ssh script");
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o755))
                    .expect("chmod fake ssh");
            }
            Self {
                _dir: dir,
                program,
                log_path,
            }
        }

        fn program(&self) -> PathBuf {
            self.program.clone()
        }

        fn spawn_argv(&self) -> Vec<Vec<String>> {
            let Ok(text) = std::fs::read_to_string(&self.log_path) else {
                return Vec::new();
            };
            text.lines()
                .filter_map(|line| {
                    let value: Value = serde_json::from_str(line).ok()?;
                    let argv = value.get("argv")?.as_array()?;
                    Some(
                        argv.iter()
                            .filter_map(|item| item.as_str().map(str::to_string))
                            .collect(),
                    )
                })
                .collect()
        }

        fn spawn_count(&self) -> usize {
            self.spawn_argv().len()
        }
    }

    fn ssh_endpoint(plane_id: &str, mcp_url: &str) -> PlaneEndpointSpec {
        PlaneEndpointSpec {
            plane_id: plane_id.to_string(),
            mcp_url: mcp_url.to_string(),
            auth_env: None,
            token: None,
            ssh_key: None,
            ssh_auth: Some(true),
        }
    }

    fn argv_flag_value<'a>(argv: &'a [String], flag: &str) -> Option<&'a str> {
        let index = argv.iter().position(|item| item == flag)?;
        argv.get(index + 1).map(String::as_str)
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn wo_02_3_refresh_all_endpoints_skips_ssh_cold_wakeup() {
        let ssh = FakeSshProgram::new(&json!([
            {
                "name": "Read",
                "inputSchema": {
                    "type": "object",
                    "properties": { "file_path": { "type": "string" } }
                }
            }
        ]));
        let cache = tempfile::tempdir().expect("cache dir");
        let fabric = ExecutionFabricRegistry::new();
        fabric.set_ssh_program(ssh.program());
        fabric.set_ssh_auth_defaults(
            Some("/tmp/molten_hint_id_ed25519".to_string()),
            Some(cache.path().to_path_buf()),
        );
        fabric.set_endpoints(vec![ssh_endpoint(
            "cold_plane",
            "ssh://alice@builder.example/~/work/proj?harness=qodercli",
        )]);

        fabric.refresh_all_endpoints().await;

        assert_eq!(
            ssh.spawn_count(),
            0,
            "refresh_all_endpoints must not wake cold ssh endpoints"
        );
        assert!(!fabric.has_warm_ssh_session("cold_plane"));
        assert!(!fabric.has_endpoint_catalog("cold_plane"));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn wo_02_3_dispatch_twice_cold_wakes_once_and_reuses_warm_pipe() {
        let ssh = FakeSshProgram::new(&json!([
            {
                "name": "Read",
                "inputSchema": {
                    "type": "object",
                    "properties": { "file_path": { "type": "string" } }
                }
            }
        ]));
        let cache = tempfile::tempdir().expect("cache dir");
        let fabric = ExecutionFabricRegistry::new();
        fabric.set_ssh_program(ssh.program());
        fabric.set_ssh_idle_timeout(Duration::from_secs(30));
        fabric.set_ssh_auth_defaults(None, Some(cache.path().to_path_buf()));
        fabric.set_endpoints(vec![ssh_endpoint(
            "cold_dispatch",
            "ssh://alice@builder.example/~/work/proj?harness=claude",
        )]);

        assert!(!fabric.has_endpoint_catalog("cold_dispatch"));
        let first = fabric
            .dispatch_tool_call(
                "cold_dispatch",
                "sess-1",
                "Read",
                json!({ "file_path": "a.rs" }),
                Duration::from_secs(2),
            )
            .await
            .expect("first dispatch wakes ssh endpoint");
        assert!(!first.is_error, "unexpected error outcome: {first:?}");
        assert_eq!(
            first.content[0]["text"],
            json!("ssh:Read:{\"file_path\": \"a.rs\"}")
        );
        let second = fabric
            .dispatch_tool_call(
                "cold_dispatch",
                "sess-1",
                "Read",
                json!({ "file_path": "b.rs" }),
                Duration::from_secs(2),
            )
            .await
            .expect("second dispatch reuses warm pipe");
        assert!(!second.is_error);
        assert_eq!(
            second.content[0]["text"],
            json!("ssh:Read:{\"file_path\": \"b.rs\"}")
        );

        assert_eq!(
            ssh.spawn_count(),
            1,
            "two consecutive dispatches must cold wake once and reuse the warm ssh pipe"
        );
        assert!(fabric.has_warm_ssh_session("cold_dispatch"));
        assert!(fabric.has_endpoint_catalog("cold_dispatch"));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn wo_02_3_ssh_warm_pipe_reuse_idle_reap_and_catalog_cache() {
        let ssh = FakeSshProgram::new(&json!([
            {
                "name": "Read",
                "description": "Read a file",
                "inputSchema": {
                    "type": "object",
                    "properties": { "file_path": { "type": "string" } }
                }
            },
            {
                "name": "Bash",
                "description": "Run a command",
                "inputSchema": {
                    "type": "object",
                    "properties": { "command": { "type": "string" } }
                }
            }
        ]));
        let cache = tempfile::tempdir().expect("cache dir");
        let endpoint = PlaneEndpointSpec {
            plane_id: "cold_c".to_string(),
            mcp_url:
                "ssh://alice@builder.example:2222/~/work/proj?harness=qodercli&bin=/opt/molten"
                    .to_string(),
            auth_env: None,
            token: None,
            ssh_key: Some("/tmp/molten_explicit_key".to_string()),
            ssh_auth: Some(true),
        };
        let fabric = ExecutionFabricRegistry::new();
        fabric.set_ssh_program(ssh.program());
        fabric.set_ssh_idle_timeout(Duration::from_millis(200));
        fabric.set_ssh_auth_defaults(
            Some("/tmp/molten_hint_key".to_string()),
            Some(cache.path().to_path_buf()),
        );
        fabric.set_endpoints(vec![endpoint.clone()]);

        // (1) pure chat refresh must not wake the cold ssh endpoint
        fabric.refresh_all_endpoints().await;
        assert_eq!(ssh.spawn_count(), 0);
        assert!(!fabric.has_warm_ssh_session("cold_c"));

        // (2) explicit refresh cold-wakes once and reuses the warm pipe afterwards
        let listed = fabric
            .refresh_endpoint_tools("cold_c")
            .await
            .expect("ssh tools/list");
        assert_eq!(listed.len(), 2);
        assert_eq!(ssh.spawn_count(), 1);
        assert!(fabric.has_warm_ssh_session("cold_c"));
        assert!(fabric.has_endpoint_catalog("cold_c"));
        assert_eq!(fabric.plane_tools("cold_c").len(), 2);

        let spawns = ssh.spawn_argv();
        let argv = &spawns[0];
        assert_eq!(argv.first().map(String::as_str), Some("-T"));
        assert_eq!(argv_flag_value(argv, "-o"), Some("BatchMode=yes"));
        assert_eq!(argv_flag_value(argv, "-p"), Some("2222"));
        assert_eq!(
            argv_flag_value(argv, "-i"),
            Some("/tmp/molten_explicit_key")
        );
        let separator = argv
            .iter()
            .position(|item| item == "--")
            .expect("ssh argv separator --");
        assert_eq!(
            argv.get(separator + 1).map(String::as_str),
            Some("alice@builder.example")
        );
        let remote_command = argv.get(separator + 2).expect("remote command argument");
        assert!(
            remote_command.contains("'/opt/molten' mcp-harness"),
            "unexpected remote command: {remote_command}"
        );
        assert!(
            remote_command.contains("--harness 'qodercli'"),
            "unexpected remote command: {remote_command}"
        );
        assert!(
            remote_command.contains("--workspace \"$HOME/\"'work/proj'"),
            "unexpected remote command: {remote_command}"
        );
        assert!(
            remote_command.contains("--idle-timeout-secs 1"),
            "unexpected remote command: {remote_command}"
        );

        for (tool, arguments) in [
            ("Read", json!({ "file_path": "a.rs" })),
            ("Bash", json!({ "command": "echo hi" })),
        ] {
            let outcome = fabric
                .dispatch_tool_call("cold_c", "sess-1", tool, arguments, Duration::from_secs(2))
                .await
                .expect("ssh tool call");
            assert!(!outcome.is_error, "unexpected error outcome: {outcome:?}");
            assert!(
                outcome.content[0]["text"]
                    .as_str()
                    .is_some_and(|text| text.starts_with(&format!("ssh:{tool}:")))
            );
        }
        assert_eq!(
            ssh.spawn_count(),
            1,
            "warm ssh pipe must be reused across consecutive tool calls"
        );
        assert!(fabric.has_warm_ssh_session("cold_c"));

        // (3) idle reap closes the warm child but keeps the catalog cache
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while fabric.has_warm_ssh_session("cold_c") {
            assert!(
                tokio::time::Instant::now() < deadline,
                "warm ssh session was not reaped after idle timeout"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(fabric.has_endpoint_catalog("cold_c"));
        assert_eq!(fabric.plane_tools("cold_c").len(), 2);
        assert!(matches!(
            fabric.classify_tool_target("cold_c", "Read"),
            FabricToolTarget::RemotePlane { ref remote_tool_name, .. } if remote_tool_name == "Read"
        ));
        assert_eq!(
            ssh.spawn_count(),
            1,
            "cached catalog hits after idle reap must not wake the cold ssh endpoint"
        );

        // catalog cache survives a registry restart with zero wakeups
        let restarted = ExecutionFabricRegistry::new();
        restarted.set_ssh_program(ssh.program());
        restarted.set_ssh_idle_timeout(Duration::from_millis(200));
        restarted.set_ssh_auth_defaults(None, Some(cache.path().to_path_buf()));
        restarted.set_endpoints(vec![endpoint]);
        assert!(restarted.has_endpoint_catalog("cold_c"));
        assert_eq!(restarted.plane_tools("cold_c").len(), 2);
        assert!(matches!(
            restarted.classify_tool_target("cold_c", "Bash"),
            FabricToolTarget::RemotePlane { ref remote_tool_name, .. } if remote_tool_name == "Bash"
        ));
        assert!(!restarted.has_warm_ssh_session("cold_c"));
        assert_eq!(ssh.spawn_count(), 1);

        // a subsequent real tool call cold-wakes again
        let outcome = restarted
            .dispatch_tool_call(
                "cold_c",
                "sess-2",
                "Read",
                json!({ "file_path": "c.rs" }),
                Duration::from_secs(2),
            )
            .await
            .expect("cold re-wake on dispatch");
        assert!(!outcome.is_error);
        assert_eq!(ssh.spawn_count(), 2);
        assert!(restarted.has_warm_ssh_session("cold_c"));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn wo_02_3_seed_endpoint_tools_persists_and_set_endpoints_retires_warm_ssh() {
        let ssh = FakeSshProgram::new(&json!([
            {
                "name": "Read",
                "inputSchema": {
                    "type": "object",
                    "properties": { "file_path": { "type": "string" } }
                }
            }
        ]));
        let cache = tempfile::tempdir().expect("cache dir");
        let endpoint = ssh_endpoint("seed_plane", "ssh://dev@seed.example/~/seed");

        let fabric = ExecutionFabricRegistry::new();
        fabric.set_ssh_program(ssh.program());
        fabric.set_ssh_idle_timeout(Duration::from_secs(60));
        fabric.set_ssh_auth_defaults(None, Some(cache.path().to_path_buf()));
        fabric.set_endpoints(vec![endpoint.clone()]);
        assert!(!fabric.has_endpoint_catalog("seed_plane"));

        fabric.seed_endpoint_tools("missing_plane", vec![json!({ "name": "Nope" })]);
        assert!(!fabric.has_endpoint_catalog("missing_plane"));

        let seeded = vec![json!({
            "name": "Read",
            "inputSchema": {
                "type": "object",
                "properties": { "file_path": { "type": "string" } }
            }
        })];
        fabric.seed_endpoint_tools("seed_plane", seeded.clone());
        assert!(fabric.has_endpoint_catalog("seed_plane"));
        assert_eq!(fabric.plane_tools("seed_plane"), seeded);
        assert!(!fabric.has_warm_ssh_session("seed_plane"));
        assert_eq!(ssh.spawn_count(), 0);

        let reloaded = ExecutionFabricRegistry::new();
        reloaded.set_ssh_auth_defaults(None, Some(cache.path().to_path_buf()));
        reloaded.set_endpoints(vec![endpoint.clone()]);
        assert!(reloaded.has_endpoint_catalog("seed_plane"));
        assert_eq!(reloaded.plane_tools("seed_plane"), seeded);
        assert!(!reloaded.has_warm_ssh_session("seed_plane"));
        assert_eq!(ssh.spawn_count(), 0);

        let listed = fabric
            .refresh_endpoint_tools("seed_plane")
            .await
            .expect("warm ssh session");
        assert_eq!(listed.len(), 1);
        assert_eq!(ssh.spawn_count(), 1);
        assert!(fabric.has_warm_ssh_session("seed_plane"));

        fabric.set_endpoints(vec![endpoint.clone()]);
        assert!(
            fabric.has_warm_ssh_session("seed_plane"),
            "re-setting identical endpoints must keep the warm ssh session"
        );

        let mut changed = endpoint.clone();
        changed.mcp_url = "ssh://dev@seed.example:2200/~/seed-other".to_string();
        fabric.set_endpoints(vec![changed]);
        assert!(
            !fabric.has_warm_ssh_session("seed_plane"),
            "mcp_url change must retire the warm ssh session"
        );
        assert!(
            !fabric.has_endpoint_catalog("seed_plane"),
            "mcp_url change must drop the mismatched catalog cache"
        );

        let _ = fabric
            .refresh_endpoint_tools("seed_plane")
            .await
            .expect("re-wake after url change");
        assert!(fabric.has_warm_ssh_session("seed_plane"));
        assert_eq!(ssh.spawn_count(), 2);

        fabric.set_endpoints(vec![]);
        assert!(
            !fabric.has_warm_ssh_session("seed_plane"),
            "removing the endpoint must retire the warm ssh session"
        );
    }

    #[tokio::test]
    async fn dispatch_falls_back_to_none_for_client_only_ui_tools_not_in_plane_catalog() {
        let fabric = ExecutionFabricRegistry::new();
        fabric
            .register_worker(
                "exec_c",
                "worker-c",
                vec![
                    json!({ "name": "Read" }),
                    json!({ "name": "Edit" }),
                    json!({ "name": "Bash" }),
                ],
            )
            .expect("register worker");

        for ui_tool in [
            "AskUserQuestion",
            "ExitPlanMode",
            "TodoWrite",
            "mcp__local_mcp__AskUserQuestion",
        ] {
            assert_eq!(
                fabric.classify_tool_target("exec_c", ui_tool),
                FabricToolTarget::ClientFallback
            );
            let fallback = fabric
                .dispatch_tool_call(
                    "exec_c",
                    "sess-1",
                    ui_tool,
                    json!({ "question": "tag?" }),
                    Duration::from_millis(50),
                )
                .await;
            assert!(
                fallback.is_none(),
                "client-only UI tool {ui_tool} not advertised by C must fall back to A"
            );
        }
        assert!(matches!(
            fabric.classify_tool_target("exec_c", "mcp__local_mcp__Read"),
            FabricToolTarget::RemotePlane { ref remote_tool_name, .. } if remote_tool_name == "Read"
        ));
    }

    #[tokio::test]
    async fn cold_endpoint_refreshes_catalog_and_rejects_unlisted_client_ui_tools() {
        let app = Router::new().route(
            "/mcp",
            post(|body: axum::Json<Value>| async move {
                let id = body.get("id").cloned().unwrap_or(json!(1));
                let method = body.get("method").and_then(Value::as_str).unwrap_or("");
                match method {
                    "tools/list" => axum::Json(json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "tools": [
                                { "name": "Read", "inputSchema": { "type": "object", "properties": { "file_path": { "type": "string" } } } }
                            ]
                        }
                    })),
                    "tools/call" => {
                        let name = body["params"]["name"].as_str().unwrap_or("");
                        axum::Json(json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "content": [{ "type": "text", "text": format!("ep:{name}") }],
                                "isError": false
                            }
                        }))
                    }
                    _ => axum::Json(json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "error": { "code": -32601, "message": "not found" }
                    })),
                }
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let fabric = ExecutionFabricRegistry::new();
        fabric.set_endpoints(vec![PlaneEndpointSpec {
            plane_id: "gpu_ep".to_string(),
            mcp_url: format!("http://{addr}/mcp"),
            auth_env: None,
            token: None,
            ssh_key: None,
            ssh_auth: None,
        }]);

        assert!(!fabric.has_endpoint_catalog("gpu_ep"));
        let ui_fallback = fabric
            .dispatch_tool_call(
                "gpu_ep",
                "sess-cold",
                "AskUserQuestion",
                json!({ "question": "confirm?" }),
                Duration::from_secs(2),
            )
            .await;
        assert!(
            ui_fallback.is_none(),
            "cold endpoint must refresh tools/list first and return None for unlisted client UI tool"
        );
        assert!(fabric.has_endpoint_catalog("gpu_ep"));

        let read_out = fabric
            .dispatch_tool_call(
                "gpu_ep",
                "sess-cold",
                "Read",
                json!({ "file_path": "a.rs" }),
                Duration::from_secs(2),
            )
            .await
            .expect("Read dispatched to endpoint");
        assert!(!read_out.is_error);
        assert_eq!(read_out.content[0]["text"], json!("ep:Read"));

        server.abort();
    }

    async fn poll_until_claimed(
        fabric: &ExecutionFabricRegistry,
        plane: &str,
        worker: &str,
    ) -> PendingFabricToolCall {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        loop {
            if let Some(call) = fabric
                .poll_next_call(plane, worker, Duration::from_millis(20))
                .await
                .expect("worker poll")
            {
                return call;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "no fabric call claimed by worker {worker} on plane {plane}"
            );
        }
    }

    async fn wait_until_queued(fabric: &ExecutionFabricRegistry, plane: &str) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        loop {
            let queued = {
                let state = fabric.lock_state();
                state
                    .pending
                    .get(plane)
                    .is_some_and(|queue| !queue.is_empty())
            };
            if queued {
                return;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "dispatch did not queue a pending call on plane {plane}"
            );
            tokio::task::yield_now().await;
        }
    }

    #[tokio::test]
    async fn wo_02_4_reconnect_supersede_fails_fast_inflight_call_with_reconnect_error() {
        let fabric = ExecutionFabricRegistry::new();
        fabric
            .register_worker(
                "exec_reconnect",
                "worker-a",
                vec![json!({ "name": "Read" })],
            )
            .expect("register worker-a");

        let dispatch_fabric = fabric.clone();
        let dispatch_task = tokio::spawn(async move {
            dispatch_fabric
                .dispatch_tool_call(
                    "exec_reconnect",
                    "sess-1",
                    "Read",
                    json!({ "file_path": "a.rs" }),
                    Duration::from_secs(5),
                )
                .await
        });
        let claimed = poll_until_claimed(&fabric, "exec_reconnect", "worker-a").await;

        let reconnect_started = Instant::now();
        fabric
            .register_worker(
                "exec_reconnect",
                "worker-b",
                vec![json!({ "name": "Read" })],
            )
            .expect("register worker-b");
        let outcome = tokio::time::timeout(Duration::from_millis(50), dispatch_task)
            .await
            .expect("superseded worker in-flight call must fail fast within 50ms")
            .expect("dispatch task join")
            .expect("dispatch outcome");
        let elapsed_ms = reconnect_started.elapsed().as_millis();
        assert!(
            elapsed_ms < 50,
            "reconnect fail-fast took {elapsed_ms}ms, expected < 50ms"
        );
        assert!(outcome.is_error, "unexpected outcome: {outcome:?}");
        let text = outcome.content[0]["text"].as_str().unwrap_or_default();
        assert!(
            text.contains(ERR_WORKER_RECONNECTED),
            "orphaned call must fail with ERR_WORKER_RECONNECTED: {text}"
        );
        assert!(
            text.contains("worker-a") && text.contains("worker-b"),
            "reconnect error must name superseded and new worker: {text}"
        );
        assert!(
            fabric
                .complete_call(
                    &claimed.call_id,
                    "worker-a",
                    FabricToolOutcome {
                        content: vec![json!({ "type": "text", "text": "late-worker-a" })],
                        is_error: false,
                    },
                )
                .is_err(),
            "superseded worker must not be able to complete an orphaned call"
        );
    }

    #[tokio::test]
    async fn wo_02_4_same_worker_catalog_refresh_keeps_inflight_call_alive() {
        let fabric = ExecutionFabricRegistry::new();
        fabric
            .register_worker("exec_refresh", "worker-a", vec![json!({ "name": "Read" })])
            .expect("register worker-a");

        let dispatch_fabric = fabric.clone();
        let dispatch_task = tokio::spawn(async move {
            dispatch_fabric
                .dispatch_tool_call(
                    "exec_refresh",
                    "sess-1",
                    "Read",
                    json!({ "file_path": "b.rs" }),
                    Duration::from_secs(5),
                )
                .await
        });
        let claimed = poll_until_claimed(&fabric, "exec_refresh", "worker-a").await;

        fabric
            .register_worker(
                "exec_refresh",
                "worker-a",
                vec![json!({ "name": "Read" }), json!({ "name": "Edit" })],
            )
            .expect("same worker catalog refresh");

        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(
            !dispatch_task.is_finished(),
            "same worker catalog refresh must not interrupt its in-flight call"
        );
        fabric
            .complete_call(
                &claimed.call_id,
                "worker-a",
                FabricToolOutcome {
                    content: vec![json!({ "type": "text", "text": "worker-a-inflight-ok" })],
                    is_error: false,
                },
            )
            .expect("complete in-flight call after catalog refresh");
        let outcome = dispatch_task
            .await
            .expect("dispatch task join")
            .expect("dispatch outcome");
        assert!(!outcome.is_error, "unexpected outcome: {outcome:?}");
        assert_eq!(outcome.content[0]["text"], json!("worker-a-inflight-ok"));
    }

    #[tokio::test]
    async fn wo_02_4_unclaimed_pending_call_survives_reconnect_for_new_worker() {
        let fabric = ExecutionFabricRegistry::new();
        fabric
            .register_worker("exec_queue", "worker-a", vec![json!({ "name": "Read" })])
            .expect("register worker-a");

        let dispatch_fabric = fabric.clone();
        let dispatch_task = tokio::spawn(async move {
            dispatch_fabric
                .dispatch_tool_call(
                    "exec_queue",
                    "sess-1",
                    "Read",
                    json!({ "file_path": "c.rs" }),
                    Duration::from_secs(5),
                )
                .await
        });
        wait_until_queued(&fabric, "exec_queue").await;

        fabric
            .register_worker("exec_queue", "worker-b", vec![json!({ "name": "Read" })])
            .expect("register worker-b");

        assert!(
            fabric
                .poll_next_call("exec_queue", "worker-a", Duration::from_millis(20))
                .await
                .is_err(),
            "superseded worker must not poll after reconnection"
        );
        let claimed = poll_until_claimed(&fabric, "exec_queue", "worker-b").await;
        assert_eq!(claimed.tool_name, "Read");
        fabric
            .complete_call(
                &claimed.call_id,
                "worker-b",
                FabricToolOutcome {
                    content: vec![json!({ "type": "text", "text": "worker-b-ok" })],
                    is_error: false,
                },
            )
            .expect("complete queued call from worker-b");
        let outcome = dispatch_task
            .await
            .expect("dispatch task join")
            .expect("dispatch outcome");
        assert!(!outcome.is_error, "unexpected outcome: {outcome:?}");
        assert_eq!(outcome.content[0]["text"], json!("worker-b-ok"));
    }

    #[test]
    fn wo_02_4_cold_empty_catalog_worker_routes_client_ui_tools_to_client_fallback() {
        let fabric = ExecutionFabricRegistry::new();
        fabric
            .register_worker("cold_plane", "worker-cold", Vec::new())
            .expect("register cold worker");
        for ui_tool in [
            "AskUserQuestion",
            "ExitPlanMode",
            "EnterPlanMode",
            "TodoWrite",
            "mcp__local_mcp__AskUserQuestion",
        ] {
            assert_eq!(
                fabric.classify_tool_target("cold_plane", ui_tool),
                FabricToolTarget::ClientFallback,
                "cold empty-catalog worker must fall back client UI tool {ui_tool}"
            );
        }
        assert!(matches!(
            fabric.classify_tool_target("cold_plane", "Read"),
            FabricToolTarget::RemotePlane { ref remote_tool_name, .. } if remote_tool_name == "Read"
        ));
    }

    #[tokio::test]
    async fn wo_01_2_refresh_worker_tools_populates_empty_cold_catalog() {
        let expected = vec![
            json!({
                "name": "Read",
                "inputSchema": {
                    "type": "object",
                    "properties": { "file_path": { "type": "string" } }
                }
            }),
            json!({
                "name": "Bash",
                "inputSchema": {
                    "type": "object",
                    "properties": { "command": { "type": "string" } }
                }
            }),
        ];
        let fabric = ExecutionFabricRegistry::new();
        fabric
            .register_worker("cold_probe", "worker-cold", Vec::new())
            .expect("register cold worker");
        assert!(fabric.plane_tools("cold_probe").is_empty());

        let refresh_fabric = fabric.clone();
        let refresh_task =
            tokio::spawn(async move { refresh_fabric.refresh_worker_tools("cold_probe").await });
        let claimed = poll_until_claimed(&fabric, "cold_probe", "worker-cold").await;
        assert_eq!(FABRIC_TOOLS_LIST_METHOD, "__molten/tools_list");
        assert_eq!(claimed.tool_name, "__molten/tools_list");
        assert_eq!(claimed.arguments, json!({}));

        fabric
            .complete_call(
                &claimed.call_id,
                "worker-cold",
                FabricToolOutcome {
                    content: vec![json!({
                        "type": "text",
                        "text": json!({ "tools": expected }).to_string(),
                    })],
                    is_error: false,
                },
            )
            .expect("complete tools_list probe");

        let refreshed = refresh_task
            .await
            .expect("refresh task join")
            .expect("refresh worker tools succeeds");
        assert_eq!(refreshed, expected);
        assert_eq!(fabric.plane_tools("cold_probe"), expected);

        let cached = tokio::time::timeout(
            Duration::from_millis(50),
            fabric.refresh_worker_tools("cold_probe"),
        )
        .await
        .expect("cached refresh returns immediately")
        .expect("cached refresh succeeds");
        assert_eq!(cached, expected);
        assert!(
            fabric
                .lock_state()
                .pending
                .get("cold_probe")
                .is_none_or(VecDeque::is_empty),
            "second refresh must not enqueue another probe"
        );

        let array_tools = vec![json!({ "name": "Read" }), json!({ "name": "Edit" })];
        fabric
            .register_worker("cold_array", "worker-array", Vec::new())
            .expect("register cold array worker");
        let array_fabric = fabric.clone();
        let array_task =
            tokio::spawn(async move { array_fabric.refresh_worker_tools("cold_array").await });
        let array_claimed = poll_until_claimed(&fabric, "cold_array", "worker-array").await;
        assert_eq!(array_claimed.tool_name, "__molten/tools_list");
        fabric
            .complete_call(
                &array_claimed.call_id,
                "worker-array",
                FabricToolOutcome {
                    content: vec![json!({
                        "type": "text",
                        "text": serde_json::to_string(&array_tools).expect("serialize array tools"),
                    })],
                    is_error: false,
                },
            )
            .expect("complete array tools_list probe");
        let array_refreshed = array_task
            .await
            .expect("array refresh task join")
            .expect("array refresh succeeds");
        assert_eq!(array_refreshed, array_tools);
        assert_eq!(fabric.plane_tools("cold_array"), array_tools);

        let newer_tools = vec![json!({ "name": "Write" })];
        fabric
            .register_worker("cold_race", "worker-race", Vec::new())
            .expect("register race worker");
        let race_fabric = fabric.clone();
        let race_task =
            tokio::spawn(async move { race_fabric.refresh_worker_tools("cold_race").await });
        let race_claimed = poll_until_claimed(&fabric, "cold_race", "worker-race").await;
        fabric
            .register_worker("cold_race", "worker-race", newer_tools.clone())
            .expect("concurrent catalog update");
        fabric
            .complete_call(
                &race_claimed.call_id,
                "worker-race",
                FabricToolOutcome {
                    content: vec![json!({
                        "type": "text",
                        "text": json!([{ "name": "OldTool" }]).to_string(),
                    })],
                    is_error: false,
                },
            )
            .expect("complete stale probe");
        let race_refreshed = race_task
            .await
            .expect("race refresh task join")
            .expect("race refresh returns updated catalog");
        assert_eq!(race_refreshed, newer_tools);
        assert_eq!(fabric.plane_tools("cold_race"), newer_tools);
    }

    #[tokio::test]
    async fn wo_01_2_refresh_worker_tools_propagates_worker_error_and_offline() {
        let fabric = ExecutionFabricRegistry::new();
        let offline_err = fabric
            .refresh_worker_tools("offline_plane")
            .await
            .expect_err("offline plane must fail");
        assert!(
            offline_err.contains("no live execution plane worker")
                && offline_err.contains("offline_plane"),
            "unexpected offline error: {offline_err}"
        );

        let expired_fabric = ExecutionFabricRegistry::with_worker_lease_ms(-1);
        expired_fabric
            .register_worker("expired_plane", "worker-old", Vec::new())
            .expect("register expired worker");
        let expired_err = expired_fabric
            .refresh_worker_tools("expired_plane")
            .await
            .expect_err("expired worker must fail");
        assert!(
            expired_err.contains("no live execution plane worker")
                && expired_err.contains("expired_plane"),
            "unexpected expired error: {expired_err}"
        );

        fabric
            .register_worker("err_worker_plane", "worker-err", Vec::new())
            .expect("register error worker");
        let err_fabric = fabric.clone();
        let err_task =
            tokio::spawn(async move { err_fabric.refresh_worker_tools("err_worker_plane").await });
        let claimed = poll_until_claimed(&fabric, "err_worker_plane", "worker-err").await;
        assert_eq!(claimed.tool_name, "__molten/tools_list");
        fabric
            .complete_call(
                &claimed.call_id,
                "worker-err",
                FabricToolOutcome {
                    content: vec![json!({
                        "type": "text",
                        "text": "harness boot failed: missing auth",
                    })],
                    is_error: true,
                },
            )
            .expect("complete error probe");
        let worker_err = err_task
            .await
            .expect("error task join")
            .expect_err("worker is_error must propagate");
        assert!(
            worker_err.contains("harness boot failed: missing auth"),
            "unexpected worker error: {worker_err}"
        );
        assert!(fabric.plane_tools("err_worker_plane").is_empty());

        fabric
            .register_worker("reconnect_probe", "worker-a", Vec::new())
            .expect("register worker-a");
        let rec_fabric = fabric.clone();
        let rec_task =
            tokio::spawn(async move { rec_fabric.refresh_worker_tools("reconnect_probe").await });
        let _ = poll_until_claimed(&fabric, "reconnect_probe", "worker-a").await;
        fabric
            .register_worker(
                "reconnect_probe",
                "worker-b",
                vec![json!({ "name": "Read" })],
            )
            .expect("supersede worker-a");
        let rec_err = tokio::time::timeout(Duration::from_millis(50), rec_task)
            .await
            .expect("reconnect fail-fast within 50ms")
            .expect("reconnect task join")
            .expect_err("superseded probe must fail");
        assert!(
            rec_err.contains(ERR_WORKER_RECONNECTED),
            "unexpected reconnect error: {rec_err}"
        );
    }

    #[tokio::test]
    async fn wo_01_2_dispatch_tool_call_forwards_arguments_and_returns_worker_outcome() {
        let fabric = ExecutionFabricRegistry::new();
        fabric
            .register_worker(
                "dispatch_plane",
                "worker-dispatch",
                vec![json!({ "name": "echo_tool" })],
            )
            .expect("register dispatch worker");

        let args = json!({"path": "alpha.txt", "count": 42});
        let dispatch_fabric = fabric.clone();
        let dispatch_args = args.clone();
        let dispatch_task = tokio::spawn(async move {
            dispatch_fabric
                .dispatch_tool_call(
                    "dispatch_plane",
                    "sess-dispatch",
                    "echo_tool",
                    dispatch_args,
                    Duration::from_secs(2),
                )
                .await
        });

        let claimed = poll_until_claimed(&fabric, "dispatch_plane", "worker-dispatch").await;
        assert_eq!(claimed.tool_name, "echo_tool");
        assert_eq!(claimed.arguments, args);

        fabric
            .complete_call(
                &claimed.call_id,
                "worker-dispatch",
                FabricToolOutcome {
                    content: vec![json!({
                        "type": "text",
                        "text": "worker-ok-payload",
                    })],
                    is_error: false,
                },
            )
            .expect("complete worker call");

        let outcome = dispatch_task
            .await
            .expect("dispatch task join")
            .expect("dispatch returns Some outcome");
        assert!(!outcome.is_error, "expected worker success outcome");
        assert_eq!(outcome.content[0]["text"], json!("worker-ok-payload"));
    }
}
