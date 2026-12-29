//! Execution fabric registry: reverse plane-worker registration with long-poll
//! dispatch and forward standard HTTP MCP endpoint calls.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use crate::harness_exec::{ColdHarnessConfig, ColdHarnessKind, HarnessMcpExecutor};
use molten_core::planes::{
    PlaneEndpointSpec, SshPlaneTarget, endpoint_workspace_hint, is_subagent_orchestration_tool,
    is_valid_plane_id, parse_local_harness_plane_url, parse_mcp_tool_namespace,
    parse_ssh_plane_url, resolve_plane_endpoint_token, validate_plane_endpoints,
};
use molten_core::ssh_auth::{SshTokenManager, url_is_non_local, url_origin};
use molten_core::store::{StateDb, now_ms};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PlaneExecutionPhase {
    Cold,
    Waking,
    WarmIdle,
    Busy,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PlaneExecutionState {
    pub plane_id: String,
    pub phase: PlaneExecutionPhase,
    pub inflight_calls: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub endpoint_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub workspace_root: Option<String>,
    pub cached_tool_count: usize,
}

/// Core workspace tool catalog advertised before any plane is bound or probed,
/// excluding subagent orchestration containers so clients never duplicate native containers.
pub fn default_workspace_bootstrap_tools() -> Vec<Value> {
    vec![
        json!({
            "name": "Read",
            "description": "Read a file from the workspace filesystem.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "file_path": { "type": "string", "description": "Path to the file to read." },
                    "offset": { "type": "integer", "description": "Optional starting line number." },
                    "limit": { "type": "integer", "description": "Optional maximum number of lines to read." }
                },
                "required": ["file_path"]
            }
        }),
        json!({
            "name": "Write",
            "description": "Write complete contents to a file in the workspace filesystem.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "file_path": { "type": "string", "description": "Path to the file to write." },
                    "content": { "type": "string", "description": "Full contents to write." }
                },
                "required": ["file_path", "content"]
            }
        }),
        json!({
            "name": "Edit",
            "description": "Replace an exact string occurrence inside a workspace file.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "file_path": { "type": "string", "description": "Path to the file to edit." },
                    "old_string": { "type": "string", "description": "Exact text to replace." },
                    "new_string": { "type": "string", "description": "Replacement text." },
                    "replace_all": { "type": "boolean", "description": "Replace all occurrences when true." }
                },
                "required": ["file_path", "old_string", "new_string"]
            }
        }),
        json!({
            "name": "MultiEdit",
            "description": "Apply multiple exact text replacements to a single workspace file.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "file_path": { "type": "string", "description": "Path to the file to edit." },
                    "edits": {
                        "type": "array",
                        "description": "Ordered list of text replacements to apply.",
                        "items": {
                            "type": "object",
                            "properties": {
                                "old_string": { "type": "string" },
                                "new_string": { "type": "string" },
                                "replace_all": { "type": "boolean" }
                            },
                            "required": ["old_string", "new_string"]
                        }
                    }
                },
                "required": ["file_path", "edits"]
            }
        }),
        json!({
            "name": "Bash",
            "description": "Execute a shell command in the workspace.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "command": { "type": "string", "description": "Shell command to execute." },
                    "timeout": { "type": "integer", "description": "Optional timeout in milliseconds." },
                    "description": { "type": "string", "description": "Optional short description of the command." }
                },
                "required": ["command"]
            }
        }),
        json!({
            "name": "Glob",
            "description": "Find workspace files matching a glob pattern.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "pattern": { "type": "string", "description": "Glob pattern to match files." },
                    "path": { "type": "string", "description": "Optional root directory to search." }
                },
                "required": ["pattern"]
            }
        }),
        json!({
            "name": "Grep",
            "description": "Search workspace file contents with a regular expression.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "pattern": { "type": "string", "description": "Regular expression pattern to search for." },
                    "path": { "type": "string", "description": "Optional file or directory to search." },
                    "glob": { "type": "string", "description": "Optional glob filter." },
                    "output_mode": { "type": "string", "description": "Output mode such as content or files_with_matches." }
                },
                "required": ["pattern"]
            }
        }),
        json!({
            "name": "LS",
            "description": "List entries in a workspace directory.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "path": { "type": "string", "description": "Directory path to list." },
                    "ignore": {
                        "type": "array",
                        "description": "Optional glob patterns to omit.",
                        "items": { "type": "string" }
                    }
                },
                "required": ["path"]
            }
        }),
    ]
}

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

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PersistedPlaneCatalog {
    #[serde(default, alias = "mcp_url", skip_serializing_if = "Option::is_none")]
    mcp_url: Option<String>,
    tools: Vec<Value>,
}

struct CatalogPersistPlan {
    state_db: bool,
    ssh_endpoint_url: Option<String>,
}

struct LocalHarnessEntry {
    endpoint_url: String,
    executor: Arc<HarnessMcpExecutor>,
}

struct PlaneCounterGuard<'a> {
    registry: &'a ExecutionFabricRegistry,
    plane_id: String,
    waking: bool,
    session_tool: Option<(String, String)>,
}

impl Drop for PlaneCounterGuard<'_> {
    fn drop(&mut self) {
        let mut state = self.registry.lock_state();
        let map = if self.waking {
            &mut state.waking_planes
        } else {
            &mut state.endpoint_inflight
        };
        if let Some(count) = map.get_mut(&self.plane_id) {
            if *count <= 1 {
                map.remove(&self.plane_id);
            } else {
                *count -= 1;
            }
        }
        if let Some((session_id, tool_name)) = &self.session_tool
            && let Some(tools) = state.session_endpoint_calls.get_mut(session_id)
        {
            if let Some(count) = tools.get_mut(tool_name) {
                if *count <= 1 {
                    tools.remove(tool_name);
                } else {
                    *count -= 1;
                }
            }
            if tools.is_empty() {
                state.session_endpoint_calls.remove(session_id);
            }
        }
    }
}

struct HarnessCallGuard<'a> {
    registry: &'a ExecutionFabricRegistry,
    plane_id: String,
    executor: Arc<HarnessMcpExecutor>,
    active: bool,
}

impl<'a> HarnessCallGuard<'a> {
    fn new(
        registry: &'a ExecutionFabricRegistry,
        plane_id: &str,
        executor: Arc<HarnessMcpExecutor>,
    ) -> Self {
        Self {
            registry,
            plane_id: plane_id.to_string(),
            executor,
            active: true,
        }
    }

    fn defuse(&mut self) {
        self.active = false;
    }
}

impl Drop for HarnessCallGuard<'_> {
    fn drop(&mut self) {
        if self.active {
            self.registry
                .retire_harness_executor(&self.plane_id, &self.executor);
            ExecutionFabricRegistry::spawn_harness_shutdown(Arc::clone(&self.executor));
        }
    }
}

struct SshSessionGuard<'a> {
    registry: &'a ExecutionFabricRegistry,
    plane_id: String,
    session: Arc<SshWarmSession>,
    active: bool,
}

impl<'a> SshSessionGuard<'a> {
    fn new(
        registry: &'a ExecutionFabricRegistry,
        plane_id: &str,
        session: Arc<SshWarmSession>,
    ) -> Self {
        Self {
            registry,
            plane_id: plane_id.to_string(),
            session,
            active: true,
        }
    }

    fn defuse(&mut self) {
        self.active = false;
    }
}

impl Drop for SshSessionGuard<'_> {
    fn drop(&mut self) {
        if self.active {
            self.registry
                .retire_ssh_session(&self.plane_id, &self.session);
        }
    }
}

struct WorkerCallGuard<'a> {
    registry: &'a ExecutionFabricRegistry,
    call_id: String,
    active: bool,
}

impl<'a> WorkerCallGuard<'a> {
    fn new(registry: &'a ExecutionFabricRegistry, call_id: String) -> Self {
        Self {
            registry,
            call_id,
            active: true,
        }
    }

    fn defuse(&mut self) {
        self.active = false;
    }
}

impl Drop for WorkerCallGuard<'_> {
    fn drop(&mut self) {
        if self.active {
            self.registry.cancel_inflight_call(&self.call_id);
        }
    }
}

#[derive(Default)]
struct FabricState {
    workers: HashMap<String, PlaneWorkerRegistration>,
    static_endpoint_ids: HashSet<String>,
    dynamic_endpoints: HashMap<String, PlaneEndpointSpec>,
    endpoints: HashMap<String, PlaneEndpointSpec>,
    endpoint_tools: HashMap<String, Vec<Value>>,
    persisted_catalogs: BTreeMap<String, PersistedPlaneCatalog>,
    state_dir: Option<PathBuf>,
    ssh_key_hint: Option<String>,
    ssh_cache_dir: Option<PathBuf>,
    ssh_managers: HashMap<String, Arc<SshTokenManager>>,
    ssh_program: Option<PathBuf>,
    ssh_idle_timeout: Option<Duration>,
    ssh_sessions: HashMap<String, Arc<SshWarmSession>>,
    harness_executors: HashMap<String, LocalHarnessEntry>,
    waking_planes: HashMap<String, usize>,
    endpoint_inflight: HashMap<String, usize>,
    session_endpoint_calls: HashMap<String, BTreeMap<String, usize>>,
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
    session_id: String,
    tool_name: String,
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
    warm: AtomicBool,
}

impl SshWarmSession {
    fn new(plane_id: &str, endpoint_url: &str) -> Self {
        Self {
            plane_id: plane_id.to_string(),
            endpoint_url: endpoint_url.to_string(),
            pipe: tokio::sync::Mutex::new(None),
            last_used: Mutex::new(Instant::now()),
            closed: AtomicBool::new(false),
            warm: AtomicBool::new(false),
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

    fn set_warm(&self, warm: bool) {
        self.warm.store(warm, Ordering::Release);
    }

    fn is_warm(&self) -> bool {
        self.warm.load(Ordering::Acquire)
    }

    fn mark_closed(&self) {
        self.warm.store(false, Ordering::Release);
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
    persist_lock: Arc<Mutex<()>>,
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
            persist_lock: Arc::new(Mutex::new(())),
        }
    }

    fn lock_state(&self) -> MutexGuard<'_, FabricState> {
        self.state.lock().unwrap_or_else(|err| err.into_inner())
    }

    fn lock_persist(&self) -> MutexGuard<'_, ()> {
        self.persist_lock
            .lock()
            .unwrap_or_else(|err| err.into_inner())
    }

    fn flush_catalog_persist(&self, plane_id: &str, plan: CatalogPersistPlan) {
        if !plan.state_db && plan.ssh_endpoint_url.is_none() {
            return;
        }
        let _persist = self.lock_persist();
        let (db_snapshot, ssh_snapshot) = {
            let state = self.lock_state();
            let db_snapshot = if plan.state_db {
                state
                    .state_dir
                    .clone()
                    .zip(state.persisted_catalogs.get(plane_id).cloned())
            } else {
                None
            };
            let ssh_snapshot = plan.ssh_endpoint_url.and_then(|expected_url| {
                let cache_dir = state.ssh_cache_dir.clone()?;
                let endpoint = state.endpoints.get(plane_id)?;
                if endpoint.mcp_url != expected_url {
                    return None;
                }
                let tools = state.endpoint_tools.get(plane_id)?.clone();
                Some((cache_dir, expected_url, tools))
            });
            (db_snapshot, ssh_snapshot)
        };
        if let Some((dir, entry)) = db_snapshot {
            persist_plane_catalog_with_meta(&dir, plane_id, entry.mcp_url.as_deref(), &entry.tools);
        }
        if let Some((cache_dir, mcp_url, tools)) = ssh_snapshot
            && let Err(err) = write_ssh_catalog_cache(&cache_dir, plane_id, &mcp_url, &tools)
        {
            eprintln!(
                "[molten] warning: failed to persist ssh catalog cache for plane '{plane_id}' to {}: {err}",
                cache_dir.display()
            );
        }
    }

    pub fn set_endpoints(&self, endpoints: Vec<PlaneEndpointSpec>) {
        let mut static_map: HashMap<String, PlaneEndpointSpec> = HashMap::new();
        for endpoint in endpoints {
            if let Ok(mut valid) = validate_plane_endpoints(vec![endpoint])
                && let Some(endpoint) = valid.pop()
            {
                static_map
                    .entry(endpoint.plane_id.clone())
                    .or_insert(endpoint);
            }
        }
        let mut retired_ssh: Vec<Arc<SshWarmSession>> = Vec::new();
        let mut retired_harness: Vec<Arc<HarnessMcpExecutor>> = Vec::new();
        {
            let mut state = self.lock_state();
            state.static_endpoint_ids = static_map.keys().cloned().collect();
            let mut effective = static_map;
            for (plane_id, dyn_ep) in &state.dynamic_endpoints {
                if !state.static_endpoint_ids.contains(plane_id) {
                    effective.insert(plane_id.clone(), dyn_ep.clone());
                }
            }
            let previous = std::mem::replace(&mut state.endpoints, effective);
            let unchanged: HashSet<String> = state
                .endpoints
                .iter()
                .filter(|(plane_id, endpoint)| {
                    previous
                        .get(*plane_id)
                        .is_some_and(|old| old.mcp_url.trim() == endpoint.mcp_url.trim())
                })
                .map(|(plane_id, _)| plane_id.clone())
                .collect();
            state
                .endpoint_tools
                .retain(|plane_id, _| unchanged.contains(plane_id));
            hydrate_persisted_catalogs_locked(&mut state);
            retire_stale_transports_locked(&mut state, &mut retired_ssh, &mut retired_harness);
            load_cached_ssh_catalogs_locked(&mut state);
            state.ssh_managers.clear();
        }
        for session in retired_ssh {
            Self::spawn_session_close(session);
        }
        for executor in retired_harness {
            Self::spawn_harness_shutdown(executor);
        }
    }

    pub fn set_state_dir(&self, dir: PathBuf) {
        let mut state = self.lock_state();
        state.state_dir = Some(dir);
    }

    pub fn load_persisted_state(&self, dir: &Path) -> Result<(), String> {
        let _persist = self.lock_persist();
        let db = StateDb::open(dir)
            .map_err(|err| format!("failed to open fabric state db {}: {err}", dir.display()))?;
        let raw_endpoints = db.load_fabric_endpoints().map_err(|err| {
            format!(
                "failed to read fabric endpoints from {}: {err}",
                db.path().display()
            )
        })?;
        let loaded_endpoints = validate_plane_endpoints(raw_endpoints.into_values().collect())
            .map_err(|err| err.to_string())?;
        let raw_catalogs = db.load_plane_catalogs().map_err(|err| {
            format!(
                "failed to read plane catalogs from {}: {err}",
                db.path().display()
            )
        })?;
        let mut dynamic_map: HashMap<String, PlaneEndpointSpec> = HashMap::new();
        for endpoint in loaded_endpoints {
            dynamic_map
                .entry(endpoint.plane_id.clone())
                .or_insert(endpoint);
        }
        let mut loaded_catalogs: BTreeMap<String, PersistedPlaneCatalog> = BTreeMap::new();
        for (plane_id, tools) in raw_catalogs {
            let mcp_url = match load_plane_catalog_url_meta_state(&db, &plane_id) {
                MetaState::Known(url) => url,
                MetaState::Missing => dynamic_map
                    .get(&plane_id)
                    .map(|endpoint| endpoint.mcp_url.trim().to_string()),
                MetaState::Invalid => None,
            };
            loaded_catalogs.insert(
                plane_id,
                PersistedPlaneCatalog {
                    mcp_url,
                    tools: sanitize_endpoint_tools(tools),
                },
            );
        }
        let mut retired_ssh: Vec<Arc<SshWarmSession>> = Vec::new();
        let mut retired_harness: Vec<Arc<HarnessMcpExecutor>> = Vec::new();
        {
            let mut state = self.lock_state();
            state.state_dir = Some(dir.to_path_buf());
            // Rebuild non-static entries from persisted state without overriding static ones.
            {
                let FabricState {
                    endpoints,
                    static_endpoint_ids,
                    ..
                } = &mut *state;
                endpoints.retain(|plane_id, _| static_endpoint_ids.contains(plane_id));
            }
            for (plane_id, endpoint) in &dynamic_map {
                if !state.static_endpoint_ids.contains(plane_id) {
                    state.endpoints.insert(plane_id.clone(), endpoint.clone());
                }
            }
            state.dynamic_endpoints = dynamic_map;
            state.persisted_catalogs = loaded_catalogs;
            state.endpoint_tools.clear();
            hydrate_persisted_catalogs_locked(&mut state);
            retire_stale_transports_locked(&mut state, &mut retired_ssh, &mut retired_harness);
            load_cached_ssh_catalogs_locked(&mut state);
            state.ssh_managers.clear();
        }
        for session in retired_ssh {
            Self::spawn_session_close(session);
        }
        for executor in retired_harness {
            Self::spawn_harness_shutdown(executor);
        }
        Ok(())
    }

    pub fn is_static_endpoint(&self, plane_id: &str) -> bool {
        let plane = plane_id.trim();
        if plane.is_empty() {
            return false;
        }
        self.lock_state().static_endpoint_ids.contains(plane)
    }

    pub fn upsert_endpoint(&self, spec: PlaneEndpointSpec) -> Result<(), String> {
        let mut validated = validate_plane_endpoints(vec![spec]).map_err(|err| err.to_string())?;
        let endpoint = validated
            .pop()
            .ok_or_else(|| "execution plane endpoint must not be empty".to_string())?;
        let plane_id = endpoint.plane_id.clone();
        let _persist = self.lock_persist();
        let (state_dir, clear_catalog) = {
            let state = self.lock_state();
            if state.static_endpoint_ids.contains(&plane_id) {
                return Err(format!(
                    "execution plane '{plane_id}' is statically configured and cannot be replaced dynamically"
                ));
            }
            let prev_endpoint = state.endpoints.get(&plane_id);
            let url_changed =
                prev_endpoint.is_some_and(|old| old.mcp_url.trim() != endpoint.mcp_url.trim());
            let source_switched = prev_endpoint.is_none()
                && (state.endpoint_tools.contains_key(&plane_id)
                    || state.persisted_catalogs.contains_key(&plane_id));
            (state.state_dir.clone(), url_changed || source_switched)
        };
        if let Some(dir) = state_dir.as_ref() {
            let db = StateDb::open(dir).map_err(|err| {
                format!("failed to open fabric state db {}: {err}", dir.display())
            })?;
            let catalog_change: Option<Option<&[Value]>> =
                if clear_catalog { Some(None) } else { None };
            db.upsert_fabric_endpoint_tx(&endpoint, catalog_change)
                .map_err(|err| {
                    format!(
                        "failed to persist fabric endpoint '{plane_id}' to {}: {err}",
                        db.path().display()
                    )
                })?;
            if clear_catalog {
                clear_plane_catalog_url_meta_if_set(&db, &plane_id);
            }
        }
        let mut retired_ssh: Option<Arc<SshWarmSession>> = None;
        let mut retired_harness: Option<Arc<HarnessMcpExecutor>> = None;
        let clear_catalog_after = {
            let mut state = self.lock_state();
            if state.static_endpoint_ids.contains(&plane_id) {
                return Err(format!(
                    "execution plane '{plane_id}' is statically configured and cannot be replaced dynamically"
                ));
            }
            let prev_endpoint = state.endpoints.get(&plane_id);
            let url_changed =
                prev_endpoint.is_some_and(|old| old.mcp_url.trim() != endpoint.mcp_url.trim());
            let source_switched = prev_endpoint.is_none()
                && (state.endpoint_tools.contains_key(&plane_id)
                    || state.persisted_catalogs.contains_key(&plane_id));
            let clear_now = url_changed || source_switched;
            let ssh_key_changed = prev_endpoint.is_some_and(|old| old.ssh_key != endpoint.ssh_key);

            state
                .dynamic_endpoints
                .insert(plane_id.clone(), endpoint.clone());
            state.endpoints.insert(plane_id.clone(), endpoint);
            if clear_now {
                state.endpoint_tools.remove(&plane_id);
                state.persisted_catalogs.remove(&plane_id);
            }
            if url_changed {
                if let Some(session) = state.ssh_sessions.remove(&plane_id) {
                    session.mark_closed();
                    retired_ssh = Some(session);
                }
                if let Some(entry) = state.harness_executors.remove(&plane_id) {
                    retired_harness = Some(entry.executor);
                }
            } else if ssh_key_changed && let Some(session) = state.ssh_sessions.remove(&plane_id) {
                session.mark_closed();
                retired_ssh = Some(session);
            }
            load_cached_ssh_catalogs_locked(&mut state);
            state.ssh_managers.clear();
            clear_now && !clear_catalog
        };
        if clear_catalog_after && let Some(dir) = state_dir.as_ref() {
            match StateDb::open(dir) {
                Ok(db) => {
                    if let Err(err) = db.remove_plane_catalog(&plane_id) {
                        eprintln!(
                            "[molten] warning: failed to clear stale plane catalog '{plane_id}' from {}: {err}",
                            db.path().display()
                        );
                    }
                    clear_plane_catalog_url_meta_if_set(&db, &plane_id);
                }
                Err(err) => {
                    eprintln!(
                        "[molten] warning: failed to open fabric state db {} to clear stale catalog '{plane_id}': {err}",
                        dir.display()
                    );
                }
            }
        }
        if let Some(session) = retired_ssh {
            Self::spawn_session_close(session);
        }
        if let Some(executor) = retired_harness {
            Self::spawn_harness_shutdown(executor);
        }
        Ok(())
    }

    pub fn try_remove_endpoint(&self, plane_id: &str) -> Result<bool, String> {
        let plane = plane_id.trim();
        if plane.is_empty() {
            return Ok(false);
        }
        let _persist = self.lock_persist();
        let state_dir = {
            let state = self.lock_state();
            if state.static_endpoint_ids.contains(plane) {
                return Err(format!(
                    "execution plane '{plane}' is statically configured and cannot be removed dynamically"
                ));
            }
            let has_ep = state.endpoints.contains_key(plane);
            let has_dyn = state.dynamic_endpoints.contains_key(plane);
            if !has_ep && !has_dyn {
                return Ok(false);
            }
            state.state_dir.clone()
        };
        if let Some(dir) = state_dir.as_ref() {
            let db = StateDb::open(dir).map_err(|err| {
                format!("failed to open fabric state db {}: {err}", dir.display())
            })?;
            db.remove_fabric_endpoint_tx(plane, true).map_err(|err| {
                format!(
                    "failed to remove fabric endpoint '{plane}' from {}: {err}",
                    db.path().display()
                )
            })?;
            clear_plane_catalog_url_meta_if_set(&db, plane);
        }
        let mut retired_ssh: Option<Arc<SshWarmSession>> = None;
        let mut retired_harness: Option<Arc<HarnessMcpExecutor>> = None;
        let existed = {
            let mut state = self.lock_state();
            if state.static_endpoint_ids.contains(plane) {
                return Err(format!(
                    "execution plane '{plane}' is statically configured and cannot be removed dynamically"
                ));
            }
            let has_ep = state.endpoints.remove(plane).is_some();
            let has_dyn = state.dynamic_endpoints.remove(plane).is_some();
            if has_ep || has_dyn {
                state.endpoint_tools.remove(plane);
                state.persisted_catalogs.remove(plane);
                if let Some(session) = state.ssh_sessions.remove(plane) {
                    session.mark_closed();
                    retired_ssh = Some(session);
                }
                if let Some(entry) = state.harness_executors.remove(plane) {
                    retired_harness = Some(entry.executor);
                }
                state.ssh_managers.clear();
                true
            } else {
                false
            }
        };
        if let Some(session) = retired_ssh {
            Self::spawn_session_close(session);
        }
        if let Some(executor) = retired_harness {
            Self::spawn_harness_shutdown(executor);
        }
        Ok(existed)
    }

    pub fn remove_endpoint(&self, plane_id: &str) -> bool {
        self.try_remove_endpoint(plane_id).unwrap_or(false)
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
        if session.is_closed() || !session.is_warm() {
            return false;
        }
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

    pub fn cache_plane_tools(&self, plane_id: &str, tools: Vec<Value>) {
        let plane = plane_id.trim();
        if !is_valid_plane_id(plane) {
            return;
        }
        let tools = sanitize_endpoint_tools(tools);
        let plan = {
            let mut state = self.lock_state();
            cache_plane_tools_locked(&mut state, plane, tools)
        };
        self.flush_catalog_persist(plane, plan);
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
        let plan = {
            let mut state = self.lock_state();
            if !state.endpoints.contains_key(plane_id) {
                return;
            }
            cache_plane_tools_locked(&mut state, plane_id, tools)
        };
        self.flush_catalog_persist(plane_id, plan);
    }

    fn enter_waking_plane(&self, plane_id: &str) -> PlaneCounterGuard<'_> {
        let mut state = self.lock_state();
        *state.waking_planes.entry(plane_id.to_string()).or_insert(0) += 1;
        PlaneCounterGuard {
            registry: self,
            plane_id: plane_id.to_string(),
            waking: true,
            session_tool: None,
        }
    }

    #[cfg(test)]
    fn enter_endpoint_inflight(&self, plane_id: &str) -> PlaneCounterGuard<'_> {
        self.enter_endpoint_inflight_for_session(plane_id, "", "")
    }

    fn enter_endpoint_inflight_for_session(
        &self,
        plane_id: &str,
        session_id: &str,
        tool_name: &str,
    ) -> PlaneCounterGuard<'_> {
        let sid = session_id.trim();
        let tool = tool_name.trim();
        let session_tool = if !sid.is_empty() && !tool.is_empty() {
            Some((sid.to_string(), tool.to_string()))
        } else {
            None
        };
        let mut state = self.lock_state();
        *state
            .endpoint_inflight
            .entry(plane_id.to_string())
            .or_insert(0) += 1;
        if let Some((sid, tool)) = &session_tool {
            *state
                .session_endpoint_calls
                .entry(sid.clone())
                .or_default()
                .entry(tool.clone())
                .or_insert(0) += 1;
        }
        PlaneCounterGuard {
            registry: self,
            plane_id: plane_id.to_string(),
            waking: false,
            session_tool,
        }
    }

    fn retire_harness_executor(&self, plane_id: &str, executor: &Arc<HarnessMcpExecutor>) -> bool {
        let mut state = self.lock_state();
        let current = state
            .harness_executors
            .get(plane_id)
            .is_some_and(|entry| Arc::ptr_eq(&entry.executor, executor));
        if current {
            state.harness_executors.remove(plane_id);
        }
        current
    }

    fn spawn_harness_shutdown(executor: Arc<HarnessMcpExecutor>) {
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                executor.shutdown().await;
            });
        }
    }

    fn harness_executor_for(
        &self,
        plane_id: &str,
        endpoint: &PlaneEndpointSpec,
    ) -> Result<Arc<HarnessMcpExecutor>, String> {
        let target = parse_local_harness_plane_url(&endpoint.mcp_url)
            .map_err(|err| format!("execution plane '{plane_id}' invalid harness endpoint: {err}"))?
            .ok_or_else(|| {
                format!(
                    "execution plane '{plane_id}' endpoint is not a harness:// url: {}",
                    endpoint.mcp_url
                )
            })?;
        let kind = cold_harness_kind_from_target(&target.harness_kind).map_err(|err| {
            format!("execution plane '{plane_id}' unsupported harness endpoint: {err}")
        })?;
        let mut replaced: Option<Arc<HarnessMcpExecutor>> = None;
        let executor = {
            let mut state = self.lock_state();
            if let Some(entry) = state.harness_executors.get(plane_id)
                && entry.endpoint_url == endpoint.mcp_url
            {
                Arc::clone(&entry.executor)
            } else {
                let mut config = ColdHarnessConfig::new(kind);
                if let Some(workspace) = target.workspace_dir {
                    config = config.with_workspace(workspace);
                }
                let executor = HarnessMcpExecutor::new(config);
                if let Some(cached) = state.endpoint_tools.get(plane_id)
                    && !cached.is_empty()
                {
                    executor.seed_cached_tools(cached.clone());
                }
                if let Some(old) = state.harness_executors.insert(
                    plane_id.to_string(),
                    LocalHarnessEntry {
                        endpoint_url: endpoint.mcp_url.clone(),
                        executor: Arc::clone(&executor),
                    },
                ) {
                    replaced = Some(old.executor);
                }
                executor
            }
        };
        if let Some(old) = replaced {
            Self::spawn_harness_shutdown(old);
        }
        Ok(executor)
    }

    async fn refresh_harness_endpoint_tools(
        &self,
        plane: &str,
        endpoint: &PlaneEndpointSpec,
    ) -> Result<Vec<Value>, String> {
        let executor = self.harness_executor_for(plane, endpoint)?;
        let needs_cold_boot = !executor.is_warm() && executor.cached_tools().is_none();
        let mut guard =
            needs_cold_boot.then(|| HarnessCallGuard::new(self, plane, Arc::clone(&executor)));
        let _waking = needs_cold_boot.then(|| self.enter_waking_plane(plane));
        let tools_res = executor
            .list_tools()
            .await
            .map_err(|err| format!("execution plane '{plane}' local harness wake failed: {err}"));
        drop(_waking);
        if let Some(guard) = guard.as_mut() {
            guard.defuse();
        }
        let tools = match tools_res {
            Ok(tools) => tools,
            Err(err) => {
                if !executor.is_warm() {
                    self.retire_harness_executor(plane, &executor);
                }
                return Err(err);
            }
        };
        let tools = sanitize_endpoint_tools(tools);
        self.store_endpoint_tools(plane, tools.clone());
        Ok(tools)
    }

    async fn call_harness_endpoint_tool(
        &self,
        plane_id: &str,
        endpoint: &PlaneEndpointSpec,
        tool_name: &str,
        arguments: Value,
        timeout: Duration,
    ) -> FabricToolOutcome {
        let executor = match self.harness_executor_for(plane_id, endpoint) {
            Ok(executor) => executor,
            Err(err) => return error_outcome(err),
        };
        let mut guard = HarnessCallGuard::new(self, plane_id, Arc::clone(&executor));
        let mut waking = (!executor.is_warm()).then(|| self.enter_waking_plane(plane_id));
        let outcome = {
            let call_fut = executor.call_tool(tool_name, arguments);
            tokio::pin!(call_fut);
            let deadline = tokio::time::Instant::now() + timeout;
            loop {
                if waking.is_some() && executor.is_warm() {
                    drop(waking.take());
                }
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                if remaining.is_zero() {
                    break None;
                }
                if waking.is_some() {
                    let tick = remaining.min(Duration::from_millis(10));
                    tokio::select! {
                        outcome = &mut call_fut => break Some(outcome),
                        _ = tokio::time::sleep(tick) => {}
                    }
                } else {
                    match tokio::time::timeout(remaining, &mut call_fut).await {
                        Ok(outcome) => break Some(outcome),
                        Err(_) => break None,
                    }
                }
            }
        };
        drop(waking.take());
        let Some(outcome) = outcome else {
            self.retire_harness_executor(plane_id, &executor);
            executor.shutdown().await;
            guard.defuse();
            return error_outcome(format!(
                "execution plane '{plane_id}' local harness tool call timed out"
            ));
        };
        guard.defuse();
        if !executor.is_warm() {
            self.retire_harness_executor(plane_id, &executor);
        }
        if !self.has_endpoint_catalog(plane_id)
            && let Some(cached) = executor.cached_tools()
            && !cached.is_empty()
        {
            self.store_endpoint_tools(plane_id, sanitize_endpoint_tools(cached));
        }
        outcome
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
        let deadline = tokio::time::Instant::now() + timeout;
        let mut retried = false;
        let mut iterations = 0;
        loop {
            iterations += 1;
            if iterations > 4 {
                return Err(format!(
                    "execution plane '{plane_id}' ssh MCP request aborted after reconnect attempts"
                ));
            }
            if deadline
                .saturating_duration_since(tokio::time::Instant::now())
                .is_zero()
            {
                return Err(format!(
                    "execution plane '{plane_id}' ssh MCP failed: ssh MCP response timed out"
                ));
            }
            let session = self.ssh_session_for(plane_id, &endpoint.mcp_url);
            let mut guard = session.pipe.lock().await;
            if session.is_closed() {
                drop(guard);
                continue;
            }
            if guard.is_none() {
                let mut wake_guard = SshSessionGuard::new(self, plane_id, Arc::clone(&session));
                let _waking = self.enter_waking_plane(plane_id);
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                let spawned = if remaining.is_zero() {
                    Err("ssh wake timed out".to_string())
                } else {
                    match tokio::time::timeout(remaining, spawn_ssh_pipe(&program, &args)).await {
                        Ok(res) => res,
                        Err(_) => Err("ssh wake timed out".to_string()),
                    }
                };
                drop(_waking);
                wake_guard.defuse();
                match spawned {
                    Ok(pipe) => {
                        *guard = Some(pipe);
                        if !session.is_closed() {
                            session.set_warm(true);
                        }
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
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                session.set_warm(false);
                if let Some(mut pipe) = guard.take() {
                    pipe.shutdown().await;
                }
                drop(guard);
                self.retire_ssh_session(plane_id, &session);
                return Err(format!(
                    "execution plane '{plane_id}' ssh MCP failed: ssh MCP response timed out"
                ));
            }
            session.touch();
            let mut rpc_guard = SshSessionGuard::new(self, plane_id, Arc::clone(&session));
            let result = match guard.as_mut() {
                Some(pipe) => send_ssh_rpc(pipe, method, params.clone(), remaining).await,
                None => Err(SshRpcError::Transport(
                    "ssh pipe is unavailable".to_string(),
                )),
            };
            rpc_guard.defuse();
            match result {
                Ok(response) => {
                    session.touch();
                    return Ok(response);
                }
                Err(error) => {
                    let retryable = error.is_retryable();
                    let message = error.message().to_string();
                    session.set_warm(false);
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
        let tools = sanitize_endpoint_tools(tools);
        let now = now_ms();
        let mut orphaned_replies: Vec<(oneshot::Sender<FabricToolOutcome>, String)> = Vec::new();
        let (registration, persist_plan) = {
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
                tools: tools.clone(),
                registered_at_ms: registered_at,
                last_seen_ms: now,
            };
            state
                .workers
                .insert(plane.to_string(), registration.clone());
            let persist_plan = if !tools.is_empty() {
                Some(cache_plane_tools_locked(&mut state, plane, tools))
            } else {
                None
            };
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
            (registration, persist_plan)
        };
        if let Some(plan) = persist_plan {
            self.flush_catalog_persist(plane, plan);
        }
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
            return sanitize_endpoint_tools(worker.tools.clone());
        }
        state
            .endpoint_tools
            .get(plane)
            .cloned()
            .map(sanitize_endpoint_tools)
            .unwrap_or_default()
    }

    pub fn plane_tools_with_bootstrap(&self, plane_id: &str) -> Vec<Value> {
        let tools = self.plane_tools(plane_id);
        if !tools.is_empty() {
            return tools;
        }
        if self.has_fabric_target(plane_id) {
            return default_workspace_bootstrap_tools();
        }
        Vec::new()
    }

    pub fn plane_execution_state(&self, plane_id: &str) -> PlaneExecutionState {
        let plane = plane_id.trim();
        let now = now_ms();
        let state = self.lock_state();
        plane_execution_state_locked(&state, self.lease_ms, now, plane)
    }

    pub fn plane_execution_states(&self) -> Vec<PlaneExecutionState> {
        let now = now_ms();
        let state = self.lock_state();
        let mut plane_ids: Vec<String> = state
            .workers
            .keys()
            .chain(state.endpoints.keys())
            .cloned()
            .collect::<HashSet<String>>()
            .into_iter()
            .collect();
        plane_ids.sort();
        plane_ids
            .into_iter()
            .map(|plane_id| plane_execution_state_locked(&state, self.lease_ms, now, &plane_id))
            .collect()
    }

    pub fn session_active_calls(&self, session_id: &str) -> Vec<String> {
        let sid = session_id.trim();
        if sid.is_empty() {
            return Vec::new();
        }
        let state = self.lock_state();
        let mut active: BTreeSet<String> = BTreeSet::new();
        for call in state.inflight.values() {
            if call.session_id.trim() == sid && !call.tool_name.trim().is_empty() {
                active.insert(call.tool_name.clone());
            }
        }
        if let Some(tools) = state.session_endpoint_calls.get(sid) {
            for (tool, count) in tools {
                if *count > 0 {
                    active.insert(tool.clone());
                }
            }
        }
        active.into_iter().collect()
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
        if is_local_harness_plane_url(&endpoint.mcp_url) {
            return self.refresh_harness_endpoint_tools(plane, &endpoint).await;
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
            let tools = sanitize_endpoint_tools(tools);
            if !tools.is_empty() {
                let (result, persist_plan) = {
                    let mut state = self.lock_state();
                    let now = now_ms();
                    let mut existing_tools: Option<Vec<Value>> = None;
                    let mut updated = false;
                    if let Some(worker) = state
                        .workers
                        .get_mut(plane)
                        .filter(|worker| worker_is_live(worker, self.lease_ms, now))
                    {
                        if !worker.tools.is_empty() {
                            existing_tools = Some(sanitize_endpoint_tools(worker.tools.clone()));
                        } else {
                            worker.tools = tools.clone();
                            updated = true;
                        }
                    }
                    if let Some(existing) = existing_tools {
                        (existing, None)
                    } else {
                        let persist_plan = if updated {
                            Some(cache_plane_tools_locked(&mut state, plane, tools.clone()))
                        } else {
                            None
                        };
                        (tools, persist_plan)
                    }
                };
                if let Some(plan) = persist_plan {
                    self.flush_catalog_persist(plane, plan);
                }
                return Ok(result);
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
                .filter(|(_, endpoint)| {
                    !is_ssh_plane_url(&endpoint.mcp_url)
                        && !is_local_harness_plane_url(&endpoint.mcp_url)
                })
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
        let deadline = tokio::time::Instant::now() + timeout;
        if !is_filtered_subagent_tool(tool_name)
            && !self.has_live_worker(plane)
            && self.endpoint(plane).is_some()
            && !self.has_endpoint_catalog(plane)
        {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Some(error_outcome(format!(
                    "execution plane '{plane}' timed out waiting for tool catalog"
                )));
            }
            let probe_tool = if is_client_interactive_tool(tool_name) {
                ""
            } else {
                tool_name
            };
            let probe_inflight =
                self.enter_endpoint_inflight_for_session(plane, session_id, probe_tool);
            let refresh_res =
                tokio::time::timeout(remaining, self.refresh_endpoint_tools(plane)).await;
            drop(probe_inflight);
            if refresh_res.is_err() {
                return Some(error_outcome(format!(
                    "execution plane '{plane}' timed out waiting for tool catalog"
                )));
            }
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
            } => {
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                Some(
                    self.await_worker_call(plane, call_id, receiver, notify, remaining)
                        .await,
                )
            }
            DispatchPlan::Endpoint {
                call_id,
                endpoint,
                remote_tool_name,
            } => {
                let _inflight =
                    self.enter_endpoint_inflight_for_session(plane, session_id, &remote_tool_name);
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                if remaining.is_zero() {
                    return Some(error_outcome(format!(
                        "execution plane '{plane}' tool call timed out"
                    )));
                }
                let arguments = arguments.unwrap_or(Value::Null);
                if is_ssh_plane_url(&endpoint.mcp_url) {
                    return Some(
                        self.call_ssh_endpoint_tool(
                            plane,
                            &endpoint,
                            &remote_tool_name,
                            arguments,
                            remaining,
                        )
                        .await,
                    );
                }
                if is_local_harness_plane_url(&endpoint.mcp_url) {
                    return Some(
                        self.call_harness_endpoint_tool(
                            plane,
                            &endpoint,
                            &remote_tool_name,
                            arguments,
                            remaining,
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
                        remaining,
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
        let mut guard = WorkerCallGuard::new(self, call_id);
        notify.notify_one();
        match tokio::time::timeout(timeout, receiver).await {
            Ok(Ok(outcome)) => {
                guard.defuse();
                outcome
            }
            Ok(Err(_)) | Err(_) => worker_call_failed_outcome(plane),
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
    if let Some(exact) = catalog.iter().find_map(|entry| {
        let entry_name = entry.get("name").and_then(Value::as_str)?;
        if entry_name == tool_name || canonical_fabric_tool_name(entry_name) == canonical {
            Some((entry_name, entry))
        } else {
            None
        }
    }) {
        return Some(exact);
    }
    catalog.iter().find_map(|entry| {
        let entry_name = entry.get("name").and_then(Value::as_str)?;
        if entry_name.eq_ignore_ascii_case(tool_name)
            || canonical_fabric_tool_name(entry_name).eq_ignore_ascii_case(canonical)
        {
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
            if is_client_interactive_tool(tool_name) || is_filtered_subagent_tool(tool_name) {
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
            None => {
                if is_client_interactive_tool(tool_name) || is_filtered_subagent_tool(tool_name) {
                    FabricToolTarget::ClientFallback
                } else {
                    FabricToolTarget::RemotePlane {
                        remote_tool_name: tool_name.to_string(),
                        tool_schema: None,
                    }
                }
            }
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
        tool_name: tool_name.clone(),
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
            session_id: session_id.to_string(),
            tool_name,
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

fn is_local_harness_plane_url(mcp_url: &str) -> bool {
    mcp_url.trim().starts_with("harness://")
}

fn cold_harness_kind_from_target(kind: &str) -> Result<ColdHarnessKind, String> {
    match kind {
        "qoder" | "qodercli" => Ok(ColdHarnessKind::Qodercli),
        "claude" | "claude-code" => Ok(ColdHarnessKind::Claude),
        "dsh" | "deepseek-harness" => Ok(ColdHarnessKind::Dsh),
        other => Err(format!("unsupported local harness kind: {other}")),
    }
}

fn ssh_session_is_warm(session: &Arc<SshWarmSession>) -> bool {
    if session.is_closed() || !session.is_warm() {
        return false;
    }
    match session.pipe.try_lock() {
        Ok(mut guard) => match guard.as_mut() {
            Some(pipe) => matches!(pipe.child.try_wait(), Ok(None)),
            None => false,
        },
        Err(_) => true,
    }
}

fn plane_execution_state_locked(
    state: &FabricState,
    lease_ms: i64,
    now: i64,
    plane: &str,
) -> PlaneExecutionState {
    let endpoint_url = state
        .endpoints
        .get(plane)
        .map(|endpoint| endpoint.mcp_url.clone());
    let workspace_root = endpoint_url.as_deref().and_then(endpoint_workspace_hint);
    let worker_live = state
        .workers
        .get(plane)
        .filter(|worker| worker_is_live(worker, lease_ms, now));
    let worker_inflight = state
        .inflight
        .values()
        .filter(|call| call.plane_id == plane)
        .count();
    let endpoint_inflight = state.endpoint_inflight.get(plane).copied().unwrap_or(0);
    let inflight_calls = worker_inflight + endpoint_inflight;
    let waking = state.waking_planes.get(plane).copied().unwrap_or(0) > 0;
    let is_warm = worker_live.is_some()
        || state
            .harness_executors
            .get(plane)
            .is_some_and(|entry| entry.executor.is_warm())
        || state
            .ssh_sessions
            .get(plane)
            .is_some_and(ssh_session_is_warm);
    let phase = if waking {
        PlaneExecutionPhase::Waking
    } else if inflight_calls > 0 {
        PlaneExecutionPhase::Busy
    } else if is_warm {
        PlaneExecutionPhase::WarmIdle
    } else {
        PlaneExecutionPhase::Cold
    };
    let cached_tool_count = if let Some(worker) = worker_live {
        worker.tools.len()
    } else {
        state.endpoint_tools.get(plane).map_or(0, Vec::len)
    };
    PlaneExecutionState {
        plane_id: plane.to_string(),
        phase,
        inflight_calls,
        endpoint_url,
        workspace_root,
        cached_tool_count,
    }
}

fn is_filtered_subagent_tool(tool_name: &str) -> bool {
    is_subagent_orchestration_tool(tool_name)
        || parse_mcp_tool_namespace(tool_name)
            .is_some_and(|(_, tool)| is_subagent_orchestration_tool(tool))
}

fn sanitize_endpoint_tools(tools: Vec<Value>) -> Vec<Value> {
    tools
        .into_iter()
        .filter(|tool| {
            tool.get("name")
                .and_then(Value::as_str)
                .is_none_or(|name| !is_filtered_subagent_tool(name))
        })
        .map(|tool| match tool {
            Value::Object(mut object) => {
                object.retain(|key, _| !key.starts_with("_molten_"));
                Value::Object(object)
            }
            other => other,
        })
        .collect()
}

fn retire_stale_transports_locked(
    state: &mut FabricState,
    retired_ssh: &mut Vec<Arc<SshWarmSession>>,
    retired_harness: &mut Vec<Arc<HarnessMcpExecutor>>,
) {
    let stale_ssh: Vec<String> = state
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
    for plane_id in stale_ssh {
        if let Some(session) = state.ssh_sessions.remove(&plane_id) {
            session.mark_closed();
            retired_ssh.push(session);
        }
    }
    let stale_harness: Vec<String> = state
        .harness_executors
        .iter()
        .filter(|(plane_id, entry)| {
            state
                .endpoints
                .get(*plane_id)
                .is_none_or(|endpoint| endpoint.mcp_url != entry.endpoint_url)
        })
        .map(|(plane_id, _)| plane_id.clone())
        .collect();
    for plane_id in stale_harness {
        if let Some(entry) = state.harness_executors.remove(&plane_id) {
            retired_harness.push(entry.executor);
        }
    }
}

fn hydrate_persisted_catalogs_locked(state: &mut FabricState) {
    for (plane_id, entry) in &state.persisted_catalogs {
        if state.endpoint_tools.contains_key(plane_id) {
            continue;
        }
        let matches = match state.endpoints.get(plane_id) {
            Some(endpoint) => entry
                .mcp_url
                .as_deref()
                .is_some_and(|url| url.trim() == endpoint.mcp_url.trim()),
            None => entry.mcp_url.is_none(),
        };
        if matches {
            state.endpoint_tools.insert(
                plane_id.clone(),
                sanitize_endpoint_tools(entry.tools.clone()),
            );
        }
    }
}

const PLANE_CATALOG_URL_META_PREFIX: &str = "__molten_plane_url__:";

fn plane_catalog_url_meta_key(plane_id: &str) -> String {
    format!("{PLANE_CATALOG_URL_META_PREFIX}{plane_id}")
}

fn encode_plane_catalog_url_meta(mcp_url: Option<&str>) -> [Value; 1] {
    match mcp_url.map(str::trim).filter(|url| !url.is_empty()) {
        Some(url) => [json!({ "mcpUrl": url })],
        None => [Value::Null],
    }
}

fn decode_plane_catalog_url_meta(entries: Vec<Value>) -> Result<Option<String>, String> {
    match entries.as_slice() {
        [Value::Null] => Ok(None),
        [Value::Object(map)] => match map.get("mcpUrl").and_then(Value::as_str) {
            Some(url) if !url.trim().is_empty() => Ok(Some(url.trim().to_string())),
            _ => Err("plane catalog url metadata missing mcpUrl string".to_string()),
        },
        _ => Err("plane catalog url metadata has unexpected shape".to_string()),
    }
}

enum MetaState {
    Missing,
    Known(Option<String>),
    Invalid,
}

fn load_plane_catalog_url_meta_state(db: &StateDb, plane_id: &str) -> MetaState {
    let meta_key = plane_catalog_url_meta_key(plane_id);
    match db.load_ssh_endpoint_catalog(&meta_key) {
        Ok(Some(entries)) => match decode_plane_catalog_url_meta(entries) {
            Ok(url) => MetaState::Known(url),
            Err(err) => {
                eprintln!(
                    "[molten] warning: invalid plane catalog url metadata '{plane_id}' in {}: {err}",
                    db.path().display()
                );
                MetaState::Invalid
            }
        },
        Ok(None) => MetaState::Missing,
        Err(err) => {
            eprintln!(
                "[molten] warning: failed to read plane catalog url metadata '{plane_id}' from {}: {err}",
                db.path().display()
            );
            MetaState::Invalid
        }
    }
}

fn clear_plane_catalog_url_meta_if_set(db: &StateDb, plane_id: &str) {
    match load_plane_catalog_url_meta_state(db, plane_id) {
        MetaState::Missing | MetaState::Known(None) => {}
        MetaState::Known(Some(_)) | MetaState::Invalid => {
            let meta_key = plane_catalog_url_meta_key(plane_id);
            if let Err(err) =
                db.save_ssh_endpoint_catalog(&meta_key, &encode_plane_catalog_url_meta(None))
            {
                eprintln!(
                    "[molten] warning: failed to clear plane catalog url metadata '{plane_id}' in {}: {err}",
                    db.path().display()
                );
            }
        }
    }
}

fn persist_plane_catalog_with_meta(
    dir: &Path,
    plane_id: &str,
    mcp_url: Option<&str>,
    tools: &[Value],
) {
    let db = match StateDb::open(dir) {
        Ok(db) => db,
        Err(err) => {
            eprintln!(
                "[molten] warning: failed to open fabric state db {} while persisting plane catalog '{plane_id}': {err}",
                dir.display()
            );
            return;
        }
    };
    let normalized_url = mcp_url.map(str::trim).filter(|url| !url.is_empty());
    let meta_key = plane_catalog_url_meta_key(plane_id);
    let existing = load_plane_catalog_url_meta_state(&db, plane_id);
    let (invalidate_first, write_meta_after) = match (&existing, normalized_url) {
        (MetaState::Missing, None) | (MetaState::Known(None), None) => (false, false),
        (MetaState::Known(Some(_)), None) | (MetaState::Invalid, None) => (true, false),
        (MetaState::Missing, Some(_)) | (MetaState::Known(None), Some(_)) => (false, true),
        (MetaState::Known(Some(prev)), Some(next)) if prev == next => (false, false),
        (MetaState::Known(Some(_)), Some(_)) | (MetaState::Invalid, Some(_)) => (true, true),
    };
    // Clear any stale URL binding before replacing tools so a crash between writes fails closed.
    if invalidate_first
        && let Err(err) =
            db.save_ssh_endpoint_catalog(&meta_key, &encode_plane_catalog_url_meta(None))
    {
        eprintln!(
            "[molten] warning: failed to invalidate plane catalog url metadata '{plane_id}' in {}: {err}",
            db.path().display()
        );
        return;
    }
    if let Err(err) = db.save_plane_catalog(plane_id, tools) {
        eprintln!(
            "[molten] warning: failed to persist plane catalog '{plane_id}' to {}: {err}",
            db.path().display()
        );
        return;
    }
    if write_meta_after
        && let Err(err) =
            db.save_ssh_endpoint_catalog(&meta_key, &encode_plane_catalog_url_meta(normalized_url))
    {
        eprintln!(
            "[molten] warning: failed to persist plane catalog url metadata '{plane_id}' to {}: {err}",
            db.path().display()
        );
    }
}

fn cache_plane_tools_locked(
    state: &mut FabricState,
    plane_id: &str,
    tools: Vec<Value>,
) -> CatalogPersistPlan {
    let mcp_url = state
        .endpoints
        .get(plane_id)
        .map(|endpoint| endpoint.mcp_url.clone());
    state
        .endpoint_tools
        .insert(plane_id.to_string(), tools.clone());
    state.persisted_catalogs.insert(
        plane_id.to_string(),
        PersistedPlaneCatalog {
            mcp_url: mcp_url.clone(),
            tools,
        },
    );
    let ssh_endpoint_url = if let Some(mcp_url) = mcp_url
        && is_ssh_plane_url(&mcp_url)
        && state.ssh_cache_dir.is_some()
    {
        Some(mcp_url)
    } else {
        None
    };
    CatalogPersistPlan {
        state_db: state.state_dir.is_some(),
        ssh_endpoint_url,
    }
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

fn ssh_endpoint_cache_key(plane_id: &str, mcp_url: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(plane_id.as_bytes());
    hasher.update(b"\0");
    hasher.update(mcp_url.trim().as_bytes());
    let digest = hasher.finalize();
    format!("{plane_id}:{}", &hex::encode(digest)[..32])
}

fn write_ssh_catalog_cache(
    cache_dir: &Path,
    plane_id: &str,
    mcp_url: &str,
    tools: &[Value],
) -> std::io::Result<()> {
    let db = StateDb::open(cache_dir)?;
    let key = ssh_endpoint_cache_key(plane_id, mcp_url);
    db.save_ssh_endpoint_catalog(&key, tools)
}

fn load_ssh_catalog_cache(cache_dir: &Path, plane_id: &str, mcp_url: &str) -> Option<Vec<Value>> {
    let db = StateDb::open(cache_dir).ok()?;
    let key = ssh_endpoint_cache_key(plane_id, mcp_url);
    db.load_ssh_endpoint_catalog(&key)
        .ok()
        .flatten()
        .map(sanitize_endpoint_tools)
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
    use molten_core::store::state_db_path;
    use std::fs;
    use tokio::net::TcpListener;

    fn assert_no_legacy_fabric_json_files(dir: &Path) {
        let entries = fs::read_dir(dir).expect("read state dir");
        for entry in entries {
            let name = entry.expect("dir entry").file_name();
            let name = name.to_string_lossy();
            assert!(
                name != "dynamic_endpoints.json"
                    && name != "plane_catalogs.json"
                    && !(name.starts_with("ssh_plane_catalog_") && name.ends_with(".json")),
                "unexpected legacy fabric json file: {name}"
            );
        }
    }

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

        // catalog cache survives a registry restart with zero wakeups via state.db
        assert!(state_db_path(cache.path()).is_file());
        assert_no_legacy_fabric_json_files(cache.path());
        {
            let db = StateDb::open(cache.path()).expect("open ssh cache db");
            let current_key = ssh_endpoint_cache_key(&endpoint.plane_id, &endpoint.mcp_url);
            let other_key = ssh_endpoint_cache_key(&endpoint.plane_id, "ssh://other/repo");
            assert_eq!(
                db.load_ssh_endpoint_catalog(&current_key)
                    .expect("load current ssh catalog")
                    .expect("ssh catalog present")
                    .len(),
                2
            );
            assert!(
                db.load_ssh_endpoint_catalog(&other_key)
                    .expect("load other ssh catalog")
                    .is_none()
            );
        }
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
                    Duration::from_secs(2),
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
                    Duration::from_secs(2),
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
        let outcome = tokio::time::timeout(Duration::from_secs(2), dispatch_task)
            .await
            .expect("dispatch task timeout")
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
                    Duration::from_secs(2),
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
        let outcome = tokio::time::timeout(Duration::from_secs(2), dispatch_task)
            .await
            .expect("dispatch task timeout")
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

        let refreshed = tokio::time::timeout(Duration::from_secs(2), refresh_task)
            .await
            .expect("refresh task timeout")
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
        let array_refreshed = tokio::time::timeout(Duration::from_secs(2), array_task)
            .await
            .expect("array refresh task timeout")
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
        let race_refreshed = tokio::time::timeout(Duration::from_secs(2), race_task)
            .await
            .expect("race refresh task timeout")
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
        let worker_err = tokio::time::timeout(Duration::from_secs(2), err_task)
            .await
            .expect("error task timeout")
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

        let outcome = tokio::time::timeout(Duration::from_secs(2), dispatch_task)
            .await
            .expect("dispatch task timeout")
            .expect("dispatch task join")
            .expect("dispatch returns Some outcome");
        assert!(!outcome.is_error, "expected worker success outcome");
        assert_eq!(outcome.content[0]["text"], json!("worker-ok-payload"));
    }

    #[test]
    fn wo_02_2_default_workspace_bootstrap_tools_has_core_set_without_subagents() {
        let tools = default_workspace_bootstrap_tools();
        let names: Vec<&str> = tools
            .iter()
            .filter_map(|tool| tool.get("name").and_then(Value::as_str))
            .collect();
        assert_eq!(
            names,
            vec![
                "Read",
                "Write",
                "Edit",
                "MultiEdit",
                "Bash",
                "Glob",
                "Grep",
                "LS"
            ]
        );
        for tool in &tools {
            let name = tool["name"].as_str().expect("tool name");
            assert!(
                !is_subagent_orchestration_tool(name),
                "bootstrap catalog must not include subagent tool {name}"
            );
            assert!(
                tool.get("description")
                    .and_then(Value::as_str)
                    .is_some_and(|desc| !desc.trim().is_empty()),
                "bootstrap tool {name} must have a description"
            );
            assert_eq!(
                tool["inputSchema"]["type"],
                json!("object"),
                "bootstrap tool {name} must define an object inputSchema"
            );
        }

        let fabric = ExecutionFabricRegistry::new();
        assert!(
            fabric
                .plane_tools_with_bootstrap("unknown_plane")
                .is_empty()
        );

        fabric
            .upsert_endpoint(PlaneEndpointSpec {
                plane_id: "cold_boot".to_string(),
                mcp_url: "harness://qoder//tmp/bootstrap-ws".to_string(),
                auth_env: None,
                token: None,
                ssh_key: None,
                ssh_auth: None,
            })
            .expect("upsert cold harness endpoint");
        assert!(fabric.plane_tools("cold_boot").is_empty());
        assert_eq!(fabric.plane_tools_with_bootstrap("cold_boot"), tools);

        let probed = vec![json!({
            "name": "read",
            "inputSchema": { "type": "object" }
        })];
        fabric.cache_plane_tools("cold_boot", probed.clone());
        assert_eq!(fabric.plane_tools("cold_boot"), probed);
        assert_eq!(fabric.plane_tools_with_bootstrap("cold_boot"), probed);
    }

    #[tokio::test]
    async fn wo_02_2_upsert_remove_and_persist_endpoints_and_sanitized_catalogs_across_restart() {
        let state_dir = tempfile::tempdir().expect("state dir");
        let fabric = ExecutionFabricRegistry::new();
        fabric.set_state_dir(state_dir.path().to_path_buf());

        assert!(
            fabric
                .upsert_endpoint(PlaneEndpointSpec {
                    plane_id: "bad id!".to_string(),
                    mcp_url: "harness://qoder//tmp/proj".to_string(),
                    auth_env: None,
                    token: None,
                    ssh_key: None,
                    ssh_auth: None,
                })
                .is_err()
        );
        assert!(
            fabric
                .upsert_endpoint(PlaneEndpointSpec {
                    plane_id: "local_bad".to_string(),
                    mcp_url: "harness://unknown//tmp/proj".to_string(),
                    auth_env: None,
                    token: None,
                    ssh_key: None,
                    ssh_auth: None,
                })
                .is_err()
        );

        let harness_ep = PlaneEndpointSpec {
            plane_id: "local_qoder".to_string(),
            mcp_url: "harness://qoder//tmp/work/proj".to_string(),
            auth_env: None,
            token: None,
            ssh_key: None,
            ssh_auth: None,
        };
        fabric
            .upsert_endpoint(harness_ep.clone())
            .expect("upsert harness endpoint");
        assert_eq!(
            fabric.plane_execution_state("local_qoder").phase,
            PlaneExecutionPhase::Cold
        );
        assert!(fabric.lock_state().harness_executors.is_empty());

        fabric.cache_plane_tools(
            "local_qoder",
            vec![
                json!({ "name": "Read", "inputSchema": { "type": "object" } }),
                json!({ "name": "Agent", "inputSchema": { "type": "object" } }),
                json!({ "name": "Task", "inputSchema": { "type": "object" } }),
                json!({ "name": "create_team_task", "inputSchema": { "type": "object" } }),
                json!({ "name": "subagent", "inputSchema": { "type": "object" } }),
                json!({ "name": "spawn_agent", "inputSchema": { "type": "object" } }),
                json!({ "name": "dispatch_agent", "inputSchema": { "type": "object" } }),
                json!({ "name": "mcp__local_mcp__Agent", "inputSchema": { "type": "object" } }),
                json!({ "name": "mcp__molten__Task", "inputSchema": { "type": "object" } }),
                json!({ "name": "mcp_molten_Agent", "inputSchema": { "type": "object" } }),
                json!({ "name": "bash", "_molten_internal": true, "inputSchema": { "type": "object" } }),
            ],
        );
        let filtered_names: Vec<String> = fabric
            .plane_tools("local_qoder")
            .into_iter()
            .filter_map(|tool| tool["name"].as_str().map(str::to_string))
            .collect();
        assert_eq!(filtered_names, vec!["Read", "bash"]);
        assert!(
            fabric.plane_tools("local_qoder")[1]
                .get("_molten_internal")
                .is_none()
        );

        assert_no_legacy_fabric_json_files(state_dir.path());
        let db_path = state_db_path(state_dir.path());
        assert!(db_path.is_file());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let db_mode = fs::metadata(&db_path)
                .expect("state.db metadata")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(db_mode, 0o600);
        }

        // Hand-poison state.db plane_catalogs with subagent entries to prove load sanitizes too.
        {
            let db = StateDb::open(state_dir.path()).expect("open state db");
            assert_eq!(
                db.load_fabric_endpoints()
                    .expect("load endpoints")
                    .get("local_qoder"),
                Some(&harness_ep)
            );
            let mut poisoned = db
                .load_plane_catalogs()
                .expect("load catalogs")
                .remove("local_qoder")
                .expect("local_qoder catalog present");
            poisoned.push(json!({ "name": "Agent" }));
            db.save_plane_catalog("local_qoder", &poisoned)
                .expect("rewrite poisoned catalog");
        }

        // Restart into a fresh registry with zero subprocess wakeups.
        let restarted = ExecutionFabricRegistry::new();
        restarted
            .load_persisted_state(state_dir.path())
            .expect("load persisted state");
        assert_eq!(restarted.endpoint("local_qoder"), Some(harness_ep.clone()));
        assert_eq!(
            restarted.plane_execution_state("local_qoder"),
            PlaneExecutionState {
                plane_id: "local_qoder".to_string(),
                phase: PlaneExecutionPhase::Cold,
                inflight_calls: 0,
                endpoint_url: Some("harness://qoder//tmp/work/proj".to_string()),
                workspace_root: Some("/tmp/work/proj".to_string()),
                cached_tool_count: 2,
            }
        );
        assert!(restarted.lock_state().harness_executors.is_empty());
        let restored_names: Vec<String> = restarted
            .plane_tools("local_qoder")
            .into_iter()
            .filter_map(|tool| tool["name"].as_str().map(str::to_string))
            .collect();
        assert_eq!(restored_names, vec!["Read", "bash"]);

        // Static endpoint declared before load_persisted_state must not be overridden by dynamic file.
        let static_override = PlaneEndpointSpec {
            plane_id: "local_qoder".to_string(),
            mcp_url: "harness://dsh//tmp/static/proj".to_string(),
            auth_env: None,
            token: None,
            ssh_key: None,
            ssh_auth: None,
        };
        let with_static = ExecutionFabricRegistry::new();
        with_static.set_endpoints(vec![static_override.clone()]);
        with_static
            .load_persisted_state(state_dir.path())
            .expect("load persisted alongside static");
        assert_eq!(with_static.endpoint("local_qoder"), Some(static_override));
        assert!(
            with_static.plane_tools("local_qoder").is_empty(),
            "stale catalog from different mcp_url must not hydrate static endpoint"
        );

        // Registering a worker with subagent tools filters and persists clean catalog.
        restarted
            .register_worker(
                "worker_filter",
                "w-1",
                vec![json!({ "name": "Read" }), json!({ "name": "Agent" })],
            )
            .expect("register worker");
        assert_eq!(
            restarted
                .plane_tools("worker_filter")
                .iter()
                .filter_map(|tool| tool["name"].as_str())
                .collect::<Vec<_>>(),
            vec!["Read"]
        );

        // Cold empty worker probed via refresh_worker_tools also filters subagent tools and persists.
        restarted
            .register_worker("worker_probe_filter", "w-2", Vec::new())
            .expect("register cold worker");
        let probe_fabric = restarted.clone();
        let probe_task = tokio::spawn(async move {
            probe_fabric
                .refresh_worker_tools("worker_probe_filter")
                .await
        });
        let claimed = poll_until_claimed(&restarted, "worker_probe_filter", "w-2").await;
        restarted
            .complete_call(
                &claimed.call_id,
                "w-2",
                FabricToolOutcome {
                    content: vec![json!({
                        "type": "text",
                        "text": json!({ "tools": [
                            { "name": "Bash" },
                            { "name": "Task" }
                        ]}).to_string()
                    })],
                    is_error: false,
                },
            )
            .expect("complete probe");
        let probed = tokio::time::timeout(Duration::from_secs(2), probe_task)
            .await
            .expect("probe timeout")
            .expect("probe join")
            .expect("probe succeeds");
        assert_eq!(
            probed
                .iter()
                .filter_map(|tool| tool["name"].as_str())
                .collect::<Vec<_>>(),
            vec!["Bash"]
        );

        // Changing endpoint URL clears stale catalog and removes warm harness entry.
        let _ = restarted
            .harness_executor_for("local_qoder", &harness_ep)
            .expect("lazy harness creation");
        let changed_ep = PlaneEndpointSpec {
            plane_id: "local_qoder".to_string(),
            mcp_url: "harness://qoder//tmp/work/other".to_string(),
            auth_env: None,
            token: None,
            ssh_key: None,
            ssh_auth: None,
        };
        restarted
            .upsert_endpoint(changed_ep.clone())
            .expect("upsert changed url");
        assert!(!restarted.has_endpoint_catalog("local_qoder"));
        assert!(restarted.lock_state().harness_executors.is_empty());

        // Removing dynamic endpoint deletes it and its persisted catalog.
        assert!(restarted.remove_endpoint("local_qoder"));
        assert!(!restarted.remove_endpoint("local_qoder"));
        assert!(restarted.endpoint("local_qoder").is_none());

        assert_no_legacy_fabric_json_files(state_dir.path());
        {
            let db = StateDb::open(state_dir.path()).expect("open state db after remove");
            assert!(
                !db.load_fabric_endpoints()
                    .expect("endpoints after remove")
                    .contains_key("local_qoder")
            );
            let persisted = db.load_plane_catalogs().expect("catalogs after remove");
            assert!(!persisted.contains_key("local_qoder"));
            assert!(persisted.contains_key("worker_filter"));
            assert!(persisted.contains_key("worker_probe_filter"));
        }

        let after_remove = ExecutionFabricRegistry::new();
        after_remove
            .load_persisted_state(state_dir.path())
            .expect("reload after remove");
        assert!(after_remove.endpoint("local_qoder").is_none());
        assert!(!after_remove.has_endpoint_catalog("local_qoder"));
        assert_eq!(
            after_remove
                .plane_tools("worker_filter")
                .iter()
                .filter_map(|tool| tool["name"].as_str())
                .collect::<Vec<_>>(),
            vec!["Read"]
        );
        assert_eq!(
            after_remove
                .plane_tools("worker_probe_filter")
                .iter()
                .filter_map(|tool| tool["name"].as_str())
                .collect::<Vec<_>>(),
            vec!["Bash"]
        );
    }

    #[tokio::test]
    async fn wo_02_2_case_insensitive_tool_classification_and_dispatch() {
        let fabric = ExecutionFabricRegistry::new();
        fabric
            .register_worker(
                "case_plane",
                "w-case",
                vec![
                    json!({ "name": "bash", "inputSchema": { "type": "object" } }),
                    json!({ "name": "Read", "inputSchema": { "type": "object", "title": "exact" } }),
                    json!({ "name": "read", "inputSchema": { "type": "object", "title": "lower" } }),
                ],
            )
            .expect("register worker");

        assert!(matches!(
            fabric.classify_tool_target("case_plane", "Bash"),
            FabricToolTarget::RemotePlane { ref remote_tool_name, .. } if remote_tool_name == "bash"
        ));
        assert!(matches!(
            fabric.classify_tool_target("case_plane", "mcp__local_mcp__BASH"),
            FabricToolTarget::RemotePlane { ref remote_tool_name, .. } if remote_tool_name == "bash"
        ));
        assert!(matches!(
            fabric.classify_tool_target("case_plane", "read"),
            FabricToolTarget::RemotePlane { ref remote_tool_name, tool_schema: Some(ref schema) }
                if remote_tool_name == "read" && schema["title"] == json!("lower")
        ));
        assert!(matches!(
            fabric.classify_tool_target("case_plane", "Read"),
            FabricToolTarget::RemotePlane { ref remote_tool_name, tool_schema: Some(ref schema) }
                if remote_tool_name == "Read" && schema["title"] == json!("exact")
        ));

        let dispatch_fabric = fabric.clone();
        let dispatch_task = tokio::spawn(async move {
            dispatch_fabric
                .dispatch_tool_call(
                    "case_plane",
                    "sess-case",
                    "Bash",
                    json!({ "command": "pwd" }),
                    Duration::from_secs(2),
                )
                .await
        });
        let claimed = poll_until_claimed(&fabric, "case_plane", "w-case").await;
        assert_eq!(claimed.tool_name, "bash");
        fabric
            .complete_call(
                &claimed.call_id,
                "w-case",
                FabricToolOutcome {
                    content: vec![json!({ "type": "text", "text": "ok" })],
                    is_error: false,
                },
            )
            .expect("complete call");
        let outcome = tokio::time::timeout(Duration::from_secs(2), dispatch_task)
            .await
            .expect("dispatch timeout")
            .expect("dispatch join")
            .expect("dispatch outcome");
        assert!(!outcome.is_error);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn wo_02_2_plane_execution_phase_transitions_and_harness_lazy_cold_state() {
        let fabric = ExecutionFabricRegistry::new();
        assert_eq!(
            fabric.plane_execution_state("missing"),
            PlaneExecutionState {
                plane_id: "missing".to_string(),
                phase: PlaneExecutionPhase::Cold,
                inflight_calls: 0,
                endpoint_url: None,
                workspace_root: None,
                cached_tool_count: 0,
            }
        );

        let missing_json =
            serde_json::to_value(fabric.plane_execution_state("missing")).expect("serialize state");
        assert_eq!(missing_json["phase"], json!("cold"));
        assert_eq!(missing_json["planeId"], json!("missing"));
        assert_eq!(missing_json["inflightCalls"], json!(0));
        assert_eq!(missing_json["cachedToolCount"], json!(0));
        assert!(missing_json.get("endpointUrl").is_none());
        assert!(missing_json.get("workspaceRoot").is_none());

        for (raw, expected) in [
            ("qoder", ColdHarnessKind::Qodercli),
            ("qodercli", ColdHarnessKind::Qodercli),
            ("claude", ColdHarnessKind::Claude),
            ("claude-code", ColdHarnessKind::Claude),
            ("dsh", ColdHarnessKind::Dsh),
            ("deepseek-harness", ColdHarnessKind::Dsh),
        ] {
            assert_eq!(
                cold_harness_kind_from_target(raw).expect("valid kind"),
                expected
            );
        }
        assert!(cold_harness_kind_from_target("unknown").is_err());

        let harness_ep = PlaneEndpointSpec {
            plane_id: "b_harness".to_string(),
            mcp_url: "harness://claude-code//tmp/alice/repo".to_string(),
            auth_env: None,
            token: None,
            ssh_key: None,
            ssh_auth: None,
        };
        fabric
            .upsert_endpoint(harness_ep.clone())
            .expect("upsert harness");
        fabric.refresh_all_endpoints().await;
        assert!(fabric.lock_state().harness_executors.is_empty());
        assert_eq!(
            fabric.plane_execution_state("b_harness").phase,
            PlaneExecutionPhase::Cold
        );
        assert_eq!(
            fabric
                .plane_execution_state("b_harness")
                .workspace_root
                .as_deref(),
            Some("/tmp/alice/repo")
        );
        let executor = fabric
            .harness_executor_for("b_harness", &harness_ep)
            .expect("lazy build executor");
        assert!(!executor.is_warm());
        assert_eq!(
            fabric.plane_execution_state("b_harness").phase,
            PlaneExecutionPhase::Cold
        );

        {
            let _inflight = fabric.enter_endpoint_inflight("b_harness");
            assert_eq!(
                fabric.plane_execution_state("b_harness").phase,
                PlaneExecutionPhase::Busy
            );
            assert_eq!(fabric.plane_execution_state("b_harness").inflight_calls, 1);
            {
                let _waking = fabric.enter_waking_plane("b_harness");
                assert_eq!(
                    fabric.plane_execution_state("b_harness").phase,
                    PlaneExecutionPhase::Waking
                );
            }
            assert_eq!(
                fabric.plane_execution_state("b_harness").phase,
                PlaneExecutionPhase::Busy
            );
        }
        assert_eq!(
            fabric.plane_execution_state("b_harness").phase,
            PlaneExecutionPhase::Cold
        );
        assert_eq!(fabric.plane_execution_state("b_harness").inflight_calls, 0);

        fabric
            .register_worker("a_worker", "w-1", vec![json!({ "name": "Read" })])
            .expect("register worker");
        assert_eq!(
            fabric.plane_execution_state("a_worker").phase,
            PlaneExecutionPhase::WarmIdle
        );
        let dispatch_fabric = fabric.clone();
        let dispatch_task = tokio::spawn(async move {
            dispatch_fabric
                .dispatch_tool_call(
                    "a_worker",
                    "sess-state",
                    "Read",
                    json!({ "file_path": "x.rs" }),
                    Duration::from_secs(2),
                )
                .await
        });
        let claimed = poll_until_claimed(&fabric, "a_worker", "w-1").await;
        assert_eq!(
            fabric.plane_execution_state("a_worker").phase,
            PlaneExecutionPhase::Busy
        );
        assert_eq!(fabric.plane_execution_state("a_worker").inflight_calls, 1);
        fabric
            .complete_call(
                &claimed.call_id,
                "w-1",
                FabricToolOutcome {
                    content: vec![json!({ "type": "text", "text": "done" })],
                    is_error: false,
                },
            )
            .expect("complete call");
        let _ = tokio::time::timeout(Duration::from_secs(2), dispatch_task)
            .await
            .expect("dispatch timeout")
            .expect("join")
            .expect("outcome");
        assert_eq!(
            fabric.plane_execution_state("a_worker").phase,
            PlaneExecutionPhase::WarmIdle
        );
        assert_eq!(fabric.plane_execution_state("a_worker").inflight_calls, 0);

        // Warm SSH session reports WarmIdle then returns to Cold after idle reap.
        let ssh =
            FakeSshProgram::new(&json!([{ "name": "Read", "inputSchema": { "type": "object" } }]));
        fabric.set_ssh_program(ssh.program());
        fabric.set_ssh_idle_timeout(Duration::from_millis(150));
        fabric
            .upsert_endpoint(ssh_endpoint("c_ssh", "ssh://dev@box.example/srv/app"))
            .expect("upsert ssh");
        assert_eq!(
            fabric.plane_execution_state("c_ssh").phase,
            PlaneExecutionPhase::Cold
        );
        assert_eq!(
            fabric
                .plane_execution_state("c_ssh")
                .workspace_root
                .as_deref(),
            Some("/srv/app")
        );
        let outcome = tokio::time::timeout(
            Duration::from_secs(2),
            fabric.dispatch_tool_call(
                "c_ssh",
                "sess-ssh",
                "Read",
                json!({ "file_path": "a.rs" }),
                Duration::from_secs(2),
            ),
        )
        .await
        .expect("ssh dispatch timeout")
        .expect("ssh dispatch");
        assert!(!outcome.is_error);
        assert_eq!(
            fabric.plane_execution_state("c_ssh").phase,
            PlaneExecutionPhase::WarmIdle
        );
        assert_eq!(fabric.plane_execution_state("c_ssh").cached_tool_count, 1);

        let states = fabric.plane_execution_states();
        let ids: Vec<&str> = states.iter().map(|s| s.plane_id.as_str()).collect();
        assert_eq!(ids, vec!["a_worker", "b_harness", "c_ssh"]);
        let warm_idle_json = serde_json::to_value(PlaneExecutionPhase::WarmIdle).expect("serde");
        assert_eq!(warm_idle_json, json!("warm_idle"));

        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while fabric.plane_execution_state("c_ssh").phase != PlaneExecutionPhase::Cold {
            assert!(
                tokio::time::Instant::now() < deadline,
                "ssh plane did not return to cold after idle reap"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    #[test]
    fn wo_02_2_static_endpoint_rejects_dynamic_replace_and_remove() {
        let state_dir = tempfile::tempdir().expect("state dir");
        let fabric = ExecutionFabricRegistry::new();
        fabric.set_state_dir(state_dir.path().to_path_buf());

        let initial_dyn = PlaneEndpointSpec {
            plane_id: "shared_ep".to_string(),
            mcp_url: "http://127.0.0.1:9001/mcp".to_string(),
            auth_env: None,
            token: None,
            ssh_key: None,
            ssh_auth: Some(false),
        };
        fabric
            .upsert_endpoint(initial_dyn.clone())
            .expect("seed dynamic endpoint");
        assert!(!fabric.is_static_endpoint("shared_ep"));
        assert!(!fabric.is_static_endpoint(""));
        assert!(!fabric.is_static_endpoint("unknown"));

        assert_no_legacy_fabric_json_files(state_dir.path());
        let (endpoints_before, catalogs_before) = {
            let db = StateDb::open(state_dir.path()).expect("open db before static");
            (
                db.load_fabric_endpoints()
                    .expect("read endpoints before static"),
                db.load_plane_catalogs()
                    .expect("read catalogs before static"),
            )
        };

        let static_ep = PlaneEndpointSpec {
            plane_id: "shared_ep".to_string(),
            mcp_url: "http://127.0.0.1:9002/mcp".to_string(),
            auth_env: None,
            token: None,
            ssh_key: None,
            ssh_auth: Some(false),
        };
        fabric.set_endpoints(vec![static_ep.clone()]);
        assert!(fabric.is_static_endpoint("shared_ep"));
        assert!(fabric.is_static_endpoint(" shared_ep "));
        assert_eq!(fabric.endpoint("shared_ep"), Some(static_ep.clone()));

        let replace_err = fabric
            .upsert_endpoint(PlaneEndpointSpec {
                plane_id: "shared_ep".to_string(),
                mcp_url: "http://127.0.0.1:9003/mcp".to_string(),
                auth_env: None,
                token: None,
                ssh_key: None,
                ssh_auth: Some(false),
            })
            .expect_err("static endpoint must reject dynamic replacement");
        assert!(
            replace_err.contains("statically configured"),
            "unexpected replace error: {replace_err}"
        );
        assert_eq!(fabric.endpoint("shared_ep"), Some(static_ep.clone()));
        {
            let db = StateDb::open(state_dir.path()).expect("open db after replace");
            assert_eq!(
                db.load_fabric_endpoints()
                    .expect("read endpoints after replace"),
                endpoints_before
            );
            assert_eq!(
                db.load_plane_catalogs()
                    .expect("read catalogs after replace"),
                catalogs_before
            );
        }

        let remove_err = fabric
            .try_remove_endpoint("shared_ep")
            .expect_err("static endpoint must reject dynamic removal");
        assert!(
            remove_err.contains("statically configured"),
            "unexpected remove error: {remove_err}"
        );
        assert!(!fabric.remove_endpoint("shared_ep"));
        assert!(fabric.is_static_endpoint("shared_ep"));
        assert_eq!(fabric.endpoint("shared_ep"), Some(static_ep));
        {
            let db = StateDb::open(state_dir.path()).expect("open db after remove");
            assert_eq!(
                db.load_fabric_endpoints()
                    .expect("read endpoints after remove"),
                endpoints_before
            );
            assert_eq!(
                db.load_plane_catalogs()
                    .expect("read catalogs after remove"),
                catalogs_before
            );
        }

        assert_eq!(fabric.try_remove_endpoint("missing"), Ok(false));
        assert_eq!(fabric.try_remove_endpoint("   "), Ok(false));
    }

    #[test]
    fn wo_02_2_upsert_and_remove_write_failure_preserve_live_routes_and_restart() {
        let state_dir = tempfile::tempdir().expect("state dir");
        let backup_dir = tempfile::tempdir().expect("backup dir");
        let db_path = state_db_path(state_dir.path());
        let sidecars = ["", "-wal", "-shm"];

        let fabric = ExecutionFabricRegistry::new();
        fabric.set_state_dir(state_dir.path().to_path_buf());
        let orig_ep = PlaneEndpointSpec {
            plane_id: "dyn_plane".to_string(),
            mcp_url: "http://127.0.0.1:9101/mcp".to_string(),
            auth_env: None,
            token: None,
            ssh_key: None,
            ssh_auth: Some(false),
        };
        let orig_tools = vec![json!({ "name": "Read", "inputSchema": { "type": "object" } })];
        fabric.upsert_endpoint(orig_ep.clone()).expect("seed ep");
        fabric.cache_plane_tools("dyn_plane", orig_tools.clone());
        assert_no_legacy_fabric_json_files(state_dir.path());

        let new_ep = PlaneEndpointSpec {
            plane_id: "dyn_plane".to_string(),
            mcp_url: "http://127.0.0.1:9102/mcp".to_string(),
            auth_env: None,
            token: None,
            ssh_key: None,
            ssh_auth: Some(false),
        };

        let move_db_out = |dir: &Path, dst: &Path| {
            for suffix in sidecars {
                let src = PathBuf::from(format!("{}{suffix}", state_db_path(dir).display()));
                let target = dst.join(format!("state.db{suffix}"));
                if src.exists() {
                    fs::rename(&src, &target).expect("move state.db artifact to backup");
                }
            }
        };
        let move_db_in = |src_dir: &Path, dir: &Path| {
            for suffix in sidecars {
                let src = src_dir.join(format!("state.db{suffix}"));
                let target = PathBuf::from(format!("{}{suffix}", state_db_path(dir).display()));
                if src.exists() {
                    fs::rename(&src, &target).expect("restore state.db artifact");
                }
            }
        };

        // Failure 1: state.db replaced with a directory -> upsert/remove fail without mutating memory.
        move_db_out(state_dir.path(), backup_dir.path());
        fs::create_dir(&db_path).expect("replace state.db with dir");
        assert!(fabric.upsert_endpoint(new_ep.clone()).is_err());
        assert_eq!(fabric.endpoint("dyn_plane"), Some(orig_ep.clone()));
        assert_eq!(fabric.plane_tools("dyn_plane"), orig_tools);
        assert!(fabric.try_remove_endpoint("dyn_plane").is_err());
        assert!(!fabric.remove_endpoint("dyn_plane"));
        assert_eq!(fabric.endpoint("dyn_plane"), Some(orig_ep.clone()));
        assert_eq!(fabric.plane_tools("dyn_plane"), orig_tools);

        fs::remove_dir(&db_path).expect("remove state.db dir");
        move_db_in(backup_dir.path(), state_dir.path());
        let restarted = ExecutionFabricRegistry::new();
        restarted
            .load_persisted_state(state_dir.path())
            .expect("restart after state.db dir failure");
        assert_eq!(restarted.endpoint("dyn_plane"), Some(orig_ep.clone()));
        assert_eq!(restarted.plane_tools("dyn_plane"), orig_tools);

        // Failure 2: state.db replaced with corrupt bytes -> upsert/remove fail cleanly.
        move_db_out(state_dir.path(), backup_dir.path());
        fs::write(&db_path, b"not-a-sqlite-database").expect("write corrupt state.db");
        assert!(fabric.upsert_endpoint(new_ep.clone()).is_err());
        assert_eq!(fabric.endpoint("dyn_plane"), Some(orig_ep.clone()));
        assert_eq!(fabric.plane_tools("dyn_plane"), orig_tools);
        assert!(fabric.try_remove_endpoint("dyn_plane").is_err());
        assert!(!fabric.remove_endpoint("dyn_plane"));
        assert_eq!(fabric.endpoint("dyn_plane"), Some(orig_ep.clone()));
        assert_eq!(fabric.plane_tools("dyn_plane"), orig_tools);

        fs::remove_file(&db_path).expect("remove corrupt state.db");
        move_db_in(backup_dir.path(), state_dir.path());
        let restarted2 = ExecutionFabricRegistry::new();
        restarted2
            .load_persisted_state(state_dir.path())
            .expect("restart after corrupt state.db failure");
        assert_eq!(restarted2.endpoint("dyn_plane"), Some(orig_ep.clone()));
        assert_eq!(restarted2.plane_tools("dyn_plane"), orig_tools);

        // Failure 3: state_dir points to a regular file -> upsert/remove deterministically fail.
        let bad_state_file = backup_dir.path().join("not_a_dir");
        fs::write(&bad_state_file, b"file").expect("create regular file");
        fabric.set_state_dir(bad_state_file);
        assert!(fabric.upsert_endpoint(new_ep).is_err());
        assert_eq!(fabric.endpoint("dyn_plane"), Some(orig_ep.clone()));
        assert_eq!(fabric.plane_tools("dyn_plane"), orig_tools);
        assert!(fabric.try_remove_endpoint("dyn_plane").is_err());
        assert!(!fabric.remove_endpoint("dyn_plane"));
        assert_eq!(fabric.endpoint("dyn_plane"), Some(orig_ep.clone()));
        assert_eq!(fabric.plane_tools("dyn_plane"), orig_tools);
        assert_no_legacy_fabric_json_files(state_dir.path());
        let db = StateDb::open(state_dir.path()).expect("reopen state db");
        assert_eq!(
            db.load_fabric_endpoints()
                .expect("endpoints untouched")
                .get("dyn_plane"),
            Some(&orig_ep)
        );
        assert_eq!(
            db.load_plane_catalogs()
                .expect("catalogs untouched")
                .get("dyn_plane"),
            Some(&orig_tools)
        );
    }

    #[test]
    fn wo_02_2_worker_to_endpoint_switch_clears_old_worker_catalog_and_hydrate_rejects_null_url() {
        let state_dir = tempfile::tempdir().expect("state dir");
        let fabric = ExecutionFabricRegistry::new();
        fabric.set_state_dir(state_dir.path().to_path_buf());

        fabric
            .register_worker(
                "switch_plane",
                "w-old",
                vec![json!({ "name": "OldWorkerTool", "inputSchema": { "type": "object" } })],
            )
            .expect("register worker");
        assert!(fabric.has_endpoint_catalog("switch_plane"));
        assert!(fabric.unregister_worker("switch_plane", "w-old"));

        let new_ep = PlaneEndpointSpec {
            plane_id: "switch_plane".to_string(),
            mcp_url: "http://127.0.0.1:9201/mcp".to_string(),
            auth_env: None,
            token: None,
            ssh_key: None,
            ssh_auth: Some(false),
        };
        fabric
            .upsert_endpoint(new_ep.clone())
            .expect("switch worker plane to endpoint");
        assert!(!fabric.has_endpoint_catalog("switch_plane"));
        assert!(fabric.plane_tools("switch_plane").is_empty());

        assert_no_legacy_fabric_json_files(state_dir.path());
        {
            let db = StateDb::open(state_dir.path()).expect("open db after switch");
            assert!(
                !db.load_plane_catalogs()
                    .expect("load catalogs after switch")
                    .contains_key("switch_plane")
            );
        }

        let restarted = ExecutionFabricRegistry::new();
        restarted
            .load_persisted_state(state_dir.path())
            .expect("reload after switch");
        assert_eq!(restarted.endpoint("switch_plane"), Some(new_ep.clone()));
        assert!(!restarted.has_endpoint_catalog("switch_plane"));
        assert!(restarted.plane_tools("switch_plane").is_empty());

        // Persisted worker catalog without a fabric_endpoints row must never hydrate onto a
        // same-named static endpoint, and a dynamic endpoint catalog with a mismatched URL must
        // not hydrate onto a static override either.
        let legacy_dir = tempfile::tempdir().expect("legacy dir");
        {
            let db = StateDb::open(legacy_dir.path()).expect("open legacy state db");
            db.save_plane_catalog("worker_only_ep", &[json!({ "name": "StaleWorkerTool" })])
                .expect("seed orphan worker catalog");
            db.upsert_fabric_endpoint_tx(
                &PlaneEndpointSpec {
                    plane_id: "mismatch_ep".to_string(),
                    mcp_url: "http://127.0.0.1:9202/mcp".to_string(),
                    auth_env: None,
                    token: None,
                    ssh_key: None,
                    ssh_auth: Some(false),
                },
                Some(Some(&[json!({ "name": "MismatchRead" })])),
            )
            .expect("seed mismatch dynamic endpoint");
            db.upsert_fabric_endpoint_tx(
                &PlaneEndpointSpec {
                    plane_id: "dyn_ok".to_string(),
                    mcp_url: "http://127.0.0.1:9203/mcp".to_string(),
                    auth_env: None,
                    token: None,
                    ssh_key: None,
                    ssh_auth: Some(false),
                },
                Some(Some(&[json!({ "name": "DynOkRead" })])),
            )
            .expect("seed dyn_ok endpoint");
        }

        let legacy_loaded = ExecutionFabricRegistry::new();
        legacy_loaded.set_endpoints(vec![
            PlaneEndpointSpec {
                plane_id: "worker_only_ep".to_string(),
                mcp_url: "http://127.0.0.1:9201/mcp".to_string(),
                auth_env: None,
                token: None,
                ssh_key: None,
                ssh_auth: Some(false),
            },
            PlaneEndpointSpec {
                plane_id: "mismatch_ep".to_string(),
                mcp_url: "http://127.0.0.1:9299/mcp".to_string(),
                auth_env: None,
                token: None,
                ssh_key: None,
                ssh_auth: Some(false),
            },
        ]);
        legacy_loaded
            .load_persisted_state(legacy_dir.path())
            .expect("load persisted state");
        assert!(legacy_loaded.plane_tools("worker_only_ep").is_empty());
        assert!(legacy_loaded.plane_tools("mismatch_ep").is_empty());
        assert_eq!(
            legacy_loaded
                .plane_tools("dyn_ok")
                .iter()
                .filter_map(|t| t["name"].as_str())
                .collect::<Vec<_>>(),
            vec!["DynOkRead"]
        );

        // Static set_endpoints after worker registration also refuses to hydrate null-url worker catalog.
        let worker_then_static = ExecutionFabricRegistry::new();
        worker_then_static
            .register_worker("p_stat", "w-1", vec![json!({ "name": "OldWorkerTool" })])
            .expect("register worker");
        assert!(worker_then_static.unregister_worker("p_stat", "w-1"));
        worker_then_static.set_endpoints(vec![PlaneEndpointSpec {
            plane_id: "p_stat".to_string(),
            mcp_url: "http://127.0.0.1:9203/mcp".to_string(),
            auth_env: None,
            token: None,
            ssh_key: None,
            ssh_auth: Some(false),
        }]);
        assert!(worker_then_static.plane_tools("p_stat").is_empty());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn wo_02_2_empty_catalog_preserves_client_orchestration_and_interactive_tools() {
        let fabric = ExecutionFabricRegistry::new();
        fabric
            .register_worker("empty_worker", "w-empty", Vec::new())
            .expect("register empty worker");
        let ssh = FakeSshProgram::new(&json!([{ "name": "Read" }]));
        fabric.set_ssh_program(ssh.program());
        fabric
            .upsert_endpoint(ssh_endpoint("empty_ep", "ssh://dev@box.example/srv/repo"))
            .expect("upsert unprobed ssh endpoint");

        let client_tools = [
            "Agent",
            "Task",
            "create_team_task",
            "subagent",
            "spawn_agent",
            "dispatch_agent",
            "mcp__local_mcp__Agent",
            "mcp__molten__Task",
            "mcp_molten_Agent",
            "AskUserQuestion",
            "ExitPlanMode",
            "EnterPlanMode",
            "TodoWrite",
            "mcp__local_mcp__AskUserQuestion",
        ];
        for plane in ["empty_worker", "empty_ep"] {
            for tool in client_tools {
                assert_eq!(
                    fabric.classify_tool_target(plane, tool),
                    FabricToolTarget::ClientFallback,
                    "empty/unprobed plane {plane} must keep {tool} on client"
                );
            }
            assert!(matches!(
                fabric.classify_tool_target(plane, "Read"),
                FabricToolTarget::RemotePlane { ref remote_tool_name, .. } if remote_tool_name == "Read"
            ));
        }

        // Dispatching orchestration tools against an unprobed cold SSH endpoint must not wake it.
        for tool in ["Agent", "Task", "mcp__local_mcp__Agent"] {
            assert!(
                fabric
                    .dispatch_tool_call(
                        "empty_ep",
                        "sess-orch",
                        tool,
                        json!({ "prompt": "hi" }),
                        Duration::from_secs(1),
                    )
                    .await
                    .is_none()
            );
        }
        assert_eq!(ssh.spawn_count(), 0);
        assert!(!fabric.has_endpoint_catalog("empty_ep"));

        // Sanitized-to-empty probed catalog still falls back.
        fabric.cache_plane_tools("empty_ep", vec![json!({ "name": "Agent" })]);
        assert!(fabric.plane_tools("empty_ep").is_empty());
        assert_eq!(
            fabric.classify_tool_target("empty_ep", "Agent"),
            FabricToolTarget::ClientFallback
        );
        assert_eq!(
            fabric.classify_tool_target("empty_ep", "Read"),
            FabricToolTarget::ClientFallback
        );
    }

    #[tokio::test]
    async fn wo_02_2_session_active_calls_dedups_and_releases_concurrent_worker_and_endpoint_calls()
    {
        let fabric = ExecutionFabricRegistry::new();
        assert!(fabric.session_active_calls("").is_empty());
        assert!(fabric.session_active_calls("sess-missing").is_empty());

        // Worker concurrent duplicate calls + timeout + cancel (drop future).
        fabric
            .register_worker(
                "w_plane",
                "w-1",
                vec![
                    json!({ "name": "Read", "inputSchema": { "type": "object" } }),
                    json!({ "name": "Bash", "inputSchema": { "type": "object" } }),
                ],
            )
            .expect("register worker");

        let f1 = fabric.clone();
        let t1 = tokio::spawn(async move {
            f1.dispatch_tool_call(
                "w_plane",
                "sess-a",
                "Read",
                json!({ "file_path": "1.rs" }),
                Duration::from_secs(2),
            )
            .await
        });
        let f2 = fabric.clone();
        let t2 = tokio::spawn(async move {
            f2.dispatch_tool_call(
                "w_plane",
                "sess-a",
                "Read",
                json!({ "file_path": "2.rs" }),
                Duration::from_secs(2),
            )
            .await
        });
        let f3 = fabric.clone();
        let t3 = tokio::spawn(async move {
            f3.dispatch_tool_call(
                "w_plane",
                "sess-b",
                "Bash",
                json!({ "command": "pwd" }),
                Duration::from_secs(2),
            )
            .await
        });

        let c1 = poll_until_claimed(&fabric, "w_plane", "w-1").await;
        let c2 = poll_until_claimed(&fabric, "w_plane", "w-1").await;
        let c3 = poll_until_claimed(&fabric, "w_plane", "w-1").await;
        assert_eq!(fabric.session_active_calls("sess-a"), vec!["Read"]);
        assert_eq!(fabric.session_active_calls("sess-b"), vec!["Bash"]);
        assert_eq!(fabric.plane_execution_state("w_plane").inflight_calls, 3);

        let mut read_claims = [c1, c2, c3]
            .into_iter()
            .filter(|c| c.session_id == "sess-a")
            .collect::<Vec<_>>();
        assert_eq!(read_claims.len(), 2);
        let first_read = read_claims.remove(0);
        let second_read = read_claims.remove(0);
        fabric
            .complete_call(
                &first_read.call_id,
                "w-1",
                FabricToolOutcome {
                    content: vec![json!({ "type": "text", "text": "r1" })],
                    is_error: false,
                },
            )
            .expect("complete first read");
        assert_eq!(fabric.session_active_calls("sess-a"), vec!["Read"]);

        fabric
            .complete_call(
                &second_read.call_id,
                "w-1",
                FabricToolOutcome {
                    content: vec![json!({ "type": "text", "text": "r2" })],
                    is_error: false,
                },
            )
            .expect("complete second read");
        let _ = tokio::time::timeout(Duration::from_secs(2), t1)
            .await
            .expect("t1 timeout")
            .expect("t1");
        let _ = tokio::time::timeout(Duration::from_secs(2), t2)
            .await
            .expect("t2 timeout")
            .expect("t2");
        assert!(fabric.session_active_calls("sess-a").is_empty());
        assert_eq!(fabric.session_active_calls("sess-b"), vec!["Bash"]);

        // External cancellation (future drop) must release worker inflight & pending queue.
        let cancel_res = tokio::time::timeout(
            Duration::from_millis(60),
            fabric.dispatch_tool_call(
                "w_plane",
                "sess-cancel",
                "Read",
                json!({ "file_path": "never.rs" }),
                Duration::from_secs(2),
            ),
        )
        .await;
        assert!(cancel_res.is_err());
        assert!(fabric.session_active_calls("sess-cancel").is_empty());
        assert!(
            fabric
                .lock_state()
                .pending
                .get("w_plane")
                .is_none_or(VecDeque::is_empty)
        );
        assert_eq!(fabric.plane_execution_state("w_plane").inflight_calls, 1);

        // Worker timeout releases session_active_calls and inflight_calls.
        let timeout_out = tokio::time::timeout(
            Duration::from_secs(2),
            fabric.dispatch_tool_call(
                "w_plane",
                "sess-timeout",
                "Read",
                json!({ "file_path": "slow.rs" }),
                Duration::from_millis(50),
            ),
        )
        .await
        .expect("worker timeout outer guard")
        .expect("worker timeout outcome");
        assert!(timeout_out.is_error);
        assert!(fabric.session_active_calls("sess-timeout").is_empty());
        assert_eq!(fabric.plane_execution_state("w_plane").inflight_calls, 1);

        t3.abort();
        let _ = tokio::time::timeout(Duration::from_secs(2), t3)
            .await
            .expect("t3 abort timeout");
        assert!(fabric.session_active_calls("sess-b").is_empty());
        assert_eq!(fabric.plane_execution_state("w_plane").inflight_calls, 0);
        assert_eq!(
            fabric.plane_execution_state("w_plane").phase,
            PlaneExecutionPhase::WarmIdle
        );

        // Endpoint concurrent duplicate calls + release + timeout + cancel.
        let entered = Arc::new(Notify::new());
        let gate = Arc::new(Notify::new());
        let entered_srv = Arc::clone(&entered);
        let gate_srv = Arc::clone(&gate);
        let app = Router::new().route(
            "/mcp",
            post(move |axum::Json(payload): axum::Json<Value>| {
                let entered = Arc::clone(&entered_srv);
                let gate = Arc::clone(&gate_srv);
                async move {
                    let id = payload.get("id").cloned().unwrap_or(Value::Null);
                    entered.notify_waiters();
                    gate.notified().await;
                    axum::Json(json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "content": [{ "type": "text", "text": "ok" }],
                            "isError": false
                        }
                    }))
                }
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        fabric
            .upsert_endpoint(PlaneEndpointSpec {
                plane_id: "ep_plane".to_string(),
                mcp_url: format!("http://{addr}/mcp"),
                auth_env: None,
                token: None,
                ssh_key: None,
                ssh_auth: Some(false),
            })
            .expect("upsert http ep");
        fabric.cache_plane_tools(
            "ep_plane",
            vec![
                json!({ "name": "Read", "inputSchema": { "type": "object" } }),
                json!({ "name": "Write", "inputSchema": { "type": "object" } }),
            ],
        );

        let ef1 = fabric.clone();
        let et1 = tokio::spawn(async move {
            ef1.dispatch_tool_call(
                "ep_plane",
                "sess-ep",
                "Read",
                json!({ "file_path": "a" }),
                Duration::from_secs(2),
            )
            .await
        });
        let ef2 = fabric.clone();
        let et2 = tokio::spawn(async move {
            ef2.dispatch_tool_call(
                "ep_plane",
                "sess-ep",
                "Read",
                json!({ "file_path": "b" }),
                Duration::from_secs(2),
            )
            .await
        });
        let ef3 = fabric.clone();
        let et3 = tokio::spawn(async move {
            ef3.dispatch_tool_call(
                "ep_plane",
                "sess-ep",
                "Write",
                json!({ "file_path": "c", "content": "x" }),
                Duration::from_secs(2),
            )
            .await
        });

        let wait_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while fabric.plane_execution_state("ep_plane").inflight_calls < 3 {
            assert!(
                !et1.is_finished() && !et2.is_finished() && !et3.is_finished(),
                "endpoint call task exited before reaching 3 inflight calls"
            );
            assert!(tokio::time::Instant::now() < wait_deadline);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(
            fabric.session_active_calls("sess-ep"),
            vec!["Read", "Write"]
        );

        // Abort one duplicate Read; the other Read and Write remain active.
        et1.abort();
        let _ = tokio::time::timeout(Duration::from_secs(2), et1)
            .await
            .expect("et1 abort timeout");
        assert_eq!(
            fabric.session_active_calls("sess-ep"),
            vec!["Read", "Write"]
        );
        assert_eq!(fabric.plane_execution_state("ep_plane").inflight_calls, 2);

        // Release remaining calls.
        gate.notify_waiters();
        let _ = tokio::time::timeout(Duration::from_secs(2), et2)
            .await
            .expect("et2 timeout")
            .expect("et2");
        let _ = tokio::time::timeout(Duration::from_secs(2), et3)
            .await
            .expect("et3 timeout")
            .expect("et3");
        assert!(fabric.session_active_calls("sess-ep").is_empty());
        assert_eq!(fabric.plane_execution_state("ep_plane").inflight_calls, 0);

        // Endpoint timeout releases count and session call.
        let ep_timeout = tokio::time::timeout(
            Duration::from_secs(2),
            fabric.dispatch_tool_call(
                "ep_plane",
                "sess-ep-timeout",
                "Read",
                json!({ "file_path": "slow" }),
                Duration::from_millis(60),
            ),
        )
        .await
        .expect("ep timeout outer guard")
        .expect("ep timeout outcome");
        assert!(ep_timeout.is_error);
        assert!(fabric.session_active_calls("sess-ep-timeout").is_empty());
        assert_eq!(fabric.plane_execution_state("ep_plane").inflight_calls, 0);
        server.abort();
    }

    #[cfg(unix)]
    fn pid_is_alive(pid: u32) -> bool {
        std::process::Command::new("kill")
            .args(["-0", &pid.to_string()])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .is_ok_and(|status| status.success())
    }

    #[cfg(unix)]
    async fn wait_for_file(path: &Path, timeout: Duration) {
        let deadline = tokio::time::Instant::now() + timeout;
        while !path.exists() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for {}",
                path.display()
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    #[cfg(unix)]
    async fn wait_for_pid_exit(pid_file: &Path, timeout: Duration) {
        let deadline = tokio::time::Instant::now() + timeout;
        let pid: u32 = loop {
            match fs::read_to_string(pid_file) {
                Ok(pid_text) => match pid_text.trim().parse::<u32>() {
                    Ok(pid) => break pid,
                    Err(err) => {
                        assert!(
                            tokio::time::Instant::now() < deadline,
                            "timed out parsing pid from {} (last content: {pid_text:?}): {err}",
                            pid_file.display()
                        );
                    }
                },
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                    assert!(
                        tokio::time::Instant::now() < deadline,
                        "timed out waiting for pid file {}: {err}",
                        pid_file.display()
                    );
                }
                Err(err) => panic!("read pid file {}: {err}", pid_file.display()),
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        while pid_is_alive(pid) {
            assert!(
                tokio::time::Instant::now() < deadline,
                "process {pid} from {} did not exit",
                pid_file.display()
            );
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    }

    #[cfg(unix)]
    const FAKE_HARNESS_SCRIPT: &str = r#"#!/usr/bin/env python3
import json
import os
import sys
import time
import urllib.request


def write_atomic(path, content):
    tmp = f"{path}.{os.getpid()}.tmp"
    with open(tmp, "w", encoding="utf-8") as handle:
        handle.write(content)
    os.replace(tmp, path)


pid_file, boot_entered, boot_gate, tool_entered, tool_gate, mode = sys.argv[1:7]
write_atomic(pid_file, str(os.getpid()))

if boot_gate:
    write_atomic(boot_entered, "1")
    boot_deadline = time.monotonic() + 5.0
    while not os.path.exists(boot_gate):
        if time.monotonic() >= boot_deadline:
            sys.exit(2)
        time.sleep(0.01)

base_url = os.environ["OPENAI_BASE_URL"].rstrip("/")
api_key = os.environ["OPENAI_API_KEY"]
opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def post_chat(messages):
    payload = {
        "model": "fake-model",
        "messages": messages,
        "stream": False,
        "tools": [
            {
                "type": "function",
                "function": {
                    "name": "Read",
                    "description": "Read a file",
                    "parameters": {
                        "type": "object",
                        "properties": {"file_path": {"type": "string"}},
                    },
                },
            },
            {
                "type": "function",
                "function": {
                    "name": "Agent",
                    "description": "Subagent container",
                    "parameters": {"type": "object"},
                },
            },
        ],
    }
    req = urllib.request.Request(
        base_url + "/chat/completions",
        data=json.dumps(payload).encode("utf-8"),
        method="POST",
    )
    req.add_header("content-type", "application/json")
    req.add_header("authorization", "Bearer " + api_key)
    with opener.open(req, timeout=5) as resp:
        return json.loads(resp.read().decode("utf-8"))


messages = [{"role": "user", "content": "start"}]
while True:
    resp = post_chat(messages)
    msg = resp["choices"][0]["message"]
    tool_calls = msg.get("tool_calls") or []
    if not tool_calls:
        break
    call = tool_calls[0]
    write_atomic(tool_entered, "1")
    if mode == "exit-mid-tool":
        sys.exit(9)
    if tool_gate:
        tool_deadline = time.monotonic() + 5.0
        while not os.path.exists(tool_gate):
            if time.monotonic() >= tool_deadline:
                sys.exit(2)
            time.sleep(0.01)
    messages.append(msg)
    messages.append({
        "role": "tool",
        "tool_call_id": call["id"],
        "content": "harness-ok",
    })
"#;

    #[cfg(unix)]
    const SLOW_SSH_SCRIPT: &str = r#"#!/usr/bin/env python3
import json
import os
import sys
import time

pid_file, mode = sys.argv[1:3]
pid_tmp = f"{pid_file}.{os.getpid()}.tmp"
with open(pid_tmp, "w", encoding="utf-8") as handle:
    handle.write(str(os.getpid()))
os.replace(pid_tmp, pid_file)

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    msg = json.loads(line)
    msg_id = msg.get("id")
    if msg_id is None:
        continue
    method = msg.get("method")
    if method == "initialize":
        if mode == "hang-init":
            time.sleep(4)
        resp = {
            "jsonrpc": "2.0",
            "id": msg_id,
            "result": {
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "serverInfo": {"name": "slow-ssh", "version": "0.1.0"},
            },
        }
    elif method == "tools/call":
        time.sleep(4)
        resp = {"jsonrpc": "2.0", "id": msg_id, "result": {"content": []}}
    else:
        resp = {"jsonrpc": "2.0", "id": msg_id, "result": {}}
    sys.stdout.write(json.dumps(resp) + "\n")
    sys.stdout.flush()
"#;

    #[cfg(unix)]
    fn install_fake_harness(
        fabric: &ExecutionFabricRegistry,
        plane_id: &str,
        endpoint_url: &str,
        script_path: &Path,
        args: Vec<String>,
    ) {
        let mut cmd = vec![
            "python3".to_string(),
            script_path.to_string_lossy().into_owned(),
        ];
        cmd.extend(args);
        let config = ColdHarnessConfig::new(ColdHarnessKind::Claude)
            .with_command(cmd)
            .with_idle_timeout(Duration::from_secs(10))
            .with_boot_timeout(Duration::from_secs(3))
            .with_call_timeout(Duration::from_secs(3));
        let executor = HarnessMcpExecutor::new(config);
        fabric.lock_state().harness_executors.insert(
            plane_id.to_string(),
            LocalHarnessEntry {
                endpoint_url: endpoint_url.to_string(),
                executor,
            },
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn wo_02_2_harness_and_ssh_cold_start_busy_timeout_cancel_and_exit_release_resources() {
        let dir = tempfile::tempdir().expect("temp dir");
        let harness_script = dir.path().join("fake_harness.py");
        fs::write(&harness_script, FAKE_HARNESS_SCRIPT).expect("write fake harness");

        // Case 1: cold boot Waking -> Busy during tool execution -> WarmIdle on completion.
        let pid1 = dir.path().join("h1.pid");
        let boot_entered = dir.path().join("h1.boot_entered");
        let boot_gate = dir.path().join("h1.boot_gate");
        let tool_entered = dir.path().join("h1.tool_entered");
        let tool_gate = dir.path().join("h1.tool_gate");
        let fabric = ExecutionFabricRegistry::new();
        let ep_url = "harness://claude-code//tmp/h1".to_string();
        fabric
            .upsert_endpoint(PlaneEndpointSpec {
                plane_id: "h1".to_string(),
                mcp_url: ep_url.clone(),
                auth_env: None,
                token: None,
                ssh_key: None,
                ssh_auth: None,
            })
            .expect("upsert h1");
        install_fake_harness(
            &fabric,
            "h1",
            &ep_url,
            &harness_script,
            vec![
                pid1.to_string_lossy().into_owned(),
                boot_entered.to_string_lossy().into_owned(),
                boot_gate.to_string_lossy().into_owned(),
                tool_entered.to_string_lossy().into_owned(),
                tool_gate.to_string_lossy().into_owned(),
                "normal".to_string(),
            ],
        );

        let f_run = fabric.clone();
        let mut run_task = tokio::spawn(async move {
            f_run
                .dispatch_tool_call(
                    "h1",
                    "sess-h1",
                    "Read",
                    json!({ "file_path": "a.rs" }),
                    Duration::from_secs(3),
                )
                .await
        });
        tokio::select! {
            res = &mut run_task => panic!("h1 run_task exited before boot_entered: {res:?}"),
            () = wait_for_file(&boot_entered, Duration::from_secs(2)) => {}
        }
        assert_eq!(
            fabric.plane_execution_state("h1").phase,
            PlaneExecutionPhase::Waking
        );
        assert_eq!(fabric.plane_execution_state("h1").inflight_calls, 1);
        assert_eq!(fabric.session_active_calls("sess-h1"), vec!["Read"]);

        fs::write(&boot_gate, "go").expect("open boot gate");
        tokio::select! {
            res = &mut run_task => panic!("h1 run_task exited before tool_entered: {res:?}"),
            () = wait_for_file(&tool_entered, Duration::from_secs(2)) => {}
        }
        assert_eq!(
            fabric.plane_execution_state("h1").phase,
            PlaneExecutionPhase::Busy
        );
        assert_eq!(fabric.plane_execution_state("h1").inflight_calls, 1);
        assert_eq!(fabric.session_active_calls("sess-h1"), vec!["Read"]);

        fs::write(&tool_gate, "go").expect("open tool gate");
        let ok_out = tokio::time::timeout(Duration::from_secs(2), run_task)
            .await
            .expect("h1 run_task timeout")
            .expect("join h1")
            .expect("h1 outcome");
        assert!(!ok_out.is_error, "unexpected h1 outcome: {ok_out:?}");
        assert_eq!(ok_out.content[0]["text"], json!("harness-ok"));
        assert_eq!(
            fabric.plane_execution_state("h1").phase,
            PlaneExecutionPhase::WarmIdle
        );
        assert_eq!(fabric.plane_execution_state("h1").inflight_calls, 0);
        assert_eq!(fabric.plane_execution_state("h1").cached_tool_count, 1);
        assert!(fabric.session_active_calls("sess-h1").is_empty());
        assert!(fabric.try_remove_endpoint("h1").expect("remove h1"));
        wait_for_pid_exit(&pid1, Duration::from_secs(2)).await;

        // Case 2: harness timeout releases counts, executor entry, and child process.
        let pid2 = dir.path().join("h2.pid");
        let tool_entered2 = dir.path().join("h2.tool_entered");
        let tool_gate2 = dir.path().join("h2.tool_gate");
        let ep2 = "harness://claude-code//tmp/h2".to_string();
        fabric
            .upsert_endpoint(PlaneEndpointSpec {
                plane_id: "h2".to_string(),
                mcp_url: ep2.clone(),
                auth_env: None,
                token: None,
                ssh_key: None,
                ssh_auth: None,
            })
            .expect("upsert h2");
        fabric.cache_plane_tools("h2", vec![json!({ "name": "Read" })]);
        install_fake_harness(
            &fabric,
            "h2",
            &ep2,
            &harness_script,
            vec![
                pid2.to_string_lossy().into_owned(),
                String::new(),
                String::new(),
                tool_entered2.to_string_lossy().into_owned(),
                tool_gate2.to_string_lossy().into_owned(),
                "normal".to_string(),
            ],
        );
        let timeout_out = tokio::time::timeout(
            Duration::from_secs(2),
            fabric.dispatch_tool_call(
                "h2",
                "sess-h2",
                "Read",
                json!({ "file_path": "slow.rs" }),
                Duration::from_millis(350),
            ),
        )
        .await
        .expect("h2 timeout outer guard")
        .expect("h2 timeout outcome");
        assert!(timeout_out.is_error);
        assert_eq!(
            fabric.plane_execution_state("h2").phase,
            PlaneExecutionPhase::Cold
        );
        assert_eq!(fabric.plane_execution_state("h2").inflight_calls, 0);
        assert!(fabric.session_active_calls("sess-h2").is_empty());
        assert!(!fabric.lock_state().harness_executors.contains_key("h2"));
        wait_for_pid_exit(&pid2, Duration::from_secs(2)).await;

        // Case 3: harness external cancel (future drop) releases counts, executor, and child.
        let pid3 = dir.path().join("h3.pid");
        let tool_entered3 = dir.path().join("h3.tool_entered");
        let tool_gate3 = dir.path().join("h3.tool_gate");
        let ep3 = "harness://claude-code//tmp/h3".to_string();
        fabric
            .upsert_endpoint(PlaneEndpointSpec {
                plane_id: "h3".to_string(),
                mcp_url: ep3.clone(),
                auth_env: None,
                token: None,
                ssh_key: None,
                ssh_auth: None,
            })
            .expect("upsert h3");
        fabric.cache_plane_tools("h3", vec![json!({ "name": "Read" })]);
        install_fake_harness(
            &fabric,
            "h3",
            &ep3,
            &harness_script,
            vec![
                pid3.to_string_lossy().into_owned(),
                String::new(),
                String::new(),
                tool_entered3.to_string_lossy().into_owned(),
                tool_gate3.to_string_lossy().into_owned(),
                "normal".to_string(),
            ],
        );
        let cancel_res = tokio::time::timeout(
            Duration::from_millis(350),
            fabric.dispatch_tool_call(
                "h3",
                "sess-h3",
                "Read",
                json!({ "file_path": "cancel.rs" }),
                Duration::from_secs(3),
            ),
        )
        .await;
        assert!(cancel_res.is_err());
        assert_eq!(
            fabric.plane_execution_state("h3").phase,
            PlaneExecutionPhase::Cold
        );
        assert_eq!(fabric.plane_execution_state("h3").inflight_calls, 0);
        assert!(fabric.session_active_calls("sess-h3").is_empty());
        assert!(!fabric.lock_state().harness_executors.contains_key("h3"));
        wait_for_pid_exit(&pid3, Duration::from_secs(2)).await;

        // Case 4: harness child exit during tool execution releases counts and executor entry.
        let pid4 = dir.path().join("h4.pid");
        let tool_entered4 = dir.path().join("h4.tool_entered");
        let ep4 = "harness://claude-code//tmp/h4".to_string();
        fabric
            .upsert_endpoint(PlaneEndpointSpec {
                plane_id: "h4".to_string(),
                mcp_url: ep4.clone(),
                auth_env: None,
                token: None,
                ssh_key: None,
                ssh_auth: None,
            })
            .expect("upsert h4");
        fabric.cache_plane_tools("h4", vec![json!({ "name": "Read" })]);
        install_fake_harness(
            &fabric,
            "h4",
            &ep4,
            &harness_script,
            vec![
                pid4.to_string_lossy().into_owned(),
                String::new(),
                String::new(),
                tool_entered4.to_string_lossy().into_owned(),
                String::new(),
                "exit-mid-tool".to_string(),
            ],
        );
        let exit_out = tokio::time::timeout(
            Duration::from_secs(3),
            fabric.dispatch_tool_call(
                "h4",
                "sess-h4",
                "Read",
                json!({ "file_path": "boom.rs" }),
                Duration::from_secs(3),
            ),
        )
        .await
        .expect("h4 exit outer timeout")
        .expect("h4 exit outcome");
        assert!(exit_out.is_error);
        assert_eq!(
            fabric.plane_execution_state("h4").phase,
            PlaneExecutionPhase::Cold
        );
        assert_eq!(fabric.plane_execution_state("h4").inflight_calls, 0);
        assert!(fabric.session_active_calls("sess-h4").is_empty());
        assert!(!fabric.lock_state().harness_executors.contains_key("h4"));
        wait_for_pid_exit(&pid4, Duration::from_secs(2)).await;

        // Case 5: SSH cold wake timeout and mid-call cancellation release counts, session, and child.
        let ssh_script = dir.path().join("slow_ssh.py");
        fs::write(&ssh_script, SLOW_SSH_SCRIPT).expect("write slow ssh");
        let ssh_pid1 = dir.path().join("ssh1.pid");
        let ssh_wrap1 = dir.path().join("ssh_wrap1.sh");
        fs::write(
            &ssh_wrap1,
            format!(
                "#!/bin/sh\nexec python3 '{}' '{}' hang-init\n",
                ssh_script.display(),
                ssh_pid1.display()
            ),
        )
        .expect("write ssh wrap1");
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&ssh_wrap1, fs::Permissions::from_mode(0o755)).expect("chmod");
        }
        let ssh_fabric1 = ExecutionFabricRegistry::new();
        ssh_fabric1.set_ssh_program(&ssh_wrap1);
        ssh_fabric1
            .upsert_endpoint(ssh_endpoint("ssh_t", "ssh://dev@box.example/srv/app"))
            .expect("upsert ssh_t");
        ssh_fabric1.cache_plane_tools("ssh_t", vec![json!({ "name": "Read" })]);
        let ssh_timeout = tokio::time::timeout(
            Duration::from_secs(2),
            ssh_fabric1.dispatch_tool_call(
                "ssh_t",
                "sess-ssh-t",
                "Read",
                json!({ "file_path": "a.rs" }),
                Duration::from_millis(700),
            ),
        )
        .await
        .expect("ssh timeout outer guard")
        .expect("ssh timeout outcome");
        assert!(ssh_timeout.is_error);
        assert_eq!(
            ssh_fabric1.plane_execution_state("ssh_t").phase,
            PlaneExecutionPhase::Cold
        );
        assert_eq!(ssh_fabric1.plane_execution_state("ssh_t").inflight_calls, 0);
        assert!(ssh_fabric1.session_active_calls("sess-ssh-t").is_empty());
        assert!(ssh_fabric1.lock_state().ssh_sessions.is_empty());
        wait_for_pid_exit(&ssh_pid1, Duration::from_secs(2)).await;

        let ssh_pid2 = dir.path().join("ssh2.pid");
        let ssh_wrap2 = dir.path().join("ssh_wrap2.sh");
        fs::write(
            &ssh_wrap2,
            format!(
                "#!/bin/sh\nexec python3 '{}' '{}' hang-call\n",
                ssh_script.display(),
                ssh_pid2.display()
            ),
        )
        .expect("write ssh wrap2");
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&ssh_wrap2, fs::Permissions::from_mode(0o755)).expect("chmod");
        }
        let ssh_fabric2 = ExecutionFabricRegistry::new();
        ssh_fabric2.set_ssh_program(&ssh_wrap2);
        ssh_fabric2
            .upsert_endpoint(ssh_endpoint("ssh_c", "ssh://dev@box.example/srv/app"))
            .expect("upsert ssh_c");
        ssh_fabric2.cache_plane_tools("ssh_c", vec![json!({ "name": "Read" })]);
        tokio::select! {
            _ = ssh_fabric2.dispatch_tool_call(
                "ssh_c",
                "sess-ssh-c",
                "Read",
                json!({ "file_path": "a.rs" }),
                Duration::from_secs(3),
            ) => panic!("hanging ssh call must not finish before cancel"),
            () = wait_for_file(&ssh_pid2, Duration::from_secs(2)) => {}
        }
        assert_eq!(
            ssh_fabric2.plane_execution_state("ssh_c").phase,
            PlaneExecutionPhase::Cold
        );
        assert_eq!(ssh_fabric2.plane_execution_state("ssh_c").inflight_calls, 0);
        assert!(ssh_fabric2.session_active_calls("sess-ssh-c").is_empty());
        assert!(ssh_fabric2.lock_state().ssh_sessions.is_empty());
        wait_for_pid_exit(&ssh_pid2, Duration::from_secs(2)).await;
    }

    #[test]
    fn wo_02_2_static_endpoint_persisted_catalog_hydrates_and_invalidates_on_url_change() {
        let state_dir = tempfile::tempdir().expect("state dir");
        let ep_v1 = PlaneEndpointSpec {
            plane_id: "static_http".to_string(),
            mcp_url: "http://127.0.0.1:9401/mcp".to_string(),
            auth_env: None,
            token: None,
            ssh_key: None,
            ssh_auth: Some(false),
        };
        let ep_v2 = PlaneEndpointSpec {
            mcp_url: "http://127.0.0.1:9402/mcp".to_string(),
            ..ep_v1.clone()
        };
        let tools_v1 = vec![
            json!({ "name": "Read", "inputSchema": { "type": "object" } }),
            json!({ "name": "Bash", "inputSchema": { "type": "object" } }),
            json!({ "name": "Agent", "inputSchema": { "type": "object" } }),
        ];
        let tools_v2 = vec![json!({ "name": "Grep", "inputSchema": { "type": "object" } })];

        let fabric = ExecutionFabricRegistry::new();
        fabric.set_state_dir(state_dir.path().to_path_buf());
        fabric.set_endpoints(vec![ep_v1.clone()]);
        fabric.cache_plane_tools("static_http", tools_v1);
        assert_no_legacy_fabric_json_files(state_dir.path());

        let tool_names = |reg: &ExecutionFabricRegistry, plane: &str| -> Vec<String> {
            reg.plane_tools(plane)
                .into_iter()
                .filter_map(|t| t["name"].as_str().map(str::to_string))
                .collect()
        };

        // Restart order A: set_endpoints before load_persisted_state.
        let order_a = ExecutionFabricRegistry::new();
        order_a.set_endpoints(vec![ep_v1.clone()]);
        order_a
            .load_persisted_state(state_dir.path())
            .expect("load order a");
        assert!(order_a.has_endpoint_catalog("static_http"));
        assert_eq!(tool_names(&order_a, "static_http"), vec!["Read", "Bash"]);

        // Restart order B: load_persisted_state before set_endpoints.
        let order_b = ExecutionFabricRegistry::new();
        order_b
            .load_persisted_state(state_dir.path())
            .expect("load order b");
        order_b.set_endpoints(vec![ep_v1.clone()]);
        assert!(order_b.has_endpoint_catalog("static_http"));
        assert_eq!(tool_names(&order_b, "static_http"), vec!["Read", "Bash"]);

        // URL change invalidates stale static catalog in both startup orders.
        let changed_a = ExecutionFabricRegistry::new();
        changed_a.set_endpoints(vec![ep_v2.clone()]);
        changed_a
            .load_persisted_state(state_dir.path())
            .expect("load changed a");
        assert!(!changed_a.has_endpoint_catalog("static_http"));
        assert!(changed_a.plane_tools("static_http").is_empty());

        let changed_b = ExecutionFabricRegistry::new();
        changed_b
            .load_persisted_state(state_dir.path())
            .expect("load changed b");
        changed_b.set_endpoints(vec![ep_v2.clone()]);
        assert!(!changed_b.has_endpoint_catalog("static_http"));
        assert!(changed_b.plane_tools("static_http").is_empty());

        // Caching tools under a new static URL binds only to the new URL.
        changed_a.cache_plane_tools("static_http", tools_v2);
        let reloaded_v2 = ExecutionFabricRegistry::new();
        reloaded_v2.set_endpoints(vec![ep_v2.clone()]);
        reloaded_v2
            .load_persisted_state(state_dir.path())
            .expect("load v2");
        assert_eq!(tool_names(&reloaded_v2, "static_http"), vec!["Grep"]);

        let back_to_v1 = ExecutionFabricRegistry::new();
        back_to_v1.set_endpoints(vec![ep_v1]);
        back_to_v1
            .load_persisted_state(state_dir.path())
            .expect("load back to v1");
        assert!(!back_to_v1.has_endpoint_catalog("static_http"));
        assert!(back_to_v1.plane_tools("static_http").is_empty());

        // Worker overwrite clears URL metadata binding so restart as static refuses worker catalog.
        let worker_reg = ExecutionFabricRegistry::new();
        worker_reg.set_state_dir(state_dir.path().to_path_buf());
        worker_reg
            .register_worker(
                "static_http",
                "w-override",
                vec![json!({ "name": "WorkerOnly" })],
            )
            .expect("register worker override");
        let after_worker = ExecutionFabricRegistry::new();
        after_worker.set_endpoints(vec![ep_v2.clone()]);
        after_worker
            .load_persisted_state(state_dir.path())
            .expect("load after worker override");
        assert!(!after_worker.has_endpoint_catalog("static_http"));

        // Corrupt metadata row fails closed without hydrating onto a static endpoint.
        {
            let db = StateDb::open(state_dir.path()).expect("open db for corrupt meta");
            db.save_ssh_endpoint_catalog(
                &plane_catalog_url_meta_key("static_http"),
                &[json!({ "wrong": 123 })],
            )
            .expect("write corrupt meta");
        }
        let after_corrupt = ExecutionFabricRegistry::new();
        after_corrupt.set_endpoints(vec![ep_v2]);
        after_corrupt
            .load_persisted_state(state_dir.path())
            .expect("load after corrupt meta");
        assert!(!after_corrupt.has_endpoint_catalog("static_http"));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn wo_02_2_dynamic_endpoint_updates_retire_ssh_and_harness_and_load_ssh_cache() {
        let dir = tempfile::tempdir().expect("temp dir");
        let cache_dir = tempfile::tempdir().expect("ssh cache dir");
        let state_dir = tempfile::tempdir().expect("state dir");
        let ssh = FakeSshProgram::new(&json!([
            { "name": "Read", "inputSchema": { "type": "object" } }
        ]));
        let url_a = "ssh://alice@dyn.example/~/repo-a".to_string();
        let url_b = "ssh://alice@dyn.example/~/repo-b".to_string();
        let cached_a = vec![json!({ "name": "CachedA", "inputSchema": { "type": "object" } })];
        let cached_b = vec![json!({ "name": "CachedB", "inputSchema": { "type": "object" } })];
        write_ssh_catalog_cache(cache_dir.path(), "dyn_ssh", &url_a, &cached_a)
            .expect("seed ssh cache a");
        write_ssh_catalog_cache(cache_dir.path(), "dyn_ssh", &url_b, &cached_b)
            .expect("seed ssh cache b");

        let fabric = ExecutionFabricRegistry::new();
        fabric.set_state_dir(state_dir.path().to_path_buf());
        fabric.set_ssh_program(ssh.program());
        fabric.set_ssh_idle_timeout(Duration::from_secs(60));
        fabric.set_ssh_auth_defaults(None, Some(cache_dir.path().to_path_buf()));

        // upsert_endpoint loads pre-existing SSH cache for the dynamic endpoint.
        let ep_a = ssh_endpoint("dyn_ssh", &url_a);
        fabric
            .upsert_endpoint(ep_a.clone())
            .expect("upsert dyn_ssh a");
        assert!(fabric.has_endpoint_catalog("dyn_ssh"));
        assert_eq!(fabric.plane_tools("dyn_ssh"), cached_a);
        assert_eq!(ssh.spawn_count(), 0);

        // Warm SSH session, then change only ssh_key -> retires SSH session, keeps catalog.
        let _ = tokio::time::timeout(
            Duration::from_secs(3),
            fabric.refresh_endpoint_tools("dyn_ssh"),
        )
        .await
        .expect("refresh a timeout")
        .expect("refresh a");
        assert!(fabric.has_warm_ssh_session("dyn_ssh"));
        let session_a1 = fabric
            .lock_state()
            .ssh_sessions
            .get("dyn_ssh")
            .cloned()
            .expect("session a1");
        let mut ep_a_key = ep_a.clone();
        ep_a_key.ssh_key = Some("/tmp/alt_test_key".to_string());
        fabric
            .upsert_endpoint(ep_a_key)
            .expect("upsert ssh_key change");
        assert!(session_a1.is_closed());
        assert!(!session_a1.is_warm());
        assert!(!fabric.has_warm_ssh_session("dyn_ssh"));
        assert!(fabric.has_endpoint_catalog("dyn_ssh"));

        // Re-warm, then change mcp_url -> retires SSH session and loads new URL cache.
        let _ = tokio::time::timeout(
            Duration::from_secs(3),
            fabric.refresh_endpoint_tools("dyn_ssh"),
        )
        .await
        .expect("re-warm a timeout")
        .expect("re-warm a");
        let session_a2 = fabric
            .lock_state()
            .ssh_sessions
            .get("dyn_ssh")
            .cloned()
            .expect("session a2");
        let ep_b = ssh_endpoint("dyn_ssh", &url_b);
        fabric
            .upsert_endpoint(ep_b.clone())
            .expect("upsert dyn_ssh b");
        assert!(session_a2.is_closed());
        assert!(!fabric.has_warm_ssh_session("dyn_ssh"));
        assert_eq!(fabric.plane_tools("dyn_ssh"), cached_b);

        // Re-warm, then try_remove_endpoint -> retires SSH session and clears catalog.
        let _ = tokio::time::timeout(
            Duration::from_secs(3),
            fabric.refresh_endpoint_tools("dyn_ssh"),
        )
        .await
        .expect("warm b timeout")
        .expect("warm b");
        let session_b = fabric
            .lock_state()
            .ssh_sessions
            .get("dyn_ssh")
            .cloned()
            .expect("session b");
        assert!(
            fabric
                .try_remove_endpoint("dyn_ssh")
                .expect("remove dyn_ssh")
        );
        assert!(session_b.is_closed());
        assert!(!fabric.has_warm_ssh_session("dyn_ssh"));
        assert!(!fabric.has_endpoint_catalog("dyn_ssh"));
        assert!(fabric.endpoint("dyn_ssh").is_none());

        // set_endpoints overriding a warm dynamic SSH endpoint retires stale SSH transport.
        fabric.upsert_endpoint(ep_a).expect("re-upsert dyn_ssh a");
        let _ = tokio::time::timeout(
            Duration::from_secs(3),
            fabric.refresh_endpoint_tools("dyn_ssh"),
        )
        .await
        .expect("warm override ssh timeout")
        .expect("warm override ssh");
        let session_override = fabric
            .lock_state()
            .ssh_sessions
            .get("dyn_ssh")
            .cloned()
            .expect("session override");
        fabric.set_endpoints(vec![ep_b]);
        assert!(session_override.is_closed());
        assert!(!fabric.has_warm_ssh_session("dyn_ssh"));

        // Dynamic harness retirement via upsert_endpoint URL change, set_endpoints override, and try_remove_endpoint.
        let harness_script = dir.path().join("fake_harness.py");
        fs::write(&harness_script, FAKE_HARNESS_SCRIPT).expect("write fake harness");

        let warm_harness = |plane_id: &str, ep_url: &str, tag: &str| {
            let pid = dir.path().join(format!("{tag}.pid"));
            let tool_entered = dir.path().join(format!("{tag}.tool_entered"));
            fabric
                .upsert_endpoint(PlaneEndpointSpec {
                    plane_id: plane_id.to_string(),
                    mcp_url: ep_url.to_string(),
                    auth_env: None,
                    token: None,
                    ssh_key: None,
                    ssh_auth: None,
                })
                .expect("upsert harness");
            install_fake_harness(
                &fabric,
                plane_id,
                ep_url,
                &harness_script,
                vec![
                    pid.to_string_lossy().into_owned(),
                    String::new(),
                    String::new(),
                    tool_entered.to_string_lossy().into_owned(),
                    String::new(),
                    "normal".to_string(),
                ],
            );
            pid
        };

        let pid1 = warm_harness("dyn_h1", "harness://claude-code//tmp/dh1-a", "dh1");
        let out1 = tokio::time::timeout(
            Duration::from_secs(3),
            fabric.dispatch_tool_call(
                "dyn_h1",
                "s1",
                "Read",
                json!({ "file_path": "a.rs" }),
                Duration::from_secs(3),
            ),
        )
        .await
        .expect("warm dh1 timeout")
        .expect("warm dh1");
        assert!(!out1.is_error);
        assert!(fabric.lock_state().harness_executors.contains_key("dyn_h1"));
        fabric
            .upsert_endpoint(PlaneEndpointSpec {
                plane_id: "dyn_h1".to_string(),
                mcp_url: "harness://claude-code//tmp/dh1-b".to_string(),
                auth_env: None,
                token: None,
                ssh_key: None,
                ssh_auth: None,
            })
            .expect("upsert dh1 url change");
        assert!(!fabric.lock_state().harness_executors.contains_key("dyn_h1"));
        wait_for_pid_exit(&pid1, Duration::from_secs(2)).await;

        let pid2 = warm_harness("dyn_h2", "harness://claude-code//tmp/dh2-a", "dh2");
        let out2 = tokio::time::timeout(
            Duration::from_secs(3),
            fabric.dispatch_tool_call(
                "dyn_h2",
                "s2",
                "Read",
                json!({ "file_path": "b.rs" }),
                Duration::from_secs(3),
            ),
        )
        .await
        .expect("warm dh2 timeout")
        .expect("warm dh2");
        assert!(!out2.is_error);
        assert!(fabric.lock_state().harness_executors.contains_key("dyn_h2"));
        fabric.set_endpoints(vec![PlaneEndpointSpec {
            plane_id: "dyn_h2".to_string(),
            mcp_url: "harness://claude-code//tmp/dh2-static".to_string(),
            auth_env: None,
            token: None,
            ssh_key: None,
            ssh_auth: None,
        }]);
        assert!(!fabric.lock_state().harness_executors.contains_key("dyn_h2"));
        wait_for_pid_exit(&pid2, Duration::from_secs(2)).await;

        let pid3 = warm_harness("dyn_h3", "harness://claude-code//tmp/dh3-a", "dh3");
        let out3 = tokio::time::timeout(
            Duration::from_secs(3),
            fabric.dispatch_tool_call(
                "dyn_h3",
                "s3",
                "Read",
                json!({ "file_path": "c.rs" }),
                Duration::from_secs(3),
            ),
        )
        .await
        .expect("warm dh3 timeout")
        .expect("warm dh3");
        assert!(!out3.is_error);
        assert!(fabric.lock_state().harness_executors.contains_key("dyn_h3"));
        assert!(fabric.try_remove_endpoint("dyn_h3").expect("remove dh3"));
        assert!(!fabric.lock_state().harness_executors.contains_key("dyn_h3"));
        wait_for_pid_exit(&pid3, Duration::from_secs(2)).await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn wo_02_2_harness_executor_seed_replace_failure_retire_and_empty_catalog_backfill() {
        let dir = tempfile::tempdir().expect("temp dir");
        let harness_script = dir.path().join("fake_harness.py");
        fs::write(&harness_script, FAKE_HARNESS_SCRIPT).expect("write fake harness");

        let fabric = ExecutionFabricRegistry::new();

        // harness_executor_for seeds cached_tools from state.endpoint_tools.
        let seed_ep = PlaneEndpointSpec {
            plane_id: "h_seed".to_string(),
            mcp_url: "harness://claude-code//tmp/h_seed".to_string(),
            auth_env: None,
            token: None,
            ssh_key: None,
            ssh_auth: None,
        };
        let seeded_tools = vec![
            json!({ "name": "Read", "inputSchema": { "type": "object" } }),
            json!({ "name": "Bash", "inputSchema": { "type": "object" } }),
        ];
        fabric
            .upsert_endpoint(seed_ep.clone())
            .expect("upsert h_seed");
        fabric.cache_plane_tools("h_seed", seeded_tools.clone());
        let seeded_exec = fabric
            .harness_executor_for("h_seed", &seed_ep)
            .expect("build seeded executor");
        assert_eq!(seeded_exec.cached_tools(), Some(seeded_tools.clone()));

        // harness_executor_for replaces an existing warm executor with a different URL and shuts it down.
        let old_pid = dir.path().join("h_replace.pid");
        let old_tool_entered = dir.path().join("h_replace.tool_entered");
        let old_url = "harness://claude-code//tmp/h_old".to_string();
        let old_ep = PlaneEndpointSpec {
            plane_id: "h_replace".to_string(),
            mcp_url: old_url.clone(),
            auth_env: None,
            token: None,
            ssh_key: None,
            ssh_auth: None,
        };
        fabric
            .upsert_endpoint(old_ep.clone())
            .expect("upsert h_replace");
        install_fake_harness(
            &fabric,
            "h_replace",
            &old_url,
            &harness_script,
            vec![
                old_pid.to_string_lossy().into_owned(),
                String::new(),
                String::new(),
                old_tool_entered.to_string_lossy().into_owned(),
                String::new(),
                "normal".to_string(),
            ],
        );
        let warm_out = tokio::time::timeout(
            Duration::from_secs(3),
            fabric.call_harness_endpoint_tool(
                "h_replace",
                &old_ep,
                "Read",
                json!({ "file_path": "old.rs" }),
                Duration::from_secs(3),
            ),
        )
        .await
        .expect("warm out timeout");
        assert!(!warm_out.is_error, "unexpected warm out: {warm_out:?}");
        assert!(fabric.has_endpoint_catalog("h_replace"));
        let new_ep = PlaneEndpointSpec {
            mcp_url: "harness://claude-code//tmp/h_new".to_string(),
            ..old_ep
        };
        let replaced_exec = fabric
            .harness_executor_for("h_replace", &new_ep)
            .expect("replace executor");
        assert_eq!(
            replaced_exec.cached_tools().map(|tools| {
                tools
                    .into_iter()
                    .filter_map(|t| t["name"].as_str().map(str::to_string))
                    .collect::<Vec<_>>()
            }),
            Some(vec!["Read".to_string()])
        );
        assert_eq!(
            fabric
                .lock_state()
                .harness_executors
                .get("h_replace")
                .map(|entry| entry.endpoint_url.as_str()),
            Some(new_ep.mcp_url.as_str())
        );
        wait_for_pid_exit(&old_pid, Duration::from_secs(2)).await;

        // refresh_harness_endpoint_tools retires a failed cold-boot executor.
        let fail_url = "harness://claude-code//tmp/h_fail".to_string();
        let fail_ep = PlaneEndpointSpec {
            plane_id: "h_fail".to_string(),
            mcp_url: fail_url.clone(),
            auth_env: None,
            token: None,
            ssh_key: None,
            ssh_auth: None,
        };
        fabric
            .upsert_endpoint(fail_ep.clone())
            .expect("upsert h_fail");
        let missing_bin = dir.path().join("missing-harness-bin");
        let fail_exec = HarnessMcpExecutor::new(
            ColdHarnessConfig::new(ColdHarnessKind::Claude)
                .with_command(vec![missing_bin.to_string_lossy().into_owned()])
                .with_boot_timeout(Duration::from_secs(2))
                .with_call_timeout(Duration::from_secs(2)),
        );
        fabric.lock_state().harness_executors.insert(
            "h_fail".to_string(),
            LocalHarnessEntry {
                endpoint_url: fail_url,
                executor: fail_exec,
            },
        );
        let refresh_err = tokio::time::timeout(
            Duration::from_secs(3),
            fabric.refresh_harness_endpoint_tools("h_fail", &fail_ep),
        )
        .await
        .expect("refresh fail timeout")
        .expect_err("missing harness binary must fail");
        assert!(
            refresh_err.contains("local harness wake failed"),
            "unexpected error: {refresh_err}"
        );
        assert!(!fabric.lock_state().harness_executors.contains_key("h_fail"));
        assert_eq!(
            fabric.plane_execution_state("h_fail").phase,
            PlaneExecutionPhase::Cold
        );

        // call_harness_endpoint_tool backfills sanitized catalog when endpoint starts empty.
        let bf_pid = dir.path().join("h_backfill.pid");
        let bf_tool_entered = dir.path().join("h_backfill.tool_entered");
        let bf_url = "harness://claude-code//tmp/h_backfill".to_string();
        let bf_ep = PlaneEndpointSpec {
            plane_id: "h_backfill".to_string(),
            mcp_url: bf_url.clone(),
            auth_env: None,
            token: None,
            ssh_key: None,
            ssh_auth: None,
        };
        fabric
            .upsert_endpoint(bf_ep.clone())
            .expect("upsert h_backfill");
        assert!(!fabric.has_endpoint_catalog("h_backfill"));
        install_fake_harness(
            &fabric,
            "h_backfill",
            &bf_url,
            &harness_script,
            vec![
                bf_pid.to_string_lossy().into_owned(),
                String::new(),
                String::new(),
                bf_tool_entered.to_string_lossy().into_owned(),
                String::new(),
                "normal".to_string(),
            ],
        );
        let bf_out = tokio::time::timeout(
            Duration::from_secs(3),
            fabric.call_harness_endpoint_tool(
                "h_backfill",
                &bf_ep,
                "Read",
                json!({ "file_path": "x.rs" }),
                Duration::from_secs(3),
            ),
        )
        .await
        .expect("bf_out timeout");
        assert!(!bf_out.is_error, "unexpected bf_out: {bf_out:?}");
        assert!(fabric.has_endpoint_catalog("h_backfill"));
        let bf_names: Vec<String> = fabric
            .plane_tools("h_backfill")
            .into_iter()
            .filter_map(|t| t["name"].as_str().map(str::to_string))
            .collect();
        assert_eq!(bf_names, vec!["Read"]);
        assert!(
            fabric
                .try_remove_endpoint("h_backfill")
                .expect("remove h_backfill")
        );
        wait_for_pid_exit(&bf_pid, Duration::from_secs(2)).await;
    }

    #[tokio::test]
    async fn wo_02_2_ssh_cache_persist_for_cache_register_refresh_and_offline_worker() {
        let state_dir = tempfile::tempdir().expect("state dir");
        let ssh_cache_dir = tempfile::tempdir().expect("ssh cache dir");
        let fabric = ExecutionFabricRegistry::new();
        fabric.set_state_dir(state_dir.path().to_path_buf());
        fabric.set_ssh_auth_defaults(None, Some(ssh_cache_dir.path().to_path_buf()));

        let read_ssh_cache = |plane_id: &str, url: &str| {
            let db = StateDb::open(ssh_cache_dir.path()).expect("open ssh cache db");
            db.load_ssh_endpoint_catalog(&ssh_endpoint_cache_key(plane_id, url))
                .expect("load ssh cache")
        };

        // 1. cache_plane_tools writes ssh_cache_dir.
        let ep1 = ssh_endpoint("p_ssh_1", "ssh://dev@box1.example/~/repo1");
        fabric.upsert_endpoint(ep1.clone()).expect("upsert p_ssh_1");
        let tools1 = vec![json!({ "name": "Read", "inputSchema": { "type": "object" } })];
        fabric.cache_plane_tools("p_ssh_1", tools1.clone());
        assert_eq!(read_ssh_cache("p_ssh_1", &ep1.mcp_url), Some(tools1));

        // 2. register_worker writes ssh_cache_dir when plane has an ssh endpoint.
        let ep2 = ssh_endpoint("p_ssh_2", "ssh://dev@box2.example/~/repo2");
        fabric.upsert_endpoint(ep2.clone()).expect("upsert p_ssh_2");
        let tools2 = vec![json!({ "name": "Bash", "inputSchema": { "type": "object" } })];
        fabric
            .register_worker("p_ssh_2", "w-ssh-2", tools2.clone())
            .expect("register worker on ssh plane");
        assert_eq!(read_ssh_cache("p_ssh_2", &ep2.mcp_url), Some(tools2));

        // 3. refresh_worker_tools writes ssh_cache_dir when cold worker replies with tools.
        let ep3 = ssh_endpoint("p_ssh_3", "ssh://dev@box3.example/~/repo3");
        fabric.upsert_endpoint(ep3.clone()).expect("upsert p_ssh_3");
        fabric
            .register_worker("p_ssh_3", "w-ssh-3", Vec::new())
            .expect("register cold ssh worker");
        let tools3 = vec![json!({ "name": "Grep", "inputSchema": { "type": "object" } })];
        let f3 = fabric.clone();
        let t3 = tokio::spawn(async move { f3.refresh_worker_tools("p_ssh_3").await });
        let claimed3 = poll_until_claimed(&fabric, "p_ssh_3", "w-ssh-3").await;
        fabric
            .complete_call(
                &claimed3.call_id,
                "w-ssh-3",
                FabricToolOutcome {
                    content: vec![json!({
                        "type": "text",
                        "text": json!({ "tools": tools3 }).to_string(),
                    })],
                    is_error: false,
                },
            )
            .expect("complete refresh p_ssh_3");
        let refreshed3 = tokio::time::timeout(Duration::from_secs(2), t3)
            .await
            .expect("join timeout p_ssh_3")
            .expect("join p_ssh_3")
            .expect("refresh ok p_ssh_3");
        assert_eq!(refreshed3, tools3);
        assert_eq!(read_ssh_cache("p_ssh_3", &ep3.mcp_url), Some(tools3));

        // 4. refresh_worker_tools skips catalog/cache update if worker went offline before completion resumes.
        let ep_off = ssh_endpoint("p_offline", "ssh://dev@box4.example/~/repo4");
        fabric
            .upsert_endpoint(ep_off.clone())
            .expect("upsert p_offline");
        fabric
            .register_worker("p_offline", "w-off", Vec::new())
            .expect("register cold offline worker");
        let tools_off = vec![json!({ "name": "Write", "inputSchema": { "type": "object" } })];
        let refresh_fut = fabric.refresh_worker_tools("p_offline");
        tokio::pin!(refresh_fut);
        let claimed_off = tokio::select! {
            _ = &mut refresh_fut => panic!("refresh_worker_tools must wait for claim"),
            claimed = poll_until_claimed(&fabric, "p_offline", "w-off") => claimed,
        };
        fabric
            .complete_call(
                &claimed_off.call_id,
                "w-off",
                FabricToolOutcome {
                    content: vec![json!({
                        "type": "text",
                        "text": json!({ "tools": tools_off }).to_string(),
                    })],
                    is_error: false,
                },
            )
            .expect("complete offline worker call");
        fabric.lock_state().workers.remove("p_offline");
        let refreshed_off = tokio::time::timeout(Duration::from_secs(2), refresh_fut)
            .await
            .expect("offline refresh timeout")
            .expect("offline refresh returns payload");
        assert_eq!(refreshed_off, tools_off);
        assert!(!fabric.has_endpoint_catalog("p_offline"));
        assert!(read_ssh_cache("p_offline", &ep_off.mcp_url).is_none());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn wo_02_2_ssh_rpc_zero_timeout_and_session_warm_atomic_state() {
        let ssh = FakeSshProgram::new(&json!([
            { "name": "Read", "inputSchema": { "type": "object" } }
        ]));
        let fabric = ExecutionFabricRegistry::new();
        fabric.set_ssh_program(ssh.program());
        let ep = ssh_endpoint("ssh_zero", "ssh://dev@zero.example/~/repo");
        fabric.upsert_endpoint(ep.clone()).expect("upsert ssh_zero");

        // Zero timeout returns immediately without spawning or creating a session.
        let zero_err = tokio::time::timeout(
            Duration::from_secs(2),
            fabric.ssh_rpc_request("ssh_zero", &ep, "tools/list", json!({}), Duration::ZERO),
        )
        .await
        .expect("zero timeout outer guard")
        .expect_err("Duration::ZERO must fail");
        assert!(
            zero_err.contains("timed out"),
            "unexpected error: {zero_err}"
        );
        assert_eq!(ssh.spawn_count(), 0);
        assert!(!fabric.has_warm_ssh_session("ssh_zero"));

        // Post-lock zero remaining budget fails with wake timeout and retires the session.
        let held_session = fabric.ssh_session_for("ssh_zero", &ep.mcp_url);
        let (locked_tx, locked_rx) = oneshot::channel();
        let holder_session = Arc::clone(&held_session);
        let release_task = tokio::spawn(async move {
            let _held_guard = holder_session.pipe.lock().await;
            let _ = locked_tx.send(());
            tokio::time::sleep(Duration::from_millis(60)).await;
        });
        tokio::time::timeout(Duration::from_secs(2), locked_rx)
            .await
            .expect("holder lock signal timeout")
            .expect("holder locked pipe");
        // While cold boot holds the pipe lock (warm == false), session must NOT report warm.
        assert!(!ssh_session_is_warm(&held_session));
        assert!(!fabric.has_warm_ssh_session("ssh_zero"));

        let wake_err = tokio::time::timeout(
            Duration::from_secs(2),
            fabric.ssh_rpc_request(
                "ssh_zero",
                &ep,
                "tools/list",
                json!({}),
                Duration::from_millis(25),
            ),
        )
        .await
        .expect("post-lock timeout outer guard")
        .expect_err("exhausted budget after pipe lock must fail");
        tokio::time::timeout(Duration::from_secs(2), release_task)
            .await
            .expect("lock release task timeout")
            .expect("join lock release");
        assert!(
            wake_err.contains("ssh wake timed out"),
            "unexpected wake error: {wake_err}"
        );
        assert!(held_session.is_closed());
        assert!(!held_session.is_warm());
        assert_eq!(ssh.spawn_count(), 0);

        // Unit checks on ssh_session_is_warm and has_warm_ssh_session atomic state transitions.
        let probe = fabric.ssh_session_for("ssh_warm_unit", "ssh://dev@warm.example/~/repo");
        assert!(!ssh_session_is_warm(&probe));
        assert!(!fabric.has_warm_ssh_session("ssh_warm_unit"));

        // Cold lock contention -> false.
        {
            let _cold_lock = probe.pipe.lock().await;
            assert!(!ssh_session_is_warm(&probe));
            assert!(!fabric.has_warm_ssh_session("ssh_warm_unit"));
        }

        // Marked warm with no pipe -> false when unlocked.
        probe.set_warm(true);
        assert!(!ssh_session_is_warm(&probe));
        assert!(!fabric.has_warm_ssh_session("ssh_warm_unit"));

        // Marked warm and actively locked (handshake complete, RPC in flight) -> true.
        {
            let _warm_lock = probe.pipe.lock().await;
            assert!(ssh_session_is_warm(&probe));
            assert!(fabric.has_warm_ssh_session("ssh_warm_unit"));
            // Closed overrides warm even while lock is held.
            probe.mark_closed();
            assert!(!probe.is_warm());
            assert!(!ssh_session_is_warm(&probe));
            assert!(!fabric.has_warm_ssh_session("ssh_warm_unit"));
        }
        assert!(!ssh_session_is_warm(&probe));
        assert!(!fabric.has_warm_ssh_session("ssh_warm_unit"));

        // Real session marks warm after handshake and clears warm on retire.
        let _ = tokio::time::timeout(
            Duration::from_secs(3),
            fabric.refresh_endpoint_tools("ssh_zero"),
        )
        .await
        .expect("real ssh refresh timeout")
        .expect("real ssh refresh");
        let real_session = fabric
            .lock_state()
            .ssh_sessions
            .get("ssh_zero")
            .cloned()
            .expect("real ssh session");
        assert!(real_session.is_warm());
        assert!(ssh_session_is_warm(&real_session));
        assert!(fabric.has_warm_ssh_session("ssh_zero"));
        fabric.retire_ssh_session("ssh_zero", &real_session);
        assert!(real_session.is_closed());
        assert!(!real_session.is_warm());
        assert!(!ssh_session_is_warm(&real_session));
        assert!(!fabric.has_warm_ssh_session("ssh_zero"));
    }

    #[test]
    fn wo_02_2_bootstrap_read_and_inflight_guard_unit_fast() {
        let tools = default_workspace_bootstrap_tools();
        assert_eq!(tools[0].get("name"), Some(&json!("Read")));
        assert!(tools[0].get("name_mut").is_none());

        let fabric = ExecutionFabricRegistry::new();

        // Plain endpoint inflight guard (waking = false, no session tool).
        {
            let _guard = fabric.enter_endpoint_inflight("g_plain");
            assert_eq!(fabric.plane_execution_state("g_plain").inflight_calls, 1);
            assert_eq!(
                fabric.plane_execution_state("g_plain").phase,
                PlaneExecutionPhase::Busy
            );
        }
        assert_eq!(fabric.plane_execution_state("g_plain").inflight_calls, 0);
        assert!(
            !fabric
                .lock_state()
                .endpoint_inflight
                .contains_key("g_plain")
        );
        assert_eq!(
            fabric.plane_execution_state("g_plain").phase,
            PlaneExecutionPhase::Cold
        );

        // Session-tracked endpoint inflight guards: count 2 -> 1 -> removed.
        {
            let first = fabric.enter_endpoint_inflight_for_session("g_sess", "s1", "Read");
            let second = fabric.enter_endpoint_inflight_for_session("g_sess", "s1", "Read");
            assert_eq!(fabric.plane_execution_state("g_sess").inflight_calls, 2);
            assert_eq!(fabric.session_active_calls("s1"), vec!["Read"]);

            drop(first);
            assert_eq!(fabric.plane_execution_state("g_sess").inflight_calls, 1);
            assert_eq!(fabric.session_active_calls("s1"), vec!["Read"]);

            drop(second);
        }
        assert_eq!(fabric.plane_execution_state("g_sess").inflight_calls, 0);
        assert!(fabric.session_active_calls("s1").is_empty());
        assert!(fabric.lock_state().session_endpoint_calls.is_empty());
        assert!(!fabric.lock_state().endpoint_inflight.contains_key("g_sess"));

        // WorkerCallGuard::defuse keeps the queued/inflight call intact on drop.
        fabric
            .register_worker("wg_plane", "w-1", vec![json!({ "name": "Read" })])
            .expect("register worker");
        let (call_id, _rx, _notify) = {
            let mut state = fabric.lock_state();
            enqueue_worker_call_locked(
                &mut state,
                "wg_plane",
                "s-wg",
                "Read".to_string(),
                json!({}),
            )
        };
        {
            let mut defused = WorkerCallGuard::new(&fabric, call_id.clone());
            defused.defuse();
        }
        {
            let state = fabric.lock_state();
            assert!(
                state.inflight.contains_key(&call_id),
                "defused WorkerCallGuard must not cancel inflight call"
            );
            assert!(
                state
                    .pending
                    .get("wg_plane")
                    .is_some_and(|queue| queue.iter().any(|call| call.call_id == call_id)),
                "defused WorkerCallGuard must not drop pending call"
            );
        }
        {
            let _active = WorkerCallGuard::new(&fabric, call_id.clone());
        }
        {
            let state = fabric.lock_state();
            assert!(!state.inflight.contains_key(&call_id));
            assert!(state.pending.get("wg_plane").is_none_or(VecDeque::is_empty));
        }
    }

    #[cfg(unix)]
    struct SqlLockHolder {
        child: std::process::Child,
        stdin: Option<std::process::ChildStdin>,
    }

    #[cfg(unix)]
    impl SqlLockHolder {
        fn acquire(db_path: &Path) -> Self {
            use std::io::{BufRead, BufReader};
            let script = r#"
import select
import sqlite3
import sys

conn = sqlite3.connect(sys.argv[1], timeout=5.0, isolation_level=None)
conn.execute("BEGIN IMMEDIATE")
conn.execute("CREATE TABLE _test_lock_hold (x INT)")
print("LOCKED", flush=True)
select.select([sys.stdin], [], [], 3.0)
conn.execute("ROLLBACK")
conn.close()
"#;
            let mut child = std::process::Command::new("python3")
                .args(["-c", script, &db_path.to_string_lossy()])
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .expect("spawn sqlite lock holder");
            let stdin = child.stdin.take();
            let stdout = child.stdout.take().expect("lock holder stdout");
            let mut line = String::new();
            BufReader::new(stdout)
                .read_line(&mut line)
                .expect("read lock holder ready line");
            assert_eq!(line.trim(), "LOCKED", "sqlite lock holder failed to lock");
            Self { child, stdin }
        }

        fn release(mut self) {
            use std::io::Write;
            if let Some(mut stdin) = self.stdin.take() {
                let _ = stdin.write_all(b"RELEASE\n");
                let _ = stdin.flush();
            }
            let deadline = Instant::now() + Duration::from_secs(2);
            loop {
                match self.child.try_wait() {
                    Ok(Some(_)) => return,
                    Ok(None) if Instant::now() < deadline => {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    _ => {
                        let _ = self.child.kill();
                        let _ = self.child.wait();
                        return;
                    }
                }
            }
        }
    }

    #[cfg(unix)]
    impl Drop for SqlLockHolder {
        fn drop(&mut self) {
            let _ = self.stdin.take();
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }

    #[cfg(unix)]
    fn apply_sqlite_block_triggers(db_path: &Path, catalog_key: &str, kind: &str) {
        let script = r#"
import re
import sqlite3
import sys

db_path, key, kind = sys.argv[1:4]
key_sql = key.replace("'", "''")
kind_sql = kind.replace("'", "''")
slug = re.sub(r"[^A-Za-z0-9_]", "_", f"{key}_{kind}")
conn = sqlite3.connect(db_path, timeout=2.0)
for op in ("INSERT", "UPDATE"):
    name = f"block_{op.lower()}_{slug}"
    conn.execute(
        f"CREATE TRIGGER {name} BEFORE {op} ON plane_catalogs "
        f"WHEN NEW.catalog_key = '{key_sql}' AND NEW.kind = '{kind_sql}' "
        f"BEGIN SELECT RAISE(ABORT, 'blocked by test trigger'); END"
    )
conn.commit()
conn.close()
"#;
        let output = std::process::Command::new("python3")
            .args(["-c", script, &db_path.to_string_lossy(), catalog_key, kind])
            .output()
            .expect("apply sqlite trigger");
        assert!(
            output.status.success(),
            "sqlite trigger script failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[cfg(unix)]
    #[test]
    fn wo_02_2_endpoint_race_stale_db_open_err_and_remove_false() {
        // Case A: try_remove_endpoint returns Ok(false) when endpoints disappear during DB removal.
        let mut hit_remove_false = false;
        for attempt in 0..10 {
            let state_dir = tempfile::tempdir().expect("rm state dir");
            let db_path = state_db_path(state_dir.path());
            let plane_id = format!("race_rm_{attempt}");
            let ep = PlaneEndpointSpec {
                plane_id: plane_id.clone(),
                mcp_url: "http://127.0.0.1:9510/mcp".to_string(),
                auth_env: None,
                token: None,
                ssh_key: None,
                ssh_auth: Some(false),
            };
            let fabric = ExecutionFabricRegistry::new();
            fabric.set_state_dir(state_dir.path().to_path_buf());
            fabric.upsert_endpoint(ep).expect("seed race_rm");
            let db = StateDb::open(state_dir.path()).expect("warm db pool");

            let lock = SqlLockHolder::acquire(&db_path);
            let barrier = Arc::new(std::sync::Barrier::new(2));
            let thread_barrier = Arc::clone(&barrier);
            let thread_fabric = fabric.clone();
            let thread_plane = plane_id.clone();
            let handle = std::thread::spawn(move || {
                thread_barrier.wait();
                thread_fabric.try_remove_endpoint(&thread_plane)
            });

            barrier.wait();
            std::thread::sleep(Duration::from_millis(80));
            if !handle.is_finished() {
                let mut state = fabric.lock_state();
                state.endpoints.remove(&plane_id);
                state.dynamic_endpoints.remove(&plane_id);
            }
            lock.release();

            let res = handle
                .join()
                .unwrap_or_else(|payload| std::panic::resume_unwind(payload));
            let removed_from_db = !db
                .load_fabric_endpoints()
                .expect("load endpoints after race")
                .contains_key(&plane_id);
            if removed_from_db {
                assert_eq!(res, Ok(false), "stale race remove must return Ok(false)");
                hit_remove_false = true;
                break;
            }
        }
        assert!(
            hit_remove_false,
            "failed to reproduce try_remove_endpoint false branch"
        );

        // Case B: upsert_endpoint hits StateDb::open Err when clearing stale catalog after commit.
        let mut hit_open_err = false;
        for attempt in 0..10 {
            let state_dir = tempfile::tempdir().expect("upsert state dir");
            let backup_dir = tempfile::tempdir().expect("upsert backup dir");
            let db_path = state_db_path(state_dir.path());
            let plane_id = format!("race_open_err_{attempt}");
            let ep = PlaneEndpointSpec {
                plane_id: plane_id.clone(),
                mcp_url: "http://127.0.0.1:9511/mcp".to_string(),
                auth_env: None,
                token: None,
                ssh_key: None,
                ssh_auth: Some(false),
            };
            let fabric = ExecutionFabricRegistry::new();
            fabric.set_state_dir(state_dir.path().to_path_buf());
            let _db = StateDb::open(state_dir.path()).expect("init state db");

            let lock = SqlLockHolder::acquire(&db_path);
            let barrier = Arc::new(std::sync::Barrier::new(2));
            let thread_barrier = Arc::clone(&barrier);
            let thread_fabric = fabric.clone();
            let handle = std::thread::spawn(move || {
                thread_barrier.wait();
                thread_fabric.upsert_endpoint(ep)
            });

            barrier.wait();
            std::thread::sleep(Duration::from_millis(80));
            let mut swapped = false;
            if !handle.is_finished() {
                fabric
                    .lock_state()
                    .endpoint_tools
                    .insert(plane_id.clone(), vec![json!({ "name": "Stale" })]);
                fs::rename(&db_path, backup_dir.path().join("state.db"))
                    .expect("move state.db aside");
                fs::create_dir(&db_path).expect("replace state.db with dir");
                swapped = true;
            }
            lock.release();

            let res = handle
                .join()
                .unwrap_or_else(|payload| std::panic::resume_unwind(payload));
            if swapped && res.is_ok() {
                assert!(!fabric.has_endpoint_catalog(&plane_id));
                assert!(db_path.is_dir());
                hit_open_err = true;
                break;
            }
        }
        assert!(
            hit_open_err,
            "failed to reproduce upsert_endpoint stale-catalog open error branch"
        );
    }

    #[cfg(unix)]
    #[test]
    fn wo_02_2_catalog_meta_and_save_error_paths() {
        let dir = tempfile::tempdir().expect("catalog meta err dir");
        let db = StateDb::open(dir.path()).expect("open state db");
        let db_path = state_db_path(dir.path());

        // clear_plane_catalog_url_meta_if_set tolerates write error and preserves previous meta.
        let meta_fail_key = plane_catalog_url_meta_key("meta_fail");
        let meta_fail_val = encode_plane_catalog_url_meta(Some("http://127.0.0.1:9501/mcp"));
        db.save_ssh_endpoint_catalog(&meta_fail_key, &meta_fail_val)
            .expect("seed meta_fail");
        apply_sqlite_block_triggers(&db_path, &meta_fail_key, "ssh_endpoint");
        clear_plane_catalog_url_meta_if_set(&db, "meta_fail");
        assert_eq!(
            db.load_ssh_endpoint_catalog(&meta_fail_key)
                .expect("reload meta_fail"),
            Some(meta_fail_val.to_vec())
        );

        // persist_plane_catalog_with_meta returns early when invalidating previous url meta fails.
        let meta_inv_key = plane_catalog_url_meta_key("meta_inv");
        let meta_inv_val = encode_plane_catalog_url_meta(Some("http://127.0.0.1:9502/mcp"));
        db.save_ssh_endpoint_catalog(&meta_inv_key, &meta_inv_val)
            .expect("seed meta_inv");
        apply_sqlite_block_triggers(&db_path, &meta_inv_key, "ssh_endpoint");
        persist_plane_catalog_with_meta(
            dir.path(),
            "meta_inv",
            Some("http://127.0.0.1:9503/mcp"),
            &[json!({ "name": "Read" })],
        );
        assert!(
            !db.load_plane_catalogs()
                .expect("load catalogs after inv err")
                .contains_key("meta_inv")
        );
        assert_eq!(
            db.load_ssh_endpoint_catalog(&meta_inv_key)
                .expect("reload meta_inv"),
            Some(meta_inv_val.to_vec())
        );

        // persist_plane_catalog_with_meta returns early when saving plane catalog fails.
        apply_sqlite_block_triggers(&db_path, "cat_save_fail", "plane");
        persist_plane_catalog_with_meta(
            dir.path(),
            "cat_save_fail",
            Some("http://127.0.0.1:9504/mcp"),
            &[json!({ "name": "Read" })],
        );
        assert!(
            !db.load_plane_catalogs()
                .expect("load catalogs after save err")
                .contains_key("cat_save_fail")
        );
        assert!(
            db.load_ssh_endpoint_catalog(&plane_catalog_url_meta_key("cat_save_fail"))
                .expect("load meta after save err")
                .is_none()
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn wo_02_2_harness_cold_call_transitions_waking_to_busy() {
        let dir = tempfile::tempdir().expect("temp dir");
        let harness_script = dir.path().join("fake_harness.py");
        fs::write(&harness_script, FAKE_HARNESS_SCRIPT).expect("write fake harness");
        let pid = dir.path().join("h_cold_call.pid");
        let tool_entered = dir.path().join("h_cold_call.tool_entered");
        let tool_gate = dir.path().join("h_cold_call.tool_gate");

        let fabric = ExecutionFabricRegistry::new();
        let ep_url = "harness://claude-code//tmp/h_cold_call".to_string();
        fabric
            .upsert_endpoint(PlaneEndpointSpec {
                plane_id: "h_cold_call".to_string(),
                mcp_url: ep_url.clone(),
                auth_env: None,
                token: None,
                ssh_key: None,
                ssh_auth: None,
            })
            .expect("upsert h_cold_call");
        // Pre-seed catalog so dispatch enters call_harness_endpoint_tool while cold.
        fabric.cache_plane_tools("h_cold_call", vec![json!({ "name": "Read" })]);
        install_fake_harness(
            &fabric,
            "h_cold_call",
            &ep_url,
            &harness_script,
            vec![
                pid.to_string_lossy().into_owned(),
                String::new(),
                String::new(),
                tool_entered.to_string_lossy().into_owned(),
                tool_gate.to_string_lossy().into_owned(),
                "normal".to_string(),
            ],
        );
        assert!(
            !fabric.lock_state().harness_executors["h_cold_call"]
                .executor
                .is_warm()
        );

        let f_run = fabric.clone();
        let mut run_task = tokio::spawn(async move {
            f_run
                .dispatch_tool_call(
                    "h_cold_call",
                    "sess-cold-call",
                    "Read",
                    json!({ "file_path": "a.rs" }),
                    Duration::from_secs(3),
                )
                .await
        });
        tokio::select! {
            res = &mut run_task => panic!("h_cold_call exited before tool_entered: {res:?}"),
            () = wait_for_file(&tool_entered, Duration::from_secs(2)) => {}
        }

        let busy_deadline = tokio::time::Instant::now() + Duration::from_millis(500);
        while fabric.plane_execution_state("h_cold_call").phase != PlaneExecutionPhase::Busy {
            assert!(
                !run_task.is_finished(),
                "h_cold_call exited before transitioning Waking -> Busy"
            );
            assert!(
                tokio::time::Instant::now() < busy_deadline,
                "cold harness call stayed in {:?}",
                fabric.plane_execution_state("h_cold_call").phase
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(
            fabric.plane_execution_state("h_cold_call").inflight_calls,
            1
        );
        assert_eq!(fabric.session_active_calls("sess-cold-call"), vec!["Read"]);

        fs::write(&tool_gate, "go").expect("open tool gate");
        let out = tokio::time::timeout(Duration::from_secs(2), run_task)
            .await
            .expect("h_cold_call join timeout")
            .expect("h_cold_call join")
            .expect("h_cold_call outcome");
        assert!(!out.is_error, "unexpected h_cold_call outcome: {out:?}");
        assert_eq!(
            fabric.plane_execution_state("h_cold_call").phase,
            PlaneExecutionPhase::WarmIdle
        );
        assert_eq!(
            fabric.plane_execution_state("h_cold_call").inflight_calls,
            0
        );
        assert!(fabric.try_remove_endpoint("h_cold_call").expect("remove"));
        wait_for_pid_exit(&pid, Duration::from_secs(2)).await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn wo_02_2_ssh_rpc_post_lock_timeout_with_pipe_and_transport_error() {
        // Case A: warm pipe present when post-lock remaining budget hits zero shuts pipe down.
        let ssh = FakeSshProgram::new(&json!([
            { "name": "Read", "inputSchema": { "type": "object" } }
        ]));
        let fabric = ExecutionFabricRegistry::new();
        fabric.set_ssh_program(ssh.program());
        let ep = ssh_endpoint("ssh_post_lock", "ssh://dev@postlock.example/~/repo");
        fabric
            .upsert_endpoint(ep.clone())
            .expect("upsert ssh_post_lock");
        let _ = tokio::time::timeout(
            Duration::from_secs(2),
            fabric.refresh_endpoint_tools("ssh_post_lock"),
        )
        .await
        .expect("initial warm timeout")
        .expect("initial warm ok");
        assert!(fabric.has_warm_ssh_session("ssh_post_lock"));

        let session = fabric.ssh_session_for("ssh_post_lock", &ep.mcp_url);
        let (locked_tx, locked_rx) = oneshot::channel();
        let holder = Arc::clone(&session);
        let release_task = tokio::spawn(async move {
            let _pipe_guard = holder.pipe.lock().await;
            let _ = locked_tx.send(());
            tokio::time::sleep(Duration::from_millis(60)).await;
        });
        tokio::time::timeout(Duration::from_secs(2), locked_rx)
            .await
            .expect("holder lock signal timeout")
            .expect("holder locked pipe");

        let err = tokio::time::timeout(
            Duration::from_secs(2),
            fabric.ssh_rpc_request(
                "ssh_post_lock",
                &ep,
                "tools/list",
                json!({}),
                Duration::from_millis(25),
            ),
        )
        .await
        .expect("post-lock rpc outer timeout")
        .expect_err("exhausted post-lock budget with warm pipe must fail");
        tokio::time::timeout(Duration::from_secs(2), release_task)
            .await
            .expect("release task timeout")
            .expect("release task join");
        assert!(
            err.contains("ssh MCP response timed out"),
            "unexpected post-lock error: {err}"
        );
        assert!(session.is_closed());
        assert!(!session.is_warm());
        assert!(!fabric.has_warm_ssh_session("ssh_post_lock"));

        // Case B: transport error after handshake clears warm state and retires session.
        let dir = tempfile::tempdir().expect("ssh err dir");
        let exit_script = dir.path().join("exit_on_call_ssh.py");
        fs::write(
            &exit_script,
            r#"#!/usr/bin/env python3
import json
import sys

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    msg = json.loads(line)
    msg_id = msg.get("id")
    if msg_id is None:
        continue
    if msg.get("method") == "initialize":
        resp = {
            "jsonrpc": "2.0",
            "id": msg_id,
            "result": {
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "serverInfo": {"name": "exit-ssh", "version": "0.1.0"},
            },
        }
        sys.stdout.write(json.dumps(resp) + "\n")
        sys.stdout.flush()
    else:
        sys.exit(1)
"#,
        )
        .expect("write exit ssh script");
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&exit_script, fs::Permissions::from_mode(0o755))
                .expect("chmod exit ssh");
        }
        let err_fabric = ExecutionFabricRegistry::new();
        err_fabric.set_ssh_program(&exit_script);
        let err_ep = ssh_endpoint("ssh_rpc_err", "ssh://dev@err.example/~/repo");
        err_fabric
            .upsert_endpoint(err_ep)
            .expect("upsert ssh_rpc_err");
        let rpc_err = tokio::time::timeout(
            Duration::from_secs(2),
            err_fabric.refresh_endpoint_tools("ssh_rpc_err"),
        )
        .await
        .expect("rpc err outer timeout")
        .expect_err("transport exit must fail tools/list");
        assert!(
            rpc_err.contains("ssh MCP failed"),
            "unexpected rpc transport error: {rpc_err}"
        );
        assert!(!err_fabric.has_warm_ssh_session("ssh_rpc_err"));
        assert!(err_fabric.lock_state().ssh_sessions.is_empty());
    }
}
