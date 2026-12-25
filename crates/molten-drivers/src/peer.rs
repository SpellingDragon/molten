//! Peer reasoning plane: direct remote-peer HTTP driver, reverse-registered
//! reasoning-worker registry, and the cross-node MCP callback bridge protocol.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use async_trait::async_trait;
use molten_core::config::{CapabilitySnapshot, ReasoningSlotSpec, UpstreamKind};
use molten_core::history::PromptBlock;
use molten_core::planes::is_valid_plane_id;
use molten_core::ssh_auth::{SshTokenManager, url_is_non_local};
use molten_core::store::now_ms;
use molten_core::translate::{ModelEntry, UpstreamUsage};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use tokio::sync::{Notify, oneshot};
use uuid::Uuid;

use crate::{
    DriverError, OpenedSession, PromptOutcome, ReasoningDriver, SessionOpenOptions, UpdateCallback,
};

/// Default lease duration for registered reasoning workers.
pub const DEFAULT_REASONING_LEASE_MS: i64 = 60_000;

const REASONING_RPC_PATH: &str = "/v1/fabric/reasoning/rpc";
const REASONING_MCP_POLL_PATH: &str = "/v1/fabric/reasoning/mcp-poll";
const REASONING_MCP_REPLY_PATH: &str = "/v1/fabric/reasoning/mcp-reply";

const REMOTE_LIST_MODELS_TIMEOUT_MS: u64 = 2_000;
const LIST_MODELS_TIMEOUT_MS: u64 = 10_000;
const DEFAULT_CONTROL_TIMEOUT_MS: u64 = 30_000;
const CANCEL_TIMEOUT_MS: u64 = 5_000;
const RPC_TIMEOUT_MARGIN_MS: u64 = 10_000;
const LONG_RUNNING_RPC_TIMEOUT_MS: u64 = 30 * 60 * 1_000;

const MCP_POLL_WAIT_MS: u64 = 500;
const MCP_POLL_IDLE_SLEEP_MS: u64 = 50;
const MCP_REPLY_ATTEMPTS: usize = 3;
const BODY_SNIPPET_CHARS: usize = 200;

pub type PeerMcpBridgeFuture = Pin<Box<dyn Future<Output = (u16, Value)> + Send>>;
pub type PeerMcpBridgeCallback = Arc<dyn Fn(String, Value) -> PeerMcpBridgeFuture + Send + Sync>;

/// Cross-node reasoning RPC request. Serialized with an `op` tag in snake_case and camelCase
/// payload fields.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", rename_all_fields = "camelCase")]
pub enum ReasoningRpcRequest {
    ListModels,
    QueryQuota,
    NewSession {
        #[serde(default, alias = "mcp_servers")]
        mcp_servers: Vec<Value>,
        #[serde(default)]
        extra: Map<String, Value>,
        #[serde(default, alias = "timeout_ms")]
        timeout_ms: u64,
    },
    LoadSession {
        #[serde(alias = "session_id")]
        session_id: String,
        #[serde(default, alias = "mcp_servers")]
        mcp_servers: Vec<Value>,
        #[serde(default)]
        extra: Map<String, Value>,
        #[serde(default, alias = "timeout_ms")]
        timeout_ms: u64,
    },
    SetModel {
        #[serde(alias = "session_id")]
        session_id: String,
        #[serde(alias = "model_id")]
        model_id: String,
    },
    Prompt {
        #[serde(alias = "session_id")]
        session_id: String,
        #[serde(default)]
        blocks: Vec<PromptBlock>,
        #[serde(default, alias = "timeout_ms")]
        timeout_ms: u64,
    },
    Cancel {
        #[serde(alias = "session_id")]
        session_id: String,
    },
    CloseSession {
        #[serde(alias = "session_id")]
        session_id: String,
        #[serde(default, alias = "timeout_ms")]
        timeout_ms: u64,
    },
}

/// Cross-node reasoning RPC result. Serialized with a `kind` tag in snake_case and camelCase
/// payload fields.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub enum ReasoningRpcResult {
    Models {
        #[serde(default)]
        models: Vec<ModelEntry>,
    },
    Quota {
        quota: Value,
    },
    Opened {
        #[serde(alias = "session_id")]
        session_id: String,
        #[serde(default)]
        models: Vec<ModelEntry>,
    },
    Ack,
    PromptDone {
        #[serde(default)]
        updates: Vec<Value>,
        #[serde(default)]
        response: String,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            alias = "stop_reason"
        )]
        stop_reason: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        usage: Option<UpstreamUsage>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            alias = "image_direct_supported"
        )]
        image_direct_supported: Option<bool>,
    },
    Error {
        #[serde(alias = "error_kind")]
        error_kind: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        status: Option<u16>,
        #[serde(default)]
        message: String,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            alias = "retry_after_ms"
        )]
        retry_after_ms: Option<u64>,
    },
}

impl ReasoningRpcResult {
    pub fn from_driver_error(err: &DriverError) -> Self {
        match err {
            DriverError::Spawn(message) => Self::Error {
                error_kind: "spawn".to_string(),
                status: None,
                message: message.clone(),
                retry_after_ms: None,
            },
            DriverError::Rpc(message) => Self::Error {
                error_kind: "rpc".to_string(),
                status: None,
                message: message.clone(),
                retry_after_ms: None,
            },
            DriverError::Timeout(message) => Self::Error {
                error_kind: "timeout".to_string(),
                status: None,
                message: message.clone(),
                retry_after_ms: None,
            },
            DriverError::ClientGone => Self::Error {
                error_kind: "client_gone".to_string(),
                status: None,
                message: "client disconnected".to_string(),
                retry_after_ms: None,
            },
            DriverError::McpNotReady(message) => Self::Error {
                error_kind: "mcp_not_ready".to_string(),
                status: None,
                message: message.clone(),
                retry_after_ms: None,
            },
            DriverError::UpstreamHttp {
                status,
                message,
                retry_after_ms,
            } => Self::Error {
                error_kind: "http".to_string(),
                status: Some(*status),
                message: message.clone(),
                retry_after_ms: *retry_after_ms,
            },
        }
    }

    pub fn into_driver_error(self) -> DriverError {
        match self {
            Self::Error {
                error_kind,
                status,
                message,
                retry_after_ms,
            } => match error_kind.as_str() {
                "spawn" => DriverError::Spawn(message),
                "rpc" => DriverError::Rpc(message),
                "timeout" => DriverError::Timeout(message),
                "client_gone" => DriverError::ClientGone,
                "mcp_not_ready" => DriverError::McpNotReady(message),
                "http" | "upstream_http" => DriverError::UpstreamHttp {
                    status: status.unwrap_or(502),
                    message,
                    retry_after_ms,
                },
                _ => DriverError::Rpc(message),
            },
            other => DriverError::Rpc(format!(
                "unexpected reasoning rpc result '{}' where an error was required",
                result_kind_name(&other)
            )),
        }
    }
}

fn result_kind_name(result: &ReasoningRpcResult) -> &'static str {
    match result {
        ReasoningRpcResult::Models { .. } => "models",
        ReasoningRpcResult::Quota { .. } => "quota",
        ReasoningRpcResult::Opened { .. } => "opened",
        ReasoningRpcResult::Ack => "ack",
        ReasoningRpcResult::PromptDone { .. } => "prompt_done",
        ReasoningRpcResult::Error { .. } => "error",
    }
}

/// Registry record for one online registered reasoning worker.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReasoningWorkerRegistration {
    #[serde(alias = "slot_id")]
    pub slot_id: String,
    #[serde(alias = "worker_id")]
    pub worker_id: String,
    #[serde(default)]
    pub kind: String,
    #[serde(default)]
    pub models: Vec<ModelEntry>,
    #[serde(alias = "registered_at_ms")]
    pub registered_at_ms: i64,
    #[serde(alias = "last_seen_ms")]
    pub last_seen_ms: i64,
}

/// One reasoning RPC task handed to a registered reasoning worker.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReasoningWorkerTask {
    #[serde(alias = "task_id")]
    pub task_id: String,
    #[serde(alias = "slot_id")]
    pub slot_id: String,
    pub request: ReasoningRpcRequest,
}

/// One MCP JSON-RPC callback parked on a directly-connected peer node while an RPC is running.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingRemoteMcpCall {
    #[serde(alias = "call_id")]
    pub call_id: String,
    #[serde(alias = "rpc_id")]
    pub rpc_id: String,
    pub token: String,
    pub body: Value,
}

/// Rewrites `mcp-stdio` MCP server specs so a remote reasoning node spawns its own local
/// `mcp-stdio` child against the node-local relay URL while keeping the original pool token and
/// `--session-id` arguments intact. Non-matching entries pass through untouched.
pub fn rewrite_mcp_servers_for_peer(
    mcp_servers: &[Value],
    local_molten_exe: &Path,
    local_relay_url: &str,
    local_log_path: &Path,
) -> Vec<Value> {
    let exe = local_molten_exe.to_string_lossy().into_owned();
    let log_file = local_log_path.to_string_lossy().into_owned();
    mcp_servers
        .iter()
        .map(|entry| rewrite_single_mcp_server(entry, &exe, local_relay_url, &log_file))
        .collect()
}

fn rewrite_single_mcp_server(entry: &Value, exe: &str, relay_url: &str, log_file: &str) -> Value {
    let Some(object) = entry.as_object() else {
        return entry.clone();
    };
    let Some(args) = object.get("args").and_then(Value::as_array) else {
        return entry.clone();
    };
    if args.len() < 4 || args.first().and_then(Value::as_str) != Some("mcp-stdio") {
        return entry.clone();
    }
    let mut rewritten = object.clone();
    rewritten.insert("command".to_string(), Value::String(exe.to_string()));
    if let Some(rewritten_args) = rewritten.get_mut("args").and_then(Value::as_array_mut) {
        rewritten_args[1] = Value::String(relay_url.to_string());
        rewritten_args[3] = Value::String(log_file.to_string());
    }
    Value::Object(rewritten)
}

fn maybe_rewrite_mcp_servers(
    mcp_servers: Vec<Value>,
    local_molten_exe: Option<&Path>,
    local_relay_url: Option<&str>,
    local_log_path: Option<&Path>,
) -> Vec<Value> {
    let (Some(exe), Some(relay_url)) = (local_molten_exe, local_relay_url) else {
        return mcp_servers;
    };
    if exe.as_os_str().is_empty() || relay_url.trim().is_empty() {
        return mcp_servers;
    }
    match local_log_path {
        Some(log_path) => rewrite_mcp_servers_for_peer(&mcp_servers, exe, relay_url, log_path),
        None => {
            let fallback_log = std::env::temp_dir().join("molten-peer-mcp.log");
            rewrite_mcp_servers_for_peer(&mcp_servers, exe, relay_url, &fallback_log)
        }
    }
}

/// Executes one reasoning RPC on a local driver (used by the reasoning node serving direct RPCs
/// and by the registered reasoning-worker loop).
pub async fn execute_local_driver_rpc(
    driver: &dyn ReasoningDriver,
    request: ReasoningRpcRequest,
    local_molten_exe: Option<&Path>,
    local_relay_url: Option<&str>,
    local_log_path: Option<&Path>,
) -> ReasoningRpcResult {
    match request {
        ReasoningRpcRequest::ListModels => match driver.list_models().await {
            Ok(models) => ReasoningRpcResult::Models { models },
            Err(err) => ReasoningRpcResult::from_driver_error(&err),
        },
        ReasoningRpcRequest::QueryQuota => match driver.query_quota().await {
            Ok(quota) => ReasoningRpcResult::Quota { quota },
            Err(err) => ReasoningRpcResult::from_driver_error(&err),
        },
        ReasoningRpcRequest::NewSession {
            mcp_servers,
            extra,
            timeout_ms,
        } => {
            let mcp_servers = maybe_rewrite_mcp_servers(
                mcp_servers,
                local_molten_exe,
                local_relay_url,
                local_log_path,
            );
            let opts = SessionOpenOptions {
                mcp_servers,
                extra,
                timeout_ms,
            };
            match driver.new_session(opts).await {
                Ok(opened) => ReasoningRpcResult::Opened {
                    session_id: opened.session_id,
                    models: opened.models,
                },
                Err(err) => ReasoningRpcResult::from_driver_error(&err),
            }
        }
        ReasoningRpcRequest::LoadSession {
            session_id,
            mcp_servers,
            extra,
            timeout_ms,
        } => {
            let mcp_servers = maybe_rewrite_mcp_servers(
                mcp_servers,
                local_molten_exe,
                local_relay_url,
                local_log_path,
            );
            let opts = SessionOpenOptions {
                mcp_servers,
                extra,
                timeout_ms,
            };
            match driver.load_session(&session_id, opts).await {
                Ok(opened) => ReasoningRpcResult::Opened {
                    session_id: opened.session_id,
                    models: opened.models,
                },
                Err(err) => ReasoningRpcResult::from_driver_error(&err),
            }
        }
        ReasoningRpcRequest::SetModel {
            session_id,
            model_id,
        } => match driver.set_model(&session_id, &model_id).await {
            Ok(()) => ReasoningRpcResult::Ack,
            Err(err) => ReasoningRpcResult::from_driver_error(&err),
        },
        ReasoningRpcRequest::Prompt {
            session_id,
            blocks,
            timeout_ms,
        } => {
            let collected: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
            let sink = Arc::clone(&collected);
            let on_update: UpdateCallback = Box::new(move |update: Value| {
                if let Ok(mut guard) = sink.lock() {
                    guard.push(update);
                }
            });
            match driver
                .prompt(&session_id, blocks, timeout_ms, on_update)
                .await
            {
                Ok(outcome) => {
                    let updates = collected
                        .lock()
                        .map(|guard| guard.clone())
                        .unwrap_or_default();
                    ReasoningRpcResult::PromptDone {
                        updates,
                        response: outcome.response,
                        stop_reason: outcome.stop_reason,
                        usage: outcome.usage,
                        image_direct_supported: outcome.image_direct_supported,
                    }
                }
                Err(err) => ReasoningRpcResult::from_driver_error(&err),
            }
        }
        ReasoningRpcRequest::Cancel { session_id } => {
            driver.cancel(&session_id);
            ReasoningRpcResult::Ack
        }
        ReasoningRpcRequest::CloseSession {
            session_id,
            timeout_ms,
        } => {
            driver.close_session(&session_id, timeout_ms).await;
            ReasoningRpcResult::Ack
        }
    }
}

struct ReasoningTaskEntry {
    slot_id: String,
    request: Option<ReasoningRpcRequest>,
    claimed_by: Option<String>,
    reply: oneshot::Sender<Result<ReasoningRpcResult, DriverError>>,
}

#[derive(Default)]
struct ReasoningFabricState {
    workers: HashMap<String, ReasoningWorkerRegistration>,
    pending: HashMap<String, VecDeque<String>>,
    tasks: HashMap<String, ReasoningTaskEntry>,
    notifies: HashMap<String, Arc<Notify>>,
    remote_mcp_calls: HashMap<String, VecDeque<PendingRemoteMcpCall>>,
    remote_mcp_notifies: HashMap<String, Arc<Notify>>,
    remote_mcp_replies: HashMap<String, oneshot::Sender<(u16, Value)>>,
}

/// Hub-side registry for reverse-registered reasoning workers plus the companion MCP callback
/// queue used while a directly-connected remote peer is executing an RPC.
#[derive(Clone)]
pub struct ReasoningFabricRegistry {
    lease_ms: i64,
    state: Arc<Mutex<ReasoningFabricState>>,
}

impl Default for ReasoningFabricRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl ReasoningFabricRegistry {
    pub fn new() -> Self {
        Self::with_lease_ms(DEFAULT_REASONING_LEASE_MS)
    }

    pub fn with_lease_ms(lease_ms: i64) -> Self {
        Self {
            lease_ms,
            state: Arc::new(Mutex::new(ReasoningFabricState::default())),
        }
    }

    fn lock_state(&self) -> MutexGuard<'_, ReasoningFabricState> {
        self.state.lock().unwrap_or_else(|err| err.into_inner())
    }

    pub fn register_worker(
        &self,
        slot_id: &str,
        worker_id: &str,
        kind: &str,
        models: Vec<ModelEntry>,
    ) -> Result<ReasoningWorkerRegistration, String> {
        let slot = slot_id.trim();
        let worker = worker_id.trim();
        if !is_valid_plane_id(slot) {
            return Err(format!("invalid reasoning slot id: {slot}"));
        }
        if worker.is_empty() {
            return Err("worker_id must not be empty".to_string());
        }
        let now = now_ms();
        let mut orphaned_replies: Vec<oneshot::Sender<Result<ReasoningRpcResult, DriverError>>> =
            Vec::new();
        let mut superseded_error: Option<String> = None;
        let (registration, notify) = {
            let mut state = self.lock_state();
            let previous_worker = state
                .workers
                .get(slot)
                .map(|existing| existing.worker_id.clone());
            let registered_at = state
                .workers
                .get(slot)
                .filter(|existing| existing.worker_id == worker)
                .map(|existing| existing.registered_at_ms)
                .unwrap_or(now);
            let registration = ReasoningWorkerRegistration {
                slot_id: slot.to_string(),
                worker_id: worker.to_string(),
                kind: kind.trim().to_string(),
                models,
                registered_at_ms: registered_at,
                last_seen_ms: now,
            };
            if let Some(superseded_worker) = previous_worker
                && superseded_worker != worker
            {
                let orphan_ids: Vec<String> = state
                    .tasks
                    .iter()
                    .filter(|(_, entry)| {
                        entry.slot_id == slot
                            && entry.claimed_by.as_deref() == Some(superseded_worker.as_str())
                    })
                    .map(|(task_id, _)| task_id.clone())
                    .collect();
                for task_id in &orphan_ids {
                    if let Some(entry) = state.tasks.remove(task_id) {
                        orphaned_replies.push(entry.reply);
                    }
                }
                let mut queue_empty = false;
                if let Some(queue) = state.pending.get_mut(slot) {
                    queue.retain(|task_id| !orphan_ids.contains(task_id));
                    queue_empty = queue.is_empty();
                }
                if queue_empty {
                    state.pending.remove(slot);
                }
                superseded_error = Some(format!(
                    "reasoning worker on slot '{slot}' reconnected as '{worker}' (superseded '{superseded_worker}')"
                ));
            }
            state.workers.insert(slot.to_string(), registration.clone());
            (registration, state.notifies.get(slot).cloned())
        };
        if let Some(message) = superseded_error {
            for sender in orphaned_replies {
                let _ = sender.send(Err(DriverError::Rpc(message.clone())));
            }
        }
        if let Some(notify) = notify {
            notify.notify_waiters();
        }
        Ok(registration)
    }

    pub fn unregister_worker(&self, slot_id: &str, worker_id: &str) -> bool {
        let slot = slot_id.trim();
        let worker = worker_id.trim();
        let mut failed: Vec<oneshot::Sender<Result<ReasoningRpcResult, DriverError>>> = Vec::new();
        let notify = {
            let mut state = self.lock_state();
            let matches = state
                .workers
                .get(slot)
                .is_some_and(|registration| registration.worker_id == worker);
            if !matches {
                return false;
            }
            state.workers.remove(slot);
            let failed_ids: Vec<String> = {
                let ReasoningFabricState { tasks, .. } = &*state;
                tasks
                    .iter()
                    .filter(|(_, entry)| {
                        entry.slot_id == slot
                            && (entry.claimed_by.is_none()
                                || entry.claimed_by.as_deref() == Some(worker))
                    })
                    .map(|(task_id, _)| task_id.clone())
                    .collect()
            };
            for task_id in &failed_ids {
                if let Some(entry) = state.tasks.remove(task_id) {
                    failed.push(entry.reply);
                }
            }
            let mut queue_empty = false;
            if let Some(queue) = state.pending.get_mut(slot) {
                queue.retain(|task_id| !failed_ids.contains(task_id));
                queue_empty = queue.is_empty();
            }
            if queue_empty {
                state.pending.remove(slot);
            }
            state.notifies.get(slot).cloned()
        };
        let message = format!("reasoning worker for slot '{slot}' disconnected");
        for sender in failed {
            let _ = sender.send(Err(DriverError::Spawn(message.clone())));
        }
        if let Some(notify) = notify {
            notify.notify_waiters();
        }
        true
    }

    pub fn active_workers(&self) -> Vec<ReasoningWorkerRegistration> {
        let now = now_ms();
        let state = self.lock_state();
        let mut workers: Vec<ReasoningWorkerRegistration> = state
            .workers
            .values()
            .filter(|worker| worker_is_live(worker, self.lease_ms, now))
            .cloned()
            .collect();
        workers.sort_by(|left, right| left.slot_id.cmp(&right.slot_id));
        workers
    }

    pub fn worker_models(&self, slot_id: &str) -> Option<Vec<ModelEntry>> {
        let slot = slot_id.trim();
        let now = now_ms();
        let state = self.lock_state();
        state
            .workers
            .get(slot)
            .filter(|worker| worker_is_live(worker, self.lease_ms, now))
            .map(|worker| worker.models.clone())
    }

    pub fn is_slot_online(&self, slot_id: &str) -> bool {
        let slot = slot_id.trim();
        let now = now_ms();
        let state = self.lock_state();
        state
            .workers
            .get(slot)
            .is_some_and(|worker| worker_is_live(worker, self.lease_ms, now))
    }

    pub async fn poll_next_task(
        &self,
        slot_id: &str,
        worker_id: &str,
        wait_timeout: Duration,
    ) -> Result<Option<ReasoningWorkerTask>, String> {
        let slot = slot_id.trim();
        let worker = worker_id.trim();
        if slot.is_empty() {
            return Err("reasoning slot id must not be empty".to_string());
        }
        if worker.is_empty() {
            return Err("worker_id must not be empty".to_string());
        }
        let deadline = tokio::time::Instant::now() + wait_timeout;
        let notify = {
            let mut state = self.lock_state();
            state
                .notifies
                .entry(slot.to_string())
                .or_insert_with(|| Arc::new(Notify::new()))
                .clone()
        };
        let notified = notify.notified();
        tokio::pin!(notified);
        loop {
            notified.as_mut().enable();
            {
                let mut state = self.lock_state();
                let now = now_ms();
                let registered = match state.workers.get_mut(slot) {
                    Some(registration) if registration.worker_id == worker => {
                        registration.last_seen_ms = now;
                        true
                    }
                    _ => false,
                };
                if !registered {
                    return Err(format!(
                        "unregistered reasoning worker '{worker}' for slot '{slot}'"
                    ));
                }
                let mut claimed: Option<ReasoningWorkerTask> = None;
                {
                    let ReasoningFabricState { pending, tasks, .. } = &mut *state;
                    if let Some(queue) = pending.get_mut(slot) {
                        while let Some(task_id) = queue.pop_front() {
                            let Some(entry) = tasks.get_mut(&task_id) else {
                                continue;
                            };
                            if entry.claimed_by.is_some() {
                                continue;
                            }
                            let Some(request) = entry.request.take() else {
                                continue;
                            };
                            entry.claimed_by = Some(worker.to_string());
                            claimed = Some(ReasoningWorkerTask {
                                task_id,
                                slot_id: slot.to_string(),
                                request,
                            });
                            break;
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
            let _ = tokio::time::timeout(remaining, notified.as_mut()).await;
            notified.as_mut().set(notify.notified());
        }
    }

    pub fn complete_task(
        &self,
        task_id: &str,
        worker_id: &str,
        result: ReasoningRpcResult,
    ) -> Result<(), String> {
        let task_key = task_id.trim();
        let worker = worker_id.trim();
        if task_key.is_empty() {
            return Err("reasoning worker task id must not be empty".to_string());
        }
        if worker.is_empty() {
            return Err("worker_id must not be empty".to_string());
        }
        let sender = {
            let mut state = self.lock_state();
            {
                let ReasoningFabricState { tasks, workers, .. } = &*state;
                let Some(entry) = tasks.get(task_key) else {
                    return Err(format!("unknown reasoning worker task: {task_key}"));
                };
                match entry.claimed_by.as_deref() {
                    Some(claimer) if claimer != worker => {
                        return Err(format!(
                            "reasoning worker task {task_key} is claimed by another worker"
                        ));
                    }
                    Some(_) => {}
                    None => {
                        let registered = workers
                            .get(&entry.slot_id)
                            .is_some_and(|registration| registration.worker_id == worker);
                        if !registered {
                            return Err(format!(
                                "reasoning worker task {task_key} does not belong to worker {worker}"
                            ));
                        }
                    }
                }
            }
            let ReasoningFabricState {
                tasks,
                workers,
                pending,
                ..
            } = &mut *state;
            let Some(entry) = tasks.remove(task_key) else {
                return Err(format!("unknown reasoning worker task: {task_key}"));
            };
            let slot_id = entry.slot_id.clone();
            let mut queue_empty = false;
            if let Some(queue) = pending.get_mut(&slot_id) {
                queue.retain(|id| id != task_key);
                queue_empty = queue.is_empty();
            }
            if queue_empty {
                pending.remove(&slot_id);
            }
            if let Some(registration) = workers.get_mut(&slot_id)
                && registration.worker_id == worker
            {
                registration.last_seen_ms = now_ms();
            }
            entry.reply
        };
        let _ = sender.send(Ok(result));
        Ok(())
    }

    pub async fn dispatch_registered_rpc(
        &self,
        slot_id: &str,
        request: ReasoningRpcRequest,
        timeout: Duration,
    ) -> Result<ReasoningRpcResult, DriverError> {
        let slot = slot_id.trim();
        if slot.is_empty() {
            return Err(DriverError::Spawn(
                "reasoning slot id must not be empty".to_string(),
            ));
        }
        let task_id = format!("rtask-{}", Uuid::new_v4());
        let (reply_tx, reply_rx) = oneshot::channel();
        let notify = {
            let mut state = self.lock_state();
            let now = now_ms();
            let online = state
                .workers
                .get(slot)
                .is_some_and(|worker| worker_is_live(worker, self.lease_ms, now));
            if !online {
                return Err(DriverError::Spawn(format!(
                    "no online registered reasoning worker for slot '{slot}'"
                )));
            }
            state.tasks.insert(
                task_id.clone(),
                ReasoningTaskEntry {
                    slot_id: slot.to_string(),
                    request: Some(request),
                    claimed_by: None,
                    reply: reply_tx,
                },
            );
            state
                .pending
                .entry(slot.to_string())
                .or_default()
                .push_back(task_id.clone());
            state
                .notifies
                .entry(slot.to_string())
                .or_insert_with(|| Arc::new(Notify::new()))
                .clone()
        };
        notify.notify_waiters();
        match tokio::time::timeout(timeout, reply_rx).await {
            Ok(Ok(Ok(result))) => Ok(result),
            Ok(Ok(Err(err))) => Err(err),
            Ok(Err(_closed)) => Err(DriverError::Spawn(format!(
                "reasoning worker for slot '{slot}' dropped task {task_id} before completing it"
            ))),
            Err(_elapsed) => {
                let mut state = self.lock_state();
                state.tasks.remove(&task_id);
                let mut queue_empty = false;
                if let Some(queue) = state.pending.get_mut(slot) {
                    queue.retain(|id| id != &task_id);
                    queue_empty = queue.is_empty();
                }
                if queue_empty {
                    state.pending.remove(slot);
                }
                Err(DriverError::Timeout(format!(
                    "registered reasoning worker for slot '{slot}' did not complete task within {} ms",
                    timeout.as_millis()
                )))
            }
        }
    }

    pub fn enqueue_remote_mcp_call(
        &self,
        rpc_id: &str,
        token: &str,
        body: Value,
    ) -> Result<(PendingRemoteMcpCall, oneshot::Receiver<(u16, Value)>), String> {
        let rpc = rpc_id.trim();
        if rpc.is_empty() {
            return Err("rpc_id must not be empty".to_string());
        }
        let call = PendingRemoteMcpCall {
            call_id: format!("rmcp-{}", Uuid::new_v4()),
            rpc_id: rpc.to_string(),
            token: token.to_string(),
            body,
        };
        let (reply_tx, reply_rx) = oneshot::channel();
        let notify = {
            let mut state = self.lock_state();
            state
                .remote_mcp_calls
                .entry(rpc.to_string())
                .or_default()
                .push_back(call.clone());
            state
                .remote_mcp_replies
                .insert(call.call_id.clone(), reply_tx);
            state
                .remote_mcp_notifies
                .entry(rpc.to_string())
                .or_insert_with(|| Arc::new(Notify::new()))
                .clone()
        };
        notify.notify_waiters();
        Ok((call, reply_rx))
    }

    pub async fn poll_remote_mcp_call(
        &self,
        rpc_id: &str,
        wait_timeout: Duration,
    ) -> Result<Option<PendingRemoteMcpCall>, String> {
        let rpc = rpc_id.trim();
        if rpc.is_empty() {
            return Err("rpc_id must not be empty".to_string());
        }
        let deadline = tokio::time::Instant::now() + wait_timeout;
        let notify = {
            let mut state = self.lock_state();
            state
                .remote_mcp_notifies
                .entry(rpc.to_string())
                .or_insert_with(|| Arc::new(Notify::new()))
                .clone()
        };
        let notified = notify.notified();
        tokio::pin!(notified);
        loop {
            notified.as_mut().enable();
            {
                let mut state = self.lock_state();
                let mut popped = None;
                let mut emptied = false;
                if let Some(queue) = state.remote_mcp_calls.get_mut(rpc) {
                    popped = queue.pop_front();
                    emptied = queue.is_empty();
                }
                if emptied {
                    state.remote_mcp_calls.remove(rpc);
                }
                if let Some(call) = popped {
                    return Ok(Some(call));
                }
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Ok(None);
            }
            let _ = tokio::time::timeout(remaining, notified.as_mut()).await;
            notified.as_mut().set(notify.notified());
        }
    }

    pub fn complete_remote_mcp_call(
        &self,
        call_id: &str,
        status: u16,
        response: Value,
    ) -> Result<(), String> {
        let key = call_id.trim();
        if key.is_empty() {
            return Err("remote mcp call id must not be empty".to_string());
        }
        let sender = {
            let mut state = self.lock_state();
            state.remote_mcp_replies.remove(key)
        };
        let Some(sender) = sender else {
            return Err(format!("unknown remote mcp call: {key}"));
        };
        sender
            .send((status, response))
            .map_err(|_| format!("remote mcp call {key} waiter is gone"))
    }
}

fn worker_is_live(registration: &ReasoningWorkerRegistration, lease_ms: i64, now: i64) -> bool {
    now.saturating_sub(registration.last_seen_ms) <= lease_ms
}

enum PeerDriverMode {
    Remote {
        peer_url: String,
        peer_key: String,
        ssh_tokens: Option<Arc<SshTokenManager>>,
    },
    Registered {
        registry: Arc<ReasoningFabricRegistry>,
    },
}

struct PeerDriverInner {
    slot_spec: ReasoningSlotSpec,
    mode: PeerDriverMode,
    mcp_bridge: Option<PeerMcpBridgeCallback>,
    http: reqwest::Client,
    capabilities: Mutex<CapabilitySnapshot>,
}

/// `ReasoningDriver` backed by a directly connected remote peer node (`RemotePeer`) or by a
/// reverse-registered in-network reasoning worker (`RegisteredPeer`).
pub struct PeerReasoningDriver {
    inner: Arc<PeerDriverInner>,
}

impl PeerReasoningDriver {
    pub fn new_remote(
        slot_spec: ReasoningSlotSpec,
        fallback_gateway_key: String,
        mcp_bridge: Option<PeerMcpBridgeCallback>,
    ) -> Self {
        Self::new_remote_with_ssh(slot_spec, fallback_gateway_key, mcp_bridge, None, None)
    }

    pub fn new_remote_with_ssh(
        slot_spec: ReasoningSlotSpec,
        fallback_gateway_key: String,
        mcp_bridge: Option<PeerMcpBridgeCallback>,
        default_ssh_key: Option<String>,
        cache_dir: Option<PathBuf>,
    ) -> Self {
        let peer_key = slot_spec.resolve_peer_key(&fallback_gateway_key);
        let peer_url = slot_spec
            .peer_url
            .as_deref()
            .map(str::trim)
            .unwrap_or("")
            .trim_end_matches('/')
            .to_string();
        let ssh_key_hint = slot_spec.ssh_key.clone().or(default_ssh_key);
        let force_ssh = url_is_non_local(&peer_url) || ssh_key_hint.is_some();
        let ssh_tokens = if !peer_url.is_empty() {
            SshTokenManager::new(
                &peer_url,
                ssh_key_hint,
                if peer_key.is_empty() {
                    None
                } else {
                    Some(peer_key.clone())
                },
                cache_dir,
                force_ssh,
            )
            .ok()
            .map(Arc::new)
        } else {
            None
        };
        Self::from_parts(
            slot_spec,
            PeerDriverMode::Remote {
                peer_url,
                peer_key,
                ssh_tokens,
            },
            mcp_bridge,
        )
    }

    pub fn new_registered(
        slot_spec: ReasoningSlotSpec,
        registry: Arc<ReasoningFabricRegistry>,
        mcp_bridge: Option<PeerMcpBridgeCallback>,
    ) -> Self {
        Self::from_parts(
            slot_spec,
            PeerDriverMode::Registered { registry },
            mcp_bridge,
        )
    }

    fn from_parts(
        slot_spec: ReasoningSlotSpec,
        mode: PeerDriverMode,
        mcp_bridge: Option<PeerMcpBridgeCallback>,
    ) -> Self {
        Self {
            inner: Arc::new(PeerDriverInner {
                slot_spec,
                mode,
                mcp_bridge,
                http: reqwest::Client::new(),
                capabilities: Mutex::new(CapabilitySnapshot::from_overrides(&[])),
            }),
        }
    }

    fn configured_models(&self) -> Vec<ModelEntry> {
        self.inner.configured_models()
    }
}

impl PeerDriverInner {
    fn slot_id(&self) -> &str {
        self.slot_spec.id.trim()
    }

    fn configured_models(&self) -> Vec<ModelEntry> {
        self.slot_spec
            .models
            .iter()
            .map(|raw| raw.trim())
            .filter(|id| !id.is_empty())
            .map(|id| ModelEntry {
                id: id.to_string(),
                name: id.to_string(),
            })
            .collect()
    }

    async fn call_rpc(
        &self,
        request: ReasoningRpcRequest,
    ) -> Result<ReasoningRpcResult, DriverError> {
        let timeout = Duration::from_millis(request_wait_timeout_ms(&request));
        self.call_rpc_with_timeout(request, timeout).await
    }

    async fn call_rpc_with_timeout(
        &self,
        request: ReasoningRpcRequest,
        timeout: Duration,
    ) -> Result<ReasoningRpcResult, DriverError> {
        let result = match &self.mode {
            PeerDriverMode::Registered { registry } => {
                registry
                    .dispatch_registered_rpc(self.slot_id(), request, timeout)
                    .await?
            }
            PeerDriverMode::Remote {
                peer_url,
                peer_key,
                ssh_tokens,
            } => {
                self.call_remote_rpc(peer_url, peer_key, ssh_tokens.as_ref(), &request, timeout)
                    .await?
            }
        };
        if matches!(&result, ReasoningRpcResult::Error { .. }) {
            return Err(result.into_driver_error());
        }
        Ok(result)
    }

    async fn resolve_remote_token(
        &self,
        peer_key: &str,
        ssh_tokens: Option<&Arc<SshTokenManager>>,
    ) -> Result<String, DriverError> {
        let slot_id = self.slot_id();
        if let Some(mgr) = ssh_tokens {
            return mgr
                .get_token(&self.http)
                .await
                .map_err(|err| DriverError::UpstreamHttp {
                    status: 401,
                    message: format!("reasoning peer slot '{slot_id}' SSH auth failed: {err}"),
                    retry_after_ms: None,
                });
        }
        Ok(peer_key.to_string())
    }

    async fn call_remote_rpc(
        &self,
        peer_url: &str,
        peer_key: &str,
        ssh_tokens: Option<&Arc<SshTokenManager>>,
        request: &ReasoningRpcRequest,
        timeout: Duration,
    ) -> Result<ReasoningRpcResult, DriverError> {
        let slot_id = self.slot_id();
        if peer_url.is_empty() {
            return Err(DriverError::Spawn(format!(
                "remote reasoning slot '{slot_id}' has no peer_url configured"
            )));
        }
        let initial_token = self.resolve_remote_token(peer_key, ssh_tokens).await?;
        let rpc_id = Uuid::new_v4().to_string();
        let bridge_task = match &self.mcp_bridge {
            Some(bridge) if request_triggers_mcp_bridge(request) => {
                let bridge = Arc::clone(bridge);
                Some(tokio::spawn(run_remote_mcp_poll_loop(
                    self.http.clone(),
                    peer_url.to_string(),
                    initial_token.clone(),
                    ssh_tokens.cloned(),
                    rpc_id.clone(),
                    bridge,
                )))
            }
            _ => None,
        };
        let result = self
            .send_remote_rpc(
                peer_url,
                &initial_token,
                ssh_tokens,
                &rpc_id,
                request,
                timeout,
            )
            .await;
        if let Some(handle) = bridge_task {
            handle.abort();
        }
        result
    }

    async fn send_remote_rpc(
        &self,
        peer_url: &str,
        peer_key: &str,
        ssh_tokens: Option<&Arc<SshTokenManager>>,
        rpc_id: &str,
        request: &ReasoningRpcRequest,
        timeout: Duration,
    ) -> Result<ReasoningRpcResult, DriverError> {
        let slot_id = self.slot_id();
        let url = join_peer_url(peer_url, REASONING_RPC_PATH);
        let mut active_token = peer_key.to_string();
        let mut retried_ssh = false;
        let (status, retry_after_ms, body) = loop {
            let mut builder = self
                .http
                .post(&url)
                .header("content-type", "application/json")
                .header("x-molten-rpc-id", rpc_id)
                .timeout(timeout)
                .json(request);
            if !active_token.is_empty() {
                builder = builder.bearer_auth(&active_token);
            }
            let resp = builder
                .send()
                .await
                .map_err(|err| map_transport_error(slot_id, err))?;
            let status = resp.status();
            let retry_after_ms = parse_retry_after_ms(resp.headers());
            let body = resp
                .text()
                .await
                .map_err(|err| map_transport_error(slot_id, err))?;
            if status.as_u16() == 401
                && !retried_ssh
                && let Some(mgr) = ssh_tokens
                && let Ok(refreshed) = mgr.refresh_via_ssh(&self.http).await
            {
                active_token = refreshed;
                retried_ssh = true;
                continue;
            }
            break (status, retry_after_ms, body);
        };
        if !status.is_success() {
            if let Ok(parsed) = serde_json::from_str::<ReasoningRpcResult>(&body)
                && matches!(&parsed, ReasoningRpcResult::Error { .. })
            {
                return Err(parsed.into_driver_error());
            }
            return Err(DriverError::UpstreamHttp {
                status: status.as_u16(),
                message: format!(
                    "reasoning peer slot '{slot_id}' returned HTTP {}: {}",
                    status.as_u16(),
                    truncate_body(&body)
                ),
                retry_after_ms,
            });
        }
        let parsed: ReasoningRpcResult = serde_json::from_str(&body).map_err(|err| {
            DriverError::Rpc(format!(
                "reasoning peer slot '{slot_id}' returned invalid RPC payload: {err}: {}",
                truncate_body(&body)
            ))
        })?;
        if matches!(&parsed, ReasoningRpcResult::Error { .. }) {
            return Err(parsed.into_driver_error());
        }
        Ok(parsed)
    }
}

fn request_triggers_mcp_bridge(request: &ReasoningRpcRequest) -> bool {
    matches!(
        request,
        ReasoningRpcRequest::NewSession { .. }
            | ReasoningRpcRequest::LoadSession { .. }
            | ReasoningRpcRequest::Prompt { .. }
    )
}

fn request_wait_timeout_ms(request: &ReasoningRpcRequest) -> u64 {
    match request {
        ReasoningRpcRequest::NewSession { timeout_ms, .. }
        | ReasoningRpcRequest::LoadSession { timeout_ms, .. }
        | ReasoningRpcRequest::Prompt { timeout_ms, .. }
        | ReasoningRpcRequest::CloseSession { timeout_ms, .. } => {
            if *timeout_ms == 0 {
                LONG_RUNNING_RPC_TIMEOUT_MS
            } else {
                timeout_ms.saturating_add(RPC_TIMEOUT_MARGIN_MS)
            }
        }
        ReasoningRpcRequest::SetModel { .. } | ReasoningRpcRequest::QueryQuota => {
            DEFAULT_CONTROL_TIMEOUT_MS
        }
        ReasoningRpcRequest::ListModels => LIST_MODELS_TIMEOUT_MS,
        ReasoningRpcRequest::Cancel { .. } => CANCEL_TIMEOUT_MS,
    }
}

fn join_peer_url(peer_url: &str, path: &str) -> String {
    format!("{}{}", peer_url.trim().trim_end_matches('/'), path)
}

fn map_transport_error(slot_id: &str, err: reqwest::Error) -> DriverError {
    if err.is_timeout() {
        DriverError::Timeout(format!(
            "reasoning peer slot '{slot_id}' request timed out: {err}"
        ))
    } else if err.is_connect() {
        DriverError::Spawn(format!(
            "reasoning peer slot '{slot_id}' is unreachable: {err}"
        ))
    } else {
        DriverError::Spawn(format!(
            "reasoning peer slot '{slot_id}' transport failed: {err}"
        ))
    }
}

fn parse_retry_after_ms(headers: &reqwest::header::HeaderMap) -> Option<u64> {
    let raw = headers.get("retry-after")?.to_str().ok()?.trim();
    if raw.is_empty() {
        return None;
    }
    if let Ok(secs) = raw.parse::<u64>() {
        return Some(secs.saturating_mul(1_000));
    }
    raw.parse::<f64>()
        .ok()
        .filter(|secs| secs.is_finite() && *secs >= 0.0)
        .map(|secs| (secs * 1_000.0) as u64)
}

fn truncate_body(body: &str) -> String {
    let collapsed: String = body.split_whitespace().collect::<Vec<_>>().join(" ");
    let mut out: String = collapsed.chars().take(BODY_SNIPPET_CHARS).collect();
    if collapsed.chars().count() > BODY_SNIPPET_CHARS {
        out.push_str("...");
    }
    out
}

async fn run_remote_mcp_poll_loop(
    client: reqwest::Client,
    peer_url: String,
    mut peer_key: String,
    ssh_tokens: Option<Arc<SshTokenManager>>,
    rpc_id: String,
    bridge: PeerMcpBridgeCallback,
) {
    let poll_url = format!(
        "{}?rpc_id={}&wait_ms={}",
        join_peer_url(&peer_url, REASONING_MCP_POLL_PATH),
        rpc_id,
        MCP_POLL_WAIT_MS
    );
    let reply_url = join_peer_url(&peer_url, REASONING_MCP_REPLY_PATH);
    loop {
        if let Some(mgr) = &ssh_tokens
            && mgr.uses_ssh_by_default()
            && let Ok(tok) = mgr.get_token(&client).await
        {
            peer_key = tok;
        }
        let mut poll_req = client
            .get(&poll_url)
            .timeout(Duration::from_millis(MCP_POLL_WAIT_MS + 2_000));
        if !peer_key.is_empty() {
            poll_req = poll_req.bearer_auth(&peer_key);
        }
        let resp = match poll_req.send().await {
            Ok(resp) => resp,
            Err(_) => {
                tokio::time::sleep(Duration::from_millis(MCP_POLL_IDLE_SLEEP_MS)).await;
                continue;
            }
        };
        let status = resp.status();
        if status.as_u16() == 401
            && let Some(mgr) = &ssh_tokens
            && let Ok(refreshed) = mgr.refresh_via_ssh(&client).await
        {
            peer_key = refreshed;
            continue;
        }
        if status.as_u16() == 401 || status.as_u16() == 403 {
            return;
        }
        if status.as_u16() == 204 {
            continue;
        }
        if !status.is_success() {
            tokio::time::sleep(Duration::from_millis(MCP_POLL_IDLE_SLEEP_MS * 2)).await;
            continue;
        }
        let body = match resp.text().await {
            Ok(text) => text,
            Err(_) => continue,
        };
        let Some(call) = parse_polled_mcp_call(&body) else {
            tokio::time::sleep(Duration::from_millis(MCP_POLL_IDLE_SLEEP_MS)).await;
            continue;
        };
        let (status_code, response) = (bridge)(call.token.clone(), call.body.clone()).await;
        let payload = json!({
            "callId": call.call_id,
            "rpcId": call.rpc_id,
            "status": status_code,
            "response": response,
        });
        for attempt in 0..MCP_REPLY_ATTEMPTS {
            let mut reply_req = client
                .post(&reply_url)
                .timeout(Duration::from_secs(5))
                .json(&payload);
            if !peer_key.is_empty() {
                reply_req = reply_req.bearer_auth(&peer_key);
            }
            match reply_req.send().await {
                Ok(resp) if resp.status().is_success() => break,
                _ if attempt + 1 < MCP_REPLY_ATTEMPTS => {
                    tokio::time::sleep(Duration::from_millis(MCP_POLL_IDLE_SLEEP_MS)).await;
                }
                _ => break,
            }
        }
    }
}

fn parse_polled_mcp_call(body: &str) -> Option<PendingRemoteMcpCall> {
    let trimmed = body.trim();
    if trimmed.is_empty() {
        return None;
    }
    let value: Value = serde_json::from_str(trimmed).ok()?;
    let Value::Object(map) = &value else {
        return None;
    };
    if let Some(call) = map.get("call") {
        if call.is_null() {
            return None;
        }
        return serde_json::from_value::<PendingRemoteMcpCall>(call.clone()).ok();
    }
    serde_json::from_value::<PendingRemoteMcpCall>(value).ok()
}

#[async_trait]
impl ReasoningDriver for PeerReasoningDriver {
    fn kind(&self) -> UpstreamKind {
        self.inner.slot_spec.upstream_kind()
    }

    fn display_name(&self) -> &'static str {
        match &self.inner.mode {
            PeerDriverMode::Remote { .. } => "remote-peer",
            PeerDriverMode::Registered { .. } => "registered-peer",
        }
    }

    fn capabilities(&self) -> CapabilitySnapshot {
        self.inner
            .capabilities
            .lock()
            .map(|guard| guard.clone())
            .unwrap_or_else(|_| CapabilitySnapshot::from_overrides(&[]))
    }

    fn set_capabilities(&self, snapshot: CapabilitySnapshot) {
        if let Ok(mut guard) = self.inner.capabilities.lock() {
            *guard = snapshot;
        }
    }

    async fn list_models(&self) -> Result<Vec<ModelEntry>, DriverError> {
        let configured = self.configured_models();
        match &self.inner.mode {
            PeerDriverMode::Registered { registry } => {
                let slot_id = self.inner.slot_id();
                if let Some(models) = registry.worker_models(slot_id)
                    && !models.is_empty()
                {
                    return Ok(models);
                }
                if !configured.is_empty() {
                    return Ok(configured);
                }
                Err(DriverError::Spawn(format!(
                    "registered reasoning slot '{slot_id}' has no online worker and no configured models"
                )))
            }
            PeerDriverMode::Remote { .. } => {
                let probe = self
                    .inner
                    .call_rpc_with_timeout(
                        ReasoningRpcRequest::ListModels,
                        Duration::from_millis(REMOTE_LIST_MODELS_TIMEOUT_MS),
                    )
                    .await;
                let outcome = match probe {
                    Ok(ReasoningRpcResult::Models { models }) => Ok(models),
                    Ok(other) => Err(DriverError::Rpc(format!(
                        "reasoning peer slot '{}' returned unexpected list_models payload: {}",
                        self.inner.slot_id(),
                        result_kind_name(&other)
                    ))),
                    Err(err) => Err(err),
                };
                match outcome {
                    Ok(models) => Ok(models),
                    Err(_) if !configured.is_empty() => Ok(configured),
                    Err(err) => Err(err),
                }
            }
        }
    }

    async fn query_quota(&self) -> Result<Value, DriverError> {
        match self.inner.call_rpc(ReasoningRpcRequest::QueryQuota).await? {
            ReasoningRpcResult::Quota { quota } => Ok(quota),
            other => Err(unexpected_result(
                self.inner.slot_id(),
                "query_quota",
                &other,
            )),
        }
    }

    async fn new_session(&self, opts: SessionOpenOptions) -> Result<OpenedSession, DriverError> {
        let request = ReasoningRpcRequest::NewSession {
            mcp_servers: opts.mcp_servers,
            extra: opts.extra,
            timeout_ms: opts.timeout_ms,
        };
        match self.inner.call_rpc(request).await? {
            ReasoningRpcResult::Opened { session_id, models } => {
                Ok(OpenedSession { session_id, models })
            }
            other => Err(unexpected_result(
                self.inner.slot_id(),
                "new_session",
                &other,
            )),
        }
    }

    async fn load_session(
        &self,
        session_id: &str,
        opts: SessionOpenOptions,
    ) -> Result<OpenedSession, DriverError> {
        let request = ReasoningRpcRequest::LoadSession {
            session_id: session_id.to_string(),
            mcp_servers: opts.mcp_servers,
            extra: opts.extra,
            timeout_ms: opts.timeout_ms,
        };
        match self.inner.call_rpc(request).await? {
            ReasoningRpcResult::Opened { session_id, models } => {
                Ok(OpenedSession { session_id, models })
            }
            other => Err(unexpected_result(
                self.inner.slot_id(),
                "load_session",
                &other,
            )),
        }
    }

    async fn set_model(&self, session_id: &str, model_id: &str) -> Result<(), DriverError> {
        let request = ReasoningRpcRequest::SetModel {
            session_id: session_id.to_string(),
            model_id: model_id.to_string(),
        };
        match self.inner.call_rpc(request).await? {
            ReasoningRpcResult::Ack => Ok(()),
            other => Err(unexpected_result(self.inner.slot_id(), "set_model", &other)),
        }
    }

    async fn prompt(
        &self,
        session_id: &str,
        blocks: Vec<PromptBlock>,
        timeout_ms: u64,
        on_update: UpdateCallback,
    ) -> Result<PromptOutcome, DriverError> {
        let request = ReasoningRpcRequest::Prompt {
            session_id: session_id.to_string(),
            blocks,
            timeout_ms,
        };
        match self.inner.call_rpc(request).await? {
            ReasoningRpcResult::PromptDone {
                updates,
                response,
                stop_reason,
                usage,
                image_direct_supported,
            } => {
                for update in updates {
                    on_update(update);
                }
                Ok(PromptOutcome {
                    response,
                    stop_reason,
                    usage,
                    image_direct_supported,
                })
            }
            other => Err(unexpected_result(self.inner.slot_id(), "prompt", &other)),
        }
    }

    fn cancel(&self, session_id: &str) {
        let inner = Arc::clone(&self.inner);
        let session_id = session_id.to_string();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                let request = ReasoningRpcRequest::Cancel { session_id };
                let _ = inner.call_rpc(request).await;
            });
        }
    }

    async fn close_session(&self, session_id: &str, timeout_ms: u64) {
        let request = ReasoningRpcRequest::CloseSession {
            session_id: session_id.to_string(),
            timeout_ms,
        };
        let _ = self.inner.call_rpc(request).await;
    }

    async fn shutdown(&self) {}
}

fn unexpected_result(slot_id: &str, operation: &str, result: &ReasoningRpcResult) -> DriverError {
    DriverError::Rpc(format!(
        "reasoning peer slot '{slot_id}' returned unexpected {operation} result: {}",
        result_kind_name(result)
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    fn quota_result() -> ReasoningRpcResult {
        ReasoningRpcResult::Quota {
            quota: json!({ "used": 1 }),
        }
    }

    async fn wait_until_task_queued(registry: &ReasoningFabricRegistry, slot: &str) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        loop {
            let queued = registry
                .lock_state()
                .tasks
                .values()
                .any(|entry| entry.slot_id == slot && entry.claimed_by.is_none());
            if queued {
                return;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for task to be queued"
            );
            tokio::task::yield_now().await;
        }
    }

    #[tokio::test]
    async fn reconnect_worker_fails_superseded_inflight_task_immediately() {
        let registry = ReasoningFabricRegistry::with_lease_ms(60_000);
        registry
            .register_worker("slot-a", "w1", "acp", Vec::new())
            .expect("w1 registers");
        let dispatch = {
            let registry = registry.clone();
            tokio::spawn(async move {
                registry
                    .dispatch_registered_rpc(
                        "slot-a",
                        ReasoningRpcRequest::QueryQuota,
                        Duration::from_secs(30),
                    )
                    .await
            })
        };
        let claimed = registry
            .poll_next_task("slot-a", "w1", Duration::from_millis(500))
            .await
            .expect("w1 poll succeeds")
            .expect("w1 claims inflight task");
        assert_eq!(claimed.slot_id, "slot-a");

        let started = Instant::now();
        registry
            .register_worker("slot-a", "w2", "acp", Vec::new())
            .expect("w2 registers");
        let outcome = tokio::time::timeout(Duration::from_millis(500), dispatch)
            .await
            .expect("superseded inflight task must fail fast")
            .expect("dispatch task joins");
        assert!(
            started.elapsed() < Duration::from_millis(500),
            "superseded task failure must be immediate"
        );
        match outcome {
            Err(DriverError::Rpc(message)) => {
                assert!(
                    message.contains("reconnected"),
                    "expected reconnect message, got: {message}"
                );
                assert!(
                    message.contains("'w1'") && message.contains("'w2'"),
                    "expected both worker ids in message, got: {message}"
                );
            }
            other => panic!("expected DriverError::Rpc reconnect failure, got: {other:?}"),
        }
        assert!(registry.lock_state().tasks.is_empty());
        assert!(
            registry
                .poll_next_task("slot-a", "w1", Duration::from_millis(50))
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn same_worker_reregister_keeps_inflight_task_alive() {
        let registry = ReasoningFabricRegistry::with_lease_ms(60_000);
        let first = registry
            .register_worker("slot-a", "w1", "acp", Vec::new())
            .expect("w1 registers");
        let mut dispatch = {
            let registry = registry.clone();
            tokio::spawn(async move {
                registry
                    .dispatch_registered_rpc(
                        "slot-a",
                        ReasoningRpcRequest::QueryQuota,
                        Duration::from_secs(30),
                    )
                    .await
            })
        };
        let claimed = registry
            .poll_next_task("slot-a", "w1", Duration::from_millis(500))
            .await
            .expect("w1 poll succeeds")
            .expect("w1 claims inflight task");

        let renewed = registry
            .register_worker("slot-a", "w1", "acp", Vec::new())
            .expect("w1 heartbeats");
        assert_eq!(renewed.registered_at_ms, first.registered_at_ms);
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut dispatch)
                .await
                .is_err(),
            "same-worker heartbeat must not fail the inflight task"
        );
        registry
            .complete_task(&claimed.task_id, "w1", quota_result())
            .expect("w1 completes task");
        let outcome = dispatch.await.expect("dispatch task joins");
        match outcome {
            Ok(ReasoningRpcResult::Quota { quota }) => assert_eq!(quota["used"], json!(1)),
            other => panic!("expected quota result, got: {other:?}"),
        }
    }

    #[tokio::test]
    async fn reconnected_worker_claims_tasks_queued_before_reconnect() {
        let registry = ReasoningFabricRegistry::with_lease_ms(60_000);
        registry
            .register_worker("slot-a", "w1", "acp", Vec::new())
            .expect("w1 registers");
        let dispatch = {
            let registry = registry.clone();
            tokio::spawn(async move {
                registry
                    .dispatch_registered_rpc(
                        "slot-a",
                        ReasoningRpcRequest::QueryQuota,
                        Duration::from_secs(30),
                    )
                    .await
            })
        };
        wait_until_task_queued(&registry, "slot-a").await;
        registry
            .register_worker("slot-a", "w2", "acp", Vec::new())
            .expect("w2 registers");
        {
            let state = registry.lock_state();
            assert_eq!(state.tasks.len(), 1);
            assert!(state.tasks.values().all(|entry| entry.claimed_by.is_none()));
        }
        let claimed = registry
            .poll_next_task("slot-a", "w2", Duration::from_millis(500))
            .await
            .expect("w2 poll succeeds")
            .expect("w2 claims queued task");
        assert_eq!(claimed.slot_id, "slot-a");
        registry
            .complete_task(&claimed.task_id, "w2", quota_result())
            .expect("w2 completes task");
        let outcome = dispatch.await.expect("dispatch task joins");
        match outcome {
            Ok(ReasoningRpcResult::Quota { quota }) => assert_eq!(quota["used"], json!(1)),
            other => panic!("expected quota result, got: {other:?}"),
        }
    }
}
