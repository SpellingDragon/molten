use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use hmac::{Hmac, Mac};
use http::StatusCode;
use molten_core::anchors::async_tool_args;
use molten_core::context_store::ContextStore;
use molten_core::history::text_fp;
use molten_core::planes::{
    ExecutionPlaneSpec, inject_plane_arguments, is_molten_control_tool, local_mcp_server_name,
    planes_fingerprint, strip_plane_keys_from_schema,
};
use molten_core::session::BranchBook;
use molten_core::spill::{FormattedToolOutput, cap_json_string, format_tool_output};
use molten_core::store::{RequestLogger, now_ms};
use molten_core::tasks::TaskLedger;
use molten_core::vault::SessionVaultStore;
use rand::RngCore;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::Sha256;
use tokio::sync::{Notify, oneshot};

use crate::interceptor::{InterceptDecision, InterceptorChain, SyscallContext, ToolResultMutation};
use crate::tools::{
    CONTEXT_BLOCK_TOOL_NAME, CP_TOOL_NAME, ControlPlaneSnapshot, RUNTIME_TOOL_NAME,
    TASK_RESULT_TOOL_NAME, mcp_tools_for,
};

type HmacSha256 = Hmac<Sha256>;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct McpServerSpec {
    pub name: String,
    pub command: String,
    pub args: Vec<String>,
    #[serde(default)]
    pub env: Vec<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RuntimeSlot {
    pub environment: String,
    pub memory: String,
    pub rid: String,
    #[serde(rename = "extractedAt")]
    pub extracted_at: i64,
}

#[derive(Debug, Clone)]
pub struct McpCallResponse {
    pub content: Vec<Value>,
    pub is_error: bool,
}

#[derive(Debug, Clone)]
struct CallOrigin {
    session_id: String,
    plane_id: Option<String>,
}

pub struct ParkedMcpCall {
    pub openai_id: String,
    pub mcp_request_id: Option<String>,
    pub name: String,
    pub args: Value,
    origin: Option<CallOrigin>,
    cancelled: AtomicBool,
    tx: Mutex<Option<oneshot::Sender<McpCallResponse>>>,
}

impl std::fmt::Debug for ParkedMcpCall {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ParkedMcpCall")
            .field("openai_id", &self.openai_id)
            .field("mcp_request_id", &self.mcp_request_id)
            .field("name", &self.name)
            .field("cancelled", &self.is_cancelled())
            .finish()
    }
}

impl ParkedMcpCall {
    pub fn new(
        mcp_request_id: Option<String>,
        name: String,
        args: Value,
    ) -> (Arc<Self>, oneshot::Receiver<McpCallResponse>) {
        Self::build(mcp_request_id, name, args, None)
    }

    fn new_routed(
        mcp_request_id: Option<String>,
        name: String,
        args: Value,
        session_id: &str,
        plane_id: Option<String>,
    ) -> (Arc<Self>, oneshot::Receiver<McpCallResponse>) {
        let origin = CallOrigin {
            session_id: session_id.to_string(),
            plane_id,
        };
        Self::build(mcp_request_id, name, args, Some(origin))
    }

    fn build(
        mcp_request_id: Option<String>,
        name: String,
        args: Value,
        origin: Option<CallOrigin>,
    ) -> (Arc<Self>, oneshot::Receiver<McpCallResponse>) {
        let mut id_bytes = [0u8; 8];
        rand::thread_rng().fill_bytes(&mut id_bytes);
        let openai_id = format!("call_{}", hex::encode(id_bytes));
        let (tx, rx) = oneshot::channel();
        let call = Arc::new(Self {
            openai_id,
            mcp_request_id,
            name,
            args,
            origin,
            cancelled: AtomicBool::new(false),
            tx: Mutex::new(Some(tx)),
        });
        (call, rx)
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    pub fn mark_cancelled(&self) {
        self.cancelled.store(true, Ordering::Release);
    }

    pub fn is_live(&self) -> bool {
        !self.is_cancelled() && self.tx.lock().map(|g| g.is_some()).unwrap_or(false)
    }

    fn send(&self, resp: McpCallResponse) -> bool {
        let Ok(mut guard) = self.tx.lock() else {
            return false;
        };
        if let Some(tx) = guard.take() {
            tx.send(resp).is_ok()
        } else {
            false
        }
    }
}

pub enum TurnEnqueueResult {
    Accepted { round: usize },
    Rejected { message: String },
}

pub trait TurnPoolHooks: Send + Sync {
    fn is_session_busy(&self, session_id: &str) -> bool;
    fn has_active_turn(&self, session_id: &str) -> bool;
    fn active_waiting_sessions(&self, candidates: &[String]) -> Vec<String>;
    fn enqueue_tool_call(&self, session_id: &str, call: Arc<ParkedMcpCall>) -> TurnEnqueueResult;
    fn cancel_tool_call(&self, session_id: &str, mcp_request_id: &str) -> bool;
    fn on_call_disconnected(&self, session_id: &str, call: &Arc<ParkedMcpCall>);
    fn close_driver_session(&self, session_id: String);
}

#[derive(Debug, Clone)]
pub struct PoolHandle {
    pub key: String,
    pub kind: String,
    pub server_name: String,
    pub token: String,
    pub generation: u64,
}

#[derive(Debug, Clone)]
struct PoolEntry {
    key: String,
    kind: String,
    server_name: String,
    token: String,
    generation: u64,
    seed_tools: Vec<Value>,
    seed_fp: String,
    tools: Vec<Value>,
    tools_fp: String,
    held_fp: Option<String>,
    callback: Option<String>,
    sessions: HashSet<String>,
    pending_attaches: usize,
    plane: Option<ExecutionPlaneSpec>,
}

#[derive(Debug, Clone)]
struct CompactionPolicy {
    max_reads: usize,
    reads: usize,
}

struct PoolState {
    live_sessions: HashSet<String>,
    pools_by_token: HashMap<String, PoolEntry>,
    backend_by_token: HashMap<String, String>,
    generation_by_key: HashMap<String, u64>,
    token_by_session: HashMap<String, String>,
    tools_by_session: HashMap<String, Vec<Value>>,
    tools_fp_by_session: HashMap<String, String>,
    control_by_session: HashMap<String, ControlPlaneSnapshot>,
    runtime_by_session: HashMap<String, RuntimeSlot>,
    compaction_by_session: HashMap<String, CompactionPolicy>,
    session_last_active: HashMap<String, i64>,
    planes_by_session: HashMap<String, Vec<ExecutionPlaneSpec>>,
    plane_tokens_by_session: HashMap<String, Vec<String>>,
    live_planes_fp_by_session: HashMap<String, String>,
    last_activity_seq: i64,
    per_session_seq: u64,
}

impl PoolState {
    fn new() -> Self {
        Self {
            live_sessions: HashSet::new(),
            pools_by_token: HashMap::new(),
            backend_by_token: HashMap::new(),
            generation_by_key: HashMap::new(),
            token_by_session: HashMap::new(),
            tools_by_session: HashMap::new(),
            tools_fp_by_session: HashMap::new(),
            control_by_session: HashMap::new(),
            runtime_by_session: HashMap::new(),
            compaction_by_session: HashMap::new(),
            session_last_active: HashMap::new(),
            planes_by_session: HashMap::new(),
            plane_tokens_by_session: HashMap::new(),
            live_planes_fp_by_session: HashMap::new(),
            last_activity_seq: 0,
            per_session_seq: 0,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct McpReadyGateStats {
    pub enabled: bool,
    pub wait_ms: u64,
    pub retries: usize,
    pub waiting: usize,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct McpPoolHealthStats {
    pub live: Vec<String>,
    pub live_count: usize,
    pub mcp_active_callbacks: usize,
    pub mcp_pools: usize,
    pub mcp_sessions: usize,
    pub mcp_compaction_tokens: usize,
    pub max_live_mcp_sessions: usize,
    pub mcp_ready_gate: McpReadyGateStats,
}

pub struct McpPoolManagerConfig {
    pub dir: PathBuf,
    pub exe_path: PathBuf,
    pub max_live_mcp_sessions: usize,
    pub mcp_ready_wait_ms: u64,
    pub mcp_ready_retries: usize,
    pub mcp_shutdown_timeout_ms: u64,
    pub mcp_notify_timeout_ms: u64,
    pub compaction_max_block_reads: usize,
    pub safe_shutdown: bool,
}

pub struct McpPoolManager {
    cfg: McpPoolManagerConfig,
    secret: [u8; 32],
    port: AtomicU64,
    safe_shutdown: AtomicBool,
    waiting_ready_count: AtomicU64,
    ready_notify: Notify,
    http_client: reqwest::Client,
    logger: Arc<RequestLogger>,
    task_ledger: Arc<TaskLedger>,
    context_store: Arc<ContextStore>,
    book: Arc<BranchBook>,
    hooks: Mutex<Option<Arc<dyn TurnPoolHooks>>>,
    interceptors: Mutex<Option<Arc<InterceptorChain>>>,
    vault: Mutex<Option<Arc<SessionVaultStore>>>,
    execution_fabric: Mutex<Option<Arc<crate::fabric::ExecutionFabricRegistry>>>,
    state: Mutex<PoolState>,
}

impl McpPoolManager {
    pub fn new(
        cfg: McpPoolManagerConfig,
        logger: Arc<RequestLogger>,
        task_ledger: Arc<TaskLedger>,
        context_store: Arc<ContextStore>,
        book: Arc<BranchBook>,
    ) -> Arc<Self> {
        let mut secret = [0u8; 32];
        rand::thread_rng().fill_bytes(&mut secret);
        let safe_shut = cfg.safe_shutdown;
        Arc::new(Self {
            cfg,
            secret,
            port: AtomicU64::new(0),
            safe_shutdown: AtomicBool::new(safe_shut),
            waiting_ready_count: AtomicU64::new(0),
            ready_notify: Notify::new(),
            http_client: reqwest::Client::builder()
                .no_proxy()
                .build()
                .unwrap_or_else(|_| reqwest::Client::new()),
            logger,
            task_ledger,
            context_store,
            book,
            hooks: Mutex::new(None),
            interceptors: Mutex::new(None),
            vault: Mutex::new(None),
            execution_fabric: Mutex::new(None),
            state: Mutex::new(PoolState::new()),
        })
    }

    pub fn set_port(&self, port: u16) {
        self.port.store(port as u64, Ordering::Release);
    }

    pub fn port(&self) -> u16 {
        self.port.load(Ordering::Acquire) as u16
    }

    pub fn set_safe_shutdown(&self, val: bool) {
        self.safe_shutdown.store(val, Ordering::Release);
    }

    pub fn is_safe_shutdown(&self) -> bool {
        self.safe_shutdown.load(Ordering::Acquire)
    }

    pub fn set_hooks(&self, hooks: Arc<dyn TurnPoolHooks>) {
        if let Ok(mut guard) = self.hooks.lock() {
            *guard = Some(hooks);
        }
    }

    fn hooks(&self) -> Option<Arc<dyn TurnPoolHooks>> {
        self.hooks.lock().ok().and_then(|g| g.clone())
    }

    pub fn set_interceptor_chain(&self, chain: Arc<InterceptorChain>) {
        if let Ok(mut guard) = self.interceptors.lock() {
            *guard = Some(chain);
        }
    }

    pub fn set_vault_store(&self, vault: Arc<SessionVaultStore>) {
        if let Ok(mut guard) = self.vault.lock() {
            *guard = Some(vault);
        }
    }

    fn interceptor_chain(&self) -> Option<Arc<InterceptorChain>> {
        self.interceptors.lock().ok().and_then(|g| g.clone())
    }

    fn vault_store(&self) -> Option<Arc<SessionVaultStore>> {
        self.vault.lock().ok().and_then(|g| g.clone())
    }

    pub fn set_execution_fabric(&self, fabric: Arc<crate::fabric::ExecutionFabricRegistry>) {
        if let Ok(mut guard) = self.execution_fabric.lock() {
            *guard = Some(fabric);
        }
    }

    pub fn execution_fabric(&self) -> Option<Arc<crate::fabric::ExecutionFabricRegistry>> {
        self.execution_fabric.lock().ok().and_then(|g| g.clone())
    }

    fn fuse_plane_fabric_tools(
        &self,
        base_tools: &[Value],
        plane: Option<&ExecutionPlaneSpec>,
    ) -> Vec<Value> {
        let Some(spec) = plane else {
            return base_tools.to_vec();
        };
        let Some(fabric) = self.execution_fabric() else {
            return base_tools.to_vec();
        };
        let fabric_tools = fabric.plane_tools(&spec.id);
        let mut tools = base_tools.to_vec();
        if fabric_tools.is_empty() {
            return tools;
        }
        let mut existing: HashSet<String> = tools
            .iter()
            .filter_map(|tool| {
                tool.get("name")
                    .and_then(Value::as_str)
                    .map(ToOwned::to_owned)
            })
            .collect();
        for tool in fabric_tools {
            let Some(name) = tool.get("name").and_then(Value::as_str) else {
                continue;
            };
            if existing.contains(name) {
                continue;
            }
            let mut fused = tool.clone();
            if let Some(schema) = tool.get("inputSchema")
                && let Some(object) = fused.as_object_mut()
            {
                object.insert(
                    "inputSchema".to_string(),
                    strip_plane_keys_from_schema(name, schema, spec),
                );
            }
            existing.insert(name.to_string());
            tools.push(fused);
        }
        tools
    }

    fn pool_token_for(&self, key: &str, generation: u64) -> String {
        let mut mac = HmacSha256::new_from_slice(&self.secret).expect("HMAC accepts 32-byte key");
        let input = if generation > 0 {
            format!("{key}#{generation}")
        } else {
            key.to_string()
        };
        mac.update(input.as_bytes());
        let hex_str = hex::encode(mac.finalize().into_bytes());
        hex_str[..32].to_string()
    }

    fn pool_server_name(kind: &str, tools: &[Value]) -> &'static str {
        if kind == "compaction" {
            "local_mcp_ro"
        } else if tools.is_empty() {
            "local_mcp_empty"
        } else {
            "local_mcp"
        }
    }

    fn compute_pool_tools(
        st: &PoolState,
        pool: &PoolEntry,
        preferred_sid: Option<&str>,
    ) -> Vec<Value> {
        if pool.sessions.is_empty() {
            return pool.seed_tools.clone();
        }
        if pool.sessions.len() == 1 {
            let only_sid = pool.sessions.iter().next().unwrap();
            return st
                .tools_by_session
                .get(only_sid)
                .cloned()
                .unwrap_or_else(|| pool.seed_tools.clone());
        }
        let mut shared_fp: Option<&str> = None;
        let mut all_same = true;
        for sid in &pool.sessions {
            let Some(fp) = st.tools_fp_by_session.get(sid).map(String::as_str) else {
                all_same = false;
                break;
            };
            match shared_fp {
                None => shared_fp = Some(fp),
                Some(prev) if prev != fp => {
                    all_same = false;
                    break;
                }
                _ => {}
            }
        }
        if all_same {
            let sid = preferred_sid
                .filter(|s| pool.sessions.contains(*s))
                .unwrap_or_else(|| pool.sessions.iter().next().unwrap().as_str());
            return st
                .tools_by_session
                .get(sid)
                .cloned()
                .unwrap_or_else(|| pool.seed_tools.clone());
        }
        let mut order = Vec::new();
        let mut by_name: HashMap<String, Value> = HashMap::new();
        for sid in &pool.sessions {
            if Some(sid.as_str()) == preferred_sid {
                continue;
            }
            if let Some(list) = st.tools_by_session.get(sid) {
                for t in list {
                    if let Some(n) = t.get("name").and_then(Value::as_str) {
                        if !by_name.contains_key(n) {
                            order.push(n.to_string());
                        }
                        by_name.insert(n.to_string(), t.clone());
                    }
                }
            }
        }
        if let Some(pref) = preferred_sid
            && pool.sessions.contains(pref)
            && let Some(list) = st.tools_by_session.get(pref)
        {
            for t in list {
                if let Some(n) = t.get("name").and_then(Value::as_str) {
                    if !by_name.contains_key(n) {
                        order.push(n.to_string());
                    }
                    by_name.insert(n.to_string(), t.clone());
                }
            }
        }
        order
            .into_iter()
            .filter_map(|n| by_name.remove(&n))
            .collect()
    }

    fn refresh_pool_tools(st: &mut PoolState, token: &str, preferred_sid: Option<&str>) -> String {
        let Some(pool_snapshot) = st.pools_by_token.get(token).cloned() else {
            return String::new();
        };
        let tools = Self::compute_pool_tools(st, &pool_snapshot, preferred_sid);
        let fp = text_fp(&serde_json::to_string(&tools).unwrap_or_default());
        if let Some(pool) = st.pools_by_token.get_mut(token) {
            pool.tools = tools;
            pool.tools_fp = fp.clone();
        }
        fp
    }

    pub fn acquire_mcp_pool(&self, kind: &str, tools: &[Value]) -> PoolHandle {
        self.acquire_mcp_pool_for_backend("default", false, kind, tools)
    }

    pub fn acquire_mcp_pool_for_backend(
        &self,
        backend_id: &str,
        per_session: bool,
        kind: &str,
        tools: &[Value],
    ) -> PoolHandle {
        self.acquire_pool(backend_id, per_session, kind, None, tools)
    }

    /// Acquire a loopback pool dedicated to one execution plane; its server name is
    /// `local_mcp_{plane_id}` and the plane spec is locked onto calls routed through it.
    pub fn acquire_plane_pool(
        &self,
        backend_id: &str,
        per_session: bool,
        plane: &ExecutionPlaneSpec,
        tools: &[Value],
    ) -> PoolHandle {
        self.acquire_pool(backend_id, per_session, "harness", Some(plane), tools)
    }

    fn acquire_pool(
        &self,
        backend_id: &str,
        per_session: bool,
        kind: &str,
        plane: Option<&ExecutionPlaneSpec>,
        tools: &[Value],
    ) -> PoolHandle {
        let seed_fp = text_fp(&serde_json::to_string(tools).unwrap_or_default());
        let server_name = match plane {
            Some(spec) => local_mcp_server_name(&spec.id),
            None => Self::pool_server_name(kind, tools).to_string(),
        };
        let plane_tag = plane
            .map(|spec| format!(":{}", planes_fingerprint(std::slice::from_ref(spec))))
            .unwrap_or_default();
        let mut st = self.state.lock().expect("pool mutex");
        let key = if per_session {
            st.per_session_seq += 1;
            let seq = st.per_session_seq;
            format!("{backend_id}:s{seq}:{kind}:{server_name}:{plane_tag}{seed_fp}")
        } else {
            format!("{backend_id}:{kind}:{server_name}:{plane_tag}{seed_fp}")
        };
        let generation = st.generation_by_key.get(&key).copied().unwrap_or(0);
        let token = self.pool_token_for(&key, generation);
        st.backend_by_token
            .insert(token.clone(), backend_id.to_string());

        let entry = st
            .pools_by_token
            .entry(token.clone())
            .or_insert_with(|| PoolEntry {
                key: key.clone(),
                kind: kind.to_string(),
                server_name: server_name.clone(),
                token: token.clone(),
                generation,
                seed_tools: tools.to_vec(),
                seed_fp: seed_fp.clone(),
                tools: tools.to_vec(),
                tools_fp: seed_fp.clone(),
                held_fp: None,
                callback: None,
                sessions: HashSet::new(),
                pending_attaches: 0,
                plane: plane.cloned(),
            });
        if entry.sessions.is_empty() && entry.pending_attaches == 0 {
            entry.seed_tools = tools.to_vec();
            entry.seed_fp = seed_fp.clone();
            entry.tools = tools.to_vec();
            entry.tools_fp = seed_fp;
        }
        entry.pending_attaches += 1;

        PoolHandle {
            key: entry.key.clone(),
            kind: entry.kind.clone(),
            server_name: entry.server_name.clone(),
            token: entry.token.clone(),
            generation: entry.generation,
        }
    }

    fn spawn_shutdown_callback(&self, token: String, callback: String) {
        if !self.is_safe_shutdown() || token.is_empty() || callback.is_empty() {
            return;
        }
        let shutdown_url = if let Some(idx) = callback.rfind('/') {
            format!("{}/shutdown", &callback[..idx])
        } else {
            return;
        };
        let client = self.http_client.clone();
        let timeout_ms = self.cfg.mcp_shutdown_timeout_ms;
        tokio::spawn(async move {
            let _ = client
                .post(shutdown_url)
                .header("x-bridge-mcp-token", token)
                .timeout(Duration::from_millis(timeout_ms))
                .send()
                .await;
        });
    }

    fn teardown_idle_pool_locked(&self, st: &mut PoolState, token: &str) {
        let Some(pool) = st.pools_by_token.get_mut(token) else {
            return;
        };
        if !pool.sessions.is_empty() || pool.pending_attaches > 0 {
            return;
        }
        let callback = pool.callback.take();
        let key = pool.key.clone();
        let generation = pool.generation;
        st.pools_by_token.remove(token);
        st.backend_by_token.remove(token);
        if !key.is_empty() {
            st.generation_by_key.insert(key, generation + 1);
        }
        self.ready_notify.notify_waiters();
        if let Some(cb) = callback
            && self.is_safe_shutdown()
        {
            self.spawn_shutdown_callback(token.to_string(), cb);
        }
    }

    pub fn release_pending_attach(&self, token: &str) {
        let mut st = self.state.lock().expect("pool mutex");
        let should_teardown = if let Some(pool) = st.pools_by_token.get_mut(token) {
            pool.pending_attaches = pool.pending_attaches.saturating_sub(1);
            pool.sessions.is_empty() && pool.pending_attaches == 0
        } else {
            false
        };
        if should_teardown {
            self.teardown_idle_pool_locked(&mut st, token);
        }
    }

    fn touch_activity_locked(st: &mut PoolState, session_id: &str) {
        if session_id.is_empty() {
            return;
        }
        let now = now_ms();
        st.last_activity_seq = if now > st.last_activity_seq {
            now
        } else {
            st.last_activity_seq + 1
        };
        st.session_last_active
            .insert(session_id.to_string(), st.last_activity_seq);
    }

    pub fn touch_session_activity(&self, session_id: &str) {
        if let Ok(mut st) = self.state.lock() {
            Self::touch_activity_locked(&mut st, session_id);
        }
    }

    pub fn mark_session_live(&self, session_id: &str) {
        if !session_id.is_empty()
            && let Ok(mut st) = self.state.lock()
        {
            st.live_sessions.insert(session_id.to_string());
        }
    }

    pub fn is_session_live(&self, session_id: &str) -> bool {
        self.state
            .lock()
            .map(|st| st.live_sessions.contains(session_id))
            .unwrap_or(false)
    }

    pub fn has_session_pool(&self, session_id: &str) -> bool {
        self.state
            .lock()
            .map(|st| st.token_by_session.contains_key(session_id))
            .unwrap_or(false)
    }

    pub fn get_session_pool_token(&self, session_id: &str) -> Option<String> {
        self.state
            .lock()
            .ok()
            .and_then(|st| st.token_by_session.get(session_id).cloned())
    }

    pub fn get_pool_held_fp(&self, token: &str) -> Option<String> {
        self.state
            .lock()
            .ok()
            .and_then(|st| st.pools_by_token.get(token).and_then(|p| p.held_fp.clone()))
    }

    pub fn get_pool_kind(&self, session_id: &str) -> Option<String> {
        let st = self.state.lock().ok()?;
        let tok = st.token_by_session.get(session_id)?;
        st.pools_by_token.get(tok).map(|p| p.kind.clone())
    }

    pub fn get_session_tools(&self, session_id: &str) -> Vec<Value> {
        self.state
            .lock()
            .ok()
            .and_then(|st| st.tools_by_session.get(session_id).cloned())
            .unwrap_or_default()
    }

    pub fn get_session_ids(&self) -> Vec<String> {
        self.state
            .lock()
            .map(|st| st.token_by_session.keys().cloned().collect())
            .unwrap_or_default()
    }

    pub fn set_runtime_context(&self, session_id: &str, slot: RuntimeSlot) {
        if !session_id.is_empty()
            && let Ok(mut st) = self.state.lock()
        {
            st.runtime_by_session.insert(session_id.to_string(), slot);
        }
    }

    fn detach_session_from_pool_locked(&self, st: &mut PoolState, session_id: &str, token: &str) {
        let idle = if let Some(pool) = st.pools_by_token.get_mut(token) {
            pool.sessions.remove(session_id);
            pool.sessions.is_empty() && pool.pending_attaches == 0
        } else {
            false
        };
        if idle {
            self.teardown_idle_pool_locked(st, token);
        } else {
            Self::refresh_pool_tools(st, token, None);
        }
    }

    fn record_session_binding_locked(
        st: &mut PoolState,
        session_id: &str,
        tools: &[Value],
        cp: Option<ControlPlaneSnapshot>,
        compaction_max_reads: Option<usize>,
        is_compaction_pool: bool,
        default_compaction_max_reads: usize,
    ) {
        let tools_fp = text_fp(&serde_json::to_string(tools).unwrap_or_default());
        st.tools_by_session
            .insert(session_id.to_string(), tools.to_vec());
        st.tools_fp_by_session
            .insert(session_id.to_string(), tools_fp);

        if let Some(cp_snap) = cp {
            st.control_by_session
                .insert(session_id.to_string(), cp_snap);
        } else {
            st.control_by_session.remove(session_id);
        }

        if let Some(max_r) = compaction_max_reads {
            st.compaction_by_session.insert(
                session_id.to_string(),
                CompactionPolicy {
                    max_reads: max_r,
                    reads: 0,
                },
            );
        } else if is_compaction_pool {
            st.compaction_by_session.insert(
                session_id.to_string(),
                CompactionPolicy {
                    max_reads: default_compaction_max_reads,
                    reads: 0,
                },
            );
        } else {
            st.compaction_by_session.remove(session_id);
        }
    }

    pub fn attach_session_mcp(
        &self,
        session_id: &str,
        pool_token: &str,
        tools: &[Value],
        cp: Option<ControlPlaneSnapshot>,
        compaction_max_reads: Option<usize>,
    ) -> String {
        let mut st = self.state.lock().expect("pool mutex");
        let mut prev_tokens = st
            .plane_tokens_by_session
            .remove(session_id)
            .unwrap_or_default();
        if let Some(prev_tok) = st.token_by_session.remove(session_id) {
            prev_tokens.push(prev_tok);
        }
        st.planes_by_session.remove(session_id);
        st.live_planes_fp_by_session.remove(session_id);
        let mut seen = HashSet::new();
        for prev_tok in prev_tokens {
            if prev_tok == pool_token || !seen.insert(prev_tok.clone()) {
                continue;
            }
            self.detach_session_from_pool_locked(&mut st, session_id, &prev_tok);
        }

        let is_compaction_pool = if let Some(pool) = st.pools_by_token.get_mut(pool_token) {
            pool.sessions.insert(session_id.to_string());
            pool.kind == "compaction"
        } else {
            false
        };

        st.token_by_session
            .insert(session_id.to_string(), pool_token.to_string());
        Self::record_session_binding_locked(
            &mut st,
            session_id,
            tools,
            cp,
            compaction_max_reads,
            is_compaction_pool,
            self.cfg.compaction_max_block_reads,
        );

        Self::touch_activity_locked(&mut st, session_id);
        Self::refresh_pool_tools(&mut st, pool_token, Some(session_id))
    }

    /// Bind (or rebind) a session to 1..N execution plane pools acquired through
    /// [`Self::acquire_plane_pool`]; returns the live plane-set fingerprint.
    pub fn bind_session_planes(
        &self,
        session_id: &str,
        handles: &[PoolHandle],
        tools: &[Value],
        cp: Option<ControlPlaneSnapshot>,
        compaction_max_reads: Option<usize>,
    ) -> String {
        let mut st = self.state.lock().expect("pool mutex");
        let mut next_tokens: Vec<String> = Vec::new();
        for handle in handles {
            if !next_tokens.contains(&handle.token) {
                next_tokens.push(handle.token.clone());
            }
        }
        let mut prev_tokens: Vec<String> = st
            .plane_tokens_by_session
            .remove(session_id)
            .unwrap_or_default();
        if let Some(tok) = st.token_by_session.remove(session_id) {
            prev_tokens.push(tok);
        }
        let mut seen = HashSet::new();
        for tok in prev_tokens {
            if !seen.insert(tok.clone()) || next_tokens.contains(&tok) {
                continue;
            }
            self.detach_session_from_pool_locked(&mut st, session_id, &tok);
        }

        let mut tokens: Vec<String> = Vec::new();
        let mut planes: Vec<ExecutionPlaneSpec> = Vec::new();
        let mut is_compaction_pool = false;
        for token in &next_tokens {
            let Some(pool) = st.pools_by_token.get_mut(token) else {
                continue;
            };
            pool.sessions.insert(session_id.to_string());
            if pool.kind == "compaction" {
                is_compaction_pool = true;
            }
            if let Some(plane) = pool.plane.clone()
                && !planes.iter().any(|seen| seen.id == plane.id)
            {
                planes.push(plane);
            }
            tokens.push(token.clone());
        }
        if tokens.is_empty() {
            st.planes_by_session.remove(session_id);
            st.live_planes_fp_by_session.remove(session_id);
            st.tools_by_session.remove(session_id);
            st.tools_fp_by_session.remove(session_id);
            st.control_by_session.remove(session_id);
            st.compaction_by_session.remove(session_id);
            return String::new();
        }

        st.token_by_session
            .insert(session_id.to_string(), tokens[0].clone());
        st.plane_tokens_by_session
            .insert(session_id.to_string(), tokens.clone());
        let fp = if planes.is_empty() {
            st.planes_by_session.remove(session_id);
            st.live_planes_fp_by_session.remove(session_id);
            String::new()
        } else {
            let fp = planes_fingerprint(&planes);
            st.planes_by_session.insert(session_id.to_string(), planes);
            st.live_planes_fp_by_session
                .insert(session_id.to_string(), fp.clone());
            fp
        };

        Self::record_session_binding_locked(
            &mut st,
            session_id,
            tools,
            cp,
            compaction_max_reads,
            is_compaction_pool,
            self.cfg.compaction_max_block_reads,
        );
        Self::touch_activity_locked(&mut st, session_id);
        for token in &tokens {
            Self::refresh_pool_tools(&mut st, token, Some(session_id));
        }
        fp
    }

    /// Refresh tools/control plane for every plane pool already bound to the session
    /// without detaching any of them; returns the primary pool's tools fingerprint.
    pub fn refresh_session_planes(
        &self,
        session_id: &str,
        tools: &[Value],
        cp: Option<ControlPlaneSnapshot>,
    ) -> String {
        let mut st = self.state.lock().expect("pool mutex");
        let tokens = st
            .plane_tokens_by_session
            .get(session_id)
            .cloned()
            .unwrap_or_default();
        if tokens.is_empty() {
            return String::new();
        }
        let is_compaction_pool = tokens.iter().any(|t| {
            st.pools_by_token
                .get(t)
                .is_some_and(|p| p.kind == "compaction")
        });
        Self::record_session_binding_locked(
            &mut st,
            session_id,
            tools,
            cp,
            None,
            is_compaction_pool,
            self.cfg.compaction_max_block_reads,
        );
        Self::touch_activity_locked(&mut st, session_id);
        let mut primary_fp = String::new();
        for (i, token) in tokens.iter().enumerate() {
            let fp = Self::refresh_pool_tools(&mut st, token, Some(session_id));
            if i == 0 {
                primary_fp = fp;
            }
        }
        primary_fp
    }

    pub fn live_planes_fp(&self, session_id: &str) -> Option<String> {
        self.state
            .lock()
            .ok()
            .and_then(|st| st.live_planes_fp_by_session.get(session_id).cloned())
    }

    pub fn session_planes(&self, session_id: &str) -> Vec<ExecutionPlaneSpec> {
        self.state
            .lock()
            .ok()
            .and_then(|st| st.planes_by_session.get(session_id).cloned())
            .unwrap_or_default()
    }

    pub fn get_session_pool_tokens(&self, session_id: &str) -> Vec<String> {
        let Ok(st) = self.state.lock() else {
            return Vec::new();
        };
        if let Some(tokens) = st.plane_tokens_by_session.get(session_id) {
            return tokens.clone();
        }
        st.token_by_session
            .get(session_id)
            .cloned()
            .into_iter()
            .collect()
    }

    pub fn bind_session_mcp(
        &self,
        session_id: &str,
        pool_token: &str,
        body: &Value,
        cp: ControlPlaneSnapshot,
    ) -> String {
        let tools = mcp_tools_for(body);
        self.attach_session_mcp(session_id, pool_token, &tools, Some(cp), None)
    }

    pub fn detach_session_mcp(&self, session_id: &str) {
        let mut st = self.state.lock().expect("pool mutex");
        st.live_sessions.remove(session_id);
        st.session_last_active.remove(session_id);
        st.tools_by_session.remove(session_id);
        st.tools_fp_by_session.remove(session_id);
        st.control_by_session.remove(session_id);
        st.runtime_by_session.remove(session_id);
        st.compaction_by_session.remove(session_id);
        st.planes_by_session.remove(session_id);
        st.live_planes_fp_by_session.remove(session_id);
        let mut tokens = st
            .plane_tokens_by_session
            .remove(session_id)
            .unwrap_or_default();
        if let Some(tok) = st.token_by_session.remove(session_id) {
            tokens.push(tok);
        }
        let mut seen = HashSet::new();
        for tok in tokens {
            if seen.insert(tok.clone()) {
                self.detach_session_from_pool_locked(&mut st, session_id, &tok);
            }
        }
    }

    pub fn release_live_session(&self, session_id: &str, reason: &str) {
        if session_id.is_empty() {
            return;
        }
        self.detach_session_mcp(session_id);
        if let Some(vault) = self.vault_store() {
            vault.clear_session(session_id);
        }
        if let Some(hooks) = self.hooks() {
            hooks.close_driver_session(session_id.to_string());
        }
        let (callbacks, live) = self
            .state
            .lock()
            .map(|st| {
                let cbs = st
                    .pools_by_token
                    .values()
                    .filter(|p| p.callback.is_some())
                    .count();
                (cbs, st.live_sessions.len())
            })
            .unwrap_or((0, 0));
        self.logger.record(json!({
            "rid": "-",
            "how": "mcp_session_evicted",
            "reason": reason,
            "status": 0,
            "session": session_id,
            "mcp_callbacks": callbacks,
            "live": live,
        }));
    }

    pub fn evict_idle_mcp_sessions(&self) {
        let max_live = self.cfg.max_live_mcp_sessions;
        if !self.is_safe_shutdown() || max_live == 0 {
            return;
        }
        let Some(hooks) = self.hooks() else {
            return;
        };
        let book_entries = self.book.all();
        let book_map: HashMap<String, _> = book_entries
            .into_iter()
            .map(|b| (b.session_id.clone(), b))
            .collect();

        let candidates: Vec<(String, i64)> = {
            let st = self.state.lock().expect("pool mutex");
            if st.token_by_session.len() <= max_live {
                return;
            }
            let mut list = Vec::new();
            for sid in st.token_by_session.keys() {
                if hooks.is_session_busy(sid) || hooks.has_active_turn(sid) {
                    continue;
                }
                if book_map.get(sid).and_then(|b| b.kept) == Some(true) {
                    continue;
                }
                let at = st
                    .session_last_active
                    .get(sid)
                    .copied()
                    .or_else(|| book_map.get(sid).map(|b| b.at))
                    .unwrap_or(0);
                list.push((sid.clone(), at));
            }
            list
        };
        let mut sorted = candidates;
        sorted.sort_by_key(|(_, at)| *at);
        for (sid, _) in sorted {
            let cur_len = self
                .state
                .lock()
                .map(|st| st.token_by_session.len())
                .unwrap_or(0);
            if cur_len <= max_live {
                break;
            }
            self.release_live_session(&sid, "lru_idle");
        }
    }

    pub fn reset_all_state(&self) {
        if let Ok(mut st) = self.state.lock() {
            st.live_sessions.clear();
            st.pools_by_token.clear();
            st.backend_by_token.clear();
            st.token_by_session.clear();
            st.tools_by_session.clear();
            st.tools_fp_by_session.clear();
            st.control_by_session.clear();
            st.runtime_by_session.clear();
            st.compaction_by_session.clear();
            st.session_last_active.clear();
            st.planes_by_session.clear();
            st.plane_tokens_by_session.clear();
            st.live_planes_fp_by_session.clear();
        }
        if let Some(vault) = self.vault_store() {
            vault.clear_all();
        }
        self.ready_notify.notify_waiters();
    }

    pub fn reset_backend_state(&self, backend_id: &str) {
        let sids: Vec<String> = match self.state.lock() {
            Ok(mut st) => {
                let tokens: Vec<String> = st
                    .backend_by_token
                    .iter()
                    .filter(|(_, bid)| bid.as_str() == backend_id)
                    .map(|(tok, _)| tok.clone())
                    .collect();
                let token_set: HashSet<String> = tokens.iter().cloned().collect();
                let sids: Vec<String> = st
                    .token_by_session
                    .iter()
                    .filter(|(_, tok)| token_set.contains(tok.as_str()))
                    .map(|(sid, _)| sid.clone())
                    .collect();
                for sid in &sids {
                    st.live_sessions.remove(sid.as_str());
                    st.token_by_session.remove(sid.as_str());
                    st.tools_by_session.remove(sid.as_str());
                    st.tools_fp_by_session.remove(sid.as_str());
                    st.control_by_session.remove(sid.as_str());
                    st.runtime_by_session.remove(sid.as_str());
                    st.compaction_by_session.remove(sid.as_str());
                    st.session_last_active.remove(sid.as_str());
                    st.planes_by_session.remove(sid.as_str());
                    st.plane_tokens_by_session.remove(sid.as_str());
                    st.live_planes_fp_by_session.remove(sid.as_str());
                }
                for tok in tokens {
                    st.pools_by_token.remove(&tok);
                    st.backend_by_token.remove(&tok);
                }
                sids
            }
            Err(_) => Vec::new(),
        };
        if let Some(vault) = self.vault_store() {
            for sid in &sids {
                vault.clear_session(sid);
            }
        }
        self.ready_notify.notify_waiters();
    }

    pub async fn wait_for_mcp_ready(
        &self,
        pool_token: &str,
        timeout_ms: u64,
        cancelled: &AtomicBool,
    ) -> (bool, bool, u64) {
        if pool_token.is_empty() || timeout_ms == 0 {
            return (true, false, 0);
        }
        if self.get_pool_held_fp(pool_token).is_some() {
            return (true, false, 0);
        }
        if cancelled.load(Ordering::Acquire) {
            return (false, true, 0);
        }
        let t0 = now_ms();
        let deadline = tokio::time::Instant::now() + Duration::from_millis(timeout_ms);
        self.waiting_ready_count.fetch_add(1, Ordering::Relaxed);
        let outcome = loop {
            let notified = self.ready_notify.notified();
            if self.get_pool_held_fp(pool_token).is_some() {
                break (true, false);
            }
            if cancelled.load(Ordering::Acquire) {
                break (false, true);
            }
            let now = tokio::time::Instant::now();
            if now >= deadline {
                break (
                    self.get_pool_held_fp(pool_token).is_some(),
                    cancelled.load(Ordering::Acquire),
                );
            }
            let step = (deadline - now).min(Duration::from_millis(25));
            let _ = tokio::time::timeout(step, notified).await;
        };
        self.waiting_ready_count.fetch_sub(1, Ordering::Relaxed);
        let waited = 1.max((now_ms() - t0).max(0) as u64);
        (outcome.0, outcome.1, waited)
    }

    fn all_pools_ready(st: &PoolState, tokens: &[String]) -> bool {
        tokens.iter().all(|token| {
            st.pools_by_token
                .get(token)
                .is_some_and(|pool| pool.held_fp.is_some())
        })
    }

    /// Wait until every bound pool has answered its first `tools/list`; mirrors
    /// [`Self::wait_for_mcp_ready`] and reports `(all_ready, cancelled, waited_ms)`.
    pub async fn wait_for_pools_ready(
        &self,
        pool_tokens: &[String],
        timeout_ms: u64,
        cancelled: &AtomicBool,
    ) -> (bool, bool, u64) {
        if pool_tokens.is_empty() || timeout_ms == 0 {
            return (true, false, 0);
        }
        let all_ready = |this: &Self| -> bool {
            this.state
                .lock()
                .map(|st| Self::all_pools_ready(&st, pool_tokens))
                .unwrap_or(false)
        };
        if all_ready(self) {
            return (true, false, 0);
        }
        if cancelled.load(Ordering::Acquire) {
            return (false, true, 0);
        }
        let t0 = now_ms();
        let deadline = tokio::time::Instant::now() + Duration::from_millis(timeout_ms);
        self.waiting_ready_count.fetch_add(1, Ordering::Relaxed);
        let outcome = loop {
            let notified = self.ready_notify.notified();
            if all_ready(self) {
                break (true, false);
            }
            if cancelled.load(Ordering::Acquire) {
                break (false, true);
            }
            let now = tokio::time::Instant::now();
            if now >= deadline {
                break (all_ready(self), cancelled.load(Ordering::Acquire));
            }
            let step = (deadline - now).min(Duration::from_millis(25));
            let _ = tokio::time::timeout(step, notified).await;
        };
        self.waiting_ready_count.fetch_sub(1, Ordering::Relaxed);
        let waited = 1.max((now_ms() - t0).max(0) as u64);
        (outcome.0, outcome.1, waited)
    }

    pub fn mcp_servers_for(
        &self,
        pool: &PoolHandle,
        bound_session_id: Option<&str>,
    ) -> Vec<McpServerSpec> {
        let url = format!("http://127.0.0.1:{}/internal/mcp", self.port());
        let log_file = self.cfg.dir.join("mcp.log").to_string_lossy().to_string();
        let mut args = vec!["mcp-stdio".to_string(), url, pool.token.clone(), log_file];
        if let Some(sid) = bound_session_id.filter(|s| !s.is_empty()) {
            args.push("--session-id".to_string());
            args.push(sid.to_string());
        }
        vec![McpServerSpec {
            name: pool.server_name.clone(),
            command: self.cfg.exe_path.to_string_lossy().to_string(),
            args,
            env: Vec::new(),
        }]
    }

    pub async fn notify_control_plane(&self, pool_token: &str, hash: &str, rid: &str, model: &str) {
        let callback = self.state.lock().ok().and_then(|st| {
            st.pools_by_token
                .get(pool_token)
                .and_then(|p| p.callback.clone())
        });
        let Some(cb) = callback else {
            self.logger.record(json!({
                "rid": rid,
                "model": model,
                "how": "cp_notify_unavailable",
                "status": 0,
            }));
            return;
        };
        let fp_short: String = hash.chars().take(8).collect();
        self.logger.record(json!({
            "rid": rid,
            "model": model,
            "how": "cp_notify",
            "status": 0,
            "fp": fp_short,
        }));
        let res = self
            .http_client
            .post(cb)
            .header("content-type", "application/json")
            .header("x-bridge-mcp-token", pool_token)
            .timeout(Duration::from_millis(self.cfg.mcp_notify_timeout_ms))
            .json(&json!({ "fp": hash }))
            .send()
            .await;
        match res {
            Ok(r) if !r.status().is_success() => {
                self.logger.record(json!({
                    "rid": rid,
                    "model": model,
                    "how": "cp_notify_failed",
                    "status": r.status().as_u16(),
                }));
            }
            Err(e) => {
                self.logger.record(json!({
                    "rid": rid,
                    "model": model,
                    "how": "cp_notify_failed",
                    "status": 0,
                    "err": e.to_string(),
                }));
            }
            _ => {}
        }
    }

    pub fn answer_call(
        &self,
        call: &ParkedMcpCall,
        text: &str,
        is_error: bool,
        extra_content: Vec<Value>,
    ) -> Option<FormattedToolOutput> {
        if call.is_cancelled() {
            return None;
        }
        let mut text = text.to_string();
        let mut is_error = is_error;
        let mut extra_content = extra_content;
        if let (Some(chain), Some(origin)) = (self.interceptor_chain(), call.origin.as_ref()) {
            let ctx = match origin.plane_id.as_deref() {
                Some(plane_id) => {
                    SyscallContext::new(&origin.session_id, &call.name).with_plane_id(plane_id)
                }
                None => SyscallContext::new(&origin.session_id, &call.name),
            };
            let mut mutation = ToolResultMutation::new(text, is_error);
            chain.on_tool_result(&ctx, &mut mutation);
            text = mutation.text;
            is_error = mutation.is_error;
            for block in &mut extra_content {
                if block.get("type").and_then(Value::as_str) != Some("text") {
                    continue;
                }
                let Some(block_text) = block.get("text").and_then(Value::as_str) else {
                    continue;
                };
                let mut block_mutation = ToolResultMutation::new(block_text.to_string(), is_error);
                chain.on_tool_result(&ctx, &mut block_mutation);
                if block_mutation.text != block_text {
                    block["text"] = Value::String(block_mutation.text);
                }
            }
        }
        let formatted = format_tool_output(&text, &self.cfg.dir, &call.name, is_error);
        let mut content = vec![json!({ "type": "text", "text": formatted.text })];
        for blk in extra_content {
            if blk.get("type").is_some_and(Value::is_string) {
                content.push(blk);
            }
        }
        let sent = call.send(McpCallResponse { content, is_error });
        sent.then_some(formatted)
    }

    fn resolve_pool_session_locked(&self, pool: &PoolEntry, body: &Value) -> Option<String> {
        let cid = body
            .get("conversationId")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty());
        let root_cid = body
            .get("rootConversationId")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty());
        if cid.is_some() || root_cid.is_some() {
            if let Some(c) = cid
                && pool.sessions.contains(c)
            {
                return Some(c.to_string());
            }
            if let Some(rc) = root_cid
                && pool.sessions.contains(rc)
            {
                return Some(rc.to_string());
            }
            return None;
        }
        if pool.sessions.len() == 1 {
            return pool.sessions.iter().next().cloned();
        }
        if pool.sessions.len() > 1
            && let Some(hooks) = self.hooks()
        {
            let candidates: Vec<String> = pool.sessions.iter().cloned().collect();
            let active = hooks.active_waiting_sessions(&candidates);
            if active.len() == 1 {
                return active.into_iter().next();
            }
        }
        None
    }

    pub async fn handle_mcp_request(&self, token: &str, body: Value) -> (StatusCode, Value) {
        let method = body
            .get("method")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();

        if method == "tools/list" {
            let plane_for_refresh = {
                let st = self.state.lock().expect("pool mutex");
                let Some(pool) = st.pools_by_token.get(token) else {
                    return (StatusCode::FORBIDDEN, json!({ "error": "unknown token" }));
                };
                pool.plane.clone()
            };
            if let (Some(spec), Some(fabric)) =
                (plane_for_refresh.as_ref(), self.execution_fabric())
                && fabric.endpoint(&spec.id).is_some()
                && fabric.plane_tools(&spec.id).is_empty()
            {
                let _ = fabric.refresh_endpoint_tools(&spec.id).await;
            }
            let mut should_evict = false;
            let resp = {
                let mut st = self.state.lock().expect("pool mutex");
                let Some(pool) = st.pools_by_token.get_mut(token) else {
                    return (StatusCode::FORBIDDEN, json!({ "error": "unknown token" }));
                };
                let tools = self.fuse_plane_fabric_tools(&pool.tools, pool.plane.as_ref());
                let fp = text_fp(&serde_json::to_string(&tools).unwrap_or_default());
                pool.tools_fp = fp.clone();
                pool.held_fp = Some(fp.clone());
                if let Some(cb) = body.get("callback").and_then(Value::as_str)
                    && !cb.is_empty()
                {
                    pool.callback = Some(cb.to_string());
                    should_evict = true;
                }
                let server_name = pool.server_name.clone();
                let names = tools
                    .iter()
                    .filter_map(|t| t.get("name").and_then(Value::as_str))
                    .take(40)
                    .collect::<Vec<_>>()
                    .join(",");
                let fp_short: String = fp.chars().take(8).collect();
                self.logger.record(json!({
                    "rid": "-",
                    "how": "mcp_list",
                    "status": 200,
                    "server": server_name,
                    "tools": tools.len(),
                    "fp": fp_short,
                    "names": names,
                }));
                json!({ "tools": tools, "fp": fp })
            };
            self.ready_notify.notify_waiters();
            if should_evict {
                self.evict_idle_mcp_sessions();
            }
            return (StatusCode::OK, resp);
        }

        if method == "tools/cancel" {
            let sids = {
                let st = self.state.lock().expect("pool mutex");
                let Some(pool) = st.pools_by_token.get(token) else {
                    return (StatusCode::FORBIDDEN, json!({ "error": "unknown token" }));
                };
                if let Some(sid) = self.resolve_pool_session_locked(pool, &body) {
                    vec![sid]
                } else {
                    pool.sessions.iter().cloned().collect()
                }
            };
            if let Some(req_id_val) = body.get("requestId")
                && !req_id_val.is_null()
            {
                let req_id = req_id_val
                    .as_str()
                    .map(ToOwned::to_owned)
                    .unwrap_or_else(|| req_id_val.to_string());
                if let Some(hooks) = self.hooks() {
                    for sid in sids {
                        if hooks.cancel_tool_call(&sid, &req_id) {
                            break;
                        }
                    }
                }
            }
            return (StatusCode::OK, json!({ "ok": true }));
        }

        if method != "tools/call" {
            let exists = self
                .state
                .lock()
                .map(|st| st.pools_by_token.contains_key(token))
                .unwrap_or(false);
            if !exists {
                return (StatusCode::FORBIDDEN, json!({ "error": "unknown token" }));
            }
            return (
                StatusCode::BAD_REQUEST,
                json!({ "error": "unknown method" }),
            );
        }

        let tool_name = body
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let raw_args = body
            .get("arguments")
            .filter(|v| v.is_object())
            .cloned()
            .unwrap_or_else(|| json!({}));

        let plane_for_call = {
            let st = self.state.lock().expect("pool mutex");
            let Some(pool) = st.pools_by_token.get(token) else {
                return (StatusCode::FORBIDDEN, json!({ "error": "unknown token" }));
            };
            pool.plane.clone()
        };
        if let (Some(spec), Some(fabric)) = (plane_for_call.as_ref(), self.execution_fabric())
            && fabric.endpoint(&spec.id).is_some()
            && fabric.plane_tools(&spec.id).is_empty()
        {
            let _ = fabric.refresh_endpoint_tools(&spec.id).await;
        }

        enum CallRoute {
            CompactionError(Value),
            CompactionRead {
                session_id: String,
                reads: usize,
                max_reads: usize,
            },
            NoSession,
            BuiltinControl {
                session_id: String,
                text: String,
                section: String,
            },
            BuiltinRuntime {
                session_id: String,
                text: String,
                section: String,
            },
            BuiltinContextBlock {
                session_id: String,
            },
            BuiltinTaskResult,
            ClientTool {
                session_id: String,
                tool: Value,
                plane: Option<ExecutionPlaneSpec>,
            },
            UnknownTool,
        }

        let route = {
            let mut st = self.state.lock().expect("pool mutex");
            let Some(pool) = st.pools_by_token.get(token).cloned() else {
                return (StatusCode::FORBIDDEN, json!({ "error": "unknown token" }));
            };
            let session_id = self.resolve_pool_session_locked(&pool, &body);

            if pool.kind == "compaction" {
                let Some(sid) = session_id else {
                    return (
                        StatusCode::OK,
                        json!({
                            "content": [{ "type": "text", "text": "{\"error\":\"no active compaction session matches this tool call\"}" }],
                            "isError": true,
                        }),
                    );
                };
                let Some(policy) = st.compaction_by_session.get_mut(&sid) else {
                    return (
                        StatusCode::OK,
                        json!({
                            "content": [{ "type": "text", "text": "{\"error\":\"no active compaction session matches this tool call\"}" }],
                            "isError": true,
                        }),
                    );
                };
                if tool_name != CONTEXT_BLOCK_TOOL_NAME {
                    let capped = cap_json_string(&tool_name, 128);
                    self.logger.record(json!({
                        "rid": "-",
                        "how": "mcp_compaction_denied",
                        "status": 200,
                        "session": sid,
                        "tool": capped,
                    }));
                    let err_txt = json!({
                        "error": "compaction session allows only read-only get_context_block",
                        "tool": capped,
                    })
                    .to_string();
                    CallRoute::CompactionError(json!({
                        "content": [{ "type": "text", "text": err_txt }],
                        "isError": true,
                    }))
                } else if policy.reads >= policy.max_reads {
                    let reads = policy.reads;
                    let max_reads = policy.max_reads;
                    self.logger.record(json!({
                        "rid": "-",
                        "how": "mcp_compaction_read_limit",
                        "status": 200,
                        "session": sid,
                        "reads": reads,
                        "max_reads": max_reads,
                    }));
                    let err_txt = json!({
                        "error": format!("compaction context block read limit reached ({max_reads})"),
                        "max_reads": max_reads,
                    })
                    .to_string();
                    CallRoute::CompactionError(json!({
                        "content": [{ "type": "text", "text": err_txt }],
                        "isError": true,
                    }))
                } else {
                    policy.reads += 1;
                    CallRoute::CompactionRead {
                        session_id: sid,
                        reads: policy.reads,
                        max_reads: policy.max_reads,
                    }
                }
            } else if let Some(sid) = session_id {
                match tool_name.as_str() {
                    CP_TOOL_NAME => {
                        let cp = st.control_by_session.get(&sid);
                        let section = raw_args
                            .get("section")
                            .and_then(Value::as_str)
                            .unwrap_or("all")
                            .to_string();
                        let text = match section.as_str() {
                            "capabilities" => {
                                cp.map(|c| c.capabilities_text.clone()).unwrap_or_default()
                            }
                            "agents" => cp.map(|c| c.agents_text.clone()).unwrap_or_default(),
                            "skills" => cp.map(|c| c.skills_text.clone()).unwrap_or_default(),
                            "mcp" => cp.map(|c| c.mcp_text.clone()).unwrap_or_default(),
                            "rules" => cp.map(|c| c.rules_text.clone()).unwrap_or_default(),
                            _ => cp.map(|c| c.full_text.clone()).unwrap_or_default(),
                        };
                        CallRoute::BuiltinControl {
                            session_id: sid,
                            text,
                            section,
                        }
                    }
                    RUNTIME_TOOL_NAME => {
                        let ctx = st
                            .runtime_by_session
                            .get(&sid)
                            .cloned()
                            .unwrap_or(RuntimeSlot {
                                environment: String::new(),
                                memory: String::new(),
                                rid: "-".to_string(),
                                extracted_at: 0,
                            });
                        let section = raw_args
                            .get("section")
                            .and_then(Value::as_str)
                            .unwrap_or("all")
                            .to_string();
                        let text = match section.as_str() {
                            "environment" => ctx.environment,
                            "memory" => ctx.memory,
                            _ => serde_json::to_string_pretty(&json!({
                                "rid": ctx.rid,
                                "extractedAt": ctx.extracted_at,
                                "environment": ctx.environment,
                                "memory": ctx.memory,
                            }))
                            .unwrap_or_default(),
                        };
                        CallRoute::BuiltinRuntime {
                            session_id: sid,
                            text,
                            section,
                        }
                    }
                    CONTEXT_BLOCK_TOOL_NAME => CallRoute::BuiltinContextBlock { session_id: sid },
                    TASK_RESULT_TOOL_NAME => CallRoute::BuiltinTaskResult,
                    _ => {
                        let session_tools = st
                            .tools_by_session
                            .get(&sid)
                            .cloned()
                            .unwrap_or_else(|| pool.tools.clone());
                        let fused_tools =
                            self.fuse_plane_fabric_tools(&session_tools, pool.plane.as_ref());
                        if let Some(tool) = fused_tools
                            .into_iter()
                            .find(|t| t.get("name").and_then(Value::as_str) == Some(&tool_name))
                        {
                            CallRoute::ClientTool {
                                session_id: sid,
                                tool,
                                plane: pool.plane.clone(),
                            }
                        } else {
                            CallRoute::UnknownTool
                        }
                    }
                }
            } else {
                CallRoute::NoSession
            }
        };

        match route {
            CallRoute::CompactionError(v) => (StatusCode::OK, v),
            CallRoute::CompactionRead {
                session_id,
                reads,
                max_reads,
            } => {
                let out = self
                    .context_store
                    .read_context_block_response(&session_id, &raw_args);
                self.logger.record(json!({
                    "rid": "-",
                    "how": "mcp_context_block",
                    "status": 200,
                    "session": session_id,
                    "block_id": raw_args.get("block_id"),
                    "is_error": out.is_error,
                    "compaction": true,
                    "reads": reads,
                    "max_reads": max_reads,
                }));
                (
                    StatusCode::OK,
                    json!({
                        "content": [{ "type": "text", "text": out.text }],
                        "isError": out.is_error,
                    }),
                )
            }
            CallRoute::NoSession => (
                StatusCode::OK,
                json!({
                    "content": [{ "type": "text", "text": "no active session matches this tool call" }],
                    "isError": true,
                }),
            ),
            CallRoute::BuiltinControl {
                session_id,
                text,
                section,
            } => {
                self.logger.record(json!({
                    "rid": "-",
                    "how": "mcp_control",
                    "status": 200,
                    "session": session_id,
                    "section": section,
                }));
                (
                    StatusCode::OK,
                    json!({
                        "content": [{ "type": "text", "text": text }],
                        "isError": false,
                    }),
                )
            }
            CallRoute::BuiltinRuntime {
                session_id,
                text,
                section,
            } => {
                self.logger.record(json!({
                    "rid": "-",
                    "how": "mcp_runtime",
                    "status": 200,
                    "session": session_id,
                    "section": section,
                }));
                (
                    StatusCode::OK,
                    json!({
                        "content": [{ "type": "text", "text": text }],
                        "isError": false,
                    }),
                )
            }
            CallRoute::BuiltinContextBlock { session_id } => {
                let out = self
                    .context_store
                    .read_context_block_response(&session_id, &raw_args);
                self.logger.record(json!({
                    "rid": "-",
                    "how": "mcp_context_block",
                    "status": 200,
                    "session": session_id,
                    "block_id": raw_args.get("block_id"),
                    "is_error": out.is_error,
                }));
                (
                    StatusCode::OK,
                    json!({
                        "content": [{ "type": "text", "text": out.text }],
                        "isError": out.is_error,
                    }),
                )
            }
            CallRoute::BuiltinTaskResult => {
                let tid = raw_args
                    .get("task_id")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let wait = raw_args.get("wait").and_then(Value::as_bool) == Some(true);
                let wait_ms = raw_args.get("wait_ms").and_then(Value::as_u64);
                let out = self.task_ledger.query(tid, wait, wait_ms).await;
                self.logger.record(json!({
                    "rid": "-",
                    "how": "mcp_task_result",
                    "status": 200,
                    "task_id": raw_args.get("task_id"),
                    "wait": wait,
                    "wait_ms": wait_ms,
                }));
                (
                    StatusCode::OK,
                    json!({
                        "content": [{ "type": "text", "text": out.text }],
                        "isError": out.is_error,
                    }),
                )
            }
            CallRoute::UnknownTool => (
                StatusCode::OK,
                json!({
                    "content": [{ "type": "text", "text": format!("unknown tool {tool_name}") }],
                    "isError": true,
                }),
            ),
            CallRoute::ClientTool {
                session_id,
                tool,
                plane,
            } => {
                let mut args = async_tool_args(&tool, &raw_args);
                if let Some(chain) = self.interceptor_chain() {
                    let ctx = match plane.as_ref() {
                        Some(spec) => {
                            SyscallContext::new(&session_id, &tool_name).with_plane_id(&spec.id)
                        }
                        None => SyscallContext::new(&session_id, &tool_name),
                    };
                    if let InterceptDecision::ShortCircuit { content, is_error } =
                        chain.on_tool_call(&ctx, &mut args)
                    {
                        self.logger.record(json!({
                            "rid": "-",
                            "how": "mcp_short_circuit",
                            "status": 200,
                            "session": session_id,
                            "tool": tool_name,
                            "is_error": is_error,
                        }));
                        return (
                            StatusCode::OK,
                            json!({ "content": content, "isError": is_error }),
                        );
                    }
                }
                if let Some(spec) = plane.as_ref() {
                    args = inject_plane_arguments(&tool_name, &args, spec);
                }
                if let Some(req_arr) = tool
                    .get("inputSchema")
                    .and_then(|s| s.get("required"))
                    .and_then(Value::as_array)
                {
                    let args_obj = args.as_object();
                    let missing: Vec<&str> = req_arr
                        .iter()
                        .filter_map(Value::as_str)
                        .filter(|&k| !args_obj.is_some_and(|m| m.contains_key(k)))
                        .collect();
                    if !missing.is_empty() {
                        return (
                            StatusCode::OK,
                            json!({
                                "content": [{ "type": "text", "text": format!("missing required argument: {}", missing.join(", ")) }],
                                "isError": true,
                            }),
                        );
                    }
                }
                if !is_molten_control_tool(&tool_name)
                    && let (Some(spec), Some(fabric)) = (plane.as_ref(), self.execution_fabric())
                    && let Some(outcome) = fabric
                        .dispatch_tool_call(
                            &spec.id,
                            &session_id,
                            &tool_name,
                            args.clone(),
                            Duration::from_secs(60),
                        )
                        .await
                {
                    let mut is_error = outcome.is_error;
                    let mut text = String::new();
                    let mut main_taken = false;
                    let mut extra_content: Vec<Value> = Vec::new();
                    for block in &outcome.content {
                        if block.get("type").and_then(Value::as_str) == Some("text")
                            && !main_taken
                            && let Some(block_text) = block.get("text").and_then(Value::as_str)
                        {
                            text = block_text.to_string();
                            main_taken = true;
                            continue;
                        }
                        extra_content.push(block.clone());
                    }
                    if let Some(chain) = self.interceptor_chain() {
                        let ctx =
                            SyscallContext::new(&session_id, &tool_name).with_plane_id(&spec.id);
                        let mut mutation = ToolResultMutation::new(text, is_error);
                        chain.on_tool_result(&ctx, &mut mutation);
                        text = mutation.text;
                        is_error = mutation.is_error;
                        for block in &mut extra_content {
                            if block.get("type").and_then(Value::as_str) != Some("text") {
                                continue;
                            }
                            let Some(block_text) = block.get("text").and_then(Value::as_str) else {
                                continue;
                            };
                            let mut block_mutation =
                                ToolResultMutation::new(block_text.to_string(), is_error);
                            chain.on_tool_result(&ctx, &mut block_mutation);
                            if block_mutation.text != block_text {
                                block["text"] = Value::String(block_mutation.text);
                            }
                        }
                    }
                    let formatted = format_tool_output(&text, &self.cfg.dir, &tool_name, is_error);
                    let mut content = vec![json!({ "type": "text", "text": formatted.text })];
                    for block in extra_content {
                        if block.get("type").is_some_and(Value::is_string) {
                            content.push(block);
                        }
                    }
                    self.logger.record(json!({
                        "rid": "-",
                        "how": "mcp_fabric_call",
                        "status": 200,
                        "session": session_id,
                        "plane": spec.id,
                        "tool": tool_name,
                        "is_error": is_error,
                    }));
                    return (
                        StatusCode::OK,
                        json!({ "content": content, "isError": is_error }),
                    );
                }
                let Some(hooks) = self.hooks() else {
                    return (
                        StatusCode::OK,
                        json!({
                            "content": [{ "type": "text", "text": "turn engine unavailable" }],
                            "isError": true,
                        }),
                    );
                };
                let mcp_request_id = body.get("requestId").filter(|v| !v.is_null()).map(|v| {
                    v.as_str()
                        .map(ToOwned::to_owned)
                        .unwrap_or_else(|| v.to_string())
                });
                let bg = args.get("run_in_background").and_then(Value::as_bool) == Some(true);
                let plane_id = plane.as_ref().map(|spec| spec.id.clone());
                let (parked, rx) = ParkedMcpCall::new_routed(
                    mcp_request_id,
                    tool_name.clone(),
                    args,
                    &session_id,
                    plane_id,
                );

                match hooks.enqueue_tool_call(&session_id, parked.clone()) {
                    TurnEnqueueResult::Rejected { message } => (
                        StatusCode::OK,
                        json!({
                            "content": [{ "type": "text", "text": message }],
                            "isError": true,
                        }),
                    ),
                    TurnEnqueueResult::Accepted { round } => {
                        self.logger.record(json!({
                            "rid": "-",
                            "how": "mcp_call",
                            "status": 200,
                            "session": session_id,
                            "tool": tool_name,
                            "round": round,
                            "bg": bg,
                        }));

                        struct DropGuard<'a> {
                            hooks: Arc<dyn TurnPoolHooks>,
                            session_id: &'a str,
                            call: Arc<ParkedMcpCall>,
                            completed: bool,
                        }
                        impl Drop for DropGuard<'_> {
                            fn drop(&mut self) {
                                if !self.completed {
                                    self.call.mark_cancelled();
                                    self.hooks.on_call_disconnected(self.session_id, &self.call);
                                }
                            }
                        }

                        let mut guard = DropGuard {
                            hooks,
                            session_id: &session_id,
                            call: parked,
                            completed: false,
                        };

                        match rx.await {
                            Ok(ans) => {
                                guard.completed = true;
                                (
                                    StatusCode::OK,
                                    json!({
                                        "content": ans.content,
                                        "isError": ans.is_error,
                                    }),
                                )
                            }
                            Err(_) => {
                                guard.completed = true;
                                (
                                    StatusCode::OK,
                                    json!({
                                        "content": [{ "type": "text", "text": "turn was cancelled" }],
                                        "isError": true,
                                    }),
                                )
                            }
                        }
                    }
                }
            }
        }
    }

    pub async fn shutdown_all_pools(&self) {
        let callbacks: Vec<(String, String)> = if self.is_safe_shutdown() {
            self.state
                .lock()
                .map(|st| {
                    st.pools_by_token
                        .iter()
                        .filter_map(|(tok, p)| {
                            p.callback.as_ref().map(|cb| (tok.clone(), cb.clone()))
                        })
                        .collect()
                })
                .unwrap_or_default()
        } else {
            Vec::new()
        };

        let mut joins = Vec::new();
        for (token, cb) in callbacks {
            if let Some(idx) = cb.rfind('/') {
                let shutdown_url = format!("{}/shutdown", &cb[..idx]);
                let client = self.http_client.clone();
                let timeout_ms = self.cfg.mcp_shutdown_timeout_ms;
                joins.push(tokio::spawn(async move {
                    let _ = client
                        .post(shutdown_url)
                        .header("x-bridge-mcp-token", token)
                        .timeout(Duration::from_millis(timeout_ms))
                        .send()
                        .await;
                }));
            }
        }
        for j in joins {
            let _ = j.await;
        }
        self.reset_all_state();
    }

    pub fn get_health_stats(&self) -> McpPoolHealthStats {
        let st = self.state.lock().expect("pool mutex");
        let mut live: Vec<String> = st.live_sessions.iter().cloned().collect();
        live.sort();
        let active_callbacks = st
            .pools_by_token
            .values()
            .filter(|p| p.callback.is_some())
            .count();
        McpPoolHealthStats {
            live_count: live.len(),
            live,
            mcp_active_callbacks: active_callbacks,
            mcp_pools: st.pools_by_token.len(),
            mcp_sessions: st.token_by_session.len(),
            mcp_compaction_tokens: st.compaction_by_session.len(),
            max_live_mcp_sessions: self.cfg.max_live_mcp_sessions,
            mcp_ready_gate: McpReadyGateStats {
                enabled: self.cfg.mcp_ready_wait_ms > 0,
                wait_ms: self.cfg.mcp_ready_wait_ms,
                retries: self.cfg.mcp_ready_retries,
                waiting: self.waiting_ready_count.load(Ordering::Relaxed) as usize,
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[tokio::test]
    async fn teardown_idle_pool_bumps_generation_and_token() {
        let tmp = tempdir().expect("tempdir");
        let dir = tmp.path();
        let logger = Arc::new(RequestLogger::new(dir));
        let task_ledger = Arc::new(TaskLedger::new(dir));
        let context_store = Arc::new(ContextStore::new(
            dir,
            Some(3_600_000),
            Some(50),
            Some(32 * 1024 * 1024),
        ));
        let book = Arc::new(BranchBook::new(dir));
        let mgr = McpPoolManager::new(
            McpPoolManagerConfig {
                dir: dir.to_path_buf(),
                exe_path: PathBuf::from("/bin/true"),
                max_live_mcp_sessions: 16,
                mcp_ready_wait_ms: 0,
                mcp_ready_retries: 0,
                mcp_shutdown_timeout_ms: 50,
                mcp_notify_timeout_ms: 100,
                compaction_max_block_reads: 8,
                safe_shutdown: true,
            },
            logger,
            task_ledger,
            context_store,
            book,
        );
        let tools = vec![json!({"name": "Bash"})];
        let h1 = mgr.acquire_mcp_pool_for_backend("acp", false, "harness", &tools);
        let sid = "sess-1";
        mgr.mark_session_live(sid);
        mgr.attach_session_mcp(sid, &h1.token, &tools, None, None);
        {
            let mut st = mgr.state.lock().unwrap();
            st.pools_by_token.get_mut(&h1.token).unwrap().callback =
                Some("http://127.0.0.1:1/notify".to_string());
        }
        mgr.release_pending_attach(&h1.token);
        mgr.detach_session_mcp(sid);
        assert!(!mgr.is_session_live(sid));

        let h2 = mgr.acquire_mcp_pool_for_backend("acp", false, "harness", &tools);
        assert_ne!(
            h1.token, h2.token,
            "idle teardown with safe_shutdown must still bump generation to avoid reusing token"
        );
    }

    #[tokio::test]
    async fn refresh_session_planes_keeps_every_plane_pool_attached() {
        let tmp = tempdir().expect("tempdir");
        let dir = tmp.path();
        let mgr = McpPoolManager::new(
            McpPoolManagerConfig {
                dir: dir.to_path_buf(),
                exe_path: PathBuf::from("/bin/true"),
                max_live_mcp_sessions: 16,
                mcp_ready_wait_ms: 0,
                mcp_ready_retries: 0,
                mcp_shutdown_timeout_ms: 50,
                mcp_notify_timeout_ms: 100,
                compaction_max_block_reads: 8,
                safe_shutdown: true,
            },
            Arc::new(RequestLogger::new(dir)),
            Arc::new(TaskLedger::new(dir)),
            Arc::new(ContextStore::new(
                dir,
                Some(3_600_000),
                Some(50),
                Some(32 * 1024 * 1024),
            )),
            Arc::new(BranchBook::new(dir)),
        );
        let tools = vec![json!({"name": "WriteFile"})];
        let plane = |id: &str| ExecutionPlaneSpec {
            id: id.to_string(),
            description: String::new(),
            params: Default::default(),
            inject_plane_key: true,
        };
        let ha = mgr.acquire_plane_pool("acp", true, &plane("alpha"), &tools);
        let hb = mgr.acquire_plane_pool("acp", true, &plane("beta"), &tools);
        let sid = "sess-multi";
        mgr.mark_session_live(sid);
        let fp = mgr.bind_session_planes(sid, &[ha.clone(), hb.clone()], &tools, None, None);
        mgr.release_pending_attach(&ha.token);
        mgr.release_pending_attach(&hb.token);

        mgr.refresh_session_planes(sid, &tools, None);

        assert_eq!(
            mgr.get_session_pool_tokens(sid),
            vec![ha.token.clone(), hb.token.clone()]
        );
        assert_eq!(mgr.live_planes_fp(sid), Some(fp));
        let st = mgr.state.lock().unwrap();
        for tok in [&ha.token, &hb.token] {
            assert!(
                st.pools_by_token
                    .get(tok)
                    .is_some_and(|p| p.sessions.contains(sid)),
                "resume refresh must not detach any plane pool"
            );
        }
    }
}
