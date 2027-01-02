use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::fabric::FabricToolTarget;
use hmac::{Hmac, Mac};
use http::StatusCode;
use molten_core::anchors::async_tool_args;
use molten_core::context_store::ContextStore;
use molten_core::history::text_fp;
use molten_core::planes::{
    ExecutionPlaneSpec, MOLTEN_PLANE_ARG_KEY, inject_plane_arguments_for_schema,
    is_client_local_exec_tool, is_molten_control_tool, is_subagent_orchestration_tool,
    local_mcp_server_name, parse_mcp_tool_namespace_with_servers, planes_fingerprint,
    schema_rejects_plane_key, strip_plane_keys_from_schema,
};
use molten_core::session::BranchBook;
use molten_core::spill::{
    FormattedToolOutput, SPILL_INLINE_MAX_BYTES, cap_json_string, format_tool_output,
    format_tool_output_with_inline_cap,
};
use molten_core::store::{RequestLogger, now_ms};
use molten_core::tasks::TaskLedger;
use molten_core::vault::SessionVaultStore;
use rand::RngCore;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::Sha256;
use tokio::sync::{Notify, oneshot};

pub use crate::interceptor::{
    InterceptDecision, InterceptorChain, SyscallInterceptor, VaultSyscallInterceptor,
};
use crate::interceptor::{SyscallContext, ToolResultMutation};
use crate::tools::{
    CONTEXT_BLOCK_TOOL_NAME, CP_TOOL_NAME, ControlPlaneSnapshot, RUNTIME_TOOL_NAME,
    TASK_RESULT_TOOL_NAME, mcp_tools_for,
};

type HmacSha256 = Hmac<Sha256>;

const MAX_EVENT_PREVIEW_CHARS: usize = 512;
const MAX_EVENT_SUMMARY_CHARS: usize = 240;

fn truncate_chars(text: &str, max_chars: usize) -> String {
    if max_chars == 0 {
        return String::new();
    }
    let mut iter = text.chars();
    let mut out = String::new();
    for _ in 0..max_chars {
        match iter.next() {
            Some(ch) => out.push(ch),
            None => return out,
        }
    }
    if iter.next().is_some() {
        out.push('…');
    }
    out
}

#[derive(Debug, Clone)]
struct CatalogServerEntry {
    server: String,
    tools: Vec<String>,
    declares_zero_tools: bool,
}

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
    fn ledger_parent_session(&self, _session_id: &str) -> Option<String> {
        None
    }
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
    raw_seed_tools: Vec<Value>,
    seed_control: Option<ControlPlaneSnapshot>,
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
    raw_tools_by_session: HashMap<String, Vec<Value>>,
    tools_by_session: HashMap<String, Vec<Value>>,
    tools_fp_by_session: HashMap<String, String>,
    target_plane_by_session: HashMap<String, ExecutionPlaneSpec>,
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
            raw_tools_by_session: HashMap::new(),
            tools_by_session: HashMap::new(),
            tools_fp_by_session: HashMap::new(),
            target_plane_by_session: HashMap::new(),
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

    fn resolve_vault_scope_session_id(&self, session_id: &str) -> String {
        self.hooks()
            .and_then(|hooks| hooks.ledger_parent_session(session_id))
            .map(|p| p.trim().to_string())
            .filter(|p| !p.is_empty() && p != session_id)
            .unwrap_or_else(|| session_id.to_string())
    }

    pub fn set_execution_fabric(&self, fabric: Arc<crate::fabric::ExecutionFabricRegistry>) {
        if let Ok(mut guard) = self.execution_fabric.lock() {
            *guard = Some(fabric);
        }
    }

    pub fn execution_fabric(&self) -> Option<Arc<crate::fabric::ExecutionFabricRegistry>> {
        self.execution_fabric.lock().ok().and_then(|g| g.clone())
    }

    fn record_fabric_execution_event(
        &self,
        session_id: &str,
        plane_id: &str,
        tool_name: &str,
        raw_args: &Value,
        output_raw: &str,
        is_error: bool,
    ) {
        let ledger_sid = self.resolve_vault_scope_session_id(session_id);
        let subagent_sid = (ledger_sid != session_id).then_some(session_id);
        let args_raw = serde_json::to_string(raw_args).unwrap_or_default();
        let (redacted_args, redacted_output) = match self.vault_store() {
            Some(vault) => (
                vault.scrub_inbound_text(&ledger_sid, tool_name, &args_raw),
                vault.scrub_inbound_text(&ledger_sid, tool_name, output_raw),
            ),
            None => (args_raw, output_raw.to_string()),
        };
        let args_preview = truncate_chars(&redacted_args, MAX_EVENT_PREVIEW_CHARS);
        let output_preview = truncate_chars(&redacted_output, MAX_EVENT_PREVIEW_CHARS);
        let raw_summary = format!(
            "{plane_id}:{tool_name} ({}){}",
            if is_error { "error" } else { "ok" },
            if output_preview.is_empty() {
                String::new()
            } else {
                format!(": {}", truncate_chars(&output_preview, 160))
            }
        );
        let summary = match self.vault_store() {
            Some(vault) => vault.scrub_inbound_text(&ledger_sid, tool_name, &raw_summary),
            None => raw_summary,
        };
        let summary = truncate_chars(&summary, MAX_EVENT_SUMMARY_CHARS);
        let payload = json!({
            "planeId": plane_id,
            "toolName": tool_name,
            "isError": is_error,
            "argumentsPreview": args_preview,
            "outputPreview": output_preview,
        });
        let _ = self.book.record_plane_tool_execution(
            Some(&ledger_sid),
            plane_id,
            tool_name,
            &summary,
            is_error,
            subagent_sid,
            Some(payload),
        );
    }

    pub fn branch_book(&self) -> &Arc<BranchBook> {
        &self.book
    }

    fn plane_has_fabric_target(&self, plane_id: &str) -> bool {
        self.execution_fabric()
            .is_some_and(|fabric| fabric.has_fabric_target(plane_id))
    }

    fn is_cold_endpoint_url(mcp_url: &str) -> bool {
        let trimmed = mcp_url.trim();
        trimmed.starts_with("ssh://") || trimmed.starts_with("harness://")
    }

    fn is_client_only_non_exec_tool(name: &str) -> bool {
        let canonical = name.strip_prefix("mcp__local_mcp__").unwrap_or(name);
        is_subagent_orchestration_tool(canonical)
            || matches!(
                canonical,
                "AskUserQuestion"
                    | "ExitPlanMode"
                    | "EnterPlanMode"
                    | "TodoWrite"
                    | "TodoRead"
                    | "GetMemory"
                    | "SearchMemory"
                    | "UpdateMemory"
                    | "CreateGoal"
                    | "GetGoal"
                    | "UpdateGoal"
                    | "Skill"
                    | "WebSearch"
                    | "WebFetch"
            )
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
        let fabric_tools = if !fabric.has_live_worker(&spec.id)
            && !fabric.has_endpoint_catalog(&spec.id)
            && fabric
                .endpoint(&spec.id)
                .is_some_and(|ep| Self::is_cold_endpoint_url(&ep.mcp_url))
        {
            fabric.plane_tools_with_bootstrap(&spec.id)
        } else {
            fabric.plane_tools(&spec.id)
        };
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

    fn cached_plane_catalog_names(&self, spec: &ExecutionPlaneSpec) -> Vec<String> {
        self.execution_fabric()
            .map(|fabric| {
                fabric
                    .plane_tools(&spec.id)
                    .into_iter()
                    .filter_map(|tool| {
                        tool.get("name")
                            .and_then(Value::as_str)
                            .map(ToOwned::to_owned)
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    fn separated_remote_catalog_names(&self, spec: &ExecutionPlaneSpec) -> Vec<String> {
        let cached = self.cached_plane_catalog_names(spec);
        if !cached.is_empty() {
            return cached;
        }
        crate::fabric::default_workspace_bootstrap_tools()
            .into_iter()
            .filter_map(|tool| {
                tool.get("name")
                    .and_then(Value::as_str)
                    .map(ToOwned::to_owned)
            })
            .collect()
    }

    fn is_expanded_exec_mcp_tool(name: &str, known_servers: &[&str]) -> bool {
        let Some((server, tool)) = parse_mcp_tool_namespace_with_servers(name, known_servers)
        else {
            return false;
        };
        !server.eq_ignore_ascii_case("molten_control")
            && !server.eq_ignore_ascii_case("apps")
            && !is_molten_control_tool(tool)
    }

    fn is_unified_molten_workspace_tool(name: &str, known_servers: &[&str]) -> bool {
        let Some((server, tool)) = parse_mcp_tool_namespace_with_servers(name, known_servers)
        else {
            return false;
        };
        server.eq_ignore_ascii_case("molten") && !is_molten_control_tool(tool)
    }

    fn is_catalog_control_tool(tool_token: &str, known_servers: &[&str]) -> bool {
        is_molten_control_tool(tool_token)
            || parse_mcp_tool_namespace_with_servers(tool_token, known_servers)
                .is_some_and(|(_, tool)| is_molten_control_tool(tool))
    }

    fn dedupe_unified_molten_local_tools(
        raw_tools: &[Value],
        known_servers: &[&str],
    ) -> Vec<Value> {
        let has_native_local_exec = raw_tools.iter().any(|tool| {
            tool.get("name")
                .and_then(Value::as_str)
                .is_some_and(|name| is_client_local_exec_tool(name, &[], &[]))
        });
        if !has_native_local_exec {
            return raw_tools.to_vec();
        }
        raw_tools
            .iter()
            .filter(|tool| {
                tool.get("name")
                    .and_then(Value::as_str)
                    .is_none_or(|name| !Self::is_unified_molten_workspace_tool(name, known_servers))
            })
            .cloned()
            .collect()
    }

    fn strip_subagent_isolation_param(tool: &Value) -> Value {
        let Some(name) = tool.get("name").and_then(Value::as_str) else {
            return tool.clone();
        };
        if !is_subagent_orchestration_tool(name) {
            return tool.clone();
        }
        let Some(schema) = tool.get("inputSchema").and_then(Value::as_object) else {
            return tool.clone();
        };
        let has_prop = schema
            .get("properties")
            .and_then(Value::as_object)
            .is_some_and(|props| props.contains_key("isolation"));
        let has_req = schema
            .get("required")
            .and_then(Value::as_array)
            .is_some_and(|req| req.iter().any(|v| v.as_str() == Some("isolation")));
        if !has_prop && !has_req {
            return tool.clone();
        }
        let mut out = tool.clone();
        if let Some(schema_obj) = out.get_mut("inputSchema").and_then(Value::as_object_mut) {
            if let Some(props) = schema_obj
                .get_mut("properties")
                .and_then(Value::as_object_mut)
            {
                props.remove("isolation");
            }
            if let Some(req) = schema_obj.get_mut("required").and_then(Value::as_array_mut) {
                req.retain(|v| v.as_str() != Some("isolation"));
            }
        }
        out
    }

    fn strip_subagent_isolation_argument(tool_name: &str, args: &mut Value) {
        if !is_subagent_orchestration_tool(tool_name) {
            return;
        }
        if let Some(obj) = args.as_object_mut() {
            obj.remove("isolation");
        }
    }

    fn purify_and_fuse_tools(
        &self,
        raw_tools: &[Value],
        plane: Option<&ExecutionPlaneSpec>,
        control: Option<&ControlPlaneSnapshot>,
    ) -> Vec<Value> {
        let known_servers = Self::known_servers_for(plane, control);
        let known_refs: Vec<&str> = known_servers.iter().map(String::as_str).collect();
        let Some(spec) = plane else {
            return Self::dedupe_unified_molten_local_tools(raw_tools, &known_refs);
        };
        let extra_disabled = spec.disabled_client_tools();
        let client_mcp_mounted =
            self.effective_is_client_mcp_with_control(raw_tools, spec, control);
        let hide_local_exec = spec.is_client_mcp() || client_mcp_mounted;
        let strip_isolation =
            hide_local_exec || (spec.id != "local" && self.plane_has_fabric_target(&spec.id));
        let retained: Vec<Value> = if hide_local_exec {
            let remote_catalog = self.separated_remote_catalog_names(spec);
            let remote_names: Vec<&str> = remote_catalog.iter().map(String::as_str).collect();
            raw_tools
                .iter()
                .filter(|tool| {
                    tool.get("name").and_then(Value::as_str).is_none_or(|name| {
                        !is_client_local_exec_tool(name, &remote_names, &extra_disabled)
                    })
                })
                .map(Self::strip_subagent_isolation_param)
                .collect()
        } else {
            Self::dedupe_unified_molten_local_tools(raw_tools, &known_refs)
                .into_iter()
                .filter(|tool| {
                    tool.get("name").and_then(Value::as_str).is_none_or(|name| {
                        let explicitly_disabled = extra_disabled
                            .iter()
                            .any(|disabled| disabled.trim() == name);
                        !explicitly_disabled || Self::is_plane_builtin_tool(name)
                    })
                })
                .map(|tool| {
                    if strip_isolation {
                        Self::strip_subagent_isolation_param(&tool)
                    } else {
                        tool
                    }
                })
                .collect()
        };
        if client_mcp_mounted {
            return retained;
        }
        let purified: Vec<Value> = retained
            .iter()
            .map(|tool| {
                let Some(name) = tool.get("name").and_then(Value::as_str) else {
                    return tool.clone();
                };
                if Self::is_plane_builtin_tool(name) {
                    return tool.clone();
                }
                let mut out = tool.clone();
                if let Some(schema) = tool.get("inputSchema")
                    && let Some(object) = out.as_object_mut()
                {
                    object.insert(
                        "inputSchema".to_string(),
                        strip_plane_keys_from_schema(name, schema, spec),
                    );
                }
                out
            })
            .collect();
        self.fuse_plane_fabric_tools(&purified, plane)
    }

    fn client_has_unified_molten_bus_with_servers(
        raw_tools: &[Value],
        control: Option<&ControlPlaneSnapshot>,
        known_servers: &[&str],
    ) -> bool {
        if raw_tools.iter().any(|tool| {
            tool.get("name")
                .and_then(Value::as_str)
                .is_some_and(|name| Self::is_unified_molten_workspace_tool(name, known_servers))
        }) {
            return true;
        }
        let has_generic_mcp_call = raw_tools
            .iter()
            .any(|tool| tool.get("name").and_then(Value::as_str) == Some("mcp_call"));
        if !has_generic_mcp_call {
            return false;
        }
        let (_, _, mentions_molten) = Self::probe_control_plane_mcp_catalog(control, "molten");
        mentions_molten
    }

    fn effective_is_client_mcp_with_control(
        &self,
        raw_tools: &[Value],
        spec: &ExecutionPlaneSpec,
        control: Option<&ControlPlaneSnapshot>,
    ) -> bool {
        let known_servers = Self::known_servers_for(Some(spec), control);
        let known_refs: Vec<&str> = known_servers.iter().map(String::as_str).collect();
        let fabric_can_serve = self.plane_has_fabric_target(&spec.id);
        if !spec.is_client_mcp() {
            if spec.id == "local" || !fabric_can_serve {
                return false;
            }
            if Self::client_has_unified_molten_bus_with_servers(raw_tools, control, &known_refs) {
                return true;
            }
            let target_norm = Self::normalize_server_ident(spec.id.trim());
            if target_norm.is_empty() {
                return false;
            }
            let mut has_generic_mcp_call = false;
            for tool in raw_tools {
                let Some(name) = tool.get("name").and_then(Value::as_str) else {
                    continue;
                };
                if name == "mcp_call" {
                    has_generic_mcp_call = true;
                    continue;
                }
                if let Some((server, tool_name)) =
                    parse_mcp_tool_namespace_with_servers(name, &known_refs)
                    && !is_molten_control_tool(tool_name)
                    && Self::entry_matches_server(server, &target_norm, true)
                {
                    return true;
                }
            }
            if !has_generic_mcp_call {
                return false;
            }
            let (_, mentions_target, _) = Self::probe_control_plane_mcp_catalog(control, &spec.id);
            return mentions_target;
        }
        if !fabric_can_serve {
            return true;
        }
        let mut has_expanded_exec_mcp = false;
        let mut has_generic_mcp_call = false;
        for tool in raw_tools {
            let Some(name) = tool.get("name").and_then(Value::as_str) else {
                continue;
            };
            if Self::is_expanded_exec_mcp_tool(name, &known_refs) {
                has_expanded_exec_mcp = true;
                break;
            }
            if name == "mcp_call" {
                has_generic_mcp_call = true;
            }
        }
        if has_expanded_exec_mcp {
            return true;
        }
        if !has_generic_mcp_call {
            return false;
        }
        !Self::control_plane_mcp_servers_exclude_plane(control, &spec.id)
    }

    fn normalize_server_ident(raw: &str) -> String {
        raw.to_ascii_lowercase().replace('-', "_")
    }

    fn is_valid_catalog_ident(s: &str) -> bool {
        !s.is_empty()
            && s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    }

    fn push_unique_server(out: &mut Vec<String>, candidate: &str) {
        let trimmed = candidate.trim();
        if trimmed.is_empty() {
            return;
        }
        if !out.iter().any(|existing| existing == trimmed) {
            out.push(trimmed.to_string());
        }
    }

    fn control_texts(control: &ControlPlaneSnapshot) -> [&str; 7] {
        [
            control.full_text.as_str(),
            control.rules_text.as_str(),
            control.capabilities_text.as_str(),
            control.text.as_str(),
            control.mcp_text.as_str(),
            control.agents_text.as_str(),
            control.skills_text.as_str(),
        ]
    }

    fn control_plane_fingerprint(control: Option<&ControlPlaneSnapshot>) -> String {
        let Some(cp) = control else {
            return String::new();
        };
        let texts = Self::control_texts(cp);
        if texts.iter().all(|t| t.is_empty()) {
            return String::new();
        }
        text_fp(&texts.join("\n\x1f"))
    }

    fn extract_prefix_server(line: &str) -> Option<String> {
        let lower = line.to_ascii_lowercase();
        let mut rest = line;
        let mut lower_rest = lower.as_str();
        while let Some(pos) = lower_rest.find("prefix `mcp") {
            let start = pos + "prefix `".len();
            let after_tick = &rest[start..];
            let Some(end) = after_tick.find('`') else {
                break;
            };
            let inner = &after_tick[..end];
            let parsed = inner
                .get(..5)
                .filter(|p| p.eq_ignore_ascii_case("mcp__"))
                .and_then(|_| inner.get(5..))
                .and_then(|s| s.strip_suffix("__"))
                .or_else(|| {
                    inner
                        .get(..4)
                        .filter(|p| p.eq_ignore_ascii_case("mcp_"))
                        .and_then(|_| inner.get(4..))
                        .and_then(|s| s.strip_suffix('_'))
                });
            if let Some(server) = parsed.filter(|s| Self::is_valid_catalog_ident(s)) {
                return Some(server.to_string());
            }
            rest = &after_tick[end + 1..];
            lower_rest = &lower_rest[start + end + 1..];
        }
        None
    }

    fn parse_header_server(line: &str) -> Option<String> {
        let rest = line.trim().strip_prefix("# ")?;
        let ident = rest.trim();
        if !Self::is_valid_catalog_ident(ident) {
            return None;
        }
        let lower = ident.to_ascii_lowercase();
        if matches!(
            lower.as_str(),
            "mcp" | "mcp_servers" | "tools" | "environment" | "connected"
        ) {
            return None;
        }
        Some(ident.to_string())
    }

    fn parse_bullet_server_line(line: &str) -> Option<(String, Option<String>, bool, bool)> {
        let trimmed = line.trim_start();
        let after_bullet = trimmed
            .strip_prefix("- ")
            .or_else(|| trimmed.strip_prefix("* "))?;
        let after_open = after_bullet.strip_prefix("**")?;
        let (raw_name, tail) = after_open.split_once("**")?;
        let server = raw_name.trim();
        if !Self::is_valid_catalog_ident(server) {
            return None;
        }
        let prefix_server = Self::extract_prefix_server(tail);
        let lower_tail = tail.to_ascii_lowercase();
        let has_mcp_marker = prefix_server.is_some()
            || lower_tail.contains("mcp__")
            || lower_tail.contains("mcp_")
            || (lower_tail.contains('(') && lower_tail.contains(" tool"));
        let declares_zero_tools =
            lower_tail.contains("(0 tools)") || lower_tail.contains("(0 tool)");
        Some((
            server.to_string(),
            prefix_server,
            has_mcp_marker,
            declares_zero_tools,
        ))
    }

    fn is_catalog_heading_line(line: &str) -> bool {
        let cleaned = line
            .trim()
            .trim_start_matches('#')
            .trim()
            .to_ascii_lowercase();
        let cleaned = cleaned.trim_end_matches(':').trim();
        matches!(
            cleaned,
            "connected mcp servers"
                | "available mcp servers"
                | "deferred mcp tools"
                | "deferred mcp servers"
                | "external mcp servers"
                | "mcp servers"
                | "mcp server catalog"
                | "mcp tools"
        ) || cleaned.starts_with("connected mcp servers")
            || cleaned.starts_with("available mcp servers")
            || cleaned.starts_with("deferred mcp")
            || cleaned.starts_with("external mcp servers")
    }

    fn is_section_group_label(trimmed: &str) -> bool {
        matches!(
            trimmed.to_ascii_lowercase().as_str(),
            "lazy:" | "eager:" | "deferred:" | "tools:"
        )
    }

    fn parse_tool_tokens_on_line(line: &str) -> Vec<String> {
        let trimmed = line.trim();
        if trimmed.is_empty() || Self::is_section_group_label(trimmed) {
            return Vec::new();
        }
        if let Some(rest) = trimmed
            .strip_prefix("- ")
            .or_else(|| trimmed.strip_prefix("* "))
        {
            if rest.starts_with("**") {
                return Vec::new();
            }
            let head = rest.split(':').next().unwrap_or(rest).trim();
            if Self::is_valid_catalog_ident(head) {
                return vec![head.to_string()];
            }
            return Vec::new();
        }
        if trimmed.contains('`') || trimmed.contains(':') {
            return Vec::new();
        }
        let mut tokens = Vec::new();
        for part in trimmed.split(',') {
            let token = part.trim();
            if token.is_empty() {
                continue;
            }
            if !Self::is_valid_catalog_ident(token) {
                return Vec::new();
            }
            tokens.push(token.to_string());
        }
        tokens
    }

    fn upsert_catalog_entry(
        entries: &mut Vec<CatalogServerEntry>,
        server: &str,
        declares_zero_tools: bool,
    ) -> usize {
        let norm = Self::normalize_server_ident(server);
        if let Some(idx) = entries
            .iter()
            .position(|entry| Self::normalize_server_ident(&entry.server) == norm)
        {
            if declares_zero_tools {
                entries[idx].declares_zero_tools = true;
            }
            return idx;
        }
        entries.push(CatalogServerEntry {
            server: server.to_string(),
            tools: Vec::new(),
            declares_zero_tools,
        });
        entries.len() - 1
    }

    fn parse_mcp_catalog_block(
        block: &str,
        require_mcp_structure: bool,
        extra_known_servers: &[&str],
    ) -> Option<Vec<CatalogServerEntry>> {
        let lines: Vec<&str> = block.lines().collect();
        let mut has_heading = false;
        let mut has_bullet_server = false;
        let mut has_header_with_body = false;
        let mut pending_header = false;
        let mut block_known: Vec<String> = vec![
            "molten".to_string(),
            "molten_control".to_string(),
            "local_mcp".to_string(),
            "apps".to_string(),
        ];
        for server in extra_known_servers {
            Self::push_unique_server(&mut block_known, server);
        }
        for line in &lines {
            let trimmed = line.trim();
            if Self::is_catalog_heading_line(trimmed) {
                has_heading = true;
                pending_header = false;
                continue;
            }
            if let Some(server) = Self::parse_header_server(trimmed) {
                Self::push_unique_server(&mut block_known, &server);
                pending_header = true;
                continue;
            }
            if let Some((server, prefix_server, has_marker, _)) =
                Self::parse_bullet_server_line(trimmed)
            {
                Self::push_unique_server(&mut block_known, &server);
                if let Some(pref) = prefix_server {
                    Self::push_unique_server(&mut block_known, &pref);
                }
                if has_marker {
                    has_bullet_server = true;
                }
                pending_header = false;
                continue;
            }
            if pending_header {
                if Self::is_section_group_label(trimmed)
                    || !Self::parse_tool_tokens_on_line(trimmed).is_empty()
                {
                    has_header_with_body = true;
                } else if !trimmed.is_empty() {
                    pending_header = false;
                }
            }
        }
        let is_catalog =
            !require_mcp_structure || has_heading || has_bullet_server || has_header_with_body;
        if !is_catalog {
            return None;
        }
        let known_refs: Vec<&str> = block_known.iter().map(String::as_str).collect();
        let mut entries: Vec<CatalogServerEntry> = Vec::new();
        let mut current_idx: Option<usize> = None;
        for line in &lines {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            if Self::is_catalog_heading_line(trimmed) {
                current_idx = None;
                continue;
            }
            if let Some(server) = Self::parse_header_server(trimmed) {
                current_idx = Some(Self::upsert_catalog_entry(&mut entries, &server, false));
                continue;
            }
            if let Some((server, prefix_server, has_marker, declares_zero_tools)) =
                Self::parse_bullet_server_line(trimmed)
                && (!require_mcp_structure || has_heading || has_marker)
            {
                let effective = prefix_server.unwrap_or(server);
                current_idx = Some(Self::upsert_catalog_entry(
                    &mut entries,
                    &effective,
                    declares_zero_tools,
                ));
                continue;
            }
            let tokens = Self::parse_tool_tokens_on_line(trimmed);
            if tokens.is_empty() {
                continue;
            }
            if let Some(idx) = current_idx {
                entries[idx].tools.extend(tokens);
            } else {
                for tok in tokens {
                    if let Some((server, _)) =
                        parse_mcp_tool_namespace_with_servers(&tok, &known_refs)
                    {
                        let idx = Self::upsert_catalog_entry(&mut entries, server, false);
                        entries[idx].tools.push(tok);
                    }
                }
            }
        }
        Some(entries)
    }

    fn known_servers_for(
        spec: Option<&ExecutionPlaneSpec>,
        control: Option<&ControlPlaneSnapshot>,
    ) -> Vec<String> {
        let mut out = vec![
            "molten".to_string(),
            "molten_control".to_string(),
            "local_mcp".to_string(),
            "apps".to_string(),
        ];
        if let Some(plane) = spec {
            let norm = Self::normalize_server_ident(&plane.id);
            Self::push_unique_server(&mut out, &plane.id);
            Self::push_unique_server(&mut out, &norm);
            Self::push_unique_server(&mut out, &local_mcp_server_name(&plane.id));
            Self::push_unique_server(&mut out, &local_mcp_server_name(&norm));
        }
        if let Some(cp) = control {
            let base_refs: Vec<String> = out.clone();
            let refs: Vec<&str> = base_refs.iter().map(String::as_str).collect();
            for text in Self::control_texts(cp) {
                for (open_tag, close_tag, require_mcp_structure) in [
                    ("<mcp_servers>", "</mcp_servers>", false),
                    ("<system-reminder>", "</system-reminder>", true),
                ] {
                    let mut rest = text;
                    while let Some(start) = rest.find(open_tag) {
                        let after = &rest[start + open_tag.len()..];
                        let (block, tail) = match after.find(close_tag) {
                            Some(end) => (&after[..end], &after[end + close_tag.len()..]),
                            None => (after, ""),
                        };
                        if let Some(entries) =
                            Self::parse_mcp_catalog_block(block, require_mcp_structure, &refs)
                        {
                            for entry in entries {
                                let norm = Self::normalize_server_ident(&entry.server);
                                Self::push_unique_server(&mut out, &entry.server);
                                Self::push_unique_server(&mut out, &norm);
                            }
                        }
                        rest = tail;
                    }
                }
            }
        }
        out
    }

    fn entry_matches_server(
        entry_server: &str,
        target_norm: &str,
        allow_local_mcp_prefix: bool,
    ) -> bool {
        let norm = Self::normalize_server_ident(entry_server);
        norm == target_norm
            || (allow_local_mcp_prefix && norm == format!("local_mcp_{target_norm}"))
    }

    fn entry_has_exec_capability(
        entry: &CatalogServerEntry,
        known_servers: &[&str],
        exclude_meta_tools: bool,
    ) -> bool {
        if entry.declares_zero_tools {
            return false;
        }
        if entry.tools.is_empty() {
            return true;
        }
        entry.tools.iter().any(|tool| {
            !Self::is_catalog_control_tool(tool, known_servers)
                && (!exclude_meta_tools
                    || !matches!(tool.as_str(), "mcp_list" | "mcp_get" | "mcp_call"))
        })
    }

    /// Scans explicit `<mcp_servers>` blocks and structured MCP-catalog `<system-reminder>` blocks
    /// in the session control-plane text, returning `(saw_block, mentions_plane_id, mentions_molten)`.
    /// Ordinary prose and control-only `molten` listings do not count as a mounted unified bus.
    fn probe_control_plane_mcp_catalog(
        control: Option<&ControlPlaneSnapshot>,
        plane_id: &str,
    ) -> (bool, bool, bool) {
        let Some(control) = control else {
            return (false, false, false);
        };
        let target_norm = Self::normalize_server_ident(plane_id.trim());
        let mut extra_known = vec![
            "molten".to_string(),
            "molten_control".to_string(),
            "local_mcp".to_string(),
            "apps".to_string(),
        ];
        if !target_norm.is_empty() {
            Self::push_unique_server(&mut extra_known, plane_id.trim());
            Self::push_unique_server(&mut extra_known, &target_norm);
            Self::push_unique_server(&mut extra_known, &local_mcp_server_name(plane_id.trim()));
            Self::push_unique_server(&mut extra_known, &local_mcp_server_name(&target_norm));
        }
        let extra_refs: Vec<&str> = extra_known.iter().map(String::as_str).collect();
        let mut saw_block = false;
        let mut mentions_target = false;
        let mut mentions_molten = false;
        for text in Self::control_texts(control) {
            for (open_tag, close_tag, require_mcp_structure) in [
                ("<mcp_servers>", "</mcp_servers>", false),
                ("<system-reminder>", "</system-reminder>", true),
            ] {
                let mut rest = text;
                while let Some(start) = rest.find(open_tag) {
                    let after = &rest[start + open_tag.len()..];
                    let (block, tail) = match after.find(close_tag) {
                        Some(end) => (&after[..end], &after[end + close_tag.len()..]),
                        None => (after, ""),
                    };
                    if let Some(entries) =
                        Self::parse_mcp_catalog_block(block, require_mcp_structure, &extra_refs)
                    {
                        saw_block = true;
                        let mut block_known = extra_known.clone();
                        for entry in &entries {
                            Self::push_unique_server(&mut block_known, &entry.server);
                            Self::push_unique_server(
                                &mut block_known,
                                &Self::normalize_server_ident(&entry.server),
                            );
                        }
                        let block_refs: Vec<&str> =
                            block_known.iter().map(String::as_str).collect();
                        for entry in &entries {
                            if !target_norm.is_empty()
                                && Self::entry_matches_server(&entry.server, &target_norm, true)
                                && Self::entry_has_exec_capability(entry, &block_refs, false)
                            {
                                mentions_target = true;
                            }
                            if Self::entry_matches_server(&entry.server, "molten", false)
                                && Self::entry_has_exec_capability(entry, &block_refs, true)
                            {
                                mentions_molten = true;
                            }
                        }
                    }
                    rest = tail;
                }
            }
        }
        (saw_block, mentions_target, mentions_molten)
    }

    /// True only when the session control-plane text carries an explicit `<mcp_servers>` (or
    /// structured MCP-catalog `<system-reminder>`) block and none of its execution declarations
    /// match `plane_id` (with `-`/`_` normalization) or the unified `molten` workspace bus.
    fn control_plane_mcp_servers_exclude_plane(
        control: Option<&ControlPlaneSnapshot>,
        plane_id: &str,
    ) -> bool {
        let (saw_block, mentions_target, mentions_molten) =
            Self::probe_control_plane_mcp_catalog(control, plane_id);
        saw_block && !mentions_target && !mentions_molten
    }

    fn is_plane_builtin_tool(name: &str) -> bool {
        is_molten_control_tool(name)
            || matches!(
                name,
                CP_TOOL_NAME | RUNTIME_TOOL_NAME | CONTEXT_BLOCK_TOOL_NAME | TASK_RESULT_TOOL_NAME
            )
    }

    fn filter_disabled_control_plane_lines(
        &self,
        text: &str,
        plane: Option<&ExecutionPlaneSpec>,
        raw_tools: &[Value],
        control: Option<&ControlPlaneSnapshot>,
    ) -> String {
        let Some(spec) = plane else {
            return text.to_string();
        };
        let extra_disabled = spec.disabled_client_tools();
        let hide_local_exec = spec.is_client_mcp()
            || self.effective_is_client_mcp_with_control(raw_tools, spec, control);
        if !hide_local_exec {
            if extra_disabled.is_empty() {
                return text.to_string();
            }
            return text
                .lines()
                .filter(|line| {
                    let Some(rest) = line.trim_start().strip_prefix("- ") else {
                        return true;
                    };
                    let name = rest.split(':').next().unwrap_or(rest).trim();
                    let explicitly_disabled = extra_disabled
                        .iter()
                        .any(|disabled| disabled.trim() == name);
                    !explicitly_disabled || Self::is_plane_builtin_tool(name)
                })
                .collect::<Vec<_>>()
                .join("\n");
        }
        let remote_catalog = self.separated_remote_catalog_names(spec);
        let remote_names: Vec<&str> = remote_catalog.iter().map(String::as_str).collect();
        text.lines()
            .filter(|line| {
                let Some(rest) = line.trim_start().strip_prefix("- ") else {
                    return true;
                };
                let name = rest.split(':').next().unwrap_or(rest).trim();
                !is_client_local_exec_tool(name, &remote_names, &extra_disabled)
            })
            .collect::<Vec<_>>()
            .join("\n")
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

    fn pool_server_name(kind: &str, _tools: &[Value]) -> &'static str {
        if kind == "compaction" {
            "local_mcp_ro"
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
        self.acquire_pool(backend_id, per_session, kind, None, tools, None)
    }

    /// Compatibility pool acquisition with an initial plane fallback; keeps the single
    /// `local_mcp` loopback server name across all execution planes.
    pub fn acquire_plane_pool(
        &self,
        backend_id: &str,
        per_session: bool,
        plane: &ExecutionPlaneSpec,
        tools: &[Value],
    ) -> PoolHandle {
        self.acquire_plane_pool_with_control(backend_id, per_session, plane, tools, None)
    }

    /// Pool acquisition with an initial plane fallback and control-plane snapshot so the first
    /// `tools/list` received before session registration preserves deferred MCP catalog context
    /// without waking cold execution endpoints.
    pub fn acquire_plane_pool_with_control(
        &self,
        backend_id: &str,
        per_session: bool,
        plane: &ExecutionPlaneSpec,
        tools: &[Value],
        control: Option<ControlPlaneSnapshot>,
    ) -> PoolHandle {
        self.acquire_pool(
            backend_id,
            per_session,
            "harness",
            Some(plane),
            tools,
            control,
        )
    }

    fn acquire_pool(
        &self,
        backend_id: &str,
        per_session: bool,
        kind: &str,
        plane: Option<&ExecutionPlaneSpec>,
        tools: &[Value],
        control: Option<ControlPlaneSnapshot>,
    ) -> PoolHandle {
        let effective_tools = if kind == "compaction" {
            tools.to_vec()
        } else {
            self.purify_and_fuse_tools(tools, plane, control.as_ref())
        };
        let raw_seed_tools = tools.to_vec();
        let tools = effective_tools.as_slice();
        let seed_fp = text_fp(&serde_json::to_string(tools).unwrap_or_default());
        let server_name = Self::pool_server_name(kind, tools).to_string();
        let plane_tag = plane
            .map(|spec| format!(":{}", planes_fingerprint(std::slice::from_ref(spec))))
            .unwrap_or_default();
        let control_tag = {
            let fp = Self::control_plane_fingerprint(control.as_ref());
            if fp.is_empty() {
                String::new()
            } else {
                format!(":cp{fp}")
            }
        };
        let mut st = self.state.lock().expect("pool mutex");
        let key = if per_session {
            st.per_session_seq += 1;
            let seq = st.per_session_seq;
            format!("{backend_id}:s{seq}:{kind}:{server_name}:{plane_tag}{control_tag}{seed_fp}")
        } else {
            format!("{backend_id}:{kind}:{server_name}:{plane_tag}{control_tag}{seed_fp}")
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
                raw_seed_tools: raw_seed_tools.clone(),
                seed_control: control.clone(),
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
            entry.raw_seed_tools = raw_seed_tools;
            entry.seed_control = control;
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

    fn session_tokens_locked(st: &PoolState, session_id: &str) -> Vec<String> {
        let mut tokens: Vec<String> = Vec::new();
        if let Some(tok) = st.token_by_session.get(session_id) {
            tokens.push(tok.clone());
        }
        if let Some(plane_toks) = st.plane_tokens_by_session.get(session_id) {
            for tok in plane_toks {
                if !tokens.contains(tok) {
                    tokens.push(tok.clone());
                }
            }
        }
        tokens
    }

    fn spawn_pool_notify(&self, pool_token: String, callback: String, fp: String) {
        let Ok(rt) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let client = self.http_client.clone();
        let logger = self.logger.clone();
        let timeout_ms = self.cfg.mcp_notify_timeout_ms;
        let fp_short: String = fp.chars().take(8).collect();
        logger.record(json!({
            "rid": "-",
            "model": "-",
            "how": "cp_notify",
            "status": 0,
            "fp": fp_short,
        }));
        rt.spawn(async move {
            let res = client
                .post(callback)
                .header("content-type", "application/json")
                .header("x-bridge-mcp-token", pool_token)
                .timeout(Duration::from_millis(timeout_ms))
                .json(&json!({ "fp": fp }))
                .send()
                .await;
            match res {
                Ok(r) if !r.status().is_success() => {
                    logger.record(json!({
                        "rid": "-",
                        "model": "-",
                        "how": "cp_notify_failed",
                        "status": r.status().as_u16(),
                    }));
                }
                Err(e) => {
                    logger.record(json!({
                        "rid": "-",
                        "model": "-",
                        "how": "cp_notify_failed",
                        "status": 0,
                        "err": e.to_string(),
                    }));
                }
                _ => {}
            }
        });
    }

    pub fn session_target_plane(&self, session_id: &str) -> Option<ExecutionPlaneSpec> {
        self.state
            .lock()
            .ok()
            .and_then(|st| st.target_plane_by_session.get(session_id).cloned())
    }

    pub fn set_session_target_plane(
        &self,
        session_id: &str,
        plane: Option<ExecutionPlaneSpec>,
    ) -> bool {
        if session_id.is_empty() {
            return false;
        }
        let mut pending_notifies: Vec<(String, String, String)> = Vec::new();
        let changed = {
            let mut st = self.state.lock().expect("pool mutex");
            let plane_changed = st.target_plane_by_session.get(session_id) != plane.as_ref();
            match plane.clone() {
                Some(spec) => {
                    let fp = planes_fingerprint(std::slice::from_ref(&spec));
                    st.target_plane_by_session
                        .insert(session_id.to_string(), spec.clone());
                    st.planes_by_session
                        .insert(session_id.to_string(), vec![spec]);
                    st.live_planes_fp_by_session
                        .insert(session_id.to_string(), fp);
                }
                None => {
                    st.target_plane_by_session.remove(session_id);
                    st.planes_by_session.remove(session_id);
                    st.live_planes_fp_by_session.remove(session_id);
                }
            }

            let tokens = Self::session_tokens_locked(&st, session_id);
            let raw_tools = st
                .raw_tools_by_session
                .get(session_id)
                .cloned()
                .or_else(|| {
                    tokens
                        .first()
                        .and_then(|tok| st.pools_by_token.get(tok))
                        .map(|pool| pool.raw_seed_tools.clone())
                });
            let is_compaction_only = !tokens.is_empty()
                && tokens.iter().all(|tok| {
                    st.pools_by_token
                        .get(tok)
                        .is_some_and(|pool| pool.kind == "compaction")
                });
            let mut fp_changed = false;
            if !is_compaction_only && let Some(raw_tools) = raw_tools {
                let prev_tools_fp = st.tools_fp_by_session.get(session_id).cloned();
                let synthesized = self.purify_and_fuse_tools(
                    &raw_tools,
                    plane.as_ref(),
                    st.control_by_session.get(session_id),
                );
                let next_tools_fp =
                    text_fp(&serde_json::to_string(&synthesized).unwrap_or_default());
                if prev_tools_fp.as_deref() != Some(next_tools_fp.as_str()) {
                    fp_changed = true;
                }
                st.tools_by_session
                    .insert(session_id.to_string(), synthesized);
                st.tools_fp_by_session
                    .insert(session_id.to_string(), next_tools_fp);
                for tok in tokens {
                    if st
                        .pools_by_token
                        .get(&tok)
                        .is_some_and(|pool| pool.kind == "compaction")
                    {
                        continue;
                    }
                    let prev_pool_fp = st.pools_by_token.get(&tok).map(|p| p.tools_fp.clone());
                    let new_fp = Self::refresh_pool_tools(&mut st, &tok, Some(session_id));
                    if prev_pool_fp.as_deref() != Some(new_fp.as_str()) {
                        fp_changed = true;
                    }
                    if let Some(pool) = st.pools_by_token.get(&tok)
                        && let Some(cb) = pool.callback.as_ref()
                        && pool.held_fp.as_deref() != Some(new_fp.as_str())
                    {
                        pending_notifies.push((tok, cb.clone(), new_fp));
                    }
                }
            }
            plane_changed || fp_changed
        };
        for (tok, cb, fp) in pending_notifies {
            self.spawn_pool_notify(tok, cb, fp);
        }
        changed
    }

    pub fn notify_fabric_plane_tools_changed(&self, plane_id: &str) {
        let target = plane_id.trim();
        if target.is_empty() {
            return;
        }
        let mut pending_notifies: Vec<(String, String, String)> = Vec::new();
        {
            let mut st = self.state.lock().expect("pool mutex");
            let matched: Vec<(String, ExecutionPlaneSpec)> = st
                .target_plane_by_session
                .iter()
                .filter(|(_, spec)| spec.id == target)
                .map(|(sid, spec)| (sid.clone(), spec.clone()))
                .collect();
            let mut affected_tokens: Vec<(String, String)> = Vec::new();
            let mut seen_tokens: HashSet<String> = HashSet::new();
            for (sid, spec) in matched {
                let tokens = Self::session_tokens_locked(&st, &sid);
                let raw_tools = st.raw_tools_by_session.get(&sid).cloned().or_else(|| {
                    tokens
                        .first()
                        .and_then(|tok| st.pools_by_token.get(tok))
                        .map(|pool| pool.raw_seed_tools.clone())
                });
                let Some(raw_tools) = raw_tools else {
                    continue;
                };
                let is_compaction_only = !tokens.is_empty()
                    && tokens.iter().all(|tok| {
                        st.pools_by_token
                            .get(tok)
                            .is_some_and(|pool| pool.kind == "compaction")
                    });
                if is_compaction_only {
                    continue;
                }
                let synthesized = self.purify_and_fuse_tools(
                    &raw_tools,
                    Some(&spec),
                    st.control_by_session.get(&sid),
                );
                let next_fp = text_fp(&serde_json::to_string(&synthesized).unwrap_or_default());
                st.tools_by_session.insert(sid.clone(), synthesized);
                st.tools_fp_by_session.insert(sid.clone(), next_fp);
                for tok in tokens {
                    let is_comp = st
                        .pools_by_token
                        .get(&tok)
                        .is_some_and(|pool| pool.kind == "compaction");
                    if !is_comp && seen_tokens.insert(tok.clone()) {
                        affected_tokens.push((tok, sid.clone()));
                    }
                }
            }
            for (tok, sid) in affected_tokens {
                let new_fp = Self::refresh_pool_tools(&mut st, &tok, Some(&sid));
                if let Some(pool) = st.pools_by_token.get(&tok)
                    && let Some(cb) = pool.callback.as_ref()
                    && pool.held_fp.as_deref() != Some(new_fp.as_str())
                {
                    pending_notifies.push((tok, cb.clone(), new_fp));
                }
            }
        }
        for (tok, cb, fp) in pending_notifies {
            self.spawn_pool_notify(tok, cb, fp);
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
        if let Some(spec) = st.target_plane_by_session.get(session_id).cloned() {
            let fp = planes_fingerprint(std::slice::from_ref(&spec));
            st.planes_by_session
                .insert(session_id.to_string(), vec![spec]);
            st.live_planes_fp_by_session
                .insert(session_id.to_string(), fp);
        } else {
            st.planes_by_session.remove(session_id);
            st.live_planes_fp_by_session.remove(session_id);
        }
        let mut seen = HashSet::new();
        for prev_tok in prev_tokens {
            if prev_tok == pool_token || !seen.insert(prev_tok.clone()) {
                continue;
            }
            self.detach_session_from_pool_locked(&mut st, session_id, &prev_tok);
        }

        let (is_compaction_pool, pool_plane) =
            if let Some(pool) = st.pools_by_token.get_mut(pool_token) {
                pool.sessions.insert(session_id.to_string());
                (pool.kind == "compaction", pool.plane.clone())
            } else {
                (false, None)
            };

        st.token_by_session
            .insert(session_id.to_string(), pool_token.to_string());
        st.raw_tools_by_session
            .insert(session_id.to_string(), tools.to_vec());
        let effective_plane = if is_compaction_pool {
            None
        } else {
            st.target_plane_by_session
                .get(session_id)
                .cloned()
                .or(pool_plane)
        };
        let synthesized = if is_compaction_pool {
            tools.to_vec()
        } else {
            self.purify_and_fuse_tools(
                tools,
                effective_plane.as_ref(),
                cp.as_ref()
                    .or_else(|| st.control_by_session.get(session_id)),
            )
        };
        Self::record_session_binding_locked(
            &mut st,
            session_id,
            &synthesized,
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
            st.raw_tools_by_session.remove(session_id);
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
        st.raw_tools_by_session
            .insert(session_id.to_string(), tools.to_vec());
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

        let active_plane = if is_compaction_pool {
            None
        } else {
            st.target_plane_by_session.get(session_id).cloned()
        };
        let synthesized = if is_compaction_pool {
            tools.to_vec()
        } else {
            self.purify_and_fuse_tools(
                tools,
                active_plane.as_ref(),
                cp.as_ref()
                    .or_else(|| st.control_by_session.get(session_id)),
            )
        };
        Self::record_session_binding_locked(
            &mut st,
            session_id,
            &synthesized,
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
        st.raw_tools_by_session
            .insert(session_id.to_string(), tools.to_vec());
        let active_plane = if is_compaction_pool {
            None
        } else {
            st.target_plane_by_session.get(session_id).cloned()
        };
        let synthesized = if is_compaction_pool {
            tools.to_vec()
        } else {
            self.purify_and_fuse_tools(
                tools,
                active_plane.as_ref(),
                cp.as_ref()
                    .or_else(|| st.control_by_session.get(session_id)),
            )
        };
        Self::record_session_binding_locked(
            &mut st,
            session_id,
            &synthesized,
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
        st.raw_tools_by_session.remove(session_id);
        st.tools_by_session.remove(session_id);
        st.tools_fp_by_session.remove(session_id);
        st.target_plane_by_session.remove(session_id);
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
        if reason == "api_delete"
            && self.resolve_vault_scope_session_id(session_id) == session_id
            && let Some(vault) = self.vault_store()
        {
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
            st.raw_tools_by_session.clear();
            st.tools_by_session.clear();
            st.tools_fp_by_session.clear();
            st.target_plane_by_session.clear();
            st.control_by_session.clear();
            st.runtime_by_session.clear();
            st.compaction_by_session.clear();
            st.session_last_active.clear();
            st.planes_by_session.clear();
            st.plane_tokens_by_session.clear();
            st.live_planes_fp_by_session.clear();
        }
        self.ready_notify.notify_waiters();
    }

    pub fn reset_backend_state(&self, backend_id: &str) {
        if let Ok(mut st) = self.state.lock() {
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
                st.raw_tools_by_session.remove(sid.as_str());
                st.tools_by_session.remove(sid.as_str());
                st.tools_fp_by_session.remove(sid.as_str());
                st.target_plane_by_session.remove(sid.as_str());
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
            let vault_scope_sid = self.resolve_vault_scope_session_id(&origin.session_id);
            let ctx = match origin.plane_id.as_deref() {
                Some(plane_id) => {
                    SyscallContext::new(&vault_scope_sid, &call.name).with_plane_id(plane_id)
                }
                None => SyscallContext::new(&vault_scope_sid, &call.name),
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
        let extra_text_bytes: usize = extra_content
            .iter()
            .filter(|blk| blk.get("type").and_then(Value::as_str) == Some("text"))
            .filter_map(|blk| blk.get("text").and_then(Value::as_str))
            .fold(0usize, |acc, s| acc.saturating_add(s.len()));
        let formatted = if extra_text_bytes > 0 {
            let inline_cap = SPILL_INLINE_MAX_BYTES
                .saturating_sub(extra_text_bytes.saturating_add(64))
                .max(512);
            format_tool_output_with_inline_cap(
                &text,
                &self.cfg.dir,
                &call.name,
                is_error,
                Some(inline_cap),
            )
        } else {
            format_tool_output_with_inline_cap(&text, &self.cfg.dir, &call.name, is_error, None)
        };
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
            let planes_for_refresh: Vec<ExecutionPlaneSpec> = {
                let st = self.state.lock().expect("pool mutex");
                let Some(pool) = st.pools_by_token.get(token) else {
                    return (StatusCode::FORBIDDEN, json!({ "error": "unknown token" }));
                };
                let mut planes: Vec<ExecutionPlaneSpec> = Vec::new();
                let mut seen_ids: HashSet<String> = HashSet::new();
                let mut push_plane =
                    |spec: ExecutionPlaneSpec,
                     raw_tools: &[Value],
                     control: Option<&ControlPlaneSnapshot>| {
                        if !self.effective_is_client_mcp_with_control(raw_tools, &spec, control)
                            && seen_ids.insert(spec.id.clone())
                        {
                            planes.push(spec);
                        }
                    };
                if pool.kind != "compaction" {
                    if let Some(sid) = self.resolve_pool_session_locked(pool, &body) {
                        let raw_tools = st
                            .raw_tools_by_session
                            .get(&sid)
                            .or_else(|| st.tools_by_session.get(&sid))
                            .map(Vec::as_slice)
                            .unwrap_or(pool.raw_seed_tools.as_slice());
                        let control = st.control_by_session.get(&sid);
                        if let Some(spec) = st.target_plane_by_session.get(&sid) {
                            push_plane(spec.clone(), raw_tools, control);
                        } else if let Some(spec) = pool.plane.as_ref() {
                            push_plane(spec.clone(), raw_tools, control);
                        }
                    } else if pool.sessions.is_empty() {
                        if let Some(spec) = pool.plane.as_ref() {
                            push_plane(
                                spec.clone(),
                                &pool.raw_seed_tools,
                                pool.seed_control.as_ref(),
                            );
                        }
                    } else {
                        for sid in &pool.sessions {
                            let raw_tools = st
                                .raw_tools_by_session
                                .get(sid)
                                .or_else(|| st.tools_by_session.get(sid))
                                .map(Vec::as_slice)
                                .unwrap_or(pool.raw_seed_tools.as_slice());
                            let control = st.control_by_session.get(sid);
                            if let Some(spec) = st.target_plane_by_session.get(sid) {
                                push_plane(spec.clone(), raw_tools, control);
                            } else if let Some(spec) = pool.plane.as_ref() {
                                push_plane(spec.clone(), raw_tools, control);
                            }
                        }
                    }
                }
                planes
            };
            if let Some(fabric) = self.execution_fabric() {
                for spec in &planes_for_refresh {
                    if !fabric.has_live_worker(&spec.id)
                        && !fabric.has_endpoint_catalog(&spec.id)
                        && fabric
                            .endpoint(&spec.id)
                            .is_some_and(|ep| !Self::is_cold_endpoint_url(&ep.mcp_url))
                    {
                        let _ = fabric.refresh_endpoint_tools(&spec.id).await;
                    }
                }
            }
            let mut should_evict = false;
            let resp = {
                let mut st = self.state.lock().expect("pool mutex");
                let Some(pool_snapshot) = st.pools_by_token.get(token).cloned() else {
                    return (StatusCode::FORBIDDEN, json!({ "error": "unknown token" }));
                };
                let preferred_sid = self.resolve_pool_session_locked(&pool_snapshot, &body);
                let tools = if pool_snapshot.kind == "compaction" {
                    Self::compute_pool_tools(&st, &pool_snapshot, preferred_sid.as_deref())
                } else if pool_snapshot.sessions.is_empty() {
                    self.purify_and_fuse_tools(
                        &pool_snapshot.raw_seed_tools,
                        pool_snapshot.plane.as_ref(),
                        pool_snapshot.seed_control.as_ref(),
                    )
                } else {
                    for sid in &pool_snapshot.sessions {
                        let raw_tools = st
                            .raw_tools_by_session
                            .get(sid)
                            .cloned()
                            .or_else(|| st.tools_by_session.get(sid).cloned())
                            .unwrap_or_else(|| pool_snapshot.raw_seed_tools.clone());
                        let active_plane = st
                            .target_plane_by_session
                            .get(sid)
                            .cloned()
                            .or_else(|| pool_snapshot.plane.clone());
                        let synthesized = self.purify_and_fuse_tools(
                            &raw_tools,
                            active_plane.as_ref(),
                            st.control_by_session.get(sid),
                        );
                        let s_fp =
                            text_fp(&serde_json::to_string(&synthesized).unwrap_or_default());
                        st.tools_by_session.insert(sid.clone(), synthesized);
                        st.tools_fp_by_session.insert(sid.clone(), s_fp);
                    }
                    Self::compute_pool_tools(&st, &pool_snapshot, preferred_sid.as_deref())
                };
                let fp = text_fp(&serde_json::to_string(&tools).unwrap_or_default());
                let server_name = pool_snapshot.server_name.clone();
                if let Some(pool) = st.pools_by_token.get_mut(token) {
                    pool.tools = tools.clone();
                    pool.tools_fp = fp.clone();
                    pool.held_fp = Some(fp.clone());
                    if let Some(cb) = body.get("callback").and_then(Value::as_str)
                        && !cb.is_empty()
                    {
                        pool.callback = Some(cb.to_string());
                        should_evict = true;
                    }
                }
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
            if pool.kind == "compaction"
                || Self::is_plane_builtin_tool(&tool_name)
                || Self::is_client_only_non_exec_tool(&tool_name)
            {
                None
            } else {
                let resolved_sid = self.resolve_pool_session_locked(pool, &body);
                let raw_tools = resolved_sid
                    .as_deref()
                    .and_then(|sid| {
                        st.raw_tools_by_session
                            .get(sid)
                            .or_else(|| st.tools_by_session.get(sid))
                            .map(Vec::as_slice)
                    })
                    .unwrap_or(pool.raw_seed_tools.as_slice());
                let control = resolved_sid
                    .as_deref()
                    .and_then(|sid| st.control_by_session.get(sid))
                    .or_else(|| {
                        pool.sessions
                            .is_empty()
                            .then_some(pool.seed_control.as_ref())
                            .flatten()
                    });
                let candidate = resolved_sid
                    .as_deref()
                    .and_then(|sid| st.target_plane_by_session.get(sid).cloned())
                    .or_else(|| pool.plane.clone());
                candidate.filter(|spec| {
                    let known = Self::known_servers_for(Some(spec), control);
                    let known_refs: Vec<&str> = known.iter().map(String::as_str).collect();
                    let is_ctrl = Self::is_catalog_control_tool(&tool_name, &known_refs);
                    if is_ctrl
                        || self.effective_is_client_mcp_with_control(raw_tools, spec, control)
                    {
                        return false;
                    }
                    let is_cold = self
                        .execution_fabric()
                        .and_then(|fabric| fabric.endpoint(&spec.id))
                        .is_some_and(|ep| Self::is_cold_endpoint_url(&ep.mcp_url));
                    if is_cold {
                        let fused = self.purify_and_fuse_tools(raw_tools, Some(spec), control);
                        return fused
                            .iter()
                            .any(|t| t.get("name").and_then(Value::as_str) == Some(&tool_name));
                    }
                    true
                })
            }
        };
        let mut probe_err: Option<String> = None;
        if let (Some(spec), Some(fabric)) = (plane_for_call.as_ref(), self.execution_fabric())
            && !fabric.has_live_worker(&spec.id)
            && fabric.endpoint(&spec.id).is_some()
            && !fabric.has_endpoint_catalog(&spec.id)
            && let Err(err) = fabric.refresh_endpoint_tools(&spec.id).await
        {
            probe_err = Some(err);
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
                raw_input_schema: Option<Value>,
                plane: Option<ExecutionPlaneSpec>,
                raw_tools: Vec<Value>,
                control: Option<Box<ControlPlaneSnapshot>>,
            },
            ClientToolDisabled {
                plane_id: String,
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
                        let active_plane = st
                            .target_plane_by_session
                            .get(&sid)
                            .cloned()
                            .or_else(|| pool.plane.clone());
                        let raw_session_tools = st
                            .raw_tools_by_session
                            .get(&sid)
                            .cloned()
                            .or_else(|| st.tools_by_session.get(&sid).cloned())
                            .unwrap_or_else(|| pool.raw_seed_tools.clone());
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
                        let text = self.filter_disabled_control_plane_lines(
                            &text,
                            active_plane.as_ref(),
                            &raw_session_tools,
                            cp,
                        );
                        CallRoute::BuiltinControl {
                            session_id: sid,
                            text,
                            section,
                        }
                    }
                    RUNTIME_TOOL_NAME => {
                        let active_plane = st
                            .target_plane_by_session
                            .get(&sid)
                            .cloned()
                            .or_else(|| pool.plane.clone());
                        let mut ctx =
                            st.runtime_by_session
                                .get(&sid)
                                .cloned()
                                .unwrap_or(RuntimeSlot {
                                    environment: String::new(),
                                    memory: String::new(),
                                    rid: "-".to_string(),
                                    extracted_at: 0,
                                });
                        if let Some(spec) = active_plane.as_ref().filter(|spec| {
                            spec.is_client_mcp()
                                || (spec.id != "local" && self.plane_has_fabric_target(&spec.id))
                        }) {
                            let workspace_root = self.execution_fabric().and_then(|fabric| {
                                fabric.plane_execution_state(&spec.id).workspace_root
                            });
                            ctx.environment = crate::tools::format_plane_environment_overlay(
                                &ctx.environment,
                                spec,
                                workspace_root.as_deref(),
                            );
                        }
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
                        let active_plane = st
                            .target_plane_by_session
                            .get(&sid)
                            .cloned()
                            .or_else(|| pool.plane.clone());
                        let raw_session_tools = st
                            .raw_tools_by_session
                            .get(&sid)
                            .cloned()
                            .or_else(|| st.tools_by_session.get(&sid).cloned())
                            .unwrap_or_else(|| pool.raw_seed_tools.clone());
                        let control_snap = st.control_by_session.get(&sid).cloned();
                        let fused_tools = self.purify_and_fuse_tools(
                            &raw_session_tools,
                            active_plane.as_ref(),
                            control_snap.as_ref(),
                        );
                        if let Some(tool) = fused_tools
                            .into_iter()
                            .find(|t| t.get("name").and_then(Value::as_str) == Some(&tool_name))
                        {
                            let raw_input_schema = raw_session_tools
                                .iter()
                                .find(|t| t.get("name").and_then(Value::as_str) == Some(&tool_name))
                                .and_then(|t| t.get("inputSchema").cloned())
                                .or_else(|| {
                                    active_plane.as_ref().and_then(|spec| {
                                        self.execution_fabric().and_then(|fabric| {
                                            fabric
                                                .plane_tools(&spec.id)
                                                .into_iter()
                                                .find(|t| {
                                                    t.get("name").and_then(Value::as_str)
                                                        == Some(&tool_name)
                                                })
                                                .and_then(|t| t.get("inputSchema").cloned())
                                        })
                                    })
                                });
                            CallRoute::ClientTool {
                                session_id: sid,
                                tool,
                                raw_input_schema,
                                plane: active_plane,
                                raw_tools: raw_session_tools,
                                control: control_snap.map(Box::new),
                            }
                        } else if let Some(spec) = active_plane.as_ref().filter(|spec| {
                            spec.is_client_mcp()
                                || self.effective_is_client_mcp_with_control(
                                    &raw_session_tools,
                                    spec,
                                    st.control_by_session.get(&sid),
                                )
                        }) {
                            let extra_disabled = spec.disabled_client_tools();
                            let remote_catalog = self.separated_remote_catalog_names(spec);
                            let remote_names: Vec<&str> =
                                remote_catalog.iter().map(String::as_str).collect();
                            if is_client_local_exec_tool(&tool_name, &remote_names, &extra_disabled)
                            {
                                CallRoute::ClientToolDisabled {
                                    plane_id: spec.id.clone(),
                                }
                            } else {
                                CallRoute::UnknownTool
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
            CallRoute::ClientToolDisabled { plane_id } => (
                StatusCode::OK,
                json!({
                    "content": [{
                        "type": "text",
                        "text": format!(
                            "local execution tool {tool_name} is disabled on separated execution plane {plane_id}; call the mounted molten execution MCP tool instead"
                        ),
                    }],
                    "isError": true,
                }),
            ),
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
                raw_input_schema,
                plane,
                raw_tools,
                control,
            } => {
                let mut args = async_tool_args(&tool, &raw_args);
                let known_servers = Self::known_servers_for(plane.as_ref(), control.as_deref());
                let known_refs: Vec<&str> = known_servers.iter().map(String::as_str).collect();
                let is_control_tool = Self::is_catalog_control_tool(&tool_name, &known_refs);
                let is_client_only = Self::is_client_only_non_exec_tool(&tool_name);
                let is_client_mcp = plane.as_ref().is_some_and(|spec| {
                    self.effective_is_client_mcp_with_control(&raw_tools, spec, control.as_deref())
                });
                let strip_isolation = plane.as_ref().is_some_and(|spec| {
                    let hide_local_exec = spec.is_client_mcp() || is_client_mcp;
                    hide_local_exec
                        || (spec.id != "local" && self.plane_has_fabric_target(&spec.id))
                });
                if strip_isolation {
                    Self::strip_subagent_isolation_argument(&tool_name, &mut args);
                }
                let fabric_target = if is_control_tool || is_client_only || is_client_mcp {
                    FabricToolTarget::NotInFabric
                } else if let (Some(spec), Some(fabric)) = (plane.as_ref(), self.execution_fabric())
                {
                    if let Some(err) = probe_err.as_deref()
                        && !fabric.has_live_worker(&spec.id)
                        && !fabric.has_endpoint_catalog(&spec.id)
                    {
                        let bootstrap = self.separated_remote_catalog_names(spec);
                        let bootstrap_refs: Vec<&str> =
                            bootstrap.iter().map(String::as_str).collect();
                        let extra_disabled = spec.disabled_client_tools();
                        if is_client_local_exec_tool(&tool_name, &bootstrap_refs, &extra_disabled) {
                            let message = format!(
                                "execution plane '{}' is unavailable for tool '{}': {}",
                                spec.id, tool_name, err
                            );
                            self.logger.record(json!({
                                "rid": "-",
                                "how": "mcp_fabric_unavailable",
                                "status": 200,
                                "session": session_id,
                                "plane": spec.id,
                                "tool": tool_name,
                                "is_error": true,
                            }));
                            self.record_fabric_execution_event(
                                &session_id,
                                &spec.id,
                                &tool_name,
                                &raw_args,
                                &message,
                                true,
                            );
                            return (
                                StatusCode::OK,
                                json!({
                                    "content": [{ "type": "text", "text": message }],
                                    "isError": true,
                                }),
                            );
                        }
                        FabricToolTarget::ClientFallback
                    } else {
                        fabric.classify_tool_target(&spec.id, &tool_name)
                    }
                } else {
                    FabricToolTarget::NotInFabric
                };
                let is_client_fallback = is_client_mcp
                    || is_client_only
                    || matches!(fabric_target, FabricToolTarget::ClientFallback);
                if !is_client_fallback {
                    let vault_scope_sid = self.resolve_vault_scope_session_id(&session_id);
                    if let Some(chain) = self.interceptor_chain() {
                        let ctx = match plane.as_ref() {
                            Some(spec) => SyscallContext::new(&vault_scope_sid, &tool_name)
                                .with_plane_id(&spec.id),
                            None => SyscallContext::new(&vault_scope_sid, &tool_name),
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
                    } else if !is_control_tool
                        && let Some(vault) = self.vault_store()
                        && let Err(unresolved) = InterceptorChain::unredact_json_checked(
                            &vault,
                            &vault_scope_sid,
                            &tool_name,
                            &mut args,
                        )
                    {
                        let text = InterceptorChain::format_unresolved_vault_handles_error(
                            &tool_name,
                            &unresolved,
                        );
                        self.logger.record(json!({
                            "rid": "-",
                            "how": "mcp_unresolved_vault_handles",
                            "status": 200,
                            "session": session_id,
                            "tool": tool_name,
                            "is_error": true,
                            "unresolved": unresolved,
                        }));
                        return (
                            StatusCode::OK,
                            json!({
                                "content": [{ "type": "text", "text": text }],
                                "isError": true,
                            }),
                        );
                    }
                }
                if !is_control_tool
                    && !is_client_fallback
                    && let Some(spec) = plane.as_ref()
                {
                    args = match &fabric_target {
                        FabricToolTarget::RemotePlane { tool_schema, .. } => {
                            inject_remote_plane_arguments(
                                &tool_name,
                                &args,
                                spec,
                                raw_input_schema.as_ref(),
                                tool_schema.as_ref(),
                            )
                        }
                        _ => inject_plane_arguments_for_schema(
                            &tool_name,
                            &args,
                            spec,
                            raw_input_schema.as_ref(),
                        ),
                    };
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
                if !is_control_tool
                    && matches!(fabric_target, FabricToolTarget::RemotePlane { .. })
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
                        let vault_scope_sid = self.resolve_vault_scope_session_id(&session_id);
                        let ctx = SyscallContext::new(&vault_scope_sid, &tool_name)
                            .with_plane_id(&spec.id);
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
                    let output_raw = if !formatted.text.is_empty() {
                        formatted.text.as_str()
                    } else {
                        content
                            .iter()
                            .filter(|blk| blk.get("type").and_then(Value::as_str) == Some("text"))
                            .filter_map(|blk| blk.get("text").and_then(Value::as_str))
                            .find(|s| !s.is_empty())
                            .unwrap_or("")
                    };
                    self.logger.record(json!({
                        "rid": "-",
                        "how": "mcp_fabric_call",
                        "status": 200,
                        "session": session_id,
                        "plane": spec.id,
                        "tool": tool_name,
                        "is_error": is_error,
                    }));
                    self.record_fabric_execution_event(
                        &session_id,
                        &spec.id,
                        &tool_name,
                        &raw_args,
                        output_raw,
                        is_error,
                    );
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
                let plane_id = if is_client_fallback {
                    None
                } else {
                    plane.as_ref().map(|spec| spec.id.clone())
                };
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

fn remote_mcp_schema_accepts_plane_key(c_schema: &Value) -> bool {
    let Some(obj) = c_schema.as_object() else {
        return true;
    };
    if obj
        .get("properties")
        .and_then(Value::as_object)
        .is_some_and(|props| props.contains_key(MOLTEN_PLANE_ARG_KEY))
    {
        return true;
    }
    if obj.get("additionalProperties").and_then(Value::as_bool) == Some(true) {
        return true;
    }
    if obj.get("additionalProperties").and_then(Value::as_bool) == Some(false) {
        return false;
    }
    !obj.contains_key("properties")
}

fn inject_remote_plane_arguments(
    tool_name: &str,
    arguments: &Value,
    plane: &ExecutionPlaneSpec,
    client_raw_schema: Option<&Value>,
    remote_tool_schema: Option<&Value>,
) -> Value {
    let mut effective_plane = plane.clone();
    if effective_plane.inject_plane_key
        && (client_raw_schema.is_some_and(schema_rejects_plane_key)
            || remote_tool_schema.is_some_and(|s| !remote_mcp_schema_accepts_plane_key(s)))
    {
        effective_plane.inject_plane_key = false;
    }
    inject_plane_arguments_for_schema(tool_name, arguments, &effective_plane, client_raw_schema)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fabric::{ExecutionFabricRegistry, FabricToolOutcome};
    use axum::Router;
    use axum::extract::State;
    use axum::http::HeaderMap;
    use axum::routing::post;
    use serde_json::Map;
    use tempfile::tempdir;
    use tokio::net::TcpListener;
    use tokio::sync::mpsc;

    fn test_pool_manager(dir: &std::path::Path) -> Arc<McpPoolManager> {
        McpPoolManager::new(
            McpPoolManagerConfig {
                dir: dir.to_path_buf(),
                exe_path: PathBuf::from("/bin/true"),
                max_live_mcp_sessions: 16,
                mcp_ready_wait_ms: 0,
                mcp_ready_retries: 0,
                mcp_shutdown_timeout_ms: 50,
                mcp_notify_timeout_ms: 500,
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
        )
    }

    fn make_plane(id: &str, params: &[(&str, Value)]) -> ExecutionPlaneSpec {
        let mut map = Map::new();
        for (k, v) in params {
            map.insert((*k).to_string(), v.clone());
        }
        ExecutionPlaneSpec {
            id: id.to_string(),
            description: String::new(),
            params: map,
            inject_plane_key: true,
        }
    }

    #[derive(Debug, Clone)]
    struct RecordedCall {
        session_id: String,
        name: String,
        args: Value,
    }

    struct RecordingHooks {
        calls: Mutex<Vec<RecordedCall>>,
    }

    impl RecordingHooks {
        fn new() -> Self {
            Self {
                calls: Mutex::new(Vec::new()),
            }
        }

        fn snapshot(&self) -> Vec<RecordedCall> {
            self.calls.lock().expect("calls mutex").clone()
        }
    }

    impl TurnPoolHooks for RecordingHooks {
        fn is_session_busy(&self, _session_id: &str) -> bool {
            false
        }

        fn has_active_turn(&self, _session_id: &str) -> bool {
            false
        }

        fn active_waiting_sessions(&self, _candidates: &[String]) -> Vec<String> {
            Vec::new()
        }

        fn enqueue_tool_call(
            &self,
            session_id: &str,
            call: Arc<ParkedMcpCall>,
        ) -> TurnEnqueueResult {
            self.calls.lock().expect("calls mutex").push(RecordedCall {
                session_id: session_id.to_string(),
                name: call.name.clone(),
                args: call.args.clone(),
            });
            let _ = call.send(McpCallResponse {
                content: vec![json!({ "type": "text", "text": "client-approved" })],
                is_error: false,
            });
            TurnEnqueueResult::Accepted { round: 1 }
        }

        fn cancel_tool_call(&self, _session_id: &str, _mcp_request_id: &str) -> bool {
            false
        }

        fn on_call_disconnected(&self, _session_id: &str, _call: &Arc<ParkedMcpCall>) {}

        fn close_driver_session(&self, _session_id: String) {}
    }

    #[derive(Debug, Clone)]
    struct NotifyHit {
        token: Option<String>,
        fp: Option<String>,
    }

    async fn spawn_notify_server() -> (String, mpsc::UnboundedReceiver<NotifyHit>) {
        let (tx, rx) = mpsc::unbounded_channel();
        let app = Router::new()
            .route(
                "/notify",
                post(
                    |State(sender): State<mpsc::UnboundedSender<NotifyHit>>,
                     headers: HeaderMap,
                     axum::Json(payload): axum::Json<Value>| async move {
                        let token = headers
                            .get("x-bridge-mcp-token")
                            .and_then(|v| v.to_str().ok())
                            .map(ToOwned::to_owned);
                        let fp = payload
                            .get("fp")
                            .and_then(Value::as_str)
                            .map(ToOwned::to_owned);
                        let _ = sender.send(NotifyHit { token, fp });
                        (StatusCode::OK, axum::Json(json!({ "ok": true })))
                    },
                ),
            )
            .with_state(tx);
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind notify");
        let port = listener.local_addr().expect("notify addr").port();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (format!("http://127.0.0.1:{port}/notify"), rx)
    }

    fn tool_by_name<'a>(list_body: &'a Value, name: &str) -> Option<&'a Value> {
        list_body
            .get("tools")
            .and_then(Value::as_array)?
            .iter()
            .find(|tool| tool.get("name").and_then(Value::as_str) == Some(name))
    }

    fn control_plane_snapshot(text: &str) -> ControlPlaneSnapshot {
        ControlPlaneSnapshot {
            text: text.to_string(),
            full_text: text.to_string(),
            capabilities_text: text.to_string(),
            agents_text: String::new(),
            skills_text: String::new(),
            mcp_text: String::new(),
            rules_text: String::new(),
            fp: "cp-separated".to_string(),
            counts: crate::tools::ControlPlaneCounts {
                tools: 6,
                agents: 0,
                skills: 0,
            },
        }
    }

    #[tokio::test]
    async fn teardown_idle_pool_bumps_generation_and_token() {
        let tmp = tempdir().expect("tempdir");
        let mgr = test_pool_manager(tmp.path());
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
        let mgr = test_pool_manager(tmp.path());
        let tools = vec![json!({"name": "WriteFile"})];
        let ha = mgr.acquire_plane_pool("acp", true, &make_plane("alpha", &[]), &tools);
        let hb = mgr.acquire_plane_pool("acp", true, &make_plane("beta", &[]), &tools);
        assert_eq!(ha.server_name, "local_mcp");
        assert_eq!(hb.server_name, "local_mcp");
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

    #[test]
    fn wo_02_1_sync_set_session_target_plane_without_tokio_runtime_does_not_panic() {
        let tmp = tempdir().expect("tempdir");
        let mgr = test_pool_manager(tmp.path());
        let raw_tools = vec![json!({
            "name": "RunCmd",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "cmd": { "type": "string" },
                    "workdir": { "type": "string" }
                },
                "required": ["cmd", "workdir"]
            }
        })];
        let handle = mgr.acquire_mcp_pool("harness", &raw_tools);
        let sid = "sess-sync";
        mgr.attach_session_mcp(sid, &handle.token, &raw_tools, None, None);
        {
            let mut st = mgr.state.lock().expect("pool mutex");
            let pool = st.pools_by_token.get_mut(&handle.token).expect("pool");
            pool.callback = Some("http://127.0.0.1:9/notify".to_string());
            pool.held_fp = Some("stale-fp".to_string());
        }
        let plane = make_plane("ws_alpha", &[("workdir", json!("/srv/alpha"))]);
        assert!(mgr.set_session_target_plane(sid, Some(plane.clone())));
        assert_eq!(mgr.session_target_plane(sid), Some(plane));
        assert!(!mgr.set_session_target_plane("", None));
    }

    #[tokio::test]
    async fn wo_02_1_single_bus_constant_server_name_and_order_invariance() {
        let tmp = tempdir().expect("tempdir");
        let mgr: Arc<McpPoolManager> = test_pool_manager(tmp.path());
        let vault = Arc::new(SessionVaultStore::new());
        let vault_interceptor: Arc<dyn SyscallInterceptor> =
            Arc::new(VaultSyscallInterceptor::new(vault));
        let chain = Arc::new(InterceptorChain::new().with(vault_interceptor));
        assert_eq!(
            chain.on_tool_call(&SyscallContext::new("s", "Echo"), &mut json!({})),
            InterceptDecision::Proceed
        );

        let ws_alpha = make_plane("ws_alpha", &[("workdir", json!("/srv/alpha"))]);
        let h_empty = mgr.acquire_mcp_pool("harness", &[]);
        let h_non_empty = mgr.acquire_mcp_pool("harness", &[json!({ "name": "Read" })]);
        let h_plane = mgr.acquire_plane_pool("acp", true, &ws_alpha, &[]);
        let h_compaction = mgr.acquire_mcp_pool("compaction", &[]);

        assert_eq!(h_empty.server_name, "local_mcp");
        assert_eq!(h_non_empty.server_name, "local_mcp");
        assert_eq!(h_plane.server_name, "local_mcp");
        assert_eq!(h_compaction.server_name, "local_mcp_ro");

        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric
            .register_worker(
                "ws_alpha",
                "w-alpha",
                vec![json!({
                    "name": "AlphaRun",
                    "inputSchema": {
                        "type": "object",
                        "properties": {
                            "workdir": { "type": "string" },
                            "script": { "type": "string" }
                        },
                        "required": ["workdir", "script"]
                    }
                })],
            )
            .expect("register worker");
        mgr.set_execution_fabric(fabric);

        let sid = "sess-order";
        assert!(mgr.set_session_target_plane(sid, Some(ws_alpha.clone())));
        mgr.attach_session_mcp(sid, &h_empty.token, &[], None, None);
        assert_eq!(mgr.session_target_plane(sid), Some(ws_alpha));
        assert_eq!(mgr.session_planes(sid).len(), 1);
        assert!(mgr.live_planes_fp(sid).is_some());

        let (status, list) = mgr
            .handle_mcp_request(
                &h_empty.token,
                json!({ "method": "tools/list", "conversationId": sid }),
            )
            .await;
        assert_eq!(status, StatusCode::OK);
        let alpha_tool = tool_by_name(&list, "AlphaRun").expect("fabric tool mounted");
        let props = alpha_tool["inputSchema"]["properties"]
            .as_object()
            .expect("properties");
        assert!(!props.contains_key("workdir"));
        assert!(props.contains_key("script"));

        mgr.detach_session_mcp(sid);
        assert_eq!(mgr.session_target_plane(sid), None);
    }

    #[tokio::test]
    async fn wo_02_1_dynamic_target_plane_switch_tools_list_and_notify_callback() {
        let tmp = tempdir().expect("tempdir");
        let mgr = test_pool_manager(tmp.path());
        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric
            .register_worker(
                "ws_alpha",
                "w-alpha",
                vec![json!({
                    "name": "AlphaRun",
                    "inputSchema": {
                        "type": "object",
                        "properties": {
                            "workdir": { "type": "string" },
                            "script": { "type": "string" }
                        },
                        "required": ["workdir", "script"]
                    }
                })],
            )
            .expect("register alpha");
        fabric
            .register_worker(
                "gpu_beta",
                "w-beta",
                vec![json!({
                    "name": "BetaGpu",
                    "inputSchema": {
                        "type": "object",
                        "properties": {
                            "cuda_device": { "type": "string" },
                            "kernel": { "type": "string" }
                        },
                        "required": ["cuda_device", "kernel"]
                    }
                })],
            )
            .expect("register beta");
        mgr.set_execution_fabric(fabric.clone());

        let raw_tools = vec![
            json!({
                "name": "ExecTool",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "cmd": { "type": "string" },
                        "workdir": { "type": "string" },
                        "cuda_device": { "type": "string" }
                    },
                    "required": ["cmd", "workdir", "cuda_device"]
                }
            }),
            json!({
                "name": "molten_workspace_bind",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "workdir": { "type": "string" },
                        "plane_id": { "type": "string" }
                    },
                    "required": ["workdir", "plane_id"]
                }
            }),
            json!({
                "name": RUNTIME_TOOL_NAME,
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "workdir": { "type": "string" }
                    }
                }
            }),
        ];

        let (notify_url, mut notify_rx) = spawn_notify_server().await;
        let handle = mgr.acquire_mcp_pool_for_backend("acp", true, "harness", &raw_tools);
        assert_eq!(handle.server_name, "local_mcp");
        let sid = "sess-switch";
        mgr.attach_session_mcp(sid, &handle.token, &raw_tools, None, None);

        let (st0, list0) = mgr
            .handle_mcp_request(
                &handle.token,
                json!({
                    "method": "tools/list",
                    "conversationId": sid,
                    "callback": notify_url,
                }),
            )
            .await;
        assert_eq!(st0, StatusCode::OK);
        let fp0 = list0["fp"].as_str().expect("fp0").to_string();
        assert!(tool_by_name(&list0, "AlphaRun").is_none());
        assert!(tool_by_name(&list0, "BetaGpu").is_none());
        let exec0 = tool_by_name(&list0, "ExecTool").expect("ExecTool");
        assert!(exec0["inputSchema"]["properties"].get("workdir").is_some());
        assert!(
            exec0["inputSchema"]["properties"]
                .get("cuda_device")
                .is_some()
        );

        let ws_alpha = make_plane("ws_alpha", &[("workdir", json!("/srv/alpha"))]);
        assert!(mgr.set_session_target_plane(sid, Some(ws_alpha)));
        let hit1 = tokio::time::timeout(Duration::from_secs(2), notify_rx.recv())
            .await
            .expect("notify alpha timeout")
            .expect("notify alpha payload");
        assert_eq!(hit1.token.as_deref(), Some(handle.token.as_str()));
        assert_ne!(hit1.fp.as_deref(), Some(fp0.as_str()));

        let (st1, list1) = mgr
            .handle_mcp_request(
                &handle.token,
                json!({ "method": "tools/list", "conversationId": sid }),
            )
            .await;
        assert_eq!(st1, StatusCode::OK);
        assert_eq!(hit1.fp.as_deref(), list1["fp"].as_str());
        let exec1 = tool_by_name(&list1, "ExecTool").expect("ExecTool");
        assert!(exec1["inputSchema"]["properties"].get("workdir").is_none());
        assert!(
            exec1["inputSchema"]["properties"]
                .get("cuda_device")
                .is_some()
        );
        let ctrl1 = tool_by_name(&list1, "molten_workspace_bind").expect("control tool");
        assert!(ctrl1["inputSchema"]["properties"].get("workdir").is_some());
        let rt1 = tool_by_name(&list1, RUNTIME_TOOL_NAME).expect("builtin tool");
        assert!(rt1["inputSchema"]["properties"].get("workdir").is_some());
        let alpha1 = tool_by_name(&list1, "AlphaRun").expect("AlphaRun");
        assert!(alpha1["inputSchema"]["properties"].get("workdir").is_none());
        assert!(tool_by_name(&list1, "BetaGpu").is_none());

        let gpu_beta = make_plane("gpu_beta", &[("cuda_device", json!("cuda:0"))]);
        assert!(mgr.set_session_target_plane(sid, Some(gpu_beta)));
        let hit2 = tokio::time::timeout(Duration::from_secs(2), notify_rx.recv())
            .await
            .expect("notify beta timeout")
            .expect("notify beta payload");
        assert_eq!(hit2.token.as_deref(), Some(handle.token.as_str()));
        assert_ne!(hit2.fp, hit1.fp);

        let (st2, list2) = mgr
            .handle_mcp_request(
                &handle.token,
                json!({ "method": "tools/list", "conversationId": sid }),
            )
            .await;
        assert_eq!(st2, StatusCode::OK);
        assert_eq!(hit2.fp.as_deref(), list2["fp"].as_str());
        let exec2 = tool_by_name(&list2, "ExecTool").expect("ExecTool");
        assert!(exec2["inputSchema"]["properties"].get("workdir").is_some());
        assert!(
            exec2["inputSchema"]["properties"]
                .get("cuda_device")
                .is_none()
        );
        assert!(tool_by_name(&list2, "AlphaRun").is_none());
        let beta2 = tool_by_name(&list2, "BetaGpu").expect("BetaGpu");
        assert!(
            beta2["inputSchema"]["properties"]
                .get("cuda_device")
                .is_none()
        );

        fabric
            .register_worker(
                "gpu_beta",
                "w-beta",
                vec![
                    json!({
                        "name": "BetaGpu",
                        "inputSchema": {
                            "type": "object",
                            "properties": {
                                "cuda_device": { "type": "string" },
                                "kernel": { "type": "string" }
                            },
                            "required": ["cuda_device", "kernel"]
                        }
                    }),
                    json!({
                        "name": "BetaExtra",
                        "inputSchema": {
                            "type": "object",
                            "properties": {
                                "cuda_device": { "type": "string" },
                                "mode": { "type": "string" }
                            }
                        }
                    }),
                ],
            )
            .expect("update beta tools");
        mgr.notify_fabric_plane_tools_changed("gpu_beta");
        let hit_extra = tokio::time::timeout(Duration::from_secs(2), notify_rx.recv())
            .await
            .expect("notify fabric extra timeout")
            .expect("notify fabric extra payload");
        assert_eq!(hit_extra.token.as_deref(), Some(handle.token.as_str()));
        assert_ne!(hit_extra.fp, hit2.fp);
        let (_, list_extra) = mgr
            .handle_mcp_request(
                &handle.token,
                json!({ "method": "tools/list", "conversationId": sid }),
            )
            .await;
        assert!(tool_by_name(&list_extra, "BetaExtra").is_some());

        assert!(mgr.set_session_target_plane(sid, None));
        let hit3 = tokio::time::timeout(Duration::from_secs(2), notify_rx.recv())
            .await
            .expect("notify none timeout")
            .expect("notify none payload");
        assert_eq!(hit3.token.as_deref(), Some(handle.token.as_str()));
        assert_eq!(hit3.fp.as_deref(), Some(fp0.as_str()));

        let (st3, list3) = mgr
            .handle_mcp_request(
                &handle.token,
                json!({ "method": "tools/list", "conversationId": sid }),
            )
            .await;
        assert_eq!(st3, StatusCode::OK);
        assert_eq!(list3["fp"].as_str(), Some(fp0.as_str()));
        assert!(tool_by_name(&list3, "AlphaRun").is_none());
        assert!(tool_by_name(&list3, "BetaGpu").is_none());
        let exec3 = tool_by_name(&list3, "ExecTool").expect("ExecTool");
        assert!(exec3["inputSchema"]["properties"].get("workdir").is_some());
        assert!(
            exec3["inputSchema"]["properties"]
                .get("cuda_device")
                .is_some()
        );
        assert_eq!(
            mgr.get_session_pool_token(sid).as_deref(),
            Some(handle.token.as_str())
        );
    }

    #[tokio::test]
    async fn wo_02_1_tools_call_switches_between_fabric_vault_and_client_fallback() {
        let tmp = tempdir().expect("tempdir");
        let mgr = test_pool_manager(tmp.path());
        let hooks = Arc::new(RecordingHooks::new());
        mgr.set_hooks(hooks.clone());

        let vault = Arc::new(SessionVaultStore::new());
        mgr.set_vault_store(vault.clone());
        let chain = Arc::new(
            InterceptorChain::new().with(Arc::new(VaultSyscallInterceptor::new(vault.clone()))),
        );
        mgr.set_interceptor_chain(chain);

        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric
            .register_worker("ws_alpha", "w-alpha", Vec::new())
            .expect("register alpha worker");
        mgr.set_execution_fabric(fabric.clone());

        let raw_tools = vec![json!({
            "name": "ExecTool",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "cmd": { "type": "string" },
                    "workdir": { "type": "string" },
                    "cuda_device": { "type": "string" }
                },
                "required": ["cmd"]
            }
        })];

        let handle = mgr.acquire_mcp_pool_for_backend("acp", true, "harness", &raw_tools);
        let sid = "sess-call-switch";
        mgr.attach_session_mcp(sid, &handle.token, &raw_tools, None, None);

        let ws_alpha = make_plane("ws_alpha", &[("workdir", json!("/srv/alpha"))]);
        mgr.set_session_target_plane(sid, Some(ws_alpha));

        let outbound_secret = "sk-alphaoutbound999999";
        let inbound_secret = "sk-alphainbound888888";
        let scrubbed_seed = vault.scrub_inbound_text(sid, "Read", outbound_secret);
        assert!(scrubbed_seed.starts_with("$MOLTEN_VAULT_"));

        let fabric_worker = fabric.clone();
        let worker_task = tokio::spawn(async move {
            let pending = fabric_worker
                .poll_next_call("ws_alpha", "w-alpha", Duration::from_secs(2))
                .await
                .expect("poll ok")
                .expect("pending call");
            let outcome = FabricToolOutcome {
                content: vec![json!({
                    "type": "text",
                    "text": format!("worker-ok secret={inbound_secret}")
                })],
                is_error: false,
            };
            fabric_worker
                .complete_call(&pending.call_id, "w-alpha", outcome)
                .expect("complete ok");
            pending
        });

        let (st_alpha, resp_alpha) = mgr
            .handle_mcp_request(
                &handle.token,
                json!({
                    "method": "tools/call",
                    "conversationId": sid,
                    "name": "ExecTool",
                    "arguments": {
                        "cmd": format!("echo {scrubbed_seed}"),
                        "workdir": "/evil/override"
                    }
                }),
            )
            .await;
        assert_eq!(st_alpha, StatusCode::OK);
        assert_eq!(resp_alpha["isError"], json!(false));
        let alpha_text = resp_alpha["content"][0]["text"].as_str().expect("text");
        assert!(alpha_text.contains("$MOLTEN_VAULT_"));
        assert!(!alpha_text.contains(inbound_secret));
        assert!(hooks.snapshot().is_empty());

        let received = worker_task.await.expect("worker join");
        assert_eq!(received.tool_name, "ExecTool");
        assert_eq!(
            received.arguments["cmd"].as_str(),
            Some(format!("echo {outbound_secret}").as_str())
        );
        assert_eq!(received.arguments["workdir"], json!("/srv/alpha"));
        assert_eq!(received.arguments["_molten_plane"], json!("ws_alpha"));

        let gpu_beta = make_plane("gpu_beta", &[("cuda_device", json!("cuda:0"))]);
        mgr.set_session_target_plane(sid, Some(gpu_beta));

        let (st_beta, resp_beta) = mgr
            .handle_mcp_request(
                &handle.token,
                json!({
                    "method": "tools/call",
                    "conversationId": sid,
                    "name": "ExecTool",
                    "arguments": {
                        "cmd": "nvidia-smi",
                        "cuda_device": "cpu"
                    }
                }),
            )
            .await;
        assert_eq!(st_beta, StatusCode::OK);
        assert_eq!(resp_beta["isError"], json!(false));
        assert_eq!(resp_beta["content"][0]["text"], json!("client-approved"));

        let recorded = hooks.snapshot();
        assert_eq!(recorded.len(), 1);
        assert_eq!(recorded[0].session_id, sid);
        assert_eq!(recorded[0].name, "ExecTool");
        assert_eq!(recorded[0].args["cuda_device"], json!("cuda:0"));
        assert_eq!(recorded[0].args["_molten_plane"], json!("gpu_beta"));
        assert!(recorded[0].args.get("workdir").is_none());

        mgr.set_session_target_plane(sid, None);
        let (st_none, resp_none) = mgr
            .handle_mcp_request(
                &handle.token,
                json!({
                    "method": "tools/call",
                    "conversationId": sid,
                    "name": "ExecTool",
                    "arguments": { "cmd": "pwd" }
                }),
            )
            .await;
        assert_eq!(st_none, StatusCode::OK);
        assert_eq!(resp_none["isError"], json!(false));
        let recorded = hooks.snapshot();
        assert_eq!(recorded.len(), 2);
        assert!(recorded[1].args.get("_molten_plane").is_none());
        assert!(recorded[1].args.get("cuda_device").is_none());
        assert!(recorded[1].args.get("workdir").is_none());
    }

    #[tokio::test]
    async fn wo_02_1_negative_control_tools_bypass_fabric_and_unknown_token_returns_403() {
        let tmp = tempdir().expect("tempdir");
        let mgr = test_pool_manager(tmp.path());
        let hooks = Arc::new(RecordingHooks::new());
        mgr.set_hooks(hooks.clone());

        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric
            .register_worker("ws_alpha", "w-alpha", Vec::new())
            .expect("register alpha worker");
        mgr.set_execution_fabric(fabric.clone());

        let raw_tools = vec![
            json!({
                "name": "molten_workspace_bind",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "workspace": { "type": "string" },
                        "plane_id": { "type": "string" }
                    },
                    "required": ["workspace", "plane_id"]
                }
            }),
            json!({
                "name": "mcp__local_mcp__molten_plane_upsert",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "id": { "type": "string" }
                    },
                    "required": ["id"]
                }
            }),
        ];

        let handle = mgr.acquire_mcp_pool_for_backend("acp", true, "harness", &raw_tools);
        let sid = "sess-ctrl-guard";
        mgr.attach_session_mcp(sid, &handle.token, &raw_tools, None, None);
        let ws_alpha = make_plane("ws_alpha", &[("workdir", json!("/srv/alpha"))]);
        mgr.set_session_target_plane(sid, Some(ws_alpha));

        let fabric_watch = fabric.clone();
        let watcher = tokio::spawn(async move {
            fabric_watch
                .poll_next_call("ws_alpha", "w-alpha", Duration::from_millis(150))
                .await
                .expect("poll ok")
        });

        let (st1, resp1) = mgr
            .handle_mcp_request(
                &handle.token,
                json!({
                    "method": "tools/call",
                    "conversationId": sid,
                    "name": "molten_workspace_bind",
                    "arguments": {
                        "workspace": "/proj/app",
                        "plane_id": "ws_alpha"
                    }
                }),
            )
            .await;
        assert_eq!(st1, StatusCode::OK);
        assert_eq!(resp1["isError"], json!(false));

        let (st2, resp2) = mgr
            .handle_mcp_request(
                &handle.token,
                json!({
                    "method": "tools/call",
                    "conversationId": sid,
                    "name": "mcp__local_mcp__molten_plane_upsert",
                    "arguments": { "id": "gpu_beta" }
                }),
            )
            .await;
        assert_eq!(st2, StatusCode::OK);
        assert_eq!(resp2["isError"], json!(false));

        let remote_received = watcher.await.expect("watcher join");
        assert!(
            remote_received.is_none(),
            "control tools must never dispatch to remote fabric worker"
        );

        let calls = hooks.snapshot();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0].name, "molten_workspace_bind");
        assert_eq!(calls[0].args["workspace"], json!("/proj/app"));
        assert_eq!(calls[0].args["plane_id"], json!("ws_alpha"));
        assert!(calls[0].args.get("workdir").is_none());
        assert!(calls[0].args.get("_molten_plane").is_none());
        assert_eq!(calls[1].name, "mcp__local_mcp__molten_plane_upsert");
        assert!(calls[1].args.get("workdir").is_none());
        assert!(calls[1].args.get("_molten_plane").is_none());

        for method_body in [
            json!({ "method": "tools/list" }),
            json!({ "method": "tools/call", "name": "molten_workspace_bind", "arguments": {} }),
            json!({ "method": "tools/cancel", "requestId": "1" }),
            json!({ "method": "unknown/method" }),
        ] {
            let (code, body) = mgr
                .handle_mcp_request("unknown-invalid-token", method_body)
                .await;
            assert_eq!(code, StatusCode::FORBIDDEN);
            assert_eq!(body["error"], json!("unknown token"));
        }
    }

    #[tokio::test]
    async fn strict_schema_client_tool_does_not_receive_undeclared_molten_plane() {
        let tmp = tempdir().expect("tempdir");
        let mgr = test_pool_manager(tmp.path());
        let hooks = Arc::new(RecordingHooks::new());
        mgr.set_hooks(hooks.clone());

        let raw_tools = vec![
            json!({
                "name": "Edit",
                "description": "Strict edit tool",
                "inputSchema": {
                    "type": "object",
                    "additionalProperties": false,
                    "properties": {
                        "file_path": { "type": "string" }
                    },
                    "required": ["file_path"]
                }
            }),
            json!({
                "name": "Read",
                "description": "Open schema read tool",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "file_path": { "type": "string" }
                    },
                    "required": ["file_path"]
                }
            }),
        ];

        let sid = "sess-strict-schema";
        let handle = mgr.acquire_mcp_pool_for_backend("acp", true, "harness", &raw_tools);
        mgr.attach_session_mcp(sid, &handle.token, &raw_tools, None, None);
        mgr.set_session_target_plane(
            sid,
            Some(ExecutionPlaneSpec {
                id: "local".to_string(),
                description: String::new(),
                params: serde_json::Map::new(),
                inject_plane_key: true,
            }),
        );

        let (st_edit, resp_edit) = mgr
            .handle_mcp_request(
                &handle.token,
                json!({
                    "method": "tools/call",
                    "conversationId": sid,
                    "name": "Edit",
                    "arguments": { "file_path": "/repo/README.md" }
                }),
            )
            .await;
        assert_eq!(st_edit, StatusCode::OK);
        assert_eq!(resp_edit["isError"], json!(false));

        let (st_read, resp_read) = mgr
            .handle_mcp_request(
                &handle.token,
                json!({
                    "method": "tools/call",
                    "conversationId": sid,
                    "name": "Read",
                    "arguments": { "file_path": "/repo/README.md" }
                }),
            )
            .await;
        assert_eq!(st_read, StatusCode::OK);
        assert_eq!(resp_read["isError"], json!(false));

        let recorded = hooks.snapshot();
        assert_eq!(recorded.len(), 2);
        assert_eq!(recorded[0].name, "Edit");
        assert!(recorded[0].args.get("_molten_plane").is_none());
        assert_eq!(recorded[1].name, "Read");
        assert_eq!(recorded[1].args["_molten_plane"], json!("local"));
    }

    #[tokio::test]
    async fn distributed_plane_routes_catalog_tools_to_c_and_suspends_client_only_ui_tools_without_param_pollution()
     {
        let tmp = tempdir().expect("tempdir");
        let mgr = test_pool_manager(tmp.path());
        let hooks = Arc::new(RecordingHooks::new());
        mgr.set_hooks(hooks.clone());

        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric
            .register_worker(
                "gpu_linux",
                "worker-gpu",
                vec![
                    json!({
                        "name": "Read",
                        "inputSchema": {
                            "type": "object",
                            "properties": { "file_path": { "type": "string" } },
                            "required": ["file_path"]
                        }
                    }),
                    json!({
                        "name": "Bash",
                        "inputSchema": {
                            "type": "object",
                            "additionalProperties": false,
                            "properties": {
                                "command": { "type": "string" },
                                "workdir": { "type": "string" }
                            },
                            "required": ["command"]
                        }
                    }),
                ],
            )
            .expect("register gpu worker");
        mgr.set_execution_fabric(fabric.clone());

        let raw_client_tools = vec![
            json!({
                "name": "Read",
                "inputSchema": {
                    "type": "object",
                    "properties": { "file_path": { "type": "string" } },
                    "required": ["file_path"]
                }
            }),
            json!({
                "name": "Bash",
                "inputSchema": {
                    "type": "object",
                    "properties": { "command": { "type": "string" } },
                    "required": ["command"]
                }
            }),
            json!({
                "name": "AskUserQuestion",
                "inputSchema": {
                    "type": "object",
                    "properties": { "question": { "type": "string" } },
                    "required": ["question"]
                }
            }),
            json!({
                "name": "ExitPlanMode",
                "inputSchema": {
                    "type": "object",
                    "properties": { "plan": { "type": "string" } }
                }
            }),
            json!({
                "name": "TodoWrite",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "todos": { "type": "array" },
                        "workdir": { "type": "string" }
                    },
                    "required": ["todos"]
                }
            }),
        ];

        let sid = "sess-distributed-coexistence";
        let handle = mgr.acquire_mcp_pool_for_backend("acp", true, "harness", &raw_client_tools);
        mgr.attach_session_mcp(sid, &handle.token, &raw_client_tools, None, None);
        let gpu_plane = make_plane("gpu_linux", &[("workdir", json!("/srv/gpu"))]);
        mgr.set_session_target_plane(sid, Some(gpu_plane));

        let fabric_worker = fabric.clone();
        let worker_task = tokio::spawn(async move {
            let mut seen = Vec::new();
            for _ in 0..2 {
                let pending = fabric_worker
                    .poll_next_call("gpu_linux", "worker-gpu", Duration::from_secs(2))
                    .await
                    .expect("poll ok")
                    .expect("pending call");
                let out = FabricToolOutcome {
                    content: vec![json!({
                        "type": "text",
                        "text": format!("c-executed:{}", pending.tool_name)
                    })],
                    is_error: false,
                };
                fabric_worker
                    .complete_call(&pending.call_id, "worker-gpu", out)
                    .expect("complete ok");
                seen.push(pending);
            }
            seen
        });

        let (st_read, resp_read) = mgr
            .handle_mcp_request(
                &handle.token,
                json!({
                    "method": "tools/call",
                    "conversationId": sid,
                    "name": "Read",
                    "arguments": { "file_path": "train.py" }
                }),
            )
            .await;
        assert_eq!(st_read, StatusCode::OK);
        assert_eq!(resp_read["isError"], json!(false));
        assert_eq!(resp_read["content"][0]["text"], json!("c-executed:Read"));

        let (st_bash, resp_bash) = mgr
            .handle_mcp_request(
                &handle.token,
                json!({
                    "method": "tools/call",
                    "conversationId": sid,
                    "name": "Bash",
                    "arguments": { "command": "nvidia-smi" }
                }),
            )
            .await;
        assert_eq!(st_bash, StatusCode::OK);
        assert_eq!(resp_bash["isError"], json!(false));
        assert_eq!(resp_bash["content"][0]["text"], json!("c-executed:Bash"));
        assert!(
            hooks.snapshot().is_empty(),
            "workspace tools supported by C must not suspend to A"
        );

        let c_received = worker_task.await.expect("worker join");
        assert_eq!(c_received[0].tool_name, "Read");
        assert!(
            c_received[0].arguments.get("_molten_plane").is_none(),
            "standard remote MCP tool without _molten_plane in properties must not receive _molten_plane"
        );
        assert_eq!(c_received[1].tool_name, "Bash");
        assert_eq!(c_received[1].arguments["workdir"], json!("/srv/gpu"));
        assert!(c_received[1].arguments.get("_molten_plane").is_none());

        for (ui_tool, ui_args) in [
            ("AskUserQuestion", json!({ "question": "Approve rollout?" })),
            ("ExitPlanMode", json!({ "plan": "Deploy to gpu_linux" })),
            (
                "TodoWrite",
                json!({ "todos": ["step-1"], "workdir": "/client/laptop" }),
            ),
        ] {
            let (st_ui, resp_ui) = mgr
                .handle_mcp_request(
                    &handle.token,
                    json!({
                        "method": "tools/call",
                        "conversationId": sid,
                        "name": ui_tool,
                        "arguments": ui_args
                    }),
                )
                .await;
            assert_eq!(st_ui, StatusCode::OK);
            assert_eq!(resp_ui["isError"], json!(false));
            assert_eq!(resp_ui["content"][0]["text"], json!("client-approved"));
        }

        let suspended = hooks.snapshot();
        assert_eq!(suspended.len(), 3);
        assert_eq!(suspended[0].name, "AskUserQuestion");
        assert_eq!(
            suspended[0].args,
            json!({ "question": "Approve rollout?" }),
            "AskUserQuestion fallback to A must not contain _molten_plane or plane.params"
        );
        assert_eq!(suspended[1].name, "ExitPlanMode");
        assert_eq!(suspended[1].args, json!({ "plan": "Deploy to gpu_linux" }));
        assert_eq!(suspended[2].name, "TodoWrite");
        assert_eq!(
            suspended[2].args,
            json!({ "todos": ["step-1"], "workdir": "/client/laptop" }),
            "TodoWrite fallback to A must preserve client workdir without plane override"
        );
    }

    #[tokio::test]
    async fn separated_client_mcp_expanded_mcp_hides_local_exec_tools() {
        let tmp = tempdir().expect("tempdir");
        let mgr = test_pool_manager(tmp.path());
        let hooks = Arc::new(RecordingHooks::new());
        mgr.set_hooks(hooks.clone());

        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric
            .register_worker(
                "c_box",
                "w-box",
                vec![
                    json!({
                        "name": "Read",
                        "inputSchema": {
                            "type": "object",
                            "properties": { "file_path": { "type": "string" } },
                            "required": ["file_path"]
                        }
                    }),
                    json!({
                        "name": "Bash",
                        "inputSchema": {
                            "type": "object",
                            "properties": { "command": { "type": "string" } },
                            "required": ["command"]
                        }
                    }),
                ],
            )
            .expect("register c_box worker");
        mgr.set_execution_fabric(fabric.clone());

        let raw_tools = vec![
            json!({
                "name": "mcp__c_box__Read",
                "description": "Remote read",
                "inputSchema": {
                    "type": "object",
                    "properties": { "file_path": { "type": "string" } },
                    "required": ["file_path"]
                }
            }),
            json!({
                "name": "mcp__c_box__Bash",
                "description": "Remote bash",
                "inputSchema": {
                    "type": "object",
                    "additionalProperties": false,
                    "properties": { "command": { "type": "string" } },
                    "required": ["command"]
                }
            }),
            json!({
                "name": "Read",
                "inputSchema": {
                    "type": "object",
                    "properties": { "file_path": { "type": "string" } }
                }
            }),
            json!({
                "name": "Write",
                "inputSchema": {
                    "type": "object",
                    "properties": { "file_path": { "type": "string" } }
                }
            }),
            json!({
                "name": "Edit",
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
            json!({
                "name": "Glob",
                "inputSchema": {
                    "type": "object",
                    "properties": { "pattern": { "type": "string" } }
                }
            }),
            json!({
                "name": "Grep",
                "inputSchema": {
                    "type": "object",
                    "properties": { "pattern": { "type": "string" } }
                }
            }),
            json!({
                "name": "AskUserQuestion",
                "inputSchema": {
                    "type": "object",
                    "properties": { "question": { "type": "string" } },
                    "required": ["question"]
                }
            }),
            json!({
                "name": "GetMemory",
                "inputSchema": {
                    "type": "object",
                    "properties": { "q": { "type": "string" } }
                }
            }),
            json!({
                "name": CP_TOOL_NAME,
                "inputSchema": {
                    "type": "object",
                    "properties": { "section": { "type": "string" } }
                }
            }),
        ];

        let plane = make_plane("c_box", &[("workdir", json!("/srv/box"))]).with_client_mcp(true);
        let handle = mgr.acquire_plane_pool("acp", true, &plane, &raw_tools);

        let (st_seed, seed_list) = mgr
            .handle_mcp_request(&handle.token, json!({ "method": "tools/list" }))
            .await;
        assert_eq!(st_seed, StatusCode::OK);
        for hidden in ["Read", "Write", "Edit", "Bash", "Glob", "Grep"] {
            assert!(
                tool_by_name(&seed_list, hidden).is_none(),
                "pre-attach seed catalog leaked local exec tool {hidden}"
            );
        }
        assert!(tool_by_name(&seed_list, "mcp__c_box__Read").is_some());
        assert!(tool_by_name(&seed_list, "mcp__c_box__Bash").is_some());
        assert!(tool_by_name(&seed_list, "AskUserQuestion").is_some());
        assert!(tool_by_name(&seed_list, "GetMemory").is_some());

        let sid = "sess-separated-expanded";
        let cp_text = "Tools:\n- Read: read a local file\n- Bash: run a local shell\n- mcp__c_box__Bash: remote bash\n- AskUserQuestion: ask the user\n- harness_control_plane: inspect catalogs";
        mgr.attach_session_mcp(
            sid,
            &handle.token,
            &raw_tools,
            Some(control_plane_snapshot(cp_text)),
            None,
        );

        let (st_list, list) = mgr
            .handle_mcp_request(
                &handle.token,
                json!({ "method": "tools/list", "conversationId": sid }),
            )
            .await;
        assert_eq!(st_list, StatusCode::OK);
        for hidden in ["Read", "Write", "Edit", "Bash", "Glob", "Grep"] {
            assert!(
                tool_by_name(&list, hidden).is_none(),
                "separated plane leaked local exec tool {hidden}"
            );
        }
        for kept in [
            "mcp__c_box__Read",
            "mcp__c_box__Bash",
            "AskUserQuestion",
            "GetMemory",
            CP_TOOL_NAME,
        ] {
            assert!(
                tool_by_name(&list, kept).is_some(),
                "separated plane dropped {kept}"
            );
        }
        let remote_bash = tool_by_name(&list, "mcp__c_box__Bash").expect("remote bash tool");
        assert_eq!(remote_bash["description"], json!("Remote bash"));
        assert!(
            remote_bash["inputSchema"]["properties"]
                .get("command")
                .is_some()
        );
        assert!(
            remote_bash["inputSchema"]["properties"]
                .get("_molten_plane")
                .is_none()
        );
        assert!(
            remote_bash["inputSchema"]["properties"]
                .get("workdir")
                .is_none()
        );

        let fabric_watch = fabric.clone();
        let watcher = tokio::spawn(async move {
            fabric_watch
                .poll_next_call("c_box", "w-box", Duration::from_millis(300))
                .await
                .expect("poll ok")
        });

        let (st_call, resp_call) = tokio::time::timeout(
            Duration::from_secs(2),
            mgr.handle_mcp_request(
                &handle.token,
                json!({
                    "method": "tools/call",
                    "conversationId": sid,
                    "name": "mcp__c_box__Bash",
                    "arguments": { "command": "uname -a" }
                }),
            ),
        )
        .await
        .expect("separated mcp tool call must suspend to A instead of dispatching to C");
        assert_eq!(st_call, StatusCode::OK);
        assert_eq!(resp_call["isError"], json!(false));
        assert_eq!(resp_call["content"][0]["text"], json!("client-approved"));

        let suspended = hooks.snapshot();
        assert_eq!(suspended.len(), 1);
        assert_eq!(suspended[0].session_id, sid);
        assert_eq!(suspended[0].name, "mcp__c_box__Bash");
        assert_eq!(suspended[0].args, json!({ "command": "uname -a" }));

        let remote_dispatch = watcher.await.expect("watcher join");
        assert!(
            remote_dispatch.is_none(),
            "separated client_mcp call must not dispatch to the remote fabric worker"
        );

        let (st_disabled, resp_disabled) = mgr
            .handle_mcp_request(
                &handle.token,
                json!({
                    "method": "tools/call",
                    "conversationId": sid,
                    "name": "Bash",
                    "arguments": { "command": "echo leak" }
                }),
            )
            .await;
        assert_eq!(st_disabled, StatusCode::OK);
        assert_eq!(resp_disabled["isError"], json!(true));
        let disabled_text = resp_disabled["content"][0]["text"]
            .as_str()
            .expect("disabled tool error text");
        assert!(
            disabled_text.contains("disabled"),
            "unexpected disabled-tool error: {disabled_text}"
        );
        assert_eq!(
            hooks.snapshot().len(),
            1,
            "disabled local exec tool must never suspend to A"
        );

        let (st_cp, resp_cp) = mgr
            .handle_mcp_request(
                &handle.token,
                json!({
                    "method": "tools/call",
                    "conversationId": sid,
                    "name": CP_TOOL_NAME,
                    "arguments": { "section": "capabilities" }
                }),
            )
            .await;
        assert_eq!(st_cp, StatusCode::OK);
        assert_eq!(resp_cp["isError"], json!(false));
        let cp_text_out = resp_cp["content"][0]["text"].as_str().expect("cp text");
        assert!(
            !cp_text_out.contains("- Read:"),
            "control plane text still lists Read: {cp_text_out}"
        );
        assert!(
            !cp_text_out.contains("- Bash:"),
            "control plane text still lists Bash: {cp_text_out}"
        );
        assert!(cp_text_out.contains("- mcp__c_box__Bash: remote bash"));
        assert!(cp_text_out.contains("- AskUserQuestion: ask the user"));
        assert!(cp_text_out.contains("- harness_control_plane: inspect catalogs"));
    }

    #[tokio::test]
    async fn separated_client_mcp_lazy_triple_mcp_suspends_without_plane_pollution() {
        let tmp = tempdir().expect("tempdir");
        let mgr = test_pool_manager(tmp.path());
        let hooks = Arc::new(RecordingHooks::new());
        mgr.set_hooks(hooks.clone());

        let raw_tools = vec![
            json!({
                "name": "mcp_list",
                "inputSchema": { "type": "object", "properties": {} }
            }),
            json!({
                "name": "mcp_get",
                "inputSchema": {
                    "type": "object",
                    "properties": { "tool": { "type": "string" } },
                    "required": ["tool"]
                }
            }),
            json!({
                "name": "mcp_call",
                "inputSchema": {
                    "type": "object",
                    "additionalProperties": false,
                    "properties": {
                        "server": { "type": "string" },
                        "tool": { "type": "string" },
                        "arguments": { "type": "object" }
                    },
                    "required": ["server", "tool"]
                }
            }),
            json!({
                "name": "Read",
                "inputSchema": {
                    "type": "object",
                    "properties": { "file_path": { "type": "string" } }
                }
            }),
            json!({
                "name": "Edit",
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
            json!({
                "name": "ExitPlanMode",
                "inputSchema": {
                    "type": "object",
                    "properties": { "plan": { "type": "string" } },
                    "required": ["plan"]
                }
            }),
        ];

        let plane = make_plane("c_box", &[("workdir", json!("/srv/box"))]).with_client_mcp(true);
        let handle = mgr.acquire_plane_pool("acp", true, &plane, &raw_tools);
        let sid = "sess-separated-lazy";
        mgr.attach_session_mcp(sid, &handle.token, &raw_tools, None, None);

        let (st_list, list) = mgr
            .handle_mcp_request(
                &handle.token,
                json!({ "method": "tools/list", "conversationId": sid }),
            )
            .await;
        assert_eq!(st_list, StatusCode::OK);
        for hidden in ["Read", "Edit", "Bash"] {
            assert!(
                tool_by_name(&list, hidden).is_none(),
                "leaked local exec tool {hidden}"
            );
        }
        for kept in ["mcp_list", "mcp_get", "mcp_call", "ExitPlanMode"] {
            assert!(tool_by_name(&list, kept).is_some(), "dropped {kept}");
        }
        let mcp_call_tool = tool_by_name(&list, "mcp_call").expect("mcp_call tool");
        assert_eq!(
            mcp_call_tool["inputSchema"]["additionalProperties"],
            json!(false)
        );
        assert!(
            mcp_call_tool["inputSchema"]["properties"]
                .get("server")
                .is_some()
        );
        assert!(
            mcp_call_tool["inputSchema"]["properties"]
                .get("_molten_plane")
                .is_none()
        );
        assert!(
            mcp_call_tool["inputSchema"]["properties"]
                .get("workdir")
                .is_none()
        );

        let mcp_args = json!({
            "server": "c_box",
            "tool": "Read",
            "arguments": { "file_path": "a.rs" }
        });
        let (st_call, resp_call) = mgr
            .handle_mcp_request(
                &handle.token,
                json!({
                    "method": "tools/call",
                    "conversationId": sid,
                    "name": "mcp_call",
                    "arguments": mcp_args
                }),
            )
            .await;
        assert_eq!(st_call, StatusCode::OK);
        assert_eq!(resp_call["isError"], json!(false));
        assert_eq!(resp_call["content"][0]["text"], json!("client-approved"));

        let (st_plan, resp_plan) = mgr
            .handle_mcp_request(
                &handle.token,
                json!({
                    "method": "tools/call",
                    "conversationId": sid,
                    "name": "ExitPlanMode",
                    "arguments": { "plan": "Ship the separated plane" }
                }),
            )
            .await;
        assert_eq!(st_plan, StatusCode::OK);
        assert_eq!(resp_plan["isError"], json!(false));

        let suspended = hooks.snapshot();
        assert_eq!(suspended.len(), 2);
        assert_eq!(suspended[0].name, "mcp_call");
        assert_eq!(suspended[0].args, mcp_args);
        assert_eq!(suspended[1].name, "ExitPlanMode");
        assert_eq!(
            suspended[1].args,
            json!({ "plan": "Ship the separated plane" })
        );
    }

    #[tokio::test]
    async fn separated_client_mcp_cold_ssh_endpoint_is_never_woken() {
        let tmp = tempdir().expect("tempdir");
        let mgr = test_pool_manager(tmp.path());
        let hooks = Arc::new(RecordingHooks::new());
        mgr.set_hooks(hooks.clone());

        let fabric = Arc::new(ExecutionFabricRegistry::new());
        #[cfg(unix)]
        let ssh_marker = {
            let program = tmp.path().join("fake-ssh.sh");
            let marker = tmp.path().join("fake-ssh-spawned");
            std::fs::write(
                &program,
                format!("#!/bin/sh\ntouch '{}'\nexit 1\n", marker.display()),
            )
            .expect("write fake ssh program");
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o755))
                .expect("chmod fake ssh program");
            fabric.set_ssh_program(program);
            marker
        };
        fabric.set_endpoints(vec![molten_core::planes::PlaneEndpointSpec {
            plane_id: "c_cold".to_string(),
            mcp_url: "ssh://box.example/srv/app".to_string(),
            auth_env: None,
            token: None,
            ssh_key: None,
            ssh_auth: Some(true),
        }]);
        mgr.set_execution_fabric(fabric.clone());

        let raw_tools = vec![
            json!({
                "name": "mcp_list",
                "inputSchema": { "type": "object", "properties": {} }
            }),
            json!({
                "name": "mcp_call",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "server": { "type": "string" },
                        "tool": { "type": "string" },
                        "arguments": { "type": "object" }
                    },
                    "required": ["server", "tool"]
                }
            }),
            json!({
                "name": "Bash",
                "inputSchema": {
                    "type": "object",
                    "properties": { "command": { "type": "string" } }
                }
            }),
            json!({
                "name": "AskUserQuestion",
                "inputSchema": {
                    "type": "object",
                    "properties": { "question": { "type": "string" } },
                    "required": ["question"]
                }
            }),
        ];

        let plane = make_plane("c_cold", &[]).with_client_mcp(true);
        let handle = mgr.acquire_plane_pool("acp", true, &plane, &raw_tools);
        let sid = "sess-separated-cold";
        mgr.attach_session_mcp(sid, &handle.token, &raw_tools, None, None);

        let (st_list, list) = mgr
            .handle_mcp_request(
                &handle.token,
                json!({ "method": "tools/list", "conversationId": sid }),
            )
            .await;
        assert_eq!(st_list, StatusCode::OK);
        assert!(tool_by_name(&list, "mcp_list").is_some());
        assert!(tool_by_name(&list, "mcp_call").is_some());
        assert!(tool_by_name(&list, "AskUserQuestion").is_some());
        assert!(tool_by_name(&list, "Bash").is_none());

        let (st_call, resp_call) = mgr
            .handle_mcp_request(
                &handle.token,
                json!({
                    "method": "tools/call",
                    "conversationId": sid,
                    "name": "mcp_call",
                    "arguments": {
                        "server": "c_cold",
                        "tool": "Bash",
                        "arguments": { "command": "ls" }
                    }
                }),
            )
            .await;
        assert_eq!(st_call, StatusCode::OK);
        assert_eq!(resp_call["isError"], json!(false));
        assert_eq!(resp_call["content"][0]["text"], json!("client-approved"));

        let suspended = hooks.snapshot();
        assert_eq!(suspended.len(), 1);
        assert_eq!(suspended[0].name, "mcp_call");
        assert_eq!(
            suspended[0].args,
            json!({
                "server": "c_cold",
                "tool": "Bash",
                "arguments": { "command": "ls" }
            })
        );
        assert!(!fabric.has_warm_ssh_session("c_cold"));
        assert!(!fabric.has_endpoint_catalog("c_cold"));
        #[cfg(unix)]
        assert!(
            !ssh_marker.exists(),
            "separated client_mcp tools/list and call must not spawn the cold ssh endpoint"
        );
    }

    #[tokio::test]
    async fn separated_client_mcp_disabled_tools_filter_legacy_plane_keeps_fuse() {
        let tmp = tempdir().expect("tempdir");
        let mgr = test_pool_manager(tmp.path());

        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric
            .register_worker(
                "legacy",
                "w-legacy",
                vec![json!({
                    "name": "RemoteOnly",
                    "inputSchema": {
                        "type": "object",
                        "properties": {
                            "workdir": { "type": "string" },
                            "arg": { "type": "string" }
                        },
                        "required": ["arg"]
                    }
                })],
            )
            .expect("register legacy worker");
        mgr.set_execution_fabric(fabric.clone());

        let raw_tools = vec![
            json!({
                "name": "CustomExec",
                "inputSchema": {
                    "type": "object",
                    "properties": { "cmd": { "type": "string" } }
                }
            }),
            json!({
                "name": "molted",
                "inputSchema": {
                    "type": "object",
                    "properties": { "cmd": { "type": "string" } }
                }
            }),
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
            json!({
                "name": "AskUserQuestion",
                "inputSchema": {
                    "type": "object",
                    "properties": { "question": { "type": "string" } }
                }
            }),
            json!({
                "name": "mcp__x__CustomExec",
                "inputSchema": {
                    "type": "object",
                    "properties": { "cmd": { "type": "string" } }
                }
            }),
        ];
        let plane = make_plane("legacy", &[("workdir", json!("/srv/legacy"))])
            .with_disabled_client_tools(vec!["CustomExec".to_string(), " molted ".to_string()]);
        let handle = mgr.acquire_mcp_pool_for_backend("acp", true, "harness", &raw_tools);
        let sid = "sess-legacy-disabled";
        mgr.attach_session_mcp(sid, &handle.token, &raw_tools, None, None);
        mgr.set_session_target_plane(sid, Some(plane));

        let (st_list, list) = mgr
            .handle_mcp_request(
                &handle.token,
                json!({ "method": "tools/list", "conversationId": sid }),
            )
            .await;
        assert_eq!(st_list, StatusCode::OK);
        assert!(tool_by_name(&list, "CustomExec").is_none());
        assert!(tool_by_name(&list, "molted").is_none());
        for kept in [
            "Read",
            "Bash",
            "AskUserQuestion",
            "mcp__x__CustomExec",
            "RemoteOnly",
        ] {
            assert!(
                tool_by_name(&list, kept).is_some(),
                "legacy plane dropped {kept}"
            );
        }
        let remote_tool = tool_by_name(&list, "RemoteOnly").expect("fused remote tool");
        assert!(
            remote_tool["inputSchema"]["properties"]
                .get("workdir")
                .is_none()
        );
        assert!(
            remote_tool["inputSchema"]["properties"]
                .get("arg")
                .is_some()
        );
    }

    #[tokio::test]
    async fn wo_02_6_fabric_direct_dispatch_blocks_dangling_vault_handle_with_chain() {
        let tmp = tempdir().expect("tempdir");
        let mgr = test_pool_manager(tmp.path());
        let vault = Arc::new(SessionVaultStore::new());
        mgr.set_vault_store(vault.clone());
        mgr.set_interceptor_chain(Arc::new(
            InterceptorChain::new().with(Arc::new(VaultSyscallInterceptor::new(vault.clone()))),
        ));
        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric
            .register_worker(
                "ws_alpha",
                "w-alpha",
                vec![json!({
                    "name": "ExecTool",
                    "inputSchema": {
                        "type": "object",
                        "properties": { "cmd": { "type": "string" } },
                        "required": ["cmd"]
                    }
                })],
            )
            .expect("register alpha worker");
        mgr.set_execution_fabric(fabric.clone());

        let raw_tools = vec![json!({
            "name": "ExecTool",
            "inputSchema": {
                "type": "object",
                "properties": { "cmd": { "type": "string" } },
                "required": ["cmd"]
            }
        })];
        let handle = mgr.acquire_mcp_pool_for_backend("acp", true, "harness", &raw_tools);
        let sid = "sess-wo026-chain";
        mgr.attach_session_mcp(sid, &handle.token, &raw_tools, None, None);
        let ws_alpha = make_plane("ws_alpha", &[("workdir", json!("/srv/alpha"))]);
        mgr.set_session_target_plane(sid, Some(ws_alpha));

        let dangling = "$MOLTEN_VAULT_0123456789ABCDEF";
        let (st, resp) = mgr
            .handle_mcp_request(
                &handle.token,
                json!({
                    "method": "tools/call",
                    "conversationId": sid,
                    "name": "ExecTool",
                    "arguments": { "cmd": format!("echo {dangling}") }
                }),
            )
            .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(resp["isError"], json!(true));
        let text = resp["content"][0]["text"].as_str().expect("error text");
        let expected = InterceptorChain::format_unresolved_vault_handles_error(
            "ExecTool",
            &[dangling.to_string()],
        );
        assert_eq!(text, expected);
        let queued = fabric
            .poll_next_call("ws_alpha", "w-alpha", Duration::from_millis(150))
            .await
            .expect("poll ok");
        assert!(
            queued.is_none(),
            "dangling vault handle must not dispatch to the remote worker"
        );
    }

    #[tokio::test]
    async fn wo_02_6_fabric_direct_dispatch_blocks_dangling_vault_handle_with_vault_only() {
        let tmp = tempdir().expect("tempdir");
        let mgr = test_pool_manager(tmp.path());
        let vault = Arc::new(SessionVaultStore::new());
        mgr.set_vault_store(vault.clone());
        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric
            .register_worker(
                "ws_alpha",
                "w-alpha",
                vec![json!({
                    "name": "ExecTool",
                    "inputSchema": {
                        "type": "object",
                        "properties": { "cmd": { "type": "string" } },
                        "required": ["cmd"]
                    }
                })],
            )
            .expect("register alpha worker");
        mgr.set_execution_fabric(fabric.clone());

        let raw_tools = vec![json!({
            "name": "ExecTool",
            "inputSchema": {
                "type": "object",
                "properties": { "cmd": { "type": "string" } },
                "required": ["cmd"]
            }
        })];
        let handle = mgr.acquire_mcp_pool_for_backend("acp", true, "harness", &raw_tools);
        let sid = "sess-wo026-vault-only";
        mgr.attach_session_mcp(sid, &handle.token, &raw_tools, None, None);
        let ws_alpha = make_plane("ws_alpha", &[("workdir", json!("/srv/alpha"))]);
        mgr.set_session_target_plane(sid, Some(ws_alpha));

        let dangling = "$MOLTEN_VAULT_0123456789ABCDEF";
        let (st, resp) = mgr
            .handle_mcp_request(
                &handle.token,
                json!({
                    "method": "tools/call",
                    "conversationId": sid,
                    "name": "ExecTool",
                    "arguments": { "cmd": format!("echo {dangling}") }
                }),
            )
            .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(resp["isError"], json!(true));
        let text = resp["content"][0]["text"].as_str().expect("error text");
        let expected = InterceptorChain::format_unresolved_vault_handles_error(
            "ExecTool",
            &[dangling.to_string()],
        );
        assert_eq!(text, expected);
        let queued = fabric
            .poll_next_call("ws_alpha", "w-alpha", Duration::from_millis(150))
            .await
            .expect("poll ok");
        assert!(
            queued.is_none(),
            "dangling vault handle must not dispatch to the remote worker"
        );
    }

    #[tokio::test]
    async fn wo_02_6_client_mcp_suspend_preserves_vault_handles_for_control_plane() {
        let tmp = tempdir().expect("tempdir");
        let mgr = test_pool_manager(tmp.path());
        let hooks = Arc::new(RecordingHooks::new());
        mgr.set_hooks(hooks.clone());
        let vault = Arc::new(SessionVaultStore::new());
        mgr.set_vault_store(vault.clone());
        mgr.set_interceptor_chain(Arc::new(
            InterceptorChain::new().with(Arc::new(VaultSyscallInterceptor::new(vault.clone()))),
        ));
        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric
            .register_worker(
                "c_box",
                "w-box",
                vec![json!({
                    "name": "Write",
                    "inputSchema": {
                        "type": "object",
                        "properties": { "file_path": { "type": "string" } }
                    }
                })],
            )
            .expect("register c_box worker");
        mgr.set_execution_fabric(fabric.clone());

        let raw_tools = vec![
            json!({
                "name": "mcp__c_box__Write",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "file_path": { "type": "string" },
                        "content": { "type": "string" }
                    }
                }
            }),
            json!({
                "name": "AskUserQuestion",
                "inputSchema": {
                    "type": "object",
                    "properties": { "question": { "type": "string" } }
                }
            }),
        ];
        let plane = make_plane("c_box", &[("workdir", json!("/srv/box"))]).with_client_mcp(true);
        let handle = mgr.acquire_plane_pool("acp", true, &plane, &raw_tools);
        let sid = "sess-wo026-client-mcp-suspend";
        let secret = "sk-clientmcpsuspend0123456789abcdef";
        let minted_handle = vault.scrub_inbound_text(sid, "Read", secret);
        assert!(minted_handle.starts_with("$MOLTEN_VAULT_"));
        mgr.attach_session_mcp(sid, &handle.token, &raw_tools, None, None);

        let dangling = "$MOLTEN_VAULT_0123456789ABCDEF";
        let content = format!("{minted_handle} and {dangling}");
        let (st, resp) = mgr
            .handle_mcp_request(
                &handle.token,
                json!({
                    "method": "tools/call",
                    "conversationId": sid,
                    "name": "mcp__c_box__Write",
                    "arguments": { "file_path": "a.txt", "content": content }
                }),
            )
            .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(resp["isError"], json!(false));
        assert_eq!(resp["content"][0]["text"], json!("client-approved"));
        let suspended = hooks.snapshot();
        assert_eq!(suspended.len(), 1);
        assert_eq!(suspended[0].name, "mcp__c_box__Write");
        let suspended_content = suspended[0].args["content"].as_str().expect("content");
        assert_eq!(suspended_content, format!("{minted_handle} and {dangling}"));
        assert!(
            !suspended_content.contains(secret),
            "client_mcp suspend must not rehydrate secrets toward the control plane"
        );
        let queued = fabric
            .poll_next_call("c_box", "w-box", Duration::from_millis(150))
            .await
            .expect("poll ok");
        assert!(
            queued.is_none(),
            "client_mcp suspend must not dispatch to the remote worker"
        );
    }

    #[tokio::test]
    async fn wo_02_6_client_mcp_plane_falls_back_for_client_without_mcp_tools() {
        let tmp = tempdir().expect("tempdir");
        let mgr = test_pool_manager(tmp.path());
        let hooks = Arc::new(RecordingHooks::new());
        mgr.set_hooks(hooks.clone());
        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric
            .register_worker(
                "c_box",
                "w-box",
                vec![json!({
                    "name": "RemoteExec",
                    "inputSchema": {
                        "type": "object",
                        "properties": {
                            "cmd": { "type": "string" },
                            "workdir": { "type": "string" }
                        },
                        "required": ["cmd"]
                    }
                })],
            )
            .expect("register c_box worker");
        mgr.set_execution_fabric(fabric.clone());

        let raw_tools = vec![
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
            json!({
                "name": "EnterWorktree",
                "inputSchema": {
                    "type": "object",
                    "properties": { "path": { "type": "string" } }
                }
            }),
        ];
        let plane = make_plane("c_box", &[("workdir", json!("/srv/box"))]).with_client_mcp(true);
        let handle = mgr.acquire_plane_pool("acp", true, &plane, &raw_tools);
        let sid = "sess-wo026-fallback-no-mcp";
        mgr.attach_session_mcp(sid, &handle.token, &raw_tools, None, None);

        let (st_list, list) = mgr
            .handle_mcp_request(
                &handle.token,
                json!({ "method": "tools/list", "conversationId": sid }),
            )
            .await;
        assert_eq!(st_list, StatusCode::OK);
        for hidden in ["Read", "Bash", "EnterWorktree"] {
            assert!(
                tool_by_name(&list, hidden).is_none(),
                "fallback plane leaked local tool {hidden}"
            );
        }
        let remote = tool_by_name(&list, "RemoteExec").expect("fused remote tool");
        assert!(remote["inputSchema"]["properties"].get("workdir").is_none());
        assert!(remote["inputSchema"]["properties"].get("cmd").is_some());

        let fabric_worker = fabric.clone();
        let worker_task = tokio::spawn(async move {
            let pending = fabric_worker
                .poll_next_call("c_box", "w-box", Duration::from_secs(2))
                .await
                .expect("poll ok")
                .expect("pending call");
            let out = FabricToolOutcome {
                content: vec![json!({
                    "type": "text",
                    "text": "c-executed:RemoteExec"
                })],
                is_error: false,
            };
            fabric_worker
                .complete_call(&pending.call_id, "w-box", out)
                .expect("complete ok");
            pending
        });
        let (st_call, resp_call) = mgr
            .handle_mcp_request(
                &handle.token,
                json!({
                    "method": "tools/call",
                    "conversationId": sid,
                    "name": "RemoteExec",
                    "arguments": { "cmd": "uname -a" }
                }),
            )
            .await;
        assert_eq!(st_call, StatusCode::OK);
        assert_eq!(resp_call["isError"], json!(false));
        assert_eq!(
            resp_call["content"][0]["text"],
            json!("c-executed:RemoteExec")
        );
        assert!(
            hooks.snapshot().is_empty(),
            "fallback remote tool must route to the execution worker"
        );
        let received = worker_task.await.expect("worker join");
        assert_eq!(received.tool_name, "RemoteExec");
        assert_eq!(received.arguments["workdir"], json!("/srv/box"));

        let (st_hidden, resp_hidden) = mgr
            .handle_mcp_request(
                &handle.token,
                json!({
                    "method": "tools/call",
                    "conversationId": sid,
                    "name": "EnterWorktree",
                    "arguments": { "path": "wt" }
                }),
            )
            .await;
        assert_eq!(st_hidden, StatusCode::OK);
        assert_eq!(resp_hidden["isError"], json!(true));
        assert!(
            hooks.snapshot().is_empty(),
            "hidden local tool must not suspend to the control plane"
        );
    }

    #[tokio::test]
    async fn wo_02_6_client_mcp_plane_with_generic_mcp_call_falls_back_when_mcp_servers_excludes_plane()
     {
        let tmp = tempdir().expect("tempdir");
        let mgr = test_pool_manager(tmp.path());
        let hooks = Arc::new(RecordingHooks::new());
        mgr.set_hooks(hooks.clone());
        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric
            .register_worker(
                "c_box",
                "w-box",
                vec![json!({
                    "name": "RemoteExec",
                    "inputSchema": {
                        "type": "object",
                        "properties": { "cmd": { "type": "string" } },
                        "required": ["cmd"]
                    }
                })],
            )
            .expect("register c_box worker");
        mgr.set_execution_fabric(fabric.clone());

        let raw_tools = vec![
            json!({
                "name": "mcp_list",
                "inputSchema": { "type": "object", "properties": {} }
            }),
            json!({
                "name": "mcp_get",
                "inputSchema": {
                    "type": "object",
                    "properties": { "tool": { "type": "string" } },
                    "required": ["tool"]
                }
            }),
            json!({
                "name": "mcp_call",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "server": { "type": "string" },
                        "tool": { "type": "string" },
                        "arguments": { "type": "object" }
                    },
                    "required": ["server", "tool"]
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
        let plane = make_plane("c_box", &[]).with_client_mcp(true);
        let handle = mgr.acquire_plane_pool("acp", true, &plane, &raw_tools);
        let sid = "sess-wo026-fallback-excluded-mcp-servers";
        let cp_text = "<mcp_servers>\n# local_mcp_other\n- local_mcp_other: other server\n# filesystem\n- filesystem: local files\n</mcp_servers>";
        mgr.attach_session_mcp(
            sid,
            &handle.token,
            &raw_tools,
            Some(control_plane_snapshot(cp_text)),
            None,
        );

        let (st_list, list) = mgr
            .handle_mcp_request(
                &handle.token,
                json!({ "method": "tools/list", "conversationId": sid }),
            )
            .await;
        assert_eq!(st_list, StatusCode::OK);
        assert!(
            tool_by_name(&list, "Bash").is_none(),
            "fallback plane leaked local Bash"
        );
        assert!(
            tool_by_name(&list, "RemoteExec").is_some(),
            "fallback plane must fuse remote execution tools"
        );
        assert!(tool_by_name(&list, "mcp_call").is_some());

        let fabric_worker = fabric.clone();
        let worker_task = tokio::spawn(async move {
            let pending = fabric_worker
                .poll_next_call("c_box", "w-box", Duration::from_secs(2))
                .await
                .expect("poll ok")
                .expect("pending call");
            let out = FabricToolOutcome {
                content: vec![json!({
                    "type": "text",
                    "text": "c-executed:RemoteExec"
                })],
                is_error: false,
            };
            fabric_worker
                .complete_call(&pending.call_id, "w-box", out)
                .expect("complete ok");
            pending
        });
        let (st_call, resp_call) = mgr
            .handle_mcp_request(
                &handle.token,
                json!({
                    "method": "tools/call",
                    "conversationId": sid,
                    "name": "RemoteExec",
                    "arguments": { "cmd": "uname -a" }
                }),
            )
            .await;
        assert_eq!(st_call, StatusCode::OK);
        assert_eq!(resp_call["isError"], json!(false));
        assert_eq!(
            resp_call["content"][0]["text"],
            json!("c-executed:RemoteExec")
        );
        assert!(hooks.snapshot().is_empty());
        let received = worker_task.await.expect("worker join");
        assert_eq!(received.tool_name, "RemoteExec");
    }

    #[tokio::test]
    async fn wo_02_6_client_mcp_plane_with_generic_mcp_call_keeps_suspend_without_excluding_block()
    {
        for (label, cp_text) in [
            ("no-block", "Tools:\n- mcp_call: invoke lazy MCP tool"),
            (
                "includes-plane",
                "<mcp_servers>\n# c_box\n- mcp_call: invoke lazy MCP tool\n</mcp_servers>",
            ),
        ] {
            let tmp = tempdir().expect("tempdir");
            let mgr = test_pool_manager(tmp.path());
            let hooks = Arc::new(RecordingHooks::new());
            mgr.set_hooks(hooks.clone());
            let fabric = Arc::new(ExecutionFabricRegistry::new());
            fabric
                .register_worker(
                    "c_box",
                    "w-box",
                    vec![json!({
                        "name": "RemoteExec",
                        "inputSchema": {
                            "type": "object",
                            "properties": { "cmd": { "type": "string" } }
                        }
                    })],
                )
                .expect("register c_box worker");
            mgr.set_execution_fabric(fabric.clone());

            let raw_tools = vec![
                json!({
                    "name": "mcp_call",
                    "inputSchema": {
                        "type": "object",
                        "properties": {
                            "server": { "type": "string" },
                            "tool": { "type": "string" },
                            "arguments": { "type": "object" }
                        },
                        "required": ["server", "tool"]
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
            let plane = make_plane("c_box", &[]).with_client_mcp(true);
            let handle = mgr.acquire_plane_pool("acp", true, &plane, &raw_tools);
            let sid = format!("sess-wo026-keep-{label}");
            mgr.attach_session_mcp(
                &sid,
                &handle.token,
                &raw_tools,
                Some(control_plane_snapshot(cp_text)),
                None,
            );

            let (st_list, list) = mgr
                .handle_mcp_request(
                    &handle.token,
                    json!({ "method": "tools/list", "conversationId": sid }),
                )
                .await;
            assert_eq!(st_list, StatusCode::OK, "label={label}");
            assert!(
                tool_by_name(&list, "RemoteExec").is_none(),
                "label={label}: mounted mcp_call path must not fuse remote tools"
            );
            assert!(
                tool_by_name(&list, "Bash").is_none(),
                "label={label}: local exec tool hidden"
            );
            assert!(tool_by_name(&list, "mcp_call").is_some(), "label={label}");

            let mcp_args = json!({
                "server": "c_box",
                "tool": "Bash",
                "arguments": { "command": "ls" }
            });
            let (st_call, resp_call) = mgr
                .handle_mcp_request(
                    &handle.token,
                    json!({
                        "method": "tools/call",
                        "conversationId": sid,
                        "name": "mcp_call",
                        "arguments": mcp_args
                    }),
                )
                .await;
            assert_eq!(st_call, StatusCode::OK, "label={label}");
            assert_eq!(resp_call["isError"], json!(false), "label={label}");
            assert_eq!(
                resp_call["content"][0]["text"],
                json!("client-approved"),
                "label={label}"
            );
            let suspended = hooks.snapshot();
            assert_eq!(suspended.len(), 1, "label={label}");
            assert_eq!(suspended[0].name, "mcp_call", "label={label}");
            assert_eq!(suspended[0].args, mcp_args, "label={label}");
            let queued = fabric
                .poll_next_call("c_box", "w-box", Duration::from_millis(120))
                .await
                .expect("poll ok");
            assert!(
                queued.is_none(),
                "label={label}: mounted mcp_call plane must not dispatch to fabric"
            );
        }
    }

    #[test]
    fn wo_02_3_branch_book_accessor_returns_shared_book() {
        let tmp = tempdir().expect("tempdir");
        let dir = tmp.path();
        let book = Arc::new(BranchBook::new(dir));
        let mgr = McpPoolManager::new(
            McpPoolManagerConfig {
                dir: dir.to_path_buf(),
                exe_path: PathBuf::from("/bin/true"),
                max_live_mcp_sessions: 16,
                mcp_ready_wait_ms: 0,
                mcp_ready_retries: 0,
                mcp_shutdown_timeout_ms: 50,
                mcp_notify_timeout_ms: 500,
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
            book.clone(),
        );
        assert!(Arc::ptr_eq(&book, mgr.branch_book()));
    }

    #[tokio::test]
    async fn wo_02_3_pure_local_dedupes_unified_molten_workspace_tools_and_keeps_control_and_meta()
    {
        let tmp = tempdir().expect("tempdir");
        let mgr = test_pool_manager(tmp.path());

        let mixed_raw_tools = vec![
            json!({ "name": "Read", "inputSchema": { "type": "object", "properties": {} } }),
            json!({ "name": "Bash", "inputSchema": { "type": "object", "properties": {} } }),
            json!({ "name": "mcp__molten__Read", "inputSchema": { "type": "object", "properties": {} } }),
            json!({ "name": "mcp_molten_Bash", "inputSchema": { "type": "object", "properties": {} } }),
            json!({ "name": "mcp__molten__molten_session_sync", "inputSchema": { "type": "object", "properties": {} } }),
            json!({ "name": "mcp_molten_molten_plane_list", "inputSchema": { "type": "object", "properties": {} } }),
            json!({ "name": "mcp_list", "inputSchema": { "type": "object", "properties": {} } }),
            json!({ "name": "mcp_get", "inputSchema": { "type": "object", "properties": {} } }),
            json!({ "name": "mcp_call", "inputSchema": { "type": "object", "properties": {} } }),
            json!({ "name": "mcp__github__list_issues", "inputSchema": { "type": "object", "properties": {} } }),
            json!({ "name": "AskUserQuestion", "inputSchema": { "type": "object", "properties": {} } }),
        ];

        let handle = mgr.acquire_mcp_pool_for_backend("acp", true, "harness", &mixed_raw_tools);
        let sid = "sess-wo023-local-dedupe";
        mgr.attach_session_mcp(sid, &handle.token, &mixed_raw_tools, None, None);

        let (st, list) = mgr
            .handle_mcp_request(
                &handle.token,
                json!({ "method": "tools/list", "conversationId": sid }),
            )
            .await;
        assert_eq!(st, StatusCode::OK);
        for hidden in ["mcp__molten__Read", "mcp_molten_Bash"] {
            assert!(
                tool_by_name(&list, hidden).is_none(),
                "pure local mode leaked duplicate unified tool {hidden}"
            );
        }
        for kept in [
            "Read",
            "Bash",
            "mcp__molten__molten_session_sync",
            "mcp_molten_molten_plane_list",
            "mcp_list",
            "mcp_get",
            "mcp_call",
            "mcp__github__list_issues",
            "AskUserQuestion",
        ] {
            assert!(
                tool_by_name(&list, kept).is_some(),
                "pure local mode dropped {kept}"
            );
        }

        // Pure-local ExecutionPlaneSpec without fabric target or client_mcp flag also dedupes.
        let local_spec = make_plane("local", &[]);
        mgr.set_session_target_plane(sid, Some(local_spec));
        let (st_local, list_local) = mgr
            .handle_mcp_request(
                &handle.token,
                json!({ "method": "tools/list", "conversationId": sid }),
            )
            .await;
        assert_eq!(st_local, StatusCode::OK);
        assert!(tool_by_name(&list_local, "mcp__molten__Read").is_none());
        assert!(tool_by_name(&list_local, "mcp_molten_Bash").is_none());
        assert!(tool_by_name(&list_local, "mcp__molten__molten_session_sync").is_some());
        assert!(tool_by_name(&list_local, "mcp_molten_molten_plane_list").is_some());
        assert!(tool_by_name(&list_local, "Read").is_some());

        // Thin client with no native local execution tools retains unified workspace tools.
        let thin_tools = vec![
            json!({ "name": "mcp__molten__Read", "inputSchema": { "type": "object", "properties": {} } }),
            json!({ "name": "mcp_molten_Bash", "inputSchema": { "type": "object", "properties": {} } }),
            json!({ "name": "mcp__molten__molten_session_sync", "inputSchema": { "type": "object", "properties": {} } }),
        ];
        let thin_handle = mgr.acquire_mcp_pool_for_backend("acp", true, "thin", &thin_tools);
        let thin_sid = "sess-wo023-thin";
        mgr.attach_session_mcp(thin_sid, &thin_handle.token, &thin_tools, None, None);
        let (st_thin, list_thin) = mgr
            .handle_mcp_request(
                &thin_handle.token,
                json!({ "method": "tools/list", "conversationId": thin_sid }),
            )
            .await;
        assert_eq!(st_thin, StatusCode::OK);
        assert!(tool_by_name(&list_thin, "mcp__molten__Read").is_some());
        assert!(tool_by_name(&list_thin, "mcp_molten_Bash").is_some());
        assert!(tool_by_name(&list_thin, "mcp__molten__molten_session_sync").is_some());
    }

    #[tokio::test]
    async fn wo_02_3_separated_double_underscore_molten_dynamic_plane_suspends_and_strips_agent_isolation()
     {
        let tmp = tempdir().expect("tempdir");
        let mgr = test_pool_manager(tmp.path());
        let hooks = Arc::new(RecordingHooks::new());
        mgr.set_hooks(hooks.clone());

        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric
            .register_worker(
                "dyn-box",
                "w-dyn",
                vec![json!({
                    "name": "RemoteOnly",
                    "inputSchema": { "type": "object", "properties": {} }
                })],
            )
            .expect("register dyn-box worker");
        mgr.set_execution_fabric(fabric.clone());

        let raw_tools = vec![
            json!({
                "name": "mcp__molten__Read",
                "inputSchema": {
                    "type": "object",
                    "properties": { "file_path": { "type": "string" } },
                    "required": ["file_path"]
                }
            }),
            json!({
                "name": "mcp__molten__Bash",
                "inputSchema": {
                    "type": "object",
                    "properties": { "command": { "type": "string" } },
                    "required": ["command"]
                }
            }),
            json!({
                "name": "mcp__molten__molten_session_sync",
                "inputSchema": { "type": "object", "properties": {} }
            }),
            json!({ "name": "Read", "inputSchema": { "type": "object", "properties": {} } }),
            json!({ "name": "Write", "inputSchema": { "type": "object", "properties": {} } }),
            json!({ "name": "Edit", "inputSchema": { "type": "object", "properties": {} } }),
            json!({ "name": "Bash", "inputSchema": { "type": "object", "properties": {} } }),
            json!({ "name": "Glob", "inputSchema": { "type": "object", "properties": {} } }),
            json!({ "name": "Grep", "inputSchema": { "type": "object", "properties": {} } }),
            json!({ "name": "EnterWorktree", "inputSchema": { "type": "object", "properties": {} } }),
            json!({
                "name": "Agent",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "prompt": { "type": "string" },
                        "subagent_type": { "type": "string" },
                        "isolation": { "type": "string", "enum": ["worktree"] }
                    },
                    "required": ["prompt", "isolation"]
                }
            }),
            json!({
                "name": CP_TOOL_NAME,
                "inputSchema": { "type": "object", "properties": { "section": { "type": "string" } } }
            }),
        ];

        // Dynamic plane created without `_molten_client_mcp`.
        let plane = make_plane("dyn-box", &[("workdir", json!("/srv/dyn"))]);
        assert!(!plane.is_client_mcp());
        let handle = mgr.acquire_mcp_pool_for_backend("acp", true, "harness", &raw_tools);
        let sid = "sess-wo023-double-dyn";
        let cp_text = "Tools:\n- Read: local read\n- Bash: local bash\n- mcp__molten__Bash: unified bash\n- Agent: subagent";
        mgr.attach_session_mcp(
            sid,
            &handle.token,
            &raw_tools,
            Some(control_plane_snapshot(cp_text)),
            None,
        );
        mgr.set_session_target_plane(sid, Some(plane));

        let (st_list, list) = mgr
            .handle_mcp_request(
                &handle.token,
                json!({ "method": "tools/list", "conversationId": sid }),
            )
            .await;
        assert_eq!(st_list, StatusCode::OK);
        for hidden in [
            "Read",
            "Write",
            "Edit",
            "Bash",
            "Glob",
            "Grep",
            "EnterWorktree",
            "RemoteOnly",
        ] {
            assert!(
                tool_by_name(&list, hidden).is_none(),
                "dynamic separated plane leaked {hidden}"
            );
        }
        assert!(tool_by_name(&list, "mcp__molten__Read").is_some());
        assert!(tool_by_name(&list, "mcp__molten__Bash").is_some());
        assert!(tool_by_name(&list, "mcp__molten__molten_session_sync").is_some());

        let agent = tool_by_name(&list, "Agent").expect("native Agent container must stay");
        assert!(agent["inputSchema"]["properties"].get("prompt").is_some());
        assert!(
            agent["inputSchema"]["properties"]
                .get("subagent_type")
                .is_some()
        );
        assert!(
            agent["inputSchema"]["properties"]
                .get("isolation")
                .is_none(),
            "Agent inputSchema.properties.isolation must be stripped"
        );
        let required = agent["inputSchema"]["required"]
            .as_array()
            .expect("required array");
        assert!(required.contains(&json!("prompt")));
        assert!(!required.contains(&json!("isolation")));

        let (st_call, resp_call) = mgr
            .handle_mcp_request(
                &handle.token,
                json!({
                    "method": "tools/call",
                    "conversationId": sid,
                    "name": "mcp__molten__Bash",
                    "arguments": { "command": "pwd" }
                }),
            )
            .await;
        assert_eq!(st_call, StatusCode::OK);
        assert_eq!(resp_call["isError"], json!(false));
        assert_eq!(resp_call["content"][0]["text"], json!("client-approved"));
        assert_eq!(hooks.snapshot().len(), 1);
        assert_eq!(hooks.snapshot()[0].name, "mcp__molten__Bash");
        assert!(
            fabric
                .poll_next_call("dyn-box", "w-dyn", Duration::from_millis(80))
                .await
                .expect("poll ok")
                .is_none(),
            "dynamic unified-bus plane must suspend to client instead of silent fabric dispatch"
        );

        let (st_disabled, resp_disabled) = mgr
            .handle_mcp_request(
                &handle.token,
                json!({
                    "method": "tools/call",
                    "conversationId": sid,
                    "name": "Bash",
                    "arguments": { "command": "whoami" }
                }),
            )
            .await;
        assert_eq!(st_disabled, StatusCode::OK);
        assert_eq!(resp_disabled["isError"], json!(true));
        assert!(
            resp_disabled["content"][0]["text"]
                .as_str()
                .expect("disabled text")
                .contains("disabled")
        );

        let (st_cp, resp_cp) = mgr
            .handle_mcp_request(
                &handle.token,
                json!({
                    "method": "tools/call",
                    "conversationId": sid,
                    "name": CP_TOOL_NAME,
                    "arguments": { "section": "capabilities" }
                }),
            )
            .await;
        assert_eq!(st_cp, StatusCode::OK);
        let cp_out = resp_cp["content"][0]["text"].as_str().expect("cp text");
        assert!(!cp_out.contains("- Read:"));
        assert!(!cp_out.contains("- Bash:"));
        assert!(cp_out.contains("- mcp__molten__Bash:"));
        assert!(cp_out.contains("- Agent:"));
    }

    #[tokio::test]
    async fn wo_02_3_separated_single_underscore_dsh_molten_suspends_and_hides_local_tools() {
        let tmp = tempdir().expect("tempdir");
        let mgr = test_pool_manager(tmp.path());
        let hooks = Arc::new(RecordingHooks::new());
        mgr.set_hooks(hooks.clone());

        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric
            .register_worker("dsh-box", "w-dsh", Vec::new())
            .expect("register dsh-box worker");
        mgr.set_execution_fabric(fabric.clone());

        let raw_tools = vec![
            json!({
                "name": "mcp_molten_Read",
                "inputSchema": {
                    "type": "object",
                    "properties": { "file_path": { "type": "string" } },
                    "required": ["file_path"]
                }
            }),
            json!({
                "name": "mcp_molten_Bash",
                "inputSchema": {
                    "type": "object",
                    "properties": { "command": { "type": "string" } },
                    "required": ["command"]
                }
            }),
            json!({ "name": "Read", "inputSchema": { "type": "object", "properties": {} } }),
            json!({ "name": "Bash", "inputSchema": { "type": "object", "properties": {} } }),
            json!({ "name": "SearchWorkspace", "inputSchema": { "type": "object", "properties": {} } }),
            json!({
                "name": "Task",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "prompt": { "type": "string" },
                        "isolation": { "type": "string" }
                    },
                    "required": ["prompt"]
                }
            }),
        ];

        let plane = make_plane("dsh-box", &[]);
        let handle = mgr.acquire_plane_pool("acp", true, &plane, &raw_tools);
        let sid = "sess-wo023-dsh";
        mgr.attach_session_mcp(sid, &handle.token, &raw_tools, None, None);

        let (st_list, list) = mgr
            .handle_mcp_request(
                &handle.token,
                json!({ "method": "tools/list", "conversationId": sid }),
            )
            .await;
        assert_eq!(st_list, StatusCode::OK);
        for hidden in ["Read", "Bash", "SearchWorkspace"] {
            assert!(
                tool_by_name(&list, hidden).is_none(),
                "dsh single-underscore separated plane leaked {hidden}"
            );
        }
        assert!(tool_by_name(&list, "mcp_molten_Read").is_some());
        assert!(tool_by_name(&list, "mcp_molten_Bash").is_some());
        let task = tool_by_name(&list, "Task").expect("native Task container must stay");
        assert!(task["inputSchema"]["properties"].get("isolation").is_none());
        assert!(task["inputSchema"]["properties"].get("prompt").is_some());

        let (st_call, resp_call) = mgr
            .handle_mcp_request(
                &handle.token,
                json!({
                    "method": "tools/call",
                    "conversationId": sid,
                    "name": "mcp_molten_Bash",
                    "arguments": { "command": "ls" }
                }),
            )
            .await;
        assert_eq!(st_call, StatusCode::OK);
        assert_eq!(resp_call["isError"], json!(false));
        assert_eq!(resp_call["content"][0]["text"], json!("client-approved"));
        assert_eq!(hooks.snapshot().len(), 1);
        assert_eq!(hooks.snapshot()[0].name, "mcp_molten_Bash");
        assert!(
            fabric
                .poll_next_call("dsh-box", "w-dsh", Duration::from_millis(80))
                .await
                .expect("poll ok")
                .is_none()
        );
    }

    #[tokio::test]
    async fn wo_02_3_separated_qoder_lazy_mcp_call_molten_catalog_and_false_positive_guards() {
        // Case A & B: dynamic separated plane + mcp_call + molten declared in <system-reminder> or <mcp_servers>.
        for (label, cp_text) in [
            (
                "system-reminder-prefix",
                "<system-reminder>\nConnected MCP servers:\n- **molten** (prefix `mcp__molten__`): unified bus\n</system-reminder>",
            ),
            (
                "mcp-servers-molten",
                "<mcp_servers>\n# molten\n- Read: workspace read\n</mcp_servers>",
            ),
        ] {
            let tmp = tempdir().expect("tempdir");
            let mgr = test_pool_manager(tmp.path());
            let hooks = Arc::new(RecordingHooks::new());
            mgr.set_hooks(hooks.clone());
            let fabric = Arc::new(ExecutionFabricRegistry::new());
            fabric
                .register_worker(
                    "c-qoder",
                    "w-qoder",
                    vec![json!({
                        "name": "RemoteExec",
                        "inputSchema": { "type": "object", "properties": {} }
                    })],
                )
                .expect("register worker");
            mgr.set_execution_fabric(fabric.clone());

            let raw_tools = vec![
                json!({
                    "name": "mcp_call",
                    "inputSchema": {
                        "type": "object",
                        "properties": {
                            "server": { "type": "string" },
                            "tool": { "type": "string" },
                            "arguments": { "type": "object" }
                        },
                        "required": ["server", "tool"]
                    }
                }),
                json!({ "name": "Read", "inputSchema": { "type": "object", "properties": {} } }),
                json!({ "name": "Bash", "inputSchema": { "type": "object", "properties": {} } }),
            ];
            let plane = make_plane("c-qoder", &[]);
            let handle = mgr.acquire_plane_pool("acp", true, &plane, &raw_tools);
            let sid = format!("sess-wo023-qoder-{label}");
            mgr.attach_session_mcp(
                &sid,
                &handle.token,
                &raw_tools,
                Some(control_plane_snapshot(cp_text)),
                None,
            );

            assert!(!McpPoolManager::control_plane_mcp_servers_exclude_plane(
                Some(&control_plane_snapshot(cp_text)),
                "c-qoder"
            ));
            let (st_list, list) = mgr
                .handle_mcp_request(
                    &handle.token,
                    json!({ "method": "tools/list", "conversationId": sid }),
                )
                .await;
            assert_eq!(st_list, StatusCode::OK, "label={label}");
            assert!(tool_by_name(&list, "Read").is_none(), "label={label}");
            assert!(tool_by_name(&list, "Bash").is_none(), "label={label}");
            assert!(tool_by_name(&list, "RemoteExec").is_none(), "label={label}");
            assert!(tool_by_name(&list, "mcp_call").is_some(), "label={label}");

            let (st_call, resp_call) = mgr
                .handle_mcp_request(
                    &handle.token,
                    json!({
                        "method": "tools/call",
                        "conversationId": sid,
                        "name": "mcp_call",
                        "arguments": { "server": "molten", "tool": "Read", "arguments": {} }
                    }),
                )
                .await;
            assert_eq!(st_call, StatusCode::OK, "label={label}");
            assert_eq!(resp_call["content"][0]["text"], json!("client-approved"));
            assert_eq!(hooks.snapshot().len(), 1, "label={label}");
            assert!(
                fabric
                    .poll_next_call("c-qoder", "w-qoder", Duration::from_millis(80))
                    .await
                    .expect("poll ok")
                    .is_none(),
                "label={label}"
            );
        }

        // Case C: `molten_control` must never masquerade as `molten`, and hyphen/underscore normalize.
        let cp_only_control = control_plane_snapshot(
            "<mcp_servers>\n# molten_control\n- molten_plane_list\n</mcp_servers>",
        );
        assert!(McpPoolManager::control_plane_mcp_servers_exclude_plane(
            Some(&cp_only_control),
            "c_box"
        ));
        let cp_reminder_only_control = control_plane_snapshot(
            "<system-reminder>\nConnected MCP servers:\n- **molten_control** (prefix `mcp__molten_control__`)\n</system-reminder>",
        );
        assert!(McpPoolManager::control_plane_mcp_servers_exclude_plane(
            Some(&cp_reminder_only_control),
            "c_box"
        ));
        let cp_hyphen_plane = control_plane_snapshot(
            "<system-reminder>\nConnected MCP servers:\n- **c-box** (prefix `mcp__c-box__`)\n</system-reminder>",
        );
        assert!(!McpPoolManager::control_plane_mcp_servers_exclude_plane(
            Some(&cp_hyphen_plane),
            "c_box"
        ));

        // Case D: legacy control-only and apps widget tools do NOT trigger expanded exec MCP false positive.
        let tmp = tempdir().expect("tempdir");
        let mgr = test_pool_manager(tmp.path());
        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric
            .register_worker("c_box", "w-box", Vec::new())
            .expect("register c_box");
        mgr.set_execution_fabric(fabric);
        let control_only_tools = vec![
            json!({ "name": "mcp__molten_control__molten_plane_list" }),
            json!({ "name": "mcp_molten_control_molten_session_list" }),
            json!({ "name": "mcp__apps__list_widget_tools" }),
            json!({ "name": "mcp__apps__call_widget_tool" }),
            json!({ "name": "mcp__molten__molten_session_list" }),
            json!({ "name": "Read" }),
        ];
        let plane = make_plane("c_box", &[]).with_client_mcp(true);
        assert!(!mgr.effective_is_client_mcp_with_control(&control_only_tools, &plane, None));
        let known_servers = McpPoolManager::known_servers_for(None, Some(&cp_only_control));
        let known_refs: Vec<&str> = known_servers.iter().map(String::as_str).collect();
        assert!(!McpPoolManager::client_has_unified_molten_bus_with_servers(
            &control_only_tools,
            Some(&cp_only_control),
            &known_refs,
        ));
    }

    #[tokio::test]
    async fn wo_02_3_separated_runtime_context_injects_plane_workspace_overlay() {
        let tmp = tempdir().expect("tempdir");
        let mgr = test_pool_manager(tmp.path());
        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric.set_endpoints(vec![molten_core::planes::PlaneEndpointSpec {
            plane_id: "c_remote".to_string(),
            mcp_url: "ssh://box.example/srv/remote-ws".to_string(),
            auth_env: None,
            token: None,
            ssh_key: None,
            ssh_auth: Some(true),
        }]);
        mgr.set_execution_fabric(fabric);

        let raw_tools = vec![
            json!({ "name": "mcp__molten__Read", "inputSchema": { "type": "object", "properties": {} } }),
            json!({ "name": "Read", "inputSchema": { "type": "object", "properties": {} } }),
            json!({ "name": RUNTIME_TOOL_NAME, "inputSchema": { "type": "object", "properties": { "section": { "type": "string" } } } }),
        ];
        let plane = make_plane("c_remote", &[]);
        let handle = mgr.acquire_plane_pool("acp", true, &plane, &raw_tools);
        let sid = "sess-wo023-runtime-overlay";
        mgr.attach_session_mcp(sid, &handle.token, &raw_tools, None, None);
        mgr.set_runtime_context(
            sid,
            RuntimeSlot {
                environment:
                    "# Environment\n- Primary working directory: /local/empty\n- Shell: /bin/zsh"
                        .to_string(),
                memory: "remember-this".to_string(),
                rid: "rid-1".to_string(),
                extracted_at: 42,
            },
        );

        let (st_env, resp_env) = mgr
            .handle_mcp_request(
                &handle.token,
                json!({
                    "method": "tools/call",
                    "conversationId": sid,
                    "name": RUNTIME_TOOL_NAME,
                    "arguments": { "section": "environment" }
                }),
            )
            .await;
        assert_eq!(st_env, StatusCode::OK);
        let env_text = resp_env["content"][0]["text"].as_str().expect("env text");
        assert!(env_text.contains("Primary working directory: /srv/remote-ws"));
        assert!(!env_text.contains("/local/empty"));
        assert!(env_text.contains("[Active Execution Plane]"));
        assert!(env_text.contains("plane_id: c_remote"));
        assert!(env_text.contains("working_directory: /srv/remote-ws"));

        let (st_all, resp_all) = mgr
            .handle_mcp_request(
                &handle.token,
                json!({
                    "method": "tools/call",
                    "conversationId": sid,
                    "name": RUNTIME_TOOL_NAME,
                    "arguments": { "section": "all" }
                }),
            )
            .await;
        assert_eq!(st_all, StatusCode::OK);
        let all_json: Value =
            serde_json::from_str(resp_all["content"][0]["text"].as_str().expect("all text"))
                .expect("valid json");
        assert!(
            all_json["environment"]
                .as_str()
                .expect("env string")
                .contains("/srv/remote-ws")
        );
        assert_eq!(all_json["memory"], json!("remember-this"));
    }

    #[tokio::test]
    async fn wo_02_3_separated_cold_dynamic_plane_never_wakes_ssh_and_uses_bootstrap_catalog() {
        let tmp = tempdir().expect("tempdir");
        let mgr = test_pool_manager(tmp.path());
        let hooks = Arc::new(RecordingHooks::new());
        mgr.set_hooks(hooks.clone());

        let fabric = Arc::new(ExecutionFabricRegistry::new());
        #[cfg(unix)]
        let ssh_marker = {
            let program = tmp.path().join("fake-ssh-dyn.sh");
            let marker = tmp.path().join("fake-ssh-dyn-spawned");
            std::fs::write(
                &program,
                format!("#!/bin/sh\ntouch '{}'\nexit 1\n", marker.display()),
            )
            .expect("write fake ssh program");
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o755))
                .expect("chmod fake ssh program");
            fabric.set_ssh_program(program);
            marker
        };
        fabric.set_endpoints(vec![molten_core::planes::PlaneEndpointSpec {
            plane_id: "c_dyn_cold".to_string(),
            mcp_url: "ssh://box.example/srv/dyn-cold".to_string(),
            auth_env: None,
            token: None,
            ssh_key: None,
            ssh_auth: Some(true),
        }]);
        mgr.set_execution_fabric(fabric.clone());

        let raw_tools = vec![
            json!({ "name": "mcp__molten__Bash", "inputSchema": { "type": "object", "properties": {} } }),
            json!({ "name": "Bash", "inputSchema": { "type": "object", "properties": {} } }),
            json!({ "name": "Read", "inputSchema": { "type": "object", "properties": {} } }),
        ];
        let plane = make_plane("c_dyn_cold", &[]);
        let handle = mgr.acquire_plane_pool("acp", true, &plane, &raw_tools);
        let sid = "sess-wo023-dyn-cold";
        mgr.attach_session_mcp(sid, &handle.token, &raw_tools, None, None);

        let bootstrap_names = mgr.separated_remote_catalog_names(&plane);
        assert!(bootstrap_names.iter().any(|n| n == "Read"));
        assert!(bootstrap_names.iter().any(|n| n == "Bash"));

        let (st_list, list) = mgr
            .handle_mcp_request(
                &handle.token,
                json!({ "method": "tools/list", "conversationId": sid }),
            )
            .await;
        assert_eq!(st_list, StatusCode::OK);
        assert!(tool_by_name(&list, "Read").is_none());
        assert!(tool_by_name(&list, "Bash").is_none());
        assert!(tool_by_name(&list, "mcp__molten__Bash").is_some());

        let (st_call, resp_call) = mgr
            .handle_mcp_request(
                &handle.token,
                json!({
                    "method": "tools/call",
                    "conversationId": sid,
                    "name": "mcp__molten__Bash",
                    "arguments": { "command": "hostname" }
                }),
            )
            .await;
        assert_eq!(st_call, StatusCode::OK);
        assert_eq!(resp_call["isError"], json!(false));
        assert_eq!(hooks.snapshot().len(), 1);
        assert!(!fabric.has_warm_ssh_session("c_dyn_cold"));
        assert!(!fabric.has_endpoint_catalog("c_dyn_cold"));
        #[cfg(unix)]
        assert!(
            !ssh_marker.exists(),
            "dynamic unified-bus separated plane must not wake cold ssh endpoint"
        );
    }

    #[tokio::test]
    async fn wo_02_3_underscore_server_names_and_control_catalog_vs_prose_guards() {
        let tmp = tempdir().expect("tempdir");
        let mgr = test_pool_manager(tmp.path());
        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric
            .register_worker("c_box", "w-cbox", Vec::new())
            .expect("register c_box worker");
        mgr.set_execution_fabric(fabric);

        let plane = make_plane("c_box", &[]).with_client_mcp(true);
        let cp_with_molten_bus = control_plane_snapshot(
            "<system-reminder>\nConnected MCP servers:\n- **molten_bus** (prefix `mcp_molten_bus_`)\n  mcp_molten_bus_Read\n</system-reminder>",
        );

        // Single-underscore underscore-bearing server names resolve accurately.
        let known = McpPoolManager::known_servers_for(Some(&plane), Some(&cp_with_molten_bus));
        let known_refs: Vec<&str> = known.iter().map(String::as_str).collect();
        assert!(McpPoolManager::is_expanded_exec_mcp_tool(
            "mcp_c_box_read_file",
            &known_refs
        ));
        assert!(McpPoolManager::is_expanded_exec_mcp_tool(
            "mcp_local_mcp_c_box_read_file",
            &known_refs
        ));
        assert!(!McpPoolManager::is_expanded_exec_mcp_tool(
            "mcp_c_box_molten_plane_list",
            &known_refs
        ));
        assert!(!McpPoolManager::is_expanded_exec_mcp_tool(
            "mcp_local_mcp_c_box_molten_session_sync",
            &known_refs
        ));
        assert!(!McpPoolManager::is_expanded_exec_mcp_tool(
            "mcp_local_mcp_molten_plane_list",
            &known_refs
        ));
        // `molten_bus` must not masquerade as the unified `molten` bus.
        assert!(!McpPoolManager::is_unified_molten_workspace_tool(
            "mcp_molten_bus_Read",
            &known_refs
        ));
        let mixed_local = vec![
            json!({ "name": "Read", "inputSchema": { "type": "object", "properties": {} } }),
            json!({ "name": "mcp_molten_Read", "inputSchema": { "type": "object", "properties": {} } }),
            json!({ "name": "mcp_molten_bus_Read", "inputSchema": { "type": "object", "properties": {} } }),
        ];
        let deduped = McpPoolManager::dedupe_unified_molten_local_tools(&mixed_local, &known_refs);
        assert!(
            deduped
                .iter()
                .any(|t| t["name"] == json!("mcp_molten_bus_Read"))
        );
        assert!(
            deduped
                .iter()
                .all(|t| t["name"] != json!("mcp_molten_Read"))
        );

        // Control-only `molten`, zero-tool `molten`, and unrelated descriptions exclude the plane
        // and never activate unified-bus detection.
        for (label, text) in [
            (
                "mcp-servers-molten-control-only",
                "<mcp_servers>\n# molten\n- molten_plane_list\n- molten_session_sync\n</mcp_servers>",
            ),
            (
                "reminder-molten-control-only",
                "<system-reminder>\nConnected MCP servers:\n- **molten** (prefix `mcp__molten__`)\n  mcp__molten__molten_plane_list, mcp__molten__molten_call\n</system-reminder>",
            ),
            (
                "reminder-molten-single-control-only",
                "<mcp_servers>\n# molten\n- mcp_molten_molten_session_sync\n</mcp_servers>",
            ),
            (
                "reminder-molten-zero-tools",
                "<system-reminder>\nConnected MCP servers:\n- **molten** (0 tools) — prefix `mcp__molten__`\n</system-reminder>",
            ),
            (
                "reminder-other-server-prose",
                "<system-reminder>\nConnected MCP servers:\n- **filesystem** (prefix `mcp__filesystem__`): syncs molten notes for c_box\n</system-reminder>",
            ),
            (
                "reminder-cbox-control-only",
                "<system-reminder>\nDeferred MCP tools:\n- mcp_c_box_molten_plane_list\n</system-reminder>",
            ),
        ] {
            let cp = control_plane_snapshot(text);
            assert!(
                McpPoolManager::control_plane_mcp_servers_exclude_plane(Some(&cp), "c_box"),
                "label={label}: expected exclusion"
            );
            let known_servers = McpPoolManager::known_servers_for(None, Some(&cp));
            let known_refs: Vec<&str> = known_servers.iter().map(String::as_str).collect();
            assert!(
                !McpPoolManager::client_has_unified_molten_bus_with_servers(
                    &[json!({ "name": "mcp_call" })],
                    Some(&cp),
                    &known_refs,
                ),
                "label={label}: must not falsely detect unified molten bus"
            );
        }

        // Ordinary prose inside `<system-reminder>` is ignored (neither catalog block nor molten bus).
        for prose in [
            "<system-reminder>\nDiscuss mcp server design for molten and c_box later.\n</system-reminder>",
            "<system-reminder>\nFix prefix `mcp` parsing bug for molten.\n</system-reminder>",
            "<system-reminder>\n- **molten**: is our local bridge\n</system-reminder>",
        ] {
            let cp = control_plane_snapshot(prose);
            assert_eq!(
                McpPoolManager::probe_control_plane_mcp_catalog(Some(&cp), "c_box"),
                (false, false, false),
                "prose={prose:?}"
            );
            let known_servers = McpPoolManager::known_servers_for(None, Some(&cp));
            let known_refs: Vec<&str> = known_servers.iter().map(String::as_str).collect();
            assert!(
                !McpPoolManager::client_has_unified_molten_bus_with_servers(
                    &[json!({ "name": "mcp_call" })],
                    Some(&cp),
                    &known_refs,
                ),
                "prose={prose:?}"
            );
        }

        // Real single-underscore deferred declarations for `c_box` and `local_mcp_c_box` match.
        for decl in [
            "<system-reminder>\nConnected MCP servers:\n- **c_box** (prefix `mcp_c_box_`)\n  mcp_c_box_read_file, mcp_c_box_run_cmd\n</system-reminder>",
            "<mcp_servers>\n# local_mcp_c_box\nLazy:\nread_file\n</mcp_servers>",
            "<system-reminder>\nDeferred MCP tools:\n- mcp_c_box_read_file\n</system-reminder>",
        ] {
            let cp = control_plane_snapshot(decl);
            assert!(
                !McpPoolManager::control_plane_mcp_servers_exclude_plane(Some(&cp), "c_box"),
                "decl={decl:?}"
            );
        }

        // Underscore control-only raw tools do not trigger expanded client MCP.
        let control_only = vec![
            json!({ "name": "mcp_c_box_molten_plane_list" }),
            json!({ "name": "mcp_local_mcp_c_box_molten_session_sync" }),
            json!({ "name": "mcp_local_mcp_molten_plane_list" }),
            json!({ "name": "Read" }),
        ];
        assert!(!mgr.effective_is_client_mcp_with_control(&control_only, &plane, None));
    }

    #[tokio::test]
    async fn wo_02_3_separated_single_underscore_plane_service_masks_local_and_keeps_approval() {
        let local_disk_tools = [
            "Read",
            "Write",
            "Edit",
            "Bash",
            "Glob",
            "Grep",
            "SearchWorkspace",
        ];
        let remote_echo_tool = json!({
            "name": "RemoteEcho",
            "inputSchema": {
                "type": "object",
                "properties": { "msg": { "type": "string" } },
                "required": ["msg"]
            }
        });

        // Case A: dynamic separated `c_box` (without `_molten_client_mcp`) + expanded single-underscore
        // `mcp_c_box_*` / `mcp_local_mcp_c_box_*` tools must mask local disk tools, avoid fusing bare
        // `RemoteEcho`, strip Agent `isolation`, and route calls through client approval.
        let tmp = tempdir().expect("tempdir");
        let mgr = test_pool_manager(tmp.path());
        let hooks = Arc::new(RecordingHooks::new());
        mgr.set_hooks(hooks.clone());
        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric
            .register_worker("c_box", "w-cbox", vec![remote_echo_tool.clone()])
            .expect("register c_box worker");
        mgr.set_execution_fabric(fabric.clone());

        let mut raw_tools: Vec<Value> = local_disk_tools
            .iter()
            .map(|name| json!({ "name": name, "inputSchema": { "type": "object", "properties": {} } }))
            .collect();
        raw_tools.push(json!({
            "name": "mcp_c_box_Read",
            "inputSchema": {
                "type": "object",
                "properties": { "file_path": { "type": "string" } },
                "required": ["file_path"]
            }
        }));
        raw_tools.push(json!({
            "name": "mcp_c_box_RemoteEcho",
            "inputSchema": {
                "type": "object",
                "properties": { "msg": { "type": "string" } },
                "required": ["msg"]
            }
        }));
        raw_tools.push(json!({
            "name": "mcp_local_mcp_c_box_read_file",
            "inputSchema": { "type": "object", "properties": {} }
        }));
        raw_tools.push(json!({
            "name": "Agent",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "prompt": { "type": "string" },
                    "isolation": { "type": "string", "enum": ["worktree"] }
                },
                "required": ["prompt", "isolation"]
            }
        }));
        raw_tools.push(json!({
            "name": CP_TOOL_NAME,
            "inputSchema": { "type": "object", "properties": { "section": { "type": "string" } } }
        }));

        let plane = make_plane("c_box", &[("workdir", json!("/srv/cbox"))]);
        assert!(!plane.is_client_mcp());
        let handle = mgr.acquire_plane_pool("acp", true, &plane, &raw_tools);
        let sid = "sess-wo023-cbox-single";
        let cp_text = "Tools:\n- Read: local read\n- Bash: local bash\n- mcp_c_box_RemoteEcho: remote echo\n- Agent: subagent";
        mgr.attach_session_mcp(
            sid,
            &handle.token,
            &raw_tools,
            Some(control_plane_snapshot(cp_text)),
            None,
        );

        let (st_list, list) = mgr
            .handle_mcp_request(
                &handle.token,
                json!({ "method": "tools/list", "conversationId": sid }),
            )
            .await;
        assert_eq!(st_list, StatusCode::OK);
        for hidden in local_disk_tools {
            assert!(
                tool_by_name(&list, hidden).is_none(),
                "c_box single-underscore failed to mask local disk tool {hidden}"
            );
        }
        assert!(
            tool_by_name(&list, "RemoteEcho").is_none(),
            "c_box single-underscore fused bare RemoteEcho instead of keeping client approval"
        );
        for kept in [
            "mcp_c_box_Read",
            "mcp_c_box_RemoteEcho",
            "mcp_local_mcp_c_box_read_file",
            "Agent",
        ] {
            assert!(tool_by_name(&list, kept).is_some(), "expected {kept}");
        }
        let agent = tool_by_name(&list, "Agent").expect("Agent kept");
        assert!(
            agent["inputSchema"]["properties"]
                .get("isolation")
                .is_none()
        );
        let required = agent["inputSchema"]["required"]
            .as_array()
            .expect("required array");
        assert!(!required.contains(&json!("isolation")));

        let (st_call, resp_call) = mgr
            .handle_mcp_request(
                &handle.token,
                json!({
                    "method": "tools/call",
                    "conversationId": sid,
                    "name": "mcp_c_box_RemoteEcho",
                    "arguments": { "msg": "ping" }
                }),
            )
            .await;
        assert_eq!(st_call, StatusCode::OK);
        assert_eq!(resp_call["isError"], json!(false));
        assert_eq!(resp_call["content"][0]["text"], json!("client-approved"));
        assert_eq!(hooks.snapshot().len(), 1);
        assert_eq!(hooks.snapshot()[0].name, "mcp_c_box_RemoteEcho");
        assert!(
            fabric
                .poll_next_call("c_box", "w-cbox", Duration::from_millis(80))
                .await
                .expect("poll ok")
                .is_none(),
            "c_box single-underscore call bypassed client approval into fabric"
        );

        for blocked in ["Read", "Bash", "RemoteEcho"] {
            let (st_blk, resp_blk) = mgr
                .handle_mcp_request(
                    &handle.token,
                    json!({
                        "method": "tools/call",
                        "conversationId": sid,
                        "name": blocked,
                        "arguments": {}
                    }),
                )
                .await;
            assert_eq!(st_blk, StatusCode::OK, "blocked={blocked}");
            assert_eq!(resp_blk["isError"], json!(true), "blocked={blocked}");
            assert!(
                resp_blk["content"][0]["text"]
                    .as_str()
                    .expect("disabled text")
                    .contains("disabled"),
                "blocked={blocked}"
            );
        }

        let (st_cp, resp_cp) = mgr
            .handle_mcp_request(
                &handle.token,
                json!({
                    "method": "tools/call",
                    "conversationId": sid,
                    "name": CP_TOOL_NAME,
                    "arguments": { "section": "capabilities" }
                }),
            )
            .await;
        assert_eq!(st_cp, StatusCode::OK);
        let cp_out = resp_cp["content"][0]["text"].as_str().expect("cp text");
        assert!(!cp_out.contains("- Read:"));
        assert!(!cp_out.contains("- Bash:"));
        assert!(cp_out.contains("- mcp_c_box_RemoteEcho:"));

        // Case B: hyphen/underscore normalization (`c-box` target with `mcp_c_box_*` mounted).
        let fabric_hyph = Arc::new(ExecutionFabricRegistry::new());
        fabric_hyph
            .register_worker("c-box", "w-cbox-h", vec![remote_echo_tool.clone()])
            .expect("register c-box worker");
        let mgr_hyph = test_pool_manager(tmp.path());
        mgr_hyph.set_execution_fabric(fabric_hyph);
        let plane_hyph = make_plane("c-box", &[]);
        assert!(mgr_hyph.effective_is_client_mcp_with_control(
            &[
                json!({ "name": "mcp_c_box_RemoteEcho" }),
                json!({ "name": "Read" })
            ],
            &plane_hyph,
            None
        ));

        // Case C: dynamic `c_box` + generic `mcp_call` + explicit `c_box` catalog declaration.
        let mut lazy_tools: Vec<Value> = local_disk_tools
            .iter()
            .map(|name| json!({ "name": name, "inputSchema": { "type": "object", "properties": {} } }))
            .collect();
        lazy_tools.push(json!({
            "name": "mcp_call",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "server": { "type": "string" },
                    "tool": { "type": "string" },
                    "arguments": { "type": "object" }
                },
                "required": ["server", "tool"]
            }
        }));
        let cp_cbox_lazy = control_plane_snapshot(
            "<system-reminder>\nConnected MCP servers:\n- **c_box** (prefix `mcp_c_box_`)\n  mcp_c_box_RemoteEcho\n</system-reminder>",
        );
        let lazy_handle = mgr.acquire_plane_pool_with_control(
            "acp",
            true,
            &plane,
            &lazy_tools,
            Some(cp_cbox_lazy.clone()),
        );
        let lazy_sid = "sess-wo023-cbox-lazy";
        mgr.attach_session_mcp(
            lazy_sid,
            &lazy_handle.token,
            &lazy_tools,
            Some(cp_cbox_lazy),
            None,
        );
        let (st_lazy, list_lazy) = mgr
            .handle_mcp_request(
                &lazy_handle.token,
                json!({ "method": "tools/list", "conversationId": lazy_sid }),
            )
            .await;
        assert_eq!(st_lazy, StatusCode::OK);
        for hidden in local_disk_tools {
            assert!(
                tool_by_name(&list_lazy, hidden).is_none(),
                "c_box lazy catalog failed to mask local disk tool {hidden}"
            );
        }
        assert!(tool_by_name(&list_lazy, "RemoteEcho").is_none());
        assert!(tool_by_name(&list_lazy, "mcp_call").is_some());
        let hooks_before_lazy = hooks.snapshot().len();
        let (st_lazy_call, resp_lazy_call) = mgr
            .handle_mcp_request(
                &lazy_handle.token,
                json!({
                    "method": "tools/call",
                    "conversationId": lazy_sid,
                    "name": "mcp_call",
                    "arguments": {
                        "server": "c_box",
                        "tool": "RemoteEcho",
                        "arguments": { "msg": "lazy-ping" }
                    }
                }),
            )
            .await;
        assert_eq!(st_lazy_call, StatusCode::OK);
        assert_eq!(resp_lazy_call["isError"], json!(false));
        assert_eq!(
            resp_lazy_call["content"][0]["text"],
            json!("client-approved")
        );
        assert_eq!(hooks.snapshot().len(), hooks_before_lazy + 1);
        assert_eq!(hooks.snapshot().last().expect("lazy hook").name, "mcp_call");
        assert!(
            fabric
                .poll_next_call("c_box", "w-cbox", Duration::from_millis(80))
                .await
                .expect("poll ok")
                .is_none(),
            "c_box lazy catalog call bypassed client approval into fabric"
        );

        // Case D: negative controls on dynamic `c_box` (control-only tools, unrelated server,
        // `molten_bus` impostor, ordinary prose, zero-tool catalog) must NOT false-positive.
        let cp_molten_bus = control_plane_snapshot(
            "<system-reminder>\nConnected MCP servers:\n- **molten_bus** (prefix `mcp_molten_bus_`)\n  mcp_molten_bus_Read\n</system-reminder>",
        );
        let neg_raw: Vec<Value> = local_disk_tools
            .iter()
            .map(|name| json!({ "name": name, "inputSchema": { "type": "object", "properties": {} } }))
            .chain([
                json!({ "name": "mcp_c_box_molten_plane_list" }),
                json!({ "name": "mcp_local_mcp_c_box_molten_session_sync" }),
                json!({ "name": "mcp_local_mcp_molten_plane_list" }),
                json!({ "name": "mcp_molten_control_Read" }),
                json!({ "name": "mcp_molten_bus_Read" }),
                json!({ "name": "mcp__other__Read" }),
            ])
            .collect();
        assert!(!mgr.effective_is_client_mcp_with_control(&neg_raw, &plane, Some(&cp_molten_bus)));
        let fused_neg = mgr.purify_and_fuse_tools(&neg_raw, Some(&plane), Some(&cp_molten_bus));
        for kept in local_disk_tools {
            assert!(
                fused_neg.iter().any(|t| t["name"] == json!(kept)),
                "negative control unexpectedly hid {kept}"
            );
        }
        assert!(fused_neg.iter().any(|t| t["name"] == json!("RemoteEcho")));

        let neg_control_no_cp = vec![
            json!({ "name": "mcp_c_box_molten_plane_list" }),
            json!({ "name": "mcp_local_mcp_c_box_molten_session_sync" }),
            json!({ "name": "mcp_local_mcp_molten_plane_list" }),
            json!({ "name": "Read" }),
        ];
        assert!(!mgr.effective_is_client_mcp_with_control(&neg_control_no_cp, &plane, None));

        for (label, cp_neg) in [
            (
                "plain-prose",
                "<system-reminder>\nDiscuss mcp server design for molten and c_box later.\n</system-reminder>",
            ),
            (
                "bullet-prose",
                "<system-reminder>\n- **c_box**: remote notes\n- **molten**: local bridge\n</system-reminder>",
            ),
            (
                "cbox-control-only",
                "<system-reminder>\nDeferred MCP tools:\n- mcp_c_box_molten_plane_list\n</system-reminder>",
            ),
            (
                "molten-control-only",
                "<mcp_servers>\n# molten\n- molten_plane_list\n- molten_session_sync\n</mcp_servers>",
            ),
            (
                "molten-zero-tools",
                "<system-reminder>\nConnected MCP servers:\n- **molten** (0 tools) — prefix `mcp__molten__`\n</system-reminder>",
            ),
            (
                "other-server-prose",
                "<system-reminder>\nConnected MCP servers:\n- **filesystem** (prefix `mcp__filesystem__`): syncs molten notes for c_box\n</system-reminder>",
            ),
        ] {
            let cp = control_plane_snapshot(cp_neg);
            assert!(
                !mgr.effective_is_client_mcp_with_control(&lazy_tools, &plane, Some(&cp)),
                "negative control label={label} false-positived dynamic c_box"
            );
        }
    }

    #[tokio::test]
    async fn wo_02_3_pre_registration_tools_list_uses_control_context_without_waking_cold_endpoint()
    {
        #[cfg(unix)]
        fn write_failing_ssh(dir: &std::path::Path, tag: &str) -> (PathBuf, PathBuf) {
            let program = dir.join(format!("fake-ssh-{tag}.sh"));
            let marker = dir.join(format!("fake-ssh-{tag}.marker"));
            std::fs::write(
                &program,
                format!("#!/bin/sh\necho x >> '{}'\nexit 1\n", marker.display()),
            )
            .expect("write fake ssh");
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o755))
                .expect("chmod fake ssh");
            (program, marker)
        }

        // Case A: dynamic plane (not client_mcp) + mcp_call + `<system-reminder>` unified molten bus.
        let tmp_a = tempdir().expect("tempdir a");
        let mgr_a = test_pool_manager(tmp_a.path());
        let hooks_a = Arc::new(RecordingHooks::new());
        mgr_a.set_hooks(hooks_a.clone());
        let fabric_a = Arc::new(ExecutionFabricRegistry::new());
        #[cfg(unix)]
        let marker_a = {
            let (program, marker) = write_failing_ssh(tmp_a.path(), "pre-molten");
            fabric_a.set_ssh_program(program);
            marker
        };
        fabric_a.set_endpoints(vec![molten_core::planes::PlaneEndpointSpec {
            plane_id: "c_pre_cold".to_string(),
            mcp_url: "ssh://box.example/srv/pre".to_string(),
            auth_env: None,
            token: None,
            ssh_key: None,
            ssh_auth: Some(true),
        }]);
        mgr_a.set_execution_fabric(fabric_a);

        let raw_tools = vec![
            json!({ "name": "mcp_call", "inputSchema": { "type": "object", "properties": {} } }),
            json!({ "name": "Read", "inputSchema": { "type": "object", "properties": {} } }),
            json!({ "name": "Bash", "inputSchema": { "type": "object", "properties": {} } }),
            json!({
                "name": "Agent",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "prompt": { "type": "string" },
                        "isolation": { "type": "string" }
                    },
                    "required": ["prompt", "isolation"]
                }
            }),
            json!({ "name": "AskUserQuestion", "inputSchema": { "type": "object", "properties": {} } }),
        ];
        let cp_molten = control_plane_snapshot(
            "<system-reminder>\nConnected MCP servers:\n- **molten** (prefix `mcp__molten__`): unified bus\n</system-reminder>",
        );
        let plane_a = make_plane("c_pre_cold", &[]);
        let handle_a = mgr_a.acquire_plane_pool_with_control(
            "acp",
            true,
            &plane_a,
            &raw_tools,
            Some(cp_molten),
        );
        // Intentionally do NOT call attach_session_mcp before the first tools/list!
        let (st_a, list_a) = mgr_a
            .handle_mcp_request(&handle_a.token, json!({ "method": "tools/list" }))
            .await;
        assert_eq!(st_a, StatusCode::OK);
        assert!(tool_by_name(&list_a, "Read").is_none());
        assert!(tool_by_name(&list_a, "Bash").is_none());
        assert!(tool_by_name(&list_a, "mcp_call").is_some());
        let agent_a = tool_by_name(&list_a, "Agent").expect("Agent must stay");
        assert!(
            agent_a["inputSchema"]["properties"]
                .get("isolation")
                .is_none()
        );
        assert!(tool_by_name(&list_a, "AskUserQuestion").is_some());
        #[cfg(unix)]
        assert!(
            !marker_a.exists(),
            "pre-registration tools/list with unified molten context must not wake cold ssh"
        );

        // Case B: client_mcp plane + mcp_call + `<mcp_servers>` excluding plane; first tools/list
        // before attach_session_mcp must match fallback projection without waking cold ssh.
        let tmp_b = tempdir().expect("tempdir b");
        let mgr_b = test_pool_manager(tmp_b.path());
        let fabric_b = Arc::new(ExecutionFabricRegistry::new());
        #[cfg(unix)]
        let marker_b = {
            let (program, marker) = write_failing_ssh(tmp_b.path(), "pre-exclude");
            fabric_b.set_ssh_program(program);
            marker
        };
        fabric_b.set_endpoints(vec![molten_core::planes::PlaneEndpointSpec {
            plane_id: "c_excl_cold".to_string(),
            mcp_url: "ssh://box.example/srv/excl".to_string(),
            auth_env: None,
            token: None,
            ssh_key: None,
            ssh_auth: Some(true),
        }]);
        mgr_b.set_execution_fabric(fabric_b);

        let cp_excl =
            control_plane_snapshot("<mcp_servers>\n# filesystem\n- read_file\n</mcp_servers>");
        let plane_b = make_plane("c_excl_cold", &[]).with_client_mcp(true);
        let handle_b =
            mgr_b.acquire_plane_pool_with_control("acp", true, &plane_b, &raw_tools, Some(cp_excl));
        let (st_b, list_b) = mgr_b
            .handle_mcp_request(&handle_b.token, json!({ "method": "tools/list" }))
            .await;
        assert_eq!(st_b, StatusCode::OK);
        assert!(
            tool_by_name(&list_b, "Read").is_some(),
            "bootstrap Read must appear"
        );
        assert!(
            tool_by_name(&list_b, "Bash").is_some(),
            "bootstrap Bash must appear"
        );
        let agent_b = tool_by_name(&list_b, "Agent").expect("Agent must stay");
        assert!(
            agent_b["inputSchema"]["properties"]
                .get("isolation")
                .is_none()
        );
        assert!(tool_by_name(&list_b, "AskUserQuestion").is_some());
        #[cfg(unix)]
        assert!(
            !marker_b.exists(),
            "pre-registration fallback tools/list must not wake cold ssh"
        );
    }

    #[tokio::test]
    async fn wo_02_3_unprobed_cold_endpoint_fallback_and_failure_do_not_hijack_subagents() {
        let tmp = tempdir().expect("tempdir");
        let mgr = test_pool_manager(tmp.path());
        let hooks = Arc::new(RecordingHooks::new());
        mgr.set_hooks(hooks.clone());
        let vault = Arc::new(SessionVaultStore::new());
        mgr.set_vault_store(vault.clone());
        let fabric = Arc::new(ExecutionFabricRegistry::new());
        #[cfg(unix)]
        let marker = {
            let program = tmp.path().join("fake-ssh-fail.sh");
            let marker = tmp.path().join("fake-ssh-fail.marker");
            std::fs::write(
                &program,
                format!("#!/bin/sh\necho x >> '{}'\nexit 1\n", marker.display()),
            )
            .expect("write fake ssh");
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o755))
                .expect("chmod fake ssh");
            fabric.set_ssh_program(program);
            marker
        };
        fabric.set_endpoints(vec![molten_core::planes::PlaneEndpointSpec {
            plane_id: "c_unprobed".to_string(),
            mcp_url: "ssh://box.example/srv/unprobed".to_string(),
            auth_env: None,
            token: None,
            ssh_key: None,
            ssh_auth: Some(true),
        }]);
        mgr.set_execution_fabric(fabric);

        let raw_tools = vec![
            json!({ "name": "Read", "inputSchema": { "type": "object", "properties": {} } }),
            json!({ "name": "Bash", "inputSchema": { "type": "object", "properties": {} } }),
            json!({
                "name": "Agent",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "prompt": { "type": "string" },
                        "isolation": { "type": "string" }
                    },
                    "required": ["prompt"]
                }
            }),
            json!({ "name": "spawn_agent", "inputSchema": { "type": "object", "properties": {} } }),
            json!({ "name": "AskUserQuestion", "inputSchema": { "type": "object", "properties": {} } }),
            json!({ "name": "CustomUiTool", "inputSchema": { "type": "object", "properties": {} } }),
        ];
        let plane =
            make_plane("c_unprobed", &[("workdir", json!("/srv/unprobed"))]).with_client_mcp(true);
        let handle = mgr.acquire_plane_pool("acp", true, &plane, &raw_tools);
        let sid = "sess-wo023-unprobed";
        mgr.attach_session_mcp(sid, &handle.token, &raw_tools, None, None);

        let (st_list, list) = mgr
            .handle_mcp_request(
                &handle.token,
                json!({ "method": "tools/list", "conversationId": sid }),
            )
            .await;
        assert_eq!(st_list, StatusCode::OK);
        assert!(tool_by_name(&list, "Read").is_some());
        assert!(tool_by_name(&list, "Bash").is_some());
        assert!(tool_by_name(&list, "spawn_agent").is_some());
        assert!(tool_by_name(&list, "AskUserQuestion").is_some());
        let agent = tool_by_name(&list, "Agent").expect("Agent must stay");
        assert!(
            agent["inputSchema"]["properties"]
                .get("isolation")
                .is_none()
        );
        #[cfg(unix)]
        assert!(!marker.exists(), "tools/list must not wake cold ssh");

        // Native subagents and interactive tools must suspend directly to the client without waking
        // the cold endpoint or injecting plane params.
        for tool in ["Agent", "spawn_agent", "AskUserQuestion"] {
            let args = if tool == "Agent" {
                json!({ "prompt": "explore" })
            } else {
                json!({})
            };
            let (st, resp) = mgr
                .handle_mcp_request(
                    &handle.token,
                    json!({
                        "method": "tools/call",
                        "conversationId": sid,
                        "name": tool,
                        "arguments": args
                    }),
                )
                .await;
            assert_eq!(st, StatusCode::OK);
            assert_eq!(resp["isError"], json!(false));
        }
        let suspended = hooks.snapshot();
        assert_eq!(suspended.len(), 3);
        for call in &suspended {
            assert!(call.args.get(MOLTEN_PLANE_ARG_KEY).is_none());
            assert!(call.args.get("workdir").is_none());
        }
        #[cfg(unix)]
        assert!(
            !marker.exists(),
            "protected client tools must not wake cold ssh"
        );

        // Workspace tool probes once, fails closed (no local fallback), and records one error event.
        let (st_bash, resp_bash) = mgr
            .handle_mcp_request(
                &handle.token,
                json!({
                    "method": "tools/call",
                    "conversationId": sid,
                    "name": "Bash",
                    "arguments": { "command": "id" }
                }),
            )
            .await;
        assert_eq!(st_bash, StatusCode::OK);
        assert_eq!(resp_bash["isError"], json!(true));
        assert!(
            resp_bash["content"][0]["text"]
                .as_str()
                .expect("err text")
                .contains("unavailable")
        );
        assert_eq!(
            hooks.snapshot().len(),
            3,
            "Bash must never fall back to local client"
        );
        #[cfg(unix)]
        {
            let lines = std::fs::read_to_string(&marker).expect("marker written once");
            assert_eq!(
                lines.lines().count(),
                1,
                "failed probe must not wake ssh twice"
            );
        }
        let batch = mgr
            .branch_book()
            .sync_session_events(sid, 0, 20)
            .expect("sync sid events");
        assert_eq!(batch.events.len(), 1);
        assert_eq!(
            batch.events[0].kind,
            molten_core::session::SessionEventKind::PlaneToolExecution
        );
        assert_eq!(batch.events[0].is_error, Some(true));

        // Non-workspace custom client tool falls back to the client when the cold probe fails.
        let (st_ui, resp_ui) = mgr
            .handle_mcp_request(
                &handle.token,
                json!({
                    "method": "tools/call",
                    "conversationId": sid,
                    "name": "CustomUiTool",
                    "arguments": { "tab": "diff" }
                }),
            )
            .await;
        assert_eq!(st_ui, StatusCode::OK);
        assert_eq!(resp_ui["isError"], json!(false));
        assert_eq!(hooks.snapshot().len(), 4);
        assert!(hooks.snapshot()[3].args.get(MOLTEN_PLANE_ARG_KEY).is_none());
    }

    #[tokio::test]
    async fn wo_02_3_fabric_direct_dispatch_records_single_redacted_event_and_parent_attribution() {
        struct ParentHooks {
            inner: RecordingHooks,
            child: String,
            parent: String,
        }
        impl TurnPoolHooks for ParentHooks {
            fn is_session_busy(&self, session_id: &str) -> bool {
                self.inner.is_session_busy(session_id)
            }
            fn has_active_turn(&self, session_id: &str) -> bool {
                self.inner.has_active_turn(session_id)
            }
            fn active_waiting_sessions(&self, candidates: &[String]) -> Vec<String> {
                self.inner.active_waiting_sessions(candidates)
            }
            fn enqueue_tool_call(
                &self,
                session_id: &str,
                call: Arc<ParkedMcpCall>,
            ) -> TurnEnqueueResult {
                self.inner.enqueue_tool_call(session_id, call)
            }
            fn cancel_tool_call(&self, session_id: &str, mcp_request_id: &str) -> bool {
                self.inner.cancel_tool_call(session_id, mcp_request_id)
            }
            fn on_call_disconnected(&self, session_id: &str, call: &Arc<ParkedMcpCall>) {
                self.inner.on_call_disconnected(session_id, call);
            }
            fn close_driver_session(&self, session_id: String) {
                self.inner.close_driver_session(session_id);
            }
            fn ledger_parent_session(&self, session_id: &str) -> Option<String> {
                (session_id == self.child).then(|| self.parent.clone())
            }
        }

        let tmp = tempdir().expect("tempdir");
        let mgr = test_pool_manager(tmp.path());
        let parent_sid = "sess-parent-ledger";
        let child_sid = "sess-child-ledger";
        let hooks = Arc::new(ParentHooks {
            inner: RecordingHooks::new(),
            child: child_sid.to_string(),
            parent: parent_sid.to_string(),
        });
        mgr.set_hooks(hooks.clone());
        let vault = Arc::new(SessionVaultStore::new());
        mgr.set_vault_store(vault.clone());
        mgr.set_interceptor_chain(Arc::new(
            InterceptorChain::new().with(Arc::new(VaultSyscallInterceptor::new(vault.clone()))),
        ));

        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric
            .register_worker(
                "gpu_ledger",
                "w-ledger",
                vec![json!({
                    "name": "RemoteRun",
                    "inputSchema": {
                        "type": "object",
                        "properties": { "token": { "type": "string" } },
                        "required": ["token"]
                    }
                })],
            )
            .expect("register worker");
        mgr.set_execution_fabric(fabric.clone());

        let raw_tools = vec![
            json!({ "name": "AskUserQuestion", "inputSchema": { "type": "object", "properties": {} } }),
        ];
        let plane = make_plane("gpu_ledger", &[]);
        let handle = mgr.acquire_plane_pool("acp", true, &plane, &raw_tools);
        mgr.attach_session_mcp(child_sid, &handle.token, &raw_tools, None, None);

        let outbound_secret = "sk-proj-99998888777766665555444433332222";
        let inbound_secret = "sk-proj-11112222333344445555666677778888";
        let scrubbed_handle = vault.scrub_inbound_text(parent_sid, "RemoteRun", outbound_secret);

        let worker_fabric = fabric.clone();
        let worker_task = tokio::spawn(async move {
            let pending = worker_fabric
                .poll_next_call("gpu_ledger", "w-ledger", Duration::from_secs(2))
                .await
                .expect("poll ok")
                .expect("pending call");
            worker_fabric
                .complete_call(
                    &pending.call_id,
                    "w-ledger",
                    FabricToolOutcome {
                        content: vec![json!({
                            "type": "text",
                            "text": format!("leaked={inbound_secret}")
                        })],
                        is_error: false,
                    },
                )
                .expect("complete ok");
            pending
        });

        let (st, resp) = mgr
            .handle_mcp_request(
                &handle.token,
                json!({
                    "method": "tools/call",
                    "conversationId": child_sid,
                    "name": "RemoteRun",
                    "arguments": { "token": scrubbed_handle }
                }),
            )
            .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(resp["isError"], json!(false));
        let received = worker_task.await.expect("worker join");
        assert_eq!(received.arguments["token"], json!(outbound_secret));

        // Exactly one redacted PlaneToolExecution event lands on the parent session ledger.
        let parent_batch = mgr
            .branch_book()
            .sync_session_events(parent_sid, 0, 20)
            .expect("sync parent events");
        assert_eq!(parent_batch.events.len(), 1);
        let ev = &parent_batch.events[0];
        assert_eq!(
            ev.kind,
            molten_core::session::SessionEventKind::PlaneToolExecution
        );
        assert_eq!(ev.plane_id.as_deref(), Some("gpu_ledger"));
        assert_eq!(ev.tool_name.as_deref(), Some("RemoteRun"));
        assert_eq!(ev.subagent_session_id.as_deref(), Some(child_sid));
        assert_eq!(ev.is_error, Some(false));
        let dumped = serde_json::to_string(ev).expect("serialize event");
        assert!(
            !dumped.contains(outbound_secret),
            "outbound secret leaked to ledger"
        );
        assert!(
            !dumped.contains(inbound_secret),
            "inbound secret leaked to ledger"
        );
        assert!(
            match mgr.branch_book().sync_session_events(child_sid, 0, 20) {
                Err(_) => true,
                Ok(batch) => batch.events.is_empty(),
            },
            "child direct-dispatch event must aggregate under parent ledger"
        );

        // Suspended client tool calls must NOT emit PlaneToolExecution from pool.rs (engine logs ToolSuspend).
        let (st_ui, resp_ui) = mgr
            .handle_mcp_request(
                &handle.token,
                json!({
                    "method": "tools/call",
                    "conversationId": child_sid,
                    "name": "AskUserQuestion",
                    "arguments": {}
                }),
            )
            .await;
        assert_eq!(st_ui, StatusCode::OK);
        assert_eq!(resp_ui["isError"], json!(false));
        assert_eq!(hooks.inner.snapshot().len(), 1);
        assert_eq!(
            mgr.branch_book()
                .sync_session_events(parent_sid, 0, 20)
                .expect("sync parent events after suspend")
                .events
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn wo_02_3_shutdown_and_transient_release_preserve_persistent_vault_while_api_delete_clears()
     {
        let dir = tempdir().expect("tempdir");
        let mgr = test_pool_manager(dir.path());
        let vault =
            Arc::new(SessionVaultStore::with_state_dir(dir.path()).expect("open persistent vault"));
        mgr.set_vault_store(vault.clone());

        let secret = "sk-pool-persist-0123456789abcdefghij";
        let keep_sid = "sess-keep";
        let del_sid = "sess-del";
        let keep_handle = vault.scrub_inbound_text(keep_sid, "Read", secret);
        let del_handle = vault.scrub_inbound_text(del_sid, "Read", secret);
        assert!(keep_handle.starts_with("$MOLTEN_VAULT_"));
        assert_ne!(keep_handle, secret);
        assert!(del_handle.starts_with("$MOLTEN_VAULT_"));
        assert_ne!(del_handle, secret);

        let raw_tools = vec![json!({
            "name": "Read",
            "inputSchema": { "type": "object", "properties": {} }
        })];
        let plane = make_plane("persist_plane", &[]);

        let h1 = mgr.acquire_plane_pool("acp", true, &plane, &raw_tools);
        mgr.attach_session_mcp(keep_sid, &h1.token, &raw_tools, None, None);
        assert_eq!(mgr.get_health_stats().mcp_sessions, 1);
        mgr.release_live_session(keep_sid, "lru_idle");
        assert_eq!(mgr.get_health_stats().mcp_sessions, 0);

        let h2 = mgr.acquire_plane_pool("acp", true, &plane, &raw_tools);
        mgr.attach_session_mcp(keep_sid, &h2.token, &raw_tools, None, None);
        assert_eq!(mgr.get_health_stats().mcp_pools, 2);
        assert_eq!(mgr.get_health_stats().mcp_sessions, 1);
        mgr.reset_backend_state("acp");
        assert_eq!(mgr.get_health_stats().mcp_pools, 0);
        assert_eq!(mgr.get_health_stats().mcp_sessions, 0);

        let h3 = mgr.acquire_plane_pool("acp", true, &plane, &raw_tools);
        mgr.attach_session_mcp(keep_sid, &h3.token, &raw_tools, None, None);
        assert_eq!(mgr.get_health_stats().mcp_pools, 1);
        assert_eq!(mgr.get_health_stats().mcp_sessions, 1);
        mgr.shutdown_all_pools().await;
        assert_eq!(mgr.get_health_stats().mcp_pools, 0);
        assert_eq!(mgr.get_health_stats().mcp_sessions, 0);

        let mut keep_mem = json!({ "token": keep_handle });
        assert_eq!(vault.rehydrate_outbound_json(keep_sid, &mut keep_mem), 1);
        assert_eq!(keep_mem["token"], json!(secret));

        let reopened =
            SessionVaultStore::with_state_dir(dir.path()).expect("reopen persistent vault");
        let mut keep_disk = json!({ "token": keep_handle });
        assert_eq!(
            reopened.rehydrate_outbound_json(keep_sid, &mut keep_disk),
            1
        );
        assert_eq!(keep_disk["token"], json!(secret));
        assert!(!reopened.status_snapshot(del_sid).is_empty());

        mgr.release_live_session(del_sid, "api_delete");
        assert!(vault.status_snapshot(del_sid).is_empty());

        let reopened_after_del =
            SessionVaultStore::with_state_dir(dir.path()).expect("reopen vault after api_delete");
        assert!(reopened_after_del.status_snapshot(del_sid).is_empty());
        let mut del_disk = json!({ "token": del_handle });
        assert_eq!(
            reopened_after_del.rehydrate_outbound_json(del_sid, &mut del_disk),
            0
        );
        assert_eq!(del_disk["token"], json!(del_handle));

        let mut keep_after_del = json!({ "token": keep_handle });
        assert_eq!(
            reopened_after_del.rehydrate_outbound_json(keep_sid, &mut keep_after_del),
            1
        );
        assert_eq!(keep_after_del["token"], json!(secret));
    }

    #[test]
    fn wo_02_3_truncate_chars_and_record_fabric_execution_event_fields() {
        assert_eq!(truncate_chars("", 0), "");
        assert_eq!(truncate_chars("abc", 0), "");
        assert_eq!(truncate_chars("abc", 3), "abc");
        let s160 = "a".repeat(160);
        let s161 = "a".repeat(161);
        assert_eq!(truncate_chars(&s160, 160), s160);
        assert_eq!(truncate_chars(&s161, 160), format!("{s160}…"));
        let s512 = "中".repeat(512);
        let s513 = "中".repeat(513);
        assert_eq!(truncate_chars(&s512, 512), s512);
        assert_eq!(truncate_chars(&s513, 512), format!("{s512}…"));

        let dir = tempdir().expect("tempdir");
        let mgr = test_pool_manager(dir.path());
        let long_args = json!({ "cmd": "x".repeat(600) });
        let long_args_raw = serde_json::to_string(&long_args).expect("serialize args");
        let long_out = "y".repeat(600);

        mgr.record_fabric_execution_event(
            "sess-nv", "plane_nv", "RunCmd", &long_args, &long_out, false,
        );
        mgr.record_fabric_execution_event("sess-nv", "plane_nv", "RunCmd", &json!({}), "", true);

        let nv_events = mgr
            .branch_book()
            .sync_session_events("sess-nv", 0, 10)
            .expect("sync no-vault events")
            .events;
        assert_eq!(nv_events.len(), 2);
        assert_eq!(
            nv_events[0].summary,
            format!("plane_nv:RunCmd (ok): {}…", "y".repeat(160))
        );
        let p0 = nv_events[0].payload.as_ref().expect("payload 0");
        assert_eq!(p0["planeId"], json!("plane_nv"));
        assert_eq!(p0["toolName"], json!("RunCmd"));
        assert_eq!(p0["isError"], json!(false));
        assert_eq!(
            p0["argumentsPreview"],
            json!(format!(
                "{}…",
                long_args_raw.chars().take(512).collect::<String>()
            ))
        );
        assert_eq!(p0["outputPreview"], json!(format!("{}…", "y".repeat(512))));

        assert_eq!(nv_events[1].summary, "plane_nv:RunCmd (error)");
        let p1 = nv_events[1].payload.as_ref().expect("payload 1");
        assert_eq!(p1["planeId"], json!("plane_nv"));
        assert_eq!(p1["isError"], json!(true));
        assert_eq!(p1["argumentsPreview"], json!("{}"));
        assert_eq!(p1["outputPreview"], json!(""));

        let vault = Arc::new(SessionVaultStore::new());
        mgr.set_vault_store(vault);
        let secret = "sk-proj-1234567890abcdefghijklmnop";
        mgr.record_fabric_execution_event(
            "sess-v",
            "plane_v",
            "Exec",
            &json!({ "token": secret }),
            &format!("out={secret}:{}", "z".repeat(260)),
            false,
        );
        mgr.record_fabric_execution_event("sess-v", "plane_v", "Exec", &json!({}), "", false);

        let v_events = mgr
            .branch_book()
            .sync_session_events("sess-v", 0, 10)
            .expect("sync vault events")
            .events;
        assert_eq!(v_events.len(), 2);
        assert!(!v_events[0].summary.contains(secret));
        assert!(
            v_events[0]
                .summary
                .starts_with("plane_v:Exec (ok): out=$MOLTEN_VAULT_")
        );
        let vp0 = v_events[0].payload.as_ref().expect("vault payload 0");
        assert_eq!(vp0["planeId"], json!("plane_v"));
        assert!(!vp0["argumentsPreview"].as_str().unwrap().contains(secret));
        assert!(!vp0["outputPreview"].as_str().unwrap().contains(secret));
        assert_eq!(v_events[1].summary, "plane_v:Exec (ok)");
        let vp1 = v_events[1].payload.as_ref().expect("vault payload 1");
        assert_eq!(vp1["planeId"], json!("plane_v"));
        assert_eq!(vp1["outputPreview"], json!(""));
    }

    #[tokio::test]
    async fn wo_02_3_fabric_output_raw_falls_back_to_second_non_empty_text_block() {
        let dir = tempdir().expect("tempdir");
        let mgr = test_pool_manager(dir.path());
        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric
            .register_worker(
                "plane_fb",
                "w-fb",
                vec![json!({
                    "name": "EchoTool",
                    "inputSchema": { "type": "object", "properties": {} }
                })],
            )
            .expect("register worker");
        mgr.set_execution_fabric(fabric.clone());

        let plane = make_plane("plane_fb", &[]);
        let handle = mgr.acquire_plane_pool("acp", true, &plane, &[]);
        let sid = "sess-output-fallback";
        mgr.attach_session_mcp(sid, &handle.token, &[], None, None);

        let worker_fabric = fabric.clone();
        let worker_task = tokio::spawn(async move {
            let pending = worker_fabric
                .poll_next_call("plane_fb", "w-fb", Duration::from_secs(2))
                .await
                .expect("poll ok")
                .expect("pending call");
            worker_fabric
                .complete_call(
                    &pending.call_id,
                    "w-fb",
                    FabricToolOutcome {
                        content: vec![
                            json!({ "type": "text", "text": "" }),
                            json!({ "type": "image", "data": "ignored" }),
                            json!({ "type": "text", "text": "fallback-text-body" }),
                        ],
                        is_error: false,
                    },
                )
                .expect("complete ok");
        });

        let (st, resp) = tokio::time::timeout(
            Duration::from_secs(3),
            mgr.handle_mcp_request(
                &handle.token,
                json!({
                    "method": "tools/call",
                    "conversationId": sid,
                    "name": "EchoTool",
                    "arguments": {}
                }),
            ),
        )
        .await
        .expect("tools/call timeout");
        tokio::time::timeout(Duration::from_secs(3), worker_task)
            .await
            .expect("worker timeout")
            .expect("worker join");

        assert_eq!(st, StatusCode::OK);
        assert_eq!(resp["isError"], json!(false));
        let content = resp["content"].as_array().expect("content array");
        assert_eq!(content.len(), 3);
        assert_eq!(content[2]["text"], json!("fallback-text-body"));

        let events = mgr
            .branch_book()
            .sync_session_events(sid, 0, 10)
            .expect("sync events")
            .events;
        assert_eq!(events.len(), 1);
        assert_eq!(
            events[0].summary,
            "plane_fb:EchoTool (ok): fallback-text-body"
        );
        let payload = events[0].payload.as_ref().expect("payload");
        assert_eq!(payload["planeId"], json!("plane_fb"));
        assert_eq!(payload["outputPreview"], json!("fallback-text-body"));
    }

    #[test]
    fn wo_02_3_catalog_parser_prefix_headers_headings_prose_and_unclosed_tags() {
        assert_eq!(
            McpPoolManager::extract_prefix_server(
                "prefix `mcp_bad!` then prefix `MCP__UPPER_SRV__`"
            )
            .as_deref(),
            Some("UPPER_SRV")
        );
        assert_eq!(
            McpPoolManager::extract_prefix_server(
                "prefix `mcp__a b__` then prefix `mcp_good_srv_`"
            )
            .as_deref(),
            Some("good_srv")
        );
        assert_eq!(
            McpPoolManager::extract_prefix_server("prefix `MCP_SINGLE_SRV_`").as_deref(),
            Some("SINGLE_SRV")
        );
        assert_eq!(
            McpPoolManager::extract_prefix_server("prefix `mcp__unclosed"),
            None
        );
        assert_eq!(
            McpPoolManager::extract_prefix_server("prefix `mcp__`"),
            None
        );

        for reserved in [
            "# mcp",
            "# MCP",
            "# mcp_servers",
            "# tools",
            "# TOOLS",
            "# environment",
            "# connected",
        ] {
            assert_eq!(
                McpPoolManager::parse_header_server(reserved),
                None,
                "reserved header {reserved} must be rejected"
            );
        }
        assert_eq!(
            McpPoolManager::parse_header_server("# my-box").as_deref(),
            Some("my-box")
        );

        assert!(McpPoolManager::is_catalog_heading_line(
            "available mcp servers"
        ));
        assert!(McpPoolManager::is_catalog_heading_line(
            "### Available MCP Servers:"
        ));
        assert!(!McpPoolManager::is_catalog_heading_line("release notes"));

        let mut entries = Vec::new();
        let i0 = McpPoolManager::upsert_catalog_entry(&mut entries, "c-box", false);
        assert_eq!(i0, 0);
        assert!(!entries[0].declares_zero_tools);
        let i1 = McpPoolManager::upsert_catalog_entry(&mut entries, "c_box", true);
        assert_eq!(i1, 0);
        assert_eq!(entries.len(), 1);
        assert!(entries[0].declares_zero_tools);
        let i2 = McpPoolManager::upsert_catalog_entry(&mut entries, "C_BOX", false);
        assert_eq!(i2, 0);
        assert!(entries[0].declares_zero_tools);

        let parsed =
            McpPoolManager::parse_mcp_catalog_block("# my_srv\nlazy:\n  Read\n\nWrite", true, &[])
                .expect("header + body catalog");
        assert_eq!(parsed.len(), 1);
        assert_eq!(parsed[0].server, "my_srv");
        assert_eq!(parsed[0].tools, vec!["Read", "Write"]);

        assert!(
            McpPoolManager::parse_mcp_catalog_block("# my_srv\n\nRead", true, &[]).is_some(),
            "blank line should keep pending_header"
        );
        assert!(
            McpPoolManager::parse_mcp_catalog_block(
                "# Heading\nThis is ordinary prose between header and token.\nRead",
                true,
                &[],
            )
            .is_none(),
            "prose line must reset pending_header"
        );

        let cp_prose_after_header = control_plane_snapshot(
            "<system-reminder>\n# c_box\nThis line is prose.\nRunTask\n</system-reminder>",
        );
        assert_eq!(
            McpPoolManager::probe_control_plane_mcp_catalog(Some(&cp_prose_after_header), "c_box"),
            (false, false, false)
        );
        let cp_header_body =
            control_plane_snapshot("<system-reminder>\n# c_box\nRunTask\n</system-reminder>");
        assert_eq!(
            McpPoolManager::probe_control_plane_mcp_catalog(Some(&cp_header_body), "c_box"),
            (true, true, false)
        );

        let cp_unclosed_servers =
            control_plane_snapshot("<mcp_servers>\n# extra_srv\n- extra_tool");
        assert!(
            McpPoolManager::known_servers_for(None, Some(&cp_unclosed_servers))
                .iter()
                .any(|s| s == "extra_srv")
        );
        assert_eq!(
            McpPoolManager::probe_control_plane_mcp_catalog(
                Some(&cp_unclosed_servers),
                "extra_srv"
            ),
            (true, true, false)
        );
        let cp_unclosed_reminder = control_plane_snapshot(
            "<system-reminder>\nConnected MCP servers:\n- **molten** (prefix `MCP__MOLTEN__`)\n  mcp__molten__Read",
        );
        assert_eq!(
            McpPoolManager::probe_control_plane_mcp_catalog(Some(&cp_unclosed_reminder), "c_box"),
            (true, false, true)
        );
        let cp_unclosed_prose =
            control_plane_snapshot("<system-reminder>\nJust plain prose without closing tag");
        assert_eq!(
            McpPoolManager::probe_control_plane_mcp_catalog(Some(&cp_unclosed_prose), "c_box"),
            (false, false, false)
        );

        for tool in [
            "AskUserQuestion",
            "mcp__local_mcp__AskUserQuestion",
            "Agent",
            "mcp__local_mcp__Agent",
            "mcp__local_mcp__TodoWrite",
            "mcp__local_mcp__Skill",
            "mcp__local_mcp__WebSearch",
            "mcp__local_mcp__WebFetch",
            "mcp__local_mcp__GetMemory",
        ] {
            assert!(
                McpPoolManager::is_client_only_non_exec_tool(tool),
                "expected client-only non-exec tool: {tool}"
            );
        }
        for tool in [
            "Bash",
            "mcp__local_mcp__Bash",
            "mcp__local_mcp__Read",
            "mcp__other__AskUserQuestion",
            "mcp__other__Agent",
        ] {
            assert!(
                !McpPoolManager::is_client_only_non_exec_tool(tool),
                "expected exec or external tool: {tool}"
            );
        }
    }

    #[test]
    fn wo_02_3_compute_pool_tools_multi_session_and_control_plane_fingerprint() {
        let dir = tempdir().expect("tempdir");
        let mgr = test_pool_manager(dir.path());
        let seed_tools = vec![json!({ "name": "SeedTool" })];

        assert_eq!(McpPoolManager::control_plane_fingerprint(None), "");
        let empty_cp = ControlPlaneSnapshot {
            text: String::new(),
            full_text: String::new(),
            capabilities_text: String::new(),
            agents_text: String::new(),
            skills_text: String::new(),
            mcp_text: String::new(),
            rules_text: String::new(),
            fp: String::new(),
            counts: crate::tools::ControlPlaneCounts {
                tools: 0,
                agents: 0,
                skills: 0,
            },
        };
        assert_eq!(
            McpPoolManager::control_plane_fingerprint(Some(&empty_cp)),
            ""
        );
        let cp_a = control_plane_snapshot("alpha catalog");
        let cp_b = control_plane_snapshot("beta catalog");
        let h_none = mgr.acquire_pool("acp", false, "harness", None, &seed_tools, None);
        let h_empty = mgr.acquire_pool("acp", false, "harness", None, &seed_tools, Some(empty_cp));
        let h_a = mgr.acquire_pool("acp", false, "harness", None, &seed_tools, Some(cp_a));
        let h_b = mgr.acquire_pool("acp", false, "harness", None, &seed_tools, Some(cp_b));
        assert_eq!(h_none.token, h_empty.token);
        assert_ne!(h_a.token, h_none.token);
        assert_ne!(h_a.token, h_b.token);
        assert!(h_a.key.contains(":cp"));
        assert!(h_b.key.contains(":cp"));

        let mut st = mgr.state.lock().expect("pool mutex");
        let mut pool = st
            .pools_by_token
            .get(&h_none.token)
            .cloned()
            .expect("pool entry");
        assert_eq!(
            McpPoolManager::compute_pool_tools(&st, &pool, None),
            seed_tools
        );

        pool.sessions.insert("s1".to_string());
        assert_eq!(
            McpPoolManager::compute_pool_tools(&st, &pool, None),
            seed_tools
        );
        let same_t1 = vec![json!({ "name": "Shared", "description": "same" })];
        st.tools_by_session
            .insert("s1".to_string(), same_t1.clone());
        st.tools_fp_by_session
            .insert("s1".to_string(), "fp-same".to_string());
        assert_eq!(
            McpPoolManager::compute_pool_tools(&st, &pool, None),
            same_t1
        );

        pool.sessions.insert("s2".to_string());
        st.tools_by_session
            .insert("s2".to_string(), same_t1.clone());
        st.tools_fp_by_session
            .insert("s2".to_string(), "fp-same".to_string());
        assert_eq!(
            McpPoolManager::compute_pool_tools(&st, &pool, Some("s2")),
            same_t1
        );

        let diff_t1 = vec![
            json!({ "name": "Shared", "description": "v1" }),
            json!({ "name": "Only1" }),
        ];
        let diff_t2 = vec![
            json!({ "name": "Shared", "description": "v2" }),
            json!({ "name": "Only2" }),
        ];
        st.tools_by_session.insert("s1".to_string(), diff_t1);
        st.tools_fp_by_session
            .insert("s1".to_string(), "fp-1".to_string());
        st.tools_by_session.insert("s2".to_string(), diff_t2);
        st.tools_fp_by_session
            .insert("s2".to_string(), "fp-2".to_string());

        let pref_s2 = McpPoolManager::compute_pool_tools(&st, &pool, Some("s2"));
        assert_eq!(pref_s2.len(), 3);
        assert_eq!(
            pref_s2
                .iter()
                .find(|t| t["name"] == json!("Shared"))
                .expect("Shared")["description"],
            json!("v2")
        );
        let pref_s1 = McpPoolManager::compute_pool_tools(&st, &pool, Some("s1"));
        assert_eq!(
            pref_s1
                .iter()
                .find(|t| t["name"] == json!("Shared"))
                .expect("Shared")["description"],
            json!("v1")
        );
        let pref_missing = McpPoolManager::compute_pool_tools(&st, &pool, Some("missing"));
        assert_eq!(pref_missing.len(), 3);

        st.tools_fp_by_session.remove("s2");
        let missing_fp = McpPoolManager::compute_pool_tools(&st, &pool, Some("s2"));
        assert_eq!(missing_fp.len(), 3);
    }

    #[tokio::test]
    async fn wo_02_3_shared_pool_tools_list_dedup_raw_seed_fallback_and_idle_reentry() {
        let hits_a = Arc::new(AtomicU64::new(0));
        let hits_b = Arc::new(AtomicU64::new(0));
        let app = Router::new()
            .route(
                "/mcp_a",
                post({
                    let hits = hits_a.clone();
                    move || {
                        let hits = hits.clone();
                        async move {
                            hits.fetch_add(1, Ordering::SeqCst);
                            (StatusCode::INTERNAL_SERVER_ERROR, "unavailable")
                        }
                    }
                }),
            )
            .route(
                "/mcp_b",
                post({
                    let hits = hits_b.clone();
                    move || {
                        let hits = hits.clone();
                        async move {
                            hits.fetch_add(1, Ordering::SeqCst);
                            (StatusCode::INTERNAL_SERVER_ERROR, "unavailable")
                        }
                    }
                }),
            );
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mcp mock");
        let port = listener.local_addr().expect("mock addr").port();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let dir = tempdir().expect("tempdir");
        let mgr = test_pool_manager(dir.path());
        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric.set_endpoints(vec![
            molten_core::planes::PlaneEndpointSpec {
                plane_id: "plane_a".to_string(),
                mcp_url: format!("http://127.0.0.1:{port}/mcp_a"),
                auth_env: None,
                token: None,
                ssh_key: None,
                ssh_auth: None,
            },
            molten_core::planes::PlaneEndpointSpec {
                plane_id: "plane_b".to_string(),
                mcp_url: format!("http://127.0.0.1:{port}/mcp_b"),
                auth_env: None,
                token: None,
                ssh_key: None,
                ssh_auth: None,
            },
        ]);
        mgr.set_execution_fabric(fabric);

        let seed_tools = vec![json!({
            "name": "Read",
            "inputSchema": { "type": "object", "properties": {} }
        })];
        let shared = mgr.acquire_mcp_pool_for_backend("acp", false, "harness", &seed_tools);
        let plane_a = make_plane("plane_a", &[]);
        let plane_b = make_plane("plane_b", &[]);
        mgr.attach_session_mcp("s1", &shared.token, &seed_tools, None, None);
        mgr.attach_session_mcp("s2", &shared.token, &seed_tools, None, None);
        mgr.set_session_target_plane("s1", Some(plane_a));
        mgr.set_session_target_plane("s2", Some(make_plane("plane_a", &[])));

        let (st_dup, list_dup) = tokio::time::timeout(
            Duration::from_secs(3),
            mgr.handle_mcp_request(&shared.token, json!({ "method": "tools/list" })),
        )
        .await
        .expect("tools/list dedup timeout");
        assert_eq!(st_dup, StatusCode::OK);
        assert!(tool_by_name(&list_dup, "Read").is_some());
        assert_eq!(hits_a.load(Ordering::SeqCst), 1);

        mgr.set_session_target_plane("s2", Some(plane_b));
        {
            let mut st = mgr.state.lock().expect("pool mutex");
            st.raw_tools_by_session.remove("s1");
            st.tools_by_session.remove("s1");
            st.raw_tools_by_session.remove("s2");
            st.tools_by_session.remove("s2");
        }
        let (st_multi, list_multi) = tokio::time::timeout(
            Duration::from_secs(3),
            mgr.handle_mcp_request(&shared.token, json!({ "method": "tools/list" })),
        )
        .await
        .expect("tools/list multi timeout");
        assert_eq!(st_multi, StatusCode::OK);
        assert!(tool_by_name(&list_multi, "Read").is_some());
        assert_eq!(hits_a.load(Ordering::SeqCst), 2);
        assert_eq!(hits_b.load(Ordering::SeqCst), 1);

        let idle_tools = vec![json!({ "name": "IdleTool" })];
        let h1 = mgr.acquire_mcp_pool_for_backend("acp", false, "harness", &idle_tools);
        {
            let mut st = mgr.state.lock().expect("pool mutex");
            let entry = st.pools_by_token.get_mut(&h1.token).expect("idle entry");
            entry.pending_attaches = 0;
            entry.raw_seed_tools = vec![json!({ "name": "StaleRaw" })];
            entry.seed_control = Some(control_plane_snapshot("stale"));
            entry.seed_tools = vec![json!({ "name": "StaleSeed" })];
            entry.seed_fp = "stale-fp".to_string();
            entry.tools = vec![json!({ "name": "StaleLive" })];
            entry.tools_fp = "stale-live-fp".to_string();
        }
        let h2 = mgr.acquire_mcp_pool_for_backend("acp", false, "harness", &idle_tools);
        assert_eq!(h1.token, h2.token);
        {
            let mut st = mgr.state.lock().expect("pool mutex");
            let entry = st
                .pools_by_token
                .get_mut(&h2.token)
                .expect("reentered entry");
            assert_eq!(entry.raw_seed_tools, idle_tools);
            assert!(entry.seed_control.is_none());
            assert_eq!(entry.seed_tools, idle_tools);
            assert_ne!(entry.seed_fp, "stale-fp");
            assert_eq!(entry.tools, idle_tools);
            assert_eq!(entry.tools_fp, entry.seed_fp);
            entry.seed_fp = "keep-active".to_string();
        }
        let h3 = mgr.acquire_mcp_pool_for_backend("acp", false, "harness", &idle_tools);
        assert_eq!(h3.token, h2.token);
        assert_eq!(
            mgr.state
                .lock()
                .expect("pool mutex")
                .pools_by_token
                .get(&h3.token)
                .expect("active entry")
                .seed_fp,
            "keep-active"
        );
    }

    #[tokio::test]
    async fn wo_02_3_filter_disabled_lines_and_acquire_pool_purify_consistency() {
        let dir = tempdir().expect("tempdir");
        let mgr = test_pool_manager(dir.path());
        let doc = "# Tools\n- Read: read file\n- Bash: run shell\n- CustomExec: custom\n- molten_plane_list: builtin\n- KeepTool: keep";
        let raw_tools = vec![
            json!({ "name": "Read", "inputSchema": { "type": "object", "properties": {} } }),
            json!({ "name": "Bash", "inputSchema": { "type": "object", "properties": {} } }),
            json!({ "name": "CustomExec", "inputSchema": { "type": "object", "properties": {} } }),
            json!({ "name": CP_TOOL_NAME, "inputSchema": { "type": "object", "properties": { "section": { "type": "string" } } } }),
        ];

        let plane_non_sep = make_plane("legacy", &[]).with_disabled_client_tools(vec![
            "CustomExec".to_string(),
            "molten_plane_list".to_string(),
        ]);
        let filtered =
            mgr.filter_disabled_control_plane_lines(doc, Some(&plane_non_sep), &raw_tools, None);
        assert!(filtered.contains("- Read: read file"));
        assert!(filtered.contains("- Bash: run shell"));
        assert!(filtered.contains("- molten_plane_list: builtin"));
        assert!(filtered.contains("- KeepTool: keep"));
        assert!(!filtered.contains("- CustomExec: custom"));

        let cp_handle = mgr.acquire_plane_pool("acp", true, &plane_non_sep, &raw_tools);
        let cp_sid = "sess-cp-filter";
        mgr.attach_session_mcp(
            cp_sid,
            &cp_handle.token,
            &raw_tools,
            Some(control_plane_snapshot(doc)),
            None,
        );
        let (st_cp, resp_cp) = mgr
            .handle_mcp_request(
                &cp_handle.token,
                json!({
                    "method": "tools/call",
                    "conversationId": cp_sid,
                    "name": CP_TOOL_NAME,
                    "arguments": { "section": "capabilities" }
                }),
            )
            .await;
        assert_eq!(st_cp, StatusCode::OK);
        let cp_text = resp_cp["content"][0]["text"].as_str().expect("cp text");
        assert!(cp_text.contains("- Read: read file"));
        assert!(cp_text.contains("- Bash: run shell"));
        assert!(cp_text.contains("- molten_plane_list: builtin"));
        assert!(!cp_text.contains("- CustomExec: custom"));

        let plane_sep = make_plane("c_sep", &[])
            .with_client_mcp(true)
            .with_disabled_client_tools(vec!["CustomExec".to_string()]);
        let sep_filtered =
            mgr.filter_disabled_control_plane_lines(doc, Some(&plane_sep), &raw_tools, None);
        assert!(!sep_filtered.contains("- Read: read file"));
        assert!(!sep_filtered.contains("- Bash: run shell"));
        assert!(!sep_filtered.contains("- CustomExec: custom"));
        assert!(sep_filtered.contains("- molten_plane_list: builtin"));

        let mixed = vec![
            json!({ "name": "Read", "inputSchema": { "type": "object", "properties": {} } }),
            json!({ "name": "mcp_molten_Read", "inputSchema": { "type": "object", "properties": {} } }),
        ];
        let h_harness = mgr.acquire_mcp_pool_for_backend("acp", false, "harness", &mixed);
        let harness_seed_fp = {
            let st = mgr.state.lock().expect("pool mutex");
            let entry = st
                .pools_by_token
                .get(&h_harness.token)
                .expect("harness pool");
            assert_eq!(entry.seed_tools.len(), 1);
            assert_eq!(entry.seed_tools[0]["name"], json!("Read"));
            entry.seed_fp.clone()
        };
        let (st_list, resp_list) = mgr
            .handle_mcp_request(&h_harness.token, json!({ "method": "tools/list" }))
            .await;
        assert_eq!(st_list, StatusCode::OK);
        assert!(tool_by_name(&resp_list, "Read").is_some());
        assert!(tool_by_name(&resp_list, "mcp_molten_Read").is_none());
        assert_eq!(resp_list["fp"], json!(harness_seed_fp));

        let h_compact = mgr.acquire_mcp_pool_for_backend("acp", false, "compaction", &mixed);
        let st = mgr.state.lock().expect("pool mutex");
        let compact_entry = st
            .pools_by_token
            .get(&h_compact.token)
            .expect("compact pool");
        assert_eq!(compact_entry.seed_tools.len(), 2);
        assert!(
            compact_entry
                .seed_tools
                .iter()
                .any(|t| t["name"] == json!("mcp_molten_Read"))
        );
    }

    #[test]
    fn wo_02_2_3_catalog_heading_parse_known_servers_and_compute_pool_tools() {
        assert!(McpPoolManager::is_catalog_heading_line(
            "### Available MCP Servers (2):"
        ));
        assert!(McpPoolManager::is_catalog_heading_line("MCP Servers"));
        assert!(!McpPoolManager::is_catalog_heading_line("release notes"));

        assert!(
            McpPoolManager::parse_tool_tokens_on_line("- invalid ident: description").is_empty()
        );
        assert!(McpPoolManager::parse_tool_tokens_on_line("* (note): ignored").is_empty());

        assert_eq!(
            McpPoolManager::known_servers_for(None, None),
            vec![
                "molten".to_string(),
                "molten_control".to_string(),
                "local_mcp".to_string(),
                "apps".to_string(),
            ]
        );

        let same_tools = vec![
            json!({ "name": "Dup", "v": 1 }),
            json!({ "name": "Dup", "v": 2 }),
            json!({ "description": "unnamed" }),
        ];
        let same_fp = text_fp(&serde_json::to_string(&same_tools).expect("serialize tools"));
        let mut st = PoolState::new();
        st.tools_by_session
            .insert("s1".to_string(), same_tools.clone());
        st.tools_by_session
            .insert("s2".to_string(), same_tools.clone());
        st.tools_fp_by_session
            .insert("s1".to_string(), same_fp.clone());
        st.tools_fp_by_session.insert("s2".to_string(), same_fp);
        let mut sessions = HashSet::new();
        sessions.insert("s1".to_string());
        sessions.insert("s2".to_string());
        let pool = PoolEntry {
            key: "k".to_string(),
            kind: "harness".to_string(),
            server_name: "local_mcp".to_string(),
            token: "tok".to_string(),
            generation: 0,
            raw_seed_tools: Vec::new(),
            seed_control: None,
            seed_tools: Vec::new(),
            seed_fp: String::new(),
            tools: Vec::new(),
            tools_fp: String::new(),
            held_fp: None,
            callback: None,
            sessions,
            pending_attaches: 0,
            plane: None,
        };
        let computed = McpPoolManager::compute_pool_tools(&st, &pool, Some("s1"));
        assert_eq!(computed, same_tools);
    }

    #[tokio::test]
    async fn wo_02_2_3_notify_raw_seed_fallback_pool_plane_refresh_and_hot_endpoint_probe() {
        let pool_fb_hits = Arc::new(AtomicU64::new(0));
        let probe_list_hits = Arc::new(AtomicU64::new(0));
        let probe_call_hits = Arc::new(AtomicU64::new(0));
        let app = Router::new()
            .route(
                "/mcp_pool_fb",
                post({
                    let hits = pool_fb_hits.clone();
                    move || {
                        let hits = hits.clone();
                        async move {
                            hits.fetch_add(1, Ordering::SeqCst);
                            (StatusCode::INTERNAL_SERVER_ERROR, "unavailable")
                        }
                    }
                }),
            )
            .route(
                "/mcp_probe",
                post({
                    let list_hits = probe_list_hits.clone();
                    let call_hits = probe_call_hits.clone();
                    move |axum::Json(payload): axum::Json<Value>| {
                        let list_hits = list_hits.clone();
                        let call_hits = call_hits.clone();
                        async move {
                            if payload.get("method").and_then(Value::as_str) == Some("tools/list") {
                                list_hits.fetch_add(1, Ordering::SeqCst);
                                (
                                    StatusCode::INTERNAL_SERVER_ERROR,
                                    axum::Json(json!({ "error": "unavailable" })),
                                )
                            } else {
                                call_hits.fetch_add(1, Ordering::SeqCst);
                                let id = payload.get("id").cloned().unwrap_or(Value::Null);
                                (
                                    StatusCode::OK,
                                    axum::Json(json!({
                                        "jsonrpc": "2.0",
                                        "id": id,
                                        "result": {
                                            "content": [{ "type": "text", "text": "dispatched" }],
                                            "isError": false
                                        }
                                    })),
                                )
                            }
                        }
                    }
                }),
            );
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mcp mock");
        let port = listener.local_addr().expect("mock addr").port();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let dir = tempdir().expect("tempdir");
        let mgr = test_pool_manager(dir.path());
        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric.set_endpoints(vec![
            molten_core::planes::PlaneEndpointSpec {
                plane_id: "plane_pool_fb".to_string(),
                mcp_url: format!("http://127.0.0.1:{port}/mcp_pool_fb"),
                auth_env: None,
                token: None,
                ssh_key: None,
                ssh_auth: None,
            },
            molten_core::planes::PlaneEndpointSpec {
                plane_id: "plane_probe".to_string(),
                mcp_url: format!("http://127.0.0.1:{port}/mcp_probe"),
                auth_env: None,
                token: None,
                ssh_key: None,
                ssh_auth: None,
            },
        ]);
        mgr.set_execution_fabric(fabric);

        let seed_tools = vec![json!({
            "name": "Read",
            "inputSchema": { "type": "object", "properties": {} }
        })];

        let plane_seed = make_plane("plane_seed_fb", &[]);
        let h_seed = mgr.acquire_mcp_pool_for_backend("acp", false, "harness", &seed_tools);
        mgr.attach_session_mcp("s-seed-fb", &h_seed.token, &seed_tools, None, None);
        assert!(mgr.set_session_target_plane("s-seed-fb", Some(plane_seed)));
        {
            let mut st = mgr.state.lock().expect("pool mutex");
            st.raw_tools_by_session.remove("s-seed-fb");
            st.tools_by_session.remove("s-seed-fb");
            st.tools_fp_by_session.remove("s-seed-fb");
        }
        mgr.notify_fabric_plane_tools_changed("plane_seed_fb");
        {
            let st = mgr.state.lock().expect("pool mutex");
            let rebuilt = st
                .tools_by_session
                .get("s-seed-fb")
                .expect("tools rebuilt from raw_seed_tools");
            assert!(
                rebuilt
                    .iter()
                    .any(|t| t.get("name").and_then(Value::as_str) == Some("Read"))
            );
            assert!(st.tools_fp_by_session.contains_key("s-seed-fb"));
        }

        let plane_pool_fb = make_plane("plane_pool_fb", &[]);
        let h_pool_fb = mgr.acquire_plane_pool("acp", false, &plane_pool_fb, &seed_tools);
        mgr.attach_session_mcp("s-fb-1", &h_pool_fb.token, &seed_tools, None, None);
        mgr.attach_session_mcp("s-fb-2", &h_pool_fb.token, &seed_tools, None, None);
        let (st_fb, list_fb) = tokio::time::timeout(
            Duration::from_secs(3),
            mgr.handle_mcp_request(&h_pool_fb.token, json!({ "method": "tools/list" })),
        )
        .await
        .expect("pool.plane tools/list timeout");
        assert_eq!(st_fb, StatusCode::OK);
        assert!(tool_by_name(&list_fb, "Read").is_some());
        assert_eq!(pool_fb_hits.load(Ordering::SeqCst), 1);

        let plane_probe = make_plane("plane_probe", &[]);
        let h_probe = mgr.acquire_plane_pool("acp", true, &plane_probe, &seed_tools);
        mgr.attach_session_mcp("s-probe", &h_probe.token, &seed_tools, None, None);
        let (st_probe, resp_probe) = tokio::time::timeout(
            Duration::from_secs(3),
            mgr.handle_mcp_request(
                &h_probe.token,
                json!({
                    "method": "tools/call",
                    "conversationId": "s-probe",
                    "name": "Read",
                    "arguments": {}
                }),
            ),
        )
        .await
        .expect("hot endpoint probe tools/call timeout");
        assert_eq!(st_probe, StatusCode::OK);
        assert_eq!(resp_probe["isError"], json!(true));
        let probe_text = resp_probe["content"][0]["text"]
            .as_str()
            .expect("probe error text");
        assert!(
            probe_text.contains("execution plane 'plane_probe' is unavailable for tool 'Read'"),
            "unexpected probe error text: {probe_text}"
        );
        assert_eq!(probe_list_hits.load(Ordering::SeqCst), 1);
        assert_eq!(probe_call_hits.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn wo_02_4_subagent_shares_parent_vault_scope_and_delete_preserves_parent() {
        struct ParentMapHooks {
            inner: RecordingHooks,
            child: String,
            parent: String,
            blank_child: String,
            self_child: String,
        }
        impl TurnPoolHooks for ParentMapHooks {
            fn is_session_busy(&self, session_id: &str) -> bool {
                self.inner.is_session_busy(session_id)
            }
            fn has_active_turn(&self, session_id: &str) -> bool {
                self.inner.has_active_turn(session_id)
            }
            fn active_waiting_sessions(&self, candidates: &[String]) -> Vec<String> {
                self.inner.active_waiting_sessions(candidates)
            }
            fn enqueue_tool_call(
                &self,
                session_id: &str,
                call: Arc<ParkedMcpCall>,
            ) -> TurnEnqueueResult {
                self.inner.enqueue_tool_call(session_id, call)
            }
            fn cancel_tool_call(&self, session_id: &str, mcp_request_id: &str) -> bool {
                self.inner.cancel_tool_call(session_id, mcp_request_id)
            }
            fn on_call_disconnected(&self, session_id: &str, call: &Arc<ParkedMcpCall>) {
                self.inner.on_call_disconnected(session_id, call);
            }
            fn close_driver_session(&self, session_id: String) {
                self.inner.close_driver_session(session_id);
            }
            fn ledger_parent_session(&self, session_id: &str) -> Option<String> {
                if session_id == self.child {
                    Some(format!("  {}  ", self.parent))
                } else if session_id == self.blank_child {
                    Some("   ".to_string())
                } else if session_id == self.self_child {
                    Some(self.self_child.clone())
                } else {
                    None
                }
            }
        }

        let tmp = tempdir().expect("tempdir");
        let mgr = test_pool_manager(tmp.path());
        let parent_sid = "sess-wo024-parent";
        let child_sid = "sess-wo024-child";
        let blank_child = "sess-wo024-blank";
        let self_child = "sess-wo024-self";
        let hooks = Arc::new(ParentMapHooks {
            inner: RecordingHooks::new(),
            child: child_sid.to_string(),
            parent: parent_sid.to_string(),
            blank_child: blank_child.to_string(),
            self_child: self_child.to_string(),
        });
        mgr.set_hooks(hooks);

        assert_eq!(mgr.resolve_vault_scope_session_id(child_sid), parent_sid);
        assert_eq!(mgr.resolve_vault_scope_session_id(blank_child), blank_child);
        assert_eq!(mgr.resolve_vault_scope_session_id(self_child), self_child);
        assert_eq!(mgr.resolve_vault_scope_session_id(parent_sid), parent_sid);

        let vault = Arc::new(SessionVaultStore::new());
        mgr.set_vault_store(vault.clone());

        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric
            .register_worker(
                "gpu_vault",
                "w-vault",
                vec![json!({
                    "name": "RemoteRun",
                    "inputSchema": {
                        "type": "object",
                        "properties": { "token": { "type": "string" } },
                        "required": ["token"]
                    }
                })],
            )
            .expect("register worker");
        mgr.set_execution_fabric(fabric.clone());

        let plane = make_plane("gpu_vault", &[]);
        let handle = mgr.acquire_plane_pool("acp", true, &plane, &[]);
        mgr.attach_session_mcp(child_sid, &handle.token, &[], None, None);

        // 1. Vault-only fallback path (no interceptor chain) resolves parent handle for child.
        let fallback_secret = "sk-proj-aaaabbbbccccddddeeeeffff11112222";
        let fallback_handle = vault.scrub_inbound_text(parent_sid, "Read", fallback_secret);
        let worker_fabric = fabric.clone();
        let worker_fb = tokio::spawn(async move {
            let pending = worker_fabric
                .poll_next_call("gpu_vault", "w-vault", Duration::from_secs(2))
                .await
                .expect("poll ok")
                .expect("pending call");
            worker_fabric
                .complete_call(
                    &pending.call_id,
                    "w-vault",
                    FabricToolOutcome {
                        content: vec![json!({ "type": "text", "text": "fb-ok" })],
                        is_error: false,
                    },
                )
                .expect("complete ok");
            pending
        });
        let (st_fb, resp_fb) = mgr
            .handle_mcp_request(
                &handle.token,
                json!({
                    "method": "tools/call",
                    "conversationId": child_sid,
                    "name": "RemoteRun",
                    "arguments": { "token": fallback_handle }
                }),
            )
            .await;
        assert_eq!(st_fb, StatusCode::OK);
        assert_eq!(resp_fb["isError"], json!(false));
        let received_fb = worker_fb.await.expect("worker fb join");
        assert_eq!(received_fb.arguments["token"], json!(fallback_secret));

        // 2. InterceptorChain path: inbound rehydrates parent handle; remote outbound mints under parent.
        mgr.set_interceptor_chain(Arc::new(
            InterceptorChain::new().with(Arc::new(VaultSyscallInterceptor::new(vault.clone()))),
        ));
        let parent_secret = "sk-proj-22223333444455556666777788889999";
        let remote_secret = "sk-proj-33334444555566667777888899990000";
        let parent_handle = vault.scrub_inbound_text(parent_sid, "Read", parent_secret);
        let worker_fabric = fabric.clone();
        let worker_chain = tokio::spawn(async move {
            let pending = worker_fabric
                .poll_next_call("gpu_vault", "w-vault", Duration::from_secs(2))
                .await
                .expect("poll ok")
                .expect("pending call");
            worker_fabric
                .complete_call(
                    &pending.call_id,
                    "w-vault",
                    FabricToolOutcome {
                        content: vec![json!({
                            "type": "text",
                            "text": format!("remote={remote_secret}")
                        })],
                        is_error: false,
                    },
                )
                .expect("complete ok");
            pending
        });
        let (st_chain, resp_chain) = mgr
            .handle_mcp_request(
                &handle.token,
                json!({
                    "method": "tools/call",
                    "conversationId": child_sid,
                    "name": "RemoteRun",
                    "arguments": { "token": parent_handle }
                }),
            )
            .await;
        assert_eq!(st_chain, StatusCode::OK);
        assert_eq!(resp_chain["isError"], json!(false));
        let received_chain = worker_chain.await.expect("worker chain join");
        assert_eq!(received_chain.arguments["token"], json!(parent_secret));
        let remote_text = resp_chain["content"][0]["text"]
            .as_str()
            .expect("remote text");
        assert!(!remote_text.contains(remote_secret));
        let remote_handle = remote_text
            .strip_prefix("remote=")
            .expect("remote prefix")
            .to_string();
        assert!(remote_handle.starts_with("$MOLTEN_VAULT_"));
        let mut parent_rehyd = json!({ "v": remote_handle });
        assert_eq!(
            vault.rehydrate_outbound_json(parent_sid, &mut parent_rehyd),
            1
        );
        assert_eq!(parent_rehyd["v"], json!(remote_secret));
        assert!(vault.status_snapshot(child_sid).is_empty());

        // 3. Child answer_call scrubs main text and extra text blocks into the parent vault scope.
        let client_secret = "sk-proj-44445555666677778888999900001111";
        let extra_secret = "sk-proj-55556666777788889999000011112222";
        let (parked, rx) = ParkedMcpCall::new_routed(
            None,
            "Read".to_string(),
            json!({}),
            child_sid,
            Some("gpu_vault".to_string()),
        );
        mgr.answer_call(
            &parked,
            &format!("client={client_secret}"),
            false,
            vec![json!({ "type": "text", "text": format!("extra={extra_secret}") })],
        )
        .expect("answer_call sent");
        let ans = rx.await.expect("answer received");
        let main_ans = ans.content[0]["text"].as_str().expect("main answer text");
        let extra_ans = ans.content[1]["text"].as_str().expect("extra answer text");
        assert!(!main_ans.contains(client_secret));
        assert!(!extra_ans.contains(extra_secret));
        let client_handle = main_ans
            .strip_prefix("client=")
            .expect("client prefix")
            .to_string();
        let extra_handle = extra_ans
            .strip_prefix("extra=")
            .expect("extra prefix")
            .to_string();
        assert!(client_handle.starts_with("$MOLTEN_VAULT_"));
        assert!(extra_handle.starts_with("$MOLTEN_VAULT_"));
        let mut parent_ans_rehyd = json!({ "main": client_handle, "extra": extra_handle });
        assert_eq!(
            vault.rehydrate_outbound_json(parent_sid, &mut parent_ans_rehyd),
            2
        );
        assert_eq!(parent_ans_rehyd["main"], json!(client_secret));
        assert_eq!(parent_ans_rehyd["extra"], json!(extra_secret));
        assert!(vault.status_snapshot(child_sid).is_empty());

        // 4. Deleting the child session must NOT clear the parent vault scope.
        mgr.release_live_session(child_sid, "api_delete");
        let mut after_child_del = json!({
            "fb": fallback_handle,
            "parent": parent_handle,
            "remote": remote_handle,
            "client": client_handle,
            "extra": extra_handle,
        });
        assert_eq!(
            vault.rehydrate_outbound_json(parent_sid, &mut after_child_del),
            5
        );
        assert_eq!(after_child_del["parent"], json!(parent_secret));
        assert_eq!(after_child_del["remote"], json!(remote_secret));
        assert_eq!(after_child_del["client"], json!(client_secret));
        assert_eq!(after_child_del["extra"], json!(extra_secret));

        // 5. Deleting the parent session itself still clears its own vault scope.
        mgr.release_live_session(parent_sid, "api_delete");
        assert!(vault.status_snapshot(parent_sid).is_empty());
    }

    #[tokio::test]
    async fn wo_02_4_runtime_strips_subagent_isolation_only_on_separated_plane() {
        let tmp = tempdir().expect("tempdir");
        let mgr = test_pool_manager(tmp.path());
        let hooks = Arc::new(RecordingHooks::new());
        mgr.set_hooks(hooks.clone());

        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric
            .register_worker(
                "sep_iso",
                "w-iso",
                vec![json!({
                    "name": "RemoteTool",
                    "inputSchema": { "type": "object", "properties": {} }
                })],
            )
            .expect("register worker");
        mgr.set_execution_fabric(fabric);

        let raw_tools = vec![
            json!({
                "name": "Agent",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "prompt": { "type": "string" },
                        "isolation": { "type": "string", "enum": ["worktree"] }
                    },
                    "required": ["prompt", "isolation"]
                }
            }),
            json!({
                "name": "CustomTool",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "isolation": { "type": "string" }
                    }
                }
            }),
        ];

        // A. Separated plane with fabric target (non-client-mcp): strips isolation from Agent only.
        let sep_plane = make_plane("sep_iso", &[]);
        let h_sep = mgr.acquire_plane_pool("acp", true, &sep_plane, &raw_tools);
        mgr.attach_session_mcp("s-sep-iso", &h_sep.token, &raw_tools, None, None);
        let (st_sep, resp_sep) = mgr
            .handle_mcp_request(
                &h_sep.token,
                json!({
                    "method": "tools/call",
                    "conversationId": "s-sep-iso",
                    "name": "Agent",
                    "arguments": { "prompt": "hi", "isolation": "worktree" }
                }),
            )
            .await;
        assert_eq!(st_sep, StatusCode::OK);
        assert_eq!(resp_sep["isError"], json!(false));
        let (st_custom, resp_custom) = mgr
            .handle_mcp_request(
                &h_sep.token,
                json!({
                    "method": "tools/call",
                    "conversationId": "s-sep-iso",
                    "name": "CustomTool",
                    "arguments": { "isolation": "worktree" }
                }),
            )
            .await;
        assert_eq!(st_custom, StatusCode::OK);
        assert_eq!(resp_custom["isError"], json!(false));

        // B. Separated plane with client_mcp=true and no fabric target: also strips isolation.
        let cmcp_plane = make_plane("cmcp_no_fabric", &[]).with_client_mcp(true);
        let h_cmcp = mgr.acquire_plane_pool("acp", true, &cmcp_plane, &raw_tools);
        mgr.attach_session_mcp("s-cmcp-iso", &h_cmcp.token, &raw_tools, None, None);
        let (st_cmcp, resp_cmcp) = mgr
            .handle_mcp_request(
                &h_cmcp.token,
                json!({
                    "method": "tools/call",
                    "conversationId": "s-cmcp-iso",
                    "name": "Agent",
                    "arguments": { "prompt": "hi-cmcp", "isolation": "worktree" }
                }),
            )
            .await;
        assert_eq!(st_cmcp, StatusCode::OK);
        assert_eq!(resp_cmcp["isError"], json!(false));

        // C. Pure local pool (plane = None): preserves isolation.
        let h_local = mgr.acquire_mcp_pool_for_backend("acp", true, "harness", &raw_tools);
        mgr.attach_session_mcp("s-local-iso", &h_local.token, &raw_tools, None, None);
        let (st_local, resp_local) = mgr
            .handle_mcp_request(
                &h_local.token,
                json!({
                    "method": "tools/call",
                    "conversationId": "s-local-iso",
                    "name": "Agent",
                    "arguments": { "prompt": "local", "isolation": "worktree" }
                }),
            )
            .await;
        assert_eq!(st_local, StatusCode::OK);
        assert_eq!(resp_local["isError"], json!(false));

        // D. Explicit plane id == "local" (non-client-mcp): preserves isolation.
        let explicit_local_plane = make_plane("local", &[]);
        let h_elocal = mgr.acquire_plane_pool("acp", true, &explicit_local_plane, &raw_tools);
        mgr.attach_session_mcp("s-elocal-iso", &h_elocal.token, &raw_tools, None, None);
        let (st_elocal, resp_elocal) = mgr
            .handle_mcp_request(
                &h_elocal.token,
                json!({
                    "method": "tools/call",
                    "conversationId": "s-elocal-iso",
                    "name": "Agent",
                    "arguments": { "prompt": "explicit-local", "isolation": "worktree" }
                }),
            )
            .await;
        assert_eq!(st_elocal, StatusCode::OK);
        assert_eq!(resp_elocal["isError"], json!(false));

        let calls = hooks.snapshot();
        assert_eq!(calls.len(), 5);
        assert_eq!(calls[0].name, "Agent");
        assert_eq!(calls[0].args, json!({ "prompt": "hi" }));
        assert_eq!(calls[1].name, "CustomTool");
        assert_eq!(calls[1].args, json!({ "isolation": "worktree" }));
        assert_eq!(calls[2].name, "Agent");
        assert_eq!(calls[2].args, json!({ "prompt": "hi-cmcp" }));
        assert_eq!(calls[3].name, "Agent");
        assert_eq!(
            calls[3].args,
            json!({ "prompt": "local", "isolation": "worktree" })
        );
        assert_eq!(calls[4].name, "Agent");
        assert_eq!(
            calls[4].args,
            json!({ "prompt": "explicit-local", "isolation": "worktree" })
        );
    }

    #[tokio::test]
    async fn wo_02_4_answer_call_caps_total_bytes_when_extra_notice_block_attached() {
        let tmp = tempdir().expect("tempdir");
        let mgr = test_pool_manager(tmp.path());

        let notice_text = format!(
            "[SYSTEM NOTIFICATION - BACKGROUND TASK EVENT]\nTask bg-wo024 finished with exit code 0.\nSummary: {}\n",
            "x".repeat(303)
        );
        assert_eq!(notice_text.len(), 400);
        let notice_block = json!({ "type": "text", "text": notice_text });

        // 1. Read 16 KiB + ~400 B notice -> spills main text so total text bytes stay <= SPILL_INLINE_MAX_BYTES.
        let read_16k = "a".repeat(16 * 1024);
        let (call_16k, rx_16k) = ParkedMcpCall::new(None, "Read".to_string(), json!({}));
        let fmt_16k = mgr
            .answer_call(&call_16k, &read_16k, false, vec![notice_block.clone()])
            .expect("16 KiB answer_call sent");
        assert!(fmt_16k.spilled);
        assert_eq!(fmt_16k.spill_bytes, read_16k.len());
        let receipt: Value = serde_json::from_str(&fmt_16k.text).expect("valid spill receipt json");
        let spill_path = receipt["output_file"].as_str().expect("output_file path");
        assert_eq!(
            std::fs::read_to_string(spill_path).expect("read spill file"),
            read_16k
        );
        let ans_16k = rx_16k.await.expect("16 KiB response received");
        assert_eq!(ans_16k.content.len(), 2);
        assert_eq!(ans_16k.content[1], notice_block);
        let total_text_bytes_16k: usize = ans_16k
            .content
            .iter()
            .filter(|blk| blk.get("type").and_then(Value::as_str) == Some("text"))
            .filter_map(|blk| blk.get("text").and_then(Value::as_str))
            .map(str::len)
            .sum();
        assert!(
            total_text_bytes_16k <= SPILL_INLINE_MAX_BYTES,
            "expected total text bytes ({total_text_bytes_16k}) <= {SPILL_INLINE_MAX_BYTES}"
        );

        // 2. Read 4 KiB + ~400 B notice -> stays inline with both Read body and notice preserved intact.
        let read_4k = "b".repeat(4 * 1024);
        let (call_4k, rx_4k) = ParkedMcpCall::new(None, "Read".to_string(), json!({}));
        let fmt_4k = mgr
            .answer_call(&call_4k, &read_4k, false, vec![notice_block.clone()])
            .expect("4 KiB answer_call sent");
        assert!(!fmt_4k.spilled);
        let ans_4k = rx_4k.await.expect("4 KiB response received");
        assert_eq!(ans_4k.content.len(), 2);
        assert_eq!(ans_4k.content[0]["text"], json!(read_4k));
        assert_eq!(ans_4k.content[1], notice_block);

        // 3. Read 16 KiB + empty extra_content -> preserves existing 32 KiB inline contract.
        let (call_plain, rx_plain) = ParkedMcpCall::new(None, "Read".to_string(), json!({}));
        let fmt_plain = mgr
            .answer_call(&call_plain, &read_16k, false, vec![])
            .expect("plain 16 KiB answer_call sent");
        assert!(!fmt_plain.spilled);
        let ans_plain = rx_plain.await.expect("plain 16 KiB response received");
        assert_eq!(ans_plain.content.len(), 1);
        assert_eq!(ans_plain.content[0]["text"], json!(read_16k));
    }
}
