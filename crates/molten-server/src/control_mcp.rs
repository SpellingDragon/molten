//! South-bound control-plane MCP endpoint (`POST /v1/mcp/control`) and unified
//! self-describing MCP bus (`POST /v1/mcp`).

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use axum::routing::post;
use molten_core::config::{FeaturesConfig, MoltenConfig};
use molten_core::context_store::{ContextStore, utf8_safe_end};
use molten_core::history::{CLIENT_SESSION_HEADERS, text_fp};
use molten_core::planes::{
    ExecutionPlaneSpec, MOLTEN_CONTROL_TOOL_NAMES, MOLTEN_PLANE_ARG_KEY, MOLTEN_PLANES_HEADER,
    MOLTEN_WORKSPACE_HEADER, PlaneEndpointSpec, PlaneResolveError, PlaneRouteSource,
    ResolvedPlaneTarget, SessionPlaneBindings, endpoint_workspace_hint, is_molten_control_tool,
    is_subagent_orchestration_tool, is_valid_plane_id, normalize_workspace_path,
    parse_mcp_tool_namespace, planes_fingerprint, resolve_target_plane, role_adapter_blueprints,
    validate_plane_endpoints, validate_plane_specs,
};
use molten_core::session::{
    BranchBook, MOLTEN_SESSION_HEADER, SessionEventKind, SessionSelectorError, SessionSyncBatch,
};
use molten_core::ssh_auth::SshAuthVerifier;
use molten_core::vault::{SessionVaultPolicy, SessionVaultStore, VaultPatternSpec};
use molten_mcp::fabric::{
    ExecutionFabricRegistry, FabricToolOutcome, PlaneWorkerRegistration,
    default_workspace_bootstrap_tools,
};
use molten_mcp::interceptor::{
    InterceptDecision, InterceptorChain, SyscallContext, ToolResultMutation,
};
use molten_mcp::pool::McpPoolManager;
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use crate::auth::{MaybePeerIp, authorize_request};

const MAX_CONTROL_BODY_BYTES: usize = 1024 * 1024;
const OPENING_SUMMARY_MAX_CHARS: usize = 120;
const DEFAULT_CONTEXT_PAGE_LIMIT: usize = 8192;
const MAX_CONTEXT_PAGE_LIMIT: usize = 65_536;
const DEFAULT_SYNC_LIMIT: usize = 100;
const MAX_SYNC_LIMIT: usize = 500;
const MAX_EVENT_PREVIEW_CHARS: usize = 512;
const MAX_EVENT_SUMMARY_CHARS: usize = 240;
const REMOTE_TOOL_DISPATCH_TIMEOUT: Duration = Duration::from_secs(120);
const MOLTEN_PLANE_HEADER: &str = "x-molten-plane";
const MOLTEN_CLIENT_SCOPE_HEADER: &str = "x-molten-client-scope";
const MOLTEN_SUBAGENT_SESSION_HEADER: &str = "x-molten-subagent-session";
const WORKSPACE_DIR_HEADER: &str = "x-workspace-dir";
const RESOURCE_BLUEPRINTS_URI: &str = "molten://blueprints";
const RESOURCE_TOPOLOGY_URI: &str = "molten://topology";
const RESOURCE_SESSIONS_URI: &str = "molten://sessions";
const UNIFIED_BUS_INSTRUCTIONS: &str = "\
Molten unified self-describing MCP bus. Connect once without restarting your client: \
in pure-local mode (no separated execution plane bound), keep using client-native workspace tools with zero proxy tax; \
when a separated execution plane is attached or bound dynamically via molten_plane_upsert(id, endpoint_url) and molten_session_bind_planes, \
workspace tool calls route directly to that plane and dual-write into the redacted monotonic session seq ledger. \
Read resources molten://blueprints for per-harness Role Adapter setup recipes and disable flags, \
molten://topology for registered planes and live fabric execution states, and molten://sessions for session phases and cursors. \
Use molten_session_sync(session_id, since_seq, limit, activate) for pull-mode incremental session sync; \
setting activate=true preempts the previous active endpoint (409 session_preempted) and grafts the caller client scope.";

static SAFE_BLOCK_ID_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[A-Za-z0-9_-]+$").expect("valid block id regex"));

/// Live execution phase for a session exposed over the unified MCP bus and control APIs.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionExecutionPhase {
    #[default]
    Idle,
    Reasoning,
    WaitingClient,
    ExecutingRemote,
}

/// Live runtime facts for one session, supplied by the turn engine implementation of
/// [`SessionRuntimeInspector`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LiveSessionRuntimeInfo {
    pub session_id: String,
    #[serde(default)]
    pub opening_summary: String,
    #[serde(default)]
    pub client_session_fp: Option<String>,
    #[serde(default)]
    pub in_flight: bool,
    #[serde(default)]
    pub live_planes_fp: Option<String>,
}

impl LiveSessionRuntimeInfo {
    /// Infers the baseline execution phase from the legacy runtime snapshot fields.
    pub fn inferred_phase(&self) -> SessionExecutionPhase {
        if self.in_flight {
            SessionExecutionPhase::Reasoning
        } else {
            SessionExecutionPhase::Idle
        }
    }
}

/// Result of explicitly activating a session as the single active control target.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionActivationOutcome {
    pub session_id: String,
    pub activated: bool,
    pub preempted_in_flight: bool,
    pub cleared_pending_suspend: usize,
}

/// Runtime seam between the control-plane endpoint and the turn engine.
pub trait SessionRuntimeInspector: Send + Sync {
    /// Sessions currently tracked in memory; idle-but-open sessions report `in_flight = false`.
    fn live_sessions(&self) -> Vec<LiveSessionRuntimeInfo> {
        Vec::new()
    }

    fn session_by_id(&self, session_id: &str) -> Option<LiveSessionRuntimeInfo> {
        self.live_sessions()
            .into_iter()
            .find(|info| info.session_id == session_id)
    }

    fn session_by_client(&self, client_session_fp: &str) -> Option<LiveSessionRuntimeInfo> {
        self.live_sessions()
            .into_iter()
            .find(|info| info.client_session_fp.as_deref() == Some(client_session_fp))
    }

    /// Returns the live execution phase of `session_id`.
    fn session_execution_phase(&self, session_id: &str) -> SessionExecutionPhase {
        self.session_by_id(session_id)
            .map(|info| info.inferred_phase())
            .unwrap_or(SessionExecutionPhase::Idle)
    }

    /// Returns currently active call or tool names for `session_id`.
    fn session_active_calls(&self, _session_id: &str) -> Vec<String> {
        Vec::new()
    }

    /// Returns the parent session id when `session_id` belongs to a concurrent subagent turn.
    fn parent_session_for_subagent(&self, _session_id: &str) -> Option<String> {
        None
    }

    /// Explicitly activates `session_id` for the current control endpoint, preempting any
    /// previous in-flight turn or client-suspended tool interaction while preserving committed
    /// history and persisted plane bindings.
    fn activate_session(&self, session_id: &str) -> Result<SessionActivationOutcome, String> {
        Ok(SessionActivationOutcome {
            session_id: session_id.to_string(),
            activated: true,
            preempted_in_flight: false,
            cleared_pending_suspend: 0,
        })
    }
}

/// Shared state for the control-plane MCP endpoint and unified MCP bus.
pub struct ControlMcpState {
    pub key: String,
    pub ssh_auth: Option<Arc<SshAuthVerifier>>,
    pub features: FeaturesConfig,
    pub static_planes: Vec<ExecutionPlaneSpec>,
    pub allowed_planes: Option<Vec<String>>,
    pub bindings: Arc<SessionPlaneBindings>,
    pub book: Arc<BranchBook>,
    pub vault: Arc<SessionVaultStore>,
    pub inspector: Arc<dyn SessionRuntimeInspector>,
    pub static_workspaces: BTreeMap<String, String>,
    pub static_default_plane: Option<String>,
    pub state_dir: PathBuf,
    pub mcp_pool: Option<Arc<McpPoolManager>>,
    pub execution_fabric: Option<Arc<ExecutionFabricRegistry>>,
    pub interceptor_chain: Option<Arc<InterceptorChain>>,
    pub context_store: Option<Arc<ContextStore>>,
    pub models_provider: Option<Arc<dyn Fn() -> Vec<Value> + Send + Sync>>,
    static_endpoint_plane_ids: Vec<String>,
    inflight_remote_calls: Mutex<BTreeMap<String, Vec<String>>>,
    scope_create_lock: Mutex<()>,
}

impl ControlMcpState {
    /// Builds state from the loaded config with execution planes decoupled from reasoning driver whitelists.
    pub fn from_config(
        cfg: &MoltenConfig,
        bindings: Arc<SessionPlaneBindings>,
        book: Arc<BranchBook>,
        vault: Arc<SessionVaultStore>,
        inspector: Arc<dyn SessionRuntimeInspector>,
    ) -> Self {
        let mut static_endpoint_plane_ids: Vec<String> = cfg
            .plane_endpoints
            .iter()
            .map(|ep| ep.plane_id.trim().to_string())
            .filter(|id| !id.is_empty())
            .collect();
        static_endpoint_plane_ids.sort();
        static_endpoint_plane_ids.dedup();
        Self {
            key: cfg.key.clone(),
            ssh_auth: None,
            features: cfg.features,
            static_planes: cfg.execution_planes.clone(),
            allowed_planes: None,
            bindings,
            book,
            vault,
            inspector,
            static_workspaces: cfg.normalized_workspace_planes(),
            static_default_plane: cfg.normalized_default_plane(),
            state_dir: PathBuf::new(),
            mcp_pool: None,
            execution_fabric: None,
            interceptor_chain: None,
            context_store: None,
            models_provider: None,
            static_endpoint_plane_ids,
            inflight_remote_calls: Mutex::new(BTreeMap::new()),
            scope_create_lock: Mutex::new(()),
        }
    }

    pub fn with_state_dir(mut self, dir: PathBuf) -> Self {
        self.state_dir = dir;
        self
    }

    pub fn with_mcp_pool(mut self, pool: Arc<McpPoolManager>) -> Self {
        self.mcp_pool = Some(pool);
        self
    }

    pub fn with_execution_fabric(mut self, fabric: Arc<ExecutionFabricRegistry>) -> Self {
        self.execution_fabric = Some(fabric);
        self
    }

    pub fn with_interceptor_chain(mut self, chain: Arc<InterceptorChain>) -> Self {
        self.interceptor_chain = Some(chain);
        self
    }

    pub fn with_context_store(mut self, store: Arc<ContextStore>) -> Self {
        self.context_store = Some(store);
        self
    }

    pub fn with_models_provider(
        mut self,
        provider: Arc<dyn Fn() -> Vec<Value> + Send + Sync>,
    ) -> Self {
        self.models_provider = Some(provider);
        self
    }

    pub fn with_ssh_auth(mut self, verifier: Arc<SshAuthVerifier>) -> Self {
        self.ssh_auth = Some(verifier);
        self
    }

    fn is_static_endpoint_plane(&self, plane_id: &str) -> bool {
        let id = plane_id.trim();
        self.static_endpoint_plane_ids
            .iter()
            .any(|existing| existing.trim() == id)
            || self
                .execution_fabric
                .as_ref()
                .is_some_and(|fabric| fabric.is_static_endpoint(id))
    }

    fn is_static_plane_template(&self, plane_id: &str) -> bool {
        let id = plane_id.trim();
        self.static_planes.iter().any(|spec| spec.id.trim() == id)
    }

    fn fabric_active_calls_for_session(&self, session_id: &str) -> Vec<String> {
        let Some(fabric) = self.execution_fabric.as_ref() else {
            return Vec::new();
        };
        let mut children: Vec<String> = self
            .inspector
            .live_sessions()
            .into_iter()
            .filter(|info| {
                !info.session_id.is_empty()
                    && self
                        .inspector
                        .parent_session_for_subagent(&info.session_id)
                        .as_deref()
                        == Some(session_id)
            })
            .map(|info| info.session_id)
            .collect();
        children.sort();
        children.dedup();
        let mut calls = fabric.session_active_calls(session_id);
        for child_sid in children {
            for name in fabric.session_active_calls(&child_sid) {
                if !calls.iter().any(|existing| existing == &name) {
                    calls.push(name);
                }
            }
        }
        calls
    }

    /// Returns the effective live execution phase, elevating to `ExecutingRemote` while an
    /// in-flight remote tool dispatch is active on this bus or the shared execution fabric.
    pub fn effective_session_phase(&self, session_id: &str) -> SessionExecutionPhase {
        let has_remote = self
            .inflight_remote_calls
            .lock()
            .ok()
            .is_some_and(|map| map.get(session_id).is_some_and(|calls| !calls.is_empty()));
        if has_remote || !self.fabric_active_calls_for_session(session_id).is_empty() {
            SessionExecutionPhase::ExecutingRemote
        } else {
            self.inspector.session_execution_phase(session_id)
        }
    }

    /// Returns merged active call names from the turn engine inspector, shared execution fabric,
    /// and in-flight remote bus dispatches.
    pub fn effective_session_active_calls(&self, session_id: &str) -> Vec<String> {
        let mut calls = self.inspector.session_active_calls(session_id);
        for name in self.fabric_active_calls_for_session(session_id) {
            if !calls.iter().any(|existing| existing == &name) {
                calls.push(name);
            }
        }
        if let Ok(map) = self.inflight_remote_calls.lock()
            && let Some(remote) = map.get(session_id)
        {
            for name in remote {
                if !calls.iter().any(|existing| existing == name) {
                    calls.push(name.clone());
                }
            }
        }
        calls
    }

    fn track_inflight_remote_call<'a>(
        &'a self,
        session_ids: Vec<String>,
        tool_name: &str,
    ) -> InflightRemoteCallGuard<'a> {
        let mut tracked: Vec<String> = Vec::new();
        for sid in session_ids {
            let trimmed = sid.trim();
            if trimmed.is_empty() || tracked.iter().any(|existing| existing == trimmed) {
                continue;
            }
            tracked.push(trimmed.to_string());
        }
        if let Ok(mut map) = self.inflight_remote_calls.lock() {
            for sid in &tracked {
                map.entry(sid.clone())
                    .or_default()
                    .push(tool_name.to_string());
            }
        }
        InflightRemoteCallGuard {
            state: self,
            session_ids: tracked,
            tool_name: tool_name.to_string(),
        }
    }
}

struct InflightRemoteCallGuard<'a> {
    state: &'a ControlMcpState,
    session_ids: Vec<String>,
    tool_name: String,
}

impl Drop for InflightRemoteCallGuard<'_> {
    fn drop(&mut self) {
        if let Ok(mut map) = self.state.inflight_remote_calls.lock() {
            for sid in &self.session_ids {
                if let Some(entries) = map.get_mut(sid) {
                    if let Some(pos) = entries.iter().position(|entry| entry == &self.tool_name) {
                        entries.remove(pos);
                    }
                    if entries.is_empty() {
                        map.remove(sid);
                    }
                }
            }
        }
    }
}

#[derive(Clone, Default)]
struct RequestContext {
    path_session_id: Option<String>,
    path_plane_id: Option<String>,
    meta_session_id: Option<String>,
    headers: HeaderMap,
}

impl RequestContext {
    fn from_headers(headers: HeaderMap) -> Self {
        Self {
            path_session_id: None,
            path_plane_id: None,
            meta_session_id: None,
            headers,
        }
    }

    fn with_scope(
        headers: HeaderMap,
        path_plane_id: Option<String>,
        path_session_id: Option<String>,
    ) -> Self {
        Self {
            path_session_id: path_session_id
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty()),
            path_plane_id: path_plane_id
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty()),
            meta_session_id: None,
            headers,
        }
    }
}

/// Router exposing the legacy control-plane MCP endpoint at `POST /v1/mcp/control`.
pub fn control_mcp_router(state: Arc<ControlMcpState>) -> Router {
    Router::new()
        .route("/v1/mcp/control", post(handle_control_mcp))
        .with_state(state)
}

/// Router exposing the unified self-describing MCP bus at `POST /v1/mcp` and scoped aliases.
pub fn unified_mcp_router(state: Arc<ControlMcpState>) -> Router {
    Router::new()
        .route(
            "/v1/mcp",
            post(handle_unified_mcp).get(handle_mcp_get_method_not_allowed),
        )
        .route(
            "/s/:session_id/v1/mcp",
            post(handle_unified_mcp_session).get(handle_mcp_get_method_not_allowed),
        )
        .route(
            "/p/:plane_id/v1/mcp",
            post(handle_unified_mcp_plane).get(handle_mcp_get_method_not_allowed),
        )
        .route(
            "/p/:plane_id/s/:session_id/v1/mcp",
            post(handle_unified_mcp_plane_session).get(handle_mcp_get_method_not_allowed),
        )
        .with_state(state)
}

/// Router exposing the authenticated per-plane MCP endpoint at `POST /v1/planes/:plane_id/mcp`.
/// Kept separate from [`unified_mcp_router`] until callers replace the legacy plane MCP mount.
pub fn authenticated_plane_mcp_router(state: Arc<ControlMcpState>) -> Router {
    Router::new()
        .route(
            "/v1/planes/:plane_id/mcp",
            post(handle_authenticated_plane_mcp).get(handle_mcp_get_method_not_allowed),
        )
        .with_state(state)
}

async fn handle_authenticated_plane_mcp(
    State(state): State<Arc<ControlMcpState>>,
    MaybePeerIp(peer_ip): MaybePeerIp,
    Path(plane_id): Path<String>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    let decision = authorize_request(state.ssh_auth.as_deref(), &state.key, &headers, peer_ip);
    if !decision.is_ok() {
        return json_response(
            StatusCode::UNAUTHORIZED,
            json!({ "error": decision.denial_reason() }),
        );
    }
    let plane = plane_id.trim();
    if !is_valid_plane_id(plane) {
        return json_response(
            StatusCode::BAD_REQUEST,
            jsonrpc_error(
                Value::Null,
                -32602,
                &format!("invalid execution plane id: {plane}"),
            ),
        );
    }
    handle_mcp_request(
        state,
        peer_ip,
        RequestContext::with_scope(headers, Some(plane.to_string()), None),
        body,
        true,
    )
    .await
}

async fn handle_mcp_get_method_not_allowed() -> Response {
    Response::builder()
        .status(StatusCode::METHOD_NOT_ALLOWED)
        .header("allow", "POST")
        .body(Body::empty())
        .unwrap()
}

pub async fn handle_control_mcp(
    State(state): State<Arc<ControlMcpState>>,
    MaybePeerIp(peer_ip): MaybePeerIp,
    headers: HeaderMap,
    body: Body,
) -> Response {
    handle_mcp_request(
        state,
        peer_ip,
        RequestContext::from_headers(headers),
        body,
        false,
    )
    .await
}

async fn handle_unified_mcp(
    State(state): State<Arc<ControlMcpState>>,
    MaybePeerIp(peer_ip): MaybePeerIp,
    headers: HeaderMap,
    body: Body,
) -> Response {
    handle_mcp_request(
        state,
        peer_ip,
        RequestContext::from_headers(headers),
        body,
        true,
    )
    .await
}

async fn handle_unified_mcp_session(
    State(state): State<Arc<ControlMcpState>>,
    MaybePeerIp(peer_ip): MaybePeerIp,
    Path(session_id): Path<String>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    handle_mcp_request(
        state,
        peer_ip,
        RequestContext::with_scope(headers, None, Some(session_id)),
        body,
        true,
    )
    .await
}

async fn handle_unified_mcp_plane(
    State(state): State<Arc<ControlMcpState>>,
    MaybePeerIp(peer_ip): MaybePeerIp,
    Path(plane_id): Path<String>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    handle_mcp_request(
        state,
        peer_ip,
        RequestContext::with_scope(headers, Some(plane_id), None),
        body,
        true,
    )
    .await
}

async fn handle_unified_mcp_plane_session(
    State(state): State<Arc<ControlMcpState>>,
    MaybePeerIp(peer_ip): MaybePeerIp,
    Path((plane_id, session_id)): Path<(String, String)>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    handle_mcp_request(
        state,
        peer_ip,
        RequestContext::with_scope(headers, Some(plane_id), Some(session_id)),
        body,
        true,
    )
    .await
}

async fn handle_mcp_request(
    state: Arc<ControlMcpState>,
    peer_ip: Option<std::net::IpAddr>,
    ctx: RequestContext,
    body: Body,
    unified: bool,
) -> Response {
    let decision = authorize_request(state.ssh_auth.as_deref(), &state.key, &ctx.headers, peer_ip);
    if !decision.is_ok() {
        return json_response(
            StatusCode::UNAUTHORIZED,
            json!({ "error": decision.denial_reason() }),
        );
    }
    let bytes = match to_bytes(body, MAX_CONTROL_BODY_BYTES).await {
        Ok(bytes) => bytes,
        Err(_) => {
            return json_response(
                StatusCode::PAYLOAD_TOO_LARGE,
                json!({ "error": "request body too large" }),
            );
        }
    };
    let request: Value = match serde_json::from_slice(&bytes) {
        Ok(value) => value,
        Err(_) => {
            return json_response(
                StatusCode::BAD_REQUEST,
                jsonrpc_error(Value::Null, -32700, "parse error"),
            );
        }
    };
    let Some(object) = request.as_object() else {
        return json_response(
            StatusCode::BAD_REQUEST,
            jsonrpc_error(Value::Null, -32600, "invalid request"),
        );
    };
    let id = object.get("id").cloned();
    let Some(method) = object.get("method").and_then(Value::as_str) else {
        return json_response(
            StatusCode::BAD_REQUEST,
            jsonrpc_error(
                id.unwrap_or(Value::Null),
                -32600,
                "invalid request: missing method",
            ),
        );
    };
    if id.is_none() || method.starts_with("notifications/") {
        return Response::builder()
            .status(StatusCode::ACCEPTED)
            .body(Body::empty())
            .unwrap();
    }
    let id = id.unwrap_or(Value::Null);
    let params = object.get("params").cloned().unwrap_or(Value::Null);
    let response = match method {
        "initialize" => {
            if unified {
                jsonrpc_result(id, unified_initialize_result(&params))
            } else {
                jsonrpc_result(id, initialize_result(&params))
            }
        }
        "ping" => jsonrpc_result(id, json!({})),
        "resources/list" if unified => jsonrpc_result(id, resources_list_result()),
        "resources/read" if unified => match read_resource_result(&state, &params) {
            Ok(result) => jsonrpc_result(id, result),
            Err((code, message)) => jsonrpc_error(id, code, &message),
        },
        "tools/list" => {
            if unified {
                match refresh_plane_catalog_on_demand(&state, &ctx).await {
                    Ok(()) => {
                        jsonrpc_result(id, json!({ "tools": unified_tool_defs(&state, &ctx) }))
                    }
                    Err((code, message)) => jsonrpc_error(id, code, &message),
                }
            } else {
                jsonrpc_result(id, json!({ "tools": tool_defs() }))
            }
        }
        "tools/call" => match call_tool_request(&state, &ctx, &params, unified).await {
            Ok(result) => jsonrpc_result(id, result),
            Err((code, message)) => jsonrpc_error(id, code, &message),
        },
        _ => jsonrpc_error(id, -32601, "method not found"),
    };
    json_response(StatusCode::OK, response)
}

fn json_response(status: StatusCode, value: Value) -> Response {
    let bytes = serde_json::to_vec(&value).unwrap_or_else(|_| b"{}".to_vec());
    Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .body(Body::from(bytes))
        .unwrap()
}

fn jsonrpc_result(id: Value, result: Value) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "result": result })
}

fn jsonrpc_error(id: Value, code: i64, message: &str) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "error": { "code": code, "message": message } })
}

fn initialize_result(params: &Value) -> Value {
    let protocol_version = params
        .get("protocolVersion")
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .unwrap_or("2025-06-18");
    json!({
        "protocolVersion": protocol_version,
        "capabilities": { "tools": { "listChanged": false } },
        "serverInfo": { "name": "molten-control-mcp", "version": env!("CARGO_PKG_VERSION") },
    })
}

fn unified_initialize_result(params: &Value) -> Value {
    let protocol_version = params
        .get("protocolVersion")
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .unwrap_or("2025-06-18");
    json!({
        "protocolVersion": protocol_version,
        "capabilities": {
            "tools": { "listChanged": true },
            "resources": {},
        },
        "serverInfo": { "name": "molten", "version": env!("CARGO_PKG_VERSION") },
        "instructions": UNIFIED_BUS_INSTRUCTIONS,
    })
}

fn resources_list_result() -> Value {
    json!({
        "resources": [
            {
                "uri": RESOURCE_BLUEPRINTS_URI,
                "name": "Role Adapter Blueprints",
                "description": "Self-describing setup recipes, disable flags, and execution-plane URL templates for qoder, dsh, and claude-code.",
                "mimeType": "application/json",
            },
            {
                "uri": RESOURCE_TOPOLOGY_URI,
                "name": "Live Topology & Fabric State",
                "description": "Registered static and dynamic execution planes, workspace bindings, effective default plane, and live fabric execution states.",
                "mimeType": "application/json",
            },
            {
                "uri": RESOURCE_SESSIONS_URI,
                "name": "Sessions & Execution Phases",
                "description": "Known sessions with live execution phases, monotonic latestSeq cursors, active call names, and bound planes.",
                "mimeType": "application/json",
            },
        ]
    })
}

fn fabric_states_json(state: &ControlMcpState) -> Value {
    let states = state
        .execution_fabric
        .as_ref()
        .map(|fabric| fabric.plane_execution_states())
        .unwrap_or_default();
    serde_json::to_value(states).unwrap_or_else(|_| Value::Array(Vec::new()))
}

fn read_resource_result(state: &ControlMcpState, params: &Value) -> Result<Value, (i64, String)> {
    let Some(uri) = params
        .get("uri")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|uri| !uri.is_empty())
    else {
        return Err((-32602, "invalid params: missing resource uri".to_string()));
    };
    let payload = match uri {
        RESOURCE_BLUEPRINTS_URI => {
            serde_json::to_value(role_adapter_blueprints()).unwrap_or_else(|_| json!([]))
        }
        RESOURCE_TOPOLOGY_URI => json!({
            "defaultPlane": effective_default_plane(state),
            "planes": collect_plane_rows(state),
            "workspaces": collect_workspace_rows(state),
            "fabricStates": fabric_states_json(state),
        }),
        RESOURCE_SESSIONS_URI => json!({
            "sessions": collect_session_rows(state),
        }),
        _ => return Err((-32002, format!("resource not found: {uri}"))),
    };
    Ok(json!({
        "contents": [{
            "uri": uri,
            "mimeType": "application/json",
            "text": payload.to_string(),
        }]
    }))
}

fn header_non_empty(headers: &HeaderMap, name: &str) -> Option<String> {
    headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(ToOwned::to_owned)
}

fn extract_header_client_scope(ctx: &RequestContext) -> Option<String> {
    header_non_empty(&ctx.headers, MOLTEN_CLIENT_SCOPE_HEADER).or_else(|| {
        CLIENT_SESSION_HEADERS
            .iter()
            .find_map(|name| header_non_empty(&ctx.headers, name))
    })
}

fn extract_workspace_hint(ctx: &RequestContext) -> Option<String> {
    header_non_empty(&ctx.headers, MOLTEN_WORKSPACE_HEADER)
        .or_else(|| header_non_empty(&ctx.headers, WORKSPACE_DIR_HEADER))
}

fn extract_single_header_plane(ctx: &RequestContext) -> Option<String> {
    if let Some(plane) = header_non_empty(&ctx.headers, MOLTEN_PLANE_HEADER) {
        return Some(plane);
    }
    let raw = header_non_empty(&ctx.headers, MOLTEN_PLANES_HEADER)?;
    let parts: Vec<&str> = raw
        .split(',')
        .map(str::trim)
        .filter(|part| !part.is_empty())
        .collect();
    (parts.len() == 1).then(|| parts[0].to_string())
}

fn is_filtered_plane_tool(name: &str) -> bool {
    if is_subagent_orchestration_tool(name) {
        return true;
    }
    let canonical = name.strip_prefix("mcp__local_mcp__").unwrap_or(name);
    if is_subagent_orchestration_tool(canonical) {
        return true;
    }
    parse_mcp_tool_namespace(name).is_some_and(|(_, tool)| is_subagent_orchestration_tool(tool))
}

fn extract_header_session_id(ctx: &RequestContext) -> Option<String> {
    header_non_empty(&ctx.headers, MOLTEN_SESSION_HEADER)
        .or_else(|| header_non_empty(&ctx.headers, "x-molten-session"))
}

fn known_session_ids(state: &ControlMcpState) -> BTreeSet<String> {
    let mut ids = BTreeSet::new();
    for branch in state.book.all() {
        let sid = branch.session_id.trim();
        if !sid.is_empty() {
            ids.insert(sid.to_string());
        }
    }
    for info in state.inspector.live_sessions() {
        let sid = info.session_id.trim();
        if !sid.is_empty() {
            ids.insert(sid.to_string());
        }
    }
    ids
}

fn resolve_existing_session_for_context(
    state: &ControlMcpState,
    ctx: &RequestContext,
    explicit_session_arg: Option<&str>,
    meta_session_id: Option<&str>,
) -> Option<String> {
    if let Some(raw) = explicit_session_arg
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return resolve_by_session_id(state, raw, true)
            .ok()
            .map(|resolved| resolved.session_id);
    }
    if let Some(path_sid) = ctx.path_session_id.as_deref() {
        return resolve_by_session_id(state, path_sid, true)
            .ok()
            .map(|resolved| resolved.session_id);
    }
    if let Some(header_sid) = extract_header_session_id(ctx) {
        return resolve_by_session_id(state, &header_sid, true)
            .ok()
            .map(|resolved| resolved.session_id);
    }
    if let Some(scope) = extract_header_client_scope(ctx) {
        if let Some(grafted) = state.book.grafted_session_for_scope(&scope) {
            return Some(grafted.session_id);
        }
        let fp = text_fp(&scope);
        for candidate in [fp.as_str(), scope.as_str()] {
            if let Ok(Some(found)) = resolve_by_client_fp(state, candidate) {
                return Some(found.session_id);
            }
        }
    }
    if let Some(meta_sid) = meta_session_id.map(str::trim).filter(|s| !s.is_empty()) {
        return resolve_by_session_id(state, meta_sid, true)
            .ok()
            .map(|resolved| resolved.session_id);
    }
    None
}

fn resolve_plane_for_dispatch(
    state: &ControlMcpState,
    ctx: &RequestContext,
    explicit_plane: Option<&str>,
    session_id: Option<&str>,
) -> Result<Option<String>, String> {
    if let Some(raw_plane) = explicit_plane
        .or(ctx.path_plane_id.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        check_plane_allowed(raw_plane, state.allowed_planes.as_deref())
            .map_err(|err| err.to_string())?;
        return Ok(Some(raw_plane.to_string()));
    }
    if let Some(header_plane) = extract_single_header_plane(ctx) {
        check_plane_allowed(&header_plane, state.allowed_planes.as_deref())
            .map_err(|err| err.to_string())?;
        return Ok(Some(header_plane));
    }
    let session_specs = session_id
        .map(|sid| session_bound_specs(state, sid))
        .unwrap_or_default();
    let workspace = extract_workspace_hint(ctx)
        .or_else(|| session_id.and_then(|sid| state.book.session_workspace(sid)));
    let workspace_bindings = merged_workspace_map(state);
    let default_plane = effective_default_plane(state);
    let mut templates = merged_templates(state);
    for spec in &session_specs {
        if !templates.iter().any(|existing| existing.id == spec.id) {
            templates.push(spec.clone());
        }
    }
    if let Some(fabric) = state.execution_fabric.as_ref() {
        for plane_id in workspace_bindings.values() {
            if !templates.iter().any(|existing| existing.id == *plane_id)
                && fabric.has_fabric_target(plane_id)
            {
                templates.push(base_plane_spec(plane_id));
            }
        }
        if let Some(default_id) = default_plane.as_deref()
            && !templates.iter().any(|existing| existing.id == default_id)
            && fabric.has_fabric_target(default_id)
        {
            templates.push(base_plane_spec(default_id));
        }
    }
    let resolved = resolve_target_plane(
        None,
        None,
        (!session_specs.is_empty()).then_some(session_specs.as_slice()),
        workspace.as_deref(),
        &workspace_bindings,
        default_plane.as_deref(),
        &templates,
    )
    .map_err(|err| err.to_string())?;
    Ok(resolved.plane.map(|plane| plane.id))
}

fn filter_remote_plane_tools(tools: Vec<Value>) -> Vec<Value> {
    tools
        .into_iter()
        .filter(|tool| {
            tool.get("name")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|name| !name.is_empty())
                .is_some_and(|name| !is_molten_control_tool(name) && !is_filtered_plane_tool(name))
        })
        .collect()
}

async fn refresh_plane_catalog_on_demand(
    state: &ControlMcpState,
    ctx: &RequestContext,
) -> Result<(), (i64, String)> {
    let Some(fabric) = state.execution_fabric.as_ref() else {
        return Ok(());
    };
    let session_id = resolve_existing_session_for_context(state, ctx, None, None);
    let Some(plane_id) = resolve_plane_for_dispatch(state, ctx, None, session_id.as_deref())
        .ok()
        .flatten()
    else {
        return Ok(());
    };
    if plane_id == "local" {
        return Ok(());
    }
    if fabric.has_live_worker(&plane_id) {
        if filter_remote_plane_tools(fabric.plane_tools(&plane_id)).is_empty() {
            match fabric.refresh_worker_tools(&plane_id).await {
                Ok(tools) => {
                    let filtered = filter_remote_plane_tools(tools);
                    if !filtered.is_empty() {
                        fabric.cache_plane_tools(&plane_id, filtered);
                    }
                }
                Err(err) => return Err((-32603, err)),
            }
        }
    } else if fabric.endpoint(&plane_id).is_some() && !fabric.has_endpoint_catalog(&plane_id) {
        match fabric.refresh_endpoint_tools(&plane_id).await {
            Ok(tools) => {
                let filtered = filter_remote_plane_tools(tools);
                if !filtered.is_empty() {
                    fabric.cache_plane_tools(&plane_id, filtered);
                }
            }
            Err(err) => {
                if ctx.path_plane_id.is_some() {
                    return Err((-32603, err));
                }
            }
        }
    }
    Ok(())
}

fn unified_tool_defs(state: &ControlMcpState, ctx: &RequestContext) -> Vec<Value> {
    let mut tools = tool_defs();
    let mut seen: BTreeSet<String> = tools
        .iter()
        .filter_map(|tool| tool.get("name").and_then(Value::as_str))
        .map(ToOwned::to_owned)
        .collect();

    let session_id = resolve_existing_session_for_context(state, ctx, None, None);
    let target_plane = resolve_plane_for_dispatch(state, ctx, None, session_id.as_deref())
        .ok()
        .flatten();
    let workspace_tools = match (target_plane.as_deref(), state.execution_fabric.as_ref()) {
        (Some(plane_id), Some(fabric)) if plane_id != "local" => {
            let tools = fabric.plane_tools_with_bootstrap(plane_id);
            if tools.is_empty() {
                default_workspace_bootstrap_tools()
            } else {
                tools
            }
        }
        _ => Vec::new(),
    };
    for tool in workspace_tools {
        let Some(name) = tool
            .get("name")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|name| !name.is_empty())
        else {
            continue;
        };
        if is_molten_control_tool(name) || is_filtered_plane_tool(name) {
            continue;
        }
        if seen.insert(name.to_string()) {
            tools.push(tool);
        }
    }
    tools
}

async fn call_tool_request(
    state: &ControlMcpState,
    ctx: &RequestContext,
    params: &Value,
    unified: bool,
) -> Result<Value, (i64, String)> {
    let Some(params_obj) = params.as_object() else {
        return Err((-32602, "invalid params: expected an object".to_string()));
    };
    let Some(name) = params_obj.get("name").and_then(Value::as_str) else {
        return Err((-32602, "invalid params: missing tool name".to_string()));
    };
    let arguments = params_obj.get("arguments").cloned().unwrap_or(Value::Null);
    let meta_session_id = params_obj
        .get("_meta")
        .and_then(|meta| meta.get("sessionId"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    if !MOLTEN_CONTROL_TOOL_NAMES.contains(&name) {
        if !unified {
            return Err((-32602, format!("unknown tool: {name}")));
        }
        return Ok(dispatch_remote_tool_and_record(
            state,
            ctx,
            name,
            arguments,
            None,
            None,
            meta_session_id,
        )
        .await);
    }
    if name == "molten_call" {
        return Ok(call_molten_call(state, ctx, &arguments, meta_session_id).await);
    }
    let mut tool_ctx = ctx.clone();
    tool_ctx.meta_session_id = meta_session_id.map(ToOwned::to_owned);
    Ok(match call_tool(state, &tool_ctx, name, &arguments) {
        Ok(payload) => json!({
            "content": [{ "type": "text", "text": payload.to_string() }],
            "structuredContent": payload,
            "isError": false,
        }),
        Err(message) => json!({
            "content": [{ "type": "text", "text": message }],
            "isError": true,
        }),
    })
}

fn tool_defs() -> Vec<Value> {
    MOLTEN_CONTROL_TOOL_NAMES
        .iter()
        .filter_map(|name| tool_definition(name))
        .collect()
}

fn tool_definition(name: &str) -> Option<Value> {
    match name {
        "molten_plane_list" => Some(json!({
            "name": name,
            "description": "List execution planes (static config, control-plane templates, and connected fabric workers or endpoints) along with the effective default plane. Plane param values are never returned.",
            "inputSchema": {
                "type": "object",
                "properties": {},
                "additionalProperties": false,
            },
        })),
        "molten_plane_upsert" => Some(json!({
            "name": name,
            "description": "Create or replace a control-plane execution plane template. The id must match ^[a-z0-9][a-z0-9_-]{0,31}$. When endpoint_url (or alias url) is provided, it is registered immediately on the live execution fabric without restart.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "id": { "type": "string" },
                    "description": { "type": "string" },
                    "params": { "type": "object" },
                    "inject_plane_key": { "type": "boolean" },
                    "endpoint_url": { "type": "string" },
                    "url": { "type": "string" },
                    "token": { "type": "string" },
                    "token_env": { "type": "string" },
                },
                "required": ["id"],
                "additionalProperties": false,
            },
        })),
        "molten_plane_delete" => Some(json!({
            "name": name,
            "description": "Delete a control-plane execution plane template by id.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "id": { "type": "string" },
                },
                "required": ["id"],
                "additionalProperties": false,
            },
        })),
        "molten_session_list" => Some(json!({
            "name": name,
            "description": "List known sessions with readable opening summaries, workspace paths, in-flight status, explicit bindings, and effective execution plane routing.",
            "inputSchema": {
                "type": "object",
                "properties": {},
                "additionalProperties": false,
            },
        })),
        "molten_session_bind_planes" => Some(json!({
            "name": name,
            "description": "Bind or clear execution planes on a session located by exact session_id, unique short prefix, 'latest', or client_session_id. Updates the single local_mcp target plane immediately without reloading the reasoning session.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "session_id": { "type": "string" },
                    "client_session_id": { "type": "string" },
                    "planes": {
                        "type": "array",
                        "items": {
                            "anyOf": [
                                { "type": "string" },
                                {
                                    "type": "object",
                                    "properties": {
                                        "id": { "type": "string" },
                                        "description": { "type": "string" },
                                        "params": { "type": "object" },
                                        "inject_plane_key": { "type": "boolean" },
                                    },
                                    "required": ["id"],
                                    "additionalProperties": false,
                                },
                            ],
                        },
                    },
                },
                "required": ["planes"],
                "additionalProperties": false,
            },
        })),
        "molten_session_activate" => Some(json!({
            "name": name,
            "description": "Explicitly declare activation and take over a session (defaults to 'latest' when both session_id and client_session_id are omitted) for the current control endpoint. Preempts and clears any previous in-flight turn or client-suspended tool interaction while preserving committed history and persisted plane bindings, optionally rebinds execution planes atomically, grafts caller client_scope, and appends a session_preempted ledger event.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "session_id": { "type": "string" },
                    "client_session_id": { "type": "string" },
                    "client_scope": { "type": "string" },
                    "planes": {
                        "type": "array",
                        "items": {
                            "anyOf": [
                                { "type": "string" },
                                {
                                    "type": "object",
                                    "properties": {
                                        "id": { "type": "string" },
                                        "description": { "type": "string" },
                                        "params": { "type": "object" },
                                        "inject_plane_key": { "type": "boolean" },
                                    },
                                    "required": ["id"],
                                    "additionalProperties": false,
                                },
                            ],
                        },
                    },
                },
                "additionalProperties": false,
            },
        })),
        "molten_vault_status" => Some(json!({
            "name": name,
            "description": "Report vault rule names, session policy and masked handle digests; plaintext secrets are never returned.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "session_id": { "type": "string" },
                    "client_session_id": { "type": "string" },
                },
                "additionalProperties": false,
            },
        })),
        "molten_vault_add_pattern" => Some(json!({
            "name": name,
            "description": "Register a custom vault redaction regex rule. Supply the regex as `pattern` or its alias `regex`; when both are given they must be identical. Invalid or duplicate rule names and patterns fail without touching existing rules.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "name": { "type": "string" },
                    "pattern": { "type": "string" },
                    "regex": { "type": "string" },
                },
                "required": ["name"],
                "additionalProperties": false,
            },
        })),
        "molten_vault_set_policy" => Some(json!({
            "name": name,
            "description": "Set a session's vault redaction enabled flag and exempt_tools list; omitted fields keep their current value.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "session_id": { "type": "string" },
                    "client_session_id": { "type": "string" },
                    "enabled": { "type": "boolean" },
                    "exempt_tools": { "type": "array", "items": { "type": "string" } },
                },
                "additionalProperties": false,
            },
        })),
        "molten_state_get" => Some(json!({
            "name": name,
            "description": "Return the redacted global hub state snapshot including sessions, execution planes, workspace bindings, default plane, and available models.",
            "inputSchema": {
                "type": "object",
                "properties": {},
                "additionalProperties": false,
            },
        })),
        "molten_session_get" => Some(json!({
            "name": name,
            "description": "Inspect one session by exact session_id, unique short prefix, 'latest', or client_session_id, optionally including its redacted transcript.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "session_id": { "type": "string" },
                    "client_session_id": { "type": "string" },
                    "include_transcript": { "type": "boolean" },
                },
                "additionalProperties": false,
            },
        })),
        "molten_session_context_get" => Some(json!({
            "name": name,
            "description": "List externalized cb-* context blocks and transcript-referenced spill-* blocks for a session, or read a specific block with UTF-8 safe byte pagination.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "session_id": { "type": "string" },
                    "client_session_id": { "type": "string" },
                    "block_id": { "type": "string" },
                    "offset": { "type": "integer" },
                    "limit": { "type": "integer" },
                },
                "additionalProperties": false,
            },
        })),
        "molten_workspace_list" => Some(json!({
            "name": name,
            "description": "List merged static and dynamic workspace-to-plane bindings along with the effective default plane.",
            "inputSchema": {
                "type": "object",
                "properties": {},
                "additionalProperties": false,
            },
        })),
        "molten_workspace_bind" => Some(json!({
            "name": name,
            "description": "Bind a normalized workspace directory path to a known execution plane and immediately refresh affected live sessions on the single local_mcp bus.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "workspace": { "type": "string" },
                    "plane": { "type": "string" },
                },
                "required": ["workspace", "plane"],
                "additionalProperties": false,
            },
        })),
        "molten_workspace_unbind" => Some(json!({
            "name": name,
            "description": "Remove a dynamic workspace-to-plane binding and immediately refresh affected live sessions on the single local_mcp bus.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "workspace": { "type": "string" },
                },
                "required": ["workspace"],
                "additionalProperties": false,
            },
        })),
        "molten_session_sync" => Some(json!({
            "name": name,
            "description": "Pull-mode session sync over the monotonic seq ledger. Omitting since_seq automatically fetches the latest tail window in one round-trip (tail=true); passing explicit since_seq without tail=true keeps forward cursor pagination. Optionally claims Active Control Endpoint authority when activate=true, preempting any in-flight turn on the displaced endpoint (409 session_preempted) and grafting the caller client scope.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "session_id": { "type": "string" },
                    "since_seq": { "type": "integer" },
                    "limit": { "type": "integer" },
                    "tail": {
                        "type": "boolean",
                        "description": "Fetch the latest tail window in a single round-trip; defaults to true when since_seq is omitted. Passing explicit since_seq without tail=true keeps forward cursor pagination."
                    },
                    "activate": { "type": "boolean" },
                    "client_scope": { "type": "string" },
                },
                "additionalProperties": false,
            },
        })),
        "molten_call" => Some(json!({
            "name": name,
            "description": "Dynamically dispatch a workspace or remote tool call onto the resolved execution plane and dual-write the redacted outcome into the authoritative session seq ledger.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "tool": { "type": "string" },
                    "arguments": { "type": "object" },
                    "plane": { "type": "string" },
                    "session_id": { "type": "string" },
                },
                "required": ["tool"],
                "additionalProperties": false,
            },
        })),
        _ => None,
    }
}

fn validate_value(schema: &Value, value: &Value) -> Result<(), String> {
    if let Some(options) = schema.get("anyOf").and_then(Value::as_array) {
        if options
            .iter()
            .any(|option| validate_value(option, value).is_ok())
        {
            return Ok(());
        }
        return Err("value does not match any allowed shape".to_string());
    }
    match schema.get("type").and_then(Value::as_str) {
        Some("string") if !value.is_string() => return Err("expected string".to_string()),
        Some("boolean") if !value.is_boolean() => return Err("expected boolean".to_string()),
        Some("integer") if !(value.as_i64().is_some() || value.as_u64().is_some()) => {
            return Err("expected integer".to_string());
        }
        Some("object") if !value.is_object() => return Err("expected object".to_string()),
        Some("array") if !value.is_array() => return Err("expected array".to_string()),
        _ => {}
    }
    if let (Some(items), Some(array)) = (schema.get("items"), value.as_array()) {
        for item in array {
            validate_value(items, item)?;
        }
    }
    if let Some(object) = value.as_object() {
        if let Some(required) = schema.get("required").and_then(Value::as_array) {
            for key in required.iter().filter_map(Value::as_str) {
                if !object.contains_key(key) {
                    return Err(format!("missing required argument: {key}"));
                }
            }
        }
        let properties = schema.get("properties").and_then(Value::as_object);
        let strict = schema.get("additionalProperties").and_then(Value::as_bool) == Some(false);
        for (key, item) in object {
            match properties.and_then(|props| props.get(key)) {
                Some(prop_schema) => {
                    validate_value(prop_schema, item)
                        .map_err(|err| format!("argument {key}: {err}"))?;
                }
                None if strict => return Err(format!("unknown argument: {key}")),
                None => {}
            }
        }
    }
    Ok(())
}

fn call_tool(
    state: &ControlMcpState,
    ctx: &RequestContext,
    name: &str,
    arguments: &Value,
) -> Result<Value, String> {
    let definition = tool_definition(name).ok_or_else(|| format!("unknown tool: {name}"))?;
    let schema = definition
        .get("inputSchema")
        .cloned()
        .unwrap_or(Value::Null);
    let empty = Value::Object(Map::new());
    let args = match arguments {
        Value::Null => &empty,
        value => value,
    };
    validate_value(&schema, args)?;
    let map = args
        .as_object()
        .ok_or_else(|| "arguments must be an object".to_string())?;
    match name {
        "molten_plane_list" => tool_plane_list(state),
        "molten_plane_upsert" => tool_plane_upsert(state, map),
        "molten_plane_delete" => tool_plane_delete(state, map),
        "molten_session_list" => tool_session_list(state),
        "molten_session_bind_planes" => tool_session_bind_planes(state, map),
        "molten_session_activate" => tool_session_activate(state, ctx, map),
        "molten_session_sync" => tool_session_sync(state, ctx, map),
        "molten_vault_status" => tool_vault_status(state, map),
        "molten_vault_add_pattern" => tool_vault_add_pattern(state, map),
        "molten_vault_set_policy" => tool_vault_set_policy(state, map),
        "molten_state_get" => tool_state_get(state),
        "molten_session_get" => tool_session_get(state, map),
        "molten_session_context_get" => tool_session_context_get(state, map),
        "molten_workspace_list" => tool_workspace_list(state),
        "molten_workspace_bind" => tool_workspace_bind(state, map),
        "molten_workspace_unbind" => tool_workspace_unbind(state, map),
        _ => Err(format!("unknown tool: {name}")),
    }
}

fn truncate_chars(text: &str, max_chars: usize) -> String {
    if max_chars == 0 {
        return String::new();
    }
    if text.chars().count() <= max_chars {
        return text.to_string();
    }
    if max_chars <= 3 {
        return text.chars().take(max_chars).collect();
    }
    let mut out: String = text.chars().take(max_chars - 3).collect();
    out.push_str("...");
    out
}

fn extract_result_preview_text(result: &Value) -> String {
    let Some(blocks) = result.get("content").and_then(Value::as_array) else {
        return String::new();
    };
    let mut parts = Vec::new();
    for block in blocks {
        if block.get("type").and_then(Value::as_str) == Some("text")
            && let Some(text) = block.get("text").and_then(Value::as_str)
        {
            parts.push(text.to_string());
        } else if let Ok(raw) = serde_json::to_string(block) {
            parts.push(raw);
        }
    }
    parts.join("\n")
}

fn mcp_error_result(message: impl Into<String>) -> Value {
    json!({
        "content": [{ "type": "text", "text": message.into() }],
        "isError": true,
    })
}

async fn call_molten_call(
    state: &ControlMcpState,
    ctx: &RequestContext,
    arguments: &Value,
    meta_session_id: Option<&str>,
) -> Value {
    let Some(definition) = tool_definition("molten_call") else {
        return mcp_error_result("unknown tool: molten_call");
    };
    let schema = definition
        .get("inputSchema")
        .cloned()
        .unwrap_or(Value::Null);
    let empty = Value::Object(Map::new());
    let args = match arguments {
        Value::Null => &empty,
        value => value,
    };
    if let Err(err) = validate_value(&schema, args) {
        return mcp_error_result(err);
    }
    let Some(map) = args.as_object() else {
        return mcp_error_result("arguments must be an object");
    };
    let tool_name = arg_str(map, "tool").unwrap_or("").trim();
    if tool_name.is_empty() {
        return mcp_error_result("argument tool must not be empty");
    }
    if is_molten_control_tool(tool_name) {
        return mcp_error_result(format!(
            "molten_call dispatches workspace/remote plane tools only; call control tool '{tool_name}' directly"
        ));
    }
    let tool_args = map
        .get("arguments")
        .cloned()
        .unwrap_or_else(|| Value::Object(Map::new()));
    let explicit_plane = arg_str(map, "plane")
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let explicit_session = arg_str(map, "session_id")
        .map(str::trim)
        .filter(|s| !s.is_empty());
    dispatch_remote_tool_and_record(
        state,
        ctx,
        tool_name,
        tool_args,
        explicit_plane,
        explicit_session,
        meta_session_id,
    )
    .await
}

fn persist_failed_tool_result(
    plane_id: &str,
    session_id: &str,
    tool_name: &str,
    subagent_session_id: Option<&str>,
    original_is_error: bool,
    original_result: Value,
) -> Value {
    let mut content = vec![json!({
        "type": "text",
        "text": format!(
            "persist_failed: tool '{tool_name}' ALREADY EXECUTED on plane '{plane_id}' for session '{session_id}' (original isError={original_is_error}), but failed to persist PlaneToolExecution ledger event (seq=0). DO NOT retry or re-send this tool call."
        ),
    })];
    if let Some(blocks) = original_result.get("content").and_then(Value::as_array) {
        content.extend(blocks.iter().cloned());
    }
    let mut structured = json!({
        "error": "persist_failed",
        "executed": true,
        "retryable": false,
        "toolExecuted": true,
        "doNotRetry": true,
        "planeId": plane_id,
        "toolName": tool_name,
        "sessionId": session_id,
        "originalIsError": original_is_error,
        "seq": 0,
    });
    if let Some(sub_sid) = subagent_session_id
        && let Some(obj) = structured.as_object_mut()
    {
        obj.insert(
            "subagentSessionId".to_string(),
            Value::String(sub_sid.to_string()),
        );
    }
    json!({
        "content": content,
        "structuredContent": structured,
        "isError": true,
    })
}

async fn dispatch_remote_tool_and_record(
    state: &ControlMcpState,
    ctx: &RequestContext,
    tool_name: &str,
    mut arguments: Value,
    explicit_plane: Option<&str>,
    explicit_session: Option<&str>,
    meta_session_id: Option<&str>,
) -> Value {
    let trimmed_tool = tool_name.trim();
    if trimmed_tool.is_empty() {
        return mcp_error_result("tool name must not be empty");
    }
    if matches!(arguments, Value::Null) {
        arguments = Value::Object(Map::new());
    }
    let arg_plane = arguments.as_object_mut().and_then(|obj| {
        obj.remove(MOLTEN_PLANE_ARG_KEY)
            .and_then(|value| value.as_str().map(str::trim).map(ToOwned::to_owned))
            .filter(|value| !value.is_empty())
    });
    let explicit_plane_ref = explicit_plane.or(arg_plane.as_deref());

    let raw_explicit_or_header = explicit_session
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .or_else(|| ctx.path_session_id.clone())
        .or_else(|| extract_header_session_id(ctx))
        .or_else(|| {
            meta_session_id
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToOwned::to_owned)
        });
    let header_subagent = header_non_empty(&ctx.headers, MOLTEN_SUBAGENT_SESSION_HEADER);

    let (existing_ledger_sid, subagent_sid) =
        match resolve_existing_session_for_context(state, ctx, explicit_session, meta_session_id) {
            Some(sid) => match state.inspector.parent_session_for_subagent(&sid) {
                Some(parent) => (Some(parent), Some(sid)),
                None => (Some(sid), header_subagent),
            },
            None => {
                if let Some(raw_sid) = raw_explicit_or_header.as_deref()
                    && let Some(parent) = state.inspector.parent_session_for_subagent(raw_sid)
                {
                    (Some(parent), Some(raw_sid.to_string()))
                } else {
                    (None, header_subagent)
                }
            }
        };

    let resolved_plane = match resolve_plane_for_dispatch(
        state,
        ctx,
        explicit_plane_ref,
        existing_ledger_sid.as_deref(),
    ) {
        Ok(plane) => plane,
        Err(err) => return mcp_error_result(err),
    };
    let Some(plane_id) = resolved_plane.filter(|id| id != "local") else {
        return mcp_error_result(
            "no separated execution plane is bound for this request; in pure-local mode use client-native workspace tools directly, or register and bind a plane via molten_plane_upsert(id, endpoint_url) and molten_session_bind_planes (or molten_workspace_bind).",
        );
    };
    let Some(fabric) = state.execution_fabric.as_ref() else {
        return mcp_error_result(format!(
            "execution fabric is not configured to dispatch '{trimmed_tool}' to plane '{plane_id}'"
        ));
    };
    if !fabric.has_fabric_target(&plane_id) {
        return mcp_error_result(format!(
            "execution plane '{plane_id}' has no connected worker or registered endpoint; register one via molten_plane_upsert(id=\"{plane_id}\", endpoint_url=...)."
        ));
    }

    let opening_hint = format!("{plane_id}:{trimmed_tool}");
    let (ledger_sid, subagent_sid) = match existing_ledger_sid {
        Some(sid) => (sid, subagent_sid),
        None => {
            let selector_for_create = match raw_explicit_or_header.as_deref() {
                Some(raw) => {
                    if raw.eq_ignore_ascii_case("latest") {
                        let known = known_session_ids(state);
                        if !known.is_empty() {
                            return mcp_error_result(format!("session not found: {raw}"));
                        }
                        None
                    } else {
                        if let Err(err) = resolve_by_session_id(state, raw, true)
                            && !err.starts_with("unknown_session:")
                        {
                            return mcp_error_result(err);
                        }
                        Some(raw.to_string())
                    }
                }
                None => {
                    if let Some(scope) = extract_header_client_scope(ctx) {
                        let _guard = state
                            .scope_create_lock
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        let reused = state
                            .book
                            .grafted_session_for_scope(&scope)
                            .map(|branch| branch.session_id)
                            .or_else(|| {
                                let fp = text_fp(&scope);
                                [fp.as_str(), scope.as_str()]
                                    .into_iter()
                                    .find_map(|candidate| {
                                        resolve_by_client_fp(state, candidate)
                                            .ok()
                                            .flatten()
                                            .map(|found| found.session_id)
                                    })
                            });
                        if let Some(sid) = reused {
                            Some(sid)
                        } else {
                            // Keep client_scope and session_id in separate namespaces so a scope
                            // value matching "latest" or an existing session id/prefix never binds
                            // to another session.
                            let known = known_session_ids(state);
                            let new_sid = loop {
                                let candidate = uuid::Uuid::new_v4().to_string();
                                if !known.contains(&candidate)
                                    && matches!(
                                        state.book.resolve_session_selector(&candidate),
                                        Err(SessionSelectorError::NotFound(_))
                                    )
                                {
                                    break candidate;
                                }
                            };
                            let created = state
                                .book
                                .ensure_external_session(Some(&new_sid), &opening_hint);
                            if created != new_sid {
                                return mcp_error_result(format!(
                                    "persist_failed: failed to allocate isolated session for client_scope '{scope}'"
                                ));
                            }
                            if let Err(err) =
                                state.book.bind_client_scope_to_session(&scope, &created)
                            {
                                return mcp_error_result(format!(
                                    "scope_bind_failed: failed to bind client_scope '{scope}' to new session '{created}': {err}"
                                ));
                            }
                            let graft_persisted = state
                                .book
                                .grafted_session_for_scope(&scope)
                                .is_some_and(|branch| branch.session_id == created);
                            if !graft_persisted {
                                return mcp_error_result(format!(
                                    "persist_failed: failed to persist client_scope '{scope}' graft for new session '{created}'"
                                ));
                            }
                            Some(created)
                        }
                    } else {
                        let known = known_session_ids(state);
                        if known.len() > 1 {
                            return mcp_error_result(
                                "ambiguous_session: multiple sessions exist and no session identity was provided; specify session_id, path /s/<id>/v1/mcp, x-molten-session-id header, or _meta.sessionId",
                            );
                        }
                        if known.len() == 1 {
                            known.into_iter().next()
                        } else {
                            None
                        }
                    }
                }
            };
            let created = state
                .book
                .ensure_external_session(selector_for_create.as_deref(), &opening_hint);
            match state.inspector.parent_session_for_subagent(&created) {
                Some(parent) => (parent, Some(created)),
                None => (created, subagent_sid),
            }
        }
    };

    let ledger_arguments = arguments.clone();
    let syscall_ctx = SyscallContext::new(&ledger_sid, trimmed_tool).with_plane_id(&plane_id);
    let vault_redaction = state.features.vault_redaction;
    if vault_redaction {
        state
            .vault
            .rehydrate_outbound_json(&ledger_sid, &mut arguments);
        if let Some(sub_sid) = subagent_sid.as_deref() {
            state.vault.rehydrate_outbound_json(sub_sid, &mut arguments);
        }
    }
    if let Some(chain) = state.interceptor_chain.as_ref()
        && let InterceptDecision::ShortCircuit { content, is_error } =
            chain.on_tool_call(&syscall_ctx, &mut arguments)
    {
        return json!({ "content": content, "isError": is_error });
    }
    if vault_redaction
        && let Err(unresolved) = InterceptorChain::unredact_json_checked(
            &state.vault,
            &ledger_sid,
            trimmed_tool,
            &mut arguments,
        )
    {
        return mcp_error_result(InterceptorChain::format_unresolved_vault_handles_error(
            trimmed_tool,
            &unresolved,
        ));
    }

    let dispatch_sid = subagent_sid.as_deref().unwrap_or(&ledger_sid);
    let mut tracked_sids = vec![ledger_sid.clone()];
    if let Some(sub_sid) = subagent_sid.as_deref() {
        tracked_sids.push(sub_sid.to_string());
    }
    let guard = state.track_inflight_remote_call(tracked_sids, trimmed_tool);
    let outcome = fabric
        .dispatch_tool_call(
            &plane_id,
            dispatch_sid,
            trimmed_tool,
            arguments,
            REMOTE_TOOL_DISPATCH_TIMEOUT,
        )
        .await;
    drop(guard);

    let Some(FabricToolOutcome {
        mut content,
        is_error,
    }) = outcome
    else {
        return mcp_error_result(format!(
            "tool '{trimmed_tool}' is not available on execution plane '{plane_id}'"
        ));
    };
    let mut result_is_error = is_error;
    if state.interceptor_chain.is_some() || vault_redaction {
        for block in content.iter_mut() {
            let Some(block_object) = block.as_object_mut() else {
                continue;
            };
            if block_object.get("type").and_then(Value::as_str) != Some("text") {
                continue;
            }
            let Some(text) = block_object.get("text").and_then(Value::as_str) else {
                continue;
            };
            let mut updated = text.to_string();
            if let Some(chain) = state.interceptor_chain.as_ref() {
                let mut mutation = ToolResultMutation::new(updated, result_is_error);
                chain.on_tool_result(&syscall_ctx, &mut mutation);
                updated = mutation.text;
                result_is_error = mutation.is_error;
            }
            if vault_redaction {
                updated = state
                    .vault
                    .scrub_inbound_text(&ledger_sid, trimmed_tool, &updated);
            }
            block_object.insert("text".to_string(), Value::String(updated));
        }
    }
    let result = json!({ "content": content, "isError": result_is_error });

    let is_error = result
        .get("isError")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let args_raw = serde_json::to_string(&ledger_arguments).unwrap_or_default();
    let output_raw = extract_result_preview_text(&result);
    let (redacted_args, redacted_output) = if vault_redaction {
        (
            state
                .vault
                .scrub_inbound_text(&ledger_sid, trimmed_tool, &args_raw),
            state
                .vault
                .scrub_inbound_text(&ledger_sid, trimmed_tool, &output_raw),
        )
    } else {
        (args_raw, output_raw)
    };
    let args_preview = truncate_chars(&redacted_args, MAX_EVENT_PREVIEW_CHARS);
    let output_preview = truncate_chars(&redacted_output, MAX_EVENT_PREVIEW_CHARS);
    let raw_summary = format!(
        "{plane_id}:{trimmed_tool} ({}){}",
        if is_error { "error" } else { "ok" },
        if output_preview.is_empty() {
            String::new()
        } else {
            format!(": {}", truncate_chars(&output_preview, 160))
        }
    );
    let summary_text = if vault_redaction {
        state
            .vault
            .scrub_inbound_text(&ledger_sid, trimmed_tool, &raw_summary)
    } else {
        raw_summary
    };
    let summary = truncate_chars(&summary_text, MAX_EVENT_SUMMARY_CHARS);
    let payload = json!({
        "planeId": plane_id,
        "toolName": trimmed_tool,
        "isError": is_error,
        "argumentsPreview": args_preview,
        "outputPreview": output_preview,
    });
    let (_, seq) = state.book.record_plane_tool_execution(
        Some(&ledger_sid),
        &plane_id,
        trimmed_tool,
        &summary,
        is_error,
        subagent_sid.as_deref(),
        Some(payload),
    );
    if seq == 0 {
        return persist_failed_tool_result(
            &plane_id,
            &ledger_sid,
            trimmed_tool,
            subagent_sid.as_deref(),
            is_error,
            result,
        );
    }
    result
}

fn arg_str<'a>(map: &'a Map<String, Value>, key: &str) -> Option<&'a str> {
    map.get(key).and_then(Value::as_str)
}

fn arg_bool(map: &Map<String, Value>, key: &str) -> Option<bool> {
    map.get(key).and_then(Value::as_bool)
}

fn merged_templates(state: &ControlMcpState) -> Vec<ExecutionPlaneSpec> {
    let mut out = state.static_planes.clone();
    for spec in state.bindings.templates() {
        match out.iter_mut().find(|existing| existing.id == spec.id) {
            Some(slot) => *slot = spec,
            None => out.push(spec),
        }
    }
    out.sort_by(|a, b| a.id.cmp(&b.id));
    out
}

fn merged_workspace_entries(state: &ControlMcpState) -> BTreeMap<String, (String, &'static str)> {
    let mut merged: BTreeMap<String, (String, &'static str)> = BTreeMap::new();
    for (raw_ws, raw_plane) in &state.static_workspaces {
        if let Some(ws) = normalize_workspace_path(raw_ws) {
            let plane = raw_plane.trim();
            if !plane.is_empty() {
                merged.insert(ws, (plane.to_string(), "static"));
            }
        }
    }
    for (raw_ws, raw_plane) in state.bindings.workspace_bindings() {
        if let Some(ws) = normalize_workspace_path(&raw_ws) {
            let plane = raw_plane.trim();
            if !plane.is_empty() {
                merged.insert(ws, (plane.to_string(), "dynamic"));
            }
        }
    }
    merged
}

fn merged_workspace_map(state: &ControlMcpState) -> BTreeMap<String, String> {
    merged_workspace_entries(state)
        .into_iter()
        .map(|(ws, (plane, _))| (ws, plane))
        .collect()
}

fn effective_default_plane(state: &ControlMcpState) -> Option<String> {
    state
        .bindings
        .default_plane()
        .or_else(|| state.static_default_plane.clone())
        .map(|id| id.trim().to_string())
        .filter(|id| !id.is_empty())
}

fn check_plane_allowed(id: &str, allowed: Option<&[String]>) -> Result<(), PlaneResolveError> {
    if !is_valid_plane_id(id) {
        return Err(PlaneResolveError::InvalidPlaneId(id.to_string()));
    }
    if let Some(list) = allowed
        && !list.iter().any(|candidate| candidate.trim() == id)
    {
        return Err(PlaneResolveError::ForbiddenPlane(id.to_string()));
    }
    Ok(())
}

fn is_known_plane(state: &ControlMcpState, templates: &[ExecutionPlaneSpec], id: &str) -> bool {
    id == "local"
        || templates.iter().any(|spec| spec.id == id)
        || state
            .execution_fabric
            .as_ref()
            .is_some_and(|fabric| fabric.has_fabric_target(id))
}

fn base_plane_spec(id: &str) -> ExecutionPlaneSpec {
    ExecutionPlaneSpec {
        id: id.to_string(),
        description: String::new(),
        params: Map::new(),
        inject_plane_key: true,
    }
}

fn plane_payload(spec: &ExecutionPlaneSpec, source: &str) -> Value {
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

fn worker_summary_json(worker: &PlaneWorkerRegistration) -> Value {
    json!({
        "workerId": worker.worker_id,
        "registeredAtMs": worker.registered_at_ms,
        "lastSeenMs": worker.last_seen_ms,
        "toolCount": worker.tools.len(),
    })
}

fn extract_tool_names(tools: &[Value]) -> Vec<String> {
    let mut names: Vec<String> = tools
        .iter()
        .filter_map(|tool| tool.get("name").and_then(Value::as_str))
        .map(|name| name.trim().to_string())
        .filter(|name| !name.is_empty())
        .collect();
    names.sort();
    names.dedup();
    names
}

fn collect_plane_rows(state: &ControlMcpState) -> Vec<Value> {
    let dynamic: BTreeSet<String> = state
        .bindings
        .templates()
        .into_iter()
        .map(|spec| spec.id)
        .collect();
    let templates_by_id: BTreeMap<String, ExecutionPlaneSpec> = merged_templates(state)
        .into_iter()
        .map(|spec| (spec.id.clone(), spec))
        .collect();
    let mut workers_by_plane: BTreeMap<String, Vec<PlaneWorkerRegistration>> = BTreeMap::new();
    if let Some(fabric) = state.execution_fabric.as_ref() {
        for worker in fabric.active_workers() {
            workers_by_plane
                .entry(worker.plane_id.clone())
                .or_default()
                .push(worker);
        }
    }

    let mut all_ids: BTreeSet<String> = BTreeSet::new();
    all_ids.extend(templates_by_id.keys().cloned());
    all_ids.extend(workers_by_plane.keys().cloned());
    if let Some(fabric) = state.execution_fabric.as_ref() {
        for id in &state.static_endpoint_plane_ids {
            if fabric.endpoint(id).is_some() {
                all_ids.insert(id.clone());
            }
        }
    }

    all_ids
        .into_iter()
        .map(|plane_id| {
            let spec_opt = templates_by_id.get(&plane_id);
            let source = if dynamic.contains(&plane_id) {
                "dynamic"
            } else if spec_opt.is_some() {
                "static"
            } else {
                "fabric"
            };
            let description = spec_opt.map(|spec| spec.description.as_str()).unwrap_or("");
            let inject_plane_key = spec_opt.map(|spec| spec.inject_plane_key).unwrap_or(true);
            let mut param_keys: Vec<&str> = spec_opt
                .map(|spec| spec.params.keys().map(String::as_str).collect())
                .unwrap_or_default();
            param_keys.sort_unstable();

            let workers: Vec<Value> = workers_by_plane
                .get(&plane_id)
                .map(|list| list.iter().map(worker_summary_json).collect())
                .unwrap_or_default();
            let has_endpoint = state
                .execution_fabric
                .as_ref()
                .is_some_and(|fabric| fabric.endpoint(&plane_id).is_some());
            let connected = state
                .execution_fabric
                .as_ref()
                .is_some_and(|fabric| fabric.has_fabric_target(&plane_id));
            let tools = state
                .execution_fabric
                .as_ref()
                .map(|fabric| extract_tool_names(&fabric.plane_tools(&plane_id)))
                .unwrap_or_default();
            let harness_state = state
                .execution_fabric
                .as_ref()
                .map(|fabric| fabric.plane_execution_state(&plane_id));

            json!({
                "id": plane_id,
                "description": description,
                "injectPlaneKey": inject_plane_key,
                "paramKeys": param_keys,
                "source": source,
                "connected": connected,
                "workers": workers,
                "hasEndpoint": has_endpoint,
                "tools": tools,
                "harnessState": harness_state,
            })
        })
        .collect()
}

fn tool_plane_list(state: &ControlMcpState) -> Result<Value, String> {
    let rows = collect_plane_rows(state);
    Ok(json!({
        "allowedPlanes": state.allowed_planes.clone(),
        "defaultPlane": effective_default_plane(state),
        "planes": rows,
    }))
}

fn tool_plane_upsert(state: &ControlMcpState, map: &Map<String, Value>) -> Result<Value, String> {
    let endpoint_url = match (arg_str(map, "endpoint_url"), arg_str(map, "url")) {
        (Some(a), Some(b)) if a.trim() != b.trim() => {
            return Err(
                "conflicting arguments: endpoint_url and url are both present and differ"
                    .to_string(),
            );
        }
        (Some(a), _) => Some(a.trim()),
        (None, Some(b)) => Some(b.trim()),
        (None, None) => None,
    }
    .filter(|s| !s.is_empty());
    let mut spec = ExecutionPlaneSpec {
        id: arg_str(map, "id").unwrap_or("").trim().to_string(),
        description: arg_str(map, "description").unwrap_or("").to_string(),
        params: map
            .get("params")
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default(),
        inject_plane_key: arg_bool(map, "inject_plane_key").unwrap_or(true),
    };
    spec = validate_plane_specs(vec![spec], state.allowed_planes.as_deref())
        .map_err(|err| err.to_string())?
        .into_iter()
        .next()
        .ok_or_else(|| "empty plane spec".to_string())?;

    let mut endpoint_registered = false;
    let mut previous_endpoint: Option<PlaneEndpointSpec> = None;
    let mut workspace_hint: Option<String> = None;
    if state.is_static_endpoint_plane(&spec.id) {
        return Err(format!(
            "static_plane: cannot overwrite static execution plane endpoint: {}",
            spec.id
        ));
    }
    if let Some(raw_url) = endpoint_url {
        let fabric = state.execution_fabric.as_ref().ok_or_else(|| {
            "execution fabric is not available to register endpoint_url".to_string()
        })?;
        let token = arg_str(map, "token")
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned);
        let auth_env = arg_str(map, "token_env")
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned);
        let ep_spec = PlaneEndpointSpec {
            plane_id: spec.id.clone(),
            mcp_url: raw_url.to_string(),
            auth_env,
            token,
            ssh_key: None,
            ssh_auth: None,
        };
        let validated_ep = validate_plane_endpoints(vec![ep_spec])
            .map_err(|err| format!("invalid_endpoint_url: {err}"))?
            .into_iter()
            .next()
            .ok_or_else(|| "invalid_endpoint_url: empty endpoint spec".to_string())?;
        previous_endpoint = fabric.endpoint(&spec.id);
        fabric
            .upsert_endpoint(validated_ep)
            .map_err(|err| format!("persist_failed: {err}"))?;
        endpoint_registered = true;
        workspace_hint = endpoint_workspace_hint(raw_url);
        if let Some(cwd) = workspace_hint.as_deref()
            && !spec.params.contains_key("cwd")
        {
            spec.params
                .insert("cwd".to_string(), Value::String(cwd.to_string()));
        }
    }

    if let Err(err) = state.bindings.upsert_template(&spec) {
        if endpoint_registered && let Some(fabric) = state.execution_fabric.as_ref() {
            match previous_endpoint {
                Some(prev) => {
                    let _ = fabric.upsert_endpoint(prev);
                }
                None => {
                    let _ = fabric.try_remove_endpoint(&spec.id);
                }
            }
        }
        return Err(format!("persist_failed: {err}"));
    }
    let mut out = json!({
        "upserted": true,
        "plane": plane_payload(&spec, "dynamic"),
    });
    if endpoint_registered && let Some(obj) = out.as_object_mut() {
        obj.insert("endpointRegistered".to_string(), Value::Bool(true));
        if let Some(cwd) = workspace_hint {
            obj.insert("workspaceHint".to_string(), Value::String(cwd));
        }
    }
    Ok(out)
}

fn tool_plane_delete(state: &ControlMcpState, map: &Map<String, Value>) -> Result<Value, String> {
    let id = arg_str(map, "id").unwrap_or("").trim();
    check_plane_allowed(id, state.allowed_planes.as_deref()).map_err(|err| err.to_string())?;
    let is_static_endpoint = state.is_static_endpoint_plane(id);
    let is_static_template = state.is_static_plane_template(id);
    let has_dynamic_template = state.bindings.template(id).is_some();
    let previous_endpoint = state
        .execution_fabric
        .as_ref()
        .and_then(|fabric| fabric.endpoint(id));
    let has_endpoint = previous_endpoint.is_some();
    if is_static_endpoint {
        return Err(format!(
            "static_plane: cannot delete static execution plane endpoint: {id}"
        ));
    }
    if !has_dynamic_template && is_static_template {
        return Err(format!(
            "static_plane: cannot delete static execution plane: {id}"
        ));
    }
    let endpoint_deleted = if has_endpoint && let Some(fabric) = state.execution_fabric.as_ref() {
        fabric
            .try_remove_endpoint(id)
            .map_err(|err| format!("persist_failed: {err}"))?
    } else {
        false
    };
    let template_deleted = if has_dynamic_template {
        match state.bindings.delete_template(id) {
            Ok(deleted) => deleted,
            Err(err) => {
                if endpoint_deleted
                    && let Some(prev) = previous_endpoint
                    && let Some(fabric) = state.execution_fabric.as_ref()
                {
                    let _ = fabric.upsert_endpoint(prev);
                }
                return Err(format!("persist_failed: {err}"));
            }
        }
    } else {
        false
    };
    Ok(json!({
        "id": id,
        "deleted": template_deleted || endpoint_deleted,
        "templateDeleted": template_deleted,
        "endpointDeleted": endpoint_deleted,
    }))
}

#[derive(Default)]
struct SessionView {
    session_id: String,
    opening_summary: String,
    client_session_fp: Option<String>,
    model: String,
    backend: Option<String>,
    last_active_at: Option<i64>,
    in_flight: bool,
}

fn summarize_opening(raw: &str) -> String {
    let line = raw
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .unwrap_or("");
    let collapsed = line.split_whitespace().collect::<Vec<_>>().join(" ");
    if collapsed.chars().count() <= OPENING_SUMMARY_MAX_CHARS {
        return collapsed;
    }
    let clipped: String = collapsed.chars().take(OPENING_SUMMARY_MAX_CHARS).collect();
    format!("{}...", clipped.trim_end())
}

fn session_bound_specs(state: &ControlMcpState, session_id: &str) -> Vec<ExecutionPlaneSpec> {
    state
        .book
        .plane_binding(session_id)
        .map(|binding| binding.execution_planes)
        .or_else(|| state.bindings.session_binding(session_id))
        .unwrap_or_default()
}

fn resolve_session_effective_target(
    state: &ControlMcpState,
    session_id: &str,
) -> ResolvedPlaneTarget {
    let specs = session_bound_specs(state, session_id);
    let workspace = state.book.session_workspace(session_id);
    let workspace_bindings = merged_workspace_map(state);
    let default_plane = effective_default_plane(state);
    let templates = merged_templates(state);
    resolve_target_plane(
        None,
        None,
        (!specs.is_empty()).then_some(specs.as_slice()),
        workspace.as_deref(),
        &workspace_bindings,
        default_plane.as_deref(),
        &templates,
    )
    .unwrap_or(ResolvedPlaneTarget {
        plane: None,
        source: PlaneRouteSource::ClientFallback,
        matched_workspace: None,
    })
}

fn sync_session_pool_target(state: &ControlMcpState, session_id: &str) -> ResolvedPlaneTarget {
    let resolved = resolve_session_effective_target(state, session_id);
    if let Some(pool) = state.mcp_pool.as_ref() {
        pool.set_session_target_plane(session_id, resolved.plane.clone());
    }
    resolved
}

fn session_view_json(state: &ControlMcpState, view: SessionView) -> Value {
    let specs = session_bound_specs(state, &view.session_id);
    let plane_ids: Vec<String> = specs.iter().map(|plane| plane.id.clone()).collect();
    let planes_fp = (!specs.is_empty()).then(|| planes_fingerprint(&specs));
    let workspace = state.book.session_workspace(&view.session_id);
    let bound_plane = plane_ids.first().cloned();
    let resolved = resolve_session_effective_target(state, &view.session_id);
    let effective_plane = resolved.plane.as_ref().map(|plane| plane.id.clone());
    let phase = state.effective_session_phase(&view.session_id);
    let latest_seq = state.book.latest_session_seq(&view.session_id);
    let active_calls = state.effective_session_active_calls(&view.session_id);
    json!({
        "sessionId": view.session_id,
        "openingSummary": view.opening_summary,
        "clientSessionFp": view.client_session_fp,
        "model": view.model,
        "backend": view.backend,
        "lastActiveAt": view.last_active_at,
        "inFlight": view.in_flight,
        "phase": phase,
        "latestSeq": latest_seq,
        "activeCalls": active_calls,
        "planeIds": plane_ids,
        "planesFp": planes_fp,
        "workspace": workspace,
        "boundPlane": bound_plane,
        "effectivePlane": effective_plane,
        "routeSource": resolved.source,
    })
}

fn collect_session_views(state: &ControlMcpState) -> BTreeMap<String, SessionView> {
    let mut views: BTreeMap<String, SessionView> = BTreeMap::new();
    for branch in state.book.all() {
        if branch.session_id.is_empty() {
            continue;
        }
        let view = views
            .entry(branch.session_id.clone())
            .or_insert_with(|| SessionView {
                session_id: branch.session_id.clone(),
                ..SessionView::default()
            });
        let newer = view
            .last_active_at
            .map(|prev| branch.at >= prev)
            .unwrap_or(true);
        if newer {
            let summary = branch
                .opening
                .as_deref()
                .map(summarize_opening)
                .unwrap_or_default();
            if !summary.is_empty() || view.opening_summary.is_empty() {
                view.opening_summary = summary;
            }
            view.client_session_fp = branch.client_session_fp.filter(|fp| !fp.is_empty());
            view.model = branch.model;
            view.backend = branch.backend;
            view.last_active_at = Some(branch.at);
        } else if view.opening_summary.is_empty()
            && let Some(raw) = branch.opening.as_deref()
        {
            let summary = summarize_opening(raw);
            if !summary.is_empty() {
                view.opening_summary = summary;
            }
        }
    }
    for info in state.inspector.live_sessions() {
        if info.session_id.is_empty() {
            continue;
        }
        let view = views
            .entry(info.session_id.clone())
            .or_insert_with(|| SessionView {
                session_id: info.session_id.clone(),
                ..SessionView::default()
            });
        let summary = summarize_opening(&info.opening_summary);
        if !summary.is_empty() {
            view.opening_summary = summary;
        }
        if view.client_session_fp.is_none() {
            view.client_session_fp = info.client_session_fp.filter(|fp| !fp.is_empty());
        }
        view.in_flight = info.in_flight;
    }
    views
}

fn collect_session_rows(state: &ControlMcpState) -> Vec<Value> {
    let mut ordered: Vec<SessionView> = collect_session_views(state).into_values().collect();
    ordered.sort_by(|a, b| {
        b.last_active_at
            .unwrap_or(0)
            .cmp(&a.last_active_at.unwrap_or(0))
            .then_with(|| a.session_id.cmp(&b.session_id))
    });
    ordered
        .into_iter()
        .map(|view| session_view_json(state, view))
        .collect()
}

fn tool_session_list(state: &ControlMcpState) -> Result<Value, String> {
    Ok(json!({ "sessions": collect_session_rows(state) }))
}

fn collect_workspace_rows(state: &ControlMcpState) -> Vec<Value> {
    merged_workspace_entries(state)
        .into_iter()
        .map(|(workspace, (plane, source))| {
            json!({
                "workspace": workspace,
                "plane": plane,
                "source": source,
            })
        })
        .collect()
}

fn tool_state_get(state: &ControlMcpState) -> Result<Value, String> {
    let models = state
        .models_provider
        .as_ref()
        .map(|provider| provider())
        .unwrap_or_default();
    Ok(json!({
        "sessions": collect_session_rows(state),
        "planes": collect_plane_rows(state),
        "workspaces": collect_workspace_rows(state),
        "defaultPlane": effective_default_plane(state),
        "models": models,
    }))
}

fn tool_session_get(state: &ControlMcpState, map: &Map<String, Value>) -> Result<Value, String> {
    let session = resolve_session(
        state,
        arg_str(map, "session_id"),
        arg_str(map, "client_session_id"),
        true,
    )?;
    let mut views = collect_session_views(state);
    let view = views
        .remove(&session.session_id)
        .unwrap_or_else(|| SessionView {
            session_id: session.session_id.clone(),
            client_session_fp: session.client_session_fp.clone(),
            ..SessionView::default()
        });
    let mut payload = session_view_json(state, view);
    if arg_bool(map, "include_transcript").unwrap_or(false)
        && let Some(obj) = payload.as_object_mut()
    {
        obj.insert(
            "transcript".to_string(),
            Value::Array(state.book.session_transcript(&session.session_id)),
        );
    }
    Ok(payload)
}

fn has_context_store_backing(state: &ControlMcpState) -> bool {
    state.context_store.is_some() || !state.state_dir.as_os_str().is_empty()
}

fn effective_context_store(state: &ControlMcpState) -> Arc<ContextStore> {
    state
        .context_store
        .clone()
        .unwrap_or_else(|| Arc::new(ContextStore::new(&state.state_dir, None, None, None)))
}

fn is_safe_block_id(id: &str) -> bool {
    !id.is_empty() && SAFE_BLOCK_ID_RE.is_match(id)
}

fn list_session_context_blocks(state: &ControlMcpState, session_id: &str) -> Vec<Value> {
    let mut blocks: Vec<Value> = Vec::new();
    let mut seen: BTreeSet<String> = BTreeSet::new();

    if has_context_store_backing(state) {
        let store = effective_context_store(state);
        let outcome = store.read_context_block_response(
            session_id,
            &json!({ "limit": DEFAULT_CONTEXT_PAGE_LIMIT }),
        );
        if !outcome.is_error
            && let Ok(parsed) = serde_json::from_str::<Value>(&outcome.text)
            && let Some(items) = parsed.get("blocks").and_then(Value::as_array)
        {
            for item in items {
                let block_id = item
                    .get("block_id")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .unwrap_or("");
                if !is_safe_block_id(block_id) || !seen.insert(block_id.to_string()) {
                    continue;
                }
                let kind = item
                    .get("kind")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|value| !value.is_empty())
                    .unwrap_or("context-block");
                let scope = item.get("scope").cloned().unwrap_or(Value::Null);
                let label = item.get("label").cloned().unwrap_or(Value::Null);
                let bytes = item.get("bytes").and_then(Value::as_u64).unwrap_or(0);
                let rid = item
                    .get("rid")
                    .and_then(Value::as_str)
                    .filter(|value| !value.is_empty())
                    .unwrap_or("-");
                blocks.push(json!({
                    "id": block_id,
                    "blockId": block_id,
                    "kind": kind,
                    "scope": scope,
                    "label": label,
                    "bytes": bytes,
                    "rid": rid,
                    "source": "context",
                }));
            }
        }
    }

    for spill in state.book.session_spill_blocks(session_id) {
        if !seen.insert(spill.id.clone()) {
            continue;
        }
        blocks.push(json!({
            "id": spill.id,
            "blockId": spill.id,
            "kind": "tool-spill",
            "scope": "spill",
            "label": spill.id,
            "bytes": spill.bytes,
            "rid": "-",
            "source": "spill",
        }));
    }

    blocks
}

fn parse_non_negative_usize(
    map: &Map<String, Value>,
    key: &str,
    default: usize,
) -> Result<usize, String> {
    let Some(value) = map.get(key) else {
        return Ok(default);
    };
    if let Some(n) = value.as_u64() {
        return usize::try_from(n).map_err(|_| format!("invalid {key}: integer out of range"));
    }
    if let Some(n) = value.as_i64() {
        if n < 0 {
            return Err(format!("invalid {key}: must be >= 0"));
        }
        return usize::try_from(n).map_err(|_| format!("invalid {key}: integer out of range"));
    }
    Err(format!("invalid {key}: expected integer"))
}

fn tool_session_context_get(
    state: &ControlMcpState,
    map: &Map<String, Value>,
) -> Result<Value, String> {
    let session = resolve_session(
        state,
        arg_str(map, "session_id"),
        arg_str(map, "client_session_id"),
        true,
    )?;
    let Some(raw_block_id) = map.get("block_id") else {
        let blocks = list_session_context_blocks(state, &session.session_id);
        return Ok(json!({
            "sessionId": session.session_id,
            "blocks": blocks,
        }));
    };
    let block_id = raw_block_id.as_str().map(str::trim).unwrap_or("");
    if !is_safe_block_id(block_id) {
        return Err(format!("invalid_block_id: {block_id}"));
    }
    let offset = parse_non_negative_usize(map, "offset", 0)?;
    let raw_limit = parse_non_negative_usize(map, "limit", DEFAULT_CONTEXT_PAGE_LIMIT)?;
    if raw_limit == 0 {
        return Err("invalid limit: must be > 0".to_string());
    }
    let limit = raw_limit.min(MAX_CONTEXT_PAGE_LIMIT);

    if has_context_store_backing(state) {
        let store = effective_context_store(state);
        let outcome = store.read_context_block_response(
            &session.session_id,
            &json!({
                "block_id": block_id,
                "offset": offset,
                "limit": DEFAULT_CONTEXT_PAGE_LIMIT,
            }),
        );
        if !outcome.is_error
            && let Ok(parsed) = serde_json::from_str::<Value>(&outcome.text)
        {
            let start_offset = parsed
                .get("offset")
                .and_then(Value::as_u64)
                .unwrap_or(offset as u64) as usize;
            let total_bytes = parsed
                .get("total_bytes")
                .and_then(Value::as_u64)
                .unwrap_or(0) as usize;
            let kind = parsed
                .get("kind")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .unwrap_or("context-block")
                .to_string();
            let mut content = parsed
                .get("content")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let mut next_offset = parsed
                .get("next_offset")
                .and_then(Value::as_u64)
                .map(|n| n as usize);

            while content.len() < limit
                && let Some(next) = next_offset
            {
                let page = store.read_context_block_response(
                    &session.session_id,
                    &json!({
                        "block_id": block_id,
                        "offset": next,
                        "limit": DEFAULT_CONTEXT_PAGE_LIMIT,
                    }),
                );
                if page.is_error {
                    break;
                }
                let Ok(parsed_next) = serde_json::from_str::<Value>(&page.text) else {
                    break;
                };
                let chunk = parsed_next
                    .get("content")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let following = parsed_next
                    .get("next_offset")
                    .and_then(Value::as_u64)
                    .map(|n| n as usize);
                if chunk.is_empty() && following == Some(next) {
                    break;
                }
                content.push_str(chunk);
                next_offset = following;
                if let Some(after) = following
                    && after <= next
                {
                    break;
                }
            }

            let (final_content, final_next_offset, truncated) = if content.len() > limit {
                let bytes = content.as_bytes();
                let mut cut = utf8_safe_end(bytes, 0, limit);
                if cut == 0 && !bytes.is_empty() {
                    cut = content
                        .chars()
                        .next()
                        .map(char::len_utf8)
                        .unwrap_or(bytes.len());
                }
                let sliced = content[..cut].to_string();
                let next_off = start_offset.saturating_add(cut);
                let has_more = next_off < total_bytes;
                (sliced, has_more.then_some(next_off), has_more)
            } else {
                let has_more = next_offset.is_some();
                (content, next_offset, has_more)
            };

            return Ok(json!({
                "sessionId": session.session_id,
                "id": block_id,
                "blockId": block_id,
                "kind": kind,
                "offset": start_offset,
                "nextOffset": final_next_offset,
                "totalBytes": total_bytes,
                "truncated": truncated,
                "content": final_content,
            }));
        }
    }

    let is_session_spill = state
        .book
        .session_spill_blocks(&session.session_id)
        .iter()
        .any(|meta| meta.id == block_id);
    if is_session_spill
        && let Some(page) = state.book.read_spill_block_page(block_id, offset, limit)
    {
        return Ok(json!({
            "sessionId": session.session_id,
            "id": page.id,
            "blockId": page.id,
            "kind": "tool-spill",
            "offset": page.offset,
            "nextOffset": page.next_offset,
            "totalBytes": page.total_bytes,
            "truncated": page.truncated,
            "content": page.content,
        }));
    }

    Err(format!("context block not found: {block_id}"))
}

fn workspace_matches_prefix(session_workspace: &str, normalized_prefix: &str) -> bool {
    let Some(norm_ws) = normalize_workspace_path(session_workspace) else {
        return false;
    };
    if normalized_prefix == "/" {
        norm_ws.starts_with('/')
    } else if normalized_prefix.ends_with('/') {
        norm_ws.starts_with(normalized_prefix)
    } else {
        norm_ws == normalized_prefix || norm_ws.starts_with(&format!("{normalized_prefix}/"))
    }
}

fn refresh_workspace_active_sessions(
    state: &ControlMcpState,
    normalized_workspace: &str,
) -> Vec<String> {
    let Some(pool) = state.mcp_pool.as_ref() else {
        return Vec::new();
    };
    let mut active_sids: BTreeSet<String> = BTreeSet::new();
    for sid in pool.get_session_ids() {
        if !sid.is_empty() {
            active_sids.insert(sid);
        }
    }
    for info in state.inspector.live_sessions() {
        if !info.session_id.is_empty() {
            active_sids.insert(info.session_id);
        }
    }
    for sid in state.book.all_session_workspaces().into_keys() {
        if !sid.is_empty()
            && (pool.is_session_live(&sid)
                || pool.has_session_pool(&sid)
                || pool.session_target_plane(&sid).is_some())
        {
            active_sids.insert(sid);
        }
    }

    let mut refreshed: Vec<String> = Vec::new();
    for sid in active_sids {
        let Some(ws) = state.book.session_workspace(&sid) else {
            continue;
        };
        if !workspace_matches_prefix(&ws, normalized_workspace) {
            continue;
        }
        let resolved = resolve_session_effective_target(state, &sid);
        if pool.set_session_target_plane(&sid, resolved.plane) {
            refreshed.push(sid);
        }
    }
    refreshed
}

fn tool_workspace_list(state: &ControlMcpState) -> Result<Value, String> {
    Ok(json!({
        "workspaces": collect_workspace_rows(state),
        "defaultPlane": effective_default_plane(state),
    }))
}

fn tool_workspace_bind(state: &ControlMcpState, map: &Map<String, Value>) -> Result<Value, String> {
    let raw_ws = arg_str(map, "workspace").unwrap_or("");
    let ws = normalize_workspace_path(raw_ws).ok_or_else(|| {
        "invalid workspace path: empty or contains control characters".to_string()
    })?;
    let plane = arg_str(map, "plane").unwrap_or("").trim();
    check_plane_allowed(plane, state.allowed_planes.as_deref()).map_err(|err| err.to_string())?;
    let templates = merged_templates(state);
    if !is_known_plane(state, &templates, plane) {
        return Err(PlaneResolveError::UnknownPlane(plane.to_string()).to_string());
    }
    let record = state
        .bindings
        .set_workspace_binding(&ws, plane)
        .map_err(|err| format!("persist failed: {err}"))?;
    let refreshed = refresh_workspace_active_sessions(state, &record.workspace);
    Ok(json!({
        "workspace": record.workspace,
        "plane": record.plane_id,
        "bound": true,
        "refreshedSessions": refreshed,
    }))
}

fn tool_workspace_unbind(
    state: &ControlMcpState,
    map: &Map<String, Value>,
) -> Result<Value, String> {
    let raw_ws = arg_str(map, "workspace").unwrap_or("");
    let ws = normalize_workspace_path(raw_ws).ok_or_else(|| {
        "invalid workspace path: empty or contains control characters".to_string()
    })?;
    let deleted = state
        .bindings
        .clear_workspace_binding(&ws)
        .map_err(|err| format!("persist failed: {err}"))?;
    let refreshed = if deleted {
        refresh_workspace_active_sessions(state, &ws)
    } else {
        Vec::new()
    };
    Ok(json!({
        "workspace": ws,
        "deleted": deleted,
        "refreshedSessions": refreshed,
    }))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct InlinePlaneArg {
    id: String,
    #[serde(default)]
    description: String,
    #[serde(default)]
    params: Map<String, Value>,
    #[serde(default = "default_inject_plane_key")]
    inject_plane_key: bool,
}

fn default_inject_plane_key() -> bool {
    true
}

struct ResolvedSession {
    session_id: String,
    client_session_fp: Option<String>,
}

fn resolve_plane_entry(
    state: &ControlMcpState,
    templates: &[ExecutionPlaneSpec],
    entry: &Value,
) -> Result<ExecutionPlaneSpec, String> {
    let allowed = state.allowed_planes.as_deref();
    match entry {
        Value::String(raw) => {
            let id = raw.trim();
            if id.is_empty() {
                return Err("plane id is empty".to_string());
            }
            check_plane_allowed(id, allowed).map_err(|err| err.to_string())?;
            if let Some(spec) = templates.iter().find(|spec| spec.id == id) {
                return Ok(spec.clone());
            }
            if id == "local"
                || state
                    .execution_fabric
                    .as_ref()
                    .is_some_and(|fabric| fabric.has_fabric_target(id))
            {
                return Ok(base_plane_spec(id));
            }
            Err(PlaneResolveError::UnknownPlane(id.to_string()).to_string())
        }
        Value::Object(_) => {
            let inline: InlinePlaneArg = serde_json::from_value(entry.clone())
                .map_err(|err| format!("invalid plane spec: {err}"))?;
            let spec = ExecutionPlaneSpec {
                id: inline.id.trim().to_string(),
                description: inline.description,
                params: inline.params,
                inject_plane_key: inline.inject_plane_key,
            };
            validate_plane_specs(vec![spec], allowed)
                .map_err(|err| err.to_string())?
                .into_iter()
                .next()
                .ok_or_else(|| "empty plane spec".to_string())
        }
        _ => Err("plane entry must be a template id or an object spec".to_string()),
    }
}

fn resolve_plane_specs(
    state: &ControlMcpState,
    entries: &[Value],
) -> Result<Vec<ExecutionPlaneSpec>, String> {
    let templates = merged_templates(state);
    let mut planes: Vec<ExecutionPlaneSpec> = Vec::new();
    for entry in entries {
        let spec = resolve_plane_entry(state, &templates, entry)?;
        if planes.iter().any(|existing| existing.id == spec.id) {
            continue;
        }
        planes.push(spec);
    }
    Ok(planes)
}

struct SessionPlaneBindingUpdate {
    session_id: String,
    client_session_fp: Option<String>,
    planes: Vec<ExecutionPlaneSpec>,
    planes_fp: Option<String>,
    resolved: ResolvedPlaneTarget,
}

fn update_session_plane_binding(
    state: &ControlMcpState,
    session: &ResolvedSession,
    planes: &[ExecutionPlaneSpec],
) -> Result<SessionPlaneBindingUpdate, String> {
    if planes.is_empty() {
        state
            .book
            .clear_plane_binding(&session.session_id)
            .map_err(|err| format!("persist failed: {err}"))?;
        state
            .bindings
            .clear_session_binding(&session.session_id)
            .map_err(|err| format!("persist failed: {err}"))?;
        let resolved = sync_session_pool_target(state, &session.session_id);
        return Ok(SessionPlaneBindingUpdate {
            session_id: session.session_id.clone(),
            client_session_fp: session.client_session_fp.clone(),
            planes: Vec::new(),
            planes_fp: None,
            resolved,
        });
    }
    let record = state
        .book
        .set_plane_binding(
            &session.session_id,
            session.client_session_fp.as_deref(),
            planes,
        )
        .map_err(|err| format!("persist failed: {err}"))?;
    state
        .bindings
        .set_session_binding(&session.session_id, planes)
        .map_err(|err| format!("persist failed: {err}"))?;
    let resolved = sync_session_pool_target(state, &session.session_id);
    Ok(SessionPlaneBindingUpdate {
        session_id: record.session_id,
        client_session_fp: record.client_session_fp,
        planes: record.execution_planes,
        planes_fp: Some(record.planes_fp),
        resolved,
    })
}

fn tool_session_bind_planes(
    state: &ControlMcpState,
    map: &Map<String, Value>,
) -> Result<Value, String> {
    let session = resolve_session(
        state,
        arg_str(map, "session_id"),
        arg_str(map, "client_session_id"),
        true,
    )?;
    let entries = map
        .get("planes")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let planes = resolve_plane_specs(state, &entries)?;
    if planes.is_empty() {
        let update = update_session_plane_binding(state, &session, &planes)?;
        let effective_plane = update.resolved.plane.as_ref().map(|plane| plane.id.clone());
        let seq = state.book.append_session_event(
            &update.session_id,
            SessionEventKind::TopologyBound,
            None,
            None,
            None,
            None,
            "cleared plane bindings".to_string(),
            Some(json!({
                "planeIds": [],
                "cleared": true,
                "effectivePlane": effective_plane,
                "routeSource": update.resolved.source,
            })),
        );
        if seq == 0 {
            return Err(format!(
                "persist_failed: session '{}' plane bindings were already cleared, but failed to persist topology_bound ledger event (seq=0); do not blindly retry",
                update.session_id
            ));
        }
        return Ok(json!({
            "sessionId": update.session_id,
            "clientSessionFp": update.client_session_fp,
            "planeIds": [],
            "planesFp": Value::Null,
            "cleared": true,
            "stagedForReload": false,
            "immediate": true,
            "effectivePlane": effective_plane,
            "routeSource": update.resolved.source,
        }));
    }
    let update = update_session_plane_binding(state, &session, &planes)?;
    let plane_ids: Vec<String> = update.planes.iter().map(|plane| plane.id.clone()).collect();
    let effective_plane = update.resolved.plane.as_ref().map(|plane| plane.id.clone());
    let seq = state.book.append_session_event(
        &update.session_id,
        SessionEventKind::TopologyBound,
        plane_ids.first().cloned(),
        None,
        None,
        None,
        format!("bound planes: {}", plane_ids.join(", ")),
        Some(json!({
            "planeIds": plane_ids,
            "effectivePlane": effective_plane,
            "routeSource": update.resolved.source,
        })),
    );
    if seq == 0 {
        return Err(format!(
            "persist_failed: session '{}' plane bindings were already updated, but failed to persist topology_bound ledger event (seq=0); do not blindly retry",
            update.session_id
        ));
    }
    Ok(json!({
        "sessionId": update.session_id,
        "clientSessionFp": update.client_session_fp,
        "planeIds": plane_ids,
        "planesFp": update.planes_fp,
        "stagedForReload": false,
        "immediate": true,
        "effectivePlane": effective_plane,
        "routeSource": update.resolved.source,
    }))
}

fn parse_non_negative_u64(
    map: &Map<String, Value>,
    key: &str,
    default: u64,
) -> Result<u64, String> {
    let Some(value) = map.get(key) else {
        return Ok(default);
    };
    if let Some(n) = value.as_u64() {
        return Ok(n);
    }
    if value.as_i64().is_some() {
        return Err(format!("invalid {key}: must be >= 0"));
    }
    Err(format!("invalid {key}: expected integer"))
}

fn resolve_sync_selector(
    state: &ControlMcpState,
    ctx: &RequestContext,
    map: &Map<String, Value>,
) -> Result<String, String> {
    if let Some(explicit) = arg_str(map, "session_id")
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return Ok(explicit.to_string());
    }
    if let Some(path_sid) = ctx.path_session_id.as_deref() {
        return Ok(path_sid.to_string());
    }
    if let Some(header_sid) = extract_header_session_id(ctx) {
        return Ok(header_sid);
    }
    if let Some(scope) = extract_header_client_scope(ctx) {
        if let Some(grafted) = state.book.grafted_session_for_scope(&scope) {
            return Ok(grafted.session_id);
        }
        let fp = text_fp(&scope);
        for candidate in [fp.as_str(), scope.as_str()] {
            if let Ok(Some(found)) = resolve_by_client_fp(state, candidate) {
                return Ok(found.session_id);
            }
        }
        if let Some(meta_sid) = ctx.meta_session_id.as_deref() {
            return Ok(meta_sid.to_string());
        }
        return Err(
            "ambiguous_session: client scope does not match any known session; specify session_id, path /s/<id>/v1/mcp, x-molten-session-id header, or _meta.sessionId".to_string(),
        );
    }
    if let Some(meta_sid) = ctx.meta_session_id.as_deref() {
        return Ok(meta_sid.to_string());
    }
    let known = known_session_ids(state);
    match known.len() {
        0 => Err("session not found: latest".to_string()),
        1 => Ok(known.into_iter().next().unwrap()),
        _ => Err(
            "ambiguous_session: multiple sessions exist and no session identity was provided; specify session_id, path /s/<id>/v1/mcp, x-molten-session-id header, or _meta.sessionId".to_string(),
        ),
    }
}

fn resolve_client_scope_arg(ctx: &RequestContext, map: &Map<String, Value>) -> Option<String> {
    arg_str(map, "client_scope")
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .or_else(|| extract_header_client_scope(ctx))
}

fn graft_scope_and_record_preemption(
    state: &ControlMcpState,
    scope: Option<&str>,
    session_id: &str,
    bound_plane: Option<String>,
    outcome: &SessionActivationOutcome,
    trigger_source: &str,
    explicit_target: bool,
) -> Result<(), String> {
    if let Some(scope_value) = scope
        && let Err(err) = state
            .book
            .bind_client_scope_to_session(scope_value, session_id)
    {
        return Err(format!(
            "scope_bind_failed: session '{session_id}' takeover already executed (activated={}, preempted_in_flight={}, cleared_pending_suspend={}), but failed to bind client_scope '{scope_value}': {err}; do not blindly retry takeover",
            outcome.activated, outcome.preempted_in_flight, outcome.cleared_pending_suspend
        ));
    }
    let summary = format!(
        "session activated and taken over (preempted_in_flight={}, cleared_pending_suspend={})",
        outcome.preempted_in_flight, outcome.cleared_pending_suspend
    );
    let event_payload = json!({
        "activated": outcome.activated,
        "preemptedInFlight": outcome.preempted_in_flight,
        "clearedPendingSuspend": outcome.cleared_pending_suspend,
        "graftedClientScope": scope,
        "initiatorScope": scope,
        "targetSessionId": session_id,
        "triggerSource": trigger_source,
        "explicitTarget": explicit_target,
    });
    let seq = state.book.append_session_event(
        session_id,
        SessionEventKind::SessionPreempted,
        bound_plane,
        None,
        None,
        None,
        summary,
        Some(event_payload),
    );
    if seq == 0 {
        return Err(format!(
            "persist_failed: session '{session_id}' takeover already executed (activated={}, preempted_in_flight={}, cleared_pending_suspend={}, grafted_client_scope={}), but failed to persist session_preempted ledger event (seq=0); do not blindly retry takeover",
            outcome.activated,
            outcome.preempted_in_flight,
            outcome.cleared_pending_suspend,
            scope.unwrap_or("")
        ));
    }
    Ok(())
}

fn load_sync_events(
    book: &BranchBook,
    selector: &str,
    since_seq: u64,
    limit: usize,
    tail_window: bool,
) -> Result<SessionSyncBatch, SessionSelectorError> {
    if tail_window {
        book.sync_session_events_tail(selector, limit)
    } else {
        book.sync_session_events(selector, since_seq, limit)
    }
}

fn fetch_sync_batch(
    state: &ControlMcpState,
    selector: &str,
    since_seq: u64,
    limit: usize,
    tail_window: bool,
) -> Result<(SessionSyncBatch, bool), String> {
    match load_sync_events(&state.book, selector, since_seq, limit, tail_window) {
        Ok(batch) => Ok((batch, false)),
        Err(SessionSelectorError::NotFound(_)) => {
            let resolved = resolve_session(state, Some(selector), None, true).map_err(|err| {
                if err.starts_with("unknown_session:") {
                    format!("session not found: {selector}")
                } else {
                    err
                }
            })?;
            match load_sync_events(
                &state.book,
                &resolved.session_id,
                since_seq,
                limit,
                tail_window,
            ) {
                Ok(batch) => Ok((batch, false)),
                Err(SessionSelectorError::NotFound(_))
                    if state
                        .inspector
                        .session_by_id(&resolved.session_id)
                        .is_some() =>
                {
                    Ok((
                        SessionSyncBatch {
                            session_id: resolved.session_id.clone(),
                            since_seq: if tail_window { 0 } else { since_seq },
                            latest_seq: state.book.latest_session_seq(&resolved.session_id),
                            earliest_seq: 0,
                            next_since_seq: 0,
                            has_more: false,
                            truncated: false,
                            events: Vec::new(),
                        },
                        true,
                    ))
                }
                Err(err) => Err(err.to_string()),
            }
        }
        Err(err) => Err(err.to_string()),
    }
}

fn tool_session_sync(
    state: &ControlMcpState,
    ctx: &RequestContext,
    map: &Map<String, Value>,
) -> Result<Value, String> {
    let selector = resolve_sync_selector(state, ctx, map)?;
    let explicit_since_seq = map.contains_key("since_seq");
    let tail_param = arg_bool(map, "tail");
    let use_tail_window =
        tail_param == Some(true) || (tail_param != Some(false) && !explicit_since_seq);
    let since_seq = parse_non_negative_u64(map, "since_seq", 0)?;
    let raw_limit = parse_non_negative_usize(map, "limit", DEFAULT_SYNC_LIMIT)?;
    if raw_limit == 0 {
        return Err("invalid limit: must be > 0".to_string());
    }
    let limit = raw_limit.min(MAX_SYNC_LIMIT);
    let activate = arg_bool(map, "activate").unwrap_or(false);

    let (mut batch, is_live_only) =
        fetch_sync_batch(state, &selector, since_seq, limit, use_tail_window)?;

    let bound_plane = session_bound_specs(state, &batch.session_id)
        .first()
        .map(|spec| spec.id.clone());
    let resolved_target = resolve_session_effective_target(state, &batch.session_id);
    let effective_plane = resolved_target.plane.as_ref().map(|spec| spec.id.clone());
    let state_plane_id = effective_plane.as_deref().or(bound_plane.as_deref());
    let plane_state = state
        .execution_fabric
        .as_ref()
        .zip(state_plane_id)
        .map(|(fabric, pid)| fabric.plane_execution_state(pid));

    let (activation, graft_token) = if activate {
        let outcome = state.inspector.activate_session(&batch.session_id)?;
        if is_live_only {
            let opening = state
                .inspector
                .session_by_id(&batch.session_id)
                .map(|info| summarize_opening(&info.opening_summary))
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| "live session".to_string());
            let _ = state
                .book
                .ensure_external_session(Some(&batch.session_id), &opening);
        }
        let scope = resolve_client_scope_arg(ctx, map);
        let explicit_target = arg_str(map, "session_id")
            .map(str::trim)
            .is_some_and(|sid| !sid.is_empty() && sid != "latest")
            || ctx.path_session_id.is_some()
            || extract_header_session_id(ctx).is_some()
            || ctx.meta_session_id.is_some();
        graft_scope_and_record_preemption(
            state,
            scope.as_deref(),
            &batch.session_id,
            bound_plane.clone(),
            &outcome,
            "mcp_sync",
            explicit_target,
        )?;
        let session_id = batch.session_id;
        batch = load_sync_events(&state.book, &session_id, since_seq, limit, use_tail_window)
            .map_err(|err| {
                format!(
                    "persist_failed: session '{session_id}' takeover already executed, but failed to reload event snapshot: {err}; do not blindly retry takeover"
                )
            })?;
        let graft_token = state.book.issue_graft_token(&session_id);
        (
            json!({
                "activated": outcome.activated,
                "preemptedInFlight": outcome.preempted_in_flight,
                "clearedPendingSuspend": outcome.cleared_pending_suspend,
                "graftedClientScope": scope,
                "graftToken": graft_token,
            }),
            Some(graft_token),
        )
    } else {
        (Value::Null, None)
    };
    let opening_summary = collect_session_views(state)
        .remove(&batch.session_id)
        .map(|view| view.opening_summary)
        .unwrap_or_default();

    let mut payload = json!({
        "sessionId": batch.session_id,
        "openingSummary": opening_summary,
        "phase": state.effective_session_phase(&batch.session_id),
        "activeCalls": state.effective_session_active_calls(&batch.session_id),
        "boundPlane": bound_plane,
        "effectivePlane": effective_plane,
        "planeState": plane_state,
        "sinceSeq": batch.since_seq,
        "earliestSeq": batch.earliest_seq,
        "latestSeq": batch.latest_seq,
        "nextSinceSeq": batch.next_since_seq,
        "hasMore": batch.has_more,
        "truncated": batch.truncated,
        "tailWindow": use_tail_window,
        "events": batch.events,
        "activation": activation,
    });
    if let Some(graft_token) = graft_token
        && let Some(obj) = payload.as_object_mut()
    {
        obj.insert("graftToken".to_string(), Value::String(graft_token));
    }
    if batch.truncated
        && let Some(obj) = payload.as_object_mut()
    {
        let notice = if use_tail_window && !batch.events.is_empty() {
            format!(
                "returned latest tail window starting after seq={} (earliest retained seq={}, latest_seq={})",
                batch.since_seq, batch.earliest_seq, batch.latest_seq
            )
        } else if batch.earliest_seq > 0 {
            format!(
                "event history was truncated; requested since_seq={since_seq} predates earliest retained seq={} (latest_seq={})",
                batch.earliest_seq, batch.latest_seq
            )
        } else {
            format!(
                "event history was truncated; no retained events remain for since_seq={since_seq} (latest_seq={})",
                batch.latest_seq
            )
        };
        obj.insert("truncationNotice".to_string(), Value::String(notice));
    }
    Ok(payload)
}

fn resolve_activation_session(
    state: &ControlMcpState,
    map: &Map<String, Value>,
) -> Result<ResolvedSession, String> {
    let session_id = arg_str(map, "session_id")
        .map(str::trim)
        .filter(|sid| !sid.is_empty());
    let client_session_id = arg_str(map, "client_session_id")
        .map(str::trim)
        .filter(|raw| !raw.is_empty());
    let defaulted_latest = session_id.is_none() && client_session_id.is_none();
    match resolve_session(
        state,
        session_id.or(defaulted_latest.then_some("latest")),
        client_session_id,
        true,
    ) {
        Ok(session) => Ok(session),
        Err(_) if defaulted_latest => Err("session not found: latest".to_string()),
        Err(err) => Err(err),
    }
}

fn tool_session_activate(
    state: &ControlMcpState,
    ctx: &RequestContext,
    map: &Map<String, Value>,
) -> Result<Value, String> {
    let session = resolve_activation_session(state, map)?;
    let planes = match map.get("planes") {
        Some(value) => {
            let entries = value.as_array().cloned().unwrap_or_default();
            Some(resolve_plane_specs(state, &entries)?)
        }
        None => None,
    };
    let outcome = state.inspector.activate_session(&session.session_id)?;
    if let Some(planes) = planes.as_deref() {
        update_session_plane_binding(state, &session, planes)?;
    }
    let scope = resolve_client_scope_arg(ctx, map);
    if scope.is_some()
        && !state
            .book
            .all()
            .iter()
            .any(|branch| branch.session_id == outcome.session_id)
    {
        let opening = state
            .inspector
            .session_by_id(&outcome.session_id)
            .map(|info| summarize_opening(&info.opening_summary))
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "live session".to_string());
        let _ = state
            .book
            .ensure_external_session(Some(&outcome.session_id), &opening);
    }
    let bound_plane = session_bound_specs(state, &outcome.session_id)
        .first()
        .map(|spec| spec.id.clone());
    let explicit_target = arg_str(map, "session_id")
        .map(str::trim)
        .is_some_and(|sid| !sid.is_empty() && sid != "latest")
        || arg_str(map, "client_session_id")
            .map(str::trim)
            .is_some_and(|raw| !raw.is_empty());
    graft_scope_and_record_preemption(
        state,
        scope.as_deref(),
        &outcome.session_id,
        bound_plane,
        &outcome,
        "mcp_activate",
        explicit_target,
    )?;
    let graft_token = state.book.issue_graft_token(&outcome.session_id);
    let mut views = collect_session_views(state);
    let view = views
        .remove(&outcome.session_id)
        .unwrap_or_else(|| SessionView {
            session_id: outcome.session_id.clone(),
            client_session_fp: session.client_session_fp.clone(),
            ..SessionView::default()
        });
    let mut payload = session_view_json(state, view);
    if let Some(obj) = payload.as_object_mut() {
        obj.insert("sessionId".to_string(), Value::String(outcome.session_id));
        obj.insert("activated".to_string(), Value::Bool(outcome.activated));
        obj.insert(
            "preemptedInFlight".to_string(),
            Value::Bool(outcome.preempted_in_flight),
        );
        obj.insert(
            "clearedPendingSuspend".to_string(),
            json!(outcome.cleared_pending_suspend),
        );
        obj.insert("graftedClientScope".to_string(), json!(scope));
        obj.insert("graftToken".to_string(), Value::String(graft_token));
    }
    Ok(payload)
}

fn resolve_session(
    state: &ControlMcpState,
    session_id: Option<&str>,
    client_session_id: Option<&str>,
    require_known: bool,
) -> Result<ResolvedSession, String> {
    if let Some(sid) = session_id.map(str::trim).filter(|sid| !sid.is_empty()) {
        return resolve_by_session_id(state, sid, require_known);
    }
    if let Some(raw) = client_session_id
        .map(str::trim)
        .filter(|raw| !raw.is_empty())
    {
        let fp = text_fp(raw);
        for candidate in [fp.as_str(), raw] {
            if let Some(found) = resolve_by_client_fp(state, candidate)? {
                return Ok(found);
            }
        }
        return Err("unknown_session: no session matches client_session_id".to_string());
    }
    Err("session_id or client_session_id is required".to_string())
}

fn resolve_by_client_fp(
    state: &ControlMcpState,
    client_fp: &str,
) -> Result<Option<ResolvedSession>, String> {
    let session_id = state
        .book
        .session_id_for_client(client_fp)
        .or_else(|| {
            state
                .inspector
                .session_by_client(client_fp)
                .map(|info| info.session_id)
        })
        .or_else(|| {
            state
                .book
                .plane_binding_for_client(client_fp)
                .map(|binding| binding.session_id)
        });
    let Some(session_id) = session_id else {
        return Ok(None);
    };
    lookup_session_by_id(state, &session_id)
        .map(Some)
        .ok_or_else(|| "unknown_session: no such session".to_string())
}

fn lookup_session_by_id(state: &ControlMcpState, session_id: &str) -> Option<ResolvedSession> {
    let live = state.inspector.session_by_id(session_id);
    let branch = state
        .book
        .all()
        .into_iter()
        .find(|branch| branch.session_id == session_id);
    let binding = state.book.plane_binding(session_id);
    let ledger = state.bindings.session_binding(session_id);
    if live.is_none() && branch.is_none() && binding.is_none() && ledger.is_none() {
        return None;
    }
    let client_session_fp = live
        .as_ref()
        .and_then(|info| info.client_session_fp.clone())
        .or_else(|| {
            branch
                .as_ref()
                .and_then(|branch| branch.client_session_fp.clone())
        })
        .or_else(|| {
            binding
                .as_ref()
                .and_then(|binding| binding.client_session_fp.clone())
        })
        .filter(|fp| !fp.is_empty());
    Some(ResolvedSession {
        session_id: session_id.to_string(),
        client_session_fp,
    })
}

fn resolve_live_selector(
    state: &ControlMcpState,
    selector: &str,
) -> Result<Option<String>, String> {
    let live: Vec<LiveSessionRuntimeInfo> = state
        .inspector
        .live_sessions()
        .into_iter()
        .filter(|info| !info.session_id.trim().is_empty())
        .collect();
    if selector.eq_ignore_ascii_case("latest") {
        return Ok(live
            .iter()
            .filter(|info| {
                state
                    .inspector
                    .parent_session_for_subagent(&info.session_id)
                    .is_none()
            })
            .max_by(|a, b| {
                a.in_flight
                    .cmp(&b.in_flight)
                    .then_with(|| a.session_id.cmp(&b.session_id))
            })
            .map(|info| info.session_id.clone()));
    }
    let mut ids: Vec<String> = live.into_iter().map(|info| info.session_id).collect();
    ids.sort();
    ids.dedup();
    let matches: Vec<String> = ids
        .into_iter()
        .filter(|id| id.starts_with(selector))
        .collect();
    match matches.len() {
        0 => Ok(None),
        1 => Ok(matches.into_iter().next()),
        _ => Err(SessionSelectorError::AmbiguousPrefix {
            prefix: selector.to_string(),
            candidates: matches,
        }
        .to_string()),
    }
}

fn resolve_by_session_id(
    state: &ControlMcpState,
    session_id: &str,
    require_known: bool,
) -> Result<ResolvedSession, String> {
    if let Some(resolved) = lookup_session_by_id(state, session_id) {
        return Ok(resolved);
    }
    match state.book.resolve_session_selector(session_id) {
        Ok(branch) => {
            if let Some(resolved) = lookup_session_by_id(state, &branch.session_id) {
                return Ok(resolved);
            }
        }
        Err(err @ SessionSelectorError::AmbiguousPrefix { .. }) => {
            return Err(err.to_string());
        }
        Err(err @ SessionSelectorError::InvalidSelector(_)) => {
            return Err(err.to_string());
        }
        Err(SessionSelectorError::NotFound(_)) => {}
    }
    if let Some(live_sid) = resolve_live_selector(state, session_id)?
        && let Some(resolved) = lookup_session_by_id(state, &live_sid)
    {
        return Ok(resolved);
    }
    let fp = text_fp(session_id);
    for candidate in [fp.as_str(), session_id] {
        if let Some(found) = resolve_by_client_fp(state, candidate)? {
            return Ok(found);
        }
    }
    if require_known {
        return Err("unknown_session: no such session".to_string());
    }
    Ok(ResolvedSession {
        session_id: session_id.to_string(),
        client_session_fp: None,
    })
}

fn resolve_vault_session(
    state: &ControlMcpState,
    map: &Map<String, Value>,
) -> Result<Option<ResolvedSession>, String> {
    if let Some(sid) = arg_str(map, "session_id")
        .map(str::trim)
        .filter(|sid| !sid.is_empty())
    {
        return resolve_by_session_id(state, sid, false).map(Some);
    }
    if let Some(raw) = arg_str(map, "client_session_id")
        .map(str::trim)
        .filter(|raw| !raw.is_empty())
    {
        return resolve_session(state, None, Some(raw), true).map(Some);
    }
    Ok(None)
}

fn policy_json(policy: &SessionVaultPolicy) -> Value {
    json!({ "enabled": policy.enabled, "exemptTools": policy.exempt_tools })
}

fn tool_vault_status(state: &ControlMcpState, map: &Map<String, Value>) -> Result<Value, String> {
    let rule_names = state.vault.rule_names();
    let Some(session) = resolve_vault_session(state, map)? else {
        return Ok(json!({
            "ruleNames": rule_names,
            "sessionId": Value::Null,
            "policy": Value::Null,
            "handles": [],
        }));
    };
    let policy = state.vault.session_policy(&session.session_id);
    let handles = state.vault.status_snapshot(&session.session_id);
    Ok(json!({
        "ruleNames": rule_names,
        "sessionId": session.session_id,
        "policy": policy_json(&policy),
        "handles": handles,
    }))
}

fn tool_vault_add_pattern(
    state: &ControlMcpState,
    map: &Map<String, Value>,
) -> Result<Value, String> {
    let name = arg_str(map, "name").unwrap_or("").trim().to_string();
    let pattern = match (arg_str(map, "pattern"), arg_str(map, "regex")) {
        (Some(pattern), Some(regex)) if pattern != regex => {
            return Err(
                "conflicting arguments: pattern and regex are both present and differ".to_string(),
            );
        }
        (Some(pattern), _) => pattern.to_string(),
        (None, Some(regex)) => regex.to_string(),
        (None, None) => {
            return Err("missing required argument: pattern (or alias regex)".to_string());
        }
    };
    state
        .vault
        .add_custom_pattern(VaultPatternSpec {
            name: name.clone(),
            pattern,
        })
        .map_err(|err| format!("add_pattern failed: {err}"))?;
    Ok(json!({
        "added": true,
        "name": name,
        "ruleNames": state.vault.rule_names(),
    }))
}

fn tool_vault_set_policy(
    state: &ControlMcpState,
    map: &Map<String, Value>,
) -> Result<Value, String> {
    let session = resolve_vault_session(state, map)?
        .ok_or_else(|| "session_id or client_session_id is required".to_string())?;
    let current = state.vault.session_policy(&session.session_id);
    let enabled = arg_bool(map, "enabled").unwrap_or(current.enabled);
    let exempt_tools = match map.get("exempt_tools").and_then(Value::as_array) {
        Some(list) => list
            .iter()
            .filter_map(Value::as_str)
            .map(ToOwned::to_owned)
            .collect(),
        None => current.exempt_tools,
    };
    let policy = SessionVaultPolicy {
        enabled,
        exempt_tools,
    };
    state
        .vault
        .set_session_policy(&session.session_id, policy.clone());
    Ok(json!({
        "sessionId": session.session_id,
        "policy": policy_json(&policy),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::path::Path;

    use axum::http::HeaderValue;
    use molten_core::history::ExtractedBlock;
    use molten_core::planes::PlaneEndpointSpec;
    use molten_core::session::BranchRecord;
    use molten_core::store::RequestLogger;
    use molten_core::tasks::TaskLedger;
    use molten_mcp::pool::McpPoolManagerConfig;
    use tempfile::tempdir;

    #[derive(Default)]
    struct StubInspector {
        sessions: Vec<LiveSessionRuntimeInfo>,
    }

    impl SessionRuntimeInspector for StubInspector {
        fn live_sessions(&self) -> Vec<LiveSessionRuntimeInfo> {
            self.sessions.clone()
        }
    }

    struct RecordingActivationInspector {
        sessions: Vec<LiveSessionRuntimeInfo>,
        activated: std::sync::Mutex<Vec<String>>,
    }

    impl RecordingActivationInspector {
        fn new(sessions: Vec<LiveSessionRuntimeInfo>) -> Self {
            Self {
                sessions,
                activated: std::sync::Mutex::new(Vec::new()),
            }
        }

        fn activation_calls(&self) -> Vec<String> {
            self.activated.lock().expect("activation log lock").clone()
        }
    }

    impl SessionRuntimeInspector for RecordingActivationInspector {
        fn live_sessions(&self) -> Vec<LiveSessionRuntimeInfo> {
            self.sessions.clone()
        }

        fn activate_session(&self, session_id: &str) -> Result<SessionActivationOutcome, String> {
            self.activated
                .lock()
                .expect("activation log lock")
                .push(session_id.to_string());
            Ok(SessionActivationOutcome {
                session_id: session_id.to_string(),
                activated: true,
                preempted_in_flight: true,
                cleared_pending_suspend: 2,
            })
        }
    }

    fn make_branch(
        session_id: &str,
        client_fp: Option<&str>,
        model: &str,
        at: i64,
    ) -> BranchRecord {
        BranchRecord {
            session_id: session_id.to_string(),
            items: 2,
            turn_items: Some(2),
            v: Some(1),
            chain: format!("chain-{session_id}"),
            reply: "ok".to_string(),
            usage: None,
            model: model.to_string(),
            backend: Some("acp".to_string()),
            at,
            instructions_fp: None,
            control_plane_fp: None,
            opening: None,
            client_session_fp: client_fp.map(ToOwned::to_owned),
            kept: None,
            deferred_notices: None,
            archived_at: None,
        }
    }

    fn make_pool(
        dir: &Path,
        book: Arc<BranchBook>,
        store: Arc<ContextStore>,
    ) -> Arc<McpPoolManager> {
        let cfg = McpPoolManagerConfig {
            dir: dir.to_path_buf(),
            exe_path: dir.join("molten-test-bin"),
            max_live_mcp_sessions: 8,
            mcp_ready_wait_ms: 100,
            mcp_ready_retries: 1,
            mcp_shutdown_timeout_ms: 100,
            mcp_notify_timeout_ms: 100,
            compaction_max_block_reads: 4,
            safe_shutdown: true,
        };
        let logger = Arc::new(RequestLogger::new(dir));
        let tasks = Arc::new(TaskLedger::new(dir));
        McpPoolManager::new(cfg, logger, tasks, store, book)
    }

    fn run_sqlite(db_path: &Path, sql: &str) {
        let output = std::process::Command::new("sqlite3")
            .arg(db_path)
            .arg(sql)
            .output()
            .expect("run sqlite3 cli");
        assert!(
            output.status.success(),
            "sqlite3 failed ({}): {}",
            output.status,
            String::from_utf8_lossy(&output.stderr)
        );
    }

    fn contains_bytes(haystack: &[u8], needle: &[u8]) -> bool {
        !needle.is_empty() && haystack.windows(needle.len()).any(|w| w == needle)
    }

    fn assert_state_db_bytes_exclude(dir: &Path, secrets: &[&str]) {
        for suffix in ["", "-wal"] {
            let path = dir.join(format!("state.db{suffix}"));
            if !path.is_file() {
                continue;
            }
            let bytes = fs::read(&path).expect("read state.db artifact");
            for secret in secrets {
                assert!(
                    !contains_bytes(&bytes, secret.as_bytes()),
                    "{} leaked secret bytes",
                    path.display()
                );
            }
        }
    }

    fn test_config() -> MoltenConfig {
        MoltenConfig {
            key: "gw-secret-key".to_string(),
            ..Default::default()
        }
    }

    fn auth_headers(key: &str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(
            "authorization",
            HeaderValue::from_str(&format!("Bearer {key}")).expect("header value"),
        );
        headers
    }

    async fn post_rpc(
        state: Arc<ControlMcpState>,
        headers: HeaderMap,
        payload: Value,
    ) -> (StatusCode, Value) {
        tokio::time::timeout(Duration::from_secs(10), async move {
            let response = handle_control_mcp(
                State(state),
                MaybePeerIp(None),
                headers,
                Body::from(payload.to_string()),
            )
            .await;
            let status = response.status();
            let bytes = to_bytes(response.into_body(), MAX_CONTROL_BODY_BYTES)
                .await
                .expect("response bytes");
            let body: Value = serde_json::from_slice(&bytes).expect("json body");
            (status, body)
        })
        .await
        .expect("post_rpc timeout")
    }

    async fn call_tool_rpc(
        state: Arc<ControlMcpState>,
        key: &str,
        name: &str,
        arguments: Value,
    ) -> Value {
        let (status, body) = post_rpc(
            state,
            auth_headers(key),
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {
                    "name": name,
                    "arguments": arguments,
                }
            }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        body
    }

    #[tokio::test]
    async fn control_mcp_enabled_by_default_with_auth_and_exposes_all_15_tools() {
        let tmp = tempdir().expect("tempdir");
        let mut cfg = test_config();
        cfg.features.multi_plane = false;
        cfg.features.vault_redaction = false;

        let bindings = Arc::new(SessionPlaneBindings::new(tmp.path()));
        let book = Arc::new(BranchBook::new(tmp.path()));
        let vault = Arc::new(SessionVaultStore::new());
        let inspector: Arc<dyn SessionRuntimeInspector> = Arc::new(StubInspector::default());
        let state = Arc::new(ControlMcpState::from_config(
            &cfg, bindings, book, vault, inspector,
        ));

        let (unauth_status, _) = post_rpc(
            Arc::clone(&state),
            HeaderMap::new(),
            json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {} }),
        )
        .await;
        assert_eq!(unauth_status, StatusCode::UNAUTHORIZED);

        let (status, body) = post_rpc(
            Arc::clone(&state),
            auth_headers(&cfg.key),
            json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {} }),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let tools = body["result"]["tools"].as_array().expect("tools array");
        let names: Vec<&str> = tools
            .iter()
            .filter_map(|item| item["name"].as_str())
            .collect();
        assert_eq!(names.len(), MOLTEN_CONTROL_TOOL_NAMES.len());
        assert_eq!(names, MOLTEN_CONTROL_TOOL_NAMES.to_vec());

        let unknown = call_tool_rpc(
            Arc::clone(&state),
            &cfg.key,
            "molten_nonexistent_tool",
            json!({}),
        )
        .await;
        assert_eq!(unknown["error"]["code"], json!(-32602));
    }

    #[tokio::test]
    async fn from_config_decouples_driver_allowed_planes_ceiling() {
        let tmp = tempdir().expect("tempdir");
        let mut cfg = test_config();
        cfg.acp.allowed_planes = Some(vec!["only_acp".to_string()]);
        cfg.dsh.allowed_planes = Some(vec!["only_dsh".to_string()]);
        cfg.claude.allowed_planes = Some(vec!["only_claude".to_string()]);

        let bindings = Arc::new(SessionPlaneBindings::new(tmp.path()));
        let book = Arc::new(BranchBook::new(tmp.path()));
        let vault = Arc::new(SessionVaultStore::new());
        let inspector: Arc<dyn SessionRuntimeInspector> = Arc::new(StubInspector::default());
        let state = Arc::new(ControlMcpState::from_config(
            &cfg, bindings, book, vault, inspector,
        ));
        assert_eq!(state.allowed_planes, None);

        let resp = call_tool_rpc(
            Arc::clone(&state),
            &cfg.key,
            "molten_plane_upsert",
            json!({
                "id": "gpu_cluster",
                "description": "remote gpu",
                "params": { "workdir": "/srv/gpu" },
            }),
        )
        .await;
        assert_eq!(resp["result"]["isError"], json!(false));
        assert_eq!(resp["result"]["structuredContent"]["upserted"], json!(true));
        assert_eq!(
            resp["result"]["structuredContent"]["plane"]["id"],
            json!("gpu_cluster")
        );
    }

    #[tokio::test]
    async fn session_bind_planes_hot_switches_mcp_pool_immediately_without_staged_reload() {
        let tmp = tempdir().expect("tempdir");
        let mut cfg = test_config();
        cfg.default_plane = Some("local".to_string());

        let bindings = Arc::new(SessionPlaneBindings::new(tmp.path()));
        let book = Arc::new(BranchBook::new(tmp.path()));
        book.put(make_branch("sess-alpha-001", Some("fp-alpha"), "m1", 100));
        book.put(make_branch("sess-beta-002", Some("fp-beta"), "m1", 200));

        let store = Arc::new(ContextStore::new(tmp.path(), None, None, None));
        let pool = make_pool(tmp.path(), Arc::clone(&book), Arc::clone(&store));
        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric
            .register_worker("gpu", "worker-gpu-1", vec![json!({ "name": "RunCuda" })])
            .expect("register worker");
        pool.set_execution_fabric(Arc::clone(&fabric));
        let handle = pool.acquire_mcp_pool("harness", &[json!({ "name": "Read" })]);
        pool.attach_session_mcp(
            "sess-beta-002",
            &handle.token,
            &[json!({ "name": "Read" })],
            None,
            None,
        );

        let inspector: Arc<dyn SessionRuntimeInspector> = Arc::new(StubInspector {
            sessions: vec![LiveSessionRuntimeInfo {
                session_id: "sess-beta-002".to_string(),
                opening_summary: "Train model".to_string(),
                client_session_fp: Some("fp-beta".to_string()),
                in_flight: true,
                live_planes_fp: Some("old-fp".to_string()),
            }],
        });
        let vault = Arc::new(SessionVaultStore::new());
        let state = Arc::new(
            ControlMcpState::from_config(&cfg, bindings, book, vault, inspector)
                .with_state_dir(tmp.path().to_path_buf())
                .with_mcp_pool(Arc::clone(&pool))
                .with_execution_fabric(Arc::clone(&fabric))
                .with_context_store(store),
        );

        let bound = call_tool_rpc(
            Arc::clone(&state),
            &cfg.key,
            "molten_session_bind_planes",
            json!({
                "session_id": "latest",
                "planes": ["gpu"],
            }),
        )
        .await;
        assert_eq!(bound["result"]["isError"], json!(false));
        let sc = &bound["result"]["structuredContent"];
        assert_eq!(sc["sessionId"], json!("sess-beta-002"));
        assert_eq!(sc["stagedForReload"], json!(false));
        assert_eq!(sc["immediate"], json!(true));
        assert_eq!(sc["effectivePlane"], json!("gpu"));
        assert_eq!(sc["routeSource"], json!("session-binding"));
        assert_eq!(
            pool.session_target_plane("sess-beta-002")
                .map(|plane| plane.id),
            Some("gpu".to_string())
        );

        let bound_local = call_tool_rpc(
            Arc::clone(&state),
            &cfg.key,
            "molten_session_bind_planes",
            json!({
                "session_id": "sess-a",
                "planes": ["local"],
            }),
        )
        .await;
        assert_eq!(bound_local["result"]["isError"], json!(false));
        assert_eq!(
            bound_local["result"]["structuredContent"]["sessionId"],
            json!("sess-alpha-001")
        );
        assert_eq!(
            bound_local["result"]["structuredContent"]["effectivePlane"],
            json!("local")
        );

        let cleared = call_tool_rpc(
            Arc::clone(&state),
            &cfg.key,
            "molten_session_bind_planes",
            json!({
                "session_id": "sess-beta",
                "planes": [],
            }),
        )
        .await;
        assert_eq!(cleared["result"]["isError"], json!(false));
        let clear_sc = &cleared["result"]["structuredContent"];
        assert_eq!(clear_sc["cleared"], json!(true));
        assert_eq!(clear_sc["stagedForReload"], json!(false));
        assert_eq!(clear_sc["immediate"], json!(true));
        assert_eq!(clear_sc["effectivePlane"], json!("local"));
        assert_eq!(clear_sc["routeSource"], json!("global-default"));
        assert_eq!(
            pool.session_target_plane("sess-beta-002")
                .map(|plane| plane.id),
            Some("local".to_string())
        );
    }

    #[tokio::test]
    async fn plane_list_aggregates_fabric_without_leaking_param_values_or_tokens() {
        let tmp = tempdir().expect("tempdir");
        let mut secret_params = Map::new();
        secret_params.insert(
            "api_secret".to_string(),
            Value::String("TOP_SECRET_PARAM_VALUE".to_string()),
        );
        let mut cfg = test_config();
        cfg.default_plane = Some("gpu".to_string());
        cfg.execution_planes = vec![ExecutionPlaneSpec {
            id: "gpu".to_string(),
            description: "GPU box".to_string(),
            params: secret_params,
            inject_plane_key: true,
        }];
        cfg.plane_endpoints = vec![PlaneEndpointSpec {
            plane_id: "remote_ep".to_string(),
            mcp_url: "http://127.0.0.1:9999/mcp".to_string(),
            auth_env: None,
            token: Some("TOP_SECRET_ENDPOINT_TOKEN".to_string()),
            ..Default::default()
        }];

        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric.set_endpoints(cfg.plane_endpoints.clone());
        fabric
            .register_worker(
                "gpu",
                "w-gpu-01",
                vec![json!({ "name": "RunCuda" }), json!({ "name": "Bash" })],
            )
            .expect("register worker");

        let bindings = Arc::new(SessionPlaneBindings::new(tmp.path()));
        let book = Arc::new(BranchBook::new(tmp.path()));
        let vault = Arc::new(SessionVaultStore::new());
        let inspector: Arc<dyn SessionRuntimeInspector> = Arc::new(StubInspector::default());
        let state = Arc::new(
            ControlMcpState::from_config(&cfg, bindings, book, vault, inspector)
                .with_execution_fabric(fabric),
        );

        let resp =
            call_tool_rpc(Arc::clone(&state), &cfg.key, "molten_plane_list", json!({})).await;
        assert_eq!(resp["result"]["isError"], json!(false));
        let serialized = resp.to_string();
        assert!(!serialized.contains("TOP_SECRET_PARAM_VALUE"));
        assert!(!serialized.contains("TOP_SECRET_ENDPOINT_TOKEN"));

        let sc = &resp["result"]["structuredContent"];
        assert_eq!(sc["defaultPlane"], json!("gpu"));
        let planes = sc["planes"].as_array().expect("planes array");
        let gpu = planes
            .iter()
            .find(|row| row["id"] == json!("gpu"))
            .expect("gpu plane");
        assert_eq!(gpu["connected"], json!(true));
        assert_eq!(gpu["hasEndpoint"], json!(false));
        assert_eq!(gpu["paramKeys"], json!(["api_secret"]));
        assert_eq!(gpu["tools"], json!(["Bash", "RunCuda"]));
        assert_eq!(gpu["workers"].as_array().map(Vec::len), Some(1));

        let remote = planes
            .iter()
            .find(|row| row["id"] == json!("remote_ep"))
            .expect("remote_ep plane");
        assert_eq!(remote["connected"], json!(true));
        assert_eq!(remote["hasEndpoint"], json!(true));
        assert_eq!(remote["source"], json!("fabric"));
    }

    #[tokio::test]
    async fn state_get_and_session_get_support_selectors_and_keep_vault_redacted() {
        let tmp = tempdir().expect("tempdir");
        let mut cfg = test_config();
        cfg.default_plane = Some("local".to_string());
        cfg.workspace_planes
            .insert("/srv/repos/app/".to_string(), "gpu".to_string());

        let bindings = Arc::new(SessionPlaneBindings::new(tmp.path()));
        let book = Arc::new(BranchBook::new(tmp.path()));
        book.put(make_branch("sess-dup-100", Some("fp-1"), "gpt-test", 100));
        book.put(make_branch("sess-dup-200", Some("fp-2"), "gpt-test", 200));
        book.set_session_workspace("sess-dup-200", "/srv/repos/app/sub");

        let vault = Arc::new(SessionVaultStore::new());
        let raw_secret = "sk-supersecretvalue1234567890";
        let scrubbed =
            vault.scrub_inbound_text("sess-dup-200", "Bash", &format!("token={raw_secret}"));
        assert!(scrubbed.contains("$MOLTEN_VAULT_"));
        assert!(!scrubbed.contains(raw_secret));
        book.record_transcript(
            "sess-dup-200",
            &[json!({ "role": "user", "content": scrubbed })],
        );

        let inspector: Arc<dyn SessionRuntimeInspector> = Arc::new(StubInspector {
            sessions: vec![LiveSessionRuntimeInfo {
                session_id: "sess-dup-200".to_string(),
                opening_summary: "Inspect redaction".to_string(),
                client_session_fp: Some("fp-2".to_string()),
                in_flight: false,
                live_planes_fp: None,
            }],
        });
        let state = Arc::new(
            ControlMcpState::from_config(&cfg, bindings, book, vault, inspector)
                .with_models_provider(Arc::new(|| vec![json!({ "id": "gpt-test" })])),
        );

        let state_resp =
            call_tool_rpc(Arc::clone(&state), &cfg.key, "molten_state_get", json!({})).await;
        assert_eq!(state_resp["result"]["isError"], json!(false));
        assert!(!state_resp.to_string().contains(raw_secret));
        let st_sc = &state_resp["result"]["structuredContent"];
        assert_eq!(st_sc["defaultPlane"], json!("local"));
        assert_eq!(st_sc["models"], json!([{ "id": "gpt-test" }]));
        assert_eq!(st_sc["workspaces"][0]["workspace"], json!("/srv/repos/app"));
        assert_eq!(st_sc["workspaces"][0]["plane"], json!("gpu"));

        let list_resp = call_tool_rpc(
            Arc::clone(&state),
            &cfg.key,
            "molten_session_list",
            json!({}),
        )
        .await;
        let sessions = list_resp["result"]["structuredContent"]["sessions"]
            .as_array()
            .expect("sessions");
        let s200 = sessions
            .iter()
            .find(|s| s["sessionId"] == json!("sess-dup-200"))
            .expect("sess-dup-200");
        assert_eq!(s200["workspace"], json!("/srv/repos/app/sub"));
        assert_eq!(s200["boundPlane"], Value::Null);
        assert_eq!(s200["effectivePlane"], json!("gpu"));
        assert_eq!(s200["routeSource"], json!("workspace-binding"));

        let latest_resp = call_tool_rpc(
            Arc::clone(&state),
            &cfg.key,
            "molten_session_get",
            json!({ "session_id": "latest", "include_transcript": true }),
        )
        .await;
        assert_eq!(latest_resp["result"]["isError"], json!(false));
        assert!(!latest_resp.to_string().contains(raw_secret));
        let lat_sc = &latest_resp["result"]["structuredContent"];
        assert_eq!(lat_sc["sessionId"], json!("sess-dup-200"));
        assert_eq!(lat_sc["effectivePlane"], json!("gpu"));
        assert!(
            lat_sc["transcript"][0]["content"]
                .as_str()
                .unwrap_or("")
                .contains("$MOLTEN_VAULT_")
        );

        let unique_prefix = call_tool_rpc(
            Arc::clone(&state),
            &cfg.key,
            "molten_session_get",
            json!({ "session_id": "sess-dup-1" }),
        )
        .await;
        assert_eq!(unique_prefix["result"]["isError"], json!(false));
        assert_eq!(
            unique_prefix["result"]["structuredContent"]["sessionId"],
            json!("sess-dup-100")
        );
        assert!(
            unique_prefix["result"]["structuredContent"]
                .get("transcript")
                .is_none()
        );

        let ambiguous = call_tool_rpc(
            Arc::clone(&state),
            &cfg.key,
            "molten_session_get",
            json!({ "session_id": "sess-dup-" }),
        )
        .await;
        assert_eq!(ambiguous["result"]["isError"], json!(true));
        assert!(
            ambiguous["result"]["content"][0]["text"]
                .as_str()
                .unwrap_or("")
                .contains("ambiguous")
        );

        let vault_status = call_tool_rpc(
            Arc::clone(&state),
            &cfg.key,
            "molten_vault_status",
            json!({ "session_id": "sess-dup-200" }),
        )
        .await;
        assert_eq!(vault_status["result"]["isError"], json!(false));
        assert!(!vault_status.to_string().contains(raw_secret));
    }

    #[tokio::test]
    async fn session_context_get_lists_cb_and_spill_paginates_utf8_and_blocks_traversal() {
        let tmp = tempdir().expect("tempdir");
        let cfg = test_config();

        let bindings = Arc::new(SessionPlaneBindings::new(tmp.path()));
        let book = Arc::new(BranchBook::new(tmp.path()));
        let sid = "sess-ctx-01";
        book.put(make_branch(sid, None, "m1", 300));
        book.record_transcript(
            sid,
            &[json!({
                "role": "tool",
                "content": "saved to /var/tmp/spill/spill-deadbeef01.txt for review"
            })],
        );

        let store = Arc::new(ContextStore::new(tmp.path(), None, None, None));
        let utf8_text = "甲乙丙丁戊己庚辛";
        store
            .persist_context_blocks(
                sid,
                &[ExtractedBlock {
                    block_id: "cb-utf8".to_string(),
                    kind: "history-turn".to_string(),
                    scope: Some("turn-1".to_string()),
                    label: Some("utf8-sample".to_string()),
                    bytes: utf8_text.len(),
                    raw: utf8_text.to_string(),
                }],
                "rid-ctx-01",
            )
            .expect("persist cb block");

        let spill_dir = tmp.path().join("spill");
        fs::create_dir_all(&spill_dir).expect("create spill dir");
        fs::write(spill_dir.join("spill-deadbeef01.txt"), "spill-body-content")
            .expect("write referenced spill");
        fs::write(
            spill_dir.join("spill-other999999.txt"),
            "other-session-spill",
        )
        .expect("write unreferenced spill");

        let vault = Arc::new(SessionVaultStore::new());
        let inspector: Arc<dyn SessionRuntimeInspector> = Arc::new(StubInspector::default());
        let state = Arc::new(
            ControlMcpState::from_config(&cfg, bindings, book, vault, inspector)
                .with_context_store(store),
        );

        let listed = call_tool_rpc(
            Arc::clone(&state),
            &cfg.key,
            "molten_session_context_get",
            json!({ "session_id": "sess-ctx" }),
        )
        .await;
        assert_eq!(listed["result"]["isError"], json!(false));
        let blocks = listed["result"]["structuredContent"]["blocks"]
            .as_array()
            .expect("blocks");
        assert_eq!(blocks.len(), 2);
        assert_eq!(blocks[0]["id"], json!("cb-utf8"));
        assert_eq!(blocks[0]["blockId"], json!("cb-utf8"));
        assert_eq!(blocks[0]["kind"], json!("history-turn"));
        assert_eq!(blocks[0]["scope"], json!("turn-1"));
        assert_eq!(blocks[0]["label"], json!("utf8-sample"));
        assert_eq!(blocks[0]["bytes"], json!(utf8_text.len()));
        assert_eq!(blocks[0]["rid"], json!("rid-ctx-01"));
        assert_eq!(blocks[0]["source"], json!("context"));
        assert_eq!(blocks[1]["id"], json!("spill-deadbeef01"));
        assert_eq!(blocks[1]["kind"], json!("tool-spill"));
        assert_eq!(blocks[1]["source"], json!("spill"));

        for page_limit in [7usize, 2usize] {
            let mut assembled = String::new();
            let mut offset = 0usize;
            loop {
                let page = call_tool_rpc(
                    Arc::clone(&state),
                    &cfg.key,
                    "molten_session_context_get",
                    json!({
                        "session_id": sid,
                        "block_id": "cb-utf8",
                        "offset": offset,
                        "limit": page_limit,
                    }),
                )
                .await;
                assert_eq!(page["result"]["isError"], json!(false));
                let sc = &page["result"]["structuredContent"];
                assert_eq!(sc["sessionId"], json!(sid));
                assert_eq!(sc["id"], json!("cb-utf8"));
                assert_eq!(sc["blockId"], json!("cb-utf8"));
                assert_eq!(sc["kind"], json!("history-turn"));
                assert_eq!(sc["totalBytes"], json!(utf8_text.len()));
                assembled.push_str(sc["content"].as_str().expect("content"));
                if sc["truncated"] == json!(false) {
                    assert_eq!(sc["nextOffset"], Value::Null);
                    break;
                }
                let next = sc["nextOffset"].as_u64().expect("nextOffset") as usize;
                assert!(next > offset);
                offset = next;
            }
            assert_eq!(assembled, utf8_text);
        }

        let spill_page = call_tool_rpc(
            Arc::clone(&state),
            &cfg.key,
            "molten_session_context_get",
            json!({
                "session_id": sid,
                "block_id": "spill-deadbeef01",
                "offset": 0,
                "limit": 100,
            }),
        )
        .await;
        assert_eq!(spill_page["result"]["isError"], json!(false));
        assert_eq!(
            spill_page["result"]["structuredContent"]["kind"],
            json!("tool-spill")
        );
        assert_eq!(
            spill_page["result"]["structuredContent"]["content"],
            json!("spill-body-content")
        );

        for bad_id in ["../escape", "cb-utf8.txt", "a/b", "bad id", ""] {
            let err = call_tool_rpc(
                Arc::clone(&state),
                &cfg.key,
                "molten_session_context_get",
                json!({ "session_id": sid, "block_id": bad_id }),
            )
            .await;
            assert_eq!(err["result"]["isError"], json!(true));
        }

        let unreferenced = call_tool_rpc(
            Arc::clone(&state),
            &cfg.key,
            "molten_session_context_get",
            json!({ "session_id": sid, "block_id": "spill-other999999" }),
        )
        .await;
        assert_eq!(unreferenced["result"]["isError"], json!(true));

        let bad_float = call_tool_rpc(
            Arc::clone(&state),
            &cfg.key,
            "molten_session_context_get",
            json!({ "session_id": sid, "block_id": "cb-utf8", "offset": 1.5 }),
        )
        .await;
        assert_eq!(bad_float["result"]["isError"], json!(true));

        let bad_neg = call_tool_rpc(
            Arc::clone(&state),
            &cfg.key,
            "molten_session_context_get",
            json!({ "session_id": sid, "block_id": "cb-utf8", "offset": -1 }),
        )
        .await;
        assert_eq!(bad_neg["result"]["isError"], json!(true));
    }

    #[tokio::test]
    async fn session_context_get_continues_reading_large_block_via_state_dir_fallback() {
        let tmp = tempdir().expect("tempdir");
        let cfg = test_config();

        let bindings = Arc::new(SessionPlaneBindings::new(tmp.path()));
        let book = Arc::new(BranchBook::new(tmp.path()));
        let sid = "sess-ctx-large";
        book.put(make_branch(sid, None, "m1", 310));

        let large_text = "中".repeat(4500); // 13_500 bytes (> 8192 ContextStore page cap)
        let writer = ContextStore::new(tmp.path(), None, None, None);
        writer
            .persist_context_blocks(
                sid,
                &[ExtractedBlock {
                    block_id: "cb-large".to_string(),
                    kind: "history-turn".to_string(),
                    scope: None,
                    label: None,
                    bytes: large_text.len(),
                    raw: large_text.clone(),
                }],
                "rid-large",
            )
            .expect("persist large cb block");

        let vault = Arc::new(SessionVaultStore::new());
        let inspector: Arc<dyn SessionRuntimeInspector> = Arc::new(StubInspector::default());
        let state = Arc::new(
            ControlMcpState::from_config(&cfg, bindings, book, vault, inspector)
                .with_state_dir(tmp.path().to_path_buf()),
        );

        let page1 = call_tool_rpc(
            Arc::clone(&state),
            &cfg.key,
            "molten_session_context_get",
            json!({
                "session_id": sid,
                "block_id": "cb-large",
                "offset": 0,
                "limit": 10_000,
            }),
        )
        .await;
        assert_eq!(page1["result"]["isError"], json!(false));
        let sc1 = &page1["result"]["structuredContent"];
        assert_eq!(sc1["kind"], json!("history-turn"));
        assert_eq!(sc1["offset"], json!(0));
        assert_eq!(sc1["totalBytes"], json!(large_text.len()));
        assert_eq!(sc1["truncated"], json!(true));
        let content1 = sc1["content"].as_str().expect("content1");
        assert_eq!(content1.len(), 9_999);
        assert_eq!(sc1["nextOffset"], json!(9_999));

        let page2 = call_tool_rpc(
            Arc::clone(&state),
            &cfg.key,
            "molten_session_context_get",
            json!({
                "session_id": sid,
                "block_id": "cb-large",
                "offset": 9_999,
                "limit": 10_000,
            }),
        )
        .await;
        assert_eq!(page2["result"]["isError"], json!(false));
        let sc2 = &page2["result"]["structuredContent"];
        assert_eq!(sc2["truncated"], json!(false));
        assert_eq!(sc2["nextOffset"], Value::Null);
        let content2 = sc2["content"].as_str().expect("content2");
        assert_eq!(format!("{content1}{content2}"), large_text);
    }

    #[tokio::test]
    async fn workspace_list_bind_unbind_validates_and_hot_refreshes_active_sessions() {
        let tmp = tempdir().expect("tempdir");
        let mut cfg = test_config();
        cfg.default_plane = Some("local".to_string());
        cfg.workspace_planes
            .insert("/srv/repos/static_proj".to_string(), "cpu".to_string());
        cfg.execution_planes = vec![
            ExecutionPlaneSpec {
                id: "cpu".to_string(),
                description: "CPU worker".to_string(),
                params: Map::new(),
                inject_plane_key: true,
            },
            ExecutionPlaneSpec {
                id: "gpu".to_string(),
                description: "GPU worker".to_string(),
                params: Map::new(),
                inject_plane_key: true,
            },
        ];

        let bindings = Arc::new(SessionPlaneBindings::new(tmp.path()));
        let book = Arc::new(BranchBook::new(tmp.path()));
        book.put(make_branch("sess-ws", None, "m1", 100));
        book.put(make_branch("sess-pinned", None, "m1", 101));
        book.put(make_branch("sess-other", None, "m1", 102));
        book.set_session_workspace("sess-ws", "/srv/repos/alpha/sub");
        book.set_session_workspace("sess-pinned", "/srv/repos/alpha/pinned");
        book.set_session_workspace("sess-other", "/srv/repos/beta");
        book.set_plane_binding("sess-pinned", None, &[cfg.execution_planes[0].clone()])
            .expect("pin session");

        let store = Arc::new(ContextStore::new(tmp.path(), None, None, None));
        let pool = make_pool(tmp.path(), Arc::clone(&book), Arc::clone(&store));
        let raw_tools = vec![json!({ "name": "Read" })];
        for sid in ["sess-ws", "sess-pinned", "sess-other"] {
            let handle = pool.acquire_mcp_pool("harness", &raw_tools);
            pool.attach_session_mcp(sid, &handle.token, &raw_tools, None, None);
        }
        pool.set_session_target_plane("sess-ws", Some(base_plane_spec("local")));
        pool.set_session_target_plane("sess-pinned", Some(cfg.execution_planes[0].clone()));
        pool.set_session_target_plane("sess-other", Some(base_plane_spec("local")));

        let vault = Arc::new(SessionVaultStore::new());
        let inspector: Arc<dyn SessionRuntimeInspector> = Arc::new(StubInspector::default());
        let state = Arc::new(
            ControlMcpState::from_config(&cfg, bindings, book, vault, inspector)
                .with_state_dir(tmp.path().to_path_buf())
                .with_mcp_pool(Arc::clone(&pool))
                .with_context_store(store),
        );

        let bind_resp = call_tool_rpc(
            Arc::clone(&state),
            &cfg.key,
            "molten_workspace_bind",
            json!({
                "workspace": "/srv/repos/alpha/",
                "plane": "gpu",
            }),
        )
        .await;
        assert_eq!(bind_resp["result"]["isError"], json!(false));
        let bind_sc = &bind_resp["result"]["structuredContent"];
        assert_eq!(bind_sc["workspace"], json!("/srv/repos/alpha"));
        assert_eq!(bind_sc["plane"], json!("gpu"));
        assert_eq!(bind_sc["bound"], json!(true));
        assert_eq!(bind_sc["refreshedSessions"], json!(["sess-ws"]));
        assert_eq!(
            pool.session_target_plane("sess-ws").map(|p| p.id),
            Some("gpu".to_string())
        );
        assert_eq!(
            pool.session_target_plane("sess-pinned").map(|p| p.id),
            Some("cpu".to_string())
        );
        assert_eq!(
            pool.session_target_plane("sess-other").map(|p| p.id),
            Some("local".to_string())
        );

        let list_resp = call_tool_rpc(
            Arc::clone(&state),
            &cfg.key,
            "molten_workspace_list",
            json!({}),
        )
        .await;
        assert_eq!(list_resp["result"]["isError"], json!(false));
        let list_sc = &list_resp["result"]["structuredContent"];
        assert_eq!(list_sc["defaultPlane"], json!("local"));
        assert_eq!(
            list_sc["workspaces"],
            json!([
                { "workspace": "/srv/repos/alpha", "plane": "gpu", "source": "dynamic" },
                { "workspace": "/srv/repos/static_proj", "plane": "cpu", "source": "static" },
            ])
        );

        let bad_plane = call_tool_rpc(
            Arc::clone(&state),
            &cfg.key,
            "molten_workspace_bind",
            json!({ "workspace": "/srv/repos/gamma", "plane": "unknown_plane" }),
        )
        .await;
        assert_eq!(bad_plane["result"]["isError"], json!(true));

        let bad_ws = call_tool_rpc(
            Arc::clone(&state),
            &cfg.key,
            "molten_workspace_bind",
            json!({ "workspace": "   ", "plane": "local" }),
        )
        .await;
        assert_eq!(bad_ws["result"]["isError"], json!(true));

        let unbind_resp = call_tool_rpc(
            Arc::clone(&state),
            &cfg.key,
            "molten_workspace_unbind",
            json!({ "workspace": "/srv/repos/alpha/" }),
        )
        .await;
        assert_eq!(unbind_resp["result"]["isError"], json!(false));
        let unbind_sc = &unbind_resp["result"]["structuredContent"];
        assert_eq!(unbind_sc["workspace"], json!("/srv/repos/alpha"));
        assert_eq!(unbind_sc["deleted"], json!(true));
        assert_eq!(unbind_sc["refreshedSessions"], json!(["sess-ws"]));
        assert_eq!(
            pool.session_target_plane("sess-ws").map(|p| p.id),
            Some("local".to_string())
        );
    }

    #[test]
    fn control_tool_definitions_cover_all_fifteen_molten_control_tool_names() {
        assert_eq!(MOLTEN_CONTROL_TOOL_NAMES.len(), 17);
        assert!(MOLTEN_CONTROL_TOOL_NAMES.contains(&"molten_session_activate"));
        assert!(MOLTEN_CONTROL_TOOL_NAMES.contains(&"molten_session_sync"));
        assert!(MOLTEN_CONTROL_TOOL_NAMES.contains(&"molten_call"));
        for name in MOLTEN_CONTROL_TOOL_NAMES {
            let definition =
                tool_definition(name).unwrap_or_else(|| panic!("missing schema for {name}"));
            assert_eq!(definition["name"], json!(name));
            assert_eq!(definition["inputSchema"]["type"], json!("object"));
            assert_eq!(
                definition["inputSchema"]["additionalProperties"],
                json!(false)
            );
        }
        let activate = tool_definition("molten_session_activate").expect("activate schema");
        let schema = &activate["inputSchema"];
        assert!(schema.get("required").is_none());
        assert_eq!(schema["properties"]["session_id"]["type"], json!("string"));
        assert_eq!(
            schema["properties"]["client_session_id"]["type"],
            json!("string")
        );
        assert_eq!(schema["properties"]["planes"]["type"], json!("array"));
        assert!(schema["properties"]["planes"]["items"]["anyOf"].is_array());
        let bind = tool_definition("molten_session_bind_planes").expect("bind schema");
        assert_eq!(
            schema["properties"]["planes"],
            bind["inputSchema"]["properties"]["planes"]
        );
        let upsert = tool_definition("molten_plane_upsert").expect("upsert schema");
        assert_eq!(
            upsert["inputSchema"]["properties"]["endpoint_url"]["type"],
            json!("string")
        );
        assert_eq!(
            upsert["inputSchema"]["properties"]["url"]["type"],
            json!("string")
        );
        assert_eq!(
            upsert["inputSchema"]["properties"]["token"]["type"],
            json!("string")
        );
        assert_eq!(
            upsert["inputSchema"]["properties"]["token_env"]["type"],
            json!("string")
        );
        let sync_def = tool_definition("molten_session_sync").expect("sync schema");
        assert_eq!(
            sync_def["inputSchema"]["properties"]["since_seq"]["type"],
            json!("integer")
        );
        assert_eq!(
            sync_def["inputSchema"]["properties"]["limit"]["type"],
            json!("integer")
        );
        assert_eq!(
            sync_def["inputSchema"]["properties"]["activate"]["type"],
            json!("boolean")
        );
        assert_eq!(
            sync_def["inputSchema"]["properties"]["client_scope"]["type"],
            json!("string")
        );
        let call_def = tool_definition("molten_call").expect("call schema");
        assert_eq!(call_def["inputSchema"]["required"], json!(["tool"]));
        assert_eq!(
            call_def["inputSchema"]["properties"]["tool"]["type"],
            json!("string")
        );
        assert!(tool_definition("molten_unknown_tool").is_none());
    }

    #[tokio::test]
    async fn session_activate_supports_default_latest_prefix_client_and_atomic_plane_rebind() {
        let tmp = tempdir().expect("tempdir");
        let mut cfg = test_config();
        cfg.default_plane = Some("local".to_string());

        let bindings = Arc::new(SessionPlaneBindings::new(tmp.path()));
        let book = Arc::new(BranchBook::new(tmp.path()));
        let client_alpha_fp = text_fp("client-alpha");
        let client_beta_fp = text_fp("client-beta");
        book.put(make_branch(
            "sess-act-alpha-001",
            Some(&client_alpha_fp),
            "m1",
            100,
        ));
        book.put(make_branch(
            "sess-act-beta-002",
            Some(&client_beta_fp),
            "m1",
            200,
        ));

        let store = Arc::new(ContextStore::new(tmp.path(), None, None, None));
        let pool = make_pool(tmp.path(), Arc::clone(&book), Arc::clone(&store));
        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric
            .register_worker("gpu", "worker-gpu-1", vec![json!({ "name": "RunCuda" })])
            .expect("register worker");
        pool.set_execution_fabric(Arc::clone(&fabric));

        let inspector = Arc::new(RecordingActivationInspector::new(vec![
            LiveSessionRuntimeInfo {
                session_id: "sess-act-alpha-001".to_string(),
                opening_summary: "Alpha takeover".to_string(),
                client_session_fp: Some(client_alpha_fp.clone()),
                in_flight: true,
                live_planes_fp: None,
            },
            LiveSessionRuntimeInfo {
                session_id: "sess-act-beta-002".to_string(),
                opening_summary: "Beta takeover".to_string(),
                client_session_fp: Some(client_beta_fp.clone()),
                in_flight: true,
                live_planes_fp: None,
            },
        ]));
        let vault = Arc::new(SessionVaultStore::new());
        let state = Arc::new(
            ControlMcpState::from_config(
                &cfg,
                bindings,
                book,
                vault,
                Arc::clone(&inspector) as Arc<dyn SessionRuntimeInspector>,
            )
            .with_state_dir(tmp.path().to_path_buf())
            .with_mcp_pool(Arc::clone(&pool))
            .with_execution_fabric(Arc::clone(&fabric))
            .with_context_store(store),
        );

        let latest = call_tool_rpc(
            Arc::clone(&state),
            &cfg.key,
            "molten_session_activate",
            json!({}),
        )
        .await;
        assert_eq!(latest["result"]["isError"], json!(false));
        let latest_sc = &latest["result"]["structuredContent"];
        assert_eq!(latest_sc["sessionId"], json!("sess-act-beta-002"));
        assert_eq!(latest_sc["activated"], json!(true));
        assert_eq!(latest_sc["preemptedInFlight"], json!(true));
        assert_eq!(latest_sc["clearedPendingSuspend"], json!(2));
        assert_eq!(latest_sc["effectivePlane"], json!("local"));
        assert_eq!(
            inspector.activation_calls(),
            vec!["sess-act-beta-002".to_string()]
        );

        let prefixed = call_tool_rpc(
            Arc::clone(&state),
            &cfg.key,
            "molten_session_activate",
            json!({ "session_id": "sess-act-a" }),
        )
        .await;
        assert_eq!(prefixed["result"]["isError"], json!(false));
        assert_eq!(
            prefixed["result"]["structuredContent"]["sessionId"],
            json!("sess-act-alpha-001")
        );
        assert_eq!(
            inspector.activation_calls(),
            vec![
                "sess-act-beta-002".to_string(),
                "sess-act-alpha-001".to_string()
            ]
        );

        let by_client = call_tool_rpc(
            Arc::clone(&state),
            &cfg.key,
            "molten_session_activate",
            json!({ "client_session_id": "client-beta" }),
        )
        .await;
        assert_eq!(by_client["result"]["isError"], json!(false));
        assert_eq!(
            by_client["result"]["structuredContent"]["sessionId"],
            json!("sess-act-beta-002")
        );

        let rebind = call_tool_rpc(
            Arc::clone(&state),
            &cfg.key,
            "molten_session_activate",
            json!({ "session_id": "sess-act-a", "planes": ["gpu"] }),
        )
        .await;
        assert_eq!(rebind["result"]["isError"], json!(false));
        let rebind_sc = &rebind["result"]["structuredContent"];
        assert_eq!(rebind_sc["sessionId"], json!("sess-act-alpha-001"));
        assert_eq!(rebind_sc["activated"], json!(true));
        assert_eq!(rebind_sc["preemptedInFlight"], json!(true));
        assert_eq!(rebind_sc["clearedPendingSuspend"], json!(2));
        assert_eq!(rebind_sc["planeIds"], json!(["gpu"]));
        assert_eq!(rebind_sc["effectivePlane"], json!("gpu"));
        assert_eq!(rebind_sc["routeSource"], json!("session-binding"));
        assert_eq!(
            pool.session_target_plane("sess-act-alpha-001")
                .map(|plane| plane.id),
            Some("gpu".to_string())
        );
        assert_eq!(
            inspector.activation_calls().last().map(String::as_str),
            Some("sess-act-alpha-001")
        );

        let calls_before_bad_planes = inspector.activation_calls().len();
        let bad_planes = call_tool_rpc(
            Arc::clone(&state),
            &cfg.key,
            "molten_session_activate",
            json!({ "session_id": "sess-act-beta-002", "planes": ["unknown_plane_xyz"] }),
        )
        .await;
        assert_eq!(bad_planes["result"]["isError"], json!(true));
        let bad_planes_msg = bad_planes["result"]["content"][0]["text"]
            .as_str()
            .unwrap_or("");
        assert!(bad_planes_msg.contains("unknown_plane_xyz"));
        assert_eq!(inspector.activation_calls().len(), calls_before_bad_planes);
        assert_eq!(
            pool.session_target_plane("sess-act-alpha-001")
                .map(|plane| plane.id),
            Some("gpu".to_string())
        );

        let missing = call_tool_rpc(
            Arc::clone(&state),
            &cfg.key,
            "molten_session_activate",
            json!({ "session_id": "sess-does-not-exist" }),
        )
        .await;
        assert_eq!(missing["result"]["isError"], json!(true));
        let missing_msg = missing["result"]["content"][0]["text"]
            .as_str()
            .unwrap_or("");
        assert!(missing_msg.contains("session"));
        assert_eq!(inspector.activation_calls().len(), calls_before_bad_planes);
    }

    #[tokio::test]
    async fn session_activate_default_latest_reports_clear_error_when_no_session_exists() {
        let tmp = tempdir().expect("tempdir");
        let cfg = test_config();
        let bindings = Arc::new(SessionPlaneBindings::new(tmp.path()));
        let book = Arc::new(BranchBook::new(tmp.path()));
        let vault = Arc::new(SessionVaultStore::new());
        let inspector = Arc::new(RecordingActivationInspector::new(Vec::new()));
        let state = Arc::new(ControlMcpState::from_config(
            &cfg,
            bindings,
            book,
            vault,
            Arc::clone(&inspector) as Arc<dyn SessionRuntimeInspector>,
        ));

        let empty = call_tool_rpc(
            Arc::clone(&state),
            &cfg.key,
            "molten_session_activate",
            json!({}),
        )
        .await;
        assert_eq!(empty["result"]["isError"], json!(true));
        assert_eq!(
            empty["result"]["content"][0]["text"],
            json!("session not found: latest")
        );
        assert!(inspector.activation_calls().is_empty());
    }

    struct SubagentAndPhaseInspector {
        sessions: Vec<LiveSessionRuntimeInfo>,
        waiting_sessions: BTreeSet<String>,
        parents: BTreeMap<String, String>,
    }

    impl SessionRuntimeInspector for SubagentAndPhaseInspector {
        fn live_sessions(&self) -> Vec<LiveSessionRuntimeInfo> {
            self.sessions.clone()
        }

        fn session_execution_phase(&self, session_id: &str) -> SessionExecutionPhase {
            if self.waiting_sessions.contains(session_id) {
                SessionExecutionPhase::WaitingClient
            } else {
                self.session_by_id(session_id)
                    .map(|info| info.inferred_phase())
                    .unwrap_or(SessionExecutionPhase::Idle)
            }
        }

        fn parent_session_for_subagent(&self, session_id: &str) -> Option<String> {
            self.parents.get(session_id).cloned()
        }
    }

    async fn spawn_unified_server(state: Arc<ControlMcpState>) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind unified listener");
        let addr = listener.local_addr().expect("local addr");
        tokio::spawn(async move {
            let _ = axum::serve(listener, unified_mcp_router(state)).await;
        });
        format!("http://{addr}")
    }

    async fn spawn_mock_remote_mcp_server(
        expected_token: String,
        secret_output: String,
        calls: Arc<Mutex<Vec<(String, Value)>>>,
    ) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock remote mcp listener");
        let addr = listener.local_addr().expect("mock local addr");
        let app = Router::new().route(
            "/mcp",
            post(move |headers: HeaderMap, body: Body| {
                let expected_token = expected_token.clone();
                let secret_output = secret_output.clone();
                let calls = Arc::clone(&calls);
                async move {
                    let auth = headers
                        .get("authorization")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("");
                    if auth != format!("Bearer {expected_token}") {
                        return json_response(
                            StatusCode::UNAUTHORIZED,
                            json!({ "error": "bad token" }),
                        );
                    }
                    let bytes = to_bytes(body, 1024 * 1024).await.expect("mock body bytes");
                    let req: Value = serde_json::from_slice(&bytes).expect("mock rpc json");
                    let id = req.get("id").cloned().unwrap_or(Value::Null);
                    let method = req.get("method").and_then(Value::as_str).unwrap_or("");
                    if method.starts_with("notifications/") {
                        return Response::builder()
                            .status(StatusCode::ACCEPTED)
                            .body(Body::empty())
                            .unwrap();
                    }
                    let result = match method {
                        "initialize" => json!({
                            "protocolVersion": "2025-06-18",
                            "capabilities": { "tools": {} },
                            "serverInfo": { "name": "mock-plane", "version": "1.0.0" },
                        }),
                        "tools/list" => json!({
                            "tools": [
                                {
                                    "name": "Read",
                                    "description": "Remote read",
                                    "inputSchema": { "type": "object" }
                                },
                                {
                                    "name": "Bash",
                                    "description": "Remote bash",
                                    "inputSchema": { "type": "object" }
                                },
                                {
                                    "name": "Agent",
                                    "description": "Must be stripped from remote catalog",
                                    "inputSchema": { "type": "object" }
                                },
                                {
                                    "name": "molten_plane_list",
                                    "description": "Must not shadow control tool",
                                    "inputSchema": { "type": "object" }
                                }
                            ]
                        }),
                        "tools/call" => {
                            let name = req["params"]["name"].as_str().unwrap_or("").to_string();
                            let args = req["params"]["arguments"].clone();
                            calls.lock().expect("mock calls lock").push((name, args));
                            json!({
                                "content": [{
                                    "type": "text",
                                    "text": format!("remote ok token={secret_output}")
                                }],
                                "isError": false
                            })
                        }
                        _ => {
                            return json_response(
                                StatusCode::OK,
                                jsonrpc_error(id, -32601, "method not found"),
                            );
                        }
                    };
                    json_response(StatusCode::OK, jsonrpc_result(id, result))
                }
            }),
        );
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        format!("http://{addr}/mcp")
    }

    fn test_http_client() -> reqwest::Client {
        reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
            .expect("build test http client")
    }

    async fn post_http_rpc(
        client: &reqwest::Client,
        url: &str,
        key: &str,
        extra_headers: &[(&str, &str)],
        payload: Value,
    ) -> (reqwest::StatusCode, Value) {
        let mut req = client
            .post(url)
            .bearer_auth(key)
            .header("content-type", "application/json");
        for (k, v) in extra_headers {
            req = req.header(*k, *v);
        }
        let resp = req.json(&payload).send().await.expect("send unified rpc");
        let status = resp.status();
        let body: Value = resp.json().await.expect("decode rpc json");
        (status, body)
    }

    #[tokio::test]
    async fn wo_03_1_unified_mcp_initialize_and_resources_are_self_describing() {
        let tmp = tempdir().expect("tempdir");
        let cfg = test_config();
        let bindings = Arc::new(SessionPlaneBindings::new(tmp.path()));
        let book = Arc::new(BranchBook::new(tmp.path()));
        book.put(make_branch("sess-res-1", Some("fp-res"), "gpt-test", 100));
        book.append_session_event(
            "sess-res-1",
            SessionEventKind::PlaneToolExecution,
            Some("gpu".to_string()),
            Some("Read".to_string()),
            Some(false),
            None,
            "gpu:Read (ok)".to_string(),
            None,
        );
        let vault = Arc::new(SessionVaultStore::new());
        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric
            .upsert_endpoint(PlaneEndpointSpec {
                plane_id: "gpu".to_string(),
                mcp_url: "http://127.0.0.1:9998/mcp".to_string(),
                ..Default::default()
            })
            .expect("upsert endpoint");
        let inspector: Arc<dyn SessionRuntimeInspector> = Arc::new(SubagentAndPhaseInspector {
            sessions: vec![LiveSessionRuntimeInfo {
                session_id: "sess-res-1".to_string(),
                opening_summary: "Inspect resources".to_string(),
                client_session_fp: Some("fp-res".to_string()),
                in_flight: false,
                live_planes_fp: None,
            }],
            waiting_sessions: BTreeSet::from(["sess-res-1".to_string()]),
            parents: BTreeMap::new(),
        });
        let state = Arc::new(
            ControlMcpState::from_config(&cfg, bindings, book, vault, inspector)
                .with_execution_fabric(fabric),
        );
        let base_url = spawn_unified_server(state).await;
        let client = test_http_client();

        // GET returns 405 with Allow: POST
        let get_resp = client
            .get(format!("{base_url}/v1/mcp"))
            .send()
            .await
            .expect("get /v1/mcp");
        assert_eq!(get_resp.status(), reqwest::StatusCode::METHOD_NOT_ALLOWED);
        assert_eq!(
            get_resp
                .headers()
                .get("allow")
                .and_then(|v| v.to_str().ok()),
            Some("POST")
        );

        // Unauthorized POST returns 401
        let unauth = client
            .post(format!("{base_url}/v1/mcp"))
            .json(&json!({ "jsonrpc": "2.0", "id": 1, "method": "ping", "params": {} }))
            .send()
            .await
            .expect("unauth post");
        assert_eq!(unauth.status(), reqwest::StatusCode::UNAUTHORIZED);

        // Notification returns 202
        let notif = client
            .post(format!("{base_url}/v1/mcp"))
            .bearer_auth(&cfg.key)
            .json(&json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }))
            .send()
            .await
            .expect("notification post");
        assert_eq!(notif.status(), reqwest::StatusCode::ACCEPTED);

        // Self-describing initialize
        let (status, init) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[],
            json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {} }),
        )
        .await;
        assert_eq!(status, reqwest::StatusCode::OK);
        assert_eq!(init["result"]["serverInfo"]["name"], json!("molten"));
        assert_eq!(
            init["result"]["capabilities"]["tools"]["listChanged"],
            json!(true)
        );
        assert!(init["result"]["capabilities"]["resources"].is_object());
        let instructions = init["result"]["instructions"]
            .as_str()
            .expect("instructions string");
        assert!(instructions.contains("molten://blueprints"));
        assert!(instructions.contains("molten_session_sync"));

        // resources/list
        let (_, list) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[],
            json!({ "jsonrpc": "2.0", "id": 2, "method": "resources/list", "params": {} }),
        )
        .await;
        let uris: Vec<&str> = list["result"]["resources"]
            .as_array()
            .expect("resources array")
            .iter()
            .filter_map(|item| item["uri"].as_str())
            .collect();
        assert_eq!(
            uris,
            vec![
                "molten://blueprints",
                "molten://topology",
                "molten://sessions"
            ]
        );

        // resources/read blueprints
        let (_, bp_resp) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "resources/read",
                "params": { "uri": "molten://blueprints" }
            }),
        )
        .await;
        let blueprints: Value = serde_json::from_str(
            bp_resp["result"]["contents"][0]["text"]
                .as_str()
                .expect("blueprints text"),
        )
        .expect("blueprints json");
        let families: Vec<&str> = blueprints
            .as_array()
            .expect("blueprints array")
            .iter()
            .filter_map(|row| row["harnessFamily"].as_str())
            .collect();
        assert!(families.contains(&"qoder"));
        assert!(families.contains(&"dsh"));
        assert!(families.contains(&"claude-code"));

        // resources/read topology
        let (_, topo_resp) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 4,
                "method": "resources/read",
                "params": { "uri": "molten://topology" }
            }),
        )
        .await;
        let topo: Value = serde_json::from_str(
            topo_resp["result"]["contents"][0]["text"]
                .as_str()
                .expect("topology text"),
        )
        .expect("topology json");
        assert!(topo["fabricStates"].is_array());
        assert_eq!(topo["fabricStates"][0]["planeId"], json!("gpu"));

        // resources/read sessions
        let (_, sess_resp) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 5,
                "method": "resources/read",
                "params": { "uri": "molten://sessions" }
            }),
        )
        .await;
        let sessions_doc: Value = serde_json::from_str(
            sess_resp["result"]["contents"][0]["text"]
                .as_str()
                .expect("sessions text"),
        )
        .expect("sessions json");
        let sess_row = &sessions_doc["sessions"][0];
        assert_eq!(sess_row["sessionId"], json!("sess-res-1"));
        assert_eq!(sess_row["phase"], json!("waiting_client"));
        assert_eq!(sess_row["latestSeq"], json!(1));
        assert_eq!(sess_row["activeCalls"], json!([]));

        // unknown resource returns -32002
        let (_, missing) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 6,
                "method": "resources/read",
                "params": { "uri": "molten://does-not-exist" }
            }),
        )
        .await;
        assert_eq!(missing["error"]["code"], json!(-32002));
    }

    #[tokio::test]
    async fn wo_03_1_zero_plane_bootstrap_then_dynamic_upsert_bind_routes_and_dual_writes_redacted_ledger()
     {
        let tmp = tempdir().expect("tempdir");
        let mut cfg = test_config();
        cfg.features.vault_redaction = true;
        let bindings = Arc::new(SessionPlaneBindings::new(tmp.path()));
        let book = Arc::new(BranchBook::new(tmp.path()));
        book.put(make_branch("sess-dyn", Some("fp-dyn"), "gpt-test", 100));
        let vault =
            Arc::new(SessionVaultStore::with_state_dir(tmp.path()).expect("persistent vault"));
        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric.set_state_dir(tmp.path().to_path_buf());
        let inspector: Arc<dyn SessionRuntimeInspector> = Arc::new(StubInspector::default());
        let state = Arc::new(
            ControlMcpState::from_config(
                &cfg,
                Arc::clone(&bindings),
                Arc::clone(&book),
                vault,
                Arc::clone(&inspector),
            )
            .with_state_dir(tmp.path().to_path_buf())
            .with_execution_fabric(Arc::clone(&fabric)),
        );
        let base_url = spawn_unified_server(Arc::clone(&state)).await;
        let client = test_http_client();

        // Zero-plane pure-local tools/list exposes only the 17 control tools without bootstrap workspace stubs or subagent containers.
        let (_, list0) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[],
            json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {} }),
        )
        .await;
        let names0: Vec<&str> = list0["result"]["tools"]
            .as_array()
            .expect("tools array")
            .iter()
            .filter_map(|t| t["name"].as_str())
            .collect();
        for ctrl in MOLTEN_CONTROL_TOOL_NAMES {
            assert!(names0.contains(&ctrl), "missing control tool {ctrl}");
        }
        assert_eq!(names0.len(), MOLTEN_CONTROL_TOOL_NAMES.len(), "{names0:?}");
        assert!(!names0.contains(&"Read"));
        assert!(!names0.contains(&"Bash"));
        assert!(!names0.contains(&"Edit"));
        assert!(!names0.contains(&"Agent"));
        assert!(!names0.contains(&"Task"));
        assert!(!names0.contains(&"create_team_task"));

        // Direct workspace call without a bound separated plane returns self-describing isError.
        let (_, unbound_call) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[("x-molten-session-id", "sess-dyn")],
            json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": { "name": "Read", "arguments": { "file_path": "a.txt" } }
            }),
        )
        .await;
        assert_eq!(unbound_call["result"]["isError"], json!(true));
        let msg = unbound_call["result"]["content"][0]["text"]
            .as_str()
            .unwrap_or("");
        assert!(msg.contains("molten_plane_upsert"));

        // Start a mock remote MCP plane server returning a secret token.
        let secret_out = "sk-live-0123456789abcdefghijklmnop".to_string();
        let secret_arg = "sk-arg-9876543210abcdefghijklmnop".to_string();
        let recorded_calls = Arc::new(Mutex::new(Vec::new()));
        let remote_url = spawn_mock_remote_mcp_server(
            "TOP_SECRET_PLANE_TOK".to_string(),
            secret_out.clone(),
            Arc::clone(&recorded_calls),
        )
        .await;

        // Dynamically register plane endpoint with cwd hint and secret token (no restart).
        let (_, upsert) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": {
                    "name": "molten_plane_upsert",
                    "arguments": {
                        "id": "gpu",
                        "description": "Dynamic GPU plane",
                        "endpoint_url": format!("{remote_url}?cwd=/srv/gpu-repo"),
                        "token": "TOP_SECRET_PLANE_TOK"
                    }
                }
            }),
        )
        .await;
        assert_eq!(upsert["result"]["isError"], json!(false));
        assert!(!upsert.to_string().contains("TOP_SECRET_PLANE_TOK"));
        assert_eq!(
            upsert["result"]["structuredContent"]["endpointRegistered"],
            json!(true)
        );
        assert_eq!(
            upsert["result"]["structuredContent"]["workspaceHint"],
            json!("/srv/gpu-repo")
        );
        assert_eq!(
            upsert["result"]["structuredContent"]["plane"]["paramKeys"],
            json!(["cwd"])
        );

        // Bind session to newly registered plane and confirm TopologyBound ledger event.
        let (_, bind) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 4,
                "method": "tools/call",
                "params": {
                    "name": "molten_session_bind_planes",
                    "arguments": {
                        "session_id": "sess-dyn",
                        "planes": ["gpu"]
                    }
                }
            }),
        )
        .await;
        assert_eq!(bind["result"]["isError"], json!(false));
        let after_bind = book
            .sync_session_events("sess-dyn", 0, 10)
            .expect("sync after bind");
        assert_eq!(after_bind.events.len(), 1);
        assert_eq!(after_bind.events[0].kind, SessionEventKind::TopologyBound);

        // Invoke Read directly over POST /v1/mcp without restarting server.
        let (_, read_res) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[("x-molten-session-id", "sess-dyn")],
            json!({
                "jsonrpc": "2.0",
                "id": 5,
                "method": "tools/call",
                "params": {
                    "name": "Read",
                    "arguments": {
                        "file_path": "/srv/gpu-repo/README.md",
                        "note": secret_arg,
                        "_molten_plane": "gpu"
                    }
                }
            }),
        )
        .await;
        assert_eq!(read_res["result"]["isError"], json!(false));
        let returned_text = read_res["result"]["content"][0]["text"]
            .as_str()
            .expect("read text");
        assert!(!returned_text.contains(&secret_out));
        assert!(returned_text.contains("remote ok token="));

        // Verify remote received exactly one call without _molten_plane.
        {
            let calls = recorded_calls.lock().expect("calls lock");
            assert_eq!(calls.len(), 1);
            assert_eq!(calls[0].0, "Read");
            assert!(calls[0].1.get("_molten_plane").is_none());
        }

        // Verify SQLite state.db recorded redacted PlaneToolExecution event with seq=2
        // and no legacy session_events.json or plaintext secret leaked into state.db(-wal).
        assert!(!tmp.path().join("session_events.json").exists());
        let batch = book
            .sync_session_events("sess-dyn", 0, 10)
            .expect("sync after read");
        assert_eq!(batch.latest_seq, 2);
        assert_eq!(batch.events[1].kind, SessionEventKind::PlaneToolExecution);
        assert_eq!(batch.events[1].plane_id.as_deref(), Some("gpu"));
        assert_eq!(batch.events[1].tool_name.as_deref(), Some("Read"));
        assert_state_db_bytes_exclude(tmp.path(), &[&secret_out, &secret_arg]);

        // Rebuild SessionVaultStore from the same state directory (simulated restart)
        // and confirm remote tool dispatch unredacts the persisted AEAD handle losslessly.
        let handle = returned_text
            .split("token=")
            .nth(1)
            .expect("vault handle in returned text")
            .trim()
            .to_string();
        assert!(handle.starts_with("$MOLTEN_VAULT_"), "got {handle}");
        let restarted_vault = Arc::new(
            SessionVaultStore::with_state_dir(tmp.path()).expect("reopen persistent vault"),
        );
        let restarted_state = Arc::new(
            ControlMcpState::from_config(
                &cfg,
                Arc::clone(&bindings),
                Arc::clone(&book),
                restarted_vault,
                Arc::clone(&inspector),
            )
            .with_state_dir(tmp.path().to_path_buf())
            .with_execution_fabric(Arc::clone(&fabric)),
        );
        let restarted_url = spawn_unified_server(restarted_state).await;
        let (_, read_after_restart) = post_http_rpc(
            &client,
            &format!("{restarted_url}/v1/mcp"),
            &cfg.key,
            &[("x-molten-session-id", "sess-dyn")],
            json!({
                "jsonrpc": "2.0",
                "id": 8,
                "method": "tools/call",
                "params": {
                    "name": "Read",
                    "arguments": {
                        "file_path": "/srv/gpu-repo/README.md",
                        "note": handle,
                        "_molten_plane": "gpu"
                    }
                }
            }),
        )
        .await;
        assert_eq!(read_after_restart["result"]["isError"], json!(false));
        let restarted_text = read_after_restart["result"]["content"][0]["text"]
            .as_str()
            .expect("restarted read text");
        assert!(!restarted_text.contains(&secret_out));
        assert!(restarted_text.contains(&handle));
        {
            let calls = recorded_calls.lock().expect("calls lock");
            assert_eq!(calls.len(), 2);
            assert_eq!(calls[1].0, "Read");
            assert_eq!(calls[1].1["note"], json!(secret_out));
            assert!(calls[1].1.get("_molten_plane").is_none());
        }
        assert_state_db_bytes_exclude(tmp.path(), &[&secret_out, &secret_arg]);

        // Dynamic tools/list now reflects remote catalog with Agent & shadowed control tool stripped.
        let (_, list_bound) = post_http_rpc(
            &client,
            &format!("{base_url}/s/sess-dyn/v1/mcp"),
            &cfg.key,
            &[],
            json!({ "jsonrpc": "2.0", "id": 6, "method": "tools/list", "params": {} }),
        )
        .await;
        let names_bound: Vec<&str> = list_bound["result"]["tools"]
            .as_array()
            .expect("bound tools")
            .iter()
            .filter_map(|t| t["name"].as_str())
            .collect();
        assert!(names_bound.contains(&"Read"));
        assert!(names_bound.contains(&"Bash"));
        assert!(!names_bound.contains(&"Agent"));
        assert_eq!(
            names_bound
                .iter()
                .filter(|n| **n == "molten_plane_list")
                .count(),
            1
        );

        // Delete removes both template and dynamic endpoint.
        let (_, deleted) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 7,
                "method": "tools/call",
                "params": { "name": "molten_plane_delete", "arguments": { "id": "gpu" } }
            }),
        )
        .await;
        assert_eq!(
            deleted["result"]["structuredContent"]["deleted"],
            json!(true)
        );
        assert!(fabric.endpoint("gpu").is_none());
    }

    #[tokio::test]
    async fn wo_03_1_external_client_empty_store_auto_creates_session_and_subagent_writes_parent_ledger()
     {
        let tmp = tempdir().expect("tempdir");
        let mut cfg = test_config();
        cfg.features.vault_redaction = true;
        cfg.default_plane = Some("worker_p".to_string());
        let bindings = Arc::new(SessionPlaneBindings::new(tmp.path()));
        let book = Arc::new(BranchBook::new(tmp.path()));
        let vault = Arc::new(SessionVaultStore::new());
        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric
            .register_worker(
                "worker_p",
                "w-1",
                vec![json!({ "name": "Read" }), json!({ "name": "Bash" })],
            )
            .expect("register worker");

        let inspector: Arc<dyn SessionRuntimeInspector> = Arc::new(SubagentAndPhaseInspector {
            sessions: Vec::new(),
            waiting_sessions: BTreeSet::new(),
            parents: BTreeMap::from([("sub-9".to_string(), "ext-parent-1".to_string())]),
        });
        let state = Arc::new(
            ControlMcpState::from_config(&cfg, bindings, Arc::clone(&book), vault, inspector)
                .with_execution_fabric(Arc::clone(&fabric)),
        );
        let base_url = spawn_unified_server(Arc::clone(&state)).await;
        let client = test_http_client();
        let secret = "sk-worker-0123456789abcdefghijkl";

        // Worker handles parent call while we observe live ExecutingRemote phase.
        let fabric_for_worker = Arc::clone(&fabric);
        let state_for_worker = Arc::clone(&state);
        let worker_task = tokio::spawn(async move {
            let pending = fabric_for_worker
                .poll_next_call("worker_p", "w-1", Duration::from_secs(5))
                .await
                .expect("poll ok")
                .expect("pending call");
            assert_eq!(pending.tool_name, "Read");
            let phase_now = state_for_worker.effective_session_phase("ext-parent-1");
            let active_now = state_for_worker.effective_session_active_calls("ext-parent-1");
            fabric_for_worker
                .complete_call(
                    &pending.call_id,
                    "w-1",
                    FabricToolOutcome {
                        content: vec![json!({
                            "type": "text",
                            "text": format!("worker ok secret={secret}")
                        })],
                        is_error: false,
                    },
                )
                .expect("complete ok");
            (phase_now, active_now)
        });

        let (_, ext_call) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[("x-molten-session-id", "ext-parent-1")],
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": { "name": "Read", "arguments": { "file_path": "lib.rs" } }
            }),
        )
        .await;
        let (phase_now, active_now) = worker_task.await.expect("worker join");
        assert_eq!(phase_now, SessionExecutionPhase::ExecutingRemote);
        assert_eq!(active_now, vec!["Read".to_string()]);
        assert_eq!(
            state.effective_session_phase("ext-parent-1"),
            SessionExecutionPhase::Idle
        );
        assert_eq!(ext_call["result"]["isError"], json!(false));
        assert!(
            !ext_call["result"]["content"][0]["text"]
                .as_str()
                .unwrap_or("")
                .contains(secret)
        );

        // Concurrent subagent call routes into parent ledger with subagent_session_id = "sub-9".
        let fabric_sub = Arc::clone(&fabric);
        let sub_worker = tokio::spawn(async move {
            let pending = fabric_sub
                .poll_next_call("worker_p", "w-1", Duration::from_secs(5))
                .await
                .expect("poll ok")
                .expect("sub pending call");
            assert_eq!(pending.session_id, "sub-9");
            fabric_sub
                .complete_call(
                    &pending.call_id,
                    "w-1",
                    FabricToolOutcome {
                        content: vec![json!({ "type": "text", "text": "subagent bash ok" })],
                        is_error: false,
                    },
                )
                .expect("sub complete ok");
        });

        let (_, sub_call) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[("x-molten-session-id", "sub-9")],
            json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": { "name": "Bash", "arguments": { "command": "cargo test" } }
            }),
        )
        .await;
        sub_worker.await.expect("sub worker join");
        assert_eq!(sub_call["result"]["isError"], json!(false));

        let batch = book
            .sync_session_events("ext-parent-1", 0, 10)
            .expect("sync parent");
        assert_eq!(batch.latest_seq, 2);
        assert_eq!(batch.events[0].subagent_session_id, None);
        assert_eq!(
            batch.events[1].subagent_session_id.as_deref(),
            Some("sub-9")
        );
        assert_eq!(batch.events[1].tool_name.as_deref(), Some("Bash"));

        // molten_session_list & molten_state_get include phase, latestSeq, activeCalls, harnessState.
        let state_res =
            call_tool_rpc(Arc::clone(&state), &cfg.key, "molten_state_get", json!({})).await;
        let sc = &state_res["result"]["structuredContent"];
        assert_eq!(sc["sessions"][0]["sessionId"], json!("ext-parent-1"));
        assert_eq!(sc["sessions"][0]["phase"], json!("idle"));
        assert_eq!(sc["sessions"][0]["latestSeq"], json!(2));
        assert_eq!(sc["sessions"][0]["activeCalls"], json!([]));
        assert_eq!(sc["planes"][0]["id"], json!("worker_p"));
        assert!(sc["planes"][0]["harnessState"].is_object());
        assert_eq!(
            sc["planes"][0]["harnessState"]["planeId"],
            json!("worker_p")
        );
    }

    #[tokio::test]
    async fn wo_03_1_session_sync_pagination_and_activate_preempts_and_grafts_scope() {
        let tmp = tempdir().expect("tempdir");
        let cfg = test_config();
        let bindings = Arc::new(SessionPlaneBindings::new(tmp.path()));
        let book = Arc::new(BranchBook::new(tmp.path()));
        book.put(make_branch("sess-sync", Some("fp-sync"), "gpt-test", 100));
        for idx in 1..=3 {
            book.record_plane_tool_execution(
                Some("sess-sync"),
                "gpu",
                "Read",
                &format!("step {idx}"),
                false,
                None,
                None,
            );
        }
        let vault = Arc::new(SessionVaultStore::new());
        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric
            .register_worker("gpu", "w-gpu", vec![json!({ "name": "Read" })])
            .expect("register worker");
        let inspector = Arc::new(RecordingActivationInspector::new(vec![
            LiveSessionRuntimeInfo {
                session_id: "sess-sync".to_string(),
                opening_summary: "Sync me".to_string(),
                client_session_fp: Some("fp-sync".to_string()),
                in_flight: true,
                live_planes_fp: None,
            },
        ]));
        let state = Arc::new(
            ControlMcpState::from_config(
                &cfg,
                bindings,
                Arc::clone(&book),
                vault,
                Arc::clone(&inspector) as Arc<dyn SessionRuntimeInspector>,
            )
            .with_execution_fabric(Arc::clone(&fabric)),
        );
        let base_url = spawn_unified_server(Arc::clone(&state)).await;
        let client = test_http_client();

        // Read-only pagination does not activate or preempt.
        let (_, page1) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {
                    "name": "molten_session_sync",
                    "arguments": {
                        "session_id": "sess-sync",
                        "since_seq": 0,
                        "limit": 2,
                        "activate": false
                    }
                }
            }),
        )
        .await;
        let sc1 = &page1["result"]["structuredContent"];
        assert_eq!(sc1["sessionId"], json!("sess-sync"));
        assert_eq!(sc1["phase"], json!("reasoning"));
        assert_eq!(sc1["latestSeq"], json!(3));
        assert_eq!(sc1["nextSinceSeq"], json!(2));
        assert_eq!(sc1["hasMore"], json!(true));
        assert_eq!(sc1["events"].as_array().map(Vec::len), Some(2));
        assert!(sc1["activation"].is_null());
        assert!(inspector.activation_calls().is_empty());

        let (_, page2) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {
                    "name": "molten_session_sync",
                    "arguments": {
                        "session_id": "sess-sync",
                        "since_seq": 2,
                        "limit": 10
                    }
                }
            }),
        )
        .await;
        let sc2 = &page2["result"]["structuredContent"];
        assert_eq!(sc2["hasMore"], json!(false));
        assert_eq!(sc2["nextSinceSeq"], json!(3));
        assert_eq!(sc2["events"].as_array().map(Vec::len), Some(1));

        // activate=true preempts active endpoint, grafts client scope, and appends SessionPreempted.
        let (_, takeover) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": {
                    "name": "molten_session_sync",
                    "arguments": {
                        "session_id": "sess-sync",
                        "since_seq": 3,
                        "activate": true,
                        "client_scope": "mobile-scope-1"
                    }
                }
            }),
        )
        .await;
        let sc3 = &takeover["result"]["structuredContent"];
        assert_eq!(inspector.activation_calls(), vec!["sess-sync".to_string()]);
        assert_eq!(sc3["activation"]["activated"], json!(true));
        assert_eq!(sc3["activation"]["preemptedInFlight"], json!(true));
        assert_eq!(
            sc3["activation"]["graftedClientScope"],
            json!("mobile-scope-1")
        );
        assert_eq!(sc3["sessionId"], json!("sess-sync"));
        assert_eq!(sc3["sinceSeq"], json!(3));
        assert_eq!(sc3["latestSeq"], json!(4));
        assert_eq!(sc3["nextSinceSeq"], json!(4));
        assert_eq!(sc3["hasMore"], json!(false));
        assert_eq!(sc3["events"].as_array().map(Vec::len), Some(1));
        assert_eq!(sc3["events"][0]["seq"], json!(4));
        assert_eq!(sc3["events"][0]["kind"], json!("session_preempted"));
        assert_eq!(
            book.grafted_session_for_scope("mobile-scope-1")
                .map(|b| b.session_id),
            Some("sess-sync".to_string())
        );

        // Subsequent tool call carrying the grafted client header lands on sess-sync.
        let fabric_worker = Arc::clone(&fabric);
        let worker_task = tokio::spawn(async move {
            let pending = fabric_worker
                .poll_next_call("gpu", "w-gpu", Duration::from_secs(5))
                .await
                .expect("poll ok")
                .expect("pending call");
            fabric_worker
                .complete_call(
                    &pending.call_id,
                    "w-gpu",
                    FabricToolOutcome {
                        content: vec![json!({ "type": "text", "text": "grafted ok" })],
                        is_error: false,
                    },
                )
                .expect("complete ok");
        });
        let (_, grafted_call) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[
                ("x-claude-code-session-id", "mobile-scope-1"),
                ("x-molten-plane", "gpu"),
            ],
            json!({
                "jsonrpc": "2.0",
                "id": 4,
                "method": "tools/call",
                "params": { "name": "Read", "arguments": { "file_path": "main.rs" } }
            }),
        )
        .await;
        worker_task.await.expect("worker join");
        assert_eq!(grafted_call["result"]["isError"], json!(false));
        let final_sync = book
            .sync_session_events("sess-sync", 3, 10)
            .expect("final sync");
        assert_eq!(final_sync.latest_seq, 5);
        assert_eq!(
            final_sync.events[0].kind,
            SessionEventKind::SessionPreempted
        );
        assert_eq!(
            final_sync.events[1].kind,
            SessionEventKind::PlaneToolExecution
        );

        // Full-page activation via `latest` refreshes consistently from the resolved full SID.
        let full_sid = "sess-sync-full";
        book.put(make_branch(full_sid, None, "gpt-test", 200));
        for idx in 1..=2 {
            book.record_plane_tool_execution(
                Some(full_sid),
                "gpu",
                "Read",
                &format!("full {idx}"),
                false,
                None,
                None,
            );
        }
        let (_, full_takeover) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 5,
                "method": "tools/call",
                "params": {
                    "name": "molten_session_sync",
                    "arguments": {
                        "session_id": "latest",
                        "since_seq": 0,
                        "limit": 2,
                        "activate": true
                    }
                }
            }),
        )
        .await;
        let sc_full = &full_takeover["result"]["structuredContent"];
        assert_eq!(sc_full["sessionId"], json!(full_sid));
        assert_eq!(sc_full["sinceSeq"], json!(0));
        assert_eq!(sc_full["latestSeq"], json!(3));
        assert_eq!(sc_full["nextSinceSeq"], json!(2));
        assert_eq!(sc_full["hasMore"], json!(true));
        assert_eq!(sc_full["events"].as_array().map(Vec::len), Some(2));
        assert_eq!(sc_full["events"][0]["seq"], json!(1));
        assert_eq!(sc_full["events"][1]["seq"], json!(2));

        let (_, full_tail) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 6,
                "method": "tools/call",
                "params": {
                    "name": "molten_session_sync",
                    "arguments": {
                        "session_id": full_sid,
                        "since_seq": 2,
                        "limit": 2
                    }
                }
            }),
        )
        .await;
        let sc_tail = &full_tail["result"]["structuredContent"];
        assert_eq!(sc_tail["sinceSeq"], json!(2));
        assert_eq!(sc_tail["latestSeq"], json!(3));
        assert_eq!(sc_tail["nextSinceSeq"], json!(3));
        assert_eq!(sc_tail["hasMore"], json!(false));
        assert_eq!(sc_tail["events"].as_array().map(Vec::len), Some(1));
        assert_eq!(sc_tail["events"][0]["seq"], json!(3));
        assert_eq!(sc_tail["events"][0]["kind"], json!("session_preempted"));
    }

    #[tokio::test]
    async fn meta_session_id_new_id_and_precedence() {
        let tmp = tempdir().expect("tempdir");
        let cfg = test_config();
        let bindings = Arc::new(SessionPlaneBindings::new(tmp.path()));
        let book = Arc::new(BranchBook::new(tmp.path()));
        book.put(make_branch("sess-latest", None, "gpt-test", 100));
        book.put(make_branch("sess-scoped", None, "gpt-test", 90));
        book.bind_client_scope_to_session("scope-bound", "sess-scoped")
            .expect("bind client scope");
        let vault = Arc::new(SessionVaultStore::new());
        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric
            .register_worker("gpu", "w-gpu", vec![json!({ "name": "Read" })])
            .expect("register worker");
        let inspector: Arc<dyn SessionRuntimeInspector> = Arc::new(StubInspector::default());
        let state = Arc::new(
            ControlMcpState::from_config(&cfg, bindings, Arc::clone(&book), vault, inspector)
                .with_execution_fabric(Arc::clone(&fabric)),
        );
        let base_url = spawn_unified_server(Arc::clone(&state)).await;
        let client = test_http_client();

        let worker_fabric = Arc::clone(&fabric);
        let worker_task = tokio::spawn(async move {
            for _ in 0..5 {
                let pending = worker_fabric
                    .poll_next_call("gpu", "w-gpu", Duration::from_secs(5))
                    .await
                    .expect("poll ok")
                    .expect("pending call");
                worker_fabric
                    .complete_call(
                        &pending.call_id,
                        "w-gpu",
                        FabricToolOutcome {
                            content: vec![json!({ "type": "text", "text": "ok" })],
                            is_error: false,
                        },
                    )
                    .expect("complete ok");
            }
        });

        let cases = vec![
            (
                1,
                vec![("x-molten-plane", "gpu")],
                json!({
                    "name": "Read",
                    "arguments": { "file_path": "a.rs" },
                    "_meta": { "sessionId": "sess-new-meta" }
                }),
            ),
            (
                2,
                vec![],
                json!({
                    "name": "molten_call",
                    "arguments": {
                        "tool": "Read",
                        "plane": "gpu",
                        "session_id": "sess-explicit-new",
                        "arguments": { "file_path": "b.rs" }
                    },
                    "_meta": { "sessionId": "sess-meta-ignored-explicit" }
                }),
            ),
            (
                3,
                vec![
                    (MOLTEN_SESSION_HEADER, "sess-hdr-new"),
                    ("x-molten-plane", "gpu"),
                ],
                json!({
                    "name": "Read",
                    "arguments": { "file_path": "c.rs" },
                    "_meta": { "sessionId": "sess-meta-ignored-hdr" }
                }),
            ),
            (
                4,
                vec![
                    ("x-claude-code-session-id", "scope-bound"),
                    ("x-molten-plane", "gpu"),
                ],
                json!({
                    "name": "Read",
                    "arguments": { "file_path": "d.rs" },
                    "_meta": { "sessionId": "sess-meta-ignored-scope" }
                }),
            ),
            (
                5,
                vec![
                    ("x-claude-code-session-id", "scope-unmatched"),
                    ("x-molten-plane", "gpu"),
                ],
                json!({
                    "name": "Read",
                    "arguments": { "file_path": "e.rs" },
                    "_meta": { "sessionId": "sess-meta-after-miss" }
                }),
            ),
        ];

        for (id, headers, params) in cases {
            let (_, resp) = post_http_rpc(
                &client,
                &format!("{base_url}/v1/mcp"),
                &cfg.key,
                &headers,
                json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "method": "tools/call",
                    "params": params,
                }),
            )
            .await;
            assert_eq!(resp["result"]["isError"], json!(false), "case {id}: {resp}");
        }
        worker_task.await.expect("worker join");

        assert_eq!(book.latest_session_seq("sess-latest"), 0);
        assert_eq!(book.latest_session_seq("sess-new-meta"), 1);
        assert_eq!(book.latest_session_seq("sess-explicit-new"), 1);
        assert_eq!(book.latest_session_seq("sess-hdr-new"), 1);
        assert_eq!(book.latest_session_seq("sess-scoped"), 1);
        assert_eq!(book.latest_session_seq("sess-meta-after-miss"), 1);
        for ignored in [
            "sess-meta-ignored-explicit",
            "sess-meta-ignored-hdr",
            "sess-meta-ignored-scope",
        ] {
            assert!(matches!(
                book.resolve_session_selector(ignored),
                Err(SessionSelectorError::NotFound(_))
            ));
        }
    }

    #[tokio::test]
    async fn wo_03_1_molten_call_dynamic_dispatch_and_validation() {
        let tmp = tempdir().expect("tempdir");
        let cfg = test_config();
        let bindings = Arc::new(SessionPlaneBindings::new(tmp.path()));
        let book = Arc::new(BranchBook::new(tmp.path()));
        let vault = Arc::new(SessionVaultStore::new());
        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric
            .register_worker("gpu", "w-1", vec![json!({ "name": "CustomTool" })])
            .expect("register worker");
        let inspector: Arc<dyn SessionRuntimeInspector> = Arc::new(StubInspector::default());
        let state = Arc::new(
            ControlMcpState::from_config(&cfg, bindings, Arc::clone(&book), vault, inspector)
                .with_execution_fabric(Arc::clone(&fabric)),
        );

        // Reject recursive or control-tool dispatch via molten_call.
        let rec = call_tool_rpc(
            Arc::clone(&state),
            &cfg.key,
            "molten_call",
            json!({ "tool": "molten_call" }),
        )
        .await;
        assert_eq!(rec["result"]["isError"], json!(true));
        let ctrl = call_tool_rpc(
            Arc::clone(&state),
            &cfg.key,
            "molten_call",
            json!({ "tool": "molten_plane_list" }),
        )
        .await;
        assert_eq!(ctrl["result"]["isError"], json!(true));

        // harness:// URL registers cleanly and records workspace hint as cwd param key.
        let harness_upsert = call_tool_rpc(
            Arc::clone(&state),
            &cfg.key,
            "molten_plane_upsert",
            json!({
                "id": "local_ws",
                "endpoint_url": "harness://qoder/tmp/sample-ws"
            }),
        )
        .await;
        assert_eq!(harness_upsert["result"]["isError"], json!(false));
        assert_eq!(
            harness_upsert["result"]["structuredContent"]["endpointRegistered"],
            json!(true)
        );
        assert_eq!(
            harness_upsert["result"]["structuredContent"]["workspaceHint"],
            json!("/tmp/sample-ws")
        );
        assert_eq!(
            harness_upsert["result"]["structuredContent"]["plane"]["paramKeys"],
            json!(["cwd"])
        );

        // Dynamic dispatch via molten_call succeeds and writes redacted ledger.
        let worker_fabric = Arc::clone(&fabric);
        let worker_task = tokio::spawn(async move {
            let pending = worker_fabric
                .poll_next_call("gpu", "w-1", Duration::from_secs(5))
                .await
                .expect("poll ok")
                .expect("pending call");
            assert_eq!(pending.tool_name, "CustomTool");
            worker_fabric
                .complete_call(
                    &pending.call_id,
                    "w-1",
                    FabricToolOutcome {
                        content: vec![json!({ "type": "text", "text": "custom done" })],
                        is_error: false,
                    },
                )
                .expect("complete ok");
        });
        let dyn_res = call_tool_rpc(
            Arc::clone(&state),
            &cfg.key,
            "molten_call",
            json!({
                "tool": "CustomTool",
                "plane": "gpu",
                "session_id": "sess-dyn-call",
                "arguments": { "k": "v" }
            }),
        )
        .await;
        worker_task.await.expect("worker join");
        assert_eq!(dyn_res["result"]["isError"], json!(false));
        assert_eq!(
            dyn_res["result"]["content"][0]["text"],
            json!("custom done")
        );
        let sync = book
            .sync_session_events("sess-dyn-call", 0, 10)
            .expect("sync dyn call");
        assert_eq!(sync.latest_seq, 1);
        assert_eq!(sync.events[0].tool_name.as_deref(), Some("CustomTool"));
    }

    #[tokio::test]
    async fn wo_03_1_review_fixes_static_endpoint_conflict_and_persist_order() {
        let tmp = tempdir().expect("tempdir");
        let mut cfg = test_config();
        cfg.plane_endpoints = vec![PlaneEndpointSpec {
            plane_id: "static_ep".to_string(),
            mcp_url: "http://127.0.0.1:9100/mcp".to_string(),
            ..Default::default()
        }];
        let bindings = Arc::new(SessionPlaneBindings::new(tmp.path()));
        let book = Arc::new(BranchBook::new(tmp.path()));
        let vault = Arc::new(SessionVaultStore::new());
        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric.set_state_dir(tmp.path().to_path_buf());
        fabric.set_endpoints(cfg.plane_endpoints.clone());
        let inspector: Arc<dyn SessionRuntimeInspector> = Arc::new(StubInspector::default());
        let state = Arc::new(
            ControlMcpState::from_config(&cfg, Arc::clone(&bindings), book, vault, inspector)
                .with_state_dir(tmp.path().to_path_buf())
                .with_execution_fabric(Arc::clone(&fabric)),
        );

        // Overwriting a static endpoint must fail with static_plane and leave bindings clean.
        let overwrite = call_tool_rpc(
            Arc::clone(&state),
            &cfg.key,
            "molten_plane_upsert",
            json!({
                "id": "static_ep",
                "endpoint_url": "http://127.0.0.1:9200/mcp"
            }),
        )
        .await;
        assert_eq!(overwrite["result"]["isError"], json!(true));
        assert!(
            overwrite["result"]["content"][0]["text"]
                .as_str()
                .unwrap_or("")
                .contains("static_plane")
        );
        assert!(bindings.template("static_ep").is_none());
        assert_eq!(
            fabric.endpoint("static_ep").map(|e| e.mcp_url),
            Some("http://127.0.0.1:9100/mcp".to_string())
        );

        // Deleting a static endpoint must fail even when a dynamic template shares its id,
        // and must NOT delete the dynamic template first.
        bindings
            .upsert_template(&ExecutionPlaneSpec {
                id: "static_ep".to_string(),
                description: "overlay".to_string(),
                params: Map::new(),
                inject_plane_key: true,
            })
            .expect("upsert overlay template");
        let del_static = call_tool_rpc(
            Arc::clone(&state),
            &cfg.key,
            "molten_plane_delete",
            json!({ "id": "static_ep" }),
        )
        .await;
        assert_eq!(del_static["result"]["isError"], json!(true));
        assert!(
            del_static["result"]["content"][0]["text"]
                .as_str()
                .unwrap_or("")
                .contains("static_plane")
        );
        assert!(
            bindings.template("static_ep").is_some(),
            "dynamic template must not be deleted before static endpoint check"
        );

        // Dynamic endpoint removal persistence failure must NOT delete template first.
        let upsert_dyn = call_tool_rpc(
            Arc::clone(&state),
            &cfg.key,
            "molten_plane_upsert",
            json!({
                "id": "dyn_ro",
                "endpoint_url": "http://127.0.0.1:9300/mcp"
            }),
        )
        .await;
        assert_eq!(upsert_dyn["result"]["isError"], json!(false));
        assert!(!tmp.path().join("dynamic_endpoints.json").exists());
        let db_path = tmp.path().join("state.db");
        run_sqlite(
            &db_path,
            "CREATE TRIGGER abort_ep_del BEFORE DELETE ON fabric_endpoints BEGIN SELECT RAISE(ABORT, 'ep_del_fail'); END;",
        );

        let del_dyn = call_tool_rpc(
            Arc::clone(&state),
            &cfg.key,
            "molten_plane_delete",
            json!({ "id": "dyn_ro" }),
        )
        .await;
        assert_eq!(del_dyn["result"]["isError"], json!(true));
        assert!(
            del_dyn["result"]["content"][0]["text"]
                .as_str()
                .unwrap_or("")
                .contains("persist_failed")
        );
        assert!(
            bindings.template("dyn_ro").is_some(),
            "template must stay intact when try_remove_endpoint fails"
        );
        assert!(fabric.endpoint("dyn_ro").is_some());

        run_sqlite(&db_path, "DROP TRIGGER abort_ep_del;");
        let del_dyn_ok = call_tool_rpc(
            Arc::clone(&state),
            &cfg.key,
            "molten_plane_delete",
            json!({ "id": "dyn_ro" }),
        )
        .await;
        assert_eq!(del_dyn_ok["result"]["isError"], json!(false));
        assert_eq!(
            del_dyn_ok["result"]["structuredContent"]["deleted"],
            json!(true)
        );
        assert!(bindings.template("dyn_ro").is_none());
        assert!(fabric.endpoint("dyn_ro").is_none());
    }

    #[tokio::test]
    async fn wo_03_1_review_fixes_live_only_context_identity_ambiguity_and_truncation() {
        let tmp = tempdir().expect("tempdir");
        let cfg = test_config();
        let bindings = Arc::new(SessionPlaneBindings::new(tmp.path()));
        let book = Arc::new(BranchBook::new(tmp.path()));
        let vault = Arc::new(SessionVaultStore::new());
        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric
            .register_worker("gpu", "w-gpu", vec![json!({ "name": "Read" })])
            .expect("register worker");

        let live_inspector = Arc::new(RecordingActivationInspector::new(vec![
            LiveSessionRuntimeInfo {
                session_id: "sess-live-only".to_string(),
                opening_summary: "First turn".to_string(),
                client_session_fp: None,
                in_flight: true,
                live_planes_fp: None,
            },
        ]));
        let state = Arc::new(
            ControlMcpState::from_config(
                &cfg,
                bindings,
                Arc::clone(&book),
                vault,
                Arc::clone(&live_inspector) as Arc<dyn SessionRuntimeInspector>,
            )
            .with_execution_fabric(Arc::clone(&fabric)),
        );
        let base_url = spawn_unified_server(Arc::clone(&state)).await;
        let client = test_http_client();

        // 1) First-turn live-only session is readable via context identity without BranchBook row.
        let (_, live_sync) = post_http_rpc(
            &client,
            &format!("{base_url}/s/sess-live-only/v1/mcp"),
            &cfg.key,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {
                    "name": "molten_session_sync",
                    "arguments": { "since_seq": 0, "limit": 10 }
                }
            }),
        )
        .await;
        assert_eq!(live_sync["result"]["isError"], json!(false), "{live_sync}");
        let sc_live = &live_sync["result"]["structuredContent"];
        assert_eq!(sc_live["sessionId"], json!("sess-live-only"));
        assert_eq!(sc_live["phase"], json!("reasoning"));
        assert_eq!(sc_live["latestSeq"], json!(0));
        assert_eq!(sc_live["earliestSeq"], json!(0));
        assert_eq!(sc_live["truncated"], json!(false));
        assert_eq!(sc_live["events"], json!([]));

        // Live-only read via omitted session_id resolves the sole known session.
        let (_, live_sync_implicit) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {
                    "name": "molten_session_sync",
                    "arguments": {}
                }
            }),
        )
        .await;
        assert_eq!(
            live_sync_implicit["result"]["structuredContent"]["sessionId"],
            json!("sess-live-only")
        );

        // Unmatched client_scope with sole existing session must require explicit target.
        let (_, unmatched_scope_sync) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[("x-claude-code-session-id", "unknown-scope-1")],
            json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": {
                    "name": "molten_session_sync",
                    "arguments": {}
                }
            }),
        )
        .await;
        assert_eq!(unmatched_scope_sync["result"]["isError"], json!(true));
        assert!(
            unmatched_scope_sync["result"]["content"][0]["text"]
                .as_str()
                .unwrap_or("")
                .contains("ambiguous_session")
        );

        // 2) Add two persisted sessions and bind a client scope; new path/header IDs must not fall back.
        book.put(make_branch("sess-a", None, "gpt-test", 100));
        book.put(make_branch("sess-b", None, "gpt-test", 200));
        book.bind_client_scope_to_session("scope-a", "sess-a")
            .expect("bind scope-a");

        // Ambiguous no-identity sync and tool dispatch must both reject.
        let (_, amb_sync) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 4,
                "method": "tools/call",
                "params": {
                    "name": "molten_session_sync",
                    "arguments": {}
                }
            }),
        )
        .await;
        assert_eq!(amb_sync["result"]["isError"], json!(true));
        assert!(
            amb_sync["result"]["content"][0]["text"]
                .as_str()
                .unwrap_or("")
                .contains("ambiguous_session")
        );

        let (_, amb_call) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[("x-molten-plane", "gpu")],
            json!({
                "jsonrpc": "2.0",
                "id": 5,
                "method": "tools/call",
                "params": { "name": "Read", "arguments": { "file_path": "x.rs" } }
            }),
        )
        .await;
        assert_eq!(amb_call["result"]["isError"], json!(true));
        assert!(
            amb_call["result"]["content"][0]["text"]
                .as_str()
                .unwrap_or("")
                .contains("ambiguous_session")
        );

        // New path ID and new header ID must win over stale scope and _meta without falling into latest.
        let worker_fabric = Arc::clone(&fabric);
        let worker_task = tokio::spawn(async move {
            for _ in 0..2 {
                let pending = worker_fabric
                    .poll_next_call("gpu", "w-gpu", Duration::from_secs(5))
                    .await
                    .expect("poll ok")
                    .expect("pending call");
                worker_fabric
                    .complete_call(
                        &pending.call_id,
                        "w-gpu",
                        FabricToolOutcome {
                            content: vec![json!({ "type": "text", "text": "ok" })],
                            is_error: false,
                        },
                    )
                    .expect("complete ok");
            }
        });
        let (_, path_new) = post_http_rpc(
            &client,
            &format!("{base_url}/s/sess-path-brand-new/v1/mcp"),
            &cfg.key,
            &[
                ("x-claude-code-session-id", "scope-a"),
                ("x-molten-plane", "gpu"),
            ],
            json!({
                "jsonrpc": "2.0",
                "id": 6,
                "method": "tools/call",
                "params": {
                    "name": "Read",
                    "arguments": { "file_path": "p.rs" },
                    "_meta": { "sessionId": "sess-meta-ignored" }
                }
            }),
        )
        .await;
        assert_eq!(path_new["result"]["isError"], json!(false), "{path_new}");
        let (_, hdr_new) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[
                (MOLTEN_SESSION_HEADER, "sess-hdr-brand-new"),
                ("x-claude-code-session-id", "scope-a"),
                ("x-molten-plane", "gpu"),
            ],
            json!({
                "jsonrpc": "2.0",
                "id": 7,
                "method": "tools/call",
                "params": {
                    "name": "Read",
                    "arguments": { "file_path": "h.rs" },
                    "_meta": { "sessionId": "sess-meta-ignored-2" }
                }
            }),
        )
        .await;
        assert_eq!(hdr_new["result"]["isError"], json!(false), "{hdr_new}");
        worker_task.await.expect("worker join");

        assert_eq!(book.latest_session_seq("sess-path-brand-new"), 1);
        assert_eq!(book.latest_session_seq("sess-hdr-brand-new"), 1);
        assert_eq!(book.latest_session_seq("sess-a"), 0);
        assert_eq!(book.latest_session_seq("sess-b"), 0);

        // 3) Truncated event history via SQLite watermark gap exposes earliestSeq=10,
        // truncated=true, and truncationNotice.
        let trunc_dir = tempdir().expect("trunc dir");
        let trunc_book = Arc::new(BranchBook::new(trunc_dir.path()));
        trunc_book.put(make_branch("sess-trunc", None, "gpt-test", 500));
        for seq_idx in 1..=10u64 {
            let seq = trunc_book.append_session_event(
                "sess-trunc",
                SessionEventKind::PlaneToolExecution,
                None,
                None,
                None,
                None,
                format!("ev-{seq_idx}"),
                None,
            );
            assert_eq!(seq, seq_idx);
        }
        assert!(!trunc_dir.path().join("session_events.json").exists());
        run_sqlite(
            &trunc_dir.path().join("state.db"),
            "DELETE FROM session_events WHERE seq < 10;",
        );
        let trunc_state = Arc::new(ControlMcpState::from_config(
            &cfg,
            Arc::new(SessionPlaneBindings::new(trunc_dir.path())),
            trunc_book,
            Arc::new(SessionVaultStore::new()),
            Arc::new(StubInspector::default()),
        ));
        let trunc_res = call_tool_rpc(
            Arc::clone(&trunc_state),
            &cfg.key,
            "molten_session_sync",
            json!({ "session_id": "sess-trunc", "since_seq": 0, "limit": 10 }),
        )
        .await;
        let sc_trunc = &trunc_res["result"]["structuredContent"];
        assert_eq!(sc_trunc["earliestSeq"], json!(10));
        assert_eq!(sc_trunc["latestSeq"], json!(10));
        assert_eq!(sc_trunc["truncated"], json!(true));
        assert!(
            sc_trunc["truncationNotice"]
                .as_str()
                .unwrap_or("")
                .contains("earliest retained seq=10")
        );

        // 4) Unbounded SQLite event ledger retains > 2,048 events without truncation.
        let large_dir = tempdir().expect("large dir");
        let large_book = Arc::new(BranchBook::new(large_dir.path()));
        large_book.put(make_branch("sess-large", None, "gpt-test", 600));
        for seq_idx in 1..=2_100u64 {
            let seq = large_book.append_session_event(
                "sess-large",
                SessionEventKind::PlaneToolExecution,
                None,
                None,
                None,
                None,
                format!("large-{seq_idx}"),
                None,
            );
            assert_eq!(seq, seq_idx);
        }
        let large_state = Arc::new(ControlMcpState::from_config(
            &cfg,
            Arc::new(SessionPlaneBindings::new(large_dir.path())),
            large_book,
            Arc::new(SessionVaultStore::new()),
            Arc::new(StubInspector::default()),
        ));
        let mut cursor = 0u64;
        let mut seen_seqs = Vec::with_capacity(2_100);
        loop {
            let page_res = call_tool_rpc(
                Arc::clone(&large_state),
                &cfg.key,
                "molten_session_sync",
                json!({ "session_id": "sess-large", "since_seq": cursor, "limit": 500 }),
            )
            .await;
            let sc = &page_res["result"]["structuredContent"];
            assert_eq!(sc["earliestSeq"], json!(1));
            assert_eq!(sc["latestSeq"], json!(2_100));
            assert_eq!(sc["truncated"], json!(false));
            let events = sc["events"].as_array().expect("page events");
            for ev in events {
                seen_seqs.push(ev["seq"].as_u64().expect("event seq"));
            }
            if !sc["hasMore"].as_bool().expect("hasMore bool") {
                break;
            }
            cursor = sc["nextSinceSeq"].as_u64().expect("nextSinceSeq");
        }
        let expected_seqs: Vec<u64> = (1..=2_100).collect();
        assert_eq!(seen_seqs, expected_seqs);
    }

    #[tokio::test]
    async fn wo_03_1_review_fixes_takeover_and_tool_persist_failure_feedback() {
        let tmp = tempdir().expect("tempdir");
        let cfg = test_config();
        let bindings = Arc::new(SessionPlaneBindings::new(tmp.path()));
        let book = Arc::new(BranchBook::new(tmp.path()));
        book.put(make_branch("sess-fail", None, "gpt-test", 100));
        let vault = Arc::new(SessionVaultStore::new());
        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric
            .register_worker("gpu", "w-gpu", vec![json!({ "name": "RunOnce" })])
            .expect("register worker");
        let inspector = Arc::new(RecordingActivationInspector::new(vec![
            LiveSessionRuntimeInfo {
                session_id: "sess-fail".to_string(),
                opening_summary: "Fail persist".to_string(),
                client_session_fp: None,
                in_flight: true,
                live_planes_fp: None,
            },
        ]));
        let state = Arc::new(
            ControlMcpState::from_config(
                &cfg,
                bindings,
                Arc::clone(&book),
                vault,
                Arc::clone(&inspector) as Arc<dyn SessionRuntimeInspector>,
            )
            .with_execution_fabric(Arc::clone(&fabric)),
        );
        let base_url = spawn_unified_server(Arc::clone(&state)).await;
        let client = test_http_client();

        // Ensure state.db schema exists, then install a BEFORE INSERT trigger on session_events
        // so append_session_event / record_plane_tool_execution fail and return seq=0.
        let db_path = molten_core::store::StateDb::open(tmp.path())
            .expect("open state db")
            .path()
            .to_path_buf();
        run_sqlite(
            &db_path,
            "CREATE TRIGGER abort_ev_ins BEFORE INSERT ON session_events BEGIN SELECT RAISE(ABORT, 'ev_fail'); END;",
        );

        // Takeover executed but session_preempted append failed -> explicit non-retryable error.
        let (_, takeover_err) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {
                    "name": "molten_session_sync",
                    "arguments": {
                        "session_id": "sess-fail",
                        "since_seq": 0,
                        "activate": true,
                        "client_scope": "scope-fail"
                    }
                }
            }),
        )
        .await;
        assert_eq!(takeover_err["result"]["isError"], json!(true));
        let takeover_msg = takeover_err["result"]["content"][0]["text"]
            .as_str()
            .unwrap_or("");
        assert!(takeover_msg.contains("persist_failed"), "{takeover_msg}");
        assert!(takeover_msg.contains("already executed"), "{takeover_msg}");
        assert!(
            takeover_msg.contains("do not blindly retry"),
            "{takeover_msg}"
        );
        assert_eq!(inspector.activation_calls(), vec!["sess-fail".to_string()]);

        // Remote tool executed exactly once but ledger append failed -> explicit non-retryable error.
        let exec_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let worker_count = Arc::clone(&exec_count);
        let worker_fabric = Arc::clone(&fabric);
        let worker_task = tokio::spawn(async move {
            while let Ok(Some(pending)) = worker_fabric
                .poll_next_call("gpu", "w-gpu", Duration::from_millis(300))
                .await
            {
                worker_count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                worker_fabric
                    .complete_call(
                        &pending.call_id,
                        "w-gpu",
                        FabricToolOutcome {
                            content: vec![json!({ "type": "text", "text": "executed once" })],
                            is_error: false,
                        },
                    )
                    .expect("complete ok");
            }
        });
        let (_, call_err) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[
                (MOLTEN_SESSION_HEADER, "sess-fail"),
                ("x-molten-plane", "gpu"),
            ],
            json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": { "name": "RunOnce", "arguments": {} }
            }),
        )
        .await;
        worker_task.await.expect("worker join");

        assert_eq!(exec_count.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(call_err["result"]["isError"], json!(true));
        let call_msg = call_err["result"]["content"][0]["text"]
            .as_str()
            .unwrap_or("");
        assert!(call_msg.contains("persist_failed"), "{call_msg}");
        assert!(call_msg.contains("ALREADY EXECUTED"), "{call_msg}");
        assert!(call_msg.contains("DO NOT retry"), "{call_msg}");
        assert_eq!(
            call_err["result"]["content"][1]["text"],
            json!("executed once")
        );
        assert_eq!(
            call_err["result"]["structuredContent"]["executed"],
            json!(true)
        );
        assert_eq!(
            call_err["result"]["structuredContent"]["retryable"],
            json!(false)
        );
        assert_eq!(
            call_err["result"]["structuredContent"]["doNotRetry"],
            json!(true)
        );
        assert_eq!(call_err["result"]["structuredContent"]["seq"], json!(0));
        assert_eq!(book.latest_session_seq("sess-fail"), 0);
        assert!(!tmp.path().join("session_events.json").exists());

        run_sqlite(&db_path, "DROP TRIGGER abort_ev_ins;");

        // Verify session_scope_grafts insert failure reports scope_bind_failed without advancing seq.
        run_sqlite(
            &db_path,
            "CREATE TRIGGER abort_graft_ins BEFORE INSERT ON session_scope_grafts BEGIN SELECT RAISE(ABORT, 'graft_fail'); END;",
        );
        let (_, graft_err) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": {
                    "name": "molten_session_sync",
                    "arguments": {
                        "session_id": "sess-fail",
                        "since_seq": 0,
                        "activate": true,
                        "client_scope": "scope-graft-fail"
                    }
                }
            }),
        )
        .await;
        assert_eq!(graft_err["result"]["isError"], json!(true));
        let graft_msg = graft_err["result"]["content"][0]["text"]
            .as_str()
            .unwrap_or("");
        assert!(graft_msg.contains("scope_bind_failed"), "{graft_msg}");
        assert!(graft_msg.contains("scope-graft-fail"), "{graft_msg}");
        assert_eq!(book.latest_session_seq("sess-fail"), 0);
        run_sqlite(&db_path, "DROP TRIGGER abort_graft_ins;");
    }

    #[tokio::test]
    async fn wo_03_1_fresh_client_scope_isolation_and_static_restart_persistence() {
        let client = test_http_client();

        // Phase A: Multi-session store + fresh client scopes isolate cleanly and stay queryable.
        let tmp_multi = tempdir().expect("tempdir multi");
        let cfg = test_config();
        let bindings = Arc::new(SessionPlaneBindings::new(tmp_multi.path()));
        let book = Arc::new(BranchBook::new(tmp_multi.path()));
        book.put(make_branch("sess-prior-1", None, "gpt-test", 100));
        book.put(make_branch("sess-prior-2", None, "gpt-test", 200));
        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric
            .register_worker("gpu", "w-gpu", vec![json!({ "name": "RemoteEcho" })])
            .expect("register worker");
        let state = Arc::new(
            ControlMcpState::from_config(
                &cfg,
                bindings,
                Arc::clone(&book),
                Arc::new(SessionVaultStore::new()),
                Arc::new(StubInspector::default()),
            )
            .with_state_dir(tmp_multi.path().to_path_buf())
            .with_execution_fabric(Arc::clone(&fabric)),
        );
        let base_url = spawn_unified_server(Arc::clone(&state)).await;

        let worker_fabric = Arc::clone(&fabric);
        let worker_task = tokio::spawn(async move {
            for _ in 0..9 {
                let pending = worker_fabric
                    .poll_next_call("gpu", "w-gpu", Duration::from_secs(5))
                    .await
                    .expect("poll ok")
                    .expect("pending call");
                let text = pending
                    .arguments
                    .get("text")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                worker_fabric
                    .complete_call(
                        &pending.call_id,
                        "w-gpu",
                        FabricToolOutcome {
                            content: vec![
                                json!({ "type": "text", "text": format!("echo:{text}") }),
                            ],
                            is_error: false,
                        },
                    )
                    .expect("complete ok");
            }
        });

        let (_, alpha_1) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[("x-session-id", "scope-fresh-alpha")],
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {
                    "name": "molten_call",
                    "arguments": {
                        "plane": "gpu",
                        "tool": "RemoteEcho",
                        "arguments": { "text": "MARKER_ALPHA_1" }
                    }
                }
            }),
        )
        .await;
        assert_eq!(alpha_1["result"]["isError"], json!(false), "{alpha_1}");

        let (_, beta_1) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[("x-session-id", "scope-fresh-beta")],
            json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {
                    "name": "molten_call",
                    "arguments": {
                        "plane": "gpu",
                        "tool": "RemoteEcho",
                        "arguments": { "text": "MARKER_BETA_1" }
                    }
                }
            }),
        )
        .await;
        assert_eq!(beta_1["result"]["isError"], json!(false), "{beta_1}");

        let (_, gamma_1) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[
                ("x-molten-client-scope", "scope-fresh-gamma"),
                ("x-molten-plane", "gpu"),
            ],
            json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": {
                    "name": "RemoteEcho",
                    "arguments": { "text": "MARKER_GAMMA_1" }
                }
            }),
        )
        .await;
        assert_eq!(gamma_1["result"]["isError"], json!(false), "{gamma_1}");

        let alpha_sid = book
            .grafted_session_for_scope("scope-fresh-alpha")
            .expect("alpha graft")
            .session_id;
        let beta_sid = book
            .grafted_session_for_scope("scope-fresh-beta")
            .expect("beta graft")
            .session_id;
        let gamma_sid = book
            .grafted_session_for_scope("scope-fresh-gamma")
            .expect("gamma graft")
            .session_id;

        let distinct: BTreeSet<&str> = [
            "sess-prior-1",
            "sess-prior-2",
            alpha_sid.as_str(),
            beta_sid.as_str(),
            gamma_sid.as_str(),
        ]
        .into_iter()
        .collect();
        assert_eq!(
            distinct.len(),
            5,
            "each fresh scope must get a unique session"
        );
        assert_eq!(book.latest_session_seq("sess-prior-1"), 0);
        assert_eq!(book.latest_session_seq("sess-prior-2"), 0);

        // Immediate first-turn sync by full session_id and by original scope header.
        let (_, alpha_sync_id) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 4,
                "method": "tools/call",
                "params": {
                    "name": "molten_session_sync",
                    "arguments": { "session_id": alpha_sid, "since_seq": 0, "limit": 10 }
                }
            }),
        )
        .await;
        assert_eq!(alpha_sync_id["result"]["isError"], json!(false));
        assert!(
            alpha_sync_id["result"]["structuredContent"]
                .to_string()
                .contains("MARKER_ALPHA_1")
        );

        let (_, alpha_sync_hdr) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[("x-session-id", "scope-fresh-alpha")],
            json!({
                "jsonrpc": "2.0",
                "id": 5,
                "method": "tools/call",
                "params": {
                    "name": "molten_session_sync",
                    "arguments": { "since_seq": 0, "limit": 10 }
                }
            }),
        )
        .await;
        assert_eq!(alpha_sync_hdr["result"]["isError"], json!(false));
        assert_eq!(
            alpha_sync_hdr["result"]["structuredContent"]["sessionId"],
            json!(alpha_sid)
        );

        // Second call with same scope reuses the same session.
        let (_, alpha_2) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[("x-session-id", "scope-fresh-alpha")],
            json!({
                "jsonrpc": "2.0",
                "id": 6,
                "method": "tools/call",
                "params": {
                    "name": "molten_call",
                    "arguments": {
                        "plane": "gpu",
                        "tool": "RemoteEcho",
                        "arguments": { "text": "MARKER_ALPHA_2" }
                    }
                }
            }),
        )
        .await;
        assert_eq!(alpha_2["result"]["isError"], json!(false), "{alpha_2}");
        assert_eq!(book.latest_session_seq(&alpha_sid), 2);
        assert_eq!(book.latest_session_seq(&beta_sid), 1);
        assert_eq!(book.latest_session_seq(&gamma_sid), 1);

        // Namespace separation: scope values matching "latest", existing ID, prefix, or traversal
        // characters must never hijack existing sessions.
        let mut collided_sids = BTreeSet::new();
        for (rpc_id, scope_val) in [
            (7, "latest"),
            (8, "sess-prior-1"),
            (9, "sess-prior"),
            (10, "bad/../scope"),
        ] {
            let (_, resp) = post_http_rpc(
                &client,
                &format!("{base_url}/v1/mcp"),
                &cfg.key,
                &[("x-session-id", scope_val)],
                json!({
                    "jsonrpc": "2.0",
                    "id": rpc_id,
                    "method": "tools/call",
                    "params": {
                        "name": "molten_call",
                        "arguments": {
                            "plane": "gpu",
                            "tool": "RemoteEcho",
                            "arguments": { "text": format!("NS_{rpc_id}") }
                        }
                    }
                }),
            )
            .await;
            assert_eq!(
                resp["result"]["isError"],
                json!(false),
                "{scope_val}: {resp}"
            );
            let sid = book
                .grafted_session_for_scope(scope_val)
                .expect("ns graft")
                .session_id;
            assert_ne!(
                sid, "sess-prior-1",
                "scope {scope_val} must not bind sess-prior-1"
            );
            assert_ne!(
                sid, "sess-prior-2",
                "scope {scope_val} must not bind sess-prior-2"
            );
            assert!(collided_sids.insert(sid), "scope {scope_val} collided");
        }
        let same_as_prior_sid = book
            .grafted_session_for_scope("sess-prior-1")
            .expect("prior-name scope graft")
            .session_id;
        let (_, repeat_same_name) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[("x-session-id", "sess-prior-1")],
            json!({
                "jsonrpc": "2.0",
                "id": 11,
                "method": "tools/call",
                "params": {
                    "name": "molten_call",
                    "arguments": {
                        "plane": "gpu",
                        "tool": "RemoteEcho",
                        "arguments": { "text": "NS_REPEAT" }
                    }
                }
            }),
        )
        .await;
        assert_eq!(repeat_same_name["result"]["isError"], json!(false));
        assert_eq!(book.latest_session_seq(&same_as_prior_sid), 2);
        assert_eq!(book.latest_session_seq("sess-prior-1"), 0);
        assert_eq!(book.latest_session_seq("sess-prior-2"), 0);
        worker_task.await.expect("phase A worker");

        // Phase B: Single existing session + new scope isolation + concurrent first-call convergence.
        let tmp_single = tempdir().expect("tempdir single");
        let book_s = Arc::new(BranchBook::new(tmp_single.path()));
        book_s.put(make_branch("sess-only", None, "gpt-test", 100));
        let fabric_s = Arc::new(ExecutionFabricRegistry::new());
        fabric_s
            .register_worker("gpu", "w-gpu", vec![json!({ "name": "RemoteEcho" })])
            .expect("register worker");
        let state_s = Arc::new(
            ControlMcpState::from_config(
                &cfg,
                Arc::new(SessionPlaneBindings::new(tmp_single.path())),
                Arc::clone(&book_s),
                Arc::new(SessionVaultStore::new()),
                Arc::new(StubInspector::default()),
            )
            .with_state_dir(tmp_single.path().to_path_buf())
            .with_execution_fabric(Arc::clone(&fabric_s)),
        );
        let url_s = spawn_unified_server(Arc::clone(&state_s)).await;
        let wf_s = Arc::clone(&fabric_s);
        let wt_s = tokio::spawn(async move {
            for _ in 0..3 {
                let pending = wf_s
                    .poll_next_call("gpu", "w-gpu", Duration::from_secs(5))
                    .await
                    .expect("poll ok")
                    .expect("pending call");
                wf_s.complete_call(
                    &pending.call_id,
                    "w-gpu",
                    FabricToolOutcome {
                        content: vec![json!({ "type": "text", "text": "ok" })],
                        is_error: false,
                    },
                )
                .expect("complete ok");
            }
        });
        let (_, distinct_res) = post_http_rpc(
            &client,
            &format!("{url_s}/v1/mcp"),
            &cfg.key,
            &[("x-session-id", "scope-distinct-from-only")],
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {
                    "name": "molten_call",
                    "arguments": {
                        "plane": "gpu",
                        "tool": "RemoteEcho",
                        "arguments": { "text": "one" }
                    }
                }
            }),
        )
        .await;
        assert_eq!(
            distinct_res["result"]["isError"],
            json!(false),
            "{distinct_res}"
        );
        let distinct_sid = book_s
            .grafted_session_for_scope("scope-distinct-from-only")
            .expect("distinct graft")
            .session_id;
        assert_ne!(distinct_sid, "sess-only");
        assert_eq!(book_s.latest_session_seq("sess-only"), 0);

        let mcp_url_s = format!("{url_s}/v1/mcp");
        let (c1, c2) = tokio::join!(
            post_http_rpc(
                &client,
                &mcp_url_s,
                &cfg.key,
                &[("x-session-id", "scope-concurrent")],
                json!({
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "tools/call",
                    "params": {
                        "name": "molten_call",
                        "arguments": {
                            "plane": "gpu",
                            "tool": "RemoteEcho",
                            "arguments": { "text": "c1" }
                        }
                    }
                }),
            ),
            post_http_rpc(
                &client,
                &mcp_url_s,
                &cfg.key,
                &[("x-session-id", "scope-concurrent")],
                json!({
                    "jsonrpc": "2.0",
                    "id": 3,
                    "method": "tools/call",
                    "params": {
                        "name": "molten_call",
                        "arguments": {
                            "plane": "gpu",
                            "tool": "RemoteEcho",
                            "arguments": { "text": "c2" }
                        }
                    }
                }),
            ),
        );
        assert_eq!(c1.1["result"]["isError"], json!(false), "{}", c1.1);
        assert_eq!(c2.1["result"]["isError"], json!(false), "{}", c2.1);
        wt_s.await.expect("phase B worker");
        let conc_sid = book_s
            .grafted_session_for_scope("scope-concurrent")
            .expect("concurrent graft")
            .session_id;
        assert_eq!(book_s.latest_session_seq(&conc_sid), 2);
        assert_eq!(
            book_s
                .all()
                .iter()
                .filter(|b| b.session_id != "sess-only" && b.session_id != distinct_sid)
                .count(),
            1,
            "concurrent first calls for the same scope must converge to one session"
        );

        // Phase C: Empty store + static_plane conflict rejection + restart keeps the same scope session.
        let tmp_static = tempdir().expect("tempdir static");
        let mut static_cfg = test_config();
        static_cfg.plane_endpoints = vec![PlaneEndpointSpec {
            plane_id: "static_plane".to_string(),
            mcp_url: "http://127.0.0.1:9191/mcp".to_string(),
            ..Default::default()
        }];
        let bindings_1 = Arc::new(SessionPlaneBindings::new(tmp_static.path()));
        let book_1 = Arc::new(BranchBook::new(tmp_static.path()));
        let fabric_1 = Arc::new(ExecutionFabricRegistry::new());
        fabric_1.set_state_dir(tmp_static.path().to_path_buf());
        fabric_1.set_endpoints(static_cfg.plane_endpoints.clone());
        fabric_1
            .register_worker(
                "static_plane",
                "w-st",
                vec![json!({ "name": "RemoteEcho" })],
            )
            .expect("register static worker");
        let state_1 = Arc::new(
            ControlMcpState::from_config(
                &static_cfg,
                Arc::clone(&bindings_1),
                Arc::clone(&book_1),
                Arc::new(SessionVaultStore::new()),
                Arc::new(StubInspector::default()),
            )
            .with_state_dir(tmp_static.path().to_path_buf())
            .with_execution_fabric(Arc::clone(&fabric_1)),
        );
        let url_1 = spawn_unified_server(Arc::clone(&state_1)).await;
        let wf_1 = Arc::clone(&fabric_1);
        let wt_1 = tokio::spawn(async move {
            for _ in 0..2 {
                let pending = wf_1
                    .poll_next_call("static_plane", "w-st", Duration::from_secs(5))
                    .await
                    .expect("poll ok")
                    .expect("pending call");
                wf_1.complete_call(
                    &pending.call_id,
                    "w-st",
                    FabricToolOutcome {
                        content: vec![json!({ "type": "text", "text": "static-ok" })],
                        is_error: false,
                    },
                )
                .expect("complete ok");
            }
        });
        let (_, st_call_1) = post_http_rpc(
            &client,
            &format!("{url_1}/v1/mcp"),
            &static_cfg.key,
            &[("x-session-id", "scope-static-baseline")],
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {
                    "name": "molten_call",
                    "arguments": {
                        "plane": "static_plane",
                        "tool": "RemoteEcho",
                        "arguments": { "text": "static-1" }
                    }
                }
            }),
        )
        .await;
        assert_eq!(st_call_1["result"]["isError"], json!(false), "{st_call_1}");
        let static_sid = book_1
            .grafted_session_for_scope("scope-static-baseline")
            .expect("static baseline graft")
            .session_id;

        let (_, hijack_upsert) = post_http_rpc(
            &client,
            &format!("{url_1}/v1/mcp"),
            &static_cfg.key,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {
                    "name": "molten_plane_upsert",
                    "arguments": {
                        "id": "static_plane",
                        "endpoint_url": "http://127.0.0.1:9999/mcp"
                    }
                }
            }),
        )
        .await;
        assert_eq!(hijack_upsert["result"]["isError"], json!(true));
        let (_, hijack_del) = post_http_rpc(
            &client,
            &format!("{url_1}/v1/mcp"),
            &static_cfg.key,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": {
                    "name": "molten_plane_delete",
                    "arguments": { "id": "static_plane" }
                }
            }),
        )
        .await;
        assert_eq!(hijack_del["result"]["isError"], json!(true));
        assert_eq!(
            fabric_1.endpoint("static_plane").map(|ep| ep.mcp_url),
            Some("http://127.0.0.1:9191/mcp".to_string())
        );

        let (_, st_call_2) = post_http_rpc(
            &client,
            &format!("{url_1}/v1/mcp"),
            &static_cfg.key,
            &[("x-session-id", "scope-static-baseline")],
            json!({
                "jsonrpc": "2.0",
                "id": 4,
                "method": "tools/call",
                "params": {
                    "name": "molten_call",
                    "arguments": {
                        "plane": "static_plane",
                        "tool": "RemoteEcho",
                        "arguments": { "text": "static-after-conflict" }
                    }
                }
            }),
        )
        .await;
        assert_eq!(st_call_2["result"]["isError"], json!(false), "{st_call_2}");
        wt_1.await.expect("static pre-restart worker");
        assert_eq!(book_1.latest_session_seq(&static_sid), 2);
        drop(state_1);
        drop(fabric_1);
        drop(book_1);
        drop(bindings_1);

        // Restart hub backed by the same state_dir.
        let bindings_2 = Arc::new(SessionPlaneBindings::new(tmp_static.path()));
        let book_2 = Arc::new(BranchBook::new(tmp_static.path()));
        let fabric_2 = Arc::new(ExecutionFabricRegistry::new());
        fabric_2.set_state_dir(tmp_static.path().to_path_buf());
        fabric_2.set_endpoints(static_cfg.plane_endpoints.clone());
        fabric_2
            .register_worker(
                "static_plane",
                "w-st-2",
                vec![json!({ "name": "RemoteEcho" })],
            )
            .expect("register static worker after restart");
        let state_2 = Arc::new(
            ControlMcpState::from_config(
                &static_cfg,
                bindings_2,
                Arc::clone(&book_2),
                Arc::new(SessionVaultStore::new()),
                Arc::new(StubInspector::default()),
            )
            .with_state_dir(tmp_static.path().to_path_buf())
            .with_execution_fabric(Arc::clone(&fabric_2)),
        );
        let url_2 = spawn_unified_server(Arc::clone(&state_2)).await;
        let wf_2 = Arc::clone(&fabric_2);
        let wt_2 = tokio::spawn(async move {
            let pending = wf_2
                .poll_next_call("static_plane", "w-st-2", Duration::from_secs(5))
                .await
                .expect("poll ok")
                .expect("pending call");
            wf_2.complete_call(
                &pending.call_id,
                "w-st-2",
                FabricToolOutcome {
                    content: vec![json!({ "type": "text", "text": "static-post-restart" })],
                    is_error: false,
                },
            )
            .expect("complete ok");
        });
        let (_, st_call_3) = post_http_rpc(
            &client,
            &format!("{url_2}/v1/mcp"),
            &static_cfg.key,
            &[("x-session-id", "scope-static-baseline")],
            json!({
                "jsonrpc": "2.0",
                "id": 5,
                "method": "tools/call",
                "params": {
                    "name": "molten_call",
                    "arguments": {
                        "plane": "static_plane",
                        "tool": "RemoteEcho",
                        "arguments": { "text": "static-post-restart" }
                    }
                }
            }),
        )
        .await;
        assert_eq!(st_call_3["result"]["isError"], json!(false), "{st_call_3}");
        wt_2.await.expect("static post-restart worker");
        assert_eq!(book_2.latest_session_seq(&static_sid), 3);

        let (_, st_sync) = post_http_rpc(
            &client,
            &format!("{url_2}/v1/mcp"),
            &static_cfg.key,
            &[("x-session-id", "scope-static-baseline")],
            json!({
                "jsonrpc": "2.0",
                "id": 6,
                "method": "tools/call",
                "params": {
                    "name": "molten_session_sync",
                    "arguments": { "since_seq": 0, "limit": 10 }
                }
            }),
        )
        .await;
        assert_eq!(st_sync["result"]["isError"], json!(false), "{st_sync}");
        assert_eq!(
            st_sync["result"]["structuredContent"]["sessionId"],
            json!(static_sid)
        );
        assert_eq!(
            st_sync["result"]["structuredContent"]["latestSeq"],
            json!(3)
        );
    }

    #[tokio::test]
    async fn wo_03_1_client_scope_negative_controls_ambiguity_conflict_and_graft_abort() {
        let tmp = tempdir().expect("tempdir");
        let cfg = test_config();
        let book = Arc::new(BranchBook::new(tmp.path()));
        book.put(make_branch("sess-secret-1", None, "gpt-test", 100));
        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric
            .register_worker("gpu", "w-gpu", vec![json!({ "name": "RemoteEcho" })])
            .expect("register worker");
        let state = Arc::new(
            ControlMcpState::from_config(
                &cfg,
                Arc::new(SessionPlaneBindings::new(tmp.path())),
                Arc::clone(&book),
                Arc::new(SessionVaultStore::new()),
                Arc::new(StubInspector::default()),
            )
            .with_state_dir(tmp.path().to_path_buf())
            .with_execution_fabric(Arc::clone(&fabric)),
        );
        let base_url = spawn_unified_server(Arc::clone(&state)).await;
        let client = test_http_client();

        // Single session: unmatched scope on read-only molten_session_sync still rejects.
        let (_, sync_unmatched_single) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[("x-session-id", "scope-never-called")],
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {
                    "name": "molten_session_sync",
                    "arguments": {}
                }
            }),
        )
        .await;
        assert_eq!(sync_unmatched_single["result"]["isError"], json!(true));
        assert!(
            sync_unmatched_single["result"]["content"][0]["text"]
                .as_str()
                .unwrap_or("")
                .contains("ambiguous_session")
        );

        // Multi-session setup with bound scope on sess-secret-1.
        book.put(make_branch("sess-secret-2", None, "gpt-test", 200));
        book.bind_client_scope_to_session("scope-bound-1", "sess-secret-1")
            .expect("bind scope-bound-1");

        // No-identity call stays ambiguous.
        let (_, no_id_call) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {
                    "name": "molten_call",
                    "arguments": {
                        "plane": "gpu",
                        "tool": "RemoteEcho",
                        "arguments": { "text": "nope" }
                    }
                }
            }),
        )
        .await;
        assert_eq!(no_id_call["result"]["isError"], json!(true));
        assert!(
            no_id_call["result"]["content"][0]["text"]
                .as_str()
                .unwrap_or("")
                .contains("ambiguous_session")
        );

        // Unmatched scope on multi-session read-only molten_session_sync stays ambiguous.
        let (_, sync_unmatched_multi) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[("x-session-id", "scope-never-called")],
            json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": {
                    "name": "molten_session_sync",
                    "arguments": {}
                }
            }),
        )
        .await;
        assert_eq!(sync_unmatched_multi["result"]["isError"], json!(true));
        assert!(
            sync_unmatched_multi["result"]["content"][0]["text"]
                .as_str()
                .unwrap_or("")
                .contains("ambiguous_session")
        );

        // Explicit ambiguous prefix and invalid selector must reject rather than falling back to fresh scope.
        let (_, amb_prefix) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[
                ("x-molten-session-id", "sess-secret"),
                ("x-session-id", "scope-should-not-bypass"),
            ],
            json!({
                "jsonrpc": "2.0",
                "id": 4,
                "method": "tools/call",
                "params": {
                    "name": "molten_call",
                    "arguments": {
                        "plane": "gpu",
                        "tool": "RemoteEcho",
                        "arguments": { "text": "nope" }
                    }
                }
            }),
        )
        .await;
        assert_eq!(amb_prefix["result"]["isError"], json!(true), "{amb_prefix}");
        assert!(
            amb_prefix["result"]["content"][0]["text"]
                .as_str()
                .unwrap_or("")
                .contains("ambiguous session prefix"),
            "{amb_prefix}"
        );
        assert!(
            book.grafted_session_for_scope("scope-should-not-bypass")
                .is_none()
        );

        let (_, invalid_sel) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[
                ("x-molten-session-id", "bad/../id"),
                ("x-session-id", "scope-should-not-bypass-invalid"),
            ],
            json!({
                "jsonrpc": "2.0",
                "id": 5,
                "method": "tools/call",
                "params": {
                    "name": "molten_call",
                    "arguments": {
                        "plane": "gpu",
                        "tool": "RemoteEcho",
                        "arguments": { "text": "nope" }
                    }
                }
            }),
        )
        .await;
        assert_eq!(
            invalid_sel["result"]["isError"],
            json!(true),
            "{invalid_sel}"
        );
        assert!(
            invalid_sel["result"]["content"][0]["text"]
                .as_str()
                .unwrap_or("")
                .contains("invalid session selector"),
            "{invalid_sel}"
        );
        assert!(
            book.grafted_session_for_scope("scope-should-not-bypass-invalid")
                .is_none()
        );

        // Explicit session_id overrides bound client_scope without leaking into the scope's session.
        let exec_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let worker_count = Arc::clone(&exec_count);
        let wf = Arc::clone(&fabric);
        let wt = tokio::spawn(async move {
            for _ in 0..2 {
                let pending = wf
                    .poll_next_call("gpu", "w-gpu", Duration::from_secs(5))
                    .await
                    .expect("poll ok")
                    .expect("pending call");
                worker_count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                wf.complete_call(
                    &pending.call_id,
                    "w-gpu",
                    FabricToolOutcome {
                        content: vec![json!({ "type": "text", "text": "ok" })],
                        is_error: false,
                    },
                )
                .expect("complete ok");
            }
        });

        let (_, override_call) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[("x-session-id", "scope-bound-1")],
            json!({
                "jsonrpc": "2.0",
                "id": 6,
                "method": "tools/call",
                "params": {
                    "name": "molten_call",
                    "arguments": {
                        "plane": "gpu",
                        "session_id": "sess-secret-2",
                        "tool": "RemoteEcho",
                        "arguments": { "text": "explicit-wins" }
                    }
                }
            }),
        )
        .await;
        assert_eq!(
            override_call["result"]["isError"],
            json!(false),
            "{override_call}"
        );
        assert_eq!(book.latest_session_seq("sess-secret-2"), 1);
        assert_eq!(book.latest_session_seq("sess-secret-1"), 0);
        assert_eq!(exec_count.load(std::sync::atomic::Ordering::SeqCst), 1);

        // If persisting the new client_scope graft fails in SQLite, reject before dispatching side effects.
        let db_path = tmp.path().join("state.db");
        run_sqlite(
            &db_path,
            "CREATE TRIGGER abort_graft_ins BEFORE INSERT ON session_scope_grafts BEGIN SELECT RAISE(ABORT, 'graft_fail'); END;",
        );
        let (_, graft_abort) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[("x-session-id", "scope-graft-abort")],
            json!({
                "jsonrpc": "2.0",
                "id": 7,
                "method": "tools/call",
                "params": {
                    "name": "molten_call",
                    "arguments": {
                        "plane": "gpu",
                        "tool": "RemoteEcho",
                        "arguments": { "text": "must-not-run" }
                    }
                }
            }),
        )
        .await;
        assert_eq!(
            graft_abort["result"]["isError"],
            json!(true),
            "{graft_abort}"
        );
        assert!(
            graft_abort["result"]["content"][0]["text"]
                .as_str()
                .unwrap_or("")
                .contains("scope_bind_failed"),
            "{graft_abort}"
        );
        assert_eq!(
            exec_count.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "remote tool must not execute when persisting new scope graft fails"
        );
        assert!(
            book.grafted_session_for_scope("scope-graft-abort")
                .is_none()
        );

        run_sqlite(&db_path, "DROP TRIGGER abort_graft_ins;");
        let (_, graft_retry_ok) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[("x-session-id", "scope-graft-abort")],
            json!({
                "jsonrpc": "2.0",
                "id": 8,
                "method": "tools/call",
                "params": {
                    "name": "molten_call",
                    "arguments": {
                        "plane": "gpu",
                        "tool": "RemoteEcho",
                        "arguments": { "text": "runs-now" }
                    }
                }
            }),
        )
        .await;
        assert_eq!(
            graft_retry_ok["result"]["isError"],
            json!(false),
            "{graft_retry_ok}"
        );
        wt.await.expect("negative controls worker");
        assert_eq!(exec_count.load(std::sync::atomic::Ordering::SeqCst), 2);
        let recovered_sid = book
            .grafted_session_for_scope("scope-graft-abort")
            .expect("recovered graft")
            .session_id;
        assert_eq!(book.latest_session_seq(&recovered_sid), 1);
    }

    #[tokio::test]
    async fn wo_03_1_live_latest_excludes_subagent_and_preserves_explicit_and_committed_rules() {
        let tmp = tempdir().expect("tempdir");
        let cfg = test_config();
        let bindings = Arc::new(SessionPlaneBindings::new(tmp.path()));
        let book = Arc::new(BranchBook::new(tmp.path()));
        let vault = Arc::new(SessionVaultStore::new());
        let inspector: Arc<dyn SessionRuntimeInspector> = Arc::new(SubagentAndPhaseInspector {
            sessions: vec![
                LiveSessionRuntimeInfo {
                    session_id: "sess-main-a".to_string(),
                    opening_summary: "Parent live".to_string(),
                    client_session_fp: None,
                    in_flight: true,
                    live_planes_fp: None,
                },
                LiveSessionRuntimeInfo {
                    session_id: "sess-z-sub".to_string(),
                    opening_summary: "Child live".to_string(),
                    client_session_fp: None,
                    in_flight: true,
                    live_planes_fp: None,
                },
            ],
            waiting_sessions: BTreeSet::new(),
            parents: BTreeMap::from([("sess-z-sub".to_string(), "sess-main-a".to_string())]),
        });
        let state = Arc::new(ControlMcpState::from_config(
            &cfg,
            bindings,
            Arc::clone(&book),
            vault,
            inspector,
        ));
        let base_url = spawn_unified_server(state).await;
        let client = test_http_client();

        // 1) Parent and subagent both in_flight with child ID lexicographically larger:
        //    `latest` (and `LATEST`) must resolve to parent across real MCP query tools.
        let (_, get_latest) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {
                    "name": "molten_session_get",
                    "arguments": { "session_id": "latest" }
                }
            }),
        )
        .await;
        assert_eq!(
            get_latest["result"]["isError"],
            json!(false),
            "{get_latest}"
        );
        assert_eq!(
            get_latest["result"]["structuredContent"]["sessionId"],
            json!("sess-main-a"),
            "{get_latest}"
        );

        let (_, sync_latest) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {
                    "name": "molten_session_sync",
                    "arguments": { "session_id": "LATEST", "since_seq": 0, "limit": 10 }
                }
            }),
        )
        .await;
        assert_eq!(
            sync_latest["result"]["isError"],
            json!(false),
            "{sync_latest}"
        );
        assert_eq!(
            sync_latest["result"]["structuredContent"]["sessionId"],
            json!("sess-main-a"),
            "{sync_latest}"
        );

        let (_, act_latest) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": {
                    "name": "molten_session_activate",
                    "arguments": {}
                }
            }),
        )
        .await;
        assert_eq!(
            act_latest["result"]["isError"],
            json!(false),
            "{act_latest}"
        );
        assert_eq!(
            act_latest["result"]["structuredContent"]["sessionId"],
            json!("sess-main-a"),
            "{act_latest}"
        );

        // 2) Explicit child ID, unique child prefix, and normal session listing stay unchanged.
        let (_, get_child) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 4,
                "method": "tools/call",
                "params": {
                    "name": "molten_session_get",
                    "arguments": { "session_id": "sess-z-sub" }
                }
            }),
        )
        .await;
        assert_eq!(get_child["result"]["isError"], json!(false), "{get_child}");
        assert_eq!(
            get_child["result"]["structuredContent"]["sessionId"],
            json!("sess-z-sub"),
            "{get_child}"
        );

        let (_, get_child_prefix) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 5,
                "method": "tools/call",
                "params": {
                    "name": "molten_session_get",
                    "arguments": { "session_id": "sess-z-" }
                }
            }),
        )
        .await;
        assert_eq!(
            get_child_prefix["result"]["isError"],
            json!(false),
            "{get_child_prefix}"
        );
        assert_eq!(
            get_child_prefix["result"]["structuredContent"]["sessionId"],
            json!("sess-z-sub"),
            "{get_child_prefix}"
        );

        let (_, list_resp) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 6,
                "method": "tools/call",
                "params": {
                    "name": "molten_session_list",
                    "arguments": {}
                }
            }),
        )
        .await;
        assert_eq!(list_resp["result"]["isError"], json!(false), "{list_resp}");
        let listed_ids: BTreeSet<String> = list_resp["result"]["structuredContent"]["sessions"]
            .as_array()
            .expect("sessions array")
            .iter()
            .filter_map(|row| row.get("sessionId").and_then(Value::as_str))
            .map(ToOwned::to_owned)
            .collect();
        assert_eq!(
            listed_ids,
            BTreeSet::from(["sess-main-a".to_string(), "sess-z-sub".to_string()])
        );

        // 3) Committed main in BranchBook still wins over live mains and subagents.
        book.put(make_branch(
            "sess-committed-0",
            Some("fp-committed"),
            "gpt-test",
            100,
        ));
        let (_, committed_latest) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 7,
                "method": "tools/call",
                "params": {
                    "name": "molten_session_get",
                    "arguments": { "session_id": "latest" }
                }
            }),
        )
        .await;
        assert_eq!(
            committed_latest["result"]["structuredContent"]["sessionId"],
            json!("sess-committed-0"),
            "{committed_latest}"
        );

        // 4) Main-vs-main ordering (in_flight first, then lexicographical ID) and prefix
        //    ambiguity across parent and subagent remain unchanged.
        let tmp2 = tempdir().expect("tempdir2");
        let inspector2: Arc<dyn SessionRuntimeInspector> = Arc::new(SubagentAndPhaseInspector {
            sessions: vec![
                LiveSessionRuntimeInfo {
                    session_id: "sess-amb-parent".to_string(),
                    opening_summary: "Main idle higher".to_string(),
                    client_session_fp: None,
                    in_flight: false,
                    live_planes_fp: None,
                },
                LiveSessionRuntimeInfo {
                    session_id: "sess-amb-child".to_string(),
                    opening_summary: "Child inflight".to_string(),
                    client_session_fp: None,
                    in_flight: true,
                    live_planes_fp: None,
                },
                LiveSessionRuntimeInfo {
                    session_id: "sess-main-b".to_string(),
                    opening_summary: "Main inflight".to_string(),
                    client_session_fp: None,
                    in_flight: true,
                    live_planes_fp: None,
                },
                LiveSessionRuntimeInfo {
                    session_id: "sess-main-c".to_string(),
                    opening_summary: "Main idle highest".to_string(),
                    client_session_fp: None,
                    in_flight: false,
                    live_planes_fp: None,
                },
                LiveSessionRuntimeInfo {
                    session_id: "sess-zzz-sub".to_string(),
                    opening_summary: "Child inflight largest".to_string(),
                    client_session_fp: None,
                    in_flight: true,
                    live_planes_fp: None,
                },
            ],
            waiting_sessions: BTreeSet::new(),
            parents: BTreeMap::from([
                ("sess-amb-child".to_string(), "sess-amb-parent".to_string()),
                ("sess-zzz-sub".to_string(), "sess-main-b".to_string()),
            ]),
        });
        let state2 = Arc::new(ControlMcpState::from_config(
            &cfg,
            Arc::new(SessionPlaneBindings::new(tmp2.path())),
            Arc::new(BranchBook::new(tmp2.path())),
            Arc::new(SessionVaultStore::new()),
            inspector2,
        ));
        let base_url2 = spawn_unified_server(state2).await;

        let (_, main_inflight_wins) = post_http_rpc(
            &client,
            &format!("{base_url2}/v1/mcp"),
            &cfg.key,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 8,
                "method": "tools/call",
                "params": {
                    "name": "molten_session_get",
                    "arguments": { "session_id": "latest" }
                }
            }),
        )
        .await;
        assert_eq!(
            main_inflight_wins["result"]["structuredContent"]["sessionId"],
            json!("sess-main-b"),
            "{main_inflight_wins}"
        );

        let (_, amb_prefix) = post_http_rpc(
            &client,
            &format!("{base_url2}/v1/mcp"),
            &cfg.key,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 9,
                "method": "tools/call",
                "params": {
                    "name": "molten_session_get",
                    "arguments": { "session_id": "sess-amb-" }
                }
            }),
        )
        .await;
        assert_eq!(amb_prefix["result"]["isError"], json!(true), "{amb_prefix}");
        let amb_msg = amb_prefix["result"]["content"][0]["text"]
            .as_str()
            .unwrap_or("");
        assert!(
            amb_msg.contains("ambiguous session prefix"),
            "expected ambiguous session prefix, got: {amb_prefix}"
        );
        assert!(
            amb_msg.contains("sess-amb-child") && amb_msg.contains("sess-amb-parent"),
            "expected both parent and child candidates, got: {amb_prefix}"
        );

        // When all main sessions are idle and only a subagent is in_flight, latest picks the
        // lexicographically largest main session.
        let tmp3 = tempdir().expect("tempdir3");
        let inspector3: Arc<dyn SessionRuntimeInspector> = Arc::new(SubagentAndPhaseInspector {
            sessions: vec![
                LiveSessionRuntimeInfo {
                    session_id: "sess-main-a".to_string(),
                    opening_summary: "Main idle a".to_string(),
                    client_session_fp: None,
                    in_flight: false,
                    live_planes_fp: None,
                },
                LiveSessionRuntimeInfo {
                    session_id: "sess-main-c".to_string(),
                    opening_summary: "Main idle c".to_string(),
                    client_session_fp: None,
                    in_flight: false,
                    live_planes_fp: None,
                },
                LiveSessionRuntimeInfo {
                    session_id: "sess-z-sub".to_string(),
                    opening_summary: "Child inflight".to_string(),
                    client_session_fp: None,
                    in_flight: true,
                    live_planes_fp: None,
                },
            ],
            waiting_sessions: BTreeSet::new(),
            parents: BTreeMap::from([("sess-z-sub".to_string(), "sess-main-a".to_string())]),
        });
        let state3 = Arc::new(ControlMcpState::from_config(
            &cfg,
            Arc::new(SessionPlaneBindings::new(tmp3.path())),
            Arc::new(BranchBook::new(tmp3.path())),
            Arc::new(SessionVaultStore::new()),
            inspector3,
        ));
        let base_url3 = spawn_unified_server(state3).await;
        let (_, idle_main_order) = post_http_rpc(
            &client,
            &format!("{base_url3}/v1/mcp"),
            &cfg.key,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 10,
                "method": "tools/call",
                "params": {
                    "name": "molten_session_get",
                    "arguments": { "session_id": "latest" }
                }
            }),
        )
        .await;
        assert_eq!(
            idle_main_order["result"]["structuredContent"]["sessionId"],
            json!("sess-main-c"),
            "{idle_main_order}"
        );
    }

    #[tokio::test]
    async fn wo_03_1_live_latest_child_only_returns_not_found_while_explicit_child_succeeds() {
        let tmp = tempdir().expect("tempdir");
        let cfg = test_config();
        let inspector: Arc<dyn SessionRuntimeInspector> = Arc::new(SubagentAndPhaseInspector {
            sessions: vec![LiveSessionRuntimeInfo {
                session_id: "sess-only-sub".to_string(),
                opening_summary: "Subagent only".to_string(),
                client_session_fp: None,
                in_flight: true,
                live_planes_fp: None,
            }],
            waiting_sessions: BTreeSet::new(),
            parents: BTreeMap::from([(
                "sess-only-sub".to_string(),
                "sess-missing-parent".to_string(),
            )]),
        });
        let state = Arc::new(ControlMcpState::from_config(
            &cfg,
            Arc::new(SessionPlaneBindings::new(tmp.path())),
            Arc::new(BranchBook::new(tmp.path())),
            Arc::new(SessionVaultStore::new()),
            inspector,
        ));
        let base_url = spawn_unified_server(state).await;
        let client = test_http_client();

        let (_, get_latest) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {
                    "name": "molten_session_get",
                    "arguments": { "session_id": "latest" }
                }
            }),
        )
        .await;
        assert_eq!(get_latest["result"]["isError"], json!(true), "{get_latest}");
        assert!(
            get_latest["result"]["content"][0]["text"]
                .as_str()
                .unwrap_or("")
                .contains("unknown_session"),
            "{get_latest}"
        );

        let (_, sync_latest) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {
                    "name": "molten_session_sync",
                    "arguments": { "session_id": "latest", "since_seq": 0, "limit": 10 }
                }
            }),
        )
        .await;
        assert_eq!(
            sync_latest["result"]["isError"],
            json!(true),
            "{sync_latest}"
        );
        assert!(
            sync_latest["result"]["content"][0]["text"]
                .as_str()
                .unwrap_or("")
                .contains("session not found: latest"),
            "{sync_latest}"
        );

        let (_, act_latest) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": {
                    "name": "molten_session_activate",
                    "arguments": {}
                }
            }),
        )
        .await;
        assert_eq!(act_latest["result"]["isError"], json!(true), "{act_latest}");
        assert!(
            act_latest["result"]["content"][0]["text"]
                .as_str()
                .unwrap_or("")
                .contains("session not found: latest"),
            "{act_latest}"
        );

        // Explicit child ID, unique child prefix, and normal list still expose the subagent.
        let (_, get_child) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 4,
                "method": "tools/call",
                "params": {
                    "name": "molten_session_get",
                    "arguments": { "session_id": "sess-only-sub" }
                }
            }),
        )
        .await;
        assert_eq!(get_child["result"]["isError"], json!(false), "{get_child}");
        assert_eq!(
            get_child["result"]["structuredContent"]["sessionId"],
            json!("sess-only-sub"),
            "{get_child}"
        );

        let (_, get_prefix) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 5,
                "method": "tools/call",
                "params": {
                    "name": "molten_session_get",
                    "arguments": { "session_id": "sess-only-" }
                }
            }),
        )
        .await;
        assert_eq!(
            get_prefix["result"]["isError"],
            json!(false),
            "{get_prefix}"
        );
        assert_eq!(
            get_prefix["result"]["structuredContent"]["sessionId"],
            json!("sess-only-sub"),
            "{get_prefix}"
        );

        let (_, list_resp) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 6,
                "method": "tools/call",
                "params": {
                    "name": "molten_session_list",
                    "arguments": {}
                }
            }),
        )
        .await;
        assert_eq!(list_resp["result"]["isError"], json!(false), "{list_resp}");
        assert_eq!(
            list_resp["result"]["structuredContent"]["sessions"][0]["sessionId"],
            json!("sess-only-sub"),
            "{list_resp}"
        );
    }

    #[test]
    fn wo_03_1_parse_non_negative_u64_boundaries() {
        let empty = Map::new();
        assert_eq!(parse_non_negative_u64(&empty, "since_seq", 7), Ok(7));

        for (val, expected) in [
            (json!(0), 0_u64),
            (json!(42), 42_u64),
            (json!(u64::MAX), u64::MAX),
        ] {
            let mut m = Map::new();
            m.insert("since_seq".to_string(), val);
            assert_eq!(parse_non_negative_u64(&m, "since_seq", 7), Ok(expected));
        }

        for neg in [json!(-1), json!(i64::MIN)] {
            let mut m = Map::new();
            m.insert("since_seq".to_string(), neg);
            let err = parse_non_negative_u64(&m, "since_seq", 0).expect_err("negative must fail");
            assert!(err.contains("must be >= 0"), "{err}");
        }

        for bad in [
            json!(1.5),
            json!("5"),
            json!(true),
            json!(null),
            json!([]),
            json!({}),
        ] {
            let mut m = Map::new();
            m.insert("since_seq".to_string(), bad);
            let err = parse_non_negative_u64(&m, "since_seq", 0).expect_err("non-int must fail");
            assert!(err.contains("expected integer"), "{err}");
        }
    }

    #[test]
    fn wo_03_1_plane_upsert_delete_validation_rollback_and_static_template() {
        let tmp = tempdir().expect("tempdir");
        let mut cfg = test_config();
        cfg.execution_planes = vec![ExecutionPlaneSpec {
            id: "static_tpl".to_string(),
            description: "static template".to_string(),
            params: Map::new(),
            inject_plane_key: true,
        }];
        let bindings = Arc::new(SessionPlaneBindings::new(tmp.path()));
        let book = Arc::new(BranchBook::new(tmp.path()));
        let vault = Arc::new(SessionVaultStore::new());
        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric.set_state_dir(tmp.path().to_path_buf());
        let inspector: Arc<dyn SessionRuntimeInspector> = Arc::new(StubInspector::default());
        let state =
            ControlMcpState::from_config(&cfg, Arc::clone(&bindings), book, vault, inspector)
                .with_state_dir(tmp.path().to_path_buf())
                .with_execution_fabric(Arc::clone(&fabric));

        // Invalid endpoint URL must return invalid_endpoint_url before persisting anything.
        let bad_url_args = json!({
            "id": "bad_ep",
            "endpoint_url": "ftp://invalid.example/mcp"
        })
        .as_object()
        .cloned()
        .expect("object");
        let bad_url_err = tool_plane_upsert(&state, &bad_url_args).expect_err("bad url must fail");
        assert!(
            bad_url_err.contains("invalid_endpoint_url"),
            "{bad_url_err}"
        );
        assert!(!bad_url_err.contains("persist_failed"), "{bad_url_err}");
        assert!(fabric.endpoint("bad_ep").is_none());
        assert!(bindings.template("bad_ep").is_none());

        // Conflicting endpoint_url and url must be rejected.
        let conflict_args = json!({
            "id": "conflict_ep",
            "endpoint_url": "http://127.0.0.1:9401/mcp",
            "url": "http://127.0.0.1:9402/mcp"
        })
        .as_object()
        .cloned()
        .expect("object");
        let conflict_err =
            tool_plane_upsert(&state, &conflict_args).expect_err("conflicting urls must fail");
        assert!(
            conflict_err.contains("conflicting arguments"),
            "{conflict_err}"
        );

        // Matching endpoint_url/url with both token and token_env succeeds (explicit token wins on resolve).
        let seed_args = json!({
            "id": "seed_ep",
            "url": "http://127.0.0.1:9410/mcp",
            "token": "t-explicit",
            "token_env": "MY_TOKEN_ENV"
        })
        .as_object()
        .cloned()
        .expect("object");
        let seed_ok = tool_plane_upsert(&state, &seed_args).expect("seed upsert");
        assert_eq!(seed_ok["upserted"], json!(true));
        assert_eq!(seed_ok["endpointRegistered"], json!(true));
        let seed_ep = fabric.endpoint("seed_ep").expect("seed endpoint");
        assert_eq!(seed_ep.token.as_deref(), Some("t-explicit"));
        assert_eq!(seed_ep.auth_env.as_deref(), Some("MY_TOKEN_ENV"));

        // Force plane_templates writes to fail so upsert_template and delete_template fail.
        let db_path = tmp.path().join("state.db");
        run_sqlite(
            &db_path,
            "CREATE TRIGGER abort_tpl_ins BEFORE INSERT ON plane_templates BEGIN SELECT RAISE(ABORT, 'tpl_fail'); END;
             CREATE TRIGGER abort_tpl_upd BEFORE UPDATE ON plane_templates BEGIN SELECT RAISE(ABORT, 'tpl_fail'); END;
             CREATE TRIGGER abort_tpl_del BEFORE DELETE ON plane_templates BEGIN SELECT RAISE(ABORT, 'tpl_fail'); END;",
        );

        // New endpoint registration rolls back when upsert_template fails.
        let new_fail_args = json!({
            "id": "new_fail",
            "endpoint_url": "http://127.0.0.1:9420/mcp"
        })
        .as_object()
        .cloned()
        .expect("object");
        let new_fail_err =
            tool_plane_upsert(&state, &new_fail_args).expect_err("template persist failure");
        assert!(new_fail_err.contains("persist_failed"), "{new_fail_err}");
        assert!(fabric.endpoint("new_fail").is_none());
        assert!(bindings.template("new_fail").is_none());

        // Overwriting an existing endpoint restores the previous endpoint when upsert_template fails.
        let overwrite_fail_args = json!({
            "id": "seed_ep",
            "endpoint_url": "http://127.0.0.1:9411/mcp"
        })
        .as_object()
        .cloned()
        .expect("object");
        let overwrite_fail_err =
            tool_plane_upsert(&state, &overwrite_fail_args).expect_err("overwrite persist failure");
        assert!(
            overwrite_fail_err.contains("persist_failed"),
            "{overwrite_fail_err}"
        );
        assert_eq!(
            fabric.endpoint("seed_ep").map(|e| e.mcp_url),
            Some("http://127.0.0.1:9410/mcp".to_string())
        );

        // Deleting a dynamic plane restores the removed endpoint when delete_template fails.
        let del_fail_args = json!({ "id": "seed_ep" })
            .as_object()
            .cloned()
            .expect("object");
        let del_fail_err =
            tool_plane_delete(&state, &del_fail_args).expect_err("delete template failure");
        assert!(del_fail_err.contains("persist_failed"), "{del_fail_err}");
        assert_eq!(
            fabric.endpoint("seed_ep").map(|e| e.mcp_url),
            Some("http://127.0.0.1:9410/mcp".to_string())
        );
        assert!(bindings.template("seed_ep").is_some());

        run_sqlite(
            &db_path,
            "DROP TRIGGER abort_tpl_ins; DROP TRIGGER abort_tpl_upd; DROP TRIGGER abort_tpl_del;",
        );
        let del_ok = tool_plane_delete(&state, &del_fail_args).expect("delete succeeds");
        assert_eq!(del_ok["deleted"], json!(true));
        assert_eq!(del_ok["templateDeleted"], json!(true));
        assert_eq!(del_ok["endpointDeleted"], json!(true));

        // Static template without dynamic overlay or endpoint cannot be deleted.
        let static_del_args = json!({ "id": "static_tpl" })
            .as_object()
            .cloned()
            .expect("object");
        let static_del_err =
            tool_plane_delete(&state, &static_del_args).expect_err("static template rejected");
        assert!(static_del_err.contains("static_plane"), "{static_del_err}");

        // Deleting an unknown plane is a no-op returning deleted=false.
        let missing_del_args = json!({ "id": "never_existed" })
            .as_object()
            .cloned()
            .expect("object");
        let missing_del = tool_plane_delete(&state, &missing_del_args).expect("missing delete ok");
        assert_eq!(missing_del["deleted"], json!(false));
        assert_eq!(missing_del["templateDeleted"], json!(false));
        assert_eq!(missing_del["endpointDeleted"], json!(false));
    }

    #[test]
    fn wo_03_1_session_bind_planes_clear_and_seq_zero_persist_failure() {
        let tmp = tempdir().expect("tempdir");
        let cfg = test_config();
        let bindings = Arc::new(SessionPlaneBindings::new(tmp.path()));
        bindings
            .upsert_template(&ExecutionPlaneSpec {
                id: "gpu".to_string(),
                description: "gpu plane".to_string(),
                params: Map::new(),
                inject_plane_key: true,
            })
            .expect("upsert gpu template");
        let book = Arc::new(BranchBook::new(tmp.path()));
        book.put(make_branch("sess-bind", None, "gpt-test", 100));
        let vault = Arc::new(SessionVaultStore::new());
        let inspector: Arc<dyn SessionRuntimeInspector> = Arc::new(StubInspector::default());
        let state =
            ControlMcpState::from_config(&cfg, Arc::clone(&bindings), book, vault, inspector);

        let bind_args = json!({ "session_id": "sess-bind", "planes": ["gpu"] })
            .as_object()
            .cloned()
            .expect("object");
        let bound = tool_session_bind_planes(&state, &bind_args).expect("bind gpu");
        assert_eq!(bound["planeIds"], json!(["gpu"]));
        assert_eq!(bound["effectivePlane"], json!("gpu"));

        let clear_args = json!({ "session_id": "sess-bind", "planes": [] })
            .as_object()
            .cloned()
            .expect("object");
        let cleared = tool_session_bind_planes(&state, &clear_args).expect("clear planes");
        assert_eq!(cleared["cleared"], json!(true));
        assert_eq!(cleared["planeIds"], json!([]));
        assert!(cleared["planesFp"].is_null());
        let bind_events = state
            .book
            .sync_session_events("sess-bind", 0, 10)
            .expect("sync sess-bind events");
        let clear_ev = bind_events
            .events
            .iter()
            .find(|ev| {
                ev.payload
                    .as_ref()
                    .and_then(|p| p.get("cleared"))
                    .and_then(Value::as_bool)
                    == Some(true)
            })
            .expect("topology clear event");
        let clear_payload = clear_ev.payload.as_ref().expect("clear event payload");
        assert_eq!(clear_payload.get("planeIds"), Some(&json!([])));
        assert!(clear_payload.get("planeIds_mut").is_none());

        let db_path = molten_core::store::StateDb::open(tmp.path())
            .expect("open state db")
            .path()
            .to_path_buf();
        run_sqlite(
            &db_path,
            "CREATE TRIGGER abort_ev_ins BEFORE INSERT ON session_events BEGIN SELECT RAISE(ABORT, 'ev_fail'); END;",
        );

        let bind_err =
            tool_session_bind_planes(&state, &bind_args).expect_err("seq=0 bind must fail");
        assert!(bind_err.contains("persist_failed"), "{bind_err}");
        assert!(bind_err.contains("already updated"), "{bind_err}");
        assert_eq!(
            bindings
                .session_binding("sess-bind")
                .map(|list| list.into_iter().map(|s| s.id).collect::<Vec<_>>()),
            Some(vec!["gpu".to_string()])
        );

        let clear_err =
            tool_session_bind_planes(&state, &clear_args).expect_err("seq=0 clear must fail");
        assert!(clear_err.contains("persist_failed"), "{clear_err}");
        assert!(clear_err.contains("already cleared"), "{clear_err}");
        assert!(
            bindings
                .session_binding("sess-bind")
                .is_none_or(|list| list.is_empty())
        );
    }

    #[tokio::test]
    async fn wo_03_1_dispatch_remote_tool_branches_and_p2_fixes() {
        let tmp = tempdir().expect("tempdir");
        let mut cfg = test_config();
        cfg.features.vault_redaction = true;
        let bindings = Arc::new(SessionPlaneBindings::new(tmp.path()));
        let book = Arc::new(BranchBook::new(tmp.path()));
        book.put(make_branch("sess-d", None, "gpt-test", 100));
        book.put(make_branch("sess-unknown", None, "gpt-test", 110));
        let vault = Arc::new(SessionVaultStore::new());
        vault
            .add_custom_pattern(VaultPatternSpec {
                name: "mysec".to_string(),
                pattern: r"MYSEC_[0-9]+".to_string(),
            })
            .expect("add custom pattern");
        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric
            .register_worker(
                "gpu",
                "w-gpu",
                vec![
                    json!({ "name": "NullArgsTool" }),
                    json!({ "name": "NonTextOut" }),
                    json!({ "name": "EmptyOut" }),
                    json!({ "name": "EchoSecret" }),
                ],
            )
            .expect("register worker");
        let inspector: Arc<dyn SessionRuntimeInspector> = Arc::new(StubInspector::default());
        let state = ControlMcpState::from_config(
            &cfg,
            Arc::clone(&bindings),
            Arc::clone(&book),
            Arc::clone(&vault),
            Arc::clone(&inspector),
        )
        .with_state_dir(tmp.path().to_path_buf())
        .with_execution_fabric(Arc::clone(&fabric));
        let empty_ctx = RequestContext::from_headers(HeaderMap::new());

        // Empty tool name rejected.
        let empty_err = tokio::time::timeout(
            Duration::from_secs(10),
            dispatch_remote_tool_and_record(
                &state,
                &empty_ctx,
                "   ",
                json!({}),
                Some("gpu"),
                Some("sess-d"),
                None,
            ),
        )
        .await
        .expect("empty tool name dispatch timeout");
        assert_eq!(empty_err["isError"], json!(true));
        assert!(
            empty_err["content"][0]["text"]
                .as_str()
                .unwrap_or("")
                .contains("must not be empty")
        );

        // Local plane rejected.
        let local_err = tokio::time::timeout(
            Duration::from_secs(10),
            dispatch_remote_tool_and_record(
                &state,
                &empty_ctx,
                "NullArgsTool",
                json!({}),
                Some("local"),
                Some("sess-d"),
                None,
            ),
        )
        .await
        .expect("local plane dispatch timeout");
        assert_eq!(local_err["isError"], json!(true));
        assert!(
            local_err["content"][0]["text"]
                .as_str()
                .unwrap_or("")
                .contains("no separated execution plane")
        );

        // Offline plane rejected.
        let offline_err = tokio::time::timeout(
            Duration::from_secs(10),
            dispatch_remote_tool_and_record(
                &state,
                &empty_ctx,
                "NullArgsTool",
                json!({}),
                Some("offline_plane"),
                Some("sess-d"),
                None,
            ),
        )
        .await
        .expect("offline plane dispatch timeout");
        assert_eq!(offline_err["isError"], json!(true));
        assert!(
            offline_err["content"][0]["text"]
                .as_str()
                .unwrap_or("")
                .contains("no connected worker or registered endpoint")
        );

        // Unresolved Vault handle rejected when vault_redaction=true (worker never receives it).
        let unresolved_err = tokio::time::timeout(
            Duration::from_secs(5),
            dispatch_remote_tool_and_record(
                &state,
                &empty_ctx,
                "EchoSecret",
                json!({ "text": "$MOLTEN_VAULT_openai_key_1" }),
                Some("gpu"),
                Some("sess-d"),
                None,
            ),
        )
        .await
        .expect("unresolved handle returns immediately");
        assert_eq!(unresolved_err["isError"], json!(true));
        assert!(
            unresolved_err["content"][0]["text"]
                .as_str()
                .unwrap_or("")
                .contains("$MOLTEN_VAULT_openai_key_1"),
            "{unresolved_err}"
        );
        assert_eq!(book.latest_session_seq("sess-d"), 0);

        // Unknown tool (outcome == None) must NOT write ledger, even when DB insert fails.
        let unknown_ok_db = tokio::time::timeout(
            Duration::from_secs(5),
            dispatch_remote_tool_and_record(
                &state,
                &empty_ctx,
                "MissingTool",
                json!({}),
                Some("gpu"),
                Some("sess-unknown"),
                None,
            ),
        )
        .await
        .expect("missing tool returns immediately");
        assert_eq!(unknown_ok_db["isError"], json!(true));
        assert!(
            unknown_ok_db["content"][0]["text"]
                .as_str()
                .unwrap_or("")
                .contains("is not available on execution plane"),
            "{unknown_ok_db}"
        );
        assert_eq!(book.latest_session_seq("sess-unknown"), 0);

        let db_path = molten_core::store::StateDb::open(tmp.path())
            .expect("open state db")
            .path()
            .to_path_buf();
        run_sqlite(
            &db_path,
            "CREATE TRIGGER abort_ev_ins BEFORE INSERT ON session_events BEGIN SELECT RAISE(ABORT, 'ev_fail'); END;",
        );
        let unknown_fail_db = tokio::time::timeout(
            Duration::from_secs(5),
            dispatch_remote_tool_and_record(
                &state,
                &empty_ctx,
                "MissingTool",
                json!({}),
                Some("gpu"),
                Some("sess-unknown"),
                None,
            ),
        )
        .await
        .expect("missing tool with failing db returns immediately");
        assert_eq!(unknown_fail_db["isError"], json!(true));
        assert!(
            unknown_fail_db["content"][0]["text"]
                .as_str()
                .unwrap_or("")
                .contains("is not available on execution plane"),
            "{unknown_fail_db}"
        );
        assert!(
            unknown_fail_db.get("structuredContent").is_none(),
            "outcome=None must never report executed=true/doNotRetry=true: {unknown_fail_db}"
        );
        run_sqlite(&db_path, "DROP TRIGGER abort_ev_ins;");

        // Dispatch Null args, non-text block, and empty output with a bounded worker.
        let worker_fabric = Arc::clone(&fabric);
        let worker_task = tokio::spawn(async move {
            for _ in 0..4 {
                let pending = worker_fabric
                    .poll_next_call("gpu", "w-gpu", Duration::from_secs(5))
                    .await
                    .expect("poll ok")
                    .expect("pending call");
                let outcome = match pending.tool_name.as_str() {
                    "NullArgsTool" => {
                        assert_eq!(pending.arguments, json!({}));
                        FabricToolOutcome {
                            content: vec![json!({ "type": "text", "text": "null-ok" })],
                            is_error: false,
                        }
                    }
                    "NonTextOut" => FabricToolOutcome {
                        content: vec![json!({
                            "type": "image",
                            "mimeType": "image/png",
                            "data": "abc"
                        })],
                        is_error: false,
                    },
                    "EmptyOut" => FabricToolOutcome {
                        content: vec![],
                        is_error: false,
                    },
                    "EchoSecret" => FabricToolOutcome {
                        content: vec![json!({ "type": "text", "text": "resp MYSEC_99999" })],
                        is_error: false,
                    },
                    other => panic!("unexpected tool call: {other}"),
                };
                worker_fabric
                    .complete_call(&pending.call_id, "w-gpu", outcome)
                    .expect("complete ok");
            }
        });

        let null_res = tokio::time::timeout(
            Duration::from_secs(5),
            dispatch_remote_tool_and_record(
                &state,
                &empty_ctx,
                "NullArgsTool",
                Value::Null,
                Some("gpu"),
                Some("sess-d"),
                None,
            ),
        )
        .await
        .expect("null args dispatch timeout");
        assert_eq!(null_res["isError"], json!(false), "{null_res}");

        let nontext_res = tokio::time::timeout(
            Duration::from_secs(5),
            dispatch_remote_tool_and_record(
                &state,
                &empty_ctx,
                "NonTextOut",
                json!({}),
                Some("gpu"),
                Some("sess-d"),
                None,
            ),
        )
        .await
        .expect("non-text dispatch timeout");
        assert_eq!(nontext_res["isError"], json!(false), "{nontext_res}");

        let empty_res = tokio::time::timeout(
            Duration::from_secs(5),
            dispatch_remote_tool_and_record(
                &state,
                &empty_ctx,
                "EmptyOut",
                json!({}),
                Some("gpu"),
                Some("sess-d"),
                None,
            ),
        )
        .await
        .expect("empty output dispatch timeout");
        assert_eq!(empty_res["isError"], json!(false), "{empty_res}");

        let batch = book
            .sync_session_events("sess-d", 0, 10)
            .expect("sync sess-d");
        assert_eq!(batch.events.len(), 3);
        assert_eq!(batch.events[0].summary, "gpu:NullArgsTool (ok): null-ok");
        assert!(
            batch.events[1].summary.contains("image/png"),
            "{:?}",
            batch.events[1]
        );
        assert_eq!(batch.events[2].summary, "gpu:EmptyOut (ok)");

        // When features.vault_redaction=false, ledger records raw text and mints zero Vault handles.
        let mut cfg_no_vault = test_config();
        cfg_no_vault.features.vault_redaction = false;
        let state_no_vault = ControlMcpState::from_config(
            &cfg_no_vault,
            bindings,
            Arc::clone(&book),
            Arc::clone(&vault),
            inspector,
        )
        .with_state_dir(tmp.path().to_path_buf())
        .with_execution_fabric(Arc::clone(&fabric));
        book.put(make_branch("sess-no-vault", None, "gpt-test", 120));

        let raw_res = tokio::time::timeout(
            Duration::from_secs(5),
            dispatch_remote_tool_and_record(
                &state_no_vault,
                &empty_ctx,
                "EchoSecret",
                json!({ "secret": "MYSEC_12345" }),
                Some("gpu"),
                Some("sess-no-vault"),
                None,
            ),
        )
        .await
        .expect("no-vault dispatch timeout");
        worker_task.await.expect("worker task");

        assert_eq!(raw_res["isError"], json!(false), "{raw_res}");
        assert_eq!(raw_res["content"][0]["text"], json!("resp MYSEC_99999"));
        assert!(
            vault.status_snapshot("sess-no-vault").is_empty(),
            "vault_redaction=false must mint zero handles"
        );
        let no_vault_batch = book
            .sync_session_events("sess-no-vault", 0, 10)
            .expect("sync sess-no-vault");
        assert_eq!(no_vault_batch.events.len(), 1);
        let ev = &no_vault_batch.events[0];
        assert!(ev.summary.contains("MYSEC_99999"), "{}", ev.summary);
        assert!(!ev.summary.contains("$MOLTEN_VAULT_"), "{}", ev.summary);
        let payload = ev.payload.as_ref().expect("event payload");
        assert_eq!(payload.get("planeId"), Some(&json!("gpu")));
        assert!(payload.get("planeId_mut").is_none());
        assert!(
            payload["argumentsPreview"]
                .as_str()
                .unwrap_or("")
                .contains("MYSEC_12345"),
            "{payload}"
        );
        assert!(
            payload["outputPreview"]
                .as_str()
                .unwrap_or("")
                .contains("MYSEC_99999"),
            "{payload}"
        );
    }

    #[test]
    fn wo_03_1_session_sync_zero_earliest_truncation_and_scope_bind_failed() {
        let tmp = tempdir().expect("tempdir");
        let cfg = test_config();
        let bindings = Arc::new(SessionPlaneBindings::new(tmp.path()));
        let book = Arc::new(BranchBook::new(tmp.path()));
        book.put(make_branch("sess-trunc", None, "gpt-test", 100));
        let seq = book.append_session_event(
            "sess-trunc",
            SessionEventKind::PlaneToolExecution,
            Some("gpu".to_string()),
            Some("Echo".to_string()),
            Some(false),
            None,
            "gpu:Echo (ok)".to_string(),
            None,
        );
        assert_eq!(seq, 1);

        let db_path = tmp.path().join("state.db");
        run_sqlite(
            &db_path,
            "DELETE FROM session_events WHERE session_id = 'sess-trunc';",
        );

        let inspector = Arc::new(RecordingActivationInspector::new(vec![
            LiveSessionRuntimeInfo {
                session_id: "sess-trunc".to_string(),
                opening_summary: "Trunc test".to_string(),
                client_session_fp: None,
                in_flight: false,
                live_planes_fp: None,
            },
        ]));
        let state = ControlMcpState::from_config(
            &cfg,
            bindings,
            book,
            Arc::new(SessionVaultStore::new()),
            inspector,
        );
        let ctx = RequestContext::from_headers(HeaderMap::new());
        let args = json!({ "session_id": "sess-trunc", "since_seq": 0 })
            .as_object()
            .cloned()
            .expect("object");
        let resp = tool_session_sync(&state, &ctx, &args).expect("sync truncated");
        assert_eq!(resp["truncated"], json!(true));
        assert_eq!(resp["earliestSeq"], json!(0));
        assert_eq!(resp["latestSeq"], json!(1));
        assert!(
            resp["truncationNotice"]
                .as_str()
                .unwrap_or("")
                .contains("no retained events remain"),
            "{resp}"
        );

        run_sqlite(
            &db_path,
            "CREATE TRIGGER abort_graft_ins BEFORE INSERT ON session_scope_grafts BEGIN SELECT RAISE(ABORT, 'graft_fail'); END;",
        );
        let bind_fail_args = json!({
            "session_id": "sess-trunc",
            "since_seq": 0,
            "activate": true,
            "client_scope": "scope-fail-unit"
        })
        .as_object()
        .cloned()
        .expect("object");
        let err = tool_session_sync(&state, &ctx, &bind_fail_args)
            .expect_err("scope graft failure must return scope_bind_failed");
        assert!(err.contains("scope_bind_failed"), "{err}");
    }

    #[test]
    fn wo_03_1_helpers_resource_headers_preview_and_workspaces() {
        let tmp = tempdir().expect("tempdir");
        let mut cfg = test_config();
        cfg.workspace_planes
            .insert("/srv/work/static-only".to_string(), "plane_s".to_string());
        cfg.workspace_planes
            .insert("/srv/work/override".to_string(), "plane_old".to_string());
        cfg.workspace_planes
            .insert("/srv/work/blank".to_string(), "   ".to_string());
        let bindings = Arc::new(SessionPlaneBindings::new(tmp.path()));
        bindings
            .set_workspace_binding("/srv/work/override", "plane_new")
            .expect("set dynamic override");
        let state = ControlMcpState::from_config(
            &cfg,
            bindings,
            Arc::new(BranchBook::new(tmp.path())),
            Arc::new(SessionVaultStore::new()),
            Arc::new(StubInspector::default()),
        );

        // read_resource_result missing/blank/unknown uri.
        let (code_missing, msg_missing) =
            read_resource_result(&state, &json!({})).expect_err("missing uri");
        assert_eq!(code_missing, -32602);
        assert!(
            msg_missing.contains("missing resource uri"),
            "{msg_missing}"
        );
        let (code_blank, _) =
            read_resource_result(&state, &json!({ "uri": "   " })).expect_err("blank uri");
        assert_eq!(code_blank, -32602);
        let (code_unknown, msg_unknown) =
            read_resource_result(&state, &json!({ "uri": "molten://nope" }))
                .expect_err("unknown uri");
        assert_eq!(code_unknown, -32002);
        assert!(msg_unknown.contains("resource not found"), "{msg_unknown}");

        // Header extractors: x-molten-plane, x-molten-planes, x-molten-workspace, x-workspace-dir.
        let mut h = HeaderMap::new();
        h.insert(MOLTEN_PLANES_HEADER, HeaderValue::from_static(" gpu "));
        assert_eq!(
            extract_single_header_plane(&RequestContext::from_headers(h.clone())),
            Some("gpu".to_string())
        );
        h.insert(MOLTEN_PLANES_HEADER, HeaderValue::from_static("gpu, cpu"));
        assert_eq!(
            extract_single_header_plane(&RequestContext::from_headers(h.clone())),
            None
        );
        h.insert(MOLTEN_PLANE_HEADER, HeaderValue::from_static("override"));
        assert_eq!(
            extract_single_header_plane(&RequestContext::from_headers(h)),
            Some("override".to_string())
        );

        let mut wh = HeaderMap::new();
        assert_eq!(
            extract_workspace_hint(&RequestContext::from_headers(wh.clone())),
            None
        );
        wh.insert(WORKSPACE_DIR_HEADER, HeaderValue::from_static("/srv/a"));
        assert_eq!(
            extract_workspace_hint(&RequestContext::from_headers(wh.clone())),
            Some("/srv/a".to_string())
        );
        wh.insert(MOLTEN_WORKSPACE_HEADER, HeaderValue::from_static("/srv/b"));
        assert_eq!(
            extract_workspace_hint(&RequestContext::from_headers(wh)),
            Some("/srv/b".to_string())
        );

        // truncate_chars edge cases including multibyte UTF-8.
        assert_eq!(truncate_chars("abcdef", 0), "");
        assert_eq!(truncate_chars("abc", 3), "abc");
        assert_eq!(truncate_chars("abcdef", 2), "ab");
        assert_eq!(truncate_chars("abcdef", 3), "abc");
        assert_eq!(truncate_chars("abcdef", 5), "ab...");
        assert_eq!(truncate_chars("你好世界啊", 4), "你...");

        // extract_result_preview_text edge cases.
        assert_eq!(extract_result_preview_text(&json!({})), "");
        let preview = extract_result_preview_text(&json!({
            "content": [
                { "type": "text", "text": "hello" },
                { "type": "image", "data": "xyz" },
                { "type": "text" }
            ]
        }));
        let lines: Vec<&str> = preview.lines().collect();
        assert_eq!(lines.len(), 3, "{preview}");
        assert_eq!(lines[0], "hello");
        assert!(lines[1].contains("\"type\":\"image\""), "{preview}");
        assert!(lines[2].contains("\"type\":\"text\""), "{preview}");

        // merged_workspace_entries merges static and dynamic, skipping blank planes.
        let merged = merged_workspace_entries(&state);
        assert_eq!(
            merged.get("/srv/work/static-only"),
            Some(&("plane_s".to_string(), "static"))
        );
        assert_eq!(
            merged.get("/srv/work/override"),
            Some(&("plane_new".to_string(), "dynamic"))
        );
        assert!(!merged.contains_key("/srv/work/blank"));
    }

    #[tokio::test]
    async fn wo_03_3_1_inflight_tracking_dedup_and_drop_lifecycle() {
        let tmp = tempdir().expect("tempdir");
        let cfg = test_config();
        let bindings = Arc::new(SessionPlaneBindings::new(tmp.path()));
        let book = Arc::new(BranchBook::new(tmp.path()));
        let vault = Arc::new(SessionVaultStore::new());
        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric
            .register_worker(
                "gpu",
                "w-gpu",
                vec![json!({ "name": "tool_a" }), json!({ "name": "tool_b" })],
            )
            .expect("register worker");
        let inspector: Arc<dyn SessionRuntimeInspector> = Arc::new(SubagentAndPhaseInspector {
            sessions: vec![LiveSessionRuntimeInfo {
                session_id: "child".to_string(),
                opening_summary: "child".to_string(),
                client_session_fp: None,
                in_flight: false,
                live_planes_fp: None,
            }],
            waiting_sessions: BTreeSet::new(),
            parents: BTreeMap::from([("child".to_string(), "parent".to_string())]),
        });
        let state = ControlMcpState::from_config(&cfg, bindings, book, vault, inspector)
            .with_execution_fabric(Arc::clone(&fabric));

        // m1224: parent has tool_a, child has tool_a + tool_b -> dedup preserves both.
        let mut dispatch_tasks = Vec::new();
        for (sid, tool) in [
            ("parent", "tool_a"),
            ("child", "tool_a"),
            ("child", "tool_b"),
        ] {
            let f = Arc::clone(&fabric);
            dispatch_tasks.push(tokio::spawn(async move {
                tokio::time::timeout(
                    Duration::from_secs(3),
                    f.dispatch_tool_call("gpu", sid, tool, json!({}), Duration::from_secs(3)),
                )
                .await
                .expect("dispatch timeout")
            }));
        }
        let mut call_ids = Vec::new();
        for _ in 0..3 {
            let pending = tokio::time::timeout(
                Duration::from_secs(3),
                fabric.poll_next_call("gpu", "w-gpu", Duration::from_secs(3)),
            )
            .await
            .expect("poll timeout")
            .expect("poll ok")
            .expect("pending call");
            call_ids.push(pending.call_id);
        }
        assert_eq!(
            state.fabric_active_calls_for_session("parent"),
            vec!["tool_a".to_string(), "tool_b".to_string()]
        );
        for call_id in call_ids {
            fabric
                .complete_call(
                    &call_id,
                    "w-gpu",
                    FabricToolOutcome {
                        content: vec![],
                        is_error: false,
                    },
                )
                .expect("complete call");
        }
        for task in dispatch_tasks {
            let outcome = tokio::time::timeout(Duration::from_secs(3), task)
                .await
                .expect("join timeout")
                .expect("dispatch task panicked");
            assert!(outcome.is_some());
        }

        // m1230: track_inflight_remote_call skips empty/whitespace and deduplicates ids.
        let g1 = state.track_inflight_remote_call(
            vec![
                "   ".to_string(),
                "s1".to_string(),
                "s1".to_string(),
                "s2".to_string(),
            ],
            "t1",
        );
        {
            let map = state.inflight_remote_calls.lock().expect("inflight lock");
            assert_eq!(map.len(), 2, "{map:?}");
            assert!(!map.contains_key(""));
            assert_eq!(map.get("s1"), Some(&vec!["t1".to_string()]));
            assert_eq!(map.get("s2"), Some(&vec!["t1".to_string()]));
        }

        // m1235: Drop keeps key while non-empty and removes key once empty.
        let g2 = state.track_inflight_remote_call(vec!["s1".to_string()], "t2");
        drop(g1);
        {
            let map = state.inflight_remote_calls.lock().expect("inflight lock");
            assert_eq!(map.get("s1"), Some(&vec!["t2".to_string()]));
            assert!(!map.contains_key("s2"));
        }
        drop(g2);
        {
            let map = state.inflight_remote_calls.lock().expect("inflight lock");
            assert!(!map.contains_key("s1"));
        }
    }

    #[test]
    fn wo_03_3_1_topology_templates_tools_and_resolve_context() {
        let tmp = tempdir().expect("tempdir");
        let mut cfg = test_config();
        cfg.default_plane = Some("gpu".to_string());
        cfg.execution_planes = vec![ExecutionPlaneSpec {
            id: "gpu".to_string(),
            description: "static".to_string(),
            params: Map::new(),
            inject_plane_key: true,
        }];
        let bindings = Arc::new(SessionPlaneBindings::new(tmp.path()));
        bindings
            .upsert_template(&ExecutionPlaneSpec {
                id: "gpu".to_string(),
                description: "dynamic".to_string(),
                params: Map::new(),
                inject_plane_key: true,
            })
            .expect("upsert dynamic gpu template");
        let book = Arc::new(BranchBook::new(tmp.path()));
        let scope_value = "scope-fp-only";
        let scope_fp = text_fp(scope_value);
        book.put(make_branch("sess-fp", Some(&scope_fp), "gpt-test", 100));
        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric
            .register_worker(
                "gpu",
                "w-gpu",
                vec![
                    json!({ "description": "no name" }),
                    json!({ "name": "   " }),
                    json!({ "name": "ValidTool" }),
                ],
            )
            .expect("register worker");
        let state = ControlMcpState::from_config(
            &cfg,
            bindings,
            book,
            Arc::new(SessionVaultStore::new()),
            Arc::new(StubInspector::default()),
        )
        .with_execution_fabric(fabric);

        // m1245: exact defaultPlane key in topology resource payload.
        let topo_res = read_resource_result(&state, &json!({ "uri": RESOURCE_TOPOLOGY_URI }))
            .expect("read topology");
        let topo_text = topo_res["contents"][0]["text"]
            .as_str()
            .expect("topology text");
        let topo_json: Value = serde_json::from_str(topo_text).expect("parse topology json");
        assert_eq!(topo_json.get("defaultPlane"), Some(&json!("gpu")));
        assert!(topo_json.get("defaultPlane_mut").is_none());

        // m1259: resolve_existing_session_for_context falls back to client_fp lookup.
        let mut scope_headers = HeaderMap::new();
        scope_headers.insert(
            MOLTEN_CLIENT_SCOPE_HEADER,
            HeaderValue::from_static(scope_value),
        );
        let scope_ctx = RequestContext::from_headers(scope_headers);
        assert_eq!(
            resolve_existing_session_for_context(&state, &scope_ctx, None, None),
            Some("sess-fp".to_string())
        );

        // m1270: unified_tool_defs skips missing and blank tool names.
        let mut plane_headers = HeaderMap::new();
        plane_headers.insert(MOLTEN_PLANE_HEADER, HeaderValue::from_static("gpu"));
        let plane_ctx = RequestContext::from_headers(plane_headers);
        let defs = unified_tool_defs(&state, &plane_ctx);
        let names: Vec<&str> = defs
            .iter()
            .filter_map(|t| t.get("name").and_then(Value::as_str))
            .collect();
        assert!(names.contains(&"ValidTool"), "{names:?}");
        assert!(
            names.iter().all(|name| !name.trim().is_empty()),
            "{names:?}"
        );

        // m1344: merged_templates overrides static template with dynamic template of same id.
        let merged = merged_templates(&state);
        assert_eq!(merged.len(), 1);
        assert_eq!(merged[0].id, "gpu");
        assert_eq!(merged[0].description, "dynamic");
    }

    #[test]
    fn wo_03_3_1_sync_selector_fetch_errors_and_live_activation() {
        let tmp = tempdir().expect("tempdir");
        let cfg = test_config();
        let bindings = Arc::new(SessionPlaneBindings::new(tmp.path()));
        let gpu_spec = ExecutionPlaneSpec {
            id: "gpu".to_string(),
            description: "gpu".to_string(),
            params: Map::new(),
            inject_plane_key: true,
        };
        bindings
            .set_session_binding("bound-only", &[gpu_spec])
            .expect("bind bound-only");
        let book = Arc::new(BranchBook::new(tmp.path()));
        let scope_value = "scope-sync-fp";
        let scope_fp = text_fp(scope_value);
        book.put(make_branch("sess-fp", Some(&scope_fp), "gpt-test", 100));
        book.put(make_branch("ambig-1", None, "gpt-test", 101));
        book.put(make_branch("ambig-2", None, "gpt-test", 102));
        let inspector = Arc::new(RecordingActivationInspector::new(vec![
            LiveSessionRuntimeInfo {
                session_id: "live-dup-1".to_string(),
                opening_summary: "dup 1".to_string(),
                client_session_fp: None,
                in_flight: false,
                live_planes_fp: None,
            },
            LiveSessionRuntimeInfo {
                session_id: "live-dup-2".to_string(),
                opening_summary: "dup 2".to_string(),
                client_session_fp: None,
                in_flight: false,
                live_planes_fp: None,
            },
            LiveSessionRuntimeInfo {
                session_id: "sess-live-sync".to_string(),
                opening_summary: "Live sync opening".to_string(),
                client_session_fp: None,
                in_flight: false,
                live_planes_fp: None,
            },
        ]));
        let state = ControlMcpState::from_config(
            &cfg,
            bindings,
            Arc::clone(&book),
            Arc::new(SessionVaultStore::new()),
            inspector,
        );

        // m1390: resolve_sync_selector honors header session id.
        let mut hdr = HeaderMap::new();
        hdr.insert(MOLTEN_SESSION_HEADER, HeaderValue::from_static("sess-hdr"));
        assert_eq!(
            resolve_sync_selector(&state, &RequestContext::from_headers(hdr), &Map::new()),
            Ok("sess-hdr".to_string())
        );

        // m1393: resolve_sync_selector honors client_scope fingerprint lookup.
        let mut scope_hdr = HeaderMap::new();
        scope_hdr.insert(
            MOLTEN_CLIENT_SCOPE_HEADER,
            HeaderValue::from_static(scope_value),
        );
        assert_eq!(
            resolve_sync_selector(
                &state,
                &RequestContext::from_headers(scope_hdr),
                &Map::new()
            ),
            Ok("sess-fp".to_string())
        );

        // m1395: resolve_sync_selector honors meta.sessionId when no header/scope is present.
        let meta_ctx = RequestContext {
            meta_session_id: Some("sess-meta".to_string()),
            ..RequestContext::default()
        };
        assert_eq!(
            resolve_sync_selector(&state, &meta_ctx, &Map::new()),
            Ok("sess-meta".to_string())
        );

        // m1399: fetch_sync_batch preserves non-unknown_session errors from resolve_session.
        let live_dup_err =
            fetch_sync_batch(&state, "live-dup", 0, 10, false).expect_err("ambiguous live prefix");
        assert!(live_dup_err.contains("ambiguous"), "{live_dup_err}");

        // m1404: fetch_sync_batch propagates inner sync_session_events error when not live.
        let bound_only_err = fetch_sync_batch(&state, "bound-only", 0, 10, false)
            .expect_err("bound-only has no events");
        assert!(bound_only_err.contains("not found"), "{bound_only_err}");

        // m1405: fetch_sync_batch propagates outer non-NotFound selector error.
        let ambig_err =
            fetch_sync_batch(&state, "ambig", 0, 10, false).expect_err("ambiguous branch prefix");
        assert!(
            ambig_err.contains("ambiguous session prefix"),
            "{ambig_err}"
        );

        // m1407 & m1409: activating a live-only session materializes branch and writes activated key.
        let sync_args = json!({ "session_id": "sess-live-sync", "activate": true })
            .as_object()
            .cloned()
            .expect("object");
        let sync_res = tool_session_sync(&state, &RequestContext::default(), &sync_args)
            .expect("activate live-only session");
        assert_eq!(sync_res["sessionId"], json!("sess-live-sync"));
        assert!(
            book.all().iter().any(|b| b.session_id == "sess-live-sync"),
            "live-only session must be materialized into branch book"
        );
        let events = book
            .sync_session_events("sess-live-sync", 0, 10)
            .expect("sync materialized events");
        let preempt_ev = events
            .events
            .iter()
            .find(|ev| ev.kind == SessionEventKind::SessionPreempted)
            .expect("session_preempted event");
        let preempt_payload = preempt_ev.payload.as_ref().expect("preempt payload");
        assert_eq!(preempt_payload.get("activated"), Some(&json!(true)));
        assert!(preempt_payload.get("activated_mut").is_none());
    }

    #[tokio::test]
    async fn wo_03_3_1_call_validation_latest_single_known_and_subagent() {
        let empty_ctx = RequestContext::default();

        // m1289 (validate_value failure) and m1309 (known empty with "latest").
        {
            let tmp = tempdir().expect("tempdir");
            let cfg = test_config();
            let fabric = Arc::new(ExecutionFabricRegistry::new());
            fabric
                .register_worker("gpu", "w-gpu", vec![json!({ "name": "Echo" })])
                .expect("register worker");
            let book = Arc::new(BranchBook::new(tmp.path()));
            let state = ControlMcpState::from_config(
                &cfg,
                Arc::new(SessionPlaneBindings::new(tmp.path())),
                Arc::clone(&book),
                Arc::new(SessionVaultStore::new()),
                Arc::new(StubInspector::default()),
            )
            .with_execution_fabric(Arc::clone(&fabric));

            let bad_call = tokio::time::timeout(
                Duration::from_secs(3),
                call_molten_call(&state, &empty_ctx, &json!({}), None),
            )
            .await
            .expect("bad call timeout");
            assert_eq!(bad_call["isError"], json!(true));
            assert!(
                bad_call["content"][0]["text"]
                    .as_str()
                    .unwrap_or("")
                    .contains("missing required argument: tool"),
                "{bad_call}"
            );

            let worker_fabric = Arc::clone(&fabric);
            let worker = tokio::spawn(async move {
                let pending = tokio::time::timeout(
                    Duration::from_secs(3),
                    worker_fabric.poll_next_call("gpu", "w-gpu", Duration::from_secs(3)),
                )
                .await
                .expect("poll timeout")
                .expect("poll ok")
                .expect("pending call");
                worker_fabric
                    .complete_call(
                        &pending.call_id,
                        "w-gpu",
                        FabricToolOutcome {
                            content: vec![json!({ "type": "text", "text": "latest-empty-ok" })],
                            is_error: false,
                        },
                    )
                    .expect("complete ok");
            });
            let ok_latest = tokio::time::timeout(
                Duration::from_secs(3),
                dispatch_remote_tool_and_record(
                    &state,
                    &empty_ctx,
                    "Echo",
                    json!({}),
                    Some("gpu"),
                    Some("latest"),
                    None,
                ),
            )
            .await
            .expect("latest empty dispatch timeout");
            assert_eq!(ok_latest["isError"], json!(false), "{ok_latest}");
            tokio::time::timeout(Duration::from_secs(3), worker)
                .await
                .expect("worker join timeout")
                .expect("worker panicked");
            assert_eq!(known_session_ids(&state).len(), 1);
        }

        // m1309 (known non-empty with "latest"): live child-only session leaves
        // resolve_live_selector("latest") as None while known_session_ids is non-empty.
        {
            let tmp = tempdir().expect("tempdir");
            let cfg = test_config();
            let fabric = Arc::new(ExecutionFabricRegistry::new());
            fabric
                .register_worker("gpu", "w-gpu", vec![json!({ "name": "Echo" })])
                .expect("register worker");
            let book = Arc::new(BranchBook::new(tmp.path()));
            let inspector: Arc<dyn SessionRuntimeInspector> = Arc::new(SubagentAndPhaseInspector {
                sessions: vec![LiveSessionRuntimeInfo {
                    session_id: "child-only".to_string(),
                    opening_summary: "child".to_string(),
                    client_session_fp: None,
                    in_flight: false,
                    live_planes_fp: None,
                }],
                waiting_sessions: BTreeSet::new(),
                parents: BTreeMap::from([("child-only".to_string(), "parent-x".to_string())]),
            });
            let state = ControlMcpState::from_config(
                &cfg,
                Arc::new(SessionPlaneBindings::new(tmp.path())),
                Arc::clone(&book),
                Arc::new(SessionVaultStore::new()),
                inspector,
            )
            .with_execution_fabric(Arc::clone(&fabric));

            let worker_fabric = Arc::clone(&fabric);
            let worker = tokio::spawn(async move {
                if let Ok(Ok(Some(pending))) = tokio::time::timeout(
                    Duration::from_secs(3),
                    worker_fabric.poll_next_call("gpu", "w-gpu", Duration::from_secs(3)),
                )
                .await
                {
                    let _ = worker_fabric.complete_call(
                        &pending.call_id,
                        "w-gpu",
                        FabricToolOutcome {
                            content: vec![json!({ "type": "text", "text": "unexpected" })],
                            is_error: false,
                        },
                    );
                }
            });
            let latest_err = tokio::time::timeout(
                Duration::from_secs(3),
                dispatch_remote_tool_and_record(
                    &state,
                    &empty_ctx,
                    "Echo",
                    json!({}),
                    Some("gpu"),
                    Some("latest"),
                    None,
                ),
            )
            .await
            .expect("latest nonempty dispatch timeout");
            worker.abort();
            assert_eq!(latest_err["isError"], json!(true), "{latest_err}");
            assert!(
                latest_err["content"][0]["text"]
                    .as_str()
                    .unwrap_or("")
                    .contains("session not found: latest"),
                "{latest_err}"
            );
        }

        // m1325 (single known session fallback).
        {
            let tmp = tempdir().expect("tempdir");
            let cfg = test_config();
            let fabric = Arc::new(ExecutionFabricRegistry::new());
            fabric
                .register_worker("gpu", "w-gpu", vec![json!({ "name": "Echo" })])
                .expect("register worker");
            let book = Arc::new(BranchBook::new(tmp.path()));
            book.put(make_branch("only-one", None, "gpt-test", 100));
            let state = ControlMcpState::from_config(
                &cfg,
                Arc::new(SessionPlaneBindings::new(tmp.path())),
                Arc::clone(&book),
                Arc::new(SessionVaultStore::new()),
                Arc::new(StubInspector::default()),
            )
            .with_execution_fabric(Arc::clone(&fabric));

            let worker_fabric = Arc::clone(&fabric);
            let worker = tokio::spawn(async move {
                let pending = tokio::time::timeout(
                    Duration::from_secs(3),
                    worker_fabric.poll_next_call("gpu", "w-gpu", Duration::from_secs(3)),
                )
                .await
                .expect("poll timeout")
                .expect("poll ok")
                .expect("pending call");
                worker_fabric
                    .complete_call(
                        &pending.call_id,
                        "w-gpu",
                        FabricToolOutcome {
                            content: vec![json!({ "type": "text", "text": "only-ok" })],
                            is_error: false,
                        },
                    )
                    .expect("complete ok");
            });
            let only_res = tokio::time::timeout(
                Duration::from_secs(3),
                dispatch_remote_tool_and_record(
                    &state,
                    &empty_ctx,
                    "Echo",
                    json!({}),
                    Some("gpu"),
                    None,
                    None,
                ),
            )
            .await
            .expect("single known dispatch timeout");
            assert_eq!(only_res["isError"], json!(false), "{only_res}");
            tokio::time::timeout(Duration::from_secs(3), worker)
                .await
                .expect("worker join timeout")
                .expect("worker panicked");
            assert_eq!(known_session_ids(&state).len(), 1);
            assert_eq!(
                book.sync_session_events("only-one", 0, 10)
                    .expect("sync only-one")
                    .events
                    .len(),
                1
            );
        }

        // m1327: single known session is a subagent; dispatch attributes event to parent.
        {
            let tmp = tempdir().expect("tempdir");
            let cfg = test_config();
            let fabric = Arc::new(ExecutionFabricRegistry::new());
            fabric
                .register_worker("gpu", "w-gpu", vec![json!({ "name": "Echo" })])
                .expect("register worker");
            let book = Arc::new(BranchBook::new(tmp.path()));
            book.put(make_branch("child-sub", None, "gpt-test", 100));
            let inspector: Arc<dyn SessionRuntimeInspector> = Arc::new(SubagentAndPhaseInspector {
                sessions: Vec::new(),
                waiting_sessions: BTreeSet::new(),
                parents: BTreeMap::from([("child-sub".to_string(), "parent-main".to_string())]),
            });
            let state = ControlMcpState::from_config(
                &cfg,
                Arc::new(SessionPlaneBindings::new(tmp.path())),
                Arc::clone(&book),
                Arc::new(SessionVaultStore::new()),
                inspector,
            )
            .with_execution_fabric(Arc::clone(&fabric));

            let worker_fabric = Arc::clone(&fabric);
            let worker = tokio::spawn(async move {
                let pending = tokio::time::timeout(
                    Duration::from_secs(3),
                    worker_fabric.poll_next_call("gpu", "w-gpu", Duration::from_secs(3)),
                )
                .await
                .expect("poll timeout")
                .expect("poll ok")
                .expect("pending call");
                worker_fabric
                    .complete_call(
                        &pending.call_id,
                        "w-gpu",
                        FabricToolOutcome {
                            content: vec![json!({ "type": "text", "text": "sub-ok" })],
                            is_error: false,
                        },
                    )
                    .expect("complete ok");
            });
            let sub_res = tokio::time::timeout(
                Duration::from_secs(3),
                dispatch_remote_tool_and_record(
                    &state,
                    &empty_ctx,
                    "Echo",
                    json!({}),
                    Some("gpu"),
                    None,
                    None,
                ),
            )
            .await
            .expect("subagent dispatch timeout");
            assert_eq!(sub_res["isError"], json!(false), "{sub_res}");
            tokio::time::timeout(Duration::from_secs(3), worker)
                .await
                .expect("worker join timeout")
                .expect("worker panicked");
            let parent_events = book
                .sync_session_events("parent-main", 0, 10)
                .expect("sync parent-main");
            assert_eq!(parent_events.events.len(), 1);
            assert_eq!(
                parent_events.events[0].subagent_session_id.as_deref(),
                Some("child-sub")
            );
        }
    }

    struct NotifyOnClientLookupInspector {
        calls: std::sync::atomic::AtomicUsize,
        notify: Arc<tokio::sync::Notify>,
    }

    impl SessionRuntimeInspector for NotifyOnClientLookupInspector {
        fn live_sessions(&self) -> Vec<LiveSessionRuntimeInfo> {
            Vec::new()
        }

        fn session_by_client(&self, _client_session_fp: &str) -> Option<LiveSessionRuntimeInfo> {
            if self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 1 {
                self.notify.notify_one();
            }
            None
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn wo_03_3_1_client_scope_lock_recheck_reuses_grafted_session() {
        let tmp = tempdir().expect("tempdir");
        let cfg = test_config();
        let bindings = Arc::new(SessionPlaneBindings::new(tmp.path()));
        let book = Arc::new(BranchBook::new(tmp.path()));
        let vault = Arc::new(SessionVaultStore::new());
        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric
            .register_worker("gpu", "w-gpu", vec![json!({ "name": "RaceTool" })])
            .expect("register worker");
        let notify = Arc::new(tokio::sync::Notify::new());
        let inspector: Arc<dyn SessionRuntimeInspector> = Arc::new(NotifyOnClientLookupInspector {
            calls: std::sync::atomic::AtomicUsize::new(0),
            notify: Arc::clone(&notify),
        });
        let state = Arc::new(
            ControlMcpState::from_config(&cfg, bindings, Arc::clone(&book), vault, inspector)
                .with_execution_fabric(Arc::clone(&fabric)),
        );

        let worker_fabric = Arc::clone(&fabric);
        let worker = tokio::spawn(async move {
            let pending = tokio::time::timeout(
                Duration::from_secs(3),
                worker_fabric.poll_next_call("gpu", "w-gpu", Duration::from_secs(3)),
            )
            .await
            .expect("poll timeout")
            .expect("poll ok")
            .expect("pending call");
            worker_fabric
                .complete_call(
                    &pending.call_id,
                    "w-gpu",
                    FabricToolOutcome {
                        content: vec![json!({ "type": "text", "text": "race-ok" })],
                        is_error: false,
                    },
                )
                .expect("complete ok");
        });

        let scope_value = "race-scope";
        let mut scope_headers = HeaderMap::new();
        scope_headers.insert(
            MOLTEN_CLIENT_SCOPE_HEADER,
            HeaderValue::from_static(scope_value),
        );
        let scope_ctx = RequestContext::from_headers(scope_headers);

        // Hold scope_create_lock on a dedicated thread so task A misses initial lookup,
        // then sees the graft on recheck without holding a MutexGuard across .await.
        let (locked_tx, locked_rx) = tokio::sync::oneshot::channel::<()>();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let lock_state = Arc::clone(&state);
        let locker = std::thread::spawn(move || {
            let _guard = lock_state
                .scope_create_lock
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let _ = locked_tx.send(());
            let _ = release_rx.recv_timeout(Duration::from_secs(3));
        });
        tokio::time::timeout(Duration::from_secs(3), locked_rx)
            .await
            .expect("locker ready timeout")
            .expect("locker channel dropped");
        let state_for_task = Arc::clone(&state);
        let task_a = tokio::spawn(async move {
            dispatch_remote_tool_and_record(
                &state_for_task,
                &scope_ctx,
                "RaceTool",
                json!({}),
                Some("gpu"),
                None,
                None,
            )
            .await
        });

        tokio::time::timeout(Duration::from_secs(3), notify.notified())
            .await
            .expect("client lookup notify timeout");
        let created = book.ensure_external_session(Some("sess-race"), "race");
        assert_eq!(created, "sess-race");
        book.bind_client_scope_to_session(scope_value, "sess-race")
            .expect("bind race scope");
        let _ = release_tx.send(());
        locker.join().expect("locker thread panicked");

        let join_res = tokio::time::timeout(Duration::from_secs(3), task_a)
            .await
            .expect("task_a timeout");
        if join_res.is_err() {
            worker.abort();
        }
        let res = join_res.expect("task_a panicked");
        assert_eq!(res["isError"], json!(false), "{res}");
        tokio::time::timeout(Duration::from_secs(3), worker)
            .await
            .expect("worker join timeout")
            .expect("worker panicked");
        let race_events = book
            .sync_session_events("sess-race", 0, 10)
            .expect("sync sess-race");
        assert_eq!(race_events.events.len(), 1);
    }

    struct RecordingInterceptor {
        calls: Arc<Mutex<Vec<(String, Option<String>, String)>>>,
        results: Arc<Mutex<Vec<(String, Option<String>, String)>>>,
        short_circuit_tool: Option<String>,
    }

    impl molten_mcp::interceptor::SyscallInterceptor for RecordingInterceptor {
        fn on_tool_call(&self, ctx: &SyscallContext, _args: &mut Value) -> InterceptDecision {
            self.calls.lock().expect("calls lock").push((
                ctx.session_id.clone(),
                ctx.plane_id.clone(),
                ctx.tool_name.clone(),
            ));
            if self.short_circuit_tool.as_deref() == Some(ctx.tool_name.as_str()) {
                return InterceptDecision::short_circuit_text("blocked by interceptor", true);
            }
            InterceptDecision::Proceed
        }

        fn on_tool_result(&self, ctx: &SyscallContext, result: &mut ToolResultMutation) -> bool {
            self.results.lock().expect("results lock").push((
                ctx.session_id.clone(),
                ctx.plane_id.clone(),
                ctx.tool_name.clone(),
            ));
            if result.text.contains("FLAG_ERR") {
                result.is_error = true;
                result.text = result.text.replace("FLAG_ERR", "FLAGGED");
                return true;
            }
            false
        }
    }

    async fn spawn_authenticated_plane_server(state: Arc<ControlMcpState>) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind authenticated plane listener");
        let addr = listener.local_addr().expect("local addr");
        tokio::spawn(async move {
            let _ = axum::serve(listener, authenticated_plane_mcp_router(state)).await;
        });
        format!("http://{addr}")
    }

    #[tokio::test]
    async fn wo_03_2_authenticated_plane_mcp_router_auth_validation_tools_and_interceptor_chain() {
        let tmp = tempdir().expect("tempdir");
        let mut cfg = test_config();
        cfg.features.vault_redaction = true;
        let bindings = Arc::new(SessionPlaneBindings::new(tmp.path()));
        let book = Arc::new(BranchBook::new(tmp.path()));
        book.put(make_branch("parent-sess", None, "gpt-test", 100));
        let vault =
            Arc::new(SessionVaultStore::with_state_dir(tmp.path()).expect("persistent vault"));
        let secret_val = "sk-parent-0123456789abcdefghijklmnop";
        let minted_handle = vault.scrub_inbound_text("parent-sess", "Seed", secret_val);
        assert!(minted_handle.starts_with("$MOLTEN_VAULT_"));

        let calls = Arc::new(Mutex::new(Vec::new()));
        let results = Arc::new(Mutex::new(Vec::new()));
        let chain = Arc::new(
            InterceptorChain::new()
                .with(Arc::new(RecordingInterceptor {
                    calls: Arc::clone(&calls),
                    results: Arc::clone(&results),
                    short_circuit_tool: Some("BlockedTool".to_string()),
                }))
                .with(Arc::new(
                    molten_mcp::interceptor::VaultSyscallInterceptor::new(Arc::clone(&vault)),
                )),
        );

        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric
            .register_worker(
                "gpu",
                "w-gpu",
                vec![
                    json!({ "name": "RemoteRun" }),
                    json!({ "name": "BlockedTool" }),
                    json!({ "name": "Agent" }),
                ],
            )
            .expect("register worker");

        let mut parents = BTreeMap::new();
        parents.insert("child-sess".to_string(), "parent-sess".to_string());
        let inspector: Arc<dyn SessionRuntimeInspector> = Arc::new(SubagentAndPhaseInspector {
            sessions: vec![
                LiveSessionRuntimeInfo {
                    session_id: "parent-sess".to_string(),
                    opening_summary: "Parent".to_string(),
                    client_session_fp: None,
                    in_flight: false,
                    live_planes_fp: None,
                },
                LiveSessionRuntimeInfo {
                    session_id: "child-sess".to_string(),
                    opening_summary: "Child".to_string(),
                    client_session_fp: None,
                    in_flight: false,
                    live_planes_fp: None,
                },
            ],
            waiting_sessions: BTreeSet::new(),
            parents,
        });

        let state = Arc::new(
            ControlMcpState::from_config(
                &cfg,
                bindings,
                Arc::clone(&book),
                Arc::clone(&vault),
                inspector,
            )
            .with_state_dir(tmp.path().to_path_buf())
            .with_execution_fabric(Arc::clone(&fabric))
            .with_interceptor_chain(chain),
        );
        let base_url = spawn_authenticated_plane_server(Arc::clone(&state)).await;
        let client = test_http_client();

        // Missing auth -> 401
        let unauth = client
            .post(format!("{base_url}/v1/planes/gpu/mcp"))
            .json(&json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {} }))
            .send()
            .await
            .expect("unauth post");
        assert_eq!(unauth.status(), reqwest::StatusCode::UNAUTHORIZED);

        // Invalid plane_id with valid auth -> 400 + JSON-RPC -32602
        let (bad_status, bad_body) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/planes/bad!plane/mcp"),
            &cfg.key,
            &[],
            json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {} }),
        )
        .await;
        assert_eq!(bad_status, reqwest::StatusCode::BAD_REQUEST);
        assert_eq!(bad_body["error"]["code"], json!(-32602));

        // GET -> 405
        let get_resp = client
            .get(format!("{base_url}/v1/planes/gpu/mcp"))
            .send()
            .await
            .expect("get plane mcp");
        assert_eq!(get_resp.status(), reqwest::StatusCode::METHOD_NOT_ALLOWED);

        // initialize & tools/list expose remote plane catalog minus filtered orchestration tools
        let (init_status, init_body) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/planes/gpu/mcp"),
            &cfg.key,
            &[],
            json!({ "jsonrpc": "2.0", "id": 3, "method": "initialize", "params": {} }),
        )
        .await;
        assert_eq!(init_status, reqwest::StatusCode::OK);
        assert_eq!(init_body["result"]["serverInfo"]["name"], json!("molten"));

        let (_, list_body) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/planes/gpu/mcp"),
            &cfg.key,
            &[],
            json!({ "jsonrpc": "2.0", "id": 4, "method": "tools/list", "params": {} }),
        )
        .await;
        let tool_names: Vec<&str> = list_body["result"]["tools"]
            .as_array()
            .expect("tools")
            .iter()
            .filter_map(|t| t["name"].as_str())
            .collect();
        assert!(tool_names.contains(&"RemoteRun"));
        assert!(tool_names.contains(&"BlockedTool"));
        assert!(!tool_names.contains(&"Agent"));

        // Short-circuit interceptor blocks dispatch without touching the worker.
        let (_, blocked) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/planes/gpu/mcp"),
            &cfg.key,
            &[("x-molten-session-id", "parent-sess")],
            json!({
                "jsonrpc": "2.0",
                "id": 5,
                "method": "tools/call",
                "params": { "name": "BlockedTool", "arguments": {} }
            }),
        )
        .await;
        assert_eq!(blocked["result"]["isError"], json!(true));
        assert_eq!(
            blocked["result"]["content"][0]["text"],
            json!("blocked by interceptor")
        );

        // Subagent call rehydrates parent handle without fail-closed, runs inbound interceptor,
        // scrubs returned secret, and records SessionEvent under parent ledger.
        let worker_secret = "sk-reply-9876543210abcdefghijklmnop";
        let seen_secret_on_worker = Arc::new(Mutex::new(None::<String>));
        let seen_clone = Arc::clone(&seen_secret_on_worker);
        let worker_fabric = Arc::clone(&fabric);
        let worker = tokio::spawn(async move {
            let pending = tokio::time::timeout(
                Duration::from_secs(3),
                worker_fabric.poll_next_call("gpu", "w-gpu", Duration::from_secs(3)),
            )
            .await
            .expect("poll timeout")
            .expect("poll ok")
            .expect("pending call");
            assert_eq!(pending.tool_name, "RemoteRun");
            *seen_clone.lock().expect("seen lock") = pending
                .arguments
                .get("token")
                .and_then(Value::as_str)
                .map(ToOwned::to_owned);
            worker_fabric
                .complete_call(
                    &pending.call_id,
                    "w-gpu",
                    FabricToolOutcome {
                        content: vec![json!({
                            "type": "text",
                            "text": format!("FLAG_ERR secret={worker_secret}")
                        })],
                        is_error: false,
                    },
                )
                .expect("complete ok");
        });

        let (_, call_resp) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/planes/gpu/mcp"),
            &cfg.key,
            &[("x-molten-session-id", "child-sess")],
            json!({
                "jsonrpc": "2.0",
                "id": 6,
                "method": "tools/call",
                "params": {
                    "name": "RemoteRun",
                    "arguments": { "token": minted_handle }
                }
            }),
        )
        .await;
        tokio::time::timeout(Duration::from_secs(3), worker)
            .await
            .expect("worker timeout")
            .expect("worker panic");
        assert_eq!(
            seen_secret_on_worker.lock().expect("seen lock").as_deref(),
            Some(secret_val)
        );
        assert_eq!(call_resp["result"]["isError"], json!(true));
        let out_text = call_resp["result"]["content"][0]["text"]
            .as_str()
            .unwrap_or("");
        assert!(out_text.contains("FLAGGED"), "{out_text}");
        assert!(out_text.contains("$MOLTEN_VAULT_"), "{out_text}");
        assert!(!out_text.contains(worker_secret), "{out_text}");
        // Only parent seed handle + reply handle should exist (no double-minting).
        assert_eq!(vault.status_snapshot("parent-sess").len(), 2);

        let recorded_calls = calls.lock().expect("calls lock").clone();
        assert_eq!(
            recorded_calls,
            vec![
                (
                    "parent-sess".to_string(),
                    Some("gpu".to_string()),
                    "BlockedTool".to_string()
                ),
                (
                    "parent-sess".to_string(),
                    Some("gpu".to_string()),
                    "RemoteRun".to_string()
                ),
            ]
        );
        let recorded_results = results.lock().expect("results lock").clone();
        assert_eq!(
            recorded_results,
            vec![(
                "parent-sess".to_string(),
                Some("gpu".to_string()),
                "RemoteRun".to_string()
            )]
        );

        let batch = book
            .sync_session_events("parent-sess", 0, 10)
            .expect("sync parent events");
        assert_eq!(batch.events.len(), 1);
        assert_eq!(batch.events[0].kind, SessionEventKind::PlaneToolExecution);
        assert_eq!(batch.events[0].plane_id.as_deref(), Some("gpu"));
        assert_eq!(batch.events[0].tool_name.as_deref(), Some("RemoteRun"));
        assert_eq!(
            batch.events[0].subagent_session_id.as_deref(),
            Some("child-sess")
        );
        assert_eq!(batch.events[0].is_error, Some(true));
        assert_state_db_bytes_exclude(tmp.path(), &[secret_val, worker_secret]);
    }

    #[test]
    fn wo_03_2_pure_local_omits_bootstrap_tools_and_plane_list_drops_duplicate_templates() {
        let tmp = tempdir().expect("tempdir");
        let mut cfg = test_config();
        cfg.default_plane = Some("local".to_string());
        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric
            .register_worker("empty_remote", "w-empty", Vec::new())
            .expect("register empty remote worker");
        let state = ControlMcpState::from_config(
            &cfg,
            Arc::new(SessionPlaneBindings::new(tmp.path())),
            Arc::new(BranchBook::new(tmp.path())),
            Arc::new(SessionVaultStore::new()),
            Arc::new(StubInspector::default()),
        )
        .with_execution_fabric(fabric);

        // target_plane = None -> pure-local control tools only
        let mut none_cfg = cfg.clone();
        none_cfg.default_plane = None;
        let none_state = ControlMcpState::from_config(
            &none_cfg,
            Arc::new(SessionPlaneBindings::new(tmp.path())),
            Arc::new(BranchBook::new(tmp.path())),
            Arc::new(SessionVaultStore::new()),
            Arc::new(StubInspector::default()),
        );
        let none_defs = unified_tool_defs(&none_state, &RequestContext::default());
        assert_eq!(none_defs.len(), MOLTEN_CONTROL_TOOL_NAMES.len());

        // target_plane = Some("local") -> pure-local control tools only
        let local_defs = unified_tool_defs(&state, &RequestContext::default());
        assert_eq!(local_defs.len(), MOLTEN_CONTROL_TOOL_NAMES.len());

        // Bound remote plane with empty catalog still falls back to bootstrap workspace tools.
        let remote_ctx =
            RequestContext::with_scope(HeaderMap::new(), Some("empty_remote".to_string()), None);
        let remote_defs = unified_tool_defs(&state, &remote_ctx);
        let remote_names: Vec<&str> = remote_defs
            .iter()
            .filter_map(|t| t["name"].as_str())
            .collect();
        assert!(remote_names.contains(&"Read"), "{remote_names:?}");
        assert!(remote_names.contains(&"Bash"), "{remote_names:?}");

        // tool_plane_list keeps canonical "planes" without duplicating "templates".
        let listed = tool_plane_list(&state).expect("plane list");
        assert!(listed.get("planes").is_some());
        assert!(listed.get("templates").is_none());
    }

    #[test]
    fn wo_03_2_cold_session_opening_summary_and_session_activate_grafts_and_records() {
        let tmp = tempdir().expect("tempdir");
        let cfg = test_config();
        let bindings = Arc::new(SessionPlaneBindings::new(tmp.path()));
        let book = Arc::new(BranchBook::new(tmp.path()));
        let mut cold_branch = make_branch("sess-cold", None, "gpt-test", 100);
        cold_branch.opening = Some("\n  First cold   opening line \nsecond line".to_string());
        book.put(cold_branch);
        // Live entry with empty opening_summary must not overwrite persisted BranchBook openingSummary.
        let mut cold_with_empty_live = make_branch("sess-cold-live-empty", None, "gpt-test", 50);
        cold_with_empty_live.opening = Some("Persisted survives empty live".to_string());
        book.put(cold_with_empty_live);

        let inspector = Arc::new(RecordingActivationInspector::new(vec![
            LiveSessionRuntimeInfo {
                session_id: "sess-cold-live-empty".to_string(),
                opening_summary: "   ".to_string(),
                client_session_fp: None,
                in_flight: false,
                live_planes_fp: None,
            },
        ]));
        let state = ControlMcpState::from_config(
            &cfg,
            bindings,
            Arc::clone(&book),
            Arc::new(SessionVaultStore::new()),
            Arc::clone(&inspector) as Arc<dyn SessionRuntimeInspector>,
        );

        let list = tool_session_list(&state).expect("session list");
        let sessions = list["sessions"].as_array().expect("sessions array");
        let cold_row = sessions
            .iter()
            .find(|r| r["sessionId"] == json!("sess-cold"))
            .expect("sess-cold row");
        assert_eq!(cold_row["openingSummary"], json!("First cold opening line"));
        let empty_live_row = sessions
            .iter()
            .find(|r| r["sessionId"] == json!("sess-cold-live-empty"))
            .expect("sess-cold-live-empty row");
        assert_eq!(
            empty_live_row["openingSummary"],
            json!("Persisted survives empty live")
        );

        let get_args = json!({ "session_id": "sess-cold" })
            .as_object()
            .cloned()
            .expect("object");
        let got = tool_session_get(&state, &get_args).expect("session get");
        assert_eq!(got["openingSummary"], json!("First cold opening line"));

        // Header client_scope fallback grafts scope and records SessionPreempted.
        let mut hdr = HeaderMap::new();
        hdr.insert(
            MOLTEN_CLIENT_SCOPE_HEADER,
            HeaderValue::from_static("hdr-scope-1"),
        );
        let hdr_ctx = RequestContext::from_headers(hdr);
        let act_args = json!({ "session_id": "sess-cold" })
            .as_object()
            .cloned()
            .expect("object");
        let activated = tool_session_activate(&state, &hdr_ctx, &act_args).expect("activate hdr");
        assert_eq!(
            activated["openingSummary"],
            json!("First cold opening line")
        );
        assert_eq!(activated["graftedClientScope"], json!("hdr-scope-1"));
        assert_eq!(
            book.grafted_session_for_scope("hdr-scope-1")
                .map(|b| b.session_id),
            Some("sess-cold".to_string())
        );

        // Explicit client_scope argument takes precedence over header.
        let explicit_args = json!({ "session_id": "sess-cold", "client_scope": "arg-scope-2" })
            .as_object()
            .cloned()
            .expect("object");
        let activated2 =
            tool_session_activate(&state, &hdr_ctx, &explicit_args).expect("activate arg");
        assert_eq!(activated2["graftedClientScope"], json!("arg-scope-2"));
        assert_eq!(
            book.grafted_session_for_scope("arg-scope-2")
                .map(|b| b.session_id),
            Some("sess-cold".to_string())
        );

        let ev_batch = book
            .sync_session_events("sess-cold", 0, 10)
            .expect("sync events");
        assert_eq!(ev_batch.events.len(), 2);
        assert_eq!(ev_batch.events[0].kind, SessionEventKind::SessionPreempted);
        assert_eq!(
            ev_batch.events[0]
                .payload
                .as_ref()
                .and_then(|p| p.get("graftedClientScope")),
            Some(&json!("hdr-scope-1"))
        );
        assert_eq!(
            ev_batch.events[1]
                .payload
                .as_ref()
                .and_then(|p| p.get("graftedClientScope")),
            Some(&json!("arg-scope-2"))
        );

        // Graft failure surfaces scope_bind_failed.
        let db_path = tmp.path().join("state.db");
        run_sqlite(
            &db_path,
            "CREATE TRIGGER abort_act_graft BEFORE INSERT ON session_scope_grafts BEGIN SELECT RAISE(ABORT, 'graft_fail'); END;",
        );
        let fail_graft_args =
            json!({ "session_id": "sess-cold", "client_scope": "arg-scope-fail" })
                .as_object()
                .cloned()
                .expect("object");
        let graft_err = tool_session_activate(&state, &RequestContext::default(), &fail_graft_args)
            .expect_err("graft failure");
        assert!(graft_err.contains("scope_bind_failed"), "{graft_err}");
        run_sqlite(&db_path, "DROP TRIGGER abort_act_graft;");

        // Event append failure surfaces persist_failed.
        run_sqlite(
            &db_path,
            "CREATE TRIGGER abort_act_ev BEFORE INSERT ON session_events BEGIN SELECT RAISE(ABORT, 'ev_fail'); END;",
        );
        let ev_err = tool_session_activate(&state, &RequestContext::default(), &act_args)
            .expect_err("event append failure");
        assert!(ev_err.contains("persist_failed"), "{ev_err}");
    }

    #[test]
    fn wo_03_2_session_sync_tail_window_default_and_explicit_override() {
        let tmp = tempdir().expect("tempdir");
        let cfg = test_config();
        let bindings = Arc::new(SessionPlaneBindings::new(tmp.path()));
        let book = Arc::new(BranchBook::new(tmp.path()));
        let mut branch = make_branch("sess-tail", None, "gpt-test", 100);
        branch.opening = Some("Cold tail opening".to_string());
        book.put(branch);
        for idx in 1..=5 {
            let seq = book.append_session_event(
                "sess-tail",
                SessionEventKind::PlaneToolExecution,
                Some("gpu".to_string()),
                Some("Echo".to_string()),
                Some(false),
                None,
                format!("step-{idx}"),
                None,
            );
            assert_eq!(seq, idx);
        }

        let inspector = Arc::new(RecordingActivationInspector::new(Vec::new()));
        let state = ControlMcpState::from_config(
            &cfg,
            bindings,
            Arc::clone(&book),
            Arc::new(SessionVaultStore::new()),
            inspector,
        );
        let ctx = RequestContext::default();

        // Omitting since_seq defaults to tail window catch-up in one round-trip.
        let tail_default_args = json!({ "session_id": "sess-tail", "limit": 2 })
            .as_object()
            .cloned()
            .expect("object");
        let tail_default =
            tool_session_sync(&state, &ctx, &tail_default_args).expect("tail default");
        assert_eq!(tail_default["tailWindow"], json!(true));
        assert_eq!(tail_default["openingSummary"], json!("Cold tail opening"));
        assert_eq!(tail_default["sinceSeq"], json!(3));
        assert_eq!(tail_default["earliestSeq"], json!(1));
        assert_eq!(tail_default["latestSeq"], json!(5));
        assert_eq!(tail_default["nextSinceSeq"], json!(5));
        assert_eq!(tail_default["hasMore"], json!(false));
        assert_eq!(tail_default["truncated"], json!(true));
        let seqs: Vec<u64> = tail_default["events"]
            .as_array()
            .expect("events")
            .iter()
            .filter_map(|e| e["seq"].as_u64())
            .collect();
        assert_eq!(seqs, vec![4, 5]);
        assert!(
            tail_default["truncationNotice"]
                .as_str()
                .unwrap_or("")
                .contains("tail window"),
            "{tail_default}"
        );

        // Explicit since_seq=0 without tail keeps forward cursor pagination.
        let fwd_args = json!({ "session_id": "sess-tail", "since_seq": 0, "limit": 2 })
            .as_object()
            .cloned()
            .expect("object");
        let fwd = tool_session_sync(&state, &ctx, &fwd_args).expect("forward page");
        assert_eq!(fwd["tailWindow"], json!(false));
        assert_eq!(fwd["hasMore"], json!(true));
        assert_eq!(fwd["nextSinceSeq"], json!(2));
        let fwd_seqs: Vec<u64> = fwd["events"]
            .as_array()
            .expect("events")
            .iter()
            .filter_map(|e| e["seq"].as_u64())
            .collect();
        assert_eq!(fwd_seqs, vec![1, 2]);

        // Explicit since_seq=0 with tail=true forces tail window.
        let forced_tail_args =
            json!({ "session_id": "sess-tail", "since_seq": 0, "tail": true, "limit": 2 })
                .as_object()
                .cloned()
                .expect("object");
        let forced_tail = tool_session_sync(&state, &ctx, &forced_tail_args).expect("forced tail");
        assert_eq!(forced_tail["tailWindow"], json!(true));
        assert_eq!(forced_tail["hasMore"], json!(false));
        assert_eq!(forced_tail["sinceSeq"], json!(3));

        // Omitting since_seq with tail=false forces forward cursor pagination from 0.
        let forced_fwd_args = json!({ "session_id": "sess-tail", "tail": false, "limit": 2 })
            .as_object()
            .cloned()
            .expect("object");
        let forced_fwd = tool_session_sync(&state, &ctx, &forced_fwd_args).expect("forced fwd");
        assert_eq!(forced_fwd["tailWindow"], json!(false));
        assert_eq!(forced_fwd["hasMore"], json!(true));
        assert_eq!(forced_fwd["nextSinceSeq"], json!(2));

        // Tail window + activate=true reloads tail including the new SessionPreempted event.
        let act_tail_args =
            json!({ "session_id": "sess-tail", "limit": 2, "activate": true, "client_scope": "tail-scope" })
                .as_object()
                .cloned()
                .expect("object");
        let act_tail = tool_session_sync(&state, &ctx, &act_tail_args).expect("activate tail");
        assert_eq!(act_tail["tailWindow"], json!(true));
        assert_eq!(act_tail["hasMore"], json!(false));
        assert_eq!(act_tail["latestSeq"], json!(6));
        assert_eq!(act_tail["nextSinceSeq"], json!(6));
        assert_eq!(act_tail["openingSummary"], json!("Cold tail opening"));
        let act_seqs: Vec<u64> = act_tail["events"]
            .as_array()
            .expect("events")
            .iter()
            .filter_map(|e| e["seq"].as_u64())
            .collect();
        assert_eq!(act_seqs, vec![5, 6]);
        assert_eq!(act_tail["events"][1]["kind"], json!("session_preempted"));
    }

    #[tokio::test]
    async fn wo_03_2_cold_http_endpoint_tools_list_refreshes_on_demand_and_filters_subagent() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let remote_token = "mock-exec-c-token";
        let list_calls = Arc::new(AtomicUsize::new(0));
        let list_calls_srv = Arc::clone(&list_calls);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock exec_c listener");
        let addr = listener.local_addr().expect("mock exec_c addr");
        let expected_auth = format!("Bearer {remote_token}");
        let remote_app = Router::new().route(
            "/mcp",
            post(move |headers: HeaderMap, body: Body| {
                let expected_auth = expected_auth.clone();
                let list_calls_srv = Arc::clone(&list_calls_srv);
                async move {
                    let auth = headers
                        .get("authorization")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("");
                    if auth != expected_auth {
                        return json_response(
                            StatusCode::UNAUTHORIZED,
                            json!({ "error": "bad token" }),
                        );
                    }
                    let bytes = to_bytes(body, 1024 * 1024).await.expect("mock body");
                    let req: Value = serde_json::from_slice(&bytes).expect("mock json");
                    let id = req.get("id").cloned().unwrap_or(Value::Null);
                    let method = req.get("method").and_then(Value::as_str).unwrap_or("");
                    let result = match method {
                        "tools/list" => {
                            list_calls_srv.fetch_add(1, Ordering::SeqCst);
                            json!({
                                "tools": [
                                    {
                                        "name": "remote_echo",
                                        "description": "Custom remote echo tool",
                                        "inputSchema": { "type": "object" }
                                    },
                                    {
                                        "name": "Agent",
                                        "description": "Must be filtered",
                                        "inputSchema": { "type": "object" }
                                    },
                                    {
                                        "name": "molten_plane_list",
                                        "description": "Must not shadow control tool",
                                        "inputSchema": { "type": "object" }
                                    }
                                ]
                            })
                        }
                        _ => {
                            return json_response(
                                StatusCode::OK,
                                jsonrpc_error(id, -32601, "method not found"),
                            );
                        }
                    };
                    json_response(StatusCode::OK, jsonrpc_result(id, result))
                }
            }),
        );
        tokio::spawn(async move {
            let _ = axum::serve(listener, remote_app).await;
        });

        let endpoint = PlaneEndpointSpec {
            plane_id: "exec_c".to_string(),
            mcp_url: format!("http://{addr}/mcp"),
            auth_env: None,
            token: Some(remote_token.to_string()),
            ..Default::default()
        };
        let cfg = test_config();
        let client = test_http_client();

        // Route 1: POST /v1/planes/exec_c/mcp on a cold catalog refreshes on demand and caches filtered tools.
        let tmp_path = tempdir().expect("tempdir path");
        let fabric_path = Arc::new(ExecutionFabricRegistry::new());
        fabric_path.set_endpoints(vec![endpoint.clone()]);
        assert!(!fabric_path.has_endpoint_catalog("exec_c"));
        let state_path = Arc::new(
            ControlMcpState::from_config(
                &cfg,
                Arc::new(SessionPlaneBindings::new(tmp_path.path())),
                Arc::new(BranchBook::new(tmp_path.path())),
                Arc::new(SessionVaultStore::new()),
                Arc::new(StubInspector::default()),
            )
            .with_execution_fabric(Arc::clone(&fabric_path)),
        );
        let plane_base_url = spawn_authenticated_plane_server(state_path).await;
        let (status_path, body_path) = post_http_rpc(
            &client,
            &format!("{plane_base_url}/v1/planes/exec_c/mcp"),
            &cfg.key,
            &[],
            json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {} }),
        )
        .await;
        assert_eq!(status_path, reqwest::StatusCode::OK);
        let path_names: Vec<&str> = body_path["result"]["tools"]
            .as_array()
            .expect("path tools array")
            .iter()
            .filter_map(|t| t["name"].as_str())
            .collect();
        assert!(path_names.contains(&"remote_echo"), "{path_names:?}");
        assert!(!path_names.contains(&"Agent"), "{path_names:?}");
        assert_eq!(
            path_names
                .iter()
                .filter(|n| **n == "molten_plane_list")
                .count(),
            1
        );
        assert!(fabric_path.has_endpoint_catalog("exec_c"));
        assert_eq!(list_calls.load(Ordering::SeqCst), 1);
        let cached_path_names: Vec<String> = fabric_path
            .plane_tools("exec_c")
            .iter()
            .filter_map(|t| t["name"].as_str().map(ToOwned::to_owned))
            .collect();
        assert!(cached_path_names.iter().any(|n| n == "remote_echo"));
        assert!(!cached_path_names.iter().any(|n| n == "Agent"));
        assert!(!cached_path_names.iter().any(|n| n == "molten_plane_list"));

        // Second tools/list hits the cached catalog without calling the remote endpoint again.
        let (status_cached, body_cached) = post_http_rpc(
            &client,
            &format!("{plane_base_url}/v1/planes/exec_c/mcp"),
            &cfg.key,
            &[],
            json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {} }),
        )
        .await;
        assert_eq!(status_cached, reqwest::StatusCode::OK);
        assert!(
            body_cached["result"]["tools"]
                .as_array()
                .expect("cached tools array")
                .iter()
                .any(|t| t["name"] == json!("remote_echo"))
        );
        assert_eq!(list_calls.load(Ordering::SeqCst), 1);

        // Route 2: POST /v1/mcp with X-Molten-Plane: exec_c on a separate cold catalog also refreshes on demand.
        let tmp_header = tempdir().expect("tempdir header");
        let fabric_header = Arc::new(ExecutionFabricRegistry::new());
        fabric_header.set_endpoints(vec![endpoint]);
        assert!(!fabric_header.has_endpoint_catalog("exec_c"));
        let state_header = Arc::new(
            ControlMcpState::from_config(
                &cfg,
                Arc::new(SessionPlaneBindings::new(tmp_header.path())),
                Arc::new(BranchBook::new(tmp_header.path())),
                Arc::new(SessionVaultStore::new()),
                Arc::new(StubInspector::default()),
            )
            .with_execution_fabric(Arc::clone(&fabric_header)),
        );
        let unified_base_url = spawn_unified_server(state_header).await;
        let (status_header, body_header) = post_http_rpc(
            &client,
            &format!("{unified_base_url}/v1/mcp"),
            &cfg.key,
            &[("X-Molten-Plane", "exec_c")],
            json!({ "jsonrpc": "2.0", "id": 3, "method": "tools/list", "params": {} }),
        )
        .await;
        assert_eq!(status_header, reqwest::StatusCode::OK);
        let header_names: Vec<&str> = body_header["result"]["tools"]
            .as_array()
            .expect("header tools array")
            .iter()
            .filter_map(|t| t["name"].as_str())
            .collect();
        assert!(header_names.contains(&"remote_echo"), "{header_names:?}");
        assert!(!header_names.contains(&"Agent"), "{header_names:?}");
        assert_eq!(
            header_names
                .iter()
                .filter(|n| **n == "molten_plane_list")
                .count(),
            1
        );
        assert!(fabric_header.has_endpoint_catalog("exec_c"));
        assert_eq!(list_calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn wo_03_2_cold_worker_and_endpoint_refresh_failure_returns_jsonrpc_error() {
        let cfg = test_config();
        let client = test_http_client();

        // 1. Cold live worker refresh failure on POST /v1/planes/<id>/mcp returns -32603 with stderr reason.
        let tmp_worker = tempdir().expect("tempdir worker");
        let fabric_worker = Arc::new(ExecutionFabricRegistry::new());
        fabric_worker
            .register_worker("c_fail", "w-fail", Vec::new())
            .expect("register cold failing worker");
        let state_worker = Arc::new(
            ControlMcpState::from_config(
                &cfg,
                Arc::new(SessionPlaneBindings::new(tmp_worker.path())),
                Arc::new(BranchBook::new(tmp_worker.path())),
                Arc::new(SessionVaultStore::new()),
                Arc::new(StubInspector::default()),
            )
            .with_execution_fabric(Arc::clone(&fabric_worker)),
        );
        let worker_base_url = spawn_authenticated_plane_server(state_worker).await;
        let worker_fabric_task = Arc::clone(&fabric_worker);
        let worker_task = tokio::spawn(async move {
            let pending = tokio::time::timeout(
                Duration::from_secs(3),
                worker_fabric_task.poll_next_call("c_fail", "w-fail", Duration::from_secs(3)),
            )
            .await
            .expect("worker poll timeout")
            .expect("worker poll ok")
            .expect("pending tools_list call");
            assert_eq!(pending.tool_name, "__molten/tools_list");
            worker_fabric_task
                .complete_call(
                    &pending.call_id,
                    "w-fail",
                    FabricToolOutcome {
                        content: vec![json!({
                            "type": "text",
                            "text": "External Provider is not enabled for the current user. Try --harness dsh."
                        })],
                        is_error: true,
                    },
                )
                .expect("complete failed tools_list");
        });
        let (worker_status, worker_body) = tokio::time::timeout(
            Duration::from_secs(5),
            post_http_rpc(
                &client,
                &format!("{worker_base_url}/v1/planes/c_fail/mcp"),
                &cfg.key,
                &[],
                json!({ "jsonrpc": "2.0", "id": 10, "method": "tools/list", "params": {} }),
            ),
        )
        .await
        .expect("worker tools/list timeout");
        tokio::time::timeout(Duration::from_secs(2), worker_task)
            .await
            .expect("worker join timeout")
            .expect("worker join ok");
        assert_eq!(worker_status, reqwest::StatusCode::OK);
        assert!(worker_body.get("result").is_none(), "{worker_body}");
        assert_eq!(worker_body["error"]["code"], json!(-32603), "{worker_body}");
        let worker_err = worker_body["error"]["message"].as_str().unwrap_or("");
        assert!(
            worker_err.contains("External Provider is not enabled"),
            "missing stderr reason: {worker_err}"
        );
        assert!(
            worker_err.contains("--harness dsh"),
            "missing remediation hint: {worker_err}"
        );
        assert!(fabric_worker.plane_tools("c_fail").is_empty());

        // Mock cold HTTP endpoint that fails tools/list with JSON-RPC error.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind failing mock endpoint");
        let addr = listener.local_addr().expect("failing mock addr");
        let failing_app = Router::new().route(
            "/mcp",
            post(|body: Body| async move {
                let bytes = to_bytes(body, 1024 * 1024).await.expect("mock body");
                let req: Value = serde_json::from_slice(&bytes).expect("mock json");
                let id = req.get("id").cloned().unwrap_or(Value::Null);
                json_response(
                    StatusCode::OK,
                    jsonrpc_error(id, -32001, "remote endpoint catalog failed"),
                )
            }),
        );
        tokio::spawn(async move {
            let _ = axum::serve(listener, failing_app).await;
        });
        let failing_endpoint = PlaneEndpointSpec {
            plane_id: "exec_fail".to_string(),
            mcp_url: format!("http://{addr}/mcp"),
            auth_env: None,
            token: None,
            ..Default::default()
        };

        // 2. Cold HTTP endpoint failure on POST /v1/planes/<id>/mcp returns -32603.
        let tmp_ep_path = tempdir().expect("tempdir ep path");
        let fabric_ep_path = Arc::new(ExecutionFabricRegistry::new());
        fabric_ep_path.set_endpoints(vec![failing_endpoint.clone()]);
        let state_ep_path = Arc::new(
            ControlMcpState::from_config(
                &cfg,
                Arc::new(SessionPlaneBindings::new(tmp_ep_path.path())),
                Arc::new(BranchBook::new(tmp_ep_path.path())),
                Arc::new(SessionVaultStore::new()),
                Arc::new(StubInspector::default()),
            )
            .with_execution_fabric(Arc::clone(&fabric_ep_path)),
        );
        let ep_path_base_url = spawn_authenticated_plane_server(state_ep_path).await;
        let (ep_path_status, ep_path_body) = tokio::time::timeout(
            Duration::from_secs(5),
            post_http_rpc(
                &client,
                &format!("{ep_path_base_url}/v1/planes/exec_fail/mcp"),
                &cfg.key,
                &[],
                json!({ "jsonrpc": "2.0", "id": 11, "method": "tools/list", "params": {} }),
            ),
        )
        .await
        .expect("endpoint path tools/list timeout");
        assert_eq!(ep_path_status, reqwest::StatusCode::OK);
        assert!(ep_path_body.get("result").is_none(), "{ep_path_body}");
        assert_eq!(
            ep_path_body["error"]["code"],
            json!(-32603),
            "{ep_path_body}"
        );
        assert!(
            ep_path_body["error"]["message"]
                .as_str()
                .unwrap_or("")
                .contains("remote endpoint catalog failed"),
            "{ep_path_body}"
        );
        assert!(!fabric_ep_path.has_endpoint_catalog("exec_fail"));

        // 3. Pure POST /v1/mcp with X-Molten-Plane targeting failing endpoint still serves control tools.
        let tmp_ep_hdr = tempdir().expect("tempdir ep hdr");
        let fabric_ep_hdr = Arc::new(ExecutionFabricRegistry::new());
        fabric_ep_hdr.set_endpoints(vec![failing_endpoint]);
        let state_ep_hdr = Arc::new(
            ControlMcpState::from_config(
                &cfg,
                Arc::new(SessionPlaneBindings::new(tmp_ep_hdr.path())),
                Arc::new(BranchBook::new(tmp_ep_hdr.path())),
                Arc::new(SessionVaultStore::new()),
                Arc::new(StubInspector::default()),
            )
            .with_execution_fabric(Arc::clone(&fabric_ep_hdr)),
        );
        let unified_base_url = spawn_unified_server(state_ep_hdr).await;
        let (ep_hdr_status, ep_hdr_body) = tokio::time::timeout(
            Duration::from_secs(5),
            post_http_rpc(
                &client,
                &format!("{unified_base_url}/v1/mcp"),
                &cfg.key,
                &[("X-Molten-Plane", "exec_fail")],
                json!({ "jsonrpc": "2.0", "id": 12, "method": "tools/list", "params": {} }),
            ),
        )
        .await
        .expect("endpoint header tools/list timeout");
        assert_eq!(ep_hdr_status, reqwest::StatusCode::OK);
        assert!(ep_hdr_body.get("error").is_none(), "{ep_hdr_body}");
        let hdr_names: Vec<&str> = ep_hdr_body["result"]["tools"]
            .as_array()
            .expect("header tools array")
            .iter()
            .filter_map(|t| t["name"].as_str())
            .collect();
        for control_tool in MOLTEN_CONTROL_TOOL_NAMES {
            assert!(
                hdr_names.contains(&control_tool),
                "missing control tool {control_tool} in {hdr_names:?}"
            );
        }
        assert!(!fabric_ep_hdr.has_endpoint_catalog("exec_fail"));
    }

    #[test]
    fn wo_03_2_tool_definitions_include_activate_client_scope_and_sync_tail() {
        let activate = tool_definition("molten_session_activate").expect("activate schema");
        assert!(
            activate["description"]
                .as_str()
                .is_some_and(|desc| !desc.is_empty()),
            "activate description must exist: {activate}"
        );
        assert_eq!(
            activate["inputSchema"]["properties"]["client_scope"]["type"],
            json!("string")
        );

        let sync_def = tool_definition("molten_session_sync").expect("sync schema");
        assert!(
            sync_def["description"]
                .as_str()
                .is_some_and(|desc| !desc.is_empty()),
            "sync description must exist: {sync_def}"
        );
        assert_eq!(
            sync_def["inputSchema"]["properties"]["tail"]["type"],
            json!("boolean")
        );
    }

    #[tokio::test]
    async fn wo_03_2_interceptor_runs_on_tool_result_without_vault_redaction() {
        let tmp = tempdir().expect("tempdir");
        let mut cfg = test_config();
        cfg.features.vault_redaction = false;
        let bindings = Arc::new(SessionPlaneBindings::new(tmp.path()));
        let gpu_spec = ExecutionPlaneSpec {
            id: "gpu".to_string(),
            description: "gpu".to_string(),
            params: Map::new(),
            inject_plane_key: true,
        };
        bindings
            .set_session_binding("sess-no-vault", &[gpu_spec])
            .expect("bind gpu");
        let book = Arc::new(BranchBook::new(tmp.path()));
        book.put(make_branch("sess-no-vault", None, "gpt-test", 100));
        let calls = Arc::new(Mutex::new(Vec::new()));
        let results = Arc::new(Mutex::new(Vec::new()));
        let chain = Arc::new(InterceptorChain::new().with(Arc::new(RecordingInterceptor {
            calls: Arc::clone(&calls),
            results: Arc::clone(&results),
            short_circuit_tool: None,
        })));
        let fabric = Arc::new(ExecutionFabricRegistry::new());
        fabric
            .register_worker("gpu", "w-gpu", vec![json!({ "name": "RemoteRun" })])
            .expect("register worker");
        let state = ControlMcpState::from_config(
            &cfg,
            bindings,
            book,
            Arc::new(SessionVaultStore::new()),
            Arc::new(RecordingActivationInspector::new(Vec::new())),
        )
        .with_execution_fabric(Arc::clone(&fabric))
        .with_interceptor_chain(chain);

        let worker_fabric = Arc::clone(&fabric);
        let worker = tokio::spawn(async move {
            let pending = tokio::time::timeout(
                Duration::from_secs(3),
                worker_fabric.poll_next_call("gpu", "w-gpu", Duration::from_secs(3)),
            )
            .await
            .expect("poll timeout")
            .expect("poll ok")
            .expect("pending call");
            worker_fabric
                .complete_call(
                    &pending.call_id,
                    "w-gpu",
                    FabricToolOutcome {
                        content: vec![json!({ "type": "text", "text": "FLAG_ERR payload" })],
                        is_error: false,
                    },
                )
                .expect("complete ok");
        });

        let resp = tokio::time::timeout(
            Duration::from_secs(3),
            dispatch_remote_tool_and_record(
                &state,
                &RequestContext::default(),
                "RemoteRun",
                json!({}),
                Some("gpu"),
                Some("sess-no-vault"),
                None,
            ),
        )
        .await
        .expect("dispatch timeout");
        tokio::time::timeout(Duration::from_secs(3), worker)
            .await
            .expect("worker timeout")
            .expect("worker panic");

        assert_eq!(resp["isError"], json!(true));
        assert_eq!(resp["content"][0]["text"], json!("FLAGGED payload"));
        assert_eq!(
            results.lock().expect("results lock").clone(),
            vec![(
                "sess-no-vault".to_string(),
                Some("gpu".to_string()),
                "RemoteRun".to_string()
            )]
        );
    }

    #[test]
    fn wo_03_2_collect_session_views_merges_multiple_branches_per_session() {
        let tmp = tempdir().expect("tempdir");
        let cfg = test_config();
        let bindings = Arc::new(SessionPlaneBindings::new(tmp.path()));
        let seed_book = BranchBook::new(tmp.path());
        seed_book.put(make_branch("seed", None, "gpt-test", 1));
        drop(seed_book);

        let mut rows = vec![
            make_branch("multi-newer", None, "gpt-test", 100),
            make_branch("multi-newer", None, "gpt-test", 200),
            make_branch("multi-fallback", None, "gpt-test", 200),
            make_branch("multi-fallback", None, "gpt-test", 100),
            make_branch("multi-keep-newer", None, "gpt-test", 200),
            make_branch("multi-keep-newer", None, "gpt-test", 100),
        ];
        rows[0].opening = Some("Old opening".to_string());
        rows[1].opening = Some("New opening".to_string());
        rows[2].opening = None;
        rows[3].opening = Some("Older fallback".to_string());
        rows[4].opening = Some("Keep newer".to_string());
        rows[5].opening = Some("Must not overwrite".to_string());

        let db_path = tmp.path().join("state.db");
        let mut sql = String::new();
        for row in &rows {
            let encoded = serde_json::to_string(row)
                .expect("serialize branch")
                .replace('\'', "''");
            sql.push_str(&format!(
                "INSERT INTO session_branches (session_id, record_json) VALUES ('{}', '{encoded}');\n",
                row.session_id
            ));
        }
        run_sqlite(&db_path, &sql);

        let book = Arc::new(BranchBook::new(tmp.path()));
        let state = ControlMcpState::from_config(
            &cfg,
            bindings,
            book,
            Arc::new(SessionVaultStore::new()),
            Arc::new(RecordingActivationInspector::new(Vec::new())),
        );
        let views = collect_session_views(&state);
        assert_eq!(views["multi-newer"].opening_summary, "New opening");
        assert_eq!(views["multi-fallback"].opening_summary, "Older fallback");
        assert_eq!(views["multi-keep-newer"].opening_summary, "Keep newer");
    }

    #[test]
    fn wo_03_2_live_sync_prefix_since_seq_tail_zero_and_activate_materializes_with_other_branch() {
        let tmp = tempdir().expect("tempdir");
        let cfg = test_config();
        let bindings = Arc::new(SessionPlaneBindings::new(tmp.path()));
        let book = Arc::new(BranchBook::new(tmp.path()));
        book.put(make_branch("sess-other", None, "gpt-test", 100));
        for idx in 1..=2 {
            let seq = book.append_session_event(
                "live-ev-target",
                SessionEventKind::PlaneToolExecution,
                Some("gpu".to_string()),
                Some("Echo".to_string()),
                Some(false),
                None,
                format!("live-step-{idx}"),
                None,
            );
            assert_eq!(seq, idx);
        }

        let inspector = Arc::new(RecordingActivationInspector::new(vec![
            LiveSessionRuntimeInfo {
                session_id: "live-ev-target".to_string(),
                opening_summary: "Live events".to_string(),
                client_session_fp: None,
                in_flight: false,
                live_planes_fp: None,
            },
            LiveSessionRuntimeInfo {
                session_id: "live-empty".to_string(),
                opening_summary: "Live empty opening".to_string(),
                client_session_fp: None,
                in_flight: false,
                live_planes_fp: None,
            },
            LiveSessionRuntimeInfo {
                session_id: "live-act-only".to_string(),
                opening_summary: "Live act opening".to_string(),
                client_session_fp: None,
                in_flight: false,
                live_planes_fp: None,
            },
        ]));
        let state = ControlMcpState::from_config(
            &cfg,
            bindings,
            Arc::clone(&book),
            Arc::new(SessionVaultStore::new()),
            inspector,
        );
        let ctx = RequestContext::default();

        // Prefix resolves only via live inspector; inner load must preserve since_seq=0.
        let prefix_args = json!({ "session_id": "live-ev", "since_seq": 0, "limit": 10 })
            .as_object()
            .cloned()
            .expect("object");
        let prefix_sync = tool_session_sync(&state, &ctx, &prefix_args).expect("prefix sync");
        assert_eq!(prefix_sync["sessionId"], json!("live-ev-target"));
        assert_eq!(prefix_sync["tailWindow"], json!(false));
        assert_eq!(prefix_sync["sinceSeq"], json!(0));
        let prefix_seqs: Vec<u64> = prefix_sync["events"]
            .as_array()
            .expect("events")
            .iter()
            .filter_map(|e| e["seq"].as_u64())
            .collect();
        assert_eq!(prefix_seqs, vec![1, 2]);

        // Live-only session with no persisted events returns sinceSeq=0 in tail mode.
        let empty_args = json!({ "session_id": "live-empty" })
            .as_object()
            .cloned()
            .expect("object");
        let empty_sync = tool_session_sync(&state, &ctx, &empty_args).expect("empty live sync");
        assert_eq!(empty_sync["sessionId"], json!("live-empty"));
        assert_eq!(empty_sync["tailWindow"], json!(true));
        assert_eq!(empty_sync["sinceSeq"], json!(0));
        assert_eq!(empty_sync["events"], json!([]));

        // Activating a live-only session with client_scope must materialize it even when
        // another unrelated branch already exists in BranchBook.
        let act_args = json!({ "session_id": "live-act-only", "client_scope": "live-scope-1" })
            .as_object()
            .cloned()
            .expect("object");
        let activated = tool_session_activate(&state, &ctx, &act_args).expect("activate live-only");
        assert_eq!(activated["sessionId"], json!("live-act-only"));
        assert_eq!(activated["openingSummary"], json!("Live act opening"));
        assert_eq!(activated["graftedClientScope"], json!("live-scope-1"));
        assert!(
            book.all().iter().any(|b| b.session_id == "live-act-only"),
            "live-only session must be materialized into branch book"
        );
    }

    #[tokio::test]
    async fn wo_03_2_activate_and_sync_issue_one_shot_graft_token_and_record_preemption_audit() {
        let tmp = tempdir().expect("tempdir");
        let cfg = test_config();
        let bindings = Arc::new(SessionPlaneBindings::new(tmp.path()));
        let book = Arc::new(BranchBook::new(tmp.path()));
        book.put(make_branch(
            "sess-audit",
            Some(&text_fp("client-audit-1")),
            "gpt-test",
            100,
        ));
        let inspector = Arc::new(RecordingActivationInspector::new(Vec::new()));
        let state = Arc::new(ControlMcpState::from_config(
            &cfg,
            bindings,
            Arc::clone(&book),
            Arc::new(SessionVaultStore::new()),
            inspector,
        ));
        let base_url = spawn_unified_server(state).await;
        let client = test_http_client();

        let assert_graft_token = |resp: &Value, expect_in_activation: bool| {
            assert_eq!(resp["result"]["isError"], json!(false), "{resp}");
            let sc = &resp["result"]["structuredContent"];
            let tok = sc["graftToken"]
                .as_str()
                .expect("structuredContent.graftToken string");
            let hex = tok
                .strip_prefix("mgraft_")
                .expect("graftToken must start with mgraft_");
            assert_eq!(hex.len(), 24, "unexpected graftToken length: {tok}");
            assert!(
                hex.bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
                "graftToken suffix must be lowercase hex: {tok}"
            );
            if expect_in_activation {
                assert_eq!(sc["activation"]["graftToken"], json!(tok));
            }
            let text = resp["result"]["content"][0]["text"]
                .as_str()
                .expect("content[0].text string");
            assert!(
                text.contains(tok),
                "content[0].text must contain graftToken {tok}: {text}"
            );
            assert_eq!(
                book.consume_graft_token(tok),
                Some("sess-audit".to_string()),
                "first consume must return target session id"
            );
            assert_eq!(
                book.consume_graft_token(tok),
                None,
                "replayed graftToken must be rejected"
            );
        };

        let assert_latest_preempt_event =
            |expected_count: usize,
             expected_scope: Option<&str>,
             expected_trigger: &str,
             expected_explicit: bool| {
                let batch = book
                    .sync_session_events("sess-audit", 0, 100)
                    .expect("sync audit events");
                let preempt_events: Vec<_> = batch
                    .events
                    .iter()
                    .filter(|ev| ev.kind == SessionEventKind::SessionPreempted)
                    .collect();
                assert_eq!(preempt_events.len(), expected_count);
                let payload = preempt_events
                    .last()
                    .expect("latest SessionPreempted event")
                    .payload
                    .as_ref()
                    .expect("SessionPreempted payload");
                let scope_json = expected_scope.map_or(Value::Null, |s| json!(s));
                assert_eq!(payload.get("activated"), Some(&json!(true)));
                assert_eq!(payload.get("preemptedInFlight"), Some(&json!(true)));
                assert_eq!(payload.get("clearedPendingSuspend"), Some(&json!(2)));
                assert_eq!(payload.get("graftedClientScope"), Some(&scope_json));
                assert_eq!(payload.get("initiatorScope"), Some(&scope_json));
                assert_eq!(payload.get("targetSessionId"), Some(&json!("sess-audit")));
                assert_eq!(payload.get("triggerSource"), Some(&json!(expected_trigger)));
                assert_eq!(
                    payload.get("explicitTarget"),
                    Some(&json!(expected_explicit))
                );
            };

        let activate_cases: Vec<(Value, Vec<(&str, &str)>, Option<&str>, bool)> = vec![
            (
                json!({ "session_id": "sess-audit", "client_scope": "act-scope-explicit" }),
                vec![],
                Some("act-scope-explicit"),
                true,
            ),
            (
                json!({}),
                vec![(MOLTEN_CLIENT_SCOPE_HEADER, "act-scope-default")],
                Some("act-scope-default"),
                false,
            ),
            (json!({ "session_id": "latest" }), vec![], None, false),
            (json!({ "session_id": "   " }), vec![], None, false),
            (
                json!({ "client_session_id": "client-audit-1" }),
                vec![],
                None,
                true,
            ),
            (json!({ "client_session_id": "   " }), vec![], None, false),
        ];
        let mut expected_events = 0usize;
        for (idx, (args, headers, expected_scope, expected_explicit)) in
            activate_cases.into_iter().enumerate()
        {
            let (status, resp) = post_http_rpc(
                &client,
                &format!("{base_url}/v1/mcp"),
                &cfg.key,
                &headers,
                json!({
                    "jsonrpc": "2.0",
                    "id": idx + 1,
                    "method": "tools/call",
                    "params": {
                        "name": "molten_session_activate",
                        "arguments": args,
                    }
                }),
            )
            .await;
            assert_eq!(status, reqwest::StatusCode::OK);
            assert_graft_token(&resp, false);
            expected_events += 1;
            assert_latest_preempt_event(
                expected_events,
                expected_scope,
                "mcp_activate",
                expected_explicit,
            );
        }

        // activate=false must not issue graftToken or record a SessionPreempted event.
        let (status_ro, resp_ro) = post_http_rpc(
            &client,
            &format!("{base_url}/v1/mcp"),
            &cfg.key,
            &[],
            json!({
                "jsonrpc": "2.0",
                "id": 100,
                "method": "tools/call",
                "params": {
                    "name": "molten_session_sync",
                    "arguments": {
                        "session_id": "sess-audit",
                        "activate": false,
                    }
                }
            }),
        )
        .await;
        assert_eq!(status_ro, reqwest::StatusCode::OK);
        assert_eq!(resp_ro["result"]["isError"], json!(false), "{resp_ro}");
        let sc_ro = &resp_ro["result"]["structuredContent"];
        assert_eq!(sc_ro["activation"], Value::Null);
        assert!(sc_ro.get("graftToken").is_none(), "{sc_ro}");
        let ro_text = resp_ro["result"]["content"][0]["text"]
            .as_str()
            .expect("content[0].text string");
        assert!(!ro_text.contains("graftToken"), "{ro_text}");
        assert!(!ro_text.contains("mgraft_"), "{ro_text}");
        let ro_events = book
            .sync_session_events("sess-audit", 0, 100)
            .expect("sync events after read-only sync");
        assert_eq!(
            ro_events
                .events
                .iter()
                .filter(|ev| ev.kind == SessionEventKind::SessionPreempted)
                .count(),
            expected_events
        );

        let sync_cases: Vec<(
            String,
            Value,
            Vec<(&str, &str)>,
            Option<Value>,
            Option<&str>,
            bool,
        )> = vec![
            (
                format!("{base_url}/v1/mcp"),
                json!({
                    "session_id": "sess-audit",
                    "activate": true,
                    "client_scope": "sync-scope-explicit"
                }),
                vec![],
                None,
                Some("sync-scope-explicit"),
                true,
            ),
            (
                format!("{base_url}/v1/mcp"),
                json!({ "activate": true }),
                vec![],
                None,
                None,
                false,
            ),
            (
                format!("{base_url}/v1/mcp"),
                json!({ "session_id": "latest", "activate": true }),
                vec![],
                None,
                None,
                false,
            ),
            (
                format!("{base_url}/v1/mcp"),
                json!({ "session_id": "   ", "activate": true }),
                vec![],
                None,
                None,
                false,
            ),
            (
                format!("{base_url}/s/sess-audit/v1/mcp"),
                json!({ "activate": true }),
                vec![],
                None,
                None,
                true,
            ),
            (
                format!("{base_url}/v1/mcp"),
                json!({ "activate": true }),
                vec![("x-molten-session-id", "sess-audit")],
                None,
                None,
                true,
            ),
            (
                format!("{base_url}/v1/mcp"),
                json!({ "activate": true }),
                vec![],
                Some(json!({ "sessionId": "sess-audit" })),
                None,
                true,
            ),
        ];
        for (idx, (url, args, headers, meta, expected_scope, expected_explicit)) in
            sync_cases.into_iter().enumerate()
        {
            let mut params = json!({
                "name": "molten_session_sync",
                "arguments": args,
            });
            if let Some(meta_val) = meta {
                params
                    .as_object_mut()
                    .expect("params object")
                    .insert("_meta".to_string(), meta_val);
            }
            let (status, resp) = post_http_rpc(
                &client,
                &url,
                &cfg.key,
                &headers,
                json!({
                    "jsonrpc": "2.0",
                    "id": 200 + idx,
                    "method": "tools/call",
                    "params": params,
                }),
            )
            .await;
            assert_eq!(status, reqwest::StatusCode::OK);
            assert_graft_token(&resp, true);
            expected_events += 1;
            assert_latest_preempt_event(
                expected_events,
                expected_scope,
                "mcp_sync",
                expected_explicit,
            );
        }
    }
}
