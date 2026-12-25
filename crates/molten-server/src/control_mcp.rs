//! South-bound control-plane MCP endpoint (`POST /v1/mcp/control`) exposing plane, session
//! and vault tools over JSON-RPC 2.0.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::{Arc, LazyLock};

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use axum::routing::post;
use molten_core::config::{FeaturesConfig, MoltenConfig};
use molten_core::context_store::{ContextStore, utf8_safe_end};
use molten_core::history::text_fp;
use molten_core::planes::{
    ExecutionPlaneSpec, MOLTEN_CONTROL_TOOL_NAMES, PlaneResolveError, PlaneRouteSource,
    ResolvedPlaneTarget, SessionPlaneBindings, is_valid_plane_id, normalize_workspace_path,
    planes_fingerprint, resolve_target_plane, validate_plane_specs,
};
use molten_core::session::{BranchBook, SessionSelectorError};
use molten_core::ssh_auth::SshAuthVerifier;
use molten_core::vault::{SessionVaultPolicy, SessionVaultStore, VaultPatternSpec};
use molten_mcp::fabric::{ExecutionFabricRegistry, PlaneWorkerRegistration};
use molten_mcp::pool::McpPoolManager;
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use crate::auth::{MaybePeerIp, authorize_request};

const MAX_CONTROL_BODY_BYTES: usize = 1024 * 1024;
const OPENING_SUMMARY_MAX_CHARS: usize = 120;
const DEFAULT_CONTEXT_PAGE_LIMIT: usize = 8192;
const MAX_CONTEXT_PAGE_LIMIT: usize = 65_536;

static SAFE_BLOCK_ID_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[A-Za-z0-9_-]+$").expect("valid block id regex"));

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

/// Shared state for the control-plane MCP endpoint.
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
    pub context_store: Option<Arc<ContextStore>>,
    pub models_provider: Option<Arc<dyn Fn() -> Vec<Value> + Send + Sync>>,
    static_endpoint_plane_ids: Vec<String>,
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
            context_store: None,
            models_provider: None,
            static_endpoint_plane_ids,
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
}

/// Router exposing the control-plane MCP endpoint at `POST /v1/mcp/control`.
pub fn control_mcp_router(state: Arc<ControlMcpState>) -> Router {
    Router::new()
        .route("/v1/mcp/control", post(handle_control_mcp))
        .with_state(state)
}

pub async fn handle_control_mcp(
    State(state): State<Arc<ControlMcpState>>,
    MaybePeerIp(peer_ip): MaybePeerIp,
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
        "initialize" => jsonrpc_result(id, initialize_result(&params)),
        "ping" => jsonrpc_result(id, json!({})),
        "tools/list" => jsonrpc_result(id, json!({ "tools": tool_defs() })),
        "tools/call" => match call_tool_request(&state, &params) {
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

fn call_tool_request(state: &ControlMcpState, params: &Value) -> Result<Value, (i64, String)> {
    let Some(params) = params.as_object() else {
        return Err((-32602, "invalid params: expected an object".to_string()));
    };
    let Some(name) = params.get("name").and_then(Value::as_str) else {
        return Err((-32602, "invalid params: missing tool name".to_string()));
    };
    if !MOLTEN_CONTROL_TOOL_NAMES.contains(&name) {
        return Err((-32602, format!("unknown tool: {name}")));
    }
    let arguments = params.get("arguments").cloned().unwrap_or(Value::Null);
    Ok(match call_tool(state, name, &arguments) {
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
            "description": "Create or replace a control-plane execution plane template. The id must match ^[a-z0-9][a-z0-9_-]{0,31}$.",
            "inputSchema": {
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
            "description": "Explicitly declare activation and take over a session (defaults to 'latest' when both session_id and client_session_id are omitted) for the current control endpoint. Preempts and clears any previous in-flight turn or client-suspended tool interaction while preserving committed history and persisted plane bindings, and optionally rebinds execution planes atomically.",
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

fn call_tool(state: &ControlMcpState, name: &str, arguments: &Value) -> Result<Value, String> {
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
        "molten_session_activate" => tool_session_activate(state, map),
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
            })
        })
        .collect()
}

fn tool_plane_list(state: &ControlMcpState) -> Result<Value, String> {
    let rows = collect_plane_rows(state);
    Ok(json!({
        "allowedPlanes": state.allowed_planes.clone(),
        "defaultPlane": effective_default_plane(state),
        "templates": rows,
        "planes": rows,
    }))
}

fn tool_plane_upsert(state: &ControlMcpState, map: &Map<String, Value>) -> Result<Value, String> {
    let spec = ExecutionPlaneSpec {
        id: arg_str(map, "id").unwrap_or("").trim().to_string(),
        description: arg_str(map, "description").unwrap_or("").to_string(),
        params: map
            .get("params")
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default(),
        inject_plane_key: arg_bool(map, "inject_plane_key").unwrap_or(true),
    };
    let spec = validate_plane_specs(vec![spec], state.allowed_planes.as_deref())
        .map_err(|err| err.to_string())?
        .into_iter()
        .next()
        .ok_or_else(|| "empty plane spec".to_string())?;
    state
        .bindings
        .upsert_template(&spec)
        .map_err(|err| format!("persist failed: {err}"))?;
    Ok(json!({
        "upserted": true,
        "plane": plane_payload(&spec, "dynamic"),
    }))
}

fn tool_plane_delete(state: &ControlMcpState, map: &Map<String, Value>) -> Result<Value, String> {
    let id = arg_str(map, "id").unwrap_or("").trim();
    check_plane_allowed(id, state.allowed_planes.as_deref()).map_err(|err| err.to_string())?;
    let deleted = state
        .bindings
        .delete_template(id)
        .map_err(|err| format!("persist failed: {err}"))?;
    Ok(json!({ "id": id, "deleted": deleted }))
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
    json!({
        "sessionId": view.session_id,
        "openingSummary": view.opening_summary,
        "clientSessionFp": view.client_session_fp,
        "model": view.model,
        "backend": view.backend,
        "lastActiveAt": view.last_active_at,
        "inFlight": view.in_flight,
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
            view.client_session_fp = branch.client_session_fp.filter(|fp| !fp.is_empty());
            view.model = branch.model;
            view.backend = branch.backend;
            view.last_active_at = Some(branch.at);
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
        return Ok(json!({
            "sessionId": update.session_id,
            "clientSessionFp": update.client_session_fp,
            "planeIds": [],
            "planesFp": Value::Null,
            "cleared": true,
            "stagedForReload": false,
            "immediate": true,
            "effectivePlane": update.resolved.plane.as_ref().map(|plane| plane.id.clone()),
            "routeSource": update.resolved.source,
        }));
    }
    let update = update_session_plane_binding(state, &session, &planes)?;
    Ok(json!({
        "sessionId": update.session_id,
        "clientSessionFp": update.client_session_fp,
        "planeIds": update.planes.iter().map(|plane| plane.id.clone()).collect::<Vec<_>>(),
        "planesFp": update.planes_fp,
        "stagedForReload": false,
        "immediate": true,
        "effectivePlane": update.resolved.plane.as_ref().map(|plane| plane.id.clone()),
        "routeSource": update.resolved.source,
    }))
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
    let mut ids: Vec<String> = state
        .inspector
        .live_sessions()
        .into_iter()
        .map(|info| info.session_id)
        .filter(|id| !id.is_empty())
        .collect();
    ids.sort();
    ids.dedup();
    if selector.eq_ignore_ascii_case("latest") {
        return Ok(ids.pop());
    }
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
        assert_eq!(MOLTEN_CONTROL_TOOL_NAMES.len(), 15);
        assert!(MOLTEN_CONTROL_TOOL_NAMES.contains(&"molten_session_activate"));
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
}
