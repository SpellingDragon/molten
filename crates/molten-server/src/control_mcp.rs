//! South-bound control-plane MCP endpoint (`POST /v1/mcp/control`) exposing plane, session
//! and vault tools over JSON-RPC 2.0.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use axum::routing::post;
use molten_core::config::{FeaturesConfig, MoltenConfig};
use molten_core::history::text_fp;
use molten_core::planes::{
    ExecutionPlaneSpec, MOLTEN_CONTROL_TOOL_NAMES, PlaneResolveError, SessionPlaneBindings,
    is_valid_plane_id, planes_fingerprint, resolve_plane_ids, validate_plane_specs,
};
use molten_core::session::BranchBook;
use molten_core::vault::{SessionVaultPolicy, SessionVaultStore, VaultPatternSpec};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use subtle::ConstantTimeEq;

const MAX_CONTROL_BODY_BYTES: usize = 1024 * 1024;
const OPENING_SUMMARY_MAX_CHARS: usize = 120;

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
}

/// Shared state for the control-plane MCP endpoint.
pub struct ControlMcpState {
    pub key: String,
    pub features: FeaturesConfig,
    pub static_planes: Vec<ExecutionPlaneSpec>,
    pub allowed_planes: Option<Vec<String>>,
    pub bindings: Arc<SessionPlaneBindings>,
    pub book: Arc<BranchBook>,
    pub vault: Arc<SessionVaultStore>,
    pub inspector: Arc<dyn SessionRuntimeInspector>,
}

impl ControlMcpState {
    /// Builds state from the loaded config; the allowed_planes ceiling is the intersection of
    /// every configured backend whitelist (backends without `allowed_planes` do not constrain).
    pub fn from_config(
        cfg: &MoltenConfig,
        bindings: Arc<SessionPlaneBindings>,
        book: Arc<BranchBook>,
        vault: Arc<SessionVaultStore>,
        inspector: Arc<dyn SessionRuntimeInspector>,
    ) -> Self {
        Self {
            key: cfg.key.clone(),
            features: cfg.features,
            static_planes: cfg.execution_planes.clone(),
            allowed_planes: allowed_planes_ceiling(cfg),
            bindings,
            book,
            vault,
            inspector,
        }
    }
}

fn allowed_planes_ceiling(cfg: &MoltenConfig) -> Option<Vec<String>> {
    let mut lists = [
        cfg.acp.allowed_planes.as_ref(),
        cfg.dsh.allowed_planes.as_ref(),
        cfg.claude.allowed_planes.as_ref(),
    ]
    .into_iter()
    .flatten();
    let first = lists.next()?;
    let mut ceiling: Vec<String> = first.iter().map(|id| id.trim().to_string()).collect();
    for list in lists {
        let allowed: BTreeSet<&str> = list.iter().map(|id| id.trim()).collect();
        ceiling.retain(|id| allowed.contains(id.as_str()));
    }
    ceiling.sort();
    ceiling.dedup();
    Some(ceiling)
}

/// Router exposing the control-plane MCP endpoint at `POST /v1/mcp/control`.
pub fn control_mcp_router(state: Arc<ControlMcpState>) -> Router {
    Router::new()
        .route("/v1/mcp/control", post(handle_control_mcp))
        .with_state(state)
}

pub async fn handle_control_mcp(
    State(state): State<Arc<ControlMcpState>>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    if !control_enabled(&state.features) {
        return json_response(
            StatusCode::NOT_FOUND,
            json!({
                "error": "control_mcp_disabled",
                "message": "control MCP is disabled: enable features.multi_plane or features.vault_redaction",
            }),
        );
    }
    if !is_authorized(&headers, &state.key) {
        return json_response(StatusCode::UNAUTHORIZED, json!({ "error": "unauthorized" }));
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
        "tools/list" => jsonrpc_result(id, json!({ "tools": tool_defs(&state) })),
        "tools/call" => match call_tool_request(&state, &params) {
            Ok(result) => jsonrpc_result(id, result),
            Err((code, message)) => jsonrpc_error(id, code, &message),
        },
        _ => jsonrpc_error(id, -32601, "method not found"),
    };
    json_response(StatusCode::OK, response)
}

fn control_enabled(features: &FeaturesConfig) -> bool {
    features.multi_plane || features.vault_redaction
}

fn is_authorized(headers: &HeaderMap, expected_key: &str) -> bool {
    if expected_key.is_empty() {
        return false;
    }
    if let Some(auth) = headers.get("authorization").and_then(|v| v.to_str().ok())
        && let Some(token) = auth
            .strip_prefix("Bearer ")
            .or_else(|| auth.strip_prefix("bearer "))
        && constant_time_eq(token.trim(), expected_key)
    {
        return true;
    }
    if let Some(xkey) = headers.get("x-api-key").and_then(|v| v.to_str().ok())
        && constant_time_eq(xkey.trim(), expected_key)
    {
        return true;
    }
    false
}

fn constant_time_eq(a: &str, b: &str) -> bool {
    let ab = a.as_bytes();
    let bb = b.as_bytes();
    ab.len() == bb.len() && bool::from(ab.ct_eq(bb))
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
    if !tool_enabled(&state.features, name) {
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

fn tool_enabled(features: &FeaturesConfig, name: &str) -> bool {
    match name {
        "molten_plane_list"
        | "molten_plane_upsert"
        | "molten_plane_delete"
        | "molten_session_list"
        | "molten_session_bind_planes" => features.multi_plane,
        "molten_vault_status" | "molten_vault_add_pattern" | "molten_vault_set_policy" => {
            features.vault_redaction
        }
        _ => false,
    }
}

fn tool_defs(state: &ControlMcpState) -> Vec<Value> {
    MOLTEN_CONTROL_TOOL_NAMES
        .iter()
        .filter(|name| tool_enabled(&state.features, name))
        .filter_map(|name| tool_definition(name))
        .collect()
}

fn tool_definition(name: &str) -> Option<Value> {
    match name {
        "molten_plane_list" => Some(json!({
            "name": name,
            "description": "List execution plane templates (static config plus control-plane templates) and the server allowed_planes ceiling. Plane param values are never returned.",
            "inputSchema": {
                "type": "object",
                "properties": {},
                "additionalProperties": false,
            },
        })),
        "molten_plane_upsert" => Some(json!({
            "name": name,
            "description": "Create or replace a control-plane execution plane template. The id must match ^[a-z0-9][a-z0-9_-]{0,31}$ and stay within the server allowed_planes ceiling.",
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
            "description": "List known sessions with readable opening summaries, in-flight status and bound execution planes.",
            "inputSchema": {
                "type": "object",
                "properties": {},
                "additionalProperties": false,
            },
        })),
        "molten_session_bind_planes" => Some(json!({
            "name": name,
            "description": "Bind execution planes to a session located by session_id or client x-session-id; template id strings and inline plane specs may be mixed. Returns stagedForReload=true when an in-flight turn delays the reload to the next turn.",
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
        "molten_vault_status" => tool_vault_status(state, map),
        "molten_vault_add_pattern" => tool_vault_add_pattern(state, map),
        "molten_vault_set_policy" => tool_vault_set_policy(state, map),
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

fn tool_plane_list(state: &ControlMcpState) -> Result<Value, String> {
    let dynamic: BTreeSet<String> = state
        .bindings
        .templates()
        .into_iter()
        .map(|spec| spec.id)
        .collect();
    let rows: Vec<Value> = merged_templates(state)
        .iter()
        .map(|spec| {
            let source = if dynamic.contains(&spec.id) {
                "dynamic"
            } else {
                "static"
            };
            plane_payload(spec, source)
        })
        .collect();
    Ok(json!({
        "allowedPlanes": state.allowed_planes.clone(),
        "templates": rows,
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

fn tool_session_list(state: &ControlMcpState) -> Result<Value, String> {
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
        view.client_session_fp = branch.client_session_fp.filter(|fp| !fp.is_empty());
        view.model = branch.model;
        view.backend = branch.backend;
        view.last_active_at = Some(branch.at);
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
    let mut ordered: Vec<SessionView> = views.into_values().collect();
    ordered.sort_by(|a, b| {
        b.last_active_at
            .unwrap_or(0)
            .cmp(&a.last_active_at.unwrap_or(0))
            .then_with(|| a.session_id.cmp(&b.session_id))
    });
    let sessions: Vec<Value> = ordered
        .into_iter()
        .map(|view| {
            let specs: Vec<ExecutionPlaneSpec> = state
                .book
                .plane_binding(&view.session_id)
                .map(|binding| binding.execution_planes)
                .or_else(|| state.bindings.session_binding(&view.session_id))
                .unwrap_or_default();
            let plane_ids: Vec<String> = specs.iter().map(|plane| plane.id.clone()).collect();
            let planes_fp = (!specs.is_empty()).then(|| planes_fingerprint(&specs));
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
            })
        })
        .collect();
    Ok(json!({ "sessions": sessions }))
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
    in_flight: bool,
    live_planes_fp: Option<String>,
}

fn resolve_plane_entry(
    state: &ControlMcpState,
    templates: &[ExecutionPlaneSpec],
    entry: &Value,
) -> Result<ExecutionPlaneSpec, String> {
    let allowed = state.allowed_planes.as_deref();
    match entry {
        Value::String(raw) => {
            let ids = vec![raw.trim().to_string()];
            resolve_plane_ids(&ids, templates, allowed)
                .map_err(|err| err.to_string())?
                .into_iter()
                .next()
                .ok_or_else(|| "plane id is empty".to_string())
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
    let templates = merged_templates(state);
    let mut planes: Vec<ExecutionPlaneSpec> = Vec::new();
    for entry in &entries {
        let spec = resolve_plane_entry(state, &templates, entry)?;
        if planes.iter().any(|existing| existing.id == spec.id) {
            continue;
        }
        planes.push(spec);
    }
    if planes.is_empty() {
        state
            .book
            .clear_plane_binding(&session.session_id)
            .map_err(|err| format!("persist failed: {err}"))?;
        state
            .bindings
            .clear_session_binding(&session.session_id)
            .map_err(|err| format!("persist failed: {err}"))?;
        let staged = session.in_flight && session.live_planes_fp.is_some();
        return Ok(json!({
            "sessionId": session.session_id,
            "clientSessionFp": session.client_session_fp,
            "planeIds": [],
            "planesFp": Value::Null,
            "cleared": true,
            "stagedForReload": staged,
        }));
    }
    let record = state
        .book
        .set_plane_binding(
            &session.session_id,
            session.client_session_fp.as_deref(),
            &planes,
        )
        .map_err(|err| format!("persist failed: {err}"))?;
    state
        .bindings
        .set_session_binding(&session.session_id, &planes)
        .map_err(|err| format!("persist failed: {err}"))?;
    let staged =
        session.in_flight && session.live_planes_fp.as_deref() != Some(record.planes_fp.as_str());
    Ok(json!({
        "sessionId": record.session_id,
        "clientSessionFp": record.client_session_fp,
        "planeIds": record.execution_planes.iter().map(|plane| plane.id.clone()).collect::<Vec<_>>(),
        "planesFp": record.planes_fp,
        "stagedForReload": staged,
    }))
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
    resolve_by_session_id(state, &session_id, true).map(Some)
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
        in_flight: live.as_ref().map(|info| info.in_flight).unwrap_or(false),
        live_planes_fp: live.and_then(|info| info.live_planes_fp),
    })
}

fn resolve_by_session_id(
    state: &ControlMcpState,
    session_id: &str,
    require_known: bool,
) -> Result<ResolvedSession, String> {
    if let Some(resolved) = lookup_session_by_id(state, session_id) {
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
        in_flight: false,
        live_planes_fp: None,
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
