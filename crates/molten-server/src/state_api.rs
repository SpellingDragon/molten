//! Always-on global state, session, transcript, context-block, execution-plane, and
//! workspace-binding REST API (`GET /v1/state`, `/v1/sessions*`, `/v1/planes*`, `/v1/workspaces`).

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::extract::{ConnectInfo, Path, Query, Request, State};
use axum::http::{HeaderMap, StatusCode};
use axum::middleware::{self, Next};
use axum::response::Response;
use axum::routing::{get, put};
use molten_core::context_store::{ContextStore, utf8_safe_end};
use molten_core::history::CLIENT_SESSION_HEADERS;
use molten_core::planes::{
    ExecutionPlaneSpec, PlaneEndpointSpec, PlaneRouteSource, SessionPlaneBindings,
    endpoint_workspace_hint, is_valid_plane_id, normalize_workspace_path, resolve_target_plane,
    validate_plane_endpoints,
};
use molten_core::session::{
    BranchBook, BranchRecord, SessionEventKind, SessionSelectorError, SessionSyncBatch,
};
use molten_core::ssh_auth::SshAuthVerifier;
use molten_mcp::fabric::{ExecutionFabricRegistry, PlaneExecutionState};
use molten_mcp::pool::McpPoolManager;
use serde_json::{Map, Value, json};

use crate::auth::authorize_request;
use crate::control_mcp::{LiveSessionRuntimeInfo, SessionExecutionPhase, SessionRuntimeInspector};

const MAX_STATE_API_BODY_BYTES: usize = 1024 * 1024;
const OPENING_SUMMARY_MAX_CHARS: usize = 120;
const DEFAULT_CONTEXT_LIMIT_BYTES: usize = 8192;
const MIN_CONTEXT_LIMIT_BYTES: usize = 32;
const MAX_CONTEXT_LIMIT_BYTES: usize = 65_536;
const MAX_BLOCK_ID_LEN: usize = 256;
const DEFAULT_SYNC_LIMIT: usize = 100;
const MAX_SYNC_LIMIT: usize = 500;
const MOLTEN_CLIENT_SCOPE_HEADER: &str = "x-molten-client-scope";

pub struct StateApiContext {
    pub key: String,
    pub ssh_auth: Option<Arc<SshAuthVerifier>>,
    pub static_planes: Vec<ExecutionPlaneSpec>,
    pub static_workspaces: BTreeMap<String, String>,
    pub static_default_plane: Option<String>,
    pub state_dir: PathBuf,
    pub book: Arc<BranchBook>,
    pub bindings: Arc<SessionPlaneBindings>,
    pub context_store: Arc<ContextStore>,
    pub execution_fabric: Arc<ExecutionFabricRegistry>,
    pub mcp_pool: Option<Arc<McpPoolManager>>,
    pub inspector: Arc<dyn SessionRuntimeInspector>,
    pub models_provider: Arc<dyn Fn() -> Vec<Value> + Send + Sync>,
    #[allow(clippy::type_complexity)]
    pub on_session_delete: Option<Arc<dyn Fn(&str) + Send + Sync>>,
}

pub fn state_api_router(ctx: Arc<StateApiContext>) -> Router {
    Router::new()
        .route("/v1/state", get(handle_state))
        .route("/v1/sessions", get(handle_sessions_list))
        .route(
            "/v1/sessions/:id",
            get(handle_session_get)
                .patch(handle_session_patch)
                .delete(handle_session_delete),
        )
        .route("/v1/sessions/:id/events", get(handle_session_events))
        .route(
            "/v1/sessions/:id/transcript",
            get(handle_session_transcript),
        )
        .route("/v1/sessions/:id/context", get(handle_session_context_list))
        .route(
            "/v1/sessions/:id/context/:block_id",
            get(handle_session_context_read),
        )
        .route("/v1/planes", get(handle_planes_list))
        .route(
            "/v1/planes/:id",
            put(handle_plane_put).delete(handle_plane_delete),
        )
        .route(
            "/v1/workspaces",
            get(handle_workspaces_list)
                .put(handle_workspace_put)
                .delete(handle_workspace_delete),
        )
        .route_layer(middleware::from_fn_with_state(
            Arc::clone(&ctx),
            require_gateway_auth,
        ))
        .with_state(ctx)
}

async fn require_gateway_auth(
    State(ctx): State<Arc<StateApiContext>>,
    request: Request,
    next: Next,
) -> Response {
    let peer_ip = request
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .map(|ci| ci.0.ip());
    let decision = authorize_request(
        ctx.ssh_auth.as_deref(),
        &ctx.key,
        request.headers(),
        peer_ip,
    );
    if !decision.is_ok() {
        return json_response(
            StatusCode::UNAUTHORIZED,
            json!({ "error": decision.denial_reason() }),
        );
    }
    next.run(request).await
}

fn json_response(status: StatusCode, value: Value) -> Response {
    let bytes = serde_json::to_vec(&value).unwrap_or_else(|_| b"{}".to_vec());
    Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .body(Body::from(bytes))
        .unwrap_or_else(|_| Response::new(Body::empty()))
}

async fn read_json_object(body: Body) -> Result<Map<String, Value>, Response> {
    let bytes = to_bytes(body, MAX_STATE_API_BODY_BYTES)
        .await
        .map_err(|_| {
            json_response(
                StatusCode::PAYLOAD_TOO_LARGE,
                json!({ "error": "payload_too_large" }),
            )
        })?;
    let parsed: Value = serde_json::from_slice(&bytes).map_err(|err| {
        json_response(
            StatusCode::BAD_REQUEST,
            json!({
                "error": "invalid_json",
                "message": format!("invalid JSON body: {err}"),
            }),
        )
    })?;
    parsed.as_object().cloned().ok_or_else(|| {
        json_response(
            StatusCode::BAD_REQUEST,
            json!({
                "error": "invalid_json",
                "message": "expected a JSON object body",
            }),
        )
    })
}

fn merged_templates(ctx: &StateApiContext) -> (Vec<ExecutionPlaneSpec>, BTreeSet<String>) {
    let mut by_id: BTreeMap<String, ExecutionPlaneSpec> = BTreeMap::new();
    for spec in &ctx.static_planes {
        let id = spec.id.trim();
        if !id.is_empty() {
            let mut cloned = spec.clone();
            cloned.id = id.to_string();
            by_id.insert(id.to_string(), cloned);
        }
    }
    let mut dynamic_ids: BTreeSet<String> = BTreeSet::new();
    for spec in ctx.bindings.templates() {
        let id = spec.id.trim();
        if !id.is_empty() {
            let mut cloned = spec.clone();
            cloned.id = id.to_string();
            dynamic_ids.insert(id.to_string());
            by_id.insert(id.to_string(), cloned);
        }
    }
    (by_id.into_values().collect(), dynamic_ids)
}

struct WorkspaceRow {
    workspace: String,
    plane: String,
    source: &'static str,
}

fn merged_workspaces(ctx: &StateApiContext) -> (BTreeMap<String, String>, Vec<WorkspaceRow>) {
    let mut combined: BTreeMap<String, (String, &'static str)> = BTreeMap::new();
    for (raw_ws, raw_plane) in &ctx.static_workspaces {
        let plane = raw_plane.trim();
        if plane.is_empty() {
            continue;
        }
        if let Some(norm) = normalize_workspace_path(raw_ws) {
            combined.insert(norm, (plane.to_string(), "static"));
        }
    }
    for (raw_ws, raw_plane) in ctx.bindings.workspace_bindings() {
        let plane = raw_plane.trim();
        if plane.is_empty() {
            continue;
        }
        if let Some(norm) = normalize_workspace_path(&raw_ws) {
            combined.insert(norm, (plane.to_string(), "dynamic"));
        }
    }
    let mut route_map: BTreeMap<String, String> = BTreeMap::new();
    let mut rows: Vec<WorkspaceRow> = Vec::with_capacity(combined.len());
    for (workspace, (plane, source)) in combined {
        route_map.insert(workspace.clone(), plane.clone());
        rows.push(WorkspaceRow {
            workspace,
            plane,
            source,
        });
    }
    (route_map, rows)
}

fn effective_default_plane(ctx: &StateApiContext) -> Option<String> {
    ctx.bindings
        .default_plane()
        .or_else(|| ctx.static_default_plane.clone())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn is_known_plane(ctx: &StateApiContext, templates: &[ExecutionPlaneSpec], plane_id: &str) -> bool {
    plane_id == "local"
        || templates.iter().any(|spec| spec.id == plane_id)
        || ctx.execution_fabric.has_fabric_target(plane_id)
}

fn plane_spec_for(plane_id: &str, templates: &[ExecutionPlaneSpec]) -> ExecutionPlaneSpec {
    templates
        .iter()
        .find(|spec| spec.id == plane_id)
        .cloned()
        .unwrap_or_else(|| ExecutionPlaneSpec {
            id: plane_id.to_string(),
            description: String::new(),
            params: Map::new(),
            inject_plane_key: true,
        })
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

#[derive(Default)]
struct SessionAggregate {
    session_id: String,
    model: String,
    backend: Option<String>,
    items: usize,
    in_flight: bool,
    last_active_at: Option<i64>,
    opening_summary: String,
    client_session_fp: Option<String>,
}

fn apply_branch(agg: &mut SessionAggregate, branch: &BranchRecord) {
    let replace = match agg.last_active_at {
        None => true,
        Some(prev_at) => branch.at > prev_at || (branch.at == prev_at && branch.items >= agg.items),
    };
    if !replace {
        return;
    }
    agg.model = branch.model.clone();
    agg.backend = branch.backend.clone();
    agg.items = branch.items;
    agg.last_active_at = Some(branch.at);
    if let Some(opening) = branch.opening.as_deref() {
        let summary = summarize_opening(opening);
        if !summary.is_empty() {
            agg.opening_summary = summary;
        }
    }
    if let Some(fp) = branch
        .client_session_fp
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        agg.client_session_fp = Some(fp.to_string());
    }
}

fn apply_live(agg: &mut SessionAggregate, info: &LiveSessionRuntimeInfo) {
    let summary = summarize_opening(&info.opening_summary);
    if !summary.is_empty() {
        agg.opening_summary = summary;
    }
    if agg.client_session_fp.is_none() {
        agg.client_session_fp = info
            .client_session_fp
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned);
    }
    agg.in_flight = info.in_flight;
}

fn collect_session_aggregates(ctx: &StateApiContext) -> Vec<SessionAggregate> {
    let mut by_id: BTreeMap<String, SessionAggregate> = BTreeMap::new();
    for branch in ctx.book.all() {
        if branch.session_id.trim().is_empty() {
            continue;
        }
        let agg = by_id
            .entry(branch.session_id.clone())
            .or_insert_with(|| SessionAggregate {
                session_id: branch.session_id.clone(),
                ..SessionAggregate::default()
            });
        apply_branch(agg, &branch);
    }
    for info in ctx.inspector.live_sessions() {
        if info.session_id.trim().is_empty() {
            continue;
        }
        let agg = by_id
            .entry(info.session_id.clone())
            .or_insert_with(|| SessionAggregate {
                session_id: info.session_id.clone(),
                ..SessionAggregate::default()
            });
        apply_live(agg, &info);
    }
    let mut ordered: Vec<SessionAggregate> = by_id.into_values().collect();
    ordered.sort_by(|a, b| {
        b.last_active_at
            .unwrap_or(0)
            .cmp(&a.last_active_at.unwrap_or(0))
            .then_with(|| a.session_id.cmp(&b.session_id))
    });
    ordered
}

fn session_aggregate_by_id(ctx: &StateApiContext, sid: &str) -> SessionAggregate {
    let mut agg = SessionAggregate {
        session_id: sid.to_string(),
        ..SessionAggregate::default()
    };
    for branch in ctx.book.all() {
        if branch.session_id == sid {
            apply_branch(&mut agg, &branch);
        }
    }
    if let Some(info) = ctx.inspector.session_by_id(sid) {
        apply_live(&mut agg, &info);
    }
    if agg.client_session_fp.is_none() {
        agg.client_session_fp = ctx
            .book
            .plane_binding(sid)
            .and_then(|binding| binding.client_session_fp)
            .filter(|s| !s.trim().is_empty());
    }
    agg
}

fn session_explicit_binding(ctx: &StateApiContext, sid: &str) -> Option<Vec<ExecutionPlaneSpec>> {
    ctx.book
        .plane_binding(sid)
        .map(|binding| binding.execution_planes)
        .filter(|list| !list.is_empty())
        .or_else(|| {
            ctx.bindings
                .session_binding(sid)
                .filter(|list| !list.is_empty())
        })
}

fn resolve_session_route(
    session_bound: Option<&[ExecutionPlaneSpec]>,
    workspace: Option<&str>,
    ws_map: &BTreeMap<String, String>,
    default_plane: Option<&str>,
    templates: &[ExecutionPlaneSpec],
) -> (Option<ExecutionPlaneSpec>, &'static str, Option<String>) {
    match resolve_target_plane(
        None,
        None,
        session_bound,
        workspace,
        ws_map,
        default_plane,
        templates,
    ) {
        Ok(resolved) => (
            resolved.plane,
            resolved.source.as_str(),
            resolved.matched_workspace,
        ),
        Err(_) => (None, PlaneRouteSource::ClientFallback.as_str(), None),
    }
}

fn fabric_active_calls_for_session(ctx: &StateApiContext, session_id: &str) -> Vec<String> {
    let mut children: Vec<String> = ctx
        .inspector
        .live_sessions()
        .into_iter()
        .filter(|info| {
            !info.session_id.is_empty()
                && ctx
                    .inspector
                    .parent_session_for_subagent(&info.session_id)
                    .as_deref()
                    == Some(session_id)
        })
        .map(|info| info.session_id)
        .collect();
    children.sort();
    children.dedup();
    let mut calls = ctx.execution_fabric.session_active_calls(session_id);
    for child_sid in children {
        for name in ctx.execution_fabric.session_active_calls(&child_sid) {
            if !calls.iter().any(|existing| existing == &name) {
                calls.push(name);
            }
        }
    }
    calls
}

fn effective_session_phase(ctx: &StateApiContext, session_id: &str) -> SessionExecutionPhase {
    if !fabric_active_calls_for_session(ctx, session_id).is_empty() {
        SessionExecutionPhase::ExecutingRemote
    } else {
        ctx.inspector.session_execution_phase(session_id)
    }
}

fn effective_session_active_calls(ctx: &StateApiContext, session_id: &str) -> Vec<String> {
    let mut calls = ctx.inspector.session_active_calls(session_id);
    for name in fabric_active_calls_for_session(ctx, session_id) {
        if !calls.iter().any(|existing| existing == &name) {
            calls.push(name);
        }
    }
    calls
}

fn build_session_value(
    ctx: &StateApiContext,
    agg: &SessionAggregate,
    ws_map: &BTreeMap<String, String>,
    default_plane: Option<&str>,
    templates: &[ExecutionPlaneSpec],
) -> Value {
    let workspace = ctx.book.session_workspace(&agg.session_id);
    let session_bound = session_explicit_binding(ctx, &agg.session_id);
    let bound_plane = session_bound
        .as_ref()
        .and_then(|list| list.first())
        .map(|spec| spec.id.clone());
    let (resolved_plane, route_source, matched_workspace) = resolve_session_route(
        session_bound.as_deref(),
        workspace.as_deref(),
        ws_map,
        default_plane,
        templates,
    );
    let effective_plane = resolved_plane.map(|spec| spec.id);
    let phase = effective_session_phase(ctx, &agg.session_id);
    let latest_seq = ctx.book.latest_session_seq(&agg.session_id);
    let active_calls = effective_session_active_calls(ctx, &agg.session_id);
    let mut value = json!({
        "sessionId": agg.session_id,
        "workspace": workspace,
        "boundPlane": bound_plane,
        "effectivePlane": effective_plane,
        "routeSource": route_source,
        "matchedWorkspace": matched_workspace,
        "model": agg.model,
        "backend": agg.backend,
        "items": agg.items,
        "inFlight": agg.in_flight,
        "phase": phase,
        "latestSeq": latest_seq,
        "activeCalls": active_calls,
        "lastActiveAt": agg.last_active_at,
        "openingSummary": agg.opening_summary,
        "clientSessionFp": agg.client_session_fp,
    });
    if let Some(parent_id) = ctx.inspector.parent_session_for_subagent(&agg.session_id)
        && let Some(obj) = value.as_object_mut()
    {
        obj.insert("parentSessionId".to_string(), Value::String(parent_id));
    }
    value
}

fn build_sessions_list(ctx: &StateApiContext) -> Vec<Value> {
    let (templates, _) = merged_templates(ctx);
    let (ws_map, _) = merged_workspaces(ctx);
    let default_plane = effective_default_plane(ctx);
    collect_session_aggregates(ctx)
        .iter()
        .map(|agg| build_session_value(ctx, agg, &ws_map, default_plane.as_deref(), &templates))
        .collect()
}

fn plane_workspace_root(
    exec_state: &PlaneExecutionState,
    params: &Map<String, Value>,
) -> Option<String> {
    exec_state
        .workspace_root
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .or_else(|| {
            ["cwd", "workdir", "workspace_root", "workspace"]
                .iter()
                .find_map(|key| {
                    params
                        .get(*key)
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(ToOwned::to_owned)
                })
        })
}

#[allow(clippy::too_many_arguments)]
fn build_plane_value(
    ctx: &StateApiContext,
    id: &str,
    description: &str,
    source: &str,
    workers: usize,
    param_keys: &[String],
    params: &Map<String, Value>,
    exec_state: &PlaneExecutionState,
) -> Value {
    let has_endpoint = ctx.execution_fabric.endpoint(id).is_some();
    let connected = workers > 0 || has_endpoint;
    let mut seen_tools: HashSet<String> = HashSet::new();
    let mut tools: Vec<String> = Vec::new();
    for tool in ctx.execution_fabric.plane_tools(id) {
        if let Some(name) = tool
            .get("name")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            && seen_tools.insert(name.to_string())
        {
            tools.push(name.to_string());
        }
    }
    let workspace_root = plane_workspace_root(exec_state, params);
    json!({
        "id": id,
        "description": description,
        "source": source,
        "connected": connected,
        "workers": workers,
        "hasEndpoint": has_endpoint,
        "paramKeys": param_keys,
        "tools": tools,
        "harnessState": exec_state.phase,
        "inflightCalls": exec_state.inflight_calls,
        "cachedToolCount": exec_state.cached_tool_count,
        "workspaceRoot": workspace_root,
        "endpointUrl": exec_state.endpoint_url,
    })
}

fn build_planes_list(ctx: &StateApiContext) -> Vec<Value> {
    struct PlaneRow {
        id: String,
        description: String,
        source: &'static str,
        workers: usize,
        param_keys: Vec<String>,
        params: Map<String, Value>,
    }

    let (templates, dynamic_ids) = merged_templates(ctx);
    let mut rows: BTreeMap<String, PlaneRow> = BTreeMap::new();
    for spec in templates {
        let source = if dynamic_ids.contains(&spec.id) {
            "dynamic"
        } else {
            "static"
        };
        let mut param_keys: Vec<String> = spec.params.keys().cloned().collect();
        param_keys.sort();
        param_keys.dedup();
        rows.insert(
            spec.id.clone(),
            PlaneRow {
                id: spec.id,
                description: spec.description,
                source,
                workers: 0,
                param_keys,
                params: spec.params,
            },
        );
    }

    for worker in ctx.execution_fabric.active_workers() {
        let id = worker.plane_id.trim().to_string();
        if id.is_empty() {
            continue;
        }
        let entry = rows.entry(id.clone()).or_insert_with(|| PlaneRow {
            id,
            description: String::new(),
            source: "fabric",
            workers: 0,
            param_keys: Vec::new(),
            params: Map::new(),
        });
        entry.workers += 1;
    }

    let mut fabric_states: BTreeMap<String, PlaneExecutionState> = ctx
        .execution_fabric
        .plane_execution_states()
        .into_iter()
        .map(|st| (st.plane_id.clone(), st))
        .collect();
    for pid in fabric_states.keys() {
        if !pid.trim().is_empty() && !rows.contains_key(pid) {
            rows.insert(
                pid.clone(),
                PlaneRow {
                    id: pid.clone(),
                    description: String::new(),
                    source: "fabric",
                    workers: 0,
                    param_keys: Vec::new(),
                    params: Map::new(),
                },
            );
        }
    }

    rows.into_values()
        .map(|row| {
            let exec_state = fabric_states
                .remove(&row.id)
                .unwrap_or_else(|| ctx.execution_fabric.plane_execution_state(&row.id));
            build_plane_value(
                ctx,
                &row.id,
                &row.description,
                row.source,
                row.workers,
                &row.param_keys,
                &row.params,
                &exec_state,
            )
        })
        .collect()
}

fn build_workspaces_list(ctx: &StateApiContext) -> Vec<Value> {
    let (_, rows) = merged_workspaces(ctx);
    rows.into_iter()
        .map(|row| {
            json!({
                "workspace": row.workspace,
                "plane": row.plane,
                "source": row.source,
            })
        })
        .collect()
}

fn resolve_selector_with_ambiguous_status(
    ctx: &StateApiContext,
    raw_selector: &str,
    ambiguous_status: StatusCode,
) -> Result<String, Response> {
    match ctx.book.resolve_session_selector(raw_selector) {
        Ok(branch) => Ok(branch.session_id),
        Err(SessionSelectorError::InvalidSelector(selector)) => Err(json_response(
            StatusCode::BAD_REQUEST,
            json!({
                "error": "invalid_session_selector",
                "selector": selector,
                "message": format!("invalid session selector: {raw_selector}"),
            }),
        )),
        Err(SessionSelectorError::AmbiguousPrefix { prefix, candidates }) => Err(json_response(
            ambiguous_status,
            json!({
                "error": "ambiguous_session_prefix",
                "prefix": prefix,
                "candidates": candidates,
                "message": "ambiguous session prefix",
            }),
        )),
        Err(SessionSelectorError::NotFound(_)) => {
            let sel = raw_selector.trim();
            let live: Vec<LiveSessionRuntimeInfo> = ctx
                .inspector
                .live_sessions()
                .into_iter()
                .filter(|info| !info.session_id.trim().is_empty())
                .collect();
            if sel.eq_ignore_ascii_case("latest") {
                if let Some(best) = live
                    .iter()
                    .filter(|info| {
                        ctx.inspector
                            .parent_session_for_subagent(&info.session_id)
                            .is_none()
                    })
                    .max_by(|a, b| {
                        a.in_flight
                            .cmp(&b.in_flight)
                            .then_with(|| a.session_id.cmp(&b.session_id))
                    })
                {
                    return Ok(best.session_id.clone());
                }
                return Err(json_response(
                    StatusCode::NOT_FOUND,
                    json!({
                        "error": "session_not_found",
                        "selector": sel,
                        "message": "session not found: latest",
                    }),
                ));
            }
            if let Some(exact) = live.iter().find(|info| info.session_id == sel) {
                return Ok(exact.session_id.clone());
            }
            let mut matches: Vec<String> = live
                .iter()
                .filter(|info| info.session_id.starts_with(sel))
                .map(|info| info.session_id.clone())
                .collect();
            matches.sort();
            matches.dedup();
            match matches.len() {
                0 => Err(json_response(
                    StatusCode::NOT_FOUND,
                    json!({
                        "error": "session_not_found",
                        "selector": sel,
                        "message": format!("session not found: {sel}"),
                    }),
                )),
                1 => Ok(matches.into_iter().next().unwrap()),
                _ => Err(json_response(
                    ambiguous_status,
                    json!({
                        "error": "ambiguous_session_prefix",
                        "prefix": sel,
                        "candidates": matches,
                        "message": "ambiguous session prefix",
                    }),
                )),
            }
        }
    }
}

fn resolve_selector(ctx: &StateApiContext, raw_selector: &str) -> Result<String, Response> {
    resolve_selector_with_ambiguous_status(ctx, raw_selector, StatusCode::BAD_REQUEST)
}

fn resolve_selector_for_events(
    ctx: &StateApiContext,
    raw_selector: &str,
) -> Result<String, Response> {
    resolve_selector_with_ambiguous_status(ctx, raw_selector, StatusCode::CONFLICT)
}

fn workspace_matches_prefix(workspace: &str, normalized_prefix: &str) -> bool {
    let Some(norm_ws) = normalize_workspace_path(workspace) else {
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

fn refresh_sessions_for_workspace(ctx: &StateApiContext, changed_workspace: &str) -> Vec<String> {
    let Some(pool) = &ctx.mcp_pool else {
        return Vec::new();
    };
    let mut candidate_sids: BTreeSet<String> = BTreeSet::new();
    for branch in ctx.book.all() {
        if !branch.session_id.trim().is_empty() {
            candidate_sids.insert(branch.session_id);
        }
    }
    for sid in ctx.book.all_session_workspaces().into_keys() {
        if !sid.trim().is_empty() {
            candidate_sids.insert(sid);
        }
    }
    for info in ctx.inspector.live_sessions() {
        if !info.session_id.trim().is_empty() {
            candidate_sids.insert(info.session_id);
        }
    }
    for sid in pool.get_session_ids() {
        if !sid.trim().is_empty() {
            candidate_sids.insert(sid);
        }
    }

    let (templates, _) = merged_templates(ctx);
    let (ws_map, _) = merged_workspaces(ctx);
    let default_plane = effective_default_plane(ctx);
    let mut refreshed: Vec<String> = Vec::new();

    for sid in candidate_sids {
        if session_explicit_binding(ctx, &sid).is_some() {
            continue;
        }
        let ws = ctx.book.session_workspace(&sid);
        let pool_tracked = pool.is_session_live(&sid)
            || pool.has_session_pool(&sid)
            || pool.session_target_plane(&sid).is_some();
        let ws_affected = ws
            .as_deref()
            .is_some_and(|w| workspace_matches_prefix(w, changed_workspace));
        if !pool_tracked && !ws_affected {
            continue;
        }
        let (target_plane, _, _) = resolve_session_route(
            None,
            ws.as_deref(),
            &ws_map,
            default_plane.as_deref(),
            &templates,
        );
        if pool.set_session_target_plane(&sid, target_plane) {
            refreshed.push(sid);
        }
    }
    refreshed
}

async fn handle_state(State(ctx): State<Arc<StateApiContext>>) -> Response {
    let sessions = build_sessions_list(&ctx);
    let planes = build_planes_list(&ctx);
    let workspaces = build_workspaces_list(&ctx);
    let default_plane = effective_default_plane(&ctx);
    let models = (ctx.models_provider)();
    json_response(
        StatusCode::OK,
        json!({
            "sessions": sessions,
            "planes": planes,
            "workspaces": workspaces,
            "defaultPlane": default_plane,
            "models": models,
        }),
    )
}

async fn handle_sessions_list(State(ctx): State<Arc<StateApiContext>>) -> Response {
    json_response(
        StatusCode::OK,
        json!({
            "sessions": build_sessions_list(&ctx),
        }),
    )
}

async fn handle_session_get(
    State(ctx): State<Arc<StateApiContext>>,
    Path(id): Path<String>,
) -> Response {
    let sid = match resolve_selector(&ctx, &id) {
        Ok(sid) => sid,
        Err(resp) => return resp,
    };
    let (templates, _) = merged_templates(&ctx);
    let (ws_map, _) = merged_workspaces(&ctx);
    let default_plane = effective_default_plane(&ctx);
    let agg = session_aggregate_by_id(&ctx, &sid);
    json_response(
        StatusCode::OK,
        build_session_value(&ctx, &agg, &ws_map, default_plane.as_deref(), &templates),
    )
}

enum PlanePatch {
    Clear,
    Bind(ExecutionPlaneSpec),
}

fn parse_plane_patch_string(
    ctx: &StateApiContext,
    templates: &[ExecutionPlaneSpec],
    raw: &str,
) -> Result<PlanePatch, Response> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        Ok(PlanePatch::Clear)
    } else if !is_valid_plane_id(trimmed) {
        Err(json_response(
            StatusCode::BAD_REQUEST,
            json!({
                "error": "invalid_plane_id",
                "plane": trimmed,
                "message": format!("invalid execution plane id: {trimmed}"),
            }),
        ))
    } else if !is_known_plane(ctx, templates, trimmed) {
        Err(json_response(
            StatusCode::BAD_REQUEST,
            json!({
                "error": "unknown_plane",
                "plane": trimmed,
                "message": format!("unknown execution plane: {trimmed}"),
            }),
        ))
    } else {
        Ok(PlanePatch::Bind(plane_spec_for(trimmed, templates)))
    }
}

fn invalid_plane_response(message: &str) -> Response {
    json_response(
        StatusCode::BAD_REQUEST,
        json!({
            "error": "invalid_plane",
            "message": message,
        }),
    )
}

async fn handle_session_patch(
    State(ctx): State<Arc<StateApiContext>>,
    Path(id): Path<String>,
    body: Body,
) -> Response {
    let sid = match resolve_selector(&ctx, &id) {
        Ok(sid) => sid,
        Err(resp) => return resp,
    };
    let map = match read_json_object(body).await {
        Ok(map) => map,
        Err(resp) => return resp,
    };

    let (templates, _) = merged_templates(&ctx);
    let activate_patch = match map.get("activate") {
        None => None,
        Some(Value::Bool(flag)) => Some(*flag),
        Some(_) => {
            return json_response(
                StatusCode::BAD_REQUEST,
                json!({
                    "error": "invalid_activate",
                    "message": "activate must be a boolean",
                }),
            );
        }
    };
    let plane_key = if map.contains_key("plane") {
        Some("plane")
    } else if map.contains_key("planeId") {
        Some("planeId")
    } else {
        None
    };

    let plane_patch = if let Some(key) = plane_key {
        match map.get(key) {
            Some(Value::Null) => Some(PlanePatch::Clear),
            Some(Value::String(raw)) => match parse_plane_patch_string(&ctx, &templates, raw) {
                Ok(patch) => Some(patch),
                Err(resp) => return resp,
            },
            _ => return invalid_plane_response("plane must be a string or null"),
        }
    } else if let Some(planes_val) = map.get("planes") {
        let entries = match planes_val.as_array() {
            Some(entries) => entries,
            None => {
                return invalid_plane_response(
                    "planes must be an array containing at most one plane id string",
                );
            }
        };
        match entries.as_slice() {
            [] => Some(PlanePatch::Clear),
            [Value::String(raw)] => match parse_plane_patch_string(&ctx, &templates, raw) {
                Ok(patch) => Some(patch),
                Err(resp) => return resp,
            },
            _ => {
                return invalid_plane_response(
                    "planes must be an array containing at most one plane id string",
                );
            }
        }
    } else {
        None
    };

    let workspace_patch = if let Some(ws_val) = map.get("workspace") {
        match ws_val.as_str().and_then(normalize_workspace_path) {
            Some(norm) => Some(norm),
            None => {
                return json_response(
                    StatusCode::BAD_REQUEST,
                    json!({
                        "error": "invalid_workspace",
                        "message": "workspace must be a non-empty path without control characters",
                    }),
                );
            }
        }
    } else {
        None
    };

    if plane_patch.is_none() && workspace_patch.is_none() && activate_patch != Some(true) {
        return json_response(
            StatusCode::BAD_REQUEST,
            json!({
                "error": "missing_patch_field",
                "message": "request body must contain 'activate', 'plane', or 'workspace'",
            }),
        );
    }

    let activation_outcome = if activate_patch == Some(true) {
        match ctx.inspector.activate_session(&sid) {
            Ok(outcome) => Some(outcome),
            Err(err) => {
                let status = if err.contains("not found") {
                    StatusCode::NOT_FOUND
                } else {
                    StatusCode::INTERNAL_SERVER_ERROR
                };
                return json_response(
                    status,
                    json!({ "error": "activation_failed", "message": err }),
                );
            }
        }
    } else {
        None
    };

    if let Some(norm_ws) = &workspace_patch {
        ctx.book.set_session_workspace(&sid, norm_ws);
    }

    let (ws_map, _) = merged_workspaces(&ctx);
    let default_plane = effective_default_plane(&ctx);

    match plane_patch {
        Some(PlanePatch::Clear) => {
            if let Err(err) = ctx.book.clear_plane_binding(&sid) {
                return json_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    json!({ "error": "persist_failed", "message": err.to_string() }),
                );
            }
            if let Err(err) = ctx.bindings.clear_session_binding(&sid) {
                return json_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    json!({ "error": "persist_failed", "message": err.to_string() }),
                );
            }
            if let Some(pool) = &ctx.mcp_pool {
                let ws = ctx.book.session_workspace(&sid);
                let (target_plane, _, _) = resolve_session_route(
                    None,
                    ws.as_deref(),
                    &ws_map,
                    default_plane.as_deref(),
                    &templates,
                );
                pool.set_session_target_plane(&sid, target_plane);
            }
        }
        Some(PlanePatch::Bind(spec)) => {
            let agg = session_aggregate_by_id(&ctx, &sid);
            if let Err(err) = ctx.book.set_plane_binding(
                &sid,
                agg.client_session_fp.as_deref(),
                std::slice::from_ref(&spec),
            ) {
                return json_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    json!({ "error": "persist_failed", "message": err.to_string() }),
                );
            }
            if let Err(err) = ctx
                .bindings
                .set_session_binding(&sid, std::slice::from_ref(&spec))
            {
                return json_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    json!({ "error": "persist_failed", "message": err.to_string() }),
                );
            }
            if let Some(pool) = &ctx.mcp_pool {
                pool.set_session_target_plane(&sid, Some(spec));
            }
        }
        None => {
            if workspace_patch.is_some()
                && session_explicit_binding(&ctx, &sid).is_none()
                && let Some(pool) = &ctx.mcp_pool
            {
                let ws = ctx.book.session_workspace(&sid);
                let (target_plane, _, _) = resolve_session_route(
                    None,
                    ws.as_deref(),
                    &ws_map,
                    default_plane.as_deref(),
                    &templates,
                );
                pool.set_session_target_plane(&sid, target_plane);
            }
        }
    }

    let agg = session_aggregate_by_id(&ctx, &sid);
    let mut detail = build_session_value(&ctx, &agg, &ws_map, default_plane.as_deref(), &templates);
    if let Some(obj) = detail.as_object_mut() {
        obj.insert("rebound".to_string(), Value::Bool(true));
        obj.insert("immediate".to_string(), Value::Bool(true));
        if let Some(outcome) = &activation_outcome {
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
    }
    json_response(StatusCode::OK, detail)
}

async fn handle_session_delete(
    State(ctx): State<Arc<StateApiContext>>,
    Path(id): Path<String>,
) -> Response {
    let sid = match resolve_selector(&ctx, &id) {
        Ok(sid) => sid,
        Err(resp) => return resp,
    };
    if let Some(on_delete) = &ctx.on_session_delete {
        on_delete(&sid);
    }
    if let Some(pool) = &ctx.mcp_pool {
        pool.release_live_session(&sid, "api_delete");
    }
    ctx.book.drop_session(&sid);
    let _ = ctx.book.clear_plane_binding(&sid);
    ctx.book.clear_transcript(&sid);
    let _ = ctx.bindings.clear_session_binding(&sid);
    ctx.context_store.remove_context_dir(&sid);
    json_response(
        StatusCode::OK,
        json!({
            "sessionId": sid,
            "deleted": true,
        }),
    )
}

fn header_non_empty(headers: &HeaderMap, name: &str) -> Option<String> {
    headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(ToOwned::to_owned)
}

fn extract_header_client_scope(headers: &HeaderMap) -> Option<String> {
    header_non_empty(headers, MOLTEN_CLIENT_SCOPE_HEADER).or_else(|| {
        CLIENT_SESSION_HEADERS
            .iter()
            .find_map(|name| header_non_empty(headers, name))
    })
}

fn parse_query_bool(raw: &str) -> Option<bool> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "" | "false" | "0" => Some(false),
        "true" | "1" => Some(true),
        _ => None,
    }
}

fn session_selector_error_response(
    raw_selector: &str,
    err: SessionSelectorError,
    ambiguous_status: StatusCode,
) -> Response {
    match err {
        SessionSelectorError::InvalidSelector(selector) => json_response(
            StatusCode::BAD_REQUEST,
            json!({
                "error": "invalid_session_selector",
                "selector": selector,
                "message": format!("invalid session selector: {raw_selector}"),
            }),
        ),
        SessionSelectorError::AmbiguousPrefix { prefix, candidates } => json_response(
            ambiguous_status,
            json!({
                "error": "ambiguous_session_prefix",
                "prefix": prefix,
                "candidates": candidates,
                "message": "ambiguous session prefix",
            }),
        ),
        SessionSelectorError::NotFound(selector) => json_response(
            StatusCode::NOT_FOUND,
            json!({
                "error": "session_not_found",
                "selector": selector,
                "message": format!("session not found: {selector}"),
            }),
        ),
    }
}

async fn handle_session_events(
    State(ctx): State<Arc<StateApiContext>>,
    Path(id): Path<String>,
    Query(query): Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> Response {
    let since_seq = match query.get("since_seq").map(String::as_str) {
        None | Some("") => 0u64,
        Some(raw) => match raw.trim().parse::<u64>() {
            Ok(val) => val,
            Err(_) => {
                return json_response(
                    StatusCode::BAD_REQUEST,
                    json!({
                        "error": "invalid_since_seq",
                        "message": format!("invalid since_seq: {raw}"),
                    }),
                );
            }
        },
    };
    let limit = match query.get("limit").map(String::as_str) {
        None | Some("") => DEFAULT_SYNC_LIMIT,
        Some(raw) => match raw.trim().parse::<usize>() {
            Ok(val) if val > 0 => val.min(MAX_SYNC_LIMIT),
            _ => {
                return json_response(
                    StatusCode::BAD_REQUEST,
                    json!({
                        "error": "invalid_limit",
                        "message": "limit must be an integer > 0",
                    }),
                );
            }
        },
    };
    let activate = match query.get("activate").map(String::as_str) {
        None => false,
        Some(raw) => match parse_query_bool(raw) {
            Some(flag) => flag,
            None => {
                return json_response(
                    StatusCode::BAD_REQUEST,
                    json!({
                        "error": "invalid_activate",
                        "message": "activate must be a boolean",
                    }),
                );
            }
        },
    };

    let resolved_sid = match resolve_selector_for_events(&ctx, &id) {
        Ok(sid) => sid,
        Err(resp) => return resp,
    };
    let (mut batch, is_live_only) =
        match ctx
            .book
            .sync_session_events(&resolved_sid, since_seq, limit)
        {
            Ok(batch) => (batch, false),
            Err(SessionSelectorError::NotFound(_))
                if ctx.inspector.session_by_id(&resolved_sid).is_some() =>
            {
                (
                    SessionSyncBatch {
                        session_id: resolved_sid.clone(),
                        since_seq,
                        latest_seq: ctx.book.latest_session_seq(&resolved_sid),
                        earliest_seq: 0,
                        next_since_seq: 0,
                        has_more: false,
                        truncated: false,
                        events: Vec::new(),
                    },
                    true,
                )
            }
            Err(err) => {
                return session_selector_error_response(&id, err, StatusCode::CONFLICT);
            }
        };

    let activation = if activate {
        let outcome = match ctx.inspector.activate_session(&batch.session_id) {
            Ok(outcome) => outcome,
            Err(err) => {
                let status = if err.contains("not found") {
                    StatusCode::NOT_FOUND
                } else {
                    StatusCode::INTERNAL_SERVER_ERROR
                };
                return json_response(
                    status,
                    json!({ "error": "activation_failed", "message": err }),
                );
            }
        };
        if is_live_only {
            let opening = ctx
                .inspector
                .session_by_id(&batch.session_id)
                .map(|info| summarize_opening(&info.opening_summary))
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| "live session".to_string());
            let _ = ctx
                .book
                .ensure_external_session(Some(&batch.session_id), &opening);
        }
        let scope = query
            .get("client_scope")
            .map(String::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
            .or_else(|| extract_header_client_scope(&headers));
        let event_payload = json!({
            "activated": outcome.activated,
            "preemptedInFlight": outcome.preempted_in_flight,
            "clearedPendingSuspend": outcome.cleared_pending_suspend,
            "graftedClientScope": scope,
        });
        if let Some(scope_value) = scope.as_deref() {
            if let Err(err) = ctx
                .book
                .bind_client_scope_to_session(scope_value, &batch.session_id)
            {
                return json_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    json!({
                        "error": "scope_bind_failed",
                        "executed": true,
                        "retryable": false,
                        "doNotRetry": true,
                        "sessionId": batch.session_id,
                        "activation": event_payload,
                        "message": format!(
                            "scope_bind_failed: session '{}' takeover already executed (activated={}, preempted_in_flight={}, cleared_pending_suspend={}), but failed to bind client_scope '{scope_value}': {err}; do not blindly retry takeover",
                            batch.session_id,
                            outcome.activated,
                            outcome.preempted_in_flight,
                            outcome.cleared_pending_suspend
                        ),
                    }),
                );
            }
        }
        let bound_plane = session_explicit_binding(&ctx, &batch.session_id)
            .and_then(|list| list.into_iter().next())
            .map(|spec| spec.id);
        let summary = format!(
            "session activated and taken over (preempted_in_flight={}, cleared_pending_suspend={})",
            outcome.preempted_in_flight, outcome.cleared_pending_suspend
        );
        let seq = ctx.book.append_session_event(
            &batch.session_id,
            SessionEventKind::SessionPreempted,
            bound_plane,
            None,
            None,
            None,
            summary,
            Some(event_payload.clone()),
        );
        if seq == 0 {
            return json_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                json!({
                    "error": "persist_failed",
                    "executed": true,
                    "retryable": false,
                    "doNotRetry": true,
                    "sessionId": batch.session_id,
                    "seq": 0,
                    "activation": event_payload,
                    "message": format!(
                        "persist_failed: session '{}' takeover already executed (activated={}, preempted_in_flight={}, cleared_pending_suspend={}, grafted_client_scope={}), but failed to persist session_preempted ledger event (seq=0); do not blindly retry takeover",
                        batch.session_id,
                        outcome.activated,
                        outcome.preempted_in_flight,
                        outcome.cleared_pending_suspend,
                        scope.as_deref().unwrap_or("")
                    ),
                }),
            );
        }
        let session_id = batch.session_id;
        batch = match ctx.book.sync_session_events(&session_id, since_seq, limit) {
            Ok(refreshed) => refreshed,
            Err(err) => {
                return json_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    json!({
                        "error": "persist_failed",
                        "executed": true,
                        "retryable": false,
                        "doNotRetry": true,
                        "sessionId": session_id,
                        "activation": event_payload,
                        "message": format!(
                            "persist_failed: session '{session_id}' takeover already executed, but failed to reload event snapshot: {err}; do not blindly retry takeover"
                        ),
                    }),
                );
            }
        };
        Some(event_payload)
    } else {
        None
    };

    let mut payload = json!({
        "sessionId": batch.session_id,
        "phase": effective_session_phase(&ctx, &batch.session_id),
        "activeCalls": effective_session_active_calls(&ctx, &batch.session_id),
        "sinceSeq": batch.since_seq,
        "earliestSeq": batch.earliest_seq,
        "latestSeq": batch.latest_seq,
        "nextSinceSeq": batch.next_since_seq,
        "hasMore": batch.has_more,
        "truncated": batch.truncated,
        "events": batch.events,
    });
    if batch.truncated
        && let Some(obj) = payload.as_object_mut()
    {
        let notice = if batch.earliest_seq > 0 {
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
    if let Some(activation_val) = activation
        && let Some(obj) = payload.as_object_mut()
    {
        obj.insert("activation".to_string(), activation_val);
    }
    json_response(StatusCode::OK, payload)
}

async fn handle_session_transcript(
    State(ctx): State<Arc<StateApiContext>>,
    Path(id): Path<String>,
) -> Response {
    let sid = match resolve_selector(&ctx, &id) {
        Ok(sid) => sid,
        Err(resp) => return resp,
    };
    let messages = ctx.book.session_transcript(&sid);
    json_response(
        StatusCode::OK,
        json!({
            "sessionId": sid,
            "messages": messages,
        }),
    )
}

fn is_valid_block_id(block_id: &str) -> bool {
    !block_id.is_empty()
        && block_id.len() <= MAX_BLOCK_ID_LEN
        && block_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

async fn handle_session_context_list(
    State(ctx): State<Arc<StateApiContext>>,
    Path(id): Path<String>,
) -> Response {
    let sid = match resolve_selector(&ctx, &id) {
        Ok(sid) => sid,
        Err(resp) => return resp,
    };
    let mut blocks: Vec<Value> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();

    let catalog = ctx
        .context_store
        .read_context_block_response(&sid, &json!({ "limit": DEFAULT_CONTEXT_LIMIT_BYTES }));
    if !catalog.is_error
        && let Ok(doc) = serde_json::from_str::<Value>(&catalog.text)
        && let Some(entries) = doc.get("blocks").and_then(Value::as_array)
    {
        for entry in entries {
            let Some(block_id) = entry.get("block_id").and_then(Value::as_str) else {
                continue;
            };
            if !is_valid_block_id(block_id) || !seen.insert(block_id.to_string()) {
                continue;
            }
            let kind = entry
                .get("kind")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("system-reminder");
            let scope = entry.get("scope").cloned().unwrap_or(Value::Null);
            let label = entry.get("label").cloned().unwrap_or(Value::Null);
            let bytes = entry.get("bytes").and_then(Value::as_u64).unwrap_or(0) as usize;
            let rid = entry
                .get("rid")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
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

    for meta in ctx.book.session_spill_blocks(&sid) {
        if !is_valid_block_id(&meta.id) || !seen.insert(meta.id.clone()) {
            continue;
        }
        blocks.push(json!({
            "id": meta.id,
            "blockId": meta.id,
            "kind": "tool-spill",
            "scope": Value::Null,
            "label": Value::Null,
            "bytes": meta.bytes,
            "rid": "-",
            "source": "spill",
        }));
    }

    json_response(
        StatusCode::OK,
        json!({
            "sessionId": sid,
            "blocks": blocks,
        }),
    )
}

async fn handle_session_context_read(
    State(ctx): State<Arc<StateApiContext>>,
    Path((id, block_id)): Path<(String, String)>,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let sid = match resolve_selector(&ctx, &id) {
        Ok(sid) => sid,
        Err(resp) => return resp,
    };
    if !is_valid_block_id(&block_id) {
        return json_response(
            StatusCode::BAD_REQUEST,
            json!({
                "error": "invalid_block_id",
                "blockId": block_id,
                "message": "block_id must match ^[A-Za-z0-9_-]+$",
            }),
        );
    }

    let offset = match query.get("offset").map(String::as_str) {
        None | Some("") => 0usize,
        Some(raw) => match raw.trim().parse::<usize>() {
            Ok(val) => val,
            Err(_) => {
                return json_response(
                    StatusCode::BAD_REQUEST,
                    json!({
                        "error": "invalid_offset",
                        "message": format!("invalid offset: {raw}"),
                    }),
                );
            }
        },
    };

    let limit = match query.get("limit").map(String::as_str) {
        None | Some("") => DEFAULT_CONTEXT_LIMIT_BYTES,
        Some(raw) => match raw.trim().parse::<usize>() {
            Ok(val) if val >= MIN_CONTEXT_LIMIT_BYTES => val.min(MAX_CONTEXT_LIMIT_BYTES),
            _ => {
                return json_response(
                    StatusCode::BAD_REQUEST,
                    json!({
                        "error": "invalid_limit",
                        "message": format!(
                            "limit must be an integer >= {MIN_CONTEXT_LIMIT_BYTES}"
                        ),
                    }),
                );
            }
        },
    };

    let first = ctx.context_store.read_context_block_response(
        &sid,
        &json!({
            "block_id": block_id,
            "offset": offset,
            "limit": DEFAULT_CONTEXT_LIMIT_BYTES,
        }),
    );
    if !first.is_error
        && let Ok(page) = serde_json::from_str::<Value>(&first.text)
    {
        let kind = page
            .get("kind")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("system-reminder")
            .to_string();
        let total_bytes = page.get("total_bytes").and_then(Value::as_u64).unwrap_or(0) as usize;
        let aligned_start = page
            .get("offset")
            .and_then(Value::as_u64)
            .map(|n| n as usize)
            .unwrap_or_else(|| offset.min(total_bytes));
        let mut cursor_next = page
            .get("next_offset")
            .and_then(Value::as_u64)
            .map(|n| n as usize);
        let mut accumulated = page
            .get("content")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let mut last_off = aligned_start;

        while accumulated.len() < limit {
            let Some(next_off) = cursor_next else {
                break;
            };
            if next_off <= last_off {
                break;
            }
            last_off = next_off;
            let next_outcome = ctx.context_store.read_context_block_response(
                &sid,
                &json!({
                    "block_id": block_id,
                    "offset": next_off,
                    "limit": DEFAULT_CONTEXT_LIMIT_BYTES,
                }),
            );
            if next_outcome.is_error {
                break;
            }
            let Ok(next_page) = serde_json::from_str::<Value>(&next_outcome.text) else {
                break;
            };
            let chunk = next_page
                .get("content")
                .and_then(Value::as_str)
                .unwrap_or("");
            if chunk.is_empty() {
                break;
            }
            accumulated.push_str(chunk);
            cursor_next = next_page
                .get("next_offset")
                .and_then(Value::as_u64)
                .map(|n| n as usize);
        }

        let cut = utf8_safe_end(accumulated.as_bytes(), 0, limit);
        let content = accumulated[..cut].to_string();
        let end_offset = aligned_start.saturating_add(content.len());
        let next_offset = (end_offset < total_bytes).then_some(end_offset);
        let truncated = next_offset.is_some();

        return json_response(
            StatusCode::OK,
            json!({
                "sessionId": sid,
                "id": block_id,
                "blockId": block_id,
                "kind": kind,
                "offset": aligned_start,
                "nextOffset": next_offset,
                "totalBytes": total_bytes,
                "truncated": truncated,
                "content": content,
            }),
        );
    }

    let is_session_spill = block_id.starts_with("spill-")
        && ctx
            .book
            .session_spill_blocks(&sid)
            .iter()
            .any(|meta| meta.id == block_id);
    if is_session_spill && let Some(page) = ctx.book.read_spill_block_page(&block_id, offset, limit)
    {
        return json_response(
            StatusCode::OK,
            json!({
                "sessionId": sid,
                "id": page.id,
                "blockId": page.id,
                "kind": "tool-spill",
                "offset": page.offset,
                "nextOffset": page.next_offset,
                "totalBytes": page.total_bytes,
                "truncated": page.truncated,
                "content": page.content,
            }),
        );
    }

    json_response(
        StatusCode::NOT_FOUND,
        json!({
            "error": "context_block_not_found",
            "sessionId": sid,
            "blockId": block_id,
            "message": format!("context block not found: {block_id}"),
        }),
    )
}

async fn handle_planes_list(State(ctx): State<Arc<StateApiContext>>) -> Response {
    json_response(
        StatusCode::OK,
        json!({
            "planes": build_planes_list(&ctx),
            "defaultPlane": effective_default_plane(&ctx),
        }),
    )
}

fn optional_trimmed_string(
    map: &Map<String, Value>,
    keys: &[&str],
    error_code: &str,
    field_label: &str,
) -> Result<Option<String>, Response> {
    let mut resolved: Option<String> = None;
    for key in keys {
        let Some(val) = map.get(*key) else {
            continue;
        };
        let parsed = match val {
            Value::Null => None,
            Value::String(raw) => {
                let trimmed = raw.trim();
                (!trimmed.is_empty()).then(|| trimmed.to_string())
            }
            _ => {
                return Err(json_response(
                    StatusCode::BAD_REQUEST,
                    json!({
                        "error": error_code,
                        "message": format!("{field_label} must be a string"),
                    }),
                ));
            }
        };
        match (&resolved, &parsed) {
            (Some(prev), Some(next)) if prev != next => {
                return Err(json_response(
                    StatusCode::BAD_REQUEST,
                    json!({
                        "error": format!("conflicting_{field_label}"),
                        "message": format!("conflicting values for {field_label}"),
                    }),
                ));
            }
            (None, Some(next)) => resolved = Some(next.clone()),
            _ => {}
        }
    }
    Ok(resolved)
}

async fn handle_plane_put(
    State(ctx): State<Arc<StateApiContext>>,
    Path(id): Path<String>,
    body: Body,
) -> Response {
    let plane_id = id.trim();
    if !is_valid_plane_id(plane_id) {
        return json_response(
            StatusCode::BAD_REQUEST,
            json!({
                "error": "invalid_plane_id",
                "plane": plane_id,
                "message": format!("invalid execution plane id: {plane_id}"),
            }),
        );
    }
    let map = match read_json_object(body).await {
        Ok(map) => map,
        Err(resp) => return resp,
    };

    if let Some(body_id_val) = map.get("id")
        && !body_id_val.is_null()
    {
        let Some(body_id) = body_id_val.as_str().map(str::trim) else {
            return json_response(
                StatusCode::BAD_REQUEST,
                json!({
                    "error": "invalid_plane_id",
                    "message": "id must be a string",
                }),
            );
        };
        if body_id != plane_id {
            return json_response(
                StatusCode::BAD_REQUEST,
                json!({
                    "error": "plane_id_mismatch",
                    "plane": plane_id,
                    "bodyId": body_id,
                    "message": format!("body id '{body_id}' does not match path id '{plane_id}'"),
                }),
            );
        }
    }

    let description = match map.get("description") {
        None | Some(Value::Null) => String::new(),
        Some(Value::String(s)) => s.clone(),
        Some(_) => {
            return json_response(
                StatusCode::BAD_REQUEST,
                json!({
                    "error": "invalid_description",
                    "message": "description must be a string",
                }),
            );
        }
    };
    let params = match map.get("params") {
        None | Some(Value::Null) => Map::new(),
        Some(Value::Object(obj)) => obj.clone(),
        Some(_) => {
            return json_response(
                StatusCode::BAD_REQUEST,
                json!({
                    "error": "invalid_params",
                    "message": "params must be a JSON object",
                }),
            );
        }
    };
    let inject_plane_key = match map
        .get("injectPlaneKey")
        .or_else(|| map.get("inject_plane_key"))
    {
        None | Some(Value::Null) => true,
        Some(Value::Bool(flag)) => *flag,
        Some(_) => {
            return json_response(
                StatusCode::BAD_REQUEST,
                json!({
                    "error": "invalid_inject_plane_key",
                    "message": "injectPlaneKey must be a boolean",
                }),
            );
        }
    };
    let endpoint_url = match optional_trimmed_string(
        &map,
        &["endpointUrl", "endpoint_url", "url"],
        "invalid_endpoint_url",
        "endpoint_url",
    ) {
        Ok(val) => val,
        Err(resp) => return resp,
    };
    let token = match optional_trimmed_string(&map, &["token"], "invalid_token", "token") {
        Ok(val) => val,
        Err(resp) => return resp,
    };
    let token_env = match optional_trimmed_string(
        &map,
        &["tokenEnv", "token_env"],
        "invalid_token_env",
        "token_env",
    ) {
        Ok(val) => val,
        Err(resp) => return resp,
    };

    let mut spec = ExecutionPlaneSpec {
        id: plane_id.to_string(),
        description,
        params,
        inject_plane_key,
    };

    let mut endpoint_registered = false;
    let mut previous_endpoint: Option<PlaneEndpointSpec> = None;
    let mut workspace_hint: Option<String> = None;
    if ctx.execution_fabric.is_static_endpoint(&spec.id) {
        return json_response(
            StatusCode::CONFLICT,
            json!({
                "error": "static_plane",
                "plane": spec.id,
                "id": spec.id,
                "message": format!("cannot overwrite static execution plane endpoint: {}", spec.id),
            }),
        );
    }
    if let Some(raw_url) = endpoint_url.as_deref() {
        let ep_spec = PlaneEndpointSpec {
            plane_id: spec.id.clone(),
            mcp_url: raw_url.to_string(),
            auth_env: token_env,
            token,
            ssh_key: None,
            ssh_auth: None,
        };
        let validated_ep = match validate_plane_endpoints(vec![ep_spec]) {
            Ok(mut eps) => eps.remove(0),
            Err(err) => {
                return json_response(
                    StatusCode::BAD_REQUEST,
                    json!({
                        "error": "invalid_endpoint_url",
                        "plane": spec.id,
                        "message": err.to_string(),
                    }),
                );
            }
        };
        previous_endpoint = ctx.execution_fabric.endpoint(&spec.id);
        if let Err(err) = ctx.execution_fabric.upsert_endpoint(validated_ep) {
            return json_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                json!({
                    "error": "persist_failed",
                    "plane": spec.id,
                    "id": spec.id,
                    "message": err,
                }),
            );
        }
        endpoint_registered = true;
        workspace_hint = endpoint_workspace_hint(raw_url);
        if let Some(ws) = workspace_hint.as_deref()
            && !spec.params.contains_key("cwd")
        {
            spec.params
                .insert("cwd".to_string(), Value::String(ws.to_string()));
        }
    }

    if let Err(err) = ctx.bindings.upsert_template(&spec) {
        if endpoint_registered {
            match previous_endpoint {
                Some(prev) => {
                    let _ = ctx.execution_fabric.upsert_endpoint(prev);
                }
                None => {
                    let _ = ctx.execution_fabric.try_remove_endpoint(&spec.id);
                }
            }
        }
        return json_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            json!({
                "error": "persist_failed",
                "plane": spec.id,
                "message": err.to_string(),
            }),
        );
    }

    let exec_state = ctx.execution_fabric.plane_execution_state(&spec.id);
    let mut param_keys: Vec<String> = spec.params.keys().cloned().collect();
    param_keys.sort();
    param_keys.dedup();
    let workers = ctx
        .execution_fabric
        .active_workers()
        .into_iter()
        .filter(|worker| worker.plane_id.trim() == spec.id)
        .count();
    let mut plane_val = build_plane_value(
        &ctx,
        &spec.id,
        &spec.description,
        "dynamic",
        workers,
        &param_keys,
        &spec.params,
        &exec_state,
    );
    if let Some(obj) = plane_val.as_object_mut() {
        obj.insert("upserted".to_string(), Value::Bool(true));
        if endpoint_registered {
            obj.insert("endpointRegistered".to_string(), Value::Bool(true));
            if let Some(hint) = workspace_hint {
                obj.insert("workspaceHint".to_string(), Value::String(hint));
            }
        }
    }
    json_response(StatusCode::OK, plane_val)
}

async fn handle_plane_delete(
    State(ctx): State<Arc<StateApiContext>>,
    Path(id): Path<String>,
) -> Response {
    let plane_id = id.trim();
    if !is_valid_plane_id(plane_id) {
        return json_response(
            StatusCode::BAD_REQUEST,
            json!({
                "error": "invalid_plane_id",
                "plane": plane_id,
                "message": format!("invalid execution plane id: {plane_id}"),
            }),
        );
    }
    let is_static_template = ctx.static_planes.iter().any(|s| s.id.trim() == plane_id);
    let is_static_endpoint = ctx.execution_fabric.is_static_endpoint(plane_id);
    let has_dynamic_template = ctx.bindings.template(plane_id).is_some();
    let previous_endpoint = ctx.execution_fabric.endpoint(plane_id);
    let has_endpoint = previous_endpoint.is_some();
    if is_static_endpoint {
        return json_response(
            StatusCode::CONFLICT,
            json!({
                "error": "static_plane",
                "id": plane_id,
                "message": format!("cannot delete static execution plane endpoint: {plane_id}"),
            }),
        );
    }
    if !has_dynamic_template && (is_static_template || !has_endpoint) {
        if is_static_template {
            return json_response(
                StatusCode::CONFLICT,
                json!({
                    "error": "static_plane",
                    "id": plane_id,
                    "message": format!("cannot delete static execution plane: {plane_id}"),
                }),
            );
        }
        return json_response(
            StatusCode::NOT_FOUND,
            json!({
                "error": "plane_not_found",
                "id": plane_id,
                "message": format!("execution plane not found: {plane_id}"),
            }),
        );
    }

    let endpoint_deleted = if has_endpoint {
        match ctx.execution_fabric.try_remove_endpoint(plane_id) {
            Ok(deleted) => deleted,
            Err(err) => {
                return json_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    json!({
                        "error": "persist_failed",
                        "id": plane_id,
                        "message": err,
                    }),
                );
            }
        }
    } else {
        false
    };
    let template_deleted = if has_dynamic_template {
        match ctx.bindings.delete_template(plane_id) {
            Ok(deleted) => deleted,
            Err(err) => {
                if endpoint_deleted && let Some(prev) = previous_endpoint {
                    let _ = ctx.execution_fabric.upsert_endpoint(prev);
                }
                return json_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    json!({
                        "error": "persist_failed",
                        "id": plane_id,
                        "message": err.to_string(),
                    }),
                );
            }
        }
    } else {
        false
    };
    json_response(
        StatusCode::OK,
        json!({
            "id": plane_id,
            "deleted": template_deleted || endpoint_deleted,
            "templateDeleted": template_deleted,
            "endpointDeleted": endpoint_deleted,
        }),
    )
}

async fn handle_workspaces_list(State(ctx): State<Arc<StateApiContext>>) -> Response {
    json_response(
        StatusCode::OK,
        json!({
            "workspaces": build_workspaces_list(&ctx),
            "defaultPlane": effective_default_plane(&ctx),
        }),
    )
}

async fn handle_workspace_put(State(ctx): State<Arc<StateApiContext>>, body: Body) -> Response {
    let map = match read_json_object(body).await {
        Ok(map) => map,
        Err(resp) => return resp,
    };
    let Some(norm_ws) = map
        .get("workspace")
        .and_then(Value::as_str)
        .and_then(normalize_workspace_path)
    else {
        return json_response(
            StatusCode::BAD_REQUEST,
            json!({
                "error": "invalid_workspace",
                "message": "workspace must be a non-empty path without control characters",
            }),
        );
    };
    let plane_raw = map
        .get("plane")
        .or_else(|| map.get("planeId"))
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or("");
    if plane_raw.is_empty() || !is_valid_plane_id(plane_raw) {
        return json_response(
            StatusCode::BAD_REQUEST,
            json!({
                "error": "invalid_plane_id",
                "plane": plane_raw,
                "message": format!("invalid execution plane id: {plane_raw}"),
            }),
        );
    }
    let (templates, _) = merged_templates(&ctx);
    if !is_known_plane(&ctx, &templates, plane_raw) {
        return json_response(
            StatusCode::BAD_REQUEST,
            json!({
                "error": "unknown_plane",
                "plane": plane_raw,
                "message": format!("unknown execution plane: {plane_raw}"),
            }),
        );
    }
    let bound = match ctx.bindings.set_workspace_binding(&norm_ws, plane_raw) {
        Ok(binding) => binding,
        Err(err) => {
            return json_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                json!({ "error": "persist_failed", "message": err.to_string() }),
            );
        }
    };
    let refreshed = refresh_sessions_for_workspace(&ctx, &bound.workspace);
    json_response(
        StatusCode::OK,
        json!({
            "workspace": bound.workspace,
            "plane": bound.plane_id,
            "bound": true,
            "refreshedSessions": refreshed,
        }),
    )
}

async fn handle_workspace_delete(
    State(ctx): State<Arc<StateApiContext>>,
    Query(query): Query<HashMap<String, String>>,
    body: Body,
) -> Response {
    let raw_workspace = if let Some(ws) = query
        .get("workspace")
        .map(String::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(ws.to_string())
    } else {
        let bytes = match to_bytes(body, MAX_STATE_API_BODY_BYTES).await {
            Ok(bytes) => bytes,
            Err(_) => {
                return json_response(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    json!({ "error": "payload_too_large" }),
                );
            }
        };
        if bytes.is_empty() {
            None
        } else {
            let parsed: Value = match serde_json::from_slice(&bytes) {
                Ok(v) => v,
                Err(err) => {
                    return json_response(
                        StatusCode::BAD_REQUEST,
                        json!({
                            "error": "invalid_json",
                            "message": format!("invalid JSON body: {err}"),
                        }),
                    );
                }
            };
            parsed
                .get("workspace")
                .and_then(Value::as_str)
                .map(ToOwned::to_owned)
        }
    };

    let Some(norm_ws) = raw_workspace.as_deref().and_then(normalize_workspace_path) else {
        return json_response(
            StatusCode::BAD_REQUEST,
            json!({
                "error": "invalid_workspace",
                "message": "workspace query param or JSON body field is required",
            }),
        );
    };

    let deleted = match ctx.bindings.clear_workspace_binding(&norm_ws) {
        Ok(deleted) => deleted,
        Err(err) => {
            return json_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                json!({ "error": "persist_failed", "message": err.to_string() }),
            );
        }
    };
    let refreshed = if deleted {
        refresh_sessions_for_workspace(&ctx, &norm_ws)
    } else {
        Vec::new()
    };
    json_response(
        StatusCode::OK,
        json!({
            "workspace": norm_ws,
            "deleted": deleted,
            "refreshedSessions": refreshed,
        }),
    )
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::net::SocketAddr;
    use std::sync::Mutex;

    use molten_core::history::ExtractedBlock;
    use molten_core::planes::PlaneEndpointSpec;
    use molten_core::store::RequestLogger;
    use molten_core::tasks::TaskLedger;
    use molten_mcp::pool::McpPoolManagerConfig;
    use tempfile::TempDir;
    use tokio::net::TcpListener;
    use tokio::sync::oneshot;

    use super::*;
    use crate::control_mcp::{SessionActivationOutcome, SessionExecutionPhase};

    struct TestInspector {
        live: Mutex<Vec<LiveSessionRuntimeInfo>>,
        phases: Mutex<HashMap<String, SessionExecutionPhase>>,
        active_calls: Mutex<HashMap<String, Vec<String>>>,
        parent_sessions: Mutex<HashMap<String, String>>,
        activation_calls: Mutex<Vec<String>>,
        activation_error: Mutex<Option<String>>,
    }

    impl TestInspector {
        fn new(items: Vec<LiveSessionRuntimeInfo>) -> Self {
            Self {
                live: Mutex::new(items),
                phases: Mutex::new(HashMap::new()),
                active_calls: Mutex::new(HashMap::new()),
                parent_sessions: Mutex::new(HashMap::new()),
                activation_calls: Mutex::new(Vec::new()),
                activation_error: Mutex::new(None),
            }
        }

        fn set_phase(&self, session_id: &str, phase: SessionExecutionPhase) {
            if let Ok(mut guard) = self.phases.lock() {
                guard.insert(session_id.to_string(), phase);
            }
        }

        fn set_active_calls(&self, session_id: &str, calls: Vec<String>) {
            if let Ok(mut guard) = self.active_calls.lock() {
                guard.insert(session_id.to_string(), calls);
            }
        }

        fn set_parent_session(&self, subagent_session_id: &str, parent_session_id: &str) {
            if let Ok(mut guard) = self.parent_sessions.lock() {
                guard.insert(
                    subagent_session_id.to_string(),
                    parent_session_id.to_string(),
                );
            }
        }

        fn activation_calls(&self) -> Vec<String> {
            self.activation_calls
                .lock()
                .map(|guard| guard.clone())
                .unwrap_or_default()
        }

        fn fail_activation(&self, message: &str) {
            if let Ok(mut guard) = self.activation_error.lock() {
                *guard = Some(message.to_string());
            }
        }
    }

    impl SessionRuntimeInspector for TestInspector {
        fn live_sessions(&self) -> Vec<LiveSessionRuntimeInfo> {
            self.live.lock().map(|g| g.clone()).unwrap_or_default()
        }

        fn session_execution_phase(&self, session_id: &str) -> SessionExecutionPhase {
            if let Ok(guard) = self.phases.lock()
                && let Some(phase) = guard.get(session_id)
            {
                return *phase;
            }
            self.session_by_id(session_id)
                .map(|info| info.inferred_phase())
                .unwrap_or(SessionExecutionPhase::Idle)
        }

        fn session_active_calls(&self, session_id: &str) -> Vec<String> {
            self.active_calls
                .lock()
                .ok()
                .and_then(|guard| guard.get(session_id).cloned())
                .unwrap_or_default()
        }

        fn parent_session_for_subagent(&self, session_id: &str) -> Option<String> {
            self.parent_sessions
                .lock()
                .ok()
                .and_then(|guard| guard.get(session_id).cloned())
        }

        fn activate_session(&self, session_id: &str) -> Result<SessionActivationOutcome, String> {
            if let Ok(mut calls) = self.activation_calls.lock() {
                calls.push(session_id.to_string());
            }
            if let Ok(guard) = self.activation_error.lock()
                && let Some(message) = guard.as_deref()
            {
                return Err(message.to_string());
            }
            Ok(SessionActivationOutcome {
                session_id: session_id.to_string(),
                activated: true,
                preempted_in_flight: true,
                cleared_pending_suspend: 2,
            })
        }
    }

    struct TestHarness {
        _tmp: TempDir,
        base_url: String,
        client: reqwest::Client,
        ctx: Arc<StateApiContext>,
        pool: Arc<McpPoolManager>,
        inspector: Arc<TestInspector>,
        deleted_callbacks: Arc<Mutex<Vec<String>>>,
        shutdown_tx: Option<oneshot::Sender<()>>,
    }

    impl Drop for TestHarness {
        fn drop(&mut self) {
            if let Some(tx) = self.shutdown_tx.take() {
                let _ = tx.send(());
            }
        }
    }

    fn plane_spec(id: &str, desc: &str, key: &str, val: &str) -> ExecutionPlaneSpec {
        let mut params = Map::new();
        params.insert(key.to_string(), Value::String(val.to_string()));
        ExecutionPlaneSpec {
            id: id.to_string(),
            description: desc.to_string(),
            params,
            inject_plane_key: true,
        }
    }

    fn sample_branch(
        session_id: &str,
        at: i64,
        items: usize,
        model: &str,
        opening: &str,
    ) -> BranchRecord {
        BranchRecord {
            session_id: session_id.to_string(),
            items,
            turn_items: Some(items),
            v: Some(2),
            chain: format!("chain-{session_id}"),
            reply: format!("reply-{session_id}"),
            usage: None,
            model: model.to_string(),
            backend: Some("acp".to_string()),
            at,
            instructions_fp: None,
            control_plane_fp: None,
            opening: Some(opening.to_string()),
            client_session_fp: Some(format!("fp-{session_id}")),
            kept: None,
            deferred_notices: None,
            archived_at: None,
        }
    }

    async fn spawn_harness(
        key: &str,
        live: Vec<LiveSessionRuntimeInfo>,
        static_workspaces: BTreeMap<String, String>,
        static_default_plane: Option<String>,
    ) -> TestHarness {
        let tmp = tempfile::tempdir().expect("tempdir");
        let state_dir = tmp.path().to_path_buf();
        let book = Arc::new(BranchBook::new(&state_dir));
        let bindings = Arc::new(SessionPlaneBindings::new(&state_dir));
        let context_store = Arc::new(ContextStore::new(&state_dir, None, None, None));
        let execution_fabric = Arc::new(ExecutionFabricRegistry::new());
        execution_fabric.set_state_dir(state_dir.clone());
        let logger = Arc::new(RequestLogger::new(&state_dir));
        let task_ledger = Arc::new(TaskLedger::new(&state_dir));
        let pool = McpPoolManager::new(
            McpPoolManagerConfig {
                dir: state_dir.clone(),
                exe_path: PathBuf::from("molten"),
                max_live_mcp_sessions: 8,
                mcp_ready_wait_ms: 100,
                mcp_ready_retries: 0,
                mcp_shutdown_timeout_ms: 100,
                mcp_notify_timeout_ms: 100,
                compaction_max_block_reads: 8,
                safe_shutdown: false,
            },
            logger,
            task_ledger,
            Arc::clone(&context_store),
            Arc::clone(&book),
        );
        pool.set_execution_fabric(Arc::clone(&execution_fabric));
        let deleted_callbacks = Arc::new(Mutex::new(Vec::<String>::new()));
        let deleted_hook = Arc::clone(&deleted_callbacks);
        let inspector = Arc::new(TestInspector::new(live));

        let ctx = Arc::new(StateApiContext {
            key: key.to_string(),
            ssh_auth: None,
            static_planes: vec![
                plane_spec("ws_alpha", "Alpha plane", "env_tag", "secret_alpha_val"),
                plane_spec("gpu_beta", "Beta plane", "env_tag", "secret_beta_val"),
            ],
            static_workspaces,
            static_default_plane,
            state_dir,
            book,
            bindings,
            context_store,
            execution_fabric,
            mcp_pool: Some(Arc::clone(&pool)),
            inspector: Arc::clone(&inspector) as Arc<dyn SessionRuntimeInspector>,
            models_provider: Arc::new(|| {
                vec![json!({ "id": "gemini-2.5-pro", "object": "model" })]
            }),
            on_session_delete: Some(Arc::new(move |sid: &str| {
                if let Ok(mut guard) = deleted_hook.lock() {
                    guard.push(sid.to_string());
                }
            })),
        });

        let router = state_api_router(Arc::clone(&ctx));
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr: SocketAddr = listener.local_addr().expect("local_addr");
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        tokio::spawn(async move {
            let _ = axum::serve(listener, router)
                .with_graceful_shutdown(async move {
                    let _ = shutdown_rx.await;
                })
                .await;
        });

        let client = reqwest::Client::builder()
            .no_proxy()
            .build()
            .expect("reqwest client");

        TestHarness {
            _tmp: tmp,
            base_url: format!("http://{addr}"),
            client,
            ctx,
            pool,
            inspector,
            deleted_callbacks,
            shutdown_tx: Some(shutdown_tx),
        }
    }

    #[tokio::test]
    async fn wo_03_1_auth_enforcement_and_headers() {
        let h = spawn_harness("gw-secret-key", vec![], BTreeMap::new(), None).await;

        let res = h
            .client
            .get(format!("{}/v1/state", h.base_url))
            .send()
            .await
            .expect("no auth req");
        assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
        let body: Value = res.json().await.expect("json");
        assert_eq!(body, json!({ "error": "unauthorized" }));

        let bad = h
            .client
            .get(format!("{}/v1/planes", h.base_url))
            .header("authorization", "Bearer wrong-key")
            .send()
            .await
            .expect("bad auth");
        assert_eq!(bad.status(), StatusCode::UNAUTHORIZED);

        for hdr_val in [
            "Bearer gw-secret-key",
            "bearer gw-secret-key",
            "BEARER gw-secret-key",
        ] {
            let ok = h
                .client
                .get(format!("{}/v1/state", h.base_url))
                .header("authorization", hdr_val)
                .send()
                .await
                .expect("bearer auth");
            assert_eq!(ok.status(), StatusCode::OK, "failed for {hdr_val}");
        }

        let xkey = h
            .client
            .get(format!("{}/v1/sessions", h.base_url))
            .header("x-api-key", "gw-secret-key")
            .send()
            .await
            .expect("x-api-key auth");
        assert_eq!(xkey.status(), StatusCode::OK);

        let empty_key_h = spawn_harness("", vec![], BTreeMap::new(), None).await;
        let denied = empty_key_h
            .client
            .get(format!("{}/v1/state", empty_key_h.base_url))
            .header("x-api-key", "")
            .send()
            .await
            .expect("empty key denied");
        assert_eq!(denied.status(), StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn wo_03_1_state_and_sessions_selectors_and_ordering() {
        let mut static_ws = BTreeMap::new();
        static_ws.insert("/proj/alpha/".to_string(), "ws_alpha".to_string());
        let live = vec![
            LiveSessionRuntimeInfo {
                session_id: "sess-abc-001".to_string(),
                opening_summary: "  Live   opening line\nsecond line ".to_string(),
                client_session_fp: None,
                in_flight: true,
                live_planes_fp: None,
            },
            LiveSessionRuntimeInfo {
                session_id: "live-only-999".to_string(),
                opening_summary: "Ephemeral live session".to_string(),
                client_session_fp: Some("fp-live-only".to_string()),
                in_flight: true,
                live_planes_fp: None,
            },
        ];
        let h = spawn_harness("k1", live, static_ws, Some("gpu_beta".to_string())).await;

        h.ctx.book.put(sample_branch(
            "sess-abc-001",
            1000,
            3,
            "gemini-2.5-pro",
            "First",
        ));
        h.ctx
            .book
            .set_session_workspace("sess-abc-001", "/proj/alpha/crates/sub");
        h.ctx.book.put(sample_branch(
            "sess-abc-002",
            2000,
            5,
            "gemini-2.5-pro",
            "Second",
        ));

        let state_doc: Value = h
            .client
            .get(format!("{}/v1/state", h.base_url))
            .header("x-api-key", "k1")
            .send()
            .await
            .expect("state")
            .json()
            .await
            .expect("state json");
        assert_eq!(state_doc["defaultPlane"], json!("gpu_beta"));
        assert_eq!(state_doc["models"].as_array().map(Vec::len), Some(1));
        assert_eq!(
            state_doc["workspaces"][0]["workspace"],
            json!("/proj/alpha")
        );
        assert_eq!(state_doc["workspaces"][0]["plane"], json!("ws_alpha"));
        assert_eq!(state_doc["workspaces"][0]["source"], json!("static"));

        let sessions = state_doc["sessions"].as_array().expect("sessions array");
        assert_eq!(sessions.len(), 3);
        assert_eq!(sessions[0]["sessionId"], json!("sess-abc-002"));
        assert_eq!(sessions[0]["effectivePlane"], json!("gpu_beta"));
        assert_eq!(sessions[0]["routeSource"], json!("global-default"));
        assert_eq!(sessions[1]["sessionId"], json!("sess-abc-001"));
        assert_eq!(sessions[1]["workspace"], json!("/proj/alpha/crates/sub"));
        assert_eq!(sessions[1]["effectivePlane"], json!("ws_alpha"));
        assert_eq!(sessions[1]["routeSource"], json!("workspace-binding"));
        assert_eq!(sessions[1]["matchedWorkspace"], json!("/proj/alpha"));
        assert_eq!(sessions[1]["inFlight"], json!(true));
        assert_eq!(sessions[1]["openingSummary"], json!("Live opening line"));
        assert_eq!(sessions[2]["sessionId"], json!("live-only-999"));

        let latest: Value = h
            .client
            .get(format!("{}/v1/sessions/latest", h.base_url))
            .header("x-api-key", "k1")
            .send()
            .await
            .expect("latest")
            .json()
            .await
            .expect("latest json");
        assert_eq!(latest["sessionId"], json!("sess-abc-002"));

        let by_prefix: Value = h
            .client
            .get(format!("{}/v1/sessions/sess-abc-001", h.base_url))
            .header("x-api-key", "k1")
            .send()
            .await
            .expect("exact")
            .json()
            .await
            .expect("exact json");
        assert_eq!(by_prefix["sessionId"], json!("sess-abc-001"));

        let live_fallback: Value = h
            .client
            .get(format!("{}/v1/sessions/live-only", h.base_url))
            .header("x-api-key", "k1")
            .send()
            .await
            .expect("live fallback")
            .json()
            .await
            .expect("live fallback json");
        assert_eq!(live_fallback["sessionId"], json!("live-only-999"));
        assert_eq!(live_fallback["clientSessionFp"], json!("fp-live-only"));

        let amb = h
            .client
            .get(format!("{}/v1/sessions/sess-abc", h.base_url))
            .header("x-api-key", "k1")
            .send()
            .await
            .expect("ambiguous");
        assert_eq!(amb.status(), StatusCode::BAD_REQUEST);
        let amb_doc: Value = amb.json().await.expect("amb json");
        assert_eq!(amb_doc["error"], json!("ambiguous_session_prefix"));
        assert_eq!(amb_doc["prefix"], json!("sess-abc"));
        assert_eq!(
            amb_doc["candidates"],
            json!(["sess-abc-001", "sess-abc-002"])
        );

        let nf = h
            .client
            .get(format!("{}/v1/sessions/does-not-exist", h.base_url))
            .header("x-api-key", "k1")
            .send()
            .await
            .expect("not found");
        assert_eq!(nf.status(), StatusCode::NOT_FOUND);
        let nf_doc: Value = nf.json().await.expect("nf json");
        assert_eq!(nf_doc["error"], json!("session_not_found"));

        let invalid = h
            .client
            .get(format!("{}/v1/sessions/bad..id", h.base_url))
            .header("x-api-key", "k1")
            .send()
            .await
            .expect("invalid selector");
        assert_eq!(invalid.status(), StatusCode::BAD_REQUEST);
        let inv_doc: Value = invalid.json().await.expect("inv json");
        assert_eq!(inv_doc["error"], json!("invalid_session_selector"));
    }

    #[tokio::test]
    async fn wo_03_1_patch_rebind_and_delete_session_cleanup() {
        let mut static_ws = BTreeMap::new();
        static_ws.insert("/proj/alpha".to_string(), "ws_alpha".to_string());
        let h = spawn_harness("k2", vec![], static_ws, None).await;

        let sid = "sess-rebind-1234";
        h.ctx
            .book
            .put(sample_branch(sid, 1000, 2, "gemini-2.5-pro", "Start"));
        h.ctx.book.set_session_workspace(sid, "/proj/alpha/sub");
        h.ctx.book.record_transcript(
            sid,
            &[json!({ "role": "user", "content": "token=$MOLTEN_VAULT_abc123" })],
        );
        h.ctx.context_store.persist_context_blocks(
            sid,
            &[ExtractedBlock {
                block_id: "cb-cleanup1".to_string(),
                kind: "history-spill".to_string(),
                scope: Some("after-compaction".to_string()),
                label: Some("demo".to_string()),
                bytes: 5,
                raw: "hello".to_string(),
            }],
            "rid-1",
        );
        h.pool.mark_session_live(sid);

        let unknown = h
            .client
            .patch(format!("{}/v1/sessions/sess-reb", h.base_url))
            .header("x-api-key", "k2")
            .json(&json!({ "plane": "no_such_plane" }))
            .send()
            .await
            .expect("unknown plane");
        assert_eq!(unknown.status(), StatusCode::BAD_REQUEST);
        let unknown_doc: Value = unknown.json().await.expect("unknown json");
        assert_eq!(unknown_doc["error"], json!("unknown_plane"));
        assert!(h.ctx.book.plane_binding(sid).is_none());

        let invalid_plane = h
            .client
            .patch(format!("{}/v1/sessions/sess-reb", h.base_url))
            .header("x-api-key", "k2")
            .json(&json!({ "plane": "BAD!" }))
            .send()
            .await
            .expect("invalid plane");
        assert_eq!(invalid_plane.status(), StatusCode::BAD_REQUEST);

        let local_bind: Value = h
            .client
            .patch(format!("{}/v1/sessions/{sid}", h.base_url))
            .header("x-api-key", "k2")
            .json(&json!({ "plane": "local" }))
            .send()
            .await
            .expect("local bind")
            .json()
            .await
            .expect("local bind json");
        assert_eq!(local_bind["effectivePlane"], json!("local"));
        assert_eq!(
            h.pool.session_target_plane(sid).map(|p| p.id),
            Some("local".to_string())
        );

        let cleared_empty: Value = h
            .client
            .patch(format!("{}/v1/sessions/{sid}", h.base_url))
            .header("x-api-key", "k2")
            .json(&json!({ "plane": "" }))
            .send()
            .await
            .expect("clear empty plane")
            .json()
            .await
            .expect("clear empty json");
        assert_eq!(cleared_empty["boundPlane"], Value::Null);
        assert_eq!(cleared_empty["effectivePlane"], json!("ws_alpha"));

        let rebound_res = h
            .client
            .patch(format!("{}/v1/sessions/sess-reb", h.base_url))
            .header("x-api-key", "k2")
            .json(&json!({ "plane": "gpu_beta" }))
            .send()
            .await
            .expect("rebind");
        assert_eq!(rebound_res.status(), StatusCode::OK);
        let rebound_doc: Value = rebound_res.json().await.expect("rebind json");
        assert_eq!(rebound_doc["sessionId"], json!(sid));
        assert_eq!(rebound_doc["boundPlane"], json!("gpu_beta"));
        assert_eq!(rebound_doc["effectivePlane"], json!("gpu_beta"));
        assert_eq!(rebound_doc["routeSource"], json!("session-binding"));
        assert_eq!(rebound_doc["rebound"], json!(true));
        assert_eq!(rebound_doc["immediate"], json!(true));

        let live_plane = h.pool.session_target_plane(sid).expect("pool plane set");
        assert_eq!(live_plane.id, "gpu_beta");
        assert_eq!(
            live_plane.params.get("env_tag").and_then(Value::as_str),
            Some("secret_beta_val")
        );

        let cleared: Value = h
            .client
            .patch(format!("{}/v1/sessions/{sid}", h.base_url))
            .header("x-api-key", "k2")
            .json(&json!({ "plane": Value::Null }))
            .send()
            .await
            .expect("clear plane")
            .json()
            .await
            .expect("clear json");
        assert_eq!(cleared["boundPlane"], Value::Null);
        assert_eq!(cleared["effectivePlane"], json!("ws_alpha"));
        assert_eq!(cleared["routeSource"], json!("workspace-binding"));
        assert_eq!(
            h.pool.session_target_plane(sid).map(|p| p.id),
            Some("ws_alpha".to_string())
        );

        let ws_updated: Value = h
            .client
            .patch(format!("{}/v1/sessions/{sid}", h.base_url))
            .header("x-api-key", "k2")
            .json(&json!({ "workspace": "/proj/other/" }))
            .send()
            .await
            .expect("patch ws")
            .json()
            .await
            .expect("patch ws json");
        assert_eq!(ws_updated["workspace"], json!("/proj/other"));
        assert_eq!(ws_updated["effectivePlane"], Value::Null);
        assert_eq!(ws_updated["routeSource"], json!("client-fallback"));
        assert!(h.pool.session_target_plane(sid).is_none());

        let del_res = h
            .client
            .delete(format!("{}/v1/sessions/sess-reb", h.base_url))
            .header("x-api-key", "k2")
            .send()
            .await
            .expect("delete");
        assert_eq!(del_res.status(), StatusCode::OK);
        let del_doc: Value = del_res.json().await.expect("del json");
        assert_eq!(del_doc, json!({ "sessionId": sid, "deleted": true }));
        assert_eq!(
            h.deleted_callbacks.lock().unwrap().as_slice(),
            &[sid.to_string()]
        );
        assert!(!h.pool.is_session_live(sid));
        assert!(h.ctx.book.all().is_empty());
        assert!(h.ctx.book.session_transcript(sid).is_empty());
        assert!(h.ctx.bindings.session_binding(sid).is_none());
        assert!(!h.ctx.state_dir.join("context").join(sid).exists());
    }

    #[tokio::test]
    async fn wo_03_1_transcript_context_pagination_and_traversal_guard() {
        let h = spawn_harness("k3", vec![], BTreeMap::new(), None).await;
        let sid = "sess-ctx-01";
        h.ctx.book.put(sample_branch(
            sid,
            1000,
            2,
            "gemini-2.5-pro",
            "Context test",
        ));

        let spill_dir = h.ctx.state_dir.join("spill");
        fs::create_dir_all(&spill_dir).expect("spill dir");
        fs::write(
            spill_dir.join("spill-feedbeef.txt"),
            "SPILL_PAYLOAD_CONTENT_0123456789_END",
        )
        .expect("write spill");

        h.ctx.book.record_transcript(
            sid,
            &[
                json!({
                    "role": "user",
                    "content": "Key is $MOLTEN_VAULT_secret_handle_1"
                }),
                json!({
                    "role": "assistant",
                    "content": "See spill-feedbeef and missing spill-missing999"
                }),
            ],
        );

        let tr_doc: Value = h
            .client
            .get(format!("{}/v1/sessions/{sid}/transcript", h.base_url))
            .header("x-api-key", "k3")
            .send()
            .await
            .expect("transcript")
            .json()
            .await
            .expect("transcript json");
        assert_eq!(tr_doc["sessionId"], json!(sid));
        assert_eq!(tr_doc["messages"].as_array().map(Vec::len), Some(2));
        assert!(
            tr_doc["messages"][0]["content"]
                .as_str()
                .unwrap()
                .contains("$MOLTEN_VAULT_secret_handle_1")
        );

        let utf8_content = "标题一：".repeat(20) + "TAIL_MARKER";
        let large_content = format!("{}LARGE_END", "L0123456789abcdef".repeat(600));
        assert!(large_content.len() > DEFAULT_CONTEXT_LIMIT_BYTES);
        h.ctx.context_store.persist_context_blocks(
            sid,
            &[
                ExtractedBlock {
                    block_id: "cb-indexed1".to_string(),
                    kind: "history-spill".to_string(),
                    scope: Some("after-compaction".to_string()),
                    label: Some("Large history".to_string()),
                    bytes: utf8_content.len(),
                    raw: utf8_content.clone(),
                },
                ExtractedBlock {
                    block_id: "cb-indexed2".to_string(),
                    kind: "system-reminder".to_string(),
                    scope: None,
                    label: None,
                    bytes: large_content.len(),
                    raw: large_content.clone(),
                },
            ],
            "rid-7",
        );

        let list_doc: Value = h
            .client
            .get(format!("{}/v1/sessions/{sid}/context", h.base_url))
            .header("x-api-key", "k3")
            .send()
            .await
            .expect("context list")
            .json()
            .await
            .expect("context list json");
        let blocks = list_doc["blocks"].as_array().expect("blocks array");
        assert_eq!(blocks.len(), 3);
        for blk in blocks {
            for required_key in [
                "id", "blockId", "kind", "scope", "label", "bytes", "rid", "source",
            ] {
                assert!(
                    blk.get(required_key).is_some(),
                    "missing key {required_key} in {blk}"
                );
            }
        }
        assert_eq!(blocks[0]["id"], json!("cb-indexed1"));
        assert_eq!(blocks[0]["source"], json!("context"));
        assert_eq!(blocks[1]["id"], json!("cb-indexed2"));
        assert_eq!(blocks[1]["source"], json!("context"));
        assert_eq!(blocks[1]["scope"], Value::Null);
        assert_eq!(blocks[1]["label"], Value::Null);
        assert_eq!(blocks[2]["id"], json!("spill-feedbeef"));
        assert_eq!(blocks[2]["source"], json!("spill"));
        assert_eq!(blocks[2]["kind"], json!("tool-spill"));
        assert_eq!(blocks[2]["scope"], Value::Null);
        assert_eq!(blocks[2]["label"], Value::Null);
        assert_eq!(blocks[2]["rid"], json!("-"));

        let mut assembled = String::new();
        let mut next_offset = Some(0usize);
        let mut pages = 0usize;
        while let Some(off) = next_offset {
            let page: Value = h
                .client
                .get(format!(
                    "{}/v1/sessions/{sid}/context/cb-indexed1?offset={off}&limit=40",
                    h.base_url
                ))
                .header("x-api-key", "k3")
                .send()
                .await
                .expect("page")
                .json()
                .await
                .expect("page json");
            assert_eq!(page["id"], json!("cb-indexed1"));
            assert_eq!(page["blockId"], json!("cb-indexed1"));
            assert_eq!(page["totalBytes"], json!(utf8_content.len()));
            assembled.push_str(page["content"].as_str().unwrap());
            next_offset = page["nextOffset"].as_u64().map(|n| n as usize);
            assert_eq!(page["truncated"], json!(next_offset.is_some()));
            pages += 1;
            assert!(pages < 20, "pagination loop did not terminate");
        }
        assert!(pages >= 2);
        assert_eq!(assembled, utf8_content);

        let page_256: Value = h
            .client
            .get(format!(
                "{}/v1/sessions/{sid}/context/cb-indexed2?offset=0&limit=256",
                h.base_url
            ))
            .header("x-api-key", "k3")
            .send()
            .await
            .expect("page 256")
            .json()
            .await
            .expect("page 256 json");
        assert_eq!(page_256["content"].as_str().unwrap().len(), 256);
        assert_eq!(page_256["nextOffset"], json!(256));
        assert_eq!(page_256["truncated"], json!(true));

        let stitched_large: Value = h
            .client
            .get(format!(
                "{}/v1/sessions/{sid}/context/cb-indexed2?offset=0&limit=16384",
                h.base_url
            ))
            .header("x-api-key", "k3")
            .send()
            .await
            .expect("stitched large")
            .json()
            .await
            .expect("stitched large json");
        assert_eq!(stitched_large["content"], json!(large_content));
        assert_eq!(stitched_large["totalBytes"], json!(large_content.len()));
        assert_eq!(stitched_large["nextOffset"], Value::Null);
        assert_eq!(stitched_large["truncated"], json!(false));

        let spill_page: Value = h
            .client
            .get(format!(
                "{}/v1/sessions/{sid}/context/spill-feedbeef?offset=0&limit=64",
                h.base_url
            ))
            .header("x-api-key", "k3")
            .send()
            .await
            .expect("spill page")
            .json()
            .await
            .expect("spill page json");
        assert_eq!(spill_page["kind"], json!("tool-spill"));
        assert_eq!(
            spill_page["content"],
            json!("SPILL_PAYLOAD_CONTENT_0123456789_END")
        );
        assert_eq!(spill_page["truncated"], json!(false));

        let mut spill_assembled = String::new();
        let mut spill_cursor = Some(0usize);
        let mut spill_pages = 0usize;
        while let Some(off) = spill_cursor {
            let page: Value = h
                .client
                .get(format!(
                    "{}/v1/sessions/{sid}/context/spill-feedbeef?offset={off}&limit=32",
                    h.base_url
                ))
                .header("x-api-key", "k3")
                .send()
                .await
                .expect("spill paginated")
                .json()
                .await
                .expect("spill paginated json");
            assert_eq!(page["kind"], json!("tool-spill"));
            spill_assembled.push_str(page["content"].as_str().unwrap());
            spill_cursor = page["nextOffset"].as_u64().map(|n| n as usize);
            assert_eq!(page["truncated"], json!(spill_cursor.is_some()));
            spill_pages += 1;
            assert!(spill_pages < 10);
        }
        assert!(spill_pages >= 2);
        assert_eq!(spill_assembled, "SPILL_PAYLOAD_CONTENT_0123456789_END");

        for bad_block in ["..%2Fsecret", "a%2Fb", "a%5Cb", "a%00b", "bad..id"] {
            let res = h
                .client
                .get(format!(
                    "{}/v1/sessions/{sid}/context/{bad_block}",
                    h.base_url
                ))
                .header("x-api-key", "k3")
                .send()
                .await
                .expect("traversal req");
            assert_eq!(
                res.status(),
                StatusCode::BAD_REQUEST,
                "expected 400 for {bad_block}"
            );
        }

        let bad_limit = h
            .client
            .get(format!(
                "{}/v1/sessions/{sid}/context/cb-indexed1?limit=16",
                h.base_url
            ))
            .header("x-api-key", "k3")
            .send()
            .await
            .expect("bad limit");
        assert_eq!(bad_limit.status(), StatusCode::BAD_REQUEST);

        let not_found = h
            .client
            .get(format!(
                "{}/v1/sessions/{sid}/context/cb-nonexistent",
                h.base_url
            ))
            .header("x-api-key", "k3")
            .send()
            .await
            .expect("missing block");
        assert_eq!(not_found.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn wo_03_5_spill_block_ownership_enforcement() {
        let h = spawn_harness("k-spill-own", vec![], BTreeMap::new(), None).await;
        let sid_a = "sess-a";
        let sid_b = "sess-b";
        h.ctx
            .book
            .put(sample_branch(sid_a, 1000, 1, "gemini-2.5-pro", "Owner A"));
        h.ctx
            .book
            .put(sample_branch(sid_b, 1001, 1, "gemini-2.5-pro", "Other B"));

        let spill_dir = h.ctx.state_dir.join("spill");
        fs::create_dir_all(&spill_dir).expect("spill dir");
        fs::write(spill_dir.join("spill-owned-a.txt"), "OWNED_BY_A_SECRET")
            .expect("write owned spill");
        fs::write(spill_dir.join("spill-unowned.txt"), "ORPHAN_SECRET")
            .expect("write unowned spill");

        h.ctx.book.record_transcript(
            sid_a,
            &[json!({
                "role": "assistant",
                "content": "See spill-owned-a and missing spill-missing999"
            })],
        );
        h.ctx.book.record_transcript(
            sid_b,
            &[json!({
                "role": "assistant",
                "content": "Unrelated transcript without spill references"
            })],
        );

        // Owner session A can read its referenced spill block.
        let owned_res = h
            .client
            .get(format!(
                "{}/v1/sessions/{sid_a}/context/spill-owned-a?offset=0&limit=64",
                h.base_url
            ))
            .header("x-api-key", "k-spill-own")
            .send()
            .await
            .expect("owner spill req");
        assert_eq!(owned_res.status(), StatusCode::OK);
        let owned_doc: Value = owned_res.json().await.expect("owner spill json");
        assert_eq!(owned_doc["sessionId"], json!(sid_a));
        assert_eq!(owned_doc["id"], json!("spill-owned-a"));
        assert_eq!(owned_doc["blockId"], json!("spill-owned-a"));
        assert_eq!(owned_doc["kind"], json!("tool-spill"));
        assert_eq!(owned_doc["content"], json!("OWNED_BY_A_SECRET"));
        assert_eq!(owned_doc["truncated"], json!(false));

        // Non-owner session B must get 404 context_block_not_found and not see it in list.
        let cross_res = h
            .client
            .get(format!(
                "{}/v1/sessions/{sid_b}/context/spill-owned-a",
                h.base_url
            ))
            .header("x-api-key", "k-spill-own")
            .send()
            .await
            .expect("cross-session spill req");
        assert_eq!(cross_res.status(), StatusCode::NOT_FOUND);
        let cross_doc: Value = cross_res.json().await.expect("cross-session spill json");
        assert_eq!(cross_doc["error"], json!("context_block_not_found"));
        assert_eq!(cross_doc["sessionId"], json!(sid_b));
        assert_eq!(cross_doc["blockId"], json!("spill-owned-a"));
        assert_eq!(
            cross_doc["message"],
            json!("context block not found: spill-owned-a")
        );

        let list_b_doc: Value = h
            .client
            .get(format!("{}/v1/sessions/{sid_b}/context", h.base_url))
            .header("x-api-key", "k-spill-own")
            .send()
            .await
            .expect("list b")
            .json()
            .await
            .expect("list b json");
        assert_eq!(list_b_doc["blocks"].as_array().map(Vec::len), Some(0));

        // Orphan spill block unreferenced by any session fails closed with 404.
        for sid in [sid_a, sid_b] {
            let orphan_res = h
                .client
                .get(format!(
                    "{}/v1/sessions/{sid}/context/spill-unowned",
                    h.base_url
                ))
                .header("x-api-key", "k-spill-own")
                .send()
                .await
                .expect("orphan spill req");
            assert_eq!(orphan_res.status(), StatusCode::NOT_FOUND);
            let orphan_doc: Value = orphan_res.json().await.expect("orphan spill json");
            assert_eq!(orphan_doc["error"], json!("context_block_not_found"));
            assert_eq!(orphan_doc["sessionId"], json!(sid));
            assert_eq!(orphan_doc["blockId"], json!("spill-unowned"));
        }

        // Referenced-but-missing spill block still returns 404 context_block_not_found.
        let missing_res = h
            .client
            .get(format!(
                "{}/v1/sessions/{sid_a}/context/spill-missing999",
                h.base_url
            ))
            .header("x-api-key", "k-spill-own")
            .send()
            .await
            .expect("missing spill req");
        assert_eq!(missing_res.status(), StatusCode::NOT_FOUND);
        let missing_doc: Value = missing_res.json().await.expect("missing spill json");
        assert_eq!(missing_doc["error"], json!("context_block_not_found"));
    }

    #[tokio::test]
    async fn wo_03_1_planes_and_workspaces_crud_and_hot_refresh() {
        let mut static_ws = BTreeMap::new();
        static_ws.insert("/proj/static".to_string(), "ws_alpha".to_string());
        let h = spawn_harness("k4", vec![], static_ws, Some("ws_alpha".to_string())).await;

        h.ctx
            .execution_fabric
            .register_worker("ws_alpha", "w-alpha-1", vec![json!({ "name": "ProbeEnv" })])
            .expect("register worker");
        h.ctx
            .execution_fabric
            .set_endpoints(vec![PlaneEndpointSpec {
                plane_id: "gpu_beta".to_string(),
                mcp_url: "http://127.0.0.1:9999/mcp".to_string(),
                auth_env: None,
                token: None,
                ..Default::default()
            }]);
        h.ctx
            .bindings
            .upsert_template(&plane_spec(
                "dyn_gamma",
                "Dynamic gamma",
                "secret_key",
                "TOP_SECRET_VALUE",
            ))
            .expect("upsert template");

        let planes_doc: Value = h
            .client
            .get(format!("{}/v1/planes", h.base_url))
            .header("x-api-key", "k4")
            .send()
            .await
            .expect("planes")
            .json()
            .await
            .expect("planes json");
        let planes_serialized = planes_doc.to_string();
        assert!(!planes_serialized.contains("TOP_SECRET_VALUE"));
        assert!(!planes_serialized.contains("secret_alpha_val"));
        assert_eq!(planes_doc["defaultPlane"], json!("ws_alpha"));
        let planes = planes_doc["planes"].as_array().expect("planes array");
        let by_id: HashMap<&str, &Value> = planes
            .iter()
            .map(|p| (p["id"].as_str().unwrap(), p))
            .collect();
        assert_eq!(by_id["ws_alpha"]["connected"], json!(true));
        assert_eq!(by_id["ws_alpha"]["workers"], json!(1));
        assert_eq!(by_id["ws_alpha"]["hasEndpoint"], json!(false));
        assert_eq!(by_id["ws_alpha"]["tools"], json!(["ProbeEnv"]));
        assert_eq!(by_id["ws_alpha"]["paramKeys"], json!(["env_tag"]));
        assert_eq!(by_id["gpu_beta"]["connected"], json!(true));
        assert_eq!(by_id["gpu_beta"]["workers"], json!(0));
        assert_eq!(by_id["gpu_beta"]["hasEndpoint"], json!(true));
        assert_eq!(by_id["dyn_gamma"]["source"], json!("dynamic"));
        assert_eq!(by_id["dyn_gamma"]["connected"], json!(false));
        assert_eq!(by_id["dyn_gamma"]["paramKeys"], json!(["secret_key"]));

        h.ctx.book.put(sample_branch(
            "sess-ws-auto",
            1000,
            1,
            "gemini-2.5-pro",
            "Auto workspace",
        ));
        h.ctx
            .book
            .set_session_workspace("sess-ws-auto", "/proj/team/sub");
        h.ctx.book.put(sample_branch(
            "sess-ws-explicit",
            1100,
            1,
            "gemini-2.5-pro",
            "Explicit session",
        ));
        h.ctx
            .book
            .set_session_workspace("sess-ws-explicit", "/proj/team/sub");
        let alpha_spec = plane_spec("ws_alpha", "Alpha plane", "env_tag", "secret_alpha_val");
        h.ctx
            .book
            .set_plane_binding("sess-ws-explicit", None, std::slice::from_ref(&alpha_spec))
            .expect("explicit bind");
        h.pool
            .set_session_target_plane("sess-ws-explicit", Some(alpha_spec));

        let bad_ws_put = h
            .client
            .put(format!("{}/v1/workspaces", h.base_url))
            .header("x-api-key", "k4")
            .json(&json!({ "workspace": "/proj/team", "plane": "missing_plane" }))
            .send()
            .await
            .expect("unknown plane put");
        assert_eq!(bad_ws_put.status(), StatusCode::BAD_REQUEST);
        let bad_ws_doc: Value = bad_ws_put.json().await.expect("bad ws json");
        assert_eq!(bad_ws_doc["error"], json!("unknown_plane"));

        let put_doc: Value = h
            .client
            .put(format!("{}/v1/workspaces", h.base_url))
            .header("x-api-key", "k4")
            .json(&json!({ "workspace": "/proj/team/", "planeId": "gpu_beta" }))
            .send()
            .await
            .expect("put workspace")
            .json()
            .await
            .expect("put ws json");
        assert_eq!(put_doc["workspace"], json!("/proj/team"));
        assert_eq!(put_doc["plane"], json!("gpu_beta"));
        assert_eq!(put_doc["bound"], json!(true));
        assert_eq!(put_doc["refreshedSessions"], json!(["sess-ws-auto"]));
        assert_eq!(
            h.pool.session_target_plane("sess-ws-auto").map(|p| p.id),
            Some("gpu_beta".to_string())
        );
        assert_eq!(
            h.pool
                .session_target_plane("sess-ws-explicit")
                .map(|p| p.id),
            Some("ws_alpha".to_string())
        );

        let list_ws: Value = h
            .client
            .get(format!("{}/v1/workspaces", h.base_url))
            .header("x-api-key", "k4")
            .send()
            .await
            .expect("get workspaces")
            .json()
            .await
            .expect("get ws json");
        assert_eq!(list_ws["workspaces"].as_array().map(Vec::len), Some(2));
        assert_eq!(list_ws["defaultPlane"], json!("ws_alpha"));

        let del_query: Value = h
            .client
            .delete(format!("{}/v1/workspaces?workspace=/proj/team", h.base_url))
            .header("x-api-key", "k4")
            .send()
            .await
            .expect("delete ws query")
            .json()
            .await
            .expect("delete ws query json");
        assert_eq!(del_query["workspace"], json!("/proj/team"));
        assert_eq!(del_query["deleted"], json!(true));
        assert_eq!(del_query["refreshedSessions"], json!(["sess-ws-auto"]));
        assert_eq!(
            h.pool.session_target_plane("sess-ws-auto").map(|p| p.id),
            Some("ws_alpha".to_string())
        );

        h.client
            .put(format!("{}/v1/workspaces", h.base_url))
            .header("x-api-key", "k4")
            .json(&json!({ "workspace": "/proj/body-del", "plane": "local" }))
            .send()
            .await
            .expect("put local ws");

        let del_body: Value = h
            .client
            .delete(format!("{}/v1/workspaces", h.base_url))
            .header("x-api-key", "k4")
            .json(&json!({ "workspace": "/proj/body-del/" }))
            .send()
            .await
            .expect("delete ws body")
            .json()
            .await
            .expect("delete ws body json");
        assert_eq!(del_body["workspace"], json!("/proj/body-del"));
        assert_eq!(del_body["deleted"], json!(true));
    }

    #[tokio::test]
    async fn wo_03_3_patch_activate_latest_returns_activation_outcome() {
        let h = spawn_harness("k-act", vec![], BTreeMap::new(), None).await;
        let sid = "sess-act-latest-001";
        h.ctx.book.put(sample_branch(
            sid,
            1000,
            2,
            "gemini-2.5-pro",
            "Activate latest",
        ));

        let res = h
            .client
            .patch(format!("{}/v1/sessions/latest", h.base_url))
            .header("x-api-key", "k-act")
            .json(&json!({ "activate": true }))
            .send()
            .await
            .expect("activate latest");
        assert_eq!(res.status(), StatusCode::OK);
        let doc: Value = res.json().await.expect("activate latest json");
        assert_eq!(doc["sessionId"], json!(sid));
        assert_eq!(doc["activated"], json!(true));
        assert_eq!(doc["preemptedInFlight"], json!(true));
        assert_eq!(doc["clearedPendingSuspend"], json!(2));
        assert_eq!(doc["rebound"], json!(true));
        assert_eq!(doc["immediate"], json!(true));
        assert_eq!(h.inspector.activation_calls(), vec![sid.to_string()]);

        let plain_patch: Value = h
            .client
            .patch(format!("{}/v1/sessions/{sid}", h.base_url))
            .header("x-api-key", "k-act")
            .json(&json!({ "plane": "gpu_beta" }))
            .send()
            .await
            .expect("plane only patch")
            .json()
            .await
            .expect("plane only json");
        assert_eq!(plain_patch["boundPlane"], json!("gpu_beta"));
        assert!(plain_patch.get("activated").is_none());
        assert_eq!(h.inspector.activation_calls(), vec![sid.to_string()]);
    }

    #[tokio::test]
    async fn wo_03_3_patch_activate_with_plane_binding_is_atomic() {
        let h = spawn_harness("k-act2", vec![], BTreeMap::new(), None).await;
        let sid = "sess-act-rebind-001";
        h.ctx.book.put(sample_branch(
            sid,
            2000,
            3,
            "gemini-2.5-pro",
            "Activate rebind",
        ));

        let plane_doc: Value = h
            .client
            .patch(format!("{}/v1/sessions/{sid}", h.base_url))
            .header("x-api-key", "k-act2")
            .json(&json!({ "activate": true, "plane": "gpu_beta" }))
            .send()
            .await
            .expect("activate plane")
            .json()
            .await
            .expect("activate plane json");
        assert_eq!(plane_doc["activated"], json!(true));
        assert_eq!(plane_doc["preemptedInFlight"], json!(true));
        assert_eq!(plane_doc["clearedPendingSuspend"], json!(2));
        assert_eq!(plane_doc["boundPlane"], json!("gpu_beta"));
        assert_eq!(plane_doc["effectivePlane"], json!("gpu_beta"));
        assert_eq!(plane_doc["routeSource"], json!("session-binding"));
        assert_eq!(
            h.pool.session_target_plane(sid).map(|p| p.id),
            Some("gpu_beta".to_string())
        );

        let planes_doc: Value = h
            .client
            .patch(format!("{}/v1/sessions/{sid}", h.base_url))
            .header("x-api-key", "k-act2")
            .json(&json!({ "activate": true, "planes": ["ws_alpha"] }))
            .send()
            .await
            .expect("activate planes")
            .json()
            .await
            .expect("activate planes json");
        assert_eq!(planes_doc["activated"], json!(true));
        assert_eq!(planes_doc["boundPlane"], json!("ws_alpha"));
        assert_eq!(planes_doc["effectivePlane"], json!("ws_alpha"));
        assert_eq!(
            h.pool.session_target_plane(sid).map(|p| p.id),
            Some("ws_alpha".to_string())
        );

        let clear_doc: Value = h
            .client
            .patch(format!("{}/v1/sessions/{sid}", h.base_url))
            .header("x-api-key", "k-act2")
            .json(&json!({ "activate": true, "planes": [] }))
            .send()
            .await
            .expect("activate clear planes")
            .json()
            .await
            .expect("activate clear planes json");
        assert_eq!(clear_doc["activated"], json!(true));
        assert_eq!(clear_doc["boundPlane"], Value::Null);
        assert_eq!(
            h.inspector.activation_calls(),
            vec![sid.to_string(), sid.to_string(), sid.to_string()]
        );
    }

    #[tokio::test]
    async fn wo_03_3_patch_activate_validation_rejects_before_activation() {
        let h = spawn_harness("k-act3", vec![], BTreeMap::new(), None).await;
        let sid = "sess-act-validate-001";
        h.ctx
            .book
            .put(sample_branch(sid, 3000, 1, "gemini-2.5-pro", "Validate"));

        for bad_body in [json!({ "activate": "yes" }), json!({ "activate": 1 })] {
            let res = h
                .client
                .patch(format!("{}/v1/sessions/{sid}", h.base_url))
                .header("x-api-key", "k-act3")
                .json(&bad_body)
                .send()
                .await
                .expect("invalid activate type");
            assert_eq!(res.status(), StatusCode::BAD_REQUEST);
            let doc: Value = res.json().await.expect("invalid activate json");
            assert_eq!(doc["error"], json!("invalid_activate"));
            assert_eq!(doc["message"], json!("activate must be a boolean"));
        }

        let unknown = h
            .client
            .patch(format!("{}/v1/sessions/{sid}", h.base_url))
            .header("x-api-key", "k-act3")
            .json(&json!({ "activate": true, "plane": "unknown_plane" }))
            .send()
            .await
            .expect("activate unknown plane");
        assert_eq!(unknown.status(), StatusCode::BAD_REQUEST);
        let unknown_doc: Value = unknown.json().await.expect("unknown plane json");
        assert_eq!(unknown_doc["error"], json!("unknown_plane"));

        let unknown_planes = h
            .client
            .patch(format!("{}/v1/sessions/{sid}", h.base_url))
            .header("x-api-key", "k-act3")
            .json(&json!({ "activate": true, "planes": ["unknown_plane"] }))
            .send()
            .await
            .expect("activate unknown planes");
        assert_eq!(unknown_planes.status(), StatusCode::BAD_REQUEST);
        let unknown_planes_doc: Value = unknown_planes.json().await.expect("unknown planes json");
        assert_eq!(unknown_planes_doc["error"], json!("unknown_plane"));

        for bad_planes in [
            json!({ "activate": true, "planes": ["ws_alpha", "gpu_beta"] }),
            json!({ "activate": true, "planes": [42] }),
            json!({ "activate": true, "planes": "ws_alpha" }),
        ] {
            let res = h
                .client
                .patch(format!("{}/v1/sessions/{sid}", h.base_url))
                .header("x-api-key", "k-act3")
                .json(&bad_planes)
                .send()
                .await
                .expect("invalid planes");
            assert_eq!(res.status(), StatusCode::BAD_REQUEST);
            let doc: Value = res.json().await.expect("invalid planes json");
            assert_eq!(doc["error"], json!("invalid_plane"));
        }

        let bad_workspace = h
            .client
            .patch(format!("{}/v1/sessions/{sid}", h.base_url))
            .header("x-api-key", "k-act3")
            .json(&json!({ "activate": true, "workspace": "" }))
            .send()
            .await
            .expect("bad workspace with activate");
        assert_eq!(bad_workspace.status(), StatusCode::BAD_REQUEST);

        let missing = h
            .client
            .patch(format!("{}/v1/sessions/{sid}", h.base_url))
            .header("x-api-key", "k-act3")
            .json(&json!({ "activate": false }))
            .send()
            .await
            .expect("activate false only");
        assert_eq!(missing.status(), StatusCode::BAD_REQUEST);
        let missing_doc: Value = missing.json().await.expect("missing patch json");
        assert_eq!(missing_doc["error"], json!("missing_patch_field"));
        assert_eq!(
            missing_doc["message"],
            json!("request body must contain 'activate', 'plane', or 'workspace'")
        );

        assert!(h.inspector.activation_calls().is_empty());
        assert!(h.ctx.book.plane_binding(sid).is_none());

        h.inspector.fail_activation("inspector offline");
        let failed = h
            .client
            .patch(format!("{}/v1/sessions/{sid}", h.base_url))
            .header("x-api-key", "k-act3")
            .json(&json!({ "activate": true }))
            .send()
            .await
            .expect("activation failure");
        assert_eq!(failed.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let failed_doc: Value = failed.json().await.expect("failed json");
        assert_eq!(failed_doc["error"], json!("activation_failed"));
        assert_eq!(failed_doc["message"], json!("inspector offline"));

        h.inspector.fail_activation("session not found: latest");
        let not_found = h
            .client
            .patch(format!("{}/v1/sessions/{sid}", h.base_url))
            .header("x-api-key", "k-act3")
            .json(&json!({ "activate": true }))
            .send()
            .await
            .expect("activation not found");
        assert_eq!(not_found.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn wo_03_3_live_execution_state_projection_in_state_sessions_and_planes() {
        let h = spawn_harness("k-live", vec![], BTreeMap::new(), None).await;
        let parent_sid = "sess-parent-001";
        let child_sid = "sess-child-001";
        h.ctx.book.put(sample_branch(
            parent_sid,
            2000,
            4,
            "gemini-2.5-pro",
            "Parent session",
        ));
        h.ctx.book.put(sample_branch(
            child_sid,
            2100,
            2,
            "gemini-2.5-pro",
            "Subagent session",
        ));
        h.ctx.book.append_session_event(
            parent_sid,
            SessionEventKind::UserTurn,
            None,
            None,
            None,
            None,
            "hello parent".to_string(),
            None,
        );
        h.ctx.book.append_session_event(
            parent_sid,
            SessionEventKind::PlaneToolExecution,
            Some("ws_alpha".to_string()),
            Some("Read".to_string()),
            Some(false),
            Some(child_sid.to_string()),
            "read file".to_string(),
            None,
        );
        h.inspector
            .set_phase(parent_sid, SessionExecutionPhase::WaitingClient);
        h.inspector
            .set_active_calls(parent_sid, vec!["AskUser".to_string()]);
        h.inspector
            .set_phase(child_sid, SessionExecutionPhase::ExecutingRemote);
        h.inspector
            .set_active_calls(child_sid, vec!["Bash".to_string()]);
        h.inspector.set_parent_session(child_sid, parent_sid);

        // Register dynamic fabric endpoint and worker without writing templates into `bindings`.
        h.ctx
            .execution_fabric
            .upsert_endpoint(PlaneEndpointSpec {
                plane_id: "dyn_ep_only".to_string(),
                mcp_url: "harness://qoder//tmp/dyn-ep-ws".to_string(),
                token: Some("FABRIC_SECRET_TOKEN_123".to_string()),
                ..Default::default()
            })
            .expect("upsert dynamic fabric endpoint");
        h.ctx
            .execution_fabric
            .register_worker(
                "dyn_worker_only",
                "w-dyn-1",
                vec![json!({ "name": "Read" }), json!({ "name": "Edit" })],
            )
            .expect("register dynamic fabric worker");
        h.ctx
            .bindings
            .upsert_template(&plane_spec(
                "tpl_workdir",
                "Template workdir fallback",
                "workdir",
                "/tmp/tpl-workdir",
            ))
            .expect("upsert tpl_workdir");
        h.ctx
            .bindings
            .upsert_template(&plane_spec(
                "tpl_ws_root",
                "Template workspace_root fallback",
                "workspace_root",
                "/tmp/tpl-ws-root",
            ))
            .expect("upsert tpl_ws_root");
        h.ctx
            .bindings
            .upsert_template(&plane_spec(
                "tpl_workspace",
                "Template workspace fallback",
                "workspace",
                "/tmp/tpl-workspace",
            ))
            .expect("upsert tpl_workspace");

        let state_doc: Value = h
            .client
            .get(format!("{}/v1/state", h.base_url))
            .header("x-api-key", "k-live")
            .send()
            .await
            .expect("state")
            .json()
            .await
            .expect("state json");
        let sessions_doc: Value = h
            .client
            .get(format!("{}/v1/sessions", h.base_url))
            .header("x-api-key", "k-live")
            .send()
            .await
            .expect("sessions")
            .json()
            .await
            .expect("sessions json");
        let parent_doc: Value = h
            .client
            .get(format!("{}/v1/sessions/{parent_sid}", h.base_url))
            .header("x-api-key", "k-live")
            .send()
            .await
            .expect("parent")
            .json()
            .await
            .expect("parent json");
        let child_doc: Value = h
            .client
            .get(format!("{}/v1/sessions/{child_sid}", h.base_url))
            .header("x-api-key", "k-live")
            .send()
            .await
            .expect("child")
            .json()
            .await
            .expect("child json");

        for arr in [
            state_doc["sessions"].as_array().expect("state sessions"),
            sessions_doc["sessions"].as_array().expect("list sessions"),
        ] {
            let by_sid: HashMap<&str, &Value> = arr
                .iter()
                .map(|s| (s["sessionId"].as_str().unwrap(), s))
                .collect();
            assert_eq!(by_sid[parent_sid]["phase"], json!("waiting_client"));
            assert_eq!(by_sid[parent_sid]["latestSeq"], json!(2));
            assert_eq!(by_sid[parent_sid]["activeCalls"], json!(["AskUser"]));
            assert!(by_sid[parent_sid].get("parentSessionId").is_none());

            assert_eq!(by_sid[child_sid]["phase"], json!("executing_remote"));
            assert_eq!(by_sid[child_sid]["latestSeq"], json!(0));
            assert_eq!(by_sid[child_sid]["activeCalls"], json!(["Bash"]));
            assert_eq!(by_sid[child_sid]["parentSessionId"], json!(parent_sid));
        }

        assert_eq!(parent_doc["phase"], json!("waiting_client"));
        assert_eq!(parent_doc["latestSeq"], json!(2));
        assert_eq!(parent_doc["activeCalls"], json!(["AskUser"]));
        assert!(parent_doc.get("parentSessionId").is_none());

        assert_eq!(child_doc["phase"], json!("executing_remote"));
        assert_eq!(child_doc["latestSeq"], json!(0));
        assert_eq!(child_doc["activeCalls"], json!(["Bash"]));
        assert_eq!(child_doc["parentSessionId"], json!(parent_sid));

        let planes_doc: Value = h
            .client
            .get(format!("{}/v1/planes", h.base_url))
            .header("x-api-key", "k-live")
            .send()
            .await
            .expect("planes")
            .json()
            .await
            .expect("planes json");
        assert!(!planes_doc.to_string().contains("FABRIC_SECRET_TOKEN_123"));
        assert!(!state_doc.to_string().contains("FABRIC_SECRET_TOKEN_123"));

        for arr in [
            state_doc["planes"].as_array().expect("state planes"),
            planes_doc["planes"].as_array().expect("list planes"),
        ] {
            let by_id: HashMap<&str, &Value> =
                arr.iter().map(|p| (p["id"].as_str().unwrap(), p)).collect();
            assert_eq!(by_id["dyn_ep_only"]["source"], json!("fabric"));
            assert_eq!(by_id["dyn_ep_only"]["hasEndpoint"], json!(true));
            assert_eq!(by_id["dyn_ep_only"]["connected"], json!(true));
            assert_eq!(by_id["dyn_ep_only"]["harnessState"], json!("cold"));
            assert_eq!(by_id["dyn_ep_only"]["inflightCalls"], json!(0));
            assert_eq!(by_id["dyn_ep_only"]["cachedToolCount"], json!(0));
            assert_eq!(
                by_id["dyn_ep_only"]["endpointUrl"],
                json!("harness://qoder//tmp/dyn-ep-ws")
            );
            assert_eq!(
                by_id["dyn_ep_only"]["workspaceRoot"],
                json!("/tmp/dyn-ep-ws")
            );

            assert_eq!(by_id["dyn_worker_only"]["source"], json!("fabric"));
            assert_eq!(by_id["dyn_worker_only"]["workers"], json!(1));
            assert_eq!(by_id["dyn_worker_only"]["harnessState"], json!("warm_idle"));
            assert_eq!(by_id["dyn_worker_only"]["inflightCalls"], json!(0));
            assert_eq!(by_id["dyn_worker_only"]["cachedToolCount"], json!(2));
            assert_eq!(by_id["dyn_worker_only"]["endpointUrl"], Value::Null);
            assert_eq!(by_id["dyn_worker_only"]["workspaceRoot"], Value::Null);

            assert_eq!(
                by_id["tpl_workdir"]["workspaceRoot"],
                json!("/tmp/tpl-workdir")
            );
            assert_eq!(
                by_id["tpl_ws_root"]["workspaceRoot"],
                json!("/tmp/tpl-ws-root")
            );
            assert_eq!(
                by_id["tpl_workspace"]["workspaceRoot"],
                json!("/tmp/tpl-workspace")
            );
        }
    }

    #[tokio::test]
    async fn wo_03_3_session_events_pull_sync_pagination_errors_and_activate() {
        let h = spawn_harness("k-ev", vec![], BTreeMap::new(), None).await;
        let sid1 = "sess-ev-001";
        let sid2 = "sess-ev-002";
        h.ctx
            .book
            .put(sample_branch(sid1, 1000, 2, "gemini-2.5-pro", "Events one"));
        h.ctx
            .book
            .put(sample_branch(sid2, 2000, 3, "gemini-2.5-pro", "Events two"));
        h.inspector
            .set_phase(sid2, SessionExecutionPhase::ExecutingRemote);
        h.inspector.set_active_calls(sid2, vec!["Read".to_string()]);

        for idx in 1..=3 {
            h.ctx.book.append_session_event(
                sid2,
                SessionEventKind::PlaneToolExecution,
                Some("ws_alpha".to_string()),
                Some(format!("Tool{idx}")),
                Some(false),
                None,
                format!("step {idx}"),
                Some(json!({ "idx": idx })),
            );
        }

        // Pull page 1 via `latest` selector.
        let page1_res = h
            .client
            .get(format!(
                "{}/v1/sessions/latest/events?since_seq=0&limit=2",
                h.base_url
            ))
            .header("x-api-key", "k-ev")
            .send()
            .await
            .expect("events page 1");
        assert_eq!(page1_res.status(), StatusCode::OK);
        let page1: Value = page1_res.json().await.expect("page1 json");
        assert_eq!(page1["sessionId"], json!(sid2));
        assert_eq!(page1["phase"], json!("executing_remote"));
        assert_eq!(page1["activeCalls"], json!(["Read"]));
        assert_eq!(page1["sinceSeq"], json!(0));
        assert_eq!(page1["latestSeq"], json!(3));
        assert_eq!(page1["nextSinceSeq"], json!(2));
        assert_eq!(page1["hasMore"], json!(true));
        assert_eq!(page1["events"].as_array().map(Vec::len), Some(2));
        assert_eq!(page1["events"][0]["seq"], json!(1));
        assert_eq!(page1["events"][1]["seq"], json!(2));
        assert!(page1.get("activation").is_none());
        assert!(h.inspector.activation_calls().is_empty());

        // Pull page 2 via unique prefix.
        let page2: Value = h
            .client
            .get(format!(
                "{}/v1/sessions/sess-ev-002/events?since_seq=2&limit=999",
                h.base_url
            ))
            .header("x-api-key", "k-ev")
            .send()
            .await
            .expect("events page 2")
            .json()
            .await
            .expect("page2 json");
        assert_eq!(page2["sinceSeq"], json!(2));
        assert_eq!(page2["latestSeq"], json!(3));
        assert_eq!(page2["nextSinceSeq"], json!(3));
        assert_eq!(page2["hasMore"], json!(false));
        assert_eq!(page2["events"].as_array().map(Vec::len), Some(1));
        assert_eq!(page2["events"][0]["seq"], json!(3));

        // Error status code mappings.
        let zero_limit = h
            .client
            .get(format!("{}/v1/sessions/{sid2}/events?limit=0", h.base_url))
            .header("x-api-key", "k-ev")
            .send()
            .await
            .expect("zero limit");
        assert_eq!(zero_limit.status(), StatusCode::BAD_REQUEST);

        let bad_since = h
            .client
            .get(format!(
                "{}/v1/sessions/{sid2}/events?since_seq=nope",
                h.base_url
            ))
            .header("x-api-key", "k-ev")
            .send()
            .await
            .expect("bad since_seq");
        assert_eq!(bad_since.status(), StatusCode::BAD_REQUEST);

        let bad_act = h
            .client
            .get(format!(
                "{}/v1/sessions/{sid2}/events?activate=maybe",
                h.base_url
            ))
            .header("x-api-key", "k-ev")
            .send()
            .await
            .expect("bad activate");
        assert_eq!(bad_act.status(), StatusCode::BAD_REQUEST);

        let nf = h
            .client
            .get(format!("{}/v1/sessions/no-such-session/events", h.base_url))
            .header("x-api-key", "k-ev")
            .send()
            .await
            .expect("not found");
        assert_eq!(nf.status(), StatusCode::NOT_FOUND);

        let amb = h
            .client
            .get(format!("{}/v1/sessions/sess-ev/events", h.base_url))
            .header("x-api-key", "k-ev")
            .send()
            .await
            .expect("ambiguous prefix");
        assert_eq!(amb.status(), StatusCode::CONFLICT);
        let amb_doc: Value = amb.json().await.expect("amb json");
        assert_eq!(amb_doc["error"], json!("ambiguous_session_prefix"));
        assert_eq!(amb_doc["candidates"], json!([sid1, sid2]));

        let invalid = h
            .client
            .get(format!("{}/v1/sessions/bad..id/events", h.base_url))
            .header("x-api-key", "k-ev")
            .send()
            .await
            .expect("invalid selector");
        assert_eq!(invalid.status(), StatusCode::BAD_REQUEST);

        // Ensure limit > 500 is clamped to 500.
        let clamp_sid = "sess-clamp-505";
        h.ctx.book.put(sample_branch(
            clamp_sid,
            500,
            1,
            "gemini-2.5-pro",
            "Clamp test",
        ));
        for idx in 1..=502 {
            h.ctx.book.append_session_event(
                clamp_sid,
                SessionEventKind::PlaneToolExecution,
                None,
                Some("Read".to_string()),
                Some(false),
                None,
                format!("e{idx}"),
                None,
            );
        }
        let clamped: Value = h
            .client
            .get(format!(
                "{}/v1/sessions/{clamp_sid}/events?since_seq=0&limit=999",
                h.base_url
            ))
            .header("x-api-key", "k-ev")
            .send()
            .await
            .expect("clamped")
            .json()
            .await
            .expect("clamped json");
        assert_eq!(clamped["events"].as_array().map(Vec::len), Some(500));
        assert_eq!(clamped["hasMore"], json!(true));
        assert_eq!(clamped["nextSinceSeq"], json!(500));
        assert_eq!(clamped["latestSeq"], json!(502));

        // activate=true with query client_scope.
        let act_query: Value = h
            .client
            .get(format!(
                "{}/v1/sessions/{sid1}/events?activate=true&client_scope=scope-query-1",
                h.base_url
            ))
            .header("x-api-key", "k-ev")
            .send()
            .await
            .expect("activate query")
            .json()
            .await
            .expect("activate query json");
        assert_eq!(act_query["sessionId"], json!(sid1));
        assert_eq!(act_query["sinceSeq"], json!(0));
        assert_eq!(act_query["latestSeq"], json!(1));
        assert_eq!(act_query["nextSinceSeq"], json!(1));
        assert_eq!(act_query["hasMore"], json!(false));
        assert_eq!(act_query["events"].as_array().map(Vec::len), Some(1));
        assert_eq!(act_query["events"][0]["seq"], json!(1));
        assert_eq!(act_query["events"][0]["kind"], json!("session_preempted"));
        assert_eq!(act_query["activation"]["activated"], json!(true));
        assert_eq!(
            act_query["activation"]["graftedClientScope"],
            json!("scope-query-1")
        );
        assert_eq!(
            h.ctx
                .book
                .grafted_session_for_scope("scope-query-1")
                .map(|r| r.session_id),
            Some(sid1.to_string())
        );

        // activate=true with header `x-molten-client-scope`.
        let act_hdr: Value = h
            .client
            .get(format!(
                "{}/v1/sessions/{sid2}/events?activate=1",
                h.base_url
            ))
            .header("x-api-key", "k-ev")
            .header("x-molten-client-scope", "scope-hdr-2")
            .send()
            .await
            .expect("activate hdr")
            .json()
            .await
            .expect("activate hdr json");
        assert_eq!(act_hdr["sinceSeq"], json!(0));
        assert_eq!(act_hdr["latestSeq"], json!(4));
        assert_eq!(act_hdr["nextSinceSeq"], json!(4));
        assert_eq!(act_hdr["hasMore"], json!(false));
        assert_eq!(act_hdr["events"].as_array().map(Vec::len), Some(4));
        assert_eq!(act_hdr["events"][3]["seq"], json!(4));
        assert_eq!(act_hdr["events"][3]["kind"], json!("session_preempted"));
        assert_eq!(
            act_hdr["activation"]["graftedClientScope"],
            json!("scope-hdr-2")
        );
        assert_eq!(
            h.ctx
                .book
                .grafted_session_for_scope("scope-hdr-2")
                .map(|r| r.session_id),
            Some(sid2.to_string())
        );

        // activate=true falling back to CLIENT_SESSION_HEADERS (`x-session-id`).
        let act_fallback_hdr: Value = h
            .client
            .get(format!(
                "{}/v1/sessions/{sid1}/events?activate=true",
                h.base_url
            ))
            .header("x-api-key", "k-ev")
            .header("x-session-id", "scope-client-hdr-3")
            .send()
            .await
            .expect("activate fallback hdr")
            .json()
            .await
            .expect("activate fallback hdr json");
        assert_eq!(act_fallback_hdr["sinceSeq"], json!(0));
        assert_eq!(act_fallback_hdr["latestSeq"], json!(2));
        assert_eq!(act_fallback_hdr["nextSinceSeq"], json!(2));
        assert_eq!(act_fallback_hdr["hasMore"], json!(false));
        assert_eq!(act_fallback_hdr["events"].as_array().map(Vec::len), Some(2));
        assert_eq!(act_fallback_hdr["events"][1]["seq"], json!(2));
        assert_eq!(
            act_fallback_hdr["events"][1]["kind"],
            json!("session_preempted")
        );
        assert_eq!(
            act_fallback_hdr["activation"]["graftedClientScope"],
            json!("scope-client-hdr-3")
        );
        assert_eq!(
            h.ctx
                .book
                .grafted_session_for_scope("scope-client-hdr-3")
                .map(|r| r.session_id),
            Some(sid1.to_string())
        );
        assert_eq!(
            h.inspector.activation_calls(),
            vec![sid1.to_string(), sid2.to_string(), sid1.to_string()]
        );

        // Full-page and non-zero empty-page activation via `latest` refresh from the resolved full SID.
        let full_sid = "sess-ev-full";
        h.ctx.book.put(sample_branch(
            full_sid,
            3000,
            2,
            "gemini-2.5-pro",
            "Full page",
        ));
        for idx in 1..=2 {
            h.ctx.book.append_session_event(
                full_sid,
                SessionEventKind::PlaneToolExecution,
                None,
                Some("Read".to_string()),
                Some(false),
                None,
                format!("full-{idx}"),
                None,
            );
        }
        let act_full_res = h
            .client
            .get(format!(
                "{}/v1/sessions/latest/events?since_seq=0&limit=2&activate=true",
                h.base_url
            ))
            .header("x-api-key", "k-ev")
            .send()
            .await
            .expect("activate full page");
        assert_eq!(act_full_res.status(), StatusCode::OK);
        let act_full: Value = act_full_res.json().await.expect("activate full json");
        assert_eq!(act_full["sessionId"], json!(full_sid));
        assert_eq!(act_full["sinceSeq"], json!(0));
        assert_eq!(act_full["latestSeq"], json!(3));
        assert_eq!(act_full["nextSinceSeq"], json!(2));
        assert_eq!(act_full["hasMore"], json!(true));
        assert_eq!(act_full["events"].as_array().map(Vec::len), Some(2));
        assert_eq!(act_full["events"][0]["seq"], json!(1));
        assert_eq!(act_full["events"][1]["seq"], json!(2));

        let act_full_tail: Value = h
            .client
            .get(format!(
                "{}/v1/sessions/{full_sid}/events?since_seq=2&limit=2",
                h.base_url
            ))
            .header("x-api-key", "k-ev")
            .send()
            .await
            .expect("activate full tail")
            .json()
            .await
            .expect("activate full tail json");
        assert_eq!(act_full_tail["sinceSeq"], json!(2));
        assert_eq!(act_full_tail["latestSeq"], json!(3));
        assert_eq!(act_full_tail["nextSinceSeq"], json!(3));
        assert_eq!(act_full_tail["hasMore"], json!(false));
        assert_eq!(act_full_tail["events"].as_array().map(Vec::len), Some(1));
        assert_eq!(act_full_tail["events"][0]["seq"], json!(3));
        assert_eq!(
            act_full_tail["events"][0]["kind"],
            json!("session_preempted")
        );

        let act_empty_res = h
            .client
            .get(format!(
                "{}/v1/sessions/latest/events?since_seq=3&limit=2&activate=true",
                h.base_url
            ))
            .header("x-api-key", "k-ev")
            .send()
            .await
            .expect("activate empty cursor");
        assert_eq!(act_empty_res.status(), StatusCode::OK);
        let act_empty: Value = act_empty_res.json().await.expect("activate empty json");
        assert_eq!(act_empty["sessionId"], json!(full_sid));
        assert_eq!(act_empty["sinceSeq"], json!(3));
        assert_eq!(act_empty["latestSeq"], json!(4));
        assert_eq!(act_empty["nextSinceSeq"], json!(4));
        assert_eq!(act_empty["hasMore"], json!(false));
        assert_eq!(act_empty["events"].as_array().map(Vec::len), Some(1));
        assert_eq!(act_empty["events"][0]["seq"], json!(4));
        assert_eq!(act_empty["events"][0]["kind"], json!("session_preempted"));
        assert_eq!(
            h.inspector.activation_calls(),
            vec![
                sid1.to_string(),
                sid2.to_string(),
                sid1.to_string(),
                full_sid.to_string(),
                full_sid.to_string(),
            ]
        );
    }

    #[tokio::test]
    async fn wo_03_3_planes_put_and_delete_dynamic_endpoints() {
        let h = spawn_harness("k-pl", vec![], BTreeMap::new(), None).await;

        // Invalid plane id.
        let bad_id = h
            .client
            .put(format!("{}/v1/planes/INVALID_ID", h.base_url))
            .header("x-api-key", "k-pl")
            .json(&json!({}))
            .send()
            .await
            .expect("bad id put");
        assert_eq!(bad_id.status(), StatusCode::BAD_REQUEST);

        // Body id mismatch.
        let mismatch = h
            .client
            .put(format!("{}/v1/planes/dyn_one", h.base_url))
            .header("x-api-key", "k-pl")
            .json(&json!({ "id": "other_plane" }))
            .send()
            .await
            .expect("mismatch put");
        assert_eq!(mismatch.status(), StatusCode::BAD_REQUEST);
        let mismatch_doc: Value = mismatch.json().await.expect("mismatch json");
        assert_eq!(mismatch_doc["error"], json!("plane_id_mismatch"));

        // Invalid endpoint URL must reject with 400 and never pollute `bindings`.
        let bad_url = h
            .client
            .put(format!("{}/v1/planes/dyn_bad", h.base_url))
            .header("x-api-key", "k-pl")
            .json(&json!({
                "description": "Bad endpoint",
                "endpointUrl": "ftp://invalid.example/mcp"
            }))
            .send()
            .await
            .expect("bad url put");
        assert_eq!(bad_url.status(), StatusCode::BAD_REQUEST);
        let bad_url_doc: Value = bad_url.json().await.expect("bad url json");
        assert_eq!(bad_url_doc["error"], json!("invalid_endpoint_url"));
        assert!(h.ctx.bindings.template("dyn_bad").is_none());
        assert!(h.ctx.execution_fabric.endpoint("dyn_bad").is_none());

        // Conflicting endpointUrl and url aliases.
        let conflict = h
            .client
            .put(format!("{}/v1/planes/dyn_conflict", h.base_url))
            .header("x-api-key", "k-pl")
            .json(&json!({
                "endpointUrl": "http://127.0.0.1:9001/mcp",
                "url": "http://127.0.0.1:9002/mcp"
            }))
            .send()
            .await
            .expect("conflict put");
        assert_eq!(conflict.status(), StatusCode::BAD_REQUEST);
        assert!(h.ctx.bindings.template("dyn_conflict").is_none());

        // Register harness:// endpoint dynamically and auto-populate params.cwd.
        let harness_res = h
            .client
            .put(format!("{}/v1/planes/dyn_harness", h.base_url))
            .header("x-api-key", "k-pl")
            .json(&json!({
                "description": "Local qoder plane",
                "injectPlaneKey": false,
                "endpointUrl": "harness://qoder//tmp/ws-test"
            }))
            .send()
            .await
            .expect("harness put");
        assert_eq!(harness_res.status(), StatusCode::OK);
        let harness_doc: Value = harness_res.json().await.expect("harness json");
        assert_eq!(harness_doc["id"], json!("dyn_harness"));
        assert_eq!(harness_doc["upserted"], json!(true));
        assert_eq!(harness_doc["endpointRegistered"], json!(true));
        assert_eq!(harness_doc["workspaceHint"], json!("/tmp/ws-test"));
        assert_eq!(harness_doc["connected"], json!(true));
        assert_eq!(harness_doc["hasEndpoint"], json!(true));
        assert_eq!(harness_doc["harnessState"], json!("cold"));
        assert_eq!(
            harness_doc["endpointUrl"],
            json!("harness://qoder//tmp/ws-test")
        );
        assert_eq!(harness_doc["workspaceRoot"], json!("/tmp/ws-test"));
        assert_eq!(harness_doc["paramKeys"], json!(["cwd"]));
        let stored_tpl = h
            .ctx
            .bindings
            .template("dyn_harness")
            .expect("stored template");
        assert!(!stored_tpl.inject_plane_key);
        assert_eq!(stored_tpl.params.get("cwd"), Some(&json!("/tmp/ws-test")));

        // Register http:// endpoint via `url` alias with token; token must never leak.
        let http_res = h
            .client
            .put(format!("{}/v1/planes/dyn_http", h.base_url))
            .header("x-api-key", "k-pl")
            .json(&json!({
                "description": "Remote http plane",
                "url": "http://127.0.0.1:9999/mcp?workspace=/tmp/http-ws",
                "token": "ULTRA_SECRET_TOKEN_XYZ",
                "tokenEnv": "REMOTE_PLANE_TOKEN"
            }))
            .send()
            .await
            .expect("http put");
        assert_eq!(http_res.status(), StatusCode::OK);
        let http_doc: Value = http_res.json().await.expect("http json");
        assert!(!http_doc.to_string().contains("ULTRA_SECRET_TOKEN_XYZ"));
        assert_eq!(
            http_doc["endpointUrl"],
            json!("http://127.0.0.1:9999/mcp?workspace=/tmp/http-ws")
        );
        assert_eq!(http_doc["workspaceRoot"], json!("/tmp/http-ws"));
        let list_after: Value = h
            .client
            .get(format!("{}/v1/planes", h.base_url))
            .header("x-api-key", "k-pl")
            .send()
            .await
            .expect("list planes")
            .json()
            .await
            .expect("list planes json");
        assert!(!list_after.to_string().contains("ULTRA_SECRET_TOKEN_XYZ"));

        // Explicit params.cwd must not be overwritten by endpoint_workspace_hint.
        let keep_cwd: Value = h
            .client
            .put(format!("{}/v1/planes/dyn_keep_cwd", h.base_url))
            .header("x-api-key", "k-pl")
            .json(&json!({
                "params": { "cwd": "/custom/cwd" },
                "endpointUrl": "harness://qoder//tmp/hint-ignored"
            }))
            .send()
            .await
            .expect("keep cwd put")
            .json()
            .await
            .expect("keep cwd json");
        assert_eq!(keep_cwd["workspaceHint"], json!("/tmp/hint-ignored"));
        assert_eq!(
            h.ctx
                .bindings
                .template("dyn_keep_cwd")
                .and_then(|spec| spec.params.get("cwd").cloned()),
            Some(json!("/custom/cwd"))
        );

        // DELETE validation: invalid id -> 400, static plane -> 409, unknown -> 404.
        let del_bad = h
            .client
            .delete(format!("{}/v1/planes/BAD_ID", h.base_url))
            .header("x-api-key", "k-pl")
            .send()
            .await
            .expect("delete bad id");
        assert_eq!(del_bad.status(), StatusCode::BAD_REQUEST);

        let del_static = h
            .client
            .delete(format!("{}/v1/planes/ws_alpha", h.base_url))
            .header("x-api-key", "k-pl")
            .send()
            .await
            .expect("delete static plane");
        assert_eq!(del_static.status(), StatusCode::CONFLICT);
        let del_static_doc: Value = del_static.json().await.expect("del static json");
        assert_eq!(del_static_doc["error"], json!("static_plane"));

        let del_missing = h
            .client
            .delete(format!("{}/v1/planes/missing_plane", h.base_url))
            .header("x-api-key", "k-pl")
            .send()
            .await
            .expect("delete missing plane");
        assert_eq!(del_missing.status(), StatusCode::NOT_FOUND);

        // DELETE dynamic plane removes both template and fabric endpoint.
        let del_dyn = h
            .client
            .delete(format!("{}/v1/planes/dyn_harness", h.base_url))
            .header("x-api-key", "k-pl")
            .send()
            .await
            .expect("delete dynamic plane");
        assert_eq!(del_dyn.status(), StatusCode::OK);
        let del_dyn_doc: Value = del_dyn.json().await.expect("del dyn json");
        assert_eq!(
            del_dyn_doc,
            json!({
                "id": "dyn_harness",
                "deleted": true,
                "templateDeleted": true,
                "endpointDeleted": true,
            })
        );
        assert!(h.ctx.bindings.template("dyn_harness").is_none());
        assert!(h.ctx.execution_fabric.endpoint("dyn_harness").is_none());

        // DELETE fabric-only endpoint removes endpoint with templateDeleted=false.
        h.ctx
            .execution_fabric
            .upsert_endpoint(PlaneEndpointSpec {
                plane_id: "fabric_only_del".to_string(),
                mcp_url: "http://127.0.0.1:9988/mcp".to_string(),
                ..Default::default()
            })
            .expect("upsert fabric only");
        let del_fabric_only = h
            .client
            .delete(format!("{}/v1/planes/fabric_only_del", h.base_url))
            .header("x-api-key", "k-pl")
            .send()
            .await
            .expect("delete fabric only");
        assert_eq!(del_fabric_only.status(), StatusCode::OK);
        let del_fabric_doc: Value = del_fabric_only.json().await.expect("del fabric json");
        assert_eq!(
            del_fabric_doc,
            json!({
                "id": "fabric_only_del",
                "deleted": true,
                "templateDeleted": false,
                "endpointDeleted": true,
            })
        );
        assert!(h.ctx.execution_fabric.endpoint("fabric_only_del").is_none());
    }

    #[tokio::test]
    async fn wo_03_3_fixes_fabric_phase_isolation_static_endpoint_conflict_live_only_and_persist_errors()
     {
        let h = spawn_harness(
            "k-fix",
            vec![
                LiveSessionRuntimeInfo {
                    session_id: "sess-live-a".to_string(),
                    opening_summary: "Live A".to_string(),
                    client_session_fp: None,
                    in_flight: false,
                    live_planes_fp: None,
                },
                LiveSessionRuntimeInfo {
                    session_id: "sess-live-b".to_string(),
                    opening_summary: "Live B".to_string(),
                    client_session_fp: None,
                    in_flight: true,
                    live_planes_fp: None,
                },
            ],
            BTreeMap::new(),
            None,
        )
        .await;

        // 1) First-turn live-only sessions work and `latest` prioritizes in-flight.
        let live_res = h
            .client
            .get(format!("{}/v1/sessions/latest/events", h.base_url))
            .header("x-api-key", "k-fix")
            .send()
            .await
            .expect("live events");
        assert_eq!(live_res.status(), StatusCode::OK);
        let live_doc: Value = live_res.json().await.expect("live events json");
        assert_eq!(live_doc["sessionId"], json!("sess-live-b"));
        assert_eq!(live_doc["phase"], json!("reasoning"));
        assert_eq!(live_doc["earliestSeq"], json!(0));
        assert_eq!(live_doc["latestSeq"], json!(0));
        assert_eq!(live_doc["truncated"], json!(false));
        assert_eq!(live_doc["events"], json!([]));

        // 2) Two sessions sharing one plane: only the initiator reflects activeCalls & executing_remote.
        h.ctx
            .book
            .put(sample_branch("sess-a", 1000, 1, "m", "Session A"));
        h.ctx
            .book
            .put(sample_branch("sess-b", 1001, 1, "m", "Session B"));
        h.ctx
            .execution_fabric
            .register_worker("shared_p", "w-shared", vec![json!({ "name": "SlowRead" })])
            .expect("register worker");

        let dispatch_fabric = Arc::clone(&h.ctx.execution_fabric);
        let dispatch_task = tokio::spawn(async move {
            dispatch_fabric
                .dispatch_tool_call(
                    "shared_p",
                    "sess-a",
                    "SlowRead",
                    json!({}),
                    std::time::Duration::from_secs(5),
                )
                .await
        });
        let pending = h
            .ctx
            .execution_fabric
            .poll_next_call("shared_p", "w-shared", std::time::Duration::from_secs(2))
            .await
            .expect("poll")
            .expect("pending call");

        let sess_a_doc: Value = h
            .client
            .get(format!("{}/v1/sessions/sess-a", h.base_url))
            .header("x-api-key", "k-fix")
            .send()
            .await
            .expect("get sess-a")
            .json()
            .await
            .expect("sess-a json");
        let sess_b_doc: Value = h
            .client
            .get(format!("{}/v1/sessions/sess-b", h.base_url))
            .header("x-api-key", "k-fix")
            .send()
            .await
            .expect("get sess-b")
            .json()
            .await
            .expect("sess-b json");
        let ev_a_doc: Value = h
            .client
            .get(format!("{}/v1/sessions/sess-a/events", h.base_url))
            .header("x-api-key", "k-fix")
            .send()
            .await
            .expect("events sess-a")
            .json()
            .await
            .expect("ev-a json");
        let ev_b_doc: Value = h
            .client
            .get(format!("{}/v1/sessions/sess-b/events", h.base_url))
            .header("x-api-key", "k-fix")
            .send()
            .await
            .expect("events sess-b")
            .json()
            .await
            .expect("ev-b json");

        assert_eq!(sess_a_doc["phase"], json!("executing_remote"));
        assert_eq!(sess_a_doc["activeCalls"], json!(["SlowRead"]));
        assert_eq!(ev_a_doc["phase"], json!("executing_remote"));
        assert_eq!(ev_a_doc["activeCalls"], json!(["SlowRead"]));
        assert_eq!(sess_b_doc["phase"], json!("idle"));
        assert_eq!(sess_b_doc["activeCalls"], json!([]));
        assert_eq!(ev_b_doc["phase"], json!("idle"));
        assert_eq!(ev_b_doc["activeCalls"], json!([]));

        h.ctx
            .execution_fabric
            .complete_call(
                &pending.call_id,
                "w-shared",
                molten_mcp::fabric::FabricToolOutcome {
                    content: vec![json!({ "type": "text", "text": "done" })],
                    is_error: false,
                },
            )
            .expect("complete call");
        let _ = dispatch_task.await.expect("dispatch join");

        // 3) Static endpoint conflict rejects PUT overwrite and DELETE without deleting overlay template.
        h.ctx
            .execution_fabric
            .set_endpoints(vec![PlaneEndpointSpec {
                plane_id: "static_ep".to_string(),
                mcp_url: "http://127.0.0.1:9100/mcp".to_string(),
                ..Default::default()
            }]);
        let put_static = h
            .client
            .put(format!("{}/v1/planes/static_ep", h.base_url))
            .header("x-api-key", "k-fix")
            .json(&json!({ "endpointUrl": "http://127.0.0.1:9200/mcp" }))
            .send()
            .await
            .expect("put static ep");
        assert_eq!(put_static.status(), StatusCode::CONFLICT);
        let put_static_doc: Value = put_static.json().await.expect("put static json");
        assert_eq!(put_static_doc["error"], json!("static_plane"));
        assert!(h.ctx.bindings.template("static_ep").is_none());

        h.ctx
            .bindings
            .upsert_template(&plane_spec("static_ep", "overlay", "k", "v"))
            .expect("upsert overlay");
        let del_static = h
            .client
            .delete(format!("{}/v1/planes/static_ep", h.base_url))
            .header("x-api-key", "k-fix")
            .send()
            .await
            .expect("delete static ep");
        assert_eq!(del_static.status(), StatusCode::CONFLICT);
        let del_static_doc: Value = del_static.json().await.expect("del static json");
        assert_eq!(del_static_doc["error"], json!("static_plane"));
        assert!(
            h.ctx.bindings.template("static_ep").is_some(),
            "template must survive static endpoint delete conflict"
        );

        // 4) Dynamic endpoint removal persistence failure must not delete template first.
        let put_dyn = h
            .client
            .put(format!("{}/v1/planes/dyn_ro", h.base_url))
            .header("x-api-key", "k-fix")
            .json(&json!({ "endpointUrl": "http://127.0.0.1:9300/mcp" }))
            .send()
            .await
            .expect("put dyn_ro");
        assert_eq!(put_dyn.status(), StatusCode::OK);
        assert_no_legacy_json_files(&h.ctx.state_dir);
        let db_path = molten_core::store::StateDb::open(&h.ctx.state_dir)
            .expect("open state db")
            .path()
            .to_path_buf();
        run_sqlite(
            &db_path,
            "CREATE TRIGGER abort_ep_del BEFORE DELETE ON fabric_endpoints BEGIN SELECT RAISE(ABORT, 'ep_del_fail'); END;",
        );
        let del_dyn = h
            .client
            .delete(format!("{}/v1/planes/dyn_ro", h.base_url))
            .header("x-api-key", "k-fix")
            .send()
            .await
            .expect("delete dyn_ro");
        assert_eq!(del_dyn.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let del_dyn_doc: Value = del_dyn.json().await.expect("del dyn json");
        assert_eq!(del_dyn_doc["error"], json!("persist_failed"));
        assert!(
            del_dyn_doc["message"]
                .as_str()
                .unwrap_or("")
                .contains("ep_del_fail"),
            "expected ep_del_fail trigger error, got: {del_dyn_doc}"
        );
        assert!(h.ctx.bindings.template("dyn_ro").is_some());
        assert!(h.ctx.execution_fabric.endpoint("dyn_ro").is_some());
        run_sqlite(&db_path, "DROP TRIGGER abort_ep_del;");

        // 5) Takeover append failure reports executed=true, retryable=false, doNotRetry=true.
        run_sqlite(
            &db_path,
            "CREATE TRIGGER abort_ev_ins BEFORE INSERT ON session_events BEGIN SELECT RAISE(ABORT, 'ev_fail'); END;",
        );
        let act_fail = h
            .client
            .get(format!(
                "{}/v1/sessions/sess-a/events?activate=true&client_scope=sc-1",
                h.base_url
            ))
            .header("x-api-key", "k-fix")
            .send()
            .await
            .expect("activate fail");
        assert_eq!(act_fail.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let act_fail_doc: Value = act_fail.json().await.expect("act fail json");
        assert_eq!(act_fail_doc["error"], json!("persist_failed"));
        assert_eq!(act_fail_doc["executed"], json!(true));
        assert_eq!(act_fail_doc["retryable"], json!(false));
        assert_eq!(act_fail_doc["doNotRetry"], json!(true));
        assert_eq!(act_fail_doc["seq"], json!(0));
        assert_eq!(h.ctx.book.latest_session_seq("sess-a"), 0);
        run_sqlite(&db_path, "DROP TRIGGER abort_ev_ins;");

        // 5b) session_scope_grafts write failure reports scope_bind_failed without advancing seq.
        run_sqlite(
            &db_path,
            "CREATE TRIGGER abort_graft_ins BEFORE INSERT ON session_scope_grafts BEGIN SELECT RAISE(ABORT, 'graft_fail'); END;",
        );
        let graft_fail = h
            .client
            .get(format!(
                "{}/v1/sessions/sess-a/events?activate=true&client_scope=sc-graft-fail",
                h.base_url
            ))
            .header("x-api-key", "k-fix")
            .send()
            .await
            .expect("graft fail");
        assert_eq!(graft_fail.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let graft_fail_doc: Value = graft_fail.json().await.expect("graft fail json");
        assert_eq!(graft_fail_doc["error"], json!("scope_bind_failed"));
        assert_eq!(graft_fail_doc["executed"], json!(true));
        assert_eq!(graft_fail_doc["retryable"], json!(false));
        assert_eq!(graft_fail_doc["doNotRetry"], json!(true));
        assert!(
            graft_fail_doc["message"]
                .as_str()
                .unwrap_or("")
                .contains("graft"),
            "expected graft failure detail, got: {graft_fail_doc}"
        );
        assert_eq!(h.ctx.book.latest_session_seq("sess-a"), 0);
        assert!(
            h.ctx
                .book
                .grafted_session_for_scope("sc-graft-fail")
                .is_none()
        );
        run_sqlite(&db_path, "DROP TRIGGER abort_graft_ins;");
        assert_no_legacy_json_files(&h.ctx.state_dir);

        // 6) Truncated history via SQLite watermark gap exposes earliestSeq, truncated=true, and truncationNotice.
        let trunc_h = spawn_harness("k-tr", vec![], BTreeMap::new(), None).await;
        trunc_h
            .ctx
            .book
            .put(sample_branch("sess-trunc", 500, 1, "m", "Trunc"));
        for seq_idx in 1..=7u64 {
            let seq = trunc_h.ctx.book.append_session_event(
                "sess-trunc",
                SessionEventKind::PlaneToolExecution,
                None,
                None,
                None,
                None,
                format!("e{seq_idx}"),
                None,
            );
            assert_eq!(seq, seq_idx);
        }
        assert_no_legacy_json_files(&trunc_h.ctx.state_dir);
        run_sqlite(
            &trunc_h.ctx.state_dir.join("state.db"),
            "DELETE FROM session_events WHERE seq < 4;",
        );
        let trunc_doc: Value = trunc_h
            .client
            .get(format!(
                "{}/v1/sessions/sess-trunc/events?since_seq=0&limit=10",
                trunc_h.base_url
            ))
            .header("x-api-key", "k-tr")
            .send()
            .await
            .expect("trunc get")
            .json()
            .await
            .expect("trunc json");
        assert_eq!(trunc_doc["earliestSeq"], json!(4));
        assert_eq!(trunc_doc["latestSeq"], json!(7));
        assert_eq!(trunc_doc["truncated"], json!(true));
        assert!(
            trunc_doc["truncationNotice"]
                .as_str()
                .unwrap_or("")
                .contains("earliest retained seq=4")
        );

        // 7) Unbounded SQLite event ledger retains > 2,048 events without truncation across pages.
        trunc_h
            .ctx
            .book
            .put(sample_branch("sess-large", 600, 1, "m", "Large"));
        for seq_idx in 1..=2_100u64 {
            let seq = trunc_h.ctx.book.append_session_event(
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
        let mut cursor = 0u64;
        let mut seen_seqs = Vec::with_capacity(2_100);
        loop {
            let page_doc: Value = trunc_h
                .client
                .get(format!(
                    "{}/v1/sessions/sess-large/events?since_seq={cursor}&limit=500",
                    trunc_h.base_url
                ))
                .header("x-api-key", "k-tr")
                .send()
                .await
                .expect("large page get")
                .json()
                .await
                .expect("large page json");
            assert_eq!(page_doc["earliestSeq"], json!(1));
            assert_eq!(page_doc["latestSeq"], json!(2_100));
            assert_eq!(page_doc["truncated"], json!(false));
            let events = page_doc["events"].as_array().expect("page events");
            for ev in events {
                seen_seqs.push(ev["seq"].as_u64().expect("event seq"));
            }
            if !page_doc["hasMore"].as_bool().expect("hasMore bool") {
                break;
            }
            cursor = page_doc["nextSinceSeq"].as_u64().expect("nextSinceSeq");
        }
        let expected_seqs: Vec<u64> = (1..=2_100).collect();
        assert_eq!(seen_seqs, expected_seqs);
        assert_no_legacy_json_files(&trunc_h.ctx.state_dir);
    }

    fn live_session(session_id: &str, in_flight: bool) -> LiveSessionRuntimeInfo {
        LiveSessionRuntimeInfo {
            session_id: session_id.to_string(),
            opening_summary: format!("Live {session_id}"),
            client_session_fp: None,
            in_flight,
            live_planes_fp: None,
        }
    }

    async fn get_json(h: &TestHarness, key: &str, path: &str) -> (StatusCode, Value) {
        let res = h
            .client
            .get(format!("{}{path}", h.base_url))
            .header("x-api-key", key)
            .send()
            .await
            .expect("GET request");
        let status = res.status();
        let doc: Value = res.json().await.expect("GET json");
        (status, doc)
    }

    #[tokio::test]
    async fn wo_03_3_live_latest_excludes_subagent_and_preserves_explicit_and_committed_rules() {
        let h = spawn_harness(
            "k-sub",
            vec![
                live_session("sess-main-a", true),
                live_session("sess-z-sub", true),
                live_session("sess-main-idle", false),
                live_session("sess-amb-parent", false),
                live_session("sess-amb-child", true),
            ],
            BTreeMap::new(),
            None,
        )
        .await;
        h.inspector.set_parent_session("sess-z-sub", "sess-main-a");
        h.inspector
            .set_parent_session("sess-amb-child", "sess-amb-parent");

        let (st_latest, latest) = get_json(&h, "k-sub", "/v1/sessions/latest").await;
        let (st_latest_ev, latest_ev) = get_json(&h, "k-sub", "/v1/sessions/latest/events").await;
        assert_eq!(
            (
                st_latest,
                &latest["sessionId"],
                st_latest_ev,
                &latest_ev["sessionId"],
            ),
            (
                StatusCode::OK,
                &json!("sess-main-a"),
                StatusCode::OK,
                &json!("sess-main-a"),
            ),
            "latest={latest} latest_events={latest_ev}"
        );

        for (path, expected_sid) in [
            ("/v1/sessions/sess-z-sub", "sess-z-sub"),
            ("/v1/sessions/sess-z-sub/events", "sess-z-sub"),
            ("/v1/sessions/sess-z-", "sess-z-sub"),
        ] {
            let (st, doc) = get_json(&h, "k-sub", path).await;
            assert_eq!(st, StatusCode::OK, "{path}: {doc}");
            assert_eq!(doc["sessionId"], json!(expected_sid), "{path}: {doc}");
        }

        let (st_list, list_doc) = get_json(&h, "k-sub", "/v1/sessions").await;
        assert_eq!(st_list, StatusCode::OK);
        let listed_ids: HashSet<&str> = list_doc["sessions"]
            .as_array()
            .expect("sessions array")
            .iter()
            .filter_map(|row| row["sessionId"].as_str())
            .collect();
        for sid in [
            "sess-main-a",
            "sess-z-sub",
            "sess-main-idle",
            "sess-amb-parent",
            "sess-amb-child",
        ] {
            assert!(listed_ids.contains(sid), "missing {sid} in {listed_ids:?}");
        }

        for (path, expected_status) in [
            ("/v1/sessions/sess-amb-", StatusCode::BAD_REQUEST),
            ("/v1/sessions/sess-amb-/events", StatusCode::CONFLICT),
        ] {
            let (st, doc) = get_json(&h, "k-sub", path).await;
            assert_eq!(st, expected_status, "{path}: {doc}");
            assert_eq!(doc["error"], json!("ambiguous_session_prefix"), "{doc}");
            assert_eq!(
                doc["candidates"],
                json!(["sess-amb-child", "sess-amb-parent"]),
                "{doc}"
            );
        }

        h.ctx
            .book
            .put(sample_branch("sess-committed-0", 100, 1, "m", "Committed"));
        for path in ["/v1/sessions/latest", "/v1/sessions/latest/events"] {
            let (st, doc) = get_json(&h, "k-sub", path).await;
            assert_eq!(st, StatusCode::OK, "{path}: {doc}");
            assert_eq!(doc["sessionId"], json!("sess-committed-0"), "{path}: {doc}");
        }

        let h_idle = spawn_harness(
            "k-idle",
            vec![
                live_session("sess-main-a", false),
                live_session("sess-main-c", false),
                live_session("sess-z-sub", true),
            ],
            BTreeMap::new(),
            None,
        )
        .await;
        h_idle
            .inspector
            .set_parent_session("sess-z-sub", "sess-main-a");
        for path in ["/v1/sessions/latest", "/v1/sessions/latest/events"] {
            let (st, doc) = get_json(&h_idle, "k-idle", path).await;
            assert_eq!(st, StatusCode::OK, "{path}: {doc}");
            assert_eq!(doc["sessionId"], json!("sess-main-c"), "{path}: {doc}");
        }
    }

    #[tokio::test]
    async fn wo_03_3_live_latest_child_only_returns_not_found_while_explicit_child_succeeds() {
        let h = spawn_harness(
            "k-only-sub",
            vec![live_session("sess-only-sub", true)],
            BTreeMap::new(),
            None,
        )
        .await;
        h.inspector
            .set_parent_session("sess-only-sub", "sess-missing-parent");

        let (st_latest, latest) = get_json(&h, "k-only-sub", "/v1/sessions/latest").await;
        let (st_latest_ev, latest_ev) =
            get_json(&h, "k-only-sub", "/v1/sessions/latest/events").await;
        assert_eq!(
            (
                st_latest,
                &latest["error"],
                &latest["message"],
                st_latest_ev,
                &latest_ev["error"],
                &latest_ev["message"],
            ),
            (
                StatusCode::NOT_FOUND,
                &json!("session_not_found"),
                &json!("session not found: latest"),
                StatusCode::NOT_FOUND,
                &json!("session_not_found"),
                &json!("session not found: latest"),
            ),
            "latest={latest} latest_events={latest_ev}"
        );

        for path in [
            "/v1/sessions/sess-only-sub",
            "/v1/sessions/sess-only-sub/events",
            "/v1/sessions/sess-only-",
        ] {
            let (st, doc) = get_json(&h, "k-only-sub", path).await;
            assert_eq!(st, StatusCode::OK, "{path}: {doc}");
            assert_eq!(doc["sessionId"], json!("sess-only-sub"), "{path}: {doc}");
        }

        let (st_list, list_doc) = get_json(&h, "k-only-sub", "/v1/sessions").await;
        assert_eq!(st_list, StatusCode::OK);
        assert_eq!(
            list_doc["sessions"][0]["sessionId"],
            json!("sess-only-sub"),
            "{list_doc}"
        );
    }

    #[tokio::test]
    async fn wo_03_3_plane_put_validation_and_template_persist_rollback() {
        tokio::time::timeout(std::time::Duration::from_secs(15), async {
            let h = spawn_harness("k-val", vec![], BTreeMap::new(), None).await;

            for (payload, expected_err) in [
                (json!({ "id": 123 }), "invalid_plane_id"),
                (json!({ "description": 42 }), "invalid_description"),
                (json!({ "params": ["not-an-object"] }), "invalid_params"),
                (
                    json!({ "injectPlaneKey": "yes" }),
                    "invalid_inject_plane_key",
                ),
                (json!({ "token": 99 }), "invalid_token"),
                (json!({ "tokenEnv": true }), "invalid_token_env"),
            ] {
                let res = h
                    .client
                    .put(format!("{}/v1/planes/dyn_type_bad", h.base_url))
                    .header("x-api-key", "k-val")
                    .json(&payload)
                    .send()
                    .await
                    .expect("invalid type put");
                assert_eq!(res.status(), StatusCode::BAD_REQUEST, "payload={payload}");
                let doc: Value = res.json().await.expect("invalid type json");
                assert_eq!(doc["error"], json!(expected_err), "payload={payload}: {doc}");
                assert!(h.ctx.bindings.template("dyn_type_bad").is_none());
                assert!(h.ctx.execution_fabric.endpoint("dyn_type_bad").is_none());
            }

            let seed = h
                .client
                .put(format!("{}/v1/planes/dyn_seed", h.base_url))
                .header("x-api-key", "k-val")
                .json(&json!({
                    "description": "seed",
                    "endpointUrl": "http://127.0.0.1:9400/mcp"
                }))
                .send()
                .await
                .expect("seed put");
            assert_eq!(seed.status(), StatusCode::OK);
            let db_path = molten_core::store::StateDb::open(&h.ctx.state_dir)
                .expect("open state db")
                .path()
                .to_path_buf();

            // Endpoint persist error whose message contains "static" stays 500 persist_failed.
            run_sqlite(
                &db_path,
                "CREATE TRIGGER abort_ep_ins BEFORE INSERT ON fabric_endpoints BEGIN SELECT RAISE(ABORT, 'static_ep_db_err'); END;",
            );
            let ep_fail = h
                .client
                .put(format!("{}/v1/planes/dyn_ep_fail", h.base_url))
                .header("x-api-key", "k-val")
                .json(&json!({ "endpointUrl": "http://127.0.0.1:9401/mcp" }))
                .send()
                .await
                .expect("ep fail put");
            assert_eq!(ep_fail.status(), StatusCode::INTERNAL_SERVER_ERROR);
            let ep_fail_doc: Value = ep_fail.json().await.expect("ep fail json");
            assert_eq!(ep_fail_doc["error"], json!("persist_failed"));
            assert!(
                ep_fail_doc["message"]
                    .as_str()
                    .unwrap_or("")
                    .contains("static_ep_db_err")
            );
            assert!(h.ctx.bindings.template("dyn_ep_fail").is_none());
            assert!(h.ctx.execution_fabric.endpoint("dyn_ep_fail").is_none());
            run_sqlite(&db_path, "DROP TRIGGER abort_ep_ins;");

            // New dynamic plane: upsert_template failure rolls back newly registered endpoint.
            run_sqlite(
                &db_path,
                "CREATE TRIGGER abort_tpl_upd BEFORE UPDATE ON plane_templates BEGIN SELECT RAISE(ABORT, 'tpl_upd_fail'); END;
                 CREATE TRIGGER abort_tpl_ins BEFORE INSERT ON plane_templates BEGIN SELECT RAISE(ABORT, 'tpl_ins_fail'); END;",
            );
            let new_rb = h
                .client
                .put(format!("{}/v1/planes/dyn_new_rb", h.base_url))
                .header("x-api-key", "k-val")
                .json(&json!({
                    "description": "new rb",
                    "endpointUrl": "http://127.0.0.1:9402/mcp"
                }))
                .send()
                .await
                .expect("new rb put");
            assert_eq!(new_rb.status(), StatusCode::INTERNAL_SERVER_ERROR);
            let new_rb_doc: Value = new_rb.json().await.expect("new rb json");
            assert_eq!(new_rb_doc["error"], json!("persist_failed"));
            assert!(h.ctx.bindings.template("dyn_new_rb").is_none());
            assert!(h.ctx.execution_fabric.endpoint("dyn_new_rb").is_none());
            assert!(
                SessionPlaneBindings::new(&h.ctx.state_dir)
                    .template("dyn_new_rb")
                    .is_none()
            );
            let reloaded_new = ExecutionFabricRegistry::new();
            reloaded_new.set_state_dir(h.ctx.state_dir.clone());
            reloaded_new
                .load_persisted_state(&h.ctx.state_dir)
                .expect("reload fabric after new rb");
            assert!(reloaded_new.endpoint("dyn_new_rb").is_none());
            run_sqlite(
                &db_path,
                "DROP TRIGGER abort_tpl_upd; DROP TRIGGER abort_tpl_ins;",
            );

            // Existing dynamic plane: upsert_template and delete_template failures restore prior state.
            let orig_put = h
                .client
                .put(format!("{}/v1/planes/dyn_upd_rb", h.base_url))
                .header("x-api-key", "k-val")
                .json(&json!({
                    "description": "orig",
                    "endpointUrl": "http://127.0.0.1:9403/mcp"
                }))
                .send()
                .await
                .expect("orig put");
            assert_eq!(orig_put.status(), StatusCode::OK);

            run_sqlite(
                &db_path,
                "CREATE TRIGGER abort_tpl_upd BEFORE UPDATE ON plane_templates BEGIN SELECT RAISE(ABORT, 'tpl_upd_fail'); END;
                 CREATE TRIGGER abort_tpl_ins BEFORE INSERT ON plane_templates BEGIN SELECT RAISE(ABORT, 'tpl_ins_fail'); END;
                 CREATE TRIGGER abort_tpl_del BEFORE DELETE ON plane_templates BEGIN SELECT RAISE(ABORT, 'tpl_del_fail'); END;",
            );
            let upd_rb = h
                .client
                .put(format!("{}/v1/planes/dyn_upd_rb", h.base_url))
                .header("x-api-key", "k-val")
                .json(&json!({
                    "description": "updated",
                    "endpointUrl": "http://127.0.0.1:9404/mcp"
                }))
                .send()
                .await
                .expect("upd rb put");
            assert_eq!(upd_rb.status(), StatusCode::INTERNAL_SERVER_ERROR);
            let upd_rb_doc: Value = upd_rb.json().await.expect("upd rb json");
            assert_eq!(upd_rb_doc["error"], json!("persist_failed"));
            assert_eq!(
                h.ctx
                    .bindings
                    .template("dyn_upd_rb")
                    .map(|t| t.description),
                Some("orig".to_string())
            );
            assert_eq!(
                h.ctx
                    .execution_fabric
                    .endpoint("dyn_upd_rb")
                    .map(|ep| ep.mcp_url),
                Some("http://127.0.0.1:9403/mcp".to_string())
            );
            assert_eq!(
                SessionPlaneBindings::new(&h.ctx.state_dir)
                    .template("dyn_upd_rb")
                    .map(|t| t.description),
                Some("orig".to_string())
            );
            let reloaded_upd = ExecutionFabricRegistry::new();
            reloaded_upd.set_state_dir(h.ctx.state_dir.clone());
            reloaded_upd
                .load_persisted_state(&h.ctx.state_dir)
                .expect("reload fabric after upd rb");
            assert_eq!(
                reloaded_upd.endpoint("dyn_upd_rb").map(|ep| ep.mcp_url),
                Some("http://127.0.0.1:9403/mcp".to_string())
            );

            let del_rb = h
                .client
                .delete(format!("{}/v1/planes/dyn_upd_rb", h.base_url))
                .header("x-api-key", "k-val")
                .send()
                .await
                .expect("del rb");
            assert_eq!(del_rb.status(), StatusCode::INTERNAL_SERVER_ERROR);
            let del_rb_doc: Value = del_rb.json().await.expect("del rb json");
            assert_eq!(del_rb_doc["error"], json!("persist_failed"));
            assert_eq!(
                h.ctx
                    .bindings
                    .template("dyn_upd_rb")
                    .map(|t| t.description),
                Some("orig".to_string())
            );
            assert_eq!(
                h.ctx
                    .execution_fabric
                    .endpoint("dyn_upd_rb")
                    .map(|ep| ep.mcp_url),
                Some("http://127.0.0.1:9403/mcp".to_string())
            );
            assert_eq!(
                SessionPlaneBindings::new(&h.ctx.state_dir)
                    .template("dyn_upd_rb")
                    .map(|t| t.description),
                Some("orig".to_string())
            );
            let reloaded_del = ExecutionFabricRegistry::new();
            reloaded_del.set_state_dir(h.ctx.state_dir.clone());
            reloaded_del
                .load_persisted_state(&h.ctx.state_dir)
                .expect("reload fabric after del rb");
            assert_eq!(
                reloaded_del.endpoint("dyn_upd_rb").map(|ep| ep.mcp_url),
                Some("http://127.0.0.1:9403/mcp".to_string())
            );
            run_sqlite(
                &db_path,
                "DROP TRIGGER abort_tpl_upd; DROP TRIGGER abort_tpl_ins; DROP TRIGGER abort_tpl_del;",
            );

            // Delete endpoint error whose message contains "static" stays 500 persist_failed.
            run_sqlite(
                &db_path,
                "CREATE TRIGGER abort_ep_del BEFORE DELETE ON fabric_endpoints BEGIN SELECT RAISE(ABORT, 'static_del_db_err'); END;",
            );
            let del_ep_fail = h
                .client
                .delete(format!("{}/v1/planes/dyn_upd_rb", h.base_url))
                .header("x-api-key", "k-val")
                .send()
                .await
                .expect("del ep fail");
            assert_eq!(del_ep_fail.status(), StatusCode::INTERNAL_SERVER_ERROR);
            let del_ep_fail_doc: Value = del_ep_fail.json().await.expect("del ep fail json");
            assert_eq!(del_ep_fail_doc["error"], json!("persist_failed"));
            assert!(
                del_ep_fail_doc["message"]
                    .as_str()
                    .unwrap_or("")
                    .contains("static_del_db_err")
            );
            assert!(h.ctx.bindings.template("dyn_upd_rb").is_some());
            assert!(h.ctx.execution_fabric.endpoint("dyn_upd_rb").is_some());
            run_sqlite(&db_path, "DROP TRIGGER abort_ep_del;");
            assert_no_legacy_json_files(&h.ctx.state_dir);
        })
        .await
        .expect("wo_03_3_plane_put_validation_and_template_persist_rollback timed out");
    }

    #[tokio::test]
    async fn wo_03_3_session_events_reload_failure_and_empty_truncation() {
        tokio::time::timeout(std::time::Duration::from_secs(15), async {
            let h = spawn_harness(
                "k-ev-edge",
                vec![live_session("sess-reload-fail", false)],
                BTreeMap::new(),
                None,
            )
            .await;

            // 1) earliest_seq == 0 truncation notice when watermark exceeds since_seq with no rows left.
            h.ctx
                .book
                .put(sample_branch("sess-trunc-empty", 1000, 1, "m", "TruncEmpty"));
            for seq_idx in 1..=3u64 {
                let seq = h.ctx.book.append_session_event(
                    "sess-trunc-empty",
                    SessionEventKind::PlaneToolExecution,
                    None,
                    None,
                    None,
                    None,
                    format!("te-{seq_idx}"),
                    None,
                );
                assert_eq!(seq, seq_idx);
            }
            let db_path = molten_core::store::StateDb::open(&h.ctx.state_dir)
                .expect("open state db")
                .path()
                .to_path_buf();
            run_sqlite(
                &db_path,
                "DELETE FROM session_events WHERE session_id = 'sess-trunc-empty';",
            );
            let (st_trunc, trunc_doc) = get_json(
                &h,
                "k-ev-edge",
                "/v1/sessions/sess-trunc-empty/events?since_seq=0&limit=10",
            )
            .await;
            assert_eq!(st_trunc, StatusCode::OK);
            assert_eq!(trunc_doc["earliestSeq"], json!(0));
            assert_eq!(trunc_doc["latestSeq"], json!(3));
            assert_eq!(trunc_doc["truncated"], json!(true));
            assert_eq!(trunc_doc["events"], json!([]));
            assert!(
                trunc_doc["truncationNotice"]
                    .as_str()
                    .unwrap_or("")
                    .contains("no retained events remain for since_seq=0 (latest_seq=3)"),
                "unexpected truncationNotice: {trunc_doc}"
            );

            // 2) Reload failure after successful takeover append reports persist_failed with doNotRetry.
            run_sqlite(
                &db_path,
                "CREATE TRIGGER abort_branch_ins BEFORE INSERT ON session_branches WHEN NEW.session_id = 'sess-reload-fail' BEGIN SELECT RAISE(ABORT, 'branch_fail'); END;
                 CREATE TRIGGER drop_ev_after_ins AFTER INSERT ON session_events WHEN NEW.session_id = 'sess-reload-fail' BEGIN DELETE FROM session_events WHERE session_id = NEW.session_id; END;
                 CREATE TRIGGER drop_wm_after_ins AFTER INSERT ON session_watermarks WHEN NEW.session_id = 'sess-reload-fail' BEGIN DELETE FROM session_watermarks WHERE session_id = NEW.session_id; END;
                 CREATE TRIGGER drop_wm_after_upd AFTER UPDATE ON session_watermarks WHEN NEW.session_id = 'sess-reload-fail' BEGIN DELETE FROM session_watermarks WHERE session_id = NEW.session_id; END;",
            );
            let (st_reload, reload_doc) = get_json(
                &h,
                "k-ev-edge",
                "/v1/sessions/sess-reload-fail/events?activate=true",
            )
            .await;
            assert_eq!(st_reload, StatusCode::INTERNAL_SERVER_ERROR);
            assert_eq!(reload_doc["error"], json!("persist_failed"));
            assert_eq!(reload_doc["executed"], json!(true));
            assert_eq!(reload_doc["retryable"], json!(false));
            assert_eq!(reload_doc["doNotRetry"], json!(true));
            assert_eq!(reload_doc["sessionId"], json!("sess-reload-fail"));
            assert!(
                reload_doc["message"]
                    .as_str()
                    .unwrap_or("")
                    .contains("failed to reload event snapshot"),
                "unexpected reload error doc: {reload_doc}"
            );
            run_sqlite(
                &db_path,
                "DROP TRIGGER abort_branch_ins;
                 DROP TRIGGER drop_ev_after_ins;
                 DROP TRIGGER drop_wm_after_ins;
                 DROP TRIGGER drop_wm_after_upd;",
            );
        })
        .await
        .expect("wo_03_3_session_events_reload_failure_and_empty_truncation timed out");
    }

    #[tokio::test]
    async fn wo_03_3_build_planes_list_pure_fabric_rows() {
        tokio::time::timeout(std::time::Duration::from_secs(15), async {
            let h = spawn_harness("k-pf", vec![], BTreeMap::new(), None).await;
            h.ctx
                .execution_fabric
                .register_worker("ws_alpha", "w-alpha", vec![json!({ "name": "Probe" })])
                .expect("register static plane worker");
            h.ctx
                .bindings
                .upsert_template(&plane_spec(
                    "dyn_tpl",
                    "Dynamic tpl",
                    "cwd",
                    "/tmp/dyn-tpl-ws",
                ))
                .expect("upsert dynamic tpl");
            h.ctx
                .execution_fabric
                .register_worker("dyn_tpl", "w-dyn", vec![json!({ "name": "Stat" })])
                .expect("register dynamic plane worker");
            h.ctx
                .execution_fabric
                .register_worker(
                    "pure_fabric_w",
                    "w-pf-1",
                    vec![json!({ "name": "ReadFile" }), json!({ "name": "RunCmd" })],
                )
                .expect("register pure fabric worker");
            h.ctx
                .execution_fabric
                .upsert_endpoint(PlaneEndpointSpec {
                    plane_id: "pure_fabric_ep".to_string(),
                    mcp_url: "harness://qoder//tmp/pure-fabric-ws".to_string(),
                    ..Default::default()
                })
                .expect("upsert pure fabric endpoint");

            let (st, doc) = get_json(&h, "k-pf", "/v1/planes").await;
            assert_eq!(st, StatusCode::OK);
            let rows = doc["planes"].as_array().expect("planes array");
            let by_id: HashMap<&str, &Value> = rows
                .iter()
                .map(|p| (p["id"].as_str().unwrap(), p))
                .collect();

            assert_eq!(by_id["ws_alpha"]["source"], json!("static"));
            assert_eq!(by_id["ws_alpha"]["description"], json!("Alpha plane"));
            assert_eq!(by_id["ws_alpha"]["workers"], json!(1));
            assert_eq!(by_id["ws_alpha"]["paramKeys"], json!(["env_tag"]));

            assert_eq!(by_id["dyn_tpl"]["source"], json!("dynamic"));
            assert_eq!(by_id["dyn_tpl"]["description"], json!("Dynamic tpl"));
            assert_eq!(by_id["dyn_tpl"]["workers"], json!(1));
            assert_eq!(by_id["dyn_tpl"]["paramKeys"], json!(["cwd"]));

            let pf_w = by_id["pure_fabric_w"];
            assert_eq!(pf_w["source"], json!("fabric"));
            assert_eq!(pf_w["description"], json!(""));
            assert_eq!(pf_w["workers"], json!(1));
            assert_eq!(pf_w["connected"], json!(true));
            assert_eq!(pf_w["hasEndpoint"], json!(false));
            assert_eq!(pf_w["paramKeys"], json!([]));
            assert_eq!(pf_w["tools"], json!(["ReadFile", "RunCmd"]));
            assert_eq!(pf_w["harnessState"], json!("warm_idle"));
            assert_eq!(pf_w["inflightCalls"], json!(0));
            assert_eq!(pf_w["cachedToolCount"], json!(2));
            assert_eq!(pf_w["endpointUrl"], Value::Null);
            assert_eq!(pf_w["workspaceRoot"], Value::Null);

            let pf_ep = by_id["pure_fabric_ep"];
            assert_eq!(pf_ep["source"], json!("fabric"));
            assert_eq!(pf_ep["description"], json!(""));
            assert_eq!(pf_ep["workers"], json!(0));
            assert_eq!(pf_ep["connected"], json!(true));
            assert_eq!(pf_ep["hasEndpoint"], json!(true));
            assert_eq!(pf_ep["paramKeys"], json!([]));
            assert_eq!(pf_ep["tools"], json!([]));
            assert_eq!(pf_ep["harnessState"], json!("cold"));
            assert_eq!(pf_ep["inflightCalls"], json!(0));
            assert_eq!(pf_ep["cachedToolCount"], json!(0));
            assert_eq!(
                pf_ep["endpointUrl"],
                json!("harness://qoder//tmp/pure-fabric-ws")
            );
            assert_eq!(pf_ep["workspaceRoot"], json!("/tmp/pure-fabric-ws"));
        })
        .await
        .expect("wo_03_3_build_planes_list_pure_fabric_rows timed out");
    }

    #[tokio::test]
    async fn wo_03_3_3_fabric_active_calls_dedup_across_parent_and_child() {
        let h = spawn_harness(
            "k-fam",
            vec![
                live_session("sess-fam-parent", false),
                live_session("sess-fam-child", true),
            ],
            BTreeMap::new(),
            None,
        )
        .await;
        h.ctx
            .book
            .put(sample_branch("sess-fam-parent", 1000, 1, "m", "FamParent"));
        h.inspector
            .set_parent_session("sess-fam-child", "sess-fam-parent");
        h.ctx
            .execution_fabric
            .register_worker(
                "fam_p",
                "w-fam",
                vec![
                    json!({ "name": "AlphaRead" }),
                    json!({ "name": "BetaRead" }),
                ],
            )
            .expect("register fam worker");

        let mut dispatch_tasks = Vec::new();
        for (sid, tool) in [
            ("sess-fam-parent", "AlphaRead"),
            ("sess-fam-child", "AlphaRead"),
            ("sess-fam-child", "BetaRead"),
        ] {
            let fabric = Arc::clone(&h.ctx.execution_fabric);
            dispatch_tasks.push(tokio::spawn(async move {
                fabric
                    .dispatch_tool_call(
                        "fam_p",
                        sid,
                        tool,
                        json!({}),
                        std::time::Duration::from_secs(3),
                    )
                    .await
            }));
        }

        let mut pending_calls = Vec::new();
        for _ in 0..3 {
            let pending = h
                .ctx
                .execution_fabric
                .poll_next_call("fam_p", "w-fam", std::time::Duration::from_secs(2))
                .await
                .expect("poll fam call")
                .expect("pending fam call");
            pending_calls.push(pending);
        }

        assert_eq!(
            fabric_active_calls_for_session(&h.ctx, "sess-fam-parent"),
            vec!["AlphaRead".to_string(), "BetaRead".to_string()]
        );
        let (st, doc) = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            get_json(&h, "k-fam", "/v1/sessions/sess-fam-parent"),
        )
        .await
        .expect("get fam parent timed out");
        assert_eq!(st, StatusCode::OK, "{doc}");
        assert_eq!(doc["phase"], json!("executing_remote"), "{doc}");
        assert_eq!(
            doc["activeCalls"],
            json!(["AlphaRead", "BetaRead"]),
            "{doc}"
        );

        for pending in pending_calls {
            h.ctx
                .execution_fabric
                .complete_call(
                    &pending.call_id,
                    "w-fam",
                    molten_mcp::fabric::FabricToolOutcome {
                        content: vec![json!({ "type": "text", "text": "done" })],
                        is_error: false,
                    },
                )
                .expect("complete fam call");
        }
        for task in dispatch_tasks {
            let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task)
                .await
                .expect("fam dispatch join timed out")
                .expect("fam dispatch join");
        }
    }

    #[tokio::test]
    async fn wo_03_3_3_session_events_ambiguous_activation_errors_and_live_only_persist() {
        let h_amb = spawn_harness(
            "k-ev-amb",
            vec![live_session("sess-px", false)],
            BTreeMap::new(),
            None,
        )
        .await;
        h_amb.ctx.book.put_subagent(
            sample_branch("sess-px-1", 1000, 1, "m", "Sub 1"),
            "ghost-parent",
        );
        h_amb.ctx.book.put_subagent(
            sample_branch("sess-px-2", 1001, 1, "m", "Sub 2"),
            "ghost-parent",
        );
        let (st_amb, amb_doc) = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            get_json(&h_amb, "k-ev-amb", "/v1/sessions/latest/events"),
        )
        .await
        .expect("ambiguous events timed out");
        assert_eq!(st_amb, StatusCode::CONFLICT, "{amb_doc}");
        assert_eq!(amb_doc["error"], json!("ambiguous_session_prefix"));
        assert_eq!(amb_doc["prefix"], json!("sess-px"));
        assert_eq!(amb_doc["candidates"], json!(["sess-px-1", "sess-px-2"]));
        assert_eq!(amb_doc["message"], json!("ambiguous session prefix"));

        let h_err = spawn_harness("k-ev-act-err", vec![], BTreeMap::new(), None).await;
        h_err
            .ctx
            .book
            .put(sample_branch("sess-ev-act-err", 1000, 1, "m", "ActErr"));
        h_err
            .inspector
            .fail_activation("session not found: sess-ev-act-err");
        let (st_nf, nf_doc) = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            get_json(
                &h_err,
                "k-ev-act-err",
                "/v1/sessions/sess-ev-act-err/events?activate=true",
            ),
        )
        .await
        .expect("events activation not found timed out");
        assert_eq!(st_nf, StatusCode::NOT_FOUND, "{nf_doc}");
        assert_eq!(nf_doc["error"], json!("activation_failed"));
        assert_eq!(
            nf_doc["message"],
            json!("session not found: sess-ev-act-err")
        );

        h_err.inspector.fail_activation("inspector offline");
        let (st_ise, ise_doc) = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            get_json(
                &h_err,
                "k-ev-act-err",
                "/v1/sessions/sess-ev-act-err/events?activate=true",
            ),
        )
        .await
        .expect("events activation internal error timed out");
        assert_eq!(st_ise, StatusCode::INTERNAL_SERVER_ERROR, "{ise_doc}");
        assert_eq!(ise_doc["error"], json!("activation_failed"));
        assert_eq!(ise_doc["message"], json!("inspector offline"));

        let h_live = spawn_harness(
            "k-ev-live-act",
            vec![live_session("sess-live-only-act", true)],
            BTreeMap::new(),
            None,
        )
        .await;
        assert!(
            h_live
                .ctx
                .book
                .resolve_session_selector("sess-live-only-act")
                .is_err()
        );
        let (st_live, live_doc) = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            get_json(
                &h_live,
                "k-ev-live-act",
                "/v1/sessions/sess-live-only-act/events?activate=true",
            ),
        )
        .await
        .expect("live-only activation timed out");
        assert_eq!(st_live, StatusCode::OK, "{live_doc}");
        assert_eq!(live_doc["sessionId"], json!("sess-live-only-act"));
        assert_eq!(live_doc["activation"]["activated"], json!(true));
        assert_eq!(live_doc["activation"]["preemptedInFlight"], json!(true));
        assert_eq!(live_doc["activation"]["clearedPendingSuspend"], json!(2));
        assert_eq!(live_doc["latestSeq"], json!(1));
        assert_eq!(live_doc["events"].as_array().map(Vec::len), Some(1));
        assert_eq!(live_doc["events"][0]["kind"], json!("session_preempted"));
        let materialized = h_live
            .ctx
            .book
            .resolve_session_selector("sess-live-only-act")
            .expect("live-only activation must materialize branch record");
        assert_eq!(materialized.session_id, "sess-live-only-act");
        assert_eq!(
            materialized.opening.as_deref(),
            Some("Live sess-live-only-act")
        );
    }

    #[tokio::test]
    async fn wo_03_3_3_plane_and_workspace_error_and_template_only_lifecycle() {
        let h = spawn_harness("k-pw-edge", vec![], BTreeMap::new(), None).await;
        let timeout = std::time::Duration::from_secs(3);

        let bad_plane_res = h
            .client
            .put(format!("{}/v1/planes/dyn_bad_json", h.base_url))
            .header("x-api-key", "k-pw-edge")
            .header("content-type", "application/json")
            .timeout(timeout)
            .body("{not-json")
            .send()
            .await
            .expect("bad plane json put");
        assert_eq!(bad_plane_res.status(), StatusCode::BAD_REQUEST);
        let bad_plane_doc: Value = tokio::time::timeout(timeout, bad_plane_res.json())
            .await
            .expect("bad plane json timeout")
            .expect("bad plane json body");
        assert_eq!(bad_plane_doc["error"], json!("invalid_json"));
        assert!(
            bad_plane_doc["message"]
                .as_str()
                .unwrap_or("")
                .starts_with("invalid JSON body:"),
            "unexpected bad plane message: {bad_plane_doc}"
        );

        let tpl_only_res = h
            .client
            .put(format!("{}/v1/planes/dyn_tpl_only", h.base_url))
            .header("x-api-key", "k-pw-edge")
            .timeout(timeout)
            .json(&json!({ "description": "Template only" }))
            .send()
            .await
            .expect("template-only plane put");
        assert_eq!(tpl_only_res.status(), StatusCode::OK);
        let tpl_only_doc: Value = tokio::time::timeout(timeout, tpl_only_res.json())
            .await
            .expect("template-only json timeout")
            .expect("template-only json body");
        assert_eq!(tpl_only_doc["id"], json!("dyn_tpl_only"));
        assert_eq!(tpl_only_doc["source"], json!("dynamic"));
        assert_eq!(tpl_only_doc["description"], json!("Template only"));
        assert_eq!(tpl_only_doc["upserted"], json!(true));
        assert_eq!(tpl_only_doc["hasEndpoint"], json!(false));
        assert_eq!(tpl_only_doc.get("endpointRegistered"), None);
        assert_eq!(tpl_only_doc.get("workspaceHint"), None);
        assert!(h.ctx.bindings.template("dyn_tpl_only").is_some());
        assert!(h.ctx.execution_fabric.endpoint("dyn_tpl_only").is_none());

        let del_tpl_only_res = h
            .client
            .delete(format!("{}/v1/planes/dyn_tpl_only", h.base_url))
            .header("x-api-key", "k-pw-edge")
            .timeout(timeout)
            .send()
            .await
            .expect("template-only plane delete");
        assert_eq!(del_tpl_only_res.status(), StatusCode::OK);
        let del_tpl_only_doc: Value = tokio::time::timeout(timeout, del_tpl_only_res.json())
            .await
            .expect("delete template-only json timeout")
            .expect("delete template-only json body");
        assert_eq!(
            del_tpl_only_doc,
            json!({
                "id": "dyn_tpl_only",
                "deleted": true,
                "templateDeleted": true,
                "endpointDeleted": false,
            })
        );
        assert!(h.ctx.bindings.template("dyn_tpl_only").is_none());

        let bad_ws_json_res = h
            .client
            .put(format!("{}/v1/workspaces", h.base_url))
            .header("x-api-key", "k-pw-edge")
            .header("content-type", "application/json")
            .timeout(timeout)
            .body("{not-json")
            .send()
            .await
            .expect("bad workspace json put");
        assert_eq!(bad_ws_json_res.status(), StatusCode::BAD_REQUEST);
        let bad_ws_json_doc: Value = tokio::time::timeout(timeout, bad_ws_json_res.json())
            .await
            .expect("bad workspace json timeout")
            .expect("bad workspace json body");
        assert_eq!(bad_ws_json_doc["error"], json!("invalid_json"));
        assert!(
            bad_ws_json_doc["message"]
                .as_str()
                .unwrap_or("")
                .starts_with("invalid JSON body:"),
            "unexpected bad workspace json message: {bad_ws_json_doc}"
        );

        let blank_ws_res = h
            .client
            .put(format!("{}/v1/workspaces", h.base_url))
            .header("x-api-key", "k-pw-edge")
            .timeout(timeout)
            .json(&json!({ "workspace": "   ", "plane": "ws_alpha" }))
            .send()
            .await
            .expect("blank workspace put");
        assert_eq!(blank_ws_res.status(), StatusCode::BAD_REQUEST);
        let blank_ws_doc: Value = tokio::time::timeout(timeout, blank_ws_res.json())
            .await
            .expect("blank workspace json timeout")
            .expect("blank workspace json body");
        assert_eq!(blank_ws_doc["error"], json!("invalid_workspace"));
        assert_eq!(
            blank_ws_doc["message"],
            json!("workspace must be a non-empty path without control characters")
        );
    }

    fn run_sqlite(db_path: &std::path::Path, sql: &str) {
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

    fn assert_no_legacy_json_files(state_dir: &std::path::Path) {
        for legacy in [
            "dynamic_endpoints.json",
            "session_events.json",
            "sessions.json",
        ] {
            assert!(
                !state_dir.join(legacy).exists(),
                "legacy file should not exist: {}",
                state_dir.join(legacy).display()
            );
        }
    }
}
