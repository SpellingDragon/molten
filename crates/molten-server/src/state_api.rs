//! Always-on global state, session, transcript, context-block, execution-plane, and
//! workspace-binding REST API (`GET /v1/state`, `/v1/sessions*`, `/v1/planes`, `/v1/workspaces`).

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::extract::{ConnectInfo, Path, Query, Request, State};
use axum::http::StatusCode;
use axum::middleware::{self, Next};
use axum::response::Response;
use axum::routing::get;
use molten_core::context_store::{ContextStore, utf8_safe_end};
use molten_core::planes::{
    ExecutionPlaneSpec, PlaneRouteSource, SessionPlaneBindings, is_valid_plane_id,
    normalize_workspace_path, resolve_target_plane,
};
use molten_core::session::{BranchBook, BranchRecord, SessionSelectorError};
use molten_core::ssh_auth::SshAuthVerifier;
use molten_mcp::fabric::ExecutionFabricRegistry;
use molten_mcp::pool::McpPoolManager;
use serde_json::{Map, Value, json};

use crate::auth::authorize_request;
use crate::control_mcp::{LiveSessionRuntimeInfo, SessionRuntimeInspector};

const MAX_STATE_API_BODY_BYTES: usize = 1024 * 1024;
const OPENING_SUMMARY_MAX_CHARS: usize = 120;
const DEFAULT_CONTEXT_LIMIT_BYTES: usize = 8192;
const MIN_CONTEXT_LIMIT_BYTES: usize = 32;
const MAX_CONTEXT_LIMIT_BYTES: usize = 65_536;
const MAX_BLOCK_ID_LEN: usize = 256;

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
    json!({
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
        "lastActiveAt": agg.last_active_at,
        "openingSummary": agg.opening_summary,
        "clientSessionFp": agg.client_session_fp,
    })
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

fn build_planes_list(ctx: &StateApiContext) -> Vec<Value> {
    struct PlaneRow {
        id: String,
        description: String,
        source: &'static str,
        workers: usize,
        param_keys: Vec<String>,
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
        });
        entry.workers += 1;
    }

    let (ws_map, _) = merged_workspaces(ctx);
    let default_plane = effective_default_plane(ctx);
    let mut extra_plane_ids: BTreeSet<String> = ws_map.values().cloned().collect();
    if let Some(dp) = default_plane {
        extra_plane_ids.insert(dp);
    }
    for (_, specs) in ctx.bindings.session_bindings() {
        for spec in specs {
            if !spec.id.trim().is_empty() {
                extra_plane_ids.insert(spec.id);
            }
        }
    }
    for pid in extra_plane_ids {
        if !rows.contains_key(&pid) && ctx.execution_fabric.endpoint(&pid).is_some() {
            rows.insert(
                pid.clone(),
                PlaneRow {
                    id: pid,
                    description: String::new(),
                    source: "fabric",
                    workers: 0,
                    param_keys: Vec::new(),
                },
            );
        }
    }

    rows.into_values()
        .map(|row| {
            let has_endpoint = ctx.execution_fabric.endpoint(&row.id).is_some();
            let connected = row.workers > 0 || has_endpoint;
            let mut seen_tools: HashSet<String> = HashSet::new();
            let mut tools: Vec<String> = Vec::new();
            for tool in ctx.execution_fabric.plane_tools(&row.id) {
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
            json!({
                "id": row.id,
                "description": row.description,
                "source": row.source,
                "connected": connected,
                "workers": row.workers,
                "hasEndpoint": has_endpoint,
                "paramKeys": row.param_keys,
                "tools": tools,
            })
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

fn resolve_selector(ctx: &StateApiContext, raw_selector: &str) -> Result<String, Response> {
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
            StatusCode::BAD_REQUEST,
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
                if let Some(best) = live.iter().max_by(|a, b| {
                    a.in_flight
                        .cmp(&b.in_flight)
                        .then_with(|| b.session_id.cmp(&a.session_id))
                }) {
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
                    StatusCode::BAD_REQUEST,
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

    if let Some(page) = ctx.book.read_spill_block_page(&block_id, offset, limit) {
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
    use crate::control_mcp::SessionActivationOutcome;

    struct TestInspector {
        live: Mutex<Vec<LiveSessionRuntimeInfo>>,
        activation_calls: Mutex<Vec<String>>,
        activation_error: Mutex<Option<String>>,
    }

    impl TestInspector {
        fn new(items: Vec<LiveSessionRuntimeInfo>) -> Self {
            Self {
                live: Mutex::new(items),
                activation_calls: Mutex::new(Vec::new()),
                activation_error: Mutex::new(None),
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
}
