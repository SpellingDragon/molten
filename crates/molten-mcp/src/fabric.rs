//! Execution fabric registry: reverse plane-worker registration with long-poll
//! dispatch and forward standard HTTP MCP endpoint calls.

use std::collections::{HashMap, HashSet, VecDeque};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use molten_core::planes::{
    PlaneEndpointSpec, is_valid_plane_id, resolve_plane_endpoint_token, validate_plane_endpoints,
};
use molten_core::ssh_auth::{SshTokenManager, url_is_non_local, url_origin};
use molten_core::store::now_ms;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::{Notify, oneshot};

/// Default lease duration for registered plane workers.
pub const DEFAULT_WORKER_LEASE_MS: i64 = 60_000;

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
        let mut state = self.lock_state();
        state
            .endpoint_tools
            .retain(|plane_id, _| stored.contains_key(plane_id));
        state.ssh_managers.clear();
        state.endpoints = stored;
    }

    pub fn set_ssh_auth_defaults(&self, ssh_key_hint: Option<String>, cache_dir: Option<PathBuf>) {
        let mut state = self.lock_state();
        state.ssh_key_hint = ssh_key_hint
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        state.ssh_cache_dir = cache_dir;
        state.ssh_managers.clear();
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
        let mut state = self.lock_state();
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
        {
            let mut state = self.lock_state();
            if state.endpoints.contains_key(plane) {
                state
                    .endpoint_tools
                    .insert(plane.to_string(), tools.clone());
            }
        }
        Ok(tools)
    }

    pub async fn refresh_all_endpoints(&self) {
        let plane_ids: Vec<String> = {
            let state = self.lock_state();
            let mut ids: Vec<String> = state.endpoints.keys().cloned().collect();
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
                            tool_name: remote_tool_name,
                            arguments: arguments.take().unwrap_or(Value::Null),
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
                notify.notify_one();
                match tokio::time::timeout(timeout, receiver).await {
                    Ok(Ok(outcome)) => Some(outcome),
                    Ok(Err(_)) | Err(_) => {
                        self.cancel_inflight_call(&call_id);
                        Some(worker_call_failed_outcome(plane))
                    }
                }
            }
            DispatchPlan::Endpoint {
                call_id,
                endpoint,
                remote_tool_name,
            } => {
                let arguments = arguments.unwrap_or(Value::Null);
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
    let is_error = result
        .get("isError")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let content = match result.get("content").and_then(Value::as_array) {
        Some(items) if !items.is_empty() => items.clone(),
        _ => vec![json!({"type": "text", "text": result.to_string()})],
    };
    FabricToolOutcome { content, is_error }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::Router;
    use axum::routing::post;
    use tokio::net::TcpListener;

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
}
