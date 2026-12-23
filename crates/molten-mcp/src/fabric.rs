//! Execution fabric registry: reverse plane-worker registration with long-poll
//! dispatch and forward standard HTTP MCP endpoint calls.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use molten_core::planes::{
    PlaneEndpointSpec, is_valid_plane_id, resolve_plane_endpoint_token, validate_plane_endpoints,
};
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

#[derive(Default)]
struct FabricState {
    workers: HashMap<String, PlaneWorkerRegistration>,
    endpoints: HashMap<String, PlaneEndpointSpec>,
    endpoint_tools: HashMap<String, Vec<Value>>,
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
        state.endpoints = stored;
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

    pub async fn refresh_endpoint_tools(&self, plane_id: &str) -> Result<Vec<Value>, String> {
        let plane = plane_id.trim();
        let Some(endpoint) = self.endpoint(plane) else {
            return Err(format!(
                "no remote MCP endpoint configured for execution plane '{plane}'"
            ));
        };
        let token = resolve_plane_endpoint_token(&endpoint);
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
            .map_err(|err| format!("failed to build http client for plane '{plane}': {err}"))?;
        let payload = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/list",
            "params": {}
        });
        let mut request = client.post(&endpoint.mcp_url).json(&payload);
        if let Some(token) = token {
            request = request.bearer_auth(token);
        }
        let response = request
            .send()
            .await
            .map_err(|err| format!("execution plane '{plane}' tools/list request failed: {err}"))?;
        let status = response.status();
        let body_text = response.text().await.map_err(|err| {
            format!("execution plane '{plane}' tools/list response read failed: {err}")
        })?;
        if !status.is_success() {
            return Err(format!(
                "execution plane '{plane}' tools/list returned HTTP {}: {}",
                status.as_u16(),
                body_text.trim()
            ));
        }
        let response_json: Value = serde_json::from_str(&body_text).map_err(|err| {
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
        let mut arguments = Some(arguments);
        let plan = {
            let mut state = self.lock_state();
            let now = now_ms();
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
                    tool_name: tool_name.to_string(),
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
                DispatchPlan::Endpoint { call_id, endpoint }
            } else {
                DispatchPlan::None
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
            DispatchPlan::Endpoint { call_id, endpoint } => {
                let arguments = arguments.unwrap_or(Value::Null);
                Some(
                    call_endpoint_tool(&call_id, plane, &endpoint, tool_name, arguments, timeout)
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

async fn call_endpoint_tool(
    call_id: &str,
    plane_id: &str,
    endpoint: &PlaneEndpointSpec,
    tool_name: &str,
    arguments: Value,
    timeout: Duration,
) -> FabricToolOutcome {
    let token = resolve_plane_endpoint_token(endpoint);
    let client = match reqwest::Client::builder().timeout(timeout).build() {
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
    let mut request = client.post(&endpoint.mcp_url).json(&payload);
    if let Some(token) = token {
        request = request.bearer_auth(token);
    }
    let response = match request.send().await {
        Ok(response) => response,
        Err(err) => {
            return error_outcome(format!(
                "execution plane '{plane_id}' request failed: {err}"
            ));
        }
    };
    let status = response.status();
    let body_text = match response.text().await {
        Ok(text) => text,
        Err(err) => {
            return error_outcome(format!(
                "execution plane '{plane_id}' response read failed: {err}"
            ));
        }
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
    let response_json: Value = match serde_json::from_str(&body_text) {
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
