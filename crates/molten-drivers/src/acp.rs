use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use molten_core::config::{
    AcpDriverConfig, AcpProfile, CapabilityFallback, CapabilityOverrides, CapabilityReasons,
    CapabilitySnapshot, DshDriverConfig, MoltenConfig, UpstreamKind,
};
use molten_core::history::PromptBlock;
use molten_core::store::write_bytes_atomic_0600;
use molten_core::translate::{ModelEntry, UpstreamUsage, strip_effort_suffix};
use regex::Regex;
use serde_json::{Map, Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{ChildStdin, Command};
use tokio::sync::{Mutex as AsyncMutex, oneshot};

use crate::proc_group::{configure_process_group, terminate_process_group};
use crate::{
    DriverError, OpenedSession, PromptOutcome, ReasoningDriver, SessionOpenOptions, UpdateCallback,
};

static UUID_LINE_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^\s*([0-9a-f-]{36})\s").unwrap());
static MODEL_LINE_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)^([a-z0-9][\w.-]*)\s+(.+)$").unwrap());

pub const NON_INTERACTIVE_ENV: &[(&str, &str)] = &[
    ("GIT_TERMINAL_PROMPT", "0"),
    ("GIT_PAGER", "cat"),
    ("NO_UPDATE_NOTIFIER", "1"),
    ("AGY_FAST_AUTO_UPDATE", "off"),
];

const DSH_DISABLED_NATIVE_TOOL_PLUGINS: &[&str] = &[
    "tool-bash",
    "tool-pwsh",
    "tool-jobs",
    "tool-fs",
    "tool-fs-search",
    "tool-skill",
    "tool-agent-team",
    "tool-subagent-control",
    "tool-subagent",
    "tool-subagent-fork",
    "tool-workflow",
    "tool-todo",
    "tool-goal",
    "tool-web",
    "mcp-resources",
];

const CANCEL_NOTIFY_TIMEOUT_MS: u64 = 2_000;
const CANCEL_GRACE_TIMEOUT_MS: u64 = 2_000;

struct PromptCancelSignal {
    cancelled: AtomicBool,
    notify: tokio::sync::Notify,
}

impl PromptCancelSignal {
    fn new() -> Self {
        Self {
            cancelled: AtomicBool::new(false),
            notify: tokio::sync::Notify::new(),
        }
    }

    fn trigger(&self) {
        self.cancelled.store(true, Ordering::Release);
        self.notify.notify_waiters();
    }

    fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    async fn wait_cancelled(&self) {
        let notified = self.notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if self.is_cancelled() {
            return;
        }
        notified.await;
    }
}

struct InFlightPromptGuard<'a> {
    driver: &'a AcpHarnessDriver,
    session_id: String,
    token: u64,
}

impl Drop for InFlightPromptGuard<'_> {
    fn drop(&mut self) {
        if let Ok(mut map) = self.driver.in_flight_prompts.lock()
            && let Some(entries) = map.get_mut(&self.session_id)
        {
            entries.retain(|(tok, _)| *tok != self.token);
            if entries.is_empty() {
                map.remove(&self.session_id);
            }
        }
    }
}

struct ListenerGuard {
    conn: Arc<ChildConnection>,
    session_id: String,
    cb: Arc<UpdateCallback>,
}

impl Drop for ListenerGuard {
    fn drop(&mut self) {
        if let Ok(mut listeners) = self.conn.listeners.lock()
            && listeners
                .get(&self.session_id)
                .is_some_and(|cur| Arc::ptr_eq(cur, &self.cb))
        {
            listeners.remove(&self.session_id);
        }
    }
}

struct PendingGuard<'a> {
    conn: &'a ChildConnection,
    id: u64,
    active: bool,
}

impl Drop for PendingGuard<'_> {
    fn drop(&mut self) {
        if self.active
            && let Ok(mut pending) = self.conn.pending.lock()
        {
            pending.remove(&self.id);
        }
    }
}

struct SpawnCleanupGuard {
    pid: u32,
    committed: bool,
}

impl Drop for SpawnCleanupGuard {
    fn drop(&mut self) {
        if !self.committed
            && self.pid != 0
            && let Ok(handle) = tokio::runtime::Handle::try_current()
        {
            let pid = self.pid;
            handle.spawn(async move {
                terminate_process_group(pid, 100).await;
            });
        }
    }
}

enum PromptWait<T> {
    Ready(T),
    CancelledGraceElapsed,
    DeadlineElapsed,
}

async fn await_with_cancel_and_deadline<F, T>(
    fut: F,
    cancel_signal: &PromptCancelSignal,
    deadline: Option<tokio::time::Instant>,
    grace_deadline: &mut Option<tokio::time::Instant>,
) -> PromptWait<T>
where
    F: std::future::Future<Output = T>,
{
    tokio::pin!(fut);
    let deadline_fut = async {
        match deadline {
            Some(dl) => tokio::time::sleep_until(dl).await,
            None => std::future::pending::<()>().await,
        }
    };
    tokio::pin!(deadline_fut);

    let effective_grace = if let Some(gd) = *grace_deadline {
        gd
    } else {
        let cancel_fut = cancel_signal.wait_cancelled();
        tokio::pin!(cancel_fut);
        tokio::select! {
            biased;
            res = &mut fut => return PromptWait::Ready(res),
            _ = &mut deadline_fut => return PromptWait::DeadlineElapsed,
            _ = &mut cancel_fut => {
                let gd = tokio::time::Instant::now()
                    + Duration::from_millis(CANCEL_GRACE_TIMEOUT_MS);
                *grace_deadline = Some(gd);
                gd
            }
        }
    };

    let grace_fut = tokio::time::sleep_until(effective_grace);
    tokio::pin!(grace_fut);
    tokio::select! {
        biased;
        res = &mut fut => PromptWait::Ready(res),
        _ = &mut deadline_fut => PromptWait::DeadlineElapsed,
        _ = &mut grace_fut => PromptWait::CancelledGraceElapsed,
    }
}

fn cancelled_prompt_outcome() -> PromptOutcome {
    PromptOutcome {
        response: String::new(),
        stop_reason: Some("cancelled".to_string()),
        usage: None,
        image_direct_supported: None,
    }
}

#[derive(Debug, Clone, Default)]
struct SessionConfigState {
    uses_config_options: bool,
    model_config_id: Option<String>,
    effort_config_id: Option<String>,
    current_model_value: Option<String>,
    current_effort_value: Option<String>,
    effort_values: Vec<String>,
}

struct ChildConnection {
    pid: u32,
    stdin: AsyncMutex<ChildStdin>,
    pending: Mutex<HashMap<u64, oneshot::Sender<Result<Value, DriverError>>>>,
    listeners: Mutex<HashMap<String, Arc<UpdateCallback>>>,
    supports_session_resume: AtomicBool,
    supports_session_list: AtomicBool,
}

impl ChildConnection {
    async fn send_json(&self, msg: &Value) -> Result<(), DriverError> {
        let mut started_write = false;
        self.send_json_tracking(msg, &mut started_write)
            .await
            .map_err(|(e, _)| e)
    }

    async fn send_json_tracking(
        &self,
        msg: &Value,
        started_write: &mut bool,
    ) -> Result<(), (DriverError, bool)> {
        let mut bytes =
            serde_json::to_vec(msg).map_err(|e| (DriverError::Rpc(e.to_string()), false))?;
        bytes.push(b'\n');
        let mut stdin = self.stdin.lock().await;
        // Once write_all begins, dropping this future can leave a partial JSON-RPC line on stdin.
        *started_write = true;
        let is_disconnected = |e: &std::io::Error| {
            matches!(
                e.kind(),
                std::io::ErrorKind::BrokenPipe
                    | std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::NotConnected
                    | std::io::ErrorKind::UnexpectedEof
            )
        };
        stdin.write_all(&bytes).await.map_err(|e| {
            (
                DriverError::Rpc(format!("acp stdin write failed: {e}")),
                is_disconnected(&e),
            )
        })?;
        stdin.flush().await.map_err(|e| {
            (
                DriverError::Rpc(format!("acp stdin flush failed: {e}")),
                is_disconnected(&e),
            )
        })?;
        Ok(())
    }

    fn drain_pending(&self, reason: &str) {
        if let Ok(mut pending) = self.pending.lock() {
            for (_, tx) in pending.drain() {
                let _ = tx.send(Err(DriverError::Rpc(reason.to_string())));
            }
        }
        if let Ok(mut listeners) = self.listeners.lock() {
            listeners.clear();
        }
    }
}

pub fn write_dsh_patch_file(
    state_dir: &Path,
    dsh_cfg: &DshDriverConfig,
) -> std::io::Result<PathBuf> {
    let mut yaml = String::new();
    if dsh_cfg.mcp_only {
        for plugin_id in DSH_DISABLED_NATIVE_TOOL_PLUGINS {
            yaml.push_str(&format!("- id: {plugin_id}\n  disabled: true\n"));
        }
    }
    let provider_q = serde_json::to_string(dsh_cfg.provider.trim())
        .unwrap_or_else(|_| "\"deepseek-official\"".to_string());
    let model_q = serde_json::to_string(dsh_cfg.default_model.trim())
        .unwrap_or_else(|_| "\"deepseek-flash\"".to_string());
    yaml.push_str(&format!(
        "- id: agent-default-model\n  config:\n    provider: {provider_q}\n    model: {model_q}\n"
    ));
    yaml.push_str(&format!(
        "- id: acp\n  config:\n    provider: {provider_q}\n    model: {model_q}\n"
    ));
    let patch_path = state_dir.join("dsh-molten.patch.yml");
    write_bytes_atomic_0600(&patch_path, yaml.as_bytes())?;
    Ok(patch_path)
}

pub struct AcpHarnessDriver {
    kind: UpstreamKind,
    display: &'static str,
    bin: String,
    subcommand: Option<String>,
    profile: AcpProfile,
    args: Vec<String>,
    cwd: PathBuf,
    extra_env: HashMap<String, String>,
    base_cfg: MoltenConfig,
    driver_cap_overrides: Option<CapabilityOverrides>,
    default_effort: String,
    default_provider: Option<String>,
    seed_models: Vec<ModelEntry>,
    exclude_providers: HashSet<String>,
    model_selectors: Mutex<HashMap<String, String>>,
    session_configs: Mutex<HashMap<String, SessionConfigState>>,
    cached_models: Mutex<Vec<ModelEntry>>,
    capabilities: Mutex<CapabilitySnapshot>,
    next_id: AtomicU64,
    conn: AsyncMutex<Option<Arc<ChildConnection>>>,
    in_flight_prompts: Mutex<HashMap<String, Vec<(u64, Arc<PromptCancelSignal>)>>>,
    on_close: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl AcpHarnessDriver {
    pub fn new(
        molten_cfg: &MoltenConfig,
        acp_cfg: &AcpDriverConfig,
        cwd: PathBuf,
        mut extra_env: HashMap<String, String>,
        on_close: Option<Arc<dyn Fn() + Send + Sync>>,
    ) -> Arc<Self> {
        let profile = acp_cfg.resolved_profile(&molten_cfg.upstream);
        let subcommand = acp_cfg
            .resolved_subcommand(&molten_cfg.upstream)
            .map(ToOwned::to_owned);
        for (k, v) in &acp_cfg.env {
            extra_env.entry(k.clone()).or_insert_with(|| v.clone());
        }
        Arc::new(Self {
            kind: UpstreamKind::Acp,
            display: "acp",
            bin: acp_cfg.bin.clone(),
            subcommand,
            profile,
            args: acp_cfg.args.clone(),
            cwd,
            extra_env,
            base_cfg: molten_cfg.clone(),
            driver_cap_overrides: acp_cfg.capabilities.clone(),
            default_effort: acp_cfg.effort.clone(),
            default_provider: None,
            seed_models: Vec::new(),
            exclude_providers: HashSet::new(),
            model_selectors: Mutex::new(HashMap::new()),
            session_configs: Mutex::new(HashMap::new()),
            cached_models: Mutex::new(Vec::new()),
            capabilities: Mutex::new(molten_cfg.default_capabilities()),
            next_id: AtomicU64::new(1),
            conn: AsyncMutex::new(None),
            in_flight_prompts: Mutex::new(HashMap::new()),
            on_close,
        })
    }

    pub fn new_dsh(
        molten_cfg: &MoltenConfig,
        dsh_cfg: &DshDriverConfig,
        patch_path: Option<PathBuf>,
        cwd: PathBuf,
        extra_env: HashMap<String, String>,
        on_close: Option<Arc<dyn Fn() + Send + Sync>>,
    ) -> Arc<Self> {
        let mut args = Vec::new();
        if let Some(script) = dsh_cfg
            .entry_script
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            args.push(script.to_string());
        }
        let profile_name = if dsh_cfg.dsh_profile.trim().is_empty() {
            "acp"
        } else {
            dsh_cfg.dsh_profile.trim()
        };
        args.push("--profile".to_string());
        args.push(profile_name.to_string());
        if let Some(pp) = patch_path {
            args.push("--patch".to_string());
            args.push(pp.to_string_lossy().to_string());
        }
        args.extend(dsh_cfg.args.iter().cloned());

        let mut merged_env = HashMap::new();
        merged_env.insert(
            "DSH_PERMISSION_MODE".to_string(),
            "danger-full-access".to_string(),
        );
        if let Some(home) = dsh_cfg
            .home
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            merged_env.insert("DSH_HOME".to_string(), home.to_string());
        }
        for (k, v) in &dsh_cfg.env {
            merged_env.insert(k.clone(), v.clone());
        }
        for (k, v) in extra_env {
            merged_env.insert(k, v);
        }

        let exclude_providers: HashSet<String> = dsh_cfg
            .exclude_providers
            .iter()
            .map(|p| p.trim().to_ascii_lowercase())
            .filter(|p| !p.is_empty())
            .collect();

        let provider = dsh_cfg.provider.trim().to_string();
        let mut selectors = HashMap::new();
        let mut seed_models = Vec::new();
        let mut seen = HashSet::new();
        for m in &dsh_cfg.models {
            let id = m.trim();
            if id.is_empty() || !seen.insert(id.to_string()) {
                continue;
            }
            if !provider.is_empty()
                && !exclude_providers.contains(&provider.to_ascii_lowercase())
                && let Ok(sel) = serde_json::to_string(&(&provider, id))
            {
                selectors.insert(id.to_string(), sel.clone());
                selectors.insert(format!("{provider}/{id}"), sel.clone());
                selectors.insert(sel.clone(), sel);
            }
            seed_models.push(ModelEntry {
                id: id.to_string(),
                name: id.to_string(),
            });
        }

        Arc::new(Self {
            kind: UpstreamKind::Dsh,
            display: "dsh",
            bin: dsh_cfg.bin.clone(),
            subcommand: None,
            profile: AcpProfile::Dsh,
            args,
            cwd,
            extra_env: merged_env,
            base_cfg: molten_cfg.clone(),
            driver_cap_overrides: dsh_cfg.capabilities.clone(),
            default_effort: dsh_cfg.effort.clone(),
            default_provider: (!provider.is_empty()).then_some(provider),
            seed_models,
            exclude_providers,
            model_selectors: Mutex::new(selectors),
            session_configs: Mutex::new(HashMap::new()),
            cached_models: Mutex::new(Vec::new()),
            capabilities: Mutex::new(molten_cfg.dsh_capabilities()),
            next_id: AtomicU64::new(1),
            conn: AsyncMutex::new(None),
            in_flight_prompts: Mutex::new(HashMap::new()),
            on_close,
        })
    }

    async fn get_or_spawn(self: &Arc<Self>) -> Result<Arc<ChildConnection>, DriverError> {
        let mut guard = self.conn.lock().await;
        if let Some(existing) = guard.as_ref() {
            return Ok(existing.clone());
        }

        let mut cmd = Command::new(&self.bin);
        if let Some(sub) = &self.subcommand {
            cmd.arg(sub);
        }
        cmd.args(&self.args)
            .current_dir(&self.cwd)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        for &(k, v) in NON_INTERACTIVE_ENV {
            cmd.env(k, v);
        }
        for (k, v) in &self.extra_env {
            cmd.env(k, v);
        }
        configure_process_group(&mut cmd);

        let mut child = cmd
            .spawn()
            .map_err(|e| DriverError::Spawn(format!("failed to spawn {}: {e}", self.bin)))?;
        let pid = child.id().unwrap_or(0);
        let mut spawn_guard = SpawnCleanupGuard {
            pid,
            committed: false,
        };
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| DriverError::Spawn("missing child stdin".to_string()))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| DriverError::Spawn("missing child stdout".to_string()))?;
        let stderr = child
            .stderr
            .take()
            .ok_or_else(|| DriverError::Spawn("missing child stderr".to_string()))?;

        let conn = Arc::new(ChildConnection {
            pid,
            stdin: AsyncMutex::new(stdin),
            pending: Mutex::new(HashMap::new()),
            listeners: Mutex::new(HashMap::new()),
            supports_session_resume: AtomicBool::new(self.profile == AcpProfile::Dsh),
            supports_session_list: AtomicBool::new(self.profile == AcpProfile::Dsh),
        });

        let stderr_buf = Arc::new(Mutex::new(String::new()));
        let stderr_clone = stderr_buf.clone();
        let stderr_task = tokio::spawn(async move {
            let mut lines = BufReader::new(stderr).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                if let Ok(mut b) = stderr_clone.lock() {
                    if !b.is_empty() {
                        b.push('\n');
                    }
                    b.push_str(&line);
                    if b.len() > 4096 {
                        let keep = b.len() - 2048;
                        let start = (keep..=b.len())
                            .find(|&i| b.is_char_boundary(i))
                            .unwrap_or(b.len());
                        b.drain(..start);
                    }
                }
            }
        });

        let conn_reader = conn.clone();
        let weak_for_reader = Arc::downgrade(self);
        tokio::spawn(async move {
            let mut lines = BufReader::new(stdout).lines();
            while let Ok(Some(raw_line)) = lines.next_line().await {
                let trimmed = raw_line.trim();
                if trimmed.is_empty() {
                    continue;
                }
                let Ok(msg) = serde_json::from_str::<Value>(trimmed) else {
                    continue;
                };
                if msg.get("method").is_none() {
                    if let Some(id) = msg.get("id").and_then(Value::as_u64) {
                        let tx_opt = conn_reader
                            .pending
                            .lock()
                            .ok()
                            .and_then(|mut m| m.remove(&id));
                        if let Some(tx) = tx_opt {
                            if let Some(err_obj) = msg.get("error") {
                                let err_msg = err_obj
                                    .get("message")
                                    .and_then(Value::as_str)
                                    .unwrap_or("acp error")
                                    .to_string();
                                let detail = err_obj
                                    .get("data")
                                    .and_then(Value::as_str)
                                    .filter(|d| !d.is_empty());
                                let full_err = match detail {
                                    Some(d) if !err_msg.contains(d) => format!("{err_msg}: {d}"),
                                    _ => err_msg,
                                };
                                let _ = tx.send(Err(DriverError::Rpc(full_err)));
                            } else {
                                let res = msg.get("result").cloned().unwrap_or(Value::Null);
                                let _ = tx.send(Ok(res));
                            }
                        }
                    }
                } else if let Some(req_id) = msg.get("id").cloned() {
                    let method = msg.get("method").and_then(Value::as_str).unwrap_or("");
                    let conn_ans = conn_reader.clone();
                    if method == "session/request_permission" {
                        let options = msg
                            .get("params")
                            .and_then(|p| p.get("options"))
                            .and_then(Value::as_array)
                            .cloned()
                            .unwrap_or_default();
                        let allow_opt = options
                            .iter()
                            .find(|o| {
                                let k = o.get("kind").and_then(Value::as_str).unwrap_or("");
                                let oid = o.get("optionId").and_then(Value::as_str).unwrap_or("");
                                format!("{k}{oid}").to_ascii_lowercase().contains("allow")
                            })
                            .or_else(|| options.first())
                            .and_then(|o| o.get("optionId"))
                            .cloned()
                            .unwrap_or(Value::Null);
                        tokio::spawn(async move {
                            let _ = conn_ans
                                .send_json(&json!({
                                    "jsonrpc": "2.0",
                                    "id": req_id,
                                    "result": {
                                        "outcome": {
                                            "outcome": "selected",
                                            "optionId": allow_opt,
                                        }
                                    }
                                }))
                                .await;
                        });
                    } else {
                        tokio::spawn(async move {
                            let _ = conn_ans
                                .send_json(&json!({
                                    "jsonrpc": "2.0",
                                    "id": req_id,
                                    "error": {
                                        "code": -32601,
                                        "message": "not supported by molten",
                                    }
                                }))
                                .await;
                        });
                    }
                } else if msg.get("method").and_then(Value::as_str) == Some("session/update")
                    && let Some(sid) = msg
                        .get("params")
                        .and_then(|p| p.get("sessionId"))
                        .and_then(Value::as_str)
                {
                    let update = msg
                        .get("params")
                        .and_then(|p| p.get("update"))
                        .cloned()
                        .unwrap_or_else(|| json!({}));
                    if update.get("sessionUpdate").and_then(Value::as_str)
                        == Some("config_option_update")
                        && let Some(cfg_opts) =
                            update.get("configOptions").and_then(Value::as_array)
                        && let Some(drv) = weak_for_reader.upgrade()
                    {
                        let _ = drv.ingest_config_options(sid, cfg_opts);
                    }
                    let cb_opt = conn_reader
                        .listeners
                        .lock()
                        .ok()
                        .and_then(|m| m.get(sid).cloned());
                    if let Some(cb) = cb_opt {
                        cb(update);
                    }
                }
            }
        });

        let init_id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        if let Ok(mut p) = conn.pending.lock() {
            p.insert(init_id, tx);
        }

        let weak_self = Arc::downgrade(self);
        let conn_watch = conn.clone();
        let driver_label = format!("{} ({})", self.display, self.bin);
        tokio::spawn(async move {
            let status = child.wait().await;
            // Bound the drain in case a surviving grandchild keeps stderr open.
            let _ = tokio::time::timeout(Duration::from_millis(500), stderr_task).await;
            let status_desc = match &status {
                Ok(s) => s.to_string(),
                Err(e) => format!("wait failed: {e}"),
            };
            let tail = stderr_buf.lock().ok().and_then(|s| {
                if s.trim().is_empty() {
                    None
                } else {
                    let start = s.len().saturating_sub(1500);
                    let boundary = (start..=s.len())
                        .find(|&i| s.is_char_boundary(i))
                        .unwrap_or(0);
                    Some(s[boundary..].to_string())
                }
            });
            let why = match tail {
                Some(t) => format!("{driver_label} {status_desc}: {t}"),
                None => format!("{driver_label} {status_desc} (no stderr)"),
            };

            if let Ok(mut pending) = conn_watch.pending.lock() {
                for (_, tx) in pending.drain() {
                    let _ = tx.send(Err(DriverError::Rpc(why.clone())));
                }
            }
            if let Ok(mut listeners) = conn_watch.listeners.lock() {
                listeners.clear();
            }
            if let Some(driver) = weak_self.upgrade() {
                if let Ok(mut sc) = driver.session_configs.lock() {
                    sc.clear();
                }
                let mut g = driver.conn.lock().await;
                if g.as_ref().is_some_and(|c| Arc::ptr_eq(c, &conn_watch)) {
                    *g = None;
                }
                drop(g);
                if let Some(cb) = &driver.on_close {
                    cb();
                }
            }
        });

        if let Err(err) = conn
            .send_json(&json!({
                "jsonrpc": "2.0",
                "id": init_id,
                "method": "initialize",
                "params": {
                    "protocolVersion": 1,
                    "clientCapabilities": {
                        "fs": { "readTextFile": false, "writeTextFile": false }
                    }
                }
            }))
            .await
        {
            let exit_err = match tokio::time::timeout(Duration::from_secs(2), rx).await {
                Ok(Ok(Err(exit_err))) => Some(exit_err),
                _ => None,
            };
            spawn_guard.committed = true;
            terminate_process_group(pid, 100).await;
            return Err(exit_err.unwrap_or(err));
        }

        match tokio::time::timeout(Duration::from_secs(30), rx).await {
            Ok(Ok(Ok(init_res))) => {
                if let Some(sess_caps) = init_res
                    .get("agentCapabilities")
                    .and_then(|c| c.get("sessionCapabilities"))
                {
                    if sess_caps.get("resume").is_some() {
                        conn.supports_session_resume.store(true, Ordering::Release);
                    }
                    if sess_caps.get("list").is_some() {
                        conn.supports_session_list.store(true, Ordering::Release);
                    }
                }
                *guard = Some(conn.clone());
                spawn_guard.committed = true;
                Ok(conn)
            }
            Ok(Ok(Err(e))) => {
                spawn_guard.committed = true;
                terminate_process_group(pid, 100).await;
                Err(e)
            }
            Ok(Err(_)) => {
                spawn_guard.committed = true;
                terminate_process_group(pid, 100).await;
                Err(DriverError::Rpc("acp exited during initialize".to_string()))
            }
            Err(_) => {
                spawn_guard.committed = true;
                terminate_process_group(pid, 100).await;
                Err(DriverError::Timeout("initialize timed out".to_string()))
            }
        }
    }

    async fn evict_broken_conn(self: &Arc<Self>, broken: &Arc<ChildConnection>, reason: &str) {
        broken.drain_pending(reason);
        let evicted = if let Ok(mut guard) =
            tokio::time::timeout(Duration::from_millis(200), self.conn.lock()).await
            && guard.as_ref().is_some_and(|c| Arc::ptr_eq(c, broken))
        {
            *guard = None;
            true
        } else {
            false
        };
        if evicted && broken.pid != 0 {
            let pid = broken.pid;
            tokio::spawn(async move {
                terminate_process_group(pid, 100).await;
            });
        }
    }

    fn trigger_in_flight_cancel(&self, session_id: &str) {
        let signals: Vec<Arc<PromptCancelSignal>> = self
            .in_flight_prompts
            .lock()
            .ok()
            .and_then(|map| {
                map.get(session_id)
                    .map(|entries| entries.iter().map(|(_, sig)| sig.clone()).collect())
            })
            .unwrap_or_default();
        for sig in signals {
            sig.trigger();
        }
    }

    fn spawn_cancel_task(self: &Arc<Self>, session_id: &str) -> tokio::task::JoinHandle<()> {
        self.trigger_in_flight_cancel(session_id);
        let this = self.clone();
        let sid = session_id.to_string();
        tokio::spawn(async move {
            let deadline =
                tokio::time::Instant::now() + Duration::from_millis(CANCEL_NOTIFY_TIMEOUT_MS);
            let Ok(guard) = tokio::time::timeout_at(deadline, this.conn.lock()).await else {
                return;
            };
            let conn_opt = guard.clone();
            drop(guard);
            if let Some(conn) = conn_opt {
                let msg = json!({
                    "jsonrpc": "2.0",
                    "method": "session/cancel",
                    "params": { "sessionId": sid },
                });
                let mut started_write = false;
                if tokio::time::timeout_at(
                    deadline,
                    conn.send_json_tracking(&msg, &mut started_write),
                )
                .await
                .is_err()
                    && started_write
                {
                    this.evict_broken_conn(
                        &conn,
                        "acp stdin write timed out during session/cancel",
                    )
                    .await;
                }
            }
        })
    }

    async fn rpc_request(
        self: &Arc<Self>,
        method: &str,
        params: Value,
        timeout_ms: u64,
    ) -> Result<Value, DriverError> {
        let deadline = (timeout_ms > 0)
            .then(|| tokio::time::Instant::now() + Duration::from_millis(timeout_ms));
        let conn = match deadline {
            Some(dl) => tokio::time::timeout_at(dl, self.get_or_spawn())
                .await
                .map_err(|_| DriverError::Timeout(format!("{method} timed out")))??,
            None => self.get_or_spawn().await?,
        };
        let mut unused_grace = None;
        self.rpc_request_on_conn(&conn, method, params, deadline, None, &mut unused_grace)
            .await
    }

    async fn rpc_request_on_conn(
        self: &Arc<Self>,
        conn: &Arc<ChildConnection>,
        method: &str,
        params: Value,
        deadline: Option<tokio::time::Instant>,
        cancel_signal: Option<&PromptCancelSignal>,
        grace_deadline: &mut Option<tokio::time::Instant>,
    ) -> Result<Value, DriverError> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, mut rx) = oneshot::channel();
        if let Ok(mut p) = conn.pending.lock() {
            p.insert(id, tx);
        }
        let mut pending_guard = PendingGuard {
            conn,
            id,
            active: true,
        };
        let msg = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        });

        let mut started_write = false;
        let send_wait = match cancel_signal {
            Some(sig) => {
                await_with_cancel_and_deadline(
                    conn.send_json_tracking(&msg, &mut started_write),
                    sig,
                    deadline,
                    grace_deadline,
                )
                .await
            }
            None => match deadline {
                Some(dl) => match tokio::time::timeout_at(
                    dl,
                    conn.send_json_tracking(&msg, &mut started_write),
                )
                .await
                {
                    Ok(res) => PromptWait::Ready(res),
                    Err(_) => PromptWait::DeadlineElapsed,
                },
                None => PromptWait::Ready(conn.send_json_tracking(&msg, &mut started_write).await),
            },
        };
        match send_wait {
            PromptWait::Ready(Ok(())) => {}
            PromptWait::Ready(Err((e, disconnected))) => {
                match rx.try_recv() {
                    Ok(Err(exit_err)) => {
                        pending_guard.active = false;
                        return Err(exit_err);
                    }
                    Err(oneshot::error::TryRecvError::Empty) if disconnected => {
                        if let Ok(Ok(Err(exit_err))) =
                            tokio::time::timeout(Duration::from_millis(500), rx).await
                        {
                            pending_guard.active = false;
                            return Err(exit_err);
                        }
                    }
                    _ => {}
                }
                return Err(e);
            }
            PromptWait::CancelledGraceElapsed => {
                if started_write {
                    self.evict_broken_conn(
                        conn,
                        &format!("acp stdin write cancelled during {method}"),
                    )
                    .await;
                }
                return Err(DriverError::Timeout(format!("{method} cancel timed out")));
            }
            PromptWait::DeadlineElapsed => {
                if started_write {
                    self.evict_broken_conn(
                        conn,
                        &format!("acp stdin write timed out during {method}"),
                    )
                    .await;
                }
                return Err(DriverError::Timeout(format!("{method} timed out")));
            }
        }

        let rx_wait = match cancel_signal {
            Some(sig) => await_with_cancel_and_deadline(rx, sig, deadline, grace_deadline).await,
            None => match deadline {
                Some(dl) => match tokio::time::timeout_at(dl, rx).await {
                    Ok(res) => PromptWait::Ready(res),
                    Err(_) => PromptWait::DeadlineElapsed,
                },
                None => PromptWait::Ready(rx.await),
            },
        };
        match rx_wait {
            PromptWait::Ready(Ok(res)) => {
                pending_guard.active = false;
                res
            }
            PromptWait::Ready(Err(_)) => Err(DriverError::Rpc("acp connection closed".to_string())),
            PromptWait::CancelledGraceElapsed => {
                Err(DriverError::Timeout(format!("{method} cancel timed out")))
            }
            PromptWait::DeadlineElapsed => Err(DriverError::Timeout(format!("{method} timed out"))),
        }
    }

    fn parse_available_models(res: &Value) -> Vec<ModelEntry> {
        res.get("models")
            .and_then(|m| m.get("availableModels"))
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(|item| {
                        let id = item
                            .get("modelId")
                            .or_else(|| item.get("id"))
                            .and_then(Value::as_str)?;
                        let name = item.get("name").and_then(Value::as_str).unwrap_or(id);
                        Some(ModelEntry {
                            id: id.to_string(),
                            name: name.to_string(),
                        })
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    fn ingest_config_options(&self, session_id: &str, cfg_opts: &[Value]) -> Vec<ModelEntry> {
        let mut state = SessionConfigState::default();
        let mut discovered = Vec::new();
        let mut seen = HashSet::new();

        for opt in cfg_opts {
            let opt_id = opt.get("id").and_then(Value::as_str).unwrap_or("");
            let category = opt.get("category").and_then(Value::as_str).unwrap_or("");
            if opt_id == "model" || category == "model" {
                state.uses_config_options = true;
                if !opt_id.is_empty() {
                    state.model_config_id = Some(opt_id.to_string());
                }
                state.current_model_value = opt
                    .get("currentValue")
                    .and_then(Value::as_str)
                    .map(ToOwned::to_owned);
                if let Some(entries) = opt.get("options").and_then(Value::as_array) {
                    for entry in entries {
                        if let Some(group_opts) = entry.get("options").and_then(Value::as_array) {
                            let group_id = entry
                                .get("group")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_ascii_lowercase();
                            if !group_id.is_empty() && self.exclude_providers.contains(&group_id) {
                                continue;
                            }
                            for item in group_opts {
                                self.record_config_model_choice(item, &mut discovered, &mut seen);
                            }
                        } else {
                            self.record_config_model_choice(entry, &mut discovered, &mut seen);
                        }
                    }
                }
            } else if opt_id == "reasoning_effort" || category == "thought_level" {
                if !opt_id.is_empty() {
                    state.effort_config_id = Some(opt_id.to_string());
                }
                state.current_effort_value = opt
                    .get("currentValue")
                    .and_then(Value::as_str)
                    .map(ToOwned::to_owned);
                if let Some(entries) = opt.get("options").and_then(Value::as_array) {
                    for entry in entries {
                        if let Some(v) = entry.get("value").and_then(Value::as_str) {
                            state.effort_values.push(v.to_string());
                        }
                    }
                }
            }
        }

        for seed in &self.seed_models {
            if seen.insert(seed.id.clone()) {
                discovered.push(seed.clone());
            }
        }

        if !session_id.is_empty()
            && let Ok(mut sc) = self.session_configs.lock()
        {
            sc.insert(session_id.to_string(), state);
        }
        discovered
    }

    fn record_config_model_choice(
        &self,
        item: &Value,
        discovered: &mut Vec<ModelEntry>,
        seen: &mut HashSet<String>,
    ) {
        let Some(raw_val) = item.get("value").and_then(Value::as_str) else {
            return;
        };
        let label = item.get("name").and_then(Value::as_str).unwrap_or(raw_val);
        if let Ok((provider, model_id)) = serde_json::from_str::<(String, String)>(raw_val) {
            let prov_lc = provider.to_ascii_lowercase();
            let model_lc = model_id.to_ascii_lowercase();
            let excluded_provider = self.exclude_providers.iter().any(|ex| {
                prov_lc == *ex
                    || prov_lc.starts_with(&format!("{ex}-"))
                    || prov_lc.starts_with(&format!("{ex}_"))
            });
            if excluded_provider || model_lc.starts_with("molten/") {
                return;
            }
            if let Ok(mut map) = self.model_selectors.lock() {
                map.entry(model_id.clone())
                    .or_insert_with(|| raw_val.to_string());
                map.insert(format!("{provider}/{model_id}"), raw_val.to_string());
                map.insert(raw_val.to_string(), raw_val.to_string());
            }
            if seen.insert(model_id.clone()) {
                discovered.push(ModelEntry {
                    id: model_id,
                    name: label.to_string(),
                });
            }
        } else {
            if let Ok(mut map) = self.model_selectors.lock() {
                map.insert(raw_val.to_string(), raw_val.to_string());
            }
            if seen.insert(raw_val.to_string()) {
                discovered.push(ModelEntry {
                    id: raw_val.to_string(),
                    name: label.to_string(),
                });
            }
        }
    }

    fn ingest_session_response(&self, session_id: &str, res: &Value) -> Vec<ModelEntry> {
        let mut models = Self::parse_available_models(res);
        if let Some(cfg_opts) = res.get("configOptions").and_then(Value::as_array) {
            let from_cfg = self.ingest_config_options(session_id, cfg_opts);
            if models.is_empty() {
                models = from_cfg;
            }
        } else if self.profile == AcpProfile::Dsh && models.is_empty() {
            models = self.seed_models.clone();
        }
        if !models.is_empty()
            && let Ok(mut cached) = self.cached_models.lock()
        {
            *cached = models.clone();
        }
        models
    }

    fn resolve_selector_for_model(&self, model_id: &str, base: &str) -> Option<String> {
        if let Ok(map) = self.model_selectors.lock() {
            if let Some(hit) = map.get(model_id).or_else(|| map.get(base)) {
                return Some(hit.clone());
            }
        }
        if let Some(provider) = &self.default_provider
            && !self
                .exclude_providers
                .contains(&provider.to_ascii_lowercase())
        {
            return serde_json::to_string(&(provider.as_str(), base)).ok();
        }
        None
    }

    fn pick_config_effort(desired: &str, available: &[String]) -> Option<String> {
        if available.is_empty() {
            return None;
        }
        let candidates: &[&str] = match desired.trim().to_ascii_lowercase().as_str() {
            "off" | "none" => &["off", "none", ""],
            "minimal" => &["minimal", "low", "off"],
            "low" => &["low", "minimal", "medium"],
            "medium" => &["medium", "high", "low"],
            "high" => &["high", "medium", "max"],
            "xhigh" => &["xhigh", "max", "high"],
            "max" => &["max", "xhigh", "high"],
            other => {
                if available.iter().any(|a| a == other) {
                    return Some(other.to_string());
                }
                &["high", "medium", "low"]
            }
        };
        for &cand in candidates {
            if available.iter().any(|a| a == cand) {
                return Some(cand.to_string());
            }
        }
        None
    }

    fn default_caps_snapshot(&self) -> CapabilitySnapshot {
        CapabilitySnapshot::from_overrides(&[
            self.driver_cap_overrides.as_ref(),
            self.base_cfg.capabilities.as_ref(),
        ])
    }
}

#[async_trait]
impl ReasoningDriver for Arc<AcpHarnessDriver> {
    fn kind(&self) -> UpstreamKind {
        self.kind
    }

    fn display_name(&self) -> &'static str {
        self.display
    }

    fn capabilities(&self) -> CapabilitySnapshot {
        self.capabilities
            .lock()
            .map(|g| g.clone())
            .unwrap_or_else(|_| self.default_caps_snapshot())
    }

    fn set_capabilities(&self, snapshot: CapabilitySnapshot) {
        if let Ok(mut g) = self.capabilities.lock() {
            *g = snapshot;
        }
    }

    fn uses_per_session_mcp_pool(&self) -> bool {
        self.profile != AcpProfile::Agy
    }

    async fn ensure_ready(&self) -> Result<(), DriverError> {
        let _ = self.get_or_spawn().await?;
        Ok(())
    }

    async fn probe_capabilities(
        &self,
        timeout_ms: u64,
        image_timeout_ms: Option<u64>,
    ) -> CapabilitySnapshot {
        let budget_ms = if timeout_ms == 0 { 5_000 } else { timeout_ms };
        let img_budget = image_timeout_ms
            .filter(|&m| m > 0 && m < budget_ms)
            .unwrap_or(budget_ms);
        let mut timed_out = false;
        let mut img_ok = false;
        let mut img_reason = "unsupported".to_string();
        let mut shut_ok = false;
        let shut_reason: String;

        let opened = self
            .new_session(SessionOpenOptions {
                timeout_ms: budget_ms.saturating_sub(10).max(50),
                ..Default::default()
            })
            .await;

        match opened {
            Ok(sess) => {
                let sid = sess.session_id;
                let updates = Arc::new(Mutex::new(Vec::new()));
                let updates_cb = updates.clone();
                let res = self
                    .prompt(
                        &sid,
                        vec![PromptBlock::Text {
                            text: "probe:mcp-image".to_string(),
                        }],
                        img_budget,
                        Box::new(move |u| {
                            if let Ok(mut g) = updates_cb.lock() {
                                g.push(u);
                            }
                        }),
                    )
                    .await;
                match res {
                    Ok(out) => {
                        let has_img_update = updates
                            .lock()
                            .map(|g| {
                                g.iter().any(|u| {
                                    u.get("content")
                                        .and_then(|c| c.get("type"))
                                        .and_then(Value::as_str)
                                        == Some("image")
                                })
                            })
                            .unwrap_or(false);
                        if out.stop_reason.as_deref() == Some("cancelled") {
                            img_reason = "cancelled".to_string();
                        } else if out.image_direct_supported == Some(true)
                            || has_img_update
                            || out.response.contains("MCP_IMAGE_OK")
                        {
                            img_ok = true;
                            img_reason = "supported".to_string();
                        }
                    }
                    Err(DriverError::Timeout(_)) => {
                        timed_out = true;
                        img_reason = "timeout".to_string();
                        self.cancel(&sid);
                    }
                    Err(_) => {
                        img_reason = "error".to_string();
                    }
                }

                match self
                    .rpc_request("session/close", json!({ "sessionId": sid }), 1_000)
                    .await
                {
                    Ok(close_val) => {
                        if let Ok(mut sc) = self.session_configs.lock() {
                            sc.remove(&sid);
                        }
                        let bad = close_val == Value::Bool(false)
                            || close_val.get("crashed").and_then(Value::as_bool) == Some(true)
                            || close_val.get("restarted").and_then(Value::as_bool) == Some(true);
                        if bad {
                            shut_reason = "crashed".to_string();
                        } else {
                            shut_ok = true;
                            shut_reason = "supported".to_string();
                        }
                    }
                    Err(DriverError::Timeout(_)) => {
                        timed_out = true;
                        shut_reason = "timeout".to_string();
                    }
                    Err(_) => {
                        shut_reason = "unsupported".to_string();
                    }
                }
            }
            Err(DriverError::Timeout(_)) => {
                timed_out = true;
                img_reason = "timeout".to_string();
                shut_reason = "timeout".to_string();
            }
            Err(_) => {
                img_reason = "error".to_string();
                shut_reason = "error".to_string();
            }
        }

        let base = self.default_caps_snapshot();
        let img_override = self
            .driver_cap_overrides
            .as_ref()
            .and_then(|c| c.image_direct)
            .or_else(|| {
                self.base_cfg
                    .capabilities
                    .as_ref()
                    .and_then(|c| c.image_direct)
            });
        let shut_override = self
            .driver_cap_overrides
            .as_ref()
            .and_then(|c| c.safe_shutdown)
            .or_else(|| {
                self.base_cfg
                    .capabilities
                    .as_ref()
                    .and_then(|c| c.safe_shutdown)
            });

        let final_img = img_override.unwrap_or(img_ok);
        let final_shut = shut_override.unwrap_or(shut_ok);
        CapabilitySnapshot {
            image_direct: final_img,
            safe_shutdown: final_shut,
            probed: true,
            source: "probe".to_string(),
            timed_out,
            fallback: CapabilityFallback {
                image_direct: !final_img,
                safe_shutdown: !final_shut,
            },
            reasons: CapabilityReasons {
                image_direct: if img_override.is_some() {
                    base.reasons.image_direct
                } else {
                    img_reason
                },
                safe_shutdown: if shut_override.is_some() {
                    base.reasons.safe_shutdown
                } else {
                    shut_reason
                },
            },
        }
    }

    async fn list_models(&self) -> Result<Vec<ModelEntry>, DriverError> {
        if self.profile == AcpProfile::Agy {
            let mut cmd = Command::new(&self.bin);
            cmd.arg("models")
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped());
            for &(k, v) in NON_INTERACTIVE_ENV {
                cmd.env(k, v);
            }
            for (k, v) in &self.extra_env {
                cmd.env(k, v);
            }
            let out = tokio::time::timeout(Duration::from_secs(30), cmd.output())
                .await
                .map_err(|_| DriverError::Timeout("models listing timed out".to_string()))?
                .map_err(|e| DriverError::Spawn(e.to_string()))?;
            if !out.status.success() {
                let err = String::from_utf8_lossy(&out.stderr).trim().to_string();
                return Err(DriverError::Rpc(if err.is_empty() {
                    "models subcommand failed".to_string()
                } else {
                    err
                }));
            }
            let stdout = String::from_utf8_lossy(&out.stdout);
            let mut models = Vec::new();
            for line in stdout.lines() {
                let t = line.trim();
                if t.is_empty() || t.starts_with("Fetching") {
                    continue;
                }
                if let Some(caps) = MODEL_LINE_RE.captures(t) {
                    models.push(ModelEntry {
                        id: caps[1].to_string(),
                        name: caps[2].to_string(),
                    });
                }
            }
            if !models.is_empty() {
                if let Ok(mut cached) = self.cached_models.lock() {
                    *cached = models.clone();
                }
                return Ok(models);
            }
        }

        let opened = self
            .new_session(SessionOpenOptions {
                timeout_ms: 15_000,
                ..Default::default()
            })
            .await?;
        self.close_session(&opened.session_id, 2_000).await;
        if !opened.models.is_empty() {
            return Ok(opened.models);
        }
        if let Ok(cached) = self.cached_models.lock()
            && !cached.is_empty()
        {
            return Ok(cached.clone());
        }
        Ok(self.seed_models.clone())
    }

    async fn query_quota(&self) -> Result<Value, DriverError> {
        if self.profile != AcpProfile::Agy {
            return Err(DriverError::Rpc(
                "quota query is not supported by this driver".to_string(),
            ));
        }
        let mut cmd = Command::new(&self.bin);
        cmd.args(["usage", "--json"])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        for &(k, v) in NON_INTERACTIVE_ENV {
            cmd.env(k, v);
        }
        for (k, v) in &self.extra_env {
            cmd.env(k, v);
        }
        let out = tokio::time::timeout(Duration::from_secs(30), cmd.output())
            .await
            .map_err(|_| DriverError::Timeout("usage --json timed out".to_string()))?
            .map_err(|e| DriverError::Spawn(e.to_string()))?;
        if !out.status.success() {
            let err = String::from_utf8_lossy(&out.stderr).trim().to_string();
            return Err(DriverError::Rpc(if err.is_empty() {
                "usage failed".to_string()
            } else {
                err
            }));
        }
        serde_json::from_slice(&out.stdout)
            .map_err(|e| DriverError::Rpc(format!("usage did not answer JSON ({e})")))
    }

    async fn new_session(&self, opts: SessionOpenOptions) -> Result<OpenedSession, DriverError> {
        let timeout = if opts.timeout_ms == 0 {
            60_000
        } else {
            opts.timeout_ms
        };
        let mut params = Map::new();
        params.insert("cwd".into(), json!(self.cwd.to_string_lossy().to_string()));
        params.insert("mcpServers".into(), Value::Array(opts.mcp_servers));
        for (k, v) in opts.extra {
            params.insert(k, v);
        }
        let res = self
            .rpc_request("session/new", Value::Object(params), timeout)
            .await?;
        let session_id = res
            .get("sessionId")
            .and_then(Value::as_str)
            .ok_or_else(|| DriverError::Rpc("session/new returned no sessionId".to_string()))?
            .to_string();
        let models = self.ingest_session_response(&session_id, &res);
        Ok(OpenedSession { session_id, models })
    }

    async fn load_session(
        &self,
        session_id: &str,
        opts: SessionOpenOptions,
    ) -> Result<OpenedSession, DriverError> {
        let timeout = if opts.timeout_ms == 0 {
            60_000
        } else {
            opts.timeout_ms
        };
        let conn = self.get_or_spawn().await?;
        let use_resume = conn.supports_session_resume.load(Ordering::Acquire);
        let mut params = Map::new();
        params.insert("sessionId".into(), json!(session_id));
        params.insert("cwd".into(), json!(self.cwd.to_string_lossy().to_string()));
        if use_resume || !opts.mcp_servers.is_empty() {
            params.insert("mcpServers".into(), Value::Array(opts.mcp_servers));
        }
        for (k, v) in opts.extra {
            params.insert(k, v);
        }
        let method = if use_resume {
            "session/resume"
        } else {
            "session/load"
        };
        let res = self
            .rpc_request(method, Value::Object(params), timeout)
            .await?;
        let resolved_id = res
            .get("sessionId")
            .and_then(Value::as_str)
            .unwrap_or(session_id)
            .to_string();
        let models = self.ingest_session_response(&resolved_id, &res);
        Ok(OpenedSession {
            session_id: resolved_id,
            models,
        })
    }

    async fn set_model(&self, session_id: &str, model_id: &str) -> Result<(), DriverError> {
        let sess_state = self
            .session_configs
            .lock()
            .ok()
            .and_then(|sc| sc.get(session_id).cloned());
        let uses_cfg_opts = sess_state.as_ref().is_some_and(|s| s.uses_config_options)
            || self.profile == AcpProfile::Dsh;

        if uses_cfg_opts {
            let tail = model_id.rsplit('/').next().unwrap_or(model_id);
            let (base, suffix) = strip_effort_suffix(tail);
            let desired_effort = suffix.unwrap_or(&self.default_effort);
            let model_config_id = sess_state
                .as_ref()
                .and_then(|s| s.model_config_id.as_deref())
                .unwrap_or("model");
            if let Some(selector) = self.resolve_selector_for_model(model_id, base) {
                let already_selected = sess_state
                    .as_ref()
                    .and_then(|s| s.current_model_value.as_deref())
                    == Some(selector.as_str());
                if !already_selected {
                    let res = self
                        .rpc_request(
                            "session/set_config_option",
                            json!({
                                "sessionId": session_id,
                                "configId": model_config_id,
                                "value": selector,
                            }),
                            30_000,
                        )
                        .await?;
                    if let Some(cfg_opts) = res.get("configOptions").and_then(Value::as_array) {
                        let _ = self.ingest_config_options(session_id, cfg_opts);
                    }
                }
            }

            let refreshed = self
                .session_configs
                .lock()
                .ok()
                .and_then(|sc| sc.get(session_id).cloned());
            if let Some(st) = refreshed
                && let Some(target_eff) =
                    AcpHarnessDriver::pick_config_effort(desired_effort, &st.effort_values)
                && st.current_effort_value.as_deref() != Some(target_eff.as_str())
            {
                let effort_config_id = st.effort_config_id.as_deref().unwrap_or("reasoning_effort");
                let res = self
                    .rpc_request(
                        "session/set_config_option",
                        json!({
                            "sessionId": session_id,
                            "configId": effort_config_id,
                            "value": target_eff,
                        }),
                        30_000,
                    )
                    .await?;
                if let Some(cfg_opts) = res.get("configOptions").and_then(Value::as_array) {
                    let _ = self.ingest_config_options(session_id, cfg_opts);
                }
            }
            return Ok(());
        }

        let _ = self
            .rpc_request(
                "session/set_model",
                json!({ "sessionId": session_id, "modelId": model_id }),
                30_000,
            )
            .await?;
        Ok(())
    }

    async fn prompt(
        &self,
        session_id: &str,
        blocks: Vec<PromptBlock>,
        timeout_ms: u64,
        on_update: UpdateCallback,
    ) -> Result<PromptOutcome, DriverError> {
        let cancel_signal = Arc::new(PromptCancelSignal::new());
        let cancel_token = self.next_id.fetch_add(1, Ordering::Relaxed);
        if let Ok(mut map) = self.in_flight_prompts.lock() {
            map.entry(session_id.to_string())
                .or_default()
                .push((cancel_token, cancel_signal.clone()));
        }
        let _in_flight_guard = InFlightPromptGuard {
            driver: self,
            session_id: session_id.to_string(),
            token: cancel_token,
        };

        let deadline = (timeout_ms > 0)
            .then(|| tokio::time::Instant::now() + Duration::from_millis(timeout_ms));
        let mut grace_deadline = None;
        let conn = match await_with_cancel_and_deadline(
            self.get_or_spawn(),
            &cancel_signal,
            deadline,
            &mut grace_deadline,
        )
        .await
        {
            PromptWait::Ready(Ok(c)) => c,
            PromptWait::Ready(Err(e)) => {
                if cancel_signal.is_cancelled() {
                    return Ok(cancelled_prompt_outcome());
                }
                return Err(e);
            }
            PromptWait::CancelledGraceElapsed => return Ok(cancelled_prompt_outcome()),
            PromptWait::DeadlineElapsed => {
                if cancel_signal.is_cancelled() {
                    return Ok(cancelled_prompt_outcome());
                }
                return Err(DriverError::Timeout("session/prompt timed out".to_string()));
            }
        };
        if cancel_signal.is_cancelled() {
            return Ok(cancelled_prompt_outcome());
        }

        let call_names: Arc<Mutex<HashMap<String, String>>> = Arc::new(Mutex::new(HashMap::new()));
        let call_names_cb = call_names.clone();
        let wrapped: UpdateCallback = Box::new(move |mut u| {
            let kind = u.get("sessionUpdate").and_then(Value::as_str).unwrap_or("");
            if kind == "tool_call" {
                if let Some(cid) = u.get("toolCallId").and_then(Value::as_str)
                    && let Some(label) = u
                        .get("name")
                        .or_else(|| u.get("title"))
                        .and_then(Value::as_str)
                    && !label.is_empty()
                    && let Ok(mut map) = call_names_cb.lock()
                {
                    map.insert(cid.to_string(), label.to_string());
                }
            } else if kind == "tool_call_update"
                && u.get("name").is_none()
                && let Some(cid) = u.get("toolCallId").and_then(Value::as_str)
                && let Some(saved_name) = call_names_cb
                    .lock()
                    .ok()
                    .and_then(|map| map.get(cid).cloned())
                && let Some(obj) = u.as_object_mut()
            {
                obj.insert("name".to_string(), Value::String(saved_name));
            }
            on_update(u);
        });
        let cb_arc = Arc::new(wrapped);
        if let Ok(mut listeners) = conn.listeners.lock() {
            listeners.insert(session_id.to_string(), cb_arc.clone());
        }
        let _listener_guard = ListenerGuard {
            conn: conn.clone(),
            session_id: session_id.to_string(),
            cb: cb_arc,
        };
        let prompt_val = serde_json::to_value(&blocks).unwrap_or_else(|_| json!([]));
        let val = match self
            .rpc_request_on_conn(
                &conn,
                "session/prompt",
                json!({ "sessionId": session_id, "prompt": prompt_val }),
                deadline,
                Some(&cancel_signal),
                &mut grace_deadline,
            )
            .await
        {
            Ok(v) => v,
            Err(_) if cancel_signal.is_cancelled() => return Ok(cancelled_prompt_outcome()),
            Err(e) => return Err(e),
        };
        let response = val
            .get("response")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let stop_reason = val
            .get("stopReason")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned);
        let usage = val
            .get("usage")
            .and_then(|u| serde_json::from_value::<UpstreamUsage>(u.clone()).ok());
        let image_direct_supported = val
            .get("capabilities")
            .and_then(|c| c.get("imageDirect"))
            .and_then(Value::as_bool)
            .or_else(|| val.get("mcpImageSupported").and_then(Value::as_bool));
        Ok(PromptOutcome {
            response,
            stop_reason,
            usage,
            image_direct_supported,
        })
    }

    fn cancel(&self, session_id: &str) {
        drop(self.spawn_cancel_task(session_id));
    }

    async fn close_session(&self, session_id: &str, timeout_ms: u64) {
        if let Ok(mut sc) = self.session_configs.lock() {
            sc.remove(session_id);
        }
        let t = if timeout_ms == 0 { 10_000 } else { timeout_ms };
        let _ = self
            .rpc_request("session/close", json!({ "sessionId": session_id }), t)
            .await;
    }

    async fn list_saved_sessions(&self) -> Option<HashSet<String>> {
        if self.profile == AcpProfile::Agy {
            let mut cmd = Command::new(&self.bin);
            cmd.args(["conversations", "list", "--limit", "0"])
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::null());
            for (k, v) in &self.extra_env {
                cmd.env(k, v);
            }
            let out = tokio::time::timeout(Duration::from_secs(30), cmd.output())
                .await
                .ok()?
                .ok()?;
            if !out.status.success() {
                return None;
            }
            let text = String::from_utf8_lossy(&out.stdout);
            let mut ids = HashSet::new();
            for line in text.lines() {
                if let Some(caps) = UUID_LINE_RE.captures(line) {
                    ids.insert(caps[1].to_string());
                }
            }
            return Some(ids);
        }

        let conn = self.get_or_spawn().await.ok()?;
        if !conn.supports_session_list.load(Ordering::Acquire) {
            return None;
        }
        let mut ids = HashSet::new();
        let mut cursor: Option<String> = None;
        for _ in 0..20 {
            let mut params = Map::new();
            params.insert("cwd".into(), json!(self.cwd.to_string_lossy().to_string()));
            if let Some(c) = &cursor {
                params.insert("cursor".into(), json!(c));
            }
            let res = self
                .rpc_request("session/list", Value::Object(params), 15_000)
                .await
                .ok()?;
            if let Some(arr) = res.get("sessions").and_then(Value::as_array) {
                for s in arr {
                    if let Some(sid) = s.get("sessionId").and_then(Value::as_str) {
                        ids.insert(sid.to_string());
                    }
                }
            }
            match res.get("nextCursor").and_then(Value::as_str) {
                Some(nc) if !nc.is_empty() => cursor = Some(nc.to_string()),
                _ => break,
            }
        }
        Some(ids)
    }

    async fn clean_saved_session(&self, session_id: &str) -> bool {
        if self.profile != AcpProfile::Agy {
            return false;
        }
        let mut cmd = Command::new(&self.bin);
        cmd.args(["conversations", "clean", "--yes", session_id])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        for (k, v) in &self.extra_env {
            cmd.env(k, v);
        }
        let _ = tokio::time::timeout(Duration::from_secs(30), cmd.output()).await;
        self.list_saved_sessions()
            .await
            .is_some_and(|saved| !saved.contains(session_id))
    }

    async fn shutdown(&self) {
        let conn_opt = {
            let mut g = self.conn.lock().await;
            g.take()
        };
        if let Some(conn) = conn_opt {
            terminate_process_group(conn.pid, 300).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ingest_config_options_tracks_actual_option_ids() {
        let cfg = MoltenConfig::default();
        let acp_cfg = AcpDriverConfig::default();
        let driver =
            AcpHarnessDriver::new(&cfg, &acp_cfg, PathBuf::from("."), HashMap::new(), None);
        let opts = vec![
            json!({
                "id": "model",
                "category": "model",
                "currentValue": "gemini-4-neon",
                "options": [
                    {"value": "gemini-4-neon", "name": "Gemini Neon"},
                    {"value": "gemini-4-carbon", "name": "Gemini Carbon"}
                ]
            }),
            json!({
                "id": "thought_level",
                "category": "thought_level",
                "currentValue": "high",
                "options": [
                    {"value": "low", "name": "Low"},
                    {"value": "medium", "name": "Medium"},
                    {"value": "high", "name": "High"},
                    {"value": "xhigh", "name": "Extra"}
                ]
            }),
        ];
        driver.ingest_config_options("s1", &opts);
        let state = driver
            .session_configs
            .lock()
            .unwrap()
            .get("s1")
            .cloned()
            .expect("session state");
        assert!(state.uses_config_options);
        assert_eq!(state.model_config_id.as_deref(), Some("model"));
        assert_eq!(state.effort_config_id.as_deref(), Some("thought_level"));
        assert_eq!(state.effort_values, vec!["low", "medium", "high", "xhigh"]);
    }

    #[test]
    fn mode_only_config_options_do_not_force_config_option_model_switch() {
        let cfg = MoltenConfig::default();
        let acp_cfg = AcpDriverConfig::default();
        let driver =
            AcpHarnessDriver::new(&cfg, &acp_cfg, PathBuf::from("."), HashMap::new(), None);
        let opts = vec![json!({
            "id": "mode",
            "category": "mode",
            "currentValue": "default",
            "options": [{"value": "default", "name": "Default"}]
        })];
        driver.ingest_config_options("s2", &opts);
        let state = driver
            .session_configs
            .lock()
            .unwrap()
            .get("s2")
            .cloned()
            .expect("session state");
        assert!(!state.uses_config_options);
        assert!(state.model_config_id.is_none());
        assert!(state.effort_config_id.is_none());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn ensure_ready_error_reports_exit_code_and_drained_stderr() {
        let cfg = MoltenConfig {
            upstream: "custom".to_string(),
            ..Default::default()
        };
        let acp_cfg = AcpDriverConfig {
            bin: "/bin/sh".to_string(),
            subcommand: Some(String::new()),
            args: vec![
                "-c".to_string(),
                "echo 'simulated dynamic linker failure' >&2; exit 7".to_string(),
            ],
            ..Default::default()
        };
        let driver =
            AcpHarnessDriver::new(&cfg, &acp_cfg, std::env::temp_dir(), HashMap::new(), None);
        let err = driver
            .ensure_ready()
            .await
            .expect_err("failing child must not become ready");
        let msg = err.to_string();
        assert!(msg.contains("exit status: 7"), "unexpected error: {msg}");
        assert!(
            msg.contains("simulated dynamic linker failure"),
            "stderr tail missing from error: {msg}"
        );
        assert!(msg.contains("acp (/bin/sh)"), "driver label missing: {msg}");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn ensure_ready_error_without_stderr_still_reports_exit_status() {
        let cfg = MoltenConfig {
            upstream: "custom".to_string(),
            ..Default::default()
        };
        let acp_cfg = AcpDriverConfig {
            bin: "/bin/sh".to_string(),
            subcommand: Some(String::new()),
            args: vec!["-c".to_string(), "exit 3".to_string()],
            ..Default::default()
        };
        let driver =
            AcpHarnessDriver::new(&cfg, &acp_cfg, std::env::temp_dir(), HashMap::new(), None);
        let err = driver
            .ensure_ready()
            .await
            .expect_err("silent exit must fail readiness");
        let msg = err.to_string();
        assert!(msg.contains("exit status: 3"), "unexpected error: {msg}");
        assert!(msg.contains("(no stderr)"), "unexpected error: {msg}");
    }

    #[cfg(unix)]
    async fn attach_sleeping_child(
        driver: &Arc<AcpHarnessDriver>,
    ) -> (Arc<ChildConnection>, tokio::process::Child) {
        let mut cmd = Command::new("/bin/sh");
        cmd.args(["-c", "sleep 30"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        configure_process_group(&mut cmd);
        let mut child = cmd.spawn().expect("spawn sleeping child");
        let pid = child.id().unwrap_or(0);
        let stdin = child.stdin.take().expect("child stdin");
        let conn = Arc::new(ChildConnection {
            pid,
            stdin: AsyncMutex::new(stdin),
            pending: Mutex::new(HashMap::new()),
            listeners: Mutex::new(HashMap::new()),
            supports_session_resume: AtomicBool::new(false),
            supports_session_list: AtomicBool::new(false),
        });
        *driver.conn.lock().await = Some(conn.clone());
        (conn, child)
    }

    #[tokio::test]
    async fn cancel_times_out_when_conn_lock_is_held_for_acp_and_dsh() {
        let cfg = MoltenConfig::default();
        let acp_driver = AcpHarnessDriver::new(
            &cfg,
            &AcpDriverConfig::default(),
            PathBuf::from("."),
            HashMap::new(),
            None,
        );
        let dsh_driver = AcpHarnessDriver::new_dsh(
            &cfg,
            &DshDriverConfig::default(),
            None,
            PathBuf::from("."),
            HashMap::new(),
            None,
        );
        let _acp_guard = acp_driver.conn.lock().await;
        let _dsh_guard = dsh_driver.conn.lock().await;
        let acp_handle = acp_driver.spawn_cancel_task("s-acp");
        let dsh_handle = dsh_driver.spawn_cancel_task("s-dsh");
        let (acp_res, dsh_res) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(acp_handle, dsh_handle)
        })
        .await
        .expect("cancel must time out while conn lock is held");
        acp_res.expect("acp cancel task join");
        dsh_res.expect("dsh cancel task join");
    }

    #[tokio::test]
    async fn close_session_times_out_when_conn_lock_is_held() {
        let cfg = MoltenConfig::default();
        let driver = AcpHarnessDriver::new(
            &cfg,
            &AcpDriverConfig::default(),
            PathBuf::from("."),
            HashMap::new(),
            None,
        );
        let _guard = driver.conn.lock().await;
        tokio::time::timeout(Duration::from_secs(2), driver.close_session("s1", 200))
            .await
            .expect("close_session must honor timeout_ms while conn lock is held");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn cancel_times_out_when_stdin_lock_is_held_without_evicting_conn() {
        let cfg = MoltenConfig::default();
        let driver = AcpHarnessDriver::new(
            &cfg,
            &AcpDriverConfig::default(),
            PathBuf::from("."),
            HashMap::new(),
            None,
        );
        let (conn, mut child) = attach_sleeping_child(&driver).await;
        let (tx, _rx) = oneshot::channel();
        conn.pending.lock().unwrap().insert(42, tx);

        let stdin_guard = conn.stdin.lock().await;
        let handle = driver.spawn_cancel_task("s1");
        tokio::time::timeout(Duration::from_secs(5), handle)
            .await
            .expect("cancel must time out when stdin lock is held")
            .expect("cancel task join");
        drop(stdin_guard);

        assert!(driver.conn.lock().await.is_some());
        assert!(conn.pending.lock().unwrap().contains_key(&42));
        driver.shutdown().await;
        let _ = child.wait().await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn cancel_times_out_and_evicts_conn_when_stdin_pipe_write_blocks() {
        let cfg = MoltenConfig::default();
        let driver = AcpHarnessDriver::new(
            &cfg,
            &AcpDriverConfig::default(),
            PathBuf::from("."),
            HashMap::new(),
            None,
        );
        let (conn, mut child) = attach_sleeping_child(&driver).await;
        let (tx, rx) = oneshot::channel();
        conn.pending.lock().unwrap().insert(7, tx);

        let big_sid = "x".repeat(2 * 1024 * 1024);
        let handle = driver.spawn_cancel_task(&big_sid);
        tokio::time::timeout(Duration::from_secs(5), handle)
            .await
            .expect("cancel must time out when stdin pipe write blocks")
            .expect("cancel task join");

        assert!(driver.conn.lock().await.is_none());
        assert!(conn.pending.lock().unwrap().is_empty());
        assert!(matches!(rx.await, Ok(Err(DriverError::Rpc(_)))));
        let _ = child.kill().await;
        let _ = child.wait().await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn prompt_cleans_up_when_cancel_happens_while_stdin_pipe_write_blocks() {
        let cfg = MoltenConfig::default();
        let driver = AcpHarnessDriver::new(
            &cfg,
            &AcpDriverConfig::default(),
            PathBuf::from("."),
            HashMap::new(),
            None,
        );
        let (conn, mut child) = attach_sleeping_child(&driver).await;

        let cancel_driver = driver.clone();
        let cancel_task = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            cancel_driver.cancel("s-blocked");
        });

        let out = tokio::time::timeout(
            Duration::from_secs(5),
            driver.prompt(
                "s-blocked",
                vec![PromptBlock::Text {
                    text: "y".repeat(2 * 1024 * 1024),
                }],
                0,
                Box::new(|_| {}),
            ),
        )
        .await
        .expect("prompt must converge when cancelled while stdin write blocks")
        .expect("cancelled prompt returns outcome");
        cancel_task.await.expect("cancel trigger task");

        assert_eq!(out.stop_reason.as_deref(), Some("cancelled"));
        assert!(driver.conn.lock().await.is_none());
        assert!(conn.pending.lock().unwrap().is_empty());
        assert!(conn.listeners.lock().unwrap().is_empty());
        assert!(driver.in_flight_prompts.lock().unwrap().is_empty());
        let _ = child.kill().await;
        let _ = child.wait().await;
    }

    #[cfg(unix)]
    async fn wait_for_file(path: &Path) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while tokio::time::Instant::now() < deadline {
            if path.exists() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("timed out waiting for marker file {}", path.display());
    }

    #[cfg(unix)]
    fn make_fake_cancel_acp_driver(
        mode: &str,
        prompt_marker: &Path,
        cancel_marker: &Path,
    ) -> Arc<AcpHarnessDriver> {
        let py = r#"
import json, sys

mode, prompt_marker, cancel_marker = sys.argv[1], sys.argv[2], sys.argv[3]
inflight_id = None

def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    msg = json.loads(line)
    method = msg.get("method")
    if method == "initialize":
        send({"jsonrpc": "2.0", "id": msg["id"], "result": {"protocolVersion": 1}})
    elif method == "session/new":
        send({"jsonrpc": "2.0", "id": msg["id"], "result": {"sessionId": "fake-sess"}})
    elif method == "session/prompt":
        text = ""
        prompt = msg.get("params", {}).get("prompt", [])
        if prompt and isinstance(prompt[0], dict):
            text = prompt[0].get("text", "")
        if text == "HANG":
            inflight_id = msg["id"]
            with open(prompt_marker, "w") as f:
                f.write("sent")
        else:
            send({"jsonrpc": "2.0", "id": msg["id"], "result": {"response": "ok-after-cancel", "stopReason": "end_turn"}})
    elif method == "session/cancel":
        with open(cancel_marker, "w") as f:
            f.write("cancelled")
        if mode == "ack" and inflight_id is not None:
            send({"jsonrpc": "2.0", "id": inflight_id, "result": {"response": "partial-ack", "stopReason": "cancelled"}})
            inflight_id = None
"#;
        let cfg = MoltenConfig {
            upstream: "custom".to_string(),
            ..Default::default()
        };
        let acp_cfg = AcpDriverConfig {
            bin: "python3".to_string(),
            subcommand: Some(String::new()),
            args: vec![
                "-u".to_string(),
                "-c".to_string(),
                py.to_string(),
                mode.to_string(),
                prompt_marker.to_string_lossy().to_string(),
                cancel_marker.to_string_lossy().to_string(),
            ],
            ..Default::default()
        };
        AcpHarnessDriver::new(&cfg, &acp_cfg, std::env::temp_dir(), HashMap::new(), None)
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn prompt_converges_and_clears_pending_when_upstream_ignores_cancel() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let prompt_marker = tmp.path().join("prompt_seen");
        let cancel_marker = tmp.path().join("cancel_seen");
        let driver = make_fake_cancel_acp_driver("ignore", &prompt_marker, &cancel_marker);
        let opened = driver
            .new_session(SessionOpenOptions {
                timeout_ms: 2_000,
                ..Default::default()
            })
            .await
            .expect("open session");

        let cancel_driver = driver.clone();
        let cancel_sid = opened.session_id.clone();
        let pm = prompt_marker.clone();
        let cancel_task = tokio::spawn(async move {
            wait_for_file(&pm).await;
            cancel_driver.cancel(&cancel_sid);
        });

        let out = tokio::time::timeout(
            Duration::from_secs(5),
            driver.prompt(
                &opened.session_id,
                vec![PromptBlock::Text {
                    text: "HANG".to_string(),
                }],
                0,
                Box::new(|_| {}),
            ),
        )
        .await
        .expect("prompt must converge when upstream ignores session/cancel")
        .expect("cancelled prompt outcome");
        cancel_task.await.expect("cancel task");

        assert_eq!(out.stop_reason.as_deref(), Some("cancelled"));
        assert!(out.response.is_empty());
        wait_for_file(&cancel_marker).await;

        let conn = driver
            .conn
            .lock()
            .await
            .clone()
            .expect("healthy connection stays alive for isolated session cancel");
        assert!(conn.pending.lock().unwrap().is_empty());
        assert!(conn.listeners.lock().unwrap().is_empty());
        assert!(driver.in_flight_prompts.lock().unwrap().is_empty());

        let follow_up = tokio::time::timeout(
            Duration::from_secs(2),
            driver.prompt(
                &opened.session_id,
                vec![PromptBlock::Text {
                    text: "PING".to_string(),
                }],
                2_000,
                Box::new(|_| {}),
            ),
        )
        .await
        .expect("follow-up prompt must not hang")
        .expect("follow-up prompt ok");
        assert_eq!(follow_up.response, "ok-after-cancel");

        driver.shutdown().await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn prompt_fast_path_returns_upstream_cancelled_outcome() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let prompt_marker = tmp.path().join("prompt_seen");
        let cancel_marker = tmp.path().join("cancel_seen");
        let driver = make_fake_cancel_acp_driver("ack", &prompt_marker, &cancel_marker);
        let opened = driver
            .new_session(SessionOpenOptions {
                timeout_ms: 2_000,
                ..Default::default()
            })
            .await
            .expect("open session");

        let cancel_driver = driver.clone();
        let cancel_sid = opened.session_id.clone();
        let pm = prompt_marker.clone();
        let cancel_task = tokio::spawn(async move {
            wait_for_file(&pm).await;
            cancel_driver.cancel(&cancel_sid);
        });

        let start = tokio::time::Instant::now();
        let out = tokio::time::timeout(
            Duration::from_secs(5),
            driver.prompt(
                &opened.session_id,
                vec![PromptBlock::Text {
                    text: "HANG".to_string(),
                }],
                0,
                Box::new(|_| {}),
            ),
        )
        .await
        .expect("fast-path cancel must return promptly")
        .expect("cancelled prompt outcome");
        cancel_task.await.expect("cancel task");

        assert!(
            start.elapsed() < Duration::from_millis(1_500),
            "fast path should not wait for cancel grace window: {:?}",
            start.elapsed()
        );
        assert_eq!(out.stop_reason.as_deref(), Some("cancelled"));
        assert_eq!(out.response, "partial-ack");
        wait_for_file(&cancel_marker).await;

        let conn = driver.conn.lock().await.clone().expect("conn alive");
        assert!(conn.pending.lock().unwrap().is_empty());
        assert!(conn.listeners.lock().unwrap().is_empty());
        assert!(driver.in_flight_prompts.lock().unwrap().is_empty());

        driver.shutdown().await;
    }

    #[tokio::test]
    async fn prompt_cancel_signal_wait_cancelled_reflects_state() {
        let sig = Arc::new(PromptCancelSignal::new());
        assert!(
            tokio::time::timeout(Duration::from_millis(40), sig.wait_cancelled())
                .await
                .is_err(),
            "uncancelled signal must keep waiting"
        );

        let trigger_sig = sig.clone();
        let trigger = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(10)).await;
            trigger_sig.trigger();
        });
        tokio::time::timeout(Duration::from_secs(3), sig.wait_cancelled())
            .await
            .expect("wait_cancelled must wake when triggered");
        trigger.await.expect("trigger task");

        let start = tokio::time::Instant::now();
        tokio::time::timeout(Duration::from_secs(3), sig.wait_cancelled())
            .await
            .expect("already-cancelled signal must return immediately");
        assert!(start.elapsed() < Duration::from_millis(200));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn spawn_cleanup_guard_terminates_uncommitted_process_group() {
        let mut cmd = Command::new("/bin/sh");
        cmd.args(["-c", "sleep 30"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        configure_process_group(&mut cmd);
        let mut child = cmd.spawn().expect("spawn sleeping child");
        let pid = child.id().expect("child pid");
        assert_ne!(pid, 0);

        let guard = SpawnCleanupGuard {
            pid,
            committed: false,
        };
        drop(guard);

        let waited = tokio::time::timeout(Duration::from_secs(3), child.wait()).await;
        if waited.is_err() {
            let _ = child.kill().await;
            let _ = child.wait().await;
            panic!("SpawnCleanupGuard must terminate uncommitted process group");
        }
        waited.unwrap().expect("wait terminated child");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn drain_pending_fails_waiters_and_clears_listeners() {
        let cfg = MoltenConfig::default();
        let driver = AcpHarnessDriver::new(
            &cfg,
            &AcpDriverConfig::default(),
            PathBuf::from("."),
            HashMap::new(),
            None,
        );
        let (conn, mut child) = attach_sleeping_child(&driver).await;
        let (tx, rx) = oneshot::channel();
        conn.pending.lock().unwrap().insert(99, tx);
        let cb: Arc<UpdateCallback> = Arc::new(Box::new(|_| {}));
        conn.listeners
            .lock()
            .unwrap()
            .insert("s-drain".to_string(), cb);

        conn.drain_pending("boom");

        assert!(conn.pending.lock().unwrap().is_empty());
        assert!(conn.listeners.lock().unwrap().is_empty());
        let res = tokio::time::timeout(Duration::from_secs(3), rx)
            .await
            .expect("drained waiter must resolve");
        assert!(matches!(res, Ok(Err(DriverError::Rpc(ref m))) if m == "boom"));

        driver.shutdown().await;
        let _ = child.wait().await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn get_or_spawn_abort_during_initialize_terminates_child() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let pid_file = tmp.path().join("child.pid");
        let term_file = tmp.path().join("child.term");
        let py = r#"
import os, signal, sys, time

pid_file, term_file = sys.argv[1], sys.argv[2]

def on_term(_sig, _frame):
    with open(term_file, "w") as f:
        f.write("term")
    sys.exit(0)

signal.signal(signal.SIGTERM, on_term)
with open(pid_file, "w") as f:
    f.write(str(os.getpid()))
time.sleep(30)
"#;
        let cfg = MoltenConfig {
            upstream: "custom".to_string(),
            ..Default::default()
        };
        let acp_cfg = AcpDriverConfig {
            bin: "python3".to_string(),
            subcommand: Some(String::new()),
            args: vec![
                "-u".to_string(),
                "-c".to_string(),
                py.to_string(),
                pid_file.to_string_lossy().to_string(),
                term_file.to_string_lossy().to_string(),
            ],
            ..Default::default()
        };
        let driver =
            AcpHarnessDriver::new(&cfg, &acp_cfg, std::env::temp_dir(), HashMap::new(), None);
        let spawn_driver = driver.clone();
        let task = tokio::spawn(async move {
            let _ = spawn_driver.get_or_spawn().await;
        });

        tokio::time::timeout(Duration::from_secs(3), wait_for_file(&pid_file))
            .await
            .expect("child pid marker");
        let pid: u32 = std::fs::read_to_string(&pid_file)
            .expect("read child pid")
            .trim()
            .parse()
            .expect("parse child pid");
        assert_ne!(pid, 0);

        task.abort();
        let _ = task.await;

        let term_seen = tokio::time::timeout(Duration::from_secs(3), async {
            let deadline = tokio::time::Instant::now() + Duration::from_millis(1_500);
            while tokio::time::Instant::now() < deadline {
                if term_file.exists() {
                    return true;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            false
        })
        .await
        .unwrap_or(false);
        if !term_seen {
            terminate_process_group(pid, 0).await;
            panic!("aborting get_or_spawn during initialize must terminate child");
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn evict_broken_conn_terminates_child_process_group() {
        let cfg = MoltenConfig::default();
        let driver = AcpHarnessDriver::new(
            &cfg,
            &AcpDriverConfig::default(),
            PathBuf::from("."),
            HashMap::new(),
            None,
        );
        let (conn, mut child) = attach_sleeping_child(&driver).await;
        assert_ne!(conn.pid, 0);

        tokio::time::timeout(
            Duration::from_secs(3),
            driver.evict_broken_conn(&conn, "broken"),
        )
        .await
        .expect("evict_broken_conn completes");
        assert!(driver.conn.lock().await.is_none());

        let waited = tokio::time::timeout(Duration::from_secs(3), child.wait()).await;
        if waited.is_err() {
            let _ = child.kill().await;
            let _ = child.wait().await;
            panic!("evict_broken_conn must terminate evicted process group");
        }
        waited.unwrap().expect("wait evicted child");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn rpc_request_on_conn_send_timeout_before_write_keeps_conn() {
        let cfg = MoltenConfig::default();
        let driver = AcpHarnessDriver::new(
            &cfg,
            &AcpDriverConfig::default(),
            PathBuf::from("."),
            HashMap::new(),
            None,
        );
        let (conn, mut child) = attach_sleeping_child(&driver).await;
        let (tx, _rx) = oneshot::channel();
        conn.pending.lock().unwrap().insert(777, tx);

        let stdin_guard = conn.stdin.lock().await;
        let sig = PromptCancelSignal::new();
        let mut grace = None;
        let err_with_sig = tokio::time::timeout(
            Duration::from_secs(3),
            driver.rpc_request_on_conn(
                &conn,
                "m/send-sig",
                json!({}),
                Some(tokio::time::Instant::now() + Duration::from_millis(60)),
                Some(&sig),
                &mut grace,
            ),
        )
        .await
        .expect("send with cancel_signal must honor deadline")
        .expect_err("send deadline must fail");
        assert!(
            matches!(err_with_sig, DriverError::Timeout(ref m) if m == "m/send-sig timed out"),
            "unexpected error: {err_with_sig}"
        );

        let mut grace_none = None;
        let err_no_sig = tokio::time::timeout(
            Duration::from_secs(3),
            driver.rpc_request_on_conn(
                &conn,
                "m/send-dl",
                json!({}),
                Some(tokio::time::Instant::now() + Duration::from_millis(60)),
                None,
                &mut grace_none,
            ),
        )
        .await
        .expect("send without cancel_signal must honor deadline")
        .expect_err("send deadline must fail");
        assert!(
            matches!(err_no_sig, DriverError::Timeout(ref m) if m == "m/send-dl timed out"),
            "unexpected error: {err_no_sig}"
        );
        drop(stdin_guard);

        assert!(driver.conn.lock().await.is_some());
        assert!(conn.pending.lock().unwrap().contains_key(&777));
        driver.shutdown().await;
        let _ = child.wait().await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn rpc_request_on_conn_send_timeout_after_write_started_evicts_conn() {
        let cfg = MoltenConfig::default();
        let driver = AcpHarnessDriver::new(
            &cfg,
            &AcpDriverConfig::default(),
            PathBuf::from("."),
            HashMap::new(),
            None,
        );
        let (conn, mut child) = attach_sleeping_child(&driver).await;
        let (tx, rx) = oneshot::channel();
        conn.pending.lock().unwrap().insert(778, tx);

        let mut grace = None;
        let err = tokio::time::timeout(
            Duration::from_secs(3),
            driver.rpc_request_on_conn(
                &conn,
                "m/send-big",
                json!({ "blob": "z".repeat(2 * 1024 * 1024) }),
                Some(tokio::time::Instant::now() + Duration::from_millis(80)),
                None,
                &mut grace,
            ),
        )
        .await
        .expect("blocked pipe write must honor deadline")
        .expect_err("send timeout must fail");
        assert!(
            matches!(err, DriverError::Timeout(ref m) if m == "m/send-big timed out"),
            "unexpected error: {err}"
        );

        assert!(driver.conn.lock().await.is_none());
        assert!(conn.pending.lock().unwrap().is_empty());
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(3), rx).await,
            Ok(Ok(Err(DriverError::Rpc(_))))
        ));
        let _ = child.kill().await;
        let _ = child.wait().await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn rpc_request_on_conn_without_deadline_or_cancel_succeeds() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let driver =
            make_fake_cancel_acp_driver("ack", &tmp.path().join("pm"), &tmp.path().join("cm"));
        let opened = tokio::time::timeout(
            Duration::from_secs(3),
            driver.new_session(SessionOpenOptions {
                timeout_ms: 2_000,
                ..Default::default()
            }),
        )
        .await
        .expect("open session timeout")
        .expect("open session");
        let conn = driver.conn.lock().await.clone().expect("conn alive");
        let mut grace = None;
        let val = tokio::time::timeout(
            Duration::from_secs(3),
            driver.rpc_request_on_conn(
                &conn,
                "session/prompt",
                json!({
                    "sessionId": opened.session_id,
                    "prompt": [{ "type": "text", "text": "PING" }]
                }),
                None,
                None,
                &mut grace,
            ),
        )
        .await
        .expect("rpc without deadline timeout")
        .expect("rpc ok");
        assert_eq!(
            val.get("response").and_then(Value::as_str),
            Some("ok-after-cancel")
        );
        driver.shutdown().await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn rpc_request_on_conn_recv_handles_deadline_and_cancel_grace() {
        let cfg = MoltenConfig::default();
        let driver = AcpHarnessDriver::new(
            &cfg,
            &AcpDriverConfig::default(),
            PathBuf::from("."),
            HashMap::new(),
            None,
        );
        let (conn, mut child) = attach_sleeping_child(&driver).await;
        let sig = PromptCancelSignal::new();

        let mut grace_sig = None;
        let err_sig = tokio::time::timeout(
            Duration::from_secs(3),
            driver.rpc_request_on_conn(
                &conn,
                "m/recv-sig",
                json!({}),
                Some(tokio::time::Instant::now() + Duration::from_millis(60)),
                Some(&sig),
                &mut grace_sig,
            ),
        )
        .await
        .expect("recv with cancel_signal must honor deadline")
        .expect_err("recv deadline must fail");
        assert!(
            matches!(err_sig, DriverError::Timeout(ref m) if m == "m/recv-sig timed out"),
            "unexpected error: {err_sig}"
        );

        let mut grace_dl = None;
        let err_dl = tokio::time::timeout(
            Duration::from_secs(3),
            driver.rpc_request_on_conn(
                &conn,
                "m/recv-dl",
                json!({}),
                Some(tokio::time::Instant::now() + Duration::from_millis(60)),
                None,
                &mut grace_dl,
            ),
        )
        .await
        .expect("recv without cancel_signal must honor deadline")
        .expect_err("recv deadline must fail");
        assert!(
            matches!(err_dl, DriverError::Timeout(ref m) if m == "m/recv-dl timed out"),
            "unexpected error: {err_dl}"
        );

        let mut grace_elapsed = Some(tokio::time::Instant::now() + Duration::from_millis(50));
        let err_grace = tokio::time::timeout(
            Duration::from_secs(3),
            driver.rpc_request_on_conn(
                &conn,
                "m/recv-grace",
                json!({}),
                None,
                Some(&sig),
                &mut grace_elapsed,
            ),
        )
        .await
        .expect("recv must honor cancel grace deadline")
        .expect_err("recv grace elapsed must fail");
        assert!(
            matches!(err_grace, DriverError::Timeout(ref m) if m == "m/recv-grace cancel timed out"),
            "unexpected error: {err_grace}"
        );

        driver.shutdown().await;
        let _ = child.wait().await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn prompt_propagates_spawn_failure_when_not_cancelled() {
        let cfg = MoltenConfig {
            upstream: "custom".to_string(),
            ..Default::default()
        };
        let acp_cfg = AcpDriverConfig {
            bin: "/bin/sh".to_string(),
            subcommand: Some(String::new()),
            args: vec!["-c".to_string(), "exit 5".to_string()],
            ..Default::default()
        };
        let driver =
            AcpHarnessDriver::new(&cfg, &acp_cfg, std::env::temp_dir(), HashMap::new(), None);
        let err = tokio::time::timeout(
            Duration::from_secs(3),
            driver.prompt(
                "s-spawn-fail",
                vec![PromptBlock::Text {
                    text: "hi".to_string(),
                }],
                2_000,
                Box::new(|_| {}),
            ),
        )
        .await
        .expect("prompt spawn failure timeout")
        .expect_err("uncancelled spawn failure must return Err");
        assert!(
            err.to_string().contains("exit status: 5"),
            "unexpected error: {err}"
        );
    }

    #[tokio::test]
    async fn prompt_returns_timeout_when_conn_lock_is_held_and_not_cancelled() {
        let cfg = MoltenConfig::default();
        let driver = AcpHarnessDriver::new(
            &cfg,
            &AcpDriverConfig::default(),
            PathBuf::from("."),
            HashMap::new(),
            None,
        );
        let _guard = driver.conn.lock().await;
        let err = tokio::time::timeout(
            Duration::from_secs(3),
            driver.prompt(
                "s-lock-to",
                vec![PromptBlock::Text {
                    text: "hi".to_string(),
                }],
                60,
                Box::new(|_| {}),
            ),
        )
        .await
        .expect("prompt conn-lock timeout")
        .expect_err("uncancelled deadline must return Err");
        assert!(
            matches!(err, DriverError::Timeout(ref m) if m == "session/prompt timed out"),
            "unexpected error: {err}"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn prompt_propagates_rpc_timeout_when_not_cancelled() {
        let cfg = MoltenConfig::default();
        let driver = AcpHarnessDriver::new(
            &cfg,
            &AcpDriverConfig::default(),
            PathBuf::from("."),
            HashMap::new(),
            None,
        );
        let (_conn, mut child) = attach_sleeping_child(&driver).await;
        let err = tokio::time::timeout(
            Duration::from_secs(3),
            driver.prompt(
                "s-rpc-to",
                vec![PromptBlock::Text {
                    text: "hi".to_string(),
                }],
                80,
                Box::new(|_| {}),
            ),
        )
        .await
        .expect("prompt rpc timeout")
        .expect_err("uncancelled rpc error must return Err");
        assert!(
            matches!(err, DriverError::Timeout(ref m) if m == "session/prompt timed out"),
            "unexpected error: {err}"
        );
        driver.shutdown().await;
        let _ = child.wait().await;
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn ensure_ready_repeated_immediate_exits_report_status_and_stderr() {
        let cfg = MoltenConfig {
            upstream: "custom".to_string(),
            ..Default::default()
        };
        let acp_cfg = AcpDriverConfig {
            bin: "/bin/sh".to_string(),
            subcommand: Some(String::new()),
            args: vec![
                "-c".to_string(),
                "echo 'early exit boom' >&2; exit 9".to_string(),
            ],
            ..Default::default()
        };
        let driver =
            AcpHarnessDriver::new(&cfg, &acp_cfg, std::env::temp_dir(), HashMap::new(), None);
        for attempt in 0..25 {
            let err = driver
                .ensure_ready()
                .await
                .expect_err("immediate exit must fail readiness");
            let msg = err.to_string();
            assert!(
                msg.contains("exit status: 9"),
                "attempt {attempt} unexpected error: {msg}"
            );
            assert!(
                msg.contains("early exit boom"),
                "attempt {attempt} stderr missing: {msg}"
            );
            assert!(
                !msg.to_ascii_lowercase().contains("broken pipe"),
                "attempt {attempt} returned broken pipe instead of exit diagnostic: {msg}"
            );
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn rpc_request_on_conn_epipe_prefers_exit_diagnostic() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let closed_file = tmp.path().join("stdin.closed");
        let py = r#"
import json, os, sys, time

closed_file = sys.argv[1]
line = sys.stdin.buffer.readline()
msg = json.loads(line.decode("utf-8"))
resp = {"jsonrpc": "2.0", "id": msg["id"], "result": {}}
sys.stdout.write(json.dumps(resp) + "\n")
sys.stdout.flush()
os.close(0)
with open(closed_file, "w") as f:
    f.write("closed")
sys.stderr.write("rpc epipe stderr\n")
sys.stderr.flush()
time.sleep(0.15)
os._exit(13)
"#;
        let cfg = MoltenConfig {
            upstream: "custom".to_string(),
            ..Default::default()
        };
        let acp_cfg = AcpDriverConfig {
            bin: "python3".to_string(),
            subcommand: Some(String::new()),
            args: vec![
                "-u".to_string(),
                "-c".to_string(),
                py.to_string(),
                closed_file.to_string_lossy().to_string(),
            ],
            ..Default::default()
        };
        let driver =
            AcpHarnessDriver::new(&cfg, &acp_cfg, std::env::temp_dir(), HashMap::new(), None);
        let conn = tokio::time::timeout(Duration::from_secs(3), driver.get_or_spawn())
            .await
            .expect("get_or_spawn timeout")
            .expect("fake acp must initialize");
        tokio::time::timeout(Duration::from_secs(3), wait_for_file(&closed_file))
            .await
            .expect("stdin closed marker");

        let mut grace = None;
        let err = tokio::time::timeout(
            Duration::from_secs(3),
            driver.rpc_request_on_conn(
                &conn,
                "session/prompt",
                json!({ "sessionId": "s-epipe" }),
                None,
                None,
                &mut grace,
            ),
        )
        .await
        .expect("rpc epipe timeout")
        .expect_err("exited child must fail rpc");
        let msg = err.to_string();
        assert!(msg.contains("exit status: 13"), "unexpected error: {msg}");
        assert!(msg.contains("rpc epipe stderr"), "stderr missing: {msg}");
        assert!(
            !msg.to_ascii_lowercase().contains("broken pipe"),
            "must prefer exit diagnostic over broken pipe: {msg}"
        );
        driver.shutdown().await;
    }
}
