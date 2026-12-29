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
        let mut bytes = serde_json::to_vec(msg).map_err(|e| DriverError::Rpc(e.to_string()))?;
        bytes.push(b'\n');
        let mut stdin = self.stdin.lock().await;
        stdin
            .write_all(&bytes)
            .await
            .map_err(|e| DriverError::Rpc(format!("acp stdin write failed: {e}")))?;
        stdin
            .flush()
            .await
            .map_err(|e| DriverError::Rpc(format!("acp stdin flush failed: {e}")))?;
        Ok(())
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

        let init_id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        if let Ok(mut p) = conn.pending.lock() {
            p.insert(init_id, tx);
        }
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
            terminate_process_group(pid, 100).await;
            return Err(err);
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
                Ok(conn)
            }
            Ok(Ok(Err(e))) => {
                terminate_process_group(pid, 100).await;
                Err(e)
            }
            Ok(Err(_)) => {
                terminate_process_group(pid, 100).await;
                Err(DriverError::Rpc("acp exited during initialize".to_string()))
            }
            Err(_) => {
                terminate_process_group(pid, 100).await;
                Err(DriverError::Timeout("initialize timed out".to_string()))
            }
        }
    }

    async fn rpc_request(
        self: &Arc<Self>,
        method: &str,
        params: Value,
        timeout_ms: u64,
    ) -> Result<Value, DriverError> {
        let conn = self.get_or_spawn().await?;
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        if let Ok(mut p) = conn.pending.lock() {
            p.insert(id, tx);
        }
        if let Err(e) = conn
            .send_json(&json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": method,
                "params": params,
            }))
            .await
        {
            if let Ok(mut p) = conn.pending.lock() {
                p.remove(&id);
            }
            return Err(e);
        }

        if timeout_ms > 0 {
            match tokio::time::timeout(Duration::from_millis(timeout_ms), rx).await {
                Ok(Ok(res)) => res,
                Ok(Err(_)) => Err(DriverError::Rpc("acp connection closed".to_string())),
                Err(_) => {
                    if let Ok(mut p) = conn.pending.lock() {
                        p.remove(&id);
                    }
                    Err(DriverError::Timeout(format!("{method} timed out")))
                }
            }
        } else {
            rx.await
                .map_err(|_| DriverError::Rpc("acp connection closed".to_string()))?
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
        let conn = self.get_or_spawn().await?;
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
            listeners.insert(session_id.to_string(), cb_arc);
        }
        let prompt_val = serde_json::to_value(&blocks).unwrap_or_else(|_| json!([]));
        let res = self
            .rpc_request(
                "session/prompt",
                json!({ "sessionId": session_id, "prompt": prompt_val }),
                timeout_ms,
            )
            .await;
        if let Ok(mut listeners) = conn.listeners.lock() {
            listeners.remove(session_id);
        }
        let val = res?;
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
        let this = self.clone();
        let sid = session_id.to_string();
        tokio::spawn(async move {
            let conn_opt = this.conn.lock().await.clone();
            if let Some(conn) = conn_opt {
                let _ = conn
                    .send_json(&json!({
                        "jsonrpc": "2.0",
                        "method": "session/cancel",
                        "params": { "sessionId": sid },
                    }))
                    .await;
            }
        });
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
}
